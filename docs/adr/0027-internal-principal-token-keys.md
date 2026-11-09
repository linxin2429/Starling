---
status: 已接受
date: 2026-11-09
decision-makers: 仓库所有者 + 架构组
---

# ADR-0027 用户访问令牌与内部主体令牌使用独立密钥集，内部令牌每个签发方一把密钥并按 kid 绑定主体，服务间调用 iam 一律使用自身服务身份

## 背景与问题

平台有两类 JWT（`pkg/authn` 已实现）：

- 用户访问令牌（`typ=at+jwt`、`aud=iot-api`、15 分钟）：iam 签发，客户端持有，apigw 校验；
- 内部主体令牌（`typ=iot-principal+jwt`、`aud=iot-internal`、60 秒）：apigw 把用户 / 应用主体转签给后端；需要以服务身份发起调用的组件用 `ServiceTokenSource` 自签；所有服务的 grpcx 拦截器校验。

pkg 没有规定两类令牌是否共用密钥、内部令牌的私钥由谁持有、各服务从哪里取验签公钥。评审还发现一个直接影响可用性的问题：`pkg/authz.Authorizer` 加载角色权限时使用请求 ctx，而 `pkg/grpcx` 的出站拦截器优先透传上游主体令牌（`outgoing()`）。如果其他服务直接把 iam gRPC 客户端当作 `RoleProvider`，调用 iam 的 internal 方法时带的是 USER 令牌，会被 `internal: true` 拒绝，authz 再把它映射为 `UNAVAILABLE`，所有业务请求 fail closed。补救办法是让各服务以自己的服务身份调用，这又意味着每个业务服务都要持有内部令牌私钥——若共用一把密钥，任一服务被攻破即可伪造 `padm=true` 的用户主体。

问题：两类令牌的签名密钥如何划分与分发；服务调用 iam 内部接口时用什么身份，如何限制持钥方被攻破后的影响面？

## 决策驱动因素

- 最小暴露：持有用户令牌私钥的组件越少越好（它能为任何用户签发 15 分钟令牌）；业务服务被攻破不能冒充用户或其他服务。
- 可用性：校验内部令牌不能依赖对 iam 的运行时调用（每个 RPC 都要校验）。
- 可轮换：两类密钥都要能无停机轮换。
- 正确性：服务在处理用户请求的链路中调用 iam 内部接口必须成功。
- 简单：P1 不引入证书体系或额外的令牌服务。

## 备选方案

- A：两套密钥集；用户令牌私钥只在 iam；内部令牌**每个签发方一把独立密钥**，验签按 kid 绑定「允许的主体类型 + 服务名」；调用 iam 内部接口一律用自身服务身份
- B：同 A，但内部令牌私钥由 apigw 与所有需要服务身份的组件**共用一把**
- C：iam 作为 STS，内部令牌全部由 iam 签发（apigw 与服务在线换取）
- D：内部只读接口（角色权限、部门展开）放宽为接受任意已认证主体（透传用户令牌），只要求租户与主体一致

## 决策结果

选择：「A」。

落地约定：

1. **用户访问令牌**：私钥只配置在 iam（`jwt.keys`，map 形式以便经 `*_FILE` 注入）；公钥经 iam HTTP 端口的 `/.well-known/jwks.json` 发布，apigw 用 `authn.RemoteJWKS` 拉取并在北向同路径公开。轮换：`iotctl jwt rotate` 生成待用密钥 → 以公钥形式加入 iam 配置（进入 JWKS）→ 切换 `jwt.active` → 15 分钟后移除旧密钥。
2. **内部主体令牌**：独立的 Ed25519 密钥体系，**每个签发方一把密钥（独立 kid）**。P1 签发方：apigw（签发用户 / 应用主体与自身服务身份）、product、device、pki 等需要以服务身份调用其他服务的业务服务（在各自设计文档登记）。iam 在 P1 不调用其他服务，不持有内部私钥；iotctl 不持有内部私钥（iam 的种子数据由 `iam seed demo` 子命令直连库完成）。
3. **kid 策略**（P-A1，原遗留 N-4 前移为 P1 前置条件）：`principal_token.keys` 为「kid → 公钥 + 允许的主体类型集合 + 服务名」，每个 kid 登记它允许签发的主体类型。P1 登记 apigw（USER / APP，以及 `sub = apigw` 的 SERVICE）与各业务服务（只允许 `sub` 等于其登记服务名的 SERVICE）；接入层签发 DEVICE 主体（`pkg/principal` 已定义）的 kid 随 P2 接入层设计登记，无需新 ADR。`PrincipalTokenVerifier` 在验签后校验该策略，不符即 `ErrTokenInvalid`。各服务的公钥与策略以配置分发（生产由 ExternalSecrets / ConfigMap 挂载），配置校验拒绝出现私钥；轮换时先给全部服务加新 kid 与策略，再切换签发方，旧公钥在 60 秒 + 偏差后移除。
4. **调用 iam 内部接口的身份**：其他服务一律经 `pkg/iamclient`（RoleProvider、OrgExpander、权限广播订阅器）调用 iam；客户端在调用前 `principal.WithToken(ctx, "")` 清除上游令牌，强制走本服务的 `ServiceTokenSource`。单测覆盖「ctx 带用户令牌时仍以服务身份调用」。
5. **iam 专用受众**：iam 的内部令牌受众为 `iot-internal-iam`（`principal_token.audience`，配置校验强制），其他服务保持 `iot-internal`。apigw 按路由的目标服务签发受众（发往 iam 的用户、应用与 apigw 自身服务令牌一律 `iot-internal-iam`）；`pkg/iamclient` 使用受众为 `iot-internal-iam` 的独立 `ServiceTokenSource`。理由：grpcx 服务端把收到的原始内部令牌存入 ctx，出站时优先透传（`principal.WithToken` / `outgoing()`），因此每个业务服务都会拿到 apigw 签发的用户令牌（含 `padm=true` 与代租户令牌）；没有专用受众时，被攻破的服务可以在 60 秒内把它们重放到 iam，以租户管理员或平台管理员身份调用 `AssignUserRoles`、`ResetUserPassword`、`CreateAccessKey`、`TenantService`，并借「apigw 令牌伴随」伪造 `x-iot-client-ip` 绕过登录 IP 白名单。有了专用受众，透传到 iam 的令牌因受众不符被拒；iam 只在 apigw kid 签发、受众正确的令牌伴随时采信客户端信息。
6. **iam 侧的调用方白名单**：iam 的 grpcx `Authorizer` 对 SERVICE 主体不采用 authz 的「未携带 Scopes 即放行」，而按配置 `internal.callers`（服务名 → 允许的权限码）判定；`ResolveAccessKey`（返回 SK 明文）只允许 apigw，biz 层再复核一次；拒绝按调用方计数并告警。iam 的对外方法一律不接受 SERVICE 主体（服务令牌没有租户）。
7. 两套密钥的开发用私钥指纹登记到 `conf.SecretPolicy.DenySHA256`，生产拒绝启动。

### 影响

**正面**

- 用户令牌私钥只存在于 iam；apigw 被攻破也无法签发 15 分钟的北向令牌。
- 对 iam 而言：业务服务被攻破只能以它自己的服务身份调用 iam 白名单内的内部方法；不能伪造用户、平台管理员或其他服务，不能重放透传给它的用户令牌（受众不符），也拿不到任何 SK。
- 服务在用户请求链路中调用 iam 内部接口不再被拒，authz 不会因此 fail closed。
- 内部令牌校验完全本地，不依赖 iam 在线；不引入新组件。

**负面**

- 每个签发方一把密钥，密钥与 kid 策略的分发、轮换工作量随服务数增长。缓解：`iotctl jwt` 产出公钥与策略清单，部署任务（T7）模板化；轮换步骤写入 runbook。
- **剩余风险一（业务服务之间）**：受众为 `iot-internal` 的用户令牌仍会在业务服务之间透传，被攻破的服务可以在 60 秒内以该用户（含 `padm`）身份调用**其他业务服务**；`pkg/authz` 默认非严格模式下，没有 Scopes 的 SERVICE 主体对任意权限码放行、`CheckTenant` 对无租户的服务主体视为平台级，被攻破的服务以自身服务身份即可跨租户访问其他业务服务的接口。因此「影响面限于它自身」只对 iam 成立。收敛措施（设计文档遗留 N-13，P1 各业务服务设计须落实）：各服务启用 `WithStrictServiceScopes` 并配置按调用方的服务白名单；评估 apigw 对全部服务按目标签发受众。
- **剩余风险二（apigw）**：apigw 的密钥仍能签任意用户主体（含平台管理员），是剩余的高价值目标。缓解：apigw 本身就是北向认证边界，私钥只存在于 apigw 的 Secret；网格 mTLS 与 NetworkPolicy 限制谁能连到服务；60 秒寿命。
- `pkg/authn`、`pkg/grpcx`、`pkg/mq` 需要补强，新增 `pkg/iamclient`（P-A1），成为 iam 实现的前置任务。

### 确认方式

- iam 配置校验：`jwt.active` 对应私钥必填；`principal_token.keys` 不得含私钥；`iam:accessKey:resolve` 只能出现在 `internal.callers.apigw` 下。
- `pkg/authn` 单测：非 apigw 的 kid 签出的 USER / APP 主体、`sub` 与登记服务名不符的 SERVICE 主体、kid 未登记的主体类型一律被拒。
- `pkg/iamclient` 单测：ctx 带上游用户令牌时，出站元数据中的令牌是服务令牌。
- iam 集成测试：用测试内部密钥签发的令牌能调用 iam；用用户令牌密钥签发的内部令牌被拒；受众为 `iot-internal` 的 apigw 用户令牌被拒；非 apigw 服务调用 `ResolveAccessKey` 被拒；SERVICE 主体调用对外方法被拒。

## 各方案优缺点

### A 每个签发方一把密钥 + kid 绑定 + 自身服务身份

- 好，因为用户令牌私钥最小暴露，业务服务被攻破后不能伪造其他主体、也不能重放令牌到 iam，内部校验离线。
- 坏，因为密钥数量随服务增长，P1 需要先完成 pkg 补强。

### B 共用一把内部私钥

- 好，因为配置最简单。
- 坏，因为任一业务服务被攻破即可伪造 `padm=true` 的用户主体或任意服务主体，影响面是全平台。

### C iam 作为 STS

- 好，因为私钥只在 iam。
- 坏，因为每次 apigw 转签都要在线调用 iam（或复杂的缓存），iam 成为全站单点。

### D 内部只读接口接受透传的用户令牌

- 好，因为角色权限与部门展开不需要服务身份，P1 业务服务可以不持钥。
- 坏，因为消息消费者、定时任务等没有上游令牌的路径仍需服务身份，问题只是推迟；internal 方法的调用方变得难以审计与限流，也无法为 `ResolveAccessKey` 这类高敏感方法建立统一的调用方白名单。

## 相关链接

- 设计文档：[docs/design/iam.md](../design/iam.md) 第 9.2、9.3、14、19 节
- `pkg/authn`（0010）；`pkg/grpcx/client.go` 的 `outgoing`；`pkg/authz/authorizer.go` 的 `load`；L-15、L-16
- 改动记录：[0024 P1 iam 设计与契约冻结](../0024-iam-design-and-contracts.md)
