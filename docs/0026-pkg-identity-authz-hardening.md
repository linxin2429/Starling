# 0026 P1 iam 前置 P-A1：身份与鉴权 pkg 补强

| 项目 | 内容 |
|---|---|
| 编号 | 0026 |
| 日期 | 2026-11-09 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [iam 设计文档](design/iam.md) §5.2、§6.5、§8.4、§9.2、§9.3、§13、§19（P-A1）、附录 A N-2、N-4、N-8；ADR-0026、ADR-0027；[0025 设计收尾](0025-iam-design-finalization.md)（Q8 并入本任务）；API-121、SEC-67 |

## 一、计划

### 1.1 背景与目标

iam 设计（0024、0025）把 iam 实现所需的、跨服务共用的身份与鉴权能力列为前置任务 P-A1：代租户 `htid`、用户授权版本 `uv`、内部令牌按 kid 绑定主体类型与服务名（ADR-0027）、可授予性所需的「模式覆盖模式」、权限广播的版本跳变上限、`created_by` 比较值、客户端信息的可信判定（SEC-67）、NATS 重连钩子，以及供全部业务服务调用 iam 的 `pkg/iamclient`。另外 0025 把 Q8 的代码收紧（`principal_types` 为空时的默认主体类型）并入本任务。

目标：iam（T1 起）与后续业务服务可以直接使用这些 pkg 能力，不再在服务内各自实现。

### 1.2 范围

- **做**：
  - `pkg/principal`：`Principal.HomeTenantID`（`htid`）、`Principal.IssuedBy`（校验方按 kid 策略填写的签发组件，不序列化）；`ID` 字段注释同步 N-8（应用主体为应用 UUID、服务主体为服务名）。
  - `pkg/authn`：
    - 用户令牌新增 `uv` 声明（`UserClaims.UserVersion`）；签发时 `OrgIDs` 超过 50 个拒绝（`MaxOrgIDs`）；
    - 内部主体令牌携带 `htid`；
    - `PrincipalTokenVerifier` 的 kid 策略（`KeyPolicy`：允许的主体类型集合 + 服务名；SERVICE 主体的 `sub` 必须等于登记的服务名；配置了策略时未登记的 kid 一律拒绝），校验通过后把服务名写入 `Principal.IssuedBy`；
    - 只含公钥的校验方配置 `VerifierKeyConfig` 与 `NewVerifierKeys`（构造 `KeySet` 与 kid 策略，配置为私钥时拒绝，N-4）；
    - 常量 `AudienceInternalIAM = "iot-internal-iam"`。
  - `pkg/authz`：`Pattern.Covers`、`Set.CoversPattern`、`Set.Patterns`；`Authorizer.ObserveVersionBounded`（无基准时只清缓存、跳变超过上限只清缓存）；`CreatedBy(p)`，`ScopeFilter.CreatorID` 改为带类型前缀的值。
  - `pkg/grpcx`：
    - `principal_types` 为空时的默认值按 API-121 收紧：internal 方法只允许 SERVICE，其他方法只允许 USER 与 APP；
    - 客户端信息 `ClientInfo`：metadata `x-iot-client-ip` / `x-iot-user-agent` 只在认证主体的 `IssuedBy` 属于 `ServerDeps.TrustedClientInfoIssuers`（默认 `apigw`）时采信，否则只给出对端地址并标为不可信；网关侧注入（`WithClientInfo`）与出站透传（只透传可信的客户端信息）。
  - `pkg/mq`：`Conn.Watch` 连接事件钩子（重连、slow consumer）。
  - 新包 `pkg/iamclient`：iam `InternalService` 客户端（调用前清除上游令牌，以本服务身份、受众 `iot-internal-iam` 调用）、`RoleProvider`、`OrgExpander`（按 `(租户, 部门集合)` 缓存并记录 `org_tree_version`）、core 广播订阅器（通用 `Broadcast` + 权限变更处理器 + AK 缓存失效处理器，重连与 slow consumer 时重置，跳变上限）、iam 专用受众的服务令牌源。
  - proto 注释：`annotations.proto` 中 `principal_types` 的默认值说明、`domain_event.proto` 中 `Actor.id` 的应用主体说明（N-8）；`make proto`。
  - `docs/standards/api-design.md` §14 注解摘录同步；CHANGELOG。
- **不做**：
  - iam 服务本身（T1 起）；apigw 的网关侧 metadata 剥离与客户端 IP 还原（N-7，apigw 实现任务）；
  - `ResolveAccessKey` 的 `authn.SecretLookup` 适配（apigw 任务使用时再加）；
  - `pkg/audit` 与 partman 权限钩子（P-A2）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph svc["业务服务副本"]
    AZ["authz.Authorizer<br/>ObserveVersionBounded / Purge"]
    EXP["iamclient.OrgExpander<br/>(租户, 部门集合) 缓存"]
    SUB["iamclient.Broadcast<br/>core 订阅 + 重连 / slow consumer 重置"]
    CL["iamclient.Client<br/>清除上游令牌<br/>受众 iot-internal-iam"]
  end
  IAM["iam InternalService"]
  BUS[["NATS dom.iam.permission.changed"]]
  CL -->|"ResolveRolePermissions / ExpandDepartments"| IAM
  AZ -->|"RoleProvider"| CL
  EXP --> CL
  BUS --> SUB
  SUB -->|"perm_version"| AZ
  SUB -->|"org_tree_version"| EXP
```

1. **kid 策略**：`PrincipalTokenVerifier` 增加选项 `WithKeyPolicies(map[kid]KeyPolicy)`。`parseToken` 返回令牌头中的 kid；配置了策略时：kid 未登记 → 拒绝；主体类型不在 `Types` 中 → 拒绝；SERVICE 主体的 `sub` ≠ `Service` → 拒绝。通过后 `Principal.IssuedBy = Service`。未配置策略时行为不变（向后兼容，P0 代码与测试不受影响）。
2. **客户端信息可信判定**：grpcx 在认证后（含匿名方法携带了有效令牌的情况）把 `ClientInfo{IP, UserAgent, Peer, Trusted}` 放入 ctx：主体 `IssuedBy` 在可信签发方集合内时采信 metadata，否则 `IP` 取对端地址、`Trusted=false`。内部服务从不读取 `x-forwarded-*`。
3. **ObserveVersionBounded**：有基准 `cur` 时，`v ≤ cur` 无操作；`v − cur ≤ maxJump`（`maxJump ≤ 0` 表示不限）时提升并清缓存，返回 true；超过上限或无基准时只 `Invalidate`，返回 false，基准由下一次加载的 `Grant.Version` 建立。
4. **Covers**：模式 p 覆盖模式 q 当且仅当每段 p 为 `*` 或与 q 的字面值相同（q 为 `*` 的段要求 p 也为 `*`）。权限段取值空间无限，有限个模式的并集覆盖 q 时必有单个模式覆盖 q，因此 `Set.CoversPattern` 逐个判断即可。
5. **`CreatedBy`**：`user:<id>`、`app:<应用 ID>`、`system:<服务名>`、`device:<id>`（PG-15）；`ScopeFilter.CreatorID` 与 SQL 比较值一致。
6. **默认主体类型（Q8）**：`checkPrincipalType` 在规则未声明类型时按 `internal` 取 `[SERVICE]` 或 `[USER, APP]`；internal 方法仍只允许 SERVICE。
7. **iamclient 广播订阅器**：`Broadcast` 是 `app.Component`，Run 时 core 订阅（无队列组）并 `Conn.Watch` 连接事件，重连或本订阅 slow consumer 时调用全部处理器的 `Reset`；`PermissionHandler` 调用 `ObserveVersionBounded` 与 `OrgExpander.ObserveOrgTreeVersion`，`AppChangedHandler` 回调调用方的 AK 缓存失效函数。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无业务服务；`test/obsdemo` 等现有调用方如依赖「未声明主体类型时允许 SERVICE」需核对（扫描结果：只有 `EchoService.InternalEcho`，它是 internal 方法，收紧后仍允许 SERVICE） |
| API / proto | 只改注释（`annotations.proto`、`domain_event.proto`），重新生成代码 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无（订阅器按 0024 冻结的契约解码） |
| 配置 / 部署 | 新增可选配置：`grpcx.ServerDeps.TrustedClientInfoIssuers`、`authn.VerifierKeyConfig`；默认值不改变现有服务行为 |
| pkg | `ScopeFilter.CreatorID` 的取值改为带前缀（目前无业务调用方）；`grpcx` 默认主体类型收紧（行为变化，已扫描影响） |

### 1.5 风险与回滚

| 风险 | 缓解 |
|---|---|
| 默认主体类型收紧使未声明类型的方法拒绝 SERVICE | 0025 已扫描：只有 internal 方法 `InternalEcho` 依赖默认值，收紧后仍允许；补拦截器单测 |
| kid 策略配置错误导致合法令牌被拒 | 策略为可选项，未配置时行为不变；iam 的配置校验在 T1 落地 |
| core 广播至多一次，丢消息使旧令牌多存活 | 重连 / slow consumer 时 Purge，缓存 TTL 兜底（ADR-0026） |

回滚：还原本提交即可，全部为 pkg 新增或兼容修改。

### 1.6 验证方式

- 单测：kid 策略（未登记 kid、类型不符、服务名不符、通过后 `IssuedBy`）、`uv` / `htid` 往返、`OrgIDs` 上限；`Covers` / `CoversPattern` 表驱动；`ObserveVersionBounded` 的四种分支；`CreatedBy` 与 `ScopeFilter`；grpcx 默认主体类型（含 `InternalEcho` 的服务主体调用、非 internal 方法拒绝服务主体）与客户端信息可信判定 / 出站透传；`Conn.Watch`（内嵌 NATS 服务器断开重连）；iamclient（bufconn 假 iam：清除上游令牌、受众、缓存与版本、广播处理与重置）。
- `make proto` 后生成幂等；`make ci` 通过（pkg 覆盖率 ≥ 80%、变更行 ≥ 80%）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0026-pkg-identity-authz-hardening.md` | 本改动记录 |
| 新增 | `pkg/authn/principal_keys.go` | `VerifierKeyConfig`、`NewVerifierKeys`：校验方「kid → 公钥 + 服务名 + 主体类型」配置，出现私钥即拒绝 |
| 新增 | `pkg/authn/policy_test.go` | `uv` 往返与 `OrgIDs` 上限、kid 策略矩阵（apigw / 业务服务 / 未登记 kid × 用户 / 代租户 / 服务主体）、策略与配置校验 |
| 新增 | `pkg/authz/bounded_test.go` | `ObserveVersionBounded` 四种分支、`Covers` / `CoversPattern` / `CoversSet` / `Patterns`、`CreatedBy` 与 SELF 过滤 |
| 新增 | `pkg/grpcx/clientinfo.go` | `ClientInfo`、`WithClientInfo`、`ClientInfoFrom`、`HeaderClientIP` / `HeaderUserAgent`、`DefaultTrustedClientInfoIssuers`；服务端可信判定与出站透传 |
| 新增 | `pkg/grpcx/clientinfo_test.go`、`pkg/grpcx/clientinfo_internal_test.go` | 可信 / 不可信来源、非法 IP、IPv4 映射地址、对端地址、User-Agent 截断、出站透传与网关注入 |
| 新增 | `pkg/iamclient/{client,expander,broadcast,handlers}.go` | 新包：iam 内部接口客户端（清除上游令牌、iam 专用受众令牌源、`authz.RoleProvider`）、`OrgExpander`（含 `ExpandFilter`）、`Broadcast` 组件与 `PermissionHandler` / `AppChangedHandler`，指标 `iot_iamclient_broadcast_messages_total`、`iot_iamclient_broadcast_resets_total` |
| 新增 | `pkg/iamclient/{client,filter,broadcast}_test.go` | bufconn 假 iam（按 iam 方式校验受众与 kid）、透传令牌被 iam 受众拒绝、展开缓存与版本、广播处理、非法消息、重连与 slow consumer 重置 |
| 修改 | `pkg/principal/principal.go` | `HomeTenantID`（`htid`）、`IssuedBy`（不序列化）、`ActorTenantID()`、`ParseType`；`ID` 字段注释（N-8） |
| 修改 | `pkg/authn/{jwt,user,principal}.go` | `parseToken` 返回 kid；用户令牌 `uv`、`MaxOrgIDs`；内部令牌 `htid`；`KeyPolicy`、`WithKeyPolicies`、`AudienceInternalIAM` |
| 修改 | `pkg/authz/{permission,authorizer,scope}.go` | `Pattern.Covers`、`Set.CoversPattern` / `CoversSet` / `Patterns`；`ObserveVersionBounded`；`CreatedBy`，SELF 范围的 `CreatorID` 带类型前缀 |
| 修改 | `pkg/grpcx/{interceptors,server,client}.go` | 默认主体类型按 API-121 收紧；认证后写入客户端信息；`ServerDeps.TrustedClientInfoIssuers`；出站透传可信客户端信息 |
| 修改 | `pkg/mq/conn.go` | `Conn.Watch` 与 `ConnEvent`（断开、重连、slow consumer） |
| 修改 | `pkg/{authn/user,authz/scope,authz/grpcx,grpcx/grpcx,mq/conn,principal/principal}_test.go` | 适配新字段与 `CreatorID` 前缀；新增默认主体类型、连接事件回调用例 |
| 修改 | `api/proto/iot/common/v1/annotations.proto`、`api/proto/iot/event/v1/domain_event.proto` 及生成代码 | 只改注释：`principal_types` 默认值（Q8）、`Actor.id` 的应用主体为应用 UUID（N-8） |
| 修改 | `docs/standards/api-design.md` | §14 注解摘录同步 `principal_types` 注释 |
| 修改 | `CHANGELOG.md` | Added / Changed / Security 条目 |

### 2.2 与计划的偏差

- 计划外新增 `principal.ParseType`（`NewVerifierKeys` 按名称解析主体类型）、`Principal.ActorTenantID()`（P-A2 的审计与 iam 的 `AccountService` 取「本人租户」共用）、`authz.Set.CoversSet` / `Patterns`（T2 的目标可管理性判断「整组权限被覆盖」需要）。
- `Broadcast` 的构造函数签名为 `NewBroadcast(conn, logger, handlers, opts...)`（处理器以切片传入，便于后续追加选项），与 1.3 节示意不同；包注释中的装配示例已同步。
- `OrgExpander` 没有使用 singleflight：展开结果按 (租户, 部门集合) 缓存、调用量低（`ResolveRolePermissions` 量级），合并请求的收益不足以抵消复杂度。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `go test -race ./authn/ ./authz/ ./grpcx/ ./principal/ ./iamclient/ ./mq/`（pkg 模块） | 通过；覆盖率 authn 95.4%、authz 99.7%、grpcx 90.4%、principal 100% |
| `make proto` | 成功，reason 全局唯一（56 个）；只有注释变化的生成代码 |
| `golangci-lint run ./...`（pkg） | 0 issues |
| `make ci` | 通过（exit 0，约 4 分钟）：lint、docs-lint、`-race` 单测、pkg 覆盖率 96.28%、变更行覆盖率 97.30%（504/518）、gitleaks 无泄露、脚本自测 17 项 |

### 2.4 遗留问题与后续事项

- apigw（N-7）落地时：网关侧删除客户端自带的 `x-iot-*` / `x-forwarded-*` metadata，按 SEC-67 还原客户端 IP 后经 `grpcx.WithClientInfo` 注入；按目标服务签发受众（发往 iam 用 `authn.AudienceInternalIAM`）；AK 缓存实现 `iamclient.AccessKeyCache`。
- 各业务服务（product、device、pki）接入时：内部令牌校验配置 `authn.NewVerifierKeys` + `WithKeyPolicies`，经 `iamclient` 调用 iam 并装配 `Broadcast`（N-13 另需 `WithStrictServiceScopes`）。
- 下一步：P-A2（0027，`pkg/audit` 与分区权限钩子）。
