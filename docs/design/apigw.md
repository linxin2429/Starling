# apigw 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/apigw`（部署单元：1 个，`apigw serve`；另有运维子命令 `apigw revocation reset-epoch`；没有数据库，不注册 `migrate`） |
| 负责人 | apigw 设计者（P1） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | 已实现（P1，改动记录 0039～0044）；ADR-0031、ADR-0032 于 2026-12-24 接受 |
| 日期 | 2026-12-05 |
| 实施阶段 | P1 网关、P2 数据面和 [P3 公开入口](../0255-p3-entrance.md) |
| 关联 ADR | [ADR-0031 apigw 状态表的丢失检测与恢复](../adr/0031-apigw-state-loss-detection-and-recovery.md)；[ADR-0032 代租户读操作由 apigw 审计](../adr/0032-apigw-delegation-read-audit.md)；依据：ADR-0018（grpc-gateway 与 AIP）、ADR-0023（自研 GCRA 限流）、ADR-0025（AK 格式与代租户）、ADR-0026（吊销分发与 core 广播）、ADR-0027（内部主体令牌密钥）、ADR-0028（审计管道）（索引见 [ADR 索引](../adr/README.md)） |
| 关联改动记录 | [0037 P1 apigw 设计与契约](../0037-apigw-design-and-contracts.md)；实现：[0038](../0038-pkg-apigw-prereq.md)（P-B）、[0039](../0039-apigw-skeleton-gateway-auth.md)（T1）、[0040](../0040-apigw-revocation-tenant-delegation.md)（T2）、[0041](../0041-apigw-aksk.md)（T3）、[0042](../0042-apigw-openapi-swagger-ui.md)（T5）、[0043](../0043-apigw-ratelimit-idempotency.md)（T4）、[0044](../0044-apigw-deploy-observability-e2e.md)（T6） |
| 上游设计 | [总体设计](../architecture/platform-design.md) §2、§5.5、§5.8、§5.10、§6「apigw / push」、§10 P1；[iam 设计](iam.md) §6.3、§6.4、§9.2、§9.3、附录 A N-7 / N-13 / N-14 |

> **P3 增量设计。** [P3 接入设计](p3-integration.md) §3、§5 定义 APP 声明、签名 Webhook 和专用 WS 首帧。机密响应的重试行为按 [API-81、API-82](../standards/api-design.md) 处理。

## 1. 背景

- **业务场景**：apigw 是平台的北向 HTTP 入口（API-02），唯一的例外是 push 的实时订阅端点（API-142）。控制台与开放平台应用经它访问全部业务服务：按 proto 的 `google.api.http` 把 REST 转码为 gRPC；校验用户访问令牌（JWT）与应用的 AK/SK 签名；检查会话吊销、用户授权版本与租户封禁；把调用主体签成 60 秒的内部主体令牌交给后端；还原客户端 IP；分层限流、幂等、统一错误与 i18n、CORS、访问日志，并聚合 OpenAPI 与提供 Swagger UI（总体设计 §2、§6）。
- **现状与问题**：P0 与 iam 已交付 apigw 需要的大部分零件——`pkg/httpx.GatewayOptions`、`pkg/authn`（`UserTokenVerifier`、`RemoteJWKS`、`AKSKVerifier`、`PrincipalTokenIssuer`、`ValkeyNonceStore`）、`pkg/grpcx`（`Dial`、`WithClientInfo`、`LookupAuthRule`）、`pkg/ratelimit`、`pkg/iamclient`（广播订阅、`AccessKeyCache` 接口），以及 iam 侧的 `ResolveAccessKey`、`ListTenantStates`、三类领域事件与 apigw 的内部令牌公钥登记。但还缺：
  - grpc-gateway v2.33.0 的默认行为与平台规范冲突：无条件把 `Authorization` 转为 metadata（`runtime/context.go:151`）、把客户端的 `X-Forwarded-For` 拼上对端地址后转发（`:203-225`）、按客户端的 `Grpc-Timeout` 设置截止时间（`:143`）、允许 `X-HTTP-Method-Override` 改写方法（`runtime/mux.go:492`）、把 `Content-Type: application/x-www-form-urlencoded` 且没有匹配 POST 路由的 POST 交给同模板的 GET handler 执行且 `r.Method` 仍为 POST（path length fallback，`runtime/mux.go:569-616`、`648-651`）、把后端 header metadata 以 `Grpc-Metadata-*` 回给客户端（`mux.go:214`）。
  - 网关中间件（`runtime.WithMiddlewares`，`mux.go:128`）执行时只知道匹配到的路由模板，不知道 RPC 名，没有「路由 → AuthRule」的映射，匿名方法无从识别。
  - 吊销表、租户封禁表、幂等记录、AK 缓存、客户端 IP 还原、分层限流的组合都没有实现，Valkey 前缀与 NATS 订阅的细节「由 apigw 设计确认」（messaging-nats.md 第 9 节、iam.md §8.5）。
  - ADR-0026 约定的吊销表重建方式（`DeliverByStartTime(now − 20m)`）需要临时 consumer 与额外授权，与 MQ-44 和已落地的 NATS 授权冲突；两张状态表都没有丢失检测（本设计以 ADR-0031 解决）。
  - 幂等去重位置（API-82、iam Q6）、OpenAPI 聚合方式（L-07）、「需刷新」与「会话已吊销」的错误原因都待本设计决定。
- **与其他服务的关系**：上游是 Ingress / 负载均衡与客户端；下游是 iam（11 个对外 gRPC 服务、65 条路由，以及只供 apigw 调用的 `ResolveAccessKey`、`ListTenantStates`）、product（4 个对外服务、29 条路由，0054）、device（4 个对外服务、29 条路由，0069）与 pki（1 个对外服务、5 条路由，0078）；P2 追加 connector（1 个对外服务、2 条路由，0101）、processor（1 个对外服务、3 条路由，0102）、data（5 个对外服务、18 条路由，0103）与 command（3 个对外服务、13 条路由，0104），另为 product 追加 `ScriptService`（7 条路由，0117），device 增加在线调试注入（1 条路由，0118）。路由表合计 P1 为 128 条，P2 全部接入后为 172 条。P3 接入 rule、alarm、notify 和 data 的新公开服务后共 386 条，详见第 8.2 节。apigw 消费 iam 的三类领域事件（第 9 节），不发布领域事件；业务审计只为后端不审计的代租户请求补写一条（第 5.4 节，ADR-0032），其余由后端审计（总体设计 §7.4、ADR-0028）。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 路由转码：按「后端登记表」注册各服务的 grpc-gateway handler；`internal` 方法、流式方法、未声明 `AuthRule` 的方法与缺少 `google.api.http` 的方法启动即失败 | 单测断言 mux 中每条路由都能解析到预期的 RPC 与 AuthRule，且与 proto 描述符导出的路由集合完全一致（iam 65 条、product 29 条、device 30 条、pki 5 条，共 129 条；P2 接入 connector 2 条、processor 3 条、data 18 条、command 13 条与 product 的 `ScriptService` 7 条后共 172 条，P3 新增 214 条，共 386 条）；`InternalService` 与 `testing.v1` 不可达（404） |
| G2 | 认证：用户访问令牌（JWKS）、AK/SK 签名、匿名方法；北向凭据不到达后端 | bufconn 后端断言收到的 metadata 只含白名单键（第 8.3 节），不含 `authorization`、`x-forwarded-*`、`idempotency-key`、`x-tenant-id`；匿名方法也带 apigw 服务令牌 |
| G3 | 内部主体令牌：按目标后端签发受众（iam 为 `iot-internal-iam`，其余 `iot-internal`），60 秒；用户主体不含 `uv`，应用主体 `ID = app_id`、`pv = 0` | 后端（真实 iam）按 kid 策略验签通过；受众错配的令牌被 iam 拒绝的用例通过 |
| G4 | 会话吊销、用户授权版本、租户封禁：iam 提交到 apigw 拒绝 P99 ≤ 5 秒；Valkey 数据丢失后不放行已吊销会话与已停用租户 | 集成测试：强制下线、改密、分配角色、停用 / 启用租户的旧令牌判定；删除吊销表与封禁表后的强制刷新与 503 → 重建；Valkey 停机超过 8 分钟恢复后被吊销的令牌仍被拒、停机期间的租户停用在恢复后生效。e2e：强制下线、停用租户后在 5 秒期限内轮询到拒绝；P99 ≤ 5 秒由 `iot_apigw_revocation_lag_seconds`、`iot_apigw_tenant_state_lag_seconds` 及对应告警持续观测（看板） |
| G5 | 代租户：只有 `padm` 用户可带 `X-Tenant-Id`，apigw 校验后改写主体（`tid` = 目标、`htid` = 本人租户、`roles = []`、`pv = 0`、`ds = ALL`）；后端不审计的代租户请求由 apigw 写业务审计（SEC-51，ADR-0032） | 非 padm 主体（含应用）带头一律 `TENANT_MISMATCH`；回源对账后目标租户仍不存在 `TENANT_NOT_FOUND`；目标租户已停用时非 GET 返回 `TENANT_DISABLED`；e2e 代租户开通用户成功，代租户 GET 用户后在平台租户与目标租户的审计中都能查到 `source = apigw` 的记录 |
| G6 | AK/SK：进程内缓存 ≤ 60 秒且不越过 `expire_time`，`app.changed` 逐副本失效；禁用后 60 秒内失效；角色变化后 AK 调用不出现 401；iam / KMS 故障对外 503 | e2e：签名调用、轮换宽限、禁用后失效；集成：广播失效、重连清空、`UNAVAILABLE` 不缓存 |
| G7 | 客户端 IP：按 SEC-67 自右向左还原，转发前删除全部转发类头与 metadata | fuzz + 表驱动单测；e2e：伪造 `X-Forwarded-For` 不能绕过登录 IP 白名单 |
| G8 | 分层限流：IP（全部请求）、匿名路由 IP、租户、用户、应用；超限 429 `RATE_LIMITED` + `Retry-After`；Valkey 故障降级进程内 | 单测 + e2e（应用级限流触发 429 并带 `Retry-After`） |
| G9 | 幂等：非 GET 请求的 `Idempotency-Key` 由 apigw 统一处理，24 小时内回放、冲突与处理中语义符合 API-81 | 集成测试覆盖首次 / 回放 / 摘要不同 / 处理中 / 含密钥响应不可回放；请求未发出的 `UNAVAILABLE` 与后端明确返回的 `UNAVAILABLE` 释放；后端超时 → `outcome_unknown`；客户端断开后重试得到回放；超出租户或全局预算 → 429 且不转发；超出字节预算的结果记为不可回放 |
| G10 | 统一错误体与 i18n、保留后端 `ErrorInfo.domain`、`Retry-After`、413、405、截止时间全链路传递（默认 5 秒，可按后端设置）、CORS、安全头 | `pkg/httpx` 与 apigw 单测；e2e 断言错误体 `reason` 与状态码 |
| G11 | 可观测：INFO 级完整访问日志（含还原的客户端 IP 与主体）、RED 与认证 / 吊销 / 限流 / 幂等指标、看板、告警、SLO、runbook；OpenAPI 聚合与 Swagger UI | DoD §5.4、§5.5（服务模板见第 17 节）；`/docs/openapi.json` 只含已登记后端的对外路由 |
| G12 | 性能：apigw 自身开销（不含后端处理）P99 < 10ms；单副本（2 核）≥ 2000 请求 / 秒 | P5 压测（k6）；P1 以基准测试估算认证与 Valkey 往返开销 |

## 3. 非目标

| 能力 | 处理 | 理由 |
|---|---|---|
| `perm_ver` 早期拒绝 | 不做；apigw 不订阅 `dom.iam.permission.changed`，相应 NATS 订阅授权删除（ADR-0031，部分取代 ADR-0026 约定 6） | 最终由各服务 `pkg/authz` 判定（iam 设计 §9.3）；早期拒绝需要 apigw 维护每租户版本表，收益只是少一次后端调用 |
| 业务权限判定 | 由各服务 grpcx 拦截器与业务层判定（SEC-50、API-122） | apigw 在幂等层前核对声明的主体类型，后端独立执行主体、权限码和对象范围检查 |
| 流式 RPC、WebSocket / SSE | 不经 apigw（API-142） | 实时推送由 push 服务提供：Ingress 把前缀 `/api/v1/realtime/` 转发到 push，优先于 apigw 的 `/api/`。apigw 的路由表与聚合 OpenAPI 不包含该前缀，后端服务不得在其下声明路由（[push 设计](push.md) §9.1、第 18 节） |
| 业务审计（除代租户的非审计方法外） | 不写（总体设计 §7.4、ADR-0028）；只对代租户请求（主体带 `htid`）中 `AuthRule.audit = false` 的方法（即后端不写审计的读方法）各写一条 `AuditRecord`（第 5.4 节，ADR-0032）；`audit = true` 的方法仍由后端审计，不重复；保留 `audit.apigw.>` 发布授权 | SEC-51 要求代租户访问都记录审计，后端只审计 `audit = true` 的变更方法（`actor_tenant_id` 取 `htid`），代租户读操作只能在全部代租户请求的必经之处补齐；访问日志不能代替业务审计（LOG-01） |
| 证书绑定核验与 CRL | 由 connector 走 pki 的内部 gRPC | 只开放五个管理接口，内部方法无 HTTP 注解 |
| 请求体中 `request_id` 字段的去重 | 不在 apigw 处理（第 8.6 节）；服务间调用（API-83）的去重由各服务自行实现 | apigw 处理 `Idempotency-Key` 头。第 5.2 节的签名动作校验正文格式，业务去重归所属服务 |
| 租户配额（`QUOTA_EXCEEDED`） | 不在 apigw 实现 | 由资源所属服务判断，apigw 只透传错误，P4 的套餐限额同样如此（[配额与计量](p4-quota.md)）；租户层限流只是速率保护 |
| 北向 TLS 终止与 HSTS | 由 Ingress 负责（SEC-110） | apigw 位于 Ingress 之后，监听明文 HTTP |
| OpenAPI 3、AK/SK 在 Swagger UI 中在线调试 | 不做 | protoc-gen-openapiv2 只能输出 2.0（API-150 已知限制）；签名需要 SK，不应在浏览器中录入 |
| Helm 生产部署 | P5 | 0088 已提供服务模板，P5 集成全量依赖并演练 |

## 4. 架构

```mermaid
flowchart LR
  subgraph clients["北向"]
    C["控制台 / 开放平台应用"]
    ING["Ingress / LB（TLS、HSTS）"]
  end
  subgraph apigw["services/apigw（apigw serve）"]
    direction TB
    SRV["service 传输层<br/>HTTP 中间件链 · grpc-gateway 装配<br/>路由表构建 · 出站令牌与 metadata 白名单<br/>事件处理器 · OpenAPI 聚合"]
    BIZ["biz 领域层<br/>认证判定 · 吊销与纪元判定 · 代租户改写<br/>封禁合并与重建编排 · 限流策略 · 幂等状态机"]
    DATA["data 数据层<br/>Valkey 状态表（Lua）· AK 缓存 + ResolveAccessKey<br/>令牌校验适配 · 限流适配 · ListTenantStates"]
    SRV --> BIZ
    DATA --> BIZ
  end
  subgraph deps["依赖"]
    VK[("Valkey（ACL 用户 apigw）")]
    BUS[["NATS DOMAIN"]]
    AUD[["NATS AUDIT"]]
    IAM["iam gRPC :9000 / JWKS :8080"]
    BE["其他后端（P1 之后登记）"]
  end
  C --> ING
  ING -->|"HTTP"| SRV
  SRV -->|"gRPC + x-iot-principal（按后端受众）"| IAM
  SRV -.->|"登记后"| BE
  DATA -->|"ResolveAccessKey / ListTenantStates（apigw 服务令牌）"| IAM
  DATA -->|"GET /.well-known/jwks.json"| IAM
  DATA --> VK
  BUS -.->|"apigw-dom-token / apigw-dom-tenant（durable）"| SRV
  BUS -.->|"dom.iam.app.changed（core 广播）"| SRV
  DATA -->|"audit.apigw.delegation.access（同步发布，等待 PubAck）"| AUD
```

**组件说明**

| 组件 | 职责 | 部署单元 / 副本 | 备注 |
|---|---|---|---|
| service | HTTP 中间件（客户端 IP、截止时间、请求体、CORS、限流入口、认证入口、幂等捕获、代租户审计）；从 proto 描述符构建路由表；每个后端一个 gRPC 连接，挂出站令牌与 metadata 白名单拦截器；DOMAIN 事件处理器与 `app.changed` 广播处理器；JWKS、OpenAPI、Swagger UI 处理器；错误消息目录 | `apigw serve`，≥ 3 副本 | 只依赖 biz 的端口与 pkg 的传输件（`httpx`、`grpcx`、`authn` 的 HTTP 部分） |
| biz | 纯判定逻辑：令牌判定顺序、吊销 / uv / 纪元判定、代租户改写与审计记录构造、主体构造、封禁事件合并（含跳变上限）与全量重建编排、限流维度与阈值选择、幂等状态机与结果分类 | 同上 | 不 import `net/http`、grpc、redis、nats、`pkg/{authn,httpx,grpcx,ratelimit,cache,mq,iamclient}`（LAY-22、depguard） |
| data | Valkey 状态表（吊销、纪元、封禁哈希、幂等记录，单键 Lua + 读 pipeline，每次调用由代码常量限定耗时）、AK 进程内缓存与 `ResolveAccessKey` 客户端、`ListTenantStates` 客户端、用户令牌校验适配（`RemoteJWKS` + `UserTokenVerifier`）、限流适配（`pkg/ratelimit`）、nonce 存储、代租户审计发布、指标 | 同上 | apigw 没有 PostgreSQL |
| 后台组件 | `apigw-dom-token`、`apigw-dom-tenant` 两个 durable 消费者（确保 durable 与纪元写入在组件内退避重试）；转入 DLQ 后的自动处置；启动与周期性租户全量重建；`app.changed` 广播订阅（`iamclient.NewBroadcast`）；JWKS 预热；就绪闸门（路由表与 JWKS） | 每副本运行，**不使用 leader** | durable 在副本间分发，写入共享 Valkey 即对全部副本生效 |
| `apigw revocation reset-epoch` | 覆盖吊销表纪元（ADR-0031 约定 4） | 运维 Job / `docker compose run` | 只连 Valkey |

**请求处理管线**（外层在前；`httpx.Chain` 第一个为最外层）

| 顺序 | 位置 | 组件 | 作用 |
|---|---|---|---|
| 1 | HTTP 链 | `httpx.RequestID` | 校验或生成请求 ID，回写响应头 |
| 2 | HTTP 链 | `httpx.Tracing("apigw", otelhttp.WithPropagators(propagation.TraceContext{}))` | 续接 `traceparent`；**不续接客户端的 `baggage`**（信任边界，OBS-33） |
| 3 | HTTP 链 | `httpx.Metrics(reg, "api")` | RED |
| 4 | HTTP 链 | `httpx.AccessLog(app.AccessLogger(), slog.LevelInfo)` | INFO 级完整访问日志，不经采样（LOG-71，P-B） |
| 5 | HTTP 链 | `httpx.Recover`、`httpx.SecurityHeaders`、`httpx.CORS` | — |
| 6 | HTTP 链 | `httpx.ClientIP` | SEC-67 还原客户端 IP，`grpcx.WithClientInfo(ctx, {IP, UA, Trusted: true})`，删除转发类请求头（第 8.3 节） |
| 7 | HTTP 链 | `service.IPRateLimit` | 全部请求的 IP 层限流（认证之前） |
| 8 | HTTP 链 | `httpx.BodyLimit(gateway.max_body_bytes)` | 超限记录到请求上下文，由错误处理输出 413（P-B） |
| 9 | HTTP 链 | `service.Deadline` | 删除 `Grpc-Timeout`，设置全部后端中最长的截止时间 |
| 10 | 标准库 `http.ServeMux` | — | `/.well-known/jwks.json`、`/docs/`、`/api/` → grpc-gateway；其余 `ROUTE_NOT_FOUND`。`/docs/` 下只接受 GET / HEAD（其余 405 `METHOD_NOT_ALLOWED`） |
| 11 | `runtime.WithMiddlewares` | `httpx` 路由回填 | `httpx.SetRoute` |
| 11a | `runtime.WithMiddlewares` | `service.BackendDeadline` | 按路由表查到后端，把截止时间收紧为该后端的取值；幂等占位的租期随之计算 |
| 12 | `runtime.WithMiddlewares` | `service.Authenticate` | 路由表查找 → 匿名 / JWT / AK/SK → 状态检查 → 代租户 → 租户、用户 / 应用层限流 → 认证结果（主体或匿名标记）放入 apigw 私有 ctx 键 |
| 13 | `runtime.WithMiddlewares` | `service.Idempotency` | 非 GET 且带 `Idempotency-Key` 的已认证请求 |
| 14 | `runtime.WithMiddlewares` | `service.DelegationAudit` | 代租户请求且 `AuthRule.audit = false`：捕获响应，发布审计并收到 PubAck 后才写回（第 5.4 节） |
| 15 | 生成的 handler | `runtime.AnnotateContext` → gRPC 客户端 | 出站拦截器：按 ctx 中的认证结果签发令牌，没有认证结果时报错；metadata 白名单 |

**关键设计决策**（D-xx 对应主会话给出的方向，偏离之处写明理由）

| # | 决策 | 理由 / 出处 |
|---|---|---|
| D1 | P1 只路由 iam 的 11 个对外服务；路由注册是代码中的「后端登记表」（`server/backends.go`：后端名、受众、各服务的描述符全名与 `RegisterXxxHandler`），地址在配置 `backends.<名>`。启动时校验每个登记服务的每个方法：有 `AuthRule`、非 `internal`、非流式、有 `google.api.http`，且路由不重复，任一不满足即启动失败 | R-01～R-03；新服务接入只改登记表与配置 |
| D2 | 认证放在 grpc-gateway 路由匹配之后：`runtime.WithMiddlewares` 中间件此时只有 `runtime.HTTPPattern(ctx)`（`mux.go:662` 设置），RPC 名要到 `AnnotateContext` 才写入，所以启动时由描述符的 `google.api.http` 建立「(HTTP 方法, 规范化路由模板) → RPC 全名 → `grpcx.LookupAuthRule`」表。这个查表键成立的前提是 mux 执行的 handler 方法等于 `r.Method`，因此 P-B 同时禁用 method override 与 path length fallback（grpc-gateway 默认把匹配不到 POST 路由的 form POST 交给同路径的 GET handler，`mux.go:577-631`，`r.Method` 仍为 POST）；在这个前提下，进入中间件时 `r.Method` 一定等于匹配到的路由的 HTTP 方法。中间件以 `r.Method + httpx.GatewayRoute(ctx)` 查表；查不到才确实是程序缺陷，按 `INTERNAL` 拒绝（fail closed）。单测断言 mux 中每条路由都能解析，并断言对每条只有 GET 的路由发送 form POST 得到 405、不进入认证中间件。匿名方法忽略客户端凭据，只附带 apigw 服务令牌；需认证的方法缺凭据或凭据无效直接 401 | 已核对 v2.33.0 源码：中间件在 `ServeMux.handleHandler` 内、生成的 handler 之前执行，可替换 `*http.Request`（删除请求头）后交给 handler；`Pattern.String()`（`pattern.go:276`）输出 `google.api.http` 的模板语法，单段变量为 `{x=*}`，`httpx.gatewayRoute` 已把它规范化为 `{x}`（P-B 导出为 `GatewayRoute`） |
| D3 | 认证中间件在 apigw 私有 ctx 键中写入「认证结果」，只有两种取值：已认证主体（用户或应用，可能已按代租户改写），或匿名路由命中后写入的显式匿名标记。每个后端连接的 `grpcx.TokenSource`（受众取登记表：iam 为 `iot-internal-iam`，其余 `iot-internal`）按以下规则处理：有主体时按受众签发内部主体令牌；只有匿名标记时返回该受众的 apigw 服务令牌（`authn.ServiceTokenSource`，`sub = apigw`）；两者都没有时返回 `INTERNAL`（`errorx.Internal`，reason `INTERNAL`，对外 500），不发出任何 `x-iot-principal`，同时计数 `iot_apigw_outbound_token_errors_total{reason="no_auth_result"}` 并记录一条 ERROR 日志（这是实现缺陷，需要告警）。不使用 `principal.WithToken`。另挂一个出站拦截器，只保留白名单 metadata（第 8.3 节），因此 grpc-gateway 追加的 `authorization`、`x-forwarded-for`、`x-forwarded-host` 与 `idempotency-key`、`x-tenant-id` 都不出站。客户端 `Grpc-Timeout` 在 HTTP 层删除；请求方法不可改写：`X-HTTP-Method-Override` 与 path length fallback 分别由 `runtime.WithDisableHTTPMethodOverride()`、`runtime.WithDisablePathLengthFallback()` 禁用（P-B）。`X-Tenant-Id` 由 apigw 校验并改写主体，不再转发 | `grpcx.Dial` 的 `propagationInterceptor` 在 ctx 没有 `principal.Token` 时调用 `TokenSource.Token(ctx)`（`pkg/grpcx/client.go:146`）；不读 `principal.From(ctx)`，避免 `mq.Consumer` 注入的 `system:apigw` 主体被误签（pkg.md 22.4）。兜底为服务令牌会以没有 scopes、没有租户的 SERVICE 主体调用后端；在各服务启用 `WithStrictServiceScopes` 之前，authz 会放行这类主体，`CheckTenant` 与 `ScopeFilter` 也不限制它（iam.md D7 剩余风险），因此必须 fail closed。apigw 自身调用 iam 内部接口走独立连接 `iam_internal`（第 8.5 节），不受此规则影响。方法覆盖本身依赖 path length fallback（`mux.go:492`）；不关回退时 D2 中间件会用 POST 去查 GET 路由，查不到就 fail closed 返回 500，匿名攻击者可借此稳定制造 5xx；保留 `WithDisableHTTPMethodOverride` 是为了写明意图，代价为零 |
| D4 | 会话吊销、uv 下限、纪元与租户封禁放在 apigw 自有 Valkey（多副本共享，单个 durable 即全部副本生效）。每个已认证请求以**一次 pipeline 往返**读取 sid 吊销标记、uv 下限、纪元、`(本人租户, 目标租户, _synced)` 封禁字段；AK 请求在 nonce 之后的同一次 pipeline 读取封禁字段与纪元（纪元同时是 nonce 表的恢复纪元，第 5.2 节）。写入均为单键操作。吊销条目与纪元以 hash tag `{rev}` 固定在同一 slot，封禁标记与条目同键，丢失检测在单机、Sentinel、Cluster 下都成立；已认证请求的 pipeline 最多访问两个分片（`{rev}` 所在分片与封禁哈希所在分片），由 go-redis 按节点拆分并行发送。键前缀统一 `iot:apigw:*`，另有 `iot:rl:apigw:*`、`iot:nonce:apigw:*`。每一次 Valkey 调用由 data 层代码常量 `stateValkeyCallTimeout = 200ms` 的 context 限定（覆盖取连接、建连重拨与命令重试），包括状态 pipeline、纪元初始化脚本、nonce 的 `Claim`（apigw 调用 `ValkeyNonceStore.Claim` 前自行套 context，`pkg/authn` 内部不设上限）、幂等占位 / 写入 / 释放脚本、全量重建写入；两个消费者的写入在此之上加 `WAITAOF` 等待（ADR-0031 约定 7）。超时与其他错误一律按 `UNAVAILABLE` 处理并计入 `iot_apigw_state_store_errors_total`：读失败 fail closed（503 + 告警）；限流经 `ratelimit.Fallback` 降级到进程内 | 主会话方向为「Lua 或 pipeline」；多键 Lua 在 Cluster 下要求同一 slot，读取改用 pipeline；hash tag 使「纪元与吊销条目一起丢失」在 Cluster 下仍成立（ADR-0031 约定 1、6）。go-redis 默认的 `dial_timeout` 5s、`max_retries` 3 与 `pool_timeout` 会让 Valkey 黑洞或连接池耗尽时单条命令耗时数秒，已认证请求会拖到 5 秒截止时间变成 504 并堆积在途请求，因此沿用 iam 的单次调用上限（`services/iam/internal/data/valkey.go` 的 `authValkeyCallTimeout`），不新增配置项 |
| D5 | 吊销表丢失以「纪元 + 强制刷新」恢复；两个 durable 以 `DeliverNew` 创建；`apigw-dom-token` 将新建或检测到序号缺口时、以及消息转入 DLQ 时覆盖纪元（ADR-0031，部分取代 ADR-0026 约定 4 末项）；纪元同时作为 AK/SK nonce 表的恢复纪元（ADR-0031 约定 8） | 不需要临时 consumer 与额外授权；恢复期间由 iam 按会话状态判定刷新，已吊销会话无法刷新 |
| D6 | 租户封禁按 `aggregate_version` 只接受更大版本（单键 Lua 比较写入），事件另设跳变上限 `tenant_state.max_version_jump`（第 6.2 节）；表是否可信只看 `_synced`：缺失时已认证请求 503 并触发异步重建（任一副本，合并幂等，不用 leader）。并发重建共用哈希实例标识 `_gen`（首个重建以 `HSETNX` 写入），互不作废，各副本的重建在 finish 比对 `_gen` 成功即完成，得到 `lost`（表中途丢失）时按失败处理并退避重试；在已同步的表上重建（启动、周期对账、DLQ、未知租户、版本跳变）不影响请求。就绪不等待重建：`apigw-dom-tenant` 将新建或删除消息可能超出覆盖时刻时删除 `_synced` 与 `_gen`（fail closed 直到重建完成），其余情况启动后异步重建。表已同步但请求涉及的租户（代租户目标租户，或主体本人租户）不在表中时，按 iam 契约「遇到未知租户时回源」触发一次全量重建（复用每副本 singleflight 与 `rebuild_min_interval`），并同步等待，时长取 `tenant_state.unknown_wait`（默认 1s，且不超过请求剩余截止时间的 20%）。不订阅 `tenant.updated`（`open_api` 关闭已由 `app.changed` 的租户级失效覆盖）。**补充**：durable 过滤增加 `dom.iam.tenant.created`，使表中包含全部租户，代租户时据此校验目标租户存在 | 偏离：主会话方向只列 disabled / enabled。理由：没有 `created`，全量重建之后新建的租户不在表中，代租户无法区分「新建租户」与「不存在的租户」，padm 的拼写错误会把数据写进不存在的租户（iam 的 `WithTenant` 不校验租户存在） |
| D7 | AK/SK：apigw 内实现带缓存的 `ResolveAccessKey`（进程内 ≤ 60 秒、不越过 `expire_time`；`ACCESS_KEY_NOT_FOUND` 不缓存，`UNAVAILABLE` / `INTERNAL` 不缓存）与 `authn.SecretLookup` 适配。缓存未命中、回源之前有两道本地关卡：租户段预过滤（读封禁哈希中 AK 租户段与 `_synced`：`_synced` 缺失 503 并触发重建；租户不在表中或已停用 401 `SIGNATURE_INVALID`，不调用 iam），以及回源限额（按 IP 的 `akres` 层 + 每副本进程内全局令牌桶，第 8.6 节）；回源 ctx 与请求解耦，总预算 `iam_internal.timeout`（1s，含重试），按 AK、失效代数与客户端 IP 合并并发（singleflight `DoChan`）；`app.changed` 经 `iamclient.NewBroadcast` + `NewAppChangedHandler` 失效，重连清空。校验顺序：头部格式 → 时间窗 → 解析 AK（缓存）→ HMAC → **来源 IP 白名单** → nonce → 租户封禁 → 租户 / 应用限流。应用主体 `ID = app_id`、`pv = 0`。解析返回 `UNAVAILABLE`（iam 或 KMS 不可用）对外 503 并告警，不伪装为签名错误 | 偏离：主会话方向与 iam §6.4 把 IP 白名单放在验签之前。理由：在验签之前返回不同的原因，会让只知道 AK（AK 不是机密，会出现在请求头与日志中）而不持有 SK 的人借响应区分「AK 存在且受白名单限制」，并获知白名单的存在；放在 HMAC 之后、占用 nonce 之前，仍不消耗 nonce，HMAC 本身开销可忽略。需要 `AKSKVerifier` 增加「签名通过后的检查」钩子（P-B），iam.md §6.4 同步修订，`app_service.proto` 中 `ip_allowlist` 注释由 T5 修订。`ACCESS_KEY_NOT_FOUND` 不缓存（新签发的 AK 必须立即可用），随机 AK 洪泛由预过滤与回源限额挡在 iam 之前。AK 是否存在不在保护范围内（时序可区分），保护对象是白名单配置 |
| D8 | 不做 `perm_ver` 早期拒绝，不订阅 `dom.iam.permission.changed`（ADR-0031，部分取代 ADR-0026 约定 6）；只为后端不审计的代租户请求发布审计（ADR-0032） | 第 3 节；早期拒绝需要 apigw 维护每租户版本表，收益只是少一次后端调用（ADR-0031，部分取代 ADR-0026 约定 6）；NATS 授权不含 `dom.iam.permission.changed` 订阅与 `$JS.API.STREAM.INFO.AUDIT`（T6 删除），保留 `audit.apigw.>` 发布 |
| D9 | 分层限流：IP（全部请求，认证前）→ 匿名路由 IP（按路由表中的匿名限流类别分为登录类与刷新类两个桶）→ AK 回源（缓存未命中时，按 IP + 每副本全局）→ 租户 → 用户或应用（应用取 `rate_limit`，空用默认）→ 幂等记录预算（租户 + 全局，按 KiB 计，第 8.6 节）；`pkg/ratelimit` 的 Valkey GCRA + `Fallback` 进程内；超限 429 `RATE_LIMITED`（`retry_after_ms`）+ `Retry-After` 头 | ADR-0023、ERR-32；由粗到细，被细粒度层拒绝的请求在粗粒度层多计一次（GCRA 不回滚），可接受。刷新单独计数：纪元重置时同一出口 IP 下大量会话同时刷新，不能耗尽登录与验证码的 IP 额度 |
| D10 | 幂等由 apigw 统一处理（API-82 结论）：对已认证、非 GET 请求的 `Idempotency-Key`，以「租户 + 主体 + HTTP 方法与路由模板 + 键」的哈希为 Valkey 键保存「请求摘要 + 状态码 + 响应体 + Content-Type」24 小时；重复且摘要一致回放（带 `Idempotent-Replayed: true`），摘要不同 `IDEMPOTENCY_KEY_REUSED`（400），处理中 `CONFLICT`（409）。结果按「请求是否已写到后端连接上」与「后端是否明确返回了表示未执行的状态」分三类（第 8.6 节）：确定结果（2xx 与确定性 4xx）complete；确定未执行（请求未写出；后端明确返回（有 `InTrailer`）的 `UNAUTHENTICATED`、`UNAVAILABLE`、`RESOURCE_EXHAUSTED`、`ABORTED`、`UNIMPLEMENTED`）release；结果未知（请求已写出后超时、传输中断、后端返回 `INTERNAL` 类，或后端已发出响应头之后在本地失败）mark_unknown，保留 `idempotency.ttl`，重复请求返回 409 `outcome_unknown`。判定依据是每个后端连接上额外挂的 `stats.Handler` 记录的 `*stats.OutPayload`（请求已写出）、`*stats.InHeader`（后端已发出响应头：后端返回错误状态时只发 trailer，收到响应头之后的失败发生在本地，如响应超过 apigw 客户端的接收上限，按结果未知处理）、`*stats.InTrailer`（状态来自后端）与 `*stats.End` 的最终状态码（同为 409 的 `ABORTED` 与 `ALREADY_EXISTS` 只能按状态码区分）；已占位的请求以 `context.WithoutCancel` 加原截止时间转发，客户端断开不取消后端调用。幂等记录受租户与全局字节预算约束（第 8.6 节）。**补充**：匿名路由忽略该头（不缓存令牌）；响应中可能输出 `SENSITIVITY_SECRET` 字段（不计 `INPUT_ONLY` 字段）的路由（当前全集以第 8.2 节第 7 条的路由表一致性测试为准：iam 的 `CreateAccessKey`、`RotateAccessKey`，product 的 `ResetProductSecret`、`RevealProductSecret`，device 返回明文密钥或预签名 URL 的 8 个方法以及 pki 的 `GenerateDeviceCertificate`）只记录「已完成」不保存响应体，重复请求返回 `CONFLICT`（`idempotency_state = completed_not_replayable`）；响应体超过上限或超出字节预算的同样只记「已完成、不可回放」。匿名路由（`Login`、`RefreshToken`、`ChangeExpiredPassword` 的响应含令牌）本来就忽略 `Idempotency-Key` | 偏离：主会话方向未区分含密钥的响应与结果未知。理由：回放需要把 SK 明文存进 Valkey 24 小时，违背「敏感字段落库须信封加密」的意图（AGENTS.md §8）；超时、中途断连正是客户端最可能带同一键重试的场景，而 iam 不对 `request_id` 去重（iam Q6），释放占位会让后端再执行一次。首次请求得到确定结果后，重复请求不会再执行；结果未知时保留记录，不再执行。剩余窗口只有 apigw 崩溃或记录写入失败（R-5） |
| D11 | 错误原因：令牌类新增 `SESSION_REVOKED`（会话已结束，重新登录）与 `TOKEN_REFRESH_REQUIRED`（授权已变化或吊销表恢复中，刷新后重试）到 `iot.authn.v1`，`pkg/authz.ErrStalePermission` 改用后者；网关传输类新增 `ROUTE_NOT_FOUND`、`METHOD_NOT_ALLOWED`、`REQUEST_BODY_TOO_LARGE` 到 `iot.common.v1`，其中后两项没有对应的 gRPC 状态码，固定的 405 / 413 由新增的枚举值选项 `(iot.common.v1.http_status)` 声明，错误码文档生成器与 `pkg/httpx.ErrorWriter` 读取同一来源；apigw 专有判定新增 `iot.apigw.v1.ApigwErrorReason`（`APP_IP_DENIED`、`IDEMPOTENCY_KEY_REUSED`）；租户停用与目标租户不存在复用 iam 的 `TENANT_DISABLED`、`TENANT_NOT_FOUND`。客户端据 reason 区分「去刷新」（`TOKEN_EXPIRED`、`TOKEN_REFRESH_REQUIRED`）与「重新登录」（其余 401） | 偏离：主会话方向为新增 `apigw/v1` 枚举。理由：令牌结论由 `pkg/authn`、`pkg/authz` 与 apigw 共用，放在 apigw 域会让 pkg 依赖网关域；路由类原因由 `pkg/httpx` 产生，任何 HTTP 入口都会用到，属于公共原因（ERR-10）。`authn` 的两个新值与哨兵错误必须同一提交加入（`pkg/authn` 的一致性测试遍历枚举），因此放在 P-B；本次只提交 `common` 与 `apigw` 的新值，以及 `annotations.proto` 的 `http_status` 选项、`errors.proto` 的标注与 `tools/cmd/errcodes` 读取该选项（否则生成的错误码文档会按类别把两者标成 501 / 400） |
| D12 | OpenAPI：T5 给 iam 每个对外 proto 补文件级 `openapiv2_swagger`（标题、版本、Bearer JWT 与 AK/SK 安全方案）；api 模块新增 `api/openapi.go`（`//go:embed gen/openapi`）；apigw 启动时只合并**已登记服务**所在文件的 `*.swagger.json`（`internal_service`、`events`、`errors`、`types`、`testing` 自然排除），按 AuthRule 为每个操作写入 `security`（匿名为 `[]`，其余按主体类型列出 BearerAuth / AccessKeyAuth），补统一错误体定义；protoc-gen-openapiv2 开启 `expand_slashed_path_patterns=true`（`api/buf.gen.yaml`，API-150），使 `{name=users/*}` 等路径展开为 `/api/v1/users/{user}`，各文件的路径不再重复；只影响生成的文档，grpc-gateway 路由不变；北向提供 `/docs/openapi.json` 与 Swagger UI（`github.com/swaggest/swgui` v1.8.9 的 `v5emb`，Apache-2.0，内嵌 swagger-ui v5.32.8；依赖 `vearutop/statigz`，MIT），由 `features.api_docs` 控制。SEC-72 不受影响：JWKS 由 `RemoteJWKS` 缓存直接输出（不反向代理），Swagger UI 只是静态资源，均不需要在 `services/` 中书写 `http.Client` 或 `ReverseProxy` | API-151；`go:embed` 不能引用其他模块的目录，所以嵌入放在 api 模块；swgui 最近发布 2026-07，维护中 |
| D13 | pkg 补强单独成为前置任务 P-B（第 18 节）：只列 apigw 真正需要的项（含 `UserTokenVerifier.Verify` 校验令牌寿命 `exp − iat ≤ ttl`，第 6.1 节） | 参照 iam 的 P-A1 |
| D14 | 任务拆分：P-B → T1 → T2 / T3 → T4 → T5 → T6（第 18 节） | — |
| D15 | 分层：service（HTTP 中间件与装配胶水）、biz（纯判定，覆盖率 ≥ 70%）、data（Valkey、iam 客户端、缓存）；没有 PostgreSQL，`cli.Spec.Migrate` 为 nil（不注册 `migrate`） | `pkg/app/cli/cli.go`：`Migrate != nil` 时才注册 |
| D16 | 按目标签发受众只区分 iam 与其他服务（N-13 评估结论） | 后端之间经 grpcx 透传 apigw 签发的用户令牌（`pkg/grpcx/client.go:146`），若每个服务一个受众，透传到第二个服务即被拒；横向重放由各服务的 `WithStrictServiceScopes` 与调用方白名单收敛（iam N-13） |

## 5. 关键流程

### 5.1 用户访问令牌（JWT）

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant H as apigw HTTP 链
  participant M as 认证中间件（grpc-gateway 内）
  participant V as Valkey
  participant B as 后端（iam 等）
  C->>H: GET /api/v1/users（Authorization: Bearer AT）
  H->>H: RequestID、Tracing、AccessLog、CORS、还原客户端 IP、IP 层限流、截止时间 5s
  alt IP 层超限
    H-->>C: 429 RATE_LIMITED + Retry-After
  end
  H->>M: grpc-gateway 匹配路由 GET /api/v1/users
  M->>M: 路由表 → /iot.iam.v1.UserService/ListUsers（需认证）
  alt 缺少凭据或同时带 Bearer 与 AK 头
    M-->>C: 401 UNAUTHENTICATED
  end
  M->>M: UserTokenVerifier.Verify（RemoteJWKS 缓存公钥）
  alt 格式、签名、iss、aud、typ、kid 无效，缺 iat 或 exp，或 exp − iat 超过 user_token.ttl
    M-->>C: 401 TOKEN_INVALID
  else 已过期
    M-->>C: 401 TOKEN_EXPIRED
  else 未知 kid 且 JWKS 拉取失败
    M-->>C: 503 UNAVAILABLE
  end
  M->>V: pipeline（每次调用 ≤ 200ms）：EXISTS {rev} sid 键、GET {rev} uv 键、GET {rev} 纪元、HMGET 封禁哈希（本人租户、_synced）
  alt Valkey 读失败或超时
    M-->>C: 503 UNAVAILABLE（iot_apigw_state_store_errors_total）
  else _synced 缺失
    M-->>C: 503 UNAVAILABLE + Retry-After 1（触发异步全量重建）
  else sid 已吊销
    M-->>C: 401 SESSION_REVOKED（重新登录）
  else 本人租户不在表中
    M->>M: 触发重建并等待（singleflight，≤ unknown_wait）
    alt 重建后出现
      M->>M: 按正常或停用继续判定
    else 重建后仍缺失、超时或重建失败
      M-->>C: 503 UNAVAILABLE + Retry-After 1（auth result tenant_unknown）
    end
  else 本人租户已停用
    M-->>C: 400 TENANT_DISABLED
  else uv 小于下限，或纪元未满 20 分钟且 iat 早于纪元加余量
    M-->>C: 401 TOKEN_REFRESH_REQUIRED（刷新后重试）
  end
  M->>M: 租户层、用户层限流
  alt 超限
    M-->>C: 429 RATE_LIMITED + Retry-After
  end
  M->>M: claims.Principal() 作为认证结果放入 apigw 私有 ctx 键，删除 Authorization
  M->>B: AnnotateContext 后经 gRPC 客户端：TokenSource 签发 60s 令牌（受众 iot-internal-iam），出站只留白名单 metadata
  B-->>M: 响应或 status（ErrorInfo.domain = iam.iot）
  M-->>C: 200 JSON，或统一错误体（保留后端 reason 与 domain）
```

- 纪元缺失（吊销表丢失后的第一个请求）时，该请求以单键脚本初始化纪元（`SET NX`，值取 Valkey `TIME`）后按新纪元判定，必然得到 `TOKEN_REFRESH_REQUIRED`（第 6.1 节）。
- 用户主体由 `(*authn.UserClaims).Principal()` 构造（`pkg/authn/user.go:55`，不含 `uv`、`amr`）。
- 本人租户不在表中，说明 iam 签发了凭据而列表里没有该租户（正常情况下不会出现）：按 iam 契约「遇到未知租户时回源」同步等待一次重建；对账后仍缺失时返回 503 并计数告警（`IotApigwUnknownTenant`），不默认放行，也不返回 404。等待规则与第 5.4 节相同。
- 访问令牌寿命：`Verify` 拒绝缺 `iat` / `exp` 或 `exp − iat > user_token.ttl` 的令牌（P-B），由此保证每个被接受的令牌都先于吊销条目与纪元窗口过期（第 10 节 `revocation.entry_ttl` 的校验）。

### 5.2 AK/SK

APP 调用 P3 公开接口时必须具备完整的签名身份。直连入口从 TLS 连接确认 HTTPS，代理入口只接受来自 `gateway.trusted_proxies` 的单值 `X-Forwarded-Proto: https`。代理须覆盖转发头并保留外部 Host、路径和正文原字节。入口校验后删除转发头，可信来源地址通过 `x-iot-client-ip` 传给后端。签名时间偏差最多 5 分钟，若 `aksk.window` 更短则取较短值。拒绝重复签名头、混用 Bearer、代租户与伪造内部主体的头。

iam 返回的 `access_key_ref` 是密钥记录 UUID，`app_revision` 是正整数。两者进入同一条 AK 缓存记录，经短期内部主体令牌传给后端，业务服务据此复核真实授权。部分缺失或格式错误的结果不入缓存。旧 iam 同时缺少两项时，仅原有接口可继续使用该解析结果。原始 AK、SK 和签名头不会转发。

Webhook、签票、拉取、确认、否定确认和续租仅接受签名 APP。验签与限流通过后按原正文严格解析，不接受附加查询串、未知字段、额外 JSON 值或与 URL 冲突的目标。Webhook 的 `sourceEventId` 和可选 `requestId` 使用 UUIDv4。`inputJson` 必须是 1 B～64 KiB 的单个 UTF-8 对象，拒绝重复键和超过 16 层的嵌套。业务 schema、APP 白名单和 7 天业务键在 rule 核实。重新签名时更换 nonce，保持业务事件 ID。

```mermaid
sequenceDiagram
  autonumber
  participant A as 应用
  participant M as 认证中间件
  participant K as AK 缓存（进程内）
  participant I as iam InternalService
  participant V as Valkey
  participant B as 后端
  A->>M: GET /api/v1/users:batchGet（X-Iot-AccessKey、Timestamp、Nonce、Signature、Signature-Version）
  M->>M: AKSKVerifier.Verify：头部格式、时间窗 ±5 分钟
  alt 头缺失、格式或版本非法
    M-->>A: 401 SIGNATURE_INVALID
  else 时间戳超出时间窗
    M-->>A: 401 SIGNATURE_EXPIRED
  end
  M->>K: SecretLookup.SecretKey(AK)
  alt 未命中（或已过期、已被 app.changed 失效）
    K->>K: 记下失效代数，按 AK、代数与客户端 IP 进入共享调用；共享调用开始时再查一次缓存，已写入则直接返回
    K->>V: HMGET iot:apigw:tenant:states（AK 租户段 tenant32、_synced）
    alt _synced 缺失
      M-->>A: 503 UNAVAILABLE + Retry-After 1（触发重建）
    else 租户不在表中或已停用
      M-->>A: 401 SIGNATURE_INVALID（不调用 iam，resolve result precheck_rejected）
    else Valkey 读取失败
      M-->>A: 503 UNAVAILABLE
    end
    K->>K: 回源限额：akres 层（按 IP）与每副本全局令牌桶
    alt 超过 IP 层限额
      M-->>A: 429 RATE_LIMITED + Retry-After
    else 超过全局限额
      M-->>A: 503 UNAVAILABLE + Retry-After（resolve result throttled）
    end
    K->>I: ResolveAccessKey（apigw 服务令牌，受众 iot-internal-iam；回源 ctx 与请求解耦，总预算 1s 含重试；按 AK、失效代数与客户端 IP 合并并发）
    alt ACCESS_KEY_NOT_FOUND
      I-->>K: NOT_FOUND（不缓存）
      M-->>A: 401 SIGNATURE_INVALID
    else UNAVAILABLE 或 INTERNAL（iam、KMS 故障）
      I-->>K: 错误（不缓存，iot_apigw_access_key_resolves_total 计 unavailable）
      M-->>A: 503 UNAVAILABLE + Retry-After
    end
    I-->>K: SK、租户、app_id、access_key_ref、app_revision、角色、scopes、数据范围、白名单、限流、expire_time
    K->>K: 缓存到 min(60s, expire_time)，期间若有失效则不写入
  end
  M->>M: 读请求体（≤ gateway.max_body_bytes）并以 HMAC-SHA256 常量时间比较
  alt 签名不匹配
    M-->>A: 401 SIGNATURE_INVALID
  end
  M->>M: 签名通过后的钩子：来源 IP（SEC-67 还原）在 ip_allowlist 内
  alt 不在白名单
    M-->>A: 403 APP_IP_DENIED（不占用 nonce）
  end
  M->>V: nonce SET NX PX 10m（iot:nonce:apigw:AK:nonce）
  alt 已存在
    M-->>A: 401 NONCE_REPLAYED
  else Valkey 失败
    M-->>A: 503 UNAVAILABLE
  end
  M->>V: pipeline：HMGET 封禁哈希（应用租户、_synced）+ GET {rev} 纪元
  alt 租户已停用
    M-->>A: 400 TENANT_DISABLED
  else 纪元未满 2 × 时间窗且 X-Iot-Timestamp 早于纪元加余量
    M-->>A: 401 SIGNATURE_EXPIRED（nonce 表恢复窗口，客户端重签）
  else 带 X-Tenant-Id
    M-->>A: 403 TENANT_MISMATCH
  end
  M->>M: 租户层、应用层限流（rate_limit 为空时取 ratelimit.app_default）
  M->>B: 应用主体（Type APP，ID = app_id，pv = 0，roles、scopes、ds、orgs 取自缓存条目）签发 60s 令牌
  B-->>A: 响应
```

- `SecretLookup` 适配器把解析到的条目放进本请求的上下文容器，签名后钩子与主体构造都从该容器读取，不再查缓存，避免两次读取之间被广播失效造成不一致。
- 时间窗在解析 AK 之前判定，过期签名不触发 iam 调用；格式明显不符（不是 `ak1-` 前缀加 32 位十六进制租户段）的 AK 直接 `SIGNATURE_INVALID`，不调用 iam。
- AK 缓存未命中时，先查一次租户状态表（多一次 Valkey 往返，缓存命中的请求没有这一步）；租户不在表中或已停用的 AK 不回源。停用时也返回 `SIGNATURE_INVALID`，与 iam 统一返回 `ACCESS_KEY_NOT_FOUND` 的语义一致，不额外泄露租户状态。新建租户在 `tenant.created` 被消费之前（通常小于 5 秒）不在表中，此时用该租户的 AK 会得到 401，重试即可；这个窗口内基本不可能已经建好应用、开通 `open_api` 并签发 AK。预过滤是认证前的路径，遇到未知租户不触发重建（避免未认证的请求驱动重建），漏掉的 `tenant.created` 由周期对账补齐（第 5.7 节）。
- 回源限额只在缓存未命中且确实要回源时消耗：超过 IP 层返回 429，超过每副本全局令牌桶返回 503，不伪装成签名错误。受攻击期间，缓存未命中的合法 AK 首次请求可能被拒，可以重试；已命中缓存的 AK 不受影响。
- 预过滤、回源限额与 `ResolveAccessKey` 都在按 AK、失效代数与客户端 IP（规范化：IPv4 原样、IPv6 /64）合并的共享调用内执行：同一 AK、同一 IP 的并发未命中只读一次租户状态、只消耗一次 `akres` 配额，结果（含 429 / 503）由该组等待者共享；不同 IP 各自回源，一个 IP 的 `akres` 超限不会让其他 IP 的请求得到 429（只知道 AK 的人无法借自己 IP 的超限拒绝该 AK 在其他 IP 上的请求）。这样 `app.changed` 失效之后同一应用的并发请求不会被 `akres` 的突发上限误拒，并发回源数仍受每副本全局令牌桶约束。
- 失效代数在进入共享调用之前记下并作为合并键的一部分：失效之后到达的请求不加入失效之前开始的共享调用，拿不到失效之前从 iam 读到的结果；共享调用写入缓存时代数已变则不写入。共享调用开始时再查一次缓存（不计命中率）：上一个共享调用可能在本请求未命中之后、进入合并之前已写入缓存，此时不再消耗预过滤、回源限额与 iam 调用。
- 签名通过后读到应用租户不在表中（缓存命中而表中漏掉了该租户，正常情况下不会出现）时，按第 5.1 节「本人租户不在表中」的规则回源等待；对账后仍缺失返回 503 并计数告警。
- nonce 表恢复（ADR-0031 约定 8）：`X-Iot-Timestamp` 已被签名且经 `Verify` 校验，中间件在 `Verify` 返回后读取并比较，不需要修改 `pkg/authn` 接口。纪元缺失时按第 5.1 节同样初始化。
- 已知行为（0033 §2.4）：角色数据范围变化不发布 `app.changed`，应用主体的 `ds` / `orgs` 最长滞后到缓存过期（≤ 60 秒）。

### 5.3 匿名方法（登录、刷新、验证码、改过期口令）

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant H as apigw HTTP 链
  participant M as 认证中间件
  participant I as iam AuthService
  C->>H: POST /api/v1/auth:login（可能带伪造的 X-Forwarded-For 与无关的 Authorization）
  H->>H: 对端不在 trusted_proxies 时客户端 IP 取对端地址，删除 XFF 等转发类头
  H->>H: IP 层限流
  H->>M: 路由表 → /iot.iam.v1.AuthService/Login（allow_anonymous）
  M->>M: 匿名路由 IP 层限流：登录类（GenerateCaptcha、Login、ChangeExpiredPassword）用 anon 桶，RefreshToken 用单独的 anon_refresh 桶
  alt 超限
    M-->>C: 429 RATE_LIMITED + Retry-After
  end
  M->>M: 忽略并删除 Authorization 与 AK 签名头，不建立主体，写入匿名标记，忽略 Idempotency-Key 与 X-Tenant-Id
  M->>I: TokenSource 读到匿名标记，返回 apigw 服务令牌（sub = apigw，受众 iot-internal-iam）+ x-iot-client-ip、x-iot-user-agent
  I->>I: 只在 apigw kid、受众正确时采信客户端 IP，执行登录 IP 白名单、锁定与 iam 内部限流
  I-->>C: 200 AuthTokens，或 LOGIN_FAILED、LOGIN_IP_DENIED 等（原样转发）
```

### 5.4 代租户（X-Tenant-Id）

```mermaid
sequenceDiagram
  autonumber
  participant P as 平台管理员（padm）
  participant M as 认证中间件
  participant V as Valkey
  participant G as 租户表重建（singleflight）
  participant A as 代租户审计中间件
  participant I as iam
  participant N as NATS AUDIT
  P->>M: GET /api/v1/users（Bearer AT，X-Tenant-Id T）
  M->>M: 校验 JWT（同 5.1）
  alt 主体不是 padm 用户（含应用主体）
    M-->>P: 403 TENANT_MISMATCH
  else X-Tenant-Id 不是规范 UUID
    M-->>P: 400 INVALID_ARGUMENT（metadata header = X-Tenant-Id）
  end
  M->>V: 同一次 pipeline 额外读取目标租户 T 的封禁字段
  alt 目标租户不在表中
    M->>G: 触发重建并等待（singleflight，≤ unknown_wait）
    alt 期间任一重建完成后表中出现 T
      G-->>M: 继续
    else 本请求到达后开始的重建已完成，T 仍不存在
      M-->>P: 404 TENANT_NOT_FOUND（metadata tenant_id）
    else 等待超时（期间完成的重建都未出现 T，且本请求到达后开始的重建未完成）或重建失败
      M-->>P: 503 UNAVAILABLE + Retry-After 1
    end
  else 目标租户已停用且方法不是 GET
    M-->>P: 400 TENANT_DISABLED（FAILED_PRECONDITION，无 metadata）
  end
  M->>M: T 等于本人租户时不改写，否则构造主体：tid = T，htid = 本人租户，padm = true，roles 为空，pv = 0，ds = ALL，sid 不变
  M->>M: 租户层限流按目标租户 T，用户层按本人
  M->>A: 认证结果（代租户主体）
  A->>I: 内部令牌（受众 iot-internal-iam），不转发 x-tenant-id
  I->>I: 只从主体取租户；audit = true 的方法由 iam 写审计，actor_tenant_id 取 htid
  I-->>A: 响应（被捕获，暂不写回）
  opt 代租户且 AuthRule.audit = false
    A->>N: 同步发布 audit.apigw.delegation.access 并等待 PubAck
    alt 发布失败或超时
      A-->>P: 503 UNAVAILABLE（丢弃后端响应，iot_apigw_delegation_audit_total 计 error）
    end
  end
  A-->>P: 后端响应
```

- 代租户的目标租户已停用时，GET 放行（供平台人员只读调查），其余方法返回 `TENANT_DISABLED`。依据是 errors.proto 中 `TENANT_DISABLED` 的定义「拒绝该租户内的写操作」。iam 对停用租户只拒绝登录与刷新（`services/iam/internal/biz/auth_login.go:144`、`auth_refresh.go:247`），租户内写操作的拦截由 apigw 负责。启用租户经平台租户的 `TenantService` 调用，不经代租户，不受影响。处置被攻破的租户管理员时，先启用租户，再立即代租户执行强制下线或重置口令；启用会保留 `sessions_not_before`，停用前的会话仍不能刷新。目标租户的封禁字段沿用同一次 pipeline 读取，不增加往返。
- 新建租户在 `tenant.created` 被消费之前不在表中，此时按上述规则同步回源，正常情况下请求直接成功。等待期间任一重建完成后表中出现该租户即放行；只有本请求到达后开始的重建确认租户不存在时才返回 404，避免把未同步的情况当成确定性 4xx 写进幂等缓存（D10）。等待时长取 `tenant_state.unknown_wait`（默认 1s，且不超过请求剩余截止时间的 20%）；重建复用每副本 singleflight 与 `rebuild_min_interval`，受最小间隔限制只能复用本请求到达之前开始的重建时，结果不能证明「不存在」，按 503 处理。重建期间 `_synced` 保持不变，表不会进入未同步状态（第 6.2 节）。

**代租户审计**（ADR-0032，SEC-51）

- 范围：主体带 `htid`（代租户改写过，T 不等于本人租户）且路由的 `AuthRule.audit = false`；`audit = true` 的方法由后端审计，apigw 不重复写。P1 中 `audit = false` 的已认证方法全部是 GET；`BuildRoutes` 单测断言「已认证且非 GET 的路由都带 `audit = true`」，新服务登记出现例外时测试失败，由设计评审决定（非 GET 的结果在发布失败时已经生效，不能简单改成 503）。
- subject：`audit.apigw.delegation.access`（`mq.AuditSubject("apigw", "delegation", "access")`），`ce-type` 与 `Nats-Msg-Id` 按 ADR-0028 填写（`Nats-Msg-Id` = 记录 `id` = `ce-id`）。消息体 `iot.event.v1.AuditRecord`：

| 字段 | 取值 |
|---|---|
| `id`、`occur_time` | UUIDv7 与同一次时钟读数 |
| `source` | `apigw`（与 subject 第 2 段一致，iam-audit 校验） |
| `tenant_id` | 目标租户 T（与 `ce-tenant` 相同） |
| `actor`、`actor_tenant_id`、`session_id` | padm 用户；`htid`（平台租户，iam-audit 据此在平台租户另存副本）；`sid` |
| `method`、`permission`、`action` | RPC 全名；AuthRule 的权限码；固定为 `access`（iam-audit 要求 `action` 等于 subject 末段，具体的读操作由 `method` 区分） |
| `resource_type`、`resource_name` | 路由模板；路径变量，只有一个时为其值，多个时写成 `名=值` 并以 `&` 连接，没有时为空 |
| `result`、`error_reason` | 拟写回客户端的响应：HTTP 状态小于 400 为成功，否则为失败及错误体的 reason |
| `request_id`、`trace_id`、`client_ip` | 照填（客户端 IP 为 SEC-67 还原结果） |
| `old_value`、`new_value`、`changed_fields` | 为空：不读取、不记录请求体或响应体 |

- 可靠性：apigw 没有数据库，读请求也没有业务事务，所以这条记录不走 outbox，改为 JetStream 同步发布并等待 PubAck（发布超时取请求剩余截止时间与 `nats.publish_timeout` 的较小者）。发布时机在拿到后端响应之后、写回客户端之前；发布失败时 fail closed：丢弃后端响应，返回 503 `UNAVAILABLE`，不放行未审计的跨租户读取。后端用尽请求截止时间时没有剩余时间发布，同样返回 503 而不是 504，不返回后端数据，也没有审计记录。apigw 不重试发布；客户端重试是新的请求，另写一条记录。iam-audit 以（`id`, `created_at`）为主键幂等落库。代租户只限 padm，流量很低，响应缓冲与一次 PubAck 往返的延迟和可用性影响可以接受。

### 5.5 幂等回放

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant M as 幂等中间件
  participant V as Valkey
  participant B as 后端
  C->>M: POST /api/v1/apps（已认证，Idempotency-Key K）
  M->>M: 校验 K（1～128 位 A-Z a-z 0-9 . _ : -），读完请求体，摘要 = SHA-256（方法、路由模板、路径、规范查询串、Content-Type、请求体）
  alt K 格式非法
    M-->>C: 400 INVALID_ARGUMENT（metadata header = Idempotency-Key）
  end
  M->>V: 预算检查（n = 0）：iot:rl:apigw:idem:租户、iot:rl:apigw:idem:all
  alt 任一级预算已耗尽
    M-->>C: 429 RATE_LIMITED（idempotency_state = quota_exhausted）+ Retry-After，不占位、不转发
  else 预算查询失败
    M-->>C: 503 UNAVAILABLE（不转发）
  end
  M->>V: Lua acquire：键 = iot:apigw:idem:租户:哈希（主体、方法与路由模板、K）
  alt 键不存在
    V-->>M: 已占位（state = p，owner、摘要，租期 = 截止时间 + 5s）
    M->>B: 以 WithoutCancel 加原截止时间转发（客户端断开不取消），stats 探针记录 OutPayload、InHeader、InTrailer 与 End 的最终状态码
    B-->>M: 响应（状态码、Content-Type、响应体被捕获）
    alt 2xx 或确定性 4xx，路由可回放、响应体不超过上限且字节预算足够
      M->>V: Lua complete（owner 一致时写入结果，TTL 24h），按记录大小扣减两级预算
    else 路由响应可输出 SECRET 字段、响应体超过上限或超出字节预算
      M->>V: Lua complete（只记已完成与摘要，不保存响应体，扣 1 KiB）
    else 请求未写出，或后端明确返回（有 InTrailer）UNAUTHENTICATED、UNAVAILABLE、RESOURCE_EXHAUSTED、ABORTED、UNIMPLEMENTED
      M->>V: Lua release（owner 一致时删除）
    else 请求已写出后 DEADLINE_EXCEEDED、CANCELLED、没有 InTrailer 的失败（如传输中断）、收到响应头后的本地失败、后端返回 INTERNAL、UNKNOWN、DATA_LOSS，或后端调用成功但写给客户端的不是 2xx（响应转码失败）
      M->>V: Lua mark_unknown（owner 一致时写入 state = u 与摘要，TTL 24h，扣 1 KiB）
    end
    M-->>C: 原响应（客户端已断开则丢弃）
  else 已完成且摘要一致
    V-->>M: 状态码、Content-Type、响应体
    M-->>C: 回放（Idempotent-Replayed: true）
  else 已完成但不可回放
    M-->>C: 409 CONFLICT（idempotency_state = completed_not_replayable）
  else 结果未知且摘要一致
    M-->>C: 409 CONFLICT（idempotency_state = outcome_unknown），客户端先查询资源
  else 摘要不一致
    M-->>C: 400 IDEMPOTENCY_KEY_REUSED
  else 处理中
    M-->>C: 409 CONFLICT（idempotency_state = in_progress）+ Retry-After 1
  else Valkey 失败
    M-->>C: 503 UNAVAILABLE（不转发，避免在无占位的情况下转发）
  end
```

- 回放的是首次请求的原始字节（含首次的 `requestId`），响应头只回放 `Content-Type`。
- 客户端断开只影响响应写回，不影响记录：已占位的请求不随客户端取消，后端返回后照常 complete 或 release，客户端带同一键重试直接得到回放。
- 后端返回 5xx、apigw 截止时间到（504）或传输中途中断时，后端可能已经提交，因此记为结果未知而不是释放占位；客户端收到 409 `outcome_unknown` 后先查询资源，再决定是否换新键重试。后端返回 `UNAVAILABLE`、`RESOURCE_EXHAUSTED`、`ABORTED` 时必须已回滚（API-82），所以这三种可释放。
- apigw 崩溃时没有机会写入 `u`：占位在租期到期后消失，此后的重试可能再次执行；这是租期型锁的已知代价，由租期 = 截止时间 + 5 秒限定窗口（R-5）。complete 或 mark_unknown 写入 Valkey 失败时同样只剩租期，计 `record_failed` 并告警。

### 5.6 吊销事件消费与纪元

```mermaid
sequenceDiagram
  autonumber
  participant N as NATS DOMAIN
  participant G as apigw 任一副本（durable apigw-dom-token）
  participant V as Valkey
  Note over G: 启动（后台组件，任一步失败按 1s 起、上限 30s 退避重试，不退出进程、不开始拉取）：查询 apigw-dom-token
  alt 不存在，或已存在但有序号缺口
    G->>V: SET {rev} 纪元 = TIME（覆盖，reason consumer_gap）+ WAITAOF
    G->>N: 创建 durable（DeliverNew）或开始拉取
  else 已存在且没有缺口
    G->>N: 开始拉取（不写纪元；纪元缺失时由请求路径 SET NX 初始化，ADR-0031 约定 3）
  end
  N->>G: dom.iam.token.revoked（tenant_id、user_id、session_ids ≤ 100、refresh_allowed、min_user_version）
  G->>G: 校验 ce-type、tenant_id 与 ce-tenant 一致、载荷可解码（否则 mq.Permanent 进 DLQ）
  alt 现在 − occur_time ≥ revocation.entry_ttl
    G->>N: Ack（mq.ErrSkip，revocation_events 计 expired，受影响的令牌都已过期）
  end
  G->>V: 同一连接的 pipeline：每个 sid SET iot:apigw:{rev}:sid:租户:会话 1 PX 20m，refresh_allowed 时 Lua 令 uv 取最大值，最后 WAITAOF 1 durable_replicas 超时
  alt Valkey 失败，或 WAITAOF 的本地或副本计数不足
    G->>N: Nak（退避 1s 起、上限 5s，MaxDeliver 500，累计重投覆盖 entry_ttl）
  else 成功
    G->>N: Ack，观测 iot_apigw_revocation_lag_seconds（现在 − occur_time）
  end
  opt 消息转入 DLQ（Permanent、超过 MaxDeliver 或 MAX_DELIVERIES 通告补转）
    G->>G: OnDeadLetter 置待处理标记后立即返回
    G->>V: 后台覆盖 {rev} 纪元（reason dlq）+ WAITAOF，失败按 1s 起、上限 30s 退避持续重试直到成功
  end
```

- 吊销事件过期判定：受影响的访问令牌（TTL 15 分钟 + leeway 30 秒，且 `exp − iat` 已由 `Verify` 限定）在 `entry_ttl` 之后都已过期，晚到的事件没有意义；iam 的 `occur_time` 与 apigw 时钟的偏差由 `epoch_skew` 同一假设（NTP）覆盖。因此暂时性的 Valkey 故障不会让仍然有效的吊销事件进入 DLQ：Valkey 恢复后至多 5 秒内补写完成，而 Valkey 不可用期间已认证请求本来就是 503。
- ack 前等待 `WAITAOF`：「已 ack」等于「已在本地落盘，并已在 `durable_replicas` 个副本上 fsync」，主机宕机与主从切换都不会丢已 ack 的条目（ADR-0031 约定 7）。`appendonly` 关闭时 `WAITAOF` 直接报错，消费者不 ack（fail closed）；apigw 依赖 Valkey 开启 AOF。
- 待处理标记由一个后台 goroutine 执行，归属 `app.Component`，ctx 取消时退出；成功后清除标记，进程重启不保留标记（残余情况见第 12 节）。

### 5.7 租户状态：事件合并与全量重建

```mermaid
sequenceDiagram
  autonumber
  participant N as NATS DOMAIN
  participant G as apigw（durable apigw-dom-tenant）
  participant V as Valkey 封禁哈希
  participant I as iam ListTenantStates
  Note over G: 启动（后台组件，失败退避重试，不阻塞就绪）：查询 apigw-dom-tenant
  alt 不存在，或已存在但有序号缺口
    G->>V: HDEL _synced、_gen + WAITAOF（请求转为 503，直到重建完成）
    G->>N: 创建 durable（DeliverNew）或开始拉取
  end
  Note over G: 触发重建：启动、请求读到 _synced 缺失、未知租户、版本跳变、DLQ、周期对账
  G->>V: Lua begin：HSETNX _gen = 随机值，返回当前 _gen（记为 g）
  loop 每页 ≤ 1000，按租户 ID 升序
    G->>I: ListTenantStates（page_token）
    I-->>G: tenant_id、state、aggregate_version
    G->>V: Lua merge：逐字段只在新版本更大时写入（全量结果不设跳变上限）
  end
  G->>V: Lua finish：HGET _gen 等于 g 才写 _synced = TIME，否则返回 lost
  N->>G: dom.iam.tenant.created / disabled / enabled（aggregate_version = tenant.revision）
  G->>V: Lua merge 单个租户（只接受更大版本，重复与乱序安全，跳变超过上限不写入）+ WAITAOF
  alt 版本跳变超过 max_version_jump
    G->>N: Ack（tenant_state_events 计 rejected_jump），触发异步全量重建
  else Valkey 失败，或 WAITAOF 计数不足
    G->>N: Nak（退避 1s 起、上限 30s，MaxDeliver 240）
  else 成功
    G->>N: Ack，观测 iot_apigw_tenant_state_lag_seconds（现在 − occur_time）
  end
  opt 消息转入 DLQ（Permanent、超过 MaxDeliver 或 MAX_DELIVERIES 通告补转）
    G->>G: OnDeadLetter 置待处理标记，后台触发全量重建（trigger dlq），失败退避重试直到成功
  end
  Note over G,V: 请求读到 _synced 缺失 → 503 并触发异步重建（每副本 singleflight，最小间隔 5s）
```

- 重建过程中不删除 `_synced`：在已同步的表上重建（启动、周期对账、DLQ、未知租户、版本跳变）期间请求照常服务，完成时 `_synced` 更新为新的 `TIME`。并发重建（多副本同时启动、滚动发布）共用同一个 `_gen`，互不作废，也不留残余字段。哈希整体丢失后 `_gen` 随之消失，下一个 begin 生成新值，中途表丢失的重建因此不会被误标为完整（finish 得到 `lost`，按失败退避重试）。事件 merge 不写 `_gen`。
- 首次全量重建放在独立的后台组件中，复用运行期的异步重建（singleflight），失败时退避重试，不放进 mq 回调，也不让组件返回错误；就绪不等待它。`apigw-dom-tenant` 的缺口回调只删除标记，删除即让请求 fail closed，直到这次或之后的重建完成。
- 消息转入 DLQ 时直接在已同步的表上合并全量结果，不删除 `_synced`：按版本单调合并，在已同步的表上重建本来就是安全的；删除 `_synced` 会让所有副本对全部已认证请求返回 503，用一次全局故障修复一个租户的状态。重建完成前，进入 DLQ 的 `tenant.disabled` 不生效，`tenant.enabled` 未生效时租户保持封禁。
- 周期对账：每个副本每隔 `tenant_state.resync_interval`（默认 10 分钟）在已同步的表上异步重建一次，任何漏掉的租户事件（含进程内 DLQ 标记在崩溃时丢失的情况）影响时长都有上限。

## 6. 状态机

### 6.1 吊销表纪元

```mermaid
stateDiagram-v2
  state "不存在（新环境 / Valkey 丢失）" as Missing
  state "恢复窗口（纪元未满 20 分钟）" as Recovering
  state "正常" as Normal
  [*] --> Missing
  Missing --> Recovering: 首个已认证或 AK 请求以 SET NX 初始化，或 durable 将新建 / 有缺口时覆盖
  Recovering --> Normal: 纪元满 20 分钟
  Normal --> Recovering: durable 将新建或有缺口（创建或拉取之前覆盖）、消息转入 DLQ、运维 reset-epoch
  Normal --> Missing: Valkey 数据丢失
  Recovering --> Missing: Valkey 数据丢失
```

| 状态 | 判定 | 迁移副作用 |
|---|---|---|
| 不存在 | 读到纪元为空 | 请求以 `SET NX` 写入 Valkey `TIME`，计 `iot_apigw_revocation_epoch_resets_total{reason="missing"}` |
| 恢复窗口 | `now − 纪元 < revocation.entry_ttl`（20 分钟） | `iat < 纪元 + revocation.epoch_skew` 的用户令牌返回 `TOKEN_REFRESH_REQUIRED`；sid 与 uv 判定照常。另在 `now − 纪元 < 2 × aksk.window`（默认 10 分钟）内，`X-Iot-Timestamp < 纪元 + epoch_skew`（按秒截断后比较）的 AK/SK 请求返回 `SIGNATURE_EXPIRED`（nonce 表恢复，ADR-0031 约定 8） |
| 正常 | 纪元已满 20 分钟 | 只做 sid 与 uv 判定（早于纪元签发的令牌都已过期）；nonce 照常去重 |

覆盖写入计 `reason="consumer_gap"`（durable 将新建或有序号缺口）、`"dlq"`（`apigw-dom-token` 的消息转入 DLQ）、`"manual"`（运维重置；`apigw revocation reset-epoch` 是独立进程，`manual` 计数不出现在 `apigw serve` 的指标中、`IotApigwRevocationEpochReset` 不会触发；执行记录以命令输出（新纪元）与运维工单为准）；覆盖写入都在 ack 或返回前等待 `WAITAOF`（ADR-0031 约定 7），避免纪元退回到较早的值。nonce 窗口取 2 × 时间窗：纪元之前截获的请求时间戳 T < 纪元 + 时间窗，最晚在 T + 时间窗之前都仍在时间窗内。

### 6.2 租户封禁条目与表同步

```mermaid
stateDiagram-v2
  state "未同步（_synced 缺失）" as Unsynced
  state "已同步（_synced 存在）" as Synced
  [*] --> Unsynced
  Unsynced --> Synced: 重建完成（finish 时 _gen 未变）
  Unsynced --> Unsynced: 重建失败或 _gen 已变（lost），退避重试
  Synced --> Synced: 事件按版本合并、启动或对账重建（_synced 保留，完成时更新为新 TIME）
  Synced --> Unsynced: Valkey 数据丢失，或 durable 将新建 / 有缺口（删除 _synced 与 _gen）
```

| 状态 | 判定 | 请求 |
|---|---|---|
| 未同步 | `_synced` 缺失（包括缺失后的重建过程中） | 已认证请求返回 503 并触发异步重建 |
| 已同步 | `_synced` 存在 | 正常判定；在已同步的表上重建不影响请求 |

单个租户条目的值为 `状态:aggregate_version`（`1` 正常、`2` 停用），只接受版本更大的写入；停用条目没有 TTL，保持到收到版本更大的 `enabled` 或列表结果（ADR-0026 约定 10）。已认证请求只以 `_synced` 是否存在判定，请求路径不读 `_gen`；匿名路由不读封禁表。

**跳变上限**：事件的 `aggregate_version` 大于「已存版本 + `tenant_state.max_version_jump`（默认 1000）」时不写入，记 `iot_apigw_tenant_state_events_total{result="rejected_jump"}`，ack 掉这条消息，然后触发一次异步全量重建（复用 singleflight 与最小间隔）；该租户没有条目时以 0 作为基准。全量重建仍按「取较大者」合并，不设上限：列表经 gRPC 直接来自 iam，是可信来源。跳变上限与 ADR-0026 约定 7 对 `permission.changed` 采用同一思路：`dom.iam.>` 除 iam 外还可由 data-api 的 DLQ 重放发布（第 13 节），一条伪造的极大版本 `tenant.enabled` 若被接受，该租户此后的真实 `disabled` 事件与列表结果都会被当作旧版本丢弃，直到 Valkey 数据丢失为止。

### 6.3 幂等记录

```mermaid
stateDiagram-v2
  state "处理中 p" as Pending
  state "已完成 d（可回放）" as Done
  state "已完成 d（不可回放）" as DoneNoReplay
  state "结果未知 u" as Unknown
  [*] --> Pending: 预算检查通过后 acquire（键不存在）
  Pending --> Done: 2xx 或确定性 4xx，complete
  Pending --> DoneNoReplay: 响应可输出 SECRET 字段、超过 max_response_bytes 或超出租户字节预算，complete
  Pending --> Unknown: 请求已写出后超时、取消、没有 InTrailer 的失败、收到响应头后的本地失败、后端返回 INTERNAL / UNKNOWN / DATA_LOSS，或调用成功但响应非 2xx，mark_unknown
  Pending --> [*]: 请求未发出、后端明确返回（有 InTrailer）UNAUTHENTICATED / UNAVAILABLE / RESOURCE_EXHAUSTED / ABORTED / UNIMPLEMENTED，release，或租期到期
  Done --> [*]: 24 小时到期
  DoneNoReplay --> [*]: 24 小时到期
  Unknown --> [*]: idempotency.ttl 到期
```

complete、mark_unknown 与 release 都校验 `owner`（acquire 时生成的随机令牌）：租期到期后被其他请求重新占位的键不会被原请求覆盖或删除。

## 7. 数据模型

PostgreSQL、TDengine、S3：**不涉及**（apigw 的自有存储只有 Valkey，总体设计 §2）。

### 7.1 Valkey key

全部由 apigw 写入（数据单一归属，总体设计 §5.5 登记）；ID 一律为 32 位小写十六进制紧凑形式；Valkey 部署为 `maxmemory-policy noeviction`，键不会被单独淘汰。下表的占位符统一写成 `<…>`；`{rev}` 是真正的 hash tag，不是占位符。

| key 模式 | 写入方 | 值 | TTL | 原子性 |
|---|---|---|---|---|
| `iot:apigw:{rev}:sid:<tenant32>:<sid32>` | `apigw-dom-token` 消费者 | `1` | `revocation.entry_ttl`（20 分钟，重复写入刷新） | 单键 `SET PX`，幂等；ack 前 `WAITAOF` |
| `iot:apigw:{rev}:uv:<tenant32>:<user32>` | 同上 | 十进制 `min_user_version` | 20 分钟（每次写入刷新） | 单键 Lua：取 `max(旧值, 新值)` 后 `SET PX`；ack 前 `WAITAOF` |
| `iot:apigw:{rev}:epoch` | apigw（请求读到缺失时 `SET NX`；`apigw-dom-token` 将新建或有序号缺口、消息转入 DLQ、运维重置时覆盖） | Valkey `TIME` 毫秒数；同时是吊销表与 AK/SK nonce 表的恢复纪元 | 无 | 单键 Lua：`SET NX`；覆盖写入后 `WAITAOF` |
| `iot:apigw:tenant:states`（哈希） | `apigw-dom-tenant` 消费者、全量重建 | 字段 `<tenant32>` → `<状态>:<aggregate_version>`；`_synced` → 最近一次重建完成的毫秒时间；`_gen` → 哈希实例标识（首个重建以 `HSETNX` 写入，哈希丢失后随之消失） | 无 | 单键 Lua：逐字段只接受更大版本（事件另设跳变上限，第 6.2 节）；完成时比对 `_gen` 后写 `_synced`；durable 将新建或有缺口时删除 `_synced` 与 `_gen`；事件写入与删除在 ack 前 `WAITAOF`。标记与条目同键，「数据丢失则标记一并丢失」不依赖 hash tag |
| `iot:apigw:idem:<tenant32>:<hash32>`（哈希） | 网关请求路径 | `state`（`p` 处理中 / `d` 已完成 / `u` 结果未知）、`owner`、`digest`、`replayable`、`status`、`ctype`、`body` | 处理中：截止时间 + 5 秒；已完成与结果未知：`idempotency.ttl`（24 小时） | 单键 Lua：acquire / complete / mark_unknown / release；`hash32` = SHA-256（主体类型、主体 ID、本人租户、HTTP 方法、路由模板、键）前 32 位十六进制 |
| `iot:rl:apigw:<维度>:<键>` | `pkg/ratelimit`（前缀 `iot:rl:apigw:`） | GCRA 理论到达时间 | 算法设置 | 单键 Lua（ADR-0023）；维度见第 8.6 节（含幂等预算 `idem:<tenant32>`、`idem:all`） |
| `iot:nonce:apigw:<AK>:<nonce>` | `pkg/authn.ValkeyNonceStore`（前缀 `iot:nonce:apigw:`） | `1` | 2 × 时间窗（10 分钟） | `SET NX PX`；丢失由纪元兜底（第 6.1 节） |

- **租户隔离（SEC-55）**：吊销、幂等、租户 / 用户 / 应用限流键都带租户；纪元与封禁哈希是平台级状态；IP 层限流键是认证之前的平台级维度；nonce 键中的 AK 自带租户段（ADR-0025）。
- **IP 在键中**：IP 层限流键使用规范化地址（IPv4 原样，IPv6 聚合到 /64），只存在秒到分钟级 TTL 的限流状态里，受 ACL 保护；不写入日志以外的持久存储。
- **读路径**：已认证请求一次 pipeline（第 5.1 节）；AK 请求在 nonce 之后一次 pipeline（封禁哈希 + 纪元），缓存未命中时另有一次预过滤读取（第 5.2 节）。写入均为单键操作。吊销条目与纪元以 hash tag `{rev}` 同 slot，封禁标记与条目同键，丢失检测在单机、Sentinel、Cluster 下都成立；已认证请求的 pipeline 最多访问两个分片（`{rev}` 所在分片与封禁哈希所在分片），由 go-redis 按节点拆分并行发送。吊销条目全部集中在一个 slot（P1 少于 1 万个键、约 2000 次读 / 秒），单个分片能承受。
- **单次调用上限**：每一次 Valkey 调用由 data 层代码常量 `stateValkeyCallTimeout = 200ms` 的 context 限定（D4）；消费者写入与纪元覆盖另加 `state_store.waitaof_timeout`。超时映射为 `UNAVAILABLE`，计入 `iot_apigw_state_store_errors_total`。
- **持久性**（ADR-0031 约定 7）：apigw 依赖 Valkey 开启 AOF（`appendonly yes`、`appendfsync everysec`）。两个消费者的写入与纪元覆盖在同一连接上以 pipeline 发送脚本与 `WAITAOF 1 <state_store.durable_replicas> <state_store.waitaof_timeout>`，本地或副本计数不足即不 ack、按普通错误退避重投（fail closed，计入 `iot_apigw_state_store_errors_total{op="write"}`）；Cluster 下经 `MasterForKey` 取得键所在节点的客户端发送，保证 `WAITAOF` 落在执行写入的节点。`WAITAOF` 最长阻塞约 1 秒，超过请求路径客户端 200ms 的读超时，因此这类写入使用单独的 Valkey 客户端（读超时 = `cache.read_timeout` + `state_store.waitaof_timeout`，连接池与请求路径分开，不占用请求的连接）。请求路径的写入（纪元 `SET NX`、nonce、幂等记录）不等待落盘：纪元丢失只会让下一次初始化取更晚的时刻（更保守），nonce 与幂等记录的部分丢失登记为剩余风险（第 13 节）。
- **ACL**：新增用户 `apigw`：`~iot:apigw:* ~iot:rl:apigw:* ~iot:nonce:apigw:*` + 通用命令集 `APP_CMDS`（`+@all -@admin -@dangerous`；用到 `EVAL` / `EVALSHA`、`GET` / `SET`、`EXISTS`、`HGET` / `HMGET` / `HSET` / `HSETNX` / `HDEL`、`DEL`、`WAITAOF`，`TIME` 在脚本内）；`WAITAOF` 属于 `@slow @connection`，不在被排除的类别中，`test/integration/apigw` 的 ACL 集成测试确认可用；用户定义在 `deploy/valkey/start.sh`，口令为 `.env.example` 的 `IOT_VALKEY_APIGW_PASSWORD`（T6）。
- **内存上限**：幂等记录常驻量 ≤ 2 × `idempotency.global_budget`（第 8.6 节，默认 256 MiB），其余 apigw 状态合计约 12 MiB（第 11 节）。
- **为什么不用 `iot:ib:*`（inbox）**：吊销与封禁的合并本身幂等（并集、取最大值、版本比较），不需要按消息 ID 去重；`pkg/mq/inbox` 只存处理状态，不能存响应与摘要，不适合作幂等记录。

### 7.2 进程内状态

| 状态 | 内容 | 上限与失效 |
|---|---|---|
| 路由表 | (HTTP 方法, 规范化模板) → RPC 全名、后端、是否匿名、匿名限流类别（登录类 / 刷新类）、权限码与 `audit`、是否可回放 | 启动时由描述符构建，之后只读 |
| AK 缓存 | AK → 解析结果（含 SK 字节、密钥引用和应用修订），另有「租户 → AK 集合」索引与全局失效代数 | 回源前经租户段预过滤与回源限额（第 5.2 节）；`access_key_cache.max_entries`（默认 1 万，LRU）；每条 `min(ttl ≤ 60s, expire_time)`；`app.changed` 失效列出的 AK 或整个租户，订阅经服务器确认之后与重连 / slow consumer 时清空；回源按 AK 与失效代数合并，失效之后到达的请求不复用失效之前开始的回源，期间发生过失效则结果不写入缓存 |
| JWKS | iam 用户令牌公钥 | `RemoteJWKS`：10 分钟刷新、未知 kid 触发（最小间隔 30 秒）、失败时最长沿用 24 小时 |
| 限流降级 | `ratelimit.NewLocal` | 容量 10 万键，限额为正常值 ÷ `ratelimit.degraded_divisor` |
| AK 回源全局令牌桶 | `ratelimit.NewLocal` 的单键 | 每副本 `ratelimit.access_key_resolve_global`（默认 60 / 秒） |
| 待处理标记 | `apigw-dom-token` 的「需覆盖纪元」、`apigw-dom-tenant` 的「需重建」 | 由 `OnDeadLetter` 置位，后台组件成功后清除；进程重启不保留 |

## 8. API

apigw 没有自己的 gRPC 服务与 RPC；北向接口全部来自后端 proto。proto 文件：`api/proto/iot/apigw/v1/errors.proto`（只有错误原因，包 `iot.apigw.v1`，Go 包 `apigwv1`）；`ErrorInfo.domain = apigw.iot`。

### 8.1 北向 HTTP 端点

| 端口 | 方法与路径 | 来源 | 认证 | 说明 |
|---|---|---|---|---|
| 北向 `http.addr`（`:8080`） | `/api/v1/...`（P3 共 386 条，iam 65 条见下表，其余见各服务设计的 API 一节） | 后端 proto 的 `google.api.http` | 按 AuthRule：匿名 / 已认证 | grpc-gateway 转码 |
| 北向 | `GET /.well-known/jwks.json` | `RemoteJWKS` 缓存（P-B 的 `authn.RemoteJWKSHandler`） | 匿名 | `Cache-Control: public, max-age=300`；同 iam 的同路径内容 |
| 北向 | `GET /docs/openapi.json` | 合并后的 OpenAPI 2.0 | 匿名 | `features.api_docs = true` 时注册 |
| 北向 | `GET /docs/` | Swagger UI（swgui `v5emb`） | 匿名 | 同上；只提供 Bearer 调试，AK/SK 不可在线签名 |
| 管理 `app.admin.addr`（`:9090`） | `/healthz`、`/readyz`、`/metrics`、`/buildinfo`、`/loglevel`、`/debug/pprof/*`（默认关闭） | `pkg/app` | 无（只在集群内 / 本地 127.0.0.1） | 不经访问日志（LOG-72） |

iam 路由（`api/proto/iot/iam/v1/*_service.proto`，全部一元 RPC）：

| 服务 | 条数 | 路由（`/api/v1` 之后） | 认证形态 |
|---|---|---|---|
| `AuthService` | 5 | `POST auth:generateCaptcha`、`auth:login`、`auth:refreshToken`、`auth:changeExpiredPassword`（匿名）；`POST auth:logout`（本人自助） | 4 个匿名；`Logout` 需 USER |
| `AccountService` | 5 | `GET {name=account}`、`PATCH {account.name=account}`、`POST {name=account}:changePassword`、`GET account/sessions`、`POST {name=account}:revokeSession` | 本人自助，USER |
| `TenantService` | 8 | `tenants`、`{name=tenants/*}`、`:disable`、`:enable`、`plans`、`{name=plans/*}` | 权限码，USER |
| `SecurityPolicyService` | 2 | `GET / PATCH securityPolicy` | 权限码，USER |
| `UserService` | 13 | `users`、`users:batchGet`、`users:batchCreate`、`{name=users/*}` 及 `:disable`、`:enable`、`:resetPassword`、`:unlock`、`:forceLogout`、`:assignRoles` | 权限码；读 USER + APP |
| `SessionService` | 3 | `{parent=users/*}/sessions`、`{name=users/*/sessions/*}`、`:revoke` | 权限码，USER |
| `DepartmentService` | 6 | `departments`、`{name=departments/*}`、`:move` | 权限码；读 USER + APP |
| `RoleService` | 5 | `roles`、`{name=roles/*}` | 权限码；读 USER + APP |
| `MenuService` | 2 | `menus`、`{name=menus/*}` | 权限码，USER |
| `AppService` | 12 | `apps`、`{name=apps/*}` 及 `:disable`、`:enable`，`{parent=apps/*}/accessKeys`、`{name=apps/*/accessKeys/*}` 及 `:rotate` | 权限码，USER |
| `AuditService` | 4 | `auditLogs`、`{name=auditLogs/*}`、`loginLogs`、`{name=loginLogs/*}` | 权限码，USER + APP |

`InternalService` 没有 `google.api.http`、没有生成 `*.pb.gw.go`（`buf.gen.yaml` 的 `generate_unbound_methods=false`），也不在登记表中；`testing.v1.EchoService` 只在测试中登记。

PATCH 请求的掩码只取自查询参数 `updateMask`（`buf.gen.yaml` 的 `allow_patch_feature=false`）：省略时网关不从请求体推断，由后端按 API-31 只更新有值的字段，请求体因此可以携带 `etag` 与只读字段。聚合的 OpenAPI 文档为每个 PATCH 接口列出该参数。

### 8.2 后端登记表与路由表

```go
// internal/service/routes.go（示意）
type BackendSpec struct {
    Name     string        // 与配置键一致，如 "iam"
    Audience string        // iam 为 authn.AudienceInternalIAM，其余为 "iot-internal"
    Services []ServiceSpec
}
type ServiceSpec struct {
    FullName protoreflect.FullName // 如 "iot.iam.v1.UserService"
    Register RegisterHandler // 如 iamv1.RegisterUserServiceHandler
    RequireAppIdentity bool // 新服务要求完整 APP 身份
}
func BuildRoutes(specs []BackendSpec) (*biz.RouteTable, error)

// server/backends.go（示意）：新服务接入只追加一项，并在配置 backends.<名> 中给出地址。
func backends() []service.BackendSpec // 返回值而不是包级变量（GO-71）
```

P2 的登记项，受众都是 `iot-internal`：

| 后端 | 服务 | 路由 | 地址 |
|---|---|---|---|
| `connector` | `iot.connector.v1.DeviceSessionService` | 2 | `dns:///connector:9000` |
| `processor` | `iot.processor.v1.ProcessorScriptCircuitService` | 3 | `dns:///processor:9000` |
| `data` | `iot.data.v1` 的 `PropertyService`、`DeviceLogService`、`MessageTraceService`、`DlqMessageService`、`DlqReplayTaskService` | 18 | `dns:///data-api:9000` |
| `command` | `iot.command.v1` 的 `CommandService`、`BroadcastService`、`CommandScriptCircuitService` | 13 | `dns:///command:9000`，`request_timeout` 33s |
| `product`（追加） | `iot.product.v1.ScriptService` | 7 | 不变 |

device 的在线调试注入 `DebugDevice` 属于已登记的 `DeviceService`，路由随 0118 的生成代码出现，不需要登记；DR-3 实现之前返回 `UNIMPLEMENTED`。

- 四个后端的响应都不含 `SENSITIVITY_SECRET` 字段，不可回放集合不变。
- 单个响应不超过 apigw 的 4 MiB 接收上限：data 以 2 MiB 为上限，分页接口提前结束本页，最新值与聚合接口返回 `DATA_RESPONSE_SIZE_EXCEEDED`；command 的 List 在约 3 MiB 时结束本页（command 设计第 9.2 节）。
- processor 与 command 的脚本熔断服务名各带自己的前缀，聚合 OpenAPI 的 `operationId`（`<服务名>_<方法名>`）不重复。
- command 同步等待设备应答最长 30 秒，因此截止时间取 33 秒，多出的 3 秒用于授权、写入数据库与返回结果。按后端的截止时间必须在 command 北向开放之前完成，否则等待时间超过约 4 秒的同步调用（包括默认的 5 秒）都会被 command 直接拒绝。

P3 在原有 172 条路由上新增 214 条。合计 11 个后端、386 条公开路由。新增服务通过 `service.NewServiceSpec` 登记，受众统一为 `iot-internal`，默认截止时间为 5 秒。

| 后端 | 新增服务 | 新增路由 | 地址 |
|---|---|---|---|
| `data` | `AnalysisService`、`RollupPolicyService`、`DataExportTaskService` | 12 | `dns:///data-api:9000` |
| `rule` | `RuleService`、`SinkService`、`SubscriptionService` | 89 | `dns:///rule-eval:9000` |
| `alarm` | `AlarmTemplateService`、`AlarmPolicyService`、`AlarmSilenceService`、`OnCallGroupService`、`AlarmService`、`AlarmExportTaskService` | 46 | `dns:///alarm:9000` |
| `notify` | `ChannelService`、`ContactService`、`TemplateService`、`RouteService`、`AnnouncementService`、`NotificationService`、`PreferenceService`、`InboxService`、`MyAnnouncementService` | 67 | `dns:///notify-api:9000` |

仅 HTTP 消费组操作经过网关。托管订阅 WSS 由 Ingress 直接交给 rule-eval。push 的 WS 和 SSE 保留独立入口。供应商回调、脚本执行、出站进程和各服务 `InternalService` 均不注册北向路由。

启动校验（`service.BuildRoutes(backends())`，任一失败即启动失败；第 1～4 步属于 BuildRoutes）：

1. 经 `protoregistry.GlobalFiles.FindDescriptorByName` 取服务描述符（apigw import 各后端的生成包）。
2. 每个方法：非流式（API-142）；`grpcx.LookupAuthRule` 非空（API-122 安全默认）；`internal = false`（API-122）；有 `google.api.http`（`annotations.E_Http`），不支持 `additional_bindings`、`custom`、`response_body`（平台未使用，出现即报错，避免半支持）。
3. 路由键 = HTTP 方法 + 规范化模板（`{x=*}` → `{x}`，与 `httpx.GatewayRoute` 同一函数）；跨服务重复即报错。
4. 路由值：RPC 全名、后端名、`anonymous = AuthRule.allow_anonymous`、匿名限流类别（RPC 全名在登记的刷新类集合中为刷新类，P1 只有 `iot.iam.v1.AuthService/RefreshToken`；未标记的匿名方法默认归登录类，更严）、权限码与 `audit`、`replayable` = 响应消息中可能输出的字段都不是 `SENSITIVITY_SECRET`：递归遍历响应消息的字段（含 repeated、map 值和子消息，按消息全名去重，防止循环引用），遇到 `google.api.field_behavior` 含 `INPUT_ONLY` 的字段时跳过它及其子消息；只要遇到一个非 `INPUT_ONLY` 的 SECRET 字段，该路由就不可回放。`User.password`、`Tenant.initial_admin.password` 是 `INPUT_ONLY`，不会出现在响应中，因此返回 `User`、`Tenant` 的写方法仍可回放。
5. `server/wire.go`（不属于 BuildRoutes）：BuildRoutes 成功后，每个后端用 `grpcx.Dial(cfg.Backends[name]（max_attempts = 1）, backendTokens, grpc.WithChainUnaryInterceptor(outboundMetadata), grpc.WithStatsHandler(idempotencyProbe))` 建一个连接（`grpcx.Dial` 的 `opts` 已可传入 stats handler，不需要改 pkg），再逐个调用 `Register`。
6. 单测：以 `httptest` + bufconn 后端，对描述符导出的每条路由构造示例路径（变量填 UUID）发送请求，断言中间件解析到的 RPC 与预期一致（D2）；对每条只有 GET 的路由发送 form POST，断言 405 且不进入认证中间件。
7. 单测（路由表一致性）：遍历全部已登记的「已认证且非 GET」路由，断言不可回放集合恰好等于当前全集（18 个），且这些路由都带 `audit = true`（第 5.4 节）：iam 的 `iot.iam.v1.AppService.CreateAccessKey`、`RotateAccessKey`（响应含 SK）；product 的 `iot.product.v1.ProductService.ResetProductSecret`、`RevealProductSecret`（响应含 productSecret，product 设计第 9.1 节）；device 的 `iot.device.v1.DeviceService.CreateDevice`、`BatchCreateDevices`、`ResetDeviceSecret`、`RevealDeviceSecret`、`BatchRevealDeviceSecrets`，`DeviceImportTaskService.GenerateDeviceImportUploadUrl`、`GenerateDeviceImportTaskDownloadUrl`，`DeviceExportTaskService.GenerateDeviceExportTaskDownloadUrl`（响应含明文密钥或预签名 URL，device 设计 D19），以及 pki 的 `iot.pki.v1.DeviceCertificateService.GenerateDeviceCertificate`（一次性设备私钥，pki 设计 §8）。登记新服务导致集合变化时测试失败，需要人工确认后再更新期望集合。

P3 增加了数据与告警导出下载地址、规则脚本试跑、消费组签票和消息拉取五种不可回放响应。所有可能输出机密字段的响应均设置 `Cache-Control: no-store`，包括 GET 告警备注。其中带幂等键的非 GET 操作完成后，网关只保存完成标记。重复请求返回 409 和 `completed_not_replayable`。

路由构建同时校验 API-121 的自助声明和允许的主体。声明主体不含 USER 或 APP 的非匿名方法无法登记。OpenAPI 与运行时共用解析结果，主体不匹配时在幂等层之前返回 403。

### 8.3 请求头与 metadata

**入站请求头**

| 请求头 | 处理 | 出站 |
|---|---|---|
| `Authorization` | 需认证路由：`Bearer` 用户访问令牌校验；匿名路由：忽略。处理后从请求中删除 | 不转发；改为 `x-iot-principal` |
| `X-Iot-AccessKey`、`X-Iot-Timestamp`、`X-Iot-Nonce`、`X-Iot-Signature`、`X-Iot-Signature-Version` | AK/SK 校验（`pkg/authn`）；与 `Bearer` 同时出现返回 `UNAUTHENTICATED` | 不转发 |
| `X-Request-Id` | `httpx.RequestID`：≤ 64 字节可打印 ASCII 才采用，否则生成 UUIDv7；响应原样返回 | `x-request-id`（注解器覆盖同名头，`context.go:239`） |
| `Accept-Language` | 透传；apigw 自身的错误按它本地化（ERR-40） | `accept-language` |
| `If-Match` | 透传（API-41） | `if-match` |
| `Idempotency-Key` | apigw 幂等（第 5.5 节）；GET 与匿名路由忽略 | 不转发 |
| `X-Tenant-Id` | 代租户（第 5.4 节） | 不转发；改写主体 |
| `X-Forwarded-For` | 只在对端属于 `gateway.trusted_proxies` 时用于还原 IP；随后删除 | `x-iot-client-ip`（还原结果） |
| `X-Forwarded-Proto` | 只信任直连代理覆盖的单值，判断 HTTPS 后删除 | — |
| `X-Forwarded-Host`、`Forwarded`、`X-Real-Ip` | 删除（不使用） | — |
| `User-Agent` | 截断到 256 字节 | `x-iot-user-agent` |
| `Grpc-Timeout` | 删除；截止时间取该路由所属后端的 `request_timeout`，默认为 `gateway.request_timeout` | gRPC deadline |
| `X-Http-Method-Override` | `runtime.WithDisableHTTPMethodOverride()` 与 `runtime.WithDisablePathLengthFallback()` 禁用并删除 | — |
| `Content-Type: application/x-www-form-urlencoded`（POST） | 不触发 POST 到 GET 的回退（`WithDisablePathLengthFallback`）：找不到 POST 路由时返回 405 `METHOD_NOT_ALLOWED`，GET handler 不执行，不进入认证中间件 | — |
| `traceparent`、`tracestate` | `httpx.Tracing` 续接 | otelgrpc 注入 |
| `baggage` | 不续接（Tracing 只用 TraceContext 传播器） | — |
| `Cookie`、`Grpc-Metadata-*` 与其他头 | 不在 `httpx.IncomingHeaderMatcher` 白名单内，丢弃 | — |

**出站 metadata 白名单**（`service.outboundMetadata` 拦截器，挂在 grpcx 拦截器之后，按 `metadata.FromOutgoingContext` 的合并结果重建）：`x-iot-principal`、`x-request-id`、`accept-language`、`if-match`、`x-iot-client-ip`、`x-iot-user-agent`。其余一律删除（grpc-gateway 追加的 `authorization`、`x-forwarded-for`、`x-forwarded-host` 等，SEC-67 第 2 点）。`traceparent` 由 otelgrpc 的 stats handler 在拦截器之后注入，不受影响。

**客户端 IP 还原**（`httpx.ClientIP`，SEC-67）：对端地址 = `r.RemoteAddr` 的主机部分；对端不在 `trusted_proxies` 内 → 取对端；否则把全部 `X-Forwarded-For` 头按出现顺序拼接后**自右向左**扫描：跳过属于可信代理的地址，取第一个不可信地址；遇到无法解析的条目即停止并取最近一个已跳过的可信代理地址；全部可信时取最左一项；最多检查 20 项。地址规范化为 `netip.Addr.Unmap()`，接受带端口与方括号的写法，丢弃 IPv6 zone。结果经 `grpcx.WithClientInfo(ctx, grpcx.ClientInfo{IP, UserAgent, Trusted: true})` 注入，由 `grpcx` 出站时写入 metadata（`pkg/grpcx/clientinfo.go:46`）。

**响应头**：`X-Request-Id`；`Retry-After`（`RESOURCE_EXHAUSTED`、`UNAVAILABLE`，取 `retry_after_ms` 或 `retry_after_seconds` 向上取整，P-B）；`Idempotent-Replayed: true`（回放）；安全头（`nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer`、`Cache-Control: no-store`）；CORS 头（暴露 `X-Request-Id`、`Retry-After`、`Idempotent-Replayed`）。后端 header / trailer metadata 一律不回给客户端（P-B：`WithOutgoingHeaderMatcher` / `WithOutgoingTrailerMatcher` 全部拒绝）。

### 8.4 错误原因与 HTTP 状态

| 场景 | reason | 定义处 | code | HTTP | 客户端动作 |
|---|---|---|---|---|---|
| 需认证路由没有任何凭据；同时携带 Bearer 与 AK 签名头 | `UNAUTHENTICATED` | common | UNAUTHENTICATED | 401 | 登录 / 修正请求 |
| 已认证主体类型不符合 RPC 声明 | `PERMISSION_DENIED` | common | PERMISSION_DENIED | 403 | 使用声明支持的主体重试 |
| 访问令牌格式、签名、iss、aud、typ、kid 无效；缺 `iat` / `exp` 或 `exp − iat` 超过 `user_token.ttl`（P-B） | `TOKEN_INVALID` | authn | UNAUTHENTICATED | 401 | 重新登录 |
| 访问令牌过期 | `TOKEN_EXPIRED` | authn | UNAUTHENTICATED | 401 | 刷新后重试 |
| 会话已吊销（注销、强制下线、改密、禁用、删除、重放、超额） | `SESSION_REVOKED`（P-B 新增） | authn | UNAUTHENTICATED | 401 | 重新登录（refresh 同样失效） |
| uv 低于下限；吊销表恢复窗口内签发较早的令牌；后端 authz 判定 `pv` 陈旧 | `TOKEN_REFRESH_REQUIRED`（P-B 新增，`pkg/authz.ErrStalePermission` 改用） | authn | UNAUTHENTICATED | 401 | 刷新后重试；连续出现时退避 |
| 主体所属租户已停用，或代租户的目标租户已停用且请求不是 GET | `TENANT_DISABLED` | iam | FAILED_PRECONDITION | 400 | 停止，提示租户已停用 |
| 非 padm 主体（含应用）携带 `X-Tenant-Id` | `TENANT_MISMATCH` | common | PERMISSION_DENIED | 403 | 去掉该头 |
| `X-Tenant-Id`、`Idempotency-Key` 格式非法；请求 JSON 无法解析 | `INVALID_ARGUMENT`（metadata `header`） | common | INVALID_ARGUMENT | 400 | 修正 |
| 代租户目标租户在回源对账后仍不存在 | `TENANT_NOT_FOUND`（metadata `tenant_id`） | iam | NOT_FOUND | 404 | 修正 |
| AK/SK 头缺失、格式、版本非法，AK 不存在（含租户段预过滤未通过），签名不匹配 | `SIGNATURE_INVALID` | authn | UNAUTHENTICATED | 401 | 检查 AK / SK 与签名实现 |
| 签名时间戳超出 ±5 分钟；nonce 表恢复窗口内时间戳早于纪元加余量 | `SIGNATURE_EXPIRED` | authn | UNAUTHENTICATED | 401 | 校准时钟；以新时间戳与 nonce 重签 |
| nonce 重放 | `NONCE_REPLAYED` | authn | UNAUTHENTICATED | 401 | 新 nonce 重签 |
| 来源 IP 不在应用白名单 | `APP_IP_DENIED` | apigw | PERMISSION_DENIED | 403 | 调整白名单或出口 IP |
| 超出任一层限流（含 AK 回源 IP 层）；幂等记录的租户或全局预算已耗尽 | `RATE_LIMITED`（metadata `retry_after_ms`；幂等预算另带 `idempotency_state = quota_exhausted`） | common | RESOURCE_EXHAUSTED | 429 + `Retry-After` | 按 `Retry-After` 重试；刷新端点的 429 按 `Retry-After` 重试刷新，不转去重新登录 |
| 同一幂等键、内容不同 | `IDEMPOTENCY_KEY_REUSED` | apigw | INVALID_ARGUMENT | 400 | 换新键 |
| 同一幂等键仍在处理；已完成但结果含一次性凭据或未保存；首次结果未知 | `CONFLICT`（metadata `idempotency_state` = `in_progress` / `completed_not_replayable` / `outcome_unknown`） | common | ABORTED | 409 | 稍后重试 / 查询资源 / 查询资源确认结果后使用新键 |
| 路由不存在 | `ROUTE_NOT_FOUND` | common | NOT_FOUND | 404 | — |
| 方法不允许（含 form POST 到只有 GET 的路径） | `METHOD_NOT_ALLOWED` | common | UNIMPLEMENTED | **405**（`http_status` 标注） | — |
| 请求体超过 `gateway.max_body_bytes` | `REQUEST_BODY_TOO_LARGE`（metadata `limit_bytes`） | common | INVALID_ARGUMENT | **413**（`http_status` 标注） | 缩小请求体 |
| 吊销 / 封禁 / nonce / 幂等存储不可用或超时；封禁表未同步；未知租户回源超时或重建失败；JWKS 不可用；AK 解析不可用（iam、KMS）或超过回源全局限额；代租户审计发布失败 | `UNAVAILABLE` | common | UNAVAILABLE | 503 + `Retry-After` | 指数退避 |
| apigw 截止时间到（后端未在其截止时间内返回，默认 5 秒） | `TIMEOUT` | common | DEADLINE_EXCEEDED | 504 | 带 `Idempotency-Key` 的重试会得到 409 `outcome_unknown`，需要先查询资源；网关本地超时产生的 status 没有 ErrorInfo，由 `grpcx.FromError` 映射为 `TIMEOUT`（P-B） |
| 客户端断开 | `CANCELED` | errorx 保留 | CANCELLED | 499 | 已占位的幂等请求不取消后端；网关本地取消产生的 status 没有 ErrorInfo，由 `grpcx.FromError` 映射为 `CANCELED`（P-B） |
| 路由表缺项（不应出现）；出站调用没有认证结果（实现缺陷，D3） | `INTERNAL` | common | INTERNAL | 500 | — |
| 后端返回的错误 | 原样（reason、metadata、后端 `domain`；message 为后端按 `accept-language` 本地化的文本） | 各服务 | — | 按 code | 按各服务约定 |

- 「刷新」与「重新登录」的区分只看 reason：`TOKEN_EXPIRED`、`TOKEN_REFRESH_REQUIRED` 刷新，其余 401 重新登录。刷新端点本身返回的 `REFRESH_TOKEN_INVALID` / `REFRESH_TOKEN_REUSED` / `TENANT_DISABLED` 一律重新登录或停止。
- `SESSION_REVOKED` 在签名校验通过之后才返回，只有持有该令牌的人能看到，不构成探测面；签名前的失败仍统一为 `TOKEN_INVALID`（authn 防探测约定）。
- 消息目录：apigw 向 `errorx.Catalog` 注册 `authn.RegisterMessages` 与 apigw 自身会产生的 reason 的英文模板（common 的 `UNAUTHENTICATED`、`PERMISSION_DENIED`、`TENANT_MISMATCH`、`INVALID_ARGUMENT`、`RATE_LIMITED`、`CONFLICT`、`UNAVAILABLE`、`TIMEOUT`、`ROUTE_NOT_FOUND`、`METHOD_NOT_ALLOWED`、`REQUEST_BODY_TOO_LARGE`，iam 的 `TENANT_DISABLED`、`TENANT_NOT_FOUND`，apigw 的两个）；带后端 `domain` 的错误不再本地化（P-B：`ErrorWriter` 只本地化没有来源 domain 的错误），避免用网关模板覆盖后端的具体消息。

### 8.5 调用 iam 的内部接口

| RPC | 身份与受众 | 超时 / 重试 | 缓存 | 失败语义 |
|---|---|---|---|---|
| `InternalService.ResolveAccessKey` | 独立连接（`iam_internal`）+ `iamclient.NewTokenSource`（`sub = apigw`，受众 `iot-internal-iam`；iam 白名单只放行 apigw） | 每次回源总预算 1s（含重试，取 `iam_internal.timeout`）。data 层用 `context.WithTimeout(context.WithoutCancel(reqCtx), iam_internal.timeout)` 自己设置截止时间，因为 grpcx 的 `Timeout` 只作用于没有截止时间的 ctx，而请求链路已经带了 5s 截止时间；`UNAVAILABLE` 重试至多 3 次（只读），所有尝试都在这 1s 内完成 | 进程内 ≤ 60s，不越过 `expire_time`；按 AK、失效代数与客户端 IP 合并（singleflight `DoChan`）：共享的调用使用上面这个与调用方解耦的 ctx，每个等待者 select 自己的 `ctx.Done()`，各自按 `CANCELED` / `TIMEOUT` 退出，不影响共享调用和其他等待者；共享调用的结果照常写入缓存（期间发生过失效的，按现有规则不写入） | 回源前要过租户段预过滤与回源限额（按 IP + 每副本全局，第 5.2 节）；`ACCESS_KEY_NOT_FOUND` → `SIGNATURE_INVALID`（不缓存）；`UNAVAILABLE` / `INTERNAL` → 503（不缓存、计数告警） |
| `InternalService.ListTenantStates` | 同上（权限码 `iam:tenantState:read`） | 每页 1s（异步重建的 ctx 没有截止时间，由 grpcx `Timeout` 生效）；页大小 1000；`INVALID_ARGUMENT`（游标失效）从第一页重来 | 合并进封禁哈希 | 失败则本次重建失败，`_synced` 保持原状（缺失或旧值），按退避重试 |
| `GET /.well-known/jwks.json`（iam HTTP） | 无 | `RemoteJWKS` 默认 5s | 见第 7.2 节 | 首次拉取成功前不就绪 |

不调用 `ResolveRolePermissions`、`ExpandDepartments`（apigw 不做授权判定）；iam 配置 `internal.callers.apigw` 的默认值只含 `iam:accessKey:resolve` 与 `iam:tenantState:read`（附录 A G-N-7）。

### 8.6 限流维度与幂等语义

| 层 | 位置 | 键 | 默认 | 说明 |
|---|---|---|---|---|
| IP | HTTP 链，认证前 | `ip:<规范化 IP>` | 200 / 秒，突发 400 | 全部北向请求（含 JWKS、文档与 404） |
| 匿名路由 IP（登录类） | 认证中间件 | `anon:<规范化 IP>` | 60 / 分钟，突发 20 | 匿名限流类别为登录类的路由（P1 为 `GenerateCaptcha`、`Login`、`ChangeExpiredPassword`；未标记的匿名方法默认归此类）；iam 内部另有按 IP 与「租户键 + 登录名」的限流（纵深防御，iam §9.3） |
| 刷新 IP | 认证中间件 | `anon_refresh:<规范化 IP>` | 1200 / 分钟，突发 300 | 只覆盖 `RefreshToken`。refresh 已有 iam 的 MAC 校验与每会话 10 次 / 分钟限流；这一层只防止伪造的 refresh 请求放大成 iam 的 session 读（iam §6.2 刷新流程在 MAC 校验前要先读一次 session 行）；它和登录类分开计数，纪元重置时的刷新尖峰不会耗尽登录额度 |
| AK 回源 | AK 缓存未命中、回源之前 | `akres:<规范化 IP>` + 每副本进程内全局令牌桶 | 10 / 秒，突发 20；全局 60 / 秒 / 副本 | 只计回源，命中缓存不消耗；超过 IP 层 429，超过全局 503（3 个副本合计低于 iam 估算的 200 / 秒） |
| 租户 | 认证后 | `tenant:<tenant32>` | 1000 / 秒，突发 2000 | 代租户按目标租户 |
| 用户 | 认证后 | `user:<tenant32>:<user32>` | 50 / 秒，突发 100 | 本人租户 + 用户 |
| 应用 | AK 校验后 | `app:<tenant32>:<app32>` | `App.rate_limit`；为空取 50 / 秒，突发 100 | `burst = 0` 时取 rps（`app_service.proto`） |
| 幂等记录预算（租户） | 幂等中间件 | `idem:<tenant32>`（代租户取目标租户） | `idempotency.tenant_budget`（16 MiB）/ `idempotency.ttl` | 计量单位 KiB；acquire 前以 n = 0 查询，complete 与 mark_unknown 时按记录大小扣减 |
| 幂等记录预算（全局） | 幂等中间件 | `idem:all` | `idempotency.global_budget`（128 MiB）/ `idempotency.ttl` | 同上 |

- 每层 `ratelimit.Instrument(ratelimit.Fallback(valkey, local, onError), metrics, "apigw_<层>")`；Valkey 单次调用 100ms 超时，失败降级进程内（限额 ÷ 5）并计 `iot_apigw_ratelimit_fallbacks_total`。幂等预算不降级：预算查询失败按「幂等存储不可用」返回 503，与第 5.5 节一致。
- 匿名路由的限流层由路由表中的「匿名限流类别」决定，启动时按 RPC 全名标记（第 8.2 节）。
- 阈值属于部署配置（`ratelimit.*`、`idempotency.*`），P1 不支持热更新（CFG-61 允许，但没有需求）。

**幂等（API-81、API-82 的落地）**：

- 适用：已认证、非 GET、带 `Idempotency-Key` 的请求；GET 与匿名路由忽略该头。同一请求带多个 `Idempotency-Key` 头按格式非法处理。
- 键：租户（代租户为目标租户）+ 主体类型、主体 ID、本人租户 + HTTP 方法与路由模板 + `Idempotency-Key`。不同用户或应用使用同一个键互不影响。
- 摘要：SHA-256（方法、路由模板、原始路径、按键排序的查询串、`Content-Type`、请求体），各段带长度前缀。
- 转发：已占位的请求以 `context.WithoutCancel(r.Context())` 加原截止时间转发，客户端断开不再取消后端调用。
- 结果分类（判定依据：每个后端连接上挂的 `stats.Handler` 把 `*stats.OutPayload`（请求已写出）、`*stats.InHeader`（后端已发出响应头）、`*stats.InTrailer`（状态由后端给出）与 `*stats.End` 的最终状态码记录到幂等中间件放进 ctx 的探针；同为 409 的 `ABORTED`（release）与 `ALREADY_EXISTS`（complete）只能按状态码区分；后端返回错误状态时只发 trailer（trailers-only），收到响应头之后调用仍以非 OK 结束，说明后端已执行完并给出了响应、失败发生在本地（如响应超过 apigw 客户端 4 MiB 的接收上限，本地 `RESOURCE_EXHAUSTED` 映射为 429），按结果未知处理）：
  - **complete**：2xx 与后端给出（有 `InTrailer`）的其余 4xx 类状态（确定性结果）。路由可回放、响应体不超过 `max_response_bytes` 且字节预算足够时保存响应体；否则按「已完成、不可回放」只记摘要（扣 1 KiB），仍保证至多执行一次。
  - **release**（确定未执行）：失败发生在调用后端之前（认证、限流、请求体超限、JSON 解析、路由错误、apigw 本地 503 都排在幂等中间件之前，或发生在请求写出之前）；gRPC 失败但探针没有 `OutPayload`（如连接未就绪的快速 `UNAVAILABLE`）；后端明确返回（有 `InTrailer`、没有响应头）的 `UNAVAILABLE`、`RESOURCE_EXHAUSTED`、`ABORTED`、`UNIMPLEMENTED`（按 API-82，后端返回前三种时事务必须已回滚）；后端给出（有 `InTrailer`）的 `UNAUTHENTICATED`（401，后端拒绝了内部令牌，未执行）。apigw 本地产生的同类状态码（没有 `InTrailer`，或收到响应头之后）不释放。
  - **mark_unknown**（结果未知，`state = u`）：请求已写出，且以 `DEADLINE_EXCEEDED`（504）、`CANCELLED`、没有 `InTrailer` 的失败（如传输中断的 `UNAVAILABLE`）或后端返回的 `INTERNAL`、`UNKNOWN`、`DATA_LOSS` 结束；后端已发出响应头之后调用以非 OK 结束（失败发生在本地，如超过接收上限）、后端调用成功但写给客户端的不是 2xx（响应转码失败）同样按结果未知处理。Lua mark_unknown 校验 owner，写入 `state = u` 与请求摘要（不保存响应体，扣 1 KiB），TTL 取 `idempotency.ttl`。重复请求摘要一致返回 409 `CONFLICT`（`idempotency_state = outcome_unknown`），客户端查询资源确认结果后使用新键；摘要不一致仍返回 `IDEMPOTENCY_KEY_REUSED`。
- 预算（防止共享 Valkey 被幂等记录写满）：两级 GCRA 预算（`Limit{Rate: budget_kib, Burst: budget_kib, Period: idempotency.ttl}`），一个 TTL 内常驻量不超过 2 × 预算。acquire 前以 n = 0 查询两级预算（GCRA 对 n = 0 总是放行，以剩余量判断）：任一级剩余不足 1 KiB 时不占位、不转发，返回 429 `RATE_LIMITED`（metadata `idempotency_state = quota_exhausted`、`retry_after_ms` 取剩余量恢复到 1 KiB 的等待时长）+ `Retry-After`，不会悄悄退化成「不保证幂等」；complete 时按实际记录大小扣费，n = max(1, ceil(记录字节 / 1 KiB))，记录字节 = 响应体 + `Content-Type` + 256 字节固定开销（字段名、状态、owner、摘要与状态码），先扣租户级再扣全局级，GCRA 不回滚（全局级不足时租户级已扣的部分不退还），预算不足以保存响应体时改记「已完成、不可回放」，每个在途请求至多超出一条记录；扣费失败按 Valkey 失败处理（记录写入失败，见下）。
- 记录写入失败：complete 或 mark_unknown 写入 Valkey 失败时，计 `iot_apigw_idempotency_requests_total{result="record_failed"}` 并写 ERROR 日志，告警 `IotApigwIdempotencyRecordFailed`；占位在租期后消失，此后的重试可能重复执行（R-5）。
- 请求体中的 `request_id`（API-80）：apigw 不解析业务请求体，`request_id` 仍按 API-81 由服务处理；iam 目前接受但不去重（iam Q6 的去重位置已按本设计定为「北向由 apigw 处理 `Idempotency-Key`」），北向客户端应使用 `Idempotency-Key`；服务间调用（API-83）只能依赖 `request_id`，各服务何时实现去重见第 19 节 Q2。

### 8.7 OpenAPI 聚合

- 来源：`api.OpenAPIFS()`（T5 新增的 `api/openapi.go`，`//go:embed gen/openapi`）；只读取后端登记表中服务所在 proto 文件对应的 `*.swagger.json`（例如 `iot/iam/v1/user_service.proto` → `iot/iam/v1/user_service.swagger.json`）。
- 合并：`paths` 取并集，同一路径同一方法重复即启动失败（各文件路径唯一依赖生成选项 `expand_slashed_path_patterns=true`，API-150）；`definitions` 取并集（`openapi_naming_strategy=fqn`，同名定义内容必须相同，否则启动失败）；`tags` 只保留已登记服务；只保留 `operationId`（`<服务>_<方法>`）属于已登记服务的操作，合并结果须与路由表逐条对应：HTTP 方法一致，路径骨架一致（变量替换为其匹配模式后比较，如 `/api/v1/{name=users/*}` 与 `/api/v1/users/{user}`），每条路由恰好出现一个操作，否则启动失败（内嵌文档与 proto 不同步时启动即暴露）；路径参数须与路径中的占位符一一对应：http 注解中只匹配字面量的变量（如 `{name=account}`、`{account.name=account}`）展开后路径中没有占位符，其路径参数从文档中删除，其余不对应占位符的路径参数、或没有参数的占位符即启动失败；`info.title` 为常量 `Starling API`，`info.version` 取构建版本；`securityDefinitions`、默认 `security`、`consumes` 与 `produces` 取各文件的 `openapiv2_swagger` 选项，各文件不一致即启动失败；每个操作按 AuthRule 写入 `security`：匿名为 `[]`，其余按 `principal_types`（未声明时按 API-121 默认 USER 与 APP）列出 `BearerAuth`（USER）与 `AccessKeyAuth`（APP），只接受 SERVICE 主体的方法在北向没有可用的认证方式，合并失败；补充统一错误体 `ErrorBody` 定义（`{code, reason, message, requestId, details}`）与各操作的 `default` 响应。合并只在 `features.api_docs` 开启时于启动时执行一次，结果缓存。
- 这些变换只依据 proto 注解与 apigw 自身的错误体，不手工修改生成文件（API-152）。

### 8.8 兼容性

本设计只**新增**枚举值（`iot.common.v1.CommonErrorReason` 的 15～17、`iot.authn.v1.AuthnErrorReason` 的 6～7（P-B））、枚举值选项 `(iot.common.v1.http_status)`（扩展号 51004，只用于 HTTP 入口产生、没有对应 gRPC 状态码的传输类 reason）与新文件 `iot/apigw/v1/errors.proto`，`buf breaking` 通过。`pkg/authz.ErrStalePermission` 的 reason 从 `UNAUTHENTICATED` 改为 `TOKEN_REFRESH_REQUIRED`（P-B）：code 与 HTTP 状态不变，按 reason 判断「刷新」的客户端需同时识别两者——P1 尚无外部客户端，控制台与 SDK 随 P1 一起实现。

## 9. 事件

**生产**：不写 outbox、不发布领域事件。只发布一类业务审计：

| Stream | Subject | ce-type | 内容 | 提交点与幂等 |
|---|---|---|---|---|
| `AUDIT` | `audit.apigw.delegation.access`（`mq.AuditSubject("apigw", "delegation", "access")`） | 按 ADR-0028 | `iot.event.v1.AuditRecord`，代租户请求中 `AuthRule.audit = false` 的方法各一条（第 5.4 节，ADR-0032） | 拿到后端响应后同步发布并等待 PubAck，再写回客户端；失败返回 503 并丢弃后端响应；`Nats-Msg-Id` = 记录 `id`，iam-audit 以 `id` 为主键幂等落库 |

**消费**

| 名称 | 类型 | Stream / 过滤 | DeliverPolicy | AckWait / 处理超时 | MaxDeliver / DLQ | 批量 / 并发 / MaxAckPending | 幂等与合并 |
|---|---|---|---|---|---|---|---|
| `apigw-dom-token` | durable pull | `DOMAIN` / `dom.iam.token.revoked` | `DeliverNew`（将新建或删除消息可能超出覆盖时刻时覆盖纪元，ADR-0031） | 30s / 10s | 500（退避 1s 起、上限 5s，按抖动下限累计重投约 20.7 分钟（名义约 41 分钟），覆盖 `revocation.entry_ttl`；超过 `entry_ttl` 的事件视为已过期并跳过）/ `dlq.apigw.apigw-dom-token`，转入 DLQ 时自动覆盖纪元 | 64 / 2 / 512（≥ 3 副本 × 2 × 64） | sid 取并集（`SET PX`），uv 取最大值（Lua），ack 前 `WAITAOF`；不比较 `iat`、不按 `aggregate_version`（恒为 0）丢弃 |
| `apigw-dom-tenant` | durable pull | `DOMAIN` / `dom.iam.tenant.created`、`dom.iam.tenant.disabled`、`dom.iam.tenant.enabled` | `DeliverNew`（将新建或删除消息可能超出覆盖时刻时删除 `_synced` 与 `_gen`，启动后异步全量重建） | 30s / 10s | 240（退避 1s 起、上限 30s，约 1～2 小时，覆盖 Valkey 的恢复时间）/ `dlq.apigw.apigw-dom-tenant`，转入 DLQ 时自动触发全量重建 | 64 / 1 / 256 | 按 `aggregate_version`（`tenant.revision`）只接受更大版本，跳变超过上限不写入并触发重建；`created` 写「正常」；ack 前 `WAITAOF` |
| `dom.iam.app.changed` | core 订阅（每副本、无队列组；MQ-19 第二项受控例外） | `DOMAIN` 的 subject | — | — | 不适用（至多一次） | `iamclient.NewBroadcast` 默认缓冲 | 失效列出的 AK；`app_id` 为空或 `CHANGE_TENANT_APPS_DISABLED` 失效该租户全部 AK；订阅经服务器确认之后与重连 / slow consumer 时清空（此前开始的回源由失效代数阻止写入）；60 秒 TTL 兜底 |

- handler 经 `mq.Route` 按 ce-type 分发，未知类型 `ErrSkip`（MQ-51）；`DomainEvent.tenant_id` 必须非空且等于 `ce-tenant`，解码失败或字段缺失 `mq.Permanent` 进 DLQ 并告警（`IotApigwConsumerDLQ`）。
- Valkey 写失败或 `WAITAOF` 计数不足返回普通错误（退避重投）；消息转入 DLQ 时（Permanent、超过 MaxDeliver 或 MAX_DELIVERIES 通告补转，经 `ConsumerSpec.OnDeadLetter`，P-B；写入 DLQ 后先于 `Term` 至少调用一次，含命中去重窗口的重复写入，回调幂等）自动覆盖纪元（吊销）或在已同步的表上触发全量重建（租户），Valkey 不可用时持续重试直到成功。进入 DLQ 的 `tenant.disabled` 在重建完成前不生效，`tenant.enabled` 在重建完成前租户保持封禁。runbook 只保留排查原因与 DLQ 消息的处置（丢弃或重放）。
- durable 确保（P-B）：在组件 `Run` 内执行，先 `Stream.Consumer(ctx, durable)` 查询；返回 `jetstream.ErrConsumerNotFound`（将新建），或已存在但按下文「缺口判定」有消息在消费之前被删除时，视为「有缺口」（本文各处的「序号缺口」含义相同），先调用 `ConsumerSpec.OnGap`，成功后才创建 durable 或开始拉取；回调失败不创建、不拉取。确保阶段的任何失败（获取 stream、查询 durable、读取覆盖时刻、回调、创建）都按 1s 起、上限 30s 退避重试，每次失败记日志与 `iot_mq_consumer_ensure_errors_total{consumer}`，直到成功或 ctx 取消，不让进程退出。进程在任何时刻退出，下次启动仍能查到缺口，回调会再次执行；并发启动或「回调成功、创建失败」只会多覆盖一次纪元（或多删除一次标记），属于安全方向。
- **顺序与时间语义**：吊销按 sid 集合与 uv 下限判定，重复与乱序都安全；租户状态按版本单调；`app.changed` 天然幂等。吊销生效延迟 = iam outbox 发布延迟（200ms 轮询）+ 消费延迟（含 `WAITAOF`，everysec 下最多约 1 秒），目标 P99 ≤ 5 秒，以 `iot_apigw_revocation_lag_seconds`（`now − occur_time`）观测；租户状态生效延迟目标同样是 P99 ≤ 5 秒，以 `iot_apigw_tenant_state_lag_seconds` 观测。
- **NATS 授权**（`deploy/nats/nats-server.conf` 的 `APIGW_PERMISSIONS`，messaging-nats.md 第 13 节）：`audit.apigw.>` 发布（代租户审计，ADR-0032）、`dlq.apigw.>`、`$JS.API.INFO`、DOMAIN 与 DLQ 的 stream 查询、两个 durable 的查询、创建、拉取与 ack、`$JS.API.STREAM.MSG.GET.DOMAIN`、MAX_DELIVERIES 通告与 `dom.iam.app.changed` 订阅；不含 `$JS.API.STREAM.INFO.AUDIT` 与 `dom.iam.permission.changed` 订阅（T6 删除，ADR-0031，部分取代 ADR-0026 约定 6）；不使用 leader，不需要 KV 授权。

**缺口判定**（ADR-0031 约定 3，由 `pkg/mq` 实现）

DOMAIN 流含全部领域事件，而 durable 只订阅其中几个 subject。处理完全部匹配的消息之后其他消息过期，与匹配的消息尚未投递就过期，这两种情形的 `ConsumerInfo` 完全相同；已投递而未确认的消息过期后，服务器把它按已终止处理，`AckFloor` 照常前移（均为 NATS 2.15.2 实测）。因此只看消费者状态既会误报也会漏报。判定改由派生状态给出「不晚于哪个时刻发布的事件，即使没有消费也不影响正确性」，再与被删除消息的发布时间比较：

```go
// CoveredUntil 可选，只能与 OnGap 一起使用。返回时刻 w：派生状态已覆盖 w 及之前发布的全部事件，
// 这些事件即使没有被消费，也不影响正确性。返回零值表示没有任何覆盖。返回错误时不创建、不拉取，退避重试。
CoveredUntil func(ctx context.Context) (time.Time, error)
```

```mermaid
flowchart TD
  A["读取 durable，再读取流状态"] --> B{"durable 存在"}
  B -->|否| G["有缺口：OnGap 成功后创建"]
  B -->|是| C{"FirstSeq 大于 1"}
  C -->|否| N["没有缺口"]
  C -->|是| D{"设置了 CoveredUntil"}
  D -->|否| E{"AckFloor + 1 小于 FirstSeq"}
  E -->|是| G2["有缺口：OnGap 成功后拉取"]
  E -->|否| N
  D -->|是| F["R = 流中最早消息的时间<br/>流为空时取 LastTime"]
  F --> H{"R 非零且不晚于 w"}
  H -->|是| N
  H -->|否| G2
```

- 流的上限（MaxAge、MaxBytes、MaxMsgs）与按序号清除都从最旧的消息开始删除，因此全部被删除消息的发布时间都不晚于 R。`R ≤ w` 时，被删除的消息都已被派生状态覆盖，不论是否投递、是否确认。
- `R > w` 时一律按有缺口处理，可能误报，不会漏报，符合 ADR-0031 约定 3。
- 不设置 `CoveredUntil` 的 durable 以 `AckFloor` 判定。设置 `CoveredUntil` 而没有 `OnGap` 时，`NewConsumer` 返回错误。
- 日志的原因写明 R 与 w，便于核对。

| durable | w | 依据 |
|---|---|---|
| `apigw-dom-token` | 当前时间 − `revocation.entry_ttl`（20 分钟）− 1 分钟 | 吊销条目只需保留到访问令牌的最长寿命，更早的吊销事件本来就按已过期跳过；1 分钟吸收 apigw 与 NATS 的时钟偏差 |
| `apigw-dom-tenant` | `_synced`（Valkey 毫秒时间）− 1 小时；`_synced` 缺失时为零值；读取失败时返回错误 | 一次全量重建读取了 iam 当时的全部租户状态，早于重建开始时刻的事件都已包含在内；1 小时大于一次重建的耗时与时钟偏差之和 |

- DOMAIN 保留 7 天，正常运行时 R 约为 7 天前，两个 w 都远晚于它，重启不触发回调。MaxBytes 提前写满时 R 变近：实际保留时间短于约 21 分钟（吊销），或短于 1 小时加一个对账周期（租户）时，按有缺口处理。
- `_synced` 随周期对账更新。对账持续失败 7 天以上时 w 早于 R，下次启动按有缺口处理，这是预期行为。

## 10. 配置

`services/apigw/conf.Config`（内嵌 `app.Config`；环境变量前缀 `IOT_APIGW_`，层级用 `__`；密钥经 `*_FILE` 注入）：

| 键 | 类型 | 默认 | 校验 | secret |
|---|---|---|---|---|
| `app` | `app.Config` | `name=apigw`、管理端口 `:9090` | pkg | — |
| `http` | `httpx.ServerConfig` | `:8080`；`write_timeout` 60s | `write_timeout` 大于全部后端截止时间的最大值 | — |
| `gateway.request_timeout` | duration | 5s | 1s～30s（API-70 同步上限） | — |
| `backends.<名>.request_timeout` | duration | 同 `gateway.request_timeout`；command 为 33s | 1s～35s；`http.write_timeout` 与 `app.shutdown.timeout` 须大于全部后端的最大值 | — |
| `gateway.max_body_bytes` | int | 4 MiB | 1 KiB～32 MiB；同时作为 AK/SK 读取请求体的上限 | — |
| `gateway.trusted_proxies` | []string（CIDR） | 空（本地 compose 直连） | 合法 CIDR；生产不得含前缀长度 0 | — |
| `gateway.cors` | `httpx.CORSConfig`（P-B 增加 `exposed_headers`） | 来源为空；允许头：`Authorization`、`Content-Type`、`Accept-Language`、`Idempotency-Key`、`If-Match`、`X-Request-Id`、`X-Tenant-Id`、`X-Iot-*` 五个签名头、`traceparent`、`tracestate` | 生产不得含 `*`；`allow_credentials` 必须为 false（凭据在 `Authorization` 头，不用 Cookie） | — |
| `backends` | `map[string]BackendConfig` | 第 8.2 节的 8 个后端 | 键集合必须与登记表一致；`max_attempts` 强制为 1（北向不重试） | — |
| `iam_internal` | `grpcx.ClientConfig` | `timeout` 1s、`max_attempts` 3 | `target` 必填；`timeout` 同时作为 `ResolveAccessKey` 的回源总预算，由 data 层显式使用（第 8.5 节） | — |
| `jwks` | `authn.RemoteJWKSConfig` | 刷新 10m、最小间隔 30s、最长沿用 24h、超时 5s | `url` 必填 | — |
| `jwks_max_age` | duration | 5m | 北向 JWKS 的 `Cache-Control` | — |
| `user_token` | `authn.UserTokenConfig` | `iss=starling`、`aud=iot-api`、`ttl` 15m、`leeway` 30s | `ttl` 是用户令牌可接受的最长寿命（`exp − iat`），更长的令牌按 `TOKEN_INVALID` 拒绝（P-B）；必须不小于 iam 的 `user_token.ttl`，发布顺序见第 17 节 | — |
| `principal_token.issuer` / `ttl` / `leeway` | string / duration | `starling` / 60s / 5s | `ttl` ≤ 60s | — |
| `principal_token.active` / `keys` | string / `map[kid]{private_key, public_key}` | `apigwdev1`（本地） | kid 小写字母数字；`active` 的 `private_key` 必填；map 形式便于 `*_FILE` 注入（与 iam `jwt.keys` 相同） | `private_key` |
| `aksk.window` | duration | 5m | 1m～15m（SEC-42） | — |
| `cache` | `cache.Config` | 用户 `apigw`；`read_timeout` / `write_timeout` 200ms，与 data 层单次调用上限一致；其余项用默认值，建连、重试和等待连接池的耗时由单次调用的 context 上限截断（D4） | 生产 `password` 必填；`pool_size` 同时用于请求路径客户端与状态写入客户端（`valkey-state-writer`：消费者写入、纪元覆盖、`_synced` 删除与 `reset-epoch`，读超时 = `read_timeout` + `state_store.waitaof_timeout`，连接池独立），须大于单副本两个消费者的并发之和（写入客户端上等待 `WAITAOF` 的写入占用连接，第 7.1 节） | `password` |
| `nats` | `mq.Config` | 用户 `apigw` | — | `password` |
| `state_store.durable_replicas` | int | 0（本地单节点） | 0～5；生产必须 ≥ 1（等于每个分片的副本数，P5 拓扑评审确定） | — |
| `state_store.waitaof_timeout` | duration | 1500ms | 1100ms～5s（大于 everysec 的 1 秒刷盘周期） | — |
| `revocation.entry_ttl` | duration | 20m | ≥ `user_token.ttl` + `user_token.leeway`；与 `Verify` 的寿命校验一起，保证每个被接受的令牌都先于吊销条目与纪元窗口过期 | — |
| `revocation.epoch_skew` | duration | 2s | 0～30s | — |
| `revocation.consumer` / `tenant_state.consumer` | `mq.ConsumerSpec` 子集 | 见第 9 节 | `handle_timeout` ≤ `ack_wait` × 80%；`max_ack_pending` ≥ `batch_size` × `concurrency`；`revocation.consumer` 按退避抖动下限（名义延迟的 50%）计算的累计重投退避 ≥ `revocation.entry_ttl` | — |
| `tenant_state.page_size` / `rebuild_min_interval` | int / duration | 1000 / 5s | 1～1000 | — |
| `tenant_state.unknown_wait` | duration | 1s | 100ms～2s；运行时另取不超过请求剩余截止时间的 20% | — |
| `tenant_state.resync_interval` | duration | 10m | 1m～1h | — |
| `tenant_state.max_version_jump` | int | 1000 | ≥ 1 | — |
| `access_key_cache.max_entries` / `ttl` | int / duration | 10000 / 60s | `ttl` 1s～60s（iam 契约上限） | — |
| `ratelimit.ip` / `anonymous_ip` / `anonymous_refresh_ip` / `access_key_resolve_ip` / `access_key_resolve_global` / `tenant` / `user` / `app_default` | `ratelimit.Limit` | 见第 8.6 节 | `Limit.Validate` | — |
| `ratelimit.valkey_timeout` / `degraded_divisor` / `local_capacity` | duration / int / int | 100ms / 5 / 100000 | — | — |
| `idempotency.ttl` | duration | 24h | 1h～72h | — |
| `idempotency.max_response_bytes` | int | 64 KiB | 1 KiB～256 KiB | — |
| `idempotency.tenant_budget` / `global_budget` | 字节数 | 16 MiB / 128 MiB（`configs/apigw.yaml` 本地取 32 MiB，与本地 512 MB 实例相称） | 租户 1 MiB～256 MiB，全局 16 MiB～2 GiB；`global_budget` ≥ `tenant_budget`；2 × `global_budget` 不得超过第 11 节给 apigw 的 Valkey 预算 | — |
| `features.api_docs` | bool | false（`configs/apigw.yaml` 为 true） | — | — |

- 生产检查：`conf.CheckSecrets` 覆盖全部 secret；`DevSecretFingerprints` 登记 `.env.example` 中 apigw 用到的固定开发值（`IOT_NATS_APIGW_PASSWORD`、`IOT_VALKEY_APIGW_PASSWORD`），由 `conf_test` 与 `.env.example` 双向比对；`apigwdev1.key` 由 `make env` 随机生成，不登记。
- 本地端口：北向 `127.0.0.1:18082 → 8080`、管理 `127.0.0.1:19092 → 9090`（宿主 8080 / 9090 已被 ZLMediaKit / Prometheus 占用）；没有 gRPC 端口。
- 退出时限：`http.shutdown_timeout` 36s、`app.shutdown.timeout` 40s，写在 `DefaultConfig` 中（`pkg/httpx` 与 `pkg/app` 的默认值为 15s、30s，小于 command 后端的截止时间）。校验：全部后端截止时间的最大值 < `http.shutdown_timeout` < `app.shutdown.timeout`。依据见第 12 节「退出」。
- 协议常量（不设配置）：幂等键格式、租期余量 5 秒、XFF 最多检查 20 项、AK 格式预检、封禁哈希的保留字段名、Valkey 单次调用上限 200ms（`stateValkeyCallTimeout`）、匿名限流类别中的刷新类方法集合。

## 11. 容量评估

DOMAIN、AUDIT、DLQ 的 MaxBytes、流量假设和维护窗口见[共享的 JetStream 容量评估](jetstream.md#1-单副本容量评估)。

| 维度 | 估算值 | 依据 / 假设 | 压测实测 |
|---|---|---|---|
| 北向 QPS | 峰值约 2000 / 秒（控制台约 500、开放接口约 1500） | 1000 租户、10 万用户；开放接口按每租户峰值 1.5 / 秒 | 待 P5 |
| 认证开销 | JWT 校验（Ed25519）约 60µs；内部令牌签名约 30µs；AK 命中缓存时 HMAC 与请求体摘要约 10µs / KiB | 单核基准估算 | T1 / T3 基准测试 |
| Valkey 往返 / 请求 | 已认证：状态 pipeline 1 次 + 限流 3 次（IP、租户、用户 / 应用）；AK 另加 nonce 1 次，缓存未命中再加预过滤 1 次；幂等请求另加：两级预算查询 2 次（租户级、全局级各一次 EVAL；两个键不在同一 slot，且扣费须先租户后全局，所以不合并为 pipeline）+ 占位 1 次，回放或冲突到此结束（共 3 次）；转发后再加：释放 1 次，或扣费 2 次加写入 1 次（预算不足以保存响应体、退回只记摘要时，再加扣费 2 次），合计 4～8 次，正常完成为 6 次 | 本地 RTT < 0.5ms，合计约 2ms（幂等请求另加约 3ms）；每次各受 200ms 上限约束（D4） | — |
| Valkey 不可用时的附加延迟 | 已认证 JWT 请求：IP、租户、用户 3 层限流各 ≤ 100ms（降级）+ 状态读 200ms ≈ 500ms 后返回 503；AK 请求：IP 100ms + 预过滤 200ms（缓存未命中时）≈ 300ms 后 503，缓存命中时 IP 100ms + nonce 200ms ≈ 300ms 后 503 | 单次调用上限（D4），远低于 5s 截止时间，不会转成 504 | 故障注入集成测试 |
| Valkey 操作数 | 峰值约 1 万次 / 秒 | 2000 × 5（不含幂等请求；带 `Idempotency-Key` 的写请求每个另加约 6 次） | — |
| Valkey 内存 | 幂等记录常驻量上限 ≤ 2 × `idempotency.global_budget`（默认 256 MiB），单租户 ≤ 2 × `tenant_budget`（32 MiB）；其余 apigw 状态合计约 12 MiB（吊销条目 < 1 万键 < 1 MB、封禁哈希 1 万租户约 0.5 MB、限流键约 10 万约 10 MB、nonce 约 1 MB） | 用上限代替估算：正常负载按 0.5 / 秒 × 2 KiB 约 85 MiB / 天，低于全局预算的稳态速率（128 MiB / 天）。生产 maxmemory 按「apigw 份额 + 各服务在各自设计中给出的上限 + 30% 余量」规划；本地 compose 的 512 MB 共享实例在 `configs/apigw.yaml` 把 `global_budget` 设为 32 MiB | — |
| 下游放大 | 每个北向请求 1 次后端 gRPC；AK 未命中另加 1 次 `ResolveAccessKey`（命中率预计 > 99%，< 20 / 秒），受每副本全局回源令牌桶限制（≤ 60 / 秒 / 副本） | AK 缓存 60 秒；随机 AK 由预过滤挡在 iam 之前 | — |
| 纪元重置时的刷新尖峰 | 刷新 IP 桶突发 300、稳态 20 / 秒，单个出口 IP 可在 30 秒内放行约 900 个会话；平时每个 IP 可支撑约 1200 × 15 = 1.8 万个会话。iam 刷新 QPS 峰值：5 万个活跃会话在约 30 秒（客户端轮询周期 10～30 秒）内集中刷新，约 1700 / 秒，而不是平时的约 60 / 秒 | 刷新在 iam 中为一次会话行加锁更新（iam §6.2，无 argon2id），按 iam §12 的规格估算可以承受；不能承受时由客户端对 429 / 503 按 `Retry-After` 退避把尖峰摊平（G-N-8），P5 压测确认 | P5 |
| 指标序列 | `iot_http_requests_total{method,route,code}`：P3 将新增的 214 条路由按后端归并为 15 个 (method, route)，每种方法保留真实状态码。加上原有 172 个组合、JWKS、`/docs` 和至多 10 种未匹配方法，估算为 199 × 4 个常见状态码 ≈ 796 个序列。`iot_http_request_duration_seconds{method,route}`：每个组合 = 桶数 + 3 条（`+Inf`、`_sum`、`_count`），若按路由区分，按标准 14 个桶将超过 OBS-12。处置：耗时 histogram 不按路由区分（`route` 固定为 `*`，附录 A G-N-6 方案 (b)），组合数只取决于 `method`（归一后至多 10 个取值），并改用北向专用桶 `{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}`，每个组合 13 条，至多 10 × 13 = 130 | OBS-12 单指标 ≤ 1000。依据：除 command 外的后端截止时间为 5 秒（G10），command 同步等待设备的两条路由不计入本直方图（第 14 节），因此不设 10s / 30s 两个桶；1ms 与 2.5ms 两个桶对含网络与认证往返的网关没有意义；保留 `le="1"` 供延迟 SLO 使用。这是对「HTTP 标准指标使用 `DurationBuckets`」的偏差，按 OBS-14 在帮助文本中说明原因；`method` 标签归一到已知方法集合，集合外记为 `OTHER`（OBS-10）。P3 已按 G-N-6 复核请求计数，保留 `code` 供同步命令的 504 排除规则使用 | — |
| 实例 | 3 副本 × 2 核 / 512 MiB | CPU 主要在 TLS 之后的 JSON 编解码与签名 | — |

**瓶颈与扩展**：apigw 无本地状态，水平扩展副本即可；首个瓶颈是 Valkey 的每请求往返数（约 5 次，幂等请求另加约 6 次）——超过单实例能力时把限流改为 Cluster 部署（限流键按租户 / 用户分散，单键操作兼容 Cluster），或把 IP 层改为纯进程内限流。吊销 slot `{rev}` 与封禁哈希是每个请求都要读的固定 slot，Cluster 扩容不会分散这部分读取；按 2000 QPS 估算远低于单分片能力，超出时再评估进程内短 TTL 缓存纪元。

## 12. 可靠性

**失败模式与降级**

| 故障场景 | 影响 | 检测 | 处置与降级 |
|---|---|---|---|
| Valkey 不可用 | 已认证请求在约 500ms 内 503（吊销 / 封禁 / nonce / 幂等存储不可读，fail closed）；匿名路由（登录、刷新）可用；限流降级进程内 | `iot_apigw_state_store_errors_total`、`IotApigwStateStoreUnavailable` | Valkey **不**计入就绪：全部副本摘流会让匿名路由也不可用。吊销事件重投覆盖 `entry_ttl`，超过即视为已过期并跳过；租户事件 MaxDeliver 覆盖约 1～2 小时，仍失败转入 DLQ 后自动触发重建 |
| Valkey 数据丢失（实例重建、清空；无持久化的主节点重启后以空数据接管 slot） | 吊销条目、纪元、封禁表丢失；nonce 记录丢失（时间窗内的签名可被重放）；幂等记录丢失 | 纪元缺失、`_synced` 缺失 | 纪元重新初始化：用户令牌强制刷新 20 分钟，AK 签名在 2 × 时间窗内拒绝纪元前的时间戳；封禁表 503 → 自动重建（ADR-0031）；`IotApigwRevocationEpochReset` 通知 |
| Valkey 节点宕机（AOF everysec，主机或内核层故障） | 未 fsync 的写入丢失（最近约 1 秒）；纪元与 `_synced` 仍在 | — | 自动恢复：两个消费者与纪元覆盖在 ack 前等待 `WAITAOF` 本地落盘，丢失的只会是还没 ack 的消息，由 NATS 重投补齐；请求路径写入的 nonce 与幂等记录的部分丢失见第 13 节 R-6、R-5 |
| Valkey 主从切换（异步复制） | 在 `WAITAOF`（`durable_replicas` ≥ 1）保证下，已 ack 的吊销、封禁条目与纪元覆盖不会丢；未 ack 的消息重投；nonce 与幂等记录最近的写入可能丢失 | Sentinel / 集群事件；副本不足时 `WAITAOF` 计数不足、消费停滞，由 `IotApigwDomainConsumerStuck` 发现 | 自动恢复；生产配置校验要求 `durable_replicas` ≥ 1。`apigw revocation reset-epoch` 只在自动处置失败时使用（第 19 节 Q1 只剩配置与拓扑不一致的风险） |
| Valkey 内存写满（noeviction） | 写入全部失败、读取仍然成功：吊销与 uv 事件写不进去、退避重投（期间新吊销的会话仍能通过 apigw，fail open，后端写方法由 iam §9.1 的会话复核兜底）；幂等 acquire 与 nonce 返回 503；限流降级进程内；`reset-epoch` 也会失败 | `IotApigwStateStoreUnavailable`（`op="write"`）、`IotApigwDomainConsumerStuck`、`IotInfraValkeyMemoryHigh` | runbook：先释放内存（定位异常前缀；如果是 apigw，用 SCAN + UNLINK 删除 `iot:apigw:idem:*`，只会失去去重，不影响安全），再执行 `apigw revocation reset-epoch`，最后回放 DLQ 中的吊销消息。幂等预算（第 8.6 节）限定 apigw 自身的增长 |
| NATS 不可用 | 吊销、封禁、AK 失效延迟（iam outbox 同样积压）；请求处理不受影响；代租户的非审计方法 503（审计发布失败） | `iot_mq_connected{service="apigw"}`、`IotApigwDomainConsumerStuck`、`IotApigwDelegationAuditFailing` | NATS 不计入就绪；重连后 durable 追平，AK 缓存清空（`app.changed` 订阅每次经服务器确认之后同样清空，在途回源由失效代数阻止写入）；nats.go 放弃重连（授权失败或用完 `max_reconnects`）时进程退出，由编排系统重启 |
| 吊销 / 封禁消费者处理失败（非 Valkey 原因） | 对应吊销或封禁在转入 DLQ 前不会生效 | `IotApigwDomainConsumerNak`、`IotApigwDomainConsumerStuck` | runbook 排查处理错误；转入 DLQ 后自动处置（下一行） |
| 消费者消息进 DLQ | 对应吊销或封禁未应用；`tenant.disabled` 未应用时，停用租户的用户令牌在重建前仍可访问（最长 15 分钟） | `IotApigwConsumerDLQ`（critical） | 自动：吊销 → 覆盖纪元，租户 → 在已同步的表上全量重建（不删除 `_synced`）；`pkg/mq` 在写入 DLQ 成功后、执行 `Term` 前调用 `OnDeadLetter`（含命中去重窗口的重复写入，至少一次且幂等），关闭「写入 DLQ 后、回调或 Term 前进程退出导致重投被判重复而漏回调」的窗口；runbook：排查原因后丢弃或重放 DLQ 消息。残余：吊销侧待处理标记只存在进程内，Valkey 恢复或后台写入完成之前进程重启会丢失标记（若 `iot_mq_dlq_messages_total` 尚未被抓取也可能漏报 `IotApigwConsumerDLQ`，此时重投或 `IotApigwRevocationEpochReset` 仍按对应路径兜底），必要时按 runbook 手工执行 `reset-epoch`；租户侧由周期对账兜住 |
| iam 不可用 | 业务请求由后端返回 503；JWT 验签继续（JWKS 缓存最长 24 小时）；AK 命中缓存的请求继续，未命中 503；封禁重建失败；未知租户的请求 503 | 后端 5xx、`IotApigwAccessKeyResolveUnavailable`、`IotApigwTenantStateRebuildFailing` | 新副本在 JWKS 首次拉取成功前不就绪；封禁重建失败时，若 `_synced` 仍在则继续服务 |
| 依赖故障期间重启、扩容或发布 | Valkey 故障：新副本能就绪，匿名路由可用，已认证请求 503；NATS 故障：能就绪，请求处理正常，durable 在后台重试，缺口在 NATS 恢复后才能发现（风险等同于上面的「NATS 不可用」）；iam 故障：不能就绪（等待 JWKS），K8s 滚动发布卡在 maxUnavailable，compose 部署下重建的容器不可用 | 就绪状态、上述各告警 | 就绪闸门只含路由表与 JWKS（第 14 节）；发布前确认 iam 的 JWKS 可访问（第 17 节） |
| KMS 不可用 | `ResolveAccessKey` 返回 `UNAVAILABLE` | 同上 | 503，不伪装为签名错误（取舍见第 13 节） |
| JWKS 拉取失败 | 已知 kid 继续验签；新 kid（iam 轮换密钥后）的令牌 503 | `iot_authn_jwks_fetches_total{result="error"}`、`IotApigwJWKSStale` | 退避重试；iam 轮换须先发布新公钥（iam §14） |
| 后端超时 | 504 `TIMEOUT`（需要由 apigw 审计的代租户读为 503，第 5.4 节） | 后端 RED | 不重试；幂等记录标记为结果未知（保留到 `idempotency.ttl`） |
| 实例被杀 / 滚动升级 | 在途请求 | — | `pkg/app` 摘流 → drain 5s → 等在途（`shutdown.timeout` 40s，大于全部后端截止时间的最大值）；幂等占位按租期释放；durable 未 ack 的消息重投（合并幂等）；DLQ 待处理标记丢失的影响见「消费者消息进 DLQ」 |

**超时与重试**

| 调用 | 超时 | 重试 | 幂等保障 |
|---|---|---|---|
| 北向请求 | `gateway.request_timeout` 5s，可按后端设置（command 33s），deadline 经 gRPC 全链路传递；客户端 `Grpc-Timeout` 无效 | 不重试（`max_attempts = 1`；gRPC 透明重试只在请求未发出时发生） | `Idempotency-Key`（第 8.6 节）、etag |
| `ResolveAccessKey` | 1s 总预算（含重试），由 data 层显式设置截止时间，与请求 ctx 解耦；最坏情况占用请求 5s 预算中的约 1s | `UNAVAILABLE` 至多 3 次，都在 1s 内 | 只读 |
| `ListTenantStates` | 每页 1s（异步重建的 ctx 没有截止时间，由 grpcx `Timeout` 生效） | `UNAVAILABLE` 至多 3 次；重建失败按 1s～30s 退避 | 只读 |
| Valkey 状态读取 / 写入 | 每次调用由 data 层代码常量 `stateValkeyCallTimeout = 200ms` 的 context 限定，覆盖取连接、建连重拨和命令重试；`cache.read_timeout` / `write_timeout` 200ms 约束已建立连接上的读写；消费者写入另加 `state_store.waitaof_timeout` | 不重试，超时与其他错误一律按 `UNAVAILABLE` 处理（请求 503；消费者退避重投） | 写入幂等 |
| Valkey 限流 | 100ms | 不重试，降级进程内 | — |
| 代租户审计发布 | 请求剩余截止时间与 `nats.publish_timeout` 的较小者 | 不重试（503） | 客户端库在无响应者时的重发由 `Nats-Msg-Id` 去重 |
| 事件消费 | AckWait 30s，处理 10s | `apigw-dom-token` 退避 1s～5s、500 次；`apigw-dom-tenant` 退避 1s～30s、240 次；之后 DLQ 并自动处置 | 合并幂等 |

go-redis 默认的 `dial_timeout` 5s、`max_retries` 3、`pool_timeout`（`read_timeout` + 1s）会让 Valkey 黑洞或连接池耗尽时单条命令耗时数秒，因此必须由 context 截断。

**提交点**：吊销 / 封禁事件在 Valkey 写入成功且 `WAITAOF` 计数满足后 ack；纪元覆盖同样等待 `WAITAOF`；幂等记录在后端返回结果后写入（complete 或 mark_unknown），写入失败计 `record_failed`、写 ERROR 日志并告警（结果已返回客户端，占位在租期后消失，R-5）；代租户审计在写回响应之前收到 PubAck。

**一致性**：apigw 的状态全部由 iam 的事件与 `ListTenantStates` 最终一致地派生；吊销表丢失由 iam 的刷新判定兜底，封禁表丢失由全量重建兜底。

**退出**：收到停止信号后，先摘流，再等待在途请求。各时限须逐级放宽，否则外层先到时会断开仍在执行的请求：

| 时限 | 取值 | 作用 |
|---|---|---|
| `app.shutdown.drain_delay` | 5s | 就绪置为不可用，等待负载均衡摘流，期间照常处理新请求 |
| 在途请求的截止时间 | 最长 33s（command），其他后端 5s | 摘流结束后停止接收，在途请求各自等到结果或截止时间 |
| `http.shutdown_timeout` | 36s | 从摘流结束算起，到时 `pkg/httpx` 强制断开仍在处理的连接，客户端得不到响应而后端可能已经执行；比最长的截止时间多 3 秒，用于写回响应 |
| `app.shutdown.timeout` | 40s | 与上一项同时起算，留 4 秒关闭 gRPC 连接、NATS、Valkey 与追踪导出 |
| 编排系统的强制结束时限 | compose `stop_grace_period` 50s，Kubernetes `terminationGracePeriodSeconds` 60s | 大于摘流与 `app.shutdown.timeout` 之和 45 秒 |

## 13. 安全

| 方面 | 设计 |
|---|---|
| 认证 | 用户：EdDSA JWT（iam JWKS），校验 typ / iss / aud / exp / kid，以及 iat 存在且 `exp − iat ≤ user_token.ttl`；应用：AK/SK（HMAC-SHA256、±5 分钟、nonce）；匿名方法不建立主体，只在中间件写入匿名标记后附 apigw 服务令牌；没有认证结果的出站调用 fail closed（D3）；后端只接受 apigw 签发的 60 秒内部令牌（kid 与主体类型绑定，ADR-0027） |
| 授权 | 不在 apigw 判定（零信任在各服务）；apigw 保证 internal、流式、未声明 AuthRule 的方法不可达 |
| 多租户 | 租户只来自令牌或 AK 解析结果；`X-Tenant-Id` 只对 padm 用户有效并改写主体（`htid` 记录本人租户），其余一律 `TENANT_MISMATCH`；目标租户已停用时只放行 GET；后端只从主体取租户 |
| BOLA | 不涉及（各服务按 ID 校验租户与数据范围） |
| 敏感字段 | SK 只在进程内缓存（≤ 60 秒），不写日志、指标、错误与 Valkey；访问令牌、签名、`Authorization`、`Cookie` 不进日志（LOG-50）；可能输出 `SENSITIVITY_SECRET` 字段（不计 `INPUT_ONLY` 字段）的响应不写入幂等记录；代租户审计不记录请求体与响应体 |
| 出站请求 | 只访问平台内部地址（iam gRPC、iam JWKS）；JWKS 经 `pkg/authn.RemoteJWKS`（client 传 nil，不在 `services/` 中书写 `http.Client`，SEC-72）；不使用 `httputil.ReverseProxy` |
| 用户脚本 | 不涉及 |
| 审计 | apigw 为后端未审计的代租户请求写业务审计（SEC-51，ADR-0032，第 5.4 节），发布失败即拒绝；其余只有访问日志：INFO 级完整留存（含还原的客户端 IP、主体、代租户的本人租户、结果 reason），只作运行排查和与审计按请求 ID 关联之用，不作为业务审计（LOG-01） |

**AK 解析不可用时的对外表现（取舍）**：KMS 或 iam 故障时，有效 AK 得到 503，不存在的 AK 仍得到 401 `SIGNATURE_INVALID`（0033 §1.5 风险）。选择 503 的理由：把基础设施故障伪装成签名错误会让合法调用方去轮换密钥、并掩盖故障；以 `IotApigwAccessKeyResolveUnavailable` 告警缩短窗口。AK 是否存在本来就能从响应耗时区分出来（缓存命中与回源 iam 耗时不同；预过滤让租户段是否存在同样可区分）。AK 含 130 位随机数，也不是机密，所以 AK 是否存在不作为安全边界；故障期间 503 与 401 的差别只是让这种区分更直接。

**STRIDE 威胁分析**

| 类别 | 威胁场景 | 对策 |
|---|---|---|
| S 伪装 | 伪造访问令牌或内部主体令牌；客户端伪造 `Grpc-Metadata-X-Iot-Principal`、`x-iot-client-ip`；伪造 `X-Forwarded-For` 绕过登录白名单或按 IP 限流；重放 AK 签名；非 padm 借 `X-Tenant-Id` 冒充其他租户 | EdDSA 验签与 kid；头白名单 + 出站 metadata 白名单；SEC-67 自右向左还原、只信任配置的代理，删除全部转发类头；nonce 去重 + 时间窗，nonce 表丢失由纪元兜底（ADR-0031 约定 8）；代租户只对 padm 生效 |
| T 篡改 | 篡改请求体或查询串（AK/SK）；`X-HTTP-Method-Override` 或 form POST 回退改写请求方法；伪造 `dom.iam.*` 事件使封禁失效或滥发吊销 | 签名覆盖方法、路径、查询、关键头与请求体摘要；禁用方法覆盖与 POST → GET 表单回退；`dom.iam.>` 只能由 iam 发布，data-api 的 DLQ 重放除外（MQ-59 / 60，可发布 `dom.iam.tenant.*` 和 `dom.iam.token.revoked`，见 iam §14）；消费端校验 `tenant_id` 与 `ce-tenant`；租户事件按版本合并，并设跳变上限（第 6.2 节） |
| R 抵赖 | 否认通过 apigw 发起的操作 | 变更操作由后端审计；代租户读操作由 apigw 审计（ADR-0032）；访问日志（请求 ID、主体、租户、本人租户、客户端 IP、路由、状态、reason）按同一请求 ID 与审计关联 |
| I 信息泄露 | 北向 JWT 被转发到全部后端（grpc-gateway 默认）；SK 进入日志或 Valkey；错误体暴露内部细节；后端 header metadata 泄露；探测应用白名单 | 删除 `Authorization` 并按白名单出站；SK 只在进程内；`INTERNAL` 类错误统一文案（ERR-31）；不回传后端 metadata；白名单判定放在验签之后；AK 是否存在可经时序区分，不作为安全边界（见上文取舍） |
| D 拒绝服务 | 洪泛（含匿名登录）；超大请求体；随机 AK 洪泛放大到 iam；form POST 到只有 GET 的路由制造 5xx；Valkey 故障使网关不可用；幂等记录写满共享 Valkey；吊销表丢失引发刷新尖峰；不持有 SK、只知道 AK 的人借合并的回源把自己 IP 的 `akres` 超限传给同一 AK 的其他客户端 | 分层限流（登录类匿名路由更严，刷新单独计数）；请求体上限与 413；AK 格式预检 + 租户状态表预过滤（缓存未命中时）+ AK 回源限额（按 IP + 每副本全局）+ `IotApigwSignatureFailureSpike` / `IotApigwAccessKeyResolveThrottled`；回源合并键含客户端 IP，IP 层判定不跨 IP 共享；禁用 path length fallback（405，不进入认证）；Valkey 不计入就绪（匿名路由仍可用），单次调用 200ms 上限；幂等记录按租户与全局字节预算；刷新有每会话限流 |
| E 权限提升 | 调用 internal 方法；未声明 AuthRule 的方法被当作匿名；form POST 被交给同模板的 GET handler 后按错误的 AuthRule 判定；认证漏挂时以 apigw 服务主体调用后端；应用主体管理凭据；已吊销会话或停用租户继续访问 | 启动校验 + 路由表 fail closed；请求方法不可改写（D2）；出站 TokenSource 没有认证结果时拒绝（D3）；网关和后端分别核对主体类型（应用不能调用凭据管理接口）；吊销 / uv / 纪元 / 封禁判定 fail closed |

**已知剩余风险**（如实登记）

| 编号 | 风险 | 处置 |
|---|---|---|
| Q4（iam） | apigw 的内部令牌私钥可签任意用户主体（含 padm），是高价值目标 | 私钥经 secret 注入、只挂载到 apigw；60 秒寿命；kid 轮换流程（iam §14）；网格 mTLS 与 NetworkPolicy（P5） |
| Q11（iam） | `ResolveAccessKey` 以明文把 SK 交给 apigw，apigw 进程内缓存 60 秒 | 只放行 apigw（iam 白名单 + biz 复核 + 告警）；中长期由 iam 提供验签或加密下发（iam Q11） |
| R-1 | 吊销生效前约 5 秒内，已吊销会话的令牌仍可能到达后端；`durable_replicas` 配置低于实际拓扑时，主从切换可能丢失已 ack 的条目 | iam 的写方法自行复核会话（iam §9.1）；生产配置校验 `durable_replicas` ≥ 1；Q1 |
| R-2 | 恢复窗口内的纪元判定依赖 iam 与 Valkey 的时钟偏差 ≤ 余量（默认 2 秒） | NTP；余量可配置（ADR-0031） |
| R-3 | 停用前签发的访问令牌在重新启用后仍可用到过期（≤ 15 分钟） | iam 已接受（0032）；apigw 不按 `sessions_not_before` 判定 |
| R-4 | 本地 compose 没有服务网格，`ResolveAccessKey` 的 SK 以明文 gRPC 传输 | 仅限本地；生产经网格 mTLS（iam §14） |
| R-5 | apigw 崩溃，或 complete / mark_unknown 写入 Valkey 失败时，占位在租期（截止时间 + 5 秒）后消失，此后的重试可能重复执行；Valkey 宕机或切换丢失最近约 1 秒的幂等记录同理 | `record_failed` 告警；后端对自然唯一键（名称等）的约束兜底；AK 签发受每应用 2 个有效密钥上限约束 |
| R-6 | Valkey 数据丢失后，客户端时钟偏快的已截获签名请求（时间戳晚于纪元 + 余量）在 ≤ 5 分钟内可重放一次；Valkey 宕机或主从切换丢失最近约 1 秒的 nonce 记录时（纪元仍在），这些签名请求在时间窗内同样可再重放一次 | 纪元判定（第 6.1 节）；写请求使用 `Idempotency-Key`；暴露量受客户端时钟超前量与 1 秒的丢失窗口限定；Q1 |
| R-7 | data-api（DLQ 重放方）被攻破后可以伪造吊销事件和租户状态事件（iam §14、messaging-nats.md 第 13 节）。伪造的 sid 吊销只会让会话下线；伪造一个极大的 uv 会让该用户之后的令牌全部被拒；租户事件由跳变上限拦截 | 依靠 data-api 的访问控制、重放审计和 `Iot-Replay` 头告警；runbook 增加两项恢复操作：删除单个用户的 uv 键；删除整个 `iot:apigw:tenant:states` 哈希（不只是 `_synced`），让表经 503 → 全量重建回到 iam 的值 |
| R-8 | 缺口判定（第 9 节）发现不了按 subject 清除消息或删除单条消息：它们不从最旧的消息开始，`FirstSeq` 可能不变 | 服务账号没有这两项权限；管理员对 `dom.iam.token.revoked`、`dom.iam.tenant.*` 执行之后，须运行 `apigw revocation reset-epoch`，并删除 `iot:apigw:tenant:states` 的 `_synced` 字段（[JetStream 值班手册](../ops/runbooks/mq/README.md)） |
| R-9 | Cluster 下 nonce 键分散在各分片，只丢失不含 `{rev}` 的分片时纪元仍在，该分片上的 nonce 丢失不会被发现，时间窗内的签名可重放一次 | P5 拓扑评审；写请求使用 `Idempotency-Key` |

## 14. 监控告警

**指标**（注册到 `app.Metrics()`，标签有界，不含租户、用户、AK、IP）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_apigw_auth_requests_total` | Counter | `auth`（`jwt`、`aksk`、`anonymous`，与访问日志字段 `auth` 同名同值）、`result`（`ok`、`missing`、`token_invalid`、`token_expired`、`session_revoked`、`refresh_required`、`tenant_disabled`、`tenant_mismatch`、`tenant_not_found`、`tenant_unknown`、`signature_invalid`、`signature_expired`、`nonce_replayed`、`ip_denied`、`unavailable`；`tenant_mismatch` 含 `X-Tenant-Id` 被拒的两种情况：主体不是 padm 用户（403 `TENANT_MISMATCH`）与格式非法（400 `INVALID_ARGUMENT`）；限流结果不计入，含 AK 回源被 `akres` 层拒绝的 429，访问日志 `error_reason` 仍记 `RATE_LIMITED`） | 认证结果（L-31 的「校验与失败原因」） |
| `iot_apigw_auth_duration_seconds` | Histogram | `auth` | 认证中间件耗时（含 Valkey 往返），`metrics.DurationBuckets`，带 exemplar |
| `iot_apigw_principal_tokens_issued_total` | Counter | `audience`（`iam`、`internal`）、`type`（`user`、`app`、`service`）、`result`（`ok`、`error`） | 内部令牌签发（L-31 的「签发」） |
| `iot_apigw_outbound_token_errors_total` | Counter | `reason`（`no_auth_result`） | 出站调用没有认证结果（实现缺陷，D3） |
| `iot_apigw_revocation_events_total` | Counter | `kind`（`session`、`user_version`）、`result`（`applied`、`expired`、`invalid`、`error`） | 吊销事件；`expired` 为超过 `entry_ttl` 后跳过 |
| `iot_apigw_revocation_lag_seconds` | Histogram | — | 会话吊销与 uv 生效延迟（应用时刻 − `occur_time`，ADR-0026 确认方式） |
| `iot_apigw_revocation_epoch_resets_total` | Counter | `reason`（`missing`、`consumer_gap`、`dlq`、`manual`；`manual` 只在 `reset-epoch` 子命令进程内计数） | 纪元写入 |
| `iot_apigw_tenant_state_events_total` | Counter | `result`（`applied`、`stale`、`rejected_jump`、`invalid`、`error`） | 租户事件合并 |
| `iot_apigw_tenant_state_lag_seconds` | Histogram | — | 租户事件生效延迟（Valkey 写入成功时刻 − `occur_time`，只对 `result="applied"` 的事件观测，含 created / disabled / enabled） |
| `iot_apigw_tenant_state_rebuilds_total` | Counter | `trigger`（`startup`、`unsynced`、`unknown_tenant`、`version_jump`、`dlq`、`resync`）、`result`（`ok`、`error`、`lost`） | 全量重建；`lost` 表示重建中途表丢失（异常信号） |
| `iot_apigw_tenant_state_rebuild_duration_seconds` | Histogram | — | 重建耗时 |
| `iot_apigw_state_store_errors_total` | Counter | `op`（`read`、`write`） | Valkey 状态读写失败或超时、`WAITAOF` 计数不足（fail closed 的信号） |
| `iot_apigw_access_key_cache_requests_total` | Counter | `result`（`hit`、`miss`） | AK 缓存 |
| `iot_apigw_access_key_cache_entries` | Gauge | — | 当前条目数 |
| `iot_apigw_access_key_cache_invalidations_total` | Counter | `scope`（`keys`、`tenant`、`all`） | 广播失效 |
| `iot_apigw_access_key_resolves_total` | Counter | `result`（`found`、`not_found`、`unavailable`、`error`、`precheck_rejected`、`throttled`） | 回源 iam；`precheck_rejected` 为租户段预过滤拒绝，`throttled` 为超过回源全局限额 |
| `iot_apigw_idempotency_requests_total` | Counter | `result`（`acquired`、`replayed`、`in_progress`、`mismatch`、`not_replayable`、`outcome_unknown`、`released`、`unknown`、`too_large`、`over_quota`、`bytes_over_quota`、`record_failed`、`unavailable`） | 幂等；`acquired` 为占位成功，`unknown` 为写入结果未知记录，`outcome_unknown` 为重复请求命中该记录，`not_replayable` 为重复请求命中「已完成、不可回放」记录，`too_large` 为响应体超过 `max_response_bytes` 而只记摘要，`over_quota` 为预算耗尽被拒，`bytes_over_quota` 为超出字节预算而只记摘要，`unavailable` 为预算查询或占位失败（503） |
| `iot_apigw_delegation_audit_total` | Counter | `result`（`ok`、`error`） | 代租户审计发布（ADR-0032） |
| `iot_apigw_ratelimit_fallbacks_total` | Counter | `limiter` | 限流降级到进程内 |
| pkg 提供 | — | — | `iot_http_requests_total` / `iot_http_request_duration_seconds`（`server="api"`，后者使用北向专用桶，见第 11 节）、`iot_ratelimit_requests_total{limiter="apigw_*"}`、`iot_authn_jwks_fetches_total{result}` 与 `iot_authn_jwks_last_success_timestamp_seconds`（P-B）、`iot_iamclient_broadcast_*`、`iot_mq_*`（含 `iot_mq_consumer_pending_messages`、`iot_mq_consumer_ack_pending_messages`、`iot_mq_messages_handled_total`，P-B 新增 `iot_mq_consumer_ensure_errors_total`）、`iot_cache_*`。gRPC 客户端由 otelgrpc 只生成追踪，没有 Prometheus 指标，iam 后端延迟取 iam 的 `grpc_server_handling_seconds` |

以上指标由 T1 在 `internal/data/metrics.go` 集中定义并注册，T6 登记到 `docs/standards/observability.md` 第 2.3 节。「增长」类告警用到的固定标签组合在启动时预置 0：`auth_requests{result="unavailable"}`、`auth_requests{result="tenant_unknown"}`、`outbound_token_errors{reason="no_auth_result"}`、`state_store_errors{op}`、`access_key_resolves{result="unavailable"}`、`access_key_resolves{result="throttled"}`、`revocation_epoch_resets{reason}`、`tenant_state_events{result="rejected_jump"}`、`tenant_state_rebuilds{result="error"}`、`tenant_state_rebuilds{result="lost"}`、`idempotency_requests{result="record_failed"}`、`idempotency_requests{result="over_quota"}`、`idempotency_requests{result="bytes_over_quota"}`、`delegation_audit{result="error"}`。

按 G-N-6 复核**北向请求计数**时发现，386 条公开路由各按四种常见状态码计数会超过 OBS-12 的序列预算。新服务由 `service.NewServiceSpec` 登记，使用 `httpx.WithRequestRouteGroups` 对 `iot_http_requests_total` 的 `route` 归组。模板到分组的映射只由启动时的描述符生成。

| P3 服务 | 计数器的 `route` | HTTP 方法数 |
|---|---|---|
| data 新增的分析、降采样策略和导出 | `/api/v1/data/*` | 3 |
| rule | `/api/v1/rule/*` | 4 |
| alarm | `/api/v1/alarm/*` | 4 |
| notify | `/api/v1/notify/*` | 4 |

保留原服务的路由标签和所有真实 HTTP 状态码，便于在可用性计算中仅排除两条同步命令的 504。分组不影响追踪、访问日志和路由匹配。定位具体 P3 接口时使用计数器 exemplar 关联追踪，按 `rpc` 查询日志。

**日志与追踪**：访问日志一行一个请求（`app.AccessLogger()`，不采样，P-B），字段：`method`、`path`、`route`、`status`、`bytes`、`duration_ms`、`remote`（TCP 对端）、`client_ip`（还原结果）、`user_agent`、`request_id`、`trace_id`、`tenant_id`、`user_id`（用户或应用 ID）、`principal_type`、`home_tenant_id`（代租户时）、`auth`（`jwt` / `aksk` / `anonymous`）、`rpc`、`error_reason`、`idempotency`（进入幂等处理的请求，取值同 `iot_apigw_idempotency_requests_total` 的 `result`；转发的请求取 complete、mark_unknown 或 release 的最终结果，可回放的正常完成为 `acquired`）；不记查询串、请求体、响应体与任何凭据（LOG-72、LOG-50）。级别：2xx / 3xx INFO，4xx INFO（401、403 为 WARN），5xx ERROR（P-B 与 LOG §8 对齐）。HTTP span 名为「方法 + 路由模板」，认证中间件在该 span 上写 `iot.tenant_id`、`iot.principal_type`、`iot.reason`，预期内的 4xx 不标 Error（OBS-42）；全量重建建 span `apigw.TenantStateRebuild`；Valkey 与 gRPC 子 span 由 `pkg/cache` 与 otelgrpc 生成。

**看板**：`deploy/observability/grafana/dashboards/iot-apigw.json`（uid `iot-apigw`）：概览（RED 按路由、5xx 比例、P99、SLO 燃烧率）；业务（认证结果（按 `auth`）、吊销与封禁生效延迟、纪元重置、封禁事件与重建、AK 缓存命中与回源（含预过滤与限额）、限流拒绝与降级、幂等结果、幂等新建速率与 `over_quota` 计数、代租户审计）；依赖（Valkey 错误与连接池、共用 Valkey 的内存使用率（幂等预算余量没有单独的指标，以 `acquired` 速率、`over_quota` 计数与 Valkey 内存观察）、NATS 连接与消费积压（未投递 + 未确认）、iam 后端延迟、JWKS 新鲜度、`app.changed` 广播）；运行时。`iot_http_*` 与 `iot_authn_jwks_*` 由 pkg 提供、其他服务同样输出，看板、记录规则与告警按抓取任务附加的 `service="apigw"` 过滤（Helm 的 ServiceMonitor 须保留该标签）。指标不带租户标签（OBS-11），按租户定位经访问日志（`tenant_id` 与 `idempotency` 字段）。

**告警规则**（`deploy/observability/prometheus/rules/apigw.rules.yaml`，runbook 在 `docs/ops/runbooks/apigw/`）

| 告警 | 表达式摘要 | 持续 | 级别 | runbook |
|---|---|---|---|---|
| `IotApigwAvailabilityBudgetBurn` | 可用性 SLO 多窗口燃烧率 | — | critical / warning | `iot-apigw-availability-budget-burn.md` |
| `IotApigwLatencyBudgetBurn` | 延迟 SLO 多窗口燃烧率 | — | critical / warning | `iot-apigw-latency-budget-burn.md` |
| `IotApigwStateStoreUnavailable` | `sum by (op) (rate(iot_apigw_state_store_errors_total[1m])) > 0` | 1m | critical | `iot-apigw-state-store-unavailable.md` |
| `IotApigwTenantStateRebuildFailing` | `sum by (instance) (increase(iot_apigw_tenant_state_rebuilds_total{result=~"error\|lost"}[5m])) > 0`（持续失败） | 10m | critical | `iot-apigw-tenant-state-rebuild-failing.md` |
| `IotApigwTenantStateVersionJump` | `increase(iot_apigw_tenant_state_events_total{result="rejected_jump"}[10m]) > 0` | 0m | critical，`team: security` | `iot-apigw-tenant-state-version-jump.md` |
| `IotApigwUnknownTenant` | `increase(iot_apigw_auth_requests_total{result="tenant_unknown"}[5m]) > 0` | 0m | warning | `iot-apigw-unknown-tenant.md` |
| `IotApigwDomainConsumerStuck` | `max by (consumer) (iot_mq_consumer_pending_messages{consumer=~"apigw-dom-.*"}) + max by (consumer) (iot_mq_consumer_ack_pending_messages{consumer=~"apigw-dom-.*"}) > 0`，或 `increase(iot_mq_consumer_ensure_errors_total{consumer=~"apigw-dom-.*"}[5m]) > 0` | 2m | critical | `iot-apigw-domain-consumer-stuck.md` |
| `IotApigwDomainConsumerNak` | `sum by (consumer) (increase(iot_mq_messages_handled_total{consumer=~"apigw-dom-.*",result="nak"}[5m])) > 0` | 0m | warning | `iot-apigw-domain-consumer-stuck.md` |
| `IotApigwRevocationLagHigh` | `histogram_quantile(0.99, …iot_apigw_revocation_lag_seconds…) > 5` | 10m | warning | `iot-apigw-revocation-lag-high.md` |
| `IotApigwTenantStateLagHigh` | `histogram_quantile(0.99, …iot_apigw_tenant_state_lag_seconds…) > 5` | 10m | warning | `iot-apigw-tenant-state-lag-high.md` |
| `IotApigwConsumerDLQ` | `increase(iot_mq_dlq_messages_total{consumer=~"apigw-dom-.*"}[5m]) > 0` | 0m | critical | `iot-apigw-consumer-dlq.md` |
| `IotApigwRevocationEpochReset` | `increase(iot_apigw_revocation_epoch_resets_total[5m]) > 0` | 0m | warning，`team: security` | `iot-apigw-revocation-epoch-reset.md` |
| `IotApigwAccessKeyResolveUnavailable` | `increase(iot_apigw_access_key_resolves_total{result="unavailable"}[5m]) > 0` | 2m | warning | `iot-apigw-access-key-resolve-unavailable.md` |
| `IotApigwAccessKeyResolveThrottled` | `sum(rate(iot_apigw_access_key_resolves_total{result="throttled"}[5m])) > 0` | 5m | warning，`team: security` | `iot-apigw-access-key-resolve-throttled.md` |
| `IotApigwJWKSStale` | `time() − iot_authn_jwks_last_success_timestamp_seconds{service="apigw"} > 3600` | 5m | warning | `iot-apigw-jwks-stale.md` |
| `IotApigwSignatureFailureSpike` | `signature_invalid` + `nonce_replayed` > 5 / 秒且占 AK 请求 > 20% | 10m | warning，`team: security` | `iot-apigw-signature-failure-spike.md` |
| `IotApigwRateLimitFallback` | `sum(rate(iot_apigw_ratelimit_fallbacks_total[5m])) > 0` | 5m | warning | `iot-apigw-rate-limit-fallback.md` |
| `IotApigwOutboundTokenMissing` | `increase(iot_apigw_outbound_token_errors_total[5m]) > 0` | 0m | critical，`team: security` | `iot-apigw-outbound-token-missing.md` |
| `IotApigwDelegationAuditFailing` | `sum(increase(iot_apigw_delegation_audit_total{result="error"}[5m])) > 0`（不带 `instance`，不被同实例的 critical 抑制） | 0m | warning，`team: security` | `iot-apigw-delegation-audit-failing.md` |
| `IotApigwIdempotencyRecordFailed` | `increase(iot_apigw_idempotency_requests_total{result="record_failed"}[5m]) > 0` | 0m | warning | `iot-apigw-idempotency-record-failed.md` |
| `IotApigwIdempotencyQuotaExceeded` | `sum(increase(iot_apigw_idempotency_requests_total{result=~"over_quota\|bytes_over_quota"}[15m])) > 0`（某租户持续触发配额，按访问日志定位） | 15m | warning | `iot-apigw-idempotency-quota-exceeded.md` |
| `IotInfraValkeyMemoryHigh`（T6 加到 `infra.rules.yaml`） | `max by (instance)(redis_memory_used_bytes) / max by (instance)(redis_memory_max_bytes > 0) > 0.8`；> 0.95 为 critical | 5m | warning / critical | `docs/ops/runbooks/infra/iot-infra-valkey-memory-high.md` |

- `IotApigwDomainConsumerStuck`：两类事件量很小，正常情况下消息在毫秒级被 ack，连续 2 分钟出现未投递或未确认的消息就说明消费者卡住了；两个 gauge 由各副本重复上报同一个 durable 的数值，所以先按 consumer 取 max 再相加。`NumPending` 不含已投递、正在重投或退避中的消息，只看它在消费者反复重投时不会触发。`IotApigwDomainConsumerNak` 不依赖 redelivered，避免滚动升级时误报。
- `IotApigwTenantStateRebuildFailing` 只对持续失败告警：失败的重建按 1s 起、上限 30s 退避重试，持续失败时 5 分钟窗口内的失败增量一直大于 0，连续 10 分钟即触发。单次失败不告警：durable 新建或有缺口时缺口回调删除 `_gen`，同时进行的启动重建以 `lost` 结束一次，随后的 `unsynced` 重建成功（每次全新部署或 durable 重建都会出现）；Valkey 数据丢失另由纪元缺失（`IotApigwRevocationEpochReset`，`reason="missing"`）发现。表未同步期间已认证请求 503，由可用性燃烧率告警更早发现。
- `IotApigwRevocationEpochReset` 的 runbook 写明 `reason` 的含义（`missing`、`consumer_gap`、`dlq`；`manual` 只在 `reset-epoch` 子命令进程内计数，不会由该告警触发，以命令输出与运维工单为准），并提示 AK 客户端可能短暂出现一批 `SIGNATURE_EXPIRED`。
- `IotApigwStateStoreUnavailable` 的 runbook 增加一条排查项：只有 `op="write"` 在增长时，优先检查 Valkey 内存是否写满（第 12 节）；`docs/ops/runbooks/infra/iot-infra-valkey-down.md` 同步说明内存写满不会触发 `redis_up == 0`，指向 `IotInfraValkeyMemoryHigh`。

**SLO**（T6 交付 Sloth 规格 `deploy/observability/slo/apigw.yaml`，燃烧率告警按 iam 的方式手写，iam N-6）

| SLI | 口径 | 目标 | 窗口 |
|---|---|---|---|
| 可用性 | `iot_http_requests_total{service="apigw", server="api"}` 中非 5xx 的占比；command 同步等待设备的两条路由（`:fetchProperties`、`:invokeService`）的 504 不计为失败 | 99.9% | 30d |
| 延迟 | `iot_http_request_duration_seconds{service="apigw", server="api"}` ≤ 1s（`le="1"`）的占比（含登录的 argon2id），不含上述两条路由 | 99% | 30d |

`:fetchProperties` 与 `:invokeService` 最长等待设备 30 秒，耗时与 504 由设备决定。计入 SLI 时，少量应答慢或不应答的设备就会触发两条燃烧率告警，因此在 command 北向开放之前排除：

- 可用性：错误率的分子以 `unless` 去掉两条路由的 504，它们的其他 5xx 照常计入，分母不变。
- 延迟：耗时直方图的 `route` 固定为 `*`，查询时无法剔除，由 `httpx.WithDurationSkipRoutes` 以两条路由的模板启用，不记录它们的耗时；`iot_http_requests_total` 照常计数。

**健康检查**：`/healthz` 只反映进程存活；`/readyz` 只包含「路由表已构建、JWKS 首次拉取成功」。理由：新副本没有 JWKS 就无法验证任何用户令牌；durable 确保、纪元写入与租户全量重建都由后台组件退避重试，丢失与缺口由纪元与 `_synced` 在请求路径上 fail closed 处理，不需要阻塞就绪。启动期间 Valkey、NATS、iam 的失败只延迟对应组件，不让进程退出；运行期故障只告警、不影响就绪（第 12 节）。

## 15. 包结构

```text
services/apigw/
├── go.mod                         go 1.27.5，不写 toolchain；replace api、pkg
├── cmd/apigw/main.go              cli.Execute：serve / version / probe，以及 Commands: server.Commands()（revocation reset-epoch；Migrate 为 nil）
├── conf/conf.go, conf_test.go     Config、DefaultConfig、Validate、SecretPolicy、DevSecretFingerprints、LoadConfig
├── server/                        公开：装配（供 allinone 复用）
│   ├── server.go                  Serve、New、Register、Run、HTTPAddr、AdminAddr
│   ├── infra.go                   Valkey 客户端、内部令牌密钥集与两个受众的签发器、RemoteJWKS、iam_internal 连接（不连接 NATS：
│   │                              NATS 连接与 VerifyStreams DOMAIN、DLQ 由 T2 的后台组件在 Run 内退避建立，不阻塞启动与就绪）
│   ├── backends.go                后端登记表的值（类型见 service.BackendSpec）
│   ├── wire.go                    data → biz → service；BuildRoutes 后逐个 Dial 与 Register；stages 结构体由 register_<阶段>.go 钩子填充
│   ├── register_{revocation,aksk,limits,docs}.go   T2～T5 各自的装配钩子（T1 提供 fail closed 的桩）
│   ├── http.go                    北向处理链（第 4 节管线）
│   ├── components.go              消费者、广播、JWKS 预热、就绪闸门（路由表与 JWKS）
│   ├── cmd_revocation.go          Commands() 返回 revocation reset-epoch 子命令（T1 提供已在 main 注册的桩，执行时返回「未实现」错误；T2 替换）
│   └── *_integration_test.go      模块内装配集成测试
└── internal/
    ├── biz/                       route.go、auth.go（判定顺序与主体构造）、delegation.go（含审计记录构造）、revocation.go、
    │                              tenant_state.go、ratelimit.go、idempotency.go、errors.go；ports.go + <领域>_ports.go；generate.go；mock/
    ├── data/                      state_valkey.go（吊销、纪元、封禁哈希）、idempotency_valkey.go、lua/*.lua（go:embed）、
    │                              accesskey_cache.go、iam_internal.go、audit_publisher.go、usertoken.go、ratelimit.go、metrics.go
    └── service/                   deadline.go、gateway.go（ServeMux 选项、认证中间件）、routes.go
                                   （BackendSpec / ServiceSpec、BuildRoutes：描述符 → 路由表 + fuzz）、outbound.go（TokenSource、
                                   metadata 白名单、stats 探针 Probe / ProbeHandler）、idempotency.go（幂等中间件）、
                                   delegation_audit.go、openapi.go、docs.go、
                                   jwks.go、consumers.go、messages.go
```

- biz 的端口：`UserTokenVerifier`、`StateReader`（一次读取吊销与封禁字段）、`EpochStore`、`RevocationWriter`、`TenantStateStore`、`TenantStateSource`、`AccessKeyResolver`、`RateLimiter`、`IdempotencyStore`、`AuditPublisher`；biz 自带 `Principal` 构造所需的值类型（可 import `pkg/principal`、`pkg/clock`、`pkg/errorx`，不 import 被 depguard 禁止的包）。
- AK/SK 的签名校验需要 `*http.Request`，在 service 层调用 `authn.AKSKVerifier`；签名后钩子调用 biz 的 `CheckAppSource(grant, clientIP)`，主体由 biz 的 `AppPrincipal(grant)` 构造。

## 16. 测试策略

| 层 | 内容 | 门禁 |
|---|---|---|
| biz 单测 | 表驱动 + `clock.NewFake`：JWT 判定顺序（吊销优先于封禁、封禁优先于刷新）；纪元缺失、窗口内外、余量边界；nonce 恢复窗口（窗口内早于纪元 + 余量拒绝、晚于放行，满 2 × 时间窗后不再比较）；uv 边界；代租户（非 padm、应用、格式、同租户不改写；目标未知 → 重建后出现 / 重建后仍不存在 404 / 复用旧重建或超时 503；本人租户未知 → 对账后放行 / 503；目标停用：GET 放行、非 GET `TENANT_DISABLED`）；代租户审计（`audit = true` 与 `false` 两个分支、记录字段构造）；封禁版本合并（重复、乱序、旧 disabled 晚到）、跳变上限（等于上限与上限加 1、无基准时以 0 为基准、拒绝后触发重建）与重建编排（分页、游标失效重来、中途丢失得到 `lost` 不标记、并发重建共用 `_gen`、singleflight 与最小间隔、DLQ 与周期对账触发）；吊销事件过期跳过；限流维度与阈值选择（匿名方法到限流类别的映射，未标记方法默认归登录类）；幂等状态机全部分支（三类结果分类表驱动（Sent / InHeader / InTrailer / End 状态码 / HTTP 状态码组合）、预算耗尽 429、超出字节预算改记不可回放）；`Idempotency-Key` 格式（**fuzz** `FuzzIdempotencyKey`） | `services/apigw/internal/biz` ≥ 70% |
| `pkg/httpx` 单测 | 客户端 IP 还原（表驱动 + **fuzz** `FuzzClientIP`：任意 XFF 不 panic、结果只可能是对端或 XFF 中的地址、对端不可信时恒为对端） | 变更行 ≥ 80% |
| service 单测 | 路由表构建（**fuzz** `FuzzRouteTemplate`：模板规范化幂等；描述符校验的每个失败分支）；mux 每条路由可解析（D2）；对只有 GET 的路由发送 form POST 返回 405 `METHOD_NOT_ALLOWED`，不返回 500，不到达后端；可回放判定表驱动（`INPUT_ONLY` 的 SECRET 字段不计；`INPUT_ONLY` 子消息里的 SECRET 不计；嵌套 OUTPUT 子消息里的 SECRET 计入；repeated 和 map 值计入；有循环引用的消息能正常结束；复用 `api/proto/iot/testing/v1/sensitive.proto`，必要时扩展）；路由表一致性（不可回放集合与第 8.2 节的登记相符，已认证非 GET 路由都带 `audit = true`）；出站 metadata 白名单（bufconn 后端断言）；方法覆盖禁用、`Grpc-Timeout` 删除；TokenSource：按受众签发、匿名标记时返回服务令牌、既没有主体也没有匿名标记时返回 `INTERNAL` 并计数；幂等探针记录（未写出 / 有 `InTrailer` / 无 `InTrailer` / `InHeader` / `End` 状态码，经 bufconn 后端断言）；消费者 handler（`WAITAOF` 计数不足时不 ack、超过 `entry_ttl` 的事件跳过）；OpenAPI 合并（排除未登记服务、路径与定义冲突即失败、与路由表逐条对应、路径参数与占位符一一对应、按主体类型写入 `security`（匿名为 `[]`）、`ErrorBody` 与 `default` 响应）；错误映射与英文模板齐全 | 变更行 ≥ 80% |
| data 集成测试（testcontainers Valkey） | Lua 脚本：uv 取最大值、纪元 NX 与覆盖、封禁版本比较与跳变比较、`_gen` 的 begin / finish / lost、缺口时删除 `_synced` 与 `_gen`、幂等 acquire / complete / mark_unknown / release 与 owner 校验、租期到期；pipeline 读取；吊销键与纪元在同一 slot（`CLUSTER KEYSLOT` 或用 go-redis 的 slot 计算函数比较，键名常量集中在 data 层）；`WAITAOF` 计数满足与不足、`appendonly no` 时报错；幂等预算的 GCRA 扣费；ACL（apigw 用户只能访问自己的前缀、`WAITAOF` 可用） | `make test-integration` |
| 消息集成测试（NATS + Valkey） | 两个 durable 的重复投递幂等、drain 不丢；`DeliverNew` 首建不重放历史；两个 durable 分别注入 Permanent 与超过 MaxDeliver 的消息：纪元被覆盖、租户表完成重建；Valkey 停止期间转入 DLQ 的情况在 Valkey 恢复后完成处置；删除 durable 后重启纪元被覆盖；回调成功、durable 尚未创建时杀掉进程，重启后纪元仍被覆盖；回调失败不创建 durable、退避后成功、ctx 取消时退出；人为制造序号缺口后重启，`_synced` 被删除随后完成重建；`app.changed` 失效与重连清空（`mqtest.NewProxy`） | 同上 |
| 模块内装配集成测试 | `server/server_integration_test.go`：Valkey + NATS 容器 + bufconn 假 iam（实现 `InternalService` 与一个对外服务）+ httptest JWKS；走通就绪闸门（路由表与 JWKS）、JWT、AK/SK、匿名、代租户、限流 429、幂等回放、413、405（含 form POST 到只有 GET 的路由）、504（bufconn 后端阻塞超过缩短的 `gateway.request_timeout`：`reason = TIMEOUT`，`Accept-Language: en` 时 message 是英文模板而不是 "context deadline exceeded"，访问日志 `error_reason = TIMEOUT`）；白盒安全用例（见下方「安全用例」）；绕过认证中间件直接调用生成的 handler 时，bufconn 后端收不到 `x-iot-principal`，调用失败；假 iam 新增租户但不发布 `tenant.created`，代租户请求经回源成功；注入一条版本极大的伪造 `enabled`，之后真实的 `disabled` 仍然生效；代租户审计发布失败返回 503；幂等：后端超时 → `outcome_unknown`、请求未发出的 `UNAVAILABLE` → 释放、客户端断开后重试得到回放、租户预算耗尽 → 429 且未转发、全局预算耗尽、complete 按实际大小扣费；故障注入：Valkey 停止 → 已认证 503、匿名可用；Valkey 不响应（暂停容器或丢包，不是拒绝连接）时已认证请求在 1s 内返回 503 而不是 504；删除纪元 / 封禁哈希 → 强制刷新 / 503 → 重建；Valkey 停机超过 8 分钟后恢复，被吊销的令牌仍被拒，停机期间发生的租户停用在恢复后生效；NATS 停止时 apigw 启动后能就绪并处理已认证请求；Valkey 停止时 apigw 启动后能就绪，匿名路由可用、已认证请求 503；在已同步的表上重启 apigw，其他副本在重建期间不返回 503；两个副本同时启动都能就绪；同一客户端 IP 下 100 个会话在纪元重置后都能在突发额度内刷新成功，同一 IP 刷新桶用尽时 Login 不受影响（反之亦然） | `make test-integration` + `make cover-diff` |
| 服务级集成场景 | `test/integration/apigw`：进程内启动真实 iam + apigw，经 REST 走通登录 → 管理操作 → 强制下线后 5 秒期限内（eventually）`SESSION_REVOKED` → 分配角色后 `TOKEN_REFRESH_REQUIRED` 且刷新后可用 → 停用租户后 5 秒期限内 `TENANT_DISABLED`、停用目标租户后代租户写被拒、启用后恢复 → AK/SK 与禁用后失效 | 场景验收（不计入 cover-diff） |
| e2e（N-14） | `test/e2e/iam_test.go`（compose 全栈、REST 经 apigw）：登录（含首次改密）、RBAC 允许 / 拒绝、数据范围过滤、BOLA（他租户资源 404）、AK/SK 签名调用与轮换宽限与禁用后失效、应用级限流 429 + `Retry-After`、强制下线后旧令牌在 5 秒期限内（eventually）401、停用租户后在 5 秒期限内拒绝与启用恢复、停用目标租户后代租户写被拒、代租户（padm 成功、非 padm `TENANT_MISMATCH`；创建测试租户后立即代租户设置白名单 / 开通用户，不加重试）、padm 代租户 GET 用户后在平台租户与目标租户的审计中都能查到 `source = apigw` 的记录、伪造 `X-Forwarded-For` 不能绕过登录 IP 白名单（经代租户为测试租户设置白名单）；清理为「停用租户 + 测试专用编码前缀 `e2e-`」（iam Q5）。平台租户的验证码恒为 ALWAYS、bootstrap 初始口令首次登录即失效，平台超级管理员的访问令牌由测试以本地用户令牌签名密钥按 iam 登录时的声明签发（`IOT_E2E_IAM_JWT_KEY_FILE`），租户内用户一律经 apigw 登录。「不加重试」的代租户写之前，先经 apigw `/metrics`（`IOT_E2E_APIGW_ADMIN_URL`）确认 `rebuild_min_interval` 内没有全量重建，再创建租户并立即代租户写：回源重建受 `rebuild_min_interval` 限制时只能复用更早的重建，按第 5.4 节返回 503。确认之后到该请求之间（约 100ms）仍可能有重建开始（周期对账或共享全栈上的其他客户端），此时得到 503，概率约为每次运行 0.1s / 600s，测试有意不重试 | `make e2e` |
| 按后端的截止时间与 SLI 排除（随 command 接入） | 慢后端在 33 秒内返回不超时，其他后端仍在 5 秒返回 `TIMEOUT`；幂等租期大于该后端的截止时间；对 `:fetchProperties`、`:invokeService` 的请求只增加 `iot_http_requests_total`，不增加耗时直方图；只有这两条路由返回 504 时可用性告警不触发，返回 503 时照常触发 | 单测、`server/server_integration_test.go` 与告警规则测试 |
| 安全用例（白盒，T1） | `internal/service` 单测加上 `server/server_integration_test.go` 的 bufconn 后端断言：带 `Grpc-Metadata-X-Iot-Principal`、`Grpc-Metadata-X-Iot-Client-Ip`、`x-iot-*` 和 `Authorization` 的请求，后端收到的 metadata 只有白名单项，主体令牌由 apigw 签发；`X-HTTP-Method-Override: DELETE` 不改变路由到的 RPC（D3，`gateway.go`）；form POST 到只有 GET 的路由返回 405；客户端 `Grpc-Timeout: 1n` 或 `Grpc-Timeout: 1H` 时，后端看到的 deadline 等于 `gateway.request_timeout`（`deadline.go`）；`InternalService` 和 `testing.v1` 的路径返回 404 | 变更行 ≥ 80% + `make test-integration` |
| 安全用例（黑盒，T6） | 新建 `test/e2e/security/apigw_test.go`（`//go:build e2e`，compose 全栈经 apigw）：internal 方法对应的路径返回 404 `ROUTE_NOT_FOUND`；未登录请求带伪造的 `Grpc-Metadata-X-Iot-Principal` 仍返回 401；已登录用户带伪造的主体头或 `x-iot-*` 头，查询自身信息时身份不变；对只读或 POST 路由加 `X-HTTP-Method-Override: DELETE` 不会执行删除；form POST 到只有 GET 的路由返回 405；`Grpc-Timeout: 1n` 不会导致 504。ZAP 扫描留待 CI 规划（TEST-51，G-N-4） | `make e2e`，作为 P1 越权矩阵验收的一部分 |

## 17. 发布与回滚

- **迁移**：不涉及（没有数据库）。
- **发布顺序**：NATS 授权与 Valkey ACL（T6）→ iam 已登记 apigw 公钥（`configs/iam.yaml`，已完成）→ 部署 apigw（启动时构建路由表、预热 JWKS 后就绪；durable、纪元和重建在后台进行）→ Ingress 切流量。新增后端时：先在该服务的 `principal_token.keys` 登记 apigw 公钥（`principal_types: [user, app, service]`），再发布带新登记项的 apigw；新登记的服务若有响应含 `SENSITIVITY_SECRET` 字段的方法，人工确认后更新路由表一致性测试的不可回放集合（第 8.2 节第 7 条，当前全集为 iam 2 个、product 2 个、device 8 个、pki 1 个），发布说明写明这些方法的 `Idempotency-Key` 重试返回 409 `completed_not_replayable`。
- **前置检查**：滚动发布前确认 iam 的 JWKS 可访问；Valkey 或 NATS 故障期间可以发布，但需预期已认证请求返回 503，或吊销延迟。
- **令牌寿命配置**（发布清单）：iam 的 `user_token.ttl` 不得超过 apigw 的 `user_token.ttl`（apigw 拒绝 `exp − iat` 超过自身 `ttl` 的令牌）。降低 TTL：先改 iam，再改 apigw；提高 TTL：先改 apigw（同时提高 `user_token.ttl` 与 `revocation.entry_ttl`），再改 iam。T6 的 `conf_test` 比较 `configs/iam.yaml` 与 `configs/apigw.yaml` 中的两个值。部署漂移时 fail closed：令牌被拒，不会被放行。
- **灰度**：apigw 无状态，按副本滚动；路由表与 OpenAPI 在每个副本启动时独立生成，新旧版本并存期间路由集合可能不同（新路由在新副本上可用），客户端以 404 判断即可。
- **回滚**：回滚应用版本；Valkey 中的状态与 durable 兼容旧版本（键结构只新增不修改）。跨越纪元变更时执行 `apigw revocation reset-epoch`；跨越封禁哈希结构变更时删除整个 `iot:apigw:tenant:states`（旧格式的条目不可信），已认证请求返回 503，直到自动重建完成，执行前确认 iam 可用。
- **内部令牌密钥轮换**：按 iam §14：新 kid 先连同策略发布到全部后端，再切换 `principal_token.active`，旧公钥保留 60 秒以上。
- **Helm**（G-N-2）随 0088 交付[服务模板](../../deploy/helm/starling/README.md)。P1 的全栈验收使用 Compose，另以实际配置加载器验证 Helm 凭据与启动参数。全量依赖与生产演练随 P5 交付。
- **开关**：`features.api_docs`（默认关闭）；生产模式下检测到开发密钥或口令拒绝启动。

## 18. 实现任务拆分

本设计为改动记录 0037；实现拆为 1 个 pkg 前置任务 + 6 个 apigw 任务，改动记录编号 P-B = 0038、T1 = 0039、T2 = 0040、T3 = 0041、T5 = 0042、T4 = 0043、T6 = 0044（如有其他改动先占用编号则整体顺延，任务、依赖与文件归属不变）。ADR 下一个可用编号为 0033。全部任务已按上述编号完成；Helm 进度与 ZAP 等后续事项见附录 A。

```mermaid
flowchart LR
  PB["P-B 0038 pkg 补强"] --> T1["T1 0039 骨架、转码、认证、内部令牌、错误与日志"]
  T1 --> T2["T2 0040 吊销、uv、纪元、租户封禁与代租户"]
  T1 --> T3["T3 0041 AK/SK"]
  T1 --> T5["T5 0042 OpenAPI 聚合与 Swagger UI"]
  T3 --> T4["T4 0043 分层限流与幂等"]
  T2 --> T6["T6 0044 部署接入、可观测资产、e2e"]
  T4 --> T6
  T5 --> T6
```

| 任务 | 编号 | 依赖 | 内容 | 文件归属（独占） | 验收 |
|---|---|---|---|---|---|
| P-B pkg 补强 | 0038 | 0037 | **httpx**：`GatewayOptions` 增加 `runtime.WithDisableHTTPMethodOverride()` 与 `runtime.WithDisablePathLengthFallback()`（请求方法不可被改写：mux 只按请求方法匹配，form POST 到只有 GET 的路径返回 405 `METHOD_NOT_ALLOWED`）、拒绝全部出站 header / trailer metadata，路由错误改用 common 的 `ROUTE_NOT_FOUND` / `METHOD_NOT_ALLOWED`，`forwardedHeaders` 删除 `x-tenant-id` 与 `idempotency-key`，导出 `GatewayRoute(ctx)`；`ErrorWriter` 输出 `Retry-After`（`retry_after_ms` / `retry_after_seconds`）、使用错误自带的来源 domain、带来源 domain 的错误不再本地化；`METHOD_NOT_ALLOWED` / `REQUEST_BODY_TOO_LARGE` 经 `WriteStatus` 固定为 405 / 413：httpx 遍历 `CommonErrorReason` 枚举描述符的 `(iot.common.v1.http_status)` 选项构建只读的「reason → 固定状态」表（不写死 reason 字符串与状态码），reason 命中且 domain 为平台通用域时使用表中状态，否则用 `e.Code().HTTPStatus()`；把 `error_reason` 写入访问日志字段；`BodyLimit` 记录超限，`BodyTooLarge(ctx)` 供错误处理输出 413；`CORSConfig.ExposedHeaders`；`AccessLog` 支持内层追加字段（`AddLogAttrs(ctx, …)`），4xx 为 INFO（401 / 403 为 WARN）；`Metrics` 增加 `WithDurationBuckets([]float64)` 选项，`method` 标签归一到已知方法集合（集合外记为 `OTHER`）。**errorx**：`(*Error).WithDomain` / `Domain()`；`ReasonRouteNotFound`、`ReasonMethodNotAllowed`、`ReasonRequestBodyTooLarge`。**grpcx**：`FromError` 保留 `ErrorInfo.domain`；status 不带 ErrorInfo 时，`codes.DeadlineExceeded` 转为 `errorx.DeadlineExceeded(errorx.ReasonTimeout, "请求超时")`、`codes.Canceled` 转为 `errorx.Canceled(errorx.ReasonCanceled, "请求已取消")`，两者都 `WithCause(err)`，不使用 grpc 的原文消息、不带 domain，由调用方目录本地化，其余 code 的 reason 取类别名，消息使用平台默认消息（原文只保留在 cause 中，ERR-31）；`ToStatus` 透传已有 domain。**authn**：`AuthnErrorReason` 新增 `SESSION_REVOKED`、`TOKEN_REFRESH_REQUIRED`（proto + 哨兵 + 英文模板，`make proto`）；`UserTokenVerifier.Verify` 校验令牌寿命：缺 `iat` 或 `exp`、或 `exp − iat > cfg.TTL` 时返回 `ErrTokenInvalid`，其余不变（iam 的 `Issue` 把 iat 与 exp 都截断到整秒，不需要额外余量），`UserTokenConfig.TTL` 注释改为「签发方：令牌寿命；校验方：可接受的最长寿命（exp − iat）」；`(*RemoteJWKS).JWKS(ctx)` 与 `RemoteJWKSHandler`；`WithRemoteJWKSMetrics(reg)`（`iot_authn_jwks_fetches_total`、`iot_authn_jwks_last_success_timestamp_seconds`）；`AKSKVerifier` 选项 `WithPostSignatureCheck`。**authz**：`ErrStalePermission` 改用 `TOKEN_REFRESH_REQUIRED`。**mq**：ensure 移入 `Run`，先 `Stream.Consumer(ctx, durable)` 查询，durable 将新建（`jetstream.ErrConsumerNotFound`）或已存在但 `AckFloor.Stream + 1 < State.FirstSeq` 时调用 `ConsumerSpec.OnGap func(ctx context.Context) error`，成功后才创建或开始拉取，回调失败不创建、不拉取；确保阶段任一失败按 1s 起、上限 30s 退避重试并计 `iot_mq_consumer_ensure_errors_total{consumer}`，全部 stream 确保成功后才订阅通告并开始拉取；`ConsumerSpec.OnDeadLetter func(ctx context.Context, class string)`：Permanent、超过 MaxDeliver、MAX_DELIVERIES 通告补转三条路径在消息写入 DLQ 成功（含命中去重窗口的重复写入，先于 `Term`，至少调用一次、须幂等）时调用，回调不得阻塞消费。**app**：`(*App).AccessLogger()`（同输出与固定字段、不采样）。**iamclient**：修正包注释示例。**规范**：删除 `docs/standards/README.md` 第 5 节中「apigw 完整访问日志（LOG-71、日志规范第 8 节）」和「网关路由错误的 reason 登记（错误码规范第 3 节）」两行已关闭的差距；把 `docs/standards/logging.md` LOG-71 末句「上表中 4xx 的级别划分、内层追加字段与不采样日志器由 `pkg/httpx`、`pkg/app` 在 apigw 的 pkg 前置任务（P-B）中实现。」改成直接描述现状的句子（例如「不采样日志器由 `(*app.App).AccessLogger()` 提供」） | `pkg/httpx/**`、`pkg/errorx/**`、`pkg/grpcx/status*.go`、`pkg/authn/{errors,jwks,aksk,user}*.go`、`pkg/authz/authorizer*.go`、`pkg/mq/{consumer,metrics}*.go`、`pkg/app/app*.go`、`pkg/iamclient/client.go`（注释）、`api/proto/iot/authn/v1/errors.proto` 与生成代码、`docs/api/error-codes.md`、`docs/standards/README.md`（第 5 节）、`docs/standards/logging.md`（LOG-71）；iam 中断言 `ErrStalePermission` reason 的测试（如有） | pkg ≥ 80%；`make ci`；obsdemo 与 iam 的既有测试通过；pkg/httpx 单测：对只注册了 GET 的路由发送 `POST` + `Content-Type: application/x-www-form-urlencoded` 返回 405，且 GET handler 未被调用；一致性单测遍历 `CommonErrorReason` 的 `EnumValueOptions`，断言「reason → 固定状态」表与 `http_status` 标注完全一致、`ErrorWriter` 对这两个 reason 输出 405 / 413；pkg/grpcx 单测覆盖本地超时与取消两种 status（无 ErrorInfo），断言 reason 为 `TIMEOUT` / `CANCELED`、code 不变，另覆盖带 ErrorInfo 的 `DeadlineExceeded` 仍保留后端的 reason 与 domain；pkg/authn 单测：寿命等于 TTL 接受、TTL + 1s 拒绝、缺 `iat` 拒绝；pkg/mq 单测：回调失败不创建 durable、退避后成功、ctx 取消时退出、三条 DLQ 路径写入成功（含命中去重窗口的重复写入）时均至少调用一次 `OnDeadLetter`；`rg -n 'P-B' docs/standards` 无结果 |
| T1 骨架与转码 | 0039 | P-B | 模块与 `go.work`；`cmd`（main 注册 `server.Commands()`）、`conf`（完整）、`server`（`server`、`infra`、`backends`、`wire`、`http`、`components`，以及 T2～T5 的 `register_*.go` 桩：吊销与封禁桩 fail closed（503）、AK/SK 桩返回 `UNAUTHENTICATED`、限流与幂等桩为空操作、文档桩不注册；代租户钩子桩（归 `register_revocation.go`）：带 `X-Tenant-Id` 的已认证请求一律 403 `TENANT_MISMATCH`（fail closed），匿名路由照旧忽略该头；代租户审计中间件的挂载点由该钩子填充；`cmd_revocation.go` 桩：`Commands()` 已在 main 注册，执行返回「未实现」）；路由表构建与启动校验（`service.BackendSpec`、`BuildRoutes`）、路由值 `replayable` 的计算（响应消息递归检查非 `INPUT_ONLY` 的 `SENSITIVITY_SECRET`）、匿名限流类别与 `audit` 及其单测、mux 全路由解析测试与 form POST 405 测试；客户端 IP 还原（+ fuzz）、转发类头剥离、截止时间、请求体 413、CORS、安全头；JWT 认证（`RemoteJWKS` 预热、北向 JWKS）、匿名路由（匿名标记）、出站 TokenSource（两个受众，没有认证结果时 fail closed）、出站 stats 探针（把 `OutPayload` / `InTrailer` 记录到 ctx 中的探针，供 T4 使用）与 metadata 白名单；HTTP 耗时 histogram 使用北向专用桶；错误目录与英文模板；访问日志字段；就绪闸门（路由表与 JWKS）；biz 路由与认证判定骨架；`internal/data/metrics.go`：定义并注册第 14 节全部 `iot_apigw_*` 指标（类型、标签、桶），提供按领域的记录方法，在构造时为第 14 节列出的增长类告警标签组合预置 0 | `services/apigw/{go.mod,cmd,conf}/**`、`server/{server,infra,backends,wire,http,components}.go`、`server/register_*.go`（桩）、`server/cmd_revocation.go`（桩）、`server/server_integration_test.go`、`internal/biz/{route,auth,errors,ports}*.go`、`internal/biz/mock/mock_ports.go`、`internal/data/{usertoken,metrics}*.go`、`internal/service/{clientip,deadline,gateway,routes,outbound,jwks,messages}*.go`、`go.work` | biz ≥ 70%；装配集成测试（以测试替身替换 fail closed 的状态桩）走通 JWT 与匿名到 bufconn 后端，覆盖第 16 节安全用例的白盒部分、form POST 到只有 GET 的 iam 路由（如 `/api/v1/users:batchGet`）返回 405 而不是 500、bufconn 后端阻塞超过缩短的 `gateway.request_timeout` 时响应 504 且 `reason = TIMEOUT`（`Accept-Language: en` 为英文模板，访问日志 `error_reason = TIMEOUT`）、绕过认证中间件时后端收不到 `x-iot-principal`；metrics 单测：第 14 节全部指标已注册，预置的标签组合在 Gather 结果中值为 0；`make ci` |
| T2 吊销、封禁与代租户 | 0040 | T1 | 状态 pipeline 读取与判定（`{rev}` hash tag 键名）；纪元（`OnGap` 覆盖、SET NX、窗口判定、DLQ 时覆盖）；`apigw-dom-token` 消费者（过期跳过、`WAITAOF`、`OnDeadLetter`）；封禁哈希、`apigw-dom-tenant` 消费者（含 `tenant.created`、跳变上限、`WAITAOF`、`OnDeadLetter`）、`_gen` 全量重建（启动、未同步、未知租户、版本跳变、DLQ、周期对账）；未知租户的有界等待；代租户改写（目标停用时非 GET 拒绝）与代租户审计（ADR-0032：记录构造、同步发布、发布失败 503）；`apigw revocation reset-epoch`（覆盖后 `WAITAOF`）；ADR-0031、ADR-0032 的确认用例 | `internal/biz/{revocation,tenant_state,delegation}*.go` 与 `{revocation,tenant}_ports.go`、`internal/biz/mock/mock_{revocation,tenant}.go`、`internal/data/{state_valkey,iam_internal,audit_publisher}*.go`、`internal/data/lua/{revocation,tenant}*.lua`、`internal/service/{consumers,delegation_audit}*.go`、`server/register_revocation*.go`、`server/cmd_revocation.go` | 消息与故障注入集成测试（第 16 节）；集成测试断言 `revocation_events`、`revocation_lag`、`revocation_epoch_resets`、`tenant_state_events`、`tenant_state_lag`、`tenant_state_rebuilds`、`state_store_errors`、`delegation_audit` 的计数；吊销与租户状态生效延迟指标 |
| T3 AK/SK | 0041 | T1 | AK 缓存（LRU、租户索引、失效代数、`expire_time`）；回源前的租户段预过滤与回源限额（`akres` 层 + 每副本全局令牌桶，直接使用 `pkg/ratelimit`）；`ResolveAccessKey` 回源（与请求解耦的 ctx、1s 总预算）与 singleflight（`DoChan`）；`SecretLookup` 适配与请求内容器；签名后 IP 白名单钩子；nonce（`iot:nonce:apigw:`）与 nonce 恢复窗口判定；应用主体；`app.changed` 广播；AK 路径的封禁与纪元检查（调用 T2 的读取端口；T2 未合并时用 T1 的桩） | `internal/biz/aksk*.go`、`aksk_ports.go`、`mock/mock_aksk.go`、`internal/data/accesskey_cache*.go`、`internal/service/aksk*.go`、`server/register_aksk*.go` | 缓存失效与重连清空集成测试；KMS 故障 503；随机 AK 洪泛不超过回源限额、合法的缓存命中请求不受影响；iam 卡住时回源在约 1s 内返回 503；第一个等待者取消后其他等待者仍能拿到结果；断言 `access_key_cache_*`、`access_key_resolves` 的计数 |
| T4 分层限流与幂等 | 0043 | T1、T3（应用层取 `rate_limit`） | 限流各层（IP、登录类与刷新类匿名桶、租户、用户、应用；Valkey + Fallback + Instrument）与 `Retry-After`；幂等中间件、Lua（acquire / complete / mark_unknown / release）与状态机、按 T1 探针的三类结果分类、`WithoutCancel` 转发、两级字节预算、`record_failed`；按路由值 `replayable` 决定是否缓存响应（`replayable` 由 T1 的 routes.go 计算） | `internal/biz/{ratelimit,idempotency}*.go` 与 ports、`mock/mock_{ratelimit,idempotency}.go`、`internal/data/{ratelimit,idempotency_valkey}*.go`、`internal/data/lua/idempotency.lua`、`internal/service/{ratelimit,idempotency}*.go`、`internal/service/outbound.go`（仅探针增加 `*stats.End` 状态码与 `*stats.InHeader`）、`server/register_limits*.go` | 幂等全部分支集成测试（含租户预算耗尽 → 429 且未转发、全局预算耗尽、complete 按实际大小扣费、后端超时 → `outcome_unknown`、请求未发出的 `UNAVAILABLE` → 释放、客户端断开后回放）；429 带 `Retry-After`；纪元重置后同一 IP 下 100 个会话都能刷新、刷新桶用尽时 Login 不受影响；断言 `idempotency_requests`、`ratelimit_fallbacks` 的计数 |
| T5 OpenAPI 与 Swagger UI | 0042 | T1 | iam 11 个对外 proto 的文件级 `openapiv2_swagger`；`app_service.proto` 中 `ip_allowlist` 注释改为「签名校验通过后判定」；`api/openapi.go`；合并与处理器；swgui 依赖（DEP-10 登记） | `api/proto/iot/iam/v1/*_service.proto`（只改文件选项与上述注释）及生成代码、`api/openapi.go`、`internal/service/{openapi,docs}*.go`、`server/register_docs*.go` | 合并结果只含已登记路由；`make check-generated` |
| T6 部署接入、可观测资产与 e2e | 0044 | T2、T4、T5 | compose `apigw` 服务与 secrets、`.env.example`（`IOT_APIGW_HTTP_PORT` 18082、`IOT_APIGW_ADMIN_PORT` 19092、`IOT_VALKEY_APIGW_PASSWORD`）、Makefile（`COMPOSE_SECRET_VARS`、`DEMO_IMAGES`、e2e 变量 `IOT_E2E_APIGW_URL` 等与就绪检查）、Valkey ACL（含 `WAITAOF` 可用的确认）、NATS 授权收紧（保留 `audit.apigw.>`，删除 `$JS.API.STREAM.INFO.AUDIT` 与 `dom.iam.permission.changed` 订阅）、`configs/apigw.yaml`（本地 `idempotency.global_budget` 32 MiB）、`conf_test` 比较 iam 与 apigw 的 `user_token.ttl`、iotctl health、smoke；Prometheus 抓取、看板、告警 + promtool 单测、SLO、runbook（含内部令牌密钥轮换与状态表恢复手册：reset-epoch、删除单个用户的 uv 键、删除整个封禁哈希）；`IotInfraValkeyMemoryHigh` 与对应 runbook，修正 `iot-infra-valkey-down.md`；`test/integration/apigw`；`test/e2e/iam_test.go`（N-14）；`test/e2e/security/apigw_test.go`（经 apigw 的越权与伪造头用例）；observability.md 指标登记（含 `iot_apigw_tenant_state_lag_seconds`，标签 `auth`）；local-environment.md；`platform-admin-review.md` runbook 改用 `AuditService` REST（0035 §2.4）；收紧 iam `internal.callers.apigw` 默认值（G-N-7） | `deploy/**` 中 apigw 段、`deploy/observability/prometheus/rules/infra.rules.yaml`（`IotInfraValkeyMemoryHigh`）、`configs/apigw.yaml`、Makefile 的 apigw 段、`apps/iotctl` 配置、`deploy/observability/**/apigw*`、`docs/ops/runbooks/apigw/**`、`docs/ops/runbooks/infra/{iot-infra-valkey-memory-high,iot-infra-valkey-down}.md`、`test/integration/apigw/**`、`test/e2e/iam_test.go`、`test/e2e/security/apigw_test.go`、`test/go.mod`、`services/iam/conf/conf.go`（只改 `DefaultConfig` 中 `Internal.Callers["apigw"]` 一行，改为 `{PermResolveAccessKey, PermListTenantStates}`）、`services/iam/conf/conf_test.go`（只改第 59-60 行对 apigw 默认值的断言）、`docs/design/iam.md`（只改 §9.2 的 `ResolveRolePermissions` 行，把「全部登记的服务（P1：apigw、product、device、pki）」改为「全部登记的业务服务（P1：product、device、pki）」；以及 §11 的 `internal.callers` 默认值行，把 apigw 一项改为 `[iam:accessKey:resolve, iam:tenantState:read]`）、相关 docs | `make up`（全新与重复）、`make smoke`、`make e2e`（含 `test/e2e/security`）通过；promtool `test rules` 通过，覆盖新增与改名的告警；告警规则与看板引用的每个 `iot_apigw_*` 指标都在第 14 节中存在，并由 promtool 单测覆盖；iam 既有单测与集成测试通过 |

并行约束：

- `cmd/apigw/main.go`、`conf`、`server/{server,infra,wire,http,components}.go`、`internal/data/metrics.go` 只在 T1 修改；T2～T5 只替换自己的 `register_*.go` 与 `cmd_revocation.go`（T2），并新增自己的文件（与 iam 第 19 节相同的钩子模式）。T2～T4 只调用 T1 提供的指标记录方法；确需新增指标时，先回到第 14 节和 T1 的文件，由一个单独的小改动补充，不在领域任务中修改。
- biz 端口按领域分文件，mockgen 按文件生成，互不重写；`internal/data/lua/` 按领域分文件。
- T2 与 T3 都要读封禁哈希：读取端口与 Lua 归 T2，T3 只调用端口；若 T3 先合并，使用 T1 的 fail closed 桩，合并 T2 后自动生效。
- 每个任务一份改动记录、一个本地提交，提交前 `make ci`；有 data 改动时先 `make test-integration` 再 `cover-diff`。

## 19. 开放问题

| 编号 | 问题 | 建议 | 状态 | 负责人 |
|---|---|---|---|---|
| Q1 | 吊销、封禁条目与纪元覆盖的部分丢失已由 ack 前 `WAITAOF`（ADR-0031 约定 7）解决；遗留的只有运维把 `state_store.durable_replicas` 配得低于实际拓扑（或一个分片有多个副本时切换到未确认的副本）这一配置风险 | 生产配置校验要求 `durable_replicas` ≥ 1；副本数不足时 `WAITAOF` 计数不足、消费停滞，由 `IotApigwDomainConsumerStuck` 发现；P5 拓扑评审确定 `durable_replicas` 等于每个分片的副本数。`reset-epoch` 只在自动处置失败时使用。请求路径写入的 nonce 与幂等记录不等待落盘，其部分丢失登记为 R-6、R-5 | 待 P5 | apigw 负责人 |
| Q2 | 服务间调用（API-83）的 `request_id` 去重由谁实现 | apigw 只覆盖北向；各服务在自己的设计中决定（iam 目前不去重，唯一约束与行锁兜底） | 待各服务设计 | 各服务设计者 |
| Q3 | 生产是否开放 `/docs`（OpenAPI 与 Swagger UI） | 默认关闭；对外开放时只开放 JSON，Swagger UI 仅内网 | 待所有者决定 | 仓库所有者 |
| Q4 | 是否接受 ADR-0023（自研 GCRA），apigw 与 iam 都依赖它 | 接受 | 已决定（ADR-0023 已接受） | 仓库所有者 |
| Q5 | ADR-0031、ADR-0032 是否接受 | — | 已决定（2026-12-24）：接受 | 仓库所有者 |
| Q6 | 将来需要超过 30 秒的同步北向接口时的超时配置 | 不支持（API-70 要求改为任务资源）；若确有需要，按路由在登记表中声明 | 已定（P1 不做） | — |
| Q7 | 共用的 Valkey 被任一服务写满（noeviction）都会让吊销写入失败、在恢复前 fail open（第 12 节） | 本设计只限定 apigw 自身的增长（幂等预算）并新增 infra 内存告警；P5 拓扑评审决定：给安全状态（吊销、纪元、封禁）单独部署实例，或者要求每个写入方都给出内存上限并依靠 infra 内存告警；选定后写 ADR | 待 P5 | 仓库所有者 |

## 20. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-12-05 | — | 待评审 | 初稿（改动记录 0037） |
| 2026-12-05 | 安全、契约、可实施性、可靠性、规范五个视角评审 | 需修改后再评审 | 共 51 条发现（1 个 blocker、约 30 个 major，其余 minor），全部经核实确认；合并重复项后逐条处理，处理结果与未采纳的理由见改动记录 0037 第 2.2 节。主要修改：禁用 path length fallback（请求方法不可改写）；出站 TokenSource 没有认证结果时 fail closed；吊销键以 hash tag `{rev}` 与纪元同 slot，消费者 ack 前 `WAITAOF`，纪元兼作 nonce 表恢复纪元；转入 DLQ 后自动覆盖纪元或重建、吊销事件过期跳过；就绪只含路由表与 JWKS，durable 确保与重建改为后台执行（`OnGap`、`_gen`）；未知租户回源与租户事件跳变上限；代租户停用目标只放行 GET；代租户读操作由 apigw 审计（新增 ADR-0032）；幂等增加「结果未知」状态、客户端断开不取消后端、两级字节预算；AK 回源前的租户段预过滤与回源限额；刷新单独限流；Valkey 单次调用上限；令牌寿命校验；`http_status` 标注由 errcodes 与 ErrorWriter 共用；ADR-0031 扩大取代范围到 ADR-0026 约定 6；任务归属、指标与告警补齐 |

## 附录 A 遗留事项（本设计新增，G-N-xx）

| 编号 | 事项 | 落地 |
|---|---|---|
| G-N-1 | product / device / pki 交付 proto 后在后端登记表追加，并在各自 `principal_token.keys` 登记 apigw 公钥（`user`、`app`、`service`） | 已完成。后端登记表已追加 product（0054）、device（0069）与 pki（0078），`principal_token.keys` 由各服务配置登记。connector、processor、data、command 随各自的实现任务按第 8.2 节登记 |
| G-N-2 | apigw 的 Helm 工作负载 | 0088 已补齐[服务模板](../../deploy/helm/starling/README.md)和渲染校验。全量依赖与生产演练随 P5 交付。 |
| G-N-3 | `state_store.durable_replicas` 与生产 Valkey 拓扑一致（Q1） | P5 |
| G-N-4 | ZAP 对聚合 OpenAPI 的基线与 API 扫描（TEST-51） | CI 规划 |
| G-N-5 | OpenAPI 3 转换（API-150 已知限制） | 发布流程 |
| G-N-6 | `iot_http_request_duration_seconds` 的 (method, route) 组合数超过约 75 时（13 × 75 ≈ 1000），即 product、device、pki 任一服务接入前，必须先选定方案：(a) 在评审中登记 OBS-12 例外（网关承载全部北向路由），看板与 recording rule 只按 `server`、`route` 聚合；(b) histogram 去掉 `route` 标签只保留 `method`，按 RPC 的延迟由各后端的 `grpc_server_handling_seconds` 提供，apigw 自身开销用 `iot_apigw_auth_duration_seconds` 观测。次要项：组合数超过约 250 时评估把 `iot_http_requests_total` 的 `code` 聚合为状态码类别 | 后端接入前；**已选定方案 (b)**（product 设计 D19，0046）：实现为保留 `route` 标签、取值固定为 `*`，使标签维度与其他入口一致（allinone 共用 Registry）；`pkg/httpx` 选项在 product P-C2（0048）；**已实施**（product T6，0054）：apigw 使用 `httpx.WithDurationRouteWildcard()`，看板「P99 耗时」改按 `method`，runbook 的拆分查询同步，SLO 记录规则不按 `route` 聚合、不受影响 |
| G-N-7 | iam 配置 `internal.callers.apigw` 去掉 apigw 不使用的 `iam:rolePermission:resolve`、`iam:department:expand`（最小权限） | **已完成（0044）**：iam conf 默认值、conf_test 与 iam.md §9.2 / §11 |
| G-N-8 | 控制台与 SDK 按第 8.4 节区分「刷新」与「重新登录」，并对连续的 `TOKEN_REFRESH_REQUIRED` 退避；刷新端点返回 429 时按 `Retry-After` 重试刷新，不转去重新登录；幂等请求得到 409 `outcome_unknown` 时先查询资源 | 控制台 / SDK |
| G-N-9 | 共用 Valkey 的隔离或各服务内存上限（Q7） | P5 |

## 附录 B P2 配套任务

P2 各服务接入时 apigw 需要的代码、配置与文档修改。每项随「触发方」所列任务合入；没有列出的行为不需要修改。

### B.1 任务清单

| 编号 | 内容 | 依赖 | 验收 | 触发方 |
|---|---|---|---|---|
| GW-P2-1 | 按后端的请求截止时间（B.3），连同退出时限（第 12 节「退出」） | 无 | B.3 的用例 | command C8，在登记 command 后端之前完成 |
| GW-P2-2 | 同步等待路由的 SLI 口径与 `httpx.WithDurationSkipRoutes`（B.4） | GW-P2-7 的路由模板 | B.4 的用例 | command C8 |
| GW-P2-3 | 缺口判定：`mq.ConsumerSpec.CoveredUntil` 与两个 durable 的取值（第 9 节「缺口判定」、B.5） | T2-1 已合入（同样修改 `pkg/mq`） | B.5 的用例 | connector C6 使用同一机制，在它之前完成 |
| GW-P2-4 | 登记 connector 后端，2 条路由（B.2） | connector C9 的服务实现 | B.2 的验收 | connector C9 |
| GW-P2-5 | 登记 processor 后端，3 条路由（B.2） | processor PR-6 的服务实现 | B.2 的验收 | processor PR-6 |
| GW-P2-6 | 登记 data 后端，18 条路由（B.2） | data DA-6～DA-8 | B.2 的验收 | data DA-9 |
| GW-P2-7 | 登记 command 后端，13 条路由（B.2） | GW-P2-1 | B.2 的验收 | command C8 |
| GW-P2-8 | product 后端追加 `ScriptService`，7 条路由（B.2） | product PS-4 的服务实现 | B.2 的验收 | product PS-4 |
| GW-P2-9 | device 后端的路由数由 29 改为 30（`POST /api/v1/{name=devices/*}:debug`）。`DeviceService` 已登记，不需要修改登记表，但新增方法的生成代码合入后路由立即出现 | 无 | 路由数与 OpenAPI 的断言更新并通过，与生成代码同一次提交；实现之前该路由返回 `UNIMPLEMENTED` | device DR-3 |
| GW-P2-10 | 客户端 IP 还原移入 `pkg/httpx`；保留 `/api/v1/realtime/` 前缀（B.6） | T2-1 | B.6 的用例 | push PU-1 |
| GW-P2-11 | 核对同步等待期间的在途请求内存（B.7） | GW-P2-1、command 可用 | B.7 的核对结果写入改动记录 | command C8 的压测 |

`services/apigw/server/backends.go`、`configs/apigw.yaml` 与三处路由数断言会被多个任务修改，后合入的一方先整合主线，再更新计数。

### B.2 后端登记

登记项（服务、受众、地址）见第 8.2 节。代码片段见 [connector 设计](connector.md)附录 C.5、[processor 设计](processor.md)附录 D.3、[command 设计](command.md)附录 C.4、[data 设计](data.md)附录 C.3。每个后端修改以下位置：

| 位置 | 修改 |
|---|---|
| `services/apigw/server/backends.go` | 登记项，受众为 `iot-internal` |
| `services/apigw/conf/conf.go` | `DefaultConfig` 的 `Backends` 增加该后端的地址 |
| `configs/apigw.yaml` | `backends.<名>.target` |
| `services/apigw/server/backends_test.go` | 每个后端的路由数与合计；`validTestBackends`、受众映射与缺失后端的用例 |
| `services/apigw/server/register_docs_test.go`、`register_docs_integration_test.go` | OpenAPI 的服务清单与每个后端的操作数 |
| `services/apigw/conf/conf_test.go`、`services/apigw/server/server_integration_test.go` | 后端键集合。两处以 `command` 作为未登记后端的用例，改用不会登记的名称 `unregistered` |
| `deploy/compose/docker-compose.yaml` | `apigw.depends_on` 增加该服务（`service_healthy`）；connector 只依赖 `connector-1` |
| `deploy/helm/starling/templates/network.yaml` | `$calls` 的 `apigw` 一项追加该服务 |
| 该后端自己的配置 | `principal_token.keys.apigwdev1`，主体类型 `user`、`app`、`service`（G-N-1），由该服务的骨架任务完成 |

- **不可回放集合**：四个新后端与 `ScriptService` 的响应都没有 `SENSITIVITY_SECRET` 字段，第 8.2 节第 7 步的集合不变。device 的在线调试注入只返回 `mid`。集合发生变化即测试失败，由设计评审处理。
- **指标序列**：路由表在 P2 全部接入后为 172 条（现有 128、四个新后端 36、`ScriptService` 7、在线调试注入 1），加上 JWKS、`/docs`、`unmatched` 为 175 个组合，乘约 4 个状态码为 700 条，低于 OBS-12 的 1000 条，也低于附录 A G-N-6 中 250 个组合的复核线。耗时直方图的 `route` 固定为 `*`，不随路由增加。两处都不需要新的方案；后续阶段使组合数超过 250 时需要按 G-N-6 复核。
- **验收**：`TestBackendRoutes`、`TestRouteTableConsistency`、`TestRegisterDocs` 通过；经 apigw 以租户管理员访问该后端的一个 GET 与一个写方法成功；缺少权限返回 403；该后端停止时其路由返回 503，其他后端不受影响。

### B.3 按后端的截止时间

**配置**：`Backends` 的值类型改为以下结构，其余 gRPC 客户端字段位置不变，现有配置文件不需要修改。

```go
// BackendConfig 是一个后端的 gRPC 客户端配置与北向请求截止时间。
type BackendConfig struct {
    grpcx.ClientConfig `koanf:",squash"`
    // RequestTimeout 为该后端北向请求的截止时间，1s～35s；省略时取该后端的内置默认值（command 33s），
    // 没有内置默认值时取 gateway.request_timeout。
    RequestTimeout time.Duration `koanf:"request_timeout"`
}
```

- YAML 中出现 `backends.command` 时，整个条目替换默认值，只写 `target` 会丢掉默认的截止时间。因此默认值不写在 `DefaultConfig` 中，由 `Config.Backend(name)` 在读取时补齐，与现有的 `timeout`、`keepalive_time` 相同。内置默认值是包内常量表，只有 `command: 33s` 一项。
- `Config.MaxRequestTimeout()` 返回全部后端补齐后的最大值。校验：每个后端在 1s～35s 内；`http.write_timeout`（60s）大于该最大值；该最大值 < `http.shutdown_timeout` < `app.shutdown.timeout`（第 10 节）。

**处理顺序**

```mermaid
flowchart LR
  A["service.Deadline<br/>删除 Grpc-Timeout<br/>截止时间 = 全部后端的最大值"] --> B["grpc-gateway 匹配路由<br/>httpx 回填 route"]
  B --> C["service.BackendDeadline<br/>按路由表查后端<br/>收紧为该后端的截止时间"]
  C --> D["认证 · 限流 · 幂等 · 转码"]
```

- `BackendDeadline` 是 `runtime.WithMiddlewares` 中的第一个中间件，位于认证之前，因此认证、限流与幂等的耗时都计入同一个截止时间。它只能缩短截止时间，查不到路由时按 `ErrRouteMissing` 处理，与认证中间件相同。
- 匹配路由之前没有阻塞操作，读取请求体的时间由 `http.read_timeout` 限制，最大值不会延长其他后端的请求。
- 幂等占位的租期取请求剩余时间加 5 秒，随截止时间自动变化，不需要修改；同步等待的两条路由最长约 38 秒。
- **退出**：时限见第 12 节。`DefaultConfig` 把 `http.shutdown_timeout` 设为 36s、`app.shutdown.timeout` 设为 40s，`configs/apigw.yaml` 不覆盖。`deploy/compose/docker-compose.yaml` 的 apigw 增加 `stop_grace_period: 50s`，不设置时 Docker 在 10 秒后强制结束。Helm 的 `terminationGracePeriodSeconds` 已是 60 秒。

**用例**

| 用例 | 预期 |
|---|---|
| 替身后端 `command` 阻塞 6 秒后返回 | 200；同样的阻塞在其他后端得到 504 `TIMEOUT`，耗时约 5 秒 |
| 请求带 `Grpc-Timeout: 1n` 或 `1H` | 后端看到的截止时间仍为该后端的取值 |
| YAML 只写 `backends.command.target` | `Backend("command").RequestTimeout` 为 33 秒 |
| `request_timeout` 为 0.5s 或 36s；`http.write_timeout` 不大于最大值；`http.shutdown_timeout` 为 `pkg/httpx` 默认的 15s；`http.shutdown_timeout` 等于 `app.shutdown.timeout` | 配置校验失败，错误指明字段 |
| 带 `Idempotency-Key` 的请求在后端阻塞期间重复提交 | 占位租期大于该后端的截止时间，第二个请求得到 409 |
| 以默认配置运行，替身后端 `command` 在停止信号发出 20 秒后才返回（大于 `pkg/httpx` 默认的 15 秒） | 在途请求得到 200 与后端的结果，之后进程正常退出，日志没有「HTTP 优雅停止超时」 |

### B.4 同步等待路由的 SLI 口径

表达式、选项签名与 runbook 修改见 [command 设计](command.md)附录 C.4。取值与边界如下：

- 只有两条路由：`POST /api/v1/{device=devices/*}:fetchProperties`、`POST /api/v1/{device=devices/*}:invokeService`。`services/apigw/server` 的 `syncWaitRoutes()` 返回这两个模板，作为 `WithDurationSkipRoutes` 的参数。增加新的同步等待路由时，同时修改它、7 条记录规则与 SLO 规格中的正则。
- 可用性只排除这两条路由的 504，不排除其他 5xx。设备不应答时，command 在请求的超时到达时返回 `TIMEOUT`，即 504，早于 apigw 的 33 秒。command 自身停滞时同样得到 504，也不计入 apigw 的错误预算，由 command 自己的可用性 SLO 与同步等待名额指标发现。
- 延迟直方图不记录这两条路由，`iot_http_requests_total` 照常计数。

**用例**

| 层级 | 用例 | 预期 |
|---|---|---|
| Go 单测（`services/apigw/server`） | 路由集合一致：从 `apigw.rules.yaml` 与 `slo/apigw.yaml` 取出每个 `code="504"` 选择器中的 `route` 正则，按 Prometheus 的规则整串匹配完整路由表的每个模板 | 分别取到 7 处与 1 处，每个正则命中的模板集合都恰好等于 `syncWaitRoutes()` |
| `promtool` 规则测试 | 只有这两条路由持续返回 504 | 可用性告警不触发 |
| 同上 | 这两条路由持续返回 503；其他路由持续返回 504 | 触发 |
| `pkg/httpx` 单测 | `WithDurationSkipRoutes` 列出与未列出的路由各请求一次 | 列出的只增加 `iot_http_requests_total`，未列出的两项都增加 |
| apigw 集成测试（`server_integration_test.go`） | 经完整处理链请求这两条路由 | 只增加 `iot_http_requests_total` |

### B.5 缺口判定

`pkg/mq/consumer.go` 通过 `ConsumerSpec.CoveredUntil` 判定已有 durable 的覆盖范围。`services/apigw/server/register_revocation.go` 传入第 9 节的两个取值，`internal/data` 从 Valkey 读取 `_synced`。旧副本只按 `AckFloor` 判定，混合版本滚动发布仍安排在低峰期。

**connector 的取值**，由 connector C6 实施：

| durable | w | 依据 |
|---|---|---|
| `connector-dom-tenant` | `iot:node:tenants` 的 `_synced` − 1 小时；`_synced` 缺失时为零值；读取失败时返回错误 | 与 `apigw-dom-tenant` 相同 |
| `connector-dom-device` | 当前时间 − 10 分钟 | P2 只有 MQTT，漏掉的吊销只影响仍在使用旧认证上下文的连接与会话。认证上下文最长使用 5.5 分钟（TTL 5 分钟 ± 10%），到期后重新回源，在线会话在同一期限内主动复核；余下 4.5 分钟吸收时钟偏差与回源排队 |

- `connector-dom-device` 不能按吊销水位的 TTL（7 天 + 10 分钟）推算：它长于 DOMAIN 的 7 天保留期，R 始终晚于 w，每个节点每次启动都会改写全部代标记，使整个集群的认证上下文重新回源。
- P6 引入 HTTP / CoAP 令牌后，漏掉的吊销在令牌有效期（最长 7 天）内都有影响，10 分钟不再成立，由 P6 的设计重新核定。
- ADR-0035 约定 4 以 `AckFloor.Stream + 1 < FirstSeq` 描述 `connector-dom-device` 的缺口，并注明与 ADR-0031 约定 3 相同。约定 3 允许在不漏报的前提下收窄条件，这里的判定在该约定的范围内，不需要新的 ADR。
- `connector-dom-pki` 没有 `OnGap`，不设置。

**用例**：以 `MaxMsgs` 使旧消息立即被删除，不等待 MaxAge。

| 层级 | 用例 | 预期 |
|---|---|---|
| `pkg/mq` 集成测试（文件与内存存储各一遍） | 没有删除过消息 | 不调用回调 |
| 同上 | 全部匹配消息已确认，之后其他消息把它们挤出，w 晚于 R | 不调用回调 |
| 同上 | 未投递的匹配消息被删除，w 早于 R / 晚于 R | 调用 / 不调用 |
| 同上 | 已投递未确认的匹配消息被删除，w 早于 R | 调用（只看 `AckFloor` 时漏报的情形） |
| 同上 | 流被清空，w 早于 / 晚于 `LastTime` | 调用 / 不调用 |
| 同上 | `CoveredUntil` 返回错误后恢复 | 期间不创建、不拉取，恢复后按结果处理 |
| `pkg/mq` 现有用例 | `TestConsumerOnGap*` 不设置 `CoveredUntil` | 断言不变 |
| apigw 单测（时钟替身） | 两个取值函数：`entry_ttl` 边界、`_synced` 存在、缺失、读取失败 | 分别为第 9 节的取值、零值、错误 |
| apigw 集成测试 | `TestConsumerGapOnStart`：`_synced` 为 1970 年，删除的是刚发布的消息 | 断言不变：纪元被覆盖，`_synced` 被删除 |
| apigw 集成测试（新增） | 同样的删除，`_synced` 设为当前时间加 2 小时 | `_synced` 与 `_gen` 保留，已认证请求不返回 503 |

runbook 同步：`iot-apigw-revocation-epoch-reset.md` 中 `consumer_gap` 的含义改为「durable 将新建，或流中被删除的消息晚于派生状态的覆盖时刻」；`state-table-recovery.md` 与 `iot-apigw-tenant-state-rebuild-failing.md` 中的「有缺口」按同一含义说明；`docs/ops/runbooks/mq/README.md` 的变更步骤增加按 subject 清除 DOMAIN 消息之后的恢复操作：`dom.iam.*` 按第 13 节 R-8，`dom.device.device.access_revoked` 执行 `connector reset-generations`，`dom.iam.tenant.*` 另删除 `iot:node:tenants` 的 `_synced` 字段。

### B.6 客户端 IP 还原与保留路径

- `services/apigw/internal/service/clientip.go` 的 `ClientIP`、`ParseTrustedProxies`、`ClientAddrFrom` 连同单测与 `FuzzClientIP` 移入 `pkg/httpx`，还原规则与行为不变，apigw 改用新位置，不保留旧名称。push 是另一个北向入口，两处必须使用同一份实现（SEC-67、LAY-45）。
- `/api/v1/realtime/` 由 Ingress 优先转发到 push。`service.BuildRoutes` 增加一项校验：路由模板以 `/api/v1/realtime/` 开头时启动失败，错误写明该前缀归 push。否则这样的路由能通过全部单测，部署后却无法访问。
- 用例：迁移后的单测与 fuzz 通过；apigw 的限流与登录 IP 集成用例断言不变；替身服务声明 `/api/v1/realtime/x` 时 `BuildRoutesFrom` 返回错误。

### B.7 同步等待的在途请求

command 的同步等待名额为每副本 2000 个、每租户每副本 200 个，最多 4 个副本，因此 apigw 的在途请求最多增加 8000 个，3 个副本时每个约 2700 个。每个请求持有一条 HTTP 连接和一个 gRPC 流，另需 goroutine 栈与编解码缓冲。P2 以带幂等键的实际在途请求复核了这部分开销。

- command 压测使名额达到上限时，核对 apigw 的常驻内存、goroutine 数与其他路由的 P99 延迟，结果写入 command C8 的改动记录。
- 判定：常驻内存不超过容器上限的 70%，其他路由的 P99 与没有同步等待时相比增加不超过 20%。不满足时先降低 command 每副本的名额，再考虑增加 apigw 副本。
- 限流保持不变：同步等待的请求与其他写请求一样按用户、租户与 IP 计数，等待时间不影响令牌桶。

**网关专项复验**（[0166](../0166-p2-load.md)）。在 `services/apigw` 运行下列命令。测试以独立进程运行网关二进制（`GOMAXPROCS=1`），连接 Valkey 与 NATS。gRPC 替身在收到同步命令后阻塞，按正在处理的请求数验证名额占用。两条同步路由各占一半请求，分属 15 个租户，每个请求使用独立幂等键。普通路由交替读取用户列表和设备详情。分别在无等待与满额时测量 10 秒，每秒采集网关进程指标，驱动端与下游的内存不计入。

```sh
GOMAXPROCS=2 go test -tags='integration,load' -run '^TestGatewayInFlight$' -count=1 -timeout=3m -v ./server
```

| 单副本同步等待 | 普通路由成功请求 | 普通路由 P99 | RSS 峰值 | goroutine 峰值 |
|---|---|---|---|---|
| 0 | 3750 | 152.49 ms | 106.64 MiB | 107 |
| 2700 | 3750 | 158.10 ms | 357.45 MiB | 5511 |

P99 增长 3.68%，RSS 峰值占 Helm 预发布上限 1 GiB 的 34.91%，均在验收线以内。两次 RSS 峰值相差 250.81 MiB，折算每个等待请求约 95 KiB。该值包含 Go 运行时、连接池和在途数据的开销，容量规划应保留余量。测试期间宿主机还有其他工作，绝对时延仅反映本机环境。实际设备应答与 command 写库的耗时由 command 专项核对。

### B.8 开放问题

| 编号 | 问题 | 当前方案 | 状态 |
|---|---|---|---|
| GW-PQ1 | 33 秒比同步等待的最长 30 秒多 3 秒，是否足够 command 写库并返回 | 按 command 设计的耗时估算足够；不足时，已完成的指令会以网关超时返回，调用方须按 metadata 查询 | P2 压测 1920 条 30 秒超时的请求 P99.9 为 30.03 秒，最大 30.06 秒，余量足够，关闭 |
| GW-PQ2 | 每个同步等待请求的资源占用 | 原估算 50 KiB，B.7 按 RSS 峰值差折算约 95 KiB | [0166](../0166-p2-load.md) 已复验，关闭 |
