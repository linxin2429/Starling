# 0041 P1 apigw T3：AK/SK 认证、AK 缓存与回源限额

| 项目 | 内容 |
|---|---|
| 编号 | 0041 |
| 日期 | 2026-12-05 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [apigw 设计文档](design/apigw.md) §4（D7）、§5.2、§6.1、§7.1、§7.2、§8.4、§8.5、§8.6、§9、§12、§13、§14、§16、§18（T3）；[ADR-0025](adr/0025-iam-login-identity-and-tenant-routing.md)（AK 格式）、[ADR-0031](adr/0031-apigw-state-loss-detection-and-recovery.md)（约定 8：nonce 表恢复纪元）、ADR-0023（GCRA 限流）、ADR-0026（`app.changed` 广播）；上一份改动记录 [0040](0040-apigw-revocation-tenant-delegation.md)（T2） |

## 一、计划

### 1.1 背景与目标

T1（0039）的 AK/SK 认证是一律返回 `UNAUTHENTICATED` 的桩；T2（0040）提供了 AK 路径要用的 `Guard.PrecheckTenant`（回源前的租户段预过滤）、`Guard.CheckApp`（nonce 之后的封禁、纪元与 nonce 恢复窗口）与可共享的 NATS 连接。T3 实现设计第 18 节 T3 行：

- AK 进程内缓存：LRU（`access_key_cache.max_entries`）、租户索引、全局失效代数，每条 `min(access_key_cache.ttl, expire_time)`；
- 缓存未命中时的两道本地关卡：租户段预过滤（T2 端口）与回源限额（`akres` 层按 IP + 每副本全局令牌桶，直接使用 `pkg/ratelimit`）；
- `ResolveAccessKey` 回源：与请求解耦的 ctx、`iam_internal.timeout`（1s）总预算，按 AK、失效代数与客户端 IP 以 singleflight（`DoChan`）合并并发；
- `authn.SecretLookup` 适配与请求内容器、签名后的来源 IP 白名单钩子、nonce（`iot:nonce:apigw:`，每次调用 200ms 上限）与 nonce 恢复窗口判定；
- 应用主体（`ID = app_id`、`pv = 0`）与应用的 `rate_limit`（供 T4 的应用层限流使用）；
- `dom.iam.app.changed` 广播失效（复用 T2 的 NATS 连接）、重连清空。

### 1.2 范围

- 做（文件归属以设计第 18 节 T3 行为准）：
  - biz：`aksk.go`（AK 格式解析、解析用例：缓存 → singleflight 共享调用（二次查缓存 → 预过滤 → 回源限额 → 回源 → 写入缓存）；来源 IP 白名单判定；应用主体构造；SK 的脱敏类型）、`aksk_ports.go`（缓存、回源、回源限额、预过滤、指标端口）、`mock/mock_aksk.go`；
  - data：`accesskey_cache.go`（缓存，实现 biz 端口与 `iamclient.AccessKeyCache`）、`accesskey_cache_resolver.go`（`ResolveAccessKey` 客户端：解耦 ctx、1s 预算、错误分类、响应转换）、`accesskey_cache_limits.go`（回源限额：`akres` 层 Valkey GCRA + 进程内降级 + 每副本全局令牌桶）、`accesskey_cache_nonce.go`（nonce 存储：200ms 上限、错误计数）；
  - service：`aksk.go`（`AccessKeyAuth`：`AKSKVerifier` 装配、`SecretLookup` 适配与请求内容器、签名后钩子、`CheckApp`、`X-Tenant-Id` 拒绝、主体与限流参数）；
  - server：`register_aksk.go`（装配与 `app.changed` 广播组件）；
  - 测试：biz 表驱动单测与 AK 格式 fuzz、data 单测与集成测试（testcontainers Valkey：nonce 前缀与 TTL、回源限额的 Valkey 计数与降级）、service 单测、装配集成测试（设计第 18 节 T3 验收用例）。
- 不做：用户、租户、应用层限流与幂等（T4，T3 只把应用的 `rate_limit` 交给限流阶段）；OpenAPI（T5）；部署接入、Valkey ACL、告警与 runbook（T6）。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant G as 认证中间件（gateway.go）
  participant S as service.AccessKeyAuth
  participant V as authn.AKSKVerifier
  participant K as biz.AccessKeys
  participant C as data.AccessKeyCache
  participant R as data.AccessKeyResolver（iam_internal）
  G->>S: Authenticate(r, route)
  S->>V: Verify(ctx + 请求内容器, r)
  V->>V: 头部格式、时间窗
  V->>K: SecretKey(AK)（经适配器）
  K->>K: AK 格式（ak1-tenant32-随机段）
  K->>C: Get(AK)
  alt 未命中
    K->>K: 记下失效代数；singleflight DoChan(AK, 代数, 客户端 IP)：再查缓存 → 预过滤 → akres（IP）→ 全局令牌桶
    K->>R: ResolveAccessKey（WithoutCancel + 1s）
    K->>C: Put（期间发生过失效则不写入）
  end
  K-->>S: 解析结果放入请求内容器，返回 SK
  V->>V: HMAC 常量时间比较
  V->>S: 签名后钩子：来源 IP 白名单
  V->>V: nonce Claim（iot:nonce:apigw:，200ms）
  S->>S: Guard.CheckApp（封禁、纪元、nonce 恢复窗口），X-Tenant-Id → TENANT_MISMATCH
  S-->>G: 应用主体 + rate_limit
```

1. **缓存**：`container/list` 实现的 LRU + 「租户 → AK 集合」索引；`Get` 在过期时删除并按未命中计；任何失效（列出的 AK、整个租户、清空）都使全局失效代数加 1，进入合并之前记下代数，写入时代数已变则丢弃结果（之后发生过失效则结果不写入）。`Peek` 是只读查找（不计命中率、不调整 LRU），供共享调用开始时二次查缓存。条目有效期 `min(now + ttl, expire_time)`，已过 `expire_time` 的结果不缓存。`ACCESS_KEY_NOT_FOUND` 与各类故障都不缓存。
2. **回源合并与预算**：未命中的请求先记下失效代数，再以「AK、失效代数、规范化客户端 IP（`biz.ClientIPKey`：IPv4 原样、IPv6 /64）」为合并键进入 `singleflight.DoChan`；共享调用以 `context.WithoutCancel(首个请求的 ctx)` 执行，data 层再加 `iam_internal.timeout` 截止时间；每个等待者 `select` 自己的 `ctx.Done()`，退出时不影响共享调用与其他等待者。共享调用依次执行二次查缓存（`Peek`）→ 预过滤 → `akres` → 全局令牌桶 → `ResolveAccessKey` → 写入缓存：同一 AK、同一 IP 的并发未命中只消耗一次回源配额，失效后同一应用的并发请求不会被 `akres` 突发上限误伤。合并键带失效代数：失效之后到达的请求不加入失效之前开始的共享调用。合并键带客户端 IP：`akres` 的判定不跨 IP 共享，只知道 AK 的人不能借自己 IP 的超限让其他 IP 的请求得到 429。二次查缓存：上一个共享调用在本请求未命中之后、进入合并之前已写入缓存时，不再重复消耗预过滤、配额与 iam 调用。
3. **回源限额**：`akres:<规范化 IP>`（IPv4 原样、IPv6 聚合到 /64）经 `ratelimit.Instrument(ratelimit.Fallback(Valkey(100ms 上限), 进程内（限额 ÷ degraded_divisor）), …, "apigw_akres")`，降级时计 `iot_apigw_ratelimit_fallbacks_total{limiter="apigw_akres"}`；超限 429 `RATE_LIMITED`（`retry_after_ms`）。每副本全局令牌桶为进程内 `ratelimit.Local` 单键（`apigw_akres_global`），超限 503 `UNAVAILABLE` + `Retry-After`，计 `access_key_resolves{result="throttled"}`。
4. **错误与计数**：`ACCESS_KEY_NOT_FOUND`（NOT_FOUND 类）→ `SIGNATURE_INVALID`，计 `not_found`；`UNAVAILABLE`、`INTERNAL`、`DEADLINE_EXCEEDED`（iam 卡住超过 1s 预算）等 → 503（`Retry-After: 1`），计 `unavailable`；其他错误（如权限配置错误、响应不合契约）→ 503，计 `error`；预过滤拒绝 → `SIGNATURE_INVALID`，计 `precheck_rejected`。缓存命中与未命中计 `access_key_cache_requests`，条目数与失效计 `access_key_cache_entries`、`access_key_cache_invalidations`。
5. **SK 保护**：SK 以 biz 的 `SecretKey` 类型保存，`String` / `Format` / `LogValue` / `MarshalJSON` 一律输出 `******`；SK 不进日志、指标、错误消息与 Valkey，测试断言。
6. **签名后钩子与主体**：钩子从请求内容器读取本次解析结果（不再查缓存），以 SEC-67 还原的客户端 IP 判定 `ip_allowlist`（空表示不限制；白名单中有无法解析的项时按回源错误处理，不放宽为「不限制」）；签名与钩子都通过后才占用 nonce。`Verify` 返回后读取已签名的 `X-Iot-Timestamp` 交给 `Guard.CheckApp`；带 `X-Tenant-Id` 一律 `TENANT_MISMATCH`。应用主体：`Type APP`、`ID = app_id`、`Name`、`TenantID`、`Roles`、`Scopes`、`DataScope`、`OrgIDs`，`PermVersion = 0`。
7. **`app.changed`**：`w.revocation.nats.Component("iam-broadcast", …)` 以 `iamclient.NewBroadcast` + `NewAppChangedHandler(cache)` 订阅；广播对象只创建一次（重复创建会重复注册指标）。每次订阅经服务器确认之后，由 `Broadcast` 清空缓存（订阅生效之前发布的失效消息收不到）；在途回源由失效代数阻止写入。NATS 重连与 slow consumer 时，同样由 `Broadcast` 调用 `Reset` 清空。
8. **应用 `rate_limit` 交给 T4**：`service.AccessKeyAuthenticator.Authenticate` 增加返回 `*biz.AppRateLimit`，`RequestLimiter.AllowPrincipal` 增加同名参数（用户主体与未设置限流的应用为 nil，T4 取 `ratelimit.app_default`）；`burst = 0` 时取 `requests_per_second`（`app_service.proto`）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw：替换 T1 的 AK/SK 桩；新增 `iam-broadcast` 后台组件（依赖 NATS，不计入就绪）。iam：`pkg/iamclient.Broadcast` 在订阅经服务器确认之后重置全部处理器，iam 的权限广播组件启动时多清空一次鉴权缓存 |
| API / proto | 不改 proto；调用 iam `InternalService.ResolveAccessKey`（已有契约） |
| 数据库 / 迁移 | 无；Valkey 键 `iot:nonce:apigw:<AK>:<nonce>`、`iot:rl:apigw:akres:<IP>`（设计第 7.1 节已登记） |
| 事件契约 | 订阅 `dom.iam.app.changed`（core，每副本） |
| 配置 / 部署 | 只使用 T1 已定义的 `aksk`、`access_key_cache`、`ratelimit.access_key_resolve_*`、`ratelimit.valkey_timeout / degraded_divisor / local_capacity`、`iam_internal`；部署接入在 T6 |

### 1.5 风险与回滚

- 越界修改（在 2.2 记录）：`service/gateway.go` 与 `server/register_limits.go` 的两个接口签名（把应用的 `rate_limit` 交给限流阶段）；`server/wire.go` 增加共享的 `iot_ratelimit_requests_total` 收集器字段（T4 的各层复用，避免重复注册）；T1 测试中依赖 AK/SK 桩与旧签名的断言；`pkg/iamclient/broadcast.go`（订阅确认之后重置处理器，iam 与 apigw 共用）。
- `Broadcast.Run` 增加一次 Flush 往返（5s 上限）：确认失败时组件返回错误。apigw 中由共享 NATS 连接按退避重建；iam 中广播组件是直接注册的 app 组件，启动后 5s 内 NATS 不可达会使 iam 按组件失败退出、由编排系统重启（与订阅失败的既有处理一致）。
- 新增直接依赖 `golang.org/x/sync`（singleflight）：已在模块图中（间接依赖 v0.24.0，BSD-3-Clause，Go 官方维护），只把它改为直接依赖。
- 回滚：恢复 `register_aksk.go` 的桩与两个接口签名，删除 T3 新增文件；Valkey 中的 nonce 与限流键自然过期。

### 1.6 验证方式

- `services/apigw`：golangci-lint（含 `integration` 标签）、`go test -race -shuffle=on ./...`（biz ≥ 70%）、`go test -race -tags integration ./...`；
- 单测：AK 格式（表驱动 + fuzz）、缓存（LRU 淘汰、过期、按 AK / 租户 / 全部失效、失效代数阻止写入、`expire_time`）、解析用例（命中、预过滤三种结果、IP 层 429、全局 503、not found / unavailable / error、租户不一致、预过滤先于配额且拒绝时不消耗配额、第一个等待者取消后其他等待者仍拿到结果、共享调用只消耗一次配额、合并键带失效代数（失效之后到达的请求另起回源）、合并键带客户端 IP（一个 IP 的 429 不传给其他 IP）、全局 503 由同组等待者共享、二次查缓存命中时不消耗配额）、IP 白名单（IPv4 / IPv6 / 映射地址 / 空白名单）、应用主体、SK 脱敏（格式化、日志、JSON、错误消息）、service 的签名流程与错误映射；
- 装配集成测试（第 18 节 T3 验收）：签名调用成功且后端收到应用主体；缓存失效（`app.changed` 列出的 AK、整个租户）与 NATS 重连清空；KMS 故障 503；随机 AK 洪泛不超过回源限额、缓存命中的合法请求不受影响；iam 卡住时约 1s 内 503；IP 白名单拒绝且不占用 nonce；nonce 重放；断言 `access_key_cache_*`、`access_key_resolves` 计数；日志与指标中不出现 SK；
- `make lint`、`make test`、`make test-integration`、`make ci`（含 `cover-diff`）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0041-apigw-aksk.md` | 本改动记录 |
| 新增 | `services/apigw/internal/biz/aksk.go` | AK 格式解析、`AccessKeys` 解析用例（缓存 → 记下失效代数 → 按 AK、代数与客户端 IP 合并的 singleflight 共享调用：二次查缓存 → 预过滤 → `akres` → 全局令牌桶 → 回源 → 写入缓存）、`ClientIPKey`、`CheckAppSource`、`AppPrincipal`、脱敏的 `SecretKey`、`AppRateLimit`、`AccessKeyGrant` |
| 新增 | `services/apigw/internal/biz/aksk_ports.go` | `AccessKeyCache`（含只读的 `Peek`）、`AccessKeyResolver`、`ResolveLimiter`、`TenantPrechecker`、`AccessKeyMetrics` 端口与回源结果分类标记 |
| 新增 | `services/apigw/internal/biz/mock/mock_aksk.go` | mockgen 生成 |
| 新增 | `services/apigw/internal/biz/aksk_test.go`、`aksk_export_test.go` | 表驱动单测与 `FuzzParseAccessKeyTenant`；`aksk_export_test.go` 只在测试中导出「已进入共享调用」钩子的设置函数 |
| 新增 | `services/apigw/internal/data/accesskey_cache.go` | AK 缓存（LRU、租户索引、失效代数、只读 `Peek`；实现 `iamclient.AccessKeyCache`） |
| 新增 | `services/apigw/internal/data/accesskey_cache_resolver.go` | `ResolveAccessKey` 客户端（解耦 ctx、`iam_internal.timeout` 预算、错误分类、响应校验与转换） |
| 新增 | `services/apigw/internal/data/accesskey_cache_limits.go` | 回源限额（`akres` 层、每副本全局令牌桶）、可复用的 `NewLayerLimiter`（Valkey 100ms 上限 + 进程内降级 + 指标）与 `RateLimitIPKey`（委托 `biz.ClientIPKey`） |
| 新增 | `services/apigw/internal/data/accesskey_cache_nonce.go` | nonce 存储（前缀 `iot:nonce:apigw:`、200ms 上限、失败计 `state_store_errors{op="write"}`） |
| 新增 | `services/apigw/internal/data/accesskey_cache_test.go`、`accesskey_cache_integration_test.go` | 缓存、回源、限额降级、nonce 的单测；Valkey 中的 nonce 与 `akres` 计数集成测试 |
| 新增 | `services/apigw/internal/service/aksk.go`、`aksk_test.go` | `AccessKeyAuth`（`AKSKVerifier`、`SecretLookup` 适配与请求内容器、签名后钩子、`CheckApp`、`X-Tenant-Id`）及单测 |
| 新增 | `services/apigw/server/register_aksk_integration_test.go` | 装配集成测试（第 18 节 T3 验收） |
| 修改 | `services/apigw/server/register_aksk.go` | 以真实装配替换 T1 的桩；`app.changed` 广播组件（订阅确认后的清空由 `Broadcast` 完成）；共享的 `iot_ratelimit_requests_total` 与限流层参数 |
| 修改 | `services/apigw/internal/service/gateway.go` | `AccessKeyAuthenticator.Authenticate` 增加返回 `*biz.AppRateLimit`，`RequestLimiter.AllowPrincipal` 增加同名参数；`RATE_LIMITED` 不计入 `iot_apigw_auth_requests_total` |
| 修改 | `services/apigw/internal/service/gateway_test.go` | `TestGatewayAccessKeyResolveLimited`：AK 回源 429 不计入认证结果 |
| 修改 | `pkg/iamclient/broadcast.go`、`broadcast_test.go` | `Broadcast.Run` 在订阅经服务器确认（Flush，5s 上限）之后重置全部处理器，不计入 `iot_iamclient_broadcast_resets_total`；测试断言订阅建立后每个处理器各重置一次、确认失败时返回错误且不重置 |
| 修改 | `services/apigw/server/register_limits.go` | 空操作桩跟随 `AllowPrincipal` 的新签名 |
| 修改 | `services/apigw/server/wire.go` | `wireCtx` 增加共享的 `rlMetrics` 字段 |
| 修改 | `services/apigw/internal/service/helpers_test.go`、`server/backends_test.go` | 测试替身跟随新签名；`backends_test` 不再依赖已删除的 AK/SK 桩 |
| 修改 | `services/apigw/server/server_integration_test.go` | `TestStubsFailClosed` 中签名头格式非法的 AK 请求改为断言 `SIGNATURE_INVALID` |
| 修改 | `services/apigw/go.mod` | `golang.org/x/sync` 由间接依赖改为直接依赖 |
| 修改 | `docs/design/apigw.md` | D7、§5.2（时序图与说明）、§7.2、§8.5：回源按 AK、失效代数与客户端 IP 合并，共享调用开始时再查缓存；时序图中 `X-Tenant-Id` 分支移到纪元判定之后（与实现一致）；§9、§12：订阅经服务器确认之后清空 AK 缓存；§13 STRIDE D：借合并的回源传递 IP 层超限的威胁与对策；§14：`auth_requests_total` 不计限流结果 |

### 2.2 与计划的偏差

1. **越界修改 T1 的接口与文件**（计划 1.5 已列出）：`service/gateway.go` 的 `AccessKeyAuthenticator` 与 `RequestLimiter` 签名、`server/register_limits.go` 的桩签名、`server/wire.go` 的 `rlMetrics` 字段（两行）。原因：认证中间件在构造认证结果之前就调用限流阶段，应用的 `rate_limit` 只能沿返回值传给 `AllowPrincipal`；`iot_ratelimit_requests_total` 在同一注册表上只能注册一次，T3 与 T4 必须共用一个收集器。T4 实现 `AllowPrincipal` 时：`app` 非 nil 取应用限额，`p.Type == APP` 且 `app` 为 nil 取 `ratelimit.app_default`；各限流层用 `w.rateLimitMetrics()` 与 `data.NewLayerLimiter` 构建。
2. **T1 测试文件**：`server_integration_test.go`（`TestStubsFailClosed` 的 AK 断言与注释）与 `backends_test.go`（不再引用被替换的 `accessKeysDisabled`），只改与 AK/SK 桩相关的部分。
3. **`X-Tenant-Id` 的判定位置**：设计时序图把它放在「租户已停用」与「纪元恢复窗口」之间；实现中 T2 的 `Guard.CheckApp` 一次完成封禁与纪元判定，`X-Tenant-Id` 在其后判定。三者都在签名与 nonce 之后，只影响同时命中多个条件时返回哪一个原因；已同步设计时序图。
4. **回源限额按共享调用消耗，合并键为 AK + 失效代数 + 客户端 IP**：设计写「缓存未命中且确实要回源时消耗」，未说明并发未命中如何计；设计第 18 节写「按 AK singleflight」。实现把二次查缓存、预过滤与限额放进 singleflight 的共享调用，同一 AK、同一 IP 的并发未命中只消耗一次，结果由该组等待者共享，避免 `app.changed` 失效后同一应用的并发请求被 `akres` 突发上限误拒。合并键另含：
   - 失效代数（在进入合并之前读取，也用于写入缓存时的判定）：只按 AK 合并时，失效之后到达的请求会加入失效之前开始的回源，拿到吊销提交之前从 iam 读到的 SK、角色与白名单并通过认证；
   - 规范化客户端 IP（`biz.ClientIPKey`，与 `akres` 键共用，`data.RateLimitIPKey` 委托它）：只按 AK 合并时，`akres` 的 429 会传给其他 IP 的等待者，只知道 AK（明文出现在请求头中）的人可先耗尽自己 IP 的配额，再在该 AK 未缓存时持续发起请求，让该应用真实 IP 上的并发请求一起得到 429。评审曾给出另一种做法：只把 IP 层判定留给发起者、其他等待者重新加入（有上限）。实现选择按 IP 分组，原因是这样不需要重试循环，IP 层判定完全不跨 IP，同组等待者本来就共用同一个 `akres` 键。代价是同一应用来自多个 IP 的并发未命中会各回源一次，总量仍受每副本全局令牌桶约束；AK/SK 的调用方是服务端应用，来源 IP 数量有限。
   - 共享调用开始时以 `Peek` 再查一次缓存（不计命中率、不调整 LRU，端口新增方法，mock 重新生成）：singleflight 只合并时间上重叠的调用，上一个共享调用可能在本请求未命中之后、进入合并之前已写入缓存。
   已同步设计 D7、§5.2、§7.2、§8.5、§13。
5. **文件命名**：`ResolveAccessKey` 客户端、回源限额与 nonce 存储没有放进 T2 的 `iam_internal.go` 或 T4 的 `ratelimit*.go`，而是放在 T3 归属的 `accesskey_cache_*.go` 中，避免改动其他任务的文件。
6. **修改 `pkg/iamclient`（超出 T3 文件归属）**：原实现在广播组件每次构建时、订阅建立之前清空缓存。从清空到订阅生效之间，请求仍可能回源并写入旧状态（代数未变），期间发布的 `app.changed` 收不到，过期条目最长保留 60 秒；首次启动时 NATS 尚在连接，这个窗口最长。改为由 `Broadcast.Run` 在全部订阅经服务器确认（`FlushWithContext`，5s 上限）之后调用各处理器的 `Reset`：`AccessKeyCache.Purge` 使代数加 1，此前开始的回源不再写入。这次重置不计入 `iot_iamclient_broadcast_resets_total`（该指标统计可能丢失消息的事件）。iam 的 `PermissionHandler` 获得同样的保证，启动时多清空一次鉴权缓存，没有副作用。apigw 删除了构建时的 `cache.Purge()`。
7. **`akres` 的 429 不计入认证结果**：认证中间件对 `RATE_LIMITED` 不记 `iot_apigw_auth_requests_total`，与「限流结果不计入认证结果」的既有规则以及 `AllowAnonymous` / `AllowPrincipal` 的处理一致。随机 AK 洪泛因此不会表现为认证 `unavailable`，也不会进入 `IotApigwSignatureFailureSpike` 的分母；访问日志仍记 `error_reason = RATE_LIMITED`。全局令牌桶的 503 仍计为 `unavailable`。设计 §14 的指标说明已同步。
8. **测试钩子**：`AccessKeys` 增加未导出的 `joined` 钩子（请求加入或发起共享调用之后调用，生产中为 nil），只由 `aksk_export_test.go` 在测试中设置。评审建议用「缓存未命中」作为等待者已进入共享调用的信号。加入二次查缓存后，这个信号不够：未命中之后、进入合并之前，共享调用可能已经结束，晚到的请求经 `Peek` 命中，断言照样通过。用钩子才能确定等待者已经进入合并。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `cd services/apigw && golangci-lint run ./...`、`golangci-lint run --build-tags integration ./...`；`cd pkg && golangci-lint run ./iamclient/...` | 0 issues |
| `cd services/apigw && go test -race -count=1 ./...`；`cd pkg && go test -race -count=3 ./iamclient/` | 全部通过 |
| `go test -race -count=100 -run 'TestAccessKeysLookup\|TestClientIPKey' ./internal/biz/` | 100 轮全部通过（并发用例以「已进入共享调用」钩子同步，不依赖调度） |
| 反向验证（临时改动后恢复） | 合并键只用 AK：`TestAccessKeysLookupInvalidatedJoinsNewFlight`、`TestAccessKeysLookupIPLimitNotShared` 失败；`AllowIP` 移到预过滤之前并去掉二次查缓存：`TestAccessKeysLookup` 的两个预过滤拒绝行与预过滤读取失败行、`TestAccessKeysLookupPeekBeforeQuota` 失败；`Authenticate` 中交换 `CheckApp` 与 `X-Tenant-Id` 判定：新增两行得到 `TENANT_MISMATCH` 而失败；网关对 `RATE_LIMITED` 照常记认证结果：`TestGatewayAccessKeyResolveLimited` 与 `TestAccessKeyResolveFlood`（`unavailable` 10，期望等于 503 的个数 4）失败 |
| `go test ./internal/biz -run '^$' -fuzz FuzzParseAccessKeyTenant -fuzztime 15s` | 约 330 万次执行，无失败（AK 格式解析本次未改） |
| `go test -race -count=1 -tags integration -run TestAccessKey ./server/` | 通过：订阅确认后的清空（`scope="all"` ≥ 1）、预过滤拒绝不消耗 `akres`（`iot_ratelimit_requests_total{limiter="apigw_akres"}` 不变）、洪泛中 `auth_requests{auth="aksk",result="unavailable"}` 等于 503 的个数 |
| `make test-integration`（提交前最终一次） | 退出码 0，全部模块通过（含 `services/iam` 与 `test`）；`services/apigw/server` 集成覆盖率 72.3%（`-coverpkg=./...`） |
| `make ci`（lint、docs-lint、test、test-scripts、cover-check、cover-diff、secrets；提交前最终一次） | 退出码 0；`services/apigw/internal/biz/` 覆盖率 98.69%；`pkg/` 覆盖率 96.33%；变更行覆盖率 93.44%（456/488，基线 main），`pkg/iamclient/broadcast.go` 变更行 100%；gitleaks 无泄露。前两次运行未通过：第一次 gitleaks 把两个测试 SK 常量判为疑似密钥，改为低熵取值后重跑 `make test-integration` 与 `make ci`；第二次 `pkg/db` 的 `TestMaintainer` 在全仓并行负载下超时（本次未改 `pkg/db`；同一 shuffle 种子与 `-count=20` 单独运行均通过），之后的运行均通过 |

T3 验收用例与对应测试：

| 验收项 | 测试 |
|---|---|
| 签名调用到达后端（应用主体 `ID = app_id`、`pv = 0`）、缓存命中不再回源 | `TestAccessKeyAuth` |
| 缓存失效（列出的 AK、整个租户）与重连清空 | `TestAccessKeyInvalidation`（`app.changed` 经 NATS；`mqtest.Proxy` 断开重连）、`TestAccessKeyCacheInvalidation` |
| KMS 故障 503（不缓存） | `TestAccessKeyResolveUnavailable` |
| iam 卡住时约 1s 内 503 | `TestAccessKeyResolveUnavailable`（0.9s～2.5s）、`TestAccessKeyResolverBudget` |
| 随机 AK 洪泛不超过回源限额、缓存命中的合法请求不受影响 | `TestAccessKeyResolveFlood`（429 与 503 都出现，回源 ≤ 全局突发 6） |
| 第一个等待者取消后其他等待者仍能拿到结果 | `TestAccessKeysLookupSharedResolve`（全部等待者确认进入共享调用之后才取消第一个等待者，只回源一次、只消耗一次 `akres`） |
| 回源合并与配额（评审补充） | `TestAccessKeysLookup`（预过滤先于配额、拒绝时不消耗配额，`akres` 放行后才消耗全局令牌桶，只记一个 result）、`TestAccessKeysLookupInvalidatedJoinsNewFlight`、`TestAccessKeysLookupIPLimitNotShared`、`TestAccessKeysLookupGlobalThrottleShared`、`TestAccessKeysLookupPeekBeforeQuota`、`TestClientIPKey`、`TestAccessKeyCachePeek` |
| 订阅确认之后清空 | `TestBroadcast*`（`newBroadcastEnv` 断言订阅建立后每个处理器各重置一次且不计入 `resets`）、`TestNewBroadcastValidation`（确认失败返回错误、不重置）、`TestAccessKeyInvalidation` |
| `akres` 的 429 不计入认证结果 | `TestGatewayAccessKeyResolveLimited`、`TestAccessKeyResolveFlood` |
| `access_key_cache_*`、`access_key_resolves` 计数 | `TestAccessKeyAuth`（hit / miss / entries / found / not_found / precheck_rejected）、`TestAccessKeyInvalidation`（keys / tenant / all）、`TestAccessKeyResolveUnavailable`（unavailable）、`TestAccessKeyResolveFlood`（throttled） |
| SK 不进日志、指标、错误消息 | `TestSecretKeyRedacted`、`TestAccessKeyAuth`（日志与 `/metrics`）、各错误用例断言错误文本不含 SK |
| 白名单拒绝不占用 nonce、nonce 重放、`X-Tenant-Id`、租户停用 | `TestAccessKeyAuth`、`TestAccessKeyAuthFailures`（含「租户已停用 / nonce 恢复窗口优先于 `X-Tenant-Id`」）、`TestAccessKeyAuthReplay` |

### 2.4 遗留问题与后续事项

- T4：按 2.2 第 1 条实现 `AllowPrincipal` 的应用层限流，复用 `w.rateLimitMetrics()`、`data.NewLayerLimiter` 与 `data.RateLimitIPKey`。
- 组件 `iam-broadcast` 依赖 NATS：NATS 不可用期间 AK 缓存只靠 60 秒 TTL 兜底（设计第 12 节已说明）；订阅经服务器确认之后与重连时清空缓存。
- T6：`IotApigwAccessKeyResolveUnavailable`、`IotApigwAccessKeyResolveThrottled` 告警与 runbook；Valkey ACL 放行 `iot:nonce:apigw:*` 与 `iot:rl:apigw:*`（设计第 7.1 节已登记）；e2e 的 AK/SK 签名调用、轮换宽限与禁用后失效。
- `pkg/db` 的 `TestMaintainer` 在全仓并行负载下曾超时一次（与本次改动无关），疑似不稳定测试，需另行排查。
