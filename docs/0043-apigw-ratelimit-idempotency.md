# 0043 P1 apigw T4：分层限流与幂等

| 项目 | 内容 |
|---|---|
| 编号 | 0043 |
| 日期 | 2026-12-05 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [apigw 设计文档](design/apigw.md) §4（D9、D10）、§5.5、§6.3、§7.1、§8.3、§8.4、§8.6、§10、§11、§12、§14、§16、§18（T4）；ADR-0023（自研 GCRA 限流）；API-81、API-82、ERR-32；上一份改动记录 [0042](0042-apigw-openapi-swagger-ui.md)（T5），前序 [0039](0039-apigw-skeleton-gateway-auth.md)（T1）、[0041](0041-apigw-aksk.md)（T3） |

## 一、计划

### 1.1 背景与目标

T1（0039）的限流与幂等钩子是空操作桩：不限流，不挂 IP 层限流与幂等中间件。T3（0041）已让 AK/SK 认证返回应用的 `*biz.AppRateLimit`，并提供可复用的 `data.NewLayerLimiter`（Valkey 100ms 上限 + 进程内降级 + 指标）与共享的 `iot_ratelimit_requests_total` 收集器（`w.rateLimitMetrics()`）；T1 提供了出站 stats 探针（`OutPayload` / `InTrailer`）与路由值 `replayable`。T4 实现设计第 18 节 T4 行：

- 分层限流：IP（全部请求，认证前）、匿名路由 IP（登录类 `anon` 与刷新类 `anon_refresh` 两个桶）、租户、用户、应用（`rate_limit`，为空取 `ratelimit.app_default`）；每层 `Valkey + Fallback + Instrument`，超限 429 `RATE_LIMITED` + `Retry-After`；
- 幂等：已认证、非 GET、带 `Idempotency-Key` 的请求由 apigw 统一处理（API-82）：两级字节预算（租户 + 全局）、Lua acquire / complete / mark_unknown / release 与状态机、按探针的三类结果分类、`context.WithoutCancel` 加原截止时间转发、按路由值 `replayable` 决定是否保存响应体、`record_failed`。

### 1.2 范围

- 做（文件归属以设计第 18 节 T4 行为准）：
  - biz：`ratelimit.go`（限流维度、键与阈值选择）、`ratelimit_ports.go`、`idempotency.go`（键格式、请求摘要、记录键、预算判定、状态机与结果分类）、`idempotency_ports.go`、`mock/mock_{ratelimit,idempotency}.go`；
  - data：`ratelimit.go`（各限流层，复用 `NewLayerLimiter`）、`idempotency_valkey.go`（幂等记录 Lua 与两级预算）、`lua/idempotency.lua`；
  - service：`ratelimit.go`（HTTP 链中的 IP 层限流中间件）、`idempotency.go`（幂等中间件：校验键、读请求体、回放、转发与结果写入）；
  - server：`register_limits.go`（以真实装配替换 T1 的桩）；
  - 测试：biz 表驱动单测与 `Idempotency-Key` fuzz、data 集成测试（testcontainers Valkey）、service 单测、装配集成测试（设计第 18 节 T4 验收用例）；
  - 文档：ERR-32 中「随 apigw 的限流实现落地」改为描述现状；设计文档中与实现不一致之处随实现同步。
- 不做：部署接入、`configs/apigw.yaml`（本地 `idempotency.global_budget` 32 MiB）、告警（`IotApigwIdempotencyRecordFailed`、`IotApigwIdempotencyQuotaExceeded`、`IotApigwRateLimitFallback`）与 runbook、e2e（T6）；不新增指标（第 14 节的 `idempotency_requests`、`ratelimit_fallbacks` 已由 T1 注册）。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant IP as service.IPRateLimit（HTTP 链）
  participant A as 认证中间件
  participant L as biz.RateLimits
  participant I as service.Idempotency
  participant U as biz.Idempotency
  participant V as Valkey
  participant B as 后端
  C->>IP: 请求
  IP->>L: AllowIP（ip:IP）
  IP->>A: 放行
  A->>L: AllowAnonymous（anon / anon_refresh）或 AllowPrincipal（tenant → user / app）
  A->>I: 认证结果
  I->>I: 非 GET、已认证、带键：校验键，读请求体，计算摘要
  I->>U: Begin
  U->>V: 两级预算 n = 0 查询 → Lua acquire
  alt 回放 / 冲突 / 预算耗尽 / 存储不可用
    U-->>C: 回放（Idempotent-Replayed: true）或错误
  end
  I->>B: WithoutCancel + 原截止时间，探针记录 OutPayload、InHeader、InTrailer 与最终状态
  I->>U: Finish（按探针分类）
  U->>V: complete（先按记录大小扣两级预算）/ release / mark_unknown
  I-->>C: 原响应
```

1. **限流维度（biz）**：键 `ip:<规范化 IP>`、`anon:<IP>`、`anon_refresh:<IP>`、`tenant:<tenant32>`（代租户取目标租户）、`user:<本人租户32>:<user32>`、`app:<tenant32>:<app32>`，IP 规范化复用 `biz.ClientIPKey`（`data.RateLimitIPKey` 委托的同一函数）。已认证请求由粗到细：租户 → 用户或应用；应用取 `rate_limit`（`Period` 1 秒），为 nil 时取 `ratelimit.app_default`。biz 不依赖 `pkg/ratelimit`（depguard），以自己的 `Limit` 值类型与 `RateLimiter` 端口表达。
2. **限流层（data）**：每层一个 `NewLayerLimiter`（`apigw_ip`、`apigw_anon`、`apigw_anon_refresh`、`apigw_tenant`、`apigw_user`、`apigw_app`），共用 `w.rateLimitMetrics()`；Valkey 故障降级进程内（限额 ÷ `degraded_divisor`）并计 `iot_apigw_ratelimit_fallbacks_total{limiter}`，不返回存储错误。超限返回 `ratelimit.Result.Err()`（`RATE_LIMITED` + `retry_after_ms`），由 `ErrorWriter` 输出 429 与 `Retry-After`。
3. **IP 层中间件（service）**：位于 `ClientIP` 之后、`BodyLimit` 之前（T1 的 `newHTTPServer` 已留挂载点），取 `ClientAddrFrom(ctx)`。
4. **幂等记录（data）**：键 `iot:apigw:idem:<tenant32>:<hash32>`（哈希）；一个 Lua 脚本按模式执行 acquire（不存在时写 `state = p`、`owner`、`digest`，`PEXPIRE` 租期；存在时返回状态、摘要、可回放标记与保存的响应）、complete（owner 一致时写 `state = d` 与结果，TTL `idempotency.ttl`）、mark_unknown（owner 一致时 `state = u`）、release（owner 一致时删除）。每次调用 200ms 上限（`stateValkeyCallTimeout`），失败计 `iot_apigw_state_store_errors_total`。
5. **两级预算（data）**：`iot:rl:apigw:idem:<tenant32>` 与 `iot:rl:apigw:idem:all`，`Limit{Rate = Burst = 预算 KiB, Period = idempotency.ttl}`，直接用 `ratelimit.NewValkey`（不降级）。acquire 前以 n = 0 查询：GCRA 在 n = 0 时总是「放行」，剩余量不足 1 KiB 即视为耗尽，等待时长由 `ResetAfter` 换算。complete 时按 `n = max(1, ceil(记录字节 / 1 KiB))` 扣费，任一级不足时改记「已完成、不可回放」并扣 1 KiB（每个在途请求至多超出一条记录）；扣费失败按记录写入失败处理。
6. **状态机与判定（biz）**：
   - 键格式 1～128 位 `A-Z a-z 0-9 . _ : -`，非法返回 400 `INVALID_ARGUMENT`（metadata `header = Idempotency-Key`）；
   - 摘要 SHA-256（方法、路由模板、原始路径、按键排序的查询串、`Content-Type`、请求体，各段带长度前缀）；记录键哈希 SHA-256（主体类型、主体 ID、本人租户、方法、路由模板、键）前 32 位十六进制；
   - 已有记录：摘要不同 → `IDEMPOTENCY_KEY_REUSED`；处理中 → 409 `CONFLICT`（`in_progress`，`Retry-After: 1`）；已完成可回放 → 回放；已完成不可回放 → 409（`completed_not_replayable`）；结果未知 → 409（`outcome_unknown`）；
   - 预算耗尽 → 429 `RATE_LIMITED`（`idempotency_state = quota_exhausted`、`retry_after_ms`），不占位、不转发；预算查询或 acquire 失败 → 503，不转发；
   - 租期 = 请求截止时间剩余 + 5 秒。
7. **结果分类（biz，判定依据来自探针）**：请求未写出 → release；后端给出（有 `InTrailer`、没有响应头）的 `UNAUTHENTICATED`、`UNAVAILABLE`、`RESOURCE_EXHAUSTED`、`ABORTED`、`UNIMPLEMENTED` → release；后端给出的其余 4xx 类与 2xx → complete；`DEADLINE_EXCEEDED`、`CANCELLED`、没有 `InTrailer` 的错误、后端已发出响应头（`*stats.InHeader`）之后的本地失败（如响应超过客户端 4 MiB 接收上限的 `RESOURCE_EXHAUSTED`，对外 429）、后端返回的 `INTERNAL` / `UNKNOWN` / `DATA_LOSS`、调用成功但写给客户端的不是 2xx → mark_unknown。complete 时路由不可回放（含 SECRET 输出字段）、响应体超过 `max_response_bytes`、预算不足都只记「已完成、不可回放」（扣 1 KiB）。
8. **探针补充最终状态码与响应头**：同为 409 的 `ABORTED`（释放）与 `ALREADY_EXISTS`（确定性结果）只能按 gRPC 状态码区分，HTTP 状态码与错误体都不含它。探针在 `*stats.End` 上记录最终状态码，在 `*stats.InHeader` 上记录后端已发出响应头（`OutPayload`、`InTrailer` 之外），改动 T1 的 `service/outbound.go`（见 1.5）。
9. **转发**：已占位的请求以 `context.WithoutCancel(r.Context())` 加原截止时间转发，客户端断开不取消后端；响应先完整缓冲，complete / release / mark_unknown 之后再写回客户端（客户端已断开时写回失败，记录仍已写入）。
10. **指标**：`idempotency_requests{result}`：`acquired`（占位成功）、`replayed`、`in_progress`、`mismatch`、`not_replayable`（重复请求命中「已完成、不可回放」）、`outcome_unknown`（重复请求命中结果未知）、`released`、`unknown`（写入结果未知记录）、`too_large`（响应体超过上限而只记摘要）、`over_quota`、`bytes_over_quota`、`record_failed`、`unavailable`。访问日志的 `idempotency` 字段：进入幂等处理的请求，取值同 `iot_apigw_idempotency_requests_total` 的 `result`；转发的请求取 complete、mark_unknown 或 release 的最终结果，可回放的正常完成为 `acquired`（按租户定位 `over_quota`、`bytes_over_quota` 等结果）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw：替换 T1 的限流与幂等桩；HTTP 链挂 IP 层限流，grpc-gateway 认证之后挂幂等中间件 |
| API / proto | 不改 proto；对外行为新增 429 `RATE_LIMITED`、幂等回放与 409 / 400 语义（设计第 8.4 节已登记） |
| 数据库 / 迁移 | 无；Valkey 键 `iot:rl:apigw:{ip,anon,anon_refresh,tenant,user,app,idem}:*`、`iot:apigw:idem:*`（设计第 7.1 节已登记） |
| 事件契约 | 无 |
| 配置 / 部署 | 只使用 T1 已定义的 `ratelimit.*`、`idempotency.*`；部署接入与本地预算在 T6 |

### 1.5 风险与回滚

- 越界修改（在 2.2 记录）：`internal/service/outbound.go`（T1）的探针增加最终状态码与响应头；`server/backends_test.go`（T1 测试）引用的 `noLimits` 测试替身随桩删除移到 T4 的测试文件。
- 测试共享 Valkey：T1 的装配集成测试共用 0 号库，限流键按客户端 IP（127.0.0.1）累计；默认阈值远高于这些测试的请求量，T4 的用例使用独占逻辑库（`allocDB`）。
- 幂等预算按 GCRA 计量：complete 时若租户级扣费成功而全局级失败，租户级多扣一次（GCRA 不回滚），可接受（与 D9「由粗到细多计一次」同理）。
- 回滚：恢复 `register_limits.go` 的桩与探针，删除 T4 新增文件；Valkey 中的限流键与幂等记录按 TTL 过期。

### 1.6 验证方式

- `services/apigw`：golangci-lint（含 `integration` 标签）、`go test -race -shuffle=on ./...`（biz ≥ 70%）、`go test -race -tags integration ./...`；
- biz 单测：限流维度与阈值选择（匿名类别、代租户目标租户、本人租户、应用 `rate_limit` 与默认值、主体类型非法）；幂等状态机全部分支（三类结果分类、预算耗尽 429、超出字节预算改记不可回放、响应体超限、不可回放路由、owner 失配、记录写入失败、存储失败）；`Idempotency-Key` fuzz；
- data 集成测试：幂等 Lua 的 acquire / complete / mark_unknown / release 与 owner 校验、租期到期；预算 n = 0 查询、耗尽判定与按大小扣费；各限流层的 Valkey 计数与降级；
- service 单测：IP 层 429 与 `Retry-After`、幂等中间件分支（GET、匿名、无键、键非法、回放、冲突、转发与写回、请求体超限）、探针的最终状态码；
- 装配集成测试（第 18 节 T4 验收）：幂等全部分支（含租户预算耗尽 → 429 且未转发、全局预算耗尽、complete 按实际大小扣费、后端超时 → `outcome_unknown`、请求未发出的 `UNAVAILABLE` → 释放、客户端断开后回放）；429 带 `Retry-After`；纪元重置后同一 IP 下 100 个会话完成 401 → 刷新 → 重试、刷新桶用尽时 Login 不受影响（反之亦然）；断言 `idempotency_requests`、`ratelimit_fallbacks` 的计数；
- `make lint`、`make test`、`make test-integration`、`make ci`（含 `cover-diff`）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0043-apigw-ratelimit-idempotency.md` | 本改动记录 |
| 新增 | `services/apigw/internal/biz/ratelimit.go`、`ratelimit_ports.go` | 限流层名与键（`ip`、`anon`、`anon_refresh`、`tenant`、`user`、`app`）、`Limit` 值类型、`RateLimits` 用例（`AllowIP`、`AllowAnonymous`、`AllowPrincipal`，实现 `service.RequestLimiter`）与 `RateLimiter` 端口 |
| 新增 | `services/apigw/internal/biz/idempotency.go`、`idempotency_ports.go` | 键格式、请求摘要（长度前缀、查询串按参数名稳定排序）、记录哈希、`Idempotency` 用例（`Begin`：预算查询 → 占位 → 回放 / 冲突；`Finish`：按 `ClassifyOutcome` complete / release / mark_unknown，complete 先按记录大小扣两级预算；两者都返回计入指标的 `result`，供访问日志使用）、错误与指标结果常量；`IdempotencyStore`、`IdempotencyBudget`、`IdempotencyMetrics` 端口 |
| 新增 | `services/apigw/internal/biz/mock/mock_ratelimit.go`、`mock_idempotency.go` | mockgen 生成 |
| 新增 | `services/apigw/internal/biz/ratelimit_test.go`、`idempotency_test.go` | 表驱动单测（维度与阈值选择、状态机全部分支、结果分类、记录大小）与 `FuzzIdempotencyKey` |
| 新增 | `services/apigw/internal/data/ratelimit.go` | `RateLimits`：每层一个 `NewLayerLimiter`（限流器名 `apigw_<层>`），参数错误返回 `INTERNAL` |
| 新增 | `services/apigw/internal/data/idempotency_valkey.go`、`lua/idempotency.lua` | 幂等记录（单键 Lua：acquire / complete / unknown / release，owner 校验，200ms 上限）与两级预算（`ratelimit.Valkey`，n = 0 查询按剩余量判定，按 KiB 扣减） |
| 新增 | `services/apigw/internal/data/ratelimit_test.go`、`idempotency_valkey_test.go`、`idempotency_valkey_integration_test.go` | 降级与计数、存储不可用、构造校验的单测；Lua 生命周期、租期到期、记录损坏、预算查询与扣减、各层 Valkey 计数的集成测试 |
| 新增 | `services/apigw/internal/service/ratelimit.go`、`ratelimit_test.go` | HTTP 链中的 IP 层限流中间件 |
| 新增 | `services/apigw/internal/service/idempotency.go`、`idempotency_test.go` | 幂等中间件（读请求体、回放、`WithoutCancel` 加原截止时间转发、缓冲响应、按探针组装结果、处理中冲突输出 `Retry-After`、访问日志 `idempotency` 字段）及单测（含经 bufconn 的状态码区分、截止时间、请求未发出、客户端断开；以真实 `biz.Idempotency` 加内存记录验证响应超过客户端接收上限后结果未知、访问日志各结果） |
| 新增 | `services/apigw/server/register_limits_test.go` | `noLimits` 测试替身（原在 T1 桩中，`backends_test.go` 使用） |
| 新增 | `services/apigw/server/register_limits_integration_test.go` | 装配集成测试（第 18 节 T4 验收） |
| 修改 | `services/apigw/server/register_limits.go` | 以真实装配替换 T1 的桩：各限流层、IP 层中间件、幂等用例与中间件 |
| 修改 | `services/apigw/internal/service/outbound.go` | 探针在 `*stats.End` 上记录最终状态码（`Probe.Status`），在 `*stats.InHeader` 上记录后端已发出响应头（`Probe.ResponseHeaderReceived`） |
| 修改 | `docs/design/apigw.md` | D10、§5.5 时序图与 §8.6（含状态图）：判定依据增加 `*stats.InHeader` 与 `*stats.End` 的最终状态码、释放只限后端给出（有 `InTrailer`）的状态、收到响应头之后的本地失败与调用成功但响应不是 2xx 记为结果未知、complete 只计后端给出的 4xx 类、多个 `Idempotency-Key` 头按格式非法、n = 0 查询以剩余量判定、记录字节的估算与扣费顺序；§11：幂等请求的 Valkey 往返次数与操作数；§14：`idempotency_requests` 各结果的含义、访问日志 `idempotency` 字段；§15：探针在 `outbound.go`；§16：结果分类与 `Idempotency-Key` fuzz 在 biz 单测，service 单测为探针记录；§18：T4 文件归属含 `outbound.go` |
| 修改 | `docs/standards/error-codes.md` | ERR-32 改为描述现状 |

### 2.2 与计划的偏差

1. **越界修改 T1 的 `internal/service/outbound.go`**（计划 1.5 已列出）：探针只记录 `OutPayload` 与 `InTrailer` 时，同为 409 的 `ABORTED`（应释放）与 `ALREADY_EXISTS`（确定性结果）无法区分，HTTP 状态码与统一错误体都不含 gRPC 状态码。改为同时在 `*stats.End` 上记录最终状态码，`Probe` 增加 `Status()`；另在 `*stats.InHeader` 上记录后端已发出响应头（`ResponseHeaderReceived()`，见第 3 项）。既有探针单测不变，新增 `TestProbeStatus` 与经 bufconn 的 `TestIdempotencyOutcomes`。设计 D10、§5.5、§8.6（含状态图）、§15、§16、§18 已同步。
2. **`backends_test.go` 未修改**：计划写「随桩删除移到 T4 的测试文件」，实际只把 `noLimits` 类型从 `register_limits.go` 移到同包的 `register_limits_test.go`，T1 的测试文件不需要改动。
3. **结果分类的细化**（设计 D10、§5.5、§8.6 及状态图已同步）：请求已写出但没有 `InTrailer` 的任何失败（不只 `UNAVAILABLE`）都记为结果未知；complete 只计后端给出的 2xx 与 4xx 类状态；后端调用成功但写给客户端的不是 2xx（响应转码失败）记为结果未知。设计初稿中「401、408、429 → release」按 HTTP 状态码判定，而 apigw 本地产生的状态同样会映射到这些码：例如后端已执行并返回了超过客户端 4 MiB 接收上限的响应（后端 grpcx 允许发送 16 MiB），本地 `RESOURCE_EXHAUSTED` 映射为 429，释放后同一键的每次重试都会再执行一次。因此改为只按 gRPC 状态判定：释放只限后端给出（有 `InTrailer`）的 `UNAUTHENTICATED`（以及原有的 `UNAVAILABLE`、`RESOURCE_EXHAUSTED`、`ABORTED`、`UNIMPLEMENTED`），本地产生的（没有 `InTrailer`）记为结果未知；探针另记录 `*stats.InHeader`：后端返回错误状态时只发 trailer，收到响应头之后调用仍以非 OK 结束说明失败发生在本地，同样记为结果未知（408 在 errorx 中没有对应的 gRPC 状态，不再单列）。以上都是「后端可能已执行」的保守方向；回归测试 `TestIdempotencyResponseTooLargeForClient`（第一次 429，同一键重试 409 `outcome_unknown`，后端只执行一次）。
4. **键与 ID 的紧凑形式**：限流键与记录键中的 ID 去掉连字符并转为小写（UUID 即为 32 位小写十六进制），不解析 UUID：令牌与 AK 解析结果中的 ID 都由 iam 生成，T1 的装配测试使用非 UUID 的 ID（如 `t1`），解析失败时拒绝请求只会让这些测试失败而不增加安全性。
5. **记录大小的估算**：设计只写「记录字节」，实现取响应体 + `Content-Type` + 256 字节固定开销（字段名、状态、owner、摘要与状态码）。预算按 GCRA 计量：先扣租户级再扣全局级，全局级不足时租户级已扣部分不退还（设计 §8.6 已同步）。
6. **n = 0 查询的判定**：GCRA 对 n = 0 总是放行，预算是否耗尽以剩余量（不足 1 KiB）判断，`retry_after_ms` 取剩余量恢复到 1 KiB 的等待时长（`ResetAfter − (Burst − 1) × 发射间隔`）。
7. **`idempotency_requests` 各结果的含义**（设计 §14 已同步）：`not_replayable` 计重复请求命中「已完成、不可回放」记录，`too_large` 计响应体超过上限而只记摘要；可回放的正常完成不另计（`acquired` 已计）；complete 时占位已过期或被重新占位（owner 不一致）计 `record_failed`。release 写入失败不计 `record_failed`，只计 `iot_apigw_state_store_errors_total{op="write"}` 并写 ERROR 日志：占位保留到租期结束（期间重复请求得到 `in_progress`），请求不会被重复执行，与 `IotApigwIdempotencyRecordFailed`「重试可能重复执行」的含义不符；release 时 owner 已不一致（租期已到期，没有需要释放的占位）计 `released`。
8. **`Idempotency-Key` 的 fuzz 位置**：设计 §16 原把它列在 service 单测中；键格式是协议常量，由 biz 的 `ValidIdempotencyKey` 判定，fuzz 放在 biz（`FuzzIdempotencyKey`，以正则为参照实现）。设计 §16 已同步（结果分类表驱动与 fuzz 在 biz 单测，service 单测为探针记录），§15 的探针位置改为 `outbound.go`，§18 的 T4 文件归属补上 `outbound.go`。
9. **装配集成测试的环境**：T1 的 `startEnv` 固定注册假 iam 的两个服务，T4 需要可编程的写方法（阻塞、返回指定状态码）、`RefreshToken`、`CreateAccessKey` 与可停止 / 重建的后端，因此在自己的测试文件中实现 `startLimits`（复用 `testConfig`、`newJWKS`、`allocDB`、`newWith`），不改 T1 的测试文件。「纪元重置后同一 IP 下 100 个会话刷新」用 T2 的 `startT2`（真实纪元判定、默认限流额度）验证，为此在 T4 的测试文件中给 T1 的假 iam（`fakeIAM`，同包）补了 `RefreshToken` 的最小实现。
10. **幂等预算的往返次数**：两级预算各一次 EVAL（`ratelimit.Valkey` 只提供单键操作，两个键分属不同 slot，且 §8.6 规定先扣租户级、通过后再扣全局级），预算查询 2 次、扣费 2～4 次。一个转发到后端的幂等请求共 4～8 次串行往返（正常完成 6 次），多于设计初稿 §11 估算的 3 次，§11 已同步。
11. **访问日志的 `idempotency` 字段**：设计初稿只在回放时写入，但 §14 要求按访问日志的 `tenant_id` 与 `idempotency` 定位触发配额的租户，`over_quota`（429，`error_reason` 与普通限流同为 `RATE_LIMITED`）与 `bytes_over_quota`（对外 200）只写在回放时无法区分。改为凡进入幂等处理的请求都写入，取值同 `idempotency_requests` 的 `result`（`Begin`、`Finish` 返回本次计入的结果；同一请求只写一次），设计 §14 已同步。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make test-integration`（仓库根目录，逐模块 `-race -tags integration -coverpkg=./...`） | 退出码 0，全部模块通过；`services/apigw/server` 集成覆盖率 72.8%（`-coverpkg=./...`） |
| `make ci`（lint、docs-lint、test、test-scripts、cover-check、cover-diff、secrets） | 退出码 0；golangci-lint（含 `services/apigw`）0 issues，`lint-tidy` 无差异；docs-lint 145 个文件 0 问题、218 个 Mermaid 图通过；cover-check `services/apigw/internal/biz/` 98.99%（683/690，要求 ≥ 70%）；cover-diff（合并单元与集成测试覆盖率，基线 `main`）96.15%（449/467，要求 ≥ 80%），其中 `idempotency.go`（biz、service）与 `outbound.go` 100%，`register_limits.go` 66.67%（未覆盖的只有构造失败的错误返回），`idempotency_valkey.go` 96.26%；gitleaks 无泄露 |
| `cd services/apigw && golangci-lint run --build-tags integration ./...` | 0 issues |
| `go test ./internal/biz -run '^$' -fuzz FuzzIdempotencyKey -fuzztime 10s` | 约 145 万次执行，无失败 |
| `go test -race -count=200 -run 'TestIdempotencyClientDisconnect$\|TestIdempotencyResponseTooLargeForClient\|TestIdempotencyAccessLog' ./internal/service/` | 通过；以 `-overlay` 把 `detach` 改为不解耦（`base := ctx`）时 `TestIdempotencyClientDisconnect` 10/10 失败（含 `-race`），旧的 HTTP 429 释放规则下 `TestIdempotencyResponseTooLargeForClient` 失败（第二次 429、后端执行两次） |
| `go test -race -count=20 -tags integration -run 'TestIdempotencyClientDisconnect$\|TestIdempotencyOutcomes$\|TestIdempotencyBudget$\|TestAnonymousLimits$' ./server/`；`-count=15 -run 'TestAppRateLimit$'` | 全部通过；同样的 `-overlay` 下 server 层 `TestIdempotencyClientDisconnect` 10/10 失败 |
| `server` 包集成测试的偶发失败（此前一次未定位的失败） | 已复现：CPU 负载高时（apigw 的集成测试与其他模块的集成测试同时运行，或在 `-race` 下连续多次运行 `server` 包），`startT3` 之后的 AK/SK 调用（多为首个调用）偶发得到 503 `UNAVAILABLE`（`ErrStateUnavailable`，状态读取触到 200ms 上限）；在 `TestAccessKeyAuth`、`TestAppRateLimit`、`TestAccessKeyInvalidation` 中出现过。T4 之前的 HEAD（`9d8b090`）在同样条件下同样失败（`TestAccessKeyResolveUnavailable`、`TestAccessKeyResolveFlood` 得到 503），属于 T3 集成测试对负载的敏感，不是 T4 的限流引入的；在门禁条件下（`make test-integration`，逐模块运行）全部通过 |

T4 验收用例与对应测试：

| 验收项 | 测试 |
|---|---|
| 首次 / 回放（原始字节、`Idempotent-Replayed`）/ 摘要不同 / 不同主体互不影响 / GET 与匿名路由忽略 / 键非法 | `TestIdempotencyReplay`、`TestIdempotencyBeginExisting`、`TestIdempotencyBeginRejects` |
| 处理中 409 + `Retry-After: 1`；含 SECRET 字段的路由不可回放且 SK 不写入 Valkey | `TestIdempotencyConflicts` |
| 后端超时 → `outcome_unknown`；后端明确返回 `UNAVAILABLE` 与请求未发出的 `UNAVAILABLE` → 释放；响应超过客户端接收上限（本地 429）→ `outcome_unknown` | `TestIdempotencyOutcomes`（server 与 service 两层）、`TestClassifyOutcome`、`TestIdempotencyResponseTooLargeForClient` |
| 客户端断开后不取消后端，重试得到回放 | `TestIdempotencyClientDisconnect`（server 与 service 两层） |
| 租户预算耗尽 → 429 且未转发、全局预算耗尽、complete 按实际大小扣费 | `TestIdempotencyBudget`、`TestIdempotencyBudgetValkey`、`TestIdempotencyFinish`、`TestIdempotencyRecordKiB` |
| Lua acquire / complete / mark_unknown / release 与 owner 校验、租期到期 | `TestIdempotencyStoreLifecycle` |
| 429 带 `Retry-After`（IP、租户、用户、应用层） | `TestRateLimitLayers`、`TestAppRateLimit`、`TestIPRateLimit` |
| 纪元重置后同一 IP 下 100 个会话完成 401 → 刷新 → 重试；刷新桶用尽时 Login 不受影响（反之亦然） | `TestAnonymousLimits` |
| `idempotency_requests`、`ratelimit_fallbacks` 计数；访问日志 `idempotency` 字段 | 上述各用例与 `TestLimitsValkeyDown`、`TestRateLimitsFallback`、`TestIdempotencyAccessLog`、`TestIdempotencyBeginResults` |

### 2.4 遗留问题与后续事项

- T3 / T4 集成测试中首个 AK/SK 调用对负载敏感（见 2.3）：让 `startT3` 之后的首个 AK 调用等待状态就绪，或对首个调用的 503 重试。由 T3 测试的负责人处理。
- T6：`configs/apigw.yaml` 本地 `idempotency.global_budget` 32 MiB；告警 `IotApigwIdempotencyRecordFailed`、`IotApigwIdempotencyQuotaExceeded`、`IotApigwRateLimitFallback` 与 runbook；Valkey ACL 放行 `iot:apigw:idem:*`、`iot:rl:apigw:*`（设计第 7.1 节已登记）；e2e 的应用级限流 429 + `Retry-After`；`observability.md` 登记指标。
