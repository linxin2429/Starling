# 0011 安全基础库（一）：pkg/authz、pkg/egress、pkg/ratelimit

| 项目 | 内容 |
|---|---|
| 编号 | 0011 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | 设计文档 §5.10、§5.11；0004 §3.5.1「E 安全基础库」；ADR-0017（Valkey）；ADR-0023（自研 GCRA 限流）；[安全规范](standards/security.md) SEC-50～SEC-56、SEC-70；[测试规范](standards/testing.md) TEST-50 |

## 一、计划

### 1.1 背景与目标

0003 在 `pkg/grpcx` 中定义了 `Authorizer` 接口，但没有实现；出站 SSRF 防护（SEC-02 / SEC-70）和限流也还没有公共库。P1 的 apigw、iam、device，以及 P3 的 rule-sink、notify 都依赖这些能力。本次交付 E 安全基础库中的三部分：

1. **`pkg/authz`**：权限码解析与通配匹配、`RoleProvider`、实现 `grpcx.Authorizer` 的授权器、数据范围 `ScopeFilter`、租户校验 `CheckTenant`。
2. **`pkg/egress`**：出站目标策略、防 DNS rebinding 的拨号器、安全 HTTP 客户端、通用 `DialContext`、`ValidateURL`、webhook HMAC 签名。
3. **`pkg/ratelimit`**：Valkey 上的分布式 GCRA 限流、进程内按 key 限流（LRU 淘汰）、统一的 `Result`。

### 1.2 范围

- **做**：
  - 上述三个包及单元测试；授权器与 `grpcx` 服务端拦截器组合的测试；
  - egress 的 SSRF 绕过手法测试（DNS rebinding、重定向到内网、IPv4-mapped IPv6、十进制 / 八进制 / 十六进制 IP、`0.0.0.0`、`[::]`、带凭据的 URL、非 HTTP 协议）；
  - 限流的 Valkey 集成测试（testcontainers，`valkey/valkey:8.1.11`）；
  - `pkg/internal/lru`：授权缓存与本地限流共用的泛型 LRU。
- **不做**：
  - `pkg/crypto`、`pkg/authn`：由并行任务完成；
  - 角色权限的存储与 iam 的 `RoleProvider` 实现（P1 iam）；
  - apigw 的分层限流装配、各服务的 egress 接入（P1 / P3）；
  - 「禁止绕过 egress 直接发起出站请求」的 lint 规则（0004 §3.5.2 第 1 项，另行处理）。

### 1.3 方案要点

**pkg/authz**

- **权限码**：格式为 `{模块}:{资源}:{动作}`（API-120）。每段只允许字母、数字、`_`、`-`。授权模式可以是 `*`（全部），也可以在任意段使用 `*`，例如 `device:*:read`、`device:device:*`。`Set` 把一组模式编译成「精确匹配 map + 通配列表」，判断时先查 map。
- **授权器**（实现 `grpcx.Authorizer`）：

  ```mermaid
  flowchart TD
    A["Authorize(p, perm)"] --> PA{"平台管理员<br/>（用户主体）"}
    PA -->|"是，且未关闭旁路"| ALLOW["允许"]
    PA -->|"否"| T{"主体类型"}
    T -->|"内部服务"| SVC{"令牌带 Scopes"}
    SVC -->|"是"| SM["按 Scopes 匹配"]
    SVC -->|"否"| STRICT{"严格模式"}
    STRICT -->|"否"| ALLOW
    STRICT -->|"是"| DENY["拒绝 PERMISSION_DENIED"]
    T -->|"用户"| R["各角色权限并集"]
    T -->|"应用"| RS["角色权限并集 ∩ Scopes"]
    T -->|"设备 / 未知"| DENY
    R & RS & SM --> M{"匹配"}
    M -->|"是"| ALLOW
    M -->|"否"| DENY
  ```

  - 角色权限经 `RoleProvider.RolePermissions(ctx, tenantID, role)` 加载，返回权限码与租户当前的权限版本。
  - 缓存 key 为「租户 + 角色 + 令牌中的 perm_ver」，带 TTL 与容量上限（LRU），并发加载用 singleflight 合并。加载使用脱离调用方取消信号的独立超时，每个调用方按自己的 ctx 等待。
  - 版本一致性（fail closed）：
    - 按租户记录观测到的最大权限版本（来自加载到的 `Grant.Version` 与 `ObserveVersion`，只增不减）。令牌 perm_ver 小于该版本时，无论缓存是否命中，都直接返回 `UNAUTHENTICATED`（`ErrStalePermission`），且不再访问提供方；
    - 加载时提供方版本大于 perm_ver：同样返回 `ErrStalePermission`，并记录该版本；
    - 提供方版本小于 perm_ver：权限数据尚未同步，返回可重试的 `UNAVAILABLE`，不写缓存；
    - 令牌未携带版本（perm_ver 为 0）时不比较，仅依赖 TTL。
  - 提供 `ObserveVersion(tenantID, version)` / `Invalidate(tenantID)` / `Purge()`，供权限变更事件主动推进版本、清理缓存。
  - **SEC-40 的前提**：单个副本只有观测到新版本后才能拒绝旧令牌。要做到「权限变更后旧令牌立即失效」，P1 必须让每个副本订阅 iam 的权限变更事件，并调用 `ObserveVersion`（事件带新版本时）或 `Invalidate`；否则旧令牌在该副本上最长沿用旧权限一个缓存 TTL（默认 5 分钟）。
  - 指标：`iot_authz_decisions_total{result}`、`iot_authz_cache_requests_total{result}`。
- **数据范围**：`NewScopeFilter(p)` 按主体的 DataScope 生成过滤条件（全部 / 本部门及下级 / 本部门 / 本人 / 自定义）。平台管理员与内部服务不受限；未指定范围时什么都看不到（fail closed）。`ScopeFilter.Allows(Resource)` 用于对象级校验（BOLA），data 层据其字段生成 SQL 条件。
- **租户校验**：`CheckTenant(p, tenantID)`。主体租户与请求租户不一致时返回 `TENANT_MISMATCH`（PERMISSION_DENIED）；平台管理员未指定目标租户时视为平台级操作，允许通过（SEC-51）。

**pkg/egress**

- **目标策略 `Policy`**：
  - 默认禁止的地址：
    - IPv4：`0.0.0.0/8`、私网（`10/8`、`172.16/12`、`192.168/16`）、回环、链路本地（含 `169.254.169.254` 等云元数据地址）、CGNAT `100.64/10`（含阿里云元数据 `100.100.100.200`）、IETF 保留与文档网段、基准测试网段、组播、`240/4`、广播，以及 Azure 的 `168.63.129.16`；
    - IPv6：默认只允许全球单播 `2000::/3`，其余（未指定地址、回环、IPv4-compatible、IPv4-translated `::ffff:0:0:0/96`、ULA `fc00::/7`、链路本地、站点本地、组播及 `::/8` 中的其他保留空间）一律禁止；`2000::/3` 内再禁止 NAT64、Teredo、6to4、文档网段等特殊用途网段。
  - 硬禁止：云元数据与平台虚拟地址（`169.254.169.254`、`169.254.170.2`、`169.254.0.23`、`100.100.100.200`、`192.0.0.192`、`168.63.129.16`、`fd00:ec2::254`）不能被 `AllowCIDRs` 放行，只有 `DenyCIDRs` 可以追加；`AllowCIDRs` 中的 `/0` 网段视为误配置而拒绝。
  - IPv4-mapped IPv6 先还原为 IPv4 再判断；IPv6 zone 先去掉再判断。
  - 名单：可配置 `DenyCIDRs` / `AllowCIDRs`（禁止优先），以及 `DenyHosts` / `AllowHosts`（支持 `*.example.com`；`AllowHosts` 非空时进入白名单模式）和端口白名单。`localhost` 与 `*.localhost` 一律禁止。
- **URL 校验**（`ValidateURL`，配置期与每一跳请求都会执行）：
  - 只允许 http / https；
  - 拒绝带用户名 / 口令的 URL；
  - 拒绝十进制、八进制、十六进制、省略段等非规范的 IPv4 写法（这类写法在不同解析器中含义不一致，统一拒绝）；
  - 字面 IP 按策略判断；配置期校验还会解析域名，任一结果被禁止即拒绝。
- **拨号**：
  - `Dialer` 用可注入的 `Resolver` 解析域名，只连接被策略允许的 IP；
  - `net.Dialer.ControlContext` 再按实际连接的 IP 与端口校验一次。校验发生在建立连接的那一刻，因此 DNS rebinding 无效；
  - 同一个 `Dialer.DialContext` 也供 Kafka / MQTT / AMQP / DB 等 TCP 类 sink 使用。
- **HTTP 客户端**：

  ```mermaid
  sequenceDiagram
    participant C as 调用方
    participant E as egress.Client
    participant RT as 校验 RoundTripper
    participant D as Dialer（Control 校验实际 IP）
    participant X as 外部地址
    C->>E: Do / Send
    E->>RT: 请求（每一跳）
    RT->>RT: 协议、凭据、主机名单、端口、字面 IP
    RT->>D: 建立连接
    D->>D: 解析域名，过滤被禁止的 IP
    D->>X: 连接（Control 再次校验）
    X-->>E: 3xx
    E->>E: CheckRedirect：次数上限
    E->>RT: 下一跳，重新校验
    X-->>E: 2xx
    E-->>C: 响应体按上限截断即报错
  ```

  - 总超时、拨号、TLS 握手、响应头超时均可配置；
  - 响应体超过上限时返回 `ErrResponseTooLarge`，不会静默截断；
  - 支持固定的出站代理：连接代理本身视为可信，目标地址在 RoundTripper 中按 URL 校验（含 DNS 预解析）；
  - 不传播 baggage 与内部主体令牌（OBS-33、SEC-70）；每一跳自建客户端 span，只记录 method、scheme、`server.address`、`server.port`、状态码与低基数的 `error.type`，不记录路径和查询参数（webhook 令牌常在其中，LOG-50、SEC-121）；错误信息中的 URL 只保留 `scheme://host`；
  - 指标：`iot_egress_requests_total{result}`、`iot_egress_blocked_total{reason}`（OBS 规范已登记）。
- **webhook 签名**：
  - 请求头 `X-Iot-Signature: t=<unix 秒>,v1=<hex(HMAC-SHA256(secret, "<t>.<body>"))>`，并带 `X-Iot-Message-Id`；
  - `VerifySignature` 校验时间窗，支持多个 `v1`（便于密钥轮换），比较使用常量时间。

**pkg/ratelimit**

- 统一接口：`Limiter.AllowN(ctx, key, Limit, n) (Result, error)`。`Limit` 为 `{Rate, Burst, Period}`；`Result{Allowed, Remaining, RetryAfter, ResetAfter}`；`Result.Err()` 在被限流时返回 `RATE_LIMITED`（RESOURCE_EXHAUSTED），带 `retry_after_ms` 元数据。
- **分布式**：基于 go-redis v9 的 `redis.UniversalClient`（单节点、Sentinel、Cluster 通用），不依赖并行开发的 `pkg/cache`。GCRA 算法以 Lua 脚本在 Valkey 上原子执行；时间取 Valkey 服务端 `TIME`，避免实例间时钟偏差；key 前缀可配置，以适配按服务划分的 ACL。
- **本地**：按 key 维护 `x/time/rate.Limiter`，用 LRU 限制 key 数量；时间来自注入的 `clock.Clock`。
- **降级**：`Fallback(primary, secondary)` 在分布式限流出错时退回本地限流，避免 Valkey 故障导致入口全部不可用。

**依赖评审（DEP-10）**

| 依赖 | 版本 | 用途 | 许可证 | 维护状态 | 备选方案 | 引入的模块 |
|---|---|---|---|---|---|---|
| `github.com/redis/go-redis/v9` | v9.23.0 | Valkey 客户端接口（ADR-0017 已选定） | BSD-2-Clause | 活跃，最近发布 2026-10-05 | valkey-go（与 ADR-0017 不一致） | `pkg` |
| `golang.org/x/time` | v0.16.0 | 本地令牌桶 `rate.Limiter` | BSD-3-Clause | Go 官方扩展库，最近发布 2026-08-19 | 自研令牌桶 | `pkg` |
| `github.com/testcontainers/testcontainers-go` 及 `modules/valkey` | v0.45.0 | 集成测试启动 Valkey | MIT | 活跃，最近发布 2026-11-05 | 手写 docker 调用 | `pkg`（仅测试辅助） |

- **关于 `go-redis/redis_rate`**：规格建议使用它的 v10。核实结果如下：
  - 仓库未归档，但最近一次发布（v10.0.1）和最近一次代码提交都在 2023-04；
  - 此后只有 renovate 机器人的分支和未合并的 PR；FIPS 相关的 PR（2026-05）也无人处理。
  - 这不满足依赖管理规范「最近 12 个月内有发布或提交」的要求（依赖评审清单），因此不引入。
  - 改为在 `pkg/ratelimit` 中自行实现 GCRA 的 Lua 脚本，算法与 redis_rate 等价（约 40 行），并用 Valkey 集成测试验证。
- **LRU**：自研 `pkg/internal/lru`（`container/list` + map，约 100 行），不引入 hashicorp/golang-lru（MPL-2.0，有条件允许）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无现有服务受影响；P1 起 apigw / iam / 各服务装配 `authz.Authorizer`，P3 起 rule-sink / notify 使用 egress |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 新增配置结构 `egress.Config`、`egress.PolicyConfig`（koanf 标签），由使用方嵌入自己的配置 |

### 1.5 风险与回滚

- **风险**：
  - egress 默认策略过严，可能误拦合法的私有部署目标。
    - 应对：通过 `AllowCIDRs` 显式放行，并在文档中说明。
  - 自研 GCRA 脚本存在正确性风险。
    - 应对：用集成测试覆盖突发量、匀速恢复、按 n 扣减、重置时间与多 key 隔离。
  - 经出站代理访问时，SEC-70「按实际连接 IP 校验」退化为「发送前按本地预解析结果校验」：真正的连接由代理再解析一次，DNS rebinding 在这条路径上仍有 TOCTOU 窗口。
    - 应对：启用代理时，代理自身必须配置等价的出站 ACL（禁止内网、元数据等地址），或由 NetworkPolicy / 出口防火墙兜底（SEC-71）；`Config.ProxyURL` 的文档注释已写明。
  - 授权缓存与权限版本：未订阅权限变更事件的副本，在观测到新版本之前仍按缓存放行旧令牌（最长一个缓存 TTL）。
    - 应对：P1 装配授权器时，每个副本订阅 iam 权限变更事件并调用 `ObserveVersion` / `Invalidate`（见 2.4）。
- **回滚**：本次只有新增的包，删除即可回滚。

### 1.6 验证方式

- `make ci`：lint、docs-lint、`-race` 单测、覆盖率门禁（pkg ≥ 80%）、gitleaks。
- `cd pkg && go test -race -count=1 -tags integration ./ratelimit/...`：Valkey 集成测试。
- 手工核对 TEST-50 列出的 SSRF 场景都有对应用例。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/authz/permission.go` | 包文档；`Permission` / `Parse`、`Pattern` / `ParsePattern`（任意段可为 `*`，单独的 `*` 表示全部）、`Set`（精确 map + 通配列表，非法模式 fail closed） |
| 新增 | `pkg/authz/authorizer.go` | `Grant`、`RoleProvider` / `RoleProviderFunc`；`Authorizer`（实现 `grpcx.Authorizer`）：平台管理员旁路、用户角色并集、应用「角色 ∩ Scopes」、内部服务按 Scopes（可选严格模式）、设备拒绝；按「租户 + 角色 + perm_ver」的 LRU + TTL 缓存与 singleflight；版本校验（`ErrStalePermission` / `ErrPermissionNotSynced`）；按租户记录最大权限版本，旧令牌命中缓存也拒绝；`ObserveVersion` / `Invalidate` / `Purge`；singleflight 加载使用独立超时（`WithLoadTimeout`），调用方按自己的 ctx 等待；指标 `iot_authz_*` |
| 新增 | `pkg/authz/scope.go` | `ScopeFilter` / `Resource` / `NewScopeFilter` / `ScopeFilterFrom` / `MatchesNothing` / `Allows`；`CheckTenant` / `CheckTenantContext`（`TENANT_MISMATCH`）/ `TenantFrom` |
| 新增 | `pkg/authz/*_test.go` | 权限码表驱动测试与 `FuzzParse`；授权器按主体类型、缓存与版本（含旧令牌命中缓存时被拒、`ObserveVersion`）、提供方错误、singleflight（屏障确认 n 个调用方都已加入后断言只加载一次）、调用方取消 / 超时、加载超时、失效、指标的测试；数据范围与租户校验测试；与 `grpcx` 服务端拦截器组合的端到端测试（bufconn + `EchoService`） |
| 新增 | `pkg/egress/policy.go` | 包文档；`BlockReason` / `BlockedError` / `ErrBlocked` / `ReasonOf`；`PolicyConfig` / `Policy`（默认禁止网段、IPv6 只放行 `2000::/3`、不可被放行的元数据硬禁止列表、Allow / Deny CIDR、主机名单、端口白名单、localhost、非规范 IPv4 识别） |
| 新增 | `pkg/egress/url.go` | `Resolver` 接口；`Policy.CheckURL`（静态校验）、`Policy.ValidateURL` 与包级 `ValidateURL`（配置期校验，失败返回 INVALID_ARGUMENT + `egress_reason`）；`stripURLError` / `redactURL`（错误中不含原始 URL，只保留 `scheme://host`） |
| 新增 | `pkg/egress/dialer.go` | `Option`（解析器 / 指标 / 时钟 / 拨号超时 / TracerProvider）；`Dialer.DialContext`（只连接被允许的 IP，`ControlContext` 按实际地址再校验）；`Metrics`（`iot_egress_requests_total`、`iot_egress_blocked_total`） |
| 新增 | `pkg/egress/client.go` | `Config`（koanf 标签）/ `DefaultConfig` / `Validate`；`Client`（`Do`、`Send`、`HTTPClient`、`Dialer`、`Policy`、`ValidateURL`）；逐跳校验的 RoundTripper（清理 Baggage / X-Iot-Principal / traceparent，响应体上限）；重定向次数限制；可信代理（文档写明经代理时的 rebinding 限制）；每一跳自建客户端 span（不含路径与查询参数）、不注入传播头 |
| 新增 | `pkg/egress/sign.go` | `Sign` / `VerifySignature`（`t=…,v1=…`，HMAC-SHA256，时间窗、多 `v1` 轮换、常量时间比较） |
| 新增 | `pkg/egress/*_test.go` | 默认禁止地址全集、名单与端口、45 种 URL 绕过写法、`FuzzValidateURL`；拨号器拦截、只连允许地址、Control 校验实际地址；DNS rebinding；重定向到内网 / 元数据 / localhost / 非规范 IP / 非 HTTP 协议；重定向次数；响应体上限（定长与分块）；超时；代理；签名；指标；错误信息与 span 属性不泄露路径和查询参数中的令牌（`tracetest.SpanRecorder`）；元数据地址不可被放行；IPv4-translated 与 `::/8` 保留地址 |
| 新增 | `pkg/ratelimit/ratelimit.go` | 包文档；`Limit`（`PerSecond` / `PerMinute` / `PerHour` / `Validate`）、`Result`（`Err()` 返回 `RATE_LIMITED` + `retry_after_ms`）、`Limiter`、`Allow`、`Fallback` |
| 新增 | `pkg/ratelimit/valkey.go` | `Valkey`：GCRA Lua 脚本（服务端 `TIME`、PX 过期、n = 0 只查询），key 前缀可配置 |
| 新增 | `pkg/ratelimit/local.go` | `Local`：按 key 的 `x/time/rate` 令牌桶 + LRU，注入时钟，规则变更时就地调整 |
| 新增 | `pkg/ratelimit/metrics.go` | `Metrics` / `Instrument`（`iot_ratelimit_requests_total{limiter,result}`） |
| 新增 | `pkg/ratelimit/ratelimit_test.go`、`valkey_integration_test.go` | 单测（Fake 时钟驱动的场景表、并发、降级、参数错误、脚本返回值解析、指标）；Valkey 集成测试（突发与拒绝、按 n 扣减与只查询、TTL、按速率恢复与 key 过期、4 个实例并发共享配额、`SCRIPT FLUSH` 后自动重载） |
| 新增 | `pkg/internal/lru/lru.go`、`lru_test.go` | 并发安全的泛型 LRU（可选 TTL、`GetOrAdd`、`RemoveFunc`） |
| 新增 | `pkg/testutil/doc.go`、`valkey.go` | `ValkeyImage` 常量；`StartValkey` / `NewValkeyClient`（`//go:build integration`） |
| 修改 | `pkg/go.mod`、`pkg/go.sum`、`go.work.sum` | 新增依赖见 2.2；`make tidy` 同步 |
| 新增 | `docs/adr/0023-ratelimit-self-implemented-gcra.md` | ADR-0023（提议）：分布式限流采用自研 GCRA Lua 脚本，部分取代 ADR-0017 落地约定第 2 条中的 redis_rate v10 |
| 修改 | `docs/adr/README.md` | 登记 ADR-0023 及其与 ADR-0017 的取代关系；下一个可用编号改为 0024（0019～0022 已预留给 P0 技术验证） |
| 修改 | `docs/standards/observability.md` | 业务指标表登记 `iot_authz_*`、`iot_ratelimit_requests_total` |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加本次条目 |

**新增依赖（DEP-10，均已核实）**

| 依赖 | 版本 | 许可证 | 维护状态 | 用途 |
|---|---|---|---|---|
| `github.com/redis/go-redis/v9` | v9.23.0（2026-10-05） | BSD-2-Clause | 活跃 | `redis.UniversalClient`、`redis.NewScript` |
| `golang.org/x/time` | v0.16.0（2026-08-19） | BSD-3-Clause | Go 官方 | `rate.Limiter` |
| `github.com/testcontainers/testcontainers-go`、`.../modules/valkey` | v0.45.0（2026-11-05） | MIT | 活跃 | 仅 `pkg/testutil`（integration 构建标签）；其传递依赖 logrus 只是间接依赖，不被本仓库代码引用 |

`make license-check`（go-licenses，禁止 forbidden / restricted）通过。

### 2.2 与计划的偏差

- 无功能偏差。计划中已说明不引入 `go-redis/redis_rate`：其最近一次发布与提交都在 2023-04，不满足依赖管理规范的维护要求。因此改用自研 GCRA Lua 脚本，语义与 redis_rate 一致（另外支持 n = 0 只查询），并由集成测试覆盖。
- ADR-0017 的「决策」部分写有「限流使用 redis_rate v10」，与本实现不一致。按 AGENTS.md §2.2 新增 ADR-0023「分布式限流采用自研 GCRA Lua 脚本」，部分取代 ADR-0017 的这一项（ADR-0017 正文不改，仍为「已接受」）。编号说明：0004 §3.5.1 把 ADR-0019 留给 C（pkg/tdx），0020～0022 留给技术验证①②③，因此本任务使用 0023；若合并时与其他并行任务冲突，由合并方顺延编号并同步本记录与索引。ADR-0023 状态为「提议」，待仓库所有者评审后改为「已接受」。
- 评审后修复（同一提交内）：
  - **authz 版本校验**：原实现只在缓存未命中时比较版本，持旧令牌的用户在缓存 TTL 内仍按旧权限放行，与 SEC-40 的说法不符。改为按租户记录观测到的最大版本，命中缓存前先比较；新增 `ObserveVersion`；`Invalidate` 不清版本记录（避免并发加载回填后旧令牌重新生效），`Purge` 清空全部。同时在文档注释与本记录中写明：满足 SEC-40 需要每个副本订阅权限变更事件。
  - **authz singleflight**：原实现用首个调用方的 ctx 加载，首个调用方取消会让合并进来的请求都得到 UNAVAILABLE，调用方自身的取消 / 超时也被包装成 UNAVAILABLE。改为 `DoChan` + `context.WithoutCancel` + 独立加载超时（`WithLoadTimeout`，默认 3s），调用方取消 / 超时按 `errorx.From` 返回 CANCELED / DEADLINE_EXCEEDED。`TestSingleflight` 改为屏障确认 n 个调用方都已加入后断言提供方只被调用一次。
  - **egress 追踪泄露**：otelhttp v0.72 会把含查询参数与路径的完整 URL 写入 `url.full`。改为不用 otelhttp，在逐跳 RoundTripper 中自建客户端 span，只写低敏属性；新增 `WithTracerProvider`。
  - **egress 错误泄露**：`url.Parse` / `http.NewRequestWithContext` / 代理地址的解析错误不再带原始 URL；`redactURL` 只保留 `scheme://host`（Slack、飞书等 webhook 的令牌在路径中）。
  - **egress 地址策略**：补上 IPv4-translated `::ffff:0:0:0/96`；IPv6 默认只放行 `2000::/3`；云元数据地址改为不可被 `AllowCIDRs` 放行的硬禁止列表；拒绝 `/0` 的 `AllowCIDRs`。
  - **代理路径的 rebinding 限制**：在 `Config.ProxyURL` 文档注释与 1.5「风险与回滚」中写明，经代理时防 rebinding 依赖代理侧 ACL 或 NetworkPolicy（SEC-71）。
- 新增 `pkg/testutil`：按 TEST-06 / TEST-25，镜像版本与容器辅助函数集中放在 testutil 中。计划中未单独列出这一项。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make tools` | 成功 |
| `make tidy`、`make fmt` | 成功，无额外改动 |
| `make ci`（lint、docs-lint、`-race -shuffle` 单测、cover-check、gitleaks） | 全部通过：golangci-lint 0 issues；62 个 Mermaid 图渲染通过；pkg 覆盖率 96.20%（authz 100%、egress 98.1%、ratelimit 99.1%、internal/lru 100%）；gitleaks no leaks found |
| `cd pkg && go test -race -count=1 -tags integration ./...` | 全部通过；ratelimit 的 Valkey 集成测试用 testcontainers 启动 `valkey/valkey:8.1.11`（随机端口），6 个用例通过 |
| `go test -fuzz FuzzParse -fuzztime 20s ./authz/` | 约 138 万次执行，无失败 |
| `go test -fuzz FuzzValidateURL -fuzztime 30s ./egress/` | 约 337 万次执行，无失败 |
| `make license-check` | 通过 |
| 评审修复后：`make tidy`、`make fmt` | 成功，go.mod / go.sum 无变化 |
| 评审修复后：`make ci` | 全部通过：golangci-lint 0 issues；62 个 Mermaid 图渲染通过；pkg 覆盖率 96.14%（authz 100%、egress 97.3%、ratelimit 99.1%、internal/lru 100%）；gitleaks no leaks found |
| 评审修复后：`cd pkg && go test -race -count=1 -tags integration ./...` | 全部通过；ratelimit 的 7 个 Valkey 集成用例通过（testcontainers，随机端口） |
| 评审修复后：`go test -fuzz FuzzValidateURL -fuzztime 20s ./egress/`、`go test -fuzz FuzzParse -fuzztime 10s ./authz/` | 约 191 万次 / 数十万次执行，无失败 |
| `make vuln` | 未能执行：访问 vuln.go.dev 返回 EOF（网络原因）；该目标不在 `make ci` 中 |
| `scripts/check-change-record.sh --staged`、commitlint | 通过 |

### 2.4 遗留问题与后续事项

1. **ADR-0023 评审**：状态为「提议」，待仓库所有者评审后改为「已接受」；合并时如与其他并行任务的 ADR 编号冲突，顺延编号。
2. **授权缓存与权限变更事件（SEC-40）**：P1 装配 `authz.Authorizer` 时，每个副本都要订阅 iam 的权限变更事件，事件带新版本时调用 `ObserveVersion(tenantID, version)`，否则调用 `Invalidate(tenantID)`。未订阅的副本在观测到新版本前最长按旧权限放行一个缓存 TTL。
3. **与并行任务 B（pkg/cache）的合并**：
   - 两边都可能新增 `pkg/testutil` 与 `ValkeyImage` 常量，合并时需要去重；
   - 本库只依赖 `redis.UniversalClient`，不需要改代码，由 `pkg/cache` 创建的客户端可以直接传入。
4. **service 主体的授权**：
   - 默认情况下，未携带 Scopes 的内部服务主体会被放行；
   - pkg/authn（并行任务）签发服务令牌时，如果带上 Scopes，就会自动按 Scopes 判定；
   - 生产环境是否启用 `WithStrictServiceScopes`，在 P1 各服务装配时确定。
5. **权限版本的语义**：本库按「租户级 perm_ver」实现（与 `Grant.Version` 同源）。P1 iam 实现 `RoleProvider` 时须保持一致：
   - 角色权限变更时递增租户的版本；
   - 签发令牌时写入当前版本。
6. **egress 的接入**：
   - P3 rule-sink / notify 接入时，按租户 × 目标隔离连接池（ADR-0016）；
   - 出站代理与 NetworkPolicy（SEC-71）随部署落地；
   - 「禁止绕过 egress」的 lint 规则仍是 0004 §3.5.2 第 1 项。
7. **go-redis 的脚本机制**：`redis.Script` 在客户端计算 SHA-1（EVALSHA）。如果将来启用 Go FIPS 140-3 严格模式，需要评估影响（上游 redis_rate 存在同类问题）。
8. **`make vuln`**：网络恢复后补跑一次。
