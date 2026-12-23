---
status: 已接受
date: 2026-12-22
decision-makers: 仓库所有者 + 架构组
---

# ADR-0023 分布式限流采用自研 GCRA Lua 脚本，不引入 redis_rate

## 背景与问题

ADR-0017「落地约定」第 2 条写明「限流使用 redis_rate v10」。P0 实现 `pkg/ratelimit`（改动记录 0011）时核实了 `github.com/go-redis/redis_rate/v10` 的维护状态：

- 最新版本 v10.0.1 发布于 2023-04-02（`go list -m -json github.com/go-redis/redis_rate/v10@latest` 确认），之后没有新的发布，也没有合入的代码提交；
- 仓库没有归档，但后续只有依赖机器人的分支和无人处理的 PR，FIPS 相关问题同样没有回应。

依赖管理规范要求第三方依赖「最近 12 个月内有发布或提交」，AGENTS.md §5 也禁止引入无人维护的库。redis_rate 的核心只是一段约 40 行的 GCRA Lua 脚本，加上 go-redis 的脚本调用。

**本 ADR 部分取代 ADR-0017**：只替换「落地约定」第 2 条中「限流使用 redis_rate v10」这一项。ADR-0017 的其余决策（Valkey 8、go-redis v9 `UniversalClient`、otter v2、key 归属与 ACL、Cluster 纪律等）不变，ADR-0017 仍为「已接受」。

问题：分布式限流在 Valkey 上用什么实现？

## 决策驱动因素

- 依赖维护状态：不引入停止维护的库。
- 正确性：多实例共享配额，原子执行，不受实例间时钟偏差影响。
- 兼容性：只用 Valkey 8 核心命令与 Lua，单节点、Sentinel、Cluster 通用（ADR-0017 第 4、5 条）。
- 可测试性：可以用 Valkey 容器做集成测试。
- 维护成本：代码量小，团队能够完全掌握。

## 备选方案

- 自研 GCRA Lua 脚本（基于 go-redis v9 `redis.Script`）
- 继续使用 redis_rate v10
- fork redis_rate 到 `third_party/` 自行维护
- 换用其他限流库（例如 ulule/limiter、sethvargo/go-limiter）

## 决策结果

选择：「自研 GCRA Lua 脚本」，因为它满足全部驱动因素：算法与 redis_rate 等价，代码量约 40 行，分布式限流除 ADR-0017 已选定的 go-redis v9 外不需要其他第三方依赖，并由 Valkey 集成测试覆盖。

落地约定：

1. **实现位置**：`pkg/ratelimit.Valkey`，依赖 go-redis v9 的 `redis.UniversalClient`，脚本经 `redis.Script` 以 EVALSHA 执行，脚本缓存被清空时自动回退为 EVAL。
2. **算法**：GCRA，只保存一个值 TAT（理论到达时间）；时间取 Valkey 服务端 `TIME`；key 带 PX 过期，过期时间等于配额恢复所需的时间。
3. **语义**：`AllowN(ctx, key, Limit{Rate, Burst, Period}, n)` 返回统一的 `Result{Allowed, Remaining, RetryAfter, ResetAfter}`；n = 0 只查询不扣减。
4. **key 与 ACL**：每个服务必须用 `ratelimit.WithKeyPrefix` 把前缀设为 `iot:rl:<服务名>:`（例如 `iot:rl:iam:`、`iot:rl:apigw:`），其 Valkey ACL 用户在 `iot:rl:` 之下只授权这一前缀（ADR-0017 第 3 条、总体设计 §5.5）。库的默认前缀 `iot:rl:` 没有授权给任何服务的 ACL 用户，服务不得直接使用。前缀之后的 key 由使用方组织，并在其设计文档中登记。每次判定只访问一个 key，天然满足 Cluster 同槽要求。
5. **Valkey 故障时的行为**：使用 `ratelimit.Valkey` 时，由使用方按用途选择下列一种方式，并写入其设计文档。两种方式都必须给单次 Valkey 判定设置时间上限，超时按 Valkey 故障处理。
   - 故障时仍需继续服务的限流（例如 apigw 的分层限流、iam 的认证限流）使用 `ratelimit.Fallback(primary, secondary, onError)`：改用进程内限流 `ratelimit.Local`（`x/time/rate` + LRU，每个副本独立计数），降级次数计入指标；参数错误（`INVALID_ARGUMENT`）直接返回，不降级。
   - 无法判定时必须拒绝的用途（例如 apigw 幂等记录的字节预算）直接使用 `ratelimit.Valkey`，不组合 `Fallback`，故障按依赖不可用返回错误。

   只需按副本计数的限流可以直接使用 `ratelimit.Local`，不受本条约束。

### 影响

**正面**

- 不依赖停止维护的库；分布式限流只使用 ADR-0017 已选定的 go-redis v9。进程内限流另使用 `golang.org/x/time/rate`（BSD-3-Clause，Go 官方扩展库，依赖评审见改动记录 0011）。
- 实现可读、可审计，可以按平台需要扩展（例如 n = 0 只查询、指标装饰器）。

**负面**

- 算法正确性由本仓库负责。缓解：集成测试覆盖突发、拒绝、按 n 扣减、只查询、TTL、按速率恢复、多实例并发共享配额、`SCRIPT FLUSH` 后重载。
- `redis.Script` 在客户端用 SHA-1 计算脚本摘要。若将来启用 Go FIPS 140-3 严格模式，需要评估影响（redis_rate 存在同样的问题）。

### 确认方式

- `pkg/ratelimit` 的单元测试与 `//go:build integration` 的 Valkey 集成测试（testcontainers）。
- 评审检查：限流只经 `pkg/ratelimit`，不直接引入其他限流库。

### 复审条件

- redis_rate 恢复维护，或出现维护活跃、许可证合规、功能等价的社区实现。
- 压测表明脚本成为 Valkey 的瓶颈。

## 各方案优缺点

### 自研 GCRA Lua 脚本（选中）

- 优点：分布式限流无新增依赖；代码量小；与 redis_rate 等价；可扩展。
- 缺点：需要自行保证正确性（由集成测试覆盖）。

### 继续使用 redis_rate v10

- 优点：社区实现，使用者多。
- 缺点：自 2023-04 起没有发布和提交，不满足依赖维护要求。
- 否决理由：违反依赖管理规范。

### fork redis_rate 到 third_party/

- 优点：保留上游代码与历史。
- 缺点：fork 的维护成本与自研相当，还要处理上游的 go.mod 与依赖版本。
- 否决理由：没有比自研更多的收益。

### 其他限流库

- 优点：部分库功能更多（例如多种算法、多种存储）。
- 缺点：引入更大的依赖面；需要逐个核实维护状态、许可证和 Valkey 兼容性；GCRA 的单值存储已经满足需求。
- 否决理由：收益不足以抵消依赖成本。

## 相关链接

- 被部分取代：[ADR-0017 选用 Valkey 替代 Redis](0017-valkey-instead-of-redis.md)「落地约定」第 2 条
- 设计文档：[总体设计](../architecture/platform-design.md) §5.5
- 规范：[依赖管理规范](../standards/dependency-management.md)
- 改动记录：[0011 安全基础库（一）：pkg/authz、pkg/egress、pkg/ratelimit](../0011-pkg-authz-egress-ratelimit.md)、[0109 接受 P2 依赖的五份 ADR](../0109-p2-dependent-adr-acceptance.md)
