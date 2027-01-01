# 0379 收窄大范围聚合对跨租户查询隔离的干扰

| 项目 | 内容 |
|---|---|
| 编号 | 0379 |
| 日期 | 2027-01-01 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [data 设计](design/data.md) G7、§6.6、§6.7，[TDengine 规范](standards/database-tdengine.md) TD-40、TD-42、TD-47，[0243](0243-p2-merge-open-verification.md) A1 |

## 一、计划

### 1.1 背景与目标

0240 / 0243 的 `p2-baseline` 压测（10 万设备、1 万条/秒、2 副本 `data-api`、1 个 `tdengine-reader-adapter` `GOMAXPROCS=2`）中，另一租户满载执行最大范围聚合（100 台设备 × 10 属性 × 10 函数 × 21 天）时，被观测租户的单设备原始数据查询 P99 从 106.9 ms 增至 133.2 ms（+26.3 ms / +25%），未达到 G7 低于 20% 的目标。在当前代码上核实，以下四处因素叠加放大了抢占：

1. **重聚合单租户并发与副本级隔离不足**：`devicesPerSlot = 25` 使 100 台设备聚合折算 4 个名额，且 `Executor.RunCost` 将 `cost` 截断为 `min(cost, e.parallel)`（4），允许单租户每副本并行执行 2 条 100 台设备聚合（2 副本合计 4 条），持续打满 `taosd` 与 `taosAdapter`；同时缺乏跨租户的副本级重聚合通道上限。
2. **被限流请求空耗下游控制面**：`Aggregate()` 先调用 `Visibility.Resolve`（100 台设备经 gRPC 查 `device` 与 PG `iot_device`）和 `AggregateModels.CheckAggregate`（PG `iot_data` RLS 事务），最后才进入 `Executor` 校验名额；压力下约 12～14 个即将返回 `RATE_LIMITED` 的并发工作协程持续冲击 `device` 与 PG。
3. **查询连接池空闲上限偏小**：`data-api` 将 `MaxOpenConns` 提到 32（writer 24），但 `MaxIdleConns` 沿用默认值 4，高并发与超时下反复重建 WebSocket 连接。
4. **单设备交互聚合走超级表**：单设备非导出 `Aggregate` 仍查询超级表 `prop_<pid>` 并执行 `PARTITION BY tbname`（`Data Exchange 2:1`），而非直接扫描设备子表 `p_<dev>`。

目标是降低大范围聚合对 `taosd`、`taosAdapter` 及控制面共享依赖的抢占，提升轻查询与跨租户查询隔离性，并以相同负载的真实 TDengine 对比验证成效；全栈双机 `TestDataLoad` 达标确认前保持 G7 与 `docs/open-issues.md` 条目为未关闭状态。

### 1.2 范围

- 做：
  - 调整 `services/data/internal/biz/query/executor.go`：`normalizeCost` 上限改为 `e.limit`、`cost > parallel` 顺次执行、增加副本级交互式重聚合上限 `heavyLimit = max(1, limit/4)`、新增 `CheckCapacity` 供限流前置核对。
  - 调整 `services/data/internal/biz/query/aggregate.go`：`devicesPerSlot` 由 25 调至 13（100 台设备占 8 个名额，单租户每副本至多 1 条），在可见性与模型检查前调用 `CheckCapacity`。
  - 调整 `services/data/internal/data/tdengine/query_aggregate.go`：单设备非导出聚合改直查子表 `p_<dev>`（带 `tenant_id`、`product_id`、时间范围与 `LIMIT`），保持多设备与导出路径不变。
  - 调整 `services/data/conf/conf.go`：`TDengine.MaxIdleConns` 默认值设为 16 并在 `TDConfig()` / `ReaderConfig()` 中受 `min(MaxIdleConns, MaxOpenConns)` 约束。
  - 补齐单元与真实 TDengine 集成测试，同步更新 `docs/design/data.md`（§6.6、§6.7、§11）、`docs/standards/database-tdengine.md`（TD-47）与 `docs/open-issues.md`（更新现状，保留未关闭）。
- 不做：
  - 不修改 proto、Compose、Helm 或配置键结构。
  - 不在未完成双机全栈 `TestDataLoad` 之前将 G7 标为达标或删除 `docs/open-issues.md` 中的该问题。

### 1.3 方案要点

- **名额折算与副本级重聚合通道**：`devicesPerSlot = 13` 保持 1～13 台设备的聚合仍为 1 个名额，40～52 台为 4 个，53～65 台为 5 个，92～100 台为 8 个；`normalizeCost` 夹紧到 `[1, max(1, e.limit)]`，`available()` 取 `min(avail/cost, max(1, e.parallel/cost), count)`，使 100 台设备聚合在单租户单副本至多同时执行 1 条（2 副本 4→2 条）。对于交互式重聚合（`Interactive && cost > parallel`），额外施加副本级上限 `heavyLimit = max(1, limit/4)`（默认 2），并在超时延迟归还路径 `deferRelease` 中准确维护计数，绝不阻塞轻量单设备查询。
- **可见性前置容量预检**：`Aggregate()` 在 `PlanWindows` 后且 `1 <= len(DeviceIDs) <= 1000 && ProductID != uuid.Nil` 时先调用 `Executor.CheckCapacity`，仅在命中 `ErrRateLimited` 时提前返回，保留 `tenant == uuid.Nil` 或其他校验错误的既有优先级，不削弱对象级授权检查（合法放行请求仍完整经过 `Visibility.Resolve`）。
- **单设备子表直查与连接复用**：单设备非导出聚合直接扫描 `p_<dev>`（符合 TD-40、TD-42），跳过超级表标签过滤与 `Data Exchange`，保留 `ErrTableNotFound` / `ErrColumnNotFound` 处理一致；`MaxIdleConns` 默认提高至 16 且不超过 `MaxOpenConns`。经真实 TDengine 3.4.3.9（1 万张子表）实测否决了将 100 台设备拆为 4×25 批查询的方案（超级表元数据扫描翻倍，导致 `taosd` CPU 从 0.58c 升至 1.07c）。
- **TLA+ 说明**：仅调整单进程内存限流器配额、查询路由与连接池参数，不涉及分布式提交点、跨服务状态机或持久化协议变更，不需要新建 TLA+ 模型。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | `data`（`data-api`）：53～100 台设备交互聚合在单租户单副本改为顺次执行且受副本级重聚合通道上限（默认 2）约束；饱和租户聚合提前返回 `RATE_LIMITED`；单设备非导出聚合直查子表；查询连接池默认空闲连接数由 4 增至 16 |
| API / proto | 无（对外错误码与响应格式不变） |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 配置键兼容不变；`tdengine.max_idle_conns` 默认 16（不超过 `max_open_conns`） |

### 1.5 风险与回滚

- **风险**：单租户单副本并发发起多条 53～100 台设备聚合时，第二条起将更早返回 `RATE_LIMITED`（设计目标即优先保护跨租户轻量查询）；`export` 路径（单次 1 台设备）与 `ruleagg`（`Run` cost 1）不受影响。
- **回滚**：还原 `services/data` 9 个文件与对应文档即可完全回滚，无数据或部署状态残留。

### 1.6 验证方式

- 运行 `services/data` 全部 29 个包的 `-race -shuffle=on -count=1` 单元测试。
- 运行真实 TDengine 3.4.3.9 集成测试 `TestQueryReader`（含单设备子表跨租户/跨产品/空设备隔离与 `heavy-budget`）。
- 在同一配置与同一负载下对比修改前后的真实 TDengine G7 模拟基准数据（核对 P99、控制面调用次数、CPU 与正确性）。
- 运行 `make docs-lint` 与 `make lint-commits BASE=ccc2dcc2`。完整 `make test-integration` 与完整 `make ci` 在本批次最后一轮统一执行；全栈双机 `TestDataLoad` 留待压测环境复核。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0379-data-query-isolation.md` | 本次改动记录（经 `make next-change-id` 分配，避开 `main` 与并行工作树已占用的 `0374`～`0378`） |
| 修改 | `services/data/internal/biz/query/executor.go` | `normalizeCost` 改为按 `e.limit` 夹紧、`cost > parallel` 顺次执行，增加副本级重聚合通道上限 `heavyLimit` 与前置预检 `CheckCapacity` |
| 修改 | `services/data/internal/biz/query/executor_test.go` | 更新 `TestExecutorCost` 并新增 `TestExecutorHeavyLaneIsolation` 覆盖重聚合通道隔离、延迟归还与前置预检 |
| 修改 | `services/data/internal/biz/query/aggregate.go` | `devicesPerSlot` 由 25 调至 13，新增 `aggregateCost`，在 `Visibility.Resolve` 前调用 `CheckCapacity` |
| 修改 | `services/data/internal/biz/query/aggregate_test.go` | 新增 `TestAggregateCostAndFastReject` 核对折算表与满额前置拒绝不触发下游可见性/模型调用 |
| 修改 | `services/data/internal/data/tdengine/query_aggregate.go` | 单设备非导出聚合改直查子表 `p_<dev>`（附带 `tenant_id` 与 `product_id` 过滤），导出与多设备路径保持查超级表 |
| 修改 | `services/data/internal/data/tdengine/query_integration_test.go` | 补充单设备子表聚合的 `other-tenant`、`other-product`、`absent-device` 隔离集成用例 |
| 修改 | `services/data/internal/data/tdengine/query_fault_integration_test.go` | 新增 `heavy-budget` 真实 TDengine 集成用例验证重聚合隔离 |
| 修改 | `services/data/conf/conf.go` | `TDengine.MaxIdleConns` 默认值设为 16，并在 `TDConfig()` / `ReaderConfig()` 限制不超过 `MaxOpenConns` |
| 修改 | `services/data/conf/conf_test.go` | 补充 `MaxIdleConns` 默认值与上限裁剪断言 |
| 修改 | `docs/design/data.md` | 同步 §6.6（每 13 台折算 1 名额、副本级重聚合上限、可见性前预检）、§6.7（单设备直查子表）与 §11（`max_idle_conns`），保持 G7 为尚未达标 |
| 修改 | `docs/standards/database-tdengine.md` | 同步 TD-47 表格中的聚合名额折算（25→13）与副本级重聚合上限说明 |
| 修改 | `docs/open-issues.md` | 保持 §1.1 查询隔离条目开启，更新现状记录 0379 改动及仍需双机全栈 `TestDataLoad` 复核 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- **同场景同负载前后对比**（真实 TDengine 3.4.3.9 + 独立 `tdengine-reader-adapter` `GOMAXPROCS=2`，2 副本 `data-api`，租户 A 2,000 台 / 租户 B 200 台设备 × 260 行跨 21 天，16 个 `load_a` 压力协程 × 100 设备 × 10 路径 × 10 函数）：
  - **修改前（`ccc2dcc2`）**：`raw` P99 `15.25 ms → 32.04 ms`（+110.0%）；`agg1` P99 `20.99 ms → 58.24 ms`（+177.5%）；`ResolveDeviceTargets` 调用 `400 → 980`（+580 无效 RPC）；`CheckAggregate` 调用 `400 → 999`（+599 无效 PG 事务）；`taosd` CPU `0.11c → 1.40c`（+1.29c）；`adapter` CPU `0.18c → 0.80c`（+0.62c）；压力侧 `timeout=28, limited=598`。
  - **修改后**：`raw` P99 `17.09 ms → 16.78 ms`（-1.8%）；`agg1` P99 `18.78 ms → 24.87 ms`（+32.4%，承压快 2.34 倍）；`ResolveDeviceTargets` `400 → 420`（无效 RPC 减少 96.6%）；`CheckAggregate` `400 → 448`（无效 PG 调用减少 92.0%）；`taosd` CPU `0.11c → 0.79c`（增幅下降 47.3%）；`adapter` CPU `0.18c → 0.58c`（增幅下降 35.5%）；压力侧 `timeout=12, limited=678`（仍满足 G7 压力前提 `ServerTimeouts > 0 && ServerRejections > 0`）。
- **独立审查**：由未参与实现的审查代理完成第 1 轮独立审查，结论 **APPROVED（0 阻断代码问题）**，确认 `export` / `ruleagg` 不受影响、BOLA 与 `tenant_id` / `product_id` 过滤完整、错误优先级不变，并独立通过 `services/data` 全量单测、`TestQueryReader`、`gofumpt`、`golangci-lint`、`testcheck`、`archcheck`、`go mod tidy -diff`。两项文档同步建议已在本提交中一并落实。
- **集成工作树定向验证**：
  - `(cd services/data && go test -race -shuffle=on -count=1 ./...)`：PASS（全部 29 个测试包通过）。
  - `(cd services/data && go test -race -tags=integration -v -count=1 -run '^TestQueryReader$' ./internal/data/tdengine)`：PASS（29.27s，15/15 子用例通过，含 `aggregate/{other-tenant,other-product,absent-device}`、`tenant-budget`、`heavy-budget`、`freeze`）。
  - `make docs-lint`、提交钩子（`gofumpt`、`lint-staged`、`gitleaks`、`change-record`、`tla-staged`、`commit-message`）与 `make lint-commits BASE=ccc2dcc2` 全部通过。

### 2.4 遗留问题与后续事项

- **全栈压测确认**：正式 10 万设备 / 1 万条/秒的 `TestDataLoad` 需要双机压测环境（单机 16 线程上限约 6,000 条/秒，见 `docs/0184` §2.3）。在两台主机环境重跑 `TestDataLoad` 确认 P99 增量 < 20% 之前，继续在 `docs/open-issues.md` §1.1 保留该条目并将 `docs/design/data.md` G7 维持为尚未达标（`AGENTS.md` §9）。
- **批次终轮检查**：本次属于多修复批次的中间提交，按 `AGENTS.md` §2.4 约定，完整无分片 `make test-integration` 与完整 `make ci` 留待本批次所有修复合入后的最后一轮统一执行。
