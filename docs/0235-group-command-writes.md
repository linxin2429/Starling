# 0235 指令写入按租户合并提交

| 项目 | 内容 |
|---|---|
| 编号 | 0235 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [command 设计](design/command.md) 第 6.10、12 节，[0233](0233-pipeline-command-transactions.md)，[0196](0196-data-plane-throughput-optimization.md) 第 2.15 节，[0184](0184-p2-acceptance.md) 指令专项 |

## 一、计划

### 1.1 背景与目标

合并往返（0233）后，两个 command 副本能在 60 秒内完成每秒 1000 条的峰值，持续 120 秒时余量不足：后半段约 1.5 万次同步请求因应答写回变慢而超时。当时的数据：

- 数据库每秒提交约 4000 次，平均 13 个连接在等待日志刷盘，借用连接平均等待约 0.2 秒。
- 写出记录、送达与应答几乎同时到达，争用同一行。
- 定时器登记者逐条删除已取消的意图，峰值时每秒约 800 条语句。
- outbox 每批 500 条时每秒最多发布约 4400 条，跟不上每秒约 5000 条的写入。用环境变量改为 2000 条后积压稳定在 1500～3000 条。

目标是在持久化保证、状态机与租户隔离不变的前提下减少提交次数，使峰值持续 5 分钟仍有余量。

### 1.2 范围

- 做：command 数据层按租户合并同时等待的写入；批量删除已取消的意图；调整 outbox 批量。
- 不做：跨租户合并；为凑批增加等待；其他服务的写入。

### 1.3 方案要点

- 每个副本内每个租户同时只有一个写入事务，由其中一个调用方执行，期间到达的写入组成下一个事务。不新增 goroutine，没有并发时写入立即执行。
- 事务按 ID 顺序锁定全部指令，按到达顺序判断，同一指令只写回一次，每个版本仍写一条事件。
- 单个写入的业务错误只影响自己；约束冲突或死锁使事务回滚时，逐个重新执行。
- `pkg/db` 的管道增加 `Query`（读取多行）与 `Keep`（失败时丢弃一组排队的写入）。

详细规则与时序见 [command 设计](design/command.md) 第 6.10 节。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | command |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | `outbox.batch_size` 默认值由 500 改为 2000；新增指标 `iot_command_write_group_size` |

### 1.5 风险与回滚

- 单个租户在一个副本内只使用一个连接，吞吐取决于每个事务合并的数量，上限 128 个写入。
- 状态判断函数在事务回滚后会重新执行，只能依赖锁定的内容。现有调用方只更新自己的局部变量，满足该条件。
- 回滚代码即可，没有数据变化。

### 1.6 验证方式

- 单元测试覆盖排队、撤回、上限、交接与 panic。
- 集成测试覆盖同一指令的多个写入合并、业务错误与约束冲突的隔离、事件条数。
- command 完整集成测试与崩溃恢复测试通过。
- 本机基准对比，重跑指令专项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/command/internal/data/group.go` | 写入组与合并事务 |
| 新增 | `services/command/internal/data/group_test.go` | 排队规则的单元测试 |
| 新增 | `services/command/internal/data/group_integration_test.go` | 合并与错误隔离的集成测试 |
| 修改 | `services/command/internal/data/change.go`、`command_repo.go`、`request_repo.go`、`data.go` | 创建与状态变更并入写入组 |
| 修改 | `services/command/internal/data/intent_repo.go` | 一条语句删除一批已取消的意图 |
| 修改 | `services/command/internal/data/metrics.go` | 新增 `iot_command_write_group_size` |
| 修改 | `services/command/internal/data/repo_integration_test.go` | 登记新增用例 |
| 修改 | `services/command/conf/conf.go`、`configs/command.yaml` | outbox 批量改为 2000 |
| 修改 | `pkg/db/pipeline.go`、`pkg/db/pipeline_integration_test.go` | 新增 `Query` 与 `Keep` |
| 修改 | `docs/design/command.md`、`docs/standards/database-postgresql.md` | 合并提交规则、容量评估、管道入口 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 本机基准（PostgreSQL 17，真实刷盘，8 个租户，创建、写出、送达、应答各一次）：

| 并发 | 改动 | 速率（条/秒） | 每条指令的 PostgreSQL CPU（ms） | 单次写入平均耗时（ms） |
|---|---|---:|---:|---:|
| 48 | 0233 | 1558 | 2.47 | 6.9～8.1 |
| 48 | 本次 | 1246 | 1.03 | 9.6～9.7 |
| 192 | 0233 | 1650 | 2.40 | 28.7～29.7 |
| 192 | 本次 | 2973 | 0.74 | 16.0～16.4 |

- 48 个并发时每个租户只有 6 个写入在途，合并后等待上一个事务使单次耗时增加约 2 ms，PostgreSQL 的占用减少一半以上。
- 新增的单元与集成用例通过。
- `make ci` 通过。
- command 模块与 `pkg/db` 完整集成测试通过（`-race`）。

### 2.4 遗留问题与后续事项

无。
