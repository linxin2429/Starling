# 0233 指令事务合并网络往返

| 项目 | 内容 |
|---|---|
| 编号 | 0233 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [command 设计](design/command.md) 第 5.5、12 节，[PostgreSQL 规范](standards/database-postgresql.md) PG-25、PG-43，ADR-0029，[0184](0184-p2-acceptance.md) 指令专项 |

## 一、计划

### 1.1 背景与目标

指令专项完整档的峰值要求每秒 1000 条持续 5 分钟、零失败。第 2 次完整运行中，两个 command 副本每秒只完成 560～700 条，16 线程的服务器用满，PostgreSQL 占 6.84 核。

诊断结果：

- 每条指令至少 4 个事务（创建、记录写出、送达、应答），另有幂等查询与数字报文 ID 查询，合计约 26～34 次网络往返。单条 SQL 执行只需约 0.02 ms，PostgreSQL 的 CPU 主要花在每次往返的收发与唤醒上。
- 事务持有连接约 25 ms，多数时间在等待下一条语句（25 个左右连接处于 idle in transaction）。两个副本共 48 个连接用满，平均等待 1～3 秒，与业务共用连接池的 outbox relay 因此只能发布约每秒 380 条，积压到 51 万条。
- `command` 是分区表，规划器因分区裁剪总是选择重新规划，每条语句约 0.2～0.5 ms。

目标是在不改变事务边界、状态机与消息语义的前提下，降低每条指令的数据库开销，满足峰值要求。

### 1.2 范围

- 做：`pkg/db` 提供合并往返的事务入口；command 的创建、状态变更、按主键读取改用该入口。
- 不做：合并多条指令的事务，改变事务数量、索引或 outbox 结构；其他服务的事务。

### 1.3 方案要点

`pkg/db` 新增两个入口，事务载体仍是 `*gorm.DB`，租户上下文仍由 `pkg/db` 设置：

- `InPipeline`：写入语句在本地排队，与下一次 `QueryRow` 或 COMMIT 一起用 pgx 批次发出。连接在第一次发送时才借出。
- `ReadRow`：只读事务中读取一行，一次往返。

```mermaid
sequenceDiagram
  participant C as command
  participant P as PostgreSQL
  Note over C,P: 状态变更：由 6 次往返减为 2 次
  C->>P: BEGIN、租户上下文、SELECT … FOR UPDATE
  P-->>C: 当前行
  C->>C: 按当前状态计算
  C->>P: UPDATE command、INSERT mq_outbox、COMMIT
  P-->>C: 全部结果
  Note over C,P: 创建：由 8 次往返减为 1 次
  C->>P: BEGIN、租户上下文、幂等键、指令、定时器意图、事件与审计、COMMIT
  P-->>C: 全部结果
```

- 两个入口在事务内固定使用通用计划，只用于按主键或唯一键定位的短语句。
- 写入排队后不能再依据影响行数决策：状态变更在行锁内计算并按主键写回；幂等键重复由唯一约束 `uk_command_request` 报告。
- 提交结果未知的判断改为「COMMIT 已发出，收到结果前连接中断或 ctx 结束」，由 `db.IsCommitUnknown` 给出。
- COMMIT 期间服务端明确报错（如延迟约束不满足）属于确定没有提交，创建接口返回 `UNAVAILABLE`，不再返回 `TIMEOUT`，与 command 设计第 13 节一致。
- COMMIT 与写入在同一次往返中发出后，command 进程即使立即退出，服务端仍会提交。这与「提交后、下发前崩溃」相同，由终结扫描接手。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | command |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无；PgBouncer 事务池模式可用 |

### 1.5 风险与回滚

语句错误在发送时才返回，调用方必须能接受。回滚代码即可，没有数据变化。

### 1.6 验证方式

- `pkg/db` 集成测试覆盖往返次数、并发更新、租户隔离、各类失败后的回滚与连接复用、提交结果未知。
- command 完整集成测试通过。
- 本机基准（真实刷盘的 PostgreSQL 17，8 个租户，48 个并发，创建、写出、送达、应答各一次）对比改动前后。
- 重跑指令专项完整档，结果记入 0184。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/db/pipeline.go` | `InPipeline`、`ReadRow`、`Pipeline`、`IsCommitUnknown` |
| 新增 | `pkg/db/pipeline_integration_test.go` | 上述入口的集成测试 |
| 修改 | `services/command/internal/data/data.go` | 租户范围内的管道化事务与单行读取 |
| 修改 | `services/command/internal/data/change.go` | 状态变更改用两次往返，按主键写回锁定的行 |
| 修改 | `services/command/internal/data/command_repo.go` | 创建、按主键读取、淘汰最早排队指令改用新入口 |
| 修改 | `services/command/internal/data/request_repo.go` | 幂等键重复由唯一约束报告，提交结果未知由 `db.IsCommitUnknown` 判断 |
| 修改 | `services/command/internal/data/query.go` | 数字报文 ID 查询改为一次往返 |
| 修改 | `services/command/server/crash_barrier_integration_test.go` | 终止会话以模拟服务端没有收到 COMMIT |
| 修改 | `services/command/server/faults_integration_test.go` | 提交结果未知的用例改为 COMMIT 期间断开连接 |
| 修改 | `docs/standards/database-postgresql.md` | 登记两个入口及适用条件 |
| 修改 | `docs/design/command.md` | 更新提交结果未知的判断、往返次数与容量评估 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 本机基准：

| 项目 | 改动前 | 只固定通用计划 | 改动后 |
|---|---:|---:|---:|
| 完成速率（条/秒） | 774 | 887 | 1558 |
| 每条指令的 PostgreSQL CPU（ms） | 5.20 | 3.82 | 2.47 |
| 创建平均耗时（ms） | 17.1 | 15.3 | 6.9 |
| 单次状态变更平均耗时（ms） | 14.4～16.1 | 12.4～14.0 | 7.9～8.1 |

- 在改动后的基础上去掉 outbox 的两个二级索引或指令表的四个二级索引，速率只提高约一成，因此索引保持不变。
- `pkg/db` 管道化用例通过：只有写入的事务一次往返，锁定后写回两次往返，单行只读一次往返；各类失败后全部回滚并继续使用原连接；COMMIT 发出后连接中断时报告结果未知。
- `make ci` 通过。
- command 模块与 `pkg/db` 完整集成测试通过（`-race`）。

### 2.4 遗留问题与后续事项

无。
