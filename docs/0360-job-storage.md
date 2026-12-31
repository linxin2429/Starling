# 0360 批量任务存储与执行分区维护

| 项目 | 内容 |
|---|---|
| 编号 | 0360 |
| 日期 | 2027-01-01 |
| 阶段 | P4 批次 2，JB-2 |
| 状态 | 已完成 |
| 关联 | [Jobs 设计 §6](design/p4-jobs.md#6-数据模型)、[ADR-0061](adr/0061-command-jobs-engine.md)、[JB-1](0275-p4-job-contracts.md) |

## 一、计划

### 1.1 背景与目标

批量任务要按任务和设备去重，持续任务可能运行多年。预建执行分区后，只有该月最后一条任务记录清除，才允许卸载对应分区。

### 1.2 范围

在 command 建立任务、逐台执行、进度分片和目标文件四张表，连接已有指令。实现角色授权、租户隔离与按月维护。任务读写、过期清扫和放行循环由后续任务接入。

### 1.3 方案要点

- 用任务 UUIDv7 的毫秒前缀约束任务创建时间与执行分区键，避免同一任务因分区不同绕过唯一性。
- 平台角色只能读取循环和清理定位所需列。分区与父表同样启用 RLS。迁移作业只预建执行分区，常驻进程在卸载前通过平台连接核对该月任务。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | command 启动和分区维护 |
| API / proto、事件 | 无新增接口和生产者 |
| 数据库 / 迁移 | 新增四张租户表、授权和可空的 command.job_id |
| 配置 / 部署 | jobs.retention 默认为 90 天，下限 30 天 |

### 1.5 风险与回滚

分区判断必须包含其他租户与已完成但仍在保留的任务。核查失败时保留分区并报告错误。旧版指令忽略可空列，回退时保留新增结构，不启用任务放行。

### 1.6 验证方式

检查 ota 主题中的 Jobs 模型。用真实 PostgreSQL 验证租户读写、分区授权、任务与执行约束、月份边界、卸载条件和积压时的 EXPLAIN。开发阶段运行 command 定向验证，独立审查和完整流程随整批执行。

## 二、实际改动

### 2.1 变更文件

| 路径 | 说明 |
|---|---|
| `services/command/internal/data/migrations` | 建立四张表及其索引和行级策略，新增可空的 `command.job_id`，配置平台列授权与执行分区维护 |
| `services/command/server`、`services/command/conf`、`configs/command.yaml` | 迁移和运行时分别预建、维护分区，读取并校验独立的任务保留期 |
| `services/command/internal/data`、`services/command/internal/testutil` | 用三个真实角色验证隔离、授权、执行计划及分区保留 |
| `deploy/observability`、`docs/ops/runbooks/command` | 现有分区告警、规则测试、看板和手册增加执行表 |
| [command 设计](design/command.md)、[Jobs 设计](design/p4-jobs.md)、[数据库规范](standards/database-postgresql.md) | 登记分区判断、平台读取范围与 JSON 原文字段 |

### 2.2 与计划的偏差

- 按设计 §6.5 记录 PG-34 例外。指令结算按执行的 `message_id` 查指令主键，没有按 `command.job_id` 查询的路径，新增列不建索引。
- 历史 `up-to` 和 `redo` 只维护当时已建的分区父表。完整升级仍检查三张分区表。
- PG-17 的两项 JSON 文本例外随建表登记。PG-57 按列标注星期、调度参数、协议整数、分片与进度的 Squawk 例外。状态贡献、熔断快照与累计计数使用 bigint。
- 任务状态与放行按已有模型验证。本次新增的分区复核只查任务主键是否存在，没有新增状态迁移。数据库约束、策略与计划由 PostgreSQL 验证。

### 2.3 验证结果

- `GOMAXPROCS=2 make tla SPEC=ota` 通过，含 BatchJob 的 2116 个状态及重放、过期候选和取消反例。
- `make lint-sql` 通过。首次定向单测发现 migrations 包没有可执行单测，增加月初主键边界和迁移作业保留期检查。`make test-focus PACKAGES='services/command/conf services/command/internal/data/migrations services/command/server'` 通过。
- `TestRepository/jobs` 在 PostgreSQL 17.11 以真实权限核对四表及命中分区的跨租户读写、无租户上下文访问、平台列权限。确认同一设备重复展开、同一产品配置推送冲突、同一模块持续升级冲突、伪造分区键和超限参数均被拒绝。包含转义零字符和大指数的 JSON 原样读回。运行中及已结束但未清理的任务均阻止卸载，删除该月最后一条任务后可卸载。缺少平台权限时返回错误。
- 独立审查后，增加允许平台模式却误用应用角色的测试。修复前，RLS 过滤掉已有任务，分区复核错误返回可卸载。修复后，复核同时检查主库、实际角色和平台读取策略或绕过行级安全的权限，错配时拒绝卸载并报告错误。新增的可空列注释检查在修改前发现 32 列未说明空值含义。补齐后，`TestRepository/isolation` 和 `TestRepository/jobs` 均通过。
- `scripts/verify-observability-rules.sh --grafana` 通过，覆盖 372 条告警手册、1057 条查询及 20 份看板。规则测试覆盖执行分区不足与维护指标缺失。
- 初次 command 分片的 `TestStack` 等用例在旧版 `up-to 20261227132800` 后找不到执行表。按实际迁移阶段维护后，旧版预建和连续两次完整升级均通过。第二次分片期间继续调整源码，未采用该轮覆盖率。独立复审确认平台账号核验和注释修复后，`make lint-focus` 无问题，最终 `GOMAXPROCS=2 make test-integration MODULES='services/command'` 退出 0，服务端包用时 164.959 秒。

用 `GOMAXPROCS=2 go test -race -count=1 -tags integration -run '^TestRepository$/^jobs$' -v ./services/command/internal/data` 提取 `EXPLAIN (ANALYZE, BUFFERS)`。同一测试库先插入 10001 行执行，再构造 2049 行任务和 2050 行上传记录。使用默认规划器和真实应用、平台角色。以下为单次计划，用于检查索引选择，不作吞吐承诺。

| 查询 | 执行计划 | 返回行 | 共享缓冲命中 | 执行毫秒 |
|---|---|---|---|---|
| 到期重试，按时间与 ID | Index Scan，`job_execution_p202802_job_id_state_next_at_id_idx` | 1 | 3 | 0.030 |
| 按设备 ID 翻页 | Index Scan，`job_execution_p202802_job_id_device_id_job_created_at_idx` | 20 | 22 | 0.062 |
| 设备唤醒 | Append，有数据分区走 `job_execution_p202802_tenant_id_device_id_idx`，另三个空分区顺序扫描 | 1 | 3 | 0.065 |
| 平台下一批任务 | Index Scan，`idx_job_next_run_at_id` | 20 | 7 | 0.078 |
| 平台下一批上传 | Index Scan，`idx_job_target_upload_expire_at_id` | 20 | 3 | 0.049 |

### 2.4 遗留问题与后续事项

本次只交付 JB-2，批次 3B 接入任务循环和保留期清扫。全仓集成和完整 CI 由批次 2 合入时统一验证。
