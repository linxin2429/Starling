# 0395 删除按意图登记定时器的接口与回执表

| 项目 | 内容 |
|---|---|
| 编号 | 0395 |
| 日期 | 2027-01-01 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [0304](0304-counterexample-followup.md)、[0385](0385-timer-first-content.md)、[ADR-0076](adr/0076-timer-intent-receipts.md)（已否决）、[ADR-0083](adr/0083-timer-first-content.md)、[scheduler 设计](design/scheduler.md)第 5.3、6.1、7 节 |

## 一、计划

### 1.1 背景与目标

`ScheduleTimerIntents` 让调用方为每条登记固定一个意图标识，scheduler 用 `timer_receipt` 表保存回执来判重。ADR-0076 已否决，ADR-0083 改用「同一版本以首次登记为准」，不需要标识和回执。这个接口从未授权给任何调用方，表里也没有数据，却多出一套判定分支、迁移、清理任务、清理清单、模型和测试。

目标是删除接口、权限码和表，`ScheduleTimers`、`CancelTimers` 与到期投递的行为不变。

仓库所有者于 2027-01-01 确认删除接口和表。

### 1.2 范围

- 做：删除 RPC、消息、权限码、biz 与 data 实现、过期回执清理、清理清单条目、只服务于回执的两个 TLA+ 模型，新增删表迁移，同步设计、规范和契约注释。
- 不做：不修改 `ScheduleTimers` 的判定规则，不修改四个调用方，不改写已合入的建表迁移。

### 1.3 方案要点

- `Decide` 合并回一个函数。同版本的等待行先处理，其余分支不再比较内容。
- 锁齐后取主库时刻的 `DecisionTime` 由普通登记使用，移到 `timer.go`。
- 删表用 Go 迁移，属于 PG-48 中引用部署角色名的例外。回退时按建表迁移的原文重建空表，并恢复策略与授权，更早的迁移仍能逐个回退。用 SQL 迁移则要重抄一遍表结构，也不能按部署角色恢复授权。
- 旧用例覆盖的保护逐项核对，`ScheduleTimers` 路径上没有同等用例的改写后保留。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | scheduler。其他服务不调用该接口 |
| API / proto | 内部服务 `iot.scheduler.v1.InternalService` 删除 `ScheduleTimerIntents` 及三个消息，属于破坏性变更。北向接口不变 |
| 数据库 / 迁移 | 删除 `iot_scheduler.timer_receipt`，生产不可回退 |
| 事件契约 | 无。`audit.scheduler.shard.released` 的 `request_purged_count` 只再统计周期计划请求 |
| 配置 / 部署 | 删除权限码 `scheduler:timer:scheduleIntents`。配置了它的 `internal.callers` 会拒绝启动，仓库内的配置都没有使用 |

### 1.5 风险与回滚

- PG-51 要求停止使用和删除分两个发布版本完成，API-130、API-132 要求同一主版本内保持兼容、废弃的方法至少保留两个次版本。本次都在同一版本内完成，原因是软件尚未发布，这个方法从未授权给任何调用方，也没有生成代码的使用者。提交按破坏性变更标注。
- 若有环境滚动升级，迁移后旧副本清理过期回执会失败，每 10 秒每个分片记录一条警告，整个集群 16 条。登记、取消和投递不使用该表，不受影响。
- 用旧镜像重新执行 `migrate up` 会在同步清理账号授权时失败，因为旧清单仍包含该表，已有授权不变。`helm rollback` 不运行迁移作业，不受影响。
- 表内没有数据，删除不丢业务信息。需要恢复时用新的前滚迁移重建。

### 1.6 验证方式

- scheduler、apigw、iam 单测，scheduler 集成用例，包括从旧结构升级、回退一步再升级，以及租户隔离与清理清单核对。
- `make generate`、`make lint-proto`。`make lint-breaking` 应只报告本次删除的方法与消息。
- `make tla SPEC=command`、`make docs-lint`。
- 合入前在最新 `main` 上执行 `make test-integration`、隔离全栈冒烟和 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `api/proto/iot/scheduler/v1/internal_service.proto` 与生成代码 | 删除 `ScheduleTimerIntents`、`TimerIntent`、`ScheduleTimerIntentsRequest`、`ScheduleTimerIntentsResponse`，结果枚举的注释只描述 `ScheduleTimers` |
| 删除 | `services/scheduler/internal/biz/intent.go`、`services/scheduler/internal/data/receipt.go` | 意图校验、回执占位与结算、过期回执清理 |
| 修改 | `services/scheduler/internal/biz/` 的 `register.go`、`decide.go`、`cleanup.go`、`dispatch.go`、`cron_dispatch.go`、`timer_proof.go`、`ports.go` | 去掉意图分支。`Decide` 合并为一个函数，判定结果不变。`Purged` 只计已结束定时器，`RequestsPurged` 只计周期计划请求 |
| 修改 | `services/scheduler/internal/data/timer.go` | 移入 `DecisionTime`，语句不变 |
| 修改 | `services/scheduler/internal/data/migrations/migrations.go` | 新增 `20270101111241` 删表，回退时恢复空表与授权 |
| 修改 | `services/scheduler/internal/data/purge/manifest.yaml`、`conf/conf.go`、`internal/service/internal.go`、`server/register_api.go` | 去掉清理清单条目、权限码、服务方法和鉴权登记 |
| 修改 | `test/internal/p3routes/routes_test.go`、apigw 与 iam 的契约用例 | scheduler 的内部方法由 8 个改为 7 个，去掉对已删方法和权限码的断言 |
| 删除 | `docs/design/tla/command/` 的 `TimerRetry`、`IntentExpiry` | 2 个模型，2 份正向配置与 10 份反例 |
| 修改 | `docs/design/tla/command/TimerReplacement.tla` | 只改注释，被替换的旧 ID 只来自升版 |
| 修改 | `docs/design/`、`docs/standards/`、ADR-0076、`CHANGELOG.md`、`docs/open-issues.md` | 去掉对接口与回执表的说明，删除对应的未解决问题。ADR-0076 已否决，只补充删除出处并去掉失效的模型链接 |

测试按保护内容处理：

| 原用例 | 处理 |
|---|---|
| `TestIntentRPCRecovery` 的投递部分 | 改为 `TestReplacementRecovery`。同批登记两个已到期的版本，换副本后首版经 outbox 投递，末版由扫描投递，重试原批不生成新 ID |
| `TestIntentRPCRecovery` 的访问控制部分 | 并入 `TestScheduler`。登记方使用不允许的种类时被拒绝，并按登记方计数。这个计数代替逐次审计，也是拒绝告警的依据 |
| `TestIntentDeadlineAfterLock` | 改为 `TestDecisionAfterLock`。等锁期间到期的定时器被升版或取消时，原消息仍须补投，即先锁行、再取主库时刻的顺序不能颠倒 |
| `TestIntentPartialCommit` | 改为 biz 用例 `TestPartialCommitRetry`。一个租户提交后整批报错，迟到的重试不覆盖随后的升版，也不漏掉未提交的租户 |
| `TestConcurrentIntentClaims` | 并入 `checkLockOrder`。8 方并发登记同一批版本时，每个身份只有一方生效，各方得到同一个 ID |
| `TestReceiptAuditCounts` | 改为 `TestCleanupAuditCounts`，核对两类清理条数分别计入审计 |
| `TestMaturityUsesPrimaryClock` | 原样移到 `timer_integration_test.go` |
| `TestDueReadBeforeIntent` | 删除。`checkBulk` 已用升版覆盖旧页读出后替换、补投沿用旧 ID、迟到标记不影响新行 |
| `TestIntentAtomicity` | 删除。`TestRegistrationRollback` 与 `checkSupplementRollback` 已覆盖补投写入和提交失败时整组回滚 |
| `TestIntentScopesAndQuota` | 删除。`TestBatchQuotaIsolationAndRelease` 已覆盖租户与调用方隔离和配额 |
| 其余意图与回执用例 | 随功能删除 |
| `TestUpgradeFromOneShotSchema` | 增加升级后表不存在、回退一步恢复表与授权、继续回退到 P2 结构再升级 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `make lint-breaking` 只报告四项，即删除一个方法和三个消息，与计划一致，命令因此以非零码退出。`make generate`、`make lint-proto`、`make lint` 通过。
- scheduler 全部单测（带竞态检测）、apigw 的 server 包与 iam 的权限目录单测通过。
- 移到含 0387～0393 的 `main` 后，`make test-integration` 通过，313 个包，12 分 31 秒。前两次运行失败：第一次是 `TestP3RPCInventory` 仍按 8 个内部方法核对，漏改了数量；第二次是 processor 的 `TestTelemetryBacklog` 在 CPU 争用下超时，与本次改动无关，由 [0406](0406-telemetry-backlog-wait.md) 修复。
- 隔离的全栈环境中，42 个常驻服务健康，`make seed` 成功，`make smoke` 22 项通过，`iot_scheduler` 已没有 `timer_receipt`。`make load SCENARIO=smoke` 有效，386 条上行与 60 条指令记录没有缺失、多余或不符，60 个指令定时器都完成登记与取消，scheduler、command、processor 没有警告或错误日志。
- `make ci` 退出码 0，变更行覆盖率 92.45%。
- 用变异确认保留和新增的用例有效，以下改动都使对应用例失败：
  - 取消升版补投（`TestReplacementRecovery`），允许低版本覆盖（`TestPartialCommitRetry`），清理条数记错字段（`TestCleanupAuditCounts`）。
  - 取主库时刻提前到加锁之前（`TestDecisionAfterLock`），主库取时慢一分钟（`TestMaturityUsesPrimaryClock`），忽略并发插入冲突（`checkLockOrder`）。
  - 按种类拒绝时不计数（`TestScheduler`），回退时不恢复授权（`TestUpgradeFromOneShotSchema`）。
- 独立审查一轮，无阻断问题。审查者用约 205 万组输入比较新旧 `Decide`，结果全部相同，并核对了回退后表的列、约束、索引、注释、策略和授权与原状态一致。用 `main` 的代码实测，删表后旧副本的登记、升版、投递和取消正常，旧镜像的 `migrate up` 在同步授权时失败。意见涉及两处丢失的测试保护、设计文档残留和迁移版本号，已全部处理。`helm rollback` 不运行迁移作业的结论来自核对模板，没有实际执行。
- `make tla SPEC=command` 通过，19 份正向配置成立，54 份反例均按预期命中，其中包括 0389 新增的模型。
- TLA+ 范围（command）：删除 `TimerRetry`、`IntentExpiry`。前者的前提是同一版本可以改内容并靠回执判重，已由 ADR-0083 取消；后者只检查意图受理窗和回执保留期。同版本替换的反例仍由 `TimerDispatch` 的 `matured`、`replacement` 保留，已到期 ID 的补投由 `TimerDispatch`、`TimerReplacement` 检查。`TimerReplacement` 只改注释。
- TLA+ 独立审查（command）：通过，未参与实现的审查代理逐条核对了删去的性质与反例，确认剩余模型没有失去有效性质或需要的反例。移到含 0389 新模型的基线后又作限定复核，确认本次改动不变，新模型不依赖被删的模型，也不依赖同一版本可改内容的前提。
- TLA+ 版本（command）：f706a991038aac4f14aaa396354ff944e86b9209212f29f79ac08ac988ab3d38

### 2.4 遗留问题与后续事项

无。
