# 0391 流重建后恢复规则服务的来源进度

| 项目 | 内容 |
|---|---|
| 编号 | 0391 |
| 日期 | 2027-01-01 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [ADR-0086](adr/0086-rule-source-gap-restart.md)、[规则设计](design/rule.md) §10.5、[更换来源代](ops/telemetry-log.md#5-更换来源代)、[0347](0347-telemetry-log-impl.md)、[窗口重新计时](0390-rule-gap-reset.md) |

## 一、计划

### 1.1 背景与目标

`EVENTS_{p}` 重建或随来源代更换后，规则服务把旧进度封存为 `STREAM_REPLACED`，停止确认全部设备事件，没有工具可以恢复，也不能手工改库。仓库所有者已确认由 `services/rule` 提供离线子命令，`iotctl` 不直接写 `iot_rule`。

NATS 地址配错时，规则服务会把连到的另一套环境当成流重建，同样封存。地址改正之后现有流与登记相同，封存仍不解除。

目标：核对后解除封存，把中间一段记为缺口，规则服务不停机继续处理，没有退出的旧副本不能写坏新进度。流已经更换时换成现有流，没有更换时保留原有进度。

### 1.2 范围

- 做：`rule source-recovery inspect|apply`，副本只向自己核对过的那一代登记，换代后自行退出，处置手册中的恢复步骤。`DOMAIN` 与 `TIMERS` 使用同一种登记，流重建后同样会停住，一并支持。封存的指标、告警与看板由 0390 提供。
- 不做：遥测日志的登记，仍按更换来源代处理。没有重建流时的 `UNLOCATED_LOSS`。

### 1.3 方案要点

依赖 0390：没有重新计时，恢复后跨越缺口的窗口仍然冻结。

1. 进度行复用遥测日志换代已有的归档与换流方法，原因记为 `STREAM_RECOVERED`。
2. `apply` 在一个平台事务中锁定全部封存的登记，重新读取现有流，核对摘要后更新并写审计。现有流的创建时间与登记不同时换流并把位置归零，相同时保留不超过现有流末尾的位置，两种情况都解除封存并推后整个分区的界限。超过末尾的连续位置取末尾，其后的区间截断或删除：它们来自连错的那套 NATS，留下来会把以后相同序号的上报当成已经处理。
3. 流没有更换且原因为 `UNLOCATED_LOSS` 时拒绝：代理仍在报告丢失，下一次巡检会再次封存。
4. 副本沿用现有的拉取开关，首次核对成功之前不领取。核对成功时记下流的创建时间，写入以它为条件。巡检发现登记已换代时返回错误，进程退出后由编排重启。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | rule |
| API / proto | 无 |
| 数据库 / 迁移 | 无，使用 0390 增加的列 |
| 事件契约 | 只增加一条平台审计 |
| 配置 / 部署 | 命令使用已有镜像、数据库角色与 NATS 账号，以一次性任务运行 |

预计改动的文件：

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/rule/internal/data/workflow/recovery.go` 与用例 | 列出、核对和恢复 |
| 新增 | `services/rule/server/recovery.go` | 命令装配 |
| 修改 | `services/rule/cmd/rule/main.go` | 注册子命令 |
| 修改 | `services/rule/internal/data/workflow/{sources,source_progress}.go` | 按核对过的代写入 |
| 修改 | `services/rule/internal/service/workflow/intake.go` | 首次核对成功后才领取，换代后退出 |
| 修改 | `docs/ops/runbooks/rule/iot-rule-source-sealed.md`、`docs/design/rule.md` | 补上恢复步骤，去掉命令尚不可用的说明 |
| 修改 | `docs/ops/telemetry-log.md`、`docs/open-issues.md` | 更换来源代增加恢复步骤，删除已解决的限制 |

### 1.5 风险与回滚

- 操作人在 NATS 地址配错时执行恢复，会丢掉正确的进度。`inspect` 同时列出旧流与现有流的创建时间、末尾序号，手册要求先核对地址。后果是窗口重新计时，新上报仍会全部处理。
- 地址改正之后，只要还有服务向错误的环境写入上报就执行恢复，恢复之后写错地方的上报不在缺口之内，可能误报缺报。手册要求先确认全部服务的地址。
- 命令没有反向操作。旧流的进度写入审计，可供查证。

### 1.6 验证方式

- 设计阶段：`make tla SPEC=rule-gap`。
- 集成测试用真实的 NATS 与 PostgreSQL：删除并重建流，确认封存，恢复，再确认新上报得到处理，跨越缺口的窗口重新计时，旧截点不再阻塞。连到另一套 NATS 造成封存后改回，恢复，确认原有位置保留，混入的更大序号被舍弃，窗口重新计时。另测重复执行、摘要过期、恢复期间旧副本登记、旧副本退出。
- 在可回收的本地环境重建一个 `EVENTS_{p}`，按手册执行一次。
- 最后一轮与 0390 合并执行。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/rule/internal/data/workflow/recovery.go` | 列出封存的登记，在事务之外查询现有流，决定处理方式并计算摘要，在一个事务中复核、恢复并写审计 |
| 修改 | `services/rule/internal/data/workflow/source_progress.go` | `recover` 复用归档与换流，`truncate` 舍弃超过现有流末尾的位置 |
| 修改 | `services/rule/internal/data/workflow/sources.go` | 首次核对时记下现有流的创建时间，登记以它为条件。之后看到的流不同时封存，并不再接受登记 |
| 修改 | `services/rule/internal/service/workflow/{intake,consumer}.go`、`internal/biz/workflow/source_window.go` | 核对过才领取，没有放行时每 5 秒重试，流与启动时不同时退出。一条流封存不挡住其他流的领取和消费者创建 |
| 新增、修改 | `services/rule/server/recovery.go`、`conf/load.go`、`cmd/rule/main.go` | `rule source-recovery inspect\|apply`，只读取 `app`、`db`、`nats` 三段配置 |
| 修改 | `deploy/observability/prometheus/rules/rule.rules.yaml`、`services/rule/internal/observe/source.go` | 封存告警与指标的说明按实际行为改写，表达式不变 |
| 新增 | `services/rule/internal/data/workflow/recovery_integration_test.go`、`services/rule/server/recovery_integration_test.go` 等 | 见 2.3 |
| 修改 | `docs/design/tla/rule-gap/SourceRecovery.tla` 与配置 | 一条流封存时仍可领取，副本断线后重连到别处，恢复之前的重新启动 |
| 修改 | `docs/ops/runbooks/rule/`、`docs/ops/telemetry-log.md`、`docs/design/{rule,p3-ingest-recovery}.md` | 恢复步骤与现行行为，去掉命令尚不可用的说明 |
| 修改 | `docs/open-issues.md`、`CHANGELOG.md` | 删除已解决的一条，新增两条 |

没有新增迁移、配置项、数据库角色和 NATS 授权。规则模块开始直接使用 `cobra`，版本不变，它原来是间接依赖，仓库中其他模块已在使用，许可证为 Apache-2.0。

### 2.2 与计划的偏差

- **副本记下的是首次核对时现有流的创建时间，不是核对成功时的登记。** 计划要求核对成功后才领取。实跑发现，流被删除时连接着的副本会因消费者消失而立即重启（原有行为），重启后因这条流封存而停止领取全部分区，直到有人恢复，影响比修改前更大。现在一条流封存不挡住同一消费组的其他流，全部封存时才不领取。
- **副本看到的流与启动时不同就封存并退出，不等登记换代。** 计划只考虑流重建后的旧副本。断线后重连到另一套 NATS 的副本同样保留着别处的投递，而登记没有换代，只比较登记发现不了。
- **改正 NATS 地址之后须先重新启动全部 `rule-eval`，再恢复。** 副本还没有巡检就从别处连回来时，自己看不出异样。这种情况不在代码中处理，由手册规定，`inspect` 的输出也会提示。
- **没有使用独立的 Job。** Kubernetes 下用 `kubectl exec` 在运行中的 `rule-eval` 内执行，与 [P4 运维设计](design/p4-operations.md)的一次性命令相同。带服务标签的 Job 会被 Service 选中，不带则没有网络策略放行。Compose 下用 `docker compose run`。
- **不能恢复的来源只列出并跳过，其余照常恢复。** 包括遥测日志、没有更换流的 `UNLOCATED_LOSS`，以及不存在的流，输出中写明原因。
- **一次恢复写一条审计**，含全部来源恢复前后的进度、摘要和操作人。操作人来自命令行，没有经过平台认证，因此审计的主体仍是规则服务。

### 2.3 验证结果

**去掉保护后，对应的用例按预期失败。** 每项恢复后通过。集成用例使用真实的 NATS 与 PostgreSQL。

| 去掉的保护 | 失败的用例与现象 |
|---|---|
| 执行时比较摘要 | `TestRecoveryDigest`：流再次重建后，旧摘要仍能执行 |
| 恢复时锁定登记 | `TestRecoveryDigest`：同时执行 3 次，写了 3 条审计 |
| 登记前核对流的创建时间 | `TestRecoveryStaleReplica`：旧副本登记成功。`TestIntakeExitsWhenRenewed`：旧流的序号记到了新流上 |
| 记下的创建时间不随巡检更新 | `TestRecoveryStaleReplica`：旧副本巡检之后又能登记 |
| 没有核对过时不能登记 | `TestRecoveryStaleReplica`：登记成功 |
| 看到的流不同时退出 | `TestRecoveryMovedReplica`、`TestIntakeStopsWhenRenewed`：副本不退出 |
| 看到的流不同之后不再接受登记 | `TestRecoveryMovedReplica`：别处的序号登记成功 |
| 退出之前停止领取，并核对完全部来源 | `TestIntakeStopsWhenRenewed`：没有暂停，或只核对了 `EVENTS_0` |
| 舍弃超过现有流末尾的位置 | `TestRecoverySameStream`、`TestProofRecover`：留下 3 和 5～6 |
| 恢复时推后界限 | `TestRecoveryReplacedStream`、`TestRecoverySameStream`、`TestProofRecover` |
| 恢复时并入上一版本停止判断的时段 | `TestRecoveryFromLegacyReplica`：界限提前 |
| 跳过没有更换流的 `UNLOCATED_LOSS` | `TestRecoverySkipsUnavailableStream`：处理方式变成 `KEEP_POSITION` |
| 审计写入操作人与摘要 | `TestRecoveryDigest`：内容不符 |
| 跳过遥测日志的登记 | `TestRecoverySharedStreams`，同一用例覆盖 `DOMAIN` 与 `TIMERS` |
| 首次核对之前不领取 | `TestIntakeIndependentPauses`、`TestIntakeRetriesFirstCheck` |
| 没有放行时每 5 秒重试 | `TestIntakeRetriesFirstCheck`：要等下一分钟 |
| 一条流封存不挡住其他流的领取和消费者创建 | `TestIntakeSealedPartition`：`EVENTS_0` 封存后 `EVENTS_1` 也不处理，没有消费者时副本不能就绪。`TestIntakeSealedStream` |
| 全部封存时不领取，也不创建消费者 | `TestIntakeSealedStream`。`TestIntakeConsumerCreation`：在另一套 NATS 上继续创建 |
| 结算看到的流不同时不再接受登记 | `TestRecoveryMovedSettlement`：恢复之后仍能登记别处的序号 |
| 核对超过时限也不漏掉退出 | `TestIntakeRenewedBeforeTimeout`：只返回超时，没有要求退出 |

`TestSourceRecoveryCommand` 启动完整的规则服务，从封存、核对、恢复一直走到重新领取，并核对封存期间就绪正常、输出中没有口令。

**第一轮独立审查。** 两项阻断、六条建议，全部采纳。代码问题都先写用例，在当时的代码上确认失败，再修复。

| 发现 | 修复前的失败 | 修复 |
|---|---|---|
| 副本重连到另一套 NATS 后又连回来，恢复后把那边的序号记到现有流上 | `TestIntakeExitsWhenMoved`：已完成位置由 1 变成 5，副本没有退出。`TestRecoveryMovedReplica`：没有要求退出 | 巡检看到的流不同时先封存，随后退出，封存写不进去也一样。退出之前核对完全部来源。没有巡检就连回来的情况由手册规定先重新启动，`inspect` 给出提示 |
| 重建的流没有预建消费者时，一条流封存挡住全部分区 | `TestIntakeSealedPartition/没有消费者`：20 秒内副本没有就绪 | 创建消费者与领取用同一条件，只剩封存错误且至少一条流没有封存时继续 |
| 恢复时在事务中查询 NATS，违反 PG-43 | `TestRecoverySamplesOutsideTransaction`：NATS 没有应答期间一直占着登记的行锁 | 事务之外查询，锁定之后重新计算摘要并比较，界限的时刻取在查询之后 |
| 一条须先重建的流使整次恢复失败 | `TestRecoverySkipsUnavailableStream`：恢复返回错误 | 跳过这一条并在输出中写明原因，其余照常恢复 |
| 审计内容与上一版本的界限没有用例 | 去掉操作人、摘要或 `resolve()` 后没有用例失败 | `TestRecoveryDigest` 核对审计内容，增加 `TestRecoveryFromLegacyReplica` |
| 手册缺少 Kubernetes 下核对连接的方法 | 不适用 | 补上监控端口的转发与逐个节点查询 |
| 告警与手册写成“停止领取和处理” | 不适用 | 改写告警、指标说明与手册。规则文件只有一份，Compose 直接挂载，Helm 不含告警规则 |
| 封存期间反复重启会消耗投递次数 | 临时用例反复重启副本：第 1～5 次启动各处理一次，第 6 次投递不再处理，直接转入死信 | 手册提醒封存期间不要反复重启。临时用例每次要等 30 秒，没有保留 |

**第二轮独立审查。** 实现与运维部分通过，没有阻断，第一轮的发现都已解决。模型语义通过，模型检查的耗时和内存为阻断，处理见下文「模型」。其余建议全部采纳：

| 发现 | 处理 |
|---|---|
| 窗口结算比巡检频繁，先看到流不同并写入封存时，没有标记本副本 | 结算取样后同样标记，不再接受登记，由下一次巡检退出。`TestRecoveryMovedSettlement` 在修复前失败：恢复之后别处的序号登记成功 |
| 全部封存时创建消费者、核对超时时退出，这两个分支没有用例 | 增加 `TestIntakeConsumerCreation` 与 `TestIntakeRenewedBeforeTimeout`，去掉保护后都失败 |
| `apply` 成功后，输出中的提示像是还没有恢复。有来源跳过时，用同一摘要重试会报「摘要不符」 | 提示改为说明恢复之前要做的事，手册说明第二种情况 |
| 手册要求重新启动的步骤会让人反复重启 | 写明地址改正之后已经重新启动过的不必再做 |
| `UNLOCATED_LOSS` 使全部流封存时，运行中的副本不会停止领取，手册写成了停止 | 手册与设计区分两种原因，并提醒这时重新启动会使 `DOMAIN`、`TIMERS` 停止领取 |
| 剩余风险写得不全 | 补上封存没有写成就退出、已经因为重建而封存两种情况，以及可供排查的迹象 |

上述修改之后，规则模块的集成测试、相关包的单元测试（带竞态检测）和 `lint-focus` 通过。

`EVENTS_{p}` 封存期间，命中窗口规则的上报不会部分触发：一条上报命中的规则一起求值、一次提交，窗口规则不能核对来源时整条等待。只命中不依赖窗口的规则时才照常触发。手册与规则设计按这一行为描述。

**模型。** `make tla` 的全部主题都符合预期。原有 9 个反例仍违反原来的性质，新增 2 个反例违反 `Whole`。临时去掉 `Stray`、`Return` 与 `Restart` 复跑，原有 9 个反例不变，新增的 2 个不再违反，说明两者互不依赖。

增加重连的路径后，主配置有 2,809,135 个状态，按 `scripts/check-tla.sh` 的参数（单线程、512 MB 堆）要跑 26～28 分钟，三次中有一次内存不足退出，而 CI 的文档作业限时 20 分钟。处理过的消息不影响结论，因此模型只保存还没有处理的消息，状态数降到 767,360，主配置用时约 5 分钟。以 2 个模块并行跑完全部主题用时 876 秒。这项改写由第二轮审查者提出。它使阻断问题在两轮审查之后仍需确认，经仓库所有者同意，另由一位没有参与的审查者只对这项改写再复核一次。

- TLA+ 范围（rule-gap）：只改 `SourceRecovery`，增加行为或与实现对应，另有一项等价的改写。三条性质的含义没有改变，参与者、故障次数和原有的公平性没有删减，`WindowGap` 没有改动。`Start` 在封存时可以记下现有流并领取，也可以不领取，对应多条流共用的拉取开关。增加 `Stray` 与 `Return`：运行中的副本断线后连到别处，带着那里的投递连回来，原来只有清空内存的 `Misroute`。`Inspect` 在连到的流与首次核对时不同时封存并退出。`Recover` 增加两个前提，对应手册步骤：没有副本还连在别处，没有巡检就连回来的副本已经重新启动。反例 `moved` 去掉看到不同就退出，`restart` 去掉恢复之前的重新启动。等价的改写用 `left` 代替 `sent` 与 `handled`，`Whole` 相应写成 `due = {}`。其间没有任何副本巡检到的两种情况见规则设计的剩余风险。
- TLA+ 独立审查（rule-gap）：通过，经独立审查。第二轮由未参与实现的审查者复跑主题全部配置，确认新路径覆盖第一轮发现的问题，11 个反例都因各自声明的性质失败，性质与公平性没有放宽。等价改写由另一位审查者复核：新旧模型在同一模块中同步运行，逐步核对每个动作能否执行、是否改变变量以及 `Whole` 的取值，主配置 2,809,135 个状态全部一致，故意改错 11 处都被发现。
- TLA+ 版本（rule-gap）：7804f2df2b5f85f75da3d02ed1bf4c24e522c8185fbdf1bcca2ba846af1074c6

**手册实跑。** 第一轮审查之前执行过一次。在独立的 Compose 项目中只启动 PostgreSQL、Valkey、两套 NATS 和 `rule-eval`，使用仓库的 NATS 授权和最小权限账号，数据放在内存盘。手册中的 Compose 命令和 SQL 取自原文逐段执行，NATS 监控端口换成隔离环境的端口。PromQL 没有 Prometheus 可用，以 `/metrics` 中的同名指标核对。

| 情形 | 结果 |
|---|---|
| 整套 NATS 换新 | 12 条登记全部封存，`/readyz` 为 200。核对得到 12 条 `REPLACE_STREAM`。错误的摘要退出码为 1。恢复后约 7 秒全部重新领取，重复执行返回空列表。审计已经发布 |
| 只重建 `EVENTS_3` | 副本当时自行重启一次，其余 7 个分区继续领取。恢复后不再重启，封存指标在下一次巡检后消失，用时 47 秒 |
| 连错 NATS 后改正 | 改正之前列出错误的地址和 `REPLACE_STREAM`。改正之后为 `KEEP_POSITION`，旧摘要被拒绝。恢复后 7 秒内全部重新领取 |

输出和日志中没有口令。旧副本退出后由 Docker 按 `restart: unless-stopped` 重新启动，Kubernetes 的 Deployment 同样如此。

两轮审查的修改完成后，在隔离的全栈环境中再执行一次 `KEEP_POSITION` 的步骤。封存由手工修改测试环境的登记造成，其余按手册执行：`inspect` 列出处理方式和说明，重新启动 `rule-eval` 后再核对，摘要不变，错误的摘要退出码为 1，恢复后不再有封存的登记。随后执行一轮冒烟负载，`EVENTS_3` 的已完成位置由 190 推进到 251，上行、指令和在线状态对账没有差异。

**启动耗时。** 同一台机器、同一脚本、单调时钟，从容器启动算起：

| 版本 | 次数 | 就绪 | 全部消费者开始领取 |
|---|---|---|---|
| 修改前 | 10 | 9 次 1,070～1,120 ms，1 次 100 ms | 80～130 ms |
| 修改后 | 6 | 1,070～1,110 ms | 130～140 ms |

就绪多为 1.1 秒，是因为第一次探测早于就绪，而检查结果缓存 1 秒，前后相同。开始领取推后约 50 毫秒，用于首次核对。

**已执行的检查**：规则模块单元测试（带竞态检测）与集成测试全部通过，`lint-focus`、`lint-arch`、`lint-sql`、`lint-test`、`docs-lint`、`verify-observability-rules.sh --grafana` 通过。

**最后一轮。** 按 0371、0372、0373、0379、0387～0391 与 0393 的累计改动执行：

| 检查 | 结果 |
|---|---|
| `make generate`、`make lint-breaking` | 生成代码没有相关变化，proto 兼容 |
| 无分片的 `make test-integration` | 通过，313 个包，786 秒。此前一轮查出 0371 的两处遗漏，见[该记录](0371-pgbouncer-startup-params.md) |
| `make lint-helm` | 通过 |
| `make tla` | 全部主题 828 项符合预期 |
| 隔离全栈带数据升级 | 通过，迁移正常，245 秒 |
| `make smoke` | 22 项通过 |
| `make load SCENARIO=smoke` | 386 条上行、60 条指令和在线状态对账没有差异 |
| `TestP3OfflineDuration` | 0390 之前的版本失败，执行记录显示 `CONNECTIVITY_CHANGED`，此后的版本通过 |
| `make ci` | 通过，110 秒，变更行覆盖率 94.89% |

没有在两台主机上压测，0379 的 G7 仍待确认。也没有同时运行新旧两个版本的程序。

### 2.4 遗留问题

- 一个分区封存时，同一消费组的其他分区会变慢，约 2～3 秒才处理一批。消费者只能整体暂停，这是原有行为，已登记到[未解决的问题](open-issues.md)。
- 副本重连到另一套 NATS 又连回来，其间没有任何副本巡检到，或者封存没有写成时，那边的序号可能已经登记而没有告警，见[规则设计](design/rule.md) §10.5 的剩余风险。
- 首次核对因封存以外的原因一直失败时，副本就绪但不领取，没有专门的告警，见[规则设计](design/rule.md) §10.5 的剩余风险。
- `kubectl exec` 与手册中其他 Kubernetes 命令没有集群可以执行，只在容器内运行过等价的命令，并用构造的数据核对过 `jq` 表达式。
- 顺带登记了处理器写来源证明超时一次就触发 critical 告警的问题，与本次改动无关。
- 另外登记了两条与本次改动无关的问题：停用租户后规则事件转入死信、托管策略的释放一直重试，以及删除整个包目录后 `make test-focus` 不能运行。
