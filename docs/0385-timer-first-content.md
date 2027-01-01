# 0385 定时器同一版本以首次登记为准

| 项目 | 内容 |
|---|---|
| 编号 | 0385 |
| 日期 | 2027-01-01 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [0304](0304-counterexample-followup.md)、[0382](0382-adr-review.md)、[ADR-0083](adr/0083-timer-first-content.md)、[scheduler 设计](design/scheduler.md)第 5.3、6.1 节 |

## 一、计划

### 1.1 背景与目标

[反例清单](design/counterexample-backlog.md)第 04、05 条指出，同一版本允许改内容时会出现两种错误：已到期、尚未扫描的旧 ID 被替换后不再投递，或扫描已读出旧页后新旧 ID 都投递。此外，应答丢失后重试同一批 `[A, B]` 会再次用 A 覆盖 B，并分配新 ID。

ADR-0076 提议为每条登记保存持久的意图标识和回执。0382 评审时退回，原因是 processor 没有数据库，不能持久化标识，并要求先与更简单的做法比较。

目标是同一版本无论怎样重试、拆批或乱序，结果都确定，不丢失也不增加触发，调用方不用保存额外状态。

仓库所有者于 2027-01-01 把这组并行改动的取舍全部委托给代理判断，本次判重方式据此决定。

### 1.2 范围

- 做：修改 `ScheduleTimers` 同版再登记的判定，补充模型、用例和 ADR-0083，同步设计、规范与契约注释。
- 不做：不修改四个调用方，不删除 `ScheduleTimerIntents` 与 `timer_receipt`。

### 1.3 方案要点

版本等于最高版本时只看锁内的主库时刻，不比较内容。未到期返回 `UNCHANGED` 和原 ID，已到期、已标记或已取消返回 `SUPERSEDED`。到期时间和载荷要变就必须升版。

到期后不再返回原 ID，是因为 command 在发现会话已上线后登记补发，靠返回值判断这个版本还会不会触发。到期消息已经处理完、尚未标记时，原来返回 `UNCHANGED`，新入队的指令因此没有触发点。备选方案与比较见 ADR-0083。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | scheduler。command、rule、alarm、processor 的代码不变，同版重试的返回值按 ADR-0083 变化 |
| API / proto | 内部接口 `ScheduleTimers` 的字段与枚举不变，返回值含义按 ADR-0083 收紧，只改注释 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无。全部 scheduler 副本升级后才具备新保证 |

### 1.5 风险与回滚

- rule、alarm 在到期后重试会得到 `SUPERSEDED`，转入已有的 `GetTimer` 核对。rule 每 5 秒查一次直到标记完成，结算最多晚约 5 秒。
- 滚动升级期间旧副本仍按原规则替换，与升级前的行为相同，不产生新的错误。回退代码即恢复原规则，没有数据需要处理。

### 1.6 验证方式

先改模型，确认默认配置同时满足两条原本冲突的性质，被否决的做法各有反例。再用旧实现运行新用例，确认因预期原因失败。然后运行 scheduler 单测、fuzz、集成和跨进程故障用例，以及 command 单测。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `services/scheduler/internal/biz/decide.go`、`register.go` | `Decide` 先处理同版再登记。意图入口改用 `decideIntent`，行为不变 |
| 修改 | `services/scheduler/internal/biz/*_test.go` | 判定表、参考模型和重试用例。新增 `TestSameVersionKeepsFirst`，覆盖整批、拆批与乱序重试 |
| 修改 | `services/scheduler/internal/data/*_integration_test.go` | 旧页读出后、标记前的同版再登记。证据字节用例改为逐次升版 |
| 修改 | `test/integration/scheduler/recovery_integration_test.go` | NATS 断开期间，到期后的重试得到 `SUPERSEDED` |
| 修改 | `services/command/internal/biz/usecase_test.go` | 新增 `TestResendKeepsHead`。队首定时器还会触发时不改用指令键 |
| 修改 | `api/proto/iot/scheduler/v1/internal_service.proto` 及生成代码 | 只改注释 |
| 新增 | `docs/design/tla/command/TimerResend*` | 核对 command 补发依赖的返回值，含两条反例 |
| 修改 | `docs/design/tla/command/TimerDispatch*` | 默认不允许同版替换，并检查原本冲突的两条性质。原行为保留在三个对照配置中 |
| 新增 | `docs/adr/0083-timer-first-content.md` | 判重方式、备选方案与各调用方的影响 |
| 修改 | `docs/adr/0076-timer-intent-receipts.md`、`docs/adr/README.md` | 0076 改为已否决，登记 0083 |
| 修改 | `docs/design/`、`docs/standards/api-design.md` | 登记规则、返回值、重试要求与模型说明 |
| 修改 | `docs/open-issues.md`、`docs/design/counterexample-backlog.md`、`CHANGELOG.md` | 删除已修复的条目，登记后续删除 |

### 2.2 与计划的偏差

独立审查没有发现阻断问题，按意见补充了以下内容：

- 新增混跑模型配置。默认配置收紧后，原来没有一份配置检查旧副本仍允许同版改内容时的取消、补投与标记。
- 在 ADR、command 设计和模型中写明两处边界：队首已到期但投递停顿时，新入队的指令可能先写出；补登记队首键得到 `SUPERSEDED` 时不会换键。前者要同时遇到上线较慢和分片停顿，消除它需要给续批起点增加一层回退，没有在本次处理。后者是原有缺口，登记到[未解决的问题](open-issues.md)。
- 为 `FuzzTimerModel` 增加一条固定种子，平时的单测也能拦住旧规则和按内容判重。
- 更正数据面契约、processor 设计和注释中残留的旧说法。

### 2.3 验证结果

- **模型**：`make tla SPEC=command` 的 63 个配置全部符合预期，16 个正常配置通过，47 个反例命中。`TimerDispatch` 默认配置 1554 个状态，混跑配置 2718 个状态，`TimerResend` 94 个状态。
- **旧实现运行新用例**：`TestDecide`、`TestBatchOrderAndSupplement`、`TestSameVersionKeepsFirst` 与 `TestPostgres/write` 失败，最后一项期望 `superseded`，实际得到 `replaced` 和两个新 ID。`FuzzTimerModel` 的新种子在允许同版替换、按内容判重两种改法下都失败。
- **单测**：scheduler 全部单测（`-race -shuffle=on`）和 command 内部单测通过。`FuzzTimerModel` 运行 20 秒，执行 293,051 次，没有失败。
- **集成**：scheduler 的 data、server、service 与进程强杀用例通过，`test/integration/scheduler` 通过。
- **契约**：`make generate` 后只有注释变化，`make lint-breaking` 通过。
- TLA+ 范围（command）：`TimerDispatch` 默认不再允许同版替换，与实现一致，因此能同时检查 `MaturedRetained` 与 `OnlyReplacementFires`。原行为由 `Fault="sameVersion"` 开启，用于 before-due 对照和两条反例，性质的表达式没有改动，`replaced` 增加到期前升版的情形。混跑配置在完整的 `Spec` 下保留原来的三条性质。升版、取消、换主和故障交错都保留。
- TLA+ 独立审查（command）：通过，由未参与实现的代理核对差异、调用方与反例轨迹，确认没有删去性质，`Fault="none"` 排除的动作与实现一致，两条新反例因预期原因命中，并预先核对了增加混跑配置后的版本。
- TLA+ 版本（command）：9d3cab6bd76a7cbad8848f705fe53c4cb4f0ed319754fafa5ca082206168713f
- 全仓集成、全栈冒烟和 `make ci` 与同批的 0383、0384、0386 合并后统一执行，结果见该批最后一份记录。

### 2.4 遗留问题与后续事项

- `ScheduleTimerIntents` 与 `timer_receipt` 没有调用方，等待删除。删表须先由仓库所有者确认，已登记到[未解决的问题](open-issues.md)。
- 没有回溯核查升级前因同版替换丢失的触发。软件尚未发布，没有需要修复的历史数据。
