# 反例治理待实施清单

基线为 2026-12-29 合入的 [0304](../0304-counterexample-followup.md)（`ee93795a`）。[原清单](tla/findings.md)记录故障怎样发生，本页跟踪还要做什么、用什么证据验收。编号链接到原始反例配置，[复现方法](tla/README.md#运行与复现)见验证索引。多条反例可能来自同一机制。

**优先推进接入节点写入隔离和定时器调用方迁移。** 现有系统的 10 条路径中，01 已修复空批错误，仍需核查历史残留。08 已按 [ADR-0082](../adr/0082-outbox-handover-overlap.md) 接受为边界。02～07、09、10 共 8 条尚缺完整的生产保证。11～19 属于 P4，20～22 保留现有机制。

| 建议顺序 | 涉及编号 | 当前可推进的工作 |
|---|---|---|
| P0 接入与定时器 | 02～05 | 先做接入节点的三项小改进，并对「同版首个内容生效」建模，再重新提交 ADR-0072、ADR-0076。暂不切换旧调用方 |
| P1 指令、归档和历史核对 | 06、07、10、01 | 分别确定设备执行结果、存储旧写结果和历史残留的核查依据 |
| P1 消息可靠性 | 09、22 | 按消费者补齐恢复依据，演练丢失 durable |
| P4 专项交付 | 11～19 | 沿用已有任务和验收编号。注销清理、OTA、历史重算有明确的上线阻断条件 |
| 持续回归 | 20、21 | 保留乱序合并与并发准入语义，复测首报、熔断和半开 |

这里的 P0、P1 表示治理优先级，P4 沿用项目实施阶段。相关 ADR 于 2027-01-01 [评审](../0382-adr-review.md)：0069、0070、0071、0082 已接受，0072、0076 已退回修改，0077 已否决。任务完成时，在对应条目补上实现记录、实际启用范围和验收结果，明确哪些调用方或环境仍未覆盖。

## 1. 接入节点回收与定时器登记

### Connector 写入隔离

[当前实现](connector.md#610-节点租约与回收者)已禁止驱动在应答未知时自动重发节点写入。首次写入仍可能迟到。[三主三从验证](../../test/chaos/connector/lease_integration_test.go)中，暂停复制后由旧主确认并读回的新墓碑在三次换主后均丢失，已复制的对照墓碑仍在。各容器共用宿主机时钟。

| 编号 | 尚存风险 | 待实施与验收 |
|---|---|---|
| [02](tla/access/NodeLease.inflight.violation.cfg) | 回收后旧登记或补写恢复了无索引的会话。迟到的旧移除还可能删掉新连接的索引 | 由目标分片在实际执行时核对写入资格，隔离同设备未决登记与移除。回收或重连后才放行旧命令，核对旧会话没有恢复，新会话及其索引仍匹配 |
| [03](tla/access/NodeLease.expired.violation.cfg) | 旧进程在 24 小时墓碑过期或换主丢写后，把缺键当成可续租 | 区分首次创建、续租和失效实例，拒绝过旧身份。覆盖长暂停、启动应答丢失和切主，验证新主首次受理写入前就能阻止旧实例恢复资格 |

**墓碑丢失的后果更严重**　旧实例重新取得租约后，对账只补回条目，不补发 `CONNECT`。此时回收者已发出离线事件，设备实际在线却一直显示离线，直到下一次重连。这一结论来自代码核对，还没有用例复现。

**下一步**　[ADR-0072](../adr/0072-connector-write-lease.md) 已退回，因为异步复制下不能假定墓碑始终存在。先完成评审意见中的三项改进，各附换主或长暂停用例：

1. 立碑经 `persist` 写入，副本确认落盘后才开始清理，遇到已有墓碑也重新确认。
2. processor 因设备已重连而不发离线事件之前，确认会话所在节点的租约仍然有效。
3. 签发满 12 小时拒绝续约。

完成后再判断是否仍需要跨分片的写入截止。若仍依赖时间截止，在不同宿主上核实分片时差、回拨及切换期间的时钟行为。混跑结束后核实旧进程和旧命令均已退出，复查残留，再按 [G4、G7](connector.md#2-目标)复测 5 万会话回收和 10 万连接。

### Scheduler 登记与投递

新版 [ScheduleTimerIntents](../../api/proto/iot/scheduler/v1/internal_service.proto) 已实现锁内主库取时、持久回执和同事务补投。两种入口共用扫描复核。新权限 `scheduler:timer:scheduleIntents` 默认未授予，现有四个调用方仍使用 `ScheduleTimers`。

| 编号 | 同版本替换的顺序 | 待实施与验收 |
|---|---|---|
| [04](tla/command/TimerDispatch.matured.violation.cfg) | 替换先提交，旧入口会丢失已到期且尚未扫描的旧 ID | 迁移登记方并核对历史遗漏。同一业务键的 A、B 在同一租户事务中依次裁决、一起提交。丢失回复后换副本、拆批重试 A，已生效的 A 不覆盖 B，不生成额外 ID |
| [05](tla/command/TimerDispatch.replacement.violation.cfg) | 扫描先取到旧页，替换提交后新旧 ID 都可能投递 | 按业务状态处理两个 ID 的乱序和重复。验证旧页不能标记新行、整页候选失效后仍能扫描后续稳定行，锁超时不推进水位。分别核对消息投递和下游业务效果 |

按[登记判定规则](scheduler.md#53-判定规则)核实两条路径。以成功事务锁内读到的主库时刻为准。到期前裁决、到期后提交仍只投新 ID。裁决时已到期则保留旧 ID 的投递依据，旧页和补投沿用同一 `fire_id`。

**先定判重方式**　[ADR-0070](../adr/0070-matured-timer-replacement.md) 已接受，已到期 ID 的投递依据须保留。[ADR-0076](../adr/0076-timer-intent-receipts.md) 的逐条意图已退回，须先与「同版首个内容生效，不同内容返回 `SUPERSEDED`」比较。后者可能不需要回执，也不需要改造调用方，前提是 command 续批在 PubAck 与标记之间不会漏触发，须建模确认。若比较后仍采用逐条意图，先按评审意见修改 ADR，再按以下顺序准备切换。

1. 调用方将 UUIDv7 `intent_id`、完整规格与业务决定一同持久化。跨租户部分提交、超时及重投都沿用原值。配额拒绝没有回执，同一业务键先结清未知结果或用递增版本隔离后继。
2. 用标识时间 T 和锁内主库时刻 D 核对受理窗 `T − 1h ≤ D < T + 25h`。超窗未决时先查业务事实，禁止换号或降级重发。验证主库换主、回拨及回执丢失时如何停写、核对和恢复。
3. 先前滚迁移 `timer_receipt`，升级全部登记和扫描副本。按调用方冻结旧登记与重试，查清积压、死信，排空旧事务和已读页。核准后分别授权，避免同一业务键混用两种入口。回退时先停新调用、确认在途结果，保留回执、定时器和 outbox。

| 登记方 | 新旧消息交错时核查的业务结果 |
|---|---|
| [processor](../../services/processor/internal/data/scheduler.go) | 晚于到期时刻加 1 秒才重连时，保留旧连接应有的 OFFLINE 事件。device 按 epoch 合并，不回退新连接的当前状态 |
| [command](../../services/command/internal/data/scheduler.go) | 旧超时或补发事件不终止新状态、不重复触发执行 |
| [rule](../../services/rule/internal/data/workflow/scheduler.go) | 已完成或已切换的等待不被重复推进 |
| [alarm](../../services/alarm/internal/data/scheduler.go) | 旧事件不重复升级或恢复告警 |

**容量与故障验收**　若采用回执，按设计日量 930 万条、保留 25 小时估算约 970 万行，持续每秒 1700 个新意图、保留 26 小时的上界约 1.59 亿行。按实际分布测表、索引、WAL、锁等待和清理追赶。按 [G1、G2、G3、G5、G6](scheduler.md#2-目标)核对 10 万条定时器故障恢复、版本与重投、双副本并发。复测到期时延 P99 小于 1 秒，登记和取消各 1700 条/秒时调用 P99 小于 100 毫秒。

## 2. 指令、消息和归档

### 设备非幂等操作

[SDK 计量示例](../../sdk/device-go/business_sequence_test.go)将业务序号、累计值和结果一起持久化。默认 SDK 去重和平台重发策略未改变。外部执行器已经动作、设备尚未记下结果就掉电的情形，仍须由硬件提供去重或权威结果查询。

| 编号 | 尚存风险 | 待实施与验收 |
|---|---|---|
| [06](tla/command/DownlinkWindow.delay.violation.cfg) | 平台在十分钟内入队，设备实际收到补发时去重记录已过期 | [command](../../services/command/internal/biz/dispatch.go)、[connector](../../services/connector/internal/biz/downlink/delivery.go) 和设备区分传输 ID 与业务身份。超时、断连、504 后先核实原操作。覆盖应答丢失和长时离线，无法判断结果时保留未决状态，不换业务身份盲目重发 |
| [07](tla/command/DownlinkWindow.eviction.violation.cfg) | 条数或字节上限使完成记录提前淘汰，重启也可能丢失记录 | 业务效果与结果能同写时持久判重。验证缓存淘汰、掉电、空间耗尽、同步失败、乱序、跳号及同序号异参。核对恢复后的实际累计或硬件效果，同一业务操作不得重复生效 |

### 死信和跨任期归档

| 编号 | 已复现的结果 | 待实施与验收 |
|---|---|---|
| [09](tla/messaging/DeadLetter.advisory.violation.cfg) | 末次转存与通告补转均失败时，pending 可为零且 DLQ 为空。已有告警和部分源序号证据 | 按消费者列出接管凭证。缺少可信来源的完整性链路补持久补偿。验证通告丢失、首次抓取前退出、原件过期和应答丢失。按[恢复手册](../ops/runbooks/mq/iot-mq-dlq-unconfirmed.md)逐段核对，重放不重复业务效果，无法恢复时记录损失 |
| [10](tla/ingest/CommandHistory.inflight.violation.cfg) | 在驱动边界阻塞旧写，真实 TDengine 中修订 6 被迟到的 5 覆盖。现有[核对 SQL](../ops/command-log-check.sql)使用两份只读投影 | 失权后阻止新写，核实旧批、驱动及 DDL 重试的最终结果。接入真实 command 主库投影，验收自动对账与受控修复。覆盖缺行、重复、主键不符、修订超前或落后、同修订冲突和来源过期 |

10 的隔离演练使用固定的 command 投影。按[归档恢复手册](../ops/command-log-recovery.md)先确认旧写排空，再核对租户、设备、保留与清理范围，按权威快照修复、复读并留审计。断开连接或一次比对相符都无法证明旧写已结束。验收仍需覆盖真实断连和换主，保留曾经倒退的 G4 失败记录。

## 3. P4 待实施功能

按 [P4 交付条件](p4.md#54-反例对应的交付条件)和[专项验收](p4-acceptance.md)执行。**11、12 共同阻断相应注销清理，13 阻断 OTA，14 阻断历史重算。** 16、17 的设备协议语义已确认，见[协议](../protocol/device-protocol-v1.md)附录 B。

| 编号 | 功能及任务 | 待实施与验收证据 |
|---|---|---|
| [11](tla/purge/TenantProof.current.violation.cfg) | 注销证明 [PG4-02、PG4-03、PG4-09、PG4-12](p4-purge.md) | 按 [ADR-0069](../adr/0069-purge-completion-evidence.md) 核对 [purge.proto](../../api/proto/iot/common/v1/purge.proto) 的 `zero_deletion_verified`。逐批登记删除许可，结清后才能跨轮，切换主库后不能证明许可仍在时从首轮重做。E24 覆盖删除已提交但计数丢失、旧回执缺证明位。只有第二轮或第三轮阶段 1、2 全部参与方在同轮证明零删除才能推进，第三轮仍缺证则挂起。另验未到期的定时器回执和在途登记 |
| [12](tla/purge/PurgeFence.current.violation.cfg) | 清理后重建 [PG4-07、PG4-08、PG4-16](p4-purge.md) | E24 让一个副本持续漏读墓碑直到复查，分别延迟旧快照和旧写。全部写入者确认墓碑版本或被可靠隔离、存储结清旧写后才可删表。验证已确认的版本不回退，完成后重放不重建。失联后无法自动结清旧删除或旧写时，G5 不通过 |
| [13](tla/ota/UpgradeStage.current.violation.cfg) | OTA 灰度 [JB-3、JB-6、JB-8、JB-13](p4-jobs.md) 和 [OT-6～OT-8、OT-13](ota.md) | 按 [ADR-0071](../adr/0071-ota-stage-admission.md)，通知和主动查询覆盖的设备按并集占名额，准备结果未知时不提前退还，通知未写出时从 30 秒起退避补发。JB-3 现有代码把下次通知推到截止时刻，由 JB-6 修改。E15 仅给一个名额，让 A 准备后掉线、B 在线查询，核对两台设备、阶段占用、熔断与超时失败率 |
| [14](tla/edge/ReplayPage.deploy.violation.cfg) | 历史重算 [DP-8](p4-dataplane.md) | 写前核对结果摘要，变化即停。E08 更换脚本、写后退出、阻塞旧写直到修复开始，逐个核对实际影响的小时和日窗口，证明最终汇总修复晚于最后一次落盘 |
| [15](tla/edge/Renewal.revoked.violation.cfg) | 证书轮换 [CR-9、CR-10](p4-credentials.md) | 锁内检查旧证书自身的宽限状态，后继吊销不能恢复轮换资格。E04 覆盖并发与重复申请，核实退役时间、签发次数、绑定和 409 |
| [16](tla/edge/DeviceFile.delayed.violation.cfg) | 文件完成 [DO-11、DO-13](p4-device-ops.md) | 按每行到期时间推迟一小时清理，之后在锁内裁决。完成先提交按保留期处理，删除先提交不能复活。E10 验证同租户多行及两种顺序。按时收到但[积压过久仍失败](tla/edge/DeviceFile.late.violation.cfg)是协议写明的限制 |
| [17](tla/edge/TopologyOrder.tied.violation.cfg) | 拓扑与代注册 [GW-4、GW-11](p4-gateway.md) | 按同微秒首个成功提交裁决，已满足则成功，冲突回 409。E05 交换提交次序，核实[同刻代注册](tla/edge/Registration.tied.violation.cfg)至多换密钥一次，重投只回读。网关忽略过时应答，最新请求遇 409 用新 ID 重试 |
| [18](tla/ota/UsageDay.current.violation.cfg) | 日末用量 [QT-8、QT-12、QT-14](p4-quota.md) | 同租户同 UTC 日的消息数、字节数、点数和拒绝数逐列取最大值。E22 覆盖仅拒绝数增长、跨日迟刷、丢键及换主旧写最后落盘。证明旧写已排空或迟到覆盖能修复后再验 QT-G5。未采样且已丢失的量无法还原，不能据此计费 |
| [19](tla/alarm/QuotaSignal.gap.violation.cfg) | 配额告警 [QT-9、QT-8](p4-quota.md) | 先接通事件、策略和消费者对 data 来源及八个新增范围的校验。E22 逐范围输入 90%、缺测、80%、80%，只开警和解除各一次。缺测不解除，首个完整低值桶可解除，迟到旧高值不重开 |

## 4. 已修复项与持续验收

| 编号 | 保留的行为 | 仍需核对 |
|---|---|---|
| [08](tla/messaging/OutboxRelay.takeover.violation.cfg) | [Outbox 旧主](../../pkg/mq/outbox/relay.go)核验后失权，仍可发完已核验的一批。[ADR-0082](../adr/0082-outbox-handover-overlap.md) 接受这一重叠，由行锁、流去重和消费端幂等吸收 | 保留换主回归，核对旧主的下一批被拒绝、消费端只接管一次。新增消费者须遵守 MQ-33、MQ-34、MQ-36 |
| [01](tla/registry/DeletionWindow.contract.violation.cfg) | 产品删除空批已在原事务用新语句复核，[501 台并发回归](../../services/device/internal/data/product_deleted_integration_test.go)通过。首次立碑把删除时刻裁到最近 24 小时，再向前 5 分钟取严格下界 | 停旧消费者并排空在途批次后，按租户复查已有墓碑窗口。另验首批迟到超过 24 小时和恰在下界的设备。按[保留设备手册](../ops/runbooks/device/iot-device-retained-under-deleted-product.md)告警、核准处置，复核用量与审计。仍有竞态设备则 P-N-2 未通过 |
| [20](tla/registry/DeviceStatus.diagram.violation.cfg) | [设备首报](device.md#53-状态)可为在线、离线或休眠 | 交换同代提交顺序并重投。迟到上线可提前激活时间，不倒退较新的连接状态 |
| [21](tla/rule/ScriptBreaker.inflight.violation.cfg) | [脚本熔断](script.md)按副本、脚本键独立计数，默认连续五次资源失败后拒绝新批，已准入批次仍可失败 | G5 核实新批被拒、触发 `IotScriptCircuitOpen`，同租户另一产品的同版本号不受影响。资源类熔断 30 秒后以单条输入探测，再遇资源失败则重新打开，成功或普通失败则关闭，平台故障时保持半开 |
| [22](tla/operations/InterestCutover.disappeared.violation.cfg) | JetStream Interest 模式丢失 durable 后，重建消费者或收到重复确认都不能证明原件已恢复 | 演练[冻结发布与派发](../ops/runbooks/mq/iot-mq-pipeline-durable-missing.md)，区分 Pod 退出与 durable 丢失。按来源代、流和序号逐消费者核对，补齐可恢复消息或核准损失后再放流 |

## 5. 环境与验证缺口

[0304 验证记录](../0304-counterexample-followup.md#23-验证结果)中，集成测试 23 个模块通过 22 个。以下项目独立跟踪，不能由单元测试或模型结果代替。

| 待补验证 | 上次结果与下一步 |
|---|---|
| 脚本受限容器 | `TestWorkerContainer` 拉取 gcr.io 的固定 distroless 镜像超时。恢复镜像访问后重跑 services/script 集成测试，确认容器内向量实际执行 |
| 监控联验 | 已用 Prometheus v3.13.2 验证 MQ 规则。取得指定 v3.16.0 镜像后重跑 `scripts/verify-observability-rules.sh --grafana`，核实 Alertmanager 和 Grafana |
| 全栈冒烟 | Docker Hub 获取 Go 1.27.5 构建镜像元数据失败。恢复后在隔离环境依次执行 `make up`、`make seed`、`make load SCENARIO=smoke`，核对上行、指令及归档 |
| 并发稳定性 | apigw 曾降级、connector 曾出现 I/O 超时、scheduler 恢复测试曾遇到 1 秒登记超时。降低并发后通过，根因仍待查。在相同负载、原阈值下记录资源争用、依赖时延和失败顺序 |

### TLA+ 模型

- 不建模：本页只汇总原反例、实施状态和验收任务，不增加状态转换或并发协议。各模型的性质、参与者和未覆盖条件见[验证索引](tla/README.md)。
