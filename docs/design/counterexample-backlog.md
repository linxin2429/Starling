# 反例治理待实施清单

基线为 2026-12-29 合入的 [0304](../0304-counterexample-followup.md)（`ee93795a`）。[原清单](tla/findings.md)记录故障怎样发生，本页跟踪还要做什么、用什么证据验收。编号链接到原始反例配置，[复现方法](tla/README.md#运行与复现)见验证索引。多条反例可能来自同一机制。

**优先推进接入节点写入隔离。** 现有系统的 10 条路径中，01 已修复空批错误，仍需核查历史残留。03 已由 [0386](../0386-connector-lease.md) 修复，04、05 已由 [0385](../0385-timer-first-content.md) 修复，06、07 已由 [0389](../0389-offline-command-dedup.md) 修复，都要等相关服务的全部副本升级后生效。08 已按 [ADR-0082](../adr/0082-outbox-handover-overlap.md) 接受为边界。09、10 已修复，分别见 [ADR-0084](../adr/0084-client-side-delivery-limit.md) 和 [TD-25](../standards/database-tdengine.md)。只有 02 尚缺完整的生产保证。11～19 属于 P4，20～22 保留现有机制。

| 建议顺序 | 涉及编号 | 当前可推进的工作 |
|---|---|---|
| P0 接入节点 | 02 | 统计节点回收后的残留条目，决定是否仍需写入截止 |
| P1 历史核对 | 01 | 确定历史残留的核查依据 |
| P1 消息可靠性 | 22 | 演练丢失 durable |
| P4 专项交付 | 11～19 | 沿用已有任务和验收编号。注销清理、OTA、历史重算有明确的上线阻断条件 |
| 持续回归 | 20、21 | 保留乱序合并与并发准入语义，复测首报、熔断和半开 |

这里的 P0、P1 表示治理优先级，P4 沿用项目实施阶段。相关 ADR 于 2027-01-01 [评审](../0382-adr-review.md)：0069、0070、0071、0082 已接受，0072 已退回修改，0076、0077 已否决，0083 随后接受。任务完成时，在对应条目补上实现记录、实际启用范围和验收结果，明确哪些调用方或环境仍未覆盖。

## 1. 接入节点回收与定时器登记

### Connector 写入隔离

[当前实现](connector.md#610-节点租约与回收者)已禁止驱动在应答未知时自动重发节点写入。首次写入仍可能迟到。[三主三从验证](../../test/chaos/connector/lease_integration_test.go)中，暂停复制后由旧主执行的新墓碑得不到从库确认，在三次换主后均丢失，已确认的对照墓碑仍在。各容器共用宿主机时钟。

| 编号 | 风险 | 进展与验收 |
|---|---|---|
| [02](tla/access/NodeLease.inflight.violation.cfg) | 回收后旧登记或补写恢复了无索引的会话。迟到的旧移除还可能删掉新连接的索引 | 残留条目不再压掉离线事件，但仍使下行指向已退出的节点，直到设备下次上线。若采用写入截止，由目标分片在实际执行时核对写入资格，隔离同设备未决登记与移除。回收或重连后才放行旧命令，核对旧会话没有恢复，新会话及其索引仍匹配 |
| [03](tla/access/NodeLease.expired.violation.cfg) | 旧进程在 24 小时墓碑过期或换主丢写后，把缺键当成可续租 | 已由 [0386](../0386-connector-lease.md) 修复。墓碑经从库确认后才清理会话，缺键且距上次签发满 12 小时拒绝续约。[换主用例](../../services/connector/internal/data/registry/tombstone_integration_test.go)和长暂停用例已覆盖，仍须在全部 connector 升级后复查 |

[processor](processor.md#67-连接状态与离线防抖) 因设备已重连而不发离线事件之前，会核对会话所在节点的租约。租约无效时照常发出旧会话的 `OFFLINE`，设备不会因残留条目一直显示在线。

**下一步**　统计残留条目的数量和来源，判断是否仍需要 [ADR-0072](../adr/0072-connector-write-lease.md) 的跨分片写入截止。若仍依赖时间截止，在不同宿主上核实分片时差、回拨及切换期间的时钟行为。混跑结束后核实旧进程和旧命令均已退出，复查残留，再按 [G4、G7](connector.md#2-目标)复测 5 万会话回收和 10 万连接。

### Scheduler 登记与投递

| 编号 | 原来的顺序 | 现行处理 |
|---|---|---|
| [04](tla/command/TimerDispatch.matured.violation.cfg) | 同版本替换先提交，丢失已到期且尚未扫描的旧 ID | 已修复。同一版本以首次登记为准，已到期后再登记返回 `SUPERSEDED`，旧 ID 照常投递 |
| [05](tla/command/TimerDispatch.replacement.violation.cfg) | 扫描先取到旧页，同版本替换提交后新旧 ID 都可能投递 | 已修复。同版本不再分配新 ID。升版后新旧两个 ID 仍可能都投递，由登记方按业务状态复核 |

规则与各登记方的影响见 [ADR-0083](../adr/0083-timer-first-content.md)，验证见 [0385](../0385-timer-first-content.md)。全部 scheduler 副本升级后才具备上述保证。逐条意图的 `ScheduleTimerIntents` 已否决，尚待删除，登记在[未解决的问题](../open-issues.md)。

## 2. 指令、消息和归档

### 设备非幂等操作

已由 [0389](../0389-offline-command-dedup.md) 修复。服务调用的写出结果未知后，command 不再重发，一条指令至多写入设备连接一次，结论不依赖设备的去重记录（[ADR-0085](../adr/0085-unknown-service-call-no-resend.md)）。属性设置和属性获取重复执行的结果相同，仍会重发。自定义下行保持接口已写明的至少一次。须在全部 command 副本升级后生效。

| 编号 | 原路径 | 验收证据 |
|---|---|---|
| [06](tla/command/DownlinkWindow.delay.violation.cfg) | 平台在十分钟内入队，设备实际收到补发时去重记录已过期 | [ServiceOnce](tla/command/ServiceOnce.tla) 检查占用、崩溃、停顿和两次请求。[故障用例](../../services/command/server/faults_integration_test.go)在真实 NATS 上丢弃回执、断开连接，设备均只收到一次 |
| [07](tla/command/DownlinkWindow.eviction.violation.cfg) | 条数或字节上限使完成记录提前淘汰，重启也可能丢失记录 | 同上。[单元测试](../../services/command/internal/biz/usecase_test.go)覆盖定时重试、上线补发、终结扫描和崩溃接管，写出次数均为 1 |

平台的保证止于写入设备连接，以下情形由业务处理：

- **调用方重新创建指令。** 新指令的 `id` 不同，设备不会当作重复。调用方先查看迟到的回证并核对设备状态，再决定是否重新调用。
- **业务需要安全重试。** 把业务序号或操作号定义为服务的输入参数，设备把它与业务效果一起持久化，见 [SDK 计量示例](../../sdk/device-go/business_sequence_test.go)。
- **外部执行器已经动作、设备尚未记下结果就掉电。** 须由硬件提供去重或权威的结果查询，两者都没有时只能人工核实。

### 死信和跨任期归档

| 编号 | 已复现的结果 | 待实施与验收 |
|---|---|---|
| [09](tla/messaging/DeadLetter.advisory.violation.cfg) | 服务端限制投递次数时，末次转存与通告补转均失败，pending 为零且 DLQ 为空 | 已由 [0387](../0387-dead-letter-hold.md) 修复，适用于全部启用 DLQ 的消费者。服务端不再限制次数，原消息保留到死信写入。已覆盖死信流拒收后恢复、最后一次处理时退出、回执丢失和旧上限原地取消。原消息超过保留期仍会丢失，持续失败时按[手册](../ops/runbooks/mq/iot-mq-dlq-unconfirmed.md)处理 |
| [10](tla/ingest/CommandHistory.inflight.violation.cfg) | 同一指令共用一行时，在驱动边界阻塞旧写，真实 TDengine 中修订 6 被迟到的 5 覆盖 | 已由 [0388](../0388-command-archive.md) 修复。每个修订写自己的一行，查询取最大修订，写入不再依赖选主和顺序。已覆盖乱序、重投、死信重放和超时后才生效的写入 |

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
