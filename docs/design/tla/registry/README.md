# 身份、产品、设备与证书验证附录

## TLA+ 模型

在仓库根目录运行 `make tla SPEC=registry`。表中为 TLC 在默认配置下探索的不同状态数。9 份默认配置检查 21 条业务性质，逐条去掉保护后均命中指定反例。另有 2 条跨章节性质，仅在下节列出的附加条件下通过。保留全部保护并恢复原设计允许的时序后，两条性质都有反例。

| 设计依据 | 模型 | 参与者及边界 | 检查内容 | 状态数 |
|---|---|---|---|---:|
| [iam](../../iam.md) §6.1、§7.2 | [AccountAdmission](AccountAdmission.tla) | 1 用户、2 次普通申请、1 个会话名额，含锁定、禁用、删除、重置及改密 | 事务外检查与锁内复核、并发名额 | 654 |
| [iam](../../iam.md) §6.2、§6.3、§7.1～7.3，[ADR-0026](../../../adr/0026-session-refresh-family-and-revocation-fanout.md) | [SessionFamily](SessionFamily.tla) | 1 个既有会话、2 个页签、初始代及后续 2 代 | 宽限重发、租户停用水位、重放吊销与 outbox | 1503 |
| [iam](../../iam.md) §7.4 | [AppKeyLimit](AppKeyLimit.tla) | 1 个应用、1 个旧标识、2 次并发新增或轮换，含宽限、到期、删除 | 有效数量上限及旧项截止时间 | 814 |
| [product](../../product.md) §5.4、§6.2、§6.5、§6.7、§7 | [ProductVersions](ProductVersions.tla) | 1 个透传产品、1 个标识符、至多 3 个物模型版本、4 个脚本草稿修订号 | 兼容发布、草稿复核、发布与撤回 | 4575 |
| [product](../../product.md) §6.3，[ADR-0033](../../../adr/0033-product-config-distribution-and-cache-invalidation.md) | [ProductCache](ProductCache.tla) | 1 键、1 副本，创建前及 4 个已提交版本，同键回源合并，最多尝试 3 次 | 广播先到、旧快照迟到、负缓存、超时与重启 | 194 |
| [product](../../product.md) §6.5、附录 A P-N-2，[device](../../device.md) §6.5 | [DeletionWindow](DeletionWindow.tla) | 1 个已删除产品、至多 2 台设备，1 台一批，事件可重投 | 分批软删除、首次处理时间与重投窗口 | 39 |
| [device](../../device.md) §5.3、§6.4、§6.6、§7.1 | [DeviceStatus](DeviceStatus.tla) | 1 台设备、2 个 epoch、4 个事件，可反复到达，任意顺序提交 | 状态秩、激活时间、删除与落库并发 | 2112 |
| [device](../../device.md) §6.8、§6.9、§7.2，[ADR-0036](../../../adr/0036-long-running-task-framework.md) | [TaskSettlement](TaskSettlement.tla) | 1 项导入或导出、2 个执行者、2 个普通步骤及可选收尾、1 个清理器 | 取消、重复准备、永久失败、清理与终态钩子 | 758 |
| [pki](../../pki.md) §5、§6，[ADR-0039](../../../adr/0039-pki-device-certificate-binding.md) | [CertificateBinding](CertificateBinding.tla) | 2 代签发者、每代最多 2 次出具 CRL、1 张证书、2 个同名设备 ID | 切换与签发并发、到期、吊销、身份及编号 | 591 |

[device §7.3](../../device.md#73-产品状态行) 中建设备与写墓碑的锁顺序沿用 [ProductTombstone](../product-tombstone/ProductTombstone.tla)。运行 `make tla SPEC=product-tombstone` 单独检查。该模型检查新旧副本混用时的安全性，`DeletionWindow` 从产品删除已提交开始，关注墓碑落库前后的时间边界和批次间的中断。

## 保留现行规则时的差异

下列反例配置和对应的默认配置取相同的常量与动作，只替换待检验的性质。正向对照单独选用另一份时序规格，检查同一条性质，并保留默认配置的全部不变量。对照中的交付顺序和时限不属于现行系统的保证。

### 延迟处理产品删除时，竞态创建设备可能被保留

[product §6.5、附录 A P-N-2](../../product.md) 以事件原始 `ce-time` 减 5 分钟为界，验收要求竞态创建的设备被清掉。[device §6.5](../../device.md) 在第一次处理时先将删除时间限制到处理时间前 24 小时至处理时间之间。该下限是为避免不可靠的事件时间扩大删除范围而设。按 [DeletionWindow.contract.violation.cfg](DeletionWindow.contract.violation.cfg) 检查 `ProductWindowClean`，可复现以下路径。

| 相对分钟 | 动作 | 结果 |
|---:|---|---|
| 0 | 计数为零，产品软删除提交，删除事件未及时处理 | 设备库尚无墓碑，产品缓存失效广播漏收 |
| 1 | `Advance`、`Create` | 设备创建成功，创建时间为 1 |
| 1446 | `Advance` 后首次 `Batch`，例如 DLQ 重放 | 两次查产品均为不存在。冻结的删除时间为 6，筛选条件是创建时间严格大于 1 |
| 1446 | 同一批次可结束处理 | 设备留存，已确认消息。按原始事件时间计算，创建时间 1 大于 −5，应在清理范围 |

设备侧的 [ClampProductDeleteTime 和 clean](../../../../services/device/internal/biz/product_deleted.go) 及[墓碑仓储](../../../../services/device/internal/data/product_deleted.go) 支持上述裁剪和冻结条件。已有 `TestClampProductDeleteTime` 验证晚到的时间下限。若第一批及时提交、仅下一批迟到，冻结的删除时间不变，这条反例不成立。

[及时处理对照](DeletionWindow.timely.cfg) 检查 `TimelySpec`，TLC 探索 42 个不同状态。该场景补入第 1440 分钟边界，要求首批提交后时钟才可跨过这条边界，仍允许后续重投迟到。可达路径包括第 1、2 分钟各创建一台，首批在第 1440 分钟清掉一台，第 1446 分钟再处理另一台。TLC 状态转储中可见此时冻结时间仍为 0、尚余一台的中间状态，以及随后确认且无留存的状态。这里检查的是确认后的结果，不保证消费者一定成功提交。

结果是设备仍可列出，但墓碑阻止认证。device 设计要求告警并人工核实。[P4 清理 §7.2](../../p4-purge.md) 中，产品清理若仍在等待设备数归零，超过 24 小时会挂起。模型没有模拟 P4 编排或生产环境的实际延迟。后续需统一 P-N-2 验收适用的首次处理时限和迟到事件的留存条件。

### 首条落库的状态不一定是在线

[device §7.1](../../device.md) 状态图将首个状态事件画成「未激活 → 在线」。同文档 §2 G4、§5.3、§6.6 允许首个提交的事件是休眠或离线，且任一状态都可激活设备。按 [DeviceStatus.diagram.violation.cfg](DeviceStatus.diagram.violation.cfg) 检查 `FirstEdgeInDiagram`，`Receive(2)` 后 `Commit(2)` 可使初始启用、未激活的设备直接显示休眠。按 §3.1 和 D-N-13，P1 已支持休眠状态的存储与合成，实际产出要到 P6 的 LwM2M 队列模式。这里建模的是消费者的提交顺序，上线事件可以已经产生但尚未提交。

用离线事件复核也成立。先提交 epoch 1 的离线事件，再提交同代、时间更早的上线事件。第一次提交后显示离线，第二次只提前激活时间。已有 PostgreSQL 用例 [TestActivateTimeDecoupled](../../../../services/device/internal/data/connectivity_integration_test.go) 明确断言了这个顺序。本次核对了用例内容，未重新运行容器测试。按图生成迁移断言会误判合法的乱序结果。后续需确认图表达的是生产顺序还是对外可见的持久状态。

[先上线对照](DeviceStatus.start-first.cfg) 检查 `StartFirstSpec`，TLC 探索 912 个不同状态。每个 epoch 的休眠、离线只在该 epoch 的上线已提交后才能落库。仍可乱序接收、跨 epoch 交错、重投、删除及退出。以 `Receive(3)`、`Receive(1)`、`AfterStart(1)`、`AfterStart(3)` 为例，状态转储中可见首条为在线、离线事件仍在等待，以及随后离线落库的状态。§6.6 允许同一分区多批并发处理，因此不能把这种顺序作为默认前提。

### 查看原始反例

在仓库根目录执行下列命令。另一个例子将前两行中的模块名、场景名换成 `DeviceStatus` 和 `diagram`。TLC 输出完整轨迹，预期退出码为 12，临时状态位于新建的 `tmp/registry.*` 目录。

```bash
module=DeletionWindow
scenario=contract
dir=docs/design/tla/registry
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/registry.XXXXXXXX")
java -Djava.io.tmpdir="$work" -cp .cache/tools/bin/tla2tools.jar tlc2.TLC \
  -workers 1 -metadir "$work/meta" -config "$dir/$module.$scenario.violation.cfg" "$dir/$module.tla"
```

## 去掉保护后的故障场景

表中每行对应一个 `<模块>.<场景>.violation.cfg`。第二列为人为修改，第三列给出可转成实现层回归测试的顺序和正常断言。

| 模块与场景 | 去掉的保护 | 事件顺序及正常结果 | 性质 |
|---|---|---|---|
| AccountAdmission.changed | 锁内复核用户 | 预检完成后禁用用户，再处理申请，不能新建会话 | AdmissionValid |
| AccountAdmission.count | 锁内读取现有会话 | 两个申请同时准备再依次提交，后者清退前者 | SessionBound |
| SessionFamily.grace | 宽限内重发 | 两页签持同一代，先后提交后均得到同一后继代 | OneSuccessor |
| SessionFamily.cutoff | 停用水位跨启用保留 | 停用后重新启用，停用前会话仍不能续期 | NoRenewalAfterDisable |
| SessionFamily.outbox | 吊销事件同事务写入 | 已换代且宽限结束，处理旧请求后吊销、日志、事件同时可见 | DurableRevocation |
| AppKeyLimit.snapshot | 应用行锁内重新计数 | 两次新增都在准备阶段看到 1 个有效项，依次提交后至多有 2 个 | AtMostTwo |
| AppKeyLimit.extend | 旧截止时间取较早者 | 剩余期限比宽限短时轮换，旧项截止时间不能推后 | OriginalDeadline |
| ProductVersions.retired | 保留废弃标识符 | 发布 int，删除并发布，再用 text 恢复同一标识符，应被拒绝 | CompatibleHistory |
| ProductVersions.draft | 脚本草稿复核 | 事务外检查后修改草稿，再用旧检查结果发布，应冲突 | CheckedDraft |
| ProductVersions.raw | 透传产品脚本前置 | 只发布物模型再发布透传产品，应拒绝 | ReleaseReady |
| ProductCache.late | 正缓存水位比较 | 读到旧版本，先处理新广播，旧结果返回时不回填 | NoOldFill |
| ProductCache.missing | 创建广播抑制负缓存 | 读到不存在，先收到创建广播，迟到的不存在结果不能缓存 | NoNegativeFill |
| DeletionWindow.retry | 首批冻结窗口 | 首批及时提交，迟到的重投必须继续使用同一窗口 | WindowFixed |
| DeviceStatus.arrival | 按版本与状态秩合并 | 新会话上线后旧会话离线迟到，保留新会话状态 | Merged |
| DeviceStatus.deleted | 行锁后复核 | 收到事件后删除设备，再提交事件，连接状态行不能复活 | NoResurrection |
| TaskSettlement.step | 步骤号复核 | 两人准备同一步，第一人提交后第二人不得重复写入 | CommittedOnce |
| TaskSettlement.cancel | 取消复核 | 运行中普通步骤准备后提交取消，之后不得再提交普通写入 | CancelStopsWrites |
| TaskSettlement.stuck | 扫描收尾中的任务 | 收尾消息丢失后持续完成超时扫描，任务最终失败并释放名额 | EventuallySettled |
| CertificateBinding.rotate | 提交时复核签发者 | 准备后切换签发者，再提交旧代候选，应拒绝 | CurrentAtCommit |
| CertificateBinding.reuse | 匹配设备 ID | 核实设备后删除并同名重建，旧绑定不能用于新 ID | BindingValid |
| CertificateBinding.reset | 重导入保留编号 | 出具列表后重导入同代，编号保持不变 | MonotoneList |

## 假设及未覆盖部分

- 单库事务视为原子动作。事务前退出可以不提交，提交后响应或确认丢失不撤销已提交状态。模型关注可见的持久结果，未区分所有数据库错误码与重试时限。请求可以不再到达，故障可以反复发生。
- `TaskSettlement` 以 `scan` 翻转表示一次成功扫描，两次扫描相隔超过 `stuck_after`。只有成功扫描持续发生，才要求任务最终进入某个终态。未假设一定能拿到下一条消息、清理器必然可用或任务一定成功。任何时刻可丢弃本地准备结果。未建模对象存储残留、分片内容和事务外推送。
- IAM 省略身份材料、失败计数和验证码过程。锁定以阈值达到与解锁动作表示。会话代号从 0 归一化计数，过期与宽限结束各自用独立动作表示。未验证时钟误差、策略更新、权限传播和 P4 注销。用户删除是 `AccountAdmission` 正常终态，配置关闭 TLC 的终态死锁判定。
- 产品模型把累计台账投影到单个标识符，未覆盖字节预算、完整 TSL 校验、脚本执行语义和混合版本读写。缓存只检查主库单调、已观测键未被淘汰的默认模式，未覆盖 PITR、设备同名复用的缓存规则、重连后后台复核速率和 `RefreshChanges` 模式。
- 删除窗口假定事件与产品匹配、核实成功，按串行批次观察，不检查失效广播的实际到达概率。设备事件假定同一设备的新 epoch 严格递增；未计入批内逐条指标、死信分类与计数告警。
- 证书模型只观察主库判定与设备身份匹配，未检查证书字节、KMS、CRL 内容、连接端已建会话时限及恢复操作。CRL 编号只在各自签发者内比较。
