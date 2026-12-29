# P4 网关、设备凭据、数据面和设备操作验证附录

共 13 个模块、19 份正常配置和 38 份反例配置。[0300](../../../0300-tla-findings.md) 保留 E1～E4 的原判定和对照，在相同故障下复核修订后的方案。E3 另有积压超过清理时刻的反例，E4 另查同刻代注册。服务尚未实施相关流程。

## TLA+ 模型

在仓库根目录运行 `make tla SPEC=edge`。下表按协议列出每份正常配置实测的不同状态数，补充配置写在括号内。不同模型的状态空间互不合并。代码位置包括设计已指定、尚待实施的步骤。本附录记录模型证据，不对 Go 实现作符合性承诺。

### 网关与子设备

依据[网关设计](../../p4-gateway.md)、[ADR-0055](../../../adr/0055-gateway-topology-and-sub-sessions.md)。行锁保护的提交按原子动作处理，事务外读取、消息重投和旧持有者的迟到操作可穿插执行。

| 模型与章节 | 规模和状态数 | 性质与边界 |
|---|---|---|
| [TopologyOrder](TopologyOrder.tla) §5.1、§6.1、§9 | 2 个网关、1 台子设备、3 个请求，5 状态（`simultaneous` 也为 5） | `LatestSuccess` 检查 A 的挂载、解除和 B 的改挂任意重投后，最后接收且成功的目标仍成立。`StableAtWatermark` 检查设备请求不能在水位不变时改变归属。包括无变化的 200，签名均有效。省略平台操作与代注册 |
| [GatewayCapacity](GatewayCapacity.tla) §5.3～5.4 | 2 台子设备争抢最后 1 个名额，1 个删除事务，15 状态 | `WithinLimit` 检查计数上限，`DetachedOnDelete` 检查删除时复读集合。固定限额，省略批量与其他表的锁 |
| [SubSession](SubSession.tla) §5.5～5.6、§5.11～5.12、§6.2 | 2 个连接、1 次改挂、2 代 revision，13 状态 | `WatermarkFences` 检查水位生效后拒绝旧缓存登记，`NewSessionSurvives` 检查旧连接释放不会删掉接管者。只观察新会话存续期间，未要求广播必达、旧会话立即断开或证明防抖时限 |
| [NoticeLease](NoticeLease.tla) §5.10、§6.3 与[设备操作](../../p4-device-ops.md) §5.3 | 1 行影子意图、2 代、2 个租约，35 状态 | `PreserveMerged`、`OwnerOnly` 检查合并、租约到期和旧发送结果任意交错下的删除权。只检查可合并行，不推断网络送达、同一网关多行通知的顺序 |

故障回归场景如下。

- `TopologyOrder.noop` 让未挂载设备先处理较新的解除，跳过无变化请求的水位更新后再处理较早挂载。正确结果是仍未挂载。
- `GatewayCapacity.count` 让两事务在同一空位上先后完成计数后同时写入。应只允许一次成功。`list` 在删除的预读与加锁之间插入挂载，删除者须发现漏锁并重试。
- `SubSession.stale` 在水位落地后使用漏收广播的旧上下文登记，应失败。`release` 在新连接接管后处理旧连接下线，应保留新条目。
- `NoticeLease.merge` 在发送与删除之间合并新一代意图，旧结果不得删除更新。`token` 在租约转移后返回旧结果，旧领取者不得结算。

### 设备凭据

依据[设备凭据](../../p4-credentials.md)、[ADR-0058](../../../adr/0058-device-registration-and-tenant-ca.md)、[ADR-0059](../../../adr/0059-certificate-renewal-and-crl-scope.md)。使用布尔标志、请求编号和代次表示业务状态，省略凭据内容与具体算法。

| 模型与章节 | 规模和状态数 | 性质与边界 |
|---|---|---|
| [Registration](Registration.tla) §5.1、§5.5、§5.7、§10.3 与网关 §5.2 | 1 台已有设备、2 个注册请求、1 次上线，132 状态（`simultaneous` 为 96） | `OneWritePerMessage`、`FreshPreparation` 检查代注册去重和锁内版本复核。提交前退出可重做，提交后丢失应答可重投。较晚请求已成功后不再被较早请求改写，同刻还要求至多换代一次，见 E4。省略新建冲突和整批额度 |
| [TenantBinding](TenantBinding.tla) §6～7、§10.1 | 1 张 CA、2 条连接、1 个设备名和指纹，78 状态 | `IssuedWhileEnabled` 要求新绑定提交时 CA 启用，`CleanupBeforeRemoval` 要求删除完成前撤销绑定。连接退出清空本地进度，保留设备和绑定。省略产品集合、序列号冲突和 CRL 同步 |
| [Renewal](Renewal.tla) §8、§10.2、§15 | 1 张原证书、2 次不同申请，7 状态（`manual` 为 9） | `FirstUseBeforeGrace` 要求先使用再退役，`GraceIsFinal` 要求宽限期内禁止另签。允许吊销后继的 `manual` 也检查两条。省略自然过期和首次使用回报晚于替换 |

- `Registration.duplicate` 还原只拒绝更早时刻的规则，在提交后、确认前退出并重投相同 mid，去掉 inbox 后重复更新。严格比较时间也能挡住这次写入，但不能代替命中 inbox 后的成功回读。`wait` 让两请求读同一代，前者先提交，后者必须重新准备。§5.1 已知的会话查询后恰好上线、断开后激活未落库窗口不属于上述性质。
- `TenantBinding.check` 在预检后、绑定前停用 CA，绑定必须失败。`sweep` 在已绑定时删除 CA，最后扣减用量前应确认逐张吊销完成。
- `Renewal.early` 模拟签发后应答丢失，不得按签发时刻启动宽限。`guard` 在首次使用已提交且后继仍有效时提交另一申请，须拒绝。

### 数据面

依据[数据面](../../p4-dataplane.md)、[跨服务契约](../../p4-contracts.md) §3、§5、[ADR-0056](../../../adr/0056-device-request-events.md)、[ADR-0057](../../../adr/0057-multi-subject-plan-and-recompute.md)。

| 模型与章节 | 规模和状态数 | 性质与边界 |
|---|---|---|
| [RequestRoute](RequestRoute.tla) §4.1、§13.1 | 1 条分片请求、2 个候选属主、2 条连接，40 状态 | `ConfirmedBeforeFinish`、`SingleOwner`、`OriginalConnection` 检查发布确认、业务消费和应答范围。抽象掉前缀解析、分片内容和响应过期 |
| [FrozenSubjects](FrozenSubjects.tla) §5～6、§13.1 | 1 个源位置、2 个身份、2 个副本、2 个配置版本，1014 状态 | `OnlyWinningPlan` 检查输出的身份、版本和资格不偏离已选方案，`AllOutputsConfirmed` 检查某个副本得到全部确认后才完成。允许单副本退出并重投。未检查格式字节、旧版消费、来源损坏和下游去重 |
| [ReplayPage](ReplayPage.tla) §10.3～10.6、§17 | 1 条原文、1 页、3 种结果、2 个不相交的小时窗口，14 状态（`changing` 为 74） | `CountOnce` 检查步骤只计一次，`AllHoursRepaired` 检查终态登记范围覆盖所有已写小时。允许换版时另查 `SameResult`，实际写入必须符合计划。省略摘要编码、跨页、限额、实际修复执行 |

- `RequestRoute.ack` 在 PubAck 前尝试结束，必须等待。`owner` 让两个服务尝试消费同一分片请求，只有一个属主应处理。`reply` 在应答前替换连接，新连接不得接收原应答。
- `FrozenSubjects.loser` 两副本分别准备旧、新版本结果，条件写失败方必须使用胜方计划。`partial` 在仅一个输出确认时尝试结束，应保持未完成，重投后内容与首次相同。
- `ReplayPage.omit` 写入后退出并取消，修复登记不能省去已计划的页。`repeat` 重复应用同一步的成功结果，计数不应增加。

### 设备操作

依据[设备数据与文件](../../p4-device-ops.md)、[ADR-0060](../../../adr/0060-device-shadow-storage-and-delivery.md)。影子意图的领取、更新与回执另见 [NoticeLease](NoticeLease.tla)。

| 模型与章节 | 规模和状态数 | 性质与边界 |
|---|---|---|
| [ShadowMerge](ShadowMerge.tla) §5.1～5.3、§6.1、§12.2 | 1 个键、2 次按时刻区分的无版本报告、1 个规则动作和人工写入，12 状态 | `UnmatchedOnly`、`LatestReport`、`RetryPreservesManual` 检查达成后清除、旧报告不逆写、幂等期内不覆盖人工修改。省略带版本写入、删键和标签。标签的无变化上报乱序限制见原文 DO-Q5 |
| [ConfigPublish](ConfigPublish.tla) §5.4、§6.2、§12.2 | 2 个配置版本、1 个产品，37 状态 | `AlwaysOneActive` 检查首次发布后的切换与回退，`NoResurrection` 检查已清理上传不得恢复为草稿。只在产品存续期间验证，省略推送与下载地址 |
| [DeviceFile](DeviceFile.tla) §5.5、§6.3、§7.3 | 1 个已上传的会话、1 次完成、1 个清理者，46 状态（`grace` 为 54，`backlog` 为 88） | `NeverRevive`、`NoEarlySweep` 检查不复活、不提前清理。到达删除时刻且持续成功扫描时，`PendingDecided` 要求等待状态最终结束，`ReleaseEventually` 要求删除中的容量最终退还。`TimelyComplete` 的前提见 E3。省略重复 PUT、摘要不匹配和用户删除 |

- `ShadowMerge.match` 上报已达成的值后期望必须清空。`old` 先写新报告再重投旧报告，保留新内容。`retry` 模拟规则提交后超时、人工修改、动作重试，人工修改应保留。
- `ConfigPublish.split` 在旧版退出与新版生效之间观察产品，应看不到空档。`race` 将上传成功回写延迟到清理标记后，不得转草稿。
- `DeviceFile.unlocked` 在 HEAD 与提交之间中止，不能恢复可用状态。`capacity` 在删完对象后退出，后续清理应删行并退还容量。模型用翻转 `tick` 表示一次成功扫描，时间到期和访问机会均由环境决定，未假设故障必定停止。其余模块只断言安全性，不推断请求或网络最终成功。

## 保留原设计的反例

下面四条路径用 `OriginalSpec` 重放基线 `0428360c` 的判定，每条均用单线程 TLC 复核，退出码为 12。每项末尾列出修订后的判定与验证边界。

### E1 重算的计划范围可能遗漏实际写入

- **依据**　数据面 §10.4 要求终态登记覆盖已处理和计划页的采样区间，§17 集成测试 7 明确要求覆盖全部已写入的采样时间。两次渲染都取当前发布版，原检查点不核对渲染结果。
- **复现**　[ReplayPage.deploy](ReplayPage.deploy.violation.cfg) 的 `Plan → Deploy → Render → Write → Crash → Stop`。一条透传原文，第一版脚本把采样落在小时 1，第二版修正时间后落在小时 2。先持久化 `planned = 1`，再发布第二版，写完 TDengine 后在提交进度前退出。任务因长时间无进度被清理为失败。
- **结果**　`writes = {2}`、`repair = {1}`，违反 `AllHoursRepaired`。限制一个任务不能排除中途发布，固定版本也无法控制[脚本读取时间或随机数](../../p3-ingest.md)。
- **修订**　[ReplayPage.changing](ReplayPage.changing.cfg) 保留换版。两次渲染结果不同就停止写入，终态仍登记已计划区间。复核后即使再发布也只写已核对的结果。[只核对小时](ReplayPage.value.violation.cfg) 时，结果 3 和 1 同处小时 1，值不同，违反 `SameResult`。允许已发起的写晚于终态，检查覆盖区间，不推断汇总计算与实际落盘的顺序。

### E2 宽限期内后继另行吊销时，轮换判定不一致

- **依据**　ADR-0059 约定 4、设备凭据 §17 要求旧证书进入宽限期后不可再轮换。原 §8.1 表第 8 条只在后继仍有效时拒绝，§10.2 的吊销为终态。
- **复现**　[Renewal.revoked](Renewal.revoked.violation.cfg) 的 `Issue → Use → Report → Revoke → AnotherRequest`。首次使用事务已经写入原证书宽限时间，随后管理操作单独吊销后继。原证书未吊销、未自然到期，新的业务请求晚于上次签发 60 秒，仍在宽限期，其他资格均满足。
- **结果**　旧判定不符合第 7、8 条，后续时刻与额度判定均不拦截，进入第 13 条。此时 `parent = "grace"`、`child = "replaced"`，违反 `GraceIsFinal`。
- **修订**　[Renewal.manual](Renewal.manual.cfg) 在旧证书进入宽限期后禁止另签，后继被吊销也不改变旧证书状态。同一公钥取回未吊销的已有证书不新增签发，归入停顿。

### E3 按时到达的文件完成请求可能输给到期清理

- **依据**　设备操作 §5.5 和[设备协议](../../../protocol/device-protocol-v1.md) §7.5 要求按接收时刻判定到期。§6.3 只允许从 PENDING 进入 READY。原 §7.3 按 `delete_after` 选租户，但逐行清理若按会话到期判定，同租户另一行到期就可能提前触发删除标记。
- **复现**　[DeviceFile.delayed](DeviceFile.delayed.violation.cfg) 的 `Arrive → Head → Expire → Sweep → Complete`。上传内容合法，完成请求在到期前送达，事务外 HEAD 已成功。跨过到期点后清理先取得行锁并提交删除标记，随后完成请求才取得锁。过程中没有主动中止。
- **结果**　`file = "deleting"`、`request = "rejected"`，违反 `TimelyComplete`。只延迟删除对象无法让状态转为 READY。
- **修订**　行级超时清理也等到 `delete_after`。[DeviceFile.grace](DeviceFile.grace.cfg) 允许按时送达的完成请求跨过到期点，限制在清理时刻前完成判定。`TimelyComplete` 只断言未被拒绝，不保证请求有机会执行。积压无上界时，清理者无法区分没有收到请求与请求仍在途中。[DeviceFile.late](DeviceFile.late.violation.cfg) 在 `Expire` 后插入 `GraceOver`，清理先取得锁仍可拒绝迟到的完成。禁止提前标记和持续扫描下最终离开等待状态则不依赖延迟上界，见 [backlog](DeviceFile.backlog.cfg)、[提前标记](DeviceFile.early.violation.cfg)和[永不处理等待行](DeviceFile.stranded.violation.cfg)。

### E4 同一接收时刻的拓扑请求缺少次序约定

- **依据**　原网关 §5.1、§9、§16 描述较早操作晚到应返回 409，比较只拒绝接收时刻严格早于水位的请求。接收时间未保证全序唯一。
- **复现**　[TopologyOrder.tied](TopologyOrder.tied.violation.cfg) 中，初始未挂载。先收到挂载、再收到解除，二者的接收时刻相同。按相反次序提交，解除无变化但返回 200，挂载随后也返回 200。
- **结果**　`newest = 2`、`owner = "A"`，按成功请求接收顺序检查的 `LatestSuccess` 不成立。原文只明确了不同接收时刻的行为。
- **修订**　[TopologyOrder.simultaneous](TopologyOrder.simultaneous.cfg) 在接收时间相同且确实需要改变归属时拒绝后处理者。允许反复投递、同刻反向操作和之后的改挂，不保证物理上后到的请求必定成功。[允许水位不变时翻转归属](TopologyOrder.reverse.violation.cfg) 会违反 `StableAtWatermark`。

**代注册也会遇到同刻冲突。** 已挂在同一网关的未激活设备收到 R1、R2 两次不同的代注册申请。[原判定](Registration.tied.violation.cfg)允许 `Prepare(2) → Commit(2) → Prepare(1) → Commit(1)`。R1 读取的修订已是 2，复核也会放行，最后变成 3。R2 应答中的凭据随即失效，违反 `LatestRequestHolds`。正序也允许[同刻换代两次](Registration.twice.violation.cfg)。

[同刻方案](Registration.simultaneous.cfg)在行锁内要求未命中 inbox 的申请严格晚于已有注册时刻，检查 `OneRotationAtSameTime`。`LatestRequestHolds` 只保证 R2 **已成功**后，R1 不能再改写。R1 先成功时，R2 可能需要换新 `id` 重试。模型中的接收时刻随发送顺序递增或相等，没有检查发送与接收先后相反的情形，也未检查应答是否送达。方案待评审。

### 查看完整轨迹

以下命令从仓库根目录读取配置。将 `scenario` 改为 `Renewal.revoked`、`DeviceFile.delayed` 或 `TopologyOrder.tied` 可检查其余场景。

```bash
make tools-tla
(
  set -eu
  scenario=ReplayPage.deploy
  dir=docs/design/tla/edge
  mkdir -p tmp
  meta=$(mktemp -d "$PWD/tmp/edge.XXXXXX")
  trap 'rm -r -- "$meta"' EXIT
  java -XX:+UseParallelGC -XX:-UsePerfData -Djava.io.tmpdir="$meta" \
    -cp .cache/tools/bin/tla2tools.jar tlc2.TLC -workers 1 -metadir "$meta" \
    -config "$dir/$scenario.violation.cfg" "$dir/${scenario%.*}.tla"
)
```
