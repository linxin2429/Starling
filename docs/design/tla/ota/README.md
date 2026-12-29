# Jobs、OTA 与租户配额的验证附录

从仓库根目录运行 `make tla SPEC=ota`。本组以 [ADR-0061](../../../adr/0061-command-jobs-engine.md)、[ADR-0062](../../../adr/0062-ota-ownership-and-signing.md)、[ADR-0066](../../../adr/0066-tenant-quota-and-usage.md) 和对应的 P4 设计为依据。部分服务仍处于设计阶段，以下为有界模型的结果。

## TLA+ 模型

### 现行设计的两个反例

下表两份配置与各自的默认配置使用相同的动作、常量和保护，分别增加对实际灰度范围与拒绝数完整性的检查。TLC 找到反例时，仓库脚本会显示「按预期找到反例」。两项均留待集中处理。

| 配置 | 不成立的性质 | 触发条件 | 可观察的差异 |
|---|---|---|---|
| [UpgradeStage.current.violation.cfg](UpgradeStage.current.violation.cfg) | `StageExposure` | 阶段名额 1，首次通知未写出，原设备主动查询 | 账面占用 1 台，2 台能拿到升级参数 |
| [UsageDay.current.violation.cfg](UsageDay.current.violation.cfg) | `SettledRejects` | 日末首次采样后只有拒绝增量迟到 | Valkey 已记录 1 次拒绝，已结算的日末行仍为 0 |

### 两个反例的正向对照

以下配置分别限制设备的请求方式和刷新顺序，沿用相同的业务判断和性质。默认配置与现行设计反例仍允许主动查询和迟到刷新。对照中通过的性质仅对表中条件成立。通过 TLC 的 `-dump` 核对了实际到达的业务状态。

| 配置 | 对照条件和可达状态 | 通过的性质 | 不同状态数 |
|---|---|---|---:|
| [UpgradeStage.notify.cfg](UpgradeStage.notify.cfg) | 设备只接收通知，不发起 `firmware/get`。A 通知失败后 B 仍能放行并成功取得参数，此时两台都有模块占用，只有 B 获得参数。反向顺序也可达。 | `StageAccounting`、`StageExposure` | 16 |
| [UsageDay.timely.cfg](UsageDay.timely.cfg) | 最后一次累计在日末首轮采样前已刷新。仍可重放旧值或未结算先过期。成功结算时，日末行和已写回的最高快照均为 2 条消息、1 次拒绝。 | `AbsoluteUsage`、`SettledRejects` | 7 |

### 灰度阶段内可取得升级的设备数

依据为 [Jobs](../../p4-jobs.md) 第 3.3、4.2、5.3～5.6、6.4 节和 [OTA](../../ota.md) 第 6.2、6.3 节。检查 [UpgradeStage](UpgradeStage.tla) 的 `StageExposure` 时，使用一台的首阶段、一份在途名额和已通过验证的升级包。目标设备 A、B 版本都不等于目标版本，均在线。观察期内两台都没有结束，阶段没有推进。

1. `Claim(1)`、`Prepare(1)` 放行 A，ota 提交占用并返回 `READY`。模块截止时间尚远。
2. `Send(1, FALSE)` 对应 A 尚未订阅通知主题，首次通知得到 `NOT_SUBSCRIBED`。此前既没有写出记录也没有结果，command 清空阶段编号，退回 `ready` 并退避。此时 ota 的模块占用仍在。
3. `Get(1)` 对应 A 发起 `firmware/get`。此时模块未过期、任务未结束、升级包可用，ota 返回升级参数。即便 `IN_PROGRESS` 回报立刻送达，Jobs 第 5.6 节也规定 `ready` 只更新进度，阶段名额仍为空闲。
4. `Claim(2)`、`Prepare(2)`、`Send(2, TRUE)` 放行 B 并成功写出。此时 A、B 都能开始升级，`released_count` 和 `releasing + in_progress` 各为 1。

这个反例说明按执行行计算的名额上限不能直接推导出实际取得升级参数的设备上限。它没有违反 Jobs J2 对在途行数的公式，也不要求设备伪造身份、进程崩溃或消息丢失。如果只统计通知 Topic 的不同 ID，会漏掉 A。后续联调可同时采集查询应答、主动通知、模块占用与执行行，核对首阶段结束前实际取得固件的不同设备数。仅凭模型不能断言两台最终都烧写。

### 日末拒绝累计

依据为 [配额](../../p4-quota.md) 第 8.1、8.3、9.1～9.3、10.2、12.2、21 节。检查 [UsageDay](UsageDay.tla) 的 `SettledRejects` 时，同一写者只有三条计量事件，前两条计入消息数，最后一条因日配额返回 6900，只计入拒绝数。

1. `Flush(2)` 登记消息数 2、拒绝数 0。最后一次刷新暂时无法从 processor 写到 Valkey。
2. `Boundary` 在 UTC 零点后首次采样，data 可读 Valkey，日末行写入 2 和 0。
3. `Flush(3)` 在 10 分钟保留期内写回前一日的绝对值 2 和 1。脚本比较消息与拒绝之和，因此这次写入有效。
4. `ReadAgain(TRUE)` 表示满 2 小时后结算。中间每一轮重读也都只比较消息数，2 没有变大，四列均不覆盖。日末拒绝数保持 0，即便整轮读取成功也会推进结算日。

这会影响 `QueryUsage` 的拒绝增量，示例中消息总数仍正确。复测时只延迟写者到 Valkey 的最后一次刷新，保留采样读取通路。核对同一 UTC 日的写者字段、末行 `rejected_count`、结算日及小时、天粒度拒绝增量。模型中无写者崩溃、键丢失或计数回退。

### 默认配置和验证边界

表中列出各默认配置探索的不同状态数。数据库事务用一次动作表示，事务前退出保留旧状态，提交后失去应答可从已提交状态重做。没有假设设备必定上线、网络最终恢复或一定收到新请求。

三个活性检查都允许依赖在任意步骤失败、反复中断或永久不可用。只有依赖从某个时刻起持续可用时，才承诺对应操作最终完成。弱公平仅约束持续可执行的清扫、收尾或到期动作，对依赖恢复不加公平性。安全性质在故障期间也检查。以下状态分别由独立动作切换。

- `sweepReady` 表示 Jobs 清扫循环可持有租约、扫描并提交。取消已提交后，执行行可能还未扫完，或行已清空但任务还没收尾。两种状态都能跨越故障。
- `maintenanceReady` 表示 ota 的释放循环能扫描并提交。故障不清除模块占用和已结束标记，仍允许迟到回报及确认。
- `valkeyReady` 表示可用 Valkey 时间判定名额到期和执行脚本。不可用时可走故障放行路径。回收只看逻辑名额失效，不承诺无新请求时物理删除 Hash 字段。

| 模型与设计章节 | 参与者与范围 | 检查性质 | 状态数 |
|---|---|---|---:|
| [BatchJob](BatchJob.tla) · [Jobs](../../p4-jobs.md) §4、§5.2～5.8、§5.14、§6.4 | 1 个任务，2 台设备，2 份候选，每台最多 2 次尝试，在途上限 1 | `Admission` 复核任务状态、失败阈值与在途上限，`OneResult` 结算数等于不同尝试的归档数，`ForcedCancelFinishes` 清扫循环持续可用时强制取消最终收尾 | 2116 |
| [UpgradeStage](UpgradeStage.tla) · [Jobs](../../p4-jobs.md) §4.2、§5.4 和 [OTA](../../ota.md) §6.3 | 2 台设备竞争 1 个阶段名额 | `StageAccounting` 计入阶段的执行行最多一条 | 33 |
| [ModuleClaim](ModuleClaim.tla) · [OTA](../../ota.md) §6.2、§6.5 | 2 个升级任务、1 个回滚任务、同一设备模块 | `OneOwner` 同时取得占用的任务至多一个，`NoFalseRollback` 未过期占用优先于版本匹配 | 63 |
| [UpgradeResult](UpgradeResult.tla) · [OTA](../../ota.md) §5.5～5.7、§6.4～6.5、§7.2 | 1 个模块、2 次尝试、3 个会话，进度与版本可乱序，回报确认可重放 | `VersionEvidence` 成功必须有目标版本，`NoLostResult` 旧确认不能误清，`EventuallyFree` 释放循环持续可用时结束的任务最终释放占用 | 674 |
| [PackageQuota](PackageQuota.tla) · [OTA](../../ota.md) §6.8、§7.1、§8.5 和 [配额](../../p4-quota.md) §6.1 | 2 个包各 1 单位，剩余 1 单位，验证任务只含 1 台设备 | `NoOversubscription` 不超额，`CorrectUsage` 用量与资源一致，`UpgradeProven` 通过验证必须有实际升级证据 | 65 |
| [ChunkReservation](ChunkReservation.tla) · [OTA](../../ota.md) §6.7、§16 | 2 个分片，各 64 KiB，连接、租户和副本桶在可接受等待时间内剩余 2、2、1 份 | `ChargedOnce` 令牌余额和已预约份数守恒，拒绝后不留预约 | 23 |
| [LimitCache](LimitCache.tla) · [配额](../../p4-quota.md) §5.2～5.3、§17.3 | 1 个租户、1 份缓存、2 次调整，允许回源失败、失效乱序及广播丢失 | `FreshAfterInvalidation` 已接收较新失效广播时，旧回源结果不能成为有效命中 | 105 |
| [ConnectionSlots](ConnectionSlots.tla) · [配额](../../p4-quota.md) §7、§10.1、§17 | 2 个节点各 1 条连接，1 个名额，脚本超时可已执行或未执行 | `NormalAdmission` 未经历放行例外时不超额，`Reclaim` Valkey 持续可用时退出节点的名额最终失效 | 236 |
| [UsageDay](UsageDay.tla) · [配额](../../p4-quota.md) §8、§9.3、§10.2 | 1 个写者、4 个可乱序重放的绝对值快照、1 个 UTC 日 | `AbsoluteUsage` 旧快照不能回退已写累计，结算消息数等于已写回的最大值 | 29 |
| [QuotaAlert](QuotaAlert.tla) · [配额](../../p4-quota.md) §9.4、§10.3、§17 | 2 个 leader，依次 90%、81%、80%、79% 四个窗口，允许退出、旧提交迟到 | `OncePerWindow` 前三个窗口各一条样本，最后一个窗口静默 | 49 |

### 去掉保护的回归场景

以下反例均改变了模型中的一项保护，作为实现测试的故障注入依据。配置文件以表中模块名和场景名拼成 `<模块>.<场景>.violation.cfg`。

| 模块 | 关闭保护后的最小故障场景 |
|---|---|
| BatchJob | `stale` 先读候选，暂停提交后旧主继续占用。`replay` 第一次失败、恢复后第二次放行，重放第一次结果会多计一次。`stranded` 停止取消清扫，待放行行让强制取消永久停留。 |
| UpgradeStage | `unlimited` 两台设备先后占用，未核对阶段余量。 |
| ModuleClaim | `unlocked` 两任务都读到空闲并各自成功。`rollback` 升级已占用，先比较版本使回滚任务被误判为已完成。 |
| UpgradeResult | `progress` 只收到 100% 即成功。`reply` 先回报进度，版本判定提交后旧确认清掉终态待回报标记。`ended` 结束后不执行释放，设备不再上报时占用永远保留。 |
| PackageQuota | `snapshot` 两方均按先前读到的余量提交。`refund` 核对失败后再删除，二次扣减。`already` 唯一验证设备原本已是目标版，仍被错误计入有效验证。 |
| ChunkReservation | `leak` 第一个请求用尽副本桶，第二个请求的上游预约没有退回。 |
| LimitCache | `late` 发起回源、更新限额、广播失效、旧读取返回，结果被误标为有效。 |
| ConnectionSlots | `snapshot` 两节点都读到空位再写入。`orphan` 获批后节点崩溃，缺少过期与回收使名额无法释放。 |
| UsageDay | `stale` 写入新累计后重放旧绝对值，已写累计倒退。 |
| QuotaAlert | `replay` 两个 leader 同时读取首窗口，分别提交重复样本。 |

### 未覆盖与前提

- Jobs 取 `min_finished=1`、失败率阈值 50%，至多两台设备，本轮任一失败都满足阈值。归档检查只覆盖带尝试号的结算，省略授权、GCRA、持续型任务、网关次级额度、无编号的设备上报和分片计数的 SQL。取消活性只保证强制取消后持续可执行的清扫与收尾。
- OTA 模块所有权检查只看未过期窗口。结果模型允许一次超时接管，固定三个版本上报会话，依次为原版本、回滚后原版本、目标版本，每次尝试只取准备时会话的一条 100% 进度。不覆盖同一会话内时间与 mid 排序、差分源、任意版本回退、签名、对象替换或实际下载耗时。令牌模型按可预约份额抽象，不检查桶内浮点换算、补充时序和限额变化，见 [ReserveN 测试](../../../../pkg/ratelimit/reserve_test.go)。
- 配额缓存取未回退的主库和每个版本首次失效，不检查负缓存与重复回源确认。连接脚本单次原子执行，节点退出后不再以旧身份运行。接管及依赖故障允许超发，`NormalAdmission` 只约束未发生例外的前缀，回收不受是否经历放行例外影响。租户限额调低、排队指令的近似计数、入流速率、数据丢失后的重建、报警策略和性能 SLO 需单独验证。
