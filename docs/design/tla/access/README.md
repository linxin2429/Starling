# 接入、设备 SDK、API 网关与实时推送的验证附录

## TLA+ 模型

从仓库根目录运行 `make tla SPEC=access`。表中状态数取自 TLC 的不同状态数。下节保留 `NodeLease` 的两条原始反例，其中长时间停顿一条已由[换主与续约限制](#换主与续约限制)解决。[修订方案](#回收后禁止回写的验证)另验执行时的截止检查、时钟、存储边界和[同节点重连](#同节点重连与在途命令)。其他模型的反例移除了具体保护。

| 设计与章节 | 模型 | 有界场景 | 正向状态数 | 检查的业务性质 |
|---|---|---|---:|---|
| [connector](../../connector.md) §6.1、6.3、6.8–6.10、7.1、8.2 | [SessionEpoch](SessionEpoch.tla) | 同一设备在两个节点各登记一次 | 124 | 待定时收到的踢线在登记返回后生效，旧下线不删除新条目，新登记后成功对账会隔离旧会话 |
| [connector](../../connector.md) §6.2.2、6.4、8.2 | [DeviceRevision](DeviceRevision.tla) | 一个设备、两个版本，水位事件重复、乱序，允许换代 | 29 | 已应用的水位与代号约束之后的新登记 |
| [connector](../../connector.md) §6.7.1、7.2 | [OrderedUplink](OrderedUplink.tla) | 一条连接上两条 QoS1，两个候选探测连接 | 696 | 成功确认有提交依据，按序派发，空闲停顿分区只授予一个探测名额，队列最终派发完或连接关闭 |
| [connector](../../connector.md) §5、6.9–6.10、6.13、7.3、8.2、13 | [NodeLease](NodeLease.tla) | 一个节点、一个回收者、一次登记，租约与回收墓碑分别到期 | 123、66 | 抢先续约的节点不被误回收。第二组仅在清理时无未完成登记且墓碑仍有效的条件下验证旧进程不会重新登记 |
| [connector](../../connector.md) §6.10、8.2 | [LeaseFailover](LeaseFailover.tla) | 一个节点、一个回收者，租约分片一主一从，可反复换主 | 23,884 | 发出离线后旧实例不再持有租约，租约仍在或上次签发未满期限时不被误拒，节点退出且复制恢复后会话最终回收 |
| [processor](../../processor.md) §6.7，[共享契约](../../data-plane.md) §5.2、5.3 | [ReconnectVerdict](ReconnectVerdict.tla) | 一台设备两代会话，第二代登记可晚于节点回收生效 | 176 | 节点宕机回收后设备最终显示离线，连接仍在健康节点上时多发的旧离线不改变在线状态 |
| [connector](../../connector.md) §6.10 修订 | [NodeWriteLease](NodeWriteLease.tla) | 一个节点、一个回收者、一次登记，租约分片与目标分片存在时差 | 22,044 | 写入不越过冻结截止，回收完成后不再写入会话或索引，立碑后不可续租，依赖持续恢复后完成清理 |
| [connector](../../connector.md) §5、6.8–6.10 修订 | [SessionIndex](SessionIndex.tla) | 一个节点、一个回收者、同设备两次连接 | 192 | 旧写入不能覆盖新会话或重建已关闭的条目，有条目就有索引，回收后无残留，旧截止过去且依赖恢复后处理未决项 |
| [设备 SDK](../../device-sdk.md) §6.1–6.3、7 | [SDKOutbox](SDKOutbox.tla) | 一台设备、一条要求应答的上报，最多三次应答重试，可跨多轮 Run | 246 | 订阅成功后才写出，持久化确认不回退，每次放弃的连接尝试至多触发一次接管宽限重连 |
| [设备 SDK](../../device-sdk.md) §6.4、7、8.1 | [SDKDedup](SDKDedup.tla) | 一个服务调用、文件模式，重复下发、持久写失败、重启 | 15 | 有效且未淘汰的记录保护同一调用至多执行一次 |
| [设备 SDK](../../device-sdk.md) §6.4 | [BusinessSequence](BusinessSequence.tla) | 一台设备一路计量，两个连续序号，各有两种增量 | 31 | 序号和累计值共同持久化，成功应答有对应的持久结果。持续同步且请求持续重试时最终提交，不覆盖外部执行器 |
| [apigw](../../apigw.md) §5.5、6.3、12 | [GatewayReplay](GatewayReplay.tla) | 两个请求竞争一个键，允许旧请求最后完成 | 224 | 旧占位者不会改写新请求的状态，成功记录为未知后有效期内不再转发 |
| [apigw](../../apigw.md) §5.6、6.1 | [RevocationEpoch](RevocationEpoch.tla) | 一条吊销事件，一次写入分写、落盘和确认三步 | 52 | 消费者确认的吊销决定在切换与整表恢复后继续生效，直至旧版本过期 |
| [apigw](../../apigw.md) §5.7、6.2 | [TenantRebuild](TenantRebuild.tla) | 两个重建副本、两个分页租户，各有两个版本 | 654 | 已同步时两页数据均存在，旧事件或迟到的全量结果不能降低已知版本 |
| [push](../../push.md) §6.1、6.6–6.7、7 | [PushSession](PushSession.tla) | 一个副本，两条同身份连接共享租户订阅 | 211 | 订阅确认后才激活，已处理的吊销覆盖登记竞态，已写入的通知最终处理或副本退出 |
| [push](../../push.md) §6.4–6.7、7.1 | [PushRefresh](PushRefresh.tla) | 一条连接、两代用户授权版本，广播可重投 | 28 | 权限核对不会解除旧版本的暂停，换令牌在采用时再次比较用户授权版本 |
| [push](../../push.md) §6.3–6.5、7.1 | [PushScope](PushScope.tla) | 一条连接、一个设备，两代可见范围与上游中断交错 | 24 | 可见性收缩后不再发旧积压，重新解析不解除无关暂停原因 |

## 节点回收的两条反例

### 在途登记晚于回收生效

**冲突**　[connector §5、6.9–6.10、8.2](../../connector.md) 和 [共享契约 §5.3](../../data-plane.md) 要求回收完成后不再写回指向该节点的会话条目。登记发起时租约有效，未必能保证登记生效时仍然有效。此反例不依赖墓碑过期。

**复现条件**　一个节点最后一次成功续约后，向租约所在分片的后续续约均未生效，其他分片仍可访问。另一节点是回收者，至少连续 15 秒读取租约键成功。节点会话集合起初为空，登记的设备原先没有会话，代标记与吊销水位检查均通过。以下时间相对于最后一次成功续约的本地发送时刻，给出一种允许的调度，不是实测延迟。

| TLC 状态 | 动作 | 观察 |
|---|---|---|
| 1 | 初始 | 续约近乎立即生效。5、10、15 秒的续约均未更新租约键 |
| 2 | `Index` | 14.985 秒，租约检查通过，SADD 成功写入唯一成员 |
| 3 | `SendClaim` | 14.990 秒，第二次检查仍通过，发往设备分片的登记命令尚未执行 |
| 4 | `Expire` | 约 15 秒，租约与节点索引分数到期 |
| 5 | `Observe` | 15.010 秒，回收者看到索引分数已过期、租约键缺失，连续可读时长已足够 |
| 6 | `Reap` | 回收者再次确认租约未恢复，写入墓碑 |
| 7 | `Sweep` | 15.050 秒前，回收者查到索引成员、未查到会话条目，移除成员和节点索引 |
| 8 | `ApplyClaim` | 15.100 秒，先前发出的登记才写入，墓碑仍在，`indexed = FALSE`，违反 `NoReturnAfterReap` |

**排除其他解释**　[link.Claim](../../../../services/connector/internal/biz/session/link.go) 在写索引前后各检查一次 [ValidLease](../../../../services/connector/internal/biz/session/hub.go)。其判定是未收到回收通知且距上次续约发送时间不超过 15 秒，没有扣除登记的执行时间。此例登记到远端生效共 110 毫秒，低于[默认单次时限](../../../../services/connector/conf/conf.go) 250 毫秒，也不需要超时重发。[Registry.Claim](../../../../services/connector/internal/data/registry/session.go) 的 [Lua](../../../../services/connector/internal/data/registry/lua/claim.lua) 只读设备所在分片的四个键，不读取节点墓碑。

[回收者的观察](../../../../services/connector/internal/biz/reaper/reaper.go) 把租约存在期间的成功读取也计入连续可读时间，5 秒轮询与目标节点续约各自定时。无需在租约到期后再等 15 秒。[回收批次](../../../../services/connector/internal/biz/reaper/batch.go) 经另一连接查询未找到条目的成员后，直接[移除索引](../../../../services/connector/internal/data/registry/reap_batch.go)，集合为空则[移除节点](../../../../services/connector/internal/data/registry/lease.go)。本地同设备锁不约束远端回收者。

**影响和边界**　登记完成后，注册表留下指向已回收节点的条目，节点索引已不能定位它。即使后续连接关闭或设备重连清除了条目，也不能消除这次回写。旧进程在写入后立即退出时，本次回收也无法再为这个条目补发离线。processor 因此在判为已重连之前[核对会话所在节点的租约](#换主与续约限制)，残留条目不会使设备一直显示在线，但下行仍会指向已退出的节点。该场景给出允许的事件顺序，未在运行集群测量其频率。修订以目标分片执行写入检查的时刻为准。

### 节点回收超过 24 小时后旧进程可以重新登记

**前提**　[connector §5、6.9、13](../../connector.md) 规定被回收的旧进程不能再续约或登记会话，[共享契约 §5.3](../../data-plane.md) 同样依赖这一点。墓碑保留 24 小时，旧进程的暂停或隔离时间没有上限。此反例的续约不检查签发时间，键缺失时直接重建，与 0386 之前的实例行为一致。

**复现条件**　进程没有重启，仍用同一个节点 ID。其租约已经过期，回收者能连续访问存储并完成回收。旧进程在墓碑到期前从未成功读取该墓碑。网络与依赖恢复后有一次新登记。无须移除保护、伪造时间顺序或复用另一个进程的 ID。

| TLC 状态 | 动作 | 观察 |
|---|---|---|
| 1 | 初始 | 进程提供服务，租约有效 |
| 2 | `Expire` | 进程暂停或与存储隔离，15 秒租约到期，禁止新登记 |
| 3 | `Observe` | 回收者满足观察条件，租约缺失 |
| 4 | `Reap` | 回收者重新核实租约后写入墓碑 |
| 5 | `Sweep` | 回收完成，此时无登记在途 |
| 6 | `ExpireTomb` | 再过 24 小时，墓碑过期，旧进程尚未观察到墓碑 |
| 7 | `Renew` | 同一进程恢复，见键缺失，续约恢复服务 |
| 8 | `Index` | 本地租约检查通过，写入索引成员 |
| 9 | `SendClaim` | 第二次本地检查通过，发出登记 |
| 10 | `ApplyClaim` | 已回收的节点再次登记，违反 `NoReturnAfterReap` |

**影响和边界**　旧实例恢复后重新写入节点索引，登记和对账再次产生指向它的记录。对账不补发上线，设备实际在线却停在离线。新进程使用新 ID，或者旧进程在 24 小时内观察到墓碑，均不满足该轨迹。

**现行处理**　[续约脚本](../../../../services/connector/internal/data/registry/lua/renew.lua) 在键缺失时核对上次签发时刻，满 12 小时拒绝，第 7 步不再成立。[写墓碑脚本](../../../../services/connector/internal/data/registry/lua/tombstone.lua) 的有效期为 86400 秒，立碑时租约已经到期，因此墓碑过期时旧实例距上次签发必定超过 24 小时。[node.renew](../../../../services/connector/server/runtime.go) 遇到拒绝就断开全部连接并退出。限制续约的性质由 [LeaseFailover](#换主与续约限制) 检查。

### 重放两份反例

[默认配置](NodeLease.cfg) 允许两种交错，检查回收前重新核实租约的性质 `RenewalWins`。[在途登记配置](NodeLease.inflight.violation.cfg) 不允许墓碑过期，[长暂停配置](NodeLease.expired.violation.cfg) 要求清理索引时没有未完成的登记。两份反例都保留 `RecheckLease` 与 `RejectTombstone` 并检查同一个 `NoReturnAfterReap`。[条件保证配置](NodeLease.window.cfg) 同时采用两项场景限制，不能据此推断任意调度下都能满足保证。

以下命令在仓库根目录运行。将 `inflight` 换成 `expired` 可查看另一个反例。两次实测 TLC 均以退出码 12 报告上述不变量被违反。`make tla` 会将命中指定反例计为复现成功。

```bash
make tools-tla
(
  mkdir -p tmp
  work=$(mktemp -d "$PWD/tmp/nodelease.XXXXXX") || exit 1
  trap 'rm -r -- "$work"' EXIT
  dir=docs/design/tla/access
  java -XX:+UseParallelGC -Djava.io.tmpdir="$work" -cp .cache/tools/bin/tla2tools.jar \
    tlc2.TLC -workers 1 -metadir "$work/states" \
    -config "$dir/NodeLease.inflight.violation.cfg" "$dir/NodeLease.tla"
)
```

## 换主与续约限制

[LeaseFailover](LeaseFailover.tla) 让复制可以任意推迟，换主由从库接任并丢失没有复制的写入。续约请求可以停顿任意久后才执行，应答可以丢失。时间从 1 到 11，租约、续约限制和墓碑分别占 2、3、6 步，对应 15 秒、12 小时和 24 小时。租约占两步，应答一直丢失的健康节点才能在租约仍在时超过期限。只要求复制与确认在反复具备条件时终将完成一次，不假设换主会停止。

[ReconnectVerdict](ReconnectVerdict.tla) 从旧会话断开、等待防抖判定开始。新会话的登记可以在节点回收之后才生效，健康节点的租约也可以短暂缺失，会话与租约读取都可以失败。两次读取分开进行，其间其他动作都可以发生。只有已宕机的节点会被回收，没有模拟仍在运行的节点被回收后断开设备。不同来源的事件可按任意先后到达 device。

| 反例 | 去掉的保护与回归场景 |
|---|---|
| [unconfirmed](LeaseFailover.unconfirmed.violation.cfg)、[existing](LeaseFailover.existing.violation.cfg) | 写入主库后立即清理，或遇到已有墓碑就跳过确认。换主丢失墓碑后旧实例续约成功，违反 `NoRevival`。[换主用例](../../../../services/connector/internal/data/registry/tombstone_integration_test.go)在从库在线但没有确认时，由两位领导者先后立碑都须报错，从库恢复并确认后换主，旧实例仍被拒绝 |
| [abandon](LeaseFailover.abandon.violation.cfg) | 把已有墓碑当作处理完毕，确认失败一次后该节点不再回收，违反 `Reclaimed` |
| [age](LeaseFailover.age.violation.cfg) | 续约不检查签发时间，停顿到墓碑过期后重建租约，违反 `NoRevival` |
| [lifetime](LeaseFailover.lifetime.violation.cfg) | 从首次签发起算期限，一直正常续约的节点也被拒绝，违反 `RenewalKept` |
| [elapsed](LeaseFailover.elapsed.violation.cfg) | 租约仍在时也核对签发时间。续约一直生效而应答一直丢失的健康节点被拒绝，违反 `RenewalKept` |
| [unchecked](ReconnectVerdict.unchecked.violation.cfg) | 只看会话条目。迟到的登记留下残留条目，压掉唯一的离线事件，违反 `DeadGoesOffline` |
| [order](ReconnectVerdict.order.violation.cfg) | 先读节点租约再读会话。节点在两次读取之间被回收，随后才生效的登记被误认为已重连，违反 `DeadGoesOffline` |
| [arrival](ReconnectVerdict.arrival.violation.cfg) | device 按到达顺序写状态，多发的旧离线覆盖新上线，违反 `LiveStaysOnline`。多发离线之所以无害，依赖 device 按 epoch 合并 |

滚动升级期间，旧版回收者对应 `unconfirmed`，旧版节点对应 `age`，旧版 processor 对应 `unchecked`，全部副本升级后以上性质才成立。两个模型都没有覆盖主从同时丢失数据、换主前后的时钟差、多批清理和多位回收者。

## 回收后禁止回写的验证

[NodeWriteLease](NodeWriteLease.tla) 对应 [ADR-0072](../../../adr/0072-connector-write-lease.md)，该提议因墓碑不丢失的前提不成立已退回。模型以这个前提为条件，通过不代表方案可用。[默认配置](NodeWriteLease.cfg) 从首次租约与索引确认后开始。时间从 1 到 8，保留写入截止、旧签发时间失效和墓碑到期的先后关系，分别距签发 2 步、3 步和距立碑 4 步。目标 slot 最多慢 1 步，检查预留 1 步。允许续约应答丢失或迟到、进程退出、在途写入任意晚执行。正向检查允许本地错过到期，反例仍只在本地租约有效时发送。TLC 状态转储中 7,264 个不同状态满足 `step = "applied"`，2,352 个同时满足 `step = "claim"` 和 `swept = TRUE`，覆盖成功登记和回收后登记仍在途。

[单机及 Cluster 故障验证](../../../../services/connector/internal/data/registry/lease_integration_test.go)中，禁止驱动自动重发后，首次请求仍可在回收后迟到。[三主三从](../../../../test/chaos/connector/lease_integration_test.go)实测换主会丢失没有复制的墓碑。共用宿主时钟无法验证跨主机偏差。目标分片截止和同设备未决隔离未启用，续约的签发时间检查已单独采用。

| 反例 | 保护与回归场景 |
|---|---|
| [claim](NodeWriteLease.claim.violation.cfg)、[index](NodeWriteLease.index.violation.cfg) | 分别拦住已发出的登记、复核补写和索引写，在回收结束后放行。去掉相应的远端截止检查会违反 `NoReturnAfterReap` 或 `NoLateIndex`。新增实现须拒绝这些写入，不留下旧节点索引或会话 |
| [age](NodeWriteLease.age.violation.cfg)、[startup](NodeWriteLease.startup.violation.cfg) | 让旧进程暂停至墓碑过期，或让首次创建的超时重发先成功、原请求迟到。去掉签发年龄检查或允许同 ID 重发会违反 `NoNewLease`。单机与 Cluster 都应检查网络尝试次数、旧 ID 退出与新 ID 重启 |
| [clock](NodeWriteLease.clock.violation.cfg)、[loss](NodeWriteLease.loss.violation.cfg) | 目标分片慢 2 步，旧写入可以越过原截止，违反 `WithinGrant`。分片切换提前丢失墓碑时，旧实例仍可续约，违反 `NoNewLease`。保留两项边界，实施时须另测故障隔离及恢复后的核对 |
| [mixed](NodeWriteLease.mixed.violation.cfg) | 回收者按现有键布局清理，旧写者没有执行时检查，仍违反 `NoReturnAfterReap`。需排空旧命令并核对残留 |
| [forget](NodeWriteLease.forget.violation.cfg) | 回收者在立碑后退出，墓碑过期后恢复。若不再从节点索引继续，`FinishReap` 失败。应最终确认离线、清空成员并移除节点 |

只对可持续执行的回收步骤施加弱公平。活性从立碑时开始，以领导权和存储、离线确认等依赖持续可用为前提。模型将索引写入和会话写入各取一个代表，清理合为一步，另以 `WithinGrant` 检查每次写入都在原截止前，覆盖立碑与扫描完成之间的间隔。未展开启动握手、驱动重试细节、跨多批的清理、同设备多次登记、实际时差或复制协议。启动重复创建、丢失墓碑均按故障的可见结果建模。

### 同节点重连与在途命令

[release 回调](../../../../services/connector/internal/biz/session/lifecycle.go)只在一次 [Registry.Release](../../../../services/connector/internal/data/registry/session.go) 调用内持有本地锁。按 epoch 删除旧条目后，`Unindex` 发出普通 `SREM`。请求超时会释放本地锁，旧命令未必已经执行。[登记](../../../../services/connector/internal/biz/session/link.go)对未知结果记入核对表，未在重连前等待原命令失效。两种路径都可以在同一租约内触发。

[SessionIndex](SessionIndex.tla) 从 A 已写入索引、`claim` 在途，或已删除条目、`SREM` 在途开始。[修订配置](SessionIndex.cfg)允许 A 在超时前后执行或不执行。B 只能在 A 的唯一尝试已确认，或核对者取得原截止已过的证据并完成清理后，开始同节点登记。应将以下顺序作为实现回归，尤其核对旧命令的执行次数、实际成员、条目所有者及回收后的残留。

| 反例 | 故障顺序与预期 |
|---|---|
| [remove](SessionIndex.remove.violation.cfg) | A 的 `SREM` 超时后立即放行。B 的 `SADD` 与登记成功，旧命令移除索引。节点退出后回收查不到 B，第 8 个状态违反 `NoResidue` |
| [claim](SessionIndex.claim.violation.cfg)、[closed](SessionIndex.closed.violation.cfg) | A 的登记超时后立即放行。B 登记后 A 才写入会覆盖 B，违反 `LatestOwner`。B 正常下线并移除成员后 A 才写入，第 6 个状态违反 `ClosedStaysClosed` |
| [retry](SessionIndex.retry.violation.cfg)、[blind](SessionIndex.blind.violation.cfg)、[deadline](SessionIndex.deadline.violation.cfg) | 网络重发先成功、业务重试未核对当前所有者、目标脚本不检查旧截止，分别会让旧操作跨过重连而违反 `Reachable`。单机和 Cluster 都应验证网络错误不触发重发 |
| [stuck](SessionIndex.stuck.violation.cfg) | 忽略未决项且连接已移出本地表，依赖持续正常也无法再接入，违反 `Settled` |

按 [NodeWriteLease](NodeWriteLease.tla) 的时间前提将旧截止简化为 `Expire`，节点继续运行时可取得新租约。核对及回收分别折叠为一次成功提交。只有原截止已过且扫描、核对、提交持续可用时，以弱公平要求未知结果最终解决或退出后完成回收。未假设旧命令一定返回，未模拟核对表容量、跨节点接管、回调队列或多轮超时。

## 验证边界与回归场景

以下场景中的反例文件以 `模块.场景.violation.cfg` 命名。复查实现时同样安排这些时序，按保留保护时的预期断言。外部服务和网络允许持续不可用，未假设重试一定成功。

### 接入与提交

- [SessionEpoch](SessionEpoch.tla) 的 `pending` 先让第二次登记返回并发出踢线，再让第一次登记返回，检验 `PendingKickHonored`。`release` 在第二次登记后确认旧离线，检验 `NewEntrySurvives`。`counter` 丢失踢线后让新连接先退出，再对账，检验 `ReconcileFencesOld`。允许登记未生效或写入后超时，节点退出后由回收者接手。按 [ADR-0020 约定 4](../../../adr/0020-mochi-jetstream-puback-verification.md)，踢线送达前旧连接仍可能提交上行。只检查一次成功对账产生的结果，假定计数器未丢失且 epoch 单调，未覆盖时钟回退。
- [DeviceRevision](DeviceRevision.tla) 的 `order` 在新水位后重投旧事件，`reset` 在旧读取与登记之间丢失整个 slot，检验 `FreshClaim`。读取起点决定代号的有效性。假设权威版本单调，未涉及同名重建、过高水位纠偏和证书协议。
- [OrderedUplink](OrderedUplink.tla) 的 `early` 在存储确认前尝试成功派发，检验 `ConfirmedOnly`。`race` 和 `wake` 让第二条先就绪，分别检验 `Ordered` 与 `Drained`。`probe` 让两个探测同时申请，检验 `OneProbe`。仅为每条消息的本地截止动作和持续可执行的回调派发加弱公平性，关闭连接也终止等待。不验证网络成功、实际写耗时、积压阈值与分区间的吞吐隔离。
- [NodeLease](NodeLease.tla) 的 `racy` 在观察和回收之间续约，去掉写墓碑前的复核会违反 `RenewalWins`。`renew` 去掉续约时的墓碑判定，在清理时没有登记在途且墓碑仍有效时也会违反 `NoReturnAfterReap`。清理折叠为一次操作，未模拟分批回收、多个领导者、SADD 自身在途和清理中途条目变化。

### SDK

- [BusinessSequence](BusinessSequence.tla) 的 `unchecked` 放行跳号，`split` 单独写累计值，`conflict` 对同号异参返回成功，`early` 在同步之前确认，`stall` 保持请求却不再落盘。未模拟多进程写入和整份存储回退。见[业务去重示例](../../../../sdk/device-go/business_sequence_test.go)。

- [SDKOutbox](SDKOutbox.tla) 的 `subscribe` 在 SUBACK 前尝试上报，检验 `AfterSubAck`。`receipt` 先成功确认，应答超时后重发又遭否定确认，检验 `ReceiptSurvives`。`abandon` 先超时放弃 CONNECT，再连续收到两次接管原因码，检验 `OneGraceRetry`。未模拟抖动、真实定时、应答早于 PUBACK、3.1.1 隔离算法与多消息队列。
- [SDKDedup](SDKDedup.tla) 的 `begin` 使写开始记录失败，`interrupted` 在执行后写完成记录前重启，重复投递检验 `AtMostOnce`。写失败允许完整行已落盘或没有生效。保留开始记录时重启识别为中断。内存模式、过期、淘汰、文件重写与把应答真正送到平台均不在此保证内。
- simulator 复用 SDK 收发状态机。负载分片、运行报告与按存储查询核对的统计判定不由上述模型验证。

### 网关与推送

- [GatewayReplay](GatewayReplay.tla) 的 `owner` 在旧租期过后重新占位，再返回旧结果，检验 `OwnerIsolation`。`unknown` 对后端可能已提交或未提交的超时再请求，检验 `UnknownStopsRetry`。崩溃未落未知标记、记录过期后的重试可能再次执行，符合 apigw §5.5 的已知边界。未验证预算、响应内容或后端幂等。
- [RevocationEpoch](RevocationEpoch.tla) 的 `flush` 在写入和落盘之间切换，`recover` 在已确认后丢失整表再初始化纪元，检验 `RevocationHeld`。依据 [ADR-0031](../../../adr/0031-apigw-state-loss-detection-and-recovery.md) 假设确认落盘的版本在单次切换时保留，恢复窗口足以覆盖旧版本寿命。未展开请求格式、实际时钟和各存储节点。
- [TenantRebuild](TenantRebuild.tla) 的 `generation` 在两页间丢失表，随后旧副本尝试标记已同步，检验 `BothPagesPresent`。`merge` 让更旧的页或消息晚到，检验 `MonotoneMerge`。允许重建退出、重试与有缺口时清除标记。未验证列表完整性、版本跳变政策和翻页中的增删。
- [PushSession](PushSession.tla) 的 `register` 在首次核对后、登记前完成吊销，检验 `RevokedInactive`。`pending` 延后租户订阅确认，检验 `SubscriptionFirst`。`notify` 移除登记后的通知处理，检验 `NoticeProcessed`。仅对已写记录后持续可执行的本地通知处理加弱公平性，副本退出则关闭全部连接。限制在广播已达、记录仍保留的窗口，错过广播时的令牌自然到期和在途帧见 [ADR-0045](../../../adr/0045-push-session-revocation-broadcast.md)。
- [PushRefresh](PushRefresh.tla) 的 `swap` 在核对和采用新令牌之间提高授权版本，检验 `NoStaleSwap`。`reorder` 和 `permission` 分别在抬高下限后重投旧版本、让独立的权限核对完成，检验 `VersionEnforced`。只考虑同一身份，未展开通知限速与 SSE 关闭码。
- [PushScope](PushScope.tla) 的 `stale` 与 `backlog` 分别让可见性收缩前的旧请求迟到、让旧积压等待恢复，检验 `VisibleOnly`。`resume` 在上游断开时完成范围刷新，检验 `IndependentPauses`。假定当前代解析结果准确，不覆盖 device 副本缓存失效的传播时延。
