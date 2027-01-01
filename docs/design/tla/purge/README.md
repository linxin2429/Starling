# P4 清理、身份与发布验证附录

本附录对应[数据清理与租户注销](../../p4-purge.md)、[IAM](../../p4-iam.md)、[部署与运维](../../p4-operations.md)，也核对了[验收设计](../../p4-acceptance.md)第 7、9 节。注销证明与清理后迟到写入按 [ADR-0069](../../../adr/0069-purge-completion-evidence.md) 检查。模型假定主库不丢失已确认的许可与登记，切换主库后不满足时按该 ADR 第 4 条处理，由故障演练验证。回执与任务持久标记已实现，writer 排空机制由 PG4-07 实施。

## TLA+ 模型

在仓库根目录运行 `make tla SPEC=purge`。表中是正常配置探索的不同状态数。`baseline.cfg` 和 `current.violation.cfg` 保留 [0297](../../../0297-tla-coverage.md) 原协议的检查和反例。

| 模型与章节 | 参与者和界限 | 检查内容 | 状态数 |
|---|---|---|---:|
| [PurgeStages](PurgeStages.tla)，清理 §4.3、§5、§8.2～8.4 | 三种范围，2～4 个参与方，2 轮 | `FreshReceipts` 只承认现轮已发回执且前序阶段齐全。`Progress` 在编排轮询持续成功时，已收齐回执的阶段最终退出 | 1248 |
| [TenantProof](TenantProof.tla)，清理 §5.2～5.6、§7.3、§8.1、§12.2 | 1 个租户、1 个申请，至多 3 轮，各轮 1 批，前任及接管者可以删除同一对象 | `WithdrawalWins` 撤回后不能启动。`ProofEvidence` 要求至少两轮，末轮上报零且核零，入终态前有证明。默认配置另查 `FullZeroPass`、`ExplicitZero`、`ClosedBeforeReport`、`DecisionProgress` | [默认](TenantProof.cfg) 194，[混合回执](TenantProof.rolling.cfg) 200，[原协议](TenantProof.baseline.cfg) 47 |
| [ProductRelease](ProductRelease.tla)，清理 §5.3、§7.2、§8.4、§9.2 | 2 个执行器、1 个产品，阶段重置 1 次 | `ReleaseOnce` 新旧执行器交错、重试、重置后用量退还至多一次 | 28 |
| [PurgeFence](PurgeFence.tla)，清理 §6 | 1 个仍有效的产品、1 台已删除设备、1 个可能落后的写入副本、1 个在途批次 | `NoWriteOnHit` 有效墓碑已加载时，重放不得获准。默认配置另查 `NoRecreation`、`CleanCompletion`、`CompletionProgress` | [默认](PurgeFence.cfg) 86，[混合版本](PurgeFence.rolling.cfg) 92，[原协议](PurgeFence.baseline.cfg) 18 |
| [PurgeRecovery](PurgeRecovery.tla)，清理 §12.4、运维 §6.2 | 1 次回退，5 种恢复历史，2 个同阶段参与方中的 1 个恢复 | `RestoreBarrier` 先核实历史再开放清理，已撤回、未完成、有证明分别处理。`ReopenReported` 运行中已上报的参与方必须重做。没有回执的也要重做，模型不含这种历史，由 `TestIntegrationCoordinator` 的恢复用例核对 | 22 |
| [IdentityStep](IdentityStep.tla)，IAM §5.1、§5.2、§5.5、§6、§11 | 1 个用户、1 个身份源、2 个并发请求，最多 5 次读取 | `AtMostOne` 同一绑定、同一时间步或同一恢复码至多一次成功。`CurrentIdentity` 提交时身份源启用且关联仍在 | 1603 |
| [Authority](Authority.tla)，IAM §5.6、§5.7 | 2 位在任安全管理员、1 个被分配角色的用户、1 个分组 | `HasOfficer` 保留最后一人。`Separation` 变更后权限只命中至多一类。`ScopeOnly` 范围外访问仍需功能权限和有效授权缓存 | 256 |
| [AuditSeal](AuditSeal.tla)，IAM §5.10、§6、运维 §6.3 | 2 个相邻窗口，各有 0～1 条日志 | `StableWindow` 登记后无迟到写入。`LockedManifest` 登记需先通过保留锁检查。`MatchingPrefix` 登记的每段历史与相应对象一致 | 176 |
| [RowRewrite](RowRewrite.tla)，IAM §5.12 | 1 个后台执行器、1 位业务写者、共享版本列的 2 个字段 | `NoLostUpdate` 后台重写不能覆盖已提交的业务修改，即使写者曾缓存旧版本 | 62 |
| [RollingRelease](RollingRelease.tla)，运维 §5.3～5.5、[契约](../../p4-contracts.md) §10 | 各 2 个 iam、processor 副本，1 个网关和 1 组读者，至多 1 条在途计划 | `CompatiblePlan` 格式 2 尚未排空时读者与 processor 必须兼容。`LoginRoute` 新 iam 需新网关。`TenantCompatible` 已有新租户状态时保留全部新 iam 副本 | 默认 20，[混合版本](RollingRelease.rolling.cfg) 20 |

### 证据不足时如何推进

- `TenantProof` 用 `armed` 表示首次允许删除前持久化的标记。删除未提交可停在原状态，提交后失去计数则重扫。目标被另一清理移走仍保留标记。回执以标记、计数及核零结果为据，`deleted` 仅供核对。`ClosedBeforeReport` 禁止未决删除跨轮，`FullZeroPass` 检查末轮实际没有删除，`ExplicitZero` 要求明确的零删除回执。混合配置允许旧参与方缺少证明位。若编排轮询反复成功，`DecisionProgress` 要求收齐回执的轮次最终离开待决状态。默认状态转储中，第 2 轮实际删过却上报下限为零且未出具证明的状态有 4 个，挂起有 12 个，第 2、3 轮完成各 4 个。
- [跨轮反例](TenantProof.cross.violation.cfg)只放开未决删除时的回执。第 1 轮 `Submit` 后接管者删除成功，前任 `LoseOwner`，核零后直接完成本轮。第 2 轮开始时同键被重写，前任的 `Settle` 才生效。第 2 轮此时没有自己的删除标记，实际却已发生删除。第 18 个状态写出证明，违反 `FullZeroPass`。默认配置中，目标已空、仍在核实且前任删除结果未知的状态有 36 个，必须等到能证明该许可已结清。
- `PurgeFence` 的 `cached` 表示已安装生效后的快照。单个落后实例可以一直不刷新，其他实例视为已追平。准入时登记在途，`Timeout` 后仍由 `Resolve` 选择最终是否生效。退出不撤销已发请求。只有确认排空或已核实退役才能继续，重新加入前加载主库快照。混合配置从旧版本仍可写入开始。`CleanCompletion` 要求完成时子表不存在，`NoRecreation` 禁止完成后再建。屏障持续满足且到期扫描反复成功时，`CompletionProgress` 要求最终完成。默认状态转储中，已装入生效快照但仍有未知写入的状态有 8 个，完成的有 20 个，其中 4 个仍有旧快照响应可能到达。
- 两项进展性质都用 `pulse` 翻转表示成功轮询，不假定故障停止。只拆出一份旧许可，接管者删除的实际生效点合并为单步。未验证多个实例登记的数据库隔离级别、存储终局证据的取得方法、真实等待时限、历史备份与墓碑过期后的重放。重启后能否自动结清未决删除与写入须按清理 G5 单独实测，缺少证据时保持受阻，不能判作恢复通过。

### 原协议在受限工况的正向对照

以下对照单独改变调度或故障条件，沿用同一业务性质。TLC 的状态导出确认执行可到达终态。为核实两项检查能实际发现错误，还在临时配置中逐一去掉保护复测。

| 配置 | 限制与保留的交错 | 正向结果及反查 |
|---|---|---|
| [PurgeFence.refreshed](PurgeFence.refreshed.cfg) | 限定副本最晚在最终复查前已成功刷新。首遍结束仍可暂时缺少墓碑，允许重复投递 | 10 个状态，能到达 `done`，`NoRecreation` 通过。在同一工况下去掉命中检查后违反该性质 |
| [TenantProof.counted](TenantProof.counted.cfg) | 只排除删除已提交、计数丢失这一故障。保留每轮之间的迟到写入、冷静期撤回和第三轮仍删到数据后的挂起 | 32 个状态，第 2、3 轮都可写证明并完成，挂起也可达，`FullZeroPass` 通过。在同一工况下忽略非零回执后违反该性质 |

默认配置和下文两份原协议反例均允许刷新持续失败或计数丢失。对照中的限制不能作为生产假设。

## 原协议的反例

以下配置与对应的 `baseline.cfg` 使用相同的动作和常量。复核时可直接运行下列命令。两个配置均应报告指定不变量违反并返回 12。把 `model` 改为 `PurgeFence` 可检查第二项。

```bash
(
  model=TenantProof
  dir=docs/design/tla/purge
  mkdir -p tmp
  work=$(mktemp -d "$PWD/tmp/trace-purge.XXXXXXXX") || exit 1
  trap 'rm -r -- "$work"' EXIT
  java -XX:-UsePerfData -Djava.io.tmpdir="$work" -cp .cache/tools/bin/tla2tools.jar \
    tlc2.TLC -workers 1 -metadir "$work/$model" \
    -config "$dir/$model.current.violation.cfg" "$dir/$model.tla"
)
```

### 清除证明使用的零计数可能少计

[TenantProof.current.violation.cfg](TenantProof.current.violation.cfg) 的 `FullZeroPass` 在第 16 个状态违反。[ADR-0067](../../../adr/0067-cascading-purge.md) 决策第 6 项、清理 §4.2 和 §7.3 要求有完整一轮实际没有删除任何数据。原协议依据上报的 `deleted_count` 决定是否再做一轮。§5.6 及 [PurgeItem](../../../../api/proto/iot/common/v1/purge.proto) 则明确该值只是下限。

1. 第 1 轮有删除，计数保存，阶段 1、2 完成。在进入下一轮时出现一项迟到数据。其余参与方均上报零。
2. 第 2 轮的 `DeleteBatch` 提交了唯一一次非空删除，`deleted = TRUE`。在保存计数之前退出，`SaveOrLose` 回到上一个游标。
3. 同一批重做没有删到数据。剩余数量和持久计数均为零，`Report` 正常完成。两个阶段的上报满足 §5.2。
4. `Decide` 进入本地清理，`StoreProof` 写出证明。两轮都有实际删除，未进入第三轮。

影响是少做了用于检测反复写入的一轮复查。此轨迹的末次核零真实成立，不能由此推断已经留下数据。回归场景可合并验收 §7.3 第 4 项的轮间写入与 §7.4 的批后退出，独立核对实际删除与证明中的轮数。验收允许使用短冷静期和有效上传地址，生产冷静期长于上传地址有效期，生产复现还需要其他轮间写入来源。

### 写入副本刷新滞后时设备子表可能重建

[PurgeFence.current.violation.cfg](PurgeFence.current.violation.cfg) 的 `NoRecreation` 在第 6 个状态违反。原协议允许刷新失败后继续写入，依靠写入计划与 25 小时复查。清理 §14.1 记录了单独删除子表后带标签写入可自动重建。此项是**带故障条件的设计反例**。

1. 在写入副本已启动但未加载新墓碑时写入设备墓碑。该副本的后续增量刷新持续失败。其他执行器仍能访问数据库和时序库。
2. `WaitEffective` 后到达首遍删除时刻，`FirstPass` 删除子表。经过 25 小时，`FinalPass` 再次核零，`Report` 确认完成。墓碑仍在保留期内，该副本的 `cached` 始终为假。
3. 此时在[允许重放的范围](../../../standards/messaging-nats.md)内，由该副本接到一次可核实、数据点未过保留期的旧属性事件重放。原 EVENTS 已过期不阻止从死信重新发布。产品、超级表和租户路由都仍存在。
4. `Replay` 没有命中墓碑，`child` 再次为真。该批次已结束，不会自动触发第三遍核零。

影响只涉及上述条件下的设备批次。回归时保持一个副本的墓碑刷新失败，同时确认普通写入、进度提交和清理执行器可用，按上述顺序对照子表、回执和刷新告警。若故障迫使该副本重启全量加载，或上游不允许这条事件重放，则缺少本轨迹的必要条件。没有在真实集群做故障注入，也没有对产品或租户级清理外推。

## 去掉保护后的反例与回归场景

以下 32 份配置均以 `<模型>.<场景>.violation.cfg` 命名。每次只撤掉指定保护。表中给出实施时可以独立复核的事件顺序和应观察的结果。

| 模型 | 场景 | 回归验证 |
|---|---|---|
| PurgeStages | `stale`、`poll` | 重开后送达前轮回执，当前阶段仍缺该服务。再送齐本轮回执，使编排循环持续成功，必须推进 |
| TenantProof | `withdraw`、`report` | 到期扫描后抢先撤回，原运行不能启动。第二轮上报删到数据时应进第三轮 |
| TenantProof | `reset`、`missing`、`stall` | 第二轮保存计数前退出，重做不能清空删除标记。收到旧回执或计数下限为零但无证明位时须再做一轮，持续成功的轮询必须推进 |
| TenantProof | `open`、`cross` | 接管者重删成功后旧请求仍可能落地，不得提交完成回执。结清后重写同键，第二轮应实际清除，第三轮才可签发 |
| ProductRelease | `revision`、`reset` | 两个执行器先后提交同一版本，或阶段重置后再取任务，用量总共只退一次 |
| PurgeFence | `ignore` | 刷新成功、生效、删除子表后重放，不能再建表 |
| PurgeFence | `skip`、`timeout`、`rollback`、`stall` | 一副本漏刷新或旧批超时，不能确认排空。旧快照晚到不能覆盖新快照。所有写入者排空后持续成功的扫描必须完成清理 |
| PurgeRecovery | `skip`、`doneonly` | 恢复 iam 前后分开核对已撤回、已开始和有证明三类。仅恢复参与方时，让其余服务晚完成，确认已回执的运行中任务也重做 |
| IdentityStep | `step`、`provider` | 两次读取后并发提交相同时间步，仅一次成功。读取后先停用身份源或解除关联，提交不能成功 |
| Authority | `last`、`roles`、`grant` | 两次免职同时读到两名在任者，只有一次成功。分两次分配跨类职责，后一次拒绝。分组命中仍需功能权限且不可使用已过期缓存 |
| AuditSeal | `early`、`head`、`compare` | 整点前取时钟并在允许时间内迟交，清单包含该行。锁配置不足不能登记。写对象后退出、数据库恢复到少一行，重做时不得登记不同清单 |
| RowRewrite | `version`、`one` | 旧版本写者在扫描后提交第二个字段，后台的旧快照更新必须影响零行，重新读取时两列均保留 |
| RollingRelease | `early`、`drain`、`gateway`、`state` | 混合版本禁止开格式 2，关开关仍要排空计划。网关须晚于 iam 回退，有新注销状态时 iam 不能回退 |

## 假设与覆盖边界

- **清理**。以一次有效调用表示身份、租户、范围均已核实。第一阶段两个参与方可反复等待、受阻和重试，下一阶段每阶段只取一方。提醒只触发回源，已发送回执留在集合中可反复投递；请求未送达、未提交和重复的无效动作可停留原状态，响应丢失时编排方已提交而本地仍在等待。阶段与 outbox 视为同一事务，持续成功轮询由 `pulse` 反复翻转表示，不假设任一节点最终恢复。选择性重开、人工解除挂起、清单完整性、租户隔离和每日吞吐量不在检查内。
- **身份与授权**。按 [ADR-0063](../../../adr/0063-mfa-and-external-identity.md)、[ADR-0064](../../../adr/0064-officers-and-resource-grants.md) 取一次成功的第一步与三个验证分支，暂停分支只取一个恢复码。用数据库提交历史区分重复提交，身份源删除只抽象为停用后解除关联，不覆盖目录同步、协议解析、角色模板通配匹配、失败阈值推导或跨服务分组成员变更。缓存失效广播可丢失，到期以一次动作表示，不证明实际时延。
- **封口与批处理**。按窗口顺序用布尔序列代表已锁定清单的前缀，假设提交遵守 2 分钟约束，封口等待 5 分钟。只检查自动登记路径，排除人工接受差异、归档分区删除、失败审计限流、编码与算法。字段重写只用集合表达内容改变，未模拟密文。导入导出复用长任务框架，未在这里重复验证。
- **发布与恢复**。只对两条版本依赖和新租户状态做交错检查。滚动场景从 processor 新旧各一个副本开始，允许继续升级或回退。读者就绪合并为一个条件，不模拟运维等待时长、外部系统及时钟误差。恢复依赖可用的外部证据，已选中的参与方按完整轮次重新执行，未覆盖历史记录过期和不同备份时间点的联合恢复。
