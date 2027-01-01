# 0390 规则窗口在来源缺口之后重新计时

| 项目 | 内容 |
|---|---|
| 编号 | 0390 |
| 日期 | 2027-01-01 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [ADR-0086](adr/0086-rule-source-gap-restart.md)、[规则设计](design/rule.md) §10.5、[统一运行时](design/rule-runtime.md) §7.5、[遥测日志](design/telemetry-log.md) §5.3、[0346](0346-telemetry-log.md)、[0347](0347-telemetry-log-impl.md)、[0351](0351-open-issues.md)、[流重建后的恢复](0391-rule-source-recovery.md) |

## 一、计划

### 1.1 背景与目标

规则服务漏掉一条设备上报后，同一分区全部租户的持续、缺报和计数类规则都停止判断，只能停用再启用，也没有告警。0351 已实测，一条合法但字段过多的属性上报就能触发。0383 已在处理器拒绝这类上报，死信、隔离和超过保留期仍会触发。仓库所有者于 2027-01-01 取消「暂不处理」，并确定方向：

- 缺口能确定设备时只影响该设备，认不出设备时才涉及整个分区。
- 窗口从缺口之后重新计时，已触发的告警保持原状态，不误报，也不误恢复。
- 缺报从缺口之后重新计满一个宽度，设备一直沉默时仍要告警。
- 增加指标与告警。`SOURCE_GAP` 等原因目前都归为 `other`，一并修复。

### 1.2 范围

- 做：设备缺口表，求值时的核对与重新计时，处理器隔离结论携带设备，滚动升级期间的兼容，清理，指标、告警、看板与处置手册。
- 做：离线时长告警派发前的核对。它与窗口共用，原有的判断方式使告警几乎总被跳过，见 2.3。
- 不做：流重建后的恢复命令，见 0391。离线与上线事件本身丢失后的补出。规则读取的文本过长时只让该规则不成立，仍由[未解决的问题](open-issues.md)跟踪。

### 1.3 方案要点

选择与放弃的理由见 ADR-0086，行为见两份设计。实施分为五步，每一步单独验证：

1. 迁移：新表 `rule_device_gap`，`rule_state.resumed_at`、`rule_source_progress.partition_gap_end` 与 `scoped_at` 三个可空列。
2. `pkg/ruleengine`：`Stimulus` 带上界限，`Step` 内统一重新计时。各算子一条用例，另加与完整历史比较的随机用例。
3. 契约与处理器：`TelemetryOutcome.device_id = 11`，处理器在隔离结论中填写。
4. 规则服务：消费者与日志读者给出设备身份，先登记后推进；`VerifyWindow` 返回界限；`LoadState` 同一条查询读取设备界限；离线窗口到期核对。
5. 指标原因改为类型化常量，由同一份清单生成枚举。新增缺口、重新计时和封存三项指标，以及两条告警、手册和看板。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | rule、processor。data 只随契约重新生成代码 |
| API / proto | `TelemetryOutcome` 增加可选字段，向后兼容。没有北向 API 变化 |
| 数据库 / 迁移 | 一张新表，两张表共三个可空列。不改写存量数据 |
| 事件契约 | 仅上述字段 |
| 配置 / 部署 | 没有新配置项。告警规则与看板随观测配置发布 |

预计改动的文件：

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/rule/internal/data/migrations/<新版本>_device_gap.sql` | 表、列、RLS、COMMENT 与授权 |
| 修改 | `services/rule/internal/data/purge/manifest.yaml` | 按租户与按设备删除 |
| 修改 | `services/rule/internal/data/diagnostics.go` | 30 天清理 |
| 修改 | `pkg/ruleengine/{step,window}.go` 与用例 | 重新计时 |
| 修改 | `services/rule/internal/biz/workflow/{source_window,evaluate,timers}.go` | 界限代替冻结 |
| 修改 | `services/rule/internal/data/workflow/{sources,source_progress,telemetry,state,prepare,remote}.go` | 登记、读取与离线核对 |
| 修改 | `services/rule/internal/service/workflow/{consumer,frames,frame_log,device}.go` | 给出可信的设备身份 |
| 修改 | `services/rule/internal/observe/metrics.go` 及各处 `Blocked` 调用 | 类型化原因 |
| 修改 | `api/proto/iot/event/v1/telemetry.proto`、生成代码、`services/processor/internal/service/telemetry_frame.go` | 隔离结论携带设备 |
| 修改 | `deploy/observability/prometheus/rules/rule.rules.yaml` 与规则测试、`grafana/dashboards/iot-rule.json` | 告警与看板 |
| 新增 | `docs/ops/runbooks/rule/iot-rule-source-gap.md` | 处置手册 |
| 修改 | `docs/open-issues.md`、`docs/ops/p1-e2e.md` | 删除已解决的条目，更新注入截断消息后的影响说明 |

### 1.5 风险与回滚

- **误报或误恢复**是最主要的风险，由模型、随机差分用例和新旧版本交错的集成测试覆盖。
- **写入放大**：处理器隔离整个产品时，每条上报登记一次。同一帧内按租户合并，集成测试核对语句数。
- **回退**：上一版本忽略新表和新列，看到 `gap_end` 后恢复为冻结。回退不丢数据，但缺口登记重新影响整个分区。
- 迁移涉及租户隔离，事件契约有变化，既有模型 `Settle` 有修改，三者都需要独立审查。

### 1.6 验证方式

- 设计阶段：`make tla SPEC=rule-gap`、`make tla SPEC=telemetry-log`、`make docs-lint`。
- 中间轮次：`make ci-incremental`，`make test-integration MODULES='services/rule services/processor'`。
- 模型中的反例逐条写成 Go 测试：登记与推进之间退出，求值的两次读取之间登记缺口，时钟相差 2 秒，缺口后设备一直沉默，计数恢复前的不确定期，上一版本确认后没有留下记录。
- 在 `make up` 环境让一台设备的上报转入死信，确认同一分区其他设备的缺报规则照常触发，该设备的规则在一个宽度内恢复，告警与看板有显示。
- 最后一轮：`make generate`、`make lint-breaking`、无分片的 `make test-integration`、`make up` 与 `make load SCENARIO=smoke`、`make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/rule/internal/data/migrations/20270101060005_device_gap.sql`、`migrations.go` | `rule_device_gap` 表、三个可空列、行级安全与注释。另一条 Go 迁移收回平台账号的默认授权 |
| 修改 | `services/rule/internal/data/purge/manifest.yaml`、`diagnostics.go` | 按租户与设备清理，满 30 天删除。等待行锁之后重新判断期限 |
| 修改 | `pkg/ruleengine/{decision,step,checkpoint}.go` | `Stimulus.GapEnd`、`Snapshot.ResumedAt` 与 `restart` |
| 修改 | `services/rule/internal/biz/workflow/{source_window,evaluate,input,types,actions}.go` | 先读位置再读状态，用界限代替冻结，离线窗口核对 |
| 修改 | `services/rule/internal/data/workflow/{sources,source_progress,telemetry,state,remote}.go` | 登记、读取、滚动升级的检测，离线核对改为比较会话代与状态 |
| 修改 | `services/rule/internal/service/workflow/{device,consumer,frames,frame_log,intake}.go` | 核对丢失上报的设备身份，死信重放再次失败时不登记缺口 |
| 新增 | `services/rule/internal/observe/source.go` | 类型化的原因，缺口、重新计时与封存三项指标 |
| 修改 | `services/rule/internal/observe/metrics.go` 与全部 `Blocked` 调用 | 参数由字符串改为类型化常量 |
| 修改 | `api/proto/iot/event/v1/telemetry.proto`、`services/processor/internal/service/telemetry_frame.go` | 隔离结论携带设备 |
| 修改 | `api/proto/iot/rule/v1/definition.proto` | 只改注释，向用户说明连续次数条件可能再触发一次 |
| 修改 | `services/processor/internal/biz/normalize_test.go` | 更正注释，重复的标识符只影响这条上报 |
| 修改 | `deploy/observability/prometheus/rules/{rule,telemetry}.rules.yaml` 与规则测试、`grafana/dashboards/iot-rule.json` | 两条告警、三个面板，更正帧丢失告警中“窗口已冻结”的说法 |
| 新增 | `docs/ops/runbooks/rule/iot-rule-source-{gap,sealed}.md` | 处置手册，其中的 SQL 用 `rule_ro` 账号实际执行过 |
| 新增、修改 | `docs/design/tla/rule-gap/`、`docs/design/tla/telemetry-log/Settle.tla` | 窗口结论与完整历史比较。跨越缺口后重新计时，不等旧截点 |
| 新增、修改 | `docs/adr/0086-rule-source-gap-restart.md`、设计文档、运维手册、指标登记表、`CHANGELOG.md`、`docs/open-issues.md` | 决策、现行行为，删除已解决的问题 |
| 新增 | `pkg/ruleengine/gap_test.go`、`services/rule/internal/data/workflow/source_gap_integration_test.go`、`services/rule/internal/data/diagnostics_integration_test.go` | 见 2.3 |
| 新增 | `test/e2e/p3_offline_test.go` | 真实设备断开超过时长后开警，重新上线后恢复，在线设备没有告警 |

### 2.2 与计划的偏差

- **缺口指标多一个范围 `stream`**。`DOMAIN` 与 `TIMERS` 也会登记丢失，它们不影响设备窗口，归入分区会误导值班。
- **封存指标只在封存期间有序列**。流名随分区数变化，不能预先输出 0。告警以序列存在为条件。
- **封存的指标、告警与手册随本次交付**，恢复命令留在 0391。此前封存后只能停在原处，手册已写明。
- **首次激活不带界限**。激活只建立状态，第一次到期时再重新计时，少一次来源查询。
- **离线窗口取消等待后起点不移动**。起点是断开时刻，派发前还要与 device 的记录核对。
- **唤醒先核对来源位置，再判断是否仍有效**，因此已作废的唤醒也会多一次来源查询。顺序反过来会漏掉两次读取之间登记的缺口。
- **多一条授权迁移**。迁移账号的默认授权会把新表交给平台账号，而设备缺口是租户数据。
- **`Remote.RecheckOffline` 改了签名和判断方式**，只传离线核对需要的字段，按会话代与状态判断，供派发与窗口共用。
- **新起点放在 `ruleengine.Snapshot.ResumedAt`，不进入编码**，由规则服务存入 `rule_state.resumed_at`。内核要同时知道绑定的生效时刻和新起点，才能让缺报只用采样时刻核对前者。快照编码没有变化，上一版本仍能解码。
- **滚动升级没有增加列**。`partition_gap_end` 同时记下上一版本的写入，在 `gap_end` 有值时才生效。`scoped_at` 仍然需要：要知道 `updated_at` 是谁写的，就必须另存本版本自己的写入时刻，换成“最近一次看到上一版本写入的时刻”不能减少列数。
- **恢复命令也处理连错 NATS 造成的封存**，流没有更换时保留已登记的位置，舍弃超过现有流末尾的部分。模型、规则设计与 0391 计划已经补上，实现仍在 0391。
- **`docs/ops/p1-e2e.md` 没有修改**。截断消息在数据服务留下的覆盖缺口仍不能自动修复，原有说明依然成立。

基线移到包含 0383、0385～0388 的版本后，按新代码核对了 0387 的影响：最后一次处理失败时先登记缺口再写死信，因此死信写不进去不影响窗口。只有最后一次处理中途退出时，消息没有处置记录，窗口等待到死信写入，再按整个分区重新计时。

### 2.3 验证结果

**去掉保护后，对应的用例按预期失败。** 每项恢复后通过。

| 去掉的保护 | 失败的用例与现象 |
|---|---|
| 先登记设备缺口，再推进位置 | `TestGapRecordedBeforePosition`：登记失败时位置已前进，应为 1，实际 2 |
| 先读位置，再读状态与设备缺口 | `TestGapBetweenReads`：误报缺报。`TestWindowRestartsOnExpiry`：读取顺序不符 |
| 界限加 2 秒时钟余量 | `TestGapClockMargin`：提前告警 |
| 发现上一版本写过进度 | `TestGapFromLegacyReplica`、`TestProofLegacyWrite`：界限为空 |
| 本版本写入时保存界限 | `TestGapFromLegacyReplica`：巡检后界限丢失。`TestLogLegacyReader`：误报缺报 |
| 没有缺口时也记下上一版本的写入 | `TestLogLegacyReader`：误报缺报 |
| 没有缺口时界限不生效 | `TestGapFromLegacyReplica`、`TestProofLegacyWrite`：没有缺口却让窗口重新计时 |
| 登记第一个缺口时清空已经过去的界限 | `TestProofLegacyWrite`：上一版本已全部退出，界限仍然生效 |
| 首次登记来源时写入 `scoped_at` | `TestGapScopedToDevice`、`TestLogLostDevices`：新登记被当成上一版本的写入，出现分区界限 |
| 换流前并入上一版本归档的时刻 | `TestLogRenewedFromLegacy`：界限为空 |
| 认得出设备时只登记这台设备 | `TestGapScopedToDevice`、`TestLogLostDevices`：出现分区界限 |
| 跨越缺口优先于等待截点 | `TestWindowRestartsOnExpiry`：继续等待旧截点。`TestWindowRechecksOffline`：已核实的离线仍在等待 |
| 已有处置记录的位置不再登记设备缺口 | `TestGapRecordedOnce`：界限随重试后移 3 秒。只比较连续位置、不看其后的记录时同样失败 |
| 死信重放再次失败时不登记缺口 | `TestLostOwner`：两条重放都被记为丢失 |
| 缺报从界限起计满一个宽度 | `TestGapMissing`：沿用原截止，在 190,000 ms 误报。`TestDifferentialGap`：MISSING 六组参数全部不符 |
| 缺报重新计时后仍登记截止 | `TestGapMissing`：设备一直沉默，190,001 ms 应告警而没有告警 |
| 首次求值已重新计时，不再套用首报宽限 | `TestGapMissing`：114,999 ms 误报 |
| 计数保留一个宽度的不确定期 | `TestGapCount`：20,000 ms 提前恢复。`TestDifferentialGap`：COUNT_IN 在 32,000 ms 与完整历史不符 |
| 保留已触发的状态 | `TestGapHold`、`TestGapMissing`、`TestGapCount`，`TestDifferentialGap` 十二组参数全部不符 |
| 保存已越过的界限 | `TestGapHold`、`TestGapMissing`：反复重新计时，不能停止 |
| 缺报不用采样时刻核对新起点 | `TestGapMissing`：150 秒收到的上报被丢弃。`TestDifferentialGap`：MISSING 在 50,956 ms 误报 |
| 其余算子用采样时刻核对新起点 | `TestDifferentialGap`：HOLD 在 247,898 ms 误恢复 |
| 丢弃界限之前的排队观测 | `TestGapHold`：31,999 ms 提前触发。`TestDifferentialGap`：MISSING、COUNT_IN、HOLD 都与完整历史不符 |
| 保留界限之后的排队观测 | `TestGapMissing`：乱序等待中的上报没有续期，截止提前 |
| 新起点不早于已封闭的水位 | `TestGapCount`：等待登记到已经结算的时刻，内核报状态不合法 |
| 清理前按提交后的期限再判断 | `TestCleanKeepsRenewedGap`：等锁期间推后的界限被删除 |
| 隔离结论携带设备 | `TestTelemetryIsolation`：设备为空 |
| 界限之前收到的上报不续期 | `TestGapMissing/received_before`：应在 190,001 ms 告警，提前到 190,000 ms |
| 离线核对失败后按次数延长重试间隔 | `TestOfflineAlarm/lagging`：第二次失败后只过 1 秒就再次被领取，应等 2 秒 |
| 缺口告警包含 `stream` 范围 | 把任一分支的 `scope!="partition"` 改成 `scope="device"`，promtool 用例失败 |

指标缺陷在修改前复现：`SOURCE_GAP`、`SOURCE_BACKLOG`、`SOURCE_STALLED`、`SOURCE_CHECK`、`SOURCE_DEAD_LETTER`、`SOURCE_WRITE`、`ARCHIVE_CAPACITY`、`ORPHAN_REFERENCE`、`CRON_HISTORY_GAP`、`WORKER_RETRY` 都归为 `other`。修改后 `TestReasonLabels` 逐个核对标签，新增原因时编译期就有对应的位置。

`TestDifferentialGap` 随机丢弃上报，把每个结论与包含丢失上报的完整历史比较。三种算子共 12 组参数，每组 100 个种子：乱序等待 0 或 5 秒，设备时钟偏慢 120 秒、准确或偏快，延迟 0～10 秒。修复后临时放大到每组 3000 个种子，全部通过。`TestGapWaitsForDeadLetter` 核对死信没有写入时窗口等待、写入后重新计时。

**第一轮独立审查。** 两位审查者并行，以下问题都先写用例在当时的代码上确认失败，再修复。

| 发现 | 修复前的失败 | 修复 |
|---|---|---|
| 缺报重新计时后仍用采样时刻核对新起点，设备时钟偏慢或上报延迟时误报 | `TestGapMissing/sample_time`，时钟偏慢 120 秒，150 秒的上报记为 `BEFORE_STATE_EPOCH`。`TestDifferentialGap` 有五组缺报参数误报 | 缺报只用接收时刻核对新起点，其余算子的规则见[统一运行时](design/rule-runtime.md) §7.5 |
| 跨越缺口的离线窗口几乎总被取消 | `TestOfflineAlarm/gap`：设备仍在同一次离线中，窗口被取消 | `RecheckOffline` 按会话代与状态判断，device 落后时保留等待 |
| 离线时长告警在派发前被跳过，是原有缺陷 | `TestOfflineAlarm/continuous`：没有缺口，走完整派发，结果为 `SKIPPED` | 同上 |
| 上一版本读取遥测日志时因别的设备的缺口而冻结，新版本误报 | `TestLogLegacyReader`：误报缺报。模型 `WindowGap.note` 得到同样的反例 | 没有缺口时也保存上一版本的写入时刻 |
| 清理可能删掉等锁期间推后的界限 | `TestCleanKeepsRenewedGap` | 外层删除重复期限条件 |
| 重复登记推后界限 | `TestGapRecordedOnce`、`TestLostOwner` | 已有处置记录时跳过，重放只推进位置 |

离线告警的缺陷自 P3 首次交付（`62fcc7b9`）就存在：事件时刻精确到纳秒，device 保存到微秒，证据中的起点取到毫秒，却按相等比较。没有发现的原因是单元测试全部使用整秒时刻，集成与业务层用例的替身返回固定结果，`test/e2e` 没有离线时长告警的用例。`TestOfflineAlarm` 改用带纳秒的时刻和真实的 `Remote`，从断开一直走到告警服务。

`test/e2e` 补上 `TestP3OfflineDuration`，用真实的接入节点、device、rule 和 alarm 走完整条链路。编写时只做了编译和静态检查，运行结果随最后一轮记录。

自查时另外发现一处同类问题：上一版本归档的遥测日志进度没有分区界限，换成新来源代时会丢失，由 `TestLogRenewedFromLegacy` 覆盖。

**第二轮独立审查。** 两位审查者都通过，没有阻断。收尾时按意见修改了以下几处：

- 离线核对失败的重试间隔由固定 1 秒改为从 1 秒加倍到 1 分钟。次数取等待已有的领取计数，没有增加列。
- `TestGapMissing` 补上界限之前收到上报的时序，缺口手册更正损坏帧的保留时间，更新日志说明以前跳过的离线告警不会补发，规则设计写明两项剩余风险。
- `rule-gap` 模型合并了不影响结论的状态，并补上连错 NATS 时混入越界序号的情形。这些改动在审查结论之后写入，状态数与审查者自行验证同样改法时得到的一致。

两份手册中的 SQL 由 psql 以 `rule_ro` 账号逐条执行。不设置租户时报 `unrecognized configuration parameter "app.tenant_id"`，按手册执行得到预期的行，单台设备的查询只返回指定租户的数据。

**热路径。** 求值没有增加数据库往返。同一台机器交替运行修改前后的程序各三轮，每轮同一台设备连续求值 2000 次，取每轮 P50：

| 场景 | 修改前 P50 | 修改后 P50 | 每次求值的事务数 |
|---|---|---|---|
| 持续条件，数值稳定 | 12.4、24.3、12.0 ms | 12.3、11.8、12.8 ms | 5.07～5.09，前后相同 |
| 持续条件，数值反复 | 13.7、14.0、13.5 ms | 14.0、14.9、14.1 ms | 5.03～5.05，前后相同 |

机器上同时有其他任务，第二轮修改前的 24.3 ms 受其影响。状态查询单独测量（5 万个状态、2 万条设备缺口、应用账号、行级安全生效，各六轮每轮 5000 次），由 0.54～0.58 ms 增至 0.56～0.62 ms，约慢 0.02 ms。`EXPLAIN (ANALYZE, BUFFERS)` 显示新增部分是对 `uk_rule_device_gap_tenant_id_device_id` 的一次索引查找，多读 2 个缓冲页，其余计划与修改前相同：

```text
Nested Loop Left Join (actual time=0.017..0.018 rows=1) Buffers: shared hit=9
  ->  Nested Loop Left Join (rows=1) Buffers: shared hit=7
        ->  Result (rows=1)
        ->  Nested Loop
              ->  Index Scan using idx_rule_state_head_tenant_id_object_id on rule_state_head h
              ->  Index Scan using pk_rule_state on rule_state s
  ->  Index Scan using uk_rule_device_gap_tenant_id_device_id on rule_device_gap g (rows=0) Buffers: shared hit=2
Execution Time: 0.036 ms（修改前 0.024 ms）
```

**已执行的检查**

- 模型：`make tla SPEC=rule-gap` 28 个配置、`make tla SPEC=telemetry-log` 44 个配置全部符合预期，状态数与[规则设计](design/rule.md) §10.5 一致。`rule-gap` 中 10 个配置属于 0391 的恢复流程，整个主题约需 7 分钟。
- 单元测试（`-race`）：`pkg/ruleengine`、`services/rule`、`services/processor` 的全部包通过。
- 集成测试：`make test-integration MODULES='services/rule services/processor'` 全部通过。收尾修改之后只重跑了 `services/rule/internal/data/workflow` 中离线告警、缺口、来源与遥测日志的用例，通过。
- 契约：`make generate` 与 `make lint-breaking` 通过。生成时无关的 device mock 变化已还原。
- `make lint-focus`、`make lint-arch`、`make lint-sql`、`make lint-test`、`make docs-lint` 通过。
- `scripts/verify-observability-rules.sh --grafana` 通过，新增两组告警用例，覆盖三种影响范围、重启清零、启动巡检早于首次抓取、人工换代和序列消失。

- TLA+ 范围（telemetry-log）：规则窗口跨越缺口后由冻结改为重新计时，并且不再等待旧截点，因此 `Settle` 的结算动作放宽启动条件，终态 `frozen` 改名为 `restarted`。三条性质的含义、六个反例、参与者、故障和公平性假设都没有删减，不同状态数由 176,811 增至 231,288。
- TLA+ 独立审查（telemetry-log）：通过，两位独立审查者两轮通过。第一轮复跑 44 个配置全部符合预期，176,811 与 231,288 两个状态数都已复现。退出放宽到 3 次后正常配置通过，6 个反例仍违反原来的性质，去掉对缺口的判断会违反 `Whole`。
- TLA+ 版本（telemetry-log）：f39a6ca26f3dfe83694adc154d4076193894b6072cde7e615768c62388bf1106
- `rule-gap` 是新主题，没有删减既有的性质，两位独立审查者两轮通过。收尾时的两处改法由审查者提出并先行验证：缩小后 `note`、`beat`、`mixed` 三个反例仍违反 `Sound`，恢复流程的正常配置 1,039,724 个状态全部通过。

### 2.4 遗留问题与后续事项

- 没有在运行的全栈环境中注入死信核对告警与看板。全仓集成、冒烟、`TestP3OfflineDuration` 和 `make ci` 与同批改动一起执行，结果见 [0391](0391-rule-source-recovery.md)。
- 新旧版本并存只用数据库写入模拟上一版本，没有同时运行两个版本的程序。
- 流重建后的恢复命令见 0391。
- 验证中发现一个原有缺陷，与本次改动无关：缺报告警恢复后，设备只上报一条又沉默时，不再触发新的缺报告警。已登记到[未解决的问题](open-issues.md)第 1.1 节。
- 滚动升级期间持续条件可能漏报一次的边界见[规则设计](design/rule.md) §10.5“已知边界”，不增加机制。
