---
status: 已接受
date: 2026-12-19
decision-makers: 仓库所有者 + 架构组
---

# ADR-0019 TDengine STMT2 技术验证④：写入、schema 演进与故障切换的实测结论

## 背景与问题

ADR-0005 选定 TDengine 3.4 作为设备时序存储，设计文档 §10 把「TDengine STMT2（ws/unified）批写吞吐、自动建子表、负载下 ADD COLUMN、复合主键幂等」列为 P0 四项技术验证之一（技术验证④）。验证开始前，规范 `database-tdengine.md` 中有几项规则缺少依据、依赖本验证的结论（这些条款现已按本 ADR 修订）：

- TD-25：没有复合主键的属性表 `prop_{pid}`，跨批次在同一 ts 只写部分列时，其他列是置 NULL 还是保留；
- TD-08：`WAL_LEVEL` 等持久化参数如何取值；
- TD-37 / TD-59：多 taosAdapter 端点的故障切换效果、用 `LAST` / `LAST_ROW` 回填最新值的可行性。

本次在 `pkg/tdx`（改动记录 0008）完成后，用它在真实的 `tdengine/tsdb:3.4.3.9` 上逐项实测。本 ADR 支持并细化 ADR-0005 的决策，并规定 ADR-0008 提交点 ③「写成功才 ack」在 TDengine 整体不可用时的执行方式（约定 11）；不取代任何 ADR。

问题：TDengine 3.4.3.9 + driver-go v3.8.2（纯 Go 的 `ws/unified` STMT2）能否满足 data-writer 的吞吐、幂等与可用性要求？各项悬而未决的语义是什么，data 服务应据此采用哪些写入与查询约定？

## 决策驱动因素

- 写入峰值 10 万行/秒（设计 §9、ADR-0005），单节点基线要有足够余量；
- 重投幂等、零丢失（ADR-0008）：任何「结果不确定」的失败都必须可以安全重试；
- schema 随物模型演进：加列不能中断写入；
- 单个 taosAdapter 或 dnode 故障不得导致写入停止（TD-37）；
- TDengine 整体不可用期间链路不阻塞，恢复后补写完整（P2 验收，ADR-0005、ADR-0008）；
- 必须 `CGO_ENABLED=0`（TD-03）；
- 结论要有实测数据支撑，可复现（`make spike-tdengine`）。

## 备选方案

本 ADR 是验证结论，针对验证中暴露出的每个问题比较了处理方式：

- 部分上报的写法：A1「只列出上报的列（按列集合分语句）」；A2「固定全列语句、缺失列绑定 NULL」；A3「写前读取旧值合并」。
- 最新值回填（TD-59）：B1「逐设备子表 `LAST(列)`」；B2「超级表 `PARTITION BY tbname` 一次查询」；B3「`LAST_ROW`」。
- 写入超时：C1「依赖驱动的 ReadTimeout」；C2「调用方为每批设置 ctx 超时，由 `pkg/tdx` 在超时时关闭连接中断请求」。
- `WAL_LEVEL`：D1「1（写 WAL 不 fsync）」；D2「2（写 WAL 并按 `WAL_FSYNC_PERIOD` 周期 fsync）」。
- TDengine 整体不可用：E1「熔断后暂停拉取，消息留在 EVENTS 缓冲」；E2「提高 `MaxDeliver`，靠 NAK 退避覆盖宕机时长」；E3「接受转入 DLQ，恢复后重放」。

## 决策结果

选择 **A1、B1、C2、D2、E1**，并确认 STMT2 + `ws/unified` 作为唯一写入方式（TD-33）。各项验证的数据与结论见下文「验证结果」，落地约定如下：

1. **写入方式**：data-writer 经 `pkg/tdx.WriteBatch` 写入，按 TD-34 攒批（每批最多 1000 行，最长等待 100ms）。单个 data-writer 实例对每个库显式配置 `write_conns_per_db` 为 8～16（`pkg/tdx` 默认值 4 面向普通服务）。吞吐余量以设计峰值 10 万行/秒为基准，按常规遥测的形态估算：每台设备平均约 0.02～0.1 行/秒，100ms 攒批窗口内每张子表通常只有 1 行；每表 1 行时单节点实测约 36～53 万行/秒（验证 1 batch=100、并发 8～16；验证 2 已存在子表约 39～43 万行/秒），约为设计峰值的 4 倍。每表 10 行时（batch=1000、并发 8）约 200 万行/秒，只代表每表多行时的上限。以上数据都在单超级表、单列集合、语句全部命中缓存的条件下测得，没有包含按（产品 × 列集合）拆批后每批变小、语句缓存淘汰后重新 prepare 的开销，由 P2 压测补测（见「确认方式」）。
2. **部分上报（验证 5 的明确结论）**：无复合主键的表，同一 ts 的后一次写入**只覆盖本次语句列出的列，未列出的列保留原值**（落盘前后一致）；**列出但绑定 NULL 的列会被覆盖为 NULL**。因此：
   - data-writer 只列出实际上报的属性列，按「列集合」分批写入（每种列集合一条缓存的 STMT2 语句），**禁止用 NULL 填充缺失属性**，也不写入设备未上报的合成值；
   - 写入列按固定顺序（字典序）列出：语句缓存以 SQL 文本为键，同一列集合只有列顺序固定才对应一条语句；
   - 语句缓存在同一个库的写会话池内跨超级表共享，键为（超级表、标签列、有序写入列），每个写会话最多缓存 `max_stmts_per_conn` 条（默认 64，LRU 淘汰）。P2 按库统计（产品 × 列集合）的总数，据此设置该值；
   - 同一批内同一设备同一 ts 的多条记录仍先合并为一行（TD-35），以减少语句种类和行数；
   - 跨批次同 ts 的部分写入可以依赖「保留其他列」的语义，无需写前读取合并。
3. **最新值回填（TD-59）**：用 `LAST(列)` 逐设备查询子表（子表名由已校验归属的 deviceId 生成，TD-42），不用 `LAST_ROW`，也不用带标签过滤的超级表分组查询。原因：开启 `CACHEMODEL` 后，同 ts 的部分写入会让 `LAST_ROW` 返回 NULL（缓存把部分写入当作整行），而带任何 WHERE 条件的超级表分组查询不走缓存（约 150～170ms / 200 设备）。设备数据库仍保持 `CACHEMODEL 'both'`。
4. **写入超时与确认期限**：调用方为每批设置 ctx 超时（默认 10s）。`pkg/tdx` 在 ctx 到期时关闭该写连接以中断请求并返回 `DEADLINE_EXCEEDED`，关闭连接并等待请求退出实测约需 2s。此类失败与 `ErrUnavailable` 一样**结果不确定（可能已生效）**，NAK 退避重试，由覆盖写保证同一消息重投幂等。`data-writer-tdengine` 的处理超时（handler ctx 的截止时间，MQ-48）与 AckWait 按下式设置：
   - 处理超时 ≥ 攒批等待（TD-34，默认 100ms）+ 2 ×（单批超时 + 关闭连接余量约 2s）+ TD-28 补 DDL 的超时。系数 2 指首次写入加上 TD-28 补 DDL 后的 1 次重试；`pkg/tdx` 内部的瞬时错误重试与语句刷新共用单批 ctx，不计入倍数；NAK 重投时 AckWait 重新计时，也不计入。
   - AckWait 按 MQ-48 取处理超时的 2 倍；硬性要求是处理超时不超过 AckWait 的 80%（`pkg/mq` 校验）。
   - 示例：单批超时 10s、DDL 超时 5s 时，处理超时取 30s，AckWait 取 60s。
5. **过旧数据与整批拒绝**：早于 KEEP 的一行会让整批被拒绝（0x060B），写入前用 `Batch.NotBefore` 过滤。NotBefore 取「当前时间 − KEEP + 1 天」，1 天的余量吸收客户端与服务端的时钟偏差（被多过滤的行在 1 天内也会过期）。被过滤的行由 `pkg/tdx` 计入 `iot_tdx_write_errors_total{kind="expired"}` 后丢弃（协议 4.6 节），不进 DLQ；需要逐条诊断时，由 data-writer 在组批时比较 ts 与 NotBefore，按 LOG-60 只在 DEBUG 级记录。TDengine 不限制未来时间（10 年后的数据照常写入），超前时间只能由 processor 修正（设计 §5.8）。服务端拒绝整批时（`WriteBatch` 返回 `ErrInvalidData`，例如主键为 NULL 等客户端校验发现不了的非法值；或返回 `ErrExpired`），不整批 NAK，也不整批转入 DLQ，而是在本次投递内按消息二分拆批重写：
   - 定位到的 `ErrInvalidData` 消息用 `mq.Permanent` 转入 DLQ，其余消息写成功后正常 ack；
   - 定位到的过期数据按本条的过旧数据规则计数后丢弃，不进 DLQ；
   - 拆分中遇到暂时性错误、ctx 超时或 `ErrSchemaMismatch` 时停止拆分，尚未写成功的消息按约定 4、6 处理；
   - 拆分约需 log2(批内消息数) 轮子写入，正常情况下每轮为毫秒级，总耗时须落在约定 4 的处理超时内。
6. **schema 演进**：加列、加宽 VARCHAR 对正在写入的调用方透明——缓存语句失效（0x061B）或执行失败时，`pkg/tdx` 丢弃该语句，下一次尝试无论取到哪个写会话都强制重新 prepare（每批最多 2 次）；用缓存语句的列元数据校验出超长值时，只在当前会话上重新 prepare 一次，按最新列宽复核（类型错误与列宽无关，不复核，语句缓存不受影响）。列、超级表或库不存在时返回 `ErrSchemaMismatch`；2 次刷新后仍报 0x061B（刷新期间反复执行 DDL）时也返回它；调用方按 TD-28 补 DDL 后重试。任何执行失败后都丢弃该语句（实测失败的语句会持续报错）。
7. **`WAL_LEVEL 2`，`WAL_FSYNC_PERIOD` 保持 TDengine 默认值 3000ms**：两种 WAL 级别的吞吐差异在噪声范围内，生产取 2。已确认（ack）数据的持久性由生产环境的 REPLICA 3 跨故障域（不同节点与机架）保证：多数副本同时掉电时，可能丢失最近一个 fsync 周期内已确认的数据；单副本环境（开发环境 REPLICA 1，TD-07）不提供掉电零丢失。P2 的 kill -9 验收只覆盖进程崩溃，不覆盖掉电。P5 在生产规格磁盘上复测，并测量 `WAL_FSYNC_PERIOD=0`（每次写入都 fsync）的吞吐代价。
8. **高可用部署**：taosAdapter 至少 2 个端点；进程崩溃时驱动在几十毫秒内切换，但「假死」（进程冻结、TCP 不断开）时依赖第 4 条的超时；taosAdapter 必须配置存活探针，把假死实例摘除并重启。三副本集群中停止一个 dnode，写入零丢失；但实测 5 次中有 2 次出现 1 批停顿到单批超时（10s）后失败、重试恢复，停顿以单批超时为上界，来源尚未确定（验证 8、负面影响）。
9. **运维约束**：社区版不支持 `COMPACT DATABASE`（0x10D），空间回收只能依赖 KEEP 过期与按档位分库，在运维文档中注明。
10. **账号与授权（补充验证，TD-52）**：社区版不支持 `GRANT`（0x100），普通账号默认拥有全部权限（含建库、删库）。writer / reader 账号分离只用于凭据隔离与审计区分；读写边界由代码路径隔离（DDL 只经 schema 管理器）与 data-api 专用 taosAdapter 的 `rejectQuerySqlRegex` 补偿。这项补偿的前提与验证要求：
    - NetworkPolicy 只允许 data-api 访问专用 taosAdapter，data-writer 与 `iotctl` Job 只访问写入用的 taosAdapter（TD-54）；专用实例同样按 TD-37 部署多个端点；
    - P2 验证覆盖专用实例上的 SQL 查询接口，以及 STMT / STMT2、schemaless 等写入接口，确认 DDL、INSERT、DROP 都被拒绝，并确认 NetworkPolicy 拦截 data-api 对写入用实例的访问；这两项验证通过前 data-api 不上线；
    - 验证不通过时按 TD-55 处理：记录残余风险，或评估企业版并写 ADR。
11. **TDengine 整体不可用（ADR-0008 提交点 ③ 的执行方式）**：`data-writer-tdengine` 在连续出现 `ErrUnavailable` 或单批超时后熔断，暂停拉取；已拉取但未写成功的消息按约定 4 NAK 退回。熔断期间由健康探测确认 TDengine 恢复后再恢复拉取，`pkg/tdx` 写池在恢复后重新拨号。暂停期间消息留在 EVENTS（Interest 保留）中缓冲，不消耗投递次数；`MaxDeliver`（MQ-50）只用于隔离毒消息。这样整体不可用期间既不 ack、也不转入 DLQ，恢复后自动补写。熔断阈值、探测方式与间隔、暂停拉取的实现位置由 P2 data 设计确定。EVENTS 的缓冲有容量上限（P1 基线每分区 MaxBytes 512 MiB，见 [JetStream 容量设计](../design/jetstream.md)），写满后拒绝新的设备事件，背压会传到 processor 和设备侧。EVENTS 同时有 MaxAge 24 小时（MQ-06），超过 MaxAge 的未消费消息由流删除、不进 DLQ，也不产生背压；这些消息此前已向上游确认，删除后无法补写。因此可容忍的宕机时长取「MaxBytes ÷ 峰值入流速率」与 24 小时中的较小者，超过时需在 MaxAge 到期前人工介入。P2 data 设计按目标峰值速率算出可容忍的宕机时长与对应的 MaxBytes，并设置积压水位告警（MQ-10 的有效缓冲时长与 `data-writer-tdengine` 的消费积压），具体数值写入 data 设计与 TD-36。

```mermaid
sequenceDiagram
  participant W as data-writer
  participant X as pkg/tdx
  participant A as taosAdapter（多端点）
  participant T as taosd
  W->>X: WriteBatch(ctx 10s, 只含上报列, NotBefore=KEEP 下限 + 1 天)
  X->>X: 过滤过期行、按列元数据转换类型、非法行单独返回
  X->>A: STMT2 bind + exec（缓存语句）
  A->>T: 写入（USING … TAGS 自动建子表）
  alt 成功
    T-->>X: affected rows
    X-->>W: WriteResult → ack
  else 0x061B 或列元数据过期
    X->>A: 丢弃语句，重新 prepare 后重试
  else 列、超级表或库不存在（ErrSchemaMismatch）
    X-->>W: 错误 → 补 DDL 后重试一次（TD-28）
  else 服务端整批拒绝（ErrInvalidData / ErrExpired）
    X-->>W: 错误 → 按消息二分拆批重写，非法消息转入 DLQ，过期数据计数丢弃
  else 连接中断或 ctx 超时（结果不确定）
    X-->>W: ErrUnavailable / DEADLINE_EXCEEDED → NAK 退避，覆盖写幂等
  end
```

约定 11 的写入消费者状态：

```mermaid
stateDiagram-v2
  state "拉取并写入" as Running
  state "熔断：暂停拉取" as Paused
  state "健康探测" as Probing
  [*] --> Running
  Running --> Paused: 连续 ErrUnavailable 或单批超时
  Paused --> Probing: 探测间隔到期
  Probing --> Paused: 探测失败
  Probing --> Running: 探测成功，写池重新拨号
```

### 验证环境

| 项目 | 内容 |
|---|---|
| 主机 | AMD Ryzen 7 9800X3D（16 线程）、31GB 内存、WSL2（内核 6.18）、Docker 29.8 |
| TDengine | `tdengine/tsdb:3.4.3.9`（`3.4.3.9.community`），testcontainers 随机端口、独立网络；关闭 taosKeeper / explorer / taosX |
| 驱动 | driver-go v3.8.2（`ws/unified` STMT2 写入、`taosWS` 查询），gorilla/websocket v1.5.3，Go 1.27.3，`CGO_ENABLED=0` |
| 代码 | `test/spike/tdengine`（build tag `spike`），`make spike-tdengine`（含三节点集群，约 6 分钟） |
| 说明 | 客户端与服务端在同一主机，网络往返约 2ms；主机同时运行其他任务的容器（含另一个 TDengine），吞吐数字有噪声，用于数量级判断与相对比较 |

```mermaid
flowchart LR
  subgraph net["testcontainers 独立网络"]
    TD1["td1<br/>taosd + taosAdapter"]
    AD2["adapter2<br/>仅 taosAdapter"]
    AD3["adapter3<br/>仅 taosAdapter"]
    AD2 -->|"firstEp td1:6030"| TD1
    AD3 -->|"firstEp td1:6030"| TD1
  end
  subgraph cl["三节点集群（验证 8）"]
    A["tda"] --- B["tdb"] --- C["tdc"]
  end
  S["spike 测试<br/>pkg/tdx 客户端"] -->|"随机宿主端口"| TD1
  S --> AD2
  S --> AD3
  S --> B
  S --> C
  S --> A
```

### 验证结果

2026-11-08 共完整运行 `make spike-tdengine` 7 次（第 3 次起全部通过）。以下表格数据取自第 5 次完整运行；补充验证（账号权限）与验证 8 三节点集群的第 4 次结果取自第 6 次运行；括号中为其他运行的数值或范围，用于说明波动。前 6 次运行的原始输出是临时文件，按仓库约定（AGENTS.md §2.5）用后即删，未入库；第 7 次是修复审查问题（写入重试与语句刷新逻辑）后的复核运行，其 `RESULT` 输出全文见[第 7 次复核运行的 RESULT 输出](#第-7-次复核运行的-result-输出)，可与正文表格对照。

**验证 1：STMT2 吞吐**（超级表 10 个属性列 + 3 个标签，2000 个子表；每批覆盖 100 张子表，每表 batch/100 行）

| 每批行数 \ 并发 | 1 | 4 | 8 | 16 |
|---|---|---|---|---|
| 100 | 2.9 万（p99 43ms） | 21 万 | 36 万 | 53 万 |
| 500 | 26 万 | 85 万 | 128 万 | 170 万 |
| 1000 | 40 万 | 137 万 | 207 万（p50 3.4ms / p99 6.3ms） | 250 万 |
| 5000 | 94 万 | 63 万（p99 106ms，波动） | 221 万 | 366 万（p99 21ms） |

单位：行/秒。写入行数与 `COUNT(*)` 完全一致。`WAL_LEVEL` 对比（batch=1000、并发 8、交替 3 轮，各 50 万行）：WAL 1 为 133 / 226 / 218 万行/秒，WAL 2 为 137 / 225 / 219 万行/秒，差异在噪声内（首轮两者都受新库冷启动影响）。

结论：影响最大的是「每张子表每批的行数」与并发，batch 1000～5000、并发 8～16 时最好。常规遥测下每批每张子表通常只有 1 行，对应 batch=100 一行的数据（约 36～53 万行/秒），约为设计峰值（10 万行/秒）的 4 倍（约定 1）。

**验证 2：自动建子表**：10 000 张新子表，每批 1000 张、每表 1 行、5 个并发：首次写入（全部触发建表）约 8 700 行/秒（即约 8 700 张表/秒，单批 p99 约 750ms）；同样的子表再写一轮约 43 万行/秒（p99 12ms）。`ins_tables` 计数为 10 000，抽样标签正确。对已存在的子表传入不同标签：写入成功，标签保持原值（标签只在建表时生效，与 TD-22「标签不可变」一致）。

结论：自动建表可用但比普通写入慢约 50 倍，百万设备首次上线约需 2 分钟建表，期间单批耗时可达秒级——data-writer 的单批超时与 AckWait 要覆盖这一情况；P5 压测中再评估是否需要预热。

**验证 3：负载下 ADD COLUMN**：8 个写协程持续写入（每批 500 行），期间执行 5 次 `ADD COLUMN` 和 1 次 VARCHAR 加宽：

| 指标 | 结果 |
|---|---|
| 写入批次 / 返回给调用方的错误 | 12 583 / 0（前两次运行 10 093 / 0、12 092 / 0） |
| DDL 耗时 | p50 16ms，最大 25ms（最大 127ms） |
| 写入 p99：DDL 前 / 期间 / 之后 | 13.9ms / 10.9ms / 24.8ms；期间最大 16ms（最大 124ms） |

直接使用驱动观察：缓存语句在加列后执行返回 `0x61B Table schema is old`；加宽 VARCHAR 后，旧语句按旧长度校验，较长的值返回 `0x2653 Value too long`，且**此后同一语句的所有执行都持续返回 0x2653**（即使值很短）。`pkg/tdx` 对此的处理是：任何执行失败都丢弃语句，下一次尝试强制重新 prepare；缓存语句校验出超长值时在当前会话上重新 prepare 一次复核（见约定 6）。

结论：加列不影响在途写入；写入新列需要等 DDL 完成（之前返回 `ErrSchemaMismatch`，0x2602）。

**验证 4：复合主键 `(ts, mid)`**：同一 ts、不同 mid 的行共存；同一批内 `(ts, mid)` 重复时后者生效；重投（相同主键）覆盖写入；非主键列绑定 NULL 会覆盖为 NULL；主键列为 NULL 时整批被拒绝（`0x267B`，映射为 `ErrInvalidData`）。符合 TD-24、TD-25 的预期。

**验证 5：无复合主键表在同一 ts 只写部分列（明确结论）**：

| 步骤（同一 ts） | 存储的行（c_a, c_b, c_s） | `LAST_ROW`：CACHEMODEL both | `LAST_ROW`：none |
|---|---|---|---|
| 写 (1, 2, x) | 1, 2, x | — | — |
| 只写 c_b=20 | **1, 20, x（保留）** | NULL, 20, NULL（与存储不一致） | 1, 20, x |
| `FLUSH DATABASE` 后只写 c_s=y | **1, 20, y（保留）** | NULL, NULL, y（与存储不一致） | 1, 20, y |
| 写 (NULL, 30, NULL)（绑定 NULL） | **NULL, 30, NULL（覆盖）** | NULL, 30, NULL | NULL, 30, NULL |

同时，绑定 NULL 覆盖后，`LAST(列)` 在 both 下返回覆盖前的旧值（1, 30, y），none 下返回 NULL, 30, NULL。

结论：**只列出部分列时，未列出的列保留原值；显式绑定 NULL 的列被置 NULL。** data-writer 采用 A1（只写上报的列、不绑定 NULL），此时存储与 `LAST(列)` 一致；`LAST_ROW` 在缓存开启时与存储不一致，不用于回填。

**验证 6：CACHEMODEL 下 LAST 查询延迟**（4 个库分别为 none / last_row / last_value / both；200 设备 × 2 万行，1 分钟间隔约 14 天，`DURATION 1d`，写完后 `FLUSH`；`c_label` 只在每设备最早 100 行有值，模拟稀疏列；每项 200 次（全设备查询 20 次）取 p50）：

| 查询 | none | last_row | last_value | both |
|---|---|---|---|---|
| 单设备 `LAST_ROW` | 2.4ms | 2.5ms | 2.6ms | 2.3ms |
| 单设备 `LAST`（稠密列） | 2.5ms | 2.5ms | 2.3ms | 2.3ms |
| 单设备 `LAST`（稀疏列） | 3.2ms | 3.4ms | 2.3ms | 2.3ms |
| 单设备 `LAST`，带 tenant_id 与时间范围 | 3.6ms | 3.6ms | 3.6ms | 3.4ms |
| 超级表 `LAST_ROW` + `PARTITION BY tbname`（无 WHERE） | 9.8ms | 4.2ms | 12.0ms | 4.0ms |
| 超级表稀疏列 `LAST` + `PARTITION BY tbname`（无 WHERE） | 62ms | 60ms | 4.4ms | 5.0ms |
| 超级表分组查询，带 tenant_id / tbname IN / device_id IN / 时间范围任一条件 | 163～169ms | 152～167ms | 166～180ms | 117～158ms |

结论：单设备查询都接近网络往返下限，缓存只在稀疏列上有可见收益；超级表分组查询只要带 WHERE 条件就不走缓存。最新值回填采用 B1：逐设备 `LAST(列)`（data-api 的查询构造器强制 tenant_id 与时间范围，实测只多约 1ms），并发执行；`CACHEMODEL 'both'` 保留（稀疏列与无条件的全表最新值受益；其内存代价体现在 `CACHESIZE` 上，按 TD-08 在上线前估算，P5 压测校准）。

**验证 7：KEEP**（`KEEP 3d DURATION 1d`）：早于 KEEP 的数据返回 `0x60B Timestamp data out of range`（映射为 `ErrExpired`）；KEEP 内的数据正常写入；**一批中只要混入一行过期数据，整批被拒绝**；使用 `Batch.NotBefore` 后过期行被跳过（expired=1、written=1）；10 年后的时间戳被接受；`KEEP < 3 × DURATION` 建库被拒（`0x2619`）；`COMPACT DATABASE` 在社区版被拒（`0x10D`）。

**补充验证：账号权限（TD-52）**：`GRANT READ ON db.* TO user` 返回 `0x100 GRANT statement is only supported in TDengine Enterprise edition`；以 `CREATE USER … SYSINFO 0` 创建的普通账号可以建超级表、加列、写入、读取、删表、建库、删库。数据取自第 6 次完整运行中的 `Test7bPrivileges`。

**验证 8：多端点故障切换**

| 场景 | 结果 |
|---|---|
| 首次连接，第一个端点不可达 | 自动连接下一个端点，Open 耗时 4～11ms |
| 运行中 taosAdapter 进程停止（`docker stop`，连接被关闭） | 写入错误 0；单批最大耗时 29ms（17～42ms）；查询错误 0；成功写入的行全部可查、无多余行 |
| 运行中 taosAdapter 假死（`docker pause`，ReadTimeout=5s，写入无 ctx 超时） | 1 批写入阻塞 40.4s 后失败（`stmt message timeout`），**该批实际已生效**（库中多出 100 行，重试覆盖后一致）；查询阻塞约 50s 后切换（taosWS 的握手超时为驱动默认 45s，无法配置） |
| 同上，每批 ctx 超时 8s | 2 批在约 10s 时以 `DEADLINE_EXCEEDED` 失败（池中两个会话各一次），之后切换到另一个端点，无丢失 |
| 三节点集群（3 dnode、3 mnode、REPLICA 3），停止客户端所连节点（taosd + taosAdapter） | 共 5 次运行（含第 7 次复核运行）：未设 ctx 超时的 2 次写入错误 0、单批最大 170ms / 75ms；每批 ctx 超时 10s 的 3 次中，2 次各有 1 批等到超时（10.0s）失败、重试后恢复，第 7 次复核运行写入错误 0、单批最大 296.8ms（见 RESULT `[8-cluster]`）；查询错误均为 0；数据均无丢失 |

结论：端点崩溃与 dnode 下线均可自动恢复且零丢失；假死是主要风险，按约定 4、8 处理。dnode 下线时个别批次可能一直等待到单批超时（实测 5 次中 2 次出现，各 1 批；设置每批 ctx 超时 10s 的 3 次中 2 次出现、第 7 次复核运行没有出现，未设超时的 2 次没有出现），单批超时（10s）为这类停顿提供了上界，重试后即恢复。该场景同时停止了 taosd 与它的 taosAdapter，而生产中 taosAdapter 独立部署；停顿来源（vgroup 重新选主、端点切换或超时处理路径）尚未确定，P5 混沌测试单独停止 dnode、保持 taosAdapter 运行来定位。全部端点同时不可用一段时间后再恢复的场景不在本次验证范围内，由 P2 验证（见「确认方式」）。

### 第 7 次复核运行的 RESULT 输出

2026-11-08 修复审查问题后执行 `make spike-tdengine`（`IOT_SPIKE_CLUSTER=1`），10 个验证全部通过，总耗时约 357s。与正文表格对照：结论均不变；验证 3 写入 14 158 批、错误 0；验证 8 假死场景（写入无 ctx 超时）中失败的那一批本次**未生效**（`rows_in_db` 等于 `rows_ok`），而正文所引运行中该批已生效，说明此类失败的结果确实不确定，两种情况都会出现（约定 4）。

```text
RESULT [1-throughput] batch=100 conc=1 rows=50000 rows/s=31245 p50=1.7ms p99=41.6ms
RESULT [1-throughput] batch=100 conc=4 rows=200000 rows/s=200476 p50=1.9ms p99=3.3ms
RESULT [1-throughput] batch=100 conc=8 rows=200000 rows/s=371035 p50=2.0ms p99=3.7ms
RESULT [1-throughput] batch=100 conc=16 rows=200000 rows/s=441355 p50=3.0ms p99=10.6ms
RESULT [1-throughput] batch=500 conc=1 rows=200000 rows/s=267634 p50=1.8ms p99=2.2ms
RESULT [1-throughput] batch=500 conc=4 rows=200000 rows/s=900840 p50=2.1ms p99=3.1ms
RESULT [1-throughput] batch=500 conc=8 rows=200000 rows/s=1399628 p50=2.6ms p99=4.7ms
RESULT [1-throughput] batch=500 conc=16 rows=200000 rows/s=1984815 p50=3.7ms p99=6.6ms
RESULT [1-throughput] batch=1000 conc=1 rows=200000 rows/s=446438 p50=2.1ms p99=2.8ms
RESULT [1-throughput] batch=1000 conc=4 rows=200000 rows/s=1474089 p50=2.4ms p99=4.3ms
RESULT [1-throughput] batch=1000 conc=8 rows=200000 rows/s=2203809 p50=3.1ms p99=6.3ms
RESULT [1-throughput] batch=1000 conc=16 rows=200000 rows/s=2717614 p50=4.7ms p99=10.2ms
RESULT [1-throughput] batch=5000 conc=1 rows=200000 rows/s=997995 p50=4.6ms p99=5.6ms
RESULT [1-throughput] batch=5000 conc=4 rows=200000 rows/s=329299 p50=7.6ms p99=270.5ms
RESULT [1-throughput] batch=5000 conc=8 rows=200000 rows/s=3461598 p50=8.1ms p99=21.2ms
RESULT [1-throughput] batch=5000 conc=16 rows=200000 rows/s=4088759 p50=14.7ms p99=22.7ms
RESULT [1-wal] round=1 wal_level=1 batch=1000 conc=8 rows=500000 rows/s=1402802 p50=3.5ms p99=53.4ms
RESULT [1-wal] round=1 wal_level=2 batch=1000 conc=8 rows=500000 rows/s=1463365 p50=3.4ms p99=46.1ms
RESULT [1-wal] round=2 wal_level=1 batch=1000 conc=8 rows=500000 rows/s=2250001 p50=3.1ms p99=5.4ms
RESULT [1-wal] round=2 wal_level=2 batch=1000 conc=8 rows=500000 rows/s=2244038 p50=3.2ms p99=5.2ms
RESULT [1-wal] round=3 wal_level=1 batch=1000 conc=8 rows=500000 rows/s=2278411 p50=3.1ms p99=5.6ms
RESULT [1-wal] round=3 wal_level=2 batch=1000 conc=8 rows=500000 rows/s=2123481 p50=3.3ms p99=7.7ms
RESULT [2-autocreate] tables=10000 create_rows/s=8611 existing_rows/s=385909 create_p99=744.1ms existing_p99=13.8ms tag_change_on_existing=ignored
RESULT [3-addcolumn] batches=14158 errors=0 ddl=6 ddl_p50=14.2ms ddl_max=24.4ms write_p99_before=6.6ms write_p99_during=11.0ms write_max_during=76.4ms write_p99_after=19.5ms
RESULT [3-raw-stmt] after_add_column="[0x61b] Table schema is old" after_modify_wider_value="[0x2653] Value too long for column/tag" next_exec_same_stmt="[0x2653] Value too long for column/tag"
RESULT [4-composite-key] same_ts_diff_mid=coexist rows=2 dup_in_batch=last_wins redelivery=overwrite bound_null_non_key=overwritten_null null_key=rejected(0x267B,TDENGINE_INVALID_DATA)
RESULT [5-partial-columns] cachemodel=both subset_write=1,20,x subset_last_row=NULL,20,NULL after_flush=1,20,y after_flush_last_row=NULL,NULL,y bound_null=NULL,30,NULL bound_null_last_row=NULL,30,NULL bound_null_last=1,30,y new_ts_subset_last_row=NULL,40,NULL new_ts_subset_last=1,40,y
RESULT [5-partial-columns] cachemodel=none subset_write=1,20,x subset_last_row=1,20,x after_flush=1,20,y after_flush_last_row=1,20,y bound_null=NULL,30,NULL bound_null_last_row=NULL,30,NULL bound_null_last=NULL,30,NULL new_ts_subset_last_row=NULL,40,NULL new_ts_subset_last=NULL,40,NULL
RESULT [6-last-latency] cachemodel=none query=device_last_row p50=2.4ms p99=3.9ms
RESULT [6-last-latency] cachemodel=none query=device_last_dense p50=2.4ms p99=2.6ms
RESULT [6-last-latency] cachemodel=none query=device_last_sparse p50=3.1ms p99=3.3ms
RESULT [6-last-latency] cachemodel=none query=device_last_sparse_with_range p50=3.2ms p99=3.4ms
RESULT [6-last-latency] cachemodel=none query=device_last_tenant_range p50=3.4ms p99=3.7ms
RESULT [6-last-latency] cachemodel=none query=all_last_row p50=10.2ms p99=10.7ms
RESULT [6-last-latency] cachemodel=none query=all_last_row_tenant p50=162.7ms p99=173.0ms
RESULT [6-last-latency] cachemodel=none query=all_last_sparse p50=116.6ms p99=153.7ms
RESULT [6-last-latency] cachemodel=none query=all_last_row_tbname_in p50=188.7ms p99=212.3ms
RESULT [6-last-latency] cachemodel=none query=all_last_row_device_in p50=165.1ms p99=167.5ms
RESULT [6-last-latency] cachemodel=none query=all_last_tenant_with_range p50=164.2ms p99=180.5ms
RESULT [6-last-latency] cachemodel=last_row query=device_last_row p50=2.3ms p99=2.7ms
RESULT [6-last-latency] cachemodel=last_row query=device_last_dense p50=2.5ms p99=2.8ms
RESULT [6-last-latency] cachemodel=last_row query=device_last_sparse p50=3.2ms p99=4.8ms
RESULT [6-last-latency] cachemodel=last_row query=device_last_sparse_with_range p50=3.3ms p99=4.7ms
RESULT [6-last-latency] cachemodel=last_row query=device_last_tenant_range p50=3.5ms p99=3.8ms
RESULT [6-last-latency] cachemodel=last_row query=all_last_row p50=4.2ms p99=4.5ms
RESULT [6-last-latency] cachemodel=last_row query=all_last_row_tenant p50=164.8ms p99=165.6ms
RESULT [6-last-latency] cachemodel=last_row query=all_last_sparse p50=57.1ms p99=62.4ms
RESULT [6-last-latency] cachemodel=last_row query=all_last_row_tbname_in p50=150.2ms p99=215.6ms
RESULT [6-last-latency] cachemodel=last_row query=all_last_row_device_in p50=113.7ms p99=156.6ms
RESULT [6-last-latency] cachemodel=last_row query=all_last_tenant_with_range p50=134.0ms p99=164.2ms
RESULT [6-last-latency] cachemodel=last_value query=device_last_row p50=1.9ms p99=11.5ms
RESULT [6-last-latency] cachemodel=last_value query=device_last_dense p50=1.5ms p99=6.5ms
RESULT [6-last-latency] cachemodel=last_value query=device_last_sparse p50=1.7ms p99=5.6ms
RESULT [6-last-latency] cachemodel=last_value query=device_last_sparse_with_range p50=3.0ms p99=8.8ms
RESULT [6-last-latency] cachemodel=last_value query=device_last_tenant_range p50=3.5ms p99=9.8ms
RESULT [6-last-latency] cachemodel=last_value query=all_last_row p50=17.1ms p99=20.5ms
RESULT [6-last-latency] cachemodel=last_value query=all_last_row_tenant p50=134.3ms p99=171.2ms
RESULT [6-last-latency] cachemodel=last_value query=all_last_sparse p50=3.4ms p99=12.0ms
RESULT [6-last-latency] cachemodel=last_value query=all_last_row_tbname_in p50=132.3ms p99=157.8ms
RESULT [6-last-latency] cachemodel=last_value query=all_last_row_device_in p50=136.8ms p99=153.3ms
RESULT [6-last-latency] cachemodel=last_value query=all_last_tenant_with_range p50=141.7ms p99=154.2ms
RESULT [6-last-latency] cachemodel=both query=device_last_row p50=1.8ms p99=6.4ms
RESULT [6-last-latency] cachemodel=both query=device_last_dense p50=1.8ms p99=6.6ms
RESULT [6-last-latency] cachemodel=both query=device_last_sparse p50=2.0ms p99=11.2ms
RESULT [6-last-latency] cachemodel=both query=device_last_sparse_with_range p50=3.2ms p99=8.2ms
RESULT [6-last-latency] cachemodel=both query=device_last_tenant_range p50=3.6ms p99=12.4ms
RESULT [6-last-latency] cachemodel=both query=all_last_row p50=3.2ms p99=6.9ms
RESULT [6-last-latency] cachemodel=both query=all_last_row_tenant p50=121.5ms p99=133.0ms
RESULT [6-last-latency] cachemodel=both query=all_last_sparse p50=3.8ms p99=4.6ms
RESULT [6-last-latency] cachemodel=both query=all_last_row_tbname_in p50=134.2ms p99=210.6ms
RESULT [6-last-latency] cachemodel=both query=all_last_row_device_in p50=147.5ms p99=155.7ms
RESULT [6-last-latency] cachemodel=both query=all_last_tenant_with_range p50=166.5ms p99=182.6ms
RESULT [7-keep] keep<3*duration=rejected(0x2619) older_than_keep=rejected(0x60B,TDENGINE_DATA_EXPIRED) within_keep=ok mixed_batch=whole_batch_rejected notbefore_filter=expired:1,written:1 future_10y_accepted=true compact=0x10D([0x10d] Operation not supported in community edition: COMPACT DATABASE)
RESULT [7b-privileges] grant=denied(0x100); plain_user(SYSINFO 0): create_stable=allowed add_column=allowed write=allowed read=allowed drop_table=allowed create_database=allowed drop_database=allowed
RESULT [8-failover] scenario=initial_connect first_endpoint=unreachable open=3.8ms
RESULT [8-failover] scenario=adapter_stop conns_via_adapter2_before=3 rows_ok=788800 rows_in_db=788800 write_errors=0 write_max_latency=13.7ms queries=182 query_errors=0
RESULT [8-failover] scenario=adapter_hang(pause) read_timeout=5s write_ctx_timeout=0s conns_via_adapter3_before=6 rows_ok=187400 rows_in_db=187400 write_errors=1 write_max_latency=40359.9ms queries=58 query_errors=0
RESULT [8-failover] scenario=adapter_hang(pause) read_timeout=5s write_ctx_timeout=8s conns_via_adapter3_before=8 rows_ok=208700 rows_in_db=208700 write_errors=2 write_max_latency=10002.2ms queries=58 query_errors=0
RESULT [8-cluster] dnodes=3 mnodes=3 replica=3 fault=stop_dnode_with_its_adapter conns_via_node_before=3 rows_ok=1350400 rows_in_db=1350400 write_errors=0 write_max_latency=296.8ms queries=413 query_errors=0
```

### 影响

**正面**

- 按每表 1 行的常规遥测形态，单节点吞吐约为设计峰值的 4 倍，每表多行时更高；data-writer 可以用较少的实例承担峰值。
- 部分上报不需要「先读后写」，跨批次同 ts 写入也安全；加列对写入透明。
- 端点故障切换与三副本在开源版上实测可用，零丢失。
- TDengine 整体不可用时消息留在 EVENTS 中，不进 DLQ，恢复后自动补写；Valkey 最新值、规则评估等其他 EVENTS 消费者不受影响（ADR-0008）。

**负面**

- 列集合不同的数据要分语句写入，语句种类随上报组合增多。语句缓存在同一个库内跨产品共享、每个写会话有上限（约定 2），缓存不足时每次写入多一次 prepare 往返；这部分开销以及按列集合拆批后每批变小的影响尚未实测（约定 1）。
- 社区版没有库级授权，账号分离不能阻止 data-api 执行 DDL 或写入。补偿措施依赖 NetworkPolicy 与专用 taosAdapter 的配置，P2 验证通过前 data-api 不上线（约定 10）。
- 回填最新值需要逐设备查询，大面积回填（如 Valkey 整体丢失）要限并发、分批进行，耗时与设备数线性相关。
- 假死场景下单批最长阻塞到 ctx 超时，期间对应会话不可用；需依赖 taosAdapter 存活探针尽快摘除。查询路径在假死时约 50s 后才切换（taosWS 的握手超时不可配置），本次没有验证 ctx 到期能否中断查询；P2 data-api 设计规定查询超时，并实测 `QueryContext` 在 ctx 到期时的行为，回填任务据此限制并发。
- 三节点集群停止客户端所连节点（taosd 与 taosAdapter 同时停止）时，共 5 次运行（含第 7 次复核运行）中有 2 次出现 1 批停顿到单批超时（10s）后失败、重试恢复。设置每批 ctx 超时 10s 的 3 次中，2 次出现停顿，第 7 次没有停顿（单批最大 296.8ms）；未设超时的 2 次单批最大耗时为 170ms 和 75ms。停顿来源尚未确定，可能是 vgroup 重新选主、端点切换或超时处理路径。ADR-0005 与总体设计 §11 的「三副本应无感」口径不变，这项混沌验收目前尚未确认达成。P5 混沌测试加入「单独停止 dnode、taosAdapter 保持运行」的场景来定位来源；有结论后由所有者决定是修复停顿，还是另写 ADR 细化验收口径。
- 写入失败存在「结果不确定」的情况，所有写入路径都必须幂等。覆盖写只保证同一消息重投幂等：同一设备同一 ts 的不同消息按写入先后覆盖同名列，结果不确定的消息重试时可能覆盖较晚写入的消息；以哪条消息为准由 P2 data 与 processor 设计确定。
- 已确认数据的掉电持久性依赖三副本：多数副本同时掉电时，可能丢失最近一个 fsync 周期（3000ms）内已确认的数据；单副本环境不提供掉电零丢失（约定 7）。
- TDengine 整体不可用时，可容忍的时长取「EVENTS 的 MaxBytes ÷ 峰值入流速率」与 MaxAge 24 小时中的较小者：容量写满后背压传到 processor 和设备侧；超过 MaxAge 的未消费消息由流删除、不进 DLQ，无法补写。需要按峰值速率规划 MaxBytes、监控积压，并在 MaxAge 到期前人工介入（约定 11）。熔断与健康探测也增加了 data-writer 的实现复杂度。

### 确认方式

- `make spike-tdengine` 可复现全部数据；TDengine 或驱动升级时（TD-05）重跑，出现行为差异时写新 ADR。
- `pkg/tdx` 集成测试（`go test -tags integration ./tdx/...`）固化验证 2～5、7 的语义：自动建子表、加列与加宽后继续写入、`(ts, mid)` 覆盖、部分列保留与 NULL 覆盖、KEEP 过滤、查询三要素。
- P2 的 data-writer 评审检查：只写上报列且列顺序固定、不绑定 NULL、每批 ctx 超时、NotBefore 含 1 天余量、处理超时与 AckWait 按约定 4 设置、整批拒绝按消息拆分（约定 5）、整体不可用时熔断并暂停拉取（约定 11）。
- P2 的 1 万 msg/s 压测使用多产品、多列集合的混合上报，记录每批行数与每表行数的分布、语句缓存命中率与 prepare 次数（P2 在 `pkg/tdx` 补充后两项指标并登记到 TD-62）。
- P2 的 TDengine 整体宕机验证：停止全部 taosAdapter 端点，时长超过 `MaxDeliver` 按退避所能覆盖的时长后再恢复；核对写池能重新拨号、`COUNT(*)` 与发送量一致、DLQ 为空，并确认积压回放不会因 AckWait 或单批超时再把消息推进 DLQ。
- P2 验证 data-api 专用 taosAdapter 的拒绝规则与 NetworkPolicy 的访问限制（约定 10），通过前 data-api 不上线。
- P5 在生产规格磁盘上复测 WAL 级别，并测量 `WAL_FSYNC_PERIOD=0` 的吞吐代价（约定 7）；混沌测试单独停止 dnode、保持 taosAdapter 运行，定位单批停顿的来源（约定 8）。

### 复审条件

- TDengine 升级到新的补丁或次版本，或 driver-go 升级；
- 生产规格磁盘与网络下的压测（P5）与本机数据差异显著；
- P2 混合负载压测中，每表 1 行的吞吐或语句缓存淘汰带来的开销与本 ADR 的数据差异显著；
- P5 混沌测试查明 dnode 下线时单批停顿的来源；
- TDengine 修复 `LAST_ROW` 缓存在部分列写入下的不一致，或提供可配置的握手超时。

## 各方案优缺点

### A1 只列出上报的列（选中）

- 优点：语义由验证 5 确认，跨批次安全；不需要读；行更小。
- 缺点：语句种类随列集合增多，语句缓存按库共享且有上限（约定 2）。

### A2 固定全列语句、缺失列绑定 NULL

- 优点：每个超级表只有一条语句。
- 缺点：同 ts 的后续部分上报会把其他列覆盖为 NULL，造成数据丢失（验证 5），否决。

### A3 写前读取旧值合并

- 优点：可以用固定全列语句。
- 缺点：每批多一次查询，吞吐与延迟都受影响，且有并发竞态；A1 已能保证正确性，否决。

### B1 逐设备子表 `LAST(列)`（选中）

- 优点：2～4ms/设备，与存储一致（不绑定 NULL 时）。
- 缺点：大批量回填要并发、分批。

### B2 超级表 `PARTITION BY tbname`

- 优点：一次查询多个设备。
- 缺点：只要带 tenant_id 等任何条件就不走缓存（约 150ms / 200 设备），而 TD-40 要求必带 tenant_id；否决。

### B3 `LAST_ROW`

- 优点：语义直观。
- 缺点：缓存开启时与同 ts 部分写入不一致（验证 5），否决。

### C1 只依赖驱动 ReadTimeout

- 优点：无额外代码。
- 缺点：实测假死时单批阻塞约 40s，ReadTimeout=5s 不能约束，否决。

### C2 每批 ctx 超时 + 关闭连接中断（选中）

- 优点：阻塞时间有上界（实测约「超时 + 2s」）。
- 缺点：中断后结果不确定，依赖幂等重试（已满足）。

### D1 `WAL_LEVEL 1`

- 优点：理论上写放大更小。
- 缺点：实测吞吐与 2 无显著差异，却放弃了周期 fsync 的持久性保证；否决。

### D2 `WAL_LEVEL 2`（选中）

- 优点：WAL 按周期 fsync（默认 3000ms），配合三副本保证已确认数据的持久性；吞吐代价在本机不可见。
- 缺点：多数副本同时掉电时可能丢失最近一个 fsync 周期内的数据；需要在生产磁盘上复测（P5）。

### E1 熔断后暂停拉取（选中）

- 优点：宕机期间不消耗投递次数，也没有重投流量；消息留在 EVENTS 中，恢复后自动补写；`MaxDeliver` 保持只隔离毒消息。
- 缺点：需要实现熔断与健康探测；可容忍的宕机时长受 EVENTS 容量与 MaxAge（24 小时）限制，需要规划容量并监控积压。

### E2 提高 `MaxDeliver`

- 优点：实现简单，已有先例（`device-status` 为容忍 PG 不可用取 20）。
- 缺点：宕机期间按入流速率反复投递和 NAK，产生大量重投流量；覆盖时长仍有上限，超过后照样进入 DLQ；否决。

### E3 接受转入 DLQ，恢复后重放

- 优点：不需要额外机制。
- 缺点：依赖人工或额外的自动重放，不满足 P2「恢复后补写完整」的要求；否决。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §5.5、§5.8、§9、§10、§11；[JetStream 容量设计](../design/jetstream.md)；[设备协议](../protocol/device-protocol-v1.md) 4.6 节
- 规范：[TDengine 规范](../standards/database-tdengine.md) TD-05、TD-07、TD-08、TD-25、TD-28、TD-33～TD-37、TD-40、TD-42、TD-52、TD-54、TD-55、TD-59、TD-62；[NATS 消息规范](../standards/messaging-nats.md) MQ-10、MQ-48～MQ-50；[日志规范](../standards/logging.md) LOG-60；[测试规范](../standards/testing.md) TEST-29、TEST-45、TEST-47
- 相关 ADR：[ADR-0001 记录架构决策（MADR）](0001-record-architecture-decisions.md) 第 7 条、[ADR-0005 TDengine 作为时序存储](0005-tdengine-time-series-storage.md)、[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)
- 改动记录：[0008 TDengine 访问库 pkg/tdx 与 STMT2 技术验证④](../0008-pkg-tdx-and-stmt2-verification.md)、[0099 P2 前置 ADR 评审与接受](../0099-p2-adr-acceptance.md)
- 代码：`pkg/tdx`、`test/spike/tdengine`
