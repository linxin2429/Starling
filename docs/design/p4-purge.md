# P4 数据清理与租户注销设计

| 项目 | 内容 |
|---|---|
| 范围 | 新增共享库 `pkg/purge`。编排服务 `device`、`product`、`iam`，参与服务 `data`、`command`、`alarm`、`rule`、`pki`、`ota`、`notify`、`scheduler`。`processor` 增加一项核对，`pkg/oss`、`pkg/tdx` 增加按前缀与按标签删除 |
| 负责人 / 评审人 | 平台组 / 架构组 |
| 状态与日期 | 基础设计已确定，实施阶段 P4。零删除回执和写入排空见 [ADR-0069](../adr/0069-purge-completion-evidence.md)，2027-01-01 接受 |
| 代码基线 | `main` 的 `62fcc7b9`。批次 1 交付见[PG4-01](../0278-p4-purge-contracts.md)、[PG4-06](../0284-p4-purge-object-storage.md)，服务实现与部署见后续任务 |
| 决策 | [ADR-0067](../adr/0067-cascading-purge.md)，部分取代 [ADR-0006](../adr/0006-postgresql-per-service-with-rls.md) |
| 上游 | [共享契约](p4-contracts.md)、[总体设计](../architecture/platform-design.md) §5.1、§5.5 与 §6、[PostgreSQL 规范](../standards/database-postgresql.md)、[TDengine 规范](../standards/database-tdengine.md) |
| 相邻专题 | [设备数据与文件](p4-device-ops.md)、[Jobs](p4-jobs.md)、[OTA](ota.md)、[设备凭据](p4-credentials.md)、[IAM](p4-iam.md)、[配额与计量](p4-quota.md)、[数据面](p4-dataplane.md)、[部署与运维](p4-operations.md)、[验收](p4-acceptance.md) |
| 改动记录 | [0265](../0265-p4-detailed-design.md) |

跨服务的事件 subject、内部方法名、权限码、对象键前缀以共享契约为准，本文引用并补齐契约留给本专题的字段。

## 1. 背景

现在删除一台设备只在 device 库里做软删除，发出 `dom.device.device.deleted` 后没有任何服务消费。这台设备的时序子表、最新值、离线队列、规则状态都还在。删除产品后，每个产品在四个存储档位库里的超级表也留着。租户没有注销入口，只能停用。

这带来三个问题：

- **成本**：TDengine 每个节点的子表数按设备数线性增长，删掉的设备一直占着配额。
- **合规**：平台受租户委托处理个人信息，委托关系结束后要删除（SEC-123）。现在做不到，也拿不出证明。
- **测试**：e2e 每次运行都新建租户，规范要求结束时走注销清理（TEST-40），目前只能停用，测试环境越跑越大。

有四个事实限制了做法：

1. 旧的删除事件不能当依据。DOMAIN 流只保留 7 天，P1～P3 的删除事件大多已经过期。data-api 又持有 `dom.>` 的发布权用于死信重放，任何人拿到这个账号都能伪造一条「设备已删除」。
2. 删掉的子表会自己长回来。data-writer 用自动建表语法写入，EVENTS 流里还有未处理的旧消息时，写一条就把子表重新建出来（已实测）。
3. 应用账号对二十多张表没有 `DELETE` 权限，这是有意的，不能为了清理放开。
4. TDengine 社区版没有 `COMPACT`，删表后磁盘文件不会立刻缩小（已实测）。

本文给出设备、产品、租户三级清理的统一流程，并补清 P1～P3 的存量。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 删除设备后各服务的在线数据全部清除 | 残留核对工具对该设备返回空，只剩附录 B 标明「到期」的历史 |
| G2 | 删除产品后产品级数据清除 | `prop_`、`rprop_` 两类超级表在四个档位库都不存在，`tsl_bytes` 退还且只退一次 |
| G3 | 租户注销后只剩允许保留的数据 | 残留核对工具逐表、逐键、逐对象前缀扫描，结果只含附录 B 的保留清单 |
| G4 | 伪造或重放事件不造成误删 | 重放旧的 `*.deleted` 与 `purge_requested`、伪造 `purge_id`、换租户头，均不删除任何行 |
| G5 | 中断后能继续 | 在每个提交点后 `kill -9`，重启后完成，不重复退还用量，不漏删 |
| G6 | 新增的表不会漏登记 | 迁移里多建一张表而清单没有登记时，该服务的集成测试失败 |
| G7 | 清理不影响在线业务 | 清理以上限速率运行时，数据面写入 P99 相对基线增加不超过 20% |
| G8 | 时限 | 设备批次 99% 在 5 天内完成。租户注销在冷静期结束后 7 天内完成，超过即紧急告警 |
| G9 | 存量补清 | P1～P3 已软删除的设备与产品全部走完同一流程，积压归零 |

## 3. 非目标

- 不删除法定与审计义务要求保留的数据：审计日志、登录日志、封口摘要、归档对象。保留清单见第 12.1 节。
- 不承诺物理擦除磁盘块。时序库文件与备份按各自的保留期到期，证明中写明最迟日期（契约 Q7）。
- 不提供聚合导出包。租户在停用前使用各域已有的异步导出取走数据。
- 不提供「已进入清除阶段再恢复」。能反悔的时间就是冷静期。
- 不按租户删除 Loki、Tempo、Prometheus 中的数据，日志已脱敏，按保留期到期。
- 不清理规则、告警策略、仪表盘中对已删除设备或产品的引用。它们是用户的配置，由用户修改，发布时已有校验。
- 不清理 P7、P8 的 asset、edge、video。它们上线时按附录 A 的格式登记。

## 4. 架构

### 4.1 组件

```mermaid
flowchart LR
  subgraph orch["编排侧：device、product、iam"]
    RUN["purge_run<br/>阶段与轮次"]
    RCP["purge_receipt<br/>各参与方回执"]
    OAPI["ResolvePurge<br/>ReportPurge"]
    OLOOP["选主循环<br/>发布、重发、推进"]
  end
  BUS[["DOMAIN<br/>purge_requested"]]
  subgraph part["参与侧：每个有库的服务"]
    CON["消费者<br/>svc-dom-purge"]
    JOB["purge_job<br/>步骤、游标、计数"]
    EXE["选主执行器<br/>分批删除与核零"]
    MAN["清单 manifest.yaml<br/>逐表处置"]
  end
  subgraph store["存储"]
    PG[("PostgreSQL<br/>svc_purge 角色")]
    TD[("TDengine<br/>仅 data")]
    VK[("Valkey")]
    S3[("对象存储")]
  end
  OLOOP --> RUN
  OLOOP -.->|"outbox"| BUS -.-> CON
  CON -->|"1 核实"| OAPI
  CON --> JOB
  EXE --> JOB
  MAN --> EXE
  EXE --> PG
  EXE --> TD
  EXE --> VK
  EXE --> S3
  EXE -->|"2 回执"| OAPI
  OAPI --> RUN
  OAPI --> RCP
```

| 组件 | 职责 | 位置 |
|---|---|---|
| `pkg/purge` 编排侧 | 三张模板表中的 `purge_run`、`purge_receipt`，发布与重发，阶段推进，两个内部方法的实现 | device、product、iam 主单元 |
| `pkg/purge` 参与侧 | `purge_job`，消费者，执行器，PG 通用删除，授权同步 | 每个有库的服务。data 在 data-writer，rule 在 rule-eval，其余在主单元 |
| `pkg/purge/purgetest` | 清单与真实库结构比对、两租户填充后删除的测试助手 | 仅测试引用 |
| 各服务 `internal/data/purge` | 清单文件，以及本服务特有的步骤（停任务、改状态、删对象） | 各服务 |

编排侧与参与侧的循环用同一个选主键 `purge.<svc>`（`pkg/leader`）。data 例外：执行器在既有的 `schema.data` 租约内运行，因为删除超级表要与建表共用同一个按表加锁的入口。

### 4.2 关键决策

理由与被否决的方案见 [ADR-0067](../adr/0067-cascading-purge.md)，这里只列结论。

1. **由被删除对象的归属服务编排。** device 编排设备批次，product 编排产品，iam 编排租户。三者共用一套表与代码，没有独立的编排服务。
2. **事件只是提醒，动手前必须回源核实。** 参与方收到事件后调用编排方的 `ResolvePurge`，以返回的范围为准，不使用事件里的任何 ID 作为删除依据。
3. **每个服务多一个只能删除的数据库角色。** 应用账号的权限不变，清理也不使用绕过行级安全的平台账号。
4. **一份清单同时驱动删除、授权与测试。** 每个服务一个 `manifest.yaml`，逐表写明三级处置。集成测试从真实库结构枚举全部表与它双向比对。
5. **先挡住写入再删，过 25 小时再查一遍。** data 等全部写入副本确认墓碑已生效且旧写已结束，再删除。25 小时时复查为零才算完成。旧事件可从死信重放，不能靠原 EVENTS 消息过期判定写入已经结束。
6. **租户清理完成后再跑一整轮。** 必须有一整轮一行都删不到，才能签发证明。

### TLA+ 模型

以下两项按 ADR-0069 检查。[purge.proto](../../api/proto/iot/common/v1/purge.proto) 分别传递删除数下限、剩余数与零删除证明。其余状态机和原协议反例见[验证附录](tla/purge/README.md)。

| 模型 | 范围与性质 | TLC 不同状态数 | 未覆盖 |
|---|---|---:|---|
| [TenantProof](tla/purge/TenantProof.tla) | 1 个申请、至多 3 轮，各 1 批，前任与接管者可并发删除同一对象。旧请求结清后才能完成本轮，计数丢失时仍须有明确且真实的零删除轮。持续成功轮询下，收齐回执的轮次最终结束 | 默认 194，混合回执 200 | 合并阶段 1、2，未展开存储驱动、备份恢复和回执交错 |
| [PurgeFence](tla/purge/PurgeFence.tla) | 1 台已删设备、1 个可能落后的 writer、1 个可重复投递的事件。完成时子表不存在且不得重建。屏障持续满足且到期扫描持续成功时最终完成 | 默认 86，混合版本 92 | 只取一代，未检查多库时间线、实际排空手段、墓碑到期后的旧写 |

### 4.3 范围、参与方与阶段

同一阶段的参与方并行执行，全部完成后才进入下一阶段。

| 范围 | 编排方 | 阶段 1 | 阶段 2 | 阶段 3 |
|---|---|---|---|---|
| `DEVICE_BATCH`，同租户 ≤ 500 台 | device | device、data、command、alarm、rule、pki、ota | — | — |
| `PRODUCT` | product | device、data、command、pki、ota | product | — |
| `TENANT` | iam | product、pki、command、data、rule、alarm、notify、ota | device、scheduler | iam |

阶段划分只为满足三条依赖：

- device 在租户注销中排第二：data 与 command 要向它取设备 ID 清单，才能按名称删除 Valkey 键（ACL 禁止 `SCAN`）。
- scheduler 排第二：command、rule、alarm 停掉自己的任务时会来取消定时器，data 的周期计划由 data-api 来停用，最后统一清掉剩余的行。
- iam 排最后：它持有租户行、权限与审计，其他服务清理期间仍要回查。

编排方自己也作为参与方执行本地清理，走同一套 `purge_job` 与执行器，只是核实与回执改为进程内调用。

不参与的服务：connector、apigw、push、script 没有持久的租户业务数据。processor 的一处无过期时间的哈希单独核对（第 7.4 节）。connector、processor、apigw 在 Valkey 中的租户键都会自行过期或按设计保留，它们没有清单文件，登记在残留核对工具自带的 `stateless.yaml` 中（第 19.3 节）。notify 与 scheduler 不参与设备、产品清理，其中的相关记录随既有保留期到期。alarm 与 rule 不参与产品清理，因为删除产品的前提是设备数为零，设备级状态已在设备批次中清除。

## 5. 公共流程

### 5.1 请求、核实与回执

```mermaid
sequenceDiagram
  autonumber
  participant O as 编排方
  participant OD as 编排方数据库
  participant B as DOMAIN
  participant P as 参与方消费者
  participant E as 参与方执行器
  participant PD as 参与方数据库
  O->>OD: 同一事务写 purge_run、purge_receipt 与 outbox
  OD-->>B: purge_requested（purge_id、scope、attempt）
  B->>P: 投递
  P->>P: 校验 ce-type、ce-source 与 ce-tenant
  P->>O: ResolvePurge（purge_id、tenant_id）
  alt 存在且已进入该参与方的阶段
    O-->>P: RUNNING，含范围、设备或产品 ID、轮次
    P->>PD: 插入 purge_job，轮次变大且旧许可结清时重置
    P-->>B: ack
  else 还没到该参与方的阶段，或已完成
    O-->>P: WAITING 或 COMPLETED
    P-->>B: ack，不建任务
  else 不存在或租户不符
    O-->>P: PURGE_NOT_FOUND
    P-->>B: ack，计数并告警
  end
  loop 每一批有待删目标的数据
    E->>PD: 应用账号先登记本批删除许可
    E->>PD: 删除一批（purge 角色，租户事务）
    E->>PD: 结清本批许可，按 revision 保存游标与计数
  end
  E->>PD: 许可全部结清，逐项核零，任务转为已清除
  E->>O: ReportPurge（COMPLETED，逐项结果与零删除证据）
  O->>OD: 更新回执，本阶段全部完成时推进阶段并写 outbox
  O-->>E: 成功
  E->>PD: 任务转为已回执
```

**提交点**

- 编排方：`purge_run`、本轮阶段 1、2 的全部 `purge_receipt`、业务标记（如 `device.purge_id`）与 outbox 在同一事务。阶段 3 不参与重做，它的回执在进入该阶段的事务中写入，每次运行只有一份。
- 参与方：`purge_job` 提交后才 ack 消息。执行不依赖这条消息，之后由执行器从表中推进。
- 回执：编排方提交后返回成功，参与方才把任务标为已回执。响应丢失时重报，编排方按 `(purge_id, round, participant)` 幂等处理。

**消费者规则**

| 情况 | 处理 |
|---|---|
| ce-source 与 subject 的归属服务不符，载荷无法解析 | `Term` 进死信，计数 `iot_purge_unverified_total{reason="malformed"}` |
| `PURGE_NOT_FOUND`，或 `scope` 与事件不同 | ack，计数 `reason="not_found"`、`reason="scope_mismatch"`，告警。不进死信：编排方会自己重发，死信也禁止重放 |
| 编排方不可用、超时 | `Nak` 退避 5 s 起翻倍至 5 min，`MaxDeliver = 5`。投递耗尽后进死信，不影响结果，编排方会以新的消息重发 |
| 本库已有该租户的租户级任务，又收到设备或产品请求 | 无论租户任务是否完成都直接 ack，它已覆盖。编排方的设备批次在租户清理到 device 时一并删除 |

幂等手段是按状态与轮次条件更新（MQ-32），不使用 inbox。只有 `purge_job.round < excluded.round` 且第 5.3 节的旧许可全部结清时才能重置任务，否则先保留原记录等待核实。轮次没有变大时，任务若已回执则转回「已清除」并重报，其他状态不变。重报前按第 5.3 节重新核零。

### 5.2 编排侧规则

选主循环每 `purge.poll_interval`（默认 10 秒）一轮，全部推进都以 `purge_run` 行锁加状态条件提交。

- **发布**：进入一个阶段时发布一次，`attempt` 为 1。本阶段还有参与方从未上报时，10 分钟后重发，间隔翻倍至最长 1 小时，`attempt` 加一。`purge_requested` 按范围广播给全部参与方，未轮到或已在执行的参与方核实后直接 ack。
- **失联**：参与方执行期间至少每 10 分钟上报一次进度，等待复查与受阻时每小时上报一次。当前阶段的参与方超过 2 小时没有上报的，视同未上报，继续重发并告警。时间从最近一次上报起算，从未上报的从进入该阶段（`stage_started_at`）起算。
- **阶段推进**：当前阶段全部回执为 `completed` 时，同一事务把 `stage` 加一、写 `stage_started_at`、为下一阶段写 outbox。阶段编号按范围固定写在代码中，与第 4.3 节一致。
- **轮次**：设备批次与产品只有一轮，租户注销至少两轮。`purge_run.first_round` 记录本次运行从哪一轮开始，新建时为 1，人工恢复与重新打开时等于加一后的 `round`，下面的「首轮」「第二轮」都从它数起。阶段 1、2 在首轮全部完成后立即重做一轮，全部参与方重新执行完整清单。
- **整轮零删除**：第二轮或第三轮的阶段 1、2 全部完成，且每份回执的 `zero_deletion_verified` 均为真，才进入阶段 3，由 iam 清理自己的库，不再重做。任一回执缺失该证明或为假，第二轮后再做第三轮，第三轮后转 `suspended`，原因 `RESIDUE_RECURRING`。排查实际写入和证据缺失后执行 `iam purge resume --id <purge_id>`，从新的首轮开始。重新打开时复制的历史回执只用于首轮，不能充当重做轮的证据。
- **第二轮起的设备清单**：device 的行在首轮已删除，`ListTenantDeviceIds` 返回空，因此 Valkey 键与证明键只在首轮按清单删除，残留由键自身的过期时间清除。重做轮的零删除不包括这些键，清除证明把它们列为到期项并写明最迟到期时间。
- **回执校验**：调用方服务身份必须等于本次范围登记的参与方，`COMPLETED` 要求所有处置为删除的项 `remaining_count = 0`。只有租户阶段 1、2 的完成回执且所有 `deleted_count = 0` 才允许置真，否则返回 `INVALID_ARGUMENT`。轮次与当前轮次不同时返回 `PURGE_ROUND_MISMATCH`。本轮已完成的回执再收到同一轮的其他状态时不改变，照常返回成功，否则恢复过数据库、正在重做的参与方会一直上报失败。

### 5.3 参与侧执行器

[PG4-02](../0364-purge-participant.md) 在 `pkg/purge` 提供参与方。每个任务串行持有至多一个删除许可。通用 PG 删除和接管撤销用相同的操作 ID 获取主库事务锁。前者持锁期间经独立应用事务重读许可，确认仍匹配后才在持锁事务中执行 DELETE。接管者取得锁说明原事务已结束或还没获取许可锁，结清和撤销写入任务表后才释放锁。旧请求此后再进入事务也读不到许可。两种连接池必须访问同一主库，恢复备份与主库切换仍遵循第 12.4 节。

自定义步骤用只读探测返回本批操作。外部删除在执行器登记许可后才能发出，非正常结束后由存储适配器提供终局证据。用量退还等一次性状态变更通过 `Work.Once` 加入应用事务，与跨轮标记一起提交。核实时发现编排方轮次倒退，将回退前的轮号记为不可信上界。此后重用的轮号均放弃零删除资格。同一轮已冻结的回执经过等待也保持冻结。选择性重开时，若编排方已复制本服务的完成回执，原本已清除的任务只能重核并确认，不能再次删除。

执行器每 `purge.poll_interval` 取到期的 `purge_job`。两个执行槽，一个给租户级任务，一个给设备与产品任务，避免一个大租户的注销让日常设备清理停下来。等待时写 `next_attempt_at` 并让出执行槽，不计入失败次数。等待有五种：data 等墓碑生效与复查时间，rule 等未决动作的引用结束，device 等 `file-cleanup.device` 删完对象与行，ota 等升级包的上传地址过期。除等墓碑生效外都上报 `VERIFYING`。编排方回到较早阶段时的等待另按下文处理，不上报。

一个任务由有序的步骤组成，顺序固定：

1. **停**：取消本服务未结束的长任务（`pkg/lro` 的 `RequestCancel`）、Job、等待与定时器，等它们进入终态。最长等 10 分钟，超时则本步退避重试。
2. **对象存储**：按前缀或按行删除。先删对象后删行，中途崩溃时行还在，可以重做。
3. **TDengine 与 Valkey**。
4. **PostgreSQL 业务表**：清单中处置为 `delete` 的表，按清单顺序逐表分批。
5. **数据密钥** `tenant_data_key`（只在租户级）。放在最后，因为前面的步骤可能还要解密配置才能停任务。
6. **核零**：对清单逐项计数，全部为零才转 `cleared`。

**整轮零删除的证据（仅租户阶段 1、2）**

1. 新轮从头执行时，在 `purge_job.progress` 初始化 `delete_started=false`。先只读查找待删目标。对 PostgreSQL 使用同一筛选条件查第一条，对其他存储查对象、分片、表或键。没有目标时跳过删除调用。自定义清理和内部会自行寻找目标的操作也遵守这项要求，例如 [AbortUploads](../../pkg/oss/purge.go) 须先补充只读探测或在第一次中止上传前调用登记逻辑。
2. 每批删除前，应用账号以 `(id, round, revision, state=running)` 为条件，在 `progress` 登记本次删除许可并将 `delete_started` 改为真，同事务提交。失败或结果不明时先重读核实，不得直接删除。标记一旦为真，本轮重试、重扫、接管、重报或等待都不能清空。尚未发出删除就退出、其他执行器已删掉目标，也保守地放弃本轮零删除资格。旧任务没有此标记或恢复后缺少完整历史时同样放弃。
3. **不论本轮是否有删除**，所有删除许可结清后重新核零，才可按 `revision` 条件提交 `cleared` 并冻结回执。只有清单执行完整、所有删除下限为零且标记明确为假时才置 `zero_deletion_verified=true`。首次许可登记与冻结竞争同一 `revision`，冻结后不再签发本轮许可。回执超时按冻结值重报。若重查出现剩余，上报 `BLOCKED(RESIDUE_REMAINS)`，按第 12.4 节重新打开，防止迟到的旧回执覆盖重做结果。

**旧删除不得跨轮生效**

- 各级清理都在删除前登记许可，只有租户阶段 1、2 另记零删除证据。许可绑定轮次、进程实例、存储和唯一操作 ID。每批只供该实例使用一次，不能转交。先取得许可再写，持有到包括驱动重试在内的每个实际请求已结束。接管重试另取许可，单任务最多同时保留两个未结清许可，满时只做核实。正常完成在保存游标与计数时关闭本许可，响应丢失重读任务，不能重复记数。
- 进程暂停、退出或结果未知时，许可仍有效。接管者即使重删成功并看见空前缀，也不能排除前任的请求稍后才删除同键新对象。必须按操作 ID 核实终局且不能再发，或确认原发送者已隔离、全部旧请求已在后端结束，才能结清。持续无法核实时上报 `BLOCKED(DELETE_NOT_DRAINED)`。在重置、删除或替换任务前也须先封闭准入并结清旧许可，尤其不能用新轮次或 `purge reopen` 覆盖它们。
- **中断恢复的实施条件**：第 2 节 G5 和[验收第 7.4 节](p4-acceptance.md#74-中断乱序与伪造)要求每个提交点退出后重启能自行完成。删除执行器与第 6.1 节的 writer 都须能自动取得上述证据。当前 [DeleteObjects](../../pkg/oss/purge.go) 只校验本次响应，无法按操作 ID 查回丢失的结果或拒绝前任的迟到请求。TDengine 等存储也须逐个验证。证据不足时阻塞保证安全，人工核实不能替代自动恢复验收。PG4-02、PG4-07 必须先验证自动恢复能力，未满足不得开启相应清理。

规则：

- **取得租约后先核实**：执行器每次取得租约后，对每个未结束的任务先调用 `ResolvePurge`，再执行第一批。编排方的库可能在此期间恢复到更早的时刻，本地任务不能单独作为继续删除的依据。返回 `RUNNING` 或 `COMPLETED` 且轮次相同则继续做完，轮次不同则按编排方的轮次从头执行。返回 `WAITING` 说明编排方回到了较早的阶段：保留本地任务，状态回到 `running`，`step`、`cursor`、`pass` 与计数归零，`progress` 中的一次性标记保留，不执行也不上报，每小时以及收到该范围的事件时重新核实。删除任务会丢失「用量已退还」之类的标记，重做时会再退一次。编排方不可用时等待。
- **回执前结果要新**：核零完成（`cleared_at`）超过 10 分钟的任务，上报 `COMPLETED` 之前重新核零，有剩余且不属于上述冻结回执时从第 1 步重跑。编排方长时间不可用期间，存储可能已经被恢复。
- 任何状态的上报得到 `PURGE_ROUND_MISMATCH` 时，重新核实并按编排方的轮次从头执行，即使它更小。
- 每批之前核对选主租约（`FencingToken`）。游标更新带 `revision` 条件，写失败即停止。旧 leader 已取得的删除许可仍须独立结清。
- 每批后立即保存游标。崩溃后从上一个游标继续，最多重复一批。
- 步骤失败写 `attempts` 与 `next_attempt_at`，退避 1 分钟起翻倍至 1 小时。同一步骤连续失败 5 次后上报 `BLOCKED` 与原因，继续每小时重试，恢复后自动转回。
- 核零发现剩余时，从第 1 步重跑一遍，`pass` 加一。连续 5 遍仍有剩余则 `BLOCKED(RESIDUE_REMAINS)`。
- 各范围创建任务与签发删除许可按租户串行核对有无租户级任务。租户级任务一经建立就停止签发该租户设备级、产品级任务的许可，等旧许可结清后删除这些任务，再开始本服务的租户级清理。编排方那一侧的记录随 device、product 的本地清理删除。
- 核实或回执返回 `PURGE_NOT_FOUND`，说明编排方的记录已随租户注销删除，或它的库恢复到了建立这次清理之前。本地任务停止执行，结清旧许可后删除。data 同时给该次清理的墓碑写上过期时间，不留下永不过期的墓碑。
- 其他参与方清理时仍会发出事件，例如 command 强制取消任务时发布 `dom.command.job.changed`，`ota-dom-command` 照常处理就会重新建行。会因事件写入租户行的消费者先用 `pkg/purge` 的 `TenantPurging(ctx, tenant)` 查本库，已有该租户的租户级 `purge_job`（含已完成）时只确认消息，不写入。
- 任务完成时写一条审计：执行主体 `system:<svc>`、`purge_id`、范围、逐项数量（TD-60、PG-28 的审计要求）。

### 5.4 PostgreSQL 通用删除

`<svc>_purge` 角色：可登录，`NOBYPASSRLS`，`statement_timeout = 10min`，`lock_timeout = 5s`，`idle_in_transaction_session_timeout = 60s`。对清单中处置为 `delete` 的表只有 `DELETE` 与几列 `SELECT`：租户列、主键列、以及该表作设备或产品筛选用的列。没有 `INSERT`、`UPDATE`、`TRUNCATE`，也读不到业务内容。

语句超时取 10 分钟，是因为大表中目标租户的行很少时，一批要扫过大半个主键索引才能凑满。按第 14.1 节实测约每秒 78 万行推算，10 分钟可扫约 4.7 亿行。

连接走 PgBouncer 事务池，经 `pkg/db` 的 `InTx` 设置 `app.tenant_id`。没有设置租户时语句直接报错；设置了 A 却去删 B 的行，结果是 0 行（均已实测）。

租户级每批一个事务：

```sql
WITH b AS MATERIALIZED (
  SELECT id, created_at FROM command
  WHERE tenant_id = $1 AND (id, created_at) > ($2, $3)
  ORDER BY id, created_at LIMIT 1000
)
DELETE FROM command c USING b
WHERE c.tenant_id = $1 AND c.id = b.id AND c.created_at = b.created_at
RETURNING c.id, c.created_at;
```

- 表名、列名来自编译进二进制的清单，经 `db.ValidateIdentifier` 校验，值全部绑定参数。
- 附录 B 的基线表与 `timer_receipt` 的主键均为 `id` 或 `(id, 分区键)`，因此一条模板覆盖全部。清单的 `key` 字段默认 `[id]`，分区表写明第二列。
- 主键游标保证每张表最多扫一遍主键索引。17 张表没有以租户开头的完整索引（例如 `device`、`notify_resource`），也不需要为清理新建。实测见第 14.1 节。
- 设备级与产品级不使用游标，`WHERE` 增加 `<设备列> = ANY($2)` 或 `<产品列> = $2`，每次取 1000 行，直到取不到。清理设备是日常操作，不能每批扫一遍全表，因此设备列要有以租户开头的索引，rule 缺少的四个见第 9.6 节。`coverage_gap` 与 `device_notice` 行数很少，不另建索引。产品清理很少发生，没有产品索引的表按租户范围扫描。
- 批间停 50 毫秒。每批最多 1000 行，单批事务远低于复制延迟告警的阈值。
- 分区表直接在父表上删除，不卸载分区，因为分区里混有其他租户。

**授权同步**。授权由清单生成，不写进逐版本的迁移：清单会随表变化，而已发布的迁移不可修改，两者很容易不一致。`<svc> migrate up` 在全部迁移成功后调用 `purge.SyncGrants`，在一个事务里先 `REVOKE ALL ON ALL TABLES IN SCHEMA public FROM <svc>_purge`，再按清单逐表授权。这与现有「迁移末尾运行分区维护」的位置相同。

**行级安全的两个例外**

- `notify_intake_repair` 只有 `SELECT` 与 `INSERT` 策略，purge 角色删除时返回 0 行而不报错（已实测）。迁移增加 `CREATE POLICY rls_notify_intake_repair_purge ON notify_intake_repair FOR DELETE TO notify_purge USING (tenant_id = current_setting('app.tenant_id')::uuid)`。集成测试对每张 `delete` 表都实际删除一行，防止再出现这类静默无效。
- `super_table`、`schema_request`、`tenant_storage`、`usage_near_limit` 是平台级表，没有启用行级安全，purge 角色拿到 `DELETE` 就能删全部租户。迁移对这四张表启用行级安全，加一条对所有角色放行的策略，再加一条只约束 `data_purge` 的 `AS RESTRICTIVE` 策略，要求所属租户列（前两张为 `product_tenant_id`，后两张为 `id`）等于 `app.tenant_id`。实测其他角色读写不变，`data_purge` 不带条件的 `DELETE` 只删掉自己租户的行。

**特殊步骤用应用账号**。改状态（指令转失败、告警关闭）是正常业务写入，复用现有用例与应用账号，因此仍会写事件和审计。purge 角色只做删除，除执行器外另有两处使用：device 在批次完成 30 天后物理删行（第 7.1 节），pki 按保留期删除证书（见[设备凭据](p4-credentials.md)），因为两张表的应用账号都没有 `DELETE`。

### 5.5 对象存储与 Valkey

`pkg/oss` 新增三个方法：

| 方法 | 约束 |
|---|---|
| `ListPrefix(ctx, prefix, token, limit)` | `prefix` 只能由新增的 `TenantPrefix(tenant, segments…)` 得到，形如 `{tenantId}/{段}/…/`，1～3 段，逐段校验与 `TenantKey` 相同。空租户、全零 UUID、没有段或带 `..` 的段返回错误。`limit ≤ 1000` |
| `DeleteObjects(ctx, tenant, keys)` | 每个键都要经 `CheckTenantKey`。S3 批量删除即使部分失败也返回 200，必须逐项解析响应体中的 `<Error>`，有任何一项失败就返回错误（已实测） |
| `AbortUploads(ctx, prefix)` | 列举并中止前缀下未完成的分片上传，否则分片一直占用空间 |

租户级的删除循环：列一页、删一页，直到列举为空，再执行一次 `AbortUploads`。不使用续页令牌跨批删除，因为删除会改变列举结果。产品与设备级的对象由各服务按行删除，键在表里，核零时逐个 `HEAD` 确认对象不存在。ota 在租户级先按行删除，因为要与升级包行一起处理，再按前缀删除剩余对象。

恢复对象存储后重做设备级、产品级清理时，行早已删除，对象键里又没有设备或产品 ID，按行找不到重新出现的对象。这两级只有一轮，轮次大于 1 就说明是恢复后的重做，此时 device 与 ota 另外列举本租户的前缀，删除没有对应行的对象。对象总是在行提交之后才写入，先列举、再查行，不会误删正在上传的对象。

各服务身份需要在自己的前缀上具备列举与删除权限，见第 16.3 节。

Valkey 的 ACL 禁止 `SCAN` 与 `KEYS`。只处理有明确键名的键，用 `UNLINK` 每批 500 个：

- data：`iot:dp:<t32>:{<d32>}`、`iot:dp-proof:<t32>:{<d32>}`。
- command：`iot:cq:<t32>:{<d32>}` 与 `iot:cq:<t32>:{<d32>}:nid`。

租户级的设备 ID 由 `device.ListTenantDeviceIds` 分页提供，包含已软删除的行。其余键都有过期时间，最长 30 天，在冷静期内自然消失，逐项见附录 B.3。

### 5.6 故障与并发

| 情况 | 结果 |
|---|---|
| 事件丢失、流被清空 | 编排方 10 分钟后重发 |
| 事件重复、乱序，旧 `attempt` 晚到 | 核实结果以编排方当前状态为准，任务按 `(id, round)` 幂等 |
| 参与方创建任务后崩溃 | 消息未 ack 会重投，已提交的任务由执行器继续 |
| 删除一批后、保存游标前崩溃 | 重做可能删到 0 行，`deleted_count` 仍是下限。结清旧许可并核零后可完成本轮，本轮不能证明零删除 |
| 回执已提交、响应丢失 | 参与方重报，编排方返回成功 |
| 核实之后、写入任务之前轮次已经改变 | 任务以旧轮次建立，下一次上报得到 `PURGE_ROUND_MISMATCH`，按新轮次重做 |
| 编排方的库恢复到较早时刻 | 它不认识的清理由 `PURGE_NOT_FOUND` 结束，轮次倒退的按它的轮次重做。被删除对象的状态按第 12.4 节补齐 |
| 参与方的库恢复到较早时刻 | 恢复点之后完成的，以及未结束、且它在恢复点之前没有完成当前轮的清理，由 `purge reopen` 从新的首轮重做，见第 12.4 节 |
| 编排方推进阶段后崩溃 | 阶段与 outbox 同事务，不会推进而不发布 |
| 双 leader 短暂并存 | 删除可重复，`revision` 条件更新只有一方成功 |
| 某个参与方长期不可用 | 其他参与方不受影响。同阶段等待，2 小时告警，不跳过 |
| 参与方未部署或未开启清理 | 编排方持续重发并告警。不提供「忽略该参与方」的开关，跳过会让证明失真 |
| 编排方未开启、参与方已开启 | 没有事件，参与方空闲 |
| 删除进行中设备又以同名重建 | 新设备有新 ID，清理按 ID 执行，不受影响 |
| 设备批次与产品清理、租户清理同时进行 | 各级删除都可重复，DDL 经 `Manager.acquire` 串行，后到者发现表已不存在即视为完成 |

## 6. data 的写入围栏与时序清理

### 6.1 墓碑

data 收到清理任务后，先在 `data_tombstone` 写墓碑，对象为设备、产品或租户。写入路径命中墓碑的数据不再落入任何存储。

- **生效时刻**：`effective_at = 写入时刻 + 2 分钟`。处理消息时已知生效的墓碑立即拦截。生效前的快照不能用于确认排空。每 30 秒刷新一次，2 分钟提供四次刷新机会。
- **刷新失败**：已启动的副本保留原快照，滞后超过 90 秒告警。它可能继续写入尚未清理的目标。清理必须等它追平或隔离，不能把读取失败当作命中并确认消息。
- **保留**：三级墓碑写入时 `expires_at` 都为空，data 的本地任务转为 `done` 时改为当时加 16 天，覆盖死信流 14 天、EVENTS 1 天与 1 天余量。清理没有完成时墓碑不会到期。租户任务完成时同时给该租户的设备与产品墓碑写上过期时间，因为它们自己的任务已被删除。遥测日志没有时间上限，登记它作为来源后，墓碑到期还须满足附录 B.5 第 1、2 步的位置条件，以墓碑生效之后记录的末尾序号为准，读者停住时墓碑一直保留。过期后由执行器每天删除一次。
- **重复写入**：同一对象再次清理时，原墓碑尚未过期则保留较早的 `effective_at`，把 `expires_at` 清空，`purge_id` 改为本次的编号。原墓碑已过期、尚未删除时按新墓碑处理，重新取 `effective_at`，因为副本已经停止拦截。
- **内存**：按目标 ID 存 16 字节键与两个时刻。16 天内删除 100 万台设备约占 56 MB（推算，Go map 每项约 56 字节）。只有 data-writer 加载，普通写入与汇总写入都在这个单元。data-api 只在巡检写基线种子时按设备查询这张表。

**写入副本怎样确认排空（ADR-0069）**

1. 每个 data-writer 进程以新的 UUIDv7 在主库登记，初始 `drained_epoch=0`。登记提交后才从主库全量加载，再开放消费与后台写入。进程重启不能复用前任登记。登记、发布屏障与清理取证用第 9.5 节的同一行锁串行，先登记的实例一定参加检查，后登记的实例首次加载时一定看得见该代。
2. 每批墓碑变化在同一事务递增代号并标记变动行。主库时间到达 `effective_at` 后，执行器再发布一代，把这批墓碑标为已生效，并将屏障代 `g` 记入本轮任务，重试沿用。副本在同一主库快照读取代号和全部增量，分页也使用该快照。一次装入整代，拒绝回退和基于已被替换快照的增量。部分读取失败不前移。已标为生效的墓碑不受本机时钟回拨影响，移除须有主库确认过期的快照。
3. 各写入口在同一临界区选取当前快照、检查墓碑、把获准的批次计入该代的在途数。旧计划、回填及重试需重新准入，或从取得许可到请求结束一直占用旧代。安装新代后不能再取得更早的许可。对当前副本，只有已经安装至少第 `g` 代且所有早于 `g` 的在途操作均已结束，才可单调提高 `drained_epoch` 至 `g`。其他目标在新代的持续写入不阻塞确认。
4. **请求结束**须有存储确认已提交、确定未生效或此后不可能再生效的证据。超时、客户端取消、连接断开、进程退出及租约到期都不能单独作为证据。结果不明的请求按准入时的代计数，只阻止本实例确认排空，不占用在线写入名额，以免一次清理拖慢其他租户的上报。正常退出先关闭准入并排空，再注销。异常退出保留登记，运维核实旧实例已不可恢复写入，且对应后端全部旧请求已结束后才可按实例退役并审计。无法取得证据时保持受阻。实施前需验证各驱动和存储的终局证据，现有 [TDengine 在途写边界](tla/ingest/README.md)仍适用。
5. 首遍删除、末遍复查及提交 `cleared` 前逐次核对本轮屏障代。所有未退役的实例均须确认到该代，否则让出执行槽并重试，持续受阻按第 5.3 节上报 `BLOCKED(WRITER_NOT_DRAINED)`。清理等待超过 25 小时也不能跳过这个条件。只有实例登记可信、旧写最终结束、各实例最终追平或退役，清理才能继续。

### 6.2 接入点

所有会写入设备数据的入口都要经过墓碑。漏掉一处可能在复查后重建数据，因此逐项列出并各有测试。

| 入口 | 位置 | 处理 |
|---|---|---|
| 时序、跟踪、指令、规则流水的写入计划 | `services/data/internal/biz/ingest/plan.go`，`Planner.prepare` | 命中时置 `NoWrite`，沿用现有「跳过但确认序号」分支，连续前缀照常推进，不登记缺口。新增的 `device_log`、`job_log`、`ota_log` 也经过这里。规则流水只按租户墓碑判断，因为一张子表混有多台设备。墓碑判断先于租户路由解析，因为已注销租户的路由会被移除，取不到路由的消息会一直重投 |
| 最新值写入与回填 | `internal/service/ingest.go` 的 `Consumers.merge`，EVENTS 与遥测日志两个入口都经过它。`internal/biz/latest` 的 `Queue.Apply` | 跳过 |
| 状态基线 | `internal/service/ingest_progress.go` 的 `persistEvents` | 现有条件加上 `!m.NoWrite`，否则会重新写出 `status_prefix` |
| 巡检基线种子 | `internal/data/pg/inspection_seeds.go` | 只写 PG。data-api 在同一事务先取 `pg_advisory_xact_lock_shared`，再用新语句快照排除有墓碑的设备并写入，提交释放锁。发布屏障先取同键独占事务锁等在途写提交，无需登记常驻进程（PG-67） |
| 汇总写入 | `internal/data/tdengine/rollup_write.go` 的 `WriteRollup` | 剔除命中的设备，行数核对改为与剔除后的行数比较，不必等待未完成的批次结束 |
| 建表 | `internal/biz/schema/manager.go` 的 `apply` | 目标产品或租户有墓碑时返回成功而不执行 DDL |
| 物模型发布事件 | 同上，`Published` | 先向 product 核实产品仍存在（`ResolveStorageSchema`），`PRODUCT_NOT_FOUND` 时 ack 不建表，product 不可用时退避重投。旧的 `dom.product.tsl.published` 重放不再能把删掉的超级表建回来 |
| 租户路由对账 | `internal/biz/route/cache.go` 的 `Reconcile` | 跳过 `purge_phase ≥ 2` 的租户，并从内存路由中移除。否则每轮对账都会把 `tenant_storage` 的行写回来 |
| 消息重算 | 见[数据面](p4-dataplane.md) | 复用 `Planner`。创建任务时拒绝已软删除的设备，已在执行的任务由第 6.4 节的第一步取消 |
| 死信重放 | 现有重放任务把消息发回原来的流 | 重放后的消息照常经过 `Planner`，由墓碑拦截。重放任务属于平台租户，不在清理时取消 |
| 用量采样 | 见[配额与计量](p4-quota.md) | 使用路由缓存的租户清单，随路由对账一起跳过 |

### 6.3 删除时序数据

子表名由设备 ID 确定，前缀见附录 B.2。同一台设备可能换过存储档位，因此始终遍历全部四个档位库，不看当前路由。

| 级别 | 做法 |
|---|---|
| 设备 | 每台 40 个确定的子表名：四个档位库各 9 类，加跟踪库 2 类、汇总库 2 类。先用 `information_schema.ins_tables` 按名称查出实际存在的（每次 ≤ 1000 个名称），只对存在的执行 `DROP TABLE IF EXISTS`，每语句 100 张 |
| 产品 | 在四个档位库各执行 `DROP STABLE IF EXISTS prop_{pid}` 与 `rprop_{pid}`，经 `Manager.acquire(target)` 与建表互斥，成功后删 `super_table` 登记 |
| 租户 | 先列出产品表：该租户在 `super_table` 中的登记，加上四个档位库里没有任何登记、但按 `tenant_id` 标签能取到该租户子表的 `prop_*` 与 `rprop_*`。逐个 `DROP STABLE` 并删除登记。同时删除四个档位库中既没有登记、也没有任何子表的 `prop_*` 与 `rprop_*`。再对每张固定超级表按 `tenant_id` 标签取 1000 个子表名，删除后重新取第一页，直到为空 |

- 限速 2000 张子表每秒，由 `drop_rate` 配置。实测上限约 1.3 万张每秒，留出余量给在线写入。
- 取子表名用 `SELECT TAGS TBNAME FROM <库>.<超级表> WHERE tenant_id = ? LIMIT 1000`。每次都取第一页，不用偏移量，并在每轮开始时清空上一轮结果。同一页连续三次原样返回时停止并报错，避免空转。
- 没有登记的产品表来自 `pkg/tdx` 现有的 `SuperTables` 与登记的差集，正常情况下为空，因为登记先于建表提交。单独恢复时序库后，登记已随注销删除而表重新出现，只能靠标签找到它们。租户级核零因此以时序库中没有该租户标签的子表、也没有上述空产品表为准，不以登记为准。
- 物模型发布时就会建产品表，没有设备上报过的产品只有空表，恢复后重新出现时不能按标签归到租户，因此按「没有登记且没有子表」删除。必须先列出超级表、再查登记：登记先于建表提交，按这个次序得到的表不属于正在使用的产品，也不含数据。
- 设备级与产品级**不删** `rule_exec`。一条规则的执行摘要混有多台设备，按一台设备删除会毁掉其他设备的历史。它按 400 天到期，租户注销时按租户标签删除。
- `pkg/tdx` 新增 `ExistingTables(ctx, db, names)`、`ChildTables(ctx, db, stable, tenant, limit)`、`DropStable(ctx, db, name)`，沿用 `ValidateIdent`、`ValidateTableName` 与现有的 DDL 指标（`op="drop"`）。

删除后 `DROP STABLE` 的表不会再被写入重建：带标签的自动建表语句要求超级表存在，否则返回 `Table does not exist`（已实测）。单独删除的子表会被重建，因此设备级清理必须有墓碑与复查。

**每日巡检**。data-api 的巡检用已发布窗口的名册行数与汇总表实际行数比较，不等就计入 `batch` 异常并触发 `IotDataOrphanFound`。删除设备的汇总子表后，前一天与历史窗口的行数都会偏少，因此增加一步：行数不足时按名册逐设备比较，对没有行的设备调用 `device.ResolveDeviceTargets`，返回结果中没有的即已删除，从应有行数中扣除后再判断。设备服务不可用时本页失败重试，不记异常。只有行数不足的窗口才做这一步。

### 6.4 data 的完整顺序

```mermaid
sequenceDiagram
  autonumber
  participant E as data 执行器
  participant PG as iot_data
  participant W as 各写入副本
  participant TD as TDengine
  participant VK as Valkey
  participant O as 编排方
  E->>PG: 取消范围相交的导出与消息重算任务，产品与租户级另停用汇总，等它们结束
  E->>PG: 写墓碑，effective_at = 现在 + 2 分钟
  E->>PG: 生效后发布屏障代
  W->>PG: 每 30 秒增量读取，旧写结束后确认屏障代
  Note over E,W: 最早 effective_at + 60 秒，须收齐排空确认
  E->>TD: 第一遍删除子表或超级表
  E->>VK: 删除最新值与证明键
  E->>PG: 删除 data 自己的业务表行
  E->>PG: 核零
  E->>O: ReportPurge（VERIFYING，逐项数量）
  Note over E,O: 等到 effective_at + 25 小时，复核所有写入副本
  E->>TD: 第二遍，完整重做一次
  E->>VK: 再次删除
  E->>PG: 再次删除并核零
  E->>O: ReportPurge（COMPLETED）
```

- 60 秒为最短等待时间，不能代替排空确认。最后一遍核零和第 6.1 节的屏障共同决定完成。
- 第一遍完成后用户已经看不到数据，报 `VERIFYING` 让编排方放行下一批设备（第 7.1 节）。
- 任务开始时墓碑已生效满 25 小时的，只做末遍，仍须取得本轮的屏障确认。租户注销的第二轮就是这样。
- 25 小时覆盖 EVENTS 的保留期，不覆盖没有时间上限的遥测日志。来源代登记遥测日志后，租户级末遍之前还要由 data 执行器完成附录 B.5 的清除证明，否则之后重读的旧帧虽然会被墓碑拦截，日志中仍有该租户的数据。
- 汇总任务，产品级：先停用该产品的 `rollup_policy`，等在途批次结束，再依次删除 `rollup_batch`（先删它引用的暂存对象）、`rollup_window`、按策略 ID 删 `rollup_roster_page`，最后删策略。名册表没有产品列，策略行先删就找不到它们。
- 汇总任务，租户级：先停用全部策略，`rollup_schedule` 随之转为 `disabling`，等它变为 `disabled` 或 `frozen` 后再按清单删除。data-writer 不调用 scheduler，周期计划由 data-api 现有的对账去停用。计划行先删而周期计划仍在触发时，每次到期消息都会因找不到计划进入死信。`frozen` 的计划无法自动停用，由 scheduler 在阶段 2 删除。
- 停任务用的是 data-writer 的应用账号，它需要的额外授权见第 9.5 节。导出排队时取消会在同一事务结束任务，因此 data-writer 也装配导出任务的 `OnTerminal` 与 `AfterTerminal`。

## 7. 三级流程

### 7.1 设备批次

device 的选主循环每 6 个 `purge.poll_interval`（默认即每分钟）扫描一次：平台账号读取 `deleted_at` 早于 `purge.device.min_age`（默认 10 分钟）、`purge_id` 为空的设备所属租户，再逐租户按 `(deleted_at, id)` 取 ≤ 500 台，在一个租户事务内写 `purge_run`、回执、`device.purge_id` 和 outbox。10 分钟让删除事务的广播先生效，连接已断开。

- 同时进行的批次默认 ≤ 8 个，租户之间轮流。只计「仍有回执没到 `verifying` 或 `completed`」的批次。如果把等待 25 小时复查的批次也算在内，吞吐会降到每天约 3800 台。
- P1～P3 已软删除的设备 `purge_id` 同样为空，由同一循环自然补清，不需要一次性脚本。积压量由指标 `iot_device_purge_pending` 给出。
- 批次完成满 30 天后，用 `device_purge` 账号物理删除这些 `device` 行，写 `purge_run.finalized_at`。这 30 天用于排查误删，期间仍能由设备 ID 查到名称与删除人。

各参与方的动作：

| 参与方 | 动作 | 完成条件 |
|---|---|---|
| device | `device_file` 置 `DELETING`，由 `file-cleanup.device` 在上传地址过期后删对象与行，期间上报 `VERIFYING`。删 `device_shadow`、`device_shadow_write`、`device_notice` 以及残留的分组成员与连接状态行 | 上述表按设备为零 |
| data | 第 6.4 节。另删 `status_prefix`、`coverage_gap` 中该设备的行 | 子表、最新值键、两张表为零 |
| command | 先把未结束的任务执行转为 `canceled(DEVICE_DELETED)`（[Jobs](p4-jobs.md) 的 `DropDevice`），再把 `created`、`queued` 指令转为 `failed`，原因 `DEVICE_DELETED`，取消其定时意图。`sent`、`delivered` 的指令已经发出，由自身超时终结。`UNLINK` 离线队列与编号键，删 `command_resend_cursor` | 该设备没有待发送的指令与未结束的执行，两个键不存在 |
| alarm | 未关闭的告警全部转 `Closed`，`conclusion` 与处置记录的原因写 `DEVICE_DELETED`，照常写一条 `CLOSED` 变更。活动告警不经过「已清除」，`clear_mode`、`cleared_at` 保持为空，不发恢复通知，不计入恢复率，并取消定时、清空 `alarm_key.active_alarm_id`。已清除的告警保留原来的清除时间。该设备全部告警的 `review_required` 置为假，否则到期清理会一直保留它们 | 该设备没有未关闭的告警 |
| rule | 取消等待与定时意图。没有未决动作引用后，在同一事务内删 `rule_state` 与它的 `rule_state_head`（前者没有设备列，经 `head_id` 关联），再删 `rule_stage`、`rule_guard`、`rule_signal_cursor`、`rule_device_gap` | 六张表按设备为零 |
| pki | 未吊销的证书以 `device_deleted` 吊销，不进吊销列表。证书行按 [设备凭据](p4-credentials.md)的保留期到期 | 没有未吊销的证书 |
| ota | 删 `ota_device_module` | 按设备为零 |

rule 的动作最长 24 小时到截止，之后对账窗口 72 小时。期间状态行仍被引用，rule 上报 `VERIFYING` 并每小时重试，因此一个批次最长约 97 小时完成，第 2 节的 5 天时限由此而来。

### 7.2 产品

`DeleteProduct` 不变。product 的选主循环以同样的间隔扫描 `purge_id` 为空的已删除产品，在一个租户事务内写 `purge_run`（状态 `waiting`）、回执与 `product.purge_id`，P1～P3 已删除的产品由同一循环补清。之后每 10 分钟调用 `device.CountProductDevices`，未删除设备数为 0 时进入阶段 1。超过 24 小时仍不为零则转 `suspended` 并告警，归零后自动继续。

`device-dom-product` 只清除[设备设计第 6.5 节](device.md)规定窗口内的竞态设备。首次立碑时将删除时间裁剪到此前 24 小时内并固定，创建时间不晚于该时间减 5 分钟的设备保留并告警。迟到重放不得扩大范围。按[产品设计 P-N-2](product.md)逐台核实，人工核准后调用 `DeleteDevice`，不能绕过设备数归零的条件。

不等待该产品的设备批次完成。两级清理的 DDL 都可重复：产品级先删掉超级表时，设备批次查不到子表即视为已清。

| 参与方 | 动作 |
|---|---|
| device | `product_config` 置 `DELETING` 并等对象与行删除。删 `device_registration_source`、`device_product_usage`。`device_product_state` 保留，它阻止迟到的建设备请求 |
| data | 写产品墓碑，删两类超级表与登记。删 `schema_request`、`data_coverage`、`coverage_gap`、`data_model_boundary`、`status_prefix` 中该产品的行，汇总的四张表按第 6.4 节的顺序删除 |
| command | 删 `script_circuit_override`。广播与任务历史随保留期到期。未结束的持续型任务已没有目标，由用户取消 |
| pki | 删 `tenant_ca_product` 中该产品的行，受影响的租户 CA 递增 `revision` 并发 `dom.pki.tenant_ca.changed` |
| ota | 先把该产品全部未删除的升级包软删除，在同一事务退还用量，不再签发上传地址。再逐个升级包删对象，最后同事务删除它的 `ota_job` 与升级包行，此时不再改动用量。创建不足 26 小时的升级包，已签发的上传地址还能把对象写回来（见 [OTA](ota.md) 第 5.2 节），等到那一时刻再删对象，期间上报 `VERIFYING`。末尾删残留的 `ota_device_module` |
| product（阶段 2） | 见下 |

product 本地清理用一个应用账号事务完成：汇总该产品的 `tsl_bytes`（各版本计费字节、草稿、脚本源码与固定开销，与现有计数口径相同），从 `product_tenant_usage` 扣减，同时在 `purge_job.progress` 写 `usage_released=true`。重做时看到标记就跳过，轮次增加时标记也保留，所以只退一次。随后由通用删除清掉草稿、版本、台账、Topic 类与脚本。

产品行保留到租户注销，`secret_cipher` 与 `key_version` 置空。名称与 `productKey` 供历史告警和审计显示。`product_key_route` 的墓碑永久保留，业务键不复用（ADR-0034 约定 2）。

### 7.3 租户注销

```mermaid
sequenceDiagram
  autonumber
  participant A as 平台管理员
  participant I as iam
  participant ID as iot_iam
  participant P1 as 阶段 1 参与方
  participant P2 as device 与 scheduler
  participant S3 as iot-archive
  A->>I: DisableTenant
  A->>I: DeleteTenant（etag、reason）
  I->>ID: tenant 转 deleting，写 tenant_deletion 与审计
  I-->>A: purge_time = 现在 + 30 天
  opt 冷静期内反悔
    A->>I: UndeleteTenant
    I->>ID: tenant 转回 disabled，记录撤回人
  end
  Note over I,ID: 到达 purge_time
  I->>ID: 条件更新为 purging，写 purge_run 与 outbox
  I-->>P1: purge_requested
  P1->>I: 核实、执行、回执
  I-->>P2: 阶段 2 的 purge_requested
  P2->>I: 核实、执行、回执
  Note over I,P2: 阶段 1、2 全部重做，须有完整零删除轮，第三轮仍未证实则挂起
  I->>ID: 删除 iam 自己的租户数据，最后删数据密钥
  I->>S3: 写清除证明
  I->>ID: 同一事务：tenant 转 deleted 并去标识，保存证明摘要，写审计
```

**停用、冷静期与撤回**

- 只能注销已停用的租户，`DeleteTenant` 不顺带停用，避免一次误操作同时断掉业务。
- 冷静期默认 30 天。生产下限 15 天，因为死信流保留 14 天，期间的旧消息要先过期。冷静期内租户仍是停用状态，数据原样保留，不能启用、不能修改。`purge_time` 在申请时算定，之后修改配置不影响已有申请。
- 撤回回到停用状态，不直接恢复业务。撤回与开始清除都先锁 `tenant` 行再按状态条件更新，先提交者生效：清除已开始时撤回返回 `TENANT_PURGE_STARTED`。
- 冷静期到期时 `features.tenant_purge` 或 `purge.enabled` 关闭，则停在冷静期，打开后继续。已经开始的清除不受 `features.tenant_purge` 影响。
- 申请、撤回、开始清除、完成各写两份审计，被注销租户与平台租户各一份，与创建租户的做法一致。
- 到期前 72 小时起告警 `IotTenantPurgeImminent`，运维据此完成人工事项：把该租户从 `rule.sink.routes` 与 SINK 流的 subject 中移出（步骤见[部署与运维](p4-operations.md#95-租户注销)第 9.5 节），确认导出已取走。

**各参与方在租户级的动作**：取消本服务该租户的任务，删对象前缀，删附录 B.1 中处置为删除的全部表，最后删 `tenant_data_key`。有特殊步骤的：

| 参与方 | 特殊步骤 |
|---|---|
| command | [Jobs](p4-jobs.md) 的 `DropTenant`：先强制取消全部任务并等终态。按设备清单删离线队列键 |
| data | 租户墓碑，第 6.4 节。`tenant_storage` 行最后删 |
| rule | 当前配置的 SINK 路由仍含该租户时，上报 `BLOCKED(SINK_ROUTE_CONFIGURED)`，等运维移出。否则出站组的配置里会一直留着已注销租户的 ID |
| notify | 先递增 `notify_control` 的授权代次使未发任务失效，等在途派发（≤ 5 分钟）结束，再删配置、地址、正文与偏好 |
| pki | 发布受影响租户 CA 的 `DELETED` 变更后删除全部证书与 CA 行。不逐张吊销：租户早已停用，连接在接入层按租户拒绝 |
| device | 删对象前缀 `iot-exports/{t}/device/`、`iot-files/{t}/device/`，再删全部设备行 |
| scheduler | 阶段 2 先停止该租户的新旧登记入口和周期计划写入，等在途事务结束，再删定时器与周期计划。应用账号确认该租户的 `timer_receipt` 均已到 `expires_at` 后才可按清单清理回执，未到期时等待。阻止注销后重新登记的机制待 PG4-09 建模和实施 |
| iam | 删附录 B.1 中的表与 `iot-exports/{t}/iam/`。保留审计与登录日志 |

租户级清理前停用至少 15 天，规则动作、告警升级、通知重试都已过期，所以没有设备批次那样的 97 小时等待。

**去标识**：最后一个事务把 `display_name` 改为固定文案「已注销租户」，清空 `feature_overrides` 与 `quota_overrides`，状态改为 `deleted`。`code` 保留且不可复用，防止新租户继承旧租户在审计中的身份。

### 7.4 processor 的脚本控制表

`iot:proc:scriptctl` 是没有过期时间的哈希，字段为 `<租户>:<产品>`。processor 没有数据库，不为一个字段建参与方。现有的失效记录回收只在表满时才触发，P4 增加每小时一次的核对，复用同样的两个方法：对全部打开记录调用 `OverrideProducts.ScriptVersion`，把返回产品不存在的记录交给 `OverrideStore.Prune` 按原值条件删除。产品仍在、只是脚本版本不同的记录不处理。product 不可用时跳过，下一小时再查。多个副本重复执行没有副作用。

残留的字段只有两个 ID 与开关值。证明中写明它的最迟清除时间为产品清理完成后 1 小时。

### 7.5 后台循环必须跳过已注销的租户

清理完成后，按租户枚举的后台循环会重新写出行。`ListTenantStates` 的使用方判断 `purge_phase ≥ 2` 后跳过。`TenantState.purge_phase` 的取值为：0 未申请注销，1 冷静期，2 清除中，3 已注销。

| 服务 | 循环 |
|---|---|
| data | 路由对账、用量采样。周期汇总只处理停用，不再安排与计算窗口，否则周期计划停不下来（第 6.4 节） |
| iam | 直接按 `tenant.state` 判断，包括内置角色目录同步（`CatalogSyncer.SyncTenant`）、安全样本、会话与密钥清理、身份源目录核对、到期授权等，逐项条件见 [IAM](p4-iam.md) 第 5.14 节。封口、复核与归档不跳过 |

租户行的每次状态变化都递增 `revision`。data 的路由缓存按版本合并租户状态，不递增就会忽略 `purge_phase` 的变化。

第二轮清理专门用来发现遗漏的循环：删除数不为零时，回执里写明是哪张表。

## 8. 状态机

### 8.1 租户与注销申请

`tenant.state` 与 `tenant_deletion.state` 在同一事务内变化。

```mermaid
stateDiagram-v2
  state "ACTIVE" as Active
  state "DISABLED" as Disabled
  state "DELETING 冷静期" as Deleting
  state "PURGING 清除中" as Purging
  state "DELETED 已注销" as Deleted
  [*] --> Active
  Active --> Disabled: DisableTenant
  Disabled --> Active: EnableTenant
  Disabled --> Deleting: DeleteTenant
  Deleting --> Disabled: UndeleteTenant
  Deleting --> Purging: 到达 purge_time
  Purging --> Deleted: 有一整轮零删除回执且证明已写入
  Active --> Purging: 恢复 iam 库后按证明重做
  Disabled --> Purging: 恢复 iam 库后按证明重做
  Deleted --> [*]
```

| 迁移 | 触发者 | 条件 | 同事务写入 |
|---|---|---|---|
| `DISABLED` → `DELETING` | 持 `iam:tenant:delete` 的平台用户 | etag 匹配，非平台租户，`features.tenant_purge` 打开 | `tenant_deletion(cooling)`、`purge_time`、审计 |
| `DELETING` → `DISABLED` | 持 `iam:tenant:undelete` 的平台用户 | 状态仍为 `deleting` | `tenant_deletion(withdrawn)`、清空时间列、审计 |
| `DELETING` → `PURGING` | iam 选主循环 | `purge_time ≤ now`，两个开关打开 | `tenant_deletion(purging)`、`purge_run`、回执、outbox、审计 |
| `PURGING` → `DELETED` | iam 选主循环 | iam 本地任务已清除，证明对象已写入 | `tenant_deletion(completed)`、去标识、证明摘要、审计 |
| `ACTIVE`、`DISABLED`、`DELETING` → `PURGING` | `iam purge reconcile` | iam 库恢复过，归档中有该租户的清除证明 | `tenant_deletion(purging)`、`purge_run`、回执、outbox、审计，见第 12.4 节 |
| `DELETING` 不变，`purge_time` 推后 | `iam purge reconcile` | iam 库恢复过，没有证明 | `purge_time`、`purge_after`、审计，见第 12.4 节 |

对外（登录、接入、`ListTenantStates`）三种新状态都表现为停用，不识别新状态的旧副本照常拒绝该租户。

现有 `setState` 先锁 `tenant_setting` 再锁 `tenant`。`purging` 之后 `tenant_setting` 行可能已不存在，因此 `EnableTenant`、`UpdateTenant`、`DisableTenant` 要先读取 `tenant.state` 并按第 10.1 节返回错误，再进入原有的加锁顺序，锁定后再核对一次状态。

### 8.2 `purge_run`

```mermaid
stateDiagram-v2
  state "waiting" as W
  state "suspended" as S
  state "running" as R
  state "completed" as C
  [*] --> R: 设备批次、租户注销
  [*] --> W: 产品
  W --> R: 设备数为零
  W --> S: 超过 24 小时
  S --> R: 设备数为零、人工恢复或重新清理
  R --> R: 推进阶段、进入下一轮或重新清理
  R --> S: 第三轮未证实零删除
  R --> C: 最后阶段全部完成
  C --> R: 恢复备份后重新清理
  C --> [*]: 90 天后删除记录
```

| 迁移 | 触发者 | 条件与同事务写入 |
|---|---|---|
| 新建 | device、product、iam 选主循环 | 对象已软删除且 `purge_id` 为空，或租户冷静期到期。同事务写 `purge_id` 与回执，设备与租户同时写 outbox |
| `waiting`、`suspended` → `running` | product 选主循环 | 未删除设备数为 0。写 `started_at` 与阶段 1 的 outbox |
| `waiting` → `suspended` | product 选主循环 | 自运行记录建立起超过 24 小时且设备数不为 0，原因 `DEVICES_REMAIN` |
| `running` 内推进 | `ReportPurge` 或选主循环 | 当前阶段全部回执为 `completed`。`stage` 加一，或 `round` 加一且 `stage` 回到 1，写 `stage_started_at`、新产生的回执与 outbox |
| `running` → `suspended` | 选主循环 | 从 `first_round` 数起的第三轮仍未证实零删除，原因 `RESIDUE_RECURRING` |
| `suspended` → `running` | `iam purge resume` | 仅 `RESIDUE_RECURRING`。`round` 加一，`first_round` 与它相同，`stage` 回到 1，写回执、outbox 与审计 |
| `running` → `completed` | `ReportPurge` 或选主循环 | 最后阶段全部完成。产品与设备同时写 `completed_at`，租户同时执行第 8.1 节的最后一步 |
| `completed` → `running` | `<svc> purge reopen` | 完成时间晚于给定时刻。`round` 加一，`first_round` 与它相同，`stage` 回到 1，重写 `started_at`，写回执、outbox 与审计。租户重新清理时 `tenant.state` 保持 `deleted`，完成后只更新证明 |
| `running`、`suspended` → `running` | `<svc> purge reopen` | 所选参与方在给定时刻之前没有完成当前轮，缺省时不限。写入同上一行，`reason` 清空。`stage` 为 0 的产品清理还没有开始，不会被选中 |
| 建立或重置为 `running` | `iam purge reconcile` | 仅租户，条件见第 12.4 节。`round` 取证明中的 `rounds` 加一，其余写入同上 |

### 8.3 `purge_receipt`

```mermaid
stateDiagram-v2
  state "pending" as P
  state "running" as R
  state "verifying" as V
  state "blocked" as B
  state "completed" as C
  [*] --> P: 进入该轮，阶段 3 为进入该阶段
  [*] --> C: 重新清理时沿用上一轮的结果
  P --> R: 首次上报
  R --> V: 第一遍完成，等待复查或引用结束
  V --> R: 开始复查
  R --> B: 连续失败
  V --> B: 连续失败
  B --> R: 重试成功
  B --> V: 恢复后等待复查
  B --> C: 恢复后一次完成
  V --> C: 复查为零
  R --> C: 无需复查且为零
  C --> [*]
```

除重新清理时沿用的回执外，全部由参与方的 `ReportPurge` 触发，编排方只校验。图中是正常次序。中间的上报可能丢失，所以除 `completed` 之外的任何状态都可以直接转到其他状态，只拒绝轮次不符与参与方不符。`completed` 在同一轮内不再改变。

### 8.4 `purge_job`

```mermaid
stateDiagram-v2
  state "running" as R
  state "verifying" as V
  state "cleared" as C
  state "done" as D
  [*] --> R: 核实通过后创建
  R --> R: 下一步骤、下一批、重跑，或编排方轮次、阶段不同
  R --> V: 第一遍完成，等待复查或引用结束
  V --> R: 到达重查时间，或编排方轮次、阶段不同
  R --> C: 全部步骤完成且核零通过
  C --> D: 回执被接受
  D --> C: 轮次没有变大时再次收到请求
  C --> R: 编排方轮次、阶段不同，或未冻结回执时重查有剩余
  D --> R: 编排方轮次更大
  D --> [*]: 90 天后删除
  R --> [*]: 编排方没有该清理
  V --> [*]: 同上
  C --> [*]: 同上
```

| 迁移 | 触发者 | 条件 |
|---|---|---|
| 创建 | 消费者 | `ResolvePurge` 返回 `RUNNING` |
| `running` → `verifying` | 执行器 | 第一遍完成，仍要等待：data 等复查时间，rule 等动作引用结束，device 等文件清理，ota 等上传地址过期 |
| → `cleared` | 执行器 | 删除许可已结清，末遍全部应删项剩余为零。data 另需满足第 6.1 节的排空条件 |
| `cleared` → `done` | 执行器 | 编排方返回成功。data 同时写墓碑的过期时间。核零超过 10 分钟的先重新核零，再上报 |
| 重置为 `running` | 消费者、执行器 | 消费者收到更大的轮次，或执行器在核实与上报时发现轮次不同。以编排方的轮次为准：它更小说明编排方的库恢复到了较早的时刻，同样按它重做。`step`、`cursor`、`pass` 与计数归零，`progress` 中的一次性标记保留 |
| 回到 `running` 并等待 | 执行器 | 核实返回 `WAITING`。重置的内容同上一行，不执行也不上报，`next_attempt_at` 为 1 小时后，收到该范围的事件时提前核实。核实返回 `RUNNING` 后从第 1 步执行 |
| 未结束的任务被删除 | 执行器、消费者 | 核实或上报返回 `PURGE_NOT_FOUND`，或本库建立了该租户的租户级任务 |
| 受阻 | 执行器 | 状态不变，写 `blocked_reason`，上报 `BLOCKED` |

## 9. 数据模型

### 9.1 实体关系

```mermaid
erDiagram
  purge_run ||--o{ purge_receipt : "purge_id"
  purge_run ||..o{ purge_job : "跨库，purge_job.id 等于 purge_run.id"
  tenant ||--o{ tenant_deletion : "tenant_id"
  tenant_deletion |o..o| purge_run : "id 相同"
  device }o..o| purge_run : "device.purge_id"
  product |o..o| purge_run : "product.purge_id"
  purge_job ||..o{ data_tombstone : "仅 data，purge_id"
  purge_run {
    uuid id PK "清理编号"
    text scope "device_batch、product、tenant"
    text state "第 8.2 节"
    smallint stage "当前阶段"
    integer round "当前轮次"
  }
  purge_receipt {
    uuid purge_id "清理编号"
    text participant "服务名"
    integer round "轮次"
    text state "第 8.3 节"
    jsonb items "逐项数量"
  }
  purge_job {
    uuid id PK "清理编号"
    text step "当前步骤"
    jsonb cursor "游标"
    jsonb progress "逐项计数"
    text state "第 8.4 节"
  }
  tenant_deletion {
    uuid id PK "清理编号"
    text state "cooling、purging、completed、withdrawn"
    jsonb proof "清除证明"
  }
  data_tombstone {
    text kind "device、product、tenant"
    uuid target_id "对象 ID"
    timestamptz effective_at "生效时刻"
  }
```

下列各表都有必备列 `created_at`、`updated_at timestamptz NOT NULL`、`created_by`、`updated_by text NOT NULL`，每张表、每列写 COMMENT，不再重复列出。

### 9.2 `pkg/purge` 的模板表

结构由 `pkg/purge` 提供，各服务用 Go 迁移引入，与 `mq_outbox` 的做法相同（PG-48 例外 ②）。它们含 `tenant_id` 但不启用行级安全，因为选主循环要跨租户取到期任务，并且只存 ID、状态与计数。按 PG-21，这项例外由 [ADR-0067](../adr/0067-cascading-purge.md) 登记。应用账号有 `SELECT, INSERT, UPDATE, DELETE`，平台账号与 purge 角色没有权限。

**`purge_job`**（全部参与方）

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `id` | `uuid`，主键 | 等于 `purge_id` |
| `orchestrator` | `text NOT NULL`，`device`、`product`、`iam` | 向谁核实与回执 |
| `scope` | `text NOT NULL`，`device_batch`、`product`、`tenant` | — |
| `tenant_id` | `uuid NOT NULL` | — |
| `product_id`、`product_key` | `uuid NULL`、`text NOT NULL DEFAULT ''` | 产品级非空，由 CHECK 约束 |
| `device_ids` | `uuid[] NOT NULL DEFAULT '{}'`，`cardinality ≤ 500` | 设备级非空，由 CHECK 约束 |
| `round`、`pass` | `integer NOT NULL`，≥ 1 | 轮次与本轮内的重跑次数 |
| `state` | `text NOT NULL`，`running`、`verifying`、`cleared`、`done` | — |
| `step` | `text NOT NULL`，1～64 | 步骤名，编译在各服务内，未知步骤名从头开始 |
| `cursor` | `jsonb NOT NULL DEFAULT '{}'`，≤ 8 KiB | 当前步骤的主键游标或子表名 |
| `progress` | `jsonb NOT NULL DEFAULT '{}'`，≤ 64 KiB | 本轮逐项累计删除数、剩余数、`delete_started`、未结清的删除许可、冻结的 `zero_deletion_verified`、data 的屏障代，以及跨轮保留的一次性标记 |
| `blocked_reason` | `text NOT NULL DEFAULT ''`，≤ 63 | — |
| `attempts` | `integer NOT NULL DEFAULT 0` | 当前步骤连续失败次数，成功归零 |
| `next_attempt_at` | `timestamptz NOT NULL` | 到期才执行，等待墓碑与复查也用它 |
| `reported_at`、`cleared_at`、`completed_at` | `timestamptz NULL` | `cleared_at` 为最近一次核零通过的时间 |
| `revision` | `bigint NOT NULL DEFAULT 1` | 每次更新加一，作为更新条件 |

索引有 `idx_purge_job_open_next_attempt_at (next_attempt_at) WHERE state <> 'done'`，`idx_purge_job_open_tenant_id (tenant_id) WHERE state <> 'done'`，`idx_purge_job_done_completed_at (completed_at) WHERE state = 'done'`，以及覆盖已完成任务的 `idx_purge_job_tenant_scope (tenant_id,scope)`。唯一索引 `uk_purge_job_open_tenant` 限制同租户只能有一个未结束的租户级任务，允许取证保留期内按第 12.4 节再次发起注销。完成 90 天后删除。

**`purge_run`**（device、product、iam）

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `id` | `uuid`，主键 | UUIDv7，即 `purge_id` |
| `tenant_id`、`scope`、`product_id`、`product_key`、`device_ids` | 同上 | 范围的唯一权威来源 |
| `state` | `text NOT NULL`，`waiting`、`suspended`、`running`、`completed` | — |
| `reason` | `text NOT NULL DEFAULT ''`，≤ 63 | 挂起原因，`DEVICES_REMAIN`、`RESIDUE_RECURRING` |
| `stage` | `smallint NOT NULL DEFAULT 0`，0～3 | 0 为尚未开始 |
| `round`、`first_round`、`attempt` | `integer NOT NULL DEFAULT 1`，`first_round ≤ round` | 当前轮次，本次运行的首轮，当前阶段的发布次数 |
| `next_action_at` | `timestamptz NOT NULL` | 下次发布、检查或推进的时间 |
| `request_time` | `timestamptz NOT NULL` | 用户删除的时间，设备批次取最早一台 |
| `created_at` | `timestamptz NOT NULL` | 建立编排记录的时间，产品等待 24 小时从这里起算，补清存量数据时可能晚于删除请求 |
| `started_at`、`stage_started_at` | `timestamptz NULL` | 进入阶段 1 的时间，`purge reopen` 时重写；进入当前阶段的时间。等待设备归零的产品两者都为空 |
| `completed_at`、`finalized_at` | `timestamptz NULL` | `finalized_at` 仅设备批次使用 |
| `revision` | `bigint NOT NULL DEFAULT 1` | — |

索引：`idx_purge_run_open_next_action_at (next_action_at) WHERE state <> 'completed'`，`idx_purge_run_completed_at (completed_at) WHERE state = 'completed'`，`uk_purge_run_product_id (product_id) WHERE scope = 'product'`，`uk_purge_run_open_tenant_id (tenant_id) WHERE scope = 'tenant' AND state <> 'completed'`。

**`purge_receipt`**（同上）

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `id` | `uuid`，主键 | — |
| `purge_id`、`round`、`participant` | `uuid`、`integer`、`text`，均 `NOT NULL`，唯一 `uk_purge_receipt_purge_id_round_participant` | 每轮每个参与方一行，历史轮次保留。阶段 3 的行在进入该阶段时写入 |
| `tenant_id` | `uuid NOT NULL` | 与 `purge_run.tenant_id` 一致，回执写入、查询、过期清理都同时核对清理编号与租户 |
| `stage` | `smallint NOT NULL`，1～3 | — |
| `state` | `text NOT NULL`，第 8.3 节 | — |
| `items` | `jsonb NOT NULL DEFAULT '[]'`，≤ 64 KiB | 第 10.2 节的 `PurgeItem` 列表 |
| `zero_deletion_verified` | `boolean NOT NULL DEFAULT false` | 与完成回执同事务写入，重报不改写，旧回执不补真 |
| `error_reason` | `text NOT NULL DEFAULT ''`，≤ 63 | — |
| `reported_at`、`completed_at` | `timestamptz NULL` | — |

`purge_run` 与回执在完成 90 天后一起删除，由同一选主循环每天执行。90 天要覆盖备份的最长保留期，否则恢复备份后没有依据重放清理（第 12.4 节），因此 iam 启动时校验 `run_retention ≥ backup_retention`，device 与 product 在部署中取同一个 `run_retention`。

### 9.3 iam

**`tenant_deletion`**（平台级，不启用行级安全。COMMENT 注明「平台级」，被注销租户的列名为 `target_tenant_id`，登记到 PG-27 清单）

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `id` | `uuid`，主键 | 即 `purge_id` |
| `target_tenant_id` | `uuid NOT NULL` | 部分唯一 `uk_tenant_deletion_open_target_tenant_id WHERE state IN ('cooling','purging')` |
| `state` | `text NOT NULL`，`cooling`、`purging`、`completed`、`withdrawn` | — |
| `reason` | `text NOT NULL`，1～256 字符 | 接口说明要求不写个人信息 |
| `requested_by`、`requested_at`、`purge_after` | `text`、`timestamptz`、`timestamptz`，`NOT NULL` | — |
| `withdrawn_by`、`withdrawn_at` | 可空，状态为 `withdrawn` 时非空 | — |
| `started_at`、`completed_at` | `timestamptz NULL` | — |
| `proof` | `jsonb NULL`，≤ 256 KiB | 第 12.2 节 |
| `proof_sha256` | `bytea NULL`，32 字节 | 对象内容的摘要 |
| `proof_object_key` | `text NOT NULL DEFAULT ''` | — |
| `revision` | `bigint NOT NULL DEFAULT 1` | — |

永久保留，每次注销一行，不含个人信息。

**`tenant`** 修改：`ck_tenant_state` 增加 `deleting`、`purging`、`deleted`；新增 `delete_time`、`purge_time timestamptz NULL`。这两列与 [IAM](p4-iam.md)、[配额](p4-quota.md)的列合并在一次迁移。约束以 `NOT VALID` 添加后 `VALIDATE`。

### 9.4 device 与 product

| 表 | 修改 |
|---|---|
| `device` | 新增 `purge_id uuid NULL`。索引 `idx_device_purge_pending (deleted_at, tenant_id, id) WHERE deleted_at IS NOT NULL AND purge_id IS NULL`，`idx_device_purge_id (purge_id) WHERE purge_id IS NOT NULL`，均 `CONCURRENTLY`，各自独立文件（PG-55） |
| `product` | 新增 `purge_id uuid NULL`，部分索引 `idx_product_purge_pending (deleted_at, tenant_id, id)`，条件同上。`secret_cipher`、`key_version` 去掉 `NOT NULL`，增加 `ck_product_secret CHECK (deleted_at IS NOT NULL OR (secret_cipher IS NOT NULL AND key_version IS NOT NULL))` |

`device` 的索引数因此超过 PG-35 推荐的 6 个，在改动记录中说明：新增的两个都是只含已删除行的部分索引，在线写入不维护它们。

平台账号对 `device`、`product` 只增加 `purge_id`、`deleted_at`、`tenant_id`、`id` 的列级 `SELECT`，用于找出待清理的租户，登记为 PG-28 平台任务 `purge.device`、`purge.product`。

### 9.5 data

**`data_tombstone`**（平台级，登记到 PG-27 清单）

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `id` | `uuid`，主键 | — |
| `kind` | `text NOT NULL`，`device`、`product`、`tenant` | — |
| `target_id` | `uuid NOT NULL`，唯一 `uk_data_tombstone_kind_target_id` | 对象 ID |
| `owner_tenant_id` | `uuid NOT NULL` | 所属租户，供排查，以及租户清理完成时统一写过期时间 |
| `purge_id` | `uuid NOT NULL` | — |
| `effective_at` | `timestamptz NOT NULL` | 重复写入时保留较早的值 |
| `expires_at` | `timestamptz NULL` | 清理完成前为空，规则见第 6.1 节 |
| `epoch`、`effective` | `bigint NOT NULL`、`boolean NOT NULL DEFAULT false` | 最近变更代，是否已由主库确认生效，未过期的重复清理不撤销生效 |

索引：`idx_data_tombstone_epoch (epoch, id)`，`idx_data_tombstone_expires_at (expires_at) WHERE expires_at IS NOT NULL`。`data_writer_app` 有 `SELECT, INSERT, UPDATE, DELETE`。data-api 使用的 `data_app` 只有 `kind`、`target_id`、`effective_at`、`expires_at` 四列的 `SELECT`，供巡检写基线种子时排除已删除的设备。

**第 6.1 节的排空登记**使用两个平台级表，均不含租户信息，登记到 PG-27 和 data 清单的 `none` 项，运行时仅 `data_writer_app` 使用。

| 表 | 列和维护方式 |
|---|---|
| `data_tombstone_clock` | 单行，`id` 主键，`epoch`、`pruned_through` 为初始 0 的非空 bigint。登记、取证和墓碑变更先锁此行，主库按事务递增 `epoch`。删除过期墓碑时把 `pruned_through` 推到本次删除代。副本落后于此值须按主库全量重建 |
| `data_writer_fence` | `id` 为进程实例主键，`drained_epoch bigint NOT NULL DEFAULT 0`。只提高本实例的确认代，严禁按最后心跳清理。注销或核实退役后删行，迟到的确认只做条件更新，不能重建登记 |

停任务由 `data_writer_app` 执行，而它现在读不到任务表与汇总策略。`data_task` 上推进、取消与结束任务的授权由[数据面](p4-dataplane.md)第 10.6 节给出，取消导出与停用汇总另需：

| 表 | 授权 | 用途 |
|---|---|---|
| `data_tenant_usage` | `active_export_count`、`active_policies`、`reserved_series` 的 `SELECT` 与 `UPDATE`，`updated_at`、`updated_by` 的 `UPDATE` | 导出结束与策略停用时扣减 |
| `rollup_policy`、`rollup_schedule` | `SELECT`，以及停用所写列的 `UPDATE` | 停用策略与周期计划，等待停用完成 |
| `rollup_window` | 补 `policy_id`、`lease_version` 的 `SELECT`，以及 `state`、`lease_until`、`lease_version`、`roster_digest`、`updated_at` 的 `UPDATE` | 停用策略时取消尚未发布的窗口 |
| `rollup_batch` | 补 `closed_at` 的 `UPDATE` | 同上，关闭这些窗口的批次 |

第 5.4 节的四张表启用行级安全，`notify_intake_repair` 增加删除策略，各随本服务迁移提交。

### 9.6 rule

按设备删除需要四个索引，均 `CONCURRENTLY`，各自独立文件：

| 索引 | 列 |
|---|---|
| `idx_rule_stage_tenant_id_object_id` | `rule_stage (tenant_id, object_id)` |
| `idx_rule_state_head_tenant_id_object_id` | `rule_state_head (tenant_id, object_id)` |
| `idx_rule_guard_tenant_id_object_id` | `rule_guard (tenant_id, object_id)` |
| `idx_rule_signal_cursor_tenant_id_object_id` | `rule_signal_cursor (tenant_id, object_id)` |

`rule_state` 按 `head_id`、状态类 `rule_wait` 按 `state_id` 关联，都有现成的唯一索引。动作类等待经未完成的执行找到，使用现有的 `idx_rule_execution_pending`。设备 ID 是全局唯一的 UUID，不会与 `object_id` 中的规则或绑定 ID 相同。

## 10. API

### 10.1 北向

都在 `iot.iam.v1.TenantService`，只接受平台租户的 USER 主体，全部带审计注解。

| 方法 | HTTP | 权限码 | 说明 |
|---|---|---|---|
| `DeleteTenant` | `DELETE /api/v1/{name=tenants/*}` | `iam:tenant:delete` | 查询参数 `etag`、`reason`、`request_id`。返回 `Tenant` |
| `UndeleteTenant` | `POST /api/v1/{name=tenants/*}:undelete` | `iam:tenant:undelete` | 正文 `etag`、`request_id`。返回 `Tenant` |
| `GetTenantPurge` | `GET /api/v1/{name=tenants/*/purge}` | `iam:tenantPurge:read` | 返回最近一次注销的进度与证明 |

**字段与校验**

- `etag`：必填。`reason`：必填，1～256 字符。`request_id`：可选，UUID，按现有幂等中间件处理。
- `Tenant.delete_time`、`purge_time` 只读，只在 `DELETING`、`PURGING`、`DELETED` 时有值。
- `ListTenants` 未按 `state` 过滤时不返回 `DELETED`。`GetTenant` 始终可以按 ID 读取。

**`TenantPurge`**：`name`、`purge_id`、`state`、`reason`、`requester`、`request_time`、`purge_time`、`start_time`、`complete_time`、`withdrawer`、`withdraw_time`、`round`、`participants[]`（`participant`、`stage`、`round`、`state`、`error_reason`、`report_time`、`items[]`）、`retained[]`（`category`、`description`、`expire_time`）、`proof_sha256`、`residual_expire_time`（时序文件与备份中较晚的一个）。

**状态与重复调用**

| 当前状态 | `DeleteTenant` | `UndeleteTenant` | `EnableTenant`、`DisableTenant`、`UpdateTenant` |
|---|---|---|---|
| `ACTIVE` | `TENANT_NOT_DISABLED` | `TENANT_NOT_DELETING` | 不变 |
| `DISABLED` | 进入冷静期 | `TENANT_NOT_DELETING` | 不变 |
| `DELETING` | 原样返回，不改变时间 | 撤回 | `TENANT_DELETING` |
| `PURGING`、`DELETED` | `TENANT_PURGE_STARTED` | `TENANT_PURGE_STARTED` | `TENANT_PURGE_STARTED` |

新增错误（`IamErrorReason`）：`TENANT_NOT_DISABLED`、`TENANT_DELETING`、`TENANT_NOT_DELETING`、`TENANT_PURGE_STARTED`、`TENANT_PURGE_DISABLED`（开关关闭），均为 `FAILED_PRECONDITION`。平台租户沿用 `PLATFORM_TENANT_PROTECTED`。`GetTenantPurge` 在没有注销记录时返回 `NOT_FOUND`，原因 `TENANT_PURGE_NOT_FOUND`。以上六个取 `IamErrorReason` 的 100～105，其余 P4 新值归 [IAM](p4-iam.md)。

`GetTenantPurge` 在清除完成前读取 `purge_run` 与回执，完成后读取 `tenant_deletion.proof`，因此 90 天后运行记录删除不影响查询。

设备与产品没有新的北向方法。管理员关心的是删除已生效，清理进度由运维看指标。

### 10.2 内部方法

三个编排方各自在 `InternalService` 实现两个方法，消息共用 [purge.proto](../../api/proto/iot/common/v1/purge.proto)。下面省略了部分字段注释，`ReportPurgeRequest` 第 8 字段见[零删除证明](../0367-purge-evidence.md)。嵌套枚举的值按 `buf lint` 的要求带枚举名前缀，正文以省略前缀的名称书写，例如 `RUNNING` 即 `STATE_RUNNING`。

```protobuf
// PurgeScope 是一次清理的范围。
enum PurgeScope {
  PURGE_SCOPE_UNSPECIFIED = 0;
  PURGE_SCOPE_DEVICE_BATCH = 1;
  PURGE_SCOPE_PRODUCT = 2;
  PURGE_SCOPE_TENANT = 3;
}

// PurgeRequestedPayload 是三个 purge_requested 事件共用的载荷，只作提醒，不能作为删除依据。
message PurgeRequestedPayload {
  string purge_id = 1;
  PurgeScope scope = 2;
  int32 attempt = 3;
}

message ResolvePurgeRequest {
  string purge_id = 1;
  string tenant_id = 2;
}

message ResolvePurgeResponse {
  enum State {
    STATE_UNSPECIFIED = 0;
    // 存在，但还没到调用方所在的阶段。
    STATE_WAITING = 1;
    // 调用方应当执行。
    STATE_RUNNING = 2;
    // 调用方在当前轮次已完成，或整个清理已结束。
    STATE_COMPLETED = 3;
  }
  State state = 1;
  PurgeScope scope = 2;
  int32 round = 3;
  // 仅 DEVICE_BATCH，1～500 个。
  repeated string device_ids = 4;
  // 仅 PRODUCT。
  string product_id = 5;
  string product_key = 6;
  // 用户发起删除的时间。
  google.protobuf.Timestamp request_time = 7;
}

message PurgeItem {
  enum Store {
    STORE_UNSPECIFIED = 0;
    STORE_POSTGRESQL = 1;
    STORE_TDENGINE = 2;
    STORE_VALKEY = 3;
    STORE_OBJECT_STORAGE = 4;
  }
  enum Disposition {
    DISPOSITION_UNSPECIFIED = 0;
    // 已删除，remaining_count 必须为 0 才能完成。
    DISPOSITION_DELETED = 1;
    // 保留行，已去除可识别内容。
    DISPOSITION_ANONYMIZED = 2;
    // 依法或依审计要求保留到 expire_time。
    DISPOSITION_RETAINED = 3;
    // 不主动处理，最迟在 expire_time 消失。
    DISPOSITION_EXPIRES = 4;
  }
  Store store = 1;
  // 表名、超级表名、键模式或对象前缀，不含设备 ID 与租户 ID，1～128 字节。
  string object = 2;
  Disposition disposition = 3;
  // 本轮已删数量下限。
  int64 deleted_count = 4;
  int64 remaining_count = 5;
  // RETAINED 与 EXPIRES 必填。
  google.protobuf.Timestamp expire_time = 6;
}

message ReportPurgeRequest {
  enum State {
    STATE_UNSPECIFIED = 0;
    STATE_RUNNING = 1;
    // 第一遍已完成，等待复查或引用结束。
    STATE_VERIFYING = 2;
    STATE_BLOCKED = 3;
    STATE_COMPLETED = 4;
  }
  string purge_id = 1;
  string tenant_id = 2;
  int32 round = 3;
  State state = 4;
  // 0～200 项，同一 store 与 object 不重复。
  repeated PurgeItem items = 5;
  // BLOCKED 必填，大写蛇形，≤ 63 字节。
  string error_reason = 6;
  // 可选的幂等请求 ID，重试同一次上报时沿用（API-80、API-83）。
  string request_id = 7;
  // 租户阶段 1、2 的完整零删除回执才置真，未提供时为假。
  bool zero_deletion_verified = 8;
}

message ReportPurgeResponse {}
```

- 权限码 `<svc>:purge:resolve`、`<svc>:purge:report`，调用方白名单为第 4.3 节对应范围的参与方。参与方名称取自服务身份，不在请求里传。
- 租户 ID 用于进入租户作用域并与 `purge_run.tenant_id` 比较，不符时与不存在返回同样的错误，避免探测。
- 新增错误在 `CommonErrorReason`：`PURGE_NOT_FOUND = 18`（`NOT_FOUND`）、`PURGE_ROUND_MISMATCH = 19`（`ABORTED`，metadata `round` 为当前轮次）。
- 超时 5 秒，由参与方按退避重试。
- `device.ListTenantDeviceIds`：请求 `tenant_id`、`page_size ≤ 1000`、`page_token`，响应 `device_ids[]`、`next_page_token`，按 ID 升序，含已软删除的行，不含已物理删除的行。调用方白名单只有 data 与 command。

## 11. 事件

| subject | ce-type | 发布方 | aggregate | 消费者 |
|---|---|---|---|---|
| `dom.device.device.purge_requested` | `iot.device.device.purge_requested.v1` | device | `aggregate_id = purge_id`，`aggregate_version = 0` | `data-dom-purge`、`command-dom-purge`、`alarm-dom-purge`、`rule-dom-purge`、`pki-dom-purge`、`ota-dom-purge` |
| `dom.product.product.purge_requested` | `iot.product.product.purge_requested.v1` | product | 同上 | `device-dom-purge`、`data-dom-purge`、`command-dom-purge`、`pki-dom-purge`、`ota-dom-purge` |
| `dom.iam.tenant.purge_requested` | `iot.iam.tenant.purge_requested.v1` | iam | 同上 | 以上各项，以及 `product-dom-purge`、`notify-dom-purge`、`scheduler-dom-purge` |

- 每个 durable 只过滤自己参与的 subject，`MaxAckPending = 32`，`AckWait = 30 s`，`MaxDeliver = 5`，死信禁止重放。登记位置见[共享契约](p4-contracts.md)第 7.3 节。
- `Nats-Msg-Id` 为 outbox 行 ID，每次重发都不同，不会被流的去重窗口吃掉。
- 载荷不含设备 ID 与产品标识。任何能订阅 DOMAIN 的服务都只看到一个清理编号。
- 现有 `dom.device.device.deleted` 与 `dom.product.product.deleted` 不变。后者继续由 `device-dom-product` 消费，它核实后写产品墓碑并只软删除第 7.2 节窗口内的竞态设备。两者都不触发本文的清理，`events.proto` 的注释补充「不得据此执行不可逆清理」。
- 流量：每批 1 条，100 万台设备 2000 条，对 DOMAIN 容量没有影响。

## 12. 保留、备份与清除证明

### 12.1 保留什么

| 数据 | 保留期 | 依据 |
|---|---|---|
| `audit_log`、`login_log` | 在线分区 365 天、180 天 | SEC-120，《网络安全法》要求日志留存不少于六个月 |
| 上述两表的归档对象与登记表 `log_archive` | 归档完成后 1 年 | 契约 Q12，见 [IAM](p4-iam.md) |
| `log_seal` | 365 天 | 只有行数与摘要 |
| `iot-audit-seal` 中的清单与平台级表 `seal_manifest` | 清单默认锁定 790 天，`seal_manifest` 永久 | 只有租户 ID、行数与摘要，不含业务内容。对象锁使清单无法提前删除 |
| `tenant` 行 | 永久 | 租户编码不可复用。显示名已去标识 |
| `product_key_route` 墓碑 | 永久 | 设备侧业务键不可复用（ADR-0034） |
| `tenant_deletion` 与证明对象 | 永久 | 证明本身。每次注销约 20 KB |
| `mq_outbox`、`mq_inbox` | 7 天（command 24 小时）、30 天 | 随现有清理到期。`mq_inbox` 没有租户列，只有消息 ID |
| `purge_*`、`data_tombstone` | 完成后 90 天、16 天 | 只有 ID 与计数 |
| 日志、追踪、指标 | 各自保留期 | 已脱敏，指标不含租户标签（OBS-11） |

审计日志里的用户名、来源 IP 属于个人信息。它们在法定留存期内保留，证明中逐类写明到期日。

### 12.2 证明内容

iam 在最后一步生成 JSON，先写对象 `iot-archive/{平台租户 ID}/iam/purge/{purge_id}.json`，再在最终事务里保存内容与 SHA-256。对象写入后、事务提交前崩溃时，下次用相同键覆盖。`first_round` 大于 1 时另存为 `{purge_id}-r{轮次}.json`，恢复后重新清理因此不会覆盖原件，`tenant_deletion` 中的证明与摘要改为最新一份。

```json
{
  "formatVersion": 1,
  "purgeId": "0199…",
  "tenantId": "0199…",
  "requestedAt": "2027-01-05T02:00:00Z",
  "requestedBy": "iam.iot/User/0199…",
  "purgeStartedAt": "2027-02-04T02:00:10Z",
  "completedAt": "2027-02-05T04:31:42Z",
  "rounds": 2,
  "participants": [
    {"name": "data", "round": 1, "zeroDeletionVerified": false, "items": [
      {"store": "TDENGINE", "object": "iot_d90.event", "disposition": "DELETED", "deleted": 100000, "remaining": 0}
    ]},
    {"name": "data", "round": 2, "zeroDeletionVerified": true, "items": [
      {"store": "TDENGINE", "object": "iot_d90.event", "disposition": "DELETED", "deleted": 0, "remaining": 0}
    ]}
  ],
  "retained": [
    {"category": "audit_log", "until": "2028-03-01T00:00:00Z"},
    {"category": "audit_archive", "until": "2029-03-01T00:00:00Z"}
  ],
  "residual": {
    "timeSeriesFilesUntil": "2037-05-03T00:00:00Z",
    "backupsUntil": "2027-03-07T00:00:00Z"
  },
  "scope": "在线系统中的数据已逻辑删除并复查为零。时序库数据文件与备份介质在上列日期前随保留期清除。"
}
```

- `rounds` 是完成时的轮次编号。上例仅摘录一个参与方的一项。每轮逐项 `deleted` 是下限，末轮阶段 1、2 每份回执的 `zeroDeletionVerified` 必须为真。`retained` 的日期按整月分区推算：在线日志随所在月的分区到期，归档从分区归档完成起再留 1 年。
- `timeSeriesFilesUntil` 取删除时刻加各库「`KEEP` 加单个文件覆盖的天数」的最大值，因为数据文件要等其中最晚的数据也过期才会删除。汇总库为 3650 + 90 天，约 10 年零 3 个月，见第 21 节。
- `backupsUntil` 取完成时刻加 `backup_retention`。这个配置在打开注销功能时必填，值由部署的备份策略决定，iam 无法自行核实。
- 平台账号的审计中另有一条 `TenantPurged`，带证明摘要。审计日志每小时封口，所以证明事后被改能够发现。

### 12.3 密钥

每个服务的 `tenant_data_key` 在本服务清理的最后一步删除，进程内缓存 5 分钟后失效。不能把它当作「删除密钥等于删除数据」：主密钥由全平台共用，备份里仍有被包装的数据密钥，持有主密钥就能解开。因此证明不以密钥销毁作为清除依据，仍以逐表核零为准。

### 12.4 恢复备份之后

恢复任何一个存储，都会让已清除的数据重新出现。恢复后保持 `purge.enabled` 与 `features.tenant_purge` 关闭，在开放流量前执行下表的动作，整体次序见[部署与运维](p4-operations.md)第 6.2 节：

| 恢复的对象 | 动作 |
|---|---|
| 参与方的库、TDengine、对象存储 | 对三个编排方分别执行 `<svc> purge reopen --since <备份时刻> [--participant <服务>]` |
| device、product 自己的库 | 恢复点之后的删除操作本身丢失，对象会以未删除状态出现。按 iam 审计日志中恢复点之后的 `DeleteDevice`、`DeleteProduct` 记录重新执行删除。它们也是参与方，上一行同样要执行 |
| iam 自己的库 | 执行 `iam purge reconcile`，逐个核对它列出的租户 |

恢复参与方或切换到可能丢失已提交事务的主库前，隔离旧时间线的删除执行器并核实后端旧删除已结束。同轮没有完整的删除历史就不得报告零删除。恢复 iot_data 还须隔离所有旧写入实例并核实后端旧写已结束，不能按备份中的登记推断哪些实例已经退出。之后退役旧登记，重开受影响的清理，重新发布屏障，新实例重新登记并全量加载。

**`purge reopen`** 选取两类清理，把它们置回首轮重做：

- 完成时间晚于备份时刻的 `completed`。
- 仍为 `running` 或 `suspended` 的，只排除所选参与方在备份时刻之前已经完成当前轮的，备份里有它的结果。没有给出 `--participant` 时全部选取。漏掉做完的，编排方不会再要求它执行，恢复出来的数据永远留下。漏掉做到一半的，任务会从旧游标继续，跳过已经做过的步骤。漏掉没有回执的，可能误报零删除：进度约每 10 分钟才上报一次，其间许可已登记、外部存储已删除，恢复后许可与尝试标记都不在了，任务再查已是空的。`stage` 为 0 的产品清理还没有开始，包括因 `DEVICES_REMAIN` 挂起的，不选。选中它会绕过第 7.2 节的设备归零检查。
- **`--since` 取值**。取恢复后各存储仍保留全部已确认提交的最晚时刻，有多个存储时取最早的一个，再减去编排方与各存储之间的时钟偏差余量。回执时间取自编排方的时钟。恢复备份时为备份的一致点，不是执行恢复的时刻。主库切换没有备份时刻，取旧主库已复制到新主库的最后一个事务的提交时间，不能取切换时刻：切换前刚完成、提交却已丢失的参与方会被当成备份里有结果而漏选。不能确定时取更早的时刻，只会多做清理，不影响正确性。
- 一次重做的写入见第 8.2 节。给出 `--participant` 时，其他参与方在上一轮已完成的回执连同原上报与完成时间复制到新一轮，未完成的从头执行。data 的墓碑保留原生效时刻，正在复查的批次不会重新等 25 小时。
- `purge.enabled` 打开之前可以重复执行。每次都从新的首轮开始，只多用一个轮次编号，`first_round` 随之更新，不占用第 5.2 节的三轮上限。
- iam 的运行记录已过期删除时，由 `tenant_deletion` 重建，轮次取证明中的 `rounds` 加一。

**`iam purge reconcile`** 依次处理下面的前两类租户，每次执行写审计。第三类它看不到，由运维核对：

1. **归档中有证明，而状态不是 `deleted`**：直接转 `purging` 并重新走完清理，冷静期早已过完。`purge_id` 沿用证明中的值，同一编号有多份证明时取轮次最大的一份，`round` 与 `first_round` 取其 `rounds` 加一。库中已有该编号的运行记录时改写它，缺少 `tenant_deletion` 时按证明补写，`reason` 为固定文案，该租户其他未结束的申请记为撤回。运行记录的轮次已大于证明中 `rounds` 的跳过。
2. **仍处于 `deleting`，没有证明**：恢复点之后的撤回已经丢失，租户可能正在营业，不能让旧的到期时间直接触发清除。`purge_time` 改为 max(原值, 现在 + `grace_period`)，并输出清单。运维逐个与租户及 Loki 中的审计镜像核对，撤回或保留。全部核对完之前不打开 `features.tenant_purge`。重复执行只会把时间再推后。
3. **恢复点之后开始清除、尚未完成**：没有证明，租户在 iam 中回到停用或冷静期，但数据已不完整，不能重新启用。在打开 `purge.enabled` 之前，查询各参与方全部租户级 `purge_job`，含已完成的，记录保留 90 天。取出编号在 iam 中没有运行记录、归档中也没有证明的，与审计镜像中的开始清除记录核对后得到这份名单。只看未结束的任务会漏掉已挂起、或只剩 iam 自身清理的租户。处于冷静期的保留申请，其余先停用并登记，不得重新启用。第 2 类租户全部核对完、`features.tenant_purge` 打开后，立即对登记的租户执行 `DeleteTenant`，开关关闭时这个接口返回 `TENANT_PURGE_DISABLED`。参与方的旧任务在重新核实时得到 `PURGE_NOT_FOUND` 而结束，冷静期满后按新的运行重做。

命令放在各服务的二进制里，与 `migrate` 子命令并列，因为它们要读写本服务的库，`iotctl` 没有这些库的连接。墓碑已过期的清理会重新写墓碑并再等 25 小时。

## 13. 配置

各服务共用 `purge` 段，默认值由 `pkg/purge` 给出。`production` 环境启动时校验下限，不满足则拒绝启动。

| 配置 | 默认 | 范围 | 使用方 |
|---|---|---|---|
| `purge.enabled` | `false` | — | 全部。关闭时不启动消费者、执行器与编排循环，两个内部方法照常应答。也作紧急停止：重启后停在当前游标 |
| `purge.poll_interval` | `10s` | 1 s～5 min | 全部 |
| `purge.batch_rows` | 1000 | 100～1000（PG-41） | 参与侧 |
| `purge.batch_interval` | `50ms` | 0～5 s | 参与侧 |
| `purge.db.*` | 最大连接 2 | 1～4 | 参与侧。用户 `<svc>_purge`，口令由 `IOT_<服务>_PURGE__DB__PASSWORD_FILE` 给出，例如 `IOT_IAM_PURGE__DB__PASSWORD_FILE`。`purge.enabled` 关闭时只有 pki 仍须配置，它的证书保留期清理也用这个账号 |
| `purge.resend_min`、`purge.resend_max` | `10m`、`1h` | 1 s～24 h，前者不大于后者 | 编排侧 |
| `purge.run_retention` | `2160h` | ≥ `backup_retention`，由 iam 校验 | 编排侧、参与侧，各服务取同一个值 |
| `purge.device.min_age` | `10m` | ≥ 0 | device |
| `purge.device.batch_devices` | 500 | 1～500 | device |
| `purge.device.max_active_batches` | 8 | 1～64 | device |
| `purge.device.row_retention` | `720h` | 生产 ≥ `360h` | device |
| `purge.product.check_interval`、`device_wait_timeout` | `10m`、`24h` | ≥ 1 s | product |
| `purge.tenant.grace_period` | `720h` | 生产 ≥ `360h` | iam |
| `purge.tenant.backup_retention` | 无 | `features.tenant_purge` 打开时必填，生产 ≥ `24h` | iam |
| `purge.data.refresh_interval` | `30s` | 1 s～30 s | data |
| `purge.data.fence_delay`、`fence_drain` | `2m`、`60s` | 前者 ≥ 4 × `refresh_interval`，生产不低于默认值 | data |
| `purge.data.recheck_delay` | `25h` | 生产 ≥ `25h` | data |
| `purge.data.drop_rate` | 2000 张/秒 | 100～10000 | data |
| `purge.data.tombstone_retention` | `384h` | 生产 ≥ `384h` | data |
| `features.tenant_purge` | `false` | — | iam |

测试与本地环境改用下列取值，使一次注销在 3 分钟内走完，并能在注销前先看到设备批次进入复查：

| 配置 | 取值 |
|---|---|
| `purge.poll_interval` | 1 秒，设备与产品的扫描间隔随之为 6 秒 |
| `purge.device.min_age` | 1 秒 |
| `purge.tenant.grace_period` | 10 秒 |
| `purge.data.refresh_interval`、`fence_delay`、`fence_drain` | 1 秒、6 秒、5 秒 |
| `purge.data.recheck_delay` | 30 秒 |
| `purge.resend_min` | 5 秒 |

## 14. 容量

### 14.1 实测

环境为一次性容器：PostgreSQL 17.11（数据目录在内存，运行全部 10 个服务的真实迁移），TDengine 3.4.3.9 单节点 2 核 6 GB，SeaweedFS 4.52。

| 项目 | 结果 |
|---|---|
| 100 万行的 `command`，两个租户各半，删其中一个，每批 1000 行 | 500 批共 4.60 秒，最慢一批 21 毫秒，另一租户行数不变 |
| 250 万行的 `command`，目标租户只占 1.6% | 40 批共 3.2 秒，最慢一批 161 毫秒 |
| 按列类型给 234 张租户表各填两个租户一行，再以 purge 角色删其中一个 | 233 张删除成功，`product_key_route` 未删，符合保留要求。另一租户的行全部保留 |
| 删除 5 万张子表 | 3.86 秒，约 1.3 万张每秒。期间单批写入最长 0.40 秒，无删除时 0.20 秒 |
| 6 万张子表中按标签分页取 1000 个并删除，共 2 万张 | 20 轮 9.66 秒，含每轮启动命令行约 0.5 秒 |
| 按 500 个名称查 `ins_tables`（6 万张表） | 8 毫秒 |
| 对 2 万个不存在的名称执行 `DROP TABLE IF EXISTS` | 0.64 秒 |
| `DROP STABLE` | 0.23～0.44 秒，可重复执行 |
| `DROP STABLE` 后带标签写入 | 报 `Table does not exist`（0x80002603），不会重建 |
| 单独删子表后带标签写入 | 子表自动重建 |
| 删除后 `FLUSH`、`TRIM` | 磁盘占用不变。`COMPACT` 在社区版返回 0x8000010D |

### 14.2 推算

| 场景 | 推导 | 结果 |
|---|---|---|
| 一个设备批次的第一遍 | 等待 3 分钟。500 台 × 40 个名称分 22 次查询，约 0.3 秒。没有换过档位的设备最多 9 + 2 + 2 = 13 张，共 6500 张，按 2000 张每秒 | 约 3.1 分钟，删除本身约 3 秒 |
| 设备清理吞吐 | 8 个批次并行，每批从建立到放行下一批按 5 分钟计（等待 3 分钟、扫描 ≤ 1 分钟、执行与上报 ≤ 1 分钟） | 约 4.8 万台每小时，100 万台存量约 21 小时，另加最后一批的 25 小时 |
| 10 万台设备的租户 | 固定子表 7 类 + 跟踪 2 + 汇总 2 = 每台 11 张，共 110 万张 ÷ 2000 | 约 9.2 分钟。产品表随 `DROP STABLE`，每个不到 1 秒 |
| 同一租户的 PG 数据 | 假设最大一张表 1000 万行，即 1 万批。每批执行 10～160 毫秒加停顿 50 毫秒 | 约 10～35 分钟 |
| 租户注销总时长 | 上述并行，加 25 小时复查、阶段 2 与第二轮 | 约 26～28 小时，满足 7 天目标 |
| 清理记录 | 100 万台 = 2000 个批次，每批 7 个回执、每个 ≤ 4 KB | 约 56 MB，90 天后删除 |
| 数据库连接 | 11 个服务，仅 leader 使用，每个 2 条 | 22 条，经 PgBouncer |

以上未包含三副本复制与真实磁盘的影响，验收时按第 19 节在压测环境复测并回填。

## 15. 可靠性

单个参与方与并发故障见第 5.6 节，公共依赖不可用时：

| 依赖 | 不可用时 |
|---|---|
| 编排方 | 参与方无法核实新请求，消息退避重投。已核实的任务继续执行，回执退避重试。期间更换 leader 的，新 leader 等核实成功后再继续 |
| NATS | outbox 积压，恢复后发布。选主丢失时执行器停止，任务停在当前游标 |
| PostgreSQL 主从切换 | 能证明已确认的提交没有丢失时，当前批回滚或提交不明，恢复后从游标重做。不能证明时按第 12.4 节处理，作废本轮证明与写入进程登记，从新的首轮开始 |
| TDengine | 该步退避。与 data-writer 共用熔断状态，熔断打开时不发 DDL |
| 对象存储、Valkey | 该步退避，5 次后受阻告警 |

- 可用性目标不针对清理本身，它是后台任务。对外接口 `DeleteTenant` 沿用 iam 的 99.9%。
- SLO `purge-timeliness`：设备批次在 5 天内完成的比例 ≥ 99%，窗口 30 天。文件 `deploy/observability/slo/purge.yaml`。租户注销数量太少，不设比例目标，用告警保证。
- 恢复目标：清理状态随各服务的库一起恢复，之后按第 12.4 节重放。

## 16. 安全

### 16.1 威胁与对策

| 威胁 | 对策 |
|---|---|
| 伪造或重放 `purge_requested` | 参与方只信编排方数据库里的 `purge_run`。最坏结果是多一次查询 |
| 重放旧的 `device.deleted`、`product.deleted` | 没有服务据此执行不可逆清理。`device-dom-product` 收到后仍先向 product 核实 |
| 参与方被攻陷后代报其他服务完成 | 参与方名取自 mTLS 与令牌中的服务身份，只能写自己的回执 |
| 改写请求中的租户，诱导删除另一租户 | 删除范围来自 `purge_run`，事务内 `app.tenant_id` 取同一条记录，行级安全再挡一次 |
| purge 口令泄露 | 能删除各租户的行，但读不到业务内容，不能插入与修改。只在 leader 所在单元挂载，网络策略只允许连 PgBouncer |
| 误操作注销 | 必须先停用、etag 必填、必须写原因、冷静期 30 天可撤回、到期前 72 小时告警 |
| 平台管理员恶意注销 | 审计保留在 `audit_log` 并每小时封口，由平台审计员查看。`iam:tenant:delete` 只授予平台运营 |
| 前缀删除误伤 | 前缀函数拒绝空值与全零 UUID，服务身份只能访问自己模块的键 |
| 清理编排方自己的平台租户 | iam 拒绝注销平台租户，`pkg/purge` 创建任务时再次拒绝平台租户 ID |
| 借清理隐藏行为 | 审计日志、登录日志、摘要均不在清理范围，purge 角色对它们没有任何权限 |

### 16.2 权限

| 权限码 | 主体 | 预置角色 |
|---|---|---|
| `iam:tenant:delete`、`iam:tenant:undelete` | 平台 USER | 平台运营（`platform_operator`） |
| `iam:tenantPurge:read` | 平台 USER | 平台运营（`platform_operator`）、平台审计员（`platform_auditor`） |
| `<svc>:purge:resolve`、`<svc>:purge:report`、`device:deviceTarget:list` | SERVICE | 白名单，见第 4.3 节 |

### 16.3 凭据与身份

- 11 个 `<svc>_purge` 账号由 `iotctl pg init` 与本地初始化脚本创建，每个独立口令，经 Secret 文件注入，加入 PgBouncer 用户清单。
- 对象存储身份在自己前缀上增加 `List`。SeaweedFS 用 `List:<bucket>/<前缀>` 形式限定，没有该动作时返回 403（已实测）。`iot-data-writer` 目前只读 `iot-exports/{t}/data/rollup/*`，改为对 `iot-exports/{t}/data/*` 有读写与列举权限。`iot-iam` 在 `iot-archive` 的 `{t}/iam/` 前缀上读写与列举，恢复后靠它核对证明。共用身份 `iot-app` 不能访问 `iot-archive`，否则其他服务可以改写清除证明，权限的回收归 [IAM](p4-iam.md) 的 IA-05。
- 内部调用：参与方到第 4.3 节对应编排方的 gRPC 调用逐条登记到内部调用方清单与网络策略。scheduler 现在没有任何出向业务调用，需要新增 SERVICE 主体的签名密钥、iam 客户端与对应的网络策略。
- NATS：各服务账号增加自己的 `<svc>-dom-purge` 拉取与确认、`dlq.<svc>.<svc>-dom-purge` 发布、`KV_iot_leader` 中 `purge.<svc>` 键。三个编排方增加对应 subject 的发布权。data-api 的重放权显式排除三个 `purge_requested`。
- 日志记录 `purge_id`、步骤、表名与计数，不记录设备名、键名列表与租户名称。

## 17. 监控告警

### 17.1 指标

| 指标 | 类型与标签 | 说明 |
|---|---|---|
| `iot_purge_runs` | Gauge，`scope`、`state` | 编排侧各状态数量，取自数据库 |
| `iot_purge_oldest_run_seconds` | Gauge，`scope` | 已开始、未完成的清理中最长的已用时间，从 `started_at` 起算。不用删除时间，否则存量补清与重新清理会立即被判为超时 |
| `iot_purge_oldest_receipt_seconds` | Gauge，`scope`、`participant`、`state` | 只看 `running` 的清理中当前轮次、当前阶段的未完成回执，取其中最久没有上报的时间，从最近一次上报或 `stage_started_at` 起算 |
| `iot_purge_completed_total` | Counter，`scope`、`within_target` | 完成数，SLO 数据源。是否按时同样从 `started_at` 起算 |
| `iot_purge_jobs` | Gauge，`scope`、`state` | 参与侧任务数 |
| `iot_purge_blocked` | Gauge，`scope`、`reason` | 受阻任务数 |
| `iot_purge_deleted_total` | Counter，`store` | 删除的行、表、键、对象数 |
| `iot_purge_step_duration_seconds` | Histogram，`scope`、`step` | 单步耗时，桶 1 秒～24 小时 |
| `iot_purge_unverified_total` | Counter，`reason` | 核实不通过的请求 |
| `iot_device_purge_pending`、`iot_product_purge_pending` | Gauge | 已软删除、尚未建立清理的数量 |
| `iot_data_tombstones` | Gauge，`kind` | 内存中的墓碑数 |
| `iot_data_tombstone_refresh_timestamp_seconds` | Gauge | 最近一次成功刷新 |
| `iot_data_tombstone_skipped_total` | Counter，`entry` | 各写入口被拦截的数量 |
| `iot_iam_tenant_deletions` | Gauge，`state` | 注销申请数 |
| `iot_iam_tenant_purge_due_timestamp_seconds` | Gauge | 最早一个冷静期的到期时间 |

`participant` 最多 11 个值，`reason` 为代码中的固定集合，不含租户与设备（OBS-11）。

### 17.2 告警

规则文件 `deploy/observability/prometheus/rules/purge.rules.yaml`，runbook 在 `docs/ops/runbooks/purge/`。

| 告警 | 条件 | 级别 | runbook |
|---|---|---|---|
| `IotPurgeParticipantSilent` | 当前阶段的未完成回执超过 2 小时没有上报，持续 10 分钟 | warning | `iot-purge-participant-silent.md` |
| `IotPurgeBlocked` | `iot_purge_blocked > 0` 持续 15 分钟 | warning | `iot-purge-blocked.md`，按原因分节 |
| `IotPurgeOverdue` | 设备或产品清理超过 5 天，或租户清除超过 3 天 | warning | `iot-purge-overdue.md` |
| `IotTenantPurgeStuck` | 租户清除超过 7 天 | critical | `iot-tenant-purge-stuck.md`，含 `resume` 的使用条件 |
| `IotPurgeUnverifiedRequest` | 5 分钟内 `iot_purge_unverified_total` 增加 | warning，`team: security` | `iot-purge-unverified-request.md` |
| `IotProductPurgeSuspended` | 产品清理因设备数不为零挂起 | warning | `iot-product-purge-suspended.md` |
| `IotTenantPurgeImminent` | 冷静期 72 小时内到期 | info | `iot-tenant-purge-imminent.md`，含 SINK 路由移出步骤 |
| `IotDataTombstoneStale` | 墓碑超过 90 秒没有刷新，持续 2 分钟 | warning | `iot-data-tombstone-stale.md` |
| `IotDevicePurgeBacklog` | 待清理设备连续 24 小时高于 1 万且不下降 | warning | `iot-device-purge-backlog.md` |

看板 `deploy/observability/grafana/dashboards/iot-purge.json`：进行中的清理与阶段、按参与方的回执时长、删除速率、墓碑与拦截量、冷静期列表的到期时间分布。

## 18. 发布与回滚

1. **角色与迁移**：各环境执行 `iotctl pg init` 建立 purge 账号，滚动各服务（`purge.enabled=false`）。迁移只加列、加表、放宽约束，旧版本可以运行。
2. **读者先行**：先部署识别零删除证明位的 iam。确认全部 data 单元运行新版本，旧进程已隔离且旧写已排空，新 writer 均已登记。路由对账跳过已清除租户、`persistEvents` 的新条件必须先于任何清理生效。旧参与方不提供证明位，全部参与方升级前禁止开放注销。
3. **参与方开启**：11 个服务设 `purge.enabled=true`，确认全部 `<svc>-dom-purge` durable 存在且没有积压。此时编排方循环也随之启动，所以 device 与 product 放在最后开启。
4. **灰度设备清理**：device 先设 `max_active_batches=1`，观察一天，用残留核对工具抽查 100 台，再恢复默认值消化存量。
5. **开放注销**：在预发布环境完整走一次租户注销并核对残留为零后，设 `backup_retention` 与 `features.tenant_purge=true`。

**回滚**：把 `purge.enabled` 改回 `false` 并重启，正在执行的停在当前游标，已删除的数据不可恢复。需要回退 iam 镜像时，必须没有处于三种新状态的租户，因为旧版本不能识别新状态与零删除回执。存在这样的租户时只能前滚修复。

停止 device、product、iam 新建清理，data 保持开启直到本地任务全部完成。即使清理已停，墓碑加载、登记与拦截仍须运行，尚有未到期墓碑时不能回退到不支持屏障的 data 版本。旧版本的路由对账会把已注销租户的 `tenant_storage` 行写回来，重新升级后执行 `iam purge reopen --since <首个注销开始清除之前的时刻> --participant data` 清掉。取完成时刻会漏掉 data 已做完、整体仍在进行的注销。

## 19. 测试

### 19.1 清单与库结构

`pkg/purge/purgetest` 提供 `AssertManifest(t, db, manifest)`，每个有库的服务在集成测试中调用一次。步骤：

1. 在 testcontainers 的 PostgreSQL 中运行本服务的真实迁移，包括末尾的授权同步。
2. 从 `information_schema.tables` 与 `information_schema.columns` 读取 `public` 下的全部表和列，用 `pg_catalog.pg_inherits` 去掉分区子表。
3. 与 `manifest.yaml` 双向比较。库里有而清单没有、清单有而库里没有，都失败，并打印表名与列名。
4. 清单中的租户列、设备列、产品列必须真实存在且类型为 `uuid`。`key` 必须与真实主键逐列相同，首列为 `uuid`，分区表的第二列等于分区键。带 `tenant_id` 的表处置不能写 `none` 而没有理由。
5. 权限：处置为 `delete` 的表，purge 角色有 `DELETE` 与声明列的 `SELECT`；其他表没有 `DELETE`；任何表都没有 `INSERT`、`UPDATE`、`TRUNCATE`。
6. 行为：在一次性库中去掉 CHECK 约束，按列类型给处置不是 `none` 的每张租户表填入租户 A、B 各一行，执行租户 A 的通用删除。处置为 `delete` 的表中 A 的行必须为零，B 的行一行不少。这一步能发现缺少删除策略的表。

`none` 的归类是否正确，由残留核对工具在 e2e 中断言：这些表里不应有该租户的行。

data 另核对两份清单：`services/data/internal/data/tdengine/write.go` 的子表前缀表与清单的 `tdengine` 段一致；`fixedTargets()` 返回的每张超级表都在清单中。

### 19.2 用例

| 层次 | 用例 |
|---|---|
| 单元 | 四个状态机的全部迁移与非法迁移，回执从 `blocked` 直接完成、完成后不变；恢复与重新打开后从新的首轮数轮次；重发间隔；回执校验（错误参与方、错误轮次、`COMPLETED` 带剩余）；失联只计当前阶段，阶段 1 等待 3 小时时后续阶段不告警；清单解析（未知处置、缺理由、重复表名）；前缀函数拒绝空租户 |
| 集成，`pkg/purge` | 同一事件投递两次；两轮事件乱序；在每个提交点后终止执行器再继续；双执行器并发，`revision` 冲突；回执响应丢失后重报；编排方轮次大于与小于本地轮次；`PURGE_NOT_FOUND` 不建任务 |
| 集成，零删除证据 | 首次登记提交失败不删，提交响应丢失先读回。第二轮删除后丢计数，重启上报下限为 0 仍须进入第三轮。第三轮再丢计数或旧回执无证明位则挂起，恢复后从首轮开始。并发冻结回执与首次登记只有一方成功 |
| 集成，跨轮删除 | 暂停前任的对象删除请求，接管者重删并核零，仍不得完成本轮。旧请求在发送前或发出后退出，须自动确认不再生效或已完成才能推进。轮间重写同键，第二轮必须删到该对象，第三轮才可签发 |
| 集成，排空 | 留一个 writer 25 小时不刷新，另一个完成加载，不得通过屏障。旧快照晚于新快照返回、在途写超时后落盘、实例退出后同名重启、登记与屏障并发。逐个核实旧写实际结果和退役证据，确认后重放旧事件，子表仍不存在 |
| 集成，scheduler | PG4-09 预置仍在受理窗口内的登记回执。让登记事务在清理前开始、清理开始后才提交，分别在回执过期前和清理完成后重试原意图及旧入口登记。核对在途事务结束和回执过期前均不能核零，清理后没有重新创建的定时器、回执或新补投，同一调用方在另一租户的登记仍有效 |
| 集成，恢复备份 | 参与方库、编排方库、时序库、对象存储各恢复到清理前的快照，再执行第 12.4 节的命令，残留为零。`reopen` 选中已完成与执行中的清理，沿用其他参与方已完成的回执，重复执行后仍从首轮重做。第二轮登记许可并删完外部存储、尚未上报时丢失这些提交，`reopen` 也要选中它，不能凭恢复后的空结果签发证明。编排方没有该清理或处于较早阶段时，参与方换 leader 后停止删除。核零 10 分钟后才能上报的任务重新核零。`reconcile` 后没有证明的冷静期租户 `purge_time` 推后，撤回后能正常启用，有证明的重新清除且原证明对象不变 |
| 集成，data | 墓碑生效前写入、生效后拦截；生效后重投旧消息，复查把重建的子表删掉；伪造 `tsl.published` 不重建已删产品的超级表；换过档位的租户四个库都清空；`WriteRollup` 批次中混有已删设备；重放期间开启墓碑；租户路由移除后重投旧消息不会反复重投；墓碑过期后副本不再拦截，过期前后再次清理都能在 30 秒内重新拦截；登记已删除而产品超级表仍在时，租户级重新清理能删掉它们，包括没有子表的空表，同时发布物模型的其他产品不受影响；以 `data_writer_app` 取消排队与运行中的导出、停用策略，用量计数归零；周期计划在计划行删除之前已在 scheduler 停用，没有死信；产品级汇总删除中途崩溃后名册不遗留；删除设备后巡检不报 `batch`，真实缺行仍报 |
| 集成，其他 | product 退还用量后崩溃、重新打开后重做、重新打开后先得到 `WAITING` 再进入阶段 2，都只退一次；alarm 关闭不发恢复通知，关闭的告警 180 天后能被到期清理删除；rule 有未决动作时等待；device 等文件清理期间不计失败；command 指令转失败后定时器到期无副作用；ota 在租户清理后收到 `dom.command.job.changed` 不建行，产品清理在每个提交点崩溃后用量只退一次，期间用未过期的上传地址重写对象后仍无残留；对象批量删除响应 200 但含错误项 |
| 安全 | 以 purge 角色读业务列、更新、跨租户删除均失败；伪造 `purge_id` 与租户头；重放死信中的 `purge_requested` 被拒绝；普通租户管理员调用 `DeleteTenant` 返回 403 |
| 故障注入 | 清理期间重启 PostgreSQL 主库、TDengine 节点、对象存储、编排方；`kill -9` 执行器 20 次 |
| e2e | 建租户，写入两级产品、100 台设备、规则、告警、通知、升级包、文件、任务，停用、注销、等待完成，运行残留核对；冷静期内撤回后重新启用并能正常上报；清除开始后撤回失败 |
| 压测环境 | 10 万台设备的租户注销；1 万台设备批次在 1 倍数据面负载下执行，记录写入 P99、删除速率与连接占用 |

### 19.3 残留核对工具

`test/internal/p4check/residual`。输入一个租户、产品或一组设备 ID，读取各服务的 `manifest.yaml`（按仓库路径读文件，不引用服务的内部包），以及同目录的 `stateless.yaml`。后者用同一格式登记没有数据库的 connector、processor、apigw 的 Valkey 键，处置只有 `expires` 与 `retained`，内容与附录 B.3 一致。它用测试环境的管理账号扫描：

- 每个库的全部带租户列的表，逐表计数。
- TDengine 全部库的 `ins_tags`，按租户标签与子表名计数，并核对产品超级表不存在。
- Valkey 用管理账号 `SCAN` 含该租户或设备 ID 的键，并读取登记的三个哈希中的字段名（`iot:proc:scriptctl`、`iot:node:tenants`、`iot:apigw:tenant:states`）。
- 对象存储全部 bucket 中以该租户 ID 开头的键。
- 全部流的 subject 配置中是否仍含该租户。

输出表格，每行一个存储对象、行数、登记的处置。处置为到期的键另列剩余时间。以下情况返回失败：处置为删除而行数非零，两类登记文件之外的对象，处置为到期的键剩余时间超过登记的期限或没有过期时间。`iot:proc:scriptctl` 的字段没有各自的过期时间，只列出，由第 7.4 节的核对在 1 小时内清除。它是 e2e 的断言，也是发布第 4、5 步的核对手段。它不进入生产镜像，因为需要管理账号。

## 20. 实施任务

```mermaid
gantt
  title 清理专题的依赖顺序
  dateFormat YYYY-MM-DD
  axisFormat %m-%d
  section 基础
  契约与 proto            :a1, 2027-01-04, 2d
  参与侧库                :a2, after a1, 5d
  编排侧库                :a3, after a1, 4d
  角色与授权              :a4, after a1, 2d
  对象存储删除            :a5, after a1, 2d
  section 参与方
  清单与授权测试          :b1, after a2, 4d
  data 墓碑与清理         :b2, after b1, 6d
  其余参与方              :b3, after b1, 5d
  section 编排方
  device 与 product       :c1, after b2 b3, 4d
  iam 注销                :c2, after c1, 5d
  section 交付
  核对工具与 e2e          :d1, after c2, 3d
  观测与运行手册          :d2, after c1, 3d
  压测与恢复演练          :d3, after d1, 3d
```

图中日期只表示先后，不是承诺的工期。批次见[阶段总览](p4.md#51-批次)第 5.1 节。

每个服务的 `<svc>-dom-purge` 登记（五处，见[共享契约](p4-contracts.md)第 7.3 节）、`purge.<svc>` 选主键、NATS 授权、到编排方的调用方向与验签公钥，随实现该服务清理的任务一起提交，不留给后续的部署任务：data 随 PG4-08，command、alarm、rule、notify、scheduler 随 PG4-09，device、product、iam 随 PG4-10～12，pki 随 CR-12，ota 随 OT-11。

| 编号 | 内容 | 依赖 | 验收 |
|---|---|---|---|
| PG4-01 | 契约：`common/v1/purge.proto`、三个编排方的内部方法、`ListTenantDeviceIds`、租户新方法与状态、错误枚举、三个事件。`events.proto` 旧删除事件的注释 | 无 | `buf lint`、`buf breaking` 通过，权限码登记测试通过 |
| PG4-02 | `pkg/purge` 参与侧：表模板、消费者、执行器、PG 通用删除、`SyncGrants`、`purgetest`、逐批删除许可和零删除回执 | PG4-01、第 10.2 节的回执扩展 | 第 19.2 节中 `pkg/purge` 的集成用例全部通过，覆盖率 ≥ 80% |
| PG4-03 | `pkg/purge` 编排侧：表模板、循环、两个内部方法、`reopen`、整轮零删除证据 | PG4-01、第 10.2 节的回执扩展 | 重发、推进、多轮、乱序回执用例通过，`reopen` 选中已完成与执行中的清理且可重复执行 |
| PG4-04 | `<svc>_purge` 账号：`iotctl pg init`、本地初始化脚本、Compose 与 Helm 的 Secret、PgBouncer 用户、超时 | PG4-01 | 新旧环境重复执行结果相同，缺少口令时拒绝启动 |
| PG4-05 | 11 个服务的 `manifest.yaml`、`AssertManifest` 用例、`notify_intake_repair` 删除策略、rule 的四个索引。此后新建的表由建表的任务在同一次提交中登记 | PG4-02、PG4-04 | 任意新建一张未登记的表，对应服务测试失败 |
| PG4-06 | `pkg/oss` 的列举、批量删除、中止上传，既有身份 `iot-device`、`iot-alarm`、`iot-data-api` 的 `List` 权限，`iot-data-writer` 扩大到 `data/`。新身份的列举权限随建立它们的任务提交 | 无 | 越权前缀返回 403，批量删除含错误项时返回失败，25 小时前未完成的分片被中止 |
| PG4-07 | data 墓碑表、实例登记、排空确认、内存副本与第 6.2 节全部接入点，`tenant_storage` 等四张表的限制策略 | PG4-05 | 第 19.2 节 data 用例通过。无墓碑时写入吞吐与基线相差 ≤ 1% |
| PG4-08 | data 参与方：`pkg/tdx` 三个新方法、分级删除、限速、复查，停任务的授权与导出终态钩子（第 9.5 节），每日巡检扣除已删设备 | PG4-07，[数据面](p4-dataplane.md)的 DP-8 | 换过档位的租户四个库清空，登记缺失的产品表也能删掉，删除速率不超过配置，停任务没有权限错误，删除设备后巡检不误报 |
| PG4-09 | command、alarm、rule、notify、scheduler 的特有步骤，processor 的脚本控制表核对，scheduler 到 iam 的调用身份与网络策略。pki 由[设备凭据](p4-credentials.md)的 CR-12、ota 由 [OTA](ota.md) 的 OT-11 按第 7 节实现 | PG4-05、PG4-06，以及各专题的新表 | 第 7 节各表的完成条件逐项有用例 |
| PG4-10 | device 编排设备批次、自身参与、30 天后删行、`ListTenantDeviceIds` | PG4-03、PG4-08、PG4-09、CR-12、OT-11 | 预置 1 万台 P1～P3 软删除设备，全部走完，积压归零 |
| PG4-11 | product 编排、自身参与产品级与租户级清理、退还用量、清空密钥 | PG4-03、PG4-10，它提供 device 的产品级参与 | 仍有设备时挂起并告警，归零后自动完成，用量只退一次 |
| PG4-12 | iam：租户状态、三个北向方法、两轮清理、证明、`reconcile`，第 7.5 节的循环跳过条件 | PG4-03、PG4-09、PG4-10、PG4-11 | 状态与错误矩阵逐格有用例，撤回与到期并发只有一方成功，`reconcile` 后没有证明的租户不会被旧的到期时间清除 |
| PG4-13 | 残留核对工具与 `stateless.yaml`，e2e 收尾改用注销，移除「停用租户」的过渡做法 | PG4-12 | 每次 e2e 运行后残留为空，TEST-40 偏差登记关闭 |
| PG4-14 | 指标、告警、SLO、看板、`docs/ops/runbooks/purge/` 下九份手册 | PG4-10 | 每条告警有 `promtool` 用例与 runbook 链接 |
| PG4-15 | 规范修订：PG-03 角色表增加 `<svc>_purge`，PG-21 例外增加 `purge_run`、`purge_receipt`、`purge_job`，PG-27 清单增加 `data_tombstone`、`tenant_deletion`，并注明第 5.4 节的四张平台级表启用限制策略，PG-42 超时表增加 `<svc>_purge`，PG-28 登记 `purge.device`、`purge.product`；TD-60 改为引用本文并删去「专属库直接 `DROP DATABASE`」；消息规范登记 durable、ce-type 与授权；TEST-40 注明缩短冷静期的配置；观测规范登记指标与告警 | PG4-01 | `make docs-lint` 通过，规范与代码中的名称一致 |
| PG4-16 | 压测与故障演练：10 万台租户注销、存量补清速率、第 12.4 节三种恢复 | PG4-13、PG4-14 | 满足第 2 节 G5、G7、G8，结果写入[验收](p4-acceptance.md)证据 |

## 21. 开放问题与已知限制

| 编号 | 内容 | 处理 |
|---|---|---|
| 1 | 冷静期 30 天、生产下限 15 天 | 已定，契约 Q6 |
| 2 | 证明只承诺在线系统的逻辑清除 | 范围已定，契约 Q7。对外文案在生产打开 `features.tenant_purge` 之前须经法务审核 |
| 3 | 汇总库 `KEEP` 为 3650 天，社区版不能主动压实，已删设备的汇总数据可能在数据文件中残留约 10 年零 3 个月。文件不能经任何查询接口读到，只有拿到磁盘的人才能解析 | 证明如实写明。可行的缩短办法是缩短汇总库保留期或重建该库，都影响现有功能，不在 P4 处理 |
| 4 | 备份保留期由部署决定，平台无法核实 | `backup_retention` 由部署方对真实性负责。P5 建立平台备份后改为读取备份配置 |
| 5 | 恢复 device 或 product 自己的库后，恢复点之后的删除操作要按审计日志重做 | 写入恢复手册，P5 灾备演练覆盖 |
| 6 | 规则执行摘要在设备、产品级清理后仍含已删设备的执行记录，最长 400 天 | 一张子表混有多台设备，不能按设备删除。访问受规则与设备数据范围双重控制 |
| 7 | 删除速率、写入影响只在单节点小数据量下测过 | PG4-16 复测，超过 G7 门槛时下调 `drop_rate` |

## 22. 评审记录

| 日期 | 评审人 | 结论与修改 |
|---|---|---|
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过。归档改为 1 年，见 [0269](../0269-p4-design-decisions.md) |

## 附录 A 清单文件格式

文件为 `services/<svc>/internal/data/purge/manifest.yaml`，用 `go:embed` 编进二进制。它放在服务内，使新建表的提交与登记处置的提交是同一个。

```yaml
service: command
tables:
  - name: command
    key: [id, created_at]        # 缺省为 [id]
    tenant: delete
    device: {action: custom, reason: 未发送的转失败，其余随分区到期}
    device_column: device_id
    product: {action: expires, retention: 720h, reason: 随分区到期}
  - name: command_resend_cursor
    tenant: delete
    device: delete
    device_column: device_id
  - name: command_request
    tenant: delete
    device: {action: expires, retention: 24h, reason: 幂等记录}
  - name: mq_outbox
    tenant: {action: expires, retention: 24h, reason: 已发布事件的保留期}
  - name: mq_inbox
    tenant: {action: none, reason: 没有租户列}
objects:
  - {bucket: iot-exports, module: command}
valkey:
  - {pattern: "iot:cq:<t32>:{<d32>}", tenant: delete, device: delete}
```

| 字段 | 规则 |
|---|---|
| `tenant`、`product`、`device` | 处置，可写成一个词或带 `reason`、`retention` 的对象。省略 `product`、`device` 表示该级不涉及 |
| `delete` | 执行器通用删除，并授予 purge 角色 `DELETE` |
| `custom` | 由服务代码处理，核零条件由代码提供。需要删行时另写 `purge_delete: true` 以取得授权 |
| `expires` | 沿用既有保留期，必须写 `retention` 与 `reason`，进入证明 |
| `retained` | 依法或依设计保留，必须写 `reason`，`retention` 可为 `forever` |
| `anonymize` | 保留行，由服务代码清空指定列 |
| `none` | 不含租户数据，必须写 `reason`。有租户列时测试与核对工具断言该租户行数为零 |
| `tenant_column` | 缺省 `tenant_id`。四张平台级表写真实列名 |
| `tdengine` | 仅 data，列出超级表、子表前缀、所在库与三级处置 |
| `valkey` | 键模式与各级处置。`expires` 同样必须写 `retention`，残留核对工具据此判断剩余时间是否超期 |

校验在解析时完成：未知字段、未知处置、缺少必填项、重复表名都返回错误，服务拒绝启动。

## 附录 B 数据清单

基线清单来自 10 个服务真实迁移后的库结构，共 245 张（236 张业务表、4 张长任务表、5 张 `iam` 之外的数据密钥表），另加每库 3 张框架表。下表另列 [0304](../0304-counterexample-followup.md) 新增的 scheduler 登记回执。标注「新」的是 P4 新表，以对应专题定稿为准。

### B.1 PostgreSQL

ADR-0069 所需的 `data_tombstone_clock` 和 `data_writer_fence` 为 data 平台级表，处置均为 `none`，由第 9.5 节的登记和清理协议维护。

[遥测日志](telemetry-log.md)的平台级表处置均为 `none`。`iot_data` 与 `iot_rule` 都有的 `telemetry_reader` 与 `telemetry_member` 不含租户标识。只在 `iot_data` 的 `telemetry_open` 含租户 ID，未决由附录 B.5 的证明确认不再涉及该租户，已关闭的标记 1 天后删除，早于租户级末遍。

**租户级**

| 服务 | 删除 | 保留、到期或不涉及 |
|---|---|---|
| iam | `app`、`app_access_key`、`department`、`iam_user`、`role`、`role_binding`、`role_department`、`role_permission`、`security_sample`、`session`、`tenant_setting`、`tenant_data_key`。新：`user_mfa`、`user_identity`、`identity_provider`、`resource_grant`、`iam_task`、`user_import_row` | `tenant` 去标识。`audit_log`、`login_log`、新 `log_seal`、`log_archive` 按第 12.1 节保留到期。新 `tenant_deletion` 永久保留。平台级新表 `seal_manifest`、`platform_stat` 不涉及 |
| product | `product`、`product_script_draft`、`product_script_version`、`product_tenant_usage`、`product_topic_class`、`product_tsl_draft`、`product_tsl_ledger`、`product_tsl_version`、`tenant_data_key` | `product_key_route` 永久保留。`product_category` 平台级 |
| device | `device`、`device_connectivity`、`device_group`、`device_group_member`、`device_import_row`、`device_product_state`、`device_scope_change`、`device_scope_clock`、`device_security_source`、`device_security_window`、`device_task`、`device_tenant_usage`、`security_sample`、`tenant_data_key`。新：`device_shadow`、`device_shadow_write`、`product_config`、`device_file`、`device_notice`、`device_product_usage`、`device_registration_window`、`device_registration_source` | — |
| pki | `device_certificate`、`pki_request`、`security_sample`。新：`tenant_ca`、`tenant_ca_product`、`tenant_ca_revoked_serial`、`pki_tenant_usage` | `pki_ca` 平台级 |
| command | `broadcast`、`command`、`command_request`、`command_resend_cursor`、`command_rule_action`、`command_timer_intent`、`script_circuit_override`。新：`job_execution`、`job_progress`、`job_target_upload`、`job` | — |
| scheduler | `cron_capacity`、`cron_cursor`、`cron_occurrence`、`cron_request`、`cron_schedule`、`timer`、`timer_receipt` | `cron_inspection_progress` 只有平台租户的行 |
| data | `coverage_gap`、`data_coverage`、`data_export_spec`、`data_model_boundary`、`data_prefix_checkpoint`、`data_replay_witness`、`data_request`、`data_retired_prefix`、`data_task`、`data_tenant_usage`、`rollup_batch`、`rollup_occurrence`、`rollup_policy`、`rollup_roster_page`、`rollup_schedule`、`rollup_window`、`rule_aggregate_batch`、`rule_aggregate_read`、`schema_request`、`status_prefix`、`super_table`、`tenant_storage`。新：`data_dashboard`、`usage_near_limit` | 只有平台租户的行：`data_archive_guard`、`data_dlq_replay_fence`、`data_orphan_check`。平台级：`ingest_bitmap`、`ingest_checkpoint`、`ingest_health`、`ingest_plan_gc`、`ingest_progress`、`ingest_recovery_audit`、`ingest_retired_epoch`、新 `usage_sampling`。新 `data_tombstone` 在清理完成 16 天后到期 |
| rule | `rule_action`、`rule_action_scope`、`rule_aggregate_batch`、`rule_aggregate_read`、`rule_aggregate_result`、`rule_alarm_change`、`rule_alarm_progress`、`rule_alarm_signal`、`rule_archive_gap`、`rule_archive_pending`、`rule_binding`、`rule_binding_revision`、`rule_branch`、`rule_catalog`、`rule_command_fact`、`rule_command_terminal`、`rule_cron`、`rule_cron_hint`、`rule_cron_spec`、`rule_definition`、`rule_delivery`、`rule_delivery_attempt`、`rule_delivery_closure`、`rule_device_gap`、`rule_diagnostic`、`rule_diagnostic_event`、`rule_execution`、`rule_execution_log`、`rule_feedback`、`rule_grant`、`rule_group_cursor`、`rule_group_member`、`rule_guard`、`rule_input`、`rule_inspection`、`rule_notification`、`rule_occurrence`、`rule_override`、`rule_path`、`rule_quota`、`rule_reference`、`rule_release`、`rule_release_item`、`rule_replay`、`rule_replica`、`rule_request`、`rule_scope`、`rule_script`、`rule_signal_cursor`、`rule_signal_fence`、`rule_signal_head`、`rule_sink`、`rule_sink_budget`、`rule_sink_credential`、`rule_sink_dispatch`、`rule_sink_request`、`rule_sink_route`、`rule_sink_runtime`、`rule_sink_test`、`rule_sink_version`、`rule_source_progress`、`rule_stage`、`rule_state`、`rule_state_head`、`rule_sub_budget`、`rule_sub_dispatch`、`rule_sub_entry`、`rule_sub_gap`、`rule_sub_head`、`rule_sub_lease`、`rule_sub_request`、`rule_sub_slot`、`rule_sub_ticket`、`rule_subscription`、`rule_subscription_group`、`rule_task`、`rule_timer_intent`、`rule_version`、`rule_wait`、`rule_webhook_input`、`tenant_data_key` | — |
| alarm | `alarm_bucket`、`alarm_candidate`、`alarm_change_counter`、`alarm_cursor`、`alarm_definition_part`、`alarm_export_row`、`alarm_export_spec`、`alarm_inhibition`、`alarm_inspection`、`alarm_instance`、`alarm_instance_change`、`alarm_key`、`alarm_notification`、`alarm_occurrence`、`alarm_on_call_group`、`alarm_override`、`alarm_policy`、`alarm_policy_revision`、`alarm_record`、`alarm_replay`、`alarm_request`、`alarm_schedule`、`alarm_signal`、`alarm_signal_fence`、`alarm_silence`、`alarm_silence_target`、`alarm_task`、`alarm_template`、`alarm_template_revision`、`alarm_timer`、`alarm_usage`、`alarm_work`、`tenant_data_key` | — |
| notify | `announcement`、`announcement_read`、`announcement_target`、`channel_secret`、`channel_test`、`inbox_identity`、`inbox_message`、`notification`、`notification_delivery`、`notification_identity`、`notification_intake`、`notify_attempt`、`notify_attempt_key`、`notify_batch`、`notify_binding`、`notify_budget`、`notify_check`、`notify_circuit`、`notify_control`、`notify_denial`、`notify_denial_source`、`notify_dispatch`、`notify_dispatch_due`、`notify_dispatch_work`、`notify_due`、`notify_grant`、`notify_inbox_budget`、`notify_intake_repair`、`notify_issue`、`notify_preference`、`notify_receipt`、`notify_receipt_key`、`notify_request`、`notify_resource`、`notify_revision`、`notify_selector`、`notify_slot`、`notify_target_key`、`notify_verification`、`notify_work`、`tenant_data_key` | `notify_privacy` 只有平台租户的行 |
| ota | 新：`ota_package`、`ota_job`、`ota_device_module`、`ota_task`、`ota_tenant_usage` | — |
| 每个库 | — | `mq_outbox` 7 天到期（command 24 小时）。`mq_inbox`、`goose_db_version` 没有租户列。新 `purge_job`，以及编排方的 `purge_run`、`purge_receipt`，完成 90 天到期。租户注销时，该租户的设备级与产品级记录提前删除 |

**设备级**

| 服务 | 按设备删除 | 改状态 | 随保留期到期 |
|---|---|---|---|
| device | `device_shadow`、`device_shadow_write`、`device_notice`、`device_connectivity`、`device_group_member`。`device` 行在完成 30 天后删 | `device_file` 转删除中，由文件清理任务删行 | `device_scope_change` 7 天，规则追赶范围变化需要它。`device_import_row` 随导入任务 |
| command | `command_resend_cursor` | `command`、`command_timer_intent`、`job_execution` | `command` 保留 30 天并按月分区删除，最长 61 天，`command_request` 24 小时，`command_rule_action` 30 天，`job_execution` 随任务 90 天 |
| data | `status_prefix`、`coverage_gap` | — | `rollup_batch`、`rollup_roster_page`、`rule_aggregate_batch`、`data_retired_prefix`，按 [P3 数据设计](p3-data.md)的保留期，不含业务值。`data_task`、`data_export_spec` 随导出任务 |
| alarm | — | `alarm_instance`（关闭并清除复核标记）、`alarm_key`、`alarm_timer` | `alarm_instance`、`alarm_record` 等 180 天。`alarm_override`、`alarm_silence_target`、`alarm_inhibition` 是用户配置，保留到用户修改 |
| rule | `rule_stage`、`rule_state_head`、`rule_state`、`rule_guard`、`rule_signal_cursor`、`rule_device_gap` | `rule_wait`、`rule_timer_intent`、`rule_diagnostic` | `rule_scope`、`rule_input`、`rule_path`、`rule_execution`、`rule_action_scope`、`rule_aggregate_result`、`rule_command_fact`、`rule_signal_fence`、`rule_override`，按 [P3 规则设计](rule.md)的保留期 |
| pki | — | `device_certificate` 吊销 | `device_certificate` 到期后 180 天，证书的 `security_sample` 随证书一起删除，`pki_request` 24 小时 |
| ota | `ota_device_module` | — | `ota_job` 结束后 30 天，不含设备 |
| notify | — | — | `notify_work`、`notify_issue`、`notify_dispatch`，按 [notify 设计](notify.md)的保留期 |

**产品级**

| 服务 | 按产品删除 | 改状态或特殊处理 | 保留或到期 |
|---|---|---|---|
| product | `product_tsl_draft`、`product_tsl_version`、`product_tsl_ledger`、`product_topic_class`、`product_script_draft`、`product_script_version` | `product` 清空密钥，`product_tenant_usage` 退还 | `product` 行到租户注销，`product_key_route` 永久 |
| device | `device_registration_source`、`device_product_usage` | `product_config` 转删除中 | `device_product_state` 到租户注销 |
| data | `super_table`、`schema_request`、`data_coverage`、`coverage_gap`、`data_model_boundary`、`status_prefix` | `rollup_policy`、`rollup_batch`、`rollup_window`、`rollup_roster_page` 按第 6.4 节的顺序删除，名册按策略 ID 删 | — |
| command | `script_circuit_override` | — | `broadcast`、`command` 30 天，按月分区删除，`job` 结束后 90 天 |
| pki | — | `tenant_ca_product` 删除并发布变更 | — |
| ota | `ota_device_module` | `ota_package` 先软删除并退还 `ota_tenant_usage`，删除对象后再与它的 `ota_job` 同事务删行 | — |

### B.2 TDengine

| 超级表（子表前缀） | 库 | 设备 | 产品 | 租户 |
|---|---|---|---|---|
| `prop_{pid}`（`p_`）、`rprop_{pid}`（`rp_`） | `iot_d30`、`iot_d90`、`iot_d365`、`iot_d1095` | 删子表 | 删超级表 | 删超级表 |
| `prop_ext`（`px_`）、`event`（`ev_`）、`status_log`（`st_`）、`cmd_log`（`cmd_`） | 同上 | 删子表 | 随设备 | 按标签删子表 |
| 新：`device_log`（`dlog_`）、`job_log`（`job_`）、`ota_log`（`ota_`） | 同上 | 删子表 | 随设备 | 按标签删子表 |
| `msg_log`（`msg_`）、`conn_log`（`conn_`） | `iot_trace`，15 天 | 删子表 | 随设备 | 按标签删子表 |
| `rollup_1h`（`rh_`）、`rollup_1d`（`rd_`） | `iot_rollup`，3650 天 | 删子表 | 随设备 | 按标签删子表 |
| `rule_exec`（`rx_`） | `iot_ops`，400 天 | 不删，到期 | 不删，到期 | 按标签删子表 |
| 新：`usage`（`u_`） | `iot_ops`，400 天 | — | — | 按标签删子表 |

### B.3 Valkey

| 键 | 过期 | 设备 | 租户 |
|---|---|---|---|
| `iot:dp:*`、`iot:dp-proof:*` | 30 天 | 删 | 按设备清单删 |
| `iot:cq:*` 及 `:nid` | 最晚有效期 + 1 小时 | 删 | 按设备清单删 |
| `iot:rs:*` | 24 小时 | 到期 | 冷静期内到期 |
| `iot:sess:*` | 断开即删，代次 30 天，吊销水位 7 天，断开请求的去重记录 24 小时 | 到期，水位要继续拦截旧凭据 | 冷静期内到期 |
| `iot:apigw:{rev}:sid:*`、`iot:apigw:{rev}:uv:*` | 20 分钟 | — | 冷静期内到期 |
| `iot:proc:dd:*`、`iot:proc:quota:*`、`iot:node:conn:*` | 15 分钟、48 小时、续写间隔的 3 倍 | 到期 | 冷静期内到期 |
| `iot:sch:*`、`iot:iam:*`、`iot:rl:*`、`iot:nonce:*`、`iot:apigw:idem:*` | 秒至 24 小时 | — | 冷静期内到期 |
| `iot:proc:hist:*`、`iot:proc:pack:*`、`iot:proc:req:*`、`iot:proc:log:*` | 限速状态，最迟为额度完全恢复的时间，按默认值约 2.3 小时，登记 3 小时 | — | 冷静期内到期 |
| `iot:proc:scriptctl` | 无 | — | 第 7.4 节 |
| `iot:sess:gen:*`、`iot:cq:gen:*` | 无 | — | 不涉及，按槽记录，不含租户 |
| `iot:node:tenants`、`iot:apigw:tenant:states` | 无 | — | 保留，作为停用标记，只有租户 ID 与版本 |

connector 的 `iot:sess:*`、`iot:node:*`、`iot:rl:connector:*`，processor 的 `iot:proc:*`，apigw 的 `iot:apigw:*`、`iot:rl:apigw:*`、`iot:nonce:apigw:*`，登记在残留核对工具的 `stateless.yaml`。其余键登记在写入方服务的 `manifest.yaml`。

代次键的 30 天恰好等于默认冷静期。生产把冷静期改为 15 天时，这些键在清除开始后仍可能存在最多 15 天，内容只有数字，计入证明的「到期」项。

### B.4 对象存储

| bucket | 前缀 | 设备 | 产品 | 租户 | 执行者 |
|---|---|---|---|---|---|
| `iot-exports` | `{t}/device/` | 7 天到期 | — | 删 | device |
| `iot-exports` | `{t}/data/` | 7 天到期 | — | 删 | data |
| `iot-exports` | `{t}/alarm/` | 7 天到期 | — | 删 | alarm |
| `iot-exports` | `{t}/command/`（新） | 7 天到期 | — | 删 | command |
| `iot-exports` | `{t}/iam/`（新） | — | — | 删 | iam |
| `iot-files` | `{t}/device/files/`（新） | 按行删 | 随设备 | 删 `{t}/device/` | device |
| `iot-files` | `{t}/device/configs/`（新） | — | 按行删 | 同上 | device |
| `iot-firmware` | `{t}/ota/`（新） | — | 按行删 | 先按行删，再删前缀下的剩余对象 | ota |
| `iot-archive` | `{t}/iam/`（新） | — | — | 归档完成后 1 年 | iam 归档任务 |
| `iot-archive` | `{平台租户}/iam/purge/`（新） | — | — | 永久 | — |
| `iot-audit-seal` | `audit-seal/`（新） | — | — | 对象锁，默认 790 天 | — |
| `iot-video`、`iot-edge` | 当前没有业务代码写入 | — | — | P7、P8 上线时登记 | — |

### B.5 NATS、观测与备份

| 对象 | 处置 |
|---|---|
| `UPLINK`、`TRACE`、`SCRIPT_RETRY`、`INGEST_RECEIPTS`、`EVENTS`、`RULE_EXEC`、`NOTIFY` | 24 小时到期 |
| `SINK_{group}`、`SUB` | 72 小时到期。流配置里的租户 subject 由运维移出 |
| `DOMAIN`、`TASKS`、`TIMERS`、`AUDIT` | 7 天到期 |
| `DLQ` | 14 天到期，因此冷静期下限为 15 天 |
| `PROC_PLAN`、`PROC_GUARD` | 按已关闭范围清理，不含租户归类 |
| `TELEMETRY_RAW_{p}`、`TELEMETRY_{p}`、`TELEMETRY_RETRY` | 没有时间上限，由位置证明，见下文 |
| `KV_iot_telemetry` | 只有位置、名单、归属和开关，不含租户标识 |
| Loki、Tempo、Prometheus | 各自保留期，已脱敏 |
| PostgreSQL 与 TDengine 备份 | 备份保留期，计入证明 |

**遥测日志的清除证明**。来源代登记[遥测日志](telemetry-log.md)后，这三类流不能靠等待到期，改为在租户停用、接入层不再写入该租户的上报之后，按以下步骤证明：

1. 记录每个分区 `TELEMETRY_RAW_{p}` 的末尾序号，等该流的首个序号大于它。原始日志只裁剪完整处理过的帧，因此这时其中的上报都已处理。
2. 随后记录 `TELEMETRY_{p}` 的末尾序号，等该流的首个序号大于它。裁剪以名单中全部读者的最小位置为界，并始终保留末帧，因此这一条件同时说明各读者都已越过它，并且当前末帧是之后写入的。繁忙分区由后续的数据帧满足。空闲分区由处理器在 10 分钟没有新上报时写入的空帧满足。
3. data 确认本库的 `telemetry_open` 没有涉及该租户的未决。rule 的记录得到结论之前位置不会越过它，第 2 步已包含这一条件。未决在确认重试消息之前关闭，已关闭而未确认的消息会在一次重投后删除，因此还要确认 `TELEMETRY_RETRY` 的首个序号大于当时的末尾。

任一步没有满足时继续等待，不按时间放行。读者停机、熔断或分区无人持有都会使位置停住，由[遥测日志](telemetry-log.md#10-监控)的告警发现。

## 附录 C 移交项归宿

| 来源 | 内容 | 位置 |
|---|---|---|
| 总体设计 §5.1、§6「iam」、§10 | 删除设备与注销租户的流程、注销功能、P2 留下的数据清理 | 第 5、6、7 节 |
| device D-N-5 | 设备删除后的跨服务清理与存量 | 第 7.1 节，附录 B |
| device D7 | 软删除后的物理删除 | 第 7.1 节，30 天后删行 |
| product P-N-11，以及 [product 设计](product.md)中保留设备的处置、软删除行与 `tsl_bytes` | 产品级清理、已删除产品的保留、用量退还 | 第 7.2 节 |
| command C-N-5、C-N-6 | 删除设备时终结排队指令，租户注销清理 | 第 7.1、7.3 节 |
| scheduler SCH-N-3 | 注销时删除定时器 | 第 7.3 节，scheduler 为阶段 2 |
| data DT-N-1，超级表登记，`status_prefix`，P3 数据的汇总与规则子表 | 子表、最新值、登记、汇总 | 第 6 节，附录 B.1、B.2 |
| alarm AL-N-1 | 设备删除后的告警处置 | 第 7.1 节，不伪造恢复 |
| notify NT-N-1 | 停用使旧授权失效，注销时清理 | 第 7.3 节 |
| P3 运维的注销请求 | 由停用改为正式注销 | 第 7.3、12 节 |
| pki 的租户注销 | 证书与租户 CA 清理 | 第 7.3 节 |
| iam 的 `DeleteTenant` 预留、Q5 | 状态机、接口、e2e 收尾 | 第 8.1、10.1、19.2 节 |
| TEST-40 | e2e 用注销清理 | 第 19.3 节，PG4-13 |
| TD-32、TD-60 | 删除类 DDL 只由清理流程执行并写审计 | 第 5.3、6.3 节，PG4-15 |
| SEC-120、SEC-123 | 日志留存与删除义务 | 第 12 节 |
| ADR-0036 复审条件 | 跨服务的长流程不放进 `pkg/lro` | [ADR-0067](../adr/0067-cascading-purge.md) |
| ADR-0034 约定 2 | 路由墓碑保留 | 第 7.2、12.1 节 |
