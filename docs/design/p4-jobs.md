# P4 Jobs 批量任务引擎

| 项目 | 内容 |
|---|---|
| 服务与阶段 | `services/command` 的 P4 增量，沿用单个部署单元。已交付 [JB-1 契约](../0275-p4-job-contracts.md)、[JB-2 存储与分区](../0360-job-storage.md) |
| 负责人及评审 | 指令与批量任务维护团队 / 架构组与 ota、device、data、iam 维护者 |
| 日期与状态 | 2026-12-28，设计已确定 |
| 设计依据 | [总体设计](../architecture/platform-design.md) §6「command」、[P4 共享契约](p4-contracts.md) §3、§4.3、§6、§7、§9、§11，[设备协议](../protocol/device-protocol-v1.md) §8.6，[command 设计](command.md) |
| 决策与记录 | [ADR-0061](../adr/0061-command-jobs-engine.md)、[ADR-0056](../adr/0056-device-request-events.md)、[ADR-0062](../adr/0062-ota-ownership-and-signing.md)、[0265](../0265-p4-detailed-design.md) |

跨服务的字段、方法、事件、键与权限码以[共享契约](p4-contracts.md)为准，本文只引用。本文定义任务与执行的状态、表结构、放行算法、北向接口、错误与内部实现。

## 1. 背景与范围

### 1.1 背景

运维人员要给一批设备改参数、推配置、下发作业或升级固件。设备数从几台到一百万台，其中相当一部分离线，有些设备会失败，有些根本不回应。单设备指令（[command 设计](command.md)）逐台创建，不能限速、不能暂停，也看不出整体进度。升级还有额外风险：错误的固件若一次推给全部设备，可能让整批设备失去响应。

Jobs 引擎用一个任务资源承载这类操作：先确定目标设备，再按速率、在途上限和灰度阶段逐批放行，失败率超过阈值时自动停下来等人处理。逐台状态只存在 command 的 PostgreSQL，配置、影子和 OTA 都作为操作类型接入，不另设受管任务接口（契约 R5）。

### 1.2 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| J1 | 目标可以是 DSL、分组、产品、设备列表或 CSV，单任务不超过 100 万台 | 100 万台展开不超过 3 分钟，每台设备恰好一行执行；展开中途 `kill -9` 后继续，行数不变 |
| J2 | 放行不超速、不超在途 | 任意时间窗口 `t` 秒内的放行数 ≤ `rate_per_minute × (t + 2) / 60 + 1`；`releasing + in_progress` 从不超过 `max_in_flight`。换主、双主与重启期间同样成立 |
| J3 | 每次尝试结果唯一 | 在第 5.5 节每个崩溃点杀进程、每条消息重投两次，每台设备的每次尝试至多结算并归档一次，计数与逐行统计相等 |
| J4 | 失败率熔断有明确上界 | 放行事务读到满足触发条件的计数时不再放行，并把任务转为暂停。两次判定之间短暂达到阈值又回落的，不要求暂停。本轮放行的设备数 ≤ 本轮已结束或已取消的设备数 + `max_in_flight` |
| J5 | 离线设备不消耗资源 | 首次放行前离线的设备不创建指令，不占速率、在途与阶段名额，也不计失败；上线后 10 秒内可放行。`ota_upgrade` 准备成功或结果未知后掉线的，保留在途与阶段名额。已准备成功且在截止前重新上线的，任务运行时 10 秒内重新通知。到截止仍无结果，按超时计入失败率 |
| J6 | 持续型任务及时纳入设备 | 设备加入分组或标签变化后 10 秒内生成执行并可放行（D-N-25） |
| J7 | 不影响单设备指令 | 任务以平台上限速率运行时，100 条/秒单设备指令的 P99 相对基线增加不超过 10% |
| J8 | 权限不扩大 | 任务不能操作发起人当前数据范围以外的设备；撤权后 5 秒内停止放行 |

**OTA 的名额口径**。准备成功的设备可以通过 `firmware/get` 取得升级，归还它的名额会突破灰度上限，因此 J5 的免占用条件只适用于首次放行前（[ADR-0071](../adr/0071-ota-stage-admission.md)）。OTA 开放前须满足：`PrepareUpgrades` 的客户端关闭自动重试，E15 专项通过，全部 command 与 ota 副本版本一致。创建任务的界面与文档应提示，执行时限要长于常见离线时长加下载时间，首阶段不宜少于 10 台，否则一台失联就可能触发暂停。

### 1.3 非目标

- 不判断升级包能否安装、版本是否匹配，由 [ota](ota.md) 决定。不生成配置内容与下载地址，由 [device](p4-device-ops.md) 提供。
- 不提供向一批设备群发自定义 Topic 报文的任务类型。协议 §8.6 的 `message` 是带状态回报的作业文档；群发已有产品广播。
- 不提供任务之间的依赖、编排与优先级，不提供修改已创建任务的接口。参数写错时取消后重建。
- 不撤回已经写到设备连接的报文。取消只保证平台状态不再变化。
- 离线队列、同步调用、广播和规则动作的行为不变。

### 1.4 名词

| 名词 | 含义 |
|---|---|
| 任务（Job） | 一次批量操作，资源名 `jobs/{id}` |
| 执行（execution） | 任务中的一台设备，一台设备在一个任务中只有一行 |
| 尝试（attempt） | 执行的一次下发，从 1 编号。只有报文确实写给设备、或操作提供方给出结论，才算用掉一次 |
| 放行（release） | 占用速率与在途名额，把执行交给下发步骤 |
| 评估轮次（evaluation round） | 失败率的统计区间。进入新阶段或人工恢复时加一，分子分母从零开始 |

## 2. 架构

```mermaid
flowchart TB
  subgraph caller["调用方"]
    GW["apigw<br/>JobService"]
    OTA["ota<br/>ReportJobExecutions"]
  end
  subgraph cmd["services/command，全部副本同构"]
    direction TB
    SVC["service<br/>北向与内部方法、消费者"]
    LOOP["选主循环 jobs.command<br/>展开、放行、超时、阶段、结束"]
    BIZ["biz/job<br/>状态迁移、计数、额度"]
    CMD["biz<br/>既有指令创建与下发"]
    DATA["data<br/>任务仓储、独立写合并器"]
    SVC --> BIZ
    LOOP --> BIZ
    BIZ --> CMD
    DATA --> BIZ
  end
  subgraph dep["内部依赖"]
    DEV["device<br/>目标解析、配置报文、影子写入"]
    OT["ota<br/>升级包与升级通知"]
    IAM["iam<br/>授权复核、限额"]
    CON["connector"]
  end
  PG[("iot_command<br/>job、job_execution、job_progress")]
  VK[("Valkey 会话<br/>只读")]
  S3[("iot-exports<br/>CSV")]
  BUS[["EVENTS / DOMAIN"]]
  GW -->|"gRPC"| SVC
  OTA -->|"gRPC"| SVC
  BUS -->|"req.job、status、delivery、reply、dom.device"| SVC
  DATA --> PG
  DATA --> VK
  DATA --> S3
  DATA -->|"gRPC"| DEV
  DATA -->|"gRPC"| OT
  DATA -->|"gRPC"| IAM
  DATA -->|"iot.down NOTIFY、指令"| CON
  DATA -.->|"outbox：job、cmd、dom.command.job.changed、审计"| BUS
```

| 组件 | 职责 | 运行位置 |
|---|---|---|
| 选主循环 `jobs.command` | 全部由时间推动的工作：到点开始、展开、放行、恢复中断的放行、超时、阶段推进、取消清理、结束、对账 | 持有租约的一个副本。与 `finalize.command`、`cq-rebuild.command` 同样经 `pkg/leader` 选举，`server/workers.go` 新增第三个租约键 |
| 消费者与 RPC | 由外部事实推动的工作：指令结果、设备上报、送达回执、上线、设备变化、ota 回报 | 全部副本 |
| 既有指令用例 | 属性设置与服务调用的参数校验、编码、下发、应答判定 | 与单设备指令共用代码，写入走任务自己的连接池 |

**关键决策**（理由与被否决的方案见 [ADR-0061](../adr/0061-command-jobs-engine.md)）

1. 引擎放在 command 内，状态全部在 PostgreSQL，不为任务登记 scheduler 定时器。属性与服务类执行要和指令终态在同一事务结算，拆成独立服务后只能做到最终一致。
2. 目标在开始时一次展开成执行行，不边放行边展开。总数、百分比阶段、进度和「每台一行」都依赖完整集合。实测 100 万行写入 22 秒、468 MB（第 11 节）。
3. 放行分两步：事务内占用执行并扣减额度，事务外调用属主与发送。速率游标与占用结果同时提交，换主不会多放。
4. 首次放行前离线的设备只有一行 `waiting` 执行，不创建指令。Job 指令也不进入离线队列。OTA 已可查询后掉线仍算在途。
5. 每台设备的状态变化只由一个纯函数换算成计数增量，写入 16 个分片。单行计数在 8 个并发写者下只有 321 事务/秒，16 个分片时为 1322 事务/秒（实测）。

## 3. 任务模型

### 3.1 操作类型

| 类型 | 参数 | 创建时校验 | 是否要求设备在线 |
|---|---|---|---|
| `property_set` | `properties`，1～200 个 | 按产品当前物模型校验可写与取值，复用 `biz/build.go` 的 `validate` | 是 |
| `service_invoke` | `service_id`、`input` | 同上。物模型定义为同步的服务同样以异步方式下发，等待时间取 `execution_timeout` | 是 |
| `message` | `job_document`，JSON 对象，≤ 32 KiB | 结构与大小 | 是 |
| `config_push` | `config`（`products/{product}/configs/{config}`） | 资源名中的产品须等于 `product`。调用 `device.BuildConfigPush`，不是当前生效版本时拒绝 | 是 |
| `shadow_update` | `desired`，JSON 对象，≤ 16 KiB，1～128 个顶层键 | 结构与大小。其余规则由 device 判定，`desired` 整体不合法时第一批放行即暂停任务 | 否 |
| `ota_upgrade` | `ota_package`、`purpose`、`allow_downgrade`、`source_versions`、`download_protocol`、`url_ttl`、`ext_data`，取值与默认值由 [OTA](ota.md) 定义 | 调用 `ota.GetUpgradePackage`，核对产品、可用下载方式与包状态，状态要求见第 5.13 节。参数原样保存并转交 | 是 |

- `property_set`、`service_invoke`、`config_push`、`ota_upgrade` 必须指定 `product`。目标中属于其他产品的设备在展开时剔除，计入 `excluded_count`。`message` 与 `shadow_update` 可以跨产品，指定 `product` 时同样剔除。
- 参数在创建时冻结。物模型在任务运行中变化时，每批放行前按当前版本重新校验一次，不再合法则任务转 `PAUSED(OPERATION_INVALID)`，因为后续每台都会失败。取不到产品配置时本轮不放行，不暂停任务。
- 同一产品同时只允许一个未结束的 `config_push` 任务（契约 §6.1），由部分唯一索引 `uk_job_config_push_open` 保证，冲突返回 `JOB_CONFIG_PUSH_CONFLICT`。发布新配置后旧任务的处理见第 5.4 节。
- 属性设置以放行时刻为准：任务创建后用户又对某台设备单独设置了同一属性，之后放行的任务仍会覆盖它。反过来，任务指令已创建、尚未写出时被更新的设置取代（`COMMAND_SUPERSEDED`），执行记为 `CANCELED`，不重试。

### 3.2 目标

| 目标 | 字段 | 展开方式 |
|---|---|---|
| DSL | `filter`，≤ 1024 字节，文法见 [device 设计](device.md) §5.5 | `ResolveDeviceTargets(filter)` 逐页 |
| 分组 | `group = deviceGroups/{id}` | `ResolveDeviceTargets(group)` 逐页，按读取时的定义求值 |
| 产品 | `product_scope = true`，目标为 `product` 的全部设备 | 转为 `product_key = "…"` 的 DSL |
| 设备 ID | `device_ids`，1～1000 个 | 一页 |
| 设备名 | `device_names`，1～1000 个，另需 `product` | 一页 |
| CSV | `target_upload = jobTargetUploads/{id}`，另需 `product` | 每 1000 行一页调用 `device_names`，见第 5.12 节 |

`selection` 为 `SNAPSHOT`（默认）或 `CONTINUOUS`。一次性任务的集合在展开时确定，之后分组或标签变化不影响它。持续型只接受 DSL、分组与产品目标，规则见第 5.10 节。

任务按资源 ID 引用分组。动态分组的名称可以由范围较小的用户创建和修改，可能被用来冒充管理员分组（契约 Q9）。因此 `CreateJob` 的响应与 `validate_only` 预检都返回分组的名称、种类、条件、创建者和目标设备数，调用方在下发前能核对。这一剩余风险按契约 Q9 接受。

### 3.3 调度与控制参数

| 参数 | 默认 | 范围 | 说明 |
|---|---|---|---|
| `start_time` | 立即 | 创建后 0～365 天 | CSV 目标不得晚于 5 天，因为上传对象 7 天过期 |
| `end_time` | 一次性：开始后 7 天；验证任务：开始后 1 天；持续型：不限 | 开始后 30 分钟～365 天 | 到期后未开始的执行取消，在途的走到各自截止 |
| `window` | 无 | `days_of_week`、`start_minute`、`end_minute`（0～1439，不相等）、`time_zone` | 只限制放行与重试，不中断在途。结束早于开始表示跨午夜。时区用 `pkg/cronexpr` 的目录校验 |
| `rate_per_minute` | 1000 | 1～10000 | 重试同样计入。全部任务共用平台上限，默认 3600 台/分钟（第 10 节），单个任务的实际速率不会超过它 |
| `max_in_flight` | 5000；OTA 必填；验证任务 20 | 1～20000 | `releasing + in_progress` 的上限。用 MQTT 分片下载的升级任务建议不超过 100，更大时分片请求会频繁得到 429（[OTA](ota.md) §12.2） |
| `max_in_flight_per_gateway` | 16 | 1～200 | 见第 5.11 节 |
| `execution_timeout` | 1 小时 | 1 分钟～7 天 | 单次尝试的时限 |
| `max_retries` | 0 | 0～5 | 首次之外的次数。大于 0 表示允许重新执行：每次重试使用新的报文 `id`，结果未知之后也会重试。不可重复的服务保持 0，或由设备按输入参数中的操作号判重（[设备 SDK](device-sdk.md)第 6.4 节） |
| `failure_threshold_percent` | 20 | 1～100 | 达到即暂停 |
| `min_finished` | 10 | 1～10000 | 触发所需的最少样本，阶段收尾判定不要求 |
| `stages` | 空 | ≤ 10 个，仅一次性任务 | 每项为累计台数或累计百分比（1～100，向上取整，至少 1 台），`advance` 为 `AUTO` 或 `MANUAL`，`observe_duration` 0～24 小时。最后一项之后自动放开全部设备 |

阶段的累计值必须严格递增，台数与百分比不能混用。

## 4. 状态机

### 4.1 任务

```mermaid
stateDiagram-v2
  [*] --> SCHEDULED: 创建
  SCHEDULED --> RESOLVING: 到达开始时间
  RESOLVING --> RUNNING: 展开完成
  SCHEDULED --> PAUSED: 用户或授权失效
  RESOLVING --> PAUSED: 用户或授权失效
  RUNNING --> PAUSED: 用户、失败率、阶段结束、授权失效、操作或目标无效
  PAUSED --> SCHEDULED: 恢复，未到开始时间
  PAUSED --> RESOLVING: 恢复，尚未展开完
  PAUSED --> RUNNING: 恢复，已展开
  RUNNING --> COMPLETED: 全部执行结束
  RESOLVING --> COMPLETED: 过结束时间且全部执行结束
  PAUSED --> COMPLETED: 过结束时间且全部执行结束
  SCHEDULED --> CANCELING: 取消
  RESOLVING --> CANCELING: 取消或目标无效
  RUNNING --> CANCELING: 取消
  PAUSED --> CANCELING: 取消
  CANCELING --> CANCELED: 没有未结束的执行
  CANCELING --> FAILED: 没有未结束的执行，且因目标无效而来
  COMPLETED --> [*]
  CANCELED --> [*]
  FAILED --> [*]
```

| 迁移 | 触发者 | 条件 |
|---|---|---|
| → `SCHEDULED` | `CreateJob` | 权限、参数、限额通过 |
| `SCHEDULED` → `RESOLVING` | 循环 | `start_at ≤ now`，授权复核通过，`features.jobs` 打开 |
| `RESOLVING` → `RUNNING` | 循环 | 最后一页与状态在同一事务提交 |
| → `PAUSED` | `PauseJob`；循环 | 写 `pause_reason`：`USER`、`FAILURE_RATE`、`STAGE_COMPLETED`、`AUTHORIZATION_REVOKED`、`OPERATION_INVALID`、`TARGET_INVALID` |
| `PAUSED` → 其他 | `ResumeJob` | 目标状态由 `resolved_at` 与 `start_at` 推出，不另存。同一事务内评估轮次加一、授权人改为恢复者，清空 `error_reason` 与 `stage_drained_at`。`pause_reason` 为 `STAGE_COMPLETED`，或请求带 `advance_stage = true` 时，`stage_index` 加一。两个条件同时成立也只加一次，轮次仍只加一次 |
| → `COMPLETED` | 循环 | 持有任务行锁时五种未结束状态的计数之和为 0；持续型与尚未展开完的任务另要求已过 `end_at`，后者不再继续展开 |
| → `CANCELING` | `CancelJob`；循环 | 用户取消时清空 `error_reason`，因操作失效而暂停的任务被取消后为 `CANCELED`。目标永久无效时由循环触发并写入 `error_reason` |
| `CANCELING` → `CANCELED` / `FAILED` | 循环 | 未结束计数为 0。`error_reason` 非空为 `FAILED` |

任务级状态变化都在同一事务写 `dom.command.job.changed` 与审计。限额按未结束的任务实时计数，进入终态即释放，不另存计数。

### 4.2 执行

表中保存细分状态，北向把 `waiting`、`ready`、`retrying`、`releasing` 合并为 `QUEUED`，另以 `queue_state` 区分。

等待放行的状态分成两个：`ready` 从未写给过设备，`stage_index` 为空；`retrying` 写出过或结束过一次尝试，已占用阶段名额。分开保存是为了让再次放行不排在大量首次放行的后面：阶段名额用完后只能放行 `retrying`，若两者混在同一队列，循环要越过几十万行才能找到它们，阶段就无法收尾。下文的「退回可放行」按 `stage_index` 是否为空选择其中一个。

```mermaid
stateDiagram-v2
  state "waiting（等待上线）" as W
  state "ready（可首次放行）" as R
  state "retrying（可再次放行）" as T
  state "releasing（放行中）" as L
  state "in_progress" as I
  state "succeeded" as S
  state "failed / timed_out / rejected" as F
  state "canceled" as C
  [*] --> R: 展开时在线，或操作不要求在线
  [*] --> W: 展开时离线
  W --> R: 上线，从未写出过
  W --> T: 上线，曾经写出过
  R --> W: 放行时发现离线
  T --> W: 放行时发现离线
  R --> L: 占用
  T --> L: 占用，优先于首次放行
  L --> W: 确定未写出且未开放查询，设备离线
  L --> R: 确定未写出且未开放查询，稍后再试
  L --> T: 同上，但曾经写出过
  L --> I: 已写出、写出结果未知或 OTA 已可查询
  L --> S: 已是目标状态，或直接完成
  I --> S: 成功
  I --> F: 失败且不再重试
  L --> F: 无法投递且不再重试
  I --> T: 失败后重试
  L --> T: 失败后重试
  W --> S: 报文判为未写出或等待重试时，设备仍报告成功
  R --> S: 同上
  T --> S: 同上
  W --> F: 报文判为未写出，ota 仍判定失败且不再重试
  R --> F: 同上
  T --> F: 同上
  W --> C: 取消、任务结束、设备不可用
  R --> C: 同上
  T --> C: 同上
  L --> C: 强制取消、跳过、设备已删除
  I --> C: 强制取消、设备已删除
  S --> [*]
  F --> [*]
  C --> [*]
```

| 迁移 | 触发者 | 条件与附带更新 |
|---|---|---|
| 新建 → `ready` / `waiting` | 展开、设备变化消费者 | `next_at` 取当前时间，等待上线时为空 |
| `waiting` → `ready` / `retrying` | `command-status`、对账、补查 | `next_at = 上线时间 + resend.delay`（5 秒，等待设备完成订阅），`release_tries`、`deferred_count` 归零 |
| `ready` / `retrying` → `releasing` | 循环，任务行锁内 | `next_at ≤ now`，额度足够。`message_id` 为空时开始新的尝试：`attempt + 1`、生成新的报文 ID，清空上一次尝试的 `progress`、`status_details_json`、`notified_at`、`device_started_at`、`error_reason`、`conflict_job_id` 与 `delivery_unconfirmed`，`release_tries`、`deferred_count` 归零。首次放行写 `stage_index` |
| `releasing` → `in_progress` | 循环、送达、应答、设备上报、ota 回报 | 仅当 `message_id` 相同。写出有证据时记录 `notified_at`。写 `deadline_at`、`next_at = deadline_at`。截止从写出或处理时刻起算。OTA 沿用占用时固定的截止，没有写出时 `next_at` 为 30 秒后，见第 5.4、5.7 节 |
| `releasing` → `waiting` 或可放行 | 循环、指令结算 | 报文确定没有写给设备，OTA 另须满足第 5.4 节的退还条件。`attempt` 与 `message_id` 保留，不算用掉尝试；`notified_at` 与 `last_result` 都为空，即从未写出过、也没有结束过尝试时，清空 `stage_index`，归还阶段名额 |
| → 结束状态 | 见第 5.6 节 | `next_at = NULL`、`finished_at`、`last_result`、归档记录。从 `waiting`、`ready`、`retrying` 直接结束时不补写 `stage_index` |
| → `retrying`（重试） | 同一次结算 | 结果为 `failed` 或 `timed_out`、`attempt ≤ max_retries`、任务未取消且未到 `end_at`。`message_id = NULL`，`next_at` 加退避。`stage_index` 为空时转 `ready` |
| → `canceled` | 循环、清理参与方 | `error_reason` 见第 7.4 节。不改变 `last_result` 与 `evaluation_round` |

- 结束状态不可逆。并发更新由行锁与状态条件裁决，先提交者生效。
- `message_id` 非空表示第 `attempt` 次尝试尚未结束，或执行已经结束、保留最后一次的编号。它同时是指令 ID 或 `NOTIFY` 的 mid，也是报文 `id`。一次尝试内 `NOTIFY` 的 `message_id` 不变，设备据此去重。属性与服务类每次占用都新建指令，因此会换成新的指令 ID。

## 5. 关键流程

### 5.1 创建

1. 拦截器校验 `command:job:create`。biz 再按操作类型校验契约 §6.1 的附加权限：以调用者为 `GrantCheck` 调用 `iam.BatchCheckGrants`，`required_permissions = [command:job:create, <附加权限>]`，不带 `expected_epochs`。`allowed = false` 返回 `PERMISSION_DENIED`。APP 主体带上令牌中的 `access_key_ref` 与 `app_revision`。授权人必须是本租户的用户或应用，平台管理员代租户操作时可以查看、暂停和取消，不能创建或恢复。
2. 保存范围快照 `TargetScope{data_scope, department_ids, creator}`，取自本次复核结果。任务只按数据范围判断可见性，不使用资源授权（`TargetScope` 的 `subject`、`role_codes`、`action` 不填），被单独授权的设备不会进入批量任务。
3. 校验参数与操作（第 3.1 节），取得租户限额。限额从未取到时返回 `UNAVAILABLE`。
4. 事务内：按 `request_id` 写 `command_request`；取租户级事务锁 `pg_advisory_xact_lock(hashtextextended(tenant_id, 60))`，统计未结束的任务数与持续型任务数，达到限额返回 `QUOTA_EXCEEDED`；插入 `job` 与零值 `job_progress`，写审计与 `dom.command.job.changed`。插入时违反第 6.2 节的两个部分唯一索引，返回对应的冲突原因，metadata 带已有任务，调用者看不到该任务时不带。
5. 返回任务。立即开始的任务由循环在 1 秒内取走。

`validate_only = true` 时执行 1～3 与目标预检后返回，不写库。目标预检逐页调用 `ResolveDeviceTargets`，最多 10 页，返回 `target_summary{device_count, device_count_truncated, group}`。

### 5.2 展开

循环对 `RESOLVING` 的任务每页执行一次，单次占用不超过 5 秒，然后让给其他任务：

1. `ResolveDeviceTargets(page_size=1000, scope=快照, page_token=resolve_cursor)`。同租户并发固定为 1，与放行前的目标复核（第 5.3 节）共用：device 每副本每租户只有 2 个解析名额，单设备指令的授权、data-api 与 push 也从中取用。`RATE_LIMITED`、超时与不可用按 1、2、4 直到 30 秒退避，不改变任务状态。
2. 剔除产品不符、以及 `create_time` 晚于 `resolve_started_at` 的设备（一次性任务）。`disabled` 的设备照常写入，操作要求在线时按离线处理。
3. 对要求在线的操作，用 `pkg/session` 的 `Reader.LookupMany` 批量查会话，以 `Matches` 核对归属。有会话的为 `ready`，其余为 `waiting`。
4. 事务内：`SELECT … FROM job … FOR UPDATE` 核对 `state='resolving'` 与 `revision`；`INSERT … SELECT FROM unnest(…) ON CONFLICT (job_id, device_id, job_created_at) DO NOTHING`；按实际插入行数累加计数；写 `resolve_cursor` 与 `excluded_count`。最后一页同时写 `resolved_at` 并转 `RUNNING`。
5. 提交后对本页 `waiting` 的设备再查一次会话，已上线的转为可放行。这一步覆盖「查会话之后、插入提交之前上线」的设备，此时上线事件找不到执行行。

崩溃后从已提交的游标继续。`page_token` 绑定租户、目标与范围快照，没有时效（[`internal_targets.go`](../../services/device/internal/service/internal_targets.go)）；device 更换分页密钥使它失效时清空游标从头展开，唯一约束吸收重复行。

累计行数超过 `jobs.max_targets` 时任务以 `JOB_TARGET_TOO_LARGE` 结束。分组不存在、条件不再合法、CSV 与创建时摘要不符时以 `JOB_TARGET_INVALID` 结束。两者都先转 `CANCELING` 清理已插入的行，再转 `FAILED`。一次性任务的目标为空时，展开完成后随即 `COMPLETED`，总数为 0。

### 5.3 放行第一步：事务内占用

循环每秒用平台账号读取到期任务的 ID，按租户与任务轮转起点，至多 8 个任务并行，同一任务始终串行。对 `RUNNING` 且窗口打开的任务：

1. **读取**任务行（记下 `revision`）与 `job_progress` 各分片之和。
2. **计算额度** `n = min(速率额度, 在途余量, 平台分配, batch_size)`，其中首次放行另受阶段余量限制：
   - 速率额度采用 GCRA：`T = 60 s / rate_per_minute`，`base = max(rollout_tat, now − max(2 s, T))`，`n = ⌊(now − base) / T⌋`，占用后 `rollout_tat = base + n × T`。积攒的额度不超过 2 秒，所以停顿后不会突发。
   - 在途余量 `= max_in_flight − releasing − in_progress`。阶段余量 `= 本阶段累计目标 − released_count`。
   - 平台分配：进程内令牌桶，速率 `jobs.platform_rate_per_minute`，容量为 1 秒的量，**取得租约时从空桶开始**。每轮先给每个可放行的任务至多 `⌈Q / 任务数⌉`，剩余再按同一顺序分给仍有需求的任务。
3. **选取候选**：先取到期的 `retrying`，不受阶段余量限制；再取到期的 `ready`，数量不超过阶段余量。都按 `(next_at, id)` 排序，每页 500，凑不满 `n` 时最多取 4 页。
4. **复核授权与目标**：授权见第 5.9 节。以授权人**当前**范围调用 `ResolveDeviceTargets(device_ids, require_current_scope=true, expected_org_tree_version)`。未返回的设备转 `CANCELED(JOB_TARGET_UNAVAILABLE)`，即已删除或不在当前范围内。操作要求在线时，`disabled` 的转 `waiting`；写影子不检查设备是否启用。返回 `DEVICE_ORG_TREE_CHANGED` 或 `RATE_LIMITED` 时本轮不放行，下一轮重试。
5. **查会话**（要求在线的操作）：没有会话的转 `waiting`。有 `gw` 的受网关在途上限约束（第 5.11 节）。
6. **准备指令**（属性、服务）：复用 `validate` 与 `build`，`mode=async`，`deadline = 创建时间 + execution_timeout`；数字 ID 产品先从 Valkey 分配编号。指令的 `created_by` 为当前授权人，不写 `command_request`。校验不通过时整个任务转 `PAUSED(OPERATION_INVALID)`。
7. **提交事务**：
   1. 锁定任务行，`revision` 或 `state` 与第 1 步不同则放弃整批，不消耗任何额度。
   2. 重新读取计数，先做失败率判定（第 5.8 节）。触发时写 `PAUSED(FAILURE_RATE)` 并提交，不放行。
   3. 用新计数重新计算 `n`，锁定候选中状态未变的行，更新为 `releasing`。`NOTIFY` 与影子类 `next_at = now + 60 s`，作为放行租约；OTA 同时固定 `deadline_at = now + execution_timeout`。属性与服务类 `next_at = deadline_at`，并插入带 `job_id` 的指令行。
   4. 写 `rollout_tat`、`revision + 1`、计数增量。

第 4、5 步淘汰的行在同一事务更新，不消耗额度。

`PauseJob`、`CancelJob` 与占用事务争用同一行锁，因此接口返回之后不会再有新的占用提交。已占用的最多一批（≤ 200 台）继续完成第二步。

### 5.4 放行第二步：事务外发送

| 类型 | 动作 | 每项结果的处理 |
|---|---|---|
| `property_set`、`service_invoke` | 对已插入的指令执行既有 `dispatch`，触发来源记为 `job`。插入时带 10 秒下发租约，到期仍未开始的不再发送，留给 `SweepCreated` | 由指令结算带动执行（第 5.6 节） |
| `message` | 组装 `thing/job/notify` 并以 `NOTIFY`、QoS1 发送。`params` 为 `jobId`、`attempt`、`status`（设备未上报过为 `QUEUED`，否则 `IN_PROGRESS`）、`timeoutAt`（即 `deadline_at`）、`jobDocument` | 见下表 |
| `config_push` | `params` 取自 `BuildConfigPush`，逐台换 `id` 后发送 `thing/config/push`。响应按配置缓存在内存，当前时间到达 `refresh_time` 即失效，再次使用前重新调用 | 见下表 |
| `ota_upgrade` | 每 100 台调用一次 `PrepareUpgrades`，`message_id` 为执行行的值，`deadline_time = deadline_at + 30 秒`；`READY` 的按执行行的产品标识与设备名拼出 Topic，发送返回的报文 | 结论映射见契约 §4.3，优先按下述 OTA 规则处理 |
| `shadow_update` | 每 200 台调用一次 `WriteJobShadow`，带 `job_id`、`desired` 与授权人当前范围 `scope`，以 `execution_id` 幂等 | 写入成功 → `succeeded`；`DEVICE_NOT_FOUND` → `canceled(JOB_TARGET_UNAVAILABLE)`；其他逐项错误 → `failed(<error_reason>)` |

**OTA 阶段名额（[ADR-0071](../adr/0071-ota-stage-admission.md)）**。任务的累计阶段目标限制通过通知或 `firmware/get` 取得参数的不同设备数。模块占用可能先于通知生效，执行先按第 5.3 节扣阶段与在途名额，再发准备请求。每份放行租约只发一次，不自动重试。准备应答、发送结果的合并事务必须匹配 `releasing`、原 `message_id` 和该次放行租约的 `next_at`。接管在锁内把 `next_at` 严格推进，旧结果随后不得改行。

| 准备或发送结果 | 执行和名额 |
|---|---|
| 原放行者在本次租约内确认准备没有建立占用，也没有遗留的未知请求 | `DEFERRED` 或明确未调用时可退回可放行，清空本次截止。整批明确拒绝时按下文暂停。首次放行即 `ALREADY_APPLIED`、`SKIPPED` 时按契约结算。仅在首次尝试从未开放过查询、没有写出或先前结算时，才清空 `stage_index` 并退还阶段名额 |
| 请求已发，超时、响应丢失、退出或提交结果未知 | 先核对执行行。仍为 `releasing` 时保留两种名额，到期前按第 5.5 节接管。在原 `deadline_at` 前重做沿用相同尝试、报文 ID 和模块截止。到期仍无结论按超时结算 |
| 接管后重做 | 不能用本次未建立占用推断原请求未生效。`DEFERRED` 保持 `releasing` 至回报、再次恢复或超时。操作失效时暂停并保留该行。`SKIPPED` 若按取消结算则保留阶段编号，`ALREADY_APPLIED` 按再次放行成功处理 |
| `READY` | 写出、未订阅、掉线、发送失败或回执未知均进入 `in_progress`，保持截止。未写出不填 `notified_at`，记录未写出的原因，`next_at` 取 30 秒后，按第 5.7 节重新通知，提交后按该节补查会话。回执未知时写 `delivery_unconfirmed`，同样重新通知，设备按报文 ID 去重。设备也可主动查询。OTA 回报已经推进状态时不覆盖 |

仅在确认没有建立占用而退回后重新放行，或开始下一次尝试时，才重新计算截止。模块占用比执行晚 30 秒到期，小于最短重试间隔 60 秒。重做、暂停或迟到回报均不延长执行。执行超时或取消以后，仍有效的占用或地址可能继续被用到，已放行设备始终保留阶段编号。重试沿用同一设备的名额。每次从 ota 重新取短期地址，报文不落库、不写日志。

下表中的退回与失败重试适用于其他 `NOTIFY`，不覆盖上述 OTA 规则。

| `NOTIFY` 发送结果 | 执行 |
|---|---|
| `WRITTEN` | `in_progress`，`deadline_at = 发送时刻 + execution_timeout`，与报文中的 `timeoutAt` 取同一次时钟读数。`config_push` 且回执为 `qos0_or_downgraded` 或 `written_without_receipt` 时直接 `succeeded` |
| 会话不存在、`NO_SESSION`、`node_draining` | 退回 `waiting`，提交后再查一次会话 |
| `NOT_SUBSCRIBED`、`RATE_LIMITED`、`EXPIRED`、无响应者、其他暂时错误 | 退回可放行，`release_tries + 1`，按 30、60、120、240 秒退避；第 5 次仍失败时本次尝试以 `failed(DEVICE_NOT_SUBSCRIBED 等)` 结束 |
| `topic_not_allowed`、`request_invalid` | `failed(COMMAND_DELIVERY_REJECTED)` |
| 回执超时或无效，立即以同一 mid 重发一次仍如此 | `in_progress`，`delivery_unconfirmed = true`。设备可能已收到，不能当作未投递。没收到时由重连后的重新通知补上，否则到期超时 |

报文的 `expire_time` 取发送后 30 秒与 `deadline_at` 中较早的一个。

`PrepareUpgrades` 的 `DEFERRED` 满足退回条件时，首次 60 秒后重新放行，之后每次翻倍，上限 1 小时。大量设备一直不上报版本时，固定 60 秒会让它们反复占用速率。推迟次数记在 `deferred_count`，与上表的 `release_tries` 分开。

`SKIPPED` 的原因为 `MODULE_OCCUPIED` 时，先在本库查冲突任务，以及该设备在冲突任务中的执行。满足以下任一条件时，占用只是还没有释放，按 `DEFERRED` 处理，其余为 `canceled(MODULE_OCCUPIED)`：

- 冲突任务已经结束，或已过保留期被删除；
- 冲突任务处于 `CANCELING` 且 `cancel_force` 为真；
- 该设备在冲突任务中的执行已经结束。

否则用户强制取消一次升级后立即重建任务，设备会因为几秒的取消与释放延迟被永久跳过。普通取消的任务仍在等待在途设备得出结果，它占用的设备照常跳过。

一批发送并发 16，总时限 20 秒。到时仍未开始发送的，以及依赖整体不可用（`UNAVAILABLE`、超时）的，退回可放行，30 秒后再试。该任务的放行在内存中按 5、10、20 直到 60 秒退避，期间不占用新执行，超时扫描与失败率判定照常进行。`FAILED_PRECONDITION`、`NOT_FOUND`、`INVALID_ARGUMENT` 表示操作本身失效（配置已换版或删除、升级包已停用）：以原来的 `attempt`、`message_id` 退回可放行，北向仍为 `QUEUED`，不逐台判失败，任务转 `PAUSED(OPERATION_INVALID)`，返回的原因存入 `job.error_reason`。其他错误码按依赖不可用处理，并计入 `iot_command_job_loop_errors_total`。以上退回只适用于允许退回的行。OTA 按每个子批实际发出的准备请求与结论分别处理。

**配置换版**。发布新配置后，旧任务的缓存最迟 60 秒失效，下一次 `BuildConfigPush` 返回 `FAILED_PRECONDITION`，任务按上一段暂停，已写出的执行继续等待送达回执。用户取消旧任务后才能为该产品创建新的推送任务，因为名额在任务进入终态时释放：普通取消要等在途执行得到回执或超时，`force=true` 立即结束它们。把旧版本重新发布后也可以恢复旧任务。

每批结果合并在一个事务提交，条件为 `state='releasing' AND message_id = 本次值`。送达回执或设备上报先到时执行已经前进，这里更新不到行，不覆盖。

```mermaid
sequenceDiagram
  autonumber
  participant L as 选主循环
  participant I as iam
  participant D as device
  participant P as PostgreSQL
  participant O as ota
  participant C as connector
  participant E as command-job / 内部方法
  L->>P: 读取任务、计数与候选
  L->>I: BatchCheckGrants（授权人当前权限）
  L->>D: ResolveDeviceTargets（候选，当前范围）
  L->>L: LookupMany 查会话，网关在途过滤
  L->>P: 事务：锁任务，判失败率，占用执行，写速率游标
  Note over L,P: 提交后名额已扣，租约 60 秒
  alt ota_upgrade
    L->>O: PrepareUpgrades（execution_id, attempt）
    O-->>L: READY 与报文，或其他结论
  else message / config_push
    L->>L: 组装报文
  end
  L->>C: DownlinkMessage（NOTIFY，mid = message_id）
  C-->>L: DeliveryAck WRITTEN
  L->>P: 事务：releasing 转 in_progress，写截止
  C-->>E: 设备上报或 ota 回报
  E->>P: 事务：锁执行，结算，累加计数，写归档
```

### 5.5 每个提交点之后崩溃

| 崩溃时刻 | 库中状态 | 恢复 |
|---|---|---|
| 占用事务提交之前 | 无变化 | 下一轮重新选取。提交结果未知时同样按库中状态判断，不在内存中假定 |
| 占用已提交，指令类尚未发送 | `releasing`，指令 `created` 且带 10 秒下发租约 | 既有 `SweepCreated` 在租约过期后以同一指令 ID 重新下发，最多 10 次。服务调用已写入 `unconfirmed_at` 时无法判断是否已写出，不再下发，等待回证（[command](command.md)第 5.5 节） |
| 占用已提交，其他类型尚未发送 | `releasing`，租约 60 秒 | 循环取非指令类 `releasing` 且 `next_at ≤ now` 的行，把租约延长 60 秒后以同一 `attempt`、`message_id` 重做第二步，不再扣速率与名额。OTA 先检查截止，已到期则不重做，按超时结算 |
| `PrepareUpgrades` 成功、尚未发送 | 同上，ota 已登记占用 | 重做时返回 `READY` 与新地址。设备已用 `firmware/get` 取得升级并给出结果时返回 `DEFERRED(RESULT_PENDING)`，保留两种名额等待回报或超时 |
| 已写给设备、尚未记录 | 同上 | 服务调用不再下发，设备应答或送达使它前进，满 10 分钟仍没有回证为 `COMMAND_DELIVERY_UNKNOWN`。其他类型以同一 `id` 重发，设备在 10 分钟内去重（协议 §4.9）。设备上报或送达先到时行已前进，不再重发 |
| `WriteJobShadow` 成功、尚未记录 | 同上 | 同一 `execution_id` 重做，返回首次结果 |
| 结算已提交、消息尚未确认 | 结束或重试 | 重投时锁行复核：结果相同直接确认，不重复计数、不重复归档 |
| 结算已提交、应答设备之前 | 同上 | 重投时重新应答。超过 30 秒不再应答，设备以同一 `id` 重发得到结果 |
| `PAUSED` 已提交 | `PAUSED` | 之后没有新的占用。已占用的指令按既有规则完成；其他类型租约过期的行在暂停期间不重发，恢复后继续，取消或到达 `end_at` 时随之取消 |
| 展开某页提交之后 | 游标已前进 | 从游标继续 |

旧主在进程停顿后恢复、与新主并存时：占用事务要求 `revision` 未变，旧主的批次作废；第二步在每次发送前检查租约剩余不少于 5 秒，不足则停止。极端情况下两者各发一次同一 `id` 的报文，由设备去重。

### 5.6 结果汇入

| 来源 | 路径 | 裁决 |
|---|---|---|
| 指令状态变化 | `data/group.go` 的 `flush` 锁定一组指令后，对其中 `job_id` 非空的按 `id` 升序一次锁定执行行；`data/change.go` 的 `persist` 在写回指令的同一事务中结算 | 按 `(job_id, device_id)` 定位，`message_id` 必须等于该指令 ID |
| 设备 `thing/job/update` | `command-job` 消费 `req.job` | 见下文 |
| 送达回执 | `command-delivery` 先查指令，未命中时按 `(tenant_id, device_id, message_id)` 查未结束的执行 | `config_push` → `succeeded`；`message`、`ota_upgrade` 仍为 `releasing` 时 → `in_progress`，已为 `in_progress` 时只清除 `delivery_unconfirmed`，`ota_upgrade` 的 `notified_at` 为空时另写 `notified_at` 并把 `next_at` 改为截止，不再重新通知；都未命中才计 `iot_command_reply_unmatched_total` |
| ota 判定 | `ReportJobExecutions` | 见下文 |
| 超时 | 循环扫描 `deadline_at ≤ now` 的 `in_progress`，指令类与 OTA 另含 `releasing` | 每事务 ≤ 1000 行。OTA 即使暂停也按原截止结算。指令类改为对指令调用 `Change.Expire`，由结算带动，避免两张表结论不同。指令已是终态而执行没有跟随时（旧版本曾处理过它），直接按指令的终态结算 |

**指令终态的映射**（「从未写出」指 `sent_at`、`delivered_at`、`unconfirmed_at` 都为空）

| 指令 | 执行 |
|---|---|
| 写出、送达或应答证据首次出现，且未到终态 | `releasing` → `in_progress` |
| `succeeded` | `succeeded` |
| `failed`，应答码非 200 | `failed(COMMAND_REPLY_FAILED)`，应答码与说明写入 `status_details` |
| `failed`，原因为 `DEVICE_OFFLINE` 且从未写出 | 退回 `waiting` |
| `failed`，原因为 `DEVICE_NOT_SUBSCRIBED`、`RATE_LIMITED`、`UNAVAILABLE` 且从未写出 | 退回可放行，规则同第 5.4 节的退避，第 5 次为 `failed` |
| `failed`，原因为 `COMMAND_SUPERSEDED` | `canceled(COMMAND_SUPERSEDED)`，不重试、不计失败率 |
| `failed`，原因为 `DEVICE_DELETED` | `canceled(DEVICE_DELETED)`，不重试、不计失败率、不归档 |
| `failed`，其他原因 | `failed(<原因>)` |
| `expired`，有写出或结果未知的记录 | `timed_out` |
| `expired`，从未写出 | 退回可放行 |

既有指令代码为此改三处：`mayQueue` 对 Job 指令返回 false，因此它们不进入离线队列与 `queued` 状态；`Outcome.failure` 对 Job 指令的「确定未写出」结果返回具体原因，使指令立即结束而不是等待重试，但此前有过结果未知的下发时仍保持 `created`；`finish` 不为 Job 指令登记或取消 `expire` 定时器，到期由循环负责，`SweepDeadline` 仍作为最终检查。结果未知的 Job 指令保持 `created`，与单设备指令按同一规则处理（[command](command.md)第 5.5 节）：服务调用不再下发，只等待回证；属性设置与自定义下行由 `SweepCreated` 在 10 分钟内以同一 ID 重发，先达到 10 次为 `COMMAND_ATTEMPTS_EXHAUSTED`。满 10 分钟仍没有回证都为 `COMMAND_DELIVERY_UNKNOWN`。

**设备上报 `thing/job/update`**

`params`：`jobId`（UUID，必填）、`status`（`IN_PROGRESS`、`SUCCEEDED`、`FAILED`、`REJECTED`）、`progress`（0～100）、`statusDetails`（对象，≤ 4 KiB）、`attempt`（可选）。校验失败应答 460，超限应答 413。

| 执行现状 | 上报 | 处理与应答 |
|---|---|---|
| 没有该执行、属于其他设备、类型不是 `message`，或从未通知过（`notified_at` 与 `last_result` 都为空，且不是 `releasing`） | 任意 | 404，几种情况不区分 |
| 结束 | 与结束状态相同 | 200，不改变任何内容 |
| 结束 | 其他 | 6402 |
| 未结束，`attempt` 有值且不等于当前值 | 任意 | 6402，避免上一次尝试的迟到结果被记到本次 |
| `releasing` 或 `in_progress` | `IN_PROGRESS` | 更新 `progress`、`status_details`，首次写 `device_started_at`。200 |
| `releasing` 或 `in_progress` | `SUCCEEDED`、`FAILED`、`REJECTED` | 结算。设备没有先报 `IN_PROGRESS` 也接受。200 |
| `retrying` 或 `waiting`，曾经通知过 | `SUCCEEDED` | 接受为成功：设备已经完成，不再放行。200 |
| `retrying` 或 `waiting`，曾经通知过 | 其他 | 6402 |

**ota 回报 `ReportJobExecutions`**

每项按 `(tenant_id, job_id, execution_id)` 锁行，各项互不影响，一次请求在一个租户事务内完成。`message_id` 非空且执行未结束，表示当前尝试尚未结束。ota 收到 `CONFLICT` 会清除占用，因此它只表示该次尝试在 command 已经结束，当前尝试尚未结束时的上报一律应用。按下列次序取第一个成立的行：

| 执行现状 | 上报 | 处理与返回 |
|---|---|---|
| 任务类型不是 `ota_upgrade`，或行不存在 | 任意 | `NOT_FOUND` |
| 上报的 `attempt` 不等于当前值 | 任意 | `CONFLICT` |
| 当前尝试已结束 | 与该次结果相同的终态 | `APPLIED`，不重复计数与归档 |
| 当前尝试已结束，执行在等待重试 | `SUCCEEDED` | 接受为成功，不再重试。`APPLIED` |
| 当前尝试已结束 | 其他 | `CONFLICT` |
| 当前尝试未结束 | `SUCCEEDED`、`FAILED` | 结算。`APPLIED` |
| 当前尝试未结束，`releasing` 或 `in_progress` | `IN_PROGRESS` | 更新进度，`releasing` 转 `in_progress`。`APPLIED` |
| 当前尝试未结束，`ready`、`retrying` 或 `waiting` | `IN_PROGRESS` | 只更新进度，不改变状态，因此不会越过在途上限。`APPLIED` |

正常查询触发的回报只能推进已占名额的行。最后一行是防御性处理，不授予查询资格、不分配新的阶段名额。迟到的旧尝试成功不改变当前尝试。重试放行时若 `PrepareUpgrades` 返回 `ALREADY_APPLIED`，执行随即成功。

两处「接受为成功」发生在该次尝试已经归档之后时，只改变执行与计数，不改写归档（契约 §3.4）。

### 5.7 离线等待与唤醒

- **上线**：`command-status` 收到 `ONLINE` 后，在既有 `Queue.NeedsResend` 之外，按 `(tenant_id, device_id)` 查未结束的执行。`waiting` 转为可放行。`NOTIFY` 类的 `in_progress` 把 `next_at` 提前到 `上线时间 + 5 秒`，循环据此重新通知，满足协议「上线时重新下发」。没有未结束执行的设备只多一次索引查询，实测 8719 次/秒（8 并发），重连尖峰为 1700 次/秒。
- **重新通知**：循环在 `RUNNING` 的任务中取 `in_progress` 且 `next_at ≤ now < deadline_at` 的行，以同一 `attempt`、`message_id` 重做第二步。不扣速率、不改截止，没有发送成功时执行也保持 `in_progress`，之后 `next_at = deadline_at`。`ota_upgrade` 从未写出过时例外，次数记在 `release_tries`，按 30、60、120、240 秒退避，之后每 240 秒一次，直到写出、收到回报或到达截止，不因次数多而提前判失败。到截止仍从未写出也没有回报的，超时原因取最后一次未写出的原因，同样计入失败率。`ota_upgrade` 重新调用 `PrepareUpgrades` 取得新地址，`deadline_time = deadline_at + 30 秒`；返回 `ALREADY_APPLIED` 时直接 `succeeded`，返回 `DEFERRED` 或 `SKIPPED` 时不发送，等待 ota 回报或超时。操作本身失效时任务同样转 `PAUSED(OPERATION_INVALID)`。指令类不重新通知，写出之后没有应答的按超时处理。
- **补查**：执行转 `waiting` 的事务提交后，再查一次会话。通知类写回发送结果后也要补查，首次放行和重新通知都适用：会话 epoch 与发送前查到的不同，说明发送途中重新上线过，把 `next_at` 提前到 5 秒后。发送途中的上线事件不会留下记录，因为 `releasing` 的行不处理它，重新通知中的行 `next_at` 又已到期，不补查就会等到写回的退避时刻或截止。epoch 没有变化的不提前，一直在线而未订阅的设备仍按退避重发。
- **对账**：循环每 10 分钟对每个 `RUNNING` 任务按 `(next_at, id)` 键集扫描 `waiting` 行，每页 1000，批量查会话，已在线的转为可放行。它修复进入 DLQ 或被错过的上线事件。对账唤醒占全部唤醒的比例超过 1% 时告警，正常应接近 0。
- 首次放行前的离线行不占任何名额，直到 `end_at` 到期转 `canceled(JOB_ENDED)`。已经放行的设备等待重试期间离线仍保留原阶段编号。

上线事件与放行同时发生时由行锁排序：放行先提交则执行已是 `releasing`，上线处理不修改它；若放行因 `NO_SESSION` 退回 `waiting`，提交后的补查会发现新会话。

### 5.8 重试、失败率与阶段

**重试**：`failed` 与 `timed_out` 可以重试，`rejected` 表示设备拒绝，不重试。每次重试都是新的尝试与新的报文 `id`，`COMMAND_DELIVERY_UNKNOWN` 同样重试，设备可能再执行一次，因此只有创建者设置了 `max_retries` 时才发生。退避为 60 秒起翻倍、上限 1 小时，写入 `next_at`。到期时离线则转 `waiting`。重试占用速率与在途，不占阶段名额。

**失败率**按契约 §6.3 计算。`job.evaluation_round` 从 1 开始，进入新阶段或恢复时加一。尝试结束时：

- 执行行的 `evaluation_round` 小于任务当前轮次：分母加一，结果为失败、超时或拒绝时分子加一，行写入当前轮次。
- 等于当前轮次：分母不变，只按前后两次 `last_result` 的变化调整分子。重试成功即移出。
- `canceled`、跳过，以及首次放行就得出的 `ALREADY_APPLIED` 不参与。重试时得出 `ALREADY_APPLIED` 说明设备最终已是目标版本，按最近一次结果为成功处理。

`job_progress` 每个分片记录自己的轮次，它只约束分母 `evaluated_count` 与分子 `evaluated_failed_count` 两列。写入更大的轮次时，这两列以本次增量重新开始；写入更小的轮次时忽略这两列的增量，因此恢复瞬间仍在提交的旧结果不会混入新区间。各状态计数、`already_applied_count` 与 `released_count` 与轮次无关，任何情况都累加。分子与分母只对轮次等于当前值的分片求和，其余列对全部分片求和。

判定 `evaluated ≥ min_finished 且 evaluated_failed × 100 ≥ failure_threshold_percent × evaluated`，在每个占用事务内、读取计数之后执行；没有可放行的行时，循环每次处理任务同样判定一次，不要求仍有在途执行：最后几台同时结束后在途数已经为 0，其余设备可能都在等待上线或等待重试。阶段内设备全部结束时不再要求 `min_finished`，直接按比例判定一次，否则 5 台设备的首个阶段全部失败也会自动进入下一阶段。这次判定仍要求 `evaluated ≥ 1`：在已收尾的阶段上恢复时新一轮还没有样本，按 0 ÷ 0 判定会让任务恢复后立即再次暂停。没有阶段或已放开全部设备时不做收尾判定。

触发时写 `PAUSED(FAILURE_RATE)`，并把当时的 `evaluated`、`evaluated_failed`、`released_count`、`in_flight` 与时刻存入 `trip_*` 列。之后在途执行继续到结束，重试行停留在 `retrying`。

**可断言的保证**（供验收与 e2e 使用）：

- 读到任务为 `PAUSED` 之后，`released_count` 不再增加。因为占用事务与暂停争用同一行锁。
- `trip_released_count ≤ trip_evaluated_count + 本轮之前已放行数 + 放行后被取消的设备数 + max_in_flight`。被取消的设备保留 `stage_index`，但不计入 `evaluated`。
- `trip_evaluated_failed_count × 100 ≥ 阈值 × trip_evaluated_count`，且后者不小于 `min_finished`，阶段收尾判定除外。
- `simulator` 记录的 `/ota/device/upgrade`、`thing/job/notify` 不同 `id` 数，等于实际写出过的尝试数。`max_retries = 0` 时即 `released_count` 中实际写出的设备数。OTA 另按设备 ID 对升级通知和非空查询应答取并集，核对收到参数的设备都保留 `stage_index`，并集大小不超过 `released_count` 和当前累计目标。

**阶段**：`stage_index` 从 0 开始，累计目标为 `T(i)`。当 `released_count ≥ T(i)` 且 `retrying + releasing + in_progress = 0`（已放行的设备全部结束，等待上线的不算）时，记录 `stage_drained_at`；满足 `observe_duration` 且未触发阈值后，`AUTO` 进入下一阶段，`MANUAL` 转 `PAUSED(STAGE_COMPLETED)`，恢复即进入下一阶段。离线设备太多导致阶段名额一直填不满时，用户可以先暂停，再以 `advance_stage = true` 恢复。`stage_index` 的推进规则见第 4.1 节，参数的限制见第 7.1 节。

#### TLA+ 模型

[UpgradeStage](tla/ota/UpgradeStage.tla) 的[名额保留场景](tla/ota/UpgradeStage.charged.cfg)以两台设备、一个名额、一次租约接管、至多两次尝试探索 1704 个不同状态。阶段计数、已取得参数的设备数均不超过一，可查询的占用始终计入阶段。覆盖准备晚到、应答丢失、通知未写出、主动查询和取消，不含跨阶段、计时精度与实际下载。反例见[验证附录](tla/ota/README.md#灰度阶段内可取得升级的设备数)。[JB-3](../0361-job-state.md) 已实现名额规则，尚未接入 JB-6、JB-8。未写出后的退避重发是评审时增加的，现有 `start` 与 `Redeliver` 仍把下次通知推到截止时刻，由 JB-6 修改。模型只检查安全性质，发现不了漏发。上线条件见第 1.2 节。

### 5.9 授权快照与复核

| 时点 | 依据 | 作用 |
|---|---|---|
| 展开、持续型纳入 | 创建时的范围快照 `scope_json`，恢复后也不变 | 目标集合不会因为换了授权人而扩大 |
| 每批放行，以及租约恢复与重新通知 | 授权人**当前**的权限，放行时另按当前范围核对设备 | 降权、调岗、停用后立即收缩 |

两次过滤先后进行，结果就是交集，不需要比较范围大小。

- 复核使用 `iamclient.GrantLeases.Check`，权限集合与创建时相同，不带 `expected_epochs`。规则动作要求代次不变，是因为它代表一份冻结的授权；任务由人发起并持续数小时，同租户任何角色变化都会改变代次，若据此暂停会误停全部任务。这里只要求授权人此刻仍有权限。
- APP 授权人另须原密钥有效且 `app_revision` 未变，这是 iam 对 APP 复核的固定要求（[`grant_review.go`](../../services/iam/internal/biz/grant_review.go) 的 `matches`）。修改或停用应用、密钥删除或到期后，任务会暂停，由有权限的主体恢复。
- 租约 `Valid()` 期间（5 秒）复用同一结果。`dom.iam.permission.changed`、应用变更、令牌吊销和租户停用的广播会使它提前失效。因此撤权后最迟 5 秒停止放行。
- `allowed = false` 或租户停用：任务转 `PAUSED(AUTHORIZATION_REVOKED)`，由有权限的用户恢复。iam 不可用：本轮不放行，不沿用过期结论，也不改变任务状态。
- `ResumeJob` 把授权人改为恢复者，先以恢复者按创建时的权限集合复核。恢复者因此还须持有 `command:job:create` 与附加权限，不满足时返回 `PERMISSION_DENIED`，任务保持暂停。非 `ALL` 范围的用户只能看到并恢复自己创建的任务，所以恢复者的范围不会比创建者更窄而误取消大量执行。

### 5.10 持续型任务

- 只接受 DSL、分组与产品目标。条件中不允许 `state`、`activate_time` 与 `firmware_version`，它们的变化不发布 `device.updated`（契约 §7.2），创建时返回 `INVALID_ARGUMENT` 并指明字段。动态分组的条件同样检查，依据 `ResolveDeviceTargets` 首页返回的分组定义。版本筛选用 `ota_upgrade` 的 `source_versions`。
- 不支持 `stages`，百分比没有固定的分母。速率、窗口、在途与失败率照常生效。
- 每个（产品，模块）最多一个未结束的持续型 `ota_upgrade` 任务，由唯一索引保证，冲突返回 `JOB_CONTINUOUS_CONFLICT`。否则两个任务会让设备在两个版本之间来回升级。
- **纳入**：`command-dom-device` 收到事件后读取该租户未结束的持续型任务。`device.updated` 的 `changed_fields` 与条件引用的字段没有交集、且不含 `existence` 时跳过，字段 `department` 对应 `department_id`。`group.members_changed` 只处理目标或条件引用了该分组的任务，取 `added_ids`。其余以事件中的设备 ID（≤ 500）作 `candidate_device_ids` 调用 `ResolveDeviceTargets(filter 或 group)` 取交集，按第 5.2 节第 3～5 步写入。插入事务对任务行加 `FOR SHARE`，核对状态为 `resolving`、`running` 或 `paused` 且未到 `end_at`。展开途中也要纳入：设备在游标越过它之后才满足条件时，只有事件能带来它。
- **重扫**：`full_refresh = true`、分组定义变化、每 24 小时，以及某条事件最后一次投递仍失败时，置 `rescan_requested`。循环清空游标从头分页，唯一约束吸收已有行。定义变化后条件不再合法、分组被删除，或行数超过 `jobs.max_targets` 时，任务转 `PAUSED(TARGET_INVALID)`，已有执行保留。
- 一台设备在一个任务中只执行一次。离开目标不撤销已有执行，再次加入不重跑。
- **10 秒的构成**（推算）：device outbox ≤ 1 秒，投递与处理 ≤ 1 秒，解析 ≤ 1 秒，循环空闲间隔 ≤ 3 秒，余量 4 秒用于 `RATE_LIMITED` 重试。

### 5.11 网关在途上限

子设备共用网关的一条连接，网关通常也不能同时升级很多台。会话条目 `gw` 非空时，放行按 `(job_id, gateway_id)` 统计 `releasing` 与 `in_progress` 的行数，达到 `max_in_flight_per_gateway` 的候选推迟 30 秒（只改 `next_at`），不占名额。统计在任务行锁内执行，因此单个任务内是精确的；多个任务同时操作同一网关时上限分别计算。推迟而不是跳过，是为了不让一个大网关的 1500 台子设备长期占住候选队列前端。

占用时把 `gateway_id` 写入执行行，并填入 `DownlinkMessage.gateway_id`（C-N-3）。子设备登录、网关掉线的状态事件由 [p4-gateway.md](p4-gateway.md) 定义，子设备上线同样产生 `ONLINE`，唤醒路径不变。

### 5.12 CSV 目标

1. `CreateJobTargetUpload` 写 `job_target_upload` 行，返回 `iot-exports/{tenantId}/command/uploads/{id}.csv` 的预签名 PUT，有效 15 分钟，长度与类型签入 URL。上限 32 MiB、100 万行。每租户未到期且未被任务引用的上传不超过 20 个，在租户级事务锁内计数，超出返回 `QUOTA_EXCEEDED`（`quota=job_target_uploads_per_tenant`），防止反复上传占满对象存储。
2. 文件为 UTF-8，可带 BOM，首行 `deviceName`，每行一个设备名，不允许其他列、空行与引号。
3. `CreateJob` 核对上传者等于调用者、对象存在，流式读取一遍，不整体载入内存：校验格式、行数，计算 SHA-256 并存入任务。格式错误返回 `JOB_TARGET_INVALID`，metadata 带首个错误行号。
4. 展开时一次读入内存，核对摘要后按行号每 1000 行一页解析，页内去重。游标为行号。全进程同一时刻只处理一个 CSV，内存上界 32 MiB。上传地址在有效期内可以重复写入，摘要不符时任务以 `JOB_TARGET_INVALID` 结束，不会按被替换的内容执行。
5. 展开完成后删除对象。未被引用或引用任务已取消的对象由循环在 7 天到期后删除，不依赖桶生命周期。

### 5.13 验证任务

`ota_upgrade` 且 `purpose = VERIFY` 用少量测试设备走完整流程，通过后升级包才能批量发布。约束：

- 目标只能是 `device_ids`，1～20 台；一次性，不接受 `CONTINUOUS`；不允许 `stages` 与 `window`；`max_in_flight` ≤ 20；默认 1 天结束。违反时返回 `INVALID_ARGUMENT` 并指明字段。
- 创建时经 `GetUpgradePackage` 核对包状态：`VERIFY` 要求 `UNVERIFIED` 或 `VERIFIED`，`DEPLOY` 要求 `VERIFIED`，不符返回 `JOB_REFERENCE_NOT_READY`。之后状态变化由 `PrepareUpgrades` 拒绝并使任务暂停。
- 结果由 ota 根据 `dom.command.job.changed` 的 `purpose`、`ref`、`state`、`counts` 判定，command 不解释。`counts.already_applied` 单独给出，因为设备原本就是目标版本不能证明升级包可用。权限与普通升级相同，仍需 `ota:package:deploy`。

### 5.14 暂停、恢复、取消与结束

| 操作 | 允许的状态 | 行为 |
|---|---|---|
| `PauseJob` | `SCHEDULED`、`RESOLVING`、`RUNNING` | 已是 `PAUSED` 时返回当前任务。停止展开、放行、重试与重新通知。超时、结果汇入继续 |
| `ResumeJob` | `PAUSED` | 见第 4.1 节。已过 `end_at` 返回 `JOB_STATE_CONFLICT` |
| `CancelJob(force=false)` | 未结束 | 取消 `waiting`、`ready` 与 `retrying`；`releasing` 等第二步得出结果，非指令类租约到期仍无结果的直接取消；`in_progress` 走到自然结束 |
| `CancelJob(force=true)` | 未结束，含 `CANCELING` | 另外取消 `releasing` 与 `in_progress`。已写出的报文不能撤回，设备之后上报得到 6402。尚未写出且没有下发租约的指令同时置 `canceled`，不再重发 |
| 到达 `end_at` | 循环 | 停止展开，按 `force=false` 的规则取消，原因 `JOB_ENDED`，在途结束后 `COMPLETED`。暂停中的任务同样处理 |

取消每事务 1000 行，实测 100 万行约 17 秒。`features.jobs` 关闭时，循环只做超时、取消与结束，任务状态不变，重新打开后继续。

### 5.15 设备删除与租户注销

由 `command-dom-purge` 核实后调用（[清理与注销](p4-purge.md)），本文提供两个用例：

- `DropDevice(tenant, device)`：该设备全部未结束的执行转 `canceled(DEVICE_DELETED)`，**不写归档**，避免 data 删除子表之后又被迟到的归档重建。它先于「把该设备 `created`、`queued` 的指令转为 `failed(DEVICE_DELETED)`」执行，指令随后结算时执行已经结束，不再改变。已发出的指令结果未知，由自身超时终结。已结束的执行保留到任务到期。
- `DropTenant(tenant)`：把全部未结束的任务以强制方式取消，并等待它们进入终态，`features.jobs` 关闭时同样执行。之后由 `pkg/purge` 按清单先删上传对象，再以 `command_purge` 按 `job_execution`、`job_progress`、`job_target_upload`、`job` 的顺序分批删行。

产品清理不结束任务：产品下已没有设备，未结束的执行已随设备清理取消，一次性任务随之完成，持续型任务由用户取消。

## 6. 数据模型

### 6.1 实体关系

```mermaid
erDiagram
  job ||..o{ job_execution : "逻辑关联 job_id"
  job ||..o{ job_progress : "逻辑关联 job_id"
  job |o..o| job_target_upload : "逻辑关联 target_upload_id"
  job_execution |o..o| command : "逻辑关联 message_id = command.id"
  job {
    uuid id PK "UUIDv7，毫秒前缀为创建时间"
    uuid tenant_id "租户，RLS"
    text type "操作类型"
    text state "任务状态"
    timestamptz rollout_tat "速率游标"
    bigint revision "行版本"
  }
  job_execution {
    uuid id PK "执行 ID"
    timestamptz job_created_at PK "分区键，由 job_id 推出"
    uuid job_id "逻辑关联 job.id"
    uuid device_id "设备"
    text state "执行状态"
    integer attempt "当前或最后一次尝试"
    timestamptz next_at "循环下次处理的时刻"
    uuid message_id "本次尝试的指令或通知 ID"
  }
  job_progress {
    uuid id PK "记录 ID"
    uuid job_id "逻辑关联 job.id"
    integer shard "0 到 15"
    integer evaluation_round "本分片的评估轮次"
  }
  job_target_upload {
    uuid id PK "上传 ID"
    text object_key "对象键"
    timestamptz expire_at "清理时间"
  }
  command {
    uuid id PK "指令 ID"
    uuid job_id "来源任务，单设备指令为空"
  }
```

### 6.2 `job`

租户级，RLS，不分区。另有必备列 `created_at`、`updated_at`、`created_by`、`updated_by`（均非空）。`created_at` 必须等于 `idgen.Timestamp(id)`，精度为毫秒，因为它同时是执行表的分区定位依据。

| 列 | 类型 | 约束与说明 |
|---|---|---|
| `id`、`tenant_id` | `uuid NOT NULL` | 主键 `pk_job (id)` |
| `display_name` | `text NOT NULL` | 1～256 字节 |
| `type` | `text NOT NULL` | `ck_job_type`：六种操作类型 |
| `purpose` | `text NOT NULL` | `deploy`、`verify`，非 OTA 固定 `deploy` |
| `product_id` | `uuid NULL` | `ck_job_product`：属性、服务、配置、OTA 必填。为空表示跨产品 |
| `reference_id` | `uuid NULL` | 升级包或配置的 ID，其他类型为空 |
| `module` | `text NOT NULL` | OTA 模块名，其他类型为空串 |
| `operation_json` | `text NOT NULL` | 冻结的操作参数，保存原始 JSON，`IS JSON OBJECT` 且 ≤ 65536 字节。不用 `jsonb`，理由见第 6.3 节 |
| `target_kind` | `text NOT NULL` | `filter`、`group`、`product`、`device_ids`、`device_names`、`csv` |
| `target_json` | `jsonb NOT NULL` | 目标与创建时的分组快照，≤ 128 KiB |
| `target_upload_id`、`target_sha256` | `uuid NULL`、`bytea NULL` | 仅 CSV，摘要 32 字节 |
| `selection` | `text NOT NULL` | `snapshot`、`continuous` |
| `authorizer_type`、`authorizer_id` | `text NOT NULL`、`uuid NOT NULL` | `user` 或 `app`，当前授权人 |
| `access_key_ref`、`app_revision` | `uuid NULL`、`bigint NULL` | 仅 APP，`ck_job_authorizer` 要求与类型一致 |
| `required_permissions` | `text[] NOT NULL` | 1～4 个 |
| `scope_json` | `jsonb NOT NULL` | 创建时范围快照 |
| `start_at`、`end_at` | `timestamptz NOT NULL`、`NULL` | `end_at` 为空表示不限，仅持续型 |
| `window_days` | `smallint[] NULL` | 0～6，周日为 0，空表示每天 |
| `window_start_minute`、`window_end_minute`、`window_time_zone` | `integer NULL`、`integer NULL`、`text NOT NULL` | 同时有值或同时为空 |
| `rate_per_minute`、`max_in_flight`、`max_in_flight_per_gateway`、`execution_timeout_seconds`、`max_retries`、`failure_threshold_percent`、`min_finished` | `integer NOT NULL` | 范围见第 3.3 节，逐列 `CHECK` |
| `stages_json` | `jsonb NULL` | 阶段列表 |
| `state`、`pause_reason`、`error_reason` | `text NOT NULL` | `pause_reason` 仅 `paused` 非空。`error_reason` ≤ 63 字节，只在操作或目标失效时非空 |
| `cancel_force` | `boolean NOT NULL` | 取消方式 |
| `revision` | `bigint NOT NULL` | 每次改行加一，供占用事务与事件排序 |
| `stage_index`、`stage_drained_at` | `integer NOT NULL`、`timestamptz NULL` | 当前阶段与观察起点 |
| `evaluation_round` | `integer NOT NULL` | 从 1 开始 |
| `rollout_tat` | `timestamptz NULL` | 速率游标 |
| `resolve_cursor`、`resolve_started_at`、`resolved_at` | `text NULL`、`timestamptz NULL` × 2 | 展开进度 |
| `rescan_requested`、`next_rescan_at`、`next_reconcile_at` | `boolean NOT NULL`、`timestamptz NULL` × 2 | 重扫与对账 |
| `excluded_count` | `bigint NOT NULL` | 展开时剔除的数量 |
| `trip_evaluated_count`、`trip_evaluated_failed_count`、`trip_released_count`、`trip_in_flight_count`、`tripped_at` | `bigint NULL` × 4、`timestamptz NULL` | 最近一次熔断的快照 |
| `next_run_at` | `timestamptz NULL` | 循环下次处理的时刻，结束后为空 |
| `started_at`、`finished_at` | `timestamptz NULL` | 首次展开与结束时间 |

| 索引 | 定义 | 用途 |
|---|---|---|
| `idx_job_next_run_at_id` | `(next_run_at, id) WHERE next_run_at IS NOT NULL` | 循环扫描 |
| `idx_job_tenant_id_created_at_id` | `(tenant_id, created_at DESC, id DESC)` | 列表 |
| `idx_job_tenant_id_open` | `(tenant_id, selection, id) WHERE finished_at IS NULL` | 限额计数、持续型任务查找、注销清理 |
| `uk_job_continuous_ota` | `UNIQUE (tenant_id, product_id, module) WHERE type='ota_upgrade' AND selection='continuous' AND finished_at IS NULL` | 每个产品模块一个持续型升级 |
| `uk_job_config_push_open` | `UNIQUE (tenant_id, product_id) WHERE type='config_push' AND finished_at IS NULL` | 每个产品一个未结束的配置推送，暂停与取消中的任务同样占用 |
| `idx_job_finished_at_id` | `(finished_at, id) WHERE finished_at IS NOT NULL` | 到期清理 |

`next_run_at` 只表达粗粒度等待：未开始时为 `start_at`；`RUNNING` 的任务在窗口关闭且没有在途执行时，为下次打开时刻与 `end_at` 中较早的一个；其余为当前时间。任务状态改变时在同一事务内重新计算。窗口关闭而仍有在途执行时继续处理，否则超时与熔断要等到窗口再次打开。

两次处理之间的间隔由循环放在内存，不为此更新任务行：

- `RUNNING` 或 `CANCELING` 且有 `releasing`、`in_progress` 的任务，每个 `jobs.interval` 处理一次，不退避。结果随时可能使失败率达到阈值，退避会使暂停晚于 3 秒的目标。在途数降为 0 后的下一个周期仍处理并判定一次，之后才开始退避，也才按窗口计算 `next_run_at`。
- 其他任务空闲时按 1、2、3 秒退避，暂停的任务为 5 秒。
- 每秒扫描读到的任务状态与上次不同时，立即处理并重新开始退避，因此由其他副本受理的恢复与取消在 1 秒内生效。换主后从 1 秒开始。

### 6.3 `job_execution`

租户级，RLS，按 `job_created_at` 月分区。分区键取任务的创建时间而不是执行自己的创建时间：PostgreSQL 的唯一约束必须包含分区键，只有这样才能保证「同一任务每台设备一行」。

| 列 | 类型 | 约束与说明 |
|---|---|---|
| `id` | `uuid NOT NULL` | 执行 ID，主键 `pk_job_execution (id, job_created_at)` |
| `tenant_id`、`job_id` | `uuid NOT NULL` | — |
| `job_created_at` | `timestamptz NOT NULL` | 由 `job_id` 推出 |
| `device_id`、`product_id` | `uuid NOT NULL` | 展开时写入 |
| `device_name` | `text NOT NULL` | 1～64 字节，组成会话键与 Topic。`productKey` 由产品缓存取得，不重复保存 |
| `gateway_id` | `uuid NULL` | 最近一次放行时所在的网关，直连为空 |
| `state` | `text NOT NULL` | `ck_job_execution_state`：第 4.2 节十种 |
| `error_reason` | `text NOT NULL` | ≤ 63 字节。成功时为空串，设备已是目标版本时为 `ALREADY_APPLIED`。未结束时为最近一次没能写出或被推迟的原因，如 `VERSION_NOT_REPORTED`，写出后清空 |
| `attempt` | `integer NOT NULL` | ≥ 0，0 表示从未放行 |
| `release_tries` | `integer NOT NULL` | 本次尝试中未能写出的次数，用于退避与第 5 次后结束。`ota_upgrade` 准备成功后只用于退避，不因次数结束 |
| `deferred_count` | `integer NOT NULL` | 本次尝试中被 ota 推迟的次数，只用于退避 |
| `last_result` | `text NULL` | 最近一次尝试的结果 |
| `evaluation_round` | `integer NOT NULL` | 最近一次计入失败率的轮次，0 表示从未 |
| `stage_index` | `integer NULL` | 首次放行所在的阶段，空表示未放行 |
| `next_at` | `timestamptz NULL` | 各状态的含义见下 |
| `deadline_at` | `timestamptz NULL` | 本次尝试的截止 |
| `message_id` | `uuid NULL` | 本次尝试的指令 ID 或通知 mid |
| `delivery_unconfirmed` | `boolean NOT NULL` | 是否没有得到写出回执 |
| `conflict_job_id` | `uuid NULL` | 被其他升级任务占用时的任务 ID |
| `progress` | `integer NOT NULL` | 0～100 |
| `status_details_json` | `text NULL` | 设备或 ota 提供的详情，保存原始 JSON，`IS JSON OBJECT` 且 ≤ 4096 字节 |
| `notified_at`、`device_started_at`、`finished_at` | `timestamptz NULL` | 本次尝试最近一次写出、本次尝试设备首次报告开始、执行结束 |
| `created_at`、`updated_at`、`created_by`、`updated_by` | 必备列 | 主体固定为 `system:command` |

`next_at` 表示循环下次需要处理该行的时刻：`ready`、`retrying` 为可放行时间；`releasing` 为租约到期（指令类为指令截止）；`in_progress` 为截止，或重新通知时间（重连后，以及 `ota_upgrade` 没有写出时）；`waiting` 与结束状态为空。

`operation_json` 与 `status_details_json` 只保存和转发，不在库中查询，因此用文本列。`jsonb` 会拒绝合法的 `\u0000`，还会改变长度：实测 4087 字节的紧凑数组转为 `jsonb` 后文本为 6127 字节，`1e4000` 展开为 4001 位数字。设备报文只要含有这些内容，结算就会反复失败并进入死信。这是 PG-17 的例外，随 JB-14 登记。

| 索引 | 定义 | 用途 |
|---|---|---|
| `uk_job_execution_job_id_device_id` | `UNIQUE (job_id, device_id, job_created_at)` | 每台一行、全部明细按设备翻页 |
| `idx_job_execution_job_id_state_next_at_id` | `(job_id, state, next_at, id)` | 选取候选、租约恢复、超时、对账、取消，以及按状态翻页。一个索引承担循环的全部扫描 |
| `idx_job_execution_tenant_id_device_id_open` | `(tenant_id, device_id) WHERE state IN ('waiting','ready','retrying','releasing','in_progress')` | 上线唤醒、送达匹配、设备删除 |

除唤醒路径不知道任务、需要逐分区查找外，全部语句都带 `job_created_at` 等值条件。`fillfactor` 保持默认，因为状态列在索引中，状态迁移本来就不能走 HOT。

### 6.4 `job_progress`

租户级，RLS，不分区，`fillfactor = 50`。主键 `pk_job_progress (id)`，唯一索引 `uk_job_progress_job_id_shard (job_id, shard)`。列为 `tenant_id`、`job_id`、`shard`（0～15）、`evaluation_round`，以及下表的 `bigint NOT NULL` 计数与必备列。

| 计数列 | 一行执行贡献 1 的条件 |
|---|---|
| `waiting_count`、`ready_count`、`retrying_count`、`releasing_count`、`in_progress_count`、`succeeded_count`、`failed_count`、`timed_out_count`、`rejected_count`、`canceled_count` | `state` 等于对应值 |
| `already_applied_count` | `state` 为 `succeeded` 且 `error_reason` 为 `ALREADY_APPLIED` |
| `released_count` | `stage_index` 非空 |
| `evaluated_count` | `evaluation_round` 等于当前轮次 |
| `evaluated_failed_count` | 同上，且 `last_result` 为 `failed`、`timed_out`、`rejected` |

`biz/job` 用一个纯函数 `Contribution(row, round)` 计算上表，每次变更的增量为「新行 − 旧行」。总数为十个状态之和。事务内按 `(job_id, shard)` 汇总后用一条 `INSERT … ON CONFLICT DO UPDATE` 累加。轮次比较写在同一语句中，只作用于 `evaluated_count` 与 `evaluated_failed_count`：分片轮次较小时，这两列以本次增量重新开始，并更新分片轮次；分片轮次较大时，忽略这两列的增量。其余列任何情况都累加，否则轮次变化会丢掉状态计数，任务无法结束，在途上限也会失准。分片号取副本实例 ID 的哈希模 16，每个副本固定写一个分片，副本之间不争用。个别分片的计数可以为负，只有总和有意义。

### 6.5 其他表

**`job_target_upload`**（租户级，RLS）：`id`、`tenant_id`、`object_key text`（≤ 512 字节）、`size_bytes bigint`（1～33554432）、`expire_at timestamptz`（创建后 7 天）、`job_id uuid NULL`、必备列。索引 `idx_job_target_upload_expire_at_id (expire_at, id)`，`idx_job_target_upload_tenant_id_unused (tenant_id, id) WHERE job_id IS NULL`。

**`command` 增加列**：`job_id uuid NULL`，只加列、不改写已有行。它让结算在锁定指令时就知道是否属于任务，单设备指令不增加任何查询。按 PG-34 逻辑外键列应有索引，这里不建：没有按 `job_id` 查指令的语句，方向总是从执行行的 `message_id` 到指令主键。在改动记录中登记这一例外。[配额与计量](p4-quota.md)的排队部分索引引用本列，其迁移排在本列之后。

### 6.6 加锁顺序与写合并

全部写路径遵守 `job → command → job_execution（按 id）→ job_progress（按 job_id, shard）`。

- 占用、展开、纳入与取消锁任务行；结算只对 `job` 做不加锁读取，取得策略、状态与当前轮次。
- 一个合并事务可能结算多条指令。执行行在锁定全部指令之后、应用任何变更之前按 `id` 一次锁定，与 `loadRules` 同一位置。若在 `persist` 中逐条锁定，次序取决于应答到达的先后，会与第二步的批量更新互相等待。
- 强制取消先不加锁读出执行对应的指令 ID，再按上述次序加锁并复核状态。
- 结算读到任务仍在运行并安排了重试，而取消随后提交：取消循环按状态反复扫描，会取走这一行。未结束的行不会变成新的行，所以 `CANCELING` 一定能清空。
- 任务相关的写入使用第二个 `writeGroups` 实例与独立连接池 `db_jobs`，合并规则与既有实现相同（同一租户最多 128 项一个事务）。只有「指令状态变化带动执行结算」发生在既有合并器中，因为应答到达时还不知道指令来自哪里；它给每条 Job 指令增加一次按唯一键的更新，并在事务末尾合并写一次计数。

### 6.7 角色、分区与保留

- `command_app`：上述表的 `SELECT, INSERT, UPDATE, DELETE`，撤销 `TRUNCATE`。`job_execution` 的分区同样授权并启用 RLS，登记在 `PartitionSpecs`。
- `command_platform`：`job` 的 `SELECT (id, tenant_id, state, next_run_at, finished_at, created_at, selection)`，`job_target_upload` 的 `SELECT (id, tenant_id, expire_at)`。只用于找出要处理的租户与 ID，写入全部回到租户事务。登记为 PG-28 平台任务 `jobs.command`。
- `command_purge`：由[清理与注销](p4-purge.md)登记。
- 迁移作业只预建 `job_execution`，不卸载执行分区。常驻进程在 `finalize.command` 的分区维护期间使用平台账号，按 UUIDv7 主键的 UTC 月份范围核对是否仍有任务。同一次查询核对主库、实际角色和平台读取权限，防止把租户隔离后的空集误作可卸载依据。数据库约束要求 `job.created_at` 和 `job_execution.job_created_at` 等于任务 ID 的毫秒前缀。跨月误写会被拒绝。
- 保留 `jobs.retention`，默认 90 天，从任务结束起算，最短 30 天。循环每小时删除到期任务：该月分区内仍有未结束的任务时，先按 1000 行一批删除本任务的执行，再删任务行；否则只删任务行，执行随分区卸载。`PartitionSpec.BeforeDetach` 在该月已没有任何 `job` 行时才返回 true。长期运行的持续型任务因此不会让同月的其他历史数据无限保留。

## 7. API

proto 新增 `api/proto/iot/command/v1/job_service.proto`、`job.proto`、`events.proto`，内部方法加在既有 `internal_service.proto`。

### 7.1 北向 `iot.command.v1.JobService`

| 方法 | HTTP | 权限码 | 幂等 |
|---|---|---|---|
| `CreateJob` | `POST /api/v1/jobs` | `command:job:create` 与操作的附加权限 | `request_id` / `Idempotency-Key` |
| `GetJob` | `GET /api/v1/jobs/{job}` | `command:job:read` | 只读 |
| `ListJobs` | `GET /api/v1/jobs` | `command:job:read` | 只读 |
| `PauseJob` | `POST /api/v1/jobs/{job}:pause` | `command:job:pause` | 已暂停时返回当前任务 |
| `ResumeJob` | `POST /api/v1/jobs/{job}:resume` | `command:job:resume`，另需 `command:job:create` 与操作的附加权限（第 5.9 节） | 已在运行时返回当前任务 |
| `CancelJob` | `POST /api/v1/jobs/{job}:cancel` | `command:job:cancel` | 已在取消或已取消时返回当前任务，`force` 由 false 变 true 时生效 |
| `ListJobExecutions` | `GET /api/v1/jobs/{job}/executions` | `command:job:read` | 只读 |
| `CreateJobTargetUpload` | `POST /api/v1/jobTargetUploads` | `command:job:create` | `request_id` |

全部接受 USER 与 APP 主体，变更方法 `audit: true`。APP 密钥的权限范围同样要求包含附加权限。

**`ResumeJob` 的 `advance_stage`**：布尔，默认 `false`，为真时恢复的同时进入下一阶段。任务没有 `stages` 时返回 `INVALID_ARGUMENT` 并指明字段；尚未展开完，或已经放开全部设备时返回 `JOB_STATE_CONFLICT`。任务已在运行时直接返回当前任务，不推进阶段，因此重复提交同一请求不会多跳一个阶段。

**`Job` 关键字段**：`name`、`display_name`、`operation`（oneof，第 3.1 节六种）、`product`、`target`（oneof，第 3.2 节六种）、`selection`、`schedule`、`rollout`（速率、在途、网关在途、超时、重试、阶段）、`failure_policy`、`state`、`pause_reason`、`error_reason`、`target_summary`、`statistics`、`rollout_status`、`authorizer`、`creator`、`create_time`、`start_time`、`finish_time`、`update_time`。

- `statistics`：`total`、`queued`、`waiting_online`、`in_progress`、`succeeded`、`failed`、`timed_out`、`rejected`、`canceled`、`already_applied`、`excluded`。`already_applied` 含在 `succeeded` 中，`queued` 含 `waiting_online`，`in_progress` 不含放行中。
- `rollout_status`：`stage_index`、`released_count`、`in_flight_count`、`evaluation_round`、`evaluated_count`、`evaluated_failed_count`、`last_trip{evaluated_count, evaluated_failed_count, released_count, in_flight_count, trip_time}`。它与 `state` 在同一快照读出，是失败率熔断的断言接口。
- 不返回 `etag`：没有更新方法，`revision` 随每次放行变化，不适合给调用方做并发控制。

**`JobExecution`**：`name = jobs/{job}/executions/{execution}`、`device`、`device_name`、`state`、`queue_state`（`WAITING_ONLINE`、`READY`、`RETRYING`、`RELEASING`）、`attempt`、`progress`、`status_details`、`error_reason`、`conflict_job`、`command`（指令类）、`delivery_unconfirmed`、`notify_time`、`deadline_time`、`finish_time`。

**列表**：`ListJobs` 支持 `state`、`type`、`product`、`create_time` 过滤，`page_size` ≤ 100，支持 `skip` 与 `total_size`（租户内任务数受限额与保留期约束）。列表中的任务只给出操作类型与目标种类，不含 `operation` 与 `target` 的内容，避免 100 项超过 4 MiB 响应上限。`ListJobExecutions` 只支持 `page_token`，`page_size` ≤ 500，过滤条件为 `state` 或 `device` 二选一。按状态翻页时，翻页期间改变状态的行可能遗漏或重复，方法注释写明；不带条件时按设备 ID 翻页，不受影响。

**可见性**：数据范围不是 `ALL` 的用户只能看到、操作自己创建的任务，其他任务一律返回 `JOB_NOT_FOUND`。

### 7.2 内部方法

| 方法 | 调用方与权限码 | 约束 |
|---|---|---|
| `ReportJobExecutions` | ota，`command:jobExecution:report` | 契约 §4.3，1～100 项，返回值见第 5.6 节。`status_details` ≤ 4 KiB |
| `BatchGetTenantUsage` | data，`command:tenantUsage:read` | 契约 §4.4，键为 `active_jobs_per_tenant`、`continuous_jobs_per_tenant`、`queued_commands_per_tenant`。前两项按 `idx_job_tenant_id_open` 计数，第三项的口径与索引见[配额与计量](p4-quota.md) §6.4。逐租户使用应用账号的只读短事务 |

`conf/validate.go` 的 `internal.callers` 由只允许 rule 改为按调用方登记的权限表：rule 两项、ota 一项、data 一项；`principal_token.keys` 的校验同样加入 ota 与 data。未登记的组合仍在启动时拒绝。

command 作为调用方新增 `ota.GetUpgradePackage`、`ota.PrepareUpgrades`、`device.WriteJobShadow`、`device.BuildConfigPush`、`iam.BatchGetTenantQuotas`。iam 的 `reviewablePermission`（`services/iam/internal/biz/grant_review.go`）在 command 分支增加 `command:job:create`、`device:productConfig:publish`、`device:deviceShadow:update`、`ota:package:deploy`。不加入 `commandPermission`，rule 分支也使用这个函数，而契约第 4.2 节只给 rule 增加 `device:deviceShadow:update`。

### 7.3 错误

`CommandErrorReason` 从 40 起追加：

| reason | gRPC / HTTP | 场景 |
|---|---|---|
| `JOB_NOT_FOUND = 40` | `NOT_FOUND` / 404 | 不存在、过期、属于他租户或不可见 |
| `JOB_STATE_CONFLICT = 41` | `FAILED_PRECONDITION` / 400 | 当前状态不允许该操作，metadata `state` |
| `JOB_TARGET_INVALID = 42` | `INVALID_ARGUMENT` / 400 | 目标为空列表、分组不存在、CSV 格式错误，metadata `line` 或 `field` |
| `JOB_TARGET_TOO_LARGE = 43` | `INVALID_ARGUMENT` / 400 | 超过 `jobs.max_targets`，metadata `limit` |
| `JOB_REFERENCE_NOT_READY = 44` | `FAILED_PRECONDITION` / 400 | 升级包状态不允许该用途，或配置不是当前生效版本 |
| `JOB_CONTINUOUS_CONFLICT = 45` | `ALREADY_EXISTS` / 409 | 已有同产品同模块的持续型升级，metadata `job` |
| `JOB_UPLOAD_NOT_READY = 46` | `FAILED_PRECONDITION` / 400 | 上传不存在、未完成、已过期或不是本人上传 |
| `JOB_DISABLED = 47` | `FAILED_PRECONDITION` / 400 | `features.jobs` 未打开 |
| `JOB_CONFIG_PUSH_CONFLICT = 48` | `ALREADY_EXISTS` / 409 | 该产品已有未结束的配置推送任务，metadata `job` |

限额不足用公共的 `QUOTA_EXCEEDED`，metadata 带 `quota` 与 `limit`。参数不合法用 `INVALID_ARGUMENT` 与 `field.*`。

### 7.4 只出现在记录中的原因

| reason | 状态 | 含义 |
|---|---|---|
| `JOB_CANCELED = 50`、`JOB_ENDED = 51` | `canceled` | 用户取消、到达结束时间 |
| `JOB_TARGET_UNAVAILABLE = 52` | `canceled` | 放行时设备已删除或不在授权人当前范围内 |
| `DEVICE_DELETED = 53` | `canceled` | 设备已删除，由清理流程写入 |
| `ALREADY_APPLIED = 54` | `succeeded` | 设备已是目标版本 |
| `COMMAND_*`、`DEVICE_*`（既有） | `failed`、`canceled` | 投递、编码、应答失败 |
| ota、device 返回的 reason | `failed`、`canceled` | 原样保存，如源版本不符、模块被占用 |

设备自己上报失败时 `error_reason` 为空，说明在 `status_details` 中。

## 8. 事件

### 8.1 生产

| 流与 subject | 类型 | 幂等键 | 触发 |
|---|---|---|---|
| `EVENTS_{p}`，`iot.evt.{p}.job.{tenant}.{pid}` | `iot.command.job_execution.recorded.v1`，`JobExecutionRecord` | `DeviceEvent.mid = idgen.Derive(execution_id, attempt)`，`Nats-Msg-Id` 与它相同 | 每次尝试结束，与结算同事务写 outbox |
| `EVENTS_{p}`，`iot.evt.{p}.cmd.…`（既有） | `iot.command.command.state_changed.v1` | 既有 | Job 指令**只在进入终态及终态后的补记时**发布，中间状态不发布 |
| `DOMAIN`，`dom.command.job.changed` | `JobChangedPayload` | outbox 事件 ID | 任务创建与每次任务级状态变化 |
| `AUDIT`，`audit.command.job.*` | 既有审计类型 | 既有 | `created`、`paused`、`resumed`、`canceled`、`finished` |
| core `rt.{tenant}.task` | `TaskUpdate{service=command, kind=job}` | — | 状态或进度变化，每个任务每秒至多一条，由循环发送 |

- **`JobExecutionRecord`**：`job_id = 1`、`execution_id = 2`、`attempt = 3`、`type = 4`、`state = 5`（本次尝试的结果）、`progress = 6`（`optional`，仅 `message` 与 `ota_upgrade`）、`error_reason = 7`、`command_mid = 8`（仅指令类）、`create_time = 9`（执行创建时间）、`start_time = 10`（开始发送，本次尝试没有写出时为空）、`end_time = 11`（本次尝试的结束时间，即 `job_log` 的 `ts`），与[数据面](p4-dataplane.md)的 `job_log` 列一一对应。`status_details` 只在 command 的明细中提供。`DeviceEvent` 的 `receive_time` 取结算时刻，来源为 command。
- **归档范围**：首次放行即跳过或已是目标版本的也算一次尝试，照常归档。取消时只有 `releasing`、`in_progress` 的执行归档，其余状态没有进行中的尝试，再写会以同一 mid 为上一次尝试多记一行。设备已删除的不归档。
- **`JobChangedPayload`**：`job_id`、`type`、`purpose`、`ref`（`otaPackages/{id}` 或 `products/{id}/configs/{id}`，其他类型为空）、`product_id`、`module`、`state`、`pause_reason`、`counts`（与 `statistics` 相同的计数）、`revision`。消费者按 `revision` 丢弃乱序的旧消息。
- **中间状态不发布 `cmd`** 的原因：一条单设备指令发布约 4 条 `cmd` 事件，10 万台任务会多占约 290 MB 的 EVENTS。`cmd_log`、规则的指令触发只依赖终态，逐台进度由执行明细提供。
- `TaskUpdate.state` 的对应：`SCHEDULED` → `QUEUED`；`RESOLVING`、`RUNNING`、`CANCELING` → `RUNNING`；`PAUSED` → `PAUSED`；`COMPLETED` → `SUCCEEDED`；其余同名。`progress_percent` 为已结束数占总数的百分比，未展开完为 0。push 登记 `(command, job)` → `command:job:read`，可见性按 `created_by`。逐台进度不推送。

### 8.2 消费

| durable | 过滤 | 参数 | 幂等 | DLQ |
|---|---|---|---|---|
| `command-job`（新增） | `EVENTS_{p}`，`iot.evt.*.req.job.>` | AckWait 30 s、HandlerTimeout 10 s、MaxDeliver 5、MaxAckPending 500、批 64、并发 8 | 执行行状态条件更新 | 允许重放 |
| `command-dom-device`（新增） | `DOMAIN`，`dom.device.device.updated`、`dom.device.group.members_changed` | AckWait 60 s、HandlerTimeout 30 s、MaxDeliver 20、MaxAckPending 64、并发 2 | 唯一约束插入 | 禁止重放，由重扫修复 |
| `command-status`、`command-delivery`、`command-reply`（既有） | 不变 | 不变 | 既有条件更新，加执行行的条件更新 | 不变 |

- `command-dom-device` 投递 20 次，按 MQ-49 退避合计至少约 30 分钟，覆盖 PostgreSQL 主备切换。只投递 5 次时约 15 秒后就进入死信，设备要等下一次 24 小时重扫才被纳入。
- `command-status` 从此会改写执行行，幂等类别由「下游幂等或确定 mid」改为两类并用，随 JB-14 登记到 MQ-32。
- `command-job` 的载荷校验失败按第 5.6 节应答 460 或 413 并确认。`simulated = true` 只确认。应答在事务提交后发送，`want_ack = false` 或处理时刻晚于 `receive_time` 30 秒时不应答。
- 应答用 `protocol/topic` 推导 `thing/job/update_reply`，经 `pkg/downlink` 以 `SYSTEM_REPLY`、QoS0、10 秒过期发往请求中的 `node`，`connection_id` 取自请求，子设备带请求中的 `gateway_id`。`connection_id` 已含会话的 epoch，连接变化后 connector 不再投递，因此 `DownlinkMessage` 不需要单独的 epoch 字段。
- 五处登记（契约 §7.3）与 NATS 权限随 JB-7 提交。

## 9. 与单设备指令的隔离

| 资源 | 做法 |
|---|---|
| PG 连接 | 任务使用 `db_jobs`，每副本 8 个连接。单设备指令的 24 个连接不受占用 |
| 写事务 | 独立的写合并实例，避免与用户请求排在同一租户的队列里 |
| 离线队列 | Job 指令不入队，不会淘汰用户指令，也不计入 `queued_commands_per_tenant` |
| 定时器 | 不登记 `expire`、`retry`、`resend`，不占调度器的租户名额 |
| 出站发送 | 独立的 16 个并发，不占同步调用名额 |
| 脚本编码 | 透传产品的指令类任务共用每租户 2 个在途名额，任务最多用其中 1 个 |
| 目标解析 | 展开、纳入与放行复核合计每租户并发 1 |
| 平台速率 | 默认 3600 台/分钟，即 60 台/秒，约为已测指令处理能力（1000 条/秒）的 6% |

应答与送达仍由既有消费者处理，它们的积压由现有告警覆盖。J7 用压测验证。

## 10. 配置

| 配置项 | 默认 | 范围 | 说明 |
|---|---|---|---|
| `features.jobs` | `false` | — | 契约 §10。关闭时拒绝创建，循环不展开、不放行 |
| `db_jobs.max_conns` | 8 | 4～32 | 其余参数继承 `db` |
| `jobs.interval` | `1s` | 200 ms～2 s | 循环周期。速率额度最多积攒 2 秒，周期更长时达不到设定的速率，也达不到 3 秒的熔断时延 |
| `jobs.concurrency` | 8 | 1～32 | 并行推进的任务数，不超过 `db_jobs.max_conns` |
| `jobs.batch_size` | 200 | 1～200 | 每批占用上限 |
| `jobs.send_concurrency` | 16 | 1～64 | 第二步的并发 |
| `jobs.platform_rate_per_minute` | 3600 | 60～60000 | 全部任务合计的放行速率。默认值由契约 §11 的归档预算算出（第 11 节），提高前须重算该表 |
| `jobs.max_targets` | 1000000 | 1～1000000 | 单任务设备数 |
| `jobs.reconcile_interval` | `10m` | 1～60 分钟 | 离线行对账 |
| `jobs.rescan_interval` | `24h` | 1～168 小时 | 持续型重扫 |
| `jobs.retention` | `2160h` | ≥ 720 小时 | 结束后的保留期 |
| `jobs.upload_max_bytes` | 33554432 | 1 MiB～32 MiB | CSV 上限 |
| `ota.*`、`oss.*` | 无 | — | 新增的 gRPC 客户端与对象存储，身份 `iot-command` |

速率、超时等任务参数的默认值与范围写在 proto 校验与 biz 常量中，不做成部署配置，避免同一请求在不同环境含义不同。

## 11. 容量

**实测**（2026-12-27，单机 16 核，PostgreSQL 17.11 容器，`shared_buffers=1GB`，真实刷盘，应用账号启用 RLS，同机有其他测试环境，负载均值 7～13；语句按第 6 节的列与索引，实测时 `retrying` 尚未从 `ready` 分出，也没有 `deferred_count` 与 `delivery_unconfirmed` 两列，每行相差约 5 字节，索引数相同；不含指令行与 outbox）：

| 项目 | 结果 |
|---|---|
| 展开 100 万行，每页 1000，单连接 | 21.9 秒，45754 行/秒；每页 P50 21 ms，P99 67 ms |
| 展开后空间 | 468 MB，每行 491 字节，其中索引 262 字节 |
| 占用，每批 200，单连接 | 15255 行/秒；事务 P50 12 ms，P99 44 ms |
| 结算，8 个写者，每事务 1 行 | 计数 1 个分片 321 事务/秒，P99 152 ms；16 个分片 1322 事务/秒，P99 12 ms |
| 结算，8 个写者，每事务 64 行 | 1 个分片 23320 行/秒，16 个分片 52776 行/秒 |
| 上线唤醒，8 并发，不合并 | 有等待的执行 1160 次/秒；没有执行时只查询 8719 次/秒 |
| 取消，每事务 1000 行 | 60101 行/秒 |
| 走完整个生命周期后的空间 | 843 MB，每行 884 字节（更新不能走 HOT，含可复用空间） |
| 按状态翻页、选取候选、按设备查找 | 均走索引，0.04～0.33 ms |
| 事件大小（载荷、消息头、subject） | `DELIVERY` 655 字节，终态 `cmd` 959 字节，`JobExecutionRecord` 约 807 字节（按拟定字段编码） |

**推算与假设**

| 维度 | 估算 | 依据 |
|---|---|---|
| 100 万台展开 | 约 1 分钟 | 实测写入 22 秒，加目标解析每页约 20 ms（[device 设计](device.md) §12）、会话查询每页 2 次各约 5 ms（假设） |
| 平台放行上限 | 0.14 MiB/s ÷ 2421 字节 ≈ 60 台/秒，即 3600 台/分钟，由全部任务共用 | 契约 §11 分给归档类的预算与上表的事件大小，指令类每台 `DELIVERY`、终态 `cmd`、`JobExecutionRecord` 各一条 |
| 放行耗时 | 10 万台：单任务默认速率 100 分钟，平台上限约 28 分钟。100 万台：单任务默认速率约 16.7 小时，平台上限约 4.6 小时 | 速率除法，没有其他任务同时放行 |
| PG 写入，平台上限速率 | 指令类 60 台/秒：指令插入 1、更新约 2.5、执行更新 3、outbox 2 | 约为已测 1000 条/秒指令的 6% |
| EVENTS | 按平台上限放行时为 0.14 MiB/s，等于预算，没有余量。10 万台合计 242 MB。OTA 每台 `DELIVERY` + `job` + `ota` 约 2.3 KB，相近 | 应答计入既有基线的 300 条/秒 |
| outbox | 指令类每台 2 行约 3.4 KB，保留 24 小时；10 万台 336 MB，100 万台 3.4 GB | 每行 1.68 KB，P2 实测 |
| 历史 | 每周一次 10 万台任务，90 天 13 次：约 1.2 GB | 每行 884 字节 |
| 目标解析 | 单个任务放行时每秒 1 次。多个任务同时放行时每个任务每秒至多 1 次，合计不超过 60 次/秒，此时每次只有 1 台。展开时每租户 1 个并发 | 每个运行中任务每秒至多一批，每批至少 1 台 |
| 授权复核 | 每个有任务在放行的授权人与权限组合 0.2 次/秒 | 5 秒租约 |
| PG 连接 | 每副本加 8，2 副本加 16 | 计入 PgBouncer 预算 |
| CSV 内存 | ≤ 32 MiB，加解析后的字符串切片约 32 MiB | 全进程串行；内存上限由 512 MiB 调为 640 MiB |

放行速率首先受 EVENTS 的归档预算限制，要随新的来源代扩容后才能提高。其次是执行行结算与指令写入争用同一 PG 实例的刷盘能力，扩展顺序为提高合并程度、把 `iot_command` 放到独立实例。单个选主循环处理 60 台/秒只用实测占用能力的约 0.4%，不需要分片。

## 12. 可靠性

| 故障 | 影响 | 处理与恢复 |
|---|---|---|
| PostgreSQL 不可用 | 不能创建、放行、结算 | 循环本轮失败，下一轮重试，不在内存累积。MaxDeliver 为 5 的消费者 NAK 退避，约 15 秒后进 DLQ：`command-job` 可重放，设备 10 秒未得应答也会重发；`command-delivery` 须重放，否则 `config_push` 的在途执行会按超时计入失败率；上线事件由对账修复。`command-dom-device` 继续退避约 30 分钟。ota 的待回报标记保留 |
| Valkey 不可用 | 查不到会话 | 展开与放行暂停，任务状态不变。不能把查询失败当作离线 |
| NATS 不可用 | 不能发送，事件不到达 | 发送得到未连接、无响应者或超时。未连接与无响应者退回可放行，OTA 已取得 `READY` 的执行仍算在途。超时按结果未知处理。outbox 积压后补发 |
| connector 节点宕机 | 该节点设备的通知结果未知 | 执行为 `in_progress`，设备重连产生上线事件后重新通知；一直不回来则超时，计入失败率 |
| device 不可用 | 不能展开、复核目标、取配置报文 | 退避重试，不改变状态。运行中任务的在途执行不受影响 |
| ota 不可用 | 不能取升级通知，结果延迟 | 仅退回确定未建立占用的行。其余保留名额，任务退避到 60 秒。结果由 ota 恢复后回报，期间到期的执行记为 `timed_out` |
| iam 不可用 | 不能复核授权 | 停止放行，最迟在 5 秒租约到期后生效，恢复后自动继续 |
| 循环进程被杀 | 放行中断 | 租约 15 秒到期后由其他副本接手，按第 5.5 节恢复 |
| 全部副本重启 | 同上 | 平台令牌桶从空桶开始，不会突发 |
| 单个任务反复出错 | 只影响该任务 | 任务之间相互独立，错误计入 `iot_command_job_loop_errors_total` 并在内存退避 |
| 时钟偏差 | 速率游标取自主进程时钟 | 新主时钟较慢时 `now < rollout_tat`，放行变慢而不会变快；较快时至多多出偏差内的量。沿用 NTP 误差小于 1 秒的部署要求 |

| 调用 | 超时 | 重试 | 幂等依据 |
|---|---|---|---|
| `ResolveDeviceTargets` | 5 s | 按轮次退避 | 只读 |
| `BatchCheckGrants` | 1 s | 不重试，下一轮再试 | 只读 |
| `PrepareUpgrades`、`WriteJobShadow` | 3 s | 单次 1 次，OTA 见第 5.4 节，影子失败整批退回 | `(execution_id, attempt)`、`execution_id` |
| `BuildConfigPush`、`GetUpgradePackage` | 3 s | 2 次 | 只读 |
| 下行发送 | 2 s | 结果未知时立即重发一次，服务调用不重发 | 同一 mid |

**恢复到较早时间点**：`iot_command` 按时间点恢复后，已下发的执行会回到未下发状态，直接放行会重复下发。`job.revision` 也会变小，ota 按它做条件更新，会忽略之后的结束事件而不释放占用。恢复流程为：

1. 保持 `features.jobs` 关闭，执行 `UPDATE job SET revision = revision + 1000000`（分批、逐租户、写审计）。
2. 按 `job_log` 与审计列出恢复点之后有过动作的任务，全部强制取消，由租户对剩余设备重建。

`iot_ota` 单独恢复时，由 `command job republish --since <恢复点>` 对恢复点之后变化过的任务按当前 `revision` 重新发布 `dom.command.job.changed`，ota 据此补齐任务记录并释放占用。两个步骤见[部署与运维](p4-operations.md)第 6 章。

## 13. 安全

| 方面 | 设计 |
|---|---|
| 功能权限 | 任务权限加操作附加权限，创建与恢复时都校验，防止用批量任务绕过单设备权限 |
| 对象级权限 | 展开按创建时快照，放行按授权人当前范围。任务可见性按创建者 |
| 租户隔离 | 全部表 RLS，内部方法的 `tenant_id` 进入 RLS 事务；`ReportJobExecutions` 以租户、任务、执行三者同时匹配，跨租户 ID 得到 `NOT_FOUND` |
| 设备侧 | `command-job` 的设备身份取自事件信封，不取报文。伪造他人 `jobId` 得到 404，与不存在不可区分 |
| 输入 | `job_document`、`desired`、`statusDetails`、`ext_data` 只作数据保存与转发，不解释、不执行。CSV 按行校验字符集 |
| 敏感数据 | 操作参数可能含业务敏感值，不写日志、不进审计，审计只记类型、目标种类、数量与摘要。预签名地址不落库、不写日志 |
| 审计 | 只审计任务级操作，不为每台设备写一条。逐台证据在 `job_execution` 与 `job_log`。随 JB-9 登记到 SEC-120 |

| STRIDE | 威胁 | 对策 |
|---|---|---|
| 伪装 | 服务冒充 ota 回报成功 | 服务令牌的签发方与名称、权限码双重白名单 |
| 篡改 | 创建后替换 CSV 内容 | 创建时计算 SHA-256，展开时核对 |
| 抵赖 | 否认发起过批量升级 | 审计记录创建者、恢复者（新授权人）、目标快照与自动暂停原因 |
| 信息泄露 | 通过任务明细看到范围外的设备 | 只能看自己创建的任务，明细只含当时范围内的设备 |
| 拒绝服务 | 建大量任务、超大目标或反复上传 CSV；设备高频上报进度 | 任务限额、目标上限、每租户 20 个未使用的上传、平台速率与公平分配；`req.job` 受 processor 按租户限字节，进度更新不产生事件 |
| 提权 | 小范围用户借他人任务操作更多设备 | 不能恢复他人的任务，范围快照不随授权人扩大 |

## 14. 监控告警

指标前缀 `iot_command_job_`，不带任务与设备标签。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `jobs` | Gauge | `state` | 各状态的任务数，循环每分钟采样 |
| `releases_total` | Counter | `type`、`result` | 第二步的结果：`written`、`offline`、`not_subscribed`、`unknown`、`deferred`、`skipped`、`already_applied`、`dependency` 等 |
| `execution_results_total` | Counter | `type`、`result` | 尝试结果 |
| `release_delay_seconds` | Histogram | — | 有额度、窗口打开时，占用时刻减 `next_at` 与额度可用时刻中的较晚者 |
| `trip_delay_seconds` | Histogram | — | 触发熔断的计数更新时间到暂停提交 |
| `wakeups_total` | Counter | `source=event\|recheck\|reconcile` | 离线唤醒来源 |
| `paused_total` | Counter | `reason` | 自动与人工暂停 |
| `resolve_rows_total` | Counter | — | 展开行数 |
| `lease_recoveries_total` | Counter | `type` | 放行租约过期后重做的次数 |
| `loop_errors_total` | Counter | `step` | 循环各步骤失败 |
| `loop_last_success_timestamp_seconds` | Gauge | — | 循环最近一次完整执行 |

| 告警 | 条件 | 级别 | runbook（`docs/ops/runbooks/command/`） |
|---|---|---|---|
| `IotCommandJobLoopStalled` | 有未结束任务，且 2 分钟没有成功执行 | critical | `iot-command-job-loop-stalled.md` |
| `IotCommandJobReleaseFailing` | `releases_total{result="dependency"}` 占比超过 50% 持续 10 分钟 | warning | `iot-command-job-release-failing.md` |
| `IotCommandJobWakeupMissed` | 30 分钟内 `reconcile` 唤醒占比超过 1% 且多于 20 次 | warning | `iot-command-job-wakeup-missed.md` |
| `IotCommandJobLeaseRecoverySpike` | 10 分钟内租约恢复超过 200 次 | warning | `iot-command-job-lease-recovery-spike.md` |

失败率熔断是租户业务结果，由推送与审计告知用户，不作为平台告警。`command-job`、`command-dom-device` 的积压与 DLQ 由既有通用告警覆盖。

**SLO**（30 天）：放行及时性，99% 的 `release_delay_seconds` ≤ 5 秒；熔断时延，99.9% 的 `trip_delay_seconds` ≤ 3 秒。加入 `deploy/observability/slo/command.yaml`。

**日志与追踪**：span `job.advance`、`job.release`、`job.resolve`、`job.settle`，带 `job_id` 与 `tenant_id`；逐台失败只在尝试结束时记一条 debug 日志。看板 `Starling / Command` 增加任务面板组：各状态任务数、放行与结果速率、放行时延、唤醒来源、租约恢复、循环错误。**就绪检查**不加入 ota、device，它们不可用时单设备指令仍需服务。

## 15. 发布与回滚

1. 迁移：新建四张表，`command` 加可空列 `job_id`。旧版本忽略新列，两版可以并存。
2. 契约、共享库、data-writer、data-api、push、iam 权限目录先就绪（契约 §10）。
3. 部署 command 全部副本，`features.jobs=false`。副本启动时建立 `command-job` 与 `command-dom-device`，用 `nats consumer info` 逐分区核对存在且过滤正确。
4. device、ota 就绪，processor 打开 `features.device_requests`。
5. 确认全部 command、ota 副本遵守第 5.4 节后打开 `features.jobs`，先用验证任务与 100 台以内的任务检查放行、上报、归档，再开放给租户。新旧副本混用退还规则时不能保证阶段上界。

**回滚**：先关闭 `features.jobs`，等待在途执行结束或强制取消，确认 OTA 模块占用已释放，再回退二进制。旧版本不认识 `job_id`，Job 指令会按普通异步指令处理：应答仍能结束指令，执行行不再更新，恢复新版本后由超时扫描按指令的终态结算（第 5.6 节）。旧版本运行期间不得保留未结束的任务。表与列不删除。

## 16. 测试

**单元测试**（`biz/job`，表驱动，时钟可控）

- 迁移函数：第 4.2 节每条合法迁移、每条非法迁移；`Contribution` 对十种状态与轮次组合。属性测试随机执行 1 万次迁移，其中包含轮次加一，以及按旧轮次计算的结算在轮次加一之后才写入分片。任意时刻状态计数等于逐行求和，分子与分母只含当前轮次。
- 阶段：`MANUAL` 阶段收尾后恢复，以及 `USER`、`FAILURE_RATE` 暂停后带 `advance_stage = true` 恢复，`stage_index` 与轮次都只加一；`STAGE_COMPLETED` 暂停时带 `advance_stage = true` 也只前进一个阶段；没有 `stages`、已放开全部设备时被拒绝。
- 循环间隔：有在途执行时每个周期都处理，窗口关闭时同样如此；没有在途时退避到 3 秒；状态改变后退避清零。没有阶段而其余设备离线时，最后一台结束使比例达到阈值，下一个周期转 `PAUSED`；其余设备都在等待重试、窗口已关闭时同样如此。
- 候选：阶段名额用完且有 10 万行 `ready` 时，到期的 `retrying` 仍在当轮放行。
- 额度：速率 1、16、1000、10000 台/分钟，循环周期 0.2～30 秒随机抖动，验证 J2 的公式；换主时游标不变、平台桶为空。
- 失败率：重试成功移出分子；恢复后旧轮次结果被忽略；恰好等于阈值与差一台；阶段收尾时样本不足 `min_finished` 仍判定，样本为 0 时不触发；在已收尾的阶段上恢复后进入下一阶段；`ALREADY_APPLIED` 首次与重试两种情况。
- 退避：先被推迟 4 次再遇到一次 `NOT_SUBSCRIBED` 时不判失败；上一次尝试以 5 次 `NOT_SUBSCRIBED` 结束后，新尝试的第一次发送失败仍按 30 秒退避。新尝试开始时第 4.2 节所列各列已清空，本次没有写出时归档的 `start_time` 为空，阶段名额不归还。
- OTA 退避：四次 `DEFERRED` 后第五次 `READY`、首次通知 `NOT_SUBSCRIBED`，进入 `in_progress`，保留名额，`notified_at` 为空，不判失败。30 秒后以同一尝试和报文 ID 重新准备并通知，仍未写出按 60、120、240 秒退避，之后每 240 秒一次，直到写出、回报或原截止。重发不扣速率，不延长截止。主动查询先到、重连先到、放行途中重连、重新通知途中重连、通知中断 30 秒各验一次。任务暂停或取消后不再重新通知，到截止按超时结算。其他通知仍执行上一项退避验收。
- 截止：任务暂停、租约过期 50 分钟后由 ota 回报推进为进行中时，`deadline_at` 仍早于占用的 `deadline_time`。
- 窗口：跨午夜、按周、夏令时开始与结束的当天、开始时刻不存在的一天。
- CSV 解析的 fuzz 测试：BOM、CRLF、超长行、非法字符、重复行、只有表头。

**集成测试**（testcontainers，`//go:build integration`）

| 用例 | 断言 |
|---|---|
| 展开第 3 页提交后杀进程，新主继续 | 行数等于目标数，无重复；`page_token` 失效时从头展开结果相同 |
| 查会话与插入之间设备上线 | 提交后的补查把它转为可放行 |
| 两个循环同时推进同一任务（绕过选主） | 占用总数不超过速率公式与 `max_in_flight`，`revision` 冲突的批次没有任何副作用 |
| `PauseJob` 与占用并发 1000 次 | 返回之后 `released_count` 不变 |
| 第 5.5 节每个崩溃点，六种操作类型 | 每次尝试一个结果，一条归档；设备侧同一 `id` 执行一次，服务调用的同一 `id` 只收到一次 |
| 应答、送达、设备上报先于第二步提交到达 | 执行前进，第二步的更新影响 0 行 |
| `job/update` 重投两次、乱序（先 `SUCCEEDED` 后 `IN_PROGRESS`）、带旧 `attempt` | 应答与第 5.6 节一致，计数不变 |
| `ReportJobExecutions` 对第 5.6 节返回值表逐行执行，每项再重复一次；等待重试时重复上报上一次失败 | 返回值与表一致，当前尝试未结束时没有 `CONFLICT`，计数与归档不增加 |
| `statusDetails` 含 `\u0000`、`1e4000` 与 4096 字节的紧凑数组 | 正常保存并应答 200，消息不进死信 |
| 并发创建同一产品的两个 `config_push` 任务；发布新配置后继续放行；取消旧任务后重建 | 只有一个创建成功，另一个返回 `JOB_CONFIG_PUSH_CONFLICT`；60 秒内旧任务转 `PAUSED`，执行仍为 `QUEUED`；旧任务进入终态后可以创建新任务 |
| ota 整次返回 `FAILED_PRECONDITION`、`NOT_FOUND`，分别发生在首次放行与重新通知 | 任务暂停，执行分别保持 `QUEUED` 与 `IN_PROGRESS`，失败数为 0；之后取消得到 `CANCELED` |
| OTA 首阶段与在途各一台，A 准备已提交，通知得到 `NOT_SUBSCRIBED`，A 分别在通知前后用 `firmware/get` 查询 | A 保持名额并可取参数，未写出时 `notify_time` 为空。放行第二台不会提交，B 查不到升级。另验首次确定未建占用时 B 能放行 |
| 准备应答丢失、接管后得到 `DEFERRED`、旧的未占用应答最后返回、准备请求晚于下一尝试或强制取消 | 接管和迟到回写不退阶段名额，`deadline_at` 不顺延。超时可以重试，阶段原编号仍在。阶段推进前通知与查询最多涉及一台，任务结束后模块最终释放 |
| 新任务的设备被 J1 占用，J1 分别处于 `RUNNING`、普通取消中、强制取消中、已结束，以及仍在运行但该设备的执行已超时 | 前两种为 `CANCELED(MODULE_OCCUPIED)`，后三种保持 `QUEUED`，占用释放后放行 |
| 暂停期间放行租约过期，随后普通取消或到达 `end_at` | `releasing` 的行被取消，任务能进入终态 |
| 应答合并事务与放行第二步并发更新同一批执行 1000 次 | 没有死锁错误（SQLSTATE 40P01） |
| 指令已由旧版本置为终态、执行仍为 `in_progress` | 超时扫描按指令终态结算 |
| 取消与成功结算并发 | 先提交者生效，设备随后得到 200 或 6402，不出现第三种结果 |
| 超时扫描与应答并发（指令类） | 指令与执行的结论一致 |
| Job 指令在设备离线、未订阅、限流时 | 不出现 `queued` 状态，不写 `iot:cq:*`，执行按表退回 |
| 持续型：打标签、入组、改动态分组条件、`full_refresh`、事件重投，以及展开途中给游标已越过的设备打标签 | 10 秒内可放行，设备只有一行 |
| ota、device、iam、Valkey 分别不可用 | 状态不变，没有新占用堆积，恢复后继续 |
| 租户 A 的任务、上传与执行 ID 由租户 B 使用 | 全部 `NOT_FOUND`，ota 代 B 回报 A 的执行同样如此 |
| 分区维护 | 该月有未结束任务时不卸载；到期任务的执行分批删除 |

**契约测试**：`req.job` 与 `JobExecutionRecord`、`JobChangedPayload` 样例登记到 TEST-37；`command-job`、`command-dom-device` 登记到 `test/internal/p3check/consumers.go` 与 DLQ 目录测试。

**e2e 与演练**（compose 全栈，simulator）

1. `message` 任务，1000 台中 300 台离线：在线部分完成，离线设备陆续上线后完成，最终统计相符，`job_log` 每台一行。
2. OTA 熔断：1000 台，阶段 1%、10%、100%，阈值 10%，最少样本 10，在途上限 50，注入 30% 烧写失败。期望在前两个阶段内暂停，已放行 ≤ 100 台，按第 5.8 节逐条断言；恢复后只看新轮次。
3. OTA 静默故障：升级后设备不再上线。期望由超时触发暂停，已放行 ≤ 本轮已结束数 + 50。
4. 干扰测试（J7）：按平台上限 3600 台/分钟放行的 `property_set` 任务（3.6 万台）与 100 条/秒单设备指令并行 10 分钟，比较 P99。
5. 展开 100 万台（J1）与按平台上限执行 10 万台全量任务（约 28 分钟）期间的 EVENTS 入流，核对第 11 节的字节估算，任务部分不超过 0.14 MiB/s。

## 17. 实施任务

| 编号 | 内容 | 依赖 | 完成证据 |
|---|---|---|---|
| JB-1 | proto：`JobService`、`Job`、内部回报方法、`events.proto`、错误码、`JobExecutionRecord`、`TaskUpdate.STATE_PAUSED` | 契约 §3、§7 编号确定 | `buf breaking` 通过，TEST-37 样例入库 |
| JB-2 | 迁移：四张表、`command.job_id`、角色授权、`PartitionSpecs` 与 `BeforeDetach` | JB-1 | 注释与 RLS 检查、租户隔离用例通过，附第 6 节主要语句的 `EXPLAIN` |
| JB-3 | `biz/job`：迁移函数、计数、额度、失败率、阶段、窗口 | JB-1 | 单元与属性测试，覆盖率 ≥ 70% |
| JB-4 | 仓储：独立连接池与写合并、分片计数、占用与结算事务 | JB-2、JB-3 | 双循环、并发暂停、崩溃点用例通过；复测第 11 节吞吐 |
| JB-5 | 指令侧改造：不入队、确定未写出立即结束、不登记定时器、终态结算执行、只发布终态事件 | JB-4 | 既有 command 全部用例不变，Job 指令用例通过 |
| JB-6 | 选主循环：展开、放行两步、租约恢复、超时、对账、阶段、取消、结束、清理。同时按第 5.4、5.7 节修改 OTA 未写出后的重发时刻与超时原因，以及通知结果写回后的补查。一起提交租约键 `jobs.command` 与 `iot.evt.*.job.>`、`dom.command.>`、`rt.*.task` 的发布授权 | JB-4、JB-5 | 第 5.5 节崩溃矩阵；全栈中归档与任务事件能够发布 |
| JB-7 | 消费者：`command-job`、`command-dom-device`、上线唤醒、送达匹配与应答；内部方法 `ReportJobExecutions`。一起提交两个 durable 的五处登记、消费权限与 `$JS.API.STREAM.INFO.DOMAIN`，以及 ota 的验签公钥与 `internal.callers` | JB-4、契约 `pkg/downlink` 改造 | 重投、乱序、持续型用例；全栈中 `req.job` 得到应答 |
| JB-8 | 外部适配：ota（`PrepareUpgrades` 的 `MaxAttempts` 为 1）、device 影子与配置、iam 限额与授权、对象存储。一起提交到 ota 的调用方向，各被调方的 `internal.callers`，以及对象存储身份 `iot-command` | JB-6；device、ota 对应接口 | 依赖故障用例；全栈中 CSV 上传与升级放行成功 |
| JB-9 | 北向服务、CSV 上传、越权矩阵、审计、推送登记；`security.md` SEC-120 登记逐设备审计例外 | JB-6 | apigw 路由、越权矩阵、`validate_only` 用例 |
| JB-10 | Helm 渲染：`command` 的对象存储机密、出站网络策略、KEDA 触发器 `command-job`、连接预算。汇总核对 JB-6～JB-8 提交的租约键、durable、NATS 与对象存储授权、调用方向，并补全授权反例 | JB-6～JB-8 | `make lint-helm` 通过，每项授权至少一个被拒绝的反例 |
| JB-11 | 指标、看板、四条告警与 runbook、SLO | JB-6 | 规则测试 |
| JB-12 | SDK 与 simulator：处理 `thing/job/notify`、上报 `thing/job/update`，可配置成功、失败、拒绝、超时、不上报的比例 | JB-1 | S-N-2 的 Job 部分 |
| JB-13 | e2e、熔断演练、干扰与容量测试 | JB-1～JB-12、[OTA](ota.md) | 第 16 节五项，实测值回填第 11 节 |
| JB-14 | 规范更新：`messaging-nats.md` 登记类型、durable 与 `command-dom-device` 的 20 次投递，MQ-32 改写 `command-status` 的幂等类别，并注明 inbox 要求只适用于由消息创建任务；`database-postgresql.md` PG-17 登记 `job.operation_json` 与 `job_execution.status_details_json` 以文本保存；`api-design.md` API-71 指向 `JobService`；`events.proto` 注释补充「只作候选、回源求值」的用法 | JB-1、JB-7 | 文档检查 |

## 18. 移交项归宿

| 事项 | 归宿 |
|---|---|
| C-N-1 通用 Jobs 引擎 | 全文。以执行行唯一约束与 `message_id` 代替派生 `request_id`，因为 `command_request` 只保留 24 小时，持续型任务会超过 |
| 总体设计 §6 Jobs 引擎六项职责 | 目标第 3.2 节，类型第 3.1 节，调度与控制第 3.3 节，操作第 5.14 节，状态第 4 节，明细与统计第 7.1 节 |
| 总体设计 §6 ota 的批量升级策略 | 灰度、窗口、速率、超时、重试、熔断第 3.3、5.8 节；动态模式第 5.10 节；按版本筛选用 `firmware_version`（一次性）或 `source_versions`；子设备第 5.11 节。LwM2M 与 edge-agent 升级分别随 P6、P8 |
| 协议 §8.6、§14.6 | 第 5.6、5.7、8.2 节，协议补充重试编号与缺失的状态边，`job/update` 的事件类型为 `req.job` |
| 协议 §7.3 上报标签作目标、§9 子设备 | DSL 直接支持 `reported_tags`；第 5.11 节 |
| D-N-25 的 Jobs 部分 | 第 5.10 节，验收见第 16 节 |
| device §5.6、§6.11 范围快照与续跑 | 第 5.1、5.2、5.9 节。一次性任务不受分组后续变化影响 |
| API-71、API-61、API-83、TEST-41、观测规范的 Job 进度 | 第 7、3.2、5.4、16、14 节 |
| `job_log` 归档 | 第 8.1 节给出记录，表与查询见[数据面](p4-dataplane.md) |
| PR-N-3、S-N-2 的 Job 部分 | processor 转发见契约 §3.3，SDK 与 simulator 为 JB-12 |
| 动态分组冒名（0066） | 第 3.2 节，按契约 Q9 接受剩余风险 |
| C-N-3 `gateway_id` | 第 5.11 节，单设备指令的部分见 [p4-gateway.md](p4-gateway.md) |
| C-N-5、C-N-6 的 Jobs 部分 | 第 5.15 节，协议与回执见[清理与注销](p4-purge.md) |
| C-N-7 的 Jobs 部分 | 第 9 节：Job 指令不计入排队配额；活动任务数与持续型任务数第 5.1 节 |
| D-N-6、D-N-8、D-N-9 的 Jobs 部分 | `firmware_version` 第 5.10 节；影子与配置第 5.4 节 |

## 19. 开放问题

| 编号 | 问题 | 处理 |
|---|---|---|
| JQ-1 | 动态分组冒名的剩余风险 | 已定：接受（契约 Q9）。以后改为限制分组权限时只影响 device |
| JQ-2 | 100 万台展开的端到端时间、放行事务含指令行时的吞吐、J7 的干扰幅度 | JB-4、JB-13 实测后回填第 11 节，不达标时先调小 `batch_size` 与平台速率 |

## 20. 评审记录

| 日期 | 评审人 | 结论 | 主要意见 |
|---|---|---|---|
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过 | 见 [0269](../0269-p4-design-decisions.md) |
