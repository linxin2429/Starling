# alarm 告警服务详细设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/alarm`，单一部署单元，含 gRPC、消费者和后台工作进程 |
| 负责人 | 告警服务维护团队 |
| 评审人 | 架构组及 rule、notify、scheduler、device、push 维护者，待评审 |
| 状态 | 待评审，本文规定 P3 实施方案，尚未部署或实测 |
| 日期 | 2026-12-27 |
| 实施阶段 | P3 |
| 关联 ADR | [0016 统一运行时](../adr/0016-unified-rule-engine-runtime.md)、[0036 长任务](../adr/0036-long-running-task-framework.md)、[0040 定时器](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[0041 幂等](../adr/0041-state-conditional-update-idempotency.md)、[0049 规则执行](../adr/0049-p3-rule-execution.md)、[0050 信号与交付](../adr/0050-p3-signals-and-delivery.md)、[0051 调度与分析](../adr/0051-p3-scheduling-and-analytics.md)、[0052 授权与隔离](../adr/0052-p3-access-and-isolation.md) |
| 关联改动记录 | [0239 P3 详细设计](../0239-p3-detailed-design.md) |
| 上游设计 | [总体设计](../architecture/platform-design.md) §5.9、§6、§10，[P3 总览](p3.md)、[共享契约](p3-contracts.md)、[调研](rulego-research.md) R1～R7 与 R9 的探头缺报 |

## 1. 背景

冷柜 A、B 使用同一产品模板，每分钟上报 7 ℃。默认阈值为 8 ℃，B 覆盖为 6 ℃。值班人员需要知道 B 何时满足持续条件、该联系谁、有没有收到、恢复依据及处置耗时。上报重投、网关停机、换班和更换阈值可能同时发生。一个计数器或一条最新推送都无法说明这些事实。

[规则运行时](rule-runtime.md)计算异常是否成立和何时恢复。[rule](rule.md) 持久化决定并交付有序号的信号。alarm 负责从信号到实例、处置、降噪和业务流水的全过程。[notify](notify.md) 负责把通知请求送到渠道并记录回执。平台自身的运行故障经 Prometheus 和 Alertmanager 独立报警，避免 alarm 故障时依赖自身通知。

设计基线核对到主线 `58fc39f` 和本地 P2 实现 `72160c3`。两者已有 [TimerFired](../../api/proto/iot/event/v1/timer.proto)、[DomainEvent](../../api/proto/iot/event/v1/domain_event.proto)、[TaskStep 与 TaskUpdate](../../api/proto/iot/event/v1/task.proto)、[ResolveDeviceTargets](../../api/proto/iot/device/v1/internal_service.proto) 和 [NOTIFY 流定义](../../pkg/mq/stream.go)，均无 alarm 服务、告警 proto 或告警消费者。P2 实现增加了 `pkg/lro/realtime.go` 的提交后任务推送，`services/push/internal/biz/access.go` 的 `LookupTask` 只认识 device 导入、导出和 data 死信重放。P3 要扩充类型、授权与任务映射。

## 2. 目标

以下是实施验收线。额定负载见 §12，判定方法和可复核数字见 §17、附录 B 及 [P3 验收](p3-acceptance.md)。

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 同一运行时和按设备覆盖 | A、B 连续 6 次每分钟 7 ℃，仅 B 在第 300 秒命中。去掉第 3、4 次样本，B 不命中。只改 B 时 A 的计时不变。试跑产生 0 个真实动作 |
| G2 | 严格区分计数、去重和新一轮 | 同一键最多一个活动实例。乱序 3、1、1、2 与顺序 1、2、3 在同一处置窗口产生相同的有效变更、实例数与通知。重复清除不新发通知 |
| G3 | 切版及主动恢复可解释 | 激活回包丢失可对账，未生效的版本无处置副作用。新条件须用新证据恢复，移出、缺报、停用均不能冒充恢复 |
| G4 | 降噪与风暴 | 附录 B 的 1,000 台设备产生 2,000 个实例、3,000 次有效命中、700 次有效升级、5 个请求。对照租户可正常处置 |
| G5 | 授权与实时性 | 分组变更健康情况下 10 s 内影响判定。已订阅且有权限的会话在触发事务提交后 5 s 内看到提示。越权、模拟、历史补发均无实时告警副作用 |
| G6 | 值班与送达 | 覆盖跨日、夏令时、换班、缺岗、接收人停权和渠道未知结果。逐一核对通知 ID、路由修订和结果。通知成败不改变告警状态 |
| G7 | 可统计、导出和追溯 | 逐行核对等级、产品、趋势、Top N、MTTA、MTTR 的分子与分母。导出中断后续跑无重复行，越权签名为零。可用原始 mid 串联信号与处置 |
| G8 | 平台安全与自愈 | 四类样本均覆盖正常、超限、缺样、恢复、重放及错误租户。重启、定时器丢失、结果乱序与权限失效按 §13 收敛，无法自动收敛的对象有告警和处置入口 |

## 3. 范围与非目标

### 3.1 交付边界

| 能力 | P3 | 后续衔接 |
|---|---|---|
| 策略 | 产品模板、设备和静动态分组、平台安全策略、稀疏覆盖、阈值、事件、离线时长、缺报、周期聚合、场景指定触发及解除 | 资产目标、资产传播与子树权限到 P7 |
| 处置 | 触发、重复计数、确认、处理记录、手工清除、条件恢复、关闭、静默、抑制、升级、排班、通知结果和实时提示 | P4 随设备清理关闭未关闭的告警并回执（[清理与注销](p4-purge.md)第 7.1 节） |
| 拓扑抑制 | 租户显式配置的单层父设备离线策略与子设备集合。可先部署在已知上下游关系的现场 | P4 增加按网关归属的自动模式，评估和派发时向 device 批量查询当前网关，不在 alarm 保存拓扑副本，见[网关与子设备](p4-gateway.md)第 5.14 节 |
| 查询 | PG 实例、月分区流水、统计、CSV 导出及授权回查 | P7 增加资产子树展开和传播计数。P3 请求资产字段报不支持，禁止退回全租户查询 |

### 3.2 非目标

- 不订阅 `EVENTS_{p}` 做第二次求值，不直读 TDengine、其他服务 PG 或他方 Valkey，不在 alarm 中解释租户脚本或执行任意 SQL。
- 不创建指令、Jobs 或影子，不把指令送达解释成设备动作生效。跨流事件序列、效果确认、规则包与 P8 边缘离线执行独立演进。
- 不保管渠道凭据、电话、邮箱或机器人的连接地址，不向公网发请求。值班表中只存 iam 用户 ID。站内信归 notify。
- 静默、收件人免打扰、告警已确认和设备恢复分别表示处置限制、渠道限制、人员接手和异常消失，各自留证。

## 4. 架构

### 4.1 部署与依赖

图中实线表示同步调用或模块依赖，虚线表示异步工作。业务事务内只读写本服务 PG。

```mermaid
flowchart TB
  subgraph clients["调用方"]
    GW["apigw"]
    R["rule-eval<br/>托管发布与动作派发"]
    N["notify<br/>授权与排班查询"]
  end
  subgraph svc["services/alarm 每个副本"]
    S["service<br/>RPC 与消息适配"]
    W["service<br/>后台领取与恢复"]
    B["biz<br/>策略、实例、处置、授权与报表"]
    D["data<br/>仓储、gRPC 客户端与消息适配"]
    S --> B
    W --> B
    D --> B
  end
  subgraph deps["持久层及协作服务"]
    DB[("iot_alarm<br/>PostgreSQL")]
    OS[("iot-exports")]
    JS[["DOMAIN / TIMERS / TASKS / NOTIFY / AUDIT"]]
    RT[["rt 租户实时提示"]]
    I["iam / device"]
    T["scheduler"]
    P["push"]
  end
  GW -->|"gRPC"| S
  R -->|"ApplySignal"| S
  N -->|"ResolveOnCall"| S
  D --> DB
  D --> OS
  D --> I
  D --> T
  D -->|"托管规则与缺号查询"| R
  D -->|"路由与结果复查"| N
  JS -.->|"定时、任务与回执"| S
  D -.->|"outbox"| JS
  D -.->|"提交后"| RT
  RT -.-> P
```

| 部件 | 责任 | 并发边界 |
|---|---|---|
| gRPC 入口 | 用户、应用或服务主体校验，幂等，租户与对象范围，参数转换 | 控制面、信号写入、只读查询各有并发预算 |
| 实例与策略用例 | 切版、连续序号、状态机、活动键、计时意图和处置记录 | 跨副本靠 PG 行锁、唯一约束与版本条件 |
| 后台处理 | 托管对账、缺号补齐、解除静默复检、桶封闭、授权复核、定时登记、回执核对 | 按租户轮转，事务内领取，事务外 RPC，回写必须匹配领取代次 |
| 消费与外发 | `pkg/mq` pull、inbox、outbox、core 实时提示和 `pkg/lro` 步骤执行 | durable 多副本共享。outbox relay 与过期清理分别选主 |

### 4.2 关键决定

| 决定 | 理由与代价 |
|---|---|
| 一份策略只从 alarm 写入。rule 保存不可变运行计划 | 防止两个入口改同一阈值。激活需要对账，调用者可见期望与实际修订 |
| 用实例 ID 表示一次异常，用稳定键关联历次异常，用修订内连续号推进输入 | 清除后可再次触发，晚到旧信号无法覆盖新状态。缺号时暂停该键 |
| 先持久化业务事实，再选择通知方式并异步派发 | 通知故障不丢失处置依据。风暴模式引入最长一个窗口的等待 |
| 处置规则固定在首次触发修订，资格和静默实时复核 | 轮值与停权即时生效，旧事故不因一次普通编辑变更升级计划。旧路由停用时明确记录阻断 |
| 读当前实例与只追加流水分开 | 实例列表无需重放，统计字段可复算。月底重投由非分区业务键裁决 |

## 5. 领域模型

### 5.1 对象和标识

| 概念 | 定义与不变量 |
|---|---|
| `AlarmTemplate` | 租户内产品模板。发布生成不可变 `template_revision`，保存物模型版本、字段标识、单位、默认值与允许覆盖边界。策略须显式升级引用 |
| `AlarmPolicy` | 固定对象种类与去重维度的逻辑策略。草稿 etag、期望修订、活动修订、托管版本和生效时间分开记录。严重度 1～5，5 最严重 |
| `PolicyRevision` | 目标、判定、覆盖集、处置、授权和依赖修订的快照。回滚产生更大修订，禁覆盖旧版。可用 `binding_id / version_id / release_id` 追到 rule |
| `AlarmObject` | 设备对象携带 `device_id + product_id`，分组和产品限定选集。平台对象携带 `source + kind + scope + subject_id`。两种 oneof 互斥，平台对象无设备字段 |
| 活动键 `K` | `(tenant_id, policy_id, object, dedup_values)`。对象取设备 UUID 或平台元组，设备产品 ID 做一致性验证。键中不含严重度、版本、时间或 mid |
| 信号序列 `S` | `(K, policy_revision)`。rule 分配 `signal_seq`，从 1 开始递增。一个 `action_id` 只可绑定一份规范化内容 |
| `Alarm` | 一轮异常一个 `alarm_id`。活动态包括 `FIRING / ACKNOWLEDGED / HANDLING`。清除时立刻释放活动键，旧实例仍可补处理说明和关闭 |
| `AlarmRecord` | 含操作者、信号及因果引用、前后版本、计数变化、处置原因、定时和通知引用。未落到实例的过期、空清除也能按动作定位 |
| `AlarmSilence`、显式抑制关系 | 前者绑定时间和范围，后者依赖父告警活动状态。两者都不删除异常证据 |
| `OnCallGroup` | 值班组的每一修订定义时区、轮转、例外与兜底。查询时刻决定当班人，发送资格由 notify 再核验 |
| `AlarmExportTask` | `pkg/lro` 管理的租户任务，保存对象范围、查询截止点、进度及文件元数据 |

额外去重维度只许 0～4 个已声明的业务维度，例如单设备的探头号与错误码。支持受限枚举、布尔和有界整数。发布校验每个对象笛卡尔积最多 64 个组合，拒绝任意文本、时间戳、浮点、原始报文和未约束的用户输入。按声明顺序编码类型、长度和值，同一枚举只用规范编码，空元组也有固定编码，总长不超过 256 B。索引使用完整二进制键。缺值、越界与恢复维度不齐直接拒绝，禁止把几个探头合成同一实例。持续时长、迟滞、缺报与离线状态窗每个绑定的每个对象只允许一个固定元组，取绑定常量或静态对象维度。多个探头需要独立时钟时分成不同绑定。仅事件型和场景型可在每次命中时动态提取维度。

### 5.2 模板、目标与判定

模板允许预置默认值，策略可显式给出产品级参数，覆盖表仅保存特定设备的差异。逐字段顺序为设备覆盖、产品策略、模板默认。删除覆盖恢复继承。每个策略只绑定一个产品、1～500 个显式设备、一个静态或动态分组、或一种平台安全源。每策略最多覆盖 500 个设备，包含全部覆盖的托管规范上限 256 KiB，超限在预览和发布时拒绝。物模型相关规则必须锁定同一产品和已发布的模型修订。异构分组先限定产品，预览列出因产品不匹配而排除的数量。多条策略即使作用于同一设备也用不同的 `policy_id`。

| 类型 | 判定依据 | 恢复与重复 |
|---|---|---|
| `THRESHOLD` | 已发布属性与带单位的上下阈值。方向为高值异常时要求 `high > clear`。使用连续时长、最大采样间隔及有限乱序窗口 | 异常和恢复分别计时。处于两阈值之间保持已锁定状态，中断对应的待确认区间 |
| `EVENT` | 物模型事件与参数谓词，触发事件和解除事件需能提取相同去重维度 | 每个有效事件计一次，解除需匹配显式退出事件。未配退出时由人清除 |
| `OFFLINE_DURATION` | 已防抖 STATUS 离线证据，按会话 epoch 与同代次序比较，离线持续期到期时复核 | 更新的 ONLINE 才恢复。睡眠不作为离线，迟到旧会话无效 |
| `MISSING_POINT` | 绑定激活的首报宽限与最后有效测点的 `receive_time`。仅本测点续期 | 下一笔有效实时报值满足恢复条件后解除。设备其他属性、历史补发和单纯在线不能恢复 |
| `AGGREGATE` | rule 按 cron 调用 [受限聚合接口](p3-data.md)，所选结果须能唯一定位一个设备与去重元组 | 仅用已完成窗口判定。空结果和错误记未知。同一窗口数据修订不重发已经执行的动作 |
| `SCENE` | 已发布场景指定 `policy_id / policy_revision`、允许动作、对象映射与去重维度 | 只允许声明的 `RAISE / CLEAR`。场景负责顺序意图，策略不再创建一份托管判定 |
| `PLATFORM` | §6.9 的平台汇总样本，托管规则专用 | 仅完整、更新的样本可恢复。缺样触发数据质量告警 |

阈值、缺报与离线默认只在入态时发起。需要持续计数的策略可显式配置 `repeat_after`，至少 60 s，每次必须有新的有效证据。跨过多个重复间隔只补本次，禁止按停机时长批量补计。通知默认只发首次、升级、解除，重复计数不重置首次时间或升级时钟。场景和事件每个独立动作有一份原始 mid 与步骤标识，rule 对同次输入同一步骤先去重。

### 5.3 时间和因果

- `event_time` 是观察发生时间，运行时按它处理迟滞和乱序。`receive_time` 是平台接收时间，确定候选生效区间。告警不以设备时间比较两个动作的先后。
- `raised_at / acknowledged_at / cleared_at / closed_at` 取 alarm 的注入时钟，存 UTC。持有实例锁时对同一实例取上次状态变更时间与当前值的较大者，时钟倒退计指标。证据时间另存，故障补交不会产生负处置时长。
- `mid` 为本次输入 ID。`root_mid` 贯穿整次触发，`causation_mid` 指直接上游。由用户主动发起的处置新建根 ID 并保留关联的原始告警 ID。外发事件各有自己的 UUIDv7，重投复用已存 ID。rule 派生动作时推进 `hop`，alarm 保留输入代次，后续 rule 再派生时检查上限 8。
- 按秒、分钟或日分桶的区间均左闭右开。排班和周期静默用 IANA 时区，持久记录 UTC 边界和时区数据版本。统计默认 UTC，时间范围显式给定。

## 6. 关键流程

### 6.1 发布、切换与停用

策略提交、托管生效和本地确认是三个可独立失败的步骤。图中 `r` 是新发布修订，旧修订记为 `q`。

```mermaid
sequenceDiagram
  autonumber
  participant U as 租户发布者
  participant A as 告警服务
  participant D as 告警库
  participant W as 发布工作进程
  participant R as 规则服务
  U->>A: 预览影响和发布（etag、请求 ID）
  A->>A: 校验版本、参数、对象、授权及路由
  A->>D: 原子提交 r、期望修订、同步意图与审计
  A-->>U: 返回策略及准备进度
  W->>D: 带代次领取
  W->>R: UpsertManagedRule 或 DisableManagedRule
  R->>R: 校验、准备、切换并保存有效区间
  alt 信号先于回包
    R->>A: ApplySignal 指向 r
    A->>D: 保存待确认信号
    A-->>R: BUFFERED
  else 回包丢失或重启
    W->>R: GetManagedRule 按策略与修订对账
  end
  R-->>W: 生效修订、版本和生效时刻或明确失败
  alt 旧版 q 切至新版 r
    loop 在封存快照上分页
      W->>R: ListManagedSignalFences 按 r 查 q 的各键尾号
      R-->>W: 前代、兼容性、状态代、尾号和下一页
      W->>D: 暂存交接记录和分页进度
    end
    loop 对各兼容键补齐旧序列
      W->>R: 按缺号查询 GetAlarmSignal，并复核权限和成员段
      W->>D: 先提交 q 至尾号，再为该键放行 r
    end
    W->>D: 收齐交接结果，完成本地切换
  else 首次发布、停用或明确失败
    W->>D: 按已证状态推进或保持阻断，排入重检
  end
  U->>A: GetAlarmPolicy
  A-->>U: 期望、活动、进度、诊断和影响计数
```

1. **草稿与预览。** 保存只写草稿。`PreviewAlarmPolicy` 校验模板和产品物模型，以每台设备的有效参数检查单位、阈值次序、采样间隔、可恢复性、去重映射、目标、升级及通知预算。返回覆盖冲突、等待保留或重置、活动实例、路由变更、授权缺失和前 100 条诊断。大范围使用集合计数与有限 ID 示例，标注统计时刻和是否截断。`TestAlarmPolicy` 用服务凭证将规范、样本、授权引用、虚拟时间与依赖快照交给 `rule.PreviewManagedRule`，以统一内核做无副作用试跑，按同一输入对照旧版和草稿首个分歧。场景策略只验证映射和处置计划，场景本身由 rule 试跑。禁用真实定时、外发、密钥和写库端口。
2. **提交。** 发布时重新验证依赖修订及权限，检查草稿 etag。锁策略行，同策略至多一份准备或交接中的修订。交接未完成时拒绝下一次普通发布及回滚，停用可优先中断。固化 `spec_digest`、稀疏覆盖集、授权引用、预期前版及对应外部请求 ID。提交后返回当前策略和 `desired_revision`，用户轮询 Get。修改草稿不覆盖准备中的快照。停用立即设置本地阻断位，禁止新通知和自动升级，异步注销托管绑定。
3. **同步。** 后台以 `tenant_id + policy_id + revision` 调用 rule，重试沿用请求 ID。同修订不同摘要拒绝。服务超时只说明结果未知。每 2 s 对账准备中的修订，超过 60 s 告警，查询与重试直到明确终局。响应按租户、修订、绑定、发布代和预期前版比较，过期回包不能推进新指针。切换失败保留旧版，停用同步失败保持本地阻断。
4. **激活。** rule 决定 `receive_time` 所选的生效区间。`GetManagedRule` 的 `expected_revision,active_revision,effective_time` 分别对应期望修订、确认生效的修订和本地 `effective_at`。发布成功且计划生效时间未到时仍等待。alarm 从发送托管请求前的领取事务起冻结 q 新到的信号，q、r 先持久暂存。明确未切换且准备失败时恢复 q，r 暂存记 `SKIPPED`。首次生效且无前版时直接放行 r。有前版时确认 rule 已生效后进入 `HANDING_OVER`，分键交接。
5. **交接与停用。** 领取、确认和停用对策略行加排他锁，普通信号取共享锁。已提交的 q 动作始终有效。交接以被 rule 封存的前版序号为界，按下述协议补齐。停用先阻断新动作，清空活动指针，给未提交的信号记明确跳过原因。未清除实例打上 `review_required`，不增加恢复计数。回滚从历史定义新建更高修订并执行相同协议。
6. **场景特例。** `SCENE` 只接受固定设备集，发布在 alarm 一次提交后生效。rule 发布场景前调 `GetSignalTarget` 核实修订、设备集、动作和维度，禁止将托管策略作为场景动作目标。策略变更要求显式重新绑定，旧场景动作标为失效。规则静态判环拒绝以本策略的事件再次向自身写入。

**逐键交接。** 只靠调用返回顺序无法知道旧修订尚在途的最后一个动作。rule 在同一切换锁下封存 q 的每个活动键和有信号历史的键，记录兼容性、`state_epoch`、`final_signal_seq`。封存后禁止为 q 增发新号，已经分配的动作仍可按号查证。

1. 工作进程按 r 请求 `ListManagedSignalFences`，封存未完成时退避，非状态窗可省状态代。校验前代恰为 q，按 `object + dedup_values` 保存不可变交接行、页令牌和读取进度。每页事务核对领取代和快照身份，重复页仅可写相同内容。页令牌空才证明该快照完整。尚未在快照见到的键，必须等完整读完才能判定是全新键。已有 q 序号但清单缺行、尾号倒退、同键不同状态代均阻断并告警。
2. 对兼容键检查原动作、授权和连续成员段。由 q 的 `next_seq` 起顺序执行到 `final_signal_seq`，缺少的尾号即使后面没有信号也按 §6.2 反查。每一条按 q 的原始判定处理，保留 q 的动作和处置计划。禁止用 r 重算。对账与入站重投争用同一键和游标锁。原动作已提交时不再写第二份流水。
3. 锁定策略、键和交接行，当 `q.next_seq = final_signal_seq + 1`，同事务把本键置为已完成，允许 r 从序号 1 推进。若 q 没有动作，尾号为 0。r 已暂存的 CLEAR 必须在交接之后应用。其他已交接的键可独立前进。全部页已读且每键有结果后本地状态置 `ACTIVE`，q 才退役。进程在任一事务后退出时，从已存页或第一个未完成键继续。
4. 明确不兼容、离组、停用或失权的键不再补做旧动作。按封存尾号持久化跳过区间、原因和依据，已收信号逐条记 `SKIPPED`，迟到原动作按区间给相同结论，不把跳过号算成一次处置。r 需新证据重建状态。先前仍活动的实例保留待复核，禁止配置变更制造恢复。若确认兼容后才发现授权断档，冻结受影响键，待新证据重建证明或经停用再授权后再放行。事实或授权不明时不得自行决定跳过，缺号进入 §6.2 的超时与复核路径。

**局部覆盖的切换边界。** rule 按对象比较有效判定参数、时间语义、维度、作用范围和状态节点。相同者沿用 `state_epoch` 和原等待截止时间，切换后才满足的动作引用 r。仅 B 阈值改变时，A 保留已有 240 s 的连续观察。B 取消旧等待，从当前有效新证据重新计时。对活动或尚有未确认信号的旧对象，只继承异常可能仍在持续的事实，新证据须重新满足完整恢复条件。旧 CLEAR 尚在途时也允许新证据补发一次 CLEAR。alarm 对无活动实例的 CLEAR 仅推进序号。变更对象种类、模板绑定的测点含义或去重维度必须另建策略。

**分组和移出。** rule 独占 [device 增量读模型](p3-integration.md)，每 2 s 核对变更。静态组用成员，动态组限定稳定元数据，含连接态或固件版本的条件在发布时拒绝。rule 派发前核对对象，信号带 `scope_revision`、原 `membership_segment_id` 和授权引用。若原作用范围已失效，以原序号返回跳过证明。alarm 对仍活动的托管实例在发布或范围变更对账时调用 `CheckManagedObjects`，每页至多 500 个唯一设备。每 60 s 扫完一轮为规划目标，外发前单独复查，不等待扫描。移出、删除、无兼容物模型或规则权限撤销都停自动处置并标记待人工复核。授权服务暂不可用时保留待办重试。再次加入需新成员段和新证据才允许继续处置，旧意图及未执行阶段不得跨段发出。

### 6.2 接收、去重、乱序与缺号

`ApplySignal` 只接受 rule 的内部调用。下图展示同一轮里 CLEAR 先到的情况。每笔业务写入均在租户事务中完成。

```mermaid
sequenceDiagram
  autonumber
  participant R as 规则动作工作进程
  participant A as 告警服务
  participant D as 告警库
  participant W as 缺号处理进程
  R->>A: CLEAR，序号 2，动作 B
  A->>D: 写入 B 并建立序列游标，缺 1
  A-->>R: BUFFERED
  W->>R: GetAlarmSignal 查序号 1
  alt 可恢复
    R-->>W: 已提交的原始动作 A 或有依据的跳过证明
    W->>D: 锁定活动键并提交序号 1
    W->>D: 继续提交序号 2 并释放活动键
  else 暂时无法证明
    W->>D: 保存退避与诊断，不跳号
  end
  R->>A: 重投动作 A
  A-->>R: 返回已保存结果
  R->>A: GetSignalResult 查询 B
  A-->>R: 返回最新处理结果与实例引用
```

**同一事务的执行顺序**

1. 验证 SERVICE 身份、租户、策略、已发布对象约束、因果链、绑定和计划修订。对 `simulated` 输入仅计数并返回跳过，禁止登记业务动作。历史补发不进入实时判定。未知字段、非法哈希、越界 hop 与伪造平台源直接拒绝并计指标。
2. 校验 API 请求幂等记录。以 `(tenant_id, action_id)` 和 `(tenant_id, S 中其余列, signal_seq)` 建两条唯一约束。重复且规范内容相同复用同一处理结果，同动作换对象、同序号换动作或内容冲突是永久错误，禁止用新内容替换旧证据。规范内容包含直接输入 mid、来源步骤、计划、证据摘要和动作类别，不包含本次传输时间、重试次数。
3. 按顺序锁策略、`alarm_key`、序列游标及当前实例。同一层多行按主键升序。首次对键使用唯一插入后加行锁。先查 §6.1 的交接记录，按已封存的跳过区间返回跳过，兼容且未完成的 q 允许补齐到尾号。其余已退役修订记过期，已知尾号以外的新动作隔离。等待交接、修订未确认或授权暂不可用的信号先持久暂存。若 `seq > next_seq`，记录缺口和下次核实时间。若 `seq < next_seq` 且动作存根已清理，返回过期，不应用。只在 `seq = next_seq` 时执行业务。
4. 依 §7.1 执行开单、计数、清除或无操作。写流水、计数、实例、活动键与 `next_seq + 1`，需要时同事务写处置意图、待登记的定时器、DOMAIN 和审计 outbox。匹配无活动实例的 CLEAR 记 `NO_ACTIVE`，不发恢复事件。提交后再返回结果，实时提示独立尝试一次。后续连续已暂存信号由同副本立即唤醒的工作进程逐笔推进，进程退出时由扫描接管。
5. 对连续号的等待只锁该键。2 s 未见前一号时经 `GetAlarmSignal` 补查，不保留数据库锁。返回原请求就复用原 ID 进入同一路径，只有 rule 已永久取消且有同序号终态证明才写 `SKIPPED` 并跨过该号。`NOT_FOUND`、超时、权限不确定都不等同于取消。每键缓冲上限 128，单租户上限 10,000。超出对新远期号返回 `RESOURCE_EXHAUSTED`，保留补齐当前号的独立预算。
6. 退避从 2 s 到 60 s，持续 24 h 转内部 `REVIEW_REQUIRED`，对外仍返回 `BUFFERED` 并标待复核，保留原动作至少 30 d。操作员可依据原决定重新查询和交付，无法证明时停用并发布新修订，旧序列封存，逐条审计未解决的缺号与人工处置。禁止自动合成 CLEAR、跳号或把后到 RAISE 当新一轮。积压从解除阻塞时开始计实际处置时长，证据时间原样保留。

**两个独立的重放窗口。** 服务请求 ID 在 24 h 内回放首次响应，因此首次 `BUFFERED` 的完成结果要用 `GetSignalResult` 读取。动作与序列记录覆盖更长的业务重放期。序列游标与交接记录保留至修订退役且未决项排空后至少 30 d。清理完成后仍由策略活动指针拒绝退役修订。rule 的同源输入幂等先于这里的动作幂等，不能只检查原始 mid，否则同输入的合法多步骤会互相吞掉。

### 6.3 接手、处理、清除和主动恢复

- 首次触发创建实例并固定 `opening_revision`、初始严重度、产品、去重语义、通知和升级计划。计数增加只更新独立窄表。当前判定版本另存 `last_signal_revision`。处理人和第一次确认时间一经填写保持不变。
- `AcknowledgeAlarm` 显式接手并停止未到期升级。`AddAlarmNote` 在已确认后进入处理中，之后可多次追加。清除后至关闭前也可补记，禁止借添加说明重开。用户只可追加自己署名的记录，文本上限 1,024 个字符，加密保存。
- **自动恢复**由 rule 根据退出条件主动生成 CLEAR。越过恢复截止点时无需等待下一次触发。定时器只唤醒复核，必须有未过期的连续证据。离线到在线、证书吊销等离散事实用更高版本确认。云端重启、缺报和条件从配置中删除均不构成退出证据。
- **手工清除**要求当前 etag、清除原因与单独权限。标记 `MANUAL`，保留仍需核实的测点。对有明确持续异常锁存的托管条件，在 K 上置 `await_exit`，后续重复 RAISE 只记阻断，直到取得一次有效 CLEAR 解除锁存。事件与场景按次触发，手动清除后允许新的有效事件开新实例。若切版时仍在等待退出，必须继承潜在活动标志，禁止直接清空。
- **关单**只允许已清除实例并要求结论码。无需人为确认已经自动恢复的短告警。它们纳入恢复时间，确认时间记缺失。处置和结案的审计与状态变更同事务，过期的 etag 返回冲突。

### 6.4 静默、拓扑抑制与解除

每次开单、升级、恢复及通知成形前重新计算处置资格。先检查停用、授权三代次和连续成员段，再检查父告警、静默、阶段是否仍有效，最后决定进入风暴桶或直接通知。记录全部命中原因，展示时按这个顺序取主因。被抑制或静默的实例仍可查、可确认、有计数与恢复流水，仍向授权会话发送状态提示。默认不向告警联动分支提供可派发的触发，其他独立规则动作不受影响。

| 项 | 约束与行为 |
|---|---|
| 静默范围 | 指定策略，可再限定严重度及最多 1,000 台设备。一次性 UTC 区间最长 30 d，或 IANA 时区每周重复区间并设生效和失效日，最长 90 d。匹配取并集，区间交界不重复 |
| 计划变更 | 新增、撤销、缩短均需原因及审计。更新生成新 revision，仅影响提交后的判断。每次决策记录匹配规则 ID、revision、截止时间和再次检查时刻。重叠时取最早下一边界复算 |
| 显式关系 | 一个离线时长父策略和一台父设备，关联同租户指定策略下 1～1,000 台子设备。父策略只有一个活动键且禁止作为子策略，拒绝环、自引用、多父冲突、平台对象及读不到的对象。策略发布即时检查，接管动态拓扑前不依据名称猜测父子 |
| 父告警有效 | 父实例处于活动态，且父判定仍有依据、未脱离作用范围。父被确认仍可抑制，清除即停止。父尚未触发或关系无效时不抑制。父数据不确定时记录 `SUPPRESSION_UNKNOWN`，保留候选并限时重查，超过 30 s 且通知授权仍有效时按未抑制处理 |
| 解除 | 父清除、静默边界、关系变更或撤销在本地安排重查，另每 30 s 扫过期待办。逐批锁实例，重新判断其他原因。已清除且从未对外生成过触发通知的实例不补发孤立恢复通知。已确认不补升级。仍异常未接手时只发一份当前阶段摘要，已跨过的较低阶段记合并 |
| 并发 | 父状态、静默、关系变化在事务中提高相应控制版本。通知决策持共享锁核对所读版本，不匹配先重算。大批子设备只登记分页复查意图，禁止在父事务内逐台更新。已提交到 NOTIFY 的事实无法保证撤回 |

**处置证据。** `AlarmRecord` 返回 `level`、`stage`、`disposition` 与 `recheck_time`。阶段 0 为首次通知，1～5 为升级，−1 为恢复。`matches` 保存每项命中的原因、引用与修订，有限区间还记录截止时间。每次最多返回 100 项，截断时设置 `matches_truncated`。受限数据范围仅返回去重原因，隐藏控制对象与时刻。`ESCALATION_HELD` 标记到期受阻，`ESCALATED` 标记取得升级资格，`SUPPRESSED` 保留封桶复核时的资格变化。`NOTIFICATION` 和 `DELIVERY` 分别记录意图与回执，不能以是否存在通知 ID 代替流水类型筛选。

**时间竞态示例。** 子设备先开单、父离线晚 2 s 到达。如果处于 20 s 风暴窗口，封桶前可重新判定并抑制该子设备。如果直接通知已提交，父告警只阻断后续处置。处置记录分别保留首次判定和最终原因，避免将已经发出的通知显示为从未发送。

### 6.5 升级和定时器

每个策略最多 5 级，指定相对首次触发的绝对偏移和标明告警用途的路由修订。常规告警的首次路由与全部升级路由均须属于 `ALARM`，安全策略的全部路由均须属于 `SECURITY`。偏移按秒严格递增，最短 30 s，最长 7 d。升级固定以 `raised_at` 为起点，确认、清除、停用及权限撤销使未来阶段失效。计数、渠道拒绝、静默或轮班不会推迟时间轴。任一时刻最多保留一个有效的下一阶段定时意图。

下图给出确认和到期交叉时的提交边界。

```mermaid
sequenceDiagram
  autonumber
  participant A as 告警工作进程
  participant D as 告警库
  participant S as 调度服务
  participant T as 定时器流
  participant U as 处理人
  A->>D: 创建实例与第一阶段定时意图
  A->>S: ScheduleTimers，实例键与代次
  S-->>A: 逐条登记结果
  par 人工确认
    U->>A: AcknowledgeAlarm
    A->>D: 锁实例，置已确认并登记取消意图
  and 消费到期
    S->>T: TimerFired
    T->>A: 到期消息
    A->>D: 核对阶段、代次、计划时刻与活动态
  end
  alt 确认先提交
    D-->>A: 记录已取消，不升级
  else 到期先提交
    D-->>A: 记录本级处置与下一代，确认再取消下一代
  end
  A-->>T: 事务完成后确认消息
  A->>S: CancelTimers 带 max_version
```

- `timer.alarm.escalation` 的 key 为实例 UUID，version 取从 1 起不回退的升级代。`timer.alarm.storm` 的 key 为桶 UUID，version 固定 1。payload 留空，登记 UTC 微秒精度计划时刻及 32 字节 `payload_digest=SHA-256(空字节串)`。登记和取消批次各 1～500 项，取消必带 `max_version`。每代意图的 `owner,tenant_id,kind,key,version,fire_time,payload_digest` 不可变。
- `CREATED / REPLACED / UNCHANGED` 保存 `fire_id`。`SUPERSEDED` 时读取权威状态，禁止自动抬高代次覆盖。`QUOTA_EXCEEDED` 退避本租户并报警。已知未发起或明确被拒的有效意图按原代、原时间和原内容补登。调用结果不明先查 `GetTimer`，只有可排除记录已过保留期且确实无登记才可重试。
- `TimerFired` 正常消费核对完整意图、原始载荷、已登记 `fire_id` 和当前代次，到期且未撤销才执行。已撤销、已完成或已被替代的旧代只确认。提示早于回包、尚未到期或证据矛盾时，先落待核实记录再 ack。每秒扫描超过计划时刻 5 s 的未完成项，扫描只触发核实，禁止仅凭本地时间升级或封桶。
- 在事务外调用 `GetTimer`。同一意图的 `PENDING` 等待，暂时故障退避。补偿只允许 `FIRED`，逐项核实所有不可变字段、非空 `fire_id` 和当前时刻。登记回包和到期提示双丢时允许回填 ID，已有 ID 冲突时在同代尚未处理的条件下按旧 ID 比较替换并审计依据。`CANCELED` 与有效本地意图冲突、代次或摘要不符、超过结束后 24 h 已无权威证据，均隔离待人工复核。
- 补偿在租户事务重读代次、撤销、业务状态和已处理标志，复用正常处理函数，按 `(alarm_id,stage)` 或 `bucket_id` 与消息并发竞争同一条件更新。迟到回包不能覆盖核实结果。禁止向 TIMERS 伪造补偿消息。操作明细见 [scheduler](p3-scheduler.md)。
- 多级同时逾期时，选择仍未确认实例的最高到期级，低级逐级记 `COALESCED`，只登记下一个未来阶段。受抑制时更新最高待复检级，不创建请求。升级阶段已到达但尚未成形的候选在封桶前若已确认或清除，应记取消。
- `timer.alarm.orphan_check` 属于 [scheduler 固定巡检](p3-scheduler.md)，详见 §8.4。业务方不得调用定时器接口改动巡检计划。

### 6.6 风暴聚合与通知提交

风暴模式独立于 notify 的渠道合并。前者决定一个事故集合是否只生成一份通知请求，后者在路由内考虑收件人偏好、频率和供应商限制。

1. **确定桶。** 对每个可通知阶段生成唯一候选 `(tenant_id, alarm_id, stage, occurrence)`。首次、各级、解除各一次，解除抑制只消费原先未通知的阶段。按 `tenant_id + policy_id + opening_revision + level + stage + route_id + route_revision + window_start` 分桶。默认 20 s，允许 5～300 s。以服务首次判定有资格的 UTC 时间除以窗口宽度向下取整。未启用风暴时直接生成单实例请求。
2. **入桶与封桶。** 首成员创建桶并同事务登记到期意图。其余写独立成员表，事务取桶共享锁，禁止每笔更新同一计数行。到期在排他锁内封闭成员集合。迟到事务遇到已封桶就按当前时间进下一开放桶，单一候选唯一约束防止重复归属。只有封闭后的成员参加排序。
3. **分批复核。** 按成员 ID 顺序每 500 条领取，事务外取授权及对象范围，事务内确认成员仍有效、未静默、未被新父告警抑制。恢复候选要求有已成形的首发或升级请求。记录排除原因。封闭后每 1,000 条合格成员作为一组，余数组保留。同一桶总数达到阈值时余数组也合并，否则逐条发送。阈值默认 20，允许 2～1,000。零条直接完成。每组原子固化成员与编号，重试以相同顺序和已存编号续跑，禁止根据重试时刻重排已提交成员。
4. **提交请求。** 成形事务再次按当前控制版本和实例状态检查，变化的未提交成员回到复核。分批处理时已成形组保持不变，最终组可能不足阈值。固定 `notification_id`、处置 `action_id`、业务键、路由版本、过期时间和来源记录，写 `alarm_notification`、成员关系与 NOTIFY outbox。唯一键为桶、分组序号或直发候选 ID。汇总件只带等级、数量、时间、类型和授权查询编号，禁止展开设备明细。
5. **短暂异常。** 在封桶前已经清除且没有任何已成形异常通知时，首发和恢复均记 `RESOLVED_IN_WINDOW`，仅保留事实流水。确认只阻止升级，仍保留尚未清除的首发。确认或清除发生在通知成形以后，不追撤已发生的事实，停用、越权和过期仍阻止实际外发。

### 6.7 值班轮转与通知结果

轮转以实际发生时刻 `occurred_at` 解析。直发用首次有资格的时刻，升级用本级计划时刻，解除抑制后的补发用解除时刻，汇总用桶的计划结束时刻。若授权故障造成延迟，原时刻与过期点不变。重放不会将昨天的异常交给今天的当班人。

| 场景 | 规则 |
|---|---|
| 常规排班 | 每修订一个 IANA 时区、当地起始日、1～8 周循环和最多 128 条班次。每条含周索引、星期、当地起止分钟和用户集合。跨午夜拆成相邻两段，同层交叉区间拒绝发布 |
| 临时替班 | 最多 128 个明确 UTC 区间。优先于常规，同层重叠拒绝。只替换匹配区间，预览同时列出换班前后用户和生效时间 |
| 兜底 | 无常规或临时班次时返回兜底用户。完全无人返回空集和有效修订，notify 记未覆盖，alarm 计缺岗并继续后续升级。服务错误返回可重试错误 |
| 时区 | 将给定 UTC 瞬间投影为当地日历后匹配半开区间。跳过的当地分钟无对应瞬间，回拨期间两个同名分钟均匹配同一班。轮转按当地日历天数计算。跨日边界、时区数据版本与临时替班在发布预览中显示 |
| 历史 | 按实际生效区间选 `schedule_revision`，禁止追溯修改已生效时间。保留退役修订和对应时区规则至少 90 d。解析结果按用户 UUID 去重排序，超过 500 人拒绝，禁止截断 |

图中通知接收和渠道结果各有确认点。重试调用方只能查到自己发起的意图。

```mermaid
sequenceDiagram
  autonumber
  participant A as 告警服务
  participant D as 告警库
  participant Q as 通知流
  participant N as 通知服务
  participant I as 身份服务
  participant E as 领域事件流
  A->>D: 固定处置成员、请求摘要与 outbox
  D-->>A: 已提交
  A->>Q: 发布请求并等待 PubAck
  Q->>N: NotificationRequested
  N->>N: 去重并提交通知任务
  N-->>Q: 确认消费
  N->>A: 核对原意图、授权与路由，解析当班人
  A-->>N: 授权有效期、组修订和用户 ID
  N->>I: 核实成员资格和所需联系方式
  N->>N: 检查订阅偏好与渠道限制
  N->>N: 执行发送、接收回执并提高结果修订
  N->>E: outbox 发布聚合结果
  E->>A: DeliveryChanged
  A->>D: 识别本地意图并按更高修订合并
  A-->>E: 提交后确认
```

**回执与修正。** `CheckNotificationAuthorization` 验证通知、动作、来源、路由和规范化请求摘要，再按 §14 复核资格。授权通过后，从持久意图给出 `event_type`（`TRIGGER / ESCALATE / RECOVERY`）、`merge_scope`（策略 UUIDv7）、`storm`（原意图是否进入风暴桶）和 `original_mid`（首发事件 ID）。notify 可据此归并与查证，禁止从业务键或模板变量推断，已进入风暴桶的请求不再次归并。初次生成发送计划和每批实际 SEND 前均调用，只读 QUERY 独立验权。notify 保存第一次成功的班表结果，重试仍按原时刻核验在职资格与订阅偏好。alarm 不读取联系方式。`QUEUED / PROCESSING` 表示处理进度，`ACCEPTED` 仅表示渠道受理。只有 `DELIVERED` 加有效回执依据可作送达证明。`FAILED / UNKNOWN / SUPPRESSED / PARTIAL` 分别保留原因和目标分类计数。更高结果修订可更正先前未知状态，不以枚举序号比较先后。

请求提交 60 s 后尚无结果、回证待定或发现 DOMAIN 缺口时，先查本地 outbox，再按 `notification_id + action_id` 调 `GetNotificationResult`。按 1、5、15、60 min 退避，使用与 `DeliveryChanged` 一致的顶层 `receipt_pending`、`reconcile_until`。前者包含 `ACCEPTED` 和 `UNKNOWN` 中仍待核验的逻辑目标。后者为最后一次真实物理尝试加 72 h，没发生外发时缺省。新的实际重试可延长截止点，按更高修订整体替换。24 h 仍无证明时分类为 `UNKNOWN`，notify 仍可于 48 h、71 h 查证。alarm 对未决目标在新截止点查一次权威结果，不能以首次入队时间或分类为 `UNKNOWN` 提前停止。72 h 到期后 notify 清理材料，缺证据的结果维持未知。明确未受理的失败项在原有效期内可以发起人工重试，调用 `RetryNotification` 并带期望结果修订和稳定请求 ID。默认有效期 1 h，路由可在 1 min～24 h 内收紧或放宽。自动含首次最多 4 次，显式最多 2 次，受 notify 统一预算限制。禁止因未见回执直接生成另一份通知。

### 6.8 统计、流水与导出

**统一统计口径。** 统计按 `raised_at ∈ [start_time, end_time)` 选择实例，以查询观察时点 `as_of` 计算其后续处置。默认取当前时间，可传不晚于当前且不早于结束边界的时刻。接口回显范围、观察点、时区、样本量与缺失数。时间维度按小时或自然日，跨夏令时的小时以 UTC 起点和当地偏移共同标识。

| 项 | 计算 | 说明 |
|---|---|---|
| 等级、产品、策略、趋势 | 触发实例 `count`，活动数、恢复数按观察点分别计算 | 等级和产品取首发快照，平台样本单独分组。静默、抑制默认计入，可按首次原因过滤 |
| 命中与 Top N | 命中次数为入选实例截至观察点的有效 RAISE 数，首次也计。Top N 按设备、产品或策略的实例数或命中数降序，再按 ID 升序 | N 为 1～100。重投、跳过、通知重试不计入。授权过滤在排序和截取前 |
| MTTA | 观察点前已确认样本的 `sum(acknowledged_at - raised_at) / acknowledged_count` | 未确认及直接恢复不贡献分母。处理记录不隐式确认 |
| MTTR | 观察点前已清除样本的 `sum(cleared_at - raised_at) / cleared_count` | 按异常清除计，分别列自动、手工样本数。结案时间另列，禁用关闭时间替代清除时间 |

所有时长按毫秒累计，最后一次除法，分母为零返回缺失值和 0 个样本。例有三次告警，前两次分别在 2 min、4 min 确认，第一次 10 min 自动恢复，第二次仍活动，第三次 5 min 未确认即手工清除。取观察点晚于上述处置，MTTA 为 3 min，MTTR 为 7.5 min。

**查询计划。** 统计及导出仅接受首次开单时固定的等级、产品、设备、策略、触发时刻和处置主因作为筛选项。`state` 和 `update_time` 只适用于当前实例列表。实例时间轴保留首次确认和清除时刻，趋势与 Top N 在相同授权谓词下执行参数化聚合。历史命中按月裁剪 `alarm_record`，取每实例观察点前最后一份有效累计命中数。当前快照走 `alarm_occurrence`。查询窗口最长 31 d，观察点相对起点不超过 180 d 且起点不得早于可查询下界。按 `created_at` 双侧约束分区，无法覆盖的观察点返回范围错误。统计使用单条查询的一致读视图，超时提示缩小范围，禁止无界扫全表。

**导出。** 采用 [ADR-0036](../adr/0036-long-running-task-framework.md) 的事务外准备和事务内步骤推进。`STATISTICS` 导出同口径分组结果，`RECORDS` 导出逐条事实。记录文件不含备注正文、设备原值、外部联系人或预签名 URL。

```mermaid
sequenceDiagram
  autonumber
  participant U as 用户
  participant A as 告警服务
  participant D as 告警库
  participant Q as 任务流
  participant O as 对象存储
  U->>A: 创建导出任务
  A->>D: 授权快照、配额、任务、审计和首步 outbox
  A-->>U: 返回排队中的任务
  loop 按步骤执行
    Q->>A: TaskStep
    A->>A: 复核当前权限并准备固定范围内的下一片
    A->>O: 以稳定分片号写入
    A->>D: 锁任务，核对步骤与取消，推进检查点
    A-->>Q: 提交后确认
  end
  U->>A: 申请下载地址
  A->>A: 核对当前授权、文件与时间
  A->>D: 写签发审计，不含地址
  A-->>U: 短期签名地址
```

1. 每租户最多 3 个活动任务、每天 20 个。首步固化规范化过滤器、授权快照、UTC 观察点和最大行数 100,000。授权复验失败不扩大范围，撤权或租户代次变化终止。单次统计结果最多 1,000 行并在同一步生成。明细按 `(created_at, id)` 严格递增，每页 1,000 条，超过上限整单失败。
2. 统计结果首次一致读后将分组值与摘要持久化，重做直接复用，避免上传超时后以新样本覆盖旧文件。明细只取首步截止前的不可变流水，不跨步骤持有长事务。并发尚未提交的旧时间记录可能不在本次文件中，结果元数据说明截止点和已读行数。稳定重跑要求固定每个分片的输入。生成前将该片的记录 ID 与分区键按每批最多 1,000 个暂存，分片输入封存后才上传。重做复用原清单，不重新查询变化中的集合。
3. CSV 使用 UTF-8、固定列序与 UTC 时刻，按 CSV 规则转义，引号、换行及可被表格软件解释为公式的自由文本需专项测试。每片约 8 MiB，最后一片可较小。写入 `iot-exports/{tenantId}/alarm/exports/{taskId}/alarms.csv`，通过 `pkg/oss.TenantKey` 构造对象键。完成上传回包丢失时核对既定键、任务元数据和文件摘要，有疑问不签发。
4. `params` 限 8 KiB，超限请求的规范条件与授权保存到 `alarm_export_spec`，任务只留关联 ID 与摘要。`checkpoint` 限 256 KiB，`result` 限 64 KiB，分片清单独立持久化。按 [P3 数据任务](p3-data.md) 共用 `RunnerOptions.SettleTimeout=10s`，终态清理用 `CleanerOptions.OnDeleteExpired` 在删除任务的同一事务中清理独立参数。
5. 取消与失败无可下载结果，`OnTerminal` 在进入终态的事务内仅归还一次配额。取消提交后显式调用 `Store.Committed`，`AfterTerminal` 中止未完成上传。取消与上传完成竞争留下的对象不能签发。临时清单按任务异步清理。结果对象有效 7 d，残片 1 d 由生命周期清理，任务元数据保留 30 d。仅授权通过并写入签发审计后返回最长 15 min 且不超过剩余寿命的签名链接。已签名链接在有效期内仍可使用，转发泄漏和撤权延迟作为剩余风险登记。

### 6.9 平台安全样本

平台安全告警是确有租户归属的业务事件。每个来源事务将规范化样本与 outbox 同时提交。rule 的 `rule-security` 只允许匹配专用托管策略。租户选择启用内置模板和处置路由时走同一授权与版本流程。未知租户、平台根 CA、节点故障、限流器自身异常进入运维告警，不分摊给任意租户。

启用时创建 `PLATFORM` 策略，用 `spec.platform` 的 `source`、`kind`、`scope` 选择下表之一。平台内置判定在 rule 执行，来源样本决定 `subject_id`。P3 固定下表阈值、解除条件和采样周期，策略不能附加设备参数或覆盖项。租户配置级别、处置与通知路由，所有通知分支都必须使用已审批的 `SECURITY` 路由。

| 来源、类型及 scope | 取值与频率 | 默认触发 | 默认解除 |
|---|---|---|---|
| iam / `AUTH_FAILURE / IAM` | 本租户已确认归属的真实登录失败数，UTC 每分钟一桶，排除未知租户、依赖超时、限流拒绝 | 连续 2 个完整桶各 ≥ 50 次 | 连续 3 个完整桶各 < 25 次 |
| device / `AUTH_FAILURE / MQTT` | connector 在取得可信设备归属后，认证拒绝的次数，UTC 每分钟一桶 | 连续 2 桶各 ≥ 50 次 | 连续 3 桶各 < 25 次 |
| device / `CONNECTION_FLAP / MQTT` | 已认证后 30 s 内异常断开的连接数，按断开时刻每分钟一桶，排除正常退出、主动踢线与计划排空 | 连续 2 桶各 ≥ 20 次 | 连续 3 桶各 < 10 次 |
| pki / `CERT_EXPIRING / LEAF` | 每日分批读未吊销的租户叶证书，值为剩余整秒，按证书 UUID 隔离 | 首次进入剩余 30 d 内，过期保持活动 | 证书吊销或经权威绑定确认已替换时向原证书发送 `resolved=true` |
| device / `QUOTA_NEAR_LIMIT / DEVICE_COUNT` | 每 5 min 读取本租户设备用量 `value` 与正的生效上限 `limit`，零或未知上限不求比率 | 用量 ≥ 90% | 用量 ≤ 80% |
| P4，data / `QUOTA_NEAR_LIMIT / QUOTA_*`（产品、物模型存储、规则、文件、升级包、排队指令、在线连接、日消息） | 每 5 min 随用量采样产生，用量大于 80% 时发送，回落后再发送一次，见[配额与计量](p4-quota.md)第 9.4 节 | 用量 ≥ 90% | 用量 ≤ 80% |
| P4，device / `REGISTRATION_ANOMALY / REGISTRATION` | 每 5 min 一个窗口，值为激活前重复注册数加新来源数，见[设备凭据](p4-credentials.md)第 14.1 节 | 单个窗口 ≥ 5 | 连续 3 个窗口为 0 |
| P4，pki / `CERT_EXPIRING / TENANT_CA` | 每日对启用与停用状态的租户 CA 采样，值为剩余整秒，按租户 CA 的 ID 隔离，见[设备凭据](p4-credentials.md)第 14.2 节 | 剩余 30 d 以内 | 进入删除中时发送 `resolved=true` |

试跑使用与正式输入相同的窗口宽度。配额样本的 `AlarmSample.value` 为整数用量，`AlarmSample.limit` 为正的有效上限。旧客户端省略上限时不能判断占比，保留原有告警状态。[跨服务契约 §7.1](p4-contracts.md#71-字段编号)列出字段和升级次序。

虚拟时钟从首个接收时刻启动，按接收顺序推进，跨度最多 24 小时。平台样本按桶末判定，桶末通常早于接收时刻。对象未指定状态生效时间时，取虚拟起点与该对象首桶终点中较早的时刻作状态下界。显式指定的生效时间保持不变。

**汇总的可靠性边界**

1. connector 在认证或会话边界只做有界内存计数，按启动实例 `boot_id` 和租户隔离。后台用稳定 `request_id` 调 `device.ReportSecurityWindow`，同租户、`boot_id` 和窗口只接受一个不可变计数。保留连续活跃租户的零桶。device 汇总到窗口结束后 30 s，同一来源、类型、对象和时间窗只提交一条最终样本。
2. 以最近参与该租户的节点集合复核完整性。漏报、节点切换、队列溢出、迟到或首次无法核实覆盖时标 `complete=false`，记录数据质量指标并中断连续性。连续无活动且无会话的实例在第 5 个完整零桶封口时固定 `retired=true`。device 同事务核实本桶与前 4 桶后确认退出，发生新活动时重新建立基线。零计数、长期缺报均不能替代退场证据。中途重启且从未交付该租户计数存在漏检风险，靠 connector 节点异常和采样中断指标补充，禁止宣称覆盖全部失败尝试。
3. iam 与 device 从本库汇总有租户 ID 的事实。pki 以证书 ID 记最后已发布的有效样本和终结标记，重复吊销或更换不重复清除。各来源保留规范样本至少 30 d，按窗口唯一键对账，过期证据只能解释历史，不能补发实时动作。
4. `SecuritySample` 不含账号、IP、设备密钥、证书正文和序列号。只处理 `window_end` 严格递增的样本。缺测、值不全或 `complete=false` 中断连续计数，保留已有实例，不推导 0。按[统一运行时 §7.4](rule-runtime.md)，断档后的首个完整、可信桶从 1 重新计数。配额模板只需一个桶，正上限下用量 ≤ 80% 即解除，即使后续不再发送样本。要求连续 3 桶的模板还要再收到相邻的 2 个合格桶。比例比较用有界整数运算。

#### TLA+ 模型

[QuotaSignal](tla/alarm/QuotaSignal.tla) 的一个配额范围有四个窗口，第 2 桶缺测。默认配置遍历 11 个状态，检查旧桶不能倒退水位、第 3 桶完整回落可解除。若忽略断档后的首桶，[最后一次回落](tla/alarm/README.md#配额告警的解除条件)就可能失效。模型允许重投与乱序，未覆盖变更限额、缺失的回落消息最终能否送达或实际通知。

[Registration](tla/quota-registration/Registration.tla) 对单租户的一个注册异常策略检查六个窗口，默认配置遍历 128 个状态。重投或乱序不倒退水位，断档、非零值和不完整桶均中断连续计数。开警后，接纳三个相邻完整零桶即解除。模型不假定样本一定送达，不涉及样本生成或实际通知。

[QuotaPreview](tla/quota-preview/QuotaPreview.tla) 用一个试算对象和两个迟到的完整桶检查首桶生效边界。默认配置遍历 6 个状态，未指定生效时间时先开警再解除，指定生效时间晚于首桶终点时不触发。未覆盖真实通知或不同对象的隔离。

### 6.10 启停和接管

启动先验证配置、密钥、服务令牌白名单、PG 迁移版本、当月分区和流参数。创建或绑定 durable 后开启 relay 与工作池，恢复未完成领取和发布进度，未建立授权租约前禁止外发。各副本只用自己的服务身份。下游不可用不触发无穷重启。

退出先撤就绪与新领取，停止拉取，等待事务完成，提交过的意图可由其他副本继续。未提交的步骤保留未确认消息。随后释放租约、停止 relay 与订阅、关闭 gRPC 客户端和连接池。所有后台循环由 `server` 的取消上下文和 errgroup 管理，禁止每个告警起一个常驻 goroutine。

## 7. 状态机

### 7.1 告警实例

一次异常的生命周期在清除时释放活动键，结案独立进行。

```mermaid
stateDiagram-v2
  state "未确认" as FIRING
  state "已确认" as ACKNOWLEDGED
  state "处理中" as HANDLING
  state "已清除" as CLEARED
  state "已关闭" as CLOSED
  [*] --> FIRING: 首次有效 RAISE
  FIRING --> FIRING: 新命中计数
  FIRING --> ACKNOWLEDGED: 人工接手
  ACKNOWLEDGED --> ACKNOWLEDGED: 新命中计数
  ACKNOWLEDGED --> HANDLING: 第一条处理记录
  HANDLING --> HANDLING: 追加记录或新命中
  FIRING --> CLEARED: 自动或人工清除
  ACKNOWLEDGED --> CLEARED: 自动或人工清除
  HANDLING --> CLEARED: 自动或人工清除
  CLEARED --> CLEARED: 补记说明
  CLEARED --> CLOSED: 提交结论
  FIRING --> CLOSED: 设备已删除（P4）
  ACKNOWLEDGED --> CLOSED: 设备已删除（P4）
  HANDLING --> CLOSED: 设备已删除（P4）
  CLOSED --> [*]: 封存
```

| 输入 | 前置条件与提交结果 | 同时到达的另一动作 |
|---|---|---|
| RAISE | 无活动实例且未等待退出则开新单，否则只为既有活动实例加一或记阻断 | 序号相同只提交一次，序号不同按顺序应用 |
| 确认 | 仅 FIRING，第一次确认时间固定，撤销未来升级 | 同请求回放。另一用户仍带旧 etag 时冲突，禁止覆盖接手人 |
| 处理记录 | 已确认、处理中或已清除，追加不可更新的说明 | 已清除状态保留。先关单则拒绝追加 |
| CLEAR | 活动态清除一次，并取消当前代定时。无活动则仅解除等待退出或记空操作 | 人工清除晚于已清除事实时返回当前实例，不重复写。更旧的实例 ID 无权影响当前轮 |
| 关闭 | 仅 CLEARED，收尾必须有结论 | 已关闭同请求幂等。任何通知回执都不能重开 |
| 设备清理关闭（P4） | 活动态与 CLEARED 都直接关闭，结论为 `DEVICE_DELETED`。活动态不写清除时间与清除方式并取消定时，CLEARED 保留原清除时间。去掉复核标记（[清理与注销](p4-purge.md)第 7.1 节） | 人工动作先提交时在其结果上关闭，已关闭的只去掉复核标记 |

`review_required`、静默和处置阻断是独立标记。即使切版后已不再监测该设备，也应能找到最后一个有效活动实例。新一轮采用新的 UUIDv7。新信号、确认和关闭都禁止修改历史实例的首次触发时间。

### 7.2 发布与信号

模板和策略共用不可变修订的生命周期。模板通过校验后直接激活，策略存在托管同步步骤。失败后重新发布分配下一个修订。

```mermaid
stateDiagram-v2
  [*] --> DRAFT: 保存
  DRAFT --> PREPARING: 校验与授权成功
  PREPARING --> PREPARING: 回包未知并对账
  PREPARING --> FAILED: 明确拒绝
  PREPARING --> ACTIVE: 首次或无需前代交接
  PREPARING --> HANDING_OVER: 核实生效并开始读取前代尾号
  HANDING_OVER --> ACTIVE: 所有键有连续前缀或跳过证明
  HANDING_OVER --> DISABLED: 有权停用并阻断未决动作
  PREPARING --> DISABLED: 核实停用
  ACTIVE --> RETIRED: 新版完成交接或停用
  DISABLED --> RETIRED: 新版生效
  RETIRED --> [*]: 无引用且过留存期
  FAILED --> [*]: 诊断保留期结束
```

信号到达与实际执行可以分离。终态记录携带可解释的原因，重复投递不改变终态。

```mermaid
stateDiagram-v2
  [*] --> BUFFERED: 等待激活、前一号或授权
  [*] --> APPLIED: 当前可处理
  [*] --> STALE: 已退役或旧序号
  BUFFERED --> APPLIED: 前置齐备
  BUFFERED --> REVIEW_REQUIRED: 缺号超过 24 小时
  BUFFERED --> SKIPPED: 取消证明或明确拒绝
  BUFFERED --> STALE: 退役
  REVIEW_REQUIRED --> APPLIED: 原动作复核通过
  REVIEW_REQUIRED --> SKIPPED: 取得取消证明
  REVIEW_REQUIRED --> STALE: 策略已退役
  APPLIED --> [*]: 已决
  STALE --> [*]: 已决
  SKIPPED --> [*]: 已决
```

### 7.3 计时、降噪与通知

定时意图以本地事实为准，登记回包晚于到期时不能回退。

```mermaid
stateDiagram-v2
  [*] --> PENDING: 持久化意图
  PENDING --> ARMED: 登记成功
  PENDING --> PENDING: 暂时失败
  PENDING --> FIRED: 权威到期证据核验成功
  ARMED --> FIRED: 到期验证通过
  PENDING --> CANCELED: 已失效
  ARMED --> CANCELED: 确认、清除或停用
  CANCELED --> [*]: 取消对账结束
  FIRED --> [*]: 本代处置已登记
```

静默条目按区间计算是否生效，过期或被撤销后不能用同一修订重新启用。排班修订复用 §7.2 发布生命周期，由有效区间决定是否参与解析。

```mermaid
stateDiagram-v2
  [*] --> SCHEDULED: 配置有效
  SCHEDULED --> MUTED: 进入窗口
  MUTED --> SCHEDULED: 离开且还有下一窗口
  SCHEDULED --> REVOKED: 撤销
  MUTED --> REVOKED: 撤销
  MUTED --> EXPIRED: 最后一窗口结束
  SCHEDULED --> EXPIRED: 到达截止日
  EXPIRED --> [*]: 终止
  REVOKED --> [*]: 终止
```

桶封闭之后成员集合不再新增。工作进程崩溃后沿用已提交的分组编号。

```mermaid
stateDiagram-v2
  [*] --> OPEN: 首候选
  OPEN --> SEALED: 到期证据核验通过
  SEALED --> CHECKING: 按游标复核成员
  CHECKING --> CHECKING: 重验或分批推进
  CHECKING --> COMPLETE: 所有请求或抑制原因已提交
  COMPLETE --> [*]: 到期清理
```

通知以本地请求和最后已知的聚合修订分开表示。图中 OBSERVED 包括有结论的受理、送达、失败、抑制和部分送达。

```mermaid
stateDiagram-v2
  [*] --> PENDING: 写请求与 outbox
  PENDING --> TRACKING: 已见下游进度
  PENDING --> UNKNOWN: 已过对账期限仍无证据
  TRACKING --> OBSERVED: 收到结论
  TRACKING --> UNKNOWN: 结果未知
  UNKNOWN --> OBSERVED: 更高修订更正
  PENDING --> OBSERVED: 首次即收到结论
  OBSERVED --> OBSERVED: 迟到回执更正
  OBSERVED --> TRACKING: 明确失败后获准重试
  OBSERVED --> [*]: 观察期结束
  UNKNOWN --> [*]: 停止自动核实
```

### 7.4 导出任务

任务状态沿用 API-72。导出没有提供部分下载的收尾阶段。

```mermaid
stateDiagram-v2
  [*] --> QUEUED: 任务与首步同事务
  QUEUED --> CANCELED: 直接取消
  QUEUED --> RUNNING: 首步成功
  QUEUED --> FAILED: 授权、参数或配额失败
  RUNNING --> RUNNING: 检查点推进
  RUNNING --> CANCELED: 看到取消请求
  RUNNING --> SUCCEEDED: 对象与元数据核实成功
  RUNNING --> FAILED: 超限、永久错误或长期停滞
  SUCCEEDED --> [*]: 到期清理
  FAILED --> [*]: 到期清理
  CANCELED --> [*]: 到期清理
```

## 8. 数据模型

### 8.1 存储边界

业务数据只在 `iot_alarm`。全部业务表含 `id uuid`、`tenant_id uuid`、`created_at / updated_at timestamptz`、`created_by / updated_by text`。应用以 `pkg/idgen` 生成 UUIDv7，时间由 `pkg/clock` 写入，操作者使用 PG-15，包括 `system:alarm`。可改资源用 `revision bigint` 生成 etag。枚举用经 CHECK 限定的 smallint，字符串用有限长 text。以下列名省略重复公共列，U 表示唯一索引，I 表示普通索引，租户内索引均以 `tenant_id` 为首列。每个逻辑外键另有带租户的可检索索引，图中虚线只表示逻辑关联。

第一组表从定义追到每次实际应用的序号。

```mermaid
erDiagram
  alarm_template ||..o{ alarm_template_revision : "版本"
  alarm_template_revision |o..o{ alarm_policy_revision : "显式引用"
  alarm_policy ||..o{ alarm_policy_revision : "发布或停用"
  alarm_policy_revision ||..o{ alarm_override : "设备差异"
  alarm_policy ||..o{ alarm_key : "对象维度"
  alarm_key ||..o{ alarm_cursor : "各修订游标"
  alarm_cursor ||..o{ alarm_signal : "有序信号"
  alarm_key ||..o{ alarm_signal_fence : "交接边界"
  alarm_policy_revision ||..o{ alarm_signal_fence : "后继修订"
  alarm_change_counter ||..o{ alarm_instance_change : "租户连续序号"
  alarm_instance ||..o{ alarm_instance_change : "联动事实"
  alarm_key ||..o{ alarm_instance : "多轮告警"
  alarm_instance ||..|| alarm_occurrence : "累计计数"
  alarm_instance |o..o{ alarm_record : "时间线"
  alarm_signal_fence {
    uuid key_id
    bigint previous_revision
    bigint next_revision
    bigint final_signal_seq
    boolean compatible
  }
  alarm_change_counter {
    uuid tenant_id UK
    bigint last_seq
    bigint earliest_seq
  }
  alarm_instance_change {
    bigint alarm_change_seq
    uuid event_id
    uuid alarm_id
    bigint revision
  }
  alarm_policy {
    uuid id PK
    bigint desired_revision
    bigint active_revision
    bigint revision
  }
  alarm_policy_revision {
    uuid id PK
    uuid policy_id "逻辑关联 alarm_policy.id"
    bigint policy_revision
    uuid binding_id
    uuid version_id
    timestamptz effective_at
  }
  alarm_key {
    uuid id PK
    uuid policy_id "逻辑关联 alarm_policy.id"
    bytea object_key
    bytea dedup_values
    uuid active_alarm_id
    boolean await_exit
  }
  alarm_cursor {
    uuid id PK
    uuid key_id "逻辑关联 alarm_key.id"
    bigint policy_revision
    bigint next_seq
  }
  alarm_signal {
    uuid id PK
    uuid cursor_id "逻辑关联 alarm_cursor.id"
    uuid action_id
    bigint signal_seq
    smallint state
  }
  alarm_instance {
    uuid id PK
    uuid key_id "逻辑关联 alarm_key.id"
    bigint opening_revision
    bigint revision
    smallint state
    timestamptz raised_at
    timestamptz cleared_at
  }
  alarm_record {
    uuid id PK
    timestamptz created_at PK
    uuid alarm_id "逻辑关联 alarm_instance.id 可空"
    uuid action_id
    uuid root_mid
    smallint kind
  }
```

| 表 | 主要业务列与用途 | 核心索引 |
|---|---|---|
| `alarm_template`、`alarm_template_revision` | 名称、产品、草稿、已发布版本、物模型修订与参数约束 | U(产品,名称) 仅未删除，U(template_id,template_revision) |
| `alarm_policy` | 草稿、严重度、目标类型、期望及激活指针、停止位、控制版本和删除墓碑 | U(名称) 仅未删除，I(updated_at,id) |
| `alarm_policy_revision` | 判定及处置规范快照、摘要、授权引用、租户及主体与共享权限代次、release_id、同步状态及有效区间 | U(policy_id,policy_revision)，I(binding_id,version_id)，I(同步状态,下次核对时间) |
| `alarm_override` | 策略修订 ID、设备 ID、参数差异与有效参数摘要。发布冻结草稿的覆盖集，后续编辑以新集合构建 | U(策略修订,device_id)，I(device_id,策略修订) |
| `alarm_key` | 规范对象、去重值、活动实例 ID、手工清除后等待退出位 | U(policy_id,object_key,dedup_values)，I(active_alarm_id) |
| `alarm_cursor` | key_id、修订、下一序号、缺口起始时刻及核实进度 | U(key_id,policy_revision)，I(下次核实时刻) 仅有缺口 |
| `alarm_signal_fence` | 前后修订、键 ID、是否兼容、状态代、前代尾号、跳过区间和证明、交接进度。页令牌及快照完成标记存后继策略修订 | U(policy_id,后继修订,key_id)，I(后继修订,进度,key_id) |
| `alarm_signal` | 动作请求、规范摘要、授权引用、来源与目标的成员段、事件和接收时刻、信号、结果、未决时的受限证据 | U(action_id)，U(cursor_id,signal_seq)，I(未决状态,下次处理时刻) |
| `alarm_instance` | 活动键、策略、产品、设备、严重度、状态、首次及最近判定修订、接手人、四个里程碑与复核标志 | 部分 U(key_id) 仅活动，I(raised_at,id)，I(device_id,raised_at,id)，I(policy_id,raised_at,id)，I(product_id,raised_at,id) |
| `alarm_change_counter` | 每租户一行，已有末序号、最早可读序号及清理进度。初值末号 0、最早 1 | U(tenant_id) |
| `alarm_instance_change` | `alarm_change_seq`、实例、控制修订、原始事件 ID、原始 `DomainEvent`、摘要、生成时刻 | U(alarm_change_seq)，U(alarm_id,revision)，U(event_id)，I(created_at,alarm_change_seq) |
| `alarm_occurrence` | 窄表存 `occurrence_count`、`last_seen_at` 和最新证据引用。重复命中不频繁改宽实例行 | U(alarm_id) |
| `alarm_record` | 每月 RANGE(created_at)，PK(id,created_at)，类型、实例快照引用、输入及根 mid、因果、动作、前后版本、累计次数、决策原因、`note_cipher / key_version` | I(alarm_id,created_at,id)，I(mid,created_at,id)，I(root_mid,created_at,id)，I(action_id,created_at,id)，I(created_at,id) |

控制状态修订与累计次数分开。重复命中不使人工 etag 失效，实时 `COUNT` 提示采用独立递增的显示版本。`alarm_occurrence` 维护 `display_revision`，每次可推送变更在已有实例锁内推进一次，`AlarmUpdate.revision` 和查询基线使用它。`InstanceChanged.revision` 与领域事件聚合版本取实例控制修订，允许显示版本跳跃。

### 8.2 处置与任务表

第二组表把每个成员关联到一次实际外发。处置层不复制 notify 的逐收件人记录。

```mermaid
erDiagram
  alarm_policy ||..o{ alarm_silence : "适用策略"
  alarm_policy_revision ||..o{ alarm_inhibition : "显式关系"
  alarm_instance ||..o{ alarm_candidate : "处置阶段"
  alarm_bucket |o..o{ alarm_candidate : "可直接发送"
  alarm_notification |o..o{ alarm_candidate : "已成形成员"
  alarm_instance |o..o{ alarm_timer : "升级"
  alarm_bucket |o..o| alarm_timer : "封桶"
  alarm_on_call_group ||..o{ alarm_schedule : "生效修订"
  alarm_task ||..o{ alarm_export_row : "封存的分片输入"
  alarm_task ||..o| alarm_export_spec : "超出参数预算的快照"
  alarm_candidate {
    uuid id PK
    uuid alarm_id "逻辑关联 alarm_instance.id"
    uuid bucket_id
    uuid notification_id
    smallint stage
    smallint disposition
  }
  alarm_bucket {
    uuid id PK
    uuid policy_id
    uuid route_id
    bigint route_revision
    timestamptz window_start
    timestamptz due_at
  }
  alarm_notification {
    uuid id PK
    uuid action_id
    uuid outbox_id
    bytea request_digest
    bigint result_revision
    timestamptz expires_at
  }
  alarm_timer {
    uuid id PK
    text kind
    text timer_key
    bigint version
    timestamptz fire_at
    smallint state
  }
```

| 表 | 主要业务列与用途 | 核心索引 |
|---|---|---|
| `alarm_silence` | 策略、UTC 起止、时区、日历、适用等级、撤销时间、修订 | I(policy_id,start_at)，I(end_at) 仅有效 |
| `alarm_silence_target`、`alarm_inhibition` | 静默明细与父子规则边。父策略、父设备、子策略修订、子设备分列 | U(silence_id,device_id)，U(子策略修订,子设备)，I(父策略,父设备) |
| `alarm_on_call_group`、`alarm_schedule` | 组名、时区、修订、生效区间、常规班、临时替班及兜底 ID 列表 | U(名称) 仅未删，U(group_id,schedule_revision)，I(group_id,effective_at) |
| `alarm_timer` | 一次性计时意图、业务引用、计划、原始载荷摘要、fire_id、登记或取消结果及重试时刻 | U(kind,timer_key,version)，I(fire_at) 仅待执行 |
| `alarm_candidate` | 处置阶段、原始动作及成员段引用、原计划时刻、阻断及命中引用、复检时刻、桶和请求成员关系 | U(alarm_id,stage,occurrence)，I(bucket_id,id)，I(notification_id,id)，I(recheck_at) 仅未完成 |
| `alarm_bucket` | §6.6 的全部分桶列、到期、状态、复核游标与下一分组号 | U(完整桶键)，I(due_at) 仅未封闭 |
| `alarm_notification` | ID 即通知 ID。状态、动作、请求引用、请求摘要、模板变量、期限、最后结果修订、计数、待核验数、核对截止和凭证引用 | U(action_id)，U(bucket_id,group_no) 仅汇总，U(直发候选) 仅直发，I(next_check_at) 仅待核对 |
| `alarm_work` | 控制面同步、缺号查证、复检、对账与重试等待办，业务版本、下次时刻、领取人、租约截止和领取代 | U(kind,业务键,业务版本)，I(next_attempt_at,id) 仅未完成 |
| `alarm_replay` | 原 subject、原始头、正文、摘要、业务主键、处置依据与审批、补偿序号、领取代次、发布与对账结果 | U(original_mid,replay_no)，I(next_attempt_at,id) 仅待处理 |
| `alarm_request` | API-81 处理结果、主体与摘要。敏感结果只记不可回放标记 | U(method,request_id)，I(expires_at) |
| `alarm_usage` | 活动导出数、UTC 日配额、配置对象与暂存资源用量 | U(资源类型,额度周期)，条件更新 |
| `alarm_export_spec` | 超出 `pkg/lro` 参数预算的规范过滤、范围及授权快照，任务按引用读取 | U(task_id)，终态到期在同一事务清理 |
| `alarm_task`、`alarm_export_row` | 共享任务表和暂存行。保留任务、分片、序号、统计结果或记录及分区时间，禁止存 URL | `pkg/lro.Migration`，U(task_id,part_no,row_no)，U(task_id,record_id,record_created_at) |

### 8.3 迁移、分区和留存

- 迁移位于 `services/alarm/internal/data/migrations`，基础设施表由 `pkg/mq`、`pkg/lro` 和 `pkg/dekstore` 的迁移创建。每张业务表同一迁移完成中文表列注释、命名约束、索引及 ENABLE 和 FORCE RLS。应用事务用 `db.WithTenant` 设置 `app.tenant_id`，显式带 `tenant_id` 谓词。平台安全记录仍属实际租户，不设无租户业务表。
- 平台账号仅以列级 SELECT 枚举分租户任务。共享迁移完成后收回全表默认授权。导出清理只读取 `alarm_task` 的 `tenant_id, id, state, end_time, progress_time`。密钥表无跨租户读权限，备注的加解密经独立的租户连接池完成。
- 月分区 `alarm_record_pYYYYMM` 以 UTC 月初切分。`migrate up` 末尾和每日独立 `migrate partitions` 调 [Partman.Maintain](../../pkg/db/partman.go) 预建当月和未来 3 个月，未来不足 2 个月告警。子分区撤额外授权并设 RLS。无 DEFAULT 分区。分区缺失回滚业务事务，禁止只落实例。仅上界早于保留起点且没有未决引用的分区才能分离、按需归档和删除。
- 可查询流水保留 180 d，未关闭实例一直保留，已关闭至少保留 180 d。长期开单即使首条流水超过留存期，首发、最后证据、累计次数和处理里程碑仍保存在实例及窄表中，查询回显 `history_start_time` 与历史截断提示。通知、分桶、候选和完成的定时意图保留 30 d，长期排查的请求引用与最终分类写回流水。引用中的配置、授权及模板快照不得提前回收。
- `mq_inbox` 至少 30 d，已发布 `mq_outbox` 7 d，隔离记录处置前不删。急需重放时先核实意图及权限。`alarm_signal` 已决记录自结清起至少保留 30 d，未决保留至解决。已完成的 `alarm_replay` 保留 30 d，未决补偿及原始消息保留至核实完成。普通工作完成后保留 7 d，业务唯一性由对应事实持有。小批清理每次至多 1,000 行。
- 查询使用手写 GORM 模型、白名单字段和参数化 SQL。禁止物理外键、触发器、`SELECT *`、N+1、依赖 RLS 下不可用的 JSON 表达式索引。组织查询字段单列建索引，规范快照用 schema 校验过的 jsonb，每个对象 ≤ 64 KiB。超过单值预算的覆盖表和日程明细按不可变页存放。PG-37 要求在近实际规模和应用角色下附执行计划。

### 8.4 平台任务与孤儿巡检

`alarm_platform` 只能读列举任务所需的租户、ID、状态和时间。跨租户领取先只列候选，再逐租户以 `alarm_app` 事务执行 `FOR UPDATE SKIP LOCKED` 和条件更新。各任务有独立租约与审计，记录开始、范围、结果、异常及处理页数。各副本按实际执行的到期待办、巡检和留存租户枚举、逾期类别、分区目录四个入口分别记录平台扫描。首次读之前经平台租户事务提交开始审计，成功后才允许扫描。每 15 s 一个观察周期，结束时以相同的运行号记录成功或失败。页数含空页和失败尝试，对象数累计成功读取的引用数，失败附原因码。结束审计写入失败时保留本轮结果，重试结算前禁止开启新一轮。各副本独立执行，正常停机时提交本轮剩余结果。业务操作仍在各自持有租约的事务内单独审计。

| 平台任务 | 入口与权限 | 恢复点 |
|---|---|---|
| 到期与对账枚举 | `alarm_work / alarm_timer / alarm_candidate / alarm_signal / alarm_notification / alarm_replay` 只读待办索引，按就绪租户轮转 | 本地尚未完成行、业务修订与领取代次 |
| 活动范围复查 | 只读当前活动引用，逐租户调用范围核实 | 策略、实例游标和已查范围代次 |
| 导出及留存清理 | `task-cleanup.alarm` 使用 `pkg/lro.Cleaner`，另列过期暂存和可回收业务 ID | 卡住的任务按失败处理，终态钩子归还额度 |
| PG-18 孤儿巡检 | 每日 UTC 02:05 的 `timer.alarm.orphan_check`，平台租户、key 为 `orphan_check`，version 为 UTC 日期数 `YYYYMMDD`，空 payload | 事务写入按日唯一的巡检项后 ack。启动和每小时核对，漏日合为最近应执行日一次完整检查并记录缺口 |

孤儿巡检逐租户按键集检查活动键和实例双向指针、游标与策略、模板修订、定时意图、桶成员及处置请求、排班与暂存任务的引用。历史分区已经按约定过期的引用单独列出。命中异常只记录、隔离相关自动操作并告警，不自动删数据。修复须核实事实来源并用受审计的幂等修复流程执行。

## 9. API

### 9.1 北向约定

新增 `api/proto/iot/alarm/v1/` 下按资源拆分的服务、`types.proto`、`audit.proto`、`events.proto`、`internal_service.proto` 和 `errors.proto`。包名 `iot.alarm.v1`。北向经 apigw 注册公开服务，以下路径均省略 `/api/v1/`。`{id}` 为资源名中的 UUIDv7，proto 用 `{name=alarms/*}` 形式。Create 和 PATCH 的 body 取资源字段，PATCH 必有 `update_mask` 和 `etag`，GET、DELETE 无 body，自定义 POST 取 `*`。

- 只读 get/list 注解使用 `:read`。表中并列的动词和权限尾段按顺序一一对应。每个方法显式声明权限、principal_types 和注释，无匿名或免权限自助方法。默认配置操作为直接租户 USER + ALL。读取实例和流水同时允许授权 APP，处理和敏感导出限 USER。
- Create、有副作用的自定义操作及批量方法带可选 UUIDv4 `request_id`，后台重试同次操作必须复用。服务按租户、完整方法和请求 ID 回放 24 h，先验证主体和当前可见性。同 ID 异内容或异主体拒绝，处理中返回冲突。REST 的 `Idempotency-Key` 由 [apigw](apigw.md) 单独处理，不转发。敏感输出只记录不可回放标记。确认提交失败且已回滚时才返回可安全重试的错误。结果未知先查资源或动作原始引用。
- `buf.validate` 校验 UUID、上下界、oneof、枚举、字符串及列表长度，PATCH 按 API-113 允许未更新字段为零。资源归属、交叉字段、授权、范围与状态由 biz 检查。所有写操作均带 `audit: true`，含签发、重试、补偿和停用，审计敏感输出不得回放。
- 除流水外的管理列表支持 `page_size` 默认 20、最大 500、`skip` 上限 10,000、`total_size` 和不透明游标。流水仅键集游标，时间降序、ID 降序。令牌绑定租户、主体、范围、规范化过滤条件与排序。`filter` 最长 1,024 B，仅支持各方法声明的 AIP-160 子集，`order_by` 只开放有索引字段。

### 9.2 配置方法

下表的标准 CRUD 每一行分别展开为 Create、Get、List、Update、Delete。以模板为例，对应 `CreateAlarmTemplate / GetAlarmTemplate / ListAlarmTemplates / UpdateAlarmTemplate / DeleteAlarmTemplate`，映射依次为 POST 集合、GET 单项、GET 集合、PATCH 单项、DELETE 单项。权限尾段依次为 `create / read / read / update / delete`。引用中的已发布对象不可直接删除，停用并解除引用后只写墓碑，同租户重复删除已知墓碑返回成功，其他租户和不存在的资源均返回 404。

| 资源或 RPC | 集合或自定义路径 | 权限前缀或完整权限 | 核心约束 |
|---|---|---|---|
| `AlarmTemplate` CRUD | `alarmTemplates` | `alarm:alarmTemplate` | 产品、模型、单位、判定参数和允许覆盖项，名称 1～128 字符 |
| `AlarmPolicy` CRUD | `alarmPolicies` | `alarm:alarmPolicy` | 配置对象、判定、处置、引用和当前发布进度。父子抑制关系随策略草稿更新及发布。允许按产品、状态和更新时间过滤 |
| `AlarmSilence` CRUD | `alarmSilences` | `alarm:alarmSilence` | 规则和时间范围，删除按撤销处理，不改历史 |
| `OnCallGroup` CRUD | `onCallGroups` | `alarm:onCallGroup` | 支持排班草稿和例外计划。新修订只向未来生效 |
| `PublishAlarmTemplate` | POST `alarmTemplates/{id}:publish` | `alarm:alarmTemplate:publish` | 返回带版本的模板 |
| `PublishOnCallGroup` | POST `onCallGroups/{id}:publish` | `alarm:onCallGroup:publish` | 校验时区、班次重叠、来源用户和覆盖人数 |
| `PreviewOnCallGroup` | POST `onCallGroups/{id}:preview` | `alarm:onCallGroup:read` | 只读预览未来最多 14 d 的交接、覆盖和缺岗区间 |
| `BatchUpdateAlarmOverrides` | POST `alarmPolicies/{id}:batchUpdateOverrides` | `alarm:alarmPolicy:updateOverrides` | 每次最多 500 个设备，按字段写差异或删除，重复设备拒绝，草稿 etag 原子更新 |
| `ListAlarmOverrides` | GET `alarmPolicies/{id}/alarmOverrides` | `alarm:alarmPolicy:read` | 可指定修订，返回参数及来源 |
| `PreviewAlarmPolicy` | POST `alarmPolicies/{id}:preview` | `alarm:alarmPolicy:read` | 依赖和影响摘要，禁止读取无权访问的外部对象明细 |
| `TestAlarmPolicy` | POST `alarmPolicies/{id}:test` | `alarm:alarmPolicy:test` | 虚拟时间试跑与版本对比，限制 100 个样本、2 个对象、24 h、总输入 256 KiB，审计只记摘要 |
| `PublishAlarmPolicy / DisableAlarmPolicy / RollbackAlarmPolicy` | POST `alarmPolicies/{id}:publish`、`:disable`、`:rollback` | `alarm:alarmPolicy:publish / disable / rollback` | 要求 etag，回滚指定历史修订并按新授权重发 |
| `ReconcileAlarmSignal` | POST `alarmPolicies/{id}:reconcileSignal` | `alarm:alarmPolicy:reconcileSignal` | 按审计中的待核验游标 ID、暂存信号记录 ID 或其原动作 ID 触发核验。只唤醒同一策略中仍待复核的游标，不接受补造信号 |

### 9.3 处置、统计与导出方法

| RPC | HTTP | 权限 | 返回与边界 |
|---|---|---|---|
| `GetAlarm / ListAlarms` | GET `alarms/{id}`、`alarms` | `alarm:alarm:read` | 当前状态、次数、首次/最后证据摘要、升级进度、处置阻断、控制 etag 与显示修订。列表按状态、等级、产品、策略、设备、触发时刻过滤 |
| `ListAlarmRecords` | GET `alarmRecords` | `alarm:alarm:read` | 必带起止时间和至少一种 `alarm_id / mid / root_mid / action_id`，窗口 ≤ 31 d。返回策略、绑定、版本、事件因果、有效次数与事务结果 |
| `AcknowledgeAlarm / AddAlarmNote` | POST `alarms/{id}:acknowledge`、`:addNote` | `alarm:alarm:acknowledge / addNote` | §7.1，说明正文仅在附加 `alarm:alarm:readNote` 授权下专门获取 |
| `GetAlarmNote` | GET `alarmNotes/{id}` | `alarm:alarm:readNote` | 同时校验告警读取权限与实例可见性，带流水创建时刻做分区裁剪，返回敏感正文并记审计 |
| `ClearAlarm / CloseAlarm` | POST `alarms/{id}:clear`、`:close` | `alarm:alarm:clear / close` | 返回实例，分别要求原因码与结论码 |
| `GetAlarmStatistics` | GET `alarms:statistics` | `alarm:alarm:statistics` | 再查 `alarm:alarm:read`，返回 §6.8 分组和分母，按时间与分组限定不超过 1,000 项，超出要求缩小范围 |
| `RetryAlarmNotification` | POST `alarmNotifications/{id}:retry` | `alarm:alarmNotification:retry` | 仅直接 USER + ALL。需通知路由使用权限及原告警对象权限，汇总请求须核实全部成员，原通知 ID 与结果修订不能更改 |
| `CreateAlarmExportTask` | POST `alarmExportTasks` | `alarm:alarmExportTask:create` | 加 `alarm:alarm:export` 与告警读权限，统计类再加统计权限。按直接 USER + ALL 创建，返回 QUEUED |
| `GetAlarmExportTask / ListAlarmExportTasks` | GET `alarmExportTasks/{id}`、`alarmExportTasks` | `alarm:alarmExportTask:read` | 本人或 ALL，含进度、时间、结果元数据和错误，无 URL |
| `CancelAlarmExportTask` | POST `alarmExportTasks/{id}:cancel` | `alarm:alarmExportTask:cancel` | 检查任务可见性，重复取消安全，已成功或失败拒绝 |
| `GenerateAlarmExportTaskDownloadUrl` | POST `alarmExportTasks/{id}:generateDownloadUrl` | `alarm:alarmExportTask:read` | 按创建时的全部数据权限重新校验使用者，核实创建授权仍有效并审计。地址标为 `SENSITIVITY_SECRET` |

### 9.4 内部方法与调用依赖

`iot.alarm.v1.InternalService` 无 HTTP 映射。每个方法均为 `internal: true`、仅 SERVICE，按签名者与方法白名单双重校验。每次调用均带显式 `tenant_id`，它只决定 RLS 作用域。默认调用 deadline 1 s，调用侧可因上游剩余预算收紧。

| RPC | 调用方、权限 | 请求与响应 |
|---|---|---|
| `ListInstanceChanges` | rule，`alarm:instanceChange:read` | `tenant_id,after_seq,through_seq,page_size,page_token` → `earliest_seq,last_seq,through_seq,changes[],next_page_token`。每页 1～256 个原始 `DomainEvent`，1 s，详见 §10.1 |
| `GetSignalTarget` | rule，`alarm:signalTarget:read` | `policy_id, revision` → 已激活的 SCENE 目标、设备集、允许动作和去重 schema。不能读取整份处置策略 |
| `ApplySignal` | rule，`alarm:signal:apply` | §6.2，返回 `APPLIED / BUFFERED / SKIPPED / STALE`、`alarm_id`（可空）、处置原因、当前序号与实例修订 |
| `GetSignalResult` | rule，`alarm:signal:read` | `action_id` → 已决结果或等待原因、待人工复核标志和对应实例。只允许查询本调用方发起的动作 |
| `ResolveOnCall` | notify，`alarm:onCallGroup:resolve` | `on_call_group_id, at=occurred_at` → `user_ids, schedule_revision`。结果最多 500 人，历史超界返回明确错误 |
| `CheckNotificationAuthorization` | notify，`alarm:notification:check` | `notification_id,action_id,route_id,route_revision,request_digest` → `authorized,valid_until,event_type,merge_scope,storm,original_mid`。拒绝时不透露哪一项不匹配。最长 5 s，实际写出还须受本次强复核开始后 1 s 限制 |

`ApplySignal` 固定业务字段如下。消息体限制 16 KiB，证据限制 4 KiB，禁止把设备原始报文塞入摘要。

| 组 | 必备内容 |
|---|---|
| 身份 | `tenant_id, request_id, action_id, policy_id, policy_revision, binding_id, version_id, scope_revision, membership_segment_id, grant_ref`。SCENE 带来源场景版本和动作节点，平台策略不填设备范围版本及设备成员段 |
| 顺序 | `object, dedup_values, signal_seq, signal`。序号正整数，`signal` 仅允许 `RAISE / CLEAR`。事务内复核类型、策略、绑定、范围及预期动作 |
| 因果 | `mid, root_mid, causation_mid, hop, event_time, receive_time` 和输入分类，证据中保留当前租户代次、原始样本或聚合窗口引用 |
| 证据 | 判定类型、测点或事件标识、首末样本时刻、有效点数、最大间隔、判定截止、水位、命中原因与必要单位。只带适用字段。聚合补窗口修订，安全样本补来源与对象 |

后台客户端按下表登记，所有 RPC 在业务事务外调用，先落待办。纯查询与发布前校验无需持久化待办。

| 对端 | 方法 | 预算与失败 |
|---|---|---|
| iam | `BatchCheckGrants`，`iam:grant:batchCheck` | 每批 ≤ 100 项，1 s。顶层含 `tenant_epoch,grant_epoch`，每项含 `principal_epoch`。缺项或代次不符暂停派发 |
| device | `ResolveDeviceTargets`，`device:deviceTarget:resolve` | ≤ 1,000 个设备 ID，5 s 内按全部分页取交集，部分响应禁止当成完整集合 |
| product | `ResolveProductConfig / ResolveThingModel` | 1 s，锁已发布版本和单位，配置过期拒绝发布 |
| rule | `UpsertManagedRule / DisableManagedRule / GetManagedRule / GetAlarmSignal` | 前两项 3 s，其他各 1 s。以原修订和序号核对动作和取消证明 |
| rule | `PreviewManagedRule`，`rule:managedRule:preview` | 5 s。传 `tenant_id,policy_id,spec,grant_ref,samples,simulation_inputs`，内部输入与脱敏输出各 ≤ 1 MiB，样本 ≤ 256，24 h，每版 4,096 拟动作及回证、32,768 节点。北向从严 |
| rule | `ListManagedSignalFences`，`rule:managedRule:read` | 1 s。`tenant_id,policy_id,revision=r,page_token,page_size≤500` → `previous_revision,items[],next_page_token`。各项含 `object,dedup_values,compatible,state_epoch,final_signal_seq`，从封存快照强读 |
| rule | `CheckManagedObjects`，`rule:managedRule:checkObjects` | 1 s。`tenant_id,policy_id,revision,device_ids,action_ids?`，按同修订最多 500 台且设备唯一。同设备不同动作分批核验，禁止用单个动作授权其他动作。同序返回 `in_scope,scope_revision,membership_segment_id,authorized`。动作 ID 与设备同序，SCENE 和实际处置复核必须携带，核对原动作及来源、目标的成员段连续性 |
| scheduler | `ScheduleTimers / CancelTimers / GetTimer` | 1 s，后台批量登记，逐条结果，§6.5 |
| notify | `GetRoute / GetNotificationResult / RetryNotification` | 查询 1 s、重试 2 s。状态未知先对账。重试必须有业务授权、请求 ID 和期望修订 |

### 9.5 错误与兼容

| reason | gRPC / HTTP | 客户端处理 |
|---|---|---|
| `ALARM_NOT_FOUND / ALARM_POLICY_NOT_FOUND / ALARM_EXPORT_TASK_NOT_FOUND` | NOT_FOUND / 404 | 资源不存在、跨租户和不可见使用同一结果 |
| `ALARM_POLICY_INVALID / ALARM_OVERRIDE_INVALID / ALARM_SCHEDULE_INVALID` | INVALID_ARGUMENT / 400 | 返回字段路径与校验原因，禁止泄露范围外设备 |
| `ALARM_CHANGE_RANGE_INVALID` | OUT_OF_RANGE，仅内部 | 携可读取区间，隔离受影响的联动。禁止跳到当前末号 |
| `ALARM_SIGNAL_CONFLICT` | ALREADY_EXISTS / 409 | 同动作换内容或同序号换动作，隔离并核对原请求 |
| `ALARM_STATE_INVALID / ALARM_REVISION_IN_USE / ALARM_ROUTE_DISABLED` | FAILED_PRECONDITION / 400 | 先处理状态、引用或路由依赖 |
| `ALARM_HISTORY_UNAVAILABLE / ALARM_EXPORT_LIMIT_EXCEEDED / ALARM_EXPORT_FILE_UNAVAILABLE` | FAILED_PRECONDITION / 400 | 缩小范围、重建任务或核对过期时间 |
| `CONFLICT / QUOTA_EXCEEDED / RATE_LIMITED` | ABORTED / 409，RESOURCE_EXHAUSTED / 429 | 重读 etag，配额或限速按 `Retry-After` |
| `PERMISSION_DENIED / UNAVAILABLE` | PERMISSION_DENIED / 403，UNAVAILABLE / 503 | 功能权限不足或依赖暂时不可用，后者须确认没有部分提交 |

错误通过 `pkg/errorx` 映射。HTTP 体固定为 `code, reason, message, requestId, details`。异步失败返回任务或动作的业务结果，允许成功读取失败详情。对新包及 P2 增量同时执行 buf lint、breaking、生成代码一致性和 OpenAPI 聚合测试。旧客户端忽略未知字段，禁止将未知结果按成功解析。

## 10. 事件

### 10.1 生产

所有 subject 由 `pkg/mq` 构造。租户 token 用 32 位小写十六进制，消息体和 `ce-tenant` 用标准 UUID。以下 JetStream 消息均带 CloudEvents 头和 `traceparent`，常规发布 `Nats-Msg-Id=ce-id`，已批准的补偿见 §10.2。outbox 的 ID 在事务内生成并复用。core 提示单独生成消息 ID，传输无持久确认。

| 流与 subject | ce-type、消息 | 读方与提交边界 |
|---|---|---|
| DOMAIN `dom.alarm.instance.changed` | `iot.alarm.instance.changed.v1`，`DomainEvent` + `iot.alarm.v1.InstanceChanged` | rule-alarm，状态变更事务写 outbox。无设备的对象不伪造设备 ID |
| NOTIFY `notify.{tenant}.request` | `iot.notify.notification.requested.v1`，`iot.event.v1.NotificationRequested` | notify-send，通知成形后经 outbox 发布，接收任务落库后 ack |
| TASKS `task.alarm.export` | `iot.alarm.export.step_scheduled.v1`，`iot.event.v1.TaskStep` | 本服务 `alarm-task-export`，步骤与进度同事务 |
| AUDIT `audit.alarm.{resource}.{action}` | `iot.audit.record.created.v1`，`iot.event.v1.AuditRecord` | iam，含脱敏前后值、操作人及授权依据 |
| core `rt.{tenant}.alarm` | `iot.alarm.instance.updated.v1`，`iot.event.v1.AlarmUpdate` | push，实例提交后至多一次 |
| core `rt.{tenant}.task` | `iot.alarm.export.task_updated.v1`，`iot.event.v1.TaskUpdate` | push，`pkg/lro` 登记 `export → alarmExportTasks` |
| DLQ `dlq.alarm.{consumer}` | 原始消息及 `Iot-Dlq-*` 元数据 | `pkg/mq` 按 MQ-58 生成专用消息 ID，平台受限处置 |

**载荷约束**

- `DomainEvent.type=alarm.instance.changed`，`source=alarm`，聚合 `instance` 以 `alarm_id` 定位。`InstanceChanged` 包含 `alarm_id,revision,alarm_change_seq,policy_id,policy_revision,object,state,level,change,disposition,action_id,mid,root_mid,causation_mid,hop`。没有规则动作的人工变更可省 `action_id`。`change` 取 `RAISED / ACKNOWLEDGED / HANDLING / CLEARED / CLOSED / RESUMED`。只发一次状态事实，计数、备注追加与通知结果不触发联动。规则先按租户变更序号补齐连续事件，再按实例修订去重，禁止仅凭已见更高实例修订丢弃迟到的触发。`SILENCED / INHIBITED` 不触发联动。确有阻断解除且仍未接手时推进新修订并发 `RESUMED`。`iot.evt.*.alarm` 保留不用，禁止两路触发。
- `NotificationRequested` 含 `mid,tenant_id,notification_id,source=ALARM,action_id,business_key,route_id,route_revision,occurred_at,expires_at,variables,root_mid,causation_mid,hop`。处置动作和输入规则动作各用自己的 ID。单件沿用原始根，汇总件取最高 `hop` 成员的根和因果引用，同值按成员 ID 升序第一条，所有来源经成员表反查。新派生联动递增一次，到 8 只记结果，禁止利用聚合或重投重置跳数。变量限路由允许的最小模板参数。按 [notify](notify.md) 的 `notify-request-v1` 规范化编码计算 SHA-256 `request_digest`，排除传输 mid，UTC 秒和纳秒编码，变量按键稳定排序，拒绝未知字段。告警库保留原 outbox ID 和摘要，原意图重投复用同一 mid。
- `AlarmUpdate{tenant_id,alarm_id,revision,device_id,platform,change,update_time}` 只提示版本变化，除上述类型外可有 `COUNT`。`platform=true` 时无设备 ID。设备和平台订阅分别为 `UPDATE_TYPE_ALARM=5`、`UPDATE_TYPE_PLATFORM_ALARM=6`，共用 `ServerFrame.alarm=11`。合并基线时保留更高显示修订，重连、DataLoss、未知版本或发现跳跃时重新 Get/List。任务更新仍按 `update_time` 合并。
- §6.9 由 iam、device、pki 分别发布 `dom.{svc}.security.sampled`，`ce-type=iot.{svc}.security.sampled.v1`，`DomainEvent` 携带 `iot.event.v1.SecuritySample{kind,scope,subject_id,window_start,window_end,value,limit,complete,resolved}`。`subject_id` 为证书 UUID 或租户 UUID，`limit` 仅配额必填。校验来源、枚举组合与时间窗口。`ReportSecurityWindow` 的请求为 `tenant_id,window_start,window_end,boot_id,auth_failures,short_sessions,complete,request_id,retired`，仅 connector 可用 `device:security:report` 调用。

**告警变化的连续回查**

每条 `InstanceChanged` 都有租户内从 1 开始的 `alarm_change_seq`。在状态事务的末尾，完成所有业务校验、行锁和持久意图后，锁定本租户 `alarm_change_counter`。按本次实际事件数分配连续序号，序列化原始 `DomainEvent`，同一事务写 `alarm_instance_change`、DOMAIN outbox 和新计数。不调用事务外序列，不做远程调用，不再争抢其他业务锁。事务回滚不留缺号。只变更显示计数或追加备注时无需该锁。静默、抑制仍保存原始状态变化及处置分类。实例控制修订只在该实例内可比，显示修订只用于实时提示，二者都不能代替租户序号。

1. `ListInstanceChanges` 在主库一致快照按 `(after_seq,through_seq]` 严格升序返回原始事件。首次 `through_seq=0` 固定为快照末号，响应另给当前最早可读号、末号和下一页。初始空库返回最早 1、末号 0。若首次调用只想建立起点，用当时的末号，不用第一条记录的序号。令牌绑定租户、初始区间、固定上界与已返回位置。每页同时受 256 条和 1 MiB 约束，非末页必须前进。事件沿用原始 ID、时间、修订、因果和处置，补读不重新发布。
2. rule 首次启用联动前持久化起始界限。消费只接管原事件，按连续前缀处理。启动、发现缺口或每 2 s 活跃租户核尾时调用本接口。若本地已处理 40，先见 42 的确认，必须先补齐 41 的触发，再处理 42。若 43 是最后一条且丢失，仍由核尾发现。相同序号不同摘要立即隔离。处置顺序和再次派发授权详见 [rule §6.8](rule.md)。
3. 变更记录独立于 outbox，至少保留 30 d。按租户连续删除已过期前缀，同事务更新 `earliest_seq`。分页期间所需下一号已过期、请求越过真实末号或区间倒置，返回 `OUT_OF_RANGE` 及两端边界。发现应有序号缺行则报告完整性异常并停止服务该区间。rule 隔离该租户的告警联动，保留已验证进度，禁止以当前状态补造遗失的触发和解除。

### 10.2 消费与死信

均为 pull、AckExplicit、逐条处理。表中待确认上限按 8 副本规划，批量是每次拉取条数，并发为每副本执行数。统一 MaxDeliver 5。

| durable | 过滤与载荷 | AckWait / handler | 拉取 / 并发 / MaxAckPending | 幂等与确认 |
|---|---|---|---|---|
| `alarm-timer` | TIMERS `timer.alarm.>`，`iot.scheduler.timer.fired.v1`，`iot.event.v1.TimerFired` | 30 s / 10 s | 32 / 4 / 1,024 | inbox 与条件迁移同事务。按本地业务代次、已到期、有效状态和唯一阶段复核，巡检按日唯一。事务提交后 ack |
| `alarm-notify` | DOMAIN `dom.notify.delivery.changed`，`iot.notify.delivery.changed.v1`，`iot.event.v1.DomainEvent` + `iot.notify.v1.DeliveryChanged` | 30 s / 10 s | 32 / 4 / 1,024 | 过滤非 ALARM 来源。inbox、聚合结果条件更新与处置流水同事务，提交后 ack |
| `alarm-task-export` | TASKS `task.alarm.export`，`iot.event.v1.TaskStep` | 180 s / 90 s | 1 / 2 / 32 | ADR-0036 的任务状态和 `(task_id,step)` 条件推进，提交后 ack，无独立 inbox |

- 乱序重投按 `ce-id` 处理。`DeliveryChanged` 核对来源、租户、`notification_id / action_id`、业务键、路由与本地请求。版本相同却摘要不同则隔离，低版本跳过。只应用更高 `revision` 的完整快照，载荷为 `notification_id,source,action_id,business_key,route_id,route_revision,revision,state,counts,receipt_pending,reconcile_until,reason,updated_at`。`counts` 各分类与 [notify §7.4](notify.md) 一致，`receipt_pending` 为顶层 uint32，与分类计数重叠，禁止求和或在 `counts` 内重复定义。可选的 `reconcile_until` 为 Timestamp，按 §6.7 更新对账时间。其他来源跳过，不属于现存意图的 ALARM 结果隔离、计数并对账，禁止从回执倒建通知。异常跃迁先查权威结果再接受。
- MQ-53 的定时和通知基数为 `8 × (32 + 4) = 288`，余 736 个名额可覆盖按最长 300 s 退避、每秒 2 条独立 NAK 的假设。导出基数 `8 × (1 + 2) = 24`，余 8 个名额覆盖 300 s 内 8 个孤立重试。整体依赖故障立即暂停对应流拉取，禁止靠重试名额承接系统性积压。
- 未识别 ce-type 只 ack 并计数。已知类型格式或租户冲突按永久错误转 DLQ。暂时性错误交由 `pkg/mq` 指数退避，最后一次失败隔离。不要依赖消息顺序、传输去重窗口或重投补齐已经被清理的记录。
- [data-api 重放白名单](p3-data.md) 在本服务只接受 `alarm-timer` 的 `escalation`、`storm`，必须匹配原 durable、来源、类型与 subject。拒绝 `orphan_check`、NOTIFY、TASKS 和全部新增 DOMAIN，包括 `dom.notify.delivery.changed` 与 `dom.alarm.instance.changed`。巡检由 §8.4 按日补查，回证从 notify 对账，任务按步骤核实，失败终态重新授权创建。
- 发布尚无 PubAck 的 outbox 原行复用原始 ID 重试，隔离行核实后走 `outbox.Requeue`。已获 PubAck 且确有接管证据时，只修复本地状态。不能凭超时、回证未知或单次 NOT_FOUND 认定需要再次发布。
- 已获 PubAck 但缺少对端接管证据，须补偿时由原发布服务处理。alarm 核实原始消息、未完成的业务意图、动作期限、审批、当前授权和下游持久记录，锁定原意图，在同租户事务按原 mid 单调分配 `replay_no=n`，写 `alarm_replay` 与补偿审计。禁止用相同 ID 再次调用 `Writer.Add`。工作进程按领取代读取原消息并再次验权，按 MQ-60 保持原 subject、租户、正文、`ce-id` 和业务键，设置 `Nats-Msg-Id=<mid>-r<n>` 与 `Iot-Replay: <n>`。同一次补偿的网络重试复用 n，收到 PubAck 才记发布完成，另查接管结果。过期、已成功、审批缺失或不能验证原文时禁止发送。

**通知补偿的运维入口**

告警进程只从受控部署配置读取 `repairs`，默认空列表，单次最多 64 份，禁止通过租户 API 下发。运维在隔离的查证流程审核报告原文，将结论和摘要组成审批记录。每条只对应一个已发布的通知。配置不包含消息正文、通道凭据或收件人。

| 字段 | 核验条件 |
|---|---|
| `approval_id`、`inspector`、`approver` | UUIDv7 审批号不可复用，同一消息不能并行审批。核验人与批准人使用不同的主体 UUID，审批和报告原文在受控运维系统留档 |
| `tenant`、`notification_id`、`action_id`、`original_mid`、`route_id`、`route_revision` | 必须与本租户原始意图、路由与发件箱逐项一致，原始 `published_at` 不晚于核验时间 |
| `stream`、`stream_created_ns`、`publish_seq` | 固定 `NOTIFY`，流创建时间为 Unix 纳秒，发布序号取原发布证据。进程复核同一流的元数据，要求该号已在保留首号之前或已被明确删除 |
| `wire_digest`、`missing_digest`、`dlq_digest`、`pg_digest` | 分别是原始 protobuf 字节、流缺口核验报告、死信排查报告、目标业务库接管排查报告的 SHA-256，小写十六进制。报告互相独立，先由运维双人确认，应用不使用其他服务的数据库账号 |
| `checked_at_ms`、`approved_at_ms`、`expires_at_ms` | Unix 毫秒，核验不晚于批准，批准早于到期，核验至到期不超过 15 分钟。通知原始有效期仍生效 |

准入和首次网络写入前分别读取 notify 的接管结果、路由审批与原始授权。查到已接管时只修复本地回证。两次明确缺失也仍需上述独立证据。收到 PubAck 才固化 `pub_seq` 和 `published_at`，并重新查询接管结果。单次网络超时按原审批号和 `replay_no` 继续，任何副本都不得在其本地缺少批准或超期后重发。撤销时从全部副本移除审批，核对 `alarm_replay` 和 `audit.alarm.notification.repair`，结果查证继续进行。

## 11. 配置

`services/alarm/conf` 定义并校验以下配置，`configs/alarm.yaml` 与 Helm values 保持同义。前缀 `IOT_ALARM_`，层级用双下划线。复用 `pkg/app`、`db`、`mq`、`grpcx`、`oss`、`crypto` 和可观测性配置。非密钥示例放入仓库，密钥通过 `*_FILE` 或部署 secret 注入，生产模式拒绝默认密钥。

| 配置 | 设计起点 | 拒绝条件或用途 |
|---|---|---|
| `grpc.addr / app.admin.addr` | `:9000 / :9090` | 本机映射 19032 / 19132，管理端口不暴露公网 |
| `app.shutdown.timeout` | 120 s | 容器退出宽限 150 s。导出步骤最长 90 s，NATS drain 必须落在总预算内 |
| `db.max_conns / db_platform.max_conns / dek_db.max_conns` | 24 / 4 / 2 | 分池，迁移独立直连。生产经事务池 |
| `worker.claim_size / worker.lease / worker.idle_poll` | 100 / 15 s / 200 ms | 租约到期或代次变化后禁止旧工作者提交，用注入时钟 |
| `grant.renew_interval / grant.max_age / grant.dispatch_ttl` | 2 s / 5 s / 1 s | 过期、吊销或断线即复核，配置不能扩大上限 |
| `signal.max_bytes / signal.max_gap_per_key / signal.max_waiting_per_tenant` | 16 KiB / 128 / 10,000 | 不占用连续号补齐预算，阻塞时按租户限流 |
| `signal.reconcile_after / signal.manual_after` | 2 s / 24 h | 小于动作保留窗口 |
| `timer.batch_size / timer.overdue_grace` | 500 / 5 s | 登记项数超出协议拒绝启动，超期按 §6.5 扫描 |
| `storm.window / storm.threshold / storm.max_members` | 20 s / 20 / 1,000 | 只作用于新草稿，既有策略固定发布值。阈值不能大于单组上限 |
| `quota.policies / quota.overrides_per_policy` | 1,000 / 500 | 每租户存量上限。操作前估算活跃键和通知预算 |
| `quota.active_exports / quota.exports_per_day / export.max_rows` | 3 / 20 / 100,000 | 同一租户所有导出合计。单步最多 8 MiB 目标分片加一条完整记录 |
| `retention.records / retention.signals / retention.schedule / retention.changes` | 180 d / 30 d / 90 d / 30 d | 天数配置，未决与引用中的记录独立保护 |
| `features.publish / features.notify / features.export` | 新部署默认关闭，受控放量 | 暂停新授权、形成请求或创建任务。读取、取消、确认、对账和已发生结果仍可用 |

`internal.callers` 只含 §9.4 的明确方法，入向验签公钥对应 apigw、rule 与 notify。出向 IAM、device、product、rule、scheduler 和 notify 各有独立客户端预算。缺少服务目标、签发身份不匹配、解密配置不完整、生产使用明文密钥或租约范围错误均拒绝启动。

## 12. 容量评估

### 12.1 负载、调用与隔离

以下为待压测的起始假设，非实测结果。总体设计的 100 万连接、峰值 10 万条上报/s 先经过 rule 筛选。P3 混合负载 M1 为 10 万连接、1 万条属性/s，基准动作配比见 [验收](p3-acceptance.md)，不能把每条属性都算成一次告警写入。A1 单独验证告警集中触发。下述存储按一套独立、持续运行的告警业务估算，不能叠加到 M1 的固定动作数中。

| 维度 | 起始预算及推导 | 饱和处理 |
|---|---|---|
| 管理与查询 | 100 名在线操作员每 10 s 刷新一次列表、每 20 s 查一次详情，额外报表 2 次/s，共 17 读/s。人工处置短峰 5 写/s，长期按 1 写/s | 每租户至多 2 个同时统计。查询超时 3 s，导出另限并发 |
| 信号稳态 | 每秒开单 1、重复 3、清除 1，共 5 个有效信号/s。A1 峰值 100 个新信号/s，另有 100 条/s 原 mid 重投在 rule 去重 | 每副本信号处理并发 12，每租户最多 8。按持库 20 ms 试算，单副本理论上界 600 次/s，需实测锁等待和日志写放大 |
| 范围核实 | 活动对象 100,000 个，若同策略每批 500 个，平均 60 s 扫完需约 3.34 次/s。1000 个分散策略至少 16.67 次/s | 发布与通知前核对优先。范围扫描饱和只延后待复核提示，不能跳过发前检查 |
| 升级与桶 | 1,000 台同时异常且都有升级时最多 1,000 个最近阶段意图。每批 500 项最少 2 次登记，桶按处置键另外登记 | 每租户到 800,000 个未结束意图报警，接近 scheduler 默认 1,000,000 时启用过载保护。未获登记保留 PG 意图并补登，未核实到期前不得执行 |
| 通知 | 稳态按每个新实例首次、解除各一份估 2 请求/s，未计多级。A1 以 3,900 个合格成员生成 5 份请求 | 候选和重试分租户排队。接收人及物理发送量由 notify 单独估算 |
| worker 内存 | 8 MiB 分片 × 2 个同时执行步骤约 16 MiB，另计 CSV 编码、请求体和客户端缓冲。单副本 12 个 16 KiB 信号原始体约 192 KiB | 仅保留正在处理的批次，待核对信号与桶成员存 PG，禁止全租户装入内存 |

控制面、计时补偿、已接手及清除写入保留执行预算。每副本 24 个应用连接按信号最多 12、管理和查询 4、计时和结果 4、导出 2、relay 与其他维护 2 预算规划。通过独立并发闸门限制占用。多个租户同时就绪时每轮先取各租户一批，再回到队首。热键排队时其他键继续推进，清除需要先补齐同键较早序号。

### 12.2 存储与扩缩

行宽已粗计索引，1 GiB 取 `2^30` 字节。以下按 86,400 s/d 的持续负载估算。

| 表或对象 | 持续增量、行宽与保留 | 估算 |
|---|---|---|
| 流水 | 每秒 10 行 × 1 KiB × 180 d，按 5 个信号、1 次人工操作、2 个阶段、2 个终态摘要计，另计中间结果 | 约 1.56 亿行，148.32 GiB，月界再留 31 d 约 25.54 GiB |
| 实例与计数 | 每秒新增 1 实例 × 1.5 KiB × 180 d | 约 22.25 GiB，另计长期未关闭实例 |
| 信号 | 每秒 5 行 × 768 B × 30 d，已决移除原始暂存内容 | 约 9.27 GiB，未决单列 |
| 租户连续事件 | 每秒 3 行 × 1.5 KiB × 30 d | 约 11.12 GiB，用实际触发、解除和其他状态变更率校准 |
| 活动键与游标 | 取 100 万个对象组合 × 512 B | 约 0.48 GiB，每多一条独立策略或维度需重算 |
| 通知、候选与桶 | 每秒 2 份 × 2 KiB × 30 d | 约 9.89 GiB，风暴时按真实成员行另计 |
| outbox、inbox | 分别假设 16 条/s × 1.5 KiB × 7 d 和 8 条/s × 112 B × 30 d | 约 13.84 GiB 和 2.16 GiB，未发布或隔离行另计 |
| S3 | 假设每租户每天 2 份满载文件 × 100,000 行 × 256 B × 7 d | 约 342 MiB/租户，按 20 份日上限放大十倍。任务暂存和分片另计 |

上述 PG 小计约 243 GiB，按 1.5 倍起步准备约 365 GiB 可用数据空间，另计交接快照（每 100 万键按 256 B 多约 0.24 GiB）、配置历史、幂等响应、租约工作表、分片清单、WAL、备份和副本。头部租户、平均备注长度和长期不关单会改变结果。必须量测 `pg_total_relation_size`、锁冲突、WAL 峰值及分区裁剪后重算。

单副本开发，生产 2～8 副本，单副本申请 2 核 2 GiB、上限 4 核 4 GiB。PG 客户端合计 `8 × (24 + 4 + 2) = 240`，滚动双代按 480 预检。PgBouncer 所有后端池合计不超过数据库连接上限的 80%。新部署按 [P3 运维预算](p3-operations.md) 预留，M1 的 TIMERS、DOMAIN、NOTIFY、TASKS 单副本分别 1、16、4、0.5 GiB，与其他服务共享。按实际剩余字节和入流速率计算可用秒数，MaxAge 不能保证保留到期。

首次瓶颈预计是同键串行、租户序号分配和集中封桶时的 PG 锁与 outbox。A1 每秒 100 个开单集中到同一租户，计数行持锁均值若达 10 ms 就没有余量。按 5 ms 以内规划，记录到提交的持锁分布和等待时间。先观测事务分位数、按策略分散批次、缩短持锁时间、减少无效重投。按 CPU 70%、最老待办和积压用一个扩缩控制器。到上限仍积压时检查磁盘、连接与下游，禁止仅加副本扩大热点竞争。

## 13. 可靠性

### 13.1 故障与降级

| 故障 | 影响及检测 | 自动处理和人工边界 |
|---|---|---|
| PG 不可用、分区缺失 | 新信号无法提交，连接和写失败指标升高 | 停拉取，rule 保留动作。事务回滚后以同请求重试。修复分区或恢复主库后先查缺号，再恢复处置 |
| 事务提交后进程退出 | gRPC 响应、core 提示、登记或任务 ack 可能丢失 | 同一请求回放，状态和意图已在 PG。过期租约可接管，提示缺失通过查询恢复 |
| NATS 不可用或 NOTIFY 满 | outbox 最老年龄增加，推送中断 | 已接受的信号继续记账至 PG 容量保护线。relay 按 MQ-42 退避，死记录修正后原 ID 重新排入。新意图超时仍须复核有效期 |
| DOMAIN 超容量淘汰 | 变更联动或回执缺口 | 回执按 §6.7 查权威结果，告警按 §10.1 由 rule 回查原始事件，核对每租户连续水位。已脱离规则重放期限的联动只记缺口并人工核验，禁止无条件补发控制动作 |
| rule 不可用或失去范围进度 | 新发布待确认、信号阻塞、活动对象资格无法确认 | 保留版本和暂存，冻结受影响的自动处置。允许授权用户读取和人工接手。旧修订处理依 §6.1 |
| Valkey 丢失 | alarm 无直接依赖，rule 的状态或设备许可可能暂不可用 | 等 rule 从持久决定恢复，不能按计时器或最后值猜测恢复 |
| scheduler 延迟、重复或失去记录 | 升级遗漏风险，发现过期待办 | 本地超期扫描核实登记及 `FIRED` 证据方可补偿，晚到消息不重复处置。不得因取消回包成功就丢弃代次证据 |
| IAM、授权或设备范围不可用 | 用户访问或发前复核无法完成 | 拒绝无法核实的读取，暂停新发送和签名。已发送结果仍可记录。旧租户代次不得随着复启恢复权限 |
| notify 下游超时 | 请求受理不代表真实送达 | 异步查结果，缺证据为未知。禁止未知时自动换 ID 发送，避免重复骚扰 |
| KMS 或 S3 不可用 | 敏感说明不能解密或导出步骤失败 | 敏感写入失败整笔回滚，不明文降级。无备注的客观信号可继续，导出由原任务恢复或失败 |
| 单租户风暴或热点策略 | 候选、写放大、补偿队列占用上升 | 限制新增绑定和高成本查询，保护补号、人工确认与清除。硬容量不足时显式拒绝新未接管信号，保留上游动作，跨租户进行对照验证 |

### 13.2 重试、灾备与时限

北向请求服从网关预算，下游只在剩余 deadline 内重试幂等操作。后台工作采用带抖动的退避，1 s 起、最长 60 s，持有 15 s 工作租约，分批领取、提交时核实版本，长任务由 `pkg/lro` 单独管理。超过任务期限、权限撤销、确定业务拒绝和数据矛盾的动作分别记过期、停权、拒绝和隔离，不无限重试。

PG 按 [数据库规范](../standards/database-postgresql.md) 采用 1 主 2 从、WAL 归档与 PITR。恢复演练先封锁业务派发，核对恢复点之后的 rule 动作、通知实际状态、DOMAIN 版本、已签发下载与审计。逐租户核对活动键、序号、在途通知和定时代，恢复可证实的原始身份后才放行。若 PG 回退导致可能复用已发 ID、丢失更高终态或无法确定外部是否执行，隔离对应对象并逐项核实。禁止把恢复到旧备份当成撤销外发。

## 14. 安全

### 14.1 主体和对象范围

| 操作 | 必须同时满足的条件 |
|---|---|
| 发布、停用、回滚、排班、静默、抑制、长期授权 | 直接租户 USER、ALL、操作权限及相应来源和动作权限。排除代租户、APP 和 SERVICE。使用通知再验 `notify:route:use`，高风险对外路由须已有 notify 的独立审批 |
| 设备实例与流水 | `alarm:alarm:read` 加设备可见性。受限主体查询列表、统计和按 mid 查询须显式给出 1～1,000 个设备 ID，与 `ResolveDeviceTargets` 结果取交集。点查先拿最小引用再集中验可见性，处置写入前复核 |
| 平台安全 | 额外 `alarm:security:read` 与 ALL。管理安全策略还需对应配置写权限。禁用平台字段过滤器绕过约束。未显式选择平台对象的默认设备列表不包含平台行 |
| 历史与已删除设备 | ALL 且有读取权限者可查本租户历史。受限主体无法核实当前设备可见时拒绝。聚合前即限制候选，列表总数、游标和导出均用同一条件 |
| 备注、处置与重试 | 每个操作独立权限，处置还须实例可见。联系方式和设备原值不进通知。汇总件回查只展示调用者可见的成员，不向受限主体泄漏全组人员、父设备或全组计数 |
| 导出与签名 | 任务元数据符合创建者或 ALL，下载另验全部数据权限。范围缩小后不得仅凭任务所有权签发。站内信是否收到不授予读告警权限 |
| 内部访问 | gRPC 校验 service token、kid 对应调用者及受众，生产配合 mesh mTLS。租户在内部请求中单独传递，核对资源和原始动作归属。禁止用户令牌伪造 SERVICE 或回传到后台 |

对受限查询或下载先从 IAM 主库批量取得当前范围，以认证身份构造 `TargetScope`。本人范围的创建者按 `user:<id>` 或 `app:<id>` 精确匹配，空范围拒绝。调用 `ResolveDeviceTargets` 时传 `require_current_scope=true, expected_org_tree_version`，部门及下级范围由 device 强查 IAM。组织版本变化时重新读取整批权限与目标，仍有冲突或缺页则失败，不拼接两代结果。当前设备被禁用时禁止新派发。

设备判定依赖 `device:device:read`，指定组追加 `device:deviceGroup:read`，引用物模型追加 `product:thingModel:read`。按实际来源追加 `data:property:read`、`data:eventLog:read` 或 `data:statusLog:read`。场景引用 SCENE 必须具备 `alarm:alarmPolicy:read`、`alarm:alarmPolicy:publish`、源设备读及 `rule:rule:publish`。平台策略单列 `alarm:security:read`。所有权限按 [P3 接入](p3-integration.md) 并集去重后与修订绑定，禁止由用户自填清单省略依赖。

### 14.2 授权失效和最小披露

1. 发布时保存 `tenant_id,authorizer_id,principal_type,required_permissions,scope_snapshot,tenant_epoch,principal_epoch,grant_epoch`、关联修订和当时 `uv,pv,org_tree_version`，不保留用户令牌。规则来源和路由权限由编译依赖清单推导并在发布、异步激活及派发前分别核实。收到授权变化、撤销、停租、断线或慢消费信号，立即使缓存失效。仅后台用 `BatchCheckGrants` 按 2 s 续租，最长 5 s，强复核失败不延长。
2. 通知形成前复核与实际发送前复核相互独立。`CheckNotificationAuthorization` 按原始请求摘要匹配，无法匹配统一按未找到，明确撤权返回拒绝，依赖不可用返回暂时性错误。实际 SEND 每批在库外强查 IAM 和对象。原始规则动作所含来源、目标分开冻结各自的 `membership_segment_id`。调用 `CheckManagedObjects` 核对原动作授权和全部原始成员段，最新范围水位由 rule 强读。核验后在短事务内检查策略、动作及成员版本。回查中禁止再请求 notify，避免形成调用环。已失效成员使原汇总整份无资格，不在已签出的请求上偷换成员。租户停用提高 `tenant_epoch`，主体停用或收权提高 `principal_epoch`，共享授权收缩或不能排除收缩时提高 `grant_epoch`。任一项失效需重新授权，禁止改写旧引用使其复活。QUERY 仅由 notify 按既有尝试取得独立只读凭证，不能以查询授权发送。
3. 操作备注按 `pkg/crypto` 和 `pkg/dekstore` 信封加密，AAD 绑定租户、表、列和记录 ID，密钥轮换后历史仍按原版本解密。审计保留脱敏前后值、主体、授权、请求、处置理由与结果。KMS 明文、原始输入、备注正文、签名 URL 和地址禁止写入日志、审计、事件或追踪。
4. NATS 权限只开 §10 的发布、精确消费、消费者管理和选主 KV，另开 `dom.iam.permission.changed / dom.iam.token.revoked / dom.iam.tenant.disabled` 的每副本失效广播。以 `pkg/mq/broadcast` 按 MQ-19 接入。授权失效时不依赖可丢失广播维持长期许可。禁建删流、订阅任意租户实时主题或使用其他服务凭据。

### 14.3 STRIDE 与剩余风险

| 类别 | 风险 | 防护与验证 |
|---|---|---|
| S 伪装 | 假冒 rule 投递或假冒通知来源 | 签发服务白名单、来源摘要与原始业务身份复验。反例覆盖同 ID 换内容 |
| T 篡改 | 将旧 CLEAR 或旧定时用于新实例 | 活动键、代次、修订、计划时刻和唯一约束。校验跨月、跨部署和恢复点重投 |
| R 抵赖 | 操作员删改接手、静默、签发记录 | 追加流水，业务审计经 outbox 到 iam，禁止业务账号更新或删除流水 |
| I 泄漏 | 总数、推送、汇总详情与导出泄漏其他部门设备 | 查询前缩小范围，分级读取、加密备注、签名前强复核。验证越权时返回体、计数、缓存与事件均无残留 |
| D 拒绝服务 | 无限去重维度、乱序缓冲、单热键与统计扫描 | 类型上限、行锁超时、分租户预算、分区裁剪、审计和资源告警 |
| E 提权 | 通过场景调用托管策略、伪造值班用户或滥用代租户授权 | 场景只许固定 SCENE 目标，真实成员与收件许可由 iam 和 notify 核实，持续授权限定直接 USER |

白名单服务被攻破后仍有伪造本服务域内证据的风险。录入来源、异常速率、拒绝数和前后状态交叉核对，提供独立告警与密钥撤销入口。授权复核至写出之间存在最多 1 s 的开始窗口，已开始的外部操作和已发签名 URL 不能保证撤销。上线前按 SEC-123 完成涉及人员数据的影响评估。

## 15. 监控告警

### 15.1 指标与追踪

| 指标 | 类型及有限标签 | 判读 |
|---|---|---|
| `iot_alarm_signal_total` | counter，`kind,result` | 接受、暂存、重复、过期、跳过、冲突和受限 |
| `iot_alarm_signal_duration_seconds` | histogram，`result` | 接收至提交，单列持库时间。1 s 处设桶 |
| `iot_alarm_pending_age_seconds` | gauge，`kind` | 最老待激活、交接、缺号、计时、桶、回执或范围复核秒数，无待办为 0 |
| `iot_alarm_change_counter_lock_seconds` | histogram，`phase` | 租户序号行等待与持锁，分别统计，5 ms 与 10 ms 设桶 |
| `iot_alarm_instance_changes_total` | counter，`change,level` | 首触发、计数、确认、处理、自动/手工清除、关闭 |
| `iot_alarm_decisions_total` | counter，`stage,reason` | 静默、父抑制、范围移出、免发、风暴合并、升级和空清除 |
| `iot_alarm_timer_total` | counter，`kind,result` | 登记、取消、过期代、正常触发、补偿和配额拒绝 |
| `iot_alarm_bucket_members` | histogram，`stage` | 每个封闭桶的合格成员数，含阈值 19、20、21 和单组上限 1,000 |
| `iot_alarm_notification_total` | counter，`state,reason` | 受理、已证明送达、未知、部分失败和缺岗。按新结果修订计，不能直接作最终送达率 |
| `iot_alarm_internal_calls_total` | counter，`caller,method,result` | 白名单外统一 `unknown`，识别拒绝和调用突增 |
| `iot_alarm_integrity_errors_total` | counter，`kind` | 序号冲突、控制版本倒退、孤儿引用、时钟异常、结果摘要异常 |
| `iot_alarm_realtime_errors_total` | counter，`kind` | core 提示失败，独立于告警提交成功率 |

仪表盘 `deploy/observability/grafana/dashboards/iot-alarm.json`，uid 为 `iot-alarm`，按 RED、PG 与消息、托管同步、实例处置、定时与风暴、值班与回执、导出和运行时分组。复用 `iot_mq_*`、`iot_lro_*` 和 DB 池指标。租户、设备、实例、路由、桶和请求 ID 不作标签。延迟桶带 exemplar，详查用 `alarm.apply_signal / alarm.reconcile / alarm.flush_bucket / alarm.escalate / alarm.export_step` span。边界只记一次脱敏结构化日志，关联 trace、mid、动作和实例 ID。追踪按平台策略采样，审计与流水不采样。

### 15.2 SLO、规则与处置

30 d 窗口可用性目标 99.9%，对合格外部请求计服务端错误与服务超时，排除认证、参数和确定业务拒绝。健康输入接收到持久响应的目标为 99% 在 1 s 内，包含可证明已接管的暂存，缺口和待处理年龄另报警。暂存成功不能充当业务已生效。`deploy/observability/slo/alarm.yaml` 通过 Sloth 生成多窗口预算告警。健康 push 与封桶端到端时限由 §17 独立核验。

规则写入 `deploy/observability/prometheus/rules/alarm.rules.yaml`。每一行的每条规则都有独立 `docs/ops/runbooks/alarm/<告警名转 kebab-case>.md`，带看板、具体查询、处理人、升级路径和恢复判据。以下阈值为 A1 前起点，实测后按误报与漏报调整。

| 规则 | 初始条件与等级 | 核查与处置 |
|---|---|---|
| `IotAlarmAvailabilityBudgetBurn / IotAlarmSignalLatencyBudgetBurn` | 30 d 预算多窗口燃烧率，page 为 critical、ticket 为 warning | 对照 gRPC 错误、连接池等待及最老意图。先隔离失效依赖，核对积压清空后恢复 |
| `IotAlarmSignalGap` | `max(iot_alarm_pending_age_seconds{kind="gap"}) > 60` 持续 1 min，critical | 按授权工作台查首缺号与原动作，禁止跳号。核实连续号重新推进 |
| `IotAlarmReleaseStalled` | 准备状态年龄超过 60 s，持续 1 min，warning | 对比期望、rule 活动版、摘要和本地指针。无明确结果时禁止另起发布 |
| `IotAlarmDispatchStalled` | 计时或桶最老逾期超过 10 s，持续 1 min，critical | 查 TIMERS、PG 到期索引、租约、配额和范围授权，抽查同阶段只有一个意图 |
| `IotAlarmDeliveryUnconfirmed` | 最老应核实回执超时 15 min，持续 5 min，warning | 先查 outbox，再查 notify 结果与提供方证据，禁止盲重发 |
| `IotAlarmNoOnCall` | 5 min 内出现 `NO_ON_CALL`，warning | 回查原时刻、时区与临时替班。通知值班管理员补全未来班次 |
| `IotAlarmIntegrityViolation` | 5 min 内新增冲突、摘要异常或孤儿，critical | 冻结受影响键，查来源与审计，先验证再修复 |
| `IotAlarmInternalCallsDenied / IotAlarmInternalCallsBurst` | 5 min 内有拒绝或任一内部方法持续 5 min 高于每秒 300 次，warning | 核对调用方、授权名单与峰值预算。异常调用隔离签发身份 |
| `IotAlarmOutboxStalled / IotAlarmDeadLetter / IotAlarmPartitionMissing` | 最老未发 > 60 s、出现隔离或死信、未来分区少于 2 个，分别 critical、critical、warning | 先审计再恢复原记录，或用迁移账号补分区并核实 RLS。关闭派生重复报警 |

`/healthz` 只判断进程可用。`/readyz` 要求 PG 和当月分区、NATS 连接与消费者准备、必要密钥和基础配置通过。依赖故障导致不可就绪时，已经接管的本地恢复循环仍按可用依赖运行。单一路由或单个租户失败不摘除全部副本。

## 16. 包结构

沿用多模块服务布局。首个实现任务登记 `services/alarm/go.mod`、`go.work`、本地相对 replace 和架构检查。服务只依赖 api、pkg、protocol，本地共享运行时通过受控接口复用。试跑用纯内核和样本，不从 alarm 直接导入 rule 的业务包。

```text
services/alarm/
  cmd/alarm/                         serve、migrate、version
  conf/                              配置解析、默认值、一致性检查
  server/                            手动装配、生命周期、健康与指标
  internal/service/
    policy.go  alarm.go  schedule.go  report.go  internal.go
    consumer.go  workers.go          gRPC、pull 与执行入口
  internal/biz/
    policy.go  revision.go            预览、切换、托管对账
    signal.go  instance.go            规范键、序号和实例迁移
    suppression.go  escalation.go      静默与升级
    roster.go  storm.go  delivery.go   值班、分组与结果核对
    authorization.go  report.go       授权、统计
    export.go  ports.go               导出规划、仓储和外部端口
  internal/data/
    migrations/                       SQL 与共享 Go 迁移
    model.go  repo.go  tx.go          GORM、参数化查询、租户事务
    client.go  transfer.go            内部客户端、证据转换
    messages.go  timer.go  tasks.go   outbox、inbox、任务适配
    files.go  keys.go  metrics.go     对象、信封加密与观测
```

业务层的 `Transactor` 控制事务边界，`SignalStore / InstanceStore / DispatchStore` 仅使用当前事务。`GrantChecker / BindingClient / TimerClient / NotificationClient / ObjectWriter` 只能在事务外使用。服务适配层校验主体与传输约束，data 在边界转换 proto、SQL 及客户端错误。biz 直接接收类型化值和注入时钟，禁止依赖 pgx、GORM、NATS、生成 proto 或 HTTP 包。

## 17. 测试策略

### 17.1 模块与契约

| 层次 | 用例 | 要证明的结果 |
|---|---|---|
| biz 表驱动与受控时钟 | 输入排列、同序号不同内容、空清除、确认与到期竞态、跨日换班、静默重叠、取消后重投、切版待处理 | 全部合法状态可达，无非法迁移，重复消息不会增加有效计数或通知 |
| 属性与 fuzz | 有界去重元组的编码及解码、模板参数、时区与班次、规则和报表过滤、CSV 公式防护 | 相同语义稳定编码，异类型不碰撞，非法、超长和嵌套数据有界失败 |
| service | 每个公开 RPC 的 USER、APP、SERVICE、代租户、有无权限、租户、ALL、本人、部门和自定义范围 | 越权矩阵逐项覆盖。敏感响应、审计、错误、任务可见性和 PATCH 零值均符合规范 |
| PG 集成 | testcontainers PG 17、应用角色真实 RLS、缺上下文、月界、锁冲突、并发 100 个同键输入、过期租约、清理回滚、分区缺失 | 活动键唯一，重试后同一有效结果。每个仓储方法与每张租户表有覆盖，查询附应用角色执行计划 |
| NATS 集成 | JetStream、真实 relay、断线、PubAck 丢失、两个副本抢桶、消费者超时、DLQ、重复 TimerFired 与迟到更正 | 按 §10 的提交点与唯一条件收敛，无跨服务写权限。验证真实消费重复，不能只试流去重 |
| 跨服务契约 | TEST-37 固定样例覆盖 SecuritySample、InstanceChanged、通知摘要和结果、TimerFired、TaskUpdate、AlarmUpdate。新旧生成客户端双向解码 | 未知值不触发危险动作，subject、ce-type、租户、hop、单位与修订一致 |
| 对象存储 | 分片上传后崩溃、完成响应丢失、取消并发、签名前撤权、任务跨租户、生命周期清理 | 无重复行和过期签名，未完成或失败文件不可下载，未授权不能访问其他前缀 |

### 17.2 联调与故障注入

1. **冷柜模板。** A 默认 8 / 5 ℃，B 覆盖 6 / 4 ℃。触发持续 300 s、恢复持续 60 s、最大间隔 90 s。演示显式设迟到容忍为 0。`t=0,60,…,300 s` 各报 7 ℃，B 在 300 s 触发一次。360 s、420 s 分别报 4 ℃，420 s 自动清除。缺中间两点、错误单位、模拟注入、历史补报、满 90 s 与超过 90 s 分别执行。B 改阈值不得改变 A 计时。对照试跑和真实流水。
2. **切换。** 另取已处置完前六号、本轮从 t=−1 s 连续满足条件的 A，令 q 于 t=299 s 提交 `RAISE(seq=7)`，尚未投递，t=300 s 只改 B 并切到 r。A 的 `final_signal_seq=7`，先投递 `r.CLEAR(seq=1)`。即使 q 从未主动重投，alarm 也必须补回 7，恰开单一次后清除一次。另一轮用 q 的最后一号清除已有实例，令 r 继承正常且不再发信号，实例仍须解除。若 r 又触发并先于旧信号投递，则先清旧实例再开新单。清单第 500/501 行交界、领取后崩溃、回包丢失、准备失败、同修订换定义、移出后重加、交接中强制停用和再次普通发布分别验证。
3. **降噪。** 跑附录 B 的 A1。再把父告警分别延迟到封桶前和请求提交后，核对已发事实与未来抑制。测试阈值 19、20、21 以及 1,001 名成员，延迟一期升级后并发确认。
4. **安全告警。** 四类来源分别验证边界值、连续性、漏桶、跨版本、乱序、证书终结及配额零分母。伪造其他租户样本、平台 CA、空设备 ID 的设备事件不得触发或泄漏。证据采样中断时仍保持已有异常。
5. **持久权限。** 失权、离组、设备删除、IAM 暂不可用、租户停用后立即恢复且丢失广播，分别注入到首次申请、封桶、notify 写出、推送及文件签名前。应无新违规发送，所有已在途行为有时间和处理结果。
6. **收件与追溯。** 使用独立受控收件端核对原通知与实际证据，覆盖无值班、转交、拒收、退订和未知结果。站内信与真实渠道分别验收。按 mid 穿透 rule 记录、告警流水、通知请求及回执，只重试已证实失败的目标。模拟第 24 h 进入未知，71 h 补得回证，最后一次发送推迟观察界。撤销 SEND 不得使 QUERY 产生新外发。
7. **事件缺口。** 按 42、41、42 的顺序投递 §10.1 的两个事件，再丢弃尾部 43。核实规则侧按 41、42、43 各处理一次。注入计数事务回滚、分页期间并发新增、缓存丢失、超过 30 d 清理、同序号异内容及跨租户令牌。预期无伪缺口，越界只隔离受影响的租户。确认只变更显示版本不占序号。
8. **到期与补偿。** 同时丢弃登记回包及到期提示，注入 `PENDING / FIRED / CANCELED`、冲突 ID、异摘要、旧版本、保留到期以及补偿提交前真实消息抵达。只有核实到期的同一代生效一次。另验 data-api 禁止重放新增 DOMAIN、巡检和通知，补偿重试沿用 n，业务仅接管一次。

本节是服务落地后的执行清单。最少运行 `(cd services/alarm && go test -race -shuffle=on ./...)`、`(cd services/alarm && go test -race -tags integration ./...)`、`make test-integration`、`make cover-diff` 和 `make ci`，再按 [P3 验收](p3-acceptance.md) 跑真实栈。biz 覆盖率 ≥ 70%，变更行 ≥ 80%。全部用例使用可控时钟、屏障或 eventually，禁止依赖固定 sleep。

## 18. 发布与回滚

1. **扩展。** 先冻结共享 proto、样例、IAM 目录、网关和 push 权限。生产者保持关闭。创建工作负载身份与流 ACL，现有流参数按 [运维设计](p3-operations.md) 校验。先扩后缩，迁移新表、RLS 和索引，核实当前及未来分区。旧版本无需理解新表。
2. **读端先行。** 上线 alarm 与 notify 内部 API、scheduler 新 owner、各 durable 与结果查询。先让 rule 可识别告警、来源样本与缺号查询。所有 push 副本能识别两类帧和导出任务后才启用订阅。用模拟输入验证无副作用，再以隔离租户真实触发。
3. **有限放量。** 先一个测试租户，观察完整 A1、一次定时器接管和一轮发送对账。再按租户分批提升至 10%、50%、100%，各阶段至少 30 min。任何未解释的跨租户结果、重复发送、丢失动作、版本倒退或预算燃烧立即停止。升级容器时 `maxUnavailable=1`、`maxSurge=0`，至少 1 个健康副本。
4. **回滚。** 停新发布与新请求形成，保留回执、查询、清除、补号和审计。业务规则回滚创建新授权修订。应用代码回退只到能安全识别在途格式的 N−1。首次上线没有兼容旧版时保留最小消费者并修复前滚。禁止停掉最后一个在途处理者、清空流、手工修改高水位或在生产执行 down。
5. **恢复放量。** 比较 DTO 与样例、分区、未决清单和通知实际状态。验证老任务、旧请求和发前授权后再开开关。已发消息、已签发的地址及已产生的用户操作都不可通过部署回退撤销。

## 19. 实现任务拆分

以下每项是一份独立改动记录和可验证的提交边界。各自先完成本地门禁。表中的协作项与 [对接专题](p3-integration.md) 共用同一契约，不要求告警模块直接改写其他服务的私有数据。

| 编号 | 依赖 | 主要交付文件与工作 | 验收 |
|---|---|---|---|
| AL-1 契约 | P3 共享接口及 ADR 评审 | `api/proto/iot/{alarm,event}/v1`、生成代码、TEST-37 样例、`pkg/mq` subject 及类型注册 | lint、breaking、样例互解，非法来源、越权和冲突样例失败 |
| AL-2 骨架与存储 | AL-1 | `services/alarm/{go.mod,cmd,server,conf,internal/data/migrations}`、`go.work`、架构依赖、角色与迁移 | 独立构建。全表 RLS、注释、并发唯一、跨月及缺分区失败用例 |
| AL-3 策略与托管 | AL-2，rule 托管、device 范围、product、iam、notify 路由 | `internal/{service,biz,data}` 的模板、发布、覆盖、试跑、控制指针及对账 | G1、G3，双副本切版、交接清单补尾、丢回包、停用与回滚。配置不能生成虚假恢复 |
| AL-4 实例与处置 | AL-2，rule 顺序动作 | 信号 API、游标、流水、实例状态、人工操作、加密备注、租户连续序号与补读、DOMAIN 与 core 提示 | G2，序号排列与月界重投，人工处置并发、原 mid 查证 |
| AL-5 降噪与定时 | AL-3、AL-4，scheduler | 静默、显式抑制、升级、风暴桶、定时登记与到期证据核实、巡检和补偿 worker | 定时器重投、父状态先后、封桶崩溃与 1,001 名成员分组 |
| AL-6 值班与通知 | AL-5，notify 与 iam | 排班、授权摘要、通知 outbox、原意图补偿、结果消费者与人工复查 | G4、G6，A1 精确对账，拒收、晚到回证与未知不重发 |
| AL-7 平台安全来源 | AL-1、AL-3、AL-4，rule-security | `services/{connector,device,iam,pki}` 的汇总、`ReportSecurityWindow`、来源唯一约束与 outbox，alarm 内置模板 | G8，各来源断桶、重复、终结、重启与无租户边界 |
| AL-8 报表与任务 | AL-4，P2 任务推送 | `internal/biz/{report,export}.go`、查询层、`pkg/lro` 适配、S3 与签名审计 | G7，手算样本、应用角色查询计划、跨月续跑、签名前收权 |
| AL-9 联调与部署 | AL-1～8，可先关闭生产者 | `configs/alarm.yaml`、`deploy/{compose,helm,nats,observability}`、IAM 目录、apigw 和 push 接入、`docs/ops/runbooks/alarm` | G5，旧帧兼容、ACL 正反、实例摘流、PDB、分区维护、看板、告警与 SLO 测试 |
| AL-10 阶段验收 | AL-9，各依赖部署 | `test/{e2e,load,chaos}`、受控数据集、故障时间线与验收报告 | G1～G8 的逐条证据，异常样本可重放，A1 数量与外部实际送达分别签收 |

## 20. 开放问题与已定选择

当前方案无须在开发前另选业务语义。容量测量和依赖交付受以下复核条件约束。

| 编号 | 决定 | 复核节点 |
|---|---|---|
| Q1 | 设备去重维度或测点含义变更另建策略。策略修订只更新判定和未来事故的处置 | AL-3 用影响预览核对仍活动实例及新旧授权 |
| Q2 | 缺号时优先保留事实，不允许自动跳号。超过 24 h 转人工 | AL-4 以长期掉线和乱序交叉验证容量上限 |
| Q3 | P3 拓扑抑制用经授权的单层显式关系，P4 的自动父子只依据 device 的网关归属，见[网关与子设备](p4-gateway.md)第 5.14 节 | AL-5 核对跨租户、循环、多父冲突与父先后时序 |
| Q4 | 统计以首次触发选集，按确认和清除分别计算时长，手工和自动清除可区分 | AL-8 对照逐行样本、缺失分母和时区边界 |
| Q5 | 生产预算以 §12 为起点，先量测行宽、峰值写放大和最坏热键 | AL-10 决定最终连接数、磁盘和扩缩阈值，记录实测与修订依据 |

## 21. 评审记录

| 日期 | 评审人 | 状态 | 待核内容 |
|---|---|---|---|
| 2026-12-27 | 待架构组及协作服务维护者评审 | 已形成 P3 设计稿，未批准 | 信号冻结与交接、授权和回执、风暴处置、保留及升级窗口 |

## 附录 A 配套交付与后续接管

| 事项 | 移交依据 | 实施检查 |
|---|---|---|
| 分组与模拟 | [device](device.md) D-N-25、D-N-28 | 只用 rule 维护的稳定范围模型。静态增删、动态元数据和重连对账 10 s 内生效。`simulated=true` 不写任何告警事实 |
| 定时 | [scheduler](scheduler.md) SCH-N-2、SCH-N-4 及 [P3 调度](p3-scheduler.md) | 加入 alarm 调用方、两个业务种类与固定巡检，先有消费者再允许登记。只能查询自己的计时 |
| 订阅与任务 | [push](push.md) PS-N-1 和 [P3 对接](p3-integration.md) | 设备与平台独立授权，`LookupTask` 按 service 与 kind 精确匹配。确认后推送、漏收补查、断线撤权反例 |
| 身份与审计 | [iam](iam.md) 与 [安全规范](../standards/security.md) | 用户目录加入公开权限码，SERVICE 白名单不授予租户角色。备注与签名不可回放。值班用户资料不扩大到联系方式 |
| AL-N-1 | P4 设备删除和租户注销，见[清理与注销](p4-purge.md) | 设备清理时关闭该设备全部未关闭的告警，含存量已删除设备，结论 `DEVICE_DELETED`，活动告警不经过已清除，不发恢复通知，不计入恢复率与 MTTR。租户注销时删除全部表并返回可核查回执 |
| AL-N-2 | P4 自动拓扑 | 见[网关与子设备](p4-gateway.md)第 5.14 节，任务 GW-10。手工关系继续可用，网关不能再挂网关，因此没有多级与成环 |
| AL-N-3 | P7 资产 | 独立资产对象、子树可见性和传播。多个祖先引用同一实例时依实例 ID 去重，禁止在汇总中放大 |
| AL-N-4 | P8 边缘 | 接收边缘证据需先确定离线版本、重复动作、时间校正和生效区间。历史回灌不直接触发云端处置 |

## 附录 B A1 风暴的核算样例

这是 [P3 验收](p3-acceptance.md) 的业务对账样本。使用独立测试租户，设备编号为测试映射，真实关联使用 UUID。一级升级为每台设备首触发提交后 80 s。父实例在开始前建立、关闭通知并单列，不进入以下合计。使用按产品选择的同一事件型策略、等级和路由修订，UTC 20 s 固定窗口，阈值 20，首发、升级、恢复各独立一桶，路由只有一个站内信用户，关闭渠道二次合并。

| 设备编号 | 数量 | 第一轮 | 第二轮 | 合格成员引用 |
|---|---:|---|---|---:|
| 1～100 | 100 | 全程静默 | 全程静默 | 0 |
| 101～200 | 100 | 父离线抑制 | 父离线抑制 | 0 |
| 201～300 | 100 | 首发、45 s 前确认、恢复 | 首发、升级前恢复 | 400 |
| 301～1,000 | 700 | 首发、升级、恢复 | 首发、升级前恢复 | 3,500 |

以一个 UTC 20 s 边界为 0，每轮输入从表列起点后 2 s 开始，10 s 内每秒 100 条注入。驱动没有按时注入标记无效，服务滞后造成跨桶判失败。

| 起点 | 操作 | 期望 |
|---|---|---|
| 0 s | 1,000 个不同设备 RAISE | 1,000 个活动实例，第一桶 800 个合格成员 |
| 20 s | 再各一次有效命中，另外重投第一批的原 mid | 计数总和 2,000，原 mid 重投无增量，保存消费者确已看到重投的证据 |
| 45 s 前 | 确认 201～300，并重复一次确认 | 100 次有效确认，未重置各台发起时间 |
| 80 s 所在桶 | 每台到首次触发后的第 80 秒，另投重复到期 | 700 次有效升级，第二桶 700 |
| 140 s | 第一轮全部 CLEAR | 释放 1,000 个活动键，第三桶 800 |
| 180 s | 相同键再触发 | 另建 1,000 个新实例，第四桶 800 |
| 220 s | 第二轮全部 CLEAR | 第五桶 800，未到期升级全部取消 |
| 300 s | 查末次旧定时与排空 | 累计 2,000 实例、3,000 命中、2,000 清除、700 升级、0 活动、0 待发 |

按桶与实例分别核对 `800 + 700 + 800 + 800 + 800 = 3,900` 个成员引用、5 个唯一请求、5 封站内信，核对收件用户和每组摘要，不只查总数。触发事务提交至有权限用户收到实时提示 ≤ 5 s。健康条件下封桶至通知持久接管 P99 ≤ 5 s，单桶 ≤ 10 s。保留 5 个逐桶原始值，不能用这 5 个样本推断生产分位数。

另一租户使用相同设备别名，每秒一条独立事件，持续 300 s。关闭升级和风暴，只在首次通知，应有 150 次触发、150 次清除和 150 封站内信，0 个跨租户成员。真实外部渠道投递还须按 notify 的独立受控收件验收，不用站内信或 PubAck 代替。
