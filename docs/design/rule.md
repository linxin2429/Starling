# rule 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/rule`，同模块两种部署。`rule-eval` 提供管理面、求值、动作协调及订阅接入，`rule-sink` 负责外部投递 |
| 负责人 / 评审人 | P3 规则服务设计者 / 仓库所有者与架构组 |
| 日期 / 状态 | 2026-12-27，待评审。下文数值为设计上限、初始配置或验收目标，未声明实测通过 |
| 阶段与改动 | [P3 总入口](p3.md)、[共享契约](p3-contracts.md)、[0239](../0239-p3-detailed-design.md) |
| 已接受的决策 | [ADR-0016 统一运行时](../adr/0016-unified-rule-engine-runtime.md)、[ADR-0036 长任务](../adr/0036-long-running-task-framework.md)、[ADR-0040 定时器](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[ADR-0041 幂等](../adr/0041-state-conditional-update-idempotency.md) |
| 本期提案 | [ADR-0049 规则执行](../adr/0049-p3-rule-execution.md)、[ADR-0050 信号与交付](../adr/0050-p3-signals-and-delivery.md)、[ADR-0051 调度与分析](../adr/0051-p3-scheduling-and-analytics.md)、[ADR-0052 授权与隔离](../adr/0052-p3-access-and-isolation.md) |
| 分工 | 本文定义控制面、云端一致性和执行恢复。[运行时](rule-runtime.md) 定义可移植算法与 DSL，[转发与订阅](rule-sink.md) 定义目标、外发、消费组与隔离。跨服务方法的字段与改造见 [P3 接入](p3-integration.md) |

## 1. 背景

一条温度上报可能同时续期缺报等待、满足超温条件、归档到 S3 并发给合作方。平台要能回答某次越限为何没有报警、哪些目标已经收到、改阈值后重投会不会再次控制设备。四个问题分别需要可复现的证据、按对象隔离的状态、逐动作结果和明确的提交边界。

[总体设计](../architecture/platform-design.md) §5.9、§6 指定共享评估运行时。[RuleGo 调研](rulego-research.md) R1～R7 暴露了路由、定时、重试与调试的歧义。P3 沿用 expr 和自有编排语义。只把需要恢复的决定写入 PostgreSQL（下文简称 PG），无关事件在本地排除。

**衔接基线**

| 核对项 | 主线与本地 `feat/p2@72160c3` | 对 P3 的约束 |
|---|---|---|
| 上行载荷 | [DeviceEvent](../../api/proto/iot/event/v1/device_event.proto) 已有 `backfill`、`simulated`、`event_time_corrected`、`hop`、七种载荷。两边都还没有新因果字段和 `PropertyPoint.rule_eligible` | [数据面契约](data-plane.md) D11 的 RAW 由 rule 首次承担业务消费。P3 同时先建立 data 的全分区处理进度兴趣，仅登记该序号。建立 Interest durable 以前没有为 rule 保留的 RAW 历史 |
| 消费和最新值 | 主线已给出数据面设计。本地 P2 有 `pkg/mq.BatchHandler`、`Delivery.Context`、`PublishedAt`、`Consumer.Pause` 和 `pkg/latest.Reader` 实现 | 按批取、逐条认租户与确认，不能把批次上下文当租户。`GetMany` 读取完整哈希，P2 未保留来源证明。§6.4 增补值与证明同槽裁剪读取 |
| 调用边界 | P2 已有 [定时器协议](../../api/proto/iot/event/v1/timer.proto)、[scheduler 内部方法](../../api/proto/iot/scheduler/v1/internal_service.proto) 和单设备指令。主线尚无对应完整 P2 服务实现 | [device](device.md) D-N-25、D-N-28，[command](command.md) C-N-2，[script](script.md) S-N-1 和 [scheduler](scheduler.md) SCH-N-1、2、4 由本期配套任务衔接 |
| 排障 | 主线 [TRACE](../../api/proto/iot/event/v1/trace.proto) 与本地 P2 的 `MessageTraceBatch` / `iot.device.message.traced.v2` 存在差异 | P3 用原报文 `mid` 关联，独立写规则摘要。禁止把规则结果写回原 `msg_log` 的主键 |

本文的新增 RPC、表与部署均为实施契约。先合入并复核 P2 实际接口，再按 §19 落地。

## 2. 目标

| 编号 | 业务目标 | 可证伪的验收条件 |
|---|---|---|
| G1 | 模板复用与可控发布 | 调低 B 的设备覆盖，A 的等待起点和代次不变。准备失败仍由旧版服务。旧副本漏掉更新时不能把新输入判成无匹配 |
| G2 | 每次输入有唯一决定 | 同一 `mid` 命中多绑定，在提交前后、确认前后杀进程，重投后不缺分支、不重复积累样本、不创建第二个逻辑动作 |
| G3 | 并发和定时可恢复 | 双副本同键竞争、取消晚到、重建 Valkey 均与单线程参考结果相同。分别可查等待意图、登记结果和实际到期 |
| G4 | 外部动作可解释 | 能分清接收、业务成功、失败和未知。只重试失败的 HTTP 分支时指令下行次数不增加 |
| G5 | 规则变更和试跑安全 | 试跑所有真实动作、正式状态写入、外部连接和解密次数均为零。撤权、越界目标和跨租户引用都被拒绝 |
| G6 | 联调达标 | 分组变化 10 s 内生效。模拟事件无业务写入。M1 稳态 30 min，无漏发和跨租户污染。M10 与放大试验分别报告瓶颈 |
| G7 | 覆盖阶段风险 | 按 [P3 验收](p3-acceptance.md) 给出单目标故障隔离、告警风暴、受控出站与真实通知回证四条证据链 |

## 3. 范围与非目标

| 归属 | 本期行为 | 边界 |
|---|---|---|
| 场景 | 属性、事件、上下线、指令结果、告警、cron、手动、经 apigw 的入站 Webhook 和周期聚合触发。支持时间段、持续、防抖、跨设备当前值和探头缺报 | 只支持类型明确的有限有向无环图。禁止自由循环、拼接目标 ID、任意 SQL、脚本内调平台接口 |
| 动作 | 按顺序或并行执行设备控制、Topic 下发、通知、告警触发 / 解除、延迟、固定场景调用与启停、Webhook | 设备下发都经 command，外部 Webhook 经 sink。等待命令的最终状态可用，跨事件验证物理效果仍属后续 |
| 托管策略 | [alarm](alarm.md) 持有策略与覆盖，rule 负责激活、窗口和信号。平台安全样本走独立过滤器。SQL 聚合走 [data](p3-data.md) | alarm 管实例、风暴、静默、升级、值班和推送。渠道送达与收件人解析归 [notify](notify.md) |
| 转发 | 事件范围和字段过滤、映射、受控脚本、SINK、SUB、M2M。目标类型、测试、重试和统计见 [转发设计](rule-sink.md) | 多目标独立交付。商定等待语义只适用于本分支，不承诺外部系统恰好执行一次 |
| 后续 | P4 承接 [device Q4](device.md) 的影子与 Jobs，规则只新增写影子期望值的动作 `write_shadow`，见[设备数据与文件](p4-device-ops.md)第 5.8 节。网关归属不进入规则范围，见[网关与子设备](p4-gateway.md)第 3 节。P7 承接资产属性、围栏和资产计算指标。P8 承接离线执行与签名规则包 | 目录不含尚未交付的动作，发布时按未知动作拒绝。R8 只取固定版本调用与引用保护，R9 只取缺报。模板市场、跨流 CEP、K 选一和 R10 跨端部署均不在本期 |

## 4. 架构

### 4.1 部署与信任边界

下图把同一模块的两个进程、共享数据和跨服务调用分开。实线表示请求或读写，虚线表示异步交付。

```mermaid
flowchart LR
  GW["apigw"] -->|"gRPC"| API
  IN["Ingress"] -->|"订阅 WS"| SUB
  E[["EVENTS 分区"]] -.-> EV
  D[["DOMAIN 与 TIMERS"]] -.-> EV
  subgraph eval["rule-eval"]
    API["RuleService 与 InternalService"]
    PUB["发布任务与快照构造"]
    EV["消费校验与匹配"]
    RUN["pkg/ruleengine"]
    TX["决策与等待事务"]
    W["动作派发与对账"]
    SUB["订阅会话与消费组"]
    API --> PUB
    PUB --> EV
    EV --> RUN --> TX
    TX -.-> W
  end
  subgraph stores["rule 自有状态"]
    PG[("iot_rule")]
    VK[("Valkey 规则状态")]
  end
  TX --> PG
  TX --> VK
  W --> PG
  SUB --> PG
  W -->|"gRPC"| SV["command、alarm、scheduler、data、script"]
  W -.-> OUT[["NOTIFY、RULE_EXEC、TASKS"]]
  W -.-> Q[["SINK 与 SUB"]]
  Q -.-> SUB
  subgraph sink["rule-sink 独立网络"]
    SEND["按目标领取并外发"]
    EG["pkg/egress"]
    SEND --> EG
  end
  Q -.-> SEND
  SEND -->|"限定列"| PG
  SEND -->|"单次授权"| API
  EG --> EXT["外部目标"]
```

- `rule serve` 按角色启动。eval 内部用独立的 gRPC、订阅、消费、发布、动作和修复池。某类外部动作阻塞时不借用消息处理池。sink 仅管理口和出站，按组单独部署和授权。数据库由同一套 `rule migrate` 维护。
- eval 无租户指定目的地的网络权限，不加载租户可执行代码。IAM、device、product 和目标元数据在发布、后台刷新和派发时经生成客户端访问。逐条 EVENTS 只用本地快照、本服务 PG 及授权 Valkey 前缀。
- `pkg/ruleengine` 输入是只读计划、事件、冻结依赖和时钟，输出状态转换、证据、等待或待执行动作。服务层适配协议，biz 管事务和生命周期，data 实现存储、调度与外部端口。云端凭据、PG 表和队列均不暴露给运行时。

### 4.2 约束与代价

| 决定 | 保证 | 成本与失败表现 |
|---|---|---|
| 以可信接收时间命中版本，按对象计算状态代 | 拥塞与重放不会把旧观测交给当时尚未发布的图 | 保留历史区间。停用、对象退出或权限收回仍能阻止尚未交付的副作用 |
| 有效输入按完整分发清单原子提交 | 一条命中十个分支的输入只有一个提交点。PG 故障时不承诺已处理 | 限制候选、动作和批量。高命中租户单独测 PG 预算 |
| 时间窗口以 PG 保存恢复所需状态，Valkey Lua CAS 投影 | 可在乱序写、故障切换和旧快照并发下恢复 | 即使条件不产生动作，改变窗口也要写 PG。§12 单列放大倍数 |
| 所有真实动作和调度先写本地意图 | 不跨库持锁，不在消费期间等设备或外部系统 | 接受与完成分开，需要查询、结果回流和对账 |

## 5. 领域模型

### 5.1 身份与修订

| 名称 | 身份与语义 |
|---|---|
| 规则 `rule_id` | 租户内稳定身份。类别为 `SCENE`、`FORWARD`、`AGGREGATE` 或 `MANAGED`。后者只接受 alarm 写入 |
| 草稿与版本 `version_id` | 可编辑草稿带 `etag`。不可变版本冻结 `RuleDefinition`、组件版本、物模型、脚本摘要、参数 schema 和子场景引用。`version_no` 在同规则内递增 |
| 绑定 `binding_id` | 一份逻辑在一个选择范围的稳定身份。一个模板可多次绑定。`binding_revision` 冻结产品、设备、分组、覆盖、授权和触发器配置 |
| 发布 `release_id` | 同一规则一组绑定的原子变更，关联不可变版本、目标绑定集、发布任务、前代及半开时间区间。租户级 `catalog_generation` 同时保护索引与计划 |
| 状态 `state_epoch` | 对象当前逻辑状态代。`state_revision` 是该代每次提交递增的整数。等价变更允许跨版本承接，不以规则版本号替代状态代 |
| 一次输入 `input_mid` | JetStream 输入取 `ce-id`，HTTP/gRPC 入口在首次接收时分配。`root_mid` 为整条因果链的根，`causation_mid` 为直因。`request_id` 专用于 API 幂等 |
| 执行 `execution_id` | 一条输入、一个绑定、一个业务对象与一个输出序号的一次决定。等待中的窗口独立持久化，结算得到输出时才启动动作执行期限 |
| 动作 `action_id` | 单次执行内展开后的稳定节点路径和分支序号唯一。一次尝试另有 `attempt_id`。重试沿用原动作、已固定的业务请求及目标 |
| 业务对象 | `DEVICE` 取设备 ID，`PLATFORM` 取已定义的租户 / 证书等主体，`BINDING` 用于不依赖设备的命名输入。非设备场景不得伪造设备 ID |

以上实体 ID、事实消息 ID 由 `pkg/idgen` 生成 UUIDv7。外部与服务间 `request_id` 为 UUIDv4，首次生成后持久化，遵守 API-80～83。动作和请求绝不共用一个 ID。

### 5.2 定义、绑定和可发布性

`iot.rule.v1.RuleDefinition` 使用强类型字段 `format_version, trigger, parameters, reads, nodes, entry_id, guard`，节点使用 `id, version` 和 `oneof`。模板、覆盖和动作参数均有类型、范围与单位。服务端保留校验过的原始 protobuf 与规范化业务摘要。摘要按格式版本固定节点与参数标识顺序、时长和数值编码，明确有序分支不重排，未知组件、未知语义字段、重复 ID 与参数歧义拒绝发布。禁止把编译器内存对象作为部署协议。

- 一个已发布绑定固定一个模板版本。参数依次取设备覆盖、产品覆盖、模板默认值。分组只收窄范围，禁止组级参数覆盖。重叠分组的覆盖请求在预检时返回冲突组和字段路径。每个选择器必须可证明产品、TSL 版本、数据权限和最大对象数。只为例外存覆盖行。
- 编译按 [运行时规范](rule-runtime.md) 完成类型检查、触发字段 / 只读依赖分离、图可达性、分支出口、时钟、输入大小、最坏动作数和权限清单校验。`FIRST` 保持声明优先级，`ALL` 保留所有成立分支。`UNKNOWN` 和 `ERROR` 不进入默认或恢复出口。可选输出需先判存在。
- 版本内子场景指向同租户固定 `rule_id + binding_id + version_id + binding_revision`，只允许专用入口接收类型化参数，不向调用者开放任意起始节点。版本和绑定不可物理删除。删除模板、停用目标或回滚前列出直接和传递引用。发现潜在环或越权目标时整批不生效。
- 每定义最多 64 KiB，展开至多 64 个节点、4 层调用、8 条并行分支、16 个业务动作，每绑定和对象最多一个有序状态节点。为每种潜在输入计算上界，最多 64 个候选绑定、128 个动作。动态组按可能同时命中的并集计，不能证明有界的计划拒绝发布。输出总字节另按 §11 限制。

### 5.3 哪些改动重置状态

状态键为 `(tenant_id,binding_id,object_type,object_id,node_id,state_epoch)`。`state_epoch` 是新状态段分配的 UUIDv7。对每个对象比较编译出的状态语义摘要，包含节点和触发字段、单位、时间来源、乱序与缺报策略、选择器成员连续性、有效参数及相关依赖。摘要相同仅允许延续相邻有效段。退出再加入、停用再启用、离开后回滚到相同值都必须分配新代，防止旧 timer 复活。

| 变更 | 旧等待 | 新状态 |
|---|---|---|
| 改显示名、无关动作或其他设备覆盖 | 保留起点、窗口证据、`wait_id` 和代次 | 同一对象在切换后结算时采用生效版本的出口与授权。已经提交的动作仍用原版本 |
| 阈值、单位、有效时段、时间语义或依赖改变 | 在切换点封闭，旧 ID 的取消意图异步发出 | 重新观察，不沿用旧累计时长。托管实例保留活动或可能活动标记，见 §6.8 |
| 设备离开、租户停用、授权作废 | 立即停止该对象新处置，批量清扫挂起项 | 只有恢复授权并显式重新生效后才能新建状态，设备正常重新入组按新成员段处理 |

覆盖变更按产品默认段和稀疏特例段管理。首次活跃按当前段惰性建立状态，事务内锁定对象头并校验预期段。只有需要检测首报缺失的对象才在发布或加入时预建等待。常规发布不为每台设备复制执行计划。

## 6. 关键流程

### 6.1 草稿、预检和发布任务

1. 保存草稿只改变编辑修订。允许图尚未连完，先校验资料大小、字段类型、租户归属和编辑权限，返回最多 50 处独立诊断及 `truncated`。诊断含 `node_id, field_path, reason, related_node_ids, hint`，不返回无权限对象的存在性。
2. `ValidateRule` 编译整图，核对 `product.ResolveThingModel` 的显式版本和摘要、设备与目标类型、命令参数、通知路由、告警策略、脚本声明和子图。不执行脚本、不试连。`PreviewRule` 额外列出每个绑定的覆盖来源、受影响设备数、状态复用或重置原因、待取消等待、增删动作和依赖、预计状态及消息预算。大范围使用读模型计数和分页样本，未建齐时明确 `INCOMPLETE`，不能据此激活。
3. 发布请求携带草稿 `etag`、目标绑定修订集、预检摘要和变更理由。锁定规则与草稿，校验快照未过期，事务内创建不可变候选、`rule_release`、`rule_task`、请求结果、审计及首步 outbox，立即返回 `rulePublishTasks/{id}`。每规则至多一个待切换任务。相同请求返回原任务，冲突返回 `CONFLICT`。
4. 复用 `pkg/lro` 的 `Prepare / Apply`。前者做只读回源、样例验证、受限草稿脚本校验和有界预编译。后者用 `task_id + step` 检查点每步准备至多 500 个对象，冻结授权、反向引用、预算和首报等待所需对象。任务参数只放候选 ID 和游标，定义和对象暂存放独立表。限制每步 10 s，耗时长的读取主动拆页。检查点绑定候选、目录代、范围水位和总对象数。重试按绑定和设备 ID 排序，范围变化后从头按成员段幂等登记，逐批核对暂存行，避免分页期间重入的设备遗漏首报等待。超出预算或无法证明完整时失败。
5. 各消费副本异步加载候选并报告编译摘要、构建版本、实际代次和租约。步骤在事务外有界等待进度，超时在下一步继续。所有仍可接收该租户的副本均通过，至少一个在线，且授权和远端版本最后复核成功，才进入 §6.2。超过 5 min 未准备好则失败，禁止通过踢掉健康副本来凑齐确认。
6. 切换事务和任务成功同提交。结果含 `release_id, version_id, effective_time, catalog_generation` 与重置计数。任务成功表示切换表已持久化，生效前状态为 `SCHEDULED`。首报等待登记按生效时刻与宽限期计算，后台消费已暂存对象生成。与首个真实观测并发时以对象头 CAS 裁决，不覆盖已有读数。未登记数量可查，超过计划时间立即补登并报警。
7. `:cancel` 只在切换事务前生效，同任务行锁裁决。`OnTerminal` 释放配额、标记候选失败或取消、登记暂存清扫。失败不能改生效区间。回滚复制历史逻辑为新发布代，重新审核权限与目标，禁止翻回旧指针。启停和托管变更也走本流程。同一规则的绑定可分次发布。整体启停时按当前逻辑摘要分组，保留各组定义和绑定修订。各组在同一任务内使用不同的 `batch_index`，任务引用序号为 0 的主发布，版本列表和发布列表可查看各组。全组复验通过后在同一目录代、同一时刻原子切换。场景动作启停额外锁定单一绑定与版本，启用须复核原发布授权。已受理的外发绝不因回滚被标记撤销。

### 6.2 多副本切换与积压输入

**负匹配也要有版本依据。** 一个漏加载新规则的副本可能直接确认一条本应命中的事件，根本不会进入写动作前的检查。规则目录采用 PG 按租户串行分配的时间界限，业务输入只在已覆盖的时间范围内求值。

- 每个租户有 `rule_catalog`，包括 `catalog_generation, scope_seq, covered_before`。冷启动先建或读目录，连没有规则的租户也要拿到空目录的边界。合并同租户并发请求，未准备好时保持消息待处理，禁止无限期缓存“不存在”。
- 每 1 s 刷新一次。在目录行短锁内核对当前代和完整性，取新上界 `H=当前时间+3s`，记录 `covered_before=max(已有上界,H)`。提交后才给已核对相同摘要的副本授予 H。只对选版时刻严格早于 H 的输入有效，另设本地单调时钟 3 s 硬过期。失联、时钟回拨、权限水位不明或租约过期均不续用旧证据。
- 发布与成员变更也锁目录行。切换点 `T=max(当前时间+100ms,covered_before,上次切换点+1ms)`。旧区间截止 T，新区间从 T 开始，目录代次加一。只改受影响的区间。新快照一次替换不可变索引、参数和计划表。旧目录从未获准判断 T 及以后的事件。切换晚于 T 才提交时，未拿到新目录的实例已停止处理该区间。
- 切换校验基代和范围水位。独立变更可在新基代上重建，严禁用旧全量副本覆盖中间变更。旧副本、刚上线和重连副本先补读变更，缺代或不支持某个组件的副本不接管对应租户。保留旧代只读快照，直至在途引用归零。
- 技术性重投先查已提交清单。首次处理积压按原业务时刻选 `[from_at,to_at)`，不用设备时间或重发时的 JetStream 时间。指令原始终态用 `finish_time`，其余设备输入用 `receive_time`，DOMAIN 用持久业务发生时刻，手动和 Webhook 用受理时刻，cron 用计划时刻。一次性等待按身份和代次。缺历史、缺区间或区间冲突，隔离并报警，禁止用最近版本兜底。
- 旧输入按旧图解释，仍要检查撤权、过期、移出和状态段。托管策略从原修订沿封口链逐代核对，全部兼容时按旧图裁决、在当前修订提交状态和信号，输入记录保留原选版。任一代停用、改权、换组或状态段不同即断开，记 `RETIRED_STATE`，不重开等待。已有动作使用固定内容，实际外发另受 §14 当前授权限制。

切换点 T 恰好落在旧副本的使用上界时，它必须先补读新代。

```mermaid
sequenceDiagram
  autonumber
  participant A as 发布者
  participant C as 规则控制面
  participant P as 规则数据库
  participant R as 求值副本
  participant M as 消息总线
  A->>C: 发布草稿与绑定修订
  C->>P: 记录候选、准备任务与审计
  C-->>A: 发布任务 ID
  R->>P: 读取候选并确认编译摘要
  C->>P: 核对基代与已授上界，写入切换点 T
  P-->>C: 提交新代与任务结果
  M-->>R: 接收时间恰为 T 的输入
  alt 副本还持有旧上界
    R->>P: 补全区间并核对代次
    P-->>R: 新旧区间及对应绑定
  else 已加载新代
    Note over R: 使用同一代的索引和计划
  end
  R->>P: 按新区间提交整个决定
  R-->>M: 逐条确认
```

### 6.3 设备范围和权限快照

`device` 是设备、部门、分组与成员关系的权威。`dom.device.device.updated`、`dom.device.group.members_changed` 的 core 广播只加速失效。每副本每 2 s 对活跃租户检查修订，按需调用 `ListRuleScopeChanges`。只有取得租户目录写租约的副本可发布成员时间线，其他副本核对权威 `scope_seq` 和目录水位后加载同一份区间。

1. 初次构建记录起始序号 S，经 `ListRuleScope` 键集分页读取对象，在尾页固定高水位 H，补齐 `(S,H]` 的事务批次。按变更前后值和行修订处理跨页变化，避免把新页中的删除、再次加入误判为原成员。新开通从完整 H 生效。单对象修复用 `BatchGetRuleScope`。
2. 增量首个请求固定 `through_seq`，完整取得下一个连续序号下全部变化才推进。静态成员直接更新，动态组按稳定元数据子集重算。只使用 [设备范围契约](p3-integration.md) 允许的字段，在线状态与固件版本不能作为动态组过滤条件。分组定义更新对相关产品重建，先暂存后一次切换。
3. 每个连续成员段分配不可复用的 `membership_segment_id`。按 `scope_seq,ordinal` 处理，同刻保留全部撤销证据，零时长段不参与匹配。同一次拉取内发现离组、禁用、重入等变化须按序拆段，不能只比较首尾。原对象集合未变也要封闭中断的段。目录锁分配统一 `effective_at`。设备的 `changed_at` 用于度量，匹配按已提交的范围生效区间。持久化成员段、`scope_seq` 和状态段失效标记。正常链路从设备变更事务提交至可见不超过 10 s。已知撤销、禁用或移出先关闭派发，实际下发按当前权威对象再核验。
4. 丢广播靠增量补齐。10 s 未确认新鲜度、页不完整、跳号或过了 device 7 天变更保留期，立即暂停依赖该范围的匹配与交付。以权威快照重建当前集合，未能重建的旧区间显式标为缺口，不把新成员关系回填给旧输入。保留受影响输入待办、告警与处置结果。`rule_catalog.scope_covered_before` 独立记录设备范围确认上界。纯平台查询、停用等不依赖设备的路径只读取数据库，不能推进该上界。过期重建在同一事务向 `rule_scope` 追加 `GAP` 区间，从旧确认上界至新切换点，所有副本读到缺口时都拒绝判定该时段内的设备输入。
5. 发布者和主动发起者的身份由短期授权结果覆盖，按 `tenant_epoch,principal_epoch,grant_epoch` 拒绝跨代复活。新鲜度不足时无法证明“不命中”，不得作为普通过滤成功。派发复验见 §14。

### 6.4 入站验证与求值

| 来源 | 入口与可触发范围 | 必须验证的证据 |
|---|---|---|
| PROPERTY / EVENT / STATUS | 按触发字段、事件标识、连接状态选择，兼顾下降沿、回落、恢复和取消 | 产品、设备、租户、载荷和时间。属性按主触发点 `sample_time`，状态核对 `epoch` 与同会话次序 |
| RAW / REPLY / DELIVERY | RAW 仅允许已授权产品和 Topic。未验证回复及送达限已授权诊断或显式无状态转发，不开放业务控制触发 | RAW 原文和解析字段各受 256 KiB 上限。解析失败只走显式原文路径。回复和送达不得推进命令成功、告警恢复或控制 |
| COMMAND | 本服务已有动作的结果投影及指令原始终态触发器 | 核对指令身份、类型、方法、对象、修订、写出判定及因果。终态触发和投影各有判重依据，见下文 |
| DOMAIN | 实例变化供场景，安全样本只供托管策略。通知结果只推进本地意图 | 核对信封、子体、发布服务、租户、修订和引用。平台对象不填设备 ID |
| 手动 / Webhook | 声明专用入口的一个绑定，单对象、强类型输入 | 以认证主体确定租户与发起者。Webhook 限已绑定 APP。调用者不能指定目标或因果字段 |
| TIMERS | `wait` 结算状态，`delay` 恢复固定分支，`cron` 启动场景或聚合 | 身份、计划时间、版本、payload 摘要、租户和当前状态。旧计时通知不得当新输入 |

**命令结果与原始终态**

按[指令服务契约](p3-integration.md)，在 [CommandRecord](../../api/proto/iot/event/v1/device_event.proto) 既有 1～21 号字段后添加 `action_id=22`、`optional bool delivery_unconfirmed=23`、`optional int64 terminal_revision=24`。command 在首次进入终态的事务中固定 `terminal_revision=revision` 与 `finish_time`。后续整行补记可提高 `revision`，必须保留两项原值。消费者分别处理两件事。

1. **已有动作对账。** 先按租户、`command_mid`、设备、动作及因果链核验受信来源。规则发出的指令须能反查已提交的动作。`rule_feedback` 仅用更大 `revision` 推进本地回执投影。同一修订异值隔离。`GetRuleCommand` 和终态后的补记只用来核对原动作、补全结果与推进原执行的回执游标，不能合成独立触发器的输入。
2. **独立触发。** 只允许 `SUCCEEDED / FAILED / TIMEOUT / EXPIRED / CANCELED`。只对 `revision == terminal_revision > 0` 的原始终态验证原事件中的 `finish_time` 和写出证据。时间必须由 command 提供、合法且不早于 `create_time`，与已知终态事实一致。按该时刻选版和选成员段，链路期限也不从迟到补记重新起算。缺任一必要字段、未终结、时间不可信或写出未确认均不触发。缺 `terminal_revision` 不能识别原终态，只保留可信的投影与缺证诊断。`revision > terminal_revision` 仅作补记，`revision < terminal_revision`、已知终态身份或时刻矛盾则隔离。
3. **业务去重。** 原终态按 `(tenant_id,command_mid)` 在 `rule_command_terminal` 登记一次，和 inbox、原始输入、全体绑定决定及本次可推进的结果投影在同一 PG 事务提交。补记、查询及未终结记录不能抢占此键。先验事件身份和原终态摘要，再查是否已有决定，同键异内容隔离。即使没有候选、全部过滤或原始证据不足，也保留该原终态的处置，不能由补记替换。缺历史区间按 §6.5 暂存，不能提前登记已决。结果投影较新、更新影响零行，都不能跳过独立的原终态检查。已知存在补记但缺原终态时报告缺口，核对原发布及消费历史。只能补投原始消息，不以高修订倒推遗漏的输入。

`delivery_unconfirmed` 必须检查存在位。缺失、为真、写出证据矛盾或仅有网络超时，一律按未知对账。显式 false 也不能证明从未写出。设备应答、已写出、确定未写出和设备实际效果要各查对应证据。超时可以是确定的指令终态，设备执行结果仍可能未知。禁止将未知经失败、默认、超时或子场景分支转为确定失败、补偿控制或再次发送。只读查证不改变此限制。

例如 09:59:59 指令进入 TIMEOUT，原修订为 7，已有明确写出证据。10:00 切换规则和设备成员段。10:00:01 的补记修订 8 先到，携带 `terminal_revision=7`。它只推进回执投影。随后原始修订 7 到达，仍按 09:59:59 的旧版和旧成员段计算一次，投影保持 8。新规则没有这次输入。外发另验现有授权与成员连续性。迟到不能复活旧段，也不能用补记推断可以再发。

**属性点的实时资格**

按[接入约定](p3-integration.md)，processor 在时间规范化和校验后，对每个实际保留的 `PropertyPoint` 写入 `optional bool rule_eligible=4`。只有信封非模拟、非报文补传，且用该点有效毫秒值计算的 `0 ≤ receive_time − sample_time ≤ 当时产品的 LateThreshold` 时才置 true。两端均包括，不用规则消费时间。阈值属于原始处理时的产品配置，重投保留原判定，禁止用当前阈值放宽。

- rule 复核来源、信封、时间关系和逐点标志，先排除模拟与整报文补传，再对其余每个点要求显式 true。旧版缺字段或 false 均无实时资格。不能由设备、用户脚本、API 或重放工具声明资格。`event_time_corrected` 仅说明信封曾修正，不能证明各点都有效。
- 实时索引只取合格触发点。主点不合格时不作恢复、取消、计数、首报或缺报续期，不推进窗口水位。主点合格但必要的辅助字段不合格时，该读取为 UNKNOWN，按[运行时](rule-runtime.md)的未知分支处理。不得从旧值、相邻字段或另一设备取替代值。冻结记录含使用过的时间与资格证据。乱序出队、恢复等待与重算继续验证原证据。
- 同一报文中温度为当前值、湿度为过期值时，只允许温度命中实时入口。需要湿度的联动不能启动。显式批准的历史无状态转发可单独选择历史字段并标出来源，不得变为 M2M、控制、通知、告警、子调用或更新状态。模拟信封连该路径也不进入。普通历史展示和降采样保持 data 原有语义。

**最新属性的证明边界**

同一设备和属性的采样时间精确到毫秒。data-writer 仅能在值字节、来源身份与同代完整正证明完全一致时保留同毫秒的既有证明。不同来源即使数值相同，或值、模型、资格和证明任一矛盾，均撤销该属性的证明。该毫秒缺证后不得由同毫秒重投或回填补签。只有严格更大的采样时间、合格的新点及完整可信的写入边界才能重新建证。丢失普通字段或两键均丢时同样先按[运行时恢复协议](rule-runtime.md)重建边界，不能假设此前没有冲突。

冻结跨设备读数须保留对应 `proof_epoch`。回退、混用旧写者或恢复来源不明的缓存后，先封闭依赖该代的派发，轮换代次。待发送、延迟、重试及物理写出前一并核实原证明代仍受信，已废弃则阻断。已经受理或交付的事实保留，未知只查原结果。禁止改读新值替换冻结证据、重作决定或重发。

**处理次序**

1. 使用 `pkg/mq` 校验标准头、`ce-type`、`ce-id`、分区、subject、租户、产品及 oneof 一致性。批处理从每条 `d.Context(ctx)` 恢复主体，缺少有效租户拒绝。`simulated=true` 立即计数并 ack，连执行记录、窗口、正式诊断与指令回执都不写。`backfill=true` 默认跳过，只有显式选择补传的无状态转发可接收，禁止触发控制、通知、告警、计时和跨场景调用。
2. 对重投和显式重放优先检查既有提交。COMMAND 同时承担结果推进，必须在快速排除前识别。载荷未知枚举按 MQ-51 跳过并计数，已知类型却缺少强制字段按永久错误处理。
3. 取覆盖 §6.2 选版时刻和成员区间的只读快照，按租户、类型、产品、设备、组、字段或 Topic 取并集，按 `binding_id + 对象` 去重。相同绑定命中多个字段只评估一次。不同绑定即使共享计划也分别应用参数、状态和配额。只读依赖变化不触发。
4. 先跑只依赖当前事件的必要条件。跨设备值按租户、已授权设备和属性合批。单台、多台均走 `pkg/latest.Reader.GetManyFields(ctx,tenantID,fieldsByDevice)`。逐设备以同槽只读 Lua 在一次调用中对值和证明分别 HMGET。`Snapshot.Proofs` 按属性取 `RuleProof`，按主节点同槽读，先以 `HSTRLEN` 限制响应，再核对当前 `@proof_epoch`、值指纹、模型、完整标记、采样时间、实时资格和 `max_age`。旧缓存、未完成回填、缺证、过期、未来值、指纹或版本不符按 UNKNOWN 并记录具体原因。网络失败按依赖故障重试。不得单读普通键、回退到更早合格点或另查历史值。
5. `Freeze` 固定本次读取、来源时间、新鲜度和权限引用，再执行 `Step`。重试 PG 冲突可对新窗口重算，仍用最初冻结的外部依赖。首命中模式遇到高优先级未知时停在该节点，复合条件保留短路。纯假只有确定不影响状态和回执时才能直接确认。

### 6.5 一次输入的提交点

| 情况 | 持久化与确认 | 发生故障时 |
|---|---|---|
| 模拟、明确排除的补传，以及不承担终态去重或回执推进的无候选和纯不可变输入过滤 | 不创建业务行。完整索引证据与版本区间覆盖输入后直接 ack | 重投按相同区间可重算。若首次未覆盖就不允许走这条路径 |
| 读取可变快照、依赖状态、命中动作、识别指令原始终态、需要推进回执或显式控制请求 | 保存决定，包含依赖可变值而得到的假、未知和被抑制结果。JetStream 用 `inbox.MarkTx`，API 用请求幂等记录。与状态、等待、分发清单和待办同一 PG 事务 | 未提交重试整个输入。提交后即使没 ack 或缓存写失败也只恢复原决定 |
| 大范围发布、cron 跨设备查询、长分支 | 先持久化完整的任务、固定入口、目标快照引用与下一步意图，后续按逻辑子项幂等推进 | 无需等待所有目标完成才 ack。父任务完成前必须核齐每个目标的处置结果 |

一次输入的所有绑定用同一租户事务。PG 事务内禁止网络调用。下面的 `MarkTx` 使用 `(consumer,mid)`，消费者名包含用途，不按命中的第一条规则提前去重。

```mermaid
sequenceDiagram
  autonumber
  participant M as 输入源
  participant E as 评估器
  participant V as Valkey
  participant P as 规则数据库
  participant W as 后台工作池
  M->>E: 输入 mid
  E->>V: 只读冻结依赖和状态快照
  E->>E: 计算全部候选及状态变更
  E->>P: 租户事务，登记 inbox
  alt 已提交
    P-->>E: 重复，无新副作用
  else 状态代或修订冲突
    P-->>E: 全部回滚，重新取权威状态
    E-->>M: 预算耗尽才请求重投
  else 首次有效决定
    E->>P: 更新状态、完整分支、等待、动作与 outbox
    P-->>E: 提交
    E->>V: 按 state_revision 投影快照
    P-->>W: 可认领已提交的待办
  end
  opt 已确认提交或重复
    E-->>M: ack
  end
```

- 事务先按租户、发布和绑定 ID 排序锁定所需区间。托管信号在锁对象前先读锁 `rule_signal_head`，切换取排他锁。再按主键排序锁受影响对象头、状态、等待、配额和信号序号行。新键唯一插入，已有键按 `state_epoch + state_revision` 条件写。切换时锁住相关绑定段并复核边界。若依赖状态得出“不变”也要核对版本，防止把并发刚建立的等待遗漏。冲突回滚包括 inbox，最多本地重算 3 次，余量不足交 MQ 重试。
- `rule_input` 已决行记录选中的版本、依赖证据摘要、处置类别和整个输出集合。每个状态转换的输出以 `(state_key,state_revision,output_ordinal)` 识别。所有已确定动作、选中分支、未满足的前驱和恢复所需值在同一事务保存。禁止提交一个成功分支后就 ack 整条输入。
- 每个正式决定单独事务，单条批量 SQL 至多 500 行，单次最多变更 4096 行，字节预算见 §11。批量读、分组与写入优化都必须返回与消息一一对应的结果。运行时发现超限先回滚，再按同一键记录可查询的整体拒绝与隔离决定，不能截掉尾部动作。提交结果未知时按同一键重查，禁止创建第二个执行。
- 范围缺代时暂停相关处理，不 ack、不登记正式 inbox、不推进状态。已在途的个别消息按原事件重试。确定需要重建或 `NumDelivered()≥3` 仍无完整范围，可另按 `(consumer,input_mid)` 在 `rule_input` 暂存 `PENDING_SCOPE`、受信信封、加密正文、摘要及原因。该记录只作恢复依据，不能视为决定。后台与重投者在恢复后争用同一输入键，首次成功者在完整决定事务中登记 inbox 并将待办改为已决，重投读到已决才可确认。已到 DLQ 的待办同样按原键核实。当前范围不替代历史。每租户暂存至多 4096 条或 64 MiB。PG 或多租户共性故障直接按 MQ-54 背压，禁用暂存吸收全流。
- Valkey 按 §8.4 做提交后投影，ack 不依赖投影成功。首次纯过滤和读取可变值后过滤分别计数。后者保留首次决定，避免重投时刚更新的读数改变处置。

### 6.6 持续时间、等待和延期

每个活动状态键保有一个 `wait_id` 和递增的正整数 `generation`。动作延迟另用独立 ID。最早仍有效的业务截止记为 C，已冻结未裁决的观测队列记为 Q，下一唤醒时刻 `D=min(head(Q).t,C)`，忽略空项。都空则撤销。更早观测改变 D，不能据此移动 C。乱序预算 L 默认 5 s，可配置 0～60 s。逻辑等待上限 7 天，`fire_time=D+L`，不超过 scheduler 的 7 天加 1 小时硬上限。若设备时钟明显超前使登记越界，先按协议修正或隔离。禁止擅自把生效时间改成现在。

每个状态代冻结 `valid_from`，取当前成员段和有效语义共同生效的起点。首次激活、新加入、重新加入或不兼容切换建立新起点，连续兼容切换保留原起点。按原始时间精度校验 `t≥valid_from`，越界观测只记 `BEFORE_STATE_EPOCH`，不建基线、不计数、不影响等待和恢复。即使缺报按平台接收时间 r 续期，也要逐点核对 `rule_eligible=true` 和 `sample_time≥valid_from`。P2 遗留等待或缓存不能证明当时的资格时冻结该键，重新授权并建立有证据的新状态段。

1. 状态、待结算观测、`rule_wait` 和 `rule_timer_intent` 随决定提交。键是 `(owner=rule,tenant_id,kind=wait 或 delay,key=wait_id)`，`version=generation`。payload 最多 4 KiB，仅含状态代、节点或执行引用及校验摘要。同代同内容，任何改期都增代。
2. 后台按租户、操作和到期顺序成批领取，单批至多 500 项。事务外调用 `ScheduleTimers / CancelTimers`，取消必传 `max_version`。登记返回 `CREATED / REPLACED / UNCHANGED` 时保存 `fire_id`。若本地代次已推进，只补旧代取消。`SUPERSEDED` 不等于新代已登记，用 `GetTimer` 对账。配额不足只延迟该租户，保留原时刻，已过期也按原时刻补登。
3. 消费 `TimerFired`，验原键、代次、时刻、摘要和状态。回写登记结果前到期时，先将通知落为待核实，后台核对 `GetTimer` 的最高版本、`fire_id,fire_time,payload_digest` 或核对已保存的原始登记回包及对应摘要。过早、版本不明、归属异常的消息不能触发动作。已被新代替换、已取消或已退役的旧通知直接确认。
4. 结算时按 `fire_time-L` 还原逻辑截止，核对所有有效样本和期间最大缺口，不能只看最后值。相同未结算时刻观测先于该时刻到期处理。若 `t≤已结算水位`，只记迟到。其他点连同原始 r 入队。出队前再取处理前序观测后仍有效或新建立的 C。若 C 存在且本批 `t=D≤C`，逐点校验 `r≤C+L`，超时只记差异，不进入同刻冲突、取消或恢复。`t>C` 留队，先结算 C 再按新截止判断。L=0 直算也做同一检查。预算覆盖有限乱序，不能证明独立 EVENTS 流已全部提交。积压、缺口和证据不全时暂停依赖完整性的处置。
5. 旧代取消与新代登记可乱序，谁先返回都不能回滚版本。到期计算与下一次唤醒、取消或输出同事务提交。超过截止 5 s 尚未结算启动对账。查到同代仍待投递就保留等待，只有 `FIRED`、同 owner、租户、kind、键、代次、原 `fire_time` 和载荷摘要全匹配时，才可补齐权威 `fire_id` 或经旧值 CAS 替换不完整的登记记录，和正常消息争同一业务代次。`payload_digest` 是原 payload 字节的 SHA-256，空载荷也取 32 字节摘要。`CANCELED`、摘要冲突或来源不全均隔离。超过 scheduler 的 24 h 结束记录保留期且无可信证据时，冻结该键人工处置，禁止凭墙钟编造到期。
6. 延迟只恢复原动作游标，不重评最新条件或重选版本。等待期间释放所有工作池槽位。延迟、后续步骤和人工重试共享最初执行期限，累计不能超过 24 h。执行前仍需重新核验权限、源对象、业务目标和截止时间。

### 6.7 长动作编排和结果回流

**分支在启动之前固定。** 为每个 fork 记录被选中的分支 ID、有序优先级、输出类型、汇合策略和截止时刻。仅把执行明确选中的分支计入汇合。排除的出口不占位，真正挂起的分支仍要等。`ALL_SUCCESS` 要求所有选中分支满足各自完成条件，`EACH` 给出逐项结果，按分支 ID 合并。空选集走显式缺省或结束，不能凭空放行后继。并行失败不撤销兄弟分支的已提交事实。

1. 取到执行行锁后，`Resume` 只推进当前游标，确定分支时先落库，后释放可运行步骤。`(execution_id,step_path)` 约束每一步唯一，路径含子图调用点和每级分支 ID。串行步骤依赖指定前驱，未获授权或无必要输出时不给默认值。纯计算不并发等待同池子任务。
2. 动作池按租户、类型与截止时间调度，短事务用 `FOR UPDATE SKIP LOCKED` 领取，递增 `lease_generation`，写 `attempt_id`。事务外做授权和必要 RPC。写回同时比较动作修订、租约代次与下游修订。旧 worker 迟到不能覆盖较新的结果。认领过期也不证明远端未处理，先查询再决定。
3. 独立保存 `accept_time`、业务结果和 `gate_satisfied_at`。只等受理的边在首次得到可信受理时放行。要求业务结果的边等明确成功。已放行的后继不会因迟到的否定回执重复执行或被删除，原动作和执行摘要按更高修订补记。确认超时记结果未知，已确认未交付才可作为确定失败。
4. 一次结果回流锁定执行和对应动作，核对来源与修订，更新分支结果、是否达成汇合和下一步意图。坏分支有独立失败出口。已走失败出口的后继不自动切换到成功出口。人工重试不得修改原路径，继续执行只恢复尚未封口的游标。

**交付矩阵**

| 动作 | 持久意图和受理点 | 完成、异常与恢复 |
|---|---|---|
| 设置属性、调用服务、发布 Topic 和 M2M | `IssueRuleCommand` 带固定 `action_id`、独立 `request_id`、目标、grant 和因果。动作可派发时持久化 `issue_time,expire_time`，异步有效期不足 10 s 则不再创建。command 提交后返回 `command_mid`，先到的 COMMAND 可按动作 ID 建立关联 | `GetRuleCommand` 仅对账。成功采用 command 的最终状态语义。按 §6.4 验证写出和结果，未知不走失败补偿或重发。同步调用仅由独立池等待 |
| 通知 | 固定 `notification_id, business_key, route_id, route_revision` 和参数，写 NOTIFY outbox。队列 PubAck 仅为传输确认 | 按 `DeliveryChanged` 和 `GetNotificationResult` 读取聚合修订。等待全目标受理或全目标送达，后者须 `GetRoute.delivery_capable`。部分、抑制、未知分别保留 |
| 告警 | `rule_alarm_signal` 与动作同事务，按 §6.8 分配序号 | `ApplySignal` 提交暂存表示受理。最终结果以 `GetSignalResult` 为准，保留静默与抑制原因 |
| SINK、外部 Webhook | `rule_dispatch` 与冻结内容同事务。`mid=action_id`。SINK PubAck 记 WAITING，sink 以 inbox 和 `rule_delivery` 接管后才算 ACCEPTED | eval 扫描 `rule_delivery` 按修订推进。确定目标满只失败该动作，业务成功看目标适配器确认。结果不明按目标幂等能力对账 |
| SUB | `rule_dispatch` 固定订阅与投影，`mid=action_id` | PubAck 且 `rule-sub-index` 完成 PG 索引后成功，消费组确认是另一层事实。未见索引先查同 ID 和缺口 |
| 调用场景 | 同库按父动作唯一创建子执行、输入和授权链。沿用固定目标版本，递增 hop | 等子执行受理或完成。子执行和父执行共享最早截止时间。恢复按父动作定位原子执行 |
| 启停场景 | 仅操作常量引用的同租户目标与绑定，已符合预期作幂等成功。否则记录预期修订并创建发布任务 | 以任务及生效点判断，目标已被人改版返回冲突。禁止替换授权、修改定义或自动启用已撤权目标 |

**脚本和投递之间的边界**

- 模板与单位转换优先由类型化节点做。脚本转换只处理裁剪后的值。先持久化转换请求和固定的后续目标，后台按 `tenant_id,rule_id,version_id,node_id,source_sha256` 合批调用 `script.BatchTransformRule`。核对输入项 ID、输出状态、schema 和字节数，分支独立处理错误。
- 脚本返回值不一定能重算出完全相同的内容。首份经校验并以动作修订 CAS 成功的结果是唯一外发内容。转换结果、摘要、下一步动作和 `rule_dispatch` 同事务。此后任何重试均不再执行转换。脚本只能生成载荷，不得返回新目的地、可信头或新的动作清单。
- `DeliveryChanged` 和 `GetNotificationResult` 的顶层 `receipt_pending` 为待证实逻辑目标数，包含可查的 ACCEPTED 和 UNKNOWN，不能与 `counts` 再加一次。`reconcile_until` 为最后实际物理发送后 72 h，尚无外发则缺省。更高修订可延长观察界，未决结果须在边界前回查权威状态。24 h 无证据记 UNKNOWN，仍可在 48 h、71 h 回查。到 72 h 清理敏感材料，已完成分支不重发。notify 只在 SEND 领取新派发许可，QUERY 对原尝试独立核权且只读。
- 通知变量和目标字段都冻结到各自意图。不同分支只共享不可变输入，禁止把一份模板结果覆写为下一分支的输入。通知默认 1 h 过期，允许 1 min～24 h。外部目标与订阅默认 1 h，均不越过总执行期限。超过目标剩余最小 TTL 时显式过期，不能为追赶积压延长原期限。

### 6.8 托管告警、信号顺序和反馈

**版本交接**

1. alarm 先提交候选策略并允许新修订的信号暂存，后台带授权及 `policy_id + revision` 调 `UpsertManagedRule`。同修订同摘要返回原绑定、版本与发布代，不同摘要拒绝。停用也写更高修订，墓碑禁止迟到的旧创建复活。托管定义从受控模板生成，用户不可从 rule 修改、复制为可执行脚本或重试受限动作。
2. 旧修订 q 和新修订 r 通过同一目录按 §6.2 切换。alarm 在准备中暂存交叉到达的信号。发布失败保留 q。切换完成后 `GetManagedRule` 返回活动修订和切换时刻，alarm 按下面的逐键交接结果决定何时放行 r。不可把所有晚到的 q 直接丢弃。
3. 兼容对象保留原计时，切换后才结算的输出带新策略修订。参数改变的对象不继承旧读数、等待或持续时长。旧状态活动或存在未确认 RAISE / CLEAR 时，保留“可能活动”事实。由新证据重新达到完整恢复条件才允许补一次 CLEAR，无活动实例由 alarm 记 `NO_ACTIVE`。移出范围、缺报、规则更新本身均不产生恢复。
4. 场景主动写告警仅引用已生效的 `SCENE` 策略和固定设备集。发布调用 `alarm.GetSignalTarget` 核实修订、范围、维度和允许动作。此类策略不再注册一条托管规则。禁止引用普通托管策略实现重复告警通知。

**跨修订交接**

- 同一个策略维护一行可分配信号的当前修订。发布预备期按对象和维度记录兼容性，冻结范围、物模型、参数和预计状态代，登记期间新增或发生变化的键。信号提交和状态更新按一致顺序先锁修订行，再锁对象与序号行。对尚在未来的切换点 T 保持 q 开放。首次达到 T 的工作或后台切换任务先取得排他锁，校验发布和范围代次，原子封闭 q 并开放 r。已持锁的 q 事务先提交，后续等待者重新读活动修订，不能再分配 q 的序号。跨越 T 但未完成交接的动作保持待办。
- 关闭时固定 q 的每键 `final_signal_seq` 和 `state_epoch`。包括已有序号、活动状态、未决信号及可能活动的键。维度按原类型顺序保存，未曾分配序号的上界为 0。利用被封闭后不可再变化的旧游标与预备清单，最后锁内只合并增量并切换清单指针。超出短事务预算时保持封闭、分批从冻结材料补全，在完整可读前 r 的信号只暂存。不能在 r 的活跃状态上反推 q 的上界。
- q 的已编号意图按原 ID、原权限处理。未编号的待复核或等待意图在切换时登记到清单。兼容时转为 r 的待核验输入，由新修订复核后只分配一次 r 的序号。非兼容项封存并要求新证据。按原待办 ID 唯一迁移，失租旧 worker 不能绕开封口。q 最后一次状态转换若已判定必须发出信号，转换与序号分配是同一事务。
- alarm 用 `ListManagedSignalFences` 固定 r、前代和清单快照读至末页。对兼容且仍获授权的键，先按上界核齐 q 的连续序号，缺失项用 `GetAlarmSignal` 原键反查。确认该前缀全部处置后才按序处理 r。例，如果只改 B，A 在切换前一秒提交 RAISE 或 CLEAR、尚未投递，A 的原信号仍要补齐。不能因 A 已在新代继承活动或正常标记而永久漏开、漏清。
- 兼容性还要求原成员段连续、授权各代相符。停用、失权、非兼容或断段不沿用旧活动位作新状态结论。保留可能活动与实例证据，由新授权下的新观测重建。旧信号按可信证据记跳过或过时。交接后才发现失权、核对不全或上界冲突时，阻断该键并报告待复核。alarm 在前一轮完成或显式隔离未决前禁止 q、r 后的普通切换，可优先强制停用。强制停用仍保留前代清单和已有义务。

**逐键交付**

令 `S=(tenant_id,policy_id,policy_revision,object,dedup_values)`，去重维度按策略中类型和顺序规范化。状态窗每对象、每绑定只允许一个固定元组，独立探头拆绑定。事件型和场景型可用策略声明的动态维度。有序号的最终信号首次进入可派发状态时，在同一事务锁住 `rule_signal_cursor`，从 1 连续分配 `signal_seq`。回滚不留缺号。等待、被抑制且尚未成形的意图不预占序号。

- `ApplySignal` 携带 S、`action_id, request_id, binding_id, version_id, signal_seq, RAISE/CLEAR, scope_revision, membership_segment_id, grant_ref`、事件证据与因果字段。平台对象不填设备范围修订或成员段。SCENE 另带场景版本与动作节点。整条信号至多 16 KiB、证据至多 4 KiB。按信号类型带测点或事件、首末样本时刻、计数、最大间隔、截止、水位和触发原因，不透传整个原始报文。相同动作的参数、对象和序号不可变。
- 乱序 `3,1,1,2` 由 alarm 先收后按序处理。`BUFFERED` 经 `GetSignalResult` 补查，重发原 `request_id` 可能只得到最初的暂存结果。alarm 从 `GetAlarmSignal` 按 S 和序号反查，返回原始信号及请求 ID，或有终态证据的 `SKIPPED` 占位。找不到、响应超时、尚不能核权均不能跳号。24 h 未补齐转人工。已决逐动作明细至少保留 30 天，未决结清后再留 30 天。序列高水位与关闭存根至少保留至修订退役且未决排空后 30 天。
- 阈值、离线和缺报默认只在进入告警态时触发一次 RAISE，恢复另发 CLEAR。可设 `repeat_after≥60s`，活动期有新的有效证据且仍满足触发才重报一次，不按停机时长循环补计。离线到期先生成待复核意图。后台调 `device.BatchGetRuleScope(include_connectivity=true)`，按 `state, epoch` 判断是否仍在同一次离线中（[统一运行时](rule-runtime.md) §7.3）。已有较新会话时不发离线信号，状态缺失、睡眠或落后时稍后重试。
- 安全样本只进入 `PLATFORM` 托管模板，绑定固定生产服务、`kind,scope`，对象为 `subject_id`。按 `window_end` 推进。认证失败、短连接抖动、证书到期与额度逼近分别验证样本和桶完整性。空洞、旧桶和不完整样本不能触发恢复。阈值与解除依据由 [告警策略](alarm.md) 冻结，规则引擎不自行推断零值。

**告警回流的连续性**

1. `dom.alarm.instance.changed` 携带每租户连续的 `alarm_change_seq`。`rule-alarm` 消费时验信封、来源、租户和事件身份，按原始报文摘要同事务写 inbox 与待处理行，提交即可 ack。重复 ID 或序号对应不同摘要立即隔离。接管记录不能因先写 inbox 而被后续处理器当作已求值。
2. 按租户只处理 `applied_seq+1`。后台在同一事务推进连续水位、按实例修订核实变化，并按 §6.5 写完整决定。即使无候选、已静默、无权限或决定明确跳过，仍要保存本项处置。先到的高修订不能让低序号被跳过。`SILENCED / INHIBITED` 的触发不联动，后续 `RESUMED` 独立触发一次。计数、回执和补记不生成新触发。
3. 首次启用前由对账任务取得权威末号，写入 `rule_alarm_progress.initial_seq` 和 `started_at`，只固定一次。界限未固定时，由告警变化触发的版本停在准备阶段，到达的变化确认后不接管。与固定界限并发而漏接的序号由下一次对账补回。界限及更早的变化不再处理。以后的启动、缺口和每 2 s 活动租户对账都经 `alarm.ListInstanceChanges` 检查，包含最后一条消息遗失、没有后续序号的情况。限 rule 的 `alarm:instanceChange:read`，1 s，传 `tenant_id,after_seq,through_seq,page_size≤256,page_token`。首次 `through_seq=0` 固定当时的上界，返回 `earliest_seq,last_seq,through_seq,changes[],next_page_token`，每页至多 1 MiB。核对 `(after_seq,through_seq]` 中的原 `DomainEvent`，按同一 ID 和序号补入待处理表，禁止再发新事件。
4. 列表保留 30 天。所需序号已淘汰或权威末号回退到已处理水位之前时，`OUT_OF_RANGE` 带两端边界，隔离提交后计数一次。停在最后可证前缀，隔离受影响租户的告警触发，不以当前实例状态猜历史。补齐后按原 `occur_time` 选版，再验证当前权限和剩余动作时限。无设备的平台对象按 §14 单独授权。

### 6.9 cron 与周期聚合

一个绑定的一个计划触发器使用独立的 `rule_cron.id` 作为 scheduler 键。修订只增，同修订冻结表达式、时区、时区数据版本、起始时刻、策略与载荷。用 `pkg/cronexpr` 做预览，五段分钟级语法，显式 IANA 时区或 UTC。非 UTC 的 `tzdb_version` 必填且必须已部署，UTC 留空。夏令时缺口跳过，重叠取首次。普通场景 `SKIP` 只补未满 60 s 的最新一次，聚合 `LATEST` 最多补 24 h 内最近一次。完整日历规则见 [调度专题](p3-scheduler.md)。

1. 发布同事务生成登记或停用意图，`start_time` 取切换点，到本地生效点后后台才用固定请求 ID 调 `UpsertCron / DisableCron`，以免同键旧计划提前终止。定义替换按同键更高修订，停用显式给 `max_revision`。旧定义迟到的到期提示必须与本地生效区间吻合。若激活时 scheduler 尚未接收定义，展示“待登记”及可能错过的区间，不能显示已触发。
2. `timer.rule.cron` 只落待核实记录。后台按键串行调 `GetCron / ListCronOccurrences`。从 PG 保存的连续序号之后查，`PUBLISHED` 校验 `cron_revision,occurrence_seq=version,occurrence_id=fire_id,fire_time`，`GAP` 记缺口与原因。每项在事务内登记唯一待办并推进连续前缀。事件先到、权威流水未完成则退避。启动、计划时间超时、跳号都触发对账，超出 30 天可查区间且无法证实时阻断并报告。
3. 普通场景再查过期、时段、当前授权和实际启停，过期只记未执行。聚合按本次计划时刻和时区换算已经关闭的 UTC 半开窗口 `[start,end)`，跨度 1 s～31 天且两端整秒。可声明数据入库宽限，推迟读取但不移动窗口。计划已到和宽限已过都不能证明数据已齐。自然日的起止分别换算，不能假设每个本地日长 24 h。
4. 固定原生效绑定、范围修订、产品、函数定义和目标设备分页。为本轮分配持久 `read_id`（UUIDv7），初次 `correction=false`。每批按单产品 1～100 个设备、一个数值路径和固定函数调 `data.QueryRuleAggregate`。带租户、绑定、版本、原 `occurrence_id`、`read_id`、`correction`、设备范围、`expected_model_version` 与 `expected_org_tree_version`。只开放 COUNT、SUM、AVG、MIN、MAX、FIRST、LAST。各批另存一个 UUIDv4 `request_id`，超时或尚未完成时按固定参数、原编号重试。
5. data 仅读与原档位对应的合格数值镜像 `iot_d*.rprop_{pid}`。同设备按 `(ts,mid)` 保留不同来源的合格点，以整轮固定的上行序号边界过滤。对每一个采样毫秒、每一个选定列，在实际提供该列的有效记录中取 `(receive_time,mid)` 最大者，再做聚合。同毫秒两条消息分别提供温度与电压，两列各算一次。同毫秒温度两笔只算一笔，COUNT 不数物理行数。这种历史裁决不能恢复实时最新值证明。
6. 按[数据服务的处理屏障](p3-data.md)，窗口起点不得早于可信下界，且须等到覆盖关窗的可信连续处理进度。data 核验 `UPLINK` 各分区、processor 各 `SCRIPT_RETRY` 池、相应 `EVENTS` 分区、data-writer 已落 TD 的完整前缀。以窗口关闭后首个符合条件的检查点固定整轮上行截点。多设备、多批次均绑定同一个 `read_id` 和截点。单独一个消费游标、某个设备的最新读数、TD 中的最大时间或经过固定时长均不能证明闭合。
7. 尚无覆盖关窗的检查点或分片未完成，`UNAVAILABLE / DATA_INGEST_PENDING` 依据 `retry_after` 持久延后，不结算，不把半页结果交给引擎。普通技术故障按原参数退避。旧写者、镜像不可补的断档、固定截点丢失、换档或模型变化导致字段、比例、单位不明，`FAILED_PRECONDITION / DATA_COVERAGE_INCOMPLETE` 记 UNKNOWN。首轮最迟到 `fire_time + 24h`，原业务期限与许可更早失效则从早。届时仍无法证明覆盖，登记缺口和未知，不从普通属性表、最新值、降采样或缩短的窗口取值。
8. 逐批核对发生 ID、`read_id`、原窗口、请求顺序及设备身份，保存每台设备的 `value,sample_count,quality,query_time`。同一轮上行截点相同，各库和设备查询时刻可以不同，不承诺 TD 跨设备事务快照。每次请求都要复核当前权限、组织树、模型和原成员的连续性。空窗即使 COUNT 返回 0，仍按 `EMPTY` 记未知。所有批次均有可验证结果后才允许结算。证据不足、缺页或覆盖不全不能触发、恢复或建立正常基线。
9. 按 `(tenant,binding,version,object,window_start,window_end,统计定义摘要)` 确定一个业务窗口。首次结算以 `result_revision=1` 原子固定结果和输出。并发查询只采用首先成功提交的结果，失败页从原始设备集继续。不同窗口的动作按计划顺序推进，落后的结果仅记差异。相同窗口重算比较规范化值、计数与质量，变更才追加修订，既有动作和状态不再触发。重算只能经下述受审的更正任务，不能成为重新发命令的捷径。

举例，10:05 的任务查 09:00 至 10:00 的平均值。如果 10:06 只看到 4 ℃，仍有对应的脚本重试未完成，则继续等待。10:10 重试完成且 TD 已写入，首次闭合检查点给出 5 ℃，第一次结算使用 5 ℃。若此前检查点已证明完整，后续合格点来自截点之外的上行，则只能走更正。原动作 ID 与内容不变。

**受审更正**

- `RecomputeRuleAggregate` 只接受已结算的原发生记录。核对规则、绑定、原对象集、模型、窗口、求值版本和结果修订。要求发起者仍持有读取全部原始对象和执行记录的权限。过期、无证据、已有同窗口在途任务或权限不足则拒绝。每租户最多两个在途更正。创建时同事务写 `rule_task`、受理结果、配额、审计及首步 outbox。
- 整轮更正用新的 `read_id`，`correction=true`，原 `occurrence_id`、对象、版本、窗口和函数不变。按 data 受理本轮后第一个合格检查点锁定整轮边界，各页独立分配新的 `request_id`，同页重试复用。以任务受理后 24 h、原计划后 30 天、授权和原始数据有效期中的最早者为截止。过期或缺页明确失败，不能静默换截点。
- 按 [ADR-0036](../adr/0036-long-running-task-framework.md) 与 `pkg/lro` 运行。`Prepare` 在事务外验权并读取一个固定批次，`Apply` 检查 `task_id,step` 后暂存本页结果、游标与下一步 outbox，单步不超过 10 s。`DATA_INGEST_PENDING` 是可等待的业务结果，保留原页和请求编号，不消耗 MQ 失败投递次数。在 [pkg/lro](../../pkg/lro/step.go) 增加 `AdvanceAt` 函数，复用内部步骤结果并携带最早调度时刻，不改变既有 `StepContext` 接口。按 `retry_after` 设置下一步骤 outbox 的 `next_attempt_at`，检查点和消息仍在同一事务写入。未指定延后时沿用原 `Advance`。禁止阻塞消费者等待关窗。
- 全部页完成后再次核权和检查原修订，先按键准备各设备差异，最后单事务发布完整结果修订。失败、取消或原修订冲突时不可见局部更正，终态钩子扣减配额并清暂存。任务返回比较数、变化数、未知数与结果引用。仅追加可审计的统计变化，不进入 `Step`、不恢复等待、不写正式动作。版本试跑和对比仍然完全离线。

### 6.10 反馈防环、时段与限流

| 防线 | 实施语义 | 反例 |
|---|---|---|
| 固定依赖图 | 发布前在租户内合并候选和所有有效调用、启停、告警和指令反馈边，深度优先查环。切换时复验图代次。动态设备交集不能排除时按相交处理 | A 调 B，B 启用 A，或场景消费同策略的告警又向其写入，均拒绝 |
| 可信因果 | 独立源 `root_mid=mid, hop=0`。每派生业务动作保留根，`causation_mid=本次输入 mid`，`hop+1`。延迟、查询、重试、消息中继不另加。窗口输出保存触发证据和导致结算的输入，沿用观测的根与最大已见 hop | COMMAND 和告警变化回流沿用动作因果。超过 8 阻断新动作并保留失败原因，不能靠重签、定时或换版本清零 |
| 运行时重复路径 | 对同租户、根、绑定和对象保存已走过的反馈路径。父子路径携带祖先，跨服务回流通过已存动作反查。一次输入中合法并行分支按各自路径保留 | 已有 `system:rule` 来源却缺因果的 COMMAND 隔离。不能把不完整的旧格式动作当独立根 |
| 生效时段 | 固定时区与日历。时段结束停止新触发、取消未成立的持续等待，已活动对象仍允许正常恢复。再次进入需有新证据 | 在非生效时段持续越限，不累计到下个营业时段 |
| 频率与冷却 | 逻辑规则每秒默认 100 次，可配 1～1000。PG 在新执行准入事务扣令牌，容量为一秒额度，按前次记账时刻和实际经过时间补充，时钟倒退不增额。按绑定 × 对象跨代冷却 0～7 天 | 重投不再扣令牌。普通业务动作受限记 `SKIPPED`，持续状态照常推进。必要恢复、清理和取消不占额、不延长冷却，仍需核权 |

频率按新执行计，动作数另受扇出、租户并发和目标配额限制。托管首次 RAISE 若被频率或冷却拦截，按活动键只保留一个待办，恢复名额时先核查条件仍活动、证据新鲜、版本有效和当前权限。已恢复的对象撤销待办，不能补发过时告警。频率变化由旧余额及新上限取小值，发布不会获得额外突发额度。

物理设备的后续上报可能没有可关联动作 ID，按新根处理。对写入同一测点又订阅该测点的场景，发布检查要求明确防抖或非零冷却，运行时再用频率、单目标预算和租户总量限制放大。设备端重复执行风险按 [command](command.md) 的协议保证披露。

### 6.11 试跑、对比、诊断与按 mid 查询

| 操作 | 可读材料 | 有意拒绝的能力 |
|---|---|---|
| 静态校验与发布预览 | 草稿、只读组件目录、已授权的 schema、引用清单与待迁移状态数量 | 无脚本执行、凭据解密、试连、调度、状态写入或动作 |
| `TestRule` | 输入样例、固定虚拟时钟、初始状态、模拟最新值和回执。可使用单独准备的草稿脚本输出样例 | 使用独立宿主。正式状态、scheduler、设备、通知、告警、订阅、下游真实查询和 egress 端口均不注入 |
| `CompareRuleVersions` | 同一份不可变样例与快照独立评估两个版本，给出首个分歧节点、分支、等待、告警及动作增减 | 无历史证据时返回 `NOT_REPRODUCIBLE`，不取今天的值作替身。历史重算只输出差异 |
| `CreateRuleDiagnostic` | 有权限的单规则、单设备和特定版本的限时采样，记录触发字段来源、条件分类、计时、选择和拒绝原因 | 不修改决定，不保存原始报文、脚本、密钥、明文收件人或完整外部响应。停用后不再采集 |

试跑由管理边界先校验身份和对象，组装一次性内存存储、配额、虚拟时钟、虚拟到期队列和记录意图的动作端口。子场景、延迟、错误出口和重试继承同一实例。每次最多 256 条外部输入、24 h 虚拟跨度。托管预演由 alarm 调 `PreviewManagedRule`，沿用同一主机并再收紧到 100 条、2 个对象、总输入 256 KiB。派生输入和结果按 [运行时预算](rule-runtime.md) 限制，超限返回明确截断点。脚本节点只读已校验的样例输出。经授权的草稿脚本单例在试跑前单独由管理面调 `script.RunDraftRuleScript`，返回的输出作为固定材料。比较两版时使用同一份样例，禁止在试跑内调用脚本池或读取线上脚本。授权审计在真实管理边界进行，试跑内没有正式业务写入或正式消息发布。

**冷柜一致性样例**

- 模板 8 ℃ 进入、5 ℃ 恢复、分别持续 300 s 和 60 s，最大间隔 90 s，演示 L=0。B 覆盖为 6 ℃ 和 4 ℃。A、B 在第 0、60、120、180、240、300 秒各上报 7 ℃。A 无动作，B 只生成一次拟 RAISE。
- 去掉 B 在 120 和 180 秒的样本，60 到 240 秒的间隔超限，原 300 秒到期不再有效。若连续版 B 在 360、420 秒各报 4 ℃，且先提交观察再结算，则在 420 秒只生成一次拟 CLEAR。
- 同一演示在第 240 秒仅修改 B 时，另设 A 已在 9 ℃ 连续等待 240 秒。A 仍在 300 秒到期。B 重开状态段，原登记即使被重复投递也无效。正式路线上相同输入标记模拟时，不出现上述任何拟动作或真实动作。

**查询顺序**

从当前授权内的 `input_mid / root_mid / execution_id` 定位短期决定和等待，展开命中绑定、有效参数来源、分支、动作、下游 ID、修订与原因。按固定规则和时间范围向 data 补查归档摘要。明显标注“等待中”“归档待核对”“归档缺口”“无采样证据”“已过保留期”，不能由排障时的试跑填补历史。执行修订、动作修订与归档记录 ID 独立展示。

### 6.12 继续、重试和补偿

| 意图 | 何时允许 | 必须保持的事实 |
|---|---|---|
| 继续未完成执行 | 进程更换、迟到回执或可恢复的依赖故障解除，服务自动从 PG 游标恢复 | 原始版本、分支选择、输入快照、已获结果、截止时间、动作 ID。禁止客户端指定任意节点跳过前驱 |
| 重试单个动作 | 调用者与原授权均有效，截止时间内，明确失败且可以安全再次交付 | 保留动作和业务键，新增尝试与人工请求记录。命令的未知结果只查询。已接管的 sink 唤醒同一 `rule_delivery`，未接管才恢复 `rule_dispatch`。通知调用 `RetryNotification` 只重试确定未受理的目标 |
| 原消息补偿 | 可证明原消息已提交、目的端未接管或能依原 ID 幂等核实，且授权仍有效 | 原消息体、`ce-id`、原语义时间和业务键。记录处置人、证据与重放序号。只在原服务证明意图并复核权限后恢复 |
| 显式重新计算 | 对固定窗口补查，或对新旧定义做离线比较 | 独立差异记录，不从历史生成第二次真实业务动作 |

普通 outbox 发布尚未确认时按原 `Nats-Msg-Id` 重试，隔离条目由责任服务核验后 `outbox.Requeue`。对已 PubAck 的原意图，禁止再次用同 ID 调 `Writer.Add`。按 [P3 共享契约](p3-contracts.md) 在租户事务创建独立 `rule_replay`，原服务单调分配 n，原 `ce-id` 不变，设置 `Iot-Replay: n` 和 `Nats-Msg-Id=<mid>-r<n>`。保留补偿审计与原始摘要，按现有业务状态和授权核准一次后才投递。同一补偿的网络重试复用 n。发现目的端已受理时只修复本地投影。SUB、SINK、NOTIFY、RULE_EXEC 或任务不可经 data-api 裸重放。

已淘汰的 SUB 只能标出缺口，不得重新发布。SINK 未知结果用 `ReconcileRuleSinkDelivery` 和 `rule:sink:reconcile` 触发从原目标只读核对，不允许客户端指定结果。

所有重试都执行防重和当前授权检查。已经不能证明原结果的非幂等目标不提供“强制再发”入口。已触发的动作不能借取消、重算或新任务 ID 擦除旧结果。

## 7. 状态机

图中状态省略 proto 公共前缀。任务自身遵守 [API-72](../standards/api-design.md) 和 [ADR-0036](../adr/0036-long-running-task-framework.md)。发布代、绑定、等待、执行与动作分别推进，不通过一个总状态推断所有结果。

### 7.1 草稿与发布代

编辑时创建新的草稿修订，已生效版本不再修改。`CHECKED` 只证明指定草稿与依赖的预检通过。

```mermaid
stateDiagram-v2
  [*] --> DRAFT
  DRAFT --> CHECKED: 编译和预检通过
  CHECKED --> DRAFT: 编辑或依赖变化
  CHECKED --> PREPARING: 固定候选与发布任务
  PREPARING --> FAILED: 校验失败或准备超时
  PREPARING --> CANCELED: 取消先获得任务锁
  PREPARING --> SCHEDULED: 提交切换点
  SCHEDULED --> ACTIVE: 生效时间到达
  ACTIVE --> RETIRED: 下一代生效
  FAILED --> [*]
  CANCELED --> [*]
  RETIRED --> [*]
```

### 7.2 绑定

绑定编辑只修改下一次发布用的参数。`SUSPENDED` 须经新授权或兼容性预检通过并重新发布。临时依赖不通只暂停处理，不声称已永久撤权。

```mermaid
stateDiagram-v2
  [*] --> DISABLED: 创建
  DISABLED --> ENABLED: 发布启用生效
  ENABLED --> ENABLED: 有效修订切换
  ENABLED --> SUSPENDED: 授权撤销或依赖不兼容
  SUSPENDED --> ENABLED: 重新授权发布
  SUSPENDED --> DISABLED: 停用
  ENABLED --> DISABLED: 停用生效
  DISABLED --> DELETED: 无活动引用且保留墓碑
  DELETED --> [*]
```

### 7.3 等待

每个等待代次独立裁决。状态节点的迟滞、持续、缺报和窗口计算另见 [运行时状态机](rule-runtime.md)。

```mermaid
stateDiagram-v2
  [*] --> PENDING: 保存登记意图
  PENDING --> REGISTERED: 记下调度回包
  PENDING --> VERIFYING: 到期提示先到
  REGISTERED --> VERIFYING: 收到提示或对账发现到期
  VERIFYING --> SETTLED: 代次与证据匹配
  VERIFYING --> BLOCKED: 未知版本或证据缺失
  BLOCKED --> VERIFYING: 对账补齐
  PENDING --> CANCELED: 撤销
  REGISTERED --> CANCELED: 到期前撤销
  VERIFYING --> CANCELED: 等待已失效
  BLOCKED --> CANCELED: 停用或封闭旧代
  SETTLED --> [*]
  CANCELED --> [*]
```

### 7.4 执行

`WAITING` 有可恢复的分支或未满足的汇合条件。按分支要求判定执行结果。存在无法确认且影响完成条件的分支时优先记 `UNKNOWN`。无未知时，至少有一个达成和一个未达成记 `PARTIAL`，全部明确跳过记 `SKIPPED`。失败分支的已授权单项重试仅改变该项的证据和执行摘要修订，已封口游标不重开。

```mermaid
stateDiagram-v2
  [*] --> QUEUED: 保存入口
  QUEUED --> RUNNING: 开始或恢复
  RUNNING --> WAITING: 存在未决分支
  WAITING --> RUNNING: 收到结果或截止
  RUNNING --> SUCCEEDED: 所有要求达成
  RUNNING --> SKIPPED: 全部明确跳过
  RUNNING --> PARTIAL: 部分达成
  RUNNING --> FAILED: 无分支达成且确定失败
  RUNNING --> UNKNOWN: 不能证明处置结果
  QUEUED --> CANCELED: 执行前被停用
  WAITING --> CANCELED: 未派发且授权失效
  UNKNOWN --> SUCCEEDED: 证据补齐
  UNKNOWN --> FAILED: 确定失败
  UNKNOWN --> PARTIAL: 逐项收敛
  FAILED --> PARTIAL: 部分失败项补证成功
  FAILED --> SUCCEEDED: 全部失败项补证成功
  PARTIAL --> SUCCEEDED: 剩余失败项补证成功
```

### 7.5 动作

下图描述一个逻辑动作。领取后若代理失联，只有确认未发或可按业务键安全核实才回到就绪态。排队时间和实际调用时长分别统计。

```mermaid
stateDiagram-v2
  [*] --> BLOCKED: 未满足前驱
  BLOCKED --> READY: 前驱条件已满足
  BLOCKED --> SKIPPED: 未选中或前驱失败
  READY --> CLAIMED: 领取租约
  CLAIMED --> READY: 确定未提交且可重试
  CLAIMED --> WAITING: 已登记等待或交给队列
  CLAIMED --> ACCEPTED: 已被下游接管
  CLAIMED --> SUCCEEDED: 已核实同步结果
  CLAIMED --> UNKNOWN: 可能已发生副作用
  CLAIMED --> FAILED: 明确拒绝
  WAITING --> ACCEPTED: 下游接管
  WAITING --> SUCCEEDED: 到期或索引完成
  WAITING --> FAILED: 明确失败
  WAITING --> UNKNOWN: 无法核实已接管
  WAITING --> CANCELED: 尚未交付且已取消
  ACCEPTED --> SUCCEEDED: 收到业务成功
  ACCEPTED --> FAILED: 收到业务失败
  ACCEPTED --> UNKNOWN: 超时无可信回执
  UNKNOWN --> SUCCEEDED: 对账证明成功
  UNKNOWN --> FAILED: 对账证明失败
  FAILED --> READY: 明确安全且授权重试
  READY --> EXPIRED: 超过截止未发送
  READY --> CANCELED: 停用或撤权
  BLOCKED --> CANCELED: 上游取消
```

无需额外业务回执的目标允许以 `ACCEPTED` 停止等待。一个已封口的游标不因摘要更正重开。等待态过期先核实下游是否接管，无法证明未发生副作用时转 `UNKNOWN`。诊断会话以结束时间、剩余额度与撤销时间判定是否可采集，只有生效到失效的单向转换。

## 8. 数据模型

### 8.1 数据归属与控制面

rule 独占 PG 库 `iot_rule`。下图只列关键列，连线表示逻辑关联。业务表统一包含 `id uuid`、`tenant_id uuid`、`created_at / updated_at timestamptz`、`created_by / updated_by text`，需要乐观并发的表另有正整数 `revision bigint`。ID、时间和主体遵循 PG-12～16，后台写 `system:rule`。无物理外键、业务触发器和服务自建平台表。

控制面分开保存模板、版本、发布关系和每一代的实际参数。

```mermaid
erDiagram
  rule_definition ||--o{ rule_version : "发布"
  rule_definition ||--o{ rule_binding : "绑定"
  rule_definition ||--o{ rule_release : "提交"
  rule_version ||--o{ rule_script : "引用"
  rule_binding ||--o{ rule_binding_revision : "修订"
  rule_binding_revision ||--o{ rule_override : "设备例外"
  rule_release ||--o{ rule_release_item : "切换"
  rule_version ||--o{ rule_release_item : "固定版本"
  rule_binding_revision ||--o{ rule_release_item : "有效参数"
  rule_grant ||--o{ rule_release_item : "执行授权"
  rule_definition {
    uuid id PK "规则 ID"
    uuid tenant_id "租户"
    text kind "类别"
    bigint revision "草稿修订"
    bytea draft "强类型草稿"
  }
  rule_version {
    uuid id PK "版本 ID"
    uuid rule_id "逻辑关联 rule_definition.id"
    bigint version_no "版本序号"
    bytea definition "不可变定义"
    bytea digest "规范化摘要"
  }
  rule_binding {
    uuid id PK "稳定绑定 ID"
    uuid rule_id "逻辑关联 rule_definition.id"
    uuid policy_id "托管来源，可空"
  }
  rule_binding_revision {
    uuid id PK "快照 ID"
    uuid binding_id "逻辑关联 rule_binding.id"
    bigint binding_revision "参数修订"
    jsonb parameters "类型化参数"
  }
  rule_release {
    uuid id PK "发布代"
    uuid task_id "逻辑关联 rule_task.id"
    bigint catalog_generation "切换代"
    timestamptz effective_at "生效时刻，可空"
  }
  rule_release_item {
    uuid id PK "区间 ID"
    uuid release_id "逻辑关联 rule_release.id"
    uuid version_id "逻辑关联 rule_version.id"
    uuid binding_revision_id "逻辑关联 rule_binding_revision.id"
    uuid grant_id "逻辑关联 rule_grant.id"
  }
```

下表的 U 为唯一键，I 为查询索引。除特别说明外均以 `tenant_id` 开头，每个逻辑引用另按 PG-34 设索引。迁移显式命名约束、检查、策略、表列中文 COMMENT，禁止用 JSON 内部字段承担唯一性或权限过滤。

| 表 | 其余关键列及约束 | 索引和一致性 |
|---|---|---|
| `rule_definition` | `display_name, draft_hash, deleted_at`。删除先停用、解除引用，墓碑禁止 ID 复用 | I `(kind,created_at,id)`、`(updated_at,id)` |
| `rule_version / rule_script` | 格式版本、编译器和组件版本、TSL 摘要。脚本源码独立 `source_cipher,key_version,source_sha256`，不占用 64 KiB 图上限 | U `(rule_id,version_no)`、`(version_id,node_id)`。草稿脚本按草稿修订暂存，发布只读不可变副本 |
| `rule_binding / rule_binding_revision / rule_override` | 选择器、启停、参数、授予来源、策略修订、设备例外和摘要 | U `(policy_id)` 限托管行，U `(binding_id,binding_revision)`、`(binding_revision_id,device_id)` |
| `rule_release / rule_release_item` | 期望前代、状态、提交摘要。明细含 `binding_id,from_at,to_at`，区间非空 | U `(binding_id,from_at)`，每绑定至多一个无上界区间。目录锁下只准追加和封闭前段，禁止中间插入 |
| `rule_reference / rule_grant` | 版本到脚本、目标、路由、策略、子版本的反查。授权含发起者、权限和原对象范围、租户、主体和共享授权三项代次、吊销时刻 | I `(resource_kind,resource_id,resource_revision)`、`(authorizer_id,tenant_epoch)`。切换前在相同图代验证 |
| `rule_catalog / rule_replica` | 租户目录、变更水位、目录写租约和 fencing 序号。每副本的加载代、摘要、观测时间及有效期限 | U `(tenant_id)` 与 U `(replica_id)`。过期写者的条件更新必须影响零行 |
| `rule_scope / rule_stage` | 设备、组及成员区间、`scope_seq,membership_segment_id`、前后值、变更和生效时间。暂存发布候选的首报设备与初始化状态 | U `(device_id,scope_kind,scope_id,from_at)`、`(release_id,binding_id,object_id)`。范围用非空类型化 ID |
| `rule_task / rule_request / rule_webhook_input` | `pkg/lro.Migration` 生成任务表。请求摘要、原响应引用和失效时间。Webhook 另保留业务事件与执行映射 | U `(method,request_id)` 24 h，U `(app_id,rule_id,source_event_id)` 至少 7 天。先验调用者再回放 |

### 8.2 求值与恢复

状态和等待有自己的生命周期，等待不占执行工作池。分支步骤在同一执行下分别推进。

```mermaid
erDiagram
  rule_binding ||--o{ rule_state_head : "按对象定位"
  rule_state_head ||--o{ rule_state : "状态段"
  rule_state |o--o{ rule_wait : "状态等待"
  rule_wait ||--o{ rule_timer_intent : "登记和取消"
  rule_input ||--o{ rule_execution : "完整分发清单"
  rule_execution ||--o{ rule_branch : "选中路径"
  rule_execution ||--o{ rule_action : "每个动作"
  rule_action |o--o{ rule_wait : "延迟"
  rule_action ||--o| rule_dispatch : "转发或订阅"
  rule_action ||--o| rule_alarm_signal : "信号"
  rule_action ||--o| rule_notification : "通知"
  rule_action ||--o{ rule_execution_log : "结果和尝试"
  rule_input {
    uuid id PK "输入记录"
    text consumer "输入用途"
    uuid input_mid "来源 ID"
    bigint catalog_generation "匹配代"
    bytea decision_digest "分发摘要"
  }
  rule_state {
    uuid id PK "检查点"
    uuid state_epoch "状态代"
    bigint state_revision "提交修订"
    bytea snapshot "状态与乱序队列"
  }
  rule_wait {
    uuid id PK "等待键"
    text kind "状态或延迟"
    bigint generation "登记版本"
    timestamptz fire_at "计划唤醒"
  }
  rule_execution {
    uuid id PK "执行 ID"
    uuid input_id "逻辑关联 rule_input.id"
    uuid binding_id "逻辑关联 rule_binding.id"
    uuid version_id "逻辑关联 rule_version.id"
    timestamptz deadline_at "总截止时间"
  }
  rule_action {
    uuid id PK "动作 ID"
    uuid execution_id "逻辑关联 rule_execution.id"
    text step_path "稳定节点路径"
    uuid request_id "业务 RPC 请求 ID"
    text status "动作状态"
  }
```

| 表 | 列与约束 | 键和并发条件 |
|---|---|---|
| `rule_input` | 输入、根和直因 ID、hop、接收时刻、对象、匹配代、候选列表和决定摘要。正式读取需要的依赖另存按字段裁剪的 `frame_cipher,key_version` | U `(consumer,input_mid)`，I `(root_mid,created_at,id)`，待补全用 `(next_attempt_at,id)` 部分索引。跨租户消息 ID 冲突按安全事件处理，不能读出他租户内容 |
| `rule_state_head / rule_state` | 业务对象、节点、有效语义、当前代及 `valid_from`。检查点含有序证据、逻辑水位、业务时钟、唤醒请求、源版本、状态摘要 | U `(binding_id,object_type,object_id,node_id)`、`(head_id,state_epoch)`，CAS 比较 `state_revision` 和摘要。历史段只读。`resumed_at` 是跨越缺口后的新起点，没有跨越时为空，见 §10.5 |
| `rule_wait / rule_timer_intent` | 状态 ID、动作 ID 恰有一个，`generation,fire_id,status,logical_due_at,payload_digest`。登记与取消存不同操作。结算意图另存首次结算固定的 `source_cut,source_raw_cut,source_log_cut`，见 §10.2 | 活动等待按归属部分唯一，U `(wait_id,generation,operation)`，I `(next_attempt_at,id)` 限待办。已用最高版本不能回绕 |
| `rule_execution / rule_branch` | 固定的 `release_id,binding_revision,scope_revision,object,grant_id`、命中路径、已选分支、截止和输出。运行游标按修订 CAS | U `(input_id,binding_id,object_id,output_ordinal)`，状态输出另 U `(state_id,state_revision,output_ordinal)`。分支 U `(execution_id,branch_path)`。I `(rule_id,created_at,id)` |
| `rule_action_scope` | 原授权凭据清单，包含 `role,binding_id,binding_revision,selector_id,device_id,membership_segment_id`，跨设备和父调用上下文逐项保留 | U `(action_id,role,binding_id,selector_id,device_id)`。原成员段和清单摘要不可变。按获授权的恢复和对账义务保留 |
| `rule_action` | 业务类型、固定目标、源与目标成员段和内容摘要、受理与业务结果、业务门槛、授权引用、过期、租约代次、下次领取时刻及最近修订 | U `(execution_id,step_path)`，I `(type,next_attempt_at,id)` 限可领取项、`(lease_until,id)` 限已认领项。按租户小批领取 |
| `rule_guard / rule_feedback` | 频率数值与记账时刻、对象冷却截止、反馈路径和来源最新修订 | U `(kind,owner_id,object_id)`，规则级额度用规则 ID 作对象。U `(source_kind,source_id)` 推进回执。根路径以 `(root_mid,binding_id,object_id,path_digest)` 去重 |
| `rule_command_terminal` | `command_mid,input_mid,terminal_revision,finish_time`、状态、写出证据、原始摘要、处置及决定引用。登记首终态，补记只更新 `rule_feedback` | U `(command_mid)`，I `(created_at,id)`。与命令事件技术去重、整行修订投影独立，所有绑定共享同一判定。保留至少 30 天，未结引用延长 |
| `rule_signal_cursor / rule_alarm_signal` | S 的各字段、规范元组、序号、高水位、请求和结果，标记已证实的取消 | U `(policy_id,policy_revision,object_type,object_id,tuple_digest)` 并核对原维度以拒绝摘要冲突，U `(cursor_id,signal_seq)`、`(action_id)` |
| `rule_signal_head / rule_signal_fence` | 当前可分配修订、封闭代次和交接清单状态。按对象维度记录上界、兼容性、状态代、原授权、成员段和待办交接 | U `(policy_id)`、`(policy_id,revision,object_type,object_id,tuple_digest)`，核对原元组。原待办迁移 ID 仅能登记一次，随关闭游标回收 |
| `rule_alarm_progress / rule_alarm_change` | 启动界限、连续处理前缀、权威水位、补齐租约和下一次检查时间。缓冲原始 `DomainEvent`、摘要、序号和处置 | U `(tenant_id)`、U `(alarm_change_seq)`、U `(event_id)`。按租户序号扫描未决，已处置保留 ID、摘要和结论 30 天 |
| `rule_notification / rule_dispatch / rule_replay` | 通知正文摘要、路由修订、原 outbox ID、业务与回证状态。SINK 和 SUB 待办字段见 [转发设计](rule-sink.md)。补偿存原消息与处置证据 | U `(notification_id)`、`(action_id)`、`(original_mid,replay_no)`。已消费的补偿不可再次领取 |
| `rule_archive_pending` | `id=record_id`、规则、执行、执行修订、`record_time`、原 subject、传输头、原始 protobuf、`wire_digest`、字节数、首次与最近 PubAck 时刻、核对次数、下次核对、补偿序号与租约代次 | U `(execution_id,execution_revision)`，I `(status,next_check_at,rule_id,record_time,id)` 与 `(rule_id,record_time,id)`。按租户、规则和 UTC 日领批。独立于 outbox 清理，核销过的修订由原执行存根约束 |
| `rule_archive_gap` | 缺口或冲突的原归档键、执行与修订、期望摘要、原因、时间范围、核对证据、审计 ID 与后续修复证据 | U `(record_id)`，I `(rule_id,record_time,id)`。明确处置前不删。后续修复追加原 ID 与查证时刻，不覆写原结论 |
| `rule_aggregate_read / rule_aggregate_batch` | 发生 ID、原范围、窗口、期望修订、`read_id,correction,task_id`、截止和可见结果修订。逐批冻结 `request_id`、有序设备、请求摘要、页状态、下次读取和暂存结果 | U `(read_id)`、U `(read_id,batch_no)`、U `(request_id)`。同业务窗口单轮在途。I `(status,next_attempt_at,id)`。独立的完成标记发布整轮，读取不能穿透未发布的页 |
| `rule_cron / rule_occurrence / rule_aggregate_result` | 计划键、修订与连续游标。到期提示与权威流水分开存。业务窗口及各设备结果、质量、样本数、摘要、版本 | U `(binding_id,trigger_id)`、`(cron_id,occurrence_seq)`，非空发生 ID 唯一。结果 U `(binding_id,version_id,object_id,window_start,window_end,query_digest,result_revision)` |
| `rule_diagnostic / rule_diagnostic_event / rule_execution_log` | 诊断会话含对象范围、失效时间、剩余条数和字节。后两者分别是经过脱敏的诊断样本及业务尝试、结果修订流水 | 会话按 `(binding_id,device_id,expires_at)` 查。流水按 `(diagnostic_id,created_at,id)` 或 `(execution_id,created_at,id)` 查，独立于活跃状态 |
| `rule_quota / rule_inspection` | 租户各类预算、已用数。平台租户只存固定巡检日期、租约和断点 | U `(quota_type)`、`(scheduled_date)`。配额按 PG-46 条件更新，巡检按日去重 |
| `rule_source_progress` | 只属于平台保留租户。物理流的创建时间、核对时间、连续完成位置、乱序区间、缺口范围与影响时段、影响整个分区的界限 `partition_gap_end`、本版本最近写入时刻 `scoped_at`，用法见 §10.2、§10.5 | U `(stream_name,durable)`，更新前锁行 |
| `rule_device_gap` | 设备的界限 `gap_end` 与最近一次原因，不含上报内容，用法见 §10.5 | U `(tenant_id,device_id)`，只在新界限更晚时更新 |
| `telemetry_reader / telemetry_member` | 遥测日志的读者位置与分区归属、在线副本。由 `pkg/mq/telemetry/journal` 定义，基础设施表，不启用 RLS（PG-21），只含标识，不含业务内容。只授权 `rule_app` 按列读写 | 键均不含 `tenant_id`。U `(source_epoch,reader,log_partition)`。位置按归属版本条件更新 |

### 8.3 租户访问、保留与维护

- `rule_app` 和各组 `rule_sink_<组>` 为独立登录角色。租户表及子分区启用并强制 RLS，`USING` 和 `WITH CHECK` 均验证 `current_setting('app.tenant_id')::uuid`，所有查询显式带租户。用 `pkg/db` 的事务入口，服务主体按核验后的租户进入 `db.WithTenant`。禁止 `SELECT *` 和隐式全列返回。
- `rule_sink_app` 为无登录权限组，按 `session_user` 和清单再限制组。仅开放 [sink](rule-sink.md) 指定列。`mq_inbox` 以额外 Go 迁移启用策略，eval 可正常登记和清理，sink 只可 `SELECT` 及 `INSERT(consumer,mid)`，须同时证明该消息对应本租户和本组的 `rule_dispatch`，消费者为本组接管或已完成确认。不得直接读凭据、其他执行或 `mq_outbox`。
- `rule_platform` 只提供 PG-28 登记的租户发现、长任务清理、密钥巡检和固定孤儿检查。发现活跃租户时分页读取 `rule_catalog.tenant_id`，后续逐租户查待办与写状态。任务和密钥表沿用 `pkg/lro / pkg/dekstore` 只读清单。每次平台任务记录起止、范围、计数及失败，长期扫描按租约周期汇总。实际处置回到租户事务。
- `timer.rule.orphan_check` 每日 UTC 02:00 由 scheduler 固定系统计划发送。验证平台租户、owner、键 `orphan_check`、UTC 日版本、分钟和空载荷，只登记当天巡检。启动和每小时补核，漏日合并一次。核对所有逻辑关联、悬空授权、状态与唤醒、分发清单和实际目标数量，列出孤儿供处置，不自动删除。
- `rule_migrator` 仅在迁移和分区作业直连。高频流水 `rule_execution_log, rule_diagnostic_event` 按 UTC 月做 RANGE 分区，PK `(id,created_at)`，查询必须带时间范围。`migrate up` 末尾和每日 `migrate partitions` 执行 `Partman.Maintain`，预建未来 3 月，没有 DEFAULT 分区。幂等主表和可修改待办不依赖分区内唯一性。

| 数据 | 保留与回收 |
|---|---|
| 版本、绑定、成员区间、引用和授权 | 至少覆盖最近 30 天及所有未决输入、动作、等待和补偿。被引用的版本不清除。400 天历史摘要需要的规则归属、设备范围与权限分类保留可验证索引，无法授权则拒绝 |
| 状态与待办 | 活动态、未确认结果及对应恢复证据不按日历删除。退役后超过重放期、无引用再分批回收，窗口关闭保留代次墓碑。不得保存完整设备时序 |
| 输入、执行与动作 | 日常决定和动作热查询至少 24 h，带回证或对账的至少 7 天，未决与告警信号按更长约束。敏感载荷在无需恢复时先清除。保留 30 天轻量结果存根，至少含原 ID、摘要、修订、状态和归档引用。关联已发 outbox 尚未完成 §10.4 清理时延长核销存根保留 |
| 设备缺口 | `rule_device_gap` 在界限过去 30 天后分批删除，理由见 §10.5 |
| 周期聚合 | 计划发生记录和结果保留至少 30 天。未决及仍被引用的轮次、批次、授权与检查点保留至处置完成。等待截止见 §6.9 |
| 执行归档 | `rule_archive_pending` 至 MATCH 才释放内容。满 30 天仍未核销须按 §10.4 显式审计 GAP 后才能释放。冲突未决继续保留。缺口记录至少覆盖归档可查询期 400 天 |
| 基础设施 | `mq_inbox` 至少 30 天，`mq_outbox` 已发布 7 天，未发和被隔离记录不自动删除。独立清理进度必须快于新增量。任务按 `pkg/lro` 规则。`telemetry_reader` 不删除，`telemetry_member` 离线 1 小时后删除 |
| 解释和审计 | 诊断样本默认保存 24 h，过期立即不可读并按小批清除。尝试流水保存 30 天，按月清理只删除上界已过期且无未决引用的分区。业务审计在 iam 至少 180 天，执行摘要在 data 的 `iot_ops` 保留 400 天 |

### 8.4 Valkey 键和缓存故障

| 键 | 权限和过期 | 一致性 |
|---|---|---|
| `iot:rs:<tenant32>:{<binding32>.<object32>}:<objectType>:<node>:<epoch>` | eval 读写，完整快照 TTL 24 h，ID 去连字符 | 提交后用固定 Lua 对单键比较 19 位补零的 `state_revision`，允许按完整值跳版，不接受回退 |
| `iot:dp:<tenant32>:{<device32>}` 和 `iot:dp-proof:<tenant32>:{<device32>}` | 均只读。普通键保持 30 天，证明随值生命周期维护。写入、淘汰和权威回填归 data-writer | 两键以同一设备 ID 分槽，`pkg/latest` 用 `EVALSHA_RO / EVAL_RO` 原子读取同字段值、完整标记和证明。rule 不续期、不回写，不认为单键命中足以取值 |
| `iot:rl:rule:<tenant32>:<用途>:<主体>` | 读写，限流恢复时过期 | 复用 `pkg/ratelimit` 保护 Webhook、控制面、试跑等，故障关闭高成本入口。业务频率在 PG 扣减 |
| `iot:rs:ticket:*` | 仅订阅接入，含租户，定位票据 30 s | 单次使用以 PG 条件更新裁决，参见 [托管订阅](rule-sink.md) |

同修订不同摘要、缓存缺失、被逐出、旧代或解码失败都从 PG 回源。先比较权威摘要再修复，禁止只因 Valkey 版本较大便覆盖 PG。持续不可用时对状态键按租户限流并使用 PG 读写，超过预算暂停消费。已知部分缓存丢失不推导设备恢复。单键最多 128 条未决观测、完整状态 64 KiB，超限保留最后有效状态与活动标记，置 `BLOCKED`、撤销旧唤醒、报告证据缺口，须通过修订并重新授权建窗。

## 9. API

### 9.1 北向资源

`iot.rule.v1.RuleService` 由 apigw 显式转码。路径相对 `/api/v1`。下表以 `R=rules/{rule_id}`、`B=R/bindings/{binding_id}`、`V=R/versions/{version_id}`、`E=ruleExecutions/{execution_id}`、`A=E/actions/{action_id}`、`T=rulePublishTasks/{task_id}` 表示完整资源名。各名称字段为 `name`，资源引用用完整资源名和 `resource_reference`。标准创建用 POST 集合，读用 GET，修改用 PATCH，删除用 DELETE。自定义写操作用 POST 和 `body:"*"`。表中按同一顺序列出各方法权限后缀。

| RPC 与资源 | 关键输入和返回 | 权限 |
|---|---|---|
| `CreateRule / GetRule / ListRules / UpdateRule / DeleteRule`，`rules` 与 R | 名称、类别、描述、草稿定义、脚本引用。返回 etag、活动发布、托管来源和最近诊断。删除前需停用且无活动引用 | `rule:rule:` 配 `create/read/read/update/delete` |
| `CreateRuleBinding / GetRuleBinding / ListRuleBindings / UpdateRuleBinding / DeleteRuleBinding`，`R/bindings` 与 B | 作用对象、范围、参数、设备覆盖、首报策略。区分编辑修订和生效修订。删除已启用绑定须先停用 | `rule:binding:` 配 `create/read/read/update/delete` |
| `GetRuleVersion / ListRuleVersions`，V 与 `R/versions` | 返回逻辑摘要、固定依赖、格式和可见字段。脚本内容单独按编辑权限控制 | `rule:version:read` |
| `ListRuleComponents`，`ruleComponents` | 按版本与授权裁剪的组件目录。含输入输出、单位、兼容性、出口、必需权限、成本、状态性、试跑和云边支持 | `rule:component:read` |
| `ValidateRule / PreviewRule`，POST `R:validate / R:preview` | 读取指定草稿修订、作用范围与候选。返回诊断、预检摘要和影响分类 | `rule:rule:validate / rule:rule:preview` |
| `TestRule / CompareRuleVersions`，POST `R:test / R:compareVersions` | 版本或可见草稿、初始值、样例序列和模拟回执。返回脱敏决定与分歧 | `rule:rule:test / rule:rule:compareVersions` |
| `RecomputeRuleAggregate`，POST `R:recomputeAggregate` | 原 `binding_id,occurrence_id`、期望结果修订和理由。返回 `ruleRecomputeTasks/{task_id}`。禁止传窗口、SQL、目标、读取截点或动作 | `rule:rule:recomputeAggregate`，另核原数据读取范围与执行读权 |
| `GetRuleRecomputeTask / ListRuleRecomputeTasks / CancelRuleRecomputeTask`，`ruleRecomputeTasks/{task_id}`、集合及 POST `ruleRecomputeTasks/{task_id}:cancel` | API-72 任务、进度、结果计数、错误与时间。仅直接发起人，读或取消均重核。已发布修订不能撤回 | `rule:recomputeTask:read / rule:recomputeTask:cancel` |
| `ListRuleRecomputeDifferences`，GET `ruleRecomputeTasks/{task_id}/differences` | 仅已完成任务，按设备游标分页返回原统计值、新值、计数、质量和修订。本人及全范围授权仍有效时可查，未授权不能借结果计数推断成员 | `rule:recomputeTask:read` 并复核统计源和执行读权 |
| `TestRuleScript`，POST `R:testScript` | 仅自带草稿节点源码和一条已裁剪样例。独立调用脚本池准备样例，不能访问线上脚本或正式动作 | `rule:rule:testScript` 加草稿编辑权 |
| `PublishRule / RollbackRule`，POST `R:publish / R:rollback` | etag、绑定修订、预览摘要、理由，回滚另给历史版本。返回 T | `rule:rule:publish / rule:rule:rollback` |
| `EnableRule / DisableRule`，POST `R:enable / R:disable` | etag、指定的绑定集合或全部、理由。返回 T。启用重核授权，停用先阻断尚未取得许可的新派发 | `rule:rule:enable / rule:rule:disable` |
| `GetRulePublishTask / ListRulePublishTasks / CancelRulePublishTask`，T、`rulePublishTasks` 和 POST `T:cancel` | API-72 任务、进度、结果、失败和发布时间。查询与取消均限直接发起的 USER 本人并复核权限。ALL 无代查权。托管任务只在内部可查，见 [ADR-0052](../adr/0052-p3-access-and-isolation.md) | `rule:publishTask:read / rule:publishTask:cancel` |
| `GetRuleRelease / ListRuleReleases`，`R/releases/{id}` 与集合 | 期望发布与实际切换、未登记等待数、SLO 内副本覆盖数、失败原因。普通用户不返回实例名 | `rule:release:read` |
| `RunRule / TriggerRuleWebhook`，POST `R:run / R:triggerWebhook` | 单个可执行入口和输入，手动返回 E，Webhook 只返 `execution_id`。受理后后台继续 | `rule:rule:run / rule:rule:triggerWebhook` |
| `GetRuleExecution / ListRuleExecutions`，E 与 `ruleExecutions` | 规则、绑定、时间窗、输入或根 ID、状态。可展开选中路径和当前决定 | `rule:execution:read` |
| `GetRuleAction / ListRuleActions / ListRuleWaits`，A、`E/actions`、`B/waits` | 单步处置和尝试摘要，按对象、输入和等待代次查待登记或已结算证据 | `rule:execution:read` |
| `ListRuleExecutionRecords`，`R/executionRecords` | 经服务授权调 data 查询归档，指定规则、开始和结束时间。独立修订可查。同权限附可见缺口与待核对提示，不能据空页核销 | `rule:execution:read` |
| `RetryRuleAction`，POST `A:retry` | etag、理由、请求 ID。返回已恢复的原动作，禁止客户端传入新参数或指定节点 | `rule:action:retry` 加原动作权限 |
| `CreateRuleDiagnostic / GetRuleDiagnostic / ListRuleDiagnostics / DeleteRuleDiagnostic`，`R/diagnostics` 与子资源 | 单设备和版本、时限与上限。按授权查询脱敏轨迹，删除即撤销并清扫 | `rule:diagnostic:` 配 `create/read/read/delete` |

### 9.2 输入、幂等和主体

- 遵守 [API 规范](../standards/api-design.md) API-10～22、80～83、100～124。资源名末段 UUIDv7，时间用 `Timestamp`，持续时长用 `Duration`，枚举零值不可用。每个 RPC 声明 `auth`，所有变更加 `audit:true`，涉及输入证据的试跑、对比和读取敏感字段另记访问审计。业务方法不匿名。规则编辑和纯试跑限 USER，发布、回滚、启停、人工重试、聚合更正和持久授权限直接租户 USER 且 `DATA_SCOPE_ALL`。APP 仅能签名触发指定 Webhook，或按 [订阅协议](rule-sink.md) 使用授权消费组。
- 草稿显示名 1～128 字符、描述至多 1024 字符。每次变更至多 100 个绑定，单绑定最多 500 个显式设备、500 个设备级覆盖或 32 个组引用。产品和组以选择器表示，不逐设备展开整个定义。托管模板另按策略的较小限制。脚本节点引用独立资源，源码作为编辑请求中的输入字段提交，每份 1 B～128 KiB，不在 List 或审计中返回。正文与包含脚本的整请求上限分别按契约和网关更小者。
- `update_mask` 只允许编辑字段，整图和覆盖集合整体替换，禁止写活动版本、租户、授权或结果。遵循 API-113 的局部更新与零值校验，用 etag 和条件 UPDATE 处理并发。启停、发布、回滚和重试要求当前 etag。已提交版本不可 PATCH。
- 管理列表默认 20 条，最大 500 条，`skip≤10000`。执行和流水只用游标，默认 50、最大 100 条。白名单过滤含名称、类别、创建时间、状态、绑定及输入 ID，按具体资源限定。排序只开放有索引的创建时间与 ID。游标绑定租户、查询摘要、权限水位和末项，过期或变更报 `INVALID_ARGUMENT`。data 归档每次最多 31 天、可查 400 天内，不用输入 ID 的时间前缀推算记录时刻。
- 对创建、批量、有副作用的自定义方法定义可选 UUIDv4 `request_id`，服务间重试有副作用的方法必须传，P2 一次性定时器两方法沿用既有例外。请求去重 `(tenant_id,method,request_id)` 保留 24 h。先验身份和对象，同摘要回放首次非敏感响应，摘要不同报 `INVALID_ARGUMENT`，处理中 `CONFLICT`。敏感响应只保存已消费标记，重复返回 `CONFLICT` 和 `completed_not_replayable`。读取类批量请求的授权复核始终查当前状态，不能回放过期许可。REST 的 `Idempotency-Key` 由 apigw 独立处理。结果未知先查已有资源。
- Webhook 仅 POST `/api/v1/{name=rules/*}:triggerWebhook`，apigw 按 [签名契约](p3-integration.md) 校验 AK/SK、时间、nonce、IP 和速率，签名覆盖路径与正文。绑定恰有一个入口和 APP 白名单。`source_event_id` 必填 UUIDv4，`input_json` 为 1 B～64 KiB、深度至多 16 的 UTF-8 对象，拒绝重复键、未声明字段、覆盖可信身份和动态选目标。按 `tenant_id,app_id,rule_id,source_event_id` 和原始业务摘要去重至少 7 天。同键换内容报 `INVALID_ARGUMENT`，重签时 nonce 必须变化，重复不得因规则改版启动第二次执行。
- 每次试跑材料合计至多 1 MiB，每版最多 4096 个派生唤醒和回执、32768 次节点执行、4096 个拟动作，返回合计 1 MiB，标出不完整的对比。诊断最长 10 min，最多 1000 条且总计不超过 1 MiB，单租户同时最多 5 个，先到即停。不得依靠原授权绕过当前对象检查。

### 9.3 内部方法

`iot.rule.v1.InternalService` 统一 `internal:true`、仅允许 SERVICE、无 HTTP 映射。下表字段均额外携带 `tenant_id`，写入与批量请求按 §9.2。调用方、权限码、签发 kid 与租户作用域缺一即拒绝。可在 worker 同步等待另一服务时发起的只读核验必须使用独立入站额度，不等待原 RPC 返回。

| RPC | 调用方与权限 | 输入、结果与时限 |
|---|---|---|
| `UpsertManagedRule` | alarm，`rule:managedRule:upsert` | `policy_id,revision,spec,grant_ref,request_id`。规范正文至多 256 KiB，显式设备及设备覆盖各至多 500。spec 是受控模板、范围、时间、参数、覆盖和去重维度，不接受任意动作。返回绑定、版本、发布及状态。3 s |
| `DisableManagedRule` | alarm，`rule:managedRule:disable` | `policy_id,revision,grant_ref,request_id`。更高修订关闭托管输入。3 s |
| `GetManagedRule` | alarm，`rule:managedRule:read` | `policy_id,revision?`，与前两项统一返回 `binding_id,version_id,release_id,state,expected_revision,active_revision,effective_time`，尚未生成者缺省。1 s |
| `PreviewManagedRule` | alarm，`rule:managedRule:preview` | `policy_id,spec,grant_ref,samples,simulation_inputs`。校验原用户和对象后按 §6.11 纯试跑，最多 1 MiB、256 样例、24 h。返回脱敏轨迹与差异，合计至多 1 MiB，受 §9.2 运算上限。5 s |
| `ListManagedSignalFences` | alarm，`rule:managedRule:read` | `policy_id,revision=r,page_size≤500,page_token`。固定前代与已封闭清单，返回 `previous_revision,items[],next_page_token`。每项含 `object,dedup_values,compatible,state_epoch,final_signal_seq`。非窗口可无状态代。清单未封闭报未就绪，末页空令牌才算完整。1 s |
| `CheckManagedObjects` | alarm，`rule:managedRule:checkObjects` | `policy_id,revision,device_ids[1..500]` 唯一，可选同序 `action_ids`，SCENE 和实际处置复核必填。逐项返回 `in_scope,scope_revision,membership_segment_id,authorized`。带动作时另验原意图、原授权和来源、目标及上游依赖的成员段连续性。未知返回不可用，不当移出。1 s |
| `GetAlarmSignal` | alarm，`rule:alarmSignal:read` | `policy_id,policy_revision,object,dedup_values,signal_seq`，返回已核对当前资格的原动作、原请求 ID 与信号，或可证实的占位。1 s |
| `ResolveRuleScript` | script 专池，`rule:ruleScript:resolve` | `rule_id,version_id,node_id,source_sha256`，摘要为 64 位小写十六进制字符串。全匹配才返回不可变源码和摘要，禁止草稿回源。1 s |
| `AuthorizeCommandDispatch` | command，`rule:commandDispatch:authorize` | `action_id,device_id,version_id,request_hash`，返回 `allowed,grant,tenant_epoch,valid_until`。确认已提交且可执行的原意图，含离线重投，不发第二次指令。1 s |
| `CheckNotificationAuthorization` | notify，`rule:notification:check` | `notification_id,action_id,route_id,route_revision,request_digest`，匹配才返回 `authorized,valid_until`，租约至多 5 s。1 s |
| `AuthorizeSinkAttempt` | 所属 `rule-sink-<组>`，`rule:sink:authorizeAttempt` | `group,delivery_id` 或 `test_id`、租约代、尝试及请求 ID。原子消费一次机会，逐次审计。2 s RPC 预算，材料从强复核起至多 1 s 有效。禁止重放秘密 |

通知摘要以 [notify 约定](notify.md) 规范化请求，排除传输 mid，保留其余业务字段、排序变量和精确时刻，拒绝未知字段。命令摘要按 [command 配套改造](p3-integration.md) 绑定目标、类型、实参、版本与因果。摘要只用于比较，不能单独充当授权凭据。

### 9.4 错误与诊断

服务使用 `pkg/errorx`，新 reason 在 `api/proto/iot/rule/v1/errors.proto` 声明，域为 `rule.iot`。错误体使用通用 `code,reason,message,requestId,details`。字段错误填 `field.<path>`，附带可见节点与相关版本，禁止携带未脱敏值。下表为需要客户端分支处理的稳定结果。

| gRPC code | reason | 处理 |
|---|---|---|
| `INVALID_ARGUMENT` | `RULE_DEFINITION_INVALID / RULE_CYCLE / RULE_BUDGET_EXCEEDED` | 修正图、依赖、超界参数或展开上限，返回节点路径 |
| `NOT_FOUND` | `RULE_NOT_FOUND / RULE_EXECUTION_NOT_FOUND / RULE_ACTION_NOT_FOUND` | 对象不可见、已清理或不存在统一处理 |
| `ABORTED` | `CONFLICT` | 重新读取 etag、任务或原结果，不自动覆盖其他编辑者 |
| `FAILED_PRECONDITION` | `RULE_REFERENCE_IN_USE / RULE_MANAGED / RULE_SCOPE_INCOMPLETE / RULE_RETRY_UNSAFE` | 解除引用、转策略入口、补齐范围或先查证结果 |
| `PERMISSION_DENIED` | `PERMISSION_DENIED` | 主体或方法不符，记录受控安全日志 |
| `RESOURCE_EXHAUSTED` | `QUOTA_EXCEEDED / RATE_LIMITED` | 说明预算类别与可重试时间，不披露其他租户使用量 |
| `UNAVAILABLE` | `UNAVAILABLE` | 仅在确定没有提交业务结果时允许原请求重试。提交不明确先查询 |

`UNKNOWN`、`BLOCKED`、`STALE`、`SKIPPED` 等已记录的业务结果通过对应资源或诊断返回。中英文消息模板与生成的 reason 枚举一一核对，语义与 [错误码规范](../standards/error-codes.md) 一致。

## 10. 事件

### 10.1 消费者和确认点

JetStream 使用 `pkg/mq` 的 durable pull、`AckExplicit`、按流独立建消费者，`AckWait=30s, HandlerTimeout=10s, MaxDeliver=5`。下表 B 为单次拉取条数，C 为并发处理数量，M 为一次 handler 最多输入条数，M 大于 1 的凑批上限为 2 ms。所有批次逐条返回，禁止给 `BatchHandler` 配置 `Dedup`，PG 去重放进对应租户事务。

| durable | 流 / 过滤 subject | B / C / M | MaxAckPending | 提交和去重 |
|---|---|---|---|---|
| `rule-eval` | `EVENTS_{p}` / `iot.evt.*.>`，生产 p 为 0～7 | 64 / 2 / 32 | 4096 | §6.5，纯不可变过滤免写，其他 `(consumer,ce-id)` inbox 与整个决定同事务。范围待补全期间禁止确认 |
| `rule-eval-retry` | `TELEMETRY_RETRY` / `iot.telretry.rule-eval.*` | 4 / 1 / 1 | 256 | 只在启用遥测日志时运行，`AckWait=60s, HandlerTimeout=40s`，不限投递次数。只处理 `rule-eval` 的死信重放，次数由重放任务控制，inbox 键仍为 `(rule-eval,ce-id)`，见 §10.2 |
| `rule-timer` | `TIMERS` / `timer.rule.>` | 64 / 2 / 32 | 4096 | inbox 加等待代次、cron 提示或按日巡检待办，禁止直接以载荷参数下发 |
| `rule-alarm` | `DOMAIN` / `dom.alarm.instance.changed` | 32 / 4 / 1 | 1024 | `DomainEvent` 子体 `iot.alarm.v1.InstanceChanged`，inbox 加原事件与连续序号待办，按 §6.8 逐项完成决定 |
| `rule-security` | `DOMAIN` / `dom.iam.security.sampled`、`dom.device.security.sampled`、`dom.pki.security.sampled`、`dom.data.security.sampled` | 32 / 4 / 1 | 1024 | `iot.event.v1.SecuritySample`，inbox 加主体和桶水位，受托策略独占 |
| `rule-notify` | `DOMAIN` / `dom.notify.delivery.changed` | 32 / 4 / 1 | 1024 | `iot.notify.v1.DeliveryChanged`，inbox 加 `notification_id,action_id,revision`。其他来源跳过 |
| `rule-task-recompute` | `TASKS` / `task.rule.recompute` | 8 / 2 / 1 | 512 | `TaskStep` 以 `task_id + step` 条件更新。等待分片以固定批次推进，取消不发布结果 |
| `rule-task-publish` | `TASKS` / `task.rule.publish` | 8 / 2 / 1 | 512 | `TaskStep` 按 `task_id + step` 条件推进，ADR-0036 例外，不另写 inbox |
| `rule-sub-index` | `SUB` / `sub.>` | 64 / 16 / 1 | 4096 | eval 内订阅组件的索引和 inbox。组确认与此消费者分离 |
| `rule-sink-<group>` | `SINK_<group>` / `sink.>` | 64 / 16 / 1 | 4096 | 每组专有账号，inbox 加接管与独立外发确认，详见 [sink](rule-sink.md) |

所有载荷由 `api/proto/iot/event/v1` 或相应领域包固定。DOMAIN 的 subject、`DomainEvent.type` 和 `ce-type` 必须按 MQ-29 对齐，额外核对 `occur_time`、来源、对象、事件 ID 和业务修订。通配符匹配不表示有权执行。订阅相关 core 失效提示与租约另按 §6.3、§14，禁止用 core 传递可靠动作。

### 10.2 生产者和权限

正式发布用 `pkg/mq` 和 [消息规范](../standards/messaging-nats.md) 的 protobuf、CloudEvents、`traceparent` 和 `Nats-Msg-Id`。subject 中 UUID 去连字符、小写，载荷和头按 [共享契约](p3-contracts.md) 的字段格式。首次传输使用 `ce-id=mid=Nats-Msg-Id`，补偿见 §6.12。没有设备级 subject。下表由 eval 发布，sink 不发布业务消息。

| subject、ce-type | 内容和责任 |
|---|---|
| `task.rule.recompute`，`iot.rule.recompute.step_scheduled.v1` | `TaskStep` 仅任务及步骤定位，已撤销或过期的重查无效，任务与检查点按 §6.9 推进 |
| `rt.{tenant}.task`，`iot.rule.recompute.task_updated.v1` | core 的 `TaskUpdate`，仅给直接发起 USER，push 复核 `rule:recomputeTask:read`。不含设备、检测值或差异正文 |
| `task.rule.publish`，`iot.rule.publish.step_scheduled.v1` | `TaskStep` 只含任务定位和步骤，步骤与下一条 outbox 同事务。任务被取消后收到旧步骤不重启 |
| `rt.{tenant}.task`，`iot.rule.publish.task_updated.v1` | core 的 `TaskUpdate`，只给直接发起 USER，push 复核 `rule:publishTask:read`。丢失可轮询 T，托管任务不发 |
| `notify.{tenant}.request`，`iot.notify.notification.requested.v1` | `NotificationRequested` 固定来源 RULE、通知、动作、业务键、路由及版本、发生与过期时间、变量和因果。正文至多 8 KiB，业务键至多 128 B。notify 只从已核验的意图接管 |
| `sink.{tenant}.{target}`，`iot.rule.sink.requested.v1` | `SinkDelivery` 只带指针、目标和路由修订、组及摘要，含头不超过 4 KiB。实际内容按尝试单次领取 |
| `sub.{tenant}.{subscriptionId}`，`iot.rule.subscription.published.v1` | `SubscriptionMessage` 含订阅修订、结构版本、密文、摘要和失效时间。明文至多 32 KiB，含头至多 48 KiB |
| `rule.exec.{tenant}`，`iot.rule.execution.recorded.v1` | 独立 RULE_EXEC 的 `RuleExecutionRecorded`。执行终结同事务写一条，结果更正另发新修订。参考 [data](p3-data.md) |
| `audit.rule.{entity}.{action}`，`iot.audit.record.created.v1` | `AuditRecord` 脱敏、与变更同事务。API 拒绝等无业务提交的安全审计单独记录 |
| `dlq.rule.>` | 由公共消费层按原流与消费者封装死信，保留原因和来源定位。不可直接暴露载荷给北向用户 |

`RuleExecutionRecorded` 的 `record_id=ce-id=outbox.id`，`record_time=ce-time` 取同一 UTC 毫秒。同一 `execution_id,revision` 只登记一次。记录含 `record_time,tenant_id,rule_id,binding_id,version_id,execution_id,input_mid,root_mid,causation_mid,hop,source_kind,revision,state,duration,action_count,failed_count,restricted`。有单一设备或需要说明失败节点时可带 `device_id,action_id,node_id,reason`。跨对象、平台或不能按单设备证明可见性的记录置 `restricted=true`。禁带输入原文、脚本、收件人或结果正文。只变更内部窗口、接收重投、推进游标不产生归档。按 `(record_time,record_id)` 重投覆盖同一行，按 `execution_id,revision` 解读更正。执行明细不另写 TRACE。

- NATS 按[工作负载](p3-operations.md)分离 eval 与每组 sink 用户。eval 只具上表业务发布，SINK 与 SUB 发布仅限清单内租户的 `sink.<tenant32>.*` 与 `sub.<tenant32>.*`。另有 §10.1 对应的消费者、必要 JetStream 控制与回复、core 失效提示和本服务租约权限。sink 只取本组流、确认与对应死信权限。生产禁用 P2 的共用宽权限项。
- 设备、分组的 `dom.device.device.updated`、`dom.device.group.members_changed` 以及物模型和 IAM 撤权失效提示需要每副本可见。收到只作失效和拉取提示，目录水位和授权校验仍是必要条件。无共享 `rule-scope` durable。
- `Iot-Replay`、`ce-source` 和通知提示均不能证明原始权限。启动建消费者时检查缺口，每分钟复核实际首序号、未确认、持续阻塞和业务对账队列。`OnGap` 和 DLQ 只覆盖部分故障。失去历史时标出影响的范围和时间，禁止重建空消费者后追认全部完成。

**规则输入的恢复与窗口保护**

- 依赖暂时不可用时，暂停受影响的持久消费组。公共消费层为已领取的消息续期并保留原投递，恢复后先在本地重试。归档预留区用量达到 95% 或容量检查失败时，暂停 `rule-eval` 与 `rule-security` 的新输入，定时器、告警和通知回证仍可消费。各暂停条件分别解除。确定非法的输入按原消费者隔离。
- `rule_source_progress` 在平台保留租户下按物理流与消费组保存核对时间、保留范围、确认位置、待投递数、未确认数、重投数与持续阻塞起点。启动、缺口通知、死信提示和每分钟巡检时核对实际状态。`rule-eval` 在业务处置后、消息确认前持久化连续位置和乱序区间。过滤后的 DOMAIN、TIMERS 物理序号跨用途，不以相邻序号判断业务连续。流创建时间变化时将旧证明封存为 `STREAM_REPLACED`，按 §10.5 恢复。代理明确报告的数据丢失按未核对的原序号登记，不能定位时以 `UNLOCATED_LOSS` 封存，重建该流之前暂停使用。
- 持续与缺报等设备窗口只处理已核对前序的样本。同一次到期首次发现积压时，将物理流尾存入原结算意图的 `source_cut`，保留原代次、时刻和 `fire_id`。前序补齐后复用原意图结算，新流量不移动截点。保留期丢失、死信和缺少处置证明的确认都会留下缺口范围与影响时段。`completed` 包含已声明的缺口，跨越缺口的窗口从缺口之后重新计时，见 §10.5。重放到新物理位置、删除死信或重建消费组都不能撤销已登记的缺口。

**遥测日志来源**

启用 `telemetry.enabled` 后，eval 还要读取 `TELEMETRY_{p}` 中的常规属性与事件，原理、帧格式和切换步骤见[遥测日志](telemetry-log.md)。两条链路共用 §6.4 的核验与求值，只有来源校验、进度和失败处理不同。

- **登记**：每 5 s 查看 KV `iot_telemetry` 的读者名单。名单含 `rule-eval` 时，在同一事务中为全部分区登记读者位置 0 和 `rule_source_progress` 中的 `TELEMETRY_{p}`。日志在登记之前已有数据说明切换顺序有误，拒绝登记。登记前现有行为不变，也不影响就绪。登记后读者没有完成首次认领时副本不能就绪。
- **读取**：每个分区同一时刻由一个副本处理，位置按归属版本条件提交到 `telemetry_reader`。同一设备严格按日志次序求值，不同设备并行，每个分区最多 8 台、每个副本最多 16 台。属性的 `source_partition` 须等于分区数加 `p`，否则按非法输入处理。
- **失败处理**：
  - 数据库、缓存、消息连接等共享依赖故障，或归档预留区已满时，整个分区原地等待，不计次数。
  - 原因不明的内部错误先探测共享依赖，探测正常时按单条失败处理，避免一条记录停住整个分区。
  - 单条失败后，它和同一设备的后续记录在分区内存中按次序排队，其他设备继续处理。已提交的位置停在保留的最早一条之前，因此队列不落库，读者退出后由接管者重读。认领之前写入的帧可能已处理过，求值前先核对是否已经提交。
  - 首条按 1 s 起的指数退避重试，成功后立即依次处理其余记录，恢复后积压很快清空。每台设备一轮至多连续处理 1 s，之后先处理同分区的新上报。
  - 一条最多尝试 5 次，与 `rule-eval` 在 `EVENTS` 上的投递上限相同，用尽约需 15 s。之后写入死信（`max_deliver`）并登记缺口，再处理后面的记录。该设备从此时起每条只尝试一次，失败就进入死信，直到有一条成功，否则积压只增不减，位置也一直停住。时好时坏的设备每次成功都会恢复 5 次，因此另设上限：一台设备从开始排队到清空，退避时间合计达到 15 s 后，其余记录每条只尝试一次。每个分区至多记住 16384 台这样的设备，超出的仍按 5 次重试。
  - 确定非法的记录直接写入死信并登记缺口，不重试。
  - 每个分区至多保留 4096 条或 16 MiB。达到上限后不再接收新的帧，先处理到期的记录，指标显示分区停止前进。
- **死信重放**：经 `TELEMETRY_RETRY` 交回，直接求值，不进入设备队列，不影响读者位置和正在排队的记录，也不撤销或推后原来的缺口。
- **缺口**：处理器隔离的上报、无法解码或已丢失的帧，以及死信，都按帧序号写入 `rule_source_progress`。先登记缺口再推进读者位置，因此中途退出不会让窗口误用不完整的数据。影响范围见 §10.5。
- **到期结算**：属性与事件窗口须同时核对两个来源，状态窗口只核对 `EVENTS_{p}`。首次结算除 `source_cut` 外，还将 `TELEMETRY_RAW_{p}` 的末尾存入 `source_raw_cut`。处理器的结果越过它之后，将 `TELEMETRY_{p}` 的末尾存入 `source_log_cut`。`EVENTS_{p}` 达到 `source_cut`，读者位置达到 `source_log_cut` 时才能结算。读者没有转存，位置以内的帧都有结论。两个来源的进度与缺口在一条查询中读取。只看标准化日志的末尾不够，处理器接管期间尚未处理的上报会被当成没有上报。
- **停用**：当前来源代登记过时，只关闭配置的副本不能就绪，它无法核对日志中的上报，会拒绝结算属性与事件窗口。停用前须先关闭写入开关、排空并更换来源代，再把 `telemetry.source_epoch` 设为新值。没有设置来源代时无法判断是否已经换代，只要有登记就不能就绪。
- **更换来源代**：
  - 启动后，如果当前来源代没有登记，而 `TELEMETRY_{p}` 还有旧进度，就把旧进度归档为 `SOURCE_RETIRED`，已封存为 `STREAM_REPLACED` 的也一样。缺口从旧登记最近一次核对或原有缺口的起点开始，到归档时结束。
  - 归档后的进度只用来提供缺口的界限，不要求近期巡检，也不要求启用遥测日志。跨越缺口的窗口重新计时，之后开始的窗口正常结算。
  - 其他来源代的副本仍持有分区，或写入开关仍按其他来源代打开时，暂不归档，每 5 s 重试一次。后一种情况多半是来源代配置有误。归档之前相关窗口只会等待。
  - 继续启用时，登记把进度换成新流并从 0 开始，原因记为 `SOURCE_RENEWED`，保留归档的缺口时段与分区界限。
  - 旧来源代的位置不能证明新流已处理。没有退出的旧副本不能再更新进度或结算，改回旧来源代也不能沿用归档的登记。
- **维护**：每分钟核对流的创建时间与读者位置。同一来源代内流被重建时封存为 `STREAM_REPLACED`，重新登记不能解除，须更换来源代。离线超过 1 小时的副本登记同时清理。

#### TLA+ 模型

[Settle](tla/telemetry-log/Settle.tla) 检查遥测日志来源的到期结算与同设备次序，位置停在保留的记录之前，同设备按次序求值。[Reader](tla/telemetry-log/Reader.tla) 检查读者接管。性质、反例和状态数见[遥测日志](telemetry-log.md#12-tla-模型)。更换来源代没有建模：归档与登记在同一把数据库锁下执行，每次都在一个事务内完成，由集成测试核对先后次序和并发结果。缺口与恢复的模型见 §10.5，其余小节的模型在 [tla/rule](tla/rule/README.md) 目录。

### 10.3 发件箱与恢复

1. 用 `outbox.rule` 租约运行单主 relay。为 `RULE_EXEC` 和其他业务各设独立查询、批次、唤醒、退避和容量水位。租约变更后旧主停止取新批，发布有疑问按同一 ID 核实。`rule_dispatch` 用独立的逐行租约和目标队列。TASKS 清理由 `task-cleanup.rule` 单主维护。
2. P2 的 `PrioritySubjects` 按完整 subject 匹配，不能用通配字符串隔离每租户的执行摘要。实施时扩展 `pkg/mq/outbox`，只允许注册固定类别，下推 SQL 分类谓词，待发和已发清理索引按类别、时间和 ID 覆盖。对账用类别及原 ID，不从业务载荷解析租户。旧服务不配置时沿用原查询。连续失败的归档批独立退避，其他业务仍可发布。
3. 已发保留 7 天，inbox 保留 30 天。默认每分钟清理 100 轮、每轮至多 1000 行，即使忽略查询成本也仅约 1667 行/s。按表独立调度，起始每 5 s 最多 100 批、每批 500 行，理论上界 1 万行/s。每批独立提交、按过期索引推进，检查租约、写延迟与复制滞后。实测每类持续清理吞吐至少达到稳态新增量的 1.2 倍，另覆盖七天和三十天水位重叠、清理中断与恢复。
4. 保留发送失败项和未决业务证据。归档容量不足时先告警和拒绝扩大输入范围，按租户限流。接近 PG 磁盘保护线时停止受影响输入，不能先省略归档或审计再确认动作。预留审计、结清与停用写入空间。

### 10.4 执行归档逐条核对

RULE_EXEC 是有限保留的传输队列。PubAck、流去重命中、ack 水位、DLQ 为空和用户查询结果都无法证明指定记录已按原值入库。rule 以记录 ID 和不可变内容独立核对 [data 的归档](p3-data.md)，结果不能改动原执行、设备指令、通知、告警或投递。

**登记和发布证据**

1. 执行终结或结果更正时，在同一 PG 事务分配 `record_id`、固定毫秒 `record_time`，只序列化一次。将原始字节交给 [mq.Event.Data](../../pkg/mq/event.go) 和 [outbox.Writer.Add](../../pkg/mq/outbox/outbox.go)，不再设置 Payload。取消息体 SHA-256 的 64 位小写十六进制为 `wire_digest`，不包括传输头与摘要自身。data-writer 在解码前以同一规则计算并写入 TD 的 `wire_digest` 列。
2. 同事务在 `rule_archive_pending` 记录原始字节、原投递定位、摘要和首次核对时间。标准头可从本事务的 outbox 行按租户与 ID 复制。任一步失败回滚，不能留下有意图却无原文或有消息却无核对行的状态。已经终结的执行和各次更正各有独立身份，不用新修订抵销旧缺口。
3. 正常发布仍按 §10.3 处理。登记后 60 s 起按原 ID 捕获已发 outbox 的 `published_at`，首轮查询不早于其后 60 s。尚未发布则仅查本地发送进度，后续补发确认另存。RULE_EXEC 分类的 7 天清理按租户拆批。预注册的分类回调在同一租户事务锁住已发 outbox 及对应执行修订，核实原 ID 和摘要。已 MATCH 且核销存根仍在可清已发行。尚未核销须先锁住匹配的待核销行，仅回填缺失的首次 `published_at`，不得覆盖后续补发时刻，再清已发行。两种证据都没有、摘要矛盾或回填失败均中止该项并报警。回调不给共享 relay 平台表权限。未核实送达不能让 7 天清理带走待核销正文。
4. 实际查询始终在 PG 事务外。按租户租约、规则与 UTC 日领取同组到期行，首次核对按上一项的发布时刻计算，最多再合批 10 s。最多 100 条，满批即查。按批次冻结原始请求顺序及本次租约。优先保证新记录首次核对，重查与积压独立按最老时间轮转。写回校验领取代次、主键和摘要，迟到的旧结果不能重开已核销项。

**核对契约**

仅服务主体 rule 通过 `data.InternalService.BatchCheckRuleExecutionRecords`，权限 `data:ruleExecution:batchCheck`，2 s。传 `tenant_id,rule_id` 与同一 UTC 日的 1～100 个 `(check_id,record_time,record_id,expected_digest)`，可选 UUIDv4 `request_id`。`check_id` 为批内唯一的 uint32，取 1～100，`record_id` 也不重复。仅按请求顺序返回 `(check_id,status)`。查询范围从最早毫秒到最晚毫秒加 1 ms，按原键逐项匹配。无用户身份、无 scope、无正文，禁止北向转码、借此列举 ID 或代替用户查询。用户读接口会按权限过滤，也可能有空页，禁止把其返回条数用于核对。

先逐项验证响应长度、每个位置的 `check_id` 和状态枚举，全部通过才按对应的原始请求键写回。缺项、多项、未知编号、重复编号或错序，即使所有项都报 MATCH，仍整批按 UNKNOWN 退避。编号仅用于本次 RPC，不能替代业务主键，不能按响应自行重排后核销。

| 按请求顺序的结果 | 处理 |
|---|---|
| `MATCH` | 对应租户、规则、时刻、ID 和摘要均匹配。将原 ID、摘要、核销时刻与结果写入原执行修订存根，同事务清除待核销内容、停止尚未发送的补偿。已发 outbox 和审计各按原期限保留 |
| `MISSING` | 仅完整权威查询能给出。先查原发布、隔离、积压和在途补偿。没有 PubAck 时仅恢复原发送通道，不分配补偿号。已经确认发布的按下文重查 |
| `CONFLICT` | 同键异值，保存冲突证据并隔离，禁止自动补发或以本地内容覆盖远端。核对原编码、消息传输和写入权限 |
| `UNKNOWN` | 服务不可用、超时、权限异常、表或覆盖未知、查询截断、返回少项或无法验证顺序都不能当作缺失。保留原记录，退避再查。整批契约异常不核销任何一项 |

**补发与缺口**

- 从最近一次已确认发布起严格超过 RULE_EXEC 的 10 min 去重窗后再次查权威库。仍为 MISSING 且原始内容、摘要、路由和补偿权限都能验证，目的端可用、无未决补偿时才允许修复。流和写入侧整体积压时先恢复正常消费，禁止用补发放大停机负荷。
- 仅 eval 的专用后台任务以 `system:rule` 和已审核的归档补偿策略操作。锁原待办，核验租约、结果版本与不可变内容，按 §6.12 同事务写 `rule_replay` 和审计，记录策略修订、原因及原权限依据。每个归档键同时只有一个待发送补偿。沿用原 subject、语义时间、`ce-id` 和原始载荷，`Nats-Msg-Id=<mid>-r<n>`、`Iot-Replay: n`。通信重试复用 n。补发 PubAck 只更新最近发送时刻，仍需重新核销。到期或结果不明不分配下一编号。
- 规则版本退役不会重算历史。专用修复只允许补写原始归档行，不能借原发布者身份发出其他动作。禁用、权限不明、意图不完整或退役清理与保留政策冲突时暂停修复，继续只读查证。不得从 TD 的返回内容、北向列表或摘要猜测原始消息。
- 自 `record_time` 起满 30 天仍未核实，停止自动补发。经受控处置登记可查询的 GAP，保存原键、时间范围、原因和全部核对依据，与审计同事务后才可关闭及释放正文。冲突或未决义务未解除时保留原件。迟到查实的结果追加修复证据，不能抹去缺口。不得以超时、工作池重启或磁盘不足触发自动删除。

### 10.5 来源缺口与恢复

设备窗口依赖连续的上报。漏掉一条之后，缺报会把它当成没有上报，持续条件会把中断当成一直成立。规则服务因此先记下缺口，再让受影响的窗口从缺口之后重新计时，其余窗口照常运行。重新计时的语义见[统一运行时](rule-runtime.md) §7.5。

#### 影响范围

| 触发 | 影响范围 |
|---|---|
| 上报转入死信。能够解码，且租户、设备与所在分区核对一致 | 这台设备 |
| 处理器隔离单条上报，结论带有租户与设备 | 这台设备 |
| 内容无法解码，信封非法，整帧隔离，或帧已经丢失 | 整个分区 |
| 超过保留期，代理报告丢失，或消费者的确认位置超过已登记的处置位置 | 整个分区 |
| 流重建后恢复，或遥测日志更换来源代 | 整个分区 |

设备身份只取自解码后的正文，并核对三点：租户与消息头一致，设备 ID 按分区算法落在来源分区，来源主体是 processor。任一不符都按整个分区登记。影响范围宁可偏大，登记到错误的设备会让真正丢数据的设备误报。

#### 登记与核对

```mermaid
sequenceDiagram
  autonumber
  participant C as 消费者
  participant T as 租户事务
  participant S as 平台事务
  participant W as 窗口求值
  Note over C: 一条上报确定不能处理
  C->>T: 写 rule_device_gap，界限取较大值
  T-->>C: 提交
  C->>S: 推进 rule_source_progress
  S-->>C: 提交
  W->>S: 1. 读位置与分区界限
  W->>T: 2. 读状态与设备界限（同一条查询）
  alt 起点不晚于任一界限
    W->>T: 重新计时，到期结算不等旧截点
  else 位置未到截点
    W->>W: 归还，稍后重试
  else 位置已到截点
    W->>T: 照常求值
  end
```

1. **界限的取值**是登记时刻加 2 秒。丢失的上报由接入节点盖接收时刻，登记由规则副本盖时刻，两台机器的时钟最多相差 2 秒（[数据服务](p3-data.md)采用同一上限）。加上余量后，接收时刻晚于界限的上报都没有丢失。
2. **先登记设备缺口，再推进位置**。两者属于不同租户，不能放在一个事务里。中途退出时位置没有推进，消息重投后再登记一次，界限只取较大值。反过来写时，窗口可能看到位置已经越过，却看不到缺口，把丢失当成没有上报。认不出设备时，`EVENTS` 的界限与位置写在同一行，一次提交。遥测日志的读者位置在 `telemetry_reader.done_seq`，界限仍在进度行，同样先登记界限，再推进位置。
3. **先读位置，再读设备界限**。位置越过某条上报时，它的缺口已经提交，之后再读一定能看到。设备界限与状态在同一条查询中读取，不增加往返，提交时仍按状态修订比较。
4. **跨越缺口优先于等待截点**。重新计时会取消旧等待，旧截点随之作废。截点可能属于重建之前的流，序号永远达不到，等待它会让窗口停住。这只适用于到期结算，普通观测仍要等前序位置处理完，否则会打乱同一设备的先后次序。
5. 分区界限存在 `rule_source_progress.partition_gap_end`。`gap_end` 仍记录任何范围的缺口，供上一版本和排查使用。
6. **一次丢失只登记一次**。位置已有处置记录的消息再次失败，或者死信重放再次失败，都不是新的丢失，不推后界限，否则已经重新计时的窗口又要从头开始，设备一直沉默也不告警。重放消息的位置照常推进。

普通观测、缺口登记和结算可能交错，副本也可能在任意两步之间退出，这些组合由下文的 WindowGap 模型检查。首次激活只建立状态，不带界限，起点早于缺口的窗口在第一次到期时重新计时。

**死信与缺口的先后。** 两个来源的次序不同。

遥测日志的记录由读者先写死信，再登记缺口，两步都完成后位置才会越过它。死信写不进去按共享依赖故障处理，整个分区原地等待，其他设备也不前进，恢复后从同一条继续。

`EVENTS` 的消息在最后一次处理失败时先登记缺口和位置，再写死信，因此死信写不进去不影响窗口。例外是最后一次处理中途退出，没有留下处置记录：用完次数的投递只补做死信，不再求值（[ADR-0084](../adr/0084-client-side-delivery-limit.md)），死信写入之前，位置与确认位置都停在它之前。这时：

- 该分区到期的窗口以 `SOURCE_BACKLOG` 等待，不误报缺报，后续的窗口观测也不越过它。其他分区不受影响。
- 死信写入并终止原消息后，随后的巡检（至多一分钟）发现确认位置或流的首序号超过了已登记的位置，按 `MISSING_PROOF` 或 `RETENTION` 登记整个分区的缺口，窗口从缺口之后重新计时。
- 等待期间由[死信写入告警](../ops/runbooks/mq/iot-mq-dlq-unconfirmed.md)提示，恢复死信写入即可，不需要改动规则服务的进度。

离线窗口的计时起点是断开时刻，不随缺口移动。到期时起点不晚于界限，就先用现有的 `BatchGetRuleScope` 核对设备是否仍在这次离线中（[统一运行时](rule-runtime.md) §7.3）：是则照常结算，已经重新连接则取消等待，device 落后或调用失败则保留等待并重试。到期时的核对只发生在跨越缺口的离线等待上，不影响热路径。托管的离线告警在派发前也用同一项核对。

#### 滚动升级

上一版本只认识 `gap_end`，分区内出现任何缺口，就冻结早于它开始的全部窗口，并把这些窗口的上报直接确认，不留记录。它从遥测日志读取时只推进读者位置，连进度行都不写。新版本不能把这段时间当作完整。

- 新版本每次写 `rule_source_progress` 都把 `scoped_at` 设为与 `updated_at` 相同。两者不同说明最后写入的是上一版本。
- 两者不同时，分区界限取 `max(partition_gap_end, updated_at + 2 分钟)`。每个副本每分钟巡检全部分区并写入进度，因此上一版本仍在运行时界限会持续后移，全部退出约 2 分钟后不再变化。
- 新版本写入时把算出的界限一并保存，不论有没有缺口。写入之后就看不出之前是谁写的，而上一版本随后可能因为任何一台设备的缺口而冻结。
- 分区界限只在 `gap_end` 有值时生效，没有缺口时上一版本照常判断。登记第一个缺口时，已经过去的界限清空：上一版本在此之前已全部退出，没有冻结过窗口。
- 升级前已经冻结的窗口，随下一次到期或上报自动重新计时，迁移不改写存量数据。

`rule_state.resumed_at` 是新增的可空列。快照和状态头的 `valid_from` 保持不变，上一版本仍能解码和核对。

#### 流重建后的恢复

`EVENTS_{p}`、`DOMAIN` 或 `TIMERS` 重建后序号重新开始，旧进度不能证明新流已经处理，因此封存为 `STREAM_REPLACED`，不再接受登记，也不能结算窗口。封存不自动解除：NATS 地址配错时流的创建时间同样不符，自动恢复会丢掉正确的进度。操作步骤见[处置手册](../ops/runbooks/rule/iot-rule-source-sealed.md)。

命令按现有流与登记的关系决定处理方式：

| 现有流与登记 | 处理 | 代码 |
|---|---|---|
| 创建时间不同，流已经更换 | 换成现有流，位置归零 | `REPLACE_STREAM` |
| 创建时间相同，曾经连错 NATS，配置已经改正 | 解除封存，保留不超过现有流末尾的已登记位置 | `KEEP_POSITION` |
| 流不存在，或代理仍在报告说不出范围的丢失 | 跳过，须先重建该流 | `REBUILD_STREAM` |
| 遥测日志的登记 | 跳过，按更换来源代处理 | `CHANGE_EPOCH` |

前两种情况都把上次核对到此刻记为整个分区的缺口。流没有更换时也需要：其他服务往往用同一份配置，那段时间的上报可能写到了另一套 NATS，永远到不了现有流，不记缺口会误报缺报。因此须先改正全部服务的地址，再执行恢复。

超过末尾的位置来自另一套环境：那里已有 `rule-eval` 消费者时，运行中的副本断线后重连过去，会先处理几条，下一次巡检才封存。留下它们，以后相同序号的上报会被当成已经处理。末尾以内即使混入，对应的消息也早于缺口界限，仍会投递和处理，不影响窗口。

```bash
rule source-recovery inspect                                   # 列出封存的登记、现有流和处理方式，输出摘要
rule source-recovery apply --expect <摘要> --operator <操作人>   # 按摘要恢复
```

- 两条命令随 `services/rule` 发布，使用 `rule-eval` 已有的 `rule_app` 与 NATS 账号，只读取配置中的 `app`、`db`、`nats` 三段，不增加新的身份。`iotctl` 不写 `iot_rule`。
- `inspect` 只读，输出已连接的 NATS 地址（不含凭据）、全部封存的登记和摘要，并说明跳过的原因和恢复之前要做的事。摘要覆盖每条登记的流、消费组、封存原因与时刻、已完成位置、两条流的创建时间和处理方式，不含现有流的末尾，新消息不会使它失效。
- `apply` 先查询现有的流，再在一个事务中按流与消费组的次序锁定封存的登记，用查询结果重新计算摘要，不同就拒绝。查询在事务之外，等待 NATS 时不占用行锁。它按上表更新登记，缺口的原因记为 `STREAM_RECOVERED`，并写一条平台审计，含恢复前后的进度、摘要与操作人。界限的时刻取在查询之后，查询时末尾以内的上报都早于界限。新界限必须晚于原有界限，不足时取原有界限的下一微秒，否则按旧流固定的截点不会作废。遥测日志更换来源代时同样处理。已经恢复的登记不再出现，重复执行没有影响。
- `UNLOCATED_LOSS` 表示代理丢失了数据又说不出范围。流没有更换时，解除之后下一次巡检会再次封存，因此跳过。
- 恢复只声明缺口，不声明任何数据完整。误用的主要后果是同一分区的窗口重新计时，因此由一人执行并留审计，不采用数据服务证据恢复的双人签名。

**副本只向自己核对过的流登记**。每个副本在首次核对时记下现有流的创建时间，只向创建时间相同的登记写入，没有核对过时不能登记。此后巡检看到的流不同，不论是流被重建，还是断线后重连到了另一套 NATS，它都先照常写入封存，再退出进程，封存写不进去也一样。窗口结算固定截点时先看到流不同，同样写入封存并不再登记，由下一次巡检退出。这时内存中可能还有别的流的投递，它们的序号记到现有流上，会让窗口以为新上报已经处理。退出之前核对完全部来源，连到另一套 NATS 时它们都要封存。进程由 Kubernetes 或 Compose 重新启动，记下当时连到的流，因此不会反复退出。退出时在途的整批都不确认，30 秒后重新投递。不能改为每次巡检时更新记下的时间，那时内存中可能还有旧流的投递。上一版本的副本没有这项检查，执行 `apply` 之前须确认全部 `rule-eval` 已经升级。

**改正 NATS 地址之后，先重新启动全部 `rule-eval`，再恢复**。副本重连到另一套 NATS，还没有巡检就连了回来，封存由别的副本写入时，它自己看不出流变过，那边的投递仍留在内存中。恢复之后，这些序号会记到现有流上。代码不处理这种情况，由处置手册规定重新启动，判定为 `KEEP_POSITION` 时 `inspect` 也会提示。

**领取的条件**：拉取开关由同一消费组的全部流共用，全部流都核对过、并且至少有一条没有封存时才打开，没有打开时每 5 秒重试。缺少持久消费者时按同一条件创建：各流依次创建，封存的流不能挡住后面的流。全部封存时可能连到了另一套 NATS，不能处理那里的消息，也不能在那里创建消费者。打开之后，看到的流不同才关上。流没有更换的 `UNLOCATED_LOSS` 不关，运行中的副本仍连着原来的流，重新启动后才按上面的条件判断。`/readyz` 不看这个开关，正常启动的就绪时间不变。

因此一条 `EVENTS_{p}` 重建后，其他分区继续处理。封存的流也会领取，但不能登记，投递保留在本地。重建之后启动的副本在恢复后继续登记这些投递，不需要再次重启。代价是每次登记失败都使整个消费组暂停约 1 秒，其他分区约 2～3 秒才处理一批，见[未解决的问题](../open-issues.md)。

一条上报命中的规则一起求值，一次提交。封存期间窗口规则不能核对来源，因此只要命中了窗口规则，这条上报的全部规则都等到恢复之后再判断。只命中不依赖窗口的规则时，提交发生在登记之前，照常触发，恢复后重新处理不会再触发一次。

#### 保留与容量

- `rule_device_gap` 每台丢过数据的设备至多一行，没有丢失就没有数据。一帧内的缺口按租户合并为一条语句，按设备 ID 排序，避免互相等待。
- 按租户每批 500 行清理界限早于 30 天的记录。单次等待与观测间隔最长 7 天，到那时不再有依赖界限之前证据的计时、命中或基线，已触发的窗口本来就保持触发。
- 租户注销与设备删除按[清理设计](p4-purge.md)删除该表中对应的行。

#### TLA+ 模型

运行 `make tla SPEC=rule-gap`。

| 模型 | 绝不能出现 | 最终必须发生 |
|---|---|---|
| [WindowGap](tla/rule-gap/WindowGap.tla)：一台设备、一个窗口，至多 3 条上报，观测与结算两个求值过程。与上一版本并存时，同分区的其他设备也可能登记缺口 | 结论与包含丢失上报的完整历史不符（`Sound`）。缺口改变已触发的状态（`Kept`）。认得出设备的丢失影响整个分区（`Isolated`） | 缺口之后继续给出正确结论（`Resumes`） |
| [SourceRecovery](tla/rule-gap/SourceRecovery.tla)：一个流至多重建一次，副本可能在重新启动或断线重连时连错一次 NATS，两个副本、一个窗口 | 结算时还有上报没有处理（`Whole`） | 窗口给出结论（`Ends`）。现有流的消息全部登记（`Drains`） |

WindowGap 的状态数：缺报 221,923，持续条件 242,824，滚动计数 693,588，与上一版本并存 634,500，并存期间新副本退出 1,034,552。SourceRecovery 为 767,360。

| 去掉的保护 | 违反的性质 |
|---|---|
| 先登记设备缺口，再推进位置 | `Sound` |
| 先读位置，再读设备界限 | `Sound` |
| 界限加上时钟余量 | `Sound` |
| 缺报从界限起计满一个宽度，不沿用原截止 | `Sound` |
| 计数已触发时保留一个宽度的不确定期 | `Sound` |
| 保留已触发的状态 | `Kept` |
| 认得出设备时只登记这台设备 | `Isolated` |
| 跨越缺口后重新计时，不冻结 | `Resumes` |
| 缺报重新计时后仍登记截止 | `Resumes` |
| 保存已越过的界限 | `Resumes` |
| 发现上一版本写过进度 | `Sound` |
| 上一版本最近一次写入之后再等一个巡检周期 | `Sound` |
| 没有缺口时也记下上一版本的写入 | `Sound` |
| 恢复时把此前的上报记为缺口 | `Whole` |
| 流没有更换时，解除封存也记为缺口 | `Whole` |
| 流没有更换时，舍弃超过现有流末尾的位置 | `Whole` |
| 副本只向自己核对过的登记写入 | `Whole` |
| 核对过的流不随巡检更新 | `Whole` |
| 提供恢复命令 | `Drains` |
| 流没有更换时也能解除封存 | `Drains` |
| 巡检看到的流不同时退出 | `Whole`、`Drains` |
| 恢复之前重新启动没有巡检就连回来的副本 | `Whole` |
| 跨越缺口后不等旧截点 | `Ends` |

`Sound` 不依赖实现中的标志：模型保存全部上报，包括丢失的，每次给出结论时直接核对。一条已经开始登记的上报也可能在重投后处理成功，此时缺口偏大，结论仍须正确。

**已知边界**：滚动升级期间，新副本登记设备缺口之后、推进位置之前退出，旧副本接手并处理了后一条上报，新副本随后重新计时，这条上报不再计入。设备从此沉默时，持续条件会漏报一次，`Resumes` 在这种情形下不成立。`WindowGap.handover` 证明 `Sound` 与 `Kept` 仍然成立，不会误报或误恢复。升级、退出和沉默须同时发生，因此不为它增加机制。

**没有覆盖**：离线窗口与 device 的核对、采样与接收时刻的差异、生效时段、迟到与允许乱序时长、多台设备共用一批，以及设备把事件时间写成未来。模型中一条上报只有一个时刻，时钟偏差、延迟上报和乱序等待由 `TestDifferentialGap` 与完整历史比较。连续计数、防抖、合并和变化检测没有持久的触发状态，重新计时与未触发的持续条件相同，由 Go 用例核对。`Isolated` 只证明认得出设备时不写分区界限，没有同时模拟两台设备。核对现有流与创建消费者之间重建流的情况不在模型中，最坏影响是下一次巡检之前的结算可能误用新流的序号。SourceRecovery 只有一条流，多条流共用拉取开关写成“封存时可以领取，也可以不领取”，打开的条件由 Go 用例核对。模型的时钟误差、窗口宽度和巡检周期都取很小的整数，真实时限由集成测试核对。

**剩余风险**：

- 副本重连到另一套 NATS，那边的序号已经登记，随后又连了回来，而登记没有封存。一种情况是其间不到一分钟，没有任何副本巡检或结算到。另一种是看到流不同时数据库恰好写不进去，副本退出后重新启动时已经连回原处。以后相同序号的上报会被当成已经处理，缺报可能误报。没有告警，可供排查的迹象是 `rule_source_progress.completed` 持续大于流的末尾。
- 登记已经因为流重建而封存，其间副本又短暂连到另一套 NATS，没有任何副本巡检到。这时处理方式是 `REPLACE_STREAM`，操作人看不出需要先重新启动，恢复后同样可能混入那边的序号。
- 首次核对因封存以外的原因一直失败时，例如登记损坏或缺少表权限，副本就绪但不领取，只有 `iot_rule_catalog_blocked_total{reason="SOURCE_CHECK"}` 和 WARN 日志，没有专门的告警。
- 滚动升级依靠每分钟的巡检写入发现上一版本。上一版本的副本仍在处理上报，却连续 2 分钟以上写不进巡检时，新版本会以为它已经退出，这段时间被它直接确认的上报仍可能造成误判。模型假定它在线时按期写入。
- 离线时长告警用真实的 `Remote` 和替代的 device、alarm 服务核对过，在两个真实服务之间的完整链路还没有在全栈环境验证。

## 11. 配置

`services/rule/conf.Config` 配合 `configs/rule.yaml`，前缀 `IOT_RULE_`，嵌套用双下划线。实现时按[配置规范](../standards/configuration.md)提供默认值、校验、脱敏、示例和兼容升级。表内数值是起始预算，业务契约上限不能经热更新突破。

| 配置域 | 初始值与边界 |
|---|---|
| `units`、`sink.group` | 只接受 `eval` 或 `sink`。后者必须显式声明组、租户和出口清单。开发组 `default`，禁止同时启动两角色 |
| `server` | eval 的容器 gRPC 9000、管理 9090、订阅 WS 8080，对应本地 19030、19130、18090。sink 只开管理口，本地默认组 19131 |
| `db`、`db_platform`、`dek_db` | eval 每副本应用池 24、平台池 2、DEK 池 2。sink 仅本组应用池 8。迁移直连凭据只给 Job |
| `<服务>.target`、`script.pools.r0.target`、`internal.callers` | eval 明确 iam、device、product、command、alarm、notify、scheduler、data、脚本专池的地址、信任 kid、受众和预算。sink 仅调用 eval 业务 RPC |
| `catalog`、`scope` | 目录覆盖最多 3 s。`scope.poll_interval=2s`、`scope.max_age=10s`、`scope.memory_bytes=1073741824` |
| `grant` | `renew_interval=2s`、`max_age=5s`、`dispatch_ttl=1s`。过期暂停，新进程不恢复内存许可 |
| `engine` | 每事件候选最多 64、动作最多 128。每绑定最多 32 KiB 冻结投影，单动作内容按目标上限。一次决定最多变更 4096 行，状态快照、裁剪投影与待交付内容合计至多 8 MiB。按最坏路径和候选并集预检，超限拒绝发布 |
| `workers` | 每副本普通动作 32 并发、同步指令 8、脚本 8、调度 8、结果修复 8。单次认领不超过空闲槽数，租约 60 s。独立预留反向鉴权、结果结清与取消工作量 |
| `latest.proof_epoch` | 用 data-writer 当前可信代，禁止回退到失效代、缺代读旧缓存或在未排空旧写者时启用。仅授两类键只读与同槽只读脚本权限 |
| `telemetry.enabled`、`telemetry.source_epoch` | 标准部署默认启用，独立运行默认关闭。来源代与 data-writer 使用的入库来源代一致，不是 `latest.proof_epoch`，须为小写 UUIDv7。启用时必填，没有启用时也应设置，用来判断旧登记是否已经作废。分区数不能超过 512，缺少遥测日志的流或 KV 时拒绝启动。登记后不能只关闭，见 §10.2 |
| `aggregate` | 每批至多 100 台，单租户最多两个在途更正，单个任务步骤 10 s。重试按固定轮次和服务建议延后，最长执行窗口 24 h。用户不能提高资源配额 |
| `archive` | 核对批次 1～100，首次 60 s，合批最多 10 s，每租户同时 1 批，每 eval 副本最多 4 批。按 §12.2 配集群速率。补发每租户最多 2 条/s，超预算退避 |
| `limits` | 控制请求按租户独立限流。试跑每租户并发 2、每分钟 30，Webhook 每 APP 每秒 20、突发 40，另受网关与规则额度约束 |
| `security` | 签发密钥、分页 MAC 密钥、NATS 和数据库凭据按角色独立挂载，eval 可用 Transit，sink 不加载 KMS 配置。生产拒绝开发默认值和越权目标 |

计划、状态与证据的上限按 [运行时](rule-runtime.md)进一步收紧，动作期限默认 1 h，处置期限按各动作限制并取最早值。影响已生效语义的限额、调度策略、时区版本和编译器版本须随计划冻结，更新需重新预检。运维调低并发只减缓派发，不缩短已经持久化的业务截止时间。

## 12. 容量评估

### 12.1 稳态与放大

采用 [M1 验收模型](p3-acceptance.md)。M1 为 P3 实测门槛，M10 是 P5 规划外推。下面是定容假设，未包含实测结论。每租户 1 万台设备，每台每 10 s 一条 PROPERTY，包含温度与辅助序号 `seq` 两个有效属性，仅温度参与触发和求值。每租户 1000 个启用绑定，复用 100 份计划。20 个活跃绑定，980 个冷绑定按 20 个互斥事件各 49 个分散，不挤占热字段。活跃产品每条输入恰好 5 个候选，4 个只做恒假判断。

| 项目 | 每租户分布 | M1，10 租户 | M10，100 租户 |
|---|---|---|---|
| 输入与求值 | 6 个产品各 1500 台无候选，另 4 个产品各有 800、100、80、20 台 | 1 万条/s、2 万个点/s，5000 次候选计算/s | 10 万条/s、20 万个点/s，5 万次候选计算/s |
| 纯条件 | 800 台只过滤 | 800 条/s | 8000 条/s |
| 有状态无输出 | 100 台，L=5 s，每点一次唤醒 | 1000 个键。每秒 100 次登记、100 次到期 | 1 万个键。每秒各 1000 次 |
| 业务动作 | 80 台 HTTPS，另 10 台订阅和 10 台站内信 | 80、10、10 次/s，100 条摘要/s | 800、100、100 次/s，1000 条摘要/s |
| 30 min 稳态 | 每台 180 次，错相均匀 | 1800 万条输入、3600 万个点，900 万次候选，18 万次动作 | 1.8 亿条输入、3.6 亿个点，9000 万次候选，180 万次动作 |

- 以 20% 速率预热 3 min，实测 30 min，排空 5 min。核心求值按 5 个简单条件单测 P99 ≤1 ms，收取 EVENTS 至完成纯判断或首个可恢复决定 P99 ≤500 ms。已就绪至首次实际派发 P99 ≤2 s，执行终结到 TD 实际可读 P99 ≤5 s。按 data 写入与精确键读回证据测量，PubAck 不能代替。§10.4 的 60 s 后台核销另计。等待、队列延迟、接管和终端确认各自计量。
- 等待另留相同登记量给重排，即 M10 预留 2000 次/s，核对每租户 owner 的 1000 个活动 cron 和约 100 万未结计时器限额。预检用范围设备数乘状态键数，再加延迟和首报等待。试图把每条上报都变成持久时钟时必须重新定容。
- 若 M1 全部输入各命中 5 个绑定、每绑定 2 个动作，则每秒产生 5 万个执行和 10 万个动作。工作流、outbox、目标吞吐和归档都将超出本表。单独测热点设备、全命中、64 候选、跨设备读和多目标故障，按实测瓶颈收紧发布预算。不得将最大语法配额乘输入峰值作为已支持吞吐。

### 12.2 持久化预算

用 `速率 × 行宽 × 保留秒数` 做连续运行估计，1 GiB 取 2 的 30 次方字节。按 1 次成功发送、1 个消费组、每消息一次领取和确认、站内信每动作 1 次结果回流估算。表中行宽是供试验校正的预算。M10 各项乘十。

| 项目 | M1 新增 | 估算宽度、保留 | M1 常态占用 |
|---|---|---|---|
| `mq_inbox` | 每秒 200 条 EVENTS、100 次到期、10 个通知回流、160 条 SINK 接管与确认、10 条 SUB 索引，共 480 条 | 192 B，30 天 | 222.5 GiB，其中 SINK 和 SUB 78.8 GiB |
| RULE_EXEC outbox | 100 条/s | 2 KiB，7 天 | 115.4 GiB |
| `rule_archive_pending` | 100 条/s | 2 KiB，独立保留至核销，正常按 60 s 加合批与查询时长估计 | 60 s 为 11.72 MiB，70 s 为 13.67 MiB。积压 1 天 16.48 GiB，30 天 494.38 GiB |
| 通知 outbox | 10 条/s | 2 KiB，7 天 | 11.5 GiB |
| 审计 outbox | 80 次单次外发授权和 20 次订阅领取、确认每秒 | 1.5 KiB，7 天 | 86.5 GiB |
| 输入和动作热内容 | 310 个决定/s、100 个动作/s | 按 1 KiB 与 4 KiB 各 24 h | 25.5 与 33.0 GiB。带回证和未决部分延长 |
| 轻量结果 | 每个持久输入和每个动作各一份，合计 410 条/s | 各 192 B，30 天 | 190.0 GiB。热内容与存根分列估算 |
| 执行尝试与结果流水 | 每动作 2 行，200 条/s | 256 B，整月回收按 61 天 | 251.3 GiB。另计转发实际写出尝试 |

M10 的 inbox 常驻约 2.17 TiB，三类已发 outbox 合计约 2.08 TiB，其中仅执行归档即 6.048 亿行。表中不含额外修订、积压、任务、发布历史、诊断、受控回补和[转发专表](rule-sink.md)。每多一次站内信结果，M1 每秒多 10 条 inbox。每次真实外发重试还会增加一次授权审计。以真实分区、行宽、全部索引、WAL、复制、膨胀、备份和维护临时空间另作磁盘与 IOPS 验收。逐月清理演练需要覆盖这些持续数据量，不能靠 30 min 的样本大小验证长期运行。

RULE_EXEC 每条按含头和存储开销 2 KiB，M1 稳态 30 min 约 351.6 MiB，M10 约 3.43 GiB。开发单副本 1 GiB，M1 和 M10 三副本的单流均为 8 GiB，空流约支持 11.65 h 与 69.9 min 停顿。余量按实际占用字节和最老未处理时间取小，24 h 为年龄上限。停机须先按[运行设计](p3-operations.md)核对各分区、归档和原有 P2 消费者的剩余秒数。

**核对成本和恢复能力**

- M1 每租户两条有输出的规则分别为 8 条/s、2 条/s。按 10 s 合并，一般每租户各查 80、20 项，共 2 RPC/s、100 项/s。M10 约 20 RPC/s、1000 项/s，单批超过 100 条拆批。每批一条有界的 TD 查询，点查按实际时间范围裁剪。跨 UTC 日、规则稀疏和重试都会增加批次数。极端每规则只有一条时接近每条一次 RPC，发布预算按实际活跃规则数和最小批量估算，超过核对吞吐先限制新接入。
- 集群查询上限起始 M1 为 4 RPC/s，M10 为 40 RPC/s。正常和积压各保留一半，空闲可借用。按租户轮转、单租户单批在途、每副本 4 并发，另受 data 读池上限。上限是总预算，不能因副本增加而倍增。按分配到的租户子额度及租约执行，超时、限流和短批降低实际吞吐。积压在原流中且可正常消费时优先排空。M1 另有 18 万条确实丢失，每租户 2 条/s、十租户均匀满速也至少 150 min 才能补发，另加查证与等待。
- M10 的未核销载荷 60 s 约 117.19 MiB，70 s 约 136.72 MiB，积压 1 天约 164.79 GiB，30 天约 4943.85 GiB。M1 与 M10 分别为 2.592 亿、25.92 亿条持续 30 天不核销的压力边界。另计元数据、索引、暂存、修复审计、WAL、真空和复制。异常关闭仍须审计，30 天数据量不代表硬上限。按预留区 70% 预警、85% 拒绝扩大发布、95% 暂停会增加待核对量的拉取，与实际磁盘保护线取更早者。禁止回收未核对项腾空间。
- 原始摘要新增 64 B 十六进制 `wire_digest` 后，TD 单份按 576 B/行、400 天估算约 1.81 / 18.10 TiB。两列合格属性同消息同刻合并的镜像单份按 80 B/行、90 天约 5.66 / 56.58 TiB。分属两个不同消息则逐行计，另计各段处理进度、截点与查询分片。独立最新值证明按每台设备 384 B 加两个 192 B 属性，单份 M1 / M10 约 73.24 / 732.42 MiB。以上为 [运行设计](p3-operations.md) 相同资源的归属说明，不重复相加。

### 12.3 副本、在途与内存

- M1 从 2 个 eval 副本、每组 2 个 sink 副本起测。生产 eval 2～16，单副本请求 2 核 4 GiB、上限 4 核 8 GiB。sink 每组 2～8，单副本请求 1 核 1 GiB、上限 2 核 2 GiB。稳态最大前端 PG 连接为 `16×28 + 组数×8×8`。滚动副本、迁移与平台任务另算，按池化后的服务端连接和实测排队时间验收。
- MQ-53 用 `副本数×(B+C×M)+每秒单条 NAK 数×300s`。含滚动更新仍限制同时拉取者为 eval 16、每组 sink 8。每个 EVENTS 分区和 TIMERS 按 2 次/s 算 2648，低于 4096。每个 DOMAIN 消费者按 1 次/s 算 876，低于 1024。发布和重算两个独立任务消费者各按 1 次/s 得 460，分别低于 512。SUB 和 SINK 按 2 次/s 分别为 1880 和 1240，均低于 4096。超过该假设先减速、暂停故障依赖，不把全局故障作为单条 NAK。
- 每副本范围双快照按每台设备 1 KiB 加四项各 64 B 关系，M1 约 244 MiB，M10 约 2.38 GiB。M1 单列 1 GiB 范围预算。另算计划、历史段、8 个分区最多 1024 个在途条目、协议解码、工作区和订阅连接。按序列化与解码后字节双限流，内存不足先停止新拉取和新发布。M10 上线前按实测 RSS 调整，简单增副本不会降低每份完整索引大小。
- 状态典型按每键 1 KiB，M10 留两倍余量及一份复制约 40 MiB。每键达到 64 KiB 时单副本载荷约 625 MiB。另计键、脚本、碎片、票据和限流器，禁止挤占 P2 会话和最新值。状态键数及实际字节均纳入租户配额。

## 13. 可靠性

### 13.1 超时、隔离与重试

- 消息处理预算 10 s。目录和授权续期、消费、提交、投影修复、同步指令等待、定时登记、动作、状态回查和反向授权独立限并发，提交剩余预算不足就回滚。禁止在 handler 内睡眠等待重试。整体依赖故障按 MQ-54 暂停对应拉取，持续探测和排空已领任务。
- 后台 RPC 取调用上下文、原动作截止和各接口时限的最早值。IAM 1 s，设备范围 2 s，脚本转换每批 1～16 项、2 s，草稿单例 5 s，发指令 5 s，同步等待为设备应答时限加 3 s 且总计不超过 33 s。业务响应超时不取消原意图。授权回调有专用入站并发且不等待发起 RPC 的事务。
- 普通可恢复故障按原逻辑操作计次，首轮 1 s，之后翻倍至 300 s，每轮加入 50%～100% 抖动。退避写入 PG，释放连接和 goroutine。outbox 遵守 MQ-42 的 30 s 上限与隔离规则。普通业务写出最多 4 次且必须可证明安全，独立协议按各自要求。通知自动含首次共 4 次、人工至多 2 次，sink 实际写出至多 16 次，均不晚于原业务期限。
- 调度、补查与安全取消按其业务义务运行，不能因普通重试次数耗尽就删除等待或未确认信号。轮询按租户轮转，限制单个目标和单一故障源占用。到期后已知未发才记过期，已受理但最终结果未明继续按原键核对。已过动作期限的更正只更新记录。

### 13.2 故障处置

| 故障 | 即时行为 | 恢复依据 |
|---|---|---|
| 目录缺代、设备日志脱档或 IAM 不可用 | 受影响快照失效，暂停求值或派发。已收到的纯回执可先入库，不能据此展开未授权后继 | 补齐连续变更、切换点和授权。旧范围无法还原时显式标出缺口 |
| PG 事务失败或提交响应丢失 | 不确认输入，不发布未持久意图。客户端重试先读幂等记录 | 原 `mid`、业务键、检查点和动作修订。发现冲突按胜出的完整清单继续 |
| PG 已提交后进程退出 | 其他副本可接管，旧副本失去租约后不得改写决定 | 重投查 inbox，动作查租约代次，投影查 PG 修订，原分支不重新选择 |
| Valkey 丢状态或最新值回填中 | 窗口从 PG 恢复，缺最新值或配对证明按未知。禁止用零值恢复活动告警 | 窗口核对单键版本和摘要，最新值核对同槽两键的代次、回填标记、指纹、模型和时间。证据不足不执行依赖该值的动作 |
| scheduler 无法登记、过期或丢通知 | 暂存登记，扫描 `due_at` 已过且未结清项。不得将普通计划按当前时刻补发 | 核对最高版、原始计划时刻和本地等待。cron 用连续序号，日巡检用计划日期 |
| 命令、通知或外发返回不明 | 保留 `UNKNOWN` 和证据，禁止生成新的动作 ID | 查命令、通知、投递或接收方业务键。无确认能力时停在未知 |
| 整组流满或 PubAck 丢失 | 分流背压。只有单目标容量和确定性拒绝能直接归该分支失败 | 核实消息 ID、投递、索引和流上限，先恢复属主再考虑补偿。过期 SUB 记缺口 |
| 执行归档阻塞、DLQ 或保留前沿越过读取点 | 保留原记录与水位，限制新负载，拒绝不明历史直接下发 | 原服务核对连续范围、修订与摘要，再用 §6.12 补偿。不能证明时保留影响区间 |
| 设备上报丢失或被隔离 | 登记缺口并告警。受影响的窗口从缺口之后重新计时，已触发的告警保持 | 自动恢复。能重放的死信另行处理，不撤销缺口，见 §10.5 |
| `EVENTS`、`DOMAIN` 或 `TIMERS` 的流被重建 | 封存旧进度，不再接受这条流的登记，告警。其他分区继续处理，但会变慢 | 核对后执行 `rule source-recovery`，见 §10.5 |
| 跨存储恢复点不一致 | 先关闭派发与订阅写出，保留取证副本 | 还原 PG、比对持久消息及下游结果、重建 Valkey。恢复原始意图和权限后再分租户启用 |

停机先摘就绪，停止新拉取、认领和签发。保留已开始操作的应答与反向核验至排空，45 s 内释放租约和连接，容器宽限 60 s。未提交的消费留待重投，远端已接管的尝试只补记结果。异常终止后以持久状态重新判定所有租约。

## 14. 安全

### 14.1 最小授权与撤销

1. 发布身份只允许直接租户 USER 和 `DATA_SCOPE_ALL`。冻结 `tenant_id,authorizer_id,principal_type,tenant_epoch,principal_epoch,grant_epoch,required_permissions,scope_snapshot`、授权水位及明确的对象和字段边界，禁止保存用户会话、Bearer 令牌或长期可用的下发凭据。托管策略保留真实发布者的 `grant_ref`，服务身份不能替代发布授权。
2. 所需权限由编译器按路径取并集。以分组温控为例，除发布权限外，需要 `device:deviceGroup:read`、`device:device:read`、`data:property:read`、`product:thingModel:read`。设置属性、服务调用、M2M 分别追加 `command:property:set`、`command:service:invoke`、`command:message:send`。转发、订阅和通知各验 `rule:sink:use`、`rule:subscription:use`、`notify:route:use`。场景引用 SCENE 还需 `alarm:alarmPolicy:read`、`alarm:alarmPolicy:publish`、源设备读及 `rule:rule:publish`。告警事件读 `alarm:alarm:read`，平台另验 `alarm:security:read` 及 ALL。启停或调用场景另验目标动作及引用权限。
3. 准备、激活和后台派发复核实际授权。按租户对 `iam.BatchCheckGrants` 合批，每次 1～100 项，每项至多 64 个权限码。读模型最长 5 s，撤权、失联、重连或租户停用立即失效。真实交付前强复核，取当前有效身份、原始授权上限和当前对象范围交集。初次授权保存三项代次，续租和派发逐项传原 `expected_epochs`。响应的租户代次、逐主体代次和共享授权代次必须与原值相等。核对 `uv,pv,org_tree_version`，版本变化后重取范围。停用再开通不得复活旧代任务。已撤销的持久授权需重新批准。
4. 每次派发都验证源仍有资格、绑定未停用、原版本允许继续、目标和权限未扩大。源与目标设备分别冻结 `membership_segment_id`，明确 ID 或产品选择也建立连续成员段。通过 `device.BatchGetRuleScope` 每批至多 256 台、32 组强读取当前 `scope_seq`，多批必须同一水位。目录连续追齐且仍等于该水位、无待生效撤销且所有源、跨设备依赖、父场景及目标成员段一致才可发放许可。局部响应不能推进全量目录。失去连续性即使当前设备又在同一组仍须拒绝。子场景同时验父子授权。Webhook 另验原 APP 及当前密钥版本。命令离线补发、notify 渠道发送和 sink 写出按各自回调复核。实际开始写出的许可从最早一次强读起不超过 1 s。授权过期前已经发出的内容可能在撤权后到达，保留原始时间和证据。
5. 受限访问按当前主体和设备范围过滤后才排序、计数和分页。细节、列表、聚合、诊断、历史、子调用和按 mid 查都复用同一对象检查。仅在单对象可证且字段均获准时返回内容。不可见与不存在统一 `NOT_FOUND`。跨租户、跨应用、被删设备和已变化的组织树没有权限继承。辅助记录为 `restricted` 时不能借 data 的 SERVICE 权限跨范围查询。

设备动作与 command 共用经审核的 `rule_command_targets` 清单，固定租户、产品、物模型或脚本版本、动作类型、属性名、服务 ID 或具体 Topic、清单修订、风险级别、业务幂等键映射、接收端保留期和验收摘要。多属性取最严格项，授权中保存清单修订及摘要。发布检查、初次派发和物理写出均核对原清单版本。缺能力证明按危险且不可去重处理。危险动作需有覆盖重投窗口的设备端持久幂等，无法验证就拒绝发布。明确非危险且无去重保障的动作必须在预览与授权时披露可能重复，未知结果只查证，禁止自动重发。

### 14.2 数据、网络和脚本

| 威胁 | 阻断措施与可核验证据 |
|---|---|
| 伪造因果、重放消息或清空授权 | 受众、网格、kid、签发主体、方法、租户、意图摘要和动作 ID 逐项一致。重放同样受当前权限、期限和业务去重约束。缺因果不得获得更高权限 |
| 越权订阅或脚本输出带出秘密 | 预检列明允许输出的字段，映射前按 schema 裁剪。用户脚本只在隔离的脚本池运行，输出再次校验，禁止改地址、身份与类型。WS 只接受授权 APP 的单次 30 s 票据和受控组 |
| 出站地址被替换、重定向或解析改变 | eval 无公网。sink 按组与目标清单经 `pkg/egress`，测试、重连和实际发送采用同一拨号检查。出站组只有一次性授权材料，不能读取 KMS、IAM 或平台池 |
| 存储或诊断泄露 | 脚本、冻结的敏感材料和凭据经 `pkg/crypto` 信封加密。关联租户、用途、实体 ID 和版本，轮换按密钥版本回读。日志、错误、审计、指标和 span 禁止明文变量、目的地址、票据、原文与回执内容 |
| 以试跑、修复或脚本耗尽共享资源 | 静态成本、内存、队列、并发、运行时间与输出体积各有上限。试跑独立宿主不连接真实动作端口。人工恢复受原权限和剩余期限限制 |

每次发布、撤权、人工重试、放弃、访问敏感诊断、消耗单次授权及订阅状态改变均按 [安全规范](../standards/security.md)留存脱敏审计。内部服务调用用本服务签名，IAM 单独受众。按 [配套接口](p3-integration.md) 和 [部署清单](p3-operations.md) 配置严格白名单，生产启动检测默认密钥、误挂角色和缺失权限。

## 15. 监控告警

### 15.1 指标和 SLO

按 [可观测性规范](../standards/observability.md) 注册，标签仅取固定枚举、分区和工作负载。规则、主键、用户、租户、设备、节点、地址和错误原文禁止作为指标标签。窗口指标由宿主上报，内核不注册全局采集器。

| 指标 | 含义 |
|---|---|
| `iot_rule_engine_candidates{source}`、`iot_rule_engine_duration_seconds{stage}` | 候选数与匹配、冻结、步进、恢复耗时分布 |
| `iot_rule_engine_decisions_total{kind,result}`、`iot_rule_engine_state_total{operation,result}`、`iot_rule_engine_late_seconds{kind}` | 过滤、缺值、命中、冲突、投影修复和迟到量 |
| `iot_rule_scope_lag_seconds`、`iot_rule_scope_gaps_total{reason}`、`iot_rule_catalog_blocked_total{reason}` | 最老未验证范围、缺口和无法安全判断的原因。原因在代码中是类型化的常量，标签由同一份名称表生成，不会归为 `other` |
| `iot_rule_decision_seconds{source,result}`、`iot_rule_first_dispatch_seconds{kind,result}` | 从收到到首次决定、从就绪到首次发起。显式等待另计 |
| `iot_rule_archive_checks_total{result}`、`iot_rule_archive_pending_bytes`、`iot_rule_archive_repairs_total{result}`、`iot_rule_archive_gaps` | 按原记录统计 MATCH、缺失、冲突和未知，独立跟踪待核销字节、补偿次数与未修复缺口 |
| `iot_rule_pending{kind}`、`iot_rule_pending_oldest_seconds{kind}` | 计划登记、信号、授权复核、回执、归档和修复的数量与最老时间 |
| `iot_rule_actions_total{kind,result}`、`iot_rule_attempts_total{kind,result}` | 逻辑动作结果与实际尝试分开，包含未知、过期与被拒绝 |
| `iot_rule_cleanup_rows_total{table,result}`、`iot_rule_guard_rejected_total{reason}` | 固定表集合的清理速率、额度与安全拦截 |
| `iot_telemetry_partition_held{reader,partition}`、`iot_telemetry_partition_stalled{reader,partition}`、`iot_telemetry_reader_lag_frames{reader,partition}` 等 | 遥测日志读者的分区归属、停止前进与落后量，由 `pkg/mq/telemetry` 统一注册，`reader` 为 `rule-eval`。规则读者不转存，没有未决指标，死信与缺口计入下面三项 |
| `iot_rule_source_gaps_total{scope,reason}` | 登记的缺口数，提交后计数。`scope` 为 `device`、`partition`，或表示 `DOMAIN`、`TIMERS` 丢失的 `stream`，后者不影响设备窗口。`reason` 与登记的原因相同 |
| `iot_rule_source_resumes_total{operator}` | 跨越缺口后重新计时的窗口数，按算子区分。离线窗口只计核对后取消的 |
| `iot_rule_source_sealed{stream,durable}` | 已封存、处理结果不能登记的来源，值恒为 1。没有封存就没有序列 |

30 天目标使用 Sloth 配置。对合法、已接收的实时输入，至少 99% 在 500 ms 内完成确定过滤或持久决定。对已获准的就绪意图，至少 99% 在 2 s 内开始首次派发。到界未处理、超时、内部错误计为坏事件，同一逻辑输入只计首轮。主动等待和技术重投在其他指标统计。用分桶界限及到期未决计数校验分母，不能仅从已成功请求的分位数推断。按[验收](p3-acceptance.md)单测排空、归档、健康外发和回证。

### 15.2 告警与排障

| 告警和起始阈值 | 初次响应 |
|---|---|
| `RuleScopeStale` 过期达到 10 s 持续 30 s，或 5 min 内发现缺口 | 比对设备水位与目录，停用受影响副本，校验重建和首末对象段 |
| `RuleDecisionSlow` 5 min 内 P99 超过 500 ms，或 `RuleDispatchSlow` 超过 2 s | 查候选放大、PG 锁、授权、各分区和独立池。暂停放量，确认 P2 基线 |
| `RuleWaitOverdue` 超过原截止 30 s 仍无结论持续 1 min | 比对业务键、代次、登记、timer 水位、迟到和恢复证据。禁止手工伪造到期 |
| `RuleDeliveryUncertain` 首个高风险未知，或普通未知超过 5 min | 先冻结盲重试，按原意图对账。关注命令、已受理通知和来源授权 |
| `RuleCleanupBehind` 过期可删队列持续增长 30 min | 查清理租约、批处理、分区、真空、磁盘和写放大。优先恢复既有合同窗口 |
| `RuleArchiveUnverified` 最老待核销超过 10 min 或字节占预留 70%，`RuleArchiveConflict` 出现任一冲突或未修复 GAP | 核对原发布、查证响应、合批预算、授权和数据保留。仅允许 §10.4 的原始记录限速补发，不能重跑业务 |
| `RuleSourceGap` 10 分钟内登记过缺口，不含人工更换来源代。整个分区为 critical，单台设备与内部消息为 warning | 按原因查死信、处理器隔离或保留期。窗口会自动重新计时，重点是避免继续丢失 |
| `RuleSourceSealed` 任一来源封存持续 1 min，critical | 先核对 NATS 地址，再确认流是否被重建，按 §10.5 恢复 |
| 共用 MQ 告警，最老 outbox 超过 60 s、隔离或新增死信、剩余缓冲不足 | 核实 relay 主租约、分类、消费水位和目标容量。检查独立审计、归档与回证是否仍能推进 |

每项配 `docs/ops/runbooks/rule/<告警名>.md`、看板、告警规则测试和故障演练。日志使用 `pkg/log`，按请求、消息、发布代、执行及动作关联，错误在边界记录一次。异步交付通过 trace 上下文或 span link 关联原操作，跨等待只保存允许的追踪字段。健康探测区分存活、准备和租户局部受阻。依赖短故障不触发重启风暴，启动必须验证版本、基础存储、签名、消费者和索引恢复能力。

## 16. 包结构

同一 `services/rule` Go 模块产出一个镜像。目录为计划路径，公开装配供 allinone 复用。

| 路径 | 职责 |
|---|---|
| `cmd/rule`、`conf`、`server` | `serve / migrate / source-recovery / version`，角色和配置检查，手工装配、探测、生命周期与有序停机 |
| `internal/service` | 生成的 gRPC 适配，subject 与消息解码，错误映射、逐条 ack 和 WS 协议。无业务 SQL |
| `internal/biz/catalog`、`biz/scope` | 版本、绑定、权限、发布任务、修订区间、不可变索引和权限失效 |
| `internal/biz/eval`、`biz/workflow` | 内核运行、提交端口、冲突处理、分支恢复、等待、动作和序号 |
| `internal/biz/delivery`、`biz/subscription` | 目标与投递、索引、消费组、授权、统计和人工核对 |
| `internal/data` | PG 仓储与迁移、outbox、Valkey 和 Lua、生成客户端、脚本适配、加密与限流。外部适配器只在 sink 角色装配 |
| `pkg/ruleengine`、`pkg/cronexpr`、`pkg/latest` | 纯运行时、日历与裁剪读取。网络和数据库实现不进入纯运行时 |
| `api/proto/iot/rule/v1`、`api/proto/iot/event/v1` | 公共资源、内部服务、错误、强类型组件、订阅帧与共享事件。生成代码留在 api |

遵循 `service → biz ← data`。biz 定义领域值、事务、状态快照和动作端口，禁止引入生成 proto、数据库驱动、HTTP、NATS、gRPC 和 Valkey 客户端。跨服务只使用生成客户端或公共事件。`context.Context` 按调用传递，时钟、ID、随机抖动和外部依赖可注入。后台任务由装配层持有并发组、取消和退出路径。

## 17. 测试策略

| 层次 | 必测输入和故障 | 验收断言 |
|---|---|---|
| 纯运行时 | 表驱动覆盖四值条件、时区和夏令时、边界 ±1 ms、去重、超限、零与缺值。生成小图与朴素扫描器差分 | 计划、路由、窗口、摘要和对比稳定，拒绝非法类型、环与越权引用。解析器、图和映射有 fuzz |
| 业务状态 | §6.11 冷柜、A 与 B 独立覆盖、静态成员移出再加入、首次缺报、乱序、同刻冲突、双重取消 | 验证每一步的代次、活动证据、唤醒、输出和虚拟截止。使用可控时钟和屏障，禁止真实 sleep |
| 一致性 | 真实 PG、Valkey、JetStream。分别在 inbox、PG 提交、投影、发布、受理、成功和 ack 前后中断 | 逐 `mid` 核对所有绑定与分支。原执行和动作 ID 不变，旧租约不能回写。Lua 不倒退，删键可恢复 |
| 切换和权限 | 旧目录碰到边界 T，停用与在途下发竞争，IAM 中断、撤权、应用换密钥、失去设备范围，跨组伪造 ID | 未覆盖不得确认，过期许可不能派发。两组、两租户复用连接，正反读写、回滚和清扫均验证 RLS |
| 综合动作 | 同根风扇、通知、对象归档与 HTTP 并行，部分失败和迟到，脚本第二次输出不同，告警信号 `3,1,1,2` | 只重试目标分支，冻结首次结果。可核对受理和送达，明确未知。不绕过抑制和信号顺序 |
| 指令原始终态 | 针对五种终态，补记先到、查询先到、切版和离组夹在两条消息之间。模拟重复 ID、异内容、缺少写出判定、未知写出及缺失终结时刻 | 仅合格原终态按原时刻匹配一次。更高修订保持不退。缺证不生成独立触发或失败补偿。两个绑定各执行一次，各类重投均无新增动作 |
| 实时资格 | 混报一新一旧，资格缺席或 false、整报文补传、模拟、晚到阈值两端及 ±1 ms，阈值调整后重投。在队列中重启 | 只有原本合格的点参与实时判定。旧点不续报、不恢复。历史仅按明确授权无状态转发。模拟零业务写入 |
| 最新值证明 | P2 无证明、值与证明并发更替、单键或两键过期、旧回填、同毫秒同值异源、同源异值、原合格点重投、冻结后废止代次 | 冲突后原毫秒不复活，严格更新且合格才可签发。失效代的待发动作阻断，已交付事实保留 |
| 周期聚合 | 镜像上线前后各 1 ms、跨档缺一段、空窗 COUNT、同毫秒多消息分列写入、逐段阻塞处理链、同轮不同批重试、切点后迟到 | 排序后逐列各算一次。未闭合保持待办，覆盖断裂或空窗未知。首次结算不混用切点，更正只记差异。不得回退普通历史或降采样 |
| 更正任务 | 同一页 `DATA_INGEST_PENDING` 多次、取消与提交竞争、失权、发起人越界、已发布后结果重投、重用旧 read_id 改参数 | 下次调度前没有热循环。失败或取消不发布局部差异，成功只发布一轮。查询及推送只给获授权的本人。旧任务与立即推进不受延后机制影响 |
| 试跑 | 含固定子场景、真实目标引用、虚拟到期和回执，删除历史依赖 | 正式表、outbox、调度、解密、网络、凭据使用和下发计数均为零。独立管理审计仍可查 |
| 告警交接 | 只改 B，A 在 T 前提交 RAISE 或 CLEAR 后分别丢投递。交叉投递 q、r，缺一个序号，再发停用。单独丢最后一条实例变化 | 兼容 q 前缀先结清，r 不越序、不重复。强制停用不误恢复。无后续变化时仍由主动对账发现缺口，反序与回补各只联动一次 |
| 撤权竞争 | 两次轮询间设备离组重入或角色撤销再授，故意丢失广播，命令已入离线队列，通知已受理 | 新成员段和授权代次不可复用。旧意图不能再发，原结果仍可核对 |
| 原始摘要检查 | 先 PubAck 再令原消息过期。分别注入用户读分页为空、错误身份、跨租户、混规则、跨 UTC 日、重复 ID、101 项、查证超时、响应少项、越界或重复 `check_id`、全部 MATCH 却错序、摘要冲突 | 非专用或越界请求均拒绝。错序整批不核销，未知不核销，冲突不覆盖。原消息入 TD 后消费 ack 丢失仍核对为 MATCH，无多余补发 |
| 归档修复 | 复核前后并发补发，分别在去重边界、已发 outbox 清理后第 8 天、未核销第 30 天中断和恢复。清理中断、核销存根缺失及未决 `published_at` 为空 | 窗内零补发，同次重试同编号，原字节和原时刻不变。确认只有一行且没有第二次业务效果。清理须有 MATCH 存根或完整未决记录，先补齐发布证据。30 天缺口须可见有审计，迟到恢复仍有证据 |
| 恢复 | 暂停归档、清理和调度，注入缺分区、缺口、隔离行和跨月重投 | 验证实际清理速率，审计与通知可继续，持久缺口可发现。禁止用新内容重建旧投递 |
| e2e 与负载 | 模拟器加 REST，真实 P2 回归、M1、热点、全命中、出站隔离、风暴与真实通知回证 | 以 [P3 验收](p3-acceptance.md) 的原始输入与预期清单独立对账。每分区单列积压、排空、分位数和不可确认项 |

集成测试使用 `//go:build integration` 与 testcontainers。对真实事务检查条件更新命中、死锁重试、索引计划、分区维护和权限回收。单测加 `-race -shuffle=on`。pkg 与 protocol 至少 80%，biz 至少 70%，变更行至少 80%。覆盖率不能替代故障注入与消息完整性核对。

## 18. 发布与回滚

1. 先部署兼容读取和事件扩展，完成身份、独立账号、流、数据库、DEK、迁移和分区。仅做 expand，保留旧字段、消费者和授权路径所需版本。旧服务能读新消息、新服务能处理旧消息均要验证。缺少因果字段的旧规则来源只能隔离。
2. 建立 data 归档、scheduler、脚本专池与配套服务。先排空并停用旧写者和回填端，撤销旧写权限，断开旧连接。新版 data-writer 以统一 `latest.proof_epoch` 维护同槽证明和合格数值镜像，再滚动 processor 与 API。排清旧消息后逐路由声明可信起点。退回旧写者需作废证明并更换代次。不能给旧消息或缓存批量伪造资格。先建并验证所有 EVENTS 分区的 durable 和下游消费者，记录 RAW 可承诺处理的起始水位。各 eval 预热目录与范围，检查签名、租约和索引，全部就绪前禁止租户发布。不能用真实租户动作进行影子比对。
3. 用隔离租户回放无动作样例，再开放单一低风险动作、受控转发和告警。验证每个分支原 ID、试跑零副作用、两种撤销路径、归档与审计。按租户分批，任一越权、重复真实效果、丢证据或未知结果被自动重发立即停止。
4. 回退先停新发布和危险派发，保留接管、回执、取消、补查与输入保存能力。逻辑回滚按 §6.1 重新发布。镜像回退须能识别已提交格式、任务与等待，否则保留兼容处理器前滚修复。不得删 durable、恢复旧代、清空计时或在生产执行 down。
5. 退役必须确认引用、在途工作、回补、业务保留期和密钥依赖已清零。按[部署与恢复](p3-operations.md)复核权限、网络、可用缓冲、分区及恢复点。旧协议的 contract 迁移另立任务。

## 19. 实现任务拆分

下表每行是可独立验收的实施任务。服务内路径相对 `services/rule/`，公共包与部署路径相对仓库。具体接口和协作顺序以 [P3 入口](p3.md) 与 [共享契约](p3-contracts.md) 为准。

| 任务 | 前置和主要文件 | 完成条件 |
|---|---|---|
| RUL-01 契约与模块 | 合并 P2 后复核差异。`api/proto/iot/{rule,event}/v1`、`go.work`、`services/rule/go.mod`、`cmd/rule`、`conf`、`server` | auth、校验、错误、生成代码、API 兼容、依赖矩阵、IAM 权限清单和本地模块独立构建通过 |
| RUL-02 运行时 | 01，`pkg/ruleengine`、`pkg/cronexpr`、`pkg/latest` | 完成[运行时](rule-runtime.md)任务、无 IO 内核、逐点资格和同槽证明裁剪读、参考实现差分、fuzz 与微基准。覆盖构图和试跑硬上限 |
| RUL-03 存储与消息 | 01，`internal/data/migrations`、`internal/data`、`pkg/mq/outbox`、`apps/iotctl` | 建表与注释、角色和 RLS、分区、选主与退避、inbox、独立业务分类和清理。跨组与保留水位验证通过 |
| RUL-04 控制面 | 02、03、IAM 和 device 范围接口。`internal/biz/catalog`、`internal/biz/scope`、`internal/service` | 草稿、预览、发布、准备、启停、回滚、任务、推送。多副本负匹配边界、取消竞争、10 s 成员变更通过 |
| RUL-05 求值与试跑 | 02～04，`internal/biz/eval`、`internal/service` | 完整提交、状态修订、不可变过滤、权限、依赖和冲突恢复。正式、试跑、对比和诊断的副作用边界均验证 |
| RUL-06 计时和聚合 | 05、[scheduler](p3-scheduler.md)、[data](p3-data.md)，`internal/biz/workflow`、`internal/data`、`pkg/lro`、`pkg/mq/outbox` | 唤醒与取消、首报、错过时刻、日历、整轮截点和分页、修订、差异重算任务、推送、延期步与巡检。丢通知、积压、取消、重启和旧代次注入通过 |
| RUL-07 动作协调 | 05、[指令和脚本](p3-integration.md)，`internal/biz/workflow`、`internal/service` | 固定调用、切换、控制、脚本、手动、Webhook、防环、限流、重试与对账，离线补发再授权通过 |
| RUL-08 告警通知 | 06、07、alarm 和 notify 双向接口。`internal/biz/workflow`、`internal/data` | 托管激活、策略变更、连续信号、风暴与结果修订、通知授权和回证。拒绝过时和伪造意图 |
| RUL-09 转发和订阅 | 03、04、07，`internal/biz/delivery`、`internal/biz/subscription`、`server` | 完成 [sink 与订阅](rule-sink.md) 任务，受控出站、每组接管、单次授权、组确认与 WS、单目标故障隔离 |
| RUL-10 查询与归档 | 05～09、data。`internal/service`、`internal/data` | 按 mid、版本和执行查轨迹，摘要更正与脱敏、逐条核销、原字节补发、七天清理与三十天缺口、有限授权查询和积压恢复演练 |
| RUL-11 上线与观测 | 01～10，`configs`、`deploy`、`apps/allinone`、`docs/ops/runbooks/rule` | 装配、证书、分组、Ingress、权限、网络、开关、探测、告警、看板与回退演练。allinone 不扩大生产外发权限 |
| RUL-12 验收 | 11，`test/integration`、`test/e2e`、`test/load`、`test/chaos` | 按 §17 与阶段验收检查事实清单和失败证据，记录实测容量和剩余约束。执行 `make ci` 及相应集成和专项任务 |

每个实施任务单独建立改动记录，涉及新依赖说明许可证和理由。共用契约扩展、IAM 权限、生成、配置和相应测试随生产者和消费者一起交付，不能只在规则服务内模拟通过。

## 20. 开放问题

设计阶段已为下列取舍明确实施依据。没有需要等待用户选择才能继续的业务分支。

| 问题 | 本期决定 | 重新评估条件 |
|---|---|---|
| 每条输入是否都要写 PG | §6.5 区分可由不可变事实重算的过滤与必须保留的决定 | 需要逐条无命中解释时先扩诊断预算，并重测全量写入 |
| 发布能否复用旧状态 | 以实际对象和连续有效语义判断。变更覆盖只重置受影响对象 | 需要跨状态算子迁移时另定义迁移协议和回退 |
| 如何看待外部结果未知 | 保留未知，按原业务键核对。无证据不重发 | 新目标能提供有界且可验证的幂等与查询语义时再放开 |
| 何时扩展存储与计算 | 先验收 M1、满负载放大、长期留存和清理。M10 只做 P5 规划 | 按实测 CPU、磁盘、同步复制、索引和恢复时间做分片决策，不能破坏每租户提交边界 |
| 后续能力 | P4 [影子动作](p4-device-ops.md)和 [Jobs](p4-jobs.md)，P7 资产，P8 边缘。跨流时序、动作效果验证和可移植规则包另立设计 | 出现具体业务约束并具备可验证输入与能力版本后再扩展 |

## 21. 评审记录

| 日期 | 状态 | 需复核的证据 |
|---|---|---|
| 2026-12-27 | 初稿，待评审 | [0239](../0239-p3-detailed-design.md)。重点审查目录切换、授权撤回边界、动作与回执、保留容量和混合负载。实施阶段提交真实压测、故障注入、升级回退与安全验证报告 |
