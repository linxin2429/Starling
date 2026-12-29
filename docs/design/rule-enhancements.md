# 规则引擎新增能力详细设计

| 项目 | 说明 |
|---|---|
| 范围 | [路线图](rule-roadmap.md) 01～20 及三个专题仍为提议。[0309](../0309-rule-enhancements.md) 仅实现 R0 兼容基础，默认关闭 |
| 基线 | 2026-12-29，`477a1252`。[总体设计](../architecture/platform-design.md) §0、5.9、6，[P3](p3.md)、[规则服务](rule.md)、[统一运行时](rule-runtime.md) |
| 责任边界 | rule 负责计划、状态与决定，data 负责可读的历史证据，command 负责命令证据。业务所有者和架构组待评审 |
| 记录 | [0305](../0305-rule-enhancements.md)，[决策索引](../adr/README.md) 0016、0049～0053、0068、0073～0075 |

## 1. 要解决的问题

冷柜 A、B 每分钟上报 7 ℃。将默认阈值由 8 ℃ 改成 7 ℃，B 仍使用设备覆盖的 6 ℃。运维人员需要在发布前看见 A 新增的制冷指令和同时关机的另一条规则。批准后只让 A 试用新版本，要能证明 B 原来的等待没有重置。事后要分清系统计划启动、设备已应答、现场温度已下降三件事。

从[现有试跑](../../pkg/ruleengine/simulation_test.go)出发，设计分三部分。表内顺序用于说明前置条件，业务优先级以路线图为准。

| 评审问题 | 设计入口 | 必须交付的验收证据 |
|---|---|---|
| 哪些设备会变，如何解释 | [编排与验证](rule-authoring.md) §1～4，04、09、10、12、18 | 同一批事实可重复得出新增 A，能沿节点、版本、成员段查到来源，受限读者看不到隐藏目标 |
| 哪些时间条件成立 | [流式求值](rule-streaming.md) §1～6，01、02、14、15、19 | 两个滑窗、会话桥接、异设备关联、泵的反证、两种触发顺序和机组分母均有确定答案与占用上限 |
| 怎样扩展并复用图 | [编排与验证](rule-authoring.md) §5～7，05、06、07、17；[执行与控制](rule-control.md) §1～2，03、16 | 类型与单位错误可定位，导入仅产生草稿，乱序回执只放行一次，检修期无过期补发 |
| 何时允许真实控制 | [执行与控制](rule-control.md) §3～5，11、13、08 | 旁路只记录意图，重叠范围每对象只选一版，无归属证明的观测不能宣布达标 |
| 工具能代做什么 | [编排与验证](rule-authoring.md) §8，20 | 工具链只能生成可审查材料，缺单位或目标时留下明确待填项 |

### 1.1 非目标与兼容线

- 不做控制台、通用数据库入口、租户插件宿主、任意循环或自动裁决冲突。P4 的影子、Jobs 和报文重算仍归原服务。P7 资产、P8 离线执行需另外验证。
- 沿用 P3 受理与实际交付的区别。既有 `format_version=1`、单入口单有序窗口、`EACH/ALL_SUCCESS`、周期聚合、全量发布和试跑限制保持原义。保留 [P3 未验项](../ops/p3-acceptance.md#未验项)。下文数值除引用 P3 外均是拟议的准入上限或验收工况，尚无生产实测。
- 继承 [ADR-0049](../adr/0049-p3-rule-execution.md) 的 PG 提交点和 [ADR-0050](../adr/0050-p3-signals-and-delivery.md) 的逐目标交付。不把 SQL 或 CEP 输出再发回 EVENTS。新增的读取凭证与作用范围切换分别见 [ADR-0073](../adr/0073-rule-observation-cuts.md)、[ADR-0074](../adr/0074-rule-scoped-execution.md)。

## 2. 先约定不能发生和最终要发生的事

| 协议 | 不变量 | 活性及必要条件 |
|---|---|---|
| 窗口与否定条件 | 整个截点的页和采样覆盖齐备后才可断言没有达标。迟到更正不产生第二个动作 | 页齐或截止已持久化时，持续可用的结算器最终给出结果或明确缺口 |
| 会话 | 截点内恰隔一个 gap 的桥接点不能被提前封口拆成两次输出，重复点不能重开已结束的会话 | 末点后一个 gap 已有完整前缀且持久待办可处理时，每个最终分段都能结算 |
| 复合与群组 | 按对象的有效修订去重，过期代不贡献。状态从未满足到满足只产生一次意图 | 已提交的贡献与待办可重读时，结算最终追齐当前代 |
| 连续组窗 | 结果按逻辑窗口顺序生效，不能先应用恢复、再补开旧告警。成员变更后不得凭旧快照取得新的发送许可 | 最早缺失窗被补齐或记为到期缺口后，已就绪的后续窗最终推进 |
| 汇合 | 只有不同的已选分支满足各自门槛才能计票。成功、部分成功和未决出口互斥，已封口不重开 | 达到门槛、全部定案或到期后，持续可执行的收尾步骤最终封口 |
| 材料、旁路与导入 | 撤销、换代或取消后旧工作不得覆盖新结果。缺片不发布完整比较，验证任务不能生成正式意图 | 完整且仍有效的材料最终可见，取消或超期后旧结果保持不可见 |
| 分批 | 同一绑定、设备、时刻最多一个版本。范围外不切换，暂停后不得提交尚未决定的批次 | 准备完成并通过复核的批次最终切换或因竞争失效。已提交的区间在副本恢复后可查 |
| 派发与检修 | 领取后发生检修、成员断段、依赖替换或撤权，旧材料不能取得新许可 | 持久待办经复核后最终放行、阻断或过期。已发出的字节不承诺召回 |
| 效果 | 只有新鲜、完整且唯一归属的后续采样可作结论。命令应答、重投和历史补传均不能充当它 | 观测窗截止且可对账后，最终有独立的效果结论，包括证据不足 |
| 影响范围 | 任何可能在窗内写出的竞争命令都必须先持久登记。封闭后不能追加入窗的登记，旧写者未退役时不签发唯一性证明 | 有界时钟已越过窗尾、所有写者兼容且主库可持续核对时，待查范围最终封闭 |

无条件保证的是不变量。网络永久中断、数据库永久不可写、调度永不发生时不承诺进度。下文模型对已持久化工作明确公平性，未假定设备一定上报或依赖一定恢复。

## 3. 架构与交接点

```mermaid
flowchart LR
  G["apigw"] --> S
  M[["EVENTS / TIMERS / TASKS"]] --> S
  subgraph RULE["services/rule · eval"]
    S["service 校验与转码"] --> B["biz 目录、任务与执行"]
    D["data 事务、依赖适配"] --> B
    B --> C["pkg/ruleengine 纯编译与步进"]
    B --> V["隔离试跑宿主"]
    V --> C
    V --> R["虚拟时间、意图记录器"]
  end
  D --> P[("iot_rule · 决定和待办")]
  D --> A["data-api 事实页"]
  D --> I["iam / product / device"]
  D --> T["scheduler"]
  D --> H["command / alarm / notify / sink"]
```

R0 保持 [RuleDefinition](../../api/proto/iot/rule/v1/definition.proto) 的 `format_version=1`。Rule 和 RuleVersion 另有可选 `advanced_definition`，使用独立消息 `AdvancedRuleDefinition`，格式固定为 2，所需能力为 `runtime/2`。草稿最多含一种定义，可暂缺，发布恰有一种。两代图共用 P3 触发、参数、读取、入口、节点和守卫。`StreamPlan`、转换、汇合策略、日历与效果要求留给后续增量。

第二版图在旧定义字段中留空，禁止裁图。升级或更新须显式指定新字段、整图和匹配的 etag。预览、发布、回滚和启用涉及第二版时，客户端按所选版本和草稿回传已理解的能力摘要。停用保留原有权限和修订校验。部署顺序见[升级手册](../ops/p3-upgrade.md#54-第二版规则的准入与回退)。

1. [编译](../../pkg/ruleengine/compile.go)先对稳定节点 ID、端口、类型、单位、读取资格、能力和最坏展开量做检查。规范计划含语义版本、冻结依赖、日历、绑定参数和输出契约。摘要覆盖有序分支及顺序敏感的表达式，排除布局。证据语义或关联键变化换状态代。旧图继续走原编译器，计划缓存不能共享租户快照。
2. [候选索引](../../pkg/ruleengine/index.go)按租户、类型、对象、字段求并集。索引和计划必须是同一目录代。正式和旁路各自去重。执行端只取当前授权内的声明字段。试跑接收值副本，禁止持有正式服务容器。输出是有类型的状态变化、等待和意图，不能直接做 IO。
3. [工作流仓储](../../services/rule/internal/data/workflow)在原输入事务中按租户、目录与绑定、对象头、等待、配额、序号的固定顺序核修订。状态与需恢复的意图或完整异步待办同提交。不存在依赖或状态影响的纯过滤仍按原路径确认。分组锁序还需按组 ID 排序，单事务不得跨租户。在锁外做远程调用与编译，冲突后按原材料重算，最多 3 次后交给原消息重试。
4. 跨步骤保存有界的键、摘要、修订和下一步。租约代与状态修订同时命中才允许回写，结果未知先按业务键查证。状态与游标增加独立格式头 `rstate/2`、`rcursor/2`，保留[旧读者](../../pkg/ruleengine/checkpoint.go)的格式和完整性校验。Valkey 仍为可丢投影，失效回源 PG。恢复旧工作时不能从当前值重造缺失的历史。

### 3.1 验证工作和正式执行分开

```mermaid
sequenceDiagram
  participant U as 操作者
  participant R as rule
  participant P as 规则库
  participant Q as TASKS
  participant H as 只读依赖
  U->>R: 固定版本、对象、请求 ID
  R->>P: 验权后写任务、配额、审计与 outbox
  R-->>U: 提交后返回任务
  P-->>Q: relay 发布步骤
  Q->>R: 可重投的 task_id 和 step
  R->>H: 锁外按固定快照取数
  alt 步骤仍有效
    R->>P: 校验授权代、修订与片号，保存进度和下一步
  else 旧代、重复或取消
    R->>P: 核对已存位置或登记收尾
  end
  R-->>Q: 仅在事务结果已知后确认
```

```mermaid
stateDiagram-v2
  [*] --> Queued: 创建回测任务
  Queued --> Running: 领取首步
  Running --> Running: 采集、校验、比较
  Queued --> Canceled: 取消
  Running --> Canceled: 关闭可见代并收尾
  Running --> Failed: 超限或永久错误
  Running --> Succeeded: 核齐清单与报告
  Failed --> [*]
  Canceled --> [*]
  Succeeded --> [*]
```

任务完成表示报告生成成功。证据质量单列 `COMPLETE / PARTIAL / UNREPLAYABLE`，明确的缺失区间可进入完整报告，计划外丢片不能宣布报告完成。取消与任务 Apply 争同一锁。已发布的报告在撤权后不可读。模板、用例、日历均为不可变内容加修订引用，创建和替换是一次带 etag 的租户事务，无后台激活状态。真实生效必须经过原发布协议或[分批状态机](rule-control.md)。

## 4. 对外与内部契约

下表为拟议增量。沿用 `iot.rule.v1` 和 `/api/v1`，R 代表 `rules/{rule}`。只有表中明确为已有的方法可按当前版本调用。新增消息按 API-120～123 具名声明 auth、权限、protovalidate、字段敏感级别和资源名。主体权限和数据范围同时校验。对外租户从 principal 取，内部校验服务身份、显式租户与原授权。读操作不接受客户端指定的执行模式或伪造来源。

| 方法与路径 | 权限 | 最小输入与返回 |
|---|---|---|
| 现有 `ListRuleComponents`，`ValidateRule/PreviewRule/TestRule` | 原 `rule:component:read`、`rule:rule:validate/preview/test` | 补充静态模式、兼容性与预算。保留原字段、试跑及重试语义 |
| `ValidateRuleCandidate/PreviewRuleCandidate/TestRuleCandidate`，POST `R:validateCandidate/:previewCandidate/:testCandidate` | 分别沿用校验、预览、试跑权 | 内联候选与已保存草稿互斥，不持久化。逐项核权，返回诊断、预览摘要或受限的试跑轨迹 |
| `DescribeRulePlan`，POST `R:describePlan` | `rule:rule:describePlan` | 候选、模型与绑定引用 → 端口、来源、错误及可用组件 |
| `AnalyzeRuleConflicts`，POST `R:analyzeConflicts` | `rule:rule:analyzeConflicts` | 计划摘要、时间段 → 可见冲突、见证与覆盖边界 |
| `ListRuleReferences`，GET `ruleReferences` | `rule:reference:read` | 资源名、修订、拟变更摘要 → 引用路径与兼容原因 |
| `ListRuleTraceEntries`，GET `ruleTraceEntries` | `rule:execution:read` 及明细权 | 对象、时间、消息或执行 ID → 有来源的证据链 |
| `GetRuleCost`，GET `R/cost` | `rule:rule:read`，实测另验执行读权 | 版本与统计区间 → 估算、实测与热点 |
| `BacktestRule`，POST `R:backtest` | `rule:rule:backtest` | 版本对、材料或时间与对象 → `ruleBacktestTasks/{id}` |
| `Get/List/CancelRuleBacktestTask`，GET 资源或集合、POST `:cancel` | `rule:backtestTask:read/cancel` | API-72 字段、质量、分母与缺口。`ListRuleBacktestDifferences` 读其 `differences`，同读权并复核原对象 |
| `Create/Get/ListRuleCase`、`Create/Get/ListRuleTemplate`，POST 集合、GET 资源或集合 | `rule:case:create/read`、`rule:template:create/read` | `ruleCases` 和 `ruleTemplates`。创建修订带父引用、etag 和内容，返回新名、摘要和兼容要求 |
| `ExportRuleTemplate / ImportRuleTemplate`，POST `ruleTemplates/{id}:export`、`ruleTemplates:import` | `rule:template:export/import` | 单份受限材料或导入记录名。另验全部读取或草稿创建权。重绑沿用 UpdateRule 与 UpdateRuleBinding |
| `Get/ListRuleTemplateImport`，GET `ruleTemplateImports/{id}` 或集合 | `rule:template:import` 及草稿读权 | 仅原申请人可查。按原请求 ID 或包摘要查导入记录，单项返回映射、草稿与逐槽差异 |
| `Create/Get/ListRuleCalendar`，POST 或 GET `ruleCalendars`、GET 单项 | `rule:calendar:create/read` | 时区、班次、覆盖与父修订 → 版本。预览随 PreviewRule |
| `SetRuleMaintenance`，POST `R:setMaintenance` | `rule:rule:setMaintenance`，缩短另验 `rule:maintenance:revoke` | 绑定、区间、控制修订、理由 → 新修订。受影响待办按执行读权查询 |
| `Create/Get/ListRuleShadow`，POST 或 GET `R/shadows`、GET 单项，`StopRuleShadow` POST 单项 `:stop` | `rule:shadow:create/read/stop` | 候选、显式设备、抽样和截止 → 会话、进度与缺口。按 `differences` 子集读差异 |
| `Create/Get/ListRuleRollout`，POST 或 GET `R/rollouts`、GET 单项 | `rule:rollout:create/read` | 草稿 etag 或历史版本、批次、基线和预览摘要 → 冻结候选摘要与计划修订。GET 单项查批次明细，GET `R/effectiveVersions` 按对象和时刻分页查实际版本 |
| `Advance/Pause/Resume/Revert/CompleteRuleRollout`，POST 计划 `:advance/:pause/:resume/:revert/:complete` | `rule:rollout` 加对应动词，扩围、回退另验发布、回滚权 | etag、批序、原因 → 控制修订，涉及切换时返回现有 RulePublishTask |
| `GetRuleEffect`，GET `ruleExecutions/{id}/actions/{action}/effect` | `rule:execution:read` 及指令、观测读权 | 验证要求、独立结论、证据修订和不足原因 |

表内斜线列出各方法各自的权限动作。普通列表先过滤当前可见范围，再按稳定主键分页，默认 20、最多 500，支持 skip ≤ 10000。证据和明细只用绑定查询与范围摘要的不透明游标，按时间与 ID 排序。变参令牌拒绝，目录换代要求重新查询。

**重试与下载。** 遵守 [API-80～83](../standards/api-design.md) 和 [apigw §8.6](apigw.md)。已认证的非 GET 请求带 `Idempotency-Key` 时，由网关按主体和路由等维度独立处理，不转发该头。rule 以租户、方法和消息体 `request_id` 去重。两层记录均为 24 h，业务唯一键独立保留。

- 网关可以直接回放普通响应。新增变更方法只回可安全重放的资源名、任务引用、修订或摘要。表内进度、差异、批次对象和其他受限明细通过 GET 重验当前权限与范围后读取。禁止将样例正文或临时秘密放入幂等记录。
- 导出、候选校验、预览、试跑、计划描述与冲突分析等新增 POST 的受限结果字段声明为非 `INPUT_ONLY` 的 `SENSITIVITY_SECRET`。两层只留必要的主体、键、请求摘要、完成标志和审计引用，不存正文。成功后同键返回 409 和 `completed_not_replayable`，重新获取使用新键和新请求 ID 并重新验权。`outcome_unknown` 先核实原业务结果，再决定是否换键。实施时检查生成的路由与服务均执行不可回放策略，覆盖已完成后撤权再试。

`INVALID_ARGUMENT` 返回字段诊断，`ABORTED/CONFLICT` 要求重取摘要，`FAILED_PRECONDITION` 区分证据缺失、能力未就绪和版本不兼容，`RESOURCE_EXHAUSTED` 带预算维度，`UNAVAILABLE` 仅表示依赖暂不可用。缺权限为 `PERMISSION_DENIED`，单对象不存在或不可见统一 `NOT_FOUND`。新 reason 实施时在各域 errors.proto 与中英文目录登记，本文诊断标签不占用线上错误码。

**内部交接。** 新增 data 的事实页方法和 command 的影响范围查证，扩展 `GetRuleCommand` 返回可选的终态时钟证据。具体字段、权限、超时及幂等见[流式 §1](rule-streaming.md)和[效果 §5](rule-control.md)。仅 rule 的服务身份可调，内部签名与受众不共享，不注册 apigw。组目标扩展 alarm 的 GetSignalTarget 和 ApplySignal，增加仅 alarm 可调的 `rule.BatchCheckGroupSignals`。组对象也要贯通原信号查询、补齐、历史与通知复核，见[流式 §5](rule-streaming.md)和 [ADR-0075](../adr/0075-rule-group-signals.md)。未登记的工单适配器不能上线。

## 5. 数据模型与保留

```mermaid
erDiagram
  rule_version ||..o{ rule_reference : "依赖"
  rule_binding ||..o{ rule_rollout : "计划"
  rule_rollout ||..o{ rule_version_range : "设备例外"
  rule_version ||..o{ rule_version_range : "选版"
  rule_binding ||..o{ rule_settlement : "有序输出"
  rule_execution ||..o{ rule_join : "汇合封口"
  rule_action ||..o| rule_effect : "效果"
  rule_validation ||..o{ rule_material_part : "分片"
  rule_validation ||..o{ rule_difference : "可见结果"
  rule_library ||..o{ rule_reference : "模板和用例"
```

以下为拟议逻辑关系。PG-12 必备列、UUIDv7、UTC、表列 COMMENT、RLS 与强制 RLS、无物理外键。所有唯一键和索引均以前缀 `tenant_id` 隔离，修订用正 bigint，删除或重建不复用代次。平台扫描仅通过 PG-28 已登记或新增登记的最小候选列，逐租户在 `pkg/db` 事务中处理。

| 属主与表 | 键、内容及查询 | 生命周期 |
|---|---|---|
| rule 的 `rule_version / rule_reference` | 扩展格式、能力集、计划摘要、节点、方向、资源和字段路径。按资源类型、ID、修订反查 | 与版本、有效区间及未决引用共同保留 |
| `rule_library` | 类型、逻辑 ID、修订唯一。模板、脱敏用例和日历独立授权，按类型、名称、标签检索 | 引用固定修订，显式退役后无引用才清扫 |
| `rule_template_import` | 记录 ID 唯一，非空 request_id 另设唯一索引，按申请人和内容摘要查找。保留草稿映射和差异，不存原包 | 与新草稿同事务，至少保留 30 天且覆盖所有未完成重绑 |
| `rule_validation / rule_material_part / rule_difference` | 回测任务或旁路会话 ID 唯一，含快照上界、状态、代和过期时间。子项按工作 ID、代、片号或差异序号唯一，密封投影与摘要分列 | 未封存暂存与采样材料结束后 24 h 内清除，报告和任务 30 天。另存用例仅保留经核准的脱敏字段 |
| `rule_settlement` | 按[流式输出键](rule-streaming.md)唯一。read_id、范围修订、连续页号、截止、状态与结果。未决按下次尝试时间和 ID 扫描 | 原结果至少 30 天，原始点只留有界工作集，完成后清扫。去重水位晚于可接受重放界才可回收 |
| `rule_state / rule_wait / rule_join` | 原状态头、代次和等待；汇合按执行和完整路径唯一，含目标票数、已选项与出口证据 | 已封口也须等全部派发、迟到回证和核销义务结束 |
| `rule_rollout / rule_version_range` | 计划含冻结候选 ID、定义、依赖、范围、控制修订与批序。绑定、对象、成员段、起点唯一，维护互不重叠的半开区间。每次变更锁同一绑定和对象头，按起点倒序定位 | 至少覆盖重投期与所有历史引用，保留原对象授权依据 |
| `rule_maintenance / rule_effect` | 绑定、控制修订唯一，保留生效区间与历史段；效果按动作唯一，含命令、观察窗、证明和结论修订 | 沿用原动作与历史授权索引，效果过期先终结再清扫 |
| data 的 `rule_observation_read` | read_id 唯一，参数摘要、截点、覆盖、授权代、有效期；既有 TDengine 事件表及合格镜像追加证据列 | 轮次到期后拒绝续用，身份保留 30 天，历史遵守原 KEEP |
| command 的 `command_effect_span` 与原命令终态 | 命令、尝试、控制域唯一，按产品、设备、控制域与起点查交集。范围行保存不可倒退的封闭上界。终态冻结时钟来源、可信度和 UTC 误差上界 | 未决及可能影响的段不得清除，缺失范围登记缺口并阻断唯一性证明 |
| alarm 的组目标 | 既有信号与实例键扩展组类型。对象列互斥，实例索引含对象种类，信号另记组证据 | 与策略、未决信号和历史可见性一致 |

```mermaid
erDiagram
  event {
    timestamp ts PK
    varchar mid PK
    varchar source_epoch
    int source_partition
    bigint source_seq
    bool rule_eligible
    bigint thing_model_version
    int receive_sub_ms
  }
  rprop_pid {
    timestamp ts PK
    varchar mid PK
    int source_partition
    bigint source_seq
    bigint thing_model_version
    int receive_sub_ms
    varbinary point_evidence
  }
```

图中仅列与本次相关的列。TDengine 子表、标签和原复合主键不变。新增证明按版本和列序号有界编码，逐点来源与该行同时写入。[MirrorColumns](../../services/data/internal/biz/schema/mirror.go) 已用 5 个固定列和 3 个标签。按 TD-49，原数值列最多 4088 个，再加模型版本、接收余量、逐点证据三列后最多 4085 个。逐产品、逐存储档位按累积 schema 计入废弃列、变长字段最大编码和开销。列数含标签 ≤ 4096，行宽仍须小于项目的 40 KiB 预算并满足 48 KB 硬限，标签 ≤ 128 个且总长 ≤ 16 KB，单条 SQL ≤ 1 MB。

扩展前先预检镜像及事件表，未通过或 DDL 未齐时维持 P3 写入，拒绝依赖新增证据的严格读取与效果声明。启用后物模型发布也要预留证据预算，禁止写入失败时跳过证明或推进完整前缀。验收同时覆盖 4085 和 4086 列、列数合格但行宽超限及部分档位升级失败。继续使用 P3 的 Valkey 投影前缀与单写者，不新增跨服务直读、S3 权限或桶。按业务归属接入 [P4 清除](p4-purge.md)，清除栅栏生效后不得被旧任务回填。

## 6. 事件、可靠性与安全

| 链路 | 交接、重试和隔离 |
|---|---|
| 现有 EVENTS、DOMAIN、TIMERS | processor 按原上行键冻结新增来源，data-writer 写完证据再推进前缀。rule-eval 复用原 durable、inbox 与等待登记，按原规则确认。组事件沿用 `dom.alarm.instance.changed` 的连续序号与受控回读。缺能力的消费者不得静默忽略新对象 |
| 新增回测任务 | TASKS，`task.rule.backtest`，`iot.rule.backtest.step_scheduled.v1`，TaskStep，outbox ID 作消息 ID。独立 `rule-task-backtest`，B/C/M=8/2/1，AckWait 30 s、处理 10 s、MaxDeliver 5、MaxAckPending 512。按 `(task_id,step)` 条件写，终态或旧步核实后确认。超限按 MQ-49、50 隔离，不裸重放 |
| 发布、旁路与内部待办 | 批次复用现有发布任务与本人可见性。旁路为有截止的诊断会话，按 PG 租约和心跳收尾。结算、效果和补充读取在原待办扫描池中独立限额，按到期索引领取，失租不回写。无新设备级 subject |
| 提示与审计 | 回测沿用 ADR-0036 的任务可见性与 `rt.{tenant}.task`，按 API-73 校验权限，提示只含任务进度。报告证据另逐对象验权。创建、取消、变更范围、导入导出、敏感读取、检修和放量以业务事务写审计 outbox，禁止正文入审计 |

读请求按原 deadline，在剩余时间内用相同键指数退避加抖动。事实页暂不可用时 1 s 起、最大 30 s，到业务截止转未知；当前授权失效立即阻断。系统性 NATS 或 PG 故障暂停拉取，进程恢复先查步骤、目录、待办和原业务键。Valkey 丢失从已提交修订重建。定时器早到、重投或旧版本替换均核实等待代、计划时刻和证明。派发已经写出但结果不明只查证。实施同步登记 MQ-32、消费者、NATS 账号授权、push 方法、内部主体、死信处置和观测清单。

| 威胁 | 控制和验收 |
|---|---|
| 伪装与越权 | 不接受请求中的租户或自报的资格。长期自动化、扩围和授权限本租户直接 USER、DATA_SCOPE_ALL，排除代租户。原授权上界与当前全部权限取交集，三代次与成员段连续。按 ADR-0052 区分匹配租约和一次性派发许可，缩权后重入不复活旧工作 |
| 篡改与抵赖 | 核对内容摘要、资源修订、步骤号和不可复用的段号。对原请求、读界、放行和结果修订留审计索引。匿名化的例子不能作为正式输入。换页期间替换对象，后到的旧应答必须失效 |
| 数据泄露 | 所有投影先裁字段，按当前主体复核再返回。原记录与脱敏材料分表，敏感材料经 `pkg/crypto` 信封加密。禁止日志记录地址、原文、用户输入表达式和密钥。不新增租户网络出口；脚本只进 script-runner，试跑只用夹具 |
| 资源耗尽 | 编译和使用时都核预算。校验与旁路有独立信号量，批量读取按租户公平调度，额度不足拒绝新工作。不能靠丢弃否定证据维持吞吐。工具身份不能升级到发布者 |

## 7. 容量、观测与故障处置

保持[运行时 §3.2](rule-runtime.md)全部上限，包括单图 64 KiB、64 节点、128 边、调用深度 4、并行宽度 8、每绑定 16 个动作、单输入最多 64 个绑定和 128 个动作。单键检查点 64 KiB、排序队列 128 项，冻结投影和中间值各 32 KiB。窗口截点的页另计任务预算，不可借分片规避单键限制。申请时先在租户事务预约，终结按唯一工作 ID 释放，孤立预约在核对任务终态后回收。

| 工况 | 估算与瓶颈 | 验证方法 |
|---|---|---|
| 平台 100 万连接、峰值 10 万条/s | 若新有状态计划占 1%，每秒 1000 条，每条影响 2 键、平均改写 2 KiB，纯状态写约 3.91 MiB/s，未含 WAL、索引和动作。10 万活动键约 195 MiB，按上限约 6.1 GiB | 保持 P3 基线不变，逐档增加热点、乱序和分组重叠，测每键锁等待、PG 事务、写放大与副本滞后 |
| 每分钟 10000 个设备窗 | 100 台一批至少 100 批/分钟。若每设备 120 点，共 120 万点，按 512 项一页，至少 2400 页/分钟（逐批取整），高峰可能同秒到期 | 先按计划和同源集合合批，读取量按原始行和字节双限。观察到期队列排空与 data-api 常规读 P99 |
| 旁路与回测 | 每副本捕获队列上限 8 MiB。按 512 B/项可容纳 16384 项，1000 项/s 时约 16 s。单租户并发回测 2 个、旁路 1 个，每项工作输入 8 MiB、结果与暂存合计另限 16 MiB | 以满队、副本失联、慢页和取消竞争验缺口及隔离。历史结果占用须另设租户总预算，建议起点 256 MiB，拒绝超额而非提前删证据 |
| 控制与派发 | 1000 个同秒到期键，每键 3 个分支，最坏 3000 项，提前汇合仍须保留兄弟占用。每秒 100 次写出、每次 256 B 的影响登记每天约 2.06 GiB | 独立测命令原路径与加入写前登记后的延迟、跨产品竞争和清扫。检验单一热点组无法靠加副本消除串行瓶颈 |

先用现有 rule-eval 规格和 2～16 副本。按相同数据、负载、机器和预热条件做开关对照，测 30 min 并排空，保留原吞吐、正确性与资源检查。沿用 [rule §15](rule.md) 的 30 天 SLO，合法实时输入 99% 在 500 ms 内完成过滤或持久决定，已就绪意图 99% 在 2 s 内开始派发。另列逻辑截止到证据可读、可读到实际结算的延迟，不能用较早登记待办的时间替代。新目标须在生产画像下另行定标。

拟在现有 `iot-rule.json` 看板增加下列面板。标签仅允许枚举，租户、设备、计划、节点与原文只通过有权查询的业务记录定位。沿用原健康探测，启动检查目录格式、身份、流和依赖能力。不兼容的实例不能承接相关租户，局部故障不触发全局重启。

| 指标与告警 | 起始阈值 | 当班动作 |
|---|---|---|
| `iot_rule_settlement_oldest_seconds{stage}`，RuleSettlementStalled | 到达预计截点后积压超过 60 s 持续 5 min | 对照 U、R、E 与覆盖缺口，暂停扩围。不得跳过首截点 |
| `iot_rule_validation_gaps_total{kind,reason}`，RuleValidationGap | 5 min 内有新增 | 核对采样租约、尾界和分母，不把报告作为放量依据 |
| `iot_rule_state_bytes` 直方图、`iot_rule_budget_rejections_total{kind}`，RulePlanOverBudget | 运行时拒绝首次出现 | 隔离受影响键，核对行宽、期限、速率与估算，缩小范围后重验 |
| `iot_rule_selection_conflicts_total{reason}`，RuleSelectionConflict | 发现任一重叠区间或越代提交 | 停相关租户放量，核目录上界、发布代、原决定和成员连续性 |
| `iot_rule_effects_total{result,reason}`，RuleEffectProofLost | 新出现登记缺口或时钟越界 | 停用该控制域的效果断言，核写者版本与设备采样证据 |

每项实施时同时写告警规则、`docs/ops/runbooks/rule/` 处置手册、低基数指标初始化与告警测试。区分模型反例、仿真结果、集成证据和实际送达。

## 8. TLA+ 模型

从根目录执行 `make tla SPEC=rule-enhancements`。每行独立检查。状态数为 TLC 遍历的不同状态，不相加。下列每种被移除的保护对应一条 `.violation.cfg`，实现须把这些交错写成 Go 测试或故障注入场景。

| 模型与规模 | 不变量与活性 | 反例及回归重点 |
|---|---|---|
| [ReplicaAdmission](tla/rule-enhancements/ReplicaAdmission.tla)，两副本两代，89，混跑 54 | `Compatible` 只允许支持当代的副本同步和领取，缺能力不能判待办失败。`Progress` 要求兼容副本持续就绪后最终领取 | 未检查能力就领租、检查后换代、误判终态、丢失后续领取。省略真实租期、重试期限与作业内容 |
| [WaitCutover](tla/rule-enhancements/WaitCutover.tla)，一个对象、两段时间，22 | `CorrectBand` 防止提前取消或跨段使用旧等待。`Drained` 要求到期后持续可处理的等待最终结算或失效 | 提交即取消、选版后越界未复核、迟到激活越过切换点、丢失后续处理。省略登记证明和真实租期 |
| [WindowCut](tla/rule-enhancements/WindowCut.tla)，一窗两片，75 | `CompleteEvidence` 要求整窗、无反证且只发一次。`Settled` 在到期且片齐或超期后终结 | 定时先到就放行、把缺测判成低值、更正重发、失去收尾扫描 |
| [SessionBridge](tla/rule-enhancements/SessionBridge.tla)，一个键、三处采样位置，65 | `FinalSegments` 只输出最终分段的正确前缀。`Complete` 末点后的间隔可证时最终输出全部会话 | 处理前缀未齐就封口、把相等间隔判为断开、丢失推进待办 |
| [Cohort](tla/rule-enhancements/Cohort.tla)，两来源两代，10 | `Distinct` 每代每成员一次，首次满足仅触发一次。`CaughtUp` 齐备后最终结算或换代 | 重复计数、旧段迟交、重复结算、丢失结算 |
| [GroupOrder](tla/rule-enhancements/GroupOrder.tla)，两窗与一次成员更替，40 | `Ordered` 按逻辑窗推进，`CurrentGroup` 不凭已变更成员集签发新许可。`Drained` 前窗就绪或过期后追齐已到后窗 | 恢复先于开警、成员更替后使用旧组授权、遗漏收尾 |
| [Quorum](tla/rule-enhancements/Quorum.tla)，三路两修订，k=2 为 3867，k=1 为 4827，k=3 为 3611 | `OneExit` 出口唯一且票种正确。`Closed` 达标、全部明确或到期最终封口 | 将受理当业务成功、重复封口、无恢复扫描。另测全失败、嵌套和同刻截止 |
| [EvidenceJob](tla/rule-enhancements/EvidenceJob.tla)，两片两次领取，129 | `Isolated` 旧工作、缺页和正式写入不得通过。`Published` 材料齐后最终可见或失效 | 替换后迟交、首片可见、误接正式端口、漏发布 |
| [ScopedRelease](tla/rule-enhancements/ScopedRelease.tla)，两对象两时刻，120，混跑 240 | `OneVersion` 保留范围和切换上界。`Resolved` 准备好的批次最终提交或被拒绝 | 忽略暂停、旧目录越界、重复选择、覆盖组外、过期候选提交、无人收尾 |
| [DispatchCheck](tla/rule-enhancements/DispatchCheck.tla)，一待办一次检修与换代，70 | `Fresh` 核发时仍可用。`Drained` 已失效的意图最终结束 | 使用领取时权限、检修结束复活、失效未收尾 |
| [EffectProof](tla/rule-enhancements/EffectProof.tla)，两条可能交叠的命令和一个采样窗，225 | `Attributed` 唯一归属且采样合格。`Final` 取得两侧证据或到期后最终结束 | 只看应答、遗漏另一命令、采纳历史、漏对账 |
| [SpanFence](tla/rule-enhancements/SpanFence.tla)，原动作与一个竞争写者，18，混跑 36 | `Sound` 窗内可能写出者不能漏记。`Checked` 越过窗尾后最终有范围结论 | 先写出再登记、跨封闭点沿用旧时间、信任未升级写者、关闭扫描停摆 |

每个模型只对已具备前置条件、持续可执行的最终提交动作加弱公平。消息可反复到达，持久化前退出表现为无状态变化或丢弃内存，提交后应答丢失可按原事实继续。合并为一个动作的步骤假定主库按指定的键串行化；真正的事务中途失败、提交未知、锁竞争与 PG 回源还需复用[既有决定模型](tla/rule/RuleDecision.tla)并做实际测试。范围模型中的切换点已抽象为前后两个时刻，混跑检查旧副本不能作新判断。影响登记模型把旧写者覆盖区间保守地视为缺口，退役后也不能为该段补签。

模型分别省略 SQL 解析和浮点、采样物理可信度、序列枚举、同段多次恢复、脱敏、网络访问控制、资源耗尽与触发器真实时钟。组信号连续交接另沿用 [SignalFence](tla/alarm/SignalFence.tla)，一键三动作 318 个状态，不能证明新组对象的授权实现。授权传播按 P3 有界租约，不假设分布式同步撤销。只读检索、纯转换与展示无独立状态机，其测试见各专题。

## 9. 实施依赖、发布与回滚

| 可独立验收的增量 | 进入条件和验收 |
|---|---|
| 编译、诊断、反查与工具 | 04、05、06、10、12、18、19 先实现只读和纯函数。旧图一致性、双租户可见性、语法 fuzz、冷柜字段与冲突见证通过。20 依赖 04 与 09 的用例 |
| 历史与可移植材料 | 先实现 09 的合成用例和隔离宿主，再接入 07、17。真实历史只接受可证的字段。工单源未批准时禁用。交换包逐字段检查，重放无正式写入 |
| 时间与关联 | 先验 01、02、14、15 的离线样例与成本，再接入可信来源、状态恢复与群组信号。多流跨页、断档、跨代和热点同秒到期实测通过后才可绑定动作 |
| 执行和观察 | 03、16 分别做故障注入与日历预览。11 复用 09 的差分与隔离。13 独立验收暂停、重叠、重入和回退。08 另需可信采集、所有写者登记、双命令与现场联调，禁止把 11 的结果当成 08 的证据 |

1. **先扩展。** 冻结契约与 IAM 权限，更新生成代码、事件登记、ACL、监控与清除清单。新增列可空，旧图、旧索引和旧命令原样可读。新能力默认关闭。逐个部署能读取两代计划、游标和组对象的服务及消费者，校验签名、摘要、实际副本与存储能力。混跑期只发布双方都支持的能力。
2. **建立证明起点。** 按[上行切换](p3-ingest.md)封入口、排清旧代、核实全部来源和写者，标记可信起点与不可恢复的历史。时钟越界或来源代丢失即重新阻断。新命令写者全覆盖后还须越过旧影响上界，未知时保持缺证。不得从普通历史批量补资格。
3. **分层开放。** 依次开放目录和草稿、合成与授权样例、仅记录结果、指定租户和设备的真实控制。授权人显式批准每次真实发布。运行中出现越界、重复意图、旁路写入、错误归属立即封闭该能力。延迟、预算和证据缺口分别按 §7 处置。
4. **回滚。** 先停新任务、发布和未获许可的派发，保留已提交工作与恢复读者。按新目录代切回已验证的兼容图。排空等待、任务、流、历史证据与组对象读者后才回退二进制。仍有新格式引用时保持兼容版本运行，以关闭功能和前滚修复恢复服务。数据库不执行 down，不反向重放控制。

## 10. 待评审与验收记录

| 决策人或验证方 | 需要的证据 | 未满足时 |
|---|---|---|
| 仓库所有者与架构组 | 评审 ADR-0073～0075 的读取、登记和组契约，确认服务权限与兼容线 | 保持提议，禁止依赖新契约放量 |
| 产品与设备接入方 | 批准采样密度、时间误差、控制域和各类现场验收向量 | 只展示已可证结果，设备效果保持不足 |
| 平台与运维 | 固定负载对照、混跑回退、数据保留、撤权与隔离演练 | 限额保持设计值，不能宣称容量或送达达标 |

详细设计与模型审查见 [0305](../0305-rule-enhancements.md)，R0 实施及验证边界见 [0309](../0309-rule-enhancements.md)。后续增量逐项按[完成定义](../standards/definition-of-done.md)验收，包含真实依赖集成、受控全栈回归、看板、告警、部署模板与 runbook。
