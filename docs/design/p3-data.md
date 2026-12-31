# P3 数据分析、规则执行归档与导出

| 项目 | 内容 |
|---|---|
| 范围 | `services/data` 的 `api` 与 `writer` 增量，接续 [data 设计](data.md) 第 3 节、Q2、DT-N-2 |
| 状态 | 待评审，2026-12-27。以下接口、容量与验收值均为设计，实施后填实测结果 |
| 负责人及评审范围 | data 负责实现，rule、alarm、scheduler、iam、device、平台基础设施与安全共同核对边界 |
| 上游 | [总体设计](../architecture/platform-design.md) §5.3、§6、§10，[P2 数据面](data-plane.md)，[P3 共享契约](p3-contracts.md)，[改动记录 0239](../0239-p3-detailed-design.md) |
| 约束 | [TDengine 规范](../standards/database-tdengine.md)，[ADR-0036 长任务](../adr/0036-long-running-task-framework.md)，[ADR-0046 只读补偿](../adr/0046-tdengine-reader-write-risk-acceptance.md)，[ADR-0051 调度与分析](../adr/0051-p3-scheduling-and-analytics.md)，[ADR-0052 授权](../adr/0052-p3-access-and-isolation.md) |

## 1. 背景、目标和非目标

租户要知道冷柜运行了多久、何时停机、失联期间哪些时间没有证据。比较两台设备需要同一时刻的取值。周期规则需要具有实时资格的数值采样统计量、样本数和确切的窗口边界。运行人员还要区分告警处置、规则修订和重复投递。P3 按下表交付。

| 能力 | 完成标准 |
|---|---|
| 状态及插值 | 运行、停机和未知时长可逐段复核，区间首尾、采样缺口、同毫秒冲突和换档有固定答案。插值标出来源，禁止当作真实样本参与规则 |
| 周期聚合 | 仅接受类型化参数，逐设备、逐属性、逐窗口返回。跨库重复采样计一次。相同窗口重算允许修订，动作去重归 rule |
| 执行及告警流水 | 输入 mid 能分别定位获授权的执行归档、近期动作与告警处置。超出证据保留范围显式提示。执行记录不阻塞设备写入 |
| CSV 与 Excel 导出 | 任务可查询、可取消、故障后从已提交步骤继续。未成功或授权缩小时不能下载 |
| 小时和日汇总 | 按租户启用、按产品分批。最近窗口重算，旧代迟到写入不会替换新代，可区分空窗、未覆盖、计算中和缺口 |
| 服务质量 | 交互分析仍受 4 s 总时限和 2 MiB 响应上限保护。第 9～10 节定义负载、时延、容量与隔离验收 |

[P3 规则运行时](rule-runtime.md) 负责实时判断、持续条件和缺报探头。用户历史统计按查询时已入库的采样计算，没有实时动作副作用。周期规则按已处理完的固定上行前缀计算，不能把尚未处理的样本当作空窗。P4 继续负责[计量与仪表盘](p4-quota.md)、[Job / OTA 流水与报文重算](p4-dataplane.md)和[删除后的数据清理](p4-purge.md)，P5 复测百万设备，P7 做轨迹及资产指标。P3 不接受用户 SQL、任意文件路径或脚本，不启动 TDengine 流计算（TD-57）。

### 1.1 基线与改动点

本次主线有 [data 的 P2 方案](data.md)，尚无 `services/data` 实现。按本地 `feat/p2@72160c3` 的以下代码接续，实施前先合入对应能力，保留 P2 已发布行为。

| 实现位置 | P2 实际边界 | P3 增量 |
|---|---|---|
| `internal/service/ingest_decode.go`、`internal/biz/ingest/plan.go` | PROPERTY 只传入标识、时间和值，普通属性表未留逐点补报资格。STATUS 只放行 online、offline | 增加数值镜像，已有消费确认全部必要写入。同时让历史流水识别协议中的 SLEEP |
| `internal/biz/route/model.go`、`internal/biz/query/model.go` | 过期首段被剪除，下一段起点重置为空。`Earliest` 取最小可读时刻 | 在同一切档事务中独立保留完整性下界，历史可读与完整可算分别判断 |
| `pkg/tdx/databases.go`、`query.go` | 已登记 `iot_ops` 400 天、`iot_rollup` 3650 天。构造器有 `StateWindow`、`Elapsed`、`Interp`，后者把 `WHERE` 的上下界同时用于 `RANGE` | 固定及镜像超级表和读写映射，带缺口和来源的归并算子。新增接口统一半开区间 |
| `services/data/internal/biz/query`、`internal/data/tdengine/query_aggregate.go` | `PlanWindows` 按起点时区偏移取整，`ResolveColumn` 校验目录，`sequences` 合并各库的聚合结果。相同采样时间在多个库中会重复计数 | 规则及降采样按显式 UTC 边界，镜像逐列键集合并，原表先证明各库采样不重叠或回读去重。P2 的窗口填充与近似 TWA 语义保持 |
| `server/register_dlq.go`、`internal/data/migrations` | `data_task`、`data_tenant_usage` 与 `task-cleanup.data` 已有，`lro.Store` 仅注册 `dlq_replay`，终态钩子只扣重放配额 | 共享同一个 Store、指标和清理者，按 kind 分发钩子，隔离导出限额 |
| `internal/biz/dlq/registry.go`、`internal/service/dlq_payload.go` | P2 按真实来源 durable、原 subject、允许的发布集合校验。报文追踪已有批量 `MessageTraceBatch`，`iot.device.message.traced.v2` | 增加 P3 登记、头体交叉校验与脱敏。执行归档独立于 TRACE，沿用现有设备追踪格式 |

## 2. 架构和信任边界

api 持有查询凭据，writer 持有写凭据。批次数据经私有对象传递，PostgreSQL（PG）记录作业元数据、处理进度、连接基线和可见代次。

```mermaid
flowchart LR
  GW["apigw"] -->|"gRPC"| S
  R["rule-eval 后台"] -->|"gRPC"| S
  R -.->|"rule.exec.*"| RE[["RULE_EXEC"]]
  SC["scheduler"] -.->|"timer.data.cron"| TM[["TIMERS"]]
  TS[["TASKS"]] -.->|"task.data.export"| S
  TM -.-> S
  subgraph api["data-api"]
    S["service<br/>gRPC 与消息"] --> B["biz<br/>查询、导出与调度"]
    Q["data<br/>读取、授权与作业仓储"] --> B
  end
  Q -->|"内部 gRPC"| D["iam、device、product"]
  Q -->|"cron 登记与对账"| SC
  Q -->|"iot_reader 专用端点"| TD[("TDengine")]
  Q --> PG[("iot_data")]
  Q --> OS[("SeaweedFS<br/>iot-exports")]
  subgraph writer["data-writer"]
    W["service<br/>归档与批次领取"] --> WB["biz<br/>归档与发布窗口"]
    WD["data<br/>STMT2 与元数据"] --> WB
    OB["唯一 outbox relay"]
  end
  RE -.-> W
  PR["processor"] -.->|"处理完成或已确认转存"| IR[["INGEST_RECEIPTS"]]
  IR -.->|"data-ingest-receipt"| W
  EV[["EVENTS 各分区"]] -.->|"data-writer-tdengine"| W
  EV -.->|"data-writer-latest"| W
  WD -->|"同槽值与资格证明"| VK[("Valkey")]
  WD -->|"iot_writer 写端点"| TD
  WD -->|"仅读降采样暂存"| OS
  WD --> PG
  WD -->|"只读流与消费信息"| JS["JetStream INFO"]
  OB --> PG
  OB -.-> TS
```

- `internal/service` 解码 proto、验证主体、转换请求。`internal/biz` 定义执行计划、归并、窗口、格式化和状态转换所需接口。`internal/data` 实现 GORM、生成的 gRPC 客户端、`pkg/tdx`、`pkg/lro`、`pkg/mq` 与 `pkg/oss` 适配器。`server` 注入时钟、ID、限额和组件退出路径。PG 事务内无网络调用。
- 仅 writer 的 `schema.data` leader 先登记 `super_table`、写开始审计、幂等建表和核对结构，再写完成审计。补表走 `schema_request`，禁止 consumer 自行做 DDL。库由 `iotctl` 按 TD-06、TD-09 初始化。首次写子表用 `USING … TAGS`。
- api 仅用 `iot_reader`、只读句柄和专用 taosAdapter，writer 用 `iot_writer` 和写入端点。各至少两个端点，NetworkPolicy、网格 mTLS、写语句告警与 schema 漂移检查沿用 TD-52～55。社区版账号和查询正则不能阻断所有写入，特别是结构不变的 schemaless 写入，保留 ADR-0046 的上线门禁与升级复测。
- PG、TDengine、NATS、SeaweedFS 之间无分布式事务。归档按确定主键覆盖，导出按步骤推进，降采样按完整代次发布。设备上报热路径不调用 rule、alarm 或 scheduler。各类后台任务分别有界并能暂停。

## 3. 接口与授权

### 3.1 北向资源

下表省略 `/api/v1`。包为 `iot.data.v1`。只读查询用 GET，资源名字段按 API-10～17，集合和引用带 resource 注解。新方法均声明 `auth`、主体类型、校验、错误与时限。U 表示 USER，A 表示 APP。外部租户只取主体，列表过滤和单项可见性一致。

| RPC | REST | 权限码 | 主体与额外条件 |
|---|---|---|---|
| `AnalyzeDeviceStates` | `GET /devices/{id}/deviceStates:analyze` | `data:deviceState:read` | U/A，按来源再查第 4 节原数据权限 |
| `InterpolatePropertyRecords` | `GET /products/{id}/propertyRecords:interpolate` | `data:property:read` | U/A，所有设备可见且属于该产品 |
| `QueryPropertyRollups` | `GET /products/{id}/propertyRollups:query` | `data:property:read` | U/A，同上，明确指定汇总粒度 |
| `CreateRollupPolicy` | `POST /rollupPolicies` | `data:rollupPolicy:create` | U，ALL，另需 `data:property:read` 和 `device:device:read` |
| `GetRollupPolicy`、`ListRollupPolicies` | `GET /rollupPolicies/{id}`、`GET /rollupPolicies` | `data:rollupPolicy:read` | U，ALL，含覆盖范围、缺口数、最近完成时间与脱敏错误 |
| `UpdateRollupPolicy` | `PATCH /rollupPolicies/{id}` | `data:rollupPolicy:update` | U，ALL，启用或改路径复核创建所需读权限 |
| `CreateDataExportTask` | `POST /dataExportTasks` | `data:dataExportTask:create` | U/A，另需每个源查询的全部读权限 |
| `GetDataExportTask`、`ListDataExportTasks` | `GET /dataExportTasks/{id}`、`GET /dataExportTasks` | `data:dataExportTask:read` | U/A，ALL 或本人 |
| `CancelDataExportTask` | `POST /dataExportTasks/{id}:cancel` | `data:dataExportTask:cancel` | U/A，ALL 或本人 |
| `GenerateDataExportTaskDownloadUrl` | `POST /dataExportTasks/{id}:generateDownloadUrl` | `data:dataExportTask:generateDownloadUrl` | U/A，另需任务读及源查询权限，重验整个对象集合 |

1. `Create`、`Update` 的 body 为对应资源字段，自定义 POST 用 `*`。PATCH 按 API-30～33 使用可选 `update_mask`，只允许 `enabled`、`property_paths`。省略时更新有值字段，显式传 false 用字段 presence，`*` 全量替换后再校验非空路径，未知或不可改字段拒绝。用 `etag` 或 `If-Match` 比较 revision，不一致为 `ABORTED/CONFLICT`，无 etag 时按最后提交顺序生效。参数只允许完整设备、产品等资源名，去重后长度与原长不同即拒绝。查询字段用 protovalidate，时间范围、oneof 和互斥项加 CEL，查库验证归属和物模型在 biz 完成。
2. 策略与任务列表默认按 `(created_at,id)` 降序，`order_by` 仅允许 create_time 升降序，ID 同向消歧。每页默认 20，负数拒绝，超过 500 按 500，`skip` 至多 10000。按可见范围过滤后返回 `total_size`。AIP-160 的 `filter` 最长 1024，白名单分别为 `product/enabled` 和 `state/create_time/creator`，类型错误或无效运算符拒绝。页令牌用 `pkg/pagination` 签名，绑定租户、主体、范围、过滤与顺序。无效令牌报 `INVALID_ARGUMENT`，以 `next_page_token` 判断结束。任务响应只含第 6 节元数据，不回显授权快照或设备清单。
3. 写入和签发方法声明 `audit: true`，带可选 UUIDv4 `request_id`。REST `Idempotency-Key` 由 apigw 按 API-82 处理，服务端按 API-81 对已给出的 `request_id` 留 24 h 结果。先鉴权，同键异主体或异摘要报 `INVALID_ARGUMENT`，并发占位报 `CONFLICT`，成功结果与业务同事务提交。未知提交结果返回 `INTERNAL`，让调用方先查询。签发结果标 `SENSITIVITY_SECRET`，只留已签发标记，同键再用返回 `CONFLICT`（`completed_not_replayable`），新签发需新请求和审计。
4. 创建或变更策略由本租户 ALL 用户授权，执行前以 [P3 配套服务](p3-integration.md) 的 `iam.BatchCheckGrants` 查当前权限和 `tenant_epoch,principal_epoch,grant_epoch`。首次授权从主库固定三项正代次。后续策略执行、重新领取导出、每一步及签发前按项带完整 `expected_epochs`，核对响应顶层租户和共享代次、逐项主体代次，缺失、倒退、不同或曾撤销后恢复都不可续用。持久授权记录主体类型、主体 ID、租户、所需权限、初始范围、代次、业务版本和当时的 `uv,pv,org_tree_version`，不存用户令牌。撤权、停租、范围缩小或代次变化暂停，不能凭旧凭据自动续权。代租户管理员的短期身份不能转为持续授权或后台导出授权。

### 3.2 查询公共约束

- 时间为 UTC 毫秒，输入 `start_time`、`end_time` 用 Timestamp，必须精确到毫秒，区间 `[a,b)` 满足 `a < b`。新增历史接口 `b` 不晚于发起时刻。Duration 使用正整毫秒，另有整秒约束时以各接口为准。数据点 `ts` 用 UTC Unix 毫秒 int64，JSON 为字符串。列表与控制面时间用 Timestamp。
- 每次调用按 [data 设计](data.md) D7 由认证主体构造 `TargetScope`。本人的 creator 取 `user:<id>` 或 `app:<id>`，空范围无权。受限历史查询、导出和签发用 `iam:grant:batchCheck` 在主库取当前范围，再调用 `device.ResolveDeviceTargets`（`device:deviceTarget:resolve`），带 `require_current_scope=true,expected_org_tree_version`。部门版本不一致时重查整份授权，继续变化则失败。同租户、同范围、同强校验开关和同预期组织树版本只合并尚未发出的请求，每副本每租户同时 1 个调用，不缓存结果。集合少一台、产品不符、已删除、越界或他租户均整体 `DATA_DEVICE_NOT_FOUND`，不暴露哪个分组可见。路径只从 product 累积 `StorageSchema` 正向解析，模块 `m:p`、字段 `m:p.f`，使用 `ResolveColumn`，拒绝不存在、整 struct 和扩展列参与计算。
- 原始数据从 `tenant_storage` 取得全部未过期档位库，按最近一次出现的路由段排序。以 P2 `query.Earliest` 作最早可读时刻的第一道检查，逐库取与实际 KEEP 的交集。P3 分析和后台计算另验第 3.4 节的完整性下界。**按接收时间选写库，按采样时间查所有有效库**。普通列同设备、路径、时间取较新库非空值，流水同 `(ts,mid)` 取较新库。普通表重投在同一库同列同毫秒发生的覆盖以最终存储值为准，无法从属性表恢复被覆盖的原消息。镜像独立按第 5.2 节的稳定来源和列级顺序去重。路由版本在单次计算中变化则丢弃该轮结果，按第 3.4 节重读。
- 用户时间超界返回 `OUT_OF_RANGE/DATA_QUERY_RANGE_EXCEEDED`。端点缺失、读失败、库不存在或路由不确定返回 `UNAVAILABLE`，超时为 `TIMEOUT`。已登记模型与实际结构有冲突时请求 schema 管理器修复并暂停对应计算。未建子表、已核实该旧库从未有该列时可视为该库无样本。新发布列还在补偿、无法确认是否应有数据时不得将错误降级为空窗。
- `pkg/tdx.NewQuery` 强制 `Tenant`、`TimeRange`、`Limit`，多设备聚合再用 `Devices`、`PartitionByTbname`、`SLimit`。库选自常量，表和列从已验证 ID 与目录生成，值走 builder 类型化字面量。拒绝客户端 SQL、函数名字符串、列名、时区偏移表达式和未经授权的选择器。驱动只执行通过 `Build` 的语句，写入只走 STMT2。TD-49 预算为 SQL ≤ 1 MiB、每表含标签 ≤ 4096 列、平台行长 < 40 KiB。
- 原始单设备按 ts、流水按 `(ts,mid)` 键集升序迭代，每页最多 1000 行，禁止 OFFSET。每条序列至多 10000 个输出点，每个请求至多 50000 点、100 台设备，同步状态或插值至多读 **200000 行**（所有库、路径、前置样本合计）。先按整数算输出上限，动态读取用剩余预算加一探测，超出报 `RESOURCE_EXHAUSTED/DATA_QUERY_POINTS_EXCEEDED`。非分页响应超过 2 MiB 报 `DATA_RESPONSE_SIZE_EXCEEDED`，禁止静默截断。只有完成全部必要读取才返回结果。

### 3.3 错误与权限登记

沿用 `iot.data.v1.DataErrorReason` 和 `data.iot`。字段、枚举、窗口及页令牌非法用公共 `INVALID_ARGUMENT`，不支持计算的类型用 `DATA_AGGREGATION_UNSUPPORTED`，找不到属性用 `DATA_PROPERTY_NOT_FOUND`。功能权限不足为 `PERMISSION_DENIED`，并发不足用 `RATE_LIMITED`，业务总量超限用 `QUOTA_EXCEEDED`。下表序号在 P2 已用 1～31 之后追加。错误详情只给用户可见的字段名、上限和稳定原因，禁止 SQL、对象键和下游错误原文。

| 号段与领域原因 | gRPC code | 场景 |
|---|---|---|
| 40 `DATA_EXPORT_TASK_NOT_FOUND`、50 `DATA_ROLLUP_POLICY_NOT_FOUND` | NOT_FOUND | 任务或策略不存在、已清理、跨租户或范围外 |
| 41 `DATA_EXPORT_TASK_FINISHED`、42 `DATA_EXPORT_FILE_UNAVAILABLE` | FAILED_PRECONDITION | 不可取消或未就绪、过期、已确认文件缺失。对象存储连接故障按公共 UNAVAILABLE |
| 43 `DATA_EXPORT_LIMIT_EXCEEDED` | RESOURCE_EXHAUSTED | 指出 row、cell、bytes 或 checkpoint 的上限与本次值 |
| 44 `DATA_COVERAGE_INCOMPLETE` | FAILED_PRECONDITION | 时间可能仍可查，但所需历史不完整。给已验证的 complete_from 与 retention、schema、untrusted、gap 分类。禁止以 EMPTY 替代 |
| 45 `DATA_ROSTER_BUDGET_EXCEEDED` | RESOURCE_EXHAUSTED | 列出本次触及的名册页数、字节或语句上限，调用方按时间拆窗 |
| 46 `DATA_INGEST_PENDING` | UNAVAILABLE | 周期规则的连续上行前缀尚未证实，或固定前缀后分片尚未完成。给 `retry_after`，同轮同批重试，禁止将中间值送入条件判断 |
| 51 `DATA_ROLLUP_POLICY_EXISTS` | ALREADY_EXISTS | 当前租户已有该产品的策略且调用者可以查看，调用方应先读取当前修订 |

在 iam 的数据查询菜单和角色模板登记第 3.1 节权限。租户管理员按权限目录取得管理码。查看者只在已有源读权下增加分析读权，导出、签发、策略变更需单独授予。APP 另受应用已授范围和密钥有效期约束。服务权限只出现在内部方法及调用方白名单中。

### 3.4 可读范围与完整范围

`query.Earliest` 回答的是任一档位库还可能有行的最早时间。要判断整窗可算，另需证明更短的档位没有在该窗口中丢掉数据。下述检查用于 P3 新分析、原始数据导出与生成汇总。已发布汇总按其自身保留期与名册读取。P2 的列表仍可逐行回查存量证据，不能用它证明某时段没有观测。第 4.1 节的连接状态在请求区间本身可证完整而更早的前缀与持久基线都缺失时返回明确的 UNKNOWN。

1. 对每个已经生效的路由段 i，结束时刻记为 `e_i`，未结束取正无穷。以 UTC 毫秒计算 `cut_i(t)=t−KEEP_i+1d`，含 TD-36 写入余量。P4 起属性与事件的原始来源取 `t−KEEP_i+2d`，镜像与连接状态仍为 1 天，见 [P4 数据面](p4-dataplane.md)第 8.3 节。该段最晚采样上界为 `e_i+5min`（TD-39），镜像为 `e_i`。即使接收在新段，历史补报也可能落在更早的采样时段，故不依赖段起点排除样本。
2. 在主库事务内取 `route_floor(t)=max(pruned_through, max_i min(cut_i(t), e_i+容许超前量))`。跳过未生效段及已证实的零长段。按原始与镜像分别计算。每次 `Storage.Next` 先把将剪去的段的最晚采样上界并入各自的 `pruned_through`，再裁路由，二者与 `tenant_storage` 同事务。在 `active` 和写入重试中原库至少保留路由到 `e_i+5min` 也已越过 KEEP，避免重投选中另一库。剪枝即使未改变 IAM 版本也必须推动本地 `route_revision` 和缓存失效。
3. 严格计算取 `complete_from=max(route_floor,source_from,model_from,loss_through)`。按租户、来源、产品、路径多级取最大值。定期核对和变更事务用 GREATEST 推进已证明的下界，查询时再按当前时间重算并取大，时间回拨或恢复旧备份后先冻结，不能从更旧下界继续。`source_from` 是有连续证据的启用点，原始历史可从已核实的路由、接收台账及无中断记录确定。升级时 P2 已剪段无法复原的前缀至少以切换时刻减最短有效保留期（30 天减 1 天余量）为保守界，仍缺连续证据则以切换时刻为界。镜像最早从第 5.4 节可信切换时刻起算。未证明 P2 休眠记录完整性时，STATUS 也从新解码器覆盖的时刻起算。`model_from`、`loss_through` 分别是不兼容语义生效界和不可恢复缺口的右界。下界只前移。尚未恢复的临时缺口另存区间，其相交窗口先暂停，补齐前不能推进成成功。
4. 查询开始与结果交付前均从主库核对第 7.2 节分区健康标记、租户、路由和覆盖版本、下界、模型修订及未修复区间。跨页导出再在结束前核对，汇总另在封页和发布事务核对。必须 `a≥complete_from` 且区间与开放缺口无交，覆盖版本在读取期间改变则丢弃本轮，预算内至多重试一次。临时故障或无法读取证明为 UNAVAILABLE，证明显示不完整返回 DATA_COVERAGE_INCOMPLETE，降采样保留 GAP 或上次成功代并标 STALE。状态前值和插值锚点只在已证范围内读取，前缀裁切须明示。完整性针对保留、资格和已知缺口，不能保证未到达平台的设备样本存在。
5. 例从 d30 切到 d90，10 天后新库理论可读 90 天，旧库仍受 29 天写入边界限制。31 天窗口必须拒绝。再过 21 天，即使旧路由前缀被剪掉，`pruned_through` 仍遮住原库可能影响的采样时段。中间曾短暂切 d30 后又回 d90 同样处理，不能只看当前档位。

## 4. 状态、切换与插值

### 4.1 状态来源和窗口

`AnalyzeDeviceStates` 只查一台设备。必填 `parent=devices/{id}`、起止时间、`max_gap`（1 s～7 d）、以下一个来源。交互范围最长 31 天。阈值、状态映射与事件 ID 在该产品模型中验证。预期运行值由调用方明确给出，避免把任意非零值或在线状态当作正在运行。

| 来源 | 参数、权限 | 有效观测 |
|---|---|---|
| `property` | `property_path`，同类型、不重复的 `running_values` 可选 1～32 个，另需 `data:property:read` | bool、enum、int、long 原值构成离散状态。未上报列和 NULL 跳过。指定运行集合时集内为运行、集外为停机，同时保留原值的分段和切换 |
| `connectivity` | 空消息，另需 `data:statusLog:read` | `status_log` 的 ONLINE、SLEEP、OFFLINE。按变化时间归并后仅接受严格增大的 `(epoch,状态秩)`，同 epoch 秩依次为 1、2、3，同毫秒先取最大对。过期会话断开和重复事件不续期。连接状态与设备管理状态分开 |
| `event_pair` | 同产品互异的 `start_event_id`、`stop_event_id`，另需 `data:eventLog:read` | `event` 按事件时间和 mid 读取两种事件，开始置运行，结束置停机，同毫秒结束优先。重复开始或结束只刷新最近证据，不创建嵌套段 |

每个来源统一输出 `segments[]`（`start_time,end_time,state?,duration,observation_count,carried_in`）、`totals[]`（按原状态累计）、`transitions[]`（`change_time,from,to`）、`transition_count`、`unknown_duration`。有运行定义时另给 `running_duration,stopped_duration`。可同时请求 `count_window`，见下文。完整原始值不存在时 `state` 缺席并标记 `UNKNOWN`。新字段以 proto presence 区分零和无值。

状态段按有效证据延续，超出允许间隔的区间单列。

```mermaid
stateDiagram-v2
  [*] --> Unknown: 无有效前值
  [*] --> Known: 有效前值或起点观测
  Known --> Known: 同值续期或异值切换
  Known --> Unknown: 超过最大间隔
  Unknown --> Known: 新有效证据
  Unknown --> [*]: 到达右端
  Known --> [*]: 到达右端
```

1. 属性与成对事件查询 `[max(a-max_gap,complete_from),b)`，按库归并。属性只需前置区间最后一条非空样本，事件按上述规则归并前置区间，首个有效事件前为未知。连接状态另按下文复核整个可信前缀，禁止用 device 当前状态反推过去。前置区间被完整性下界裁切时返回 `lookback_clipped=true`。
2. 有效观测 `(t,v)` 持续到 `min(下一有效时刻,t+max_gap,b)`。无下一条时用 `b` 代入。裁到 `[a,b)` 后忽略零长段，空隙填未知，合并相邻等值段。区间内观测计数不含前置点。先归并再分段，分页、跨库、导出分片均不截断状态。
3. 连续两个有效观测的间隔 **≤** `max_gap`、值变化且后者位于 `[a,b)` 时记一次切换，恰在 `a` 的切换也算。间隔更长时前后均无直接切换，首次观测和未知边界不计。右端样本不计入本期。相同毫秒最多一次切换。原状态可以变化但都属于运行集合，运行时长按并集合计。
4. 可选计数窗口 `size=N`（2～1000），`step=S`（1～N，默认 N）。按范围内有效观测组成连续块，间隔超过 `max_gap` 后重开。每块从第 0、S、2S… 个观测起，每满 N 个输出首末时间、末值、块内这 N 个点的切换次数、首末时间差与各值次数。尾部不足 N 不输出。重叠块的跨度不能累加作运行总时长。输出上限同时计入段、切换、统计项和计数窗口，不足一窗不影响时间统计。

**连接代次与观测的有效期分别计算**。P2 的协议枚举和 `StatusLog.State` 均为 SLEEP，device 领域名为 SLEEPING。P3 让 `ingest_decode.go` 显式接受 `CONNECTIVITY_STATE_SLEEP`，以 `sleep` 入库，普通列表、分析与导出统一输出 `STATE_SLEEP`。秩按语义映射，与枚举数值顺序无关。旧版本从未保存的休眠事件无法补造。

- 连接分析使用不晚于 a 的最新可信 `status_prefix`。设截点为 K，初始化历史最大对、该对第一次生效的观测时刻 t 和状态，再归并 `[K,b)` 的 STATUS。若无检查点但 `DeviceTarget.create_time=5`（主库 created_at，向下取整到 UTC 毫秒）起全部可证，可从创建时空状态开始。`max_gap` 只截断状态有效时长，不清空最大对，不允许低代次或重复对续期。窗口前的回读计入第 3.2 节预算。读取前后核对前缀版本、覆盖与完整区间。缺少任何可用基线时，返回 UNKNOWN、0 次切换和 `prefix_verified=false`。读取失败和超限分别报错。
- 例 89 s ONLINE 代次 12，100 s OFFLINE 代次 11，间隔上限 10 s。前一观测仅到 99 s，但最大代次仍为 12。`[100,110)` 未知 10 s，切换 0 次。若 102 s 另有同代 12 的 SLEEP，102 s 起为休眠，99～102 s 仍未知，不能补一个直接切换。

**可复核样例**以秒为相对时刻。`[0,60)`、`max_gap=15s`、运行值 1，观测为 `(-5,1),(10,0),(20,0),(40,1),(60,0)`。运行段为 `[0,10)`、`[40,55)`，停机段为 `[10,35)`，未知段为 `[35,40)`、`[55,60)`。运行 25 s、停机 25 s、未知 10 s，切换仅发生在 10 s。N=2、S=1 只有 `10,20` 成窗，内部切换 0 次。若完全没有观测则未知 60 s。

**存量和长寿命设备的连接前缀。** P2 `services/device/internal/data/connectivity.go` 的条件 UPSERT 在 `device_connectivity` 每台设备只留获胜 epoch、状态和事件 change_time，低代次覆盖不会生效。`internal_targets.go` 当前只取 ID、产品、创建时刻和名称。P3 增加以下强读及滚动维护，不用管理状态、在线缓存或访问日志补造连接事件。

1. 首次切换先封相关上行、状态发布和设备增删，排空待发、重试与在途，核清 device-status 以及时序端点的状态输入、死信和未处理缺口。防抖待办也要排清，或逐一证明不早于切点。以静止期间的激活记录 `ingest_health.source_from` 向上对齐到毫秒作为 K，所有纳入前缀的变化时刻须严格小于 K。data-api 以受审计的 `system:data` 逐租户取 ALL，先用 `ResolveDeviceTargets` 固定过滤 `state=STATE_DISABLED OR state!=STATE_DISABLED` 遍历全部有效设备。对每页至多 1000 个明确设备 ID 再调用一次，只在第二次设置 `require_current_scope=true,include_connectivity=true`（第 11 字段），核准当前组织树版本与完整 ID 集。记录批号、设备数和完成标记。静止条件破坏则丢弃本轮并重做，不能把先后的快照拼成同一时刻。
2. 仅 data 可请求 `DeviceTarget.connectivity=6`，只取 `DeviceConnectivity.state,epoch,change_time`，按第 4.1 节映射。基线记 `max_epoch,max_rank,last_effective_at`，保持原变化时刻，不能用 K 刷新证据。仅 `connectivity` 存在、`state=STATE_UNSPECIFIED,epoch=0` 且无 change_time 才表示主库查明无连接记录，可建空基线，旧端、缺项、未来时刻、未核清损失或缺少设备的页均不可作为空证据。基线只证明 K 之后的起始条件，不能用于 K 以前的时间段。切换后新创建设备可从自身创建边界建空基线，若切换时未采集该设备且创建早于切点，则须在下次有证据的静止切换补建。
3. `status_prefix` 每台仅存滚动边界及版本，实际状态事件仍只在 TDengine。维持 `K≤a` 且 `[K,b)` 完整。每 6 h 提前计算未来 6 h 的第 3.4 节下界，向上对齐 6 h 并裁到当前已证范围，新 K 不小于旧 K。先在历史仍可读时用复合游标折叠 `[旧 K,新 K)`，用 STATUS 版本和覆盖修订条件提交。提前最多舍去临近保留边缘 12 h 的可分析窗口，返回该设备的实际前缀起点。每批最多 100 台、200000 行，满页保存元数据游标和已折叠的前缀，再续读。换到较短 KEEP 前必须先确认旧段仍覆盖折叠区。误过原始保留期则先阻断，再按静止切换补建，不会因设备创建早于 KEEP 而永久未知。
4. STATUS 写入成功、登记第 5.6 节已处理序号前，writer 按租户和设备 ID 顺序锁定前缀。已锁定的 `status_revision` 每个提交批递增，背景折叠若观察到并发写则丢弃旧候选。迟到观测 `t<K` 可精确修正前缀，因为它只需保存整个前缀中最大的 `(epoch,rank)` 和这个最大对首次生效的时间。更高对替换，等对取更早的时刻，低对不动。对 `t≥K` 保留原前缀，后续查询按时间重读。重复投递不能续期。若原 STATUS 本身无法验证、覆盖修订不相容或发现丢失，标为待重算，不能只把覆盖版本改新。缺口补齐再重算，无法重算走新静止切点。已到龄样本仅登记缺口，不绕过 TD-36 补写。
5. 每次原始写入、折叠与连接查询遵守相同状态秩。设备连续在线半年但最后一次有效变化早于 max_gap 时，保留半年前高代次阻止迟到低代次，时长仍未知。之后新一代 ONLINE 到达便从该时刻继续统计。切点等于 a 时，恰在 K 的变化只由原始段处理一次。

缺口登记能从已校验 STATUS 信封和主题确定同一租户、产品、设备时，限定到该设备。存在身份冲突时扩大到产品或租户。每次使用已存前缀之前，另查该范围在设备创建后、K 以前的状态缺口。开放中则临时撤销资格。补写后，writer 必须先在同设备锁下修正最大对，再以事件水位核销。永久损失登记时保存租户状态根行已推进的修订 `coverage_gap.status_loss_revision`。若静止采集的 `status_prefix.status_gap_revision` 尚未涵盖这次损失，该设备保持未知，即使缺口右界早于 K。滚动折叠、普通迟到写入和同一事故重投均不能更新这个静止证明。

确认永久损失或误过保留期后，按[定向补建手册](../ops/p3-upgrade.md#53-指定设备的连接前缀补建)执行 `data repair-prefix`。同一来源代每批显式指定单一租户和至多 100 台设备。静止时取最近 15 分钟内的已证三段截点，前后复验全部 U、R、E 尾和连续位置，核对同一覆盖修订、设备状态版本和当前设备强读。只对已失效或缺失的前缀整批提交，保留原最大对的首次生效时刻，已证基线不被提前裁短。跨代切换仍须归档旧状态并完成新一轮全量静止采集。

### 4.2 指定时刻插值

`InterpolatePropertyRecords` 请求 `parent=products/{id}`、1～100 个 `devices`、1～10 个数值 `property_paths`、起止时间、`step`（1 s～1 d 整秒）、`max_gap`（1 s～7 d）和 `mode`。范围最长 31 天，网格为 `a+k×step < b`，点数 `ceil((b-a)/step)`，预乘设备数和路径数前先校验溢出。与 P2 的聚合后空窗口填充分开。

- 每库取范围内非空原始点，必要时各补左、右最近一个非空点，外扩不超过 `max_gap`，裁到完整性下界和查询开始的当前时刻。右侧可以用恰在 `b` 的点作参考，不能输出 `b`。若 `b` 正是请求开始时刻，右锚点的开区间上界取该毫秒加 1 ms，仍排除所有晚于请求开始的观测。单侧模式只扩展和核查实际需要的一侧。首尾裁切在元数据标出。逐设备逐列归并，维护相邻两点和下一个网格时刻，内存与页长及输出点数成正比。
- 结果按设备、路径请求顺序和 ts 升序返回 `{ts,value?,quality,left_ts?,right_ts?}`。精确命中为 `OBSERVED`，左右来源均为该点。缺合格锚点为 `MISSING`，无值也保留网格点。单侧 `PREVIOUS` 或 `NEXT` 只允许距离 ≤ `max_gap` 的最近对应侧样本，记录使用侧时间和同名质量。无授权或读失败不得按 `MISSING` 返回。
- `LINEAR` 必须两侧齐全且 `r-l ≤ max_gap`。按 `((r-t)×v_l+(t-l)×v_r)/(r-l)` 计算，质量 `LINEAR`。整数用宽精度整数算分子，最后一次除法四舍五入，恰半时远离零。浮点先规范为有限数，以双精度凸组合计算，非有限结果整次失败。输出字段随原始类型，与 P2 `PropertyValue` 一致。
- 例取 `[0,30)` 每 10 s，样本为 0 s 的 1、20 s 的 4、30 s 的 9。最大间隔 20 s 时整数线性结果为 `1,3,4`，10 s 标明锚点 0 和 20。上限调至 19 s 后中间点为 `MISSING`。不写回 TDengine、最新值、规则状态或事件流。

### 4.3 TDengine 算子的使用边界

[TDengine 窗口语法](https://docs.tdengine.com/tdengine-sql/data-query/distinguished/) 提供 `STATE_WINDOW`、`EVENT_WINDOW`、`COUNT_WINDOW`。[3.4 升级说明](https://docs.tdengine.com/release-history/notes/3.4.0.0/) 记录了超级表同时间戳限制。P3 要表达采样保鲜期、跨库前值、重复事件、状态秩和右端裁切。单取 `ELAPSED` 或 `STATEDURATION` 无法给出末点之后到下次变化之间的有效时长。按 TD-46 的推荐算子建立单库、无缺口的对照测试，生产以第 4.1 节的有界逐点计算为准。

[INTERP 查询语义](https://docs.tdengine.com/tdengine-sql/data-query/query/) 允许输出恰在 RANGE 上界的点，锚点来自 WHERE。根据[插值函数说明](https://docs.tdengine.com/taos-sql/function/)，`_irowts_origin` 有填充模式限制，不能向 LINEAR 同时提供两个锚点。P3 在 data-api 做第 4.2 节的统一计算。对照测试中显式分离样本范围和网格范围，最后允许输出时刻为 `a+(点数-1)×step`。上述外部语法说明只用来选测例，实施门禁以固定镜像 `3.4.3.9` 的结果为准。

## 5. 规则周期聚合与执行归档

### 5.1 内部查询

`iot.data.v1.InternalService` 仅接受 SERVICE，`internal=true`，无 HTTP 映射。三个方法调用者白名单均只有 `rule`，核验令牌签发者与 kid，服务间 mTLS，按 [P3 授权](p3-integration.md) 将服务来源、上游已验证的事实所属租户与请求中的 `tenant_id` 绑定。SERVICE 令牌没有租户，rule 从已认证主体、持久授权或本地待核销事实取租户，data 按 PG-24 校验后设 `db.WithTenant`，禁止回退平台租户。聚合和列表两种用户授权查询另传与 `scope` 同次复核的 `expected_org_tree_version`，按传入的有效 `TargetScope` 和第 3.2 节在 device 二次验权。调用者仍负责原始用户身份和权限，data 不接收转发的用户令牌。

| 方法与权限 | 约束 | 返回 |
|---|---|---|
| `QueryRuleAggregate`，`data:property:aggregate` | `tenant_id,binding_id,version_id,occurrence_id,read_id,correction,scope,expected_org_tree_version,product_id,expected_model_version,device_ids,property_path,function,window_start,window_end`。整轮 read_id 为 UUIDv7，correction 默认 false，单批可给 UUIDv4 request_id。其余 ID 为 UUID，模型版本为正 int64，设备 1～100 个、同产品且去重。一次只有一个数值路径、一个函数、一个已关闭 UTC 窗口，左右整秒，长 1 s～31 d，受 KEEP 限制 | 回显 occurrence、read_id、窗口和 `query_time`，每个设备同序一个 `{device_id,value?,sample_count,quality}`。未采样为 `EMPTY`、0、value 缺席，COUNT 例外返回 0。有样本为 `OK`。不填充、不使用降采样 |
| `ListRuleExecutionRecords`，`data:ruleExecution:read` | `tenant_id,rule_id,scope,expected_org_tree_version,start_time,end_time`，可选 `input_mid,root_mid,version_id,execution_id` 取交集。每次 ≤ 31 天，限 400 天内，页长默认 50、最多 100 | 第 5.3 节的不可变执行摘要、`next_page_token`，按 `(ts,mid)` 倒序，按当前权限过滤 |
| `BatchCheckRuleExecutionRecords`，`data:ruleExecution:batchCheck` | `tenant_id,rule_id,records[1..100]`，同 UTC 日，每项 `check_id,record_time,record_id,expected_digest`。可选 UUIDv4 request_id，批内 record_id 不重复，check_id 为批内唯一的 1～100 的 uint32。无用户、无 scope，仅限 rule 内部核销，2 s 截止 | 按输入顺序给 `{check_id,status}`，状态仅 MATCH、MISSING、CONFLICT 或 UNKNOWN，不返回业务标识、正文或摘要 |

周期规则由 [rule](rule.md) 后台先复核绑定、授权、成员快照和窗口定义，再分批调用，重试沿用窗口和原始 occurrence。data 按绑定固化的 `expected_model_version` 复核语义。**周期聚合仅读合格数值镜像，普通属性查询、相应原始导出和降采样仅读原表。** data 只计算第 5.6 节截点内的合格样本。全轮共享同一上行截点向量，各库分别读取，不承诺 TDengine 跨设备事务快照。data 不保留结果修订。设备分组粒度固定为设备本人，最少样本、迟到修订、结果摘要去重和动作是否已越过提交点由 rule 判断。空窗、样本不足或调用失败不能触发恢复。降级时 rule 延后或记录未知，禁止切换到不带范围的查询。

### 5.2 查询计划与跨库去重

只允许 COUNT、SUM、AVG、MIN、MAX、FIRST、LAST。COUNT 是按列去重后的有效样本数，MIN、MAX、FIRST、LAST 用原类型。SUM 和 AVG 返回双精度，整数总和绝对值超过 2^53 时精度受限，禁止用于金额。应用按采样时刻升序累加，整数使用宽整数，浮点用补偿求和，拒绝非有限结果。AVG 从 sum 与 count 一次计算。禁止平均分段均值。P2 的固定 UTC 偏移算法只服务于原接口。

**先固定读取边界。** rule 持久分配整轮 `read_id`，绑定 `(tenant_id,binding_id,version_id,occurrence_id)`、窗口和 correction。每批带同一个 read_id，首批成功选中的检查点向量只读。相同批次重试固定 request_id 和规范参数。省略 request_id 时按 read_id 和规范参数摘要认批。同一 ID 改业务参数拒绝。每次重试独立复核最新授权、范围、组织树与模型。缩权不续算，授权变化不能扩大已绑定集合。跨批的设备与函数可以不同，原窗口、来源和截点不能变。

**先计物理候选行。** 对每个有效档位一次查完本批设备的同一列，按 `tbname` 分组，使用固定 `w=b−a` 和 `offset=((a mod w)+w) mod w` 的 `INTERVAL(w,offset) FILL(NONE)`，SLIMIT 为设备数，LIMIT 1，校验 `_wstart=a`。同组选多行、越界、重复表、目录不符或读取不确定均失败。只用 `COUNT(列)` 规划行数，不能把物理行数作为规则样本数。合计使用检查溢出的整数。来源和范围谓词与下例首页一致，不带游标，排除空列。验证固定镜像 3.4.3.9 可正确统计复合键同毫秒的所有行，使用的是普通 COUNT 聚合，禁止用 COUNT_WINDOW 代替。

**镜像的默认计划是批量键集扫描。** 示例展示 2 个上行分区、2 台设备、非首个页面。问号概括 `pkg/tdx` 的有类型字面量。由新增的来源过滤构造器根据已核实的分区数生成整个括号，每个分区恰一项，上界来自持久化向量。用 `OrderByKey(OrderAsc,"mid")`，首页省游标条件。禁止用户拼接表达式。

```sql
SELECT device_id, ts, mid, receive_time, source_partition, source_seq, c_temperature
FROM iot_d90.rprop_0190f3c35a1b7e2f9c4d8e6a1b2c3d4e
WHERE tenant_id = ? AND device_id IN (?, ?)
  AND ts >= ? AND ts < ? AND c_temperature IS NOT NULL
  AND source_seq > 0
  AND ((source_partition = 0 AND source_seq <= ?)
    OR (source_partition = 1 AND source_seq <= ?))
  AND (ts > ? OR (ts = ? AND mid > ?))
ORDER BY ts ASC, mid ASC LIMIT 1000
```

1. 同一 PROPERTY mid 由可信来源唯一确定设备和内容，属于一个上行前缀。第 5.4 节同一事件、同一采样毫秒仅存一行。因此一库内 `(ts,mid)` 在已授权的设备并集中唯一。P2 `pkg/tdx/query.go` 已支持复合游标。先核实这个不变量，再按每库每页最多 1000 行跨设备读取。发现同键异设备、同一键内容冲突、倒序、重复、分区非法或读完总数不等于候选数，整个结果无效，登记覆盖异常。不能证明跨设备唯一的来源须逐设备使用同一游标，不得按 ts 单列翻页。
2. 只留每库一页。以 `(ts,mid)` 做多路归并，页耗尽先取下一页再比较其他库。相同键的原内容应相同，跨库重复计入已读物理数，只参加一次候选比较。对同一毫秒每台设备的**当前列**分别选 `(receive_time,mid)` 最大的非空值，时间用 UTC 毫秒，mid 按 32 字节小写紧凑 UUID 的字典序。所有库都越过当前毫秒或耗尽后才把获选值计入该设备统计。页末与拆片处均不得强行结算。FIRST、LAST 按去重后的不同采样毫秒选取。
3. A 在同一毫秒上报温度 7、湿度 60，B 接收较晚只上报温度 11。A 再次投递也只能写回 A 的主键。温度唯一有效值为 11，湿度仍为 60，各计 1 次。若 B 的 source_seq 越过本轮上行截点，本轮温度为 7，后续授权更正才能看到 11。页序、写入顺序、重投及路由转档均不改变此结果。
4. 只有已证明**同一列同一设备同一毫秒最多一行**且跨库非空时间区间互不相交才能直接合并 SQL 统计。P3 不为镜像引入额外去重索引，除物理候选总数 ≤ 1 的平凡情形，镜像固定走上述批读。禁止用单库、正常采样间隔、首末时刻不同或近似去重函数证明同毫秒唯一。
5. 降采样只读 `prop_{pid}`，去掉来源谓词，其 ts 单键保证库内每时刻至多一个已存值。每个路径各库各一条 `PARTITION BY tbname INTERVAL(w,offset) FILL(NONE)`，带 SLIMIT 与 LIMIT 1，同时取有效列数、`SUM(CAST(列 AS DOUBLE))`、极值、首末值和非空首末时刻。若各库非空闭区间两两不交，合并分量。相交的设备按单设备 ts 游标逐点归并，按第 3.2 节选择较新路由的非空列。单批过大先缩设备，再按整数毫秒半开区间切分，各片先去重再合并，不能混入镜像值。

**跨调用的分片预算。** 每次 RPC 整体 4 s 内，最多 64 条 TD 查询、200000 行原始候选，优先在 3 s 停止新读，预留检查与持久化时间，受更短上游 deadline 裁剪。物理行数或预计语句数超出一次调用限制时，**先持久化分片计划，提交之后才取第一批原始行**。候选总数为 0 也要先验证第 5.6 节。耗尽预算前完成全部核对才返回数值。

- 按设备清单顺序把各库合计不超过 200000 行的一组设备合成批，过大的单设备独立成组。每组按上述稳定顺序切成每步至多 48000 个物理行的连续片。单设备超过 20 万行、甚至一个毫秒有超过 20 万候选，也以 `(ts,mid)` 续读。计划存每设备每库的行数、组界、页限、下一片号和每库最后**已消费**的游标，不使用 OFFSET，不对同一时间片反复二分扫描。跨库相同键在同一步内全部消费。若这个键的任一副本将越过 48000 行、页数或读取预算，先停在上一键，尚未消费的副本一律留给下一步。预读未用的页可丢弃，下次从已消费的游标重取。实际读行、SQL 数均扣预算。
- 以 `(read_id,批摘要)` 领取 6 s 租约，按租约代次、页号、覆盖与路由版本 CAS 提交。分片间版本变化即丢弃旧进度，在原始 U 截点上重新核验完整性和当前授权，能证明同一读取条件才可从头计算。一次调用可完成多个小片。同租户仅 1 个跨调用分片在算。PG 持有摘要、游标和进度，分片之间的统计分量、补偿项和当前毫秒未结算的每设备最优候选只放短期私有对象 `iot-exports/{tenant}/data/aggregate-stage/{read_id}/{attempt_id}`。每步写新 UUIDv7 键，版本化 protobuf ≤ 64 KiB，携带截点、参数、游标和片号的摘要，PG 原子换指针。仅 data-api 可读写和删，禁止签发。复用第 6 节的租户键校验、加密传输和回收。恢复时核摘要与参数，引用丢失从相同前缀重算，绝不从下一片跳过。
- 仅在 rule 重新授权的同批调用中继续，未完成或租约被占返回 `UNAVAILABLE / DATA_INGEST_PENDING`，建议 1 s 后重试。同批参数固定、网络丢失可重读，同一旧租约不能提交两次。最后一片核全量行数、覆盖和权限，完成即释放暂存，保留计划摘要与截点，不缓存整份 RPC 响应。若应答丢失，按相同已锁定前缀重算。替换掉的对象及时删，孤立或无活动进度超过 1 h 清理，活跃引用须先失效再清理。数据过期、授权收缩或语义变化则中止。
- 单批上限 5000 万个物理行，超限时按设备减小批次后仍用原 read_id。单设备超过此值或无法在业务截止前完成，返回明确超限或未知，不执行动作，不提交部分数值。一次 31 天、100 台、每台每 10 s 一条时约 2678.4 万行，按单台 267840 行计算每台约 6 片，单轮约 600 片。正常 1 小时同批约 36000 行，单库一次计数、36 次满页读取，行数与计数恰好一致即完成，无需每设备发一条 SQL。大窗单列核算见第 9 节。

### 5.3 执行与告警证据

rule 在决定落库的事务中登记待发布摘要，执行终结时一条，未知、部分成功及后续结果更正由同一 execution 的单调 revision 表示，修订产生新的记录。高频无关过滤和只推进等待状态的输入没有逐条归档。按 mid 排障时，实时等待、静默原因、分支状态和临时诊断由 rule 保留，未采集的证据标为未采集。TRACE 只辅助定位报文，默认只有异常与模拟报文有记录（[数据面契约](data-plane.md) D13）。

| `iot.event.v1.RuleExecutionRecorded` 字段组 | 约束及映射 |
|---|---|
| `tenant_id,rule_id,record_id,record_time` | `record_id` 为同一条 outbox 的 UUIDv7，也作 ce-id。时间来自同一次时钟读数，ce-time 与 `record_time` 一致，均为 UTC 毫秒。租户须与 subject 及 ce-tenant 一致 |
| `execution_id,binding_id,version_id,revision,state` | 版本和绑定保留原 ID，revision 为正，state 使用 rule 的结论枚举。每个 execution 的每个修订在生产侧唯一 |
| `input_mid,root_mid,causation_mid,hop` | 原始输入、根及直接因果，hop 为 0～8。根节点允许无直接前因。手动、cron 等无设备输入使用其真实触发 ID |
| `source_kind,duration,action_count,failed_count,restricted` | 来源枚举，耗时为非负 Duration，次数满足 `0 ≤ failed_count ≤ action_count`。涉及多个对象、平台安全或不能按一台设备完成授权的摘要标记 restricted |
| `device_id,action_id,node_id,reason` | 可选。只有单一明确设备、单一明确动作才分别给对应 ID。节点与标准原因码各 ≤ 64 字节。禁止原始 payload、脚本、外部地址、姓名和目标凭据 |

`iot_ops.rule_exec` 的子表为 `rx_{rule32}`，标签按序 `tenant_id,rule_id`（均 VARCHAR(32)）。`ts TIMESTAMP` 为 record_time 毫秒值，`mid VARCHAR(32) PRIMARY KEY` 为 record_id。后续列为 execution_id、binding_id、version_id、input_mid、root_mid、causation_mid、device_id、action_id（以上均 VARCHAR(32)），revision BIGINT、hop INT、state 与 source_kind VARCHAR(32)、duration_ms、action_count 和 failed_count BIGINT、restricted BOOL、node_id 与 reason VARCHAR(64)，末列 `wire_digest VARCHAR(64)`。`input_mid` 与存储主键分开。每次重投同一完整行，修订之间不覆盖。rule 在分配 record_id 的事务中只保留一份确定的发送内容，重发按原字节和摘要核对。writer 对同批同主键不同内容按永久冲突隔离。跨批、跨副本的内容不变依赖生产者不可变记录、ACL 和重放禁令。TDengine 的覆盖写无法防止持有合法发布权的恶意生产者改写同键，事后以原始执行记录对账。各 ID 由 `pkg/idgen` 在 TDengine 用小写紧凑形式，其他边界用标准 UUID。reader 只查匹配租户、已授权 rule_id、时间窗和过滤项的行，使用复合游标，禁止按输入 mid 的时间前缀推算归档时间。

- 公开的执行查询由 rule 先验 `rule:execution:read`、规则及托管绑定权限。data 对每批至多 100 条候选摘要按当前 scope 核验设备，不可见记录跳过，标记 restricted 的摘要要求 ALL 且由 rule 再验原对象和安全权限。对设备已删除或无法证实归属的记录拒绝披露。一次最多扫描 10 批，游标落在最后检查过的行，允许有下一页的空页。无权限的记录不能贡献总数，页令牌绑定授权上下文，不暴露未授权 ID。
- `GetMessageTrace` 保留 P2 的设备权限与返回体。处理成功的属性上报与自定义 Topic 上行默认没有报文记录，返回 `MESSAGE_TRACE_NOT_FOUND`（[data 设计](data.md) §6.8），这不表示规则没有收到输入，仍继续下面的查询。排查按同一输入 mid、根 mid 和时间窗调用 rule 的执行查询，再调 [alarm](alarm.md) 的 `ListAlarmRecords`（`GET /api/v1/alarmRecords`，`alarm:alarm:read`），以 `mid/root_mid/action_id/alarm_id` 之一定位，核对 policy、binding 和版本。平台安全另需 ALL 与 `alarm:security:read`。告警状态、流水、统计及导出只由 alarm 的 PG 和任务提供。data 无权跨库，也不把执行成功解释成告警已送达。

### 5.4 合格数值从哪里来

P2 不在属性行保存 backfill、接收时间与原 mid。事后对普通表做时间过滤或查设备的最近一条事件无法恢复逐点资格。按 [接入设计](p3-integration.md) 在 `PropertyPoint` 追加 `optional bool rule_eligible=4`，由 processor 按当次产品配置、处理后的有效毫秒采样时刻决定。仅在非 simulated、非 backfill、`0 ≤ receive_time−sample_time ≤ LateThreshold` 时允许为真，设备、脚本、客户端及重放工具不能提供该位。

按 [P3 共享契约](p3-contracts.md) 在 `PropertyReport` 保留 1～3，追加 `int64 source_seq=4, string source_epoch=5, optional uint32 source_partition=6`。只认首次规范化凭据中的原始 UPLINK 流序号、切换代 UUIDv7、分区。由 processor 在首次发布前固定，SCRIPT_RETRY、连同原始投递号的修复及 EVENTS 重发均保留。分区须有 presence，0 合法，序号须为正且在有符号 64 位内。网关包的 UPLINK 可能按网关分区，拆包后的 EVENTS 按子设备分区，严禁从目标设备反算原分区。设备事件 mid 是 PROPERTY 的 ID，按 MQ-28 单条沿用信封 mid，拆分时稳定派生。不能把它替换为重放的传输 ID。

1. `ingest_decode.go` 先验证来源、事件与路由，向 `ingest.Point` 传递资格存在位和值、sample_time、原 mid、receive_time、product_id、thing_model_version 和上述三项原始来源。simulated 按 P2 跳过。资格缺失或 false 不写镜像，不因普通属性写成功而补造资格。与信封冲突的 true 视为非法，记录受影响区间并隔离。可信切点后出现缺位的旧来源也登记缺口。重投保留原判定，不用今天的阈值重判过去。
2. 沿用唯一 `data-writer-tdengine`，按原 receive_time 一次选库。`Planner.properties` 的普通表、扩展表保持 P2 后写覆盖。另对同一 PROPERTY 的点按原列表顺序展开，只有合格数值列与 struct 本次给出的合格数值字段入选。先按 `(device_id,ts,mid,物理列)` 合并，重复列取同一报告中最后一个明确给出的值，未给出的字段不清空已提供的列。重复点资格位冲突时整项隔离。再按 `(超级表,子表,ts,mid)` 组行，含 receive_time、source_partition、source_seq 及按字典序排列的实际合格列，不用 NULL 填补。两个不同的合格 mid 在相同毫秒仍然保留两行。跨副本、跨批重投只能重写自己不可变的那一行，不能覆盖其他 mid。原始资格缺位、原序号或分区缺失、代次不符、已确认为同键异内容时禁止补签、禁止计入合格覆盖。
3. 同一事件的全部普通、扩展及镜像行都成功，且完成第 5.6 节的序号登记才 ack。沿用 `Parts.Index` 追溯每条原消息，一侧失败、超时、DDL 未就绪时只有另一侧成功不能确认，按原路由、主键和稀疏列重做。两个计划共用消费 deadline 和连接池，允许并行，预算耗尽整项重投。非法项或超龄项先落缺口证据，按 TD-36 执行 DLQ 或过期处置。PG 不可用不能先确认丢失，缺口账不可信时停止相关分析。不得增加第二个 EVENTS durable 或把该项写入挪给规则消费者。
4. 启用的可信起点以第 11 节停旧写者、排空旧输入、启用同一资格代、物模型登记完成并且新 processor 与 writer 已核验的切点为准。任何 P2 原始行均不能回填为合格。记录每产品、路径的模型版本、类型、单位、换算比例和语义摘要。由 schema 管理器按 `product.ResolveThingModel(version)` 取不可变模型登记摘要，api 以版本 0 核对当前版本，缺失时先补证，不逐点同步 RPC。按授权 product 版本和发布顺序核对，只在已证实语义相同时允许旧绑定继续使用同一物理列。新路径、单位、比例或类型改变、版本链断裂和无法判定的目录变更先冻结该路径，排清旧版本在途，重新确认后从新的可信切点设置 `model_from`。语义不相容的旧绑定必须重新发布。重放的旧版本若可能写到新语义区间，先冻结并隔离，不能覆写该区间。普通汇总跨单位边界同样不能把两种值合计。同批写入在合并前、写入后和补列或拆批重交前，以租户为界复核主库中的产品、路径版本和语义摘要。排空后运行 `data ingest-recovery inspect --action model`，静止状态保持超过 302 秒，经双人审批并核实同一现场后用 `apply` 确认新下界。每次核定都追加 `data_model_boundary`。旧版本、无版本报告及新语义中采样早于最近核定下界的点均不得跨界写入。交互聚合在读取前后核实所有请求路径，路径冻结或存在严格位于请求区间内部的切点时返回 `DATA_COVERAGE_INCOMPLETE`。左闭右开区间恰在切点结束或开始均不跨界。普通原始历史查询保留逐行回查能力，首次登记、兼容扩列和来源切换不构成单位切点。
5. 数据缓存由独立的 `data-writer-latest` 负责。按 [运行时](rule-runtime.md) 让 `biz/latest.Report`、`internal/data/valkey.toPoints` 和 `pkg/latest.Update` 保留同一资格、模型、原时刻和来源。`iot:dp:<tenant32>:{<device32>}` 与 `iot:dp-proof:<tenant32>:{<device32>}` 同槽、同一 `@proof_epoch`（`p3/` 加 UUID 紧凑小写）。普通值和证明在同一 Lua 处理。暖键上首次出现的字段或严格较新的合格点才可新签。较旧点不动。**同一毫秒普通值仍按 P2 后写覆盖，只有旧证明同代且旧值字节和 97 B 完整证明都一致时才保留。** mid、资格、模型或原字节有冲突立即撤证。同毫秒原本缺证或已撤证的字段不因重投恢复，须等严格较新的合格点。`MarkBackfilled` 不能产生新证明，仅同毫秒且旧值字节完全相同时保留已有证明。冷键在完整回填和运行时规定的安全等待结束前只写普通值，缩短等待必须核对第 5.6 节检查点及普通历史完整性。规则读不到有效证明即未知，不能改查普通属性。镜像与证明各自服务不同查询，互相不能代替。

### 5.5 执行摘要核销

`rule_archive_pending` 由 rule 与执行终态修订、outbox 同事务写入。摘要对**待发布的不可变 protobuf 原始消息体字节**计算 SHA-256，编码为 64 位小写十六进制。data-writer 在解码前计算同样的摘要，校验原字节与对应头体、ID、类型、租户和时间，再按第 5.3 节写 `wire_digest`，禁止重编码后求摘要。NATS 头、追踪与投递序号不参与。writer 不从消息正文接受一个自报的摘要替代这个计算。

- rule 发布后 60 s 起按租户、规则和 UTC 日每 10 s 合批。data-api 仅在认证主体为 rule、对应授权码及租户合法时读确定的 `iot_ops.rule_exec`。用 `tenant_id,rule_id`、`ts≥min(record_time) AND ts<max(record_time)+1ms`、`mid IN (...)`、`LIMIT n+1` 构造查询，n 为去重请求条数。只投影 ts、mid 和 wire_digest。核对实际返回的时间与 ID，按请求位置回填原 check_id。check_id 只作批内相关标识，不入 TDengine、不代替业务键。禁止按记录时间范围向服务调用方返回任意内容。
- 仅当同一 `(ts,mid)` 恰好一行且摘要逐字匹配才 MATCH。对应记录不同内容或同一 ID 在本批可见范围中另有时间冲突为 CONFLICT。已证实表、读端和保留范围完好，完整查完仍缺少该键才 MISSING。预算用尽、超量截断、路由或结构不明、修复中和超出可信保留期均为 UNKNOWN。身份、参数或传输错误按 RPC 整体失败，rule 不得将其当作 MISSING。只读结果不能凭 request_id 复用旧缓存。
- PostgreSQL 平台租户的 `data_archive_guard` 为 `iot_ops` 记录可信范围。迁移须先于首次发布归档，初始下界是迁移时刻向下取整至毫秒。每次核销在查 TDengine 前后各直读同一主库，验证已核准的时间线、恢复标志及修订。缺登记、切换期间、后一次修订变化或记录早于可信范围均返回 `UNKNOWN`。即使数据库已能响应空查询，也不能跳过复核。400 天 KEEP 的最后 24 小时不用于推断缺失。
- [规则侧](rule.md) 先核条数、位置、check_id 及状态枚举。缺项、多项、重复、错序或非法值都按整批失败重查，不核销也不补发。核对通过后仅在 MATCH 时核销。MISSING 必须过**最近一次发送**的 10 min 去重窗口后再权威复查，仍缺失才限速补发原 record_id、原 record_time、原字节。CONFLICT 隔离、告警并审计，UNKNOWN 延后查证。按 [共享契约](p3-contracts.md) 记 `rule_replay` 并复用原 ce-id，传输键 `<mid>-r<n>`。已核销且有 MATCH 存根的已发 outbox 正常按 7 天清理。未决项清理已发 outbox 之前必须在同租户事务内把 `published_at` 保存到待核销项，核对未决项仍有原字节。存根、未决项都缺失则禁止清理并告警。待核销证据保留到 MATCH 或 30 天后显式登记并审计 GAP。核销不能重跑业务规则、动作或通知。保留更长的 TDengine 查询不等于 400 天内都能恢复原始字节。

**归档恢复操作。** 值班员使用独立迁移作业的配置和授权，普通 API、writer 及扫描池都不能变更恢复状态。每次进入或离开恢复均递增修订并在同一事务写平台审计。请求号为 UUIDv4，同一次操作应答丢失时沿用原请求号及原修订。

1. 在切换读端、恢复归档库或变更留存前，执行 `data archive-recovery status` 读取当前修订，再用 `data archive-recovery begin --expected-revision N --request-id ID` 冻结核销。确认 `recovering=true` 后再动库。
2. 在主库已核准当前时间线后，核实目标 `iot_ops.rule_exec` 的表结构、子表恢复进度、读写一致性、真实 KEEP 及完整留存起点。抽检历史记录原键与摘要。恢复证据不足时维持冻结，不按空结果补发。
3. 执行 `data archive-recovery finish --expected-revision N --request-id ID --verified --trusted-from T`，用本次冻结后的修订和新请求号。T 为经核实的 UTC 毫秒 RFC3339 时间，不得早于原可信下界或晚于当前时刻。重新查询状态确认 `timeline_ok=true` 且 `recovering=false`，再观察核销积压及平台审计。读端切换期间无法证明完整的时间段继续按 `UNKNOWN` 处理。

### 5.6 从上行到时序库的连续处理检查点

**完成的范围。** 由 data-writer 生成并持久化平台共享检查点。它证明各 UPLINK 分区内截至指定序号的上行都已有确定处置，转存到脚本池的上行也已有最终处置，相应已发布的普通属性和合格镜像都已写完。它不证明设备尚未送达、网络中尚未入流或被拒收的报文存在。各分区分别取序号，没有跨分区的全局顺序。入流在截点之后、采样却在窗口内的点只能进入以后授权的更正。首次规范化、来源代与退役流程见[上行可信处理](p3-ingest.md)。

P2 `pkg/mq/inspect.go` 的 `ConsumerAckFloor` 只读 JetStream 的 `AckFloor.Stream`。按 [NATS 的保留规则](https://docs.nats.io/learn/jetstream/retention-policies) 和 [v2.15.2 的确认、重投及过期处理](https://github.com/nats-io/nats-server/blob/v2.15.2/server/consumer.go)，确认位置、已投递、待投递、在途数、首条存量及 5 s 心跳都不能单独证明业务成功。未匹配的流尾可能永远不交给该 durable，Term、过龄和 MaxDeliver 都可能留下业务缺口。P3 以**实际成功的源流序号**合并连续前缀，不从上述数值填补任何缺位。

```mermaid
sequenceDiagram
  participant J as JetStream
  participant P as processor
  participant W as data-writer
  participant G as iot_data
  participant A as data-api
  W->>J: 关窗后采各 UPLINK 流尾
  W->>G: 固定 cut_at 和 U 向量
  P->>J: 产出获确认或转存已确认
  P->>J: 发布 IngestReceiptBatch 后确认源投递
  J-->>W: 源序号及产出界限
  W->>G: 合并 UPLINK 批次直至覆盖 U
  W->>J: 采 SCRIPT_RETRY 流尾
  W->>G: 固定 R 并等全部池的并集覆盖 R
  W->>J: 采各 EVENTS 流尾
  W->>G: 固定 E 向量
  loop 实际写成功或已核实无需写
    W->>G: 合并完整 EVENTS 序号
  end
  W->>G: 同代且无缺口才提交 ready
  A->>G: 绑定 read_id 与该检查点
  A->>A: 按 U 限制镜像分片及后续各页
```

**三类成功证据。** 每个受管流记录 `source_epoch`、流名、创建时刻、拓扑版本、持久消费者创建时刻与配置摘要，使用 `Delivery.Sequence()` 的 stream sequence。投递次数和 consumer sequence 不作业务定位。首次切换以封上行、已核清的旧尾建立初始前缀，空流为 0。此前的 P2 数据不能因为初始化而获得规则资格。

| 来源与消费 | 何时能把实序号置为已处理 | 不可跨过的缺位 |
|---|---|---|
| `UPLINK_{p}` 的 `processor-uplink`，含模拟 | 首次规范化结果已固化，本项全部目的事件获 PubAck，或已确认转存 SCRIPT_RETRY。确定无业务输出也要有已完成的判定。发布本条处理凭证获 PubAck 后才能确认上行 | 部分发布、脚本继续执行中、转存或结果不明、仅靠一次临时去重命中均不算成功 |
| `SCRIPT_RETRY` 各 `processor-script-{pool}`，分别匹配本池普通与模拟 subject | 按登记的真实池集合校验。全部输出已确认或已确定无输出，发布凭证获确认后才能确认重试项。每池只报自己收到的 SCRIPT_RETRY 真实序号，按**同一流上各池序号的并集**证明 1～R，不能令各池都追到 R | 未配置的池、池映射有空洞或交叠、缺少实序号、未经确认的降级和 DLQ 都不能当成成功。规则专用脚本池不在这组中 |
| `EVENTS_{p}` 的 `data-writer-tdengine` | 停发并排清旧投递后，原 durable 扩为 `iot.evt.*.>`，使同一分区每个新序号都有明确处置。PROPERTY、EVENT、STATUS 写入完成，STATUS 还要更新连接前缀，再合并序号。已核实模拟或已知非该写者处理的类型只登记序号即可确认。P4 新增的 `req.*`、`log`、`job`、`ota` 按[数据面](p4-dataplane.md)第 8.2 节登记 | 不借此写 cmdlog、最新值、RAW 或追踪。未识别类型即使按 MQ-51 跳过，也留下未证缺口等人工核实。类型非法、落一半、丢失、过龄或无证据跳过都不得置位 |

**批次凭证与合并。** processor 到 data-writer 使用 `iot.event.v1.IngestReceiptBatch`，同一来源、分区或脚本池一批，按平台级消息省略 `ce-tenant`。内部审计使用登记的平台租户。不携带设备、租户清单、数值、脚本或原始消息。每批 UUIDv7 为 mid、ce-id、传输键。来源为当前流代、流类别和 UPLINK 分区或 SCRIPT_RETRY 池，列出 1～64 个已处理的正序唯一真实序号。只取本批已成功项，禁止把最小至最大之间未成功的项也算入。重组批次可换批 ID，但相同实际源序号只能证明一次。附本批已发布下游的最高转存序号和按分区的最高 EVENTS PubAck 序号，未产生时为 0。已确认转存不表示脚本已完成。处理凭证发布不明时复用原消息，源重投复用首次规范化的已知结论，不能按最新产品配置重算。

1. 每个流每 8192 个正序号一块，块号 `(seq−1)/8192` 向下取整，位 `(seq−1) mod 8192`。PG 事务先按流名升序锁进度行，再按块号升序锁位图。校验来源、流代、序号及实际池，将已处理位做 OR，按分量取大更新本流已见产出上界。已折叠进前缀的序号重投不重建旧块。缺位留 0，绝不对序号区间直接填 1。多个副本共享同一份 PG 水位。
2. 锁住 `ingest_progress` 后仅从 `contiguous_seq+1` 连续前推，遇到第一个未证明的位即停下。每次至多折叠 32 块，更多交给下一轮。已完全覆盖的块在提交高水位及产出上界的同一事务删除。原始写和处理凭证均在相应 PG 事务提交后才 ack。若暂时失败只重试缺提交的批，跨 TDengine 和 PG 的崩溃由同键重写吸收。PG 连接耗尽或整体失败暂停相应拉取。iot_data 主从切换必须核实所有已确认提交点，无法证明时封闭旧代，冻结读与清理，核账后重新切换，不能只靠较旧副本的完整位图继续决策。这里的位图是已达成事实，不能把已见最高序号当成连续前缀。
3. 失败隔离依据是**原始来源**。原消息重发在新序号成功只证明新位置。只有同时核清原 stream、epoch、seq、mid、原字节、首次规范化结论和实际补齐结果，才可由受控修复作业补原位。没有这些证据的 DLQ 丢弃、跳号和过龄只会登记事故。不可恢复时封入口、审计缺口并推进受影响的 `loss_through`，以新代和新完整性边界恢复。旧代未处理项永久保留 GAP 结论，禁止把它们填成成功。规范化回收只读同代、无未决缺口的已决前缀，另核例外、未完成重试、审计与保留期限。
4. 按[上行设计](p3-ingest.md)逐分区退役已证的上行块。开发、M1、M10 块长分别为 4096、262144、1048576。低流量 10 min 未满时可按同一协议先关闭连续前缀并逐条精确回收。该分区 UPLINK 及对应 SCRIPT_RETRY 已有连续处理证明，才能释放已产出事件的规范化计划，无需等待 EVENTS 落库。退役不推进读检查点。按[重放与回收并发](p3-ingest.md#重放与回收并发)核对未决重放，先以租约版本锁定 `ingest_plan_gc` 记录意图，再用独立 NATS 身份 `ingest-plan-maintainer` 对 16 MiB 的 PROC_GUARD 执行条件更新，确认新边界生效并按原意图先提交 guard 序号与退役位置，再按批准分区与边界执行精确 PURGE，最后登记清理游标。维护连接仅允许上述操作与必要 INFO，不读计划正文。普通 writer 连接无权退役。主切、租约变化或提交不明时先比对 PG 意图、保护记录的序号和计划流状态，已生效的保护界不回退，前缀或意图不可证时停止回收并告警。

**每秒一次检查点。** 同一部署只由一个受 PG 租约及代次约束的 writer 主动取样。使用 [Stream INFO](https://docs.nats.io/reference/jetstream/api/stream) 和 [Consumer INFO](https://docs.nats.io/reference/jetstream/api/consumer)，扩展 P2 `pkg/mq/inspect.go` 返回实时响应。核实预期集群、流的创建时刻与副本、活跃 leader 和健康状态、未丢失数据、已登记 durable 及过滤集合。取样前后复核流代与配置，期间换主、时钟不可信、响应过期、出现倒退或无法断定身份时暂停，不用本地旧缓存，也不声称跨流 INFO 原子一致。

1. 每秒在读取任一分区前记录 `cut_at=开始时刻−2s`，2 s 为可验证的最大时钟误差，越界冻结。并行读取每个 `UPLINK_{p}.State.LastSeq`，一次固定向量 U 和当前写代。已完成同一轮取样的分区不得在积压时重新取更晚尾值。等待所有 `processor-uplink` 已处理连续前缀至少到各自 U。后续每秒仍可独立捕获新 U，不因本轮积压丢失较早切点。
2. U 全部达标后，在 PG 保存用于本步的产出上界，再读取 SCRIPT_RETRY 的 LastSeq，与已确认转存的最大序号取大，一次固定 R。校验所有真实池都在原配置上运行，等待其已处理并集连续到 R。空流或本轮无匹配时，已处理前缀等于目标即满足，不能用某个稀疏池的游标位置代替全流证据。
3. R 达标后同样先保存 U、R 已处理批次的 EVENTS 产出上界，再采每个 EVENTS 的 LastSeq，分量取大固定 E。等待每个 `data-writer-tdengine` 对应的已处理前缀覆盖 E。上界可保守纳入稍晚一批的产出，固定后不追逐不断增长的新流尾。各段均可把已经满足同一条件的连续多轮合成一次下游采样，分别保留原始 U。恢复追赶每事务最多 100 轮。
4. 同代复核身份、连续水位、关联缺口、保留边界及覆盖版本，成功才写 `state=ready,settled_at`。重启从 PG 保存的阶段和目标继续，租约丢失的旧 writer 不能重写目标。完成前或重建时严禁把一次成功心跳当作放行证据。只有序号和配置、不含载荷的检查点可供各租户、规则和回填共享。冷键回填加速还要满足[运行时](rule-runtime.md)的原始数据下界与时间限制。
5. 初轮选择 `cut_at≥window_end` 的**第一份**已固定 U 的可信检查点，未完成时等该份，不能跳选较晚的结果。人工授权更正采用新 read_id，选择 `cut_at≥本轮首次受理时刻` 的第一份。先在 `rule_aggregate_read` 锁定检查点和 U，完成后才可查镜像。对每个镜像候选只接受同一来源代、`source_seq≤U[source_partition]` 的行。呼叫、翻页、跨设备、跨副本及整轮重试都不改变此条件。确认缺口或不可证丢失返回 `FAILED_PRECONDITION / DATA_COVERAGE_INCOMPLETE`。只是在处理的前缀用 `UNAVAILABLE / DATA_INGEST_PENDING`，rule 在原期限内重试，不能拿旧检查点结算。
6. 已无足够历史采样证明第一切点、来源代重建或恢复旧备份后失去连续性时阻断该轮。rule 的初次决策最晚至原计划时刻加 24 h，更正每轮不超过 24 h 且不晚于原计划加 30 天，另受授权、业务期限及 KEEP 裁剪。data 自第一次受理起最多允许同一轮运行 24 h。禁止过期 read_id 被重用为另一轮。检查点的上行范围保证和各接口的数据保留完整性要分别成立。

**遥测日志的分量。** 来源代登记[遥测日志](telemetry-log.md)后，同一份检查点还要覆盖常规遥测。`ingest_progress` 增加 `TELEMETRY_RAW_{p}` 与 `TELEMETRY_{p}` 共 2P 行，U、E 与产出上界的向量从 P 个分量增加到 2P 个，前一半仍对应 UPLINK 与 EVENTS，后一半对应两级日志。日志位置本身就是连续前缀，不使用处理凭证和位图。

| 分量 | 目标 | 连续前缀的来源 |
|---|---|---|
| `U[P+p]` | 取样时 `TELEMETRY_RAW_{p}` 的流尾 | 处理器来源位置中最后一个完整处理的原始帧，先于流尾读取。只处理了一部分的帧不算 |
| `E[P+p]` | U、R 达标后再次取样得到的 `TELEMETRY_{p}` 流尾 | `data-writer-tdengine` 的读者位置与最早未决前一帧两者的较小值，在一条语句中取得。分两次读取时，读者可能恰好在中间登记未决并推进位置，造成提前就绪 |

- 每个阶段都要求全部分量达标，任一链路未完成时检查点不会就绪。
- 登记前固定的检查点只有 P 个分量，登记时日志为空，因此只核对原有来源即可完成。取样后才登记的，下一轮按新布局重新取样，不算身份变化。行数与向量长度只接受这两种布局，其他组合按身份错误处理。
- 登记由持有检查点租约的副本在一个事务中完成，包括 2P 行进度和 `data-writer-tdengine`、`data-writer-latest` 在每个分区的起点 0。条件是 KV `iot_telemetry` 的名单已包含这两个读者，而且两级日志都为空。日志已有内容而来源代没有登记时报错，不自动补登。
- 日志的创建时间与登记值比较，同名重建按身份错误冻结。`MaxBytes` 可以在线调整，不计入身份摘要。启动时核对的写入链摘要不包含遥测日志，因此登记不会冻结运行中的副本。

## 6. 可恢复的异步导出

### 6.1 请求、结果和文件

`DataExportTask` 以 `dataExportTasks/{task}` 命名。创建时给 `format=CSV|XLSX`、产品、同产品 1～100 台显式设备、起止时间和下列一个选择器，禁止选择“全部设备”后在后台扩大范围。按设备 ID、时间升序、请求路径顺序输出，流水同毫秒按 mid 升序。文件均有表头，空结果成功生成只有表头的文件。

| 选择器 | 约束与列 |
|---|---|
| `raw` | 1～20 个属性 ID，权限 `data:property:read`。每行 device、ts 和每个属性一列。普通列及扩展表同 P2 `ListPropertyRecords`，同一 ts 的扩展属性取最大 mid，struct、array 用原精度 JSON |
| `aggregate` | 与 P2 `AggregatePropertyRecords` 的路径、函数、interval、time_zone、fill 同义，分设备、路径及函数产生 `device,path,function,ts,value`。单序列仍受 10000 窗限制，按整条序列填充，不在分页边界重置前值 |
| `state`、`interpolation` | 第 4 节的授权和参数。状态导出分段与切换，用 `row_kind` 区分，含起止、状态、来源、时长、计数，不接受额外计数窗口。插值导出 `device,path,ts,value,quality,left_ts,right_ts` |
| `rollup` | 第 7 节汇总查询，每行含设备、路径、粒度、窗口时间、revision、质量和聚合分量。只导出已发布代次，未覆盖窗口仅给质量 |
| `event`、`status` | 分别需 `data:eventLog:read`、`data:statusLog:read`。按 P2 同名流水的时间和筛选条件导出 `device,time,mid` 加事件类型与标识或状态、epoch、原因。事件原始参数、报文内容、连接地址、调试记录和设备凭据不进入文件 |

`raw`、`event`、`status` 最长一次 90 天且不越过保留期。其余沿用源查询范围，按批受各自点数预算约束。CSV 最多 500000 条数据行、256 MiB 成品，XLSX 最多 100000 行、64 MiB 未压缩内容和 64 MiB 成品，每行编码后 ≤ 128 KiB。超限整任务失败，`DATA_EXPORT_LIMIT_EXCEEDED` 给维度与上限，禁止截断。选择范围不适合交互响应时可异步输出，TDengine 查询预算依然逐批执行。

- CSV 固定 UTF-8、CRLF、逗号，按字段完整引用、内部引号成对转义。两种格式均执行 SEC-65，检查开头和去除前导空白、控制字符后的首字符。制表、回车、换行和 `= + - @`（含全角）可能触发公式，危险文本加前缀单引号，嵌入的控制字符转为可见转义。表头同样处理。导出的文本可能多一个转义前缀，文档提示用户勿依赖电子表格另存后仍安全，参考 [OWASP 的 CSV 注入说明](https://owasp.org/www-community/attacks/CSV_Injection)。
- XLSX 按 [SpreadsheetML 文件结构](https://learn.microsoft.com/office/open-xml/spreadsheet/structure-of-a-spreadsheetml-document) 用 Go 的 `encoding/xml` 和 `archive/zip` 写固定单工作表。行号连续，文本、UUID、毫秒时间和长整数使用 `inlineStr`，不生成公式、宏、外部关系或共享字符串索引。非法 XML 字符转义，单元格最多 32767 个 UTF-16 单元，超限提示改 CSV。参见 [Excel 限制与数字精度](https://support.microsoft.com/en-au/excel/excel-specifications-and-limits)。跨版本用独立阅读器和 LibreOffice 回读检验。
- 任务响应含 `name,state,creator,format,progress_percent,cancel_requested,create_time,start_time,end_time,result,error`。结果记录已提交的行数、数据读取起止、文件大小、过期时间及过期标记。错误为脱敏 `google.rpc.Status`。列表、进度推送和审计没有内容、设备清单、对象键或 URL。
- 只对创建时可见的集合导出。有限任务允许受限范围和 APP，`BatchCheckGrants(tenant_id,checks)` 每批去重到 1～100 项，带 check_id、principal_type、authorizer_id、required_permissions。APP 从 apigw 签验的 `ak_ref,app_rev` 冻结 `access_key_ref,app_revision`，缺字段、密钥过期或版本不符拒绝。每个 Prepare 及签发前用 iam 主库复核创建者当前身份、三项代次及必需权限，再以当前 scope 和创建时已核准的固定设备 ID 集合取交集。签发者另验任务可见性、任务及源权限，按其范围复核全部设备。任一设备失去权限则停止任务或拒绝整个文件。不可用走暂时失败，不能使用上次授权。签发权限与读取任务元数据分开。

### 6.2 步骤与提交点

新导出在授权复核后、占用配额前，对本租户 `data/export-stage/probe/{UUIDv7}` 执行限定时间的写入、读回与删除。写入应答不明或请求取消仍单独尝试清理，异常时拒绝创建，残留按暂存对象生命周期回收。普通查询和写入不受导出存储故障影响，服务账号无需列桶能力。

创建在短事务中写入任务、授权条件、配额、首步 outbox 和审计。导出在 data-api 执行，`task.data.export` 由 writer 的唯一 relay 发布。未完成任务同一时间只安排一个步骤。状态机沿用 `pkg/lro`，取消和失败不注册收尾步骤。

```mermaid
stateDiagram-v2
  [*] --> QUEUED: 授权及创建事务
  QUEUED --> RUNNING: 普通步骤推进
  QUEUED --> CANCELED: 排队时取消
  QUEUED --> FAILED: 初始化失败或卡住
  RUNNING --> RUNNING: 提交检查点和下一步
  RUNNING --> CANCELED: 锁任务后看到取消
  RUNNING --> FAILED: 确定失败或投递耗尽或卡住
  RUNNING --> SUCCEEDED: 确认对象后提交
  CANCELED --> [*]: 清理
  FAILED --> [*]: 清理
  SUCCEEDED --> [*]: 清理
```

任务步骤将可重做的外部操作与受行锁保护的推进分开。

```mermaid
sequenceDiagram
  participant U as 调用者
  participant A as data-api
  participant DB as iot_data
  participant Q as TASKS 与 outbox
  participant O as SeaweedFS
  U->>A: CreateDataExportTask
  A->>DB: 创建任务、配额、授权条件、审计和步骤 0
  A-->>U: QUEUED 与资源名
  loop 每个已提交步骤
    Q->>A: TaskStep
    A->>DB: 读取快照与步骤号
    A->>A: 复核授权并执行 Prepare
    A->>O: 暂存、上传一片或确认完成
    A->>DB: 锁定任务并重新比较状态和 step
    alt 已推进或终态
      DB-->>A: 忽略本次结果
    else 已取消
      A->>DB: 取消与终态钩子
    else 本步有效
      A->>DB: Apply 及下一步 outbox 或终态
    end
    A-->>Q: 提交后 ack
  end
  U->>A: GenerateDataExportTaskDownloadUrl
  A->>A: 重验创建者、下载者与设备集合
  A->>DB: 提交签发审计
  A-->>U: 短期预签名 GET
```

| 阶段 | 事务外 Prepare | 锁行后的 Apply |
|---|---|---|
| 初始化 | 校验固定清单、目录和范围，确定文件列、版本、UTC 上界和唯一目标键。调用 `CreateMultipartUpload` | 保存 `upload_id` 与格式版本，进度 1% |
| 取数 | 按已提交的游标继续，读至约 8 MiB、10000 行或源已结束。把本次确定的 CSV 字节或工作表行 XML 写到独立暂存键，附长度和 SHA-256。单次超时不提交游标 | 追加暂存引用、摘要、已读范围、行数和下一游标。按完成设备数和当前设备已走过的时间比例单调推进到 70% |
| 打包 | CSV 只按逻辑字节流计算片边界。XLSX 逐个核对并读取已提交 XML 片，流式写一个有完整目录的 ZIP 到独立的 8 MiB 暂存块，总量受第 6.1 节限制 | 保存最终字节块顺序、摘要、总长度和片数，进度 75% |
| 上传 | 每一步只取本片所需暂存块，校验摘要，按固定 `upload_id` 与从 1 起连续的相同片号 `UploadPart`。非末片 8 MiB，末片大于 0，CSV 至多 32 片，XLSX 至多 8 片 | 保存片号、原始 ETag、长度和累计字节数，按已上传比例推进，终态前 ≤ 99% |
| 完成 | 复核清单、长度与分片顺序，`CompleteMultipartUpload`，响应丢失时重试。上传已不存在则对本任务唯一键 `Head`，必须存在且与检查点总长度一致，目标键从不复用 | 只有仍处于本步骤、未取消且确认完整对象才 `Succeed`，写结果引用和终态审计，进度 100% |

- 采用暂存是为避免某次 Prepare 已上传、提交前重试又恰有迟到数据，导致同一片号的内容变化。每次暂存使用不同 UUIDv7，只有获胜事务选中的引用可用于上传。重做已经提交的同片时字节一致。最终文件符合 [S3 分片下限](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html)，以自托管 SeaweedFS 实测为上线条件。禁止把局部 ZIP 直接拼接成工作簿。
- 除已发布汇总外，创建、每个取数批次前后、合并上传前和应答后均核实完整请求时间段。主库事务一次读取授权设备集合、选中路径的覆盖修订和相关缺口。普通 struct 按全部物理字段展开，扩展属性独立按标识符核实，状态流水按设备集合核实。目录摘要与写入代次、覆盖修订、路由修订、模型版本和修复序号共同存入任务条件。任一批次出现缺口或跨版本时，已暂存的数据不得组成成功结果。
- 导出普通属性、扩展属性和事件状态流水时通过超级表按租户和设备标签定位。某台设备尚无子表可返回空结果。缺少预期超级表或列时，向 schema leader 登记补偿请求，当前批次按依赖失败处理。重试仍须复核完整性和权限。
- 原始游标为 `(设备序号,ts)`，流水追加 mid。扩展属性读取须完整经过该时刻，跨库合并只推进到两侧都读取完成的最后一个 ts。序列查询在单设备、单路径内完成整序列再切片，已切出的尾部连同下一游标在同一步暂存并登记。单次序列和状态计算另限 16 MiB 临时编码，超限要求缩短范围。CSV 与 XML 暂存总量分别受成品或原始上限控制。授权条件放 `data_export_spec`，检查点最多 256 个暂存引用，每个 ≤ 512 字节，超限确定失败。
- 时间上界固定为请求 end_time。读取不跨步骤持有 TDengine 快照。后到的数据可能进入尚未读取的区间，已提交片保持原样，结果注明读取起止和 `consistency=CURSOR`。换档重读依第 3.2 节，保留窗口已移过未读范围则失败，禁止静默缩短。
- `task_id,step` 与行状态保护 Apply。取消与步骤竞争同一行锁，排队直接结束，运行中置 `cancel_requested`。已成功或失败时再取消返回 `DATA_EXPORT_TASK_FINISHED`，重复取消已取消任务只读。确定的行数、文件或授权失败由 `Fail` 结束，临时错误退避，永久错误或投递耗尽按 LRO 置失败并进 DLQ。超过 1 h 未推进由共享 Cleaner 按小时处置，整任务另限 12 h，早于未完成分片生命周期。
- `OnTerminal` 按 kind 恰扣一次对应的活动计数。取消事务显式在提交后调用 `Store.Committed`。已记录的失败或取消上传由 `AfterTerminal` 中止，完成操作与取消交叉形成的孤儿不能签发。清理暂存引用使用有界批次，失败计数并由生命周期兜底。任务及对应 spec 在结束 30 天后分批删除。扩展 `pkg/lro.CleanerOptions` 可选的事务内清理钩子 `OnDeleteExpired`，`deleteExpired` 通过 RETURNING 提供本次实际删除的任务 ID 与 kind，data 仅对删除的 export 任务按租户清除 spec，失败同事务回滚。其余服务无钩子时行为不变。
- 成品 `iot-exports/{tenant}/data/export/{task}/result.csv` 或 `result.xlsx`，暂存 `{tenant}/data/export-stage/{task}/{attempt}`。使用 `TenantKey` 与 `CheckTenantKey`，服务端固定桶和名称。文件仅在成功后 7 天内可签发，过期、未就绪、不可用按 `DATA_EXPORT_FILE_UNAVAILABLE` 区分 rule。签发前核对 Head，不写 URL 入库或日志。GET 有效期取 5 分钟和剩余有效期较小值，已签发地址在有效期内仍可能使用，紧急撤销须删除目标对象。部署验证 `weed admin` 和 `weed worker` 实际执行 7 天删除、1 天中止未完成分片，不能只核对生命周期配置。

## 7. 小时和日降采样

### 7.1 策略和调度

`RollupPolicy` 每租户、产品至多一份，`product` 不可变，`property_paths` 为 1～10 个去重的普通数值列或 struct 数值字段，启用后同时做小时与日汇总。未创建时不保留长期汇总。每租户默认最多 100 份启用策略、100000 条已选设备属性序列，按设备数乘选中路径数计。启用事务按 PG-46 预留策略数。ENABLING 期间后台每次至多读 1000 台，保存计数与分页游标，结束后按策略修订条件预留序列，再允许 ACTIVE。成员增长时按已见数量先调大预留，不足时整产品暂停并告警，不能只处理前若干设备。停用或暂停时释放预留，缩小仅在重新启用时重核。目标通过 product 的已验证 productKey 生成 `product_key = "…"` 受限 device DSL，调用 `ResolveDeviceTargets` 分页，逐项核对 product_id。成员取每次计算时的现有可见设备，单个设备加入或删除不改历史已发布批次。

策略启停和当前授权决定哪些窗口能计算。API 的 `enabled` 是期望状态，`state` 是执行状态。

```mermaid
stateDiagram-v2
  [*] --> DISABLED: 创建
  DISABLED --> ENABLING: 启用并冻结授权
  ENABLING --> ACTIVE: 当前租户计划核实有效
  ENABLING --> SUSPENDED: 授权失效或配额不足
  ACTIVE --> SUSPENDED: 停租或授权或容量失效
  ACTIVE --> ENABLING: 变更路径并重验
  ACTIVE --> DISABLED: 人工停用
  ENABLING --> DISABLED: 人工停用
  SUSPENDED --> DISABLED: 人工停用
  SUSPENDED --> ENABLING: 重新授权并显式启用
```

- 启用、变更或重新授权时 revision 加一。每种粒度从生效时刻向上取整的 UTC 窗口起点开始，恰在整点则包含该点。旧代尚未发布的窗口失效，保留旧代已发布的历史及缺口。已停用的时间段不会在重启时补出。取消最后一份活动策略时撤销租户计划，已提交的任务须再验策略 revision。
- 每个租户只用一个 `rollup_schedule.id`，UUIDv7 永不复用到另一个租户。取 tenant_id 规范 UUID 的 16 字节的 FNV-1a 32 位散列，分钟 `m=5+hash%50` 固化。表达式 `m * * * *`，UTC，`misfire_policy=LATEST`，payload 空。为当前配置持久化 `key=id,revision,start_time,request_id` 后，在事务外调用 [scheduler](p3-scheduler.md) 的 `UpsertCron` 或 `DisableCron(max_revision)`，处理响应时再比较 revision。首次启用或停用后再启用递增计划 revision，增减活跃产品不必改 cron。不同业务操作各自保存 UUIDv4，同次重试复用。
- `GetCron` 核对 owner、key、修订、启用状态与 `settled_seq`，`ListCronOccurrences(after_seq,page_size,page_token)` 只扫已定案流水。权限 `scheduler:cron:upsert`、`scheduler:cron:disable`、`scheduler:cron:read`。每次调用超时 2 s，超时或暂不可用按 1 s 起指数退避至 1 min，加抖动。注册结果未知先 Get 再重试，高于预期的修订冻结并告警，禁止覆盖。
- 首个启用事务写入待登记状态。最后一个停用事务先封闭本地执行再请求远端停用。登记回包晚于到期时，消费侧已能按本地 key 和 revision 接收，实际推进以已定案流水为准。

计划状态与单个产品分开，防止最后一个产品停用与新产品启用并发覆盖。

```mermaid
stateDiagram-v2
  [*] --> OFF: 无启用产品
  OFF --> REGISTERING: 首个产品启用并加修订
  REGISTERING --> ON: 远端当前修订生效
  REGISTERING --> DISABLING: 最后产品停用
  ON --> DISABLING: 最后产品停用
  ON --> REGISTERING: 对账发现远端缺失
  DISABLING --> OFF: 取消核实
  DISABLING --> REGISTERING: 新产品启用并加修订
```

### 7.2 到期、缺口和迟到

1. `data-timer` 收到 `timer.data.cron` 时验证 owner、租户、key、`cron_revision`、计划分钟、payload、`occurrence_id=fire_id`、`occurrence_seq=version`。锁定本租户计划行，把合法的新发生 ID 与序号写入 `rollup_occurrence` 后 ack。已确认前缀内的消息、旧修订按过期计数并 ack。同序号冲突隔离。暂时不可用走 NAK，从不在 handler 等待 TDengine。
2. 每次到期提示、启动及每 10 min 从已确认连续前缀调用 scheduler 核对。PUBLISHED 必须与发生 ID、修订、fire_time 匹配，以 scheduler 已定案记录恢复漏投。GAP 占一个序号，覆盖一段计划点。先把应补区间持久化，再与序号一起提交，不能看见较大序号就越过缺口。未定案只等后续复核。超过 30 天返回 truncated 时，从本地各策略的已安排窗口上界到当前已关闭窗口重建，记录确实无法恢复的时间段。正常无积压时每小时仅一条发生记录。
3. 令 `H=floorUTC(fire_time,1h)`，正常每次重算结束点为 H、H−1h、H−2h 的三个小时窗。UTC 零点后首次整点计划另重算当日零点和此前一个零点结束的两个日窗。例 UTC 3 月 4 日 00:17 到期，小时覆盖 3 月 3 日 21:00～24:00，日覆盖 3 月 2 日与 3 日。整日直接查原始点，不能用未经去重的小时均值再平均。每个窗口取交集时只纳入完整的生效窗口。
4. `LATEST` 只补 24 h 内最近一次计划，data 还要填平本地未安排的整点和整日边界。多个漏点合并为连续区间，按产品每批 20 份策略、每份每轮最多 24 个小时和 2 个日窗口，先安排近期窗口，再在独立的补算名额内推进历史。每批写窗口与推进产品游标同事务。窗口以 `(policy_id,粒度,窗口起点)` 唯一。普通到期仅把目标计划时刻取大，保留修复序号。领取、封页和发布都比较 `(target_fire_at,repair_seq)`，重复目标不增加代次。已有一代在运行时合并后续目标，禁止每次到期各堆一份作业。
5. 只承诺在最近重算时已归档的原始样本参与。晚于最后一次自动重算的更正保留在原始查询中，汇总不再自动追改。检测到明确的 TDengine 写入停顿时，记录受影响区间，恢复后对仍在 KEEP 内的已知缺口按相同计划批次补算。原始历史已部分过期的整窗保留 `GAP` 及原因，禁止以残余数据发布完整统计。不存在按接收时间恢复任意历史迟到点的索引，用户可用原始查询或导出复核。
6. 调度断档、失权、超配额和结果不可验证均不产生自动业务动作。发生记录用于证明为何执行，窗口发布用于证明写入完成。读取者只信任后者。

**写入中断后的同窗修复**由 writer 记录事实，api 展开任务。仅靠原始到期消息的重投不能产生这次修复。

1. 写入熔断、停机、失联、消费缺口或死信留下 `coverage_gap`，每租户以唯一 incident_id 记录受影响来源、产品、可能受影响的采样区间和各分区水位。同一事故合并成一条，来源集合取并集，多个产品或路径扩大到共同父范围，区间取外包。已分配修复号后又有新损失须建新事故。中断时把原始与镜像分别标记不完整，镜像故障单独发生时只冻结对应来源。无法定位产品则覆盖本租户全部产品。writer 的平台级健康检查先把共享分区的故障编号、状态和水位持久化，后台再按路由逐租户建立记录。健康检查可提前阻断异常，不能取代第 5.6 节的连续处理证据。常规运行每 5 s 刷新平台分区健康时刻，发生熔断立即关闭对应分区的可算标记。标记未重新打开或超过 15 s 未刷新即拒绝严格计算。首次启动先恢复未决事故，确认所有受影响租户已分别登记冻结后，才可解除全局阻断。发现晚于某次查询的中断时，将本轮可能受影响的已发布窗口一并纳入修复。
2. 对一次整体中断，writer 在实际恢复写入后固定第 5.6 节首份覆盖恢复时刻的检查点。恢复后的批次按实际样本扩展可能受影响区间，先登记再确认。对未能逐条核实的补报从完整性下界算起，末端包含允许超前量。只有实写探测成功且 U、R、E 的**实际处理连续前缀**都覆盖目标，并核清过期、DLQ、消费重建及 MaxDeliver 漏项，才能进入补算。检查点核实的是已处理序号，租户的开放修复区间仍禁止读取。无法证明的区间继续冻结，确实丢失则推进 `loss_through` 并记 GAP。
3. 同一租户的全部 raw 事故只用一条分配记录。确认完整后先以 `tenant_id, source=raw, product_id IS NULL, property_path IS NULL` 定位唯一 `data_coverage` 行并 `FOR UPDATE`，再按 `(tenant_id,incident_id)` 锁事故。过期事故的终结存根与分配号在对应使用期内保留，已清除的旧消息不得创建新事故。首次分配取 `next_repair_seq+1` 并同时更新该租户行水位、事故区间、修复序号、展开游标及冻结状态。重复确认只读回原号。不同产品、整租户、单路径故障均共用此锁序和取号点。镜像或状态单独缺口不占用该计数。禁止各产品各自取号、事务外取号或用时间戳替代。修复按序展开，游标与窗口目标同事务提交，将受影响且在生效期的窗口的 `repair_seq` 取大，不改变已有 `target_fire_at`。未有首次计划的未来窗口仍由正常计划安排。已发布但在受影响区间内的旧代在修复发布前标记 STALE，不因展开尚未到达而误标 OK。
4. 例某窗已发布 `(09:17,0)`。积压补齐后即使短期内没有新计划，仍将目标推进到 `(09:17,1)`，重新从原表计算。重复确认同一 incident 保持 1。若又来 `(10:17,1)` 或第二次修复，尚未提交的旧目标失效，丢弃候选并按最新二元组重做。每代首次确认才推进发布指针，与业务规则动作完全分离。

### 7.3 算完一窗再发布

一个窗口由租户、产品策略、粒度和起点确定。PG 只记录任务引用、批次校验信息和发布指针，属性值仅在 TDengine 和私有暂存对象中出现（PG-07）。与表级事务独立的写入可能超时后才抵达，因此仅锁 PG 行无法阻止旧批写入。每次真正重算分配独立 `generation_id`，同代重试复用同一组字节和主键。

```mermaid
sequenceDiagram
  participant S as scheduler
  participant A as data-api
  participant P as iot_data
  participant R as 查询端点
  participant O as 私有暂存
  participant W as data-writer
  participant T as 写入端点
  S->>A: TimerFired
  A->>P: 登记发生记录并提交
  A-->>S: 经 TIMERS ack
  A->>S: 后台核对已定案序号
  A->>P: 分批登记窗口和候选代次
  loop 每个设备页
    A->>R: 逐列聚合与必要的跨库归并
    A->>O: 写唯一批次对象
    A->>P: 固化批次 ID、摘要与下一游标
    W->>P: 按租户领取已固化批次
    W->>O: 按键读取并验证
    W->>T: STMT2 完整行
    W->>P: 比较租约和代次后记完成
  end
  A->>P: 核对封页、全部批次及当前修订
  A->>P: 单事务切换可见代并登记清理
```

1. data-api 每次短事务用 `FOR UPDATE SKIP LOCKED` 领取到期窗口，发放 90 s 租约和递增 fencing 序号。每次最多一个设备页，最多 100 台、10 个路径、1000 行。每个新页前复核策略授权与设备集合。页令牌与策略修订、范围、产品及 generation 绑定。超过期限或令牌失效且不能继续时关闭本代，下一代从第一页重新开始。分页期间成员加入可能只在下一次重算出现。
2. 复用第 5.2 节归并算法，来源固定为普通 `prop_{pid}`，绝不切换到 rprop。UTC 对齐 offset=0。每台设备每条路径写一行，即使无样本也显式写 `sample_count=0`，统计量为 NULL。每批候选对象为版本化 protobuf，带租户、产品、代次、批号、设备集合、路径和所有列，编码 ≤ 1 MiB。对象键 `{tenant}/data/rollup/{generation}/{batch_id}` 仅由服务端拼接，存入 `iot-exports`，禁止签名。跨库冲突处理拆分后仍无法按预算计算时将该窗标为缺口。每份对象使用新的批次 UUIDv7，保存摘要、字节数、条数、至多 100 个设备 ID 和下一页令牌。PG 通过原租约与预期页序号一起选中唯一候选。失败未提交的对象由生命周期回收。
3. writer 从既有 `tenant_storage` 缓存快照轮转已知租户，在各自的 `InTx(tenant)` 中领待写行。只读对象后按租户前缀、长度、摘要、代次、产品和路径目录重验，不能直接向写入器传递序列化的表名或 SQL。分组按子表、批内按 `(ts,mid)` 去重，单次 STMT2 ≤ 1000 行、超时 10 s。服务端确定性拒绝可二分查出坏行，整代仍不能发布。结果未知按原批次重写。核实 `WriteBatch` 无错误且 `Invalid` 为空、`Expired=0`、`Rows=Affected=预期行数`，只看 err 会漏掉客户端剔出的非法行。计数不符按结果未确认处理。已确认条数和批次完成一起写回，租约超时的旧 worker 不能更新 PG。
4. 封页后按批号读取本代已确认的设备 ID，在内存中排序并查重，至多 10 万个。发现重复设备或设备数乘路径数不等于计划行数时拒绝发布。将 UUID 按原始 16 字节排序串接，取 SHA-256 作 `roster_digest`，每 1000 台一页写 `rollup_roster_page`，不含原始观测。同产品同一清单复用，不同内容命中同一摘要应隔离。先在候选代登记摘要，再写页并确认连续性，当前策略行锁协调摘要登记和无引用清理。空集合记录空串摘要与 0 页。
5. data-api 只有在分页已结束、名册已核实、所有批号连续、成功条数等于计划条数、策略仍有效、候选代次、修订、覆盖版本、目标二元组均未变化、授权复核通过时才切换 `published_generation_id`、`published_revision` 与 `published_roster_digest`。每窗口的 published_revision 从 1 起，仅一次成功切换加一。相同目标二元组重投不换代，重算目标变化后即使结果数值相同也记录本次覆盖范围与计算时间。它与 policy_revision 和 rule 的结果修订各自独立。零设备产品可发布空清单。上一代在此之前可读，重算失败保留上一代并标滞后。新一代首次发布前部分写入不可读。切代后丢失应有的结果行应告警并请求校验，禁止从任意过时代选择“最近一行”。
6. 每次完成或放弃一代，api 在提交后按批删除私有暂存，删除失败在 7 天生命周期内回收。对象损坏、版本不兼容或已过期使本代作废，禁止重新计算同代同一已提交批的内容。旧代不可见 TDengine 行由 KEEP 回收，空间放大见第 9 节。生产不人工删除或覆盖已发布修订。

窗口状态描述当前计算尝试，`published_generation_id` 独立保留最后成功结果。

```mermaid
stateDiagram-v2
  [*] --> PENDING: 分配目标窗口
  PENDING --> BUILDING: 领取并分配代次
  BUILDING --> BUILDING: 增加一批或接管租约
  BUILDING --> SEALED: 已读完设备页
  SEALED --> PUBLISHED: 全批成功并切换
  PUBLISHED --> PENDING: 新到期或更高修复序号
  BUILDING --> PENDING: 当前代作废且可以重算
  SEALED --> PENDING: 批次失效且可以重算
  PENDING --> GAP: 源数据过期或停止授权
  BUILDING --> GAP: 无法恢复
  SEALED --> GAP: 无法确认完整性
  GAP --> PENDING: 恢复依赖且原窗口可完整重算
```

同代下的批次从固化到写入确认只允许一次成功推进。

```mermaid
stateDiagram-v2
  [*] --> READY: 对象与引用已确认
  READY --> WRITING: 获得写入租约
  WRITING --> READY: 暂时失败或租约到期
  WRITING --> WRITTEN: 写入确认并条件提交
  WRITING --> INVALID: 永久错误或代次作废
  READY --> INVALID: 代次作废
  INVALID --> [*]: 清理
  WRITTEN --> [*]: 整代关闭后清理
```

### 7.4 汇总查询

`QueryPropertyRollups` 接收同产品 1～100 台设备、1～10 个路径、`granularity=HOUR|DAY` 和已闭合的整点或 UTC 整日边界。单序列 ≤ 10000 窗口，请求合计 ≤ 50000 个窗口，范围不超出 `iot_rollup` 的 3650 天。仅已配置过的路径有历史覆盖，原始查询不暗中切换到汇总。

- 先按产品、粒度和窗口分段捕获已发布代次、路径与名册摘要。按 `(policy_id,roster_digest)` 合并重复清单，每份只计算一次与已授权设备的交集。PG 先按设备范围只取索引中的页号、首末 ID 和长度，查不到时核实相邻页及首尾页号连贯。窗口元数据和页索引每批 ≤ 1000 条。先对 `(policy_id,roster_digest,page_no)` 去重并做预算检查，再读成员字节。禁止把设备×窗口的结果直接与成员正文关联。
- 每次短只读事务最多物化 32 页，最多 1 MiB 结果，语句及绑定参数合计 ≤ 256 KiB。单请求名册最多 256 个唯一页、正文总计 ≤ 4 MiB、PG 窗口与名册查询合计 ≤ 64 条 SQL，含各次版本复核，受总时限 4 s 保护。查询使用有界参数数组与已登记索引。页太多时以剩余预算加一探测，超出整次报 `RESOURCE_EXHAUSTED/DATA_ROSTER_BUDGET_EXCEEDED`，不能当作未覆盖。导出按完整时间段缩批，页正文校验后只保留成员命中位。最终复验窗口指针，变化则重读或按技术失败返回。
- 在 TDengine 每次至多读 200 个窗口，用 `WhereIn("generation_id",…)` 和 `WhereIn("property_path",…)` 加设备和时间限制。一次设备数 × 路径数 × 窗口数 ≤ 9999，LIMIT 取理论最大行数加一。校验每条返回行的标签、代次、窗口和路径，重复或越界拒绝。名册缺页或已覆盖的设备路径缺行时标 GAP 并告警，不能当作 EMPTY。
- 输出每个窗口的 `ts,revision,compute_time,quality,recomputing` 和分量。已发布且计数为正为 `OK`，明确零计数为 `EMPTY`，未启用、当时未选路径或未覆盖设备为 `NOT_COVERED`。未完成且无旧代为 `PENDING`，无可恢复完整原始数据为 `GAP`。重算中有旧代时明确给出 `recomputing=true`。旧代仍可读但最近一次重算已失败时给 `STALE` 及最后成功时间。只有 `OK` 或 `STALE` 能提供统计值，均非实时规则输入。
- 统计分量为 COUNT、SUM、MIN、MAX、FIRST、LAST 及首末时刻，AVG 由 SUM/COUNT 推导。小时和日均固定 UTC，含夏令时切换的当地日或半窗请求用原始聚合。缺少历史发布指针、读库失败和窗口未覆盖分别以完整性告警、调用失败和显式质量表示。

## 8. 存储、事件与重放契约

### 8.1 PG 元数据

以下均在 `iot_data`。图只列定位和条件提交所需列，所有关系均为逻辑关联。除下列 PG-27 平台级健康和连续处理表外，每张新增表都含 PG-12 的 id、tenant_id、created_at、updated_at、created_by、updated_by，ID 由 `pkg/idgen` 产生 UUIDv7。每个业务唯一键和普通查询索引默认前置 tenant_id。

```mermaid
erDiagram
  ingest_progress ||--o{ ingest_bitmap : "按连续序号折叠"
  ingest_progress ||--o| ingest_plan_gc : "各上行分区的退役位置"
  ingest_progress }o--o{ ingest_checkpoint : "分阶段核验流目标"
  ingest_checkpoint ||--o{ rule_aggregate_read : "固定同一轮的 U"
  rule_aggregate_read ||--o{ rule_aggregate_batch : "按设备批次续算"
  data_coverage ||--o{ status_prefix : "状态前缀"
  data_coverage ||--o{ data_model_boundary : "原始路径的历次语义切点"
  data_prefix_checkpoint ||--o{ status_prefix : "按完成批号公开静止前缀"
  data_coverage }o--o{ coverage_gap : "按租户与影响范围核对"
  ingest_progress {
    uuid id PK
    uuid source_epoch
    text stream
    bigint contiguous_seq
  }
  ingest_bitmap {
    uuid id PK
    uuid progress_id
    bigint block_no
    bytea bits
  }
  ingest_plan_gc {
    uuid id PK
    uuid source_epoch
    int source_partition
    bigint guard_seq
    bigint retired_through
    text intent
  }
  ingest_checkpoint {
    uuid id PK
    uuid source_epoch
    timestamptz cut_at
    text state
    timestamptz settled_at
  }
  rule_aggregate_read {
    uuid id PK
    uuid tenant_id
    uuid read_id
    uuid occurrence_id
    uuid checkpoint_id
  }
  rule_aggregate_batch {
    uuid id PK
    uuid tenant_id
    uuid read_id
    bytea params_digest
    bigint next_part
  }
  data_prefix_checkpoint {
    uuid id PK
    uuid tenant_id
    uuid source_epoch
    uuid batch_id
    timestamptz cut_at
    bigint device_count
    timestamptz finished_at
    bigint lease_version
    uuid fold_after
  }
  status_prefix {
    uuid id PK
    uuid tenant_id
    uuid device_id
    timestamptz cut_at
    bigint epoch
    bigint rank
    timestamptz effective_at
    bigint status_revision
    bigint status_gap_revision
    uuid bootstrap_batch_id
  }
  data_coverage {
    uuid id PK
    uuid tenant_id
    text source
    bigint coverage_revision
    timestamptz source_from
    timestamptz loss_through
  }
  data_model_boundary {
    uuid id PK
    uuid tenant_id
    uuid product_id
    text property_path
    bigint model_version
    timestamptz effective_at
  }
  coverage_gap {
    uuid id PK
    uuid tenant_id
    uuid incident_id
    uuid device_id
    bigint status_loss_revision
    bigint repair_seq
    timestamptz range_start
    timestamptz range_end
  }
  data_tenant_usage ||--o{ data_task : "配额按 kind 计数"
  data_task ||--o| data_export_spec : "导出任务"
  rollup_schedule ||--o{ rollup_occurrence : "已收计划"
  rollup_schedule ||--o{ rollup_policy : "租户内复用"
  rollup_policy ||--o{ rollup_window : "产品及粒度"
  rollup_window ||--o{ rollup_batch : "按代次分批"
  rollup_window }o--o{ rollup_roster_page : "按策略及摘要复用"
  rollup_roster_page {
    uuid id PK
    uuid tenant_id
    uuid policy_id
    bytea roster_digest
    bigint page_no
    bytea members
  }
  data_request {
    uuid id PK
    uuid tenant_id
    uuid request_id
    text method
    timestamptz expires_at
  }
  data_task {
    uuid id PK
    uuid tenant_id
    text kind
    bigint step
  }
  data_tenant_usage {
    uuid id PK
    uuid tenant_id UK
    bigint active_export_count
    bigint reserved_series
  }
  data_export_spec {
    uuid id PK
    uuid tenant_id
    uuid task_id
    jsonb source
    jsonb grant_snapshot
  }
  rollup_schedule {
    uuid id PK
    uuid tenant_id UK
    bigint revision
    bigint settled_seq
  }
  rollup_occurrence {
    uuid id PK
    uuid tenant_id
    uuid schedule_id
    bigint seq
    uuid fire_id
  }
  rollup_policy {
    uuid id PK
    uuid tenant_id
    uuid schedule_id
    uuid product_id
    bigint revision
  }
  rollup_window {
    uuid id PK
    uuid tenant_id
    uuid policy_id
    timestamptz window_start
    uuid generation_id
    uuid published_generation_id
    bigint repair_seq
    timestamptz target_fire_at
  }
  rollup_batch {
    uuid id PK
    uuid tenant_id
    uuid window_id
    uuid generation_id
    bigint page_no
    text object_key
  }
  data_orphan_check {
    uuid id PK
    uuid tenant_id
    bigint plan_day
    timestamptz finished_at
  }
```

| 表 | 其余关键列、约束、索引及保留 |
|---|---|
| `ingest_health` | 按 PG-27 登记平台级表，无 tenant_id、无 RLS，保留其他必备列，COMMENT 明示平台级。每 EVENTS 分区唯一一行，含分区号、健康版本、最近复核时刻、阻断标记、故障编号、流尾与连续确认位置、本分区最近一秒预留的计划维护次数。零分区另存物理写入链摘要。全局阻断恢复期间仅零分区的 `recovery_tenant` 记录上个完成事故登记的租户主键。它只用于有序分页和条件提交，恢复完成即清空，旧代封存快照排除该列。表中无租户业务明细和设备信息。writer 核实身份、登记计划维护预算并更新健康状态，api 只读判定是否可算。业务数据及修复明细仍受租户 RLS |
| `ingest_recovery_audit` | PG-27 平台级。按双人审批单 ID 记录[受控恢复](p3-ingest-recovery.md)的动作、代次、主库时间线、WAL 位置、审批人与清单摘要及完成时刻。只有离线作业可写，保留至审计归档和相关代次退役核销全部完成 |
| `ingest_retired_epoch` | PG-27 平台级。按已封存的来源代唯一保存封存时刻、各分区健康快照、待启用的唯一新代及清单摘要、完成时刻。长期保留代次墓碑，禁止将旧代作为新部署启动。writer 只可读已封存的代号 |
| `data_replay_witness` | 强制租户 RLS。按来源代、流与真实重放目标序号唯一，按原流、原位置检索。仅 data-api 写入经核验的死信序号、mid、原始头与正文摘要、首次规范化坐标和非重复 PubAck 的位置。凭据不能单独补位，事故及审计归档完成前保留 |
| `data_retired_prefix` | 强制租户 RLS。按旧来源代和原表检索静止切换时完整转存的状态前缀与批次检查点。仅离线恢复作业写入，常规读取方不可见。保留至旧来源核销和租户保留期届满，随租户删除清单处理 |
| `ingest_progress` | PG-27 平台级。唯一 `(source_epoch,stream)`，保存该代起始界、流及持久消费者创建时刻、拓扑摘要、近期流尾、连续已处理的 `contiguous_seq`、已确认的下游最大序号向量与冻结原因。每代 UPLINK、EVENTS 各 P 行，SCRIPT_RETRY 一行，记录所有池的配置与版本。登记遥测日志的来源代另有 `TELEMETRY_RAW_{p}`、`TELEMETRY_{p}` 各 P 行，合计 4P+1 行，见第 5.6 节。已决水位保留到所有引用及受控退役完成。`data_app` 仅可读取 `source_epoch,stream,stream_created_at,base_seq,tail_seq,contiguous_seq,frozen_reason`，用于重放和检查点的交叉核实 |
| `ingest_bitmap` | PG-27 平台级。唯一 `(progress_id,block_no)`，bits 固定 1024 B。只持有未合并窗口中的已核实位，无原文或设备信息。不能对未折叠的页执行基于时间的清理 |
| `ingest_checkpoint` | PG-27 平台级。唯一 `(source_epoch,cut_at)`，索引 `(state,cut_at)`。保存身份摘要、U/R/E 及产出上界、阶段、租约版本、首次观察与完成时刻。阶段 `uplink / retry / events / ready / gap`。U、E 与产出上界的长度为 P，登记遥测日志后为 2P。至少保留 48 h。未完成、仍有读取或退役引用及未决缺口的点禁止清理。已提交前缀另存于 progress，不按 48 h 重置 |
| `data_dlq_replay_fence` | 仅限平台租户。按尝试 ID 保存原代、分区、原上行序号、重放流名及条件发布的目标序号，不含载荷。data-api 只登记和撤回本次尝试，writer 依据 U/R 连续证明分批清理。按源代、原分区和上行序号检查未决重放，每日与退役位置一起巡检 |
| `ingest_plan_gc` | PG-27 平台级。唯一 `(source_epoch,source_partition)`，存 `guard_seq,retired_through,intent`、计划流创建时间、块长、目标源序号上界、清理游标、依据的检查点与上行和重试水位、租约版本和最近核实时间。不存上行内容。每代每分区一行，整代退役并完成审计前不清理。`data_app` 仅可读取 `source_epoch,source_partition,guard_seq,block_size,retired_through,intent,plan_created_at`，用以排除已关闭和正在退役的位置 |
| `status_prefix` | 唯一 `(device_id)`，索引 `(cut_at,device_id)`。保存截点、最大连接代次和秩、最后生效时间、空前缀标记、来源、覆盖与路由版本、状态并发修订 status_revision、静止证明修订 status_gap_revision 和候选折叠游标。每台只留当前状态基线与正在计算的下一基线，不存状态流水。静止批次的候选带 `bootstrap_batch_id`，仅同来源代、相同切点的完整批次可读。与设备寿命一致，删除走[清理与注销](p4-purge.md)附录 B.1 |
| `data_prefix_checkpoint` | 每租户一行。存 `source_epoch`、`cut_at`、`batch_id`、静止设备数、`finished_at`、租约版本和截止、下次折叠与位置、巡检历史抽查位置。未完成的租约被接管时更换批号，从第一页重做。批次和完成标志核对前，读取方不得使用其连接证据 |
| `rule_aggregate_read` | 唯一 `(read_id)`，索引 `(binding_id,version_id,occurrence_id)`。保存原窗口、correction、首次受理、checkpoint_id、锁定的 U、来源代与截止。受理范围内保留至少 24 h，过期后只保留不可复用的墓碑至 35 天。首次受理验证 UUIDv7 创建时刻不早于 24 h 前、不得超出时钟容差，防止墓碑清理后旧轮复活 |
| `rule_aggregate_batch` | 唯一 `(read_id,params_digest)`，非空 `request_id` 另做租户内唯一索引。含参数、覆盖、设备集摘要、分组界、各库候选数与游标、租约、片号、短期私有对象键和摘要。计划 ≤ 32 KiB。无进度超过一小时且无活跃租约时先撤销租约和暂存引用，把失效尝试号转入 `retired_stage_id`。提交后按原私有键删除，成功再核销，失败可重试。完成后移除临时引用和游标，摘要随受理记录至少保留 24 h。PG 不存数值、逐点记录或完整 RPC 结果 |
| `tenant_storage` | 沿用 P2 平台级路由表。增加 raw、mirror 各自的 `pruned_through`、本地 `route_revision`，按租户主键在剪枝或路由变更的同一事务推进。跨表版本以路由修订与下述覆盖修订的组合比较 |
| `data_coverage` | 唯一 `(source,product_id,property_path) NULLS NOT DISTINCT`。租户级行空产品、空路径，产品或路径级行进一步收紧。source 为 raw、mirror、status，存 source_from、model_from、loss_through、已证 complete_from、覆盖修订、可信写代、已核实模型版本、语义摘要、最近健康检查和 `next_repair_seq`（仅租户级 raw 行可递增，初值 0，为最近一次已分配号）。只保存来源证明元数据，无观测值 |
| `data_model_boundary` | 唯一 `(tenant_id,product_id,property_path,effective_at)`。核定操作与审计共用 ID，原始列与数值镜像在同一事务推进 `data_coverage.model_from` 和 `compatible_since`。保存新版本、生效毫秒及前后语义摘要，不含观测值。只有恢复作业可追加，API 与写者只读必需列。多次核定和来源换代后仍保留全部切点，普通聚合据此检查历史区间 |
| `coverage_gap` | 唯一 `(tenant_id,incident_id)`，部分唯一 `(tenant_id,repair_seq) WHERE repair_seq IS NOT NULL`，索引 `(tenant_id,state,range_start)`。存来源位集、可空 product_id、device_id 与 property_path、永久状态损失修订 status_loss_revision、受影响区间、分区水位、异常原因、恢复证据、修复序号、展开游标和时间。开放、待展开及未验证项保留，已处理项至少 35 天且须等受影响窗口已修复或已记永久缺口才清理明细。保留终结存根至相应窗口的留存期结束。涉及永久状态损失时，尚有旧前缀依赖该存根的期间不得删除。长期下界在 data_coverage 中保留 |
| `data_request` | 唯一 `(method,request_id)`，请求 ID 为 UUIDv4，主体、规范化请求摘要、结果类型、首次安全响应或不可回放标记，结果 ≤ 64 KiB。按过期时间分批清除，保留 24 h。不得持有锁调用下游，先做只读授权，事务内唯一插入与业务同提交 |
| `data_tenant_usage` | 保留原 `active_task_count` 给 DLQ。新增非负 bigint `active_export_count,export_count,active_policies,reserved_series` 和 UTC 配额日起点 `export_period`。导出每租户默认同时 2 个、每天 10 个，跨日以同一条件 UPDATE 归零后加一 |
| `data_task`、`data_export_spec` | 复用原 LRO，params ≤ 8 KiB，只给 spec ID、版本和格式。checkpoint ≤ 256 KiB，result ≤ 64 KiB。spec 唯一 `(task_id)`，含不可变设备集合、模型映射、查询条件、授权快照、三项代次、组织树版本和格式版本，两个 jsonb 各 ≤ 32 KiB。任务清除与孤立 spec 处理在同租户清理事务中完成 |
| `rollup_schedule` | 唯一 `(tenant_id)`，字段含状态、分钟 5～54、revision、desired_enabled、request_id、start_time、settled_seq、待补区间、产品扫描游标、下次核对、租约。新增平台候选索引 `(next_attempt_at,tenant_id,id)`，停用保留版本水位 |
| `rollup_occurrence` | 唯一 `(schedule_id,seq)`、非空时唯一 `(fire_id)`。保存 cron_revision、计划时刻或 GAP 起止、核对结果和确认时间。GAP 无 fire_id。定案保留 35 天，覆盖 scheduler 30 天和 DLQ 14 天。长期水位在 schedule |
| `rollup_policy` | 唯一 `(product_id)`，索引 `(schedule_id,id)`、`(state,id)`、`(created_at,id)`。含 enabled、revision、路径列表、授权快照、启用时刻、计数游标、已预留序列数、上次已安排小时和日边界、缺口数与故障码。路径和授权各 ≤ 8 KiB，停用不物理删除 |
| `rollup_window` | 唯一 `(policy_id,granularity,window_start)`，索引 `(state,next_attempt_at,id)`。granularity 为 hour/day。保存 policy_revision、coverage_revision、target_fire_at、repair_seq（默认 0）、正在计算和最后发布的目标二元组、状态、代次与游标、页数、预期及确认行数、published_revision、已发布代次、候选与已发布名册的摘要、设备数和页数、路径快照、完成时间和最近失败码。旧代指针仅在提交新代时替换。按窗口起点超过 3650 天清理 |
| `rollup_batch` | 唯一 `(window_id,generation_id,page_no)`，索引 `(state,next_attempt_at,id)`。含批次引用、设备清单、内容摘要、字节数、预期行数、状态、lease_until、lease_version、attempts 与退避时间。整代关闭后清理对象，批次元数据保留 24 h 供对账 |
| `rollup_roster_page` | 唯一 `(policy_id,roster_digest,page_no)`，按 `(policy_id,roster_digest,first_device_id)` 查候选页，索引包含 last_device_id 和正文字节数，另存最多 16000 B 的成员字节串。发布前核实各页边界有序、完整无重。候选和已发布窗口均不再引用且距最后使用超过 24 h 才分批清除。以 `unreferenced_at` 记录首次核实无引用的时刻，复用时清除标记 |
| `data_archive_guard` | 平台租户下的 RLS 行。固定 `iot_ops`，保存修订、主库时间线、恢复标记、可信留存下界和最近一次请求号。仅迁移账号可写，API 只读。 |
| `data_orphan_check` | 平台租户下的普通 RLS 行，UTC 计划日 `plan_day` 唯一，记录已扫描租户游标、最近开始/完成时刻、平台表核对完成日与计数、租约、缺口日数和发现计数，保留 35 天 |

五张常驻 `ingest_*` 平台表只存流位置与运行元数据，COMMENT 明示平台级，不含 tenant_id、不启用 RLS。恢复分页游标用毕清除。日常写入仅由 writer 内部的平台组件执行。另有 `ingest_recovery_audit`、`ingest_retired_epoch` 两张平台表只允许[离线恢复作业](p3-ingest-recovery.md)写入。七张表均撤销建库时 `data_ro` 的默认读取权。P2 的两个进程共用运行账号，升级时将 writer 的业务池切到独立登录 `data_writer_app`。两个应用账号均非 owner、NOBYPASSRLS、无相互角色成员关系，沿用 PG-42 业务超时，PgBouncer 保留登录身份。清除 PUBLIC 和默认表级授权后按职责授权。

- `data_app` 供 api 使用。对平台表只授 `ingest_health`、`ingest_checkpoint`、`ingest_progress`、`ingest_plan_gc` 判定可算、选取截点、核实重放来源和关闭边界所需列的 SELECT，不可修改前缀、位图或清理位置。`data_platform` 无权访问这七张表，清理 `data_task` 只可读取 `tenant_id, id, state, end_time, progress_time`。
- `data_writer_app` 另可读 `ingest_retired_epoch.source_epoch` 以排除退役来源，按列获得五张常驻表的处理与核对权限，清理限可回收的位图与检查点。原有 writer 业务表和新增租户表按实际读写列逐项授权，巡检只读当日登记并更新平台表核对完成日、计数和审计列，照常应用租户策略，不授平台池或导出任务权限。计划维护循环在该进程内复用同一 PG 池与审计主体，只有 NATS 维护连接单独授权，见第 5.6 节。
- `telemetry_reader`、`telemetry_open`、`telemetry_member` 保存遥测日志的读者位置、未决与在线副本，结构由 `pkg/mq/telemetry/journal` 定义。三张表跨租户，不启用 RLS（PG-21），只存标识和序号，不含业务内容。只有 `data_writer_app` 按列取得读写权限，其他账号都不能访问。

所有枚举为小写有界 text 加 CHECK，时间 timestamptz，计数 bigint，过滤列独立建列。代次、游标、未完成或未发布的时间允许为空并在 COMMENT 写明含义。SQL 迁移与列注释同文件。涉及部署角色的授权另用 goose Go 迁移校验角色名。租户表 ENABLE 和 FORCE RLS，`pkg/db` 在事务内设置租户并显式带 `tenant_id`。后台主体为 `system:data`。服务身份使用 PG-24 的白名单及 `db.WithTenant`，不能以服务令牌缺少租户为由跳过过滤。

**跨租户任务登记**沿用 api 的 `data_platform`。任务清理只读列举过期或停滞的任务。新增调度候选只读列出 `rollup_schedule` 的 tenant_id、id、next_attempt_at。PG-18 巡检、逾期存量概览、状态前缀维护和到期清理仅读平台级 `tenant_storage.id`，之后一律以 `data_app` 逐租户事务扫描。平台连接无业务写权限，不读取授权清单、设备数据或对象键。writer 只在自己的路由快照内逐租户领取，不能取得平台凭据。

按 [PG-28](../standards/database-postgresql.md) 记录以下任务的执行范围、主体、实例、时间和结果。平台扫描摘要写入平台租户，保留原有的逐租户业务审计。

| 入口 | 周期与审计 |
|---|---|
| 降采样候选 | 各 api 副本独立扫描，默认每 5 s 最多 100 行，取得候选后才在租户事务内争用计划和窗口租约。`audit.data.scan.rollup_dispatch` 以每副本首轮读取为起点，按 1 min 汇总。到期后在本批结束或下一页开始前结算，停机结清不足一分钟的余量。非空页沿用 `audit.data.rollup_schedule.dispatched`，写入成功才放行候选 |
| UTC 每日孤儿巡检 | 每个计划日共用 `data_orphan_check` 的任务 ID。`audit.data.data_orphan_check.registered` 与 `completed` 分别随登记、完成事务提交，零孤儿也写完成记录。已领取的页出现异常时在独立限时事务记录 `failed`，带原租约代次与脱敏原因，进度仍受原条件更新约束。过期接管随新租约提交 `resumed`。未取得页租约的每秒轮询、正常中间页及等待 writer 的空转均不构成一次新巡检 |
| 前缀和清理 | 证据激活后每分钟全量列举一次的 `audit.data.scan.status_prefix` 与每 5 min 的 `audit.data.scan.analytics_cleanup` 各按完整一轮记账，每页最多 100 个租户。前缀后续仅从本地队列取单租户续算时不再枚举平台目录 |
| 逾期概览 | 每分钟一轮全量核对沿用 `audit.data.data_coverage.scanned`，记录实际起止、已处理租户数和结果。目录为空也审计，失败、取消、时间回退或审计写入失败时不发布部分统计 |

`audit.data.scan.*` 以同一轮次 ID 关联开始和结束。开始审计失败时禁止取候选，结束提交未确认时先恢复原轮再开始下一轮。计数包含页数、空页、候选行、处理成功、暂缓、失败与失租。处理成功按租户回调返回成功计，不推断已发布窗口数。等待上行水位单列为暂缓，过期或租约代次变化被拒计入失败和失租。扫描摘要不含租户清单、设备、分页键或底层错误。

### 8.2 TDengine 数据模型

每个含数值路径的产品在其各有效档位库中增加 `rprop_{pid}`，子表 `rp_{device32}`。前四列为 `ts TIMESTAMP, mid VARCHAR(32) PRIMARY KEY, receive_time TIMESTAMP, source_partition INT`，第五列 `source_seq BIGINT`。主键为采样毫秒和原 PROPERTY 的紧凑 mid。标签 `tenant_id,product_id,device_id` 与设备原表同序同型。其余列是累积 `StorageSchema` 中可聚合的数值列子集，保留原列名、类型、首次版本及顺序，按领域类型排除 enum、bool、文本和扩展列，不能把底层 INT 全判为数值。产品新建、TSL 发布、换档、启动、补偿及漂移核验都由 `schema.data` 同时计算两套目标，镜像无数值列时不创建。扩展 `ProductTable`、`Target.Validate`、`super_table` 唯一键及 `schema_request` 路由，使原表与镜像按实际 stable 分开登记与完成。已存在列不能缩窄或删除。覆盖缺口和删除流程必须包含镜像。

在 `TD-49` 的原始物模型预算外重新验证镜像的固定列与三标签，镜像数值列不得超过 4088 个，物理行预算仍小于 40 KiB。`source_epoch` 由 `data_coverage` 的可信切换代绑定，不在每行重复存储。切代须先撤旧发布者、核清旧入流、旧流全部写完并使新 `source_from` 严格晚于所有旧代可能合格采样上界。由已核实的最大接收时间及可信时钟误差给保守上界，不能确定时按产品分库复核或保持冻结。拒绝向新代合格范围写入旧代行，新输入采样早于该界不能扩大可信范围。禁止同一可读时间区间复用重置过的 source_seq。

三张新增固定超级表均为毫秒精度。汇总表的 `mid` 由 `idgen.Derive(batch_id,seq)` 生成，seq 从 1 起按已固化批次中设备 ID 和属性路径排序，至多 1000。每个批次重试必须保持原字节及顺序。每个子表只有不可变 ID 标签，同一设备的所有路径共用一张小时子表、一张日子表。

```mermaid
erDiagram
  rprop_pid {
    timestamp ts PK "采样毫秒"
    varchar mid PK "原 PROPERTY ID"
    timestamp receive_time
    int source_partition
    bigint source_seq
    double c_temperature "示例稀疏列"
    varchar tenant_id "TAG"
    varchar product_id "TAG"
    varchar device_id "TAG"
  }
  rule_exec {
    timestamp ts PK "归档时刻"
    varchar mid PK "record_id"
    varchar execution_id
    varchar input_mid
    varchar wire_digest
    bigint revision
    varchar tenant_id "TAG"
    varchar rule_id "TAG"
  }
  rollup_1h {
    timestamp ts PK "UTC 小时起点"
    varchar mid PK "批内确定 ID"
    varchar generation_id
    varchar property_path
    bigint sample_count
    double value_sum
    varchar tenant_id "TAG"
    varchar product_id "TAG"
    varchar device_id "TAG"
  }
  rollup_1d {
    timestamp ts PK "UTC 日起点"
    varchar mid PK "批内确定 ID"
    varchar generation_id
    varchar property_path
    bigint sample_count
    double value_sum
    varchar tenant_id "TAG"
    varchar product_id "TAG"
    varchar device_id "TAG"
  }
```

- `rule_exec` 列及 `rx_` 子表见第 5.3 节。`iot_rollup.rollup_1h` 和 `rollup_1d` 分别用 `rh_{device32}`、`rd_{device32}`。汇总的完整列顺序为 ts、mid、generation_id VARCHAR(32)、property_path VARCHAR(129)、value_type INT、sample_count BIGINT、value_sum DOUBLE、first_ts 和 last_ts TIMESTAMP、`min_i,max_i,first_i,last_i` BIGINT、`min_f,max_f,first_f,last_f` DOUBLE。整数、浮点二选一，空窗保留类型及零计数，其余全部 NULL。标签各 VARCHAR(32)，主键第二列 `mid VARCHAR(32) PRIMARY KEY`。固定宽度预算低于 1 KiB。
- 修改 `internal/biz/schema/definition.go` 的 Fixed、Target.Validate 和 Tags，按超级表类别区分标签，同时更新 manager.sameTags、drift、data 层 Ensure、STMT2 写入标签、启动和补偿白名单。现有实现全用设备三标签，将导致 `rule_exec` 被错误建模或持续误报，必须一并修改，原表列、标签及次序保持完全一致。
- 过旧写入按 TD-36 在每库 KEEP 减 1 天前过滤并计数。归档消息已过期则告警并计过期，不能显示为成功补齐。产品、设备和租户删除后立即靠访问控制停止可见性。P4 按 TD-60 处理原表、汇总子表、任务结果及未发布批次，写汇总时剔除已删除的设备，见[清理与注销](p4-purge.md)第 6 节。规则子表混有多台设备，设备级与产品级清理不删，按 KEEP 到期，租户注销时按租户标签删除。

### 8.3 消息、确认与 DLQ

除实时提示，均为 `pkg/mq` 管理的持久 pull consumer、显式逐条确认。生产流 file 三副本，开发单副本。统一校验来源、subject、头体和租户，未知 ce-type 按 MQ-51 计数后 ack，已知格式非法为永久错误，暂时性失败按默认抖动指数退避。所有正常发布带 CloudEvents、traceparent 与 Nats-Msg-Id，保留原始因果链。

| 流、subject、ce-type | 发布者、消费者及确认点 | AckWait / 处理 / MaxDeliver | BatchSize / Concurrency / MaxAckPending |
|---|---|---|---|
| INGEST_RECEIPTS，`ingest.receipt.{p}` 或 `ingest.receipt.script`，`iot.processor.ingest.confirmed.v1` | 仅 processor 发布，writer 的 `data-ingest-receipt` 精确过滤 `ingest.receipt.*`。每条为 1～64 个同来源序号的 `IngestReceiptBatch`，PG 合并位图提交后 ack | 30 s / 10 s / 8 | 64 / 4 / 2048 |
| RULE_EXEC，`rule.exec.{tenant}`，`iot.rule.execution.recorded.v1` | rule → writer 的 `data-rule-exec`，过滤 `rule.exec.*`。每批最多 500 条或 100 ms，成功写 TD 后 ack，按 `(ts,mid)` 覆盖。固定表未就绪时请求补偿再重试一次 | 60 s / 30 s / 8 | 256 / 2 / 8192 |
| TIMERS，`timer.data.cron`、`timer.data.orphan_check`，`iot.scheduler.timer.fired.v1` | scheduler → api 的 `data-timer`，过滤 `timer.data.>`。`TimerFired` 按计划行及序号、巡检计划日条件登记，提交后 ack | 30 s / 10 s / 5 | 8 / 2 / 128 |
| TASKS，`task.data.export`，`iot.data.export.step_scheduled.v1` | writer relay → api 的 `data-task-export`，过滤同 subject。`TaskStep{tenant_id,task_id,kind=export,step}`，ce-id 取 outbox ID。按任务及步骤条件推进，事务提交才 ack | 180 s / 90 s / 5 | 1 / 2 / 32 |
| core，`rt.{tenant}.task`，`iot.data.export.task_updated.v1` | api 在提交后发 `TaskUpdate`，push 按 `data:dataExportTask:read` 和任务可见性过滤。失败只计数，客户端按 update_time 取新并用 Get 补查 | 至多一次 | 无 durable |

归档批量 handler 保持输入与结果同序。将 `WriteResult.Invalid` 中的子表和行号映回原消息，非法项永久失败，过期项按 TD-36 计数。合法项只在提交行数和受影响行数等于去重后预期行数时逐条 ack，结果不明按原主键重投。写之前以内存字节和 TD-34 编码预算分别截批，达到 1 MiB 或行数限制先到者即写，不能用“每条约 2 KiB”推断每批必能装满。

上述四类新增持久消费使用 MQ-32 已登记的 TDengine 覆盖写或 PG 状态条件推进，不再写 inbox。导出 Prepare 的外部副作用按 ADR-0036 可重做。按最多 4 个副本核算 MQ-53，处理凭证的 M=1，基数 `4×(64+4×1)=272`，余 1776，足以吸收每秒 10 个、7 次退避合计最多 127 s 的孤立失败。归档在途上限 `4×(256+2×500)=5024`，余 3168 个，覆盖每秒 20 个孤立失败、7 次退避总计最多 127 s 的 2540 个名额。timer 与 export 分别为 40、12，余 88、20，分别覆盖每秒 5 个、1 个孤立失败的 15 s 退避。整体故障走暂停，不能按这个允许速率持续制造 DLQ。归档最坏处理预算为 100 ms 攒批、2 次各 10 s 写入、2 次各 2 s 关闭余量、5 s 补偿，共 29.1 s。导出每步授权、读取、S3 与提交共享 90 s，总读取 ≤ 60 s，预留 20 s 对象写入和 10 s 授权与提交，禁止靠续期延长 handler。P2 的 `pkg/lro` 对置失败事务和终态后处理各留 `(AckWait-HandlerTimeout)/3`，按表中设置可再用 60 s。为满足退出预算，`RunnerOptions.SettleTimeout` 追加可选时限，零值保持原算法，正值只能缩短。导出取 10 s，两个收尾阶段和 handler 共 ≤ 110 s。

新增 INGEST_RECEIPTS 仅绑定 `ingest.receipt.*`，WorkQueue、DiscardNew、MaxAge 24 h、去重 10 min，生产 8 GiB、开发 1 GiB。消费初始 DeliverAll、显式逐条确认。仅 processor 可按 [上行设计](p3-ingest.md) 发布。流满或 PubAck 不确定时，已产生的业务事件按原字节重试，保留源投递、退避或暂停，不能先 ack 源项。业务完成后至发布凭证之间退出也按原受理事实恢复，不再执行脚本或重复动作。凭证自己过期时，若底层源已确认，不一定还有重投机会，必须靠原始凭据核补，否则按第 5.6 节登记缺口。

**巡检**由 scheduler 每日 UTC 02:10 发 `timer.data.orphan_check`。仅平台租户、owner=data、kind 和 key 为 orphan_check、version 为 UTC 计划日 YYYYMMDD、计划时刻精确匹配且已到、空 payload 才可登记。启动及每小时以当前最近应运行日核对完成水位，漏多天合并一次全量巡检并记缺口。平台部分由 writer 核对流位图、前缀、检查点和退役意图，在平台租户的 `data_orphan_check` 行单独记完成日和结果，api 等两部分均完成后结清。仅当尚未激活接入证据且 `ingest_health` 整表为空，平台侧无核对对象，API 可独立结清并保留空的 `platform_day`。激活后该记录不能代替完整双侧完成证据。由 api 按租户分页核对状态前缀、聚合读取与暂存引用、导出任务与 spec、策略与计划、窗口与批次及名册引用、配额及失效租约。PG 核对保留断点，每批至多 1000 个元数据引用，同租户串行。TDengine 行数另验前一日新发布窗口和每租户按时间轮转的 100 个历史窗口，复核前后代次一致才比较。P4 起行数不足时按名册逐设备比较，缺少的设备经 `device.ResolveDeviceTargets` 核实已删除的不计入应有行数（[清理与注销](p4-purge.md)第 6.3 节）。只记录异常、计数和告警，不自动删除孤儿。对象到期规则与任务正常清理独立运行。

**DLQ 登记和权限**按 [P3 共享契约](p3-contracts.md)、[消息规范](../standards/messaging-nats.md) MQ-59～60 和 [data 设计](data.md) 第 6.9 节执行。

- `registry`、`Recipients`、`MetricConsumers` 与 payload 解码白名单同步所有新 durable，即使禁止重放也须可定位。取真实 `dlq.{service}.{durable}`，校验原 subject 与过滤器、来源和头字段唯一性、ce-source、类型、租户、分区、原 mid 与载荷一致。P3 只暴露脱敏标识、失败原因及计数，激活后截断的旧设备消息仅能审计查看和丢弃，密文、模板、收件人与原始正文不回显。仅平台租户有权限的 USER 可以处理死信。单条和批量校验相同，重放、丢弃先提交审计，失败或结果不明补记失败。
- 新增允许重放的来源限 `rule-eval` 匹配的 P2 已知设备事件及 `rule-timer/alarm-timer/data-timer` 已登记的业务种类。不能因过滤为 `iot.evt.*.>` 就接受任意新类型。扩宽后的 `data-writer-tdengine` 仍只能按原有 PROPERTY、EVENT、STATUS 白名单重放，P4 增加会落库的 `log`、`job`、`ota` 三类（[数据面](p4-dataplane.md)第 8.4 节），其他仅用来登记序号的种类不能由该入口发布。设备事件必须确认类型、分区、产品、设备及发布者，核对原始来源代与首次规范化凭据，保持原始字节及 simulated、backfill、逐点 rule_eligible 的存在位和值、原 receive_time 及原上行坐标，rule 按已决定版本和动作键处理。到期消息由 owner 复核 PG 意图、版本、时间和已定案记录才可推进，data-api 无权跨服务读取定时器。巡检由本地漏日核对恢复，含 `notify-timer` 在内拒绝巡检裸重放。
- `data-ingest-receipt`、`data-rule-exec`、`data-task-export`、其他 LRO、`rule-sink-<group>`、`rule-sub-index`、NOTIFY 和新增业务 DOMAIN 禁止直接重投。由原服务按本地事实和当前权限补偿，rule 重新发布原始归档记录须沿用 record_id 且核对去重窗口已过。任务已失败时重新授权创建新任务。范围失效的 core 广播没有 durable，按主库版本追赶，禁止把死信改写成广播。获准的 DLQ 重放保持 ce-id，`Nats-Msg-Id=<mid>-r<n>`，设置 `Iot-Replay: <n>`。原消息仅获 PubAck 后方可按流程删除。
- NATS ACL 为 writer 增加 RULE_EXEC 与 INGEST_RECEIPTS 的消费权，为 api 增加上述两个 durable 的消费权。连同流校验、拉取、确认、MAX_DELIVERIES 通告和按序号转 DLQ 的最小权限一起生成。只有 rule 可发 `rule.exec.*`。api 不持有 INGEST_RECEIPTS、RULE_EXEC、SINK、SUB、NOTIFY、TASKS 的发布权。按 [部署隔离设计](p3-operations.md) 对宽泛的 `dom.>`、`timer.>` 追加明确 deny。保留 P2 已登记的可信来源集合及对 data-api 被攻破后可伪造部分事件的风险告警。

- writer 的共享检查点额外只需发布查询请求到 `$JS.API.STREAM.INFO.UPLINK_{p}`、`$JS.API.STREAM.INFO.SCRIPT_RETRY`、`$JS.API.CONSUMER.INFO.UPLINK_{p}.processor-uplink`、`$JS.API.CONSUMER.INFO.SCRIPT_RETRY.processor-script-{pool}`，按实际分区与池清单展开。复用 EVENTS 的 INFO、已有专用消费与收件箱。P2 的 `STREAM.MSG.GET.EVENTS_{p}` 和无过滤后缀的消费者创建授权已具备。禁止给 writer 新增 UPLINK、SCRIPT_RETRY 的 MSG.GET、直接读取、订阅、消费创建或修改权。首次切换的 device-status 静止复核由部署维护角色执行。
- 启用遥测日志后，检查点另需 `$JS.API.STREAM.INFO.TELEMETRY_RAW_{p}`、`$JS.API.STREAM.INFO.TELEMETRY_{p}`，以及 `KV_iot_telemetry` 的 `STREAM.INFO` 与 `STREAM.MSG.GET`。离线恢复作业在来源代登记后需要同样的读取权。裁剪使用计划维护身份，普通 writer 连接没有清理权。
- P2 交接时按 `pkg/mq.ConsumerSpec` 将 `data-writer-tdengine` 的三个过滤器原位变为 `iot.evt.*.>`。写入前置校验按 subject、ce-type、来源、租户和原消息校验结果判定需写或仅登记类型，避免把 COMMAND 交给原始属性解码器。扩宽增加 RAW、REPLY、DELIVERY、COMMAND 等的保留时间及网络流量，须同步 MQ-45、消费者白名单、负载脚本和 DLQ 过滤测试。不得删除旧 durable 来消除空洞。

## 9. 容量、配置与故障隔离

### 9.1 规划假设

采用 [P3 验收](p3-acceptance.md) 的 M1，10 个租户各 10 个产品，设备数分别为 6×1500、800、100、80 和 20。合计 10 万设备，每台 10 s 一条，每条 PROPERTY 带温度和辅助 seq 两个同毫秒合法数值点，只有温度参与匹配。平台每秒 10000 条属性事件、20000 个点、100 条需归档的执行摘要。M10 为 P5 的 100 个同形租户，每秒 100000 条事件、200000 个点和 1000 条摘要。下表为满负载连续运行的规划值，折算 1 GiB = 2^30 B，未假设压缩收益。

| 项目 | 推导 | M1 | M10 |
|---|---|---:|---:|
| INGEST_RECEIPTS 停写缓冲 | 单副本 8 GiB，每批存储含头按 2 KiB 计，最久 24 h | 1000 批/s 约 69.9 min | 2000 批/s 约 34.95 min |
| PG 连续处理 | 1 秒一份检查点，含索引按 2 KiB，保留 48 h。单次持续缺位另按 24 h 内 U、R、E 各一份同输入速率的 8192 位块、每块含索引 2 KiB | 337.5 MiB，加约 0.60 GiB | 337.5 MiB，加约 6.03 GiB |
| PG 连接前缀 | 每台含索引和候选按 512 B，时间序列仍在 TDengine | 48.83 MiB | 488.28 MiB |
| PG 聚合读取 | 每秒 1 / 10 轮，每轮一批，24 h 内每轮和批摘要合计按 2 KiB，加 35 天每轮 128 B 墓碑，未决计划另计 | 168.75 MiB 加 369.14 MiB | 1687.5 MiB 加 3691.41 MiB |
| RULE_EXEC 停写缓冲 | 单副本 8 GiB，含头与存储开销按 2 KiB/条，MaxAge 24 h、DiscardNew、去重 10 min。可用时间再取与最老消息剩余保留期的较小者 | 11.65 h | 69.9 min |
| `rprop_{pid}` | 全部合格，两列相同毫秒合一行，按 80 B/行、d90 估算，保留与对应原库一致 | 8.64 亿行/天，64.37 GiB/天，5.66 TiB | 86.4 亿行/天，643.73 GiB/天，56.58 TiB |
| `rule_exec` | 每条按 512 B 加 64 B 原文摘要，日入 86400 × 速率，保留 400 天 | 864 万行/天，4.63 GiB/天，1.81 TiB | 8640 万行/天，46.35 GiB/天，18.10 TiB |
| 小时与日汇总 | 所有产品各选 1 列，周而复始每序列每天至多 `24×3+2=74` 行正常写入。按每行 256 B 含过时代次，3650 天 | 740 万行/天，6.29 TiB | 7400 万行/天，62.89 TiB |
| 增量 TDengine 总量 | 上述三项未舍入的单份估值 × 三副本 × 1.3，另加原始库、WAL、备份、临时修复和索引预算 | 53.65 TiB | 536.52 TiB |
| 新增子表 | 单一档位每设备 1 张数值镜像、2 张汇总表，加发生过归档的规则数 R | 30 万 + R | 300 万 + R |
| PG 窗口行 | 每产品每天 25 个独立时段，3650 天按每行含索引 1 KiB | 912.5 万行，8.70 GiB | 9125 万行，87.02 GiB |
| PG 设备名册 | 同产品成员集合平均每天变化一次，按每设备每版本 20 B 含页元数据，3650 天 | 6.80 GiB | 67.99 GiB |
| 暂存批次 | `6×15+8+1+1+1=101` 页/租户/窗，按每天 74 次计算，页面提交后滚动清理 | 74740 批/天 | 747400 批/天 |

- P2 processor 每个分区最多 64 条或 20 ms 成批。按 8 分区、2 副本均匀合批，M1 每批约 12.5 条、800 批/s，以 1000 批/s 规划。M10 按 64 条满批至少 1563 批/s，以 2000 批/s 规划。不能把这些值当成上限。脚本全量转存还要再发重试凭证。若平均批长减半或全部二次消费，缓冲按实测速率缩短。计入非目标 EVENTS 保留的增量为 `额外各类型流量 × 每条落盘字节 × 最慢确认时长`，增加领导者切换和补齐余量，与原有 Interest 消费者取最慢值，不能把 RAW、回复和命令占用记为零。
- M1 的 2 个 writer 共 8 个凭证处理名额。达到每秒 1000 批且留 25% 吞吐余量时，平均处理时间须 ≤ 6.4 ms。M10 按 4 个 writer 共 16 个名额和相同时限验收。PG 在每副本 10 个连接内为凭证最多占 4 个，时序入库的位图按原写批提交而非逐点。先分租户批量推进 STATUS 前缀，再提交整批已成功项的流序号，禁止跨租户 RLS 合写。M1 按 8 分区、每副本每 100 ms 一批另计约 160 次/s 的 EVENTS 合并，动态重连时补测 P2 的 3400 个 STATUS/s。禁止按流体积估算 WAL 与行更新压力，预发实测热块冲突、检查点锁等待、复制延迟和膨胀。达到预算就背压，不能跳过凭证。每次 6 h 滚动基线按 100 台一组至少 1000 / 10000 组，遇高频设备另加分页。
- 共享检查点健康时每轮约读 `2P+1` 个流和 `2P+脚本池数` 个消费信息，P=8、两池时合计 35 次 INFO。前后复核按两倍另加凭证流、拓扑和故障重试额度。按 1 Hz 在整个平台执行，不随规则、租户或 writer 副本重复。登记遥测日志后，每次核实另加 2P 个流的 INFO，每次取样另加 P 次 KV 读取，P=8 时每次核实合计 51 次 INFO。长期未决项不能靠 48 h 回收，按实际滞留天数和流量扩储。
- 周期聚合正常专项 M1/M10 每秒 1 / 10 次，每次 36000 行，单库约 37 / 370 条 SQL 每秒。按每候选返回行 128 B 估算约 4.39 / 43.95 MiB/s。单调用最多持有 4 库各 1000 个原始候选和每设备一个当前最优值。大窗每租户同时 1 批，单副本全体最多 1 个续算调用，先满足普通批次。100 台 31 天单库约 26800 条键集读取、600 次分片提交，候选总载荷约 3.19 GiB，按每片 64 KiB 至多约 37.5 MiB 暂存写。预留每秒 1 片时约 10 min，另计首轮规划、授权和重试。每租户最多同时保留 2 份活动大窗计划，活跃对象按每计划 2 份 64 KiB 计，额外孤立暂存写入每天每租户 ≤ 1 GiB。超限停止准入，禁止隐式跳页或以省略设备满足时延。
- 数值镜像单独占三副本含余量 22.07 / 220.65 TiB，实际按各档位行率、实际列宽和 KEEP 分别积分。档位变更可使同一设备在 4 个设备库都留下镜像子表，新增子表上界为 `6×历史设备数+R`，每个档位最多每产品 1 张镜像超级表。P3 权限证明缓存按 [运行时](rule-runtime.md) 另计单份 384 B/设备加每属性 192 B，M1、M10 分别约 73.24、732.42 MiB。
- 按 [data](data.md) D11 和 TD-35 分别统计普通表及合格子集的真实列集合。M1 一档、100 产品、每表仅一种列集合时，每 writer 新增 100 条镜像缓存语句。M10 为 1000 条。按两个 writer、每千条 0.4 GB 另留 0.08 / 0.8 GB 对应的写端 taosAdapter 内存和 200 / 2000 个线程。按 4 个 writer 验证 M10 凭证吞吐时，相应镜像预算增至 1.6 GB 与 4000 个线程。仅在普通表和镜像都各一种集合时才接近两倍，混合资格可能拆出更多集合。每库 16 个写会话、每会话 256 条最多 4096 条，含原有语句总数预留一倍余量并复核哈希偏斜。超出先调整会话、线程和内存后放量。停写 30 min 且恢复 15 min 内追平，M1 原表及镜像分别至少 30000 行/s，同时达到 60000 行/s，P2 单写压测不能证明此值。
- 核销以每租户 8、2 条/s 的两条活跃规则分组，10 s 各成一批 80、20 项。M1 正常 2 RPC/s、100 项/s，M10 正常 20 RPC/s、1000 项/s。预留两倍总额 4 / 40 RPC/s，另限归档补发每租户 2 条/s。待核销字节、保留和在途由 [rule](rule.md) 单列。历史模型或名册高变时单测对象和 PG。若每天 74 次计算的设备名单都不同且每次都发布，最终每日 25 个窗口至多保留 25 份可见名册，另计候选与 24 h 清理宽限，不能按每产品每日仅变化一次估算。
- 单序列只发布 25 个不同时段，74/25 约 2.96 倍为保留重算代次的代价。时序库保留基于 ts，重算不会延长生命周期。设备变动频繁时按实际不同名册数重算 PG 空间。增加路径数按比例重算驱动扫描、行数和存储，不能把每产品上限 10 列视为已配置容量。超过已核准的全局空间、请求并发或恢复吞吐时停止启用新策略。生产前用实际列宽、迟到率、修订比例及磁盘增长重算。数据盘水位达 80% 先暂停历史重算，再停止新导出和新策略，保留原始写入与巡检。
- 每租户每个小时计划 303 个小时批，日切另 202 个日批。M1 每次全量约读 1.08 亿个小时原始点和 17.28 亿个日原始点。均匀错峰是平均场景，还要测全部租户同分钟到期。按最近小时 15 min、日 60 min 目标，分别至少处理 3.37、0.57 个百设备页/s，另计跨库或超大设备。高负载 tenant 只允许一个活跃历史补算，当前窗口先行。
- 导出每租户成品生命周期预算 `10×7×256 MiB = 17.5 GiB`。正常暂存接近待导出字节数，按 2 个活动任务和每个 256 MiB 源、256 MiB 上传中另留 1 GiB。失败重试和进程中断的暂存会放大用量，按每个对象操作的实际字节累计，超出租户日暂存写入 8 GiB 拒绝新任务并告警。降采样暂存分开限流。对象未及时清理时以实际占用为准，不能只按活动任务数推导空间。
- RULE_EXEC 独占 subject，TASKS 仍供 LRO。开发的 1 GiB RULE_EXEC 空流在 100 条/s 下约 87 min。满流拒绝新消息，rule 按原 outbox 或已保存摘要补发，禁止丢弃未投递的记录。MaxAge 到期可能直接淘汰未消费记录。到期前用规则执行台账和归档记录对账，无法补发的记录必须登记缺口、告警并在查询中标明。

### 9.2 配置与资源

沿用 `IOT_DATA_` 与两个单元，M1 各 2 副本、上限 4。api 每副本 4 核、2 GiB，writer 每副本 2 核、2 GiB。PG 业务池仍各 10，api 平台池 2，合计 M1 为 44，最大 88 个客户端。writer 独立登录替换既有业务池账号，计划维护不增加 PG 连接。新增任务不能借平台连接执行租户读写。压测覆盖数据库代理、CPU 限制及实际 RSS。

| 配置组 | 初始值与限制 |
|---|---|
| `query` | api 查询池 32，每租户同时最多 8 条语句且 ≤ 池的 1/4，每请求最多并行 4 条。新增规则聚合、导出、降采样、归档核销在此总限制内每租户分别至多 2、1、1、1 条。核销另由 rule 按租户租约在所有调用副本间限并发 1，data-api 每副本至多 4 条。四类在每副本合计最多 12 条，至少留 20 给交互流量 |
| `analytics` | 状态与插值共用 200000 行扫描上限，查询总时限 4 s。规则调用 deadline 覆盖 4 s 计算并由较短的上游截止时间裁剪。不得让内部重试跨过规则的判定期限 |
| `export` | 每副本同时 2 步。下载默认 5 min，阶段配额见第 6 节。单步暂存按 8 MiB 分片，读取、编码、上传分别有界，单步内存上限 128 MiB。使用有限大小缓冲池，禁止全表读入内存 |
| `rollup` | 每副本最多同时 4 个读批、2 个写批。读写租约均为 90 s，单批读工作截止 60 s，写工作截止 30 s，下一页重新领取，租约过期后才可接管。PG 故障以 1 s 起退避至 1 min。连续 12 次仍失败标 GAP，恢复后从原始数据按第 7 节重算 |
| `rollup.dispatch` | api 按下一次尝试时间发现有待办的租户，每 5 s 一轮，批量至多 100，轮转游标。writer 从已知路由表每 10 s 轮询空闲租户，有任务则在本租户每次最多处理 4 批后让出。M10 空闲探测每个 writer 约 10 个短事务/s，超过此租户模型须重测 |
| `ingest` | 每秒发起共享检查点，租约 10 s、每 3 s 续租，INFO 每次 ≤ 1 s。流代、实际脚本池和分区配置随发布清单核实。PG 状态位合并和 STATUS 前缀占原始写入批约 29.1 s 之外的 900 ms 余量，最多 800 ms，超时不确认并按故障范围暂停 |
| `telemetry.enabled` | 标准部署默认启用，独立运行默认关闭。启用时 `writer.ingest.source_epoch` 必填，分区数不超过 512，见 [data 设计](data.md)第 6.1 节 |
| `writer` | 维持属性、指令、最新值、追踪原限额。归档使用 `iot_ops`，降采样使用 `iot_rollup`，每库每副本另限 2 个写会话、固定列计划，避免挤占设备档位库 |
| `iam/device/product/scheduler` | iam 1 s、device 5 s、product 1 s、scheduler 2 s，受更短父截止时间限制。仅幂等只读请求在预算内允许一次重试。登记按原持久请求号后台重做 |
| `oss` | 只用平台固定自托管地址和 `pkg/oss`，聚合分片对象仅 api 可访问，单次请求 ≤ 10 s、最多 3 次尝试，仍受所属阶段总时间约束。api 与 writer 独立凭据，writer 仅读指定 rollup 暂存前缀。部署实际验证跨前缀拒绝，Secret 文件注入，生产拒绝开发凭据 |

按 [P2 data 设计](data.md) D8 扩展同一个 Executor。先预留总名额和后台子限额，获取不到立即限流或由后台退避。驱动假死时按截止时间返回，等实际 goroutine 退出再归还两个名额。跨库扫描顺序复用已取得的名额，不能每个库另开一套池。健康探测独立。停止时先停拉取、停租约领取并撤就绪，再等待有界步骤和已放弃语句退出。api 进程停止预算 120 s，容器宽限 150 s。writer 分别为 45 s 和 60 s。

### 9.3 可靠性与安全

| 故障或威胁 | 检测、降级与恢复 |
|---|---|
| TDengine 或 adapter 假死、盘满 | writer 沿用 P2 共用写熔断，暂停归档拉取和汇总写批。探测通过后小批实写确认，再恢复。查询侧只有确认的连接故障触发全局熔断，单租户慢查询只占其配额。监测流最老记录、剩余缓冲和挂起语句 |
| IAM、device 或 product 不可用 | 拒绝新增授权，读请求失败，已有后台任务退避。失效版本、停租、删除和密钥过期拒绝继续。结构查询不确定不能生成空窗。授权租约与失效规则按 [配套服务](p3-integration.md) 执行 |
| scheduler 不可用或重建 durable | 记录登记意图和本地高水位，订阅恢复后按连续 seq 和本地时间边界补洞。重算任务用原窗口，不能迁移到恢复时刻 |
| PG、NATS 或对象存储中断 | P2 依靠路由缓存继续普通写的能力受新增处理凭证限制。PG 全面不可用则 `data-writer-tdengine` 和 `data-ingest-receipt` 暂停拉取并续期，已写未证的项恢复后按原键补写，其他 writer 仍按各自熔断和回填约束处理。没有提交记录时不 ack，提交响应丢失按稳定业务键核实。暂停整体故障消费者。TASKS 消息已过期或卡住时由 Cleaner 结束，不能绕过步骤号。对象操作超时区分可确认的完成与未确认，未确认不签发 |
| SQL 注入、跨租户或对象替换 | 对象范围逐请求校验，严格类型检查、租户显式谓词与 RLS 同时生效。对象键服务端重建，校验长度和摘要，签发只读最终键，严禁给暂存签名。数据服务没有租户控制的出站地址 |
| 导出泄漏或恶意重放 | 请求速率、租户并发与总量双限，按业务操作写审计，签发和状态读取分权，敏感字段在 proto、日志、错误及审计摘要中脱敏。平台 DLQ 权限与租户运维权分离。疑似伪造必须停重放、查审计和真实归档，再决定是否恢复 |

审计统一经 `audit.data.{entity}.{action}`。覆盖 `rollup_policy` 创建、修改、停用、重新授权和安全暂停，`data_export_task` 创建、取消、结束与签发，巡检、补缺和清理的运行摘要，以及原有的 schema、DLQ 操作。带规范化前后元数据、范围摘要、业务 ID、主体、结果和计数，不带可执行输入与原始点。任务以每步进度指标代替逐行审计。跨租户任务按 PG-28 写平台审计，租户操作按数据归属写入，审计失败不放行敏感结果。

## 10. 监控、告警和验收

### 10.1 指标与 SLO

沿用 [data 原有看板与 SLO](data.md) 和 [可观测性规范](../standards/observability.md)。新增的后端聚合和批处理单独计分，不纳入 P2 北向原始、最新值、聚合的时延分母。北向新增查询计入 30 天 99.9% 非服务端错误目标。Sloth 分别生成延迟和可用性的多窗口燃烧率告警，门禁另用实测请求样本计算 P99。短时试验只能验证该轮目标。

| 指标 | 口径与判据 |
|---|---|
| `iot_data_queries_total{query,result}`、`iot_data_query_duration_seconds{query}` | 复用 `server/register_query.go`，查询种类新增 state、interpolation、rollup、rule_aggregate、rule_execution。鉴权后至结果，含设备复核、排队、跨库归并及超时。状态、插值与汇总北向查询 30 天各 99% 在 2 s 内，规则聚合 99% 在 4 s 内，监控 2、4 s 桶 |
| `iot_data_analysis_scanned_rows_total{query}`、`iot_data_analysis_fallback_total{cause}` | 按查询分类统计回读原始行数。跨库重叠、重排、拆片单独计数，对照父请求、驱动挂起数和池占用 |
| `iot_data_rule_exec_delay_seconds`、`iot_data_rule_exec_records_total{result}` | 从 rule 固化的 record_time 到写入确认，按 written、retry、expired、invalid 分类。30 天写入延迟 ≤ 5 s 占 99%，重试全部保留，独立监控过期、DLQ 和最老待发，验收另从源决定的提交时刻逐 ID 核实 |
| `iot_data_rollup_delay_seconds{granularity}`、`iot_data_rollup_windows_total{granularity,result}` | 小时、日各用一类标签。从目标计划时刻至整代发布，时延仅计近期，补算按 repaired 另计，30 天近期窗口在 900、3600 s 内发布各达 99%。按 published、repaired、stale、gap、invalid 核对数量，重算尝试不重复计发布 |
| `iot_data_rollup_overdue{granularity}`、`iot_data_rollup_integrity_errors_total{kind}` | 每分钟轮转租户统计超过目标还未发布的窗口，另计对象摘要、名册、行数和代次冲突。只对本轮成功完成的扫描发布存量，缺采集不能读成零 |
| `iot_data_export_duration_seconds{format,result}`、`iot_data_export_stage_bytes_total{stage}` | 创建至终态，按 CSV、XLSX 和 succeeded、failed_dependency、failed_business、canceled 分组。暂存写、重试写、成品写分别累计。配合 LRO 卡住和终态计数识别对象存储问题 |
| `iot_data_ingest_checkpoint_age_seconds`、`iot_data_ingest_missing_sequences{source}` | 前者从最近 ready 的 cut_at 算起，无有效点时另置不可用标记。后者按 UPLINK、SCRIPT_RETRY、EVENTS 统计冻结目标内未证位数，不能直接用 LastSeq 减去已处理最高号。配套凭证处理耗时、合并块数、跨代拒绝与待修复位图字节 |
| `iot_data_status_prefix_invalid_total{cause}`、`iot_data_aggregate_parts_total{result}` | 记录缺少基线、失效、迟到修正、覆盖冲突与分片完成、租约丢失、进度丢失重算。另核对最大前缀推进延迟、最慢未结算批次和临时对象字节 |
| `iot_data_coverage_gaps_total{source,cause}`、`iot_data_archive_checks_total{result}` | 按 raw、mirror、status 和升级、缺失、写入、模型、保留冲突记录新缺口。按四种核销结果分别计数。另列镜像写入延迟、双写未完成数、各库缓存语句、名册唯一页和字节、修复序号未追平的窗口数 |
| `iot_data_grants_total{operation,result}`、`iot_data_orphan_findings_total{kind}`、`iot_data_last_inspection_timestamp_seconds` | 查询、归档读取、导出、签发和策略五类操作，按允许、拒绝、依赖失败计数。巡检分任务、策略、批次、名册、配额、流前缀、状态前缀和聚合暂存八类，完成水位取 PG 最后完成时刻 |

- 额外时延桶包含 5、30、60、300、900、1800、3600、7200 s，适用目标及单位写入 Help。按增量报警的固定组合预置为零。单指标每实例 ≤ 1000 条序列，标签禁止 tenant、设备、规则、完整 subject、对象键与错误文本。对账台账用业务 ID 去重，不能从累计收到数减累计写入数推导缺口。
- 复用管理端口的 `/healthz`、`/readyz`、`/metrics`、`/buildinfo`。启动验证配置、必备迁移、身份和消费登记，退出前撤就绪。TDengine 停机时 writer 必须能启动并进入暂停等待。导出存储不通时关闭导出准入，保留既有设备写入及可用查询。活性只判进程循环，禁止因对象存储、授权或时序依赖一次超时重启整组服务。
- 追踪从 gRPC 或消息接收创建 span。跨多条消息的写批用 span links，可按原 mid 在边界日志查到写入结果。记录查询规划、授权、TDengine 分批、导出 Prepare 和 Apply、计划核对、封页及切换。只留有界枚举、时长、行数和经准许的关联标识。展示一次跨库回读与一次批次失败从 Grafana 到 Tempo、Loki 和审计的定位路径。

### 10.2 值班处置

在 `deploy/observability` 的 data 看板中按 api、writer 拆分交互与后台资源，再按第 10.1 节展示错误预算、队列剩余时间、日期缺口、权限失败和对象写放大。更新 `prometheus/rules/data.rules.yaml`、`slo/data.yaml` 和生成规则。每条告警补 `docs/ops/runbooks/data/` 下对应手册，包含当前值、停止条件、复核与升级责任人。

| 告警与级别 | 判定 | 先做的操作与恢复依据 |
|---|---|---|
| `IotDataAnalyticsLatencyHigh`、`IotDataRuleExecLagHigh`，warning 或 critical | 各自延迟 SLO 多窗口燃烧，另核对未完成项 | 先看最老 outbox、consumer 暂停、查询池与 driver 未退出语句，暂停历史重算。恢复后对比源提交、TDengine 时间和积压，不靠重启清计数 |
| `IotDataRuleExecGap`，critical | 5 min 内过期或核实不可恢复归档新增 ≥ 1。流剩余时长由统一 MQ 低缓冲告警处理 | 停非必要重算，保护流和原始执行证据。按源摘要补发，保持 record_id 和 record_time。按 rule_id、时间及 revision 再查，缺口未消除前对外明确标注 |
| `IotDataCheckpointStalled`，warning 或 critical | 超过 15 s 无可用检查点持续 1 min 为 warning，超过 5 min、确认出现无法补齐的位或流代变化立即 critical | 看 UPLINK、脚本池并集、EVENTS 最早缺位和证据来源，核实处理凭证、流配置与写入记录，先补事实再推进前缀。禁止手工把位图改满 |
| `IotDataStatusPrefixAtRisk`，warning | 旧截点距离完整性下界不足 1 h 且下一基线仍未就绪 | 优先折叠，暂停缩短 KEEP。越界后阻断受影响设备并重建基线，不能借当前状态倒推 |
| `IotDataMirrorCoverageLost`，critical | 5 min 内镜像新增缺口 ≥ 1 | 冻结相关周期判断，核实 processor 版本、写代、原位资格、双写回执和剪枝界。无法证明的旧范围不得恢复为合格 |
| `IotDataArchiveMismatch`，critical | 5 min 内出现 ≥ 1 个 CONFLICT | 立即隔离对应待核销项，以 rule 原始字节、出站账和 TDengine 摘要对照，未核清不得自动补发 |
| `IotDataRollupLate`，warning | 小时或日 overdue 非零持续 10 min，或连续 5 min 无统计 | 核实计划分钟、确认前缀、授权、停租代次、失败批和应补起点。先处理近期，再在 KEEP 内补算，过期区间保留缺口 |
| `IotDataBatchIntegrityFailure`，critical | 5 min 内摘要、名册、代次冲突或不应缺失的已发布行增加 ≥ 1 | 停止对应产品发布，隔离异常代次，核实对象写权限、TDengine 表和 PG 指针。新建完整代次验证通过再切换，不把部分结果改成成功 |
| `IotDataExportFailureHigh`，warning | 15 min 内至少 10 个非取消终态，依赖故障导致的失败占比 > 10% 持续 5 min | 核对对象可用性和未完成上传、活动数、超时、生命周期。失败任务经新授权另建。疑似误签立即删除对应对象和核对审计 |
| `IotDataGrantCheckUnavailable`，warning | 持续 5 min 每分钟有主库授权依赖错误 | 复核 iam、device、部门版本和服务身份。恢复后逐批重验，不能开放默认 ALL |
| `IotDataOrphanFound`，warning | 1 h 内新增孤儿，或启动追赶后离最近完成超过 26 h 持续 10 min | 以租户及计划日核对审计、清理钩子和中断位置。只按有证据的业务修复流程恢复，禁止巡检自动删除 |

### 10.3 测试与门禁

本节是实施时的试验设计。[P3 总体验收](p3-acceptance.md) 规定混合模型、故障注入和证据保存。每项额外测试都应带固定种子、UTC 时间轴、运行标识、依赖镜像、脚本版本和独立预期值。

| 层次 | 输入、故障与通过条件 |
|---|---|
| 单元和属性测试 | 注入 `pkg/clock`，表驱动固定第 4、5 节数值。随机拆页、跨库分配、重复采样和稀疏列输入比对独立参考实现。所有段连续覆盖请求，已知和未知之和为 b−a。覆盖恰好最大间隔、首点、右端、同毫秒、旧 epoch、重复开始、负数恰半、整数极值和非有限数 |
| 解析与限额 | 路径、分页令牌、过滤、来源 oneof、CSV、XML、时间运算及批次解码 fuzz。恶意标识、跨租户页令牌、空设备集合、SQL 元字符、超深数据、长文本及溢出输入不能改变 SQL 结构，逐项验证每个上限、上限加一与拒绝原因 |
| 数据库集成 | testcontainers 实例使用 PG 17 与 TDengine 3.4.3.9，真实读写端点。测 RLS、平台列权限、目录漂移、重建、NULL 语义、复合键重放、同一毫秒不同主键、KEEP 边界、切档重复和游标稳定。核对生产计划与单库窗口和插值对照查询，记录每个算子可用条件及分歧 |
| 权限和导出 | APP 密钥轮换，SELF、跨部门、部门移动、删除再同名创建、停租再恢复、代租户和不同主体共用 request_id。分别在 Prepare、上传、完成、签发前撤权。断开对象存储、发生并发取消、响应丢失、重跑旧步骤，成品与检查点逐字节绑定。由独立解析器核对 CSV、工作簿内容与公式防护，同 request_id 重签、过期、前缀越权和签发暂存均失败，已签出的 URL 按剩余时间复核 |
| 降采样和巡检 | 多租户计划错峰、同一分钟集中、重投、乱序、旧修订先后交错、定案超过 30 天和 24 h 边界。旧 worker 在新代发布后才完成，读者只能看到同一窗口的一代。删除候选对象、插入重复成员、缺少已发布行、替换批次引用和清理竞态不能出现伪空窗。巡检漏日只追赶一次，跨重启保留断点 |
| 消息与恢复 | 真实 JetStream 复核 ACL 与每个 durable，DLQ 允许项和禁止项正反例，写成功未 ack、同 ID 冲突、超过去重窗口后补偿均核对业务唯一行。对 TDengine 整体停机 30 min 的 P2 试验叠加执行归档，暂停后投递次数不持续增长，继续流入时恢复后 15 min 内补齐本轮两类数据，DLQ 无新增 |
| 端到端 | 冷柜设备上报经真实 apigw 查询状态、插值、汇总与导出。按 mid 关联等待、一次动作、一次终态、告警和后续修订。复核无权设备、平台安全和已删除对象均不披露。删除、回滚、清理和下载的审计可逐一定位 |

**原始六项反例回归**与 [P3 验收](p3-acceptance.md) 同时执行。

1. 普通属性同毫秒先合格 2 再补报 99，混合含不合格、未来、缺位、模拟值及非数值列，分别在两侧写后中断。最终普通表可为 99，镜像仍为 2，缺资格不能靠重放、回填或新阈值补造。单位改变或旧 writer 仍存活不能启用合格范围。
2. 核销覆盖同一 UTC 日的 1、100、101 项、混合摘要与过期项。模拟已发 outbox 清理后中断超过 7 天，仍能查证。只对过 10 min 后复查仍 MISSING 的记录补发。30 天无法恢复须有审计 GAP，原规则动作数不增加。
3. 整窗发布后暂停双写并制造日窗内迟到点。清空积压时即使没有新 cron，修复序号只增加一次。同目标旧 worker 迟到、重复确认及补算中第二次中断均不能把发布指针回拨。
4. 切换 d30 至 d90 后 10 天查询 31 天，另测连续前缀被剪、曾短暂切到 d30、查询期间恰好越界。程序不得把残余数据算作完整结果，规则动作 0，原始不全的窗口保留质量提示。
5. 按第 4.1 节代次 12 与 11 反例及 SLEEP 序列核对。缺少设备创建时间、前缀已剪、时间相同且状态秩不同分别验证，旧代不续期也不触发切换。
6. 5 台设备、1 条路径、10000 窗口。相同名册下只取命中的去重页，若 5 台同页则仅读 1 页。另让每窗使用不同名册，5 台各在不同页，朴素读取将达 50000 × 16000 B 正文，约 800 MB，按 16 KiB 整页估算即 781.25 MiB。实际按预算提前拒绝，PG 字节、SQL 数与进程内存均须可测。分段重读结果逐窗等于独立成员夹具，不能漏行或扩权。

**重投、处理前缀与大窗反例**另做以下注入。

1. 两副本分别写入第 5.2 节 A、B，在普通与镜像任一侧成功后断开，交换重投顺序并跨档位写入，温度和湿度必须分别按列选中 11 与 60。再令 receive_time 相等，各自调换 mid 大小，温度按紧凑 mid 取大者，湿度仍为 60。最新值同毫秒不同 mid 或资格冲突撤证，旧投递和回填不能补签。阈值从 60 s 改到 120 s 时，已按 61 s 迟到判为不合格的源项，即使在 UPLINK 层重新处理也不得成为合格。
2. 已有 5 个低值，最后一个高值已进 UPLINK。分别停在 processor 处理前、SCRIPT_RETRY 某一池、已出 EVENTS 尚未写 TD、已写未登记 PG。5 s 健康心跳正常也必须阻断初次结算。填齐后按固定 U 含该点。另有更晚入流的窗口内点，故意早于首次 RPC 写入镜像，初次统计不纳入，授权更正才可见。另测网关与子设备分区不同、初轮中途换主和断代。
3. 在固定版 JetStream 的 R1 和 R3 实测 `2,3,1` 处理、跨池 `1,4` 与 `2,3`、稀疏尾、MaxDeliver 耗尽、Term、过龄、凭证比源先后到达、凭证重复、Interest 无匹配、消费者丢失与机器重启。核对不可用、可证成功和已知丢失三种结果。缺位未修时 `NumPending=0`、AckFloor 已推进也不能放行。对错误账户尝试发布凭证、读取 UPLINK、直接重放凭证均应拒绝。实测 api 登录篡改流前缀、writer 登录绕过租户策略、普通 NATS 连接轮转计划段均被拒绝。覆盖退役 CAS 成功后断电、PURGE 执行不明与主库回退，核对不可证时冻结。
4. 连续 31 天、每 10 s 一条的单设备 267840 行和单毫秒 200001 候选分别测试。首次原始读取前已提交分片计划，页末同毫秒尚有更优候选时不能提前结算。多库游标、失去租约、对象上传后崩溃、提交丢响应及跨批授权变化都要验证。正常 100 台整轮独立核对 26784000 行、每台 267840 个样本。超额单设备与同一 read_id 过期后重试明确失败。
5. 设备创建早于 d30，半年前上线，静止基线为 epoch 12，验证过期观测、旧 epoch 11、同代 SLEEP 和下一代 ONLINE，前缀已验证也不能凭过期证据计算在线时长。推进时并发插入更早的高代次 STATUS，旧候选 CAS 失败，重读先使用修正基线。切换时无连接记录、旧端缺字段、含有待发送离线通知与平台停写分别测试。
6. 同一窗口先受租户级、后受产品级、再受路径级 raw 事故影响，修复号必须依次取 1、2、3。同一事故重试十次仍占一个号。并发合并调度和跨层级修复不得清除较高号。归档核销检查 `[MATCH,MISSING]` 调换响应、重复 check_id、漏项、非法枚举，整批均不得推进。对已 MATCH、尚未决和两种存根都缺的已发记录分别核对 7 天清理路径。

**负载验收**按第 9 节 M1 以 20% 速率预热 3 min、稳态 30 min、排空 5 min。以稳态输入归属核对 1800 万条 PROPERTY、3600 万个数值点、1800 万行普通属性及 1800 万行合格镜像、18 万份正常终态摘要及额外修订。归档从源决定提交至确认 P99 ≤ 5 s。对所有 record_id 和字段逐项比对，重复投递不能增加唯一行。停机与恢复专项另算，持续 100 条/s、停写 30 min 将增加 18 万条待写，要在恢复后 15 min 内排空且承接新流量，需至少 300 条/s 有效写入。此值针对流内缓冲完好。若 18 万条全部已过期，按每租户 2 条/s 补发，仅补发就至少 150 min，另需计核销与去重等待。

1. 分析专项在同形负载上增加每租户每秒 1 次单设备查询，交替 24 h 状态和 60 s 网格插值。准备一租户 1 万台 3 天历史，其他 9 租户各 1 h，每 10 s 一个温度点，普通历史合计 2.916 亿点。预灌只进入普通表，不能据此核对合格镜像。其余每租户再选一台补齐 24 h。状态使用离散值且明确切换频率，避免超过响应配额。每次 8640 个样本、1440 个网格点，分方法 P99 < 2 s。
2. 另选各租户同产品 100 台在可信切点后实报 1 h，每 10 s 一条，合计 36 万条合格属性事件，按独立序号与采样时刻核对。平台合计每秒 1 次内部周期聚合，轮转同一批设备、温度单列、1 h。每次约 36000 个合格点，返回 100 个结果，P99 < 4 s。选已过窗口且首个连续处理点已完成的固定范围。单独测量从真实关窗到处理点 ready 的延迟，展示等待与重试次数，禁止把 DATA_INGEST_PENDING 当成成功调用。额定负载不接受靠拒绝或漏采样达标。另对单租户超过并发和点数上限发压，其余租户仍满足上述时延与可用性。
3. 降采样分别重算最后 3 个小时和 2 个日窗，按有完整历史的租户核对日窗。预定时刻到整代可见 P99 分别 ≤ 15 min、≤ 60 min，另记录峰值在途、补算欠账和产品分布。试验延长至所有目标窗可核对，单独保留完整日历史租户样本数。P5 再实测百万设备全量日窗和真实重算空间。
4. CSV、XLSX 各取 10 万行、每行约 100 B，健康依赖下分别 5 min 内完成，行序、类型、摘要和计数一致。再测并发达到配额、超限与取消回收。推送进度依提交单调合并，断线重连后通过 Get 验证终态。

## 11. 实施依赖、发布与回退

### 11.1 任务拆分

以第 1.1 节 P2 已合入为前提。每项都要补中英文错误模板、本单元配置校验、追踪与负面测试。DDL、权限、流和路由先按兼容方式扩展，不能用一份未上线的设计代替依赖的实际交付。

| 编号与依赖 | 责任范围和落点 | 独立验收 |
|---|---|---|
| D3-1，P2、共享契约和 ADR 评审 | data、rule、processor、device 与平台组在 `api/proto/iot/{data,event,device}/v1` 定义第 3～8 节方法、资源、事件、错误与审计，登记 PropertyPoint 资格及 DeviceTarget 的创建时刻。补原始 UPLINK 来源、连接状态、聚合 read_id、核销 check_id 与 IngestReceiptBatch。同步 iam 角色目录、apigw 注册、push 的 export 映射和 SERVICE 允许表 | `buf breaking`、生成代码和 OpenAPI 一致，旧客户端兼容，新增内部方法不出网关，越权矩阵覆盖全部方法 |
| D3-2，D3-1 | data 及基础库组扩展 `pkg/tdx` 和 `services/data/internal/{biz/schema,data/tdengine}` 的镜像与固定表、标签与稽核，改造 ingest 双写及 latest 证明，覆盖 SLEEP 解码、状态前缀、完整下界与剪枝。增加 PG 迁移、平台列授权和 PG-18 巡检，推进管理器状态 | 空库、旧档位、重复迁移、并行选主、错误标签、刻意破坏列和半完成建表均可核实，旧表不变 |
| D3-3，D3-1、D3-2、iam 与 device 强复核 | 在 `internal/biz/query` 接入状态、插值及同轮截点、跨页逐列去重和大窗续算，`internal/service` 接收类型化参数。复用授权合并器与查询限额，增加内部调用校验 | 按第 4～5 节固定向量和多库独立结果逐项比对，覆盖 P2 回归、查询熔断和规则聚合时限 |
| D3-3a，D3-1、D3-2、[上行处理](p3-ingest.md) | writer 及 processor 扩展 `pkg/mq`、`iotctl`、流 ACL、原 durable 过滤器、上行处理凭证和 PG 平台位图，落实第 5.6 节并接入 D3-3 上线门禁 | 三段连续覆盖、跨池乱序、过龄、断代与积压反例，封上行切换并核实 DLQ 登记和凭证禁止裸重放 |
| D3-4，D3-2、D3-3、rule 归档生产方 | `pkg/mq`、`iotctl` 登记 RULE_EXEC 与 ACL，writer 接入独立消费与批写，api 增加受限查询、原文摘要核销与限额，扩展 `internal/biz/dlq` 和 `internal/service/dlq_payload.go` | 按 execution 和 revision 验证重投、冲突、未知状态更正、归档延迟、保留边界和禁重放集合，跨服务因果链可查 |
| D3-5，D3-2、D3-3、调度及对象权限 | `internal/biz/rollup`、对应 repo 和 server 注册。实现 cron、缺口和修复序号、按字节限额的设备名册、暂存与条件发布、writer 领取、查询与巡检 | 集中到期、跨代延迟、跨库覆盖、超配额、缺失名册、时区变化、停用与恢复均按第 7 节收敛 |
| D3-6，D3-3、D3-5、私有对象存储 | `internal/biz/export`、`internal/data`、`server/register_dlq.go`、`pkg/lro` 与 `pkg/oss`。共享任务表和清理者，旧 `data-task-dlq-replay` 保留，按 kind 路由终态与清理 | 放大分片边界、清理并发、配额、签发过期、公式注入和失权场景。P2 死信任务可与导出并行，终态扣减互不影响 |
| D3-7，前述全部 | 更新 `configs`、Compose、Helm、观测、运维手册和 `test/{e2e,load,chaos}`，联动 [部署与运维](p3-operations.md) | `make ci`、`make test-integration`、`make cover-diff`、真实端到端和第 10 节混合负载、故障、恢复和回退。保存原始观测摘要、差异与失败记录 |

### 11.2 上线与回退顺序

data-api 与 data-writer 使用相同的 `rollout.internal` 租户名单（环境变量 `IOT_DATA_ROLLOUT__INTERNAL`）。每次启动读取一份不可变快照，缺省关闭。名单按逗号分隔小写规范 UUID，只有 dev、test 可显式使用 `*`。预发和生产逐批追加已验收的租户，核对两个单元的全部副本已切换。名单仅收窄已有授权，不能代替 IAM 主库复核、设备范围或覆盖证明。导出与定时降采样使用内部名单，`rollout.external` 不赋予额外数据权限。

从名单撤下租户并收敛旧副本后，停止新建导出和策略、重新授权、启用调度、领取计算与写入、新的发布和下载签发。已完成或结果未明的写入继续核销，未发出的批次保留原代次和重试预算。历史查询、策略停用、导出取消、证据核查与对象清理继续运行。撤下名单不会替代停用策略或取消导出，恢复前先按下列顺序核对遗留任务和远端调度，避免重新放行时继续已不需要的任务。

1. 在隔离环境先演练 P2 升级。核实只读端点边界、固定库 KEEP、测算过的剩余空间、7 天对象回收和 1 天未完成上传回收。备份 PG，记录 writer schema 登记、既有流配置、各 durable 连续确认位置和基准数据行数。
2. 先扩 PostgreSQL、NATS、IAM 和对象存储权限，预建并验证 `data_writer_app` 的登录、租户隔离和列授权。新增入口和生产者关闭。升级时封上行、冻结相关管理写，核实 UPLINK、各脚本池、状态生产者、device-status 及全部 EVENTS 已排空，排查未处理死信和未确认的发布。停止旧 writer 的新领取、撤就绪、排空在途，禁止旧副本自动扩缩或重调度，停掉全部旧写入及回填进程，撤旧凭据并强制断活连接。生成新部署统一的 UUIDv7 `proof_epoch`，只启动新版 writer 首副本取得 `schema.data`，确认新 `source_epoch` 和旧尾基线，核实镜像与固定表、路由水位、扩宽后的原 TD durable、处理凭证及归档 durable，然后扩副本。按第 4.1 节在静止期间用新版 device 和 data-api 抽取存量连接基线。**禁止 P2 与 P3 writer 混写。**
3. 完成新版 processor 和 api 部署。核实旧输入、旧生产者和旧写者已退出，新版本全量生成资格，所有回填者支持新证明，新任务清理者与两个新增 api durable 已就绪。按租户、路由和模型登记可信切点，先恢复验收租户实报。首次完整三段检查点、流身份、规范化凭据及原始与镜像双写对账通过，完整窗口形成后才放开周期聚合，普通降采样只按自身真实覆盖启用。归档发布、核销、整窗发布、名册、时延、迟到修复和下载合格后按磁盘及负载分批放开，详见 [部署顺序](p3-operations.md)。
4. 发现串租户、异常授权、重复效果或错误代次立即停相关入口及新授权，停生产与新增调度，保留审计和发布证据。性能退化先暂停补算与导出，再按流的实际剩余时间处理积压。已写业务记录不能因回退重复触发。对误签文件按第 6 节撤除对象，轮换泄漏凭据并追溯访问范围。
5. 回退采用兼容版本关闭功能。按第 7 节停用策略、核对远端 revision 和已定案前缀，导出取消或排空，缓冲内归档按原键处理完，核对 PG、TDengine 和对象清单。保留识别资格、镜像和新任务类型的最低版本消费者和清理者。无法保证证明连续时先关闭依赖，重新切代并声明新的完整下界。禁止直接换回无法识别待办的旧镜像。生产迁移只前滚，不删流、不重置游标、不手工删除历史超级表。修复后重验旧代写迟到、授权与积压，再恢复准入。

### 11.3 已定选择与评审状态

- 状态时长按有效证据分段，插值提供锚点，周期聚合只读合格数值镜像。执行归档消费独立流，告警历史由 alarm 保有。降采样以完整代次为发布单位，接受第 9 节的容量代价。未覆盖和已覆盖但证据缺失分别处理。
- 本文承接 [data 设计](data.md) 的 P3 事项，没有待用户选择的产品分支。评审状态为待评审。需在实施时提交固定镜像算子对照、对象隔离与回收证据、授权和版本竞争测试、扩容实测及回退演练。TDengine 社区版只读风险继续受 ADR-0046 约束。长期容量、真实延迟与 DLQ 恢复结论以第 10 节的实际试验为准。

## 12. TLA+ 模型

- 第 5.6 节的连续处理检查点由两个模型验证：[WindowCoverage](tla/ingest/WindowCoverage.tla) 检查 UPLINK、脚本重试与 EVENTS 的截点，[Window](tla/telemetry-log/Window.tla) 检查遥测日志的截点、未决和两条链路并存。性质、反例与没有覆盖的故障分别见[上行设计](p3-ingest.md)和[遥测日志](telemetry-log.md#12-tla-模型)。
- 最新值切换、规则周期聚合、异步导出和降采样早于建模要求，没有模型，修改时须补齐或写明理由。
