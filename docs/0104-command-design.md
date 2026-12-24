# 0104 P2 command（基础） 设计与契约

| 项目 | 内容 |
|---|---|
| 编号 | 0104 |
| 日期 | 2026-12-22 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [command 服务设计](design/command.md)；[P2 数据面共享契约](design/data-plane.md) §5.5～§5.10、§6、§7、§8、§9、§11、§12、§17.1；[总体设计](architecture/platform-design.md) §2、§5.5、§5.6、§6「command」、§10；[设备协议](protocol/device-protocol-v1.md) §4.3、§5.2、§5.3、§5.5、§10、§11.5；[ADR-0023](adr/0023-ratelimit-self-implemented-gcra.md)、[ADR-0040](adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[ADR-0041](adr/0041-state-conditional-update-idempotency.md)、[ADR-0042](adr/0042-script-execution-subprocess.md)、[ADR-0044](adr/0044-scheduler-timer-quota-approximation.md)；[0100 P2 数据面共享契约冻结](0100-p2-data-plane-contracts.md)、[0109 接受 P2 依赖的五份 ADR](0109-p2-dependent-adr-acceptance.md)、[0110 P2 服务设计依赖的 ADR](0110-p2-design-adrs.md) |

## 一、计划

### 1.1 背景与目标

P2 需要 command 向设备下发指令，并保证每条指令都有确定的结果。共享契约（0100）已确定下行与应答的消息、状态机的转移来源、定时器用法与授权边界，留给 command 设计的事项列在 §17.1。本次完成 command 的设计文档与北向 proto，使实现任务可以并行开工。

### 1.2 范围

- 做：
  - 新建 `docs/design/command.md`：完整服务设计，覆盖属性设置与获取、同步与异步服务调用、透传、自定义 Topic、广播、离线队列与补发、取消、回执与状态机、指令记录、定时器意图与终结扫描，并回答共享契约 §17.1 分配给 command 的全部事项。
  - 新建 `api/proto/iot/command/v1/`：指令、广播、脚本熔断人工干预三个北向服务，以及错误原因、审计摘要与对应的生成代码、错误码文档。
  - 给出共享契约需要的调整与规范登记，随 [0116](0116-p2-contract-revision.md) 合入；随实现任务修改的共享配置与代码写在设计附录 C。
- 不做：
  - 服务代码、迁移、部署配置与共享库改动，由设计第 19 节的实现任务完成。
  - 通用 Jobs 引擎（P4）、规则动作下发（P3）、网关子设备下行（P4）、HTTP 长轮询拉取（P6），设计附录 A 只给出扩展点。
  - 规范与其他服务文档的修改，随 [0116](0116-p2-contract-revision.md) 合入，本记录第 2.2 节列出位置。

### 1.3 方案要点

- **指令行是唯一裁决者**：请求副本、应答、送达、补发、重试、超时与扫描都以「按当前状态条件更新一行」推进，`cmd` 事件与定时器意图同一事务写入。
- **先占用后写出**：每次下发先查会话，再在 PG 写入下发租约，有会话时另写首次下发时间，记录结果时释放租约；没有发出过的离线指令因此不会被当作结果未知。只要有一次请求超时就按「可能已下发」处理，超过设备 10 分钟去重窗口后不再补发，也不向调用方返回「保证没有下发」的错误。
- **离线队列**：Valkey 只保存指令 mid，报文、顺序与数字 ID 映射以 PG 为准；以每个 slot 一个代标记加周期核对发现队列丢失，并为丢失定时器的指令补登记重试。补发每轮至多 5 条，余下的登记续批定时器。
- **属性设置后写者生效**：每次写出前复核，只在含有相同属性时取代较早的设置。
- **同步调用**：先登记超时定时器，再并行下发与等待，下发耗时不影响超时的准确性；等待副本收到通知后读取记录返回，返回值总与记录的终态一致。
- **幂等**：`request_id` 由 command 去重，在限流与参数校验之前判断，服务间调用与北向请求使用同一语义。
- **查询与推送合并**：`Command.revision` 与 `cmd` 事件同源，客户端按它判断推送与查询结果的新旧；列表按响应大小提前结束一页，不超过 gRPC 的接收上限；没有设备条件的列表限定时间窗，并使用独立的查询池。

对 0100 冻结的共享契约作以下调整，都不改 proto 字段、subject、ce-type、消费者参数与 scheduler 接口：

| 调整 | 契约章节 | 原因 |
|---|---|---|
| 离线队列只存指令 mid，报文与数字 ID 映射在 PG | §5.7、§7.4、§9.1 | 报文副本会占满与会话注册表共用的 Valkey；映射丢失后等待中的应答无法匹配 |
| `resend` 定时器的键增加「从某条指令开始」的形式；`NO_SESSION` 后按同一会话也登记 | §5.5、§8.2 | 同一会话只能触发一次补发，长队列需要续批；会话待定时也回 `NO_SESSION` |
| 属性设置按「含有相同属性、已写出或可能已写出」取代，每次写出前复核；错误原因统一加 `COMMAND_` 前缀 | §5.5、§5.7、§12.2、§12.5、§17.1 | 不丢弃有效的设置，也不让旧值覆盖可能已生效的新值 |
| command 不申请 iam 的 `iam:department:expand` | §8.1、§11.4 | 部门展开由 device 完成 |
| 补发按指令创建顺序 | §5.5，设备协议 §11.5 等四处 | 放回队列与从 PG 重建后顺序不变 |
| 任一次请求超时即为结果未知，先查会话再创建指令；会话还在而无响应者时按暂时性故障重试；自定义下行为至少一次 | §5.5、§5.6、§5.7、§12.2、§16.4 | 避免设备重复执行，也不误判没有发出过的离线指令；节点短时失去 NATS 连接时不会有新的 ONLINE；自定义下行没有报文 `id` |
| 队列核对为缺少触发点的指令补登记 `retry`；`retry` 每租户每秒至多登记 200 条 | §5.5、§8.1、§8.2、§12.5，设备协议 §11.5 | 定时器消息进入 DLQ 后，在线设备的指令没有其他触发点；大量在线设备没有订阅时，重试会占满全部租户共用的 `command-timer` |
| 不校验服务输出 | §15.5 | 设备已经执行完毕，记为失败会诱导重试 |
| 指令记录中的 JSON 以「能转换为 `google.protobuf.Value`」为原样存放的条件，否则存 base64 对象 | §7.4 | 合法 JSON 不一定能转换，一条这样的应答会使查询一直失败 |
| 透传下行以设备应答终结，不按回执成功 | §5.7 | 按回执成功会使同步读取与调用在没有输出时提前返回 |
| 指令类下行的 `expire_time` 另以首次可能写出的时间加 10 分钟为上限 | §5.5、§5.7、§7.3 | 滞留的补发不会在设备去重窗口之后写出 |

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | command 新服务；iam 权限目录与角色模板、apigw 后端登记、按后端截止时间与 SLI 口径（排除同步等待设备的两条路由）、device / product / scheduler / script 的调用方登记随实现任务修改 |
| API / proto | 新增 `iot.command.v1`，13 个北向方法，全部为新文件，`buf breaking` 无基线冲突 |
| 数据库 / 迁移 | 设计 `iot_command` 库的 `command`、`broadcast`、`command_timer_intent`、`command_request`、`script_circuit_override` 与 `mq_outbox`；本次不建表。`command` 表有 7 个索引，比 PG-35 推荐的 6 个多 1 个，多出的 `idx_command_numeric_id` 是部分索引，只包含开启数字 ID 兼容的产品 |
| 事件契约 | 不新增 ce-type 与 subject；`resend` 定时器的键增加续批形式 |
| 配置 / 部署 | 设计配置项、告警与 SLO；本次不改部署 |
| 租户角色 | `tenant_admin`、`tenant_viewer` 增加 command 权限后，缺少这些权限的自定义管理角色不能再分配这两个模板（iam 设计 §9.5 的预期行为），须写入发布说明 |

### 1.5 风险与回滚

- apigw 目前对全部后端使用同一个 5 秒截止时间，在支持按后端设置之前，超时超过约 4 秒的同步调用（包括默认的 5 秒）会被 command 直接拒绝（设计第 20 节 Q4），因此 command 北向开放之前必须先完成这项修改。apigw 的 SLI 口径须同时调整，否则少量不应答的设备就会触发 apigw 的燃烧率告警（设计第 15 节）。
- 应用主体持续高速下发会显著增加审计数据量（设计第 20 节 Q1），需要所有者决定长期策略。
- 以下规范例外需要所有者确认，确认之前 C1 不能确定对应的列类型与 outbox 保留期，C3 不能确定错误码：

  | 规范 | 例外 | 不接受时的做法 | 设计第 20 节 |
  |---|---|---|---|
  | MQ-42 | outbox 已发布记录保留 24 小时，而不是 7 天 | 保留 7 天，峰值持续时约 450 GB | Q2 |
  | PG-17 | `params_json`、`output_json`、`content_json` 用 `text` 而不是 `jsonb` | 改用 `jsonb`，与 `cmd_log` 不再逐字节一致 | Q5 |
  | API-70 | 同步指令最长等待 30 秒，apigw 对 command 的截止时间为 33 秒 | 缩短同步超时上限，需要修改设备协议 §5.5 | Q4 |
  | API-82 | 返回 `UNAVAILABLE` 时保留一条 FAILED 指令记录 | 改为返回 `FAILED_PRECONDITION` 类错误，调用方须换新的幂等键重试 | Q6 |

- 本次只新增文档与 proto，回滚即删除新增文件。

### 1.6 验证方式

- `api/proto/iot/command/v1` 通过 `buf format`、`buf lint` 与 api-linter；reason 与全部 `errors.proto` 无重复。
- `docs/design/command.md` 与本记录通过 markdownlint 与 Mermaid 渲染校验。
- 逐项核对共享契约 §17.1 的 command 事项在设计中有明确结论（设计附录 B）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0104-command-design.md` | 本记录 |
| 新增 | `docs/design/command.md` | command 服务设计：第 1～21 节，附录 A 遗留事项，附录 B 共享契约要求的对应位置，附录 C 随实现任务登记的共享配置与代码 |
| 新增 | `api/proto/iot/command/v1/{command_service,broadcast_service,command_script_circuit_service}.proto` | 3 个北向服务，共 13 个方法 |
| 新增 | `api/proto/iot/command/v1/{errors,audit}.proto` | 20 个错误原因；审计摘要 |
| 新增 | `api/gen/go/iot/command/v1/**`、`api/gen/openapi/iot/command/v1/**` | 由 `make proto` 生成 |
| 修改 | `docs/api/error-codes.md` | 由 `make proto` 生成，增加 `iot.command.v1` 的 20 个错误原因 |

### 2.2 与计划的偏差

计划范围没有变化。第 1.3 节列出的契约调整全部采纳，随 [0116](0116-p2-contract-revision.md) 合入，都不改变已冻结的 proto 字段、subject、ce-type、消费者参数与 scheduler 接口。

规范例外与其他文档的登记同样随 0116 合入：

| 位置 | 内容 | 是否需要所有者确认 |
|---|---|---|
| NATS 规范 MQ-42 | 受控例外：outbox 已发布记录保留 24 小时 | 是，设计第 20 节 Q2 |
| PostgreSQL 规范 PG-17 | 受控例外：`params_json`、`output_json`、`content_json` 用 `text` 加字节数上限 | 是，Q5 |
| API 规范 API-70 | 注明同步指令最长等待 30 秒，apigw 对 command 的截止时间为 33 秒 | 是，Q4 |
| API 规范 API-82 | 注明返回 `UNAVAILABLE` 时保留的 FAILED 记录不属于部分提交的副作用 | 是，Q6 |
| PostgreSQL 规范 PG-28 | 终结扫描等平台任务按选主租约周期审计 | 否 |
| 安全规范 SEC-55 | 离线队列代标记 `iot:cq:gen:{<slottag>}` 不含租户数据 | 否 |
| LAY-43，观测规范 §2.3 | 透传指令的重新投递方式；指标与告警 | 否 |
| JetStream 容量 §1 | AUDIT 按每次下发一条审计调整容量 | 否 |
| 设备协议 §11.5、§13.1、§13.3、§14.6 | 离线补发按指令创建顺序；未订阅时的重试间隔会因限速变长 | 否 |
| 总体设计 §5.5、§6，iam 与 apigw 设计 | Valkey 键与职责；角色模板、菜单与调用方；按后端的截止时间与 SLI 口径 | 否 |
| `envelope.proto`、`device_event.proto` 注释 | `DeliveryAck`、`expire_time`、`CommandRecord` 各字段的取值规则 | 否 |

随实现任务修改的共享配置与代码写在设计附录 C。

### 2.3 验证结果

| 检查 | 结果 |
|---|---|
| 四轮复核与逐条核实 | 依次为 33、13、9、7 条，全部属实并处理；与建议做法不同之处已写明理由 |
| 请求字段的数量限制 | protovalidate-go v1.4.0：`properties` 取 0、1、200、201 条，`params` 取 0、50、51 条，结果符合 1～200 与至多 50 的规则 |
| JSON 转换为 `google.protobuf.Value` | protobuf v1.36.12：`1e999`、重复键、孤立代理项都不能转换；嵌套超过约 5000 层时可以编码，接收方解码失败。据此确定写入前的判定与 64 层上限 |
| 列表响应大小 | 整数数组编码为 `google.protobuf.Value` 后膨胀 5.5 倍，据此以编码累计 3 MiB 结束一页 |
| 连接到期的宽限 | grpc-go v1.85.0：发送 GOAWAY 后宽限到期即关闭连接，因此 `max_connection_age_grace` 取 40 秒 |
| apigw 可用性表达式 | 以 promtool 验证：只排除两条同步路由的 504 |
| Valkey 停顿时的单次调用时长 | go-redis v9.23.0 与 miniredis，经可停止转发的 TCP 代理，ctx 200 ms：读写超时取默认的 3 s 时为 3.0 s；取 200 ms、不重试时为 200 ms，据此设置 `cache` 的读写超时与重试次数 |
| proto | `buf format`、`buf lint`、api-linter 通过；20 个 reason 与全部 `errors.proto` 没有重复 |
| 文档 | markdownlint 0 项；9 个 Mermaid 图渲染通过 |
| 契约接手事项 | 共享契约 §17.1 的 command 事项逐项核对，对应位置见设计附录 B |
| `make ci` 的全部检查项 | 2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描 |

### 2.4 遗留问题与后续事项

- **待所有者确认**：第 2.2 节标注的四项规范例外（设计第 20 节 Q2、Q4、Q5、Q6）已按推荐方案写入。改变决定时，不接受时的做法见第 1.5 节；Q2、Q5 影响 C1 的列类型与 outbox 保留期，Q6 影响 C3 的错误码，Q4 影响北向开放。
- **开放问题**：
  - Q1：应用主体持续高速下发时审计数据量很大，P5 按实测评估，由仓库所有者与 iam 决定。
  - Q3：`pkg/db.Partman` 只支持按月分区，P5 按压测数据决定是否增加按周或按日分区。
- **北向开放的前提**：apigw 支持按后端设置截止时间，并把两条同步路由从 SLI 中排除（设计附录 C.4）。
- **发布说明**：缺少 command 权限的自定义管理角色不能再分配 `tenant_admin`、`tenant_viewer`。
- **剩余风险**（设计第 5.5、12、14 节）：
  - 自定义下行没有报文 `id`，为至少一次，设备可能收到多次。
  - 两条属性设置几乎同时创建，或判断与写出之间毫秒级交错时，不保证先后。
  - 8 个以上租户同时超过 `retry` 限速时，仍会占满 `command-timer`，由 `IotCommandRetryBacklog` 发现。
  - 全部设备排满离线队列时约占 450 MB Valkey，租户级配额在 P4 提供。
- 后移事项见设计附录 A 的 C-N-1～C-N-8。
