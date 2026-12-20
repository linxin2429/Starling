# 0100 P2 数据面共享契约冻结

| 项目 | 内容 |
|---|---|
| 编号 | 0100 |
| 日期 | 2026-12-19 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [总体设计 §5、§10](architecture/platform-design.md#10-分阶段实施)、[P1 交接 §3.4](0093-p1-completion-handoff.md#34-评审事项与下一阶段)、[0099 ADR 评审与接受](0099-p2-adr-acceptance.md)、[设备协议](protocol/device-protocol-v1.md) |

## 一、计划

### 1.1 背景与目标

总体设计 §10 要求每个阶段先冻结 proto、事件 schema 与共享 pkg。P2 有 connector-mqtt、processor、data（writer + api）、command、scheduler、script-runner、push 七个服务和 Go SDK、模拟器，相互之间经 NATS 与内部 gRPC 协作。本次先冻结这些服务之间的共享契约，作为各服务设计（0101 起）与共享库实现（T2）的共同依据。

### 1.2 范围

- 做：
  - 新建 `docs/design/data-plane.md`：P2 数据面的服务边界、端到端流程、subject 与流、事件目录、消费者、Valkey 键、TDengine 库表归属、服务间内部接口、各服务的 NATS / Valkey / TDengine 授权，以及 P1 移交事项的分配和 P2 验收的映射。
  - 冻结跨服务 proto：补充 `iot.event.v1` 的数据面消息；新建被其他服务调用的内部接口（scheduler、script-runner、connector 等）。执行 `make proto` 并提交生成代码与错误码文档；按 TEST-37 提交新事件的二进制样例与解码测试。
  - product 为新增的契约做最小配套，使 `make ci` 通过：`PRODUCT_SCRIPT_NOT_FOUND` 的 biz 哨兵与英文模板（ERR-41），内部方法清单测试加入 `ResolveProductScript`（该方法由生成代码的 `Unimplemented` 返回，实现随 product 的 P2 修订 P-N-10）。
  - 在 NATS、TDengine 等规范与总体设计中登记新增的 subject、ce-type、消费者、Valkey 前缀和库表。
  - 跨服务决策确需新 ADR 时，起草为「提议」。
- 不做：各服务的北向 API、内部实现设计与服务附录（0101 起逐个服务完成）；上一条 product 配套之外的服务实现，以及 pkg 代码、迁移与部署配置（T2 起）。

### 1.3 方案要点

P2 的范围边界：

| 服务 | P2 范围 | 后移 |
|---|---|---|
| command | 属性读写、同步与异步服务调用、透传与自定义 Topic、广播、离线队列、取消、回执与结果事件 | 通用 Jobs 引擎随 P4 的 Jobs / OTA |
| data-api | 最新值、原始数据、窗口聚合查询，按 mid 查全链路，DLQ 查看、重放与丢弃 | 状态分析、统计计量、异步导出、降采样、仪表盘配置，阶段由 data 设计按依赖确定 |
| push | 属性、状态、指令结果，以及任务状态推送（P1 移交的 device 导入导出任务与 data-api 的 DLQ 批量重放任务，由 `pkg/lro` 经 `rt.{tenant}.task` 发布） | 告警与站内信随 P3 的 alarm、notify |

做法：先汇总协议规范、已有契约、规范与 P1 移交事项，再起草共享契约文档与 proto，从协议符合性、P2 验收与可靠性、规范符合性、与 P1 和已接受 ADR 的兼容性、覆盖完整性五个视角复核并逐条核实，修订到没有必须修改的问题为止。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | product：`services/product/internal/biz/errors.go` 增加 `ErrProductScriptNotFound` 哨兵，`internal/service/errors.go` 增加其英文模板并登记到错误清单，`server/authorizer_test.go` 的内部方法清单加入 `ResolveProductScript`（预置指标数随之变为 6 × 5）；`ResolveProductScript` 本身由生成代码返回 `Unimplemented`，默认调用方白名单不加 script，二者随 P-N-10 实现。其他服务无代码改动；约束 P2 七个服务与 SDK、模拟器的设计 |
| API / proto | `iot.event.v1` 补充数据面消息；新增内部接口 proto。另有两项涉及已有字段：① 已有事件消息的校验收紧：`UplinkEnvelope`、`DownlinkMessage`、`DeliveryAck` 的已有字段新增 `buf.validate` 规则与 message 级 CEL（明细见数据面契约 §7.6），`ConnectivityChange.reason` 新增 pattern；两个信封的 `topic`、`connection_id`、`remote_addr` 按字节限长（`max_bytes`，与协议「Topic 不超过 256 字节」及同目录新增消息一致）；② `DeviceEvent.mid` 的派生规则由「追加序号后缀」改为 `idgen.Derive`（原写法使 ce-id 不是 UUID）。影响：P1 生产代码中没有这三个消息的生产方；`test/spike/mqtt` 不经 `protovalidate` 校验，其中下行解码失败时回执的 `mid` 为空，不满足新规则，随 T2-15 订正原型时调整；`api/events_sample_test.go` 的样例取值符合新规则（样例测试只做编解码与关键字段检查，不经 `protovalidate`）；`test/integration/device` 场景只构造 `ConnectivityChange`，`reason` 取 `connect` 等合规值。device 的状态消费者读取 `ConnectivityChange.reason`，新规则的 32 字节上限与 `device_connectivity` 的 `CHECK (octet_length(reason) <= 32)` 一致，pattern 另限制为小写字母、数字与下划线，比数据库约束更严，现有取值都符合 |
| 数据库 / 迁移 | 无；TDengine 库表归属在文档中登记 |
| 事件契约 | 登记 P2 新增的 subject、ce-type 与消费者；UPLINK 增加在线调试注入专用的 `iot.up.{p}.sim` |
| 配置 / 部署 | 无；授权要求写入文档，T2 起实施 |
| 规范与 ADR | LAY-43、MQ-03 登记 script-runner 与 scheduler 调用的受控例外（script-runner 一项的调用方为 processor 与只调 `EncodeRaw` 的 command；同步修订代码评审清单与总体设计架构原则 3）；MQ-32 增加「按状态 / 版本条件更新」与「下游幂等或确定 mid」两类，依据新起草的 ADR-0041（提议，部分取代 ADR-0008「幂等」第 3 条中指令下发一类，不含离线防抖）：command 的四个消费者在 ADR-0041 接受前不实现；processor 的派生事件部分依据 ADR-0008 提交点第 2 条立即适用，定时器部分（防抖登记与 `processor-timer`）随 ADR-0040 接受生效；MQ-54 改为 processor 的全部 EVENTS 发布方消费者（含 `processor-timer`）共用 EVENTS 整体故障熔断；MQ-72 指标表加 `iot_mq_consumer_paused`；MQ 第 13 节与本机环境文档的 command 选主键加 `cq-rebuild.command`；LAY-43 要求 processor 对 scheduler 的调用配熔断；API-80 增加内部天然幂等批量方法的受控例外（scheduler `ScheduleTimers` / `CancelTimers`，API-83 引用，代码评审清单同步）；ADR-0040（提议）补充对 LAY-43、API-80 / API-83 的偏离说明，配额改为逐条判定；SEC-120 增加数据面内部变更方法不逐次审计的例外（API-124 引用）；SEC-131 与可观测性规范按调用方侧脚本熔断的疑似隔离与半开更新验收与告警；设备协议 §5.5、§5.6、§14.1、§14.5 同步同步调用超时、`batch/post` 拆分与经网关下发的 `DELIVERED`（`gateway_id` 为网关、`device_id` 为子设备）；JetStream 容量与 TD-36 的 EVENTS MaxBytes 按含批量拆分的速率调为 28 GiB；PG-24 写明内部方法的租户由请求参数给出，PG-28 登记持续运行的平台任务按执行周期汇总审计的例外，SEC-55 登记 `iot:sch:*` 不带租户段的例外（均依据 ADR-0040 约定 4）；协议 §11.7 增加证书吊销的断开原因 `certificate_revoked` |

### 1.5 风险与回滚

契约冻结后，各服务设计发现需要调整时，在对应的服务设计改动记录中修订并说明原因。proto 的新增部分由 `buf breaking` 守护；收紧校验与语义订正已在 §1.4 说明影响，按 API-130 兼容性表评审。

### 1.6 验证方式

`make proto`、`make lint-proto`、`make check-generated`、`make docs-lint`、`make ci`；对照协议规范与 P2 验收逐项核对覆盖情况。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0100-p2-data-plane-contracts.md` | 本记录 |
| 新增 | `docs/design/data-plane.md` | P2 数据面共享契约：服务边界、端到端流程、流与 subject、事件目录、消费者、内部接口、Valkey 键、TDengine 库表归属、授权、可靠性、容量、P1 移交事项分配、T2 共享库任务与各服务接手事项 |
| 新增 | `docs/adr/0040-scheduler-timers-grpc-and-timers-stream.md`、`docs/adr/0041-state-conditional-update-idempotency.md` | 两份 ADR 草案（提议） |
| 新增 | `api/proto/iot/event/v1/{trace,timer,node_control}.proto`、`api/proto/iot/scheduler/v1/`、`api/proto/iot/script/v1/` | 追踪、定时器到期、节点控制消息；scheduler 与 script-runner 内部接口与错误 |
| 修改 | `api/proto/iot/event/v1/{envelope,device_event,task}.proto` | 新增 `DELIVERED` 信封、RAW / DELIVERY / COMMAND 事件、`thing_model_version`、任务状态消息等，只做向后兼容的新增 |
| 修改 | `api/proto/iot/{product,device,iam}/v1/*.proto` | product 新增 `ResolveProductScript`、`script_version`、`script_enabled` 与错误；device `DeviceTarget.device_name` 与 push 调用方；iam 内部接口的 P2 调用方 |
| 新增、修改 | `api/gen/**`、`docs/api/error-codes.md` | 随 proto 重新生成 |
| 新增、修改 | `api/testdata/events/*.binpb`（新增 18 个）、`api/events_sample_test.go` | TEST-37 事件样例与解码测试 |
| 修改 | `services/product/internal/{biz,service}/errors.go`、`services/product/server/authorizer_test.go` | `PRODUCT_SCRIPT_NOT_FOUND` 的哨兵映射与内部方法清单，不实现新方法 |
| 修改 | `.golangci.yml` | depguard `biz-layer` 增加 P2 新包 |
| 修改 | `docs/standards/{messaging-nats,database-tdengine,database-postgresql,api-design,layering,observability,security,testing,code-review-checklist}.md` | 登记流、subject、ce-type、消费者、授权、写入表、指标与告警，以及受控例外 |
| 修改 | `docs/architecture/platform-design.md`、`docs/protocol/device-protocol-v1.md`、`docs/design/{jetstream,device,product,iam}.md`、`docs/ops/local-environment.md`、`docs/adr/README.md` | 同步数据面契约：§10 P2 范围边界、协议 §14 平台内部契约、P2 数据面流容量、内部接口调用方、本机授权与容量、ADR 索引 |

### 2.2 与计划的偏差

- 复核发现 script-runner 整池不可用时 NAK 退避会占满 `processor-uplink` 的在途名额，使全部租户停顿。为此新增 processor 内部使用的 SCRIPT_RETRY 流（`iot.scriptretry.{pool}`、每池一个 durable `processor-script-{pool}`），并在 T2-1 的 `pkg/mq` 增强中加入批量消费与暂停 / 恢复拉取。流只在 processor 内部使用（data-api 只为重放发布），按 MQ-06 在本记录登记，不另写 ADR。
- 新增 `ResolveProductScript` 与 `PRODUCT_SCRIPT_NOT_FOUND` 使 product 的 P1 单测（内部方法清单、reason 与哨兵一一对应）失败，`make ci` 无法通过。本记录随之做最小的 product 配套（见 §1.2、§1.4），不实现该方法本身。
- 复核后补充的契约：
  - 经网关下发（P4）的指令类下行产生的 `DELIVERED`：`gateway_id` 取被确认下行的 `DownlinkMessage.gateway_id`，`device_id` 等取目标子设备，`epoch` 取子设备会话，按子设备分区（数据面契约 §7.2），同时补齐 `SUB_LOGIN`、`SUB_LOGOUT` 信封的填写规则；协议 §14.1 的 `gateway_id` 行同步。
  - 同步调用超时由等待副本以条件更新置 TIMEOUT 后才返回，条件落空时返回已记录的结果，rrpc 定时器只兜底（§5.6）。
  - 异步指令入队后复核会话，关闭入队与新会话 ONLINE 交错的竞态（§5.5）。
  - `batch/post` 按时间组与事件点拆分（§5.4），EVENTS 容量随之调整（§13）。
  - processor 的 EVENTS 整体故障熔断改为进程级共享，`processor-timer` 一并暂停（§6.4）。
  - connector 在 UPLINK 不可提交时拒绝新连接准入，连接事件待发数有上界，恢复后按重连尖峰的速率发布（§5.1）。
  - 调用方侧脚本熔断改为疑似键单条隔离计数并按退避半开（§8.3）。
  - `ScheduleTimers` 的 `REPLACED`、`SUPERSEDED` 结果的处理（§5.2、§5.5）；command 离线队列重建者的选主键 `cq-rebuild.command`（§11.1）。
  - `MessageTrace` 新增 `dropped = 21`（≤ 500 条、单条 ≤ 97 字节），`msg_log` 增加 `dropped VARCHAR(16000)` 列与超长改写规则（§7.5、§10.2），`iot.device.message.traced.v1` 的样例带 `dropped`。
  - `pkg/mq` 暂停期间已拉取与 handler 返回 `mq.Hold` 的消息留在本地续期、不 Nak，熔断开合不消耗投递次数（§16.1）；`processor-script-{pool}` 的 MaxDeliver 改为 20、MaxAckPending 4096，按 MQ-50 偏差登记；三类熔断的半开关闭加滞回（§6.4）。
  - processor-timer 读会话失败降级为立即 OFFLINE，`iot_processor_debounce_degraded_total` 增加 `cause` 标签与 `IotProcessorTimerSessionDegraded` 告警，Valkey 故障行与 kill -9 验收按 `cause` 计数（§5.2、§12.5、§12.7）。
  - `iot_processor_process_duration_seconds` 只统计 `PUBLISH` 信封并增加 `source` 标签；G5 的时延按租户取自 `msg_log` 或 simulator；G1 按属性行与事件行分别核对（§12.7、§14）。
  - scheduler 按租户分组执行批量登记、到期扫描登记为 PG-28 平台任务并按分片租约周期汇总审计、`iot:sch:*` 登记为 SEC-55 例外（§8.2、§9.1；ADR-0040 约定 4，API-80、PG-24、PG-28、SEC-55、SEC-120 同步）。
  - 调用方侧脚本指标改为基础组件子系统 `iot_scriptclient_*`，告警覆盖 processor 与 command；script-runner proto 注释改为疑似隔离计数与退避半开的现行规则；processor、command 的接手事项补调用方侧脚本熔断的手动重置与手动打开入口（§8.3、§14、§17.1）。
  - 证书吊销的跨节点踢线：`NodeControlAction.KICK_CERTIFICATE`、`NodeControl.fingerprint_sha256 = 10` 与 `certificate_revoked` 原因，协议 §11.7 增加对应断开行（§8.5）。
  - 本机环境文档第 8 节补 processor 与 data-api 的 SCRIPT_RETRY 授权，P2 业务流合计改为约 51 GiB；总体设计 §10 push 的 P2 行为加 DLQ 批量重放任务状态。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| 五视角复核（协议符合性、P2 验收与可靠性、规范符合性、兼容性、覆盖完整性）与逐条反驳核实 | 共 6 轮，核实成立 35、20、23、19、22、15 条，均已修订；第 5 轮的唯一必须修改项为 product 单测失败，其余为应修项 |
| `make proto`、`make lint-proto`、`cd api && go test ./...` | 通过；reason 全局唯一，错误码文档已更新 |
| `make lint-breaking` | 通过（对比 `main`） |
| `make ci` | 通过：golangci-lint 0 问题；markdownlint 0 问题，329 个 Mermaid 图渲染通过；`-race` 单测通过；覆盖率 pkg 96.54%、protocol 98.89%、各服务 biz 93.27%～98.99%；gitleaks 未发现泄漏 |

### 2.4 遗留问题与后续事项

- MQ-32 表的「按状态 / 版本条件更新」类与「下游幂等或确定 mid」类中的 `command-status` 与 processor 的定时器部分（防抖登记与 `processor-timer`）、LAY-43 与 MQ-03 中的 scheduler 例外、API-80 的 scheduler 例外、总体设计架构原则 3 都带有「ADR-0040 / ADR-0041 接受后生效」的标注；两份 ADR 由仓库所有者接受后，删除这些生效条件标注，并按 documentation.md §4.4 更新 ADR-0008 的状态与索引。
- ADR-0041 接受后修订 AGENTS.md §6 的 NATS 条目：「消费端必须幂等；有副作用的消费者使用 inbox 去重，MQ-32 登记的按状态 / 版本条件更新、下游幂等或确定 mid、只追加写入三类除外」。ADR-0041 仍为提议，本次不改 AGENTS.md；ADR-0004 落地约定 5 已接受，不改原文。
- 第 6 轮复核核实的 15 条已修订，修订后未再做一轮完整复核。各服务设计（0101 起）以本契约为依据深入时，发现的不一致在对应改动记录中修订并说明原因。
- 设备日志 `thing/log/post` 与历史补传 `thing/history/post` 随 P4 实现（数据面契约 §3.2），processor 的「补传打标」相应在 P4 生效；P2 期间这两类报文按契约回 412 / 501。
- ADR-0040、ADR-0041 待仓库所有者评审；数据面契约 §17.2 的开放问题 Q1～Q7 由对应服务设计或所有者处理，其中 P2 依赖的 ADR-0023、0036、0039 仍为提议。
