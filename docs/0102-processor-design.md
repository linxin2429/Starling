# 0102 P2 processor 设计与契约

| 项目 | 内容 |
|---|---|
| 编号 | 0102 |
| 日期 | 2026-12-22 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [P2 数据面共享契约](design/data-plane.md) §5、§6.4、§7、§8.3、§9.1、§12、§15.3、§17.1；[0100 P2 数据面共享契约冻结](0100-p2-data-plane-contracts.md)；[ADR-0008](adr/0008-storage-commit-points-and-idempotency.md)、[ADR-0012](adr/0012-script-runner-isolation.md)、[ADR-0033](adr/0033-product-config-distribution-and-cache-invalidation.md)、[ADR-0040](adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[ADR-0041](adr/0041-state-conditional-update-idempotency.md)、[ADR-0042](adr/0042-script-execution-subprocess.md)、[ADR-0043](adr/0043-synchronous-audit-without-postgresql.md)、[ADR-0044](adr/0044-scheduler-timer-quota-approximation.md)；[总体设计](architecture/platform-design.md) §5.3～§5.6、§6；[设备协议](protocol/device-protocol-v1.md) §3～§5、§10、§11.4、§14.5 |

## 一、计划

### 1.1 背景与目标

0100 冻结了上行信封、标准化事件、消费者、去重键、防抖与脚本转存的契约，并把 processor 内部的流水线、熔断阈值、缓存容量、应答表与脚本熔断管理入口交给本服务的设计（数据面契约 §17.1）。本次给出 `services/processor` 的完整设计与北向 proto，使实现任务可以拆分并行。

### 1.2 范围

- 做：
  - 新建 `docs/design/processor.md`：目标与验收、阶段划分、批处理流水线、报文处理规则、去重、防抖与到期判定、脚本调用与转存、熔断与暂停、数据模型、API、事件、配置、容量、可靠性、安全、监控、包结构、测试、发布与实现任务。
  - 新建 `api/proto/iot/processor/v1`：调用方侧脚本熔断的管理入口与两个错误原因，以及对应的生成代码与错误码文档。
  - 给出数据面契约需要的修订与规范登记，随 [0116](0116-p2-contract-revision.md) 合入；随实现任务修改的共享配置与代码写在设计附录 D。
- 不做：
  - 不写服务代码、配置与部署清单，由设计第 19 节的任务完成。
  - 不设计 P4 才实现的能力：租户日消息配额、按租户用量统计、影子、远程配置、NTP、OTA、网关打包与历史补传。

### 1.3 方案要点

- **按租户分组**：一批 64 条中，不需要脚本的消息为一组，需要脚本的按租户各为一组，各组独立走完全部阶段。脚本慢或 script-runner 故障时，同批其他消息与其他租户的事件、应答不等待。
- **先判定、后发布、最后应答**：标准化是无 I/O 的纯函数，输出事件、应答码与追踪内容；事件全部收到 PubAck、防抖定时器登记完成之后，依次写去重记录、编码并发出应答、确认上行。
- **限制单个租户的脚本占用**：每进程每租户 2 个在途调用。租户等不到名额，或上行已经积压而它仍有调用在排队时，消息转存 SCRIPT_RETRY 延后处理，超过约 15 分钟的补处理量或流容量一半的部分按 6801 处理。
- **熔断按处理方式分两类**：EVENTS、SCRIPT_RETRY 与 product 故障时暂停拉取，由独立的探测循环判断恢复，关闭后 60 秒内再次故障立即重新打开；流的短暂选主（10 秒以内）只使受影响分区的消息退避，不暂停；scheduler 与 Valkey 故障时降级，不暂停。暂停用按原因计数的门控制，多个原因互不覆盖。
- **断开事件的计划到期时刻已过时直接判定**：不再登记定时器，避免崩溃重投或积压时漏掉应有的离线事件。
- **脚本熔断的人工干预写入 Valkey 控制表**：各副本每 5 秒轮询并应用到本进程的熔断，因此重启与扩容后的副本同样生效。审计按 ADR-0043 在执行前后各同步发布一条。

对共享契约的调整共 11 项，随 [0116](0116-p2-contract-revision.md) 合入（未注明文件的为数据面契约）：

| 涉及 | 调整 | 不接受时的影响 |
|---|---|---|
| §5.2、§5.3、§6.4、§12.1、§12.2、§12.7 | 处理断开信封时防抖到期时刻已过，直接判定，不登记定时器 | 崩溃重投或积压后少产出 OFFLINE，§12.7(b) 须放宽 |
| §8.3、§16.8 | 人工打开的脚本熔断不做半开探测，直到重置 | 人工打开最多维持 5 分钟 |
| §8.3、§16.8 | `pkg/scriptclient` 增加池熔断的参数、后台探测、观察期、状态回调、每池名额与逐条结果的来源 | 池熔断打开后不能自动恢复；追踪不能区分脚本出错与已被熔断 |
| §5.2、§6.4、§12.5、§16.1 | 流整体故障改为「已满，或一个分区 10 秒得不到 PubAck」；`pkg/mq` 增加发布错误的分类、用量查询与异步发布的完成回调 | NATS 单节点故障使全部分区停顿；流写满时先消耗投递次数，恢复后可能立即再次写满；发布名额须由 processor 另设组件归还 |
| §9.1、§11.1 | 增加人工干预的控制表键与审计发布权（ADR-0043） | 没有人工干预入口 |
| §5.9、§6.1、§6.4、§12.7、§13.2、§14 | 租户等不到名额、得到 `SCRIPT_TENANT_BUSY` 或使上行积压时转存，以补处理时间和流容量的一半为限 | 不触发熔断的慢脚本会拖住全部租户 |
| §5.9、§6.4 | 脚本重试消费者按 MQ-49 指数退避，不用 `retry_after_ms` | 池故障几分钟就有消息进入 DLQ |
| §5.2、§8.2、§12.5 | 已到期未投递的定时器被取消时仍投递一次，由 scheduler 实现 | scheduler 故障接管期间少产出 OFFLINE |
| §9.1、§12.2 | 去重记录增加写入者标记，查询范围延伸到处理时刻 | 跨分桶的重发重复产出事件 |
| §5.4、§5.9、§7.4、§7.5、§14、§15.3、§16.11；设备协议 §4.4、§4.6、§4.7、§5.1、§5.6、§10.3 | 460 与 6109 的划分、非法 UTF-8 回 400、透传解码输出合计 500 个数据点的上限、`dropped` 的条数、截断与空标识符、透传信封的追踪取值、时延样本的时刻与下限、复核的触发条件 | 设备可见的结果码可能不一致；一个租户的脚本可以使 EVENTS 过载；非 UTF-8 的应答反复重投后进入 DLQ |
| §5.6、§6.4、§16.6；product 内部接口的错误约定 | product 注明单个产品的数据损坏，它不计入 product 熔断；取不到配置的断开信封一律降级；取不到物模型的 `get_reply` 先发布 REPLY 再重试；熔断关闭后的观察期 | 少数产品的数据损坏会使同分区或全平台停顿 |

拟引入的第三方依赖（随实现任务 PR-1 写入 `services/processor/go.mod`，届时以实际版本登记）：

| 依赖 | 版本 | 用途 | 许可证 | 维护状态 | 备选方案 | 引入的模块 |
|---|---|---|---|---|---|---|
| `github.com/sony/gobreaker/v2` | v2.4.0 | scheduler、Valkey、product 与流发布的调用方熔断（LAY-44、总体设计 §4 指定） | MIT | 活跃，v2.4.0 发布于 2026-01 | 自行实现状态机（成本高于收益） | `services/processor` |

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 `services/processor` 的设计；补充 T2-1（`pkg/mq`）、T2-6（`pkg/productclient`）、T2-8（`pkg/scriptclient`）的接口；product 的内部接口在错误 metadata 中注明单个产品的数据损坏，随 T2-6 实现；离线判定依赖 scheduler 的补投递 |
| API / proto | 新增包 `iot.processor.v1`：`ProcessorScriptCircuitService` 三个北向方法与两个错误原因；`iot/event/v1` 的 `trace.proto`、`device_event.proto`、`envelope.proto` 与 `iot/product/v1/internal_service.proto` 只修改注释 |
| 设备协议 | 写明 460 与 6109 的划分、非法 UTF-8 的结果码、透传解码输出的数据点上限，以及 `data.dropped` 的截断与空标识符，不改变报文格式 |
| 数据库 / 迁移 | 无，本服务没有 PostgreSQL 与 TDengine 数据 |
| Valkey | 新增键 `iot:proc:scriptctl`（SEC-55 的受控例外）；去重记录的值增加写入者标记 |
| 事件契约 | 消息字段不变；新增审计 subject `audit.processor.script_circuit.{open_requested,opened,reset_requested,reset}` 与发布权 `audit.processor.>` |
| 配置 / 部署 | 新增 `configs/processor.yaml`、NATS 用户与 Valkey 用户 `processor`、服务身份 `processordev1`、apigw 后端 `processor`；compose、`Makefile`、Prometheus 与 Helm 中按服务名列出的位置增加 processor。由实现任务 PR-1、PR-6、PR-7 完成 |

### 1.5 风险与回滚

- 容量数字来自 P2 压测假设，未经实测；由实现任务 PR-8 在压测中校准，结果回填设计第 12 节。
- `pkg/scriptclient`、`pkg/mq`、`pkg/productclient` 的接口补充（数据面契约 §16.8、§16.1、§16.6）须在 T2-8、T2-1、T2-6 开工前合入；离线判定依赖 scheduler 的补投递（数据面契约 §8.2），缺少它时 kill scheduler 的离线验收不通过。
- 租户过载的触发条件由离散事件仿真确定，没有实测；PR-8 按设计第 6.8 节的核算表逐个场景验证，阈值是代码常量，需要时调整。
- 本次只新增文档与 proto，回滚即撤销本次提交。

### 1.6 验证方式

- 对照数据面契约 §5、§6.4、§7、§8.3、§9.1、§12.7、§15.3、§17.1 逐项核对，对应关系见设计附录 A。
- 对新增 proto 运行 `buf lint`、`buf format`、`api-linter` 与 reason 唯一性检查。
- 对 `docs/design/processor.md` 与本记录运行 markdownlint 与 Mermaid 渲染校验（与 `make docs-lint` 相同的版本与配置）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0102-processor-design.md` | 本记录 |
| 新增 | `docs/design/processor.md` | processor 服务设计：第 1～21 节，附录 A 接手事项对应关系，附录 B 遗留事项，附录 C 共享文档中的对应规定，附录 D 随实现任务登记的共享配置与代码 |
| 新增 | `api/proto/iot/processor/v1/processor_script_circuit_service.proto`、`errors.proto` | `ProcessorScriptCircuitService` 的 3 个方法与 2 个错误原因 |
| 新增 | `api/gen/go/iot/processor/v1/**`、`api/gen/openapi/iot/processor/v1/**` | 由 `make proto` 生成 |
| 修改 | `docs/api/error-codes.md` | 由 `make proto` 生成，增加 `iot.processor.v1` 的 `PROCESSOR_PRODUCT_NOT_FOUND`、`PROCESSOR_SCRIPT_VERSION_MISMATCH` |

### 2.2 与计划的偏差

计划范围没有变化。第 1.3 节列出的 11 项契约调整全部采纳，随 [0116](0116-p2-contract-revision.md) 合入，都不改变已冻结的 proto 字段、subject、ce-type 与消费者参数。其中三项的文字以负责该行为的设计为准：

- 已到期定时器的补投递采用 scheduler 设计第 5.3 节；
- 异步发布超时采用 connector 设计第 6.7.1 节；
- 租户名额、`SCRIPT_TENANT_BUSY` 与脚本内容损坏的错误约定采用 [script 设计](design/script.md)。

规范与其他文档的登记同样随 0116 合入：

| 位置 | 内容 |
|---|---|
| SEC-55 | 受控例外：脚本熔断控制表 `iot:proc:scriptctl` 的键不带租户段 |
| NATS 规范 §3、§4、§9、§13，MQ-54 | SCRIPT_RETRY 同时承载租户过载的转存；`processor-script-{pool}` 按 MQ-49 指数退避；流整体故障的条件 |
| 观测规范 §2.3 | 指标与告警 |
| 设备协议 §4.4、§4.6、§4.7、§5.1、§5.6、§10.3 | 460 与 6109 的划分、非法 UTF-8 回 400、透传解码输出的数据点上限、`data.dropped` 的截断 |
| 总体设计 §5.4～§5.6、§6、§9，JetStream 容量 §5 | Valkey 键、职责、SCRIPT_RETRY 的用途与容量依据、副本数上限 |
| product 设计 §5.5、§9.5，iam 与 apigw 设计 | 单个产品的数据损坏以 `cause=data_corrupted` 注明；权限码、菜单与后端登记 |

同步发布审计由 [ADR-0043](adr/0043-synchronous-audit-without-postgresql.md) 规定，相关规范条款已随 [0110](0110-p2-design-adrs.md) 合入。随实现任务修改的共享配置与代码写在设计附录 D。

### 2.3 验证结果

| 检查 | 结果 |
|---|---|
| 四轮复核与逐条核实 | 依次为 38、8、6、10 条，全部属实并处理；与建议做法不同之处已在设计中写明理由 |
| 租户过载的触发条件 | 离散事件仿真（每进程 5000 条/秒）：只按等待时间判断时，10% 流量单条 2 ms 只处理约 4060 条/秒，触发 0 次；增加积压条件后，单副本场景非脚本消息的 P99 不超过 0.42 s，正常负载触发 0 次 |
| 一个池的执行能力不足 | 仿真 200 个租户合计超出一个池的能力：只有租户条件时仍会积压，因此增加按池的条件 |
| NATS 单节点故障 | 三节点 R3、8 个流、nats.go v1.55.0，kill 7 次：只有 leader 在该节点上的流不可写，持续 4.2～7.6 s，约 0.5 s 返回无响应者；正常停止节点没有停顿 |
| 非 UTF-8 报文 | go1.27.5：`encoding/json` 对字符串内的非法字节不报错，`proto.Marshal` 才失败；`protocol/alink`（0114）已拒绝非法 UTF-8 并返回 400 |
| 透传解码输出的数量 | 最小事件元素约 62 字节，256 KiB 可容纳约 4100 个，据此确定 500 个数据点的上限 |
| proto | `buf lint`、`buf format` 通过；reason 与全部 `errors.proto` 没有重复 |
| 文档 | markdownlint 0 项；8 个 Mermaid 图渲染通过 |
| 契约接手事项 | 与数据面契约 §15.3、§17.1 逐项核对，对应关系见设计附录 A |
| `make ci` 的全部检查项 | 2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描 |

### 2.4 遗留问题与后续事项

- **开放问题**（设计第 20 节）：
  - Q1：processor 与 command 各有一个脚本熔断入口，P2 验收后由仓库所有者决定是否改为一处操作对两个服务生效。
  - Q2：百万设备下去重窗口约 1.7 GB，P5 按实测重发率决定。
  - Q3：同一分区内没有按租户的公平调度，P4 随租户日配额评估。
- **任务次序**：T2-1、T2-6、T2-8 的接口以 0116 合入后的数据面契约为准；product 须在 PR-4 之前注明单个产品的数据损坏；离线判定依赖 scheduler 的补投递，缺少它时 kill scheduler 的离线验收不通过。
- **剩余风险**：
  - 容量与租户过载的阈值来自估算和仿真，由 PR-8 在压测中校准，结果回填设计第 12 节。
  - 断开信封或 `TimerFired` 迟到重投时，可能多产出一条离线记录，最终状态不受影响（设计第 6.7 节）。
  - 转存用量超过一半后，其他过载租户的消息也直接得到 6801（设计第 6.8 节）。
- 后移事项见设计附录 B 的 PR-N-1～PR-N-6。
