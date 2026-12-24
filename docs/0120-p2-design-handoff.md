# 0120 P2 设计完成与实施交接

| 项目 | 内容 |
|---|---|
| 编号 | 0120 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [阶段目标](architecture/platform-design.md#10-分阶段实施)、[P1 交接](0093-p1-completion-handoff.md)、[P2 数据面共享契约](design/data-plane.md)、[完成定义](standards/definition-of-done.md) |

## 一、计划

### 1.1 背景与目标

P2 的设计已全部完成，共享库的 18 项任务完成了 6 项，服务代码尚未开始。本文供接手实施的人使用：说明现状、阅读顺序、剩余任务的依赖与次序、需要注意的事实，以及等待确认的事项。

### 1.2 范围

- 做：汇总 P2 设计与共享库的状态，给出实施次序、共享库的实现要点、验收方法、待确认事项与已知问题。
- 不做：重复各设计的内容。任务的文件归属与验收标准以各设计第 19 节为准。

### 1.3 方案要点

以仓库中的文件为依据，只写接手者无法从单份设计直接得到的内容。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务、API、数据库、事件契约、配置 | 无，只新增本文 |

### 1.5 风险与回滚

无。

### 1.6 验证方式

`make docs-lint`；文中的提交、文件与章节逐一核对。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0120-p2-design-handoff.md` | 本记录 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

`make docs-lint` 通过。

### 2.4 遗留问题与后续事项

见第三节。

## 三、交接内容

### 3.1 现状

| 部分 | 状态 | 位置 |
|---|---|---|
| P2 依赖的 ADR | 全部接受：0019、0020、0023、0031～0036、0039～0046 | [ADR 索引](adr/README.md) |
| 共享契约 | 已定稿，按各服务设计修订过 | [data-plane.md](design/data-plane.md)，[0100](0100-p2-data-plane-contracts.md)、[0116](0116-p2-contract-revision.md) |
| 八份 P2 设计 | 完成 | 见第 3.2 节 |
| P1 服务的 P2 修订设计 | 完成 | [0117](0117-product-p2-revision-design.md)（product）、[0118](0118-device-p2-revision-design.md)（device）、[0119](0119-p1-services-p2-tasks.md)（iam、apigw、pki） |
| 设计评审 | 每份设计经过多轮独立复核，发现均已处理；仓库所有者还没有逐份评审，各设计的状态为「待评审」 | 各设计第 21 节 |
| 共享库 T2 | 18 项中完成 6 项（含 T2-16 的 proto 与事件样例），其余未实现 | 见第 3.4 节 |
| 服务代码、部署、压测 | 未开始 | 各设计第 19 节 |

全部内容已提交到本地 `main`，推送远端由仓库所有者决定。

### 3.2 阅读顺序

1. 本文，然后是[共享契约](design/data-plane.md)第 3～6 节（边界、分区与顺序、端到端流程、流与消费者）。其余章节在实现时按需查阅。
2. 要实现的那份设计。每份设计的第 19 节是任务拆分与依赖，附录「随实现任务登记的共享配置与代码」给出 compose、Helm、授权、端口、指标预置等可以直接采用的取值。
3. 设计引用的 ADR 与规范条目。

| 组件 | 设计 | 改动记录 | 任务编号 |
|---|---|---|---|
| connector-mqtt | [connector.md](design/connector.md) | [0101](0101-connector-mqtt-design.md) | C1～C11 |
| processor | [processor.md](design/processor.md) | [0102](0102-processor-design.md) | PR-1～PR-8 |
| data（writer、api） | [data.md](design/data.md) | [0103](0103-data-design.md) | DA-1～DA-11 |
| command | [command.md](design/command.md) | [0104](0104-command-design.md) | C1～C9 |
| scheduler | [scheduler.md](design/scheduler.md) | [0105](0105-scheduler-design.md) | S0～S6 |
| script-runner | [script.md](design/script.md) | [0106](0106-script-runner-design.md) | S1～S7 |
| push | [push.md](design/push.md) | [0107](0107-push-design.md) | PU-1～PU-8 |
| Go SDK、simulator | [device-sdk.md](design/device-sdk.md) | [0108](0108-device-sdk-simulator-design.md) | SDK-1～SDK-5、SIM-1～SIM-6 |
| product 的 P2 修订 | [product.md](design/product.md) 第 19.2 节 | [0117](0117-product-p2-revision-design.md) | PS-1～PS-4 |
| device 的 P2 修订 | [device.md](design/device.md) 第 19.2 节 | [0118](0118-device-p2-revision-design.md) | DR-1～DR-6 |
| iam、apigw、pki 的 P2 配套 | [iam.md](design/iam.md) 附录 B、[apigw.md](design/apigw.md) 附录 B、[pki.md](design/pki.md) 附录 A | [0119](0119-p1-services-p2-tasks.md) | IAM-P2-1～14、GW-P2-1～11、PKI-P2-1～6 |

connector 与 command 都使用 C 开头的编号，scheduler 与 script 都使用 S 开头的编号，提交与记录中请带上组件名。

### 3.3 实施次序

```mermaid
flowchart LR
  T21["T2-1 pkg/mq"] --> LIB["T2-3 session、T2-4 downlink、<br/>T2-9 lro、T2-17 授权基线"]
  OTH["T2-5～T2-8、T2-10、<br/>T2-15、T2-18"] --> SVC
  LIB --> SVC["服务实现（可并行）<br/>scheduler、script-runner、connector、<br/>processor、command、data、push"]
  P1R["product、device 的 P2 修订，<br/>iam、apigw、pki 配套"] --> SVC
  SDK["SDK-1～SDK-4"] --> SIM["simulator SIM-1～SIM-5"]
  SVC --> E2E["各服务部署、e2e"]
  SVC --> SIM
  SIM --> LOAD["SIM-6 压测环境与场景"]
  E2E --> LOAD
  LOAD --> ACC["P2 验收"]
```

**可以立即开工**，各行之间互不依赖；「→」表示同一行内的先后：

| 范围 | 任务 |
|---|---|
| 共享库 | T2-1（最先做，T2-3、T2-4、T2-9、T2-17、GW-P2-3 与多数服务都等它）、T2-5～T2-8、T2-10、T2-15、T2-18 |
| 服务 | scheduler S0；script-runner S1 → S2、S3；push PU-2 → PU-3、PU-4 |
| SDK | SDK-1 → SDK-2、SDK-3；SDK-4 还需要 T2-15 |
| P1 服务 | product PS-1 → PS-2；device DR-1、DR-2；PKI-P2-1～4；GW-P2-1；IAM-P2-12、IAM-P2-13 |

**需要注意的先后**：

- DR-1 先于 command C3 与 connector C9，否则下发、会话查询与踢线取不到设备名。
- GW-P2-3（缺口判定）在 T2-1 之后、connector C6 之前；GW-P2-1（按后端的截止时间）在 command 接入 apigw 之前。
- PKI-P2-1 与 PKI-P2-2 同一次提交，先于 connector C4。
- processor 的脚本部分（PR-5）需要 T2-8；透传的端到端验收还需要 script-runner S5 与 product PS-4。
- 部署类任务有次序：scheduler S5 先于 processor PR-7 与 command C8。
- 压测与混沌验收集中在最后，由 SIM-6 建立环境，各服务的规模目标（各设计的 G 编号）在其中测量并回填设计第 12 节。

### 3.4 共享库 T2

接口与验收见共享契约第 16 节，下表只补充状态与实现时容易忽略的事实。

| 编号 | 内容 | 状态 | 说明 |
|---|---|---|---|
| T2-1 | `pkg/mq` 增强 | 未完成 | 见下文「T2-1 实现要点」 |
| T2-2 | `pkg/idgen.Derive` | 已提交（[0111](0111-idgen-derive.md)） | — |
| T2-3 | `pkg/session` | 未开始 | 会话条目含产品 ID；键布局见 connector 设计 |
| T2-4 | `pkg/downlink` | 未开始 | `Serve` 的并发规则见契约 §16.4 |
| T2-5 | `pkg/deviceclient` | 未开始 | — |
| T2-6 | `pkg/productclient` 增强 | 未开始 | `CompiledCache` 的大小取 `tsl.Validator.Size()`；50 个标量属性约 12 KB |
| T2-7 | `pkg/latest` | 未开始 | — |
| T2-8 | `pkg/scriptclient` | 未开始 | `Output` 带 `Reason`，用于区分租户过载 |
| T2-9 | `pkg/lro` 推送与 durable 默认名 | 未开始 | kind 的下划线换成连字符 |
| T2-10 | `pkg/tdx` 修订 | 未开始 | 磁盘空间不足（`0x012E`）时查询仍然成功，须归入 `ErrUnavailable` |
| T2-11 | `protocol/alink` | 已提交（[0114](0114-protocol-alink.md)） | 编码不检查报文总长度，由调用方检查 |
| T2-12 | `protocol/topic` | 已提交（[0113](0113-protocol-topic-acl.md)） | — |
| T2-13 | `protocol/devicesign` | 已提交（[0112](0112-protocol-devicesign.md)） | — |
| T2-14 | `protocol/tsl` 校验器 | 已提交（[0115](0115-protocol-tsl-validator.md)） | — |
| T2-15 | mochi fork | 未开始 | 同时实现 archcheck 对 `replace` 的校验与 `make test-third-party`（AGENTS.md §3.1） |
| T2-16 | proto 与事件样例 | 已随 0100 提交 | — |
| T2-17 | 授权与流参数基线 | 未开始 | 依赖 T2-1 的流定义 |
| T2-18 | `pkg/audit` 失败结果 | 未开始 | — |

**T2-1 实现要点**

接口以契约 §16.1 为准，除批量消费、暂停与 `Hold` 外，还包括异步发布、`ConsumerAckFloor`、DLQ 的统计与读取删除、`IsStreamFull` 与 `IsNoPubAck`。

现有消费者以「队列清空后才发起下一次拉取」控制本地缓冲，暂停、Hold 与批量模式都要改这个队列。以下做法已推演过，尚未编码验证。`.worktree/p2-mq` 中有一份未提交的队列草稿 `pkg/mq/queue.go`，它与 `consumer.go` 的旧队列重名，不能编译，可以参考或直接删除：

- **队列**：等待改用「状态变化时关闭并替换的 channel」，条件变量不能同时等待定时器与 ctx。每条消息记录本地接收次序，`Hold` 按次序放回，恢复后保持原顺序。
- **凑批**：同一 stream 同时只有一个协程凑批，消息留在队列中，由现有的续期循环续期。允许拉取的条件是「未暂停，且队列为空，或正在凑批且不足一批」，在途上限因此为 `BatchSize + Concurrency × MaxBatch`。
- **续期间隔**取 `(AckWait − HandlerTimeout) / 2` 与 `AckWait / 3` 的较小值。handler 返回 `Hold` 时立即续期一次，否则到下一次续期之间可能超过 AckWait。
- **暂停期间退出**：保留的消息不得 Nak，等 AckWait 到期由服务端重投；非暂停状态下退出照旧 Nak 交还。暂停时不要取消正在进行的拉取，已在途的消息会因此多计一次投递。
- **nats.go 1.55 的行为**：异步发布达到上限时默认阻塞 200 ms，用极小的 `WithStallWait` 换成立即返回；没有响应者时先重试 2 次、每次 250 ms；断线重连时在途项以 `ErrDisconnected` 结束；连接关闭（CLOSED）时在途项**不会**结束，`WithOnDone` 须同时监听 `Conn.Closed()`。
- **ID 与指标**：`Hold` 之后再次处理的消息不重复计入重投与重放指标。

### 3.5 P2 验收

阶段目标见总体设计 §10，判定口径见共享契约 §12.7，负载组成见 §13。

| 验收 | 执行方 |
|---|---|
| 10 万连接、1 万 msg/s、30 分钟零丢失 | device-sdk 设计的 SIM-6，核对由 `simulator verify` 完成 |
| kill -9 connector、processor、scheduler 后无幽灵在线 | SIM-6 与 connector C11、scheduler S6 |
| 重投与 DLQ 重放幂等 | processor PR-8、data DA-10、command C9 |
| TDengine 停止 30 分钟，链路不阻塞，恢复后补写完整 | data DA-10 |
| 脚本资源耗尽时被隔离 | script S7 |

### 3.6 等待仓库所有者确认

以下各项已按推荐方案写入设计与规范，不影响开工；不同意时按「替代做法」修改。

| 事项 | 采用的方案 | 替代做法 | 最晚确认 |
|---|---|---|---|
| MQ-42 例外：command 的 outbox（command Q2） | 已发布记录保留 24 小时 | 保留 7 天，峰值持续时约 450 GB | command C1 之前 |
| PG-17 例外：command 的 JSON 列（command Q5） | 使用 `text` 并限制字节数 | 使用 jsonb，PG 与 `cmd_log` 的内容不再逐字节一致 | command C1 之前 |
| API-82：指令没有下发时的返回（command Q6） | 返回 `UNAVAILABLE`，保留一条 FAILED 记录 | 返回前置条件类错误，调用方换新的幂等键重试 | command C3 之前 |
| API-70：同步指令的时限（command Q4） | 最长等待设备 30 秒，apigw 对 command 的截止时间为 33 秒，不计入网关时延 SLI | 只提供异步下发 | command 北向开放之前 |
| 指令审计（command Q1） | P2 每次下发都写业务审计，365 天约 710 GB | 以指令记录与 `cmd_log` 作为审计依据，须调整 SEC-120 | P5 |
| 网关上行字节速率（connector Q1，协议 §11.6） | 2 MB/秒 | 沿用设备的 256 KB/秒，网关每秒只能发 1 条最大的打包报文 | connector C4 之前 |
| 明文端口（connector Q3） | 生产默认关闭 1883 与 8083 | 按租户场景开放 | 生产部署之前 |
| 死信接口的资源 ID（data Q1，API-13 例外） | 使用 DLQ 流序号 | 增加 UUID 索引表 | data DA-8 之前 |
| simulator 只读访问 TDengine（device-sdk Q5，TD-54 例外） | 只在非生产环境，经专用查询端点核对 | 增加平台侧的计数接口 | SIM-5 之前 |
| 协议措辞（device-sdk Q3、Q4） | 收到 `0x97` 至少等待 30 秒并暂停该设备的 QoS1 / QoS2 上行；错误码 10000～10099 由官方 SDK 保留 | 不写入协议，只作为 SDK 行为 | SDK-2 之前 |
| 脚本过载的租户（processor §6.8） | 先转存延后处理，超出约 15 分钟处理量的部分应答 6801 且不入库 | 全部延后，积压会占满共用的重试流 | processor PR-5 之前 |
| 透传报文的数据点上限 | 一条报文解码出超过 500 个数据点时整条应答 413 | 不设上限，一个脚本可以放大全平台的写入 | processor PR-5 之前 |
| scheduler 生产库同步复制（scheduler Q3） | 建议开启 | 主从切换时可能丢失最近的防抖定时器 | 生产部署之前 |
| SDK 对外分发（device-sdk Q1、Q2） | P2 只在仓库内使用 | — | 首次对外发布之前 |
| 在线调试注入的调用主体（device Q16） | 允许应用主体（AK/SK）调用 | 只允许用户；接口发布后再收窄不兼容 | DR-3 之前 |
| 在线调试的范围（device Q17～Q19） | 拒绝已禁用的设备，报文上限 64 KiB，不提供模拟下行 | 以后放宽都是兼容的改动 | DR-3 之前 |
| 注入与真实上行共用脚本熔断（device Q20） | 不分开：真实设备上报同样的报文也会触发熔断，product 的调试运行可以先发现 | 在 script-runner 的请求中增加模拟标记并单独计数，属于兼容新增 | processor PR-5 之前 |
| 解析脚本的配额与开关（product Q12、Q13） | 源码计入物模型存储配额；已发布产品可以开关 Topic 类的解析脚本 | 单设脚本配额；发布后禁止开关 | PS-2 之前 |
| goja 中 `ftoa` 目录的朗讯宽松许可（script） | 按 MIT 同类人工登记 | 换用其他脚本引擎 | script S2 之前 |

### 3.7 已知问题

| 问题 | 影响 | 处理 |
|---|---|---|
| apigw 判断吊销事件缺口时误报 | 7 天内没有租户变更时，每次启动 apigw 副本，已认证请求会短暂返回 503（约 1～5 秒） | GW-P2-3：缺口按 `ConsumerSpec.CoveredUntil` 判定（apigw 设计附录 B.5），在 T2-1 之后、connector C6 之前完成 |
| pki 的就绪检查依赖 KMS | KMS 不可用时 pki 整体不就绪，connector 无法核对证书 | pki 设计附录 A 的任务，connector 接入 X.509 之前完成 |
| data-api 的查询通道不能阻止写入（ADR-0046，已接受） | 补偿措施全部到位并通过测试之前，data-api 不得在生产环境上线 | data 设计第 14 节、任务 DA-2、DA-9 |
| 容量、时延与规模目标没有在集群环境验证 | 数值大多来自单机实测或推算，已逐处注明 | 各设计第 12 节在压测后回填 |
| REST 的 PATCH 省略 `updateMask` 时不再写入零值字段（[0121](0121-patch-update-mask.md)） | 清空字段须显式列出，如 `?updateMask=description` | 写入发布说明 |
| `test/spike/mqtt` 在满负载下还有一处未定位的偶发失败（[0122](0122-spike-mqtt-fix-flaky-downlink-test.md) 第 2.4 节） | `make ci` 可能偶发失败 | 再次出现时按输出中的用例名处理 |
| 角色模板增加 P2 权限后，缺少这些权限的租户自定义管理角色不能再分配 `tenant_admin`、`tenant_viewer` | 影响已有租户的管理角色 | 写入发布说明，由租户管理员补上权限（iam 设计附录 B.4） |

### 3.8 工作方式

- 完整检查可以拆成互不依赖的三组并行执行，约 7 分钟：`make lint`；`make docs-lint`；`make test test-scripts cover-check cover-diff secrets`。golangci-lint 不允许两个实例同时运行，检查期间不要另行执行。
- 新建 worktree 后，把主工作树的 `.cache/tools` 复制过去，可以省去重新编译工具。
- proto 改动后执行 `make proto`，再执行 `make lint-proto lint-breaking`。
- 每项任务的改动记录编号在开工时用 `make next-change-id` 取得。
