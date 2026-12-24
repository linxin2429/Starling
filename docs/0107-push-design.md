# 0107 P2 push 设计与契约

| 项目 | 内容 |
|---|---|
| 编号 | 0107 |
| 日期 | 2026-12-22 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [P2 数据面共享契约](design/data-plane.md) §5.15、§6.5、§8.1、§11、§17.1、[0100 P2 数据面共享契约冻结](0100-p2-data-plane-contracts.md)、[0109 P2 依赖的 ADR 接受](0109-p2-dependent-adr-acceptance.md)、[总体设计 §2、§6、§10](architecture/platform-design.md#10-分阶段实施)、[device 设计附录 A D-N-3](design/device.md)、ADR-0036（约定 8、10）、[ADR-0045](adr/0045-push-session-revocation-broadcast.md)、[0110 P2 服务设计依赖的 ADR](0110-p2-design-adrs.md) |

## 一、计划

### 1.1 背景与目标

控制台需要实时看到设备属性、在线状态、指令结果与长任务进度。共享契约已规定更新由 processor、command 与 `pkg/lro` 发布到 core subject `rt.{tenant}.{type}`，push 按有活动连接的租户订阅。本次给出 push 的服务设计与对外帧契约，作为 `services/push` 实现的依据。

### 1.2 范围

- 做：
  - `docs/design/push.md`：WebSocket 与 SSE 协议、认证与令牌更换、功能级与对象级授权、会话吊销与租户停用、订阅模型、可见性刷新、发送队列与慢连接保护、NATS 订阅、多副本与退出、配置、容量、监控、测试与实现任务拆分。
  - `api/proto/iot/push/v1/`：对外帧（`realtime.proto`）与专属错误原因（`errors.proto`）。
  - 整理需要在共享文档登记的内容与共享契约的修订，由 [0116](0116-p2-contract-revision.md) 与其他服务设计的修订一次合入。
- 不做：
  - `services/push`、`pkg` 与部署配置的实现，由设计第 19 节的任务完成。
  - 告警与站内信推送（P3，随 alarm、notify）。

### 1.3 方案要点

- 两个 HTTP 端点：`GET /api/v1/realtime/ws`（WebSocket）与 `POST /api/v1/realtime/sse`（SSE），由 Ingress 直接转发，不经 apigw。
- 帧以 proto 定义、以 protojson 编码：同一份契约受 buf 与 protovalidate 约束，前端可生成类型。
- 令牌在连接内提交，不出现在 URL；令牌权限陈旧时先暂停推送，再要求换令牌。
- 会话吊销、租户停用与用户的角色或部门变化由 iam 广播给每个副本，约 5 秒内关闭连接或要求换令牌；副本在内存中保留吊销记录 20 分钟，拒绝原令牌重新连接（ADR-0045）。
- 订阅按设备列表解析可见性；同一租户内范围快照相同的请求合并后调用 `ResolveDeviceTargets`。
- 每条更新只解码与编码一次，全部连接共享编码结果；每个连接有独立的有界发送队列，溢出时丢弃最旧的更新并通知客户端重新读取。
- 推送与查询使用相同的资源名、枚举与版本，push 不判断新旧，由客户端按统一规则合并：属性按采样时间 `ts`，连接状态按 `epoch`，指令按 `revision`，任务按状态与进度。
- 服务无状态，不使用 PostgreSQL、Valkey 与 JetStream，副本之间不通信。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 `services/push`（实现任务）；device、iam 的内部接口白名单登记 push；apigw 的客户端 IP 还原移入 `pkg/httpx`，行为不变（实现任务） |
| 共享库 | `pkg/mq` 增加 `RealtimeFilter`、`(*Subscription).Dropped`，订阅确认 `(*Conn).Flush` 由 T2-1 提供；`pkg/mq/broadcast` 允许处理器在重置时保留状态，并预置重置计数；`pkg/httpx` 接收客户端 IP 还原（实现任务） |
| API / proto | 新增 `iot.push.v1`：帧消息与错误原因 `PUSH_SESSION_MISMATCH`、`PUSH_CONSUMER_TOO_SLOW`；没有 gRPC 方法与权限码。device 的公开资源 `DeviceConnectivity` 兼容新增只读字段 `epoch` |
| 数据库 / 迁移 | 无 |
| 事件契约 | 沿用 `rt.{tenant}.{type}`，不新增 subject 与 ce-type；`dom.iam.token.revoked`、`dom.iam.tenant.disabled` 增加 push 为消费方，载荷不变 |
| 规范文档 | API、安全、日志、可观测性、消息与分层规范登记 push 为第二个北向入口及其指标、告警、授权 |
| 配置 / 部署 | 新增 push 的配置、Ingress 路由、compose 服务与 Helm 工作负载；NATS 的 `push` 用户由共用口令改为独立口令与最小授权（实现任务） |

### 1.5 风险与回滚

- 帧契约一经对外发布即受兼容性约束：`iot.push.v1` 在 push 实现完成前可以修订，之后只做兼容新增。
- 吊销广播丢失或副本刚启动时，会话吊销、租户停用与用户授权变化在该副本上最晚于令牌到期时（15 分钟）生效，影响限于只读的实时数据（ADR-0045 约定 5），由告警提示。
- 本次只新增文档与 proto，回滚即删除新增文件。

### 1.6 验证方式

- `buf lint`、`buf format`、`buf build`、api-linter 与 errcodes（reason 唯一性）检查 `iot/push/v1`。
- 以描述集和 protovalidate 校验合法与非法帧样例。
- 用原型测量 1 万个 WebSocket 连接下的内存、CPU 与单租户分发上限，限速读取的客户端的 pong 延迟与单帧写出时长，以及吊销记录的内存占用，并确认 `pkg/httpx` 中间件链与连接接管兼容，结果写入设计第 12 节。
- 对本次两份文档运行 markdownlint 与 Mermaid 渲染校验。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/design/push.md` | push 服务设计；附录 B 为随实现任务登记的共享配置与代码 |
| 新增 | `docs/0107-push-design.md` | 本记录 |
| 新增 | `api/proto/iot/push/v1/realtime.proto`、`errors.proto` | 对外帧；错误原因 `PUSH_SESSION_MISMATCH`、`PUSH_CONSUMER_TOO_SLOW` |
| 新增 | `api/gen/go/iot/push/v1/`、`api/gen/openapi/iot/push/v1/` | 由 `make proto` 生成 |
| 修改 | `docs/api/error-codes.md` | 由 `make proto` 生成，增加 `iot.push.v1` 的错误原因 |

`realtime.proto` 引用 `iot/command/v1/command_service.proto`（[0104](0104-command-design.md)），两者须一起提交。

### 2.2 与计划的偏差

- 生成代码与错误码文档随 proto 在本次提交。
- 设计需要的数据面契约修订随 0116 合入：
  - §5.15、§8.1、§11.4：push 不调用 iam `ExpandDepartments`，数据范围直接由令牌构造。
  - §6.5：`rt` 的待处理上限按租户订阅计。
  - §5.15、§5.16、§6.3、§6.5、§11.1、§17.1：会话吊销、租户停用与用户授权变化的广播（ADR-0045）。
  - §5.15、§8.1、§13.3：可见性刷新的合并键、触发条件、刷新期间的推送与延迟退订。
  - §16.1：T2-1 提供 `(*Conn).Flush`，push、command 与 `pkg/mq/broadcast` 共用。
  - §6.3、§7.6、§12.3、§17.1：推送与查询结果的合并依据，device 的 `DeviceConnectivity` 增加 `epoch`。
- 规范与其他设计的登记同批合入：API-02、API-142、SEC-67、SEC-111、LOG-70、LOG-71 把 push 登记为第二个北向入口；可观测性规范第 2.3 节的指标与告警；分层规范的 depguard 规则；总体设计、iam、device 与 apigw 设计的对应条款。
- `DeviceConnectivity.epoch` 的 proto 字段由 device 的 P2 修订增加，文字见设计附录 B.2。

### 2.3 验证结果

- 独立复核五轮，发现逐条核实并处理，结论写入设计。
- 原型实测（2026-12-22，Go 1.27.5、coder/websocket v1.8.15，本机回环，不含鉴权与指标）：1 万个 WebSocket 连接空闲时 RSS 222 MiB，每连接约 22 KB；1 万 msg/s、扇出 2 万帧/秒时约 1.1 核、390 MiB；单租户分发约 4 万 msg/s 时饱和。
- 慢客户端实测（2026-12-24，发送缓冲 64 KiB、服务端持续写满）：经一层 TCP 代理、以 30 KB/s 读取时，pong 最晚 68 秒，单帧写出最长 28 秒，据此确定 90 秒接收时限与 30 秒写超时。
- 吊销记录实测：每条约 243 字节，10 万条约 23 MiB；标记一个租户的 5000 个会话约 0.3 毫秒。
- `api/proto/iot/push/v1` 通过 `buf lint`、`buf format`、api-linter 与错误原因唯一性检查；设计第 9.2 节的 5 个示例帧按描述集解析成功。
- 设计与本记录通过 markdownlint，设计的 11 个 Mermaid 图渲染成功。
- `make ci` 的全部检查项：2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描。

### 2.4 遗留问题与后续事项

没有需要仓库所有者确认的事项。开放问题（设计第 20 节）：

- Q1：单租户或全部活动租户的消息超过单副本处理能力时的拆分，P5 按压测结果决定。
- Q2：按产品或分组订阅，P5 按控制台需求评估。

已知剩余风险（设计第 14 节）：

- 吊销广播至多一次，漏掉的事件最晚于访问令牌到期时（15 分钟）生效（ADR-0045 约定 5）。
- 设备被移到其他部门后最晚 5 分钟生效；某个 device 副本静默漏收部门树广播时，最晚约 10 分钟。
- 进程内限额按副本计算，连接分散到多个副本时可用额度随副本数增加。
- 容量数据来自原型，由 PU-8 压测回填。

实现由设计第 19 节的 PU-1～PU-8 完成；后续阶段的事项见设计附录 A 的 PS-N-1～PS-N-4。
