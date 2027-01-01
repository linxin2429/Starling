# 0357 设备请求消费与应答

| 项目 | 内容 |
|---|---|
| 编号 | 0357 |
| 日期 | 2027-01-01 |
| 阶段 | P4 批次 2 DO-3 |
| 状态 | 已完成 |
| 关联 | [设备数据与文件](design/p4-device-ops.md)、[ADR-0056](adr/0056-device-request-events.md) |

## 一、计划

### 1.1 背景与目标

在 processor 打开设备请求之前，先让 device 的三个消费者按分区建立订阅，识别请求并向原连接应答。

### 1.2 范围

实现 DO-3 的公共消费、限流、会话读取、专用连接池、应答与指标。登记四个内部方法的调用方及 NATS、Valkey 授权。本次不打开生产者或实现批次 3 的业务写入。

### 1.3 方案要点

沿用消息库的逐条与合批消费，按租户隔离影子批次处理结果。在执行前判断特殊期限和首次限流，提交后复核应答时限，发布失败只计数。未接入的业务返回协议的 501。用模型验证超时和重投时不发生迟到执行、过期应答或重投扣减。

### 1.4 影响面

device 增加请求池、Valkey 账号及三个 EVENTS 消费者。同步部署、死信、观测和消费登记。沿用现有事件与 RPC 契约，无表结构变化。

### 1.5 风险与回滚

新账号须先于服务部署。未建立订阅前禁止开启生产。回退前保持生产关闭并排空请求，保留消费者。

### 1.6 验证方式

检查 TLC 正常配置与反例。用假时钟核对应答边界、重投和限流，真实 NATS 核对订阅与发布。整批合入前统一执行全量检查及全栈烟测。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/device/internal/service/consumer_request.go`、`services/device/server/register_requests.go` | 核对 subject、载荷、分区与 Topic，按类别分派。`device-shadow` 按租户合批，`device-request` 与 `device-file` 逐条处理。三个 durable 都纳入首次就绪检查 |
| 新增 | `services/device/internal/data/request_writes.go`、`request_metrics.go` | 限流脚本与 `SET NX` 结果未知时不重发，MOVED 和 ASK 仍由驱动处理。增加处理结果、应答结果与应答耗时三个指标 |
| 修改 | `services/device/conf`、`configs/device.yaml`、`services/device/server` | 请求连接池 16、共用 Valkey 客户端、三类写入限额，登记规则影子、任务影子与配置推送四个内部方法的独占调用方 |
| 修改 | `deploy/nats`、`deploy/valkey`、`deploy/compose`、`deploy/helm/starling`、`Makefile` | device 的 `iot.down.*` 发布权、三个 durable 的消费权，Valkey 用户 `device` 及其口令，烟测正反例 |
| 修改 | `services/data/internal/biz/dlq`、`apps/iotctl/internal/natsinit`、`test/internal/p3check` | 登记死信策略与消费者。影子和普通请求核实来源后可重放，文件请求禁止重放 |
| 修改 | [设备数据与文件](design/p4-device-ops.md)、[消息规范](standards/messaging-nats.md)、[可观测性规范](standards/observability.md)、告警规则与手册 | 登记消费者、授权和指标，写明逐条处理与跨副本重投的应答可能乱序 |
| 新增 | [RequestDeadline](design/tla/device-request/RequestDeadline.tla) | 一条请求、两次投递在处理前后过期的模型及三个反例 |

### 2.2 与计划的偏差

未接入的业务统一应答 501 并确认消息，不留下积压。Valkey 客户端由本任务建立，CR-2 的注册限速与 nonce 共用同一客户端和写入保护。

### 2.3 验证结果

- `make tla SPEC=device-request` 通过，24 个不同状态，去掉执行前时限、发布前时限与首次投递条件分别得到预期反例。
- 独立初审的三项问题均先用用例复现。`TestRequestWriteRetries` 修复前 `set`、`eval`、`evalsha` 都允许 Cluster 重试。`TestRequestTypePolicy` 修复前把不认识的类型判为永久错误，应为跳过。`TestRequestDurationIncludesSend` 修复前漏计发布耗时，预期 3 秒，实际 1 秒。修复后全部通过。
- 死信策略的 `TestP3Policy` 在登记前因 `device.device-shadow` 的重放方式不符而失败，登记后通过。
- 合入批次分支后，`make test-focus` 覆盖 device 的 conf、server、service、data 与 data 的 dlq、p3check，全部通过。`TestRequestConsumers` 与 `TestConsumerReadiness` 在真实 NATS、PostgreSQL 和 Valkey 上以竞态检测通过，核对三个 durable 的订阅、应答发布与就绪。`make lint-focus` 0 项问题，`scripts/verify-observability-rules.sh` 通过。
- 批次复核发现消费者缺席与 durable 丢失两份手册的日志查询没有包含 device，值班人员按手册查不到这三个消费者的日志，已补上。
- 批次全仓集成发现压测的重放校验要求每个 EVENTS 消费者都有重复投递样本，`TestReplayObservation` 与 `TestThreeNodeCluster` 因 `device-file` 没有样本而失败，按此执行的压测会一律判为无效。压测不产生设备请求，`device-file` 也禁止重放，因此这三个消费者与其他服务的业务定时器一样只核对配置，不要求样本。`TestReplayMatrix` 的消费者数随登记表改为 11，并逐个核对是否需要样本。用例另外确认缺少 `device-request` 时仍判为配置不符。修复后该包集成通过。

### 2.4 遗留问题与后续事项

processor 转发由 DP-5 打开，影子、标签、配置和文件的业务处理分别由 DO-4、DO-8、DO-10、DO-11 接入。全仓集成、Helm 渲染与全栈冒烟由批次最后一轮执行。
