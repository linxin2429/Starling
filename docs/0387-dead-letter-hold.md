# 0387 死信写入之前保留原消息

| 项目 | 内容 |
|---|---|
| 编号 | 0387 |
| 日期 | 2027-01-01 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [ADR-0084](adr/0084-client-side-delivery-limit.md)，[反例清单](design/counterexample-backlog.md)第 09 条，[0304](0304-counterexample-followup.md)、[0310](0310-counterexample-backlog.md)、[0372](0372-dlq-dup-callback.md)、[0373](0373-command-max-deliver.md) |

## 一、计划

### 1.1 背景与目标

消费者用完处理次数后把消息转入 DLQ。最后一次写死信失败，或进程在最后一次处理时退出，只能等服务端发出一次 `MAX_DELIVERIES` 通告，再按序号取回原消息补转。通告没有持久化，收不到或补转失败时，消息既没有处理结果也没有死信，消费者看起来却没有积压。0304 和 0310 已在真实 JetStream 复现并增加告警，丢失本身没有解决。

目标是死信写入之前原消息一直可以再次投递，DLQ 恢复后自动补写，同时使进程退出的坏消息不会无限重复处理。

### 1.2 范围

- 做：
  - `pkg/mq` 的投递上限、用尽后的处理、死信未确认时的行为、指标与告警。
  - `iotctl nats init/status` 对预建 durable 的处理，以及旧上限的原地取消。
  - data 服务来源检查、P3 检查工具和压测代码中核对服务端上限的部分。
  - 收回只为补转授予的 NATS 权限。
  - `DeadLetter` 模型、ADR-0084、消息规范、设计文档与运维手册。
- 不做：
  - 各消费者的处理次数和退避参数不变。
  - 显式不写死信的消费者（`DisableDLQ`）不变，它们用完次数后直接终止。
  - 原消息超过流的保留期后不再补救，由告警提示。

### 1.3 方案要点

- 服务端 `MaxDeliver` 统一为 -1，次数由客户端按 `NumDelivered` 判断。超过上限的投递不调用 handler，只补做死信。
- 死信未确认时 Nak，沿用消费者自己的退避。删除通告订阅、按序号补转、`DisableAdvisory` 和死信原因 `max_deliver_advisory`。
- 批处理中用完次数的消息不进入批处理器，和其他待转存消息一起统一转存。
- 原先批准的做法是增加持久通告流。选用本方案的理由见 ADR-0084 的方案比较：原消息已经在持久流中，不需要另存补转依据，也没有新的流、消费者和授权。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 全部使用 `pkg/mq` 消费者的服务 |
| API / proto | 无 |
| 数据库 / 迁移 | 无。data 服务保存的拓扑摘要仍按业务次数计算，取值不变 |
| 事件契约 | 死信头 `Iot-Dlq-Reason` 不再出现 `max_deliver_advisory`。`Iot-Dlq-Delivered` 可能大于处理次数上限 |
| 配置 / 部署 | 先执行 `iotctl nats init`，再滚动服务，最后收紧 NATS 授权，见 [iotctl 手册](ops/iotctl.md#74-取消服务端投递上限) |
| 可观测性 | `iot_mq_dlq_unconfirmed_total` 去掉 `stage` 标签。`IotMqDlqUnconfirmed` 改为持续 15 分钟才触发，级别由 critical 改为 warning |

### 1.5 风险与回滚

- 等待转存的消息占用在途名额。DLQ 长时间不可用且坏消息较多时，消费者会停止接收新消息，由死信写入告警和积压告警提示。
- 升级期间旧版副本重启会把上限写回。服务自建的 durable 由新版副本每 15 秒核对并重新取消，预建的由 iotctl 取消。
- 升级中 data-writer 从取消上限到完成升级期间暂停写入，检查点到 processor 升级后才前进。步骤与预期告警见 iotctl 手册。
- 回退前先恢复 DLQ 写入和授权，再把 data-writer 绑定的 durable 上限改回旧值。

### 1.6 验证方式

- `make tla SPEC=messaging`，包括旧方案、混跑、用尽后仍处理和提前终止四类反例。
- 新用例在恢复服务端上限或去掉用尽判断时必须失败。
- 受影响模块的单元测试和定向集成测试，NATS 账号授权的正反例。
- 独立审查后，与同批改动一起做最后一轮全量检查。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `pkg/mq/consumer.go`、`batch.go`、`consumer_bind.go` | 服务端上限、用尽判断和死信重试，删除通告补转 |
| 修改 | `pkg/mq/metrics.go`、`telemetry/retry.go` | 指标去掉 `stage`，删除 `DisableAdvisory` |
| 新增 | `pkg/mq/consumer_spent_test.go` | 用完次数后的重投、退出、超时和原地取消上限 |
| 修改 | `pkg/mq`、`pkg/lro` 的既有测试 | 删除通告用例，改按新行为断言 |
| 修改 | `apps/iotctl/internal/natsinit/consumers.go`、`telemetry.go` | 预建 durable 不设上限，原地取消旧上限，status 拒绝残留上限 |
| 新增 | `apps/iotctl/internal/natsinit/limit_upgrade_test.go` | 带在途消息取消上限，保留身份与投递位置 |
| 修改 | `services/data/internal/data/ingress/inspect.go` 与测试 | 来源检查要求服务端不设上限 |
| 修改 | `services/command`、`services/connector`、`services/device`、`services/processor` | 注释与就绪提示，删除由 `pkg/mq` 覆盖的重复用例 |
| 修改 | `deploy/nats/nats-server.conf` | 删除 `MAX_DELIVERIES` 订阅权和只为补转授予的 `STREAM.MSG.GET` |
| 修改 | `deploy/compose/smoke.sh`、`test/chaos/natscluster/p3_integration_test.go` | 增加不得读取原消息的反例 |
| 修改 | `deploy/observability/prometheus/rules/mq.rules.yaml` 与测试 | 告警条件、级别和文案 |
| 修改 | `test/internal/p3check`、`test/load/pipeline`、`test/chaos/p3`、`test/integration/p3` | 核对服务端不设上限 |
| 修改、新增、删除 | `docs/design/tla/messaging/` | 重写 `DeadLetter`，配置见 2.3 |
| 新增 | `docs/adr/0084-client-side-delivery-limit.md` | 决策与方案比较 |
| 修改 | 消息规范、设计文档、运维手册、`docs/open-issues.md`、`CHANGELOG.md` | 同步现行行为与升级步骤 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `make tla SPEC=messaging`：23 个配置全部符合预期。`DeadLetter` 默认配置 54 个状态，死信流恢复的配置 27 个状态。服务端限制次数、混跑、用尽后仍处理和提前终止的反例分别违反 `NeverStranded`、`Resolved`、`BoundedRuns` 和 `TermAfterStore`。
- 回归用例在去掉对应保护时失败：恢复服务端上限、去掉用尽判断、同批有健康消息时丢弃用尽的消息、批内位置错位、运行中不再核对上限。
- 单元测试带竞态检测通过：`pkg/mq` 全部包、`apps/iotctl/internal/natsinit`。两个混合批次与上限恢复用例另在 12 个并行进程下各重复 480 次，没有失败。
- `make test-integration`（pkg、rule、processor、data、iotctl、apigw、command、connector、device）：本次改动涉及的用例全部通过。两个用例在高负载下失败，与本次改动无关，单独重复分别通过 8 次和 3 次，见 2.4。修复审查意见后，又以 `-race` 重跑 `pkg/mq` 的全部集成测试，通过。
- NATS 授权：`nats-server -t` 接受渲染后的配置，`test/chaos/natscluster` 的三个授权用例通过。逐角色比较只减少了通告订阅和 `STREAM.MSG.GET`。
- 告警：`scripts/verify-observability-rules.sh` 通过。
- `make lint-focus`、`make lint-arch`、`make lint-test` 与 `make docs-lint` 通过。
- 独立审查两轮。第一轮确认核心语义没有阻断问题，提出 5 条修复：升级停写步骤、旧副本写回上限的处理、连续确认位置的影响、`max_payload` 生效条件、混合批次的测试。第二轮确认已经修复，代码可以提交。

- TLA+ 范围（messaging）：`DeadLetter` 由只覆盖最后一次投递，改为覆盖全部投递、任一步中断、超过保留期和新旧混跑。通告补转已经删除，因此去掉只描述它的性质和配置。保留每条消息最终处理成功或有死信、写死信之后才终止、handler 调用次数有上限。影响限于启用 DLQ 的 durable。
- TLA+ 独立审查（messaging）：通过，未参与实现的审查代理核对了删去的性质、公平性、省略的并发与实现的对应关系，并另写三个执行者并发的模型检查 39,763 个状态，没有反例。
- TLA+ 版本（messaging）：231c430da9e769663ba51c0f18e24f9207c33029801f6e4cfd124dcbe6fd7687

### 2.4 遗留问题与后续事项

- 全仓集成、`make lint-helm`、全栈冒烟和 `make ci` 与同批改动一起在最后一轮执行，结果写入最后一份记录。
- ADR-0084 取代了先前批准的持久通告流方案，仓库所有者 2027-01-01 委托评审后接受。
- 升级与回退步骤由代码和单项测试核对，没有在完整集群上演练。
- `pkg/db` 的 `TestMaintainer`（已登记）和 `services/data` 的 `TestPostgres/retire` 在高负载下偶发失败，另行修复。
