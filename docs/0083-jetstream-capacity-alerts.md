# 0083 补齐 JetStream 容量边界、积压与投递告警

| 项目 | 内容 |
|---|---|
| 编号 | 0083 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [L-30](0021-p0-completion-handoff.md)、[MQ-10、MQ-73](standards/messaging-nats.md) |

## 一、计划

### 1.1 背景与目标

让 P1 的业务流都有可落实的容量上限，能从实际采集指标定位容量和消费异常。

### 1.2 范围

补 iotctl 和 pkg/mq 容量设置及安全校验、Prometheus recording rules、告警、逐条 runbook、测试和运维配置。保留既有主题、保留策略与后续阶段的集群规划。

### 1.3 方案要点

合理分配有限的容量，更新前检查已有占用和兼容性。核对 nats-exporter 实际标签与单位，从用量和变化估计缓冲秒数，处理空闲与重置。按 MQ-73 对积压、投递、死信和 outbox 异常提供可验证的处置入口，避免重复告警。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iotctl、pkg/mq 和业务流 |
| API / proto | 无北向接口变化 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 不变更事件契约 |
| 配置 / 部署 | JetStream、Prometheus rules、运行手册 |

### 1.5 风险与回滚

避免因收缩配置而丢失消息。预检查失败时保留原有流，扩容或清理积压后人工重试。

### 1.6 验证方式

真实 NATS 初始化、复跑、更新与超量保护，promtool 告警触发和恢复，检查服务启动兼容性，跑 make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0083-jetstream-capacity-alerts.md` | 本记录 |
| 新增 | `apps/iotctl/internal/natsinit/natsinit_integration_test.go` | 用容器验证历史流迁移和保留消息 |
| 新增 | `deploy/observability/prometheus/rules/{mq.rules.yaml,tests/mq.rules.test.yaml}` | 记录规则，容量、消费者、DLQ 与发布告警，复用服务 outbox 规则做联合回归 |
| 新增 | `docs/design/jetstream.md` | 单副本容量评估、部署流程与缓冲估算边界 |
| 新增 | `docs/ops/runbooks/mq/{README,iot-mq-stream-unbounded,iot-mq-stream-buffer-low,iot-mq-consumer-backlog-growing,iot-mq-consumer-no-ack,iot-mq-dlq-messages,iot-mq-publish-error-rate-high}.md` | 值班入口和逐条处置手册 |
| 修改 | `pkg/mq/stream{,_test}.go` | 只读预检、更新前复核、禁止移除或下调上限，保留原有启动校验 |
| 修改 | `apps/iotctl/internal/{config/config,cli/nats,cli/nats_test,natsinit/natsinit,natsinit/natsinit_test}.go`、`configs/iotctl/dev.yaml` | 业务流逐项配置和总预算、批量预检及只读校验 |
| 修改 | `deploy/observability/alertmanager/alertmanager.yaml`、`deploy/observability/grafana/dashboards/iot-infra.json` | 按流和 durable 抑制重复通知，增加六个 NATS 面板 |
| 修改 | `docs/design/{iam,apigw,product,device,pki}.md`、`docs/ops/{iotctl,local-environment}.md`、`docs/standards/messaging-nats.md` | 容量设计入口、配置与升级操作、记录规则归属 |
| 删除 | 无 | — |

### 2.2 与计划的偏差

- 本地文件存储按实际 10 GiB 计算，业务流合计 8 GiB。新增单副本预算约束，防止分区数或容量配置错误造成超额预留。保留原有 `events_max_bytes` 配置名，其他四个流分别允许按环境扩容。
- exporter 只有留存字节数，无法直接测量逐流入站字节。使用末尾序号速率乘以留存消息平均大小估算，窗口内无留存时按 1 KiB/条估算。过期、消费和删除不会抵销入流。通过 `IotMqStreamUnbounded` 单独揭示历史无上限状态。
- outbox 沿用各服务的延迟和隔离告警。流级死信预警对比服务计数，突增时升级为严重告警。新增基础设施看板面板，沿用原有服务 SLO。无新依赖、数据库或消息契约变化。

### 2.3 验证结果

| 命令或核验 | 结果 |
|---|---|
| 下方容量与消息链路集成测试 | NATS 2.15.2 与 Valkey 8.1.11 容器、进程内测试通过。超占用与下调上限同时报错，早先流、待建流、桶和死信均未改动。保留定制容量后重复初始化、扩容与运行时校验通过 |
| 下方 P1 服务装配回归 | 五个服务全部通过，覆盖网关断连恢复与缺口、审计入库、product 和 device 的 outbox 与广播、服务启动失败与 PKI 集成 |
| `promtool check rules /rules/mq.rules.yaml`、`promtool test rules /rules/tests/*.rules.test.yaml`（Prometheus v3.16.0 容器） | 19 条规则语法通过。六份测试全部通过，覆盖空闲、写满、重置、多副本、首次积压、乱序确认、死信升级、发布全失败与恢复，以及 iam、product、device 的 outbox 联合回归 |
| `amtool check-config /conf/alertmanager.yaml`（Alertmanager v0.34.2 容器） | 配置通过，三条抑制规则 |
| 只读请求本地 Prometheus `/api/v1/query`、Python 检查 JSON 和手册链接 | 核对真实 exporter 标签。14 个消费者中只有 5 个上报最后确认时间。六条新增面板查询和 32 条运维查询均可解析，27 个面板无重叠，所有新手册链接可达 |
| 隔离网络运行 NATS 2.15.2、nats-exporter 0.20.3 和 Prometheus 3.16.0，用 `iotctl -c configs/iotctl/dev.yaml nats init` 两次、`iotctl -c configs/iotctl/dev.yaml nats status` 校验并向 DOMAIN 与 DLQ 投递测试消息 | 每次 13 项就绪，12 条业务流合计 8 GiB。空闲时全部为正无穷，投递后仅两个流有有限缓冲值。死信预警真实触发，19 条规则全部健康，临时容器与网络已删除 |
| `make ci`、`git diff --cached --check` | 全部通过。Go lint 零告警，260 份 Markdown 和 306 张 Mermaid 图通过，竞态测试和 17 项脚本自测通过，pkg 96.47%、protocol 98.89%、变更行 100%（92/92），gitleaks 无发现 |

```bash
go test -race -tags integration -shuffle=on -count=1 ./apps/iotctl/internal/natsinit ./pkg/mq -run 'Test(IntegrationMessaging|IntegrationStreamCapacityMigration|StreamCapacityMigration|CheckStreamUpdate|EnsureAndVerifyStreams|InitAndStatus|InitRepairsAndRejects|EventsCapacityAndPartitions)$'
go test -race -tags integration -count=1 -p 2 ./services/{apigw,iam,product,device,pki}/server -run 'Test(NATSRecovery|ConsumerGapOnStart|AuditConsumerIngest|ComponentsOutboxRelayAndBroadcasts?|RegisterFailsFast|PKIIntegration)$'
```

合入主干时补齐 PKI 值班链接与本地预算说明。按模块分三组执行 `make test-integration`，11 个模块通过。再次运行 `make ci`，307 张 Mermaid 与变更行 100%（92/92）通过。在保留数据的独立全栈执行 `make up`、重载 Prometheus / Alertmanager、`make smoke`、`make e2e`，21 项冒烟和两包 7 个顶层用例均通过且无跳过。7 组 promtool 规则测试通过。HTTP 核验 19 条消息规则正常，12 个流合计 8 GiB，12 个缓冲时长样本与 Grafana 6 个新增面板均可查询。

### 2.4 遗留问题与后续事项

- 预检与逐流更新之间没有跨流事务，首次迁移旧环境应暂停写入。保留更大的存量上限时同步提高预算，并先核对节点空间和副本放置。生产按实测负荷复核容量、估算误差和告警阈值。
- 仅对本地开发环境执行升级，未对生产环境演练。P5 按生产峰值确认容量与告警阈值。
