# JetStream 值班手册

打开 Grafana [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra) 的 NATS 区域，确认告警发生时间、流、分区、durable 和发布方。规则见 [mq.rules.yaml](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)，配置与估算限制见[容量设计](../../../design/jetstream.md)。

| 告警 | 级别 | 先做什么 |
|---|---|---|
| [IotMqStreamUnbounded](iot-mq-stream-unbounded.md) | warning | 核对历史上限和当前用量，制定迁移计划 |
| [IotMqStreamBufferLow](iot-mq-stream-buffer-low.md) | warning | 推迟维护，判断拒写或淘汰历史消息的风险 |
| [IotMqDataPlaneBufferLow](iot-mq-data-plane-buffer-low.md) | warning | 核对上行背压、到期投递和追踪保留时间 |
| [IotDataEventsBufferLow](../data/iot-data-events-buffer-low.md) | warning | 确认 TDengine 可写，评估分区补写窗口 |
| [IotMqConsumerBacklogGrowing](iot-mq-consumer-backlog-growing.md) | warning | 区分分区倾斜、入流增加与处理变慢 |
| [IotMqConsumerNoAck](iot-mq-consumer-no-ack.md) | critical | 保留消费位置，恢复拉取和依赖 |
| [IotMqDlqMessages](iot-mq-dlq-messages.md) | warning / critical | 确认转入来源，保护死信，判断是否有审计或吊销缺口 |
| [IotMqDlqUnconfirmed](iot-mq-dlq-unconfirmed.md) | critical | 末次转存或通告补转失败，按源序号核对接管、死信和未决效果 |
| [IotMqPublishErrorRateHigh](iot-mq-publish-error-rate-high.md) | warning | 按发布方、流族和错误类型定位失败 |
| [IotInfraNatsJetstreamStorageHigh](../infra/iot-infra-nats-jetstream-storage-high.md) | warning | 核对实例文件存储与卷空间 |

## 共同检查

本地环境在仓库根目录执行下列只读操作。命令使用 Compose 注入的管理账号，修改过端口时以部署配置为准。生产使用受控只读上下文运行等价的 NATS CLI 命令。

```bash
docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo ps
docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo run --rm --no-deps -T nats-init nats status
docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm --no-deps -T nats-box nats stream report
```

在 Prometheus 依次核对采集、连接与处理结果。若 `up` 为 0，先按[抓取失败](../infra/iot-infra-target-down.md)处理。若为 1 但业务流样本缺失，核对 exporter 的 `-jsz=all`、IOT 账号与各流 leader。P3 的 8 分区部署包含原 30 条业务流、8 条计划流、PROC_GUARD、RULE_EXEC、NOTIFY、SUB、INGEST_RECEIPTS，以及每个启用的 sink 组各一条流。只有 default 组时共 44 条，启用遥测日志时再加 17 条。按清单逐流核对名称和代次，不能只核对总数。

```promql
up{job="nats"}
count(stream:iot_mq_limit_bytes:max > 0)
min by (service) (iot_mq_connected)
sum by (service,consumer,result) (increase(iot_mq_messages_handled_total[5m]))
```

按时间范围在 Loki 中查错误，并用脱敏后的 trace_id 关联 Tempo。不要在工单或聊天中粘贴消息正文、密钥、签名链接、原始 subject 或租户数据。

```logql
{service_name=~"iam|apigw|device|product|pki"} | json | level="ERROR"
```

## outbox 与服务专属处置

各服务负责本服务的延迟和隔离告警。最老待发布记录超过 60 秒和已隔离记录是两类不同故障，隔离记录不会自动进入正常发布队列。先按 `svc` 确认责任方，结合选主、数据库和发布结果检查。

```promql
max by (svc) (iot_mq_outbox_lag_seconds)
max by (svc) (iot_mq_outbox_dead_records)
sum by (svc,result) (increase(iot_mq_outbox_relayed_total[5m]))
sum by (election) (iot_leader_is_leader{election=~"outbox\\..+"})
```

**换主交接。** 计划内切换先停旧 relay 拉取，等待发布协程、数据库事务和 NATS 连接排空，核对旧实例已退出后再启新。非计划接管时若旧主可能继续运行，冻结相关派发，隔离旧主并保全原库、KV 及消息流证据。按原时间线、服务和记录 ID 核对 `mq_outbox.published_at`、原流 MID 和消费端业务接管，分别统计发送尝试、入流位置与实际接管数。PG 标记为空也可能已发出，稳定 ID 的流去重只覆盖窗口内重发。无法证明接管的外部效果继续隔离。当前 KV revision 只在批前检查，无法阻止检查后换主的迟到发送，见 [MQ-39 反例](../../../design/tla/messaging/README.md#m1-租约检查与发布之间可以换主)。

| 服务 | 延迟 | 隔离 | 死信 |
|---|---|---|---|
| iam | [延迟](../iam/iot-iam-outbox-lag-high.md) | [隔离](../iam/iot-iam-outbox-quarantined.md) | [审计死信](../iam/iot-iam-audit-dlq.md) |
| product | [延迟](../product/iot-product-outbox-lag-high.md) | [隔离](../product/iot-product-outbox-quarantined.md) | 无 durable |
| device | [延迟](../device/iot-device-outbox-lag-high.md) 与[优先吊销](../device/iot-device-revocation-publish-lag.md) | [隔离](../device/iot-device-outbox-quarantined.md) | [任务与状态死信](../device/iot-device-dlq-messages.md) |
| pki | [延迟](../pki/iot-pki-outbox-lag-high.md) | [隔离](../pki/iot-pki-outbox-quarantined.md) | 无 durable |
| apigw | [代租户审计发布](../apigw/iot-apigw-delegation-audit-failing.md) | 无 outbox | [吊销与租户状态死信](../apigw/iot-apigw-consumer-dlq.md) |

## 变更与回滚

1. 优先恢复依赖和上一兼容服务版本，保留迁移、outbox、durable、消息序号与去重记录。禁止清空业务流、重建消费者以跳过积压或手动确认未处理消息。
2. 需要扩容时先检查每个节点的卷空间、存储限制和副本放置，按 [iotctl 第 7 节](../../iotctl.md#7-nats-jetstream-初始化) 同步修改单流上限和预算，再校验配置。应用回退时保留新容量，不运行会移除上限的旧版初始化程序。
3. 如果管理员已经按 subject 清除 DOMAIN 消息或删除过单条消息，`FirstSeq` 可能保持不变，自动缺口判定无法保证发现遗漏。记录涉及的 subject、时间段和序号，在受影响链路恢复接流前执行下列操作。范围不明时按所有受影响类型处理。
   - 涉及 `dom.iam.*` 下的 `dom.iam.token.revoked` 或 `dom.iam.tenant.*` 时，按 [apigw R-8](../../../design/apigw.md#13-安全) 与[状态表恢复手册](../apigw/state-table-recovery.md)运行 `apigw revocation reset-epoch`，并由授权运维执行 `HDEL iot:apigw:tenant:states _synced`。确认纪元已更新、租户状态全量重建成功。
   - 涉及 `dom.iam.tenant.*` 时，另执行 `HDEL iot:node:tenants _synced`，核对 connector 已从 iam 完成全量对账。
   - 涉及 `dom.device.device.access_revoked` 时，运行 `connector reset-generations`，确认各分片的认证缓存重新回源。以上操作使用目标环境的受控账号，禁止记录凭据。
4. 记录操作人、审批人、时间、脱敏证据与恢复检查结果。恢复后至少观察 30 分钟，确认延迟与失败率回到正常区间。

## 隔离故障复验

在仓库根目录执行下列测试。它们只启动独立测试容器。不要在现有环境删除 durable 或注入坏消息。

```bash
cd pkg
go test -race -count=1 -tags integration ./mq/outbox -run 'TestIntegrationOutbox/批前核验后换主' -v
go test -race -count=1 -tags integration ./mq -run 'TestIntegrationDLQSettlement/最后一投|TestIntegrationPublishAndInspect/丢失兴趣' -v
```

核对三条结果。暂停旧主续约后，新主已接任，但旧批仍能写入一条消息并完成标记，旧主下一批被拒。同 MID 重投只接管一次。保持源流与订阅不变让 DLQ 拒收，最后一投及补转均未获确认，待投数和死信数都为零，仍能按原序号取回。仅关闭 writer 连接时原 durable 和待投消息仍在，删除该 durable 后另一读者确认，重建再发同 ID 收到重复确认，原位无法读取。以上结果复现现有保证边界，验收不得据此宣称旧发布已受阻、缺口已补齐或灾备恢复成功。

## 响应与升级

- warning 在 30 分钟内确认，目标 4 小时内缓解。若出现流写满、拒写、审计中断或可能丢失数据，立即按 critical 响应。
- critical 在 5 分钟内确认，15 分钟未缓解通知服务负责人，30 分钟未缓解升级架构组。跨服务影响或数据丢失风险同时通知相关负责人。
- 疑似越权、凭据泄露或事件伪造时同步安全值班，按[安全策略](../../../../SECURITY.md)处理。critical 事件在 5 个工作日内复盘并更新手册。

## P3 交接与告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [mq.rules.yaml](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotMqEvidenceBufferLow](iot-mq-evidence-buffer-low.md) | warning | 平台值班 | 处理凭证或执行摘要缓冲不足 30 分钟 |
| [IotMqDeliveryCapacityExhausted](iot-mq-delivery-capacity-exhausted.md) | critical | 平台值班 | 持久交付或上行证据的字节预算已耗尽 |
| [IotMqPipelineConsumerAbsent](iot-mq-pipeline-consumer-absent.md) | critical | 平台值班 | 新业务 durable 没有可观测的消费进程 |
| [IotMqPipelineDurableMissing](iot-mq-pipeline-durable-missing.md) | critical | 平台值班 | 业务流缺少必需的 durable 或确认样本 |
| [IotMqPipelineStreamMissing](iot-mq-pipeline-stream-missing.md) | critical | 平台值班 | 新业务流缺失或 leader 指标中断 |
| [IotMqPipelineDisconnected](iot-mq-pipeline-disconnected.md) | critical | 平台值班 | 业务单元的所有总线连接均断开 |
| [IotMqPipelineLeaseInvalid](iot-mq-pipeline-lease-invalid.md) | critical | 平台值班 | 业务后台任务的活动持有者数量异常 |
| [IotMqSinkBufferLow](iot-mq-sink-buffer-low.md) | warning | 平台值班 | 转发组的可用流缓冲不足 10 分钟 |
