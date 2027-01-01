# Runbook · IotMqPipelineConsumerAbsent

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotMqPipelineConsumerAbsent` |
| 所属服务 | `mq`，NATS、消息生产者和消费端 |
| 严重级别 | critical |
| 负责人 | 消息总线服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotMqPipelineConsumerAbsent
  expr: |
    stream_consumer:iot_mq_backlog_messages:max{consumer_name=~"device-(shadow|request|file)|rule-.+|alarm-.+|notify-.+|data-(rule-exec|ingest-receipt|timer|task-export|writer-(tdengine|latest)-retry)"}
    unless on (stream_name, consumer_name) stream_consumer:iot_mq_paused:min
  for: 2m
  labels:
    severity: critical
    service: mq
  annotations:
    summary: "新业务 durable 没有可观测的消费进程"
    description: "{{ $labels.stream_name }} / {{ $labels.consumer_name }} 连续 2 分钟无消费实例状态，当前未完成 {{ $value }} 条。"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-pipeline-consumer-absent.md"
```

## 2. 含义

新业务 durable 没有可观测的消费进程。初始阈值来自[领域设计](../../../design/p3-operations.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

JetStream 仍持有 durable，消费端或其采集已全部消失。即使暂时没有积压，Interest 和工作队列也可能很快停止推进。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先核查 IOT 账号的 leader 与 exporter，再比对原流的创建代次、保留策略和相关消费配置。

```promql
stream_consumer:iot_mq_paused:min
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule.*|alarm|notify.*|processor|data.*|device"} | level=~"WARN|ERROR"
```

## 6. 处置

比较该流的 durable 与服务就绪、抓取、日志、账号白名单。核对该消费端是否按预期维护，恢复相同过滤和进度的兼容进程，禁止删除 durable 后从最新位置订阅。

由平台和对应服务负责人共同限制新输入，保留消费与核对能力。恢复原身份和兼容副本，禁止删流、修改保留头或清空确认位置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至消息总线服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

每个已启用的流与消费者都有在线实例状态，控制探针推进原有确认水位。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-operations.md) · [实际规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)
