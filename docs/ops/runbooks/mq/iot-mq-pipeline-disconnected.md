# Runbook · IotMqPipelineDisconnected

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotMqPipelineDisconnected` |
| 所属服务 | `mq`，NATS、消息生产者和消费端 |
| 严重级别 | critical |
| 负责人 | 消息总线服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotMqPipelineDisconnected
  expr: |
    max by (unit) (
      label_replace(iot_mq_connected{service=~"alarm|notify-api|ota|rule-eval|rule-sink-.+"}, "unit", "$1", "service", "(.+)")
    ) == 0
  for: 1m
  labels:
    severity: critical
    service: mq
  annotations:
    summary: "业务单元的所有总线连接均断开"
    description: "{{ $labels.unit }} 各实例的连接状态最大值连续 1 分钟为 {{ $value }}。"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-pipeline-disconnected.md"
```

## 2. 含义

业务单元的所有总线连接均断开。初始阈值来自[领域设计](../../../design/p3-operations.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

存在应用进程但总线不可用，无法确认接管或推进考察期内的发布。失去全部抓取样本由就绪与抓取规则发现。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先核查 IOT 账号的 leader 与 exporter，再比对原流的创建代次、保留策略和相关消费配置。

```promql
sum by (service, event) (increase(iot_mq_connection_events_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule.*|alarm|notify.*|processor|data.*|ota"} | level=~"WARN|ERROR"
```

## 6. 处置

检查 NATS 节点与选主、集群证书、客户端身份、重连退避及策略变更。优先修复该单元的原连接，保留各 durable 和 PG 未确认行。禁止给通知外发或脚本执行单元增加总线凭据。

由平台和对应服务负责人共同限制新输入，保留消费与核对能力。恢复原身份和兼容副本，禁止删流、修改保留头或清空确认位置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至消息总线服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

至少一个原身份连接稳定，发布有确认，消费水位和身份失效广播恢复。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-operations.md) · [实际规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)
