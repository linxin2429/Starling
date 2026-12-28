# Runbook · IotMqSinkBufferLow

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotMqSinkBufferLow` |
| 所属服务 | `mq`，NATS、消息生产者和消费端 |
| 严重级别 | warning |
| 负责人 | 消息总线服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotMqSinkBufferLow
  expr: |
    iot_mq_stream_buffer_seconds{stream=~"SINK_[a-z][a-z0-9-]*"} < 600
  for: 2m
  labels:
    severity: warning
    service: mq
  annotations:
    summary: "转发组的可用流缓冲不足 10 分钟"
    description: "{{ $labels.stream }} 在当前入流速率下预计仅剩 {{ $value | humanizeDuration }}。单目标上限另查拒绝数。"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-sink-buffer-low.md"
```

## 2. 含义

转发组的可用流缓冲不足 10 分钟。初始阈值来自[领域设计](../../../design/p3-operations.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

本组可能接近无法发布，其他组不共享此项业务上限。单目标达到上限可以比流耗尽更早发生。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先核查 IOT 账号的 leader 与 exporter，再比对原流的创建代次、保留策略和相关消费配置。

```promql
max by (stream_name,consumer_name) (stream_consumer:iot_mq_backlog_messages:max{stream_name=~"SINK_.+"})
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule.*|alarm|notify.*|processor|data.*"} | level=~"WARN|ERROR"
```

## 6. 处置

核对当前 MaxBytes、单目标待办、最老接管延迟和按组部署的副本。隔离慢目标并修复本组的接管通道，必要时按整个账号和节点预算审批扩容。禁止切换到另一组的凭据。

由平台和对应服务负责人共同限制新输入，保留消费与核对能力。恢复原身份和兼容副本，禁止删流、修改保留头或清空确认位置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至消息总线服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

保留余量超过 10 分钟并覆盖维护窗口，其他健康目标仍可接管，原组的积压下降。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-operations.md) · [实际规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)
