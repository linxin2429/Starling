# Runbook · IotMqDeliveryCapacityExhausted

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotMqDeliveryCapacityExhausted` |
| 所属服务 | `mq`，NATS、消息生产者和消费端 |
| 严重级别 | critical |
| 负责人 | 消息总线服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotMqDeliveryCapacityExhausted
  expr: |
    stream:iot_mq_remaining_bytes:min{stream_name=~"SINK_[a-z][a-z0-9-]*|NOTIFY|RULE_EXEC|INGEST_RECEIPTS|PROC_GUARD|PROC_PLAN_[0-9]+|TELEMETRY_RETRY"} <= 0
  labels:
    severity: critical
    service: mq
  annotations:
    summary: "持久交付或上行证据的字节预算已耗尽"
    description: "{{ $labels.stream_name }} 可写字节余量为 {{ $value }}。原提交点存在未处理工作，禁止删流。"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-delivery-capacity-exhausted.md"
```

## 2. 含义

持久交付或上行证据的字节预算已耗尽。初始阈值来自[领域设计](../../../design/p3-operations.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

流配置已无法接受新的完整消息，即使消费者主动暂停也必须处理。SUB 按 Limits 滚动保留，独立观察其索引缺口。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先核查 IOT 账号的 leader 与 exporter，再比对原流的创建代次、保留策略和相关消费配置。

```promql
stream:iot_mq_limit_bytes:max - stream:iot_mq_stored_bytes:max
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule.*|alarm|notify.*|processor|data.*"} | level=~"WARN|ERROR"
```

## 6. 处置

暂停受影响组或分区的新生产，核对 leader、文件系统、WAL 和待发布记录。按审批容量扩容或恢复接管。涉及 PROC_PLAN 时只让维护角色按已关闭来源块清理，禁止按流尾清空。

由平台和对应服务负责人共同限制新输入，保留消费与核对能力。恢复原身份和兼容副本，禁止删流、修改保留头或清空确认位置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至消息总线服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

相同业务键重查得到持久接管结论，原有顺序和来源代完整，容量恢复到预留安全线。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-operations.md) · [实际规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)
