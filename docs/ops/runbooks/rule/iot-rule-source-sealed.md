# Runbook · IotRuleSourceSealed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleSourceSealed` |
| 所属服务 | `rule-eval` |
| 严重级别 | critical |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule`，面板「已封存的来源」 |
| 关联 SLO | 无 |
| 最后验证 | 2027-01-01，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleSourceSealed
  expr: |
    max by (stream,durable) (iot_rule_source_sealed) > 0
  for: 1m
  labels:
    severity: critical
    service: rule
  annotations:
    summary: "规则来源已封存并停止处理"
    description: "{{ $labels.durable }} 在 {{ $labels.stream }} 上的进度与现有流不符，已停止领取和登记，不会自动恢复。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-source-sealed.md"
```

## 2. 含义

规则服务登记的进度不能再用于现有的流，为避免误判而停止处理。原因有两种：

- `STREAM_REPLACED`：流的创建时间与登记的不同。流被删除后重建，或服务连到了另一套 NATS。
- `UNLOCATED_LOSS`：NATS 报告丢失了消息，但说不出是哪些。

指标只在封存期间有序列，解除封存后消失。

## 3. 影响

| 流 | 影响 |
|---|---|
| `EVENTS_{p}` | 该分区全部租户的规则不再触发，消息留在流中，超过保留期后丢失 |
| `TELEMETRY_{p}` | 该分区来自遥测日志的上报不再参与规则判断 |
| `DOMAIN`、`TIMERS` | 对应消费者处理的告警回流、通知回执、授权失效或定时器停止推进 |

## 4. 严重级别与响应时限

critical。5 分钟内确认，目标 30 分钟内查明原因。

## 5. 排查步骤

1. 先核对 NATS 地址、凭据和环境。最近改过配置或发布过版本时，连到另一套 NATS 是最可能的原因。
2. 比较登记的流与现有流的创建时间。用只读账号 `rule_ro` 连接 `iot_rule`。来源进度属于平台保留租户，查询前必须先设置租户，否则报 `unrecognized configuration parameter "app.tenant_id"`。

   ```sql
   BEGIN READ ONLY;
   SELECT set_config('app.tenant_id', '00000000-0000-7000-8000-000000000001', true);
   SELECT stream_name, durable, stream_since, checked_at, completed, tail_seq, gap_reason
   FROM rule_source_progress WHERE gap_reason IN ('STREAM_REPLACED', 'UNLOCATED_LOSS');
   ROLLBACK;
   ```

   ```bash
   nats stream info EVENTS_3 --json | jq '{created, state}'
   ```

3. 确认是流重建时，在 NATS 审计与变更记录中查找同一时段的 `STREAM.DELETE`、`STREAM.CREATE` 和恢复操作。

## 6. 处置

- **连错了 NATS**：恢复正确的配置，并逐个核对其他服务的 NATS 地址。登记的位置仍然有效，但封存不会自动解除，联络规则服务负责人。
- **流确实已重建**：停止可能再次重建流的操作，保留现有流与数据库，联络规则服务负责人。

目前没有解除封存的工具，进展见[未解决的问题](../../../open-issues.md)。不要手工修改或删除 `rule_source_progress`：清空登记后，重建之前的上报会被当成没有上报，造成误报。

## 7. 升级路径

立即联络规则服务负责人和 NATS 值班。`EVENTS_{p}` 封存时同时通知架构负责人，并告知受影响的租户规则已停止触发。

## 8. 事后

记录流的新旧创建时间、封存时段、受影响的分区和重建原因。核对该时段内应触发而没有触发的规则。

## 9. 相关链接

[服务值班入口](README.md) · [缺口与恢复](../../../design/rule.md#105-来源缺口与恢复) · [更换来源代](../../telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
