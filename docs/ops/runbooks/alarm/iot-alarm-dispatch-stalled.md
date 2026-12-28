# Runbook · IotAlarmDispatchStalled

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotAlarmDispatchStalled` |
| 所属服务 | `alarm`，alarm |
| 严重级别 | critical |
| 负责人 | 告警服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 告警实例、升级与值班 alarm](http://127.0.0.1:3000/d/iot-alarm)，UID `iot-alarm` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotAlarmDispatchStalled
  expr: |
    max by (kind) (iot_alarm_pending_age_seconds{kind=~"timer|bucket"}) > 10
  for: 1m
  labels:
    severity: critical
    service: alarm
  annotations:
    summary: "告警计时或封桶没有按时推进"
    description: "{{ $labels.kind }} 最老工作已等待 {{ $value | humanizeDuration }}，连续 1m 超过 10 秒。"
    runbook_url: "docs/ops/runbooks/alarm/iot-alarm-dispatch-stalled.md"
```

## 2. 含义

告警计时或封桶没有按时推进。初始阈值来自[领域设计](../../../design/alarm.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

风暴合并、升级或延迟判断的预定时刻已过，通知可能迟到。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。分别核对持久接管、实际生效、实例变更、值班路由和回证。按信号序号追查，禁止根据通知数反推实例数。

```promql
max by (kind,instance) (iot_alarm_pending_age_seconds)
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"alarm"} | level=~"WARN|ERROR"
```

## 6. 处置

需要核对通知接管时参见[告警消费与死信](../../../design/alarm.md#102-消费与死信)和[受控补偿](../../p3-upgrade.md)。

检查 TIMERS 确认与容量、到期索引、分片租约、配额和范围复核。沿原计时键恢复对账，禁止按当前时间重建已经到期的业务阶段。

先冻结新发布。经告警负责人批准用 DisableAlarmPolicy 停用单项新判断。保留原实例查询、交接、回执和审计，已发效果单独处置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至告警服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

最老逾期不超过 10 秒。抽查桶成员和代次，确认同一阶段只有一个意图，失效计时未触发。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/alarm.md) · [实际规则](../../../../deploy/observability/prometheus/rules/alarm.rules.yaml)
