# Runbook · IotAlarmDeliveryUnconfirmed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotAlarmDeliveryUnconfirmed` |
| 所属服务 | `alarm`，alarm |
| 严重级别 | warning |
| 负责人 | 告警服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 告警实例、升级与值班 alarm](http://127.0.0.1:3000/d/iot-alarm)，UID `iot-alarm` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotAlarmDeliveryUnconfirmed
  expr: |
    max by (kind) (iot_alarm_pending_age_seconds{kind=~"receipt"}) > 900
  for: 5m
  labels:
    severity: warning
    service: alarm
  annotations:
    summary: "告警通知长时间缺少可核实结论"
    description: "{{ $labels.kind }} 最老工作已等待 {{ $value | humanizeDuration }}，连续 5m 超过 900 秒。"
    runbook_url: "docs/ops/runbooks/alarm/iot-alarm-delivery-unconfirmed.md"
```

## 2. 含义

告警通知长时间缺少可核实结论。初始阈值来自[领域设计](../../../design/alarm.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

告警侧不能确认值班通知结果。受理、实际送达和用户阅读是不同事实。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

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

先查原 outbox、notify 的接管记录与最终修订，再核对提供方原尝试的查询结果。冻结不明尝试的自动补发，必要时通过独立值班渠道升级。

先冻结新发布。经告警负责人批准用 DisableAlarmPolicy 停用单项新判断。保留原实例查询、交接、回执和审计，已发效果单独处置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至告警服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

每条旧通知有可复核结果或已登记未知，超过时限的未核实队列消退，原动作没有重复写出。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/alarm.md) · [实际规则](../../../../deploy/observability/prometheus/rules/alarm.rules.yaml)
