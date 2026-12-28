# Runbook · IotAlarmNoOnCall

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotAlarmNoOnCall` |
| 所属服务 | `alarm`，alarm |
| 严重级别 | warning |
| 负责人 | 告警服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 告警实例、升级与值班 alarm](http://127.0.0.1:3000/d/iot-alarm)，UID `iot-alarm` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotAlarmNoOnCall
  expr: |
    sum(increase(iot_alarm_notification_total{reason="no_on_call"}[5m])) > 0
  labels:
    severity: warning
    service: alarm
  annotations:
    summary: "告警路由未找到当班人员"
    description: "过去 5 分钟有 {{ $value | humanize }} 次通知未找到当班人员。"
    runbook_url: "docs/ops/runbooks/alarm/iot-alarm-no-on-call.md"
```

## 2. 含义

告警路由未找到当班人员。初始阈值来自[领域设计](../../../design/alarm.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

相关告警在该班次缺少有效收件人，实例本身仍可能已创建。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。分别核对持久接管、实际生效、实例变更、值班路由和回证。按信号序号追查，禁止根据通知数反推实例数。

```promql
sum by (state,reason) (increase(iot_alarm_notification_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"alarm"} | level=~"WARN|ERROR"
```

## 6. 处置

按原业务时刻核实班表、时区版本、跨日边界及替班记录。由值班管理员补齐未来班次，当前事故按独立升级链路联系负责人，避免回写历史班表掩盖缺岗。

先冻结新发布。经告警负责人批准用 DisableAlarmPolicy 停用单项新判断。保留原实例查询、交接、回执和审计，已发效果单独处置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至告警服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

班表覆盖当前及下个班次，边界时刻能解析到有效人员。原缺岗仍可审计。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/alarm.md) · [实际规则](../../../../deploy/observability/prometheus/rules/alarm.rules.yaml)
