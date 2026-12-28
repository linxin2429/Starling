# Runbook · IotAlarmIntegrityViolation

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotAlarmIntegrityViolation` |
| 所属服务 | `alarm`，alarm |
| 严重级别 | critical |
| 负责人 | 告警服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 告警实例、升级与值班 alarm](http://127.0.0.1:3000/d/iot-alarm)，UID `iot-alarm` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotAlarmIntegrityViolation
  expr: |
    sum by (kind) (increase(iot_alarm_integrity_errors_total[5m])) > 0
  labels:
    severity: critical
    service: alarm
  annotations:
    summary: "告警序号、修订或证据校验异常"
    description: "过去 5 分钟 {{ $labels.kind }} 新增 {{ $value | humanize }} 次，暂停相关键的推进。"
    runbook_url: "docs/ops/runbooks/alarm/iot-alarm-integrity-violation.md"
```

## 2. 含义

告警序号、修订或证据校验异常。初始阈值来自[领域设计](../../../design/alarm.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

序号冲突、孤儿、时钟或摘要异常可能使实例变更与实际来源不一致。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。分别核对持久接管、实际生效、实例变更、值班路由和回证。按信号序号追查，禁止根据通知数反推实例数。

```promql
sum by (kind,result) (increase(iot_alarm_signal_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"alarm"} | level=~"WARN|ERROR"
```

## 6. 处置

冻结相关键和修订，核对原动作、发布审计、主库版本、时钟偏差及变更序号。保全两侧的脱敏摘要。未验证权威版本前禁止覆盖、清号或新建替代实例。

先冻结新发布。经告警负责人批准用 DisableAlarmPolicy 停用单项新判断。保留原实例查询、交接、回执和审计，已发效果单独处置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至告警服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

故障键已由权威来源和连续流水复核，修复审计完整，没有新增冲突。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/alarm.md) · [实际规则](../../../../deploy/observability/prometheus/rules/alarm.rules.yaml)
