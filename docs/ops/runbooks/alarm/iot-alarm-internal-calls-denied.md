# Runbook · IotAlarmInternalCallsDenied

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotAlarmInternalCallsDenied` |
| 所属服务 | `alarm`，alarm |
| 严重级别 | warning |
| 负责人 | 告警服务负责人 |
| 值班组 | 安全值班 |
| 看板 | [IoT 平台 / 告警实例、升级与值班 alarm](http://127.0.0.1:3000/d/iot-alarm)，UID `iot-alarm` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotAlarmInternalCallsDenied
  expr: |
    sum by (caller,method) (increase(iot_alarm_internal_calls_total{result="denied"}[5m])) > 0
  labels:
    severity: warning
    service: alarm
    team: security
  annotations:
    summary: "告警内部接口拒绝了调用"
    description: "{{ $labels.caller }} 调用 {{ $labels.method }} 近 5 分钟被拒 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/alarm/iot-alarm-internal-calls-denied.md"
```

## 2. 含义

告警内部接口拒绝了调用。初始阈值来自[领域设计](../../../design/alarm.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

合法工作可能无法交接，也可能是调用身份超出许可。未知身份在指标中合并。

## 4. 严重级别与响应时限

warning 由安全值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。分别核对持久接管、实际生效、实例变更、值班路由和回证。按信号序号追查，禁止根据通知数反推实例数。

```promql
sum by (caller,method,result) (increase(iot_alarm_internal_calls_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"alarm"} | level=~"WARN|ERROR"
```

## 6. 处置

核对主动调用方、签发密钥版本、受众和白名单。对未授权调用立即隔离签发身份并留存审计。仅恢复已核准的最小范围，不延长失效令牌。

先冻结新发布。经告警负责人批准用 DisableAlarmPolicy 停用单项新判断。保留原实例查询、交接、回执和审计，已发效果单独处置。

## 7. 升级路径

立即通知安全负责人和仓库所有者，隔离异常访问并保全脱敏审计。严重故障 15 分钟未缓解升级至告警服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

合法身份的原交接成功，越权负例被拒，审计中不存在未经授权的变更。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/alarm.md) · [实际规则](../../../../deploy/observability/prometheus/rules/alarm.rules.yaml)
