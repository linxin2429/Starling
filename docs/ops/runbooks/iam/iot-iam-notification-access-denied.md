# Runbook · IotIamNotificationAccessDenied

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamNotificationAccessDenied` |
| 所属服务 | `iam`，iam |
| 严重级别 | critical |
| 负责人 | 身份与权限服务负责人 |
| 值班组 | 安全值班 |
| 看板 | [IoT 平台 / 身份与访问 iam](http://127.0.0.1:3000/d/iot-iam)，UID `iot-iam` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotIamNotificationAccessDenied
  expr: |
    sum(increase(iot_iam_notification_resolutions_total{result="denied"}[5m])) > 0
  labels:
    severity: critical
    service: iam
    team: security
  annotations:
    summary: "通知解析接口拒绝了调用"
    description: "近 5 分钟出现 {{ $value | humanize }} 次解析越权，立即核查来源服务。"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-notification-access-denied.md"
```

## 2. 含义

通知解析接口拒绝了调用。初始阈值来自[领域设计](../../../design/p3-integration.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

异常身份可能尝试读取受限通知信息。身份不匹配也会中断合法通知的解析。

## 4. 严重级别与响应时限

critical 由安全值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。确认来源身份、受众与主库读取。失败期间不允许默认全范围授权。

```promql
sum by (result) (increase(iot_iam_notification_resolutions_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"iam"} | level=~"WARN|ERROR"
```

## 6. 处置

隔离异常身份，核对服务受众、签发密钥、访问白名单和最近部署。通过审计核实是否曾返回敏感材料，若有暴露立即撤销相关权限并轮换。

必要时撤销异常身份或限制具体调用方。恢复沿用批准的最小权限，先复验撤权负例。

## 7. 升级路径

立即通知安全负责人和仓库所有者，隔离异常访问并保全脱敏审计。严重故障 15 分钟未缓解升级至身份与权限服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

授权服务只能解析允许范围内的对象。负例仍被拒，未授权调用没有取得任何材料。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-integration.md) · [实际规则](../../../../deploy/observability/prometheus/rules/iam.rules.yaml)
