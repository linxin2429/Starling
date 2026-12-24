# Runbook：IotConnectorAuthFailureBurst

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorAuthFailureBurst` |
| 所属服务 | `connector` |
| 严重级别 | warning |
| 负责人 | 数据面 connector |
| 值班组 | 安全值班与 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorAuthFailureBurst
  expr: |
    sum(increase(iot_connector_connects_total{result="auth_failed"}[10m])) > 5000
      and sum(increase(iot_connector_connects_total{result="auth_failed"}[10m]))
        > (10 / 6) * (sum(increase(iot_connector_connects_total{result="auth_failed"}[1h] offset 10m)) or vector(0))
  labels:
    severity: warning
    service: connector
    team: security
  annotations:
    summary: "设备认证失败异常突增"
    description: "近 10 分钟失败 {{ $value | humanize }} 次，超过 5000 次且大于此前一小时折算基线的 10 倍。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-auth-failure-burst.md"
```

## 2. 含义

设备认证失败异常突增。

## 3. 影响

可能是批量凭据配置错误、时钟偏差或未授权尝试。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum(increase(iot_connector_connects_total{result="auth_failed"}[10m]))
```

```promql
sum by (instance, result) (rate(iot_connector_connects_total[5m]))
```

```promql
sum by (kind, result) (increase(iot_connector_config_reloads_total[10m]))
```

核对密钥轮换、证书有效期、时钟和 SDK 发布。通过受控接入日志检查来源集中度和目标分布，避免导出认证载荷。

## 6. 处置

立即向安全值班报告可疑来源并按授权限流或更新黑名单。合法设备配置错误时修正签名或信任链，不禁用鉴权。

恢复后验证正常设备可连接、异常来源仍被拒绝且失败率下降。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

同时通知安全值班。发现非预期调用、权限或数据变化时，隔离来源，保留访问受控的审计证据，立即按安全事件升级。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
