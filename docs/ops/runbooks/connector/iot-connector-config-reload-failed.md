# Runbook：IotConnectorConfigReloadFailed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorConfigReloadFailed` |
| 所属服务 | `connector` |
| 严重级别 | warning |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorConfigReloadFailed
  expr: |
    sum by (instance, kind) (increase(iot_connector_config_reloads_total{result="failed"}[10m])) > 0
  labels:
    severity: warning
    service: connector
  annotations:
    summary: "接入节点热更新失败"
    description: "{{ $labels.instance }} 的 {{ $labels.kind }} 在 10 分钟内更新失败 {{ $value | humanize }} 次，旧配置仍在使用。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-config-reload-failed.md"
```

## 2. 含义

接入节点热更新失败。

## 3. 影响

TLS 证书、客户端 CA 或黑名单可能未按预期生效，节点之间配置可能不一致。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance, kind, result) (increase(iot_connector_config_reloads_total[10m]))
```

核对各节点加载时间和错误原因。检查挂载文件权限、证书链与有效期、私钥匹配性和黑名单解析结果，避免输出私钥。

## 6. 处置

恢复上一个有效文件，修正配置后原子替换挂载内容，逐节点验证热加载。涉及吊销或黑名单紧急变更时先隔离未生效节点。

恢复后核验所有节点新配置生效，并分别验证受信连接与受限来源。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
