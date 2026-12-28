# Runbook · IotDeviceSecurityCoverageLost

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDeviceSecurityCoverageLost` |
| 所属服务 | `device`，device、connector、pki |
| 严重级别 | warning |
| 负责人 | 设备与安全服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 设备与分组 device](http://127.0.0.1:3000/d/iot-device)，UID `iot-device` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDeviceSecurityCoverageLost
  expr: |
    sum(increase(iot_device_security_windows_total{result="incomplete"}[2m])) >= 2
    and sum(increase(iot_device_security_windows_total{result="complete"}[2m])) == 0
  labels:
    severity: warning
    service: device
  annotations:
    summary: "设备安全样本连续两个分钟桶不完整"
    description: "近 2 分钟有 {{ $value | humanize }} 个不完整桶且没有完整桶。"
    runbook_url: "docs/ops/runbooks/device/iot-device-security-coverage-lost.md"
```

## 2. 含义

设备安全样本连续两个分钟桶不完整。初始阈值来自[领域设计](../../../design/p3-integration.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

缺采样的时间段不能被解释为风险解除，可能影响平台级告警的可信度。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对实际启动实例与每分钟应报清单。检查迟到、重试和各节点校时。

```promql
sum by (result) (increase(iot_connector_security_reports_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"device|connector|pki"} | level=~"WARN|ERROR"
```

## 6. 处置

核对启动实例清单、connector 队列、PKI 采样、窗口边界和时钟。优先恢复采样。未取得足够连续覆盖前，禁止用进程重启或空数据解除告警。

必要时停止基于不完整样本的自动解除。恢复时补齐覆盖证据，不能在缺失窗口写入虚构的正常样本。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至设备与安全服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

连续完整的分钟桶覆盖当前应报实例，受影响区间标明缺口，只有新鲜有效样本可以解除。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-integration.md) · [实际规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml)
