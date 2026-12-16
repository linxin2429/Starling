# Runbook · IotPkiBindingAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/pki`，证书服务负责人 |
| 严重级别 | critical / warning |
| 路由 | 平台值班 |
| 看板 | [iot-pki](http://127.0.0.1:3000/d/iot-pki) |
| 关联 SLO | binding-availability |
| 最后验证 | 2026-12-17，promtool 规则测试，尚未进行生产演练 |

## 1. 告警定义

```promql
# critical，首次满足即触发
(service:pki_binding_errors:ratio_rate1h > (14.4 * 0.0005)
  and service:pki_binding_errors:ratio_rate5m > (14.4 * 0.0005))
or
(service:pki_binding_errors:ratio_rate6h > (6 * 0.0005)
  and service:pki_binding_errors:ratio_rate30m > (6 * 0.0005))

# warning，首次满足即触发
(service:pki_binding_errors:ratio_rate1d > (3 * 0.0005)
  and service:pki_binding_errors:ratio_rate2h > (3 * 0.0005))
or
(service:pki_binding_errors:ratio_rate3d > (1 * 0.0005)
  and service:pki_binding_errors:ratio_rate6h > (1 * 0.0005))
```

## 2. 含义

指纹核验的 30 天可用性目标为 99.95%。只计算内部 ResolveCertificateBinding 的服务端错误，查无绑定的业务拒绝不消耗错误预算。

## 3. 影响

依赖指纹核验的新连接可能无法建立。按方法确认是否只影响绑定查询，已有连接的处置由接入侧负责。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，30 分钟内争取缓解，立即通知服务负责人。warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
sum by (grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.pki.v1.InternalService",grpc_method="ResolveCertificateBinding"}[5m]))
```

比较 connector 认证与授权结果、pki 主池等待和证书查询时延。区分 PermissionDenied、NotFound 与 Unavailable。排查连接池饱和和租约变化。

## 6. 处置

恢复主库连接、服务身份或回退有问题的版本。未核实绑定时保持拒绝，禁止改用设备名称兜底或放宽证书校验。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由平台值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

用 connector 身份确认有效指纹返回原设备 ID，已吊销指纹和错租户均返回查无证书。复查短窗口预算。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
