# Runbook · IotPkiApiAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/pki`，证书服务负责人 |
| 严重级别 | critical / warning |
| 路由 | 平台值班 |
| 看板 | [iot-pki](http://127.0.0.1:3000/d/iot-pki) |
| 关联 SLO | api-availability |
| 最后验证 | 2026-12-17，promtool 规则测试，尚未进行生产演练 |

## 1. 告警定义

```promql
# critical，首次满足即触发
(service:pki_api_errors:ratio_rate1h > (14.4 * 0.001)
  and service:pki_api_errors:ratio_rate5m > (14.4 * 0.001))
or
(service:pki_api_errors:ratio_rate6h > (6 * 0.001)
  and service:pki_api_errors:ratio_rate30m > (6 * 0.001))

# warning，首次满足即触发
(service:pki_api_errors:ratio_rate1d > (3 * 0.001)
  and service:pki_api_errors:ratio_rate2h > (3 * 0.001))
or
(service:pki_api_errors:ratio_rate3d > (1 * 0.001)
  and service:pki_api_errors:ratio_rate6h > (1 * 0.001))
```

## 2. 含义

外部证书接口的 30 天可用性目标为 99.9%。持续的服务端错误正在消耗签发、查询和吊销的错误预算。

## 3. 影响

影响证书管理操作。先确认吊销请求有无未决结果，避免把代生成私钥的超时当成失败后直接重发。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，30 分钟内争取缓解，立即通知服务负责人。warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
sum by (grpc_method, grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.pki.v1.DeviceCertificateService",grpc_code=~"Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded"}[5m]))
```

按方法划分影响范围。对照 apigw 的请求 ID 和 pki 的 trace 检查 IAM 鉴权、device 身份核对、主库和 KMS。确认变更时间是否与异常一致。

## 6. 处置

暂停有问题的发布或批量签发。恢复异常后端，必要时将流量切至保留当前数据库与密钥版本的健康实例。对响应丢失的代生成请求，按设备查证书，吊销无法确认交付的证书后再以新请求签发。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由平台值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

使用受控测试设备完成 CSR 签发、公开查询和吊销。检查短窗口错误率、未决请求和审计投递。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
