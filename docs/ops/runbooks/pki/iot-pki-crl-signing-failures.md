# Runbook · IotPkiCrlSigningFailures

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/pki`，证书服务负责人 |
| 严重级别 | critical |
| 路由 | 安全值班 |
| 看板 | [iot-pki](http://127.0.0.1:3000/d/iot-pki) |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-17，promtool 规则测试，尚未进行生产演练 |

## 1. 告警定义

```promql
# critical，首次满足即触发
sum(increase(iot_pki_operations_total{method="ResolveCertificateRevocationList",result="error"}[5m])) > 0
```

## 2. 含义

生成完整 CRL 的服务端操作失败。正常的未知签发者请求和调用者鉴权拒绝需单独排查。

## 3. 影响

受影响的签发者无法提供新吊销列表。connector 取不到新列表时，使用该签发者证书的新连接逐次查询 pki 主库的绑定，已建会话保留并以绑定查询复核，设备仍可上线，但 pki 的绑定查询量随新建连接数上升。绑定查询也不可用时，这些新连接会被拒绝。

KMS 故障只影响签发与 CRL 出具，持续 2 分钟时 [IotPkiSignerUnavailable](iot-pki-signer-unavailable.md) 同时触发。绑定查询与吊销仍可用，`/readyz` 不能判断 KMS 状态。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，30 分钟内争取缓解，立即通知服务负责人。

## 5. 排查步骤

先按 `grpc_code` 区分调用方超时与签发失败。对照告警的首次触发时间，在 Prometheus 查询。

```promql
sum by (grpc_code) (increase(grpc_server_handled_total{grpc_service="iot.pki.v1.InternalService",grpc_method="ResolveCertificateRevocationList"}[5m]))
```

`Canceled`、`DeadlineExceeded` 先核对 connector 的 CRL 调用时限是否为 10 秒，并检查并发调用与平台池排队。出现 `Unavailable` 时复核 `iot_pki_signer_ready`。按签发者核查最后签署的编号与 nextUpdate。检查 KMS 可解封版本、平台池、计数器事务、列表容量与审计写入。

## 6. 处置

恢复对应 KEK 和平台池权限。若接近上限，联系签发负责人执行容量方案。禁止清除吊销项、延长旧 CRL 有效期或回退编号。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由安全值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

验签新列表，确认本次编号大于已接受的最高编号，尚在有效期内且包含近期已提交的吊销。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
