# Runbook · IotPkiIssuerExpiring

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/pki`，证书服务负责人 |
| 严重级别 | warning / critical |
| 路由 | 安全值班 |
| 看板 | [iot-pki](http://127.0.0.1:3000/d/iot-pki) |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-17，promtool 规则测试，尚未进行生产演练 |

## 1. 告警定义

```promql
# warning，持续 5m
min((iot_pki_issuer_expiration_timestamp_seconds > 0) and on (job, instance) (iot_leader_is_leader{election="expiry.pki"} == 1)) - time() < 120 * 86400

# critical，持续 2m
min((iot_pki_issuer_expiration_timestamp_seconds > 0) and on (job, instance) (iot_leader_is_leader{election="expiry.pki"} == 1)) - time() < 90 * 86400
```

## 2. 含义

当前中间 CA 剩余 120 天时预警，少于 90 天升级。默认签发有效期为 90 天，有效期超过 CA 截止时间会被拒绝。

## 3. 影响

首先影响长有效期申请，随后影响默认签发。CA 过期会影响依赖该链的证书验证。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。critical 在 5 分钟内确认，30 分钟内争取缓解，立即通知服务负责人。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
(min((iot_pki_issuer_expiration_timestamp_seconds > 0) and on (job, instance) (iot_leader_is_leader{election="expiry.pki"} == 1)) - time()) / 86400
```

核对巡检时间、服务器时钟、活动 CA 代次、公钥指纹和父证书的 notAfter，确认已有证书最晚的到期时间。

## 6. 处置

安排受信的中间 CA 更替，先验证新链和 KMS，再按受控流程通过 import-ca 导入并核对切换。保留旧代的验签材料和 CRL 能力。不得将根私钥挂载给服务或擅自延长有效期。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由安全值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

新代签发默认期限证书成功，客户端验证新链，旧代的吊销列表仍能获取，巡检展示新截止时间。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
