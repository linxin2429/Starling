# Runbook · IotPkiRootExpiring

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/pki`，证书服务负责人 |
| 严重级别 | warning / critical |
| 路由 | 安全值班 |
| 看板 | [iot-pki](http://127.0.0.1:3000/d/iot-pki) |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 规则测试，尚未进行生产演练 |

## 1. 告警定义

```promql
# warning，持续 5m
min((iot_pki_root_expiration_timestamp_seconds > 0) and on (job, instance) (iot_leader_is_leader{election="expiry.pki"} == 1)) - time() < 120 * 86400

# critical，持续 2m
min((iot_pki_root_expiration_timestamp_seconds > 0) and on (job, instance) (iot_leader_is_leader{election="expiry.pki"} == 1)) - time() < 90 * 86400
```

## 2. 含义

当前签发链的根证书剩余不足 120 天时预警，少于 90 天升级。换根还要给设备和网关留出信任锚分发时间。

## 3. 影响

未取得新信任锚的设备可能在更换服务端证书后无法握手。签发链受父证书有效期限制，需同时核对旧链能否维持已承诺的签发和吊销服务。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。critical 在 5 分钟内确认，30 分钟内争取缓解，立即通知服务负责人。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
(min((iot_pki_root_expiration_timestamp_seconds > 0) and on (job, instance) (iot_leader_is_leader{election="expiry.pki"} == 1)) - time()) / 86400
```

核对持有巡检租约的实例、最近巡检时间和服务器时钟。核对离线保管的根公钥指纹及 notAfter，列出依赖该链的网关、设备、信任库和离线设备覆盖范围。

## 6. 处置

启动批准的离线换根流程。安全值班双人核对新根公钥指纹，先向目标设备与服务分发新旧信任锚，分批验证两条链。仅在覆盖范围和回退条件已确认时切换签发链，核对设备握手、绑定及 CRL。保留旧链的验证和吊销能力，根私钥始终离线。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由安全值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

新旧设备及网关验证目标链，旧代的吊销列表仍可获取，巡检展示核准的根证书截止时间。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
