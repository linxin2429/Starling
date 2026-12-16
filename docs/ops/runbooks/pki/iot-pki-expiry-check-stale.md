# Runbook · IotPkiExpiryCheckStale

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/pki`，证书服务负责人 |
| 严重级别 | warning |
| 路由 | 平台值班 |
| 看板 | [iot-pki](http://127.0.0.1:3000/d/iot-pki) |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-17，promtool 规则测试，尚未进行生产演练 |

## 1. 告警定义

```promql
# warning，持续 5m
(time() - max(iot_pki_expiry_check_timestamp_seconds) > 1800) or (absent(iot_pki_expiry_check_timestamp_seconds) and on() max(up{job="pki"}) == 1)
```

## 2. 含义

两个默认巡检周期后仍未成功刷新，或者在线实例缺少该指标。首次部署的零值表示巡检还没有成功。

## 3. 影响

到期量和容量监控可能过时。该告警本身无法判断在线签发和绑定核验是否可用。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
sum(iot_leader_is_leader{election="expiry.pki"})
```

先查是否恰好有一个巡检 leader，再查 NATS KV 权限、平台库事务和审计。核对自定义 expiry_interval 与告警阈值。

## 6. 处置

恢复租约读取、更新和 watch 权限，修复平台池连接、查询超时或权限问题。若调整巡检周期，同步更新阈值和测试。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由平台值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

确认巡检成功时间戳更新，IAM 收到 expiry_checked 审计，随后一个周期内到期统计继续刷新。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
