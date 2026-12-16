# Runbook · IotPkiOutboxLagHigh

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
max(iot_mq_outbox_lag_seconds{svc="pki"}) > 60
```

## 2. 含义

最老的待发布记录等待超过 60 秒且持续五分钟。

## 3. 影响

已写入数据库的吊销通知和证书审计延迟。通知滞后时仍应实时查询主库绑定。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
sum(iot_leader_is_leader{election="outbox.pki"})
```

确认 outbox.pki 只有一个 leader，比较待发数量、近期 JetStream PubAck 时延与 NATS 连接，查看 DOMAIN 和 AUDIT 存储余量。

## 6. 处置

恢复租约与发布权限，处理流容量不足或连接异常。常规积压交给 relay 按原 mid 自动重试。另查隔离计数，避免遗漏。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由平台值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

确认最老记录年龄低于 60 秒，待发数量收敛，抽查一次吊销的事件和对应审计已送达。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
