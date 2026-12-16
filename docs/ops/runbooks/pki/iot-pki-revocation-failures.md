# Runbook · IotPkiRevocationFailures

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
sum(increase(iot_pki_operations_total{method="RevokeDeviceCertificate",result="error"}[5m])) > 0
```

## 2. 含义

吊销 RPC 出现非预期的服务端失败。已拒绝的无权限请求和正常的版本冲突不触发本告警。

## 3. 影响

若写入未提交，证书可能仍有效。已提交却未收到响应时，必须以权威查询为准。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，30 分钟内争取缓解，立即通知服务负责人。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
sum by (result) (increase(iot_pki_operations_total{method="RevokeDeviceCertificate"}[5m]))
```

用请求 ID 核对网关与服务追踪。经授权查询证书状态和 etag，检查数据库提交、行锁、审计与 outbox 写入。

## 6. 处置

对可疑设备先启动停用与接入隔离流程。修复主库等根因后，对未确定结果的请求保留原始参数和 request_id 复核，冲突时读取当前状态再决定。禁止直接更新证书表。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由安全值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

确认目标指纹不能再解析，取得并验签新 CRL，对照吊销序列号和对应审计事件。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
