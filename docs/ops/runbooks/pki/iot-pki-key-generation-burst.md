# Runbook · IotPkiKeyGenerationBurst

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/pki`，证书服务负责人 |
| 严重级别 | warning |
| 路由 | 安全值班 |
| 看板 | [iot-pki](http://127.0.0.1:3000/d/iot-pki) |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-17，promtool 规则测试，尚未进行生产演练 |

## 1. 告警定义

```promql
# warning，持续 1m
sum(increase(iot_pki_operations_total{method="GenerateDeviceCertificate",result="ok"}[5m])) > 50
```

## 2. 含义

平台在五分钟内成功代生成超过 50 次并持续一分钟。该阈值用于发现异常私钥交付，需结合批量作业节奏复核。

## 3. 影响

可能涉及凭据滥发。一次成功调用对应一次私钥交付，私钥无法从服务取回。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
sum by (result) (increase(iot_pki_operations_total{method="GenerateDeviceCertificate"}[5m]))
```

比对设备接入计划和 IAM 中的 generated 审计。按租户、操作主体、证书 ID、签发时间限定范围。禁止导出私钥、请求体或密封材料。

## 6. 处置

暂停异常操作主体的签发权限和自动化重试。安全负责人确认后，对未授权交付的证书逐个吊销并验证失效。需要替换时优先由设备产生 CSR。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由安全值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

确认未授权主体不可再代生成，核对证书状态、CRL 与审计记录，记录实际签发量和阈值调整依据。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
