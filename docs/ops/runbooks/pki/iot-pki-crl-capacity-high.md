# Runbook · IotPkiCrlCapacityHigh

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
max(iot_pki_crl_max_entries and on (job, instance) (iot_leader_is_leader{election="expiry.pki"} == 1)) >= 40000
```

## 2. 含义

单个仍有效的中间 CA 已有至少 40000 条吊销项。每份完整列表的上限为 50000。

## 3. 影响

超过硬上限后服务拒绝生成该签发者的 CRL，影响该签发者下的全部租户：新连接逐次查询 pki 主库的绑定，已建会话以绑定查询复核，pki 的绑定查询量持续偏高，绑定查询也不可用时拒绝新连接。切换新签发者不能消除旧代的容量压力。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
max(iot_pki_crl_max_entries and on (job, instance) (iot_leader_is_leader{election="expiry.pki"} == 1))
```

核查最近一次成功巡检、增长斜率、批量吊销变更和客户端接收列表的大小限制，评估距上限的时间。

## 6. 处置

提前与接入、PKI 团队安排容量评估，验证更大列表的签署耗时、传输限制和兼容性后按评审方案扩容。将新签发切到经过验证的 CA。禁止删除合法吊销记录。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由平台值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

核对各有效代 CRL 编号、验签结果与容量余量，确认剩余空间能覆盖处置窗口内的增长。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
