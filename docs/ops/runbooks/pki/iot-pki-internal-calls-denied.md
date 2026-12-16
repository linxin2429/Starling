# Runbook · IotPkiInternalCallsDenied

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
# warning，首次满足即触发
sum(increase(iot_pki_internal_calls_total{result="denied"}[10m])) > 0
```

## 2. 含义

十分钟内内部证书接口出现授权拒绝。服务调用方经过身份识别后仍需按方法授权。

## 3. 影响

正常 connector 可能无法查询绑定或获取 CRL。未知来源可能代表部署错误或不合规调用。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

对照告警的首次触发时间，在 Prometheus 查询。

```promql
sum by (caller, method) (increase(iot_pki_internal_calls_total{result="denied"}[10m]))
```

在审计与脱敏日志核对调用方法、来源和变更窗口。unknown 是受控的聚合标签。本地负权限 e2e 会产生一次预期拒绝，必须对齐测试时间。

## 6. 处置

修复 connector 令牌签发方、受众与公钥配置。仅准许 connector 使用绑定与 CRL 两个权限。未知调用立即交安全值班核查，不授予临时宽权限。

执行涉及发布和证书状态的变更前，遵守[回滚约束](README.md#发布与回滚)。

## 7. 升级路径

由安全值班根据[值班流程](README.md#响应与升级)通知证书服务负责人。疑似越权、密钥泄露或无法确认吊销时立即升级为安全事件。

## 8. 事后

真实 connector 请求成功，未受权来源仍被拒绝，十分钟内无新增非预期拒绝。持续观察 30 分钟，记录影响、时间线和复发预防措施，确认恢复后再关闭告警。

## 9. 相关链接

[设计与容量](../../../design/pki.md) · [规则](../../../../deploy/observability/prometheus/rules/pki.rules.yaml) · [本地环境](../../local-environment.md) · [安全策略](../../../../SECURITY.md)
