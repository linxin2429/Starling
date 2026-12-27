# Runbook：IotPushJWKSStale

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushJWKSStale` |
| 所属服务 | `push` |
| 严重级别 | warning |
| 负责人 | 数据面 push |
| 值班组 | 数据面 push |
| 看板 | 实时订阅 push（`iot-push`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotPushJWKSStale
  expr: |
    time() - max by (instance) (iot_authn_jwks_last_success_timestamp_seconds{service="push"}) > 3600
  for: 5m
  labels:
    severity: warning
    service: push
  annotations:
    summary: "push 的 IAM 公钥超过一小时未刷新"
    description: "{{ $labels.instance }} 上次成功刷新距今 {{ $value | humanizeDuration }}，状态持续 5 分钟。"
    runbook_url: "docs/ops/runbooks/push/iot-push-jwks-stale.md"
```

## 2. 含义

push 的 IAM 公钥超过一小时未刷新。

## 3. 影响

轮换后的新令牌可能无法验证。已有会话直到续签或到期时也可能受影响。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-push` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
time() - max by (instance) (iot_authn_jwks_last_success_timestamp_seconds{service="push"})
```

```promql
sum by (instance, result) (increase(iot_authn_jwks_fetches_total{service="push"}[10m]))
```

比较 apigw 和 push 刷新结果，核对 iam JWKS 可达性、证书信任链、DNS、时钟和签名密钥轮换时序。

## 6. 处置

恢复 JWKS 拉取路径和正确的信任配置。避免在公钥未传播时淘汰仍有效的签名密钥，禁止关闭签名验证。

恢复后确认全部实例成功时间更新且新令牌握手成功。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml) · [服务设计](../../../design/push.md) · [可观测性规范](../../../standards/observability.md)
