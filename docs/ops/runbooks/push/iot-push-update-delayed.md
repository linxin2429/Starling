# Runbook · IotPushUpdateDelayed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushUpdateDelayed` |
| 所属服务 | `push`，push 与原事实服务 |
| 严重级别 | warning |
| 负责人 | 实时提示服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 实时订阅 push](http://127.0.0.1:3000/d/iot-push)，UID `iot-push` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotPushUpdateDelayed
  expr: |
    histogram_quantile(0.99, sum by (kind,le) (rate(iot_push_p3_update_age_seconds_bucket[5m]))) > 5
  labels:
    severity: warning
    service: push
  annotations:
    summary: "业务实时提示写出延迟偏高"
    description: "{{ $labels.kind }} 从提示到写出的 5 分钟 P99 为 {{ $value | humanizeDuration }}，超过 5 秒。"
    runbook_url: "docs/ops/runbooks/push/iot-push-update-delayed.md"
```

## 2. 含义

业务实时提示写出延迟偏高。初始阈值来自[领域设计](../../../design/p3-integration.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

实时界面可能落后于实际状态。服务端写出不保证客户端已经收帧。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。按业务种类检查源事实、core 提示、会话授权和实际写出。以授权用户的回读结果为准。

```promql
sum by (kind) (rate(iot_push_p3_update_age_seconds_count[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"push|alarm|notify.*"} | level=~"WARN|ERROR"
```

## 6. 处置

分类型对比源服务提交、core 发布、授权刷新、连接队列与慢消费者。先按受权查询读取原事实。通过授权探针另测实际收帧，避免给断开的连接重新发送敏感内容。

收紧影响连接的发送，保持权限失效链和回读接口。只在旧会话已失效后允许重新订阅。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至实时提示服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

服务端 P99 回到 5 秒内，授权客户端按原版本读到最新事实，越权会话没有收到提示。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-integration.md) · [实际规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml)
