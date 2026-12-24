# Runbook：IotScriptWorkerStartFailing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptWorkerStartFailing` |
| 所属服务 | `script` |
| 严重级别 | warning |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptWorkerStartFailing
  expr: |
    sum by (pool) (increase(iot_script_worker_start_failures_total[2m])) > 0
  for: 5m
  labels:
    severity: warning
    service: script
  annotations:
    summary: "脚本执行子进程持续启动失败"
    description: "池 {{ $labels.pool }} 近 2 分钟启动失败 {{ $value | humanize }} 次，失败信号已持续 5 分钟。"
    runbook_url: "docs/ops/runbooks/script/iot-script-worker-start-failing.md"
```

## 2. 含义

脚本执行子进程持续启动失败。

## 3. 影响

可用执行槽位减少，副本连续失败三次会退出就绪。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (pool, instance) (increase(iot_script_worker_start_failures_total[2m]))
```

```promql
iot_script_worker_busy / (iot_script_worker_slots > 0)
```

核对 READY 握手超时、二进制版本、文件执行权限、容器内存与进程数限制，分别检查两池健康端点。

## 6. 处置

恢复匹配的父子进程镜像和资源限制，保留安全沙箱。等待后台退避重试成功后再恢复流量。

恢复后逐实例核对就绪返回成功和执行槽位恢复。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
