# Runbook：IotScriptWorkerCrash

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptWorkerCrash` |
| 所属服务 | `script` |
| 严重级别 | warning |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptWorkerCrash
  expr: |
    sum by (pool) (increase(iot_script_worker_exits_total{reason="crash"}[10m])) > 0
  labels:
    severity: warning
    service: script
  annotations:
    summary: "脚本执行子进程异常退出"
    description: "池 {{ $labels.pool }} 近 10 分钟异常退出 {{ $value | humanize }} 次，已排除内存限制、超时和轮换。"
    runbook_url: "docs/ops/runbooks/script/iot-script-worker-crash.md"
```

## 2. 含义

脚本执行子进程异常退出。

## 3. 影响

在途批次可能失败，疑似版本会走调用方隔离流程。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (pool, reason) (increase(iot_script_worker_exits_total[10m]))
```

```promql
sum by (job, pool) (increase(iot_scriptclient_suspect_total[10m]))
```

按实例和时间找 ERROR 中截断的运行时错误首行，核对脚本版本、进程退出码和最近镜像。对照调用方疑似标记。

## 6. 处置

将崩溃副本逐个摘流，恢复兼容镜像。若固定脚本可重复触发，联系安全值班并通过调用方隔离该版本，在受限环境复现。

恢复后检查替换进程健康、槽位可用和疑似标记不再增加。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
