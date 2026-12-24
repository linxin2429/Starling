# Runbook：IotScriptPodRestarting

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptPodRestarting` |
| 所属服务 | `script` |
| 严重级别 | critical |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptPodRestarting
  expr: |
    changes(process_start_time_seconds{job="script"}[30m]) > 1
  labels:
    severity: critical
    service: script
  annotations:
    summary: "脚本副本半小时内至少重启两次"
    description: "{{ $labels.instance }} 的进程启动时间 30 分钟内变化 {{ $value }} 次。"
    runbook_url: "docs/ops/runbooks/script/iot-script-pod-restarting.md"
```

## 2. 含义

脚本副本半小时内至少重启两次。

## 3. 影响

进程级重启会清空本地源码缓存和熔断状态，其他副本承担额外流量。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
changes(process_start_time_seconds{job="script"}[30m])
```

```promql
process_resident_memory_bytes{job="script"}
```

```promql
sum by (pool, reason) (increase(iot_script_worker_exits_total[10m]))
```

查容器上次终止原因和 OOM 事件，比较父进程内存、子进程异常退出与发布。确认该实例重启而非正常子进程轮换。

## 6. 处置

保留健康副本并为对应池增加容量，隔离重复崩溃实例。修复内存预算、探针或镜像，逐个恢复。

恢复后观察 30 分钟内进程启动时间稳定、缓存命中率恢复。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
