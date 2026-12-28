# Runbook · IotInfraTempoLiveTracesExceeded

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraTempoLiveTracesExceeded` |
| 所属服务 | `infra`，Tempo |
| 严重级别 | warning |
| 负责人 | 平台基础设施服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，开发栈观测到超限，promtool 合成序列验证通过 |

## 1. 告警定义

```yaml
- alert: IotInfraTempoLiveTracesExceeded
  expr: |
    sum(increase(tempo_discarded_spans_total{reason="live_traces_exceeded"}[5m])) > 0
  labels:
    severity: warning
    service: infra
  annotations:
    summary: "Tempo 活跃追踪达到上限并丢弃 span"
    description: "5 分钟内因活跃追踪名额耗尽丢弃约 {{ $value | humanize }} 个 span。核对采样、窗口与内存余量。"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-tempo-live-traces-exceeded.md"
```

## 2. 含义

5 分钟内观测到因活跃追踪达到限额而丢失的 span。Tempo 的就绪检查、Collector 导出队列可能都正常。计数器在第一次拒收时才出现的实例可能缺少基准样本，需要同时检查活跃数和组件日志。所有看板与告警都聚合掉租户维度。

## 3. 影响

已有业务指标和日志可能指向不完整的追踪。追踪缺失无法单独证明业务失败。用原 MID 与授权业务记录核对结果，禁止据此重放设备动作或通知。

## 4. 严重级别与响应时限

30 分钟内确认，目标 4 小时内缓解。若生产故障已无法按租户和链路定位，立即升级到平台值班负责人。

## 5. 排查步骤

1. 本地确认 Prometheus 的 `up{job="tempo"}` 为 1，其他环境以真实服务发现标签为准。无样本时先修抓取。
2. 在相同的时间窗口比较以下查询。第一项取所有计数序列的最大值，第二项取全部丢弃增量。多实例部署时核对分片负载与实例配置。
3. 检查采样比例、Collector 发送队列、批次等待时间、Tempo 空闲追踪完成间隔、进程内存和磁盘余量。核实故障起点是否与发布、全量调试或后台任务增多同时发生。

```promql
max(tempo_ingester_live_traces)
sum(increase(tempo_discarded_spans_total{reason="live_traces_exceeded"}[5m]))
sum(rate(tempo_distributor_spans_received_total[5m]))
```

## 6. 处置

- 本地开发栈核对 [Tempo 配置](../../../../deploy/observability/tempo/tempo.yaml)。全量采样时，`max_traces_per_user` 为 50,000，`trace_idle_period` 为 5 秒，`flush_check_period` 为 2 秒。使用同版 Tempo 校验配置后，只更新对应项目的 Tempo 服务，保留 WAL 和历史块。
- 生产先结束临时全量调试，按既定策略保留故障和关键请求。评估采样量、单条追踪占用、并发、分片热点和内存预算，确认余量后再变更限额或扩容。完成窗口过短时核查迟到 span 和查询合并。不得取消限额。
- 变更引起内存压力、查询变慢或新的拒收时，回滚最近一次配额或缓冲窗口变更，保留原故障时间段和丢弃计数。

## 7. 升级路径

同步平台基础设施与受影响服务负责人。提供脱敏后的时间窗、发布版本、活跃追踪峰值、丢弃增量与资源水位。不得共享原始载荷、认证材料或完整链路导出。

## 8. 事后

确认抓取持续正常，至少观察 30 分钟且无新的超限丢弃，随后对新的受控追踪复验指标、日志和追踪跳转。已丢失的 span 无法靠修改配置恢复。记录缺失时间段与受影响的验收结论。

## 9. 相关链接

- [监控部署与业务链路验证](../../../../deploy/observability/README.md#验证)
- [基础设施告警规则](../../../../deploy/observability/prometheus/rules/infra.rules.yaml)
- [Collector 导出失败](iot-infra-otel-export-failing.md)
