# Runbook：IotInfraOtelExportFailing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraOtelExportFailing`（与 `deploy/observability/prometheus/rules/infra.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | 本地全栈基础设施（`deploy/compose`） |
| 严重级别 | warning |
| 负责人 | 平台基础设施组 |
| 值班组 | 本地开发环境不设值班，由使用者处理 |
| 看板 | Grafana「IoT 平台 / 基础设施」（UID `iot-infra`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-11-08（0006 冒烟验证中确认规则已加载） |

## 1. 告警定义

```yaml
- alert: IotInfraOtelExportFailing
  expr: |
    sum by (exporter) (
      rate({__name__=~"otelcol_exporter_send_failed_(spans|log_records|metric_points)(_total)?"}[5m])
    ) > 0
  for: 10m
  labels:
    severity: warning
    service: infra
  annotations:
    summary: "OTel Collector 导出持续失败"
    description: "导出器 {{ $labels.exporter }} 最近 10 分钟持续导出失败，速率 {{ $value }}/s"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-otel-export-failing.md"
```

## 2. 含义

- 触发条件：OTel Collector 任一导出器（Tempo、Loki、Prometheus）最近 10 分钟持续导出失败。
- 阈值依据：导出器自带重试与发送队列，短暂失败会自动恢复；持续 10 分钟说明后端不可用或拒收。
- 常见原因：Tempo / Loki / Prometheus 容器不可用、Loki 拒收过旧或过大的日志（`reject_old_samples`）、Prometheus 拒收乱序样本。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 无（平台运行日志与追踪只供运维） | — |
| 设备 | 无 | — |
| 数据 | 发送队列满后丢弃追踪 / 日志 / 指标，排障数据缺失 | `otelcol_exporter_queue_size` |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

本地开发环境不承诺响应时限；生产环境的同类告警按 [runbook 模板](../../../templates/runbook.md) 第 4 节的默认时限执行。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"容器是否 healthy"}
  B -->|否| C["查看容器日志<br/>make logs S=服务名"]
  B -->|是| D["查看指标与看板<br/>iot-infra"]
  C --> E["修复后 make up 恢复"]
  D --> F["按第 6 节处置"]
  E --> G["make smoke 回归"]
  F --> G
```

1. **确认范围**：执行 `make ps`，确认相关容器状态；在 Alertmanager（`http://127.0.0.1:9093`）或 Mailpit（`http://127.0.0.1:8025`）查看同时段的其他告警。
2. **指标定位**：

   ```promql
   sum by (exporter) (rate({__name__=~"otelcol_exporter_send_failed_(spans|log_records|metric_points)(_total)?"}[5m]))
   sum by (exporter) ({__name__=~"otelcol_exporter_queue_size"})
   ```

3. **日志定位**（Loki）：

   ```logql
   {service_name="otel-collector"} | json | level="error"
   ```

4. **检查容器与组件**：

   ```bash
   make logs S=otel-collector
   make ps
   # 后端就绪状态
   curl -s http://127.0.0.1:3100/ready; curl -s http://127.0.0.1:3200/ready; curl -s http://127.0.0.1:9090/-/ready
   ```

以上命令中的端口为 `.env.example` 的默认值，修改过端口时以 `deploy/compose/.env` 为准。

## 6. 处置

### 6.1 缓解

- 后端不可用：恢复对应容器（`make up`），导出器会自动重试并发送队列中的数据。
- 数据被拒收：根据 Collector 日志中的错误调整 `deploy/observability/loki/loki.yaml` 的 limits 或修正发送方的时间戳。

即使导出队列正常，也要检查 Tempo 是否因活跃追踪达到上限而丢弃 span。参见 [IotInfraTempoLiveTracesExceeded](iot-infra-tempo-live-traces-exceeded.md)。

### 6.2 修复

- 配置类问题按正常流程修复：新建改动记录 → 修改 `deploy/**` → `make up && make smoke` → 提交。

### 6.3 回滚

- 回退 `deploy/**` 中引起问题的配置提交后执行 `make up`；本地数据可用 `make clean-data CONFIRM=1` 清空后重建。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 环境使用者 | 告警触发 | 当日 |
| 2 | 平台基础设施组 | 按本 runbook 无法恢复 | 下一个工作日 |

## 8. 事后

- 记录现象与处置，必要时补充本 runbook 的排查步骤与查询。
- 误报或噪声告警：调整规则（阈值、`for`、抑制关系），并在改动记录中说明。

## 9. 相关链接

- 本地环境说明：[docs/ops/local-environment.md](../../local-environment.md)
- 告警规则文件：`deploy/observability/prometheus/rules/infra.rules.yaml`
- [可观测性规范](../../../standards/observability.md)
