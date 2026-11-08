# Runbook：IotInfraTargetDown

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraTargetDown`（与 `deploy/observability/prometheus/rules/infra.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | 本地全栈基础设施（`deploy/compose`） |
| 严重级别 | warning |
| 负责人 | 平台基础设施组 |
| 值班组 | 本地开发环境不设值班，由使用者处理 |
| 看板 | Grafana「IoT 平台 / 基础设施」（UID `iot-infra`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-11-08（0006 冒烟验证中确认规则已加载） |

## 1. 告警定义

```yaml
- alert: IotInfraTargetDown
  expr: up == 0
  for: 2m
  labels:
    severity: warning
    service: infra
  annotations:
    summary: "抓取目标不可达"
    description: "{{ $labels.job }} 的抓取目标 {{ $labels.instance }} 已连续 2 分钟不可达"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-target-down.md"
```

## 2. 含义

- 触发条件：任一 Prometheus 抓取目标（组件自身或 exporter）连续 2 分钟 `up == 0`。
- 阈值依据：本地环境组件重启通常在 1 分钟内完成，2 分钟可过滤重启抖动。
- 常见原因：容器退出或反复重启、healthcheck 正常但指标端口未监听、exporter 无法连接被监控组件、端口或服务名配置错误。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 本地环境无租户影响 | — |
| 设备 | 无直接影响 | — |
| 数据 | 该目标的指标缺失，相关看板与告警失效 | Prometheus Targets 页面 |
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
   # 离线的抓取目标
   up == 0

   # 最近 30 分钟各目标的在线率
   avg_over_time(up[30m])
   ```

3. **日志定位**（Loki）：

   ```logql
   {service_name="<compose 服务名>"} |= "error"
   ```

4. **检查容器与组件**：

   ```bash
   # 容器状态与重启次数
   make ps
   docker inspect --format '{{.Name}} {{.State.Status}} restarts={{.RestartCount}}' $(docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile observability ps -aq)

   # 查看对应服务的日志（S 为 compose 服务名）
   make logs S=<compose 服务名>

   # 在 Prometheus 容器内直接访问目标的指标端点
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec prometheus wget -qO- http://<目标地址>/metrics | head
   ```

以上命令中的端口为 `.env.example` 的默认值，修改过端口时以 `deploy/compose/.env` 为准。

## 6. 处置

### 6.1 缓解

- 服务容器已退出：`docker compose ... up -d <服务名>` 重新拉起，或执行 `make up` 恢复全栈。
- exporter 在线但被监控组件不可用：按对应组件的告警（如 `IotInfraPostgresDown`）处理。
- 配置错误：修正 `deploy/observability/prometheus/prometheus.yaml` 或 `file_sd/*.yaml` 后执行 `curl -X POST http://127.0.0.1:9090/-/reload`。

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
