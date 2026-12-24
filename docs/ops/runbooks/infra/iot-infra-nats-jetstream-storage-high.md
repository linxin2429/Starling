# Runbook：IotInfraNatsJetstreamStorageHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraNatsJetstreamStorageHigh`（与 `deploy/observability/prometheus/rules/infra.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | 本地全栈基础设施（`deploy/compose`） |
| 严重级别 | warning |
| 负责人 | 平台基础设施组 |
| 值班组 | 本地开发环境不设值班，由使用者处理 |
| 看板 | Grafana「IoT 平台 / 基础设施」（UID `iot-infra`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-11-08（0006 冒烟验证中确认规则已加载） |

## 1. 告警定义

```yaml
- alert: IotInfraNatsJetstreamStorageHigh
  expr: |
    max by (instance) (gnatsd_varz_jetstream_stats_storage)
      / max by (instance) (gnatsd_varz_jetstream_config_max_storage) > 0.8
  for: 10m
  labels:
    severity: warning
    service: infra
  annotations:
    summary: "NATS JetStream 文件存储使用率过高"
    description: "JetStream 文件存储使用率为 {{ $value | humanizePercentage }}，已持续 10 分钟"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-nats-jetstream-storage-high.md"
```

## 2. 含义

- 触发条件：JetStream 文件存储用量超过上限（`max_file_store`，本地 12GB，其中业务流预算为 10 GiB）的 80%，持续 10 分钟。
- 阈值依据：WorkQueue / Interest 流在消费者积压时持续增长，满后 `Discard: new` 的流会拒绝发布并把背压传回上游（MQ-08）。
- 常见原因：消费者停止或处理过慢导致积压、某个 stream 的 MaxBytes / MaxAge 设置过大、测试数据未清理。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 本地全部租户 | — |
| 设备 | 存储写满后上行消息发布失败，接入层回压 | connector 发布错误指标 |
| 数据 | 未写满前无丢失；写满后新消息被拒绝 | `nats stream report` |
| 外部系统 | sink 转发延迟 | — |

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
   gnatsd_varz_jetstream_stats_storage / gnatsd_varz_jetstream_config_max_storage
   jetstream_server_total_message_bytes
   ```

3. **日志定位**（Loki）：

   ```logql
   {service_name="nats"} |~ "(?i)jetstream|insufficient|storage"
   ```

4. **检查容器与组件**：

   ```bash
   # 各 stream 的消息数、字节数与消费者积压
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box nats stream report
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box nats consumer report <STREAM>
   ```

以上命令中的端口为 `.env.example` 的默认值，修改过端口时以 `deploy/compose/.env` 为准。

## 6. 处置

### 6.1 缓解

- 消费者积压：先恢复或扩容对应消费者，让积压自然消化；不要直接清空业务 stream。
- 测试数据：确认无用后由 iotctl 用户执行 `nats stream purge <STREAM>`（服务用户无此权限）。
- 容量不足：调大 `deploy/nats/nats-server.conf` 中的 `max_file_store` 后重启 nats。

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
