# Runbook：IotInfraValkeyDown

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraValkeyDown`（与 `deploy/observability/prometheus/rules/infra.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | 本地全栈基础设施（`deploy/compose`） |
| 严重级别 | critical |
| 负责人 | 平台基础设施组 |
| 值班组 | 本地开发环境不设值班，由使用者处理 |
| 看板 | Grafana「IoT 平台 / 基础设施」（UID `iot-infra`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-11-08（0006 冒烟验证中确认规则已加载） |

## 1. 告警定义

```yaml
- alert: IotInfraValkeyDown
  expr: redis_up == 0
  for: 1m
  labels:
    severity: critical
    service: infra
  annotations:
    summary: "Valkey 不可用"
    description: "redis-exporter 已连续 1 分钟无法连接 Valkey（实例 {{ $labels.instance }}）"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-valkey-down.md"
```

## 2. 含义

- 触发条件：redis-exporter 连续 1 分钟无法连接 Valkey（`redis_up == 0`）。
- 阈值依据：Valkey 承载会话、最新值、离线指令队列与定时器，不可用会影响设备上线与指令下发。
- 常见原因：容器退出、`monitor` 账号口令与 `.env` 不一致。
- 内存写满不会触发本告警：`maxmemory`（512MB，noeviction）写满后写入被拒（`OOM command not allowed`），但读取与 exporter 的连接仍然成功，`redis_up` 保持为 1。写满由 [IotInfraValkeyMemoryHigh](iot-infra-valkey-memory-high.md) 提前告警，此时 apigw 的吊销与封禁写入全部失败（[IotApigwStateStoreUnavailable](../apigw/iot-apigw-state-store-unavailable.md) 的 `op="write"`）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 本地全部租户 | — |
| 设备 | 上线（会话注册）、最新值查询、离线指令失败 | connector / data / command 日志 |
| 数据 | AOF 每秒刷盘，异常退出最多丢失 1 秒的状态写入 | — |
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
   redis_up
   redis_memory_used_bytes / redis_memory_max_bytes
   rate(redis_rejected_connections_total[5m])
   ```

3. **日志定位**（Loki）：

   ```logql
   {service_name="valkey"} |~ "(?i)error|oom|denied"
   ```

4. **检查容器与组件**：

   ```bash
   make logs S=valkey
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" INFO memory | head -20'
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" ACL LOG 10'
   ```

以上命令中的端口为 `.env.example` 的默认值，修改过端口时以 `deploy/compose/.env` 为准。

## 6. 处置

### 6.1 缓解

- 容器退出：`make up` 重新拉起，数据从 AOF 恢复。Valkey 恢复后 apigw 自动回到正常路径；若以空数据恢复（AOF 丢失），apigw 会初始化纪元并重建封禁表（[IotApigwRevocationEpochReset](../apigw/iot-apigw-revocation-epoch-reset.md)）。
- 同时有写入被拒（`OOM command not allowed`）：按 [IotInfraValkeyMemoryHigh](iot-infra-valkey-memory-high.md) 处置。
- ACL 拒绝（`ACL LOG` 中有记录）：核对服务使用的用户与 key 前缀是否符合 `deploy/valkey/start.sh` 中的授权。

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
- 关联告警：[IotInfraValkeyMemoryHigh](iot-infra-valkey-memory-high.md)
- 告警规则文件：`deploy/observability/prometheus/rules/infra.rules.yaml`
- [可观测性规范](../../../standards/observability.md)
