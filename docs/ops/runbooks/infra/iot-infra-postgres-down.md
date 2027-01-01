# Runbook：IotInfraPostgresDown

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraPostgresDown`（与 `deploy/observability/prometheus/rules/infra.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | 本地全栈基础设施（`deploy/compose`） |
| 严重级别 | critical |
| 负责人 | 平台基础设施组 |
| 值班组 | 本地开发环境不设值班，由使用者处理 |
| 看板 | Grafana「IoT 平台 / 基础设施」（UID `iot-infra`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-11-08（0006 冒烟验证中确认规则已加载） |

## 1. 告警定义

```yaml
- alert: IotInfraPostgresDown
  expr: pg_up == 0
  for: 1m
  labels:
    severity: critical
    service: infra
  annotations:
    summary: "PostgreSQL 不可用"
    description: "postgres-exporter 已连续 1 分钟无法连接 PostgreSQL（实例 {{ $labels.instance }}）"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-postgres-down.md"
```

## 2. 含义

- 触发条件：postgres-exporter 连续 1 分钟无法连接 PostgreSQL（`pg_up == 0`）。
- 阈值依据：PostgreSQL 是全部业务服务的元数据存储，不可用即影响全部写入，需要尽快发现。
- 常见原因：容器退出或 OOM、磁盘写满、`iot_monitor` 账号口令与 `.env` 不一致、连接数耗尽（日常环境 `max_connections=500`，压测环境 1000）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 本地全部租户 | — |
| 设备 | 设备注册、认证缓存未命中时的查询失败 | 业务服务 /readyz |
| 数据 | 元数据写入失败；已提交事务不受影响 | 服务错误日志 |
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
   pg_up
   # 连接数与上限
   sum(pg_stat_database_numbackends) / max(pg_settings_max_connections)
   ```

3. **日志定位**（Loki）：

   ```logql
   {service_name="postgres"} |~ "FATAL|PANIC|ERROR"
   ```

4. **检查容器与组件**：

   ```bash
   make logs S=postgres
   # 容器内用超级用户检查
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec postgres psql -U postgres -c 'SELECT count(*) FROM pg_stat_activity'
   # 磁盘占用
   docker system df -v | grep pg-data
   ```

以上命令中的端口为 `.env.example` 的默认值，修改过端口时以 `deploy/compose/.env` 为准。

## 6. 处置

### 6.1 缓解

- 容器退出：`make up` 重新拉起；数据在命名卷 `pg-data` 中，不会丢失。
- 连接耗尽：找出占用连接最多的服务（`SELECT usename, count(*) FROM pg_stat_activity GROUP BY 1`），调小其连接池或重启该服务。
- 口令不一致：`.env` 中的口令只在首次初始化时生效；修改口令后执行 `docker compose ... exec postgres /docker-entrypoint-initdb.d/10-iot-databases.sh` 同步。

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
