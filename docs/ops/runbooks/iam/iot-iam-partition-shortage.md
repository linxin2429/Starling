# Runbook：IotIamPartitionShortage

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamPartitionShortage`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam，后台组件 `partman`，leader 键 `partman.iam`） |
| 严重级别 | critical |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）分区余量面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamPartitionShortage
  expr: max by (table) (iot_db_partman_future_partitions{table=~"audit_log|login_log|log_seal"}) < 2
  for: 1h
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "iam 分区表预建分区不足"
    description: "{{ $labels.table }} 只剩 {{ $value }} 个未来分区，已持续 1 小时；分区用尽后新写入无处落盘"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-partition-shortage.md"
```

## 2. 含义

- `audit_log`、`login_log`、`log_seal` 中任一表已挂载的未来月分区（不含当前月）少于 2 个，持续 1 小时即触发告警。
- 阈值依据：partman 每小时运行一次，预建当前月及之后 3 个月（PG-59）；维护成功时未来分区为 3 个，少于 2 个说明维护已长期没有成功，或未来分区被人为分离、删除。
- 常见原因：partman 所在 leader 不运行或选举异常；partman 使用的迁移账号（`migrate.*`，`iam_migrator`）口令错误或权限不足；数据库长时间不可用；DDL 被锁等待超时。
- 与 [IotIamPartmanStalled](iot-iam-partman-stalled.md) 的分工：该指标只由成功列出分区的 leader 写入，前任 leader 与维护出错的实例都停在最后一次的值，表达式按 `max` 聚合时可能被旧值掩盖。维护停止（不论出错还是没有实例在运行）由 `IotIamPartmanStalled` 在数小时内发现，本告警覆盖维护仍在成功运行、但未来分区仍不足的情况。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 跨入没有分区的月份后，缺 `login_log` 分区会阻断登录，缺 `audit_log` 分区会使审计消息进入 DLQ。仅缺 `log_seal` 分区不影响登录或审计原文落库 | 按告警的 `table` 标签核对第 5 节的分区清单 |
| 设备 | 无 | — |
| 数据 | 进入 DLQ 的审计保留 14 天，补建分区后可重放。`log_seal` 用于小时封口摘要，当前版本仅建表和维护分区，尚未启用封口写入 | [IotIamAuditDLQ](iot-iam-audit-dlq.md) |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"partman 最近是否成功运行"}
  B -->|"无运行记录"| C["检查 partman.iam 的 leader"]
  B -->|"运行报错"| D{"错误类型"}
  D -->|"认证或权限"| E["核对 migrate 账号口令与权限"]
  D -->|"锁超时"| F["定位长事务后重试"]
  C --> G["手动执行 iam migrate up 补建分区"]
  E --> G
  F --> G
  G --> H["确认未来分区数 ≥ 2"]
```

1. **确认范围**：

   ```promql
   iot_db_partman_future_partitions{table=~"audit_log|login_log|log_seal"}
   sum by (table, result) (increase(iot_db_partman_runs_total{table=~"audit_log|login_log|log_seal"}[6h]))
   sum by (election) (iot_leader_is_leader{service="iam", election="partman.iam"})
   ```

2. **日志定位**（Loki）：

   ```logql
   {service_name="iam"} |~ "(?i)partman|分区" | level=~"WARN|ERROR"
   ```

3. **查看已建分区**（本地以 `iam_ro` 只读账号）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec postgres sh -c \
     'PGPASSWORD="$IOT_PG_RO_PASSWORD" psql -h 127.0.0.1 -U iam_ro -d iot_iam'
   ```

   ```sql
   SELECT inhparent::regclass AS parent, inhrelid::regclass AS partition
   FROM pg_inherits
   WHERE inhparent IN ('audit_log'::regclass, 'login_log'::regclass, 'log_seal'::regclass)
   ORDER BY 1, 2;
   ```

## 6. 处置

### 6.1 缓解

- 用当前版本的 `iam migrate up` 执行待应用的迁移，并只预建当月和未来 3 个月的分区。逐表核对输出的 `created`、`dropped=[]` 和 `future=3`。常驻 `iam serve` 的 leader 仍按原保留期处理过期分区，`log_seal` 与 `audit_log` 共用审计保留期，`login_log` 使用登录日志保留期。

  ```bash
  # 本地 compose（iam-migrate 是 iam 镜像的一次性服务，所在 demo profile 依赖 infra profile，需同时启用）
  docker compose --project-directory deploy/compose --env-file deploy/compose/.env \
    --profile infra --profile demo run --rm --no-deps iam-migrate migrate up
  # 其他环境
  iam migrate up -c /etc/iot/iam.yaml
  ```

- leader 异常：确认 NATS 与 `iot_leader` bucket 正常（见 [IotIamOutboxLagHigh](iot-iam-outbox-lag-high.md) 第 5 节），必要时滚动重启 iam。
- 迁移账号问题：核对 `migrate.dsn` 与口令 secret，确认 `iam_migrator` 仍是分区父表的 owner。

### 6.2 修复

- 按根因修复后确认 `iot_db_partman_future_partitions` ≥ 2 且 `iot_db_partman_runs_total{result="ok"}` 每小时增长。
- 若已有审计因分区缺失进入 DLQ，补建分区后按 [IotIamAuditDLQ](iot-iam-audit-dlq.md) 重放。

### 6.3 回滚

- 迁移只前滚，不执行 down 迁移；分区由 partman 幂等创建，无需回滚。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 5 分钟内确认 |
| 2 | iam 服务负责人 | 30 分钟内未补建成功 | 接到通知后 15 分钟内响应 |
| 3 | DBA / 架构组 | 数据库权限或锁问题 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 确认至少 2 个未来分区，并持续观察到下一次整点维护成功。
- 复盘未来分区为何减少：若同期 `IotIamPartmanStalled` 已触发，复盘其处置为何没有在分区不足前完成。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §8.2（分区与保留）、§13
- [PostgreSQL 规范](../../../standards/database-postgresql.md)（PG-58～PG-60）
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
