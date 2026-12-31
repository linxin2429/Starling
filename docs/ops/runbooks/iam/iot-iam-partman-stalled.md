# Runbook：IotIamPartmanStalled

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamPartmanStalled`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam，后台组件 `partman`，leader 键 `partman.iam`） |
| 严重级别 | warning |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）分区维护、分区余量面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-01 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamPartmanStalled
  expr: |
    sum by (table) (increase(iot_db_partman_runs_total{table=~"audit_log|login_log|log_seal", result="ok"}[3h])) == 0
    or absent(iot_db_partman_runs_total{table="audit_log", result="ok"})
    or absent(iot_db_partman_runs_total{table="login_log", result="ok"})
    or absent(iot_db_partman_runs_total{table="log_seal", result="ok"})
  for: 2h
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam 分区维护停止"
    description: "{{ $labels.table }} 最近 3 小时没有成功的分区维护（或从未成功），已持续 2 小时；维护停止后未来分区逐月减少，耗尽后写入失败"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-partman-stalled.md"
```

## 2. 含义

- `audit_log`、`login_log`、`log_seal` 中任一表连续 3 小时没有成功维护分区（`iot_db_partman_runs_total{result="ok"}` 不增长），或该表缺少成功计数，持续 2 小时即触发告警。列出分区、预建分区、分离过期分区任一步出错，本轮都计为 `result="error"`。
- 阈值依据：partman 只在 `partman.iam` 的 leader 上运行，当选后立即维护一次，之后每小时一次；3 小时窗口容忍偶发失败。首次部署时成功计数从第一次运行才出现，到第二次运行才有增长，`for: 2h` 避免这段时间误报。最后一次成功后约 5 小时内告警。
- 常见原因：
  - partman 使用的迁移账号（`migrate.*`，`iam_migrator`）口令被轮换或权限被收回。
  - 数据库长时间不可用，或 DDL 等待锁超时（长事务持有分区父表的锁）。
  - 没有实例持有 `partman.iam`：NATS 或 `iot_leader` bucket 异常导致选举失败；iam 全部实例停止时成功计数序列消失，同样触发。
  - leader 反复重启：每个进程当选后只维护一次就退出（运行不足 1 小时），计数没有机会增长；先检查 iam 的重启次数。
- 与 [IotIamPartitionShortage](iot-iam-partition-shortage.md) 的分工：`iot_db_partman_future_partitions` 在维护出错或换主后停在旧值，不能反映维护是否停止；本告警直接看维护结果，在未来分区减少之前发现问题。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 分区预建到之后 3 个月，维护停止约 2 个月后未来分区少于 2 个。跨入没有分区的月份后，相应表的写入失败。仅 `log_seal` 停滞不影响审计和登录日志的写入 | `iot_db_partman_future_partitions{table=~"audit_log\|login_log\|log_seal"}` |
| 设备 | 无 | — |
| 数据 | 受影响的表无法按期分离过期分区。当前版本已维护 `log_seal` 分区，尚未启用封口写入 | 第 5 节查看已建分区 |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 1 个工作日 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"partman.iam 是否有 leader"}
  B -->|"没有"| C["检查 iam 实例与 NATS / iot_leader bucket"]
  B -->|"有"| D{"leader 日志中的维护错误"}
  D -->|"认证或权限"| E["核对 migrate 账号口令与权限"]
  D -->|"连接失败"| F["检查 PostgreSQL 可用性"]
  D -->|"锁等待超时"| G["定位长事务"]
  C --> H["手动执行 iam migrate up"]
  E --> H
  F --> H
  G --> H
  H --> I["确认 result=ok 恢复每小时增长"]
```

1. **确认范围**：

   ```promql
   sum by (table, result) (increase(iot_db_partman_runs_total{table=~"audit_log|login_log|log_seal"}[6h]))
   sum by (election) (iot_leader_is_leader{service="iam", election="partman.iam"})
   iot_db_partman_future_partitions{table=~"audit_log|login_log|log_seal"}
   ```

   只有 `result="error"` 在增长说明维护在运行但失败；两种结果都不增长说明没有实例在运行维护。

2. **日志定位**（Loki，失败日志为「分区维护失败」）：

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

- 用当前版本的 `iam migrate up` 执行待应用的迁移，并只预建当月和未来 3 个月的分区。确认退出码为 0，逐表核对 `created`、`dropped=[]` 和 `future=3`。

  ```bash
  # 本地 compose（iam-migrate 是 iam 镜像的一次性服务，所在 demo profile 依赖 infra profile，需同时启用）
  docker compose --project-directory deploy/compose --env-file deploy/compose/.env \
    --profile infra --profile demo run --rm --no-deps iam-migrate migrate up
  # 其他环境
  iam migrate up -c /etc/iot/iam.yaml
  ```

  手动预建不会清理过期分区，也不会解除维护停止告警。常驻 `iam serve` 的 leader 仍按原保留期处理过期分区，`log_seal` 与 `audit_log` 共用审计保留期，`login_log` 使用登录日志保留期。告警以 leader 定时维护恢复成功为准。

### 6.2 修复

- 迁移账号问题：核对 `migrate.dsn` 与口令 secret，确认 `iam_migrator` 仍是分区父表的 owner；修正后 leader 在下一次定时维护（每小时一次）时恢复，无需重启。
- 没有 leader：确认 NATS 与 `iot_leader` bucket 正常（见 [IotIamOutboxLagHigh](iot-iam-outbox-lag-high.md) 第 5 节），必要时滚动重启 iam。
- 锁等待：由 DBA 定位持有分区父表锁的长事务，与业务方确认后结束，等待下一次维护。

### 6.3 回滚

- 迁移只前滚，不执行 down 迁移；分区由 partman 幂等创建与分离，无需回滚。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam 服务负责人 | 1 个工作日内未恢复 | 接到通知后 4 小时内响应 |
| 3 | DBA / 架构组 | 数据库权限或锁问题 | 接到通知后 4 小时内响应 |

## 8. 事后

- 确认 `iot_db_partman_runs_total{result="ok"}` 恢复每小时增长，未来分区为 3 个。
- 迁移账号口令轮换导致时，在轮换流程中加入「轮换后确认分区维护成功」一步。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §8.2（分区与保留）、§15
- [PostgreSQL 规范](../../../standards/database-postgresql.md)（PG-58～PG-60）
- [IotIamPartitionShortage](iot-iam-partition-shortage.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
