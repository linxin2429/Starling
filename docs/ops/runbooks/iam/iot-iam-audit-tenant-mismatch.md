# Runbook：IotIamAuditTenantMismatch

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamAuditTenantMismatch`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam，后台组件 `mq-consumer-iam-audit`） |
| 严重级别 | warning |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组；疑似伪造时转安全值班 |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）审计消费面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamAuditTenantMismatch
  expr: sum(increase(iot_iam_audit_records_total{result="duplicate_tenant_mismatch"}[5m])) > 0
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "审计记录 ID 与其他租户的记录冲突"
    description: "最近 5 分钟有 {{ $value | humanize }} 条审计记录的主键已被其他租户占用（duplicate_tenant_mismatch），消息已 ack 且未写入"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-audit-tenant-mismatch.md"
```

## 2. 含义

- 触发条件：`iam-audit` 写入审计时主键冲突，且已存在的行不属于本条消息的租户（在记录租户的事务内回查不可见）；或平台租户副本的主键被其他租户占用。iam 确认（ack）该消息、不写入、不写副本，只计数（该计数在 iam 启动时预先输出为 0，第一次冲突也能被 `increase()` 捕获）。
- 阈值依据：审计 ID 是生产方生成的 UUIDv7，正常情况下不会跨租户重复。出现即说明两条不同租户的审计使用了同一个 ID。
- 常见原因：
  - 生产方缺陷：复用了记录 ID（例如重试时为另一租户的操作沿用旧 ID）。
  - 伪造：有人以已知的审计 ID 发布了另一租户的审计，试图覆盖或制造冲突（设计 §14 STRIDE T）。
  - 重放了被篡改 `ce-tenant` / `tenant_id` 的消息。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 冲突的那条审计没有落库，审计不完整 | 日志中的记录 ID 与租户 |
| 设备 | 无 | — |
| 数据 | 已存在的行不会被覆盖（只追加）；新消息被丢弃（已 ack，不在 DLQ 中） | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时内判定是缺陷还是伪造 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["从日志与追踪找到记录 ID、主题与生产方"]
  B --> C["以平台账号对比两条记录"]
  C --> D{"两条记录是否同一生产方的正常操作"}
  D -->|是| E["生产方 ID 复用缺陷<br/>修复生产方"]
  D -->|否| F["疑似伪造<br/>按安全事件处置"]
```

1. **确认数量**：

   ```promql
   sum by (result) (increase(iot_iam_audit_records_total[1h]))
   ```

2. **定位消息**：审计消费为每条消息建 process span（以生产方的 `traceparent` 为父），在 Tempo 中按时间窗口查找 iam 的审计消费 span，取得 subject、记录 ID 与上游调用链；或在 Loki 中按 `consumer="iam-audit"` 查看同一时段的日志。

   ```logql
   {service_name="iam"} | consumer="iam-audit"
   ```

3. **对比两条记录**：冲突行属于另一个租户，受 RLS 约束的账号看不到；`iam_platform` 只被授予 DEK 维护所需的权限，也不能读审计表。由 DBA 以数据库超级用户只读查询，并记录查询人与原因（本地：`docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec postgres psql -U postgres -d iot_iam`）：

   ```sql
   SELECT id, tenant_id, source, actor_type, actor_id, actor_tenant_id, action, resource_type, resource_name,
          created_at, received_at, origin_tenant_id
   FROM audit_log
   WHERE id = '<记录 ID>';
   ```

   再对照生产方服务在该时刻的请求日志，判断新消息是否为真实操作。

## 6. 处置

### 6.1 缓解

- 生产方缺陷：通知生产方负责人修复 ID 生成；冲突的审计已丢失，由生产方根据其业务日志补发（使用新的记录 ID，经正常发布路径）。
- 疑似伪造：通知安全值班；检查发布该 subject 的身份是否只有对应服务（NATS 授权 `audit.{svc}.>` 归属唯一，data-api 重放为唯一例外）；检查同一时段 data-api 是否执行过重放。

### 6.2 修复

- 按根因修复；伪造按安全事件处理并轮换相关服务的 NATS 凭据。

### 6.3 回滚

- 生产方新版本引入的缺陷：回滚生产方版本。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam 服务负责人与生产方负责人 | 需要对比记录或修复生产方 | 接到通知后 15 分钟内响应 |
| 3 | 安全值班 | 无法用生产方缺陷解释 | 立即通知 |
| 4 | 仓库所有者 | 确认伪造审计 | 立即通知；同时按安全策略处理 |

## 8. 事后

- 记录冲突的记录 ID、两个租户、结论与补发情况。
- 伪造事件 5 个工作日内复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.7（审计落库）、§14（STRIDE T、已知缺口）
- [ADR-0028 业务审计管道](../../../adr/0028-business-audit-pipeline.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [安全策略](../../../../SECURITY.md)
