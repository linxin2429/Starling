# Runbook：IotApigwTenantStateVersionJump

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwTenantStateVersionJump`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | critical（`team: security`，路由到安全值班） |
| 负责人 | apigw 服务负责人、安全值班 |
| 值班组 | 安全值班组（本地投递到 Mailpit 的 `security-oncall@iot.local`） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「租户状态事件」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwTenantStateVersionJump
  expr: increase(iot_apigw_tenant_state_events_total{result="rejected_jump"}[10m]) > 0
  labels:
    severity: critical
    service: apigw
    team: security
  annotations:
    summary: "apigw 拒绝了版本跳变的租户事件"
    runbook_url: "docs/ops/runbooks/apigw/iot-apigw-tenant-state-version-jump.md"
```

## 2. 含义

- 触发条件：`apigw-dom-tenant` 收到的 `dom.iam.tenant.*` 事件，其 `aggregate_version` 大于「已存版本 + `tenant_state.max_version_jump`（默认 1000）」，apigw 没有写入，ack 掉消息并触发一次全量重建（设计 §6.2）。
- 为什么是安全事件：iam 每次状态变更只让 `tenant.revision` 加 1，正常不会跳变上千。`dom.iam.>` 除 iam 外只有 data-api 的 DLQ 重放可以发布；一条版本极大的伪造 `tenant.enabled` 若被接受，该租户此后真实的 `disabled` 都会被当作旧版本丢弃。跳变上限阻止了这种写入，但发布方可能已被攻破。
- 非攻击的可能：租户在 apigw 没有条目时以 0 为基准（老租户的首个事件早于 apigw 部署），版本超过 1000 的租户会误报一次；重建后条目补齐，不再出现。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 该租户的状态以随后的全量重建（iam 的真实值）为准，不受伪造事件影响 | `HGET iot:apigw:tenant:states <tenant32>` |
| 设备 | 无 | — |
| 数据 | 伪造事件未写入 | — |
| 外部系统 | 若发布方被攻破，可能同时伪造了吊销事件（R-7） | 见第 5 节 |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟内确认发布来源 | 安全值班电话 / IM，同时通知 apigw 与 iam 负责人 |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["日志中取租户与版本、ce-source、traceparent"]
  B --> C{"来源是 iam outbox<br/>还是 data-api 重放"}
  C -->|"iam 且版本与 iam 库一致"| D["老租户首个事件的误报<br/>确认重建后条目正确"]
  C -->|"data-api 重放（Iot-Replay）"| E["核对重放审计与操作人"]
  C -->|"来源不明"| F["按安全事件处置<br/>检查 NATS 授权与凭据"]
```

1. **找出被拒的事件**（Loki）：

   ```logql
   {service_name="apigw"} |= "租户状态事件的版本跳变超过上限"
   ```

   日志含 `tenant_id`、事件版本 `version` 与 `max_version_jump`；已存版本用 `HGET iot:apigw:tenant:states <tenant32>` 查看（值为 `状态:版本`）。用 `trace_id` 在 Tempo 查发布链路。
2. **与 iam 的真实版本比对**：经 apigw 以 padm 身份查询该租户（`GET /api/v1/tenants/<id>`，`etag` 即 revision），或查看 iam 库中 `tenant.revision`。
3. **检查重放审计**：data-api 的 DLQ 重放记录（MQ-59 / 60，重放消息带 `Iot-Replay` 头）。
4. **确认是否同时有伪造的吊销**：`increase(iot_apigw_revocation_events_total[30m])` 是否异常、是否有用户反映被批量下线。

## 6. 处置

### 6.1 缓解

- 伪造或来源不明：立即撤销可疑发布方的 NATS 凭据（data-api 或泄露的账号），保留证据（日志、trace、DLQ 记录）。apigw 侧已自动重建为 iam 的真实值，无需额外操作；若怀疑伪造事件在跳变上限内已被接受（版本只比真实值略大），按[状态表恢复](state-table-recovery.md) 第 4 节删除整个封禁哈希，让表经 503 → 全量重建回到 iam 的值。
- 伪造的 uv 吊销导致某用户所有令牌被拒：按[状态表恢复](state-table-recovery.md) 第 3 节删除该用户的 uv 键。
- 老租户的误报：确认重建后条目版本等于 iam 的 revision，记录后关闭。

### 6.2 修复

- 根据调查结论加固发布方的访问控制；误报频繁时评估 `tenant_state.max_version_jump`（变更走评审）。

### 6.3 回滚

- 不涉及。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 安全值班 | 告警触发 | 5 分钟内确认 |
| 2 | apigw 与 iam 服务负责人 | 来源不是 iam 的正常发布 | 立即 |
| 3 | 仓库所有者 | 确认存在伪造 | 立即；按安全策略处理 |

## 8. 事后

- 伪造事件按安全事件复盘；误报登记租户与原因。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §6.2（跳变上限）、§13（STRIDE T、R-7）
- [状态表恢复](state-table-recovery.md)、[安全策略](../../../../SECURITY.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
