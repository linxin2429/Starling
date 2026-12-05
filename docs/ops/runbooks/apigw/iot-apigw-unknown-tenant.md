# Runbook：IotApigwUnknownTenant

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwUnknownTenant`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「租户相关拒绝」「全量重建」 |
| 关联 SLO | 无（这些请求返回 503，计入 [可用性 SLO](iot-apigw-availability-budget-burn.md)） |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwUnknownTenant
  expr: increase(iot_apigw_auth_requests_total{result="tenant_unknown"}[5m]) > 0
  labels:
    severity: warning
    service: apigw
  annotations:
    summary: "apigw 遇到租户状态表中不存在的租户"
    runbook_url: "docs/ops/runbooks/apigw/iot-apigw-unknown-tenant.md"
```

## 2. 含义

- 触发条件：已同步的租户状态表中没有请求的租户（令牌或 AK 中的租户、代租户的本人租户），apigw 触发一次全量重建并有界等待（`tenant_state.unknown_wait`，默认 1s），重建后仍未出现或等待超时，返回 503（`tenant_unknown`）。`auth` 标签区分 JWT 与 AK。
- 代租户的目标租户在重建后仍不存在时返回 404（`tenant_not_found`），不计入本告警。
- 常见原因：`dom.iam.tenant.created` 尚未到达且重建失败或过慢（iam 不可用、`ListTenantStates` 慢）；租户已被物理删除但仍有有效令牌；重建持续失败（同时有 [IotApigwTenantStateRebuildFailing](iot-apigw-tenant-state-rebuild-failing.md)）；伪造令牌不可能出现（验签先于租户判定）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 新建租户的首批请求，或单个异常租户 | 访问日志 `tenant_id`（`error_reason="UNAVAILABLE"`） |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | 该租户的 OpenAPI 调用方得到 503 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按访问日志找出租户"]
  B --> C{"iam 中租户是否存在"}
  C -->|存在| D{"重建是否成功"}
  D -->|否| E["按 IotApigwTenantStateRebuildFailing 处置"]
  D -->|是| F["检查重建耗时是否超过 unknown_wait"]
  C -->|不存在| G["已删除租户的残留令牌<br/>等待令牌过期"]
```

1. **找出租户**（Loki）：

   ```logql
   sum by (tenant_id, auth) (count_over_time({service_name="apigw"} | json | status = 503 | error_reason = "UNAVAILABLE" [15m]))
   ```

2. **重建情况**：

   ```promql
   sum by (trigger, result) (increase(iot_apigw_tenant_state_rebuilds_total[15m]))
   histogram_quantile(0.99, sum by (le) (rate(iot_apigw_tenant_state_rebuild_duration_seconds_bucket[30m])))
   ```

3. **表中是否有该租户**：`HGET iot:apigw:tenant:states <tenant32>`（命令格式见[状态表恢复](state-table-recovery.md)）。

## 6. 处置

### 6.1 缓解

- 重建失败：按 [IotApigwTenantStateRebuildFailing](iot-apigw-tenant-state-rebuild-failing.md) 处置。
- 重建耗时超过 `unknown_wait`：租户数量增长导致分页变多时，按设计 §11 评估 `tenant_state.page_size` 与 `unknown_wait`；新租户的后续请求在重建完成后即可正常。
- 已删除租户：令牌在 15 分钟内过期，无需处理。

### 6.2 修复

- 配置调整走正常流程（改动记录 → `make ci` → 提交）。

### 6.3 回滚

- 不涉及。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | apigw 服务负责人 | 持续出现且重建正常 | 下一个工作日 |

## 8. 事后

- 记录涉及的租户与原因；持续误报时评估规则。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.4（代租户与未知租户）、§5.7
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
