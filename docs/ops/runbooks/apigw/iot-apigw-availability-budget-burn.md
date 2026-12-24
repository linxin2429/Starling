# Runbook：IotApigwAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwAvailabilityBudgetBurn`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | critical（快速燃烧）/ warning（持续燃烧） |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）概览行 |
| 关联 SLO | `deploy/observability/slo/apigw.yaml` 的 `api-availability`（北向可用率 99.9%，30 天） |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwAvailabilityBudgetBurn
  expr: |
    (
      service:apigw_api_errors:ratio_rate1h > (14.4 * 0.001)
        and service:apigw_api_errors:ratio_rate5m > (14.4 * 0.001)
    )
    or
    (
      service:apigw_api_errors:ratio_rate6h > (6 * 0.001)
        and service:apigw_api_errors:ratio_rate30m > (6 * 0.001)
    )
  labels:
    severity: critical
    service: apigw

- alert: IotApigwAvailabilityBudgetBurn
  expr: |
    (
      service:apigw_api_errors:ratio_rate1d > (3 * 0.001)
        and service:apigw_api_errors:ratio_rate2h > (3 * 0.001)
    )
    or
    (
      service:apigw_api_errors:ratio_rate3d > (1 * 0.001)
        and service:apigw_api_errors:ratio_rate6h > (1 * 0.001)
    )
  labels:
    severity: warning
    service: apigw
```

记录规则 `service:apigw_api_errors:ratio_rate<窗口>` 为 `iot_http_requests_total{service="apigw", server="api"}` 中返回 5xx 的比例。只从分子排除 `:fetchProperties`、`:invokeService` 等待设备应答时的 504，分母保留所有请求。同步路由返回的 503 和其他路由的 504 仍计入。

## 2. 含义

- 触发条件：北向请求的 5xx 比例按多窗口燃烧率超过阈值。critical 意味着 2～5 天会耗尽 30 天预算，warning 为 10～30 天。
- 阈值依据：设计 §14 的可用性 SLI（99.9%）与 Sloth 默认窗口。
- 5xx 的常见来源（apigw 自身与后端都会产生）：

| 状态 | reason（访问日志 `error_reason`） | 常见原因 |
|---|---|---|
| 503 | `UNAVAILABLE`（`domain=apigw.iot`） | Valkey 状态读写失败或超过 200ms（fail closed）、租户状态表未同步、代租户审计发布失败、AK 回源不可用、未知租户回源超时 |
| 503 | 后端 domain 的 `UNAVAILABLE` | 后端不可用或过载，按路由定位 |
| 504 | `TIMEOUT` | 后端处理超过其截止时间（默认 5s）。command 两条同步路由的 504 多因设备未应答，排除后还须核对 command 的等待名额与可用性 |
| 500 | `INTERNAL` | 实现缺陷，含出站调用缺少认证结果（同时有 [IotApigwOutboundTokenMissing](iot-apigw-outbound-token-missing.md)） |

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 取决于原因：Valkey 故障影响全部已认证请求（匿名登录与刷新仍可用）；后端故障影响对应服务 | 看板「5xx 比例」按路由拆分；访问日志按 `tenant_id` 统计 |
| 设备 | 北向 REST 不承载设备上行，不直接影响设备 | — |
| 数据 | 失败的写请求未执行或结果未知（幂等记录为 `outcome_unknown` 时客户端应先查询资源） | `iot_apigw_idempotency_requests_total` |
| 外部系统 | 控制台与 OpenAPI 调用方 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知 apigw 负责人 |
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"5xx 来自 apigw 还是后端<br/>error_reason 的 domain"}
  B -->|"apigw.iot UNAVAILABLE"| C{"Valkey 状态错误在增长吗"}
  C -->|是| D["按 IotApigwStateStoreUnavailable 处置"]
  C -->|否| E["查租户状态表、代租户审计、AK 回源告警"]
  B -->|后端| F["按后端服务的 runbook 处置<br/>iam 看板"]
  B -->|"504 TIMEOUT"| G["查后端延迟与 IotApigwLatencyBudgetBurn"]
  B -->|"500 INTERNAL"| H["查最近发布，按 IotApigwOutboundTokenMissing 或回滚"]
```

1. **按路由与状态码定位**：

   ```promql
   sum by (route, code) (rate(iot_http_requests_total{service="apigw", server="api", code=~"5.."}[5m]) unless rate(iot_http_requests_total{service="apigw", server="api", code="504", route=~".+:(fetchProperties|invokeService)"}[5m]))
   sum by (op) (rate(iot_apigw_state_store_errors_total[5m]))
   sum by (auth, result) (rate(iot_apigw_auth_requests_total{result="unavailable"}[5m]))
   ```

2. **日志定位**（Loki）：5xx 的访问日志级别为 ERROR，`error_reason` 区分原因，`rpc` 为后端方法：

   ```logql
   sum by (error_reason, rpc) (count_over_time({service_name="apigw"} | json | status >= 500 [15m]))
   {service_name="apigw"} | json | status >= 500 | line_format "{{.status}} {{.error_reason}} {{.rpc}} {{.trace_id}}"
   ```

3. **追踪**（Tempo）：`{ resource.service.name = "apigw" && status = error }`，查看 Valkey 子 span 与 gRPC 子 span 哪一个出错。
4. **依赖检查**：同时段是否有 [IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md)、[IotApigwTenantStateRebuildFailing](iot-apigw-tenant-state-rebuild-failing.md)、[IotApigwDelegationAuditFailing](iot-apigw-delegation-audit-failing.md)、[IotApigwAccessKeyResolveUnavailable](iot-apigw-access-key-resolve-unavailable.md)、iam 的燃烧率告警或 [IotInfraValkeyDown](../infra/iot-infra-valkey-down.md)。

## 6. 处置

### 6.1 缓解

- 依赖故障（Valkey、iam、NATS）：按对应 runbook 恢复依赖。apigw 不会因依赖故障退出，恢复后自动回到正常路径，不需要重启。
- 最近发布引入缺陷：回滚 apigw 版本（第 6.3 节）。
- 不要为了恢复可用性绕过 fail closed（例如把 Valkey 计入就绪、或临时关闭吊销判定）：这会让已吊销的会话与停用的租户继续访问。

### 6.2 修复

- 定位根因后按正常流程修复：新建改动记录 → 编码 → `make ci` → 补写记录 → 提交。

### 6.3 回滚

```bash
helm -n <ns> rollback <release> <revision>
```

- apigw 没有数据库；Valkey 中的状态与 durable 兼容旧版本。跨越纪元或封禁哈希结构变更的回滚见[状态表恢复](state-table-recovery.md)。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | apigw 服务负责人 | critical 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 平台基础设施组 / 后端服务负责人 | 根因在 Valkey、NATS 或后端 | 接到通知后 15 分钟内响应 |

## 8. 事后

- 确认 1 小时燃烧率回落到 1 以下并持续观察 30 分钟。
- critical 事件在 5 个工作日内完成无责复盘；记录本次消耗的预算比例。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §8.4（错误原因与 HTTP 状态）、§12（失败模式）、§14（SLO）
- 关联告警：[IotApigwLatencyBudgetBurn](iot-apigw-latency-budget-burn.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`；SLO：`deploy/observability/slo/apigw.yaml`
