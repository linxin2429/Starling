# Runbook：IotApigwLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwLatencyBudgetBurn`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | critical（快速燃烧）/ warning（持续燃烧） |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）概览行「P99 耗时（按 HTTP 方法）」，后端行「iam 后端延迟 P99」 |
| 关联 SLO | `deploy/observability/slo/apigw.yaml` 的 `api-latency`（北向耗时 ≤ 1s 的占比 99%，30 天） |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwLatencyBudgetBurn
  expr: |
    (
      service:apigw_api_slow:ratio_rate1h > (14.4 * 0.01)
        and service:apigw_api_slow:ratio_rate5m > (14.4 * 0.01)
    )
    or
    (
      service:apigw_api_slow:ratio_rate6h > (6 * 0.01)
        and service:apigw_api_slow:ratio_rate30m > (6 * 0.01)
    )
  labels:
    severity: critical
    service: apigw

- alert: IotApigwLatencyBudgetBurn
  expr: |
    (
      service:apigw_api_slow:ratio_rate1d > (3 * 0.01)
        and service:apigw_api_slow:ratio_rate2h > (3 * 0.01)
    )
    or
    (
      service:apigw_api_slow:ratio_rate3d > (1 * 0.01)
        and service:apigw_api_slow:ratio_rate6h > (1 * 0.01)
    )
  labels:
    severity: warning
    service: apigw
```

记录规则 `service:apigw_api_slow:ratio_rate<窗口>` = 1 − `le="1"` 桶 ÷ 总数（`iot_http_request_duration_seconds{service="apigw", server="api"}`）。`:fetchProperties` 与 `:invokeService` 最长等待设备 30 秒，网关只记录请求数，不写入耗时直方图。apigw 的耗时 histogram 不按路由区分（`route` 固定为 `*`，apigw 设计附录 A G-N-6），按 RPC 的耗时看各后端的 `grpc_server_handling_seconds`，按路由的慢请求看访问日志。

## 2. 含义

- 触发条件：北向请求耗时超过 1 秒的比例按多窗口燃烧率超过阈值。耗时含认证（Valkey 往返、AK 回源）与后端处理，登录含 argon2id。
- 常见原因：后端（iam、product、device、pki 和数据面）变慢，尤其是登录的 argon2id 排队（iam 的 `IotIamPasswordHashSaturation`）；Valkey 延迟接近 200ms 上限；AK 缓存命中率下降导致大量回源（每次最多 1 秒）；未知租户的有界等待；apigw 实例 CPU 饱和。
- 各后端使用独立截止时间，默认 5 秒，command 为 33 秒。同步等待设备的两条路由的 504 不计入可用性错误。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 控制台与 OpenAPI 调用变慢，调用方超时后重试会放大负载 | 看板「P99 耗时（按 HTTP 方法）」；受影响的路由按第 5 节的日志查询统计 |
| 设备 | 不直接影响 | — |
| 数据 | 不丢数据；超时的写请求结果未知 | `iot_apigw_idempotency_requests_total{result="unknown"}` |
| 外部系统 | OpenAPI 调用方 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知 apigw 负责人 |
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"慢在认证还是后端"}
  B -->|"认证 P99 高"| C{"auth 为 aksk 还是 jwt"}
  C -->|aksk| D["查 AK 缓存命中率与回源"]
  C -->|jwt| E["查 Valkey 延迟"]
  B -->|后端| F["查后端（iam、product、device、pki 和数据面）gRPC 延迟；iam 另查 argon2id 并发"]
  B -->|都不高| G["查 apigw CPU 与 goroutine"]
```

1. **拆分耗时**：

   ```promql
   histogram_quantile(0.99, sum by (le, method) (rate(iot_http_request_duration_seconds_bucket{service="apigw", server="api"}[5m])))
   histogram_quantile(0.99, sum by (le, auth) (rate(iot_apigw_auth_duration_seconds_bucket[5m])))
   histogram_quantile(0.99, sum by (le, grpc_service, grpc_method) (rate(grpc_server_handling_seconds_bucket{grpc_service=~"iot[.](iam|product|device|pki|processor|data|connector|command)[.]v1[.].+"}[5m])))
   sum(rate(iot_apigw_access_key_cache_requests_total{result="hit"}[5m])) / sum(rate(iot_apigw_access_key_cache_requests_total[5m]))
   ```

2. **追踪**（Tempo，从看板 exemplar 跳转）：`{ resource.service.name = "apigw" && duration > 1s }`，比较认证中间件、Valkey 子 span 与 gRPC 子 span 的耗时。
3. **日志**：`{service_name="apigw"} | json | duration_ms > 1000 | line_format "{{.route}} {{.auth}} {{.duration_ms}} {{.trace_id}}"`。
4. **Valkey 延迟**（本地）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c \
     'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" LATENCY LATEST'
   ```

## 6. 处置

### 6.1 缓解

- 后端慢：按 iam 的 [登录延迟](../iam/iot-iam-login-latency-budget-burn.md) 或 [argon2id 并发](../iam/iot-iam-password-hash-saturation.md) runbook 处置。
- AK 回源多：确认是否有大批 AK 轮换或 `app.changed` 失效（看板「签名失败与缓存失效」）；属于随机 AK 洪泛时见 [IotApigwAccessKeyResolveThrottled](iot-apigw-access-key-resolve-throttled.md)。
- apigw 自身饱和：扩容副本（apigw 无状态）。

### 6.2 修复

- 定位根因后按正常流程修复；如需调整桶或 SLO 目标，先改设计 §14 与 `slo/apigw.yaml`。

### 6.3 回滚

- 由发布引起时回滚 apigw 或后端版本。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | apigw 服务负责人 | critical 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 后端服务负责人 / 平台基础设施组 | 根因在后端或 Valkey | 接到通知后 15 分钟内响应 |

## 8. 事后

- 确认 1 小时燃烧率回落到 1 以下并持续观察 30 分钟；记录慢请求集中的路由与原因。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §11（容量与北向桶）、§12（超时与重试）、§14（SLO）
- 关联告警：[IotApigwAvailabilityBudgetBurn](iot-apigw-availability-budget-burn.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`；SLO：`deploy/observability/slo/apigw.yaml`
