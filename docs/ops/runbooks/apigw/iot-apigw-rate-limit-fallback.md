# Runbook：IotApigwRateLimitFallback

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwRateLimitFallback`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「限流拒绝与降级」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwRateLimitFallback
  expr: sum(rate(iot_apigw_ratelimit_fallbacks_total[5m])) > 0
  for: 5m
  labels:
    severity: warning
    service: apigw
```

## 2. 含义

- 触发条件：分层限流（`limiter` 为 `apigw_ip`、`apigw_anon`、`apigw_anon_refresh`、`apigw_tenant`、`apigw_user`、`apigw_app`）的 Valkey 调用失败或超过 100ms（`ratelimit.valkey_timeout`），持续 5 分钟降级到进程内。
- 降级期间每个副本独立计数，限额为正常值 ÷ `ratelimit.degraded_divisor`（默认 5）；多副本合计的实际限额与正常值接近，但单副本更容易触发 429。幂等预算不降级（查询失败返回 503）。
- 常见原因：Valkey 不可用或延迟高；通常同时有 [IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md)。只有本告警时说明 Valkey 偶发延迟在 100ms～200ms 之间。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 429 增多，尤其是登录类匿名路由（60 次/分钟 ÷ 5） | `sum by (limiter) (rate(iot_ratelimit_requests_total{limiter=~"apigw_.*", result="limited"}[5m]))` |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | OpenAPI 调用方按 `Retry-After` 重试 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"同时有状态存储告警吗"}
  B -->|是| C["按 IotApigwStateStoreUnavailable 处置"]
  B -->|否| D["查 Valkey 延迟与慢日志"]
```

1. **指标**：

   ```promql
   sum by (limiter) (rate(iot_apigw_ratelimit_fallbacks_total[5m]))
   sum by (limiter, result) (rate(iot_ratelimit_requests_total{limiter=~"apigw_.*"}[5m]))
   sum by (op) (rate(iot_apigw_state_store_errors_total[5m]))
   ```

2. **Valkey 延迟**：`LATENCY LATEST`、`SLOWLOG GET 10`（命令见 [IotIamValkeyFallback](../iam/iot-iam-valkey-fallback.md) 第 5 节）。

## 6. 处置

### 6.1 缓解

- 按 Valkey 的根因处置；恢复后下一次调用即回到 Valkey 限流，无需重启。
- 不要放宽 `ratelimit.valkey_timeout`：限流位于每个请求的关键路径上。

### 6.2 修复

- 偶发延迟频繁出现：调整 Valkey 持久化或规格，记录为容量改进项。

### 6.3 回滚

- 由配置变更引起时回滚。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | 平台基础设施组 | Valkey 延迟或不可用 | 接到通知后 1 小时内响应 |

## 8. 事后

- 确认降级计数停止增长。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §8.6（限流维度）、§12
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
