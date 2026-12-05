# Runbook：IotApigwIdempotencyQuotaExceeded

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwIdempotencyQuotaExceeded`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「幂等新建与预算」「Valkey 内存」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwIdempotencyQuotaExceeded
  expr: sum(increase(iot_apigw_idempotency_requests_total{result=~"over_quota|bytes_over_quota"}[15m])) > 0
  for: 15m
  labels:
    severity: warning
    service: apigw
```

## 2. 含义

- 触发条件：幂等记录的字节预算（每租户 `idempotency.tenant_budget`，默认 16 MiB；全局 `idempotency.global_budget`，默认 128 MiB，本地 32 MiB；均按 `idempotency.ttl` 24 小时恢复）持续耗尽 15 分钟以上。
- `over_quota`：占位前查询预算，任一级剩余不足 1 KiB，请求不转发，返回 429 `RATE_LIMITED`（metadata `idempotency_state = quota_exhausted`）与 `Retry-After`。`bytes_over_quota`：complete 时预算不足以保存响应体，改记「已完成、不可回放」，仍保证至多执行一次。
- 预算的目的：防止共享 Valkey 被幂等记录写满（设计 §12、§19 Q7）。常见原因：某个租户的客户端为每个请求生成新的 `Idempotency-Key` 且请求量很大；大响应体的写接口被频繁调用；全局预算对当前租户规模偏小。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 触发租户预算的租户：带 `Idempotency-Key` 的写请求 429；触发全局预算：全部租户 | 访问日志 `idempotency = "over_quota"` 的 `tenant_id` 分布 |
| 设备 | 无 | — |
| 数据 | 无（429 的请求未执行） | — |
| 外部系统 | OpenAPI 调用方按 `Retry-After` 重试 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按访问日志统计 over_quota 的 tenant_id"]
  B --> C{"集中在一个租户吗"}
  C -->|是| D["联系租户：复用键、减少不必要的 Idempotency-Key"]
  C -->|否| E{"Valkey 内存余量充足吗"}
  E -->|是| F["评估调大 global_budget"]
  E -->|否| G["先扩容 Valkey 或隔离安全状态（Q7）"]
```

1. **指标**：

   ```promql
   sum by (result) (increase(iot_apigw_idempotency_requests_total[1h]))
   sum(rate(iot_apigw_idempotency_requests_total{result="acquired"}[5m]))
   max by (instance) (redis_memory_used_bytes) / max by (instance) (redis_memory_max_bytes > 0)
   ```

2. **按租户定位**（指标不带租户，使用访问日志）：

   ```logql
   topk(10, sum by (tenant_id, idempotency) (count_over_time({service_name="apigw"} | json | idempotency =~ "over_quota|bytes_over_quota" [1h])))
   topk(10, sum by (tenant_id, route) (count_over_time({service_name="apigw"} | json | idempotency = "acquired" [1h])))
   ```

## 6. 处置

### 6.1 缓解

- 单个租户：联系租户调整客户端（同一业务操作的重试复用同一个键；不需要幂等的请求不带该头）。租户预算只影响该租户。
- 全局预算耗尽、Valkey 内存余量充足：评估调大 `idempotency.global_budget`（常驻量最多为 2 × 预算，调整前确认 Valkey 的 `maxmemory` 余量，变更走正常发布）。
- Valkey 内存紧张时不要调大预算，先按 [IotInfraValkeyMemoryHigh](../infra/iot-infra-valkey-memory-high.md) 处置。

### 6.2 修复

- 预算调整属于部署配置变更（`idempotency.*`），按正常流程发布；P1 不支持热更新。

### 6.3 回滚

- 不涉及。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | apigw 服务负责人 | 需要调整预算 | 下一个工作日 |

## 8. 事后

- 记录触发的租户与处置；持续触发时把预算调整写入容量评估（设计 §11）。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §8.6（幂等预算）、§11（容量）、§19 Q7
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
