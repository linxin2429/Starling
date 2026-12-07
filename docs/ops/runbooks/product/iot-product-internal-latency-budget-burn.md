# Runbook：IotProductInternalLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductInternalLatencyBudgetBurn`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致；快速燃烧与慢速燃烧两条规则同名） |
| 所属服务 | `services/product`（部署单元：product，`InternalService`） |
| 严重级别 | critical（1h / 5m 或 6h / 30m 窗口）、warning（1d / 2h 或 3d / 6h 窗口） |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「内部接口 P99 耗时（按方法）」与依赖面板 |
| 关联 SLO | 内部接口延迟：30 天内耗时 ≤ 100ms 的 `InternalService` 调用占比 ≥ 99%（`deploy/observability/slo/product.yaml`） |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

100ms 是告警口径，比 G6 的设计目标（P99 < 20ms）宽，留出余量；设计目标由 T5 基准测试与 P5 压测验证。错误预算 1%。告警引用记录规则 `service:product_internal_slow:ratio_rate{5m,30m,1h,2h,6h,1d,3d}`，以 1h 为例：

```yaml
- record: service:product_internal_slow:ratio_rate1h
  expr: |
    1 - sum(rate(grpc_server_handling_seconds_bucket{grpc_service="iot.product.v1.InternalService", le="0.1"}[1h]))
      / sum(rate(grpc_server_handling_seconds_count{grpc_service="iot.product.v1.InternalService"}[1h]))
  labels:
    service: product

- alert: IotProductInternalLatencyBudgetBurn
  expr: |
    (
      service:product_internal_slow:ratio_rate1h > (14.4 * 0.01)
        and service:product_internal_slow:ratio_rate5m > (14.4 * 0.01)
    )
    or
    (
      service:product_internal_slow:ratio_rate6h > (6 * 0.01)
        and service:product_internal_slow:ratio_rate30m > (6 * 0.01)
    )
  labels:
    severity: critical
    service: product
- alert: IotProductInternalLatencyBudgetBurn
  expr: |
    (
      service:product_internal_slow:ratio_rate1d > (3 * 0.01)
        and service:product_internal_slow:ratio_rate2h > (3 * 0.01)
    )
    or
    (
      service:product_internal_slow:ratio_rate3d > (1 * 0.01)
        and service:product_internal_slow:ratio_rate6h > (1 * 0.01)
    )
  labels:
    severity: warning
    service: product
```

## 2. 含义

- 内部接口每次是一次主键查询加一次范围查询（`ResolveProductConfig` 读产品与 Topic 类），`ResolveThingModel` 读一个版本文档（≤ 512 KiB）。慢说明数据库或回源量异常。
- 常见原因：下游副本批量重启或 NATS 滚动重启后的回源尖峰（每副本限速 50 次/秒，设计 §12「NATS 重连」）；数据库慢查询或锁等待（与发布事务争用产品行）；连接池等待；大物模型的版本文档读取。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 下游回源变慢：设备认证、上报处理与数据写入的尾延迟上升；超过调用方超时（1s，`ResolveThingModel` 2s）即变为失败 | 内部接口 P99 面板 |
| 设备 | 新连接与动态注册变慢 | — |
| 数据 | 无 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"调用量是否突增"}
  B -->|是| C["定位调用方：下游批量重启或 NATS 重连"]
  B -->|否| D{"连接池是否有等待"}
  D -->|是| E["扩容副本或连接池"]
  D -->|否| F["慢查询与锁等待"]
```

1. **调用量与耗时**：

   ```promql
   sum by (caller, method) (rate(iot_product_internal_calls_total{result="allowed"}[5m]))
   histogram_quantile(0.99, sum by (le, grpc_method) (rate(grpc_server_handling_seconds_bucket{grpc_service="iot.product.v1.InternalService"}[5m])))
   sum by (job, result) (rate(iot_productclient_refreshes_total[5m]))
   sum by (job, reason) (increase(iot_productclient_broadcast_resets_total[30m]))
   rate(iot_db_pool_empty_acquire_wait_seconds_total{service="product"}[5m])
   ```

2. **慢查询**（本地以 `product_ro` 账号查看，或经 postgres-exporter）：

   ```sql
   SELECT calls, mean_exec_time, left(query, 120) FROM pg_stat_statements
   WHERE query ILIKE '%product%' ORDER BY mean_exec_time DESC LIMIT 10;
   ```

3. **追踪**：

   ```traceql
   { resource.service.name = "product" && name =~ "product.Resolve.*" && duration > 100ms }
   ```

## 6. 处置

### 6.1 缓解

- 回源尖峰：确认是下游批量重启或 NATS 重连引起时，扩容 product 副本；尖峰随待复核条目刷新完而结束（活跃产品 ÷ 50/s）。
- 连接池等待：扩容 PgBouncer 连接池或 product 副本。
- 锁等待：确认是否有租户在高频发布物模型（`iot_product_tsl_publishes_total`、`IotProductTslRateLimited`）。

### 6.2 修复

- 慢查询按执行计划补索引（新迁移，不改已合入的迁移）；回源量长期偏高时评估下游的 TTL 与限速参数。

### 6.3 回滚

- 由发布引起时回滚应用版本。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | product 服务负责人 | critical 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | 数据库容量问题 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 记录本次消耗的错误预算；critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) §6.3、§12（容量评估）、§15
- 关联告警：[IotProductInternalAvailabilityBudgetBurn](iot-product-internal-availability-budget-burn.md)
- SLO 规格：`deploy/observability/slo/product.yaml`；告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
