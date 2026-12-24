# Runbook：IotProductInternalAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductInternalAvailabilityBudgetBurn`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致；快速燃烧与慢速燃烧两条规则同名） |
| 所属服务 | `services/product`（部署单元：product，`InternalService`） |
| 严重级别 | critical（1h / 5m 或 6h / 30m 窗口）、warning（1d / 2h 或 3d / 6h 窗口） |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）概览、内部接口与依赖面板 |
| 关联 SLO | 内部接口可用性：30 天内非服务端错误的 `InternalService` 调用占比 ≥ 99.9%（`deploy/observability/slo/product.yaml`） |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

`InternalService` 的五个方法（`ResolveProductConfig`、`ResolveThingModel`、`ResolveStorageSchema`、`VerifyProductSignature`、`ResolveProductScript`）合并计算；错误码为 `Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded`，`PermissionDenied`、`NotFound`（如 `PRODUCT_NOT_FOUND`、`PRODUCT_TSL_NOT_PUBLISHED`）不计为错误。错误预算 0.1%。规则手写，窗口与倍数取 Sloth 默认（google-30d）。

告警引用记录规则 `service:product_internal_errors:ratio_rate{5m,30m,1h,2h,6h,1d,3d}`，各窗口只有区间不同，以 1h 为例：

```yaml
- record: service:product_internal_errors:ratio_rate1h
  expr: |
    sum(rate(grpc_server_handled_total{grpc_service="iot.product.v1.InternalService", grpc_code=~"Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded"}[1h]))
      / sum(rate(grpc_server_handled_total{grpc_service="iot.product.v1.InternalService"}[1h]))
  labels:
    service: product

- alert: IotProductInternalAvailabilityBudgetBurn
  expr: |
    (
      service:product_internal_errors:ratio_rate1h > (14.4 * 0.001)
        and service:product_internal_errors:ratio_rate5m > (14.4 * 0.001)
    )
    or
    (
      service:product_internal_errors:ratio_rate6h > (6 * 0.001)
        and service:product_internal_errors:ratio_rate30m > (6 * 0.001)
    )
  labels:
    severity: critical
    service: product
  annotations:
    summary: "product 内部接口可用性错误预算快速消耗"
    runbook_url: "docs/ops/runbooks/product/iot-product-internal-availability-budget-burn.md"
- alert: IotProductInternalAvailabilityBudgetBurn
  expr: |
    (
      service:product_internal_errors:ratio_rate1d > (3 * 0.001)
        and service:product_internal_errors:ratio_rate2h > (3 * 0.001)
    )
    or
    (
      service:product_internal_errors:ratio_rate3d > (1 * 0.001)
        and service:product_internal_errors:ratio_rate6h > (1 * 0.001)
    )
  labels:
    severity: warning
    service: product
  annotations:
    summary: "product 内部接口可用性错误预算持续消耗"
    runbook_url: "docs/ops/runbooks/product/iot-product-internal-availability-budget-burn.md"
```

## 2. 含义

- 内部接口是下游服务（device、connector、processor、command、data）读取产品配置、物模型与存储 schema 的权威来源，也是动态注册签名校验的唯一入口。下游经 `pkg/productclient` 在进程内缓存（TTL 5 分钟），调用方只对 `UNAVAILABLE` 重试；内部接口只读主库，不能用只读副本分担（设计 §9.2、§13）。
- 常见原因：PostgreSQL 不可用或连接池耗尽（`ResolveProductConfig` 在 REPEATABLE READ 只读事务中组装）；KMS 不可用（只影响 `VerifyProductSignature`，DEK 未缓存时返回 `UNAVAILABLE`）；发布缺陷。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 缓存过期或未缓存的产品：设备认证、上报校验、指令下发与数据写入在下游按各自的错误语义失败（connector 认证返回 503 类，processor NAK 重试） | `sum by (grpc_method, grpc_code) (...)` |
| 设备 | 新上线或 TTL 过期产品下的设备连接与动态注册失败 | `VerifyProductSignature` 的错误率 |
| 数据 | 不丢失；data-writer 补偿回源失败时消息重试 | — |
| 外部系统 | 无直接影响 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按方法与错误码拆分"]
  B --> C{"只有 VerifyProductSignature 失败"}
  C -->|是| D["检查 KMS 与 DEKStore"]
  C -->|否| E{"PostgreSQL 是否正常"}
  E -->|否| F["恢复数据库或连接池"]
  E -->|是| G["检查最近发布并按 trace 定位"]
```

1. **拆分错误**：

   ```promql
   sum by (grpc_method, grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.product.v1.InternalService", grpc_code!="OK"}[5m]))
   sum by (caller, method, result) (rate(iot_product_internal_calls_total[5m]))
   sum by (pool, result) (rate(iot_db_tx_total{service="product"}[5m]))
   max by (instance, pool) (iot_db_pool_acquired_conns{service="product"}) / max by (instance, pool) (iot_db_pool_max_conns{service="product"})
   ```

2. **日志与追踪**：

   ```logql
   {service_name="product"} | method=~"/iot.product.v1.InternalService/.*" | level="ERROR"
   ```

   ```traceql
   { resource.service.name = "product" && name =~ "product.(ResolveProductConfig|ResolveThingModel|ResolveStorageSchema|VerifyProductSignature|ResolveProductScript)" && status = error }
   ```

3. **依赖**：`curl -s http://127.0.0.1:19093/readyz`（本地）查看 PostgreSQL 与 NATS 检查；KMS 本地为 `local` 密钥环（随进程加载，不会不可用），Transit 环境检查 OpenBao / Vault 的可用性与 product 的 token。

## 6. 处置

### 6.1 缓解

- PostgreSQL 故障：按数据库 runbook 恢复；下游缓存在 TTL 内继续使用已缓存的配置。
- 连接池耗尽：扩容 product 副本或 PgBouncer 连接池；排查慢查询（`pg_stat_statements`）。
- KMS 故障：恢复 KMS；期间 DEK 未缓存的签名校验失败，不要把 `UNAVAILABLE` 伪装为 `valid=false`。
- 发布缺陷：回滚应用版本。

### 6.2 修复

- 按根因修复；确认 `service:product_internal_errors:ratio_rate5m` 回落。

### 6.3 回滚

- 回滚应用版本，不执行 down 迁移（设计 §18）。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | product 服务负责人 | critical 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | critical 30 分钟内未缓解，或多个下游服务同时受影响 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 记录本次消耗的错误预算；critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) §6.3、§9.2、§13、§15
- 关联告警：[IotProductInternalLatencyBudgetBurn](iot-product-internal-latency-budget-burn.md)
- SLO 规格：`deploy/observability/slo/product.yaml`；告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
