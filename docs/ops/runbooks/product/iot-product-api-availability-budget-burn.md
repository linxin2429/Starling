# Runbook：IotProductApiAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductApiAvailabilityBudgetBurn`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致；快速燃烧与慢速燃烧两条规则同名） |
| 所属服务 | `services/product`（部署单元：product，`CategoryService`、`ProductService`、`ThingModelService`、`TopicClassService`、`ScriptService`） |
| 严重级别 | critical（1h / 5m 或 6h / 30m 窗口）、warning（1d / 2h 或 3d / 6h 窗口） |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）概览与依赖面板；北向入口见「IoT 平台 / API 网关 apigw」（UID `iot-apigw`） |
| 关联 SLO | 对外接口可用性：30 天内非服务端错误的调用占比 ≥ 99.9%（`deploy/observability/slo/product.yaml`） |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

五个对外服务合并计算，错误码为 `Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded`；`InvalidArgument`（如 `PRODUCT_TSL_INCOMPATIBLE`）、`FailedPrecondition`、`ResourceExhausted`（配额与限流）、`Aborted`（etag 冲突）等业务错误不计入。错误预算 0.1%。告警引用记录规则 `service:product_api_errors:ratio_rate{5m,30m,1h,2h,6h,1d,3d}`，以 1h 为例：

```yaml
- record: service:product_api_errors:ratio_rate1h
  expr: |
    sum(rate(grpc_server_handled_total{grpc_service=~"iot[.]product[.]v1[.](Category|Product|ThingModel|TopicClass|Script)Service", grpc_code=~"Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded"}[1h]))
      / sum(rate(grpc_server_handled_total{grpc_service=~"iot[.]product[.]v1[.](Category|Product|ThingModel|TopicClass|Script)Service"}[1h]))
  labels:
    service: product

- alert: IotProductApiAvailabilityBudgetBurn
  expr: |
    (
      service:product_api_errors:ratio_rate1h > (14.4 * 0.001)
        and service:product_api_errors:ratio_rate5m > (14.4 * 0.001)
    )
    or
    (
      service:product_api_errors:ratio_rate6h > (6 * 0.001)
        and service:product_api_errors:ratio_rate30m > (6 * 0.001)
    )
  labels:
    severity: critical
    service: product
- alert: IotProductApiAvailabilityBudgetBurn
  expr: |
    (
      service:product_api_errors:ratio_rate1d > (3 * 0.001)
        and service:product_api_errors:ratio_rate2h > (3 * 0.001)
    )
    or
    (
      service:product_api_errors:ratio_rate3d > (1 * 0.001)
        and service:product_api_errors:ratio_rate6h > (1 * 0.001)
    )
  labels:
    severity: warning
    service: product
```

## 2. 含义

- 北向调用经 apigw 转码到这五个服务（apigw 超时 5s，不重试）。服务端错误说明 product 或其依赖异常。
- 常见原因：PostgreSQL 不可用；iam 不可用且 authz 缓存（5 分钟）过期后鉴权 fail closed（`UNAVAILABLE`）；KMS 不可用（新建、复制、重置与查看密钥失败）；device 不可达（删除产品，device P1 接入后）；发布缺陷。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 控制台与开放接口无法管理产品、物模型与 Topic 类 | `sum by (grpc_service, grpc_method, grpc_code) (...)` |
| 设备 | 无直接影响（运行时经内部接口与下游缓存） | — |
| 数据 | 无；写操作在事务提交后才返回，失败不产生部分写入 | — |
| 外部系统 | 开放平台的自动化集成失败 | apigw 的 5xx 面板 |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按服务、方法与错误码拆分"]
  B --> C{"全部方法都失败"}
  C -->|是| D{"PostgreSQL 或 iam 异常"}
  D -->|PostgreSQL| E["恢复数据库"]
  D -->|iam| F["恢复 iam（鉴权 fail closed）"]
  C -->|否| G{"只有密钥相关方法"}
  G -->|是| H["检查 KMS 与 DEKStore"]
  G -->|否| I["按 trace 定位并检查最近发布"]
```

1. **拆分错误**：

   ```promql
   sum by (grpc_service, grpc_method, grpc_code) (rate(grpc_server_handled_total{grpc_service=~"iot[.]product[.]v1[.](Category|Product|ThingModel|TopicClass|Script)Service", grpc_code=~"Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded"}[5m]))
   sum by (result) (rate(iot_authz_decisions_total{service="product"}[5m]))
   sum by (pool, result) (rate(iot_db_tx_total{service="product"}[5m]))
   ```

2. **日志与追踪**：

   ```logql
   {service_name="product"} | level="ERROR"
   ```

   ```traceql
   { resource.service.name = "product" && name =~ "product\\..*" && status = error }
   ```

3. **依赖**：`curl -s http://127.0.0.1:19093/readyz`；iam 的 `/readyz`（19091）；`make logs S=product`。

## 6. 处置

### 6.1 缓解

- PostgreSQL 故障：按数据库 runbook 恢复。
- iam 故障：按 iam 的 runbook 恢复；authz 缓存过期后 product 的用户与应用请求返回 `UNAVAILABLE`，内部接口不受影响（服务主体按本地白名单判定）。
- KMS 故障：恢复 KMS；其他接口不受影响。
- 发布缺陷：回滚应用版本。

### 6.2 修复

- 按根因修复；确认 `service:product_api_errors:ratio_rate5m` 回落。

### 6.3 回滚

- 回滚应用版本，不执行 down 迁移（设计 §18）。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | product 服务负责人 | critical 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | critical 30 分钟内未缓解 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 记录本次消耗的错误预算；critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) §13、§15
- 关联 runbook：[apigw 可用性燃烧率](../apigw/iot-apigw-availability-budget-burn.md)、[iam 内部 RPC 可用性](../iam/iot-iam-internal-availability-budget-burn.md)
- SLO 规格：`deploy/observability/slo/product.yaml`；告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
