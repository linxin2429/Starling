# Runbook：IotProductTslRateLimited

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductTslRateLimited`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/product`（部署单元：product，限流器 `product_tsl_compute`、`product_tsl_publish`、`product_script_draft`、`product_script_publish`） |
| 严重级别 | info（只在看板展示，不通知） |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（工作时间处理；本地开发环境不设值班） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「物模型与解析脚本限流」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

```yaml
- alert: IotProductTslRateLimited
  expr: sum by (limiter) (increase(iot_ratelimit_requests_total{limiter=~"product_(tsl|script)_.*", result="limited"}[10m])) > 50
  labels:
    severity: info
    service: product
  annotations:
    summary: "物模型或解析脚本操作被限流"
    runbook_url: "docs/ops/runbooks/product/iot-product-tsl-rate-limited.md"
```

## 2. 含义

- 解析、校验与规划物模型的操作（草稿的更新、导入、回溯，试算 `CheckThingModelDraft`，发布）按租户在每个副本内限流：`ratelimit.tsl_compute` 默认每秒 2 次、突发 10；发布另有 `ratelimit.tsl_publish` 默认每分钟 10 次（D14）。超出返回 `RATE_LIMITED`（`RESOURCE_EXHAUSTED`，metadata `retry_after_ms`），在事务之前判定，没有副作用。
- 目的：1000 个属性的解析与规划约 50ms，不限流时一个只读用户以 apigw 用户层限额调用试算就能占满 product 的 CPU，拖慢全平台依赖的内部接口（设计 §12「单租户滥用」）。
- 解析脚本草稿和发布分别检查 `ratelimit.script_draft` 与 `ratelimit.script_publish`。调试时核对脚本池是否过载，切勿把源码或输入输出写入工单。
- 10 分钟内超过 50 次说明有租户在高频调用：控制台的自动试算过于频繁、批量自动化脚本，或滥用。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 被限流的租户需要按 `Retry-After` 重试；其他租户不受影响 | apigw 访问日志的 `tenant_id` 与 429 |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | 自动化集成需要处理 429 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| info | 1 个工作日 | 按复核结论 | 看板 |

## 5. 排查步骤

1. **限流器与放行量**：

   ```promql
   sum by (limiter, result) (rate(iot_ratelimit_requests_total{limiter=~"product_(tsl|script)_.*"}[5m]))
   sum by (grpc_method) (rate(grpc_server_handled_total{grpc_service="iot.product.v1.ThingModelService", grpc_code="ResourceExhausted"}[5m]))
   ```

2. **定位租户**：apigw 的访问日志带 `tenant_id`：

   ```logql
   {service_name="apigw"} | json | status = 429 | path =~ "/api/v1/products/.*/thingModelDraft.*"
   ```

3. **审计**：按租户查询草稿更新与发布的审计（`source = "product"`），判断是人工还是脚本。

## 6. 处置

### 6.1 缓解

- 批量自动化：与租户确认，建议降低频率或合并修改后一次发布。
- 滥用：在 apigw 侧收紧该租户或应用的限额（iam 的应用限流配置）。

### 6.2 修复

- 普遍偏紧时评估调整 `ratelimit.tsl_compute` / `ratelimit.tsl_publish`（部署级配置，滚动重启生效），同时核对 CPU 余量。

### 6.3 回滚

- 不适用。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 工作时间复核 | 1 个工作日 |
| 2 | product 服务负责人 | 需要调整限额 | 按变更流程 |

## 8. 事后

- 无需复盘；限额调整写改动记录。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) D14、§11（`ratelimit.*`）、§12
- 关联告警：[IotProductTslStorageQuotaHit](iot-product-tsl-storage-quota-hit.md)
- 告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
