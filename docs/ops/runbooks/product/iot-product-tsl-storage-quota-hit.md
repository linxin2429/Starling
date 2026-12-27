# Runbook：IotProductTslStorageQuotaHit

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductTslStorageQuotaHit`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/product`（部署单元：product，租户用量表 `product_tenant_usage`） |
| 严重级别 | info（只在看板展示，不通知） |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（工作时间处理；本地开发环境不设值班） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「配额拒绝」「租户物模型存储占用（分位数）」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

```yaml
- alert: IotProductTslStorageQuotaHit
  expr: sum(increase(iot_product_quota_rejections_total{quota="tsl_bytes_per_tenant"}[1h])) > 0
  labels:
    severity: info
    service: product
  annotations:
    summary: "租户物模型存储达到配额"
    runbook_url: "docs/ops/runbooks/product/iot-product-tsl-storage-quota-hit.md"
```

## 2. 含义

- 租户物模型存储（`quota.tsl_bytes_per_tenant`，默认 1 GiB）的计费口径：草稿的规范文档字节；每个物模型版本的规范文档字节加该版本 `tsl.published` 存储 schema 的编码字节；每个产品（含软删除未清理的）固定 4 KiB（D14），加上解析脚本草稿与全部已发布脚本版本的源码字节（D23）。草稿的更新、导入、回溯与发布使用量超过配额时返回 `QUOTA_EXCEEDED`（metadata `quota=tsl_bytes_per_tenant`），没有副作用。
- 常见原因：租户正常增长（产品与版本多）；自动化脚本反复小改发布累积列很多的模型（每次发布都计入事件存储 schema）；反复「建产品、删除」（软删除的产品在 P4 saga 清理前仍计 4 KiB）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 该租户无法再保存更大的草稿、发布新版本或新建产品 | 审计中的被拒操作 |
| 设备 | 无（已发布的版本不受影响） | — |
| 数据 | 无 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| info | 1 个工作日 | 按复核结论 | 看板 |

## 5. 排查步骤

1. **范围**：

   ```promql
   sum by (quota) (increase(iot_product_quota_rejections_total[24h]))
   histogram_quantile(0.99, sum by (le) (rate(iot_product_tenant_tsl_usage_ratio_bucket[1h])))
   sum by (result) (increase(iot_product_tsl_publishes_total[24h]))
   sum by (result) (increase(iot_product_script_publishes_total[24h]))
   ```

2. **定位租户**（指标不带租户；本地以 `product_ro` 查询，生产经只读副本）：

   ```sql
   SELECT tenant_id, product_count, tsl_bytes, pg_size_pretty(tsl_bytes) FROM product_tenant_usage
   ORDER BY tsl_bytes DESC LIMIT 10;
   SELECT product_id, count(*) AS versions, sum(charged_bytes) FROM product_tsl_version
   WHERE tenant_id = '<租户 ID>' GROUP BY product_id ORDER BY 3 DESC LIMIT 10;
   SELECT product_id, count(*) AS versions, sum(octet_length(source)) FROM product_script_version
   WHERE tenant_id = '<租户 ID>' GROUP BY product_id ORDER BY 3 DESC LIMIT 10;
   ```

3. **审计**：按租户查询 `audit.product.thing_model_version.published` 的频率与操作者，判断是人工发布还是脚本。

## 6. 处置

### 6.1 缓解

- 正常增长：按套餐评估提高部署级配额 `quota.tsl_bytes_per_tenant`（64 MiB～64 GiB，滚动重启生效；按套餐区分的配额随 P4，P-N-16）。
- 滥用：联系租户停止高频发布；不手工改写用量表。

### 6.2 修复

- 软删除产品的字节由 P4 删除 saga 退还（P-N-11）；在此之前不手工清理。

### 6.3 回滚

- 不适用。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 工作时间复核 | 1 个工作日 |
| 2 | product 服务负责人 | 需要调整配额 | 按变更流程 |

## 8. 事后

- 无需复盘；配额调整写改动记录。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) D14、§11（`quota.*`）、§12（单租户滥用）
- 关联告警：[IotProductTslRateLimited](iot-product-tsl-rate-limited.md)
- 告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
