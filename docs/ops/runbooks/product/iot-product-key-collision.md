# Runbook：IotProductKeyCollision

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductKeyCollision`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/product`（部署单元：product，`productKey` 生成与路由表 `product_key_route`） |
| 严重级别 | warning |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「productKey 生成冲突（24 小时）」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

```yaml
- alert: IotProductKeyCollision
  expr: sum(increase(iot_product_key_collisions_total[1h])) > 0
  labels:
    severity: warning
    service: product
  annotations:
    summary: "productKey 生成冲突"
    runbook_url: "docs/ops/runbooks/product/iot-product-key-collision.md"
```

## 2. 含义

- `productKey` 为 11 位 base62（`crypto/rand` 拒绝采样），键空间约 5.2 × 10^19。路由行以 `INSERT … ON CONFLICT (product_key) DO NOTHING RETURNING id` 写入，没有返回行即冲突，在同一事务内换键重插，最多 3 次（D1）。按设计规模（2 万产品）冲突概率可以忽略，**正常恒为 0**。
- 出现冲突说明随机源或生成代码有缺陷（例如随机数退化、拒绝采样被改坏、测试用的固定键进入了生产），或路由表被异常写入。3 次都冲突时创建失败，用户得到错误。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 单次冲突自动换键，用户无感知；随机源退化时 `productKey` 可预测，`productKey` 不是机密，但会增加枚举面 | 冲突次数与创建失败的错误码 |
| 设备 | 无 | — |
| 数据 | 无；唯一约束保证不会出现重复的 `productKey` | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 1 个工作日 | 值班 IM，同时通知服务负责人 |

## 5. 排查步骤

1. **冲突次数与创建结果**：

   ```promql
   sum(increase(iot_product_key_collisions_total[24h]))
   sum by (grpc_method, grpc_code) (increase(grpc_server_handled_total{grpc_service="iot.product.v1.ProductService", grpc_method=~"CreateProduct|CopyProduct"}[1h]))
   ```

2. **最近的版本与变更**：`iot_build_info{service="product"}` 的 `version`；核对 `services/product/internal/data/route.go` 与 `productKey` 生成相关代码的最近修改。
3. **库内核对**（本地以 `product_ro` 查询平台级路由表，只读）：

   ```sql
   SELECT count(*), count(DISTINCT product_key) FROM product_key_route;
   SELECT product_key, created_at FROM product_key_route ORDER BY created_at DESC LIMIT 20;
   ```

   观察最近生成的键是否有明显规律。

## 6. 处置

### 6.1 缓解

- 随机源或代码缺陷：回滚到上一个版本。

### 6.2 修复

- 修复生成代码并补回归测试；确认没有固定键或测试注入的生成器进入生产装配。

### 6.3 回滚

- 回滚应用版本，不执行 down 迁移。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | product 服务负责人 | 告警触发 | 1 个工作日内定位 |
| 3 | 安全值班 | 怀疑随机源退化 | 立即通知 |

## 8. 事后

- 任何一次冲突都需要说明原因。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) D1、§8.3
- 告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
