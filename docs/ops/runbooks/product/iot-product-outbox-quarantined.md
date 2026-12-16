# Runbook：IotProductOutboxQuarantined

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductOutboxQuarantined`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/product`（部署单元：product，后台组件 outbox relay，leader 键 `outbox.product`） |
| 严重级别 | warning |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「outbox 待发布与隔离」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

```yaml
- alert: IotProductOutboxQuarantined
  expr: max by (svc) (iot_mq_outbox_dead_records{svc="product"}) > 0
  labels:
    severity: warning
    service: product
  annotations:
    summary: "product outbox 有被隔离的记录"
    runbook_url: "docs/ops/runbooks/product/iot-product-outbox-quarantined.md"
```

## 2. 含义

- `mq_outbox` 中存在 `dead_at` 非空、尚未发布的记录。隔离条件（`pkg/mq/outbox`）：发布遇到永久错误（事件不合法、记录损坏、超过 NATS `max_payload` 或 stream 单条消息上限），或配置了 `outbox.max_attempts` 且累计失败达到该次数（product 默认不配置）。隔离的记录不再自动重试，后续记录照常发布。
- `tsl.published` 的大小由发布预算保证小于 512 KiB（设计第 10 节，T3 的事件大小测试守护），正常不会超过 1MB 的 `max_payload`；出现与大小相关的隔离说明上限被调小或预算逻辑有缺陷。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 被隔离的事件没有送达：`product.changed` 未送达时下游缓存最长 5 分钟（TTL）后自愈；`product.deleted` 未送达时 device 不会写产品墓碑（P1 起）；`tsl.published` 未送达时 data 不建列（data-writer 遇到缺列会经 `ResolveStorageSchema` 补 DDL）；`audit.product.*` 未送达时审计缺失 | 隔离记录的 `subject` |
| 设备 | 间接 | — |
| 数据 | 事件保留在库中，修复后可放回 | `mq_outbox.dead_at` |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时内完成影响评估与补偿 | 值班 IM，同时通知服务负责人 |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按授权租户查询隔离记录与脱敏日志"]
  B --> C{"是否 product.deleted 或 audit"}
  C -->|是| D["评估补偿：设备墓碑、审计缺失"]
  C -->|否| E["product.changed / tsl.published 有兜底"]
  D --> F{"根因能否修复"}
  E --> F
  F -->|是| G["修复后放回发布队列"]
  F -->|否| H["保留原行并升级给负责人评估补偿"]
```

1. **确认数量与日志**：

   ```promql
   max by (svc) (iot_mq_outbox_dead_records{svc="product"})
   ```

   ```logql
   {service_name="product"} |= "outbox 记录无法发布，已隔离"
   ```

2. 用 `product_ro` 只读账号连接 `iot_product`，在 psql 中通过 `-v tenant_id="$tenant_id"` 传入获授权的租户。`mq_outbox` 不启用 RLS，按租户限定查询，结合记录 ID 在受控环境核对脱敏日志。

   ```sql
   SELECT id, subject, attempts, created_at, dead_at, octet_length(payload) AS bytes
   FROM mq_outbox
   WHERE tenant_id = :'tenant_id'::uuid AND published_at IS NULL AND dead_at IS NOT NULL
   ORDER BY dead_at, id LIMIT 100;
   ```

## 6. 处置

### 6.1 缓解

- `product.changed`：下游缓存 TTL 到期后自愈；需要立即生效时对该产品做一次无害的更新（产生新事件）。
- `tsl.published`：data-writer 的补偿路径会回源 `ResolveStorageSchema`；放回后 DDL 幂等。
- `audit.product.*`：审计暂缺，放回后补齐。

### 6.2 修复

1. 修复根因并确认发布链路可用。按 [iotctl 手册第 14 节](../../iotctl.md#14-恢复已隔离的-outbox-事件) 配置 `product_app` 到 `iot_product` 的专用连接和口令文件。作业系统提供已审批的租户、事件 ID 和操作人。先运行预览。

   ```bash
   iotctl outbox requeue --service product --tenant-id "$tenant_id" --id "$mid"
   ```

2. 确认 `matched`、事件 ID 和隔离时间属于此次处置范围，再执行并留存 JSON。`requeued` 只表示放回数量。

   ```bash
   iotctl outbox requeue --service product --tenant-id "$tenant_id" --id "$mid" --execute --operator "$operator"
   ```

3. 核对目标事件的 `published_at`、`iot_mq_outbox_dead_records`、`iot_mq_outbox_relayed_total` 和消费端按原 mid 处理的结果。记录仍隔离或事件无效时保留原行，升级给服务负责人评估补偿。禁止手工更新或删除隔离记录。

### 6.3 回滚

- product 发布引入的缺陷：回滚应用版本后放回记录。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | product 服务负责人 | 需要放回记录或评估事件补偿 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 隔离由代码缺陷引起时补回归测试。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) §10（事件与大小上界）、§13
- 关联告警：[IotProductOutboxLagHigh](iot-product-outbox-lag-high.md)；同类手册：[iam outbox 隔离](../iam/iot-iam-outbox-quarantined.md)
- 告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
