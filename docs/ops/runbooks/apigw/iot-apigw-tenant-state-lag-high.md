# Runbook：IotApigwTenantStateLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwTenantStateLagHigh`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw；durable `apigw-dom-tenant`） |
| 严重级别 | warning |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「吊销与封禁生效延迟 P99」 |
| 关联 SLO | 无（设计目标：租户状态生效 P99 ≤ 5 秒） |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwTenantStateLagHigh
  expr: histogram_quantile(0.99, sum by (le) (rate(iot_apigw_tenant_state_lag_seconds_bucket[10m]))) > 5
  for: 10m
  labels:
    severity: warning
    service: apigw
```

## 2. 含义

- 触发条件：租户新建、停用、启用事件的生效延迟（Valkey 写入成功时刻 − `occur_time`，只观测 `applied`）P99 超过 5 秒，持续 10 分钟。
- 常见原因：iam outbox 积压；`apigw-dom-tenant` nak 重投（退避 1s～30s，重投几次就会超过 5 秒）；NATS 恢复后补处理积压；时钟偏差。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 停用的租户在延迟期间仍可访问；启用的租户仍被拒（`TENANT_DISABLED`）；新租户的首批请求触发重建等待 | 看板 P99、访问日志 `error_reason="TENANT_DISABLED"` |
| 设备 | 无 | — |
| 数据 | 无丢失 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"iam outbox 延迟高吗"}
  B -->|是| C["按 iam 的 IotIamOutboxLagHigh 处置"]
  B -->|否| D{"apigw-dom-tenant 有 nak 或积压吗"}
  D -->|是| E["按 IotApigwDomainConsumerStuck 处置"]
  D -->|否| F["检查时钟偏差"]
```

1. **分段定位**：

   ```promql
   histogram_quantile(0.99, sum by (le) (rate(iot_apigw_tenant_state_lag_seconds_bucket[10m])))
   max by (svc) (iot_mq_outbox_lag_seconds{svc="iam"})
   sum by (result) (increase(iot_mq_messages_handled_total{consumer="apigw-dom-tenant"}[15m]))
   sum by (result) (increase(iot_apigw_tenant_state_events_total[15m]))
   ```

2. 时钟检查同 [IotApigwRevocationLagHigh](iot-apigw-revocation-lag-high.md) 第 5 节。

## 6. 处置

### 6.1 缓解

- 按根因处置 iam outbox 或 apigw 消费者；需要让某个停用立即生效时，在 iam 恢复正常后按[状态表恢复](state-table-recovery.md) 第 4 节删除封禁哈希触发全量重建（期间已认证请求 503，执行前确认 iam 可用）。

### 6.2 修复

- 同 [IotApigwRevocationLagHigh](iot-apigw-revocation-lag-high.md)。

### 6.3 回滚

- 由发布引起时回滚 apigw 或 iam。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam / apigw 服务负责人 | 根因在对应服务 | 下一个工作日 |

## 8. 事后

- 确认 P99 回落到 5 秒以下；核对延迟期间停用的租户已生效。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.7、§9
- 关联告警：[IotApigwRevocationLagHigh](iot-apigw-revocation-lag-high.md)、[IotApigwDomainConsumerStuck](iot-apigw-domain-consumer-stuck.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
