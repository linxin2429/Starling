# Runbook：IotApigwRevocationLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwRevocationLagHigh`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw；durable `apigw-dom-token`） |
| 严重级别 | warning |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「吊销与封禁生效延迟 P99」 |
| 关联 SLO | 无（设计目标：吊销生效 P99 ≤ 5 秒） |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwRevocationLagHigh
  expr: histogram_quantile(0.99, sum by (le) (rate(iot_apigw_revocation_lag_seconds_bucket[10m]))) > 5
  for: 10m
  labels:
    severity: warning
    service: apigw
```

## 2. 含义

- 触发条件：会话吊销与 uv 生效延迟（apigw 写入成功时刻 − 事件 `occur_time`）的 P99 超过 5 秒，持续 10 分钟。桶为 0.1～1200 秒的自定义桶。
- 延迟由三段组成：iam outbox 发布延迟（200ms 轮询）、NATS 投递与 apigw 处理（含 `WAITAOF`，everysec 下最多约 1 秒）、重投退避。
- 常见原因：iam outbox 积压（`IotIamOutboxLagHigh`）；apigw 消费者 nak 重投（Valkey 写入失败、`WAITAOF` 慢）；NATS 短暂不可用后补处理；iam 与 apigw 时钟偏差（延迟被高估）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 强制下线、改密、禁用用户后，旧令牌在延迟期间仍可经 apigw 访问（后端写方法由 iam 会话复核兜底） | 看板 P99 |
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
  B -->|否| D{"apigw-dom-token 有 nak 或积压吗"}
  D -->|是| E["按 IotApigwDomainConsumerStuck 处置"]
  D -->|否| F["检查 iam 与 apigw 主机时钟"]
```

1. **分段定位**：

   ```promql
   histogram_quantile(0.99, sum by (le) (rate(iot_apigw_revocation_lag_seconds_bucket[10m])))
   max by (svc) (iot_mq_outbox_lag_seconds{svc="iam"})
   sum by (result) (increase(iot_mq_messages_handled_total{consumer="apigw-dom-token"}[15m]))
   histogram_quantile(0.99, sum by (le) (rate(iot_mq_handler_duration_seconds_bucket{consumer="apigw-dom-token"}[10m])))
   sum by (kind, result) (increase(iot_apigw_revocation_events_total[15m]))
   ```

2. **时钟**：在 iam 与 apigw 的主机上执行 `chronyc tracking`（或 `timedatectl`），偏差应远小于 1 秒。

## 6. 处置

### 6.1 缓解

- iam outbox 积压或 apigw 消费者卡住：按对应 runbook 处置；积压消化后延迟自动回落。
- 时钟偏差：修复 NTP。时钟偏差同时影响纪元恢复窗口的判定（`revocation.epoch_skew`，设计 §13 R-2）。

### 6.2 修复

- 持续偏高但各段正常：评估 Valkey 的 AOF 刷盘耗时，记录为容量改进项。

### 6.3 回滚

- 由发布引起时回滚 apigw 或 iam。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam / apigw 服务负责人 | 根因在对应服务 | 下一个工作日 |

## 8. 事后

- 确认 P99 回落到 5 秒以下并持续观察 30 分钟。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.6、§9（顺序与时间语义）
- 关联告警：[IotApigwTenantStateLagHigh](iot-apigw-tenant-state-lag-high.md)、[IotApigwDomainConsumerStuck](iot-apigw-domain-consumer-stuck.md)、[IotIamOutboxLagHigh](../iam/iot-iam-outbox-lag-high.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
