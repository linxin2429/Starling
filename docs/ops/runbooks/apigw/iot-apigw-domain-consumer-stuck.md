# Runbook：IotApigwDomainConsumerStuck / IotApigwDomainConsumerNak

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwDomainConsumerStuck`、`IotApigwDomainConsumerNak`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw；durable `apigw-dom-token`、`apigw-dom-tenant`） |
| 严重级别 | Stuck：critical；Nak：warning |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「NATS 连接与消费积压」「消费处理、DLQ 与 durable 确保」 |
| 关联 SLO | 无（吊销与封禁生效延迟，见 [IotApigwRevocationLagHigh](iot-apigw-revocation-lag-high.md)） |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwDomainConsumerStuck
  expr: |
    (
      max by (consumer) (iot_mq_consumer_pending_messages{consumer=~"apigw-dom-.*"})
        + max by (consumer) (iot_mq_consumer_ack_pending_messages{consumer=~"apigw-dom-.*"})
    ) > 0
    or sum by (consumer) (increase(iot_mq_consumer_ensure_errors_total{consumer=~"apigw-dom-.*"}[5m])) > 0
  for: 2m
  labels:
    severity: critical
    service: apigw

- alert: IotApigwDomainConsumerNak
  expr: sum by (consumer) (increase(iot_mq_messages_handled_total{consumer=~"apigw-dom-.*", result="nak"}[5m])) > 0
  labels:
    severity: warning
    service: apigw
```

## 2. 含义

- Stuck：两个 durable 的事件量很小，正常在毫秒级被 ack；连续 2 分钟有未投递（pending）或已投递未确认（ack pending）的消息，或 durable 确保（查询、缺口回调、创建）持续失败，说明吊销或封禁没有生效。两个 gauge 由各副本上报同一个值，按 consumer 取 max 后相加。
- Nak：处理失败、消息退避重投。`apigw-dom-token` 退避 1s～5s、最多 500 次（覆盖 `revocation.entry_ttl` 20 分钟）；`apigw-dom-tenant` 退避 1s～30s、最多 240 次（约 1～2 小时）；之后转入 DLQ（[IotApigwConsumerDLQ](iot-apigw-consumer-dlq.md)）。nak 计数没有预置，第一次 nak 只创建序列，重投后的再次 nak 才触发告警。
- 常见原因：Valkey 写入失败或 `WAITAOF` 计数不足（AOF 关闭、副本少于 `state_store.durable_replicas`、内存写满）；NATS 不可用或 apigw 的 NATS 授权缺项（durable 确保失败）；处理超时。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | `apigw-dom-token` 卡住：被强制下线、改密的会话仍可经 apigw 访问（后端写方法由 iam 会话复核兜底）；`apigw-dom-tenant` 卡住：停用的租户仍可访问，启用的租户仍被拒 | 看板「吊销与封禁生效延迟 P99」 |
| 设备 | 无 | — |
| 数据 | 事件保留在 NATS 中，恢复后补处理；吊销事件超过 20 分钟后视为过期跳过（受影响的令牌已过期） | `iot_apigw_revocation_events_total{result="expired"}` |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical（Stuck） | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知 apigw 负责人 |
| warning（Nak） | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"durable 确保失败在增长吗"}
  B -->|是| C["查 NATS 连接与 apigw 的 NATS 授权<br/>日志中的确保错误"]
  B -->|否| D{"Valkey 写入失败在增长吗"}
  D -->|是| E["按 IotApigwStateStoreUnavailable 处置"]
  D -->|否| F["查处理错误日志与处理耗时"]
```

1. **指标**：

   ```promql
   max by (consumer) (iot_mq_consumer_pending_messages{consumer=~"apigw-dom-.*"})
   max by (consumer) (iot_mq_consumer_ack_pending_messages{consumer=~"apigw-dom-.*"})
   sum by (consumer, result) (increase(iot_mq_messages_handled_total{consumer=~"apigw-dom-.*"}[15m]))
   sum by (consumer) (increase(iot_mq_consumer_ensure_errors_total{consumer=~"apigw-dom-.*"}[15m]))
   sum by (op) (rate(iot_apigw_state_store_errors_total[5m]))
   min by (instance) (iot_mq_connected{service="apigw"})
   ```

2. **日志**（Loki）：

   ```logql
   {service_name="apigw"} | json | consumer=~"apigw-dom-.*" | level=~"WARN|ERROR"
   {service_name="apigw"} |= "连接 NATS 或校验 stream 失败"
   ```

3. **NATS 侧**（本地）：

   ```bash
   C="docker compose --project-directory deploy/compose --env-file deploy/compose/.env"
   $C run --rm nats-box nats consumer info DOMAIN apigw-dom-token
   $C run --rm nats-box nats consumer info DOMAIN apigw-dom-tenant
   # 权限违规（apigw 服务连接不应有任何违规；排除 make smoke 用 NATS CLI 做的拒绝验证）
   $C logs --no-log-prefix nats | grep -E '(Publish|Subscription) Violation' | grep 'user:apigw' | grep -v 'NATS CLI' | tail
   ```

4. **WAITAOF**：以 apigw 用户执行 `WAITAOF 1 0 1000`（命令见 [IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md) 第 5 节），本地计数应为 1。

## 6. 处置

### 6.1 缓解

- Valkey 原因：按 [IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md) 处置；恢复后积压自动消化，不要手动删除或重建 durable（删除 durable 会触发缺口处置：覆盖纪元、删除封禁表标记）。
- NATS 授权缺项：对照 `deploy/nats/nats-server.conf` 的 `APIGW_PERMISSIONS` 与设计 §9 的清单修正后重载 NATS。
- NATS 不可用：恢复 NATS；apigw 自动重连，durable 追平。
- 处理错误（非 Valkey）：消息会在重投耗尽后转入 DLQ 并自动处置；定位缺陷后修复。

### 6.2 修复

- 配置或授权问题按正常流程修复（改动记录 → `make up && make smoke` → 提交）。

### 6.3 回滚

- 由 apigw 发布引起的处理错误：回滚 apigw 版本。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | 平台基础设施组 | Valkey 或 NATS 故障 | 接到通知后 15 分钟内响应 |
| 3 | apigw 服务负责人 | 依赖正常但仍卡住 | 接到通知后 15 分钟内响应 |

## 8. 事后

- 确认两个 durable 的 pending 与 ack pending 归零并持续观察 30 分钟。
- 卡住超过 20 分钟的吊销：期间被强制下线的会话已在令牌过期后失效；记录受影响的时间窗口。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.6、§5.7、§9（消费者配置与 NATS 授权）、§12
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
