# Runbook：IotApigwStateStoreUnavailable

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwStateStoreUnavailable`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | critical |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）依赖行「Valkey 状态读写错误」「Valkey 连接池」「Valkey 内存」 |
| 关联 SLO | 读取失败时已认证请求 503，连带触发 [可用性 SLO](iot-apigw-availability-budget-burn.md) |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwStateStoreUnavailable
  expr: sum by (op) (rate(iot_apigw_state_store_errors_total[1m])) > 0
  for: 1m
  labels:
    severity: critical
    service: apigw
  annotations:
    summary: "apigw 状态存储读写失败"
    runbook_url: "docs/ops/runbooks/apigw/iot-apigw-state-store-unavailable.md"
```

## 2. 含义

- 触发条件：Valkey 状态读写（吊销表、纪元、租户封禁哈希）失败、单次调用超过 200ms，或 `WAITAOF` 的本地 / 副本计数不足，持续 1 分钟以上。`op` 区分读写。
- 读取失败（`op="read"`）：已认证请求（JWT 与 AK）一律 503（fail closed），匿名路由（登录、刷新）可用；限流同时降级到进程内（[IotApigwRateLimitFallback](iot-apigw-rate-limit-fallback.md)）。
- 写入失败（`op="write"`）：吊销与封禁事件不 ack、退避重投（消费者卡住，[IotApigwDomainConsumerStuck](iot-apigw-domain-consumer-stuck.md)）；纪元覆盖与重建失败。**只有写入失败而读取正常时，优先检查 Valkey 内存是否写满**：`noeviction` 下写满不会让 `redis_up` 变为 0，读取照常成功，新吊销的会话在恢复前仍能通过 apigw（fail open，后端写方法由 iam 会话复核兜底）。
- 常见原因：Valkey 宕机或重启；内存写满；AOF 被关闭（`WAITAOF` 直接报错）；副本数少于 `state_store.durable_replicas`；网络抖动或 Valkey 延迟超过 200ms；apigw 的 Valkey 口令或 ACL 错误。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 读取失败：全部租户的已认证请求 503；写入失败：吊销、停用不生效 | `sum by (code) (rate(iot_http_requests_total{service="apigw"}[5m]))` |
| 设备 | 不直接影响 | — |
| 数据 | 吊销与封禁事件在 NATS 中等待重投（吊销重投覆盖 20 分钟，超过即视为过期跳过；租户事件约 1～2 小时后转入 DLQ 并自动重建） | `iot_mq_consumer_ack_pending_messages{consumer=~"apigw-dom-.*"}` |
| 外部系统 | OpenAPI 调用方得到 503 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知 apigw 负责人与平台基础设施组 |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"redis_up 是否为 0"}
  B -->|是| C["按 IotInfraValkeyDown 恢复"]
  B -->|否| D{"只有 op=write 增长"}
  D -->|是| E{"内存使用率接近 100%"}
  E -->|是| F["按 IotInfraValkeyMemoryHigh 释放内存"]
  E -->|否| G["检查 appendonly 与副本数<br/>WAITAOF 计数"]
  D -->|否| H["检查 Valkey 延迟、ACL 与网络"]
  F --> I["恢复后执行 reset-epoch<br/>回放吊销 DLQ"]
```

1. **确认读写与依赖**：

   ```promql
   sum by (op) (rate(iot_apigw_state_store_errors_total[5m]))
   redis_up
   max by (instance) (redis_memory_used_bytes) / max by (instance) (redis_memory_max_bytes > 0)
   sum by (pool) (rate(iot_cache_pool_timeouts_total{service="apigw"}[5m]))
   max by (consumer) (iot_mq_consumer_ack_pending_messages{consumer=~"apigw-dom-.*"})
   ```

2. **日志**（Loki）：消费者 nak 的原因与 503 请求：

   ```logql
   {service_name="apigw"} | json | consumer=~"apigw-dom-.*" | level=~"WARN|ERROR"
   sum by (error_reason) (count_over_time({service_name="apigw"} | json | status = 503 [5m]))
   ```

3. **检查 Valkey**（本地）：

   ```bash
   C="docker compose --project-directory deploy/compose --env-file deploy/compose/.env"
   $C exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" INFO memory | grep -E "used_memory_human|maxmemory_human|maxmemory_policy"'
   $C exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" CONFIG GET appendonly'
   $C exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" INFO replication'
   $C exec valkey sh -c 'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" ACL LOG 10'
   # 以 apigw 用户确认 WAITAOF 可用（返回「本地计数 副本计数」，本地应为 1）
   $C exec valkey sh -c 'valkey-cli --no-auth-warning --user apigw -a "$IOT_VALKEY_APIGW_PASSWORD" WAITAOF 1 0 1000'
   ```

## 6. 处置

### 6.1 缓解

- Valkey 不可用：按 [IotInfraValkeyDown](../infra/iot-infra-valkey-down.md) 恢复。恢复后 apigw 自动回到正常路径；若 Valkey 以空数据恢复，纪元与封禁表丢失后由 apigw 自动处置（纪元初始化，封禁表 503 后重建），同时会有 [IotApigwRevocationEpochReset](iot-apigw-revocation-epoch-reset.md)。
- 内存写满：按 [IotInfraValkeyMemoryHigh](../infra/iot-infra-valkey-memory-high.md) 释放内存。如果是 apigw 的幂等记录占满，可以删除 `iot:apigw:idem:*`（只失去去重，不影响安全）。释放后依次：
  1. 执行 `apigw revocation reset-epoch`（[状态表恢复](state-table-recovery.md) 第 2 节），使写满期间可能漏写的吊销由纪元兜底；
  2. 回放 `dlq.apigw.apigw-dom-token` 中的吊销消息（[IotApigwConsumerDLQ](iot-apigw-consumer-dlq.md)）。
- AOF 关闭或副本不足（`WAITAOF` 计数不足）：恢复 `appendonly yes`、补齐副本，或在拓扑确实变更时按设计 §19 Q1 调整 `state_store.durable_replicas`（变更走评审，不得为消除告警而调低）。
- ACL 错误：核对 apigw 的 `cache.username`（`apigw`）、`IOT_APIGW_CACHE__PASSWORD_FILE` 与 `deploy/valkey/start.sh` 的 apigw 用户一致。
- 不要把 Valkey 计入就绪或放宽 200ms 上限：前者会让匿名路由也不可用，后者会让 Valkey 黑洞时请求超时为 504。

### 6.2 修复

- Valkey 容量或拓扑问题记录为容量改进项（设计 §19 Q7、附录 A G-N-9）。

### 6.3 回滚

- 由 apigw 或 Valkey 配置变更引起时回滚该变更。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 5 分钟内确认 |
| 2 | 平台基础设施组 | Valkey 不可用、写满或拓扑问题 | 接到通知后 15 分钟内响应 |
| 3 | apigw 服务负责人 | Valkey 正常但仍报错 | 接到通知后 15 分钟内响应 |

## 8. 事后

- 确认错误计数停止增长、两个 durable 的积压归零，并持续观察 30 分钟。
- 写满或漏写期间的吊销：确认已执行 `reset-epoch` 并完成 DLQ 回放，写入复盘。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §7.1（Valkey key、单次调用上限、持久性）、§12（失败模式）
- 关联告警：[IotInfraValkeyDown](../infra/iot-infra-valkey-down.md)、[IotInfraValkeyMemoryHigh](../infra/iot-infra-valkey-memory-high.md)、[IotApigwDomainConsumerStuck](iot-apigw-domain-consumer-stuck.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
