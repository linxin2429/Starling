# Runbook：IotApigwConsumerDLQ

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwConsumerDLQ`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw；durable `apigw-dom-token`、`apigw-dom-tenant`） |
| 严重级别 | critical |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「消费处理、DLQ 与 durable 确保」「纪元写入」「全量重建」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwConsumerDLQ
  expr: sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{consumer=~"apigw-dom-.*"}[5m])) > 0
  labels:
    severity: critical
    service: apigw
  annotations:
    summary: "apigw 领域事件进入 DLQ"
    runbook_url: "docs/ops/runbooks/apigw/iot-apigw-consumer-dlq.md"
```

## 2. 含义

- 触发条件：吊销或租户状态事件转入 `dlq.apigw.<consumer>`。`reason`：`permanent`（校验失败：ce-type、`tenant_id` 与 `ce-tenant` 不一致、载荷无法解码）、`max_deliver`（处理次数用完，含最后一次处理时进程退出或超时）。DLQ 写入曾经中断时，校验失败的事件也会记为 `max_deliver`，须按原序号在日志“未确认转入 DLQ”的 `reason` 与 `cause` 中核对原始原因。
- apigw 已自动处置（设计 §9、§12）：
  - `apigw-dom-token`：后台覆盖吊销表纪元（`reason="dlq"`，同时触发 [IotApigwRevocationEpochReset](iot-apigw-revocation-epoch-reset.md)），失败时按 1s～30s 退避持续重试。覆盖后 20 分钟内签发早于纪元的用户令牌须刷新，刷新时 iam 判定会话是否已被吊销。
  - `apigw-dom-tenant`：在已同步的表上全量重建（`trigger="dlq"`），不删除 `_synced`。重建完成前，进入 DLQ 的 `tenant.disabled` 不生效、`tenant.enabled` 未生效时租户保持封禁。
- 残余风险：吊销侧的「待覆盖纪元」标记只存在进程内；Valkey 恢复之前 apigw 重启会丢失标记，需要手工执行 `reset-epoch`。租户侧由周期对账（10 分钟）兜住。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 吊销：纪元覆盖后所有用户在下次请求时刷新一次令牌；租户：重建完成前对应停用 / 启用未生效 | `iot_apigw_revocation_epoch_resets_total{reason="dlq"}`、`iot_apigw_tenant_state_rebuilds_total{trigger="dlq"}` |
| 设备 | 无 | — |
| 数据 | 事件内容由自动处置覆盖；DLQ 消息保留 14 天 | DLQ stream |
| 外部系统 | AK 客户端在 10 分钟内可能出现一批 `SIGNATURE_EXPIRED`（纪元同时是 nonce 表恢复纪元） | `iot_apigw_auth_requests_total{auth="aksk",result="signature_expired"}` |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟内确认自动处置完成 | 值班电话 / IM，同时通知 apigw 负责人 |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"自动处置是否完成"}
  B -->|"未完成"| C{"Valkey 可用吗"}
  C -->|否| D["恢复 Valkey；apigw 若已重启则手工 reset-epoch"]
  C -->|是| E["查 DLQ 后台处置日志"]
  B -->|完成| F{"reason"}
  F -->|permanent| G["读取 DLQ 消息头<br/>确认发布方与载荷"]
  F -->|"max_deliver"| H["确认重投耗尽的原因已消除"]
  G --> I{"伪造或非法事件"}
  I -->|是| J["按安全事件处置，不重放"]
  I -->|否| K["丢弃（已由自动处置覆盖）"]
  H --> K
```

1. **自动处置是否完成**：

   ```promql
   sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{consumer=~"apigw-dom-.*"}[1h]))
   sum by (reason) (increase(iot_apigw_revocation_epoch_resets_total{reason="dlq"}[1h]))
   sum by (result) (increase(iot_apigw_tenant_state_rebuilds_total{trigger="dlq"}[1h]))
   ```

   ```logql
   {service_name="apigw"} |~ "DLQ 后台处置(完成|失败)"
   {service_name="apigw"} | json | consumer=~"apigw-dom-.*" |= "消息已转入 DLQ"
   ```

2. **查看 DLQ 消息**（本地经 nats-box；消息体是 protobuf，重点看头部）：

   ```bash
   C="docker compose --project-directory deploy/compose --env-file deploy/compose/.env"
   $C run --rm nats-box nats stream view DLQ --subject dlq.apigw.apigw-dom-token
   $C run --rm nats-box nats stream view DLQ --subject dlq.apigw.apigw-dom-tenant
   $C run --rm nats-box nats stream get DLQ <序号>
   ```

   头部含 `Iot-Dlq-Reason`、`Iot-Dlq-Subject`（原 subject）、`Iot-Dlq-Sequence`、`Iot-Dlq-Time` 以及原始的 `ce-source`、`ce-tenant`、`traceparent`；带 `Iot-Replay` 头的是 data-api 重放过的消息。

## 6. 处置

### 6.1 缓解

- 自动处置未完成且 Valkey 不可用：先恢复 Valkey（[IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md)）。若期间 apigw 重启过（吊销侧标记丢失），Valkey 恢复后执行 `apigw revocation reset-epoch`（[状态表恢复](state-table-recovery.md) 第 2 节）。
- `permanent` 且 `ce-source` 不是 iam、或 `tenant_id` 与 `ce-tenant` 不一致：可能是伪造事件（设计 §13 R-7），通知安全值班，保留证据，不重放。
- 其余情况：事件的效果已由纪元覆盖或全量重建取代，DLQ 消息经 data-api 丢弃即可。只有在 Valkey 写满期间漏写的吊销需要在内存释放后回放（[IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md) 第 6.1 节）。

### 6.2 修复

- DLQ 的查看、重放与丢弃由 data-api 提供（MQ-59 / 60），每次操作都写审计；不要用 nats CLI 直接发布到 `dom.iam.>`（apigw 的 NATS 账号也没有该权限）。
- 重投耗尽的根因（Valkey、`WAITAOF`）按对应 runbook 修复。

### 6.3 回滚

- 由 apigw 的校验缺陷导致误判 `permanent` 时回滚 apigw 版本。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 5 分钟内确认 |
| 2 | apigw 服务负责人 | 自动处置 30 分钟内未完成 | 接到通知后 15 分钟内响应 |
| 3 | 安全值班 | 疑似伪造事件 | 立即 |

## 8. 事后

- 确认纪元已覆盖或重建已完成、DLQ 消息已处置（丢弃或重放）并登记。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.6、§5.7、§9、§12（消费者消息进 DLQ）
- [状态表恢复](state-table-recovery.md)、[ADR-0031](../../../adr/0031-apigw-state-loss-detection-and-recovery.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
