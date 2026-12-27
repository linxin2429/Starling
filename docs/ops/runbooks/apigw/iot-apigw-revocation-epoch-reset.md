# Runbook：IotApigwRevocationEpochReset

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwRevocationEpochReset`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning（`team: security`，路由到安全值班） |
| 负责人 | apigw 服务负责人、安全值班 |
| 值班组 | 安全值班组（本地投递到 Mailpit 的 `security-oncall@iot.local`） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「纪元写入」「认证结果」 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-05（0044：全新部署时 `consumer_gap` 写入一次；`reset-epoch` 子命令在本地全栈执行成功，未产生本告警） |

## 1. 告警定义

```yaml
- alert: IotApigwRevocationEpochReset
  expr: sum by (reason) (increase(iot_apigw_revocation_epoch_resets_total[5m])) > 0
  labels:
    severity: warning
    service: apigw
    team: security
  annotations:
    summary: "apigw 吊销表纪元被重置"
    runbook_url: "docs/ops/runbooks/apigw/iot-apigw-revocation-epoch-reset.md"
```

## 2. 含义

吊销表纪元 `iot:apigw:{rev}:epoch` 是吊销表与 AK/SK nonce 表的恢复纪元（ADR-0031）。纪元写入后的恢复窗口内：

- 20 分钟（`revocation.entry_ttl`）内，`iat` 早于「纪元 + `epoch_skew`」的用户令牌返回 401 `TOKEN_REFRESH_REQUIRED`，客户端刷新一次即可（刷新时 iam 判定会话是否已被吊销）；
- 10 分钟（2 × `aksk.window`）内，时间戳早于「纪元 + `epoch_skew`」的 AK/SK 请求返回 401 `SIGNATURE_EXPIRED`，客户端用当前时间重新签名即可。

`reason` 的含义：

| reason | 触发 | 是否需要关注 |
|---|---|---|
| `missing` | 请求读到纪元缺失，以 `SET NX` 初始化 | 新环境首次请求时出现一次是正常的；运行中出现说明 Valkey 数据丢失（实例重建、清空、无持久化重启），同时检查封禁表 |
| `consumer_gap` | `apigw-dom-token` 将新建，或 DOMAIN 中被删除的消息可能晚于吊销状态覆盖时刻（当前时间减去 `revocation.entry_ttl` 再减 1 分钟） | 首次部署或 durable 重建时出现一次正常。运行中出现时核对 durable、保留边界、流容量和删除操作 |
| `dlq` | 吊销消息转入 DLQ 后的自动处置 | 同时有 [IotApigwConsumerDLQ](iot-apigw-consumer-dlq.md)，按该 runbook 排查 |
| `manual` | 运维执行 `apigw revocation reset-epoch` | **不会触发本告警**：子命令是独立进程，计数只在子命令进程内，不出现在 `apigw serve` 的指标中；以命令输出（新纪元）与运维工单为准 |

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 全部用户在恢复窗口内的第一次请求得到 `TOKEN_REFRESH_REQUIRED` 并刷新；刷新流量尖峰受每会话与按 IP 的刷新限流约束 | `iot_apigw_auth_requests_total{auth="jwt",result="refresh_required"}` |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | AK 客户端可能短暂出现一批 `SIGNATURE_EXPIRED` | `iot_apigw_auth_requests_total{auth="aksk",result="signature_expired"}` |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时内确认原因 | 安全值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"reason"}
  B -->|"consumer_gap"| C{"是否刚部署或重建 durable"}
  C -->|是| D["正常，记录后关闭"]
  C -->|否| E["查 apigw 是否长时间未消费<br/>durable 是否被删除"]
  B -->|missing| F{"是否新环境"}
  F -->|是| D
  F -->|否| G["Valkey 数据丢失<br/>检查封禁表与其他服务"]
  B -->|dlq| H["按 IotApigwConsumerDLQ 处置"]
```

1. **原因与影响**：

   ```promql
   sum by (reason) (increase(iot_apigw_revocation_epoch_resets_total[1h]))
   sum by (auth, result) (rate(iot_apigw_auth_requests_total{result=~"refresh_required|signature_expired"}[5m]))
   sum by (limiter, result) (rate(iot_ratelimit_requests_total{limiter=~"apigw_anon.*"}[5m]))
   ```

2. **当前纪元**（本地，apigw 用户；值为 Valkey `TIME` 的毫秒数）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c \
     'valkey-cli --no-auth-warning --user apigw -a "$IOT_VALKEY_APIGW_PASSWORD" GET "iot:apigw:{rev}:epoch"'
   ```

3. **durable 状态**：`nats consumer info DOMAIN apigw-dom-token`（命令见 [IotApigwDomainConsumerStuck](iot-apigw-domain-consumer-stuck.md)），对比创建时间与 apigw 发布时间。
4. **Valkey 数据丢失的旁证**：`INFO persistence`、`INFO server` 的 `uptime_in_seconds`；同时 `iot:apigw:tenant:states` 的 `_synced` 应被重建刷新。

## 6. 处置

### 6.1 缓解

- 正常的部署或 durable 重建：无需处理。
- Valkey 数据丢失：apigw 已自动处置（纪元初始化、封禁表 503 后重建）。同时排查共用 Valkey 的其他服务（会话、最新值等）与丢失原因。
- apigw 长时间未消费：按 [IotApigwDomainConsumerStuck](iot-apigw-domain-consumer-stuck.md) 处置。
- 刷新尖峰触发了刷新限流（`apigw_anon_refresh` 拒绝）：客户端按 `Retry-After` 重试刷新，不要转去重新登录（设计附录 A G-N-8）；尖峰在 20 分钟内自然消退。

### 6.2 修复

- 运行中反复出现 `consumer_gap`：评估 DOMAIN stream 的保留期与 apigw 的可用性。

### 6.3 回滚

- 不涉及。手工重置纪元见[状态表恢复](state-table-recovery.md) 第 2 节。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 安全值班 | 告警触发 | 30 分钟内确认 |
| 2 | apigw 服务负责人 | 原因不是部署或 DLQ | 下一个工作日 |
| 3 | 平台基础设施组 | Valkey 数据丢失 | 接到通知后 15 分钟内响应 |

## 8. 事后

- 记录 reason 与原因；Valkey 数据丢失按事件复盘。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.6、§6.1（纪元状态机）
- [ADR-0031](../../../adr/0031-apigw-state-loss-detection-and-recovery.md)、[状态表恢复](state-table-recovery.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
