# Runbook：IotApigwIdempotencyRecordFailed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwIdempotencyRecordFailed`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「幂等结果」「Valkey 状态读写错误」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwIdempotencyRecordFailed
  expr: increase(iot_apigw_idempotency_requests_total{result="record_failed"}[5m]) > 0
  labels:
    severity: warning
    service: apigw
```

## 2. 含义

- 触发条件：带 `Idempotency-Key` 的请求转发到后端并得到结果后，把结果写入 Valkey（complete、mark_unknown 或预算扣费）失败。
- 结果已经返回给客户端；占位记录在租期（截止时间 + 5 秒）后消失，此后用同一个键重试会被当作新请求再次执行（设计 §13 R-5）。后端对自然唯一键（名称等）的约束是兜底。
- 常见原因：Valkey 在请求处理期间不可用或超时（通常同时有 [IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md)）；Valkey 内存写满（写入失败、读取成功）；租期内 owner 已变化（极少见，请求处理超过截止时间 + 5 秒）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 受影响请求的幂等保证降级为「至少一次」 | 访问日志 `idempotency = "record_failed"` 的 `tenant_id`、`route` |
| 设备 | 无 | — |
| 数据 | 客户端重试可能产生重复资源 | 按访问日志定位后核对后端资源 |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"同时有 Valkey 告警吗"}
  B -->|是| C["按 Valkey 告警处置"]
  B -->|否| D["查日志中的写入错误"]
  C --> E["列出受影响请求，评估重复风险"]
  D --> E
```

1. **指标**：

   ```promql
   sum by (result) (increase(iot_apigw_idempotency_requests_total[15m]))
   sum by (op) (rate(iot_apigw_state_store_errors_total[5m]))
   max by (instance) (redis_memory_used_bytes) / max by (instance) (redis_memory_max_bytes > 0)
   ```

2. **受影响的请求**（Loki）：

   ```logql
   {service_name="apigw"} |= "幂等记录写入失败"
   {service_name="apigw"} | json | idempotency = "record_failed" | line_format "{{.tenant_id}} {{.route}} {{.status}} {{.request_id}}"
   ```

## 6. 处置

### 6.1 缓解

- 按 Valkey 的根因处置。
- 受影响的写请求按 `request_id` 列出，必要时通知租户核对是否有重复创建（尤其是 `CreateAccessKey` 等不可回放的接口，受每应用 2 个有效密钥上限约束）。

### 6.2 修复

- 无需代码修复；Valkey 稳定性问题记录为容量改进项。

### 6.3 回滚

- 不涉及。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | apigw 服务负责人 | Valkey 正常但仍失败 | 下一个工作日 |

## 8. 事后

- 记录受影响的请求数量与是否产生重复资源。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.5（幂等回放）、§6.3（幂等记录状态机）、§8.6、§13（R-5）
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
