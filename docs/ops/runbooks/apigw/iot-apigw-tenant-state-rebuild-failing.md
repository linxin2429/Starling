# Runbook：IotApigwTenantStateRebuildFailing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwTenantStateRebuildFailing`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | critical |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「全量重建」「重建耗时 P99」 |
| 关联 SLO | 表未同步时已认证请求 503，连带触发 [可用性 SLO](iot-apigw-availability-budget-burn.md) |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖，删除封禁哈希后的自动重建已在本地全栈验证） |

## 1. 告警定义

```yaml
- alert: IotApigwTenantStateRebuildFailing
  expr: sum by (instance) (increase(iot_apigw_tenant_state_rebuilds_total{result=~"error|lost"}[5m])) > 0
  for: 10m
  labels:
    severity: critical
    service: apigw
  annotations:
    summary: "apigw 租户状态表全量重建持续失败"
    runbook_url: "docs/ops/runbooks/apigw/iot-apigw-tenant-state-rebuild-failing.md"
```

## 2. 含义

- 触发条件：某个实例的租户状态表（`iot:apigw:tenant:states`）全量重建连续 10 分钟失败。失败的重建按 1s 起、上限 30s 退避重试，持续失败时 5 分钟窗口内的失败增量一直大于 0。
- `result="error"`：`ListTenantStates` 调用失败（iam 不可用、apigw 不在 iam 的内部调用白名单中）或 Valkey 写入失败。`result="lost"`：重建期间哈希的 `_gen` 被删除（哈希被删除、Valkey 数据丢失，或 durable 新建 / 有缺口时的缺口回调）。
- `apigw-dom-tenant` 将新建，或 DOMAIN 中被删除的消息可能晚于上次全量同步时间 `_synced` 减 1 小时，都会触发缺口回调并删除 `_synced`、`_gen`。字段缺失时没有可依赖的水位，读取失败时消费者先停止拉取并重试。
- 单次失败不告警：全新部署或 durable 重建时，缺口回调删除 `_gen` 会让同时进行的启动重建以 `lost` 结束一次，随后的 `unsynced` 重建成功。看板「全量重建」中能看到这一次 `lost`。
- 影响取决于 `_synced` 是否存在：缺失（未同步）时全部已认证请求 503；存在时请求照常服务，但最近的停用、启用可能未生效（重建由 DLQ、版本跳变、周期对账触发）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 表未同步：全部租户的已认证请求 503；已同步：被停用的租户可能仍可访问（最长到下次成功重建） | `HEXISTS iot:apigw:tenant:states _synced`；`iot_apigw_auth_requests_total{result="unavailable"}` |
| 设备 | 不直接影响 | — |
| 数据 | 不丢数据（状态来自 iam） | — |
| 外部系统 | OpenAPI 调用方 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知 apigw 负责人 |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"result 为 error 还是 lost"}
  B -->|error| C{"日志中的失败原因"}
  C -->|"ListTenantStates 失败"| D["查 iam 可用性与内部调用白名单"]
  C -->|"Valkey 写入失败"| E["按 IotApigwStateStoreUnavailable 处置"]
  B -->|lost| F["查谁在反复删除哈希<br/>durable 是否反复重建"]
  D --> G["iam 恢复后确认 _synced 出现"]
  E --> G
  F --> G
```

1. **结果与触发原因**：

   ```promql
   sum by (instance, trigger, result) (increase(iot_apigw_tenant_state_rebuilds_total[15m]))
   sum by (grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.iam.v1.InternalService", grpc_method="ListTenantStates"}[5m]))
   sum by (caller, method) (increase(iot_iam_internal_calls_total{caller="apigw", result="denied"}[15m]))
   sum by (consumer) (increase(iot_mq_consumer_ensure_errors_total{consumer="apigw-dom-tenant"}[15m]))
   ```

2. **日志**（Loki）：

   ```logql
   {service_name="apigw"} |= "租户状态表全量重建失败" | json | line_format "{{.trigger}} {{.result}} {{.error}}"
   ```

3. **查看表状态**（本地，apigw 用户）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c \
     'valkey-cli --no-auth-warning --user apigw -a "$IOT_VALKEY_APIGW_PASSWORD" HMGET iot:apigw:tenant:states _synced _gen'
   ```

   `_synced` 为最近一次重建完成的毫秒时间；两者都为空表示表未同步。

## 6. 处置

### 6.1 缓解

- iam 不可用：按 iam 的 runbook 恢复；恢复后下一次退避重试即完成重建，不需要重启 apigw。
- iam 拒绝调用（`PERMISSION_DENIED`）：iam 的 `internal.callers.apigw` 必须包含 `iam:tenantState:read`（默认值为 `[iam:accessKey:resolve, iam:tenantState:read]`）；同时检查 apigw 内部令牌的 kid 是否已在 iam 登记（[内部令牌密钥轮换](principal-token-key-rotation.md)）。
- Valkey 写入失败：按 [IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md) 处置。
- 反复 `lost`：确认没有运维脚本或其他进程在删除 `iot:apigw:tenant:states`；`apigw-dom-tenant` durable 被反复删除重建时（`iot_mq_consumer_ensure_errors_total` 或 NATS 中 durable 的创建时间不断变化），排查删除来源。

### 6.2 修复

- 白名单或密钥登记错误：修正 `configs/iam.yaml` 或 iam 的部署配置后滚动发布 iam。

### 6.3 回滚

- 由 iam 或 apigw 的发布引起时回滚该版本。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 5 分钟内确认 |
| 2 | iam 服务负责人 | `ListTenantStates` 失败 | 接到通知后 15 分钟内响应 |
| 3 | apigw 服务负责人 | 原因不明或反复 `lost` | 接到通知后 15 分钟内响应 |

## 8. 事后

- 确认 `_synced` 已更新、重建成功计数增长，并持续观察 30 分钟。
- 表已同步期间重建失败的，核对失败期间 iam 中停用的租户是否已在 apigw 生效（`HGET iot:apigw:tenant:states <tenant32>` 的值以 `2:` 开头）。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.7（事件合并与全量重建）、§6.2（表同步状态机）、§14
- [状态表恢复](state-table-recovery.md)、[ADR-0031](../../../adr/0031-apigw-state-loss-detection-and-recovery.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
