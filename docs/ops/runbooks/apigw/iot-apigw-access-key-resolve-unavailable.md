# Runbook：IotApigwAccessKeyResolveUnavailable

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwAccessKeyResolveUnavailable`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「AK 回源」「iam 后端延迟 P99」 |
| 关联 SLO | 无（这些请求返回 503，计入 [可用性 SLO](iot-apigw-availability-budget-burn.md)） |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwAccessKeyResolveUnavailable
  expr: increase(iot_apigw_access_key_resolves_total{result="unavailable"}[5m]) > 0
  for: 2m
  labels:
    severity: warning
    service: apigw
```

## 2. 含义

- 触发条件：AK 缓存未命中时回源 iam `ResolveAccessKey`（1 秒总预算，`UNAVAILABLE` 至多重试 3 次）不可用，持续 2 分钟以上。
- 对外表现（设计 §13 的取舍）：有效 AK 得到 503（不伪装成签名错误，避免调用方误以为 SK 泄露而轮换），不存在的 AK 仍得到 401 `SIGNATURE_INVALID`；命中缓存（≤ 60 秒）的 AK 不受影响。
- 常见原因：iam 不可用或过载；iam 的 KMS 不可用（SK 解密失败）；apigw 到 iam 的网络问题；iam 拒绝 apigw 的内部令牌（kid 未登记，此时为 `error` 而不是 `unavailable`，一并检查）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 使用 AK/SK 的应用（OpenAPI）在缓存过期后得到 503 | `iot_apigw_auth_requests_total{auth="aksk",result="unavailable"}` |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | OpenAPI 调用方 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"iam InternalService 有服务端错误吗"}
  B -->|是| C{"错误集中在 ResolveAccessKey 吗"}
  C -->|是| D["查 KMS 与 iam DEK"]
  C -->|否| E["按 iam 可用性 runbook 处置"]
  B -->|否| F["查 apigw 到 iam 的连接与超时"]
```

1. **指标**：

   ```promql
   sum by (result) (rate(iot_apigw_access_key_resolves_total[5m]))
   sum by (grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.iam.v1.InternalService", grpc_method="ResolveAccessKey"}[5m]))
   histogram_quantile(0.99, sum by (le) (rate(grpc_server_handling_seconds_bucket{grpc_service="iot.iam.v1.InternalService", grpc_method="ResolveAccessKey"}[5m])))
   ```

2. **日志与追踪**：`{service_name="apigw"} | json | auth = "aksk" | status = 503`；Tempo 中 `{ resource.service.name = "apigw" && name =~ ".*ResolveAccessKey.*" }`，看 iam 侧的 span 是否到达、在哪一步失败。
3. **iam 侧**：iam 日志中 `ResolveAccessKey` 的错误（KMS、数据库）；iam 的 [内部 RPC 可用性](../iam/iot-iam-internal-availability-budget-burn.md) 告警。

## 6. 处置

### 6.1 缓解

- iam 或 KMS 故障：按 iam 的 runbook 恢复；恢复后下一次回源即成功，不需要重启 apigw。
- 不要通过延长 AK 缓存 TTL 来规避：缓存上限 60 秒是 AK 禁用与轮换生效时长的保证。

### 6.2 修复

- 网络或连接配置问题（`iam_internal.target`）按正常流程修复。

### 6.3 回滚

- 由 iam 或 apigw 发布引起时回滚。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam 服务负责人 | iam 或 KMS 故障 | 接到通知后 15 分钟内响应 |

## 8. 事后

- 确认 `unavailable` 停止增长并持续观察 30 分钟。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.2（AK/SK）、§12（KMS 不可用）、§13（AK 解析不可用时的对外表现）
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
