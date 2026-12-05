# Runbook：IotApigwAccessKeyResolveThrottled

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwAccessKeyResolveThrottled`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning（`team: security`，路由到安全值班） |
| 负责人 | apigw 服务负责人、安全值班 |
| 值班组 | 安全值班组（本地投递到 Mailpit 的 `security-oncall@iot.local`） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「AK 回源」「签名失败与缓存失效」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwAccessKeyResolveThrottled
  expr: sum(rate(iot_apigw_access_key_resolves_total{result="throttled"}[5m])) > 0
  for: 5m
  labels:
    severity: warning
    service: apigw
    team: security
```

## 2. 含义

- 触发条件：AK 缓存未命中的回源持续超过每副本全局限额（`ratelimit.access_key_resolve_global`，默认 60 次/秒），被拒的请求返回 503 并带 `Retry-After`。
- 回源前还有两道过滤：AK 格式预检与租户段预过滤（租户不在状态表中，`precheck_rejected`）、按客户端 IP 的回源限额（`ratelimit.access_key_resolve_ip`，默认 10 次/秒，超出返回 429，`iot_ratelimit_requests_total{limiter="apigw_akres"}`）。全局限额被持续打满，说明有大量不同 IP、带合法租户段的随机或失效 AK 在请求（设计 §13 STRIDE D）。
- 非攻击的可能：大批应用同时轮换或禁用 AK 后，旧 AK 持续重试；`app.changed` 批量失效后缓存冷启动（短暂）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 缓存未命中的合法 AK 请求可能因全局限额得到 503；命中缓存的请求不受影响 | `iot_apigw_auth_requests_total{auth="aksk",result="unavailable"}` |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | iam 的 `ResolveAccessKey` 负载被限额保护 | iam InternalService 速率 |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 安全值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按访问日志统计 client_ip 与 tenant_id"]
  B --> C{"集中在少数 IP 或租户吗"}
  C -->|是| D["边界封禁 IP<br/>联系租户"]
  C -->|否| E{"近期有批量轮换或禁用吗"}
  E -->|是| F["通知调用方更新密钥"]
  E -->|否| G["按分布式洪泛处置<br/>WAF 与边界限流"]
```

1. **指标**：

   ```promql
   sum by (result) (rate(iot_apigw_access_key_resolves_total[5m]))
   sum by (limiter, result) (rate(iot_ratelimit_requests_total{limiter=~"apigw_akres.*"}[5m]))
   sum(rate(iot_apigw_access_key_cache_requests_total{result="hit"}[5m])) / sum(rate(iot_apigw_access_key_cache_requests_total[5m]))
   sum by (scope) (increase(iot_apigw_access_key_cache_invalidations_total[15m]))
   ```

2. **按来源统计**（Loki；访问日志不含 AK 本身）：

   ```logql
   topk(20, sum by (client_ip) (count_over_time({service_name="apigw"} | json | auth = "aksk" | status >= 400 [15m])))
   topk(20, sum by (tenant_id, error_reason) (count_over_time({service_name="apigw"} | json | auth = "aksk" | status >= 400 [15m])))
   ```

## 6. 处置

### 6.1 缓解

- 集中来源：在边界（Ingress / WAF）封禁或限流对应 IP 段。
- 批量轮换或禁用后的旧 AK 重试：联系对应租户更新调用方的密钥。
- 不要为消除告警调高全局限额：它保护 iam 的 `ResolveAccessKey`（3 副本合计低于 iam 估算的 200 次/秒）。

### 6.2 修复

- 持续的分布式洪泛：评估在边界增加签名格式校验或租户级限流，记录为安全改进项。

### 6.3 回滚

- 不涉及。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 安全值班 | 告警触发 | 30 分钟内确认 |
| 2 | apigw 服务负责人 | 合法流量受影响 | 接到通知后 1 小时内响应 |

## 8. 事后

- 记录来源与处置；确认 `throttled` 停止增长。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.2（预过滤与回源限额）、§8.6、§13（STRIDE D）
- 关联告警：[IotApigwSignatureFailureSpike](iot-apigw-signature-failure-spike.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
