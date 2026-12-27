# Runbook · IotIamAccessKeyResolveBurst

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/iam`，身份服务负责人 |
| 严重级别与路由 | info，安全值班 |
| 关联 SLO | 无 |
| 看板 | [iot-iam](http://127.0.0.1:3000/d/iot-iam)、[iot-apigw](http://127.0.0.1:3000/d/iot-apigw) |
| 最后验证 | 2026-12-25，promtool 规则测试，未演练生产故障 |

## 1. 告警定义

```yaml
- alert: IotIamAccessKeyResolveBurst
  expr: |
    sum(increase(iot_iam_access_key_resolves_total{result=~"found|not_found"}[10m])) > 6000
      and sum(increase(iot_iam_access_key_resolves_total{result=~"found|not_found"}[10m]))
        > 10 * (sum(increase(iot_iam_access_key_resolves_total{result=~"found|not_found"}[1h] offset 10m)) / 6
          or sum(increase(iot_iam_access_key_resolves_total{result=~"found|not_found"}[10m])) * 0)
  labels:
    severity: info
    service: iam
    team: security
  annotations:
    summary: "访问密钥解析突增"
    description: "近 10 分钟解析 {{ $value | humanize }} 次，超过基线 10 倍，请核对 apigw 的来源与密钥标识"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-access-key-resolve-burst.md"
```

## 2. 含义

十分钟内解析超过 6000 次且超过此前一小时每十分钟均值的十倍。无历史时只使用绝对阈值。计数包括找到和未找到，拒绝内部调用另查 `IotIamAccessKeyResolveDenied`。

## 3. 影响

新应用集中上线、缓存频繁失效或枚举密钥都会增加 iam 查询压力。源 IP 触发回源限流后请求收到 429，副本全局限流时可能返回 503。

## 4. 响应时限

安全值班核对来源，疑似枚举或滥用时立即转安全事件处理。

## 5. 排查步骤

对照两张看板的相同时间范围，按结果分开查询。`not_found` 占多数时先按枚举处理。若主要是 `found`，核对应用切换、缓存失效和网关重启时间。

```promql
sum by (result) (increase(iot_iam_access_key_resolves_total[10m]))
sum by (instance, result) (rate(iot_apigw_access_key_resolves_total[5m]))
sum by (scope) (increase(iot_apigw_access_key_cache_invalidations_total[10m]))
sum by (result) (rate(iot_apigw_auth_requests_total{auth="aksk"}[5m]))
```

在受控日志中定位来源和拒绝结果。不得导出密钥、签名或请求体。

```logql
topk(20, sum by (client_ip, error_reason) (count_over_time({service_name="apigw"} | json | auth = "aksk" | status >= 400 [10m])))
```

## 6. 处置

1. 核对发布计划、审计与调用应用。常规滚动重启只有约一成增量，持续十倍增长需另查来源。
2. 经确认后停用受影响应用或吊销可疑密钥，按[密钥泄露流程](access-key-leak.md)轮换。按来源收紧 `ratelimit.access_key_resolve_ip`，调整前记录原值并保留合法调用的容量。
3. 观察拒绝与正常回源是否恢复。业务误伤时恢复原限额，保留对已确认滥用凭据的吊销。

## 7. 升级路径

回源限额持续耗尽时联系网关负责人。出现未授权访问或跨租户影响时立即通知安全与平台负责人。

## 8. 事后

核对审计和来源，持续观察 30 分钟，记录异常访问规模、处置时间及阈值是否适用。

## 9. 相关链接

[值班索引](README.md) · [告警规则](../../../../deploy/observability/prometheus/rules/iam.rules.yaml) · [回源限流](../apigw/iot-apigw-access-key-resolve-throttled.md) · [安全策略](../../../../SECURITY.md)
