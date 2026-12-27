# Runbook · IotProductScriptCheckUnavailable

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/product`，产品服务负责人 |
| 严重级别与路由 | warning，平台值班 |
| 关联 SLO | api-availability |
| 最后验证 | 2026-12-25，promtool 规则测试，未演练生产故障 |

## 1. 告警定义

```yaml
- alert: IotProductScriptCheckUnavailable
  expr: sum(increase(iot_product_script_publishes_total{result="unavailable"}[10m])) > 0
  for: 10m
  labels:
    severity: warning
    service: product
  annotations:
    summary: "解析脚本发布检查持续不可用"
    description: "最近 10 分钟约 {{ $value | humanize }} 次脚本发布因检查不可用而失败，已持续 10 分钟，请核对脚本池与路由。"
    runbook_url: "docs/ops/runbooks/product/iot-product-script-check-unavailable.md"
```

## 2. 含义

脚本发布的检查服务不可用。十分钟滑动窗口内的失败持续十分钟，单次短暂错误不会触发。

## 3. 影响

受影响池内的租户不能调试或发布新版本。草稿编辑和现有版本读取仍可用。若 processor 或 command 的同池调用也失败，透传报文可能已经积压。

## 4. 响应时限

30 分钟内确认，4 小时内缓解。数据面受影响时同时通知 script、processor 和 command 值班。

## 5. 排查步骤

在 [iot-product](http://127.0.0.1:3000/d/iot-product) 查看发布结果与调用池，再对照 [iot-script](http://127.0.0.1:3000/d/iot-script) 查看工作进程可用量。检查 `script.pools` 的池名、地址与调用方公钥，确认两个池分别有健康副本。

```promql
sum by (result) (increase(iot_product_script_publishes_total[10m]))
max by (pool) (iot_scriptclient_pool_circuit_open{job="product"})
sum by (caller, method, result) (increase(iot_script_internal_calls_total{caller="product"}[10m]))
up{job="script"}
```

```traceql
{ resource.service.name = "product" && name = "product.CheckScript" && status = error }
```

## 6. 处置

1. 只有 product 失败时，恢复正确的服务令牌、公钥、脚本池路由和网络授权。近期变更按[值班手册](README.md)回滚。
2. 池异常时先恢复工作进程，再用授权的测试产品调试确认。禁止跳过检查直接发布，禁止复制生产脚本到日志或工单。
3. 检查失败后先查询草稿与已发布版本，确认预期版本未生成再重试。

## 7. 升级路径

连续两池不可用时立即通知平台负责人。出现脚本摘要不一致或越权时通知安全值班。

## 8. 事后

核对调试和发布均恢复，错误增量归零，观察 30 分钟并记录受影响池和恢复时间。

## 9. 相关链接

[值班索引](README.md) · [发布设计](../../../design/product.md) · [告警规则](../../../../deploy/observability/prometheus/rules/product.rules.yaml)
