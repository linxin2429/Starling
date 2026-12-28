# Runbook · IotNotifyAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotNotifyAvailabilityBudgetBurn` |
| 所属服务 | `notify`，notify-api 与 notify-egress |
| 严重级别 | critical / warning |
| 负责人 | 通知服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 通知与站内信 notify](http://127.0.0.1:3000/d/iot-notify)，UID `iot-notify` |
| 关联 SLO | `availability` |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotNotifyAvailabilityBudgetBurn
  expr: |
    (
        max(slo:sli_error:ratio_rate5m{sloth_id="notify-availability", sloth_service="notify", sloth_slo="availability"} > (14.4 * 0.0009999999999999432)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1h{sloth_id="notify-availability", sloth_service="notify", sloth_slo="availability"} > (14.4 * 0.0009999999999999432)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate30m{sloth_id="notify-availability", sloth_service="notify", sloth_slo="availability"} > (6 * 0.0009999999999999432)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate6h{sloth_id="notify-availability", sloth_service="notify", sloth_slo="availability"} > (6 * 0.0009999999999999432)) without (sloth_window)
    )
  labels:
    service: notify
    severity: critical
    sloth_severity: page
  annotations:
    description: 滚动 30 天目标为 99.9%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/notify/iot-notify-availability-budget-burn.md
    summary: 通知公开接口可用性的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotNotifyAvailabilityBudgetBurn
  expr: |
    (
        max(slo:sli_error:ratio_rate2h{sloth_id="notify-availability", sloth_service="notify", sloth_slo="availability"} > (3 * 0.0009999999999999432)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1d{sloth_id="notify-availability", sloth_service="notify", sloth_slo="availability"} > (3 * 0.0009999999999999432)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate6h{sloth_id="notify-availability", sloth_service="notify", sloth_slo="availability"} > (1 * 0.0009999999999999432)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate3d{sloth_id="notify-availability", sloth_service="notify", sloth_slo="availability"} > (1 * 0.0009999999999999432)) without (sloth_window)
    )
  labels:
    service: notify
    severity: warning
    sloth_severity: ticket
  annotations:
    description: 滚动 30 天目标为 99.9%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/notify/iot-notify-availability-budget-burn.md
    summary: 通知公开接口可用性的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
```

## 2. 含义

按合格事件计算 30 天错误比例。通知公开接口可用性的目标为 99.9%。无合格请求时不产生错误比例。

短窗与长窗都超过预算倍数才触发。5 分钟和 1 小时超过 14.4 倍，或 30 分钟和 6 小时超过 6 倍时告急。2 小时和 1 天超过 3 倍，或 6 小时和 3 天超过 1 倍时提醒。

## 3. 影响

对应 SLO 可能提前耗尽预算。查看 `sloth_id` 区分目标。用真实业务记录核对最老未完成项，不能单凭当前分位数判定服务已恢复。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先看控制面接管和出站许可，再看物理尝试、报告与可验证回证。未知项单列，不通过重复发送探测。

```promql
slo:current_burn_rate:ratio{sloth_service="notify",sloth_slo=~"availability"}
slo:period_error_budget_remaining:ratio{sloth_service="notify",sloth_slo=~"availability"}
sum by (grpc_method,grpc_code) (rate(grpc_server_handled_total{grpc_service=~"iot[.]notify[.]v1[.].+",grpc_service!="iot.notify.v1.InternalService"}[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"notify(-api|-egress)?"} | level=~"WARN|ERROR"
```

## 6. 处置

按方法对照通知管理、联系人、本人站内信和公告的 gRPC 返回码、发布时刻、PG 等待和授权依赖。优先撤回失败版本的新增流量，保留已接管恢复循环。分开核对超时、系统过载及确定的业务拒绝。

由值班人申请，通知负责人和独立审批人核准 DisableNotificationRoute 或 DisableChannel。紧急时在出口撤权，保留接管、报告和查询。恢复须核对批准修订、原许可与未知项，再分渠道开放。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至通知服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

公开的合格调用恢复。内部方法、参数、授权和明确业务拒绝不影响该分母，超时与系统过载仍计坏事件。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/notify.md) · [实际规则](../../../../deploy/observability/prometheus/rules/notify.slo.rules.yaml)
