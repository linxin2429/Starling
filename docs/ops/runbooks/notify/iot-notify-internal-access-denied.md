# Runbook · IotNotifyInternalAccessDenied

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotNotifyInternalAccessDenied` |
| 所属服务 | `notify`，notify-api 与 notify-egress |
| 严重级别 | critical |
| 负责人 | 通知服务负责人 |
| 值班组 | 安全值班 |
| 看板 | [IoT 平台 / 通知与站内信 notify](http://127.0.0.1:3000/d/iot-notify)，UID `iot-notify` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotNotifyInternalAccessDenied
  expr: |
    sum by (caller,method) (increase(iot_notify_internal_calls_total{result="denied"}[5m])) > 0
  labels:
    severity: critical
    service: notify
    team: security
  annotations:
    summary: "通知内部许可或报告接口出现越权调用"
    description: "{{ $labels.caller }} 调用 {{ $labels.method }} 近 5 分钟被拒 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/notify/iot-notify-internal-access-denied.md"
```

## 2. 含义

通知内部许可或报告接口出现越权调用。初始阈值来自[领域设计](../../../design/notify.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

通知外发单元不能正常领取或回写，拒绝事件也可能来自越权身份。禁止在日志中展开许可或凭据。

## 4. 严重级别与响应时限

critical 由安全值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先看控制面接管和出站许可，再看物理尝试、报告与可验证回证。未知项单列，不通过重复发送探测。

```promql
sum by (method,caller,result) (increase(iot_notify_internal_calls_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"notify(-api|-egress)?"} | level=~"WARN|ERROR"
```

## 6. 处置

隔离异常调用方，核对签发身份、kid、受众、时钟与当前白名单。逐项核查是否下发过敏感材料。若有异常立即撤销许可并轮换相应凭据，通知安全值班。

由值班人申请，通知负责人和独立审批人核准 DisableNotificationRoute 或 DisableChannel。紧急时在出口撤权，保留接管、报告和查询。恢复须核对批准修订、原许可与未知项，再分渠道开放。

## 7. 升级路径

立即通知安全负责人和仓库所有者，隔离异常访问并保全脱敏审计。严重故障 15 分钟未缓解升级至通知服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

原身份仅能访问批准的方法，越权调用仍然拒绝，审计证明没有未授权材料下发。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/notify.md) · [实际规则](../../../../deploy/observability/prometheus/rules/notify.rules.yaml)
