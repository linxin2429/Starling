# Runbook · IotNotifyReadyBacklog

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotNotifyReadyBacklog` |
| 所属服务 | `notify`，notify-api 与 notify-egress |
| 严重级别 | warning |
| 负责人 | 通知服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 通知与站内信 notify](http://127.0.0.1:3000/d/iot-notify)，UID `iot-notify` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotNotifyReadyBacklog
  expr: |
    max by (kind,channel) (iot_notify_ready_age_seconds) > 30
  for: 2m
  labels:
    severity: warning
    service: notify
  annotations:
    summary: "可调度通知持续积压"
    description: "{{ $labels.kind }} / {{ $labels.channel }} 最老可执行工作已等待 {{ $value | humanizeDuration }}，连续 2 分钟超过 30 秒。"
    runbook_url: "docs/ops/runbooks/notify/iot-notify-ready-backlog.md"
```

## 2. 含义

可调度通知持续积压。初始阈值来自[领域设计](../../../design/notify.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

合法且已到计划时刻的通知无法及时推进。显式免打扰或尚在合并窗口的目标不在此分母。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先看控制面接管和出站许可，再看物理尝试、报告与可验证回证。未知项单列，不通过重复发送探测。

```promql
max by (kind,channel,instance) (iot_notify_ready_age_seconds)
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"notify(-api|-egress)?"} | level=~"WARN|ERROR"
```

## 6. 处置

检查分片、PG 连接、IAM 许可耗时与健康渠道空闲槽。按渠道停用故障端点的新许可，保留接管、回证和本人入箱。若积压跨渠道，优先恢复分片与主库。

由值班人申请，通知负责人和独立审批人核准 DisableNotificationRoute 或 DisableChannel。紧急时在出口撤权，保留接管、报告和查询。恢复须核对批准修订、原许可与未知项，再分渠道开放。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至通知服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

所有健康渠道连续两个检查窗口低于 30 秒。已接管目标按原时刻续算，暂停的端点经批准逐一恢复。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/notify.md) · [实际规则](../../../../deploy/observability/prometheus/rules/notify.rules.yaml)
