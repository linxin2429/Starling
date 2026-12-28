# Runbook · IotAlarmDeadLetter

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotAlarmDeadLetter` |
| 所属服务 | `alarm`，alarm |
| 严重级别 | critical |
| 负责人 | 告警服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 告警实例、升级与值班 alarm](http://127.0.0.1:3000/d/iot-alarm)，UID `iot-alarm` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotAlarmDeadLetter
  expr: |
    max(iot_mq_outbox_dead_records{svc=~"alarm"}) > 0
    or sum by (consumer,reason) (increase(iot_mq_dlq_messages_total{consumer=~"alarm-.+"}[5m])) > 0
  labels:
    severity: critical
    service: alarm
  annotations:
    summary: "告警出现隔离事务消息或新死信"
    description: "告警隔离行数或 5 分钟新增死信为 {{ $value | humanize }}，核对失败分类与原意图。"
    runbook_url: "docs/ops/runbooks/alarm/iot-alarm-dead-letter.md"
```

## 2. 含义

告警出现隔离事务消息或新死信。初始阈值来自[领域设计](../../../design/alarm.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

告警实例、升级阶段和通知意图的部分工作停止自动推进。直接重放可能引入第二次外部效果。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。分别核对持久接管、实际生效、实例变更、值班路由和回证。按信号序号追查，禁止根据通知数反推实例数。

```promql
sum by (consumer,reason) (increase(iot_mq_dlq_messages_total{consumer=~"alarm-.+"}[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"alarm"} | level=~"WARN|ERROR"
```

## 6. 处置

按业务查询和审计区分持久隔离与 DLQ，查原 mid、摘要、版本、授权、已接管阶段和错误分类。隔离行仅在原因消除且审批通过后依原记录恢复。死信先登记处置结论，禁止整批裸重放。

先冻结新发布。经告警负责人批准用 DisableAlarmPolicy 停用单项新判断。保留原实例查询、交接、回执和审计，已发效果单独处置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至告警服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

所有旧项均已对账，隔离存量清零或有隔离审批。5 分钟不再新增死信，业务效果无重复。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/alarm.md) · [实际规则](../../../../deploy/observability/prometheus/rules/alarm.rules.yaml)
