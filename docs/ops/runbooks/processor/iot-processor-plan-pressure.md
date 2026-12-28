# Runbook · IotProcessorPlanPressure

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorPlanPressure` |
| 所属服务 | `processor`，processor |
| 严重级别 | critical / warning |
| 负责人 | 上行处理服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 上行处理 processor](http://127.0.0.1:3000/d/iot-processor)，UID `iot-processor` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotProcessorPlanPressure
  expr: |
    max by (partition) (iot_processor_ingest_plan_usage_ratio) >= 0.7
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "上行计划分区需限制新输入"
    description: "分区 {{ $labels.partition }} 计划占用 {{ $value | humanizePercentage }}，达到 70% 保护线。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-plan-pressure.md"
- alert: IotProcessorPlanPressure
  expr: |
    max by (partition) (iot_processor_ingest_plan_usage_ratio) >= 0.8
  labels:
    severity: critical
    service: processor
  annotations:
    summary: "上行计划分区需停止新接入"
    description: "分区 {{ $labels.partition }} 计划占用 {{ $value | humanizePercentage }}，达到 80% 保护线。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-plan-pressure.md"
```

## 2. 含义

上行计划分区需限制新输入。上行计划分区需停止新接入。初始阈值来自[领域设计](../../../design/p3-ingest.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

若计划空间不足，同一原位置的不可变决定无法可靠持久化，继续接入会扩大未决前缀。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先检查计划分区与实际来源位置，分开核对首次决定、派生输出、脚本转存和回执。

```promql
stream:iot_mq_remaining_bytes:min{stream_name=~"PROC_PLAN_[0-9]+|PROC_GUARD"}
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"processor"} | level=~"WARN|ERROR"
```

## 6. 处置

限制新输入。比较最早未闭块、剩余字节、最坏在途量及 guard 序号。只允许维护身份按已提交的精确关闭范围清理。没有合格范围时先扩容，禁止裸 Purge。

停止新接入。比较最早未闭块、剩余字节、最坏在途量及 guard 序号。只允许维护身份按已提交的精确关闭范围清理。没有合格范围时先扩容，禁止裸 Purge。

按分区限制受影响输入，保留已选决定、实际输出与确认链。无法证明连续性时封旧代，禁止交给不识别计划的旧处理器。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至上行处理服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

已留足未决块与复制开销，占用回到 70% 以下，原序号的计划和关闭边界均能查证。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-ingest.md) · [实际规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml)
