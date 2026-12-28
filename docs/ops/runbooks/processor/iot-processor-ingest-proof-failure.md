# Runbook · IotProcessorIngestProofFailure

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorIngestProofFailure` |
| 所属服务 | `processor`，processor |
| 严重级别 | critical |
| 负责人 | 上行处理服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 上行处理 processor](http://127.0.0.1:3000/d/iot-processor)，UID `iot-processor` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotProcessorIngestProofFailure
  expr: |
    sum by (stage) (increase(iot_processor_ingest_failures_total{stage=~"guard|verify_timeout|corrupt"}[5m])) > 0
  labels:
    severity: critical
    service: processor
  annotations:
    summary: "上行决定的保护或校验失败"
    description: "{{ $labels.stage }} 近 5 分钟出现 {{ $value | humanize }} 次保护失败，核查分区和来源代。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-ingest-proof-failure.md"
```

## 2. 含义

上行决定的保护或校验失败。初始阈值来自[领域设计](../../../design/p3-ingest.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

当前决定可能无法证明是首次结果，继续派生或确认源项会破坏对账。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先检查计划分区与实际来源位置，分开核对首次决定、派生输出、脚本转存和回执。

```promql
sum by (stage) (increase(iot_processor_ingest_failures_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"processor"} | level=~"WARN|ERROR"
```

## 6. 处置

保留受影响来源，停止未证的派生与清理。核查原来源代、guard 创建信息、写入槽、PG 维护意图和流保护序号。写入结果不明时由授权运维比对原位置，禁止重建空 guard。

按分区限制受影响输入，保留已选决定、实际输出与确认链。无法证明连续性时封旧代，禁止交给不识别计划的旧处理器。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至上行处理服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

校验恢复，原位置重投沿用相同字节，所有业务输出与回执被确认后才推进源项。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-ingest.md) · [实际规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml)
