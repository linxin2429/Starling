# Runbook · IotMqPipelineStreamMissing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotMqPipelineStreamMissing` |
| 所属服务 | `mq`，NATS、消息生产者和消费端 |
| 严重级别 | critical |
| 负责人 | 消息总线服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotMqPipelineStreamMissing
  expr: |
    (
      label_replace(vector(1), "stream_name", "RULE_EXEC", "", "")
      or label_replace(vector(1), "stream_name", "NOTIFY", "", "")
      or label_replace(vector(1), "stream_name", "SUB", "", "")
      or label_replace(vector(1), "stream_name", "INGEST_RECEIPTS", "", "")
      or label_replace(vector(1), "stream_name", "PROC_GUARD", "", "")
      or label_replace(stream:iot_mq_limit_bytes:max{stream_name=~"UPLINK_[0-9]+"} * 0 + 1, "stream_name", "PROC_PLAN_$1", "stream_name", "UPLINK_([0-9]+)")
      or label_replace(0 * count by (service) (up{service=~"rule-sink-.+"}) + 1, "stream_name", "SINK_$1", "service", "rule-sink-(.+)")
      or label_replace(stream:iot_mq_limit_bytes:max{stream_name=~"TELEMETRY_RAW_[0-9]+"} * 0 + 1, "stream_name", "TELEMETRY_$1", "stream_name", "TELEMETRY_RAW_([0-9]+)")
      or label_replace(stream:iot_mq_limit_bytes:max{stream_name=~"TELEMETRY_[0-9]+"} * 0 + 1, "stream_name", "TELEMETRY_RAW_$1", "stream_name", "TELEMETRY_([0-9]+)")
      or label_replace(0 * count(stream:iot_mq_limit_bytes:max{stream_name=~"TELEMETRY(_RAW)?_[0-9]+"}) + 1, "stream_name", "TELEMETRY_RETRY", "", "")
    )
    and on () count(up{service=~"rule-eval|alarm|notify-api"})
    unless on (stream_name) stream:iot_mq_limit_bytes:max
  for: 2m
  labels:
    severity: critical
    service: mq
  annotations:
    summary: "新业务流缺失或 leader 指标中断"
    description: "{{ $labels.stream_name }} 没有 IOT 账号的流上限样本，缺失标志 {{ $value }} 已持续 2 分钟。"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-pipeline-stream-missing.md"
```

## 2. 含义

新业务流缺失或 leader 指标中断。初始阈值来自[领域设计](../../../design/p3-operations.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

缺样时无法断言可用容量或确认进度。可能是流未初始化、选主停顿或 exporter 采集中断。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先核查 IOT 账号的 leader 与 exporter，再比对原流的创建代次、保留策略和相关消费配置。

```promql
count by (stream_name) (jetstream_stream_limit_bytes{job="nats",account_name="IOT",is_stream_leader="true"})
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule.*|alarm|notify.*|processor|data.*"} | level=~"WARN|ERROR"
```

## 6. 处置

先查 NATS 抓取和仲裁，再以运维身份比对流清单、所属账号、过滤与原创建时间。真实流丢失先停止派发和写入采信，保留来源记录，在独立位置核对备份，不得以空流补位。

由平台和对应服务负责人共同限制新输入，保留消费与核对能力。恢复原身份和兼容副本，禁止删流、修改保留头或清空确认位置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至消息总线服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

各必需流均有可信 leader 样本，配置及创建代与原清单一致，实际进度没有回退。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-operations.md) · [实际规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)
