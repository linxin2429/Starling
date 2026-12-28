# Runbook · IotMqEvidenceBufferLow

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotMqEvidenceBufferLow` |
| 所属服务 | `mq`，NATS、消息生产者和消费端 |
| 严重级别 | warning |
| 负责人 | 消息总线服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotMqEvidenceBufferLow
  expr: |
    iot_mq_stream_buffer_seconds{stream=~"INGEST_RECEIPTS|RULE_EXEC"} < 1800
  for: 2m
  labels:
    severity: warning
    service: mq
  annotations:
    summary: "处理凭证或执行摘要缓冲不足 30 分钟"
    description: "{{ $labels.stream }} 连续 2 分钟预计仅剩 {{ $value | humanizeDuration }}，核实最老消息年龄及磁盘余量。"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-evidence-buffer-low.md"
```

## 2. 含义

处理凭证或执行摘要缓冲不足 30 分钟。初始阈值来自[领域设计](../../../design/p3-operations.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

凭证积压会阻塞周期窗口，执行记录积压会推迟核销。入流字节估算无法覆盖按时间淘汰的风险。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先核查 IOT 账号的 leader 与 exporter，再比对原流的创建代次、保留策略和相关消费配置。

```promql
min by (stream) (iot_mq_stream_buffer_seconds{stream=~"INGEST_RECEIPTS|RULE_EXEC"})
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule.*|alarm|notify.*|processor|data.*"} | level=~"WARN|ERROR"
```

## 6. 处置

停止对应维护，核对流的 MaxAge、首条记录时间、剩余字节、待确认及消费者熔断。恢复 data-ingest-receipt 的 PG 位图或 data-rule-exec 的 TDengine 写入。留足最短缓冲，必要时约束新增输入。

由平台和对应服务负责人共同限制新输入，保留消费与核对能力。恢复原身份和兼容副本，禁止删流、修改保留头或清空确认位置。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至消息总线服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

流的时间与字节两种余量均覆盖预期维护时长，未证位数或未核销字节持续下降。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-operations.md) · [实际规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)
