# Runbook · IotDataCheckpointStalled

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataCheckpointStalled` |
| 所属服务 | `data`，data-api 与 data-writer |
| 严重级别 | critical / warning |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDataCheckpointStalled
  expr: |
    max(iot_data_ingest_checkpoint_age_seconds) > 15
  for: 1m
  labels:
    severity: warning
    service: data
  annotations:
    summary: "可用时序检查点推进缓慢"
    description: "最近可用切点滞后 {{ $value | humanizeDuration }}，连续 1 分钟超过 15 秒。"
    runbook_url: "docs/ops/runbooks/data/iot-data-checkpoint-stalled.md"
- alert: IotDataCheckpointStalled
  expr: |
    max(iot_data_ingest_checkpoint_age_seconds) > 300
    or sum by (cause) (increase(iot_data_coverage_gaps_total{source="ingest",cause=~"epoch|missing"}[5m])) > 0
  labels:
    severity: critical
    service: data
  annotations:
    summary: "时序检查点不可证明或超过 5 分钟"
    description: "年龄秒数或 {{ $labels.cause }} 缺位增量为 {{ $value | humanize }}。立即冻结依赖该前缀的计算。"
    runbook_url: "docs/ops/runbooks/data/iot-data-checkpoint-stalled.md"
```

## 2. 含义

可用时序检查点推进缓慢。时序检查点不可证明或超过 5 分钟。初始阈值来自[领域设计](../../../design/p3-data.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

周期判断或重算正在等待一份连续完成的输入证明。无有效切点时年龄从启动检查开始。来源流代不符、未证位已无法补齐或长时间失去可信切点，相关统计不能宣称完整。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板按副本核实检查点年龄、主库连通性、TDengine 熔断和写入义务。持租者核验新位置并报告缺号，备用副本只读已提交的同一代健康检查点，交接后清零旧缺号。新环境在首次采样前由 writer 记录等待时间，data-api 暂不领取静止基线。若持续没有首个检查点，核查 UPLINK、SCRIPT_RETRY 和 EVENTS 的持久消费者、脚本池及外部存储就绪状态。

```promql
max by (source) (iot_data_ingest_missing_sequences)
min(iot_data_ingest_checkpoint_ready)
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"data(-api|-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

核实持有采样租约的 writer，再按 UPLINK、脚本池并集、EVENTS 顺序定位冻结目标内首个缺位。核对 PG 位图、回执、写入记录和未清死信。禁止改满位图或重取更晚目标。

停止受影响的窗口，固定来源代、流创建时间和消费者状态。核查计划关闭边界、回执与持库证据。无法恢复的区间登记 GAP，封旧代并审批切新代，不裸重放回执。

限制新导出与历史重算，保留原始写入、凭证处理和原批次对账。旧版不能识别新证明时必须先封存可信边界。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至时序数据服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

原固定切点各级都完整，ready 恢复且年龄回落。重算仍按原页和原窗口进行。

整个原切点有连续凭证或受影响区间已明确关闭。新代按独立边界采信，未跨代拼接。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-data.md) · [实际规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml)
