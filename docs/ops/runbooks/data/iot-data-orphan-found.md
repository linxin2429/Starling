# Runbook · IotDataOrphanFound

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataOrphanFound` |
| 所属服务 | `data`，data-api 与 data-writer |
| 严重级别 | warning |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDataOrphanFound
  expr: |
    sum by (kind) (increase(iot_data_orphan_findings_total[1h])) > 0
  labels:
    severity: warning
    service: data
    condition: orphan
  annotations:
    summary: "分析巡检发现孤儿引用"
    description: "过去一小时 {{ $labels.kind }} 类新增孤儿 {{ $value | humanize }} 个。"
    runbook_url: "docs/ops/runbooks/data/iot-data-orphan-found.md"
- alert: IotDataOrphanFound
  expr: |
    time() - max(iot_data_last_inspection_timestamp_seconds) > 26 * 3600
     or (max(up{service="data-api"} == 1) unless max(iot_data_last_inspection_timestamp_seconds))
  for: 10m
  labels:
    severity: warning
    service: data
    condition: stale
  annotations:
    summary: "分析巡检超过每日完成时限"
    description: "连续 10 分钟无法核实最近 26 小时内的完整巡检，检查启动追赶与双侧核对进度。"
    runbook_url: "docs/ops/runbooks/data/iot-data-orphan-found.md"
```

## 2. 含义

分析巡检发现孤儿引用。分析巡检超过每日完成时限。初始阈值来自[领域设计](../../../design/p3-data.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

任务、清单、配额或前缀的所属关系可能中断，自动清理可能进一步丢失证据。最近一轮完整性结论过期。没有新增孤儿计数也不能保证引用完整。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先区分交互请求与写入义务。按原切点、覆盖修订和来源确认顺序复核，不将无数据解释为零。

```promql
time() - max(iot_data_last_inspection_timestamp_seconds)
max by (instance) (iot_data_last_inspection_timestamp_seconds)
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"data(-api|-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

以原租户及计划日核对审计、清理钩子、任务终态和中断位置。冻结相关自动清理。按可证明的业务修复流程恢复归属，禁止巡检直接删除。

核对内置检查登记、计时交付、巡检租约和主库最后完成时刻。按原计划日从持久游标恢复，禁止只刷新指标或完成时间。

限制新导出与历史重算，保留原始写入、凭证处理和原批次对账。旧版不能识别新证明时必须先封存可信边界。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至时序数据服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

相同范围复扫没有新增孤儿，原异常均有归属或经批准保留的处置记录。

各类巡检完成并落库，超过 26 小时的积压消失，失败区间有补查记录。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-data.md) · [实际规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml)
