# Runbook · IotDataRollupLate

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataRollupLate` |
| 所属服务 | `data`，data-api 与 data-writer |
| 严重级别 | warning |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDataRollupLate
  expr: |
    max by (granularity) (
      (iot_data_rollup_overdue > 0) and (time() - iot_data_rollup_scan_timestamp_seconds < 300)
    )
  for: 10m
  labels:
    severity: warning
    service: data
    condition: overdue
  annotations:
    summary: "近期汇总窗口持续逾期"
    description: "{{ $labels.granularity }} 有 {{ $value | humanize }} 个窗口逾期，连续 10 分钟非零。"
    runbook_url: "docs/ops/runbooks/data/iot-data-rollup-late.md"
- alert: IotDataRollupLate
  expr: |
    (
      label_replace(vector(1), "granularity", "hour", "", "")
      or label_replace(vector(1), "granularity", "day", "", "")
    )
    and on () count(up{service="data-api"} offset 1m)
    unless on (granularity) (
      time() - max by (granularity) (iot_data_rollup_scan_timestamp_seconds) < 60
    )
  for: 4m
  labels:
    severity: warning
    service: data
    condition: missing
  annotations:
    summary: "汇总巡检未提供近期统计"
    description: "{{ $labels.granularity }} 未完成近期扫描，连续 5 分钟缺样标志为 {{ $value }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-rollup-late.md"
```

## 2. 含义

近期汇总窗口持续逾期。汇总巡检未提供近期统计。初始阈值来自[领域设计](../../../design/p3-data.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

近期小时或日窗口无法在约定时限可见。补算和首次发布应分别统计。没有完整扫描就无法判定存量，旧零值可能掩盖积压。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先区分交互请求与写入义务。按原切点、覆盖修订和来源确认顺序复核，不将无数据解释为零。

```promql
sum by (granularity,result) (increase(iot_data_rollup_windows_total[15m]))
time() - max by (granularity) (iot_data_rollup_scan_timestamp_seconds)
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"data(-api|-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

核对原计划分钟、确认前缀、授权、停租代次和失败批次。先恢复近期窗口，再在 KEEP 内按原目标补算。过期区间保留缺口，不以移动计划时刻消除逾期。

检查 data-api 抓取、巡检租约、租户轮转游标和主库查询错误。恢复每分钟一次的完整扫描，不将中途失败的结果发布为零。

限制新导出与历史重算，保留原始写入、凭证处理和原批次对账。旧版不能识别新证明时必须先封存可信边界。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至时序数据服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

近期目标已按原窗口完整发布，逾期清零，修复与首次发布数量可分别核对。

小时和日的统计水位均按分钟更新。对照实际待发布行核实上报值。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-data.md) · [实际规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml)
