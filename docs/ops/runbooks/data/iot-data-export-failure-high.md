# Runbook · IotDataExportFailureHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataExportFailureHigh` |
| 所属服务 | `data`，data-api 与 data-writer |
| 严重级别 | warning |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDataExportFailureHigh
  expr: |
    (
      sum(increase(iot_data_export_duration_seconds_count{result="failed_dependency"}[15m]))
      / (sum(increase(iot_data_export_duration_seconds_count{result=~"succeeded|failed_dependency|failed_business"}[15m])) >= 10)
    ) > 0.1
  for: 5m
  labels:
    severity: warning
    service: data
  annotations:
    summary: "分析导出的依赖故障率持续偏高"
    description: "15 分钟内至少 10 个非取消终态，依赖失败率 {{ $value | humanizePercentage }}，连续 5 分钟超过 10%。"
    runbook_url: "docs/ops/runbooks/data/iot-data-export-failure-high.md"
```

## 2. 含义

分析导出的依赖故障率持续偏高。初始阈值来自[领域设计](../../../design/p3-data.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

设备查询可用时，导出仍可能因对象存储、暂存或签发失败而不可用。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先区分交互请求与写入义务。按原切点、覆盖修订和来源确认顺序复核，不将无数据解释为零。

```promql
sum by (format,result) (increase(iot_data_export_duration_seconds_count[15m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"data(-api|-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

核对对象存储、未完成上传、并发额度、超时和生命周期。限制新导出，既有任务保留原授权与进度。失败后的新任务需重新授权。疑似误签时立即撤销访问并按安全流程隔离涉事对象。

限制新导出与历史重算，保留原始写入、凭证处理和原批次对账。旧版不能识别新证明时必须先封存可信边界。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至时序数据服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

受控导出完整、可读且只有获准主体可访问。失败率低于 10%，残留上传与暂存均有清理记录。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-data.md) · [实际规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml)
