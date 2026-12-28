# Runbook · IotDataMirrorCoverageLost

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataMirrorCoverageLost` |
| 所属服务 | `data`，data-api 与 data-writer |
| 严重级别 | critical |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDataMirrorCoverageLost
  expr: |
    sum by (cause) (increase(iot_data_coverage_gaps_total{source="mirror"}[5m])) > 0
  labels:
    severity: critical
    service: data
  annotations:
    summary: "镜像出现新的时序覆盖缺口"
    description: "近 5 分钟镜像因 {{ $labels.cause }} 新增 {{ $value | humanize }} 个缺口。"
    runbook_url: "docs/ops/runbooks/data/iot-data-mirror-coverage-lost.md"
```

## 2. 含义

镜像出现新的时序覆盖缺口。初始阈值来自[领域设计](../../../design/p3-data.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

即使原始库有数据，镜像缺口仍可能导致跨设备或周期判断漏算。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先区分交互请求与写入义务。按原切点、覆盖修订和来源确认顺序复核，不将无数据解释为零。

```promql
sum by (source,cause) (increase(iot_data_coverage_gaps_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"data(-api|-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

立即冻结相交窗口。核对 processor 版本、写入代、原位资格、路由剪枝和两处写入回执。只在同源记录双写、实际探针及完整前缀都证实后恢复覆盖，不能缩短窗口。

限制新导出与历史重算，保留原始写入、凭证处理和原批次对账。旧版不能识别新证明时必须先封存可信边界。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至时序数据服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

同一路由原表与镜像均可复核，修复序号单调且只分配一次。不能证明的旧区间保留缺口。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-data.md) · [实际规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml)
