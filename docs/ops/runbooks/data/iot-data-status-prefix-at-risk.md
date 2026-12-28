# Runbook · IotDataStatusPrefixAtRisk

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataStatusPrefixAtRisk` |
| 所属服务 | `data`，data-api 与 data-writer |
| 严重级别 | warning |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDataStatusPrefixAtRisk
  expr: |
    max(iot_data_status_prefix_at_risk) > 0
  labels:
    severity: warning
    service: data
  annotations:
    summary: "状态基线临近保留边界"
    description: "有 {{ $value | humanize }} 个状态序列距离失去完整前缀不足一小时，且下一基线尚未就绪。"
    runbook_url: "docs/ops/runbooks/data/iot-data-status-prefix-at-risk.md"
```

## 2. 含义

状态基线临近保留边界。初始阈值来自[领域设计](../../../design/p3-data.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

状态区间的起点可能无法由历史证明，当前在线状态无法反推旧基线。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先区分交互请求与写入义务。按原切点、覆盖修订和来源确认顺序复核，不将无数据解释为零。

```promql
sum by (cause) (increase(iot_data_status_prefix_invalid_total[1h]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"data(-api|-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

优先恢复状态折叠，停止缩短 KEEP。核查旧截点、最早可读事件、迟到修正和新基线的发布。已经越界的序列先阻断依赖，再以可证历史重建。无法重算且损失已核清的设备，参照[定向补建](../../p3-upgrade.md#53-指定设备的连接前缀补建)手册，禁止直接回填当前状态或覆盖仍有效的历史。

限制新导出与历史重算，保留原始写入、凭证处理和原批次对账。旧版不能识别新证明时必须先封存可信边界。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至时序数据服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

新旧基线交接覆盖相同原时段。越界序列没有被当前值填补，风险存量归零。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-data.md) · [实际规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml)
