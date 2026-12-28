# Runbook · IotDataGrantCheckUnavailable

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataGrantCheckUnavailable` |
| 所属服务 | `data`，data-api 与 data-writer |
| 严重级别 | warning |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDataGrantCheckUnavailable
  expr: |
    sum(increase(iot_data_grants_total{result="unavailable"}[1m])) > 0
  for: 5m
  labels:
    severity: warning
    service: data
  annotations:
    summary: "分析数据的主库授权复核持续失败"
    description: "近 1 分钟有 {{ $value | humanize }} 次依赖错误，已连续 5 分钟非零。"
    runbook_url: "docs/ops/runbooks/data/iot-data-grant-check-unavailable.md"
```

## 2. 含义

分析数据的主库授权复核持续失败。初始阈值来自[领域设计](../../../design/p3-data.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

查询、归档、导出、签发或策略更新因不能证明授权而被拒。不能将依赖错误解释为允许。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先区分交互请求与写入义务。按原切点、覆盖修订和来源确认顺序复核，不将无数据解释为零。

```promql
sum by (operation,result) (increase(iot_data_grants_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"data(-api|-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

按操作核对 IAM 与 device 主库、部门版本、调用身份和连接超时。暂停依赖失败的操作，保留已提交进度。禁止启用默认 ALL 或复用过期授权。

限制新导出与历史重算，保留原始写入、凭证处理和原批次对账。旧版不能识别新证明时必须先封存可信边界。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至时序数据服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

授权依赖恢复，逐批重验原操作。缩权负例仍拒绝，旧签名没有扩大可见范围。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-data.md) · [实际规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml)
