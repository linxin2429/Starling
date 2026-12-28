# Runbook · IotProcessorRulePointMissing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorRulePointMissing` |
| 所属服务 | `processor`，processor |
| 严重级别 | critical |
| 负责人 | 上行处理服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 上行处理 processor](http://127.0.0.1:3000/d/iot-processor)，UID `iot-processor` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotProcessorRulePointMissing
  expr: |
    sum(increase(iot_processor_rule_points_total{result="missing"}[5m])) > 0
  labels:
    severity: critical
    service: processor
  annotations:
    summary: "切换后的规则样本缺少资格标记"
    description: "近 5 分钟有 {{ $value | humanize }} 个新点缺少必要标记，冻结相交窗口。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-rule-point-missing.md"
```

## 2. 含义

切换后的规则样本缺少资格标记。初始阈值来自[领域设计](../../../design/p3-ingest.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

缺位不能被当作合法的模拟、回填或迟到拒绝。无法证明的点会影响规则判断。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先检查计划分区与实际来源位置，分开核对首次决定、派生输出、脚本转存和回执。

```promql
sum by (result) (increase(iot_processor_rule_points_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"processor"} | level=~"WARN|ERROR"
```

## 6. 处置

核对路由切换水位、processor 版本、信封与点时间、阈值及 writer 的双写回执。隔离残留旧写者并检查证明代次。不能将无标记的历史自动追认为合格。

按分区限制受影响输入，保留已选决定、实际输出与确认链。无法证明连续性时封旧代，禁止交给不识别计划的旧处理器。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至上行处理服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

切换后的新点全部显式分类，回填和模拟仍无资格，旧代写者不再访问当前证明。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-ingest.md) · [实际规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml)
