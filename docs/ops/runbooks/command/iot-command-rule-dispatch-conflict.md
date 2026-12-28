# Runbook · IotCommandRuleDispatchConflict

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandRuleDispatchConflict` |
| 所属服务 | `command`，command 与 rule-eval |
| 严重级别 | critical |
| 负责人 | 设备命令服务负责人 |
| 值班组 | 安全值班 |
| 看板 | [IoT 平台 / 指令下发 command](http://127.0.0.1:3000/d/iot-command)，UID `iot-command` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotCommandRuleDispatchConflict
  expr: |
    sum by (trigger,result) (increase(iot_command_rule_dispatch_total{result=~"hash_mismatch|epoch_regression"}[5m])) > 0
  labels:
    severity: critical
    service: command
    team: security
  annotations:
    summary: "规则命令的意图摘要或代次不一致"
    description: "{{ $labels.trigger }} 近 5 分钟出现 {{ $value | humanize }} 次 {{ $labels.result }}。"
    runbook_url: "docs/ops/runbooks/command/iot-command-rule-dispatch-conflict.md"
```

## 2. 含义

规则命令的意图摘要或代次不一致。初始阈值来自[领域设计](../../../design/p3-integration.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

同一请求键携带不同意图，或来源重用了已失效代次。重试可能对设备产生第二次效果。

## 4. 严重级别与响应时限

critical 由安全值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先判断命令是否已经进入实际设备通道，再核对规则动作、命令意图和已授权证据。

```promql
sum by (trigger,result) (increase(iot_command_rule_dispatch_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"command|rule.*"} | level=~"WARN|ERROR"
```

## 6. 处置

立即隔离来源的新增派发，只读对照原命令、动作意图、授权修订和审计。核查是否已下行及设备回执。不得重建请求键或强制覆盖摘要。

冻结对应规则的新增命令，保留设备回执。只能按原意图核对，禁止为消除告警重新签发。

## 7. 升级路径

立即通知安全负责人和仓库所有者，隔离异常访问并保全脱敏审计。严重故障 15 分钟未缓解升级至设备命令服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

同一动作只对应一个原命令，失效代次遭拒且无新增下行，修复审计已核实。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-integration.md) · [实际规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml)
