# Runbook · IotIamGrantCheckErrors

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamGrantCheckErrors` |
| 所属服务 | `iam`，iam |
| 严重级别 | warning |
| 负责人 | 身份与权限服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 身份与访问 iam](http://127.0.0.1:3000/d/iot-iam)，UID `iot-iam` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotIamGrantCheckErrors
  expr: |
    sum by (caller) (increase(iot_iam_grant_checks_total{result="error"}[5m]))
    / (sum by (caller) (increase(iot_iam_grant_checks_total[5m])) >= 100) > 0.01
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "授权复核的依赖错误比例偏高"
    description: "{{ $labels.caller }} 近 5 分钟至少 100 个样本，依赖错误率为 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-grant-check-errors.md"
```

## 2. 含义

授权复核的依赖错误比例偏高。初始阈值来自[领域设计](../../../design/p3-integration.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

依赖授权的派发和数据访问可能被系统拒绝，明确的业务拒绝未计入错误数。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。确认来源身份、受众与主库读取。失败期间不允许默认全范围授权。

```promql
sum by (caller,result) (increase(iot_iam_grant_checks_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"iam"} | level=~"WARN|ERROR"
```

## 6. 处置

先查 IAM 主库、授权服务连接、调用方 kid、开关、时钟和版本变化。限制异常重试并按原身份恢复。禁止延长授权租约或采用不带范围的兜底权限。

必要时撤销异常身份或限制具体调用方。恢复沿用批准的最小权限，先复验撤权负例。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至身份与权限服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

具备足够样本的每个调用方错误率低于 1%，获准调用恢复且撤权仍有效。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-integration.md) · [实际规则](../../../../deploy/observability/prometheus/rules/iam.rules.yaml)
