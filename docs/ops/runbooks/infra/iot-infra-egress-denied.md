# Runbook · IotInfraEgressDenied

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraEgressDenied` |
| 所属服务 | `infra`，集群管理面及 P3 角色 |
| 严重级别 | warning |
| 负责人 | 平台基础设施服务负责人 |
| 值班组 | 安全值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotInfraEgressDenied
  expr: |
    sum by (reason) (increase(iot_egress_blocked_total{service=~"rule-sink-.+|notify-egress|iam-egress"}[5m])) > 0
  labels:
    severity: warning
    service: infra
    team: security
  annotations:
    summary: "隔离出站单元拦截了访问"
    description: "5 分钟内因 {{ $labels.reason }} 拦截 {{ $value | humanize }} 次。核对目标策略与独立网络层。"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-egress-denied.md"
```

## 2. 含义

隔离出站单元拦截了访问。初始阈值来自[领域设计](../../../design/p3-operations.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

合法目标配置错误或外部地址已变化，阻断可能影响特定组的通知或转发。拒绝计数本身不能证明有越权连接。

## 4. 严重级别与响应时限

warning 由安全值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先比对发布期望清单、DNS 与抓取，再核对管理探针、网络策略以及真实请求是否通过。

```promql
sum by (service,reason) (increase(iot_egress_blocked_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule.*|alarm|notify.*|script.*|iam-egress"} | level=~"WARN|ERROR"
```

## 6. 处置

在受权界面对照审批版本、证书、DNS 分类和 CNI 流日志。若实际连通禁址，立即隔离出口和材料签发，撤权并联系安全负责人。禁止加宽网段、关闭 TLS 校验或绕过统一拨号器。

冻结相关镜像和网络策略变更。只能回到同时满足访问边界与存量证据读取条件的版本，安全例外由安全值班复核。

## 7. 升级路径

立即通知安全负责人和仓库所有者，隔离异常访问并保全脱敏审计。严重故障 15 分钟未缓解升级至平台基础设施服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

预期拒绝有对应的安全审计，禁止目的的连接数为零。受控正例和负例均通过后由安全值班确认。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-operations.md) · [实际规则](../../../../deploy/observability/prometheus/rules/infra.rules.yaml)
