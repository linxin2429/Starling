# Runbook · IotPushUpdateDropped

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushUpdateDropped` |
| 所属服务 | `push`，push 与原事实服务 |
| 严重级别 | warning |
| 负责人 | 实时提示服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 实时订阅 push](http://127.0.0.1:3000/d/iot-push)，UID `iot-push` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotPushUpdateDropped
  expr: |
    sum by (kind,reason) (increase(iot_push_p3_dropped_total[5m])) > 0
  labels:
    severity: warning
    service: push
  annotations:
    summary: "实时业务提示被丢弃"
    description: "{{ $labels.kind }} 过去 5 分钟因 {{ $labels.reason }} 丢弃 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/push/iot-push-update-dropped.md"
```

## 2. 含义

实时业务提示被丢弃。初始阈值来自[领域设计](../../../design/p3-integration.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

部分客户端需要回读原服务。授权拒绝、正常关闭与资源溢出含义不同，不能据此推算业务丢件。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。按业务种类检查源事实、core 提示、会话授权和实际写出。以授权用户的回读结果为准。

```promql
sum by (kind,reason) (rate(iot_push_p3_dropped_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"push|alarm|notify.*"} | level=~"WARN|ERROR"
```

## 6. 处置

对授权类丢弃核实撤权和访问范围。对队列或内存类检查副本、租户总预算与慢连接。按原授权重连并重新获取完整状态，不重放其他主体的帧。

收紧影响连接的发送，保持权限失效链和回读接口。只在旧会话已失效后允许重新订阅。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至实时提示服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

合法连接可恢复当前状态，慢连接受限，撤权后仍无帧下发。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-integration.md) · [实际规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml)
