# Runbook · IotInfraP3UnitUnavailable

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraP3UnitUnavailable` |
| 所属服务 | `infra`，集群管理面及 P3 角色 |
| 严重级别 | critical |
| 负责人 | 平台基础设施服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotInfraP3UnitUnavailable
  expr: |
    (
      label_replace(vector(1), "unit", "rule-eval", "", "")
      or label_replace(vector(1), "unit", "alarm", "", "")
      or label_replace(vector(1), "unit", "script-r0", "", "")
      or label_replace(vector(1), "unit", "notify-api", "", "")
      or label_replace(vector(1), "unit", "notify-egress", "", "")
      or (
        (
          label_replace(vector(1), "unit", "iam-egress", "", "")
          or label_replace(vector(1), "unit", "ota", "", "")
        ) and on () up{job="prometheus",p4_units="enabled"}
      )
      or label_replace(
        0 * stream:iot_mq_limit_bytes:max{stream_name=~"SINK_[a-z][a-z0-9-]*"} + 1,
        "unit", "rule-sink-$1", "stream_name", "SINK_(.+)"
      )
    )
    and on () (stream:iot_mq_limit_bytes:max{stream_name="RULE_EXEC"} > 0)
    unless on (unit) (
      label_replace(
        label_replace(
          (iot_app_ready == 1)
            and on (job, instance) (time() - iot_app_readiness_timestamp_seconds < 60)
            and on (job, instance) (up == 1),
          "unit", "$1", "service", "(.+)"
        ), "unit", "$1", "workload", "(script-r0)"
      )
    )
  for: 2m
  labels:
    severity: critical
    service: infra
  annotations:
    summary: "已启用的业务单元没有近期就绪副本"
    description: "{{ $labels.unit }} 连续 2 分钟缺少可抓取且探针新鲜的就绪副本，缺失标志 {{ $value }}。"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-p3-unit-unavailable.md"
```

## 2. 含义

已启用的业务单元没有近期就绪副本。初始阈值来自[领域设计](../../../design/p3-operations.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

本地 Prometheus 自抓取目标标记 `p4_units="enabled"` 时，同时检查 iam-egress 和 ota。升级期间只在两个单元都应运行时添加该标记。任一单元的全部抓取目标消失也会触发告警。

控制面、告警接管或分组交付可能中断。只把有实际健康探测的副本计入。单独的抓取成功不能证明应用就绪。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先比对发布期望清单、DNS 与抓取，再核对管理探针、网络策略以及真实请求是否通过。

```promql
max by (service, instance) (iot_app_ready and on(job, instance) (time() - iot_app_readiness_timestamp_seconds < 60))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule.*|alarm|notify.*|script.*|iam-egress|ota"} | level=~"WARN|ERROR"
```

## 6. 处置

核对发布期望副本、发现目标、最近探针、管理端口与依赖。按服务恢复 PG、密钥、签发方公钥和消费者，保留兼容的待办恢复进程，避免因共享依赖反复重启。

冻结相关镜像和网络策略变更。只能回到同时满足访问边界与存量证据读取条件的版本，安全例外由安全值班复核。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至平台基础设施服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

每个已启用角色至少一个副本最近 60 秒探测成功，单组恢复后用受控收件核实交付，未确认记录继续推进。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-operations.md) · [实际规则](../../../../deploy/observability/prometheus/rules/infra.rules.yaml)
