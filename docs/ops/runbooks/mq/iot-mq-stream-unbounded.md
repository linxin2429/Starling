# Runbook · IotMqStreamUnbounded

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `mq`，平台基础设施组与受影响服务负责人 |
| 严重级别 | warning |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-17，promtool 触发与恢复测试，未进行生产故障演练 |

## 1. 告警定义

```yaml
- alert: IotMqStreamUnbounded
  expr: stream:iot_mq_limit_bytes:max <= 0
  for: 5m
  labels:
    severity: warning
    service: mq
  annotations:
    summary: "JetStream 业务流缺少容量上限"
    description: "{{ $labels.stream_name }} 的 MaxBytes 为 {{ $value }}，连续 5 分钟无法估算有效缓冲时长"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-stream-unbounded.md"
```

## 2. 含义

业务流未配置正数 MaxBytes 并持续 5 分钟。旧环境可能仍沿用无限容量，也可能有初始化任务回写了默认值。选主 KV 不在检查范围内。

## 3. 影响

该流可能挤占其他流或选主 KV 的空间。没有有效容量分母时不会产生预计缓冲时长，需同时核对节点总用量。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，目标 4 小时内缓解。出现拒写或数据丢失风险时立即升级。

## 5. 排查步骤

在看板确认受影响流和存储用量，用下列查询找出实际占用及历史上限。

```promql
stream:iot_mq_limit_bytes:max <= 0
stream:iot_mq_stored_bytes:max
max_over_time(stream:iot_mq_limit_bytes:max[7d])
```

在管理上下文执行只读查询。将示例 DOMAIN 替换为告警中的 stream_name。

```bash
iotctl nats status
nats stream info DOMAIN
nats stream report
```

比对已部署 iotctl 版本、挂载的配置和最近一次初始化日志。

## 6. 处置

1. 确认已有占用和增长速度，先准备节点空间，再为该流配置高于占用且覆盖维护窗口的上限。同步调整单副本总预算。
2. 暂停相关写入，用当前版本的 `iotctl nats init` 执行预检和迁移。预检失败时保留原流，按错误核对容量与保留参数。
3. 执行 `iotctl nats status` 并复核每条流的已用字节、消息数和 MaxBytes 后恢复写入。

回退服务或配置前遵循[变更与回滚](README.md#变更与回滚)，保留消息和消费位置。

## 7. 升级路径

按[响应与升级](README.md#响应与升级)通知值班工程师及受影响服务负责人。审计、吊销或租户边界异常时同步安全值班。

## 8. 事后

确认对应上限为正，全部业务流能计算缓冲时长。有余量的空闲流显示正无穷。持续观察 30 分钟，记录时间线、影响范围和恢复证据。

## 9. 相关链接

[共同检查](README.md#共同检查) · [容量设计](../../../design/jetstream.md) · [告警规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml) · [部署与升级](../../iotctl.md#7-nats-jetstream-初始化)
