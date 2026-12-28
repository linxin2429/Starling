# device 值班手册

本地看板 [iot-device](http://127.0.0.1:3000/d/iot-device)，管理端口 19094。规则和阈值见 [device.rules.yaml](../../../../deploy/observability/prometheus/rules/device.rules.yaml)，30 天预算见 [Sloth 规格](../../../../deploy/observability/slo/device.yaml)。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotDeviceInternalAvailabilityBudgetBurn](iot-device-internal-availability-budget-burn.md) | critical / warning | 平台值班 | 内部 gRPC 服务的错误预算加速消耗 |
| [IotDeviceInternalLatencyBudgetBurn](iot-device-internal-latency-budget-burn.md) | critical / warning | 平台值班 | 内部三个点查询耗时超过 100ms 的比例偏高 |
| [IotDeviceApiAvailabilityBudgetBurn](iot-device-api-availability-budget-burn.md) | critical / warning | 平台值班 | 北向设备、分组或文件任务请求出现服务端错误 |
| [IotDeviceInternalCallsDenied](iot-device-internal-calls-denied.md) | warning | 平台值班 | 服务令牌已识别，但调用方没有对应方法的权限 |
| [IotDeviceAuthContextBurst](iot-device-auth-context-burst.md) | info | 安全值班 | 认证上下文读取量超过前一小时十分钟均值的十倍和绝对门槛 |
| [IotDeviceInternalCallsBurst](iot-device-internal-calls-burst.md) | info | 安全值班 | 单个服务读取设备集合或身份的次数异常 |
| [IotDeviceSecretRevealBurst](iot-device-secret-reveal-burst.md) | warning | 安全值班 | 10 分钟内查看设备密钥超过 2000 次 |
| [IotDeviceSecretResetBurst](iot-device-secret-reset-burst.md) | warning | 安全值班 | 10 分钟内重置设备密钥超过 500 次 |
| [IotDeviceStatusInvalid](iot-device-status-invalid.md) | warning | 平台值班 | 消费到租户不一致或字段非法的状态事件 |
| [IotDeviceProductDeleteUnverified](iot-device-product-delete-unverified.md) | warning | 平台值班 | 删除通知到达时，权威产品服务仍认可产品存在 |
| [IotDeviceRetainedUnderDeletedProduct](iot-device-retained-under-deleted-product.md) | warning | 平台值班 | 产品已核实删除，仍存在早于竞态窗口的设备 |
| [IotDeviceStatusConsumerLagHigh](iot-device-status-consumer-lag-high.md) | warning | 平台值班 | 各状态分区去重后的待拉取总数超过 10000 持续 5 分钟 |
| [IotDeviceStatusStaleSpike](iot-device-status-stale-spike.md) | warning | 平台值班 | 十分钟内过期或重复上线事件超过 100 条且占上线量的 10% 以上 |
| [IotDeviceConsumerEnsureFailing](iot-device-consumer-ensure-failing.md) | critical | 平台值班 | 一个或多个 durable 持续建立失败 |
| [IotDeviceDlqMessages](iot-device-dlq-messages.md) | warning | 平台值班 | 设备消费者收到永久错误或达到最大投递次数 |
| [IotDeviceTaskFailures](iot-device-task-failures.md) | warning | 平台值班 | 最近一小时内导入导出任务整体失败超过五个 |
| [IotDeviceQueryTimeouts](iot-device-query-timeouts.md) | info | 看板 | 十分钟内范围查询超时超过二十次 |
| [IotDeviceExportVolumeHigh](iot-device-export-volume-high.md) | info | 看板 | 最近一小时导出结果文件总量超过 5 GiB |
| [IotDeviceOutboxLagHigh](iot-device-outbox-lag-high.md) | warning | 平台值班 | 最老的待发布事件延迟超过 60 秒并持续五分钟 |
| [IotDeviceRevocationPublishLag](iot-device-revocation-publish-lag.md) | critical | 平台值班 | 设备禁用、删除或重置后的优先吊销事件持续延迟 |
| [IotDeviceOutboxQuarantined](iot-device-outbox-quarantined.md) | warning | 平台值班 | 待发布事件已进入隔离区 |

同一 SLO 的 critical 和 warning 采用长短双窗口。前者按 1h 与 5m 同时超过 14.4 倍或 6h 与 30m 同时超过 6 倍，后者按 1d 与 2h 同时超过 3 倍或 3d 与 6h 同时超过 1 倍。Alertmanager 抑制同名的低级别告警。读取突增按此前一小时的十分钟平均量计算，新调用方没有基线时保留绝对门槛。安全类 info 也送安全值班，本地邮件见 Mailpit。

## 共同检查

在仓库根目录检查就绪、版本变更和 NATS 资源。核对运行环境和时间范围，禁止将原始日志、租户数据、签名地址、密钥或令牌粘贴到工单。

```bash
curl -fsS http://127.0.0.1:19094/readyz
make changes
docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo ps
docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo run --rm --no-deps -T nats-init nats status
```

分别在 Loki 和 Tempo 按时间段定位错误，再使用 trace_id 串联调用方和下游。任务步骤的 span 名为 `device.task.<kind>.step`，事件处理 span 名为 `process <durable>`。

```logql
{service_name="device"} | json | level="ERROR"
```

```traceql
{ resource.service.name = "device" && status = error }
```

先看数据库连接余量与选主。outbox.device 和 task-cleanup.device 各应有且只有一个 leader。分区积压先对副本取最大值，再按分区汇总。

```promql
max by (instance, pool) (iot_db_pool_acquired_conns{service="device"} / iot_db_pool_max_conns{service="device"})
sum by (election) (iot_leader_is_leader{service="device"})
max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer=~"device-.*"})
```

## 发布与回滚

先预建 NATS 资源和运行迁移，待 device 就绪再发布 product，最后开放网关。回滚时摘除受影响流量并逐副本恢复上一兼容版本，保留数据库迁移、任务检查点、对象、事件与游标。只前滚数据库。有设备的环境禁止回退到 0075 之前的 product，旧版会把设备计数当作零。计数失败必须保持拒绝删除。

## 响应与升级

- critical 触发后 5 分钟内确认，15 分钟未缓解通知服务负责人，30 分钟未缓解升级架构组。warning 在 30 分钟内确认。
- 涉及数据丢失、跨服务或需业务判断时同步相应负责人。疑似安全事件或多数租户受影响超过一小时立即通知仓库所有者。
- 记录操作人、批准人、时间与结果，保留可复核的脱敏证据。critical 在 5 个工作日内完成无责复盘，改进项进入改动记录。

[设备设计](../../../design/device.md) · [可观测性规范](../../../standards/observability.md) · [本地环境](../../local-environment.md)

## P3 交接与告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [device.rules.yaml](../../../../deploy/observability/prometheus/rules/device.rules.yaml)。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotDeviceSecurityCoverageLost](iot-device-security-coverage-lost.md) | warning | 平台值班 | 设备安全样本连续两个分钟桶不完整 |
