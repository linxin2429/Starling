# 设备接入 connector 值班入口

## 定位

打开 Grafana `iot-connector`，按告警的环境和集群选择数据源。对照发布与配置变更时间，先看抓取状态，再区分业务降级、依赖不可用和资源饱和。

```promql
up{service="connector"}
```

本地 compose 默认管理端口如下。线上在获授权的管理网络检查对应实例的 `/healthz`、`/readyz` 和 `/metrics`。

```bash
curl --fail --silent --show-error http://127.0.0.1:19116/readyz
curl --fail --silent --show-error http://127.0.0.1:19117/readyz
```

按 connector-1、connector-2 顺序核对两个管理端点。就绪外还要查看接入端口、节点续约、分区提交和待发连接事件。切勿为恢复接入关闭设备认证、吊销或会话校验。

在 Loki 选取告警窗口，按 `trace_id` 跳转到 Tempo 核对慢请求与错误。缺少链路时用实例和相邻时间的日志定位。禁止向工单粘贴明文消息、凭据或租户数据。

```logql
{service_name=~"connector"} | level=~"WARN|ERROR"
```

## 恢复

先修复依赖或撤销引发异常的配置，检查新旧版本协议和存储兼容性。需要回滚时逐个实例恢复上一兼容镜像，观察就绪和错误率后再继续。生产数据库迁移只前滚。

保留故障窗口及恢复后至少一个完整告警窗口的数据。确认目标仍被抓取、业务流量已恢复、相关计数没有新增或时延已回落，再关闭事件。SLO 的长窗口可能晚于业务恢复。

## 操作约束

- 按 `mqtt.connect` 和接入拒绝结果定位失败阶段。成功消息无逐条 INFO，结合采样追踪与授权的设备连接日志排查。
- 安排维护前保证剩余节点按每节点 85% 的水位可以容纳全部连接。逐节点摘流，保持租约直到现有会话关闭、连接事件交付完成。
- 存在 CRL 编号倒退时，先按[签发者恢复手册](iot-connector-crl-regressed.md)恢复 pki。重启节点会丢失内存中的最高编号。
- 保留注册表、租约、代标记和吊销水位。只在确认异常后按相应安全手册执行受控重建，不清空 Valkey。

## 告警索引

| 告警 | 级别 | 现象 |
|---|---|---|
| [`IotConnectorConnectBudgetBurn`](iot-connector-connect-budget-burn.md) | critical / warning | 设备连接可用性预算超标 |
| [`IotConnectorUplinkBudgetBurn`](iot-connector-uplink-budget-burn.md) | critical / warning | QoS 1 和 2 上行提交可用性预算超标 |
| [`IotConnectorRevocationDeadLetter`](iot-connector-revocation-dead-letter.md) | critical | 设备吊销或租户停用事件进入死信 |
| [`IotConnectorReaperBacklog`](iot-connector-reaper-backlog.md) | warning | 过期节点连续两分钟未回收完 |
| [`IotConnectorUplinkAdmissionRejected`](iot-connector-uplink-admission-rejected.md) | warning | 上行准入拒绝、分区停顿或连接事件积压 |
| [`IotConnectorUplinkInvalid`](iot-connector-uplink-invalid.md) | critical | connector 构造的上行信封不合规 |
| [`IotConnectorRegistryUnavailable`](iot-connector-registry-unavailable.md) | critical | 节点注册表续约或连接登记异常 |
| [`IotConnectorConnectionsNearLimit`](iot-connector-connections-near-limit.md) | warning | 接入节点连接数超过配置上限的 85% |
| [`IotConnectorAuthFailureBurst`](iot-connector-auth-failure-burst.md) | warning，安全 | 设备认证失败异常突增 |
| [`IotConnectorWatermarkRegression`](iot-connector-watermark-regression.md) | warning，安全 | 设备吊销水位出现纠偏 |
| [`IotConnectorReconcileStale`](iot-connector-reconcile-stale.md) | warning | 会话对账超过 90 秒未完整成功 |
| [`IotConnectorTenantSyncStale`](iot-connector-tenant-sync-stale.md) | warning | 租户状态超过十五分钟未完成全量同步 |
| [`IotConnectorTenantStateVersionJump`](iot-connector-tenant-state-version-jump.md) | critical，安全 | 租户状态版本跳变超过上限 |
| [`IotConnectorCrlStale`](iot-connector-crl-stale.md) | warning | 在用签发者的 CRL 超过十五分钟未刷新 |
| [`IotConnectorCrlRegressed`](iot-connector-crl-regressed.md) | critical | 签发者 CRL 编号回退或吊销列表不完整 |
| [`IotConnectorConfigReloadFailed`](iot-connector-config-reload-failed.md) | warning | 接入节点热更新失败 |

[服务设计](../../../design/connector.md) · [SLO](../../../../deploy/observability/slo/connector.yaml) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml)
