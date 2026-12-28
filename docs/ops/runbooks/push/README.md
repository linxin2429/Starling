# 实时订阅 push 值班入口

## 定位

打开 Grafana `iot-push`，按告警的环境和集群选择数据源。对照发布与配置变更时间，先看抓取状态，再区分业务降级、依赖不可用和资源饱和。

```promql
up{service="push"}
```

本地 compose 默认管理端口如下。线上在获授权的管理网络检查对应实例的 `/healthz`、`/readyz` 和 `/metrics`。

```bash
curl --fail --silent --show-error http://127.0.0.1:19096/readyz
```

就绪要求 NATS 已连接、JWKS 已成功拉取、连接和设备订阅未达上限并且未进入退出流程。就绪失败只停止新接入，现有会话另查暂停、吊销与令牌到期。

在 Loki 选取告警窗口，按 `trace_id` 跳转到 Tempo 核对慢请求与错误。缺少链路时用实例和相邻时间的日志定位。禁止向工单粘贴明文消息、凭据或租户数据。

```logql
{service_name=~"push"} | level=~"WARN|ERROR"
```

## 恢复

先修复依赖或撤销引发异常的配置，检查新旧版本协议和存储兼容性。需要回滚时逐个实例恢复上一兼容镜像，观察就绪和错误率后再继续。生产数据库迁移只前滚。

保留故障窗口及恢复后至少一个完整告警窗口的数据。确认目标仍被抓取、业务流量已恢复、相关计数没有新增或时延已回落，再关闭事件。SLO 的长窗口可能晚于业务恢复。

## 识别影响

WebSocket 在 HTTP 101 之后认证，SSE 访问日志在流结束时才输出。按授权使用连接标识关联首次认证和关闭日志，区分客户端离线与服务拒绝。比较 `DataLoss`、更新帧和事件年龄，通知客户端从对应资源接口重新读取当前状态。实时通道不提供历史回放。

滚动恢复时先拉起新实例，确认就绪后逐个排空旧实例，避免集中重连。涉及吊销丢失时，优先执行[安全处置](iot-push-revocation-missed.md)。

## 告警索引

| 告警 | 级别 | 现象 |
|---|---|---|
| [`IotPushAvailabilityBudgetBurn`](iot-push-availability-budget-burn.md) | critical / warning | 实时订阅握手可用性预算超标 |
| [`IotPushDeliveryLatencyBudgetBurn`](iot-push-delivery-latency-budget-burn.md) | critical / warning | 更新帧投递的 200 毫秒时延预算超标 |
| [`IotPushUpstreamDropped`](iot-push-upstream-dropped.md) | warning | 实时订阅上游待处理消息溢出 |
| [`IotPushSessionsSuspended`](iot-push-sessions-suspended.md) | warning | 暂停推送的会话超过 20 个且占比超过 10% |
| [`IotPushCapacityNearLimit`](iot-push-capacity-near-limit.md) | warning | 实时订阅单副本容量使用超过 80% |
| [`IotPushInvalidMessages`](iot-push-invalid-messages.md) | warning | 实时通道出现非法消息 |
| [`IotPushJWKSStale`](iot-push-jwks-stale.md) | warning | push 的 IAM 公钥超过一小时未刷新 |
| [`IotPushRevocationLagHigh`](iot-push-revocation-lag-high.md) | warning | 吊销与停用生效的 P99 超过 5 秒 |
| [`IotPushRevocationMissed`](iot-push-revocation-missed.md) | warning | push 可能漏掉吊销或租户停用 |

[服务设计](../../../design/push.md) · [SLO](../../../../deploy/observability/slo/push.yaml) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml)

## P3 交接与告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [push.rules.yaml](../../../../deploy/observability/prometheus/rules/push.rules.yaml)。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotPushUpdateDelayed](iot-push-update-delayed.md) | warning | 平台值班 | 业务实时提示写出延迟偏高 |
| [IotPushUpdateDropped](iot-push-update-dropped.md) | warning | 平台值班 | 实时业务提示被丢弃 |
