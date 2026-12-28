# 平台基础设施值班入口

在 [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)（UID `iot-infra`）选择告警所属集群。先比对发布期望清单、DNS 与抓取，再核对管理探针、网络策略以及真实请求是否通过。 在 [P3 总览](http://127.0.0.1:3000/d/iot-p3) 比较上游、下游和最近发布。

```logql
{service_name=~"rule.*|alarm|notify.*|script.*"} | level=~"WARN|ERROR"
```

## 处置边界

冻结相关镜像和网络策略变更。只能回到同时满足访问边界与存量证据读取条件的版本，安全例外由安全值班复核。

critical 在 5 分钟内确认，目标 30 分钟内缓解。warning 在 30 分钟内确认，目标 4 小时内缓解。跨服务丢失风险立即升级，疑似越权或敏感信息泄露同时通知安全负责人和仓库所有者。恢复后至少观察 30 分钟。

## 告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [infra.rules.yaml](../../../../deploy/observability/prometheus/rules/infra.rules.yaml)。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotInfraP3UnitUnavailable](iot-infra-p3-unit-unavailable.md) | critical | 平台值班 | 已启用的业务单元没有近期就绪副本 |
| [IotInfraEgressDenied](iot-infra-egress-denied.md) | warning | 安全值班 | 隔离出站单元拦截了访问 |
| [IotInfraTempoLiveTracesExceeded](iot-infra-tempo-live-traces-exceeded.md) | warning | 平台值班 | Tempo 活跃追踪超限，已观测到丢弃 |
