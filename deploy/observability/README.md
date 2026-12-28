# Starling 监控交付

本地 Compose 直接挂载本目录。集群用同一份规则和看板生成 PrometheusRule 与 ConfigMap。运营入口为 [P3 总览](http://127.0.0.1:3000/d/iot-p3)，发布与故障处置见 [P3 升级与恢复](../../docs/ops/p3-upgrade.md) 和[各告警手册](../../docs/ops/runbooks/)。

## 集群安装

在安装 [应用 Chart](../helm/starling/README.md) 之前准备 Prometheus Operator、Prometheus、Alertmanager、Grafana 及其看板 sidecar、Loki、Tempo 与 OTel Collector。本 Chart 只交付规则和看板，不包含访问凭据，也不创建监控服务。使用同一个规则求值域和 Grafana 组织时只安装一份。

1. 先选定监控的集群、业务命名空间和应用 release。抓取范围和查询数据源均锁定到这套实例。业务规则跨副本聚合，不允许把隔离环境、另一个 release 或 HA 重复采样叠加计算。外部标签 `env`、`cluster` 用于告警分组和抑制。生产切换时检查独立的应用标签 `service`、`workload`、`namespace`、`release`。
2. 允许 Prometheus 所在命名空间发现业务 ServiceMonitor 与监控命名空间中的 PrometheusRule。示例假设选择器均要求 `release=monitoring`。在应用 Chart 配置 `monitorLabels.release=monitoring`，下文监控 Chart 相应配置 `rules.labels.release`。两处标签分别匹配各自选择器。
3. 配置 Grafana sidecar 发现带 `grafana_dashboard="1"` 的 ConfigMap。预置 UID 为 `prometheus`、`tempo`、`loki`、`alertmanager` 的数据源，使用集群内的受控地址和身份。[本地模板](grafana/provisioning/datasources/datasources.yaml) 展示 exemplar、结构化日志、span metrics 和反向跳转配置。保留 provisioning 对字面量 `$` 的双写。
4. 确认 Prometheus 允许 OpenMetrics 和 exemplar 存储。每 15 秒抓取各副本管理端口的 `/metrics`，超时 10 秒。探针定期调用 `/readyz`，60 秒内没有新结果即失去就绪证据。脚本池的 `job` 和 `service` 为 `script`，`workload` 区分 `script-p0`、`script-p1`、`script-r0`。其余 P3 角色用 `rule-eval`、`rule-sink-<组>`、`alarm`、`notify-api`、`notify-egress`。新增转发组要同步登记抓取与网络策略。
5. 以 `job="nats"` 抓取 JetStream exporter。验证 `account_name="IOT"`、`is_stream_leader`、`is_consumer_leader` 和按 `stream_name`、`consumer_name` 区分的序列。只有流、durable 和应用实例三方都有样本，才能判断消费是否健康。

在仓库根目录渲染并核对资源，确认目标命名空间后再部署。

```bash
helm lint --strict deploy/observability
helm template starling-obs deploy/observability -n monitoring --set rules.labels.release=monitoring
helm upgrade --install starling-obs deploy/observability -n monitoring \
  --set rules.labels.release=monitoring --wait
kubectl -n monitoring get prometheusrule,configmap -l app.kubernetes.io/instance=starling-obs
```

PrometheusRule 读取 `prometheus/rules/*.rules.yaml`，每个文件一个对象。看板每个文件一份 ConfigMap，排除本地示例和压测看板。只部署其中一类资源时，将 `rules.enabled` 或 `dashboards.enabled` 设为 `false`。调整 Grafana 发现标签时用 `dashboards.labels`，标签值须为字符串。安装后在 Prometheus 的 Targets 和 Rules 查看最后一次抓取、求值错误和耗时，再核对 Grafana 看板 UID 与数据源跳转。

## 告警与预算

[本地 Alertmanager](alertmanager/alertmanager.yaml) 发往 Mailpit。生产值班路由必须独立于被监控的业务通知服务。安全组优先，包括 info 级安全事件。其余 critical 送电话和 IM，warning 送 IM 和邮件，info 只展示。按告警、环境、集群、服务、预算和具体故障维度抑制同一症状，不能以某个实例故障静默整个服务。接收凭据由值班系统管理。配置后先用受控的测试路由验证，不向真实业务收件人外发。

P3 的 18 项预算由 [Sloth 规格](slo/) 和固定版本 `v0.16.0` 生成。data、scheduler 保留 P2 已交付的规则名，新的生成文件只覆盖规格中 `# P3` 标记之后的条目。调整目标时改规格，再运行 `deploy/observability/slo/generate.sh`，提交规格、生成规则、窗口测试和对应手册。

| 服务 | 30 天目标 |
|---|---|
| rule | 公开接口可用性 99.9%。首次决策 ≤500 ms、就绪动作首投 ≤2 s、订阅索引 ≤2 s 各 99% |
| alarm | 公开接口可用性 99.9%。合格信号持久接管 ≤1 s 占 99% |
| notify | 公开接口可用性 99.9%。单目标入箱 ≤2 s、首次调度 ≤5 s 各 99% |
| scheduler | 周期管理响应 ≤500 ms、周期到期发布确认 ≤1 s 各 99% |
| data | 状态、插值、汇总各 ≤2 s，规则聚合 ≤4 s，执行摘要确认 ≤5 s，小时和日汇总发布分别 ≤900 s、≤3600 s，各 99% |

按原始合格事件在窗口内加权。分母为零时无达标率。超时未决、补算、主动等待与业务拒绝的归类以对应服务的 SLI 为准。5 分钟与 1 小时同时超过 14.4 倍，或 30 分钟与 6 小时同时超过 6 倍，触发 critical。2 小时与 1 天同时超过 3 倍，或 6 小时与 3 天同时超过 1 倍，触发 warning。规则求值端需要至少 30 天完整的原始序列并预留余量。Compose 只保留 7 天，短期预警可用，剩余预算只能辅助诊断。

```promql
slo:period_error_budget_remaining:ratio{sloth_service=~"rule|alarm|notify|scheduler|data"}
```

## 验证

离线检查依赖 Bash、jq、Docker 与对应版本镜像，使用临时目录和隔离网络。规则检查同时验证配置、面板 PromQL、手册引用、告警路由和合成序列。加 `--grafana` 会在独立容器加载全部本地看板，逐一读取 UID、面板数和关联数据源。Sloth 检查可用 `SLOTH` 指向本地固定版本 CLI，缺省通过 Go 在临时目录安装后清理。

```bash
deploy/observability/slo/generate.sh --check
scripts/verify-observability-rules.sh --grafana
scripts/verify-observability-alerts.sh
scripts/verify-observability-p3-test.sh
```

告警通知检查单独创建 Docker 内部网络和临时的 Prometheus、Alertmanager、Mailpit 与样本服务。脚本以合成的未来分区数量触发 `IotAlarmPartitionMissing`，核对手册链接、接收组和触发通知，再恢复分区数量，确认解除通知只收到一次。使用仓库实际告警规则和本地路由，不挂载现有数据卷或发布宿主端口。收件箱仅为临时 Mailpit。等待通知分组通常需要一至两分钟。

在已经启动的独立本地项目中，用受控的冷柜业务用例取得真实成功与物模型拒绝样本。执行前确认没有其他调用者在改 processor 日志级别。采集模式临时将该实例调至 DEBUG，运行 `make e2e` 中的 `TestP3ColdChain`，随后恢复原级别。它会写入测试业务数据并刷新该目录下的本地开发密钥文件，仅可使用仓库内可信的独立 Compose 项目。进程被强制终止时需人工核对 `/loglevel`。

```bash
ENV_FILE=deploy/compose/.env scripts/verify-observability-p3.sh --capture
```

已有最近 30 分钟的受控样本时，导出 `P3_SUCCESS_MID` 与 `P3_FAILURE_MID` 后运行 `make verify-obs-p3` 即可只读复验。可再指定 `P3_SUCCESS_TRACE_ID` 与 `P3_FAILURE_TRACE_ID` 约束准确链路。另一个项目用 `COMPOSE_ENV` 覆盖 Make 变量。默认最多轮询 180 秒，可用 `VERIFY_TIMEOUT` 调整。命令仅访问回环地址。

两条路径都要用 `iot_processor_messages_total` exemplar 取回同一业务 trace，在 Tempo 确认 `mqtt.publish` 与 `processor.UplinkResult`，再沿已配置的数据源跳转模板，从 Loki 核对同一 MID、处理结果及 trace ID。每个结果在一次抓取中可能只保留最后一个 exemplar，采集模式会核对用例已确认的多个成功 MID。采集缺失、两路串联、拒绝误判为成功和日志错配均失败。禁止以纯模拟用例替代该业务链路验收。

本地全量采样时，若 Prometheus 已有 exemplar、Tempo 却缺失对应追踪，先按[追踪丢弃手册](../../docs/ops/runbooks/infra/iot-infra-tempo-live-traces-exceeded.md)检查接收端。单进程开发配置将同时活跃的追踪上限设为 50,000，空闲 5 秒后可完成，每 2 秒检查一次。先确认丢弃增量归零，再用新的受控样本验收。生产环境要根据采样策略、实例分布与内存预算独立定额。
