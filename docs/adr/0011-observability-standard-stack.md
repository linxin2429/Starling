---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0011 可观测性标准栈

## 背景与问题

平台有 19 个服务、多个部署单元以及边缘组件，目标是可生产运行。运维要求包括：

- 三类信号齐全：指标、日志、追踪，并且能互相关联跳转。P0 验收要求示例服务的指标、追踪、日志能在 Grafana 中互相关联跳转（设计文档 §10）。
- 每个服务交付看板、告警规则、SLO 与 runbook（DoD，AGENTS.md §9）。
- 支持私有化部署，不能依赖 SaaS。
- 长期存储成本可控。

仓库所有者已确认采用业界标准方案：OpenTelemetry + Prometheus + Grafana + Loki + Tempo + Alertmanager（设计文档 §0）。

问题：可观测性的埋点、采集、存储、告警和可视化采用哪套技术栈？

## 决策驱动因素

- 开放标准：OTel、OTLP、Prometheus 暴露格式，避免厂商锁定。
- 私有化：全部组件可自托管。
- 成本：日志、追踪、长期指标都存到对象存储（S3）。
- 关联：exemplar → trace → log 一键跳转。
- 生态：kube-prometheus-stack、Prometheus Operator、看板即代码。
- 许可证：AGPL 组件只能以独立服务形式使用、不修改源码。

## 备选方案

- OTel + Prometheus / Thanos + Loki + Tempo + Grafana + Alertmanager（Sloth 生成 SLO 告警，Pyroscope 可选）
- ELK / EFK + Jaeger
- Apache SkyWalking
- 商业 SaaS（Datadog、New Relic、云厂商 APM 等）
- VictoriaMetrics / VictoriaLogs 作为存储后端

## 决策结果

选择：「OTel + Prometheus / Thanos + Loki + Tempo + Grafana + Alertmanager」，因为它全部基于开放标准、可自托管、后端统一使用 S3，并且原生支持三类信号的关联；这也是仓库所有者确认的方案。

| 领域 | 方案 |
|---|---|
| 埋点 | OpenTelemetry Go SDK（追踪）；prometheus/client_golang（指标，带 exemplar）；slog JSON（日志，带 trace_id / span_id） |
| 采集 | OTel Collector：DaemonSet agent 用 filelog 采集容器标准输出日志并接收 OTLP；gateway 负责尾部采样，错误和慢请求全量保留 |
| 指标 | Prometheus（Prometheus Operator / kube-prometheus-stack）+ Thanos（高可用与长期存储，后端 S3） |
| 日志 | Loki（OTLP 原生接入，后端 S3） |
| 追踪 | Tempo（OTLP，后端 S3） |
| 告警 | PrometheusRule + Alertmanager（路由到钉钉、企微、飞书、邮件）；SLO 由 Sloth 生成多窗口燃烧率告警 |
| 可视化 | Grafana，看板 JSON 入库（看板即代码）；打通 exemplar → Tempo → Loki 的跳转 |
| 剖析 | 管理端口可选开启 pprof；Pyroscope 持续剖析可选 |

配套约定（详见 [可观测性规范](../standards/observability.md)、[日志规范](../standards/logging.md)）：

1. 指标命名 `iot_<子系统>_<名称>_<单位>`，禁止把 `device_id` 这类无界标识放进标签。
2. 日志为 slog JSON，输出到 stdout，固定字段为 service、version、env、trace_id、span_id、request_id、tenant_id、user_id、device_id。
3. 追踪上下文经 gRPC、HTTP、NATS 消息头（`traceparent`）传播，一条设备消息可以从接入一路追到外部 sink。
4. 每个服务的管理端口提供 `/healthz`、`/readyz`、`/metrics`、`/buildinfo`。
5. 存储后端经 Collector exporter 解耦，需要时可以切换到 Elasticsearch / OpenSearch 或 Jaeger，应用代码不用改。
6. 业务日志与平台日志分开：设备报文日志、规则执行记录属于产品功能，存 TDengine，经 API 提供给租户；平台运行日志存 Loki，只给运维使用。

遥测数据流：

```mermaid
flowchart LR
  subgraph pod["业务 Pod"]
    APP["服务进程<br/>OTel SDK · client_golang · slog JSON"]
  end
  APP -->|"stdout JSON 日志"| AGENT["OTel Collector agent<br/>DaemonSet · filelog"]
  APP -->|"OTLP traces"| AGENT
  AGENT -->|"OTLP"| GW["OTel Collector gateway<br/>尾部采样"]
  GW --> TEMPO[("Tempo")]
  AGENT --> LOKI[("Loki")]
  PROM["Prometheus"] -->|"抓取 /metrics"| APP
  PROM --> THANOS[("Thanos · S3")]
  PROM --> AM["Alertmanager"]
  AM --> IM["钉钉 / 企微 / 飞书 / 邮件"]
  GRAF["Grafana"] --> THANOS
  GRAF --> LOKI
  GRAF --> TEMPO
```

### 影响

**正面**

- 基于开放标准，后端可替换，应用侧只依赖 OTel SDK 与 Prometheus 客户端。
- 日志、追踪、长期指标都落在 S3，存储成本低，并且可以开启版本化保护。
- exemplar → 追踪 → 日志的关联大幅缩短排障路径。
- Sloth 从 SLO 定义生成多窗口燃烧率告警，告警规则可审计、可复用。

**负面**

- 组件多（Collector、Prometheus、Thanos、Loki、Tempo、Grafana、Alertmanager），运维与资源开销大；开发环境 compose 需要精简配置。
- Grafana、Loki、Tempo（以及可选的 Pyroscope）是 AGPL-3.0 许可证，只能以独立服务形式部署、不修改源码，并在许可证清单（`docs/security/`）中登记。
- 尾部采样要求同一条 trace 的所有 span 到达同一个 gateway 实例，gateway 前面需要按 trace ID 做负载均衡。
- exemplar 需要 Prometheus 开启 exemplar 存储；标签基数需要严格控制，否则 Prometheus 内存会失控。

### 确认方式

- P0 验收：示例服务的指标、追踪、日志能在 Grafana 中互相跳转（设计文档 §10、§11「可观测性验收」）。
- DoD：每个服务交付 Grafana 看板 JSON、PrometheusRule、SLO（Sloth）与 runbook，缺一不算完成。
- 评审：新增指标检查命名与标签基数。

## 各方案优缺点

### OTel + Prometheus / Thanos + Loki + Tempo + Grafana + Alertmanager（选中）

- 优点：开放标准、可自托管、S3 后端成本低、三类信号原生关联、生态成熟。
- 缺点：组件多；包含 AGPL 组件，需要合规登记。

### ELK / EFK + Jaeger

- 优点：全文检索能力强，生态成熟。
- 缺点：Elasticsearch 资源占用高（JVM、倒排索引），日志存储成本高；Jaeger 需要 Elasticsearch 或 Cassandra 作为后端；Elasticsearch 的许可证经历多次变化，需要额外评估。
- 否决理由：成本与运维负担更高。需要时可经 Collector exporter 接入，不必改应用。

### Apache SkyWalking

- 优点：APM 一体化，拓扑与链路分析开箱即用。
- 缺点：探针生态以 Java 为中心；与 OTel + Prometheus 的标准流水线相比，Go 生态集成和看板生态较弱。
- 否决理由：偏离开放标准栈，生态匹配度低。

### 商业 SaaS

- 优点：零运维，功能完整。
- 缺点：不满足私有化部署；数据出境与个人信息保护（PIPL）风险；大规模下费用高。
- 否决理由：私有化与合规要求。

### VictoriaMetrics / VictoriaLogs 作为存储后端

- 优点：资源效率高，兼容 Prometheus 查询。
- 缺点：偏离 kube-prometheus-stack + Thanos 的标准组合，团队与社区资料较少。
- 否决理由：默认采用标准组合。应用只暴露 Prometheus 指标、只发送 OTLP，将来可以通过新 ADR 替换后端。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §0、§3、§5.12、§9、§10、§11
- 规范：[可观测性规范](../standards/observability.md)、[日志规范](../standards/logging.md)
- 相关 ADR：[ADR-0013 S3 兼容对象存储](0013-s3-compatible-object-storage.md)、[ADR-0004 NATS JetStream 作为事件总线](0004-nats-jetstream-event-bus.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)、[0002 pkg 核心基础库](../0002-pkg-foundation-core.md)
