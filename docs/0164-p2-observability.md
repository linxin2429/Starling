# 0164 数据面监控与故障处置

| 项目 | 内容 |
|---|---|
| 编号 | 0164 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[共享契约](design/data-plane.md) §14、[可观测性规范](standards/observability.md) §2、§6、各服务第 15 节与部署附录 |

## 一、计划

### 1.1 背景与目标

P2 上行经过 MQTT、JetStream、processor、脚本池和时序存储。值班人员需要先判断故障在哪一段，再决定暂停、恢复或扩容。按同一条链路核对告警阈值、SLO 口径与可执行的恢复步骤。

### 1.2 范围

- 新增 connector、processor、scheduler、script、command、data、push 的抓取、告警及测试、Sloth 规格、Grafana 看板、逐告警手册。补齐 taosKeeper 与独立读端监控、SIM-6 联合看板。
- 同步 iam、apigw、device、product 的 P2 监控与规范。PKI 签发告警、消息流基础告警由 0147、0150 分别交付。服务代码、容器部署与全栈验收由对应记录负责。

### 1.3 方案要点

沿用 P1 的 DNS 服务发现、OpenMetrics 和 30 天错误预算。按实例先计算速率，再聚合服务，避免实例重启产生虚假的增长。对同一分区多副本观测去重，区分熔断暂停与失联，避免空闲时分母为零触发告警。时序读写拆分、脚本按池分组，租户和设备标识只用于受控日志定位。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | Prometheus、Grafana、Alertmanager 与值班文档 |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 无表变更，增加采集目标与抑制规则 |

### 1.5 风险与回滚

标签错误会吞掉故障信号，阈值或窗口错误会产生告警风暴。用隔离镜像检查语法和触发样本。回滚时恢复上一兼容监控配置并重新加载，保留历史序列和安全类通知。

### 1.6 验证方式

使用部署同版本的 promtool 校验配置、规则与边界样本，amtool 校验路由和抑制。解析所有看板、规格与告警引用，检查查询和路径。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

下表中的 `{服务}` 代表 command、connector、data、processor、push、scheduler、script。监控配置路径均相对 `deploy/observability/`。

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0164-p2-observability.md` | 本记录 |
| 新增 | `prometheus/rules/{服务}.rules.yaml`、`prometheus/rules/tests/{服务}.rules.test.yaml`、`slo/{服务}.yaml` | 七个服务 118 条告警规则与配套测试、21 个指标的 30 天预算与 7 种时间窗口 |
| 新增 | `grafana/dashboards/iot-{服务}.json`、`grafana/dashboards/iot-load-test.json` | 服务看板与模拟器联合压测看板 |
| 新增 | `otel-collector/test-reader-alert.sh` | 隔离测试 SQL 和 STMT2 安全告警、日志脱敏与数量 |
| 新增 | `docs/ops/runbooks/{服务}/README.md` 及同目录逐告警手册、`docs/ops/runbooks/infra/iot-infra-tdengine-{disk-high,dnode-down,subtables-surge}.md`、`docs/ops/runbooks/product/iot-product-script-check-unavailable.md` | 定位、处置、恢复和升级条件。data 的 EVENTS 缓冲手册随 0150 提交 |
| 修改 | `prometheus/prometheus.yaml`、`otel-collector/config.yaml`、`alertmanager/alertmanager.yaml` | DNS 抓取、taosKeeper 和专用读实例日志分类、脱敏、导出与告警抑制 |
| 修改 | `prometheus/rules/{device,infra,product}.rules.yaml` 及对应 `tests/*.rules.test.yaml`、`grafana/dashboards/iot-{device,infra,product}.json`、`slo/product.yaml` | 设备状态、脚本发布、TDengine 基础设施与预算 |
| 修改 | `docs/ops/runbooks/device/README.md`、同目录 `iot-device-{auth-context-burst,internal-calls-burst,status-consumer-lag-high,status-stale-spike}.md` | 状态消费、鉴权与内部接口排查 |
| 修改 | `docs/ops/runbooks/product/README.md`、同目录 `iot-product-{api-availability-budget-burn,internal-availability-budget-burn,internal-calls-denied,tsl-rate-limited,tsl-storage-quota-hit}.md` | 脚本恢复、配额和上线前只读检查 |
| 修改 | `docs/standards/observability.md` | 指标与标签登记、预算和告警索引 |
| 修改 | `deploy/compose/smoke.sh` 的观测检查 | 等待各任务抓取实例齐全，核对 12 条代表性告警规则和 11 个看板 UID |
| 修改 | `docs/ops/local-environment.md` 第 7 节 | 看板与手册入口、日常和压测抓取目标、设备采样、上行指标与读端安全核验 |
| 删除 | 无 | 保留 P1 既有看板和告警入口 |

### 2.2 与计划的偏差

- IAM 解析突增和网关同步等待豁免的规则、测试及关联手册分别随 0148、0149 提交，保持各自代码和配置测试同步。JetStream 容量相关条目由 0150 维护。
- taosAdapter 在成功写入时不会稳定地输出控制台记录。按 ADR-0046 从专用读实例的 SQL、STMT CSV 采集，过滤原文后导出两种有限标签。以短期内存在记录为条件，覆盖没有初始零值的第一条写入。
- 沿用 P1 的 Sloth 规格和等价手写记录规则。command 和 connector 中只展示预算的指标显式关闭通知。子表激增条件按存量超过一万且较 24 小时前增长超过 20% 计算。
- 值班手册与规则使用相同的告警文本。按 OBS-71 显示实际数值，复合条件说明单位与匹配顺序，七个服务各补一组直接验证标签、数值和手册路径的样本。
- 复用已有容器镜像、Docker 和 Python 3 标准库，无新增运行依赖。

### 2.3 验证结果

- 隔离运行 Prometheus 3.16.0 的 `promtool check config /etc/prometheus/prometheus.yaml`、`promtool test rules tests/*.test.yaml`，通过当时工作树中 14 组规则的检查和测试。用 `promtool check rules` 检查从看板、手册、本地环境指南和规格展开的 1096 条查询，全部通过。
- 用 `amtool check-config` 检查通知路由与抑制，用 `otelcol-contrib validate` 检查采集配置，均通过。隔离运行 Grafana 13.2.5，`/api/search?type=dash-db` 返回 15 个预期 UID。
- `bash -n deploy/observability/otel-collector/test-reader-alert.sh` 和直接运行该脚本均通过。TDengine 3.4.3.9 真实写入后两种安全告警都进入 firing，Loki 查询只返回一条 INSERT 和三条 STMT 脱敏记录。
- `bash -n deploy/compose/smoke.sh` 通过。用 `jq` 验证抓取任务的正常样本通过、少一个 connector 实例时失败。静态比对脚本中的 12 个告警名和 11 个看板 UID，全都能在配置中找到。
- 校验配置与看板的 ID、布局、规则与手册链接，`markdownlint-cli2` 与 `git diff --check` 通过。
- 在 0162 的独立全栈执行 `make smoke`，21 项通过，覆盖 Prometheus 目标与规则、Grafana 看板、Loki 日志、Tempo span 指标和 Alertmanager 本地投递。另执行 `make verify-obs`，15 项通过，确认 obsdemo 经 Grafana 数据源从 exemplar 关联追踪与日志。

按本次交接要求，与收尾批次共用完整交付快照的 `make ci` 结果。静态检查、文档渲染、竞态测试、覆盖率门禁与密钥扫描通过。

### 2.4 遗留问题与后续事项

- 隔离验证覆盖规则、配置和真实日志路径。全栈压测和生产集群的抓取、容器限流、通知投递及日志权限另行验证。
- 读端 CSV 无法覆盖 WebSocket schemaless 写入。对账只能检测结构变化，按 ADR-0046 保留网络隔离、审计和应急停用措施。
