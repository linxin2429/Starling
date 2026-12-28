# 0257 P3 可观测性与运维

| 项目 | 内容 |
|---|---|
| 编号 | 0257 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/p3-operations.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付指标、看板、告警规则、SLO、升级回退与故障处置。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：指标、看板、告警规则、SLO、升级回退与故障处置，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/p3-operations.md)与[共享契约](design/p3-contracts.md)落实P3 服务及观测基础设施的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | P3 服务及观测基础设施 |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | Prometheus、Grafana 和运维配置，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 随 P3 部署统一核对所需依赖和角色 |

### 1.5 风险与回滚

重点检查Prometheus、Grafana 和运维配置的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对指标、看板、告警规则、SLO、升级回退与故障处置，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `deploy/observability/{Chart.yaml,templates,values*}`、`README.md` | 将告警规则与看板作为独立 Helm Chart 发布，与源文件同源 |
| 新增 | `deploy/observability/prometheus/rules/{alarm,rule,notify,*.slo}.rules.yaml`、`rules/tests/p3-*.yaml` | 三个新服务和数据、调度的告警、预算规则与合成序列测试 |
| 新增 | `deploy/observability/grafana/dashboards/iot-{rule,alarm,notify,p3}.json`、`slo/{alarm,notify,rule}.yaml`、`slo/generate.sh` | 服务看板、业务总览、预算定义和生成校验 |
| 新增 | `scripts/verify-observability-{rules,alerts,p3,p3-test}.sh` | 离线校验规则与看板，隔离验证告警收发，按业务链路核对指标、追踪与日志 |
| 新增 | `docs/ops/p3-upgrade.md`、`docs/ops/runbooks/{alarm,notify,rule}/` 及其他服务的新增手册 | 首装、P2 升级、放行、回退、隔离恢复和逐条告警处置 |
| 修改 | `deploy/observability/{prometheus,grafana,slo,alertmanager,tempo}` | 扩展既有服务的规则、看板和预算，按业务流量调整本地 Tempo 的处理周期与上限 |
| 修改 | `docs/ops/runbooks/`、`docs/standards/observability.md`、`docs/design/p3-operations.md` | 登记 P3 指标与标签边界，衔接恢复、归档和权限说明 |
| 删除 | 无 | 保留 P2 指标与告警 |

### 2.2 与计划的偏差

- 本地全量采样使 Tempo 活跃追踪达到上限而丢弃数据。保留采样比例，调整处理周期与上限，并增加丢弃告警和看板。
- 规则历史断档、定时证据过期和告警计时复核都会停止自动重试，积压时长告警发现不了。改为首次出现即告警，进程启动后首次抓取已为正数时也能触发。
- 预算规则由 Sloth v0.16.0（Apache-2.0）生成，仅作为临时命令行工具，不进入服务和工具模块。

### 2.3 验证结果

- `scripts/verify-observability-rules.sh --grafana` 通过，Prometheus 3.16.0 解析全部查询并执行 22 套规则测试，Alertmanager 路由和配置有效，Grafana 13.2.5 实际加载 19 个看板，每条告警均有对应手册。
- `scripts/verify-observability-alerts.sh` 在隔离环境由分区缺失规则触发告警，本机收件端收到触发和恢复各一封。
- `scripts/verify-observability-p3-test.sh`、`deploy/observability/slo/generate.sh --check` 和 `helm lint --strict deploy/observability` 通过。
- `make ci BASE=main` 通过。真实业务链路的指标、追踪与日志关联结果记入 0258。

### 2.4 遗留问题与后续事项

预算目标须在取得生产流量后复核。手册中的生产恢复步骤没有实际演练，未做压测和外部告警投递。
