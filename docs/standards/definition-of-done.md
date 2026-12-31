# 完成定义（DoD）

| 项目 | 内容 |
|---|---|
| 适用范围 | 每次修改、每个功能、每个共享库包、每个服务，以及每个实施阶段的「完成」判定 |
| 依据 | AGENTS.md §9（服务完成定义，本文与其一致并展开为检查表）；设计文档 §7.11、§10、§11 |
| 用法 | 提交者在改动记录的「验证结果」中逐项给出证据；评审者按对应级别核对，未满足的项不得算作完成 |
| 相关 | [代码评审清单](code-review-checklist.md)、[测试规范](testing.md)、[可观测性规范](observability.md)、[文档规范](documentation.md) |

## 1. 完成定义的层级

```mermaid
flowchart LR
  change["修改级<br/>每次提交"] --> feature["功能级<br/>一个用户可见的能力"]
  feature --> service["服务级<br/>AGENTS.md §9"]
  lib["共享库级<br/>pkg / protocol / sdk"] --> service
  service --> stage["阶段级<br/>设计文档 §10 验收标准"]
```

| 层级 | 适用对象 | 判定人 |
|---|---|---|
| 修改级 | 每一次修改（对应一份改动记录、一个提交） | 提交者自查 + 评审者 |
| 功能级 | 一个完整的功能，可能跨多次修改 | 服务负责人 |
| 共享库级 | `pkg`、`protocol`、`sdk/*` 中的包 | 架构组 |
| 服务级 | 一个服务（或部署单元）达到可上线状态 | 服务负责人 + 架构组 |
| 阶段级 | P0–P10 各阶段 | 仓库所有者 + 架构组 |

上一级包含下一级的全部要求：服务级完成意味着其中每次修改、每个功能都已满足各自的完成定义。

## 2. 修改级（每次提交）

- [ ] 开工前新建了改动记录并写完「计划」；完成后补全「实际改动」（变更文件、偏差、验证结果、遗留问题），状态为「已完成」
- [ ] `make ci` 通过：lint（golangci-lint、buf、archcheck、testcheck、actionlint）、docs-lint、单测（`-race -shuffle=on`）、覆盖率门禁、变更行覆盖率 ≥ 80%（`make cover-diff`）、密钥扫描
- [ ] 改动了数据访问代码、`pkg` 基础设施包或消息处理时，`make test-integration` 通过
- [ ] 改动了 proto 时，`make lint-breaking` 没有意料之外的破坏性变更；`make generate` 后的生成代码一并提交
- [ ] 新增或修改的代码有测试；缺陷修复附带回归测试（TEST-04）
- [ ] 文档同步：受影响的设计文档、规范、runbook、配置说明、CHANGELOG `[Unreleased]` 已更新；图为 Mermaid
- [ ] 需要 ADR 的决策已写 ADR 并更新索引
- [ ] 新增依赖已在改动记录中写明理由、许可证与备选方案
- [ ] 提交信息符合 Conventional Commits，只做本地提交

## 3. 功能级

在修改级之上：

- [ ] 改动记录中的验收标准全部满足，并有可复现的验证步骤（命令、请求示例、截图以外的证据）
- [ ] API：proto 带校验规则、权限注解、审计注解和注释；错误场景有 reason（[API 设计规范](api-design.md)、[错误码规范](error-codes.md)）
- [ ] 多租户与权限：越权矩阵新增了对应用例；对象级权限已校验（[安全规范](security.md)）
- [ ] 数据：迁移带注释、可前滚、兼容 N-1；新表有 RLS 与隔离测试（[PostgreSQL 规范](database-postgresql.md)）
- [ ] 事件：新的事件类型、subject、消费者已登记；消费者幂等手段已声明（[消息规范](messaging-nats.md)）
- [ ] 可观测性：关键路径有指标、追踪与边界日志；需要告警的场景已有告警规则与 runbook
- [ ] 功能开关：未完成或高风险的能力有开关且默认关闭
- [ ] 相关的 e2e 场景已补充或更新（e2e 环境就绪后）

## 4. 共享库级（pkg / protocol / sdk）

- [ ] 包职责单一，不含某个服务专属的业务逻辑；依赖符合模块依赖矩阵（`protocol`、`sdk` 不引入重型依赖）
- [ ] 每个导出符号有中文文档注释，`doc.go` 说明包的用途、并发安全性与使用示例；关键用法有可运行的 `Example` 测试
- [ ] 覆盖率达到门禁：`pkg/`、`protocol/`、`sdk/` ≥ 80%（`make cover-check`）
- [ ] 解析类代码（协议、Topic、TSL、DSL、拆包器）有 fuzz 测试，发现的失败输入已入库（TEST-32～TEST-34）
- [ ] 涉及外部依赖的包（`db`、`tdx`、`mq`、`cache` 等）有集成测试
- [ ] 启动 goroutine 的组件提供明确的停止方式，测试中无 goroutine 泄漏
- [ ] 对外 API 稳定性已评估：被多个服务依赖的接口变更需要同步修改全部调用方（同一改动记录内完成）

## 5. 服务级（AGENTS.md §9 展开）

一个服务（或其某个部署单元）只有满足以下全部条件才算完成：

### 5.1 契约

- [ ] proto 完整：每个 RPC 有 HTTP 映射（对外时）与 `(iot.common.v1.auth)` 注解（变更类操作 `audit: true`）；每个请求字段有 protovalidate 规则与 `field_behavior`；所有元素有注释
- [ ] 错误原因枚举定义齐全，biz 哨兵与之一致（一致性测试通过），中英文消息模板已注册
- [ ] 发布与消费的事件契约在 `api/proto/iot/event/v1` 中定义，subject、ce-type、消费者已在 [消息规范](messaging-nats.md) 的登记表中登记
- [ ] `make lint-proto`（buf lint、buf format、api-linter）、`make lint-breaking`、`make check-generated` 通过

### 5.2 代码与测试

- [ ] 目录与分层符合 [分层规范](layering.md)：`cmd/<svc>`（serve / migrate / version）、`server`、`conf`、`internal/{service,biz,data}`
- [ ] biz 单测覆盖率 ≥ 70%（逐服务统计，TEST-54）；data 层有集成测试，覆盖迁移、注释检查、RLS 隔离、错误翻译（TEST-24～TEST-29）
- [ ] 消费者有重复投递、永久错误进 DLQ、优雅退出的测试
- [ ] 越权矩阵覆盖本服务全部对外 RPC（TEST-48）

### 5.3 数据

- [ ] 迁移脚本带完整的 COMMENT，遵循只前滚、expand/contract（PG-48～PG-57）
- [ ] 租户表启用 `ENABLE` + `FORCE` RLS；数据库账号按 `<svc>_migrator` / `_app` / `_platform` 划分
- [ ] 高频流水表已按月分区并配置保留期；敏感字段信封加密
- [ ] 连接数、批大小、超时已在设计文档的容量评估中给出

### 5.4 可观测性

- [ ] 指标：RED（RPC、HTTP、消费者）由标准埋点提供；业务指标符合命名与基数规范；延迟指标带 exemplar
- [ ] 追踪：gRPC、HTTP、NATS、outbox 全链路传播；span 命名与属性符合规范
- [ ] 日志：固定字段齐全、错误只在边界记录、无敏感信息
- [ ] 健康检查：`/healthz`、`/readyz`、`/metrics`、`/buildinfo` 可用；就绪检查覆盖关键依赖；SIGTERM 后优雅退出
- [ ] 在 Grafana 中可以从该服务的指标 exemplar 跳到追踪，再跳到日志

### 5.5 部署与运维

- [ ] Helm 模板：Deployment、Service、探针、资源请求与限制、PDB、HPA 或 KEDA、NetworkPolicy、ServiceMonitor、迁移 Job（Helm hook）、ExternalSecrets 引用
- [ ] 容器安全：非 root、只读根文件系统、丢弃全部 capabilities、`seccompProfile: RuntimeDefault`
- [ ] Grafana 看板（`deploy/observability/grafana/dashboards/<svc>.json`）
- [ ] 告警规则（`deploy/observability/prometheus/rules/<svc>.rules.yaml`），每条告警有 severity 与 `runbook_url`
- [ ] SLO（Sloth 规格 `deploy/observability/slo/<svc>.yaml`）：至少一个可用性 SLO，数据面服务另有延迟 SLO
- [ ] 配置项有默认值、校验与说明；生产模式拒绝默认密钥

### 5.6 文档

- [ ] 设计文档 `docs/design/<svc>.md` 按 [设计文档模板](../templates/design-doc.md) 完成，含架构图、关键时序图、状态机（如有）、数据模型 erDiagram，全部为 Mermaid；包含 STRIDE 威胁分析与容量评估
- [ ] 每条告警都有 runbook（`docs/ops/runbooks/<svc>/<告警名>.md`，按 [runbook 模板](../templates/runbook.md) 编写）
- [ ] 影响架构的决策已写 ADR

### 5.7 验收

- [ ] 该服务相关的 e2e 场景在 compose 全栈上通过
- [ ] 相关改动记录已补全「实际改动」

## 6. 阶段级

- [ ] 设计文档 §10 中该阶段的验收标准全部满足，并按 §11 的固定流程验证：`make ci` → `make test-integration` → 启动全栈后执行 e2e
- [ ] 阶段开始时已冻结 proto、事件 schema 与共享 pkg，并完成设计文档（§10「执行方式」）
- [ ] 需要演练的阶段（P2 稳定性、P3 风暴与 SSRF、P4 越权矩阵与 ZAP、P5 混沌与恢复）有演练报告；P0 的四项技术验证结论已写成 ADR
- [ ] 遗留问题已登记到对应的改动记录，并在下一阶段的计划中有归属
- [ ] 验收通过后按 Conventional Commits 本地提交

## 7. P1 起的适用说明

修改级、共享库级与阶段级要求继续适用。自 P1 的五个业务服务起，逐服务按第 5 节核验，区分应用模板验证与生产环境演练。

| 条目 | 验证入口 |
|---|---|
| 服务级部署与运维 | [工作负载模板](../../deploy/helm/starling/README.md)用 `make lint-helm` 验证运行与迁移配置。按[本地全栈手册](../ops/local-environment.md)核对看板、告警、SLO 以及指标、追踪、日志的关联。生产依赖、HA、压测及恢复演练见总体设计 P5 |
| e2e | [全栈验收](../ops/p1-e2e.md)覆盖种子重入、冒烟与实际业务，并对照测试清单排除跳过。`obsdemo` 用于交叉验证遥测，另按服务核对业务场景 |
| 迁移与镜像 | [Squawk 与 Hadolint](../ops/deployment-lint.md)由 `make lint-sql` 和 `make lint-docker` 执行。已有迁移按 PG-52 只前滚，存量告警单列评审。查询的 `SELECT *` 禁令通过 GORM `QueryFields`、评审与 data 层集成测试检查（ADR-0029） |
| 契约与覆盖率 | `make lint-proto` 包含 api-linter 和错误码校验，`make check-generated` 检查生成漂移。`make cover-diff` 对指定基线合并单测与集成覆盖率 |
| 权限注解 | `pkg/grpcx` 运行时对未声明的请求拒绝放行，TEST-48 核验主体、权限与租户边界。错误码由 `make proto` 生成到 [API 目录](../api/error-codes.md) |
