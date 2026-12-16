# 0097 P1 计数列扩展兼容性与阶段总验收

| 项目 | 内容 |
|---|---|
| 编号 | 0097 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [P1 交接](0093-p1-completion-handoff.md)、[IAM](0094-iam-expand-counts.md)、[产品](0095-product-expand-counts.md)、[设备](0096-device-expand-counts.md)、[数据库迁移](standards/database-postgresql.md#8-迁移) |

## 一、计划

### 1.1 背景与目标

验证 P1 交接复核中发现的计数列问题在当前发布的解决范围。分别证明原应用可以继续访问扩展后的数据库、新写入能同步两列、冷启动可重复，以实际环境记录后续发布条件。

### 1.2 范围

在隔离项目对三服务执行较旧应用与新结构、新应用与新结构的端到端验收，验证全新环境及既有本地开发环境。同步运维手册和阶段入口。不迁移用户历史行，不切读、不清理旧列、不发布。

### 1.3 方案要点

用隔离 Compose 先启动扩展前的版本，保留常驻进程，仅构建并执行新版本迁移。核验可空列、类型、注释与约束，旧程序执行业务验收。升级后抽查新业务写入的同步性，随后从空卷和已保留数据的本地栈复测。所有检查只汇总，不输出原始业务内容或凭据。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、product、device、apigw、pki 全栈联验 |
| API / proto | 核验兼容性 |
| 数据库 / 迁移 | 运行已提交的 goose 前滚迁移，检查升级和首装 |
| 事件契约 | 沿用现有事件 |
| 配置 / 部署 | 仅本地交付验证与文档 |

### 1.5 风险与回滚

只拆除本次创建的隔离项目。默认环境不清卷、不换密钥。保留兼容旧列和读取路径，回滚仅使用兼容应用。

### 1.6 验证方式

核验 lint、生成代码、兼容性、质量门禁、集成覆盖率、安全扫描与构建，按总体设计 §11 执行 make ci、make test-integration、全栈启动、重复种子、冒烟、观测和 e2e 清单核对。检查本地提交、变更记录与工作区状态。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0097-p1-schema-compatibility-acceptance.md` | 本记录 |
| 新增 | `docs/ops/p1-counts-upgrade.md` | 三库共 15 列的升级和回退顺序、隔离复现命令、只读差异核对、回填权限与跨发布条件 |
| 修改 | `README.md` | 从 P1 验收入口链接升级复测和手册 |
| 修改 | `docs/ops/deployment-lint.md` | 核对 25 条历史提示，说明 15 条已完成兼容扩展及其余 10 条取值边界 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

在计划内的 N−1 与 N 验证之外，还用保存的旧镜像演练应用回退和恢复。用隔离项目的真实应用、数据库和模拟租户执行，未修改历史迁移、回填租户数据或切换读列。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| 迁移前基线 | 在 `ea6f51f` 构建的隔离空卷环境中运行 0093 的验收。三库尚无扩展列。保留 IAM、product、device 容器与镜像 ID，确认应用健康、非 root 和只读根文件系统 |
| `go test -count=1 -parallel=2 -run '^$' -fuzz '^<目标名>$' -fuzztime=25s -timeout=3m` | 0095 合入期间对 `protocol` 和五个服务的全部 24 个现有模糊测试目标分三组运行，累计 12432754 次执行通过。包括 TSL、DSL、设备导入、访问密钥与刷新令牌、审计条件、CSR、网关路由及物模型转换 |
| `services/device` 下 `IOT_DEVICE_LATENCY=1 go test -tags integration -count=1 -run '^Test(InternalLatency\|RevocationLatencyUnderBatchCreate\|TaskMeasurements)$' -v -timeout=15m ./server` | 三项通过。1 万行导入 13.95 秒，10 万行导出 2.35 秒。导入租户的 20024 条 outbox 记录在 14.02 秒内发布。另一个租户的吊销事件发布 P99 在批量创建与任务导入时分别为 408 毫秒（40 个样本）与 403 毫秒（47 个样本），低于 5 秒目标 |
| 另以相同参数单独重跑 `TestInternalLatency` | 两次均在预热后对每种调用取 2000 个样本。10 万设备、无索引 `tags.k:*` 首页 1000 条的 P99 为 19.10 与 18.16 毫秒，其他场景 P99 最高 4.19 毫秒。本机两次低于 20 毫秒，仍保留 [0068](0068-device-internal-auth-targets-identity.md) 的历史波动和 G8 的 P5 压测要求 |
| `make build`、`make check-generated`、`make lint-breaking`、`make lint-helm` | 6 个二进制为 Go 1.27.5，生成物无漂移。分别对指向 `744317b` 和 `9cce1e0` 的临时分支验证兼容性，Helm 4.3.3 与配置装配通过 |
| `make security`、Trivy 0.76.2 | 11 个模块的 govulncheck 未报可达漏洞，许可证与密钥门禁通过。按 CI 等级及 `--ignore-unfixed` 过滤，暂存区的依赖、密钥和配置扫描及 7 个本地镜像的漏洞、密钥扫描无阻断项 |
| [手册中的脚本](ops/p1-counts-upgrade.md#隔离环境复现) | 从 `bb46232` 构建 7 个本地镜像并验证非 root 与只读根，未推送。只运行新迁移，三个服务继续使用同一批旧容器和原镜像。IAM、product、device 分别增加 2、6、7 个列，均为无默认值、带注释的可空 bigint，未验证的范围约束分别为 1、6、3 个 |
| 迁移后读原有样本 | 8 个隔离测试租户的 36 条持久化记录及 10 个预置品类的扩展列保持空值。通过服务的应用账号与 `pkg/db` 逐租户只读事务核对，未越过 RLS |
| 旧应用运行于扩展后的库 | `make e2e` 全部 81 项通过。8 个新建测试租户的 36 条持久化记录及任务清理前核对的 1000 条导入行的扩展列均为空，行号完整且不重复 |
| `make up COMPOSE_ENV=tmp/p1/isolated.env UP_TIMEOUT=600`、角色与 RLS 复核 | 三个容器换为新镜像且健康。三个迁移任务重跑时均无待执行的迁移。8 张租户表继续强制 RLS，1 张平台品类表语义不变。三个应用角色均非表所有者，无超级用户或绕过 RLS 的属性，应用不能修改、删除或清空物模型历史版本 |
| 新应用、回退旧应用、恢复新应用 | 三轮均由 `make e2e` 按清单覆盖 2 个包、7 个顶层用例和全部子用例，每轮 81 项通过，无跳过。回退和恢复只替换三个应用容器，分别核实镜像 ID，保留扩展结构和数据。每轮均在 8 个新测试租户中核对 36 条持久化记录及 1000 条暂存行。两轮新应用的新旧列均相等，回退期间新记录的扩展列为空。分批复查早先样本，回退未破坏新版已写入的值 |
| 现场核对 | 持久化样本各含 5 个部门、15 个用户、4 条产品用量、6 条台账、2 条已发布物模型版本、2 个分组和 2 条设备用量。旧版与新版对 10 个预置品类均保留空扩展列，品类排序双写由 [0095](0095-product-expand-counts.md) 的集成用例验证。首次升级的重复种子、21 项冒烟、15 项示例观测、五服务各 3 条业务链路样本与 6 个看板通过 |
| 既有开发环境升级及隔离栈退出 | `make up UP_TIMEOUT=600` 应用三份迁移，保留 14 个卷，核对创建时间、原有密钥和证书。两次 `make seed` 后 21 项冒烟、15 项示例观测、81 项 e2e 通过，无跳过。业务端点、看板、告警与每服务 3 个链路样本复核通过。隔离项目的五个应用收到 SIGTERM 后均以 0 退出 |
| `GOWORK=off go mod verify`、`scripts/third-party-licenses.sh` | 11 个模块及独立 tools 的校验均通过，110 条许可证记录与 `docs/security/go-licenses.tsv` 逐字节相同。汇编和内嵌资源仍按[许可清单](security/third-party-licenses.md)人工复核 |
| `apps/iotctl` 下 `go test -count=2 -shuffle=on -tags integration -race -run '^TestOutbox' -v ./internal/cli` | 两轮通过，含真实 PostgreSQL 和 JetStream，核对隔离恢复、原 ID、重复执行、并发、回滚、错误路径和权限变化 |
| `services/product` 下 `IOT_PRODUCT_LATENCY=1 go test -tags integration -run '^TestInternalLatency$' -count=1 -timeout=5m -v ./server` | 每场景 500 次。产品配置按 productKey 和按租户与产品 ID 的 P99 分别为 4.52、2.70 毫秒。物模型、存储结构和产品签名分别为 2.71、2.90、4.17 毫秒。压测确认仍按 G6 在 P5 执行 |
| 主干 `make test-integration`、`make cover-diff BASE=744317b` 与 `make cover-diff BASE=9cce1e0` | 在 `make ci` 后按默认顺序跑完，11 个模块通过，96 个包输出 ok，核对 11 份覆盖文件。T8 以来变更行 89.46%（2996/3349），整个 P1 为 93.83%（34572/36844） |
| 集成测试后的空卷 `make up`、两次 `make seed`、`make smoke`、`make verify-obs`、`make e2e`、`scripts/check-e2e-results.sh` | 22 个常驻容器健康，8 个初始化任务成功。21 项冒烟、15 项示例观测、全部 81 项端到端测试通过，无跳过。复核列、约束、权限、8 个测试租户的 36 条持久化记录与 1000 条暂存行，结果与升级后相同。再查五服务端点、各 3 个追踪与日志样本、看板和告警手册均通过 |
| 空卷 `bin/iotctl outbox requeue` | 仅对隔离项目的 iam、product、device、pki 演示库分别按空租户与平台租户做全量预览。8 次均报告 preview、命中 0、重投 0 |
| `make lint-commits BASE=744317b`、`git diff --check`、改动记录、链接、`gitleaks git --log-opts=744317b..HEAD --redact` | T8 至 0096 的 22 个提交各新增且只新增一份已完成记录，编号连续，无密钥发现。本轮文档链接及暂存区检查通过 |
| `make ci` | 通过，包含 24 份迁移、308 个 Mermaid 图、竞态单测、脚本自测、密钥与覆盖率门禁。pkg 96.54%，protocol 98.89%，五个业务层覆盖率 93.27% 至 98.99%。 |

### 2.4 遗留问题与后续事项

本轮完成版本 N 的扩展验证。旧实例退出后，按[升级手册](ops/p1-counts-upgrade.md)另行评审回填权限、分批校正、复核差异和约束。原列仍为读取和配额的依据。本地验证不替代[阶段评审和生产上线条件](0093-p1-completion-handoff.md#34-评审事项与下一阶段)。
