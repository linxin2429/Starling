# 0091 为 P1 数据库迁移和容器构建补齐静态检查

| 项目 | 内容 |
|---|---|
| 编号 | 0091 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [PG-57](standards/database-postgresql.md)、[L-27](0021-p0-completion-handoff.md)、[依赖规范](standards/dependency-management.md) |

## 一、计划

### 1.1 背景与目标

让已有迁移脚本和容器构建文件在本地及仓库 CI 接受可复现的 Squawk 和 Hadolint 检查。

### 1.2 范围

校验四个数据库服务已有及新增 SQL 迁移和 Dockerfile。明确工具版本、校验和与命令。保留已执行 SQL 的行为和迁移历史，避免未经评审的全局豁免。

### 1.3 方案要点

固定开发工具版本并校验下载内容，按 PostgreSQL 17 和 goose 执行方式核验。发现问题时区分有效告警、历史脚本和静态分析局限，保留具体处理证据。补充新脚本和错误输入的测试，CI 不向外部发送代码。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | P1 构建与迁移门禁 |
| API / proto | 无 |
| 数据库 / 迁移 | 验证已有迁移 |
| 事件契约 | 无 |
| 配置 / 部署 | 本地静态检查与 CI |

### 1.5 风险与回滚

工具缺失或结果有差异可能影响构建。固定版本与输入。回退本次门禁不会修改数据库或发布镜像。

### 1.6 验证方式

全量运行迁移与容器检查，用临时反例验证失败路径，执行 make lint-ci、make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0091-deployment-lint.md` | 本记录 |
| 新增 | `scripts/install-deploy-lint.sh`、`.hadolint.yaml` | 固定版本、平台摘要与容器检查规则 |
| 新增 | `tools/cmd/migrationlint/{main.go,history.go,main_test.go}` | 迁移前滚段提取、Squawk 执行、历史报告与单测 |
| 新增 | `scripts/deploy-lint-test.sh`、`docs/ops/deployment-lint.md` | 真实工具反例与故障排查、历史发现评审依据 |
| 修改 | `Makefile`、`.github/actions/setup-tools/action.yml`、`.github/workflows/ci.yml` | 工具安装与缓存键、静态检查和自测门禁 |
| 修改 | `deploy/docker/Dockerfile` | 用 `go -C` 选择模块目录，修复 DL3003 |
| 修改 | `README.md`、`docs/standards/{README,database-postgresql,definition-of-done,git-workflow}.md` | 更新命令、PG-57 与 CI 约定 |
| 删除 | 无 | 未改写任何已合入的 SQL 迁移 |

### 2.2 与计划的偏差

单纯按事务检查完整文件会报告 97 项。按 PG-55 识别无事务文件后消除 2 项并发索引误报，按 PG-50 检查 goose Up 后排除本地 Down 的 32 项删表告警，按 PG-42 模拟实际迁移连接和角色超时后消除 38 项。没有关闭任何 Squawk 规则。

剩余 25 项整数类型告警涉及 11 份已合入的迁移。按 PG-52 保留原文，将其列为[历史发现待评审](ops/deployment-lint.md#历史发现待评审)。每次显示原告警、字段依据和位置，按路径、完整文件摘要、规则与起止位置逐条双向比对。新增、缺失或范围变化均失败。

按 DEP-10、DEP-30 登记独立开发工具。两项均从官方 Release 下载，在 Linux 和 macOS 的 x86-64 与 arm64 平台按[安装脚本](../scripts/install-deploy-lint.sh)固定的 SHA-256 校验。应用不链接、打包或发布这两个工具。

| 依赖 | 版本 | 用途 | 许可证 | 维护状态 | 备选方案 | 引入的模块 |
|---|---|---|---|---|---|---|
| sbdchd/squawk | [v2.75.0](https://github.com/sbdchd/squawk/releases/tag/v2.75.0) | PG-57 锁表、事务与破坏性 DDL 检查 | [Apache-2.0 OR MIT](https://github.com/sbdchd/squawk/blob/v2.75.0/Cargo.toml#L10) | 活跃，2026-12 发布 | 手写模式匹配难以可靠解析 PostgreSQL 语法 | 开发与 CI 的 `lint-sql` |
| hadolint/hadolint | [v2.16.1](https://github.com/hadolint/hadolint/releases/tag/v2.16.1) | Dockerfile 及内嵌 shell 静态检查 | [GPL-3](https://github.com/hadolint/hadolint/blob/v2.16.1/hadolint.cabal#L12) | 活跃，2026-12 发布 | BuildKit 检查需要构建环境且规则范围不同 | 开发与 CI 的 `lint-docker` |

### 2.3 验证结果

- `make lint-ci lint-docker lint-sql` 通过，21 份迁移完整报告 25 项历史发现，共享 Dockerfile 零告警。
- `cd tools && GOWORK=off go test -race -shuffle=on -cover ./cmd/migrationlint` 通过，覆盖率 91.5%。`GOWORK=off golangci-lint run ./cmd/migrationlint` 零告警。
- `./scripts/deploy-lint-test.sh` 通过，真实工具对并发索引事务、删列、新增整数列、语法错误、历史 SQL 变动、带忽略注释的 latest 基础镜像及损坏的工具下载均返回失败。
- `GOWORK=off GOFLAGS=-mod=readonly CGO_ENABLED=0 go -C services/device build -trimpath -buildvcs=false -o "$PWD/tmp/device" ./cmd/device` 和 `tmp/device version` 通过。相同选项也构建了 `apps/iotctl` 的 `./cmd/iotctl` 和 `test` 的自定义入口 `./cmd/obsdemo`，`tmp/iotctl version` 及 `go version tmp/obsdemo` 通过。
- `make ci BASE=435472f` 通过。静态检查、268 份 Markdown 文档、306 个 Mermaid 图、全仓竞态单测、脚本自测、覆盖率和密钥扫描通过。变更行覆盖率 92.47%（172/186），密钥扫描无发现。

合入主干时把会随字段增加而漂移的设计文档行号改为章节链接。`TestHistory` 原先只认行号，现读取服务设计和 PG-63 对应文件，检查引用的目标章节。SQL 摘要、规则与精确位置的检查不变。重跑 `GOWORK=off go test -race -shuffle=on -count=1 ./cmd/... ./internal/...`、`make lint-sql lint-docker`、下载校验自测、`make lint-helm`、`make ci` 全通过。变更行覆盖率 92.47%（172/186）。`IMAGE_TAG=starling-p1-check PUSH=0 make docker` 构建 7 个镜像，非 root、只读运行和 Trivy 0.76.2 镜像扫描通过。未推送镜像。

### 2.4 遗留问题与后续事项

- 由数据模型评审确认 25 项历史发现。涉及 PG-16 的计数与序号应逐项核对范围，需要扩宽时新增前滚迁移。
- 在 Linux x86-64 实测工具。其余三种平台已逐项核对官方资产摘要，尚未跨平台执行。现有 Go 迁移及 Down 段继续由评审与集成测试验证。
