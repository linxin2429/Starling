# 0001 仓库初始化：AGENTS.md、工程骨架与开发规范

| 项目 | 内容 |
|---|---|
| 编号 | 0001 |
| 日期 | 2026-11-07 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | `docs/architecture/platform-design.md` §7、§8、§10 P0 |

## 一、计划

### 1.1 背景与目标

仓库目前为空，只有 `.git`，还没有任何提交。总体设计已批准，下一步要搭起工程基座，让后续所有服务都在统一的规范、工具链和质量门禁下开发。

仓库所有者提出了一条新要求：**初始化 AGENTS.md**。今后每次修改都要在 `docs/` 下新建一份四位编号的改动记录，写明计划和实际改动。本次改动就是这条规则下的第一份记录。

目标：

1. 建立仓库级代理与贡献者约定 `AGENTS.md`，并新建 `CLAUDE.md` 引用它。同时建立改动记录模板和编号机制。
2. 把已批准的总体设计纳入仓库：`docs/architecture/platform-design.md`。
3. 搭建工程骨架：
   - `go.mod`
   - 独立的 tools 模块
   - Makefile
   - lint、格式化与提交钩子配置
   - 编辑器与 git 属性
4. 编写开发规范 `docs/standards/` 和首批 ADR `docs/adr/`。
5. 编写文档校验工具：markdownlint，加上 Mermaid 渲染校验脚本。

### 1.2 范围

- **做**：
  - 根目录文件：AGENTS.md / CLAUDE.md / README / CONTRIBUTING / SECURITY / CHANGELOG
  - 配置：`.gitignore`、`.gitattributes`、`.editorconfig`、`.golangci.yml`、`.markdownlint-cli2.yaml`、`lefthook.yml`
  - `go.mod`、`tools/go.mod`、Makefile
  - 文档：`docs/standards/*`、`docs/adr/*`、`docs/templates/*`
  - `scripts/` 下的文档校验脚本和改动编号脚本
- **不做**：
  - 业务代码和 pkg 基础库（见 0002 及之后的记录）
  - proto 契约（单独一份记录）
  - compose 环境（单独一份记录）
  - CI 工作流（单独一份记录）

### 1.3 方案要点

**开发工具单独放一个 Go 模块**

- 第三方开发工具（buf、protoc 插件、sqlc、goose、mockgen、gofumpt、goimports、golangci-lint、govulncheck、api-linter、gitleaks、lefthook 等）放在 `tools/go.mod`。
- 调用方式：`go tool -modfile=tools/go.mod <tool>`。
- 这样做可以避免工具的依赖树污染主模块，也避免工具依赖与主模块依赖发生版本耦合。

**文档质量门禁**

- `make docs-lint` 依次执行两步：
  1. markdownlint 检查 Markdown 格式。
  2. `scripts/check-mermaid.sh` 提取所有行首围栏 ```` ```mermaid ```` 代码块，用 mermaid-cli 渲染校验。

**改动记录工具**

- `scripts/next-change-id.sh` 计算 `docs/` 下的下一个编号。
- `make changes` 列出全部改动记录。

**提交流程**

```mermaid
flowchart LR
  A["新建改动记录<br/>docs/NNNN-*.md（计划）"] --> B["编码 / 文档"]
  B --> C["make ci<br/>lint · docs-lint · test"]
  C -->|失败| B
  C -->|通过| D["补写改动记录<br/>（实际改动 / 验证结果）"]
  D --> E["本地提交<br/>Conventional Commits"]
```

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（尚无服务代码） |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 新增开发工具链和质量门禁配置 |

### 1.5 风险与回滚

- **风险**：golangci-lint 与主模块的依赖可能冲突。工具放在独立的 tools 模块里，可以隔离这种冲突。
- **回滚**：本次只新增文件，回滚时直接删除即可。

### 1.6 验证方式

- `make tools` 成功，所有工具可以执行。
- `make docs-lint` 通过，覆盖本次新增文档和设计文档中的 Mermaid 图。
- `make lint` 在空代码库上可以运行，且没有报错。
- `make next-change-id` 输出 `0002`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `AGENTS.md`、`CLAUDE.md` | 仓库级工作约定（改动记录、ADR、Mermaid、提交、多模块规则、编码 / API / 测试 / 安全要点、DoD）；`CLAUDE.md` 通过 `@AGENTS.md` 引用 |
| 新增 | `go.work`；`api/`、`pkg/`、`protocol/`、`sdk/device-go/`、`test/` 下的 `go.mod` + `doc.go` | 多模块工作区骨架（go 1.27.0 / toolchain go1.27.3） |
| 新增 | `tools/go.mod`、`tools/go.sum` | 独立的开发工具模块，不加入工作区。包含 17 个第三方工具：buf、golangci-lint、gofumpt、goimports、sqlc、goose、mockgen、gitleaks、govulncheck、go-licenses、api-linter、lefthook、commitlint，以及 4 个 protoc 插件 |
| 新增 | `tools/cmd/archcheck/`、`tools/cmd/covercheck/` | 自研门禁工具及其测试：模块依赖矩阵 / replace / 版本一致性检查；多模块覆盖率门禁 |
| 新增 | `Makefile` | 统一入口：工具、依赖、生成、格式化、lint、docs-lint、测试、覆盖率、构建、本地环境、改动记录 |
| 新增 | `.golangci.yml`、`.markdownlint-cli2.yaml`、`lefthook.yml`、`.commitlint.yaml`、`.editorconfig`、`.gitattributes`、`.gitignore` | 质量门禁与编辑器 / git 配置 |
| 新增 | `scripts/check-mermaid.sh`、`scripts/check-change-record.sh`、`scripts/next-change-id.sh` | Mermaid 渲染校验（Docker mermaid-cli，没有 Docker 时回退 npx）；改动记录 / ADR 命名与「必须新增记录」检查；下一个编号 |
| 新增 | `docs/architecture/platform-design.md` | 导入已批准的总体设计，并按后续决策更新 §0、§2、§7.2、§7.7、§8 |
| 新增 | `docs/standards/`（18 篇）、`docs/adr/`（ADR-0001～0018 + 索引）、`docs/templates/`（改动记录、ADR、设计文档、runbook） | 开发规范、架构决策、模板 |
| 新增 | `README.md`、`CONTRIBUTING.md`、`SECURITY.md`、`CHANGELOG.md` | 根目录文档 |

### 2.2 与计划的偏差

- **仓库改为多模块工作区**：执行过程中仓库所有者提出新要求「使用 go modules，各个模块在不同的 modules 中」。
  - 根目录不再放 `go.mod`，改用 `go.work`；每个组件一个模块；本地依赖用 replace 指向相对路径。
  - 依赖矩阵由 archcheck 校验（ADR-0002）。
  - 设计文档 §8 与 AGENTS.md 已同步更新。
- **Go 版本升级为 1.27**：最新的工具链（buf、golangci-lint 等）要求 Go ≥ 1.27，因此全仓统一为 `go 1.27.0` / `toolchain go1.27.3`；本机安装的 1.26.6 由 GOTOOLCHAIN=auto 自动下载新版本（ADR-0003）。
- **工具的调用方式**：tools 模块不加入工作区；因为根目录没有 go.mod，`go tool -modfile` 无法使用，改为 `make tools` 把工具编译到 `.cache/tools/bin` 后直接调用。
- **工具依赖冲突**：tools 模块内出现依赖冲突（gitleaks 依赖的 `charmbracelet/x/cellbuf` 与新版 ansi 不兼容），已把 cellbuf 升级到 v0.0.15 解决。
- **新增约定**：执行中仓库所有者又提出两条约定，均已写入 AGENTS.md §2.4：
  - 每完成一个任务就提交；
  - 提交身份为 `dengxinlin <dengxinlin@users.noreply.github.com>`，只写入本仓库的配置。
- **交叉审查后的修正**：规范与 ADR 由子代理编写，之后交叉审查发现以下问题，均已修正：
  - depguard 中生成代码的路径仍是单模块时期的写法 → 改为 `.../api/gen`；
  - 提交钩子的 gofumpt 规则比 `make fmt` 严格 → 统一为 `-extra=group_params,clothe_returns`；
  - commitlint 未强制 scope → 增加 `scope-min-length`，type 与 AGENTS.md 保持一致；
  - ADR 命名未做检查 → 已纳入 `check-change-record.sh --names`；
  - 设计文档 §2 写着 command / asset 直接访问 TDengine，与 §5.5「只有 data 服务访问 TDengine」矛盾 → 按 §5.5 修正；
  - 存量文档的 markdownlint 问题 → 已清零。

### 2.3 验证结果

- `make tools`：19 个工具二进制编译成功（约 47 秒）。
- `make lint`：api / pkg / protocol / sdk / test / tools 全部 0 issues；`lint-arch` 通过。
- `make docs-lint`：
  - markdownlint：51 个文件，0 问题；
  - Mermaid：59 个图全部渲染通过；人为写错的图能被拦下（exit 1）；
  - 改动记录与 ADR 命名检查通过。
- `make next-change-id`：输出 `0002`（创建 0002 之前执行）。
- commitlint 抽检：规范的提交信息通过；缺少 scope、使用 style 类型、格式不规范的均被拒绝。
- archcheck / covercheck 的单元测试通过，覆盖率分别为 83.8% / 78.3%。

### 2.4 遗留问题与后续事项

- 交叉审查中提出、尚未处理的事项：
  - 用 forbidigo / ruleguard 自动拦截「biz 层 panic、time.Now、goja、未经 egress 的出站请求」；
  - covercheck 按服务分别统计 biz 覆盖率；
  - 错误码全局唯一性检查与错误码文档生成；
  - 日志采样；
  - 生产环境检测到默认密钥时拒绝启动（随首批服务的配置一并实现）；
  - `make e2e` / `make seed` 目标；
  - git-cliff 纳入工具链。
- 项目许可证（LICENSE）需由仓库所有者决定。
