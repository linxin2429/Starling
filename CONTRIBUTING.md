# 贡献指南

本指南汇总了向本仓库贡献代码和文档的流程，适用于人类贡献者和 AI 编码代理。规范优先级为：[AGENTS.md](AGENTS.md) > [开发规范](docs/standards/README.md) > 其他文档（含本指南）；出现冲突时以 AGENTS.md 为准。

## 1. 贡献流程

每次修改都按同一个流程进行：

```mermaid
flowchart LR
  A["make next-change-id<br/>新建改动记录（计划）"] --> B["编码 / 文档 / 测试"]
  B --> G["验证受影响模块<br/>按需独立审查与修改"]
  G --> C["按改动执行提交检查<br/>最后运行 make ci"]
  C -->|失败| B
  C -->|通过| D["补写改动记录<br/>实际改动 · 偏差 · 验证结果"]
  D --> E["git commit<br/>lefthook 钩子"]
  E -->|钩子失败| B
  E -->|通过| F["本地提交完成<br/>不推送远端"]
```

1. **开工前写计划**：执行 `make next-change-id` 取得编号，复制 [改动记录模板](docs/templates/change-record.md) 为 `docs/NNNN-<kebab-case 英文短名>.md`，填写「一、计划」：背景与目标、范围、方案要点、影响面（服务、API、数据库、事件契约、配置、部署）、风险与回滚、验证方式。涉及架构、技术选型或跨服务契约的决策，同时写 ADR（见本文第 6 节）。
2. **编码**：遵循 [开发规范](docs/standards/README.md)。新增第三方依赖要在改动记录中写明理由与许可证；新增模块按[分层与模块规范](docs/standards/layering.md)第 9 节的步骤登记。
3. **自检与审查**。执行 `make fmt`，用 `make agent-checks` 查看建议。开发时按影响范围选择集成分片，完成必要的独立审查、修改和复核后，按 [AGENTS.md 第 2.4 节](AGENTS.md#24-提交与分支)执行提交检查。数据访问、`pkg` 基础设施或消息处理有变化时，先运行无分片的 `make test-integration`。所有改动最后都要单独通过 `make ci`。
4. **补写记录**：在改动记录的「二、实际改动」中写明变更文件清单（新增 / 修改 / 删除）、与计划的偏差及原因、实际执行的验证命令与结果摘要、遗留问题与后续事项，并把状态改为「已完成」。
5. **提交**：按本文第 7 节编写提交信息，提交时 lefthook 钩子会自动检查。钩子失败时按提示修复后重新提交，**禁止使用 `--no-verify` 绕过钩子**。
6. **不推送**：只做本地提交，不推送远端，除非仓库所有者明确要求。

## 2. 环境要求

| 依赖 | 版本要求 | 说明 |
|---|---|---|
| Go | 本机安装 ≥ 1.21 的任意版本 | 仓库固定 `go 1.27.5`（ADR-0024）。本机版本较低且 `GOTOOLCHAIN=auto`（默认值）时，go 命令会按 `go.work` 自动下载 go1.27.5；不要把 `GOTOOLCHAIN` 设为 `local` |
| Docker | Docker Engine + Compose v2 | `make docs-lint` 用镜像 `minlag/mermaid-cli:12.0.1` 渲染 Mermaid；集成测试用 testcontainers；本地全栈用 `docker compose` |
| Node.js | ≥ 20 | `npx` 运行 `markdownlint-cli2@0.24.0`；没有 Docker 时 Mermaid 校验回退到 `npx @mermaid-js/mermaid-cli@12.0.0` |
| git | 近期版本 | 提交钩子由 lefthook 管理 |
| GNU make | ≥ 4.0 | `make ci` 使用 `--output-sync`；macOS 自带的 make 3.81 不满足，请安装新版 GNU make |
| bash | ≥ 4 | Makefile 与 `scripts/` 使用 `mapfile`、`compgen` 等特性；macOS 自带的 bash 3.2 不满足 |
| Python | ≥ 3.7，命令为 `python3` | 本地 Go 编译缓存、集成调度与自测使用标准库 `sqlite3`、`fcntl.flock` 等，无需安装包 |
| jq | ≥ 1.6 | `make test-scripts` 校验全栈 CI 的测试结果，`make verify-obs` 解析观测数据 |
| Java | ≥ 8 | `make tla` 检查设计模型，`make test-tla` 和 `make test-scripts` 运行真实 TLC 自测。日常 `make ci` 无需 Java |

- **网络**：自动下载工具链和依赖需要访问 GOPROXY。国内网络建议执行 `go env -w GOPROXY=https://goproxy.cn,direct`。
- **操作系统**：Linux 或 macOS；Windows 请在 WSL2 中开发。

## 3. 首次准备

```bash
go env GOTOOLCHAIN   # 应输出 auto（或 local+auto）
go version           # 在仓库根目录执行，输出 go1.27.5 或更高版本（本机版本较低时首次会自动下载 go1.27.5）
make tools           # 编译全部开发工具到 .cache/tools/bin（go.mod 或自研工具变化时自动重编）
make hooks           # 安装 lefthook 提交钩子（pre-commit 与 commit-msg）
make ci              # 跑一遍本地提交检查，确认环境可用
```

开发工具（buf、golangci-lint、gofumpt、goimports、goose、mockgen、gitleaks、govulncheck、go-licenses、api-linter、lefthook、commitlint、protoc 插件、actionlint，以及自研的 archcheck、covercheck、diffcover、protoc-gen-go-errors、testcheck）统一在独立的 `tools` 模块中固定版本（actionlint 与 lefthook 因依赖冲突，分别放在子模块 `tools/actionlint`、`tools/lefthook`）；非 Go 工具 git-cliff、tla2tools 分别由 `scripts/install-git-cliff.sh`、`scripts/install-tla.sh` 按固定版本与 SHA-256 下载。Makefile 会自动把 `.cache/tools/bin` 加入 `PATH`，无需全局安装。

同仓库的工作树使用同一 `go env GOCACHE` 时，本地 `make ci` 自动复用编译产物。首次启用会冷构建。删除工作树后，后续构建自动回收独占条目。共享对象与引用索引位于 `$GOCACHE/starling-v1/`，独立于原生 Go 缓存。不同终端的缓存路径不同时，可在调用 make 时显式指定相同的 `GOCACHE`。已配置其他 `GOCACHEPROG` 的环境沿用该程序。

CI 用的 Go 工具、Squawk、Hadolint 以及增量文档检查的成功记录保存在 `$(git rev-parse --git-common-dir)/starling-cache/`。每棵工作树仍使用自己的 `.cache/tools/bin/` 和覆盖率目录。完整 `make ci` 重跑测试并全检文档。详见[跨工作树缓存](docs/design/ci-cache.md)。

使用 AI 编码代理时，Claude Code 的审批规则（`.claude/settings.json`）自动生效。Codex 只在信任本项目后加载 `.codex/` 中的审批规则与 hook，其中 hook 还要在 `/hooks` 中审核后才会运行。

Codex 的命令规则按参数前缀匹配。设置 `approval_policy = "never"` 时，命中显式 `prompt` 规则的命令会被拒绝，见 [Codex 0.180.0 的审批实现](https://github.com/openai/codex/blob/rust-v0.180.0/codex-rs/core/src/exec_policy.rs#L225-L231)。遇到拒绝时报告未执行的操作，不换写法重试。未命中规则仍须遵守仓库的确认要求。

## 4. 常用命令

完整列表执行 `make help` 查看。下表与 Makefile 保持一致。

`make agent-checks` 汇总当前分支自共同祖先以来的改动，以及暂存、未暂存和未跟踪的文件。基线默认用本地 `main`，缺少时用 `origin/main`。只看未提交内容可用 `make agent-checks BASE=HEAD`。清单和目录查询共用消息规则，还会检查服务 Go 文件是否直接导入 `pkg/mq` 或 NATS 客户端。间接改变消息处理、权限和跨服务行为的情况仍需结合代码判断。

| 命令 | 作用 | 当前可用性 |
|---|---|---|
| `make tools` | 编译 / 安装全部开发工具到 `.cache/tools/bin` | 可用 |
| `make hooks` | 安装 lefthook 提交钩子 | 可用 |
| `make modules` | 列出工作区内全部模块 | 可用 |
| `make agent-checks` | 按差异列出检查顺序与独立审查提示 | 只读，不执行检查 |
| `make test-focus` | 按相同的 Git 差异运行直接改动包的单测。也可指定 `PACKAGES='pkg/idgen protocol/tag'` | 每次重跑，不写覆盖率。仅供[开发验证](docs/standards/testing.md#1-约定与门禁) |
| `make lint-focus` | 按相同的 Git 差异对直接改动的 Go 包运行 golangci-lint | 提交钩子对暂存的包执行同样的检查 |
| `make tidy` | 逐模块 `GOWORK=off go mod tidy`，再执行 `go work sync` | 可用 |
| `make generate` | 生成全部代码（`proto` + `gogen`） | 可用 |
| `make check-generated` | 重新生成 proto 代码并检查与工作区一致（漂移检查，CI 使用） | 可用 |
| `make fmt` | gofumpt + goimports 格式化（逐模块） | 可用 |
| `make lint` | `lint-go`（golangci-lint）+ `lint-proto`（buf lint / format / api-linter）+ `lint-arch`（archcheck）+ `lint-test`（testcheck）+ `lint-ci`（actionlint）+ `lint-tidy`（go mod tidy -diff） | 可用 |
| `make lint-ci` | actionlint 检查 `.github/workflows`（安装了 shellcheck 时同时检查 `run` 脚本） | 可用 |
| `make lint-breaking` | `buf breaking`，与本地分支 `BREAKING_BRANCH`（默认 `main`）对比 | 可用；没有基线或 proto 时跳过 |
| `make lint-commits` | 逐个校验 `BASE..HEAD`（默认 `main..HEAD`）区间内的提交信息 | 可用 |
| `make docs-lint` | 检查 TLA+ 设计与审查依据、Markdown、Mermaid、改动记录命名和代理规则引用 | 可用 |
| `make tla` | 用 TLC 检查 `docs/design/tla` 下的[设计模型](docs/standards/documentation.md#51-tla-模型)，`SPEC=<主题>` 只检查一个主题 | 需要 Java。默认并行模块数取可用 CPU 数的一半向上取整，最多 6 个。可用 `TLA_JOBS=1` 串行排查，取值 1～8，每个 JVM 堆上限 512 MiB |
| `make tla-staged` | 提交钩子核对暂存的设计依据与模型版本 | 需要 Node.js 和 Git，不运行 TLC |
| `make secrets` | gitleaks 密钥泄露扫描 | 可用 |
| `make vuln` | govulncheck 漏洞扫描（逐模块；`VULN_DB=<地址>` 指定漏洞库镜像） | 可用 |
| `make license-check` | go-licenses 许可证检查（禁止 forbidden / restricted 类） | 可用 |
| `make security` | `vuln` + `secrets` + `license-check`（CI security job 使用） | 可用 |
| `make test` | 单元测试（`-race -shuffle=on`，工作区全部模块，另含 tools 模块中自研工具的测试），覆盖率输出到 `.cache/cover` | 可用 |
| `make cover-check` | 覆盖率门禁：pkg / protocol ≥ 80%，`internal/biz` ≥ 70% | 可用；需先执行 `make test` |
| `make cover-diff` | 变更行覆盖率门禁 ≥ 80%（相对 `BASE`，默认 `main`，含未提交改动） | 需先执行 `make test`。只合并[与源码一致的集成结果](docs/design/ci-cache.md#集成覆盖率的交接)，如提示结果过期且需合并，重新执行 `make test-integration` |
| `make test-integration` | 全仓集成测试，同机一次一轮，模块按核数并行（`IT_LANES=1` 逐个执行）。开发用 `make test-integration MODULES='services/data services/rule'`，也支持数字分片 `SHARD=1/3` | 依赖 Docker。按 [TEST-24](docs/standards/testing.md#6-集成测试) 列出交给完整单测执行的重复包。每次仅保留[本轮集成覆盖率](docs/standards/testing.md#1-约定与门禁) |
| `make compare-integration` | 复核可去重包的两套实际测试和语句块命中，全部一致才打印输入清单 | 仅在维护 [TEST-24](docs/standards/testing.md#6-集成测试) 的清单时运行，不写正式覆盖率或自动更新清单 |
| `make test-scripts` | 完整脚本自测，可分别运行模型检查器自测 `make test-tla` 和其余自测 `make test-scripts-local` | GitHub test 作业运行完整自测 |
| `make ci-incremental` | 开发中反复检查。Go 可复用成功测试，保留 `-race`，不洗牌。Markdown 与 Mermaid 可[按内容复用](docs/standards/documentation.md#101-make-docs-lint)。其余检查和两项覆盖率门禁照常执行 | 重新生成 `.cache/cover-incremental`，与完整检查隔离。跨模块文件和外部状态变化时，对受影响的用例禁用缓存复测，见[缓存限制](docs/standards/testing.md#1-约定与门禁) |
| `make ci` | 并行执行 lint、docs-lint、test、test-third-party、test-scripts-local、secrets，全部通过后执行 cover-check、cover-diff，**[最后一轮](AGENTS.md#24-提交与分支)必跑** | 保留设计依据与模型审查记录检查。模型行为单独用 `make tla` 验证，GitHub docs 作业运行全部模型 |
| `make lint-helm` | [服务模板和配置装载](deploy/helm/starling/README.md) | 需要 Helm 4.3.3 和 Docker Compose v2，离线验证，无需集群 |
| `make ci-e2e` / `make ci-e2e-clean` | [P1 全栈验收与资源回收](docs/ops/p1-e2e.md) | 仅用于 GitHub 托管运行器，夜间与手动触发 |
| `make build` | 构建全部服务与应用二进制到 `bin/` | 可用；目前产物为 `iotctl` |
| `make iotctl` | 只构建 `bin/iotctl` | 可用 |
| `make docker` | 构建镜像（`SVC=xxx` 只构建单个；`PLATFORMS`、`PUSH`、`IMAGE_REPO` 见 [容器镜像](docs/ops/container-images.md)） | 可用 |
| `make seed` | 用 iotctl 初始化本地全栈的 TDengine 库并执行种子步骤（`SEED_FLAGS` 透传） | 可用；需先 `make up` |
| `make e2e` | e2e 测试（`test/e2e`，`-tags e2e`，`E2E_FLAGS` 透传） | 先执行 `make up` 与 `make seed`，全量执行须按[全栈验收手册](docs/ops/p1-e2e.md)隔离项目 |
| `make up` / `make down` | 启动本地全栈并等待全部 healthy / 停止（保留数据卷）；`make up-infra`、`make up-obs` 只启动对应 profile | 可用，见 [本地全栈环境](docs/ops/local-environment.md) |
| `make ps` / `make logs` | 查看本地全栈状态 / 跟踪日志（`S=服务名`） | 可用 |
| `make smoke` / `make clean-data` | 本地全栈冒烟验证 / 删除全部数据卷（需 `CONFIRM=1`） | 可用 |
| `make next-change-id` | 输出下一个改动记录编号 | 可用 |
| `make changes` | 列出全部改动记录 | 可用 |
| `make changelog` | git-cliff 生成 `[Unreleased]` 草稿到 `.cache/CHANGELOG.draft.md`（`TAG=vX.Y.Z` 时按该版本命名） | 可用 |
| `make release-notes` | git-cliff 生成最新 tag 的发布说明（`release.yml` 使用） | 可用 |

注意：仓库根目录不是 Go 模块，不要在根目录执行 `go test ./...` 或 `go mod tidy`，请使用上表中的 make 目标。

## 5. 改动记录

- 每次修改**开始前**新建一份改动记录，**完成后**补写「实际改动」。规则见 [AGENTS.md](AGENTS.md) §2.1。
- 文件名为 `docs/NNNN-<kebab-case 英文短名>.md`，编号取现有最大编号加 1，全局唯一、只增不减，不复用、不重排。
- 一个任务对应一份记录。短期分支分步提交时，首次提交新增记录，后续提交沿用并更新。只修改已有记录的提交无需新增记录。
- 并行开发时如果出现编号冲突，后合并的一方改用下一个可用编号（同时修改文件名和标题中的编号）。
- 提交与改动记录的对应关系详见 [Git 工作流](docs/standards/git-workflow.md)。

## 6. 何时写 ADR

影响架构、技术选型或跨服务契约的决策，必须写 ADR（规则见 [AGENTS.md](AGENTS.md) §2.2 与 [ADR 索引](docs/adr/README.md)）：

- **需要写**：引入或替换中间件与核心依赖；调整服务边界、数据归属或部署单元；修改事件契约、提交点或投递语义；新增跨服务交互方式；调整安全模型或多租户隔离方式；任何偏离已接受 ADR 的做法。
- **不需要写**：单个服务内部的实现细节、缺陷修复、依赖的补丁版本升级（这些只写改动记录）。
- **怎么写**：复制 [ADR 模板](docs/templates/adr.md) 到 `docs/adr/NNNN-<title>.md`。ADR 独立编号，不占用改动记录编号；接受后不再修改，需要变更时新写一份 ADR 并标注「取代 ADR-xxxx」。

## 7. 提交信息

- header：`<type>(<scope>): <English description>`，只用英文，例如 `feat(device): support bulk device import`；不超过 100 字节，建议不超过 72。
- 正文：用中文写，「背景」「改动」「验证」必填，有接口、数据、配置等变化时写「影响」；「改动」逐条列出本次提交的全部改动。
- 脚注：用 `Refs:` 引用本次的改动记录。
- 由 [check-commit-msg.sh](scripts/check-commit-msg.sh) 校验。提交前可用 `./scripts/check-commit-msg.sh <提交信息文件>` 单独检查。
- type、scope 的取值、示例和 BREAKING CHANGE 写法见 [Git 工作流与提交规范](docs/standards/git-workflow.md)第 4 节。

## 8. 规范入口

| 主题 | 规范 |
|---|---|
| 索引与适用范围 | [开发规范索引](docs/standards/README.md) |
| Go 编码与 lint 规则 | [Go 编码规范](docs/standards/go-coding.md) |
| 服务分层与模块依赖 | [分层与模块规范](docs/standards/layering.md) |
| API 与错误码 | [API 设计规范](docs/standards/api-design.md)、[错误码规范](docs/standards/error-codes.md) |
| 日志与可观测性 | [日志规范](docs/standards/logging.md)、[可观测性规范](docs/standards/observability.md) |
| 数据与消息 | [PostgreSQL 规范](docs/standards/database-postgresql.md)、[TDengine 规范](docs/standards/database-tdengine.md)、[NATS 消息规范](docs/standards/messaging-nats.md) |
| 配置与安全 | [配置规范](docs/standards/configuration.md)、[安全规范](docs/standards/security.md) |
| 测试 | [测试规范](docs/standards/testing.md) |
| 协作与文档 | [Git 工作流](docs/standards/git-workflow.md)、[代码评审清单](docs/standards/code-review-checklist.md)、[文档规范](docs/standards/documentation.md) |
| 依赖与完成定义 | [依赖管理规范](docs/standards/dependency-management.md)、[完成定义](docs/standards/definition-of-done.md) |

## 9. 新增依赖与模块

- **第三方依赖**：在改动记录中写明引入理由、替代方案与许可证；警惕 AGPL / SSPL / BSL 许可证；不引入已归档或无人维护的库；开发工具只放在 `tools` 模块。详见 [依赖管理规范](docs/standards/dependency-management.md)。
- **新增模块**：按顺序完成以下四步，`make lint-arch` 会校验结果：
  1. 建立 go.mod（模块路径 `github.com/linxin2429/Starling/<目录>`，`go` / `toolchain` 版本与 `go.work` 一致）；
  2. 加入 `go.work`；
  3. 属于新类别时，在 archcheck 的 `rules` 和[分层与模块规范](docs/standards/layering.md)第 2 节的依赖矩阵中登记；
  4. 执行 `make tidy`。

## 10. 禁止提交的内容

- 构建产物与二进制：`bin/`、`dist/`、`*.exe`、`*.test`，以及覆盖率和剖析文件。
- 密钥、口令、令牌、证书私钥（`*.pem`、`*.key`、`*.p12`、`*.pfx`、`*.jks` 等）；测试用的密钥与证书在运行时生成。
- `.env`、`.env.*`（`.env.example` 除外）、`*.local.yaml` 等本地配置，以及 `deploy/compose/data/` 下的运行数据。
- IDE 与系统文件（`.idea/`、`.DS_Store` 等）。

上述规则已写入 `.gitignore`；密钥泄露由 gitleaks 在提交钩子（`make hooks` 安装）和 `make ci` 中拦截。

## 11. 推送与协作

- **只做本地提交，不推送远端**（包括分支和 tag），除非仓库所有者明确要求。AI 编码代理同样遵守。
- 不改写已经提交的历史（不强推、不对 `main` 做 rebase）。
- 分支、合并与发布约定见 [Git 工作流](docs/standards/git-workflow.md)。

## 12. 安全问题

发现安全漏洞时，请按 [安全策略](SECURITY.md) 私下报告，不要公开提交 issue。
