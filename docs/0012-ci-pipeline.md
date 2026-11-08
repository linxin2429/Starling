# 0012 CI 流水线与仓库协作模板

| 项目 | 内容 |
|---|---|
| 编号 | 0012 |
| 日期 | 2026-11-08 |
| 阶段 | P0 |
| 状态 | 已完成 |
| 关联 | 设计文档 §7.7、§7.8；交接文档 [0004](0004-project-handoff.md) §3.5.1 F、§3.5.2 技术债 #7、#11；[Git 工作流](standards/git-workflow.md)；[测试规范](standards/testing.md) |

## 一、计划

### 1.1 背景与目标

仓库已经有 `make ci` 作为本地门禁，但还没有远端 CI 工作流、协作模板和变更行覆盖率门禁。总体设计 §7.8 要求 CI 由 GitHub Actions 承担，交接文档 §3.5.1 F 给出了详细规格。本次目标：

1. 建立 `.github/workflows/ci.yml`（lint / docs / test / integration / cover-diff / security / build 七个 job）与 `release.yml` 骨架。
2. 建立 Dependabot 配置、PR / Issue 模板、CODEOWNERS。
3. 把 actionlint 纳入 tools 模块，新增 `make lint-ci` 并纳入 `make lint`。
4. 自研 `tools/cmd/diffcover`，实现「变更行覆盖率 ≥ 80%」门禁（`make cover-diff BASE=<ref>`），合并单元测试与集成测试的覆盖率，在 CI 中对 PR 执行。
5. 技术债 #7：git-cliff 纳入工具链，提供 `make changelog`，并在 Git 工作流规范中说明。
6. 技术债 #11：`make vuln`、`make license-check` 纳入 CI security job。

### 1.2 范围

- 做：
  - `.github/workflows/ci.yml`、`.github/workflows/release.yml`、`.github/dependabot.yml`、`.github/PULL_REQUEST_TEMPLATE.md`、`.github/ISSUE_TEMPLATE/{bug_report,feature_request,config}.yml`、`.github/CODEOWNERS`。
  - tools 模块：新增 actionlint（Go 工具）；自研 `diffcover` 及单测。
  - git-cliff（Rust 实现，无法用 Go 构建）：脚本按固定版本与 SHA-256 下载官方发布包到 `.cache/tools/bin`；新增 `cliff.toml`。
  - Makefile：`lint-ci`、`cover-diff`、`changelog`、`lint-commits`、`security`；`lint-breaking` 支持指定基线分支；`make test` 同时输出 tools 模块的覆盖率文件。
  - 脚本：`scripts/check-commits.sh`（逐个提交执行 commitlint）、`scripts/install-git-cliff.sh`。
  - 文档：Git 工作流、测试、规范索引、安全、完成定义、依赖管理、README、CONTRIBUTING、SECURITY、CHANGELOG 中与 CI 相关的描述同步为已落地。
- 不做：
  - 镜像构建、推送与镜像签名（依赖任务 G 的 Dockerfile 与 `scripts/docker-build.sh`，release.yml 中预留位置）。
  - hadolint、helm lint、squawk、sqlc vet、e2e（对应产物尚不存在，随后续任务落地）。
  - 推送远端、配置远端分支保护（只做本地提交）。

### 1.3 方案要点

**CI 工作流结构**

```mermaid
flowchart LR
  trig["push main / pull_request<br/>workflow_dispatch / workflow_call"] --> lint["lint<br/>make tools lint check-generated<br/>PR: lint-breaking"]
  trig --> docs["docs<br/>make docs-lint<br/>PR: 改动记录 + commitlint"]
  trig --> test["test<br/>make test cover-check"]
  trig --> integ["integration<br/>make test-integration（-coverpkg）"]
  trig --> sec["security<br/>make vuln secrets license-check<br/>trivy fs"]
  trig --> build["build<br/>make build"]
  test -->|"coverage 产物"| cd["cover-diff（仅 PR）<br/>合并两份覆盖率<br/>make cover-diff ≥ 80%"]
  integ -->|"coverage-integration 产物"| cd
```

- 全局 `permissions: contents: read`；`concurrency` 按工作流与 ref 分组，PR 上取消过时运行。
- `actions/setup-go` 读取 `go.work`（含 toolchain 指令），缓存键使用 `**/go.sum`；只需单个工具的 job 以 `tools/go.sum` 为缓存键。
- 开发工具由本地复合 action `.github/actions/setup-tools` 以 actions/cache 缓存 `.cache/tools/bin`（键为 go.work、Makefile、git-cliff 安装脚本、tools 模块 go.mod / go.sum 与自研工具源码的哈希），命中时刷新产物时间戳，避免 make 因检出后源文件 mtime 更新而全部重编；`make lint-commits`、`make cover-diff` 只编译 commitlint / diffcover。
- 第三方 action 一律按 commit SHA 固定，并在行尾注释版本号；SHA 通过 `git ls-remote` / `gh api` 实际查询。
- ci.yml 同时声明 `workflow_call`，release.yml 先复用完整 CI 门禁，再构建发布物。

**release.yml 骨架**

- `v*` tag 触发；`make build` 注入版本；syft（anchore/sbom-action）只对发布物 `bin/` 生成 SPDX SBOM；git-cliff 生成本版本发布说明；cosign 无密钥签名 `checksums.txt`（`id-token: write`）；`gh release create` 上传产物。镜像部分在任务 G 完成后补齐。

**diffcover（变更行覆盖率）**

```mermaid
sequenceDiagram
  participant M as make cover-diff
  participant D as diffcover
  participant G as git
  participant P as 覆盖率文件
  M->>D: -base BASE -dir .cache/cover -dir .cache/cover-integration -min 80
  D->>G: merge-base BASE HEAD
  D->>G: diff -U0 merge-base -- '*.go'（含工作区未提交改动）
  D->>G: ls-files --others（未跟踪的新文件）
  D->>P: 读取单元与集成测试的 *.out，合并覆盖率块（取「或」）
  D->>D: 过滤：仅 .go，排除 _test.go、testdata、生成代码
  D->>D: 变更行 ∩ 语句块 → 覆盖 / 未覆盖
  D-->>M: 报告（可写 GitHub Step Summary），低于阈值退出 1
```

- 变更行：`git diff -U0 <merge-base>` 的新增行，加上未跟踪 Go 文件的全部行；本地运行时自然包含未提交改动，CI 中工作区干净，两者一致。
- 覆盖判定：覆盖率文件中的路径为导入路径，去掉 `-module-root` 前缀即为仓库相对路径（各模块路径与目录一一对应）。某一行只要落在任一执行次数大于 0 的语句块内即视为已覆盖；只落在未执行块内为未覆盖；不在任何语句块行范围内（函数签名、块外注释、空行、声明）不计入。
- 排除：`_test.go`、`testdata/`、带 `// Code generated ... DO NOT EDIT.` 头的文件。有变更但不在任何覆盖率文件中的 Go 文件（所在模块未参与测试、被构建约束排除）单独列出提示，不计入分母。
- 集成测试覆盖：Go 1.22 起没有单测的包也以执行次数 0 写入覆盖率文件，data 层这类只由集成测试覆盖的代码会被计为未覆盖。因此 `make test-integration` 以 `-coverpkg=./... -covermode=atomic` 输出 `.cache/cover-integration/<模块>.out`，`make cover-diff` 同时读取两个目录；CI 的 integration job 上传该产物，独立的 cover-diff job（`needs: [test, integration]`，仅 PR）下载两份产物后执行门禁。
- diff 解析区分文件头与块内容两种状态，只把 `diff --git` 之后、第一个块头之前的「+++ 」当作文件头，内容行（可能以「++ 」开头）一律跳过；不限制行长。
- 没有可统计的变更语句时直接通过。

**其他**

- actionlint 作为 Go 工具加入 tools 模块；`make lint-ci` 检查 `.github/workflows/*.yml`；CI 运行器自带 shellcheck，本机未安装 shellcheck 时 actionlint 自动跳过脚本检查。
- git-cliff：`scripts/install-git-cliff.sh` 按平台选择官方发布包，校验固定的 SHA-256 后安装；`make changelog` 生成 `[Unreleased]` 草稿到 `.cache/CHANGELOG.draft.md`，人工校对后写入 CHANGELOG（保持 Keep a Changelog 格式）。
- Dependabot：gomod 覆盖 `/api`、`/pkg`、`/protocol`、`/sdk/*`、`/services/*`、`/apps/*`、`/test`、`/tools`（`tool` 指令声明的工具在 go.mod 中是 `// indirect`，该组 `allow: dependency-type: all`）；另有 github-actions（含本地复合 action 目录）、docker、docker-compose；提交信息前缀 `build(deps)` / `ci(deps)`，满足 commitlint，`dependabot[bot]` 的提交只校验 header。Dependabot PR 同样受改动记录检查约束，合并前由负责人在其分支上补充改动记录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 新增 `.github/**`、`cliff.toml`；Makefile 新增目标，`make lint` 增加 `lint-ci`，`make ci` 增加 `cover-diff`；tools 模块新增 actionlint 依赖 |

### 1.5 风险与回滚

- 风险：tools 模块新增依赖与现有工具冲突——以 `make tools` 全量编译验证。
- 风险：`make ci` 新增 `cover-diff` 后，本地分支上未被测试覆盖的改动会被拦截——这是预期行为；BASE 默认 `main`，在 main 上运行时差异为空直接通过。
- 风险：远端尚未启用，工作流无法在 GitHub 上实跑——以 actionlint 静态校验 + 本地逐项执行 job 中的 make 目标验证。
- 回滚：revert 本提交即可，不涉及数据与契约。

### 1.6 验证方式

- `make tools`、`make lint-ci`（actionlint 校验全部 workflow）。
- `cd tools && GOWORK=off go test -race ./cmd/diffcover/...`，覆盖率 ≥ 80%。
- `make cover-diff BASE=main` 在本分支上实测。
- `make changelog` 实测生成草稿。
- 逐项执行 CI job 中的命令：`make lint check-generated lint-breaking`、`make docs-lint`、`scripts/check-change-record.sh --range main...HEAD`、`make lint-commits BASE=main`、`make test cover-check`、`make test-integration`、`make vuln secrets license-check`、trivy fs（容器运行固定版本）、`make build`。
- `make ci` 全绿。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `.github/workflows/ci.yml` | CI 门禁：lint / docs / test / integration / cover-diff / security / build 七个 job + 汇总 job `ci-ok`（`skipped` 视为通过）；push main、PR、手动、`workflow_call` 触发；只读权限、按 ref 的并发组（PR 上取消旧运行）、setup-go 读取 `go.work` 并以 `**/go.sum` 作缓存键；test / integration 上传覆盖率产物（`include-hidden-files: true`），cover-diff 仅在 PR 上合并两份产物执行门禁 |
| 新增 | `.github/actions/setup-tools/action.yml` | 本地复合 action：actions/cache 缓存 `.cache/tools/bin`，命中时刷新产物时间戳，再执行 `make tools` |
| 新增 | `.github/workflows/release.yml` | 发布骨架：`v*.*.*` tag 触发，复用 ci.yml，`make build` 注入版本，syft SBOM（只扫描 `bin/`），sha256 校验和，cosign 无密钥签名，git-cliff 发布说明，`gh release create`（预发布自动标记）；镜像部分待任务 G |
| 新增 | `.github/dependabot.yml` | gomod（业务模块多目录分组；tools 与 `tools/actionlint` 单独分组并 `allow: dependency-type: all`）、github-actions（含 `/.github/actions/*`）、docker、docker-compose；每周一 09:00（Asia/Shanghai）；提交前缀 `build(deps)` / `ci(deps)` |
| 新增 | `.github/PULL_REQUEST_TEMPLATE.md` | 变更说明、关联（改动记录 / ADR / 设计文档）、测试证据、风险与回滚、检查清单（含 DoD） |
| 新增 | `.github/ISSUE_TEMPLATE/{bug_report,feature_request,config}.yml` | 缺陷报告与功能需求表单；入口配置禁止空白 issue，安全漏洞引导到 SECURITY.md |
| 新增 | `.github/CODEOWNERS` | `* @dengxinlin` |
| 新增 | `tools/cmd/diffcover/{main,diff,profile,report}.go` 及 `main_test.go`、`unit_test.go` | 自研变更行覆盖率门禁工具（`-dir` 可重复，合并单元与集成测试覆盖率；diff 解析区分文件头与块内容，只取 Go 文件），覆盖率 95.9% |
| 新增 | `tools/actionlint/go.mod`、`go.sum` | actionlint v1.7.12 的隔离子模块（`tool` 指令） |
| 新增 | `scripts/install-git-cliff.sh` | 按平台下载 git-cliff 2.14.2 官方发布包，校验固定 SHA-256 后安装到 `.cache/tools/bin` |
| 新增 | `scripts/check-commits.sh` | 逐个提交执行 commitlint（跳过合并提交；`dependabot[bot]` 的提交只校验 header） |
| 新增 | `cliff.toml` | git-cliff 配置：Keep a Changelog 小节、type 映射与 git-workflow.md 一致 |
| 新增 | `docs/0012-ci-pipeline.md` | 本改动记录 |
| 修改 | `Makefile` | 新增 `lint-ci`（纳入 `lint`）、`lint-commits`（只编译 commitlint）、`security`、`cover-diff`（纳入 `ci`，只编译 diffcover，合并 `.cache/cover` 与 `.cache/cover-integration`）、`changelog`、`release-notes`；`test-integration` 以 `-coverpkg=./... -covermode=atomic` 输出覆盖率到 `.cache/cover-integration`；`tools` 同时编译隔离子模块中的工具并安装 git-cliff；`test` 为 tools 模块输出 `tools.out`；`lint-breaking` 支持 `BREAKING_BRANCH`；`vuln` 支持 `VULN_DB` |
| 修改 | `api/go.mod`、`api/go.sum`、`pkg/go.mod`、`pkg/go.sum`、`tools/go.mod`、`tools/go.sum` | `golang.org/x/net` v0.61.0 → v0.62.0（trivy 报 CVE-2026-78661，HIGH）；tools 的 `go mod tidy` 同时把直接使用的 `google.golang.org/protobuf` 移到直接依赖 |
| 修改 | `.markdownlint-cli2.yaml`、`scripts/check-mermaid.sh` | docs-lint 忽略 `.worktree/`、`tmp/`、`.claude/`（主检出下存在并行 worktree 时不再扫描其中的文档） |
| 修改 | `docs/standards/{git-workflow,testing,dependency-management,security,definition-of-done,documentation,README}.md` | CI 工作流、PR / Issue 模板、Dependabot、变更行覆盖率（TEST-57）、git-cliff 与 `make changelog`、action SHA 固定（DEP-45）、Dependabot 约定（DEP-46）、隔离工具子模块、SBOM / cosign 现状 |
| 修改 | `AGENTS.md`、`README.md`、`CONTRIBUTING.md`、`SECURITY.md`、`CHANGELOG.md` | 命令表、工具清单、安全门禁现状、阶段进度与变更日志 |

**第三方 action 与版本**（SHA 均用 `git ls-remote` 查询并经 `gh api repos/<repo>/commits/<sha>` 核对；附注 tag 取解引用后的提交）

| action | 版本 | commit SHA |
|---|---|---|
| actions/checkout | v7.0.1 | `3d3c42e5aac5ba805825da76410c181273ba90b1` |
| actions/setup-go | v7.0.0 | `b7ad1dad31e06c5925ef5d2fc7ad053ef454303e` |
| actions/setup-node | v7.1.0 | `949feb2413d6458794dcd2491c4babbbce0c15c1` |
| actions/upload-artifact | v7.0.2 | `cf430e030ddbb5b0abf93d22962f4752f3646cd9` |
| actions/download-artifact | v8.0.2 | `9000827ccba6bdab643e8b6fd33ac0654aef8333` |
| actions/cache | v6.1.0 | `55cc8345863c7cc4c66a329aec7e433d2d1c52a9` |
| aquasecurity/trivy-action | v0.36.0（trivy v0.76.2） | `ed142fd0673e97e23eac54620cfb913e5ce36c25` |
| anchore/sbom-action | v0.24.3（syft v1.57.0） | `66cbf4bc1f1c0d2edc94016e65bc221b6bb0ad6c` |
| sigstore/cosign-installer | v4.1.3（cosign v3.1.4） | `756fe2d284c7292c4e9b62c8a28f1e5629c59532` |

**新增依赖**

| 依赖 | 版本 | 用途 | 许可证 | 维护状态 |
|---|---|---|---|---|
| github.com/rhysd/actionlint | v1.7.12（最新发布，2026-03-30） | GitHub Actions 工作流静态检查 | MIT | 活跃，未归档（最近提交 2026-04） |
| git-cliff（orhun/git-cliff） | 2.14.2（最新发布，2026-09-18） | 依据 Conventional Commits 生成 CHANGELOG 草稿与发布说明 | MIT OR Apache-2.0 | 活跃，未归档 |
| golang.org/x/net | v0.61.0 → v0.62.0 | 安全升级（已有依赖） | BSD-3-Clause | Go 官方 |

actionlint 的传递依赖（doublestar、fatih/color、go-shellwords、robfig/cron、go.yaml.in/yaml/v4 rc.3 等）均为 MIT / BSD / Apache-2.0，仅存在于隔离子模块中。CI 中由 action 安装的 trivy（Apache-2.0）、syft（Apache-2.0）、cosign（Apache-2.0）均显式固定版本。

### 2.2 与计划的偏差

1. **actionlint 放在独立子模块 `tools/actionlint`**：计划是加入 tools 主模块，实测 actionlint v1.7.12 依赖 `go.yaml.in/yaml/v4` v4.0.0-rc.3，而 golangci-lint 依赖的 gosec 要求 rc.6，MVS 选 rc.6 后 actionlint 编译失败（rc.6 的 API 与 rc.3 不兼容，actionlint 主干同样仍依赖 rc.3）。改为 tools 下带独立 `go.mod` 的子模块，Makefile 以 `ISOLATED_TOOL_DIRS` 统一编译，并写入依赖管理规范 DEP-30。
2. **升级 `golang.org/x/net`**：本地以固定版本 trivy 0.76.2 预跑 security job 的扫描，发现 api / pkg / tools 依赖的 x/net v0.61.0 存在 HIGH 漏洞 CVE-2026-78661（有修复版本），CI 首次运行即会被阻断，因此一并升级到 v0.62.0；升级后 trivy 与 govulncheck 均为零。
3. **docs-lint 忽略 `.worktree/`、`tmp/`、`.claude/`**：计划外。markdownlint-cli2 会匹配点目录，主检出下的并行 worktree 会被一起扫描，导致合并时 `make ci` 检查到其他任务的半成品文档；顺带修正。
4. **`make vuln` 增加 `VULN_DB`**：本机网络无法访问 vuln.go.dev（TLS 被中断），而其后端存储 `https://storage.googleapis.com/go-vulndb` 可访问；增加可选参数以便在受限网络中执行，CI 不设置，使用默认库。
5. **新增 `make security`、`make lint-commits`、`scripts/check-commits.sh`、`make release-notes`**：把 CI 中的多步命令收敛为 make 目标，保证本地可复现。
6. **diffcover 额外排除 `testutil/`**：与 covercheck（TEST-53）保持一致，测试辅助包不计入变更行覆盖率。
7. **`make ci` 纳入 `cover-diff`**：基线默认本地 `main`（不存在时 `origin/main`），在 main 上运行时差异为空直接通过，在功能分支上即可提前发现覆盖不足。
8. **Issue 模板中的「config」**：按 GitHub 约定实现为 `ISSUE_TEMPLATE/config.yml`（入口配置），未另设「配置问题」表单。
9. 未新增 ADR：本次属于工具与流程落地，技术选型（GitHub Actions、SHA 固定、git-cliff）已由设计文档 §7.7、§7.8 与规范确定。
10. **评审后修正：变更行覆盖率合并集成测试覆盖率**。初版假设「只在集成测试中覆盖的文件没有覆盖率数据、单独列出不计入」，实测不成立：Go 1.22 起没有测试的包也会以 count=0 写入覆盖率文件，data 层新增代码会被全部算作未覆盖。改为 `make test-integration` 以 `-coverpkg=./...` 输出覆盖率、diffcover 支持多个 `-dir`、CI 新增依赖 test 与 integration 的 cover-diff job（原 test job 中的 cover-diff 步骤移出），并如实修订 TEST-24、TEST-57、git-workflow.md 的 CI 表与故障排查表、diffcover 包注释。
11. **评审后修正：diff 解析健壮性**。初版把任何「+++ 」行都当作文件头，非 Go 文件新增以「++ 」开头的内容行就会使 diffcover 以退出码 2 失败或把变更行记到别的文件；超过 16MB 的单行还会触发 `bufio.Scanner` 的 token too long。改为 `git diff ... -- '*.go'` 只取 Go 文件，解析器区分文件头与块内容状态，逐行读取不限行长，并补充回归用例。
12. **评审后修正：发布 SBOM 只扫描 `bin/`**。初版扫描仓库根目录，会把 `.cache/tools/bin` 中的开发工具与 tools、test 模块的依赖编入 SBOM。
13. **评审后修正：Dependabot 与 tool 指令**。tools 模块中的工具在 go.mod 中都是 `// indirect`，Dependabot 默认只升级直接依赖，tools 一组增加 `allow: dependency-type: all`；github-actions 一组加入本地复合 action 目录。DEP-46 同步说明。
14. **评审后修正：Dependabot 提交只校验 header**。分组升级的提交正文首行常超过 `body-max-line-length`，且负责人追加提交也无法修正，`scripts/check-commits.sh` 对 `dependabot[bot]` 的提交只校验 header，git-workflow.md §5 补充说明。
15. **评审后修正：CI 工具缓存**。新增复合 action `setup-tools` 缓存 `.cache/tools/bin`；`make lint-commits`、`make cover-diff` 改为只编译所需的单个工具；上传覆盖率产物时加 `include-hidden-files: true`（upload-artifact 默认排除 `.cache` 这类隐藏目录，初版会上传为空）。
16. **评审后修正：lint job 的 buf breaking 基线获取**。初版在 `persist-credentials: false` 的 checkout 之后单独 `git fetch origin <base>`，私有仓库下该步骤没有凭据会失败（`could not read Username`），每个 PR 的 lint 与 ci-ok 都会失败。改为与 docs、cover-diff job 一致：checkout 使用 `fetch-depth: 0` 由 action 带 token 一次取完，随后 `git branch -f <base> origin/<base>` 建本地分支供 `make lint-breaking` 使用，不再访问远端。
17. **评审后修正：CHANGELOG 破坏性变更分组说明**。`cliff.toml` 的 commit_parsers 按顺序匹配，`feat!` 归入 Added、`fix!` 归入 Fixed（安全修复归入 Security），其余 `type!` 才归入 Changed；保留该行为（破坏性变更仍随其类型出现在用户关心的小节，并统一带「破坏性变更」前缀），修正 `cliff.toml` 头部注释与 git-workflow.md §9.4 中前后矛盾的描述。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make tools` | 通过；编译全部工具（含 `tools/actionlint` 子模块），git-cliff 2.14.2 下载并通过 SHA-256 校验，重复执行时跳过 |
| `make lint-ci` | actionlint 0 错误；另用 `koalaman/shellcheck:v0.11.0` 容器作为 `-shellcheck` 执行，`run` 脚本 0 告警 |
| `npx ajv-cli@5.0.0 validate`（SchemaStore 的 dependabot-2.0、github-issue-forms、github-issue-config schema） | dependabot.yml、bug_report.yml、feature_request.yml、config.yml 均 valid |
| `cd tools && GOWORK=off go test -race -cover ./cmd/diffcover/` | 通过，覆盖率 95.9%（含内容行形似文件头、超长行、多 `-dir` 合并的回归用例） |
| 临时仓库中给 `notes.md` 新增一行 `++ x` 后执行 `diffcover -base main` | 修正前退出码 2（「意外的路径格式」）；修正后正常输出报告，退出码 0 |
| 临时仓库中以 `dependabot[bot]` 与普通作者各提交一个正文首行 301 字符的分组升级提交，执行 `scripts/check-commits.sh` | Dependabot 提交只校验 header 并通过；普通作者的同样提交因 body-max-line-length 被拒绝；Dependabot 的不规范 header 仍被拒绝 |
| `make test-integration` | 通过，`.cache/cover-integration` 下生成 api / pkg / protocol / sdk_device-go / test 五份覆盖率文件 |
| `make lint-ci`；另以 `koalaman/shellcheck:v0.11.0` 容器作为 `actionlint -shellcheck`；`scripts/check-commits.sh` 单独 shellcheck | 0 错误 |
| `npx ajv-cli@5.0.0 validate`（SchemaStore 的 dependabot-2.0、github-action schema） | 修改后的 dependabot.yml 与 `.github/actions/setup-tools/action.yml` 均 valid |
| 临时模块（含无测试的包与只有集成测试的包）执行 `make test` 与 `make test-integration` 后 `diffcover` | 只用单元测试覆盖率时 data 包的变更行计为未覆盖；合并 `.cache/cover-integration` 后计为已覆盖 |
| `cd tools && GOWORK=off golangci-lint run ./cmd/diffcover/...` | 0 issues |
| `make cover-diff`（本分支相对 main，合并单元与集成测试覆盖率） | ✓ 变更行覆盖率 93.81%（394/420） |
| `make lint-breaking` | 通过（对比 main 无破坏性变更） |
| `make check-generated` | ✓ 生成代码与 proto 一致 |
| `make test-integration` | 通过（当前分支基线上尚无集成测试用例；`-coverpkg=./...` 正常输出覆盖率） |
| `make build` | 通过（尚无 services / apps，无产物） |
| `make security VULN_DB=https://storage.googleapis.com/go-vulndb` | govulncheck 5 个模块均 No vulnerabilities found；gitleaks no leaks found；go-licenses 通过 |
| `docker run aquasec/trivy:0.76.2 fs --scanners vuln,secret,misconfig --severity HIGH,CRITICAL --ignore-unfixed --exit-code 1` | 升级 x/net 前 3 个模块各 1 个 HIGH；升级后 7 个 go.mod 全部为 0，退出码 0 |
| `./scripts/check-commits.sh b20fa00..main`；在临时克隆中构造不合规提交 | 4 个提交通过；不合规提交被拒绝并输出 commitlint 详情，退出码 1 |
| `make changelog`、`make changelog TAG=v0.1.0`、`make release-notes`；临时仓库中构造 feat / fix / CVE / `fix(security)` / `refactor!` / docs / 非规范提交与多个 tag | 分组与 Keep a Changelog 小节一致，`--latest` 只输出最新 tag 的内容 |
| `./scripts/check-change-record.sh --range main...HEAD`、`--staged` | 通过（新增 docs/0012-ci-pipeline.md） |
| `.cache/tools/bin/commitlint lint --message <提交信息文件>` | 通过 |
| 评审后：`make lint-ci`（修改 lint job 的 checkout 与基线分支步骤后） | actionlint 0 错误 |
| 评审后：临时仓库中构造 `feat(api)!`、`fix(x)!`、`refactor(y)!`、`perf` 提交并执行 `git-cliff --unreleased` | `feat!` → Added、`fix!` → Fixed、`refactor!` 与 `perf` → Changed，破坏性变更均带前缀，与修订后的文档一致 |
| `make ci` | 全部通过（见下方提交前的最终执行） |

### 2.4 遗留问题与后续事项

1. 远端尚未启用，工作流未在 GitHub 上实际运行，只做了 actionlint / shellcheck / schema 静态校验与 job 内命令的本地逐项执行；首次推送后需观察各 job，并在仓库设置中把 `ci-ok` 设为 `main` 的必需检查、启用 Squash Merge 与 CODEOWNERS 评审。
2. release.yml 的镜像构建、推送、trivy 镜像扫描与 cosign 镜像签名依赖任务 G（Dockerfile、`scripts/docker-build.sh`），届时补齐 images job；hadolint、helm lint、squawk、sqlc vet、e2e 随对应产物落地后加入 CI。
3. 本机安装 shellcheck 后，`make lint-ci` 才会检查 `run` 脚本；CI 运行器自带 shellcheck。
4. diffcover 以语句块的行范围判定覆盖，语句块内部的注释行随语句块计入。集成测试的 `-coverpkg=./...` 只统计本模块，`test/integration` 中跨模块测试对被测服务的覆盖不计入；本地 `.cache/cover-integration` 不会随代码修改自动失效，以 CI 结果为准。
5. Dependabot PR 需要人工补充改动记录后才能通过 CI（git-workflow.md §5），如负担较重，可另行评估对 `dependabot[bot]` 的豁免（需仓库所有者同意并修改 AGENTS.md）。Dependabot 是否识别 go.mod 的 `tool` 指令、`allow: dependency-type: all` 是否会对 tools 模块的大量间接依赖产生过多 PR，推送后观察首轮运行再调整。
6. 交接文档 §3.5.2 的技术债 #7、#11 已在本次关闭。
7. actions/cache 的缓存键包含 Makefile，Makefile 任何改动都会使工具缓存失效并全量重编一次，属于有意的保守取舍。
