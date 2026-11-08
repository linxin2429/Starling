# 0022 全仓 go 指令升级为 1.27.3

| 项目 | 内容 |
|---|---|
| 编号 | 0022 |
| 日期 | 2026-11-08 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [ADR-0024](adr/0024-go-directive-1-27-3.md)（取代 [ADR-0003](adr/0003-go-1-27-toolchain.md)）；[0021 项目交接](0021-p0-completion-handoff.md) |

## 一、计划

### 1.1 背景与目标

开发机上的 Go 已经是 go1.27.3，也就是官方当前最新的稳定版（`https://go.dev/VERSION?m=text`）。仓库目前声明的是 `go 1.27.0` 加 `toolchain go1.27.3`。仓库所有者要求把 `go` 指令也升到 1.27.3，让全仓的最低版本要求和实际使用的工具链一致。

### 1.2 范围

- 做：
  - 把 `go.work` 和全部 `go.mod`（`api`、`pkg`、`protocol`、`sdk/device-go`、`test`、`apps/iotctl`、`tools`、`tools/actionlint`）里的 `go` 指令改为 `1.27.3`，并删掉已经多余的 `toolchain` 行。
  - 新写 ADR-0024 取代 ADR-0003，同时更新 ADR 索引和 ADR-0003 的状态。
  - 同步 archcheck 测试夹具，以及 AGENTS.md、README、CONTRIBUTING、CHANGELOG、设计文档、规范文档、CI 注释里的版本描述。
- 不做：
  - 不升级 Go 大版本，也不升级第三方依赖。
  - 不修改构建镜像：`deploy/docker/Dockerfile` 已经固定使用 `golang:1.27.3`。
  - 不改历史改动记录和已接受 ADR 的正文。

### 1.3 方案要点

- `go` 指令和 `toolchain` 都是 go1.27.3 时，`toolchain` 行是多余的，`go mod tidy` 会自动把它删掉（已在 `./tmp` 下实测确认）。所以统一只保留 `go 1.27.3`，不再保留 toolchain 行，免得 `make lint-tidy` 出现差异。
- archcheck 的逻辑不用改：`go.work` 没有 toolchain 行时，它不检查 toolchain，只校验 `go` 指令和 `go.work` 一致。只需要更新测试夹具的头部。
- CI 通过 `actions/setup-go` 的 `go-version-file: go.work` 读取 `go` 行，读到的是 1.27.3，和镜像保持一致。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无代码改动；编译工具链仍是 go1.27.3 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 全部 go.mod 和 go.work 的版本行；`sdk/device-go` 的外部使用者最低要求从 Go 1.27.0 提高到 1.27.3 |

### 1.5 风险与回滚

- 风险：本机 Go 低于 1.27.3 的开发者会通过 `GOTOOLCHAIN=auto` 自动下载 go1.27.3，这和现状一样。外部 SDK 使用者需要至少 1.27.3。
- 回滚：revert 本次提交即可。

### 1.6 验证方式

- 在仓库根目录执行 `GOTOOLCHAIN=local go version`，应能直接使用本机 go1.27.3。
- `make tidy` 之后没有多余差异；`make lint-arch` 通过。
- 执行 `make ci`，必须全部通过。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0022-bump-go-directive-1-27-3.md` | 本改动记录 |
| 新增 | `docs/adr/0024-go-directive-1-27-3.md` | ADR-0024：全仓 `go 1.27.3`，不写 toolchain 行，取代 ADR-0003 |
| 修改 | `go.work`；`api`、`pkg`、`protocol`、`sdk/device-go`、`test`、`apps/iotctl`、`tools`、`tools/actionlint` 的 `go.mod` | `go 1.27.0` 改为 `go 1.27.3`，删除 `toolchain go1.27.3` 行 |
| 修改 | `docs/adr/0003-go-1-27-toolchain.md` | 仅改 front matter：状态改为「已被 ADR-0024 取代」，日期改为 2026-11-08 |
| 修改 | `docs/adr/README.md` | 登记 ADR-0024 及取代关系，更新 ADR-0003 状态、下一个可用编号和主题索引 |
| 修改 | `AGENTS.md`、`README.md`、`CONTRIBUTING.md` | Go 版本说明同步为 `go 1.27.3` |
| 修改 | `docs/architecture/platform-design.md` | §1 技术选型表和模块规则里的版本描述 |
| 修改 | `docs/standards/layering.md` | LAY-02、archcheck 检查表、go.mod 示例 |
| 修改 | `docs/standards/dependency-management.md` | 依据改为引用 ADR-0024；DEP-44 补充「同步更新构建镜像」，并去掉 toolchain 指令 |
| 修改 | `.github/workflows/ci.yml`、`.github/actions/setup-tools/action.yml` | 注释从「toolchain 指令」改为「go 指令 / Go 版本」 |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 新增 Changed 条目，并在 Added 中登记本改动记录 |

### 2.2 与计划的偏差

- 计划中写了「同步 archcheck 测试夹具」，实际没有改 `tools/cmd/archcheck/main_test.go`。原因：夹具里的 `go 1.27.0` + `toolchain go1.27.3` 是测试数据，用来覆盖「go.work 声明了 toolchain 时校验 toolchain 一致性」这条分支，和仓库实际声明的版本无关。如果改成只写 `go 1.27.3`，这条分支就没有测试覆盖了。archcheck 的逻辑本身也不用改。
- 历史改动记录（0001、0004 等）和 ADR-0003 正文中的旧版本描述按规范保留，不做修改。

### 2.3 验证结果

- `GOTOOLCHAIN=local go version`（在仓库根目录）：输出 `go1.27.3`，本机工具链可以直接满足要求，无需下载。
- `make tidy`：除计划内的改动外，各模块没有其他差异。这说明不带 `toolchain` 行的 `go 1.27.3` 就是 tidy 的稳定输出。
- `make tools`：用 go1.27.3 重新编译全部开发工具，成功。
- `make ci`：退出码 0。lint（含 lint-arch、lint-tidy）、docs-lint、`-race` 单测、覆盖率门禁（pkg 96.10%）、改动记录检查 17/17、gitleaks 全部通过。

### 2.4 遗留问题与后续事项

- 以后 Go 发布新的补丁版本时，按 ADR-0024 第 4 条，同时升级 `go` 行和 `deploy/docker/Dockerfile` 中的构建镜像。
