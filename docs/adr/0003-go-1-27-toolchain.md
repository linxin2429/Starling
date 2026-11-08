---
status: 已被 ADR-0024 取代
date: 2026-11-08
decision-makers: 仓库所有者 + 架构组
---

# ADR-0003 Go 1.27 与自动工具链

## 背景与问题

设计文档 §0 记录的本机环境是 Go 1.26.6。P0 搭建工程基座时，开发工具（buf、golangci-lint、sqlc、goose、mockgen、gitleaks、api-linter 等）统一放在独立的 `tools` 模块，并编译到 `.cache/tools/bin`（ADR-0002）。实施中发现，这些工具的最新版本要求 Go ≥ 1.27；而 golangci-lint 这类静态分析工具，本身也必须用不低于目标代码 `go` 版本的 Go 编译，才能正确分析代码。

此外，19 个服务模块、共享模块和 tools 模块如果各自声明不同的 Go 版本，会出现「本地通过、CI 失败」以及同一份代码在不同模块里行为不一致的问题。

问题：全仓使用哪个 Go 版本？如何保证所有开发者、AI 代理和 CI 用的是一致的工具链，同时不给开发者增加手工安装的负担？

## 决策驱动因素

- 工具链可用：最新版 buf、golangci-lint v2 等要求 Go ≥ 1.27。
- 一致性：业务模块、tools 模块、本地和 CI 使用同一语言版本，并保证最低补丁版本。
- 安全：及时获得 Go 标准库的安全修复（`make vuln` 中的 govulncheck 会报告标准库漏洞）。
- 低摩擦：开发者和 AI 代理不需要手工安装或切换 Go 版本。
- 可校验：版本约束可以被工具自动检查。

## 备选方案

- 全仓声明 `go 1.27.0` + `toolchain go1.27.3`，依赖 `GOTOOLCHAIN=auto` 自动下载
- 停留在 Go 1.26，锁定旧版本工具
- 升级到 Go 1.27，但要求每个人手工安装
- 只写 `go 1.27.0`，不写 `toolchain` 行

## 决策结果

选择：「全仓声明 `go 1.27.0` + `toolchain go1.27.3`，依赖 `GOTOOLCHAIN=auto` 自动下载」，因为它在不增加手工步骤的前提下，既满足工具链要求，又能保证最低补丁版本一致，并且可以由 archcheck 自动校验。

落地约定：

1. `go.work` 以及每个模块的 `go.mod`（包括 `tools/go.mod`）都写：

   ```text
   go 1.27.0

   toolchain go1.27.3
   ```

2. `go` 行表示语言版本和最低版本要求；`toolchain` 行表示至少使用的工具链补丁版本。
3. 本机安装的是 Go 1.26.6 时，在仓库内执行任何 `go` 命令，Go 会因为 `go.work` 要求 1.27.0 而按 `GOTOOLCHAIN=auto`（默认值）从模块代理下载 go1.27.3 并自动切换。首次下载需要网络；国内网络建议设置 `GOPROXY=https://goproxy.cn,direct`。**不要**把 `GOTOOLCHAIN` 设为 `local`。
4. 本机若已安装更高的 1.27 补丁版本，Go 会直接使用本机版本（`toolchain` 行是下限）；CI 与构建镜像固定使用 go1.27.3，保证可复现。
5. archcheck（`make lint-arch`）校验每个模块的 `go` / `toolchain` 与 `go.work` 完全一致。
6. 升级策略：
   - 跟随 Go 官方支持策略（每个大版本在之后两个大版本发布前受支持），不使用已停止支持的版本。
   - 补丁版本：Go 发布安全补丁，或 govulncheck 报告标准库漏洞时，尽快升级 `toolchain` 行。
   - 大版本：评估工具链与依赖兼容性后再升级。
   - 任何升级都要新建改动记录，在同一次修改中同时更新 `go.work` 与全部 `go.mod`（含 tools），并执行 `make tools && make ci`。

### 影响

**正面**

- tools 模块可以使用最新版开发工具，获得最新的检查规则与缺陷修复。
- 全仓只有一个 Go 版本基线，archcheck 防止版本漂移。
- 开发者无需手工安装 Go 1.27，自动切换对 AI 代理同样生效。

**负面**

- 首次构建需要下载工具链（需要能访问 GOPROXY）。离线环境要预先把 go1.27.3 放进模块缓存，或直接安装 Go 1.27.3。
- IDE 与 gopls 也要使用 1.27 工具链；从仓库目录启动时同样会自动切换，但少数 IDE 插件需要手工指定 Go 路径。
- `sdk/device-go` 声明 `go 1.27.0`，外部 SDK 使用者也必须使用 Go ≥ 1.27。如果将来需要放宽，必须新写 ADR，并同步调整 archcheck 的版本一致性规则。

### 确认方式

- 在仓库根目录执行 `go version`，输出 `go1.27.3` 或更高的 1.27 补丁版本。
- `make lint-arch` 通过，即所有模块的 `go` / `toolchain` 与 `go.work` 一致。
- `make tools` 能用该工具链编译全部开发工具。

## 各方案优缺点

### go 1.27.0 + toolchain go1.27.3 + 自动下载（选中）

- 优点：满足工具链要求；版本下限明确；无需手工安装；可被 archcheck 校验。
- 缺点：首次需要网络下载工具链；外部 SDK 使用者门槛提高。

### 停留在 Go 1.26，锁定旧版本工具

- 优点：不需要下载新工具链。
- 缺点：只能使用旧版 buf、golangci-lint 等，拿不到缺陷修复和新检查规则，并持续积累升级债务；项目从第一天起就落后于官方工具链。
- 否决理由：与「最新工具链要求 Go ≥ 1.27」直接冲突。

### 升级到 Go 1.27，要求手工安装

- 优点：不依赖自动下载。
- 缺点：每台机器、每个代理环境都要手工安装，补丁版本容易不一致；新人上手多一步。
- 否决理由：摩擦大，一致性没有保障。

### 只写 go 行，不写 toolchain 行

- 优点：`go.mod` 更简洁。
- 缺点：无法约束最低补丁版本，机器上可能使用带已知漏洞的 1.27.0；不同机器的实际版本不确定。
- 否决理由：不满足安全与一致性要求。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §0、§8
- 仓库约定：[AGENTS.md](../../AGENTS.md) §1（Go 版本）、§3.1（多模块规则）
- 规范：[依赖管理规范](../standards/dependency-management.md)、[Go 编码规范](../standards/go-coding.md)
- 相关 ADR：[ADR-0002 微服务架构与多模块工作区](0002-microservices-in-multi-module-workspace.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
- Go 工具链切换机制：<https://go.dev/doc/toolchain>
