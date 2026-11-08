---
status: 已接受
date: 2026-11-08
decision-makers: 仓库所有者 + 架构组
---

# ADR-0024 全仓 go 指令升级为 1.27.3，不再单独声明 toolchain

## 背景与问题

本 ADR 取代 [ADR-0003 Go 1.27 与自动工具链](0003-go-1-27-toolchain.md)。

ADR-0003 规定全仓写 `go 1.27.0` 加 `toolchain go1.27.3`：`go` 行是语言版本和最低版本要求，`toolchain` 行是实际使用的补丁版本下限。现在开发机已经装好 go1.27.3，它也是官方当前最新的稳定版；CI 和构建镜像同样固定使用 go1.27.3。仓库所有者要求把 `go` 指令也升到 1.27.3，让最低版本要求和实际工具链完全一致。

`go` 指令和 `toolchain` 版本相同时，`toolchain` 行是多余的，`go mod tidy` 会自动删掉它。

问题：全仓的 Go 版本声明是否应该改为 `go 1.27.3`？`toolchain` 行又该怎么处理？

## 决策驱动因素

- 版本一致：最低要求、本机、CI、构建镜像都统一用同一个补丁版本，不会有机器在带已知漏洞的 1.27.0～1.27.2 上编译。
- 可整理：版本声明必须是 `go mod tidy` 的稳定输出，否则 `make lint-tidy` 会报出差异。
- 简单：版本信息只写在一处，升级时少改一行。
- 外部影响：`sdk/device-go` 的外部使用者需要接受新的最低版本。

## 备选方案

- `go 1.27.3`，不写 `toolchain` 行
- `go 1.27.3` + `toolchain go1.27.3`
- 维持 ADR-0003：`go 1.27.0` + `toolchain go1.27.3`

## 决策结果

选择「`go 1.27.3`，不写 `toolchain` 行」。这样最低要求和工具链完全一致，同时也是 `go mod tidy` 的稳定输出。

落地约定：

1. `go.work` 以及每个模块的 `go.mod`（包括 `tools/go.mod`、`tools/actionlint/go.mod`）都只写 `go 1.27.3`，不写 `toolchain` 行。
2. 本机 Go 低于 1.27.3 时，在仓库内执行 `go` 命令，Go 会按 `GOTOOLCHAIN=auto`（默认值）自动下载 go1.27.3 并切换过去。这条行为和 ADR-0003 相同。**不要**把 `GOTOOLCHAIN` 设为 `local`。
3. archcheck（`make lint-arch`）校验每个模块的 `go` 指令与 `go.work` 完全一致。如果以后 `go.work` 又写了 `toolchain` 行，archcheck 会同时校验 toolchain 是否一致。
4. 升级策略沿用 ADR-0003 第 6 条，区别是补丁升级改的是 `go` 行：
   - Go 发布安全补丁，或 govulncheck 报告标准库漏洞时，尽快把 `go` 行升到新的补丁版本，并同步更新构建镜像 `deploy/docker/Dockerfile`。
   - 每次升级都要新建改动记录，在同一次修改中同时更新 `go.work` 和全部 `go.mod`，然后执行 `make tools && make ci`。

### 影响

**正面**

- 最低要求、本机、CI、镜像四处统一为 go1.27.3。
- 版本声明只有一行，`go mod tidy` 不会再改动它。

**负面**

- `sdk/device-go` 的外部使用者最低需要 Go 1.27.3，而不再是 1.27.0。如果将来需要放宽，必须新写 ADR，并同步调整 archcheck 的版本一致性规则。
- 以后升级补丁版本时，需要改 `go` 行，下游使用者的最低版本要求也会随之提高。

### 确认方式

- 在仓库根目录执行 `go version`，输出 `go1.27.3` 或更高版本。
- `make lint-arch` 和 `make lint-tidy` 都通过。

## 各方案优缺点

### `go 1.27.3`，不写 `toolchain` 行（选中）

- 优点：只有一处版本声明；本身就是 `go mod tidy` 的稳定输出。
- 缺点：补丁升级时，下游使用者的最低版本要求也会一起提高。

### `go 1.27.3` + `toolchain go1.27.3`

- 优点：写法和 ADR-0003 保持一致。
- 缺点：`go mod tidy` 会删掉多余的 `toolchain` 行，`make lint-tidy` 会因此一直报差异。否决。

### 维持 ADR-0003：`go 1.27.0` + `toolchain go1.27.3`

- 优点：对 SDK 外部使用者最宽松。
- 缺点：不满足仓库所有者「最低版本与实际工具链一致」的要求。否决。

## 相关链接

- 被取代：[ADR-0003 Go 1.27 与自动工具链](0003-go-1-27-toolchain.md)
- 相关 ADR：[ADR-0002 微服务架构与多模块工作区](0002-microservices-in-multi-module-workspace.md)
- 规范：[分层与模块](../standards/layering.md)、[依赖管理](../standards/dependency-management.md)
- 改动记录：[0022 全仓 go 指令升级为 1.27.3](../0022-bump-go-directive-1-27-3.md)
