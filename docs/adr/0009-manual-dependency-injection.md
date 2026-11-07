---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0009 手动依赖注入

## 背景与问题

每个服务启动时都要装配一组组件：配置、日志、追踪、指标、数据库连接池、NATS、Valkey、仓储、用例、gRPC handler、消费者、定时任务，并管理它们的启动顺序和关闭顺序。allinone 还要在一个进程里装配多个服务（ADR-0002）。测试时需要把时钟、ID 生成器、仓储替换为 fake 或 mock。

Go 生态常见的依赖注入方案有：google/wire（编译期代码生成），uber/fx 与 dig（运行时反射容器），samber/do（基于泛型的容器）。2026-11 核实：**google/wire 已于 2025-08 归档**，不再维护（设计文档 §0）。

问题：服务的依赖如何装配？

## 决策驱动因素

- 显式可读：评审者和 AI 代理能在一个文件里看清依赖图。
- 编译期安全：缺少依赖或类型不匹配时编译失败，而不是启动时才报错。
- 不依赖已归档或无人维护的库（AGENTS.md §5）。
- 可测试：便于注入 fake 时钟（`pkg/clock`）、ID 生成器（`pkg/idgen`）和 mock 仓储。
- 生命周期可控：与 `pkg/app` 的组件生命周期（Run / OnStop）配合，关闭顺序明确。
- 可复用：allinone 能复用每个服务的装配代码。

## 备选方案

- 手动构造函数注入，装配集中在 `services/<svc>/server`
- google/wire
- uber/fx（基于 dig）
- samber/do

## 决策结果

选择：「手动构造函数注入，装配集中在 `services/<svc>/server`」，因为它最显式、编译期安全、零依赖，而且候选框架中唯一的编译期方案 google/wire 已经归档。

落地约定：

1. **构造函数**：每个组件通过 `NewXxx(依赖...)` 构造，依赖以参数显式传入；接口定义在使用方（例如 biz 定义仓储接口，data 实现）。
2. **组合根**：装配代码只放在 `services/<svc>/server`（公开包）。它按 data → biz → service 的顺序构造组件，注册 gRPC / HTTP / 消费者，并把资源释放挂到 `pkg/app` 的生命周期上。`cmd/<svc>/main.go` 只负责解析命令行与配置，然后调用 server。
3. **allinone**：`apps/allinone` 直接调用各服务的 `server` 包，在一个进程中组合多个服务。
4. **禁止**：
   - 有副作用的 `init()`（注册、建连接、解析参数等）；
   - 包级可变变量（全局单例、全局客户端、全局 logger）；
   - 服务定位器，以及基于反射的容器。
5. **允许**：包级常量、只读查找表、哨兵错误；生成代码中的 `init` 注册（如 protobuf 类型注册）不受第 4 条限制。
6. **工具约束**：`.golangci.yml` 的 depguard 规则禁止引用 `github.com/google/wire`。

装配代码示意（与 [分层规范](../standards/layering.md) 中的示例一致；`pkg/app`、`pkg/grpcx` 已实现，`pkg/db` 尚在实现，签名以 godoc 为准）：

```go
// Package server 是 device 服务的组合根，也供 apps/allinone 复用。
package server

// Register 按 data → biz → service 的顺序装配 device 服务，并注册到应用骨架 a。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) error {
    pool, err := db.Open(ctx, cfg.DB)
    if err != nil {
        return fmt.Errorf("连接 device 数据库: %w", err)
    }
    a.OnStop("device-db", func(context.Context) error {
        pool.Close()
        return nil
    })

    repo := data.NewDeviceRepo(pool, a.Clock())
    uc := biz.NewDeviceUsecase(repo, a.Clock(), idgen.V7{})

    srv, err := grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health()})
    if err != nil {
        return fmt.Errorf("创建 gRPC 服务端: %w", err)
    }
    devicev1.RegisterDeviceServiceServer(srv.GRPC(), service.NewDeviceService(uc))
    a.Add(srv)
    return nil
}
```

`cmd/device` 通过 `cli.Execute` 调用 `server.Serve`：加载配置、创建 `app.App`、调用 `server.Register` 后运行；`apps/allinone` 在同一个 `app.App` 上依次调用多个服务的 `server.Register`。

### 影响

**正面**

- 依赖图就是普通 Go 代码，可以直接阅读、跳转和调试，没有生成代码和反射魔法。
- 缺少依赖时编译失败，问题不会推迟到运行时。
- 测试时直接传入 fake 或 mock，不需要容器配置。
- 不依赖已归档的库，没有供应链维护风险。

**负面**

- 组件增多后装配代码会变长。缓解：按层提供聚合构造函数（如 `data.NewRepos`），按职责拆分 server 包内的文件。
- 生命周期与关闭顺序要手工处理。缓解：统一使用 `pkg/app` 的 OnStop，按注册顺序逆序关闭。
- 「禁止全局可变状态」「禁止 init 副作用」目前依靠评审保证。后续可以在 `.golangci.yml` 中启用 gochecknoinits / gochecknoglobals（需要单独的改动记录）。

### 确认方式

- depguard 禁止 `github.com/google/wire`（`make lint`）。
- 评审清单检查：新增依赖是否经构造函数注入、是否出现 `init()` 副作用或包级可变状态。
- 单元测试可以在不启动外部依赖的情况下构造 biz 用例，即注入是有效的。

## 各方案优缺点

### 手动构造函数注入（选中）

- 优点：显式、编译期安全、零依赖、易测试、可被 allinone 复用。
- 缺点：样板代码随组件数增长。

### google/wire

- 优点：编译期生成装配代码，没有反射。
- 缺点：2025-08 已归档，不再维护；provider set 与生成代码增加了一层间接性；需要额外的生成步骤与漂移检查。
- 否决理由：已归档，不符合依赖管理要求。

### uber/fx（基于 dig）

- 优点：内置模块化与生命周期管理，生态成熟。
- 缺点：基于反射，依赖缺失或循环要到启动时才暴露；依赖图是隐式的，评审困难；框架侵入性强；生命周期管理与 `pkg/app` 重复。
- 否决理由：可读性与编译期安全性不如手动注入。

### samber/do

- 优点：基于泛型，API 简洁。
- 缺点：本质是服务定位器，依赖隐藏在构造函数内部（调用 `do.Invoke` 获取），运行时才报错；容易诱导使用全局注入器。
- 否决理由：与「显式依赖、禁止全局可变状态」冲突。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §0、§7.1、§7.2
- 仓库约定：[AGENTS.md](../../AGENTS.md) §5（依赖注入）
- 规范：[分层与模块依赖规范](../standards/layering.md)、[Go 编码规范](../standards/go-coding.md)
- 相关 ADR：[ADR-0002 微服务架构与多模块工作区](0002-microservices-in-multi-module-workspace.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)、[0002 pkg 核心基础库](../0002-pkg-foundation-core.md)
