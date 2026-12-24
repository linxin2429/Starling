# 0168 Valkey 操作采用调用方的截止时间

| 项目 | 内容 |
|---|---|
| 编号 | 0168 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [上行处理组件](design/processor.md) 第 6.10 节、[processor 设计记录](0102-processor-design.md) |

## 一、计划

### 1.1 背景与目标

processor 人工干预在每次访问控制表时只有 500 ms，包含连接池等待和重试。go-redis 默认的读写超时可长于调用方的截止时间。需要让这些调用使用剩余时间，保证执行后的审计也能在预算内完成。

### 1.2 范围

在 `pkg/cache.Open` 提供可选的 `WithContextTimeout()`。保留已有调用方的默认行为，具体服务按自身调用时限和写入幂等要求决定是否启用及设置重试次数。此处不改变配置文件格式、部署模板或 Valkey 数据结构。

### 1.3 方案要点

启用 go-redis 的请求截止时间处理，用短期限测试读等待、重试与连接池竞争。明确短期限对已发送写操作的影响。与 P2 各服务对齐使用方式，调用方的接入计入各自改动。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | processor 等使用短时限访问 Valkey 的组件 |
| API / proto | 仅新增共享库装配选项 |
| 数据库 / 迁移、事件契约 | 无 |
| 配置 / 部署 | 无新增配置键 |

### 1.5 风险与回滚

超时可能发生在服务端已执行写操作之后。非幂等写入须避免客户端自动重试，调用方按结果未知处理。发现异常时移除调用处的选项即可回滚。

### 1.6 验证方式

执行局部 lint、竞态单测与 Valkey 容器集成测试。验证短时限下各阶段的总时长以及未启用方的配置。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0168-valkey-context-timeout.md` | 本记录 |
| 修改 | `pkg/cache/valkey.go` | 新增 `WithContextTimeout()` 选项，未启用时保持原有行为 |
| 修改 | `pkg/cache/valkey_test.go` | 检查未启用、单节点和集群配置 |
| 修改 | `pkg/cache/valkey_integration_test.go` | 在真实 Valkey 上验证网络读、连接池耗尽与重试 |
| 删除 | 无 | — |

### 2.2 与计划的偏差

无。go-redis v9.23.0 已将调用方的 context 传递给取连接和重试退避，启用 `ContextTimeoutEnabled` 后网络读写也采用同一截止时间。未引入第三方依赖。

### 2.3 验证结果

在 `pkg` 模块设置 `GOWORK=off` 后执行以下命令。

- `go test -race -count=1 -shuffle=on -coverprofile="$TMPDIR/cache-unit.out" ./cache` 通过，语句覆盖率 97.4%。
- `go test -race -count=1 -shuffle=on -tags integration -coverprofile="$TMPDIR/cache-integration.out" ./cache` 通过，语句覆盖率 98.7%。
- `go test -race -count=3 -shuffle=on -tags integration -run 'TestValkeyOperationDeadline|TestWithContextTimeout' -v ./cache` 连续通过。调用方时限 250 ms，服务端阻塞 3 s、连接池等待上限 5 s、允许 100 次重试的三个场景均在约 250 ms 结束。最后一个场景通过 Lua 计数确认实际发生过重试。
- `golangci-lint run --allow-parallel-runners ./cache` 无告警。
- 首轮全仓检查中，第三方 MQTT 的 `TestServeListener` 在 1 毫秒定时等待后未观测到就绪。保留所有检查重跑，监听器的异步时序问题单独由 0143 处理。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

启用方应显式为操作设置截止时间。仅取消 context 不能中断已阻塞的网络读写。processor 的干预客户端还会单独禁用自动重试。
