# 0128 脚本路由与熔断客户端

| 项目 | 内容 |
|---|---|
| 编号 | 0128 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/data-plane.md) T2-8、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 T2-8 的验收要求，为 P2 核心数据链路交付脚本路由与熔断客户端。

### 1.2 范围

实现 `pkg/scriptclient` 及其测试，供 processor、command、product 和 simulator 共用。脚本本身只在 script-runner 运行。调用方的人工干预持久化及各服务装配由对应服务负责。

### 1.3 方案要点

- 由同一纯函数完成专属池识别和共享池路由。对每个池使用 `grpcx.Dial`，禁用脚本调用重试，每次调用以本服务身份发出。
- 按条数、总字节和剩余执行时间切批，先取租户名额再取池名额。保留已完成条目的结果，区分租户过载、不可重试错误和平台故障。
- 用 gRPC 的发送和接收事件区分真实的在途中断与普通平台故障。疑似脚本只做单条串行隔离调用，连续中断后按产品版本熔断并允许人工干预。
- 池熔断依照 LAY-44 和 processor 设计第 7.1 节使用 `github.com/sony/gobreaker/v2` v2.4.0（MIT）统计连续故障，后台以 gRPC 健康检查决定恢复并通知调用方。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | 新增脚本池、专属表、在途名额与池熔断参数，调用方进程注册三个低基数指标 |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 无新增存储。各调用方须配置一致的池路由 |

### 1.5 风险与回滚

误判在途中断可能造成其他产品的脚本被隔离。分别验证多租户并发和故障恢复，出现异常时先暂停相关流量，再回退使用该客户端的组件。

### 1.6 验证方式

表驱动路由向量、并发、超时、中断与过载分类。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0128-script-client.md` | 本记录 |
| 新增 | `pkg/scriptclient/{client,config,types,rpc,result}.go` | 路由与配置、四个脚本 RPC、切批和逐条结果、发送状态分类 |
| 新增 | `pkg/scriptclient/{pool,circuit,quota,metrics}.go` | 健康探测、池与脚本熔断、两级并发限额和指标 |
| 新增 | `pkg/scriptclient/{config,rpc,pool,quota,circuit}_test.go` | 路由向量、真实 gRPC 测试服务、中断、预算、并发与恢复 |
| 修改 | `pkg/go.mod`、`pkg/go.sum` | 引入上述 MIT 许可的 gobreaker 依赖 |
| 删除 | 无 | — |

### 2.2 与计划的偏差

为允许装配时提前检查配置、在测试中控制时间并建立内存 gRPC 传输，提供了 `Config.Validate`、`WithClock` 和 `WithDialOptions`。脚本引用使用与 `pkg/idgen` 一致的 `github.com/google/uuid`。跨服务协议保持不变。

调用方的装配路径已有上下文时可使用 `NewWithContext`，保留日志与追踪上下文的值。探测循环的生命周期仍由 `Close` 管理。

### 2.3 验证结果

在 `pkg` 下执行以下验证。

- `go test -race -count=20 -shuffle=on -timeout=3m -coverprofile="$TMPDIR/coverage.out" ./scriptclient` 通过，语句覆盖率 96.5%。覆盖真实 gRPC 响应、已发出请求时的连接中断、多副本探测和熔断恢复。
- `GOWORK=off go test -race -count=1 -cover ./scriptclient` 通过，语句覆盖率 96.5%。
- `golangci-lint fmt ./scriptclient`、`golangci-lint run --allow-parallel-runners ./scriptclient` 通过，零告警。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

各调用服务分别负责池配置与生命周期，processor 负责持久化人工干预。跨服务端到端验证随 P2 联调完成。
