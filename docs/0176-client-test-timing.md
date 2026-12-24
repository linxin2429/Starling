# 0176 稳定客户端超时和脚本分批测试

| 项目 | 内容 |
|---|---|
| 编号 | 0176 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [产品配置客户端](0127-product-client-p2.md)、[脚本调用库](0128-script-client.md) |

## 一、计划

### 1.1 背景与目标

本地高并发执行 CI 时，productclient 的配置查询到达服务端时只剩约 387 ms，固定要求至少剩余 500 ms 的断言失败。scriptclient 的按字节分批测试也因大报文 gRPC 传输耗尽 RPC 预算失败。目标是在原有时限和边界条件下验证客户端行为，消除调度延迟对断言的干扰。

### 1.2 范围

- 调整 `pkg/productclient` 中服务身份和超时测试、`pkg/scriptclient` 中按字节分批测试及二者的测试辅助。
- 保留现有生产实现、超时时限、真实 gRPC 传输覆盖与质量门禁。

### 1.3 方案要点

在调用端核对各方法实际设置的截止时间，同时继续核对服务端接收的身份与截止时间。按字节分批通过进程内的 RPC 测试替身捕获各个真实请求，逐批验证报文大小与数据完整性，保留大响应的传输层验证。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 仅客户端单元测试 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

测试替身可能掩盖传输限制。保留真实 gRPC 用例并独立验证字节边界。若发现断言遗漏，可单独回退这两处测试改动。

### 1.6 验证方式

单核运行两个相关包的竞态检测、乱序重复测试和 lint。提交前统一执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0176-client-test-timing.md` | 计划和验证结果 |
| 修改 | `pkg/productclient/client_test.go` | 在 gRPC 入口记录原始截止时间，按实际调用耗时校验服务端剩余预算 |
| 修改 | `pkg/scriptclient/rpc_test.go` | 用进程内拦截器验证按字节分批，保留其余两个子场景的 bufconn 传输 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按计划完成。产品调用的截止时间应落在「调用开始时刻加配置超时」与「进入 gRPC 时刻加配置超时」之间。服务端仍需收到服务主体与原请求，剩余预算必须为正且不超过配置值，已用预算不得超过整个调用耗时。

脚本客户端继续使用 16 条各 256 KiB 的输入，核对分批结果为 14 条、2 条，保留每批 3.5 MiB 数据上限以及逐项 ID 和内容断言，新增每批 protobuf 编码大小不超过 4 MiB 的检查。超大响应仍走真实 HTTP/2 传输。未更改生产代码和超时时限，未引入依赖。

### 2.3 验证结果

在 `pkg/` 下设置 `GOWORK=off` 和 `GOMAXPROCS=1`。

- `golangci-lint fmt productclient/client_test.go scriptclient/rpc_test.go` 完成。
- `go test -mod=readonly -race -count=20 -shuffle=on -cover -run '^(TestClientCallsAsServiceWithTimeouts|TestBatchBoundaries)$' ./productclient ./scriptclient` 通过，两个用例各重复 20 次。
- `go test -mod=readonly -race -count=1 -shuffle=on -cover ./productclient ./scriptclient` 通过，两个包的语句覆盖率分别为 98.6%、96.5%。
- `golangci-lint run --allow-parallel-runners ./productclient ./scriptclient` 通过，零告警。

在仓库根目录执行 `markdownlint-cli2 --no-globs docs/0176-client-test-timing.md` 和 `git diff --check -- pkg/productclient/client_test.go pkg/scriptclient/rpc_test.go`，均通过。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

真实 RPC 仍受原有时限约束。
