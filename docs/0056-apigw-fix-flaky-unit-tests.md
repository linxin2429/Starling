# 0056 apigw：修复两个偶发失败的单测

| 项目 | 内容 |
|---|---|
| 编号 | 0056 |
| 日期 | 2026-12-07 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [0055](0055-product-deploy-observability-e2e.md)（product T7 门禁中发现）；apigw T2（租户状态表重建）、T4（幂等）；[testing](standards/testing.md) |

## 一、计划

### 1.1 背景与目标

product T7（0055）提交前执行 `make test-integration` 时，apigw 的两个单测失败，与 T7 的改动无关：

- `internal/biz` 的 `TestTenantStateRebuilderMergesRequests` 挂起到包超时（10 分钟）。
- `internal/service` 的 `TestIdempotencyOutcomes/截止时间到` 断言 `FromBackend` 为 false，实际为 true。`-race -count=100` 下复现 10 次。

目标是修复这两个测试的竞态，使门禁结果稳定。被测代码的行为不变。

### 1.2 范围

- 做：修改上述两个测试，消除对 goroutine 调度和两端截止时间先后的依赖。
- 不做：修改 apigw 的业务代码（租户状态表重建、幂等探针与处置判定的行为都正确）。

### 1.3 方案要点

1. **重建合并**：测试在后台 goroutine 中调用 `RebuildNow`，然后放行第一次重建、推进 Fake 时钟。如果这个 goroutine 在工作器取走下一次重建之后才调用 `RebuildNow`，请求会落到第三次重建；第三次重建要等最小间隔的定时器，测试不会再推进时钟，于是一直挂起。改为在 `testing/synctest` 的 bubble 中运行测试，启动 goroutine 后调用 `synctest.Wait()`，等它阻塞在重建结果上（即已并入下一次重建）再放行，断言不变。
2. **截止时间**：网关的截止时间通过 `grpc-timeout` 传给后端，两端几乎同时到期。测试后端在 ctx 结束时返回 `DEADLINE_EXCEEDED`，这个 trailer 可能先于本地超时到达，所以 `FromBackend` 取 true 或 false 都合法；`DEADLINE_EXCEEDED` 的处置（`MarkUnknown`）与 `FromBackend` 无关。这个用例改为不比较 `FromBackend`，其余字段与处置照旧断言。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（只改 apigw 的测试） |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

只修改测试，回滚即回退本次提交。

### 1.6 验证方式

- 两个测试各以 `go test -race -count=300` 运行，全部通过。
- 与 0055 一起执行的 `make test-integration`、`make ci` 通过。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `services/apigw/internal/biz/tenant_state_test.go` | `TestTenantStateRebuilderMergesRequests` 改在 `synctest` bubble 中运行，确认 `RebuildNow` 已并入下一次重建后再放行第一次重建 |
| 修改 | `services/apigw/internal/service/idempotency_test.go` | `TestIdempotencyOutcomes` 加用例字段 `anyOrigin`；「截止时间到」不比较 `FromBackend` |
| 新增 | `docs/0056-apigw-fix-flaky-unit-tests.md` | 本记录 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| 修改前：`go test -race -count=100 -run TestIdempotencyOutcomes ./internal/service/` | 10 次失败（均为「截止时间到」的 `FromBackend` 为 true） |
| 修改前：旧版 `TestTenantStateRebuilderMergesRequests` 的副本编译为测试二进制，在 16 个忙循环进程占满 CPU 时以 `-test.count=3000` 运行（副本与二进制用后删除） | 复现挂起：60 秒超时时该用例已运行 59 秒 |
| 修改后：同样的 CPU 负载下以 `-test.count=3000` 运行新版 | 全部通过 |
| 修改后：两个测试各以 `go test -race -count=300` 运行 | 全部通过（重建合并约 1.1 秒；幂等约 92 秒） |
| `gofumpt -l`（两个文件） | 无差异 |
| `make test-integration`、`make ci`（与 0055 一起执行） | 均退出码 0 |

### 2.4 遗留问题与后续事项

无。
