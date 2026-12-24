# 0135 竞选与续约在途取消

| 项目 | 内容 |
|---|---|
| 编号 | 0135 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/scheduler.md) S0、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

NATS KV 已写入租约、应答尚未到达时取消选举，旧实现丢失最新 revision，租约直到过期都无人工作。scheduler 均衡分片时频繁取消竞争，需在正常换手时立即让出。

### 1.2 范围

本次涉及 pkg/leader 及配套测试。遵循已确定的 P2 范围，跨组件部署验证在联调时执行。

### 1.3 方案要点

竞选与续约使用独立于外部取消、时限为 TTL 的三分之一的请求。取消后不再发起新竞选，已成功的竞选或续约按返回的 revision 删除租约。用可阻塞服务端应答的代理精确控制取消时刻。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | pkg/leader |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 不变 |

### 1.5 风险与回滚

取消时可能多等待一次请求的超时。网络断开后若拿不到最新 revision，仍由 TTL 兜底，避免误删新任期。回滚此提交恢复原取消行为。

### 1.6 验证方式

在途取消、正常退出与现有使用方竞态测试。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0135-leader-cancel.md` | 本记录 |
| 修改 | `pkg/leader/leader.go` | 在途竞选与续约等待结果，在释放前保留最新 revision，处理取消与任期返回同时就绪 |
| 修改 | `pkg/leader/leader_test.go` | 用阻塞应答的 NATS 连接与手动时钟控制两种竞态 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 修复前在 `pkg` 运行 `go test -race -run TestCancelInFlight -count=1 ./leader`，两个分支均复现选举退出后键仍由原实例持有。
- 修复后在 `pkg` 运行 `golangci-lint run --allow-parallel-runners ./leader`，无告警。`go test -race -count=30 -run=TestCancelInFlight ./leader` 连续通过 30 轮。
- 在 `pkg` 运行 `go test -race -count=1 -shuffle=on -cover ./leader`、`go test -race -count=1 -tags integration -cover ./leader` 均通过，覆盖率均为 94.6%。
- 在根目录运行 `go test -race -shuffle=on -count=1 ./services/{iam,product,device,pki}/{conf,server}` 通过，pki 的 server 包无普通单测。
- 独立工作树执行 `make ci` 通过，变更行覆盖率 83.33%。

### 2.4 遗留问题与后续事项

若 NATS 中断导致应答确实丢失，仍需等待 TTL 过期。该情形按故障接管处理。
