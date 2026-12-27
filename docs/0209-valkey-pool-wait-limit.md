# 0209 限制等待 Valkey 连接的时间，避免过载时反复重建连接

| 项目 | 内容 |
|---|---|
| 编号 | 0209 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [connector 设计](design/connector.md) 第 11、12 节，[P2 阶段验收](0184-p2-acceptance.md) 步骤 6 |

## 一、计划

### 1.1 背景与目标

`p2-reconnect-storm`（`p2-reconnect-storm-01a2b0060b2a74d1a7b80477cc420e21`）中，10 万台设备在 60 秒内断开并各自在 8 秒后重连，只有约 1.3 万台重连成功。按秒采样的结果：

| 时段 | 现象 |
|---|---|
| 开始重连前 | 整机约 12 核在用，独立探测的 Valkey 往返中位 0.1～0.5 ms |
| 开始重连后 2 秒内 | 整机 16 核用满，Valkey 往返中位升到 3～6 ms，最大 57 ms，没有达到 250 ms |
| 之后 | 接入节点访问 Valkey 大量超时；15 秒内 Valkey 收到约 2.5 万条新连接；接入节点 41% 的 CPU 用于新建连接 |

超时发生在接入节点的连接池：

1. 每个节点 40 条连接，往返时间升高后不够用，命令开始排队。
2. `cache.WithContextTimeout` 使排队与网络读写共用一个 250 ms 的 context。连接池自身的等待上限为 `read_timeout + 1s`，不起作用。
3. 队列接近 250 ms 时，每条命令取到连接后只剩几毫秒，发出后立即超时。go-redis 关闭超时的连接并重新建立。
4. 建连消耗 CPU，往返时间继续升高。请求量回落之前不会恢复。

最小实验（往返固定 10 ms 的模拟服务端，40 条连接，总时限 250 ms，持续 10 秒）：

| 请求量 | 等待上限 | 连接数 | 成功 | 失败 | 新建连接 |
|---:|---|---:|---:|---:|---:|
| 4200 次/秒 | 1.25 s | 40 | 605 次/秒 | 3594 次/秒 | 35,947 |
| 4200 次/秒 | 100 ms | 40 | 3661 次/秒 | 538 次/秒 | 40 |
| 4200 次/秒 | 100 ms | 160 | 4200 次/秒 | 0 | 127 |
| 6000 次/秒 | 1.25 s | 40 | 155 次/秒 | 5845 次/秒 | 53,815 |
| 6000 次/秒 | 100 ms | 40 | 3671 次/秒 | 2329 次/秒 | 40 |

请求量只超出容量 5% 时，处理能力就损失 83%。限制等待时间后，过载只拒绝超出的部分。

目标：过载时保持连接池的处理能力，不重建连接；接入节点的连接数能承受重连尖峰。

### 1.2 范围

- 做：`pkg/cache` 在使用 `WithContextTimeout` 时给出合适的默认等待上限；scheduler 去掉与总时限相等的等待上限；connector 设定连接数并校验等待上限。
- 不做：修改各服务的 Valkey 操作时限与失败处理；降低重连尖峰的整机 CPU 用量（另行处理）。

### 1.3 方案要点

- **等待上限**：使用 `WithContextTimeout` 且未显式配置 `pool_timeout` 时，取 `read_timeout` 的 40%。等不到连接的命令返回 `ErrPoolTimeout`，不占用连接；取到连接的命令至少有 60% 的时限用于读写。
- **影响的服务**：connector（100 ms）、command（80 ms）、processor（200 ms）、scheduler（20 ms）、data（1.2 s）。iam 与 apigw 没有使用该选项，读写时限与排队无关，不受影响。
- **connector 连接数**：每节点 160 条。重连尖峰时每节点约 425 台/秒上下线，每台约 9 条命令，连同对账约 4850 条/秒；160 条连接可以承受 33 ms 的往返。4 个节点共 640 条，低于 Valkey 默认的 10,000 条上限。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector、command、processor、scheduler、data 在 Valkey 过载时更早返回失败，失败后的处理不变 |
| 配置 | `cache.pool_timeout` 的默认值；connector 的 `cache.pool_size` 默认 160，`cache.pool_timeout` 不得超过 `registry.op_timeout` 的一半 |
| API / 数据库 / 事件契约 / 部署 | 无 |

### 1.5 风险与回滚

Valkey 短暂停顿超过等待上限时，原来能等到连接的命令会失败；调用方已有重试或降级处理。可用 `cache.pool_timeout` 单独调整，回滚本提交即可恢复。

### 1.6 验证方式

- 单元测试：唯一的连接被占用时，等待的命令在上限到达后失败，连接不重建，之后仍可使用。
- `make ci`；受影响服务的集成测试；重跑 `p2-reconnect-storm`。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `pkg/cache/valkey.go`：使用 `WithContextTimeout` 且未配置 `pool_timeout` 时，等待上限取 `read_timeout` 的 40%。`valkey_test.go` 新增 `TestContextTimeoutPoolWait`。
- `services/scheduler/conf/conf.go`：去掉与总时限相等的等待上限。
- `services/connector/conf/conf.go`、`validate.go`、`conf_test.go`：连接数默认 160；校验 `cache.pool_timeout` 不超过 `registry.op_timeout` 的一半。
- `docs/design/connector.md` 第 11、12 节：连接数与等待上限的取值和依据。
- `apps/iotctl/go.sum`、`services/apigw/go.sum`、`services/scheduler/go.sum`：`pkg/cache` 的测试使用 miniredis，由 `make tidy` 更新。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `TestContextTimeoutPoolWait` 在修复前失败，修复后以 `-race -count=3` 通过。
- 最小实验的结果见 §1.1。
- `make ci` 通过；`pkg`、scheduler、command、connector、data 的集成测试（`-race`）全部通过。
- 重跑 `p2-reconnect-storm`（`p2-reconnect-storm-01a2b033d1d97ec4b69a2bce1cb41689`，同时带有 [0210](0210-batch-device-status.md)）：断开后的重连持续约 1400 台/秒，60 秒内约 7.3 万台重连成功，修改前约 1.3 万台；风暴的 60 秒内 Valkey 新建约 2000 条连接，修改前 15 秒内约 2.5 万条。该场景因其他原因仍未通过，见 [P2 阶段验收](0184-p2-acceptance.md)。

### 2.4 遗留问题与后续事项

无。
