# 0189 压测准备等待网关得知新租户

| 项目 | 内容 |
|---|---|
| 编号 | 0189 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [P2 阶段验收](0184-p2-acceptance.md) 步骤 4、[apigw 设计](design/apigw.md) 第 5.4 节、[压测手册](ops/load-test.md) |

## 一、计划

### 1.1 背景与目标

2026-12-25 21:11 首次执行 `make load SCENARIO=p2-baseline-10k`，准备阶段在创建第二个租户的角色时得到 `HTTP 503 (UNAVAILABLE)`，压测未开始。

网关得知新租户有两条途径：消费 `dom.iam.tenant.created`，或在请求遇到未知租户时回源重建状态表。两次重建至少间隔 5 秒（`rebuild_min_interval`），请求最多等待 1 秒（`unknown_wait`）。第一个租户触发了重建，请求用时 15 毫秒。0.2 秒后的第二个租户受间隔限制，只能等待事件。同一时段观测到的一次事件生效延迟为 0.80 秒，请求在 1001 毫秒时返回 503。

该响应符合网关设计：事件通常在 5 秒内生效，此前返回可重试的 503。准备流程只重试 429，没有处理这种情况。目标是让准备流程按网关约定等待，多租户场景不再因此中断。

### 1.2 范围

- 做：在创建角色、应用前，用读请求确认网关已得知该租户。
- 不做：不调整网关的等待时长、重建间隔和事件转发间隔。

### 1.3 方案要点

- 取得令牌后请求 `GET /api/v1/account`，得到 503 时每 2 秒重试，最多 15 秒。其他错误立即返回。
- 只重试读请求。创建角色和应用的请求仍只发送一次，避免结果不明时重复创建。
- 与认证限流的重试共用同一个循环。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务、API、数据库、事件契约 | 无 |
| 配置 / 部署 | 无 |
| 测试工具 | 压测准备流程每个新租户多一次读请求 |

### 1.5 风险与回滚

只影响压测开始前的准备，不改变负载和判据。回滚本提交即可。

### 1.6 验证方式

- 单元测试覆盖租户延迟出现、始终未出现、其他错误立即返回，并断言角色创建次数。
- 重新执行 `make load SCENARIO=p2-baseline-10k`，准备阶段通过。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0189-load-await-tenant.md` | 本记录 |
| 修改 | `test/load/pipeline/gateway.go` | 新增 `awaitTenant`，与 `auth` 共用 `retryStatus` |
| 修改 | `test/load/pipeline/accounts.go` | `finishAccount` 在创建角色前调用 `awaitTenant` |
| 修改 | `test/load/pipeline/gateway_test.go` | 新增 `TestAwaitTenant` |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

在 `test` 目录以 `GOWORK=off` 执行：

| 命令 | 结果 |
|---|---|
| `go test -race -shuffle=on -count=20 -run 'Test(AwaitTenant\|LoginBudget)$' ./load/pipeline` | 通过 |
| `go test -race -shuffle=on -count=1 ./load/pipeline` | 通过 |
| `golangci-lint run --build-tags=integration,e2e ./load/pipeline` | 0 问题 |

`make load SCENARIO=p2-baseline-10k`（运行 `p2-baseline-10k-01a2ad5734c071efbcbe7b47cfa63393`）准备阶段通过，`status` 为 `pass`。该次复用首次中断时留下的两个租户，全新租户的等待由单元测试覆盖，并在后续多租户场景中继续验证。

### 2.4 遗留问题与后续事项

无。
