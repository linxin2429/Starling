# 0281 P4 OT-3 固定时刻下载签名与限速预约

| 项目 | 内容 |
|---|---|
| 编号 | 0281 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [OT-3](design/ota.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

同一小时内，多个 OTA 副本为同一升级包签发的下载地址应一致，便于 CDN 复用。MQTT 分片下载需依次向连接、租户、副本预约字节数，等待超过上限时不能扣减额度。

### 1.2 范围

- 做：`pkg/oss.PresignGetAt`、`pkg/ratelimit.Local.ReserveN`。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

由 OTA 调用方选择整点和有效期，存储层按指定时刻签发 GET。预约和即时限流共享令牌桶，在锁内检查等待上限，后一级拒绝时调用方可撤销已成功的预约。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | ota、对象存储 |
| API / proto | 不改变已有 RPC |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 无 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

签名有效期或预约取消处理不当会影响下载，按时钟和并发用例验证。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

在 SeaweedFS 验证相同签名时间两次签发的地址相同且可下载，超过 168 小时报错。使用可控时钟验证等待超限、撤销和并发预约。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/oss/presign_at.go`、`pkg/oss/presign_at_test.go`、`pkg/oss/presign_at_integration_test.go` | 指定签名时间，核对签名参数、到期时间及真实下载 |
| 新增 | `pkg/ratelimit/reserve_test.go`、本记录 | 预约边界、分层撤销、桶淘汰、速率调整、并发和时长溢出 |
| 修改 | `pkg/ratelimit/local.go` | 新增 `Local.ReserveN`，与 `AllowN` 共用时钟、桶和等待时间计算 |
| 删除 | 无 | 保留原有公开方法 |

### 2.2 与计划的偏差

没有改变任务范围。复用 [DO-2](0279-p4-device-file-storage.md) 提取的 GET 签名函数，按 UTC 整秒统一计算签名和过期时间。实测先预约再取消会推进令牌桶时钟，导致较早的即时预约无法退还。改为在锁内先读取可用令牌，超时直接返回带 `retry_after_ms` 的 `RATE_LIMITED`。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.55%。
- `go test -race -shuffle=on -count=1 -covermode=atomic -coverprofile=tmp/unit.out ./pkg/ratelimit ./pkg/oss` 通过。两个包的语句覆盖率分别为 99.2% 和 94.3%，`local.go` 与 `PresignGetAt` 均为 100%。
- `go test -race -shuffle=on -count=100 -run '^TestLocal' ./pkg/ratelimit` 通过。恰好等待 2 秒允许预约，超过上限 1 纳秒不占额度，同一撤销函数并发调用只生效一次。
- `go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverprofile=tmp/it.out ./pkg/ratelimit ./pkg/oss` 通过。Testcontainers 启动 Valkey 8.1.11 与 SeaweedFS 4.52，两个客户端按同一整点签出的地址逐字节相同，验证了完整下载和断点续传。
- `golangci-lint run --allow-parallel-runners ./pkg/oss ./pkg/ratelimit` 零告警。

### 2.4 遗留问题与后续事项

OTA 使用方负责按小时设置签名时刻和有效期，按三个桶中最长等待时间调度下载。撤销函数仅在放弃使用时调用，遵循 `x/time/rate` 对后续已预约时隙的保护规则。
