# 0138 保留暂存报文的在途记录

| 项目 | 内容 |
|---|---|
| 编号 | 0138 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 补丁 2、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

发送窗口用尽后暂存的报文首次写出时，上游会删除在途记录，设备确认不再生效。

### 1.2 范围

第三方 MQTT 引擎的源代码、库测试、补丁清单及 `test/spike/mqtt` 原型。不引入新的依赖或服务间契约。

### 1.3 方案要点

原子地取得待发报文与发送配额，首次发送清除暂存标志并保留原报文，直到设备确认再释放配额。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 使用本地 MQTT 引擎，协议范围遵循设计第 16.3 节 |
| API / proto 与事件契约 | 不变 |
| 数据库、配置与部署 | 不涉及持久化迁移或部署变更 |

### 1.5 风险与回滚

注意并发取件与撤回之间的竞态。接入层仍在写入之前按 Receive Maximum 限流，回退前保留预检。

### 1.6 验证方式

测试正常与暂存路径，验证确认顺序、DUP 位、发送窗口与配额恢复，执行 `make test-third-party` 和 `make ci`。

## 二、实际改动

为待发送报文提供一次性的取件与撤回操作。取得发送窗口后清除暂存标志与 DUP 位，首次发送的记录保留至设备确认。发送配额与实时投递使用相同的原子扣减逻辑，未写出的记录不接受确认。原型预检被绕过时仍能安全地撤回尚未写出的报文。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0138-mochi-pending.md` | 本记录 |
| 修改 | `third_party/mochi-mqtt/{README.md,inflight.go,inflight_test.go,server.go,server_test.go}` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `test/spike/mqtt/{downlink.go,downlink_test.go}` | 接入原型与真实连接验证 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

原有的读取路径在持有读锁时再次读锁，恰好有写入等待时可能相互阻塞。改为同一个锁内选取最早待发报文，并为同秒记录增加确定的次序。写失败返回给连接读循环处理。

### 2.3 验证结果

- 在 fork 下执行 `GOWORK=off GOTOOLCHAIN=go1.27.5 go test -race -shuffle=on -count=20 -run '^Test(ClaimOrWithdraw|ClaimPendingPreservesInflight|ServerProcessPacketAndNextImmediate)$' .` 通过，覆盖取件与并发撤回、配额及暂存状态转换。
- 在 test 模块执行 `go test -race -count=5 -run '^Test(DownlinkPendingAcknowledged|DownlinkQuotaRecovers|PacketIDCollision)$' ./spike/mqtt` 通过。Paho 手动确认验证暂存报文首次发送 DUP 为 0，确认前在途记录存在，之后可再次投递。
- `GOMAXPROCS=2 make -f Makefile -f tmp/order.mk -j3 ci`（临时文件只补充 `cover-check cover-diff: test` 的执行顺序） 通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 93.55%（要求 ≥ 80%，变更语句行 29/31，基线 main）。

### 2.4 遗留问题与后续事项

接入层仍须在投递前检查 Receive Maximum。0145 的定向接口会在配额不足时直接拒绝。按本地提交约定，未对外推送或提交上游 PR。
