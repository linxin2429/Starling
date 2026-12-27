# 0137 隔离双向报文标识符

| 项目 | 内容 |
|---|---|
| 编号 | 0137 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 补丁 1、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

设备上报与服务端下发共用一张在途表，两个方向恰好同号时会提前产生回执并耗尽下行配额。

### 1.2 范围

第三方 MQTT 引擎的源代码、库测试、补丁清单及 `test/spike/mqtt` 原型。不引入新的依赖或服务间契约。

### 1.3 方案要点

在内存中分离入站和出站的在途表，分别归还配额。禁用过期时，入站 QoS2 不提前回收。通过本地确认方向标志区分上下行完成回调，原型只统计碰撞。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 使用本地 MQTT 引擎，协议范围遵循设计第 16.3 节 |
| API / proto 与事件契约 | 不变 |
| 数据库、配置与部署 | 不涉及持久化迁移或部署变更 |

### 1.5 风险与回滚

关注同号报文提前回执、重复确认和配额泄漏。回退时连同原型的钩子规避一起恢复，禁止生产使用未修复版本。

### 1.6 验证方式

同号的 PUBLISH、PUBACK、PUBREL 与订阅处理，断开清理和恢复，Paho 先应答后确认，执行 `make test-third-party` 和 `make ci`。

## 二、实际改动

拆分连接状态中的入站、出站在途表，分别处理 QoS 确认、订阅冲突、配额、清理和会话恢复。用仅限进程内的 `InboundPublish` 区分同号确认。移除原型碰撞规避逻辑，保留观测计数，并将原先用于复现缺陷的断言替换为设备确认前无回执、确认后配额可复用。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0137-mochi-packet-ids.md` | 本记录 |
| 新增 | `third_party/mochi-mqtt/packet_ids_test.go` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `third_party/mochi-mqtt/{README.md,clients.go,packets/packets.go,server.go,server_test.go}` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `test/spike/mqtt/{config.go,doc.go,downlink.go,downlink_spike_test.go,downlink_test.go,hook.go,node.go,session.go}` | 接入原型与真实连接验证 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

检查待确认的入站 QoS2 时发现，最大过期时间为零仍会把当前秒写成过期时间。同步修正此路径，等待设备发出 PUBREL，避免尚未完成即被清理。

### 2.3 验证结果

- 在 fork 下执行 `GOWORK=off GOTOOLCHAIN=go1.27.5 go test -race -count=10 -run '^Test(BidirectionalPacketIDs|InboundAckExpiry)$' .`，两个确认顺序及零过期回归均通过。
- 在 test 模块执行 `go test -race -count=5 -run '^TestPacketIDCollision$' ./spike/mqtt`，Paho 的 QoS1、QoS2 上行与同号下行均通过。
- 在 test 模块执行 `go test -race -count=1 -tags spike -run '^TestSpikeDownlinkReceipts$' ./spike/mqtt`，真实 NATS 和 Valkey 下 200 次同号，回执 200/200，无提前回执或配额停滞。
- `make ci` 通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 100.00%（要求 ≥ 80%，变更语句行 28/28，基线 main）。

### 2.4 遗留问题与后续事项

暂存报文首次写出后的在途保留另见 0138。按本地提交约定，未对外推送或提交上游 PR。
