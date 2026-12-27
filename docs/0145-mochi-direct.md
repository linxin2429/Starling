# 0145 按连接投递与来源标识

| 项目 | 内容 |
|---|---|
| 编号 | 0145 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 补丁 9、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

接入层需定向投递至已验证的会话，并在写出前将设备确认与下行 mid 关联。

### 1.2 范围

第三方 MQTT 引擎的源代码、库测试、补丁清单及 `test/spike/mqtt` 原型。不引入新的依赖或服务间契约。

### 1.3 方案要点

为独立连接导出投递方法，在本地钩子传递来源标识，配额不足或写队列满时不得进入延迟发送路径。原型改用该接口，按会话记录回执，去掉节点级串行投递。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 使用本地 MQTT 引擎，协议范围遵循设计第 16.3 节 |
| API / proto 与事件契约 | 不变 |
| 数据库、配置与部署 | 不涉及持久化迁移或部署变更 |

### 1.5 风险与回滚

保证一次投递仅命中目标连接。回退前先回滚调用新接口的接入服务。

### 1.6 验证方式

覆盖 ACL、订阅合并、来源标识、连接关闭、队列满、配额及确认，执行 `make test-third-party` 和 `make ci`。

## 二、实际改动

导出 `Server.PublishToClient` 接收已选定的连接、合并订阅与 PUBLISH。每条连接独立串行入队，报文标识符分配与网络写锁分离。写队列满返回 `ErrPendingClientWritesExceeded`，配额不足返回 `ErrQuotaExceeded`，均不暂存。仅在本地传递 `Packet.SourceID`，在写队列可见之前调用 `OnQosPublish`。原型去掉全节点投递锁，按会话跟踪回执。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0145-mochi-direct.md` | 本记录 |
| 新增 | `third_party/mochi-mqtt/direct_test.go` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `third_party/mochi-mqtt/{README.md,clients.go,server.go}` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `third_party/mochi-mqtt/packets/packets.go` | MQTT 报文处理与验证 |
| 修改 | `test/spike/mqtt/{downlink.go,downlink_test.go,node.go,session.go,uplink.go}` | 接入原型与真实连接验证 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

接入层需要把 Message Expiry 发给设备，并持续等待设备确认。定向接口保留调用方指定的 `Expiry` 值，原型禁用在途清理超时。保留内联客户端，仅用于 0138 的暂存路径回归。

### 2.3 验证结果

- 在 fork 下执行 `GOWORK=off GOTOOLCHAIN=go1.27.5 go test -race -count=10 -run '^TestPublishToClient(Source|Rejected|Concurrent)$' .` 通过。验证定向投递、ACL、No Local、订阅合并、32 个并发投递、配额与写队列拒绝、来源不编码和确认后释放配额。
- 在 test 模块执行 `go test -race -count=5 -run '^Test(Downlink|PacketIDCollision|Direct)' ./spike/mqtt` 通过。两台设备同时取得报文标识符 1 后倒序确认，各回执均与原命令和会话对应。
- `go test -race -count=1 -tags spike -run '^TestSpikeDownlinkReceipts$' ./spike/mqtt` 在当前补丁的真实 NATS 和 Valkey 环境中通过，200 条写入、200 条已确认，无提前回执或配额停滞。
- `GOMAXPROCS=2 make -f Makefile -f tmp/order.mk -j3 ci`（临时文件只补充 `cover-check cover-diff: test` 的执行顺序）通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 100.00%（要求 ≥ 80%，变更语句行 79/79，基线 main）。

### 2.4 遗留问题与后续事项

同一调用栈的入队钩子不可递归向原连接发布。按本地提交约定，未对外推送或提交上游 PR。
