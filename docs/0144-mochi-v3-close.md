# 0144 按 MQTT 3.1.1 规则关闭连接

| 项目 | 内容 |
|---|---|
| 编号 | 0144 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 补丁 8、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

MQTT 3.1.1 只允许客户端发送 DISCONNECT，引擎必须在服务端发起断开时直接关闭连接。

### 1.2 范围

第三方 MQTT 引擎的源代码、库测试、补丁清单。不引入新的依赖或服务间契约。

### 1.3 方案要点

按协议版本选择是否写出 DISCONNECT，并将原错误作为关闭原因。针对首次门禁暴露的上游主题别名用例，在关闭连接前按测试向量收齐两帧，排除异步写出与定时关连接的竞争。同时排查同一文件中提前关闭测试管道的用例，改用写队列排空作为同步条件。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 使用本地 MQTT 引擎，协议范围遵循设计第 16.3 节 |
| API / proto 与事件契约 | 不变 |
| 数据库、配置与部署 | 不涉及持久化迁移或部署变更 |

### 1.5 风险与回滚

回退将恢复旧版本错误报文。须先切断旧客户端入口。

### 1.6 验证方式

核对两个协议版本的最终字节和关闭原因，执行 `make test-third-party` 和 `make ci`。

## 二、实际改动

依据会话协议版本处理服务端主动断开。MQTT 3.1.1 直接关闭连接并保留原始原因，MQTT 5 继续发送 DISCONNECT。回归覆盖接收窗口耗尽、发布 ACL 拒绝、接管及正常断开。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0144-mochi-v3-close.md` | 本记录 |
| 修改 | `third_party/mochi-mqtt/{README.md,disconnect_test.go,server.go,server_test.go}` | 本地协议引擎、回归测试与补丁清单 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

核对上游 ACL 测试时发现 MQTT 5 QoS1 分支误用了 QoS2 的 PUBREC 样本编号，更正为 PUBACK 样本，使原有核对实际执行。首次 `make ci` 中，上游主题别名测试固定等待 1 毫秒后关闭管道，第二帧尚未写完，且期望值从实测数据复制。改用两条独立协议样本逐帧核对，收齐后关闭。同一文件中其他异步写出用例等待写队列排空后再关闭，过期时间断言使用收发时间界限，避免跨秒误判。

### 2.3 验证结果

- 在 fork 下执行 `GOWORK=off GOTOOLCHAIN=go1.27.5 go test -race -count=10 -run '^Test(DisconnectProtocolVersion|ServerProcessPublishACLCheckDeny|EstablishConnectionInheritExistingClean|ServerRecievePacketDisconnectClient)$' .` 通过。服务器接收窗口耗尽时 MQTT 3.1.1 无服务端断开字节，MQTT 5 收到 0x93，两者保留相同的错误原因。
- 在相同环境下以 `go test -race -count=100` 分别执行 `TestPublishToClientServerTopicAlias` 与 `TestEstablishConnectionInheritExisting`，各 100 次通过。相关发布、订阅、遗嘱和 QoS2 发送用例 `-race -count=20` 通过，`go test -race -shuffle=on -count=5 -timeout=180s .` 通过。
- `GOMAXPROCS=2 make -f Makefile -f tmp/order.mk -j3 ci`（临时文件只补充 `cover-check cover-diff: test` 的执行顺序）通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 93.55%（要求 ≥ 80%，变更语句行 29/31，基线 main）。

### 2.4 遗留问题与后续事项

按本地提交约定，未对外推送或提交上游 PR。
