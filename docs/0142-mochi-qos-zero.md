# 0142 修正接收窗口对零级消息的限制

| 项目 | 内容 |
|---|---|
| 编号 | 0142 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 补丁 6、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

Receive Maximum 限制 QoS1 和 QoS2，在途窗口为零时仍须放行 QoS0。

### 1.2 范围

第三方 MQTT 引擎的源代码、库测试、补丁清单。不引入新的依赖或服务间契约。

### 1.3 方案要点

将接收窗口判定限定在需要确认的上行，保留原错误码和其他校验。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 使用本地 MQTT 引擎，协议范围遵循设计第 16.3 节 |
| API / proto 与事件契约 | 不变 |
| 数据库、配置与部署 | 不涉及持久化迁移或部署变更 |

### 1.5 风险与回滚

错误放宽可能允许超出窗口。按需回退到原引擎并停止新连接。

### 1.6 验证方式

覆盖剩余名额为零时的三级发布及原有配额消耗，执行 `make test-third-party` 和 `make ci`。

## 二、实际改动

按 MQTT 5 Receive Maximum 的适用范围，只对 QoS1 和 QoS2 上行检查可用名额。测试用一条等待 PUBREL 的 QoS2 占满窗口，确认接着到达的 QoS0 被正常处理且原在途记录不受影响。另两个需确认的级别保留原拒绝行为。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0142-mochi-qos-zero.md` | 本记录 |
| 修改 | `third_party/mochi-mqtt/{README.md,server.go,server_test.go}` | 本地协议引擎、回归测试与补丁清单 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按计划实施。未改变授权、在途数量或配额归还规则。

### 2.3 验证结果

- 在 fork 下执行 `GOWORK=off GOTOOLCHAIN=go1.27.5 go test -race -count=5 -run '^Test(PublishAtReceiveMaximum|ServerProcessPacketPublishMaximumReceive)$' .`，覆盖剩余名额为零时的 QoS0、QoS1 与 QoS2，均通过。
- `GOMAXPROCS=2 make -f Makefile -f tmp/order.mk -j3 ci`（临时文件只补充 `cover-check cover-diff: test` 的执行顺序）通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 93.55%（要求 ≥ 80%，变更语句行 29/31，基线 main）。

### 2.4 遗留问题与后续事项

按本地提交约定，未对外推送或提交上游 PR。后续随上游 #568、#573 复核。
