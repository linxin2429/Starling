# 0146 可配置关闭系统主题

| 项目 | 内容 |
|---|---|
| 编号 | 0146 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 补丁 10、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

平台用独立指标采集运行状态，MQTT 接入节点需关闭引擎自带的系统主题。

### 1.2 范围

第三方 MQTT 引擎的源代码、库测试、补丁清单及 `test/spike/mqtt` 原型。不引入新的依赖或服务间契约。

### 1.3 方案要点

新增 `DisableSysTopics`，默认值为 `false`，保留原有的启动与定时发布。接入原型将其设为 `true`，移除用于延缓定时发布的超长间隔。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 使用本地 MQTT 引擎，协议范围遵循设计第 16.3 节 |
| API / proto 与事件契约 | 不变 |
| 数据库、配置与部署 | 不涉及持久化迁移或部署变更 |

### 1.5 风险与回滚

仅影响明确设置新选项的调用方，回退前移除调用方配置。

### 1.6 验证方式

对照开启和关闭状态下的启动与周期发布，执行 `make test-third-party` 和 `make ci`。

## 二、实际改动

增加 `Options.DisableSysTopics`。启用后跳过启动发布，不创建系统主题定时器，保留其他清理任务。默认配置仍在启动和每个周期发布。接入原型使用新选项并移除原来的超长间隔。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0146-mochi-sys.md` | 本记录 |
| 修改 | `third_party/mochi-mqtt/{README.md,server.go,server_test.go}` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `test/spike/mqtt/{config.go,config_test.go,node.go}` | 接入原型与真实连接验证 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按计划实施。周期测试注入定时事件，避免依赖系统调度或固定等待。

### 2.3 验证结果

- 在 fork 下执行 `GOWORK=off GOTOOLCHAIN=go1.27.5 go test -race -count=20 -run '^TestDisableSysTopics$' .` 通过。默认启动和周期均可发布，禁用时无系统主题和对应定时器。
- 在 test 模块执行 `go test -race -count=10 -run '^TestNodeDisablesSysTopics$' ./spike/mqtt`，接入原型无系统保留消息。
- `go test -race -count=1 -tags spike -run '^TestSpike(DownlinkReceipts|Takeover|OutageZeroLoss|WithholdPUBACK)$' ./spike/mqtt` 在独立 NATS 和 Valkey 容器中通过。下行路径 200/200 正确回执，两种消息 ID 策略各 1200 条上行在总线故障后去重均为 1200 条，100 次跨节点接管、30 轮并发接入及延迟应答场景符合原型预期。
- 在最终工作树以 `GOWORK=off GOTOOLCHAIN=go1.27.5` 再次运行同一组四项验证，全部通过。按 mid 去重的一轮共落入 1210 条，其中 10 条为重试产生的重复消息，去重后 1200 条齐全。延迟 PUBACK 的实验仍表明 MQTT 5 会话被服务器清除后需要应用层重发。
- `GOMAXPROCS=2 make -f Makefile -f tmp/order.mk -j3 ci`（临时文件只补充 `cover-check cover-diff: test` 的执行顺序）通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 100.00%（要求 ≥ 80%，变更语句行 82/82，基线 main）。

### 2.4 遗留问题与后续事项

以上验证为协议与接入原型回归。三副本基准、全链路容量与互通证据由 P2 专项测试另行跟踪。按本地提交约定，未对外推送或提交上游 PR。
