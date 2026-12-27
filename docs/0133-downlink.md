# 0133 下行请求与回执

| 项目 | 内容 |
|---|---|
| 编号 | 0133 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/data-plane.md) T2-4、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 T2-4 的验收要求，为 P2 核心数据链路交付下行请求与回执。

### 1.2 范围

本次实现 `pkg/downlink` 的客户端、订阅端与配套测试。command 保留重查会话、重试与指令状态机，connector 负责投递条件和 MQTT 连接写入，processor 负责组装系统应答。

### 1.3 方案要点

复用 `pkg/mq` 发布、请求、应答与订阅。按共享契约第 7.3 节校验消息与回执，区分无响应者与回执超时。按产品 Key 和设备名分配顺序工作协程，广播单独排队，过载立即返回失败。支持排空与取消，记录丢弃计数并续接追踪。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | connector、processor、command，默认请求超时 2 秒，单播与广播分别使用 16 和 4 个工作协程 |
| API / proto 与事件契约 | 复用 `DownlinkMessage`、`DeliveryAck` 与 `iot.down.{node}` |
| 数据库 / 迁移与部署 | 无持久化变更，NATS 账号授权由 T2-17 负责 |

### 1.5 风险与回滚

不把超时或不匹配的回执误判为确定未写出。限制订阅待处理消息与工作队列，关闭时等待已接收请求完成。异常时先停止新下发，排空订阅后回滚调用方和接入节点。

### 1.6 验证方式

进程内 NATS 测试覆盖超时、拒绝、队列满和并发顺序。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0133-downlink.md` | 本记录 |
| 新增 | `pkg/downlink/client.go`、`validate.go` | 投递请求、系统应答与广播，核对消息头、请求方式、目标和回执 |
| 新增 | `pkg/downlink/serve.go`、`dispatch.go` | 节点订阅、工作队列、追踪、回执、丢弃指标、排空和取消 |
| 新增 | `pkg/downlink/client_test.go`、`serve_test.go`、`validate_test.go`、`downlink_integration_test.go` | 进程内 NATS 并发与异常测试、请求模糊测试、容器内跨连接验证 |

无修改或删除的文件，未引入新的第三方依赖。

### 2.2 与计划的偏差

- 工作队列每个暂存 8 条，默认 16 个单播队列、1 个广播队列。每次广播并发等待至多 64 个节点，结果与输入同序。
- 增加 `ErrInvalidAck` 表示结果未知，处理器异常也不会回传确定未写出的 `ERROR`。仅向原请求的 `_INBOX` 应答。
- `ServeOptions` 支持调低待处理上限和注入指标注册器。直接读取 NATS 丢弃数生成 `iot_downlink_dropped_total`，避免按慢消费者通知估算产生漏计。接入节点通过 `OnRejected` 统计进入处理器之前的拒绝次数。

### 2.3 验证结果

在 `pkg` 模块内执行以下检查。

- `golangci-lint run --allow-parallel-runners ./downlink` 无告警。
- `go test -race -count=3 -shuffle=on -cover ./downlink` 通过，覆盖率 98.2%。覆盖无响应者、超时、错误回执、系统应答、同设备顺序、不同设备并发、广播隔离、两种队列饱和、追踪传播和关闭。
- `go test -race -count=1 -tags integration -cover ./downlink` 通过，覆盖率 98.2%。用 testcontainers 启动 NATS，经三个独立连接发送系统应答、指令和广播并验证退订。
- `go test -run='^$' -fuzz='^FuzzRequest$' -fuzztime=60s -parallel=1 ./downlink` 通过，共 180,954 次执行。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

本包覆盖下行传输与队列边界。设备连接校验、订阅匹配和 MQTT 写入由 connector 验证，指令超时后的会话重查与重试由 command 验证。
