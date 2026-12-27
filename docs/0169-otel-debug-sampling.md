# 0169 设备上行调试采样

| 项目 | 内容 |
|---|---|
| 编号 | 0169 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [connector 设计](design/connector.md) §15、[可观测性规范](standards/observability.md) §3、[接入服务](0155-p2-connector.md) |

## 一、计划

### 1.1 背景与目标

设备上行按 1% 抽样，服务端识别到当前产品已启用调试时需要完整保留该消息的追踪。采样资格由可信代码确认，设备传入的追踪头不能改变决定。

### 1.2 范围

- 为 `pkg/otelx` 提供设备上行根 span 的采样入口，覆盖普通、调试和携带外部父上下文的场景。
- connector 的调用、产品配置读取和消息头注入由 0155 负责。其他服务原有的采样策略保持兼容。

### 1.3 方案要点

把调试资格绑定到进程内私有上下文标识。为设备消息显式建立独立根 span，对可信调试标识强制采样，普通消息使用 1% 比例。沿用内部子 span 的父级采样传播。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 与共享链路追踪库 |
| API / proto | 仅增加 Go 辅助接口 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 沿用已有 traceparent |
| 配置 / 部署 | 沿用现有 OTel 配置 |

### 1.5 风险与回滚

外部伪造采样标记会放大追踪流量，错误继承还可能影响其他业务。用不可信父上下文、普通与调试子链路分别验证。回滚时先撤出调用方，再恢复原采样器。

### 1.6 验证方式

执行 `pkg/otelx` 定向竞态单测、覆盖率与 lint，验证调试决策不由请求头、baggage、span 属性或任意远程父上下文控制。提交前由主代理执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0169-otel-debug-sampling.md` | 本记录 |
| 新增 | `pkg/otelx/device.go`、`pkg/otelx/device_test.go` | 设备消息入口、采样器及隔离测试 |
| 修改 | `pkg/otelx/otelx.go` | 在 ParentBased 的根采样器中接入可信调试判断 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

将标识设置与启动 span 合为 `otelx.StartDeviceMessage`，缩小标识的作用范围。入口清除父 span 上下文和 baggage，即使禁用追踪、使用会保留父上下文的 noop.Tracer，也不会透传伪造的设备追踪头。调试标识只用于本次根请求，随后创建的独立追踪仍按配置采样。仅使用已有的 OpenTelemetry 依赖。

### 2.3 验证结果

- `cd pkg` 后执行 `go test -race -count=1 -shuffle=on -coverprofile="$TMPDIR/otelx.cover" ./otelx` 通过。覆盖率 95.1%，`go tool cover -func="$TMPDIR/otelx.cover"` 显示新增函数均为 100%。
- `golangci-lint run --allow-parallel-runners ./otelx` 通过，零告警。验证普通 RPC 父级继承、设备消息外来父级与 baggage 隔离、调试根强制采样、本地与异步子链路继承、后续新根按原比例采样以及追踪关闭时的传播行为。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

调用方在 0155 接入时仅传已核验的产品调试状态，默认比例来自 connector 的 `app.telemetry.sample_ratio`。此处只改变 SDK 头部采样，Collector 仍按规范执行尾部采样。
