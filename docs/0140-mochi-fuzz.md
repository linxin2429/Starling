# 0140 协议报文解码模糊测试

| 项目 | 内容 |
|---|---|
| 编号 | 0140 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 补丁 4、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

协议解码器处理公网输入，需在每次合入时覆盖正常与异常帧。

### 1.2 范围

第三方 MQTT 引擎的 packets 模糊测试、订阅选项边界检查与补丁清单。不引入新的依赖或服务间契约。

### 1.3 方案要点

以已有报文向量和边界输入构造模糊测试种子，覆盖固定头、控制报文与属性解码。统一两版 SUBSCRIBE 对截断选项的检查。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 使用本地 MQTT 引擎，协议范围遵循设计第 16.3 节 |
| API / proto 与事件契约 | 不变 |
| 数据库、配置与部署 | 不涉及持久化迁移或部署变更 |

### 1.5 风险与回滚

限制单个测试输入的内存占用。回退本次补丁会失去订阅选项缺失时的显式错误，需同步恢复等效的边界检查。

### 1.6 验证方式

运行全部种子与定时模糊测试，执行 `make test-third-party` 和 `make ci`。

## 二、实际改动

在 packets 中增加变长整数、完整控制报文和属性解码的三个 Go 模糊测试目标。以库自带的协议向量及边界帧为种子，覆盖 MQTT 3.1.1、MQTT 5 和全部 15 类控制报文。统一 SUBSCRIBE 选项字节的边界处理，缺失时返回解码错误。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0140-mochi-fuzz.md` | 本记录 |
| 新增 | `third_party/mochi-mqtt/packets/decode_fuzz_test.go` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `third_party/mochi-mqtt/{README.md,packets/packets.go}` | 本地协议引擎、回归测试与补丁清单 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按计划实施。单个输入限制在 64 KiB 内，避免常规协议测试因过大的输入消耗过多资源。

### 2.3 验证结果

- 在 fork 下执行 `GOWORK=off GOTOOLCHAIN=go1.27.5 go test -race -count=1 ./packets` 通过，所有种子纳入常规竞态测试。
- 分别执行 `go test -run '^$' -fuzz '^FuzzDecodeLength$' -fuzztime=30s -parallel=1 ./packets` 及同参数下的 `FuzzPacketDecode`、`FuzzPropertiesDecode`。三个目标分别完成 325715、335713 和 333385 次，均通过。
- `GOMAXPROCS=2 make -f Makefile -f tmp/order.mk -j3 ci`（临时文件只补充 `cover-check cover-diff: test` 的执行顺序）通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 93.55%（要求 ≥ 80%，变更语句行 29/31，基线 main）。

### 2.4 遗留问题与后续事项

变长整数第四字节的异常延续位和完整报文长度限制在 0141 单独跟踪。按本地提交约定，未对外推送或提交上游 PR。
