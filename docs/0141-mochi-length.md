# 0141 校验 MQTT 帧长度

| 项目 | 内容 |
|---|---|
| 编号 | 0141 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) T2-15 补丁 5、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

Remaining Length 编码超过四字节时应按畸形帧处理，避免继续读入后续数据。

### 1.2 范围

第三方 MQTT 引擎的源代码、库测试、补丁清单。不引入新的依赖或服务间契约。

### 1.3 方案要点

按 MQTT 变长整数范围校验帧长度并检验截断和非法延续位。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 使用本地 MQTT 引擎，协议范围遵循设计第 16.3 节 |
| API / proto 与事件契约 | 不变 |
| 数据库、配置与部署 | 不涉及持久化迁移或部署变更 |

### 1.5 风险与回滚

回退将恢复宽松解码。先限制对外接入，再回退版本。

### 1.6 验证方式

覆盖 1 至 4 字节合法边界、5 字节非法帧和截断输入，执行 `make test-third-party` 和 `make ci`。

## 二、实际改动

变长整数最多读取四个字节，第四字节仍有延续位时返回帧长度错误，保留其后的数据。报文上限计入固定头首字节和变长整数字段实际消耗的字节数，接收主体前即核对完整长度。

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0141-mochi-length.md` | 本记录 |
| 修改 | `third_party/mochi-mqtt/{README.md,clients.go,clients_test.go}` | 本地协议引擎、回归测试与补丁清单 |
| 修改 | `third_party/mochi-mqtt/packets/{codec.go,codec_test.go,decode_fuzz_test.go}` | MQTT 报文处理与验证 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

在核对 #565 的同时发现接收上限漏算了长度字段本身。将该项纳入同一长度边界的回归。

### 2.3 验证结果

- 在 fork 下执行 `GOWORK=off GOTOOLCHAIN=go1.27.5 go test -race -count=1 . ./packets` 通过。覆盖 1～4 字节合法边界、非法第五字节、截断、完整报文限制及后续字节保留。
- `go test -run '^$' -fuzz '^FuzzDecodeLength$' -fuzztime=30s -parallel=1 ./packets` 完成 279725 次，通过。
- `GOMAXPROCS=2 make -f Makefile -f tmp/order.mk -j3 ci`（临时文件只补充 `cover-check cover-diff: test` 的执行顺序）通过。静态检查、421 张 Mermaid 图、工作区与 fork 的竞态测试、脚本自测和密钥扫描均通过。变更行覆盖率 93.55%（要求 ≥ 80%，变更语句行 29/31，基线 main）。

### 2.4 遗留问题与后续事项

按本地提交约定，未对外推送或提交上游 PR。后续随上游 #565 的处理状态复核。
