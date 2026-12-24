# 0114 protocol/alink 设备报文编解码（T2-11）

| 项目 | 内容 |
|---|---|
| 编号 | 0114 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [设备协议](protocol/device-protocol-v1.md) 第 4 章、§10.3，[P2 数据面共享契约](design/data-plane.md) §5.9、§16.11 |

## 一、计划

### 1.1 背景与目标

processor 解析上行报文并应答，command 编码下行请求并解析应答，设备 SDK 与模拟器做相反方向的同样工作。报文结构、大小限制与错误码须由同一个包实现，避免两端对同一报文得出不同结论。

### 1.2 范围

- 做：
  - 请求与应答的解析、编码：`id`、`version`、`method`、`params`、`sys.ack`，重复键、嵌套深度与长度上限；
  - 解析脚本输出元素的判定（契约 §5.9）；
  - 时间戳的解析；
  - 设备错误码常量（协议 §4.4）与 errorx reason 的映射（协议 §4.5）。
- 不做：物模型校验（`protocol/tsl`）；`method` 与 Topic 是否一致、时间戳窗口、数据点数量上限（processor）；去重与重发（processor、SDK）。

### 1.3 方案要点

- **单次扫描**：用标准库 `encoding/json/jsontext` 读取一次最外层对象，取出已知字段的原始值；重复键、非法 UTF-8 与语法错误由解码器拒绝。`Params`、`Data` 引用传入的报文，不复制。
- **嵌套深度**先于解码检查，恶意的深层嵌套不进入解码器的递归。
- **出错时仍返回能取得的 `id` 与 `sys.ack`**：协议 §4.7 要求能取得 `id` 时应答 413，`sys.ack=0` 时不发送任何应答。
- **时间戳延后解析**：无法解析的 `ts` 是否使整条报文失败，取决于报文类型与校验模式（协议 §4.6），因此只保留原文，由调用方调用 `Millis`。
- **错误说明不含报文内容**，可以直接写入追踪与日志；应答的 `msg` 由调用方按协议 §4.2 另填英文短句。
- 映射表以 reason 字符串与状态码数值为键，本模块不依赖 `pkg` 与 gRPC。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无，新增包；后续由 processor、command、SDK、simulator 使用 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

没有调用方，回滚为删除包。

### 1.6 验证方式

协议第 4 章示例报文；400、413、6801 判定的表驱动用例；§4.5 两张表逐行对照；三个 fuzz；`make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `protocol/alink/alink.go` | 报文解析与编码、时间戳 |
| 新增 | `protocol/alink/code.go` | 设备错误码与 reason 映射 |
| 新增 | `protocol/alink/alink_test.go`、`encode_test.go`、`fuzz_test.go` | 单元测试与 fuzz |

### 2.2 与计划的偏差

与契约 §16.11 的接口草案相比：

- `ParseRequest` 没有 `limits` 参数：协议 §4.7 的长度与深度上限是固定值，数据点数量由 processor 判定。
- `EncodeRequest`、`EncodeReply` 返回错误：`Params`、`Data` 由调用方传入，可能不是合法 JSON。
- 增加 `ParseDecoded`（脚本输出元素）与 `Timestamp`。
- `ParseReply` 接受空字符串的 `id`，因为协议 §4.2 规定平台无法取得请求 `id` 时这样应答；处理设备应答的一方须拒绝空 `id`。

### 2.3 验证结果

- `go test -race -cover ./alink`：通过，语句覆盖率 98.4%。
- `FuzzParseRequest`、`FuzzParseReply`、`FuzzParseDecoded` 各运行 30 秒，分别执行约 330 万、256 万、176 万次，没有失败输入。
- `make ci` 的全部检查项：通过。

### 2.4 遗留问题与后续事项

编码不检查报文总长度。command 与 processor 编码下行时，须按协议 §4.7 与数据面契约的下行大小上限检查结果。
