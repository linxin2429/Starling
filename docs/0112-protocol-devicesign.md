# 0112 protocol/devicesign 设备签名与口令（T2-13）

| 项目 | 内容 |
|---|---|
| 编号 | 0112 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [设备协议](protocol/device-protocol-v1.md) §2.4～§2.6、§2.9，[P2 数据面共享契约](design/data-plane.md) §16.13，[安全规范](standards/security.md) SEC-33 |

## 一、计划

### 1.1 背景与目标

connector、设备 SDK 与模拟器都需要一机一密口令的生成、解析与校验。放在 `protocol` 模块实现一份，避免两端规则不一致。

### 1.2 范围

- 做：
  - 一机一密签名与口令的生成、解析、常量时间校验，`et` 窗口判定；
  - 动态注册签名与口令、PSK 派生的纯函数，使协议 §2.5 的五个测试向量由同一个包覆盖；
  - 协议 §2.4 写明口令的长度上限与重复键的处理。
- 不做：动态注册与 DTLS-PSK 的接入流程（P4、P6）；准入限速与设备状态检查（connector）。

### 1.3 方案要点

- 解析与校验分开：`Parse` 只检查格式，`CheckExpiry` 判定窗口，`Verify` 比较签名。connector 可以在取得密钥之前先拒绝格式错误与过期的口令。
- 待签名串使用口令中 `et` 的原文，与协议「逐字相同」一致；`et` 只接受十进制数字。
- 已知键重复时拒绝，避免两端取到不同的值；未知键忽略，便于扩展。口令超过 1024 字节直接拒绝。
- 一机一密口令与注册口令不能互相代替：`Verify` 拒绝 `a=register`，`VerifyRegister` 只接受它。
- 密钥为空时一律校验失败，防止缺失的密钥被当作合法密钥。
- 解析结果格式化输出时不含签名：签名在 `et` 之前等同凭据。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无，新增包；后续由 connector、SDK、simulator 使用 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

没有调用方，回滚为删除包。协议补充的两条规则在平台首次实现之前加入，没有已接入的设备受影响。

### 1.6 验证方式

协议 §2.5 的 TV-1～TV-5 与口令示例逐字节一致；格式错误、窗口边界、篡改与空密钥的表驱动用例；解析与往返两个 fuzz；`make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `protocol/devicesign/devicesign.go` | 签名、口令、窗口判定与 PSK 派生 |
| 新增 | `protocol/devicesign/devicesign_test.go`、`fuzz_test.go` | 协议向量、边界与 fuzz |
| 修改 | `docs/protocol/device-protocol-v1.md` | §2.4 补充长度上限与重复键规则，附录 A、B |

### 2.2 与计划的偏差

契约 §16.13 的接口草案为 `Sign`、`Parse`、`Verify`、`CheckExpiry`。实现保持这四个签名，另增加 `NewPassword`（生成完整口令），以及动态注册与 PSK 的 `SignRegister`、`NewRegisterPassword`、`VerifyRegister`、`DerivePSK`，后者是验收要求的 TV-4、TV-5 所需。

### 2.3 验证结果

- `go test -race -cover ./devicesign`：通过，语句覆盖率 100%。
- `FuzzParse`、`FuzzRoundTrip` 各运行 10 秒：没有失败输入。
- `make ci` 的全部检查项：通过。

### 2.4 遗留问题与后续事项

无。
