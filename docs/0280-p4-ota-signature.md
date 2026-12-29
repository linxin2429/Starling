# 0280 P4 OT-2 固件签名输入与协议验签

| 项目 | 内容 |
|---|---|
| 编号 | 0280 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [OT-2](design/ota.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

平台签名必须同时绑定产品、模块、目标版本、差分源版本、大小与文件摘要，设备据此确认下载到的是为本产品和版本登记的固件。签名格式按 [ADR-0062](adr/0062-ota-ownership-and-signing.md) 固定。

### 1.2 范围

- 做：提供 `protocol/ota` 的签名输入、验签与升级参数限制，补充[设备协议](protocol/device-protocol-v1.md)第 8 章。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

平台和设备共用七行签名输入，整包保留空的源版本行，版本按原文字节参与签名。设备使用本机产品标识、实际文件大小与摘要，按密钥 ID 从内置公钥中选择。用整包、差分包向量及逐行修改的反例检查兼容性。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | ota、设备端 |
| API / proto | 不改变已有 RPC |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 无 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

编码差异会导致验签失败，使用固定向量和边界反例。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

向量与 fuzz 通过，协议文本与向量一致。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `protocol/ota/{params,signature}.go` | 解析和校验升级通知与查询参数，生成七行签名输入，核对本地文件大小与 SHA-256，按公钥 ID 验证 Ed25519 签名。MD5 包仅允许无签名形式，验签返回 `ErrUnsigned` |
| 新增 | `protocol/ota/{params,signature,fuzz}_test.go`、本记录 | 从协议读取示例，对照两组签名向量，覆盖参数边界、换任务重试、跨产品与跨版本拒绝、格式化脱敏及模糊测试 |
| 新增 | `test/interop/ota_contract_test.go` | 读取 JB-1 与 OT-1 的双向样例，核对 Alink 升级通知、下载到期时间、设备侧参数和公钥验签，以及任务、执行、尝试编号与回报时序 |
| 修改 | `protocol/doc.go`、`protocol/alink/alink.go`、`protocol/dsl/version{,_test}.go` | 更新包索引，复用 Alink 嵌套深度计算与 DSL 版本串语法，保留现有版本序 |
| 修改 | `docs/protocol/device-protocol-v1.md`、`docs/standards/security.md` | 补充第 8 章字段规则与签名范围，第 14.6 节同步事件定义状况，SEC-32 明确 MD5 包没有平台签名 |
| 删除 | 无 | 保留既有报文格式 |

### 2.2 与计划的偏差

- 复用 DO-1 的 `protocol/chunk` 分片边界和文件标识长度。只依赖标准库与 `protocol` 内的包。
- 将 OT-16 计划中的 SEC-32 说明提前至本次修改。旧说明假定 MD5 包有平台签名，与 ADR-0062 和验签行为冲突。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，累计变更行覆盖率 99.66%。首次运行时网关重建用例超时，原因见 [0291](0291-isolate-gateway-rebuild-test.md)。
- `go test -race -count=1 -shuffle=on -coverprofile=tmp/verified.out ./protocol/ota ./protocol/alink ./protocol/dsl` 通过，语句覆盖率依次为 100%、98.4%、100%。与 DO-1 的协议代码合并至临时副本后，在 `protocol` 内执行 `GOWORK=off go test -race -count=1 -shuffle=on -cover ./...`，全部通过。
- `go test -run='^$' -fuzz='^FuzzParseParams$' -parallel=1 -fuzztime=5m ./protocol/ota` 通过，共 3,310,071 次。`FuzzSigningInput` 以 `-parallel=2 -fuzztime=60s` 运行 1,352,220 次通过。另以 `go test -race -count=10 -shuffle=on ./protocol/ota` 复验通过。
- 在合并 DO-1、JB-1、OT-1、OT-2 的临时工作副本执行 `go test -race -count=1 -shuffle=on ./test/interop` 与 `golangci-lint run --allow-parallel-runners ./test/interop`。跨模块升级样例验证通过，静态检查零告警。
- OpenSSL 3.6.2 的 `openssl pkeyutl -verify -pubin -keyform DER -rawin` 复核整包 110 字节与差分包 115 字节的签名输入，正确签名均通过，交换后均失败。`openssl dgst -md5` 核对兼容摘要与设计向量相同。
- `golangci-lint run --allow-parallel-runners ./protocol/ota ./protocol/alink ./protocol/dsl ./protocol`、`gitleaks dir protocol/ota --no-banner --redact`、`npx --yes markdownlint-cli2@0.24.0` 与 `git diff --check` 通过。

### 2.4 遗留问题与后续事项

本项未开启升级派发。OT-4、OT-5 负责服务端私钥装载、签名与轮换。OT-12 接入 SDK 时须在写入前再次核对差分源版本，旧设备无签名模式须显式启用。
