# 0282 P4 IA-02 TOTP 与恢复码

| 项目 | 内容 |
|---|---|
| 编号 | 0282 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [IA-02](design/p4-iam.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

提供可测试的多因素认证基础能力和命中步，供后续防重放使用。

### 1.2 范围

- 做：`pkg/crypto` 的 TOTP 与恢复码，按 [ADR-0063](adr/0063-mfa-and-external-identity.md) 更新 SEC-31、SEC-32 的 TOTP 例外。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

使用 Go 标准库按 [RFC 4226 附录 D](https://www.rfc-editor.org/rfc/rfc4226.html#appendix-D) 与 [RFC 6238 附录 B](https://www.rfc-editor.org/rfc/rfc6238.html#appendix-B) 核对实现。周期为 30 秒，验证码 6 位，容忍前后各一步。每批生成 10 个 80 位随机恢复码，库内只保留带用途前缀的 SHA-256 摘要。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam |
| API / proto | 不改变已有 RPC |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 无 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

时间窗或编码错误会导致误接受，覆盖标准向量和无效输入。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

对照 RFC 4226 附录 D 和 RFC 6238 附录 B 的 SHA-1 向量，检查命中时间步、容差、已用步与恢复码消费。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/crypto/totp.go`、`pkg/crypto/totp_test.go` | 生成 20 字节密钥及绑定用的 Base32 文本，恒定时间比较窗口内的验证码，返回晚于上次已用步的最新命中步 |
| 新增 | `pkg/crypto/recovery.go`、`pkg/crypto/recovery_test.go` | 生成 10 个不同的 16 字符大写 Base32 恢复码。核对时遍历全部摘要，返回去除匹配项后的列表，保留原输入 |
| 新增 | `docs/0282-p4-mfa-primitives.md` | 本次改动记录 |
| 修改 | `pkg/crypto/doc.go`、`docs/standards/security.md` | 补充包说明，限定 SEC-31、SEC-32 中 HMAC-SHA1 的 TOTP 用途 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

无。沿用 `pkg/crypto.RandomBytes` 和 `Equal`，未新增依赖。恢复码摘要的用途前缀固定为 `starling:iam:mfa:recovery:v1` 后接一个零字节，以固定向量约束读写兼容性。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 98.36%。
- `go test -race -count=1 -shuffle=on -covermode=atomic -coverprofile=tmp/crypto.out ./pkg/crypto` 通过，包语句覆盖率 97.3%，新增实现覆盖 49/50 条语句。未覆盖的分支为随机生成的同批恢复码恰好重复时重新抽取。
- RFC 4226 的 10 组截断值和六位验证码、RFC 6238 的 6 组 SHA-1 八位向量及其对应的六位验证码全部通过。命中步、过期与重用、前导零、恢复码消费后失效和非法编码均有断言。
- `go test -run '^$' -fuzz '^FuzzVerifyTOTP$' -fuzztime=30s -parallel=2 ./pkg/crypto` 和同参数的 `FuzzConsumeRecoveryCode` 均通过，分别执行 533685 次、525170 次。
- `go test -race -shuffle=on -count=1 -tags integration ./pkg/crypto` 通过，包含 OpenBao 集成测试。
- `golangci-lint run --allow-parallel-runners ./pkg/crypto` 零告警，`gitleaks dir pkg/crypto --no-banner --redact` 未发现泄漏。
- `./scripts/check-change-record.sh --names`、`npx --yes markdownlint-cli2@0.24.0 docs/0282-p4-mfa-primitives.md docs/standards/security.md` 通过。

### 2.4 遗留问题与后续事项

本次只交付无状态的共享库。IA-04 负责密钥信封加密、挑战和登录事务。事务中仍须在锁内复核绑定版本，条件推进 `last_used_step` 或从最新列表中移除恢复码摘要，确保并发提交仅一次成功。
