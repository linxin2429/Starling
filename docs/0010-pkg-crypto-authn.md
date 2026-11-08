# 0010 安全基础库（一）：pkg/crypto 与 pkg/authn

| 项目 | 内容 |
|---|---|
| 编号 | 0010 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | 设计文档 §4、§5.10、§5.11；[安全编码规范](standards/security.md) SEC-20～SEC-23、SEC-30～SEC-33、SEC-40～SEC-42、SEC-50；[错误码规范](standards/error-codes.md)；0003（`grpcx.TokenVerifier` / `grpcx.TokenSource` 接口）；0004 §3.5.1「E 安全基础库」 |

## 一、计划

### 1.1 背景与目标

0003 在 `pkg/grpcx` 中定义了 `TokenVerifier` 与 `TokenSource` 两个接口，但没有实现；AGENTS.md §8 要求敏感字段经 `pkg/crypto` 信封加密后落库，SEC-40～SEC-42 要求用户令牌使用 EdDSA JWT、AK/SK 使用 HMAC-SHA256 签名并防重放。P1 的 iam、apigw、device 等服务都依赖这些能力。本次按 0004 §3.5.1「E 安全基础库」中 **pkg/crypto 与 pkg/authn** 两部分的规格交付：

1. `pkg/crypto`：本地 KEK 密钥环、KMS 抽象（本地实现 + OpenBao / Vault Transit 实现）、按租户 DEK 的信封加密、argon2id 口令哈希、HMAC、安全随机数与常量时间比较。
2. `pkg/authn`：Ed25519 JWT 签发与校验（kid、轮换）、JWKS 生成与远程拉取缓存、用户令牌声明 `UserClaims`；内部主体令牌（实现 `grpcx.TokenVerifier` 与 `grpcx.TokenSource`）；AK/SK 请求签名与校验（含 nonce 防重放存储）。

### 1.2 范围

- 做：
  - `pkg/crypto`、`pkg/authn` 两个包的实现与单元测试（覆盖率 ≥ 80%）。
  - 认证相关的领域错误原因：新增 `api/proto/iot/authn/v1/errors.proto`（`AuthnErrorReason`），生成代码入库，并提供英文消息模板。
  - 集成测试：nonce 的 Valkey 实现（`valkey/valkey:8.1.11`）、Transit KMS（`openbao/openbao:2.7.2` 开发模式），均使用 testcontainers。
  - `pkg/testutil`：集成测试镜像版本的集中定义（TEST-25）。
- 不做：
  - `pkg/authz`、`pkg/egress`、`pkg/ratelimit`（由并行任务完成）。
  - `pkg/cache`（由并行任务完成）；Valkey 依赖只面向 go-redis v9 的 `redis.UniversalClient` 接口。
  - 设备侧签名（MQTT 口令、HTTP/CoAP 令牌），按规格放到 `protocol` 模块，P1/P2 实现。
  - refresh token、会话吊销表、登录流程（iam / apigw 的业务逻辑，P1 实现）。
  - iotctl 的 KEK / JWT 密钥初始化与轮换命令（任务 G / P1）；本次只提供它们需要的库函数（生成密钥、导出 PEM、Transit 建钥与轮换）。

### 1.3 方案要点

**pkg/crypto：密钥层次**

```mermaid
flowchart TB
  KEK["KEK<br/>本地 Keyring（开发）或 OpenBao Transit（生产）<br/>多版本，可轮换"]
  DEK["租户 DEK（AES-256）<br/>wrapped 形式存于各服务自己的库（DEKStore）<br/>每租户可有多个版本"]
  DATA["敏感字段密文<br/>&lt;字段&gt;_cipher + key_version"]
  KEK -->|"Wrap / Unwrap / Rewrap<br/>上下文绑定 tenant + DEK 版本"| DEK
  DEK -->|"AES-256-GCM<br/>AAD 绑定 tenant / 表 / 列 / 行 ID"| DATA
```

- **Keyring**：AES-256-GCM，多版本；主版本加密，按密文中的版本号选择解密密钥。密文格式 `0x01 | key_version(4B) | nonce(12B) | ciphertext+tag`，格式字节与版本号同时作为 AAD 的一部分，防止篡改版本字段。
- **KMS 接口**：`GenerateDataKey`、`Wrap`、`Unwrap`、`Rewrap`、`CurrentVersion`、`WrappedVersion`。
  - `LocalKMS`：基于 Keyring；生产模式拒绝使用（SEC-05、SEC-20，由 `KMSConfig.Validate` 检查）。
  - `TransitKMS`：直接调用 OpenBao / Vault Transit 的 HTTP API（只用标准库，不引入 MPL-2.0 的官方客户端）。Transit 的 `rewrap` 不支持 `associated_data`（已用 2.7.2 实测），因此 KEK 使用 **derived 密钥 + context** 绑定租户与 DEK 版本：`datakey`、`decrypt`、`rewrap` 都支持 context，Rewrap 时 DEK 明文不出 KMS。提供 `EnsureKey`（创建 derived 的 aes256-gcm96 密钥）与 `Rotate`，供 iotctl 与测试使用。
- **信封加密 `Envelope`**：
  - 每租户一个当前 DEK（`DEKStore` 接口；提供并发安全的内存实现）；首次加密时创建，并发创建冲突时以已存在的为准。
  - 字段密文格式 `0x01 | dek_version(4B) | nonce(12B) | ciphertext+tag`；AAD 为 `tenant_id`、表名、列名、行 ID 的长度前缀编码，再加上格式头。
  - 解密后的 DEK 以 `cipher.AEAD` 形式在内存缓存（数量上限 + TTL，时钟可注入），并发加载用 singleflight 合并。
  - KEK 轮换：`RewrapDEKs` 批量把 KEK 版本落后的 wrapped DEK 用 KMS 的 Rewrap 升级到最新版本。
  - DEK 轮换：`RotateDEK` 生成新版本；`NeedsReencrypt` / `Reencrypt` 供重加密任务逐行迁移。
- **其他**：
  - argon2id：PHC 字符串 `$argon2id$v=19$m=…,t=…,p=…$salt$hash`；`Verify` 常量时间比较；`NeedsRehash` 在格式非法或参数与当前配置不同时返回 true；参数不得低于 OWASP 下限（19 MiB、2 次迭代、并行度 1），解析时对参数设上限防止资源耗尽。
  - HMAC-SHA256 计算与校验、`crypto/rand` 随机字节与令牌、常量时间比较。

**pkg/authn：令牌与签名**

```mermaid
sequenceDiagram
  participant C as 客户端
  participant G as apigw
  participant S as 业务服务（grpcx 拦截器）
  participant D as 下游服务
  C->>G: Authorization: Bearer 用户 JWT（EdDSA，kid）<br/>或 AK/SK 签名请求
  G->>G: UserTokenVerifier 校验（JWKS 远程缓存）<br/>或 AKSKVerifier 校验（时间窗 + nonce）
  G->>S: x-iot-principal: 内部主体令牌（60 秒）
  S->>S: PrincipalTokenVerifier.VerifyPrincipalToken
  S->>D: 透传上游令牌；后台任务用 ServiceTokenSource
  D->>D: VerifyPrincipalToken
```

- **JWT**：使用 golang-jwt/jwt v5（设计文档 §4 已批准），只接受 `EdDSA`；按 `kid` 选择公钥；强制校验 `iss`、`aud`、`exp`、`typ` 头（用户令牌 `at+jwt`、内部令牌 `iot-principal+jwt`，防止两类令牌互相冒用），时间通过 `pkg/clock` 注入。
- **KeySet**：一把当前签名私钥 + 若干只用于验签的公钥；`Rotate` 把旧签名钥降为只验签，`Retire` 移除；未指定 kid 时使用 RFC 7638 JWK 指纹。提供 PEM（PKCS#8）编解码与 `GenerateSigningKey`。
- **JWKS**：`KeySet.JWKS()` 生成 `{"keys":[{"kty":"OKP","crv":"Ed25519",...}]}`，`JWKSHandler` 对外发布；`RemoteJWKS` 远程拉取并按 TTL 缓存，遇到未知 kid 时在最小刷新间隔外强制刷新，拉取失败时在宽限期内沿用旧数据。
- **UserClaims**：`sub`、`tid`、`sid`、`roles`、`ds`、`orgs`、`pv`、`amr`、`padm` 及标准声明；可转换为 `principal.Principal`。
- **内部主体令牌**：`PrincipalTokenIssuer` 把 `principal.Principal` 签为 60 秒的 JWT；`PrincipalTokenVerifier` 实现 `grpcx.TokenVerifier`；`ServiceTokenSource` 实现 `grpcx.TokenSource`，缓存服务身份令牌，到期前 `RefreshBefore`（默认 15 秒）才重新签发。
- **AK/SK**：
  - 规范请求：`METHOD\n规范路径\n排序后的查询串\n规范头\n签名头列表\nhex(sha256(body))`，规范头固定为 `content-type`、`host`、`x-iot-nonce`、`x-iot-timestamp`。
  - 待签字符串：`IOT-HMAC-SHA256\n时间戳\nnonce\nhex(sha256(规范请求))`，签名为 HMAC-SHA256 的小写十六进制。
  - 请求头：`X-Iot-AccessKey`、`X-Iot-Timestamp`（Unix 秒）、`X-Iot-Nonce`、`X-Iot-Signature`、`X-Iot-Signature-Version: v1`。
  - 校验顺序：头部格式 → 时间窗（±5 分钟）→ 查 SK → 常量时间比较签名 → nonce 去重（签名通过后才占用 nonce，避免攻击者消耗合法 nonce）。
  - `NonceStore`：Valkey 实现（`SET key 1 NX PX ttl`，依赖 `redis.UniversalClient`）与内存实现（时钟驱动过期、容量上限）。
- **错误**：新增 `iot.authn.v1.AuthnErrorReason`（`TOKEN_INVALID`、`TOKEN_EXPIRED`、`SIGNATURE_INVALID`、`SIGNATURE_EXPIRED`、`NONCE_REPLAYED`），`pkg/authn` 声明同名哨兵错误并提供英文消息注册函数；一致性测试覆盖全部枚举值。

**新增第三方依赖（DEP-10）**

| 依赖 | 版本 | 用途 | 许可证 | 维护状态 | 备选方案 | 引入的模块 |
|---|---|---|---|---|---|---|
| `github.com/golang-jwt/jwt/v5` | v5.3.1 | JWT 签发与校验（EdDSA） | MIT | 活跃：未归档，最近发布 2026-01-28，最近提交 2026-11 | lestrrat-go/jwx v3（功能多、体积大）、go-jose v4（API 偏 JOSE 全集） | `pkg` |
| `golang.org/x/crypto` | v0.58.0 | argon2id | BSD-3-Clause | Go 官方维护，持续发布 | 无（标准库没有 argon2） | `pkg` |
| `github.com/redis/go-redis/v9` | v9.23.0 | Valkey nonce 存储（`UniversalClient` 接口） | BSD-2-Clause | 活跃：未归档，v9.23.0 发布于 2026-10-05 | valkey-go（与已批准的 go-redis 方案不一致） | `pkg` |
| `github.com/testcontainers/testcontainers-go` | v0.45.0 | 集成测试容器（仅测试） | MIT | 活跃，最近发布 2026-11-05 | 手写 docker 调用（成本高） | `pkg`（测试） |

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 暂无服务接入；P1 的 iam、apigw 及全部服务将使用 |
| API / proto | 新增 `iot/authn/v1/errors.proto`（仅错误原因枚举），生成 `api/gen/go/iot/authn/v1/*`、`api/gen/openapi/iot/authn/v1/*` |
| 数据库 / 迁移 | 无（`DEKStore` 的 PG 实现由各服务在自己的 data 层编写；建议表结构写入包文档） |
| 事件契约 | 无 |
| 配置 / 部署 | 新增配置结构：`crypto.KMSConfig`（local / transit）、`authn` 的签名密钥、JWT、AK/SK 配置；生产模式禁止本地 KMS |

### 1.5 风险与回滚

- 密文与令牌格式一旦被服务使用即成为存储契约：格式字节、AAD 编码、规范请求格式在本次固定，后续只能新增版本，不能修改已有版本的语义。
- Transit 使用 derived 密钥：已有的非 derived 密钥不能直接使用，`EnsureKey` 会在密钥已存在但不是 derived 时报错，提示运维处理。
- 回滚：本次只新增库与 proto，没有调用方，回滚即撤销提交。

### 1.6 验证方式

- `make ci`（lint、docs-lint、`-race` 单测、覆盖率门禁、gitleaks）。
- `make proto` 后生成代码无漂移。
- `go test -race -tags integration ./crypto/... ./authn/...`（pkg 模块，Valkey 与 OpenBao 容器）。
- grpcx 组合测试：bufconn 上的 grpcx 服务端使用 `PrincipalTokenVerifier`，客户端使用 `ServiceTokenSource`，覆盖透传、服务身份、过期、伪造签名、类型限制。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `api/proto/iot/authn/v1/errors.proto` | `AuthnErrorReason`：TOKEN_INVALID、TOKEN_EXPIRED、SIGNATURE_INVALID、SIGNATURE_EXPIRED、NONCE_REPLAYED（默认类别 UNAUTHENTICATED） |
| 新增 | `api/gen/go/iot/authn/v1/errors.pb.go`、`errors_errors.pb.go`、`api/gen/openapi/iot/authn/v1/errors.swagger.json` | `make proto` 生成 |
| 新增 | `pkg/crypto/doc.go` | 包文档：密钥层次、密文格式契约、wrapped DEK 推荐表结构 |
| 新增 | `pkg/crypto/random.go`、`hmac.go` | `RandomBytes` / `RandomToken`、`Equal` / `EqualString`（常量时间）、`SHA256Hex`、HMAC-SHA256 计算与校验 |
| 新增 | `pkg/crypto/password.go` | argon2id `PasswordHasher`（PHC 格式、`Verify`、`NeedsRehash`、参数下限与解析上限、口令长度上限） |
| 新增 | `pkg/crypto/keyring.go` | 多版本 AES-256-GCM `Keyring`、`ParseKeyring` / `FormatKeyringEntry`、`CiphertextVersion`、密文格式 V1 |
| 新增 | `pkg/crypto/kms.go` | `KMS` 接口、`KMSConfig`（生产模式禁止 local）、`NewKMS`、`LocalKMS` |
| 新增 | `pkg/crypto/transit.go` | `TransitKMS`：OpenBao / Vault Transit HTTP API（derived 密钥 + context）、`EnsureKey`、`Rotate`、令牌文件、命名空间、CA、错误归类 |
| 新增 | `pkg/crypto/dekstore.go` | `DEKStore` 接口、`WrappedDEK`、`MemoryDEKStore` |
| 新增 | `pkg/crypto/cache.go` | 解密后 DEK 的 LRU + TTL 缓存（只缓存 `cipher.AEAD`） |
| 新增 | `pkg/crypto/envelope.go` | `Envelope`：按租户 DEK 的信封加密、`AAD`、`RotateDEK`、`NeedsReencrypt` / `Reencrypt`、`RewrapDEKs` |
| 新增 | `pkg/crypto/*_test.go` | 单元测试（含内存 Transit 模拟 `transit_fake_test.go`）；`transit_integration_test.go` 为 OpenBao 集成测试；`fuzz_test.go` 为 `FuzzDecodePHC`、`FuzzKeyringDecrypt`、`FuzzParseKeyring` |
| 新增 | `pkg/authn/doc.go`、`errors.go` | 包文档；认证哨兵错误与英文消息注册 `RegisterMessages` |
| 新增 | `pkg/authn/keys.go` | `SigningKey` / `PublicKey`、PEM 编解码、RFC 7638 指纹、`KeySet`（Rotate / Retire / AddPublicKey）、`KeySetConfig` |
| 新增 | `pkg/authn/jwks.go` | `JWK` / `JWKS`、`JWKSHandler`、`RemoteJWKS`（TTL、最小拉取间隔、失败沿用旧数据、singleflight） |
| 新增 | `pkg/authn/jwt.go`、`user.go` | JWT 公共签发 / 校验；`UserClaims`、`UserTokenIssuer`、`UserTokenVerifier` |
| 新增 | `pkg/authn/principal.go` | `PrincipalTokenIssuer`、`PrincipalTokenVerifier`（实现 `grpcx.TokenVerifier`）、`ServiceTokenSource`（实现 `grpcx.TokenSource`） |
| 新增 | `pkg/authn/aksk.go`、`nonce.go` | `SigningInput`（规范请求）、`AKSKSigner`、`AKSKVerifier`、`SecretLookup`；`NonceStore`、`ValkeyNonceStore`、`MemoryNonceStore` |
| 新增 | `pkg/authn/*_test.go` | 单元测试；`grpcx_test.go` 为与 grpcx 服务端 / 客户端组合的 bufconn 测试；`nonce_integration_test.go` 为 Valkey 集成测试；`fuzz_test.go` 为 `FuzzCanonicalQuery`、`FuzzAKSKSignVerify`、`FuzzAKSKVerifyHeaders`、`FuzzJWKSPublicKeys` |
| 新增 | `pkg/testutil/doc.go`、`images.go` | 集成测试镜像版本集中定义：`valkey/valkey:8.1.11`、`openbao/openbao:2.7.2` |
| 修改 | `pkg/go.mod`、`pkg/go.sum`、`go.work.sum` | 新增依赖（见 1.3 表）及其传递依赖 |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加本次条目 |

### 2.2 与计划的偏差

- **Keyring 与 LocalKMS 的 `Encrypt` 不返回错误**：Go 1.24 起 `crypto/rand.Read` 永不返回错误，AES-GCM 加密本身也不会失败，因此 `Keyring.Encrypt` 只返回密文，接口更简洁。
- **`NeedsRehash` 的判定**：计划写的是「参数低于当前配置时返回 true」，实现为「格式非法或参数与当前配置不同」时返回 true（与 PHP `password_needs_rehash` 等通行做法一致），参数下调时也会统一到当前配置。
- **主体令牌的租户约束**：`UserClaims` 与内部主体令牌都要求租户非空，只有平台管理员（`padm`）与内部服务主体可以不带租户；签发与校验两侧都检查。
- **AccessKey 不存在**：`SecretLookup` 返回 NOT_FOUND 类别时统一映射为 `SIGNATURE_INVALID`，不单独暴露「AccessKey 不存在」，避免枚举；其他错误（如 iam 不可用）原样返回，不伪装成签名错误。
- **testcontainers 只使用核心包**：testcontainers-go 没有 OpenBao 模块（`modules/openbao` 不存在），Valkey 也只需要端口等待，两者都用 `testcontainers.Run` 通用容器，没有引入额外的模块依赖。
- **评审后的修正**（同一提交内完成）：
  - `RemoteJWKS` 的拉取与调用方 ctx 解耦：在 singleflight 内用 `context.WithoutCancel(ctx)` 加 `Timeout` 拉取，调用方 ctx 先结束时只让它自己返回取消错误，拉取在后台继续完成；「下次允许拉取的时间」改为拉取**完成后**才更新——成功后按 `MinRefreshInterval` 限制，失败后按指数退避（1s 起翻倍，上限 `MinRefreshInterval`）。修复前，冷启动时首个请求被取消会让拉取失败，之后 30 秒内全部令牌校验返回 UNAVAILABLE（轮换遇到新 kid 时则误判为 TOKEN_INVALID）。补回归测试：首个调用方 ctx 已取消 / 拉取进行中取消，随后正常 ctx 立即拿到公钥且只拉取一次。
  - JWKS 的解析失败、内容非法、没有可用密钥，以及构造请求失败，统一归类为 UNAVAILABLE；`parseToken` 对 KeyResolver 返回的非 errorx、非 context 错误也包装为 UNAVAILABLE，避免在边界被映射为 INTERNAL。
  - `KeySet.Rotate` 支持先 `AddPublicKey` 预发布、再切换签名密钥：kid 已存在且公钥一致时只切换签名密钥，公钥不一致才报错（与类型文档的轮换流程一致）。
  - `Envelope`：加载 DEK 的 singleflight 同样与调用方 ctx 解耦，新增配置 `EnvelopeConfig.LoadTimeout`（`load_timeout`，默认 10s）作为加载超时上界；「租户当前 DEK」缓存只在版本号不低于已缓存版本时覆盖（`aeadCache.putIfNotOlder`），避免与 `RotateDEK` 交错时退回旧版本；`NeedsReencrypt` 校验租户非空、拒绝版本 0，且改为只读——租户没有 DEK 时返回包装了 `ErrDEKNotFound` 的错误，不再顺带创建 DEK。
  - `KMSConfig.Validate(production=true)` 要求 Transit 地址为 https；新增 `TransitConfig.AllowInsecureHTTP`（`allow_insecure_http`）用于链路已由网格 mTLS 或本机 Agent 保护的场景，须在部署配置中注明理由。
  - `TransitConfig.Validate` 按 OpenBao 路由规则校验 `key_name`（首尾为 `\w`，中间可含 `-` `.`）。起因：集成测试用随机 base64url 名称，偶发以 `-` 结尾而被路由成 404（重复 30 次可复现），现测试改用十六进制名称，并在配置校验阶段拒绝此类名称。
  - 解析攻击者输入的代码补 fuzz 测试（SEC-60、TEST-33）：AK/SK 规范查询串（不动点、与参数顺序无关）、签名往返与防重放、伪造签名头必被拒绝且不占用 nonce、JWKS 解析往返、PHC 解析往返、Keyring 密文解析与加解密往返、密钥环配置解析。`decodePHC` 增加 256 字节长度上限，超长输入直接拒绝。
- **合入 main 时的冲突处理**：rebase 到已合入 0011（authz / egress / ratelimit）与 0007（db / cache / pagination）的 main 时，`pkg/testutil/doc.go`、`images.go` 双方都新增，合并为 main 的版本并追加 `OpenBaoImage`（`ValkeyImage` 双方一致）；`pkg/go.mod` / `go.sum` 取依赖并集与较高版本（`go-winio` v0.6.3、`logrus` v1.10.2 等沿用 main），`golang-jwt/jwt/v5` 与 `x/crypto` 为直接依赖，随后 `make tidy`；`go.work.sum` 沿用 main（本次新增条目已被覆盖）；`CHANGELOG.md` 保留双方条目。合入后 `make ci` 与 crypto / authn 集成测试重跑通过，无代码修改。
- 其余按计划实施。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make proto`、`git diff --exit-code -- api/gen` | 生成代码与 proto 一致；`make lint-proto`（buf lint、format、api-linter）通过 |
| `make ci` | 评审修正后重跑，全部通过：golangci-lint 各模块 0 issues、archcheck 通过、markdownlint 0 issues、Mermaid 校验通过（62 个图）、改动记录检查通过、`-race -shuffle` 单测全部通过、gitleaks no leaks found |
| 覆盖率 | 评审修正后：pkg 合计 95.25%（门禁 ≥ 80%，语句 2305/2420）；`pkg/crypto` 97.3%、`pkg/authn` 95.0% |
| `cd pkg && go test -race -count=1 -tags integration ./...` | 评审修正后重跑，全部通过：OpenBao 2.7.2 开发容器上的 Transit KMS（建钥、datakey、context 绑定、轮换与 rewrap、信封加密端到端、非 derived 密钥拒绝、错误令牌、密钥不存在）；Valkey 8.1.11 上的 nonce 存储（SET NX PX、过期后可重用、默认前缀、连接关闭时 UNAVAILABLE）与两副本共享 nonce 的 AK/SK 防重放 |
| `cd pkg && go test -race -count=40 -tags integration -run 'TestTransit.*Integration' ./crypto/`、`-count=10 ./authn/` | 修正 key_name 后重复执行全部通过（修正前 30 次中约 1 次因密钥名以 `-` 结尾失败） |
| `cd pkg && go test -run='^$' -fuzz='^FuzzXxx$' -fuzztime=20s ./authn`、`./crypto`（7 个目标逐个） | 全部通过，未发现失败输入（单目标 50 万～270 万次执行） |
| `go-licenses check`（pkg 模块） | 通过，无 forbidden / restricted 许可证 |
| `govulncheck`（pkg 模块） | 未完成：本机访问 `vuln.go.dev` 返回 EOF（网络原因），留待 CI 执行 |
| 合入 main 后重跑 `make ci`、`cd pkg && go test -race -count=1 -tags integration ./crypto/... ./authn/...` | 全部通过；pkg 合计覆盖率 96.67%（语句 4215/4360），`pkg/crypto` 97.3%、`pkg/authn` 95.0% |
| OpenBao Transit 行为探测 | 用 `openbao/openbao:2.7.2` 实测：`rewrap` 不接受 `associated_data`（带 AAD 的密文 rewrap 失败），derived 密钥的 `context` 在 datakey / decrypt / rewrap 上都可用——据此采用 derived 密钥方案 |

### 2.4 遗留问题与后续事项

- 各服务的 `DEKStore` PostgreSQL 实现（含迁移、RLS、`ListStale` 的平台级账号）随首个使用敏感字段的服务（P1 iam / device）落地；推荐表结构见 `pkg/crypto` 包文档。
- iotctl 的 KEK / JWT 密钥初始化与轮换命令（任务 G）：调用 `crypto.GenerateKey` / `FormatKeyringEntry`、`TransitKMS.EnsureKey` / `Rotate`、`Envelope.RewrapDEKs`，以及 `authn.GenerateSigningKey` / `MarshalPEM`。
- apigw（P1）负责：会话吊销表与 `perm_ver` 检查、把 `UserClaims.Principal()` 或 AK/SK 主体签为内部主体令牌、`SecretLookup` 的 iam 客户端实现。
- `AKSKVerifier` 使用 Valkey 时，apigw 的 Valkey ACL 需放行 `iot:nonce:*`（任务 A 的 ACL 表需补充该前缀）。
- 认证相关指标（签发 / 校验次数、失败原因、JWKS 拉取）随 apigw 落地时补充。
- govulncheck 需在网络可用的环境（CI）中补跑。
