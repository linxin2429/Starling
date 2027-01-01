# 安全编码规范

| 项目 | 内容 |
|---|---|
| 适用范围 | 全部代码、配置、依赖与部署清单；设计评审与代码评审中的安全要求 |
| 依据 | AGENTS.md §6、§8；设计文档 §5.1、§5.10、§5.11、§9、§11；等保 2.0 三级（GB/T 22239-2019）、OWASP ASVS L2、《个人信息保护法》（PIPL） |
| 门禁 | gitleaks（pre-commit、`make secrets`）、gosec（`make lint`）、govulncheck（`make vuln`）、go-licenses（`make license-check`）、trivy 文件系统扫描（CI security job）、SBOM（syft）与 cosign 签名（`release.yml`）、启动时默认密钥检查（`pkg/conf`）、forbidigo / depguard 路径规则（`make lint`）、代码评审、越权矩阵与 ZAP（P1、P4 验收） |
| 相关 | [配置规范](configuration.md)、[API 设计规范](api-design.md)、[PostgreSQL 规范](database-postgresql.md)、[依赖管理规范](dependency-management.md)、[ADR-0012 脚本执行隔离](../adr/0012-script-runner-isolation.md)、仓库根目录 `SECURITY.md` |

## 1. 安全红线

以下各条违反任何一条都不得合入；与 AGENTS.md §8 一致，本文其余章节是展开说明。

| 编号 | 红线 | 自动检查 |
|---|---|---|
| SEC-01 | 不得提交任何密钥、口令、令牌、证书私钥、`.env` | gitleaks（pre-commit、`make secrets`）、`.gitignore` |
| SEC-02 | 出站 HTTP / TCP 请求（webhook、sink、外部拉流、OIDC 发现等访问租户或外部地址的请求）必须经过 `pkg/egress` | forbidigo（`services/**` 非测试代码，标签 `[SEC-02]`，见第 8 节）+ 代码评审 |
| SEC-03 | 租户上传的脚本只能在 script-runner 中执行，其他服务禁止内嵌脚本引擎执行用户脚本 | depguard `script-engine`：只有 `services/script/**`、`apps/edge-agent/**` 可以引用 `github.com/dop251/goja`；`script-sandbox`：在 `services/script` 内只有执行子进程的 `internal/data/sandbox` 可以引用 |
| SEC-04 | 敏感字段（设备密钥、AK secret、渠道凭据、CA 私钥）必须经 `pkg/crypto` 信封加密后落库 | `make lint-sql` 核对服务迁移中列的名称、类型和 `key_version`，[检查范围](../ops/deployment-lint.md#敏感字段的列)以外的情况和写入前是否已加密由代码评审确认 |
| SEC-05 | 预发布和生产环境检测到默认密钥或口令，服务必须拒绝启动 | `conf.Load` 在 `staging` 和 `prod` 检查全部 `secret` 标签字段（见 [配置规范](configuration.md) 第 6 节） |
| SEC-06 | 所有数据访问都携带并校验 `tenant_id`；对象级权限在服务内校验 | RLS 兜底、越权矩阵测试、代码评审 |

## 2. 密钥与机密数据

- **SEC-10 必须**：仓库中的测试密钥、证书在测试运行时生成（`crypto/rand` + `crypto/x509`），禁止提交测试用的私钥文件（`.gitignore` 已排除 `*.pem`、`*.key` 等）。
- **SEC-11 必须**：运行时密钥通过 Secret 文件注入（`_FILE` 环境变量），输出到日志时包装为 `log.Secret`，禁止整体打印配置（见 [配置规范](configuration.md)）。
- **SEC-12 必须**：密钥泄露或疑似泄露时立即轮换，并在改动记录中登记；gitleaks 命中后不能只删除文件，还要轮换密钥（git 历史中已经存在）。

## 3. 信封加密

```mermaid
sequenceDiagram
  participant S as 服务（pkg/crypto）
  participant K as KMS / OpenBao Transit
  participant DB as 本服务数据库
  Note over S,K: 首次为租户加密时
  S->>K: 生成数据密钥（DEK）
  K-->>S: DEK 明文 + 被 KEK 加密的 DEK
  S->>DB: 保存加密的 DEK（tenant_id, key_version）
  Note over S,DB: 写入敏感字段
  S->>S: AES-256-GCM 加密（随机 nonce，AAD 绑定租户、表、列、行 ID）
  S->>DB: 写入 secret_cipher + key_version
  Note over S,DB: 读取敏感字段
  S->>DB: 读取密文与 key_version
  S->>K: 解密 DEK（结果在内存中短时缓存）
  S->>S: 校验 AAD 并解密
```

- **SEC-20 必须**：KEK 由 KMS 或 OpenBao Transit 托管，开发环境使用本地 keyring（生产模式会被拒绝，见 SEC-05）；KEK 明文永不离开 KMS。
- **SEC-21 必须**：DEK 按租户隔离；被 KEK 加密后的 DEK 由使用它的服务保存在自己的库中（数据单一归属）；保存在 PostgreSQL 时使用 `pkg/dekstore`（`tenant_data_key` 表的迁移、RLS 与平台策略，以及 `crypto.DEKStore` 实现，经独立连接池读写，不加入业务事务）。解密后的 DEK 只在内存中短时缓存，有数量上限和过期时间。
- **SEC-22 必须**：字段加密使用 AES-256-GCM，每次加密使用随机 nonce；AAD 绑定 `tenant_id`、表名、列名和行 ID，防止密文在行或租户之间被替换。
- **SEC-23 必须**：密文列命名 `<字段>_cipher`（`bytea`），同时保存 `key_version`；轮换时新数据使用新版本，旧数据通过 `iotctl` 的重加密任务批量迁移。
- **SEC-24 必须**：在线环境中，中间 CA 私钥只由 pki 解封和使用，私钥不出服务；其他服务需要签发时调用 pki 的 API。平台根 CA 私钥只在离线 CA 运维流程（iotctl）中密封保管和使用，不得导入数据库或挂载到任何在线服务（ADR-0039）。
- **SEC-25 必须**：设备密钥、AK secret 只在创建或重置时返回一次明文；之后的「查看密钥」操作需要单独的权限码并记录审计。
  - 验签所需的服务间解析接口（iam `ResolveAccessKey` 把 SK 交给 apigw，iam 设计 Q11；device `ResolveDeviceAuthContext` 把 `deviceSecret` 交给 connector，ADR-0035）不属于「查看密钥」，可以不逐次审计，但必须同时满足：单独的权限码；调用方白名单只含负责验签的服务，并由配置校验强制；只接受 SERVICE 主体；按调用方与结果计数，对被拒绝的调用与读取突增告警；结果只在调用方进程内存中缓存，有数量上限与过期时间，不落盘、不写 Valkey、不写日志。
  - 两个接口的告警：device 为 `IotDeviceInternalCallsDenied`（拒绝）与 `IotDeviceAuthContextBurst`（读取突增）；iam 为 `IotIamAccessKeyResolveDenied`（拒绝）与 [IotIamAccessKeyResolveBurst](../ops/runbooks/iam/iot-iam-access-key-resolve-burst.md)（读取突增）。

## 4. 密码学

- **SEC-30 必须**：随机数用 `crypto/rand`；`math/rand`（v1）已被 depguard 禁止，`math/rand/v2` 只能用于非安全场景（抖动、采样）。
- **SEC-31 必须**：只使用以下算法：

  | 用途 | 算法 |
  |---|---|
  | 对称加密 | AES-256-GCM |
  | 签名（JWT、OTA 包、出站请求） | Ed25519（JWT 为 EdDSA）、HMAC-SHA256 |
  | 验证器 TOTP（[ADR-0063](../adr/0063-mfa-and-external-identity.md)） | RFC 6238 HMAC-SHA1，20 字节随机密钥，6 位数字，30 秒一步，前后各容忍一步 |
  | 设备与服务端证书 | ECDSA P-256（RSA 至少 2048 位，仅用于兼容） |
  | 摘要 | SHA-256 及以上 |
  | 口令哈希 | argon2id，参数不低于 OWASP 推荐的下限（19 MiB 内存、2 次迭代、并行度 1），按压测结果上调 |

- **SEC-32 禁止**：DES、3DES、RC4、ECB 模式和自研加密算法。禁止将 MD5、SHA-1 用于安全目的，唯一例外是 SEC-31 的 RFC 6238 TOTP 使用 HMAC-SHA1。OTA 的 MD5 包仅供旧设备校验传输完整性，**没有平台签名**，无法验证固件来源。需要验证来源时必须使用 SHA-256 并核对平台 Ed25519 签名（[ADR-0062](../adr/0062-ota-ownership-and-signing.md)）。HMAC-SHA1 与 MD5 的调用均用带理由的 `//nolint:gosec` 标注。
- **SEC-33 必须**：比较 MAC、令牌、签名时使用常量时间比较（`hmac.Equal`、`subtle.ConstantTimeCompare`）。
- **SEC-34 必须**：TLS 最低版本 1.2，优先 1.3；使用 Go 默认的安全套件，禁止 `InsecureSkipVerify: true`（测试代码除外）。

## 5. 认证与会话

- **SEC-40 必须**：用户访问令牌为 JWT（EdDSA），有效期 15 分钟，带 `kid` 支持轮换，公钥通过 JWKS 发布；令牌携带 `perm_ver`，权限变更后旧令牌立即失效。
- **SEC-41 必须**：服务端不保存可直接使用的 refresh token（只存哈希或服务端 MAC 状态，例如 iam 的「代数 + 盐」，令牌由服务端密钥 HMAC 派生，见 ADR-0026）；每次使用都轮换，检测到旧 token 被重放时吊销整个会话；apigw 检查会话吊销表，push 按吊销广播断开连接（ADR-0045）。
- **SEC-42 必须**：AK/SK 使用 HMAC-SHA256 对规范化请求（方法、路径、排序后的查询参数、关键头、请求体摘要、时间戳、nonce）签名；时间戳偏差不超过 5 分钟，nonce 在时间窗内去重，防止重放。SK 需要参与验签，因此加密存储（信封加密），而不是哈希。
- **SEC-43 必须**：口令策略、登录失败锁定、验证码、TOTP 多因素认证、IP 白名单按租户安全策略生效；管理员账号必须启用多因素认证（等保三级要求）。
- **SEC-44 必须**：设备认证遵循设计文档 §5.1：一机一密的签名带过期时间 `et`；一型一密的动态注册有限速；X.509 证书由 pki 签发与吊销；禁用设备立即踢线并拒绝后续认证。

## 6. 授权、多租户与 BOLA

- **SEC-50 必须**：零信任：每个服务的 gRPC 拦截器（`pkg/grpcx`）根据 proto 上的 `(iot.common.v1.auth)` 注解校验调用主体与权限码，不能因为请求来自集群内部就放行；未声明注解的方法一律拒绝（见 [API 设计规范](api-design.md)）。服务间调用携带短期内部主体令牌（metadata `x-iot-principal`）。
- **SEC-51 必须**：`tenant_id` 只能来自认证主体（`principal.Principal.TenantID`），禁止从请求参数、请求体或消息体中读取后直接使用；跨租户访问只允许两种情况：平台管理员主体（`PlatformAdmin`）经 `X-Tenant-Id` 指定目标租户代为操作，或设计文档登记过的平台级任务使用专用数据库账号；两者都必须记录审计，主体与目标租户不符时返回 `TENANT_MISMATCH`。
- **SEC-52 必须**：对象级授权（BOLA）：按 ID 访问资源时，在服务内校验资源属于调用方租户，并满足数据范围（全部 / 本部门及下级 / 本部门 / 本人 / 自定义）与资源授权；不满足时返回 `NOT_FOUND`，与资源不存在不可区分。
- **SEC-53 必须**：功能级授权（BFLA）由权限码控制；三员分立（系统管理员、安全管理员、审计管理员）的权限互斥，由 iam 保证。
- **SEC-54 必须**：防止批量赋值：更新只按 `update_mask` 与可更新字段白名单处理，`OUTPUT_ONLY` 字段与 `tenant_id`、`created_by` 等系统字段不可由客户端写入。
- **SEC-55 必须**：各存储层的租户隔离措施全部落实：

  | 存储 | 隔离措施 |
  |---|---|
  | PostgreSQL | 查询带 `tenant_id`；RLS 兜底（事务内 `SET LOCAL app.tenant_id`，应用账号不是表 owner） |
  | TDengine | 只有 data 服务访问（测试工具的受控例外见 TD-54）；查询必带 `tenant_id` 标签条件，并按库路由 |
  | NATS | subject 带租户段；每个服务独立账号并做 subject 授权 |
  | Valkey | key 中带租户；按服务配置 ACL 与 key 前缀。受控例外：scheduler 的近端到期索引 `iot:sch:*` 按分片组织、键中不带租户段，值中带 `tenant_id`，到期处理按该租户进行，只有 scheduler 能访问该前缀（ADR-0040 约定 4）；processor 的脚本熔断控制表 `iot:proc:scriptctl` 键中不带租户段，哈希的字段名带租户：各副本须一次读取全部记录并按该租户应用，最多 1000 条，只有 processor 能访问该前缀 |
  | S3 | key 前缀 `{tenantId}/`；下载与上传使用预签名 URL，有效期尽量短 |
  | 缓存 | 进程内缓存的 key 必须包含租户 |

  - 动态注册在验签前还不知道租户（ADR-0058）。device 的 `iot:rl:device:reg:ip:{<ip>}` 按来源限速（IPv6 合并到 /64），`iot:rl:device:reg:pk:{<pk>}` 按全平台唯一的产品标识限速，`iot:nonce:device:reg:<pk>:<dn>:<n>` 按产品、设备名与随机串去重 15 分钟。这些键省略租户段，只保存限速状态或占位符，只有 device 业务账号能访问。验签成功后的租户与产品 ID 取自 product。
  - 例外：认证前还不知道租户的路径，可以按能唯一且永久确定租户的路由键缓存：键中决定租户的部分（如 `productKey`）全平台唯一且永不复用，键中可不含租户，但缓存值必须带 `tenant_id`，命中后的处理按该租户进行。当前有三处：按 `productKey` 的产品配置缓存（ADR-0033）、按 `(productKey, deviceName)` 的设备认证上下文缓存（ADR-0035），以及 Valkey 会话注册表 `iot:sess:{<pk>.<dn>}`（P2，connector 写入，command、processor 经 `pkg/session` 只读）；`productKey` 的唯一性由 `product_key_route` 保证（ADR-0034）。`deviceName` 在设备删除后可以复用，因此会话注册表的读取方必须比对条目中的 `did` 与 `tid`，与自己持有的设备和租户一致后才使用。Valkey 中的吊销水位键 `iot:sess:{<pk>.<dn>}:wm:<tenant32>:<device32>` 仍带租户段；connector 的会话代标记 `iot:sess:gen:{<slottag>}` 与 command 的离线队列代标记 `iot:cq:gen:{<slottag>}` 都是每个 hash slot 一个的平台状态，不含租户数据，离线队列与数字 ID 计数的键都带租户段。
  - data-api 的 DLQ 重放发布权在 P2 扩展到 `iot.up.*`、`iot.up.*.sim`、`iot.scriptretry.>` 与 `timer.>`（[NATS 规范](messaging-nats.md) 第 13 节）。processor 信任上行信封中的设备身份，data-api 被攻破时可以伪造设备上行（包括脚本池转存的上行）与定时器到期，越过 NATS 的 subject 授权；这是新增的剩余风险。data-api 的设计必须给出重放的访问控制、逐次审计与 `Iot-Replay` 告警。
  - 该风险的控制措施（[data 设计](../design/data.md) 第 5.6、6.9、14 节）：死信接口只对平台租户的用户主体开放，拒绝代租户主体；重放按来源 durable 的登记过滤核对原 subject；审计先于发布；某消费者收到的重放消息多于 data-api 的发布记录时告警。
  - data-api 被攻破时可以经专用 taosAdapter 写入或覆盖任意租户的时序数据，并经 schemaless 写入新建超级表、加列、加标签、加宽字符串列；不能删除数据、表与列。补偿措施与上线条件见 [ADR-0046](../adr/0046-tdengine-reader-write-risk-acceptance.md)。
  - device 的在线调试注入只授予 `iot.up.*.sim`，不授予真实上行 `iot.up.*`；processor 按 subject 决定模拟语义（`.sim` 上一律按模拟处理，非 `.sim` 上的模拟信封丢弃），因此 device 被攻破时只能注入不写时序库、不发应答、不改变设备状态的模拟数据（[P2 数据面共享契约](../design/data-plane.md) §5.13）。

- **SEC-56 必须**：每个对外 API 都纳入越权矩阵测试（跨租户、跨数据范围、低权限角色），见 [测试规范](testing.md)。

```go
// 正确：按租户和数据范围读取，不满足时与「不存在」不可区分
func (uc *DeviceUsecase) Get(ctx context.Context, id uuid.UUID) (*Device, error) {
    p, ok := principal.From(ctx)
    if !ok {
        return nil, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
    }
    d, err := uc.repo.Get(ctx, p.TenantID, id)
    if err != nil {
        return nil, err
    }
    if !uc.scope.CanSee(ctx, p, d.OwnerScope()) {
        return nil, ErrDeviceNotFound.WithMetadata("device_id", id.String())
    }
    return d, nil
}

// 错误：只按 ID 查询，任何租户都能读取任意设备
func (uc *DeviceUsecase) Get(ctx context.Context, id uuid.UUID) (*Device, error) {
    return uc.repo.GetByID(ctx, id)
}
```

## 7. 输入处理

- **SEC-60 必须**：API 输入在边界用 protovalidate 校验；设备报文、物模型、DSL、拆包规则、GB28181 的 SIP/XML 等解析代码必须有长度、深度、数量上限，并有 fuzz 测试。
- **SEC-61 必须**：所有 SQL 使用参数化查询（GORM 链式 API 或 `Raw` / `Exec` 的 `?` 占位符，列名只来自白名单，见 PG-39、PG-73）；禁止字符串拼接 SQL；TDengine 查询通过 `pkg/tdx` 的查询构造器生成，标识符（表名、列名）只能来自白名单或服务端生成的名称。
- **SEC-62 必须**：大小上限在入口处执行：apigw 请求体、MQTT 报文、脚本源码与执行结果、上传文件、解压后的文件总大小（防压缩炸弹）。
- **SEC-63 必须**：处理压缩包（边缘配置包、OTA 差分包）时校验每个条目的路径，拒绝绝对路径和 `..`（防 zip slip）。
- **SEC-64 必须**：租户提供的通知模板只允许变量占位符替换，禁止直接用 `text/template` / `html/template` 执行租户编写的模板（可调用方法、可构造循环）。
- **SEC-65 必须**：导出 CSV/Excel 时，对以 `=`、`+`、`-`、`@` 开头的单元格加前缀转义，防止公式注入。
- **SEC-66 必须**：表达式（expr-lang）设置 MaxNodes 与内存预算；检索 DSL、filter 有长度上限与字段白名单。
- **SEC-67 必须**：客户端 IP 与客户端标识按「可信代理」规则还原，客户端自带的转发类请求头一律视为不可信输入：
  - 只有北向入口（apigw，以及直接接收 Ingress 流量的 push）还原客户端 IP，两者使用 `pkg/httpx` 的同一份实现：以 TCP 对端地址（RemoteAddr）为起点，对端属于配置的可信代理 CIDR（入口负载均衡 / Ingress 网段）时，才从 `X-Forwarded-For` **自右向左**剥离可信代理地址，取第一个不可信地址；对端不是可信代理时直接取对端地址。**禁止取最左值**（最左值由客户端任意填写）。
  - 入口在转发到后端之前删除客户端自带的 `x-forwarded-for`、`x-forwarded-host`、`x-forwarded-proto`、`forwarded`、`x-real-ip` 以及与内部 metadata 同名的头（grpc-gateway 的 `AnnotateContext` 会把客户端自带的 XFF 拼上对端地址后无条件转发），只以内部 metadata（如 `x-iot-client-ip`、`x-iot-user-agent`）传递还原结果。
  - 内部服务**不读取** `X-Forwarded-For` 等转发头；只在请求携带可信调用方（入口网关）签发、受众正确的有效内部主体令牌时采信内部客户端 metadata（`pkg/grpcx`）。来源不可信时，对端地址只能用于限流等不授予权限的用途，**不得**参与 IP 白名单等授权判定。
  - 依赖客户端 IP 的安全控制（登录 IP 白名单、按 IP 限流、审计中的来源地址）都以上述还原结果为准，可信代理 CIDR 作为部署配置随环境评审。

## 8. 出站请求与 SSRF 防护

- **SEC-70 必须**：访问外部或租户提供的地址时使用 `pkg/egress` 的客户端，它负责：
  - 在 `Dialer.Control` 中按**实际连接的 IP** 校验（防 DNS rebinding），拒绝回环、私有网段、链路本地、云元数据地址（如 `169.254.169.254`）、组播、平台内部网段；
  - 允许重定向时逐跳校验并设置次数上限。P3 的 rule-sink、notify-egress 禁止跟随重定向，禁止使用环境代理、明文降级、未审定的自动发现或 SDK 自建连接。服务端返回的第二个地址与重连都须由同一出口策略复核。
  - 连接、读写、总超时与响应大小上限；
  - 自定义 HTTP 接收端必须使用 HMAC 签名头与 `X-Iot-Message-Id`。P3 的非 HTTP 转发按[适配器契约](../design/rule-sink.md)在协议属性、列、信封或对象元数据中携带等价的签名、稳定业务 ID 和摘要。消息不能只靠传输成功去重。
  - 仅[固定厂商协议](../design/notify.md)允许采用协议原生认证和请求关联字段。记录本地尝试与厂商受理 ID 的映射，无法证明对端幂等时不得因响应超时自动重发。此项不放宽拨号、TLS、密钥和数据最小化限制。
  - 不传播内部的 baggage 与认证头。
- **SEC-71 必须**。出站工作负载如 rule-sink、notify-egress、iam-egress、video 外部拉流独立部署，使用单独身份与 NetworkPolicy。外部通知经 notify-egress，外部身份源访问经 iam-egress。两者均不得持有 NATS、PG、KMS 或控制面通用凭据。iam-egress 只信任 iam 专用 SERVICE 密钥与受众，见 [ADR-0063](../adr/0063-mfa-and-external-identity.md)。rule-sink 每组隔离，按尝试获取短期材料。控制面不能连接租户地址。连接测试、回证查询和实际投递受同一限制，见 [ADR-0052](../adr/0052-p3-access-and-isolation.md)。
- **SEC-72 必须**：`services/**` 的非测试代码禁止绕过 `pkg/egress` 直接建立出站连接，由 forbidigo 拦截（消息标签 `[SEC-02]`）：`http.Get`、`http.Head`、`http.Post`、`http.PostForm`、`http.DefaultClient`、`http.DefaultTransport`、`http.Client`、`http.Transport`、`net.Dial*`、`net.Dialer`、`tls.Dial`、`tls.DialWithDialer`、`tls.Dialer`。
  - `http.Client`、`http.Transport` 在 services 中**不允许书写类型名**（含复合字面量 `&http.Client{}`、`new(http.Client)`、字段与函数签名中的类型引用）：forbidigo 无法区分「构造」与「引用」，而自建客户端（隐式使用 `DefaultTransport`）是最常见的绕过方式。服务持有 `*egress.Client`，需要标准客户端的第三方 SDK 直接传入 `egressClient.HTTPClient()` 的返回值，不另存为 `*http.Client` 字段。
  - 受控例外：只访问平台自身固定地址（如集群内的 OIDC 发现、对象存储 SDK 的自定义 Transport）且确认不涉及租户输入时，逐行写 `//nolint:forbidigo // <理由>`（nolintlint 强制写理由并限定 linter），评审时逐条核对理由；禁止整文件或整包豁免。
  - `pkg/` 不受该规则约束（`pkg/egress` 自身需要构造 Dialer），测试代码可以访问 httptest 等本地地址。
  - **lint 覆盖不到、仍依赖代码评审的绕过方式**：自定义 `http.RoundTripper` 实现内部再发起连接；第三方 HTTP / WebSocket / gRPC 客户端库自带的默认传输（如以租户地址调用 `grpc.NewClient`）；`net.ListenPacket`、`syscall` 等底层套接字；`httputil.ReverseProxy` 等标准库中隐式使用 `DefaultTransport` 的组件；经 `pkg/` 以外的共享代码间接构造的客户端。评审出站相关代码时逐项核对。

```mermaid
flowchart LR
  req["租户配置的目标地址"] --> parse["解析 URL<br/>校验协议与端口白名单"]
  parse --> dns["DNS 解析"]
  dns --> ctl{"Dialer.Control<br/>实际 IP 是否允许"}
  ctl -->|"内网 / 回环 / 元数据地址"| deny["拒绝并计数<br/>iot_egress_blocked_total"]
  ctl -->|"允许"| send["发送请求<br/>签名头 + 超时 + 大小上限"]
  send --> redirect{"是否重定向"}
  redirect -->|"是"| parse
  redirect -->|"否"| done["返回结果"]
```

```go
// 错误：直接请求租户提供的地址，可被用来访问内网与云元数据
resp, err := http.Get(sink.URL)

// 正确：经 pkg/egress（示意，API 以 godoc 为准）
resp, err := uc.egress.Do(ctx, egress.Request{
    TenantID: sink.TenantID,
    Method:   http.MethodPost,
    URL:      sink.URL,
    Body:     payload,
})
```

## 9. 脚本执行隔离

- **SEC-80 必须**：租户脚本（解码、编码、转换、拆包插件）只在 script-runner 中执行（[ADR-0012](../adr/0012-script-runner-isolation.md)）：按租户哈希分池；脚本在受限的执行子进程中运行，子进程设内存上限（[ADR-0042](../adr/0042-script-execution-subprocess.md)）；单次执行超时以 `Interrupt` 中断，原生函数或编译不返回时终止子进程；源码与结果设大小上限；异常时熔断并告警。
- **SEC-81 必须**：脚本运行时只暴露白名单内建函数（清单见 [script 设计](../design/script.md) §5.3），不提供文件、网络、进程、定时器与动态编译代码的能力。
- **SEC-82 禁止**：在 script-runner 以外的服务中引入 goja 等脚本引擎执行用户代码。edge-agent 在设备侧本地运行脚本属于设备自有资源，不受此限，但同样需要超时与大小限制。

## 10. 依赖与供应链

- **SEC-90 必须**：新增依赖按 [依赖管理规范](dependency-management.md) 评审；警惕 AGPL、SSPL、BSL 许可证；TDengine、Grafana、Loki、Tempo 等 AGPL 组件只以独立服务形式使用、不修改源码，并登记在许可证清单中。
- **SEC-91 必须**：`make vuln`（govulncheck）发现可达漏洞时，按与 `SECURITY.md` 相同的时限修复：严重 7 天内、高危 30 天内、中危 90 天内、低危随下一个计划版本；CI security job 中 trivy 文件系统扫描（依赖、密钥、错误配置）发现已有修复版本的 HIGH / CRITICAL 问题即阻断，镜像扫描随镜像构建（任务 G）接入，规则相同。
- **SEC-92 必须**：发布物生成 SBOM（syft）并用 cosign 签名：`release.yml` 在 tag 发布时只对发布的二进制（`bin/`）生成 SPDX SBOM（不扫描仓库根目录，避免开发工具与 tools、test 模块的依赖混入），并以 Sigstore 无密钥方式签名 `checksums.txt`（签名包 `checksums.txt.sigstore.json`）；镜像签名随镜像构建（任务 G）补齐。

## 11. 容器与运行时

- **SEC-100 必须**：镜像使用 distroless nonroot 基础镜像、`CGO_ENABLED=0` 静态编译；容器以非 root 运行、只读根文件系统、丢弃全部 capabilities、`seccompProfile: RuntimeDefault`、禁止特权与 hostPath。例外（如 ZLMediaKit 的 hostNetwork）在设计文档中说明并单独加固。
- **SEC-101 必须**：命名空间默认拒绝网络访问，按需放行；TDengine 只放行 data 服务（测试工具的受控例外见 TD-54）；服务间通信使用服务网格 mTLS（同时补齐 TDengine 开源版缺失的传输加密）。
- **SEC-102 必须**：PostgreSQL、NATS、Valkey、TDengine 为每个服务分配独立账号，按最小权限授权；应用账号不是表 owner，不具备 DDL 权限（迁移使用单独账号）。

## 12. 传输安全

- **SEC-110 必须**：设备侧支持 TLS / DTLS / mTLS，服务端证书使用 ECDSA 并支持热加载；北向只提供 HTTPS，入口开启 HSTS。
- **SEC-111 必须**：apigw 与 push 的 CORS 只放行配置的来源，push 的 WebSocket 握手以同一份列表检查 `Origin`；响应带 `X-Content-Type-Options: nosniff` 等安全头；错误信息不暴露内部细节（见 [错误码规范](error-codes.md)）。

## 13. 审计与个人信息保护

- **SEC-120 必须**：写操作通过 proto 的 `audit` 注解产生业务审计（变更前后值，敏感字段脱敏），经 outbox 发往 `AUDIT` 流，由 iam 存储并保留不少于 180 天（满足《网络安全法》关于日志留存不少于六个月的要求）；审计数据只追加，审计管理员只读。例外有两项，都同步发布并等待确认（LOG-01）：apigw 对代租户读操作的审计（ADR-0032）；没有 PostgreSQL 的服务对 LOG-01 登记的写操作（ADR-0043），执行前写「已请求」并等待确认，执行后写实际结果。
  - 例外：不由用户发起、只承载平台内部数据面状态的变更方法（如 scheduler 的 `ScheduleTimers`、`CancelTimers`，[P2 数据面共享契约](../design/data-plane.md) 第 8.2 节）可以不逐次写业务审计，但必须同时满足：`internal: true` 且只接受 `PRINCIPAL_TYPE_SERVICE`；有单独的权限码；调用方白名单由配置校验强制；资源归属（如 owner）只取调用方的服务身份（令牌的 `IssuedBy`），不接受请求指定；请求中的 `tenant_id` 由调用方服务按上游消息的 ce-tenant 或已认证主体填写，被调方只用它做 RLS 作用域与配额，不用它授权其他服务的资源；按调用方、方法与结果计数，对被拒绝的调用与调用量突增告警；设计文档与 proto 注释写明不审计的理由（如重连尖峰时调用量很高、写入不包含用户的业务意图）。用户发起的上游业务变更（如 command 下发指令）仍由上游服务在自己的北向方法上审计。
- **SEC-121 必须**：个人信息最小必要：只采集功能需要的字段；手机号、邮箱、身份证号等加密存储或至少脱敏展示；日志中不出现个人信息（见 [日志规范](logging.md)）。
- **SEC-122 必须**：设备位置轨迹与人员关联时属于 PIPL 第二十八条规定的敏感个人信息（行踪轨迹），需要单独的访问权限、审计和保留期限。
- **SEC-123 必须**：平台受租户委托处理个人信息（PIPL 第二十一条），需支持租户导出与删除其数据（租户注销 saga 级联清理，包括 TDengine 子表）；涉及委托处理与敏感个人信息的功能上线前完成个人信息保护影响评估（PIPL 第五十五条）。

## 14. 合规映射要点

完整的控制项映射在 `docs/security/` 中维护（P5 安全评审输出），开发阶段至少保证下表中的措施落地：

| 等保 2.0 三级控制点 | 平台措施 |
|---|---|
| 身份鉴别 | 口令策略、登录失败处理、会话超时、管理员多因素认证、设备证书与签名认证 |
| 访问控制 | 权限码 + 数据范围 + 资源授权、最小权限账号、三员分立 |
| 安全审计 | 业务审计（outbox → iam，≥ 180 天）、登录日志、TDengine DDL 审计、隧道运维全程审计 |
| 入侵防范 | 输入校验、限流、govulncheck / trivy 扫描、出站 SSRF 防护 |
| 数据完整性与保密性 | 传输 TLS / mTLS；敏感字段信封加密；磁盘加密；OTA 包签名 |
| 数据备份恢复 | PG PITR、TDengine 快照与 taosdump、NATS 流备份、定期恢复演练 |
| 个人信息保护 | 最小必要、脱敏、删除与导出、访问审计 |

OWASP ASVS L2 按当前版本的章节组织核对，重点覆盖：认证、会话管理、授权、自包含令牌（JWT）、OAuth / OIDC、密码学、安全通信、配置、数据保护、文件处理、API 与 Web 服务、安全日志与错误处理。

## 15. 威胁建模与安全测试

- **SEC-130 必须**：每个服务的设计文档包含 STRIDE 威胁分析（模板见 [设计文档模板](../templates/design-doc.md)），至少覆盖身份伪造、越权、数据篡改、拒绝服务、信息泄露。
- **SEC-131 必须**：安全测试纳入验收：越权矩阵与租户隔离（含 RLS 兜底）、SSRF 与 DNS rebinding、脚本沙箱逃逸与资源耗尽、ZAP 扫描（设计文档 §10、§11）。脚本资源耗尽的验收按 [P2 数据面共享契约](../design/data-plane.md) §12.7 判定：
  - **脚本失控**：租户 A 的脚本死循环、调用不可中断的原生函数、灾难性回溯或超大分配时，同一池中租户 B 的解码成功率 100%、P99 增量 < 50 ms，池进程退出次数为 0。
  - **服务进程崩溃**：script-runner 服务进程崩溃时，其他池的租户不受影响，同一池的租户 B 经 SCRIPT_RETRY 重新处理最终全部成功，同池租户的调用方侧熔断要么不打开，要么被误伤打开后在一个半开周期（5 min）内经探测关闭；在 A 的脚本版本不变、未手动重置期间，池进程退出次数在熔断打开前不超过「调用方副本数 ×（每池副本数 + 3）」、打开后每 24 小时不超过「26 × 调用方副本数」（调用方对 script-runner 只调用一次，不重试到其他副本；疑似键单条隔离调用，半开探测按退避进行），A 的调用方侧熔断打开后 B 的成功率在 60 s 内恢复到 100% 并保持。
  - 以上场景下 A 的消息都得到 6801 / 6802 应答且 UPLINK 无积压。
  - **整池不可用**：一个池整体不可用或处于 CrashLoopBackOff 期间，非脚本租户与其他池租户的处理时延不受影响，恢复后该池消息全部处理完成且 DLQ 为空；调用方侧熔断按（租户, 产品, 脚本版本）隔离，同一租户其他产品不受影响。

## 16. 漏洞响应

漏洞报告与处理流程见仓库根目录 `SECURITY.md`。修复安全问题的改动记录在合入前不得公开漏洞细节；修复后在 CHANGELOG 的 `Security` 小节说明影响与升级建议。

## 17. 评审检查要点

- [ ] 没有硬编码的密钥、口令；新增的敏感字段使用信封加密并带 `key_version`
- [ ] `tenant_id` 来自认证主体；按 ID 访问时校验对象级权限，越权返回 `NOT_FOUND`
- [ ] 外部地址访问经过 `pkg/egress`；没有在 script-runner 以外执行用户脚本
- [ ] 解析类代码有上限与 fuzz 测试；SQL 参数化；导出做公式注入转义
- [ ] 用到客户端 IP 时按 SEC-67 还原，没有直接读取 `X-Forwarded-For`
- [ ] 新依赖经过许可证与漏洞评审；容器与网络策略符合第 11 节
- [ ] 写操作带审计注解；日志与错误信息不泄露敏感信息
