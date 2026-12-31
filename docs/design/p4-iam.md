# P4 IAM 设计：多因素认证、外部身份、三员、资源授权与审计完整性

| 项目 | 内容 |
|---|---|
| 服务 | `services/iam`（部署单元 `iam` 与新增的 `iam-egress`），以及 device、push、notify、`pkg/grpcx`、`pkg/audit`、`pkg/iamclient`、`pkg/dekstore`、`pkg/lro`、`pkg/oss`、`pkg/crypto` 的配套改动 |
| 负责人 | iam 实施负责人 |
| 评审人 | 架构组、安全负责人 |
| 状态 | 评审中 |
| 日期 | 2026-12-27 |
| 批次 1 | [IA-01](../0285-p4-iam-contracts-and-catalog.md)、[IA-02](../0282-p4-mfa-primitives.md) |
| 批次 2 | [IA-03 扩展迁移](../0352-iam-quota.md)，限额和存量保留见[配额设计](p4-quota.md) |
| 实施阶段 | P4 |
| 关联 ADR | [0063](../adr/0063-mfa-and-external-identity.md) 多因素认证与外部身份、[0064](../adr/0064-officers-and-resource-grants.md) 三员与资源授权、[0065](../adr/0065-audit-integrity-and-failure-audit.md) 审计完整性，另引用 [0025](../adr/0025-iam-login-identity-and-tenant-routing.md)～[0028](../adr/0028-business-audit-pipeline.md)、[0036](../adr/0036-long-running-task-framework.md)、[0052](../adr/0052-p3-access-and-isolation.md) |
| 关联改动记录 | [0265](../0265-p4-detailed-design.md) |
| 上游设计 | [总体设计](../architecture/platform-design.md) §6、§10，[IAM 设计](iam.md)，[P4 契约](p4-contracts.md)，[P4 总览](p4.md) |

## 1. 背景

P1 的 iam 已经提供租户、组织、角色、会话、AK/SK、审计与登录日志。以下能力在 [iam.md](iam.md) 中移交给 P4：管理员多因素认证（SEC-43 的登记偏差）、企业身份源登录、三员的互斥校验与租户内任免、对单个资源的授权、用户批量导入、日志导出、分区归档、审计防篡改、失败操作审计、字段重加密和平台总览。

现有代码给出了几条硬约束，本设计按它们取舍：

- iam 主进程持有令牌签发密钥、KMS 凭据和全部租户的个人信息。SEC-71 禁止控制面直接连接租户给出的地址，因此访问企业身份源必须放到另一个部署单元。
- 设备可见性只在 device 判断（`services/device/internal/biz/scope.go`），资源授权只需要接入这一处。
- `iam serve` 不持有绕过行级安全的平台账号（[iam.md](iam.md) D12 与密钥轮换手册）。跨租户的后台工作一律先分页读取平台级 `tenant` 表，再逐租户开事务。本设计延续这一做法，不增加平台连接。
- `audit_log.created_at` 是业务发生时间，允许比当前早 30 天，所以按它划分的时间段永远无法封口。防篡改必须使用 iam 自己写入的 `received_at`。

租户登录 IP 白名单在 P1 已完整实现（登录、过期改密、刷新都会核对），P4 没有剩余工作。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 管理员必须启用 TOTP，关闭 SEC-43 偏差 | 持有管理权限而未绑定的用户在登录时完成绑定前拿不到令牌。旧会话在升级后的第一次刷新被要求重新登录 |
| G2 | 租户可用 OIDC 或 LDAP 登录并自动开通账号 | Keycloak 与 OpenLDAP 互通用例通过。iam 主单元的网络策略不放行身份源地址 |
| G3 | 系统管理、安全管理、审计三类职责不能集中在一个账号 | 分配、创建、导入、角色变更、身份源映射五条路径都拒绝互斥组合。安全管理员可在租户内任免安全管理员与审计管理员 |
| G4 | 数据范围之外的设备可按静态分组授权 | 被授权的设备可访问，未授权的与不存在的设备返回相同结果（第 5.7 节），授权变化 5 分钟内在所有服务生效 |
| G5 | 1 万行用户导入、100 万行日志导出 | 1 万行导入 ≤ 60 秒，任意时刻终止执行者不重复建用户。导出文件行数与同条件查询一致 |
| G6 | 封口后的审计改动可被发现 | 直接在数据库改、删、插一行，每日复核或人工复核能报出具体租户与小时 |
| G7 | 失败的写操作可追溯 | 越权、对象不存在、状态不允许、内部错误四类失败在 2 分钟内可查，故障时不影响业务请求 |
| G8 | 数据密钥轮换后可完成旧密文迁移 | 各服务的重加密子命令可中断重跑，完成后旧版本行数为 0 |

## 3. 非目标

| 不做的项目 | 理由 |
|---|---|
| 字典 | 全仓没有读取方。枚举与多语言名称已由 proto 枚举、`product:category`、菜单与模板目录承担 |
| 系统配置（运行参数在线修改） | 已由部署配置、`SecurityPolicy`、`feature_overrides`、`quota_overrides` 承担 |
| 菜单、套餐在线编辑 | 菜单与权限码的对应由 `TestMenusReconcileWithProto` 在构建时保证，在线编辑会失去它。个别租户的功能与配额用两个 overrides 字段调整 |
| 服务启动时注册权限目录（iam.md Q9） | 会引入滚动升级期间的版本仲裁和启动依赖，收益只是少改一个文件 |
| 按邮箱、手机号跨租户登录（ADR-0025） | 没有需求，且需要平台级路由表 |
| 可信设备（一段时间内免第二步） | 刷新本来就不要求第二步。增加它等于增加一类长期凭据 |
| OIDC 后向注销 | 以表单正文投递，apigw 不接受，也覆盖不了「身份源停用账号但不通知」。改用会话最长时长限制 |
| 短信、邮件验证码、WebAuthn | 等保要求由 TOTP 满足，短信与邮件会让登录依赖外部渠道 |
| Excel 导出 | 审计的 JSON 列会超过单元格长度上限，且需要新增依赖 |
| 单台设备、产品等其他资源的授权 | 为一台设备建一个静态分组即可，product 不受数据范围约束 |
| 应用负责人调部门时复核应用权限（docs/0033） | `UserUsecase.lockTargetDepartment` 已要求目标部门对操作者可见，操作者也得不到应用凭据 |

前三行改变总体设计 §6 的验收清单，依据为[契约](p4-contracts.md)第 13 节 Q8。租户注销的跨服务流程（含 e2e 租户清理）见[清理与注销](p4-purge.md)，套餐数值见[配额与计量](p4-quota.md)，客户层级在 P7。

## 4. 架构

图中只画 P4 新增或改动的部分。实线为同步调用，虚线为事件或后台任务。

```mermaid
flowchart LR
  subgraph north["北向"]
    CON["控制台"]
    GW["apigw"]
  end
  subgraph core["iam 主单元"]
    AUTH["登录与会话<br/>两步验证、外部登录"]
    ORG["用户、角色、三员<br/>资源授权、身份源"]
    TASK["任务执行<br/>导入、两种导出"]
    LEAD["选主任务<br/>封口、复核、目录核对、到期授权"]
  end
  subgraph out["iam-egress 单元"]
    EG["OIDC 与 LDAP 客户端<br/>pkg/egress"]
  end
  subgraph store["存储"]
    PG[("PostgreSQL iot_iam")]
    VK[("Valkey<br/>iot:iam:mfa、oidc")]
    S3[("SeaweedFS<br/>exports、archive")]
    SEAL[("iot-audit-seal<br/>对象锁")]
  end
  BUS[["JetStream<br/>DOMAIN、AUDIT、TASKS"]]
  IDP["企业身份源"]
  DEV["device"]
  NOT["notify"]
  SVC["其他服务<br/>pkg/grpcx 失败审计"]
  CON --> GW
  GW --> AUTH
  GW --> ORG
  AUTH --> PG
  AUTH --> VK
  ORG --> PG
  AUTH -->|"gRPC，仅 iam 身份"| EG
  LEAD -->|"gRPC"| EG
  EG -->|"TLS，受控出站"| IDP
  DEV -->|"ResolveResourceGrants"| ORG
  ORG -.->|"credential_changed、permission.changed"| BUS
  BUS -.-> NOT
  SVC -.->|"audit.svc.entity.failed"| BUS
  BUS -.->|"iam-audit"| PG
  TASK --> S3
  LEAD --> PG
  LEAD --> S3
  LEAD --> SEAL
```

| 单元 | 职责 | 副本与资源 | 说明 |
|---|---|---|---|
| `iam` | 现有职责加本文全部业务能力 | 3 副本，2 核 / 1 GiB（不变） | 新增依赖：对象存储、`TASKS` 流、`iam-egress` |
| `iam-egress` | 只做四个内部方法的外部访问 | 2 副本，250m / 256 MiB 起 | 与 iam 同一镜像，`units=egress`。不注入 PG、NATS、Valkey、KMS 与令牌签发密钥，配置校验发现其中任一项即拒绝启动 |

`iam-egress` 沿用 `notify-egress` 的形式（`services/notify/server/egress.go`），差别是登录需要同步应答，所以它是 gRPC 服务端，由 iam 主动调用。这是 iam 第一次作为调用方，因此为 iam 单独配置一把内部主体令牌密钥（主体类型 SERVICE、服务名 `iam`），`iam-egress` 只信任这一个 kid，受众固定为 `iot-internal-iam-egress`。其他服务的令牌即使泄露也不能驱动出站访问。

选型与取舍的完整理由在三份 ADR 中，本文只写实现所需的规则。

## 5. 关键流程

### 5.1 本地口令登录的第二步

```mermaid
sequenceDiagram
  autonumber
  participant C as 控制台
  participant I as iam
  participant V as Valkey
  participant P as PostgreSQL
  C->>I: Login（租户、用户名、口令）
  I->>I: authenticate（限流、锁定、验证码、口令、白名单，不变）
  I->>P: 读 user_mfa 与角色权限，得出是否需要第二步
  alt 未绑定且不要求
    I->>P: openSession，锁内再查 user_mfa，仍无绑定才写入，方法为 pwd
    I-->>C: tokens
  else 已绑定或必须绑定
    I->>V: 写挑战（TTL 300 秒，5 次）
    I->>P: 登录日志 mfa_challenge
    I-->>C: mfa_challenge，无 tokens
    opt 必须绑定而未绑定
      C->>I: StartLoginMfaEnrollment
      I->>V: 挑战内写入密钥密文
      I-->>C: secret 与 otpauth_uri
    end
    C->>I: VerifyLoginMfa 或 CompleteLoginMfaEnrollment
    I->>V: 原子扣减一次并读取挑战
    I->>I: 解密 TOTP 密钥（事务外），计算命中的时间步
    I->>P: 事务：锁用户与 user_mfa，复核后推进时间步，写会话，清零失败计数
    I->>V: 删除挑战
    I-->>C: tokens（绑定时另返回 10 个恢复码）
  end
```

**挑战**

- `challenge_token` 形如 `mc1.<tenant32>.<43 位 base64url>`，随机部分 256 bit。Valkey 键为 `iot:iam:mfa:{tenant32}:{SHA-256(令牌)}`，令牌原文不落任何存储。它不是访问令牌，apigw 不识别。
- 值为一个哈希：`user_id`、`credential`（口令哈希的 SHA-256，外部登录为 `user_identity.id`）、`client_ip`、`method`（`pwd`、`ldap`、`oidc`）、`provider_id`、`left`（剩余次数）、`secret_cipher` 与 `key_version`（仅绑定中）、`expire_at`。
- 库内口令哈希的参数低于当前配置时，第一步通过后、写入挑战之前先以单独的事务提交按当前参数重算的哈希，条件是库内仍为原哈希，`credential` 取提交后的哈希摘要。第二步没有口令明文，只能在这里升级。不需要第二步的登录仍在 `openSession` 中升级。
- 每次提交先执行 Lua：键不存在返回过期，否则 `left` 减 1，减到负数时删键并返回过期。并发提交因此合计不超过 5 次。
- 来源 IP 与创建时不同即作废。来源 IP 只采信 apigw 附带的客户端信息，两步使用同一判断。
- Valkey 不可用时返回 `UNAVAILABLE`。不允许退回单因素，否则打断 Valkey 就能绕过第二步。

**时间步与重放**

- TOTP 参数固定为 HMAC-SHA1、6 位、30 秒、前后各容忍 1 步，密钥 20 字节随机。这是通用验证器应用都支持的组合。算法用标准库实现，放在 `pkg/crypto`，返回命中的时间步。
- 事务内按 `tenant FOR SHARE` → `iam_user FOR UPDATE` → `user_mfa FOR UPDATE` 加锁，先复核租户、用户状态、口令哈希摘要与 `user_mfa.revision`，再执行 `UPDATE … SET last_used_step = $step WHERE last_used_step < $step`。影响 0 行说明该验证码已用过，按验证失败处理。
- 外部登录没有口令摘要可比，改为在锁 `iam_user` 之前对 `identity_provider` 取共享锁，核对身份源仍为 `enabled`，并核对挑战记录的 `user_identity` 仍存在且属于该用户。任一项不符返回 `MFA_CHALLENGE_INVALID`。否则在两步之间解除关联或停用身份源后，旧挑战仍能换到会话。
- 事务提交后删除挑战。删除失败不影响结果：同一验证码已不能重用，挑战 5 分钟内过期。

**失败计数**

- 口令正确只证明第一步，不清零登录失败计数。只有会话创建成功才清零。否则知道口令的攻击者可以用第一步反复清零，无限次猜验证码。
- 验证码错误计入现有的登录锁定计数（`recordFailure`），登录日志 `failure_reason=mfa_invalid`。`services/iam/internal/data/security_sample.go` 的失败原因白名单同步增加该值。
- `user_mfa.failed_count` 记录连续失败，验证失败时加一并提交，成功后清零，达到 20 次后 TOTP 一律判错，只接受恢复码或管理员重置。连续 20 次随机猜中的概率约为 20 × 3 ÷ 10⁶ = 0.006%。NIST SP 800-63B 对此类验证器的上限是连续 100 次。

**过期改密**：`ChangeExpiredPassword` 复用同一流水线。已绑定的用户须在请求中带 `mfa_code`，口令正确而缺少验证码时返回 `MFA_REQUIRED`，口令错误仍返回 `LOGIN_FAILED`。必须绑定但尚未绑定的用户，先以新口令哈希的摘要写好挑战，再提交改密事务，响应只含 `mfa_challenge`。改密事务失败时删除挑战。

### 5.2 哪些用户必须启用，绑定与恢复

- `SecurityPolicy.mfa_policy.enforcement` 取 `ADMINS`（默认）或 `ALL`。平台租户固定为 `ALL`。租户不能关闭管理员的要求。
- 「管理员」按有效权限判断：角色权限并集命中 `iam` 模块任一动作不是 `read` 的公开权限码，或 `iam:auditLog:read`，或通配 `*`。自定义角色同样适用。
- 已自愿绑定的普通用户登录时也需要第二步。应用主体（AK/SK）不适用。
- 不设宽限期。必须绑定的用户在登录过程中直接完成绑定，不会被拒之门外。
- **刷新时复核**：`RefreshToken` 已经重新读取角色。用户此时被要求启用而会话的 `auth_methods` 不含 `mfa`，返回 `MFA_REQUIRED` 并保留会话记录，客户端重新登录。因此改角色、改策略的各条路径都不需要额外处理，最迟一个访问令牌寿命（默认 15 分钟）后生效。
- 访问令牌的 `amr` 改为取自 `session.auth_methods`。取值为 `pwd`、`ldap`、`oidc`、`otp`、`mfa`。用恢复码完成时写 `mfa`，不写 `otp`。
- 恢复码为 10 个，每个 16 位 base32（80 bit 随机），库内存带用途前缀的 SHA-256，用一个删一个，只在生成时显示。熵足够高，不需要慢哈希。
- 自助方法在 `AccountService`：查询、开始绑定、完成绑定、停用、重新生成恢复码。停用与重新生成须同时提供口令和验证码。没有本地口令的用户改为要求当前会话创建不超过 10 分钟，否则返回 `REAUTHENTICATION_REQUIRED`。被策略要求的用户不能停用。
- 管理员重置：`ResetUserMfa` 清空绑定并吊销该用户全部会话，按现有 `CheckManageUser`（`ManageFull`）判断，系统管理员因此不能重置安全管理员与审计管理员。`padm` 自救用 `iam user reset-mfa`，与现有 `iam user unlock` 相同方式执行并写平台审计。
- 绑定、重置、停用、使用恢复码、重新生成恢复码都发布 `dom.iam.user.credential_changed`，由 notify 写入本人站内信。
- 剩余风险：首次绑定时，知道口令的人可以抢先绑定。缓解措施是绑定后立即通知、管理员可按 `mfa_enrolled=false` 列出未绑定的管理员、平台租户同时要求 IP 白名单。

部署开关 `mfa.enforce` 默认 `true`，生产环境设为 `false` 时拒绝启动。它只供本地与端到端测试环境使用。

### 5.3 OIDC 登录

```mermaid
sequenceDiagram
  autonumber
  participant B as 浏览器与控制台
  participant I as iam
  participant V as Valkey
  participant E as iam-egress
  participant X as 企业身份源
  B->>I: StartOidcLogin(tenant, provider)
  I->>E: GetOidcMetadata
  E->>X: 读取发现文档（缓存 10 分钟）
  I->>V: 保存 provider、nonce、code_verifier、绑定值摘要（10 分钟）
  I-->>B: authorization_url 与 browser_binding
  B->>X: 用户在身份源完成认证
  X-->>B: 回跳到控制台固定地址，带 state 与 code
  B->>I: CompleteOidcLogin(state, code, browser_binding)
  I->>V: GETDEL 取出状态，核对绑定值
  I->>E: ExchangeOidcCode（含 client_secret、code_verifier、nonce、required_claim）
  E->>X: 换取令牌并取 JWKS
  E->>E: 校验签名、issuer、aud、exp、nonce
  E-->>I: subject、用户名、显示名、邮箱、命中的组、amr
  I->>I: 账号匹配或开通，再走第 5.1 节的第二步
  I-->>B: tokens 或 mfa_challenge
```

- 只支持授权码加 PKCE S256。`state` 为 256 bit 随机值并携带租户段，回调不必再带租户编码。状态只能取出一次。
- `browser_binding` 由控制台保存在同一浏览器会话，防止攻击者把自己的 `state` 与 `code` 塞给受害者。
- 回调地址取部署配置，不接受请求传入。`issuer` 必须是 `https`，发现文档中的值必须与配置逐字节相同。
- 接受的 id_token 签名算法为 RS256、PS256、ES256、EdDSA。go-oidc 不校验 nonce，由 `iam-egress` 自行比较。
- 授权成功后重新判断租户状态、用户状态与登录 IP 白名单，条件与本地登录相同。本地登录在同一处还判断口令过期与强制改密，外部登录（OIDC 与 LDAP）不判断这两项，响应中的 `password_expire_time` 留空，因为没有使用本地口令。
- 身份源设置 `trust_idp_mfa=true` 且 id_token 的 `amr` 含 `mfa` 时，会话记为已完成第二步。其他情况按第 5.1 节继续要求 TOTP。该开关默认关闭。
- `code` 换取失败、超时、`iam-egress` 不可用都要求用户从头再来，不自动重试：授权码只能用一次。

### 5.4 LDAP 登录

`LoginWithLdap` 是独立方法，不在 `Login` 里自动尝试，避免本地口令错误后把口令再发往外部目录。它复用 `authenticate` 的来源限流、按登录名的失败计数、锁定、验证码、白名单与登录日志，只把口令校验替换为 `VerifyLdapCredential`。

1. 空口令在 iam 直接拒绝。目录服务器会把空口令绑定当作匿名绑定而返回成功。
2. `iam-egress` 以服务账号绑定，用 `ldap.EscapeFilter` 处理用户名后按 `user_filter` 搜索，要求恰好 1 条，再以该条目的 DN 与用户口令绑定。
3. 搜索不到时用同一 `base_dn` 下的随机 DN 再绑定一次，使耗时接近，两种情况都返回 `LOGIN_FAILED`。
4. 只允许 `ldaps://` 或 StartTLS，TLS ≥ 1.2，可配置 CA。不跟随 referral。
5. `subject` 取不可变属性：AD 用 `objectGUID`，其他目录用 `entryUUID`。DN 与登录名会变化，不能作标识。
6. 目录不可用，或整次校验超过 3 秒，返回 `IDENTITY_PROVIDER_UNAVAILABLE`，不计入失败次数。

### 5.5 账号匹配、开通与离职同步

登录成功后按 `(tenant_id, provider_id, subject)` 查 `user_identity`：

| 情况 | 处理 |
|---|---|
| 已关联且用户为 active | 登录，按组映射同步角色 |
| 已关联但用户被禁用或已删除 | `USER_DISABLED`。删除用户时保留关联，否则下次登录会自动重建账号 |
| 未关联，`auto_provision=false` | `IDENTITY_NOT_LINKED` |
| 未关联，`auto_provision=true` | 在一个事务内核对限额并建用户、角色绑定与关联，用户名取规范化后的 `preferred_username` 或目录登录名 |
| 开通时用户名已被占用或不符合格式 | `IDENTITY_USERNAME_CONFLICT`，不合并账号 |
| 同一人并发首次登录 | 唯一约束使后到者整体回滚，随后按已关联重试一次 |

- 身份源可以任意填写邮箱与用户名，按它们合并等于允许身份源接管现有账号，所以不提供。绑定现有账号只有一条路径：本人已登录，重新验证口令与第二步后发起关联。管理员可解除关联，对已删除的用户同样可用，解除后该人员可重新开通。
- OIDC 开启自动开通时必须设置 `required_claim`（例如 `hd` 等于公司域名，或 `groups` 包含某个组），登录与开通都会核对。公共身份源的任何人都能通过签名校验，缺少该条件会让外部人员自行开通账号。
- 外部开通与导入的用户 `password_hash` 为空字符串，表示没有本地口令。本地登录遇到空值走 `DummyHash`，耗时与口令错误一致。不改该列的 NOT NULL，避免旧副本扫描失败。
- **角色同步**：`role_binding.source_provider_id` 非空表示来自身份源。登录时只增删来源为该身份源的绑定，不动人工分配的角色。映射结果与现有绑定相同时不加锁不写入。有变化时在创建会话之前用单独的事务，按 `AssignUserRoles` 的锁顺序执行并递增 `authz_version`。会话事务已先锁 `tenant`，再去取 `tenant_setting` 会与停用租户互相等待。是否需要第二步按同步之后的角色判断，令牌也取同步之后的角色。会移除最后一名系统管理员时保留该绑定并计数。
- 身份源映射的角色须通过可授予性校验与第 5.6 节的互斥校验，不能映射到安全类或审计类角色。被映射引用的角色不能删除，也不能改成这两类。
- 安全管理员、审计管理员只能本地登录。平台租户不能配置身份源。否则控制身份源的系统管理员可以冒充另外两员，外部系统可以成为平台超级管理员的信任来源。
- **会话时长**：外部登录的会话绝对有效期取策略值与 `max_session_duration`（默认 12 小时）的较小者。刷新时核对身份源仍为 `enabled`。OIDC 没有通用的账号查询接口，离职后的访问以此为上限，紧急情况由管理员禁用用户。
- **LDAP 核对**：选主任务每小时对每个启用的 LDAP 身份源分批（每批 ≤ 500）查询已关联用户。条目不存在，或 AD 的 `userAccountControl` 标记停用时，调用现有禁用流程并写 `directory_disabled_at`。仍存在的用户同时按组映射同步角色。单轮将禁用的人数超过该身份源关联用户的 10% 且多于 10 人时，整轮不执行并告警，避免目录故障或配置写错造成全员停用。查询失败视为本轮未完成，不作任何禁用。对象是最后一名系统管理员时跳过并计数。条目重新出现时不自动启用，由管理员处理。

### 5.6 三员互斥与任免

每个主体的角色权限并集最多命中下表一类。只有 `platform_super_admin` 自身例外。

| 类别 | 命中条件（公开权限码与角色模式匹配） | 对应模板 |
|---|---|---|
| 系统类 | `iam` 模块中 `user`（除 `read`、`unlock`、`forceLogout`）、`role`、`department`、`app`、`accessKey`、`identityProvider`、`resourceGrant`、`userImportTask`、`tenant` 的非 `read` 动作 | `tenant_admin`、`platform_operator` |
| 安全类 | `iam:securityPolicy:update`、`iam:officer:appoint`、`iam:officer:dismiss` | `tenant_security_admin` |
| 审计类 | `iam:auditLog:read`、`iam:auditLogExportTask` 的任一动作 | `tenant_auditor`、`platform_auditor` |

- 现有 `CheckAssignRoles` 只收到新增的角色，不能用于互斥判断。新增 `CheckSeparationOfDuties(finalRoles)`，输入是变更后的完整角色集合。调用位置：`AssignUserRoles`、`CreateUser`、`BatchCreateUsers`、用户导入、`CreateRole`、`UpdateRole`、应用角色、身份源映射与登录时的角色同步。
- 单个自定义角色跨两类时拒绝保存。角色更新使某个已绑定主体变为跨类时也拒绝，返回受影响主体数。
- 升级前已存在的跨类绑定不自动拆除，否则可能让租户失去管理员。`iam sod list` 只读列出，下一次修改该主体的角色时必须消除。
- **任免权限使用独立资源 `iam:officer:{appoint,dismiss}`，只放入安全管理员模板。** `tenant_admin` 与许多自定义角色持有 `iam:user:*`，如果把任免放在 `iam:user` 下，系统管理员会自动获得任免权，三员分立即失效。

`AppointUserOfficer(name, officer)` 的规则：

1. 调用方持有 `iam:officer:appoint` 且数据范围为 ALL，目标为本租户 active 用户，不能是调用者本人。平台租户返回 `PLATFORM_TENANT_PROTECTED`。
2. 目标没有任何外部身份关联，目标现有角色加上该员角色不跨类。
3. 事务内：加角色绑定，重置为随机临时口令并要求改密，清空 `user_mfa`，吊销全部会话，写审计与 `credential_changed`。响应一次性返回临时口令。
4. 对已经担任同一职务的用户再次调用，效果是重新签发凭据。

任命必须重置凭据：账号由系统管理员创建，他知道初始口令，不重置就等于系统管理员持有安全管理员的登录方式。

剩余风险：任命者持有新的临时口令，可以抢在本人之前改密并绑定验证器，从而以被任命者的身份登录。缓解措施是任命写审计并发 `credential_changed` 通知，操作手册要求被任命者当面领取临时口令并立即改密、绑定。被抢先登录的表现是临时口令失效，此时由另一名安全管理员或平台管理员重新任命，原有会话随之吊销。

`DismissUserOfficer` 移除绑定并吊销会话，不能操作自己，不能免去最后一名 active 安全管理员（`OFFICER_LAST_SECURITY_ADMIN`）。并发免职由 `tenant_setting` 行锁串行化。

开通租户时可一并给出 `initial_security_admin` 与 `initial_auditor`，`tenant_provision.go` 的 `provision` 已支持多个初始用户。已有租户由 `padm` 代租户完成第一次任命。

### 5.7 资源授权

```mermaid
sequenceDiagram
  autonumber
  participant U as 用户
  participant S as command 等服务
  participant D as device
  participant K as pkg/iamclient 缓存
  participant I as iam
  U->>S: 对设备 X 下发指令
  S->>D: TargetScope（范围、subject、role_codes、action=control）
  D->>D: 按数据范围判断
  alt 范围内可见
    D-->>S: 设备
  else 范围外
    D->>K: 取该主体的授权
    opt 未命中或版本已变
      K->>I: ResolveResourceGrants
      I-->>K: 授权列表与 resource_grant_version
    end
    D->>D: 设备属于被授权且含该动作的静态分组
    D-->>S: 设备，或 DEVICE_NOT_FOUND
  end
  Note over I,K: 授权变化经 permission.changed（core 广播）使缓存失效
```

- 授权由「主体（用户或角色）、静态分组、动作集合、到期时间」构成，只放宽数据范围，不授予功能权限。调用仍须持有对应权限码。
- 创建与撤销要求数据范围为 ALL。每个主体最多 50 条，每个租户最多 500 条，在 `tenant_setting` 行锁内计数后判断，超过返回 `PRECONDITION_FAILED`（metadata `limit`），与现有角色数上限相同。授权没有更新接口，修改等于删除后重建。
- iam 不核对分组是否存在，因为 iam 不反向依赖 device。device 只认本租户存在的静态分组，其余忽略并计入 `iot_device_resource_grants_ignored_total`。控制台从分组列表中选择。

动作对应关系。未列出的操作一律不参与授权，继续按原有数据范围判断：

| 动作 | 覆盖的操作 |
|---|---|
| `read` | `GetDevice`、`ListDevices`、`SummarizeDevices`，设备的属性、事件、状态、日志、轨迹查询，`GetDeviceSession`，指令、告警、影子、拓扑、证书的查看，规则执行、动作记录与其归档的查看，设备文件的查看与下载，push 订阅 |
| `update` | `UpdateDevice`（修改 `department` 除外） |
| `control` | `EnableDevice`、`DisableDevice`、`DebugDevice`、`DisconnectDeviceSession`、四种指令、影子期望值写入 |

不参与授权的操作包括：创建与删除设备、改部门、密钥查看与重置、证书签发与吊销、拓扑的挂载与解除、设备文件删除、OTA 模块版本查看、原始报文重算、分组管理、广播、Jobs 与 OTA 的目标（任务按创建者的数据范围长期执行，见 [Jobs](p4-jobs.md)），规则与绑定的保存，以及现有要求 `DATA_SCOPE_ALL` 的规则发布、告警策略与导出。

设备既不在数据范围内、授权也不含该动作时，各服务返回自己已发布的「设备不可见」原因，与设备不存在时逐字段相同：device 为 `DEVICE_NOT_FOUND`，command 为 `COMMAND_DEVICE_NOT_FOUND`，data 为 `DATA_DEVICE_NOT_FOUND`，pki 为 `PKI_DEVICE_NOT_FOUND`，connector 为 `DEVICE_SESSION_NOT_FOUND`，ota 为 `OTA_DEVICE_NOT_FOUND`。以告警、规则执行等自身资源为对象的方法返回该资源的 `*_NOT_FOUND`。按范围过滤的列表不报错，只是不包含这些设备。

**阻止借分组成员扩大授权**：分组在租户内共享，数据范围受限的用户现在可以增删对自己可见的设备。如果分组已被授权给别人，这个用户就能把自己的设备开放给对方，或改变授权内容。因此：

- 分组被任何未过期授权引用时，`AddDeviceGroupDevices` 与 `RemoveDeviceGroupDevices` 要求调用者数据范围为 ALL，否则返回 `DEVICE_GROUP_GRANTED`。
- `DeleteDeviceGroup` 在分组仍被引用时返回 `DEVICE_GROUP_IN_USE`，先撤销授权再删除。因此不需要清理残留授权的对账任务。
- 两处都用 `ResolveResourceGrants` 按 `resource_names` 反查，不经缓存。检查与随后创建授权之间的并发不加跨服务锁：授权人创建时看到的是当时的成员，分组 ID 也不复用。

**版本与缓存**

- `tenant_setting.resource_grant_version` 在创建、撤销、到期清理时与数据同事务递增，经 `dom.iam.permission.changed` 广播，原因 `REASON_RESOURCE_GRANT_CHANGED`。不递增 `perm_version`，不影响任何令牌。`pkg/iamclient/lease.go` 的授权租约忽略这一原因，否则一次授权变化会使该租户全部 P3 长期自动化重新复核。
- 缓存键为（租户、主体、角色编码集合的摘要），有效期取 5 分钟与最早到期时间的较小者，LRU 上限 1 万，读取时再过滤已到期项。广播丢失时最迟 5 分钟生效。
- iam 不可用且没有可用缓存时返回 `UNAVAILABLE`。不能当作没有授权，否则列表会悄悄少返回设备。
- 到期授权由选主任务每 5 分钟清理并递增版本。push 只在版本变大时重新解析可见设备，没有这一步就会在到期后继续推送。

**查询形态**：在 100 万设备的租户上实测（PostgreSQL 17.11，三种部门集合，授权组 100、1 万、10 万台，列表与计数共 18 组），把条件写成 `OR EXISTS` 时计数最慢 842 ms，写成分支 `UNION` 时最慢 174 ms、多数低于 60 ms。所以：

- 列表与计数：部门分支与授权分组分支各自按 `(created_at, id)` 排序并取 `offset + limit` 行，再 `UNION` 去重后截取。没有授权时不拼接，现有执行计划不变。
- 按 ID、按名称的查询：使用 `EXISTS`。500 个 ID 实测 1.0 ms。

各服务要改的位置：connector 去掉 `internal/data/management/targets.go` 中 `f.MatchesNothing()` 的提前返回，没有部门但有授权的用户目前会被误拒。connector、push、command、data、alarm、pki、rule 在构造 `TargetScope` 处填写三个新字段。rule 只使用 `READ`，在两处填写：`internal/data/access_scope.go` 解析执行与动作记录的设备，`internal/service/records.go` 向 data 查询归档。前者的 `Visible` 同时用于核对规则引用的设备，因此动作由调用方给出：查询执行、归档及其所属规则时填 `READ`，保存规则与绑定时不填，否则只有查看授权的用户可以把范围外的设备写进规则。data 收到内部请求中的 `TargetScope` 时，把三个字段原样传给 device。规则动作与巡检固定为 ALL，不填。command 对单设备解析的 10 秒缓存键、device `ResolveDeviceTargets` 的分页摘要都要包含新字段。按分组或动态条件展开目标时不填 `action`，不参与授权。

### 5.8 用户导入

流程、可见性、取消、下载规则与[设备导入](device.md)相同（`pkg/lro` 分步执行，步骤消息经 outbox 与任务检查点同事务提交），以下是 iam 的不同之处：

- 源文件 CSV，UTF-8，≤ 5 MiB，≤ 1 万行，列固定为 `username, display_name, email, phone, department_path, role_codes`。没有口令列，明文口令不进对象存储。
- 首步解析后逐行加密写入 `user_import_row`，随后删除源文件，因为其中含邮箱与手机号。每步处理 ≤ 500 行。
- 按行部分成功。每一步开始时以创建者**当前**的权限复核：创建者被禁用或失去 `iam:userImportTask:create` 时任务失败。每行执行与 `CreateUser` 相同的部门可见、可授予性、互斥与用户名唯一校验。
- 一步的用户、角色绑定、行状态、检查点在同一事务提交。限额不足时该步整体不写入，任务以 `QUOTA_EXCEEDED` 结束，已建用户保留并列在 `result.csv`。
- `failures.csv` 只含行号、用户名与原因，不回写邮箱、手机号。单元格按 SEC-65 转义。
- 导入的用户没有本地口令。首次登录走身份源，或由管理员调用 `BatchResetUserPasswords`（≤ 100）取得一次性临时口令。

### 5.9 审计与登录日志导出

- `CreateAuditLogExportTask`、`CreateLoginLogExportTask` 的过滤条件与对应列表接口一致，时间范围必填且 ≤ 31 天，结束时间不晚于当前。
- 首步按同一条件计数，超过 100 万行以 `LOG_EXPORT_TOO_LARGE` 失败并提示缩小范围。之后每步以 `(created_at, id)` 键集读取并格式化到约 8 MiB，上传为一个 multipart 分片（S3 要求除最后一片外不小于 5 MiB，与 device 的 `ExportPartBytes` 相同），检查点保存上传 ID、分片 ETag 与游标。
- 重投同一步会以相同分片号覆盖上传，不会重复行。取消与失败时中止 multipart。
- 产物为不压缩的 `result.csv`，审计的前后值列为 JSON 文本，按 SEC-65 转义。
- 导出范围以任务创建时的条件为准，创建之后才到达的更早记录不保证包含。
- 导出本身是敏感读取，创建与下载都写审计。文件 7 天后由每日清理任务删除。

### 5.10 审计封口、复核与归档

```mermaid
sequenceDiagram
  autonumber
  participant L as 选主任务 log-seal
  participant P as PostgreSQL
  participant S as iot-audit-seal
  participant K as Loki
  L->>P: 读最近一条 seal_manifest，得到下一个待封口小时 H
  Note over L: 当前时间晚于 H 结束 5 分钟才开始
  loop 每个租户，两类日志
    L->>P: 按 (received_at, id) 顺序读取窗口内的行，计算摘要
    L->>P: 插入 log_seal，已存在则比较摘要
  end
  L->>L: 生成清单（内容确定，含上一份清单的 SHA-256 与本小时完成的归档摘要）
  L->>S: PUT，If-None-Match 为星号
  L->>S: HEAD，核对锁模式为 COMPLIANCE 与到期日
  L->>P: 插入 seal_manifest
  L->>K: 结构化日志：窗口、对象键、清单 SHA-256
```

- **窗口**：UTC 整点小时。`audit_log` 按 `received_at`，`login_log` 按 `created_at`（由 iam 写入时取时钟）。查询同时带 `created_at` 条件：下界为窗口起点减 `audit.max_age`，上界为窗口终点加 5 分钟，最多涉及 3 个月分区。
- **起点**：还没有任何清单时，从启用封口时的当前小时开始。更早的行没有封口，`iam audit verify` 对这段范围返回「未封口」，不当作异常。
- **封口延迟 5 分钟**：写入方必须在取得 `received_at` 后 2 分钟内提交，超过则重新取时钟再写。`iam-audit` 的处理时限远小于此值。
- **行摘要**：SHA-256，输入为版本前缀加固定顺序的全部列，每列为 4 字节长度加内容，空值用单独的长度标记，时间为 UTC 微秒，`jsonb` 取 PostgreSQL 的文本输出。窗口摘要是对依次拼接的行 ID 与行摘要再取 SHA-256。`log_seal.format_version` 记录编码版本，以后增加列时升版本，旧窗口按旧版本复核。
- **清单**：`iot-audit-seal/audit-seal/{yyyy}/{mm}/{dd}/{hh}.json`。只含租户 ID、行数、摘要、归档对象摘要与上一份清单的哈希，没有日志内容与个人信息，因此可以锁定。没有记录的小时也写清单，使链条连续。内容按租户 ID 与日志类型排序且不含生成时间，重复生成得到相同字节。桶复制到独立备份域。对象锁不能事后启用，因此恢复时写入新建并启用对象锁的桶，再对全部范围执行 `iam audit verify`，步骤见[部署与运维](p4-operations.md)第 6.3 节。
- **对象锁**：桶在创建时启用锁，并设置默认保留 `COMPLIANCE`，天数由部署给出。实测 SeaweedFS 4.52 中只有读写动作的身份**带锁头写入会被拒绝**，依赖桶默认值则写入成功并自动带保留。`iot-iam` 不能修改保留期或桶的锁配置。
- **复核**：选主任务每天复核最近 24 小时的全部窗口和历史窗口的 1/90，`iam audit verify --from --to [--tenant]` 可复核任意范围。步骤：列举清单对象的版本，读取内容，核对清单之间的哈希链，重算窗口摘要并与清单、`log_seal` 三方比较。重算覆盖全部租户，不只是清单中出现的租户：清单没有条目而数据库中有行，说明封口后插入了记录。
- **同键多版本就是告警**：无条件覆盖会产生新版本，不带版本号的删除会产生删除标记，两种情况锁定的原版本都还在。正常写入只产生一个版本，所以多于一个版本或出现删除标记都按篡改处理，并以最早版本作为比较依据。
- **可复核的下界**为「最早仍挂载分区的起点 + `audit.max_age`」。更早的窗口对应的行可能已随分区归档，只核对清单链与归档对象的摘要。

| 中断位置 | 恢复后的结果 |
|---|---|
| 部分租户摘要已写入 | 重算并比较，相同则继续。不同说明窗口封口后行有变化，告警并停止推进 |
| 清单已写入对象存储，`seal_manifest` 未提交 | 条件写返回 412，读取最早版本比较字节，相同则补写 `seal_manifest` |
| 对象存储不可用 | 停在该小时，恢复后按顺序补齐。超过 3 小时告警 |
| 失去选主 | 每个租户事务前核对租约，新 leader 从同一小时重做 |
| 数据库恢复到较早时间点 | 恢复点之后的小时已有锁定的清单，重算结果与它不同，停止推进并告警。核对原因后按第 6 节登记，以锁定的清单为准继续 |

局限有三点，须写入运维手册：封口之前约 1 小时内的改动查不出；能直接访问 SeaweedFS filer、卷服务器或磁盘的人可以绕过 S3 层（实测直接删除 filer 路径会让锁定版本消失），所以这些端口不得对业务网络开放；同时控制数据库、对象存储与日志平台的人可以改写全部证据。清单哈希写入 Loki，目的就是让前两者之一失守时仍能发现。

**归档**：`PartitionSpec.BeforeDrop` 在分区分离后、删除前执行。

1. 迁移账号是分区所有者。对已分离的分区执行 `NO FORCE ROW LEVEL SECURITY`，所有者即可一次读取全部租户，应用账号仍受行级安全约束（PostgreSQL 17.11 已实测）。
2. 按 `(tenant_id, created_at, id)` 顺序读取，每个租户写一个对象 `iot-archive/{tenantId}/iam/{表}/{YYYYMM}.ndjson.gz`，并计算 SHA-256。
3. 每个对象写入后 HEAD 核对大小，在 `log_archive` 记录行数、大小与摘要。全部租户行数之和必须等于分区总行数。
4. 全部成功后返回，分区才被删除。任一步失败返回错误，分区保留。下一轮跳过已在 `log_archive` 登记且对象大小相符的租户，只补写其余租户。已登记的对象不重写，因为它的摘要可能已进入清单，而压缩结果的字节随程序版本变化，重写会被复核误报为篡改。
5. 归档对象的摘要进入登记时所在小时的清单。归档保留期到期后，由选主任务按 `log_archive` 逐行删除对象与登记，不列举前缀，因此不会触及 `iot-archive/{平台租户 ID}/iam/purge/` 下永久保留的清除证明。
6. 只有常驻进程的 `partman.iam` 分离和删除过期分区。`iam migrate` 末尾的分区维护没有对象存储凭据，`audit_log`、`login_log`、`log_seal` 的 `Retention` 传 0，只预建分区。否则发布时的迁移作业会不经归档直接删除过期分区。

### 5.11 失败操作审计

`pkg/grpcx` 的拦截器顺序为恢复、指标、访问日志、错误映射、`unaryAuth`、参数校验、服务自带拦截器、处理函数。服务自带拦截器看不到鉴权拒绝，所以在 `ServerDeps` 增加回调 `OnFailure func(ctx context.Context, method string, req any, err error)`，由 `unaryAuth` 调用，每个请求最多一次：

- 鉴权或之后的环节返回错误时，以带有主体的 ctx 调用。
- 处理函数 panic 时，由 `unaryAuth` 的 defer 发现调用没有正常返回，以 `INTERNAL` 调用。它不执行 `recover`，panic 继续传到最外层的恢复拦截器，现场日志与响应不变。恢复拦截器持有的是认证之前的 ctx，取不到主体，因此不在那里调用。
- 回调不能改变响应，自身 panic 被捕获并计数。

`pkg/audit.FailureRecorder` 实现该回调：

1. 只处理声明 `audit: true` 的方法，以及已认证的 USER 与 APP 主体。未认证请求与匿名方法没有可信租户，只留在访问日志、指标与登录日志。SERVICE 主体不带租户，它被拒绝说明部署配置有误，只记日志与指标。
2. 只记 `PERMISSION_DENIED`、`NOT_FOUND`、`FAILED_PRECONDITION`、`INTERNAL`。参数错误、版本冲突、限流与超时不记。`NOT_FOUND` 要记，因为越权访问统一返回它。
3. 不记录请求体。资源名只取请求中 `name` 或 `<资源>.name` 字段，超过 512 字符截断，且须匹配该资源声明的名称格式，否则留空。
4. 入口是容量 1024 的非阻塞通道，满则丢弃并计数。
5. 按（租户、操作者、方法、原因、资源名）聚合 60 秒，写一条带 `repeat_count` 的记录。聚合表上限 4096 项，超出按丢弃处理。
6. 每副本每秒 ≤ 5 条，每租户每分钟 ≤ 60 条。攻击者可以把自己租户的额度用完，因此被丢弃的数量另以 `reason=rate_limited` 计数并告警。
7. 后台协程用 `DirectRecorder` 发布到 `audit.{svc}.{entity}.failed`，`entity` 与 `resource_type` 的取法见下。关停时限时 5 秒排空。发布失败重试 3 次后丢弃计数。
8. 同一请求已经自己记录失败时跳过，例如 [ADR-0043](../adr/0043-synchronous-audit-without-postgresql.md) 登记的同步审计方法，以及 notify 在业务事务内写失败审计的地址验证。ctx 只向下传递，外层看不到处理函数派生出的值，因此 `unaryAuth` 在调用处理函数之前把一个标记的指针放入 ctx，`pkg/audit` 的记录器在同步发布成功或写入结果为失败的记录时置位，回调读取同一指针。标记类型放在 `pkg/grpcx`，因为 `pkg/audit` 依赖它。写出同步审计之前就被拒绝的请求没有置位，仍由本组件记录。

`entity` 取权限码第二段的下划线形式，`resource_type` 为 `{svc}.iot/` 加该段的大驼峰形式，例如 `device:deviceGroup:update` 得到 `device_group` 与 `device.iot/DeviceGroup`。以下两类方法在装配时登记取值，与该方法的成功审计相同，使同一资源的成功与失败记录能用同一条件查到：

- 成功审计使用其他取值的方法，例如 `rule:action:retry` 为 `rule_action` 与 `rule.iot/RuleAction`。
- 没有权限码的自助方法：

  | 方法 | `entity` | `resource_type` |
  |---|---|---|
  | `UpdateAccount`、`ChangeAccountPassword`，P4 新增的本人第二步与身份关联方法 | `user` | `iam.iot/User` |
  | `RevokeAccountSession`、`Logout` | `session` | `iam.iot/Session` |
  | `MarkInboxMessageRead`、`DeleteInboxMessage` | `inbox` | `notify.iot/InboxMessage` |
  | `MarkMyAnnouncementRead` | `announcement` | `notify.iot/Announcement` |
  | `UpdateMyPreference`、`RequestMyAddressVerification`、`VerifyMyAddress` | `preference` | `notify.iot/MyPreference` |

装配时逐个核对本服务可能被记录的方法，缺少取值或格式不合法即拒绝启动，否则记录会在运行中被 `Entry.validate` 或 iam 的入库校验丢弃。

基线共有 242 个 `audit: true` 方法，分布在 12 个服务。其中 10 个是只接受 SERVICE 主体的内部方法，1 个是匿名的 `ChangeExpiredPassword`，不产生失败审计。scheduler 只有内部方法，不装配。其余 11 个服务与 P4 新增的 ota 在装配处传入 `FailureRecorder`。pki 的 NATS 授权是固定 subject 清单，须增加 `audit.pki.*.failed`，其余服务（含 ota 的新账号）使用 `audit.<svc>.>`，不用修改。

### 5.12 字段重加密

轮换分两层。停用旧 KEK 只需要用新 KEK 重新包装数据密钥（`rewrap`），密文不变。更换数据密钥后，新版本只对新写入生效，旧密文要重新加密（`reencrypt`），旧的数据密钥版本才不再被引用。每个持有长期密文的服务提供三个子命令，公共循环放在 `pkg/dekstore`：

| 子命令 | 作用 |
|---|---|
| `<svc> dek status` | 输出各租户最旧的 KEK 版本，以及每张密文表按 `key_version` 的行数 |
| `<svc> dek rewrap` | 用当前 KEK 重新包装数据密钥（iam 已有，其余服务按同一形式增加） |
| `<svc> dek reencrypt [--rotate]` | `--rotate` 先为每个租户生成新的数据密钥版本，再把旧密文重新加密 |

- 三个子命令都以一次性作业运行，平台连接只为该作业注入，用来列出租户与待包装的密钥，密文的读写仍用应用账号逐租户进行。rule、alarm、notify 的既有迁移撤销了平台账号对 `tenant_data_key` 的权限，三个服务各增加一个迁移，重新授予 `SELECT`。
- `--rotate` 只处理 `tenant_data_key` 中已有密钥的租户，不为已清除的租户重新创建密钥。之后先等待一个密钥缓存周期（`cache_ttl`，默认 5 分钟），否则其他副本仍会用旧版本写入。
- 重加密按租户、按主键顺序，每批 200 行。读取密钥版本小于当前版本的行，在事务外解密与加密，再以 `WHERE id = $1 AND <密文列> = $旧密文` 更新。每次加密的随机数不同，所以比较密文能发现任何并发写入，包括密钥缓存未过期的副本用旧版本写入的情况，只比较版本号会覆盖它。0 行表示业务同时改过，留给下一次执行。共用一个版本列的多个密文列（`iam_user` 的 `email_cipher`、`phone_cipher`，版本列为 `pii_key_version`）在同一条语句中一起比较和更新。中断后重跑从剩余的旧版本行继续。
- 重加密不改变 `updated_at`、`revision` 与 `updated_by`，不发布领域事件，结束时写一条平台审计。
- 只处理长期密文：iam `iam_user`、`user_mfa`、`identity_provider`、`app_access_key`，product `product`，device `device`，rule `rule_script`、`rule_state`、`rule_sink_version`、`rule_sink_credential`，notify `notify_revision`、`channel_secret`、`notify_preference`、`notify_privacy`、`notify_verification`、`notify_denial`，alarm `alarm_record`。规则输入、通知投递、`user_import_row` 等短期密文随保留期清除，`dek status` 会列出其最旧版本。
- `alarm_record` 的应用账号没有 UPDATE 权限，alarm 增加迁移，只授予 `note_cipher` 与 `key_version` 两列的 UPDATE，其余列仍不可修改。
- P4 其他专题没有新增密文列：OTA 签名私钥以文件挂载，租户 CA 只保存公开证书，影子、配置、设备文件与任务参数不加密。以后新增密文列的服务须同时登记到 `dek status`，由各服务的集成测试比对库中全部 `*_cipher` 列与登记清单（`rule_state` 的密文列名为 `snapshot`，单独登记）。
- pki 的 `pki_ca` 不使用 `tenant_data_key`，不增加这三个子命令。它的重新包装沿用 `iotctl kek rewrap --pki-dir` 与受限导入，见 [pki 设计](pki.md)与 [iotctl 手册](../ops/iotctl.md)。
- 停用旧 KEK 前，运维人员对每个服务执行 `dek status`，全部数据密钥由新 KEK 包装后，本地密钥环执行 `iotctl kek retire`，Transit 提高 `min_decryption_version`。iotctl 不持有各服务的库连接，不能代为检查。`reencrypt` 不是停用 KEK 的前提。
- 轮换 `pii.hmac_key`：更换密钥后执行 `iam pii reindex` 重算 `email_hmac`、`phone_hmac`。目前没有任何查询读取这两列，不需要新旧密钥并存。以后增加按邮箱查询时，须先支持双密钥。

### 5.13 平台总览

`PlatformService.GetPlatformOverview` 返回：按状态与套餐的租户数，近 30 天每日新增租户数，用户总数、应用总数与其统计时间。前两项实时读取平台级 `tenant` 表。后两项读 `platform_stat`，由选主任务每 10 分钟逐租户汇总一次。

iam 不调用 data。设备数、在线数、消息量与存储量由控制台另行调用 data 的 `ListTenantUsage`（见[配额与计量](p4-quota.md)），两个接口的统计时间分别显示。任一服务不可用时，另一部分仍可展示。

### 5.14 配额扣减与租户生命周期

**配额**：`users_per_tenant` 与 `apps_per_tenant` 由 iam 在业务事务内精确扣减。

- `CreateUser`、`BatchCreateUsers`、导入步骤、自动开通、`CreateApp` 在事务开始时取得 `tenant_setting` 行锁（`LockTenant`，已是锁顺序的第一位），读取限额，统计未删除的行数，加上本次新增超过限额则返回 `QUOTA_EXCEEDED`。`CreateApp` 现在就用这种写法，创建用户目前不取该锁，需要补上。
- 按实际行数统计没有累计误差，不需要计数表、回填与校正。滚动升级期间旧副本不检查限额，只会多放行，不会留下错误计数。单租户 1 万用户时一次计数为毫秒级，创建用户是低频操作，串行化可以接受。
- 限额由同一事务内读取的 `tenant.plan_code` 与 `quota_overrides` 计算，覆盖规则见[配额与计量](p4-quota.md)。下调限额不影响已有用户，只阻止新增。停用的用户与应用仍计入。
- 固定上限 `MaxAppsPerTenant = 1000` 删除，错误从 `PRECONDITION_FAILED` 改为 `QUOTA_EXCEEDED`。
- 套餐目录、租户覆盖值与 `BatchGetTenantQuotas` 由[配额与计量](p4-quota.md)实现，本文只实现扣减与 `BatchGetTenantUsage`。后者逐租户开只读事务，用与扣减相同的条件统计行数，不建用量表。

**租户生命周期**：删除、撤销删除、冷静期、参与方回执与证明见[清理与注销](p4-purge.md)。本文只固定 iam 自身需要的部分：

- `tenant.state` 增加 `deleting`、`purging`、`deleted`，另有 `delete_time`、`purge_time`。每次状态变化都递增 `tenant.revision`。登录、刷新、AK 解析、授权复核都按「不是 `active` 即拒绝」判断，对外仍表现为租户停用。
- 平台用户代租户操作时，三种新状态下的写方法（用户、角色、部门、应用、策略、身份源、导入、导出、任免、资源授权）一律拒绝：`deleting` 返回 `TENANT_DELETING`，`purging` 与 `deleted` 返回 `TENANT_PURGE_STARTED`。会插入行的事务先持有 `tenant_setting` 行锁或 `tenant` 共享锁，再核对一次状态，使清除开始后不会再写入新行。导入与导出的步骤每次执行时也核对租户状态，不是 `active` 即失败结束。
- 逐租户的后台任务按下表选择租户，避免清除之后重新写出行：

| 后台任务 | 处理的租户 |
|---|---|
| 目录同步、安全样本、会话与密钥清理、到期授权、任务与对象清理、总览统计 | `state NOT IN ('purging','deleted')` |
| LDAP 目录核对 | `state = 'active'` |
| 封口、复核、分区归档、归档到期删除 | 全部，包括已注销的租户 |

- iam 作为自己数据的清理执行者，删除 `session`、`user_mfa`、`user_identity`、`identity_provider`、`resource_grant`、`role_binding`、`iam_user`、`role` 及其附表、`department`、`app_access_key`、`app`、`user_import_row`、`iam_task`、`security_sample`、`tenant_setting`，最后删除 `tenant_data_key`，以及 `iot-exports/{tenantId}/iam/` 下的对象。
- `audit_log`、`login_log`、`log_seal`、`log_archive` 与归档对象按原保留期到期。去标识后的 `tenant` 行、`tenant_deletion` 与 `iot-archive/{平台租户 ID}/iam/purge/` 下的证明对象永久保留。
- 平台租户不能删除。

## 6. 状态机

**登录挑战**（Valkey，不落库）

```mermaid
stateDiagram-v2
  state "等待验证码" as Verify
  state "等待绑定" as Enroll
  state "已发放密钥" as Issued
  state "已消费" as Done
  state "失效" as Gone
  [*] --> Verify: 口令正确，已绑定
  [*] --> Enroll: 口令正确，必须绑定
  Enroll --> Issued: StartLoginMfaEnrollment
  Issued --> Issued: 再次开始，换新密钥
  Verify --> Done: 验证码或恢复码正确
  Issued --> Done: 首个验证码正确，写入 user_mfa
  Verify --> Gone: 5 次错误、超时、来源 IP 变化、口令已改
  Enroll --> Gone: 超时或来源 IP 变化
  Issued --> Gone: 5 次错误或超时
  Done --> [*]
  Gone --> [*]
```

**用户的 TOTP 绑定**

```mermaid
stateDiagram-v2
  state "未绑定" as None
  state "已启用" as On
  state "TOTP 暂停" as Held
  [*] --> None
  None --> On: 登录时绑定或自助绑定，首个验证码正确
  On --> On: 验证成功，推进时间步并清零计数
  On --> Held: 连续失败达到 20 次
  Held --> On: 使用恢复码登录
  On --> None: 本人停用（未被要求时）
  On --> None: 管理员重置、任命三员、命令行重置
  Held --> None: 管理员重置或命令行重置
```

**身份源**

```mermaid
stateDiagram-v2
  state "停用" as Off
  state "启用" as On
  state "删除中" as Deleting
  [*] --> Off: CreateIdentityProvider
  Off --> On: Enable，连接测试通过
  On --> Off: Disable
  Off --> Deleting: DeleteIdentityProvider
  Deleting --> [*]: 关联、来源角色、会话全部清理后物理删除
```

| 迁移 | 触发者与条件 | 副作用 |
|---|---|---|
| 停用 → 启用 | 持 `iam:identityProvider:update`，最近一次测试的配置版本等于当前版本 | 审计 |
| 启用状态下修改连接参数 | 先用新参数测试，通过才提交 | 审计，配置版本与测试版本同时更新 |
| 启用 → 停用 | 持 `iam:identityProvider:update` | 该身份源的会话在下次刷新时失效 |
| 停用 → 删除中 | 持 `iam:identityProvider:delete` | 选主任务分批（≤ 200）删除关联与来源角色绑定，吊销其会话，没有本地口令的用户保留但不能登录 |

**封口窗口**

```mermaid
stateDiagram-v2
  state "未到时间" as Open
  state "计算中" as Digest
  state "清单已写入" as Stored
  state "已封口" as Sealed
  state "异常" as Bad
  [*] --> Open
  Open --> Digest: 窗口结束 5 分钟后
  Digest --> Stored: 条件写成功，或已存在且字节相同
  Stored --> Sealed: 锁模式与到期日核对通过，登记提交
  Digest --> Bad: 与已有 log_seal 或清单不同
  Stored --> Bad: 锁模式或到期日不符
  Sealed --> Sealed: 每日复核一致
  Sealed --> Bad: 复核不一致、多版本或删除标记
  Bad --> Sealed: 人工处理后 iam audit acknowledge
```

`acknowledge` 只登记处理人、原因与时间，不修改任何摘要，被登记的窗口在之后的复核中仍会显示差异。出现异常时不停止后续窗口的封口，只有「与已有清单不同」停止推进，因为继续会使链条分叉。这种情况登记后，以对象存储中最早版本的清单补写 `seal_manifest`，从下一小时接着封口，链条保持唯一。`iam audit acknowledge --from --to` 可一次登记一段连续的小时。

导入与导出任务使用 `pkg/lro` 的现有状态机（QUEUED、RUNNING、SUCCEEDED、FAILED、CANCELED 与收尾阶段），没有新增状态，见 [ADR-0036](../adr/0036-long-running-task-framework.md)。资源授权只有存在与不存在两种状态，到期由读取时判断，随后清理。

## 7. 数据模型

```mermaid
erDiagram
  iam_user ||..o| user_mfa : "逻辑关联 user_id"
  iam_user ||..o{ user_identity : "逻辑关联 user_id"
  identity_provider ||..o{ user_identity : "逻辑关联 provider_id"
  identity_provider ||..o{ role_binding : "逻辑关联 source_provider_id"
  iam_user ||..o{ resource_grant : "subject（user）"
  role ||..o{ resource_grant : "subject（role）"
  iam_task ||..o{ user_import_row : "逻辑关联 task_id"
  seal_manifest ||..o{ log_seal : "逻辑关联 window_start"
  user_mfa {
    uuid id PK
    uuid user_id "租户内唯一"
    bytea secret_cipher "TOTP 密钥密文"
    bigint last_used_step "最近接受的时间步"
    bytea_array recovery_code_hashes "剩余恢复码摘要"
  }
  identity_provider {
    uuid id PK
    text type "oidc、ldap"
    text state "disabled、enabled、deleting"
    jsonb config "非敏感参数"
    bytea secret_cipher "client_secret 或绑定口令"
  }
  user_identity {
    uuid id PK
    uuid provider_id
    text subject "身份源内不可变标识"
  }
  resource_grant {
    uuid id PK
    text subject_type "user、role"
    text resource_name "deviceGroups/ID"
    text_array actions "read、update、control"
    timestamptz expire_at
  }
  log_seal {
    uuid id PK
    text log_kind "audit、login"
    timestamptz window_start PK
    bytea digest "窗口摘要"
  }
  seal_manifest {
    uuid id PK
    timestamptz window_start "唯一"
    bytea sha256 "清单摘要"
  }
  log_archive {
    uuid id PK
    text table_name
    text partition_month
    bytea sha256
  }
```

**约定**：`seal_manifest` 与 `platform_stat` 是平台级表，登记到 PG-27 清单。其余表为租户级，启用并强制行级安全，含 PG-12 必备列（`id`、`tenant_id`、`created_at`、`updated_at`、`created_by`、`updated_by`），下表不再重复。所有表与列写中文 COMMENT，没有物理外键。

| 表 | 列（类型与约束） | 索引与唯一约束 | 行数与保留 |
|---|---|---|---|
| `user_mfa` | `user_id uuid`；`secret_cipher bytea`；`key_version integer ≥ 1`；`last_used_step bigint`；`recovery_code_hashes bytea[]`，`cardinality ≤ 10`；`failed_count integer ≥ 0`；`confirmed_at timestamptz`；`revision bigint`。均 NOT NULL | `uk_user_mfa_tenant_id_user_id` | ≤ 用户数，随用户软删除时物理删除 |
| `identity_provider` | `type text ∈ (oidc, ldap)`；`display_name text` 1～64；`state text ∈ (disabled, enabled, deleting)`；`config jsonb` 为对象且 ≤ 16 KiB；`secret_cipher bytea` 可空；`key_version integer` 与前者同空；`auto_provision boolean`；`trust_idp_mfa boolean`；`default_department_id uuid` 可空；`default_role_ids uuid[]` ≤ 10；`group_role_mappings jsonb` 数组 ≤ 50 项；`max_session_seconds integer` 3600～2592000；`tested_revision bigint` 可空；`last_synced_at timestamptz` 可空；`revision bigint` | `uk_identity_provider_tenant_id_display_name` | ≤ 5 / 租户 |
| `user_identity` | `user_id uuid`；`provider_id uuid`；`subject text` 1～255；`external_username text` ≤ 128；`last_login_at timestamptz` 可空；`directory_disabled_at timestamptz` 可空 | `uk_user_identity_tenant_id_provider_id_subject`，`uk_user_identity_tenant_id_user_id_provider_id` | ≤ 用户数 × 5 |
| `resource_grant` | `subject_type text ∈ (user, role)`；`subject_id uuid`；`resource_type text` 只允许 `device.iot/DeviceGroup`；`resource_name text` 匹配 `^deviceGroups/<uuid>$`；`actions text[]` 非空且为三个动作的子集；`expire_at timestamptz` 可空 | `uk_resource_grant_subject_resource (tenant_id, subject_type, subject_id, resource_type, resource_name)`，`idx_resource_grant_tenant_id_resource_name`，`idx_resource_grant_expire (tenant_id, expire_at) WHERE expire_at IS NOT NULL` | ≤ 500 / 租户，到期删除 |
| `iam_task` | 由 `pkg/lro` 的 `Migration` 生成 | 同 `pkg/lro` | 结束后 30 天 |
| `user_import_row` | `task_id uuid`；`line_no integer`；`username text`；`payload_cipher bytea`（其余列的 JSON 密文）；`key_version integer`；`state text ∈ (pending, invalid, created, failed)`；`reason text` ≤ 64；`user_id uuid` 可空 | `uk_user_import_row_task_line (tenant_id, task_id, line_no)`，`idx_user_import_row_pending (tenant_id, task_id, line_no) WHERE state = 'pending'` | 任务结束即删 |
| `log_seal` | `log_kind text ∈ (audit, login)`；`window_start timestamptz`；`row_count bigint > 0`；`digest bytea` 32 字节；`format_version integer` | 主键 `(id, window_start)`，`uk_log_seal_window (tenant_id, log_kind, window_start)`。按月分区，撤销应用账号的 UPDATE、DELETE、TRUNCATE | 与 `audit.retention` 相同 |
| `log_archive` | `table_name text ∈ (audit_log, login_log)`；`partition_month text`；`object_key text`；`row_count bigint`；`size_bytes bigint`；`sha256 bytea`；`completed_at timestamptz`；`expire_at timestamptz` | `uk_log_archive_object (tenant_id, table_name, partition_month)`，`idx_log_archive_expire (tenant_id, expire_at)` | 到归档保留期 |
| `seal_manifest`（平台级，无 `tenant_id`） | `window_start timestamptz`；`object_key text`；`sha256 bytea`；`previous_sha256 bytea` 首条为空；`entry_count integer`；`retain_until timestamptz`；`verified_at`、`acknowledged_at timestamptz` 可空；`acknowledge_note text` ≤ 512 | `uk_seal_manifest_window_start` | 每年 8760 行，永久 |
| `platform_stat`（平台级，单行） | `user_total bigint`；`app_total bigint`；`computed_at timestamptz` | 主键 | 1 行 |

**既有表的改动**

| 表 | 改动 | 迁移方式 |
|---|---|---|
| `session` | 增加 `identity_provider_id uuid` 可空 | 直接加列 |
| `role_binding` | 增加 `source_provider_id uuid` 可空；`idx_role_binding_source (tenant_id, source_provider_id) WHERE source_provider_id IS NOT NULL` | 加列，`CREATE INDEX CONCURRENTLY` |
| `tenant_setting` | 增加 `resource_grant_version bigint NOT NULL DEFAULT 0` | 常量默认值，不重写表 |
| `tenant` | 状态约束扩展；`quota_overrides jsonb`、`delete_time`、`purge_time` | 与[配额](p4-quota.md)、[清理](p4-purge.md)合并为一次迁移 |
| `audit_log` | 增加 `repeat_count integer NOT NULL DEFAULT 1`，约束 1～1000000；新索引 `idx_audit_log_tenant_id_received_at_id (tenant_id, received_at, id)` | 常量默认值加列，约束先 `NOT VALID` 再校验。索引在父表用 `ON ONLY` 创建，逐分区 `CONCURRENTLY` 建后 `ATTACH`，全部挂上后生效 |
| `login_log` | 增加 `provider_id uuid` 可空；事件约束增加 `mfa_challenge` | 新约束 `NOT VALID` 后 `VALIDATE` |
| `device_group_member`（device） | 不变，现有唯一索引与 `(tenant_id, device_id)` 索引已够用 | — |

- 迁移分为一个 expand 迁移组与两个不在事务内的索引迁移。权限收紧（`log_seal` 只追加、`seal_manifest` 禁止应用账号 DELETE）放在 Go 迁移，沿用 `migrations.go` 的角色参数。
- `pkg/lro` 的 `NewCleaner` 目前要求平台账号跨租户列出任务。iam 不给常驻进程注入平台连接，因此为 `pkg/lro` 增加 `NewTenantLister(tx, tenants)`：以应用账号按页遍历 `tenant` 表，逐租户列出过期与卡住的任务，其余清理逻辑不变。1000 个租户每小时两次索引查询。
- 删除用户时同事务物理删除其 `user_mfa` 与以其为主体的 `resource_grant`。删除角色时删除以其为主体的 `resource_grant` 并递增 `resource_grant_version`。
- 加密列的附加数据沿用 `{tenant_id, 表名, 列名, 行 ID}`。挑战中的临时密钥以 `{tenant_id, "mfa_challenge", "secret", user_id}` 绑定。

**索引方向**（PG-34）。`session.identity_provider_id` 只在按会话 ID 获取会话后用于核对身份源，`identity_provider.default_department_id` 在开通时查部门主键，每租户至多五个身份源。这两项与第 7 节清单一致，不建反向索引。登录记录的 `provider_id` 与导入结果的 `user_id` 属于当时的快照。引入反向巡检或按身份源批量撤销时须重审索引。

**全局锁顺序**扩展为：`tenant_setting` → `tenant` → `role` / `department` → `identity_provider` → `iam_user` → `user_identity` → `user_mfa` → `session` → `app` / `app_access_key`。登录事务对 `identity_provider` 加共享锁，与停用、删除身份源串行。

**Valkey**：`iot:iam:mfa:{tenant32}:{hash}`（哈希，300 秒）与 `iot:iam:oidc:{tenant32}:{hash}`（字符串，600 秒），只有 iam 读写，现有 ACL `~iot:iam:*` 已覆盖。

**对象存储**

| 键 | 内容 | 保留 |
|---|---|---|
| `iot-exports/{tenantId}/iam/uploads/{uploadId}.csv` | 导入源文件 | 首步解析后删除，未使用的保留 24 小时 |
| `iot-exports/{tenantId}/iam/tasks/{taskId}/{文件名}` | `failures.csv`、`result.csv` | 7 天 |
| `iot-archive/{tenantId}/iam/{表}/{YYYYMM}.ndjson.gz` | 分区归档 | `audit.archive_retention` |
| `iot-audit-seal/audit-seal/{yyyy}/{mm}/{dd}/{hh}.json` | 封口清单 | 桶默认保留天数 |

`iot-iam` 身份的动作为：`iot-exports` 与 `iot-archive` 上限定 `{tenantId}/iam/` 前缀的读写、删除与列举，`iot-audit-seal` 的读写与列举。`iot-archive` 的列举只用于恢复后核对清除证明（见[清理与注销](p4-purge.md)第 12.4 节）。不授予保留期修改、桶配置与绕过保留的权限。各服务共用的 `iot-app` 身份同时移除 `iot-archive`，否则持有它的进程可以改写审计归档与清除证明。选主任务每天按租户列举 `iot-exports/{tenantId}/iam/`，删除超过上表时限的对象，不依赖桶生命周期。

### TLA+ 模型

[AuditIndex](tla/iam-index/AuditIndex.tla) 在一个迁移者、两个旧分区和一个可选新分区上遍历 50 个状态。完成迁移前，每个分区的有效索引都必须挂入父索引。中断后重试须能接续建成未挂载的索引或重建无效索引。模型不覆盖锁等待时长和人工 DDL，真实数据库另验。见[验证附录](tla/iam-index/README.md)。

## 8. API

路径前缀为 `/api/v1`。写方法都声明 `audit: true`。未注明时主体为 USER，时间、分页、`etag` 与错误体沿用 [API 规范](../standards/api-design.md)。

### 8.1 登录与自助

新增匿名方法 7 个，与既有的 `GenerateCaptcha`、`Login`、`RefreshToken`、`ChangeExpiredPassword` 合计 11 个。`RefreshToken` 在 apigw 仍归刷新类限流（每 IP 1200 次/分钟），其余 10 个归登录类（每 IP 60 次/分钟）。密钥、恢复码、令牌字段标 `SENSITIVITY_SECRET`。

| RPC | HTTP | 关键字段 |
|---|---|---|
| `Login`、`ChangeExpiredPassword`（既有） | 不变 | 响应增加 `mfa_challenge = 2 {challenge_token, methods[], enrollment_required, expire_time}`，有它时 `tokens` 为空。`ChangeExpiredPasswordRequest.mfa_code = 7` |
| `VerifyLoginMfa` | `POST /auth:verifyMfa` | `challenge_token`，`code`（6 位数字）与 `recovery_code` 二选一 → `tokens` |
| `StartLoginMfaEnrollment` | `POST /auth:startMfaEnrollment` | `challenge_token` → `secret`（base32）、`otpauth_uri` |
| `CompleteLoginMfaEnrollment` | `POST /auth:completeMfaEnrollment` | `challenge_token, code` → `tokens`、`recovery_codes[10]` |
| `GetLoginOptions` | `GET /auth:loginOptions` | `tenant` → `providers[{id, type, display_name}]`。租户不存在时返回空列表 |
| `StartOidcLogin` | `POST /auth:startOidcLogin` | `tenant, provider` → `authorization_url, browser_binding, expire_time` |
| `CompleteOidcLogin` | `POST /auth:completeOidcLogin` | `state, code, browser_binding` → 同 `LoginResponse` |
| `LoginWithLdap` | `POST /auth:loginWithLdap` | `tenant, provider, username, password, captcha_id, captcha_answer` → 同 `LoginResponse` |

以下新增的 `AccountService` 自助方法按 API-121 不设权限码，只接受 USER，拒绝代租户会话。既有五个方法不变，代租户主体操作平台租户中的本人。

| RPC | HTTP | 说明 |
|---|---|---|
| `GetAccountMfa` | `GET /account/mfa` | 是否绑定、绑定时间、剩余恢复码数、是否被要求 |
| `StartAccountMfaEnrollment` | `POST /account/mfa:startEnrollment` | 需要口令。密钥暂存 Valkey，与挑战同一前缀 |
| `CompleteAccountMfaEnrollment` | `POST /account/mfa:completeEnrollment` | 成功后吊销本人其他会话，返回恢复码 |
| `DisableAccountMfa` | `POST /account/mfa:disable` | 口令加验证码。被要求时 `MFA_ENFORCED` |
| `RegenerateAccountRecoveryCodes` | `POST /account/mfa:regenerateRecoveryCodes` | 口令加验证码，旧码全部作废 |
| `ListAccountIdentities` | `GET /account/identities` | 本人已关联的身份 |
| `StartAccountIdentityLink`、`CompleteAccountIdentityLink` | `POST /account/identities:startLink`、`:completeLink` | OIDC 关联，先验证口令与第二步，状态与当前会话绑定 |
| `LinkAccountLdapIdentity` | `POST /account/identities:linkLdap` | 本地口令、第二步加目录口令 |
| `UnlinkAccountIdentity` | `POST /account/identities:unlink` | 没有本地口令时 `LAST_CREDENTIAL` |

### 8.2 管理接口

| RPC | HTTP | 权限码 |
|---|---|---|
| `ResetUserMfa` | `POST /users/{id}:resetMfa` | `iam:user:resetMfa` |
| `BatchResetUserPasswords` | `POST /users:batchResetPassword`，`names[1..100]` → 逐项一次性临时口令。逐个校验可管理性，任一不满足则整批不执行 | `iam:user:resetPassword` |
| `ListUserIdentities`、`UnlinkUserIdentity` | `GET /users/{id}/identities`、`POST /users/{id}:unlinkIdentity` | `iam:user:read`、`iam:user:update` |
| `AppointUserOfficer`、`DismissUserOfficer` | `POST /users/{id}:appointOfficer`、`:dismissOfficer`，`officer ∈ {SECURITY, AUDIT}` | `iam:officer:appoint`、`iam:officer:dismiss` |
| `CreateIdentityProvider`、`Get`、`List`、`Update`、`Delete` | `/identityProviders` 标准方法 | `iam:identityProvider:{create,read,update,delete}` |
| `EnableIdentityProvider`、`DisableIdentityProvider` | `POST /identityProviders/{id}:enable`、`:disable` | `iam:identityProvider:update` |
| `TestIdentityProvider` | `POST /identityProviders/{id}:test`，LDAP 可带测试账号 → 各阶段结果 | `iam:identityProvider:test` |
| `CreateResourceGrant`、`Get`、`List`、`Delete` | `/resourceGrants`，按 `subject`、`resource_name` 过滤 | `iam:resourceGrant:{create,read,delete}` |
| `GenerateUserImportUploadUrl`、`CreateUserImportTask`、`Get`、`List`、`Cancel`、`GenerateUserImportTaskDownloadUrl` | `/userImportTasks`，形式同 `deviceImportTasks` | `iam:userImportTask:{create,read,cancel}`，创建另核对 `iam:user:create` |
| `CreateAuditLogExportTask` 等 5 个 | `/auditLogExportTasks` | `iam:auditLogExportTask:{create,read,cancel}`，创建另核对 `iam:auditLog:read` |
| `CreateLoginLogExportTask` 等 5 个 | `/loginLogExportTasks` | `iam:loginLogExportTask:{create,read,cancel}`，创建另核对 `iam:loginLog:read` |
| `GetPlatformOverview` | `GET /platform/overview` | `iam:platformOverview:read` |

字段校验要点：

- `IdentityProvider.oidc`：`issuer`（`https`，≤ 255）、`client_id`（≤ 255）、`client_secret`（只写）、`scopes[]`（≤ 10，必含 `openid`）、`username_claim`（默认 `preferred_username`）、`groups_claim`（默认 `groups`）、`required_claim {name, values[1..20]}`、`ca_pem`（≤ 16 KiB）。
- `IdentityProvider.ldap`：`url`（`ldaps://`，或 `ldap://` 加 `start_tls=true`）、`bind_dn`、`bind_password`（只写）、`base_dn`、`user_filter`（合法过滤器且恰好一个 `{username}`）、`subject_attribute ∈ {OBJECT_GUID, ENTRY_UUID}`、四个属性名、`ca_pem`。
- 已有关联用户时不能修改 `issuer`、`url` 的主机、`base_dn` 与 `subject_attribute`，返回 `IDENTITY_PROVIDER_IN_USE`。否则换一个身份源就能冒充已关联的用户。
- 身份源写操作要求调用者数据范围为 ALL，且有效权限覆盖 `tenant_admin` 模板。套餐须开通 `oidc` 或 `ldap` 功能，否则 `FEATURE_NOT_ENABLED`。
- `User` 增加输出字段 `mfa_enrolled = 20`、`local_password = 21`，`ListUsers` 支持按 `mfa_enrolled` 过滤。`Tenant` 增加输入字段 `initial_security_admin = 19`、`initial_auditor = 20`，类型同 `InitialAdmin`。
- `LoginLog.Event` 增加 `EVENT_MFA_CHALLENGE = 5`，`LoginLog` 增加 `identity_provider = 12`。`AuditLog` 增加 `repeat_count = 26`。

**权限目录第 9 版**：收录[契约](p4-contracts.md)第 9.2 节的全部权限码，`catalog_version` 由 8 升为 9，整个 P4 只升这一次，各专题不单独修改目录。各内置角色模板增加的权限如下，`platform_super_admin` 已持有 `*`，不变：

| 模板 | iam | 其他模块 |
|---|---|---|
| `tenant_admin` | `iam:identityProvider:*`、`iam:resourceGrant:*`、`iam:userImportTask:*`（`iam:user:resetMfa` 已由 `iam:user:*` 覆盖） | `device:topology:*`、`device:deviceShadow:*`、`device:productConfig:*`、`device:deviceFile:*`、`command:job:*`、`ota:package:*`、`ota:deviceModule:read`、`ota:signingKey:read`、`pki:tenantCa:*`、`data:deviceLog:read`、`data:jobLog:read`、`data:otaLog:read`、`data:messageReplayTask:*`、`data:usage:read`、`data:statistics:read`、`data:dashboard:*` |
| `tenant_viewer` | — | `device:topology:read`、`device:deviceShadow:read`、`device:productConfig:read`、`device:deviceFile:read`、`command:job:read`、`ota:package:read`、`ota:deviceModule:read`、`ota:signingKey:read`、`pki:tenantCa:read`、`data:jobLog:read`、`data:otaLog:read`、`data:usage:read`、`data:statistics:read`、`data:dashboard:read` |
| `tenant_security_admin` | `iam:officer:*`、`iam:identityProvider:read`、`iam:resourceGrant:read`、`iam:loginLogExportTask:*` | — |
| `tenant_auditor` | `iam:auditLogExportTask:*`、`iam:loginLogExportTask:*` | — |
| `platform_operator` | `iam:tenantPurge:read`、`iam:platformOverview:read`（`iam:tenant:delete`、`undelete` 已由 `iam:tenant:*` 覆盖） | `data:tenantUsage:read` |
| `platform_auditor` | `iam:auditLogExportTask:*`、`iam:loginLogExportTask:*`、`iam:tenantPurge:read` | — |

- `tenant_viewer` 不取设备日志与原始报文重算：设备日志可能含设备写入的敏感内容，重算会重新写入数据。需要时由租户自建运维角色授予。
- `device:deviceFile:download`、`ota:package:download` 会签发下载地址，也不给只读模板。
- `iam:tenant:{delete,undelete}`、`iam:tenantPurge:read`、`iam:platformOverview:read`、`data:tenantUsage:read` 的菜单节点标为 `platform_only`，因此不能授予普通租户的角色。
- **目录升级不中断长期授权**：`CatalogSyncer.SyncTenant` 目前每次升级都递增租户的 `grant_epoch`，照此发布会使全部租户已核准的规则、降采样策略、导出任务与出站订阅失效，须逐个重新核准。改为写入前读取各内置角色现有的权限与数据范围，用现有的 `permissionsReduced` 逐个比较，只有权限减少或范围变化时才递增。租户库中的权限在同步之前一直有效，覆盖关系成立就说明授权没有中断。第 9 版只增加权限，因此不递增。`perm_version` 照常递增。
- 模板不列入内部权限码，也不使用 `device:*:*`、`pki:*:*`、`ota:*:*` 这类会匹配内部权限码的模式。
- `catalogPackages` 增加 `iot.ota.v1`。现有的目录测试双向核对 proto、菜单与模板，缺一方就失败；已同步到第 9 版的租户也不会再次同步。因此各专题全部北向方法的 proto 声明先于实现，在[契约](p4-contracts.md)第 10 节第 1 步与第 9 版目录一起合入。`ota:package:deploy` 没有直接对应的 RPC，只由 command 在 `CreateJob`、`ResumeJob` 时作为附加权限核对，因此在菜单中登记节点，并加入 `catalog_test.go` 的 `publicPermissions`（由业务层核对的权限码清单）。`TestDataPlaneCatalog` 中只读模板与平台专用权限的期望清单同步更新。

**套餐功能**：`plans.yaml` 的 `features` 段由本专题修改，`quotas` 段由[配额与计量](p4-quota.md)修改，两处互不依赖。移除预留功能 `totp`、`user_import`、`log_export`：多因素认证与日志导出是合规能力，不应随套餐关闭，导入用量由配额约束。`oidc`、`ldap` 去掉预留标记并加入 `enterprise`，其他租户用 `feature_overrides` 开通。此后没有预留功能，同时删除目录的 `reserved` 字段与 `EffectiveFeatures` 的平台级开关参数，配置段 `features` 只保留 `features.tenant_purge`。租户覆盖中残留的已移除编码按现有规则忽略。

### 8.3 内部接口

| 方法 | 调用方与权限码 | 契约补充 |
|---|---|---|
| `iam.ResolveResourceGrants` | device，`iam:resourceGrant:resolve` | 两种用法：给 `subject`（`user:<id>` 或 `app:<id>`）、`role_codes`（≤ 50）与 `resource_type` 时返回该主体的未过期授权；给 `resource_names`（1～10）时返回是否仍被未过期的授权引用。两种响应都带 `resource_grant_version`，授权 ≤ 500 条 |
| `iam.BatchGetTenantUsage` | data，`iam:tenantUsage:read` | 用量键为 `users_per_tenant`、`apps_per_tenant` |
| `iam.BatchGetTenantQuotas` | device、product、connector、processor、rule、command、ota、data、pki，`iam:tenantQuota:read` | 由[配额与计量](p4-quota.md)实现 |
| `iam.ResolvePurge`、`ReportPurge` | device、product、pki、command、data、rule、alarm、notify、ota、scheduler，`iam:purge:resolve`、`iam:purge:report` | 由[清理与注销](p4-purge.md)实现 |
| `iam.BatchCheckGrants`（既有） | 增加 device，`iam:grant:batchCheck` | device 只能复核 `device:device:read` 与 `device:deviceShadow:update`。command 增加 `command:job:create`、`device:productConfig:publish`、`device:deviceShadow:update`、`ota:package:deploy`，rule 增加 `device:deviceShadow:update` |
| `iam-egress` 的 `ExchangeOidcCode`、`GetOidcMetadata`、`VerifyLdapCredential`、`BatchGetLdapUsers` | 仅 iam，权限码依次为 `iam:oidcCode:exchange`、`iam:oidcMetadata:read`、`iam:ldapCredential:verify`、`iam:ldapUser:read` | 前三个 3 秒，`BatchGetLdapUsers` 5 秒，理由见第 11 节。请求带 `tenant_id` 与 `provider_id`（只用于限流、日志与私网放行判断）和组名清单，响应只返回清单内命中的组。`ExchangeOidcCode` 另带 `required_claim`，由 `iam-egress` 在校验 id_token 之后核对，因为 iam 拿不到 id_token 的其他内容。不满足时返回原因 `claim_mismatch`，iam 对外返回 `LOGIN_FAILED` 并写登录日志 |

调用方与权限码须同时登记到 `internal.callers` 的默认值与 `validateInternal` 的已知权限码及独占名单，缺少后者时 iam 启动报「未知的内部权限码」。上表各行由实现该方法的任务登记，`BatchCheckGrants` 的 device、rule 部分随[设备数据与文件](p4-device-ops.md)，command 部分随 [Jobs](p4-jobs.md)。processor、ota、scheduler 第一次调用 iam，其公钥登记到 `principal_token.keys`，只允许 SERVICE 主体，与 iam 的 P4 镜像在同一步生效（第 14 节）。ota 有北向接口，另需 `iam:rolePermission:resolve`。

`iam-egress` 的失败只返回阶段（解析策略、连接、TLS、协议、校验、超时）与固定原因码，不返回外部响应正文、地址或证书内容。

### 8.4 错误原因

| reason（编号） | 状态码 | 场景 |
|---|---|---|
| `MFA_REQUIRED`（31） | UNAUTHENTICATED | 刷新时会话未完成第二步，或过期改密缺少验证码 |
| `MFA_CODE_INVALID`（32） | INVALID_ARGUMENT | 验证码、恢复码错误或已使用。TOTP 暂停时 metadata `methods=recovery_code` |
| `MFA_CHALLENGE_INVALID`（33） | UNAUTHENTICATED | 挑战不存在、过期、次数用完或来源 IP 变化 |
| `MFA_NOT_ENROLLED`（34）、`MFA_ALREADY_ENROLLED`（35）、`MFA_ENFORCED`（36） | FAILED_PRECONDITION | 绑定状态不允许该操作 |
| `REAUTHENTICATION_REQUIRED`（37） | FAILED_PRECONDITION | 无本地口令的用户须先重新登录 |
| `ROLE_SEPARATION_CONFLICT`（56） | FAILED_PRECONDITION | 角色并集跨越两类职责，metadata 给出两类名称 |
| `OFFICER_LAST_SECURITY_ADMIN`（57）、`OFFICER_IDENTITY_LINKED`（58） | FAILED_PRECONDITION | 免去最后一名安全管理员；任命的目标已关联外部身份 |
| `IDENTITY_PROVIDER_NOT_FOUND`（70）、`…_NAME_DUPLICATED`（71）、`…_IN_USE`（72） | NOT_FOUND、ALREADY_EXISTS、FAILED_PRECONDITION | 身份源管理 |
| `IDENTITY_PROVIDER_UNAVAILABLE`（73） | UNAVAILABLE | 连接、TLS、超时或协议错误，metadata `stage` |
| `IDENTITY_NOT_LINKED`（74）、`IDENTITY_ALREADY_LINKED`（75）、`IDENTITY_USERNAME_CONFLICT`（76） | FAILED_PRECONDITION、ALREADY_EXISTS、ALREADY_EXISTS | 账号匹配与开通 |
| `IDENTITY_STATE_INVALID`（77） | UNAUTHENTICATED | OIDC 状态、绑定值、nonce 或令牌校验失败 |
| `LAST_CREDENTIAL`（78） | FAILED_PRECONDITION | 解绑后没有任何登录方式 |
| `RESOURCE_GRANT_NOT_FOUND`（80）、`RESOURCE_GRANT_DUPLICATED`（81） | NOT_FOUND、ALREADY_EXISTS | 资源授权 |
| `IAM_TASK_NOT_FOUND`（90）、`IAM_TASK_FINISHED`（91）、`IAM_TASK_FILE_UNAVAILABLE`（92） | NOT_FOUND、FAILED_PRECONDITION、FAILED_PRECONDITION | 三种任务共用 |
| `USER_IMPORT_FILE_INVALID`（93）、`LOG_EXPORT_TOO_LARGE`（94） | INVALID_ARGUMENT、FAILED_PRECONDITION | metadata `rule` 说明原因 |
| device（`DeviceErrorReason`）：`DEVICE_GROUP_GRANTED`（50）、`DEVICE_GROUP_IN_USE`（51） | PERMISSION_DENIED、FAILED_PRECONDITION | 第 5.7 节 |

`IamErrorReason` 的新编号按上表占用空位：31～37 第二步，56～58 三员，70～78 身份源，80～81 资源授权，90～94 任务。租户注销的六个原因取 100～105，见[清理与注销](p4-purge.md)第 10.1 节。

全部改动为追加字段、方法与枚举值，不改变既有字段含义，`buf breaking` 应当通过。行为变化有三处：管理员登录需要第二步；`CreateApp` 超限的错误原因改变；分组成员管理在分组被授权后要求 ALL 范围。

## 9. 事件

**生产**（均经 iam 的 outbox，`Nats-Msg-Id` 为事件 ID）

| 流与 subject | 载荷 | 消费者 |
|---|---|---|
| `DOMAIN` `dom.iam.user.credential_changed` | `user_id, change, occurred_at`。`change` 取 `PASSWORD_RESET`、`MFA_ENROLLED`、`MFA_RESET`、`MFA_DISABLED`、`RECOVERY_CODE_USED`、`RECOVERY_CODES_REGENERATED`、`IDENTITY_LINKED`、`IDENTITY_UNLINKED`、`OFFICER_APPOINTED`、`OFFICER_DISMISSED` | notify `notify-dom-iam` |
| `DOMAIN` `dom.iam.permission.changed`（既有） | 增加 `resource_grant_version = 5`，原因 `REASON_RESOURCE_GRANT_CHANGED = 7` | device、push（core 广播） |
| `DOMAIN` `dom.iam.tenant.updated`、`dom.iam.tenant.purge_requested` | 见[配额](p4-quota.md)、[清理](p4-purge.md) | 见契约 |
| `TASKS` `task.iam.user_import`、`task.iam.audit_export`、`task.iam.login_export` | `pkg/lro` 步骤消息 | iam 自身 |
| `AUDIT` `audit.{svc}.{entity}.failed` | `AuditRecord`，`result=FAILED`，`repeat_count` | `iam-audit` |

**消费**

| durable | 幂等 | 参数 |
|---|---|---|
| `iam-task-user-import` | 任务行锁内核对步骤号 | `AckWait` 60 秒，处理时限 40 秒，`MaxAckPending` 2，最多投递 5 次 |
| `iam-task-audit-export`、`iam-task-login-export` | 同上，分片号固定 | `AckWait` 120 秒，处理时限 90 秒，`MaxAckPending` 各 1 |
| `iam-audit`（既有） | 主键 | 识别 `repeat_count`，缺省 1 |
| `notify-dom-iam`（notify） | inbox 去重，键为事件 ID | 写入 `inbox_message`，分类 `CATEGORY_SECURITY`，投递 5 次后进入 DLQ，禁止重放 |

- 站内信正文只写变化类型、时间与处理建议，不含操作者 IP 与口令。用户已删除时直接确认。站内信配额用尽时按退避重投。
- push 的 `taskRules()` 是固定 7 项数组，增加三项：`(iam, user_import, userImportTasks, iam:userImportTask:read)`、`(iam, audit_export, auditLogExportTasks, iam:auditLogExportTask:read)`、`(iam, login_export, loginLogExportTasks, iam:loginLogExportTask:read)`，未登记的种类不会推送进度。
- 顺序：`resource_grant_version` 只前进不后退，收到旧值忽略。凭据变化通知之间不要求顺序。

## 10. 容量评估

审计相关各行按 M1 稳态每秒 135 条计算，其中 120 条来自 P3 的规则与通知，来源见 [P3 运维](p3-operations.md)第 5.4 节。M10 约为十倍，需另行实测。

| 维度 | 数值 | 来源 |
|---|---|---|
| 登录第二步 | 峰值 50 次/秒，每次多两次 Valkey 访问与一次解密，不增加 argon2id 计算。挑战内存约 50 × 300 秒 × 0.7 KB ≈ 10 MB | 沿用 P1 登录峰值的假设，推算 |
| `iam-egress` | 每副本全局并发 64、每身份源 8。平均 300 毫秒时单身份源约 26 次/秒 | 推算 |
| 目录核对 | 10 万关联用户 ÷ 500 = 200 次查询/小时 | 推算 |
| 用户导入 | 1 万行 20 步加收尾。device 同形态实测约 14 秒，iam 每行另有角色绑定 | 参考实测，iam 未测 |
| 日志导出 | 100 万行 × 约 985 B ≈ 1 GB，约 120 步，每步内存约 8 MiB | 行宽实测，时长未测 |
| 封口扫描 | 1 小时窗口单次查询 0.05～0.08 ms。1000 租户 × 2 类约 2000 次短事务，约 5 秒/小时，另需读取该小时约 49 万行、0.48 GB 审计计算摘要 | 查询实测，其余推算 |
| 新索引 | 约 +99 B/行（+7%）。135 条/秒、365 天约 +421 GB，写入耗时约 +11% | 本机实测与推算 |
| 每日复核 | 24 小时约 1170 万行加历史 1/90 约 4730 万行，约读取 58 GB，限速 20 MB/s，约 48 分钟 | 推算 |
| 分区归档 | 每月一个 `audit_log` 分区约 3.5 亿行、345 GB，按 20 MB/s 约 4.8 小时。分区提前 3 个月预建，归档期间不影响写入。归档保留 1 年，约 4.2 TB，为压缩前 | 推算，压缩率与速率未测 |
| 清单 | 1000 租户约 300 KB/小时、2.6 GB/年，1 万租户约 26 GB/年 | 推算 |
| 失败审计 | 装配的副本数 × 5 条/秒。生产全部扩到最大副本时为 75 个（rule-eval 16，alarm、notify-api 各 8，iam、product、device、pki 各 6，connector 5，processor、command、data-api 各 4，ota 2），上限 375 条/秒。与平时的 135 条/秒合计 510 条/秒，低于 `iam-audit` 实测的 1000 条/秒。`AUDIT` 流的写满时间见[部署与运维](p4-operations.md)第 4.2 节 | 上限推算 |
| 资源授权解析 | 仅范围受限的主体，5 万会话 ÷ 300 秒，最多约 170 次/秒 | 推算 |

首个瓶颈仍是登录的 argon2id。`iam-egress` 的瓶颈是外部身份源延迟，以每身份源并发上限隔离，一个慢身份源不会占满全部名额。

## 11. 可靠性

| 故障 | 影响 | 处理 |
|---|---|---|
| Valkey 不可用 | 需要第二步的用户、外部登录都无法登录。普通用户本地登录按现有降级继续 | 返回 `UNAVAILABLE`，现有告警 |
| `iam-egress` 或身份源不可用 | 外部登录失败。已有会话不受影响，刷新不访问身份源 | 本地口令登录不经过该单元，管理员仍可登录处理 |
| 对象存储不可用 | 导入、导出、封口、归档暂停。登录与管理接口不受影响，就绪检查不包含对象存储 | 任务按退避重试，封口恢复后补齐 |
| NATS 不可用 | 通知、任务推进、失败审计延迟或丢弃。业务审计在 outbox 中等待 | 现有处理 |
| iam 不可用 | device 已缓存的授权继续使用至到期，之后范围外访问返回 `UNAVAILABLE` | 范围内可见的设备不受影响 |
| 广播丢失 | 授权变化最迟 5 分钟生效 | 缓存有效期 |
| 选主任务停止 | 封口、复核、目录核对、到期清理暂停 | 每项有「最近成功时间」指标与告警 |

**提交点**：登录以会话事务提交为准。绑定以 `user_mfa` 与会话同一事务提交为准，响应丢失时用户用已保存的密钥重新登录，恢复码可重新生成。任命以角色、口令、会话、审计同一事务提交为准，响应丢失时再次调用取得新的临时口令。

| 场景 | 结果 |
|---|---|
| 同一验证码并发提交两次 | 用户行锁使两次串行，第二次推进时间步影响 0 行，返回 `MFA_CODE_INVALID` |
| 两个浏览器同时完成绑定 | 唯一约束使后者得到 `MFA_ALREADY_ENROLLED`，重新登录后走验证 |
| 登录进行中本人在别处完成绑定 | `openSession` 锁内再查 `user_mfa`，发现绑定则回滚并返回挑战 |
| 口令在两步之间被重置 | 锁内复核口令哈希摘要不符，返回 `MFA_CHALLENGE_INVALID` |
| 同一恢复码并发使用 | 锁内按摘要移除，第二次找不到，判错 |
| 身份源停用与登录并发 | 停用取排他锁，登录取共享锁。停用先提交则登录失败，登录先提交则下次刷新失效 |
| 导入步骤消息重投、乱序 | 步骤号不一致即确认跳过，不重复建用户 |
| 导入执行者在提交后、确认前崩溃 | 消息重投，步骤号已前进，跳过。下一步消息已随 outbox 发布 |
| 授权撤销与设备访问并发 | 撤销提交后，持有旧缓存的副本最迟 5 分钟内仍会放行，正常情况下为秒级 |
| 封口与迟到写入并发 | 写入方 2 分钟内提交的约束加 5 分钟延迟，保证封口时窗口已稳定 |

超时：

- 北向总时限沿用 5 秒，由 apigw 从收到请求开始计。
- `iam-egress` 的 `ExchangeOidcCode`、`GetOidcMetadata`、`VerifyLdapCredential` 为 3 秒，包含其中全部外部往返，不重试。余下约 2 秒用于写登录日志与应答，使身份源没有应答时用户得到 `IDENTITY_PROVIDER_UNAVAILABLE`（metadata `stage=timeout`），而不是网关的 504，登录日志与指标也不会丢失。iam 须为这些调用显式设置截止时间，`pkg/grpcx` 客户端的默认超时只在 ctx 没有截止时间时生效。
- `BatchGetLdapUsers` 只由后台核对调用，5 秒，由下一轮核对重做。
- `ResolveResourceGrants` 500 毫秒，幂等，重试 1 次。

## 12. 安全

| 方面 | 设计 |
|---|---|
| 认证 | 两步登录，第二步不可降级。`iam-egress` 只接受 iam 的专用密钥 |
| 授权 | 新方法全部声明权限码与主体类型。任免使用独立权限资源。身份源映射受可授予性与互斥校验 |
| 多租户 | 新表全部启用行级安全。挑战与 OIDC 状态的键含租户段，取出后再核对记录中的租户 |
| 对象级权限 | 导入、导出任务按创建者可见，ALL 范围可见全部。资源授权只经 device 判断 |
| 敏感字段 | TOTP 密钥、`client_secret`、绑定口令、导入行经信封加密。恢复码、挑战只存摘要。验证码、授权码、目录口令、id_token 不写日志与追踪 |
| 出站 | 只在 `iam-egress`。禁止跳转，响应 ≤ 1 MiB，端口限 443、636、389，私网与元数据地址默认拒绝 |
| 审计 | 全部管理操作、任免、导出与下载写审计。登录与第二步写登录日志 |

**私网身份源**：企业目录常在内网，`pkg/egress` 默认拒绝私网地址。放行由运维在 `iam-egress` 的部署配置中按租户 ID 指定网段，并在 Helm 的 `egress.destinations` 同步放行。租户在请求中不能自带放行清单，也不会因为别的租户被放行而能访问同一网段。

**规范修订**，随实施任务写入：

- [security.md](../standards/security.md)：SEC-32 增加「RFC 6238 TOTP 使用 HMAC-SHA1」；SEC-31 增加「验证第三方签发的 id_token 时接受 RS256、PS256」，平台自己签发的令牌仍只用 EdDSA；SEC-71 的出站单元列表增加 `iam-egress`；SEC-23 改为由各服务子命令重加密。
- [database-postgresql.md](../standards/database-postgresql.md)：PG-27 清单增加 `seal_manifest`、`platform_stat`；PG-28 登记一项例外，分区归档由迁移账号读取已分离的分区，只在 `partman.iam` 内执行。
- [configuration.md](../standards/configuration.md)：CFG-62 删除未实现的系统参数与字典。

| 类别 | 威胁 | 对策 |
|---|---|---|
| S 伪装 | 窃取口令后登录；重放验证码；把自己的 OIDC 回调塞给他人；换掉 `issuer` 冒充已关联用户；身份源声称别人的邮箱 | 第二步；时间步条件更新；`browser_binding`；已有关联后不可改 `issuer`；只按 subject 匹配 |
| T 篡改 | 数据库管理员改写审计；删除封口清单；修改分组成员扩大授权 | 小时摘要与对象锁；多版本与删除标记告警、Loki 中的清单哈希；被授权分组的成员管理要求 ALL |
| R 抵赖 | 否认越权尝试；否认任命或导出 | 失败审计；任免、导出与下载写审计 |
| I 信息泄露 | 用测试连接探测内网；导出文件外流；用 LDAP 登录枚举账号 | 默认拒绝私网、错误只给阶段；7 天有效与短时下载地址；搜索不到时仍绑定一次且响应相同 |
| D 拒绝服务 | 慢身份源占满资源；失败审计刷量；知道口令的人故意触发 TOTP 暂停 | 独立单元与每身份源并发上限；每租户与每副本限量；恢复码仍可登录，管理员可重置 |
| E 权限提升 | 系统管理员任命自己人为安全管理员；通过身份源组映射取得审计角色；导入时指定高权限角色；普通用户自行关闭第二步 | 独立的任免权限与任命时重置凭据；映射与导入同样做可授予性、互斥校验；被要求时不能停用 |

攻击者若已控制 iam 主进程，可以签发任意令牌，本设计不能阻止，沿用 iam.md 的假设。控制 `iam-egress` 的攻击者能读到经过它的目录口令与授权码，并能伪造认证结果，因此安全管理员、审计管理员与平台租户都不允许使用外部身份。

## 13. 监控告警

| 指标 | 类型与标签 | 说明 |
|---|---|---|
| `iot_iam_mfa_verifications_total` | Counter，`method`（totp、recovery）、`result` | 第二步结果 |
| `iot_iam_mfa_challenges_total` | Counter，`kind`（verify、enroll）、`result`（issued、completed、expired、exhausted） | 挑战去向 |
| `iot_iam_mfa_enforced` | Gauge | 部署开关，生产应为 1 |
| `iot_iam_external_logins_total` | Counter，`type`、`result` | 外部登录，不带身份源 ID |
| `iot_iam_egress_requests_total`、`iot_iam_egress_request_duration_seconds` | Counter、Histogram，`operation`、`stage`、`result` | `iam-egress` 出站 |
| `iot_iam_directory_sync_total`、`iot_iam_directory_users_disabled_total` | Counter，`result`（ok、failed、halted） | 目录核对 |
| `iot_iam_identity_role_sync_skipped_total` | Counter，`reason` | 角色同步被保留或跳过 |
| `iot_iam_separation_rejections_total` | Counter，`path` | 互斥拒绝 |
| `iot_iam_resource_grant_resolves_total` | Counter，`result` | 内部解析 |
| `iot_device_resource_grants_ignored_total` | Counter，`reason`（missing、dynamic） | 指向无效分组的授权 |
| `iot_iam_log_seal_last_window_timestamp_seconds` | Gauge | 最近封口窗口终点 |
| `iot_iam_log_seal_verifications_total` | Counter，`result`（ok、mismatch、versions、lock、error） | 复核结果 |
| `iot_iam_log_archive_total` | Counter，`table`、`result` | 分区归档 |
| `iot_iam_leader_task_last_success_timestamp_seconds` | Gauge，`task` | 目录核对、到期授权、对象清理、总览统计 |
| `iot_audit_failures_recorded_total`、`iot_audit_failures_dropped_total` | Counter，`reason` | 失败审计，由 `pkg/audit` 提供 |

日志只记租户 ID、用户 ID、身份源 ID、阶段与原因码。清单封口日志固定字段为 `window`、`object_key`、`manifest_sha256`、`entry_count`。看板在 `iot-iam.json` 增加「多因素与外部登录」「审计完整性」两行。

| 告警 | 条件 | 持续 | 级别 | 运维手册（`docs/ops/runbooks/iam/`） |
|---|---|---|---|---|
| `IotIamAuditTampered` | 复核结果 `mismatch` 或 `versions` 增长 | 0 | critical，安全值班 | `iot-iam-audit-tampered.md` |
| `IotIamAuditSealUnprotected` | 复核或写入结果 `lock` 增长 | 0 | critical | `iot-iam-audit-seal-unprotected.md` |
| `IotIamAuditSealStalled` | 距最近封口窗口终点 > 3 小时 | 10 分钟 | warning | `iot-iam-audit-seal-stalled.md` |
| `IotIamLogArchiveFailing` | 24 小时内归档只有失败 | 0 | warning | `iot-iam-log-archive-failing.md` |
| `IotIamMfaNotEnforced` | 生产环境 `iot_iam_mfa_enforced == 0` | 5 分钟 | critical | `iot-iam-mfa-not-enforced.md` |
| `IotIamMfaFailureSpike` | 10 分钟内验证失败 > 50 且失败率 > 50% | 5 分钟 | warning，安全值班 | `iot-iam-mfa-failure-spike.md` |
| `IotIamExternalLoginFailing` | 按类型，15 分钟内 `unavailable` 占比 > 50% 且 ≥ 10 次 | 10 分钟 | warning | `iot-iam-external-login-failing.md` |
| `IotIamDirectorySyncHalted` | 结果 `halted` 增长 | 0 | warning | `iot-iam-directory-sync-halted.md` |
| `IotIamLeaderTaskStalled` | 任一任务距上次成功超过其周期的 3 倍 | 10 分钟 | warning | `iot-iam-leader-task-stalled.md` |
| `IotAuditFailuresDropped` | 10 分钟内丢弃 > 100 | 10 分钟 | warning | `iot-audit-failures-dropped.md` |

另写四份操作手册：`mfa-reset.md`、`identity-provider-onboarding.md`、`officer-appointment.md`、`audit-verify.md`，并更新 `key-rotation.md`、`platform-admin-review.md`、`iot-iam-platform-admin-login.md`。

**SLO**：登录可用性 99.9% 与延迟 99% 的目标不变，第二步与绑定方法计入登录可用性。外部登录不计入延迟目标，因为时长取决于身份源，`iam-egress` 自身错误（`stage=internal`）计入可用性。封口另设一项：99% 的窗口在结束后 1 小时内完成，30 天窗口。

`/readyz` 不增加依赖。`iam-egress` 的就绪检查只反映进程与配置，不探测外部身份源。

## 14. 发布与回滚

**配置**

| 名称 | 默认 | 范围 |
|---|---|---|
| `units` | `api` | `api`、`egress` |
| `mfa.enforce` | `true` | 生产只能为 `true` |
| `mfa.issuer_name` | `Starling` | 1～32 字符，显示在验证器中 |
| `mfa.challenge_ttl` | `300s` | 60～600 秒 |
| `mfa.totp_failure_limit` | `20` | 10～100 |
| `external_identity.egress_addr` | 必填 | `iam-egress` 地址 |
| `external_identity.redirect_uri` | 必填 | `https`，生产禁止 `localhost` |
| `external_identity.sync_interval` | `1h` | 15 分钟～24 小时 |
| `external_identity.principal_key` | 必填 | iam 作为调用方的签名密钥，文件注入 |
| `egress.private_targets`（`iam-egress`） | 空 | `[{tenant_id, cidrs[], ports[]}]`，端口限 443、636、389 |
| `oss.*`、`lro.*` | 必填 | 结构同 device |
| `import.max_bytes`、`import.max_rows` | 5 MiB、10000 | 上限等于默认值 |
| `export.max_rows`、`export.max_range` | 1000000、`744h` | 可下调 |
| `audit.archive_retention` | `8760h`（1 年，从归档完成起算） | 0 表示不归档，其他值 180 天～10 年 |
| `audit.seal_enabled` | `true` | 生产只能为 `true` |
| `resource_grant.sweep_interval` | `5m` | 1～60 分钟 |
| `features.tenant_purge`、`purge.*` | 见[清理与注销](p4-purge.md)第 13 节 | 同左 |

桶默认保留天数由部署参数 `AUDIT_SEAL_RETENTION_DAYS` 给出，默认 790 天，须不小于 `audit.retention`（365 天）+ `audit.archive_retention`（365 天）+ 60 天。需要更长留存时先调大桶的默认保留，已写入的清单由运维身份逐个延长到期日，再调大 `audit.archive_retention`，并且要在第一批归档到期之前完成。iam 读不到桶的默认规则，因此每次写清单后用 HEAD 返回的到期日核对，不足即告警。COMPLIANCE 模式的保留期不能缩短，开发环境设为 1 天。

**上线顺序**

1. 运维准备：创建启用对象锁的 `iot-audit-seal`（已有桶不能转换），增加 `iot-iam` 身份并从 `iot-app` 移除 `iot-archive`，下发 iam 与 pki 的 NATS 授权（见下），准备 iam 的调用方密钥与 processor、ota、scheduler 的公钥。
2. 执行迁移。旧版本 iam 在新结构上可继续运行。
3. 部署 push、notify 的读取方，再部署 `iam-egress`。
4. 部署 apigw，使新方法有路由，随后滚动 iam。processor、ota、scheduler 的公钥与 `principal_token.keys` 中的服务名、主体类型随 iam 的新镜像在同一步生效，之前由 Chart 的 `deferredIssuers` 去掉，见[部署与运维](p4-operations.md)第 5.1 节。滚动期间第二步请求可能落到旧副本并返回 `UNIMPLEMENTED`，客户端重试即可。旧副本上不带第二步的登录会在下一次刷新时被要求重新登录。
5. iam 全部升级后才部署 device，否则范围受限用户的请求会因 iam 没有 `ResolveResourceGrants` 而失败。填写 `TargetScope` 新字段的其他服务按[契约](p4-contracts.md)第 10 节的次序升级，可以早于 device：旧版 device 忽略新字段，仍只按数据范围判断，资源授权在 device 升级后生效。各服务的失败审计随各自的升级启用，早于 iam 升级的服务所带的 `repeat_count` 会被旧版 `iam-audit` 忽略，记录本身不丢。
6. 核对：`iam sod list` 列出存量冲突；`iam audit verify` 复核首日窗口；确认平台管理员已绑定。

NATS 授权按 subject 与键逐个列出，`IAM_PERMISSIONS` 增加：

- 发布 `task.iam.>` 与 `rt.*.task`，查询 `TASKS` 流，三个 `iam-task-*` durable 的创建、查询、拉取与确认，`dlq.iam.>` 已有。
- `KV_iot_leader` 中 `log-seal.iam`、`directory-sync.iam`、`grant-sweep.iam`、`task-cleanup.iam`、`object-cleanup.iam`、`overview.iam` 的竞选、读取与监听。`purge.iam` 由[清理与注销](p4-purge.md)登记。
- pki 账号增加 `audit.pki.*.failed`。

升级影响须提前通知：所有管理员在升级后 15 分钟内会被要求重新登录并绑定验证器。

**回滚**：应用可回退到上一版本，新表与新列保留。旧版 iam 没有 `ResolveResourceGrants` 与 `BatchGetTenantQuotas`，因此先回退调用它们的服务，再回退 iam，并在同一步恢复 `deferredIssuers`，把 `iam-egress` 放回 `deferredWorkloads`。apigw 不能先于 iam 回退：旧版 apigw 没有第二步登录的路由，新版 iam 又要求管理员完成第二步，管理员会全部无法登录。存在 `deleting`、`purging`、`deleted` 状态的租户时不能回退 iam，旧版本读不出这些行，只能前滚修复。回退前把 `audit.retention` 与 `login_log.retention` 各调大一个回滚期限，因为旧版本的分区维护会不经归档直接删除过期分区。回退后第二步不再执行，等于重新出现 SEC-43 偏差，因此回滚后须恢复 iam.md 第 14 节列出的补偿控制并限时重新升级。以空口令哈希开通的用户在旧版本登录会得到内部错误，不会登录成功。封口在回滚期间停止，恢复后按顺序补齐。迁移不执行 down。

## 15. 实施任务

| 编号 | 内容 | 依赖 | 完成依据 |
|---|---|---|---|
| IA-01 | iam 的 proto、错误原因、事件与契约样例；汇总全部专题的权限目录第 9 版、菜单与角色模板；目录同步只在权限减少时递增 `grant_epoch`；`plans.yaml` 的 `features` 段 | 目录部分依赖各专题北向方法的 proto 声明（契约第 10 节第 1 步） | `buf lint`、`buf breaking`、`TestMenusReconcileWithProto`、`TestTemplateCoverage` 通过，`ota:package:deploy` 已登记为由业务层核对的权限码；第 8.2 节模板表逐项断言，`iam:user:*` 不匹配任免权限码；由第 8 版升到第 9 版后既有长期授权仍可续租，减少权限的升级仍使其失效 |
| IA-02 | `pkg/crypto` 的 TOTP 与恢复码 | — | RFC 4226 附录 D、RFC 6238 附录 B 的 SHA-1 向量全部通过；返回命中时间步 |
| IA-03 | iam 迁移、新表与索引、锁顺序、角色授权 | IA-01 | 空库与存量库迁移通过；每张新表的行级安全用例；旧版本二进制在新结构上通过登录冒烟 |
| IA-04 | 两步登录、过期改密、刷新复核、自助与管理员重置、`iam user reset-mfa` | IA-02、IA-03 | 第 11 节并发表逐项集成测试；Valkey 中断时不降级；刷新拒绝未完成第二步的管理员会话；口令哈希参数提高后，启用第二步的用户登录一次即完成升级 |
| IA-05 | 部署基础：`iam-egress` 工作负载与网络策略、`iot-iam` 身份、从 `iot-app` 移除 `iot-archive`、锁桶、第 14 节的 NATS 授权、iam 调用方密钥与新调用方公钥 | IA-01 | `iam-egress` 注入 PG、NATS、KMS 任一配置即拒绝启动；iam 主单元访问外部地址被网络策略拒绝；`iot-iam` 不能修改保留期；`iot-app` 访问 `iot-archive` 被拒绝，含读、写、删除与列举 |
| IA-06 | `iam-egress` 四个方法与 `pkg/egress` 接入 | IA-05 | 换 issuer、错 nonce、过期、HS256、`none`、跳转、超大响应、慢响应、私网地址逐项拒绝；fuzz 覆盖过滤器模板与声明解析 |
| IA-07 | 身份源管理、OIDC 与 LDAP 登录、自动开通、关联、角色同步 | IA-04、IA-06 | Keycloak 与 OpenLDAP 容器互通；身份源不应答时经 apigw 在 5 秒内得到 `IDENTITY_PROVIDER_UNAVAILABLE`，并写入登录日志与指标；同名不合并；并发首次登录只建一个用户；目录账号超过口令最长期限后仍可登录；角色同步与停用租户并发无死锁；两步之间停用身份源或解除关联后旧挑战失效 |
| IA-08 | LDAP 核对与停止保护 | IA-07 | 删除目录条目后一轮内禁用；超过 10% 时不执行并告警；查询失败不禁用任何人 |
| IA-09 | 三员互斥、任免、开通租户的初始三员、`iam sod list` | IA-03、IA-04 | 五条路径拒绝互斥组合；任命后原口令与原会话失效；并发免职保留至少一名安全管理员 |
| IA-10 | 资源授权（iam 侧）与 `pkg/iamclient` 缓存 | IA-03 | 到期、撤销、广播丢失三种情况在 5 分钟内生效；租约不受影响 |
| IA-11 | 资源授权（device 与 connector、push、command、data、alarm、pki、rule 七个调用方） | IA-10 | 越权矩阵增加「授权」维度：范围外有授权可访问，范围外无授权或动作不符时返回该服务的设备不可见原因（404，见第 5.7 节），列表不包含该设备；只有 `read` 授权时能查看规则执行记录，不能把该设备写进规则；100 万设备列表与计数 P99 ≤ 300 ms |
| IA-12 | 用户与应用配额扣减、iam 的 `BatchGetTenantUsage` 及其调用方登记 | IA-03，QT-3（套餐限额、覆盖值与有效值计算） | 并发创建不超限；下调限额后已有用户不受影响；与登录、角色分配并发无死锁；100 个租户的用量查询 P99 < 500 ms |
| IA-13 | `pkg/lro` 的租户列出方式、`pkg/oss` 接入、用户导入与 `iam-task-user-import` 的五处登记、批量重置口令 | IA-05、IA-09、IA-12 | 1 万行 ≤ 60 秒；每个提交点终止后结果唯一；创建者失权后停止；源文件已删除 |
| IA-14 | 审计与登录日志导出，两个导出 durable 的五处登记，push 种类登记 | IA-13 | 100 万行完成且行数一致；公式转义；取消后无残留 multipart |
| IA-15 | `pkg/oss` 条件写、锁字段、列举版本；封口、复核、`iam audit verify`、`acknowledge` | IA-03、IA-05 | 第 5.10 节中断表逐项测试；改、删、插一行与覆盖、删除清单均报出；旧格式版本可复核；数据库恢复到较早时间点后，登记一段小时即可继续封口 |
| IA-16 | 分区归档与到期删除，`iam migrate` 只预建分区 | IA-15 | 行数与摘要一致才删除分区；任一对象失败时分区保留；重跑不改写已登记的对象；`iam migrate up` 不分离也不删除过期分区；到期删除不影响 `iam/purge/` 下的证明，已注销租户的归档照常到期 |
| IA-17 | `pkg/grpcx` 回调与标记、`FailureRecorder`、除 scheduler 外 11 个现有服务与 ota 的装配、pki 授权 | IA-01，`iam-audit` 识别 `repeat_count` | 四类原因可查，含处理函数 panic；没有权限码的自助方法被拒绝时也有记录；每个装配的服务有取值表核对测试；SERVICE 主体与匿名方法不产生记录；通道满与 NATS 中断不影响响应时延；ADR-0043 的方法与地址验证不重复记录 |
| IA-18 | `pkg/dekstore` 公共循环，iam、product、device、rule、notify、alarm 的 `dek status / rewrap / reencrypt`，rule、alarm、notify 的授权迁移，`iam pii reindex` | IA-03 | 中断重跑后旧版本为 0；与业务写并发不丢更新，含用旧版本写入的并发；`rewrap` 后停用旧 KEK，全部可解密；未登记的密文列使测试失败 |
| IA-19 | notify 消费凭据变化，含 `notify-dom-iam` 的授权与五处登记；平台总览 | IA-01 | 重投不重复写站内信；总览与逐租户统计一致 |
| IA-20 | 指标、看板、告警规则测试、SLO、运维手册，更新 security、database-postgresql、configuration、observability、messaging-nats 五份规范与 iam.md、部门 proto 注释 | IA-01～IA-19 | 告警规则测试通过；iam.md 第 14 节 SEC-43 偏差关闭；手册经一次演练 |
| IA-21 | 端到端与安全验收 | 全部 | 见下 |

durable 的五处登记见[契约](p4-contracts.md)第 7.3 节。NATS 授权随首次使用它的任务提交：iam 自己的由 IA-05 先行提交，notify 的随 IA-19，pki 的 `audit.pki.*.failed` 随 IA-17。

端到端用例：平台管理员首次登录绑定；管理员旧会话刷新被拒；恢复码登录后作废；OIDC 首次开通与再次登录；LDAP 离职禁用；安全管理员任命审计员，系统管理员任命被拒；只授权一个分组的用户能控制组内设备、看不到组外设备，撤销后失效；导入 1 万用户并用目录登录；导出审计；改库后复核告警；对象存储停止 1 小时后封口补齐。越权矩阵与 ZAP 扫描由[验收](p4-acceptance.md)统一执行，本专题提供「资源授权」维度与新接口清单。

## 16. 已验证与未验证

以下在本机容器中用合成数据执行。

- **SeaweedFS 4.52 对象锁**：按版本删除、缩短保留期、改为 GOVERNANCE、清除保留、删除桶均被拒绝，普通身份与管理员身份相同，重启后仍有效，到期后可删除。只有读写动作的身份带锁头写入被拒，靠桶默认保留写入成功。覆盖产生新版本，不带版本号删除产生删除标记。直接访问 filer 可以删除锁定版本。
- **TOTP**：标准库实现通过 RFC 4226 附录 D 的 10 个值与 RFC 6238 附录 B 的 6 个 SHA-1 向量。同一时间步重用失败，前后 1 步接受，超出失败。
- **资源授权查询**：PostgreSQL 17.11，100 万设备，数据见第 5.7 节。
- **封口索引**：50 万行写入 18.04 秒 → 19.96 秒，表与索引 1436 → 1535 B/行。
- **已分离分区的读取**：强制行级安全时，所有者未设租户变量会报错。`NO FORCE` 后所有者可读全部租户，应用账号仍被限制。

未验证：Keycloak、OpenLDAP、AD 的真实互通（IA-06、IA-07）；旧版本二进制遇到空口令哈希的行为，按代码推断为内部错误（IA-04）；失败审计的限量参数与额外时延（IA-17）；100 万行导出的时长（IA-14）；生产部署中 filer 端口的隔离（IA-05）。

## 17. 已确定的问题

| 编号 | 问题 | 决定 | 依据 |
|---|---|---|---|
| Q1 | 字典、系统配置、菜单与套餐在线编辑是否移出验收清单 | 移出，见第 3 节 | 契约 Q8 |
| Q2 | 管理员升级后是否设绑定宽限期 | 不设。需要宽限期时须在 SEC-43 登记新的偏差与截止日期 | 契约 Q11 |
| Q3 | 审计与登录日志的归档年限 | 1 年，M1 每秒 135 条时约 4.2 TB（压缩前）。锁桶保留 790 天，只能延长 | 契约 Q12 |

## 18. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-12-27 | 作者自检 | 提交评审 | 按移交项、契约字段、重投与崩溃、跨租户输入逐项核对 |
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过 | 归档年限改为 1 年，见 [0269](../0269-p4-design-decisions.md) |
