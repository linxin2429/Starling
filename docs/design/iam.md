# iam 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/iam`（部署单元：1 个，`iam serve`；另有一次性 / 运维子命令 `migrate`、`bootstrap`、`seed`、`user unlock`、`dek rewrap`） |
| 负责人 | iam 首席设计者（P1） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | **已批准**（2026-11-09：所有者接受 ADR-0025～0028，Q3、Q8、Q9 按建议定稿，规范修订随改动记录 0025 完成，见第 20、21 节） |
| 日期 | 2026-11-09 |
| 实施阶段 | P1（iam 核心）；第 3 节列出后移到 P4 的部分 |
| 关联 ADR | [ADR-0025 登录标识与租户路由](../adr/0025-iam-login-identity-and-tenant-routing.md)、[ADR-0026 会话、refresh 令牌族与吊销 / 权限变更分发](../adr/0026-session-refresh-family-and-revocation-fanout.md)、[ADR-0027 内部主体令牌签名密钥分发](../adr/0027-internal-principal-token-keys.md)、[ADR-0028 业务审计管道与 AuditRecord 契约](../adr/0028-business-audit-pipeline.md)；相关：ADR-0006（PG 分库与 RLS）、ADR-0010（UUIDv7）、ADR-0017 / ADR-0023（Valkey 与限流）、ADR-0018（gRPC-Gateway 与 AIP） |
| 关联改动记录 | [0024 P1 iam 设计与契约冻结](../0024-iam-design-and-contracts.md)、[0025 设计收尾：ADR 接受、开放问题定稿与规范修订](../0025-iam-design-finalization.md) |
| 上游设计 | [总体设计](../architecture/platform-design.md) §2、§5.5、§5.10、§5.11、§6 iam、§10 P1 |

> **P3 增量设计。** [P3 接入设计](p3-integration.md) §3 定义持续授权的代次、批量复核、APP 密钥引用、通知收件人解析与配额观测。权限目录和角色模板按契约增量登记。
>
> **P4 增量设计。** 第 1 批已登记接口和权限目录第 9 版，业务能力按后续批次上线。多因素认证、外部身份源、三员任免、资源授权、导入导出与审计完整性见 [P4 IAM 设计](p4-iam.md)，套餐限额见[配额与计量](p4-quota.md)，租户注销见[清理与注销](p4-purge.md)。本文正文描述已实现的行为，标注 P4 的内容以这三份设计为准。

## 1. 背景

- **业务场景**：iam 是平台的身份根。它管理租户、用户、部门、角色与数据权限，签发控制台用户的访问令牌，为 apigw 提供 AK/SK 校验所需的密钥，为所有服务提供角色权限（`pkg/authz.RoleProvider` 的数据源），并统一存储全平台的业务审计日志与登录日志。
- **现状与问题**：P0 已完成 `pkg/authn`（令牌签发 / 校验、JWKS、AK/SK 签名）、`pkg/authz`（权限码匹配、Authorizer、ScopeFilter）、`pkg/crypto`（信封加密、argon2id）、`pkg/db`（RLS、分区、迁移）、`pkg/mq`（outbox / inbox / consumer）等基础库，但没有任何业务服务；以下跨服务问题在 pkg 中没有答案，需要由 iam 设计给出：
  - 登录、refresh、AK 查找时租户未知，与「租户只来自主体」（PG-24）和「跨租户只限登记的平台任务」（PG-28）冲突；
  - 会话吊销信息归 apigw 的 Valkey（LAY-41），由 iam 产生；
  - 权限变更要让每个服务副本都调用 `Authorizer.ObserveVersion`，而 durable consumer 只投递给一个副本；
  - `AuthRule.audit` 没有执行者，审计消息也没有 proto；
  - 内部主体令牌的签名密钥由谁持有没有规定。
- **与其他服务的关系**：apigw 依赖 iam 的 JWKS、`ResolveAccessKey` 与令牌吊销事件；全部服务经 `ResolveRolePermissions` / `ExpandDepartments` 与权限变更广播实现鉴权与数据范围；全部服务经 AUDIT 流把审计交给 iam；data 服务（P2）订阅租户创建事件建立 TDengine 档位路由。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 租户：创建（单事务初始化管理员、内置角色、安全策略、存储档位）、停用 / 启用、套餐与功能开关 | 创建租户后其管理员可登录；停用后该租户登录与刷新被拒（停用前的会话重新启用后也不能刷新）、apigw 在 5 秒内拒绝其访问令牌 |
| G2 | 用户、部门树、角色权限菜单、数据权限（全部 / 本部门及下级 / 本部门 / 本人 / 自定义）；可授予性与目标可管理性（防越权提升） | P1 e2e：RBAC、数据权限、BOLA 场景通过；越权矩阵覆盖 iam 全部对外 RPC × 主体类型（USER / APP / SERVICE）× 权限 / 数据范围 / 目标用户 |
| G3 | 登录：口令 + 验证码 + 失败锁定（自动到期）+ 口令策略（含弱口令表与历史）；访问令牌 EdDSA JWT 15 分钟（kid、pv、uv）；refresh 存服务端状态、每次轮换、重放即吊销会话族；注销与吊销（按会话 / 用户授权版本，不比较时间）；JWKS | 登录 P99 < 500ms；重放检测用例、吊销传播用例（含同一用户连续吊销两个会话）通过；用户枚举与定时攻击用例通过（含租户编码不存在、锁定 24 小时后） |
| G4 | 应用 AK/SK：范围、IP 白名单、限流参数、轮换；SK 信封加密；`ResolveAccessKey` 内部契约（调用方仅限 apigw）；DEKStore 的 PG 实现（L-13） | e2e：AK/SK 调用、轮换宽限、禁用后 60 秒内失效；角色权限变化后 AK 调用不出现 401 |
| G5 | 权限数据源：`ResolveRolePermissions`、`ExpandDepartments`、租户级 perm_ver / 部门树版本与变更广播（L-14）；各服务以自身服务身份调用（ADR-0027） | 修改角色权限后，任一服务副本在 5 秒内拒绝旧令牌（返回需刷新）；NATS 重连后旧令牌仍被判为陈旧 |
| G6 | 审计：消费 AUDIT 落库、登录日志直写、按月分区、保留 ≥ 180 天、游标查询；partman 接 leader（L-17） | 审计消费幂等（重复投递不产生重复行）；分区不足告警可触发 |
| G7 | 平台引导：平台租户与超级管理员（L-26） | `iam bootstrap` 幂等（已存在时不修改任何凭据）；生产拒绝不合规的初始口令；超级管理员首次登录必须改密 |

## 3. 非目标

| 能力 | 处理 | 理由 |
|---|---|---|
| MFA / TOTP | **P4**（所有者已定 Q1 方案 b）；P1 落实补偿控制（第 14 节「管理员 MFA 偏差与补偿控制」），正式登记为 SEC-43 偏差，截止 P4，设计见 [P4 IAM 设计](p4-iam.md) §5.1、§5.2；P1 预留：`amr` 声明、`features.totp` 开关（默认关闭，P4 移除，多因素认证不作为可关闭的功能） | 0004 §3.5.4 的 P1 清单未列；SEC-43 要求管理员 MFA，P1 不满足，偏差已由所有者确认 |
| OIDC / LDAP、首次登录开通 | P4，见 [P4 IAM 设计](p4-iam.md) §5.3～5.5 | 需要 egress 出站与第三方库评审 |
| 配额扣减 | P4，限额与分发见[配额与计量](p4-quota.md)，用户与应用的扣减见 [P4 IAM 设计](p4-iam.md) §5.14；套餐模型预留 | 设计 §10 P4「配额」 |
| 租户注销、`TenantService.DeleteTenant` | P4，见[清理与注销](p4-purge.md)；租户状态机预留 | 设计 §10 P4 |
| 三员分立的互斥绑定校验 | P4；P1 提供三员内置角色模板（权限已互斥），并以「可授予性 + 目标可管理性」保证系统管理员不能开通、重置、禁用或改动安全管理员与审计管理员（第 9.4 节）；三员账号在 P1 由平台超级管理员代租户开通 | 设计 §10 P4「IAM 全量」，见 [P4 IAM 设计](p4-iam.md) §5.6 |
| 客户（B2B2C）层级 | 预留：`department.kind` 的 `customer` 取值，P1 只接受 `department` | 设计 §5.10，P7 资产维度一起落地 |
| 资源授权（对单个资源授权给用户 / 角色） | P1 **只冻结数据模型设计**（第 8.6 节），表与 API 随 P4 一起迁移，见 [P4 IAM 设计](p4-iam.md) §5.7 | 没有消费方的空表不入库，避免提前固化 schema（PG-52） |
| 用户批量导入（导入任务） | **后移到 P4**，见 [P4 IAM 设计](p4-iam.md) §5.8；P1 提供 `BatchCreateUsers`（≤ 100，原子） | 导入任务框架（`pkg/lro`）与 S3 客户端（`pkg/oss`）由 device 导入（P1）先建立，iam 随后复用（ADR-0036）；成本不可控 |
| 审计 / 登录日志导出 | **后移到 P4**（导出任务 + `iot-exports`），见 [P4 IAM 设计](p4-iam.md) §5.9；P1 提供游标查询 | 同上；`pkg` 尚无 S3 客户端 |
| 平台运营总览 | P4，见 [P4 IAM 设计](p4-iam.md) §5.13 | 0004 P1 清单未列 |
| 系统配置、字典、平台菜单 / 套餐的在线编辑 | 菜单与套餐由 iam 内嵌的平台目录随版本发布。这些项目不提供（[P4 契约](p4-contracts.md) §13 Q8） | 没有使用方，理由见 [P4 IAM 设计](p4-iam.md) §3 |
| 失败操作的审计 | P1 只审计成功的变更（同事务）；失败审计在 P4 由 `pkg/grpcx` 的失败回调与 `pkg/audit` 提供，见 [P4 IAM 设计](p4-iam.md) §5.11 | ADR-0028、[ADR-0065](../adr/0065-audit-integrity-and-failure-audit.md) |
| 审计防篡改（小时摘要与锁定清单） | P4，见 [P4 IAM 设计](p4-iam.md) §5.10；P1 登记为已知缺口：只追加靠 REVOKE，表 owner 与 DBA 仍可改（第 14 节） | 需要对象存储 WORM 与归档能力 |
| apigw 本身 | 不在本服务内；iam 提供 apigw 所需的全部契约（第 9.3 节） | — |

## 4. 架构

```mermaid
flowchart LR
  subgraph callers["调用方"]
    GW["apigw（REST 转码、令牌校验、吊销表、代租户改写）"]
    PEER["其他服务（authz / ScopeFilter，经 pkg/iamclient 以自身服务身份调用）"]
    OPS["运维 Job（iam bootstrap / seed / user unlock）"]
  end
  subgraph iam["services/iam（iam serve）"]
    direction TB
    SRV["service 传输层<br/>12 个 gRPC 服务 / JWKS HTTP<br/>iam-audit 消费者 / 权限广播订阅"]
    BIZ["biz 领域层<br/>租户 · 用户 · 部门 · 角色 · 数据范围 · 可授予性<br/>认证 · 会话 · 应用 · 审计 · 平台目录同步"]
    DATA["data 数据层<br/>GORM 仓储 · outbox · DEKStore（独立连接池）<br/>Valkey（验证码 / 失败计数 / 锁标记）· 平台目录"]
    BG["后台组件<br/>outbox relay · partman · 会话清理 · 访问密钥清理 · 目录同步"]
    SRV --> BIZ
    DATA --> BIZ
    BG --> DATA
  end
  subgraph deps["依赖"]
    PG[("PostgreSQL iot_iam")]
    VK[("Valkey（ACL 用户 iam）")]
    BUS[["NATS JetStream"]]
    KMS["KMS / OpenBao Transit"]
  end
  GW -->|"gRPC + apigw 签发的内部主体令牌"| SRV
  PEER -->|"InternalService（服务令牌，kid 与服务名绑定）"| SRV
  GW -->|"GET /.well-known/jwks.json"| SRV
  OPS -->|"直连库（迁移账号 / 应用账号），不经 gRPC"| PG
  BUS -->|"AUDIT audit.&gt;"| SRV
  BUS -->|"core 订阅 dom.iam.permission.changed"| SRV
  DATA --> PG
  DATA --> VK
  DATA --> KMS
  BG -->|"outbox → DOMAIN / AUDIT"| BUS
```

**组件说明**

| 组件 | 职责 | 部署单元 / 副本 | 备注 |
|---|---|---|---|
| service | proto ↔ 领域模型、update_mask 白名单映射、AIP-160 过滤解析、分页令牌、错误映射；消费者与订阅 | `iam serve`，≥ 3 副本 | grpcx 拦截器完成认证、主体类型与权限码校验；服务主体另按调用方白名单判定（第 9.2 节） |
| biz | 用例编排、领域规则（口令策略、锁定、数据范围合成、可授予性与目标可管理性、版本递增时机） | 同上 | 不依赖 proto / pgx / GORM / redis / nats；加密、令牌、哈希经接口注入 |
| data | GORM 仓储、Transactor、outbox 写入、审计写入、DEKStore、Valkey、平台目录加载、pkg 适配器 | 同上 | `internal/data/{migrations,models.go}` |
| 后台组件 | outbox relay（leader `outbox.iam`）、partman（leader `partman.iam`）、会话清理（leader `cleanup.iam`）、访问密钥清理（leader `access-key-cleanup.iam`）、平台目录同步（leader `catalog.iam`）、登录安全样本（leader `security-sample.iam`） | 每副本运行，leader 执行 | 均为 `app.Component` |
| `iam migrate` | goose 迁移 + 迁移后执行一次 partman | K8s Job / compose 一次性服务 | 账号 `iam_migrator` |
| `iam bootstrap` | 平台租户与超级管理员**不存在时**创建；已存在时不需要任何创建参数，不修改任何数据（含口令与需改密标志），只输出提示并以 0 结束 | K8s Job / compose 一次性服务 | 账号 `iam_app`；参数 `--admin-password-file`（创建时必填，secret 文件 ≤ 4 KiB）、`--admin-username`（默认 `admin`）、`--admin-display-name`、`--platform-login-cidrs`（平台租户登录 IP 白名单，生产创建时必填，不得含前缀长度为 0 的条目）；生产的初始口令须通过口令策略且不在弱口令表、开发前缀与 `DenySHA256` 中，否则返回 `PASSWORD_POLICY_VIOLATED`（`rule=deployment_secret`）；并发执行时后到者复查后按「已存在」结束；写审计（actor `system:iam-bootstrap`）；完成后提示删除 secret |
| `iam seed demo` | 本地 / e2e 演示租户与用户（替代 iotctl 经 gRPC 写入）：租户 `demo`（套餐 `standard`），用户 `admin`（`tenant_admin`）与 `viewer`（`tenant_viewer`），共用 `--password-file` 的口令，不需改密。额外指定 `--tenant-code` 和 `--tenant-id` 时创建独立测试租户，必须用非平台、非 demo 编码及 UUIDv7。同编码已有不同 ID 时拒绝写入 | compose 一次性服务（`make seed` 调用） | `app.env=prod` 时拒绝执行；编码 `demo` 已存在即跳过，并发执行时后到者复查后跳过；直连库，经与 `CreateTenant` 相同的建租户事务写入，写审计（actor `system:iam-seed`） |
| `iam user unlock` | break-glass：解除锁定 / 清零失败计数，可选强制下线；参数 `--tenant`（租户编码）、`--username`、`--force-logout` | 运维手工执行（K8s Job） | 直连库**并连接 Valkey**：与 `UnlockUser` 共用同一个 biz 端口，用 `key_hash_key` 算出 `tkey` / `uhash` 后删除 `lk`、`lf` 键，同时清零库内计数与 `locked_until`；Valkey 不可达时明确提示「库内已解锁，Valkey 锁标记将在 TTL 到期后消失」并以非零退出码结束；每次执行都写平台租户审计（actor `system:iam-cli`），`--force-logout` 的会话吊销与审计（租户内与平台租户）在同一事务内提交 |
| `iam dek rewrap` | KEK 轮换后重新包装 DEK，并先清理孤儿 DEK（唯一的平台任务） | 运维 Job | `iam_platform` + `db.AsPlatform` |

**关键设计决策**

| # | 决策 | 理由 / 出处 |
|---|---|---|
| D1 | 登录标识为「租户编码 + 登录名」，租户编码在平台级 `tenant` 表中定位租户后进入租户事务 | 认证路径不需要平台账号与跨租户查询（ADR-0025） |
| D2 | refresh token 与 AK 自带租户路由信息（`rt1.…`、`ak1-…`），服务端据此 `WithTenant` | 同上；AK / refresh 查找无需全局索引表 |
| D3 | 平台租户使用固定 ID `00000000-0000-7000-8000-000000000001`、编码 `platform`；不针对任何租户的平台级审计归入平台租户 | 不使用全零 UUID（`TenantOptional` 陷阱） |
| D4 | 会话 = 一个 refresh 令牌族；refresh token 为「代数 + HMAC（定长二进制输入）」，服务端只存代数与盐；旧代数被使用即吊销整个会话，5 秒宽限内幂等重发 | 完整重放检测且表不随刷新增长（ADR-0026） |
| D5 | 令牌失效经 `dom.iam.token.revoked` 交给 apigw（durable）与 push（每个副本 core 订阅，ADR-0045），正常路径的判定**不比较时间**：会话吊销按 sid 集合，角色 / 部门变化按用户授权版本 `uv`；租户权限版本与部门树版本经 `dom.iam.permission.changed` core 广播到使用 `pkg/authz` 的各服务副本（apigw 不订阅，ADR-0031）；apigw 吊销表丢失后的恢复窗口（20 分钟）内例外，按纪元比较令牌 `iat` 要求刷新（ADR-0031） | LAY-41 + 每副本都需收到；消除 iat 秒级精度与时钟偏差问题（ADR-0026、ADR-0031） |
| D6 | 三个版本各司其职：租户 `perm_version`（角色权限 / 数据范围 / 删除角色 / 目录升级）、租户 `org_tree_version`（部门结构，只影响展开缓存，不使令牌失效）、用户 `authz_version`（该用户的角色或部门变化） | 避免一次部门或用户编辑使整个租户的令牌失效 |
| D7 | 用户访问令牌私钥由 iam 独占；内部主体令牌**每个签发方一把独立密钥**，验签时 kid 与「允许的主体类型 + 服务名」绑定：USER / APP 主体只接受 apigw 的 kid，SERVICE 主体的 sub 必须等于 kid 登记的服务名；发往 iam 的内部令牌使用 iam **专用受众** `iot-internal-iam`，iam 只接受该受众 | 任一业务服务被攻破不能伪造用户或其他服务，也不能把 grpcx 透传给它的用户 / 平台管理员令牌重放到 iam（受众不符即拒）；业务服务之间的透传重放与服务主体默认放行登记为剩余风险（ADR-0027、Q4） |
| D8 | 其他服务调用 iam `InternalService` 一律用自己的服务身份（丢弃上游用户令牌，令牌受众为 `iot-internal-iam`）；iam 对服务主体按配置的调用方白名单逐方法放行，`ResolveAccessKey` 只放行 apigw | 解决 grpcx 透传上游令牌导致 internal 方法被拒，同时把 SK 暴露面限定到 apigw |
| D9 | 平台管理员代租户操作：apigw 校验 `padm` 后把内部主体的 `tid` 改写为目标租户、新增声明 `htid` 记录原租户；iam 与各服务一律只从主体取租户，不读 `x-tenant-id` | 现有 `CheckTenant` / `ScopeFilter` 无需修改即可工作；审计取 `htid` 为 `actor_tenant_id` |
| D10 | 审计由业务在事务内经 outbox 显式写入 `AuditRecord`（`iot.event.v1`），字段脱敏依据 `(iot.common.v1.sensitivity)`；iam-audit 校验来源、租户、操作者租户与时间后落库，平台人员的跨租户操作在平台租户另存一份副本 | ADR-0028 |
| D11 | 菜单、角色模板、套餐为 iam 内嵌的平台目录（YAML，带单调的目录版本），内置角色的权限由 leader 同步到库中 | 所有副本从库中读权限，滚动升级期间结果一致（第 5.3 节） |
| D12 | 平台账号（`iam_platform`）只用于 DEK 的 `ListStale` / 重新包装这一项平台任务 | 把对待决事项 2a 的依赖降到最低（第 8.3 节） |
| D13 | 授权管理同时校验「可授予性」（授出的权限与数据范围不超过调用方）与「目标可管理性」（被操作的用户或应用的权限被调用方覆盖） | 防越权提升，P1 即保证三员分立不被系统管理员绕过，低权限的应用管理员也不能为高权限应用签发密钥（第 9.4 节） |
| D14 | 数据访问用 GORM（手写模型、显式列名），列表的动态过滤与排序经列白名单构造 GORM 条件 | ADR-0029（取代原「sqlc + squirrel」）；PG-38、PG-39、PG-71 至 PG-74 |

## 5. 领域模型

### 5.1 概念与关系

| 概念 | 说明 | 所在表 |
|---|---|---|
| 租户 Tenant | 隔离边界；编码全局唯一；套餐决定默认存储档位与功能；平台租户是特殊租户 | `tenant`（平台级） |
| 租户设置 | 安全策略 + 租户权限版本、部门树版本、平台目录版本 | `tenant_setting` |
| 部门 Department | 租户内的树，物化路径；数据范围的基础 | `department` |
| 用户 User | 登录名租户内唯一；一个主部门；状态 active / disabled；锁定为叠加状态（自动到期）；用户授权版本 | `iam_user` |
| 角色 Role | 权限模式集合 + 数据范围；内置角色引用平台模板（`template_code`），权限由目录同步写入；全部角色的权限都存 `role_permission` | `role`、`role_permission`、`role_department` |
| 角色绑定 | 用户或应用 ↔ 角色 | `role_binding` |
| 会话 Session | 一次登录；refresh 令牌族 | `session` |
| 应用 App / 访问密钥 AccessKey | 开放平台调用主体与其 AK/SK（每应用 ≤ 2 个有效密钥） | `app`、`app_access_key` |
| 数据密钥 DEK | 每租户的信封加密数据密钥（`pkg/crypto.DEKStore`） | `tenant_data_key` |
| 审计日志 / 登录日志 | 只追加的月分区表 | `audit_log`、`login_log` |
| 平台目录 | 菜单树（含权限码）、角色模板、套餐 | 内嵌 YAML（`internal/data/catalog`） |

### 5.2 访问令牌声明

由 `pkg/authn.UserTokenIssuer` 签发（`alg=EdDSA`、`typ=at+jwt`、`kid`，`iss=starling`、`aud=iot-api`，TTL 15 分钟）：

| 声明 | 来源 | 说明 |
|---|---|---|
| `sub` | 用户 ID | — |
| `tid` | 租户 ID | 用户所属租户；平台管理员为平台租户 ID（代租户时由 apigw 在**内部主体令牌**中改写，用户令牌本身不变） |
| `sid` | 会话 ID | apigw 按 sid 判定会话吊销、注销 |
| `roles` | 角色编码 | `RoleProvider` 的查询键 |
| `ds` / `orgs` | 数据范围合成结果（第 8.4 节） | 只放 roots / exact / custom，不放展开结果；`orgs` 最多 50 个（标准 UUID 约 2 KB，令牌总长约 3 KB，远低于 8 KB 请求头预算），`pkg/authn` 签发时校验上限（P-A1） |
| `pv` | 租户 perm_version（签发时读取） | 与 `Grant.Version` 同源 |
| `uv` | 用户 authz_version（签发时读取，**新增声明**，P-A1） | apigw 与 push 据 `token.revoked` 的 `min_user_version` 判定是否需刷新 |
| `amr` | `["pwd"]` | P4 起取自 `session.auth_methods`，取值 `pwd`、`ldap`、`oidc`、`otp`、`mfa`，见 [P4 IAM 设计](p4-iam.md) §5.2 |
| `padm` | 用户在平台租户内且绑定内置角色 `platform_super_admin` | authz 平台管理员旁路 |
| `jti` / `iat` / `exp` | 签发方生成 | 正常路径的吊销判定不使用 `iat`；只有吊销表恢复窗口内按纪元比较 `iat`（第 6.3 节，ADR-0031）；apigw 拒绝 `exp − iat` 超过其 `user_token.ttl` 的令牌 |

内部主体令牌（apigw 签发，60 秒）在上表基础上新增 `htid`（P-A1，`principal.Principal.HomeTenantID`）：只在代租户操作时出现，值为操作者所属租户；此时 `tid` 为目标租户、`roles=[]`、`pv=0`、`ds=ALL`（平台管理员在目标租户内的旁路不依赖角色，见第 9.3 节）。应用主体的 `sub` 为应用 UUID，`pv=0`。

### 5.3 三个版本号

| 版本 | 存放 | 递增时机（同一事务内 `UPDATE … RETURNING`，并写 outbox） | 作用 |
|---|---|---|---|
| 租户权限版本 `perm_version` | `tenant_setting.perm_version` | 角色权限集合变化、角色数据范围 / 自定义部门变化、删除角色、平台目录升级使内置角色权限变化、禁用或删除无有效会话的用户、套餐或生效功能收缩 | 令牌 `pv`；各服务 `Authorizer.ObserveVersion`；令牌 `pv` 小于观察值 → `ErrStalePermission`（客户端刷新），大于 → `ErrPermissionNotSynced` |
| 租户部门树版本 `org_tree_version` | `tenant_setting.org_tree_version` | 部门创建、移动、删除 | 只用于 `ExpandDepartments` 的缓存失效；**不**使任何令牌失效（令牌不含展开结果） |
| 用户授权版本 `authz_version` | `iam_user.authz_version` | 分配用户角色、修改用户部门 | 令牌 `uv`；`token.revoked(refresh_allowed=true, min_user_version)`，只让该用户的令牌需刷新 |

- 两个租户版本的变化都经 `dom.iam.permission.changed` 广播（载荷同时带两个当前值）。新建用户、新建角色（未被引用）不影响任何已签发令牌，不递增任何版本。
- **加锁与读取一致性**（全部写事务为默认的 READ COMMITTED；规则按「锁什么、按什么顺序、读的先后」三方面写定，T1～T5 的仓储实现与并发集成测试据此核对）：
  - **全局锁顺序**：`tenant_setting` → `tenant` 行 → 被引用的 `role` / `department` 行 → `iam_user` → `session` → `app` / `app_access_key`（P4 新表的位置见 [P4 IAM 设计](p4-iam.md) §7）。任何事务只能按此顺序取锁；需要先知道 `user_id` 的路径（刷新）先做一次**不加锁**的读取，再按顺序加锁并在锁内复核。
  - **租户行与安全策略**：TenantService 的写路径（`UpdateTenant`、`DisableTenant`、`EnableTenant`）先对目标租户的 `tenant_setting` 行取串行锁，再对 `tenant` 行 `FOR UPDATE`。`UpdateSecurityPolicy` 只取租户级串行锁（`tenant_setting` 行 `FOR UPDATE`），锁后读取已存储策略。`CreateTenant`（含 `iam bootstrap`、`iam seed demo`）只插入新行，并发同编码时后到者在 `uk_tenant_code` 上等待并得到唯一冲突。
  - **租户级串行**（第一步 `SELECT … FROM tenant_setting WHERE tenant_id = $1 FOR UPDATE`）：凡递增租户版本的事务（角色变更与删除、部门创建 / 移动 / 删除、目录同步），以及会改变「有效系统管理员集合」的事务——`DisableUser`、`DeleteUser`、`AssignUserRoles`（不论是否涉及管理员角色，一律串行，低频操作），以及 `UpdateUser`（调部门，含移出部门；部门不变时不取）。由此消除并发移动成环、「最后一个系统管理员」与 `DeleteRole` / `AssignUserRoles` 之间的写偏斜，以及 `UpdateRole`（改数据范围，按被授予者的旧部门判定）× 调部门（按用户的旧角色判定）的写偏斜。
  - **被引用行**：`AssignUserRoles`、`CreateUser`（初始角色）、`UpdateApp` / `CreateApp`（角色）对引用的 `role` 行 `FOR KEY SHARE`，`UpdateRole` / `DeleteRole` 对 `role` 行 `FOR UPDATE`；`CreateUser`、`BatchCreateUsers`、`UpdateUser`（调部门）对目标 `department` 行 `FOR KEY SHARE`，`DeleteDepartment` 在租户级锁之后对 `department` 行 `FOR UPDATE` 再检查「无下级、无成员」。被引用行在锁内不存在即返回对应的 `*_NOT_FOUND`。
  - **应用与访问密钥**：`CreateApp`、`EnableApp`、`DisableApp`、`DeleteApp`、`DeleteAccessKey` 与 update_mask 含 `roles`、`scopes` 或 `owner` 的 `UpdateApp` 先取租户级锁（与 `UpdateRole`、`DisableUser`、`DeleteUser`、调部门串行，消除「负责人移交 × 角色数据范围」的写偏斜，并使应用数上限准确）；随后对引用的角色 `FOR KEY SHARE`、负责人 `FOR SHARE`，最后对应用行 `FOR UPDATE`。其余应用与密钥写操作只锁应用行、之后只做无锁读取，`CreateAccessKey` / `RotateAccessKey` 在应用行锁内统计有效密钥。`DisableUser` / `DeleteUser` 联动禁用应用时在 `session` 之后对应用行 `FOR UPDATE`。过期密钥清理不锁应用行，以 `FOR UPDATE SKIP LOCKED` 选取要删除的密钥。`ResolveAccessKey` 在 `REPEATABLE READ` 只读快照中读取租户、密钥、应用、角色与负责人，SK 在事务外解密。
  - **用户级**：递增用户版本的事务在上述锁之后执行 `UPDATE iam_user SET authz_version = authz_version + 1 … RETURNING`；会话吊销类事务（禁用、删除、重置口令）先 `UPDATE iam_user` 再 `UPDATE session … RETURNING id`。
  - **登录**（含 `ChangeExpiredPassword`）：事务第一条语句为 `SELECT … FROM tenant … FOR SHARE`（与 `DisableTenant` 的 `FOR UPDATE` 串行：停用先提交则锁内复核命中 `TENANT_DISABLED`，登录先提交则会话早于 `sessions_not_before`、不能刷新）→ `SELECT … FROM iam_user … FOR UPDATE`（登录随后要更新失败计数与 `last_login_*`，统一取排他锁，避免共享锁升级死锁，也使并发登录的会话上限判定互斥）→ 锁内复核（第 6.1 节）→ **先读 `perm_version`、再读角色绑定与数据范围** → 吊销超额会话 → `INSERT session`。
  - **刷新**：先在 `REPEATABLE READ` 只读快照中无锁读 `session`，用其盐校验 MAC（盐与 `user_id` 在会话创建后不变；伪造的令牌不取任何行锁、不消耗会话限流额度）→ 按会话限流 → 加锁事务：`SELECT … FROM tenant … FOR SHARE` → `SELECT … FROM iam_user … FOR SHARE`（刷新不改用户行；与 `authz_version` 递增、登录互斥）→ `SELECT … FROM session … FOR UPDATE` 并复核状态与代数 → 先读 `perm_version`、再读角色与数据范围。
  - **为什么先读 `perm_version`**：签发路径不锁 `tenant_setting`，READ COMMITTED 下每条语句各取一次快照。先读版本再读角色，交错时只会得到「旧 pv + 新数据范围」，authz 观察到新版本后判它陈旧、客户端刷新即可；反过来的顺序可能签出「新 pv + 旧数据范围」的令牌并一直有效到过期（违反 G5）。
  - **只读快照**：`ResolveRolePermissions` 与 `ExpandDepartments` 都以 `REPEATABLE READ` 只读事务在同一快照中读取结果与对应版本（`perm_version` / `org_tree_version`），缓存方不会把旧结果记在新版本下。登录、刷新、内部 RPC 一律走主库，不使用 PG-06 的只读副本。
  - 死锁与序列化失败（40P01 / 40001）由 `pkg/db.InTx` 重试兜底，但按上述顺序在正常路径上不应出现；并发集成测试断言不发生死锁重试（第 17 节）。
- **平台目录同步**（取代「比对模板摘要」）：角色模板 YAML 带单调整数 `catalog_version`（单测校验：模板内容摘要变化而版本未递增则失败）。内置角色的权限像自定义角色一样存入 `role_permission`。leader `catalog.iam` 在启动与每 10 分钟逐租户执行：`WithTenant` 事务内 `SELECT … FROM tenant_setting … FOR UPDATE`，仅当库中 `catalog_version` **小于**二进制中的版本时，重写内置角色的权限与数据范围、补建新增的内置角色、递增 `perm_version`、写 `permission.changed`（`REASON_ROLE_TEMPLATE_CHANGED`）与平台审计，并把 `catalog_version` 设为新值。覆盖前逐个读取内置角色的实际权限和数据范围。只有权限减少或范围变化才递增 `grant_epoch`。旧版本副本的版本更小，不会回退；所有副本都从库中读权限，滚动升级期间结果一致。`CreateTenant` 按当前目录直接写入并设置 `catalog_version`。

### 5.4 持续授权

[持续授权的完整契约](p3-integration.md#32-权威复核接口)用于排队、再派发、订阅和导出。第 5.3 节的版本继续控制即时令牌。持久授权在首次核准时另行冻结三项正整数，比较时必须相等。普通登录、刷新、登出不会推进这三项代次。

| 生效范围 | 数据库列 | 同事务递增的原因 |
|---|---|---|
| 整个租户 | `tenant.tenant_epoch` | 停用租户，同时更新会话分界时间和租户修订。重新启用时保留原代次 |
| 共享授权 | `tenant_setting.grant_epoch` | 角色权限或范围收缩、删除角色、部门树变化、套餐或生效功能收缩。目录升级以库中实际生效的权限为准，即使跨版本升级，也只在内置角色的权限减少或范围变化时递增，见 [P4 IAM 设计](p4-iam.md) §8.2 |
| 单个主体 | `iam_user.principal_epoch`、`app.principal_epoch` | 停用、删除、移除角色、部门变化或其他不能证明原范围连续的变更。应用还包括更换负责人、收窄 scopes、撤销密钥。用户停用、删除或调部门时，同事务按 ID 加锁并推进其负责的应用 |

各列初值为 1。授权变化、失效广播和 `grant_epoch.advanced` 审计在原事务内提交。审计按变化的资源逐项记录列名、原因和前后代次，值为十进制字符串。数据库错误、整数溢出或审计失败使整个变更回滚。归还权限不会恢复此前已失效的授权。

禁用或删除用户时，存在有效会话则发 `token.revoked`。没有待吊销的会话时，同事务递增 `perm_version` 并发 `permission.changed`，原因是 `REASON_GRANT_EPOCH_CHANGED`。套餐或生效功能收缩也采用该广播，包含保留 `open_api` 但降低存储档位的变更。各副本据此丢弃该租户的旧租约和在途复核。该租户的其他用户可能需要刷新权限版本，已有会话仍有效。

- `BatchCheckGrants` 在主库同一只读快照内检查 1 至 100 项。每项验证主体与租户的归属关系、启用状态、实际权限和数据范围，权限列表取调用方已登记的租户业务码。超过 64 码时拆为同一批中的多项，所有获准项的范围和版本必须相同。APP 另检查负责人、套餐、密钥与应用修订，角色权限与应用 scopes 取交集。旧 APP 内部令牌缺少 `ak_ref`、`app_rev` 时无法发起 P3 授权。
- `pkg/iamclient` 逐项核对顺序、用途、原代次和响应完整性，遇到过载按租户退避，首次 100 毫秒，连续拒绝时翻倍，最多 1 秒。派发许可从发起强复核起最多 1 秒，本地匹配和连接租约最多 5 秒，密钥到期可进一步缩短。调用方每 2 秒续租并核对原业务版本。权限、令牌、应用、停租广播使相关租户的租约和在途结果失效，连接重置或广播解码失败时全部失效。
- 广播到达前，租约管理器已从主库响应看到更高的租户、共享或主体代次时，在同一把锁内撤销旧许可并拒绝迟到的低代次响应。拒绝项不带主体详情，按主体、用途、密钥、应用修订、权限集合和原代次记录复核顺序，防止同一授权的迟到响应推翻较新的结果。不同授权的普通拒绝不影响其他许可。失效标记只保留到相关租约和在途请求过期。
- 本人联系方式验证只允许 notify 对单个直接用户使用 `SELF_ADDRESS_VERIFY`。返回范围固定为 `SELF`，不得用于资源操作。实际手机号或邮箱另经收件人接口取得。该接口只读取本次投递请求的单个字段，先按用户 ID 去重并检查 500 人上限，再与重试名单求交。仅在解封和最小化审计成功后交付，审计只含业务引用、选择器种类数量、结果和人数。
- `security-sample.iam` 在 UTC 分钟结束 30 秒后按有效租户从 `login_log` 汇总登录失败，排除未知租户、验证码挑战、限流与依赖错误。样本与领域事件共用事务，重复封桶沿用首条证据。跳过未完整覆盖的建租户首分钟。在同一 SQL 快照下核实窗口起点所在的 UTC 月分区已挂接、未进入分离流程、月份边界正确。分区缺失、边界异常或读取失败时记录失败指标，不封桶也不发事件。分区正常且没有失败日志才记录完整的零样本。每小时分批清理至少 30 天以前的样本。

## 6. 关键流程

### 6.1 登录

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant G as apigw
  participant S as iam service
  participant B as iam biz
  participant V as Valkey
  participant P as PostgreSQL
  C->>G: POST /api/v1/auth:login（tenant、username、password、captcha）
  G->>G: 按可信代理规则还原客户端 IP；IP 维度限流（iot:rl:apigw:*）
  G->>S: Login（受众 iot-internal-iam 的 apigw 服务令牌 + metadata x-iot-client-ip / x-iot-user-agent）
  S->>S: 只在 apigw kid 签发的令牌伴随时采信 x-iot-client-ip；否则对端地址只用于「未知来源」限流
  S->>B: Login(cmd)
  B->>P: 按编码查平台级 tenant（无 RLS，不需事务）
  B->>B: 租户键 = 租户存在 ? tenant32 : HMAC(编码) 前 32 位（不存在的编码与存在时走同样的计数与锁定）
  B->>V: 限流 iot:rl:iam:login:ip / login:user；读锁标记 iot:iam:lk
  alt 锁标记存在（对存在 / 不存在的登录名一致，此时不读库）
    B-->>S: ACCOUNT_LOCKED（retry_after_seconds）
  end
  B->>P: WithTenant 只读快照：安全策略 + 按登录名取用户（验证码模式与阈值取自生效策略；租户不存在时同样执行两条查询）
  B->>V: 读失败计数 iot:iam:lf（登录名维度）与 iot:iam:lfi（IP 维度）
  alt 需要验证码（ALWAYS，或 AFTER_FAILURES 且任一维度达到阈值）且验证码缺失或错误
    B->>V: GETDEL iot:iam:cap:{id}
    B-->>S: CAPTCHA_REQUIRED / CAPTCHA_INVALID（不计入锁定计数）
  end
  B->>B: argon2id 校验（租户或用户不存在则用固定假哈希；受并发上限保护，事务外执行；库内锁定期间同样执行）
  alt 库内 locked_until 未到期（不论口令对错）
    B->>V: INCR 失败计数与 IP 计数（与不存在的登录名对称）；达到 max_failures 时写锁标记
    B->>P: INSERT login_log（failure_reason = locked；库内不计数、不延长锁定）
    B-->>S: LOGIN_FAILED（与口令错误完全相同，不签发令牌）
  else 口令错误或租户 / 用户不存在
    B->>V: INCR 失败计数与 IP 计数；达到 max_failures 时写锁标记（TTL = lock_duration）并在同一步 DEL 失败计数
    B->>P: 短事务：用户存在则更新库内失败计数；达到 max_failures 时写 locked_until 并把库内计数清零；INSERT login_log（租户不存在时写平台租户并记 attempted_tenant_code）
    B-->>S: LOGIN_FAILED
  else 口令正确
    B->>B: 依次检查：租户状态、用户状态、登录 IP 白名单、口令过期 / 需改密
    B->>B: Login 且 NeedsRehash：事务外重新哈希（全部拒绝判定之后）
    B->>P: WithTenant 事务：SELECT tenant FOR SHARE → SELECT iam_user FOR UPDATE → 锁内复核（state、deleted_at、password_hash、locked_until 与事务外一致，租户仍为 active）→ 读 perm_version → 读角色 / 数据范围 / uv → 超额会话吊销 → INSERT session → 清零库内失败计数、更新 last_login、写回 rehash（不递增 revision）→ INSERT login_log → outbox（被挤下线的会话 → token.revoked）
    B->>V: DEL 失败计数
    B->>B: 签发访问令牌（Ed25519）与 refresh token（HMAC）
    S-->>G: LoginResponse
    G-->>C: 200
  end
```

要点：

- **不可区分**：租户编码不存在、用户不存在、口令错误三者返回同一个 `LOGIN_FAILED`，都执行一次 argon2id，都写一条登录日志（存在的租户写本租户；不存在的编码写平台租户，便于平台安全人员发现探测），DB 写入量对齐；锁定、验证码、限流以「租户键 + HMAC(登录名)」为键，不依赖账号或租户是否存在。安全用例覆盖「编码不存在 / 存在」的耗时差。
- **默认策略下不可区分租户编码**：不存在的编码只能使用平台默认的锁定与验证码策略。租户若修改了 `CaptchaPolicy` / `LockoutPolicy`（例如验证码设为 `ALWAYS`、改阈值或锁定时长），探测者可以据「首次是否要求验证码、第几次失败触发验证码或锁定」区分该编码是否存在。租户编码不是机密（控制台常按子域名公开），P1 接受并登记为已知缺口（第 14 节）；需要隐藏编码的私有化部署可在 `policy_bounds` 中禁止租户自定义这几项。
- **状态类错误只在口令正确后返回**：`TENANT_DISABLED`、`USER_DISABLED`、`LOGIN_IP_DENIED`、`PASSWORD_EXPIRED` 都在口令校验通过后才判定，不构成枚举预言机。`ACCOUNT_LOCKED` **只**由口令校验之前的 Valkey 锁标记产生，而锁标记对存在与不存在的登录名写法相同、TTL 相同，因此「锁定 24 小时后」两者响应仍一致。
- **库内锁定不构成口令预言机**：库内 `locked_until` 未到期时，无论口令对错都返回与口令错误相同的 `LOGIN_FAILED`（照常执行 argon2id 对齐耗时、写登录日志、不签发令牌）。因此 Valkey 故障、锁标记被淘汰或主从切换丢失、锁标记先于库内锁定到期等任何情况下，攻击者都无法借响应差异判断口令是否猜中；合法用户在锁定期内只看到通用失败，这是可接受的代价。库内锁定期内的尝试照常在 Valkey（降级时进程内）递增登录名与 IP 维度的失败计数、达到上限时写锁标记，与不存在的登录名完全对称：锁标记丢失、写入失败或 Valkey 降级时，验证码与 `ACCOUNT_LOCKED` 出现在相同的尝试次数，不泄露登录名是否存在。代价是库内锁定的用户在 Valkey 计数达到上限后得到一个从当时起算 `lock_duration` 的锁标记，可能晚于库内锁定到期（与不存在的登录名相同）。
- **锁定状态只由 `locked_until` 与 `lk` 决定**：写锁的同一步把 Valkey 失败计数（`DEL lf`）与库内失败计数（`failed_login_count = 0`、`failed_window_start = NULL`）一起清零；「库内失败计数」只用于决定何时加锁，不直接判定锁定。锁标记命中的尝试不计数；库内锁定期内的尝试库内不计数、不延长锁定（Valkey 侧照常计数，见上条）。锁定因此一律在 `lock_duration` 后自动结束，不受 `failure_window` 长于锁定时长的影响。
- **锁定一律自动到期**：`lock_duration` 取 1 分钟～4 小时（不再提供「须管理员解锁」），匿名攻击者最多造成有界的锁定；失败计数达到验证码阈值后，没有正确验证码的尝试直接返回 `CAPTCHA_REQUIRED`、不计数，恶意锁定必须逐次破解验证码。管理员可 `UnlockUser` 提前解锁，运维另有 break-glass 子命令 `iam user unlock`（同时清除 Valkey 键）。
- **Valkey 不可用时**（第 8.5、13 节）：iam 内部限流降级为进程内限额的 1/5；失败计数改用**进程内计数**（按 `tkey:uhash`，对存在与不存在的登录名对称，LRU 上限 10 万项）：`CaptchaPolicy` 为 `ALWAYS`、或为 `AFTER_FAILURES` 且进程内计数达到验证码阈值时返回 `UNAVAILABLE`（验证码无法校验，fail closed），未达阈值照常处理；库内失败计数照常累加并在达到 `max_failures` 时写 `locked_until`，锁定期内一律 `LOGIN_FAILED`。每账号的猜测次数因此仍受「`max_failures` 次 / `lock_duration`」约束。平台租户登录一律 `UNAVAILABLE`。
- **锁内复核**：租户状态、用户状态、IP 白名单、口令过期与 argon2id 都在登录事务之外判定。登录事务 `SELECT iam_user FOR UPDATE` 之后重新读取 `state`、`deleted_at`、`password_hash`（或 `password_updated_at`）、`locked_until` 并与事务外的值比较，同时复核租户仍为 `active`；不一致时（期间被禁用、删除、重置口令或锁定）放弃签发，按对应状态错误返回（口令哈希变化按 `LOGIN_FAILED`）。并发的 `DisableUser` / `ResetUserPassword` 因此不会漏掉随后插入的新会话。
- **补充规则**：
  - 口令校验之前的拒绝（锁标记、验证码缺失或错误）同样写登录日志，`RATE_LIMITED` 与 `UNAVAILABLE` 不写（避免攻击时放大写入）；锁标记分支不读库，日志的 `user_id` 为空（存在与不存在对称）。
  - IP 维度与登录名维度使用同一个 `failure_threshold` 判定是否需要验证码（任一维度达到即需要，计数取本次尝试之前的值）。
  - Valkey 锁只由 Valkey 计数产生，不因库内计数达到上限而补写（保持存在与不存在的登录名在 Valkey 侧对称）。
  - 需要重新哈希（`NeedsRehash`，例如上调 argon2id 参数后）时，rehash 放在全部拒绝判定之后、会话事务之前：库内锁定期内或状态拒绝时不会因口令正确而多做一次 argon2id（否则形成口令预言机）。
  - 非「不可用」类的 Valkey 错误（例如锁标记格式非法）fail closed，原样返回，不按降级处理、不继续校验口令。
  - `ChangeExpiredPassword` 的新口令与原口令相同按 `PASSWORD_POLICY_VIOLATED`（`rule = reused`）拒绝，不论 `history_count`。
  - 平台超级管理员（`padm`）登录成功记告警级审计 `session.created`（`ChangeExpiredPassword` 另记 `user.password_changed`）。
  - 认证成功之后的全部写入（会话、改密、吊销、审计、事件）以被认证用户为操作者（`user:<id>`），不使用匿名方法上可能携带的 apigw 服务主体；失败日志与刷新重放的吊销以 `system:iam` 为操作者。
- argon2id 计算在事务外；登录事务只包含会话写入与日志，满足 PG-43。登录事务先锁 `iam_user` 行再统计会话数，并发登录不会超过会话上限。
- 平台租户在生产环境必须配置登录 IP 白名单，否则平台租户登录一律 `LOGIN_IP_DENIED`；平台管理员（`padm`）登录成功产生告警级审计与指标（第 14 节）。
- **`ChangeExpiredPassword`** 复用 Login 的**完整流水线**，判定顺序与对称处理都与 Login 相同：客户端信息可信判定与限流 → 锁标记预检 → 验证码 → argon2id 校验原口令（失败按口令错误计数、锁定，库内锁定期间一律 `LOGIN_FAILED`）→ 租户 / 用户状态 → 登录 IP 白名单（含平台租户强制白名单）→ **只有口令确实已过期或 `is_password_change_required` 为真时才受理**，否则按 `LOGIN_FAILED` 返回 → 新口令策略校验 → 与登录相同的事务（锁内复核、会话上限、登录日志 `event = change_expired_password`）→ `padm` 登录告警与审计。它只是「先改密再登录」，不是一条独立的、较弱的登录路径。

### 6.2 刷新与重放检测

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant S as iam
  participant P as PostgreSQL
  C->>S: RefreshToken(rt1.kid.tenant.session.gen.mac)
  S->>S: 来源不可信时按「未知来源」限流；解析格式、kid 与规范形式；不合法 → REFRESH_TOKEN_INVALID
  S->>P: WithTenant(tenant) 只读快照：无锁读 session 取 user_id 与 refresh_salt
  S->>S: 用 refresh_salt 重算 MAC（定长二进制输入），常量时间比较；不匹配 → REFRESH_TOKEN_INVALID（不取任何行锁、不消耗会话限流额度）
  S->>S: 按会话限流 iot:rl:iam:refresh:session（10 / 分钟）
  S->>P: WithTenant(tenant) 事务：SELECT tenant FOR SHARE → SELECT iam_user FOR SHARE → SELECT session FOR UPDATE（锁序见第 5.3 节）
  alt 会话已吊销 / 过期，或 gen 大于当前代数
    S-->>C: REFRESH_TOKEN_INVALID
  else gen 更旧，或 gen 等于当前代数 − 1 且超出宽限期（默认 5s）
    S->>P: 以 system:iam 把 session 置为 revoked（refresh_token_reused）；INSERT login_log；写 outbox dom.iam.token.revoked（session_ids=[该会话]）；提交
    S-->>C: REFRESH_TOKEN_REUSED（先于租户、用户与 IP 白名单判定）
  else 租户停用、会话早于 sessions_not_before + 5s、用户不存在 / 禁用、登录 IP 不在白名单
    S-->>C: TENANT_DISABLED / REFRESH_TOKEN_INVALID / USER_DISABLED / LOGIN_IP_DENIED
  else gen 等于当前代数
    S->>P: UPDATE generation+1、refreshed_at、idle_expire_at、absolute_expire_at
    S->>P: 先读 perm_version，再读最新角色 / 数据范围 / uv（iam_user 已在本事务内 FOR SHARE）
    S-->>C: 新访问令牌 + 第 gen+1 代 refresh token
  else gen 等于当前代数 − 1 且距上次轮换 ≤ 宽限期
    S-->>C: 新访问令牌 + 重新计算的当前代 refresh token（多页签并发刷新，不写库、不吊销）
  end
```

加锁后的判定顺序固定：会话状态与过期 → 代数（重放以 `system:iam` 吊销会话族、写登录日志并提交后返回 `REFRESH_TOKEN_REUSED`；窃取者在白名单之外、或在租户停用 / 用户禁用期间重放旧代令牌，同样吊销并留下窃取信号）→ 租户停用 → `sessions_not_before`（比较时留 5 秒余量，吸收副本间时钟偏差）→ 用户 → 登录 IP 白名单（与登录相同的判定，含平台租户强制白名单与不可信来源；否则泄露的 refresh token 可在白名单之外续用到绝对超时）。会话策略在刷新时生效：空闲超时按租户当前策略计算，绝对超时取「登录时写入的值」与「创建时间 + 当前策略的绝对超时」中较早者（策略收紧时缩短，放宽时不延长）。

refresh MAC 的输入为定长二进制：`"iot-rt1\x00"`（域分隔前缀）‖ 租户 ID 16 字节 ‖ 会话 ID 16 字节 ‖ 代数 uint64 大端 ‖ 盐 32 字节，消除拼接歧义（ADR-0026）。

### 6.3 注销、吊销与传播到 apigw

```mermaid
sequenceDiagram
  autonumber
  participant A as 管理员 / 用户
  participant S as iam
  participant P as PostgreSQL
  participant R as outbox relay（leader）
  participant N as NATS DOMAIN
  participant G as apigw（durable apigw-dom-token）
  participant K as apigw Valkey（吊销表）
  A->>S: DisableUser / ForceLogoutUser / Logout / ResetUserPassword / AssignUserRoles
  S->>P: 事务：会话类：UPDATE session … RETURNING id；授权类：UPDATE iam_user SET authz_version+1 RETURNING；写 outbox（dom.iam.token.revoked、audit.iam.user.*）
  S-->>A: 成功
  R->>P: 读取未发布记录（200ms 轮询）
  R->>N: 发布 dom.iam.token.revoked（Nats-Msg-Id = outbox ID）
  N->>G: 投递（任一 apigw 副本）
  G->>K: 会话类：每个 sid 一个键 SET PX 20 分钟（重复写入刷新 TTL）；授权类：(租户, 用户) → max(min_user_version)（Lua，PX 20 分钟）（apigw 设计第 7.1 节）
  Note over G,K: 之后所有 apigw 副本校验令牌时：sid 已有吊销标记 → 401；uv 小于下限 → 401（需刷新）
```

- sid 与 uv 的判定不比较时间：会话类吊销列出全部被吊销的 sid（`UPDATE … RETURNING` 的结果，超过 100 个时拆成多条事件）；授权类变化给出 `min_user_version`。两类合并都是「并集 / 取最大值」，重复与乱序都安全，也不受 `iat` 秒级精度与副本时钟偏差影响。
- 并发正确性：刷新事务对 `session` 行 `FOR UPDATE`，与吊销的 `UPDATE session` 串行，刷新出的新令牌 sid 不变，仍被拒；登录对 `iam_user` 行 `FOR UPDATE`、刷新 `FOR SHARE`，与 `authz_version` 递增串行，读到旧角色的令牌必然带旧 `uv`。全部事务按第 5.3 节的全局锁顺序（`iam_user` 先于 `session`）取锁，刷新与禁用 / 改密、登录挤下线与刷新之间不形成死锁环。
- 目标：吊销在 5 秒内（P99）对 apigw 生效；访问令牌最长 15 分钟，吊销表条目 TTL 取 20 分钟。
- apigw 的 Valkey 丢失时以「纪元 + 强制刷新」恢复：吊销表的纪元缺失即视为丢失，纪元未满 20 分钟时签发早于纪元的访问令牌一律返回 `TOKEN_REFRESH_REQUIRED`，由本服务的刷新判定（已吊销会话无法刷新）兜底；不再按时间重放 DOMAIN（ADR-0031，部分取代 ADR-0026 约定 4 末项；apigw 设计第 6.1 节）。
- 停用租户不逐用户吊销：apigw 按 `dom.iam.tenant.disabled` 封禁整个租户（条目保存 `(state, aggregate_version)`，**只接受版本更大的租户状态事件**，保持到收到版本更大的 `enabled`；启动与封禁表丢失时经 `InternalService` 回源全量租户状态，第 9.3 节）；`tenant.sessions_not_before` 使停用前建立的会话即使在重新启用后也不能刷新，会话状态由清理任务分批（每批 ≤ 5000）落库。清理任务（leader `cleanup.iam`，默认每 10 分钟）对每个租户依次执行三步：停用租户中早于 `sessions_not_before` 的有效会话分批（≤ 5000）置为 `revoked(tenant_disabled)` 且不发 `token.revoked`；已过期的有效会话落为 `expired`；结束 30 天后删除。三步都以 `FOR UPDATE SKIP LOCKED` 选取行（跳过正被登录、刷新、吊销持有的会话），每批之前校验 leader 的 fencing 令牌。
- push 的每个副本以 core 订阅接收 `dom.iam.token.revoked` 与 `dom.iam.tenant.disabled`（ADR-0045），约 5 秒内关闭已吊销会话与停用租户的连接，用户授权变化时要求换令牌。停用的判定是令牌 `iat` 早于 `change_time` 加 5 秒，与刷新时比较 `sessions_not_before` 的余量相同，因此 `change_time` 必须等于 `sessions_not_before`，这 5 秒余量变化时两处同时修改。广播丢失时，由本服务拒绝刷新来保证最晚在访问令牌到期时生效。

### 6.4 AK/SK 请求

```mermaid
sequenceDiagram
  autonumber
  participant C as 应用
  participant G as apigw
  participant S as iam InternalService
  participant P as PostgreSQL
  participant E as Envelope（KMS + DEK）
  C->>G: 带 X-Iot-AccessKey / Timestamp / Nonce / Signature 的请求
  G->>G: 头部格式 → 时间窗 ±5 分钟（不符即 401，不查缓存、不调用 iam）
  G->>G: 进程内缓存命中？（≤ 60s；dom.iam.app.changed 经 core 广播逐副本提前失效，重连 / slow consumer 时清空）
  alt 未命中
    G->>S: ResolveAccessKey(ak1-tenant-xxx)（受众 iot-internal-iam 的 apigw 服务令牌；iam 只放行 apigw）
    S->>S: 从 AK 解析租户（格式不符 → ACCESS_KEY_NOT_FOUND）
    S->>P: WithTenant 事务：读应用、访问密钥、角色绑定、负责人部门、租户状态与 open_api 功能（任一不满足 → ACCESS_KEY_NOT_FOUND）
    S->>E: Decrypt(secret_cipher, AAD{tenant, app_access_key, secret, 行 ID})
    S-->>G: SK + 租户、应用 ID、角色、scopes、数据范围、白名单、限流、过期时间
  end
  G->>G: HMAC 常量时间比较 → 来源 IP 白名单 → nonce 去重 → 租户封禁 → 应用限流（apigw 设计 D7）
  G->>G: 签发 60 秒内部主体令牌（Type APP，ID = 应用 UUID，pv = 0）
```

平台租户的 AK 一律未命中；负责人已删除或不是有效状态的应用同样未命中。全部未命中条件都在同一快照内判定。解密失败（KMS 不可用、密文损坏）返回错误，不伪装为 `ACCESS_KEY_NOT_FOUND`，apigw 对外返回 503。来源 IP 白名单在签名校验通过之后判定（`APP_IP_DENIED`），不持有 SK 的请求不能借此探测 AK 是否存在（apigw 设计 D7）。

### 6.5 权限变更广播

```mermaid
sequenceDiagram
  autonumber
  participant A as 租户管理员
  participant S as iam
  participant P as PostgreSQL
  participant R as outbox relay
  participant N as NATS
  participant X as 任一服务的每个副本（含 iam 自身）
  A->>S: UpdateRole（permissions）/ MoveDepartment
  S->>P: 事务：SELECT tenant_setting FOR UPDATE → 业务写入 → perm_version+1 或 org_tree_version+1 → outbox（dom.iam.permission.changed、audit.iam.*）
  R->>N: 发布到 DOMAIN（JetStream 持久化；只有 iam 的 NATS 用户可发布 dom.iam.>）
  N-->>X: 同一 subject 的 core 订阅（无队列组）逐副本投递
  X->>X: pkg/iamclient 订阅器：perm_version 变大 → Authorizer.ObserveVersionBounded（有基准且跳变不超过上限才提升版本）；org_tree_version 变大 → 清该租户展开缓存
  Note over X: 至多一次：重连 / slow consumer 时 Purge 全部缓存；无基准或单次跳变超过上限只清缓存不提升版本；兜底为缓存 TTL（5 分钟）
```

### 6.6 创建租户

```mermaid
sequenceDiagram
  autonumber
  participant O as 平台运营
  participant S as iam
  participant P as PostgreSQL
  participant N as NATS
  participant D as data 服务（P2）
  O->>S: CreateTenant（code、plan、tier、initial_admin）
  S->>S: 校验调用方为平台租户的用户主体；事务外：预查编码是否已占用（减少孤儿 DEK）、生成新租户 ID、argon2id 哈希管理员口令、信封加密管理员 PII（DEK 由独立连接池创建并提交）
  S->>P: 单个事务 WithTenant(新租户 ID)：INSERT tenant（平台级表，无 RLS）→ tenant_setting（完整的默认安全策略）→ 内置角色与权限 → 管理员用户与角色绑定 → outbox（dom.iam.tenant.created、dom.iam.user.created；审计 tenant.created、user.created：tenant_id = 新租户，actor_tenant_id = 平台租户）
  S-->>O: Tenant
  N-->>D: dom.iam.tenant.created（plan、storage_tier）→ 建立档位路由
```

- **写入内容**：`tenant` 行（`active`、`revision = 1`）；`tenant_setting` 的 `security_policy` 写入**完整取值**（普通租户为 `policy_bounds` 的平台默认值，平台租户为平台边界钳制后的默认值加登录 IP 白名单），不写 `{}`——生效计算不填充口令有效期、历史口令数与「禁止包含登录名」，存空对象会削弱新租户的策略；之后调整 `policy_bounds` 默认值不影响已有租户。内置角色按当前目录写入并设置 `catalog_version`。初始管理员需改密（`iam seed demo` 的演示用户除外），绑定 `tenant_admin`（`iam bootstrap` 绑定 `platform_super_admin`）。
- **事件**：`dom.iam.tenant.created`（`aggregate_version = 1`，载荷含套餐、档位与生效功能）与每个初始用户一条 `dom.iam.user.created`。
- **审计**：`tenant.created` 与每个初始用户一条 `user.created`（`CreateTenant` 共两条），按「每个被改动的资源各记一条」；内置角色与默认安全策略由目录版本与平台默认值确定，不逐条审计。`iam bootstrap` / `iam seed demo` 经同一编排写入，操作者为 `system:iam-bootstrap` / `system:iam-seed`。

`pkg/db.WithTenant` 只设置 `app.tenant_id`、不校验租户是否存在，`tenant` 表又不受 RLS 约束，因此一个以新租户为上下文的事务即可写入全部业务数据，任一步失败整体回滚，业务数据不需要补偿与巡检。唯一的例外是事务外经 `db_dek` 池为新租户 ID 创建的 DEK：主事务失败（如并发下的 `TENANT_CODE_DUPLICATED`）时会留下一个「租户不存在」的孤儿 DEK。它不保护任何数据、无害，`iam dek rewrap` 在重新包装之前先清理孤儿：平台池 + `AsPlatform` 列出「`tenant` 表中不存在且创建超过 1 小时」的租户（不限 KEK 版本，KEK 已是最新版本的孤儿同样清理），再逐个用 `db_dek` 池 `WithTenant(该 ID)` 删除（删除语句同样带「租户不存在」与 1 小时条件），计数 `iot_iam_orphan_deks_deleted_total`；之后才执行重新包装，被删的 DEK 不会被重新包装。`uk_tenant_code` 冲突映射为 `TENANT_CODE_DUPLICATED`。租户行永不物理删除（编码不复用），注销在 P4 以状态 `deleted` 表达。

### 6.7 审计落库

```mermaid
sequenceDiagram
  autonumber
  participant X as 任一服务（含 iam）
  participant O as 该服务 outbox relay
  participant N as NATS AUDIT（WorkQueue）
  participant C as iam-audit 消费者
  participant P as iam PostgreSQL
  X->>X: 业务事务内 auditor.Record → outbox（audit.{svc}.{entity}.{action}，ce-type iot.audit.record.created.v1；ID 与 occur_time 取自同一次时钟读数）
  O->>N: 发布（Nats-Msg-Id = 记录 ID；NATS 只允许 {svc} 发布 audit.{svc}.>，DLQ 重放例外见第 10 节）
  N->>C: 按批交付（每批至多 64 条，并发 4 批）
  C->>C: 逐条校验：解码、必填字段、id = ce-id、source = subject 第 2 段、tenant_id 非空且 = ce-tenant、actor_tenant_id ∈ {空, tenant_id, 平台租户}、occur_time ∈ [接收时间 − 30 天, 接收时间 + 5 分钟]
  alt 校验失败
    C->>C: mq.Permanent → dlq.iam.iam-audit，告警
  end
  C->>P: 每个租户一个 WithTenant(tenant_id) 事务：多行 INSERT audit_log … ON CONFLICT (id, created_at) DO NOTHING
  opt actor_tenant_id = 平台租户 且 tenant_id ≠ 平台租户（平台人员的跨租户操作）
    C->>P: WithTenant(平台租户) 事务：INSERT 副本（ID 确定性派生，origin_tenant_id = 原 tenant_id，source_id 指向原记录）… ON CONFLICT DO NOTHING
  end
  alt 发生时间落在已删除或未预建的分区之外
    C->>C: mq.Permanent → dlq.iam.iam-audit，告警
  end
  C->>N: ack
```

- **操作者租户校验**：按 D9，只有平台租户的主体会跨租户操作（代租户的 `htid` 恒为平台租户，平台运营也属于平台租户）。因此 `actor_tenant_id` 只能为空、等于 `tenant_id` 或等于平台租户 ID，其余一律 `mq.Permanent` 进 DLQ 并告警（`IotIamAuditDLQ`）；副本只写到平台租户。被攻破或有缺陷的服务即使自报任意 `actor_tenant_id`，也不能把伪造的审计写进第三个租户。
- **成批写入**：同一批中不需要写副本的记录按租户分组，每个租户一个事务、一条多行 `INSERT`。全部新写入时提交；有主键冲突或被数据库拒绝时回滚本组，改为逐条写入，由下述规则得出各条的结果，因此一条坏记录只影响它自己；其他错误使本组退避重试，不影响同批的其他租户。需要写副本的记录逐条处理。
- **副本各列**：`tenant_id` = 平台租户（RLS 列）；`origin_tenant_id` = 原记录的 `tenant_id`（被操作租户，平台审计员据此按租户过滤，`AuditLog.tenant` 由它填充）；`actor_tenant_id` 保持原值；`source_id` = 原记录 ID；其余列与原记录相同。原记录的 `origin_tenant_id` 为空。
- **副本 ID**：保留源 ID 的 48 位毫秒时间前缀（`GetAuditLog` 仍可按 ID 定位分区），其余位取 `SHA-256("iot-audit-mirror" ‖ 源 ID ‖ 目标租户 ID)` 并设置 UUIDv7 的版本与变体位；重复投递得到同一 ID，幂等。
- **ID 与分区**：`pkg/audit` 用同一次时钟读数生成 UUIDv7 与 `occur_time`（`occur_time` 等于 ID 中的毫秒时间），因此 ID 的时间前缀与分区键落在同一个月。`GetAuditLog` 仍按「ID 时间 ±1 天」查询（最多跨两个相邻分区），兼容未使用 `pkg/audit` 构造的记录。
- **时间下限 30 天**：覆盖 DLQ 的 14 天重放窗口（MQ-35）与 outbox 隔离记录的人工处理时间，仍能阻止回填更早的历史分区；配置 `audit.max_age`（下限 15 天）。
- 平台审计管理员因此能在平台租户下看到平台人员的代租户操作；被操作租户的审计管理员也能看到平台对本租户的停用、改套餐等操作（原记录就在本租户）。
- **duplicate 判定**：`INSERT … ON CONFLICT DO NOTHING` 未生效时，在本租户事务内按 `(id, created_at)` 查询；查得到即正常重复（`duplicate`），查不到说明冲突行属于另一个租户（RLS 下不可见），计为 `duplicate_tenant_mismatch` 并告警（主键不含租户，防止跨租户 ID 冲突被静默吞掉）。
- **重复时补写副本**：原记录为 `duplicate` 时仍写副本（两个事务之间崩溃后重投可补齐，副本本身幂等）；原记录为 `duplicate_tenant_mismatch` 时 ack 且不写副本。副本在平台租户事务内按同一规则判定，副本主键被其他租户占用同样计 `duplicate_tenant_mismatch`。每次处理在两次写入都完成后计一次 `iot_iam_audit_records_total`（暂时性错误不计；至少一次投递下重投会再计一次，进入 DLQ 的消息数以 `iot_mq_dlq_messages_total{consumer="iam-audit"}` 为准）；副本新写入时计 `iot_iam_audit_mirrors_total`。
- **完整校验项**（任一不满足即拒绝，计 `rejected`，`mq.Permanent` 进 DLQ）：
  - 主题为 `audit.{svc}.{entity}.{action}` 四段，`source`、`action` 分别等于第 2、4 段；
  - `id` 为 UUIDv7、等于 `ce-id`，ID 时间与 `occur_time` 相差不超过 1 天（`GetAuditLog` 的 ±1 天窗口依赖这一点）；
  - `tenant_id` 非空且等于 `ce-tenant`；`actor_tenant_id ∈ {空, tenant_id, 平台租户}`；
  - `occur_time ∈ [接收时间 − audit.max_age, 接收时间 + audit.max_future_skew]`（两端含），接收时间取 iam 时钟，同时写入 `received_at`；
  - 必须有操作者；表上的全部 CHECK 预先校验（操作者类型、`actor_id` 1～128、`session_id` ≤ 64、`resource_type` 1～128、`resource_name` ≤ 512 等），`client_ip` 可解析且不带 zone，`old_value` / `new_value` 各不超过 32 KiB（按 protobuf 大小计，与发布侧截断口径一致）。
- **错误分类**：`ce-type` 不是 `iot.audit.record.created.v1` 时 ack 并计 `iot_mq_messages_handled_total{result="skipped"}`（MQ-51），不进 DLQ；解码失败与上述校验失败为永久错误；落库时 SQLSTATE 23514（发生时间不在任何已建分区内）与 22 类数据异常同样为永久错误，DLQ reason 不含约束名；其余错误（含连接、RLS 拒绝）退避重试。`RESULT_UNSPECIFIED` 按成功落库；`created_at` 为微秒精度，`created_by` / `updated_by` 为 `system:iam`。
- **追踪**：`pkg/mq` 为每批消息建立消费 span，以 link 关联各条消息的 `traceparent`，消费者不再另建。

## 7. 状态机

### 7.1 租户

```mermaid
stateDiagram-v2
  state "正常 active" as Active
  state "已停用 disabled" as Disabled
  state "冷静期 deleting（P4）" as Deleting
  state "清除中 purging（P4）" as Purging
  state "已注销 deleted（P4）" as Deleted
  [*] --> Active: CreateTenant / bootstrap
  Active --> Disabled: DisableTenant
  Disabled --> Active: EnableTenant
  Disabled --> Deleting: DeleteTenant（P4）
  Deleting --> Disabled: UndeleteTenant（P4）
  Deleting --> Purging: 冷静期到期（P4）
  Purging --> Deleted: 有一整轮删除数为零且证明已写入（P4）
  Deleted --> [*]
```

| 迁移 | 触发者 | 前置条件 | 副作用 |
|---|---|---|---|
| 创建 | 平台运营（`iam:tenant:create`）/ `iam bootstrap`（平台租户）/ `iam seed demo`（演示租户） | 编码未占用、套餐存在 | 单事务初始化；`dom.iam.tenant.created`、审计（被操作租户与平台租户各一份） |
| 正常 → 停用 | 平台运营 | 非平台租户 | 设置 `disabled_at = now`、`sessions_not_before = now`（停用前的会话不能再刷新）、`dom.iam.tenant.disabled`、审计；会话状态由清理任务分批落库，不逐用户发 `token.revoked` |
| 停用 → 正常 | 平台运营 | — | 清空 `disabled_at`，**保留** `sessions_not_before`（停用前的会话重新启用后仍不能刷新）；`dom.iam.tenant.enabled`、审计 |

重复停用、重复启用（平台租户恒为 `active`，启用即落入此分支）为幂等无操作：不递增 revision、不发事件、不记审计，但仍校验 etag。

冷静期、清除中与已注销三种状态随 P4 实现，迁移条件与各状态下的错误见[清理与注销](p4-purge.md)第 8.1、10.1 节。

### 7.2 用户

```mermaid
stateDiagram-v2
  state "正常 active" as Active
  state "锁定（叠加于 active）" as Locked
  state "需改密（叠加于 active）" as MustChange
  state "已禁用 disabled" as Disabled
  state "已删除（软删除）" as Deleted
  [*] --> Active: CreateUser（默认需改密）
  Active --> MustChange: 管理员重置口令 / 口令过期
  MustChange --> Active: ChangeExpiredPassword
  Active --> Locked: 连续失败达到阈值
  Locked --> Active: 锁定到期（1 分钟～4 小时）/ UnlockUser / iam user unlock
  Active --> Disabled: DisableUser
  Disabled --> Active: EnableUser
  Active --> Deleted: DeleteUser
  Disabled --> Deleted: DeleteUser
  Deleted --> [*]
```

| 迁移 | 副作用 |
|---|---|
| 禁用、删除、重置口令 | 吊销全部会话，`dom.iam.token.revoked`（`refresh_allowed=false`，列出被吊销的 sid），审计；禁用 / 删除时其负责的应用一并禁用并发布 `dom.iam.app.changed`；删除时清空部门、部门负责人引用与 PII 密文，删除 Valkey 中该登录名的 `lf` / `lk` 键 |
| 分配角色、修改部门 | `authz_version + 1`，`dom.iam.token.revoked`（`refresh_allowed=true`，`min_user_version`），审计；修改部门时对其负责的应用发布 `dom.iam.app.changed` |
| 锁定 | Valkey 锁标记（TTL = 锁定时长）+ `locked_until` 落库（有限时间，不再有 `infinity`），登录日志 |
| 登录成功 / 失败 | 只更新 `last_login_*`、`failed_login_count`、`failed_window_start`、`locked_until` 等认证流程维护的列，**不**递增 `revision`、不改 `updated_by`（不使管理员手里的 etag 失效） |

### 7.3 会话

```mermaid
stateDiagram-v2
  state "有效 active" as Active
  state "已吊销 revoked" as Revoked
  state "已过期 expired" as Expired
  [*] --> Active: Login / ChangeExpiredPassword
  Active --> Active: RefreshToken（代数 +1）
  Active --> Revoked: 注销 / 强制下线 / 改密 / 禁用 / 停用租户 / 重放 / 超出会话数
  Active --> Expired: 空闲超时或绝对超时（读时判定，清理任务落状态）
  Revoked --> [*]: 结束 30 天后清理
  Expired --> [*]: 结束 30 天后清理
```

### 7.4 访问密钥

```mermaid
stateDiagram-v2
  state "有效 active" as Active
  state "宽限中（active 且有 expire_time）" as Grace
  state "已过期 expired" as Expired
  [*] --> Active: CreateAccessKey
  Active --> Grace: RotateAccessKey（旧密钥）
  Grace --> Expired: 到达 expire_time
  Active --> Expired: 到达创建时设定的 expire_time
  Active --> [*]: DeleteAccessKey / DeleteApp
  Grace --> [*]: DeleteAccessKey
  Expired --> [*]: 过期 30 天后清理
```

应用被禁用时其全部密钥不可用，但密钥状态本身不变（启用应用后恢复）。

轮换与有效期规则：

- 创建时可设定有效期（`expire_time` 与 `ttl` 二选一），最长 3 年；都不给时长期有效。
- 轮换时旧密钥的宽限期默认 24 小时，0 表示旧密钥立即失效；旧密钥已有更早的过期时间时保持不变（只缩短、不延长）。
- 轮换后有效密钥（含宽限中的旧密钥）不超过 2 个；已过期的密钥不能轮换；轮换产生的新密钥长期有效。
- 过期 30 天后由 leader `access-key-cleanup.iam` 每小时分批清理，不审计、不发事件。

## 8. 数据模型

### 8.1 实体关系

```mermaid
erDiagram
  tenant ||..|| tenant_setting : "tenant_id（逻辑关联）"
  tenant ||..o{ tenant_data_key : "tenant_id"
  tenant ||..o{ department : "tenant_id"
  department ||..o{ department : "parent_id"
  department ||..o{ iam_user : "department_id"
  iam_user ||..o{ session : "user_id"
  iam_user ||..o{ role_binding : "subject_id（subject_type=user）"
  app ||..o{ role_binding : "subject_id（subject_type=app）"
  role ||..o{ role_binding : "role_id"
  role ||..o{ role_permission : "role_id（仅自定义角色）"
  role ||..o{ role_department : "role_id（自定义数据范围）"
  department ||..o{ role_department : "department_id"
  app ||..o{ app_access_key : "app_id"
  iam_user ||..o{ login_log : "user_id（可空）"
  tenant {
    uuid id PK "平台级表，无 tenant_id"
    text code UK "全局唯一"
    text state "active / disabled"
    text plan_code "套餐编码"
    text storage_tier "d30 / d90 / d365 / d1095"
    timestamptz sessions_not_before "停用时设置，可空"
  }
  tenant_setting {
    uuid id PK
    uuid tenant_id UK
    bigint perm_version "租户权限版本"
    bigint org_tree_version "部门树版本"
    integer catalog_version "已同步的平台目录版本"
    jsonb security_policy "安全策略"
  }
  department {
    uuid id PK
    uuid tenant_id
    uuid parent_id "可空"
    text path "物化路径"
    smallint depth
  }
  iam_user {
    uuid id PK
    uuid tenant_id
    text username "租户内唯一（部分唯一索引）"
    text password_hash "argon2id"
    uuid department_id "可空"
    text state
    bigint authz_version "用户授权版本（令牌 uv）"
  }
  role {
    uuid id PK
    uuid tenant_id
    text code "租户内唯一"
    text template_code "内置角色的模板，可空"
    text data_scope
  }
  role_binding {
    uuid id PK
    uuid tenant_id
    text subject_type "user / app"
    uuid subject_id
    uuid role_id
  }
  role_permission {
    uuid id PK
    uuid tenant_id
    uuid role_id
    text permission "权限模式"
  }
  role_department {
    uuid id PK
    uuid tenant_id
    uuid role_id
    uuid department_id
  }
  session {
    uuid id PK "即 sid"
    uuid tenant_id
    uuid user_id
    bigint refresh_generation
    bytea refresh_salt
  }
  app {
    uuid id PK
    uuid tenant_id
    text display_name
    text state
  }
  app_access_key {
    uuid id PK
    uuid tenant_id
    uuid app_id
    text access_key_id UK
    bytea secret_cipher "信封加密"
  }
  tenant_data_key {
    uuid id PK
    uuid tenant_id
    integer version
    bytea wrapped
  }
  audit_log {
    uuid id PK "与 created_at 组成主键"
    timestamptz created_at PK "发生时间，月分区键"
    uuid tenant_id
    uuid source_id "跨租户副本指向原记录，可空"
    uuid origin_tenant_id "副本的被操作租户，可空"
  }
  login_log {
    uuid id PK
    timestamptz created_at PK "月分区键"
    uuid tenant_id
    uuid user_id "可空"
  }
```

### 8.2 PostgreSQL 表清单

公共约定（每张表都满足，下文不再重复）：

- 必备列 `id uuid`（UUIDv7，应用生成）、`created_at`、`updated_at`（`timestamptz NOT NULL DEFAULT now()`，写入值取自 `pkg/clock`）、`created_by`、`updated_by`（`text NOT NULL`，格式 `user:<uuid>` / `app:<应用 uuid>` / `system:<服务名>`（服务主体，与 PG-15 一致）/ `system:iam` / `system:iam-bootstrap` / `system:iam-seed` / `system:iam-cli`）；租户表另有 `tenant_id uuid NOT NULL`。应用一律以应用 UUID 标识（AK 只是凭据，轮换后不变），PG-15 已随改动记录 0025 修订为 `app:<应用 ID>`（N-8）。
- 匿名操作（登录、刷新、过期改密）产生的写入，`created_by` / `updated_by` 取被认证的用户 `user:<uuid>`；无法确定用户时为 `system:iam`。
- 状态类列为 `text` + `CHECK`（小写 snake_case）；文本列带长度 `CHECK`；允许为空的列在 COMMENT 写明空值含义；全部表与列有中文 COMMENT（PG-19）。
- 租户表一律 `ENABLE` + `FORCE ROW LEVEL SECURITY`，策略 `rls_<表>_tenant`：`USING / WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid)`，与建表写在同一迁移文件（PG-53）。
- 不建物理外键；逻辑外键列都有以 `tenant_id` 打头的索引（PG-18、PG-32、PG-34）。
- 需要 etag 的表带 `revision bigint NOT NULL DEFAULT 1`。

| 表 | 级别 | 主要列（除公共列） | 约束与索引 | 预计规模 |
|---|---|---|---|---|
| `tenant` | **平台级**（无 RLS、无 `tenant_id`，见 Q3） | `tenant_epoch bigint NOT NULL DEFAULT 1`、`code text`（`^[a-z][a-z0-9-]{1,31}$`）、`display_name`、`state`（`active`/`disabled`）、`plan_code`、`storage_tier`（`d30`/`d90`/`d365`/`d1095`）、`feature_overrides jsonb`（功能编码 → bool，≤ 50 项）、`is_platform boolean`、`disabled_at`（可空）、`sessions_not_before timestamptz`（可空；停用时设置，早于它建立的会话不能刷新）、`revision` | `pk_tenant`；`uk_tenant_code`（租户行永不物理删除，编码不复用）；`uk_tenant_is_platform`（`WHERE is_platform`，保证只有一个平台租户）；`idx_tenant_created_at` | ≤ 1 万 |
| `tenant_setting` | 租户 | `grant_epoch bigint NOT NULL DEFAULT 1`、`perm_version bigint NOT NULL DEFAULT 1`、`org_tree_version bigint NOT NULL DEFAULT 1`、`catalog_version integer NOT NULL`、`security_policy jsonb`（`SecurityPolicy` 的 protojson，≤ 16 KiB，应用校验）、`revision` | `uk_tenant_setting_tenant_id`（每租户一行） | = 租户数 |
| `tenant_data_key` | 租户（+ 平台策略） | `version integer`（从 1 起）、`wrapped bytea`、`kek_version integer` | `uk_tenant_data_key_tenant_id_version`；`idx_tenant_data_key_kek_version`（`ListStale`）；平台策略 `rls_tenant_data_key_platform`（`TO <platform_role>`，`app.bypass_rls = 'on'` 时放行） ；DEKStore 使用**独立连接池**（`db_dek`），每个方法自开短事务，绝不加入业务事务（第 8.3 节） | 每租户数行 |
| `department` | 租户 | `parent_id uuid`（可空=根）、`kind`（`department`/`customer`）、`display_name`、`sort_order integer`、`sort_order_v2 bigint`（可空）、`leader_user_id`（可空）、`path text COLLATE "C"`（`/<id32>/…/<自身 id32>/`）、`depth smallint`（1～10）、`revision` | `uk_department_tenant_id_parent_id_display_name`（`NULLS NOT DISTINCT`）；`idx_department_tenant_id_path`（普通 btree，`C` 排序规则；子树查询改写为区间条件 `path >= $p AND path < $p_upper`，`$p_upper` 为把末尾 `/` 换成 `0`，避免参数化 `LIKE` 在 generic plan 下用不上索引；改动记录附 5000 部门规模的 EXPLAIN，PG-37）；`idx_department_tenant_id_parent_id`；`idx_department_tenant_id_leader_user_id` | 每租户 ≤ 5000 |
| `iam_user` | 租户 | `principal_epoch bigint NOT NULL DEFAULT 1`、`username text`（小写）、`display_name`、`email_cipher` / `phone_cipher bytea`（可空，信封加密）、`email_hmac` / `phone_hmac bytea`（可空，盲索引）、`pii_key_version integer`（可空，PII 密文的 DEK 版本）、`department_id`（可空）、`state`（`active`/`disabled`）、`password_hash text`、`password_updated_at`、`is_password_change_required boolean`、`locked_until timestamptz`（可空；有限时间）、`failed_login_count integer NOT NULL DEFAULT 0`、`failed_login_count_v2 bigint`（可空、非负）、`failed_window_start timestamptz`（可空；库内兜底失败计数，Valkey 不可用时仍生效）、`password_history text[]`（最近 N 个 argon2id 哈希，N ≤ 24）、`authz_version bigint NOT NULL DEFAULT 1`、`last_login_at`、`last_login_ip inet`（可空）、`revision`、`deleted_at`（可空） | `uk_iam_user_tenant_id_username`（`WHERE deleted_at IS NULL`）；`idx_iam_user_tenant_id_department_id`（`WHERE deleted_at IS NULL`，「部门有成员」只统计未删除用户）；`idx_iam_user_tenant_id_created_at`（同）；`idx_iam_user_tenant_id_email_hmac`（`WHERE email_hmac IS NOT NULL AND deleted_at IS NULL`）；`idx_iam_user_tenant_id_phone_hmac`（同）。删除时清空 `department_id`、`email_cipher`、`phone_cipher`、`email_hmac`、`phone_hmac`（PIPL 最小化），并解除 `department.leader_user_id` 引用 | 平台合计 ≤ 100 万 |
| `role` | 租户 | `code text`（`^[a-z][a-z0-9_]{1,63}$`）、`display_name`、`description`、`template_code text`（可空；非空为内置角色）、`data_scope`（`all`/`department_and_below`/`department`/`self`/`custom`）、`revision` | `uk_role_tenant_id_code`；`idx_role_tenant_id_template_code` | 每租户 ≤ 500 |
| `role_permission` | 租户 | `role_id`、`permission text`（≤ 128，`authz.ParsePattern` 校验） | `uk_role_permission_tenant_id_role_id_permission` | 每角色 ≤ 500 |
| `role_department` | 租户 | `role_id`、`department_id` | `uk_role_department_tenant_id_role_id_department_id`；`idx_role_department_tenant_id_department_id` | 每角色 ≤ 200 |
| `role_binding` | 租户 | `subject_type`（`user`/`app`）、`subject_id`、`role_id` | `uk_role_binding_tenant_id_subject_type_subject_id_role_id`；`idx_role_binding_tenant_id_role_id`（删除角色时检查是否在用） | 每主体 ≤ 50 |
| `session` | 租户 | `user_id`、`state`（`active`/`revoked`/`expired`）、`auth_methods text[]`、`client_ip inet`（可空）、`user_agent text`（≤ 256）、`refresh_salt bytea`（32 字节随机）、`refresh_generation bigint`、`refreshed_at`、`idle_expire_at`、`absolute_expire_at`、`revoked_at`（可空）、`revoke_reason`（可空）、`revision` | `idx_session_tenant_id_user_id_state`；`idx_session_tenant_id_absolute_expire_at`（清理） | 在线 ≤ 20 万 |
| `app` | 租户 | `principal_epoch bigint NOT NULL DEFAULT 1`、`display_name`、`description`、`state`、`scopes text[]`（≤ 200）、`ip_allowlist cidr[]`（≤ 50）、`rate_limit_rps integer`（可空）、`rate_limit_burst integer`（可空）、`owner_user_id`（负责人，可移交；负责人被禁用 / 删除时应用自动禁用）、`revision` | `uk_app_tenant_id_display_name`；`idx_app_tenant_id_owner_user_id` | 每租户 ≤ 1000（硬上限，CreateApp 在租户级锁内判定，超出返回 `PRECONDITION_FAILED`，metadata `limit`） |
| `app_access_key` | 租户 | `app_id`、`access_key_id text`、`secret_cipher bytea`、`key_version integer`、`expire_at`（可空） | `uk_app_access_key_access_key_id`；`idx_app_access_key_tenant_id_app_id` | 每应用 ≤ 2 有效 |
| `audit_log` | 租户，**按月分区** | `created_at` = 事件发生时间（分区键）、`received_at`、`source`、`actor_type`、`actor_id`、`actor_display_name`、`actor_tenant_id`（可空）、`session_id`（可空）、`method`、`permission`、`action`、`resource_type`、`resource_name`、`old_value` / `new_value jsonb`（可空，单值 ≤ 32 KiB）、`changed_fields text[]`、`is_truncated boolean`、`result`（`succeeded`/`failed`）、`error_reason`、`request_id`、`trace_id`、`client_ip inet`（可空）、`source_id uuid`（可空；跨租户副本指向原记录 ID）、`origin_tenant_id uuid`（可空；只有平台租户中的副本非空，值为被操作租户） | `pk_audit_log (id, created_at)`；`idx_audit_log_tenant_id_created_at_id`（降序，游标）；`idx_audit_log_tenant_id_origin_tenant_id_created_at`（`WHERE origin_tenant_id IS NOT NULL`，平台审计员按被操作租户过滤）；`idx_audit_log_tenant_id_resource_type_resource_name_created_at`；`idx_audit_log_tenant_id_actor_id_created_at` | 见第 12 节 |
| `login_log` | 租户，**按月分区** | `created_at` = 发生时间、`user_id`（可空）、`username`、`event`（`login`/`logout`/`change_expired_password`/`refresh_token_reused`）、`result`、`failure_reason`、`client_ip inet`（可空）、`user_agent`、`session_id`（可空）、`attempted_tenant_code text`（可空；只在平台租户中记录不存在的租户编码，≤ 32） | `pk_login_log (id, created_at)`；`idx_login_log_tenant_id_created_at_id`；`idx_login_log_tenant_id_user_id_created_at`；`idx_login_log_tenant_id_username_created_at` | 见第 12 节 |
| `security_sample` | 租户 | `kind`、`scope`、`subject_id`、`window_start`、`window_end`、`value`、`limit_value`、`complete`、`resolved`、`event_id` | 租户内按种类、范围、对象、窗口结束时刻唯一，事件 ID 唯一 | 每启用租户每天 1440 条，至少保留 30 天 |
| `mq_outbox` / `mq_inbox` | 基础设施（PG-21 例外） | `pkg/mq/outbox.SchemaUp` | — | — |

**计数与排序列的过渡**（[0094](../0094-iam-expand-counts.md)，PG-16、PG-51 至 PG-56）

- 发布应用前执行 `iam migrate up`，在 `department` 和 `iam_user` 增加无默认值的可空 `bigint` 列。`failed_login_count_v2` 的非负约束以 `NOT VALID` 添加，对后续写入生效。迁移不回填历史行，不改变 RLS 或角色授权。
- 新版创建部门、修改排序和批量创建用户时，在同一条语句中写入两列。登录失败从原计数与窗口起点计算，锁定、成功登录和解锁同时清零两列。滚动期间旧实例可能留下空值或两列差异，查询、排序与锁定判定仍以原列为准。回滚应用时保留扩展列。
- 旧写入方全部退出后，按 PG-56 单独安排经授权的分批回填任务，逐租户核对空值和差异，复核并发写入并验证非负约束。`iam_platform` 当前没有这两张表的回填权限。确认数据一致后在下一发布评审切读，再分期停写和删除旧列。若旧实例重新上线，切读前需重新核对。

**分区与保留**（L-17）：`audit_log`、`login_log` 按月 RANGE 分区，分区名 `<表>_pYYYYMM`，由 `pkg/db.Partman` 预建未来 3 个月、不建 DEFAULT 分区，新分区同步启用 RLS（`PartitionSpec.RLS`）。保留期配置：`audit_log` 默认 365 天、`login_log` 默认 180 天，校验下限 180 天（PG-60）。`Maintainer` 用迁移账号连接池，只在 leader `partman.iam` 当选期间运行（当选即维护一次，之后每小时一次）；`iam migrate` 末尾也执行一次，P4 起它只预建分区，过期分区须经归档后由 `partman.iam` 删除。过期分区先 DETACH CONCURRENTLY 再 DROP；归档到 `iot-archive`（`BeforeDrop`）在 P4 实现，见 [P4 IAM 设计](p4-iam.md) §5.10。

**只追加**（SEC-120、T7）：迁移中对 `audit_log`、`login_log` 执行 `REVOKE UPDATE, DELETE, TRUNCATE … FROM <app_role>`，集成测试验证 `iam_app` 更新 / 删除被拒。[分区维护器](../../services/iam/internal/data/partman.go)为两张流水表传入 `db.PartitionGrant`，对新分区也撤销上述三项权限。相关授权钩子见 [0027](../0027-pkg-audit-and-partition-grants.md) 和 N-3。

**角色名参数化**：平台策略与 GRANT / REVOKE 中的角色名随环境不同（测试库为随机名），以 goose Go 迁移实现，角色名取自迁移配置 `migrate.app_role`（默认 `iam_app`）与 `migrate.platform_role`（默认 `iam_platform`）。

### 8.3 平台级表、平台任务与平台账号（PG-27、PG-28、待决事项 2a）

| 类别 | 清单 | 访问方式 |
|---|---|---|
| 平台级表（无 RLS） | 仅 `tenant`；P4 增加 `seal_manifest`、`platform_stat`（[P4 IAM 设计](p4-iam.md) §7）与 `tenant_deletion`（[清理与注销](p4-purge.md)第 9.3 节） | `iam_app` 直接读写；写入只来自 `TenantService`（平台级接口，biz 校验调用方为平台租户的用户主体；代租户主体须为 padm）、`iam bootstrap` 与 `iam seed demo`（二者与 `CreateTenant` 经同一个建租户单事务写入） |
| 平台级数据（不入库） | 菜单目录、角色模板、套餐 | 内嵌 YAML，只读 |
| 平台任务（需 `iam_platform` + `db.AsPlatform`） | 仅 DEK 的 `ListStale` 与重新包装（KEK 轮换后，`iam dek rewrap` 子命令，L-25），以及重新包装前列出孤儿 DEK 所属的租户（删除走 `db_dek` 池，第 6.6 节） | 独立连接池（`db_platform.allow_platform=true`），每次执行写一条平台级审计（`audit.iam.tenant_data_key.rewrapped`，第 10 节） |
| 需要「指定租户」但不是跨租户扫描的操作 | 登录 / 刷新 / AK 解析（租户来自编码或令牌）；创建租户（新租户 ID 由 iam 生成）；平台管理员代租户操作（租户来自 apigw 改写后的主体 `tid`，iam 不读 `x-tenant-id`）；审计消费（租户来自消息体 `tenant_id`，与 `ce-tenant` 一致）与平台租户副本（`actor_tenant_id` 为平台租户时）；会话清理、目录同步和登录安全样本的聚合与到期清理（遍历 `tenant` 表后逐租户 `WithTenant`） | `iam_app` + `db.WithTenant`，不需要平台账号 |

**登录安全采样审计**。任期内的 `security-sample.iam` 在当选和 UTC 每分钟第 30 秒核对最近一个已结束的分钟，故障后至多等 5 秒重试。每次实际执行按 [PG-28](../standards/database-postgresql.md) 在平台租户经 outbox 写一对 `audit.iam.scan.security_sample`，共用轮次 ID。开始审计提交后才分页取租户 ID，每页至多 500 个，按租户复核领导权、租户状态和窗口归属。整点对已处理租户再核对领导权，单独提交过期样本清理。停用租户仍执行清理。

结束审计含实例、起止时间、UTC 窗口末端、页数、空页、候选数、新增样本数、跳过和重复数、失败租户数、失租标志、清理行数及结果。清理失败不会抵消已提交的样本数。无租户也记完整一轮，失租立即中止，取消后用独立限时事务收尾。结束提交未确认时先核对原轮再放行新扫描。摘要不含租户 ID、登录标识、登录失败数或原始错误。样本事件与审计分开，单租户样本仍按原窗口唯一键去重。

**DEK 与业务事务隔离**：DEKStore 使用独立的 `*db.DB`（配置 `db_dek`，同一账号 `iam_app`、独立的小连接池）。`pkg/db.InTx` 只加入「同一个 `*db.DB`」的外层事务，因此 DEKStore 的每个方法都自开 `WithTenant(tenantID)` 短事务，不会加入调用方事务。业务用例先在事务外完成 `Envelope.Encrypt`（行 ID 预先生成，AAD 可确定），再进入 `InTx` 写行：KMS 网络调用不在业务事务内（PG-43），业务事务回滚也不会让 Envelope 缓存一个已被回滚的 DEK（否则重启后密文永久无法解密）。`iam dek rewrap` 的 `ListStale` 用平台池 + `AsPlatform`，`UpdateWrapped` 用 `db_dek` 池逐租户 `WithTenant`。T1 的集成测试覆盖「外层事务回滚后再次加密、重启后解密均正常」。

`iam dek rewrap [--batch-size N]`（默认 500，范围 1～10000）：未配置 `db_platform` 时在打开任何连接之前失败；按「清理孤儿 DEK（第 6.6 节）→ 读取 KEK 当前版本 → `Envelope.RewrapDEKs` 重新包装」执行，遇到第一个错误即停止；结束时（含失败）把完成情况输出到 stdout，并在平台租户写一条审计 `audit.iam.tenant_data_key.rewrapped`（操作者 `system:iam-cli`，资源类型 `iam.iot/TenantDataKey`，新值含 KEK 版本、重新包装数、删除的孤儿数、是否失败与错误描述），失败时审计与原错误一并返回。审计经 outbox，由运行中的 `iam serve` 发布；一次性进程的指标采集不到，stdout 与审计是主要记录。

与待决事项 2a 的关系：`tenant_data_key` 的平台策略以「角色 + `app.bypass_rls`」写成（`db.EnableRLS` 的 `PlatformRole`），在 `iam_platform` 为 BYPASSRLS（现行 PG-03）时多余但无害，改为 NOBYPASSRLS（推荐方案）时正好生效。因此 **iam 的迁移不依赖 2a 的结论**，两种取值下都正确。

### 8.4 数据范围的计算与对外契约

**合成规则**（用户或应用的全部角色叠加，结果写入令牌 `ds` / `orgs`；应用的「本部门」类以负责人所在部门计算，`SELF` 以应用自身计算）：

1. 任一角色为 `all` → `ds=ALL`，`orgs=[]`。
2. 否则计算三个集合：`roots`（存在 `department_and_below` 角色时为 {本人部门}）、`exact`（存在 `department` 角色时为 {本人部门}）、`custom`（全部 `custom` 角色的部门并集）。
3. `roots` 非空 → `ds=ORG_AND_BELOW`，`orgs=roots`；`exact ∪ custom` 中落在 `roots` 子树内的部门已被覆盖，子树外的部门**丢弃**（令牌不含展开结果，单一 `DataScope` 无法同时表达「子树 + 额外部门」；宁缺勿滥，记 WARN 与 `iot_iam_data_scope_truncated_total`）。管理界面在分配角色时提示该组合会被收窄。
4. `roots` 为空且 `exact ∪ custom` 非空 → 只有 `exact` 时 `ds=ORG`，否则 `ds=CUSTOM`；`orgs=exact ∪ custom`，超过 50 个时按 ID 排序截取前 50 个并记 WARN 与指标（单个角色的自定义部门上限也是 50）。
5. 只有 `self` 角色 → `ds=SELF`。`self` 与部门类同时存在时以部门类为准（与 `pkg/principal` 单一 `DataScope` 的表达能力一致）。
6. 用户没有部门：`department` / `department_and_below` 角色不贡献任何部门；结果为空集时 `ds=ORG` 且 `orgs=[]`，`ScopeFilter.MatchesNothing()` 为真（fail closed）。

令牌只依赖「角色定义 + 本人部门」，部门树的结构变化不会让令牌内容过期，因此部门结构变化只递增 `org_tree_version`、不使令牌失效（第 5.3 节）。

**供其他服务的契约**（写入各服务设计时引用）：

| 项 | 约定 |
|---|---|
| 资源列 | 受数据范围约束的资源保存 `org_id uuid`（可空，空表示只有 `ALL` 可见）与 `created_by`（PG-15 格式 `<类型>:<ID>`：`user:<uuid>` / `app:<应用 uuid>` / `system:<服务名>`；应用主体的 `Principal.ID` 即应用 UUID） |
| 过滤 | `ALL` 不过滤；`ORG`、`CUSTOM`：`org_id = ANY(orgs)`；`ORG_AND_BELOW`：`org_id = ANY(ExpandDepartments(orgs))`；`SELF`：`created_by = authz.CreatedBy(p)`，即「主体类型前缀 + `:` + `p.ID`」（P-A1 新增辅助函数，`ScopeFilter.CreatorID` 同样改为带前缀的值，SQL 与 `Allows` 用同一个比较值） |
| 展开 | `InternalService.ExpandDepartments`，经 `pkg/iamclient.OrgExpander`（P-A1）按 `(tenant, orgs)` 本地缓存并记录 `org_tree_version`；iam 以 `REPEATABLE READ` 只读事务在同一快照中读取部门树与 `org_tree_version`，缓存不会把旧展开结果记在新版本下；收到 `permission.changed` 中更大的 `org_tree_version`、或 NATS 重连时清缓存；兜底 TTL 5 分钟 |
| 对象级校验 | `authz.ScopeFilter.Allows(Resource{OrgPath: [org_id]})`，传入前把 `IncludeSubOrgs` 的 `OrgIDs` 替换为展开结果；不可见返回 `*_NOT_FOUND` |
| 调用身份 | 经 `pkg/iamclient` 调用，客户端用 `principal.WithToken(ctx, "")` 清除上游令牌后以本服务身份调用（第 9.2 节） |

iam 自己的用户、部门、会话接口同样按此过滤（部门表直接用 `path` 区间查询，无需展开）。

### 8.5 Valkey key

| key 模式 | 写入方 | 内容 | TTL |
|---|---|---|---|
| `iot:iam:cap:{captcha_id}` | iam | `HMAC(captcha_key, 小写答案)`；`GETDEL` 一次性校验 | 120 秒 |
| `iot:iam:lf:{tkey}:{uhash}` | iam | 登录名维度的失败计数（`INCR`，首次设置过期；写锁标记的同一步 `DEL`） | 锁定策略的统计窗口 |
| `iot:iam:lfi:{iphash}` | iam | IP 维度的失败计数（只用于触发验证码；阈值与登录名维度相同，取 `failure_threshold`） | 15 分钟 |
| `iot:iam:lk:{tkey}:{uhash}` | iam | 锁定标记（值为解锁时间）；对不存在的登录名与不存在的租户编码同样写入 | 锁定时长（1 分钟～4 小时，与库内 `locked_until` 一致） |
| `iot:rl:iam:{维度}:{键}` | iam（`pkg/ratelimit`，前缀 `iot:rl:iam:`） | GCRA 状态，键中只有哈希值：`login:ip:{iphash}`、`login:user:{tkey}:{uhash}`、`login:untrusted:{iphash}`（不可信来源按对端地址）、`captcha:ip:{iphash}`（20 / 分钟 / IP，协议常量）、`refresh:session:{sid32}`（10 / 分钟 / 会话，协议常量） | 算法自动设置 |

- `tkey`：租户存在时为租户 ID 的 32 位紧凑十六进制；编码不存在时为 `HMAC(key_hash_key, "tenant-code:" ‖ 编码)` 的前 32 位十六进制；在租户使用默认锁定与验证码策略时，验证码与锁定行为与租户存在时一致，不能借此枚举租户编码（租户自定义策略后可被区分，见第 6.1 节与第 14 节已知缺口）。`uhash`、`iphash` 为 `HMAC-SHA256(key_hash_key, 用途标签 ‖ 小写值)` 的前 32 位十六进制，Valkey 中不出现明文登录名与 IP。`key_hash_key` 与 PII 盲索引密钥、验证码密钥分别配置（一钥一用，轮换互不牵连，第 11 节）。
- ACL：新增用户 `iam`，`~iot:iam:* ~iot:rl:iam:*` + 通用命令集 `APP_CMDS`（需要 EVAL / EVALSHA / GETDEL / INCR / EXPIRE / DEL），与设计 §5.5 的登记一致。iam 不使用 `iot:ib:*`（审计幂等靠主键）与 `iot:nonce:*`（属于 apigw）。
- 会话吊销表与租户状态表属于 apigw 的 Valkey 前缀 `iot:apigw:*`（apigw 设计第 7.1 节）；iam 不写入（LAY-41）。
- Valkey 不可用时：iam 内部限流降级为进程内限额的 1/5（`ratelimit.Fallback`）；锁标记与 Valkey 失败计数不可用，失败计数改用进程内计数（按 `tkey:uhash`，对称、LRU 上限），库内 `locked_until` 照常写入并在锁定期内一律返回 `LOGIN_FAILED`（不论口令对错，第 6.1 节）；`CaptchaPolicy` 为 `ALWAYS`、或为 `AFTER_FAILURES` 且进程内计数达到阈值时返回 `UNAVAILABLE`（fail closed），未达阈值照常处理；平台租户登录一律 `UNAVAILABLE`。删除用户时同时删除其 `lf` / `lk` 键，避免登录名复用后新用户继承锁定状态。
- 调用时限：认证路径的每次 Valkey 调用（登录状态各操作与认证限流的 Valkey 判定）有 250ms 上限（代码常量），超时按不可用降级；iam 的 `cache.read_timeout` / `write_timeout` 默认 250ms（iam 的 Valkey 只承载认证路径的小命令），覆盖已建立连接不响应的情形。否则 go-redis 在故障初期的建连重拨与命令重试会让单条命令耗时数秒，登录、验证码与刷新会超过调用方 5 秒的超时而不是降级。
  - 降级期间的延迟：每次调用都被 250ms 截断，不会进入 go-redis 的快速失败状态，因此 Valkey 不可用期间认证路径的每次 Valkey 调用固定耗时约 250ms，一次登录尝试约 1 秒（约 3 次调用），客户端对 `UNAVAILABLE` 重试 3 次合计约 2.75 秒，仍在调用方超时之内。
  - 偶发延迟同样触发降级：Valkey 单次延迟超过 250ms（例如 fork 持久化）时，该次调用也按不可用处理，限流与失败计数降级到进程内，平台租户登录和需要验证码的登录因此 fail closed 返回 `UNAVAILABLE`。这是让 Valkey 故障时认证仍能在调用方超时之前返回的取舍；降级可通过 `iot_iam_valkey_fallbacks_total` 观测（第 15 节）。
- 解锁：`UnlockUser` 与 break-glass 子命令 `iam user unlock` 共用同一个 biz 端口，同时删除 `lk` / `lf` 键并清零库内 `locked_until` 与失败计数；只清库不清 Valkey 会让用户在锁标记 TTL 内仍被拒（`ACCOUNT_LOCKED`）。

### 8.6 资源授权（P1 只冻结模型，P4 迁移）

```mermaid
erDiagram
  role ||..o{ resource_grant : "subject（role）"
  iam_user ||..o{ resource_grant : "subject（user）"
  resource_grant {
    uuid id PK
    uuid tenant_id "RLS"
    text subject_type "user / role"
    uuid subject_id
    text resource_type "如 device.iot/DeviceGroup"
    text resource_name "如 deviceGroups/{id}"
    text_array actions "read / update / control 等，≤ 10"
    timestamptz expire_at "可空，限时授权"
  }
```

语义：资源授权是数据范围之外的「白名单补充」，只放宽不收紧；资源所属服务在对象级校验时，数据范围不可见的资源再查一次授权（经 iam 内部 RPC，按主体缓存）。API、支持的资源类型与缓存协议见 [P4 IAM 设计](p4-iam.md) §5.7，P4 只支持设备静态分组 `device.iot/DeviceGroup`，动作为 `read`、`update`、`control`。

### 8.7 S3 对象

P1 不使用。P4 的导入导出使用 `iot-exports/{tenantId}/iam/…`，分区归档使用 `iot-archive/{tenantId}/iam/{表}/{YYYYMM}.ndjson.gz`，审计封口清单使用启用对象锁的 `iot-audit-seal`，租户清除证明存 `iot-archive/{平台租户 ID}/iam/purge/`。见 [P4 IAM 设计](p4-iam.md) §7 与[清理与注销](p4-purge.md)第 12.2 节。

## 9. API

### 9.1 proto 文件与服务

proto 位于 `api/proto/iot/iam/v1/`（包 `iot.iam.v1`，Go 包 `iamv1`），资源类型域名 `iam.iot`，`grpcx.ServerDeps.Domain = "iam.iot"`。全部 RPC 带 `(iot.common.v1.auth)`、protovalidate 规则与中文注释；变更类方法 `audit: true`；Create 与有副作用的自定义方法带 `request_id`；会被并发修改的资源带 `etag`。

| 文件 | 服务 | 方法 | 资源 |
|---|---|---|---|
| `auth_service.proto` | `AuthService` | GenerateCaptcha、Login、RefreshToken、Logout、ChangeExpiredPassword | — |
| `account_service.proto` | `AccountService` | GetAccount、UpdateAccount、ChangeAccountPassword、ListAccountSessions、RevokeAccountSession | `account`（单例） |
| `tenant_service.proto` | `TenantService` | Get / List / Create / UpdateTenant、DisableTenant、EnableTenant、GetPlan、ListPlans | `tenants/{tenant}`、`plans/{plan}` |
| `security_policy_service.proto` | `SecurityPolicyService` | GetSecurityPolicy、UpdateSecurityPolicy | `securityPolicy`（单例） |
| `user_service.proto` | `UserService` | Get / List / BatchGet / Create / BatchCreate / Update / DeleteUser、Disable / EnableUser、ResetUserPassword、UnlockUser、ForceLogoutUser、AssignUserRoles | `users/{user}` |
| `session_service.proto` | `SessionService` | GetSession、ListSessions（`users/-` 表示全部用户）、RevokeSession | `users/{user}/sessions/{session}` |
| `department_service.proto` | `DepartmentService` | Get / List / Create / Update / DeleteDepartment、MoveDepartment | `departments/{department}` |
| `role_service.proto` | `RoleService` | Get / List / Create / Update / DeleteRole | `roles/{role}` |
| `menu_service.proto` | `MenuService` | GetMenu、ListMenus | `menus/{menu}`（ID 为目录编码） |
| `app_service.proto` | `AppService` | Get / List / Create / Update / DeleteApp、Disable / EnableApp、Get / List / Create / DeleteAccessKey、RotateAccessKey | `apps/{app}`、`apps/{app}/accessKeys/{access_key}` |
| `audit_service.proto` | `AuditService` | GetAuditLog、ListAuditLogs、GetLoginLog、ListLoginLogs | `auditLogs/{audit_log}`、`loginLogs/{login_log}` |
| `internal_service.proto` | `InternalService`（仅内部） | ResolveRolePermissions、ExpandDepartments、ResolveAccessKey、ListTenantStates、BatchCheckGrants、ResolveNotificationRecipients | — |
| `types.proto` / `events.proto` / `errors.proto` | — | `DataScope`、`StorageTier`；领域事件载荷；`IamErrorReason` | — |
| `api/proto/iot/event/v1/audit_record.proto` | — | `AuditRecord`（全平台共用的审计消息） | — |
| `api/proto/iot/common/v1/annotations.proto` | — | 新增字段扩展 `(iot.common.v1.sensitivity)`（`SECRET` / `PII`） | — |

列表约定：管理列表用 `page_size` / `page_token` / `skip` + `total_size`（`pkg/pagination`，HMAC 签名令牌，FilterHash 含租户与全部过滤条件）；审计与登录日志只用键集游标 `(created_at, id)`，必须带时间范围。过滤为 AIP-160 子集，可过滤字段在各方法注释中列出，`order_by` 只接受有索引支撑的字段。

审计与登录日志查询（`AuditService`）的细则：

- **时间窗**：`occur_time >=` 与 `<` 各至多一个；都缺省为 `[now − 24h, now)`，只给 `>=` 时上界为 now，只给 `<` 时下界为上界 − 24h；上下界向上取整到微秒（与 `created_at` 精度一致）后，下界须早于上界、跨度不超过 31 天，否则 `INVALID_ARGUMENT`（`field.filter`）。首页解析出的绝对窗口写进游标（keyset 为窗口起止与最后一行的 `(created_at, id)`），翻页沿用，不随 now 漂移；条件摘要含资源集合名、租户与规范化过滤。
- **过滤**：除 `occur_time` 外只支持 `=` 且每个字段至多一次；`tenant` / `user` 取资源名；`result` / `event` 同时接受短名与完整枚举名。`tenant` 与输出字段一致：值为本租户时匹配原记录（`origin_tenant_id IS NULL`），其他租户时匹配该租户的副本（`origin_tenant_id = ?`）。
- **详情**：ID 须为 UUIDv7，按 ID 时间 ±1 天查询（最多两个相邻分区）；非 v7、不存在或不可见一律通用 `NOT_FOUND`。
- **范围**：只按租户隔离（租户取自主体，代租户时为目标租户），不施加数据范围——两张表没有组织列，审计员按租户全量只读。

匿名方法（评审说明理由，均见 proto 注释）：`GenerateCaptcha`、`Login`、`RefreshToken`、`ChangeExpiredPassword`。只要求已认证用户、不需要权限码的方法：`Logout` 与 `AccountService` 全部方法（共 6 个）——即 API-121 的「本人自助方法」形态（0024 曾登记为对 AGENTS.md §6 与 API-121 的偏差，0025 修订规范后关闭）：这些方法只作用于调用者本人（本人资料、本人口令、本人会话），任何已登录用户都必须能执行（没有角色的用户也必须能注销），用权限码表达会要求把它加进每个角色、漏配即无法注销；运行时由 `principal_types: [USER]` + biz 只取主体本人保证安全。

**校验与部分更新**：protovalidate 对 proto3 隐式字段的零值同样执行规则，而 grpcx 拦截器校验整个请求、不看 `update_mask`。因此资源消息中「Create 必填、Update 可选」的字段（`User.username`、`Role.code` / `display_name` / `data_scope`、`App.display_name` / `roles`、`Tenant.code` / `display_name` / `plan`、`Department.display_name`、`SecurityPolicy` 各子策略中下界大于 0 的数值、`App.RateLimit.requests_per_second`）一律带 `(buf.validate.field).ignore = IGNORE_IF_ZERO_VALUE`，或去掉零值必然违规的规则（`min_len: 1`、`min_items: 1`、`not_in: [0]`）；Create 的必填语义由 biz 的创建校验判定（返回 `INVALID_ARGUMENT`，`field.*` 元数据），Update 时 `update_mask` 显式包含而值为零的字段同样由 biz 拒绝。service 单测覆盖「只带单个字段的 PATCH 通过校验」。`api-design.md` 的 Device 模板有同样隐患，修订列为遗留 N-12。

**安全策略**（`SecurityPolicyService`，规则写入 proto 注释）：

- `GetSecurityPolicy` 返回**生效策略**（登录实际执行的值）：平台租户按 `policy_bounds.platform` 的更严边界钳制；`allow_tenant_login_policy_override=false` 时普通租户的锁定与验证码策略取平台默认值。etag 为 `tenant_setting.revision`，只在策略实际变化时递增，权限与部门树版本递增不改变它。
- `UpdateSecurityPolicy` 以 14 个叶子字段为单位，合并到生效策略上再按边界校验：边界收紧后，调用方没有修改的字段不会导致更新失败。显式 `update_mask` 中的顶层消息路径展开为该消息的全部叶子（整体替换），`*` 展开为全部叶子；空掩码只取请求中的**非零**叶子，清空白名单或把 bool 设为 false 必须用显式掩码。
- `allow_tenant_login_policy_override=false` 时，普通租户请求中锁定与验证码叶子的取值必须等于平台默认值（允许把 Get 的结果原样提交），否则 `SECURITY_POLICY_INVALID`。普通租户的口令最小长度不做钳制：`policy_bounds.min_password_length` 收紧后，已存储的越界值须在下一次更新中一并修正。
- 平台租户：`platform.require_login_allowlist=true` 时白名单不能为空；白名单不得含前缀长度为 0 的条目（`0.0.0.0/0`、`::/0`），与 `iam bootstrap` 同经边界校验。
- 自锁保护：白名单发生变化且非空、调用方属于该租户本身（非代租户）、请求带可信客户端 IP 且该 IP 不在新白名单内时，返回 `INVALID_ARGUMENT`（`field.security_policy.login_ip_allowlist`）；没有可信 IP 时跳过。
- 无实际变化不写库、不记审计；变化时记 `security_policy.updated`（Old / New 与变化的叶子路径）。不递增任何版本、不发领域事件：登录、刷新与改密每次读取策略，立即生效。

**套餐**：`GetPlan` 可读取内部套餐（平台租户的 `plan` 引用内部套餐 `platform`）；`ListPlans` 不含内部套餐；`CreateTenant` / `UpdateTenant` 分配内部套餐返回 `INVALID_ARGUMENT`。

**账号与会话**（`AccountService` 只作用于调用者本人；代租户主体操作的是平台租户中的本人）：

- 本人已删除时，`AccountService` 的五个方法都返回 `USER_NOT_FOUND`（`ListAccountSessions` 与 `RevokeAccountSession` 在只读快照中先读一次本人）；`Logout` 不读本人，注销不因用户已删除而失败。
- `GetAccount`：`etag` 为 `user.revision`；`permissions` 为全部角色权限的并集（升序去重），`role_codes` 与 `data_scope` 与令牌一致。菜单按权限过滤：节点可见要求其上级可见（结果不含孤立节点，例如只授予按钮、未授予其页面时按钮不返回），有权限码的节点还要求权限并集授予该权限码（`padm` 全部可见），目录只在有可见子节点时保留。
- `UpdateAccount`：`update_mask` 只接受 `user.display_name`、`user.email`、`user.phone`（`user` 或 `*` 表示三者；空掩码只取非零字段，清空邮箱 / 手机号须显式掩码）。etag 依次取 `account.etag`、`account.user.etag`、`if-match`；事务内先校验 etag（不匹配 `CONFLICT`），再判定有无实际变化（无变化不写、不审计）。
- 两个写方法（`UpdateAccount`、`ChangeAccountPassword`）在事务外读取与事务内 `iam_user FOR UPDATE` 之后都复核本人仍为有效状态（否则 `USER_DISABLED`）、当前会话仍有效（否则 `USER_SESSION_NOT_FOUND`）：apigw 吊销生效前约 5 秒内、或吊销表丢失期间，已禁用用户或已结束会话的访问令牌仍可能到达 iam。`ChangeAccountPassword` 与登录共用失败计数与锁定（锁定期内 `ACCOUNT_LOCKED`），原口令错误返回 `PASSWORD_MISMATCH`；成功后吊销除当前会话外的全部会话并返回吊销数。
- `ListAccountSessions` 返回本人未过期的有效会话（`created_at` 降序，最多 50 个）；`current_session` 只在调用者的会话出现在 `sessions` 中时给出，否则为空。
- `ListSessions` 的过滤只支持一次 `state = X`，X 取 `STATE_ACTIVE` / `STATE_REVOKED` / `STATE_EXPIRED`，也接受 `ACTIVE` / `REVOKED` / `EXPIRED`，默认 ACTIVE。语义：ACTIVE 为状态有效且两个过期时间都晚于当前时间；EXPIRED 为已落库的 `expired`，或状态仍为有效但已过期（清理任务尚未落库，`GetSession` 同样显示 EXPIRED）；REVOKED 为 `revoked`。目标用户不可见或不存在一律 `USER_SESSION_NOT_FOUND`。

**主体类型**（不依赖 grpcx 的默认值，Q8：API-121 规定为空时 internal 方法只允许 SERVICE、其他方法只允许 USER 与 APP，代码在 P-A1 收紧）：每个对外方法都显式声明 `principal_types`。

| 方法类别 | 允许的主体 | 理由 |
|---|---|---|
| 全部写方法（凭据签发、口令、角色与授权、安全策略、租户、部门、应用、会话吊销）与平台接口、菜单、应用与密钥的读取 | 只有 USER | 防止 AK 泄露升级为租户接管（应用不能给自己续发密钥、重置用户口令或改角色），也绕不开交互式登录的锁定、验证码与 IP 白名单 |
| 用户、部门、角色的读取；审计与登录日志的读取 | USER、APP | 开放接口集成读取组织信息、SIEM 拉取审计；仍受角色权限与 scopes 约束，组织数据另受数据范围约束（审计与登录日志按租户全量，见第 9.1 节） |
| `InternalService` | 只有 SERVICE（`internal: true`）+ 调用方白名单（第 9.2 节） | — |

`AppService` 的全部方法要求租户开通 `open_api`，平台租户一律返回 `FEATURE_NOT_ENABLED`；代租户创建应用必须指定负责人。

**request_id**：Create、批量方法与全部有副作用的自定义方法（禁用 / 启用、解锁、强制下线、分配角色、移动部门、吊销会话、改密等）都带 OPTIONAL 的 `request_id`（API-80）；北向的 `Idempotency-Key` 由 apigw 统一去重（Q6、API-82），`request_id` 字段 iam 目前接受但不去重。

### 9.2 内部 API

| RPC | 调用方白名单（`internal.callers`） | 超时 | 缓存要求 | 说明 |
|---|---|---|---|---|
| `ResolveRolePermissions(tenant_id, role)` | 全部登记的业务服务（P1：product、device、pki；P2：command、connector、data、push；P3：rule、alarm、notify） | 1s（authz `LoadTimeout` 3s 内） | authz 内置：(租户, 角色, pv)，5 分钟 | 全部角色从 `role_permission` 读取；权限与版本同一快照 |
| `ExpandDepartments(tenant_id, department_ids ≤ 100)` | 需要自行展开部门的业务服务（device（device 设计第 9.5 节第 5 条）、pki）。product 不受数据范围约束，不登记（product 设计 D15）；command、connector、data、push 的设备范围由 device 展开，不调用 | 1s | `pkg/iamclient.OrgExpander`：(租户, 部门集合) + `org_tree_version` | 结果 ≤ 5000 个 ID；展开结果与版本同一快照（`REPEATABLE READ`） |
| `ResolveAccessKey(access_key_id)` | **只有 apigw** | 1s | ≤ 60s，`dom.iam.app.changed` 提前失效，不越过 `expire_time` | 含 SK 明文、`access_key_ref` 与 `app_revision`；不存在 / 过期 / 应用禁用 / 租户停用 / 租户未开通 `open_api` 统一 `ACCESS_KEY_NOT_FOUND`；biz 层再校验一次调用方 |
| `ListTenantStates(page_size, page_token)`（权限码 `iam:tenantState:read`） | apigw、data；P2 增加 connector（租户停用处置的全量对账） | 1s | 调用方全量对账：按 `(租户, aggregate_version)` 取较大者合并，不得用较小版本覆盖本地状态 | 平台级列表，含平台租户；只返回路由与封禁所需的字段（租户 ID、`state`、`storage_tier`、`tenant_epoch`、`aggregate_version` = `tenant.revision`），供 apigw 启动与封禁表丢失时重建、data 回源。页大小默认与上限均为 1000（0 或超过 1000 按 1000）；按租户 ID 升序的键集分页，`page_token` 为 `pkg/pagination` 签名的游标（非法返回 `INVALID_ARGUMENT`）；事务外读 `tenant` 表 |
| `BatchCheckGrants`（`iam:grant:batchCheck`） | rule、alarm、notify、command、data | 1s | 每次直读主库，按第 5.4 节管理短租约 | 只接受被授权的业务码与用途，拒绝项无范围，过载返回 `RESOURCE_EXHAUSTED` |
| `ResolveNotificationRecipients`（`iam:notificationRecipient:resolve`） | 仅 notify 内侧 | 1s | 禁止缓存 | 最多 64 个用户、角色或部门选择器。返回有序的启用用户、修订、命中的零基选择器下标及可选单一联系方式 |

**调用身份**（ADR-0027）：

- `pkg/authz.Authorizer` 加载角色时使用请求 ctx，而 grpcx 出站拦截器优先透传上游主体令牌（`pkg/grpcx/client.go` 的 `outgoing`），直接把 iam gRPC 客户端当作 `RoleProvider` 会以 USER 身份调用 internal 方法并被拒，authz 再把它映射为 `UNAVAILABLE`，导致全部业务请求 fail closed。因此其他服务一律经 `pkg/iamclient`（P-A1）调用 iam：客户端在调用前 `principal.WithToken(ctx, "")` 清除上游令牌，强制走 `authn.ServiceTokenSource`；单测覆盖「ctx 带用户令牌时仍以服务身份调用」。
- 每个需要服务身份的组件持有**自己的**内部令牌私钥（独立 kid）；`PrincipalTokenVerifier` 按 kid 策略校验（P-A1，原遗留 N-4 前移）：每个 kid 登记允许的主体类型集合与服务名，P1 登记 apigw（USER / APP / SERVICE(apigw)）与各业务服务（只允许 `sub` 等于其登记服务名的 SERVICE）。业务服务被攻破不能伪造用户、平台管理员或其他服务。
- **iam 专用受众**：iam 的 `principal_token.audience` 为 `iot-internal-iam`，其他服务保持 `iot-internal`。apigw 按路由的目标服务签发内部令牌，发往 iam 的（用户、应用与 apigw 自身服务令牌）一律 `aud = iot-internal-iam`；`pkg/iamclient` 用独立的 `ServiceTokenSource`（受众 `iot-internal-iam`）。grpcx 会把收到的原始内部令牌存入 ctx 并在出站时优先透传（`principal.WithToken` / `outgoing()`），因此每个业务服务都会拿到 apigw 签发的用户令牌（含 `padm=true` 与代租户令牌），但这些令牌的受众是 `iot-internal`，被攻破的服务把它们重放到 iam 会因受众不符被拒，不能借此调用 iam 的写接口或伪造 `x-iot-client-ip`。
- **剩余风险**（如实登记，ADR-0027、Q4）：① 业务服务之间仍会透传、可重放 apigw 签发的用户令牌（受众同为 `iot-internal`），被攻破的服务可以在 60 秒内以该用户身份调用其他业务服务；② `pkg/authz` 默认非严格模式下，没有 Scopes 的 SERVICE 主体对任意权限码放行、`CheckTenant` 对无租户的服务主体视为平台级，被攻破的服务以自身服务身份即可跨租户访问其他业务服务。iam 使用专用受众与调用方白名单。P1 的 product、device、pki 均已启用 `WithStrictServiceScopes` 和调用方白名单，避免服务主体按默认规则放行。业务服务间重放用户令牌的风险仍在，详见 N-13。
- iam 对服务主体不采用 `authz` 的「无 Scopes 即放行」：iam 的 grpcx `Authorizer` 是一个包装器，USER / APP 主体委托给 `authz.Authorizer`，SERVICE 主体按 `internal.callers`（服务名 → 允许的权限码）判定，不在白名单内返回 `PERMISSION_DENIED` 并计数（`iot_iam_internal_calls_total{caller,method,result}`，`caller` 取登记的服务名，有界）。服务主体令牌不带租户，因此 iam 的对外方法一律不接受 SERVICE 主体（第 9.1 节）；`BatchGetUsers` 不再供服务调用，P3 的收件人解析使用受限的 `ResolveNotificationRecipients`。
- iotctl 不再持有内部令牌私钥：iam 的种子数据改由 `iam seed demo` 子命令直连库完成（第 4 节）。

iam 自身的 gRPC 鉴权使用**本地** `authz.RoleProviderFunc`（直接调 biz），不经 gRPC 回环（API-122）。

### 9.3 apigw 契约（iam 侧提供的全部内容）

| 契约 | 内容 |
|---|---|
| 用户令牌校验 | iam 在 HTTP 端口提供 `GET /.well-known/jwks.json`（`authn.JWKSHandler`，`Cache-Control: max-age=300`）；apigw 用 `authn.RemoteJWKS` 拉取，并在北向同路径公开 |
| 吊销检查 | 消费 `dom.iam.token.revoked`（durable `apigw-dom-token`）：`session_ids` → 吊销 sid 集合；`min_user_version` → `(tenant, user)` 的 uv 下限（取最大值）；不比较 `iat`，不按 `aggregate_version` 丢弃（第 6.3、10 节）。`dom.iam.tenant.created` / `disabled` / `enabled` 维护租户状态（封禁）表（durable `apigw-dom-tenant`）：每个租户存 `(state, aggregate_version)`，**必须**只接受 `aggregate_version` 更大的事件（多副本共用 durable 时 ack 丢失会让旧 `disabled` 在 `enabled` 之后重投，不比较版本会无限期封禁租户），封禁条目保持到收到版本更大的 `enabled`；启动、封禁表丢失或新环境部署时经 `InternalService.ListTenantStates` 全量重建（DOMAIN 只保留 7 天，不能只靠重放）。两张表的丢失检测与恢复见 ADR-0031 与 apigw 设计第 5.6、5.7 节 |
| perm_ver | apigw 不做早期拒绝、不订阅 `dom.iam.permission.changed`，由各服务 authz 判定（apigw 设计第 3 节；ADR-0031，部分取代 ADR-0026 约定 6） |
| AK/SK | `InternalService.ResolveAccessKey` 实现 `authn.SecretLookup`（只放行 apigw）；AK 缓存在每个 apigw 副本进程内（≤ 60 秒），`dom.iam.app.changed` 经 **core 订阅广播**逐副本失效（MQ-19 第二项受控例外，ADR-0026），NATS 重连与 slow consumer 时清空全部 AK 缓存，60 秒 TTL 兜底；`app_id` 为空的 `app.changed`（租户关闭 `open_api`）清空该租户的全部 AK 缓存。签发应用主体时 `ID` 取 `app_id`（不是 AK）、`PermVersion` 填 0：应用主体令牌每次请求重新签发，不存在客户端持有的旧令牌，`pv=0` 时 authz 不做版本比较，角色权限变化经各服务的缓存失效即时生效，避免每次 pv 递增后 AK 调用最长 60 秒持续 401 |
| 主体令牌 | apigw 用自己的内部主体密钥（kid 绑定 apigw）签发 60 秒令牌（ADR-0027）：用户主体取自访问令牌声明（`uv` 只在 apigw 与 push 判定，不进入内部令牌）；应用主体取自 `ResolveAccessKey` 的响应。**受众按目标服务**：路由到 iam 的请求（含匿名的认证方法与 `ResolveAccessKey`）签发 `aud = iot-internal-iam`，其余服务 `aud = iot-internal` |
| 代租户操作 | 只有 `padm=true` 的用户主体可以携带 `X-Tenant-Id`；apigw 校验后签发 `tid=目标租户`、`htid=平台租户`、`padm=true`、`roles=[]`、`pv=0`、`ds=ALL` 的内部主体；其他主体携带 `X-Tenant-Id` 直接返回 `TENANT_MISMATCH`（API-16）。现有 `authz.CheckTenant` 在 `p.TenantID == tenantID` 时放行、`NewScopeFilter` 对平台管理员按 `p.TenantID` 不限范围，因此改写后无需修改 pkg/authz。iam 与各服务只从主体取租户，不读 `x-tenant-id`；审计的 `actor_tenant_id` 取 `htid`；`AccountService`、`Logout` 对带 `htid` 的主体以 `htid` 为本人租户 |
| 客户端信息 | **apigw 还原客户端 IP**：只根据 TCP 对端地址（RemoteAddr）与配置的可信代理 CIDR（入口 LB / Ingress 网段，或可信跳数），从 `X-Forwarded-For` **自右向左**剥离可信代理后取第一个不可信地址；对端不是可信代理时直接用对端地址；**绝不取最左值**（SEC-67）。apigw 转发前删除 `x-forwarded-for`、`x-forwarded-host`、`forwarded`、`x-real-ip` 等 metadata（grpc-gateway 的 `AnnotateContext` 会把客户端自带的 XFF 拼上对端地址无条件转发），再设置内部 metadata `x-iot-client-ip`、`x-iot-user-agent`，丢弃客户端自带的同名头；对匿名方法也附带 apigw 的服务令牌（受众 `iot-internal-iam`）。**iam 侧**：只在请求携带 apigw kid 签发、受众为 `iot-internal-iam` 的有效令牌时采信这两个 metadata，从不读取 `x-forwarded-*`；来源不可信时，对端地址（服务网格中通常是 sidecar 的 127.0.0.1 或 Pod IP）**只用于「未知来源」限流**，不参与登录 IP 白名单判定——租户配置了登录白名单（平台租户必然配置）时一律 `LOGIN_IP_DENIED`（`pkg/grpcx.ClientInfo`，P-A1） |
| 登录限流 | apigw 对 `AuthService` 方法按 IP 做第一层限流；iam 内部另有按 IP 与「租户键 + 登录名」的限流（纵深防御） |
| 路由 | `AuthService`、`AccountService` 与全部对外服务按 proto 的 `google.api.http` 转码；`InternalService` 不注册 |

### 9.4 权限码清单

格式 `iam:<资源>:<动作>`，`read` 同时覆盖 Get 与 List（0004 §3.5.3 约定 5）。

| 资源 | 动作 | 平台专用 |
|---|---|---|
| `tenant` | `read`、`create`、`update`、`disable`、`enable` | 是 |
| `plan` | `read` | 是 |
| `securityPolicy` | `read`、`update` | 否 |
| `user` | `read`、`create`、`update`、`delete`、`disable`、`enable`、`resetPassword`、`unlock`、`forceLogout`、`assignRole` | 否 |
| `session` | `read`、`revoke` | 否 |
| `department` | `read`、`create`、`update`、`delete`、`move` | 否 |
| `role` | `read`、`create`、`update`、`delete` | 否 |
| `menu` | `read` | 否 |
| `app` | `read`、`create`、`update`、`delete`、`disable`、`enable` | 否 |
| `accessKey` | `read`、`create`、`delete`、`rotate` | 否 |
| `auditLog` | `read` | 否 |
| `loginLog` | `read` | 否 |
| `rolePermission` | `resolve`（内部） | 内部 |
| `department` | `expand`（内部） | 内部 |
| `accessKey` | `resolve`（内部） | 内部 |
| `tenantState` | `read`（内部） | 内部 |

**可授予性**（防越权提升，`PERMISSION_NOT_GRANTABLE`）：创建 / 修改自定义角色、给用户或应用分配角色、修改应用的角色与 scopes 时：

1. 每个权限模式都必须被调用方自身的有效权限覆盖（「模式覆盖模式」：调用方的某个模式能匹配该模式的全部实例，需要 `authz.Pattern.Covers` / `Set.CoversPattern`，P-A1）。
2. 不属于平台专用节点（普通租户）；不能是 `*`、`*:*:*` 这类全局通配（普通租户）。
3. **数据范围不得宽于调用方**：按 `ALL` ⊃ `ORG_AND_BELOW` ⊃ `ORG` 的序比较，并要求角色涉及的部门（本人部门类按被授予者的部门、`custom_departments`）都在调用方的可见部门集合内；`SELF` 总是可授予。
4. 内置角色 `platform_super_admin` 不能经任何 API 分配（只由 `iam bootstrap` 产生），对用户与应用都一样。

平台超级管理员不受 ① ③ 约束（④ 仍适用）。错误的 metadata：`check`（`permission` / `data_scope` / `target`），以及对应的 `permission`、`department`、`user_id` / `app_id`。

**目标可管理性**（P1 新增，防止对高权限账号或高权限应用动手）：

1. **用户**：对用户执行 UpdateUser、DeleteUser、Disable / EnableUser、ResetUserPassword、AssignUserRoles（含移除角色）时，目标用户的有效权限必须被调用方的有效权限覆盖（与 ① 同一套判定），目标每个角色的数据范围（本人部门类按目标的部门）满足 ③（否则调用方重置口令后可借目标身份看到更宽的数据，与应用的第 2 条一致；0030 补充），且目标在调用方数据范围内；否则返回 `PERMISSION_NOT_GRANTABLE`（目标不可见时 `USER_NOT_FOUND`）。非 padm 调用方不能对平台超级管理员（绑定 `platform_super_admin`）执行上述操作（`PERMISSION_NOT_GRANTABLE`，`check=target`）：padm 的能力（authz 旁路、代租户）不被任何权限模式覆盖，否则平台租户内持有 `*` 的用户可重置其口令、借其身份获得 padm，违背可授予性第 4 条。UnlockUser、ForceLogoutUser 与 SessionService 的吊销只恢复或降低目标自身的访问能力、不会让调用方获得目标身份，只要求目标在调用方数据范围内（安全管理员可对系统管理员做应急下线与解锁）。
2. **应用**：签发凭据或放宽应用配置等于把应用的全部权限交给调用方，因此对应用执行 CreateAccessKey、RotateAccessKey、DeleteAccessKey、UpdateApp（任何字段）、EnableApp、DeleteApp 时，应用的有效权限（角色权限 ∩ `scopes`）必须被调用方覆盖，且应用的数据范围（按负责人部门计算）不宽于调用方；否则 `PERMISSION_NOT_GRANTABLE`。应用不在调用方数据范围内（负责人部门不可见）时返回 `APP_NOT_FOUND`。DisableApp 只降低应用的能力，只要求数据范围（与 UnlockUser 同理）。UpdateApp 同时按修改前与修改后的应用判定（例如清空 scopes、移交给不可见部门的负责人，都会使修改后的应用超出调用方）；新负责人须为调用方数据范围内的有效用户（不可见时 `USER_NOT_FOUND`）；EnableApp 要求负责人有效。
3. 调用方不能经 `UserService` 修改自己的部门、角色、状态与口令（自助操作走 `AccountService`，修改口令须提供原口令；`ResetUserPassword` 重置自己返回 `USER_PROTECTED`）；不能禁用 / 删除自己、租户最后一个系统管理员与平台超级管理员（`USER_PROTECTED`）。
4. UpdateUser 的目标部门、MoveDepartment 的源部门与新上级、角色的自定义部门都必须在调用方数据范围内，不能借移动或调部门扩大自己可见的子树。
5. **平台超级管理员豁免**：`padm` 主体（含代租户）豁免第 1、2、4 条的覆盖与数据范围判定（代租户主体的 `roles` 为空、有效权限为空，不豁免就无法处置被攻破的租户管理员，也无法代租户开通三员）；第 3 条的 `USER_PROTECTED` 规则仍然适用。越权矩阵包含 padm 代租户的用例。

由此，持有 `iam:user:*` 的系统管理员不能重置、禁用、改动安全管理员与审计管理员（其权限不被覆盖），三员分立在 P1 不会被绕过；三员账号在 P1 由平台超级管理员代租户开通（租户内的任免与互斥绑定校验随 P4 实现，见 [P4 IAM 设计](p4-iam.md) §5.6）。

### 9.5 内置角色模板与菜单目录

`catalog_version` 在内置目录中取 1 至 2147483647。加载时拒绝超出 `tenant_setting.catalog_version integer` 存储范围的版本，避免目录同步将其截断。库中 0 仍表示尚未同步。

下表列出截至 P2 的角色模板。内置角色的 `code` 等于模板编码。P3 扩展了 `tenant_admin`，P4 第 9 版的角色增量见 [IAM 管理接口](p4-iam.md#82-管理接口)，完整权限见 [role_templates.yaml](../../services/iam/internal/data/catalog/role_templates.yaml)。

| 模板 | 适用 | 数据范围 | 权限（摘要） |
|---|---|---|---|
| `platform_super_admin` | 平台租户 | `all` | `*`（`padm=true`，authz 旁路） |
| `platform_operator` | 平台租户 | `all` | `iam:tenant:*`、`iam:plan:read`、`iam:menu:read`、`product:category:*`（平台品类，product 设计第 9.4 节）、`data:dlqMessage:*`、`data:dlqReplayTask:*`（死信查看、重放与丢弃，data 设计第 9.2 节）（P1 不能代租户操作，代租户只限 `padm`） |
| `platform_auditor` | 平台租户 | `all` | `iam:auditLog:read`、`iam:loginLog:read`、`iam:menu:read` |
| `tenant_admin`（系统管理员） | 普通租户 | `all` | `iam:user:*`、`iam:department:*`、`iam:role:*`、`iam:app:*`、`iam:accessKey:*`、`iam:session:*`、`iam:menu:read`、`iam:securityPolicy:read`，以及业务模块：`product:product:*`、`product:thingModel:*`、`product:topicClass:*`、`product:script:*`、`product:category:read`（逐资源列举：`product:*:*` 会匹配平台专用的品类写权限码），`device:device:*`、`device:deviceGroup:*`、`device:deviceImportTask:*`、`device:deviceExportTask:*`（逐资源列举：`device:*:*` 会匹配 device 的内部权限码，device 设计第 9.5 节），`pki:deviceCertificate:*`（不覆盖证书绑定与 CRL 的内部权限），`connector:deviceSession:*`，`command:command:*`、`command:property:*`、`command:service:*`、`command:message:*`、`command:broadcast:*`（逐资源列举：`command:*:*` 会匹配平台专用的脚本熔断权限码），`data:property:read`、`data:eventLog:read`、`data:statusLog:read`、`data:messageLog:read`、`data:connectionLog:read`、`data:messageTrace:read`（逐资源列举：`data:*:*` 会匹配平台专用的死信权限码）。受目标可管理性约束，不能管理安全管理员与审计管理员 |
| `tenant_security_admin`（安全管理员） | 普通租户 | `all` | `iam:securityPolicy:*`、`iam:session:*`、`iam:user:read`、`iam:user:unlock`、`iam:user:forceLogout`、`iam:loginLog:read`、`iam:menu:read` |
| `tenant_auditor`（审计管理员） | 普通租户 | `all` | `iam:auditLog:read`、`iam:loginLog:read`、`iam:menu:read` |
| `tenant_viewer` | 普通租户 | `department_and_below` | 逐模块列举（权限模式不支持排除，不得写 `*:*:read`）：`iam:user:read`、`iam:department:read`、`iam:role:read`、`iam:menu:read`，以及业务模块逐资源的读权限：`product:product:read`、`product:thingModel:read`、`product:topicClass:read`、`product:script:read`、`product:category:read`（不写 `product:*:read`：`Pattern.Covers` 要求通配段对通配段，`tenant_admin` 的逐资源通配覆盖不了它），`device:device:read`、`device:deviceGroup:read`、`device:deviceImportTask:read`、`device:deviceExportTask:read`（任务按创建者隔离，数据范围不是全部数据时只能看到自己创建的任务，device 设计第 6.10 节），`pki:deviceCertificate:read`（只查看可见设备的证书），`connector:deviceSession:read`，`command:command:read`（不加 `command:broadcast:read`：广播只对数据范围为全部数据的主体开放，该模板的范围是本部门及下级），`data:property:read`、`data:eventLog:read`、`data:statusLog:read`（报文原文与设备地址不对只读角色开放）。不含 `iam:auditLog:read`、`iam:loginLog:read` 与任何平台专用权限 |

目录单测（T1）：`tenant_admin` 的权限覆盖 `tenant_viewer`（否则系统管理员无法分配或管理查看者）；`tenant_admin` 不覆盖 `tenant_security_admin` 与 `tenant_auditor`；任何普通租户模板都不匹配平台专用权限码，用例覆盖 `data:dlqMessage:*`、`data:dlqReplayTask:*`、`command:scriptCircuit:*` 与 `processor:scriptCircuit:*`；任何模板都不含 `*:*:<动作>` 这类跨模块通配。

`processor:scriptCircuit:*` 与 `command:scriptCircuit:*` 只供平台超级管理员代入目标租户后使用，不加入任何角色模板；`platform_operator` 不能代租户操作，加入后也无法使用。

三员的权限在模板中已互斥（系统管理员不含审计读取与安全策略修改，审计管理员只读日志），P1 由可授予性与目标可管理性保证系统管理员不能开通或接管另外两员，「同一主体的权限不得同时命中两类职责」的校验在 P4 增加，见 [P4 IAM 设计](p4-iam.md) §5.6。模板变化经平台目录同步写入各租户（第 5.3 节）。模板追加业务模块权限后，原本覆盖该模板的租户自定义管理角色可能不再覆盖它：按可授予性与目标可管理性（第 9.4 节），这类角色不能再分配该模板（`PERMISSION_NOT_GRANTABLE`，`check=permission`，`permission` 为第一个未覆盖的权限码），也不能对持有该模板的用户执行编辑、删除、禁用 / 启用、重置口令、分配角色（`check=target`）；解锁、强制下线等只校验数据范围的操作不受影响。这是防越权的预期行为，不放宽；租户管理员需要给自定义管理角色补上对应模块的逐资源权限，平台超级管理员（`padm`）不受影响。每个业务模块接入目录时都要在改动记录的影响面中写明，并在发布说明中提示租户管理员；connector、command、data 的权限加入 `tenant_admin` 与 `tenant_viewer` 时同样如此。

菜单目录（`internal/data/catalog/menus.yaml`）的顶层结构，connector、command、data、processor 的节点随各服务在 P2 接入：

| 目录 | 页面（页面权限）→ 操作（权限码） | 平台专用 |
|---|---|---|
| 平台管理 `platform` | 租户管理（`iam:tenant:read`）→ 新建 / 编辑 / 停用 / 启用；套餐（`iam:plan:read`）；上行脚本熔断（`processor:scriptCircuit:read`，产品详情内的页签，须先代入目标租户）→ 打开（`processor:scriptCircuit:open`）/ 重置（`processor:scriptCircuit:reset`）；下行脚本熔断（`command:scriptCircuit:read`，与上行脚本熔断放在同一处）→ 打开（`command:scriptCircuit:open`）/ 重置（`command:scriptCircuit:reset`） | 是 |
| 系统管理 `system` | 用户（`iam:user:read`）→ 新建 / 编辑 / 删除 / 禁用 / 启用 / 重置口令 / 解锁 / 强制下线 / 分配角色；部门（`iam:department:read`）→ 新建 / 编辑 / 删除 / 移动；角色（`iam:role:read`）→ 新建 / 编辑 / 删除；在线会话（`iam:session:read`）→ 吊销；应用（`iam:app:read`，功能 `open_api`）→ 新建 / 编辑 / 删除 / 禁用 / 启用，访问密钥（`iam:accessKey:read`，应用详情内的页签）→ 新建 / 删除 / 轮换；安全策略（`iam:securityPolicy:read`）→ 编辑 | 否 |
| 日志审计 `audit` | 审计日志（`iam:auditLog:read`）；登录日志（`iam:loginLog:read`） | 否 |
| 产品管理 `product` | 品类（`product:category:read`）→ 新建 / 编辑 / 删除（平台专用操作）；产品（`product:product:read`）→ 新建 / 编辑 / 删除 / 发布 / 撤销发布 / 复制 / 重置密钥 / 查看密钥，物模型（`product:thingModel:read`，产品详情内的页签）→ 编辑 / 发布 / 回溯 / 导入，Topic 类（`product:topicClass:read`，产品详情内的页签）→ 新建 / 编辑 / 删除，解析脚本（`product:script:read`，产品详情内的页签）→ 编辑（`product:script:update`）/ 调试运行（`product:script:run`）/ 发布（`product:script:publish`）/ 回溯（`product:script:revert`）（product 设计第 9.4 节） | 只有品类的写操作 |
| 设备管理 `device` | 设备（`device:device:read`）→ 新建（含批量创建）/ 编辑 / 删除 / 启用 / 禁用 / 重置密钥 / 查看密钥（含批量查看）/ 在线调试（`device:device:debug`）；接入会话（`connector:deviceSession:read`，设备详情内的页签）→ 断开连接（`connector:deviceSession:disconnect`）；分组（`device:deviceGroup:read`）→ 新建 / 编辑 / 删除 / 添加设备 / 移除设备；导入任务（`device:deviceImportTask:read`）→ 新建 / 取消；导出任务（`device:deviceExportTask:read`）→ 新建 / 取消；任务结果文件的下载随页面权限，不设操作节点（device 设计第 9.5 节）；指令记录（`command:command:read`，设备详情内的页签；没有设备条件的全局列表只对数据范围为全部数据的主体可用）→ 设置属性（`command:property:set`）/ 读取属性（`command:property:fetch`）/ 调用服务（`command:service:invoke`）/ 发送自定义报文（`command:message:send`）/ 取消（`command:command:cancel`）；广播（`command:broadcast:read`）→ 发起广播（`command:broadcast:create`） | 否 |
| 证书管理 `pki` | 设备证书（`pki:deviceCertificate:read`）→ 签发 / 代生成 / 吊销。代生成只允许本租户用户（pki 设计 §8） | 否 |
| 数据查询 `data` | 设备数据（`data:property:read`，设备详情内的页签）；事件记录（`data:eventLog:read`）；上下线记录（`data:statusLog:read`）；报文日志（`data:messageLog:read`）；连接日志（`data:connectionLog:read`）；消息追踪（`data:messageTrace:read`） | 否 |
| 平台运维 `platform-ops` | 死信（`data:dlqMessage:read`）→ 重放 / 丢弃；批量重放任务（`data:dlqReplayTask:read`）→ 新建 / 取消 | 是 |

平台专用节点只在请求的租户是平台租户时返回。控制台以平台租户加载菜单，进入脚本熔断页签后只在调用熔断接口时携带 `X-Tenant-Id`（附录 B.3）。

各服务的内部权限码不上菜单。角色模板随 pki 接入递增到 `catalog_version` 4，随解析脚本的权限递增到 5（0117）、随在线调试的菜单操作递增到 6（0118），P2 数据面目录统一升级到 7（0148），P3 升级到 8（0244），P4 的各专题统一升级到 9（0285）。P3 只扩展 `tenant_admin`，包含数据降采样与导出、规则、订阅、告警和通知的租户操作。目录同步只更新内置角色。既有自定义管理角色若缺少新增权限，不能再授予相应模板，须逐项复核后再授权。目录一致性由单测保证：对账测试扫描的 proto 包（`iot.iam.v1`、`iot.product.v1`、`iot.device.v1`、`iot.pki.v1`，P2 追加 `iot.connector.v1`、`iot.processor.v1`、`iot.command.v1`、`iot.data.v1`、`iot.scheduler.v1`、`iot.script.v1`，P3 追加 `iot.rule.v1`、`iot.alarm.v1`、`iot.notify.v1`，P4 追加 `iot.ota.v1`，新服务接入时追加）中每个非内部方法的权限码都必须出现在某个页面或操作节点上，目录中的每个权限码都必须对应公开 RPC 或已登记的独立业务授权。后者为 `alarm:security:read`、`alarm:alarm:export`、`notify:route:use`、`rule:sink:use`、`rule:subscription:use`、`ota:package:deploy`。菜单根隐式权限为 `iam:menu:read`（`MenuService` 本身，控制台加载菜单树所需，作为根节点的隐式权限，所有控制台角色模板都包含它），在对账测试中显式列出并注明理由。

P2 新增的内部权限码按 Q9 以单独的小提交登记到权限目录并递增 `catalog_version`：`scheduler:timer:schedule`、`scheduler:timer:cancel`、`script:rawData:decode`、`script:rawData:encode`、`script:payload:transform`、`script:draftScript:run`、`product:productScript:resolve`（`docs/design/data-plane.md` §8、§11.4）。它们是内部权限码，不上菜单、不进角色模板；对账测试扫描的 proto 包随之追加 `iot.scheduler.v1`、`iot.script.v1`。

套餐目录（`plans.yaml`）定义三个对外套餐。`basic` 默认存储档位为 `d30`，不开通附加功能。`standard` 为 `d90`，开通 `open_api`。`enterprise` 为 `d365`，开通 `open_api`、`oidc` 和 `ldap`。平台租户使用内部套餐 `platform`，不能创建应用。租户可按 `feature_overrides` 覆盖套餐默认值。P4 移除 `totp`、`user_import` 与 `log_export`，忽略租户覆盖中残留的旧编码，见 [P4 IAM 设计](p4-iam.md) §8.2。套餐配额见[配额与计量](p4-quota.md)第 5.4 节。

### 9.6 错误原因

`api/proto/iot/iam/v1/errors.proto` 的 `IamErrorReason`（默认类别 `FAILED_PRECONDITION`），完整说明见生成的 `docs/api/error-codes.md`：

| reason | code | 场景 |
|---|---|---|
| `TENANT_NOT_FOUND` | NOT_FOUND | 租户不存在或不可见 |
| `TENANT_CODE_DUPLICATED` | ALREADY_EXISTS | 租户编码已占用 |
| `TENANT_DISABLED` | FAILED_PRECONDITION | 租户停用（只在凭据正确后返回） |
| `PLATFORM_TENANT_PROTECTED` | FAILED_PRECONDITION | 平台租户不能停用 / 改套餐 |
| `PLAN_NOT_FOUND` | NOT_FOUND | 套餐不存在 |
| `FEATURE_NOT_ENABLED` | FAILED_PRECONDITION | 租户未开通功能 |
| `SECURITY_POLICY_INVALID` | INVALID_ARGUMENT | 安全策略超出平台边界 |
| `USER_NOT_FOUND` | NOT_FOUND | 用户不存在或不可见（BOLA） |
| `USERNAME_DUPLICATED` | ALREADY_EXISTS | 登录名重复 |
| `USER_DISABLED` | FAILED_PRECONDITION | 用户禁用（只在凭据正确后返回） |
| `USER_PROTECTED` | FAILED_PRECONDITION | 禁用 / 删除自己、最后一个系统管理员、平台超级管理员 |
| `LOGIN_FAILED` | UNAUTHENTICATED | 租户 / 登录名 / 口令错误（不区分） |
| `ACCOUNT_LOCKED` | FAILED_PRECONDITION | 连续失败被锁定（自动到期；只由口令校验前的 Valkey 锁标记产生，库内锁定期间一律返回 `LOGIN_FAILED`） |
| `CAPTCHA_REQUIRED` | FAILED_PRECONDITION | 需要验证码 |
| `CAPTCHA_INVALID` | INVALID_ARGUMENT | 验证码错误 / 过期 / 已用 |
| `PASSWORD_POLICY_VIOLATED` | INVALID_ARGUMENT | 新口令不合规；含 `iam bootstrap` 的生产部署口令检查未通过（`rule=deployment_secret`） |
| `PASSWORD_EXPIRED` | FAILED_PRECONDITION | 须先改密 |
| `PASSWORD_MISMATCH` | INVALID_ARGUMENT | 原口令错误 |
| `LOGIN_IP_DENIED` | PERMISSION_DENIED | 登录 IP 不在白名单 |
| `REFRESH_TOKEN_INVALID` | UNAUTHENTICATED | refresh token 无效 / 过期 / 会话结束 |
| `REFRESH_TOKEN_REUSED` | UNAUTHENTICATED | 重放，会话族已吊销 |
| `USER_SESSION_NOT_FOUND` | NOT_FOUND | 会话不存在或不可见 |
| `DEPARTMENT_NOT_FOUND` | NOT_FOUND | 部门不存在或不可见 |
| `DEPARTMENT_NAME_DUPLICATED` | ALREADY_EXISTS | 同级重名 |
| `DEPARTMENT_NOT_EMPTY` | FAILED_PRECONDITION | 有下级或成员 |
| `DEPARTMENT_TREE_INVALID` | FAILED_PRECONDITION | 成环、超深、超量 |
| `ROLE_NOT_FOUND` | NOT_FOUND | 角色不存在或不可见 |
| `ROLE_CODE_DUPLICATED` | ALREADY_EXISTS | 角色编码重复 |
| `ROLE_IN_USE` | FAILED_PRECONDITION | 角色仍被绑定 |
| `ROLE_BUILTIN_IMMUTABLE` | FAILED_PRECONDITION | 内置角色不可改删 |
| `PERMISSION_PATTERN_INVALID` | INVALID_ARGUMENT | 权限模式格式错误 |
| `PERMISSION_NOT_GRANTABLE` | PERMISSION_DENIED | 越权授予（权限或数据范围超出调用方）、平台专用权限、目标用户或应用不可管理（metadata `check`） |
| `APP_NOT_FOUND` | NOT_FOUND | 应用不存在或不可见 |
| `APP_NAME_DUPLICATED` | ALREADY_EXISTS | 应用重名 |
| `APP_DISABLED` | FAILED_PRECONDITION | 应用已禁用 |
| `ACCESS_KEY_NOT_FOUND` | NOT_FOUND | AK 不存在 / 过期 / 禁用 |
| `ACCESS_KEY_LIMIT_EXCEEDED` | FAILED_PRECONDITION | 有效密钥已达 2 个 |

公共原因复用：etag 冲突 `CONFLICT`、限流 `RATE_LIMITED`（metadata `retry_after_ms`）、字段校验 `INVALID_ARGUMENT`（`field.*`）、`DeleteApp` 非强制删除仍有密钥 `PRECONDITION_FAILED`。biz 在 `internal/biz/errors.go` 用同名 reason 声明哨兵（biz 不引用生成代码），`internal/service/errors_test.go` 遍历 `IamErrorReason_name` 做一致性校验，并向 `errorx.Catalog` 注册中英文模板。

**兼容性**：iam 为首次发布，无 `buf breaking` 基线；`annotations.proto` 只新增扩展与枚举，`buf breaking` 通过。

## 10. 事件

**生产**（全部经 outbox，与业务数据同事务；`ce-source=/iot/iam`；`Nats-Msg-Id` = outbox 记录 ID）

| Stream | Subject | `ce-type` | 消息体 | `ce-tenant` | 主要消费者 |
|---|---|---|---|---|---|
| `DOMAIN` | `dom.iam.security.sampled` | `iot.iam.security.sampled.v1` | `DomainEvent` + `iot.event.v1.SecuritySample` | 已确认的登录租户 | rule 的 `rule-security`，按对象与分钟窗口去重 |
| `DOMAIN` | `dom.iam.tenant.created` | `iot.iam.tenant.created.v1` | `DomainEvent` + `TenantCreatedPayload` | 新租户 | data（P2，`data-dom-tenant`）、apigw（durable `apigw-dom-tenant`，代租户校验目标租户存在） |
| `DOMAIN` | `dom.iam.tenant.updated` | `iot.iam.tenant.updated.v1` | `DomainEvent` + `TenantUpdatedPayload` | 该租户 | data（P2）；apigw 不订阅（`open_api` 关闭已由租户级 `app.changed` 覆盖） |
| `DOMAIN` | `dom.iam.tenant.disabled` | `iot.iam.tenant.disabled.v1` | `DomainEvent` + `TenantStateChangedPayload` | 该租户 | apigw（durable `apigw-dom-tenant`）、connector（P2）、**push 每个副本 core 订阅**（P2，MQ-19 第六项受控例外，ADR-0045） |
| `DOMAIN` | `dom.iam.tenant.enabled` | `iot.iam.tenant.enabled.v1` | `DomainEvent` + `TenantStateChangedPayload` | 该租户 | apigw（durable `apigw-dom-tenant`）、connector（P2） |
| `DOMAIN` | `dom.iam.permission.changed` | `iot.iam.permission.changed.v1` | `DomainEvent` + `PermissionChangedPayload`（`perm_version`、`org_tree_version`） | 该租户 | **使用 `pkg/authz` 或 `GrantLeases` 的全部服务副本 core 订阅**（含 iam，apigw 不订阅，ADR-0031） |
| `DOMAIN` | `dom.iam.token.revoked` | `iot.iam.token.revoked.v1` | `DomainEvent` + `TokenRevokedPayload` | 该租户 | apigw（`apigw-dom-token`）、**push 每个副本 core 订阅**（P2，MQ-19 第五项受控例外，ADR-0045） |
| `DOMAIN` | `dom.iam.user.created` | `iot.iam.user.created.v1` | `DomainEvent` + `UserCreatedPayload` | 该租户 | P1 无必需消费者 |
| `DOMAIN` | `dom.iam.user.deleted` | `iot.iam.user.deleted.v1` | `DomainEvent` + `UserDeletedPayload` | 该租户 | P1 无必需消费者 |
| `DOMAIN` | `dom.iam.department.deleted` | `iot.iam.department.deleted.v1` | `DomainEvent` + `DepartmentDeletedPayload` | 该租户 | P1 无必需消费者 |
| `DOMAIN` | `dom.iam.app.changed` | `iot.iam.app.changed.v1` | `DomainEvent` + `AppChangedPayload` | 该租户 | **apigw 每个副本 core 订阅**（AK 缓存失效，MQ-19 第二项受控例外） |
| `AUDIT` | `audit.iam.{entity}.{action}`（entity：`tenant`、`security_policy`、`user`、`session`、`department`、`role`、`app`、`access_key`、`catalog`、`tenant_data_key`；action 为过去式） | `iot.audit.record.created.v1` | `iot.event.v1.AuditRecord` | 被操作租户（必填，与消息体 `tenant_id` 一致；不针对租户的平台运维填平台租户） | iam（`iam-audit`） |

`DomainEvent` 公共字段：`actor` 取操作主体。幂等与顺序语义**逐事件定义**，不统一套用「丢弃不大于已处理版本的事件」——只有 `aggregate_version > 0` 的事件允许按版本去重：

| 事件 | `aggregate_type` | `aggregate_version` | 消费者的合并方式 |
|---|---|---|---|
| `tenant.created` / `updated` / `disabled` / `enabled` | `tenant` | `tenant.revision`（四类事件共用此序列） | **必须**按版本合并：订阅方保存每个租户已应用的 `aggregate_version`，只接受更大的事件（apigw 的封禁表、data 的档位路由都适用；封禁条目没有 TTL，重投的旧 `disabled` 不比较版本会无限期封禁租户）；push 只订阅 `disabled`，不保存版本：对 `change_time` 取最大值并与令牌 `iat` 比较，重投与迟到的事件不影响重新启用后的登录（ADR-0045 约定 2、4） |
| `permission.changed` | `tenant_authz` | 0 | 对 `perm_version`、`org_tree_version` 分别取最大值，天然幂等 |
| `token.revoked` | `user` | 0 | sid 取并集、`min_user_version` 取最大值，天然幂等，**不得**按版本丢弃 |
| `app.changed` | `app` | 0 | 使列出的 AK 缓存失效（`app_id` 为空时使该租户全部 AK 失效，此时 `aggregate_id` 为租户 ID，如 UpdateTenant 使 `open_api` 不再生效），天然幂等 |
| `user.created` / `user.deleted` | `user` | `iam_user.revision` | 可按版本去重 |
| `department.deleted` | `department` | `department.revision` | 可按版本去重 |

**各操作发布的 `app.changed`**（`aggregate_id` 为应用 ID）：

| 操作 | `change` | `access_key_ids` |
|---|---|---|
| UpdateApp（有实际变化） | `CHANGE_UPDATED` | 该应用全部 AK（含已过期） |
| DisableApp | `CHANGE_DISABLED` | 同上 |
| EnableApp | `CHANGE_ENABLED` | 同上 |
| DeleteApp | `CHANGE_DELETED` | 被删除的密钥的 AK |
| DeleteAccessKey | `CHANGE_ACCESS_KEY_DELETED` | 被删除的 AK |
| RotateAccessKey（旧密钥过期时间缩短） | `CHANGE_ACCESS_KEY_ROTATED` | 旧 AK |
| 负责人禁用 / 删除、负责人调部门 | `CHANGE_DISABLED` / `CHANGE_UPDATED` | 该应用全部 AK |

应用级变化即使没有任何密钥也发布（消费者忽略空列表）。CreateApp、CreateAccessKey 与过期清理不发布：新密钥不可能在 apigw 的正缓存中，过期密钥已因 `expire_time` 不再命中（apigw 缓存不越过 `expire_time`）。

**对账**：DOMAIN 只保留 7 天，事件只用于增量。订阅方（P1 的 apigw 封禁表、P2 的 data 档位路由）必须能在启动时、本地状态丢失时与遇到未知租户时回源全量对账：T3 在 `InternalService` 兼容性新增只返回路由与封禁字段的租户列表方法 `ListTenantStates`（第 9.2 节；原遗留 N-9 前移到 P1），其 `aggregate_version` 与 `tenant.*` 事件同源（`tenant.revision`），调用方按 `(租户, aggregate_version)` 取较大者合并列表与事件。

**消费**

| Stream | Subject 过滤 | 消费者 | 有无副作用 | 幂等方式 | MaxDeliver / DLQ |
|---|---|---|---|---|---|
| `AUDIT` | `audit.>` | durable `iam-audit`（已登记） | 有（写 PG，只追加） | 校验消息体 `id` 等于 `ce-id`（MQ-33）后以它为主键：`INSERT … ON CONFLICT (id, created_at) DO NOTHING`，`created_at` 取消息中的发生时间；属于 MQ-32 幂等手段表的「只追加写入」一行（本次登记），不使用 inbox（MQ-34 的 inbox 用于「副作用 + 去重标记」分离的场景，这里写入本身即去重标记） | 5 次后进入 `dlq.iam.iam-audit` |
| core 订阅 | `dom.iam.permission.changed` | 每副本一个无队列组订阅（ADR-0026，`pkg/iamclient` 订阅器） | 只影响进程内缓存和授权租约 | `ObserveVersionBounded` 只增，无基准或跳变超过上限只清缓存。所有原因均使租约及在途复核失效 | 不适用（至多一次，重连与 slow consumer 时 Purge，缓存与租约到期兜底） |

`iam-audit` 参数：AckWait 30s、整批处理超时 15s（配置校验要求不超过 AckWait 的 80%，与 MQ-48 和 `pkg/mq` 一致）、BatchSize 64、每批至多 BatchSize 条、凑批至多 100ms、并发 4 批、MaxAckPending ≥ 实例数 ×（BatchSize + 并发批数 × 每批条数）= 3 ×（64 + 4 × 64）= 960（MQ-53），取 1024。

**顺序与时间语义**：审计按 `occur_time` 入分区，不依赖顺序（`occur_time` 须在接收时间前 30 天到后 5 分钟之内，下限覆盖 DLQ 14 天重放窗口）；权限事件按两个版本分别单调判定；令牌吊销按 sid 集合与 `uv` 下限判定，不比较时间，重复与乱序都安全。

**iam-audit 的校验**（ADR-0028）：`id` 必须等于 `ce-id`；`source` 必须等于 subject 第 2 段；`tenant_id` 必填且等于 `ce-tenant`（以消息体为准）；`actor_tenant_id` 只能为空、等于 `tenant_id` 或等于平台租户 ID；`occur_time` 越界、解码失败、必填字段缺失一律 `mq.Permanent` 进 DLQ 并告警（完整校验项与错误分类见第 6.7 节）。`actor_tenant_id` 为平台租户且 `tenant_id` 不是平台租户时，在平台租户另写一份副本（第 6.7 节）。发布侧由 NATS 授权保证只有 `{svc}` 能发布 `audit.{svc}.>`、只有 iam 能发布 `dom.iam.>`；**唯一例外**是 data-api 的 DLQ 重放（MQ-59 / MQ-60，只发布到原 subject，`ce-id` 与消息体保持原样，带 `Iot-Replay` 头，每次重放写审计）：它让 data-api 成为可发布 `dom.>` / `audit.>` 的受信组件，但授权中显式拒绝 `dom.iam.permission.changed` 与 `dom.iam.app.changed`（core 广播没有 durable 消费者、不会进 DLQ，无需重放）；重放的消息照常经过上述校验，data-api 被攻破的影响（伪造审计、伪造吊销或租户状态事件）登记为剩余风险（messaging-nats.md 第 13 节）。

## 11. 配置

`services/iam/conf.Config`（内嵌 `app.Config`；环境变量前缀 `IOT_IAM_`，层级用 `__`；密钥经 `*_FILE` 注入）：

| 键 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `app` | `app.Config` | `name=iam` | 进程级配置 |
| `grpc` / `http` | `grpcx.ServerConfig` / `httpx.ServerConfig` | `:9000` / `:8080` | HTTP 端口只提供 JWKS |
| `db` | `db.Config` | `iam_app` | 运行时连接（经 PgBouncer）；`password` 为 secret |
| `db_dek` | `db.Config` | 账号 `iam_app`，`max_conns=4` | DEKStore 专用连接池，独立于业务事务（第 8.3 节） |
| `db_platform` | `db.Config` | 未配置即不启用 | `iam_platform`，`allow_platform=true`；只供 `iam dek rewrap` |
| `migrate` | `db.Config` + `app_role` / `platform_role` | `iam_migrator`、`iam_app`、`iam_platform` | 迁移直连主库；partman 也用此账号 |
| `cache` | `cache.Config` | 用户 `iam`；`read_timeout` / `write_timeout` 250ms | `password` 生产必填；读写超时与认证路径单次 Valkey 调用的 250ms 上限一致（第 8.5 节） |
| `nats` / `outbox` / `leader` | `mq.Config` / `outbox.RelayConfig` / `leader.Config` | pkg 默认 | — |
| `kms` / `envelope` | `crypto.KMSConfig` / `crypto.EnvelopeConfig` | `local` / pkg 默认 | `Validate` 中显式调用 `kms.Validate(prod)` |
| `password.hash` | `crypto.PasswordParams` | m=19456 KiB、t=2、p=1 | 不得低于 pkg 下限 |
| `password.max_concurrency` | int | `2 × GOMAXPROCS` | argon2id 并发上限（内存 = 并发 × m） |
| `jwt.active` / `jwt.keys` | string / `map[string]{private_key, public_key}`（键为 kid） | — | 用户访问令牌密钥集；**用 map 而非切片**（切片元素无法经环境变量注入）；kid 须为小写字母数字（环境变量键整体转小写，大写 kid 经环境变量注入后与 YAML 中的条目对不上），`jwt.active` 与之一致；`private_key` 为 PKCS#8 PEM、secret，iam 校验 active 私钥必填；只验签的旧密钥可只配 `public_key`（PKIX PEM） |
| `user_token` | `authn.UserTokenConfig` | 15m、leeway 30s | `ttl` 不得超过 apigw 的 `user_token.ttl`（apigw 拒绝 `exp − iat` 超过自身 `ttl` 的令牌，吊销条目 TTL 与纪元窗口据此成立）；降低 TTL 先改 iam 再改 apigw，提高 TTL 先改 apigw（同时提高其 `revocation.entry_ttl`）再改 iam（apigw 设计第 17 节） |
| `principal_token` | `authn.PrincipalTokenConfig` + `keys`（map：kid（小写）→ `{public_key, principal_types, service}`，**只含公钥**，配置校验拒绝私钥） | 60s；`audience = iot-internal-iam`（配置校验强制为该值） | 校验 apigw / 服务签发的内部令牌；kid 策略：每个 kid 登记允许的主体类型集合与服务名，P1 为 apigw（USER / APP / SERVICE(apigw)）与各业务服务（只允许 `sub` 等于 `service` 的 SERVICE 主体）（ADR-0027，P-A1）；P2 增加 `connectordev1`、`commanddev1`、`pushdev1`（开发环境 kid，只允许 SERVICE 主体） |
| `internal.callers` | `map[string][]string`（服务名 → 允许的权限码） | `apigw: [iam:accessKey:resolve, iam:tenantState:read]`；`product: [iam:rolePermission:resolve]`（不受数据范围约束）；`device` / `pki`: `[iam:rolePermission:resolve, iam:department:expand]`（受部门数据范围约束，需要展开部门）；`data: [iam:tenantState:read, iam:rolePermission:resolve, iam:grant:batchCheck]`；`connector: [iam:tenantState:read, iam:rolePermission:resolve]`；command、rule、alarm 共用 `[iam:rolePermission:resolve, iam:grant:batchCheck]`，notify 在此基础上增加 `iam:notificationRecipient:resolve`，push 使用 `[iam:rolePermission:resolve]` | 服务主体的调用方白名单（第 9.2 节）；权限码只能是内部方法的权限码，`iam:accessKey:resolve` 只能出现在 `apigw` 下。配置校验同时限制授权复核和收件人解析的调用方 |
| `refresh.active` / `refresh.keys` | string / `map[string]{key}`（键为 kid，小写） | — | refresh MAC 密钥，`secret:"min=32"`，支持多版本轮换 |
| `refresh.reuse_grace` | duration | 5s（0～30s） | 并发刷新宽限 |
| `captcha.key` | string | — | `secret:"min=32"`；验证码答案 HMAC |
| `pii.hmac_key` | string | — | `secret:"min=32"`；只用于邮箱 / 手机号盲索引 |
| `login.key_hash_key` | string | — | `secret:"min=32"`；只用于 Valkey 键中登录名、IP、未知租户编码的哈希（一钥一用，第 8.5 节） |
| `pagination.key` / `pagination.previous_key` | string | — | `secret:"min=32"`；page token 签名 |
| `login.default_tenant_code` | string | 空 | 私有化单租户部署时可省略租户编码 |
| `login.ip_limit` / `login.user_limit` | `ratelimit.Limit` | 每 IP 30/分钟；每登录名 10/分钟 | iam 内部限流 |
| `login.untrusted_limit` | `ratelimit.Limit` | 每对端地址 5/分钟 | 未携带 apigw 有效令牌的匿名请求（「未知来源」）的限额 |
| `login.degraded_divisor` | int | 5 | Valkey 不可用时进程内限额 = 正常限额 ÷ 该值 |
| `login.degraded_counter_size` | int | 100000 | Valkey 不可用时进程内失败计数的 LRU 上限（第 6.1 节） |
| `platform.require_login_allowlist` | bool | 生产 true | 平台租户未配置登录 IP 白名单时拒绝平台租户登录（MFA 补偿控制） |
| `broadcast.max_version_jump` | int | 1000 | 权限广播单次版本跳变上限，超出只清缓存（`pkg/iamclient` 订阅器参数） |
| `policy_bounds` / `policy_bounds.platform` | 结构 | 见 `SecurityPolicy` 注释 | 平台对租户安全策略的上下界与默认值；`platform` 为平台租户更严的边界（MFA 补偿控制，第 14 节）；`allow_tenant_login_policy_override`（默认 true，需隐藏租户编码的私有化部署可设 false，第 6.1 节） |
| `audit.retention` / `login_log.retention` | duration | 365d / 180d | 下限 180d |
| `audit.consumer` | `mq.ConsumerSpec` 子集 | 见第 10 节 | — |
| `audit.max_future_skew` / `audit.max_age` | duration | 5m / 30d（下限 15d，覆盖 DLQ 14 天重放窗口） | `occur_time` 相对接收时间的允许范围，超出进 DLQ |
| `session.cleanup_interval` / `session.retention_after_end` | duration | 10m / 30d | 会话清理 |
| `features.tenant_purge` | `bool` | false | 租户注销与到期清除的部署开关，见 [P4 共享契约](p4-contracts.md) §10 |

验证码限额（每 IP 20 / 分钟）、刷新限额（每会话 10 / 分钟）、`sessions_not_before` 比较的 5 秒余量与认证路径 Valkey 调用的 250ms 上限为协议常量，不设配置键；IP 维度的验证码阈值沿用租户策略的 `failure_threshold`。

生产检查：`conf.CheckSecrets` 覆盖全部 secret 字段；开发用 JWT 私钥、本地 KEK、开发 refresh / captcha / pii / key_hash 密钥与各开发内部令牌私钥的 SHA-256 指纹登记到 `SecretPolicy.DenySHA256`（L-16）；`staging` 环境同样执行 `CheckSecrets`。本地示例 `configs/iam.yaml`（不含口令）。

## 12. 容量评估

DOMAIN、AUDIT、DLQ 的 MaxBytes、流量假设和维护窗口见[共享的 JetStream 容量评估](jetstream.md#1-单副本容量评估)。

| 维度 | 估算值 | 依据 / 假设 | 压测实测 |
|---|---|---|---|
| 租户 / 用户 | 1000 租户、10 万用户（上限 100 万） | 设计基线 | — |
| 登录 QPS | 峰值 50/s | 早高峰 10% 用户在 10 分钟内登录 | 待 P5 |
| 刷新 QPS | 约 60/s | 5 万并发会话 ÷ 15 分钟 | — |
| 内部 RPC | `ResolveRolePermissions` < 100/s；`ResolveAccessKey` < 200/s | authz 5 分钟缓存、apigw 60 秒缓存 | — |
| argon2id CPU | 每次约 30～50ms·核 | m=19MiB、t=2 | 登录峰值约 2.5 核；每副本并发上限 8（内存约 152 MiB） |
| 审计写入 | 平均 5/s、峰值 200/s；P2 起另加 command 日均约 10/s；P3 起规则与通知另加 120/s，M1 稳态合计 135/s | 全平台变更操作；command 每次下发写一条（command 设计第 12 节）；P3 的估算与 365 天存储见 [P3 运维](p3-operations.md) §5.4 | 1000/s 持续 5 分钟，待处理最多 559 条，结束时清空，没有死信；`AUDIT` 流占用低于上限的 0.1% |
| 审计存储 | 约 0.65 GB/天，365 天约 240 GB；计入 command 后约 1.9 GB/天，365 天约 710 GB（含索引约 2 倍） | 平均 1.5 KB/条；command 审计的长期策略见 command 设计第 20 节 Q1 | 每条 1.33 KB（含索引），平均 15/s 时 1.72 GB/天、365 天 629 GB |
| 登录日志存储 | 约 0.2 GB/天，180 天约 36 GB | 每天 50 万条 × 0.4 KB | — |
| PG 连接 | 3 副本 × (app 20 + DEK 专用 4 + migrator 2) ≈ 78，经 PgBouncer | PG-68 | — |
| Valkey 内存 | < 50 MB | 验证码、计数、限流键均带短 TTL | — |
| 实例 | 3 副本 × 2 核 / 1 GiB | 登录与审计消费为主要负载 | — |

**瓶颈与扩展**：首个瓶颈是 argon2id 的 CPU 与内存，靠副本数与并发上限水平扩展；审计写入靠消费者并发与批量；审计查询依赖分区裁剪（时间范围必填）与 `(tenant_id, created_at, id)` 索引。

## 13. 可靠性

**失败模式与降级**

| 故障场景 | 影响 | 检测 | 处置与降级 |
|---|---|---|---|
| PostgreSQL 不可用 | 登录、管理接口、内部 RPC 失败；已签发令牌在 apigw 继续有效（≤ 15 分钟） | `/readyz`、`iot_db_pool_*`、gRPC 5xx | 返回 `UNAVAILABLE`；各服务 authz 缓存（5 分钟）与 apigw AK 缓存（60 秒）吸收短时故障 |
| NATS 不可用 | outbox 积压，吊销与权限广播延迟；审计落库延迟 | outbox lag 告警、`iot_mq_*` | 业务写入不受影响（outbox 已提交）；恢复后补发；relay 退避重试 |
| Valkey 不可用（含单次调用超过 250ms，第 8.5 节） | 验证码、锁标记、Valkey 失败计数与分布式限流失效 | `/readyz`（非关键，只告警）、`iot_cache_*`、`iot_iam_valkey_fallbacks_total` | 进程内限额降为正常的 1/5；失败计数改用对称的进程内计数；库内 `locked_until` 照常写入，锁定期内不论口令对错一律 `LOGIN_FAILED`（无口令预言机，不 fail open）；需要验证码的登录与平台租户登录 fail closed（`UNAVAILABLE`）；故障注入测试覆盖 |
| NATS 断线重连 / slow consumer | 断线期间的 `permission.changed` 丢失 | `iot_mq_connection_events_total` | 订阅器在重连与 slow consumer 时 `Authorizer.Purge()` 并清空展开缓存（`pkg/mq` 新增钩子，P-A1）；集成测试：断开重连后旧令牌重新被判为陈旧 |
| KMS 不可用 | 无法解密 SK / PII（DEK 未缓存时） | Envelope 错误率 | 已解密的 DEK 缓存 5 分钟；超时返回 `UNAVAILABLE`；apigw AK 缓存吸收 |
| 审计消息格式错误 / 分区缺失 / 操作者租户非法 | 单条审计进入 DLQ | `IotIamAuditDLQ` | runbook：修复后经 data-api 从 DLQ 重放（`occur_time` 下限 30 天覆盖 DLQ 14 天保留期）；操作者租户非法按安全事件处置，不重放 |
| 实例被杀 / 滚动升级 | 在途请求 | — | `pkg/app` 摘流 → 等在途 → drain；outbox 与 partman 的 leader 由其他副本接管 |

**超时与重试**

| 调用 | 超时 | 重试 | 幂等保障 |
|---|---|---|---|
| 北向请求（经 apigw） | 5s | 不重试 | `Idempotency-Key`（apigw 统一去重，Q6）、etag |
| 内部 RPC | 1s | 调用方仅对 `UNAVAILABLE` 重试（grpcx 默认 3 次） | 只读 |
| KMS | 5s | Transit 客户端重试 | 只读 |
| 审计消费 | AckWait 30s | 退避 Nak，5 次后 DLQ | 主键冲突忽略 |

**提交点**：登录在会话事务提交后才返回令牌；变更类操作在业务 + outbox 事务提交后返回；审计在 `INSERT … ON CONFLICT DO NOTHING` 提交后 ack。

**一致性**：吊销、权限变更、租户事件均经 outbox 最终一致（目标 P99 < 5 秒）；创建租户为单事务，整体成功或整体回滚（第 6.6 节）。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 认证 | 北向：apigw 校验用户 JWT（iam 的 JWKS）与 AK/SK；iam 只接受内部主体令牌（`x-iot-principal`，kid 与主体类型 / 服务名绑定），登录类方法匿名（apigw 仍附带自己的服务令牌，用于判定客户端信息是否可信） |
| 授权 | 每个 RPC 显式声明主体类型；权限码由 grpcx 拦截器 + 本地 RoleProvider 校验，服务主体按调用方白名单；`TenantService` 另校验调用方为平台租户的用户；授权管理有可授予性（权限 + 数据范围）与目标可管理性检查（第 9.4 节） |
| 多租户 | 租户只来自主体（或登录编码、令牌、AK 中的路由信息）；代租户由 apigw 改写主体 `tid` 并记录 `htid`，iam 不读 `x-tenant-id`；全部租户表 RLS；本地缓存键含租户 |
| BOLA | 用户、部门、会话、角色、应用、访问密钥按 ID 访问时校验租户与数据范围，不可见统一 `*_NOT_FOUND` |
| 敏感字段 | `password_hash`（argon2id）；`secret_cipher`（AK secret）、`email_cipher` / `phone_cipher`（PII）经 `pkg/crypto` 信封加密，AAD 绑定 `{tenant_id, 表名, 列名, 行 ID}`；refresh token 不落库（只存盐与代数）；验证码答案只存 HMAC；proto 中敏感字段标 `(iot.common.v1.sensitivity)`，审计与日志据此脱敏 |
| 出站请求 | P1 无（KMS Transit 经 `pkg/crypto` 的受控客户端，地址来自配置）；P4 的 OIDC / LDAP 由独立的 `iam-egress` 单元经 `pkg/egress` 访问，iam 主单元不连接租户给出的地址（SEC-71，[ADR-0063](../adr/0063-mfa-and-external-identity.md)） |
| 审计 | 全部变更类方法同事务写审计；跨租户操作记 `actor_tenant_id`（取 `htid`），平台人员的跨租户操作在平台租户另存一份副本（`origin_tenant_id` 标明被操作租户）；iam-audit 校验 ID、来源、租户、操作者租户与时间；审计表只追加，审计管理员只读 |

**口令与哈希**

- argon2id：默认 m=19456 KiB、t=2、p=1、盐 16 字节、输出 32 字节（`crypto.DefaultPasswordParams`，SEC-33 下限），P5 压测后按「单次 ≤ 100ms」上调；登录成功时 `NeedsRehash` 为真则重新哈希写回。
- 口令长度 8～128 字符（protovalidate 上限 128，防止超长输入耗尽 CPU）；口令策略在 biz 校验：平台默认最小长度 12（ASVS 2.1.1）；总是拒绝内嵌常见弱口令表（top 10 万，随目录发布，来源与许可证在 T2 登记，ASVS 2.1.7）；不得与最近 `history_count`（默认 5）次相同（等保）；改密与重置时逐个比对历史哈希（≤ 24 次 argon2id，受并发信号量约束）。
- 取舍：平台目标是等保三级，默认保留「字符类别 ≥ 3」与「90 天过期」；ASVS 2.1.9 / 2.1.10 不建议这两项，非等保租户可把 `min_character_classes` 设为 1、`max_age` 设为 0。
- 并发上限：argon2id 计算经信号量（`password.max_concurrency`），排队超过 2 秒返回 `UNAVAILABLE`，防内存耗尽。

**用户枚举与定时攻击**

- 登录：租户编码不存在、登录名不存在、口令错误都返回 `LOGIN_FAILED`，且都执行一次 argon2id（不存在时对启动时生成的固定假哈希校验），响应时间一致。
- 锁定、验证码、限流以「租户键 + HMAC(登录名)」与 IP 为键，不依赖账号或租户是否存在（租户编码不存在时租户键为编码的 HMAC）；口令校验之前的锁定判定只看对称的 Valkey 锁标记；库内锁定期内不论口令对错都返回与口令错误相同的 `LOGIN_FAILED`，不构成口令预言机，且照常递增 Valkey（降级时进程内）与 IP 维度的失败计数，锁标记丢失或 Valkey 降级时验证码与锁标记的出现时机仍与不存在的登录名相同。锁标记命中时不读库（存在与不存在都是零次查询）；未知租户同样执行一次只读快照（两条查询），查询条数与存在时一致；rehash 只在全部判定通过后执行。
- 失败登录在存在 / 不存在的租户下都写一条登录日志（后者写平台租户），DB 写入量对齐。
- 状态类错误（租户停用、用户禁用、IP 白名单、口令过期）只在口令正确后返回。
- refresh、AK：MAC / SK 比较用常量时间（`crypto.Equal`）；AK 不存在与 SK 错误在 apigw 统一为 `SIGNATURE_INVALID`。
- `CreateUser` 的 `USERNAME_DUPLICATED` 只对有 `iam:user:create` 的管理员可见，不构成枚举面。

**密钥与轮换**

| 密钥 | 持有 | 轮换方式 |
|---|---|---|
| 用户访问令牌签名密钥（Ed25519） | 仅 iam | `iotctl jwt keypair` 按新的小写 kid 生成待用密钥 → 配置为验签公钥并发布到 JWKS → 切换 `jwt.active` → 15 分钟后移除旧密钥 |
| 内部主体令牌密钥 | 每个签发方各一把（apigw；product、device、pki 等需要服务身份的服务）；iam 与 iotctl 不持有。P4 起 iam 持有一把仅供调用 `iam-egress` 的密钥（[ADR-0063](../adr/0063-mfa-and-external-identity.md)） | 同上，宽限 60 秒；新 kid 先连同「主体类型 / 服务名」策略发布到全部服务，再切换签发方（ADR-0027） |
| refresh MAC 密钥 | 仅 iam | `refresh.keys` 多版本，令牌带 kid；新令牌用 active，旧 kid 保留到会话绝对超时（最长 30 天） |
| captcha / pii / key_hash / pagination 密钥 | 仅 iam，各自独立 | pagination 支持 `previous_key`；pii 密钥轮换后执行 `iam pii reindex` 重建盲索引（P4）；key_hash 轮换只使 Valkey 中的短期计数失效 |
| KEK / DEK | KMS / iam 库 | `iotctl kek rotate` → `iam dek rewrap`（平台任务）。P4 为其余持有长期密文的服务补齐 `dek rewrap`，全部完成后停用旧 KEK；更换 DEK 时另执行各服务的 `dek reencrypt`（L-25），见 [P4 IAM 设计](p4-iam.md) §5.12 |

**STRIDE 威胁分析**

| 类别 | 威胁场景 | 对策 |
|---|---|---|
| S 伪装 | 撞库 / 暴力破解（含 Valkey 故障、锁标记丢失期间的口令预言机）；伪造访问令牌；伪造内部主体令牌（业务服务被攻破后冒充用户 / 平台管理员）；被攻破的服务重放 grpcx 透传给它的用户 / `padm` 令牌调用 iam；伪造 refresh token；伪造 `X-Forwarded-For` 或集群内直连 iam 伪造 `x-iot-client-ip` 绕过登录白名单 | 双维度限流 + 锁定 + 验证码 + 库内兜底计数，库内锁定期内响应与口令错误一致；EdDSA 签名与 kid、JWKS；内部令牌每签发方独立 kid 且绑定主体类型 / 服务名，60 秒寿命，iam 专用受众 `iot-internal-iam`（ADR-0027）；refresh MAC（定长输入）+ 服务端代数；apigw 按可信代理自右向左还原 IP，iam 只信任 apigw 令牌伴随的客户端信息，不可信来源不参与白名单判定 |
| T 篡改 | 篡改令牌声明；伪造或篡改审计（冒充其他服务、写入他租户、借 `actor_tenant_id` 写入第三个租户、回填历史分区）；伪造 `dom.iam.*` 广播；篡改 AK 所在租户段 | 签名校验；NATS 发布授权（`audit.{svc}.>`、`dom.iam.>` 归属唯一，data-api 重放为登记的例外且不能发布 core 广播）+ iam-audit 校验 ID / source / 租户 / 操作者租户 / 时间；广播跳变上限；审计只追加（REVOKE）+ 主键幂等（表 owner 与 DBA 仍可改，见「已知缺口」）；AK 解析出的租户只用于定位，记录不匹配即 `ACCESS_KEY_NOT_FOUND` |
| R 抵赖 | 否认执行过授权变更或代租户操作 | 全部变更审计（前后值、请求 ID、追踪 ID、会话 ID、代操作租户），平台人员的跨租户操作在被操作租户与平台租户各存一份，保留 ≥ 180 天；P4 增加小时摘要与锁定清单（ADR-0065） |
| I 信息泄露 | 用户 / 租户编码枚举；SK / 口令进入日志或事件；任意服务主体经 `ResolveAccessKey` 批量换取 SK；跨租户读取；PII 暴露 | 统一错误与恒定耗时、对称的锁定与计数；`sensitivity` 注解驱动脱敏，`log.Secret`；`ResolveAccessKey` 只放行 apigw（白名单 + biz 复核 + 按调用方计数告警，拒绝告警为 `IotIamAccessKeyResolveDenied`，读取突增告警见 N-17；中长期评估 iam 侧验签或用 apigw 公钥加密下发，见 Q11）；RLS + BOLA；PII 加密存储、默认掩码返回 |
| D 拒绝服务 | argon2id 耗尽内存；验证码 / 登录洪泛；匿名恶意锁定管理员；超大列表；审计洪泛；伪造超大 perm_version 使租户令牌持续失效 | 并发信号量 + 限流（未知来源最严）；锁定自动到期（≤ 4 小时）且过验证码阈值后只计验证码正确的尝试，break-glass 解锁子命令；分页上限 500、skip ≤ 10000、日志查询强制时间范围；审计消费背压（MaxAckPending）；广播发布授权 + 跳变上限 |
| E 权限提升 | 租户管理员给自己授予平台权限、超出自身的权限或更宽的数据范围；系统管理员重置 / 禁用安全管理员或审计管理员；低权限的应用管理员为高权限应用签发或轮换密钥、放宽其白名单；AK 泄露后经应用主体管理凭据与角色；经 `ChangeExpiredPassword` 绕过登录闸门；refresh 重放劫持会话；普通租户调用平台接口 | 可授予性（权限 + 数据范围）与目标可管理性（用户与应用）；`ChangeExpiredPassword` 复用登录完整流水线；写方法只接受用户主体；平台专用权限不可授予普通租户；`TenantService` 校验平台租户；重放即吊销会话族；`platform_super_admin` 不能经任何 API 分配，只由 bootstrap 产生 |

**管理员 MFA 偏差与补偿控制（SEC-43 偏差，已登记）**

| 项 | 内容 |
|---|---|
| 偏差条目 | SEC-43「管理员账号必须启用多因素认证（等保三级要求）」 |
| 决定 | 所有者已选 Q1 方案 b（2026-11-09）：P1 不实现 TOTP，平台超级管理员、平台运营 / 审计与租户三员在 P1 只凭口令登录 |
| 理由 | 0004 §3.5.4 的 P1 清单未列 MFA；TOTP 涉及绑定 / 解绑 / 恢复码 / 重置流程与配套的安全评审，放进 P1 会推迟身份根与全部业务服务的开工；P1 环境不面向外部生产租户 |
| 截止 | **P4**（与 OIDC / LDAP 同批）；P4 之前任何生产上线评审须复核本偏差 |
| 改动记录 | 0024「与计划的偏差」与「遗留问题」 |

P1 的补偿控制（均为 P1 实现任务的验收项）：

| 控制 | 落实方式 | 任务 |
|---|---|---|
| 平台租户登录 IP 白名单强制 | 生产环境 `platform.require_login_allowlist=true`：平台租户未配置白名单时登录一律 `LOGIN_IP_DENIED`；`iam bootstrap` 在生产要求 `--platform-login-cidrs`；平台租户白名单不得含前缀长度为 0 的条目（`0.0.0.0/0`、`::/0`，`iam bootstrap` 与 `UpdateSecurityPolicy` 都校验）；客户端 IP 只按第 9.3 节的可信代理规则还原，不可信来源一律不过白名单 | T3、T4（apigw 侧 N-7） |
| 平台租户更严的锁定与会话 | 平台租户的 `LockoutPolicy` 由 `policy_bounds.platform` 收紧：`max_failures` ≤ 5、`lock_duration` ≥ 30 分钟、验证码 `ALWAYS`；`absolute_timeout` ≤ 8 小时、`idle_timeout` ≤ 30 分钟；Valkey 不可用时平台租户登录一律 `UNAVAILABLE` | T3、T4 |
| 登录与失败告警 | `padm` 登录成功写告警级审计（`audit.iam.session.created`，`actor_tenant_id` = 平台租户）与指标 `iot_iam_platform_admin_logins_total`，告警 `IotIamPlatformAdminLogin`（info，送安全值班）；平台租户的登录失败与锁定另计 `iot_iam_login_attempts_total{platform="true"}`，告警 `IotIamPlatformLoginFailures`（任一锁定即 warning） | T4、T7 |
| `padm` 操作全量审计 | 变更由 iam 审计，代租户读操作由 apigw 审计（SEC-51，ADR-0032）；代租户操作在平台租户另存副本（第 6.7 节）；平台审计管理员每周复核（runbook） | P-A2、T6、T7；apigw T2 |
| 不可经 API 扩散 | `platform_super_admin` 只由 bootstrap 产生，不能经 `AssignUserRoles` 分配；平台租户内不开放 `AppService`（应用主体不能代表平台人员） | T2、T5 |

**已知缺口**

- 审计防篡改：只追加依赖撤销应用账号的 UPDATE / DELETE / TRUNCATE，表 owner（`iam_migrator`）与 DBA 仍可静默修改，也没有篡改检测（等保三级审计保护、ASVS 7.3）。P4 按租户与小时生成摘要，清单写入启用对象锁的存储桶，见 [ADR-0065](../adr/0065-audit-integrity-and-failure-audit.md)，P1 不实现。
- `ResolveAccessKey` 仍以明文把 SK 交给 apigw（经 mTLS）；中长期方案见 Q11（已登记为已知风险）。
- 内部主体令牌：apigw 被攻破可签任意用户主体；业务服务之间可重放透传的用户令牌、服务主体在默认非严格模式下跨租户放行（iam 不受影响，见第 9.2 节「剩余风险」，N-13；已登记为已知风险，Q4）。
- 租户自定义锁定 / 验证码策略后，可经登录行为区分租户编码是否存在（第 6.1 节）；租户编码不视为机密，P1 接受。
- data-api 作为 DLQ 重放方可发布 `dom.>`、`audit.>` 与 `iot.evt.>`（EVENTS 消费者的 DLQ；拒绝 MQ-19 的四个 core 广播），被攻破时可伪造审计与吊销 / 租户状态事件，以及：`dom.product.product.deleted`（device 处理前向 product 核实，伪造事件进入 DLQ 并告警，product 设计第 6.5 节）；`dom.device.device.access_revoked`（让 connector 踢线并抬高吊销水位，不能改变设备状态与凭证；被踢设备一次绕过缓存的回源后，connector 以权威结果纠偏水位、放行并告警，ADR-0035 约定 4；connector 只踢 `device_id` 相同且 `revision` 更小的会话，不踢同名重建后的新设备）；`dom.device.device.deleted`（只作通知，不触发清理；P4 的清理请求 `purge_requested` 同样可被伪造，参与方以编排方 `ResolvePurge` 的返回为准，见[清理与注销](p4-purge.md)第 5.1 节）；设备状态事件 `iot.evt.*.status.*`（device-status 校验 subject、`ce-tenant` 与消息体的租户一致，按 epoch 合并，伪造的超大 epoch 由 `IotDeviceStatusStaleSpike` 告警暴露，device 设计第 14 节）；P2 起还可发布 `iot.up.*`、`iot.up.*.sim`、`iot.scriptretry.>` 与 `timer.>`（`processor-uplink`、`processor-script-{pool}` 与定时器消费者的 DLQ），被攻破时可伪造设备上行（包括脚本池转存的上行）与定时器到期（processor 信任信封中的设备身份）。与 messaging-nats.md 第 13 节一致；data-api 的设计须给出相应的访问控制、重放审计与 `Iot-Replay` 告警。

## 15. 监控告警

**指标**（注册到 `app.Metrics()`，标签有界，不含租户 / 用户）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_iam_grant_checks_total` | Counter | `caller`、`result` | 强复核批次的允许、拒绝和错误，未登记调用方归入 unknown |
| `iot_iam_notification_resolutions_total` | Counter | `result` | 收件人解析结果，区分拒绝、超限和故障 |
| `iot_iam_security_samples_total` | Counter | `result` | 登录安全样本入库、跳过、重复与失败次数 |
| `iot_iam_login_attempts_total` | Counter | `result`（`succeeded`、`failed`、`locked`、`captcha_required`、`captcha_invalid`、`rate_limited`、`password_expired`、`denied`、`unavailable`）、`platform`（`true` / `false`，是否平台租户） | 登录结果（`locked` 只计 Valkey 锁标记命中；库内锁定期内的尝试计入 `failed` 并另记 `iot_iam_login_db_locked_total`） |
| `iot_iam_login_db_locked_total` | Counter | — | 库内锁定期内被拒的尝试（Valkey 锁标记缺失时的兜底，持续增长说明 Valkey 锁标记丢失） |
| `iot_iam_valkey_fallbacks_total` | Counter | `component`（`rate_limit`、`login_state`） | Valkey 不可用（含单次调用超过 250ms）时限流或登录状态降级的次数；iam 不把 Valkey 计入就绪，这是观测降级的唯一信号 |
| `iot_iam_login_duration_seconds` | Histogram | `result` | 含 argon2id，带 exemplar |
| `iot_iam_password_hash_duration_seconds` | Histogram | `op`（`hash`、`verify`） | argon2id 耗时 |
| `iot_iam_password_hash_inflight` | Gauge | — | 并发中的哈希数 |
| `iot_iam_password_hash_max_concurrency` | Gauge | — | 配置的 argon2id 并发上限（`password.max_concurrency`），供 `IotIamPasswordHashSaturation` 计算并发占用率 |
| `iot_iam_tokens_issued_total` | Counter | `kind`（`access`、`refresh`） | 签发量 |
| `iot_iam_token_refresh_total` | Counter | `result`（`rotated`、`grace_reissued`、`reused`、`invalid`） | 刷新结果 |
| `iot_iam_sessions_revoked_total` | Counter | `reason` | 会话吊销 |
| `iot_iam_perm_version_bumps_total` | Counter | `reason`、`version`（`perm`、`org_tree`、`user`） | 三类版本递增 |
| `iot_iam_access_key_resolves_total` | Counter | `result`（`found`、`not_found`、`denied`） | AK 解析 |
| `iot_iam_expired_access_keys_deleted_total` | Counter | 无 | 过期访问密钥清理删除的密钥数 |
| `iot_iam_internal_calls_total` | Counter | `caller`（登记的服务名或 `unknown`）、`method`、`result`（`allowed`、`denied`） | 内部接口按调用方计数 |
| `iot_iam_platform_admin_logins_total` | Counter | — | 平台超级管理员登录 |
| `iot_iam_catalog_syncs_total` | Counter | `result` | 平台目录同步（逐租户） |
| `iot_iam_audit_mirrors_total` | Counter | — | 跨租户审计副本 |
| `iot_iam_orphan_deks_deleted_total` | Counter | — | `iam dek rewrap` 删除的孤儿 DEK（第 6.6 节）；只在一次性进程内递增，serve 进程同样注册但值恒为 0，不用于看板与告警，删除数量以 stdout 与审计新值 `orphans_deleted` 为准 |
| `iot_iam_audit_records_total` | Counter | `result`（`inserted`、`duplicate`、`duplicate_tenant_mismatch`、`rejected`） | 审计落库 |
| `iot_iam_data_scope_truncated_total` | Counter | — | 数据范围合成超限退化（第 8.4 节） |
| `iot_iam_login_state_cleanup_failures_total` | Counter | — | `DeleteUser` 提交后清理 Valkey 中该登录名的 `lf` / `lk` 键失败（键按 TTL 自行过期，锁定最长 4 小时；也可经 `UnlockUser` / `iam user unlock` 清除）；持续增长时检查 Valkey 可用性 |
| pkg 提供 | — | — | `grpc_server_handled_total`、`grpc_server_handling_seconds`（go-grpc-middleware 原名，`grpc_service` 为 `iot.iam.v1.<Service>`）、`iot_db_*`、`iot_db_partman_*`、`iot_mq_*`（含 outbox）、`iot_cache_*`、`iot_authz_*`、`iot_ratelimit_*`、`iot_leader_*` |

以上指标在 `docs/standards/observability.md` 第 2.3 节「iam 业务指标」登记。

**日志与追踪**：iam 的 gRPC unary 拦截器为每次调用建 span，名为 `iam.<RPC 方法名>`（如 `iam.Login`），属性 `iot.tenant_id`（Login、ChangeExpiredPassword 在解析出租户后补写）；`InvalidArgument`、`NotFound`、`AlreadyExists`、`FailedPrecondition`、`Unauthenticated`、`PermissionDenied`、`Aborted`、`OutOfRange`、`ResourceExhausted`、`Canceled` 是预期内失败（含登录失败），只记 `rpc.grpc.status_code` 与 `iot.reason`，不标 Error；iam 自有的 leader 后台任务（目录同步、会话清理、访问密钥清理）每轮执行各建一个 span `iam.<任务>`（`iam.CatalogSync`、`iam.SessionCleanup`、`iam.AccessKeyCleanup`），partman 与 outbox relay 的循环由 pkg 实现，不建业务 span，以指标与日志观察；口令、令牌、SK、refresh token 一律 `log.Secret`，登录名不进 msg；审计消费沿用 `pkg/mq` 为每条消息建立的 process span，以生产方 `traceparent` 为父（第 6.7 节），不另建批 span。

**看板**：`deploy/observability/grafana/dashboards/iot-iam.json`（uid `iot-iam`）：RED 与 SLO 燃烧率、登录结果与耗时、argon2id 并发与上限、刷新结果、平台登录、吊销与权限版本、AK 解析与过期清理、内部接口调用、审计消费积压 / DLQ / outbox 延迟、分区余量、依赖（PG / Valkey / NATS / KMS）、Valkey 降级、运行时与选主。KMS 没有专用指标，看板以 DEK 专用连接池事务与 `ResolveAccessKey` 的服务端错误间接观察。

**告警规则**（`deploy/observability/prometheus/rules/iam.rules.yaml`，runbook 在 `docs/ops/runbooks/iam/`）

| 告警 | 表达式摘要 | 持续 | 级别 |
|---|---|---|---|
| `IotIamLoginFailureSpike` | 失败（`failed`、`locked`、`captcha_invalid`）占比 > 50% 且失败量 > 5/s | 10m | warning |
| `IotIamRefreshReuseSpike` | `reused` > 0.5/s | 10m | warning（可能的令牌窃取） |
| `IotIamPasswordHashSaturation` | 每实例 `iot_iam_password_hash_inflight / iot_iam_password_hash_max_concurrency >= 0.8` | 5m | warning |
| `IotIamValkeyFallback` | `sum by (component) (rate(iot_iam_valkey_fallbacks_total[5m])) > 0` | 5m | warning（平台租户与需要验证码的登录 fail closed） |
| `IotIamAuditConsumerLagHigh` | `max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="iam-audit"})` > 1000 且 10 分钟内仍在增长 | 10m | warning |
| `IotIamAuditConsumerEnsureFailing` | `sum by (consumer) (increase(iot_mq_consumer_ensure_errors_total{consumer="iam-audit"}[2m])) > 0`（确保 durable 失败时 `pkg/mq` 退避重试、不输出积压指标） | 5m | critical |
| `IotIamAuditDLQ` | `iot_mq_dlq_messages_total{consumer="iam-audit"}` 增长（按 `reason`） | 0m | critical |
| `IotIamOutboxLagHigh` | `max by (svc) (iot_mq_outbox_lag_seconds{svc="iam"}) > 60` | 5m | critical |
| `IotIamOutboxQuarantined` | `max by (svc) (iot_mq_outbox_dead_records{svc="iam"}) > 0` | 0m | critical |
| `IotIamPartitionShortage` | `max by (table) (iot_db_partman_future_partitions{table=~"audit_log\|login_log"}) < 2` | 1h | critical |
| `IotIamPartmanStalled` | `sum by (table) (increase(iot_db_partman_runs_total{table=~"audit_log\|login_log",result="ok"}[3h])) == 0`，或某张表的 `result="ok"` 序列不存在 | 2h | warning |
| `IotIamAccessKeyResolveDenied` | `iot_iam_access_key_resolves_total{result="denied"}` 或 `iot_iam_internal_calls_total{result="denied"}` 增长 | 0m | critical（可能的横向移动） |
| `IotIamAccessKeyResolveBurst` | 近 10 分钟 `found` 与 `not_found` 总数超过 6000 次且高于此前 1 小时均值的 10 倍，按相同长度的窗口折算，详见附录 B.6 | 0m | info，带标签 `team: security` |
| `IotIamPlatformAdminLogin` | `iot_iam_platform_admin_logins_total` 增长 | 0m | info，带标签 `team: security`（MFA 补偿控制） |
| `IotIamPlatformLoginFailures` | `iot_iam_login_attempts_total{platform="true",result=~"failed\|locked"}` 增长 | 0m | warning，带标签 `team: security`（MFA 补偿控制） |
| `IotIamAuditTenantMismatch` | `iot_iam_audit_records_total{result="duplicate_tenant_mismatch"}` 增长 | 0m | warning |
| `IotIamLoginStateCleanupFailures` | `increase(iot_iam_login_state_cleanup_failures_total[15m]) > 0` | 0m | warning（被删用户的登录名在 TTL 内仍受锁定，检查 Valkey） |

- outbox 指标在非 leader 副本上为 0、consumer 积压由各副本上报同值，因此按 `max` 聚合。
- partman 指标只由 `partman.iam` 的 leader 写入，前任 leader 与维护失败时 `iot_db_partman_future_partitions` 停在旧值，`IotIamPartitionShortage` 因此可能不触发；维护停止由 `IotIamPartmanStalled` 发现（列出分区或预建分区出错都计为 `result="error"`）。
- 「增长」类告警只用 `increase(...) > 0`：所用的固定标签组合在启动时预先输出为 0（iam：平台租户的 `failed` / `locked` 登录、`access_key_resolves{result="denied"}`、`audit_records{result="duplicate_tenant_mismatch"}`、登记调用方与 `unknown` × `InternalService` 各方法的 `internal_calls{result="denied"}`；`pkg/mq`：消费者的 DLQ 原因 `permanent`、`max_deliver`、`max_deliver_advisory`），首次事件、进程重启后的计数与单次抓取失败都能正确判断。
- 带 `team: security` 的平台登录及访问密钥解析突增告警由 Alertmanager 在 info 静默路由之前按 `team="security"` 路由到安全值班。

**SLO**（T7 交付 Sloth 规格 `deploy/observability/slo/iam.yaml`，并在 `iam.rules.yaml` 中按 Sloth 默认窗口（google-30d）手写多窗口燃烧率告警；仓库尚无 Sloth 生成工具链，引入工具链后改为生成并删除手写规则，见遗留 N-6，P5）

| SLI | 口径（gRPC 指标） | 目标 | 窗口 | 燃烧率告警 |
|---|---|---|---|---|
| 登录可用性 | `AuthService/Login` 未返回 `Unknown`、`Internal`、`Unavailable`、`DataLoss`、`DeadlineExceeded` 的占比 | 99.9% | 30d | `IotIamLoginAvailabilityBudgetBurn` |
| 登录延迟 | `AuthService/Login` 耗时 ≤ 500ms（`le="0.5"`）的占比 | 99% | 30d | `IotIamLoginLatencyBudgetBurn` |
| 内部 RPC 可用性 | `InternalService` 未返回上述错误码的占比 | 99.95% | 30d | `IotIamInternalAvailabilityBudgetBurn` |
| 内部 RPC 延迟 | `InternalService` 耗时 ≤ 50ms（`le="0.05"`）的占比 | 99% | 30d | `IotIamInternalLatencyBudgetBurn` |

每个燃烧率告警两条规则，长窗口与短窗口的错误比例同时超过阈值才触发，不设 `for`：critical（page）为 1h 与 5m 超过 14.4 倍预算或 6h 与 30m 超过 6 倍预算；warning（ticket）为 1d 与 2h 超过 3 倍预算或 3d 与 6h 超过 1 倍预算。错误比例由记录规则 `service:iam_<sli>:ratio_rate<窗口>` 预先计算，看板展示 1 小时燃烧率。

**健康检查**：`/healthz` 只反映进程存活；`/readyz` 包含 PostgreSQL（app 池）、NATS；Valkey 与 KMS 只告警不影响就绪（降级见第 13 节）。

## 16. 包结构

```text
services/iam/
├── go.mod                         `go 1.27.5`、不写 toolchain 行（ADR-0024）；replace api、pkg（及 protocol，若引用）
├── cmd/iam/main.go                cli.Execute：serve / migrate / version / probe（pkg 内置，L-11）/ bootstrap / seed / user / dek（T1 写定后不再改动）
├── server/                        公开：装配（供 allinone 复用）
│   ├── server.go                  Serve、Migrate、Register
│   ├── infra.go                   pools、cache、nats、kms/envelope、密钥集
│   ├── wire.go                    两段式装配：newWireCtx（data → biz 的公共部分，含共享的 passwords / sealer，不依赖 gRPC，
│   │                              serve 与运维子命令共用）→ wire（gRPC 与按子领域调用的 register_<domain>.go 钩子）
│   │                              （T1 写定，T3 拆出 newWireCtx，T4 追加 authKit 字段）
│   ├── register_<domain>.go       各子领域的装配钩子：func(*wireCtx) ([]app.Component, error)，可注册 gRPC 服务并返回后台组件
│   │                              （T1 提供返回 UNIMPLEMENTED 桩的版本，T2～T6 各自替换自己的文件；
│   │                              Auth / Account / Session 三个钩子共用 authKit）
│   ├── http.go                    JWKS 端点（T1 用 authn.JWKSHandler 实现）与中间件链
│   ├── components.go              汇总 T1 自有组件（outbox relay、权限广播订阅、partman、目录同步）与各钩子返回的组件，不写具体组件
│   ├── cmd_bootstrap.go           bootstrap、seed demo、user unlock 子命令（T1 提供桩并在 main 注册，T3 替换）；
│   │                              openToolInfra 只打开 db、db_dek、Valkey（惰性连接）与 KMS，不连 NATS，事件与审计
│   │                              写入 outbox 后由运行中的 iam serve 发布
│   ├── cmd_dek.go                 dek rewrap 子命令（T1 提供桩并在 main 注册，T6 替换）
│   ├── server_integration_test.go 模块内装配集成测试（T1 拥有；testcontainers 起依赖，真实执行 Serve / Migrate 与子命令入口）
│   └── register_<domain>_integration_test.go  各任务对自己钩子的模块内集成用例（T2～T6 各自新增）
├── conf/                          Config、DefaultConfig、Validate、LoadConfig
└── internal/
    ├── biz/                       按子领域分文件：tenant、policy、user、department、role、datascope、grant（可授予性与目标可管理性）、
    │                              versions、auth、session、captcha、password、app、audit、catalog；errors.go；
    │                              ports.go（T1：Transactor、Auditor、EventPublisher、Clock 等共享端口）+ <domain>_ports.go（各任务自有）；
    │                              mock/mock_<domain>.go（按端口文件分别由 mockgen 生成）
    ├── service/                   每个 gRPC 服务一个文件 + convert_<domain>.go、errors.go、principal.go；列表、过滤、
    │                              掩码、etag 与审计编码注册表用 pkg/listing、pkg/pagination、pkg/aip（0059）；internal.go（T1：InternalService 结构体嵌入
    │                              Unimplemented 并实现 ResolveRolePermissions）+ internal_<method>.go（T2、T5、T3 各补一个方法）；
    │                              audit_consumer.go、perm_subscriber.go
    ├── data/                      data.go（Transactor）、各仓储、outbox / auditor、dek.go（DEKStore）、valkey.go、partman.go、
    │   │                          加密适配器按子领域分文件（password.go、user_pii.go、app_secret.go；令牌签发由 T4 决定）
    │   ├── catalog/               menus.yaml、role_templates.yaml（带 catalog_version）、plans.yaml + 加载与校验（T1）
    │   ├── weakpw/                weak_passwords.txt.gz + 加载（T2；独立目录，不被 catalog 的 go:embed 引用）
    │   ├── migrations/            goose SQL（Go 迁移在 migrations.go 注册）
    │   └── models.go              GORM 模型（T1 的表与部分投影、returning 辅助）；后续任务新增 models_<domain>.go
    └── testutil/                  集成测试辅助（迁移、建租户、签内部令牌）
```

- 服务主体判定：`server` 装配一个包装 `authz.Authorizer` 的 grpcx `Authorizer`（SERVICE 主体按 `internal.callers`），权限广播订阅使用 `pkg/iamclient` 的订阅器（与其他服务同一实现）。
- biz 不引用 `pkg/crypto`、`pkg/authn`、`pkg/db`、`pkg/cache`、`pkg/mq`（LAY-22、depguard）：biz 定义 `Transactor`、各仓储、`PasswordHasher`、`SecretSealer`、`AccessTokenSigner`、`RefreshTokenCodec`、`CaptchaStore`、`FailureCounter`、`RateLimiter`、`Auditor`、`EventPublisher`、`Catalog` 等接口，由 data 实现。
- 数据访问用 GORM（ADR-0029）：模型手写在 `internal/data`，显式列名（PG-71）；写入 `Select(列…).Create`、更新 `Updates(map…)`、`RETURNING` 显式列名（PG-72）；复杂语句用 `Raw` / `Exec` 且只用 `?` 占位符（PG-73）；列表的动态过滤、排序、分页由各仓储声明列白名单，经 `pkg/db` 的 `ApplyFilter` / `ApplyOrder` / `ApplyPage` 生成（PG-39，0059 起与 product、device 共用）。
- 验证码图片用标准库 `image` + `golang.org/x/image/font/basicfont`（BSD-3-Clause），在 T4 登记。
- T4 的 data 文件：`token.go`（访问令牌签发与 refresh 编解码）、`auth.go`（认证列与 `tenant` 行 `FOR SHARE`）、`captcha.go`、`auth_limit.go`、`auth_local.go`、`loginlog_write.go`、`session*.go`、`models_{session,login_log}.go`；service 的 `convert_{auth,account,session}.go`。

## 17. 测试策略

| 层 | 内容 | 门禁 |
|---|---|---|
| biz 单测 | 表驱动；`clock.NewFake` 推进锁定窗口、令牌过期、宽限期、会话超时；mockgen 生成仓储 mock；数据范围合成、可授予性、目标可管理性（用户与应用、padm 豁免）、口令策略、refresh 代数判定、锁定状态机（写锁同步清零计数、锁标记命中不计数、库内锁定期内只在 Valkey 侧计数）、perm_ver 递增时机全覆盖 | `services/iam/internal/biz` ≥ 70% |
| service 单测 | `errors_test.go`（哨兵与 proto 一致）；update_mask 白名单；**只带单个字段的 PATCH 通过 protovalidate**（每个 Update 方法一例）；AIP-160 过滤解析（附 fuzz）；**每个 RPC 的鉴权结果**（bufconn + 内部令牌，覆盖未声明 / 匿名 / 内部 / 权限码 / 受众不符）；`audit: true` 方法成功调用恰好一条审计（级联创建按每个被改动的资源各记一条：`CreateTenant` 记租户与初始管理员两条，`RotateAccessKey` 记旧密钥与新密钥两条，强制 `DeleteApp` 另为每个被删密钥记一条，在 biz 单测与装配集成测试中断言）、幂等无操作不记审计 | 变更行 ≥ 80% |
| 平台目录 | 菜单、模板、套餐 YAML 的结构校验；与 proto 注册表的权限码对账（`iam:menu:read` 显式豁免）；模板覆盖关系（第 9.5 节） | — |
| 模块内装配集成测试 | `services/iam/server/server_integration_test.go`（T1）：testcontainers 起 PG / Valkey / NATS，真实执行 `Migrate`、`Serve`（就绪后走一遍 `/readyz`、JWKS 与一个 gRPC 调用）与各子命令入口；T2～T6 在各自的 `register_<domain>_integration_test.go` 追加本子领域的装配用例。`server/`、`cmd/` 的变更行由这些模块内测试覆盖，计入 `services/iam` 的 cover-diff | `make test-integration` + `make cover-diff` |
| data 集成测试（testcontainers） | 迁移在空库成功；全部表 / 列有 COMMENT；**每张租户表的 RLS 隔离**与「省略 tenant 条件仍隔离」（TEST-49）；唯一约束翻译；乐观锁；DEKStore 哨兵错误与平台策略（以 NOBYPASSRLS 平台账号验证）；审计表 UPDATE / DELETE 被拒；分区维护；创建租户中途失败整体回滚（孤儿 DEK 由 rewrap 清理）；目录同步只前进不回退；部门子树区间查询走索引 | `make test-integration` |
| 消息集成测试 | `iam-audit` 重复投递幂等、永久错误进 DLQ（`id` 与 `ce-id` 不符、source 不符、租户不一致、`actor_tenant_id` 为第三个租户、`occur_time` 越界）、副本只写平台租户且幂等、跨租户主键冲突计为 `duplicate_tenant_mismatch`、29 天前的重放消息正常落库、drain 不丢；outbox → token.revoked / permission.changed / app.changed 发布；core 订阅广播到多个订阅者 | 同上 |
| 安全用例 | 用户枚举（错误一致、耗时差 < 10%，含租户编码存在 / 不存在，默认策略下）；锁定对不存在的登录名与租户编码生效；锁定 24 小时后存在 / 不存在登录名响应一致；**Valkey 故障时与 `lk` 丢失时，库内锁定期内正确口令与错误口令的响应一致**（均为 `LOGIN_FAILED`、不签发令牌），且连续尝试时与不存在的登录名响应序列相同；锁定到期后计数已清零（不再「每次错误即重新加锁」）；break-glass 解锁后立即可登录；refresh 重放吊销族；宽限期重发；刷新的 IP 白名单（白名单外重放旧代令牌同样吊销）；越权授予被拒（权限、数据范围、`platform_super_admin`）；系统管理员重置审计管理员口令被拒；**低权限的应用管理员为高权限应用签发 / 轮换密钥、放宽白名单、启用被拒**；padm 代租户可重置被攻破的租户管理员；APP 主体调用凭据管理接口被拒；非 apigw 服务调用 `ResolveAccessKey` 被拒；**受众为 `iot-internal` 的 apigw 用户 / padm 令牌重放到 iam 被拒**；非 padm 主体携带 `X-Tenant-Id` 被拒（apigw 侧）；伪造 `x-iot-client-ip`、**伪造 `X-Forwarded-For`（apigw 侧）、集群内直连且对端地址落在白名单内**都不能绕过登录 IP 白名单；**经 `ChangeExpiredPassword` 绕过 IP 白名单 / 锁定被拒，口令未过期时受理被拒**；跨租户 BOLA | — |
| 并发用例（集成） | 并发移动部门不成环；并发禁用两个系统管理员不会失去全部管理员；`DeleteRole` 与 `AssignUserRoles` 交错不留下悬空绑定；`DeleteDepartment` 与调入用户交错不留下挂在已删部门上的用户；`UpdateRole` 数据范围与 `UpdateUser` 调部门交错恰好一方被拒（`PERMISSION_NOT_GRANTABLE`）；登录名重叠、顺序相反的两个 `BatchCreateUsers` 恰好一方成功且不发生死锁重试；并发 `CreateAccessKey` 不超过 2 个；同一用户并发登录不超过会话上限；**登录与禁用 / 重置口令交错**不产生未被吊销的新会话；**`UpdateRole` 数据范围与登录交错**不签出「新 pv + 旧数据范围」；更新角色与 `ResolveRolePermissions`、**`MoveDepartment` 与 `ExpandDepartments`** 交错不产生「旧结果 + 新版本」；刷新与禁用、登录挤下线与刷新、刷新与停用租户、登录与停用租户交错不发生死锁重试；同一用户连续吊销两个会话都生效 | `make test-integration` |
| 故障注入 | Valkey 不可用时登录不 fail open（进程内计数、库内锁定、平台租户 `UNAVAILABLE`）；NATS 断开重连后旧令牌重新被判为陈旧、AK 缓存被清空；外层事务回滚后 DEK 仍可用 | 同上 |
| 事件样例 | `api/testdata/events/` 存每种 iam ce-type 与 `iot.audit.record.created.v1` 的二进制样例，由 api 模块测试 `api/events_sample_test.go` 逐个解码（TEST-37；本设计 0024 已提交，后续新增事件类型时同步补样例） | `make test` |
| 服务级集成场景 | `test/integration/iam`（T7）：进程内启动 iam + PG / Valkey / NATS 容器，用测试签发的内部令牌经 gRPC 走通 bootstrap → 建租户 → 管理员登录 → 建部门 / 角色 / 用户 → 数据范围 → AK/SK 解析 → 审计可查。**只用作场景验收**：它在 `test` 模块中，覆盖率不计入 `services/iam` 的 cover-diff | apigw 落地前的端到端替代 |
| e2e | `test/e2e/iam_test.go`（apigw T6 交付，N-14；全部 REST 经 apigw：登录、RBAC、数据权限、BOLA、AK/SK、限流、吊销、停用与代租户）；清理方式为「停用租户 + 测试专用编码前缀 `e2e-`」（Q5 已定）；`make e2e` 的就绪检查包含 iam 与 apigw 的 `/readyz` | `make e2e` |

## 18. 发布与回滚

- **迁移**：首次发布一次性建全部表（T1）；之后只做 expand / contract，兼容 N-1；`CONCURRENTLY` 索引单独成文件。
- **发布顺序**：`iam migrate` → `iam bootstrap`（首次；已存在时不改动）→ `iam serve`（leader 执行平台目录同步）；新增内部令牌签发方时先发布其公钥与 kid 策略到全部服务，再启用签发；NATS 的 DOMAIN / AUDIT / DLQ stream 必须先由部署流程创建（MQ-11、L-22），iam 启动时 `VerifyStreams` 校验（缺少 DLQ 时 `iam-audit` 的永久错误无法进入死信，只能反复重投，因此一并校验）。
- **灰度**：iam 无状态，按副本滚动；令牌密钥轮换按第 14 节步骤，先发布公钥再切换。
- **回滚**：回滚应用版本，不执行 down 迁移；refresh / JWT 的密钥配置保留新旧两版即可跨版本回滚。
- **Helm**（N-15）随 0088 交付[服务模板](../../deploy/helm/starling/README.md)。P1 的全栈验收使用 Compose，另以实际配置加载器验证 Helm 凭据与启动参数。首次 bootstrap 由隔离作业执行，生产编排随 P5 演练。
- **开关**：`features.tenant_purge` 默认关闭；`login.default_tenant_code` 只用于私有化单租户部署；生产检测到默认密钥拒绝启动。

## 19. 实现任务拆分

本设计（改动记录 0024）与设计收尾（0025）之后，实现拆为 2 个 pkg 前置任务 + 7 个 iam 任务。改动记录编号：P-A1 = 0026、P-A2 = 0027、T1 = 0028、T2 = 0030、T3 = 0031、T4 = 0032、T5 = 0033、T6 = 0034、T7 = 0035（0024 预分配的 0025～0033 因设计收尾占用 0025 整体顺延一位；T1 之后 0029 被数据访问改用 GORM 占用，T2～T7 再顺延一位；任务、依赖与文件归属不变；以本节为准）；ADR 下一个可用编号为 0031。

```mermaid
flowchart LR
  PA1["P-A1 0026 身份与鉴权 pkg 补强"] --> PA2["P-A2 0027 pkg/audit 与分区权限钩子"]
  PA1 --> T1
  PA2 --> T1["T1 0028 骨架、全部表结构、共享端口与机制"]
  T1 --> T2["T2 0030 组织、角色、用户与数据权限"]
  T1 --> T6["T6 0034 审计落库与查询、DEK 重新包装"]
  T2 --> T3["T3 0031 租户、安全策略、引导与运维子命令"]
  T2 --> T4["T4 0032 认证、会话与令牌"]
  T2 --> T5["T5 0033 应用与 AK/SK"]
  T3 --> T7["T7 0035 部署接入、可观测资产、集成场景"]
  T4 --> T7
  T5 --> T7
  T6 --> T7
```

| 任务 | 编号 | 依赖 | 内容 | 文件归属（独占） | 迁移版本段 |
|---|---|---|---|---|---|
| P-A1 身份与鉴权 pkg 补强 | 0026 | 0024（iam proto 已提交）、0025（规范定稿） | `principal.Principal.HomeTenantID`（`htid`）；`authn`：用户令牌 `uv` 声明、`OrgIDs` 上限 50、`PrincipalTokenVerifier` 的 kid 策略（kid → 允许的主体类型集合 + 服务名，原 N-4）、配置拒绝私钥的校验辅助；`authz`：`Pattern.Covers` / `Set.CoversPattern`、`Authorizer.ObserveVersionBounded(tenantID, v, maxJump) (applied bool)`（**无基准时只 `Invalidate` 该租户、不提升版本**，由下一次加载从 `Grant.Version` 观测；跳变超过上限同样只清缓存）、`CreatedBy(p)` 辅助函数与 `ScopeFilter.CreatorID` 改为带类型前缀（第 8.4 节）；`grpcx.ClientInfo`（只在 apigw kid 令牌伴随时采信）与网关 metadata 注入 / 出站透传；`mq.Conn` 的重连与 slow consumer 钩子；新包 `pkg/iamclient`（RoleProvider、OrgExpander + 缓存、权限广播订阅器与 AK 缓存失效广播的通用订阅器：跳变上限、重连 Purge；调用前清除上游令牌；**独立的 `ServiceTokenSource`，受众 `iot-internal-iam`**）；`pkg/principal` 的 `ID` 字段注释同步（应用主体为应用 UUID、服务主体为服务名，N-8）；**`grpcx` 默认主体类型收紧（Q8）**：`principal_types` 为空时 internal 方法只允许 SERVICE、其他方法只允许 USER 与 APP（API-121），补拦截器单测（含 `EchoService.InternalEcho` 的服务主体调用与非 internal 方法拒绝服务主体），同步修改 `annotations.proto` 中 `principal_types` 的注释与 `api-design.md` 第 14 节摘录并 `make proto` | `pkg/principal/**`、`pkg/authn/{user,principal,keys}*.go`、`pkg/authz/{permission,authorizer,scope}*.go`、`pkg/grpcx/{client,clientinfo,interceptors}*.go`、`api/proto/iot/common/v1/annotations.proto` 与其生成代码、`docs/standards/api-design.md` 第 14 节摘录、`pkg/mq/conn*.go`、`pkg/iamclient/**` | 无 |
| P-A2 pkg/audit 与分区权限钩子 | 0027 | **P-A1**（`HomeTenantID`） | `pkg/audit`：`Recorder.Record(ctx, tx, Entry)`，`Entry.Actor` 可显式传入（不传时从主体派生：`actor_tenant_id` 取 `htid`，否则 `tid`）；`system:*` 操作者映射为 `type = SERVICE`、`id = <iam-cli / iam-seed / iam-bootstrap / iam>`；认证类匿名方法（`ChangeExpiredPassword`）以被认证的用户为操作者；用同一次时钟读数生成 UUIDv7 与 `occur_time`；按 `sensitivity` 注解脱敏；级联变更（如禁用用户连带禁用应用）每个被改动的资源各记一条，幂等无操作不记；subject / ce-type、outbox 写入辅助；`pkg/db.Partman` 分区创建后的权限钩子（N-3） | `pkg/audit/**`、`pkg/db/partman*.go` | 无 |
| T1 骨架、共享端口与机制 | 0028 | P-A1、P-A2 | 模块（`go 1.27.3`）与 go.work；`cmd/iam/main.go`（注册全部子命令，之后不再改）、`conf`（完整）、`server`（`wire.go`、各子领域 `register_<domain>.go` 与 `cmd_bootstrap.go` / `cmd_dek.go` 桩、服务主体白名单 Authorizer 包装、权限广播订阅、`components.go` 汇总、JWKS 端点）；**全部迁移**（第 8 节全部表、RLS、COMMENT、GRANT / REVOKE、分区父表）与迁移集成测试；**partman 装配**（`login_log` / `audit_log` 的 `PartitionSpec`、`Maintainer` + `WithLeaderCheck(partman.iam)`、`iam migrate` 末尾执行一次）；GORM 模型（`models.go`，0029 由 sqlc 改写为 GORM）；`biz/errors.go` 全部哨兵 + `service/errors_test.go` + 中英文模板；平台目录（YAML + 加载 + 对账测试 + 模板覆盖测试 + `catalog_version` 摘要校验）与目录同步任务；Transactor、outbox、Auditor；三类版本递增与 `permission.changed` 写出；**共享只读端口**：tenant 只读仓储（按 ID / 编码查询、遍历租户）、`SecurityPolicy` 领域模型与默认值 / `policy_bounds` 合并的只读部分（读 `tenant_setting.security_policy`）、功能开关判定（套餐目录 + `feature_overrides`）；**共享写端口**：会话吊销（`UPDATE … RETURNING` + `token.revoked`）、用户授权版本递增、按负责人禁用应用（+ `app.changed`）、Valkey 登录状态（验证码、失败计数、锁标记、解锁）；service 公共辅助（fieldmask、AIP-160 过滤 + fuzz、分页、主体辅助）与 data 列表辅助（`listing.go`）（除主体辅助外已由 0059 改为公共包 `pkg/listing`、`pkg/db`、`pkg/pagination`、`pkg/aip`）；`InternalService` 结构体 + `ResolveRolePermissions`；本地 RoleProvider；DEKStore（`db_dek` 池，L-13）与 Envelope 装配；模块内装配集成测试 `server_integration_test.go` | `services/iam/{go.mod,cmd,conf}/**`、`server/{server,infra,wire,http,components,authorizer}.go`、`server/register_*.go` 与 `server/cmd_{bootstrap,dek}.go`（桩，后续任务各自替换）、`server/server_integration_test.go`、`internal/data/{data,tx,outbox,auditor,dek,valkey,versions,revoker,catalog_sync,partman,tenant_read,policy_read,features}*.go`、`internal/data/{catalog,migrations}/**`、`internal/data/{models,listing}.go`、`internal/biz/{errors,ports,versions,catalog,tenant_read,policy_read,features}*.go`、`internal/biz/mock/mock_ports.go`、`internal/service/{errors,fieldmask,filter,paging,principal,internal,perm_subscriber}*.go`、`go.work` | `20261111010000`～`20261111019999` |
| T2 组织、角色、用户与数据权限 | 0030 | T1 | `DepartmentService`、`RoleService`、`MenuService`、`UserService`（全部方法，含重置口令、解锁、强制下线、分配角色）；数据范围合成、`ExpandDepartments`（区间查询、`REPEATABLE READ`）、可授予性与目标可管理性（用户；应用部分的判定函数也在 `grant` 中，供 T5 调用）；第 5.3 节的锁顺序；口令策略（弱口令表、历史）与 argon2id 适配；弱口令表来源与许可证登记 | `internal/{biz,service,data}/{department,role,menu,user,datascope,grant,password}*.go`、`internal/biz/{department,role,user}_ports.go`、`internal/biz/mock/mock_{department,role,user}.go`、`internal/service/internal_expand_departments.go`、`server/register_{department,role,menu,user}*.go`、`internal/data/models_{department,role,user}.go`、`internal/data/weakpw/**` | `2026111102xxxx`（仅需补充时） |
| T3 租户、安全策略、引导与运维子命令 | 0031 | T2 | `TenantService` 写路径（单事务创建、`sessions_not_before`、跨租户审计、关闭 `open_api` 时发布租户级 `app.changed`）、`SecurityPolicyService`（平台租户白名单 / 更严边界）、套餐接口；`InternalService.ListTenantStates`（兼容性新增）；`iam bootstrap`（只在不存在时创建、生产口令校验、`--platform-login-cidrs`）、`iam seed demo`、`iam user unlock`（调用 T1 的解锁端口）；租户事件 | `internal/{biz,service,data}/{tenant,policy,plan,bootstrap,seed}*.go`（不含 T1 的 `*_read` 文件）、`internal/biz/tenant_ports.go`、`internal/biz/mock/mock_tenant.go`、`internal/service/internal_list_tenant_states.go`、`server/register_{tenant,policy}*.go`、`server/cmd_bootstrap.go`、`internal/data/models_tenant.go`；归属之外的最小改动（0031）：`server/wire.go`（拆出 `newWireCtx`，共享 `passwords` / `sealer`）、`server/register_user.go`（改用共享组件并抽出 `newUserUsecase`）、`internal/service/internal.go`（兼容增加字段）、`internal/service/principal.go`（删除无调用方的平台用户判定）、`internal/biz/generate.go`（mockgen 行）、`internal/biz/policy_read.go`（平台租户白名单拒绝 `/0` 条目）、`internal/biz/versions.go`（锁顺序注释）、`server/{server,testenv}_integration_test.go`；proto 注释与 `ListTenantStates` 兼容性新增 | `2026111103xxxx` |
| T4 认证、会话与令牌 | 0032 | T2 | `AuthService`（含 `ChangeExpiredPassword` 复用登录流水线）、`AccountService`、`SessionService`；登录（对称计数与锁定、库内兜底与无预言机、Valkey 降级的进程内计数、锁内复核、未知租户日志、客户端信息可信判定、平台租户控制）、验证码图片、访问令牌签发（`uv`）、refresh 编解码（定长 MAC）、会话清理（含停用租户分批落库，返回 `app.Component`）、登录日志写入；`golang.org/x/image v0.47.0` 依赖 | `internal/{biz,service,data}/{auth,account,session,captcha,token,loginlog_write}*.go`、`internal/biz/{auth,session}_ports.go`、`internal/biz/mock/mock_{auth,session}.go`、`server/register_{auth,account,session}*.go`、`internal/data/models_{session,login_log}.go`、`internal/service/convert_{auth,account,session}*.go`。归属之外的最小改动（0032）：`server/wire.go`（追加一个字段）、`internal/biz/generate.go`（mockgen 行）、`internal/biz/versions.go`（锁顺序注释）、`auth_service` / `account_service` / `session_service` 三个 proto 的注释、`internal/data/valkey.go`（认证路径 Valkey 调用的 250ms 上限）、`conf/conf.go`（`cache.read_timeout` / `write_timeout` 默认 250ms） | `2026111104xxxx` |
| T5 应用与 AK/SK | 0033 | T2 | `AppService`（负责人移交、应用的目标可管理性、平台租户不开放）、`InternalService.ResolveAccessKey`（只放行 apigw、biz 复核、按调用方计数、`open_api` 判定）；SK 信封加密（事务外加密）；`app.changed`；`CreateAccessKey` 先锁应用行再计数；**过期访问密钥清理**（过期 30 天后删除，组件使用独立 leader `access-key-cleanup.iam`（自有 Elector），由 `register_app.go` 返回） | `internal/{biz,service,data}/app*.go`、`internal/biz/app_ports.go`、`internal/biz/mock/mock_app.go`、`internal/service/{internal_resolve_access_key,convert_app}*.go`、`server/register_app*.go`、`internal/data/models_app.go`；归属之外的最小改动（0033）：`internal/biz/{generate,versions,user}.go`、`internal/data/revoker.go`、`internal/service/internal.go`、`app_service.proto` 注释与生成代码 | `2026111105xxxx` |
| T6 审计落库与查询、DEK 重新包装 | 0034 | T1、P-A2 | `iam-audit` 消费者（ID / 来源 / 租户 / 操作者租户 / 时间校验、平台租户副本、mismatch 判定）、`AuditService`（含按 `origin_tenant_id` 过滤、`GetAuditLog` ±1 天）、键集游标；保留期配置与分区不足告警的验证（partman 装配归 T1）；`iam dek rewrap`（平台任务，顺带清理孤儿 DEK） | `internal/{biz,service,data}/{audit,loginlog_query}*.go`、`internal/biz/audit_ports.go`、`internal/biz/mock/mock_audit.go`、`internal/service/audit_consumer.go`、`server/register_audit*.go`、`server/cmd_dek.go`、`internal/data/models_audit.go`；归属之外的最小改动（0034）：`internal/biz/dek_{ports,maintenance}*.go`、`internal/biz/mock/mock_dek.go`、`internal/data/{dek_orphan,partman_retention}*.go`、`internal/service/dek_audit*.go`（DEK 维护没有其他落点）、`internal/biz/{generate.go,helpers_test.go}`、`internal/data/metrics.go`（孤儿 DEK 指标的说明）、`server/cmd_bootstrap.go`（`openToolInfra` 按需打开 `db_platform`，删除桩辅助函数）、`server/infra.go`（校验 DLQ stream）、`server/testenv_integration_test.go`、`conf/conf.go`（`handle_timeout` 校验与 `pkg/mq` 一致）、`audit_service.proto` 注释与生成代码 | `2026111106xxxx` |
| T7 部署接入与集成场景 | 0035 | T3～T6 | compose（`iam`、`iam-migrate`、`iam-bootstrap`、`iam-seed`、NATS stream 初始化）、`make up` / `make seed` 中 iam 的分段、`make e2e` 就绪检查加入 iam `/readyz`、Valkey ACL 用户 `iam`、NATS 用户授权（第 10 节、messaging-nats §13）、各服务内部令牌密钥与 kid 策略、`.env.example` 与 secret 文件、Prometheus DNS SD、看板、告警规则（含手写 SLO 燃烧率告警）+ runbook、Sloth 规格、`configs/iam.yaml`、iotctl（iam 地址、health、migrate；不持有内部私钥）、`test/integration/iam`、docs/ops 与 observability 规范登记 | **按文件或段落细化**（与 P1 其他服务任务按段合并）：`deploy/compose/` 中 iam 相关服务段、`deploy/valkey/start.sh` 的 iam 用户段、`deploy/nats/` 的 iam / apigw 授权段、`deploy/observability/grafana/dashboards/iot-iam.json`、`deploy/observability/prometheus/rules/iam.rules.yaml`、`deploy/observability/slo/iam.yaml`、Makefile 中 iam 的 seed / e2e 段、`configs/iam.yaml`、`.env.example` 的 iam 段、`apps/iotctl/` 中 iam 相关文件、`test/integration/iam/**`、`test/go.mod` 与 `test/go.sum`、`docs/ops/runbooks/iam/**`、`docs/standards/observability.md` 的 iam 指标段 | 无 |

并行约束：

- `cmd/iam/main.go`、`server/components.go`、`conf` 只在 T1 修改（例外：T4 调整 `cache` 读写超时的默认值）；`server/wire.go` 在 T1 写定，T3 拆出 `newWireCtx`（运维子命令复用），T4 追加 `authKit` 字段，其余任务不改；T1 为每个子领域提供 `register_<domain>.go` 桩（返回 UNIMPLEMENTED），并为 `cmd_bootstrap.go`、`cmd_dek.go` 提供已在 `main.go` 注册的桩，T2～T6 只替换自己的文件，因此每个任务合并后二进制里就是真实实现，可各自完成模块内的装配集成验证。
- **共享端口归 T1**：tenant 只读仓储、`SecurityPolicy` 读模型与边界合并、功能开关判定、会话吊销、用户授权版本、按负责人禁用应用、Valkey 登录状态、partman、service 公共辅助都由 T1 提供；T3 只做租户与安全策略的写路径和对外 RPC。T2 是 T3、T4、T5 的唯一业务前置（用户 / 角色 / 部门仓储、数据范围合成、可授予性与口令策略），T3、T4、T5 之间互不依赖，T2 也不反向依赖 T4 / T5。
- **接口与 mock 按子领域分文件**：T1 的 `biz/ports.go` 只放共享端口，各任务在 `biz/<domain>_ports.go` 定义自己的仓储与端口，mockgen 按文件生成 `mock/mock_<domain>.go`，互不重写。
- **InternalService**：T1 定义结构体（嵌入 `Unimplemented…`）并实现 `ResolveRolePermissions`；T2、T3、T5 分别在 `internal_expand_departments.go`、`internal_list_tenant_states.go`、`internal_resolve_access_key.go` 补方法。
- JWKS 端点归 T1（`server/http.go`）；T4 只负责访问令牌签发。弱口令表放在 `internal/data/weakpw/`（T2），不被 T1 的 `catalog` 包 `go:embed` 引用。
- `UserService` 全部方法归 T2；`SessionService` 全部归 T4。
- GORM 模型：T1 的 `models.go` 只放 T1 仓储用到的表与部分投影；后续任务把自己的模型放在 `models_<domain>.go`，对 `models.go` 中已有的模型只追加字段、不改已有字段（需要不同列集合时新增部分投影结构体），避免并行任务冲突。模型不决定表结构，补充迁移仍按版本段新增 goose SQL（PG-76）。
- 迁移按段编号；若合并顺序与编号顺序不一致，已执行过较高版本的开发库需 `make clean-data` 重建（goose 拒绝缺失版本），生产首发一次性执行全部版本，不受影响。
- **覆盖率落点**：`server/`、`cmd/` 的变更行由模块内的装配集成测试覆盖（T1 的 `server_integration_test.go` 与各任务的 `register_<domain>_integration_test.go`）；`test/integration/iam` 在 `test` 模块，不计入 `services/iam` 的 cover-diff，只用作场景验收。
- 每个任务一份改动记录、一个本地提交，提交前 `make ci`；有 data 改动时先 `make test-integration` 再跑 `cover-diff`。
- 跨服务配套（不在 iam 任务内）：apigw 落实第 9.3 节全部契约（N-7）并交付 iam e2e（N-14），均已完成（0044）；product / device / pki 一律经 `pkg/iamclient` 调用 iam、订阅权限广播，并落实 N-13。

## 20. 开放问题

全部已定稿（Q6 随 apigw 设计，改动记录 0037）：Q1、Q2、Q4、Q5、Q7、Q10～Q12 由所有者于 2026-11-09 决定；Q3、Q8、Q9 与 ADR-0025～0028 的评审由所有者于同日按建议定稿（改动记录 0025）。

| 编号 | 问题 | 结论 / 建议 | 状态 | 负责人 |
|---|---|---|---|---|
| Q1 | SEC-43「管理员必须 MFA」与 P1 不含 TOTP 的冲突 | 方案 b：P1 不做 TOTP，正式登记 SEC-43 偏差（理由、补偿控制、截止 P4，见第 14 节「管理员 MFA 偏差与补偿控制」） | **已定** | 仓库所有者 |
| Q2 | 待决事项 2a（平台账号 BYPASSRLS / NOBYPASSRLS） | 沿用现行 PG-03；iam 迁移在两种取值下都正确（第 8.3 节），不阻塞 | **已定** | 仓库所有者 |
| Q3 | 平台级表 `tenant` 不含 `tenant_id` 列，是否接受为 PG-12 / PG-27 的解释 | 接受；PG-12 与 PG-27 已写明平台级表不含 `tenant_id` 列、其余必备列照常（0025） | **已定** | 仓库所有者 |
| Q4 | 内部主体令牌私钥由多个组件持有；令牌透传可被重放 | 按当前方案（每签发方一把密钥、kid 绑定、iam 专用受众）；剩余风险登记为已知风险：apigw 被攻破可签任意用户主体；业务服务之间的透传重放与服务主体默认放行（不影响 iam，由 N-13 收敛） | **已定（已知风险）** | 仓库所有者 |
| Q5 | e2e 要求经租户注销清理（TEST-40），注销在 P4 | P1 e2e 用「停用租户 + 测试专用租户编码前缀」过渡，登记 TEST-40 偏差；P4 改为注销并核对残留（[清理与注销](p4-purge.md)第 19.3 节） | **已定** | 仓库所有者 |
| Q6 | `request_id` 去重位置（L-07） | 北向由 apigw 统一处理 `Idempotency-Key`（API-82，apigw 设计第 5.5、8.6 节；`CreateAccessKey`、`RotateAccessKey` 的首次请求已得到确定结果时，同一键的重复请求返回 `CONFLICT`（`completed_not_replayable`），不再签发；首次请求超时或中途断连、结果未知时，apigw 记为结果未知，重复请求返回 `CONFLICT`（`outcome_unknown`），同样不再签发；只有 apigw 崩溃或记录写入失败时，占位在租期后消失，同一键重试可能再签发一把，仍受每应用 2 个有效密钥上限约束，多出的密钥可经 `ListAccessKeys` / `DeleteAccessKey` 清理）；请求体 `request_id` 字段 iam 仍只接受、不去重，唯一约束与行锁兜住大部分重复（`CreateAccessKey` 先锁应用行，受上限 2 约束），服务间调用的去重见 apigw 设计 Q2 | **已定（apigw 设计）** | apigw 设计者 |
| Q7 | refresh token 采用「代数 + HMAC」而非「存哈希」，是否满足 SEC-41 | 接受「代数 + HMAC」；本次同步把 SEC-41 修订为「服务端不保存可直接使用的 refresh token（只存哈希或服务端 MAC 状态）」 | **已定（SEC-41 已修订）** | 仓库所有者 |
| Q8 | `principal_types` 为空时代码允许 SERVICE，与 proto 注释、API-121 不一致 | iam 已对全部非匿名方法显式声明，不受默认值影响。API-121 已修订（0025）：为空时 internal 方法只允许 SERVICE、其他方法只允许 USER 与 APP——单纯收紧为 USER + APP 会让未声明主体类型的 internal 方法（`iot.testing.v1.EchoService.InternalEcho`）无人可调；已扫描现有 proto，只有该测试服务依赖默认值。代码收紧与 proto 注释同步在 P-A1 | **已定** | 仓库所有者 |
| Q9 | 菜单目录集中在 iam，其他服务增加权限码时需要同时修改 iam 目录 | P1 接受（其他服务新增权限码时以单独小提交修改 iam 目录并递增 `catalog_version`）；P4 评估后不做服务启动时注册目录，理由见 [P4 IAM 设计](p4-iam.md) §3 | **已定** | 仓库所有者 |
| Q10 | 改动记录与 ADR 编号 | 本设计为 0024，设计收尾为 0025；实现任务 0026～0028、0030～0035（第 19 节，由原定 0025～0033 顺延；0029 为数据访问改用 GORM）；ADR 0025～0028（ADR-0029 为 GORM 选型） | **已定** | 协调方 |
| Q11 | `ResolveAccessKey` 以明文把 SK 交给 apigw | P1 按当前方案（只放行 apigw、mTLS、60 秒缓存、按调用方告警；拒绝告警已有，读取突增告警见 N-17），登记为已知风险；中长期二选一：iam 提供 `VerifySignature`（SK 不出 iam），或用 apigw 公钥加密 SK 下发 | **已定（已知风险）** | 仓库所有者 |
| Q12 | P1 租户内无法自助开通安全 / 审计管理员 | P1 三员账号由平台超级管理员代租户开通（`padm` 豁免目标可管理性，第 9.4 节）；租户内任免与互斥绑定校验放 P4，由安全管理员任免，见 [P4 IAM 设计](p4-iam.md) §5.6 | **已定** | 仓库所有者 |

## 21. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-11-08 | — | 待评审 | 初稿（改动记录 0024，原编号 0023） |
| 2026-11-08 | 安全、数据、API 三方评审 | 需修改后再评审 | 共 3 个 blocker、约 25 个 major；本轮全部处理（处理结果见改动记录 0024 第 2.2 节），主要变化：内部调用身份与 kid 绑定、主体类型显式声明、代租户改写与 `htid`、目标可管理性与数据范围可授予性、吊销改为按 sid / `uv`、三版本拆分、目录同步入库、单事务建租户、DEK 独立连接池、审计来源校验与跨租户副本、锁定自动到期与库内兜底计数、任务拆分重排 |
| 2026-11-09 | 安全、数据、API、计划四方复审（第 2 轮） | 无 blocker，需修正 major 后提交 | 共 26 个 major、约 30 个 minor，全部处理（逐条结果见改动记录 0024 第 2.2 节）；主要变化：库内锁定不再构成口令预言机、iam 专用受众、客户端 IP 还原规则、应用的目标可管理性、全局锁顺序与签发读序、审计操作者租户校验与 30 天下限、DLQ 重放例外、`app.changed` 列为第二项广播例外、租户事件必须按版本合并、资源字段零值校验、任务拆分与共享端口重排、事件样例入库 |
| 2026-11-09 | 仓库所有者 | 决定 Q1（方案 b）、Q2、Q4、Q5、Q7、Q10、Q11、Q12，其中 Q4 / Q11 登记为已知风险 | ADR-0025～0028 保持「提议」，待所有者后续评审 |
| 2026-11-09 | 仓库所有者 | **批准**：接受 ADR-0025～0028；Q3、Q8、Q9 按建议定稿 | 规范修订 N-8、N-12、N-16 随改动记录 0025 完成；Q8 的代码收紧并入 P-A1；实现任务编号顺延为 0026～0034 |

## 附录 A 遗留事项（本设计新增，N-xx）

| 编号 | 事项 | 落地 |
|---|---|---|
| N-1 | `pkg/audit`（脱敏、AuditRecord 构造、outbox 辅助）；失败操作审计 | P-A2；失败审计 P4，见 [P4 IAM 设计](p4-iam.md) §5.11 |
| N-2 | `pkg/iamclient`：RoleProvider、OrgExpander（+ 缓存）、权限 / AK 缓存失效广播订阅器、清除上游令牌、iam 专用受众的服务令牌 | P-A1 |
| N-3 | `pkg/db.Partman` 分区创建后的权限钩子（撤销应用账号的 UPDATE、DELETE 和 TRUNCATE） | [0027](../0027-pkg-audit-and-partition-grants.md) 已提供钩子，iam 已接入 |
| N-4 | `pkg/authn.PrincipalTokenVerifier` 按 kid 限定主体类型与服务名（原定 P4 前，现前移） | P-A1 |
| N-5 | iotctl：NATS stream 初始化（L-22）；iam 种子改由 `iam seed demo`，iotctl 不持有内部私钥 | T7 |
| N-6 | Sloth 生成工具链（引入后由规格生成 SLO 告警并删除 T7 手写的燃烧率告警） | P5（规格文件与手写告警在 T7） |
| N-7 | apigw 设计需落实第 9.3 节全部契约：吊销表按 sid / uv；租户封禁按 `aggregate_version` 合并并经 `ListTenantStates` 重建；代租户改写与 `htid`；按目标服务签发受众（发往 iam 为 `iot-internal-iam`）；客户端 IP 按可信代理自右向左还原、转发前删除 `x-forwarded-*`；匿名方法附带服务令牌；AK 进程内缓存经 `app.changed` core 广播失效、重连清空；AK 主体 `pv=0`、ID 取应用 UUID | **设计已覆盖（0037）**：apigw 设计第 5～9 节逐项落实（吊销表恢复改为 ADR-0031；AK 来源 IP 白名单移到签名校验之后，见 apigw 设计 D7）。**已完成（0039～0044）**：apigw T1～T4 实现，T6 经 `test/integration/apigw` 与 `test/e2e/iam_test.go` 验收 |
| N-8 | 规范修订：`api-design.md` §2 摘录的 buf.yaml 过时、`principal_types` 默认值（Q8）；PG-15 示例 `app:<AK>` 改为 `app:<应用 ID>`、服务主体统一为 `system:<svc>`、`pkg/principal` 的 `ID` 字段注释同步 | **规范部分已完成（0025）**：`api-design.md` §2 摘录与仓库文件一致、API-121 写明默认主体类型、PG-15 改为 `app:<应用 ID>` 与 `system:<svc>`；代码部分（grpcx 默认值收紧、`annotations.proto` 注释、`pkg/principal` 的 `ID` 注释）随 [0026](../0026-pkg-identity-authz-hardening.md) 完成 |
| N-9 | （已完成，T3）`InternalService.ListTenantStates` | T3（P1，0031） |
| N-10 | 审计小时摘要与锁定清单（防篡改） | P4，见 ADR-0065 |
| N-11 | （已完成）SEC-41 条文已随 0024 修订 | — |
| N-12 | （已完成，0025）规范修订：API-121 / AGENTS.md §6 允许「`permission` 为空 + 显式 `principal_types` + 评审说明」的本人自助方法形态（`Logout`、`AccountService`，0024 已登记偏差）；`api-design.md` 的 Device 模板为「Create 必填」字段补 `IGNORE_IF_ZERO_VALUE` | API-121 三种形态与 AGENTS.md §6 例外、API-113 与 Device 模板（0025）；0024 登记的自助方法偏差随之关闭 |
| N-13 | 各业务服务启用 `authz.WithStrictServiceScopes` 并配置按调用方的服务白名单；评估 apigw 对全部服务按目标签发受众，收敛透传令牌的横向重放 | apigw 部分**已评估（0037）**：只区分 iam（`iot-internal-iam`）与其他服务（`iot-internal`），逐服务受众会使 grpcx 透传的用户令牌在第二跳被拒（apigw 设计 D16）；product、device、pki 的 `server/wire.go` 与 `server/authorizer.go` 均已启用严格作用域与 `internal.callers` 校验。后续业务服务需沿用 |
| N-14 | `test/e2e/iam_test.go` 与 Makefile 的 iam e2e 变量（`IOT_E2E_IAM_URL` 等），验收条件含 Q5 的清理方式 | **已完成（0044）**：`test/e2e/iam_test.go`（场景清单见 apigw 设计第 16 节）；Makefile 的 e2e 变量为 `IOT_E2E_APIGW_URL`（REST 入口）、`IOT_E2E_IAM_JWT_KEY_FILE`（平台超级管理员令牌的本地签名密钥）、`IOT_E2E_IAM_SEED_PASSWORD`；测试租户编码前缀 `e2e-`，结束时停用 |
| N-15 | iam 的 Helm 工作负载 | 0088 已补齐[服务模板](../../deploy/helm/starling/README.md)和渲染校验。首次 bootstrap 由隔离作业执行，生产编排随 P5 演练。 |
| N-16 | （已完成，0025）安全规范补充可信代理与 `X-Forwarded-For` 的处理规则（取最右侧不可信地址、内部服务不读取 XFF） | SEC-67；apigw 设计按 SEC-67 落实（N-7） |
| N-17 | `ResolveAccessKey` 读取突增告警（SEC-25）：新增告警 `IotIamAccessKeyResolveBurst`，基于 `iot_iam_access_key_resolves_total`（`result` 为 `found` 与 `not_found`），规则形态与 device 的 `IotDeviceAuthContextBurst` 相同，即 10 分钟增量超过前 1 小时基线的 10 倍，并且超过一个绝对下限（下限按第 12 节容量 `ResolveAccessKey` < 200/s 与 apigw 60 秒缓存确定）；severity 为 info，`team: security` | 已完成（0148）。验收：`deploy/observability/prometheus/rules/iam.rules.yaml` 含该告警；`deploy/observability/prometheus/rules/tests/iam.rules.test.yaml` 覆盖突增触发、apigw 滚动重启（缓存冷启动）不误报两种情况；第 15 节告警表、`docs/ops/runbooks/iam/` 下的 runbook 同步补齐 |

## 附录 B P2 配套任务

P2 各服务接入时 iam 需要的代码、配置与文档修改。每项随「触发方」所列任务合入，单独小提交；没有列出的 iam 行为不需要修改。例外是 IAM-P2-10 与 IAM-P2-11：所属的 proto 包已在对账扫描范围内，新增权限码的生成代码一合入，`TestMenusReconcileWithProto` 就要求它们有菜单，因此这两项与契约的生成代码在同一次提交中合入。

### B.1 任务清单

| 编号 | 内容 | 依赖 | 验收 | 触发方 |
|---|---|---|---|---|
| IAM-P2-1 | 登记 connector：`internal.callers` 与 `connectordev1`（B.2） | 无 | B.2 的验收 | connector C6 登记 kid 与 `iam:tenantState:read`；C9 增加 `iam:rolePermission:resolve` |
| IAM-P2-2 | 登记 command：`internal.callers` 与 `commanddev1`（B.2） | 无 | 同上 | command C1 |
| IAM-P2-3 | data 增加 `iam:rolePermission:resolve`；`datadev1` 已登记，不需要修改（B.2） | 无 | 同上 | data DA-9 |
| IAM-P2-4 | 登记 push：`internal.callers` 与 `pushdev1`（B.2） | 无 | 同上 | push PU-7 |
| IAM-P2-5 | 目录对账扫描增加 `iot.scheduler.v1`、`iot.script.v1`（B.3） | 两个包的生成代码已在 `api/gen` | `TestMenusReconcileWithProto` 扫描这两个包并通过；内部权限码不在菜单与模板中 | scheduler S1 与 script-runner S5 中先开工的一方，一次提交加入两个包 |
| IAM-P2-6 | connector 的菜单与角色模板（B.3、B.4） | IAM-P2-1 | B.4 的验收 | connector C9 |
| IAM-P2-7 | processor 的菜单（B.3），角色模板不变 | 无 | 目录单测通过 | processor PR-6 |
| IAM-P2-8 | command 的菜单与角色模板（B.3、B.4） | IAM-P2-2 | B.4 的验收 | command C8 |
| IAM-P2-9 | data 的菜单与角色模板（B.3、B.4） | IAM-P2-3 | B.4 的验收 | data DA-9 |
| IAM-P2-10 | product 解析脚本的菜单与角色模板，取值见 [product 设计](product.md) 第 9.4 节；`product` 包已在扫描范围内 | 无 | B.4 的验收 | 已完成：随 [0117](../0117-product-p2-revision-design.md) 契约合入；PS-4 不修改 iam |
| IAM-P2-11 | device 在线调试注入的菜单操作节点（B.3），角色模板不变：`tenant_admin` 的 `device:device:*` 已包含 `device:device:debug` | 无 | 目录单测通过 | 已完成：随 [0118](../0118-device-p2-revision-design.md) 契约合入 |
| IAM-P2-12 | 吊销与停用事件的契约测试（B.5） | 无 | B.5 的用例通过 | push PU-4 |
| IAM-P2-13 | `IotIamAccessKeyResolveBurst` 告警（B.6，N-17） | 无 | B.6 的规则测试通过 | 不依赖 P2 服务，在 P2 压测（connector C11、command C8）之前完成 |
| IAM-P2-14 | 核对第 12 节的审计容量（B.7） | command C8 | B.7 的核对结果写入改动记录 | command C8 的压测 |

`services/iam/internal/data/catalog/` 与 `services/iam/conf/conf.go` 会被多个任务修改。后合入的一方先整合主线，`catalog_version` 取合入时的最大值加 1，并重新生成 `templateDigests` 中该版本的摘要。目录同步只在库中版本较小时重写内置角色，版本号重复会使后合入的模板不生效，`catalog_test.go` 对此已有校验。

### B.2 调用方与签发方

`internal.callers` 写在 `services/iam/conf/conf.go` 的默认值中，`conf_test.go` 同步。`configs/iam.yaml` 没有覆盖它。

| 调用方 | 取值 | kid | 用途 |
|---|---|---|---|
| connector | `[iam:tenantState:read, iam:rolePermission:resolve]` | `connectordev1`（新增） | 租户状态全量对账；管理接口的功能级授权 |
| command | `[iam:rolePermission:resolve]` | `commanddev1`（新增） | 北向接口的功能级授权 |
| data | `[iam:tenantState:read, iam:rolePermission:resolve]` | `datadev1`（已有） | 租户档位对账（data-writer）；北向接口的功能级授权（data-api） |
| push | `[iam:rolePermission:resolve]` | `pushdev1`（新增） | 按更新类型授权；核对租户权限版本 |

- processor、scheduler、script-runner 不调用 iam，不登记。`iam:department:expand` 没有新的调用方：P2 各服务把令牌中的部门原值交给 device，由 device 展开。
- 每个新增 kid 修改以下位置，签发方只取 `service` 主体：

  | 位置 | 修改 |
  |---|---|
  | `configs/iam.yaml` | `principal_token.keys.<kid>`：`service: <服务名>`、`principal_types: [service]` |
  | `deploy/compose/docker-compose.yaml` 的 iam | 环境变量 `IOT_IAM_PRINCIPAL_TOKEN__KEYS__<KID>__PUBLIC_KEY_FILE`，secret `principal_<kid>_pub` |
  | `Makefile` 的 `COMPOSE_KEY_IDS` | `commanddev1`、`pushdev1`（`connectordev1`、`datadev1` 已有） |
  | `deploy/helm/starling/templates/_helpers.tpl` 的 `$issuers` | iam 一项追加 connector、command、push |

- 验收：`conf_test.go` 核对全部调用方的取值；装配集成测试以每个新增服务的令牌调用获授权的方法成功，调用未授权的方法得到 `PERMISSION_DENIED`，且 `iot_iam_internal_calls_total{result="denied"}` 按该调用方预先出现；以 connector 的 kid 签发 `sub` 为 command 的令牌被拒绝。
- 生产发布顺序沿用第 18 节：先发布 iam 的公钥与白名单，再启用调用方的签发。

### B.3 菜单节点

以下为 `menus.yaml` 的增量，编码满足 `^[a-z][a-z0-9-]{1,63}$`，层级不超过 5 层。节点的权限码与第 9.5 节的菜单表一致。

**connector（IAM-P2-6）**，位于「设备管理 `device`」→「设备 `device-device`」的 `children` 末尾：

```yaml
- code: device-session
  kind: page
  name: {zh: 接入会话, en: "Connection session"}
  permission: connector:deviceSession:read
  path: /device/devices/:device/session
  sort_order: 80
  children:
    - {code: device-session-disconnect, kind: action, name: {zh: 断开连接, en: "Disconnect"}, permission: connector:deviceSession:disconnect, sort_order: 10}
```

**processor（IAM-P2-7）**，位于「平台管理 `platform`」的 `children` 末尾：

```yaml
- code: platform-uplink-script-circuit
  kind: page
  name: {zh: 上行脚本熔断, en: "Uplink script circuits"}
  permission: processor:scriptCircuit:read
  path: /platform/products/:product/uplink-script-circuit
  icon: circuit
  sort_order: 30
  children:
    - {code: platform-uplink-script-circuit-open, kind: action, name: {zh: 打开, en: "Open"}, permission: processor:scriptCircuit:open, sort_order: 10}
    - {code: platform-uplink-script-circuit-reset, kind: action, name: {zh: 重置, en: "Reset"}, permission: processor:scriptCircuit:reset, sort_order: 20}
```

**command（IAM-P2-8）**：指令记录位于 `device-device` 的 `children` 末尾，广播位于「设备管理 `device`」的 `children` 末尾，下行脚本熔断位于「平台管理 `platform`」的 `children` 末尾。

```yaml
# device-device 的子节点
- code: device-command
  kind: page
  name: {zh: 指令记录, en: "Commands"}
  permission: command:command:read
  path: /device/devices/:device/commands
  sort_order: 90
  children:
    - {code: device-command-set-property, kind: action, name: {zh: 设置属性, en: "Set properties"}, permission: command:property:set, sort_order: 10}
    - {code: device-command-fetch-property, kind: action, name: {zh: 读取属性, en: "Fetch properties"}, permission: command:property:fetch, sort_order: 20}
    - {code: device-command-invoke-service, kind: action, name: {zh: 调用服务, en: "Invoke service"}, permission: command:service:invoke, sort_order: 30}
    - {code: device-command-send-message, kind: action, name: {zh: 发送自定义报文, en: "Send message"}, permission: command:message:send, sort_order: 40}
    - {code: device-command-cancel, kind: action, name: {zh: 取消, en: "Cancel"}, permission: command:command:cancel, sort_order: 50}
# device 的子节点
- code: device-broadcast
  kind: page
  name: {zh: 广播, en: "Broadcasts"}
  permission: command:broadcast:read
  path: /device/broadcasts
  icon: broadcast
  sort_order: 50
  children:
    - {code: device-broadcast-create, kind: action, name: {zh: 发起广播, en: "Create"}, permission: command:broadcast:create, sort_order: 10}
# platform 的子节点
- code: platform-downlink-script-circuit
  kind: page
  name: {zh: 下行脚本熔断, en: "Downlink script circuits"}
  permission: command:scriptCircuit:read
  path: /platform/products/:product/downlink-script-circuit
  icon: circuit
  sort_order: 40
  children:
    - {code: platform-downlink-script-circuit-open, kind: action, name: {zh: 打开, en: "Open"}, permission: command:scriptCircuit:open, sort_order: 10}
    - {code: platform-downlink-script-circuit-reset, kind: action, name: {zh: 重置, en: "Reset"}, permission: command:scriptCircuit:reset, sort_order: 20}
```

**data（IAM-P2-9）**，两个新的顶层目录，位于文件末尾：

```yaml
- code: data
  kind: directory
  name: {zh: 数据查询, en: "Data"}
  icon: data
  sort_order: 70
  children:
    - {code: data-property, kind: page, name: {zh: 设备数据, en: "Device data"}, permission: data:property:read, path: /device/devices/:device/properties, sort_order: 10}
    - {code: data-event-log, kind: page, name: {zh: 事件记录, en: "Event logs"}, permission: data:eventLog:read, path: /data/event-logs, sort_order: 20}
    - {code: data-status-log, kind: page, name: {zh: 上下线记录, en: "Status logs"}, permission: data:statusLog:read, path: /data/status-logs, sort_order: 30}
    - {code: data-message-log, kind: page, name: {zh: 报文日志, en: "Message logs"}, permission: data:messageLog:read, path: /data/message-logs, sort_order: 40}
    - {code: data-connection-log, kind: page, name: {zh: 连接日志, en: "Connection logs"}, permission: data:connectionLog:read, path: /data/connection-logs, sort_order: 50}
    - {code: data-message-trace, kind: page, name: {zh: 消息追踪, en: "Message traces"}, permission: data:messageTrace:read, path: /data/message-traces, sort_order: 60}
- code: platform-ops
  kind: directory
  name: {zh: 平台运维, en: "Platform operations"}
  icon: platform-ops
  sort_order: 80
  platform_only: true
  children:
    - code: platform-ops-dlq-message
      kind: page
      name: {zh: 死信, en: "Dead letters"}
      permission: data:dlqMessage:read
      path: /platform-ops/dlq-messages
      sort_order: 10
      children:
        - {code: platform-ops-dlq-message-replay, kind: action, name: {zh: 重放, en: "Replay"}, permission: data:dlqMessage:replay, sort_order: 10}
        - {code: platform-ops-dlq-message-discard, kind: action, name: {zh: 丢弃, en: "Discard"}, permission: data:dlqMessage:discard, sort_order: 20}
    - code: platform-ops-dlq-replay-task
      kind: page
      name: {zh: 批量重放任务, en: "Replay tasks"}
      permission: data:dlqReplayTask:read
      path: /platform-ops/dlq-replay-tasks
      sort_order: 20
      children:
        - {code: platform-ops-dlq-replay-task-create, kind: action, name: {zh: 新建, en: "Create"}, permission: data:dlqReplayTask:create, sort_order: 10}
        - {code: platform-ops-dlq-replay-task-cancel, kind: action, name: {zh: 取消, en: "Cancel"}, permission: data:dlqReplayTask:cancel, sort_order: 20}
```

**device（IAM-P2-11）**，位于 `device-device` 的 `children`：

```yaml
- {code: device-device-debug, kind: action, name: {zh: 在线调试, en: "Debug"}, permission: device:device:debug, sort_order: 75}
```

- `catalog_test.go` 的 `catalogPackages` 随各任务追加 `iot.connector.v1`、`iot.processor.v1`、`iot.command.v1`、`iot.data.v1`，并空导入其生成代码。已在扫描范围内的包新增方法时，菜单必须与生成代码同一次提交，否则对账测试失败。
- `iot.scheduler.v1`、`iot.script.v1` 只有内部方法。内部权限码不写入 `menus.yaml` 与角色模板，登记就是纳入对账扫描，断言见 [scheduler 设计](scheduler.md)附录 B.2。
- 按第 20 节 Q9，每次修改目录的提交都递增 `catalog_version`，包括只改菜单或扫描范围的 IAM-P2-5、IAM-P2-7、IAM-P2-11；角色模板没有变化时，新版本的摘要与上一版本相同。每次递增会使全部租户重写内置角色并递增 `perm_version`，因此 IAM-P2-5 的两个包合并为一次提交。
- **脚本熔断菜单的可见范围**：平台专用节点只在请求的租户是平台租户时返回。平台人员以 `X-Tenant-Id` 代入目标租户后再取菜单，得到的是该租户的菜单，不含平台目录。控制台因此以本人所在的平台租户加载菜单，进入熔断页签后只在调用熔断接口时携带 `X-Tenant-Id`。这是已有规则，不需要修改代码。

### B.4 角色模板与测试夹具

| 模板 | connector | command | data |
|---|---|---|---|
| `platform_operator` | — | — | `data:dlqMessage:*`、`data:dlqReplayTask:*` |
| `tenant_admin` | `connector:deviceSession:*` | `command:command:*`、`command:property:*`、`command:service:*`、`command:message:*`、`command:broadcast:*` | `data:property:read`、`data:eventLog:read`、`data:statusLog:read`、`data:messageLog:read`、`data:connectionLog:read`、`data:messageTrace:read` |
| `tenant_viewer` | `connector:deviceSession:read` | `command:command:read` | `data:property:read`、`data:eventLog:read`、`data:statusLog:read` |

- 模板逐资源列举。`command:*:*` 与 `data:*:*` 会匹配平台专用的脚本熔断与死信权限码，`<模块>:*:read` 不能被 `tenant_admin` 的逐资源通配覆盖，两种写法都会使目录单测失败。
- `processor:scriptCircuit:*`、`command:scriptCircuit:*` 不进入任何模板，只有 `platform_super_admin` 可以使用：处理时需要代入目标租户，而 `platform_operator` 不能代租户操作。
- `platform_operator` 增加死信权限后，角色模板中的说明「租户、套餐与平台品类管理（不能代租户操作）」改为「租户、套餐、平台品类与死信管理（不能代租户操作）」，英文同步。
- 模板增加权限后，不包含新权限的测试夹具不再覆盖内置模板，随任务一起修改：

  | 文件 | 修改 |
  |---|---|
  | `services/iam/internal/biz/user_helpers_test.go` 的 `userAdminPerms` | 增加该任务为 `tenant_admin` 增加的权限，注释中的目录版本同步 |
  | `services/iam/internal/biz/grant_test.go` 的 `deptAdminPerms` | 增加该任务为 `tenant_viewer` 增加的权限 |
  | `services/iam/internal/biz/grant_test.go` 的可授予性用例 | 每个任务增加两条：自定义管理员缺少本模块权限时，不能分配只读用户与系统管理员，`permission` 为第一个未覆盖的权限码 |
  | `services/iam/internal/data/data_integration_test.go` 的目录升级用例 | 期望的新增权限改为本任务的权限 |

- 验收：`catalog_test.go` 全部通过，包括对账、`TestTemplateCoverage` 与「普通租户模板不匹配平台专用权限码」；目录升级集成测试确认旧版本租户同步后取得新权限，`perm_version` 递增一次。
- 发布说明写明：缺少新增权限的租户自定义管理角色不能再分配 `tenant_admin`、`tenant_viewer`，需由租户管理员补上对应模块的权限（第 9.5 节）。

### B.5 吊销与停用事件的契约

push 订阅 `dom.iam.token.revoked`、`dom.iam.tenant.disabled` 判定令牌是否失效（ADR-0045）。它依赖两条事实，0148 已用 PostgreSQL 与 outbox 集成测试固定：

| 事实 | 现有实现 | 用例 |
|---|---|---|
| 停用事件的 `change_time` 等于 `tenant.sessions_not_before` | `internal/biz/tenant.go` 的停用流程以仓储写入后返回的会话下限作为事件时间，避免时钟纳秒精度与 PostgreSQL 微秒精度产生差异 | data 集成测试：停用后读取 `sessions_not_before` 与 outbox 中的事件，两者相等 |
| 每条 `token.revoked` 都带 `user_id` | `internal/data/outbox.go` 构造吊销事件时填写 | 对 `TokenRevokedPayload.Reason` 的每个取值（`UNSPECIFIED` 除外）各触发一次，断言事件的 `user_id` 非空 |

保留既有事件字段与发布路径。

### B.6 `ResolveAccessKey` 读取突增告警

`deploy/observability/prometheus/rules/iam.rules.yaml` 增加：

```yaml
- alert: IotIamAccessKeyResolveBurst
  expr: |
    sum(increase(iot_iam_access_key_resolves_total{result=~"found|not_found"}[10m])) > 6000
      and sum(increase(iot_iam_access_key_resolves_total{result=~"found|not_found"}[10m]))
        > 10 * (sum(increase(iot_iam_access_key_resolves_total{result=~"found|not_found"}[1h] offset 10m)) / 6
          or sum(increase(iot_iam_access_key_resolves_total{result=~"found|not_found"}[10m])) * 0)
  labels:
    severity: info
    service: iam
    team: security
  annotations:
    summary: "访问密钥解析突增"
    description: "近 10 分钟解析 {{ $value | humanize }} 次，超过基线 10 倍，请核对 apigw 的来源与密钥标识"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-access-key-resolve-burst.md"
```

- **下限 6000 次 / 10 分钟**：相当于 2000 个活跃访问密钥在 3 个 apigw 副本上各冷加载一次，平均 10 次/秒，为第 12 节容量 200 次/秒的 5%。低于它的突增不构成容量风险，apigw 对回源另有按 IP 每秒 10 次、每副本每秒 60 次的限额（apigw 设计第 8.6 节）。
- **apigw 滚动重启不误报**：缓存 60 秒过期，持续使用的密钥在每个副本上每 10 分钟本来就解析约 10 次；重启使每个密钥在每个副本上最多多解析一次，增量约为基线的 1.1 倍。
- 规则测试（`rules/tests/iam.rules.test.yaml`）：基线每分钟 20 次、突增到每分钟 1500 次时触发；基线每分钟 6000 次、滚动重启期间每分钟 7200 次时不触发；没有历史数据、10 分钟内 5000 次时不触发，8000 次时触发。
- 同步：第 15 节告警表增加一行；新增 `docs/ops/runbooks/iam/iot-iam-access-key-resolve-burst.md`，排查步骤为按 `result` 拆分（`not_found` 占多数时按枚举密钥处理）、对照 apigw 的 `iot_apigw_*` 认证指标找出来源 IP、确认是否有应用集中上线，处置为停用可疑应用或收紧 apigw 的回源限额；`docs/ops/runbooks/iam/README.md` 的告警表、`docs/standards/security.md` SEC-25 中「在 P2 补齐」的说明同步。

### B.7 审计容量核对

command 对每次下发写一条审计，平均约 10 次/秒，超过 P1 全部服务之和（第 12 节）。command C8 压测期间核对三项，结果写入该任务的改动记录：

- `iam-audit` 的待处理消息数在压测结束后 5 分钟内归零，期间没有进入 DLQ 的消息；
- AUDIT 流的占用不超过上限的 50%（[JetStream 容量评估](jetstream.md)）；
- `audit_log` 每条记录的平均大小（含索引），据此复核第 12 节的日增量与 365 天总量。

实测超过估算的 1.5 倍时，更新第 12 节，并按 command 设计第 20 节 Q1 决定下发审计的保存策略。

### B.8 开放问题

| 编号 | 问题 | 当前方案 | 状态 |
|---|---|---|---|
| IAM-PQ1 | B.6 的下限 6000 次 | 由容量估算得出，没有生产数据。P2 压测后按实际活跃密钥数调整 | P2 压测中约 0.1 次/秒，与每个密钥每分钟回源一次的估算相符；下限保留，生产按活跃密钥数复核 |
