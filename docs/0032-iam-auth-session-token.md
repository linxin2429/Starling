# 0032 P1 iam T4：认证、会话与令牌

| 项目 | 内容 |
|---|---|
| 编号 | 0032 |
| 日期 | 2026-11-29 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [iam 设计文档](design/iam.md) §2（G3）、§5.2、§5.3、§6.1～§6.3、§7.3、§8.2、§8.5、§9.1～§9.3、§9.6、§11、§13～§15、§17、§19（T4）；ADR-0025、ADR-0026、ADR-0027；[0028 iam T1](0028-iam-skeleton-schema-shared-ports.md)；[0030 iam T2](0030-iam-org-role-user-datascope.md)；[0031 iam T3](0031-iam-tenant-policy-bootstrap.md) |

## 一、计划

### 1.1 背景与目标

T1（0028）交付了 `session`、`login_log` 表与 Valkey 登录状态、会话吊销等共享端口，T2（0030）交付了用户、角色、数据范围合成与口令策略，
T3（0031）交付了租户停用（`sessions_not_before`）、安全策略与平台引导。T4 补齐身份根的「认证」这一层：控制台用户登录、令牌签发与刷新、
注销与会话管理，以及本人自助接口。

目标：

- `AuthService`（GenerateCaptcha、Login、RefreshToken、Logout、ChangeExpiredPassword）、`AccountService`（5 个方法）、`SessionService`
  （3 个方法）在二进制中为真实实现；
- 满足设计 G3：口令 + 验证码 + 失败锁定（自动到期）+ 口令策略；EdDSA 访问令牌（15 分钟，含 `pv`、`uv`、`sid`）；refresh 服务端只存代数与盐、
  每次轮换、重放即吊销会话族；注销与吊销经 `dom.iam.token.revoked` 传给 apigw；不可区分租户编码、登录名是否存在（错误与耗时一致）；
- 落实前序移交：0031 第 2.4 节 T4 行全部条目（停用租户拒绝登录与刷新、`sessions_not_before`、会话清理分批落库、bootstrap 超级管理员经
  ChangeExpiredPassword 首次登录、复用共享口令组件等）；0030 第 2.4 节「`UpdateRole` 数据范围与登录交错」并发用例；
- biz 单测、data 集成测试、模块内装配集成测试（鉴权矩阵、安全、并发、故障注入）齐全，`make ci` 通过。

### 1.2 范围

- 做：
  - 登录流水线（Login 与 ChangeExpiredPassword 共用）：来源可信判定与限流 → 租户解析 → Valkey 锁标记 → 只读快照（安全策略与用户）→ 验证码
    → argon2id（不存在的用户校验假哈希）→ 库内锁定（不论口令对错一律 `LOGIN_FAILED`）→ 失败计数与锁定 → 租户 / 用户状态与登录 IP 白名单
    （含平台租户强制白名单）→ 需要时重新哈希 → 会话事务（锁内复核、先读 `perm_version` 再读角色与数据范围、会话上限、登录日志、padm 告警审计）
    → 签发令牌。
  - Valkey 不可用时的降级：限流降为进程内 1/5，失败计数改用进程内计数，需要验证码的登录与平台租户登录 fail closed，库内锁定照常。
  - 访问令牌签发（`pkg/authn.UserTokenIssuer`）；refresh token 编解码（`rt1.` 前缀、定长二进制输入的 HMAC、多密钥轮换、fuzz 测试）；
    刷新的宽限与重放检测；刷新时复核租户停用、`sessions_not_before`、用户状态与登录 IP 白名单，会话策略在刷新时生效。
  - 图形验证码（`golang.org/x/image` 位图字体）。
  - 注销、本人会话管理、管理员会话管理（按数据范围、BOLA）；本人资料修改与改密。
  - 会话清理组件（leader `cleanup.iam`，停用租户的会话分批吊销、过期落库、结束 30 天后删除）。
  - 登录日志写入；会话审计值编码；新增指标 `iot_iam_valkey_fallbacks_total`。
  - proto 只改注释：`auth_service`（刷新的错误与 IP 白名单）、`account_service`（本人改密的锁定）、`session_service`（状态过滤取值）。
  - 设计文档对应段落修订。
- 不做：
  - apigw 侧的令牌校验、吊销表与客户端 IP 还原（N-7）；`InternalService` 的任何方法；应用与 AK/SK（T5）；审计落库与登录日志查询（T6）；
    部署资产、看板、告警规则与 runbook（T7）。
  - 新增迁移、新增配置键；`request_id` 去重（Q6）；修改 `PolicyBounds.Effective` 的钳制语义（理由见 1.5）。

### 1.3 方案要点

实现分 7 个切片，每个切片结束时模块可编译、测试通过：

```mermaid
flowchart LR
  S1["S1 proto 注释定稿"] --> S2["S2 公共基础<br/>端口、令牌、验证码、限流、仓储"]
  S2 --> S3["S3 登录链路<br/>验证码、登录、过期改密"]
  S3 --> S4["S4 刷新与注销"]
  S3 --> S5["S5 AccountService"]
  S4 --> S6["S6 SessionService 与会话清理"]
  S5 --> S6
  S6 --> S7["S7 并发与故障注入、文档、make ci"]
```

1. **不可区分与无预言机**：租户编码不存在、登录名不存在、口令错误三者返回同一个 `LOGIN_FAILED`，都执行一次 argon2id、都写一条登录日志
   （不存在的编码写平台租户并记 `attempted_tenant_code`），未知租户也执行同样两条只读查询；锁定、验证码、限流以「租户键 + HMAC(登录名)」与 IP
   为键，对存在与不存在的登录名对称；`ACCOUNT_LOCKED` 只由口令校验之前的 Valkey 锁标记产生（此时尚未读库）；库内锁定期内正确与错误口令的
   响应与耗时完全相同（重新哈希放在全部拒绝判定之后）；状态类错误只在口令正确后返回。
2. **锁顺序**：登录、刷新、过期改密的事务第一条语句为 `tenant` 行 `FOR SHARE`（与停用租户的 `FOR UPDATE` 串行）；随后 `iam_user`
   （登录 `FOR UPDATE`、刷新 `FOR SHARE`）、`session`；签发前先读 `perm_version` 再读角色与数据范围，交错时只会得到「旧 pv + 新数据范围」
   （客户端刷新即可），不会签出「新 pv + 旧数据范围」。刷新先在只读快照中用会话的盐校验 MAC，通过后才按会话限流并加锁，伪造令牌不取任何行锁、
   不消耗合法会话的限流额度。
3. **刷新**：加锁复核会话状态后先判定代数：当前代 → 轮换；上一代且在宽限期（默认 5 秒）内 → 重算当前代令牌、不写库；更旧或超出宽限 → 以
   `system:iam` 吊销会话、写登录日志、发 `token.revoked`，提交后返回 `REFRESH_TOKEN_REUSED`（先于租户、用户与 IP 白名单判定，窃取者在白名单外
   重放同样吊销会话族）。`sessions_not_before` 的比较留 5 秒余量，吸收副本间时钟偏差。
4. **操作者**：匿名方法的 context 中可能带 apigw 的服务主体；认证成功后的全部写入改以被认证用户为调用主体，`created_by`、事件与审计的操作者
   为 `user:<id>`；失败日志与刷新重放的吊销为 `system:iam`。
5. **装配**：三个钩子（Auth、Account、Session）经 `wireCtx` 新增的一个字段共用同一份认证组件（进程内降级限流桶、进程内失败计数、假哈希、
   指标只注册一次，注册失败即装配失败）；会话清理沿用设计中的 leader `cleanup.iam`（T5 的访问密钥清理使用独立的 `access-key-cleanup.iam`）。
6. **文件归属之外的最小改动**：`server/wire.go`（追加一个字段）、`internal/biz/generate.go`（追加两行 mockgen）、`internal/biz/versions.go`
   （文件头锁顺序注释一行）、三个 proto 的注释与生成代码、`services/iam/go.mod` / `go.sum`（新增依赖）、设计文档（修订位置与 T5 错开）。

登录成功路径的事务边界：

```mermaid
sequenceDiagram
  autonumber
  participant B as iam biz
  participant V as Valkey
  participant P as PostgreSQL
  B->>V: 限流、锁标记
  B->>P: 只读快照：安全策略、按登录名读用户
  B->>V: 失败计数、验证码（GETDEL）
  B->>B: argon2id 校验与全部拒绝判定（事务外，受并发信号量约束）；需要时重新哈希
  B->>P: 事务：tenant FOR SHARE → iam_user FOR UPDATE 锁内复核
  B->>P: 同一事务：读 perm_version → 读角色与数据范围 → 超额会话吊销 → INSERT session
  B->>P: 同一事务：清零失败计数与 last_login → 登录日志 → outbox（token.revoked、padm 审计）
  B->>B: 事务内签发访问令牌与 refresh token
  P-->>B: 提交
  B->>V: 清除失败计数
```

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam：AuthService、AccountService、SessionService 由 UNIMPLEMENTED 变为真实实现；新增后台组件「会话清理」（leader `cleanup.iam`，与设计及 NATS 授权登记一致） |
| API / proto | 只改注释：`auth_service.proto`（RefreshToken 的错误与 IP 白名单）、`account_service.proto`（ChangeAccountPassword 的 `ACCOUNT_LOCKED`）、`session_service.proto`（ListSessions 的状态过滤取值）；无新增字段、方法与错误原因，`buf breaking` 通过（`account_service.proto` 另有两处注释，详见 2.2） |
| 数据库 / 迁移 | 无新增迁移；开始写入 `session`、`login_log`，以及 `iam_user` 的认证列（失败计数、`locked_until`、`last_login_*`，不递增 revision）；会话清理删除结束 30 天以上的会话 |
| 事件契约 | 开始实际发布登录挤下线、注销、吊销、改密、重放产生的 `dom.iam.token.revoked`，以及 `audit.iam.session.{created,revoked}`、`audit.iam.user.{updated,password_changed}`；载荷契约不变 |
| 配置 / 部署 | 无新增配置键（使用已有的 `jwt`、`user_token`、`refresh`、`captcha`、`login`、`platform`、`session`）；验证码与刷新的限额、`sessions_not_before` 余量为协议常量，IP 维度的验证码阈值沿用租户策略的 `failure_threshold`（proto 契约）；Valkey 限流键前缀 `iot:rl:iam:` 不变（ACL 已覆盖） |
| 依赖 | 新增 `golang.org/x/image v0.47.0`（BSD-3-Clause，Go 官方子仓库，持续维护）：验证码需要把文本绘制为图片而标准库没有字体，只使用 `font/basicfont` 等纯 Go 包；选 v0.47.0 是因为它要求的 `x/sys`、`x/text` 与全仓现有版本相同，不引起其他模块的版本变动 |
| 指标 | 新增 `iot_iam_valkey_fallbacks_total{component}`（Valkey 不可用时限流或登录状态降级的次数，iam 不把 Valkey 计入就绪，这是观测降级的唯一信号）；其余登录、令牌、会话指标 T1 已定义 |

### 1.5 风险与回滚

| 风险 | 应对 |
|---|---|
| 登录流水线分支多，实现偏差会重新引入枚举预言机或口令预言机（错误不一致、耗时差、锁定状态不对称、降级时 fail open） | 判定顺序与结果映射在规格中逐条写定；biz 表驱动单测覆盖每个分支与对称性；装配集成测试覆盖枚举（含耗时差 < 10%）、锁定对不存在的登录名与编码、锁标记丢失、Valkey 不可用、伪造客户端 IP 与集群内直连 |
| 锁顺序错误导致死锁，或「新 pv + 旧数据范围」的令牌 | 全局锁顺序（`tenant` → `tenant_setting` → `iam_user` → `session`）写入规格与设计；并发集成测试（同一用户并发登录、登录 × 禁用 / 重置口令 / 停用租户、`UpdateRole` × 登录、刷新 × 禁用 / 停用租户、挤下线 × 刷新）断言无死锁重试与结果正确；biz 单测以 `gomock.InOrder` 守护登录、过期改密与刷新的取锁顺序 |
| 登录与刷新对租户行取 `FOR SHARE`，同一租户高并发时产生 MultiXact 开销 | 设计容量为登录 50/s、刷新 60/s，开销可接受；P5 压测验证，必要时改为 `FOR KEY SHARE`（与 `LockTenantRow` 的 `FOR UPDATE` 仍互斥） |
| 与并行的 T5 合并冲突或运行期耦合（`wire.go`、`generate.go`、设计文档、清理 leader、同包标识符） | 共享文件只追加；设计文档修订位置与 T5 错开，只有 §19 表格相邻的 T4 / T5 两行需人工合并；会话清理用 `cleanup.iam`、T5 用 `access-key-cleanup.iam`；新增未导出包级标识符含子领域词；合并注意事项写入「遗留问题」 |
| 耗时对比测试在 CI 负载下不稳定 | 三组交错执行、取中位数、每次更换主体与 IP 避免验证码与限流；argon2id 主导耗时，数据库差异远小于 10% |
| `PolicyBounds.Effective` 不按 `policy_bounds.min_password_length` 钳制普通租户已存储的 `min_length`（0031 移交的评估项） | 本任务不改：它是 T1 共享逻辑，T3 的更新语义与 proto 注释已写明「越界值须在下一次更新中一并修正」，改为钳制须同时改 Get 的返回值、proto 注释与 T3 测试；本人改密、过期改密与重置口令使用同一个 `Effective`，行为一致。登记为已知偏差 |

回滚：iam 尚未发布，回退本提交即可；无数据迁移，开发库可 `make clean-data` 重建。

### 1.6 验证方式

- 切片内：`make proto`、`make lint-proto`（S1）；`cd services/iam && go test ./...`、`go test -race -tags integration ./...`（各切片）。
- biz 单测（表驱动 + mockgen + fake clock）：登录流水线每个分支与对称性、锁定状态机（写锁同步清零、锁定期内不计数、到期后从 0 计数）、
  降级、锁内复核、库内锁定与状态拒绝时不重新哈希、取锁与签发顺序（先 pv 后角色）、刷新代数判定（轮换、宽限、重放先于租户 / 用户 / IP 判定、
  余量边界、策略收紧）、注销与会话管理、本人改密（禁用用户与已结束会话被拒）、会话清理；`audit: true` 方法的审计条数。
- data 测试：refresh 编解码（含 fuzz）、访问令牌可被 `UserTokenVerifier` 校验、验证码图片、限流键与降级（miniredis）、进程内计数；集成：
  `tenant` 行 `FOR SHARE` 与停用租户互斥、认证列不改 revision、会话仓储（状态过滤、数据范围、RLS）、清理的批量与 `SKIP LOCKED`、登录日志写入。
- 装配集成：AuthService / AccountService / SessionService 鉴权矩阵（匿名、受众不符、APP、SERVICE、权限码、数据范围、padm 代租户、跨租户 BOLA）；
  平台引导后超级管理员经 ChangeExpiredPassword 首次登录（padm 告警审计与指标）；刷新的轮换、宽限、重放、停用租户与 IP 白名单；
  `token.revoked` 经 relay 实际发布（同一用户连续吊销两个会话）；会话清理组件。
- 安全与故障注入：用户枚举（错误一致、耗时差 < 10%）、锁定对不存在的登录名与编码生效、锁定到期后响应一致、锁标记丢失与 Valkey 不可用时
  无口令预言机、break-glass 解锁后立即可登录、伪造客户端 IP 与集群内直连不能绕过白名单、ChangeExpiredPassword 不是旁路、未知来源限流。
- 收尾：`make test-integration` → `make cover-diff`（变更行 ≥ 80%）→ `make ci`。

## 二、实际改动

### 2.1 变更文件

`services/iam/` 下的路径省略该前缀。没有删除的文件。

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `api/proto/iot/iam/v1/{auth_service,account_service,session_service}.proto` | 只改注释：RefreshToken 的错误与 IP 白名单；ChangeAccountPassword 的 `ACCOUNT_LOCKED` 与 `reused`，`Account.menus` 与 `current_session` 的规则（见 2.2）；ListSessions 的状态过滤取值 |
| 修改 | `api/gen/go/iot/iam/v1/{account_service.pb.go,*_grpc.pb.go}`、`api/gen/openapi/iot/iam/v1/{auth,account,session}_service.swagger.json` | `make proto` 生成（只有注释与 openapi 描述变化） |
| 修改 | `go.mod`、`go.sum` | 新增直接依赖 `golang.org/x/image v0.47.0` |
| 修改 | `conf/conf.go` | `cache.read_timeout` / `write_timeout` 默认 250ms（见 2.2） |
| 新增 | `internal/biz/auth_ports.go`、`session_ports.go`、`mock/mock_{auth,session}.go` | 认证与会话端口、领域模型（`Session`、`LoginLogEntry`、`RefreshToken` 等）与 mockgen 生成的 mock |
| 新增 | `internal/biz/auth.go`、`auth_login.go`、`auth_claims.go`、`auth_refresh.go`、`auth_logout.go`、`auth_password.go`、`captcha.go` | 登录流水线、失败计数与锁定、会话事务、令牌声明与签发、刷新、注销、本人改密、验证码 |
| 新增 | `internal/biz/account.go`、`session.go`、`session_cleanup.go` | AccountService 用例、SessionService 用例、会话清理 |
| 新增 | `internal/biz/{auth_helpers,auth_login,auth_claims,auth_refresh,auth_logout,auth_password,captcha,account,session,session_cleanup,session_ports,session_internal}_test.go` | biz 单测 |
| 修改 | `internal/biz/generate.go` | 追加两行 mockgen |
| 修改 | `internal/biz/versions.go` | 仅文件头锁顺序注释（`tenant` 行 `FOR SHARE`） |
| 新增 | `internal/data/token.go`、`captcha.go`、`auth_limit.go`、`auth_local.go` | 访问令牌签发与 refresh 编解码、验证码图片、认证限流（Valkey + 进程内降级）、进程内失败计数 |
| 新增 | `internal/data/auth.go`、`session.go`、`session_cleanup.go`、`loginlog_write.go`、`models_{session,login_log}.go` | 认证列与 `tenant` 行 `FOR SHARE`、会话仓储、清理仓储、登录日志写入与 GORM 模型 |
| 新增 | `internal/data/{token,captcha,auth_limit,auth_local}_test.go`、`{auth,session,loginlog_write}_integration_test.go` | data 单测（含 refresh 解析 fuzz）与集成测试 |
| 修改 | `internal/data/valkey.go` | 认证路径每次 Valkey 调用加 250ms 上限（见 2.2） |
| 新增 | `internal/service/{auth,account,session}_service.go`、`convert_{auth,account,session}.go` | 三个 gRPC 入口、proto ↔ biz 转换、会话审计值编码 |
| 新增 | `internal/service/{auth,account,session}_service_test.go`、`convert_{auth,session}_test.go` | service 单测 |
| 修改 | `server/wire.go` | `wireCtx` 追加 `authKit` 字段 |
| 修改 | `server/register_auth.go`、`register_account.go`、`register_session.go` | 替换 T1 的 UNIMPLEMENTED 桩；认证组件、指标 `iot_iam_valkey_fallbacks_total`、会话清理组件 |
| 新增 | `server/register_auth{,_security,_refresh,_concurrency,_valkey}_integration_test.go`、`register_{account,session}_integration_test.go` | 装配集成测试：鉴权矩阵、功能、安全、刷新与吊销传播、并发、Valkey 故障注入、会话清理 |
| 修改 | `docs/design/iam.md` | §5.3、§6.1、§6.2、§6.3、§8.5、§9.1、§11、§13、§14、§15、§16、§17、§19 |
| 新增 | `docs/0032-iam-auth-session-token.md` | 本记录 |

### 2.2 与计划的偏差

- D12 / 9.6「Revoke 已结束的会话幂等返回当前状态、无审计」中的「已结束」按库中状态（`revoked` / `expired`）判定，不按 D14 的展示
  规则：`state = 'active'` 但已到过期时间、清理任务尚未落库的会话，`RevokeSession`、`Logout`、`RevokeAccountSession` 都照常吊销
  （`Versions.RevokeSessions` 的 `WHERE state = 'active'`），发布 `token.revoked`、审计 `session.revoked`，返回 `REVOKED`。
  原因：吊销能立即拦住该会话剩余的访问令牌（会话过期不使已签发的访问令牌失效），且三种吊销路径语义一致、无需在事务内先读会话。
- 会话清理（D15）：一轮处理中途 ctx 被取消（失去 leader 或进程退出）时，因取消而失败的租户不计入 `FailedTenants`，本轮立即结束并
  返回 nil 错误。
- Valkey 不可用的快速降级（规格 9.9 之外补充）：go-redis 在连续建连失败达到池大小之前，每条命令要经过多次建连重拨（拒绝连接时约
  1.6 秒，不响应时每次建连等 `dial_timeout` 5 秒）与命令重试，故障初期登录、验证码与刷新会超过调用方 5 秒的超时，而不是降级。
  因此 data 层给认证路径的每次 Valkey 调用（`LoginState` 各方法与认证限流的 Valkey 判定）加 250ms 的上限（代码常量
  `authValkeyCallTimeout`），超时按不可用降级；iam 的 `cache.read_timeout` / `write_timeout` 默认值改为 250ms（iam 的 Valkey 只承载认证
  路径的小命令），覆盖已建立连接不响应的情形。不新增配置键。9.9 集成测试只设 `cache.addrs`（默认连接池），断言每次调用在 4 秒内返回
  （含客户端对 UNAVAILABLE 的 3 次尝试）。这偏离了规格 D2「不修改 `conf`、`internal/data/valkey.go`」的约定：`conf/conf.go` 只改两个
  默认值，`valkey.go` 只在各方法入口包一层上限；新增的包级标识符按 D2 第 3 条带子领域词（`authValkeyCallTimeout`、
  `withAuthValkeyTimeout`、`authTimeoutLimiter`）。iam 的 Valkey 客户端只给登录状态与认证限流使用（leader 选举走 NATS），新默认值不影响其他路径。
  - 降级期间的延迟：每次 Valkey 调用都被 250ms 截断，不会进入 go-redis 的快速失败状态，因此 Valkey 不可用期间，认证路径的每次 Valkey
    调用都固定耗时约 250ms，并非只在故障初期变慢。一次登录尝试在服务端约有 3 次 Valkey 调用，耗时约 1 秒（9.9 实测平台租户与
    ALWAYS 约 0.9 秒）；客户端对 UNAVAILABLE 重试 3 次，合计约 2.75 秒，比测试上限 4 秒少约 1.3 秒，比调用方 5 秒超时少约 2.3 秒。
  - 偶发延迟同样触发降级：Valkey 单次延迟超过 250ms（例如 fork 持久化）时，该次调用也按不可用处理。限流与失败计数会降级到进程内，
    平台租户登录和需要验证码的登录会因此 fail closed，返回 UNAVAILABLE。这是为了让 Valkey 故障时认证仍能在调用方超时之前返回而作的
    取舍。降级可通过 `iot_iam_valkey_fallbacks_total` 观测，对应的 runbook 与告警由 T7 补齐。
- proto 注释（S1 之外）：`account_service.proto` 除 ChangeAccountPassword 的 `ACCOUNT_LOCKED` / `reused` 说明外，还补充了
  `Account.menus`（上级不可见的节点不返回，没有可见子节点的目录不返回）与 `ListAccountSessionsResponse.current_session`（只在当前会话
  出现在 `sessions` 中时给出，否则为空）两处注释。理由是 S5 定下的两条规则：不返回上级不可见的孤立节点；主体的会话不在返回列表中时标出它
  没有用处。只改注释，线上格式不变，`buf breaking` 不受影响。
- 库内锁定期内的计数（规格 D5 第 10 步、D6 第 5 条，评审后修改）：原规格为「库内锁定期内不计数、不写 Valkey」。这样锁标记写入失败、
  丢失或 Valkey 降级时，库内锁定的登录名永远不会出现验证码与 `ACCOUNT_LOCKED`，而不存在的登录名会，几次尝试即可判断登录名是否存在。
  改为：库内不计数、不延长，Valkey / 进程内与 IP 维度照常计数（与凭据失败共用 `countSubjectFailure`）。代价是库内锁定的用户在 Valkey
  计数达到上限后得到一个从当时起算 `lock_duration` 的锁标记，可能晚于库内锁定到期（与不存在的登录名相同）。规格与设计 §6.1、§14 同步。
- Valkey 降级 fail closed 时（平台租户、需要验证码、本人改密的平台租户分支）返回的 `UNAVAILABLE` 以首次降级的 Valkey 错误为原因
  （`authAttempt.degradedCause`），边界日志可见具体的失败命令与原因；对外的 reason、code 与指标不变。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `cd services/iam && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `cd services/iam && go test -race ./...` | 全部通过 |
| `cd services/iam && golangci-lint run ./...`（含 `--build-tags integration`） | 0 issues |
| `make fmt` | 通过，无文件变化 |
| `make test-integration`（全部模块） | 通过：7 个模块、53 个包 ok、0 失败；iam `server` 包约 250 秒（鉴权矩阵、登录与过期改密、安全、刷新与吊销传播、并发、Valkey 故障注入、会话清理） |
| `make docs-lint` | 通过：markdownlint 0 issues、170 个 Mermaid 图渲染通过、改动记录命名检查通过 |
| `make cover-diff BASE=main`（合并单元与集成测试覆盖率，`make ci` 内执行） | 变更行覆盖率 94.06%（2028/2156），门禁 80%；最低为 `server/register_auth.go` 79.41%、`data/auth.go` 76.47%（未覆盖的是装配与数据库错误分支） |
| `make ci` | 通过：lint（全部模块 0 issues、errcodes、archcheck、actionlint）、docs-lint、`-race` 单测（0 失败）、test-scripts（17 项通过）、覆盖率门禁（`pkg/` 96.26%、`services/iam/internal/biz` 98.24%）、cover-diff、gitleaks（no leaks found） |

评审后补强的测试：

- 库内锁定（无锁标记）的登录名与不存在的登录名在连续 max_failures + 1 次尝试中响应序列、Valkey 与进程内计数完全相同（biz 单测含 Valkey
  可用与降级两种；装配集成测试 `authITDBLockWithoutMarker` 用真实 Valkey 对照）；
- Valkey 锁标记只由 Valkey 计数产生：库内返回 `locked_until` 而 Valkey 计数未达上限时不写锁标记；`TestAuthLoginLockout` 中库内锁定时间与
  `now + lock_duration` 不同，锁标记的值固定来自 Valkey 路径；
- 降级 fail closed 的 `UNAVAILABLE` 满足 `errors.Is(err, ErrStateUnavailable)`（登录的平台租户、验证码两条分支与本人改密）。

### 2.4 遗留问题与后续事项

- T7 必做（Valkey 降级运维）：`observability.md` 登记 `iot_iam_valkey_fallbacks_total`；告警 `IotIamValkeyFallback`（增长即 warning）、
  `IotIamPlatformAdminLogin`、`IotIamPlatformLoginFailures`、`IotIamRefreshReuseSpike`、`IotIamLoginFailureSpike`；runbook 说明 Valkey 不可用时的
  登录行为（平台租户与需要验证码的登录 fail closed）、降级期间的认证延迟、Valkey 偶发延迟导致平台租户登录返回 UNAVAILABLE 时如何处理
  （见 2.2），以及 refresh 密钥轮换（旧 kid 保留到会话绝对超时）。
- T5（已先合入 main）：会话清理使用设计中的 leader `cleanup.iam`，T5 的访问密钥清理使用 `access-key-cleanup.iam`，两者不得合并为同名键；
  设计文档 §19 表格的 T4 行与 T5 行各自修改，已一并保留。
- T2 顺延项（0030 §2.4）：「`ResetUserPassword` 禁止重置自己」的 proto 注释同步仍未做：它在 `user_service.proto`（T2 归属），T4 只改
  auth / account / session 三个 proto 的注释，继续顺延到下一次修改 `user_service.proto` 的任务。
- T6：登录日志查询复用 `internal/data/models_login_log.go` 的 `loginLogModel`；登录日志 ID 为 `created_at` 时刻的 UUIDv7，`GetLoginLog`
  可按 ID 时间定位分区；平台租户中的 `attempted_tenant_code` 供平台审计员发现探测。
- apigw（N-7）：刷新请求同样须附带 apigw 服务令牌与 `x-iot-client-ip`（刷新执行登录 IP 白名单）；可评估按租户 `sessions_not_before`
  拒绝停用前签发的访问令牌（当前设计只保证不能刷新）。
- 全服务：设计 §15 的业务 span（`iam.<Usecase>`）尚未在任何 iam 任务实现，统一补齐。
- 已知偏差：`PolicyBounds.Effective` 不按 `policy_bounds.min_password_length` 钳制普通租户的 `min_length`（见 1.5）；本人改密、过期改密、
  重置口令与 UpdateSecurityPolicy 的语义一致。
- 已知限制：停用前签发的访问令牌在重新启用后仍可用到过期（≤ 15 分钟）；`sessions_not_before` 的 5 秒余量使停用后 5 秒内重新启用期间
  建立的会话不能刷新；验证码为位图字体，抗 OCR 能力有限（P1 接受，与锁定、限流组合使用）。
- 已知限制（rehash 与锁内复核）：会话事务的锁内复核逐字节比较口令哈希（规格 D8），本人改密的锁内复核同样逐字节比较口令哈希与历史
  （规格 D13 第 5 步）。rehash 写回只改 `password_hash`，不改 `password_updated_at`、`password_history`、`revision`，因此上调 argon2id
  参数后有两种表现：
  1. 同一用户的两个登录请求并发且都需要 rehash 时，先提交的请求写回新哈希，后一个请求在锁内看到哈希变化，即使口令正确也返回
     `LOGIN_FAILED`（登录日志原因 `user_changed`，与真正的并发改密不可区分）。
  2. 用户在一个设备上调用 ChangeAccountPassword、处于事务外的校验与新口令哈希窗口内时，同一用户在另一设备的登录提交了 rehash 写回，
     改密事务在锁内看到哈希变化，即使口令并未被修改也返回 `CONFLICT`。
  两者都只在参数升级后的首批并发请求中偶发，重试即可成功，无安全影响。若改为比较「是否执行过 SetPassword」（`password_updated_at` /
  `password_history`）而不是哈希字节，可同时消除两种表现，属于规格变更，需另行确认。
