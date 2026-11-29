# 0033 P1 iam T5：应用与 AK/SK

| 项目 | 内容 |
|---|---|
| 编号 | 0033 |
| 日期 | 2026-11-29 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [iam 设计文档](design/iam.md) §2（G4）、§5.3、§6.4、§7.4、§8.2、§8.3、§9.1～§9.4、§9.6、§10、§11、§14、§15、§17、§19（T5）；ADR-0025～0028；[0028 iam T1](0028-iam-skeleton-schema-shared-ports.md)；[0029 GORM 数据访问](0029-gorm-data-access.md)；[0030 iam T2](0030-iam-org-role-user-datascope.md)；[0031 iam T3](0031-iam-tenant-policy-bootstrap.md) |

## 一、计划

### 1.1 背景与目标

T1（0028）建好了 `app`、`app_access_key` 表与「按负责人禁用应用」的共享端口，T2（0030）在 `grant` 中提供了应用的目标可管理性判定与数据范围合成，T3（0031）落地了租户、套餐与 `open_api` 功能开关。T5 补齐开放平台这一块：应用与访问密钥（AK/SK）的管理接口、供 apigw 校验签名的 `ResolveAccessKey`，以及过期密钥的清理。

目标：

- `AppService` 的 12 个方法在二进制中为真实实现：应用的增删改查、禁用 / 启用，访问密钥的创建、查询、删除与轮换；
- `InternalService.ResolveAccessKey` 为真实实现：调用方只限 apigw（白名单之外 biz 再校验一次），按调用方计数；AK 不存在、已过期、应用已禁用、负责人无效、租户已停用、租户未开通 `open_api` 或属于平台租户时统一返回 `ACCESS_KEY_NOT_FOUND`；
- SK 以 `pkg/crypto` 信封加密保存，加解密都在业务事务之外；每个应用最多 2 个有效密钥，并发创建也不超过；
- 应用与密钥的每次变化同事务发布 `dom.iam.app.changed` 并写审计；过期 30 天的密钥由后台组件清理；
- 落实前序任务移交的事项：0031 第 2.4 节（`ResolveAccessKey` 按功能开关与租户状态判定、平台租户不开放 `AppService`）与 0030 第 2.4 节（负责人联动禁用应用的审计带前后值）；
- 满足 G4 中属于 iam 的部分；biz 单测、data 集成测试、模块内装配集成测试（含鉴权矩阵、并发与安全用例）齐全，`make ci` 通过。

### 1.2 范围

- 做：
  - `AppService`：GetApp、ListApps（过滤 state、display_name 前缀，排序 create_time、display_name，按调用方数据范围过滤）、CreateApp、UpdateApp（display_name、description、roles、scopes、ip_allowlist、rate_limit、owner）、DeleteApp（force）、DisableApp、EnableApp、GetAccessKey、ListAccessKeys、CreateAccessKey、DeleteAccessKey、RotateAccessKey。
  - 调用方与可授予性：只接受用户主体（proto 已声明）；全部方法要求租户开通 `open_api`，平台租户一律 `FEATURE_NOT_ENABLED`；角色与 scopes 的可授予性；应用的目标可管理性同时按修改前与修改后判定；负责人移交、代租户创建必须指定负责人。
  - `InternalService.ResolveAccessKey`：AK 格式 `ak1-{租户 32 位十六进制}-{26 位 base32}`（ADR-0025），在同一只读快照中读取租户、密钥、应用、角色与负责人部门并合成数据范围，事务外解密 SK。
  - 过期访问密钥清理组件：leader `access-key-cleanup.iam`（组件自有 Elector，常量 `accessKeyCleanupLeader`；T4 的会话清理使用 `cleanup.iam`，两个 key 互不冲突），每小时逐租户分批删除过期超过 30 天的密钥，跳过正被其他事务锁定的密钥。
  - 负责人被禁用或删除时联动禁用应用的审计记录前后值（修改 T1 的 `DisableAppsByOwner` 与 T2 的审计构造，改动小且局部）。
  - proto 只改 `app_service.proto` 的注释（轮换、有效期、负责人、上限等规则写入契约）并重新生成；设计文档对应段落修订。
- 不做：
  - apigw 侧的签名校验、AK 缓存与 `app.changed` 订阅（N-7）；`request_id` 去重（Q6，待 apigw 设计）；SK 不出 iam 的方案（Q11，已登记为已知风险）。
  - 登录、会话与会话清理（T4）；审计落库（T6）；compose、看板、告警与 runbook（T7）。
  - 新增迁移、配置键与第三方依赖。

### 1.3 方案要点

实现分 7 个切片，每个切片结束时模块可编译、测试通过：

```mermaid
flowchart LR
  S1["S1 契约注释<br/>app_service.proto"] --> S2["S2 领域模型与数据层<br/>仓储、SK 加密、AK 生成"]
  S2 --> S3["S3 应用用例<br/>AppService 应用方法、联动审计值"]
  S3 --> S4["S4 访问密钥<br/>创建、轮换、删除、查询"]
  S4 --> S5["S5 ResolveAccessKey<br/>只放行 apigw"]
  S4 --> S6["S6 过期密钥清理组件"]
  S5 --> S7["S7 文档与 make ci"]
  S6 --> S7
```

1. **调用方与功能开关**：每个 `AppService` 方法先解析调用方，再判定租户是否开通 `open_api`（平台租户直接拒绝），之后才校验输入与进入事务。
2. **锁与事务**：严格遵守全局锁顺序（`tenant_setting` → 被引用的 `role` → `iam_user` → `app` / `app_access_key`）。会改变应用数据范围输入的写操作（CreateApp、EnableApp，以及掩码含 `roles` 或 `owner` 的 UpdateApp）先取租户级锁，与 `UpdateRole`、`DisableUser`、`DeleteUser`、调部门串行，消除「负责人移交 × 角色放宽数据范围」的写偏斜；其余写操作只锁应用行，之后只做无锁读取，因此与「禁用负责人时对应用行加排他锁」的联动不成环。`CreateAccessKey` 先锁应用行再统计有效密钥数。
3. **目标可管理性**：沿用 T2 的 `GrantChecker.CheckManageApp`；`UpdateApp` 同时判定修改前与修改后的应用（防止清空 scopes、移交负责人等手段把应用改成调用方无法覆盖的样子）；新增角色与 scopes 另做可授予性判定。
4. **访问密钥**：AK 由 biz 定义格式、data 用 `crypto/rand` 生成；SK 为 32 字节随机数的 base64url，信封加密的 AAD 绑定 `{租户, app_access_key, secret, 密钥行 ID}`。轮换时旧密钥的过期时间只缩短不延长，轮换后有效密钥（含宽限中的旧密钥）不超过 2 个。
5. **事件与审计**：应用级变化（更新、禁用、启用、删除）发布带该应用全部 AK 的 `app.changed`，删除与轮换密钥只列出相关 AK；新建应用与密钥不发布事件。审计按「每个被改动的资源各记一条」：轮换记旧密钥 `access_key.rotated` 与新密钥 `access_key.created` 两条，强制删除应用另为每个被删的密钥记一条。
6. **清理组件**：使用独立的 leader `access-key-cleanup.iam`（常量 `accessKeyCleanupLeader`），组件自建 Elector；同一 key 的两个 Elector 只有一个能当选，T4 的会话清理使用已登记的 `cleanup.iam`，两个组件各用自己的 key。删除不锁应用行，以 `FOR UPDATE SKIP LOCKED` 选取要删除的密钥，不会与强制删除应用互相等待；删除是幂等的，不需要 fencing token。
7. **`ResolveAccessKey` 的未命中**：只在列出的判定点（租户、密钥、应用、负责人状态等）产生内部哨兵，统一计 `not_found` 并返回 `ACCESS_KEY_NOT_FOUND`；其余错误与解密失败原样返回，不伪装、不计数。
8. **共享文件最小改动**：`internal/service/internal.go`（增加字段）、`internal/biz/generate.go`（mockgen 行）、`internal/biz/versions.go`（`OwnedApp` 增加前后值字段）、`internal/data/revoker.go`（`DisableAppsByOwner` 读出前后值）、`internal/biz/user.go`（联动审计带前后值）、`api/proto/iot/iam/v1/app_service.proto`（仅注释）与生成代码、`docs/design/iam.md`、`docs/standards/messaging-nats.md`（iam leader 租约 KV 清单只追加 `access-key-cleanup.iam`）；新建的 `internal/service/convert_app.go` 不在设计 §19 的文件归属范围内，但与 T2、T3 的转换文件惯例一致；`server/wire.go` 与 `conf` 不改。

访问密钥的创建与解析：

```mermaid
sequenceDiagram
  autonumber
  participant U as 管理员
  participant G as apigw
  participant B as iam biz
  participant K as Envelope（KMS + DEK）
  participant P as PostgreSQL
  U->>B: CreateAccessKey（应用、有效期）
  B->>B: 调用方、open_api、有效期校验；生成密钥 ID、AK 与 SK
  B->>K: SealSecret（事务外，AAD 绑定租户、表、列与密钥 ID）
  B->>P: 事务：锁应用行，目标可管理性，应用有效，有效密钥数小于 2，写入密钥与审计
  B-->>U: AccessKey（SK 明文只返回这一次）
  G->>B: ResolveAccessKey（apigw 服务令牌）
  B->>B: 校验调用方为 apigw，从 AK 解析租户
  B->>P: 只读快照：租户状态与 open_api、密钥、应用、角色、负责人部门
  B->>K: OpenSecret（事务外）
  B-->>G: SK、应用、角色、scopes、数据范围、白名单、限流、过期时间
```

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam：`AppService` 与 `InternalService.ResolveAccessKey` 由 UNIMPLEMENTED 变为真实实现；新增后台组件「过期访问密钥清理」 |
| API / proto | 只修订 `app_service.proto` 的注释（负责人、上限、修改前后的目标可管理性、轮换与有效期规则、`expire_time` 与 `ttl` 二选一、`request_id` 暂不去重），重新生成 `app_service` 的 Go 代码与 OpenAPI；无新增方法、字段与错误原因，`buf breaking` 通过 |
| 数据库 / 迁移 | 无新增迁移；开始写入 `app`、`app_access_key` 与应用的 `role_binding` |
| 事件契约 | 开始由 `AppService` 发布 `dom.iam.app.changed`（更新、禁用、启用、删除应用，删除与轮换密钥），以及 `audit.iam.app.*`、`audit.iam.access_key.*`；负责人联动的 `audit.iam.app.disabled` 开始带前后值；载荷契约不变 |
| 配置 / 部署 | 无新增配置键（使用 T1 已有的 `internal.callers`，`iam:accessKey:resolve` 只授予 apigw）；清理组件开始竞选 leader key `access-key-cleanup.iam`（登记在设计 §4 与 `messaging-nats.md` 的 iam leader 租约 KV 清单）；新增指标 `iot_iam_expired_access_keys_deleted_total` |

### 1.5 风险与回滚

| 风险 | 应对 |
|---|---|
| 与并行的 T4 修改同一批共享文件（`biz/generate.go`、`service/internal.go`、设计文档等） | 改动小且局部，只追加字段与行、不重排；`generate.go` 的新行不放在文件末尾；设计 §4 组件表的后台组件单元格与 §19 的 T4、T5 两行可能与 T4 的修订冲突，合并时两边的修订都保留；规格中逐一列出，合入时按清单核对 |
| 两个清理组件竞选同一个 leader key 时只有一个能运行 | 两个组件使用不同的 leader key（会话清理 `cleanup.iam`，访问密钥清理 `access-key-cleanup.iam`）；装配集成测试断言 `access-key-cleanup.iam` 被本组件竞选 |
| 过期密钥清理与强制删除应用并发删除同一批密钥时互相等待（死锁重试） | 清理以 `FOR UPDATE SKIP LOCKED` 选取要删除的行，从不等待锁；data 集成测试验证跳过被锁的行 |
| 锁顺序或写偏斜错误：负责人移交、角色放宽、禁用负责人与启用应用交错，产生越权或「负责人已禁用但应用有效」 | 会改变数据范围输入的写操作先取租户级锁；并发集成测试逐一断言结果，且不发生死锁重试 |
| 低权限管理员借签发、轮换或放宽配置接管高权限应用 | 修改前与修改后都判定目标可管理性；鉴权矩阵与安全用例覆盖签发、轮换、删除密钥与放宽白名单、清空 scopes、移交负责人、启用 |
| SK 泄露：进入审计、事件、日志，或被非 apigw 服务批量取出 | 审计值不含 SK；调用方白名单 + biz 复核 + 按调用方计数；测试断言 outbox 与库中不出现 SK 明文、加解密失败的错误信息不含 SK（访问日志只记录错误信息）；明文交给 apigw 仍是已知风险（Q11） |
| KMS 不可用时有效 AK 的解析返回 `UNAVAILABLE`、其余返回 `ACCESS_KEY_NOT_FOUND`，外部可能借 apigw 的响应差异判断 AK 是否有效 | iam 不伪装错误（fail-fast）；登记为 apigw 与 T7 的遗留事项（不缓存基础设施错误、对外响应与告警、runbook） |
| `cidr[]` 列经 database/sql 写入：pgx 对 `[]string` 编码 `cidr[]` 依赖文本格式回退 | S2 的 data 集成测试先行验证 IPv4 / IPv6 往返 |
| 联动禁用应用改为先 `FOR UPDATE` 读出前值，影响 T2 的禁用 / 删除用户路径 | 锁仍在 `iam_user` 与 `session` 之后、顺序不变；并发集成测试覆盖禁用负责人与签发密钥、修改应用、移交负责人交错且无死锁重试；T1、T2 的既有单测与集成测试全部重跑 |

回滚：iam 尚未发布，回退本提交即可；无数据迁移，开发库可 `make clean-data` 重建。

### 1.6 验证方式

- 切片内：`make proto`、`make lint-proto`（S1）；`cd services/iam && go build ./... && go test ./...`、`go test -race -tags integration ./...`（各切片）。
- biz 单测（表驱动 + mockgen）：AK 格式与字段规则、每个用例的判定分支与调用顺序（调用方、功能开关、锁、目标可管理性修改前后、可授予性、上限、幂等、事件与审计内容）、`ResolveAccessKey` 的全部未命中条件与调用方复核、清理的分批与失败继续。
- data 集成测试：唯一约束映射、`cidr[]` 往返、列表过滤排序分页与数据范围、密钥计数与过期、轮换只缩短过期时间、分批清理（跳过被锁的行）、RLS 隔离、SK 加密的 AAD 绑定、联动禁用的前后值。
- 装配集成测试：`AppService` 鉴权矩阵（系统管理员、低权限应用管理员、部门范围管理员、查看者、padm 代租户、APP、SERVICE、未认证、平台租户、未开通 `open_api` 的租户、跨租户）；`ResolveAccessKey` 调用方矩阵与指标、全部未命中条件、以解析结果实现 `authn.SecretLookup` 完成一次 AK/SK 验签；`app.changed` 经 relay 发布并被两个 core 订阅者收到；SK 不出现在 outbox 与库中；清理组件（真实选主 + 可控时钟）。
- 并发用例（断言无死锁重试）：并发 `CreateAccessKey` 不超过 2 个；轮换与创建交错；负责人移交与 `UpdateRole` 交错恰好一方被拒；启用应用、创建应用与禁用负责人交错；删除应用与创建密钥交错；`UpdateApp` 增加角色与 `DeleteRole` 交错；禁用负责人与创建密钥、修改应用描述交错；移交负责人与禁用新负责人交错。
- 收尾：`make test-integration` → `make cover-diff`（变更行 ≥ 80%）→ `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/iam/internal/biz/app_ports.go` | 应用与访问密钥的领域模型、端口（AppRepo、AccessKeyRepo、SecretSealer、CredentialGenerator、清理指标）与常量（应用数上限、有效密钥上限、有效期上限、默认宽限期、保留期） |
| 新增 | `services/iam/internal/biz/app_rules.go`、`app_rules_test.go` | 字段规则纯函数（名称、描述、scopes、白名单、限流）与 AK 格式的生成与解析 |
| 新增 | `services/iam/internal/biz/app_subject.go` | 应用全貌（`appState`）读取与目标可管理性输入 |
| 新增 | `services/iam/internal/biz/app.go`、`app_update.go` | 应用用例：Get / List / Create / Update / Delete / Disable / EnableApp |
| 新增 | `services/iam/internal/biz/app_key.go` | 访问密钥用例：Get / List / Create / Delete / RotateAccessKey |
| 新增 | `services/iam/internal/biz/app_resolve.go` | ResolveAccessKey 的 biz 实现（调用方校验、快照内读取、未命中归一、事务外解密 SK） |
| 新增 | `services/iam/internal/biz/app_cleanup.go` | 过期访问密钥清理器（逐租户分批，单租户失败继续） |
| 新增 | `services/iam/internal/biz/app_test.go`、`app_update_test.go`、`app_key_test.go`、`app_resolve_test.go`、`app_cleanup_test.go`、`app_owner_test.go`、`app_helpers_test.go` | biz 单测与测试辅助 |
| 新增 | `services/iam/internal/biz/mock/mock_app.go` | mockgen 生成 |
| 新增 | `services/iam/internal/data/models_app.go` | `app`、`app_access_key` 的 GORM 模型与列清单 |
| 新增 | `services/iam/internal/data/app.go`、`app_access_key.go` | 应用与访问密钥仓储（`cidr[]` 读写、唯一约束映射、列表过滤排序与数据范围、有效密钥计数、`FOR UPDATE SKIP LOCKED` 分批清理） |
| 新增 | `services/iam/internal/data/app_secret.go` | SK 信封加密适配器（AAD 绑定租户、表、列与密钥行 ID）与 AK / SK 生成 |
| 新增 | `services/iam/internal/data/app_unit_test.go`、`app_integration_test.go` | data 单测（含 `DisableAppsByOwner` 第一步之后的失败）与集成测试（含只改角色时的空 patch） |
| 新增 | `services/iam/internal/service/app_service.go`、`convert_app.go` | AppService 传输层与 proto 转换 |
| 新增 | `services/iam/internal/service/internal_resolve_access_key.go` | InternalService.ResolveAccessKey 传输层与响应映射 |
| 新增 | `services/iam/internal/service/app_service_test.go`、`convert_app_test.go`、`internal_resolve_access_key_test.go` | service 单测 |
| 新增 | `services/iam/server/register_app_test.go` | 清理一轮的日志分支与应用指标注册的单测 |
| 新增 | `services/iam/server/register_app_integration_test.go` | AppService 鉴权矩阵、功能、安全与装配用例（规格 8.1、8.4） |
| 新增 | `services/iam/server/register_app_resolve_integration_test.go` | 解析的装配集成测试（规格 8.2） |
| 新增 | `services/iam/server/register_app_concurrency_integration_test.go` | 并发用例（规格 8.3，断言无死锁重试） |
| 新增 | `services/iam/server/register_app_cleanup_integration_test.go` | 清理组件（真实选主 + 可控时钟）与装配断言（leader `access-key-cleanup.iam`、指标） |
| 修改 | `api/proto/iot/iam/v1/app_service.proto` | 只改注释（负责人、上限、修改前后的目标可管理性、轮换与有效期、`expire_time` 与 `ttl` 二选一、`request_id` 暂不去重） |
| 修改 | `api/gen/go/iot/iam/v1/app_service.pb.go`、`app_service_grpc.pb.go`、`api/gen/openapi/iot/iam/v1/app_service.swagger.json` | `make proto` 重新生成 |
| 修改 | `services/iam/internal/biz/generate.go` | 增加 `mock_app.go` 的 mockgen 行（插在 `department_ports.go` 行之前） |
| 修改 | `services/iam/internal/biz/versions.go` | `OwnedApp` 增加 `Before`、`After` 字段 |
| 修改 | `services/iam/internal/biz/user.go` | 负责人联动禁用应用的审计带前后值，实体与资源类型改用 T5 常量 |
| 修改 | `services/iam/internal/data/revoker.go` | `DisableAppsByOwner` 先 `FOR UPDATE` 读出前值，再 `UPDATE … RETURNING` 全部列，一次查询补角色 |
| 修改 | `services/iam/internal/service/internal.go` | InternalService 增加 `accessKeys` 字段 |
| 修改 | `services/iam/server/register_app.go` | 装配 AppService，为 InternalService 注入 AK 解析（与 AppService 共用 SK 加密实例），返回过期访问密钥清理组件（leader `access-key-cleanup.iam`）并注册指标 |
| 修改 | `docs/design/iam.md` | §4、§5.3、§6.4、§7.4、§8.2、§9.1、§9.4、§10、§15、§16、§17、§19 按规格修订（见 2.2） |
| 修改 | `docs/standards/messaging-nats.md` | iam 行的 leader 租约 KV 清单追加 `access-key-cleanup.iam` |
| 新增 | `docs/0033-iam-app-access-key.md` | 本记录 |
| 删除 | 无 | |

无新增迁移、配置键与第三方依赖（`go.mod` / `go.sum` 未变）。

### 2.2 与计划的偏差

过期密钥清理与文档（规格 S6、S7）：

| 偏差 | 原因 |
|---|---|
| 设计 §19 原文为「组件复用 leader `cleanup.iam`」，实现使用独立 key `access-key-cleanup.iam`（常量 `accessKeyCleanupLeader`） | `pkg/leader` 以 `kv.Create(key)` 竞选，同一 key 全集群只有一个持有者；T4 的会话清理使用已登记的 `cleanup.iam`，两个组件共用一个 key 会让其中一个永不运行。设计 §4、§7.4、§19 与 `messaging-nats.md` 已同步 |
| 规格第 10 节第 1 条要求 T5 不改设计 §4 组件表第 101 行；实际在该行的后台组件单元格中补了「访问密钥清理（leader `access-key-cleanup.iam`）」 | 新 key 必须在组件表中登记；该单元格可能与 T4 的修订冲突，合并时两边都保留 |
| `services/iam/conf/conf.go` 的 `Leader` 注释未列出 `access-key-cleanup.iam` | 该文件不在 T5 的文件归属内，规格规定不改 `conf`；登记为遗留事项 |
| `DisableAppsByOwner` 后续步骤失败的单测写在 `internal/data/app_unit_test.go`，没有加到 T1 的 `repo_unit_test.go` | 不修改归属之外的测试文件 |

ResolveAccessKey（规格 S5、D12）：

| 偏差 | 原因 |
|---|---|
| D12 第 5 步要求 biz 以 `解密访问密钥 SK: %w` 包装解密错误；实现改为原样返回 `SecretSealer.OpenSecret` 的错误 | data 层 `OpenSecret` 已用同一文案包装（规格 3.3），biz 再包装会让日志中出现重复前缀；错误码、`errors.Is` 与错误中不含 SK 的性质不变 |
| 规格 6.4「负责人已删除 / 不是 active」在单测中拆为两个用例 | 对应 D12 第 3 步与评审 m4 的两个独立条件（`owner == nil`、`!owner.Active()`），分别断言统一未命中与计数 |
| 规格 8.2 成功响应要求应用绑定 `tenant_viewer`；集成测试改用自建角色 `zz_below`（本部门及下级）与 `aa_dept`（本部门） | 测试夹具 `templateRole` 按模板建角色时数据范围固定为 ALL，无法得到 `department_and_below`；两个自建角色同时覆盖部门类数据范围合成与角色编码升序 |
| biz 层 `denied` 计数只由单测覆盖，集成测试只断言 `iot_iam_internal_calls_total{result="denied"}` | 非 apigw 服务调用在 grpcx 白名单与 internal 授权处即被拒，请求到不了 biz，集成环境无法触发 biz 的 `denied` 分支 |
| 集成测试自行写入平台租户行 | 测试库不含平台租户；不写入时「伪造平台租户 ID 的 AK」只会走租户不存在分支，覆盖不到平台租户判定 |

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `cd services/iam && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `cd services/iam && go test -race ./...` | 全部通过 |
| `cd services/iam && golangci-lint run ./...`（含 `--build-tags integration`） | 0 issues（gofumpt、goimports 格式检查包含在内） |
| `make fmt` | 通过：工作树无任何格式改动 |
| `make test-integration`（全部模块，最终代码） | 通过：7 个模块、53 个包 ok、输出中无 FAIL / DATA RACE；iam `server` 包 117 秒（鉴权矩阵、解析、并发、清理组件与装配用例），iam `data` 包 29 秒 |
| `go test -race -tags integration ./server/ -run TestAccessKeyCleanupComponent -count=5` | 通过（清理组件计数断言改为等待第二轮整体结束后再判定） |
| `make docs-lint` | 通过：markdownlint 0 issues、168 个 Mermaid 图渲染通过、改动记录命名检查通过 |
| `make ci` | 通过：lint（全部模块 0 issues、errcodes、archcheck、actionlint、lint-tidy）、docs-lint、`-race` 单测（0 失败）、test-scripts（17 项通过）、覆盖率门禁、cover-diff、gitleaks（no leaks found） |
| `make cover-diff`（基线 main，合并单元与集成测试覆盖率） | 变更行覆盖率 96.94%（1776/1832），门禁 80%；未全覆盖的文件中最低为 `server/register_app.go` 89.09%（未覆盖的是装配错误分支） |
| 覆盖率门禁 | `pkg/` 96.26%（门禁 80%）、`services/iam/internal/biz` 98.92%（门禁 70%） |

评审后补强的测试：

- 清理组件的指标断言等待「计数为 2 且循环重新进入等待」后再判定，不依赖删除提交与计数之间的调度时序；
- `DisableAppsByOwner` 第一步之后的失败：`UPDATE … RETURNING` 失败（包装为「禁用负责人的应用」、`INTERNAL`）、读取角色失败（错误不被吞）、已锁定的行未被更新时报错；
- data 集成测试覆盖只改角色时的空 patch：revision 加一、更新时间与更新人刷新，其余列不变且与库中一致；
- biz 单测的 SK 测试值改为低熵字符串，避免 gitleaks 误报。

### 2.4 遗留问题与后续事项

| 对象 | 事项 |
|---|---|
| apigw（N-7） | 实现 `authn.SecretLookup` 时按 `expire_time` 限制缓存时长；不缓存或只极短缓存 `ACCESS_KEY_NOT_FOUND`（CreateAccessKey 不发布事件，新 AK 必须立即可用）；`UNAVAILABLE` / `INTERNAL` 等基础设施错误一律不缓存；处理 `CHANGE_ACCESS_KEY_ROTATED` 等全部变化类型；AK 路径同样检查租户封禁表；SK 不记录日志 |
| apigw / 剩余风险 | KMS 不可用时有效 AK 的解析返回 `UNAVAILABLE`、其余返回 `ACCESS_KEY_NOT_FOUND`；apigw 若分别映射为 5xx 与 401，外部可在故障期间借此判断某个 AK 是否有效。apigw 设计对外响应时评估是否统一，并为解析的 `UNAVAILABLE` 设告警 |
| apigw / 已知行为 | 角色数据范围变化（UpdateRole、删除部门清理自定义部门）不发布 `app.changed`，AK 主体的 `ds` / `orgs` 最长滞后到 apigw 缓存过期（≤ 60 秒）；角色权限变化经各服务 authz 的缓存失效即时生效，不受影响 |
| T7 | 在 `observability.md` 登记 `iot_iam_expired_access_keys_deleted_total`；看板增加 AK 解析结果与清理面板；告警 `IotIamAccessKeyResolveDenied` 使用既有指标；runbook：SK 泄露处置（DeleteAccessKey / DisableApp，apigw 缓存最长 60 秒）、KMS 不可用时 AK 解析失败的影响（有效 AK 的请求失败，且外部可能借响应差异判断 AK 是否有效，见上一行）；NATS 授权模板（`deploy/nats/`）的 iam leader KV 包含 `access-key-cleanup.iam` |
| `conf` 归属方 | `services/iam/conf/conf.go` 的 `Leader` 注释补列 `access-key-cleanup.iam`（T5 不改 `conf`） |
| P4 / T2 归属 | 调整负责人部门（UpdateUser）会改变其应用的数据范围，T2 只发布 `app.changed`、不按应用的角色重新判定可管理性；P1 接受（操作者并未因此获得应用凭据），P4 评估在调部门时校验负责应用的可管理性 |
| Q6 | CreateAccessKey / RotateAccessKey 的 `request_id` 暂不去重，重复提交会多建一个密钥或再轮换一次（受上限 2 约束），待 apigw 设计决定去重位置 |
| Q11 | `ResolveAccessKey` 仍以明文把 SK 交给 apigw（已知风险，不变） |
