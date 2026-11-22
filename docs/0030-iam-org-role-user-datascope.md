# 0030 P1 iam T2：组织、角色、用户与数据权限

| 项目 | 内容 |
|---|---|
| 编号 | 0030 |
| 日期 | 2026-11-22 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [iam 设计文档](design/iam.md) §5.3、§7.2、§8.2、§8.4、§9.1、§9.2、§9.4、§9.5、§14（口令）、§17、§19（T2）；[0028 iam T1](0028-iam-skeleton-schema-shared-ports.md)；[0029 GORM 数据访问](0029-gorm-data-access.md) |

## 一、计划

### 1.1 背景与目标

T1（0028）交付了 iam 骨架、全部表结构与共享端口，0029 把数据层切换到 GORM。T2 是 T3、T4、T5 的唯一业务前置：实现组织（部门）、角色、菜单、用户四个对外服务与 `InternalService.ExpandDepartments`，以及它们依赖的数据范围合成、可授予性与目标可管理性、口令策略。

目标：`DepartmentService`、`RoleService`、`MenuService`、`UserService` 的全部方法与 `ExpandDepartments` 在二进制中为真实实现；按设计第 5.3 节的锁顺序与版本递增规则写入；biz 单测、data 集成测试（含并发用例）与模块内装配集成测试齐全，`make ci` 通过。

### 1.2 范围

- **做**：
  - `DepartmentService`：Get / List / Create / Update / Delete / MoveDepartment。物化路径（`/<id32>/…/`）、深度 ≤ 10、每租户 ≤ 5000；子树查询用区间条件 `path >= p AND path < p_upper`；移动时防成环、批量改写子树路径；创建 / 移动 / 删除递增 `org_tree_version`；删除前在租户级锁之后对部门行 `FOR UPDATE` 并检查「无下级、无成员」，发布 `department.deleted`；按调用方数据范围过滤（部门表直接按 `path` 区间）。
  - `RoleService`：Get / List / Create / Update / DeleteRole。自定义角色拒绝模板编码与内置角色的改删（`ROLE_BUILTIN_IMMUTABLE`）；权限模式校验（`authz.ParsePattern`）与可授予性；自定义部门 ≤ 50 且在调用方数据范围内；权限集合 / 数据范围 / 自定义部门变化与删除递增 `perm_version`（`permission.changed`）；删除前检查绑定（`ROLE_IN_USE`）；`UpdateRole` / `DeleteRole` 对角色行 `FOR UPDATE`。
  - `MenuService`：GetMenu、ListMenus（平台目录只读；普通租户不返回平台专用节点）。
  - `UserService`：Get / List / BatchGet / Create / BatchCreate / Update / DeleteUser、Disable / EnableUser、ResetUserPassword、UnlockUser、ForceLogoutUser、AssignUserRoles。邮箱 / 手机号信封加密（事务外加密，AAD 绑定行）+ HMAC 盲索引；默认掩码返回；初始口令按策略校验、创建后需改密；禁用 / 删除 / 重置口令吊销全部会话（`token.revoked`），禁用 / 删除时禁用其负责的应用（`app.changed`）；删除清空部门、负责人引用与 PII，删除 Valkey `lf` / `lk` 键，发布 `user.deleted`；分配角色、调部门递增 `authz_version`；`USER_PROTECTED`（自己、最后一个系统管理员、平台超级管理员）；创建发布 `user.created`。
  - `ExpandDepartments`：`REPEATABLE READ` 只读快照中按区间查询展开子树并返回 `org_tree_version`，结果 ≤ 5000。
  - 数据范围合成（设计第 8.4 节六条规则，供 T4 签发与 T5 应用复用）、可授予性（权限覆盖、平台专用权限、数据范围不宽于调用方、`platform_super_admin` 不可分配）与目标可管理性（用户；应用部分的判定函数一并放在 `grant` 中供 T5 调用），`padm` 豁免。
  - 口令策略（长度、字符类别、内嵌弱口令表、历史 `history_count`）与 argon2id 适配（并发信号量，排队超过 2 秒返回 `UNAVAILABLE`，指标 `iot_iam_password_hash_duration_seconds` / `iot_iam_password_hash_inflight`）；弱口令表放在 `internal/data/weakpw/`，登记来源与许可证。
  - 全部写方法同事务写审计（`audit.iam.user|department|role.*`）、幂等无操作不记审计；审计值编码注册（脱敏）。
  - 装配：替换 `server/register_{department,role,menu,user}.go`，`InternalService` 兼容性增加展开依赖；`register_<domain>_integration_test.go` 模块内装配用例。
- **不做**：
  - 登录、令牌签发与会话服务（T4）；应用与 AK/SK 的 RPC（T5，只提供应用的判定函数）；租户与安全策略写路径（T3）；审计落库（T6）；部署资产（T7）。
  - 新增表或修改已提交迁移（仅在发现字段缺口时在 `2026111102xxxx` 段 expand）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph service
    DS[DepartmentService]
    RS[RoleService]
    MS[MenuService]
    US[UserService]
    IX[InternalService.ExpandDepartments]
  end
  subgraph biz
    DEP[department 用例]
    ROLE[role 用例]
    USER[user 用例]
    SCOPE[datascope 合成]
    GRANT[grant 可授予性 / 目标可管理性]
    PWD[password 策略]
  end
  subgraph data
    DR[(department)]
    RR[(role / role_permission / role_department / role_binding)]
    UR[(iam_user)]
    WP[weakpw 弱口令表]
    HS[argon2id 适配]
  end
  DS --> DEP
  RS --> ROLE
  US --> USER
  IX --> DEP
  MS --> CAT[平台目录]
  DEP --> GRANT
  ROLE --> GRANT
  USER --> GRANT
  USER --> PWD
  GRANT --> SCOPE
  DEP --> DR
  ROLE --> RR
  USER --> UR
  PWD --> WP
  PWD --> HS
  DEP --> V[Versions：org_tree / perm / user]
  ROLE --> V
  USER --> V
```

- **锁顺序**：一律 `tenant_setting` → 被引用的 `role` / `department` → `iam_user` → `session` → `app`。递增租户版本的事务与 `DisableUser`、`DeleteUser`、`AssignUserRoles`、`UpdateUser`（调部门）以 `LockTenant` 开头（租户级串行）；`InsertUsers` 按登录名排序写入，并发批量创建不在唯一索引上死锁；被引用行 `FOR KEY SHARE`，改删目标行 `FOR UPDATE`。
- **调用方能力**：service 从主体构造调用方（角色 → 有效权限集合、数据范围、`padm`），biz 的 `grant` 只依赖该结构判定；调用方可见部门集合由部门仓储按 `path` 区间展开。
- **可见性**：按 ID 访问不可见统一 `*_NOT_FOUND`（BOLA）；用户列表按调用方数据范围过滤（`SELF` 只看自己创建的）。
- **数据模型**：新增 `models_{department,role,user}.go`；`models.go` 只追加不改；如需补充迁移放在 `2026111102xxxx` 段。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam：四个对外服务与 `ExpandDepartments` 由 UNIMPLEMENTED 变为真实实现 |
| API / proto | 无变更（契约已在 0024 冻结） |
| 数据库 / 迁移 | 使用 T1 已建的表；原则上无新增迁移 |
| 事件契约 | 开始实际发布 `permission.changed`、`token.revoked`、`app.changed`、`user.created`、`user.deleted`、`department.deleted` 与 `audit.iam.{user,department,role}.*`，载荷不变 |
| 配置 / 部署 | 使用 T1 已有配置（`password.*`、`pii.hmac_key`、`policy_bounds`）；无部署变更 |
| 依赖 | 弱口令表数据文件（来源与许可证在实际改动中登记） |

### 1.5 风险与回滚

| 风险 | 应对 |
|---|---|
| 锁顺序不一致导致死锁或写偏斜 | 仓储与用例按第 5.3 节实现；并发集成测试断言无死锁重试、最后一个管理员不丢失、部门不成环、无悬空绑定 |
| 越权授予或目标可管理性遗漏 | `grant` 集中判定 + 表驱动单测（含 padm 代租户、三员互不覆盖）；service 鉴权矩阵测试 |
| 子树区间查询用不上索引 | 集成测试附 5000 部门规模的 EXPLAIN |
| 口令哈希耗尽资源 | 并发信号量 + 排队超时 `UNAVAILABLE` |
| 设计第 9.4 节目标可管理性第 1 条原先只比较目标的权限：调用方重置口令后可借目标身份获得更宽的数据范围 | 与应用（第 2 条）一致，对用户的全量管理同时要求目标每个角色的数据范围满足可授予性第 3 条；设计第 9.4 节随本记录补充，单测覆盖 |
| 平台租户内持有 `*` 的非 padm 用户可重置平台超级管理员的口令、借其身份获得 padm | 非 padm 对绑定 `platform_super_admin` 的用户一律不能做全量管理（`PERMISSION_NOT_GRANTABLE`，解锁、下线不受影响）；设计第 9.4 节第 1 条补充，越权矩阵单测覆盖 |
| 只凭访问令牌经 `ResetUserPassword` 重置自己的口令，绕过 `ChangeAccountPassword` 的原口令校验 | 重置自己返回 `USER_PROTECTED`（padm 同样适用）；设计第 9.4 节第 3 条补充 |
| `UpdateRole`（改数据范围）与 `UpdateUser`（调部门）写偏斜：各按对方修改前的状态判定、同时提交 | 调部门纳入租户级串行（设计第 5.3 节补充）；并发集成用例断言恰好一方 `PERMISSION_NOT_GRANTABLE` |
| `DeleteUser` 提交后清理 Valkey 登录状态失败无人知晓 | 新增指标 `iot_iam_login_state_cleanup_failures_total`（Counter，无标签）与告警 `IotIamLoginStateCleanupFailures`，登记在设计第 15 节；T7 须把该指标登记到 `observability.md` 业务指标表 |

回滚：iam 尚未发布，回滚即回退本提交；无数据迁移。

### 1.6 验证方式

- `make test`（biz ≥ 70%）、`make test-integration`（data 与装配集成、并发用例）、`make cover-diff`（变更行 ≥ 80%）、`make lint`、`make docs-lint`，最终 `make ci`。

## 二、实际改动

### 2.1 变更文件

路径相对 `services/iam/`（文档除外）。

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `internal/biz/{department,role,user}_ports.go` | 三个子领域的领域模型与仓储端口（锁模式 `LockMode`、负责人引用协议、`PIISealer`、`PasswordHasher`、`WeakPasswordChecker`、`UserMetrics`） |
| 新增 | `internal/biz/datascope.go` | 数据范围合成（设计第 8.4 节六条规则，截断计数） |
| 新增 | `internal/biz/grant.go`、`grant_caller.go` | `Caller` 与 `CallerResolver`（令牌角色 → 有效权限，应用按 scopes 收窄）；可授予性、目标可管理性（用户与应用）、`USER_PROTECTED` |
| 新增 | `internal/biz/password.go` | 口令策略（长度、字符类别、含登录名、弱口令、历史复用）与哈希准备 |
| 新增 | `internal/biz/department.go`、`role.go`、`menu.go`、`user.go`、`user_write.go`、`user_state.go` | 四个对外服务与 `ExpandDepartments` 的用例 |
| 新增 | `internal/biz/*_test.go`（`datascope`、`department`、`grant`、`grant_caller`、`menu`、`password`、`role`、`user`、`user_write`、`user_state`、`user_helpers`） | biz 单测 |
| 新增 | `internal/biz/mock/mock_{department,role,user}.go` | mockgen 生成 |
| 修改 | `internal/biz/generate.go` | 追加三个端口文件的 mockgen 行 |
| 新增 | `internal/data/models_{department,role,user}.go` | GORM 模型（`models.go` 未改动） |
| 新增 | `internal/data/department.go`、`role.go`、`role_binding.go`、`user.go` | 三个仓储（子树区间查询、子树移动单条 UPDATE、`role_department` 清理、绑定增删替换、用户范围过滤） |
| 新增 | `internal/data/password.go`、`user_pii.go` | argon2id 适配（并发信号量、排队超时 `UNAVAILABLE`、耗时与并发指标）；PII 信封加密与 HMAC 盲索引 |
| 新增 | `internal/data/weakpw/{weakpw.go,weak_passwords.txt.gz,SOURCE.md,weakpw_test.go}` | 内嵌弱口令表（来源与许可证见 2.2） |
| 新增 | `internal/data/*_test.go`（`department_{unit,export,integration}`、`role_{unit,integration}`、`user_{unit,integration,plan_integration,models,pii}`、`password`） | data 单测与集成测试（含 EXPLAIN、锁互斥、RLS） |
| 新增 | `internal/service/{department,role,menu,user}_service.go`、`convert_{department,role,menu,user}.go` 及测试 | 四个 gRPC 服务与 proto ↔ biz 转换、审计值编码 |
| 新增 | `internal/service/etag.go`、`etag_test.go` | etag 生成与解析（请求字段优先，其次 `if-match`） |
| 新增 | `internal/service/internal_expand_departments.go` 及测试 | `InternalService.ExpandDepartments` |
| 修改 | `internal/service/internal.go` | 兼容性增加展开依赖字段 |
| 修改 | `server/register_{department,role,menu,user}.go` | 替换 T1 的 UNIMPLEMENTED 桩 |
| 新增 | `server/register_{department,role,menu,user}_integration_test.go`、`register_t2_concurrency_integration_test.go` | 经真实 gRPC 的装配用例：鉴权矩阵、BOLA、审计与事件、并发用例 |
| 修改 | `go.mod` | `buf.build/go/protovalidate` 由间接依赖改为直接依赖（service 单测校验单字段 PATCH） |
| 修改 | `docs/design/iam.md` | 第 5.3 节（调部门纳入租户级串行）、第 9.4 节（目标可管理性第 1、3 条补充）、第 15 节（新增指标与告警）、第 17 节 |
| 新增 | `docs/0030-iam-org-role-user-datascope.md` | 本记录 |

### 2.2 与计划的偏差

- **设计补充（安全）**：评审发现设计第 9.4 节有三处缺口，已在本任务修正并同步设计文档（见 1.5）：
  - 对用户的全量管理同时比较目标角色的数据范围；
  - 非 padm 不能全量管理平台超级管理员；
  - 不能经 `ResetUserPassword` 重置自己的口令。
- **设计补充（并发）**：`UpdateUser` 调部门与 `UpdateRole` 改数据范围存在写偏斜，调部门改为先取租户级锁（第 5.3 节）。
- **删除部门**：同时删除引用它的 `role_department` 行，受影响角色的 revision 递增。非空时递增 `perm_version`（`ROLE_DATA_SCOPE_CHANGED`），每个受影响角色各写一条 `role.updated` 审计（ADR-0028）。
- **共享辅助**：`CallerResolver`（`biz/grant_caller.go`）与 etag 辅助（`service/etag.go`）供四个服务共用。
- **角色**：
  - `CreateRole` 取租户级锁，使每租户 500 个的上限准确；
  - 修改 / 删除角色要求调用方覆盖角色原有的权限与数据范围；
  - 角色数超限返回 `FAILED_PRECONDITION`（`PRECONDITION_FAILED`，metadata `limit`）。
- **用户**：
  - `CreateUser` 未提供口令时生成 128 位随机口令，不回显，须由管理员重置后登录；
  - PII 只在事务外加解密，读取路径按 `pkg/audit` 的规则掩码返回，审计中不含 PII 明文；
  - `DeleteUser` 提交后清理 Valkey 失败只记日志与指标，`UnlockUser` 失败返回 `UNAVAILABLE`；
  - 提供不依赖调用方的 `UnlockByUsername` 供 T3 的 `iam user unlock` 复用。
- **新增指标与告警**：`iot_iam_login_state_cleanup_failures_total` 与 `IotIamLoginStateCleanupFailures`，登记于设计第 15 节。
- **弱口令表**：来自 SecLists（MIT License，Copyright (c) 2018 Daniel Miessler），提交 `a44ac19c`，文件 `Passwords/Common-Credentials/xato-net-10-million-passwords-100000.txt`。转小写、只保留 8～128 字符、去重后为 38451 条；固定版本与哈希见 `internal/data/weakpw/SOURCE.md`。
- 无新增迁移，无新增第三方库。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make ci` | 通过：lint（8 个模块 0 issues、buf、archcheck、tidy）、docs-lint、`-race` 单测、覆盖率门禁、gitleaks |
| `make test-integration` | 全部模块通过；`services/iam/server` 含 `TestT2Concurrency` 9 个并发子用例 |
| `make cover-diff BASE=main` | 变更行覆盖率 98.90%（4136/4182），门禁 80% |
| 覆盖率 | `services/iam/internal/biz` 98.9%（门禁 70%）、`internal/service` 99.0% |
| `go test -race -tags integration -count=3 -run TestT2Concurrency ./server/` | 稳定通过；并发用例断言 `iot_db_tx_retries_total` 增量为 0（无死锁 / 序列化重试） |

并发用例覆盖：

- 并发互相移动部门不成环；
- `DeleteRole` × `AssignUserRoles` 不留悬空绑定；
- `DeleteDepartment` × 调入用户不留孤儿用户；
- `MoveDepartment` × `ExpandDepartments`、`UpdateRole` × `ResolveRolePermissions` 不产生「旧结果 + 新版本」；
- 删除负责人 × 设置负责人；
- `UpdateRole` × 调部门；
- 重叠登录名的并发批量创建；
- 并发禁用两个系统管理员。

**子树区间查询 EXPLAIN**（PG-37，`TestDepartmentSubtreeIndexAt5000`：5000 个部门，app 账号、RLS 生效，路径已省略）：

```text
SubtreeMaxDepth：
Aggregate
  ->  Index Scan using idx_department_tenant_id_path on department
        Index Cond: ((tenant_id = '…'::uuid) AND (path >= '/…/'::text) AND (path < '/…0'::text))
ExpandSubtrees（2 个根）：
Limit -> Sort (id) -> Bitmap Heap Scan on department
  ->  BitmapOr
        ->  Bitmap Index Scan on idx_department_tenant_id_path  Index Cond: (tenant_id … path >= … AND path < …)
        ->  Bitmap Index Scan on idx_department_tenant_id_path  Index Cond: (tenant_id … path >= … AND path < …)
```

用户列表按子树过滤（`TestUserRepoSubtreeUsesPathIndex`：5000 个部门、2 万个用户）：部门侧走 `idx_department_tenant_id_path`；`iam_user` 侧由规划器选择 Hash Semi Join + 顺序扫描。1 个根时执行 2.4ms，50 个根时 9.8ms。

### 2.4 遗留问题与后续事项

- 设计第 17 节「`UpdateRole` 数据范围与登录交错不签出新 pv + 旧数据范围」依赖登录，由 T4 补充。
- 联动禁用应用的 `app.disabled` 审计只带 `ChangedFields`，没有前后值：应用的审计值编码在 T5 补充。
- T7 须把 `iot_iam_login_state_cleanup_failures_total` 登记到 `docs/standards/observability.md`，并把告警写入 `iam.rules.yaml`。
- `ResetUserPassword` 禁止重置自己的说明已写入设计文档；proto 注释（api 模块）可在下次修改 iam proto 时同步。
