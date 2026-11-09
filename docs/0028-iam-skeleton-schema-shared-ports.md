# 0028 P1 iam T1：服务骨架、全部表结构、共享端口与机制

| 项目 | 内容 |
|---|---|
| 编号 | 0028 |
| 日期 | 2026-11-09 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [iam 设计文档](design/iam.md) §4、§5.3、§8、§9.2、§9.5、§10、§11、§15、§16、§19（T1）；ADR-0025～0028；[0026 P-A1](0026-pkg-identity-authz-hardening.md)、[0027 P-A2](0027-pkg-audit-and-partition-grants.md) |

## 一、计划

### 1.1 背景与目标

P-A1、P-A2 完成后，按设计第 19 节开始 iam 服务本身。T1 是全部 iam 任务的公共前置：建立 `services/iam` 模块与装配骨架，一次性落地第 8 节的全部表结构，并提供 T2～T6 共用的端口与机制，使后续任务只需替换各自的 `register_<domain>.go` 与领域文件。

目标：`iam serve` / `iam migrate` 可运行（迁移在空库成功、就绪检查通过、JWKS 可访问、`InternalService.ResolveRolePermissions` 可调用），其余对外服务返回 UNIMPLEMENTED；共享端口与机制有单测与集成测试。

### 1.2 范围

- **做**：
  - 模块 `services/iam`（`go 1.27.3`，replace `api`、`pkg`），加入 `go.work`；新增第三方依赖 `github.com/Masterminds/squirrel`（MIT，动态过滤，PG-39）、`go.uber.org/mock`（Apache-2.0，mockgen 运行时，仅测试）、`go.yaml.in/yaml/v3`（MIT / Apache-2.0，平台目录 YAML，已是 pkg 的间接依赖）。
  - `cmd/iam/main.go`：`serve`、`migrate`、`version`、`probe`（pkg 内置）与 `bootstrap`、`seed`、`user`、`dek` 子命令（后四个在 T1 为桩，T3、T6 替换实现）。
  - `conf`：第 11 节完整配置、默认值、`Validate`（含生产检查：内部令牌配置只含公钥且受众为 `iot-internal-iam`、`iam:accessKey:resolve` 只能授予 apigw、平台租户必须要求登录白名单等）、`LoadConfig`、开发密钥指纹（`SecretPolicy.DenySHA256`）。
  - `server`：`Serve`、`Migrate`（迁移后执行一次 partman）、`Register`；`infra.go`（app / dek / platform / migrate 连接池、Valkey、NATS、KMS + Envelope、令牌密钥集）；`wire.go`（data → biz → service 公共装配 + 子领域钩子）；各子领域 `register_<domain>.go` 桩（注册 `Unimplemented` 服务）；`authorizer.go`（服务主体按 `internal.callers` 判定的鉴权包装器 + 指标）；`http.go`（JWKS）；`components.go`（outbox relay、权限广播订阅、partman、目录同步）；`cmd_bootstrap.go` / `cmd_dek.go` 桩；`server_integration_test.go`。
  - **全部迁移**：第 8.2 节 14 张表（含 `mq_outbox` / `mq_inbox`）、RLS、COMMENT、索引与约束、按月分区父表；Go 迁移按配置的角色名执行 `tenant_data_key` 平台策略、平台账号授权与审计表 REVOKE；迁移集成测试（空库成功、COMMENT 完整、每张租户表 RLS 隔离、审计表只追加）。
  - **partman 装配**：`audit_log`、`login_log` 的 `PartitionSpec`（RLS + 撤销应用账号 UPDATE / DELETE / TRUNCATE）、`Maintainer` + leader `partman.iam`。
  - `sqlc.yaml` 与 T1 拥有的查询（tenant_read、tenant_setting、role_resolve、dek、session_revoke、app_owner）。
  - `biz`：全部错误哨兵（与 `IamErrorReason` 一致）；共享端口（`Transactor`、`EventPublisher`、`Auditor`、`Clock` 与 ID）；全部领域事件载荷（10 种 DOMAIN 事件）；三类版本递增（`permission.changed` / `token.revoked`）；会话吊销与按负责人禁用应用（`app.changed`）的编排；tenant 只读模型、`SecurityPolicy` 领域模型与默认值 / 边界合并；功能开关判定；平台目录模型；`ResolveRolePermissions`。
  - `data`：Transactor、outbox 事件编码、Auditor（`pkg/audit`）、DEKStore（`db_dek` 池）、Valkey 登录状态（验证码、失败计数、锁标记、解锁）、版本仓储、会话吊销、按负责人禁用应用、目录同步、tenant / 策略只读仓储。
  - 平台目录 `internal/data/catalog`：`menus.yaml`、`role_templates.yaml`（`catalog_version`）、`plans.yaml`、加载与结构校验、与 proto 权限码对账（`iam:menu:read` 豁免）、模板覆盖关系测试、摘要变化必须递增版本的测试。
  - `service`：错误映射与 `errors_test.go`（哨兵与 proto 一致）+ 中英文消息；公共辅助（`fieldmask`、AIP-160 过滤子集 + fuzz、分页、主体辅助）；`InternalService`（嵌入 `Unimplemented…`，实现 `ResolveRolePermissions`）；审计值编码注册表。
  - `.golangci.yml`：biz 层禁止引用封装基础设施的 pkg 包（LAY-22 由评审改为 depguard 强制）。
  - 本地配置示例 `configs/iam.yaml` 不在本任务（T7）。
- **不做**：
  - 各子领域的业务 RPC（T2～T6）；`InternalService` 的 `ExpandDepartments`（T2）、`ListTenantStates`（T3）、`ResolveAccessKey`（T5）；登录与令牌签发（T4）；审计消费者（T6）；
  - 部署（compose、Valkey ACL、NATS 授权、看板告警，T7）。

### 1.3 方案要点

```mermaid
flowchart TB
  subgraph server["server（组合根）"]
    INFRA["infra.go<br/>db / db_dek / db_platform / migrate<br/>Valkey · NATS · KMS + Envelope · 密钥集"]
    WIRE["wire.go<br/>共享 data → biz → service"]
    HOOKS["register_&lt;domain&gt;.go<br/>T1 为桩，T2～T6 替换"]
    COMP["components.go<br/>outbox relay · 权限广播 · partman · 目录同步"]
    AUTHZ["authorizer.go<br/>USER/APP → authz；SERVICE → internal.callers"]
  end
  INFRA --> WIRE --> HOOKS
  WIRE --> COMP
  WIRE --> AUTHZ
  subgraph biz["biz（共享端口）"]
    P1["Transactor · EventPublisher · Auditor"]
    P2["Versions：perm / org_tree / user"]
    P3["Revoker：会话吊销 · 负责人应用"]
    P4["TenantReader · PolicyReader · Features · Catalog"]
  end
  WIRE --> biz
```

1. **事务端口**：`biz.Transactor.InTx(ctx, tenantID, fn)`（READ COMMITTED）与 `InSnapshot(ctx, tenantID, fn)`（`REPEATABLE READ` 只读，用于 `ResolveRolePermissions` / `ExpandDepartments`）；租户由调用方显式传入（登录、建租户、审计消费等租户不来自主体的路径同样适用），data 用 `db.WithTenant` 实现。
2. **事件**：biz 定义 10 种领域事件载荷的领域模型，`EventPublisher.Publish` 在当前事务内写 outbox；data 负责编码为 `DomainEvent` + 载荷 proto、subject `dom.iam.<entity>.<action>`、ce-type `iot.iam.<entity>.<action>.v1`。`token.revoked` 的会话列表超过 100 个时拆成多条。
3. **审计**：`biz.Auditor.Record` → data 适配器 → `audit.Recorder`；前后值由 service 层注册的编码器把领域模型转为 API 表示（proto），按 `sensitivity` 脱敏（ADR-0028）。
4. **三类版本**（§5.3）：`Versions.BumpPerm`（`perm_version` + `permission.changed`）、`BumpOrgTree`、`BumpUser`（`authz_version` + `token.revoked(refresh_allowed=true)`）；全部在调用方事务内、按全局锁顺序执行。
5. **平台目录**：YAML 嵌入二进制；加载时校验节点编码、上级引用、权限码格式、平台专用标记、模板适用范围与套餐；`catalog_version` 与目录摘要一起登记在测试中，摘要变化而版本未递增时测试失败。目录同步按租户 `WithTenant` 事务、`tenant_setting FOR UPDATE`、仅当库中版本更小时重写内置角色权限并递增 `perm_version`。
6. **服务主体鉴权**：iam 的 grpcx `Authorizer` 包装器对 SERVICE 主体按 `internal.callers`（服务名 → 权限码）判定并计数 `iot_iam_internal_calls_total{caller,method,result}`，不采用 authz 的「无 Scopes 即放行」；USER / APP 委托给本地 `authz.Authorizer`（`RoleProviderFunc` 直接调 biz，API-122）。
7. **DEK 隔离**（§8.3）：DEKStore 使用独立的 `db_dek` 连接池，每个方法自开 `WithTenant` 短事务；`ListStale` 只在配置了平台池时可用。
8. **迁移的角色名参数化**：平台策略与 GRANT / REVOKE 写在 Go 迁移中，角色名取自 `migrate.app_role` / `migrate.platform_role`（测试库为随机名）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 `services/iam` 模块（可运行骨架，业务 RPC 在 T2～T6） |
| API / proto | 无 proto 改动 |
| 数据库 / 迁移 | `iot_iam` 全部表（第 8.2 节），迁移版本段 `20261111010000`～`20261111019999` |
| 事件契约 | 按 0024 冻结的契约发布；消费 `dom.iam.permission.changed`（core 广播） |
| 配置 / 部署 | 新配置结构（第 11 节）；部署接入在 T7 |
| 质量门禁 | `.golangci.yml` 的 biz 层 depguard 增加 pkg 基础设施包；`go.work` 增加模块 |

### 1.5 风险与回滚

| 风险 | 缓解 |
|---|---|
| 一次性建全部表，后续任务发现字段缺口 | 首次发布前允许按版本段新增迁移（expand），不改已提交的迁移文件（PG-52） |
| 共享端口设计不满足后续任务 | 端口按设计第 5.3、6 节的流程逐一推演；必要时后续任务以兼容新增方式扩展并在改动记录说明 |
| 测试库角色名随机，迁移中的角色名写死会失败 | 角色名参数化（Go 迁移） |

回滚：删除 `services/iam` 模块并从 `go.work` 移除，还原 `.golangci.yml`；数据库为新建库，可直接删除。

### 1.6 验证方式

- 单测：conf 校验；目录加载 / 对账 / 覆盖关系 / 版本摘要；错误哨兵与 proto 一致；fieldmask、过滤解析（含 fuzz）、分页；鉴权包装器；版本与吊销编排（mock）；事件编码；Valkey 登录状态（miniredis）。
- 集成测试（`-tags integration`，testcontainers）：迁移在空库成功、全部表与列有 COMMENT、每张租户表 RLS 隔离与「省略租户条件仍隔离」、审计表与分区 UPDATE / DELETE 被拒、DEKStore（含外层事务回滚后可再次加密、平台策略）、版本递增与 outbox、会话吊销、目录同步只前进不回退；装配集成测试：`Migrate`、`Serve` 就绪后访问 `/readyz`、JWKS 与一次 `ResolveRolePermissions`。
- `make test-integration`（iam 模块）后 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0028-iam-skeleton-schema-shared-ports.md` | 本改动记录 |
| 新增 | `services/iam/go.mod`、`services/iam/go.sum` | 新模块（`go 1.27.3`，replace `api`、`pkg`） |
| 新增 | `services/iam/cmd/iam/main.go` | 入口：serve / migrate / version / probe + bootstrap / seed / user / dek |
| 新增 | `services/iam/conf/conf.go`、`conf_test.go` | 第 11 节完整配置、默认值、校验（受众固定、kid 配置只含公钥、`iam:accessKey:resolve` 只授 apigw、密钥长度与一钥一用、平台边界只能收紧、生产强制平台登录白名单、保留期下限）、`LoadConfig`、`SecretPolicy` |
| 新增 | `services/iam/server/{server,infra,wire,components,authorizer,http,migrate,cmd_bootstrap,cmd_dek,register_internal}.go` | 组合根：`Serve` / `New` / `Register` / `Handle`；四类连接池、Valkey、NATS（校验 DOMAIN / AUDIT stream）、KMS、令牌密钥集；公共装配；outbox relay、权限广播订阅、partman、目录同步组件；服务主体白名单鉴权器；JWKS；`Migrate` / `RunMigrate`（迁移后维护分区）；运维子命令桩 |
| 新增 | `services/iam/server/register_{tenant,policy,department,role,menu,user,auth,account,session,app,audit}.go` | 子领域钩子桩（注册 `Unimplemented` 服务） |
| 新增 | `services/iam/server/{server,testenv,listen_test}_integration_test.go` | 装配集成测试：就绪、JWKS、内部接口鉴权（kid 策略、调用方白名单、iam 专用受众）、目录同步组件、outbox relay 发布、迁移与子命令、装配失败快速返回 |
| 新增 | `services/iam/internal/data/migrations/*.sql`、`migrations.go` | 6 个 SQL 迁移（第 8.2 节全部表、RLS、COMMENT、索引与约束、分区父表）+ 2 个 Go 迁移（`mq_outbox` / `mq_inbox`；DEK 平台策略、平台账号最小授权、审计与登录日志只追加、租户行不可删除） |
| 新增 | `services/iam/internal/data/sqlc.yaml`、`queries/{tenant_read,tenant_setting,role_resolve,dek,session_revoke,app_owner,catalog_sync}.sql`、`sqlcgen/*` | sqlc 配置、T1 查询与生成代码 |
| 新增 | `services/iam/internal/data/{data,tenant_read,policy_read,versions,revoker,outbox,auditor,dek,valkey,catalog_sync,partman,listing,metrics}.go` | 数据层：Transactor、tenant / 策略只读仓储、版本与角色权限、会话吊销与负责人应用、事件编码与 outbox、审计适配器、DEKStore（独立连接池）、Valkey 登录状态、内置角色仓储、分区配置、squirrel 过滤 / 排序 / 分页辅助、第 15 节全部业务指标 |
| 新增 | `services/iam/internal/data/catalog/{catalog.go,catalog_test.go,menus.yaml,role_templates.yaml,plans.yaml}` | 平台目录（`catalog_version` = 1）与加载、对账、覆盖关系、摘要登记测试 |
| 新增 | `services/iam/internal/data/{unit,listing,data_integration}_test.go` | 单测（miniredis 登录状态、事件编码、策略编解码、审计适配、指标、过滤 SQL）与集成测试（COMMENT 完整、全部租户表 RLS 隔离、只追加、DEKStore 与外层事务回滚、版本 / 吊销 / 事件、目录同步与只读仓储） |
| 新增 | `services/iam/internal/biz/{errors,ports,events,catalog,catalog_sync,tenant_read,policy_read,features,versions,role_resolve,generate}.go`、`mock/*` | 领域层共享部分与 mockgen 生成的 mock |
| 新增 | `services/iam/internal/biz/{helpers,versions,catalog_sync,policy_read,misc}_test.go` | biz 单测（覆盖率 94.75%） |
| 新增 | `services/iam/internal/service/{errors,fieldmask,filter,paging,principal,auditcodec,internal}.go`、`errors_test.go`、`helpers_test.go` | 错误消息与 proto 一致性、update_mask、AIP-160 过滤子集（含 fuzz）、分页、调用方、审计值编码注册表、`InternalService.ResolveRolePermissions` |
| 新增 | `services/iam/internal/testutil/testutil.go` | 集成测试辅助（迁移、连接池、建租户） |
| 修改 | `go.work` | 加入 `./services/iam` |
| 修改 | `.golangci.yml` | biz 层 depguard 增加 protobuf 与封装基础设施的 pkg 包（LAY-22 改为工具强制） |
| 修改 | `docs/standards/layering.md` | §5 与 §5.1 同步 depguard 规则，删除已修正的「待修正」说明 |
| 修改 | `pkg/crypto/envelope.go`、`pkg/crypto/envelope_test.go` | 修复 DEK 加载缓存的竞态（见 2.2 第 3 条）与确定性回归用例 |
| 修改 | `CHANGELOG.md` | Added / Changed / Fixed 条目 |

新增第三方依赖（dependency-management.md）：`github.com/Masterminds/squirrel` v1.5.4（MIT；动态过滤与排序，PG-39 指定）、`go.uber.org/mock` v0.6.0（Apache-2.0；mockgen 运行时，仅测试）、`go.yaml.in/yaml/v3` v3.0.5（MIT / Apache-2.0；平台目录，已是 pkg 的间接依赖）。

### 2.2 与计划的偏差

1. **端口文件布局**：共享端口按主题拆为 `events.go`（全部 10 种领域事件载荷）、`versions.go`（版本、会话吊销、负责人应用）、`catalog_sync.go`（目录同步用例与内置角色仓储端口）、`role_resolve.go`，而不是全部放在 `ports.go`；mock 按文件分别生成。所有领域事件载荷在 T1 一次定义（契约已冻结），data 的编码器随之完整，后续任务不再修改 `outbox.go`。
2. **InternalService 扩展方式**：T1 的 `InternalService` 只持有 `RoleResolver`；`ExpandDepartments`（T2）、`ListTenantStates`（T3）、`ResolveAccessKey`（T5）由各任务在 `internal_<method>.go` 中实现方法，并以选项为结构体补充依赖（需要在 `internal.go` 增加字段，属于兼容性扩展）。`ListTenantStates` 的权限码在配置中预登记为 `iam:tenantState:read`（T3 新增 proto 方法时使用）。
3. **计划外修复 `pkg/crypto.Envelope` 的缓存竞态**：`make ci` 中 `TestEnvelopeLoadDetachedFromCaller` 偶发失败（期望解包 1 次、实际 2 次），根因与 L-41 同类：加载结果由等待中的调用方在 singleflight 结束后写入缓存，唯一的调用方已取消时结果不进入缓存；调用方查缓存未命中后、进入 singleflight 前另一次加载恰好完成时也会重复加载。修复：缓存在合并的加载函数内复查与写入；新增测试钩子与确定性回归用例 `TestEnvelopeLoadRechecksCacheAfterMiss`；`-race -count=1000` 稳定通过。
4. **目录同步的编码冲突**：租户中已有与模板编码相同的自定义角色时，`InsertBuiltinRole` 返回 `ROLE_CODE_DUPLICATED`，该租户同步失败并计数 `iot_iam_catalog_syncs_total{result="error"}`，其他租户不受影响；T2 创建自定义角色时将拒绝模板编码，避免出现这种冲突。
5. **`COPY FROM` 不支持启用了 RLS 的表**：角色权限批量写入改为一条 `INSERT … SELECT unnest(…), unnest(…)`。
6. **指标**：`password_hash` 的耗时改为由调用方用注入的时钟计算后上报（GO-80 禁止在服务代码中调用 `time.Now`）。
7. **`configs/iam.yaml` 与开发密钥指纹**：按 T7 的文件归属，留到 T7；`conf.DevSecretFingerprints` 目前为空。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `go test ./...`（services/iam） | 通过；biz 94.75%、service 98.5%、conf 99.0% |
| `go test -run XXX -fuzz=FuzzParseFilter -fuzztime=15s ./internal/service/` | 约 166 万次执行，无失败 |
| `go test -race -tags integration -coverpkg=./... ./...`（services/iam，覆盖率写入 `.cache/cover-integration/services_iam.out`） | 通过：data 集成测试（全部 12 张租户表 RLS 隔离、COMMENT、只追加、DEK、版本 / 吊销 / 事件、目录同步）与装配集成测试（约 17s） |
| `go test -tags integration -run TestPartmanIntegration ./db/`（pkg，P-A2 回归） | 通过 |
| `go test -race -count=1000 -run TestEnvelopeLoadDetachedFromCaller ./crypto/`、`-count=50 ./crypto/` | 通过 |
| `golangci-lint run --build-tags integration ./...`（services/iam） | 0 issues |
| `make ci` | 通过（exit 0）：lint（含 lint-arch、lint-tidy）、docs-lint、`-race` 单测、pkg 96.30%、iam biz 94.75%、变更行覆盖率 88.88%（2223/2501，合并 iam 集成测试覆盖率）、gitleaks 无泄露 |

### 2.4 遗留问题与后续事项

- T2（0029）：部门 / 角色 / 菜单 / 用户与数据范围、`ExpandDepartments`；自定义角色拒绝模板编码。
- T3～T6 依次替换各自的钩子与子命令桩；T7 交付 `configs/iam.yaml`、开发密钥指纹、compose、ACL、看板与告警。
- `iam serve` 依赖 DOMAIN / AUDIT stream 由部署流程预先创建（T7 的 compose 初始化与 iotctl，N-5）。
