# 0066 device：设备分组（device T4）

| 项目 | 内容 |
|---|---|
| 编号 | 0066 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §5.5.2、§5.6、§6.1、§8.2、§9.2～9.7、§13、§14、§17、§19（T4）；[0063](0063-device-skeleton-schema-shared.md)（T1）、[0064](0064-device-devices-secrets-dsl-count.md)（T2）；前置 [0059](0059-pkg-listing-aip-helpers.md)、[0060](0060-protocol-dsl-identity-tag.md)；ADR-0033～0037 |

## 一、计划

### 1.1 背景与目标

device 设计拆分的 T4：在 T1 的表结构与 T2 的设备仓储、DSL 编译器之上实现 `DeviceGroupService` 全部 7 个方法（第 5.6 节）：静态分组的成员维护与动态分组的条件校验、规范化与查询时求值。完成后 G5 的分组部分与 G9 中分组与成员可见性的部分在模块内可用；T6 的 `ResolveDeviceTargets` 复用本任务的分组仓储解析分组目标。

### 1.2 范围

- 做（第 19 节 T4 行）：
  - biz：`group.go`（领域模型、资源名、可更新字段、审计摘要）、`group_ports.go`（分组仓储与分组数用量端口，mockgen 指令）、`group_usecase.go`（Get、List（含 `device` 过滤）、Create、Update、Delete、AddDevices、RemoveDevices）；`mock/mock_group.go`。
  - data：`group.go`（分组仓储：加锁读取、列表与计数、`INSERT … ON CONFLICT DO NOTHING` 建分组、改名的唯一冲突映射、成员分批删除与软删除、设备行 `FOR KEY SHARE`、成员增删与 `member_count` 条件更新）、`group_usage.go`（在 T2 的 `UsageRepo` 上追加分组数方法，独立文件以免与 T5 冲突）。
  - service：`group.go`（`DeviceGroupService`）、`convert_group.go`（proto 转换、掩码、列表过滤与排序、审计值编码）。
  - server：`register_group.go` 替换桩；`server_integration_test.go` 只在 `implemented()` 追加 7 个方法；新增 `register_group_integration_test.go`。
  - 测试：biz 单测（gomock、表驱动）、service 单测、data 集成测试（`group_integration_test.go`：仓储、成员上限并发、「添加成员 / 删除设备」「添加成员 / 删除分组」并发、分批删除、`group=` 的列表结果）、模块内装配集成测试（流程、配额、数据范围与 BOLA 矩阵）。
- 不做：分组变化的领域事件（P1 不发布，D-N-25）；`ResolveDeviceTargets` 的分组目标（T6，复用本任务的 `GroupRepo`）；导出固化分组条件（T5，复用 T2 的 `ResolveDeviceFilter`）；apigw 与 iam 登记（T7 已完成）；部署与 e2e（T8）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph service
    GS["DeviceGroupService"] --> CV["convert_group：掩码、过滤、排序、审计编码"]
  end
  subgraph biz
    UC["GroupUsecase：类型规则、范围要求、配额、审计"]
    PF["ParseGroupFilter（T2）：校验与规范化"]
    VIS["Visible：成员与 device 过滤的可见性"]
  end
  subgraph data
    GR["GroupRepo（业务池）"]
    US["UsageRepo 分组数（group_usage.go）"]
  end
  GS --> UC
  UC --> PF & VIS
  UC --> GR & US
```

- **加锁顺序**（第 6.1 节）：成员增删为请求中的设备按 id 排序 `FOR KEY SHARE`（加锁后复核未删除，再按调用方范围复核可见）→ 分组行 `FOR UPDATE`（复核未删除、类型为静态）→ `INSERT … ON CONFLICT DO NOTHING RETURNING` 或 `DELETE … RETURNING` 成员行 → 按实际增减的行数条件更新 `member_count`（增加时不超过 `quota.devices_per_static_group`）；删除分组为分组行 `FOR UPDATE` → 按 1000 行分批物理删除成员行 → 软删除 → 用量行分组数 − 1；建分组为插入分组 → 用量行分组数 + 1（不超过 `quota.device_groups_per_tenant`）。
- **类型与条件**：类型创建后不可改；静态分组带条件返回 `DEVICE_GROUP_TYPE_MISMATCH`；动态分组的条件用 T2 的 `biz.ParseGroupFilter` 校验（不允许 `group`）并保存规范形式；修改条件（规范形式变化时）与删除分组要求调用方数据范围为全部（`biz.RequireAllScope`）。
- **幂等与审计**：成员增删只对实际变化的设备写一条 `devices_added` / `devices_removed`（`DeviceGroupMembershipAuditSummary`），没有变化时不写审计；Update 无变化时幂等返回；成员增删不改变 etag 与 `update_time`；成员增删按租户经 `ratelimit.batch` 限流，在事务之前判定。
- **可见性**：分组本身不受数据范围约束；成员增删的设备须全部对调用方可见，否则以请求顺序中第一个不可见的设备返回 `DEVICE_NOT_FOUND`；`ListDeviceGroups(device=…)` 在设备不存在、已删除或不可见时返回空列表。
- **列表**：AIP-160 AND 子集（`display_name` 精确与前缀、`type`、`device`），排序 `create_time`、`display_name`（默认 `create_time desc`），offset 分页（Pager，20 / 500），令牌绑定租户、过滤与排序。
- **复用接口**：`biz.GroupRepo.GetGroup` 可绑定任一连接池的 `Data`，T6 在查询池上读取分组类型与条件；DSL 的 `group` 字段沿用 T2 的 `FilterRefRepo` 与编译器。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | `services/device`：DeviceGroupService 全部方法 |
| API / proto | 无（使用 0057 冻结的 proto） |
| 数据库 / 迁移 | 无新迁移（T1 已建 `device_group`、`device_group_member` 与用量列） |
| 事件契约 | 无领域事件；审计 `audit.device.device_group.{created,updated,deleted,devices_added,devices_removed}`（0057 已登记） |
| 配置 / 部署 | 无（`quota.device_groups_per_tenant`、`quota.devices_per_static_group`、`ratelimit.batch` 由 T1 交付） |

### 1.5 风险与回滚

- 死锁：所有写事务按设备 → 分组 → 成员 → 用量的方向取锁；并发用例覆盖「添加成员 / 删除设备」「添加成员 / 删除分组」。
- 成员上限超额：`member_count` 在已 `FOR UPDATE` 的分组行上条件更新，并发用例断言不超额。
- 回滚：服务尚未部署，回滚提交即可；没有迁移。

### 1.6 验证方式

- `services/device`：`go build ./...`、`go vet ./...`（含 `-tags integration`）；`go test -race ./...`；`go test -race -tags integration ./...`；golangci-lint（两种 build tag）0 问题；`GOWORK=off go mod tidy -diff` 无差异；`go generate ./...` 后 mock 无差异。
- `make docs-lint`。
- 提交前在最新 main 上执行全仓 `make test-integration`，再执行 `make ci`（lint、docs-lint、`-race` 单测、cover-check、合并集成覆盖率的 cover-diff、secrets）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/device/internal/biz/group.go` | 分组领域模型（`DeviceGroup`、`GroupType`）、资源名、可更新字段、成员增删的结果与审计摘要、`GroupNotFound` |
| 新增 | `services/device/internal/biz/group_ports.go` | `GroupRepo`（分组、成员、设备归属）、`GroupUsageRepo`（分组数）、`GroupMetrics` 与 `GroupQuery`（mockgen 指令） |
| 新增 | `services/device/internal/biz/group_usecase.go` | Get、List（`device` 过滤的可见性）、Create（类型规则、条件规范化、分组数配额）、Update（掩码合并、类型规则、条件变化要求全部范围、幂等）、Delete（全部范围、分批删除成员、分组数 − 1）、AddDevices / RemoveDevices（限流、设备 `FOR KEY SHARE` 与可见性复核、分组 `FOR UPDATE` 与类型复核、实际变化才写审计） |
| 新增 | `services/device/internal/biz/mock/mock_group.go` | mockgen 生成 |
| 新增 | `services/device/internal/biz/group_usecase_test.go` | biz 单测（gomock、表驱动） |
| 新增 | `services/device/internal/data/group.go` | 分组仓储：加锁读取、列表与计数（`display_name`、`type`、`device` 过滤，`create_time` / `display_name` 排序）、`INSERT … ON CONFLICT DO NOTHING` 建分组、改名的唯一冲突映射、按 1000 行分批删除成员后软删除、设备 `FOR KEY SHARE`、成员增删与 `member_count` 条件更新 |
| 新增 | `services/device/internal/data/group_usage.go` | 在 T2 的 `UsageRepo` 上追加 `AddGroups` / `RemoveGroups`（独立文件） |
| 新增 | `services/device/internal/data/group_test.go` | 假驱动单测：事务外调用、驱动错误、模型转换 |
| 新增 | `services/device/internal/data/group_integration_test.go` | data 集成测试（见 2.3） |
| 新增 | `services/device/internal/service/group.go`、`convert_group.go` | `DeviceGroupService`（offset 令牌绑定租户、过滤与排序）、proto 转换、掩码、列表过滤（`device` 解析为设备 ID）、审计值编码 |
| 新增 | `services/device/internal/service/group_test.go`、`group_convert_test.go` | service 单测（含每个字段的单字段 PATCH 通过 protovalidate、`*` 清空描述、DSL 错误到 `field.filter`） |
| 修改 | `services/device/server/register_group.go` | 替换桩：装配分组服务（业务池、`ratelimit.batch`、两项配额、T2 的 DSL 拒绝指标）与审计编码 |
| 新增 | `services/device/server/register_group_integration_test.go` | 模块内装配集成测试（见 2.3） |
| 修改 | `services/device/server/server_integration_test.go` | 只在 `implemented()` 追加 DeviceGroupService 的 7 个方法 |
| 修改 | `docs/design/device.md` | 第 5.6、9.3、9.6、12 节与第 19 节 T4 行按实现补全，第 19 节末尾追加 0066 勘误（见 2.2） |
| 新增 | `docs/0066-device-groups.md` | 本记录 |

没有新迁移、没有新依赖（`go.mod` 不变）、不修改 api 模块。

### 2.2 与计划及设计的偏差

以下各项是原文未定义、由实现确定的行为，已在设计中写明并在第 19 节末尾登记勘误（「确认登记见改动记录 0066 §2.2」）：

- **列表的默认排序与过滤写法**：第 9.3 节只列了可排序字段。默认按 `create_time desc`（tiebreak `id`），与 `ListDevices` 一致；`type` 取枚举名 `TYPE_STATIC` / `TYPE_DYNAMIC`（其他取值为 `INVALID_ARGUMENT`）；`device` 只支持 `= "devices/{id}"`，`!=`、前缀或非设备资源名为 `INVALID_ARGUMENT`（不静默返回空，与 DSL 的 `value_invalid` 一致）；多个 `device` 条件取交集（AND 子集的自然语义），任一设备不可见即为空。
- **`DEVICE_GROUP_TYPE_MISMATCH` 的 metadata**：创建时分组尚无资源名，只有 `type`；`type` 取枚举名。
- **删除分组**：软删除时 `member_count` 归零（成员行已删除），并在事务最后扣减分组数（第 6.1 节表中已有，第 5.6 节补上）。
- **修改动态条件的判定**：以规范形式是否变化判定「修改」；同义写法视为未修改，幂等返回且不要求全部范围（没有改写条件，Job 引用的目标不变）。
- **T4 行的 `metrics_group.go`**：第 15 节没有分组专属指标；动态条件被拒计入 T2 的 `iot_device_filter_rejections_total`（`data.NewDeviceMetrics` 可重复调用），配额拒绝计入 T1 的 `iot_device_quota_rejections_total`，因此不新建该文件，T4 行标为「如需」。
- **分组的读取与列表走业务池**：第 12 节原文的业务池只列点查询与写操作，没有说明分组列表用哪个池。分组每租户 ≤ 1000 行，列表与计数（含 `device` 过滤时读取设备归属）是租户内的小查询，使用业务池，不占查询池与按租户的查询名额；第 12 节「PG 连接」行已写明（查询池仍只用于设备的 DSL 列表与计数、设备集合解析）。

设计未定义、由本任务决定且不改变设计语义的点（未登记勘误）：

- **分组数的端口与文件**：0064 §2.4 建议在 `UsageRepo` 上追加分组数方法；为不修改 T2 的 `biz/device_ports.go`（`UsageRepo` 接口）与 `data/usage.go`，biz 另定义 `GroupUsageRepo`，data 在 `group_usage.go` 中为同一个 `*UsageRepo` 类型追加方法（同包不同文件，避免与 T5 追加活动任务数的修改冲突）。
- **设备归属与锁**：成员增删的设备 `FOR KEY SHARE` 由分组仓储的 `DeviceOwners` 完成（只读 `id`、`org_id`、`created_by`），不在 T2 的 `DeviceRepo` 上增加锁模式；`READ COMMITTED` 下等到删除设备的事务提交后按最新行复核 `deleted_at IS NULL`。
- **错误的先后**：按第 6.1 节的加锁顺序先锁设备再锁分组，因此同时存在不可见设备与不存在的分组时返回 `DEVICE_NOT_FOUND`；不可见设备取请求顺序中的第一个（metadata `device`）。
- **静态分组的 `filter`**：创建与更新都按原样判定非空即 `DEVICE_GROUP_TYPE_MISMATCH`（不先解析），空串（含 `*` 掩码下未提供）视为未设置。
- **成员增删的审计**：`devices` 为实际变化的设备、按请求顺序；`Old` 为空；成员增删不改变 revision 与 `update_time`（proto 已写明）。
- **成员数不一致**：移除成员时 `member_count` 小于实际删除的行数返回 `INTERNAL`（同 `RemoveDevices`），不静默归零；用量行的分组数同理。
- **T6 复用**：`data.NewGroupRepo(d, m)` 的连接池由数据层决定，T6 可在查询池上用 `GetGroup` 读取分组的类型与条件；静态分组的键集分页由 T6 在自己的文件中实现。

基线：分支起点为 8f62c52；提交前同步到最新 main `ec1759c`（含 0072、0073 以及 T3 `0065`），完整保留 T3 与 T4 对 `docs/design/device.md`（0065 与 0066 勘误及各自章节）与 `services/device/server/server_integration_test.go`（T3 的 `expectedDurables` 与 T4 的 `implemented()` 7 个方法）的全部修改；阶段 1 复审（代码、SQL、并发、安全与文档）无阻塞缺陷，全仓门禁均在 `ec1759c` 上通过。

交付前自查：`gocognit` 提示 `Update` 复杂度超限，拆出 `merge`；`lll`、`prealloc`、`ineffassign` 均已修正。

评审处理：

| # | 发现 | 结论 | 处理 |
|---|---|---|---|
| 1 | 分组列表走业务池，与第 12 节业务池的用途说明不一致，却记为「未登记勘误」 | 成立 | 保留实现；第 12 节「PG 连接」行补写分组的读取与列表（每租户 ≤ 1000 行）在业务池中，第 19 节 0066 勘误追加一条，本节该项移到「已登记勘误」部分 |
| 2、6 | 越权矩阵的他租户分支只用受害租户的设备增删成员，在设备可见性检查处就返回 `DEVICE_NOT_FOUND`，没有走到分组的租户隔离；也没有核对攻击者租户的 outbox | 成立 | `TestDeviceGroupDataScopeMatrix` 在攻击者租户建一台自己可见的设备，用它对受害租户的静态分组调用 Add 与 Remove，断言 `DEVICE_GROUP_NOT_FOUND`（metadata `device_group`）；该分支结束时核对受害分组的 `groupState`、受害租户与攻击者租户的 outbox 都不变 |
| 3、7 | 状态仍为「进行中」，§1.6 未列、§2.3 未执行全仓 `make test-integration` 与 `make ci` | 成立 | §1.6 补上这两项；分支快进到最新 main 后执行，结果见 2.3，状态改为「已完成」 |
| 4 | 范围较小的用户可以创建动态分组并改显示名，冒充管理员常用的分组，使之后按名称选择分组的 Job / OTA 按管理员的 `ALL` 范围求值，作用到自己范围之外的设备 | 成立，属于设计层面的缺口（实现与第 5.6 节一致） | 按评审建议不在 T4 内自行扩大范围，不改行为与设计文字；已列入 2.4，交设计负责人在三种做法中决定，决定后按约定修改第 5.6 节（或第 14 节）并登记勘误 |
| 5 | 「添加成员 / 删除设备」「添加成员 / 删除分组」的并发用例没有起跑屏障、不确认锁等待，交错从未被确定地执行 | 成立 | data 集成测试新增四个确定性用例：一方在不重试的事务中完成加锁与写入后保持未提交（`holdTx`），另一方启动后用 `require.Eventually` 轮询 `pg_stat_activity` 确认进入 `Lock` 等待，再提交并断言返回原因、成员行、`member_count` 与分组数（对应关系见 2.3 验收逐条）；原有多轮并发用例保留为死锁冒烟用例 |

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/device && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `go test -race -count=1 ./...`（services/device） | 通过：conf、biz、data、migrations、service、server |
| `make test-integration`（全仓，基于最新 main `ec1759c`） | 通过（退出码 0）：api、apps/iotctl、pkg、protocol、sdk/device-go、services/apigw、services/device、services/iam、services/product、test 共 10 个模块，87 个包 ok；services/device 的 data 17.1s（含本任务的 `TestGroupRepoLifecycle`、`TestGroupRepoList`、`TestGroupMembers`、`TestUsageGroups`、`TestGroupMemberLimitConcurrent`、`TestGroupAddMembersVsDeleteDevice`、`TestGroupAddMembersVsDeleteGroup`、`TestGroupAddMembersWaitsForDeleteDevice`、`TestGroupDeleteDeviceWaitsForAddMembers`、`TestGroupAddMembersWaitsForDeleteGroup`、`TestGroupDeleteGroupWaitsForAddMembers`、`TestGroupFilterListing`）、migrations 1.1s、server 159.0s（含 T1 的鉴权矩阵 `TestServeAllRPCsAuthorized`、T2、T3 与本任务的 `TestDeviceGroupServiceFlow`、`TestDeviceGroupQuota`、`TestDeviceGroupDataScopeMatrix`、`TestDeviceGroupRateLimited`、`TestDeviceGroupMembersVsDeleteDevice`） |
| `make ci`（全仓，基于最新 main `ec1759c`，含 `lint`、`docs-lint`、`test`、`test-scripts`、`cover-check`、`cover-diff`、`secrets`） | 通过（退出码 0）：全部 11 个模块（含 tools）golangci-lint 0 issues，`lint-proto`（buf lint / format、api-linter、reason 唯一性）、模块架构检查、actionlint、`lint-tidy` 通过；`docs-lint`（markdownlint 218 个文件 0 issues、296 个 Mermaid 图（160 个文件）校验通过、改动记录与 ADR 命名编号检查通过）；全仓 `-race -shuffle=on` 单测通过；脚本自测 17 项通过；gitleaks no leaks found |
| 变更行覆盖率（`make ci` 的 `cover-diff`，`BASE=main`，基线 `ec1759c`，合并全仓单测与 `make test-integration` 覆盖率） | 96.26%（721/749，要求 ≥ 80%）：`biz/group.go` 100.00%（13/13）、`biz/group_usecase.go` 99.25%（265/267）、`data/group.go` 93.33%（224/240）、`data/group_usage.go` 94.29%（33/35）、`service/convert_group.go` 96.83%（61/63）、`service/group.go` 96.58%（113/117）、`server/register_group.go` 85.71%（12/14） |
| 覆盖率门禁（`make ci` 的 `cover-check`） | `services/device/internal/biz/` 95.78%（907/947，要求 ≥ 70%）；`pkg/` 96.47%（9630/9982）、`protocol/` 98.89%（1780/1800）、`services/apigw/internal/biz/` 98.99%（683/690）、`services/iam/internal/biz/` 98.26%（4407/4485）、`services/product/internal/biz/` 95.40%（934/979） |
| `.cache/tools/bin/golangci-lint run ./...`、`--build-tags integration ./...`（services/device） | 0 issues |
| `GOWORK=off go mod tidy -diff`（services/device） | 无差异（没有新增依赖） |
| `go generate ./...`（mockgen，`.cache/tools/bin` 在 PATH 中） | 已有 mock 无差异，新增 `mock_group.go` 与提交内容一致 |

验收逐条：

| T4 验收 | 实现与测试 |
|---|---|
| `DeviceGroupService` 全部方法（第 5.6 节） | `TestDeviceGroupServiceFlow`（经 gRPC 走通 7 个方法，逐步核对审计 subject，P1 无分组领域事件）；`TestServeAllRPCsAuthorized` 的 7 个方法进入 `implemented()`，有权限用户与应用到达业务逻辑、服务主体与只读用户被拒 |
| 成员增删：幂等 | `TestGroupMembersIdempotent`（biz）、`TestGroupMembers`（data：已是成员跳过、不是成员跳过）、`TestDeviceGroupServiceFlow`（重复加入只计新设备、重复移除为 0、无变化没有审计） |
| 成员增删：上限、成员上限并发不超额 | `TestGroupMemberLimitConcurrent`（上限 10，8 个事务各加 3 台，恰好 3 个成功，`member_count` = 成员行 = 9）、`TestGroupMembers`（超限整次回滚）、`TestDeviceGroupQuota`（`devices_per_static_group`，没有成员与审计；`device_groups_per_tenant`，分组回滚；两项拒绝计数） |
| 成员增删：可见性 | `TestGroupMembersRejected`（第一个不可见或不存在的设备、事务前判定的限流与校验）、`TestDeviceGroupDataScopeMatrix`（五种范围、未指定与他租户：不可见设备的增删返回 `DEVICE_NOT_FOUND`，metadata 为该设备） |
| 成员增删：第 6.1 节的加锁顺序；并发「添加成员 / 删除设备」「添加成员 / 删除分组」不产生孤儿成员、不死锁，删除设备后 `member_count` 正确 | 确定性交错（一方加锁写入后不提交，确认另一方进入 `Lock` 等待后再提交）：`TestGroupAddMembersWaitsForDeleteDevice`（删除设备先持锁：添加的 `FOR KEY SHARE` 等待，提交后按最新行复核为已删除，返回 `DEVICE_NOT_FOUND`，两个分组都没有成员行、`member_count` 为 0）、`TestGroupDeleteDeviceWaitsForAddMembers`（添加先持锁：删除设备的 `FOR UPDATE` 等待，提交后看到新成员行并删除，`member_count` 3 → 2 且等于成员行数）、`TestGroupAddMembersWaitsForDeleteGroup`（删除分组先持锁：添加在分组 `FOR UPDATE` 上等待，提交后返回 `DEVICE_GROUP_NOT_FOUND`，成员行与 `member_count` 为 0，分组数已扣减）、`TestGroupDeleteGroupWaitsForAddMembers`（添加先持锁：删除分组等待，提交后分批删除清掉新成员，分组数已扣减）；死锁冒烟：`TestGroupAddMembersVsDeleteDevice`、`TestGroupAddMembersVsDeleteGroup`（不重试死锁的连接池，各 20 轮，没有 40P01、没有已删除设备或已删除分组的成员行、`member_count` = 成员行数，被删设备所在的另一分组 `member_count` 归零）；`TestDeviceGroupMembersVsDeleteDevice`（经 gRPC 的真实用例）；`TestDeviceGroupServiceFlow`（删除设备后成员行与 `member_count` 减少） |
| 动态分组条件的校验与规范化 | `TestCreateGroup`、`TestCreateGroupRejected`（缺少、空白、`group_in_group_filter`、语法错误并计数）、`TestUpdateGroup` / `TestUpdateGroupRejected`（同义写法无变化、清空被拒）；经 gRPC 输出规范形式、`field.filter = "group_in_group_filter at 0"` |
| `group="deviceGroups/<ID>"` 对静态与动态分组的列表结果正确（T2 的编译器） | `TestGroupFilterListing`（经仓储创建的分组：静态、动态、AND、NOT、与范围取交集、删除后 `group_not_found`）、`TestDeviceGroupServiceFlow`（修改条件即时生效）、`TestDeviceGroupDataScopeMatrix`（每种范围只看到范围内的成员） |
| `ListDeviceGroups` 的 `device` 过滤（不可见设备返回空） | `TestListGroups`（可见、不可见、不存在、两台中一台不可见）、`TestGroupRepoList`（成员匹配、两台取交集）、`TestDeviceGroupDataScopeMatrix`（每种范围 × 每台设备） |
| 分组删除的成员分批清理 | `TestGroupRepoLifecycle`（2503 行成员按 1000 行分批删除后为 0，名称可复用，分组数扣减） |
| 审计 | `TestDeviceGroupServiceFlow`（created、updated、deleted、devices_added、devices_removed；冲突、重名、无变化与被拒的调用没有审计）、`TestGroupAuditCodec`（摘要编码） |
| G9 分组与成员可见性（写操作的 BOLA 断言属主数据、revision、outbox 不变） | `TestDeviceGroupDataScopeMatrix`：分组行（revision、`member_count`、条件、删除标记）与成员集合、outbox 在越权增删、低范围改写条件与删除、他租户写操作之后都不变；他租户用自己租户内可见的设备增删本租户分组的成员返回 `DEVICE_GROUP_NOT_FOUND`，双方租户的 outbox 都不变；低范围用户改写动态条件与删除分组返回 `PERMISSION_DENIED`（`check=data_scope`），全部范围可以 |

### 2.4 遗留问题与后续事项

- 待设计负责人决定（评审发现 4）：范围较小的用户可以创建动态分组（条件覆盖全租户）并修改任意分组的显示名，冒充管理员常用的分组；之后管理员按名称选择该分组发起 Job / OTA 时，条件按管理员的 `ALL` 范围求值，作用到该用户范围之外的设备（已创建的 Job 按资源 ID 引用分组，不受影响）。可选做法：(1) 修改动态分组的显示名也要求 `ALL`；(2) 创建动态分组要求 `ALL`；(3) 不改行为，在第 14 节登记为接受的风险，并要求 command / ota 的选择界面同时展示分组的条件与创建者。决定后修改第 5.6 节（或第 14 节）并登记勘误；如需改行为，由后续任务修改 `biz/group_usecase.go` 的 Create / Update。
- T6：`ResolveDeviceTargets` 的分组目标在查询池上用 `data.NewGroupRepo(w.queryData, w.metrics).GetGroup` 读取类型与条件；动态分组经 `biz.ResolveDeviceFilter` 内联，静态分组按成员表 `(group_id, device_id)` 键集分页（第 6.11 节）。
- D-N-25：分组成员与条件变化的事件随附录 A 兼容新增，届时在本任务的事务内追加发布。
