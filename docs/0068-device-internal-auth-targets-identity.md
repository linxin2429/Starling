# 0068 device：认证上下文、设备集合与设备身份（device T6）

| 项目 | 内容 |
|---|---|
| 编号 | 0068 |
| 日期 | 2026-12-13 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §2（G2、G8、G9）、§6.7、§6.11、§6.12、§8.6、§9.2、§12、§13、§15、§17、§19（T6）；[0063](0063-device-skeleton-schema-shared.md)（T1）、[0064](0064-device-devices-secrets-dsl-count.md)（T2）、[0065](0065-device-product-deletion-status-consumers.md)（T3）、[0066](0066-device-groups.md)（T4）；前置 [0059](0059-pkg-listing-aip-helpers.md)；ADR-0033～0038 |

## 一、计划

### 1.1 背景与目标

device 设计拆分的 T6：在 T1 的骨架（内部池、查询池、按租户的查询并发、调用方白名单鉴权器）、T2 的 DSL 编译器与范围查询、T4 的分组仓储之上实现 `InternalService` 余下的三个方法：

- `ResolveDeviceAuthContext`（第 6.7 节）：connector 按 `(productKey, deviceName)` 取得认证上下文（含明文 `deviceSecret`）。
- `ResolveDeviceTargets`（第 6.11 节）：command、data 把四种目标（DSL、分组、设备 ID 列表、设备名列表）与发起者的范围快照解析为设备集合，键集分页。
- `ResolveDeviceIdentity`（第 6.12 节）：pki 签发证书前核对设备存在、属于该租户并在发起者的数据范围内。

完成后 G8 的三个内部接口、G2 的认证上下文部分、G9 中设备集合与设备身份的范围快照部分在模块内可用，契约供 P1 pki 与 P2 connector、command、data 接入。

### 1.2 范围

- 做（第 19 节 T6 行）：
  - biz：`internal_auth.go` / `internal_auth_ports.go`（认证上下文用例与端口）、`internal_targets.go` / `internal_targets_ports.go`（设备集合解析用例与端口）、`internal_identity.go` / `internal_identity_ports.go`（设备身份用例与端口）；mockgen 生成 `mock/mock_internal_{auth,targets,identity}.go`。
  - data：`internal_auth.go`（内部池：按 `(product_id, name)` 读未删除、产品无墓碑的设备与密文）、`internal_identity.go`（同一条件读取设备归属，不读密文）、`internal_targets.go`（查询池：DSL 与动态分组的 `(created_at, id)` 键集、静态分组的成员 `(group_id, device_id)` 键集、ID 列表与名称列表的批量读取，均与数据范围取交集）、`metrics_internal.go`（`iot_device_auth_context_lookups_total{result}`，预置 `found` / `not_found`）。
  - service：`internal_auth.go`、`internal_targets.go`（范围快照、目标的规范形式与令牌绑定、`page_size` 按 1000 / 1000 规范化）、`internal_identity.go`；`internal.go` 只在结构体与构造函数中追加依赖。
  - server：`register_internal.go` 只追加依赖（内部池上的认证与身份仓储、查询池上的目标仓储与分组仓储、按租户并发、另建的 1000 / 1000 Codec、指标）；`server_integration_test.go` 只在 `implemented()` 追加三个方法；`register_internal_integration_test.go` 追加用例。
  - 测试：biz 单测（gomock、表驱动、`clock.NewFake`）、service 单测、data 集成测试（三个仓储在真实库与 RLS 下的结果，含墓碑、已删除、他租户、五种范围、键集续跑）、模块内装配集成测试（三个方法经 gRPC 的结果、调用方白名单的真实计数、慢查询隔离、`page_size`）、`ResolveDeviceTargets` 的 EXPLAIN（复用 T2 的 100 万设备数据集，`IOT_DEVICE_EXPLAIN=1`）、三个方法的延迟测量（`IOT_DEVICE_LATENCY=1`）。
- 不做：`pkg/deviceclient`、吊销水位与 connector 的缓存（P2，D-N-1）；pki 的指纹绑定（D-N-19）；按 `deviceId` 的轮换核实（P4，D-N-24）；部署、告警规则与看板（T8）；api 模块（0057 已冻结）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph service
    IS["InternalService（T2 的结构体与计数方法）"]
    AU["internal_auth"]
    TG["internal_targets：快照、规范形式、令牌（1000 / 1000）"]
    ID["internal_identity"]
  end
  subgraph biz
    AUC["AuthContextUsecase"]
    TUC["TargetsUsecase：范围展开 → 按租户并发 → 快照事务"]
    IUC["IdentityUsecase"]
  end
  subgraph data
    AR["AuthContextRepo（内部池）"]
    IR["IdentityRepo（内部池）"]
    TR["TargetRepo（查询池，3s）"]
    GR["GroupRepo.GetGroup（T4，查询池）"]
    FR["FilterRefRepo + 编译器（T2，查询池）"]
  end
  IS --- AU & TG & ID
  AU --> AUC --> AR
  ID --> IUC --> IR
  TG --> TUC --> TR & GR & FR
```

- **认证上下文**：经产品目录（productclient 缓存）按 productKey 定位租户与产品，产品不存在映射为 `DEVICE_NOT_FOUND`（metadata `product_key`、`device_name`）；在产品所属租户的内部池只读事务内按 `uk_device_tenant_id_product_id_name` 读取未删除、且产品状态行无墓碑的设备与密文；事务外解密（失败为 `UNAVAILABLE`）；禁用的设备照常返回。按结果计数 `found` / `not_found`。
- **设备身份**：先校验范围快照（本人范围缺少 `creator` 为 `INVALID_ARGUMENT`），产品不存在或属于其他租户为 `DEVICE_NOT_FOUND`；展开快照后在内部池按同一条件读取设备归属，不在快照内同样为 `DEVICE_NOT_FOUND`；不读取密文。
- **设备集合解析**：范围快照经 `biz.ScopeSnapshot` 转为过滤条件并经 iam 展开；按租户的 `targets` 类别并发（与北向列表分别计数）；查询池的快照事务内：DSL 目标经 T2 的 `ResolveDeviceFilter` 与编译器，按 `(created_at, id)` 升序键集；分组目标经 T4 的 `GetGroup` 读取类型，动态分组以 `ParseGroupFilter` 解析其条件后同 DSL，静态分组按成员表 `(group_id, device_id)` 键集；ID 列表与名称列表按列表顺序以下标分页，每页一次批量读取，不存在、已删除或不在范围内的条目计入 `excluded_count`；名称列表的 productKey 经本租户的产品状态行解析（与 DSL 的 `product_key` 一致），没有对应的产品状态行时整页剔除。语句超时映射为 `TIMEOUT` 并计入 `iot_device_query_timeouts_total{op="targets"}`（沿用 T2 的 `StatementTimedOut`）。
- **令牌**：同一签名密钥另建 `WithPageSizeLimits(1000, 1000)` 的 Codec；`FilterHash` 绑定集合名、租户、目标种类与规范形式（DSL 规范形式、分组资源名、ID / 名称列表）与范围快照（范围、排序后的部门、creator），任一不同返回 `INVALID_ARGUMENT`。
- **调用方白名单**：沿用 T1 的鉴权器与 `iot_device_internal_calls_total`，模块内集成测试以真实调用核对三个方法按调用方的 `allowed` / `denied` 计数。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | `services/device`：InternalService 的 ResolveDeviceAuthContext、ResolveDeviceTargets、ResolveDeviceIdentity |
| API / proto | 无（使用 0057 冻结的 proto） |
| 数据库 / 迁移 | 预计无新迁移（使用 T1 的索引；EXPLAIN 不符合第 8.6 节时在 `2026120706xxxx` 段处理） |
| 事件契约 | 无 |
| 配置 / 部署 | 无（`internal.callers`、`query.*`、`pagination.key` 由 T1 交付） |

### 1.5 风险与回滚

- 认证上下文返回明文密钥：只给 connector（T1 的配置校验强制），日志与错误不含密钥，响应字段已标 `SENSITIVITY_SECRET`。
- 范围快照被放大：快照只用于收紧（与目标条件以 AND 连接，ID / 名称列表逐个按范围过滤），本人范围缺少 creator 时拒绝，未指定范围为空集；集成测试覆盖。
- 回滚：服务尚未部署，回滚提交即可；没有迁移。

### 1.6 验证方式

- `services/device`：`go build ./...`、`go vet ./...`（含 `-tags integration`）；`go test -race ./...`；`go test -race -tags integration ./...`；golangci-lint（两种 build tag）0 问题；`GOWORK=off go mod tidy -diff` 无差异；`go generate ./...` 后 mock 无差异。
- `make docs-lint`。
- 提交前在最新 main 上执行全仓 `make test-integration`，再执行 `make ci`（lint、docs-lint、test、test-scripts、cover-check、合并集成覆盖率的 cover-diff、secrets），记录 biz 覆盖率与变更行覆盖率。
- EXPLAIN（`IOT_DEVICE_EXPLAIN=1`）与延迟测量（`IOT_DEVICE_LATENCY=1`）按开关运行，结果记入 2.3。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/device/internal/biz/internal_auth.go`、`internal_auth_ports.go` | `InternalAuthUsecase`：产品目录按 productKey 定位租户与产品 → 内部池只读事务读取设备与密文 → 事务外解密；`DeviceByNameNotFound`（metadata `product_key`、`device_name`）；端口 `AuthContextRepo`、`AuthContextMetrics`（mockgen 指令） |
| 新增 | `services/device/internal/biz/internal_identity.go`、`internal_identity_ports.go` | `InternalIdentityUsecase`：快照转过滤条件 → 产品目录与租户核对 → 展开快照 → 内部池只读事务读取设备归属 → `Visible` 判定；端口 `IdentityRepo` |
| 新增 | `services/device/internal/biz/internal_targets.go`、`internal_targets_ports.go` | `InternalTargetsUsecase`：快照转过滤条件并展开 → `targets` 类别的按租户并发 → 查询池快照事务内按四种目标读取一页（DSL 与动态分组 `(created_at, id)` 键集、静态分组成员 `device_id` 键集、ID 与名称列表按下标）；语句超时映射 `TIMEOUT` 并计数；端口 `TargetRepo`、`TargetGroupReader`、`TargetMetrics` |
| 新增 | `services/device/internal/biz/mock/mock_internal_{auth,identity,targets}.go` | mockgen 生成 |
| 新增 | `services/device/internal/biz/internal_{auth,identity,targets}_test.go` | biz 单测（gomock、表驱动、无 sleep） |
| 新增 | `services/device/internal/data/internal_auth.go`、`internal_identity.go` | 按 `(tenant_id, product_id, name)` 读取未删除、产品状态行无墓碑的设备（共用 `sqlLiveDeviceByName`）；认证上下文读取密文，设备身份只读取归属 |
| 新增 | `services/device/internal/data/internal_targets.go` | `TargetRepo`：DSL 目标复用 T2 的 `deviceWhere` 与 describe-exec 执行（升序键集）、静态分组成员 JOIN 设备主键、ID / 名称的 `= ANY` 批量读取，条件都含租户、未删除与数据范围 |
| 新增 | `services/device/internal/data/metrics_internal.go` | `iot_device_auth_context_lookups_total{result}`，预置 `found` / `not_found` |
| 新增 | `services/device/internal/data/internal_targets_test.go`、`metrics_internal_test.go` | SQL 组装与事务外调用、指标单测 |
| 新增 | `services/device/internal/data/internal_{auth,identity,targets}_integration_test.go` | data 集成测试（见 2.3） |
| 新增 | `services/device/internal/data/internal_targets_export_integration_test.go`、`internal_targets_explain_integration_test.go` | 对外暴露 SQL 组装供 EXPLAIN；在 T2 的 100 万设备数据集上记录第 8.6 节 `ResolveDeviceTargets` 的计划（`IOT_DEVICE_EXPLAIN=1`） |
| 新增 | `services/device/internal/service/internal_auth.go`、`internal_identity.go`、`internal_targets.go` | 三个 RPC；`snapshotFromProto`（部门 ID 规范化为小写标准形式）、设备 ID 与部门 ID 按 UUID 去重核对（`canonicalUUIDs`）、令牌摘要（集合名、租户、目标种类与规范形式、排序后的范围快照）、令牌位置的编解码 |
| 修改 | `services/device/internal/data/scope.go`、`scope_test.go` | T1 的数据范围 SQL：`scopeCondition` 先判部门集合为空再判未展开，没有部门的「本部门及下级」为 `FALSE`（见 2.2，文件归属之外）；单测的展开替身与真实展开器一致，追加该情形 |
| 新增 | `services/device/internal/service/internal_{auth,identity,targets}_test.go` | service 单测（页大小 0 / 1000、令牌绑定、各目标的令牌续跑、参数错误） |
| 修改 | `services/device/internal/service/internal.go` | 只在结构体与构造函数中追加三个用例与 1000 / 1000 的 Codec，注释改为指向三个文件 |
| 修改 | `services/device/internal/service/internal_test.go` | `NewInternalService` 调用追加 `nil` 参数，删除「其余方法 UNIMPLEMENTED」的断言（见 2.2） |
| 修改 | `services/device/server/register_internal.go` | 追加依赖：内部池上的认证与身份仓储、查询池上的目标、分组（T4 `NewGroupRepo`）与 DSL 引用（T2 `NewFilterRefRepo`）仓储、`targets` 并发、`WithPageSizeLimits(1000, 1000)` 的分页器、指标 |
| 修改 | `services/device/server/register_internal_integration_test.go` | 追加 T6 用例（见 2.3），计数用例不变 |
| 修改 | `services/device/server/server_integration_test.go` | 只在 `implemented()` 追加 InternalService 的三个方法 |
| 修改 | `docs/design/device.md` | 第 6.7、6.11、6.12、8.6、13、17 节按实现补全，第 19 节末尾追加 0068 勘误（见 2.2） |
| 新增 | `docs/0068-device-internal-auth-targets-identity.md` | 本记录 |

没有新迁移、没有新依赖（`go.mod` 不变）、不修改 api 模块。

### 2.2 与计划及设计的偏差

以下各项已在设计中写明并在第 19 节末尾登记勘误（「确认登记见改动记录 0068 §2.2」）：

- **并发名额的位置**：第 6.11 节时序图原先把按租户的并发名额画在解析 DSL 之前。实现与 T2 的 `ListDevices` 一致：service 先解析 DSL、校验令牌，biz 展开范围快照（`DEPARTMENT_AND_BELOW` 经 iam）后再取名额，名额只覆盖查询池上的排队与执行，iam 展开的耗时不占用本租户的名额；时序图已改。
- **令牌与位置**：令牌摘要 = 集合名 `deviceTargets`、租户、目标种类、目标的规范形式（DSL 规范形式，同义写法令牌仍有效；分组 ID；ID 列表；productKey 与名称列表）、范围快照（`data_scope`、排序后的部门 ID、`creator`）；位置按目标种类为两段键集 `(created_at, id)`、一段键集（成员 `device_id`）或下标 offset，位置与目标种类不符（只有篡改或缺陷才会出现）返回 `INVALID_ARGUMENT`（`field.page_token`）。第 6.11 节已写明。
- **设备名列表的产品解析**：`product_key` 按本租户的产品状态行（`FilterRefRepo.ProductIDs`，与 DSL 的 `product_key` 相同）解析，不经 product；没有产品状态行（产品不存在、属于他租户或其下从未建过设备）时本页条目全部剔除。墓碑产品仍有产品状态行，其下尚未删除的设备照常返回（设备集合只排除已删除的设备，与 DSL 目标和列表一致，与认证上下文、设备身份不同）；第 6.11 节原文只写了产品不存在或属于他租户，已补写墓碑产品一句。
- **静态分组的键集**：第 6.11 节「键集」一条原先写死「复用成员表的唯一索引」，与第 8.6 节按 EXPLAIN 修改后的说法不一致，改为「按成员的 `device_id` 键集（通常复用成员表的唯一索引，计划见第 8.6 节）」。
- **设备身份依赖 iam**：设备身份在 `DEPARTMENT_AND_BELOW` 快照下同样经 `ScopeResolver` 展开部门（缓存未命中时访问 iam，不可用时返回 `UNAVAILABLE`），否则无法按 ID 判定可见性。第 6.12 节时序图补上这一步；第 13 节「iam 不可用」一行原先只把设备集合解析列为例外，改为设备集合解析与设备身份。
- **没有部门的「本部门及下级」快照（文件归属之外）**：`department_ids` 可空（不属于任何部门的用户），`ScopeSnapshot.Filter` 与 `authz.NewScopeFilter` 都给出 `IncludeSubOrgs=true`、部门为空的过滤条件，`iamclient.OrgExpander` 对空部门集合原样返回；T1 的 `scopeCondition` 先判 `IncludeSubOrgs`，把它当作未展开的编程错误，设备集合解析因此返回 `INTERNAL`（`ListDevices` 与导出同样受影响）。根因在数据范围 SQL 的判定顺序与 `authz.ScopeFilter.Allows`（先判部门为空）不一致，修正为先判部门集合为空（`FALSE`），三处入口都得到空集；设备身份经 `Visible` 本来就返回 `DEVICE_NOT_FOUND`，不受影响。修改 T1 的 `internal/data/scope.go`（判定顺序与注释）与 `scope_test.go`（展开替身与真实展开器一致，追加该情形），超出 T6 行的文件归属（「数据范围 SQL 归 T1」）。
- **动态分组的条件损坏**：分组保存的条件无法解析返回 `INTERNAL`（metadata `device_group`），错误不保留 `*dsl.Error`，避免被映射为请求的 `filter` 不合法。
- **product 不可用**：认证上下文与设备身份对产品目录的非「不存在」错误原样返回（`UNAVAILABLE`），不当作设备不存在（否则 connector 会把 product 抖动负缓存为设备不存在），第 6.7 节已写明。
- **第 8.6 节**：EXPLAIN（2.3）显示静态分组第 N 页在本数据集（大分组占租户成员行的 99%）上改用 `idx_device_group_member_tenant_id_device_id` 的同序范围扫描再按 `group_id` 过滤，顺序与每页代价与唯一索引相同；表中该行改为两种都可能，并新增 `device_ids` / `device_names` 一行。
- **文件归属之外的两处**：T2 的 `internal/service/internal_test.go` 必须随构造函数的新参数修改才能编译，改为传入 `nil` 并删除「其余方法返回 UNIMPLEMENTED」的断言（三个方法已实现），计数断言不变；`internal/data/metrics_internal_test.go` 是 T6 指标文件的单测，T6 行只列了 `metrics_internal.go`。

设计未定义、由本任务决定且不改变设计语义的点（未登记勘误）：

- **校验顺序**：设备身份先把快照转为过滤条件（本人范围缺少 `creator` 立即 `INVALID_ARGUMENT`，不访问产品目录），再查产品与租户，最后展开快照；设备集合解析在取名额之前完成快照校验与展开，非法快照不占名额。
- **未指定范围**：`DATA_SCOPE_UNSPECIFIED` 转为什么都不放行的过滤条件，SQL 为 `FALSE`（设备集合为空集，ID / 名称列表全部计入剔除），设备身份返回 `DEVICE_NOT_FOUND`，不另作短路。
- **密文校验**：未删除设备的密文为空或密钥版本非法时，认证上下文返回内部错误（数据损坏），不当作设备不存在；与 T2 读取密文的检查一致。表约束已保证密文非空与 `key_version ≥ 1`，空字节串是唯一可达的情形（data 集成测试覆盖）。
- **认证上下文的计数口径**：`not_found` 含产品不存在、设备不存在、已删除与墓碑；产品目录不可用、读库失败与解密失败不计入两类结果（它们不是查询结果）。
- **设备集合解析的指标**：被拒的 DSL 与语句超时分别计入 T2 的 `iot_device_filter_rejections_total`（`data.NewDeviceMetrics` 可重复调用）与 T1 的 `iot_device_query_timeouts_total{op="targets"}`；名额拒绝由 T1 的 `QueryLimiter` 计入 `iot_device_query_rejections_total{op="targets"}`。
- **UUID 的规范化**：protovalidate 的 `string.uuid` 接受大写十六进制，`repeated.unique` 按原字符串比较，因此同一 UUID 的大小写两种写法能同时通过校验。service 层解析 `device_ids` 与 `scope.department_ids` 后按 UUID 去重核对，重复返回 `INVALID_ARGUMENT`（`field.device_ids.device_ids[i]` / `field.scope.department_ids[i]`，与 proto 的「不重复」约定一致）；部门 ID 规范化为小写标准形式后交给 biz（设备身份按字符串比较部门，设备集合按 UUID 比较，不规范化时两者对同一快照的判定不同），令牌摘要使用规范化后的设备 ID 与部门 ID。
- **列表目标的页大小**：`device_ids` / `device_names` 同样按 `page_size` 分页（默认 1000，与列表上限相同，通常一页取完），令牌记录下一页的下标；`excluded_count` 只统计本页处理的条目。

基线：分支起点为 9d2d13d；交付前快进到最新 main `a23c729`（含 T5 `0067`），合并 `server_integration_test.go` 的 `implemented()`（保留 T5 的 11 个方法并追加 T6 的 3 个）；设计文档的修改在快进之后进行，0068 勘误追加在 0067 勘误之后，`## 20.` 标题前有空行、没有冲突标记。

评审处理：

| # | 发现 | 结论 | 处理 |
|---|---|---|---|
| 1 | 设备身份在 `DEPARTMENT_AND_BELOW` 快照下经 iam 展开部门，设计第 6.12 节时序图与第 13 节「iam 不可用」一行都没有写出，本节与勘误也未登记 | 成立 | 实现不变（不展开就无法按 ID 判定可见性）；第 6.12 节时序图在读库前加「范围快照为 DEPARTMENT_AND_BELOW 且有部门时展开部门（缓存；iam 不可用返回 UNAVAILABLE）」，第 13 节该行的例外改为设备集合解析与设备身份；本节与第 19 节 0068 勘误各补一条 |
| 2 | 墓碑产品下未删除的设备在设备集合中照常返回，本节称已在设计中写明并登记勘误，但第 6.11 节与勘误都没有这句 | 成立（行为是有意的，与 DSL 的 `product_key` 和列表一致；记录的说法与实际不符） | 第 6.11 节第一条补写「墓碑产品仍有产品状态行，其下未删除的设备照常返回，与认证上下文、设备身份不同」，0068 勘误补上这一条；模块内用例 `TestResolveDeviceTargetsScopes` 追加墓碑产品下 DSL 与设备名两种目标照常返回的断言 |
| 3 | 第 6.11 节「键集」仍写静态分组复用成员表的唯一索引，与第 8.6 节按 EXPLAIN 修改后的说法不一致 | 成立 | 第 6.11 节改为「按成员的 `device_id` 键集（通常复用成员表的唯一索引，计划见第 8.6 节）」，0068 勘误带上这一处 |
| 4 | 无索引 DSL 一页的 P99 超出或贴近 20ms，验收表的 G8 行没有写明未达标 | 成立 | 不改设计的 G8 口径（需设计负责人决定）；2.3 验收表 G8 行写明该项未达标、其余达标、交 P5 压测确认，2.4 写明 P5 仍超出时的两种决定方向 |
| 5 | `DEPARTMENT_AND_BELOW` 且 `department_ids` 为空的快照使设备集合解析返回 `INTERNAL` | 成立；根因是 T1 `scopeCondition` 的判定顺序（先判 `IncludeSubOrgs`）与 `authz.ScopeFilter.Allows`（先判部门为空）不一致，同一根因也让 `ListDevices` 与导出对没有部门的用户返回 `INTERNAL` | 不在 T6 入口打补丁，改 T1 的 `scopeCondition`：先判部门集合为空（`FALSE`），再判未展开；`scope_test.go` 的展开替身改为与真实展开器一致（空部门集合原样返回）并追加该情形；data 集成测试追加 `IncludeSubOrgs` 且无部门时为空集；模块内 `snapshots()` 追加该快照（设备集合三种目标与两种分组为空集、ID 与名称全部计入剔除，设备身份为 `DEVICE_NOT_FOUND`）。超出文件归属，已登记于本节与 0068 勘误 |
| 6、8 | `string.uuid` 接受大写、`unique` 按原字符串比较：同一设备 ID 的大小写写法使设备在结果中出现两次；大写部门 ID 在设备集合与设备身份中判定不同；令牌摘要使用原字符串 | 成立 | service 层以 `canonicalUUIDs` 解析 `device_ids` 与 `scope.department_ids`，解析后重复返回 `INVALID_ARGUMENT`（`device_ids.device_ids[i]` / `scope.department_ids[i]`）；部门 ID 规范化为小写标准形式；令牌摘要使用规范化后的 ID。service 单测：大写设备 ID 以规范形式传给仓储、令牌摘要与小写写法相同、大小写重复的设备 ID 与部门 ID 被拒、大写部门 ID 下设备身份照常匹配 |
| 7 | 只做了单模块验证，未执行全仓 `make test-integration` 与 `make ci`，没有 biz 覆盖率与变更行覆盖率的数值，状态却是「已完成」 | 成立 | §1.6 补上这两项；在最新 main（`a23c729`）基础上执行，命令、退出码、cover-check 与 cover-diff 的数值见 2.3 |
| 9 | `iot_device_internal_calls_total` 只核对了认证上下文与设备身份；慢查询用例用 `NotContains(... 0)` 判断非 0，序列缺失时也会通过 | 成立 | 新增 `metricValue`（按序列取值，缺失即失败）与按 data 身份计数调用的 `resolveTargets`；`TestResolveDeviceTargetsScopes` 结尾断言 data 的 `allowed` 等于实际调用次数、connector 的 `denied` 为 1；慢查询用例改为断言解析出的值大于 0 |
| 10 | biz 单测未覆盖动态分组的条件引用解析失败、静态分组读取成员失败，以及设备名列表位置不符；§2.3「两个防御分支」的说法不准确 | 成立（评审对第三处的描述有误：`internal_targets.go` 第 275～276 行是 `byNames` 的 `listWindow` 位置错误，`ProductIDs` 失败已由 `repo_errors` 覆盖） | `TestTargetsGroup` 新增 `dependency_errors`（动态分组 `product_key` 解析失败、`ListGroupMembers` 失败，原样返回且不计入语句超时）；`TestTargetsLists` 的 `position_mismatch` 对设备名列表同样遍历非法位置，`repo_errors` 断言不计入超时；2.3 的覆盖率一行改为实际数值 |
| 11 | 静态分组走独立 SQL，但只测了全部与部门范围，未指定与本人范围没有覆盖 | 成立 | `TestTargetRepoGroupMembers` 追加本人范围（只返回本人创建的成员）与未指定范围（空集）；模块内用例让静态与动态分组遍历全部 7 种快照，期望为分组成员与可见设备的交集 |

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/device && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过（基于 main `a23c729`） |
| `go test -race -count=1 ./...`（services/device） | 通过：conf、biz、data、migrations、service、server |
| `go test -tags integration -race -count=1 ./...`（services/device） | 通过：data 23.1s、server 352.7s（含 T1～T5 全部用例与本任务用例） |
| `.cache/tools/bin/golangci-lint run ./...`、`--build-tags integration ./...`（services/device） | 0 issues |
| `GOWORK=off go mod tidy -diff`（services/device） | 无差异 |
| `go generate ./...`（mockgen） | 已有 mock 无差异，新增三个 mock 与生成结果一致 |
| `make docs-lint` | 通过：markdownlint 220 个文件 0 issues，298 个 Mermaid 图校验通过，改动记录与 ADR 命名检查通过 |
| 评审处理后（工作区基于 main `a23c729`）：`go test -race -count=1 ./internal/...`；`go test -tags integration -race -count=1` 运行 data 的 `TestTargetRepo*`、`TestScopeCondition*`、`TestIdentityRepo`、`TestAuthContextRepo` 与 server 的 `TestResolveDevice*`、`TestServeAllRPCsAuthorized`、`TestCountProductDevices`；两种 build tag 的 golangci-lint | 全部通过；golangci-lint 0 issues |
| 全仓 `make test-integration` | 退出码 0：87 个包 `ok`，无 `FAIL`；其中 services/device 的 data 22.5s、server 305.4s |
| 全仓 `make ci`（lint、docs-lint、test、test-scripts、cover-check、cover-diff、secrets） | 退出码 0：各模块 golangci-lint 0 issues、tidy -diff 无差异；markdownlint 220 个文件 0 issues、298 个 Mermaid 图通过；全部单测通过；`check-change-record.sh` 自测 17 项通过；gitleaks no leaks found |
| cover-check | `services/device/internal/biz/` 94.39%（1732/1835，要求 ≥ 70%） |
| cover-diff（相对 main，合并单元与集成覆盖率） | 变更行 96.30%（520/540，要求 ≥ 80%）。逐文件：biz `internal_auth.go` 100%（37/37）、`internal_identity.go` 100%（36/36）、`internal_targets.go` 100%（134/134）；data `internal_auth.go` 91.30%（21/23）、`internal_identity.go` 90.00%（18/20）、`internal_targets.go` 96.08%（98/102）、`metrics_internal.go` 100%（17/17）、`scope.go` 100%（1/1）；service `internal.go` 100%（1/1）、`internal_auth.go` 100%（9/9）、`internal_identity.go` 100%（17/17）、`internal_targets.go` 96.43%（108/112）；server `register_internal.go` 74.19%（23/31）。未覆盖的是读库与扫描行失败的透传（data）、经签名校验的令牌位置无法转换与下一页令牌签发失败（service，单测 `TestPositionFromToken` 覆盖位置转换本身）、装配时密钥与指标构造失败（server）的分支 |

验收逐条：

| T6 验收 | 实现与测试 |
|---|---|
| `ResolveDeviceAuthContext`（第 6.7 节）；点查询使用内部池 | `biz.InternalAuthUsecase`、`data.AuthContextRepo`（`register_internal.go` 绑定 `internalTx` / `internalData`）；`TestInternalAuthResolve`（只读事务、计数、解密失败 `UNAVAILABLE`、错误不含密钥）、`TestAuthContextRepo`、`TestAuthContextRepoInvalidCipher`、`TestResolveDeviceAuthContext`（service 与模块内） |
| G2：重置密钥后返回新密钥与更大的 `credential_revision` | `TestResolveDeviceAuthContext`（模块内）：创建时密钥与 `credential_revision=1`，`ResetDeviceSecret` 后返回响应中的新密钥、`credential_revision=2`、`revision` 增大 |
| 认证上下文与设备身份对不存在、已删除、墓碑产品返回相同原因 | 同上用例：设备名不存在、产品不存在、已删除、墓碑产品四种情形，两个接口都返回 `NOT_FOUND` / `DEVICE_NOT_FOUND`，metadata 都只有 `product_key`、`device_name`；`TestAuthContextRepo`、`TestIdentityRepo`（data 层墓碑、已删除、他租户） |
| 禁用设备返回 `disabled=true` | `TestResolveDeviceAuthContext`（两个接口）、`TestInternalAuthResolve`、`TestInternalIdentityResolve`、`TestAuthContextRepo` |
| `ResolveDeviceTargets` 四种目标、`(created_at, id)` 键集、T2 编译器与 T4 分组；查询池与按租户并发 | `TestTargetsFilterKeyset`、`TestTargetsGroup`、`TestTargetsLists`（biz）；`TestTargetRepoKeyset`、`TestTargetRepoGroupMembers`、`TestTargetRepoLists`（data，逐页续跑不重不漏）；`TestResolveDeviceTargetsScopes`（模块内，四种目标逐页） |
| `page_size=0` 返回 1000 条、1000 不被截断 | `TestResolveDeviceTargetsPageSize`（模块内，2500 台：页大小依次 1000、1000、500，共 2500 台不重复）；service 单测 `TestResolveDeviceTargetsPageSize`（0 与 1000 都取 1001 行） |
| 两个租户持续发出慢查询（北向列表与设备集合解析）时，第三个租户的 `ResolveDeviceTargets` 成功 | `TestResolveDeviceTargetsSlowQueryIsolation`：查询池 4 个连接，两个租户各 15 万台、每类 3 个并发的慢查询；确认两类都出现 `RATE_LIMITED` 后，第三个租户 5 次调用（5s 截止）全部成功；`iot_device_query_rejections_total{op="targets"}` 解析出的值大于 0；另有 `TestResolveDeviceTargetsStatementTimeout`（`TIMEOUT` 与 `iot_device_query_timeouts_total{op="targets"} 1`） |
| G9：设备集合与设备身份的范围快照（快照不能被扩大，`device_ids` / `device_names` 剔除不可见设备） | `TestResolveDeviceTargetsScopes`：五种范围、未指定与没有部门的本部门及下级 × DSL / ID / 名称三种目标，结果等于该快照可见的设备，剔除数正确（含已删除、不存在）；同样 7 种快照 × 静态 / 动态分组，结果等于分组成员与快照可见设备的交集；部门 A 快照下指向部门 B 的 DSL 只返回快照内设备；墓碑产品下未删除的设备照常返回；扩大快照后复用令牌被拒。`TestTargetRepoGroupMembers` 另在 data 层覆盖静态分组在全部、部门、本人与未指定范围下的结果。`TestResolveDeviceIdentityScopes`：五种范围与未指定 × 4 台设备，只有可见的返回身份；他租户、本人范围缺少 `creator` 被拒；同名重建后返回新 `device_id` |
| `ResolveDeviceIdentity`（第 6.12 节） | `biz.InternalIdentityUsecase`、`data.IdentityRepo`（内部池）；`TestInternalIdentityResolve`（14 种情形）、`TestIdentityRepo`、`TestResolveDeviceIdentity`（service） |
| `internal.callers` 的真实计数核对 | `TestResolveDeviceAuthContext`：connector `allowed` 7、pki 与未登记服务调用认证上下文各 `denied` 1、pki 调用设备身份 `allowed` 5，`iot_device_auth_context_lookups_total` found 3 / not_found 4；`TestServeAllRPCsAuthorized` 三个方法进入 `implemented()`，白名单调用方到达业务逻辑、其他服务与用户主体被拒；`TestResolveDeviceTargetsScopes` 结尾解析 `/metrics`：data 调用设备集合的 `allowed` 等于本用例经 data 身份的实际调用次数，connector 的 `denied` 为 1；`TestResolveDeviceIdentityScopes` 中 connector 调用设备身份被拒 |
| G8 内部接口部分；延迟测量记入改动记录 | `TestInternalLatency`（下表）。**未全部达标**：设备集合解析对无索引条件 `tags.k:*` 一页 1000 条的 P99 两次测量为 22.77ms 与 18.6ms，超出或贴近 20ms；其余各项（含有索引条件的设备集合解析）P99 ≤ 4.3ms，达标。G8 约定由 P5 压测确认，本项留给 P5（见 2.4） |
| §8.6 `ResolveDeviceTargets` 的 EXPLAIN | `TestResolveDeviceTargetsExplain`（下表） |

延迟测量（`IOT_DEVICE_LATENCY=1 go test -tags integration -run TestInternalLatency ./server/`，本机 WSL2、testcontainers 的 PostgreSQL 17，租户 10 万台 + 200 台经 API 创建的设备；每项预热 50 次后顺序调用 2000 次，经 gRPC 计时，不对墙钟断言）：

| 方法 | P50 | P99 | 最大 |
|---|---|---|---|
| `CountProductDevices`（200 台） | 1.79ms | 2.18ms | 2.71ms |
| `ResolveDeviceAuthContext`（DEK 已缓存） | 1.78ms | 2.09ms | 2.53ms |
| `ResolveDeviceIdentity` | 1.74ms | 2.09ms | 2.55ms |
| `ResolveDeviceTargets` 首页 1000（`device_name="bulk-*"`） | 3.10ms | 4.22ms | 5.26ms |
| `ResolveDeviceTargets` 首页 1000（`tags.k:*`，无索引） | 15.68ms | 22.77ms | 27.44ms |
| `ResolveDeviceTargets` 200 个设备名 | 2.69ms | 3.45ms | 4.81ms |

第一次测量中 `tags.k:*` 的 P99 为 18.6ms，其余各项与上表相差不超过 0.2ms。

EXPLAIN（`IOT_DEVICE_EXPLAIN=1 go test -tags integration -run TestResolveDeviceTargetsExplain ./internal/data/`，T2 的数据集：大租户 100 万台、另有 500 个租户各 2000 台；每页取 1001 行，应用账号在 RLS 下执行）：

| 查询 | 计划 | 执行耗时 |
|---|---|---|
| DSL 无过滤首页 / 第 N 页 | `idx_device_tenant_id_created_at_id` 键集范围扫描 + LIMIT（只读 1001 行） | 0.62ms / 0.37ms |
| DSL `tags.region="sh"` 首页 / 第 N 页 | 同一索引顺序扫描 + 过滤（过滤掉 9009 行） | 5.47ms / 4.75ms |
| 动态分组（条件 `state=STATE_ONLINE`）首页 | 时间索引并行扫描 + `idx_device_connectivity_tenant_id_state` 仅索引探测（半连接） | 13.64ms |
| 数据范围 ORG_AND_BELOW（50 个部门）首页 / 第 N 页 | 时间索引 + `org_id = ANY` 过滤 | 1.14ms / 1.29ms |
| 静态分组（1 万台）首页 | `uk_device_group_member_tenant_id_group_id_device_id` 仅索引范围扫描（`device_id > 游标`）+ `pk_device`，Gather Merge 按成员顺序 | 18.41ms |
| 静态分组（1 万台）第 N 页 | `idx_device_group_member_tenant_id_device_id` 同序范围扫描 + `group_id` 过滤（过滤掉 6 行）+ `pk_device` | 7.09ms |
| 小静态分组（50 台，均匀分布 / 最早创建） | 唯一索引仅索引扫描 + `pk_device`（50 次探测） | 0.63ms / 0.07ms |
| `device_ids` 1000 个（ORG_AND_BELOW 范围） | `pk_device` 与 `idx_device_tenant_id_org_id` 位图合并 | 8.55ms |
| `device_names` 1000 个 | `uk_device_tenant_id_product_id_name` 的 `= ANY` 索引扫描 | 3.44ms |

每页代价与页号无关，符合第 8.6 节；静态分组第 N 页的索引选择与 `device_ids` 的位图合并已写入第 8.6 节（见 2.2）。

### 2.4 遗留问题与后续事项

- G8 的 P99 < 20ms 未全部达标：在本机 10 万设备的租户上，设备集合解析对 `tags.k:*`（无索引条件、每行 jsonb 判定）一页 1000 条的 P99 为 18.6～22.8ms（两次测量），超出或贴近目标；其余方法与有索引条件的设备集合解析 P99 ≤ 4.3ms。本任务不改 G8 的口径（那需要设计负责人决定），按 G8 约定交 P5 压测确认；若 P5 仍超出，由设计负责人决定是把设备集合解析的 20ms 口径限定在有索引的条件（第 8.6 节列出的计划），还是为常用标签条件建索引（D-N-27）。
- `ResolveDeviceTargets` 的调用方（command、data、ota）在 P2 起接入；`pkg/deviceclient`、吊销水位与连接时的证书指纹核对按附录 A D-N-1、D-N-23 交付；轮换核实接口见 D-N-24。
- T8：`iot_device_auth_context_lookups_total` 的看板与 `IotDeviceAuthContextBurst` 告警规则、`docs/standards/observability.md` 登记。
