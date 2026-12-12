# 0064 device：设备、凭证、DSL 列表与计数接口（device T2）

| 项目 | 内容 |
|---|---|
| 编号 | 0064 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §5.2～5.5、§6.1～6.4、§8.2、§8.6、§9、§10、§12、§13、§15、§17、§19（T2）、§20 Q8；[0063](0063-device-skeleton-schema-shared.md)（T1）；前置 [0059](0059-pkg-listing-aip-helpers.md)、[0060](0060-protocol-dsl-identity-tag.md)；ADR-0033、ADR-0035、ADR-0036；product 蓝本 [0050](0050-product-category-and-product.md)、[0053](0053-product-internal-service-productclient.md) |

## 一、计划

### 1.1 背景与目标

device 设计拆分的 T2：在 T1 的骨架上实现 `DeviceService` 全部 11 个方法（注册、批量创建、详情与 PATCH、启停、软删除、重置与查看密钥），设备检索 DSL 的字段白名单与 SQL 编译（列表、计数，以及 T4～T6 复用的编译器），以及 product 删除产品前调用的 `InternalService.CountProductDevices`（P-N-1 的 device 部分）。完成后设备主线（G1、G2、G3 的非墓碑部分、G5 的列表部分、G9 的设备与批量查看部分）在模块内可用；product 的计数切换在 T8。

### 1.2 范围

- 做（第 19 节 T2 行）：
  - biz：`device.go`（领域模型）、`device_ports.go`（仓储与端口，mockgen）、`device_usecase.go`（创建、批量创建、读取、更新、启停、删除）、`device_secret.go`（重置、查看、批量查看）、`device_filter.go`（DSL 字段白名单 `dsl.Schema`、`group` 三条规则、引用解析）、`device_list.go`（DSL 列表与截断计数）、`device_rules.go`（身份、标签、位置与部门规则）、`internal_count.go` 与 `internal_count_ports.go`；`mock/mock_device.go`、`mock/mock_internal_count.go`。
  - data：`device.go`（设备仓储：加锁读取、多行 `INSERT … ON CONFLICT DO NOTHING`、更新、密钥、按第 6.1 节加锁顺序的软删除）、`device_query.go`（查询池上的列表、键集分页与截断计数）、`dslsql.go`（DSL → SQL 编译、`product_key` 与 `group` 的引用解析）、`secret.go`（`deviceSecret` 生成与信封加密）、`usage.go`（设备数配额）、`product_state.go`（墓碑行 `FOR SHARE`、`product_key` 解析）、`metrics_device.go`、`internal_count.go`；按需新增 `migrations/2026120702*`（`idx_device_tags` 的形式由 Q8 的 EXPLAIN 决定）。
  - service：`device.go`（`DeviceService`）、`convert_device.go`（proto 转换、审计值编码）、`device_filter.go`（DSL 错误到 `field.filter` 的映射）、`internal.go`（结构体、构造函数、内嵌 Unimplemented 与计数方法）。
  - server：`register_device.go`、`register_internal.go` 替换桩；`server_integration_test.go` 的 `implemented()` 追加本任务的 12 个方法；新增 `register_device_integration_test.go`、`register_internal_integration_test.go`。
  - 测试：biz 单测（gomock、`clock.NewFake`）、service 单测、`dslsql` golden 与 fuzz、data 集成测试（仓储、编译器在真实库上的结果与空值语义、并发同名、墓碑串行化、用量）、模块内装配集成测试（越权矩阵、五种数据范围、BOLA 不变量、慢查询隔离、`CountProductDevices`）、EXPLAIN（100 万设备，`IOT_DEVICE_EXPLAIN=1` 开启）与 `access_revoked` 发布延迟测量（`IOT_DEVICE_LATENCY=1` 开启）。
- 不做：分组服务与成员维护（T4，T2 只提供 `group` 字段的读取与编译）；产品墓碑写入、`device-status`（T3）；导入导出（T5，复用 T2 的建设备仓储与编译器）；认证上下文、设备集合与设备身份（T6）；apigw 与 iam 登记（T7）；product 的 `DeviceCounter` 切换、部署与 e2e（T8）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph service
    DS["DeviceService"] --> F["device_filter：dsl.Error → field.filter"]
    IS["InternalService.CountProductDevices"]
  end
  subgraph biz
    UC["DeviceUsecase：规则、配额、事件、审计"]
    SEC["密钥：限额 → 事务外加解密 → 审计提交后返回"]
    LST["列表：范围展开 → 按租户并发 → 快照事务"]
    FLT["device_filter：Schema + group 三条规则"]
  end
  subgraph data
    REPO["DeviceRepo（业务池）"]
    QRY["DeviceQueryRepo（查询池，3s）"]
    DSL["dslsql：AST → 固定片段 + 绑定参数"]
    CNT["CountRepo（内部池）"]
  end
  DS --> UC & SEC & LST
  LST --> FLT --> QRY --> DSL
  IS --> CNT
  UC --> REPO
```

- **写事务的加锁顺序**（第 6.1 节）：建设备为产品状态行 `INSERT … ON CONFLICT DO NOTHING` + `FOR SHARE`（见墓碑返回 `DEVICE_PRODUCT_NOT_FOUND`）→ 多行 `INSERT … ON CONFLICT (tenant_id, product_id, name) WHERE deleted_at IS NULL DO NOTHING RETURNING id` → 事件与审计 → 用量行条件更新；删除为设备行 `FOR UPDATE` → 所在静态分组按 id 排序 `FOR UPDATE` → 删除成员行并扣减 `member_count` → 删除连接状态行 → 软删除并清空密文 → 用量行。
- **数据范围**：调用前经 `ScopeResolver` 展开；按 ID 访问用 `biz.Visible`，不可见一律 `DEVICE_NOT_FOUND`；创建与改部门按 `CheckDepartment` 判定，部门存在性经展开接口确认；列表的范围条件与 DSL 条件以 `AND` 连接。
- **DSL**：biz 以 `dsl.Schema` 登记第 5.5.2 节字段（资源名用 `Collection`，`product_key`、`device_name` 用 `Validate`），`Parse` 后用 `Walk` 判定 `too_many_groups`、`group_not_found`、`group_in_group_filter`，并解析引用（分组类型与动态条件、`product_key` 对应的产品 ID）；data 的编译器对四种节点做穷尽的类型分支，只输出固定片段，所有取值（含标签键）为绑定参数；`state` 按第 5.3 节编译为 `EXISTS` 半连接。
- **列表**：默认 `create_time desc, id` 键集分页（令牌绑定租户、规范化条件与排序），`skip` 为键集之后的偏移；`total_size` 以子查询 `LIMIT 100001` 计数；查询池事务内语句超时 3s，超时映射为 `TIMEOUT` 并计数；按租户的并发经 `QueryLimiter`。
- **密钥**：重置与查看在任何解密与写入之前按设备数扣减密钥限额；查看拒绝代租户主体与非用户主体，先解密、再提交审计、最后返回明文。
- **计数接口**：内部池点查询，`uk_device_tenant_id_product_id_name` 仅索引扫描；产品不存在返回 0。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | `services/device`：DeviceService 全部方法、InternalService.CountProductDevices |
| API / proto | 无（使用 0057 冻结的 proto） |
| 数据库 / 迁移 | 视 Q8 的 EXPLAIN 结果在 `2026120702xxxx` 段新增 `idx_device_tags` 的替换迁移 |
| 事件契约 | 无变化：发布 0057 登记的 `device.changed`、`device.access_revoked`、`device.deleted` 与 `audit.device.device.*` |
| 配置 / 部署 | 无（配置项由 T1 交付） |

### 1.5 风险与回滚

- 编译器的 SQL 注入面：只拼接固定片段，fuzz 断言片段白名单与占位符个数；golden 固定每个字段与运算符的输出。
- 删除与成员、状态事务的死锁：严格按第 6.1 节顺序取锁，集成测试覆盖删除后 `member_count` 与连接状态行。
- 回滚：服务尚未部署，回滚提交即可；新增迁移只建索引、可前滚替换。

### 1.6 验证方式

- `services/device`：`go build ./...`、`go vet ./...`（含 `-tags integration`）；`go test -race ./...`；`go test -race -tags integration ./...`；golangci-lint（两种 build tag）0 问题；`GOWORK=off go mod tidy -diff` 无差异；`go generate ./...` 后 mock 无差异。
- `make docs-lint`。
- EXPLAIN（100 万设备）与 `access_revoked` 发布延迟按开关运行，结果记入 2.3。
- 门禁（第 19 节「并行约束」、AGENTS.md §2.4）：提交前在最新 main 上执行 `make test-integration`、`make ci`（含 `cover-check` 与合并集成覆盖率的 `cover-diff`）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/device/internal/biz/device.go` | 设备领域模型（`Device`、`DeviceSettings`、`Location`、`Connectivity`、`SealedSecret`、审计值 `DeviceSecretAudit` / `DevicePatchAudit`）、资源名与可更新字段 |
| 新增 | `services/device/internal/biz/device_ports.go` | `DeviceRepo`、`ProductStateRepo`、`UsageRepo`、`DeviceSecrets`、`DeviceQueryRepo`、`FilterRefRepo`、`DeviceMetrics` 与 `LockMode`、`DeviceQuery`、`DeviceCursor`（mockgen 指令） |
| 新增 | `services/device/internal/biz/device_usecase.go` | 创建、批量创建（原子、同产品同部门、请求内重名、按租户限流）、读取、PATCH（掩码合并、无变化幂等、审计只含变化字段与标签键）、启停（无操作）、删除（`deleteLocked` 供 T3 复用）；产品目录、节点类型、部门规则与存在性确认；`createLocked` 供 T5 复用 |
| 新增 | `services/device/internal/biz/device_secret.go` | 重置（密钥限额 1 台、事务外加密、两种事件与 `secret_reset` 审计）、查看与批量查看（拒绝非用户与代租户主体、限流与按台数限额、只读读取→事务外解密→审计提交后返回） |
| 新增 | `services/device/internal/biz/device_filter.go` | 设备字段白名单 `dsl.Schema`（`Collection`、`Validate`）、`ParseDeviceFilter`（`too_many_groups`）、`ParseGroupFilter`（`group_in_group_filter`，供 T4）、`ResolveDeviceFilter`（`group_not_found`、内联后比较数、`product_key` 解析）与 `DeviceFilter` |
| 新增 | `services/device/internal/biz/device_list.go` | DSL 列表：范围展开→按租户并发→查询池快照事务内解析引用、读一页与截断计数；超时映射 `TIMEOUT` 并计数；DSL 拒绝计数 |
| 新增 | `services/device/internal/biz/device_rules.go` | 设备名、标签（含 `reserved_key`）、位置规则与错误 metadata；标签差异、可见性判定辅助 |
| 新增 | `services/device/internal/biz/internal_count.go`、`internal_count_ports.go` | `CountProductDevices` 用例（内部池只读事务）与端口（mockgen 指令） |
| 新增 | `services/device/internal/biz/mock/mock_device.go`、`mock_internal_count.go` | mockgen 生成 |
| 新增 | `services/device/internal/biz/device_{helpers,usecase,update,secret,filter}_test.go`、`internal_count_test.go` | biz 单测（gomock、`clock.NewFake`、表驱动） |
| 新增 | `services/device/internal/data/device.go` | 设备仓储：读取（左连接连接状态，`FOR UPDATE OF d`）、多行 `INSERT … ON CONFLICT … DO NOTHING RETURNING id`、更新、启停、重置密钥、读取密文、按第 6.1 节顺序的软删除（锁分组→删成员并扣减 `member_count`→删连接状态→清密文） |
| 新增 | `services/device/internal/data/device_query.go` | 范围查询：租户 + 未删除 + 数据范围 + DSL 条件、键集与偏移、截断计数；describe-exec 原生执行 |
| 新增 | `services/device/internal/data/dslsql.go` | DSL → SQL 编译器（固定片段、绑定参数、`state` 半连接、二值语义、`device_name` 前缀的 LEAKPROOF 范围）、`rebind`、`FilterRefRepo`（产品状态行与分组） |
| 新增 | `services/device/internal/data/{secret,usage,product_state,metrics_device,internal_count}.go` | `deviceSecret` 生成与信封加密；设备数配额；墓碑行 `FOR SHARE`；T2 指标（可重复注册）；产品设备计数 |
| 新增 | `services/device/internal/data/dslsql_test.go`、`device_test.go` | 编译器 golden（每个字段 × 运算符，`state` 10 条）与 fuzz；模型转换、SQL 组装、指标、密钥加解密单测 |
| 新增 | `services/device/internal/data/device_integration_test.go`、`device_explain_integration_test.go`、`device_export_integration_test.go` | data 集成测试（仓储、删除清理、同名并发、墓碑串行化、配额、DSL 语义、分页与计数、查询池超时、计数接口）；100 万设备的 EXPLAIN（`IOT_DEVICE_EXPLAIN=1`）；向 `data_test` 暴露 EXPLAIN 辅助 |
| 新增 | `services/device/internal/service/device.go`、`convert_device.go`、`device_filter.go`、`internal.go` | `DeviceService`（键集令牌绑定规范化条件与排序）、proto 转换与审计值编码、DSL 错误映射（`field.filter = "<rule> at <pos>"`）、`InternalService`（内嵌 Unimplemented 与计数方法） |
| 新增 | `services/device/internal/service/{device,convert_device,internal}_test.go` | service 单测 |
| 修改 | `services/device/server/register_device.go`、`register_internal.go` | 替换桩：装配设备服务（业务池、查询池、按租户并发、限流、指标）与内部计数（内部池） |
| 新增 | `services/device/server/register_device_integration_test.go`、`register_internal_integration_test.go` | 模块内装配集成测试（见 2.3）与 `access_revoked` 延迟测量（`IOT_DEVICE_LATENCY=1`） |
| 修改 | `services/device/server/server_integration_test.go` | 只在 `implemented()` 追加本任务的 12 个方法 |
| 修改 | `services/device/go.mod` | 非测试代码开始引用 `protocol`（`dsl`、`identity`、`tag`）、测试引用 `protovalidate`，`GOWORK=off go mod tidy` 后由 indirect 变为直接依赖；没有新增第三方依赖（并行约束允许的连带修改） |
| 修改 | `docs/design/device.md` | 第 5.4、5.5.2、5.5.5、8.2、8.6、13、15、17、19（T2、T3 行）节与第 20 节 Q8 按实现修正，附录 A 新增 D-N-27，第 19 节末尾追加 0064 勘误（见 2.2） |
| 新增 | `docs/0064-device-devices-secrets-dsl-count.md` | 本记录 |

### 2.2 与计划及设计的偏差

以下各项已在设计中按实现修正，并在第 19 节末尾登记勘误（「确认登记见改动记录 0064 §2.2」）：

- **RLS 下的索引条件（PG-32 偏差、Q8）**：设备表 `FORCE ROW LEVEL SECURITY`，应用账号查询中 RLS 策略是安全屏障，只有 LEAKPROOF 的运算符能作为索引条件。EXPLAIN 发现 `LIKE`（`textlike`）、`@>`（`jsonb_contains`）、`?`（`jsonb_exists`）都不是 LEAKPROOF：`device_name="dev-00012*"` 在 100 万设备上走时间索引 + 过滤（106ms），`tags` 条件不能走 GIN。处理：`device_name` 的前缀改为 `text_pattern_ops` 的 `~>=~` / `~<~` 范围（`text_pattern_ge` / `text_pattern_lt` 是 LEAKPROOF，字符集为 ASCII 时范围恰为以前缀开头的名称），之后走 `idx_device_tenant_id_name`（0.22ms）；`display_name` 没有索引，保留 `LIKE`；`tags` 保留单列 GIN `(tags)`（不新增迁移、不引入 btree_gin），在测试库把两个函数标为 LEAKPROOF 后两种 GIN 形式都走位图扫描且耗时同级，能否用到取决于平台决定，登记为附录 A D-N-27。第 5.5.2 节表与表后说明、第 8.2、8.6 节与 Q8 已修正。
- **`department =` 与 `activate_time` 的编译**：原表写 `d.org_id = $v`、`d.activate_time <op> $v`，对空值得到 NULL，`NOT` 之后不满足第 5.5.3 节的二值语义；实现补 `IS NOT NULL`（`(d.org_id IS NOT NULL AND d.org_id = $v)`），表中同步。
- **标签错误的 metadata**：第 5.4 节写 `field.tags`、`rule=…`；实现为 `field.<消息>.tags`（单键规则为 `field.<消息>.tags.<键>`）= rule，与 protovalidate 的字段路径一致、只含固定路径与规则（导入失败明细的 `tags.region: reserved_key` 形式同源）。
- **指标接缝**：`iot_device_devices_deleted_total`（含 `cause=product_deleted`）与 `iot_device_devices_created_total`（含 `source=import`）由 T3、T5 共同计数；放在 T2 的 `metrics_device.go` 并预置全部标签，`NewDeviceMetrics` 遇到已注册的同名指标直接复用（prometheus `AlreadyRegisteredError`），T3、T5 在各自的 register 钩子中再次调用即可，不需要修改 T1 的 `wireCtx`。第 15 节已写明。
- **慢查询隔离验收中的状态事件**：T2 时还没有 `device-status`（T3），`TestSlowQueryIsolation` 验收列表与计数成功、建设备与启停不超时；「状态事件处理不超时」移到 T3 的验收（T3 在自己的集成测试中按同样方式构造慢查询）。第 13、17 节与第 19 节 T2、T3 行已修改。
- **`product_key + device_name` 的计划**：第 8.6 节预期 `uk_device_tenant_id_product_id_name`；规划器选了 `idx_device_tenant_id_name`（名称等值 + 产品过滤，同样只取 1 行，0.09～0.5ms），表中改为「两者由规划器按代价选择」。
- **静态分组的计划**：第 8.6 节原写「`uk_device_group_member_…` 范围扫描 + 设备主键」（成员索引驱动）。EXPLAIN 中 1 万台的分组（占租户 1%）走时间索引 + `idx_device_group_member_tenant_id_device_id` 逐行探测（LIMIT 下扫描 2001 台，1.4ms）；补测的两个 50 台小分组（成员均匀分布 / 全是最早创建的设备）都走成员索引驱动 + top-N 排序（10.7 / 0.17ms，前者为冷缓存读取），带分组条件的计数（1 万台 / 50 台）也是成员索引驱动（31 / 0.19ms）。规划器按选择度在两种计划间选择，小分组不会扫描整个租户，不需要按 Q15 登记慢查询；表中该行改为「成员索引驱动或按时间索引逐行探测，由规划器按选择度决定」，计数为成员索引驱动。
- **原生执行列表与计数（describe-exec）**：编译出的 SQL 含 jsonb 运算符 `?`，GORM 会把 `?` 当作占位符；列表与计数改为在事务连接上以 pgx 的 describe-exec 模式执行（`?` 由 `rebind` 改写为 `$n`，`??` 为 jsonb 的 `?`），未命名语句每次按实际取值规划，避免缓存语句的通用计划使范围比较失效；行由 `gorm.ScanRows` 扫描。点查询与写入仍用 GORM。第 5.5.2 节表后的说明已写明。
- **语句超时的判定**：第 5.5.5 节写明只有 SQLSTATE 57014 计为语句超时；实现另要求请求自身的 ctx 未结束（`biz.StatementTimedOut`）：请求截止或取消（包括在查询池排队时到期，以及 pgx 因 ctx 截止发出取消请求后服务端返回的 57014）原样返回 `DEADLINE_EXCEEDED` / `CANCELLED`，不计入 `iot_device_query_timeouts_total`、不提示缩小条件。第 5.5.5 节已补这一句；T5、T6 的导出与设备集合解析复用同一判定。

设计未定义、由本任务决定的点（不改变设计语义，未登记勘误）：

- **键集分页**：令牌的 `Keyset` 为上一页最后一行的 `[created_at（RFC 3339 纳秒）, id]`，`skip` 是游标之后的偏移，`FilterHash` 由集合名、租户、规范化条件与规范化排序（`create_time asc|desc`）组成；同义写法的令牌通用，条件或排序变化后返回 `INVALID_ARGUMENT`。
- **部门存在性**：复用 `ScopeResolver`（iam 部门展开）展开 `{org}`，结果不含该部门即不存在（iam 忽略不存在的部门）；部门在掩码中即校验（含取值未变），不读当前值。
- **查看密钥的主体判定**：除鉴权层的 `principal_types` 外，biz 再判定主体为用户且 `HomeTenantID` 为空，否则 `PERMISSION_DENIED`（metadata `check=reveal_secret`）。
- **错误取值**：设备字段规则（`device_name`、`tags`、`location`、批量的 `requests` 等）的 metadata 取值为规则名（`required`、`invalid_device_name`、`reserved_key`、`out_of_range`、`invalid_coordinate_system`、`mixed_product_or_department`、`duplicate_device_name`、`must_be_empty`），不回显输入；`update_mask`、`order_by` 与内部接口的 `tenant_id` / `product_id` 参数错误沿用 product、iam 的说明式取值（`update_mask` 的说明含请求中不支持的路径）；DSL 错误的消息取 `dsl.Error.Message`，`too_long` / `too_deep` 附「上限同时约束规范形式」。
- **用量扣减的一致性**：`RemoveDevices` 在用量行缺失或扣减后低于 0 时返回 `INTERNAL`（同 product），不静默归零。
- **`deviceRow` 的嵌入字段**：GORM 跳过未导出的匿名字段，读取设备的行结构用具名嵌入字段 `Device deviceModel` 承载设备列（模型本身未改）。
- **基线**：评审处理前把分支快进到 main 的 03db777（T7），`docs/design/device.md` 第 19 节末尾的 0069 勘误与本任务的 0064 勘误并列保留，其余 T7 改动不涉及 device 模块。

评审处理（逐条核实，均成立并已修复）：

| # | 发现 | 处理 |
|---|---|---|
| 1 | 静态分组的计划与第 8.6 节不符，未记偏差与勘误；没有测小分组与带分组的计数 | EXPLAIN 数据集补两个 50 台的小静态分组（均匀分布 / 最早创建）与两条带分组的计数；小分组与计数为成员索引驱动，大分组为时间索引逐行探测。第 8.6 节该行改为「由规划器按选择度决定」，2.2 补偏差，0064 勘误补一句；小分组不扫描整个租户，不登记 Q15 |
| 2 | 建设备、批量创建、重置的 Seal 失败返回 `INTERNAL`，与第 13 节「KMS 不可用 `UNAVAILABLE`」及查看路径不一致 | `create`、`ResetSecret` 把 Seal 错误包为 `ErrUnavailable.WithCause(err)`；单测 `TestCreateDeviceTransactionFailures/seal_failure`、`TestResetDeviceSecretFailures/seal_failure` 断言 `UNAVAILABLE` 且没有事务 |
| 3 | 缺少「配额边界并发不超额」的用例 | 新增 `TestUsageDevicesConcurrent`（新租户 8 个事务同时各加 2 台、上限 5：恰好 2 个成功，其余 `QUOTA_EXCEEDED`，计数 4，同时覆盖用量行的并发建行） |
| 4 | `device_query.go`、`dslsql.go` 的注释仍写 LIKE 前缀与 GIN | 改为当前行为：describe-exec 使范围比较、半连接与分组子查询按实际取值规划；tags 的 `@>` / `?` 在 D-N-27 落地前是租户内过滤 |
| 5 | 2.2 中 describe-exec 列为「未登记勘误」与设计矛盾；「错误取值」写得过宽 | describe-exec 移到已登记勘误的列表；「错误取值」改为只描述设备字段规则取规则名，`update_mask`、`order_by` 与内部接口参数沿用说明式取值 |
| 6 | List 把所有 `TIMEOUT` 都计为语句超时，请求截止或排队到期也被计数并提示缩小条件 | 新增 `biz.StatementTimedOut(ctx, err)`：只有 metadata `sqlstate=57014` 且请求 ctx 未结束才计数并改写为 `ErrTimeout`，其余原样返回；单测 `TestListDevices/request_deadline_not_counted` 覆盖排队到期（`errorx.From(context.DeadlineExceeded)`）、ctx 截止后的 57014、取消与 55P03；第 5.5.5 节补一句并记勘误 |
| 7、11 | `keyVersion` 超出 int32 时截断写库 | `keyVersion` 返回 `(*int32, error)`，超出范围返回错误，`InsertDevices`、`UpdateSecret` 向上返回使事务失败；`TestKeyVersion` 改为断言 `MaxInt32` 可写、`MaxInt32+1` 与 `MaxUint32` 报错 |
| 8 | 慢查询与延迟测量的后台 goroutine 在断言失败时不退出；被限流后忙循环 | 新增测试辅助 `background`（启动即登记 `t.Cleanup(Stop)`，`sync.Once` 关闭停止信号并等待退出）；被限流后按 `retry_after_ms` 退避（5～100ms，停止时立即返回） |
| 9 | 没有经真实库核对配额失败时同事务写入的回滚与 `device_count` 的增减 | 新增 `TestDeviceQuota`（`quota.devices_per_tenant=3`）：单台 +1、批量 +2；超额的单台与批量返回 `QUOTA_EXCEEDED`（metadata `quota`），设备行数、outbox 与用量都不变；删除 -1 后可以再建 |
| 10 | BOLA 快照不含 `org_id`、`created_by`、`tags`，越权更新只改 `display_name` | `deviceRow` 增加三列；越权更新同时发送调用方范围内的部门与标签（`update_mask` 含 `department`、`tags`）。未指定范围的主体没有可用部门（指定任何部门都在读取设备之前以 `DEVICE_DEPARTMENT_INVALID` 拒绝，不泄露设备是否存在），该行只改昵称与标签 |
| 12 | 墓碑串行化用例吞掉 `InTx` 错误；并发同名用例在子 goroutine 中调用 `require` | 子 goroutine 回传 `{tomb, err}` 并在主 goroutine 断言；新增不断言的 `tryInsert`，并发用例收集错误后在主 goroutine 断言 |
| 13 | 部分失败路径没有测试，`product_state.go` 覆盖率 60.87% | 新增 `TestResetDeviceSecretFailures/{seal_failure,publish_failure}`、`TestRevealDeviceSecretRejected/batch_rate_limited`（不读取、不解密、不扣密钥限额）；`TestShareProductSerializesWithTombstone` 补 productKey 被他产品占用返回 `INTERNAL` 且不建行 |
| 14 | `device_query.go` 注释同 4；1.3 写 `RETURNING id, name` | 注释同 4；1.3 改为 `RETURNING id` |
| 15 | 记录仍为「进行中」，缺少最新 main 上的 `make test-integration` 与 `make ci` | 快进到 03db777 后执行，结果见 2.3，状态改为「已完成」 |

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/device && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `go test -race -count=1 ./...`（services/device） | 通过：conf、biz、data、migrations、service、server |
| `go test -race -tags integration -count=1 ./...`（services/device） | 通过：data 包 11s（含 T1 的迁移、RLS 测试与本任务的 `TestDeviceRepoLifecycle`、`TestSoftDeleteDeviceCleansUp`、`TestInsertDevicesNameConflict`、`TestShareProductSerializesWithTombstone`、`TestUsageDevices`、`TestUsageDevicesConcurrent`、`TestDeviceFilterSemantics`、`TestDeviceListPagingAndCount`、`TestQueryPoolStatementTimeout`、`TestCountProductDevices`）；server 包约 100s（含 T1 的鉴权矩阵与本任务的 `TestDeviceServiceFlow`、`TestDeviceCreateRules`、`TestDeviceQuota`、`TestDeviceSecretPrincipals`、`TestDeviceListDSL`、`TestDeviceDataScopeMatrix`、`TestSlowQueryIsolation`、`TestListStatementTimeout`、`TestCountProductDevices`） |
| `make test-integration`（全仓，分支快进到 main 03db777 后） | 通过（退出码 0）：api、apps/iotctl、pkg、protocol、sdk/device-go、services/apigw、services/device、services/iam、services/product、test 共 10 个模块，87 个包 ok；device 的 data 11.3s、server 99.6s；提交前复跑结果相同（data 11.2s、server 100.0s） |
| `make ci`（同上基线，含 lint、docs-lint、test、test-scripts、cover-check、cover-diff、secrets） | 通过（退出码 0）：golangci-lint 全部模块 0 issues，buf lint、reason 唯一性、archcheck、actionlint、`tidy -diff` 通过；markdownlint 0 issues，294 个 Mermaid 图校验通过；单测 `-race -shuffle` 全部 ok；脚本测试 17 项通过；gitleaks no leaks found；提交前复跑结果相同 |
| `.cache/tools/bin/golangci-lint run ./...`、`--build-tags integration ./...` | 0 issues |
| `GOWORK=off go mod tidy -diff` | 无差异（tidy 后） |
| `go generate ./...`（mockgen） | `mock_ports.go` 无差异，新增两个 mock 与提交内容一致 |
| `go test -fuzz FuzzCompileFilter -fuzztime 60s ./internal/data/` | 通过，无失败输入 |
| 变更行覆盖率（`make ci` 的 `cover-diff`，基线 main，合并单测与上一行 `make test-integration` 的覆盖率，未跟踪的新文件计为整文件新增） | 86.78%（1503/1732，要求 ≥ 80%）；最低为 `biz/device.go`、`data/product_state.go` 73.91%（未覆盖的是数据库错误分支与 `Clone` 的可空字段） |
| `cover-check`（单测） | `services/device/internal/biz/` 93.29%（要求 ≥ 70%） |

**EXPLAIN**（`IOT_DEVICE_EXPLAIN=1 go test -tags integration -run TestDeviceQueryExplain ./internal/data/`；数据集：大租户 100 万设备，20 个产品、500 个部门、一半带标签、10% 在线、20% 离线、30% 激活、2% 禁用、1 万成员的静态分组与两个 50 台的小静态分组（成员均匀分布 / 全是最早创建的设备）、1000 台属于同一创建者、200 台带稀有标签；另 500 个租户各 2000 台；写入与 ANALYZE 25s；以应用账号在 RLS 下执行，页大小 20；时间为评审处理后在 03db777 上的一次运行）：

| 查询 | 计划要点 | 执行时间 |
|---|---|---|
| 列表无过滤首页 / 第 N 页 | `idx_device_tenant_id_created_at_id` 反向扫描 + LIMIT（第 N 页 `ROW(created_at, id) < (…)` 为索引条件）；连接状态以唯一键逐行探测 | 0.13 / 0.10ms |
| `product_key + device_name` | `idx_device_tenant_id_name` 等值 + `product_id` 过滤 | 0.09ms |
| `device_name` 精确 / 前缀 | `idx_device_tenant_id_name` 等值 / `~>=~`、`~<~` 范围 + top-N 排序（改动前 `LIKE` 为时间索引 + 过滤 106ms） | 0.03 / 0.20ms |
| `tags.region="sh"` / `tags.region:*` | 时间索引 + `@>` / `?` 过滤（非 LEAKPROOF，不走 GIN） | 0.15 / 0.07ms |
| 稀有标签 `tags.rare="x"` / `:*` / 计数 | 同上，扫描整个租户（列表过滤掉 99980 行） | 37 / 12.6 / 131ms |
| 小租户 `tags.region="sh"` | 租户索引 + 过滤 + 排序 | 1.2ms |
| `state=STATE_ONLINE` / `STATE_OFFLINE` | 时间索引 + `idx_device_connectivity_tenant_id_state` 仅索引探测（半连接）/ 唯一键反半连接 | 0.33 / 0.12ms |
| 静态分组（1 万台） | 时间索引 + `idx_device_group_member_tenant_id_device_id` 逐行探测（LIMIT 下扫描 2001 台） | 1.4ms |
| 小静态分组（50 台，均匀分布 / 最早创建） | 成员索引驱动：`uk_device_group_member_tenant_id_group_id_device_id` 仅索引扫描 + 设备主键 + top-N 排序 | 10.7（冷缓存读取 178 页）/ 0.17ms |
| `ORG_AND_BELOW`（50 个部门）/ `SELF` | 时间索引 + `org_id = ANY` / `created_by` 过滤（SELF 过滤掉 20973 行） | 0.09 / 4.6ms |
| `STATE_INACTIVE` / `STATE_DISABLED` | 时间索引 + 过滤 | 0.05 / 0.11ms |
| 计数无过滤 / `STATE_ONLINE` / `tags.region="sh"` | 仅索引扫描 `LIMIT 100001` / 并行哈希半连接 / 并行顺序扫描 | 16 / 88 / 130ms |
| 计数静态分组（1 万台 / 50 台） | 成员索引驱动（1 万台为并行仅索引扫描）+ 设备主键 | 31 / 0.19ms |
| `CountProductDevices`（5 万台的产品） | `uk_device_tenant_id_product_id_name` 仅索引扫描（Heap Fetches 355） | 16ms |
| Q8：标为 LEAKPROOF + 单列 GIN（稀有标签列表 / `:*` / 计数） | `idx_device_tags` 位图扫描 + 租户过滤 | 1.8 / 0.56 / 0.14ms |
| Q8：标为 LEAKPROOF + 多列 GIN `(tenant_id, tags)`（同上） | `idx_device_tenant_id_tags` 位图扫描 | 0.84 / 0.52 / 0.15ms |

**慢查询隔离**（`TestSlowQueryIsolation`，查询池 4 个连接、每租户 2 个名额）：两个租户各 15 万台、各 3 个并发持续发出 `display_name="zz*" AND NOT tags.k:*` 的列表与计数（被限流后按 `retry_after_ms` 退避），一次运行中成功 28 次、`RATE_LIMITED` 8 次；第三个租户 5 轮列表与计数、建设备、禁用与启用在 5s 截止时间内全部成功。

**`access_revoked` 发布延迟**（`IOT_DEVICE_LATENCY=1 … -run TestRevocationLatencyUnderBatchCreate ./server/`，单副本、默认 `ratelimit.batch`）：一个租户 4 个并发批量创建（每批 500 台，被限流后按 `retry_after_ms` 退避），约 12s 内成功 36000 台、被限流 192 次（outbox 约 6000 条/秒），结束时普通记录积压 1000 条；另一租户每 300ms 禁用一台设备，40 个样本 P50 67ms、P99 409ms、最大 409ms（第 13 节目标 P99 < 5s）。

验收逐条：

| T2 验收 | 实现与测试 |
|---|---|
| G1：协议 §2.1 字符集与长度边界 | `TestValidateDeviceName`（3/4/64/65 字符、`_@:-`、`.`、空格、非 ASCII）；proto 正则 + 表 CHECK |
| G1：并发创建同名只有一个成功 | `TestInsertDevicesNameConflict`（仓储 8 并发）、`TestDeviceCreateRules`（经 gRPC 6 并发，其余 `DEVICE_NAME_DUPLICATED`） |
| G1：批量中任一项失败则全部不创建 | `TestCreateDeviceTransactionFailures/name_duplicated`（第一个冲突的名字）、`TestDeviceCreateRules`（outbox 不变）、`TestBatchCreateDevices`（同产品同部门、请求内重名、限流先于写入） |
| G1：五种节点类型 | `TestCreateDeviceNodeTypes`（直连、网关、子设备）、`TestCreateDeviceRejected`（边缘、视频 → `DEVICE_NODE_TYPE_UNSUPPORTED` + `node_type`）、`TestDeviceCreateRules`（经 gRPC） |
| G1：产品不存在、他租户、墓碑 | `TestCreateDeviceRejected`、`TestCreateDeviceTransactionFailures/tombstoned_product`、`TestDeviceCreateRules`（他租户产品、墓碑行）、`TestShareProductSerializesWithTombstone`（`FOR SHARE` 等待墓碑事务后看到墓碑） |
| G2：库中只有密文；`Device` 响应不含密钥 | `TestDeviceServiceFlow`（密文不含明文、`Device` 描述符没有 secret 字段）、`TestSoftDeleteDeviceCleansUp`、`TestDeviceSecrets`（AAD 绑定设备 ID） |
| G2：审计写入失败不返回明文；应用主体查看被拒 | `TestRevealDeviceSecretRejected`（审计失败、解密失败无审计、应用与代租户、批量中一台不可见无审计）、`TestDeviceSecretPrincipals`（经 gRPC：应用被鉴权拒绝、代租户查看与批量查看被拒、无审计） |
| G2：重置递增凭证版本并发布两种事件 | `TestResetDeviceSecret`、`TestDeviceServiceFlow`（`credential_revision` 2、outbox `changed` + `access_revoked` + `secret_reset`、查看得到新值）；认证上下文的部分归 T6 |
| G3：每个 PATCH 字段、`sys_` 被拒、启停删除事件、删除后同名可再建、`member_count` 减 1 | `TestUpdateDevice`、`TestUpdateDeviceRequestsValidate`、`TestUpdateDeviceStarClears`、`TestEnableDisableDevice`、`TestDeleteDevice`、`TestSoftDeleteDeviceCleansUp`、`TestDeviceServiceFlow`（逐步 outbox 断言） |
| G5 列表：每条文法与语义规则 | `TestParseDeviceFilter`（每个字段 × 运算符与取值格式、group 引用数）、`TestResolveDeviceFilter`（`group_not_found`、内联后 50 个比较）、`TestParseGroupFilter`；`protocol/dsl` 的规则由 0060 覆盖 |
| G5：`state` 5 个取值 × `=` / `!=` 的 golden | `TestCompileFilterGolden`（每个字段 × 运算符，`state` 10 条）；真实库上 `TestDeviceFilterSemantics` 逐条核对结果 |
| G5：SQL 编译 fuzz | `FuzzCompileFilter`（只含白名单片段、占位符个数 = 参数个数），60s 无失败 |
| G5：DSL 示例的结果正确 | `TestDeviceFilterSemantics`、`TestDeviceListDSL`（经 gRPC） |
| G5：大表 EXPLAIN | 见上表 |
| G9：设备与批量查看密钥的越权矩阵、五种数据范围、BOLA 不变量、代租户查看被拒 | `TestServeAllRPCsAuthorized`（主体类型 × 有无权限码，T1）、`TestDeviceDataScopeMatrix`（全部、本部门及下级、本部门、自定义、本人、未指定、他租户 × 列表、详情、六种写操作、批量查看；属主数据、revision 与 outbox 不变）、`TestGetDevice`、`TestWriteBOLAAndEtag`、`TestDeviceSecretPrincipals` |
| `CountProductDevices` 的模块内集成测试 | `TestCountProductDevices`（server：SERVICE(product) 计数、不计已删除与他租户、产品不存在为 0、墓碑产品照常计数；未登记服务、白名单外服务与用户被拒，按调用方计数）；data 与 biz、service 单测 |
| EXPLAIN 符合第 8.6 节（含 `STATE_ONLINE` 半连接与带过滤的计数） | 见上表；`tags`、`product_key + device_name` 与静态分组的差异见 2.2（第 8.6 节已按实测修正） |
| 两个租户持续慢查询时第三个租户的列表与计数成功，建设备不超时 | `TestSlowQueryIsolation`（状态事件处理归 T3，见 2.2）、`TestQueryPoolStatementTimeout`、`TestListStatementTimeout`；请求截止不计为语句超时：`TestListDevices/request_deadline_not_counted` |
| 用量与配额：配额边界并发不超额（第 17 节）、计数随创建与删除增减、超额时同事务写入回滚 | `TestUsageDevicesConcurrent`（8 个事务并发，成功数不超过上限）、`TestUsageDevices`（边界、负数与缺行）、`TestDeviceQuota`（经 gRPC：+1、+n、-1，超额的单台与批量返回 `QUOTA_EXCEEDED`，设备、outbox 与用量不变）、`TestCreateDeviceTransactionFailures/quota_exceeded` |
| KMS 不可用（第 13 节）：建设备、重置、查看返回 `UNAVAILABLE` 且没有写入 | `TestCreateDeviceTransactionFailures/seal_failure`、`TestResetDeviceSecretFailures/seal_failure`、`TestRevealDeviceSecretRejected/decrypt_failure_writes_no_audit` |
| 批量创建打满限流时 `access_revoked` 的发布延迟 | 见上方测量 |

### 2.4 遗留问题与后续事项

- D-N-27（附录 A）：jsonb 运算符不是 LEAKPROOF，`tags` 条件在 FORCE RLS 下用不到 GIN；需要平台决定标为 LEAKPROOF（写 ADR）或删除 `idx_device_tags`。同类问题影响其他在 RLS 表上依赖 `LIKE` 前缀或 jsonb 索引的服务，建议一并评估。
- T3：`device-dom-product` 调用 `deleteLocked` 与 `UsageRepo.RemoveDevices`，按 `cause=product_deleted` 经 `data.NewDeviceMetrics` 计数；`device-status` 在自己的集成测试中验收慢查询期间状态事件处理不超时。
- T4：分组的动态条件用 `biz.ParseGroupFilter` 校验与规范化；`ListDeviceGroups(device=…)` 与成员可见性复用 `biz.Visible`；`UsageRepo` 上追加分组数方法。
- T5：导入经 `createLocked` 建设备（SAVEPOINT、`CreatedBy` 取任务创建者），按 `source=import` 计数；导出以 `ResolveDeviceFilter` 固化引用、`DeviceQueryRepo` 绑定业务池分页读取（超时计 `export`）。
- T6：`ResolveDeviceTargets` 复用编译器与 `DeviceQueryRepo`（查询池、`QueryOpTargets`、超时计 `targets`），在 `service/internal.go` 的构造函数中追加依赖。
