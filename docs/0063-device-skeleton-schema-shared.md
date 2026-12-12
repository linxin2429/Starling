# 0063 device：服务骨架、全部表结构与共享机制（device T1）

| 项目 | 内容 |
|---|---|
| 编号 | 0063 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §4、§5.3、§8、§9.4、§9.6、§10、§11、§12、§13、§15、§16、§19（T1）；[0057](0057-device-design-and-contracts.md)；前置 [0058](0058-iam-use-pkg-authz-dekstore.md)、[0059](0059-pkg-listing-aip-helpers.md)、[0061](0061-pkg-oss-random-base62.md)、[0062](0062-pkg-lro-outbox-priority.md)；ADR-0027、ADR-0028、ADR-0029、ADR-0033、ADR-0035、ADR-0036；遗留 L-13、L-14、L-16 |

## 一、计划

### 1.1 背景与目标

device 设计（0057）拆分的 T1：建立 `services/device` 模块与可运行的服务骨架，落地第 8.2 节的全部表结构与 GORM 模型，以及 T2～T6 共用的机制（事务与三类连接池、outbox 与审计、编码注册表、数据范围判定与 SQL、产品目录适配、iam 部门展开与权限广播、产品缓存与广播、按租户的范围查询并发、限流器、共用业务指标、鉴权与追踪）。T1 合入后二进制可以 `migrate` 与 `serve`，全部 RPC 经鉴权后返回 `UNIMPLEMENTED`；T2～T6 只替换各自的 `register_*.go` 桩并新增文件，不修改 `wire.go`、`infra.go`。

### 1.2 范围

- 做（第 19 节 T1 行）：
  - 模块与 `go.work`；`cmd/device/main.go`（serve / migrate / version / probe）；`conf`（第 11 节全部配置、取值范围、`internal.callers` 校验、业务池 ≥ 消费者并发合计 + 5、`secret` 标签、开发密钥指纹）；`configs/device.yaml`（登记 `apigwdev1`、`productdev1`、`pkidev1`、`datadev1`、`connectordev1`）；`deploy/compose/.env.example` 的 device 段（端口、NATS 口令、KEK、分页密钥、device 独立的 S3 开发凭据）。
  - `server`：`server`、`infra`（业务池、查询池、内部池、DEK 池、平台池；NATS、KMS、对象存储、iam 客户端与部门展开器、product 客户端与缓存、密钥集与两个令牌源）、`wire`（第 16 节列出的全部 `wireCtx` 字段，registers 钩子可返回 `app.Component`）、`authorizer`、`components`（outbox relay 的优先 subject、iam 权限广播带部门展开器、产品缓存与广播、启动时 `VerifyStreams` 校验 DOMAIN、AUDIT、DLQ、TASKS、EVENTS_0..P-1）、`migrate`、`tracing`；五个 `register_*.go` 桩：device、group、task（导入与导出两个服务）、internal 注册 `Unimplemented*Server`，consumers 不创建 consumer。
  - 迁移（版本段 `20261207010000`～`20261207019999`）：第 8.2 节全部表、索引、约束、RLS、COMMENT；Go 迁移：`mq_outbox` / `mq_inbox`、`device_task`（`pkg/lro.Migration`）、`tenant_data_key`（`pkg/dekstore.Migration`）与角色名参数化的 GRANT。
  - 全部 GORM 模型（`internal/data/models_*.go`）。
  - `biz`：`errors.go`（全部 `DeviceErrorReason` 哨兵与公共原因、配额名）、`ports.go`（Transactor、EventPublisher、Auditor、Clock、IDGenerator、RateLimiter、QueryLimiter、ScopeResolver、ProductCatalog，含 mockgen 指令）、`events.go`（三种领域事件）、`scope.go`（主体与范围快照到数据范围的判定）、`state.go`（5 态合成）；`mock/mock_ports.go`。
  - `data`：`data.go`（三个池上的 Transactor）、`outbox.go`、`auditor.go`、`dek.go`、`querylimit.go`（含 `iot_device_query_rejections_total`）、`metrics.go`（共享的注册与预置辅助、调用方计数，以及配额拒绝、查询超时、查询并发拒绝三个共用指标并预置全部标签组合）、`scope.go`（数据范围 SQL 与部门展开适配）、`product_catalog.go`（productclient 适配）。
  - `service`：`errors.go`（中英文模板）与 `errors_test.go`、`principal.go`（`CallerFrom`）。
  - `internal/testutil`：建库与迁移、内部令牌签发方。
  - 测试：conf 单测；biz、data、service、server 单测；迁移、COMMENT、RLS、约束、GRANT、数据范围 SQL、事件与审计、信封加密的 data 集成测试；`server_integration_test.go`（`Serve` 就绪、全部 RPC 的鉴权矩阵以 `implemented()` 区分桩与实现、outbox relay 与两个广播订阅已创建，durable 列表留给 T3、T5 追加）。
- 不做：任何业务用例与仓储（T2～T6）；消费者与任务执行者（T3、T5）；`internal/data/metrics_<domain>.go` 中各子领域的业务指标；apigw 与 iam 目录登记（T7）；compose 服务、NATS 授权、看板告警与 e2e（T8）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph server["server（组合根）"]
    INFRA["infra：业务池 16 · 查询池 8（语句超时 3s）· 内部池 8 · DEK 池 4 · 平台池 2；NATS、KMS、oss、iam（+ 部门展开器）、product（+ 缓存）、密钥集与两个令牌源"]
    WIRE["wire：wireCtx（tx / queryTx / internalTx / platform、events、auditor、codec、pager、scope、products、envelope、objects、mq、limiters、queryLimiter …）"]
    REG["registers：device / group / task / internal 桩、consumers 空钩子"]
    COMP["components：VerifyStreams、outbox relay（优先 access_revoked）、iam 权限广播（部门展开器）、产品缓存与广播"]
  end
  INFRA --> WIRE --> REG
  WIRE --> COMP
  WIRE -->|"Authorizer"| CA["authz.CallerAuthorizer：USER / APP → authz（iamclient）；SERVICE → internal.callers"]
```

- **连接池**：查询池、内部池与 DEK 池由 `db` 派生（账号与连接参数相同、`min_conns` 置 0），平台池使用独立的 `device_platform` 账号与 `allow_platform`；五个池各自注册 `iot_db_pool_*{pool=postgres|postgres-query|postgres-internal|postgres-dek|postgres-platform}`。查询池的语句超时 `query.statement_timeout` 由 `data.NewQueryTransactor` 在每个事务开始时以 `set_config('statement_timeout', …, true)` 设置（同一账号不能用 `ALTER ROLE` 区分，连接启动参数经 PgBouncer 事务池时不可靠）。
- **数据范围**：biz 以 `pkg/authz.ScopeFilter` 表示范围，`scope.go` 负责主体与范围快照（任务创建者、`TargetScope`）到过滤条件的判定、部门类范围的判定与按 ID 的可见性判定；`data/scope.go` 经 `OrgExpander.ExpandFilter` 展开「本部门及下级」，并把已展开的过滤条件编译为只含固定片段与绑定参数的 SQL 条件（全部、本部门及下级、本部门、自定义、本人与空范围）。
- **按租户的范围查询并发**：`data/querylimit.go` 以「租户 × 类别（list / targets）」计数，超出 `query.concurrency_per_tenant` 立即返回 `RATE_LIMITED` 并计入 `iot_device_query_rejections_total{op}`，释放后恢复。
- **事件编码**：`data.EventPublisher` 直接编码 `DeviceChanged`、`DeviceAccessRevoked`、`DeviceDeleted`；其他载荷交给注入的编码注册表。审计前后值使用另一个注册表实例。
- **迁移**：SQL 文件建表、索引、约束、RLS 与注释；Go 迁移负责基础设施表、任务表与 DEK 表（两者带平台只读策略），以及 `device`、`device_product_state` 撤销应用账号的 `DELETE` / `TRUNCATE`（设备行由 P4 删除 saga 清理，D-N-5；产品墓碑不可撤销，第 7.3 节）。
- **配置**：`internal.callers` 只允许内部权限码，`deviceAuthContext:resolve` 只能授予 connector、`deviceIdentity:resolve` 只能授予 pki；业务池 `max_conns` ≥ 消费者并发合计（`nats.partitions` 个 `device-status` 加 `device-dom-product`、两个任务执行者各 1）+ 5；开发密钥指纹覆盖 device 用到的 `.env.example` 固定值，conf 测试双向比对（前缀含 `IOT_DEVICE_`、`IOT_NATS_DEVICE_`）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 `services/device` 模块（加入 `go.work`；archcheck 按 `services/*` 归类） |
| API / proto | 无（使用 0057 冻结的 proto） |
| 数据库 / 迁移 | 库 `iot_device`：第 8.2 节全部表、RLS、COMMENT、GRANT 与平台只读策略 |
| 事件契约 | 无变化（编码 0057 登记的三种领域事件） |
| 配置 / 部署 | 新增 `configs/device.yaml`、`.env.example` 的 device 段；compose 服务与 NATS 授权由 T8 接入 |

### 1.5 风险与回滚

- 表结构一次性建全，之后只能按版本段新增迁移：迁移集成测试逐表核对 COMMENT、RLS、约束与 GRANT。
- 共享文件（`wire.go`、`infra.go`、`conf`）之后只在 T1 修改：`wireCtx` 按第 16 节一次给全依赖，缺漏会迫使后续任务越界修改。
- 回滚：删除模块与 `go.work` 条目、还原 `.env.example`；服务尚未部署。

### 1.6 验证方式

- `services/device`：`go build ./...`、`go vet ./...`（含 `-tags integration`）；`go test -race ./...`；`go test -race -tags integration ./...`；golangci-lint（两种 build tag）0 问题；`GOWORK=off go mod tidy -diff` 无差异。
- `make docs-lint`；受 `.env.example` 影响的 iam、product、apigw 的 conf 测试。
- 门禁（第 19 节「并行约束」、AGENTS.md §2.4）：移到最新 main 后执行 `make test-integration`，再执行 `make ci`（含 lint、docs-lint、`-race` 单测、`cover-check` 与合并单元、集成覆盖率的 `cover-diff`）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `go.work` | 加入 `./services/device`（archcheck 按 `services/*` 归类，依赖矩阵与 AGENTS.md §3.1 无需改动） |
| 修改 | `deploy/compose/.env.example` | device 段：`IOT_DEVICE_GRPC_PORT=19004`、`IOT_DEVICE_ADMIN_PORT=19094`、`IOT_NATS_DEVICE_PASSWORD`、`IOT_DEVICE_PAGINATION_KEY`、`IOT_DEVICE_KEK`、`IOT_S3_DEVICE_ACCESS_KEY`、`IOT_S3_DEVICE_SECRET_KEY`（段标题注明 access key 以普通环境变量注入、不登记指纹） |
| 修改 | `docs/design/device.md` | 第 8.2、11、15、16 节与第 19 节 T1、T8 行及「并行约束」按实现补全，第 19 节末尾追加勘误（见 2.2） |
| 新增 | `configs/device.yaml` | 本地示例配置（不含口令；`db_platform`、三类派生池、查询参数、优先 subject、oss 内外端点；登记 `apigwdev1`、`productdev1`、`pkidev1`、`datadev1`、`connectordev1`，服务身份 `devicedev1`） |
| 新增 | `services/device/go.mod`、`go.sum` | 模块（replace `api`、`pkg`、`protocol`；只用工作区已有依赖，没有新增第三方依赖） |
| 新增 | `services/device/cmd/device/main.go` | `cli.Execute`：serve / migrate / version / probe |
| 新增 | `services/device/conf/conf.go`、`conf_test.go` | 第 11 节全部配置、默认值与取值范围；`internal.callers` 校验（只能内部权限码，认证上下文只给 connector、设备身份只给 pki）；业务池 ≥ 消费者并发合计 + 5；`ratelimit.secret_devices.burst` ≥ 500；派生池（查询、内部、DEK）配置；`ProductCacheOptions`；消费者并发常量；`DevSecretFingerprints` 与 `.env.example` 双向比对、compose 注入在开发环境通过且生产环境被拒 |
| 新增 | `services/device/server/{server,infra,wire,authorizer,components,migrate,tracing}.go` | 组合根；五个连接池、NATS、KMS、iot-exports bucket、iam 客户端与部门展开器、product 客户端与缓存、两个令牌源；`wireCtx`（第 16 节全部字段）与按租户限流器；调用方白名单与拒绝序列预置；`VerifyStreams`、outbox relay（优先 subject）、iam 权限广播（部门展开器）、产品缓存与广播；迁移入口；业务 span `device.<RPC>` |
| 新增 | `services/device/server/register_{device,group,task,internal,consumers}.go` | 五个桩：前四个注册 `Unimplemented*Server`（task 注册导入与导出两个服务），consumers 不创建 consumer |
| 新增 | `services/device/server/{authorizer,tracing,wire}_test.go`、`server_integration_test.go` | 单测：拒绝序列预置、span 属性、限流适配与 stream 清单；装配集成测试（见 2.3），并提供 T2～T6 共用的替身 iam（角色权限、部门展开）与替身 product（`put` / `remove` 登记产品）、`implemented()` 与 `expectedDurables` |
| 新增 | `services/device/internal/biz/{errors,ports,events,scope,state}.go`、`{ports,scope,state}_test.go`、`mock/mock_ports.go` | 15 个 `DeviceErrorReason` 哨兵与公共原因（含 `RateLimited`、`QuotaExceeded`、6 个配额名）；共享端口（含 mockgen 指令）与 `Product`、`NodeType`；三种领域事件；数据范围判定（主体与快照到 `authz.ScopeFilter`、`Visible`、部门规则、`RequireAllScope`、`TaskVisible`）；5 态合成 |
| 新增 | `services/device/internal/data/{data,outbox,auditor,dek,querylimit,metrics,scope,product_catalog}.go` 及各自的 `_test.go` | 三个池上的 Transactor（读写、只读、快照；查询池的 `NewQueryTransactor` 在每个事务内设置语句超时）；三种事件的编码与编码注册表；审计；DEKStore；按租户的范围查询并发；共享指标与辅助（`preinit` 预置多标签的笛卡尔积）；数据范围展开与 SQL；productclient 适配 |
| 新增 | `services/device/internal/data/models_{device,connectivity,product_state,group,usage,task,import_row}.go`、`models_test.go` | 第 8.2 节全部 GORM 模型与列清单 |
| 新增 | `services/device/internal/data/data_integration_test.go`、`export_integration_test.go` | 迁移、COMMENT、RLS、GRANT、约束、模型往返、数据范围 SQL、down / up、事件审计与信封加密的集成测试；后者把模型样例与数据范围查询暴露给外部测试包 |
| 新增 | `services/device/internal/data/migrations/migrations.go`、`migrations_test.go`、`2026120701{01,02,03,04,05,07}00_*.sql` | 设备、连接状态、产品状态、分组与成员、租户用量、导入暂存行；Go 迁移：`mq_outbox` / `mq_inbox`、`device_task`（`lro.Migration`）、`tenant_data_key`（`dekstore.Migration`）、撤销设备与产品状态行的物理删除 |
| 新增 | `services/device/internal/service/{errors,principal}.go` 及各自的 `_test.go` | 英文消息模板与 `errors_test`（遍历 `DeviceErrorReason_name`）；`CallerFrom` 与代租户判定 |
| 新增 | `services/device/internal/testutil/{testutil,status}.go` | 建库与迁移、内部令牌签发方、合成状态事件（`StatusEvent`） |
| 新增 | `docs/0063-device-skeleton-schema-shared.md` | 本记录 |

### 2.2 与计划及设计的偏差

以下各项已在设计第 8.2、11、15、16 节按实现修正，并在第 19 节末尾登记勘误（「确认登记见改动记录 0063 §2.2」）：

- **平台池的配置键**：第 11 节只说明平台池用途，没有连接配置；平台池账号 `device_platform` 与业务池不同，必须有自己的连接串与口令，因此新增 `db_platform`（`db.Config`，默认 `max_conns` 2、`allow_platform=true`，与 iam 同名键一致）。查询池、内部池与 DEK 池账号相同，由 `db` 派生（`min_conns` 置 0），不另设连接串。开发密钥指纹因此增加 `IOT_PG_PLATFORM_PASSWORD`。
- **S3 开发凭据的指纹**：只登记 `IOT_S3_DEVICE_SECRET_KEY`。`oss.access_key` 不带 `secret` 标签，`CheckSecrets` 不检查它，登记其指纹不会产生拦截效果；conf 测试把 `IOT_S3_DEVICE_ACCESS_KEY` 与端口列为显式的非密钥变量，前缀检查另覆盖 `IOT_S3_DEVICE_`。
- **`product_cache` 的类型**：`productclient.Options` 含时钟、指标注册表等非配置字段，且字段没有 koanf 标签（`NegativeTTL` 等无法映射为 `negative_ttl`），改为 conf 内只开放 `ttl`、`negative_ttl`、`refresh_rate` 的结构，经 `ProductCacheOptions` 转为 `productclient.Options`（其余取包默认值）。
- **撤销物理删除**：第 8.2 节只写了「角色名参数化的 GRANT」而没有列出内容。实现为撤销应用账号对 `device`、`device_product_state` 的 `DELETE` 与 `TRUNCATE`（与 product 品类表的做法相同）：设备行只软删除、由 P4 删除 saga 清理（D-N-5，届时以新迁移授予），产品墓碑不可撤销（第 7.3 节）。分组与成员、连接状态、暂存行仍需要物理删除，不撤销。
- **`iot_device_internal_calls_total` 的归属**：第 15 节只列了三个共用指标归 T1；调用方白名单鉴权器在 T1，它的计数指标因此也在 T1 的 `metrics.go`。`metrics.go` 另提供 `newCounterVec`、`newHistogramVec`、`registerCollectors`、`preinit`，供各任务在 `metrics_<domain>.go` 中定义指标。
- **`wireCtx` 的补充字段**：第 16 节列出的字段之外，增加绑定三个池的 `data` / `queryData` / `internalData`（仓储须与所用 Transactor 绑定同一个池，否则查询池的事务里仓储会落到业务池）、`writer`（`lro.NewStore` 需要 outbox 写入器）、`dekStore`、`metrics`、`authorizer`（任务方法另校验设备权限码，D18）与 `elector(key)`（T5 的 `task-cleanup.device`）；否则 T2～T6 只能修改 T1 独占的 `wire.go`。
- **查询池语句超时的下发方式**：第 11 节只给了 `query.statement_timeout`。经连接启动参数下发在 PgBouncer 事务池下依赖 `track_extra_parameters`，而 L-24 的另一方案 `ALTER ROLE` 无法区分同一账号的查询池与业务池，因此改由 `data.NewQueryTransactor` 在每个事务开始时执行 `SELECT set_config('statement_timeout', '<ms>ms', true)`，查询池的连接参数与业务池相同（`QueryPoolConfig` 不再覆盖 `statement_timeout`）。第 11 节 `query.statement_timeout` 行与第 16 节目录树已写明。
- **密钥操作限额的突发量下限**：`pkg/ratelimit` 对超过 `burst` 的扣减返回 `INVALID_ARGUMENT`，`BatchRevealDeviceSecrets` 一次至多 500 台，因此配置校验要求 `ratelimit.secret_devices.burst` ≥ 500（第 11 节 `ratelimit.secret_devices` 行已写明）。
- **T8 的 compose secret**：`db_platform` 是必填配置（任务清理在 serve 内运行），device serve 必须挂载 `pg_platform_password`，与 iam 只由一次性服务注入平台连接的约定不同；第 19 节 T8 行已补上。第 11 节 `oss` 行、第 19 节 T1 行与「并行约束」中关于 access key 不登记指纹、`iot_device_internal_calls_total` 归属 T1 的描述同步修改。
- **就绪检查**：只含业务池与 NATS；对象存储不加入就绪检查（第 13 节：S3 不可用只影响导入导出，不应摘掉整个服务的流量），由 `iot_oss_requests_total{result="error"}` 观测。iam、product 同样不加入（权限与产品配置有缓存，第 13 节）。

设计未定义、由本任务决定的点（不改变设计语义，未登记勘误）：

- **列与约束细节**：`device.display_name`、`device_group.description`、导入行的 `display_name` 用 `NOT NULL DEFAULT ''`（空串表示未设置，与 product 一致）；比第 8.2 节更具体的 CHECK：设备的经纬度与海拔范围、昵称长度、`revision ≥ 1`、`credential_revision ≥ 1`，连接状态的 `epoch ≥ 0`，墓碑与产品删除时间同时为空或同时非空，动态分组的 `member_count` 恒为 0，导入行「`invalid` / `failed` 必有原因、`created` 必有设备 ID」；`idx_device_tags` 先建单列 GIN `jsonb_ops`（形式由 T2 的 EXPLAIN 按 Q8 决定，需要时 T2 新增迁移）。
- **数据范围的表示**：biz 直接使用 `pkg/authz.ScopeFilter`（纯工具包，不在 biz 禁止清单中，iam biz 已在用）；`ScopeResolver` 返回展开后的过滤条件，`Visible` 与 SQL 都只接受展开后的条件，未展开的「本部门及下级」一律 fail closed（`Visible` 为假、SQL 返回编程错误）。`ScopeSnapshot` 承载任务创建者与 `TargetScope` 的快照，本人范围缺少发起者时返回 `INVALID_ARGUMENT`（`field.scope.creator`）。数据范围 SQL 固定别名 `d`（与第 5.5.2 节 DSL 编译的约定相同），租户与软删除条件由查询方附加。
- **按租户的范围查询并发**：被拒时 `retry_after_ms` 取查询池语句超时（至多等到本租户的某条查询结束）；计数归零的键即删除，内存只与在途查询数有关。
- **消费者并发常量**：`conf` 导出 `StatusConcurrencyPerPartition`、`ProductDeletedConcurrency`、`TaskImportConcurrency`、`TaskExportConcurrency` 与 `BusinessPoolReserve`，业务池校验按「分区数 × 1 + 3 + 5」计算；T3、T5 构造 ConsumerSpec 时引用这些常量，使连接预算校验与实际并发一致。
- **产品目录**：`biz.ErrProductNotInCatalog`（普通哨兵，不是对外原因）表示 product 返回 `PRODUCT_NOT_FOUND`，调用方按场景映射为 `DEVICE_PRODUCT_NOT_FOUND` 或 `DEVICE_NOT_FOUND`；product 不可用等其他错误原样返回。按 ID 读取时校验配置的租户与请求一致。
- **共享测试环境**：`server_integration_test.go` 的 `TestMain` 一次启动 PG、NATS（预建 DOMAIN、AUDIT、DLQ、TASKS、EVENTS_0..7）与 SeaweedFS（`iot-exports`），替身 iam 支持部门树、替身 product 支持登记产品，`startServer` 接受配置修改函数，使 T2～T6 的 `*_integration_test.go` 不需要改动该文件；testutil 另提供合成状态事件（第 16 节）。
- **文件归属**：`internal/data/export_integration_test.go` 是 data 包的集成测试辅助（把未导出的模型样例与数据范围查询暴露给 `data_test`），属于 T1 的「data 文件及其测试」。

评审处理：

| # | 发现 | 结论 | 处理 |
|---|---|---|---|
| 1 | 第 11 节 `oss` 行仍写两个 S3 开发值都登记指纹；`.env.example` 段标题称全部经 secret 注入并登记 | 成立 | `oss` 行改为「secret key 登记指纹（access key 是标识，不登记）」；段标题注明 access key 以普通环境变量注入、不登记 |
| 2 | T8 行未写 device serve 需要平台口令，按原文做出的 compose 会让 serve 在配置校验时失败 | 成立 | T8 行补上「device serve 挂载 `pg_platform_password`（`IOT_DEVICE_DB_PLATFORM__PASSWORD_FILE`）」及与 iam 约定不同的原因；DSN 已在 `configs/device.yaml`，无需另注入 `IOT_DEVICE_DB_PLATFORM__DSN`；登记 §2.2 与勘误 |
| 3 | 第 19 节 T1 行与「并行约束」漏列 `iot_device_internal_calls_total` | 成立 | 两处补上（拒绝序列按 `Series()` 预置），勘误注明第 19 节同步 |
| 4 | §2.3 没有 `make ci`、`make test-integration`、`make cover-diff` 的结果，状态却是已完成 | 成立 | 状态改为进行中；§1.6 加入门禁；本次在当前基线上以 device 模块的单测与集成测试覆盖率执行了 `cover-diff`（`BASE=d95b0a5`）与 `cover-check`（§2.3）；全仓 `make test-integration`、`make ci` 在移到最新 main 后执行并补记 |
| 5 | 查询池 3s 超时只经连接启动参数下发，经 PgBouncer 事务池不可靠，且同一账号不能用 `ALTER ROLE` 区分 | 成立（L-24 的 `track_extra_parameters` 方案可以让启动参数生效，但它是部署侧约定，一旦选 `ALTER ROLE` 方案查询池就失效） | 新增 `data.NewQueryTransactor`：每个事务开始时 `set_config('statement_timeout', …, true)`；`wireCtx.queryTx` 改用它，`QueryPoolConfig` 不再覆盖 `statement_timeout`；单测断言三种事务都先设置、普通 Transactor 不设置、设置失败时不执行 fn 并回滚；集成测试 `TestPoolsWiring` 断言查询池事务内为 3s。设计第 11 节与勘误同步 |
| 6 | `ratelimit.secret_devices.burst` 小于 500 时超过 burst 台的批量查看必然 `INVALID_ARGUMENT` | 成立 | `RateLimitConfig.validate` 要求 burst ≥ `maxSecretBatch`（500，出处为 proto `max_items`）；conf 测试补反例 `secret_burst_below_batch` 与边界 500；设计第 11 节与勘误同步 |
| 7 | `SnapshotOf` 对 APP + `PlatformAdmin` 放开为全部、对 SERVICE 取 DataScope，与 `ScopeFrom` 不一致 | 成立 | 改为与 `authz.NewScopeFilter` 相同的分支（SERVICE、平台管理员用户为全部；用户、应用取 DataScope；其他类型为空）；`TestSnapshotMatchesScopeFrom` 覆盖 APP + PlatformAdmin、SERVICE、DEVICE、平台管理员用户，断言快照的过滤条件与 `ScopeFrom` 相同 |
| 8 | 同 4（英文版），另要求 §1.6 列出 `make cover-check` | 成立 | 同 4；`make ci` 已包含 `cover-check` 与 `cover-diff`，§1.6 写明 |
| 9 | `TestValidateErrors` 只断言有错，`query_concurrency_too_large` 同时触发两条规则 | 成立 | 每行增加期望消息片段并用 `assert.ErrorContains`；`query.concurrency_per_tenant` 的上限与「不超过查询池」拆成两条消息，超上限用例把查询池放大到 16；平台池错误加上 `db_platform:` 前缀，使缺 DSN 的用例能与业务池区分 |
| 10 | `TestRLSIsolation` 未覆盖他租户行的 UPDATE / DELETE | 成立 | 每张表在租户 B 的上下文中执行不带条件的 UPDATE，应用账号有 DELETE 权限的表另执行 DELETE（按 `has_table_privilege` 判定，device 与 device_product_state 只做 UPDATE），断言影响 0 行且租户 A 的行未变 |
| 11 | 模型与表结构的核对发现不了「表有、模型没有」的列；样例注释「全部列都有值」不准确 | 成立 | `TestModelsMatchSchema` 用 `information_schema.columns` 与 GORM 解析出的模型字段、模型列清单分别 `ElementsMatch`；读回改为按 ID；补终态任务（`end_time`）与无效导入行（`reason`）两个样例，注释改为「同表的样例合起来覆盖全部可空列」 |
| 12 | 没有测试证明五个池与三组 Data / Transactor 装配正确 | 成立 | 新增 `TestPoolsWiring`：三组 Data 绑定各自的池；三个 Transactor 的三种事务内语句超时分别为 `db.statement_timeout` / `query.statement_timeout` / `db.statement_timeout`、账号为应用账号且仓储加入同池事务；平台池 `current_user` 为平台账号；`iot_db_pool_max_conns` 有五个 `pool` 标签值 |
| 13 | `preinit` 只支持单标签，T5 的双标签计数器无法预置 | 成立 | `preinit(vec, dims ...[]string)` 预置各维取值的笛卡尔积（任一维为空不预置）；单测覆盖双标签 6 个组合与空维度；设计第 15 节、「并行约束」同步 |
| 14 | §1.3 写「四个池」 | 成立 | 改为五个池并列出 `pool` 标签值 |

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/device && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `go test -race -count=1 ./...`（services/device） | 通过：conf、biz、data、migrations、service、server |
| `go test -race -tags integration -count=1 ./...`（services/device） | 通过：data 包 `TestSchemaCommentsAndRLS`、`TestRLSIsolation`、`TestGrants`、`TestConstraints`、`TestModelsMatchSchema`、`TestScopeConditionSQL`、`TestMigrateDownAndUp`、`TestEventsAuditAndEnvelope`；server 包 `TestServeAllRPCsAuthorized`、`TestComponentsOutboxRelayAndBroadcasts`、`TestPoolsWiring`、`TestReadyWithoutObjectStorage`、`TestInfraClientsUseServiceIdentity`、`TestMigrateAndConfigFailures`、`TestRegisterFailsFast` |
| 单测覆盖率（`go test -race -shuffle=on -covermode=atomic`，各包自身） | conf 100%、biz 100%、data 99.5%、service 100%、migrations 72.2%（迁移函数由 data 集成测试执行）、server 25.0%（装配由集成测试覆盖） |
| `make cover-diff BASE=d95b0a5`（`COVER_DIR` / `COVER_IT_DIR` 指向 device 模块的单测与 `-tags integration -coverpkg=./...` 覆盖率） | 通过：变更行覆盖率 90.88%（976/1074，要求 ≥ 80%）；最低为 `server/infra.go` 68.14%（未覆盖的是外部依赖连接失败的错误分支） |
| `make cover-check`（同上的单测覆盖率） | 通过：`services/device/internal/biz/` 100%（要求 ≥ 70%） |
| 移到最新 main（`789dd77`） | 合并时设计第 19 节末尾勘误段与主线删除冲突标记的修改冲突，保留主线已有各段并追加本任务的 0063 勘误 |
| 全仓 `make test-integration`（基线 `789dd77`） | 通过（退出码 0）：全部模块的集成测试 `ok`，无 FAIL；device 的 server 包 45s、data 包 7.5s |
| 全仓 `make ci`（`BASE=main`） | 通过（退出码 0）：golangci-lint 各模块 0 issues、buf lint、错误码一致性、模块架构检查、actionlint、`lint-tidy`；markdownlint 0 issues、292 个 Mermaid 图、命名与编号检查通过；`-race` 单测全部 `ok`；`test-scripts` 17 项通过；`cover-check` 通过（pkg 96.46%、protocol 98.89%，device biz 100%）；`cover-diff` 合并集成覆盖率后变更行 90.88%（976/1074，要求 ≥ 80%）；gitleaks 无泄漏 |
| `.cache/tools/bin/golangci-lint run ./...`、`--build-tags integration ./...`（services/device） | 0 issues |
| `GOWORK=off go mod tidy -diff`（services/device）、`go work sync` | 无差异 |
| `go generate ./...`（mockgen） | 重新生成的 `mock/mock_ports.go` 与提交内容相同 |
| `make lint-arch`、`make lint-tidy` | 通过 |
| `make docs-lint` | 通过（markdownlint 0 issues，292 个 Mermaid 图，命名与编号检查通过） |
| iam、product、apigw 的 `go test ./conf/` | 通过（`.env.example` 新增 device 段不影响其指纹比对） |

验收逐条：

| T1 验收 | 实现与测试 |
|---|---|
| 迁移在空库成功 | `testutil.NewDB` 在每个集成测试的新库上执行全部迁移；`TestMigrateDownAndUp` down 到 0 后重新 up；`TestMigrateAndConfigFailures` 经 `RunMigrate` 执行 status / up |
| 注释与 RLS 测试 | `TestSchemaCommentsAndRLS`（全部表与列有 COMMENT、表清单、ENABLE + FORCE RLS、每表一条租户策略加任务表与 DEK 表的平台策略、设备表 6 个索引、连接状态表的 autovacuum 参数）；`TestRLSIsolation`（9 张租户表：跨租户不可见、省略租户条件仍隔离、不能写他租户行、不带条件的 UPDATE / DELETE 不影响他租户行、未设置租户时报错）；`TestGrants`；`TestModelsMatchSchema`（模型字段与表的列集合一致） |
| `Serve` 就绪 | `startServer` 等待 `/readyz` 为 200；`TestReadyWithoutObjectStorage` |
| 全部 RPC 鉴权生效、桩返回 UNIMPLEMENTED | `TestServeAllRPCsAuthorized`：33 个 RPC × 无令牌 / 有权限用户 / 应用 / 只读用户 / 服务主体，内部方法 × 白名单调用方 / 未登记服务 / 用户 / 其他服务；放行的调用返回 UNIMPLEMENTED（`implemented()` 区分），调用方计数与预置序列、iam 以 device 服务身份调用 |
| outbox relay 与两个广播订阅在启动时创建 | `TestComponentsOutboxRelayAndBroadcasts`：业务事务写入的事件被 relay 发布、`outbox.device` 当选、iam 与产品广播收到消息（`invalid` 计数）、优先发布的积压指标出现；device 只有 `expectedDurables` 登记的 durable（T1 为空） |
| conf：指纹与 `.env.example` 双向一致（前缀含 `IOT_NATS_DEVICE_`） | `TestDevSecretFingerprintsMatchEnvExample` |
| conf：`configs/device.yaml` 加模拟 compose 注入的 secret 在开发环境通过、生产环境被拒 | `TestComposeConfigAndDevSecretsRejectedInProd` |
| 数据范围 SQL 的单测覆盖五种范围 | `data/scope_test.go` `TestScopeConditionFiveScopes`（全部、本部门及下级经展开、本部门、自定义、本人与两种空范围）；真实库上 `TestScopeConditionSQL` 与 `biz.Visible` 对照；`biz/scope_test.go` 的判定矩阵 |
| 按租户的范围查询并发单测 | `data/querylimit_test.go`：同租户同类别超出被拒并计数、释放后恢复、不同租户与不同类别互不影响、并发获取恰好上限个成功 |
| conf 测试覆盖业务池 ≥ 消费者并发合计 + 5 | `TestValidateErrors`（`business_pool_too_small`、`business_pool_too_small_for_partitions`，断言具体规则的消息）、`TestValidateBoundaries`（恰好 16、4 个分区 12、默认分区） |

### 2.4 遗留问题与后续事项

- T2～T6：替换各自的 `register_*.go` 桩，在 `server_integration_test.go` 的 `implemented()` 中追加方法全名，T3、T5 在 `expectedDurables` 中追加 durable；新增迁移按版本段新建文件；mockgen 指令写在各自的 `biz/<domain>_ports.go` 中；子领域指标用 `metrics.go` 的辅助定义在 `metrics_<domain>.go`；ConsumerSpec 的并发引用 `conf` 的消费者并发常量。
- T2 按 Q8 的 EXPLAIN 决定 `idx_device_tags` 的形式，需要改为多列 GIN 时新增迁移。
- T8：`Makefile` 的 `COMPOSE_SECRET_VARS` 增加 device 的 secret 文件映射（含 S3 secret key），compose 服务、NATS 授权与 `iot-device` S3 身份接入；device serve 挂载 `pg_platform_password`（已写入设计第 19 节 T8 行）。
- 部署（L-24、P5 Helm）：device 查询池的语句超时已在事务内设置，不依赖 PgBouncer 的启动参数登记；业务池等其余池仍按 L-24 处理。
- `server/infra.go`（68.14%）、`server/wire.go`（73.91%）等装配文件未覆盖的是外部依赖连接失败的错误分支，整体变更行覆盖率已达标，未另造故障注入。
