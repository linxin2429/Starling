# 0051 product：物模型草稿、版本、发布与事件（product T3）

| 项目 | 内容 |
|---|---|
| 编号 | 0051 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) §5.3～§5.5、§6.2、§7.2、§7.3、§8.2、§9.1、§10、§15、§17、§19（T3）；[0046](0046-product-design-and-contracts.md)；[0047](0047-protocol-tsl-topic.md) §2.2、§2.5；[0050](0050-product-category-and-product.md) §2.4；ADR-0028、ADR-0033 |

## 一、计划

### 1.1 背景与目标

product 设计第 19 节拆分的 T3：在 T1 的表结构与 T2 的产品、转换器之上实现 `ThingModelService` 的全部方法（草稿读取与更新、试算、发布、回溯、导入、版本读取与列表、导出），发布事务写入版本、台账、产品 `thing_model_version` 与 `revision`、`tsl.published` 与 `product.changed` 事件、审计与租户物模型存储计费；交付 `tsl.Ledger` → `StorageSchema` 的转换、预算对照测试、事件大小测试与标准模板种子迁移。

同时处理前序遗留：0047 §2.5（种子模板除 `Parse` + `Validate` 外，以空台账、默认阈值执行 `Ledger.Plan` 且 `Errors()` 为空）；0050 §2.4（`implemented()` 追加 `ThingModelService`，复用 `PlanError` / `ThingModelError`、`UsageRepo.AdjustTSLBytes`）。

### 1.2 范围

- 做：
  - biz：`thing_model.go`（领域类型）、`thing_model_usecase.go`（九个方法的用例）、`thing_model_ports.go`（仓储、存储 schema 计量与指标端口，mockgen 生成 `mock/mock_thing_model.go`）。
  - data：`thing_model.go`（草稿、版本、台账仓储，读出时核对摘要；发布时更新产品 `thing_model_version` 与 `revision`）。
  - service：`thing_model_service.go`、`convert_storage_schema.go`（`tsl.Ledger` → `StorageSchema`、`tsl.published` 载荷编码与存储 schema 字节数）。
  - server：`register_thing_model.go` 替换 T1 桩，注册事件载荷与审计值编码；`server_integration_test.go` 的 `implemented()` 追加 `ThingModelService`。
  - 迁移：`20261206030100_seed_category_templates.sql`（温湿度传感器、智能电表、水泵、智能插座四个标准模板）。
  - 测试：biz 表驱动单测（限流在事务之前、etag、发布判定的 reason 优先级（含多个条件同时成立）、收紧项确认、内容未变、版本数配额、计费口径、回溯后再发布、子 span `product.PlanThingModel`）；service 单测（转换、试算响应、掩码（含省略掩码且无物模型、显式掩码清空）、问题排序与截断）；种子模板校验单测；预算对照测试（`budget_golden_test.go`，列经存储 schema 转换）；事件大小测试；1000 属性解析与规划的基准测试（`BenchmarkPlan1000Properties`）；data 集成测试（字节与摘要往返、版本号唯一约束翻译、版本号连续、并发发布、发布与草稿更新交错无死锁、配额边界）；server 装配集成测试（G4 场景经 gRPC 走通，含他租户对属主产品读写的 BOLA）；1000 属性发布耗时测量（真实 PostgreSQL，记录 P50 与最大值）。
- 不做：`InternalService`（T5，`ResolveThingModel` / `ResolveStorageSchema` 复用本任务的转换与仓储）；Topic 类（T4）；apigw 与 iam 目录（T6）；部署与 e2e（T7）。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant S as service（ThingModelService）
  participant B as biz（ThingModelUsecase）
  participant T as protocol/tsl
  participant D as data（事务内）
  S->>B: Publish（草稿 etag、acknowledge_warnings）
  B->>B: 限流 tsl_compute、tsl_publish（事务之前）
  B->>D: FOR UPDATE 产品行 → 草稿（etag）→ 台账 → 最新版本
  B->>T: ParseCanonical（草稿、上一版本）+ Ledger.Plan（子 span product.PlanThingModel）
  B->>B: 内容未变 / 错误 / 未确认收紧项 / 版本数配额
  B->>D: 插入版本 → 更新台账 → 草稿 base_version → 产品 thing_model_version、revision
  B->>D: outbox：tsl.published（存储 schema）、product.changed、审计
  B->>D: 最后：tsl_bytes + 版本文档字节 + 存储 schema 编码字节
```

- **加锁顺序**（D6）：草稿的更新、导入、回溯与发布都先 `SELECT product … FOR UPDATE`，再读写草稿、版本、台账，最后条件更新用量行；同一产品的写操作因此串行，发布与草稿更新交错不会死锁。版本号唯一约束是兜底，触发时翻译为 `CONFLICT`（发布指标计为 conflict）。
- **限流**（D14）：更新、导入、回溯、试算与发布先按租户判定 `tsl_compute`，发布另判定 `tsl_publish`，都在事务之前，超出返回 `RATE_LIMITED` 且无副作用。
- **草稿**：etag 为草稿行的 `revision`；更新、导入、回溯与发布都使它加 1。保存时 `Marshal`（含 `Validate`）得到规范字节；内容与 `base_version` 都不变时幂等返回（不写库、不审计）。`UpdateThingModelDraft` 省略 `update_mask` 且未提供 `thing_model` 时按 API-31 没有要更新的字段，校验 etag 后返回当前草稿（不写库、不审计）；显式掩码 `thing_model` / `*` 且未提供时整体替换为空模型。`changed` 由草稿摘要与最新版本摘要比较得出（从未发布时为 true）。计费按新旧草稿字节之差调整 `tsl_bytes`。
- **发布判定**：先比较摘要，与最新版本相同返回 `PRODUCT_TSL_UNCHANGED`；再以 `ParseCanonical` 解析草稿与上一版本、以配置的扩展阈值执行 `Plan`，错误按 T2 的 `PlanError` 映射；有收紧项且未确认返回 `PRODUCT_TSL_WARNINGS_NOT_ACKNOWLEDGED`（metadata `count`）；版本数以锁定后的产品 `thing_model_version` 判定配额。台账版本与产品 `thing_model_version` 不一致视为数据损坏（`INTERNAL`）；台账 `format` 高于本副本支持的版本、存储文档含本副本不认识的内容时返回 `UNAVAILABLE`（第 5.5 节）。
- **计费口径**（D14）：版本的 `charged_bytes` = 版本文档字节 + 该版本 `tsl.published` 存储 schema 的 `proto.Size`；biz 经端口取得字节数（存储 schema 的转换在 service 层），与事件载荷使用同一转换。
- **事件**：`TslPublished` 的载荷由 service 注册的编码器转为 `TslPublishedPayload`（存储 schema 列按列名升序、`prop_ext` 属性按标识符排序，与 `protocol/tsl` 的输出顺序一致）；`product.changed` 的 `change` 为 `THING_MODEL_PUBLISHED`。
- **审计**（D16）：实体 `thing_model_draft`（`updated`、`imported`、`reverted`）与 `thing_model_version`（`published`），前后值为 `ThingModelAuditSummary`（摘要、版本号、要素计数），不记全文。
- **读取**：版本与草稿读出时核对 `content_sha256`，不一致返回 `INTERNAL`；导出原样返回存储字节；`ListThingModelVersions` 按版本号降序、可按 `version`（`=`、`>=`、`<=`）过滤，不含物模型内容。
- **试算**：返回全部问题（按路径排序，最多 200 条，超出时 `truncated`）、行长、列数、新增与加宽列数、累积 `prop_ext` 属性数与台账字节数；`Validate` 不通过时取当前台账的值。
- **追踪与指标**：试算与发布另建子 span `product.PlanThingModel`（要素数、新增列数、行长；存储内容无法解析等非预期失败标为 Error 并记录状态码与 reason，OBS-42）；`iot_product_tsl_publishes_total{result}`、`iot_product_tsl_publish_duration_seconds`、`iot_product_tsl_row_budget_ratio` 由用例记录（T1 已定义指标）。
- **标准模板种子**：新迁移以 `UPDATE product_category SET thing_model, thing_model_sha256` 写入四个模板（规范字节）；单测从迁移文件取出模板，执行 `Parse` + `Validate`、空台账默认阈值的 `Plan`，并断言 `Marshal` 结果与种子字节相同、摘要一致。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | product：`ThingModelService` 由桩替换为真实实现 |
| API / proto | 无（使用 0046 冻结的 proto） |
| 数据库 / 迁移 | 新迁移 `20261206030100`：四个标准品类写入模板（平台级表种子，PG-56）；开始写入草稿、版本、台账 |
| 事件契约 | 开始发布 `dom.product.tsl.published`、`product.changed`（`THING_MODEL_PUBLISHED`）与 `audit.product.thing_model_{draft,version}.*`（契约 0046 已登记） |
| 配置 / 部署 | 无新增配置（使用 T1 的 `tsl.text_ext_threshold`、`quota.*`、`ratelimit.*`） |

### 1.5 风险与回滚

- 发布事务内的计算量：1000 个属性的解析与规划在毫秒级，`BenchmarkPlan1000Properties` 记录耗时。
- 存储 schema 的计费口径与事件载荷必须同源：两者都经 service 的同一转换函数，单测断言字节数等于载荷中存储 schema 的编码大小。
- 回滚：服务尚未部署，回滚本提交即可恢复为桩；种子迁移的 down 清空四个模板。

### 1.6 验证方式

- `services/product`：`go test -race -shuffle=on ./...`；`go test -race -tags integration ./...`；`golangci-lint run --build-tags integration ./...`；`go test -bench BenchmarkPlan1000Properties -benchmem ./internal/service/`；1000 属性发布耗时 `TestPublish1000PropertiesLatency`。
- 门禁阶段：`make ci`、`make test-integration`、`make cover-diff`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/product/internal/biz/thing_model.go` | 领域类型：草稿、版本、试算结果、审计值 `ThingModelAudit`，资源名与发布结果标签 |
| 新增 | `services/product/internal/biz/thing_model_ports.go` | `ThingModelRepo`、`StorageSchemaSizer`、`ThingModelMetrics`（含 mockgen 指令） |
| 新增 | `services/product/internal/biz/thing_model_usecase.go` | `ThingModelUsecase`：草稿读取、更新、导入（严格解析）、回溯，试算，发布（D6 加锁顺序、限流、判定顺序、写入与计费、事件与审计、子 span、指标），版本读取、导出与列表 |
| 新增 | `services/product/internal/biz/mock/mock_thing_model.go` | mockgen 生成（`make gogen` 无差异） |
| 新增 | `services/product/internal/biz/thing_model_usecase_test.go` | 表驱动单测 |
| 新增 | `services/product/internal/biz/thing_model_trace_test.go` | 子 span `product.PlanThingModel` 的名称、父子关系、属性与失败时的 Error 状态 |
| 新增 | `services/product/internal/data/thing_model.go` | `ThingModelRepo`：草稿条件更新（revision）、台账读写（`format` 过高返回 `UNAVAILABLE`，损坏返回 `INTERNAL`，版本连续条件）、版本插入（版本号唯一约束翻译为 `CONFLICT`）/ 读取 / 列表（摘要读取不含文档），读出时核对摘要；产品 `thing_model_version` 与 `revision` 更新复用产品仓储的 `update` |
| 新增 | `services/product/internal/data/thing_model_test.go`、`thing_model_integration_test.go` | 单测（标签一致、列清单）；集成测试（仓储往返与数据损坏、版本号唯一约束翻译为 `CONFLICT`、经用例的发布全流程与 outbox、并发发布版本号连续且无死锁、存储配额边界并发、1000 属性发布耗时测量） |
| 新增 | `services/product/internal/data/budget_golden_test.go` | 预算对照测试（外部测试包）：台账经 `service.StorageSchemaFromLedger` 转为存储 schema，再按 `ColumnType` 与 `length_bytes` 转为 `tdx.Column`；`protocol/tsl` 与 `pkg/tdx.CheckBudget` 的结论、行长与列数一致，存储 schema 的 `row_bytes` 与 `tdx.RowBytes` 相同（含 40959 / 40960 字节、4096 / 4097 列、TD-50 原例），以及常量与列字节对照 |
| 新增 | `services/product/internal/data/migrations/20261206030100_seed_category_templates.sql` | 温湿度传感器、智能电表、水泵、智能插座四个标准模板（规范字节与摘要） |
| 新增 | `services/product/internal/data/migrations/20261206030100_seed_category_templates_test.go` | 种子模板：`Parse` + `Validate`、空台账默认阈值 `Plan` 无问题、`Marshal` 与种子字节相同、摘要一致、属性 ≤ 20 |
| 新增 | `services/product/internal/service/thing_model_service.go` | `ThingModelService` 九个方法、资源名解析、掩码与过滤校验、proto 转换、审计值编码注册 |
| 新增 | `services/product/internal/service/convert_storage_schema.go` | `tsl.Ledger` → `StorageSchema`、`StorageSchemaSizer`（`proto.Size`）、`tsl.published` 载荷编码注册 |
| 新增 | `services/product/internal/service/{thing_model_service,convert_storage_schema}_test.go` | 服务单测；转换与枚举对照；最坏事件大小测试 |
| 新增 | `services/product/internal/service/thing_model_bench_test.go` | `BenchmarkPlan1000Properties`：1000 个属性的 `ParseCanonical`（草稿与上一版本）+ `Ledger.Plan` + 存储 schema 转换与编码（首次发布、小改后再发布） |
| 修改 | `services/product/server/register_thing_model.go` | 替换 T1 桩为真实装配，注册事件载荷与审计值编码 |
| 新增 | `services/product/server/register_thing_model_integration_test.go` | 经 gRPC 走通 G4（品类模板创建、试算、发布、改类型被拒、回溯、收紧项确认、版本与导出导入、outbox 与指标）；BOLA：他租户读属主的草稿与版本、对属主产品调用更新 / 导入 / 发布 / 回溯 / 试算 / 版本列表一律 `PRODUCT_NOT_FOUND`，属主的草稿 etag 与内容、版本数、outbox 与 `tsl_bytes` 不变；超预算被拒与按租户限流 |
| 修改 | `services/product/server/server_integration_test.go` | `implemented()` 追加 `ThingModelService` |
| 修改 | `services/product/internal/data/data_integration_test.go` | `TestSeedCategories`：四个二级品类改为带模板（超出 §19 T3 文件归属，见 2.2，待设计负责人确认） |
| 修改 | `services/product/go.mod`、`go.sum` | 预算对照测试引用 `pkg/tdx` 带来的间接依赖（超出 §19 T3 文件归属，见 2.2，待设计负责人确认） |
| 新增 | `docs/0051-product-thing-model.md` | 本记录 |

### 2.2 与计划及设计的偏差

- **超出 §19 T3 文件归属的两处修改（待设计负责人确认）**：二者都是 T3 交付物的必然连带修改，设计文档 §19 未改动，确认后由设计负责人决定是否以勘误补充 T3 的文件归属。
  - T1 的迁移集成测试 `internal/data/data_integration_test.go`：`TestSeedCategories` 断言内置品类「不带模板」，T3 的种子迁移（§8.2、§19 要求）写入四个模板后必然失败；只把这四行的期望改为带模板，其余断言不变。
  - `go.mod` / `go.sum`（§19 T1 归属）：预算对照测试（设计 §5.4、§17 要求与 `pkg/tdx.CheckBudget` 对照）使 product 模块编译 `pkg/tdx`，`GOWORK=off go mod tidy` 增加其间接依赖（`taosdata/driver-go` 等，均为工作区已有依赖，只在测试中使用，未引入新的第三方依赖）。
- **草稿 etag 随发布变化**：发布把草稿 `base_version` 更新为新版本号并使草稿 `revision` 加 1（与 proto 注释「重复提交时 etag 已变化返回 CONFLICT」一致），之前取得的草稿 etag 失效。
- **`WARNINGS_NOT_ACKNOWLEDGED` 的 metadata 只有 `count`**（与 errors.proto 一致）；收紧项的明细经试算获取。
- **发布结果指标**：只对第 15 节列出的结果计数；产品不存在、数据损坏、依赖故障等只记耗时。版本数配额的拒绝由用例计入 `iot_product_quota_rejections_total`（存储配额由用量仓储计入）。
- **1000 属性发布基准**：解析与规划的 CPU 耗时（§12 的估算依据）由 Go 基准 `BenchmarkPlan1000Properties` 测量（纯计算，不需要 Docker）；含数据库写入的端到端发布耗时由集成测试 `TestPublish1000PropertiesLatency` 在真实 PostgreSQL 上连续发布 30 轮测量，只输出 P50 与最大值、不对墙钟耗时断言（TEST-02），G4 的「P99 < 1s」以本记录登记的测量值为依据（30 个样本不足以估计 P99，以最大值作为上界）。
- **子 span 的 tracer** 取自父 span 的 `TracerProvider`，biz 不读取全局状态。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/product && go test -race -shuffle=on -count=1 ./...` | 通过；新增代码覆盖率：`thing_model_usecase.go`、`thing_model_service.go`、`convert_storage_schema.go` 各函数 71%～100%（biz 包 94.5%，service 包 95.4%） |
| `cd services/product && go test -race -count=1 -tags integration ./...` | 通过：data（仓储往返与数据损坏、版本号唯一约束翻译为 `CONFLICT`、发布全流程、12 路并发发布版本号连续无死锁、8 个产品并发扩大草稿只放行 3 个且用量与草稿一致、种子品类带模板、迁移 down / up）；server（鉴权矩阵、G4 全流程、他租户读写 BOLA 且属主状态不变、超预算与限流） |
| `go test -bench BenchmarkPlan1000Properties -benchmem -count=3 ./internal/service/` | 首次发布约 3.7 ms/op、5.3 MB/op；小改后再发布约 5.6 ms/op、7.7 MB/op（AMD Ryzen 7 9800X3D），低于 §12 估算的 50ms |
| 1000 属性发布耗时（`TestPublish1000PropertiesLatency`，30 轮，真实 PostgreSQL） | 无 `-race`：P50 16.9ms、最大 23.0ms；`-race`：P50 88.9ms、最大 96.6ms（均远低于 G4 的 1s） |
| 最坏 `tsl.published` 事件大小（`TestTslPublishedWorstEventSize`） | 385684 字节（< 512 KiB），存储 schema 385091 字节 |
| `golangci-lint run --build-tags integration ./...`、`golangci-lint run ./...`、`golangci-lint fmt --diff ./...`（product） | 0 issues；无格式差异 |
| `make gogen`、`make lint-tidy`、`make lint-arch` | 无生成差异；tidy 无差异；架构检查通过 |
| `make docs-lint` | 通过：markdownlint 0 issues、Mermaid 260 个图、改动记录命名检查 |
| `make test-integration` | 通过：全部模块 `-tags integration -race`，product 的 data、server、migrations 等包均 ok |
| `make ci`（lint、docs-lint、`-race` 单测、test-scripts、cover-check、cover-diff、secrets） | 通过：lint 0 issues；单测全部 ok；`services/product/internal/biz` 覆盖率 94.50%（≥ 70%）；合并集成测试覆盖率后变更行覆盖率 90.39%（734/812，≥ 80%，基线 main）；gitleaks 无泄漏 |

### 2.4 评审情况

- 评审共 10 项发现（确认问题 1 项、次要问题 9 项），全部处理，无驳回；其中 COR-4 的处理为记录待确认（设计负责人尚未确认）。确认问题为 T3-STD-01：省略掩码且未提供物模型时返回 `INVALID_ARGUMENT`，与 API-31 不符。各项处理：
  - STD-01：改为按 API-31 校验 etag 后返回当前草稿（不写库、不审计），service 与 biz 单测覆盖返回当前草稿、仍校验 etag 与存储内容损坏。
  - STD-02：service 单测补充显式掩码 `thing_model` / `*` 且未提供物模型时清空为空模型、etag 加 1。
  - COR-1：版本号唯一约束翻译为 `CONFLICT`，data 集成测试改为断言 `CONFLICT`。
  - COR-2 / STD-03：预算对照测试改为经 `service.StorageSchemaFromLedger` 取列，并断言存储 schema 的 `row_bytes` 与 `tdx.RowBytes` 相同。
  - COR-3 / STD-06：新增 `BenchmarkPlan1000Properties`；端到端耗时测试只输出 P50 与最大值，不对墙钟断言。
  - COR-4：撤回对 `docs/design/product.md` §19 的修改，两处超出文件归属的修改记入 2.2，待设计负责人确认。
  - STD-04：发布判定补充多个条件同时成立的用例（内容未变、不兼容、收紧项各自与版本数配额同时成立，不兼容与收紧项同时成立），固定判定顺序。
  - STD-05：子 span 在非预期失败时标为 Error 并记录状态码与 reason；新增 trace 单测。
  - SEC-1：server 集成测试补充他租户对属主产品的写操作、试算与版本列表的 BOLA 用例，并核对属主状态不变。

### 2.5 遗留问题与后续事项

- 待设计负责人确认：2.2 所列两处超出 §19 T3 文件归属的修改（T1 迁移集成测试的种子品类断言、`go.mod` / `go.sum`）；确认后在本节登记确认人与依据，是否以勘误补充 §19 由设计负责人决定。

- T5：`ResolveThingModel` / `ResolveStorageSchema` 复用 `ThingModelRepo.GetVersionByNumber` / `GetLedger` 与 `service.StorageSchemaFromLedger`（与 `tsl.published` 载荷同源）；`implemented()` 追加 `InternalService`。
- T7：e2e 覆盖大物模型草稿更新超过 apigw 幂等响应上限后经 `GetThingModelDraft` 确认（第 9.1 节）。
