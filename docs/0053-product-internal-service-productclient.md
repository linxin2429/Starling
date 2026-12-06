# 0053 product：内部接口、广播与 pkg/productclient（product T5）

| 项目 | 内容 |
|---|---|
| 编号 | 0053 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) G2、G3、G6、D2、D11、§6.3、§6.4、§9.2、§10、§12、§15、§16、§17、§19（T5）；[设备协议](protocol/device-protocol-v1.md) §2.6（TV-4）；[0046](0046-product-design-and-contracts.md)；[0048](0048-pkg-product-prerequisites.md)；[0051](0051-product-thing-model.md) §2.2、§2.5；[0052](0052-product-topic-class.md) §2.5；ADR-0026、ADR-0027、ADR-0033、ADR-0034 |

## 一、计划

### 1.1 背景与目标

product 设计第 19 节拆分的 T5：在 T1～T4 之上实现 `InternalService` 的四个方法（`ResolveProductConfig`、`ResolveThingModel`、`ResolveStorageSchema`、`VerifyProductSignature`），替换 T1 的桩；交付下游使用的 `pkg/productclient`（内部接口客户端、进程内缓存、`dom.product.product.changed` 广播订阅组件，第 6.3 节、ADR-0033）。

验收（§19 T5）：G6；G2 中「重置后旧签名 `VerifyProductSignature` 返回 `valid=false`」；G3 中「`ProductConfig` 的配置项已填充默认值」；内部接口基准测试的 P99 记入本记录。

同时处理前序遗留：

- 0051 §2.2、§2.5：T3 超出 §19 文件归属的两处修改（`internal/data/data_integration_test.go` 的 `TestSeedCategories` 断言、`services/product/go.mod` / `go.sum` 中 `pkg/tdx` 的间接依赖）已经设计负责人确认，在设计文档 §19 补一条勘误。确认登记（0051 已提交、不再修改，以本条为准）：

  | 项目 | 内容 |
  |---|---|
  | 确认人 | product 设计负责人（设计文档负责人栏「product 设计者」） |
  | 确认时间 | 2026-12-06，随 T5 任务下达 |
  | 依据 | T5 的任务定义写明这两处修改「已经设计负责人确认（见 0051 §2.5）」，并要求在 §19 补勘误、记入本记录；修改内容已核对提交 1519ef1 的 `go.mod` 与 `data_integration_test.go` 差异 |
  | 结论 | 两处修改保留，§19 并行约束之后补勘误，T3 的文件归属以勘误为准 |

- 0051 §2.5、0052 §2.5：`ResolveThingModel` / `ResolveStorageSchema` 复用 `ThingModelRepo.GetVersionByNumber` / `GetLedger` 与 `service.StorageSchemaFromLedger`；`ResolveProductConfig` 复用 `TopicClassRepo.ListTopicClasses`；`implemented()` 追加 `InternalService`。

### 1.2 范围

- 做：
  - biz：`internal_ports.go`（路由表读取端口 `RouteResolver`、签名校验指标端口）与 mockgen 生成的 `mock/mock_internal.go`；`internal_usecase.go`（四个用例）与表驱动单测。
  - data：`internal_route.go`（在 `db.TenantOptional()` 只读事务中按 `productKey` 读取路由表，墓碑视为不存在）与集成测试。
  - service：`internal.go`（`InternalService` 结构体、请求解析与 proto 转换）与单测。
  - server：`register_internal.go` 替换 T1 桩；`register_internal_integration_test.go`（经 gRPC 走通四个方法、G2 / G3 / G6 的验收用例、`internal.callers` 计数、内部接口基准测试）；`server_integration_test.go` 的 `implemented()` 追加 `InternalService`。
  - `pkg/productclient`：`Client`（以本服务身份调用 `InternalService`，出站前清除上游主体令牌，按 §9.2 设置超时）、`Cache`（第 6.3 节全部语义）、`Broadcast`（基于 `pkg/mq/broadcast`，组件名 `product-broadcast`、指标子系统 `productclient`）及单测（pkg 覆盖率 ≥ 80%）。
  - 设计文档 §19 勘误（见 1.1）。
- 不做：下游服务（device、connector 等）接入 `productclient`（各服务自己的任务）；apigw 与 iam 目录（T6）；部署、看板、告警、`observability.md` 指标登记与 e2e（T7）；动态注册运行链路（P4）。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant DN as 下游副本（pkg/productclient）
  participant S as InternalService（service）
  participant B as biz（InternalUsecase）
  participant D as data（PostgreSQL 主库）
  participant K as Envelope
  DN->>S: ResolveProductConfig(product_key)
  S->>B: ResolveConfig
  B->>D: TenantOptional 只读事务读 product_key_route（墓碑视为不存在）
  B->>D: REPEATABLE READ 只读事务：产品行 + Topic 类（同一快照）
  B-->>DN: ProductConfig（revision、默认值已填充、Topic 类按 path 升序）
  DN->>S: VerifyProductSignature(pk, dn, et, n, sign)
  B->>D: 路由表定位租户；快照读产品与密文
  B->>K: 事务外解密 productSecret
  B->>B: HMAC-SHA256("register\npk\ndn\net\nn") 小写十六进制，常量时间比较
  B-->>DN: valid=false / PRODUCT_DYNAMIC_REGISTRATION_DISABLED / valid=true
```

- **ResolveProductConfig**：按 `productKey` 时先经路由表定位租户与产品（`TenantOptional` 只读事务，ADR-0034），再在该租户的 `InSnapshot`（REPEATABLE READ 只读）中读产品行与 Topic 类；按（租户, 产品 ID）时直接进入快照。不存在、已删除或路由已有墓碑统一 `PRODUCT_NOT_FOUND`。配置的默认值在 data 回读时已补齐（第 5.2 节）。
- **ResolveThingModel**：快照中读产品；未发布 `PRODUCT_TSL_NOT_PUBLISHED`；`version=0` 取产品的 `thing_model_version`，大于它返回 `PRODUCT_TSL_VERSION_NOT_FOUND`（metadata `product_id`、`version`）；读出时已核对摘要（T3 的仓储），原样返回存储字节；`publish_time` 为版本的创建时间。
- **ResolveStorageSchema**：快照中读产品与台账，未发布 `PRODUCT_TSL_NOT_PUBLISHED`；台账版本须等于产品的 `thing_model_version`（不一致为数据损坏，返回 INTERNAL）；经 `service.StorageSchemaFromLedger` 转换，与 `tsl.published` 载荷同源。
- **VerifyProductSignature**：路由表定位 → 快照读产品与密文 → 事务外解密（失败 `UNAVAILABLE`）→ 按协议拼接待签名串，`hmac.Equal` 比较；不存在、已删除与签名错误一律 `valid=false`；签名正确但未开启动态注册返回 `PRODUCT_DYNAMIC_REGISTRATION_DISABLED`；结果计入 `iot_product_signature_verifications_total{result}`。重置密钥后旧密钥的签名自然失效（G2）。
- **调用方计数**：T1 的调用方白名单 Authorizer 已对放行与拒绝计数（`iot_product_internal_calls_total`），本任务在装配集成测试中核对真实调用的计数。
- **pkg/productclient**（第 6.3 节、第 16 节）：
  - `Client`：`Dial` / `New` / `Close`；每次调用以 `principal.WithToken(ctx, "")` 清除上游令牌，改用本服务的服务令牌（受众 `iot-internal`）；`ResolveThingModel` 超时 2s，其余 1s（与调用方已有的更短 deadline 取较小者）。
  - `Cache`：配置按 `productKey` 与（租户, 产品 ID）两类键缓存；物模型按（租户, 产品, 版本）缓存、按条目数与字节数（`MaxThingModelBytes`，默认 64 MiB）淘汰并核对 SHA-256。每类键记录已观测的最大 `revision` 与最近的 `change`（有界 LRU，容量不小于配置缓存）。读取：条目未过期且 `revision` 不小于已观测值即命中，待复核的条目在 TTL 内照常命中。回源：同一键 singleflight 合并，每个等待方只受自己 ctx 约束，回源 goroutine 受 `LoadTimeout`（默认 3s）约束；每次回源前记下该键的已观测值，结果小于当前已观测值时不写入并重新回源；重新回源的结果仍小于「该次回源开始时」的已观测值才以权威结果为准、重置已观测值并计数 `iot_productclient_revision_regressions_total`，结果不小于开始时的值、只是回源期间又到达更大广播的属于连续写入的正常竞态，继续重新回源，共 3 次仍如此时把结果返回给调用方、不写缓存；回源期间复核代数变化时写入并标记待复核；`PRODUCT_NOT_FOUND` 在已观测最近变化不是 `CHANGE_DELETED` 时不写负缓存，否则负缓存 ≤ 30 秒，负缓存使用独立容量（`MaxNegativeEntries`，默认 2000）的 LRU。TTL 默认 5 分钟，± 10% 抖动。`MarkStale` 只递增复核代数并把全部条目标记待复核（不清除已观测 revision）；`Run`（app.Component）在有待复核条目时按限速（默认 50 次/秒）逐个回源刷新，结果计入 `iot_productclient_refreshes_total{result}`，没有时等待信号，不做空轮询。
  - `Broadcast`：`NewBroadcast` 以组件名 `product-broadcast`、子系统 `productclient` 创建 `pkg/mq/broadcast` 组件；处理器解码 `iot.product.product.changed.v1`（`DomainEvent` 的 `aggregate_id` 为产品 ID），把两类键的已观测 revision 提升到事件值并删除更小的条目，`CHANGE_CREATED` 清除负缓存；`revision` 未变大返回 `broadcast.ErrIgnored`；`Reset` 调用 `MarkStale`。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | product：`InternalService` 由桩替换为真实实现 |
| API / proto | 无（使用 0046 冻结的 proto） |
| 数据库 / 迁移 | 无新迁移；新增对 `product_key_route` 的只读查询（`TenantOptional` 事务） |
| 事件契约 | 无新增；`pkg/productclient` 订阅 `dom.product.product.changed`（ADR-0033 已登记） |
| 配置 / 部署 | product 无配置变化；`pkg/productclient` 的选项（容量、TTL、负缓存、复核限速）由下游服务装配时给出，默认值见第 6.3 节 |

### 1.5 风险与回滚

- 内部接口只读主库，回源量由下游缓存与广播控制（第 12 节）；本任务以基准测试记录单实例延迟，P5 压测确认。
- `productclient` 尚无调用方，行为由单测守护；下游接入时按第 6.3 节验收。
- 回滚：服务尚未部署，回滚本提交即恢复为桩；`pkg/productclient` 为新包，无调用方。

### 1.6 验证方式

- `services/product`：`go test -race -shuffle=on ./...`；`go test -race -tags integration ./...`；`golangci-lint run --build-tags integration ./...`；内部接口延迟 `IOT_PRODUCT_LATENCY=1 go test -count=1 -tags integration -run TestInternalLatency -v ./server/` 记录 P99（见 2.2）。
- `pkg`：`go test -race -shuffle=on ./productclient/...`，覆盖率 ≥ 80%；`golangci-lint run ./productclient/...`。
- 门禁阶段：`make ci`、`make test-integration`、`make cover-diff`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/product/internal/biz/internal_ports.go` | `ProductRoute`、`RouteResolver`（按 productKey 定位租户与产品，墓碑视为不存在）、`InternalMetrics`（含 mockgen 指令） |
| 新增 | `services/product/internal/biz/mock/mock_internal.go` | `make gogen` 生成 |
| 新增 | `services/product/internal/biz/internal_usecase.go` | `InternalUsecase`：`ResolveConfig`（路由定位 + `InSnapshot` 读产品与 Topic 类，核对产品行 productKey 与路由一致）、`ResolveThingModel`（未发布 / 版本号大于最新）、`ResolveStorageSchema`（台账版本须等于产品物模型版本）、`VerifySignature`（事务外解密、`hmac.Equal`、结果计数）；导出 `RegisterSignature` 与 `SignatureResult*` 常量 |
| 新增 | `services/product/internal/biz/internal_usecase_test.go` | 表驱动单测：两种查找键、同一快照、错误分支；版本选择与 metadata；台账版本不一致；签名的 TV-4 向量、签名错误、重置后旧签名、大写十六进制、未开启动态注册、productKey 不存在与产品已删除（valid=false 且计为 invalid）、解密失败（UNAVAILABLE 且不计数）、依赖错误原样返回 |
| 新增 | `services/product/internal/data/internal_route.go` | `RouteReader`：`db.TenantOptional()` + `db.ReadOnly()` 事务内读取路由表 |
| 新增 | `services/product/internal/data/internal_route_integration_test.go` | 无租户 / 他租户 / 所属租户上下文都能读到路由；不存在与墓碑返回 `PRODUCT_NOT_FOUND`（metadata `product_key`）；连接池关闭时返回映射后的错误；`TestResolveConfigSnapshot`：读产品之后、读 Topic 类之前提交的 Topic 类变更不可见，revision 与 Topic 类属于同一快照 |
| 新增 | `services/product/internal/service/internal.go` | `InternalService` 四个方法、`ProductRef` 解析（非法或全零按 `PRODUCT_NOT_FOUND`）、`ProductConfig` 转换（Topic 类复用 `topicClassToProto`，存储 schema 复用 `StorageSchemaFromLedger`） |
| 新增 | `services/product/internal/service/internal_test.go` | 服务单测：完整 `ProductConfig` 转换（默认值、Topic 模板、revision）、非法 `ProductRef`、物模型响应、存储 schema 与事件同源、签名响应（有效 / 无效时其余字段为空 / 未开启） |
| 修改 | `services/product/server/register_internal.go` | 替换 T1 桩为真实装配 |
| 新增 | `services/product/server/register_internal_integration_test.go` | 经 `pkg/productclient` 走通：G3 默认值、Topic 类与 revision、发布前后的物模型与存储 schema（与 outbox 中 `tsl.published` 载荷相同）、他租户隔离、白名单拒绝、缓存经真实接口回源、`internal.callers` 计数；签名流程（G2：重置后旧签名 `valid=false`，关闭动态注册、删除产品、计数）；`TestInternalLatency`（`IOT_PRODUCT_LATENCY=1` 时运行，各方法 500 次，输出 P50 / P99 / 最大值） |
| 修改 | `services/product/server/server_integration_test.go` | `implemented()` 追加 `InternalService` |
| 新增 | `pkg/productclient/client.go` | 包文档与装配示例；`Key`（`ByProductKey` / `ByID`）；`Client`（`Dial` / `New` / `Close`，四个方法清除上游令牌并按方法设置超时） |
| 新增 | `pkg/productclient/cache.go` | `Options` / `DefaultOptions`、`Cache`（配置与物模型缓存、已观测 revision 与按回源开始时的值判定权威回退、独立容量的负缓存、物模型字节上限、`LoadTimeout`、TTL 抖动、复核代数、`Run` 限速刷新，`iot_productclient_revision_regressions_total`、`iot_productclient_refreshes_total{result}`） |
| 新增 | `pkg/productclient/lru.go` | 有界 LRU（自带双向链表，由缓存的互斥锁保护；可选按成本累计限制总量） |
| 新增 | `pkg/productclient/broadcast.go` | `NewBroadcast`（`product-broadcast`、子系统 `productclient`）、`WithRegisterer`、`ChangedHandler` |
| 新增 | `pkg/productclient/{client,cache,lru,broadcast}_test.go`、`broadcast_fuzz_test.go` | 单测与 `FuzzChangedHandler`（见 2.3） |
| 修改 | `docs/design/product.md` | §19 并行约束之后补勘误：T3 修改 `TestSeedCategories` 断言与 `go.mod` / `go.sum` 已经设计负责人确认（确认登记见本记录 1.1，背景见 0051 §2.2、§2.5） |
| 新增 | `docs/0053-product-internal-service-productclient.md` | 本记录 |

### 2.2 与计划及设计的偏差

- **mock 文件**：§19 T5 行的文件归属未列 `internal/biz/mock/mock_internal.go`；按 §19 并行约束「接口与 mock 按子领域分文件」由 `internal_ports.go` 的 mockgen 指令生成。
- **`Cache` 是 app.Component**：第 6.3 节的「限速后台回源」需要一个有退出路径的 goroutine，由 `Cache.Run`（组件名 `product-cache`）承担，下游装配时 `a.Add(cache)`；没有待复核条目时等待唤醒，不轮询。
- **物模型缓存的调用约定**：`Cache.ThingModel` 只接受版本号 > 0（取 `ProductConfig.thing_model_version`），因为「最新版本」会变化、不能按版本缓存；需要最新版本又不缓存时直接用 `Client.ResolveThingModel(…, 0)`。缓存回源时核对版本号与 SHA-256，不一致返回错误且不缓存。
- **NOT_FOUND 回源时删除已缓存的配置**：第 6.3 节只规定是否写负缓存；实现另外在得到 `PRODUCT_NOT_FOUND` 时删除该键已有的正常条目（例如待复核刷新时发现产品已删除且广播丢失），避免继续使用已删除产品的配置。
- **数据一致性断言**：`ResolveConfig` / `VerifySignature` 核对产品行 productKey 与路由一致、`ResolveStorageSchema` 核对台账版本与产品物模型版本一致，不一致返回 INTERNAL（数据损坏，不返回内容）；设计未写明，属于 fail-fast 的补充。
- **内部接口延迟以测试输出记录**：`startServer` 等共享辅助的参数是 `*testing.T`，按并行约束不能改 `server_integration_test.go` 的其他内容，因此以 `TestInternalLatency`（逐次计时、排序取分位数）代替 `Benchmark` 函数，只输出、不对墙钟断言；它只在 `IOT_PRODUCT_LATENCY=1` 时运行（与 `test/spike` 的基准开关做法相同），不随 `make test-integration` 与 `cover-diff` 执行。
- **权威 revision 回退的判定细化**：第 6.3 节写的是「重新回源一次仍小于已观测值即以权威结果为准」，并假定正常情况下重新回源一定不小于已观测值；连续写入时，重新回源期间可能又到达更大的广播，按字面实现会把正常竞态误判为回退（调低已观测值、旧配置缓存一个 TTL、误报告警）。实现改为比较「该次回源开始时」的已观测值：内部接口只读主库，回源开始前已观测到的 revision 必然已提交，结果仍小于它才是回退或伪造；不小于它时继续重新回源，最多 3 次，仍被新广播超过时把结果返回给调用方、不写缓存。正常竞态与回退两种情形都有单测（`TestCacheBroadcastDuringRetry`）。
- **负缓存独立容量**：`productKey` 来自未认证的设备输入，负缓存与正常条目共用 LRU 时，大量不存在的键会挤出热点产品的条目；负缓存改用独立的有界 LRU（`MaxNegativeEntries`）。
- **物模型缓存按字节限制**：单份规范文档最大 512 KiB，只按条目数（2000）限制时每副本最坏约 1 GiB；增加 `MaxThingModelBytes`（默认 64 MiB，不小于 512 KiB），按文档长度累计淘汰。
- **回源超时与刷新计数**：回源 goroutine 不随发起者取消，由 `Cache` 自己的 `LoadTimeout`（默认 3s，覆盖 3 次配置回源与 2s 的物模型回源）约束，不依赖 `Resolver` 实现自带超时；后台刷新结果计入 `iot_productclient_refreshes_total{result="success|error"}`（产品已不存在计为 success），product 不可用导致复核持续失败时可观测。

### 2.3 验证结果

提交门禁（评审修正后的最终代码）：

| 命令 / 检查 | 结果 |
|---|---|
| `make test-integration` | 通过：全部模块 `ok`、无 FAIL；product `server` 包（含 `register_internal_integration_test.go`）51.5s，`internal/data` 15.8s；`TestInternalLatency` 未设开关，按设计跳过 |
| `make ci` | 通过：lint（各模块 golangci-lint 0 issues、错误码 reason 一致、模块架构、actionlint、tidy）、docs-lint（markdownlint 0 issues、Mermaid 262 个图、改动记录命名）、`-race` 单测全部 `ok`（`pkg/productclient` 覆盖率 98.3%）、test-scripts、cover-check（pkg 96.41%、product biz 95.40%）、gitleaks 无泄漏 |
| `make cover-diff`（`make ci` 内，合并集成覆盖率） | 变更行覆盖率 98.29%（631/642，≥ 80%）；未覆盖行：`broadcast.go` 65-66、`cache.go` 257-259 / 277-278 / 484-485、`register_internal.go` 16-17（信封加密器为空的错误分支）；`internal_ports.go` 只有接口声明，无语句 |

开发阶段：

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/product && go test -race -shuffle=on -count=1 ./...` | 通过 |
| `cd services/product && go test -race -count=1 -tags integration -coverpkg=./... ./...` | 通过；新增文件覆盖率：biz `internal_usecase.go`、data `internal_route.go`、service `internal.go` 各函数 100%，`register_internal.go` 83.3%（信封加密器为空的错误分支） |
| `cd services/product && golangci-lint run --build-tags integration ./...`、`golangci-lint run ./...` | 0 issues |
| `cd pkg && go test -race -shuffle=on -count=5 -cover ./productclient/` | 通过（评审修正后），覆盖率 98.3% |
| `cd pkg && go test -run '^$' -fuzz FuzzChangedHandler -fuzztime 60s ./productclient/` | 约 318 万次执行无失败；评审修正后再跑 30s，约 113 万次无失败 |
| `cd pkg && golangci-lint run ./productclient/...` | 0 issues |
| `GOWORK=off go mod tidy -diff`（product、pkg） | 无差异 |
| `make lint-arch`、`make docs-lint` | 通过（Mermaid 262 个图） |

**内部接口延迟**（`IOT_PRODUCT_LATENCY=1 go test -count=1 -tags integration -run TestInternalLatency -v ./server/`，不带 `-race`；单实例，gRPC 经本机回环、PostgreSQL 17 容器，WSL2，每个方法顺序调用 500 次）：

| 方法 | P50 | P99 | 最大值 |
|---|---|---|---|
| `ResolveProductConfig`（productKey，含路由表查询） | 3.32ms | 4.06ms | 7.92ms |
| `ResolveProductConfig`（租户 + 产品 ID） | 2.30ms | 2.78ms | 3.14ms |
| `ResolveThingModel`（水泵模板，7 个属性） | 2.28ms | 2.68ms | 3.05ms |
| `ResolveStorageSchema` | 2.26ms | 2.61ms | 3.24ms |
| `VerifyProductSignature`（含解密，DEK 已缓存） | 3.67ms | 4.15ms | 4.60ms |

均低于 G6 的设计目标 P99 < 20ms；并发与生产规模由 P5 压测确认。

### 2.4 评审情况

第 1 轮评审（1 个 major、8 个 minor；T5-COR-01 与 T5-SEC-1 同一根因、合并处理）：除 T5-STD-04 保留为遗留项（写明负责任务）外全部修正，无驳回；修正后经 `make test-integration` 与 `make ci` 门禁通过（见 2.3）。

| 编号 | 处理 |
|---|---|
| T5-COR-01（major）、T5-SEC-1 | 修正：按回源开始时的已观测值判定权威回退，见 2.2；新增 `TestCacheBroadcastDuringRetry` |
| T5-COR-02 | 修正：确认登记写入 1.1，勘误改为引用本记录 |
| T5-STD-01 | 修正：新增 `iot_productclient_refreshes_total{result}` |
| T5-STD-02 | 修正：新增 `Options.LoadTimeout`，配置与物模型回源都受它约束；`Resolver`、`Run` 注释写明回源 goroutine 的最长存活时间 |
| T5-STD-03 | 修正：错误原因取自生成的 `ProductErrorReason` 枚举 |
| T5-STD-04 | 保留为遗留项，见 2.5（写明负责的任务） |
| T5-STD-05 | 修正：`TestInternalLatency` 由环境变量开关，1.6 的命令改为实际使用的命令 |
| T5-SEC-2 | 修正：负缓存独立容量，新增 `TestCacheNegativeIsolated` |
| T5-SEC-3 | 修正：物模型缓存按字节限制，新增 `TestLRUCost` 与 `TestCacheThingModelCapacity` 的字节用例 |

### 2.5 遗留问题与后续事项

- `pkg/productclient` 加入 `.golangci.yml` depguard 的 biz 禁止清单与 `docs/standards/layering.md` §5.1（LAY-22）的包列表（与 `pkg/iamclient` 相同，它封装了 gRPC 与 NATS）：不在 §19 T5 的文件归属内，本任务未修改；由第一个接入 `productclient` 的下游服务任务（device，P1）在接入前同步修改这两个文件，在此之前没有 biz 层可能 import 它。
- 下游服务（device P1；connector、processor、command、data P2）接入时：装配 `Client`、`Cache`（`a.Add`）与 `NewBroadcast`，并在 product 的 `principal_token.keys` 与 `internal.callers` 登记（第 18 节）。
- T7：`iot_productclient_*` 指标（含本任务新增的 `iot_productclient_refreshes_total{result}`）与告警 `IotProductClientRevisionRegression` 登记到 `docs/standards/observability.md` 与规则文件；e2e 场景覆盖内部接口。
- 设计负责人：第 6.3 节「权威 revision 回退」一段与 D11 仍写「重新回源一次仍小于已观测值」，与 2.2 所述的实现细化（按回源开始时的已观测值判定、连续写入时最多 3 次）不一致，建议以勘误更新；不在本任务的文件归属内，未修改。
