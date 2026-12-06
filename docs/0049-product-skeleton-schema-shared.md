# 0049 product：服务骨架、全部表结构与共享机制（product T1）

| 项目 | 内容 |
|---|---|
| 编号 | 0049 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) §4、§8、§9.1、§9.2、§9.5、§10、§11、§15、§16、§19（T1）；[0046](0046-product-design-and-contracts.md)；[0047](0047-protocol-tsl-topic.md)；[0048](0048-pkg-product-prerequisites.md)；ADR-0026、ADR-0027、ADR-0028、ADR-0029、ADR-0033、ADR-0034；遗留 L-14、L-16 |

## 一、计划

### 1.1 背景与目标

product 设计（0046）拆分的 T1：建立 `services/product` 模块与可运行的服务骨架，落地第 8.2 节的全部表结构，以及 T2～T5 共用的机制（事务、outbox、审计、错误目录、列表辅助、鉴权、限流器、iam 客户端与权限广播）。T1 合入后二进制可以 `migrate` 与 `serve`，全部 RPC 经鉴权后返回 `UNIMPLEMENTED`；T2～T5 只替换各自的 `register_<domain>.go` 钩子与新增文件。

### 1.2 范围

- 做：
  - 模块与 `go.work`；`cmd/product/main.go`（serve / migrate / version / probe）；`conf`（第 11 节全部配置、校验、`secret` 标签、开发密钥指纹）；`configs/product.yaml`；`deploy/compose/.env.example` 的 product 段。
  - `server`：`server`、`infra`、`wire`、`authorizer`、`components`、`migrate`、`tracing`；五个 `register_<domain>.go` 桩（category、product、thing_model、topic_class 注册 `Unimplemented*Server`；internal 注册 `UnimplementedInternalServiceServer`）。
  - 迁移（版本段 `2026120601xxxx`）：第 8.2 节全部表、RLS（含路由表的读取 / 写入策略）、COMMENT、品类树种子（不带模板）、`mq_outbox` / `mq_inbox`、`tenant_data_key`（`pkg/dekstore.Migration`）、路由表的列级 GRANT。
  - `biz`：`errors.go`（全部 `ProductErrorReason` 哨兵与公共原因）、`ports.go`（Transactor、EventPublisher、Auditor、Clock、IDGenerator、RateLimiter、列表查询类型、平台租户）、`events.go`（三种领域事件）、`generate.go` 与 `mock/mock_ports.go`。
  - `data`：`data.go`（Transactor）、`outbox.go`、`auditor.go`、`dek.go`、`listing.go`、`metrics.go`（第 15 节全部业务指标）。
  - `service`：`errors.go`（中英文模板）、`fieldmask.go`、`filter.go`（+ fuzz）、`paging.go`、`etag.go`、`principal.go`、`auditcodec.go`。
  - `internal/testutil`：建库、迁移、签内部令牌。
  - 测试：conf 单测（指纹与 `.env.example` 双向一致、compose 注入在开发环境通过且在生产环境被拒）；biz / service / data 单测；迁移与 RLS 集成测试（含路由表写入策略与列级 GRANT）；`server` 装配集成测试（`Serve` 就绪、全部 RPC 返回 `UNIMPLEMENTED` 且鉴权生效）。
- 不做：任何业务用例与 GORM 模型（T2～T5）；`pkg/productclient`（T5）；apigw 后端登记与 iam 目录（T6）；compose 服务、NATS 授权、可观测资产（T7）；`device` 客户端配置（device 首个实现任务，D13）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph server["server（组合根）"]
    INFRA["infra：PG（业务池 + DEK 池）、NATS、KMS、密钥集、iam 客户端"]
    WIRE["wire：wireCtx（tx、events、auditor、codec、pager、限流器、grpc）"]
    REG["registers：category / product / thing_model / topic_class / internal 桩"]
    COMP["components：outbox relay（leader outbox.product）、iam 权限广播"]
  end
  INFRA --> WIRE --> REG
  WIRE --> COMP
  WIRE -->|"Authorizer"| CA["authz.CallerAuthorizer：USER / APP → authz（iamclient）；SERVICE → internal.callers"]
```

- **鉴权**：`authz.New(iamclient, WithStrictServiceScopes(), WithMetrics, WithClock)` 处理 USER / APP；`authz.NewCallerAuthorizer` 按 `internal.callers` 放行 SERVICE，方法全名取自 `InternalService_ServiceDesc`，回调计入 `iot_product_internal_calls_total`，`Series()` 预置拒绝序列。iam 客户端以 product 服务身份调用（`iamclient.NewTokenSource`，受众 `iot-internal-iam`，签名密钥为 `service_token`）。
- **事件编码**：`data.EventPublisher` 直接编码 `ProductChanged`、`ProductDeleted`；其他载荷（`TslPublished`，携带 `*tsl.Ledger`）交给注入的编码注册表（`service.Codec`），T3 在 `register_thing_model.go` 注册 `tsl.Ledger → StorageSchema` 的转换（转换在 service 层，第 16 节）。审计前后值使用同一种注册表的另一个实例。
- **限流器**：`biz.RateLimiter`（按租户 `Allow`），由 server 把 `ratelimit.Local` + `ratelimit.Instrument`（`product_tsl_compute`、`product_tsl_publish`）适配为该端口，放入 `wireCtx`。
- **DEK 池**：DEKStore 使用由 `db` 配置另开的小连接池（`MaxConns=4`、`MinConns=0`），不加入业务事务；P1 没有平台任务，不配置平台连接池。
- **迁移**：SQL 文件建表、索引、RLS 与注释；Go 迁移负责 `mq_outbox` / `mq_inbox`、`tenant_data_key`（含平台策略与平台账号 SELECT）与引用角色名的路由表列级 GRANT（`REVOKE UPDATE, DELETE, TRUNCATE` 后只授予 `UPDATE (deleted_at, updated_at, updated_by)`）。
- **配置**：受众 `iot-internal`（`principal_token`）；`internal.callers` 只能出现四个内部权限码，`product:productSecret:verify` 只能授予 `device`；开发密钥指纹覆盖 `.env.example` 中 product 使用的 PG 口令、NATS 口令、KEK 与分页密钥。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 `services/product` 模块（加入 `go.work`；archcheck 按 `services/*` 归类，无需改矩阵） |
| API / proto | 无（使用 0046 冻结的 proto） |
| 数据库 / 迁移 | 库 `iot_product`：新增第 8.2 节全部表、RLS、COMMENT、品类树种子与 GRANT |
| 事件契约 | 无变化（编码 0046 已登记的三种事件） |
| 配置 / 部署 | 新增 `configs/product.yaml`、`.env.example` 的 product 段（端口、NATS 口令、KEK、分页密钥）；compose 服务由 T7 接入 |

### 1.5 风险与回滚

- 表结构一次性建全，之后只能新增迁移（T2～T5 按版本段新增，不改已合入的迁移）：由迁移集成测试逐表核对 COMMENT、RLS 与约束。
- 路由表写入策略与列级 GRANT 若写错，会让他租户改写路由：集成测试覆盖他租户插入 / 更新被拒、应用账号不能删除、不能改键与所属租户。
- 回滚：删除模块与 `go.work` 条目、还原 `.env.example`；服务尚未部署。

### 1.6 验证方式

- `services/product` 模块：`go test -race -shuffle=on ./...`；`go test -race -tags integration ./...`（迁移、RLS、装配）；`golangci-lint run`；fuzz `FuzzParseFilter` ≥ 60s。
- `make tidy`、`make lint-arch`、`make docs-lint`；门禁阶段 `make ci`、`make test-integration`、`make cover-diff`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `go.work` | 加入 `./services/product`（archcheck 按 `services/*` 归类，依赖矩阵与 AGENTS.md §3.1 无需改动） |
| 修改 | `deploy/compose/.env.example` | product 段：`IOT_PRODUCT_GRPC_PORT`、`IOT_PRODUCT_ADMIN_PORT`、`IOT_NATS_PRODUCT_PASSWORD`、`IOT_PRODUCT_PAGINATION_KEY`、`IOT_PRODUCT_KEK` |
| 新增 | `configs/product.yaml` | 本地示例配置（不含口令；登记 `apigwdev1`、`devicedev1`、`datadev1` 的验签策略与 `productdev1` 服务身份） |
| 新增 | `services/product/go.mod`、`go.sum` | 模块（replace `api`、`pkg`、`protocol`；未引入新的第三方依赖，均为工作区已有依赖） |
| 新增 | `services/product/cmd/product/main.go` | `cli.Execute`：serve / migrate / version / probe |
| 新增 | `services/product/conf/conf.go`、`conf_test.go` | 第 11 节全部配置、默认值、取值范围与白名单校验、`secret` 标签、`DevSecretFingerprints`；单测含指纹与 `.env.example` 双向一致、compose 注入在开发环境通过且在生产环境被拒 |
| 新增 | `services/product/server/{server,infra,wire,authorizer,components,migrate,tracing}.go` | 组合根、基础设施（业务池 + DEK 池、NATS、KMS、验签与服务身份密钥集、iam 客户端）、公共装配（`wireCtx`、编码注册表、按租户限流器）、调用方白名单、outbox relay 与 iam 权限广播、迁移入口、业务 span |
| 新增 | `services/product/server/register_{category,product,thing_model,topic_class,internal}.go` | 五个桩：注册 `Unimplemented*Server` |
| 新增 | `services/product/server/{authorizer,infra,tracing,wire}_test.go`、`server_integration_test.go` | 单测：拒绝序列预置、DEK 池配置派生、span 属性、限流适配；装配集成测试（见 2.3） |
| 新增 | `services/product/internal/biz/{errors,ports,events}.go`、`ports_test.go`、`mock/mock_ports.go` | 19 个 `ProductErrorReason` 哨兵与公共原因、共享端口与列表类型（含 mockgen 指令）、三种领域事件 |
| 新增 | `services/product/internal/data/{data,outbox,auditor,dek,listing,metrics}.go` 及各自的 `_test.go`、`data_integration_test.go` | Transactor、事件与审计写入、DEKStore 装配、列表辅助、第 15 节全部业务指标；迁移、COMMENT、RLS、路由表写入策略与列级 GRANT 的集成测试 |
| 新增 | `services/product/internal/data/migrations/migrations.go`、`migrations_test.go`、`2026120601{01,02,03,04,05,06}00_*.sql` | 第 8.2 节全部表、索引、约束、RLS、COMMENT、品类树种子；Go 迁移：`mq_outbox` / `mq_inbox`、`tenant_data_key`、路由表列级 GRANT、版本表只插入、品类表不能物理删除 |
| 新增 | `services/product/internal/service/{errors,fieldmask,filter,paging,etag,principal,auditcodec}.go` 及各自的 `_test.go` | 中英文消息、update_mask（含按叶子展开的 `ResolveLeafMask`）、AIP-160 过滤（含 fuzz）、分页、etag、调用方与资源名解析、编码注册表 |
| 新增 | `services/product/internal/testutil/testutil.go` | 建库、迁移、内部令牌签发方 |
| 新增 | `docs/0049-product-skeleton-schema-shared.md` | 本记录 |

### 2.2 与计划及设计的偏差

- **编码注册表**：设计第 16 节写 `AuditCodec`；实现为通用的 `service.Codec`（`NewCodec`、`Register`、`Encode`），装配两个实例：审计前后值与事件载荷。原因：`tsl.published` 的存储 schema 转换在 service 层（T3 的 `convert_storage_schema.go`），而 `data/outbox.go` 与 `wire.go` 只归 T1，需要一个注册点让 T3 在 `register_thing_model.go` 中登记 `biz.TslPublished` 的编码；`ProductChanged`、`ProductDeleted` 由 data 层直接编码。`biz.TslPublished` 携带 `*tsl.Ledger`。
- **T1 依赖 P-C1**：第 19 节的依赖图只有 `PC2 --> T1`；`biz/events.go` 的 `TslPublished.Ledger` 为 `*tsl.Ledger`，T1 因此引用 `protocol/tsl`（P-C1）。P-C1 已合入（16ab477），不影响任务顺序。
- **`biz.RateLimiter` 端口**：设计第 16 节列出的共享端口之外，在 `biz/ports.go` 增加按租户的限流端口（biz 不能引用 `pkg/ratelimit`），由 server 把 `ratelimit.Local` + `Instrument` 适配为该端口（`product_tsl_compute`、`product_tsl_publish`）。
- **DEK 连接池**：第 11 节没有 `db_dek` 配置键；DEK 池由 `db` 配置派生（`server.dekPoolConfig`）：`max_conns` 固定为 4、`min_conns` 置 0（按需建立），其余设置沿用 `db`，独立于业务池，不加入业务事务。`min_conns` 不沿用业务池，否则 `db.min_conns` 取 5～`max_conns` 的合法值会让 DEK 池配置非法、服务无法启动。第 12 节的 PG 连接估算因此变为 2 副本 × (app 20 + DEK 4 + migrator 2) ≈ 52。
- **mockgen 指令位置**：设计第 19 节把 `biz/generate.go` 列入 T1；按 TEST-18，指令改写在接口所在的 `biz/ports.go`，不再保留 `generate.go`。T2～T5 在各自的 `<domain>_ports.go` 中写指令、生成 `mock/mock_<domain>.go`，不需要修改 T1 的文件。
- **路由表墓碑由数据库保证不可撤销**：设计第 8.3 节与 ADR-0034 的 `rls_product_key_route_update` 的 `USING` 与 `WITH CHECK` 只要求 `owner_tenant_id` 等于事务租户；实现收紧为 `USING (… AND deleted_at IS NULL)`、`WITH CHECK (… AND deleted_at IS NOT NULL)`，使插入后唯一允许的更新是写墓碑：不写墓碑的更新被拒绝，已有墓碑的行对更新不可见（不能清除或改写墓碑）。与 ADR-0034「删除只写墓碑、键永不复用」一致，是更严格的实现。
- **品类表不能物理删除**：`product_category` 依赖含已删除行的唯一索引保证编码不复用（第 8.2 节）。默认权限会授予应用账号 `DELETE`，Go 迁移因此 `REVOKE DELETE, TRUNCATE ON product_category`，删除只能是软删除；种子迁移的 down 由迁移账号执行，不受影响。
- **过滤解析只按 ASCII 空白切分**：从 iam 复制的解析器把单字节转成 rune 判断空白，多字节 UTF-8 字符的后续字节（如 Å 的 0x85、à 的 0xA0）会被当作空白截断，得到非法 UTF-8 的值；product 版本改为只认 ASCII 空白并加入回归用例，fuzz 断言合法 UTF-8 输入不会产生非法的值。iam 的同一缺陷未在本任务修改（文件归属），见 2.4。
- **数据库约束比设计表格更具体**：`product` 增加「已发布须有物模型版本」「发布时间与状态一致」的 CHECK（与 proto「开发中为空」一致）；草稿、版本与品类模板的文档大小（≤ 512 KiB）与摘要格式 CHECK；`product_tsl_version` 撤销应用账号的 UPDATE、DELETE、TRUNCATE（第 8.2 节「只插入」）。
- **配置默认值**：`iam.timeout` 默认 1s（第 13 节）；`nats.user` 默认 `product`。
- **`.env.example`**：NATS 口令 `IOT_NATS_PRODUCT_PASSWORD` 放在 product 段（`deploy/nats` 的独立授权由 T7 接入）；另加 product 的 gRPC 与管理端口供 T7 的 compose 使用。已有本地 `.env` 的开发者执行 `make env` 时会被提示补充这些变量。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `make test-integration`（全部模块） | 通过，无失败用例 |
| `make ci`（lint、docs-lint、`-race` 单测、test-scripts、cover-check、cover-diff、secrets） | 通过：各模块 golangci-lint 0 issues，buf lint、archcheck、actionlint、`lint-tidy` 通过；Mermaid 258 个图校验通过；product 覆盖率 conf 100%、biz 100%、data 98.8%、service 98.8%；变更行覆盖率 92.41%（1059/1146，合并单元与集成测试，基线 `main`）；gitleaks 无泄漏 |
| `cd services/product && go test -race -count=1 -tags integration -v ./internal/data/ ./server/` | 通过：迁移类 `TestSchemaCommentsAndRLS`、`TestSeedCategories`、`TestRLSIsolation`、`TestRouteTableWritePolicyAndGrants`、`TestProductConstraints`、`TestThingModelVersionAppendOnly`、`TestMigrateDownAndUp`、`TestEventsAuditAndEnvelope`；装配类 `TestServeAllRPCsUnimplementedAndAuthorized`、`TestComponentsOutboxRelayAndBroadcast`、`TestMigrateAndConfigFailures`、`TestRegisterFailsFast` |
| 上述集成测试覆盖的场景 | 迁移在空库成功、down 到 0 后可重新 up；全部表与列有 COMMENT；租户表 RLS 隔离与「省略租户条件仍隔离」；路由表他租户不能插入或更新、所属租户可写墓碑、不能改键 / 所属租户 / 产品 ID、不能删除与清空、`ON CONFLICT DO NOTHING` 冲突不中止事务；版本表只插入；品类种子；outbox / 审计同事务与回滚；信封加密与 DEK 表；`Serve` 就绪、33 个 RPC 经鉴权后返回 `UNIMPLEMENTED`，无令牌、主体类型、权限码、未登记服务与白名单外方法均被拒绝并计数，iam 以 product 服务身份调用；outbox relay 与 iam 权限广播运行 |
| `go test -run '^$' -fuzz FuzzParseFilter -fuzztime 60s ./internal/service/` | 通过（约 510 万次执行） |
| `golangci-lint fmt --diff ./...`、`golangci-lint run --build-tags integration ./...`（product 模块） | 无格式差异；0 issues |
| `make tidy` | 无差异 |
| iam、apigw 的 `go test ./conf/` | 通过（`.env.example` 新增变量不影响其指纹比对） |

评审：共 8 条发现，全部处理，无驳回。

- 2 条确认问题已修正：DEK 池沿用业务池 `min_conns` 可能导致配置非法（改为 `dekPoolConfig` 派生并加表驱动单测）；多场景测试未按 TEST-09 写成表驱动子测试（全模块改为 `t.Run` 子测试，单测并行）。
- 6 条 minor：2 条与 DEK 池问题同源，一并修正并记录连接估算；T1 依赖 P-C1 记为偏差；mockgen 指令移入 `biz/ports.go`；路由表更新策略收紧为只能写墓碑；品类表撤销 `DELETE`、`TRUNCATE`。后两项均有集成用例覆盖，偏差见 2.2。

### 2.4 遗留问题与后续事项

- iam `internal/service/filter.go` 有同样的多字节字符截断问题，随 P-N-6（抽取公共列表辅助）一并修正，或在 iam 的下一个改动中修正。
- T2～T5：在各自的 `register_<domain>.go` 中替换桩，并向 `auditCodec` / `eventCodec` 注册编码（T3 注册 `biz.TslPublished` → `TslPublishedPayload`）；新增迁移按版本段新建文件；mockgen 指令写在各自的 `biz/<domain>_ports.go` 中。
- 设计第 8.3 节、第 12 节与第 19 节的文字（路由表更新策略、PG 连接估算、T1 文件归属中的 `biz/generate.go`）与实现有上述差异，下次修订 product 设计文档时同步。
- T7：compose 接入（`IOT_NATS_PRODUCT_PASSWORD` 对应 `deploy/nats` 的 `PRODUCT_PERMISSIONS`、`IOT_PRODUCT_KEK` 对应 `product_kek` secret）、看板与告警。
