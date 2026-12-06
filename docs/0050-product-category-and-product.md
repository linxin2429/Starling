# 0050 product：品类、产品与配置（product T2）

| 项目 | 内容 |
|---|---|
| 编号 | 0050 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) §5.2、§5.3、§5.6、§6.1、§6.5、§6.6、§7.1、§8、§9、§10、§19（T2）；[0046](0046-product-design-and-contracts.md)；[0047](0047-protocol-tsl-topic.md) §2.2、§2.5；[0048](0048-pkg-product-prerequisites.md) §2.5；[0049](0049-product-skeleton-schema-shared.md) §2.2、§2.4；ADR-0028、ADR-0029、ADR-0034 |

## 一、计划

### 1.1 背景与目标

product 设计第 19 节拆分的 T2：在 T1 的骨架与表结构之上实现 `CategoryService` 与 `ProductService` 的全部方法、创建 / 复制产品时的物模型草稿、台账与 Topic 类初始化、租户用量与配额、`product.changed` / `product.deleted` 事件与审计，并交付品类模板与 T3 物模型共用的 proto ↔ `tsl.Model` 转换器与 `ThingModelAuditSummary` 的生成。

同时处理前序任务的遗留：

- 0047 §2.5：品类模板写入时除 `Parse` / `Validate` 外，还以空台账、默认阈值执行 `Ledger.Plan` 且要求 `Errors()` 为空；转换器把 proto 中空的可选 specs 转为 nil，使往返结果与 `ParseCanonical` 一致；设计文档 §5.3、§5.6 按 P-C1 的实际实现修订。
- 0048 §2.5：`.golangci.yml` 的 depguard biz 禁止清单加入 `pkg/dekstore`。
- 0049 §2.2、§2.4：设计文档 §8.3、§12、§19 与 T1 的实际实现一致（路由表更新策略、PG 连接估算、去掉 `biz/generate.go`）。

### 1.2 范围

- 做：
  - biz：`category*.go`（平台租户判定、两级树、模板规范化与校验）、`product*.go`（配置默认值、跨字段规则、按叶子合并、状态机、复制、删除、重置与查看密钥、事件与审计、TSL 问题到错误原因的映射）、`usage.go`（配额名与每产品固定开销）、`{category,product}_ports.go` 与 mockgen 生成的 `mock/mock_{category,product}.go`。
  - data：五个 GORM 模型文件（`models_{category,product,thing_model,topic_class,usage}.go`）、`category.go`、`product.go`、`route.go`（`ON CONFLICT` 换键，可注入键生成器）、`secret.go`（base62 拒绝采样生成与信封加密）、`usage.go`（条件 UPDATE 计数）、`product_init.go`（初始化草稿与空台账；复制草稿与 Topic 类）、`device_counter.go`（`noDeviceService`，D13）。
  - service：`category_service.go`、`product_service.go`、`convert_category.go`、`convert_product.go`、`convert_thing_model.go`（proto ↔ `tsl.Model`、`ThingModelAuditSummary`）。
  - server：`register_category.go`、`register_product.go` 替换 T1 的桩，并向审计编码注册表登记品类与产品。
  - `.golangci.yml`：biz 禁止依赖 `pkg/dekstore`；`docs/standards/layering.md` §5.1 同步为由 depguard 强制。
  - `docs/design/product.md`：§5.3、§5.6、§6.1、§8.3、§12、§16、§19 的修订（见 1.3）。
  - 测试：biz 表驱动单测（每条跨字段规则、状态机、配额、查看密钥的审计失败与解密失败等）；service 单测（掩码、protovalidate、转换往返）与 fuzz；data 集成测试（换键、配额边界并发、并发创建 1000 个产品、配置回读、复制、只存密文）；server 装配集成测试（以品类模板创建的产品草稿与模板字节相同、经 gRPC 走通全部方法）。
- 不做：`ThingModelService`（T3，含草稿的后续编辑与发布、标准模板种子）；`TopicClassService`（T4，本任务只在复制时复制 Topic 类行）；`InternalService`（T5）；apigw 与 iam 目录（T6）；部署与 e2e（T7）；device 计数客户端（device 首个实现任务，D13）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph service
    CS["CategoryService"] --> CT["convert_thing_model：proto ↔ tsl.Model"]
    PS["ProductService"] --> MASK["ResolveLeafMask → biz 叶子"]
  end
  subgraph biz
    CU["CategoryUsecase：平台租户、两级树、模板规范化（Marshal + 空台账 Plan）"]
    PU["ProductUsecase：默认值、跨字段规则、状态机、复制、删除、密钥"]
  end
  subgraph data
    R["route：ON CONFLICT 换键（≤ 3 次）"]
    I["product_init：草稿 + 空台账 / 复制草稿与 Topic 类"]
    U["usage：产品数、tsl_bytes 条件 UPDATE"]
    SEC["secret：base62 拒绝采样 + Envelope"]
  end
  CS --> CU
  PS --> PU
  PU --> R & I & U & SEC
```

- **配置的缺省与合并**：biz 的 `AccessConfig` / `RuntimeConfig` 用 `DurationUnset`（-1）表示 proto 中未设置的 Duration（`offline_debounce` 合法取值含 0，不能用 0 表示未设置），枚举 0 与空 `auth_types` 表示未设置，`WithDefaults` 统一补齐默认值。请求与库内回读都先转换为带「未设置」标记的值再补默认值，因此显式掩码中未设置的叶子恢复默认值、旧行缺少的新字段取默认值。`UpdateProduct` 的掩码由 `ResolveLeafMask`（省略掩码时按叶子展开）得到，biz 把路径展开为叶子后逐叶子替换，合并后检查跨字段规则；已发布产品只比较 `access` 的叶子是否变化。
- **品类模板**：service 把 proto 转为 `tsl.Model`，biz 以 `Marshal`（含 `Validate`）得到规范字节，再以空台账、默认阈值执行 `Ledger.Plan`，`Errors()` 非空时按「`PRODUCT_TSL_INVALID` → `INCOMPATIBLE` → `BUDGET_EXCEEDED`」的优先级返回（映射函数 T3 复用）。模板只在创建产品时按存储的规范字节原样写入草稿。
- **创建 / 复制**：事务外生成产品 ID、`productSecret` 并加密（AAD 绑定产品 ID）；事务内按 D6 的顺序：读品类模板（复制时 `FOR SHARE` 源产品）→ 路由表换键插入 → 产品行 → 草稿与空台账（复制时以 `INSERT … SELECT` 复制草稿字节与 Topic 类）→ 事件与审计 → 最后条件更新用量行（产品数 + 1，`tsl_bytes` + 4 KiB + 草稿字节）。
- **删除**：快照读校验状态与 etag → 事务外 `DeviceCounter`（`noDeviceService` 恒为 0）→ 事务内 `FOR UPDATE` 复核、软删除、路由墓碑、两条事件与审计、最后产品数 − 1（`tsl_bytes` 由 P4 saga 退还）。
- **查看密钥**：只读事务读密文 → 事务外解密（失败返回 `UNAVAILABLE`，没有写入）→ 审计事务提交后才返回明文；审计写入或提交失败时事务已回滚，同样返回 `UNAVAILABLE` 且不返回明文（第 6.6 节、proto 契约）。
- **审计值**：产品为 `Product`（不含密钥）；品类为不含模板的 `Category`，模板变化记入 `changed_fields`（模板全文可达 512 KiB，超过审计单值上限，D16）。
- **设计文档修订**：§5.3 写明写入 `prop_ext` 的 struct 属性的 `value_size_exceeded` 由 `Ledger.Plan` 检查（试算与发布时报告，草稿保存不报告）；§5.6 写明 `Plan` 先执行 `Validate`、不通过时 `Next` 为 nil，补充 `MaxIssues`；§8.3 路由表更新策略与 T1 一致（只能写墓碑）；§12 PG 连接估算含 DEK 池；§16、§19 去掉 `biz/generate.go`；§6.1 复制产品的审计旧值为空、`changed_fields` 记 `source:products/{源 ID}`；§19 写明 `server/server_integration_test.go` 的 `implemented()` 由 T2～T5 追加，T1 验收改为「全部 RPC 鉴权生效，桩返回 UNIMPLEMENTED」。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | product：`CategoryService`、`ProductService` 由桩替换为真实实现 |
| API / proto | 无（使用 0046 冻结的 proto） |
| 数据库 / 迁移 | 无新迁移（表结构由 T1 建立）；开始写入品类、产品、路由、草稿、台账、Topic 类（复制）与用量表 |
| 事件契约 | 开始发布 `dom.product.product.changed`、`dom.product.product.deleted` 与 `audit.product.{category,product}.*`（契约 0046 已登记） |
| 配置 / 部署 | 无新增配置；`.golangci.yml` 的 biz 禁止清单增加 `pkg/dekstore` |

### 1.5 风险与回滚

- 配置合并规则复杂（省略掩码、显式叶子、整体替换、已发布锁定）：service 与 biz 单测逐条覆盖第 9.1 节列出的情形。
- 配额与路由键在并发下的正确性：data 集成测试并发写入断言不超额、无重复键。
- 回滚：服务尚未部署，回滚本提交即可恢复为桩。

### 1.6 验证方式

- `services/product`：`go test -race -shuffle=on ./...`；`go test -race -tags integration ./...`；`golangci-lint run --build-tags integration ./...`；fuzz `FuzzThingModelToTSL`、`FuzzThingModelFromTSL` 各 ≥ 60s。
- 门禁阶段：`make ci`、`make test-integration`、`make cover-diff`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/product/internal/biz/{category,category_ports}.go` | 品类用例：平台租户判定（D3）、两级树（上级 `FOR SHARE`）、模板规范化与校验、按掩码更新（模板按摘要比较）、有子品类时拒绝删除；事务与审计在平台租户名下 |
| 新增 | `services/product/internal/biz/{product,product_config,product_usecase,product_tsl,product_ports,usage}.go` | 产品领域模型与用例：配置默认值（`DurationUnset` 表示未设置）、三条跨字段规则、按叶子合并与已发布锁定、状态机、复制、删除、重置与查看密钥；`CanonicalTemplate`、`PlanError`（TSL 问题 → reason 与 metadata，T3 复用）；仓储与端口（含 `UsageRepo.AdjustTSLBytes` 供 T3 使用）；`ProductOverheadBytes`、`Quota` |
| 新增 | `services/product/internal/biz/mock/mock_{category,product}.go` | mockgen 生成（指令在各自的 `_ports.go`） |
| 新增 | `services/product/internal/biz/{helpers,category,product_config,product_tsl,product_usecase}_test.go` | 表驱动单测 |
| 新增 | `services/product/internal/data/models_{category,product,thing_model,topic_class,usage}.go` | 全部 GORM 模型与列清单（T3、T4 使用） |
| 新增 | `services/product/internal/data/{category,product,route,secret,usage,product_init,device_counter}.go` | 品类与产品仓储（配置 protojson 回读忽略未知字段并补齐默认值）、路由表 `ON CONFLICT` 换键（可注入键生成器，冲突计数）、base62 拒绝采样与信封加密、用量条件 UPDATE（拒绝计数与用量比例）、草稿 / 空台账初始化与 `INSERT … SELECT` 复制、`noDeviceService` |
| 新增 | `services/product/internal/data/{product,models_product}_test.go`、`{product,route,usage,product_init,category}_integration_test.go` | 单测（配置编解码、模型列清单、事务外调用、随机串、密钥加解密）与集成测试 |
| 新增 | `services/product/internal/service/{category_service,product_service,convert_category,convert_product,convert_thing_model}.go` 及各自的 `_test.go` | 两个 gRPC 服务；proto ↔ 领域转换；proto ↔ `tsl.Model` 转换与 `ThingModelAuditSummary`（单测 + 两个 fuzz） |
| 修改 | `services/product/server/register_{category,product}.go` | 替换 T1 桩为真实装配，注册品类与产品的审计值编码 |
| 新增 | `services/product/server/register_product_integration_test.go` | 经 gRPC 走通品类与产品全部方法，在库中核对草稿、密钥、路由、用量、事件与审计 |
| 修改 | `services/product/server/server_integration_test.go` | 鉴权矩阵测试改名为 `TestServeAllRPCsAuthorized`：桩断言 `UNIMPLEMENTED`，已实现的方法断言返回业务结果（OK、NOT_FOUND、INVALID_ARGUMENT 等，拒绝 INTERNAL、UNAVAILABLE、UNIMPLEMENTED 与认证鉴权失败；见 2.2） |
| 修改 | `services/product/go.mod` | `protovalidate`、`prometheus/client_model`、`x/sync` 由间接依赖改为直接依赖（测试使用；均为工作区已有依赖，未引入新依赖） |
| 修改 | `.golangci.yml` | depguard biz 禁止清单加入 `pkg/dekstore`（0048 §2.5） |
| 修改 | `docs/standards/layering.md` | §5.1 `pkg/dekstore` 改为由 depguard 强制 |
| 修改 | `docs/design/product.md` | §5.3 写入 `prop_ext` 的 struct 属性的 `value_size_exceeded` 检查位置；§5.6 `Plan` 先执行 `Validate`、`Next` 为 nil 的条件与 `MaxIssues`；§6.1 复制产品的审计语义；§8.2 种子模板与品类写入同样执行空台账 `Plan`；§8.3 路由表更新策略只能写墓碑；§12 PG 连接含 DEK 池；§16 biz 端口与 mockgen 指令位置、`Codec`；§19 T1 去掉 `biz/generate.go`、`AuditCodec` 改为 `Codec`，T1 验收改为「全部 RPC 鉴权生效，桩返回 UNIMPLEMENTED」，并行约束写明 `server_integration_test.go` 的 `implemented()` 由 T2～T5 追加，T3 验收加入空台账 `Plan` |
| 新增 | `docs/0050-product-category-and-product.md` | 本记录 |

### 2.2 与计划及设计的偏差

- **修改 T1 的装配集成测试**：`server/server_integration_test.go` 原归 T1，它断言全部 RPC 返回 `UNIMPLEMENTED`，T2 替换桩后必然失败。修改：`call` 在成功时返回 `OK`；`implemented()` 列出已实现的服务（品类、产品），这些方法断言返回业务结果（OK、INVALID_ARGUMENT、NOT_FOUND、ALREADY_EXISTS、FAILED_PRECONDITION、ABORTED、RESOURCE_EXHAUSTED 之一），装配缺陷导致的 INTERNAL、UNAVAILABLE、UNIMPLEMENTED 与认证鉴权失败都不通过，桩仍断言 `UNIMPLEMENTED`；令牌主体改为平台租户，使品类写方法在鉴权之外的平台租户判定也通过。设计 §19 已把该文件改为 T2～T5 共享（只在 `implemented()` 追加本任务的服务前缀），T1 验收相应改写。
- **品类模板校验使用默认扩展阈值**：按 0047 §2.5，`CanonicalTemplate` 以空台账、`tsl.DefaultTextExtThreshold` 执行 `Plan`，不使用服务配置的 `tsl.text_ext_threshold`（模板是平台级数据，各副本配置可能不同）。以较小阈值部署时，模板中的 struct 可能在产品发布时才因写入 `prop_ext` 而超限，由试算与发布报告。
- **配置的「未设置」表示**：`offline_debounce` 的合法取值含 0，biz 不能用 0 表示未设置，因此用 `DurationUnset`（-1）；请求与库内回读都先保留「未设置」再由 `WithDefaults` 补齐。省略掩码时零值叶子不参与合并（`ResolveLeafMask`）；显式掩码中的未设置叶子恢复默认值。动态注册未开启时 `mode` 同样存为默认的预注册。
- **品类审计值不含模板**：模板可达 512 KiB，超过审计单值上限 32 KiB；`Category` 审计值去掉 `thing_model`，模板变化（按摘要比较）记在 `changed_fields`。
- **复制产品的审计**：动作为 `copied`，与创建相同旧值为空、新值为新产品；`Product` 与 `AuditRecord` 都没有来源字段，来源以 `changed_fields` 中唯一的一项 `source:products/{源 ID}`（`biz.CopySourceField`）记录，不把源产品作为旧值（否则自动比较会把新产品显示成曾持有源产品的标识与 productKey）。设计 §6.1 原文「新值记源产品资源名」在冻结的契约下无法实现，已按此修订。
- **减少 `tsl_bytes` 不压到 0**：`UsageRepo.AdjustTSLBytes` 减少时以 `tsl_bytes + delta >= 0` 为条件更新，没有返回行（用量行缺失或减少后低于 0）返回 `INTERNAL`，与 `RemoveProduct` 一致，计费口径不一致时立即暴露而不是静默归零。
- **重置密钥的审计**：不带前后值，`changed_fields` 为 `product_secret`（`Product` 不含密钥，前后值只有 revision 不同）。
- **复制不复制描述**：按 proto 注释复制节点类型、数据格式、品类、接入与运行配置、Topic 类与草稿；显示名取请求，描述为空。
- **数据层的时间精度**：插入后直接由 Go 值返回的产品与品类时间截断到微秒（`storedNow`），使创建响应与之后读取的结果相同。
- **品类模板读取时核对摘要**：模板会原样写入新产品的草稿，读出时摘要不一致视为数据损坏（`INTERNAL`），不使用。
- **列表过滤**：品类的 `parent` 与产品的 `category` 取值为资源名，由 service 层解析为 ID；`parent = ""` 表示顶级品类（`IS NULL`）。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/product && go test -race -shuffle=on -count=1 ./...` | 通过；biz 覆盖率 94.0%、service 96.6% |
| `cd services/product && go test -race -count=1 -tags integration ./...` | 通过：data（仓储 CRUD 与 BOLA、配置回读、真实信封加密只存密文、换键与 3 次冲突、并发创建 1000 个产品无重复键、配额边界与并发、草稿 / 台账初始化与复制、品类过滤排序与编码不复用）；server（T1 装配测试按 2.2 调整后通过；品类与产品全流程） |
| `golangci-lint run ./...`（product 模块，含 integration 构建标签）、`golangci-lint fmt --diff` | 0 issues；无格式差异 |
| fuzz `FuzzThingModelToTSL` 60s、`FuzzThingModelFromTSL` 60s（评审修正后重跑） | 通过，未产生新的语料 |
| `GOWORK=off go mod tidy -diff`（product）、`go work sync` | 无差异 |
| `make docs-lint` | 通过：markdownlint 0 issues、Mermaid 259 个图、改动记录命名检查 |
| `make test-integration`（全部模块） | 通过，无失败用例 |
| `make ci`（lint、docs-lint、`-race` 单测、test-scripts、cover-check、cover-diff、secrets） | 第一次在 `test/spike/mqtt` 的 `TestKickLostReconciled` 失败（与本任务无关的既有偶发问题，原因见 2.4），重跑通过：各模块 golangci-lint 0 issues，buf lint、archcheck、actionlint、`lint-tidy` 通过；Mermaid 259 个图；product 覆盖率 conf 100%、biz 94.0%、service 96.6%；变更行覆盖率 91.90%（1701/1851，合并单元与集成测试，基线 `main`）；gitleaks 无泄漏 |

评审：去重后 9 项发现（正确性 4 项、规范 5 项，其中 2 项同时为安全问题），全部修正，无驳回。

- 正确性：`RevealSecret` 审计写入或提交失败时改为返回 `UNAVAILABLE` 且不返回明文；`AdjustTSLBytes` 减少时不再压到 0，低于 0 返回 `INTERNAL`；`server_integration_test.go` 的共享方式与 T1 验收写入设计 §19；复制产品的审计旧值留空、来源记入 `changed_fields`（设计 §6.1 同步）。
- 规范：`layering.md` 去掉「尚未加入 depguard」；装配测试改用业务码允许清单；`intSpecsToTSL` / `floatSpecsToTSL` 对 nil 入参返回 nil 并补用例；service 单测的假时钟改为固定时间；§1.6 的 fuzz 名称与实际一致。

### 2.4 遗留问题与后续事项

- T3：`ThingModelService` 使用 `ThingModelToTSL` / `ThingModelFromTSL`、`ThingModelAuditSummary`、`biz.PlanError` / `ThingModelError`、`UsageRepo.AdjustTSLBytes`；标准模板种子同样执行空台账 `Plan`（设计 §8.2、§19 已写明）。T3～T5 替换桩时扩展 `server_integration_test.go` 的 `implemented`。
- T5：`ResolveProductConfig` 读取的配置已在 data 层补齐默认值（`decodeAccess` / `decodeRuntime`）。
- device 首个实现任务：以 device 内部接口客户端替换 `data.NewDeviceCounter()`（D13、P-N-1）。
- `test/spike/mqtt` 的 `TestKickLostReconciled` 在 CPU 负载高时偶发失败（本任务外的既有问题，12 个进程并发压测可复现）：mochi 先发 CONNACK、后执行 `OnSessionEstablished`，客户端拿到 CONNACK 后节点 a 的上线复核可能晚于节点 b 的接管，复核先计一次对账并断开旧连接，之后显式 `Reconcile` 又为已关闭的会话计一次，`Reconciled` 为 2（或第 153 行「旧连接仍在」失败）。修复方式：用例在取消订阅前让旧连接完成一次需要服务端读循环响应的往返（如 SUBSCRIBE），确保复核已结束。同样的压测下 `TestPacketIDCollision/不规避` 也偶发失败，应一并排查。另起改动修复。
