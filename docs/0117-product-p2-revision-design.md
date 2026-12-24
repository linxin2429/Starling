# 0117 product 的 P2 修订设计与契约

| 项目 | 内容 |
|---|---|
| 编号 | 0117 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) 第 5.7、6.7～6.9、9.5、19.2 节与附录 A P-N-10；[P2 数据面共享契约](design/data-plane.md) §8.3、§8.4；[script 设计](design/script.md) §6.4、§6.5、§20 Q1；[processor 设计](design/processor.md) 附录 D.2；[0113 Topic 分类与 ACL](0113-protocol-topic-acl.md)；[0116 P2 契约修订](0116-p2-contract-revision.md)；[设备协议](protocol/device-protocol-v1.md) §3.2、§10.2、§10.3 |

## 一、计划

### 1.1 背景与目标

P2 的数据格式「透传 / 自定义」与绑定脚本的自定义 Topic 都依赖租户的解析脚本。脚本的执行（script-runner）与内部读取接口已经冻结，脚本的存储、版本、发布与北向管理由 product 承接（P-N-10），其他 P2 服务的设计另对 product 提出了错误分类、调用方登记与标识符限制的要求。本次给出 product 在 P2 的完整修订设计与契约，使实现可以直接开工。

### 1.2 范围

- 做：
  - 解析脚本的数据模型、版本、发布流程、调试运行、配额与限流、审计、权限码与角色。
  - Topic 类绑定脚本（`TopicClass.script_enabled` 由只读改为可写）与 `DATA_FORMAT_RAW` 产品的发布条件。
  - `InternalService.ResolveProductScript` 的实现规则；script 设计 Q1（草稿运行是否返回脚本抛出的消息与 `console` 输出）的结论。
  - 单个产品数据损坏时 `INTERNAL` 带 `cause=data_corrupted` 的产生位置；P2 调用方的白名单与公钥登记的归属；服务标识符不得以 `_reply` 结尾。
  - 指标、告警、容量、测试、上线顺序与任务拆分；附录 A 的状态。
  - `api/proto/iot/product/v1` 的对应修改；script-runner 的 `RunDraftScriptResponse` 兼容新增 `implemented_functions`。
  - 契约合入所需的代码：错误哨兵与中英文消息、iam 的菜单与角色模板。
  - 把结论同步到共享契约、设备协议与 script、device-sdk、iam、connector、processor、command 设计。
- 不做：
  - 不写服务代码、迁移、配置与部署清单，由设计第 19.2 节的 PS-1～PS-4 完成。
  - 指标与告警在 `docs/standards/observability.md` 的登记随 PS-4 完成。
  - PATCH 省略 `updateMask` 时网关推断掩码的缺陷由 [0121](0121-patch-update-mask.md) 单独修复，脚本草稿与 Topic 类的更新接口依赖它。

### 1.3 方案要点

- **存储**：每个产品一份脚本，三个入口函数写在同一份源码中。草稿与不可变版本分两张表，源码原样存 PostgreSQL `text` 列，不用对象存储：版本号、产品 `revision`、配额与审计在同一事务内提交。源码字节计入已有的租户存储配额 `tsl_bytes`，不新增租户级配额。
- **发布前检查**：product 不解析脚本，事务外以空报文调用一次 `RunDraftScript`，由新增的 `implemented_functions` 得到脚本定义了哪些入口，再在事务内复核草稿没有变化、必需的入口齐全。逐条状态不能代替这个字段：顶层代码抛出异常的脚本与入口对空报文抛出异常的脚本状态相同，而前者对任何报文都会失败。检查不可用时拒绝发布，不跳过。
- **回到旧版本**：旧版本写回草稿后发布为新版本号，与物模型相同。下游的缓存与熔断以版本号为键，指回旧版本号会沿用它的熔断状态。
- **Topic 类绑定**：启用要求 Topic 类可由设备发布、最新脚本实现了 `transformPayload`；脚本发布与 Topic 类变更都锁产品行，两者的约束不会被并发破坏。已发布产品允许开关，因为不影响设备权限。
- **内部读取原样返回源码与摘要**：核对由 script-runner 完成。product 自行核对并返回 `INTERNAL`，会被 script-runner 当作依赖故障，一个产品的数据损坏就会打开整个池的熔断。同样原因，它以专用查询只取产品的 `script_version`，不解码产品配置。
- **Q1 结论：不返回**脚本抛出的消息与 `console` 输出。错误类型、行列号与完整返回值足以定位问题。
- **`_reply` 规则放在 `Ledger.Plan`**，只约束台账中没有的服务：放进 `Validate` 会使已发布的物模型无法读取。
- **上线顺序**：先升级全部 product 副本，再开放北向入口。旧副本返回的配置不含 `script_version`，而 `revision` 相同，会污染下游缓存。

设计中的决策编号为 D23～D28，不涉及新的 ADR：没有改变技术选型，跨服务契约只有一个兼容新增的响应字段。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | product：新增 `ScriptService`，修改 Topic 类、发布产品、复制产品与内部接口；iam：菜单与角色模板登记；apigw：后端登记；script-runner：草稿运行返回已定义的入口 |
| API / proto | 新增 `script_service.proto`（7 个方法）、`ScriptFunction` 枚举、错误原因 41～43、`Product.script_version`、`CHANGE_SCRIPT_PUBLISHED`；`TopicClass.script_enabled` 由 `OUTPUT_ONLY` 改为 `OPTIONAL`；`iot.script.v1.RunDraftScriptResponse` 新增 `implemented_functions`（3）；product 的 `internal_service.proto`、`thing_model.proto` 只改注释 |
| 数据库 / 迁移 | 新增 `product_script_draft`、`product_script_version`；`product` 加 `script_version`、`product_topic_class` 加 `is_script_enabled`，均为只扩展的迁移，不写租户数据 |
| 事件契约 | `product.changed` 的 `change` 新增一个取值；审计实体新增 `script_draft`、`script_version` |
| 配置 / 部署 | product 新增 `script.pools`、`script.dedicated`、`quota.script_versions_per_product`、`ratelimit.script_draft`、`ratelimit.script_publish`；`internal.callers` 增加 `script`；`principal_token.keys` 的四个下游服务由各服务接入时登记 |

### 1.5 风险与回滚

- 契约合入后、实现完成前，`ScriptService` 没有注册，apigw 也不登记，北向不可见；iam 菜单先出现权限码，没有实际作用。
- 新错误原因与新权限码会触发 `TestErrorsMatchProto` 与 `TestMenusReconcileWithProto`，契约与对应的代码在本次同一提交中合入。
- 新的发布条件（`DATA_FORMAT_RAW` 产品需要脚本）只作用于之后的发布操作，已发布的产品不受影响。
- `catalog_version` 递增后，全部租户的内置角色重写一次。缺少 `product:script:*` 的租户自定义管理角色不能再分配 `tenant_admin`，缺少 `product:script:read` 的不能再分配 `tenant_viewer`，须写入发布说明。
- 契约尚未有实现依赖它时，回滚只需撤销提交；实现上线后的回滚见设计第 18 节。

### 1.6 验证方式

- proto：`make lint-proto`、`make lint-breaking`、`make check-generated`；product、iam 的单元测试与 iam 的目录升级集成测试。
- 文档：`make docs-lint`；`make ci`。
- 逐条核对其他 P2 设计与共享契约对 product 的要求（第 2.1 节的对照表）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `api/proto/iot/product/v1/script_service.proto` | `ScriptService`、脚本草稿与版本资源、审计摘要 |
| 新增 | `docs/0117-product-p2-revision-design.md` | 本记录 |
| 修改 | `api/proto/iot/product/v1/types.proto` | `ScriptFunction` 枚举；`DATA_FORMAT_RAW` 的发布条件 |
| 修改 | `api/proto/iot/product/v1/errors.proto` | `PRODUCT_SCRIPT_INVALID`、`PRODUCT_SCRIPT_UNCHANGED`、`PRODUCT_SCRIPT_REQUIRED`；相关原因的 metadata |
| 修改 | `api/proto/iot/product/v1/events.proto` | `CHANGE_SCRIPT_PUBLISHED` |
| 修改 | `api/proto/iot/product/v1/product_service.proto` | `Product.script_version`；发布与复制产品的规则 |
| 修改 | `api/proto/iot/product/v1/topic_class_service.proto` | `script_enabled` 可写及其校验 |
| 修改 | `api/proto/iot/product/v1/internal_service.proto` | `ResolveProductScript` 的读取规则、`cause=data_corrupted` 的注释 |
| 修改 | `api/proto/iot/product/v1/thing_model.proto` | 服务标识符的保留后缀 |
| 修改 | `api/proto/iot/script/v1/internal_service.proto` | `RunDraftScriptResponse.implemented_functions` |
| 修改 | `api/gen/**`、`docs/api/error-codes.md` | 由 `make proto` 生成 |
| 修改 | `docs/design/product.md` | 第 1～21 节与附录 A 的 P2 修订 |
| 修改 | `docs/design/script.md` | 第 6.5、17、19、20 节与附录：发布前检查读取 `implemented_functions`，Q1 与 S-N-4 的结论，公钥登记 |
| 修改 | `docs/design/data-plane.md` | §7.6、§8.3、§8.4、§15、§16.8、§17.1：响应字段、`script_enabled` 可写、任务归属 |
| 修改 | `docs/design/iam.md` | 第 9.5 节：解析脚本的菜单与角色模板 |
| 修改 | `docs/design/device-sdk.md` | 第 9.3 节：`provision` 使用的接口与权限码 |
| 修改 | `docs/design/{connector,processor,command}.md` | 附录：登记 product 公钥时的修改位置 |
| 修改 | `docs/protocol/device-protocol-v1.md` | §2.1：服务标识符的保留后缀 |
| 修改 | `services/product/internal/biz/{errors,product_usecase}.go`、`services/product/internal/service/errors.go` 与单测 | 三个错误原因；`PRODUCT_NOT_PUBLISHABLE` 的新消息与 `rule` |
| 修改 | `services/product/server/server_integration_test.go` | 鉴权矩阵补上 0100 新增的 `ResolveProductScript`：默认白名单还没有调用方，已登记的服务调用得到 `PERMISSION_DENIED` |
| 修改 | `services/iam/internal/data/catalog/{menus,role_templates}.yaml`、`catalog_test.go` | 解析脚本的菜单与角色模板，`catalog_version` 5 |
| 修改 | `services/iam/internal/biz/{grant,user_helpers}_test.go`、`services/iam/internal/data/data_integration_test.go` | 测试夹具补充解析脚本权限，目录升级用例改为验证版本 5 |

其他设计对 product 的要求与落点：

| 来源 | 要求 | product 设计 |
|---|---|---|
| 数据面契约 §8.4 | `ResolveProductScript`、`script_version` 语义、发布递增 `revision` 并广播、`PRODUCT_SCRIPT_NOT_FOUND` | 第 6.9、9.2、10 节 |
| 数据面契约 §8.3、script 设计 §6.4 | 源码不符时只隔离该版本，不影响按池熔断 | D27 |
| script 设计 §6.5 | 发布前经 `RunDraftScript` 检查入口；`SCRIPT_TENANT_BUSY` 可重试 | 第 6.7 节，检查改为读取 `implemented_functions` |
| script 设计 §20 Q1、S-N-4 | 草稿运行返回内容 | 第 20 节 Q11 |
| script 设计第 12 节 | 提示单条平均耗时超过 10 ms 的脚本 | `RunScriptDraftResponse.duration`、附录 A P-N-10 |
| script 设计附录 B.5 | 调用方白名单、权限码常量与公钥 | 第 11 节；白名单与权限码由 PS-2 完成，公钥由 script S5 登记（第 19.2 节） |
| script 设计第 15 节 | `IotScriptSourceMismatch` 处置为重新发布 | 第 5.7 节 |
| processor 设计附录 D.2 | 单个产品数据损坏的 `INTERNAL` 带 `cause` 与 `product_id` | 第 9.5 节、PS-1 |
| connector、processor、command、script 设计 | 开发环境 kid 登记 | 第 11、19.2 节：由各服务的接入任务登记并注入公钥 |
| device-sdk 设计第 9.3 节 | `provision` 以 AK/SK 写入并发布脚本 | 第 9.3 节，全部脚本方法接受 APP |
| 0113 第 2.4 节 | 服务标识符不得以 `_reply` 结尾 | D28、第 5.3、5.4 节 |
| 0099 遗留 | 路由表与产品同事务回滚的集成测试 | 第 17 节、PS-1 |

### 2.2 与计划的偏差

- 初稿不修改 script-runner 的契约，评审后新增一个响应字段，见下表第 1 项。

评审共 7 条发现，逐条核实后全部属实：

| # | 发现 | 核实 | 处理 |
|---|---|---|---|
| 1 | 顶层代码抛出异常或超时的脚本通过发布检查，三个入口都被记为已实现 | 以 goja 按 script 设计第 5.2 节的次序执行：顶层引用错误、直接 `throw`、顶层死循环三种脚本，对三个入口的状态都是异常或超时；而入口对空报文抛出异常的合法脚本状态相同，只看状态无法区分 | `RunDraftScriptResponse` 新增 `implemented_functions`，顶层代码正常执行完时填写；检查由三次调用减为一次；`rule` 由 `compile_failed` 改为 `load_failed`，覆盖不能编译、顶层代码失败与没有入口三种情形，以 `detail` 区分。D24、第 5.7、6.7、17 节 |
| 2 | REST 省略 `updateMask` 时，零值会清空草稿或关闭脚本；请求体带 `etag` 时返回 400 | 以现有生成代码复现。原因是 grpc-gateway 从请求体推断掩码，影响 iam、product、device 的全部 14 个 PATCH 接口。同一默认值还使接口文档不列出 `updateMask` | 该缺陷影响全部服务，由 0121 关闭网关的推断。没有按建议改写注释，也没有让服务忽略掩码中的 `etag`：显式掩码含不可更新的字段须按 API-31 报错。第 9.1、17 节 |
| 3 | `ResolveProductScript` 复用 `GetProduct` 时，配置损坏的产品得到 `INTERNAL`，会打开整池熔断 | `productFromModel` 解码 `access_config` 与 `runtime_config`，script-runner 把其他错误都映射为 `UNAVAILABLE` | 规定用专用查询只取 `script_version`。D27、第 6.9、9.2、9.5、17 节与 PS-2 |
| 4 | 只在 `configs/product.yaml` 登记 kid 而没有注入公钥，product 拒绝启动 | 在 `configs/product.yaml` 的副本中增加 `processordev1` 后，`LoadConfig` 报缺少公钥 | 公钥登记移出 product 的任务，由各调用方在接入任务中一次完成，第 19.2 节列出需要修改的六处 |
| 5 | PS-1～PS-3 的文件归属不完整，并行说明有误 | 对照代码，缺少列清单、领域结构、转换、装配、迁移登记、鉴权矩阵测试与许可证清单 | 补全文件归属；四个任务依次进行，不再并行。`ratelimit.script_draft` 移到首次使用它的 PS-2 |
| 6 | `PRODUCT_NOT_PUBLISHABLE` 的中英文提示只适用于缺少物模型 | 英文按 reason 取固定模板，中文为哨兵的默认文案 | 两种消息改为同时适用两种情形，物模型分支也填写 `rule`。中文文案不经模板渲染，不能引用 `{rule}`，因此直接写明两个前提 |
| 7 | iam 附录 B 把解析脚本菜单的合入时机写为 PS-4，与 product 设计矛盾 | 契约合入后 `TestMenusReconcileWithProto` 立即要求菜单 | 菜单与角色模板随本契约合入；IAM-P2-11 有同样的问题，随 0118 契约合入 |

### 2.3 验证结果

- `make lint-proto`、`make lint-breaking`、`make check-generated`：通过，reason 全局唯一。
- product 与 iam 的单元测试通过：三个新原因与 proto 一一对应，两种 `rule` 的中英文消息符合设计，菜单与五个 `product:script:*` 权限码一致，角色模板的摘要与版本 5 一致。
- product 装配集成测试 `TestServeAllRPCsAuthorized`：缺少 `ResolveProductScript` 的请求时失败，补上后通过。
- iam 集成测试 `TestScriptCatalogUpgrade`：通过，旧版本租户同步后取得新权限，`perm_version` 只递增一次。
- 掩码规则：修复 0121 之前，`UpdateTopicClass` 的请求体 `{"description": "x", "scriptEnabled": false}` 得到掩码 `[description script_enabled]`，加上 `etag` 后返回 `INVALID_ARGUMENT`；修复后两种请求都只更新 `description`，`?updateMask=script_enabled` 仍可关闭脚本。
- 发布检查：以 goja `v0.0.0-20261107161106-d6eaa50db8bc` 运行 8 种脚本，在顶层代码执行完后取入口，对顶层异常、顶层死循环、没有入口与语法错误都为空，对入口抛出异常或死循环的脚本给出正确的入口。
- 其他 P2 设计与共享契约对 product 的要求逐条核对，见第 2.1 节的对照表。
- `make ci`：2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描

### 2.4 遗留问题与后续事项

1. 实现由设计第 19.2 节的 PS-1～PS-4 完成。script-runner 填写 `implemented_functions` 由 S2、S4 的测试覆盖，REST 的掩码规则由 PS-4 的 e2e 覆盖。
2. PS-1 上线前核对各环境台账中是否已有以 `_reply` 结尾的服务（设计第 20 节 Q14）。
3. 编译与顶层代码的耗时接近 50 毫秒的脚本可能偶尔被拒绝发布，重试即可，不会写入错误的版本。
