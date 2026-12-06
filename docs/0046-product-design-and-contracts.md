# 0046 P1 product 设计与契约

| 项目 | 内容 |
|---|---|
| 编号 | 0046 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成（设计与契约已按第 1、2 轮评审修订，待再评审；ADR-0033、ADR-0034 保持「提议」，设计第 20 节 Q1～Q6 待评审与所有者决定） |
| 关联 | [product 设计](design/product.md)；总体设计 §2、§5.3、§5.5、§6「product」、§10 P1；[设备协议](protocol/device-protocol-v1.md) §2.1、§2.6、§3.3、§4.4、§4.10、§10.2、§10.3；TD-12、TD-16、TD-17、TD-27～TD-30、TD-49～TD-51、TD-60；[iam 设计](design/iam.md) §8.4、§9.2、§9.5、附录 A N-13；[apigw 设计](design/apigw.md) 附录 A G-N-1、G-N-6；ADR-0014、ADR-0026、ADR-0027、ADR-0028；新增 ADR-0033、ADR-0034；遗留 L-05、L-13、L-14、L-16、L-21、L-26、L-33、L-51（[0021](0021-p0-completion-handoff.md)） |

## 一、计划

### 1.1 背景与目标

总体设计 §10 要求每个阶段先冻结 proto、事件 schema 与共享库，并完成设计文档。iam（0024～0035）与 apigw（0037～0044）已经交付，P1 下一个是 product：device 依赖它的产品与物模型，P2 的 connector、processor、data、command 依赖它的产品配置、Topic 类与已发布物模型。调查发现以下问题需要设计裁决：物模型标识符与 TDengine 列名规则冲突（大小写、`__`、长度）；校验器位置文字不一致（`pkg/tsl` 与 `protocol/tsl`）；行长预算是否含 ts 两处口径不同；「存储档位」归属不清；`productKey` 跨租户唯一与 RLS 的关系；下游缓存失效没有登记的事件；删除产品与 device 的协作；apigw 遗留的 HTTP 耗时 histogram 方案（G-N-6）。

目标：

1. 完成 `docs/design/product.md`（深度与 iam、apigw 设计相当），给出可落地到具体 pkg API 与惯例的设计结论。
2. 冻结 product 的 proto 契约（`api/proto/iot/product/v1/`）：对外服务、内部服务、错误原因、领域事件载荷，执行 `make proto` 生成代码与文档。
3. 确定物模型（TSL）的核心规则，并给出 `protocol/tsl`、`protocol/topic` 的包 API。
4. 以 ADR 记录跨服务契约决策（下游读取与缓存失效、全局业务键路由表），更新 ADR 索引；同步修订与结论不一致的总体设计、协议与规范文字。
5. 给出前置任务与 T1～T7 的任务拆分（改动记录编号从 0047 起）。

### 1.2 范围

- **做**：
  - 新建 `docs/design/product.md`；
  - 新建 `api/proto/iot/product/v1/*.proto`，`make proto` 生成 Go 代码、OpenAPI 与 `docs/api/error-codes.md`；
  - 新建 ADR（编号自 0033 起，状态「提议」）并更新 `docs/adr/README.md`；
  - 登记事件契约：`docs/standards/messaging-nats.md` 的 subject、ce-type、消费者、MQ-19 受控例外与 NATS 授权；TEST-37 事件样例（`api/testdata/events/` 与 `api/events_sample_test.go` 登记表）；
  - 同步修订：总体设计（§5.3 校验器位置、§6 product 存储档位）、设备协议 §2.1 物模型标识符的定义期约束、TD-50 预算口径、PG-27 的平台级路由表例外。
- **不做**：
  - 任何业务 Go 代码（`services/product`、`protocol/tsl`、pkg 补强均在后续任务 0047～0055）；
  - iam 目录（菜单、角色模板）与 apigw 后端登记表的修改（T6）；
  - 部署配置、可观测资产（T7）。

### 1.3 方案要点

- 产品身份：`productKey` 由平台生成（11 位 base62），全局唯一由平台级路由表 `product_key_route` 保证，并作为 connector / processor 按 `productKey` 查找时的租户路由；`productSecret` 信封加密，创建与复制不返回明文，明文只在「重置密钥」与「查看密钥」（单独权限码 + 每次审计）的专用响应中返回，动态注册签名由 product 内部校验，密钥不出服务。
- 物模型：整体文档 + 版本表；草稿单行（etag），发布生成不可变版本；「发布台账」累积全部已发布标识符的类型签名与存储列，兼容性按台账判定，行长预算按累积列计算，口径与 `pkg/tdx.CheckBudget` 一致（含 ts）。
- 下游：`InternalService` 为权威来源，调用方进程内缓存；`dom.product.product.changed` 以 core 订阅广播到各副本失效缓存（MQ-19 第三项受控例外，新 ADR）；`dom.product.tsl.published` 携带累积存储 schema，供 data 幂等执行 DDL。
- 任务拆分：P-C1（protocol/tsl 与 protocol/topic）、P-C2（pkg 补强）→ T1～T7。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无业务代码改动 |
| API / proto | 新增包 `iot.product.v1`（对外服务、内部服务、错误原因、事件载荷），全部为新增文件，`buf breaking` 兼容 |
| 数据库 / 迁移 | 无（表结构在设计中冻结，由 T1 迁移落地） |
| 事件契约 | 新增 `dom.product.product.changed`（core 广播）、`dom.product.product.deleted`；细化已登记的 `dom.product.tsl.published` 载荷；登记消费者与授权 |
| 配置 / 部署 | 无（T7） |

### 1.5 风险与回滚

| 风险 | 缓解 |
|---|---|
| 规范先于实现修订（MQ-19 例外、PG-27 例外依赖「提议」状态的 ADR） | 修订处注明 ADR 编号与状态；所有者否决时由设计收尾记录回退文字 |
| 物模型规则在 P2 消费者落地时发现不足 | 规则集中在 `protocol/tsl`，proto 只做兼容新增；TSL 文档按设计第 5.5 节的演进规则变化（下游宽容解析、语义变化换 schema 版本、两步上线）；开放问题登记 |

回滚：本次只有文档、proto 与生成代码，撤销即可；撤销后重新 `make proto`。

### 1.6 验证方式

- `make proto` 二次执行无差异；`make lint-proto`（buf lint / format、api-linter、reason 全局唯一与错误码文档一致）；`make lint-breaking`；
- api 模块 `go build ./...`、`go test ./...`（含 `TestEventSamples`）；
- `make docs-lint`；
- 人工核对：每个 RPC 有 auth 与显式 `principal_types`；变更方法 `audit: true`；有副作用的方法带 `request_id`；内部方法 `internal: true` + SERVICE 且无 HTTP 映射；repeated 有上限；权限码清单与 proto 一致。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/design/product.md` | product 服务设计（模板全部章节 + 配置、包结构、测试策略、任务拆分、附录 A P-N-xx） |
| 新增 | `docs/adr/0033-product-config-distribution-and-cache-invalidation.md` | ADR-0033（提议）：内部只读接口为权威来源 + 进程内缓存 + `dom.product.product.changed` 广播（MQ-19 第三项例外）；`tsl.published` 携带累积存储 schema |
| 新增 | `docs/adr/0034-global-business-key-routing-table.md` | ADR-0034（提议）：`productKey` 等设备侧全局业务键的平台级路由表，PG-27 受控例外 |
| 新增 | `api/proto/iot/product/v1/{category_service,product_service,thing_model_service,topic_class_service,internal_service,thing_model,storage,types,events,errors}.proto` | 4 个对外服务（29 个 RPC）+ `InternalService`（4 个 RPC）；`ProductErrorReason` 19 个 reason；3 个事件载荷；物模型审计摘要 `ThingModelAuditSummary` |
| 新增 | `api/gen/go/iot/product/v1/*`、`api/gen/openapi/iot/product/v1/*` | `make proto` 生成 |
| 新增 | `api/testdata/events/iot.product.{product.changed,product.deleted,tsl.published}.v1.binpb` | TEST-37 事件样例（`tsl.published` 在第 2 轮评审把 `ext_properties` 改为 `ExtProperty` 后重新生成；三份样例都尚未提交） |
| 新增 | `docs/0046-product-design-and-contracts.md` | 本改动记录 |
| 修改 | `api/events_sample_test.go` | 登记 3 个 product ce-type（`StorageColumn.length_bytes`）；`domainSample` 的 `source` 改为取事件类型首段（iam 样例不变） |
| 修改 | `docs/api/error-codes.md` | `make proto` 重新生成（新增 `ProductErrorReason`） |
| 修改 | `docs/adr/README.md` | 登记 ADR-0033、ADR-0034，下一个可用编号 0035，主题表 |
| 修改 | `docs/architecture/platform-design.md` | §5.3 校验器位置改为 `protocol/tsl`；§6 product 的存储档位注明为租户级 |
| 修改 | `docs/protocol/device-protocol-v1.md` | §2.1 物模型标识符注明定义期的更严规则（含顶层作用域与 struct 保留字段名，设备侧解析不变），`deviceSecret` 与 `productSecret` 的明文返回方式分开写；§4.5 6101～6108 由 `protocol/tsl` 产出、6100 与 6109 由 processor 产出，专用映射登记 `PRODUCT_TSL_NOT_PUBLISHED`（6100）与 `PRODUCT_DYNAMIC_REGISTRATION_DISABLED`（6600）；§4.7 定义期保证的取值上限；§4.10 struct 与参数对象的取值规则；§5.1 包装形式的判定规则 |
| 修改 | `docs/standards/database-tdengine.md` | TD-17 映射只在 `protocol/tsl` 实现、data 不自行映射，`prop_ext` 中 text 存原始 UTF-8、编码由 `StorageSchema.ext_properties` 标明；TD-50 预算口径改为含 ts 与累积列（与 `pkg/tdx.CheckBudget` 一致），示例改为 50268 字节 |
| 修改 | `docs/standards/database-postgresql.md` | PG-27 增加平台级路由表的受控例外（ADR-0034，只约束写入的 RLS 与列级 GRANT） |
| 修改 | `docs/standards/messaging-nats.md` | MQ-19 第三项受控例外与 `dom.product.>` 发布属主，产品缓存的已观测 revision 与重连复核；第 4 节 ce-type 表新增 `product.changed`、`product.deleted` 并细化 `tsl.published` 载荷；第 9 节消费者表登记 `data-dom-tsl`、`device-dom-product` 与产品缓存广播；第 13 节 product 授权行、使用产品缓存的服务的订阅授权行、processor 授权示例、data-api 重放的拒绝清单与剩余风险（伪造 `product.deleted`） |
| 修改 | `docs/design/apigw.md` | 附录 A G-N-6 的落地列：已选定方案 (b)，实现为 `route` 取固定值 `*` |
| 修改 | `docs/design/iam.md` | 第 14 节 data-api 剩余风险补充伪造 `product.deleted` 及 device 的核实措施 |

### 2.2 与计划的偏差

1. 计划中 ADR 只写了「新 ADR」，实际新建两份：ADR-0033（下游读取与缓存失效、事件载荷）与 ADR-0034（全局业务键路由表），两者解决的是不同规范条款（MQ-19 与 PG-27）的例外，分开便于所有者分别决定。
2. 计划未列出 `docs/design/apigw.md` 的修改：G-N-6 要求「product 接入前选定方案」，本设计已选定 (b)，同步更新其落地列（实施仍在 T6）。
3. 物模型类 reason 采用错误码规范示例的 `PRODUCT_TSL_*` 命名，而对外资源名采用 API-12 示例的 `thingModel`；两处命名差异在设计第 9.5 节说明。
4. `iam` 设计 §9.5 中 `tenant_admin` 的 `product:*:*` 与本设计的结论不一致（会匹配平台专用的品类写权限码），按设计第 9.4 节由 T6 随 iam 目录一并修改，本次不改 iam 设计文字。
5. 第 1 轮评审（需求、API 契约、数据、事件、安全、可实施性六个视角，51 条发现：18 个 major、33 个 minor）后修订设计、ADR、proto 与规范，逐条处理如下（重复项合并）：

   | 发现 | 处理 |
   |---|---|
   | REQ-R1-1、API-R1-3、DATA-R1-1（模块与默认模块 struct 属性的列名重合） | 已修正：D7 增加顶层作用域（模块标识符与默认模块属性、事件、服务标识符共同唯一），结构校验对展开后的列名查重，`kind_changed` 覆盖跨版本的模块 / 属性互换，fuzz 断言不同路径列名不相等；改正 §5.3、ADR-0033 约定 8、proto 注释中的「无歧义」论证 |
   | REQ-R1-2（struct 取值与 `{value,time}` 包装混淆） | 已修正：采用方案 (a)，struct 字段保留 `value`、`time`（`reserved_field_name`）；协议 §5.1 写明判定规则 |
   | REQ-R1-3（运行时校验器 API 表达不了逐点时间、批量与 6109） | 已修正：不再冻结 API，§5.6 只约定职责与要求（逐数据点、调用方处理包装 / 时间 / dropped，6100 与 6109 由 processor 产出），API 由 P-N-3 确定；协议 §4.5 同步 |
   | REQ-R1-4（定义期允许注定超限的取值） | 已修正：新增 `value_size_exceeded`，按最坏编码长度检查 `prop_ext`（16 KiB）、事件参数（16000）与服务参数（60 KiB）；`prop_ext` 中 text 存原始 UTF-8（TD-17）；运行时超限必然先违反类型约束，协议 §4.7 写明错误码 |
   | API-R1-1（`product_secret` 使 Update / Publish / Unpublish 不可回放） | 已修正：采用方案 (a)，`Product` 去掉密钥字段；创建与复制不返回明文；`ResetProductSecret` 改为返回 `ResetProductSecretResponse`；不可回放集合为 Reset 与 Reveal，T6 更新 apigw 的集合断言 |
   | API-R1-2（省略掩码时嵌套配置被整体替换） | 已修正：UpdateProduct 注释与 §9.1 写明按叶子合并（同 iam SecurityPolicy），补 service 单测 |
   | DATA-R1-2（累积列为空时建表失败） | 已修正：`columns` 为空合法，data 不建表、首次非空再建；ADR-0033 约定 5、storage.proto、P-N-5 验收与 `Plan` 单测 |
   | DATA-R1-3、EVT-R1-5、SEC-R1-1（台账与 `prop_ext` 清单无累积上限） | 已修正：新增 `ext_limit_exceeded`（累积 ≤ 1000，含废弃）与 `ledger_size_exceeded`（≤ 2 MiB），按累积上限重算事件大小（约 400 KB），Q4 登记台账偏差 |
   | EVT-R1-1（在途回源回填旧值） | 已修正：`productclient` 记录已观测最大 revision（有界 LRU、只增不减），旧于它的回源结果不写缓存；复核代数处理重连期间的回源 |
   | EVT-R1-2（删除竞态兜底依赖缓存） | 已修正：§6.5 与 P-N-2 改为 device 本库的产品墓碑行，建设备 `FOR SHARE`、清理 `FOR UPDATE` 串行化，不依赖 `ResolveProductConfig` |
   | EVT-R1-3（过渡期计数恒为 0 可能误删存量设备） | 已修正：清理只删创建于「`ce-time` 减 5 分钟」之后的设备，更早的只告警；§18 写明部署顺序 |
   | EVT-R1-4（重连风暴） | 已修正：重连不清空，条目标记待复核、TTL 内继续使用、每副本限速刷新；TTL ± 10% 抖动；§12 补容量估算与 P5 压测项，§13 补失败模式。product 侧不另设限流：调用方有限且各自限速 |
   | SEC-R1-2（租户物模型存储无上限） | 已修正：新增 `quota.tsl_bytes_per_tenant`（默认 1 GiB，含软删除未清理的产品），记在租户用量表；§12、§14、§15 补上界、指标与告警 |
   | IMPL-R1-1（`tenant_viewer` 的 `product:*:read` 不被管理员覆盖） | 已修正：只读模板逐资源列举 |
   | IMPL-R1-2、DATA-R1-4（23505 后事务中止） | 已修正：路由行用 `ON CONFLICT DO NOTHING RETURNING` 在同一事务内换键；时序图、D1、ADR-0034 约定 2 同步，补注入固定键的单测 |
   | IMPL-R1-3（T2 与 T3 / T4 的接缝） | 已修正：全部 GORM 模型与 `product_init.go` 归 T2，删去 T3 的「补全模板复制」 |
   | IMPL-R1-4、REQ-R1-7（种子模板未定义且 T1 无法校验） | 已修正：§8.2 列出 P1 内置品类；T1 只种品类树，标准模板由 T3 以新迁移写入并校验 |
   | IMPL-R1-5（T6 漏列 apigw 配置与集成测试文件） | 已修正：T6 归属补 `conf/conf{,_test}.go`、`server_integration_test.go`，验收加 apigw 集成测试 |
   | REQ-R1-5（G6 延迟无落点、与 SLO 口径不一） | 已修正：T5 基准测试记录、P5 压测确认；§15 说明 SLO 阈值是告警口径 |
   | REQ-R1-6（推迟项未登记） | 已修正：新增 P-N-15（P8 / P9）、P-N-16（按套餐配额，P4）；P-N-9 落地改为 P6 |
   | API-R1-4（`request_id` 去重策略未说明） | 已修正：与 iam 一致「只接受、不去重」，各 `request_id` 注释写明重复提交的后果 |
   | API-R1-5（试算、导出使用独立动作） | 已修正：两者改为 `product:thingModel:read`，菜单操作同步 |
   | API-R1-6（字段名缺单位） | 已修正：改名 `TextSpecs.max_length_bytes`、`StorageColumn.length_bytes`（线上编号不变） |
   | API-R1-7、SEC-R1-4（签名接口接受任意待签名串） | 已修正：请求改为 `device_name`、`et`、`nonce` 结构化字段，由 product 按协议拼接 |
   | API-R1-8（方法注释漏写错误场景） | 已修正：CreateProduct 的 `CATEGORY_NOT_FOUND`、CopyProduct 的配额、ResolveThingModel 的 `PRODUCT_TSL_VERSION_NOT_FOUND` |
   | DATA-R1-5（配额先查后改，Topic 类计数无锁） | 已修正：租户用量表条件 UPDATE（PG-46）；版本与 Topic 类在锁产品行后计数；补 Topic 类并发用例 |
   | DATA-R1-6、SEC-R1-8（路由表写入只靠代码断言） | 已修正：只约束写入的 RLS（读 `USING (true)`，写要求所属租户等于事务租户）+ 列级 GRANT（不授予 DELETE）；ADR-0034、PG-27、§8.3 同步 |
   | DATA-R1-7（阈值语义自相矛盾） | 已修正：台账记录 text 首次发布时的列宽上限，加长只与记录值比较 |
   | DATA-R1-8（jsonb 不保留规范字节） | 已修正：回读后 `Parse` + `Marshal` 重新生成并核对摘要，不一致返回 `INTERNAL` |
   | DATA-R1-9（`display_name` 索引无法用于前缀匹配） | 已修正：删除该索引，前缀过滤在每租户 ≤ 1000 行内完成 |
   | DATA-R1-10（TD-17 与映射归属矛盾） | 已修正：TD-17 改为映射只在 `protocol/tsl`，data 只转换 `StorageColumn` |
   | EVT-R1-6（`ResolveStorageSchema` 缓存键不可用） | 已修正：补偿路径不缓存，按超级表 singleflight |
   | EVT-R1-7（NATS 订阅授权只写在 pkg/authz 服务行） | 已修正：§13 单列「使用产品缓存的服务」订阅授权行，processor 示例加入该 subject |
   | EVT-R1-8、IMPL-R1-9（复用 iam Broadcast 的观测与 `errIgnored` 问题） | 已修正：P-C2 抽取 `pkg/mq/broadcast`（导出 `ErrIgnored`、解码函数，名称与指标由参数给出），iam 指标不变，`productclient` 自带组件 |
   | SEC-R1-3（耗时对齐无效） | 已修正：采用方案一，`productKey` 是否存在不作为机密，删除耗时对齐，只保留统一 `valid=false` |
   | SEC-R1-5（注册限速归属不明） | 已修正：§6.4、§9.2 写明由 device / connector 在调用前执行，列入 P-N-12 验收；product 不另设限流 |
   | SEC-R1-6（已知缺口登记错对象） | 已修正：改为「透传的用户令牌可在 60 秒内重放到密钥操作」，补偿为逐次审计与告警（apigw D16 已评估不按服务区分受众） |
   | SEC-R1-7（查看密钥的审计与明文顺序） | 已修正：新增 §6.6，审计提交后才解密返回；审计失败返回 `UNAVAILABLE` |
   | IMPL-R1-6（T2 验收依赖后续任务） | 已修正：T2 验收改为 T2 内可验证的条目，签名与 `ProductConfig` 条目移到 T5 |
   | IMPL-R1-7（审计摘要没有对应消息） | 已修正：新增 `ThingModelAuditSummary`，D16 引用 |
   | IMPL-R1-8（Authorizer 只有拒绝回调） | 已修正：P-C2 写明结果回调与方法列表预初始化，补单测验收 |
   | IMPL-R1-10（文件归属重叠与遗漏） | 已修正：T1 只拥有 `internal/service/internal.go`；T7 补 `prometheus.yaml` 抓取任务与本地 KEK（`IOT_PRODUCT_KEK` / `product_kek`） |

6. 第 2 轮评审（同样六个视角，37 条发现：8 个 major、29 个 minor，无 blocker）后再次修订设计、ADR-0033、proto 与规范，全部修正：

   | 发现 | 处理 |
   |---|---|
   | REQ-R2-1、DATA-R2-2（严格解析与 jsonb 回读使格式无法演进，配置回读不兼容 N-1） | 已修正：`Parse`（严格，导入）与 `ParseCanonical`（宽容，读取规范文档）分开；§5.5 写明 `starling.tsl/v1` 的演进规则、golden 测试冻结 `Marshal` 输出与两步上线（功能开关）；文档以规范字节原样存 text 列，读出核对摘要；台账带 `format`，高于支持值时拒绝规划；配置回读 `DiscardUnknown` 并补默认值；§18 回滚说明同步 |
   | DATA-R2-1（删除要素无需确认） | 已修正：新增收紧项 `element_removed`；兼容表、D8、§7.3、proto 注释同步。恢复已废弃要素与台账约束比较的附带建议未采纳：要素删除后设备上报已被拒绝，恢复相对当前状态是放宽 |
   | EVT-R2-1、IMPL-R2-6（已观测 revision 无法回退，与 `pkg/authz` 的类比不成立） | 已修正：重新回源仍更小时以权威结果为准、重置已观测值并计数告警；内部接口只读主库；`Handler.Reset` 不清除已观测 revision；删除「与 `pkg/authz` 相同」；§13 补主库切换与 PITR；ADR-0033、MQ-19 同步 |
   | SEC-R2-1（昂贵操作与事件量没有租户级约束） | 已修正：物模型计算类操作与发布按租户限流（`pkg/ratelimit.Local`，`RATE_LIMITED`）；事件存储 schema 字节计入 `tsl_bytes`；§12 补单租户滥用估算，§14、§15 补对策、指标与告警。未改为增量事件：累积 schema 使 data 的 DDL 与顺序无关（ADR-0033 方案 E），总量已由限流与配额约束 |
   | IMPL-R2-1（T2 缺转换器） | 已修正：proto ↔ `tsl.Model` 转换器与审计摘要移到 T2 |
   | IMPL-R2-2（指纹与 `.env.example` 归属分离） | 已修正：`.env.example` 的 product 段与 `configs/product.yaml` 移到 T1，T7 只做 compose 与 Makefile；§11 删去内部令牌私钥的指纹 |
   | IMPL-R2-3（去掉 `route` 标签使 allinone 共用 Registry 注册失败） | 已修正：选项改为 `route` 取固定值 `*`，P-C2 验收补共用 Registry 用例；D19、apigw G-N-6、T6 同步 |
   | IMPL-R2-4（T6 漏列 apigw 文档测试） | 已修正：`register_docs{_test,_integration_test}.go` 加入 T6 |
   | REQ-R2-2（`prop_ext` 取值编码不自描述） | 已修正：`StorageSchema.ext_properties` 改为 `ExtProperty{identifier, encoding}`，事件大小上界重算，Q9、TD-17 同步；`tsl.published` 样例重新生成 |
   | REQ-R2-3（两个 reason 未登记专用映射） | 已修正：协议 §4.5 登记 6100、6600 |
   | REQ-R2-4、SEC-R2-3（`productSecret` 明文返回方式的文字矛盾） | 已修正：协议 §2.1 分开写两种密钥；本记录 §1.3、§2.4 改正 |
   | REQ-R2-5（struct 与参数对象的取值规则缺失） | 已修正：§5.3 补规则表（缺字段允许、未定义字段拒绝、`dropped` 按数据点），协议 §4.10、proto 注释同步 |
   | REQ-R2-6（P-N-6、P-N-7 没有落地阶段） | 已修正：P-N-7 为 P-C2 后的下一个 iam 改动；P-N-6 评估后在 device T1 之前实施 |
   | API-R2-1（查看密钥先审计后解密） | 已修正：先解密再提交审计，解密失败无副作用 |
   | API-R2-2（大草稿响应不可回放） | 已修正：§9.1 与 `ThingModelService` 注释写明 409 后先读草稿；T7 e2e 加大模型用例 |
   | API-R2-3（中间路径掩码语义未定义） | 已修正：按字段类型的通用规则，补 `access.dynamic_registration` 用例 |
   | API-R2-4（新 rule 缺 metadata） | 已修正：按 rule 写明 metadata |
   | API-R2-5（试算与发布判定不完全一致） | 已修正：注释写明不含 etag、配额与频率；响应新增 4 个累积上限字段 |
   | API-R2-6（签名请求格式错误的映射） | 已修正：调用方先按协议校验格式，`INVALID_ARGUMENT` 同样映射 6603 |
   | API-R2-7（属性标识符注释缺 64 字节规则） | 已修正 |
   | DATA-R2-3（加锁顺序） | 已修正：D6 统一顺序（产品行 → 子表 → 用量行最后），补并发用例 |
   | DATA-R2-4（软删除产品无上限） | 已修正：每产品固定 4 KiB 计入 `tsl_bytes`，saga 清理时退还；规模估算改为含软删除的上界 |
   | DATA-R2-5（`prop_ext` 主键覆盖） | 已修正：Q9、P-N-5 登记主键须区分属性 |
   | DATA-R2-6（服务参数 60 KiB 放不进 `cmd_log`） | 已修正：`MaxServiceParamsBytes` 降为 16000，新增 P-N-17 |
   | DATA-R2-7（`pkg/tdx.FromTSL` 第二份映射） | 已修正：P-C2 删除 `FromTSL` 与 `TSL*` 常量 |
   | DATA-R2-8（合并的条件 UPDATE 无法区分配额） | 已修正：两条条件 UPDATE |
   | EVT-R2-2（读取顺序与隔离级别） | 已修正：REPEATABLE READ 只读事务，补并发用例 |
   | EVT-R2-3（负缓存与创建广播竞态） | 已修正：已观测记录保存 `change`，非删除时不写负缓存 |
   | EVT-R2-4（事件大小测试放错模块） | 已修正：移到 product T3，`protocol/tsl/tsltest` 提供最坏台账 |
   | EVT-R2-5（保留设备使 saga 无法结束） | 已修正：§6.5 写明处置与 runbook，P-N-11 saga 超时挂起并告警 |
   | SEC-R2-2（计数调用的身份） | 已修正：D13、§11、P-N-1 写明服务令牌源与清除上游令牌 |
   | SEC-R2-4（伪造 `product.deleted`） | 已修正：device 写墓碑前向 product 核实；messaging-nats §13、iam §14 剩余风险补充 |
   | IMPL-R2-5（`internal.go` 归属） | 已修正：移到 T5，T1 桩注册 Unimplemented |
   | IMPL-R2-7（`db.MigrateConfig` 不存在） | 已修正：改为本服务 `conf.MigrateConfig` |

7. 用 api-linter 行内豁免注释处理了 7 类规则：`identifier` 字段名（物模型术语，`core::0140::abbreviations`）、品类自引用（`core::0121::no-mutable-cycles`）、内部方法直接返回快照与发布返回版本资源（`core::0136::response-message-name`）、Topic 类不分页（`core::0158`），理由写在注释中。

### 2.3 验证结果

工作目录：主工作树 `main`（未提交）。

| 命令 | 结果 |
|---|---|
| `make proto` | 通过：reason 全局唯一（82 个），生成 Go 代码、OpenAPI 与 `docs/api/error-codes.md`；再次执行后生成文件的 SHA-256 与第一次一致 |
| `make lint-proto` | 通过：buf lint / format、api-linter（全部文件 0 个问题）、错误码文档与 proto 一致 |
| `make lint-breaking`（对比 `main`） | 通过（只新增文件） |
| `cd api && go build ./... && go test ./...` | 通过（含 `TestEventSamples`，以 `-update-event-samples` 生成 3 个新样例，已有样例未改写） |
| `cd api && golangci-lint run ./...`（`.cache/tools/bin`） | 0 个问题 |
| protovalidate 实测（临时测试，验证后删除） | 只带 `display_name` 的 `UpdateProduct`、只带 `runtime.offline_debounce = 0` 的 `UpdateProduct`、只带描述的 `UpdateCategory` / `UpdateTopicClass`、空物模型草稿、带 `+` / `#` 的订阅类 Topic 类通过；缺少查找键的 `ResolveProductConfig` 与含 `__` 的标识符被拒 |
| `cd services/apigw && go test ./...` | 通过（OpenAPI 聚合读取新增的 product 文档不受影响） |
| `cd services/iam && go test ./internal/data/catalog/ ./internal/service/` | 通过（目录对账只扫描 `iot.iam.v1`，未受影响） |
| `cd pkg && go test ./errorx/... ./grpcx/... ./httpx/...` | 通过 |
| `make docs-lint` | 通过：markdownlint 176 个文件 0 个问题；Mermaid 255 个图（134 个文件）渲染通过；改动记录与 ADR 命名检查通过 |
| 第 1 轮评审修订后重跑：`make proto`、`make lint-proto`、`make lint-breaking`、`cd api && go build ./... && go test ./...`、`make docs-lint` | 全部通过（reason 82 个不变；api-linter 0 个问题；`TestEventSamples` 通过，字段改名不改变线上编码，样例未重新生成） |
| 第 2 轮评审修订后重跑：`make proto`（两次）、`make lint-proto`、`make lint-breaking`、`cd api && go test -run TestEventSamples -update-event-samples .`（删除未提交的 `tsl.published` 样例后重新生成）、`go build ./... && go vet ./... && go test ./...`、`golangci-lint run ./...`、`cd services/apigw && go test ./...`、`make docs-lint` | 全部通过（reason 82 个不变；api-linter 0 个问题；`TestEventSamples` 通过；golangci-lint 0 个问题；Mermaid 255 个图渲染通过） |
| 最终门禁：`make proto`（执行前后 `api/gen` 与 `docs/api/error-codes.md` 的 SHA-256 一致）、`make lint-proto`、`make lint-breaking`、`make docs-lint`、`cd api && go build ./... && go vet ./... && go test ./...`（另以 `-race -count=1` 重跑）、`cd api && golangci-lint run ./...`（`.cache/tools/bin`） | 全部通过：reason 82 个；生成结果与工作树无差异；错误码文档与 proto 一致；markdownlint 176 个文件 0 个问题，Mermaid 255 个图渲染通过；golangci-lint 0 个问题。变更文件清单与 `git status` 一致 |

人工核对：33 个 RPC 都有 `(iot.common.v1.auth)` 与显式 `principal_types`；18 个变更方法（含有审计副作用的 `RevealProductSecret`）`audit: true`；Create 与有副作用的自定义方法带 `request_id`；内部方法为 `internal: true` + `PRINCIPAL_TYPE_SERVICE` 且没有 HTTP 映射；请求中的 repeated 字段都有上限；设计第 9.3 节的权限码清单与 proto 一致。

未执行：`make ci` 全量（本次只有文档、proto、生成代码与 api 模块测试，提交前执行）；`make check-generated` 在未提交时按预期报「存在未提交的生成文件」，未执行。

### 2.4 遗留问题与后续事项

| 对象 | 事项 |
|---|---|
| 评审 | 设计第 20 节 Q1～Q6 与 ADR-0033、ADR-0034 的所有者决定；评审后以设计收尾记录更新状态 |
| P-C1（0047） | `protocol/tsl`（设计第 5.6 节代码块中的 API，运行时校验器除外）与 `protocol/topic` 的 Topic 类校验 |
| P-C2（0048） | `pkg/authz` 调用方白名单、`pkg/mq/broadcast`、`pkg/dekstore`、`pkg/httpx` 耗时 histogram 的 `route` 取固定值选项、删除 `pkg/tdx.FromTSL` |
| T1～T7（0049～0055） | 见设计第 19 节；T6 同时修改 iam 目录与 iam 设计 §9.2 / §9.5 / §11、apigw 的耗时指标、可观测资产与 OpenAPI 文档测试 |
| 跨服务 | 附录 A：P-N-1、P-N-2（device 的设备计数接口与 `device-dom-product`）；P-N-3（processor 前置任务的运行时校验器）；P-N-4（connector 的 `topic.MatchFilter`）；P-N-5（data 的 `data-dom-tsl`、补偿回源、`prop_ext` 编码与主键）；P-N-7（iam 改用 pkg 实现）；P-N-17（`cmd_log` 参数列） |
