# product 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/product`（部署单元：1 个，`product serve`；一次性子命令 `migrate`；没有运维子命令） |
| 负责人 | product 设计者（P1） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | **待评审**（第 1、2 轮评审意见已处理，见第 21 节；ADR-0033、ADR-0034 已接受，第 20 节开放问题待评审与所有者决定） |
| 日期 | 2026-12-06（P1）；2026-12-24（P2：解析脚本、数据损坏的错误分类、调用方登记） |
| 实施阶段 | P1；P2 交付 G9、G10（第 19.2 节）；第 3 节列出后移到 P4、P6、P8、P9 的部分 |
| 关联 ADR | [ADR-0033 下游读取产品配置与缓存失效广播](../adr/0033-product-config-distribution-and-cache-invalidation.md)（已接受）；[ADR-0034 全平台唯一业务键的平台级路由表](../adr/0034-global-business-key-routing-table.md)（已接受）；依据：ADR-0005（TDengine）、ADR-0006（PG 分库与 RLS）、ADR-0012（脚本只在 script-runner 执行）、ADR-0014（类 Alink 协议，校验器在 `protocol`）、ADR-0019（STMT2 与在线加列实测）、ADR-0026（core 订阅广播的受控例外）、ADR-0027（服务身份调用）、ADR-0028（审计管道）、ADR-0029（GORM）、ADR-0042（脚本执行子进程）（索引见 [ADR 索引](../adr/README.md)） |
| 关联改动记录 | [0046 P1 product 设计与契约](../0046-product-design-and-contracts.md)；实现：0047（P-C1）、0048（P-C2）、0049（T1）、0050（T2）、0051（T3）、0052（T4）、0053（T5）、0054（T6）、0055（T7），见第 19.1 节；[0117 product 的 P2 修订设计](../0117-product-p2-revision-design.md)，任务见第 19.2 节 |
| 上游设计 | [总体设计](../architecture/platform-design.md) §2、§5.1、§5.3、§5.5、§6「product」、§10 P1；[P2 数据面共享契约](data-plane.md) §5.9、§5.10、§6.4、§8.3、§8.4、§16.8；[script-runner 设计](script.md) §5、§6.4、§6.5；[设备协议](../protocol/device-protocol-v1.md) §2、§3.3、§4.4～§4.10、§5、§9、§10.2、§10.3、§11；[iam 设计](iam.md) §8.4、§9.2、§9.5、附录 A N-13；[apigw 设计](apigw.md) §8.2、附录 A G-N-1、G-N-6 |

> **P3 增量设计。** [P3 接入设计](p3-integration.md) §4 定义 rule 与 alarm 的读取授权、物模型依赖及不兼容变更处理。规则不得用新单位重释旧样本。

[0248](../0248-p3-scope.md) 允许 rule 与 alarm 使用服务身份读取指定租户和产品 ID 的配置，并按明确的发布版本读取物模型。调用方必须验证版本及内容摘要。rule 开启 `RefreshChanges`，回源连续 3 次仍落后于已收到的修订时返回可重试错误，避免旧配置参与求值。存储模式、产品密钥和脚本内容继续沿用独立的调用方限制。

需要后台复核的调用方在 [productclient](../../pkg/productclient/cache.go) 启用 `RefreshChanges`，并运行缓存组件。收到更新或删除广播后，旧版本配置立即停止供读，已加载的键进入限速刷新队列。此机制不改变显式版本物模型的语义。

## 1. 背景

- **业务场景**：产品是一类设备的模型定义。租户先建产品（节点类型、数据格式、认证方式、运行参数），定义物模型（属性、事件、服务、自定义模块），发布物模型后才能接入设备并上报物模型类数据。product 管理品类与标准模板、产品、物模型（草稿、版本、回溯、导入导出、兼容性与行长预算检查）、解析脚本（草稿、版本、调试运行）和自定义 Topic 类，并把已发布的配置与物模型提供给 device、connector、processor、command、data，把已发布的脚本源码提供给 script-runner（总体设计 §2、§6）。
- **现状与问题**：`pkg/tdx` 已有 TDengine 类型映射（`FromTSL`）与预算校验（`CheckBudget`），事件契约登记了 `dom.product.tsl.published`，信封已有 `product_id` / `product_key` 字段；但 `protocol` 模块只有 `doc.go`，没有 TSL 与 Topic 校验库，并且以下问题在文档与代码中没有答案：
  - 物模型标识符字符集（协议 §2.1：允许大写与前导下划线）与 TDengine 列名（`pkg/tdx.ValidateIdent`：`[a-z][a-z0-9_]*`、不超过 64 字节）冲突：大小写不同的标识符映射到同一列；`c_{mod}__{prop}__{field}` 可能超过 64 字节；标识符自身含 `__` 时与 struct 字段列撞名。
  - 行长预算口径两处不同：TD-50 写「属性列合计」，`tdx.CheckBudget` 的 `RowBytes` 含 ts；不一致会出现「product 允许发布、data 建表失败」。
  - 校验器位置：总体设计 §5.3 写 `pkg/tsl`，TD-50、ADR-0014、协议 §4.5 写 `protocol/tsl`。
  - `productKey` 全平台唯一并且要在租户未知时定位租户，与租户表的 RLS、PG-27 / PG-28 冲突。
  - 下游的产品配置缓存没有失效事件（只有物模型发布事件），缓存在每个副本进程内，而 MQ-19 只允许 ADR 批准的广播。
  - 删除产品要求其设备全部删除（TD-60），但 device 尚未实现。
  - 「存储档位」被总体设计列为产品配置，而 iam 已把 `storage_tier` 定为租户级（TD-10）。
  - 数据格式为「透传 / 自定义」的产品与绑定脚本的自定义 Topic，依赖租户的解析脚本，而脚本只能在 script-runner 中执行（SEC-80），由谁存储、如何编号与发布需要确定（P2）。
- **与其他服务的关系**：apigw 把北向 REST 转码到 product；product 经 `pkg/iamclient` 调用 iam 解析角色权限，并订阅权限变更广播；device（P1）、connector / processor / command / data（P2）经 `InternalService` 读取已发布配置与物模型，经 `dom.product.product.changed` 广播失效缓存；script-runner（P2）经 `InternalService` 按版本读取已发布脚本，product 经 `pkg/scriptclient` 调用 script-runner 做脚本的调试运行与发布检查；data 消费 `dom.product.tsl.published` 执行 DDL；审计经 AUDIT 流交给 iam。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 品类与标准模板：平台级两级品类树，每个品类可带标准物模型；平台租户维护，所有租户只读 | 非平台租户调用写方法返回 `PERMISSION_DENIED`；以品类创建的产品，其物模型草稿与品类模板规范化后相同；迁移内置的标准品类可读 |
| G2 | 产品：增删改查、发布 / 撤销发布、复制；`productKey` 平台生成、全平台唯一、永不复用；`productSecret` 信封加密，明文只在「重置密钥」与「查看密钥」的专用响应中返回 | 并发创建 1000 个产品无重复 `productKey`；删除后同键不复用；库中只有密文；`Product` 资源不含密钥（返回它的写方法可由 apigw 回放）；重置后旧签名 `VerifyProductSignature` 返回 `valid=false`；查看密钥每次写审计、审计提交后才返回明文，且只允许用户主体 |
| G3 | 产品配置：节点类型、数据格式、认证方式、动态注册与 JITP 开关、令牌有效期、口令最大有效期，以及全部运行配置（心跳、离线防抖、校验模式、迟到阈值、设备日志、调试、数字 ID 兼容、布尔按整数、离线队列策略）；跨字段规则；已发布锁定接入配置 | 每条跨字段规则一个用例；已发布产品修改接入配置返回 `PRODUCT_PUBLISHED_IMMUTABLE`；`ProductConfig` 中所有配置项已填充默认值 |
| G4 | 物模型：草稿、发布、版本历史、回溯、导入导出；结构校验（含列名互不相同、取值最坏编码长度）、兼容性检查（以发布台账为准）、行长、列数与累积台账预算检查 | P1 验收 e2e「物模型发布、兼容性与行长预算检查」：发布成功、改类型被拒（`PRODUCT_TSL_INCOMPATIBLE`）、超预算被拒（`PRODUCT_TSL_BUDGET_EXCEEDED`）、收紧项（含删除已发布的要素）需确认；预算结果与 `pkg/tdx.CheckBudget` 的对照测试一致；任意两条不同路径的列名不相等（fuzz 断言）；1000 个属性的物模型发布 P99 < 1s |
| G5 | Topic 类：增删改查，路径与实例化长度校验，每产品 ≤ 50 个 | 协议 §3.3 的每条规则一个用例；`protocol/topic` 有 fuzz 测试 |
| G6 | 下游契约：`InternalService`（配置、物模型、存储 schema、动态注册签名）、`dom.product.product.changed` 广播、`dom.product.tsl.published` 携带累积存储 schema、`dom.product.product.deleted`；`pkg/productclient` | 内部接口 P99 < 20ms（不含物模型文档 > 100 KiB 的情形；T5 以基准测试测量并记入改动记录，P5 压测确认；SLO 告警阈值见第 15 节）；每类写操作在同一事务内写出事件（outbox 断言）；`productclient` 的广播失效、在途回源不回填旧值、回源期间到达更大广播不误判为回退（一次读取最多回源 3 次）、权威 revision 回退后自愈、订阅确认与重连后标记待复核并限速回源（不清除已观测 revision）、负缓存（含与 `CHANGE_CREATED` 的竞态）用例通过 |
| G7 | 安全与多租户：全部租户表 RLS；BOLA 统一 `*_NOT_FOUND`；全部变更审计；服务主体按调用方白名单（N-13） | 越权矩阵覆盖全部对外 RPC × 主体类型（USER / APP / SERVICE）× 有无权限码 × 他租户资源；未登记的服务主体调用内部接口被拒并计数 |
| G8 | 接入与运维：apigw 后端登记（G-N-1）与 HTTP 指标方案（G-N-6）；iam 菜单与角色模板登记；指标、追踪、日志、看板、告警、SLO、runbook；compose 部署与 e2e | `make up` 后经 apigw 走通 e2e；`iot-product` 看板与告警规则测试通过 |
| G9 | 解析脚本（P2）：草稿、不可变版本、调试运行、发布与回溯；Topic 类绑定脚本；`DATA_FORMAT_RAW` 产品发布前要求已有脚本；script-runner 按版本读取 | USER 与 APP 主体都能完成「保存草稿 → 调试运行 → 发布 → 启用 Topic 类 → 发布产品」；不能编译、顶层代码抛出异常或超时、缺少必需入口、内容未变的草稿不能发布；发布提交后 `ResolveProductScript` 立即返回该版本，processor 在秒级使用新版本；最新版本源码损坏时，以相同内容重新发布得到新版本；script-runner 不可用时只有调试运行与发布失败，已发布的脚本不受影响 |
| G10 | 下游能区分单个产品的数据损坏与 product 整体故障（P2） | 第 9.5 节列出的情形都返回带 `cause=data_corrupted` 与 `product_id` 的 `INTERNAL`；panic 与数据库未预期错误不带 `cause` |

## 3. 非目标

| 能力 | 处理 | 理由 |
|---|---|---|
| 解析脚本的执行、语法解析与运行环境 | 归 script-runner（[script 设计](script.md)） | 脚本只在 script-runner 执行（ADR-0012、AGENTS.md §8）；product 只存储源码，不引入 JS 引擎（SEC-82） |
| 调试运行返回脚本抛出的消息与 `console` 输出 | 不做（D24、第 20 节 Q11） | 错误类型、行列号与完整返回值已能定位问题；任意文字会让设备数据多一条进入响应与浏览器的路径 |
| 直接切换到旧脚本版本、停用或删除已发布脚本 | 不做：回溯后重新发布（D25）；停止使用时关闭 Topic 类的 `script_enabled` | `script_version` 是最新已发布版本，下游的缓存与熔断都以版本号为键 |
| 数据格式「透传 / 自定义」的编解码 | 归 processor、command，经 script-runner 执行 | product 只保存 `DATA_FORMAT_RAW` 与脚本，并保证已发布的透传产品有可用脚本 |
| 动态注册与 JITP 的运行链路 | **P4**（总体设计 §10）；P1 保存开关，并交付 `VerifyProductSignature` 契约与实现 | device / connector / pki 的运行链路见[设备凭据](p4-credentials.md) |
| 产品设备数配额（免预注册模式）、按套餐区分的产品数与物模型存储配额 | **P4**，见[配额与计量](p4-quota.md)（附录 A P-N-12、P-N-16）；P1 使用部署级配额（D14） | 协议 §2.6 没有给出数值；配额体系在 P4 |
| 删除产品后的清理（TDengine `prop_{pid}`、`rprop_{pid}` 等） | **P4**（TD-60），见[清理与注销](p4-purge.md)第 7.2 节；P1 删除要求「无设备」 | 跨服务清理在 P4 |
| LwM2M 映射、网络组件（TCP 拆包 / 协议插件）、云云对接适配（CTWing / OneNET） | **P6** | 依赖 connector-coap / tcp 与云云对接（总体设计 §10） |
| 边缘节点类型的点位映射 / 视频节点类型的联动 | **P8 / P9**（附录 A P-N-15）；P1 可以创建这两种节点类型的产品 | 依赖 edge、video |
| 产品级存储档位 | **不做**：存储档位为租户级（iam `storage_tier`、TD-10）；如需产品级覆盖，由 data 设计提出 | 档位库路由由 data 按租户维护，产品级档位会使同一租户的数据分散在多个档位库 |
| 产品级「协议主版本」配置 | 不建字段：当前只有 v1；协议 v2 发布时兼容新增（缺省即 v1） | 只有一个合法取值的字段没有用途 |
| 物模型运行时校验器（`protocol/tsl`，产出 6101～6108） | **P2**，已由 processor 的前置任务交付（0115，附录 A P-N-3）；职责边界、要求与 API 见第 5.6 节 | product 只在发布时做静态检查，运行时校验的消费者是 processor、command |
| `protocol/topic` 的 Topic 过滤匹配（ACL） | **P2**，已由 connector 的前置任务交付（0113，附录 A P-N-4） | product 只需要 Topic 类校验 |
| 租户自定义品类 | 不做；租户以「复制产品」复用模型 | 品类是平台目录 |
| Alink 原格式物模型的导入 | **P6** 云云对接适配前评估（附录 A P-N-9） | 规范格式已覆盖导入导出；格式转换需要对照验证，云云对接是第一个需要它的场景 |
| 产品的部门数据范围 | 不做（D15） | 产品是租户内共享的模型定义 |
| Helm 生产部署 | P5 | 0088 已提供服务模板，P5 集成全量依赖并演练 |

## 4. 架构

```mermaid
flowchart LR
  subgraph callers["调用方"]
    GW["apigw（REST 转码、用户 / 应用主体令牌）"]
    DN["下游服务：device（P1）、connector、processor、command、data、script-runner（P2）"]
  end
  subgraph product["services/product（product serve）"]
    direction TB
    SRV["service 传输层<br/>CategoryService · ProductService · ThingModelService · ScriptService · TopicClassService · InternalService"]
    BIZ["biz 领域层<br/>品类 · 产品与配置规则 · 物模型发布（protocol/tsl）· 解析脚本 · Topic 类（protocol/topic）· 配额"]
    DATA["data 数据层<br/>GORM 仓储 · 路由表 · outbox / 审计 · DEKStore · productSecret 加解密 · device 计数客户端"]
    BG["后台组件<br/>outbox relay（leader outbox.product）· iam 权限变更广播订阅"]
    SRV --> BIZ
    DATA --> BIZ
    BG --> DATA
  end
  subgraph deps["依赖"]
    PG[("PostgreSQL iot_product")]
    BUS[["NATS JetStream DOMAIN / AUDIT"]]
    IAM["iam InternalService（ResolveRolePermissions）"]
    DEV["device InternalService（产品设备数，device P1 交付）"]
    SCR["script-runner InternalService（RunDraftScript，租户所在池，P2）"]
    KMS["KMS / OpenBao Transit"]
  end
  GW -->|"gRPC + apigw 签发的内部主体令牌"| SRV
  DN -->|"InternalService（服务令牌，按调用方白名单）"| SRV
  DATA --> PG
  DATA --> KMS
  DATA -->|"删除产品前计数"| DEV
  DATA -->|"pkg/scriptclient：草稿调试运行、发布检查"| SCR
  BIZ -.->|"pkg/iamclient：角色权限"| IAM
  BG -->|"outbox → dom.product.* / audit.product.*"| BUS
  BUS -->|"core 订阅 dom.iam.permission.changed"| BG
  BUS -.->|"core 广播 dom.product.product.changed（每个副本）"| DN
```

**组件说明**

| 组件 | 职责 | 部署单元 / 副本 | 备注 |
|---|---|---|---|
| service | proto ↔ 领域模型、update_mask 白名单、AIP-160 过滤、分页令牌、proto ↔ `tsl.Model` 转换 | `product serve`，≥ 2 副本 | grpcx 拦截器完成认证、主体类型、权限码与 protovalidate；服务主体按调用方白名单（D18） |
| biz | 用例编排；产品配置的默认值与跨字段规则、状态机、配额；经 `protocol/tsl` 做物模型结构 / 兼容 / 预算判定；解析脚本的发布规则与版本；经 `protocol/topic` 做 Topic 类校验 | 同上 | 不依赖 proto / pgx / GORM / nats / pkg/crypto（depguard）；可依赖 `protocol` 模块 |
| data | GORM 仓储、Transactor（RLS）、平台级表、outbox 与审计写入、DEKStore、`productSecret` 的生成与信封加密、device 计数客户端、草稿运行客户端（`pkg/scriptclient`） | 同上 | `internal/data/{migrations,models_*.go}` |
| 后台组件 | outbox relay（leader `outbox.product`）；`pkg/iamclient.Broadcast` 订阅 `dom.iam.permission.changed` | 每副本运行，relay 只在 leader 上运行 | 均为 `app.Component` |
| `product migrate` | goose 迁移（含平台级品类种子、`mq_outbox` / `mq_inbox`、DEK 表与角色参数化 GRANT） | K8s Job / compose 一次性服务 | 账号 `product_migrator` |

product 不使用 Valkey（物模型与解析脚本操作的限流按副本在进程内执行（D14），没有验证码与去重状态；下游缓存在调用方进程内），也没有 JetStream durable consumer（只有 iam 权限广播的 core 订阅），因此不需要 Valkey ACL 用户与 DLQ 发布权。

**关键设计决策**

| # | 决策 | 理由 / 出处 |
|---|---|---|
| D1 | `productKey` 为 11 位 base62（`crypto/rand` 拒绝采样），由平台生成；全平台唯一由平台级路由表 `product_key_route` 的唯一约束保证，并同时用于「按 `productKey` 定位租户」：路由行与产品行在同一租户事务内写入，删除只写墓碑，键永不复用。路由行以 `INSERT … ON CONFLICT (product_key) DO NOTHING RETURNING id` 写入，没有返回行即键已被占用，在同一事务内换键重插（不产生会使事务中止的 23505），最多 3 次。产品表另有全局唯一索引 `uk_product_product_key` 作为第二道约束（唯一约束不受 RLS 影响）。路由表的写入由数据库约束：按租户的写入策略与列级 GRANT（第 8.3 节）。PG-27 增加「路由表」例外 | ADR-0034；协议 §2.1；PG-22、PG-27、PG-28 |
| D2 | `productSecret` 为 32 位 `[A-Za-z0-9]`，`pkg/crypto.Envelope` 信封加密存 `secret_cipher` + `key_version`（AAD `{tenant_id, product, secret, 产品 ID}`），事务外加密后再进事务写行（与 iam 相同，PG-43）；`Product` 资源不含密钥字段，明文只在 `ResetProductSecret` 与 `RevealProductSecret` 的专用响应中出现（两者只允许用户主体，查看有单独权限码并且审计提交后才返回明文，第 6.6 节）；创建与复制后需要明文时经 `RevealProductSecret` 查看，每次明文暴露都有审计。因此返回 `Product` 的写方法都可由 apigw 回放，只有这两个方法不可回放（apigw D10）。动态注册签名由 product 在 `VerifyProductSignature` 中按协议拼接待签名串并以常量时间校验，密钥不离开 product | SEC-04、SEC-23、SEC-25、PG-63；协议 §2.6；apigw D10 |
| D3 | 品类与标准模板是**平台级表** `product_category`（PG-27 原文点名「标准品类模板」）：标准品类以迁移种子写入（PG-56 允许平台级表种子数据），之后由平台级接口维护；写方法要求调用方的操作者租户（`Principal.ActorTenantID()`）为平台租户 `00000000-0000-7000-8000-000000000001`；模板只在创建产品时复制，之后与产品无关 | PG-27、PG-56；iam D3 |
| D4 | 产品状态机只有「开发中 / 已发布」（第 7.1 节）。`node_type`、`data_format`、`category` 创建后不可改；已发布时锁定 `access`（接入配置）、禁止删除、Topic 类只能新增或开关解析脚本（D26）；`display_name`、`description`、`runtime` 任何状态都可改；物模型在任何状态下都只能兼容发布（D8），解析脚本在任何状态下都可以发布新版本，两者与产品状态无关 | 已上线设备依赖接入配置与 Topic 类；运行配置与脚本可在线调整 |
| D5 | 物模型以**整体文档**存储：草稿表每产品一行（规范化 TSL JSON 的字节原样存入 `text` 列，不用 jsonb，第 5.5 节；etag = `revision`）；版本表每次发布一行，不可变；台账表每产品一行，保存累积的要素签名与存储列。不采用逐要素表：草稿总是整体编辑、整体校验，发布需要完整模型，版本是不可变快照，没有按要素查询的需求；逐要素表会把一次发布变成数千行写入与复杂的差异计算 | PG-17（物模型定义快照）；文档上限 512 KiB 超过 PG-17 推荐的 64KB，见 Q4 |
| D6 | 并发控制：草稿更新与发布都校验草稿 etag；版本号 = 当前最新 + 1，`uk_product_tsl_version_tenant_id_product_id_version` 兜底；物模型发布与 Topic 类变更都递增产品 `revision`。**统一加锁顺序**：一切写事务先 `SELECT product … FOR UPDATE`（物模型草稿的更新、导入、回溯与发布，脚本草稿的更新、回溯与发布，Topic 类、删除；复制对源产品为 `FOR SHARE`），再写草稿、版本、台账、Topic 类，**最后**条件更新租户用量行 `product_tenant_usage`（创建与复制没有已存在的产品行，同样把用量行放在最后），使全租户共用的用量行持锁最短，并消除「草稿行与用量行」逆序加锁的死锁 | API-40～42、PG-44、PG-45 |
| D7 | 标识符在**定义期**收紧为 `^[A-Za-z][A-Za-z0-9]*(_[A-Za-z0-9]+)*$`（协议 §2.1 字符集的子集：不以下划线开头或结尾、不含连续下划线），不超过 64 字节；同一作用域内不区分大小写唯一。作用域：**顶层作用域**为全部模块标识符与默认模块的属性、事件、服务标识符合计（默认模块的 struct 属性 `pump` 的字段 `speed` 与模块 `pump` 的属性 `speed` 都展开为 `c_pump__speed`，必须放在同一作用域）；每个自定义模块内的属性、事件、服务合计；同一 struct 的字段；同一参数列表。struct 字段（含 array 元素 struct 的字段）不得命名为 `value`、`time`（不区分大小写），使属性上报的包装形式没有歧义（协议 §5.1）。带模块前缀的完整标识符 `{module}:{identifier}` 不超过 64 字节（`event.event_id` 为 `VARCHAR(64)`）；展开后的列名（小写）超过 64 字节时发布被拒。不采用序号或哈希映射：列名保持可读并可由任何服务按规则推导（ADR-0033 约定 8） | TD-12、TD-16；`pkg/tdx.ValidateIdent`；协议 §5.1 |
| D8 | 兼容性以**发布台账**（全部已发布版本的累积要素与存储列）为准，不只比较上一版本：已发布的标识符不能改类型、不能改存储位置、不能改要素种类与大小写；删除即废弃（列保留并继续占用预算，标识符只能以原类型恢复）。删除最新已发布版本中的要素（模块、属性、事件、服务、参数、struct 字段）与收紧取值约束（缩小范围、删除枚举项、缩短文本或数组上限、读写改只读、改事件级别或服务调用方式）都是收紧项，发布须 `acknowledge_warnings = true`：严格校验模式下设备继续上报已删除的属性会使整条报文被拒（协议 §5.1），比删除枚举项的影响更大；其余变化兼容 | 总体设计 §5.3；TD-30；第 5.4 节 |
| D9 | 行长预算口径与 `pkg/tdx.CheckBudget` 完全一致：`8（ts）+ Σ 累积列字节数 < 40960`；`1 + 累积列数 + 3（标签）≤ 4096`；累积列含已废弃列，VARCHAR 取历史最大宽度。`protocol` 不能依赖 `pkg`，常量与映射在 `protocol/tsl` 中保留一份，由 product 的 data 层对照测试（golden）保证两边结果相同；TD-50 文字随本设计改为「含 ts」 | TD-49、TD-50；AGENTS.md §3.1 |
| D10 | text 的存储位置在属性**首次发布时确定并固定**：`max_length` 不超过扩展阈值（服务配置 `tsl.text_ext_threshold`，默认 1024 字节，范围 64～4096）存 `VARCHAR(max_length)` 列，否则写入 `prop_ext`；array 一律写入 `prop_ext`；含超阈值 text 字段的 struct 整体写入 `prop_ext`，其余 struct 展开为列。台账为每个按列存储的 text（含 struct 字段）记录首次发布时的阈值作为它的列宽上限，之后加长只与这个记录值比较，因此修改阈值只影响之后首次发布的属性。text 的最大长度上限取协议的 10 KiB（10240 字节），不取 `tdx.MaxVarcharLen`（列宽受阈值约束，不会接近 16 KiB）。**取值上限在定义期保证**：`prop_ext` 单值不超过 16 KiB、`event.params` 不超过 16000 字节、服务输入与输出参数各不超过 16000 字节（`cmd_log` 归档，附录 A P-N-17），按类型约束计算的最坏编码长度超过上限的定义被拒（第 5.3 节 `value_size_exceeded`），因此满足类型约束的取值一定放得下，运行时超限的取值必然先违反类型约束（6102 / 6103 / 6106 / 6108）；`prop_ext` 中的 text 取值存原始 UTF-8 而不是 JSON 字符串（TD-17），使 10 KiB 的 text 属性不受转义膨胀影响 | TD-17、TD-51；协议 §4.7；L-51 |
| D11 | 下游以 `InternalService` 为权威来源并在进程内缓存（按 `productKey` / 产品 ID，记录 `revision`；物模型按版本缓存）；任何改变下游可见配置的写操作递增 `revision` 并在同一事务内发布 `dom.product.product.changed`。各副本 core 订阅后按 `productKey` 与产品 ID 两种键记录已观测到的最大 `revision`：缓存条目小于它即失效；回源结果小于它时不写入缓存并重新回源（在途回源不回填旧值）；只有重新回源的结果仍小于该次回源开始时的已观测值，才以权威结果为准并重置已观测值（权威库回退或伪造广播，计数告警，不出现无法自愈的不可用）；回源期间到达更大的广播属于正常竞态，一次读取最多回源 3 次，第 3 次仍被超过时返回结果但不写缓存；processor 遇到不存在的标识符、connector 自定义 Topic ACL 未命中时按键限速复核（第 6.3 节）；内部接口只读主库；订阅确认、NATS 重连与 slow consumer 时把全部条目标记为待复核，在 TTL 内继续使用并限速回源（不整体清空，避免全局回源风暴；已观测 revision 保留）；TTL 5 分钟（± 10% 抖动）兜底（MQ-19 第三项受控例外） | ADR-0033；LAY-43 |
| D12 | `dom.product.tsl.published` 携带**累积存储 schema**（列名、类型、宽度、首次版本、是否废弃，`prop_ext` 属性清单及每个属性取值的编码，累积行长），不携带物模型全文；processor / command 经 `ResolveThingModel` 取规范化文档；data-writer 各副本在进程内缓存存储 schema，版本落后、出现未知属性或写入补偿时经 `ResolveStorageSchema` 回源（ADR-0033 约定 7）。累积列为空时 data 不建 `prop_{pid}`，累积列首次非空时再建（TDengine 超级表至少需要一个数据列）；累积量由发布预算限定（第 5.4 节），单个事件大小有界；事件总量由发布频率上限与「事件存储 schema 字节计入租户物模型存储配额」限定（D14） | ADR-0033；TD-27、TD-28；`pkg/tdx` schema 校验 |
| D13 | 删除产品要求「开发中」且「无设备」，删除前经 device 的内部接口取该产品的设备数（附录 A P-N-1）。计数客户端以 product 的服务身份调用，用同一组 `service_token.keys` 另建受众为 `iot-internal` 的服务令牌源（`authn.NewServiceTokenSource`），出站前清除上游主体令牌（与 `pkg/iamclient` 的 `asService` 相同），使请求以 SERVICE(product) 到达 device，用户令牌不被转发。软删除（`deleted_at`）、路由墓碑、`product.deleted` 与 `product.changed` 同事务提交。device 消费 `product.deleted`，在本库写产品墓碑并按冻结窗口分批清理，窗口外的设备保留并告警。建设备的事务按墓碑串行化判定，独立于配置缓存（第 6.5 节、P-N-2）。`DROP STABLE prop_{pid}` 由 P4 的产品清理执行（P-N-11）。`DeviceCounter` 调用 device 内部计数接口，不可达时返回 `UNAVAILABLE`，拒绝删除。部署时先升级 product 再开放建设备（第 18 节、[device 设计](device.md)第 18、19 节） | TD-60；第 6.5 节 |
| D14 | 配额与限流。**配额**：每租户产品数（`quota.products_per_tenant`，默认 1000，只计未删除的产品）与每租户物模型存储（`quota.tsl_bytes_per_tenant`，默认 1 GiB）记在租户用量表 `product_tenant_usage`，按 PG-46 用条件 UPDATE 原子增减（没有返回行即超额）。`tsl_bytes` 的计费口径：草稿的规范文档字节；每个版本的规范文档字节加该版本 `tsl.published` 存储 schema 的编码字节（发布事件的总量因此受配额约束）；每个产品（含软删除未清理的）固定 4 KiB（覆盖产品行、路由行、台账等，使「反复建产品再删除」受配额约束）；解析脚本草稿与每个脚本版本的源码字节也计入 `tsl_bytes`（D23）；软删除产品的字节在 P4 清理产品时才退还。每产品已发布版本 500 个（发布事务内 `SELECT product … FOR UPDATE` 后以 `thing_model_version` 判定；脚本版本另计 500 个，以 `script_version` 判定）、Topic 类 50 个（协议常量，创建事务内锁产品行后计数）；物模型要素数量为结构上限（第 5.3 节）。超出返回 `QUOTA_EXCEEDED`（metadata `quota`）。**限流**：解析、校验与规划物模型的操作（草稿的更新、导入、回溯，试算，发布）按租户在每个副本内用 `pkg/ratelimit.Local` 令牌桶限流（`ratelimit.tsl_compute`，默认每副本每租户 2 次/秒、突发 10），发布另有频率上限（`ratelimit.tsl_publish`，默认每副本每租户 10 次/分钟）；解析脚本的草稿更新、回溯、调试运行与发布以同样方式限流（`ratelimit.script_draft`、`ratelimit.script_publish`，默认值与物模型相同）；限流在事务之前判定，超出返回 `RATE_LIMITED`（`RESOURCE_EXHAUSTED`，metadata `retry_after_ms`，无副作用，API-82）。按副本计数，平台总量为「副本数 × 每副本限额」。P4 起两项配额的限额改由套餐与租户覆盖值给出，不再使用 `quota.*` 配置，见[配额与计量](p4-quota.md)（P-N-16） | 协议 §3.3；PG-46；设计 §10 P4；第 12 节「单租户滥用」 |
| D15 | 产品**不受部门数据范围约束**：产品是租户内共享的模型定义（设备按部门归属，在 device 中受数据范围约束），按租户隔离（RLS + 显式 `tenant_id` 条件），访问由权限码控制；他租户资源统一 `*_NOT_FOUND` | iam §8.4（数据范围契约只约束「受数据范围约束的资源」）；SEC-52 |
| D16 | 审计：全部变更方法 `audit: true`，在业务事务内经 `pkg/audit.Recorder` 写 outbox（`audit.product.{entity}.{action}`）；实体 `product`、`category`（审计租户为平台租户）、`thing_model_draft`、`thing_model_version`、`script_draft`、`script_version`、`topic_class`；物模型两类实体的 Old / New 使用 `ThingModelAuditSummary`（`content_sha256`、版本号、要素计数），解析脚本两类实体使用 `ScriptAuditSummary`（`source_sha256`、字节数、版本号、已实现的入口），都不记全文（审计单值上限 32 KiB）；调试运行没有写操作，但会执行租户代码，每次执行记 `script_draft.executed`（`ScriptRunAuditSummary`，不含源码、输入与输出）；`RevealProductSecret` 记 `product.secret_revealed`（不含密钥），审计提交后才返回明文（第 6.6 节） | ADR-0028；SEC-25、SEC-120 |
| D17 | 导入导出使用规范 TSL JSON（`starling.tsl/v1`，第 5.5 节）：同步执行（文档 ≤ 512 KiB、解析校验在毫秒级），不建任务资源；导出只针对已发布版本，导入只覆盖草稿。解析分两个入口：导入等不受信的输入用严格解析 `tsl.Parse`（未知字段、重复键、超深嵌套一律拒绝）；读取 product 产出的规范文档（库内回读、`ResolveThingModel` 的调用方、SDK 与模拟器读取导出文档）用宽容解析 `tsl.ParseCanonical`（忽略未知的可选字段，遇到未知的 schema 版本、数据类型或枚举取值显式报错）；格式只按第 5.5 节的演进规则变化 | API-70 的「超过 30 秒」前提不成立；SEC-60；协议 §4.10「宽进严出」 |
| D18 | 鉴权：grpcx 的 `Authorizer` 为调用方白名单包装器（P-C2 从 iam `server/authorizer.go` 抽取到 `pkg/authz`）：USER / APP 委托 `authz.New(iamclient, authz.WithStrictServiceScopes())`；SERVICE 按 `internal.callers`（服务名 → 权限码）逐方法放行，放行与拒绝都经结果回调计数（未登记的调用方归为 `unknown`，拒绝序列按「调用方 × 内部方法」预先初始化）。对外写方法允许 USER 与 APP（开放平台集成），但 `ResetProductSecret`、`RevealProductSecret` 与品类写方法只允许 USER | iam 遗留 N-13、§9.2；API-121 |
| D19 | apigw 接入时 G-N-6 选方案 (b)：`iot_http_request_duration_seconds` 不再按路由区分，实现为保留 `route` 标签、取值固定为 `*`（`pkg/httpx` 新增选项，P-C2）：标签名集合与帮助文本不变，allinone 中与按路由取值的入口共用一个 Registry 时仍能同时注册（client_golang 要求同名指标的标签维度一致）；按 RPC 的延迟由后端 `grpc_server_handling_seconds` 提供；`iot_http_requests_total` 的 `route` 照常取路由模板 | apigw 附录 A G-N-6；OBS-12：product 新增 29 条路由，与 iam 的约 68 个组合合计约 97 个，按 13 条序列 / 组合约 1260 条，超过单指标 1000 的上限，device、pki 接入后继续增长；方案 (a) 的例外会随服务数无界扩大 |
| D20 | 数据访问用 GORM（ADR-0029）；列表、过滤、字段掩码、etag、分页辅助与编码注册表使用与 iam 共用的公共包（附录 A P-N-6，0059 抽取）：列表类型与 filter / order_by 解析用 `pkg/listing`（biz 可引用），列白名单与过滤、排序、分页的 SQL 用 `pkg/db` 的 `FilterColumn` / `ApplyFilter` / `ApplyOrder` / `ApplyPage`，page_token 用 `pkg/pagination.Pager`，字段掩码、etag、资源名解析与编码注册表 `Codec` 用 service 层的 `pkg/aip` | PG-38、PG-39、PG-71～PG-74 |
| D21 | 校验器、规则与 TSL 到 TDengine 列的映射都在 `protocol/tsl`（TD-17、TD-50、ADR-0014、协议 §4.5）：映射由 product 在发布时计算并经 `StorageSchema` 下发，data 只把 `StorageColumn` 转为 `tdx.Column`；总体设计 §5.3 的 `pkg/tsl` 与 TD-17 的「由 data 实现映射」随本设计改正 | 文档优先级（AGENTS.md）；ADR-0033 方案 G 的缺点 |
| D22 | 任务拆分：P-C1（`protocol/tsl`、`protocol/topic`）、P-C2（pkg 补强）→ T1～T7（第 19.1 节）；P2 为 PS-1～PS-4（第 19.2 节） | apigw D15 的拆分方式 |
| D23 | 解析脚本的存储：每个产品一份，与数据格式无关。草稿表每产品至多一行，首次保存时插入；版本表每次发布一行，只插入。源码（≤ 128 KiB）原样存 `text` 列，不用对象存储：脚本通常几 KiB，与产品的版本号、配额在同一事务内提交更简单，读取是一次主键级查询。源码字节计入租户用量 `tsl_bytes`，不另设租户级配额：两者占用同一个库，一个上限、一次条件 UPDATE、一条告警即可约束 | SEC-62；PG-46；数据面契约 §8.4；第 20 节 Q12 |
| D24 | 发布前经 script-runner 检查：以空报文调用一次 `RunDraftScript`，由响应的 `implemented_functions` 得到脚本定义了哪些入口，结果写入版本行；该字段为空说明源码不能编译、顶层代码没有正常执行完，或没有任何入口，草稿不能发布。`DATA_FORMAT_RAW` 产品必须实现 `rawDataToProtocol`，有 Topic 类启用脚本时必须实现 `transformPayload`。检查在事务之外进行，事务内按草稿的 `revision` 确认内容没有变化。调试运行只针对已保存的草稿，返回错误类型、行列号、耗时与完整输出，不返回脚本抛出的消息与 `console` 输出 | product 不解析脚本（SEC-80、SEC-82）；PG-43；script 设计 §6.5；第 20 节 Q11 |
| D25 | 版本号按产品从 1 递增，`script_version` 恒为最新已发布版本。回到旧版本分两步：`RevertScriptDraft` 把旧版本写回草稿，`PublishScriptDraft` 生成新版本，做法与物模型相同。最新版本存储的源码与其摘要不符时，允许以相同内容重新发布 | 数据面契约 §8.4；下游缓存与熔断以（租户, 产品, 版本）为键，指回旧版本号会沿用它的熔断状态；`IotScriptSourceMismatch` 的处置是重新发布 |
| D26 | `TopicClass.script_enabled` 可写。启用要求 Topic 类有 `pub` 权限，且最新脚本版本实现了 `transformPayload`；与产品的数据格式无关。已发布的产品也可以开关：它只改变平台对上行的处理，不影响设备的发布与订阅权限。产品行锁使「启用 Topic 类」与「发布脚本」串行化，任一时刻都满足「有 Topic 类启用脚本，则最新版本实现了 `transformPayload`」。复制产品时一律复位为关闭 | 协议 §10.2；数据面契约 §5.10、§8.4；第 20 节 Q13 |
| D27 | `ResolveProductScript` 原样返回存储的源码与摘要，不自行核对，也不限流。核对由 script-runner 完成：它以 `cause=source_mismatch` 只隔离该版本；product 若因摘要不符返回 `INTERNAL`，script-runner 会按依赖故障返回 `UNAVAILABLE`，一个产品的数据损坏就会打开整个池的熔断。出于同样的原因，它不读取也不解码产品的接入与运行配置：除数据库故障外，单个产品的数据问题不会使它返回 `INTERNAL`（第 6.9 节）。限流也会产生同样的后果，而调用量由 script-runner 的缓存与 singleflight 约束（第 12 节） | 数据面契约 §8.3、§8.4；script 设计 §6.4 |
| D28 | 服务标识符不得以 `_reply` 结尾（含模块内的服务）：服务 `x_reply` 的请求 Topic 与服务 `x` 的应答 Topic 相同，平台与 SDK 都会把它识别为应答。由 `Ledger.Plan` 判定，只约束台账中没有的服务，在试算与发布时报告；不放进 `Validate`，因为 `ParseCanonical` 会执行它，已发布的物模型将无法读取 | [0113](../0113-protocol-topic-acl.md) 第 2.4 节；协议 §3.2；第 18 节「已发布的台账不能变为非法」 |

## 5. 领域模型

### 5.1 概念与关系

| 概念 | 说明 | 所在表 |
|---|---|---|
| 品类 Category | 平台级两级树，可带标准物模型（标准模板） | `product_category`（平台级） |
| 产品 Product | 租户内的设备模型；`productKey` / `productSecret`、节点类型、数据格式、接入配置、运行配置、状态 | `product` |
| 产品键路由 | `productKey` → 租户、产品 ID；删除墓碑 | `product_key_route`（平台级路由表） |
| 接入配置 AccessConfig | 认证方式、动态注册、JITP、令牌有效期、口令最大有效期（connector、device 使用） | `product.access_config` |
| 运行配置 RuntimeConfig | 心跳、离线防抖、校验模式、迟到阈值、日志 / 调试、数字 ID、布尔编码、离线队列策略（processor、command、data、scheduler 使用） | `product.runtime_config` |
| 物模型草稿 | 每产品一份，可随时编辑 | `product_tsl_draft` |
| 物模型版本 | 发布产生，不可变，版本号按产品从 1 递增 | `product_tsl_version` |
| 发布台账 Ledger | 全部已发布版本的累积要素签名与存储列，兼容性与预算的基准 | `product_tsl_ledger` |
| 脚本草稿 | 解析脚本的可编辑源码，每产品至多一份 | `product_script_draft` |
| 脚本版本 | 发布产生，不可变，版本号按产品从 1 递增；记录源码摘要与已实现的入口函数 | `product_script_version` |
| Topic 类 TopicClass | 自定义 Topic 的模板、设备权限与是否经解析脚本转换 | `product_topic_class` |
| 租户用量 | 每租户的产品数与物模型、解析脚本的存储字节数，配额的原子计数 | `product_tenant_usage` |

### 5.2 产品身份与配置

**身份**

- `productKey`：11 位 base62，`crypto/rand` 逐字节拒绝采样（≥ 248 的字节丢弃），约 5.2 × 10^19 种；协议允许 8～32 位，平台只生成 11 位。生成后先以 `ON CONFLICT (product_key) DO NOTHING` 插路由表，没有返回行时在同一事务内重新生成，最多 3 次，仍冲突返回 `INTERNAL`（`iot_product_key_collisions_total` 计数并告警，正常情况下恒为 0；data 层单测以注入的固定键模拟冲突）。
- `productSecret`：32 位 base62，同样拒绝采样；重置生成新值并立即覆盖（旧值即时失效，没有宽限期：一型一密只用于注册，设备注册后改用一机一密，宽限期只会延长泄露窗口）。密文的 AAD 只含租户、表、列与产品 ID，换键重试不需要重新加密。

**配置项**（未提供时取默认值：biz 在写入时填充默认值后落库；data 读出 `access_config` / `runtime_config` 时用 protojson `DiscardUnknown` 解码（参照 iam `policy_read.go`），biz 对读出值再补齐默认值，使旧行缺少的新字段取默认值、滚动升级或回滚期间旧副本能读新副本写入的行（PG-51）。新增配置字段按第 18 节的两步发布：所有副本能读取之后才开放设置）

| 配置 | 字段 | 默认 / 范围 | 消费方 | 阶段 |
|---|---|---|---|---|
| 节点类型 | `node_type` | 必填；创建后不可改 | connector（子设备直连拒绝）、device（挂载校验 6206） | P1 存储，P2 / P4 生效 |
| 数据格式 | `data_format` | `ALINK_JSON`；创建后不可改；`RAW` 产品的系统 Topic 报文经解析脚本编解码（第 5.7 节） | processor、command | P2 生效 |
| 认证方式 | `access.auth_types` | `[DEVICE_SECRET]`；1～3 个 | connector | P2 |
| 动态注册 | `access.dynamic_registration{enabled, mode}` | 关闭；开启时模式默认预注册 | device、connector | P4（签名校验 P1） |
| JITP | `access.jitp_enabled` | 关闭 | connector、pki | P4 |
| HTTP / CoAP 令牌有效期 | `access.token_ttl` | 24h；1h～7d | connector-http / coap | P6 |
| 口令 `et` 最大有效期 | `access.password_max_ttl` | 30d；1h～3650d | connector | P2 |
| 心跳周期 | `runtime.heartbeat_interval` | 300s；30s～1h | connector-http / coap | P6 |
| 离线防抖 | `runtime.offline_debounce` | 5s；0～300s | processor、scheduler | P2 |
| 校验模式 | `runtime.validation_mode` | `STRICT` | processor | P2 |
| 迟到阈值 | `runtime.late_threshold` | 1h；1min～7d | processor | P2 |
| 设备日志 | `runtime.device_log_enabled` | 关闭 | processor / data | P2 |
| 调试 | `runtime.debug_enabled` | 关闭；开启后 processor 记录该产品的全部上行报文并保存原文（≤ 16 KiB），关闭时只记录异常与模拟报文（[数据面契约](data-plane.md) D13）；connector 对设备消息强制采样 OpenTelemetry 追踪。只用于联调，不长期开启 | connector、processor、data | P2 |
| 数字 ID 兼容 | `runtime.numeric_id_compat` | 关闭 | command | P2 |
| 布尔按整数下发 | `runtime.bool_as_int` | 关闭 | command、processor | P2 |
| 离线队列策略 | `runtime.offline_queue_policy` | `DROP_OLDEST` | command | P2 |

**跨字段规则**（违反返回 `PRODUCT_CONFIG_INVALID`，metadata `field`、`rule`）

| rule | 规则 |
|---|---|
| `sub_device_auth` | 子设备产品的 `auth_types` 只能是 `[DEVICE_SECRET]`，且不能开启 JITP（子设备经网关代理认证，协议 §9） |
| `jitp_requires_x509` | `jitp_enabled` 要求 `auth_types` 含 `X509` |
| `dynamic_registration_requires_device_secret` | 开启动态注册要求 `auth_types` 含 `DEVICE_SECRET`（注册结果是 `deviceSecret`） |

**状态相关的限制**：已发布产品修改 `access.*` 返回 `PRODUCT_PUBLISHED_IMMUTABLE`（metadata `field`）；`PublishProduct` 要求 `thing_model_version > 0`，`DATA_FORMAT_RAW` 产品还要求 `script_version > 0`，不满足时返回 `PRODUCT_NOT_PUBLISHABLE`（metadata `rule` 为 `thing_model_not_published` 或 `script_not_published`，两者都不满足时给出前者）；`DeleteProduct` 要求开发中且无设备。脚本要求只在发布产品时检查：在本规则生效前已发布、又没有脚本的 `RAW` 产品保持已发布，其上行在发布脚本之前一律应答 6800（协议 §10.2）。

### 5.3 物模型规则

**结构**：默认模块的属性 / 事件 / 服务 + 自定义模块（每个模块同样有属性 / 事件 / 服务）。模块内的要素在协议中写作 `{module}:{identifier}`（协议 §2.1、§5.1）。TSL 的「模块」与 OTA 的固件模块无关。

**数据类型**

| 类型 | specs | 取值规则（运行时，processor） | 存储（属性） | 列字节 |
|---|---|---|---|---|
| int | `min`、`max`、`step`、`unit`（可选） | 32 位整数；范围与步长 | `INT` | 4 |
| long | 同上 | 64 位整数，超出 ±(2^53−1) 用十进制字符串 | `BIGINT` | 8 |
| float | `min`、`max`、`step`（只展示）、`unit` | 有限数 | `FLOAT` | 4 |
| double | 同上 | 有限数 | `DOUBLE` | 8 |
| bool | `false_label`、`true_label` | `true`/`false`，兼容 0 / 1 | `BOOL` | 1 |
| enum | `items`（1～100，值互不相同） | 取值在集合内 | `INT` | 4 |
| text | `max_length`（1～10240 字节，必填） | UTF-8 字节长度 | `VARCHAR(max_length)` 或 `prop_ext`（D10） | max_length + 2 |
| date | — | Unix 毫秒，兼容十进制字符串 | `BIGINT` | 8 |
| struct | `fields`（1～50，只能是标量类型；字段不得命名为 `value`、`time`） | JSON 对象；可缺字段，不得含未定义字段（见下文） | 展开为 `c_{prop}__{field}`，或整体 `prop_ext`（D10） | 各字段之和 |
| array | `max_size`（1～512）、`item`（标量或字段全为标量的 struct，不得为 array） | JSON 数组 | `prop_ext` | 0 |

事件输出参数、服务输入 / 输出参数可以是任意类型（struct 不得嵌套 struct，array 不得嵌套 array），以 JSON 存储（`event.params`），不占列。

**struct 与参数对象的取值**（运行时规则，P-N-3 的验收依据，协议 §4.10 同步）：

| 情形 | 处理 |
|---|---|
| struct 取值、事件输出参数对象、服务输入 / 输出参数对象缺少某个字段或参数 | 允许（物模型没有「必填」标记）；按列存储的 struct 只写出现的字段对应的列，不以 NULL 填充缺少的列（TD-35）；写入 `prop_ext` 或 `event.params` 的对象只含出现的字段 |
| 含物模型未定义的字段或参数 | 整个取值不合法：属性 6102，事件 6106，服务 6108；规范化取值因此不含未定义的字段，第 5.6 节的最坏长度保证成立 |
| 宽松校验模式 | 不合法的取值按数据点整体丢弃，`dropped` 的粒度是数据点（`property/post` 列标识符，`batch/post` 与 `history/post` 列 `{identifier}@{time}`），不细化到字段 |
| 空对象 `{}` | 合法（全部字段缺失） |

**struct 字段的保留名**：协议 §5.1 允许属性值写成 `{"value": …, "time": …}` 的包装形式。struct 字段（含 array 元素 struct 的字段，以及参数中的 struct）不得命名为 `value`、`time`（不区分大小写，`rule=reserved_field_name`），于是「JSON 对象含 `value` 键」就能确定是包装形式，两种写法不会混淆。

**服务标识符的保留后缀**：服务标识符不得以 `_reply` 结尾（精确匹配小写，含自定义模块中的服务，`rule=reserved_service_identifier`）。服务 `x_reply` 的请求 Topic `/sys/{pk}/{dn}/thing/service/x_reply` 与服务 `x` 的应答 Topic 相同，协议 §3.2 的归类先按应答识别，平台与设备 SDK 都无法把它当作服务调用。规则由 `Ledger.Plan` 检查，只约束台账中没有的服务：试算（`CheckThingModelDraft`）与发布时报告，保存草稿时不报告；品类模板与标准模板种子经空台账的 `Plan` 同样受约束。

**取值的最坏编码长度**（`rule=value_size_exceeded`）：定义期按类型约束计算取值规范化后 JSON 编码的最坏长度，超过存储或报文上限的定义被拒，使满足类型约束的取值一定放得下：

| 对象 | 上限 | 依据 |
|---|---|---|
| 写入 `prop_ext` 的 struct、array 属性的单个取值 | 16 KiB（`MaxExtValueBytes`） | `prop_ext.value`（Q9）；L-51 |
| 写入 `prop_ext` 的 text 属性 | 不检查（`max_length` ≤ 10240 < 16 KiB；存原始 UTF-8，D10） | — |
| 事件全部输出参数组成的对象 | 16000 字节（`MaxEventParamsBytes`） | `event.params VARCHAR(16000)`（TD 规范第 4 节） |
| 服务输入参数、输出参数组成的对象（分别计） | 16000 字节（`MaxServiceParamsBytes`） | 指令流水归档到 TDengine `cmd_log`（TD-01），单个 VARCHAR 不超过 16 KiB（`tdx.MaxVarcharLen`）、单行不超过 48KB 且状态推进重写整行（TD-25、TD-49）：输入与输出各一列 `VARCHAR(16000)`（附录 A P-N-17）；低于报文上限（协议 §4.7） |

最坏长度：int / enum 11，long / date 22（超出 ±(2^53−1) 时为带引号的十进制字符串），float / double 24，bool 5，text `2 + 6 × max_length`（JSON 转义最坏每字节 6 字节，如 `<`），struct `2 + Σ(字段名长度 + 3 + 字段最坏长度) + (字段数 − 1)`，array `2 + max_size × 元素最坏长度 + (max_size − 1)`，参数对象同 struct。按列存储的属性不涉及（列宽由类型决定）。

检查位置：array 属性、事件参数对象与服务参数对象与存储位置无关，由结构校验 `Validate` 检查，草稿保存即可发现；struct 属性是否写入 `prop_ext` 取决于扩展阈值（服务配置）与台账记录的存储位置，`Validate` 没有这两个输入，因此写入 `prop_ext` 的 struct 属性的 `value_size_exceeded` 由 `Ledger.Plan` 检查：试算（`CheckThingModelDraft`）与发布时报告，草稿保存不报告（例如只有一个 `text(5000)` 字段的 struct 能保存为草稿，试算与发布时被拒）。只做 `Parse` / `Validate` 的路径（品类模板、标准模板种子）因此另以空台账、默认阈值执行 `Ledger.Plan` 并要求没有错误级问题。

**数量上限**（全产品合计，含全部模块；超出返回 `PRODUCT_TSL_INVALID`，`rule=limit_exceeded`）

| 项 | 上限 | 依据 |
|---|---|---|
| 属性 / 事件 / 服务 | 1000 / 200 / 200 | 单次属性上报最多 200 个属性（协议 §4.7），1000 个属性已覆盖复杂工业设备；控制文档大小 |
| 自定义模块 | 20 | — |
| 每个事件或服务的参数 | 50（输入、输出分别计） | — |
| struct 字段 / 枚举项 / 数组元素 | 50 / 100 / 512 | 参考 Alink |
| text 最大长度 | 10240 字节 | 协议 §4.7 |
| 文档大小 / JSON 嵌套深度 | 512 KiB / 32 层 | SEC-60 |

**列名**：`c_` + 小写的路径，各段以 `__` 连接：`c_{prop}`、`c_{prop}__{field}`、`c_{mod}__{prop}`、`c_{mod}__{prop}__{field}`（TD-16）。标识符不含 `__`、不以下划线开头或结尾，所以列名的段数确定：一段只能是默认模块的标量属性；两段可能是「默认模块 struct 属性 + 字段」或「模块 + 属性」，D7 的顶层作用域使这两者的第一段不会相同；三段只能是「模块 + struct 属性 + 字段」。再加上各作用域内不区分大小写唯一（TD-12），**不同路径的列名互不相同**。结构校验仍对全模型展开后的列名做一次查重（`rule=column_name_conflict`，`PRODUCT_TSL_INVALID`），并由 fuzz 断言「两条不同路径的 `ColumnName` 不相等」；发布时另与台账中的列比较（第 5.4 节）。长度超过 64 字节返回 `PRODUCT_TSL_INVALID`（`rule=column_name_too_long`），在草稿保存时即可发现。

### 5.4 发布台账、兼容性与预算

**台账**（`tsl.Ledger`，JSON 存于 `product_tsl_ledger.ledger`）记录每个曾经发布过的要素：种类（模块 / 属性 / 事件 / 服务 / 参数 / struct 字段）、完整路径（保留大小写）、类型签名（类型与嵌套字段的类型，不含取值约束）、存储位置（列 / `prop_ext` / 无）、按列存储的 text 的列宽上限（首次发布时的扩展阈值，D10）、首次版本、最近版本、是否已废弃；以及累积存储列（列名、类型、宽度取历史最大、首次版本、是否废弃）与 `prop_ext` 属性清单（含已废弃的属性与各自的取值编码）；JSON 带 `format` 版本号（第 5.5 节）。台账只增不减，是兼容性与预算的唯一基准；它的增长由累积预算限定（下文 `ext_limit_exceeded`、`ledger_size_exceeded`），反复「删除再新增」最终会被预算拒绝，此时需要新建产品。

**发布判定**（`Ledger.Plan(model, opts)`，纯函数）：

1. 结构校验（第 5.3 节）。
2. 逐要素与台账比较，产出问题（`rule`、`path`、级别）。
3. 由台账与新模型计算下一份台账与累积列，检查预算与累积上限。
4. 收紧项（删除要素、收紧取值约束）相对**最新已发布版本**判定。恢复已废弃的要素不产生收紧项：设备上报已删除的要素本来就被拒绝（严格模式 6101 / 6105 / 6107），恢复后即使约束比删除前更窄，相对当前状态仍是放宽。

| rule | 级别 | 判定 | 存储影响 |
|---|---|---|---|
| `type_changed` | 错误 | 属性、struct 字段、参数的类型签名与台账不同（含 int↔long、float↔double、text↔struct、struct 字段类型变化、array 元素类型变化） | TDengine 不能改非 VARCHAR 列的类型（TD-30） |
| `storage_relocated` | 错误 | 属性的存储位置与台账不同（按列存储的 text 加长超过台账记录的列宽上限、struct 新增超阈值 text 字段） | 改变位置会使历史查询断开 |
| `reserved_service_identifier` | 错误（`PRODUCT_TSL_INVALID`） | 台账中没有的服务，标识符以 `_reply` 结尾（第 5.3 节） | 无；台账中已有的服务不受约束，否则已发布的物模型将无法再发布 |
| `kind_changed` | 错误 | 同一作用域内的标识符曾以另一种类发布（顶层作用域含模块，如曾是默认模块属性的 `pump` 改作模块标识符） | 避免下游缓存与历史数据语义混淆；顶层作用域的种类不变也保证跨版本的列名不重合 |
| `identifier_case_changed` | 错误 | 与台账中的标识符小写相同但大小写不同 | 列名相同，设备 JSON 键不同 |
| `column_name_conflict` | 错误（`PRODUCT_TSL_INCOMPATIBLE`；模型内部的重名在结构校验阶段以同名规则返回 `PRODUCT_TSL_INVALID`） | 新列名与台账中来源路径不同的列相同（结构校验已排除模型内部的重名，D7 的作用域与 `kind_changed` 使它不会出现，仍作为防御检查） | — |
| `budget_exceeded` | 错误（`PRODUCT_TSL_BUDGET_EXCEEDED`） | `8 + Σ 累积列字节 ≥ 40960`、`1 + 累积列数 + 3 > 4096` 或 `5 + 累积数值列数 + 3 > 4096` | 属性表或规则数值镜像超限 |
| `ext_limit_exceeded` | 错误（`PRODUCT_TSL_BUDGET_EXCEEDED`） | 累积 `prop_ext` 属性（含已废弃）超过 1000 个 | 限定事件与 `ResolveStorageSchema` 的大小（第 10 节） |
| `ledger_size_exceeded` | 错误（`PRODUCT_TSL_BUDGET_EXCEEDED`） | 下一份台账序列化后超过 2 MiB（`MaxLedgerBytes`） | 限定 `product_tsl_ledger.ledger` 的大小（Q4） |
| `element_removed` | 收紧 | 删除最新已发布版本中的模块、属性、事件、服务、参数或 struct 字段（删除模块按其中每个要素各计一项）；严格校验模式下设备继续上报已删除的属性会使整条报文被拒（协议 §5.1） | 按废弃处理：列保留并继续占用预算 |
| `range_narrowed` | 收紧 | `min` 变大、`max` 变小、新增或修改 `step` | 无 |
| `enum_item_removed` | 收紧 | 删除枚举项 | 无 |
| `text_shortened` | 收紧 | `max_length` 变小 | 列宽保持历史最大 |
| `array_size_reduced` | 收紧 | `max_size` 变小 | 无 |
| `access_mode_narrowed` | 收紧 | 读写改为只读 | 无 |
| `event_level_changed` | 收紧 | 事件级别变化（影响告警语义） | 无 |
| `call_type_changed` | 收紧 | 服务同步 ↔ 异步（影响 command 的调用方式） | 无 |
| （兼容） | — | 新增模块、属性、事件、服务、struct 字段、参数、枚举项；放宽范围；在台账记录的列宽上限内加长按列存储的 text（写入 `prop_ext` 的 text 可加长到 10240）；加大数组上限（须仍满足 `value_size_exceeded`）；修改显示名、描述、单位、标签；恢复已废弃的要素（类型与存储位置须与台账相同） | 新增列 `ADD COLUMN`；VARCHAR 加宽 `MODIFY COLUMN` |

错误级问题按 `PRODUCT_TSL_INVALID` → `PRODUCT_TSL_INCOMPATIBLE` → `PRODUCT_TSL_BUDGET_EXCEEDED` 的优先级决定返回的 reason，metadata 给出首个问题的 `rule`、`path` 与问题总数；`PRODUCT_TSL_BUDGET_EXCEEDED` 另按 `rule` 给出当前值与上限（`budget_exceeded`：`row_bytes`、`budget_bytes`、`columns`、`max_columns`；`ext_limit_exceeded`：`ext_properties`、`max_ext_properties`；`ledger_size_exceeded`：`ledger_bytes`、`max_ledger_bytes`），中英文消息模板引用同名 metadata。`CheckThingModelDraft` 返回全部问题（最多 200 条）以及行长、列数、累积 `prop_ext` 属性数与台账字节数的当前值和上限，控制台据此在超限之前提示余量。

**预算公式**与 `pkg/tdx.RowBytes` / `CheckBudget` 同口径。属性表要求 `row_bytes = 8 + Σ bytes(累积列) < 40960`，`columns = 1 + 累积列数 + 3 ≤ 4096`，最多 4092 个属性列。BOOL 占 1 字节，INT / FLOAT 占 4 字节，BIGINT / DOUBLE 占 8 字节，VARCHAR(n) 占 n + 2 字节。

[规则数值镜像](p3-data.md)有 5 个固定列和 3 个标签，最多容纳 4088 个数值列。按台账列的来源类型累计 int、long、float、double，包括 struct 展开和废弃的列。枚举、日期、写入 `prop_ext` 的数据不占这项预算。每个数值列至多 8 字节，镜像最多占 `62 + 4088 × 8 = 32766` 字节。检查只依赖当前台账和模型，不增加状态转换。试算与版本记录仍展示属性表统计。仅镜像超限时，试算问题指明镜像，发布错误的 `columns` 返回镜像总列数。

**累积列为空**：只有事件与服务、属性全是 array 或超阈值 text 的模型（包括空模型）发布后 `columns` 为空。这是合法状态：`Plan` 照常产出版本与台账，事件照常发布；data 不建 `prop_{pid}`（`pkg/tdx` 要求超级表至少有 ts 与一个数据列），累积列首次非空时再 `CREATE STABLE`（P-N-5 验收）。`Plan` 单测覆盖 0 列与「0 列 → 首次出现列」两种情形。

示例（TD-50 原例）：50 个 text(1000) 与 20 个 double。text(1000) 不超过默认阈值 1024，按列存储，`row_bytes = 8 + 50 × 1002 + 20 × 8 = 50268 ≥ 40960`，发布被拒；把低频长文本的 `max_length` 设为 2000（超过阈值，写入 `prop_ext`）后为 `8 + 160 = 168`。

**对照测试**：product 的 data 层用同一组模型同时调用 `protocol/tsl` 的预算计算与 `pkg/tdx.CheckBudget`（列由存储 schema 转换为 `tdx.Column`，标签为 3 个 `VARCHAR(32)`），断言通过 / 拒绝与字节数一致，覆盖阈值边界（40959 / 40960 字节、4096 / 4097 列）。

### 5.5 TSL JSON 格式与导入导出

规范格式由 `protocol/tsl` 定义（`schema` 固定为 `starling.tsl/v1`），用于导入导出、`InternalService.ResolveThingModel`、SDK 与模拟器；对外 API 的草稿与版本使用等价的 proto 结构（`thing_model.proto`，字段名按 API 规范带单位，如 `TextSpecs.max_length_bytes` 对应 TSL 的 `maxLength`），两者由 product 的 service 层互转，转换的往返一致性有单测。

```json
{
  "schema": "starling.tsl/v1",
  "properties": [
    {"identifier": "temperature", "name": "温度", "accessMode": "r",
     "dataType": {"type": "double", "specs": {"min": -40, "max": 125, "unit": "℃"}}},
    {"identifier": "label", "name": "标签", "accessMode": "rw",
     "dataType": {"type": "text", "specs": {"maxLength": 64}}}
  ],
  "events": [
    {"identifier": "overheat", "name": "过热", "level": "alert",
     "outputs": [{"identifier": "temp", "name": "温度", "dataType": {"type": "double"}}]}
  ],
  "services": [
    {"identifier": "reboot", "name": "重启", "callType": "async",
     "inputs": [{"identifier": "delaySeconds", "name": "延迟", "dataType": {"type": "int", "specs": {"min": 0, "max": 60}}}]}
  ],
  "modules": [
    {"identifier": "pump", "name": "水泵",
     "properties": [{"identifier": "speed", "name": "转速", "accessMode": "r",
                     "dataType": {"type": "int", "specs": {"min": 0, "max": 3000, "unit": "rpm"}}}]}
  ]
}
```

- **规范化**：`Model.Marshal` 按固定字段顺序输出，保留要素的定义顺序，省略空值；`long` 的 `min` / `max` 超出 ±(2^53−1) 时输出十进制字符串（解析两种形式都接受，与协议 §4.10 一致）。`content_sha256` 是规范化输出的 SHA-256，草稿是否变化、版本内容是否相同都按它判断。规范输出是 `Parse` + `Marshal` 的不动点（fuzz 断言）。同一 schema 版本内，已有字段的规范输出是冻结的契约，由 `protocol/tsl` 的 golden 测试（每个字段与类型至少一份固定文档，断言 `Marshal` 输出逐字节不变）保护；新增字段为空时省略，已有文档的输出不变。
- **存储与回读**：草稿、版本与品类模板的文档以写入方 `Marshal` 产出的规范字节原样存入 `text` 列（不用 jsonb：jsonb 会重排键、改写数值，读出的不再是规范字节），`content_sha256` 由同一份字节计算。发布时版本内容取草稿存储的字节原样写入，不重新序列化。返回文档的路径（`ResolveThingModel`、`ExportThingModelVersion`）原样返回存储的字节，读出时核对 SHA-256 等于 `content_sha256`，不一致返回 `INTERNAL`（metadata `cause=data_corrupted`，不返回内容）；转 proto 与发布规划用 `ParseCanonical` 解析存储的字节。存储格式因此只依赖写入时的字节，不依赖读取方版本的 `Marshal`；data 集成测试断言读出的字节与写入的相同、摘要一致。
- **解析**：两个入口，大小（512 KiB）、嵌套深度（32 层）与重复键的限制相同，解析后都执行结构校验。
  - `Parse`（严格，用于不受信的输入 `ImportThingModelDraft`；种子模板的单测同样用它）：只接受 `starling.tsl/v1`，拒绝未知字段（SEC-60）。
  - `ParseCanonical`（宽容，用于读取 product 产出的规范文档：库内回读、`ResolveThingModel` 的调用方、SDK 与模拟器读取导出文档）：忽略未知的对象字段；schema 不是本版本支持的值、数据类型或枚举取值（`accessMode`、`level`、`callType`、`type`）未知时返回 `ErrUnsupported`，不静默放行。
- **格式演进**（`starling.tsl/v1` 的规则，`protocol/tsl` 的包注释同样写明）：

  | 变化 | 处理 |
  |---|---|
  | 新增可选字段，读取方忽略它时运行时校验、存储映射与调用语义都不变（如显示信息、标签、多语言名称） | v1 内兼容新增；为空时省略 |
  | 新增或改变影响校验、存储或调用语义的内容（新数据类型、新约束、新枚举取值、改变已有字段含义、「必填」标记） | 新 schema 版本 `starling.tsl/v2`；旧读取方以 `ErrUnsupported` 显式失败 |
  | 删除或改名字段 | v1 内不允许 |

  新内容分两步上线：第一步，全部读取方（product 各副本、processor、command、data，以及随版本发布的 SDK、模拟器）升级到能读取它的 `protocol/tsl`；第二步，打开 product 中该内容的功能开关（由引入它的改动定义，默认关闭；关闭时设置该内容返回 `PRODUCT_TSL_INVALID`，`rule=feature_disabled`），product 才接受并输出它。proto 的兼容新增（第 9.6 节）若映射到 TSL 的新内容，同样按此规则分类与上线。
- **台账格式**：`tsl.Ledger` 的 JSON 带 `format` 版本号，读取方忽略未知字段。新增台账字段同样两步上线（先发布能读取的版本，再开启写入）；副本读到高于自身支持的 `format` 时拒绝规划（返回 `UNAVAILABLE`，滚动升级期间重试落到新副本），不会把它不认识的字段写丢。
- **导入**：`ImportThingModelDraft` 用文档整体覆盖草稿（etag 校验），不做兼容性检查（发布时再检查）；存储的是 `Parse` 后重新 `Marshal` 的规范字节。
- **导出**：`ExportThingModelVersion` 返回已发布版本存储的规范字节与摘要。草稿经 `GetThingModelDraft` 读取（proto 结构），不提供草稿导出。

### 5.6 `protocol/tsl` 与 `protocol/topic` 的包 API

`protocol` 模块不依赖 `pkg` 与 protobuf（AGENTS.md §3.1），只用标准库；product、processor、command、data、SDK、模拟器共用。P-C1 交付下列第一段代码的 API；运行时校验器的职责、要求与 API 见其后，由 P2 的 processor 前置任务交付（改动记录 0115）。

```go
package tsl // protocol/tsl：物模型结构、规范 JSON、发布台账、存储规划（P2 增加运行时校验）

// 格式与上限（第 5.3 节）。
const (
    SchemaV1              = "starling.tsl/v1"
    MaxDocumentBytes      = 512 << 10
    MaxDepth              = 32
    MaxProperties         = 1000
    MaxEvents             = 200
    MaxServices           = 200
    MaxModules            = 20
    MaxParams             = 50
    MaxStructFields       = 50
    MaxEnumItems          = 100
    MaxArraySize          = 512
    MaxTextLength         = 10240
    MaxIdentifierLen      = 64
    MaxExtValueBytes      = 16 << 10 // prop_ext 中 struct / array 单个取值的最坏编码长度上限
    MaxEventParamsBytes   = 16000    // 事件输出参数对象的最坏编码长度上限（event.params）
    MaxServiceParamsBytes = 16000    // 服务输入、输出参数对象（分别计）的最坏编码长度上限（cmd_log）
)

// 存储常量，与 pkg/tdx 的 RowBudgetBytes、MaxColumns 一致（product 的对照测试保证）。
const (
    RowBudgetBytes          = 40 * 1024
    MaxColumns              = 4096
    TimestampBytes          = 8
    TagColumns              = 3
    MaxColumnNameLen        = 64
    DefaultTextExtThreshold = 1024
    MaxExtProperties        = 1000    // 累积 prop_ext 属性数（含已废弃）
    MaxLedgerBytes          = 2 << 20 // 台账序列化后的上限
)

type Model struct {
    Properties []Property
    Events     []Event
    Services   []Service
    Modules    []Module
}
type Module struct {
    Identifier, Name, Description string
    Properties                    []Property
    Events                        []Event
    Services                      []Service
}
type Property struct {
    Identifier, Name, Description string
    AccessMode                    AccessMode // ReadOnly / ReadWrite
    DataType                      DataType
}
type Event struct {
    Identifier, Name, Description string
    Level                         Level // Info / Alert / Error
    Outputs                       []Field
}
type Service struct {
    Identifier, Name, Description string
    CallType                      CallType // Sync / Async
    Inputs, Outputs               []Field
}
type Field struct {
    Identifier, Name string
    DataType         DataType
}
type DataType struct {
    Type   Type // Int、Long、Float、Double、Bool、Enum、Text、Date、Struct、Array
    Int    *IntSpecs
    Float  *FloatSpecs
    Bool   *BoolSpecs
    Enum   *EnumSpecs
    Text   *TextSpecs
    Struct *StructSpecs
    Array  *ArraySpecs
}

var ErrUnsupported = errors.New("tsl: 不支持的 schema 版本、数据类型或枚举取值")
func Parse(doc []byte) (*Model, error)           // 严格解析不受信的输入（拒绝未知字段）；失败返回 *ValidationError
func ParseCanonical(doc []byte) (*Model, error)  // 宽容解析 product 产出的规范文档（忽略未知字段，未知语义返回 ErrUnsupported）
func (m *Model) Marshal() ([]byte, error)        // 规范化输出（确定性，已有字段的输出由 golden 测试冻结）
func Digest(canonical []byte) string             // SHA-256 小写十六进制
func (m *Model) Validate() error                 // 结构规则（第 5.3 节），失败返回 *ValidationError

type Severity int // SeverityError、SeverityWarning
type Issue struct {
    Severity Severity
    Rule     string // RuleTypeChanged、RuleStorageRelocated、RuleRangeNarrowed 等常量（第 5.4 节）
    Path     string // 如 modules.pump.properties.speed.data_type
    Message  string
}
type ValidationError struct{ Issues []Issue } // 1～MaxIssues 项
const MaxIssues = 200 // 解析与 Validate 返回的问题数上限：超出时保留前 199 项，最后一项为路径为空的 limit_exceeded

// 列名与存储。
func ColumnName(propertyID, field string) (string, error) // propertyID 为 identifier 或 module:identifier
type ColumnType int                                        // Bool、Int、BigInt、Float、Double、Varchar
func ColumnBytes(t ColumnType, length int) int
type Column struct {
    Name         string
    Type         ColumnType
    Length       int
    FirstVersion int64
    Deprecated   bool
}

// prop_ext 中的属性与取值编码（类型固定，编码随之固定）。
type ExtEncoding int // ExtText（原始 UTF-8）、ExtJSON（紧凑 JSON）
type ExtProperty struct {
    Identifier string // identifier 或 module:identifier
    Encoding   ExtEncoding
}

// 发布台账：JSON 可序列化（product 持久化，带 format 版本号，第 5.5 节），零值表示从未发布。
const LedgerFormat = 1
type Ledger struct { /* Format、Version、要素签名表（含 text 列宽上限）、累积列、prop_ext 清单 */ }
func UnmarshalLedger(data []byte) (*Ledger, error) // format 高于 LedgerFormat 时返回 ErrUnsupported
func (l *Ledger) Version() int64
func (l *Ledger) Columns() []Column
func (l *Ledger) ExtProperties() []ExtProperty
func (l *Ledger) RowBytes() int
func (l *Ledger) EncodedBytes() int // 序列化后的字节数（ledger_size_exceeded 与试算余量）
type PlanOptions struct {
    TextExtThreshold int
    Previous         *Model // 最新已发布版本，用于收紧项判定；首次发布为 nil
}
type Plan struct {
    Next          *Ledger // 发布后的台账（版本号 = 当前 + 1）；Validate 不通过时为 nil，其他错误时只用于试算展示
    Issues        []Issue
    Added         []Column
    Widened       []Column
    RowBytes      int
    ColumnCount   int // 含 ts 与标签
}
// Plan 先执行 Validate，不通过时只返回结构问题且 Next 为 nil；能否发布以 Errors() 为空判断（Plan 发现的
// value_size_exceeded 等问题不使 Next 为 nil）。调用方错误（模型为 nil、阈值超出范围、Previous 与台账版本不符）返回 error。
func (l *Ledger) Plan(m *Model, opts PlanOptions) (*Plan, error)
func (p *Plan) Errors() []Issue
func (p *Plan) Warnings() []Issue
```

**运行时校验器（P2，附录 A P-N-3）的职责与要求**：

- 职责边界：校验器只判定「某个标识符的一个取值是否符合已发布物模型」，产出 6101～6108；协议层面的处理由 processor 完成：识别 `{"value", "time"}` 包装（JSON 对象含 `value` 键即为包装，只允许 `value`、`time` 两个键，第 5.3 节保留名保证无歧义）、时间戳校验与 6109（协议 §4.6，需要接收时间）、物模型未发布的 6100（依据 `ProductConfig.thing_model_version`）、严格 / 宽松模式与 `dropped` 列表（`property/post` 列标识符，`batch/post` 与 `history/post` 按 `{identifier}@{time}` 列数据点）。
- 粒度：按单个数据点校验（标识符 + 已剥离包装的原始取值 → 规范化取值或带设备错误码的错误），`property/post`、`batch/post`、`history/post`、属性设置、事件、服务输入与输出都由调用方按数据点调用，每个数据点的采样时间由调用方携带。
- 由 `Model`（经 `ParseCanonical` 得到）建立，可并发使用，版本由缓存的键区分；struct 与参数对象按第 5.3 节「struct 与参数对象的取值」判定，规范化取值不含未定义的字段，编码长度满足第 5.3 节的最坏长度（`prop_ext` 写入方据此不再另做大小判断）。
- 协议 §4.5「6100～6109 由校验器直接产出」随本设计改为「6101～6108 由 `protocol/tsl` 产出，6100、6109 由 processor 产出」。

```go
// Compile 先执行 Validate，再建立校验器；引用 m 的内容，此后不得修改 m。
func Compile(m *Model) (*Validator, error)
func (v *Validator) BoolAsInt() *Validator // 规范化 JSON 中的布尔值写作 0 / 1，用于「布尔按整数下发」的产品
func (v *Validator) Size() int64           // 占用内存的估计值，供缓存淘汰

func (v *Validator) HasProperty(id string) bool                                                          // 属性获取
func (v *Validator) Property(id string, raw jsontext.Value) (Value, error)                               // 上报：6101～6103
func (v *Validator) WritableProperty(id string, raw jsontext.Value) (Value, error)                       // 设置：另有 6104
func (v *Validator) Event(id string, params jsontext.Value) (Level, jsontext.Value, error)               // 6105、6106
func (v *Validator) ServiceInputs(id string, params jsontext.Value) (CallType, jsontext.Value, error)    // 6107、6108
func (v *Validator) ServiceOutputs(id string, params jsontext.Value) (jsontext.Value, error)             // 6107、6108

type ValueError struct {
    Code       alink.Code // 设备错误码（protocol/alink）
    Identifier string     // 属性、事件或服务的标识符，超长时截断
    Path       string     // 取值内部的出错位置，如 pos.x、list[3].a
    Message    string     // 中文说明，不含取值
}
type Value struct { // 规范化取值，按 Type 读取
    Type  Type
    Int   int64          // int、long、enum、date
    Float float64        // float、double
    Bool  bool
    Text  string
    JSON  jsontext.Value // struct、array：紧凑 JSON，字段次序与输入相同
}
func (v Value) AppendJSON(dst []byte) []byte
```

- 未定义的字段、类型不符为 6102；超出范围、枚举、长度、元素数量或步长为 6103。步长按 `(value − min) % step == 0` 判定，未设置 `min` 时按 0 计。
- 整数只接受整数写法（`2.0`、`1e3` 为类型错误）；long、date 另外接受十进制字符串。规范化取值中 long、date 超出 ±(2^53−1) 时为十进制字符串，绝对值小于 1e-5 的浮点数为指数形式。

```go
package topic // protocol/topic：Topic 名称规则（P1：Topic 类；P2：过滤匹配）

const (
    MaxTopicBytes      = 256
    MaxTopicLevels     = 12
    MaxUserPathBytes   = 150
    MaxUserPathLevels  = 5
    MaxDeviceNameBytes = 64
)

type Access int // Pub、Sub、All

// ValidateUserClass 校验 Topic 类：1～5 级、每级 [A-Za-z0-9_-]{1,64}、+ 与末级 # 只用于 Sub、
// 按 dn 最长 64 字节实例化后不超过 256 字节（协议 §3.3）。失败返回带 Rule 的 *Error。
func ValidateUserClass(productKey, path string, access Access) error
// UserTopicTemplate 返回 /{pk}/${deviceName}/user/{path}。
func UserTopicTemplate(productKey, path string) string
// MatchFilter 判断 Topic 是否匹配过滤器（P2，connector ACL 使用）。
func MatchFilter(filter, topic string) bool
```

fuzz 测试（TEST-32、TEST-33）：`Parse` 与 `ParseCanonical`（不 panic；`Parse` 成功则 `ParseCanonical` 也成功且结果相同；成功则 `Marshal` 后再 `Parse` 等价，`Marshal` 结果是不动点）、`Ledger.Plan`（任意两份合法模型：结果可序列化，`RowBytes` 与列字节和一致，台账单调，`Next` 的列名互不相同，累积上限不被突破）、`ColumnName`（结果满足 `[a-z][a-z0-9_]*` 且 ≤ 64 或返回错误；通过 `Validate` 的模型中两条不同路径的结果不相等）、`ValidateUserClass`。另有 golden 测试冻结 `Marshal` 的输出（第 5.5 节）；子包 `protocol/tsl/tsltest` 导出最坏台账的构造函数（最多列、最长列名、最多 `prop_ext` 属性），供 product 测量事件的编码大小（第 10 节）。

### 5.7 解析脚本

一个产品至多一份脚本，三个入口函数写在同一份源码中，按需实现。运行环境与内建函数白名单见 [script 设计](script.md) 第 5.2～5.4 节；product 只保存、检查和分发源码。

| 入口函数 | 使用时机 | 何时必须实现 |
|---|---|---|
| `rawDataToProtocol(bytes)` | `DATA_FORMAT_RAW` 产品经 `up_raw` 上报的报文 | 产品为 `DATA_FORMAT_RAW` |
| `protocolToRawData(json)` | `DATA_FORMAT_RAW` 产品的应答与下行指令 | 不强制。只上报、不接受指令的产品不需要它；缺少时应答改用 JSON，下行无法编码（协议 §10.3），由 `ScriptVersion.implemented_functions` 告诉调用方 |
| `transformPayload(topic, bytes)` | 启用脚本的自定义 Topic 类的上行 | 产品有 Topic 类 `script_enabled = true` |

**源码**：UTF-8，不超过 131072 字节（SEC-62），不得含 NUL（PostgreSQL `text` 不能存储），按提交的字节原样保存，不做换行或编码转换。`source_sha256` 是同一字节序列的 SHA-256。

**草稿**：单例资源，可随时编辑，保存时不检查语法。产品从未保存过草稿时没有对应的行，读取得到空源码、`base_version = 0`、etag 等同 revision 1；首次写入在产品行锁内插入 revision 2 的行。这样新建产品不多写一行，本次发布之前创建的产品也不需要回填。

**版本**：不可变，`version` 从 1 递增；`product.script_version` 恒为最新版本号，0 表示从未发布。没有「停用」或「删除已发布脚本」：需要停止转换时关闭 Topic 类的 `script_enabled`；`DATA_FORMAT_RAW` 产品不能没有解码脚本。

**不能运行或发布的规则**（返回 `PRODUCT_SCRIPT_INVALID`，metadata `product_id`、`rule`；与物模型不同，每次只报告第一个命中的规则，判定次序同下表）

| rule | 判定 | 附加 metadata |
|---|---|---|
| `empty_source` | 草稿为空字符串；调试运行与发布都检查 | — |
| `load_failed` | 检查调用的 `implemented_functions` 为空：源码不能编译，顶层代码抛出异常或超时，或没有定义任何入口函数；只在发布时检查，调试运行在响应的 `outcome` 中表达 | `detail`：script-runner 给出的说明与行列号，如「脚本异常 ReferenceError（1:9）」 |
| `function_required` | 缺少上表中当前必须实现的入口，按 `rawDataToProtocol`、`transformPayload` 的次序报告第一个 | `function`、`required_by`（`data_format` 或 `topic_class`） |

内容与最新版本相同返回 `PRODUCT_SCRIPT_UNCHANGED`。唯一例外是最新版本存储的源码与它的摘要不符（存储损坏）：此时不视为相同，允许以同样的内容重新发布，使 script-runner 换用新的版本号（`IotScriptSourceMismatch` 的处置，script 设计第 15 节）。

**Topic 类绑定**（`TopicClass.script_enabled`）

| 条件 | 不满足时 |
|---|---|
| `access` 为 `pub` 或 `all`：脚本只处理上行 | `TOPIC_CLASS_INVALID`（`rule=script_requires_publish`） |
| 产品有已发布的脚本，且最新版本实现了 `transformPayload` | `PRODUCT_SCRIPT_REQUIRED`（metadata `product_id`、`function=transformPayload`） |

- 与产品的数据格式无关：`ALINK_JSON` 产品的自定义 Topic 同样可以使用二进制报文。
- 创建时可以直接启用，之后在任何产品状态下都可以开关；已发布产品的 `access` 与 `description` 仍不可改。
- 两条件按更新后的取值判断：把已启用脚本的类改为只有订阅权限时同样被拒，须在同一次更新中关闭脚本。
- 更新请求省略 `update_mask` 时，`false` 按 API-31 视为未提供，关闭脚本必须显式指定该字段（REST 为 `?updateMask=script_enabled`，第 9.1 节）。
- 两条件由 Topic 类变更与脚本发布共同维持：两者都先锁产品行，因此发布不会移除正在使用的 `transformPayload`，启用时看到的一定是最新版本。
- 启用的脚本版本不在 Topic 类中记录：processor 总是使用 `ProductConfig.script_version` 指定的版本。

## 6. 关键流程

### 6.1 创建产品

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant G as apigw
  participant S as product service / biz
  participant K as KMS（Envelope）
  participant D as PostgreSQL
  C->>G: POST /api/v1/products
  G->>S: CreateProduct（内部主体令牌）
  S->>S: 默认值与跨字段规则，生成产品 ID、productKey、productSecret
  S->>K: 事务外加密 productSecret（AAD 绑定租户、表、列、产品 ID）
  S->>D: InTx(tenant)：读品类标准模板（平台级表，category 非空时；不存在返回 CATEGORY_NOT_FOUND）
  loop 最多 3 次
    S->>D: INSERT product_key_route … ON CONFLICT (product_key) DO NOTHING RETURNING id
    opt 无返回行（键已被占用）
      S->>S: 重新生成 productKey，计数
    end
  end
  S->>D: INSERT product、product_tsl_draft（空或模板）、product_tsl_ledger（空）
  S->>D: outbox：dom.product.product.changed（CHANGE_CREATED）+ audit.product.product.created
  S->>D: 最后：条件 UPDATE 用量行的产品数（+ 1，不超过配额），再条件 UPDATE 物模型字节（+ 4 KiB + 草稿大小）
  alt 任一条无返回行
    S-->>G: QUOTA_EXCEEDED（metadata quota 取无返回行的那一条，事务回滚）
  end
  D-->>S: 提交
  S-->>G: Product（不含密钥）
  G-->>C: 200
```

`CopyProduct` 相同，区别是配置、Topic 类与草稿取自源产品（源产品在同一事务内 `FOR SHARE` 读取），审计动作为 `copied`：与创建相同，旧值为空、新值为新产品；`AuditRecord` 没有来源字段，`changed_fields` 只含 `source:products/{源 ID}` 一项，标明复制来源。源产品有脚本草稿时一并复制，字节计入新产品的用量；已发布的脚本版本不复制，所以新产品的 `script_version` 为 0，复制出的 Topic 类 `script_enabled` 一律为 false，发布脚本后再启用。创建与复制都不返回 `productSecret` 明文，需要时经 `RevealProductSecret` 查看（第 6.6 节）。

### 6.2 发布物模型

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant S as product biz
  participant T as protocol/tsl
  participant D as PostgreSQL
  participant R as outbox relay（leader）
  participant N as NATS DOMAIN
  participant DA as data schema 管理器（P2）
  participant DN as 下游副本（core 订阅）
  C->>S: PublishThingModelDraft（etag、acknowledge_warnings）
  S->>S: 按租户限流（tsl_compute、tsl_publish，事务之前；超出返回 RATE_LIMITED）
  S->>D: InTx：SELECT product FOR UPDATE，读草稿（校验 etag）、台账、最新版本
  S->>T: ParseCanonical + Validate + Ledger.Plan
  T-->>S: Plan（问题、下一份台账、累积列、预算与累积上限）
  alt 有错误或未确认的收紧项或内容未变
    S-->>C: PRODUCT_TSL_INVALID / INCOMPATIBLE / BUDGET_EXCEEDED / WARNINGS_NOT_ACKNOWLEDGED / UNCHANGED
  else 版本数达到配额
    S-->>C: QUOTA_EXCEEDED（thing_model_versions_per_product）
  else 通过
    S->>D: INSERT product_tsl_version（版本号 + 1，内容为草稿存储的字节），UPDATE 台账、草稿 base_version、product（thing_model_version、revision + 1）
    S->>D: outbox：dom.product.tsl.published（累积存储 schema）、dom.product.product.changed、audit.product.thing_model_version.published
    S->>D: 最后：条件 UPDATE 用量行的物模型字节（+ 版本文档字节 + 事件存储 schema 字节）
    alt 无返回行
      S-->>C: QUOTA_EXCEEDED（tsl_bytes_per_tenant，事务回滚）
    end
    D-->>S: 提交
    S-->>C: ThingModelVersion
    R->>N: 发布两条领域事件
    N->>DA: data-dom-tsl：按存储 schema 幂等 CREATE STABLE / ADD COLUMN / MODIFY COLUMN（累积列为空时不建表）
    N-->>DN: product.changed：按 revision 失效产品缓存
  end
```

`CheckThingModelDraft` 执行同样的第 3 步但不写库（同样受 `tsl_compute` 限流，不检查 etag、配额与发布频率）。发布事务内只有纯计算（1000 个属性约数十毫秒）与行级写入，不调用外部服务（PG-43）。草稿的更新、导入与回溯按 D6 的顺序：先 `SELECT product … FOR UPDATE`，再更新草稿行（校验 etag），最后按新旧大小之差条件更新 `tsl_bytes`（变小时直接减），超额返回 `QUOTA_EXCEEDED`（`quota=tsl_bytes_per_tenant`）。

### 6.3 下游读取与缓存失效

```mermaid
sequenceDiagram
  autonumber
  participant P as processor 副本（pkg/productclient）
  participant S as product InternalService
  participant N as NATS（core 订阅）
  P->>P: 按 productKey 查进程内缓存
  alt 未命中、已过 TTL 或 revision 小于已观测值
    P->>P: 记下回源开始时的复核代数与已观测 revision（start）
    P->>S: ResolveProductConfig(product_key)（singleflight 合并）
    S->>S: 主库：TenantOptional 事务读 product_key_route，REPEATABLE READ 只读事务读产品与 Topic 类（同一快照）
    S-->>P: ProductConfig（revision、thing_model_version）
    alt 结果 revision 小于当前已观测值
      loop 不写缓存，重新回源（一次读取最多回源 3 次）
        P->>S: ResolveProductConfig(product_key)
        S-->>P: ProductConfig
      end
      opt 重新回源的结果仍小于 start（权威库回退或伪造广播）
        P->>P: 以权威结果为准：重置该键的已观测值并写入缓存，计数告警
      end
      opt 第 3 次结果仍被回源期间到达的新广播超过（连续写入）
        P->>P: 返回结果，不写缓存
      end
    else 期间发生过订阅确认、重连或 slow consumer（复核代数已变）
      P->>P: 写入缓存并标记待复核
    else 其他
      P->>P: 写入缓存（TTL 5 分钟 ± 10% 抖动）
    end
    P->>S: ResolveThingModel(租户, 产品, 版本)（版本未缓存时）
    S-->>P: 规范 TSL 文档，tsl.ParseCanonical + Compile
  end
  N-->>P: dom.product.product.changed（product_key、revision、change）
  P->>P: 把已观测 revision 提升到事件值并记下 change，删除 revision 更小的条目
  Note over P,N: 订阅经服务器确认、NATS 重连或 slow consumer：Handler.Reset 只把复核代数加 1、全部条目标记待复核（不清除已观测 revision），TTL 内继续使用并限速后台回源
```

- **已观测 revision**：按 `productKey` 与产品 ID 记录收到过的最大 `revision` 及其 `change`（有界 LRU，容量不小于缓存容量）。广播只提升、不降低它；广播先于在途回源到达、或到达时缓存中还没有条目，都由它拦住旧值回填。
- **权威 revision 回退**：每次回源前记下该键当时的已观测值（start）。内部接口只读主库，回源开始前已观测到的 revision 必然已提交，正常情况下重新回源就能拿到不小于 start 的结果。重新回源的结果仍小于 start 只有两种可能：权威库的 revision 回退（异步复制下主库切换丢失了 relay 已发出事件的事务、PITR 恢复），或伪造 / 误发的超大 revision。此时以权威结果为准，把该键的已观测值重置为结果的 revision 并写入缓存，计数 `iot_productclient_revision_regressions_total` 并告警；不返回 `UNAVAILABLE`，避免出现只能靠该产品再次写入、LRU 淘汰或进程重启才能恢复的不可用。结果不小于 start、只是被回源期间到达的新广播超过时，属于连续写入下的正常竞态，继续重新回源；一次读取最多回源 3 次（首次加 2 次重新回源），第 3 次仍被超过时把结果返回给调用方但不写缓存，下一次读取再回源（`TestCacheBroadcastDuringRetry`）。
- **订阅确认、重连与 slow consumer**：不整体清空（全部副本同时清空会在同一时刻按活跃产品回源，见第 12 节），而是把条目标记为待复核：TTL 内继续使用旧值（与「广播丢失由 TTL 兜底」的正确性边界相同），后台按每副本限速（`productclient` 选项，默认 50 次/秒）逐个回源刷新；复核代数使重连之前开始的回源结果不被当作新鲜值。`productclient` 的 `Handler.Reset` 只递增复核代数并标记条目，**不清除**已观测 revision：这与 iam 的 `PermissionHandler.Reset`（调用 `Authorizer.Purge`，连同已观测租户版本一起清空）不同，实现时不能照搬。
- **负缓存**：产品不存在时 `ResolveProductConfig` 返回 `PRODUCT_NOT_FOUND`（不带 revision），调用方负缓存不超过 30 秒，变化类别不是 `CHANGE_DELETED` 的广播到达时清除。回源得到 `PRODUCT_NOT_FOUND` 时先删除该键已缓存的配置；若该键已有已观测记录且最近一次 `change` 不是 `CHANGE_DELETED`（创建广播先于这次回源完成到达），不写负缓存，只把本次结果返回给调用方，避免新建的产品在 30 秒内被判为不存在。
- **按失败触发的复核**（P2）：core 订阅至多一次投递，广播可能在没有重连与 slow consumer 信号时丢失。processor 遇到物模型中不存在的标识符（6101、6105、6107；宽松模式下被丢弃的未知属性同样触发）、connector 的自定义 Topic ACL 未命中时，按每副本每个 `productKey` 每 10 秒最多 1 次绕过缓存回源该键（沿用 singleflight 与已观测 revision 的判定，不清除其他条目与已观测值）；`revision` 或 `thing_model_version` 变大时按新配置重新判定当前消息，否则维持原判定。复核次数与「复核后配置确有更新」的次数分别计数，后者用于发现广播的静默丢失。取值与参数错误（6102、6103、6106、6108 等）不触发（ADR-0033 约定 2）。
- **读取一致性**：`ResolveProductConfig` 在 REPEATABLE READ 只读事务（`db.WithIsolation(db.RepeatableRead)`）中读产品行与 Topic 类，返回的 `revision` 与 Topic 类来自同一快照；READ COMMITTED 下两条语句各取快照，可能得到「新 revision 配旧 Topic 类」，使过期的 ACL 被当作最新值缓存到 TTL 结束。

### 6.4 动态注册签名校验（契约，运行链路 P4）

P4 的注册流程与调用方见[设备凭据](p4-credentials.md)第 5 节。

```mermaid
sequenceDiagram
  autonumber
  participant DV as device
  participant S as product InternalService
  participant K as Envelope（DEK 缓存）
  DV->>DV: 注册限速（每产品、每来源 IP，6602）、et 窗口、nonce 去重
  DV->>S: VerifyProductSignature(product_key, device_name, et, nonce, signature)
  S->>S: 路由表定位租户，读产品（已删除视为不存在）
  alt 产品不存在
    S-->>DV: valid=false
  else 产品存在
    S->>K: 解密 productSecret
    S->>S: 按协议拼接待签名串（register、pk、dn、et、n 以换行连接），HMAC-SHA256 并常量时间比较
    alt 签名错误
      S-->>DV: valid=false
    else 签名正确但未开启动态注册
      S-->>DV: PRODUCT_DYNAMIC_REGISTRATION_DISABLED
    else 通过
      S-->>DV: valid=true、租户、产品、动态注册模式
    end
  end
```

- device 把 `valid=false` 映射为 6603、`PRODUCT_DYNAMIC_REGISTRATION_DISABLED` 映射为 6600（协议 §2.6、§4.5 专用映射）。
- 调用前 device 按协议 §2.1、§2.6 校验字段格式：`dn` 不合法返回 460，`et`、`n`、`sign` 不合法（含大写十六进制的签名）返回 6603，均不调用本接口；本接口的 protovalidate 规则仍会拒绝格式不合法的请求（`INVALID_ARGUMENT`），device 同样映射为 6603，不按内部错误返回 500。
- 待签名串由 product 按协议拼接，调用方只传结构化字段：签名天然绑定 `register` 领域前缀与请求中的 `product_key`，调用方的拼接缺陷不能让产品 A 的密钥校验声明为产品 B 的串，接口也不能被用来计算任意串的 HMAC。
- 协议 §2.6 的注册限速（每产品 10 次/秒、每来源 IP 5 次/分钟，超限 6602）、`et` 窗口与 nonce 去重由 device 在调用之前完成（附录 A P-N-12 验收，次序见[设备凭据](p4-credentials.md)第 5.4 节）。product 不另设限流：内部白名单只允许 device 调用，调用量按调用方计数并告警（第 15 节）。
- `productKey` 是否存在不作为机密（随机键空间约 5.2 × 10^19，设备侧本来就携带），响应统一 `valid=false` 即可，不做耗时对齐。

### 6.5 删除产品与 device 的协作

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant S as product biz
  participant DV as device InternalService
  participant D as PostgreSQL
  participant N as NATS DOMAIN
  C->>S: DeleteProduct（etag）
  S->>D: 读产品：已发布返回 PRODUCT_PUBLISHED_IMMUTABLE
  S->>DV: 产品设备数（事务外，1s 超时；SERVICE(product) 身份，不转发用户令牌）
  alt device 不可达
    S-->>C: UNAVAILABLE
  else 设备数大于 0
    S-->>C: PRODUCT_HAS_DEVICES
  else 设备数为 0
    S->>D: InTx：FOR UPDATE 复核状态与 etag，写 deleted_at、路由墓碑、revision + 1，最后用量表产品数 − 1
    S->>D: outbox：product.deleted、product.changed（CHANGE_DELETED）、audit.product.product.deleted
    S-->>C: 200
    N-->>DV: device-dom-product：product.deleted
    DV->>S: 绕过缓存按租户与产品 ID 核实，未找到时再按 productKey 核实
    alt 两次都返回 PRODUCT_NOT_FOUND
      DV->>DV: 首批写产品墓碑并冻结窗口，按窗口分批软删除，统计保留设备
    else 产品仍存在或 productKey 仍在使用
      DV->>DV: 不写墓碑、不删除，转入 DLQ 并告警
    else product 不可用
      DV->>DV: NAK，按退避重投
    end
  end
```

- **设备计数归零后仍可能并发创建。** 建设备事务可以在产品删除前提交，也可能在删除后读到失效广播未送达的旧缓存。device 按产品维护一行状态，建设备以 `FOR SHARE` 复核并持锁到提交。`device-dom-product` 以 `FOR UPDATE` 等待在途创建提交，写入墓碑后再查设备。READ COMMITTED 下后续语句能看到已提交的设备，后来的创建见墓碑即被拒绝。
- **核实结果不能证明消息头的删除时刻。** data-api 为 DLQ 重放持有 `dom.>` 的发布权（MQ-65 补充）。device 绕过缓存调用 `ResolveProductConfig`，先按租户与产品 ID、再按载荷的 `productKey` 查询，只有两次均返回 `PRODUCT_NOT_FOUND` 才立碑。以首次成功立碑那次核实后的取时为 `T`，冻结 `product_delete_time = min(T, max(ce-time, T − 24h))`。重投沿用墓碑，自动软删除严格限于 `created_at > product_delete_time − 5min`。
- **消息确认不能单独证明 P-N-2 通过。** 对原始删除时刻可信且 `0 ≤ T − ce-time ≤ 24h` 的事件，自动窗口与原始窗口 `created_at > ce-time − 5min` 一致。若首次立碑已迟到，原窗口中的竞态设备可能被保留，此时尚未达成「竞态设备全部清掉」。保留告警和重投均不能替代清理完成的证据。空批复核及旧版已确认消息的排查见 [device 第 6.5 节](device.md)。
- **窗口边界及更早的设备只计数告警。** 留存可能源于事件迟到或计数被绕过。设备仍占用配额。墓碑提交后，device 新查认证上下文返回 `DEVICE_NOT_FOUND`。保留设备未经软删除，不会因此发布 `device.access_revoked`，connector 仍按原有缓存时限和主动复核规则处理（[device 第 6.5、6.7 节](device.md)）。
- 按[保留设备手册](../ops/runbooks/device/iot-device-retained-under-deleted-product.md)由租户和产品负责人核实清单，仅对确认应删除的设备用授权的 `DeleteDevice` 逐台软删除。需要继续使用的设备在新产品下重新创建。P4 每 10 分钟复查未删除设备数，超过 24 小时未归零则挂起并告警，核实归零后自动继续（[清理与注销](p4-purge.md)第 7.2 节）。
- `DROP STABLE prop_{pid}` 不在 P1：P4 在未删除设备数归零后由 data 执行（TD-60）；P1 删除产品不影响 TDengine 中已写入的数据。
- [0075](../0075-device-deploy-observability-e2e.md) 已将 `DeviceCounter` 切换到 device 的真实计数接口（0064），与 `device-dom-product` 消费者（0065）共同保护删除流程。计数不可用时拒绝删除。部署时先升级 product，再开放 device 的建设备接口（D13、第 18 节、P-N-1 与 P-N-2）。

#### TLA+ 模型

[DeletionWindow](tla/registry/DeletionWindow.tla) 检查一个已删除产品、至多两台竞态设备，默认 39 个状态验证重投不改窗口。首批及时提交的 42 个状态满足原始窗口清空，首次立碑迟到仍有[反例](tla/registry/DeletionWindow.contract.violation.cfg)。[DeletionSettlement](tla/registry/DeletionSettlement.tla) 用至多四台设备、1,104 个状态检查裁剪、空批复核与留存告警，见[设备模型](device.md#tla-模型)。未证明事件必达、人工一定批准或 P4 一定完成。

### 6.6 查看密钥

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端（用户主体）
  participant S as product biz
  participant D as PostgreSQL
  participant K as KMS（Envelope）
  C->>S: RevealProductSecret
  S->>D: 只读事务(tenant)：读产品密文与 key_version（RLS，他租户或已删除返回 PRODUCT_NOT_FOUND）
  S->>K: 事务外解密（PG-43），明文只留在内存中
  alt 解密失败
    S-->>C: UNAVAILABLE（尚无任何写入）
  else 解密成功
    S->>D: InTx(tenant)：outbox 写 audit.product.product.secret_revealed（不含密钥）
    D-->>S: 提交
    alt 提交失败
      S-->>C: UNAVAILABLE（事务已回滚，丢弃明文）
    else 提交成功
      S-->>C: RevealProductSecretResponse（明文）
    end
  end
```

- 审计先于明文：明文只在审计记录提交之后返回，审计写不进去就不返回明文（SEC-25「查看密钥每次记录审计」）。解密放在审计之前，失败时没有任何已提交的副作用，返回 `UNAVAILABLE` 符合 API-82，apigw 释放幂等占位后同键重试是安全的，也不会多出一条没有返回明文的查看审计。
- `ResetProductSecret` 是普通变更：事务外生成并加密新值，事务内覆盖密文、递增 `revision`，并写 `product.changed`（`CHANGE_SECRET_RESET`）与审计，提交后返回新值明文。
- 单测：审计写入失败时响应不含明文；解密失败时没有审计记录；用例覆盖应用主体被拒。

### 6.7 发布解析脚本

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant S as product biz
  participant D as PostgreSQL
  participant R as script-runner（租户所在池）
  participant N as NATS DOMAIN
  participant DN as 下游副本（core 订阅）
  C->>S: PublishScriptDraft（etag、description）
  S->>S: 按租户限流（script_draft、script_publish，事务之前；超出返回 RATE_LIMITED）
  S->>D: 只读快照：产品、草稿（校验 etag 与存储摘要）、最新版本
  alt 草稿为空，或与最新版本相同
    S-->>C: PRODUCT_SCRIPT_INVALID（empty_source）/ PRODUCT_SCRIPT_UNCHANGED
  else 需要检查
    S->>R: RunDraftScript（草稿源码、rawDataToProtocol、空报文）
    R-->>S: implemented_functions、逐条状态与说明
    alt 租户在该池已有草稿在运行，或 script-runner 不可用
      S-->>C: RATE_LIMITED / UNAVAILABLE（未写库）
    else implemented_functions 为空
      S-->>C: PRODUCT_SCRIPT_INVALID（load_failed）
    else 得到已定义的入口集合
      S->>D: InTx：SELECT product FOR UPDATE，复核草稿 revision 与检查时相同
      S->>S: 复核必须实现的入口（数据格式、已启用脚本的 Topic 类）与版本数配额
      alt 复核不通过
        S-->>C: CONFLICT / PRODUCT_SCRIPT_INVALID（function_required）/ QUOTA_EXCEEDED
      else 通过
        S->>D: INSERT product_script_version（版本号 + 1），UPDATE 草稿 base_version、product（script_version、revision + 1）
        S->>D: outbox：dom.product.product.changed（CHANGE_SCRIPT_PUBLISHED）+ audit.product.script_version.published
        S->>D: 最后：条件 UPDATE 用量行的 tsl_bytes（+ 源码字节；无返回行则 QUOTA_EXCEEDED 并回滚）
        D-->>S: 提交
        S-->>C: ScriptVersion（不含源码）
        S->>N: relay 发布 product.changed
        N-->>DN: 按 revision 失效产品缓存，后续消息改用新版本
      end
    end
  end
```

- **判断依据**：只看 `RunDraftScriptResponse.implemented_functions`。script-runner 在顶层代码正常执行完之后填写它，与请求的入口是否存在、执行结果如何无关，因此固定以空报文调用 `rawDataToProtocol`，脚本只实现其他入口时同样有效。逐条状态不参与判断：入口对空报文抛出异常是解码脚本的正常行为，而顶层代码抛出异常的脚本对任何报文都会失败，两者的状态同为 `STATUS_EXCEPTION`。
- **字段为空时**：以 `load_failed` 拒绝，`detail` 取 script-runner 的说明。编译或顶层代码的耗时接近时限的源码可能偶尔被拒，重试即可，不会写入错误的版本。入口处理空报文时使执行子进程被终止（不可中断的原生函数、超出内存上限）的脚本同样被拒：设备每上报一条空报文，它都会终止一个执行子进程。
- **检查的范围**：只证明入口存在，不证明解码正确，因此控制台应引导用户先以真实报文调试运行。每条报文都会重新执行顶层代码，按当前时间或随机数决定是否定义入口的脚本，判定结果只代表检查时的一次执行。
- **事务边界**：外部调用全部在事务之外（PG-43）。检查期间草稿被修改时 `revision` 已变化，返回 `CONFLICT`，由用户确认新内容后重试；检查期间启用了 Topic 类脚本、或另一次发布先完成，由事务内的复核发现。
- **生效时间**：下游收到 `product.changed` 后按新的 `script_version` 执行，广播丢失时由缓存 TTL（5 分钟）与按失败触发的复核兜底（第 6.3 节）。生效前在途的消息仍用旧版本，两个版本在切换期间并存；脚本作者须保证新版本能处理旧固件的报文，与物模型发布的要求相同。
- **单调性**：版本号在产品行锁内取 `script_version + 1`，唯一索引兜底；同一产品的并发发布由行锁串行化，后到者因草稿 `base_version` 更新使 `revision` 变化而返回 `CONFLICT`。

### 6.8 调试运行草稿

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant S as product biz
  participant D as PostgreSQL
  participant R as script-runner（租户所在池）
  C->>S: RunScriptDraft（入口函数、Topic、输入、etag）
  S->>S: 按租户限流（script_draft）
  S->>D: 只读事务：读草稿（校验 etag 与存储摘要）
  alt 草稿为空
    S-->>C: PRODUCT_SCRIPT_INVALID（empty_source）
  else
    S->>R: RunDraftScript（草稿源码、一条输入）
    alt SCRIPT_TENANT_BUSY
      S-->>C: RATE_LIMITED（metadata retry_after_ms）
    else 池不可用、超时
      S-->>C: UNAVAILABLE
    else 得到逐条结果（含编译错误、异常、超时）
      S->>D: InTx：outbox 写 audit.product.script_draft.executed
      S-->>C: 200：outcome、输出、错误说明、耗时、source_sha256
    end
  end
```

- 只运行已保存的草稿，不接受请求内的源码：运行的内容与之后发布的内容一致，`source_sha256` 供控制台核对。可以调试哪个入口不受 `data_format` 与 Topic 类配置限制。
- 脚本自身的失败是编辑过程中的正常结果，用 HTTP 200 与 `outcome` 表达；只有平台原因返回错误。
- 返回错误类型名与行列号，不返回脚本抛出的消息与 `console` 输出（第 20 节 Q11）。需要查看中间值时让入口函数返回它，输出上限 256 KiB。
- 审计记录执行者、入口、结果与源码摘要，不含输入与输出（可能含设备数据）。审计写入失败时返回 `UNAVAILABLE`，不返回运行结果。脚本没有副作用，重试只会再运行一次。

### 6.9 script-runner 读取脚本

```mermaid
sequenceDiagram
  autonumber
  participant P as processor / command
  participant R as script-runner 副本
  participant S as product InternalService
  participant D as PostgreSQL（主库）
  P->>R: DecodeRaw 等（租户、产品、script_version）
  R->>R: 查源码缓存（租户, 产品, 版本）
  opt 未命中（singleflight 合并）
    R->>S: ResolveProductScript（租户、产品、版本）
    S->>D: REPEATABLE READ 只读事务：读产品的 script_version，按（租户, 产品, 版本）读版本行
    alt 产品不存在或已删除
      S-->>R: PRODUCT_NOT_FOUND
    else 版本不存在
      S-->>R: PRODUCT_SCRIPT_NOT_FOUND
    else 找到
      S-->>R: 版本号、源码、source_sha256
      R->>R: 核对摘要，一致才缓存并编译
    end
  end
  R-->>P: 逐条结果
```

- **任何已发布版本都可读**，不限于最新版本：发布新版本后，下游副本在收到广播或缓存到期之前仍以旧版本号请求，而此时可能恰好有新启动的 script-runner 副本需要回源。
- **读取范围**：产品行用专用查询，按租户、产品 ID 与未删除的条件只取 `script_version`，不经过 `ProductRepo.GetProduct`：后者会解码 `access_config` 与 `runtime_config`，配置损坏的产品会因此得到 `INTERNAL`（第 9.5 节）。script-runner 不识别这个 `cause`，按依赖故障返回 `UNAVAILABLE`，几个这样的请求就会打开整个池的熔断。因此除数据库故障外，单个产品的数据问题都不使本方法返回 `INTERNAL`。
- **快照与主库**：产品行与版本行在同一个 REPEATABLE READ 只读事务中读取主库。`script_version` 只在提交后随 `ProductConfig` 与广播对外可见，因此下游得到版本号时该版本必然可读，`PRODUCT_SCRIPT_NOT_FOUND` 意味着请求的版本号有误或数据丢失。版本号不大于产品的 `script_version` 而版本行缺失时，product 另记一条 ERROR 日志（产品 ID 与版本号）；仍返回 `PRODUCT_SCRIPT_NOT_FOUND`，因为 script-runner 会把 `INTERNAL` 当作依赖故障而打开整个池的熔断（D27）。
- **摘要原样返回**：`source_sha256` 取自版本行，product 不重新计算。源码与摘要不符时由 script-runner 以 `cause=source_mismatch` 隔离该版本并告警，处置是重新发布（第 5.7 节）。它不属于第 9.5 节的 `data_corrupted` 类错误。北向接口要返回、运行或复制的源码都先核对摘要（`GetScriptDraft`、`RunScriptDraft`、`PublishScriptDraft` 核对草稿，`GetScriptVersion`、`RevertScriptDraft` 核对该版本），不符返回 `INTERNAL`（`cause=data_corrupted`）；草稿损坏时以 `UpdateScriptDraft` 覆盖即可恢复。
- **调用方**：白名单只有 script，配置校验拒绝把 `product:productScript:resolve` 授予其他服务。源码属于租户内容，processor 与 command 不需要它。
- **不限流**：调用量由 script-runner 的源码缓存、singleflight 与失败缓存约束（第 12 节），product 侧只按调用方计数。

## 7. 状态机

### 7.1 产品

```mermaid
stateDiagram-v2
  [*] --> 开发中: CreateProduct / CopyProduct
  开发中 --> 已发布: PublishProduct（已有发布的物模型版本，透传产品还须已有发布的解析脚本）
  已发布 --> 开发中: UnpublishProduct
  开发中 --> 已删除: DeleteProduct（无设备）
  已删除 --> [*]
  note right of 已发布
    接入配置锁定、不能删除、Topic 类只能新增或开关解析脚本
    运行配置与显示信息可改，物模型可兼容发布，解析脚本可发布新版本
  end note
```

### 7.2 物模型草稿与版本

```mermaid
stateDiagram-v2
  [*] --> 未发布草稿: 创建产品（空或品类模板）
  未发布草稿 --> 未发布草稿: UpdateThingModelDraft / ImportThingModelDraft
  未发布草稿 --> 已发布且无改动: PublishThingModelDraft（v1）
  已发布且无改动 --> 有改动: Update / Import / Revert（内容与最新版本不同）
  有改动 --> 已发布且无改动: Publish（v + 1）
  有改动 --> 已发布且无改动: Update / Import / Revert（内容恢复为最新版本）
  note right of 已发布且无改动
    已发布版本不可变；changed 由草稿摘要与最新版本摘要比较得出
  end note
```

### 7.3 台账中的要素

```mermaid
stateDiagram-v2
  [*] --> 有效: 首次发布
  有效 --> 有效: 兼容修改（放宽约束、加宽文本、新增字段）
  有效 --> 已废弃: 新版本中删除（收紧项 element_removed，需确认）
  已废弃 --> 有效: 以相同类型与存储位置重新加入
  note right of 已废弃
    列保留并占用预算，标识符不能以其他类型或种类复用
  end note
```

### 7.4 解析脚本草稿与版本

```mermaid
stateDiagram-v2
  [*] --> 未发布草稿: 创建产品（空草稿，不落行）
  未发布草稿 --> 未发布草稿: UpdateScriptDraft
  未发布草稿 --> 已发布且无改动: PublishScriptDraft（v1）
  已发布且无改动 --> 有改动: Update / Revert（内容与最新版本不同）
  有改动 --> 已发布且无改动: Publish（v + 1）
  有改动 --> 已发布且无改动: Update / Revert（内容恢复为最新版本）
  note right of 已发布且无改动
    已发布版本不可变；changed 由草稿摘要与最新版本摘要比较得出
    回到旧版本：Revert 到该版本，再 Publish 为新版本
  end note
```

## 8. 数据模型

### 8.1 实体关系

```mermaid
erDiagram
  product_category ||..o{ product_category : "parent_id"
  product_category ||..o{ product : "category_id（跨级别逻辑引用）"
  product_key_route ||..|| product : "product_id"
  product ||..|| product_tsl_draft : "product_id"
  product ||..|| product_tsl_ledger : "product_id"
  product ||..o{ product_tsl_version : "product_id"
  product ||..o{ product_topic_class : "product_id"
  product ||..o| product_script_draft : "product_id"
  product ||..o{ product_script_version : "product_id"
  product_category {
    uuid id PK "平台级表，无 tenant_id"
    text code UK "全平台唯一"
    uuid parent_id "可空，两级"
    integer sort_order
    bigint sort_order_v2 "扩展期可空"
    text thing_model "标准模板（规范 TSL 字节），可空"
    timestamptz deleted_at "可空"
  }
  product_key_route {
    uuid id PK "平台级路由表"
    text product_key UK
    uuid owner_tenant_id
    uuid product_id UK
    timestamptz deleted_at "墓碑"
  }
  product {
    uuid id PK
    uuid tenant_id
    text product_key UK
    text node_type
    text data_format
    text state "developing / published"
    jsonb access_config
    jsonb runtime_config
    bytea secret_cipher
    bigint thing_model_version
    bigint script_version "0 表示从未发布脚本"
    bigint revision
  }
  product_tsl_draft {
    uuid id PK
    uuid tenant_id
    uuid product_id UK
    text content "规范 TSL JSON 字节"
    text content_sha256
    bigint base_version
    bigint revision
  }
  product_tsl_version {
    uuid id PK
    uuid tenant_id
    uuid product_id
    bigint version "按产品递增"
    text content "规范 TSL JSON 字节"
    text content_sha256
    bigint charged_bytes "计入 tsl_bytes 的字节"
    integer row_bytes
    integer column_count
    bigint row_bytes_v2 "扩展期可空"
    bigint column_count_v2 "扩展期可空"
  }
  product_tsl_ledger {
    uuid id PK
    uuid tenant_id
    uuid product_id UK
    bigint version
    jsonb ledger "累积要素与存储列"
    integer row_bytes
    integer column_count
    bigint row_bytes_v2 "扩展期可空"
    bigint column_count_v2 "扩展期可空"
  }
  product_topic_class {
    uuid id PK
    uuid tenant_id
    uuid product_id
    text path
    text access "pub / sub / all"
    boolean is_script_enabled "上行是否经解析脚本转换"
    bigint revision
  }
  product_script_draft {
    uuid id PK
    uuid tenant_id
    uuid product_id UK
    text source "JavaScript 源码，原样字节"
    text source_sha256
    bigint base_version
    bigint revision
  }
  product_script_version {
    uuid id PK
    uuid tenant_id
    uuid product_id
    bigint version "按产品递增"
    text source "JavaScript 源码，原样字节"
    text source_sha256
    text description
    boolean has_raw_to_protocol
    boolean has_protocol_to_raw
    boolean has_transform_payload
  }
  product_tenant_usage {
    uuid id PK
    uuid tenant_id UK
    integer product_count "未删除的产品数"
    bigint product_count_v2 "扩展期可空"
    bigint tsl_bytes "物模型与解析脚本存储计费字节（D14）"
  }
```

### 8.2 PostgreSQL 表清单

库 `iot_product`（`deploy/postgres/initdb/10-iot-databases.sh` 已建库与 `product_{migrator,app,platform,ro}` 账号）。公共约定与 iam 第 8.2 节相同：必备列 `id`（UUIDv7，应用生成）、`created_at` / `updated_at`（写入值取自 `pkg/clock`）、`created_by` / `updated_by`（`user:<id>` / `app:<id>` / `system:<服务名>`）；租户表另有 `tenant_id`，`ENABLE` + `FORCE ROW LEVEL SECURITY`，策略 `rls_<表>_tenant`；状态列 `text` + `CHECK`；全部表与列有中文 COMMENT；不建物理外键，逻辑外键列有以 `tenant_id` 打头的索引；需要 etag 的表带 `revision`。

| 表 | 级别 | 主要列（除公共列） | 约束与索引 | 预计规模 |
|---|---|---|---|---|
| `product_category` | **平台级**（无 RLS、无 `tenant_id`） | `code text`（`^[a-z][a-z0-9_]{1,63}$`）、`display_name`、`description`、`parent_id uuid`（可空=顶级）、`sort_order integer`、`sort_order_v2 bigint`（可空）、`thing_model text`（可空；规范 TSL JSON 字节，≤ 512 KiB，应用校验）、`thing_model_sha256 text`（可空）、`revision`、`deleted_at`（可空） | `uk_product_category_code`（含已删除行，编码不复用）；`idx_product_category_parent_id_sort_order`（`WHERE deleted_at IS NULL`） | ≤ 500 |
| `product_key_route` | **平台级路由表**（ADR-0034；无 `tenant_id` 列，启用只约束写入的 RLS，第 8.3 节） | `product_key text`（`^[A-Za-z0-9]{8,32}$`）、`owner_tenant_id uuid`、`product_id uuid`、`deleted_at`（可空=有效；非空为墓碑） | `uk_product_key_route_product_key`；`uk_product_key_route_product_id`；`idx_product_key_route_owner_tenant_id` | = 产品总数（含已删除） |
| `product` | 租户 | `product_key text`、`display_name`（≤ 64）、`description`（≤ 256）、`category_id uuid`（可空）、`node_type`（`direct`/`gateway`/`sub_device`/`edge`/`video`）、`data_format`（`alink_json`/`raw`）、`state`（`developing`/`published`）、`access_config jsonb`（`AccessConfig` 的 protojson，已填默认值）、`runtime_config jsonb`（同上）、`secret_cipher bytea`、`key_version integer`、`thing_model_version bigint NOT NULL DEFAULT 0`、`script_version bigint NOT NULL DEFAULT 0`（`CHECK (script_version >= 0)`）、`publish_time timestamptz`（可空）、`revision`、`deleted_at`（可空） | `uk_product_product_key`（全局，含已删除行）；`idx_product_tenant_id_created_at`（`WHERE deleted_at IS NULL`；`display_name` 前缀过滤在每租户 ≤ 1000 行内完成，不单独建索引，PG-35）；`idx_product_tenant_id_category_id`（同上） | 未删除的产品：每租户 ≤ 1000；含软删除未清理的行：每租户 ≤ 物模型存储配额 ÷ 4 KiB（默认 262144，D14） |
| `product_tsl_draft` | 租户 | `product_id`、`content text`（规范 TSL JSON 字节，≤ 512 KiB，第 5.5 节）、`content_sha256 text`、`base_version bigint`、`revision` | `uk_product_tsl_draft_tenant_id_product_id` | = 产品行数 |
| `product_tsl_version` | 租户（只插入） | `product_id`、`version bigint`、`content text`、`content_sha256`、`description`（≤ 256）、`row_bytes integer`、`column_count integer`、`row_bytes_v2 bigint` 与 `column_count_v2 bigint`（可空）、`charged_bytes bigint`（计入 `tsl_bytes` 的字节：文档 + 事件存储 schema，P4 清理产品时据此退还） | `uk_product_tsl_version_tenant_id_product_id_version`（列表按版本降序也用它） | 每产品 ≤ 500 |
| `product_tsl_ledger` | 租户 | `product_id`、`version bigint`、`ledger jsonb`（`tsl.Ledger`，≤ 2 MiB，由发布规则 `ledger_size_exceeded` 保证）、`row_bytes integer`、`column_count integer`、`row_bytes_v2 bigint` 与 `column_count_v2 bigint`（可空）、`revision` | `uk_product_tsl_ledger_tenant_id_product_id` | = 产品数 |
| `product_topic_class` | 租户 | `product_id`、`path text`（≤ 150）、`access`（`pub`/`sub`/`all`）、`description`、`is_script_enabled boolean NOT NULL DEFAULT false`、`revision`；`CHECK (NOT is_script_enabled OR access IN ('pub', 'all'))` | `uk_product_topic_class_tenant_id_product_id_path` | 每产品 ≤ 50 |
| `product_script_draft` | 租户 | `product_id`、`source text`（`CHECK (octet_length(source) <= 131072)`）、`source_sha256 text`（`CHECK` 64 位小写十六进制）、`base_version bigint`（≥ 0）、`revision` | `uk_product_script_draft_tenant_id_product_id` | ≤ 产品行数，只有保存过草稿的产品有行 |
| `product_script_version` | 租户（只插入） | `product_id`、`version bigint`（≥ 1）、`source text`（1～131072 字节）、`source_sha256 text`（同上）、`description`（≤ 256）、`has_raw_to_protocol`、`has_protocol_to_raw`、`has_transform_payload`（`boolean NOT NULL`，发布检查的结果） | `uk_product_script_version_tenant_id_product_id_version`（列表按版本降序与 `ResolveProductScript` 也用它） | 每产品 ≤ 500 |
| `product_tenant_usage` | 租户 | `product_count integer`（未删除的产品数）、`product_count_v2 bigint`（可空）、`tsl_bytes bigint`（物模型与解析脚本存储计费字节，口径见 D14，含软删除且未清理的产品）；`CHECK (product_count >= 0 AND tsl_bytes >= 0)` | `uk_product_tenant_usage_tenant_id` | 每租户 1 行 |
| `tenant_data_key` | 租户（+ 平台策略） | `version`、`wrapped bytea`、`kek_version`（`pkg/crypto.DEKStore` 的 PG 实现，P-C2 抽取） | 与 iam 相同：`uk_tenant_data_key_tenant_id_version`、`idx_tenant_data_key_kek_version`、平台策略 `rls_tenant_data_key_platform` | 每租户数行 |
| `mq_outbox` / `mq_inbox` | 基础设施（PG-21） | `pkg/mq/outbox.SchemaUp` | — | — |

- 软删除的产品保留产品行、路由行、物模型与脚本的草稿和版本、台账与 Topic 类；P4 清理除产品行与路由行之外的这些行，并清空产品行中的密钥密文（P-N-11，[清理与注销](p4-purge.md)第 7.2 节），路由墓碑行永久保留（ADR-0034 约定 2）；软删除行不再出现在任何 API 中，按 ID 访问返回 `PRODUCT_NOT_FOUND`。删除时 `product_count` 减 1，`tsl_bytes`（含每产品固定的 4 KiB）在清理时才减，因此「反复建产品、发布、删除」不能绕过租户存储上限，软删除行的数量也有上界。
- 用量表按 PG-46 原子计数：首次使用时 `INSERT … ON CONFLICT (tenant_id) DO NOTHING` 建行；增加时产品数与字节数**各用一条**条件 UPDATE（先 `UPDATE … SET product_count = product_count + 1 WHERE tenant_id = $1 AND product_count < $limit RETURNING …`，再 `tsl_bytes`，条件为 `tsl_bytes + $delta <= $limit`），哪一条没有返回行就以哪一项返回 `QUOTA_EXCEEDED`（metadata `quota`），使错误、`iot_product_quota_rejections_total{quota}` 与告警能区分超的是哪一项；与业务写入同一事务，按 D6 放在事务的最后。配额调低后已有用量不受影响，只拒绝新增。
- 产品的 `product_key` 使用全局唯一索引而不是部分唯一索引：键永不复用（D1）。
- `thing_model_version`、`script_version`、`revision` 与 `state` 是 `ProductConfig` 的组成部分，读取 `ProductConfig` 只需产品行与 Topic 类（一次主键查询 + 一次范围查询，在同一个 REPEATABLE READ 只读事务中，第 6.3 节）。
- `access_config` / `runtime_config` 的回读用 protojson `DiscardUnknown` 并补齐默认值（第 5.2 节）。
- 迁移版本段见第 19 节；角色名参数化的 GRANT 与 `tenant_data_key` 平台策略以 goose Go 迁移实现（同 iam 第 8.2 节）。

**计数与排序列的兼容扩展**（[0095](../0095-product-expand-counts.md)，[PG-16](../standards/database-postgresql.md#4-表结构与字段类型)、[PG-51 至 PG-56](../standards/database-postgresql.md#8-迁移)）

- 应用发布前先执行 `20261216182603_expand_product_counts.sql`。六个 `bigint` 列均可空且无默认值。排序范围和非负约束先以 `NOT VALID` 添加，新写入受约束，迁移不扫描全表或回填数据。
- 混合版本期间以原列为准。新实例在同一条语句中双写品类排序、物模型版本及台账的行长和列数、租户未删除产品数。产品增减基于更新前的 `product_count` 同时计算两列，配额判断、品类排序与分页、版本读取仍走原列，台账仍从 `ledger` 解析。旧实例单写时新列可能为空或落后，回滚应用保留扩展列。外部类型与业务上限不变。
- 全新库也先执行原品类种子与模板迁移，十个种子品类的 `sort_order_v2` 初始为空。新版更新品类时同步排序值，未修改的种子随历史数据处理。物模型历史版本只读，应用不更新已发布版本。
- 所有旧写入者退出后，再按 PG-56 安排可审计、幂等、支持断点续跑的独立平台任务，每批最多 5000 行，补齐空值并修正与原列不一致的值。任务须先落实受限的列级授权和租户访问策略，尤其不能放开应用对历史版本的更新权限。核对六列无差异、验证约束并备妥品类排序索引后，N+1 版本才能切读并继续双写，N+2 版本停写旧列，之后再迁移清理。

**解析脚本的迁移**（任务 PS-2）

- 只有扩展：一个 SQL 迁移建 `product_script_draft`、`product_script_version`（必备列、`ENABLE` + `FORCE ROW LEVEL SECURITY`、策略 `rls_product_script_draft_tenant` 与 `rls_product_script_version_tenant`、中文 COMMENT），为 `product` 增加 `script_version`、为 `product_topic_class` 增加 `is_script_enabled`，两列都是非空常量默认值，PostgreSQL 不重写表；已有表上的两个 `CHECK` 以 `NOT VALID` 添加，由下一个迁移文件 `VALIDATE CONSTRAINT`（PG-54）。同时更新 `product_tenant_usage.tsl_bytes` 的 COMMENT。
- 对新表的授权沿用默认授权；一个 Go 迁移对 `product_script_version` 执行 `REVOKE UPDATE, DELETE, TRUNCATE`（角色名参数化，与 `product_tsl_version` 的做法相同），使已发布版本在数据库层面不可变。
- 迁移不写租户数据：没有草稿行与 `script_version = 0` 就是正确的初始状态，不需要回填（第 5.7 节）。
- 迁移文件名使用 UTC 时间戳并登记到 `TestVersionSegment`。

**P1 内置品类**（编码含已删除行永不复用，因此在此确定）：品类树由 T1 迁移种子写入，不带模板；标准模板由 T3 以新迁移写入对应品类的 `thing_model`（每个模板只含该品类的通用属性，不超过 20 个；T3 的单测对每个种子模板执行 `tsl.Parse` + `Validate`，再以空台账、默认阈值执行 `Ledger.Plan` 且要求没有错误级问题（第 5.3 节「检查位置」），并断言 `Marshal` 结果与种子字节相同）。模板之后可由平台运维经 `UpdateCategory` 修改，`CreateCategory` / `UpdateCategory` 写入模板时做同样的校验。

| 编码 | 名称 | 级别 | 上级 | 标准模板 |
|---|---|---|---|---|
| `environment` | 环境监测 | 1 | — | 无 |
| `temp_humidity_sensor` | 温湿度传感器 | 2 | `environment` | 有（T3） |
| `energy` | 能源 | 1 | — | 无 |
| `smart_meter` | 智能电表 | 2 | `energy` | 有（T3） |
| `industrial` | 工业设备 | 1 | — | 无 |
| `water_pump` | 水泵 | 2 | `industrial` | 有（T3） |
| `smart_home` | 智能家居 | 1 | — | 无 |
| `smart_plug` | 智能插座 | 2 | `smart_home` | 有（T3） |
| `gateway` | 网关 | 1 | — | 无 |
| `edge_gateway` | 边缘网关 | 2 | `gateway` | 无 |

### 8.3 平台级表与平台任务（PG-27、PG-28）

| 类别 | 清单 | 访问方式 |
|---|---|---|
| 平台级表（无 RLS） | `product_category` | `product_app` 读写；写入只来自 `CategoryService` 的写方法（biz 校验操作者租户为平台租户）与迁移种子 |
| 平台级路由表（ADR-0034） | `product_key_route` | 只在创建 / 复制 / 删除产品的租户事务内写入；只被 `InternalService` 读取（`pkg/db.TenantOptional()` 事务）。写入约束下沉到数据库：`ENABLE` + `FORCE ROW LEVEL SECURITY`，策略 `rls_product_key_route_read`（`FOR SELECT USING (true)`，读取不受租户限制）、`rls_product_key_route_insert`（`FOR INSERT WITH CHECK (owner_tenant_id = current_setting('app.tenant_id')::uuid)`）、`rls_product_key_route_update`（`FOR UPDATE`，`USING (owner_tenant_id = 事务租户 AND deleted_at IS NULL)`、`WITH CHECK (owner_tenant_id = 事务租户 AND deleted_at IS NOT NULL)`：插入后唯一允许的更新是写墓碑，已有墓碑的行对更新不可见，墓碑不能清除或改写）；`product_app` 只授予 `SELECT`、`INSERT` 与 `UPDATE (deleted_at, updated_at, updated_by)`，不授予 `DELETE`、`TRUNCATE`。集成测试断言：他租户事务不能插入或更新该行，所属租户只能写一次墓碑，`product_app` 不能删除行、不能修改 `owner_tenant_id`、`product_key` 与 `product_id` |
| 平台任务（`product_platform` + `db.AsPlatform`） | P1 无。DEK 的 `ListStale` / 重新包装（KEK 轮换）随 P-C2 的 DEKStore 提供能力，运维子命令 `product dek rewrap` 在 P4 提供（P-N-14） | — |

### 8.4 Valkey key

不涉及：product 不使用 Valkey（第 4 节）。

### 8.5 S3 对象

不涉及：导入导出同步完成（D17）。

## 9. API

### 9.1 proto 文件与服务

proto 位于 `api/proto/iot/product/v1/`（包 `iot.product.v1`，Go 包 `productv1`），资源类型域名 `product.iot`，`grpcx.ServerDeps.Domain = "product.iot"`。全部 RPC 带 `(iot.common.v1.auth)` 与显式 `principal_types`、protovalidate 规则与中文注释；变更方法 `audit: true`；Create 与有副作用的自定义方法带 `request_id`；会被并发修改的资源带 `etag`。

| 文件 | 服务 | 方法 | 资源 |
|---|---|---|---|
| `category_service.proto` | `CategoryService` | Get / List / Create / Update / DeleteCategory | `categories/{category}` |
| `product_service.proto` | `ProductService` | Get / List / Create / Update / DeleteProduct、PublishProduct、UnpublishProduct、CopyProduct、ResetProductSecret、RevealProductSecret | `products/{product}` |
| `thing_model_service.proto` | `ThingModelService` | GetThingModelDraft、UpdateThingModelDraft、CheckThingModelDraft、PublishThingModelDraft、RevertThingModelDraft、ImportThingModelDraft、Get / ListThingModelVersion(s)、ExportThingModelVersion | `products/{product}/thingModelDraft`（单例）、`products/{product}/thingModelVersions/{thing_model_version}` |
| `script_service.proto` | `ScriptService` | GetScriptDraft、UpdateScriptDraft、RunScriptDraft、PublishScriptDraft、RevertScriptDraft、Get / ListScriptVersion(s) | `products/{product}/scriptDraft`（单例）、`products/{product}/scriptVersions/{script_version}` |
| `topic_class_service.proto` | `TopicClassService` | Get / List / Create / Update / DeleteTopicClass | `products/{product}/topicClasses/{topic_class}` |
| `internal_service.proto` | `InternalService`（仅内部） | ResolveProductConfig、ResolveThingModel、ResolveStorageSchema、VerifyProductSignature、ResolveProductScript | — |
| `thing_model.proto` / `storage.proto` / `types.proto` | — | 物模型结构；存储 schema；`NodeType`、`DataFormat`、`AuthType`、`ScriptFunction` | — |
| `events.proto` / `errors.proto` | — | 领域事件载荷；`ProductErrorReason` | — |

列表约定同 iam：`page_size` / `page_token` / `skip` + `total_size`（`pkg/pagination`，FilterHash 含租户与全部过滤条件）；`ListThingModelVersions`、`ListScriptVersions` 按版本降序，不返回正文（物模型文档、脚本源码），不支持自定义排序与 `skip`；`ListTopicClasses` 不分页（≤ 50）。

**校验与部分更新**：资源消息同时用于 Create 与 PATCH，「Create 必填」的字段（`Product.display_name` / `node_type`、`Category.code` / `display_name`、`TopicClass.path` / `access`）带 `IGNORE_IF_ZERO_VALUE` 或允许零值，必填语义由 biz 判定（API-113）。`UpdateProduct` 与 iam `UpdateSecurityPolicy` 采用同一套嵌套配置的合并规则（proto 注释为准）：显式掩码的路径指向消息字段（`access`、`runtime`、`access.dynamic_registration`）时整体替换该消息，未设置的子字段恢复默认值；指向标量、枚举、Duration 或 repeated 字段（如 `runtime.offline_debounce`、`access.auth_types`、`access.dynamic_registration.mode`）时只替换该字段；**省略掩码时**只取 `access`、`runtime` 中非零的叶子（bool 为 true、Duration 已设置、枚举非 UNSPECIFIED、`auth_types` 非空），零值视为未提供，其余字段保持不变；把 bool 设为 false、把配置恢复默认值必须用显式叶子掩码。因此 `PATCH {runtime:{debug_enabled:true}}` 不会重置 `runtime` 的其他字段，已发布产品只改运行配置也不会误触 `PRODUCT_PUBLISHED_IMMUTABLE`。实现不能照搬 iam 的通用 `ResolveMask`（它在省略掩码时取顶层字段），按 iam `policySetLeaves` 的做法逐叶子展开。`UpdateThingModelDraft` 只接受 `thing_model` 或 `*`；`UpdateScriptDraft` 只接受 `source` 或 `*`，省略掩码时空源码视为未提供，清空草稿须显式指定；`UpdateTopicClass` 省略掩码时 `script_enabled = false` 视为未提供。REST 以查询参数 `updateMask` 传递掩码（取字段原名，如 `?updateMask=script_enabled`），省略时的规则与 gRPC 相同：`api/buf.gen.yaml` 设 `allow_patch_feature=false`，grpc-gateway 不从请求体推断掩码。推断会取请求体中出现的全部字段，使零值被当作显式清空，并使带 `etag` 的请求体因掩码含不可更新的字段而得到 `INVALID_ARGUMENT`（API-31、API-41）。因此请求体可以携带 `etag`，也可以原样回传读取到的资源。service 单测覆盖「只带单个字段的 PATCH 通过 protovalidate」「省略掩码只带 `runtime` 的单个叶子时兄弟字段不变」与「掩码 `access.dynamic_registration` 整体替换该消息（未设置的 `mode` 恢复为预注册）」。

**幂等**：与 iam（iam Q6）相同，`request_id` 只接受、不去重；北向去重由 apigw 的 `Idempotency-Key` 负责（apigw D10）。`Product` 资源不含密钥，返回它的写方法都可回放首次结果；`ResetProductSecret`、`RevealProductSecret` 的响应含密钥，apigw 只记录「已完成」、同键重复请求返回 409（`completed_not_replayable`）。T6 在 apigw 的 `TestRouteTableConsistency` 中把不可回放集合更新为 iam 的 2 个方法加这 2 个方法。`UpdateThingModelDraft`、`ImportThingModelDraft`、`RevertThingModelDraft` 返回带完整物模型的 `ThingModelDraft`（文档上限 512 KiB，网关输出 protojson 时 `EmitUnpopulated`），几百个属性的模型就会超过 apigw 幂等记录的 `max_response_bytes`（默认 64 KiB，上限 256 KiB）；超过时 apigw 只记「已完成、不可回放」，同键重试得到 409（`completed_not_replayable`），客户端与控制台此时先 `GetThingModelDraft`，按 etag 与内容判断写入是否已生效再决定下一步（`ThingModelService` 的 proto 注释写明；T7 的 e2e 覆盖大模型用例）。`UpdateScriptDraft`、`RevertScriptDraft` 返回完整源码（≤ 128 KiB），超过回放上限时同样得到 409，客户端先 `GetScriptDraft`，按 `source_sha256` 判断；`PublishScriptDraft` 的响应不含源码，总能回放。绕过 apigw 重复发布脚本时，第二次因 etag 变化返回 `CONFLICT`，未带 etag 则返回 `PRODUCT_SCRIPT_UNCHANGED`，不会多出一个版本。`RunScriptDraft` 没有业务副作用，不带 `request_id`。绕过 apigw 的其他重复提交按新请求处理（例如再创建一个产品、再重置一次密钥、再查看一次密钥并再写一条审计）。

**限流**：物模型草稿的更新、导入、回溯，试算与发布，以及脚本草稿的更新、回溯、调试运行与发布按租户限流（D14），超出返回 `RATE_LIMITED`（`RESOURCE_EXHAUSTED`），在事务之前判定、没有副作用，apigw 按「确定未执行」释放幂等占位。

### 9.2 内部 API

| RPC | 调用方白名单（`internal.callers`） | 超时 | 缓存要求 | 说明 |
|---|---|---|---|---|
| `ResolveProductConfig(product_key \| 租户 + 产品 ID)` | connector、processor、device、command、data | 1s | 按 `productKey` / 产品 ID，记录 `revision` 与已观测 revision；广播失效；回源前记下已观测值（start），回源期间到达更大广播时重新回源，一次读取最多回源 3 次，第 3 次仍被超过时返回结果但不写缓存；重新回源的结果仍小于 start 时以权威结果为准；订阅确认、重连与 slow consumer 时标记待复核并限速回源；processor 遇到不存在的标识符、connector 自定义 Topic ACL 未命中时按键限速复核（每副本每个 `productKey` 每 10 秒最多 1 次，P2）；TTL 5 分钟 ± 10%；不存在时负缓存 ≤ 30 秒（第 6.3 节） | 已填充默认值；含 Topic 类（与 `revision` 同一快照）；已删除视为不存在 |
| `ResolveThingModel(租户 + 产品 ID, version)` | processor、command、data | 2s | 按（产品, 版本）缓存，版本不可变，只按容量淘汰 | `version=0` 取最新；未发布 `PRODUCT_TSL_NOT_PUBLISHED`（6100）；版本不存在 `PRODUCT_TSL_VERSION_NOT_FOUND`；原样返回存储的规范字节（核对摘要），调用方用 `ParseCanonical` 读取（第 5.5 节） |
| `ResolveStorageSchema(租户 + 产品 ID)` | data | 1s | data-writer 各副本按（租户, 产品）在进程内缓存，以 `StorageSchema.version` 标识（同一版本不可变，不设 TTL，只按容量淘汰）；最新已发布版本大于缓存版本、出现缓存 schema 中没有的属性（每副本每产品每 10 秒最多 1 次）时回源；补偿路径（`ErrSchemaMismatch`）不读缓存、强制回源；同一产品或超级表的并发回源用 singleflight 合并（ADR-0033 约定 7） | 与最近一次 `tsl.published` 的载荷相同 |
| `VerifyProductSignature(product_key, device_name, et, nonce, signature)` | device | 1s | 不缓存 | 密钥不出 product；待签名串由 product 拼接；注册限速、`et` 窗口与 nonce 去重由调用方先完成（第 6.4 节） |
| `ResolveProductScript(租户 + 产品 ID, version)`（P2） | script | 1s | script-runner 按（租户, 产品, 版本）缓存源码与编译结果，版本不可变，不需要失效通知 | 任何已发布版本可读；原样返回存储的源码与 `source_sha256`，由 script-runner 核对；不读取产品配置，单个产品的数据问题不返回 `INTERNAL`；产品不存在 `PRODUCT_NOT_FOUND`，版本不存在或未发布 `PRODUCT_SCRIPT_NOT_FOUND`（第 6.9 节，[P2 数据面共享契约](data-plane.md) §8.4） |

调用身份：调用方以自身服务身份调用（ADR-0027）；服务主体令牌不带租户，因此 product 的对外方法一律不接受 SERVICE 主体，内部方法的租户由请求参数或路由表给出，product 只在该租户的事务内读取。内部方法只读主库（`db` 连接，不经只读副本 `product_ro`）：调用方按 `revision` 判断新旧，副本延迟会返回比已广播的值更旧的结果。各方法的白名单由配置校验约束：`product:productSecret:verify` 只能授予 device，`product:productScript:resolve` 只能授予 script（第 11 节）。

**出站调用**：

| 目标 | 方法 | 用途 | 超时 / 重试 |
|---|---|---|---|
| device | `CountProductDevices` | 删除产品前计数（D13） | 1s / 不重试 |
| script（租户所在池） | `RunDraftScript`，经 `pkg/scriptclient.RunDraft` | 调试运行与发布检查（D24）；以 product 的服务身份调用，script-runner 白名单授予 product `script:draftScript:run` | 5s，受上游截止时间限制 / 不重试 |
| iam | `ResolveRolePermissions`，经 `pkg/iamclient` | 角色权限（D18） | 见 iam 设计 |

`pkg/scriptclient` 的错误映射：`SCRIPT_TENANT_BUSY` → 公共 `RATE_LIMITED`（metadata `retry_after_ms`，同一租户已有草稿在运行）；池不可用、超时 → `UNAVAILABLE`；`INVALID_ARGUMENT` 说明 product 自身的检查有遗漏，返回 `INTERNAL` 并记日志。

### 9.3 主体类型与权限码

格式 `product:<资源>:<动作>`，`read` 覆盖 Get 与 List。

| 资源 | 动作 | 允许的主体 | 平台专用 |
|---|---|---|---|
| `category` | `read` | USER、APP | 否 |
| `category` | `create`、`update`、`delete` | USER | **是**（biz 另校验操作者租户为平台租户） |
| `product` | `read` | USER、APP | 否 |
| `product` | `create`、`update`、`delete`、`publish`、`unpublish`、`copy` | USER、APP | 否 |
| `product` | `resetSecret`、`revealSecret` | USER | 否 |
| `thingModel` | `read`（含试算 `CheckThingModelDraft` 与导出 `ExportThingModelVersion`：两者只读，内容与 Get 等价，API-120） | USER、APP | 否 |
| `thingModel` | `update`、`publish`、`revert`、`import` | USER、APP | 否 |
| `script` | `read`（草稿与版本，含源码） | USER、APP | 否 |
| `script` | `update`、`run`、`publish`、`revert` | USER、APP | 否 |
| `topicClass` | `read`、`create`、`update`、`delete` | USER、APP | 否 |
| `productConfig` | `resolve`（内部） | SERVICE | 内部 |
| `thingModel` | `resolve`（内部） | SERVICE | 内部 |
| `storageSchema` | `resolve`（内部） | SERVICE | 内部 |
| `productSecret` | `verify`（内部） | SERVICE | 内部 |
| `productScript` | `resolve`（内部，P2） | SERVICE | 内部 |

应用主体可以管理产品、物模型与解析脚本（CI 中批量建模；`apps/simulator` 的 `provision` 以 AK/SK 发布脚本），但不能重置或查看 `productSecret`：应用凭据泄露不应扩大为一型一密产线的接管。脚本在 script-runner 的沙箱中执行，没有网络与文件访问，也读不到平台凭据，应用主体发布脚本不扩大它对其他租户或设备密钥的访问范围。

发布脚本会立即改变全部设备报文的解码结果，因此 `script` 的 `publish` 与 `update` 分为两个动作，租户可以只把编辑与调试权限授予开发人员。启用 Topic 类脚本使用已有的 `product:topicClass:create` / `update`，不另设权限码。

### 9.4 iam 菜单与角色模板登记

iam 没有数据库形式的权限目录，菜单与角色模板是 iam 内嵌的 YAML（iam D11、Q9）。由 T6 以单独提交修改 iam（文件归属见第 19 节）：

1. `services/iam/internal/data/catalog/menus.yaml` 追加目录 `product`（产品管理）：页面「品类」（`product:category:read`，操作新建 / 编辑 / 删除为 `platform_only`）、「产品」（`product:product:read`，操作新建 / 编辑 / 删除 / 发布 / 撤销发布 / 复制 / 重置密钥 / 查看密钥）、「物模型」（`product:thingModel:read`，产品详情页签，操作编辑 / 发布 / 回溯 / 导入；试算与导出随页面的读权限）、「Topic 类」（`product:topicClass:read`，产品详情页签，操作新建 / 编辑 / 删除）。内部权限码不上菜单。
2. `role_templates.yaml` 递增 `catalog_version`（1 → 2）：`tenant_admin` 追加 `product:product:*`、`product:thingModel:*`、`product:topicClass:*`、`product:category:read`（**不写 `product:*:*`**：它会匹配平台专用的品类写权限码，违反「普通租户模板不匹配平台专用权限码」的目录单测）；`tenant_viewer` 逐资源追加 `product:product:read`、`product:thingModel:read`、`product:topicClass:read`、`product:category:read`（不写 `product:*:read`：`Pattern.Covers` 要求通配段对通配段，`tenant_admin` 的逐资源通配覆盖不了资源段为通配的模式，`TestTemplateCoverage` 的「系统管理员覆盖只读用户」会失败）；`platform_operator` 追加 `product:category:*`。
3. `catalog_test.go`：`templateDigests` 追加版本 2 的摘要；空导入 `api/gen/go/iot/product/v1` 并让对账测试同时扫描 `iot.product.v1`（目前只扫描 `iot.iam.v1`，只改 YAML 会使对账测试失败）。
4. iam 设计 §9.5 的模板摘要中 `product:*:*` 改为上述清单。
5. iam `internal.callers.product` 收紧为 `[iam:rolePermission:resolve]`：product 不受数据范围约束，不调用 `ExpandDepartments`（最小权限，同 apigw G-N-7）。

目录同步由 iam leader（`catalog.iam`）按 `catalog_version` 自动重写各租户内置角色并发出 `permission.changed`，无需迁移。

解析脚本的登记（P2，随契约 0117 合入）：

1. `menus.yaml` 的目录 `product` 追加产品详情页签「解析脚本」（`product:script:read`，操作 编辑 `update` / 调试运行 `run` / 发布 `publish` / 回溯 `revert`）。
2. `role_templates.yaml` 的 `tenant_admin` 追加 `product:script:*`，`tenant_viewer` 追加 `product:script:read`，`catalog_version` 递增；`catalog_test.go` 追加该版本的摘要。
3. 对账测试 `TestMenusReconcileWithProto` 在 proto 合入后即要求这五个权限码有菜单，因此第 1、2 项须与 `script_service.proto` 的生成代码同一次提交合入（第 19.2 节）。

### 9.5 错误原因

`api/proto/iot/product/v1/errors.proto` 的 `ProductErrorReason`（默认类别 `FAILED_PRECONDITION`），完整说明见生成的 `docs/api/error-codes.md`：

| reason | code | 场景 |
|---|---|---|
| `CATEGORY_NOT_FOUND` | NOT_FOUND | 品类不存在或已删除 |
| `CATEGORY_CODE_DUPLICATED` | ALREADY_EXISTS | 品类编码已占用 |
| `CATEGORY_HAS_CHILDREN` | FAILED_PRECONDITION | 删除有子品类的品类 |
| `PRODUCT_NOT_FOUND` | NOT_FOUND | 产品不存在、已删除或属于其他租户（BOLA） |
| `PRODUCT_PUBLISHED_IMMUTABLE` | FAILED_PRECONDITION | 已发布产品的删除、接入配置修改、Topic 类修改（`script_enabled` 除外）或删除 |
| `PRODUCT_NOT_PUBLISHABLE` | FAILED_PRECONDITION | 发布产品时尚无已发布物模型，或 `DATA_FORMAT_RAW` 产品尚无已发布解析脚本（metadata `rule`，第 5.2 节）。两种情形使用同一条消息模板，因此模板不写明具体原因：中文「产品不满足发布条件：须先发布物模型，透传产品还须先发布解析脚本」，英文 `The product cannot be published ({rule})` |
| `PRODUCT_HAS_DEVICES` | FAILED_PRECONDITION | 删除仍有设备的产品 |
| `PRODUCT_CONFIG_INVALID` | INVALID_ARGUMENT | 配置的跨字段规则（第 5.2 节） |
| `PRODUCT_DYNAMIC_REGISTRATION_DISABLED` | FAILED_PRECONDITION | 签名正确但未开启动态注册（device 映射 6600，协议 §4.5 专用映射） |
| `PRODUCT_TSL_INVALID` | INVALID_ARGUMENT | 物模型结构不合法（含保留字段名、新增服务的保留后缀 `_reply`、列名冲突、取值最坏编码长度超限） |
| `PRODUCT_TSL_INCOMPATIBLE` | FAILED_PRECONDITION | 与发布台账不兼容 |
| `PRODUCT_TSL_BUDGET_EXCEEDED` | FAILED_PRECONDITION | 累积行长或列数超出预算、累积 `prop_ext` 属性或台账大小超出上限（metadata `rule`，并按 `rule` 给出当前值与上限，第 5.4 节） |
| `PRODUCT_TSL_WARNINGS_NOT_ACKNOWLEDGED` | FAILED_PRECONDITION | 有收紧项（含删除已发布的要素）未确认 |
| `PRODUCT_TSL_UNCHANGED` | FAILED_PRECONDITION | 草稿与最新版本相同 |
| `PRODUCT_TSL_NOT_PUBLISHED` | FAILED_PRECONDITION | 尚未发布物模型（内部接口；processor 映射 6100，协议 §4.5 专用映射） |
| `PRODUCT_TSL_VERSION_NOT_FOUND` | NOT_FOUND | 物模型版本不存在或不属于该产品 |
| `TOPIC_CLASS_NOT_FOUND` | NOT_FOUND | Topic 类不存在 |
| `TOPIC_CLASS_PATH_DUPLICATED` | ALREADY_EXISTS | 产品内 path 重复 |
| `TOPIC_CLASS_INVALID` | INVALID_ARGUMENT | Topic 类规则（协议 §3.3），以及只有订阅权限的类启用脚本（`rule=script_requires_publish`） |
| `PRODUCT_SCRIPT_NOT_FOUND` | NOT_FOUND | 脚本版本不存在、未发布或不属于该产品（script-runner 映射为 `SCRIPT_NOT_FOUND`，设备码 6800） |
| `PRODUCT_SCRIPT_INVALID` | FAILED_PRECONDITION | 脚本草稿不能运行或发布（metadata `rule`，第 5.7 节） |
| `PRODUCT_SCRIPT_UNCHANGED` | FAILED_PRECONDITION | 脚本草稿与最新版本相同 |
| `PRODUCT_SCRIPT_REQUIRED` | FAILED_PRECONDITION | 启用 Topic 类脚本时没有可用的 `transformPayload`（第 5.7 节） |

公共原因复用：etag 冲突 `CONFLICT`、配额 `QUOTA_EXCEEDED`（metadata `quota`：`products_per_tenant`、`tsl_bytes_per_tenant`、`topic_classes_per_product`、`thing_model_versions_per_product`、`script_versions_per_product`）、物模型与解析脚本操作的限流以及同一租户草稿运行并发已满 `RATE_LIMITED`（`RESOURCE_EXHAUSTED`，metadata `retry_after_ms`，D14）、script-runner 不可用 `UNAVAILABLE`、字段格式 `INVALID_ARGUMENT`（`field.*`）、平台级接口被非平台租户调用 `PERMISSION_DENIED`。物模型类 reason 沿用错误码规范示例的 `PRODUCT_TSL_*` 命名（ERR-01 示例），对外资源名使用 `thingModel`（API-12 示例）。biz 在 `internal/biz/errors.go` 声明同名哨兵，`internal/service/errors_test.go` 遍历 `ProductErrorReason_name` 校验一致，并向 `errorx.Catalog` 注册中英文模板。

内部接口因单个产品的数据返回 `INTERNAL` 时（`productKey` 与路由不一致、存储的配置无法解码、物模型内容与摘要不符、发布台账缺失或与版本不一致），metadata 必须带 `cause=data_corrupted`，同时带 `product_id`。调用方据此只隔离该产品；不带 `cause` 的 `INTERNAL` 按 product 整体故障处理，会使 processor 暂停拉取。

| 情形 | `ResolveProductConfig` | `ResolveThingModel` | `ResolveStorageSchema` | 是否带 `cause` |
|---|---|---|---|---|
| 产品行的 `productKey` 与路由不一致 | 是 | — | — | 是 |
| `access_config`、`runtime_config` 或枚举列无法解码 | 是 | 是 | 是 | 是 |
| 物模型文档与 `content_sha256` 不符 | — | 是 | — | 是 |
| 台账缺失、无法解码，或版本与产品的 `thing_model_version` 不一致 | — | — | 是 | 是 |
| panic、数据库未预期错误、事务失败 | 是 | 是 | 是 | **否** |

`cause` 在 biz 与 data 层产生错误的位置附加，不在传输层统一补充，避免把整体故障误标为单个产品的问题。北向接口遇到同样的数据时返回相同的错误，`cause` 对控制台没有额外含义。`ResolveProductScript` 不读取上表涉及的列，也不核对源码摘要，因此不产生这类错误（第 6.9 节）；北向的脚本接口核对源码摘要，不符时返回带 `cause=data_corrupted` 的 `INTERNAL`。

内部接口因单个产品的数据返回 `INTERNAL` 时（`productKey` 与路由不一致、存储的配置无法解码、物模型内容与摘要不符、发布台账缺失或与版本不一致），metadata 必须带 `cause=data_corrupted`，同时带 `product_id`。调用方据此只隔离该产品；不带 `cause` 的 `INTERNAL` 按 product 整体故障处理，会使 processor 暂停拉取。

### 9.6 兼容性

解析脚本（P2）全部为兼容新增：新文件 `script_service.proto`、新的错误原因与枚举值、`Product.script_version`，以及 script-runner 的 `RunDraftScriptResponse.implemented_functions`；`TopicClass.script_enabled` 由 `OUTPUT_ONLY` 改为 `OPTIONAL`，字段号与类型不变。旧客户端不受影响：不认识 `script_enabled` 的客户端省略 `update_mask` 更新 Topic 类时，该字段保持不变。旧副本与旧下游的处理见第 18 节。LwM2M 映射与网络组件（P6）、协议主版本字段等之后同样只做兼容新增：配置类字段按第 5.2 节回读并分两步开放（第 18 节）；映射到 TSL 文档的物模型字段按第 5.5 节的格式演进规则分类与上线。

## 10. 事件

**生产**（全部经 outbox，与业务数据同事务；`ce-source=/iot/product`；`Nats-Msg-Id` = outbox 记录 ID）

| Stream | Subject | `ce-type` | 消息体 | `ce-tenant` | 消费者 |
|---|---|---|---|---|---|
| `DOMAIN` | `dom.product.product.changed` | `iot.product.product.changed.v1` | `DomainEvent` + `ProductChangedPayload` | 产品所属租户 | **使用产品缓存的服务副本 core 订阅**（MQ-19 第三项受控例外，ADR-0033）：device（P1）、connector、processor、command、data（P2） |
| `DOMAIN` | `dom.product.product.deleted` | `iot.product.product.deleted.v1` | `DomainEvent` + `ProductDeletedPayload` | 同上 | device（P1，durable `device-dom-product`：写产品墓碑、清理竞态窗口内的设备）。P4 的跨服务清理不消费它，使用 `dom.product.product.purge_requested`（[清理与注销](p4-purge.md)第 11 节） |
| `DOMAIN` | `dom.product.tsl.published` | `iot.product.tsl.published.v1` | `DomainEvent` + `TslPublishedPayload` | 同上 | data（P2，durable `data-dom-tsl`） |
| `AUDIT` | `audit.product.{entity}.{action}`（entity：`category`、`product`、`thing_model_draft`、`thing_model_version`、`script_draft`、`script_version`、`topic_class`；action 为过去式，如 `created`、`updated`、`deleted`、`published`、`unpublished`、`copied`、`secret_reset`、`secret_revealed`、`reverted`、`imported`、`executed`） | `iot.audit.record.created.v1` | `iot.event.v1.AuditRecord` | 产品所属租户；品类为平台租户 | iam（`iam-audit`） |

**每次写操作发布的领域事件**

| 操作 | `product.changed`（`change`） | 其他 |
|---|---|---|
| CreateProduct / CopyProduct | `CREATED` | — |
| UpdateProduct（有实际变化） | `UPDATED` | — |
| Publish / UnpublishProduct（状态变化） | `STATE_CHANGED` | — |
| PublishThingModelDraft | `THING_MODEL_PUBLISHED` | `tsl.published` |
| PublishScriptDraft | `SCRIPT_PUBLISHED` | — |
| Create / Update / DeleteTopicClass（含开关解析脚本） | `TOPIC_CLASSES_CHANGED` | — |
| ResetProductSecret | `SECRET_RESET` | — |
| DeleteProduct | `DELETED` | `product.deleted` |
| 物模型与脚本草稿的更新 / 导入 / 回溯、调试运行脚本、品类变化、RevealProductSecret | 不发布（下游不可见） | — |

**订阅端组件**：`dom.product.product.changed` 的订阅由 `pkg/productclient` 自带的广播组件完成（基于 P-C2 抽取的 `pkg/mq/broadcast`，组件名 `product-broadcast`、指标 `iot_productclient_broadcast_*`），各下游服务单独装配，不依赖本服务是否装配了 iam 广播；`revision` 未变大的消息计为 `ignored`，不打 WARN。

**幂等与顺序语义**

| 事件 | `aggregate_type` | `aggregate_version` | 消费者的合并方式 |
|---|---|---|---|
| `product.changed` | `product` | 产品 `revision` | 只用于失效：提升已观测 revision，丢弃小于它的缓存条目，回源结果小于它时不写入；重复、乱序、丢失都安全（丢失由 TTL 与重连后的复核兜底，第 6.3 节） |
| `product.deleted` | `product` | 删除时的产品 `revision` | 终态，天然幂等；device 先绕过缓存经 `ResolveProductConfig` 确认产品已不存在，再写产品墓碑并清理竞态窗口内的设备，重复执行无副作用（durable，inbox 去重由 device 设计决定；第 6.5 节） |
| `tsl.published` | `product_tsl` | 物模型版本号 | 载荷是累积 schema，DDL 幂等（TD-29）；本地已应用更大版本时可以跳过，不按版本跳过也正确；`columns` 为空时不建表 |

**大小**：`product.changed`、`product.deleted` 约 200 字节；`tsl.published` 常见几 KB。上界由发布预算保证（第 5.4 节）：累积列（含已废弃）≤ 4092 个，每列约 80 字节（列名 ≤ 64 字节加类型、宽度、首次版本与废弃标记），约 330 KB；累积 `prop_ext` 属性（含已废弃）≤ 1000 个，每个 ≤ 70 字节（完整标识符 ≤ 64 字节（D7）加编码标记与消息封装），约 70 KB；合计约 400 KB，小于 MQ-24 的 1MB 硬上限（ADR-0033 约定 6）。product 的 T3 有单测守护这个上界：用 `protocol/tsl/tsltest` 构造最坏台账（最长列名、最多列、最多 `prop_ext` 属性），转换为 `StorageSchema`，装入 `TslPublishedPayload` 与 `DomainEvent` 后用 `proto.Marshal` 编码，断言小于 512 KiB（`protocol` 不能依赖 `api`，测不到真实的消息大小）。

**总量**：单租户的事件总量受两层约束（D14）：发布频率上限（默认每副本每租户 10 次/分钟），以及每次发布把事件存储 schema 的字节计入租户物模型存储配额（默认 1 GiB），因此一个租户产生的 `tsl.published` 字节总数不超过配额，不能靠「累积列很多的模型反复小改发布」放大到占满 DOMAIN 流或拖慢其他租户的事件（第 12 节）。

**消费**

| Stream | Subject 过滤 | 消费者 | 有无副作用 | 幂等方式 | MaxDeliver / DLQ |
|---|---|---|---|---|---|
| core 订阅 | `dom.iam.permission.changed` | 每副本一个无队列组订阅（`pkg/iamclient.Broadcast` + `NewPermissionHandler(az, nil, maxJump)`，不装配部门展开器） | 只清进程内缓存 | `ObserveVersionBounded` 只增 | 不适用（重连与 slow consumer 时 Purge） |

product 没有 durable consumer。

## 11. 配置

`services/product/conf.Config`（内嵌 `app.Config`；环境变量前缀 `IOT_PRODUCT_`，层级用 `__`；密钥经 `*_FILE` 注入）：

| 键 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `app` | `app.Config` | `name=product` | 进程级配置 |
| `grpc` | `grpcx.ServerConfig` | `:9000` | product 没有 HTTP 业务端点，不监听业务 HTTP 端口（管理端口由 `pkg/app` 提供） |
| `db` / `migrate` | `db.Config` / `conf.MigrateConfig`（本服务 conf 包定义：内嵌 `db.Config`，默认值取 `db.DefaultMigrateConfig`，另有 `app_role` / `platform_role`，与 iam 相同） | `product_app` / `product_migrator`、`product_app`、`product_platform` | 运行时经 PgBouncer 连主库（内部接口不读只读副本，第 9.2 节）；迁移直连主库 |
| `nats` / `outbox` / `leader` | `mq.Config` / `outbox.RelayConfig` / `leader.Config` | pkg 默认，`nats.user=product` | — |
| `kms` / `envelope` | `crypto.KMSConfig` / `crypto.EnvelopeConfig` | `local` / pkg 默认 | `productSecret` 信封加密 |
| `principal_token` | `authn.PrincipalTokenConfig` + `keys`（kid（小写）→ `{public_key, principal_types, service}`，只含公钥） | 60s；受众 `iot-internal` | 校验 apigw（USER / APP / SERVICE(apigw)）与各下游服务（只允许 `sub` 等于登记服务名的 SERVICE）签发的内部令牌；P2 由 connector、processor、command、script 各自在接入时登记 `connectordev1`、`processordev1`、`commanddev1`、`scriptdev1`（开发环境 kid），并同时注入公钥（第 19.2 节）：已登记的 kid 缺少公钥时，配置校验失败，product 不能启动 |
| `service_token.active` / `service_token.keys` | string / `map[string]{private_key}` | `productdev1`（本地，`make env` 随机生成） | product 的服务身份签名密钥，`private_key` 为 secret。同一组密钥建两个令牌源：调用 iam 用 `iamclient.NewTokenSource`（受众 `iot-internal-iam`）；调用 device 与 script-runner 用 `authn.NewServiceTokenSource`（受众 `iot-internal`，device T8（0075）加入，D13） |
| `iam` | `grpcx.ClientConfig` | `dns:///iam:9000` | iam 内部接口 |
| `device` | `grpcx.ClientConfig` | `dns:///device:9000`（超时 1s，最多一次尝试，0075） | 删除产品前的设备计数（D13）；以 SERVICE(product) 调用，出站前清除上游主体令牌 |
| `script.pools` / `script.dedicated` | `scriptclient.Config`（池名 → `grpcx.ClientConfig`；租户 ID → 池名） | 本地 `p0`、`p1`，专属表为空 | 草稿运行的目标池（D24）。`pools` 不能为空；两项必须与 processor、command 使用同一份部署配置，否则草稿与该租户的数据面调用落在不同的池。启动时不要求池可达 |
| `internal.callers` | `map[string][]string` | `connector: [product:productConfig:resolve]`；`processor: [product:productConfig:resolve, product:thingModel:resolve]`；`device: [product:productConfig:resolve, product:productSecret:verify]`；`command: [product:productConfig:resolve, product:thingModel:resolve]`；`data: [product:productConfig:resolve, product:thingModel:resolve, product:storageSchema:resolve]`；P2 增加 `script: [product:productScript:resolve]` | 服务主体的调用方白名单；只能出现内部方法的权限码，`product:productSecret:verify` 只能出现在 `device` 下，`product:productScript:resolve` 只能出现在 `script` 下（配置校验强制） |
| `pagination.key` / `pagination.previous_key` | string | — | `secret:"min=32"` |
| `tsl.text_ext_threshold` | int | 1024 | 64～4096；text 写入 `prop_ext` 的阈值（D10），只影响之后首次发布的属性（已发布属性的列宽上限记在台账中） |
| `quota.products_per_tenant` | int | 1000 | 1～100000；只计未删除的产品 |
| `quota.tsl_bytes_per_tenant` | int64（字节） | 1 GiB | 64 MiB～64 GiB；租户物模型与解析脚本存储计费字节：物模型草稿与版本文档、发布事件的存储 schema、脚本草稿与版本源码、每产品固定 4 KiB（含软删除且未清理的产品，D14） |
| `quota.thing_model_versions_per_product` | int | 500 | 10～10000 |
| `quota.script_versions_per_product` | int | 500 | 10～10000 |
| `ratelimit.tsl_compute` | `ratelimit.Limit` | 每秒 2 次、突发 10 | 每副本每租户；草稿的更新、导入、回溯，试算与发布（D14） |
| `ratelimit.tsl_publish` | `ratelimit.Limit` | 每分钟 10 次 | 每副本每租户；发布物模型（在 `tsl_compute` 之外另计） |
| `ratelimit.script_draft` | `ratelimit.Limit` | 每秒 2 次、突发 10 | 每副本每租户；脚本草稿的更新、回溯、调试运行与发布 |
| `ratelimit.script_publish` | `ratelimit.Limit` | 每分钟 10 次 | 每副本每租户；发布脚本（在 `script_draft` 之外另计） |
| `broadcast.max_version_jump` | int | 1000 | iam 权限广播单次版本跳变上限 |

生产检查：`conf.CheckSecrets` 覆盖全部 secret 字段；`deploy/compose/.env.example` 中 product 用到的固定开发值（PG 口令、NATS 口令、本地 KEK `IOT_PRODUCT_KEK`、分页密钥）的 SHA-256 指纹登记到 `DevSecretFingerprints`，经 `SecretPolicy.DenySHA256` 在生产环境拒绝，`conf_test` 与 `.env.example` 双向比对（与 iam 相同）；`make env` 随机生成的内部令牌私钥（`productdev1`）没有固定值，不在指纹之列。本地示例 `configs/product.yaml`（不含口令）与 `.env.example` 的 product 段随 conf 一起由 T1 交付。

## 12. 容量评估

DOMAIN、AUDIT 的 MaxBytes、流量假设和维护窗口见[共享的 JetStream 容量评估](jetstream.md#1-单副本容量评估)。

| 维度 | 估算值 | 依据 / 假设 | 压测实测 |
|---|---|---|---|
| 产品 | 2 万（1000 租户 × 平均 20；上限每租户 1000） | 设计基线 | — |
| 物模型版本 | 20 万行，平均文档 20 KB（text 列 TOAST 压缩后约 7 KB），约 1.4 GB | 平均每产品 10 个版本 | — |
| 物模型存储上界 | 每租户 ≤ 1 GiB（`quota.tsl_bytes_per_tenant`，压缩前，含发布事件的存储 schema 与每产品 4 KiB）；平台 ≤ 租户数 × 配额；含软删除的产品行与路由行每租户 ≤ 262144 | 恶意租户在配额内写满也只占自己的额度；`iot_product_tenant_tsl_usage_ratio` 与 `IotProductTslStorageQuotaHit` 见第 15 节 | — |
| 解析脚本版本 | 约 4 万行，约 320 MB（压缩前） | 透传或启用 Topic 类脚本的产品占 10%（2000 个），平均 20 个版本，每个 8 KiB；上界由 `tsl_bytes` 配额限定，单产品最多 500 × 128 KiB = 64 MiB | — |
| 脚本调试与发布 | `RunDraftScript` < 1/s；每次发布 1 次调用 | 只在编辑脚本时发生；单租户每副本最多 2 次/秒，且在 script-runner 的每个副本上同时只运行一个 | — |
| 单租户滥用（发布与试算） | 事件：最坏模型（累积约 4092 列，事件约 400 KB）反复小改发布，每副本每租户 10 次/分钟，2 副本约 8 MB/分钟；事件字节计入 1 GiB 配额，总量 ≤ 1 GiB（约 2600 次最坏发布）。CPU：1000 个属性的解析与规划约 50ms，每副本每租户 2 次/秒，2 副本合计约 0.2 核 | D14 的限流与计费；未限流时一个只读用户以 apigw 用户层限额 50 次/秒调用试算即需约 2.5 核，超过 product 的 2 × 1 核 | T3 基准测试；P5 压测 |
| 北向 QPS | < 50/s，写 < 5/s | 控制台与开放接口的管理操作 | — |
| `ResolveProductConfig` | 稳态 < 1000/s | 2 万产品 × 15 个缓存副本 ÷ 5 分钟 TTL（± 10% 抖动，避免同时写入的条目同时到期）；广播失效后的回源只针对变化的产品 | 待 P5 |
| NATS 重连 | 全部下游副本同时重连时，回源量 = 副本数 × 每副本限速（15 × 50/s = 750/s），持续到各副本的待复核条目刷新完（活跃产品 ÷ 50/s） | 重连不清空缓存，条目标记待复核、TTL 内继续使用、后台限速刷新（第 6.3 节）；若整体清空则瞬时为「活跃产品 × 副本数」（最坏约 30 万次） | P5 压测项 |
| `ResolveThingModel` | < 10/s | 按版本缓存，只在新版本发布与副本冷启动时回源 | — |
| `ResolveStorageSchema` | 稳态 < 10/s | data-writer 按版本缓存，只在新版本发布（每个 writer 副本每次发布回源一次）、副本冷启动、出现未知属性（每副本每产品每 10 秒最多 1 次）与写入补偿时回源（ADR-0033 约定 7） | 待 P5 |
| `ResolveProductScript` | 稳态接近 0；script-runner 副本冷启动时约 1000 次，单次响应 ≤ 128 KiB | 每池承担一半的脚本产品，每个产品回源一次；源码缓存 4096 条 / 64 MiB、singleflight 合并、确定的失败缓存 10 秒（script 设计 §6.4）。主键级查询，不需要限流 | 待 P5 |
| 冷启动尖峰 | 单个 processor 副本启动后 1 分钟内回源其活跃产品（≤ 2 万次） | singleflight 合并；每次是一次主键查询 + 一次范围查询 | 待 P5 |
| 内部接口延迟 | 目标 P99 < 20ms（G6） | 主键 + 范围查询，单次 < 5ms | T5 基准测试记录；P5 压测 |
| 发布物模型 | 1000 个属性的文档解析 + 规划约 50ms；事务 < 200ms | 纯计算 + 4 行写入 | T3 基准测试 |
| 发布脚本 | 一次草稿运行通常 < 50ms；事务 < 50ms | 编译与空报文执行为毫秒级，script-runner 单次预算 1.5s | PS-4 e2e 记录 |
| PG 连接 | 2 副本 × (app 20 + DEK 4 + migrator 2) ≈ 52，经 PgBouncer；DEK 池为 `db` 配置派生的独立小连接池（`max_conns` 4、`min_conns` 0，不加入业务事务） | PG-68 | — |
| 实例 | 2 副本 × 1 核 / 512 MiB | 读多写少；单次发布的峰值内存约 20 MB（1000 属性的模型与台账） | — |

**瓶颈与扩展**：内部接口的回源量随下游副本数与产品数线性增长，靠缓存 TTL 与广播控制；首个瓶颈是 PG 的 `ResolveProductConfig` 查询（主键 + Topic 类范围查询），可水平扩展 product 副本与 PgBouncer 连接池。内部接口必须读主库（第 9.2 节），不能用只读副本分担。

## 13. 可靠性

**失败模式与降级**

| 故障场景 | 影响 | 检测 | 处置与降级 |
|---|---|---|---|
| PostgreSQL 不可用 | 管理接口与内部接口失败 | `/readyz`、`iot_db_pool_*`、gRPC 5xx | 返回 `UNAVAILABLE`；下游使用已缓存的配置与物模型继续工作，新产品、TTL 过期的条目回源失败时按下游的错误语义处理（connector 认证返回 503 类，processor NAK 重试） |
| NATS 不可用 | outbox 积压：下游缓存失效与 data 建表延迟 | `IotProductOutboxLagHigh` | 业务写入不受影响；恢复后补发；下游 TTL 5 分钟兜底；data-writer 写入遇到缺列时经 `ResolveStorageSchema` 自行补 DDL（TD-28） |
| iam 不可用 | 鉴权加载角色失败 | `iot_authz_*` | authz 缓存（5 分钟）吸收短时故障；超时后 fail closed（`UNAVAILABLE`），内部接口不依赖 iam（服务主体按本地白名单判定） |
| KMS 不可用 | 新建 / 复制 / 重置 / 查看密钥与签名校验失败（DEK 未缓存时） | Envelope 错误率 | 已解密的 DEK 缓存 5 分钟；超时返回 `UNAVAILABLE`；其他接口不受影响 |
| device 不可达 | 删除产品失败 | gRPC 客户端指标 | `UNAVAILABLE`，不放行（D13） |
| script-runner 的某个池不可用 | 该池租户不能调试与发布脚本；已发布脚本的读取、草稿编辑与其他接口不受影响 | `iot_product_script_publishes_total{result="unavailable"}` 与 `IotProductScriptCheckUnavailable`；`iot_scriptclient_*` | `UNAVAILABLE`，不跳过检查直接发布：未经检查的版本会使该产品的全部上行得到 6801；就绪检查不包含 script-runner |
| 存储的脚本源码与摘要不符 | 该版本的上行消息进 DLQ，透传下行失败；其他版本与产品不受影响 | script-runner 的 `IotScriptSourceMismatch` | product 原样返回，由 script-runner 只隔离该版本；以相同内容重新发布得到新版本（第 5.7 节），再重放 DLQ |
| 广播丢失 / 乱序 / 重复 | 下游缓存延迟失效 | `iot_mq_connection_events_total`、`iot_productclient_broadcast_*`（订阅方） | 按已观测 `revision` 比较；订阅确认与重连后标记待复核并限速刷新；静默丢失中放宽方向的变化由按失败触发的复核及时生效（P2）；TTL 兜底 |
| 权威库 revision 回退：异步复制下主库切换丢失了 relay 已发出事件的事务；对 `iot_product` 做 PITR 恢复；伪造或误发的超大 revision | 下游已观测 revision 大于权威值，回源结果都「旧于」已观测值 | `iot_productclient_revision_regressions_total`（订阅方）及其告警 | 只有重新回源的结果仍小于该次回源开始时的已观测值，才以权威结果为准、重置该键的已观测值并写入缓存（第 6.3 节），不出现持续的 `UNAVAILABLE`；回源期间到达更大广播的正常竞态不计为回退；内部接口只读主库，副本延迟不会触发；PITR 或切换后按 runbook 核对最近的写操作（丢失的事务需要用户重做，其事件可能已被下游处理）。丢失的物模型与脚本版本号之后会被重新使用，而下游按版本号缓存且不过期：在重新发布之前滚动重启 script-runner、processor、command 与 data，清空旧内容（runbook 由 PS-4 补充） |
| NATS 滚动重启（下游全部副本同时重连） | 回源量短时上升 | `IotProductInternalLatencyBudgetBurn` | 每副本限速回源，总量有界（第 12 节）；条目在 TTL 内继续可用，不出现大面积 503 |
| `tsl.published` 进入 data 的 DLQ（P2） | 超级表未建 / 未加列 | data 的告警 | data-writer 补偿路径回源 `ResolveStorageSchema`；DLQ 重放 |
| 实例被杀 / 滚动升级 | 在途请求 | — | `pkg/app` 摘流 → 等在途 → drain；outbox leader 由其他副本接管 |

**超时与重试**

| 调用 | 超时 | 重试 | 幂等保障 |
|---|---|---|---|
| 北向请求（经 apigw） | 5s | 不重试 | `Idempotency-Key`（apigw；`ResetProductSecret`、`RevealProductSecret` 不回放，重复返回 409，第 9.1 节）、etag；`request_id` 不去重 |
| 内部接口 | 1s（`ResolveThingModel` 2s） | 调用方仅对 `UNAVAILABLE` 重试 | 只读 |
| product → iam | 1s（authz `LoadTimeout` 3s 内） | grpcx 默认 | 只读 |
| product → device（计数） | 1s | 不重试 | 只读 |
| product → script-runner（草稿运行） | 5s，受北向截止时间限制 | 不重试 | 脚本没有副作用 |
| KMS | 5s | Transit 客户端重试 | 只读 |

**提交点**：变更类操作在业务 + outbox + 审计同一事务提交后返回；产品创建、复制、发布物模型、发布脚本、删除都是单事务。`RevealProductSecret` 先在事务外解密，审计事务提交后才返回明文（第 6.6 节）；`RunScriptDraft` 在审计事务提交后才返回结果（第 6.8 节）。

**一致性**：下游缓存与 data 的 schema 经 outbox 最终一致（目标 P99 < 5 秒）；物模型发布在 product 内是强一致的（版本号、台账、产品 `thing_model_version` 同事务），脚本发布同样如此（版本行与产品 `script_version` 同事务）。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 认证 | 只接受内部主体令牌（受众 `iot-internal`）：apigw 的 kid 可签 USER / APP / SERVICE(apigw)，各下游服务的 kid 只能签 `sub` 等于登记服务名的 SERVICE（ADR-0027） |
| 授权 | 每个 RPC 显式声明主体类型；USER / APP 经 `pkg/authz`（角色权限来自 iam，`WithStrictServiceScopes`）；SERVICE 只能调用内部方法并按调用方白名单逐方法放行（N-13）；品类写方法另校验平台租户 |
| 多租户 | 租户只来自主体；全部租户表 RLS + 显式 `tenant_id` 条件；路由表只在内部接口中读取，写入由 RLS 写入策略（`owner_tenant_id` 等于事务租户）与列级 GRANT（不能删除、不能改键与所属租户）约束（第 8.3 节） |
| BOLA | 产品、物模型与脚本版本、Topic 类按 ID 访问时校验租户（RLS），不存在或不属于本租户统一 `*_NOT_FOUND`；子资源校验父资源归属（`products/{A}/topicClasses/{B}` 中 B 必须属于 A；`RevertScriptDraft` 的版本必须属于同一产品） |
| 敏感字段 | `productSecret` 信封加密（D2）；proto 标注 `SENSITIVITY_SECRET`，审计与日志脱敏；不进入事件与下游缓存（签名校验在 product 内） |
| 输入 | 物模型与 TSL JSON 有大小、深度、数量上限并经 fuzz（SEC-60）；过滤字段白名单与长度上限（SEC-66）；`update_mask` 白名单防批量赋值（SEC-54）；脚本源码 ≤ 128 KiB、UTF-8、不含 NUL（SEC-62） |
| 租户脚本 | product 不解析、不执行脚本（SEC-80），只把源码作为数据保存和传输；编译与执行都在 script-runner。`error_message` 与 `detail` 由 script-runner 给出，只含固定文字、错误类型名与行列号，不含源码与输入。源码不属于须加密的敏感字段（SEC-04），读取受 `product:script:read` 控制；控制台应提示不要在脚本中写入密钥，脚本没有网络访问，不需要凭据 |
| 出站请求 | 只有平台内部的 iam、device、script-runner、KMS，地址来自配置；没有租户可控的出站地址（不需要 `pkg/egress`） |
| 审计 | 全部变更同事务审计（D16）；查看密钥逐次审计；平台人员代租户操作由 iam 另存平台副本（ADR-0028）；代租户读操作由 apigw 审计（ADR-0032） |

**STRIDE 威胁分析**

| 类别 | 威胁场景 | 对策 |
|---|---|---|
| S 伪装 | 被攻破的下游服务冒充 device 调用 `VerifyProductSignature` 做签名预言机；伪造用户主体 | 调用方白名单（`productSecret:verify` 只给 device，配置校验强制）；kid 与服务名绑定；待签名串由 product 按协议拼接（只能验证 `register` 注册串，不能计算任意串的 HMAC）；签名校验按调用方计数与告警 |
| T 篡改 | 篡改物模型使 data 建出错误的列；伪造 `dom.product.*` 广播让下游缓存反复失效；被攻破的 data-api 借 DLQ 重放权伪造 `product.deleted`，使在用产品被 device 永久封住并删除近期设备；跨租户写路由表 | 发布只经 product（DDL 输入来自台账）；`dom.product.>` 只授予 product 发布，data-api 重放授权拒绝 `product.changed`；伪造的超大 revision 由下游以权威结果纠正（第 6.3 节）；device 处理 `product.deleted` 前绕过缓存向 product 核实产品已不存在（第 6.5 节）；路由表的 RLS 写入策略与列级 GRANT；已发布的脚本版本对 `product_app` 只可插入，源码随 `source_sha256` 下发并由 script-runner 核对 |
| R 抵赖 | 否认发布了破坏性的物模型或脚本、否认查看过密钥 | 物模型与脚本的发布、回溯、导入，脚本调试运行，查看密钥全部审计（含摘要、版本、操作者），保留 ≥ 180 天 |
| I 信息泄露 | `productSecret` 泄露（日志、事件、缓存、API）；经 `productKey` 枚举他租户产品 | 明文只在重置与查看两个专用响应中出现（apigw 不保存其响应体）、审计脱敏、不进入事件与缓存；对外 API 不支持按他租户的 `productKey` 查询；`productKey` 是否存在不作为机密（随机键空间约 5.2 × 10^19），`VerifyProductSignature` 统一返回 `valid=false`，不做耗时对齐；脚本源码只授予 script 读取，日志、指标、事件与审计都不含源码、调试输入与输出 |
| D 拒绝服务 | 超大物模型耗尽 CPU / 内存；单租户高频试算或发布占满共享的 product 实例（拖慢全平台依赖的内部接口）；累积列很多的模型反复小改发布，放大 `tsl.published` 的事件量，拖慢其他租户的事件并占满 DOMAIN；反复「建产品、发布、删除」耗尽共享库存储；反复调试运行失控脚本占用 script-runner；反复发布脚本写满存储或反复失效下游缓存；注册请求洪泛打到 product | 文档、要素、深度上限；物模型计算类操作与发布按租户限流（D14）；事件存储 schema 字节、每产品固定开销计入租户物模型存储配额（D14），单租户的事件总量与软删除行数有界（第 10、12 节）；每产品物模型与脚本版本数配额；脚本草稿操作与发布按租户限流，源码字节计入同一存储配额，script-runner 另限制每租户每副本一个草稿并发、单次执行 50 ms；累积台账上限使单个事件大小有界；北向通用限流由 apigw 执行；注册限速由 device / connector 在调用前执行（第 6.4 节） |
| E 权限提升 | 普通租户修改平台品类；应用凭据泄露后重置 `productSecret` 接管产线；他租户主体经内部接口读取产品 | 品类写方法平台专用 + biz 校验平台租户；密钥操作只允许用户主体；内部接口只接受服务主体 |

**已知缺口**

- `productSecret` 泄露后可抢注未激活设备（协议 §2.6 已说明处置）：P1 提供重置与查看审计，注册量突增、重复注册与新来源的告警随 P4 动态注册运行链路实现，见[设备凭据](p4-credentials.md)第 14 节。
- 用户令牌在业务服务之间的透传重放（iam Q4 / N-13 的剩余风险①）：apigw 签发的用户令牌受众同为 `iot-internal`，被攻破的业务服务（如 device、connector）拿到租户管理员的令牌后，可以在 60 秒内以该用户身份调用 product 的任何方法，包括 `RevealProductSecret`（查看）与 `ResetProductSecret`（重置）`productSecret`。「只允许用户主体」防不住这一点。补偿措施：查看与重置逐次审计（含操作者与调用来源），`IotProductSecretRevealBurst` 告警送安全值班。按服务区分受众会使令牌透传到第二个服务即被拒，apigw D16 已评估为不采用，因此这是接受的剩余风险。服务主体自身只能调用内部只读方法并按白名单判定。product 自身调用 device 时清除上游令牌、改用服务身份（D13），不扩大这个缺口。
- data-api 为 DLQ 重放持有 `dom.>` 的发布权（MQ-65 补充），被攻破时可以伪造 `product.deleted`。device 在写墓碑前向 product 核实（第 6.5 节），产品或键仍在用时转 DLQ 并告警。对已删除的产品，双重核实无法保证消息时间真实，自动清理仍受首次立碑冻结的窗口约束。另见 messaging-nats.md 第 13 节与 iam 设计第 14 节的 data-api 剩余风险。

## 15. 监控告警

**指标**（注册到 `app.Metrics()`，标签有界，不含租户 / 产品）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_product_tsl_publishes_total` | Counter | `result`（`published`、`invalid`、`incompatible`、`budget_exceeded`、`warnings_not_acknowledged`、`unchanged`、`conflict`、`quota_exceeded`） | 物模型发布结果 |
| `iot_product_script_publishes_total` | Counter | `result`（`published`、`invalid`、`unchanged`、`conflict`、`quota_exceeded`、`unavailable`） | 脚本发布结果；`unavailable` 为 script-runner 不可用。被限流与租户草稿并发已满不计入 |
| `iot_product_quota_rejections_total` | Counter | `quota`（`products_per_tenant`、`tsl_bytes_per_tenant`、`topic_classes_per_product`、`thing_model_versions_per_product`、`script_versions_per_product`） | 配额拒绝次数 |
| `iot_product_tenant_tsl_usage_ratio` | Histogram | — | 每次写入物模型或脚本的草稿、版本后，该租户 `tsl_bytes` ÷ 配额（桶 0.1～1.0），观察租户存储逼近上限的情况 |
| `iot_product_tsl_publish_duration_seconds` | Histogram | — | 发布事务耗时（含规划），带 exemplar |
| `iot_product_tsl_row_budget_ratio` | Histogram | — | 发布后累积行长 ÷ 40960（桶 0.1～1.0），观察预算余量 |
| `iot_product_internal_calls_total` | Counter | `caller`（登记的服务名或 `unknown`）、`method`、`result`（`allowed`、`denied`） | 内部接口按调用方计数（与 iam 同构） |
| `iot_product_signature_verifications_total` | Counter | `result`（`valid`、`invalid`、`disabled`） | 动态注册签名校验 |
| `iot_product_secret_operations_total` | Counter | `op`（`reveal`、`reset`） | 密钥查看与重置 |
| `iot_product_key_collisions_total` | Counter | — | `productKey` 生成冲突（正常恒为 0） |
| pkg 提供 | — | — | `grpc_server_handled_total`、`grpc_server_handling_seconds`（`grpc_service` 为 `iot.product.v1.<Service>`）、`iot_db_*`、`iot_mq_*`（含 outbox）、`iot_authz_*`、`iot_leader_*`、`iot_ratelimit_requests_total{limiter="product_tsl_compute" \| "product_tsl_publish" \| "product_script_draft" \| "product_script_publish", result}`（`ratelimit.Instrument`）、`iot_scriptclient_*`（`pkg/scriptclient`，按池） |
| 订阅方（`pkg/productclient`，各下游服务注册） | — | — | `iot_productclient_broadcast_*`（广播组件）、`iot_productclient_revision_regressions_total`（权威 revision 回退后以权威结果为准的次数，第 6.3 节） |

以上业务指标在 `docs/standards/observability.md` 第 2.3 节登记（T7；脚本相关的指标与取值由 PS-4 登记）。调试运行的次数与结果看 script-runner 的 `iot_script_draft_runs_total`，product 不重复计数。

**日志与追踪**：gRPC unary 拦截器为 `/iot.product.` 前缀的调用建 span，名为 `product.<RPC>`，属性 `iot.tenant_id`、`iot.product_id`；预期内的失败（`InvalidArgument`、`NotFound`、`AlreadyExists`、`FailedPrecondition`、`PermissionDenied`、`Aborted`、`ResourceExhausted`）不标 Error；发布物模型另建子 span `product.PlanThingModel`（属性：要素数、新增列数、行长）；发布脚本另建子 span `product.CheckScript`（属性：源码字节数、已实现的入口，不含源码）；日志不记录物模型全文、TSL JSON、脚本源码与调试输入输出（LOG-50～53），`productSecret` 一律 `log.Secret`。脚本版本行缺失（第 6.9 节）与源码摘要不符各记一条 ERROR，带产品 ID 与版本号。

**看板**：`deploy/observability/grafana/dashboards/iot-product.json`（uid `iot-product`）：RED 与 SLO 燃烧率、内部接口按调用方的调用量与拒绝、物模型发布结果与耗时、预算余量分布、脚本发布结果与各脚本池的熔断状态、签名校验结果、密钥操作、outbox 延迟与隔离、依赖（PG / NATS / iam / KMS / script-runner）、运行时与选主。

**告警规则**（`deploy/observability/prometheus/rules/product.rules.yaml`，runbook 在 `docs/ops/runbooks/product/`）

| 告警 | 条件 | 级别 | 处置 |
|---|---|---|---|
| `IotProductInternalAvailabilityBudgetBurn` | 内部接口可用性 SLO 多窗口燃烧率（Sloth 默认窗口） | critical / warning | 查 PG、实例与最近发布 |
| `IotProductInternalLatencyBudgetBurn` | 内部接口延迟 SLO 燃烧率 | critical / warning | 查慢查询、回源尖峰（下游副本批量重启） |
| `IotProductApiAvailabilityBudgetBurn` | 对外接口可用性 SLO 燃烧率 | critical / warning | 同上 |
| `IotProductInternalCallsDenied` | `increase(iot_product_internal_calls_total{result="denied"}[10m]) > 0` | warning | 新服务漏配白名单或服务被攻破 |
| `IotProductSignatureFailureSpike` | 10 分钟内 `invalid` 占比 > 50% 且次数 > 100 | warning | 疑似 `productSecret` 爆破或泄露后的抢注，联系租户重置密钥 |
| `IotProductSecretRevealBurst` | 1 小时内 `reveal` > 20 | info（送安全值班） | 复核审计中的操作者 |
| `IotProductKeyCollision` | `increase(iot_product_key_collisions_total[1h]) > 0` | warning | 检查随机源与生成代码 |
| `IotProductTslStorageQuotaHit` | `increase(iot_product_quota_rejections_total{quota="tsl_bytes_per_tenant"}[1h]) > 0` | info | 复核该租户物模型与脚本的发布频率和文档大小（审计），判断是正常增长还是滥用 |
| `IotProductTslRateLimited` | `increase(iot_ratelimit_requests_total{limiter=~"product_(tsl\|script)_.*", result="limited"}[10m]) > 50` | info | 按审计找出高频试算、发布或调试脚本的租户，判断是批量自动化还是滥用 |
| `IotProductScriptCheckUnavailable` | `increase(iot_product_script_publishes_total{result="unavailable"}[10m]) > 0` 持续 10 分钟 | warning | 查 script-runner 各池的就绪状态与 `iot_scriptclient_pool_circuit_open`，以及 product 的 `script.pools` 配置 |
| `IotProductClientRevisionRegression` | `increase(iot_productclient_revision_regressions_total[10m]) > 0`（全部下游） | warning | 核对 product 库是否刚发生主库切换或 PITR；若无，排查伪造的 `product.changed`（NATS 授权） |
| `IotProductOutboxLagHigh` | `iot_mq_outbox_lag_seconds{svc="product"} > 60` 持续 5 分钟 | warning | 查 NATS 与 leader |
| `IotProductOutboxQuarantined` | `iot_mq_outbox_dead_records{svc="product"} > 0` | warning | 排查后 `outbox.Requeue` |

**SLO**（`deploy/observability/slo/product.yaml`，Sloth 规格；燃烧率规则与 iam 一样先手写）

| SLO | 目标 | SLI |
|---|---|---|
| internal-availability | 99.9%（30 天） | `InternalService` 未返回服务端错误码的比例 |
| internal-latency | 99%（30 天） | `InternalService` 耗时 ≤ 100ms 的比例 |
| api-availability | 99.9%（30 天） | 对外服务未返回服务端错误码的比例 |

internal-latency 的 100ms 是告警口径，比 G6 的设计目标（P99 < 20ms）宽，留出余量；设计目标由 T5 基准测试与 P5 压测验证，不作为告警阈值。

## 16. 包结构

```text
services/product/
├── go.mod                         go 1.27.5、不写 toolchain 行；replace api、pkg、protocol
├── cmd/product/main.go            cli.Execute：serve / migrate / version / probe（T1 写定后不再改动）
├── server/                        公开：装配（供 allinone 复用）
│   ├── server.go                  Serve、Migrate、New、Register、Handle
│   ├── infra.go                   db、nats、kms/envelope、iam 客户端、scriptclient、密钥集（OnStop 与健康检查）
│   ├── wire.go                    wireCtx（tx、events、auditor、auditCodec、pager、grpc）与 registers 钩子表
│   ├── authorizer.go              调用方白名单 Authorizer 装配（pkg/authz，P-C2）
│   ├── register_<domain>.go       category、product、thing_model、topic_class、internal 五个钩子（T1 为桩，T2～T5 各自替换）；
│   │                              script（PS-2）
│   ├── components.go              outbox relay、iam 权限广播订阅
│   ├── migrate.go、tracing.go
│   └── *_integration_test.go      模块内装配集成测试
├── conf/                          Config、DefaultConfig、Validate、LoadConfig、SecretPolicy
└── internal/
    ├── biz/                       errors.go、ports.go（Transactor、EventPublisher、Auditor、RateLimiter、Clock、IDGenerator）、
    │                              events.go；category*.go、product*.go（配置默认值与规则、状态机、配额）、thing_model*.go（发布、
    │                              回溯、导入；调用 protocol/tsl）、script*.go（草稿、发布规则、调试运行；端口 ScriptRunner）、
    │                              topic_class*.go（调用 protocol/topic）、internal*.go；
    │                              <domain>_ports.go（各自写 mockgen 指令，TEST-18）；mock/mock_<domain>.go
    ├── service/                   每个 gRPC 服务一个文件 + convert_<domain>.go（含 proto ↔ tsl.Model、存储 schema）、errors.go、
    │                              principal.go；列表、过滤、掩码、etag、资源名解析用 pkg/listing、pkg/pagination、pkg/aip
    │                              （编码注册表 aip.Codec 在 server/wire.go 创建：审计前后值与事件载荷各一个实例）
    ├── data/                      data.go（Transactor）、各仓储（列白名单 + pkg/db 的 ApplyFilter / ApplyOrder / ApplyPage）、
    │   │                          route.go（路由表）、usage.go（租户用量与配额）、
    │   │                          product_init.go（创建 / 复制时初始化草稿、台账与 Topic 类）、outbox.go、auditor.go、
    │   │                          secret.go（生成与信封加密）、dek.go（pkg/dekstore 装配）、device_counter.go、
    │   │                          script.go（脚本草稿与版本）、script_runner.go（pkg/scriptclient 适配与错误映射）、
    │   │                          metrics.go、budget_golden_test.go
    │   ├── migrations/            goose SQL + migrations.go（outbox、DEK 表与 GRANT 的 Go 迁移）
    │   └── models_<domain>.go     GORM 模型
    └── testutil/                  集成测试辅助（建库、迁移、签内部令牌）
```

- biz 不引用 `pkg/db`、`pkg/mq`、`pkg/crypto`、`pkg/authn`、`pkg/audit`、`pkg/iamclient`、`pkg/productclient`、`pkg/scriptclient`、`pkg/aip`、`api/gen`（depguard，`.golangci.yml`，完整清单见 LAY-22）；可以引用 `protocol/tsl`、`protocol/topic`、`pkg/listing`、`pkg/errorx`、`pkg/clock`、`pkg/idgen`、`pkg/principal`。
- 物模型的 proto ↔ `tsl.Model` 转换与 `ThingModelAuditSummary` 的生成在 service 层（`convert_thing_model.go`，T2 交付，品类模板与物模型共用），往返一致性有单测与 fuzz；`tsl.Ledger` → `StorageSchema` 的转换在 `convert_storage_schema.go`（T3）。
- `pkg/productclient`（T5）：`Client`（`InternalService` 客户端，以本服务身份调用）、`Cache`（按 `productKey` / 产品 ID 缓存配置，按（产品, 版本）缓存物模型文档；singleflight、负缓存（与 `CHANGE_CREATED` 的竞态判定）、TTL 抖动、已观测 revision 与 `change` 的有界 LRU、回源期间到达更大广播时重新回源（一次读取最多 3 次）、权威 revision 回退时以权威结果为准、复核代数与限速后台刷新、按失败触发的按键限速复核（P2 随 connector、processor 的前置任务交付），第 6.3 节）、`Broadcast`（基于 `pkg/mq/broadcast` 的订阅组件，组件名 `product-broadcast`，处理 `dom.product.product.changed`：提升已观测 revision 并失效，`revision` 未变大返回 `broadcast.ErrIgnored`；`Handler.Reset` 只递增复核代数并标记待复核，不清除已观测 revision）。`pkg` 不能依赖 `protocol`，因此缓存的是规范文档字符串，由调用方用 `tsl.ParseCanonical` 与 P2 的校验器编译，并以版本为键缓存校验器。

## 17. 测试策略

| 层 | 内容 | 门禁 |
|---|---|---|
| `protocol/tsl`、`protocol/topic` 单测与 fuzz | 每条结构规则（含顶层作用域「模块 `pump` 与默认模块 struct 属性 `pump`」冲突、`value` / `time` 保留字段名、`value_size_exceeded` 的边界）、兼容规则（第 5.4 节，含列宽上限按台账记录值判定、删除要素为 `element_removed` 收紧项）、预算与累积上限边界（4092 / 4093 列、1000 / 1001 个 `prop_ext` 属性、2 MiB 台账）、0 列模型、列名规则各一组表驱动用例；`Parse` 拒绝未知字段而 `ParseCanonical` 忽略未知字段、两者对未知 schema / 类型 / 枚举取值都报错；`Marshal` 的 golden 测试；高于 `LedgerFormat` 的台账被拒；规范化往返；fuzz 见第 5.6 节 | `protocol/` ≥ 80% |
| biz 单测 | 配置默认值与跨字段规则、状态机、已发布锁定、配额（含用量表无返回行的映射）、发布判定的 reason 优先级、回溯后再发布、删除的设备计数分支、平台租户判定、查看密钥的审计失败不返回明文与解密失败不写审计、物模型计算类操作与发布的限流（超出时不进入事务）、`tsl_bytes` 计费口径（版本文档 + 事件存储 schema、每产品 4 KiB）；`clock.NewFake` | `services/product/internal/biz` ≥ 70% |
| service 单测 | `errors_test.go`；update_mask 白名单（含 `runtime.*` 叶子与恢复默认值；`access.dynamic_registration` 整体替换）；**省略掩码只带 `runtime` 单个叶子时兄弟字段不变**、只带 `access` 子集的已发布产品更新只比较提供的叶子；**只带单个字段的 PATCH 通过 protovalidate**（每个 Update 方法一例）；proto ↔ `tsl.Model` 往返；AIP-160 过滤（附 fuzz）；**每个 RPC 的鉴权结果**（未声明 / 内部 / 权限码 / 主体类型 / 未登记服务）；`audit: true` 方法成功调用恰好一条审计 | 变更行 ≥ 80% |
| 预算对照测试 | data 层 `budget_golden_test.go`：`protocol/tsl` 与 `pkg/tdx.CheckBudget` 对同一组模型的结论与字节数一致（D9） | `make test` |
| 模块内装配集成测试 | `server/*_integration_test.go`：testcontainers 起 PG / NATS，真实执行 `Migrate` 与 `Serve`，走一遍 `/readyz` 与各服务的 gRPC 调用 | `make test-integration` + `make cover-diff` |
| data 集成测试 | 迁移在空库成功；全部表 / 列有 COMMENT；平台级表清单与 RLS（租户表全部开启；`product_category` 不开启；`product_key_route` 只有写入策略）；**每张租户表的 RLS 隔离**与「省略 tenant 条件仍隔离」（TEST-49）；唯一约束翻译（`productKey`、品类编码、Topic 类 path、版本号）；乐观锁；路由表与产品同事务回滚；路由表的写入策略与列级 GRANT（他租户不能插入或更新；所属租户只能写一次墓碑，不能清除或改写；`product_app` 不能删除、不能 TRUNCATE、不能改键、产品 ID 与所属租户）；`productKey` 冲突换键（注入固定键）；草稿、版本与品类模板读出的字节与写入的相同且摘要等于 `content_sha256`；配置 jsonb 含未知字段或缺少字段的行可以读出并补齐默认值；用量表两条条件更新分别命中时的 `quota`；outbox 记录与 `revision`；`ResolveProductConfig` 的 REPEATABLE READ 读取 | `make test-integration` |
| 并发用例 | 并发创建 1000 个产品无重复 `productKey`；同一产品并发发布只产生连续版本号（一方 `CONFLICT` 或顺序成功）；产品数与物模型存储配额边界并发写入不超额；Topic 类配额边界（第 50 个）并发创建不超额；删除与 Topic 类创建交错；同一产品的发布与草稿更新交错（不出现 40P01 死锁）；`ResolveProductConfig` 与 Topic 类变更交错时返回的 `revision` 不会配上旧的 Topic 类 | 同上 |
| 安全用例 | 越权矩阵（G7）；他租户的产品 / 版本 / Topic 类 BOLA；跨产品的子资源名；应用主体重置 / 查看密钥被拒；`Product` 的任何响应都不含密钥；非平台租户写品类被拒；未登记服务调用内部接口被拒；`VerifyProductSignature` 对不存在产品与错误签名返回一致 | — |
| `pkg/productclient` 单测 | 广播按 `productKey` 与产品 ID 两种键失效；广播先于在途回源到达、广播先于首次回源到达时都不回填旧值；回源期间到达更大的广播不误判为回退，一次读取最多回源 3 次，第 3 次仍被超过时返回结果但不写缓存（`TestCacheBroadcastDuringRetry`）；权威 revision 回退（重新回源的结果仍小于 start）后以权威结果为准、计数并恢复可用；回源得到 `PRODUCT_NOT_FOUND` 时删除已缓存条目；订阅确认与重连后条目标记待复核、TTL 内仍可用、后台刷新不超过限速，且已观测 revision 仍然拦住旧值回填；TTL 过期与抖动；负缓存与 `CHANGE_CREATED`（含广播先于 `NOT_FOUND` 回源完成到达时不写负缓存）；singleflight。按失败触发的复核（P2）：受限速约束；复核得到更大的 `revision` 后当前消息按新配置判定；复核得到相同 `revision` 时维持原判定，限速窗口内不重复回源 | `pkg/` ≥ 80% |
| 事件大小 | T3：`tsltest` 的最坏台账转为 `StorageSchema`，装入 `TslPublishedPayload` 与 `DomainEvent` 后 `proto.Marshal`，断言小于 512 KiB（第 10 节） | `make test` |
| 事件样例 | `api/testdata/events/` 的 `iot.product.*` 三种 ce-type（本设计 0046 已提交），`api/events_sample_test.go` 逐个解码（TEST-37） | `make test` |
| 服务级集成场景 | `test/integration/product`（T7）：进程内启动 product + PG / NATS，内部令牌经 gRPC 走通建产品 → 编辑物模型 → 发布 → 内部接口读取 → 广播收到 | 场景验收 |
| e2e | `test/e2e/product_test.go`（T7，经 apigw REST）：建产品、Topic 类、物模型发布（成功、改类型被拒、超预算被拒、收紧项需确认、回溯）、导入导出、复制、重置密钥、BOLA、大物模型草稿更新超过幂等响应上限时同键重试得到 409 后经 `GetThingModelDraft` 确认；清理方式沿用 iam 的「停用租户 + 测试编码前缀」 | `make e2e` |

**P2 解析脚本与错误分类**

| 层 | 内容 | 门禁 |
|---|---|---|
| `protocol/tsl` 单测 | `reserved_service_identifier`：默认模块与自定义模块中的新增服务被拒；台账已有的 `x_reply` 服务可以继续发布与修改；`X_REPLY`、`reply`、`x_reply_v2` 不受约束；现存台账重新 `Plan` 不产生新的错误；`ParseCanonical` 读取含该服务的文档不报错 | `protocol/` ≥ 80% |
| biz 单测 | 第 5.7 节两张规则表逐行用例；检查结果的判断：`implemented_functions` 为空时，状态分别为编译错误、异常、超时都得到 `load_failed` 并带 `detail`；不为空时，任何逐条状态都不影响判断；只实现 `transformPayload` 的脚本可以发布到 `ALINK_JSON` 产品；检查期间草稿被修改返回 `CONFLICT`；检查期间启用 Topic 类脚本后复核被拒；版本数与存储配额；内容相同返回 `UNCHANGED`，最新版本摘要不符时允许重新发布；限流超出时不调用 script-runner、不进入事务；`SCRIPT_TENANT_BUSY`、池不可用、`INVALID_ARGUMENT` 三种错误的映射，且都没有写入；调试运行的审计写入失败不返回结果；`RAW` 产品没有脚本时不能发布产品；Topic 类启用脚本的两个条件与「改为只有订阅权限」被拒；复制产品带草稿、不带版本、脚本开关复位 | biz ≥ 70% |
| service 单测 | `RunDraftScriptRequest.Function`、`ScriptOutput.Status` 与北向 `ScriptFunction`、`Outcome` 的映射逐值断言；七个 RPC 的鉴权矩阵（USER、APP 通过，SERVICE 被拒）与 `ResolveProductScript` 的调用方矩阵（只有 script 通过）；省略掩码时空源码与 `script_enabled = false` 视为未提供；列表不含源码；审计摘要、日志与 span 不含源码 | 变更行 ≥ 80% |
| conf 单测 | `product:productScript:resolve` 授予 script 以外的服务被拒；`script.pools` 为空、`max_attempts` 大于 1 被拒；默认调用方为六个 | `make test` |
| data 集成测试 | 迁移在空库与带 P1 数据的库上都成功，已有产品 `script_version = 0`、Topic 类 `is_script_enabled = false`；两张新表的 RLS 隔离与 COMMENT；`product_app` 不能更新、删除、TRUNCATE 版本行；源码字节原样往返（含 CRLF、多字节字符与 131072 字节的边界）；草稿首次保存的并发（一方成功、一方 `CONFLICT`）；`ResolveProductScript`：旧版本可读、他租户与已删除产品为 `PRODUCT_NOT_FOUND`、版本不存在为 `PRODUCT_SCRIPT_NOT_FOUND`、摘要被改坏时原样返回，该产品的 `access_config` 或 `runtime_config` 被改坏时仍返回源码；路由回滚：`AllocateKey` 成功后同一事务中的后续写入失败，路由表没有该产品的行 | `make test-integration` |
| 错误分类集成测试 | 第 9.5 节「情形」表逐行：直接改坏一行数据，断言内部接口返回 `INTERNAL`、`cause=data_corrupted` 与正确的 `product_id`；panic 与断开数据库时不带 `cause` | 同上 |
| 并发用例 | 同一产品并发发布脚本只产生连续版本号；发布脚本与启用 Topic 类交错后不变式成立（有 Topic 类启用脚本，则最新版本实现了 `transformPayload`）；脚本发布、物模型发布、Topic 类变更与删除产品交错不出现 40P01 死锁 | 同上 |
| 装配集成测试 | 以进程内的模拟 script-runner 服务端走通保存、调试运行、发布、读取内部接口；模拟端返回 `STATUS_EXCEPTION`、`STATUS_TIMEOUT` 且 `implemented_functions` 为空（顶层代码抛出异常、死循环）时发布被拒，没有写入版本；模拟端返回 `UNAVAILABLE` 时 product 仍然就绪，其他接口可用 | 同上 |
| e2e | `test/e2e/product_test.go`：以 AK/SK 建 `DATA_FORMAT_RAW` 产品，未发布脚本时发布产品被拒；保存、调试运行（成功、异常带行列号、编译错误）、发布、回溯后再发布；顶层代码抛出异常的草稿与顶层死循环的草稿发布被拒（`load_failed`）；启用 Topic 类脚本；REST 的掩码规则：不带 `updateMask` 的 `{"description": "x", "scriptEnabled": false}` 只更新描述、脚本保持启用，请求体带 `etag` 的 PATCH 成功，`etag` 过期返回 409，`updateMask=script_enabled` 关闭脚本；脚本与 Topic 类的数据面效果由 processor 与 script 的 e2e 覆盖 | `make e2e` |

## 18. 发布与回滚

- **迁移**：首次发布一次性建全部表与品类树种子（T1，不带模板）；标准模板由 T3 以新迁移追加（第 19 节）；之后只做 expand / contract，兼容 N-1；新增标准品类以新的迁移文件追加种子（平台级表，PG-56）。
- **发布顺序**：`product migrate` → `product serve`；apigw 的后端登记与 iam 的目录版本在 product 就绪之后发布（T6）；其他内部调用方在 product 就绪后接入。新增下游调用方时先在 product 的 `principal_token.keys` 与 `internal.callers` 登记，再上线调用方。device 上线时（device T8，0075，与 product 的 `DeviceCounter` 切换同一提交），先部署 device、再完成 product 的升级（`DeviceCounter` 换为真实客户端），最后开放 device 的建设备接口（runbook 写明；device 的清理规则另有兜底，第 6.5 节）。
- **灰度**：product 无状态，按副本滚动；`tsl.text_ext_threshold` 的修改只影响之后首次发布的属性（已发布属性的列宽上限记在台账中），可随时调整；滚动期间各副本阈值不同时，同一草稿的试算与发布可能对新属性给出不同的存储位置，以发布时的结果为准。
- **格式与字段的两步上线**：TSL 文档的新内容（第 5.5 节）、台账的新字段与新增的配置字段都分两步：先发布能读取它们的版本（全部读取方，含 product 各副本与下游服务），确认没有需要回滚到更早版本的可能后，再打开写入或设置它们的功能开关。回滚只回到「能读取」的版本；需要回滚到更早版本时先关闭开关，且已写入的新内容在旧版本中按宽容解析被忽略（新配置字段在旧副本写回时恢复默认值，runbook 写明）。
- **回滚**：回滚应用版本，不执行 down 迁移。物模型文档按写入时的规范字节存储，读取不依赖当前版本的 `Marshal`；配置回读忽略未知字段；台账高于副本支持的 `format` 时该副本拒绝规划而不是写丢字段。在遵守上述两步上线的前提下，已发布的物模型版本与台账不受应用版本回滚影响。`protocol/tsl` 的规则只能放宽或新增收紧项的识别，不能让已发布的台账变为非法（规则变化须有对照用例：以全部现存台账重新 `Plan` 不产生新的错误）。
- **解析脚本的上线顺序**（P2）：
  1. 执行迁移，滚动升级全部 product 副本。此时没有北向入口，数据库中不会出现已发布的脚本，新旧副本的行为一致。
  2. 部署 script-runner 各池（script 设计第 18 节），product 的 `script.pools` 与 processor、command 使用同一份部署配置。
  3. apigw 登记 `iot.product.v1.ScriptService`，开放北向入口。`TopicClass.script_enabled` 的写入与产品同一版本生效，但要求已有发布的脚本，因此在此之前不可能启用。

  第 1 步必须先于第 3 步全部完成：旧副本的 `ResolveProductConfig` 不返回 `script_version` 与 `script_enabled`，而 `revision` 与新副本相同，下游会把不完整的配置当作最新值缓存到 TTL 结束。旧副本更新 Topic 类也不会改动 `is_script_enabled` 列。第 1 步与第 3 步之间不能把 `DATA_FORMAT_RAW` 产品置为已发布，这段时间本来也没有解码能力。
- **解析脚本的回滚**：第 3 步之前可以直接回滚应用版本。已有脚本发布后，只能回滚到能读取 `script_version` 的版本；需要停用功能时先撤下 apigw 的登记，已发布的脚本继续生效。`_reply` 规则、错误分类没有存储变化，可以直接回滚。
- **Helm**（P-N-8）随 0088 交付[服务模板](../../deploy/helm/starling/README.md)。P1 的全栈验收使用 Compose，另以实际配置加载器验证 Helm 凭据与启动参数。全量依赖与生产演练随 P5 交付。

## 19. 实现任务拆分

### 19.1 P1

本设计（改动记录 0046）之后，实现拆为 2 个前置任务 + 7 个 product 任务。改动记录编号：P-C1 = 0047、P-C2 = 0048、T1 = 0049、T2 = 0050、T3 = 0051、T4 = 0052、T5 = 0053、T6 = 0054、T7 = 0055；如有其他改动先占用编号则整体顺延，任务、依赖与文件归属不变。ADR 下一个可用编号为 0035。

```mermaid
flowchart LR
  D["0046 设计与契约"] --> PC1["P-C1 0047 protocol/tsl 与 protocol/topic"]
  D --> PC2["P-C2 0048 pkg 补强"]
  PC2 --> T1["T1 0049 骨架、全部表结构、共享机制"]
  T1 --> T2["T2 0050 品类、产品与配置"]
  PC1 --> T2
  PC1 --> T3["T3 0051 物模型草稿、版本、发布与事件"]
  T2 --> T3
  PC1 --> T4["T4 0052 Topic 类"]
  T2 --> T4
  T3 --> T5["T5 0053 内部接口、广播与 pkg/productclient"]
  T4 --> T5
  T1 --> T6["T6 0054 apigw 接入与 iam 目录登记"]
  T5 --> T7["T7 0055 部署、可观测与 e2e"]
  T6 --> T7
```

| 任务 | 编号 | 依赖 | 内容 | 文件归属（独占） | 验收 |
|---|---|---|---|---|---|
| P-C1 protocol/tsl 与 protocol/topic | 0047 | 0046 | `protocol/tsl`：第 5.6 节代码块中的全部 API（模型、严格与宽容两种解析、规范输出与 golden 测试、格式演进规则写入包注释、结构校验含作用域 / 保留字段名 / 列名查重 / 最坏编码长度、列名、带 `format` 的台账与 `Plan`、预算与累积上限）与 `protocol/tsl/tsltest`（最坏台账构造）；`protocol/topic`：`ValidateUserClass`、`UserTopicTemplate`；fuzz；`protocol/go.mod` 保持零依赖（L-05 中 product 需要的部分） | `protocol/tsl/**`、`protocol/topic/**`、`protocol/doc.go` | 规则与预算边界用例全部通过；`Parse` / `ParseCanonical` 的差异用例与 golden 测试通过；fuzz 各运行 ≥ 60s 无失败；覆盖率 ≥ 80% |
| P-C2 pkg 补强 | 0048 | 0046 | `pkg/authz`：调用方白名单 Authorizer（USER / APP 委托 `*Authorizer`，SERVICE 按服务名 → 权限码集合；结果回调 `func(caller, method, result string)`，放行与拒绝都回调，未登记调用方归为 `unknown`；构造时接受内部方法全名列表，供服务按「调用方 × 方法」预先初始化拒绝序列；从 iam `server/authorizer.go` 抽取，iam 改用它列为 P-N-7）；`pkg/mq/broadcast`：从 `pkg/iamclient.Broadcast` 抽取通用的 core 广播订阅组件（组件名与指标子系统由构造参数给出，导出 `ErrIgnored` 与 `DomainEvent` 解码函数；`pkg/iamclient.Broadcast` 改为它的薄封装，组件名 `iam-broadcast` 与指标 `iot_iamclient_broadcast_*` 不变）；`pkg/dekstore`：`crypto.DEKStore` 的 PG 实现与 `tenant_data_key` 的 Go 迁移（从 iam `internal/data/dek.go` 抽取，参数化角色名；L-13）；`pkg/httpx`：耗时 histogram 的 `route` 取固定值 `*` 的选项（G-N-6 方案 b，标签维度与帮助文本不变，D19）；`pkg/tdx`：删除 `FromTSL` 与 `TSL*` 常量（映射只在 `protocol/tsl`，TD-17、D21），同步 `types_test.go` | `pkg/authz/caller*.go`、`pkg/mq/broadcast/**`、`pkg/iamclient/broadcast*.go`、`pkg/dekstore/**`、`pkg/httpx/middleware*.go`、`pkg/httpx/metrics_test.go`、`pkg/tdx/types{,_test}.go`、`docs/standards/` 中对应条目 | pkg 覆盖率 ≥ 80%；Authorizer 单测：allowed / denied 都计数、`unknown` 调用方归类、拒绝序列预先初始化；broadcast 单测（含 `ErrIgnored` 计为 ignored）且 iam 的广播单测不改断言；DEKStore 集成测试（RLS、平台策略、哨兵错误）；httpx 指标单测：开启该选项的入口与默认入口共用一个 Registry 时都能注册（与 `TestMetricsDefaultAndCustomBucketsShareRegistry` 同类） |
| T1 骨架、全部表结构、共享机制 | 0049 | P-C2 | 模块与 `go.work`；`cmd/product/main.go`、`conf`（完整）、`server`（`server`、`infra`、`wire`、`authorizer`、`components`、`migrate`、`tracing`，五个 `register_<domain>.go` 桩）；**全部表结构迁移**（第 8.2 节全部表、RLS（含路由表的写入策略）、COMMENT、品类树种子（不带模板，第 8.2 节清单）、GRANT（含路由表的列级 GRANT）、DEK 表）与迁移集成测试；`biz/errors.go` 全部哨兵 + `service/errors_test.go` + 中英文模板；Transactor、outbox、Auditor 与编码注册表 `Codec`（审计前后值与事件载荷各一个实例）；service 公共辅助（fieldmask、filter + fuzz、paging、etag、principal）与 `data/listing.go`（除 principal 外已由 0059 改为公共包，附录 A P-N-6）；iam 客户端与权限广播（L-14）；`wireCtx` 中按租户的物模型限流器（`ratelimit.Local` + `Instrument`，T3 使用）；密钥字段的 `secret` 标签、开发密钥指纹（L-16）与它比对的 `.env.example` product 段、本地示例 `configs/product.yaml`；`register_internal.go` 桩直接注册 `productv1.UnimplementedInternalServiceServer`（内部方法全名取自 `InternalService_ServiceDesc`） | `services/product/{go.mod,cmd,conf}/**`、`server/{server,infra,wire,authorizer,components,migrate,tracing}.go`、`server/register_*.go`（桩）、`server/server_integration_test.go`（`implemented()` 由 T2～T5 追加，见并行约束）、`internal/data/{data,outbox,auditor,dek,listing,metrics}*.go`、`internal/data/migrations/` 中的 `migrations.go` 与 `2026120601*` 版本段、`internal/biz/{errors,ports,events}.go`、`internal/biz/mock/mock_ports.go`、`internal/service/{errors,fieldmask,filter,paging,etag,principal,auditcodec}*.go`、`internal/testutil/**`、`go.work`、`configs/product.yaml`、`deploy/compose/.env.example` 的 product 段 | 迁移在空库成功；注释与 RLS 测试（含路由表写入策略与列级 GRANT）；`Serve` 就绪；全部 RPC 鉴权生效，未实现的 RPC（桩）返回 UNIMPLEMENTED；conf 测试：指纹与 `.env.example` 双向一致，`configs/product.yaml` 加模拟 compose 注入的 secret 在开发环境通过、在生产环境被拒（同 iam 的 `TestDevSecretFingerprintsMatchEnvExample`、`TestComposeConfigAndDevSecretsRejectedInProd`） |
| T2 品类、产品与配置 | 0050 | T1、P-C1 | `CategoryService`（平台租户判定）；`ProductService` 全部方法：productKey 生成与路由表（`ON CONFLICT` 换键）、productSecret 生成与信封加密、配置默认值、跨字段规则与省略掩码的叶子合并、状态机、复制、重置与查看密钥（第 6.6 节）、租户用量与配额、删除（`DeviceCounter` 为 `noDeviceService`，D13）；**创建 / 复制时初始化草稿、台账与 Topic 类**（空草稿、空台账，或复制源产品的草稿与 Topic 类、品类模板的规范 JSON）；`product.changed` / `product.deleted`；审计。T2 创建全部 GORM 模型（表结构已由 T1 迁移确定）；**proto ↔ `tsl.Model` 转换器**（品类模板的读写与 T3 的物模型共用，含往返单测与 fuzz）与 `ThingModelAuditSummary` 的生成 | `internal/{biz,service,data}/{category,product,route,secret,device_counter,usage}*.go`、`internal/data/product_init*.go`、`internal/biz/{category,product}_ports.go`、`internal/biz/mock/mock_{category,product}.go`、`internal/service/convert_{category,product}.go`、`internal/service/convert_thing_model*.go`、`server/register_{category,product}*.go`、`internal/data/models_{category,product,thing_model,topic_class,usage}.go` | 在 T2 内可验证的部分：proto ↔ `tsl.Model` 往返一致（单测与 fuzz）；非平台租户写品类被拒；以品类创建的产品，草稿行与模板规范 JSON 相同（data 层断言，模板由测试经 `CreateCategory` 写入）；复制产品复制了草稿与 Topic 类；库中只有密文，`Product` 响应不含密钥；查看密钥审计失败不返回明文；配置默认值已落库，每条跨字段规则一个用例；已发布产品改接入配置被拒；并发 productKey 唯一；产品数与物模型存储配额边界 |
| T3 物模型草稿、版本、发布与事件 | 0051 | T2、P-C1 | `ThingModelService` 全部方法（使用 T2 的转换器）；草稿 etag；按 D6 的加锁顺序；按租户限流（D14）；发布事务（台账、版本、版本数与存储配额及计费口径、产品 revision、`tsl.published` 与 `product.changed`）；`tsl.Ledger` → `StorageSchema` 转换；回溯、导入（严格解析）、导出（原样返回存储字节并核对摘要）；预算对照测试；事件大小测试（第 10 节）；**标准模板种子迁移**（`2026120603xxxx`，第 8.2 节清单中带模板的品类）与种子模板校验单测 | `internal/{biz,service,data}/thing_model*.go`、`internal/biz/thing_model_ports.go`、`internal/biz/mock/mock_thing_model.go`、`internal/service/convert_storage_schema*.go`、`server/register_thing_model*.go`、`internal/data/budget_golden_test.go`、`internal/data/migrations/2026120603*` | G4 验收；1000 属性发布基准；最坏事件编码 < 512 KiB；发布与草稿更新交错无死锁；种子模板通过 `Parse` + `Validate`、以空台账执行 `Ledger.Plan` 没有错误级问题，且为规范形式 |
| T4 Topic 类 | 0052 | T2、P-C1 | `TopicClassService`；已发布产品只允许新增；`product.changed`；配额 50（创建事务内锁产品行后计数） | `internal/{biz,service,data}/topic_class*.go`、`internal/biz/topic_class_ports.go`、`internal/biz/mock/mock_topic_class.go`、`internal/service/convert_topic_class.go`、`server/register_topic_class*.go` | G5 验收；Topic 类配额边界并发不超额 |
| T5 内部接口、广播与 pkg/productclient | 0053 | T3、T4 | `InternalService` 四个方法（路由表查询、`ProductConfig` 在 REPEATABLE READ 只读事务中组装、按协议拼接待签名串的签名校验）与 service 层结构体及其依赖；`internal.callers` 计数；`pkg/productclient`（客户端、缓存、广播组件，第 6.3 节）及单测 | `internal/service/internal.go`、`internal/{biz,service,data}/internal_*.go`、`server/register_internal*.go`、`pkg/productclient/**` | G6 验收；G2 中「重置后旧签名 `VerifyProductSignature` 返回 `valid=false`」；G3 中「`ProductConfig` 的配置项已填充默认值」；内部接口基准测试的 P99 记入改动记录 |
| T6 apigw 接入与 iam 目录登记 | 0054 | T1 | apigw：后端登记表追加 product 的四个对外服务、`configs/apigw.yaml` 与 `conf.DefaultConfig` 的 `backends.product`（`dns:///product:9000`）、模块内集成测试 `testConfig` 的 product 后端、`backends_test.go`（`TestRouteTableConsistency` 的不可回放集合加入 `ResetProductSecret`、`RevealProductSecret`；`iamRoutes` 改名并去掉「全部 RPC 以 `/iot.iam.v1.` 开头」的断言）；OpenAPI 文档测试 `register_docs_test.go` 的 tags 断言加入 product 的四个服务、`register_docs{_test,_integration_test}.go` 的 operationId 按 RPC 的包名通用解析（不再写死 `/iot.iam.v1.`）；apigw HTTP 耗时 histogram 改用方案 b（`route` 取固定值 `*`），并同步 `apigw.rules.yaml`、`slo/apigw.yaml`、`iot-apigw.json`、规则测试与 runbook 中按 `route` 的耗时查询；iam：第 9.4 节的菜单、模板、`catalog_test.go`、`internal.callers.product` 收紧与 iam 设计 §9.2 / §9.5 / §11 同步 | `services/apigw/server/{backends,http}*.go`、`services/apigw/server/register_docs{_test,_integration_test}.go`、`services/apigw/server/server_integration_test.go`、`services/apigw/conf/conf{,_test}.go`、`configs/apigw.yaml`、apigw 可观测资产中的耗时查询、`services/iam/internal/data/catalog/**`、`services/iam/conf/conf{,_test}.go`、`docs/design/iam.md` 第 9.2、9.5、11 节、`docs/design/apigw.md` 附录 A G-N-6 | apigw 的路由与 OpenAPI 聚合包含 product；apigw 的 `make test-integration` 通过；iam 目录对账测试扫描 `iot.product.v1` 并通过，`TestTemplateCoverage` 通过 |
| T7 部署、可观测与 e2e | 0055 | T5、T6 | compose（`product-migrate`、`product`；apigw `depends_on`；按 T1 的 `configs/product.yaml` 与 `.env.example` product 段注入配置与 secret）、compose secret `product_kek`（注入 `IOT_PRODUCT_KMS__LOCAL__KEYS_FILE`，与 iam 的 `iam_kek` 相同做法）、Makefile（`COMPOSE_SECRET_VARS`、`COMPOSE_KEY_IDS` 的 `productdev1`、`DEMO_IMAGES`、e2e 就绪检查）、`deploy/nats/nats-server.conf` 的 `PRODUCT_PERMISSIONS` 与独立口令（L-21）、`smoke.sh` 的 NATS 越权用例、`prometheus.yaml` 的 product 抓取任务、看板、告警规则 + 规则测试、Sloth 规格、runbook、`test/integration/product`、`test/e2e/product_test.go`、`docs/ops/local-environment.md`、`docs/standards/observability.md` 指标登记 | `deploy/compose/` 的 compose 文件中 product 段（`.env.example` 归 T1）、`deploy/nats/` 的 product 段、`deploy/observability/**/product*`、`deploy/observability/prometheus/prometheus.yaml` 的 product 抓取任务、`deploy/observability/grafana/dashboards/iot-product.json`、Makefile 中 product 段、`test/integration/product/**`、`test/e2e/product_test.go`、`test/go.mod` / `go.sum`、`docs/ops/runbooks/product/**`、`docs/ops/local-environment.md` 的 product 行、`docs/standards/observability.md` 的 product 指标段 | `make up && make e2e` 通过（含 P1 验收「物模型发布、兼容性与行长预算检查」）；告警规则测试通过 |

并行约束：

- `cmd/product/main.go`、`conf`（连同 conf 测试比对的 `configs/product.yaml` 与 `.env.example` 的 product 段）、`server/{server,infra,wire,authorizer,components}.go` 只在 T1 修改；T1 为每个子领域提供 `register_<domain>.go` 桩（返回 UNIMPLEMENTED），T2～T5 只替换自己的文件，因此每个任务合并后二进制里就是真实实现，可各自完成模块内的装配集成验证。唯一的共享文件是 `server/server_integration_test.go`：其中全部 RPC 的鉴权矩阵测试以 `implemented()` 区分桩与真实实现（桩须返回 UNIMPLEMENTED，真实实现须返回业务结果），T2～T5 替换桩时在 `implemented()` 中只追加本任务的服务前缀，不改其他内容。
- **全部表结构迁移归 T1**：后续任务需要补充（如 T3 的标准模板种子）时按版本段新增文件（T1 `20261206010000`～`20261206019999`，T2 `2026120602xxxx`，T3 `2026120603xxxx`，T4 `2026120604xxxx`，T5 `2026120605xxxx`），不修改已合入的迁移。初始并行任务之后按 PG-48 使用 UTC 时间戳，`TestVersionSegment` 逐项登记新增文件名。本次扩展使用 `20261216182603_expand_product_counts.sql`。
- **接口与 mock 按子领域分文件**：T1 的 `biz/ports.go` 只放共享端口；各任务在 `biz/<domain>_ports.go` 定义自己的仓储，mockgen 按文件生成 `mock/mock_<domain>.go`。
- T2 与 T3、T4 的接缝：全部 GORM 模型（`models_{category,product,thing_model,topic_class,usage}.go`）与「创建 / 复制时初始化草稿、台账与 Topic 类」的仓储方法（`data/product_init.go`）由 T2 创建，T3、T4 只负责之后的编辑与发布，使用 T2 的模型（需要时只追加字段或方法，不改已有字段）；`CategoryService` 的模板读写需要 proto ↔ `tsl.Model` 转换，转换器与审计摘要因此归 T2，T3 直接使用；规范 JSON 的生成与品类模板的结构校验用 `protocol/tsl`，因此 T2 依赖 P-C1。
- 标准模板种子归 T3：T1 的品类树种子不带模板，T1 因此不依赖 P-C1；T3 写入模板时以 `protocol/tsl` 校验。
- **覆盖率落点**：`server/`、`cmd/` 的变更行由模块内的装配集成测试覆盖；`test/integration/product` 在 `test` 模块，不计入 `services/product` 的 cover-diff，只用作场景验收。
- 每个任务一份改动记录、一个本地提交，提交前 `make ci`；有 data 改动时先 `make test-integration` 再 `cover-diff`。
- 跨服务配套（不在 product 任务内）：device 交付设备计数内部接口（T2）、消费 `product.deleted` 并维护产品墓碑（T3）、在部署 device 时替换 `DeviceCounter`（T8）（附录 A P-N-1、P-N-2）；processor / command 前置任务交付运行时校验器（P-N-3）；connector 前置任务交付 `topic.MatchFilter`（P-N-4）；data 落实 `data-dom-tsl`、补偿回源与 `prop_ext` 的编码和主键（P-N-5）；command / data 的 `cmd_log` 参数列（P-N-17）；iam 改用 pkg 的两份抽取实现（P-N-7）。

勘误（确认登记见改动记录 0053 §1.1，背景见 0051 §2.2、§2.5）：T3（0051）另修改了两处上表归属 T1 的文件，已经设计负责人确认：`internal/data/data_integration_test.go` 中 `TestSeedCategories` 的断言（T3 的种子迁移为四个二级品类写入标准模板，其期望改为带模板）；`services/product/go.mod` / `go.sum`（预算对照测试引用 `pkg/tdx` 带来的间接依赖，均为工作区已有依赖）。

勘误（确认登记见改动记录 0054 §2.2）：T6（0054）修改了 iam biz 的两组测试夹具 `user_helpers_test.go`、`grant_test.go`，使系统管理员 / 部门管理员的权限覆盖追加了 product 权限的内置模板，并新增用例固定自定义管理角色的升级行为；原有断言不变。已经设计负责人确认。

勘误（确认登记见改动记录 0055 §2.2 第 1 条）：T7（0055）另同步修改了四处上表未列的文件，使其描述 product 接入后的实际状态，不改变服务代码行为，已经设计负责人确认：`configs/iotctl/dev.yaml`（健康检查加 product）、`test/e2e/doc.go`（包注释列出 product 用例）、`docs/ops/iotctl.md`（本地开发命令与 health 示例）、`docs/standards/messaging-nats.md`（已登记授权加 `PRODUCT_PERMISSIONS`）。

### 19.2 P2 解析脚本与错误分类

契约（proto、错误原因、本设计）由改动记录 [0117](../0117-product-p2-revision-design.md) 交付。它合入时须同时包含生成代码、三个新错误原因的 biz 哨兵与英文模板、`PRODUCT_NOT_PUBLISHABLE` 的新消息与 `rule`（第 9.5 节），以及第 9.4 节的 iam 登记，否则 `TestErrorsMatchProto` 与 `TestMenusReconcileWithProto` 失败；完整清单见该记录第 2.4 节。实现拆为四个任务，改动记录编号在开工时取 `make next-change-id`。

```mermaid
flowchart LR
  C["0117 契约与设计"] --> PS1["PS-1 错误分类与 _reply 规则"]
  PS1 --> PS2["PS-2 存储、草稿与内部读取"]
  T28["T2-8 pkg/scriptclient"] --> PS3["PS-3 调试运行、发布与 Topic 类绑定"]
  PS2 --> PS3
  PS1 --> PR4["processor PR-4"]
  PS2 --> S5["script S5 部署与可观测"]
  PS3 --> PS4["PS-4 开放北向、部署与 e2e"]
  S5 --> PS4
  PS4 --> S6["script S6、simulator provision"]
```

| 任务 | 依赖 | 内容 | 文件归属 | 验收 |
|---|---|---|---|---|
| PS-1 错误分类与 `_reply` 规则 | 0117 | 第 9.5 节「情形」表：`getProduct`、`ResolveStorageSchema`、`checkDoc`、`GetLedger`、`productFromModel` 产生的 `INTERNAL` 附加 `cause=data_corrupted` 与 `product_id`；`protocol/tsl` 的 `reserved_service_identifier` 与 biz `PlanError` 的归类；路由回滚集成测试（0099 遗留） | `services/product/internal/biz/{internal_usecase,thing_model,product_tsl}*.go`、`services/product/internal/data/{thing_model,product}*.go`、`services/product/internal/data/route_integration_test.go`、`services/product/server/register_internal_integration_test.go`、`protocol/tsl/{issue,plan}*.go` | 第 17 节 `protocol/tsl` 单测、错误分类集成测试与路由回滚用例通过；现有台账 golden 不变 |
| PS-2 存储、草稿与内部读取 | PS-1 | 第 8.2 节的迁移（两个 SQL 文件：建表与加列、`VALIDATE`；一个 Go 迁移：授权）；脚本草稿的读取、更新、回溯与版本的读取、列表，`ratelimit.script_draft`；`ResolveProductScript`，以专用查询读取产品行（第 6.9 节）；`ProductConfig.script_version`、`ProductConfig.topic_classes` 的 `script_enabled` 与 `Product.script_version` 取自数据库；复制产品时复制脚本草稿并复位 Topic 类的脚本开关；用量；conf 的 `PermResolveProductScript`、默认调用方 `script` 与配置校验；`ScriptService` 在 product 内注册，调试运行与发布返回 `UNIMPLEMENTED` | `services/product/internal/biz/`：新增 `script*.go`（含 `script_ports.go`、`mock/mock_script.go`），修改 `{product,product_usecase,product_ports,topic_class,internal_usecase,internal_ports}.go` 与对应 mock；`services/product/internal/data/`：新增 `script*.go`、`models_script.go`，修改 `{product,models_product,product_init,topic_class,models_topic_class}.go`，`migrations/` 新增两个 SQL 文件并修改 `migrations.go` 与 `migrations_test.go`（`TestVersionSegment` 登记文件名）；`services/product/internal/service/`：新增 `script*.go`、`convert_script*.go`，修改 `{convert_product,convert_topic_class,internal}.go`；`services/product/server/`：新增 `register_script*.go`，修改 `{wire,register_internal}.go` 与 `server_integration_test.go`；`services/product/conf/**` | 第 17 节 data 集成测试一行（路由回滚除外）、conf 单测的调用方部分、service 单测中草稿与版本的部分；`server_integration_test.go` 的鉴权矩阵覆盖 `ScriptService` 的七个方法与 `ResolveProductScript`（只有 script 通过） |
| PS-3 调试运行、发布与 Topic 类绑定 | PS-2、T2-8 | `ScriptRunner` 端口与 `pkg/scriptclient` 适配、错误映射；`RunScriptDraft`、`PublishScriptDraft`；`TopicClass.script_enabled` 的写入与校验；`PublishProduct` 的脚本要求；`ratelimit.script_publish`、`quota.script_versions_per_product`、`script.*` 配置；`iot_product_script_publishes_total` 与 `iot_scriptclient_*` 注册 | `services/product/internal/biz/{script,topic_class,product_usecase,errors}*.go` 与 `mock/mock_script.go`；`services/product/internal/service/{script,convert_script,topic_class,convert_topic_class}*.go`；`services/product/internal/data/{script,topic_class,metrics}*.go`（含新增的 `script_runner.go`）；`services/product/server/{infra,wire,register_script,register_product,register_topic_class}*.go` 与 `server_integration_test.go`；`services/product/conf/**`、`configs/product.yaml`；`services/product/go.{mod,sum}`、`docs/security/go-licenses.tsv`（引入 `pkg/scriptclient` 后 product 的入口） | 第 17 节 biz、service、conf、并发与装配集成测试各行全部通过；G9、G10 中不依赖 script-runner 部署的部分 |
| PS-4 开放北向、部署与 e2e | PS-3、script S5 | apigw 的 `product` 后端登记 `iot.product.v1.ScriptService` 与 OpenAPI 标签断言；compose 与 Helm 向 product 注入 `script.pools`（product 不 `depends_on` script-runner，避免循环）、NetworkPolicy 允许 product 访问各池；第 15 节的看板面板、告警与规则测试、runbook；`docs/standards/observability.md` 登记；本机环境文档；e2e | `services/apigw/server/{backends.go,register_docs_test.go}`、`deploy/compose/` 与 `deploy/helm/starling/` 的 product 部分、`deploy/observability/**/product*`、`deploy/observability/grafana/dashboards/iot-product.json`、`docs/ops/runbooks/product/**`、`docs/ops/local-environment.md`、`docs/standards/observability.md`、`test/e2e/product_test.go` | 第 17 节 e2e 一行；`make lint-helm`、`promtool test rules` 通过；G9、G10 全部满足 |

- 四个任务依次进行：相邻任务都修改 `internal_usecase.go`、`data/product.go`、`wire.go` 或 `conf`，不并行。PS-1 在 processor PR-4 之前合入，PS-2 在 script S5 之前合入。表中的文件含各自的 `_test.go`。
- **调用方公钥不由 product 的任务登记**。`authn.NewVerifierKeys` 要求每个已登记的 kid 都有公钥，只登记而不注入时 product 拒绝启动，因此由调用方在自己的任务中一次完成以下各项：connector 的 C4、processor 的 PR-1、command 的 C1、script 的 S5。

  | 位置 | 修改 |
  |---|---|
  | `Makefile` | `COMPOSE_KEY_IDS` 含该 kid |
  | `configs/product.yaml` | `principal_token.keys.<kid>`：服务名，`principal_types: [service]` |
  | `deploy/compose/docker-compose.yaml` 的 product | 环境变量 `IOT_PRODUCT_PRINCIPAL_TOKEN__KEYS__<KID>__PUBLIC_KEY_FILE` 与 secret `principal_<kid>_pub` |
  | `services/product/conf/conf_test.go` | `composeEnviron` 的公钥清单与 `TestComposeConfigAndDevSecretsRejectedInProd` 的数量断言 |
  | `docs/ops/local-environment.md` | product 凭据表的「内部令牌公钥」一行 |
  | `deploy/helm/starling/templates/_helpers.tpl` | `$issuers` 中 `product` 的列表；需要 `keyIDs.<服务>`，随该服务的 Helm 任务提交 |

- 其他服务的配套不在本节任务内：`pkg/productclient` 的脚本读取与错误分类（T2-6）、`pkg/scriptclient.DraftResult` 携带已定义的入口（T2-8）、script-runner 填写 `implemented_functions`（S2、S4）与核对摘要（S4）、processor 与 command 使用 `script_version`、simulator 的 `provision`（device-sdk 设计第 9.3 节）。

## 20. 开放问题

| 编号 | 问题 | 结论 / 建议 | 状态 | 负责人 |
|---|---|---|---|---|
| Q1 | 平台级路由表由租户接口写入，与 PG-27「只允许平台级接口写入」冲突 | 按 ADR-0034 为路由表增加受控例外（列集合固定、只在业务事务内写入、断言租户）；PG-27 已加说明 | 已决定：采用 ADR-0034（2026-12-19 接受） | 仓库所有者 |
| Q2 | MQ-19 新增第三项受控例外 `dom.product.product.changed` | 按 ADR-0033 采纳；只用于失效进程内缓存，TTL 与重连后的复核兜底 | 已决定（ADR-0033 已接受） | 仓库所有者 |
| Q3 | 「存储档位」归属 | 租户级（iam、TD-10），product 不设字段；总体设计 §6 已改 | 待评审 | product 设计者 |
| Q4 | 物模型文档上限 512 KiB、发布台账上限 2 MiB，都超过 PG-17 推荐的单值 64KB | 接受：文档的 text 列与台账的 jsonb 列都经 TOAST 压缩，文档只在编辑、发布与回源时读取（下游按版本缓存），台账只在发布与试算时读取；常见文档与台账 < 64KB；两者的上限都由规则强制（文档由解析器，台账由 `ledger_size_exceeded`）；登记为对 PG-17「推荐」项的偏差 | 待评审 | product 设计者 |
| Q5 | 对外写方法允许 APP 主体（与 iam「写方法只允许 USER」不同） | 建议采纳：产品与物模型是集成场景的常见自动化对象；密钥操作与平台品类只允许 USER | 待评审 | 仓库所有者 |
| Q6 | 产品是否受部门数据范围约束 | 不受（D15）；设备受约束 | 待评审 | product 设计者 |
| Q7 | 演示产品种子（L-26） | 建议 `make seed` 在 iam 种子之后经 apigw REST 以演示管理员创建（不新增 product 运维子命令：product 无法从租户编码解析租户 ID） | 已由 T7（0055）的 `deploy/compose/seed-product.sh` 落实 | T7 实现者 |
| Q8 | `PropertyReport` 是否新增 `thing_model_version` | 新增（兼容，字段 3）：processor 填写校验所用的物模型版本，data-writer 据此判断 schema 缓存是否旧于上报所用的版本 | 已决定（[P2 数据面共享契约](data-plane.md) D11） | processor 设计者 |
| Q9 | `prop_ext` 的列宽、编码与主键 | 建议 `prop_id VARCHAR(64)`（完整标识符 ≤ 64 字节，D7）、`value VARCHAR(16384)`。编码由 D10 与 TD-17 确定：text 取值存原始 UTF-8（≤ 10240 字节），struct / array 存规范化后的紧凑 JSON（最坏长度 ≤ 16 KiB 由定义期保证）；读写方按 `StorageSchema.ext_properties` 中每个属性的 `encoding` 编解码，不依赖物模型类型（已废弃的属性同样在其中）。主键：`prop_ext` 按 TD-24 为 `(ts, mid)`，同一报文中写入 `prop_ext` 的多个属性 ts 与 mid 都相同，后写的会覆盖先写的；主键第二列必须能区分属性，例如取「报文 mid + prop_id」派生的 32 位十六进制紧凑 ID（重投时派生结果相同，幂等不变），作为 data 设计的验收项（P-N-5）。`event.params` ≤ 16000 字节同样由定义期保证 | 待 P2 data 设计 | data 设计者 |
| Q10 | TDengine 3.x 的实际容量上限（行长、VARCHAR、列数是否含标签） | 平台常量取保守值（48KB 行、40KB 预算、4096 列含标签）；P2 data 的 spike 实测，若官方上限更宽也不放宽平台预算 | 待 P2 | data 设计者 |
| Q11 | 调试运行是否返回脚本抛出的消息与 `console` 输出（script 设计 Q1） | 不返回。错误类型名、行列号与完整返回值足以定位问题：语法错误与异常有位置，中间值可以让入口函数返回（输出上限 256 KiB）。返回任意文字需要在 script-runner 增加收集、截断与转义，并让设备数据多一条进入响应与浏览器的路径。`RunDraftScriptResponse` 不设消息与输出字段；以后有实际需要时再兼容新增 | 已决定（D24） | product 设计者 |
| Q12 | 解析脚本的存储是否单设租户配额 | 计入 `tsl_bytes_per_tenant`，配置键与错误中的 `quota` 取值不变，含义扩为「物模型与解析脚本存储」。代价是脚本写满配额会使物模型不能发布，反之亦然；默认 1 GiB 约为 8000 个最大尺寸的脚本版本，正常使用不会互相影响 | 已决定（D23） | product 设计者 |
| Q13 | 已发布产品是否允许开关 Topic 类的解析脚本 | 允许。它不改变设备的 Topic 权限，设备改用二进制报文、或停用有缺陷的转换时，不应要求先撤销发布产品。风险是误操作立即影响该 Topic 的消费方，以审计与独立的权限码控制 | 已决定（D26） | product 设计者 |
| Q14 | 台账中已有的以 `_reply` 结尾的服务如何处理 | 保留。新规则只约束新增的服务，已发布的物模型可以继续发布；这类服务的下行调用会被设备端当作应答而得不到执行，需要用户改用新标识符。上线 PS-1 前以只读查询确认各环境台账中是否存在这类服务，存在时通知租户 | 待 PS-1 核对 | PS-1 实现者 |

## 21. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-12-06 | — | 待评审 | 初稿（改动记录 0046） |
| 2026-12-06 | 第 1 轮：需求、API 契约、数据、事件、安全、可实施性六个视角评审 | 需修改后再评审 | 共 51 条发现（无 blocker，18 个 major，33 个 minor），合并重复项后逐条处理，处理结果见改动记录 0046 第 2.2 节。主要修改：模块标识符与默认模块要素共享顶层作用域，列名查重并 fuzz 断言不同路径不重名；struct 字段保留 `value` / `time`；定义期按最坏编码长度检查 `prop_ext`、事件与服务参数上限；累积 `prop_ext` 属性与台账大小进入发布预算，事件大小有界，累积列为空时不建表；运行时校验器只约定职责与要求；`Product` 去掉密钥字段，明文只在重置与查看的专用响应中（审计提交后才返回）；省略掩码按叶子合并；租户用量表按条件 UPDATE 计数并新增租户物模型存储配额；路由表 `ON CONFLICT` 换键、写入策略 RLS 与列级 GRANT；`productclient` 记录已观测 revision、重连标记待复核并限速刷新、TTL 抖动；删除竞态改由 device 的产品墓碑串行化，清理只删窗口内设备；签名校验改为结构化字段并由 product 拼接；任务归属、种子清单、角色模板与 apigw 文件清单补齐 |
| 2026-12-06 | 第 2 轮：需求、API 契约、数据、事件、安全、可实施性六个视角评审 | 需修改后再评审 | 共 37 条发现（无 blocker，8 个 major，29 个 minor），全部修正，处理结果见改动记录 0046 第 2.2 节。主要修改：TSL 解析分为严格的 `Parse` 与宽容的 `ParseCanonical`，定义 `starling.tsl/v1` 的格式演进规则与两步上线；文档以规范字节原样存入 text 列，配置回读忽略未知字段并补默认值，台账带 `format`；删除已发布要素改为收紧项 `element_removed`；`productclient` 在权威 revision 回退时以权威结果为准、重连不清除已观测 revision、负缓存不与创建广播竞态；物模型计算类操作与发布按租户限流，事件存储 schema 与每产品固定开销计入租户物模型存储配额；`ExtProperty` 携带编码；查看密钥先解密后审计；统一加锁顺序（用量行最后）；`ResolveProductConfig` 用 REPEATABLE READ 并只读主库；device 写产品墓碑前向 product 核实；服务参数上限降为 16000 字节；转换器移到 T2、`.env.example` 与 `configs/product.yaml` 移到 T1、`internal.go` 移到 T5；`pkg/httpx` 改为 `route` 取固定值；apigw 文档测试纳入 T6 |
| 2026-12-24 | — | 待评审 | P2 部分（改动记录 [0117](../0117-product-p2-revision-design.md)）：解析脚本的存储、发布、调试运行与内部读取，Topic 类绑定脚本，服务标识符保留后缀，单个产品数据损坏的错误分类；决策 D23～D28，问题 Q11～Q14，任务 PS-1～PS-4 |
| 2026-12-24 | P2 部分第 1 轮评审 | 需修改后再评审 | 共 7 条发现，全部修正，处理结果见改动记录 [0117](../0117-product-p2-revision-design.md) 第 2.2 节 |

## 附录 A 遗留事项（本设计新增，P-N-xx）

| 编号 | 事项 | 落地 |
|---|---|---|
| P-N-1 | device 交付「产品设备数」内部接口（建议 `iot.device.v1.InternalService.CountProductDevices`，调用方白名单 product），并在部署 device 的同一提交中把 product 的 `DeviceCounter` 从 `noDeviceService` 替换为该客户端、在 product `conf` 增加 `device` 客户端配置与受众 `iot-internal` 的服务令牌源（同一组 `service_token.keys`，出站前清除上游主体令牌，D13）；device 的 `principal_token.keys` 登记 product 的公钥、`internal.callers` 登记 product；验收：删除仍有设备的产品返回 `PRODUCT_HAS_DEVICES`，device 不可达返回 `UNAVAILABLE`，用户主体发起的 `DeleteProduct` 到达 device 时主体是 SERVICE(product) | 接口：device T2（0064）；product 的 `DeviceCounter` 切换：device T8（0075，已完成，含身份、非零计数与不可达验收）；契约 `iot.device.v1.InternalService.CountProductDevices` 已在 0057 冻结（[device 设计](device.md) 第 6.5 节、第 18、19 节） |
| P-N-2 | device 消费 `dom.product.product.deleted`（durable `device-dom-product`），按第 6.5 节双重核实、冻结并清理窗口。产品仍存在或键仍在用时转 DLQ 并告警。建设备事务以 `FOR SHARE` 读取状态行并拒绝已有墓碑的产品，独立于 `pkg/productclient` 配置缓存。验收：并发「建设备 / 处理删除事件」后没有挂在已删除产品下的设备；早于窗口的设备不被删除；对仍存在的产品伪造的删除事件不产生墓碑。首次立碑迟到时另验边界保留、告警、核准后删除与归零复查，仍有竞态设备时不能宣告验收通过 | device T3（0065），[device 设计](device.md) 第 6.5 节 |
| P-N-3 | `protocol/tsl` 运行时校验器：按第 5.6 节的职责与要求确定 API 并实现（逐数据点、6101～6108、struct 与参数对象按第 5.3 节判定、规范化取值满足最坏长度）与 fuzz；processor 侧的包装识别、6100、6109、`dropped` 格式；`prop_ext` 单值 ≤ 16 KiB、事件参数 ≤ 16000 字节的运行时防御校验（L-51） | 校验器与 fuzz 已由 [0115](../0115-protocol-tsl-validator.md) 交付（T2-14）；processor 侧的部分随 processor 实现（P2） |
| P-N-4 | `protocol/topic.MatchFilter` 与 ACL fuzz（TEST-33） | 已由 [0113](../0113-protocol-topic-acl.md) 交付（T2-12）。使用方设计见 [connector 设计](connector.md) 第 6.7.2 节（0101）；该记录提出的服务标识符限制见 D28 |
| P-N-5 | data：durable `data-dom-tsl` 按 `StorageSchema` 幂等建表加列，`columns` 为空时不建表、首次非空时再建（验收项）；schema 管理器只把 `StorageColumn` 转为 `tdx.Column`，不自行映射（TD-17）；writer 各副本按 ADR-0033 约定 7 在进程内缓存存储 schema（最新已发布版本变大、出现未知属性时限速回源；补偿路径不读缓存，强制回源 `ResolveStorageSchema`，按超级表 singleflight）；DDL 审计记录 `first_version`（TD-31）；`prop_ext.value` 按 `ExtProperty.encoding` 编解码，`prop_ext` 主键能区分同一报文中的多个属性（Q9，验收项）；Q10 | data（P2） |
| P-N-6 | 抽取 service / data 的列表、过滤、字段掩码、etag、分页辅助为公共包（product 与 iam 各有一份）：device 设计开工前评估；结论为抽取时，作为独立的 pkg 任务在 device T1 之前实施，iam、product 改用后删除各自的实现 | 结论：抽取（[device 设计](device.md) D20）；已由前置任务 P-D2（0059）完成：`pkg/listing`、`pkg/db` 列表辅助、`pkg/pagination.Pager`、`pkg/aip`，iam、product 已改用并删除各自的实现 |
| P-N-7 | iam 改用 `pkg/authz` 的调用方白名单 Authorizer 与 `pkg/dekstore`（删除 iam 内的两份实现），避免 iam 与 pkg 长期并存两份实现 | [0058](../0058-iam-use-pkg-authz-dekstore.md) 已完成，见 [device 设计](device.md) D21 |
| P-N-8 | product 的 Helm 工作负载 | 0088 已补齐[服务模板](../../deploy/helm/starling/README.md)和渲染校验。全量依赖与生产演练随 P5 交付。 |
| P-N-9 | 评估 Alink 原格式物模型的导入（字段映射与不支持项清单） | P6（云云对接适配前） |
| P-N-10 | 解析脚本（存储、版本、调试运行）与 Topic 类绑定脚本；`DATA_FORMAT_RAW` 发布产品时要求已有脚本 | P2（与 script-runner 同批）。设计与契约已完成（[0117](../0117-product-p2-revision-design.md)）：数据模型与规则见第 5.7、8.2 节，流程见第 6.7～6.9 节，北向接口为 `ScriptService`（第 9.1 节），决策见 D23～D27；实现任务 PS-2～PS-4 见第 19.2 节，内部契约与 [P2 数据面共享契约](data-plane.md) §8.4 一致。控制台的要求：脚本编辑页说明运行环境与限制（[script 设计](script.md) §5.2～§5.4）；调试运行的 `duration` 平均超过 10 ms 时提示，突发流量或积压恢复时该产品的报文可能延后处理，持续过载时部分得到 6801；`DATA_FORMAT_RAW` 产品的版本没有实现 `protocolToRawData` 时，发布后提示下行无法编码 |
| P-N-11 | 删除产品后的清理，设计见[清理与注销](p4-purge.md)第 7.2 节：未删除设备数归零后，data 删除四个档位库中的 `prop_{pid}`、`rprop_{pid}` 与登记（TD-60），product 清理物模型与脚本的草稿和版本、台账与 Topic 类，并只退还一次 `tsl_bytes`（物模型版本的 `charged_bytes`、物模型草稿与脚本源码的字节、每产品 4 KiB）；删除权限只授予 `product_purge`，`product_app` 的权限不变；24 小时后仍有 device 保留的设备（第 6.5 节）时挂起并告警，归零后自动继续 | P4，设计待评审 |
| P-N-12 | 动态注册与 JITP 运行链路；协议 §2.6 的注册限速（每产品 10 次/秒、每来源 IP 5 次/分钟，6602）在调用 `VerifyProductSignature` 之前执行（验收项）；注册量突增与重复注册告警；产品设备数配额 | P4，见[设备凭据](p4-credentials.md)，配额数值见[配额与计量](p4-quota.md)第 5.4 节；device 侧：动态注册见 [device 设计](device.md) 附录 A D-N-10，JITP 建设备见 D-N-20，产品设备数配额见 D-N-11 |
| P-N-13 | LwM2M 映射、网络组件（TCP 拆包 / 插件）、云云对接适配 | P6 |
| P-N-14 | KEK 轮换后的 `product dek rewrap` 运维子命令（L-25），另有 `dek status` 与更换数据密钥后的 `dek reencrypt` | P4，见 [P4 IAM 设计](p4-iam.md)第 5.12 节 |
| P-N-15 | 边缘节点类型的点位映射（edge）、视频节点类型的联动（video）所需的产品配置 | P8 / P9 |
| P-N-16 | 按套餐区分的产品数、物模型与解析脚本存储配额（替换部署级的 `quota.*` 默认值） | P4，见[配额与计量](p4-quota.md)，任务 QT-4 |
| P-N-17 | command / data：`cmd_log` 的服务输入参数与输出参数各存一列 `VARCHAR(16000)`（定义期保证各自的最坏编码长度 ≤ 16000 字节，第 5.3 节），整行在 48KB 以内，状态推进重写整行（TD-25） | command、data（P2） |
| P-N-18 | P2 前置项：connector、processor、command、data 接入 `pkg/productclient`（产品配置缓存、`dom.product.product.changed` 广播订阅与按失败触发的复核），按 ADR-0033「确认方式」的 P2 接入项验收：发布物模型、新增 Topic 类、修改运行配置后各副本在秒级按新配置处理；某个副本漏收广播时，新属性与新 Topic 类在一次按失败触发的复核后生效 | 各服务（P2）；客户端增强见 [P2 数据面共享契约](data-plane.md) §16.6（T2-6） |
