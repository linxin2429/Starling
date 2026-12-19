---
status: 已接受
date: 2026-12-19
decision-makers: 仓库所有者 + 架构组
---

# ADR-0033 下游以 product 的内部只读接口为权威来源并在进程内缓存，`dom.product.product.changed` 以 core 订阅广播失效各副本缓存，物模型发布事件携带累积存储 schema

## 背景与问题

product 保存产品配置、Topic 类与已发布物模型，下游按设备消息逐条使用它们：connector 在认证与 ACL 时按 `productKey` 读认证方式、节点类型、Topic 类；processor 按 `productKey` 读校验模式、迟到阈值与已发布物模型并预编译校验器；command 读物模型与下发策略；device 读节点类型与动态注册开关；data 的 schema 管理器按物模型建表加列（TD-27），writer 写入时按存储 schema 决定属性写入的列与编码，遇到 schema 不一致时补执行 DDL（TD-28）。LAY-43 禁止在热路径上同步跨服务调用，因此下游必须本地缓存；但调查发现：

1. 只有 `dom.product.tsl.published` 已登记（messaging-nats.md 第 4 节），产品配置、Topic 类、删除与密钥重置没有事件，缓存无法及时失效。
2. 缓存在 connector、processor 的每个副本进程内，而 durable consumer 只把每条消息投递给一个副本；按 MQ-19，对 JetStream subject 建立不带队列组的 core 订阅只限 ADR 批准的受控例外，目前只有 `dom.iam.permission.changed` 与 `dom.iam.app.changed` 两项（ADR-0026）。
3. 物模型发布事件的载荷未定义。data 要执行的是「全部已发布版本的累积列」的 DDL（列只增不删，VARCHAR 只加宽，TD-30），只靠事件里的单个版本无法在乱序、重复或 DOMAIN 过期（7 天）后得到正确结果；writer 的补偿路径也必须能回查。
4. `iot.event.v1.PropertyValue` 的 `int_value` 同时对应 INT 与 BIGINT，text 的宽度、属性存在主表还是 `prop_ext` 都无法从值推断，data 不能从上报数据反推 schema。

问题：下游怎样取得产品配置、已发布物模型与存储 schema，怎样在配置变化后及时失效各副本的缓存，物模型发布事件携带什么内容？

## 决策驱动因素

- 热路径不同步调用 product（LAY-43）；product 不可用时已缓存的产品照常工作。
- 配置变化（停用认证方式、删除产品、重置密钥、发布物模型）在秒级生效，不依赖较长 TTL。
- 缓存失效信号丢失、乱序、重复都不导致错误结果；有 TTL 兜底。
- data 的 DDL 与事件顺序无关、幂等，DOMAIN 过期后重新部署仍正确。
- 单条消息大小受 MQ-24 约束（硬上限 1MB，推荐 64KB）。
- 密钥不进入事件与缓存（MQ-25）。

## 备选方案

- 读取与失效：
  - A：内部只读接口为权威来源 + 进程内缓存 + 新增一个产品级缓存失效广播 `dom.product.product.changed`（MQ-19 第三项受控例外）+ TTL 兜底
  - B：内部只读接口 + 只靠 TTL（例如 60 秒）失效
  - C：每个下游服务用 durable 消费产品事件维护本地读模型（PG 或 Valkey），副本从共享读模型读取
  - D：product 把配置写入下游共享的 Valkey 键，下游直接读取
- 物模型发布事件的载荷：
  - E：事件携带累积存储 schema（列名、类型、宽度、首次版本、是否废弃，以及写入 `prop_ext` 的属性），不携带物模型全文；物模型全文与存储 schema 都可经内部接口回查
  - F：事件只携带版本号与摘要，data 收到后经内部接口拉取存储 schema
  - G：事件携带完整物模型文档，由 data 自行计算列

## 决策结果

选择：读取与失效采用「A」，物模型发布事件采用「E」。内部接口是唯一权威来源，缓存只是它的副本；广播只承担「尽快失效」，正确性由按 revision 比较与 TTL 保证。事件携带累积 schema，data 的 DDL 无需回源、与顺序无关。

落地约定：

1. **权威来源**：product 的 `iot.product.v1.InternalService`：`ResolveProductConfig`（按 `productKey` 或租户 + 产品 ID）、`ResolveThingModel`（规范化 TSL JSON 文档）、`ResolveStorageSchema`（累积存储 schema）、`VerifyProductSignature`（动态注册签名，密钥不出 product）。调用方以自身服务身份调用；product 按 `internal.callers`（服务名 → 权限码）逐方法放行。内部接口只读主库（不经只读副本）。按 `productKey` 查询时，先经平台级路由表 `product_key_route` 定位租户（ADR-0034），再在该租户的事务内读取；`ResolveProductConfig` 在 REPEATABLE READ 只读事务中读取产品与 Topic 类，返回的 `revision` 与内容属于同一快照。`ResolveThingModel` 原样返回发布时存储的规范字节，调用方用 `protocol/tsl` 的宽容解析读取，文档格式按 product 设计第 5.5 节的演进规则变化。
2. **缓存**：`pkg/productclient` 在进程内按 `productKey`（以及租户 + 产品 ID）缓存 `ProductConfig`，记录产品 `revision`；同一键的并发回源用 singleflight 合并；对不存在的 `productKey` 做负缓存（不超过 30 秒）。缓存 TTL 默认 5 分钟（与 `pkg/authz` 的角色缓存相同）并加 ± 10% 抖动，作为广播丢失时的兜底。已发布物模型的规范文档按（租户, 产品, 版本）缓存，版本不可变，只按容量淘汰；processor、command 按同一键缓存由文档编译的校验器，不在每条消息上重复解析与编译。
   - **已观测 revision 与回源判定**：调用方另按键记录**已观测到的最大 `revision`** 及最近的变化类别（有界 LRU，广播只提升、不降低），缓存条目的 `revision` 小于它即失效。每次回源前记下该键当时的已观测值（start）；回源结果小于当前已观测值时不写入缓存并重新回源，防止广播先于在途回源到达时旧值被回填。内部接口只读主库，回源开始前已观测到的 revision 必然已经提交，因此只有重新回源的结果仍小于 start，才判定为权威库 revision 回退（主库切换或 PITR）或广播被伪造、误发：以权威结果为准，把该键的已观测值重置为结果的 `revision` 并写入缓存，计数告警，不返回不可用。结果不小于 start、只是被回源期间到达的新广播超过时，属于连续写入下的正常竞态，继续重新回源；一次读取最多回源 3 次（首次加 2 次重新回源），第 3 次仍被超过时把结果返回给调用方但不写缓存，下一次读取再回源。
   - **产品不存在**：回源得到「产品不存在」时，先删除该键已缓存的配置；若该键已观测到的最近变化不是删除（创建广播先于这次回源完成到达），不写负缓存，否则写入负缓存。
   - **按失败触发的复核**：广播可能在没有重连与 slow consumer 信号的情况下丢失（core 订阅至多一次投递，例如集群路由短暂中断），这时只有放宽方向的配置变化会让合法消息被拒。因此调用方在下列两种情况下对该产品发起一次复核：processor 遇到物模型中不存在的标识符（6101、6105、6107；宽松模式下被丢弃的未知属性同样触发）；connector 的自定义 Topic ACL 未命中（不匹配系统 Topic，也不匹配缓存中的任何 Topic 类）。取值与参数错误（6102、6103、6106、6108 等）与配置是否过期无关，不触发复核。复核按每副本每个 `productKey` 限速（每 10 秒最多 1 次），绕过缓存强制回源这一个键，沿用 singleflight 与已观测 revision 的判定规则，不清除其他条目与已观测值；回源得到的 `revision` 或 `thing_model_version` 变大时，用新配置（及新版本的校验器）重新判定当前消息，否则维持原判定。复核次数与「复核后配置确有更新」的次数分别计数，后者用于发现广播的静默丢失。这一同步回源与「缓存未命中时同步回源一次」性质相同：经限速与 singleflight 合并，回源量按产品数有界，不随消息量增长，因此符合 LAY-43；限速同时防止设备用不存在的标识符或 Topic 放大回源量。复核由 `pkg/productclient` 提供（P2 随 connector、processor 的前置任务交付）。
3. **失效广播**：product 对任何改变下游可见配置的写操作（更新配置、发布 / 撤销发布、发布物模型、Topic 类变化、重置 `productSecret`、创建、删除）递增产品 `revision`，在同一事务内经 outbox 发布 `dom.product.product.changed`（`DomainEvent` + `ProductChangedPayload`：`product_key`、`revision`、`change`、`thing_model_version`；信封的 `tenant_id` 为产品所属租户，`aggregate_id` 为产品 ID，`aggregate_version` = `revision`）。使用产品缓存的服务副本对该 subject 建立不带队列组的 core 订阅：用信封的 `tenant_id`、`aggregate_id` 与载荷的 `product_key`，把 `productKey` 与（租户, 产品 ID）两种键的已观测 `revision` 都提升到事件值并丢弃更小的条目；变化类别不是删除时清除该键的负缓存。订阅经服务器确认时、NATS 重连与 slow consumer 时，订阅端把全部条目标记为待复核：TTL 内继续使用，后台按每副本限速回源刷新，不整体清空（全部副本同时清空会在同一时刻按活跃产品回源），也不清除已观测 `revision`（这一点与 iam 广播在重连时 `Purge` 的做法不同）；回源开始之后发生过这类标记时，结果写入缓存并标记为待复核。订阅组件由 `pkg/productclient` 基于 `pkg/mq/broadcast` 提供。这是 MQ-19 的第三项受控例外，只用于失效进程内缓存。删除产品时 product 另在同一事务内发布 durable 事件 `dom.product.product.deleted`，供 device 写产品墓碑（product 设计 D13、§6.5）与 P4 删除 saga 使用；它不属于本 ADR 的缓存失效广播。`CHANGE_DELETED` 只用于失效缓存，带副作用的删除处理不挂在 core 广播上。
4. **发布方唯一**：`dom.product.>` 只授予 product 的 NATS 用户发布；data-api 的 DLQ 重放授权显式拒绝 `dom.product.product.changed`（core 广播没有 durable 消费者，不会进入 DLQ）。
5. **物模型发布事件**：`dom.product.tsl.published` 的载荷 `TslPublishedPayload` 携带 `product_key`、`version`、`content_sha256`、`publish_time` 与 `StorageSchema`（全部已发布版本的属性列并集：列名、类型、VARCHAR 宽度取历史最大值、首次出现的版本、是否废弃；写入 `prop_ext` 的属性标识符及其取值编码；累积行长）。不携带物模型全文（描述、服务定义与 data 无关，体积不可控）。`aggregate_version` = 物模型版本号。data（durable `data-dom-tsl`）按 schema 幂等执行 `CREATE STABLE IF NOT EXISTS` / `ADD COLUMN` / `MODIFY COLUMN`；本地已应用更大版本时可跳过。`columns` 为空（只有事件与服务，或属性全部写入 `prop_ext`）时不建表：TDengine 超级表至少需要一个数据列，data 在累积列首次非空时再建表。
6. **大小**：存储 schema 每列约 80 字节，累积列（含已废弃）最多 4092 个，约 330KB；写入 `prop_ext` 的属性（含已废弃）由 product 的发布预算限定为累积不超过 1000 个，每个不超过 70 字节（标识符加编码标记），约 70KB；合计约 400KB，小于 MQ-24 的 1MB 硬上限；常见产品只有几 KB。台账只增不减（删除即废弃），因此这两项都按累积量限定，而不是按单个模型的上限估算。超过推荐的 64KB 只发生在接近上限的产品上，属于已知取舍。事件总量另由 product 的发布频率上限与「事件存储 schema 字节计入租户物模型存储配额」限定（product 设计 D14），单个租户不能靠反复发布放大事件量。
7. **存储 schema 的缓存与回查**：data-writer 在写入路径上依据存储 schema 决定属性写主表列还是 `prop_ext`、列类型（如 INT 与 BIGINT）以及 `prop_ext` 取值的编码，这些都不能从上报值推断；而 `data-dom-tsl` 是 durable，`tsl.published` 只投递给一个副本。因此 writer 各副本在进程内按（租户, 产品）缓存最近取得的 `StorageSchema`，以其 `version` 标识（同一版本的内容不可变，不设 TTL，只按容量淘汰），经 `ResolveStorageSchema` 回源，同一产品的并发回源用 singleflight 合并。下列情况回源刷新：
   - 产品的最新已发布版本（`ProductConfig.thing_model_version`，经 `pkg/productclient` 缓存，由 `product.changed` 失效、TTL 兜底）大于缓存 schema 的 `version`；
   - 上报的属性在缓存 schema 中既没有对应列、也不在 `ext_properties` 中：按每副本每产品限速（每 10 秒最多 1 次），防止设备用不存在的标识符放大回源量；
   - 写入返回 `ErrSchemaMismatch`（TD-28）：补偿路径不读缓存，强制回源，按 schema 补执行 DDL 并更新缓存，同一超级表的并发补偿用 singleflight 合并。

   回源只在缓存未命中或上述条件下发生，回源量按产品数有界，符合 LAY-43。DOMAIN 过期后的重新部署、租户换档位库后的建表同样按需回查，不需要全量列表接口。上报是否携带物模型版本（`PropertyReport.thing_model_version`，product 设计 Q8）由 P2 的 processor 设计决定。
8. **列名可推导**：属性到列名的映射由 `protocol/tsl.ColumnName` 确定（`c_{prop}`、`c_{prop}__{field}`、`c_{mod}__{prop}`、`c_{mod}__{prop}__{field}`，小写）。物模型定义期的规则保证不同路径的列名互不相同：标识符不含 `__`，使列名段数确定；模块标识符与默认模块的属性、事件、服务标识符共享一个不区分大小写的作用域，使两段式的「struct 属性 + 字段」与「模块 + 属性」不重合；发布台账另对累积列查重。因此事件与接口中的存储 schema 不重复携带来源标识符，映射只在 `protocol/tsl` 实现一份，data 不自行映射（TD-17）。

### 影响

**正面**

- 热路径只读本地缓存；product 故障时已缓存的产品照常工作，新产品与过期条目回源失败时按调用方的错误语义处理。
- 配置变化在广播到达后立即生效，广播丢失由 revision 比较与 5 分钟 TTL 兜底；NATS 重连时条目转为待复核并限速刷新，回源量有界。没有重连信号的静默丢失中，放宽方向的变化（新属性、新 Topic 类）由按失败触发的复核及时生效。
- 连续写入同一产品时，回源期间到达的新广播不会被误判为权威 revision 回退。
- data 的 DDL 只依赖事件本身，与顺序、重复、过期无关；writer 各副本经进程内 schema 缓存写入，补偿有权威来源。
- productSecret 不离开 product，动态注册签名由 product 校验。

**负面**

- MQ-19 的受控例外增加到三项，产品配置的变化会触达所有使用缓存的服务副本（变更频率低，代价可忽略）。缓解：例外只用于失效缓存，订阅端行为由 `pkg/productclient` 统一实现。
- 没有重连与 slow consumer 信号的静默丢失中，收紧方向的变化（停用认证方式、撤销发布、删除 Topic 类）在漏收的副本上最长一个 TTL 内仍按旧配置处理。缓解：TTL 5 分钟 ± 10% 兜底；「复核后配置确有更新」的计数用于发现静默丢失。
- 接近列数上限的产品，物模型发布事件超过 64KB 推荐值。缓解：累积量有发布预算，事件在硬上限内；data 也可以只取版本号后回查。
- 台账只增不减，反复「删除再新增」的产品最终会触及累积预算而无法发布。缓解：上限远高于正常演进所需，触及时新建产品。
- 下游首次使用某产品、按失败触发复核、writer 的 schema 版本落后时，同步回源一次。缓解：singleflight 合并；复核与未知属性触发的回源按键限速；回源只在缓存未命中或上述条件下发生。
- 同一产品被连续修改时，一次读取最多回源 3 次，且最后的结果不写缓存。缓解：只影响正在被连续写入的产品，下一次读取再回源。

### 确认方式

- product：发布物模型、修改配置、增删 Topic 类、重置密钥、删除产品都在同一事务内写出 `product.changed`（集成测试断言 outbox 记录与 `revision`）；`tsl.published` 的存储 schema 与 `ResolveStorageSchema` 相同。
- `pkg/productclient`：广播按两种键失效、广播先于在途回源或首次回源到达时不回填旧值、回源期间到达更大的广播不误判为回退且最多回源 3 次（`TestCacheBroadcastDuringRetry`）、权威 revision 回退后以权威结果为准并恢复可用、回源得到产品不存在时删除已缓存条目、订阅确认与重连后标记待复核与限速刷新且不清除已观测 revision、TTL 过期与抖动、负缓存（含与创建广播的竞态）与 singleflight 的单测。
- `pkg/productclient` 按失败触发的复核（P2）：复核受限速约束；复核得到更大的 `revision` 后当前消息按新配置判定；复核得到相同 `revision` 时维持原判定，限速窗口内不重复回源。
- product 设计第 19 节 T3（0051）：用 `protocol/tsl/tsltest` 的最坏台账（最多列、最多 `prop_ext` 属性、最长名称）生成 `StorageSchema`，装入 `TslPublishedPayload` 与 `DomainEvent` 后按 proto 编码，断言小于 512 KiB（`protocol` 不能依赖 `api`，只能在 product 中测量真实的消息大小）。
- `protocol/tsl`：两条不同路径的列名不相等（fuzz）。
- data（P2）：乱序与重复投递 `tsl.published` 后超级表结构一致的集成测试；`columns` 为空时不建表、首次非空时建表；writer 的 schema 缓存在最新已发布版本变大、出现未知属性（受限速约束）与 `ErrSchemaMismatch`（不读缓存）时回源的单测。
- P2 接入（connector、processor、command、data）：发布物模型、新增 Topic 类、修改运行配置后，各副本在秒级按新配置处理；某个副本漏收广播时，新属性与新 Topic 类在一次按失败触发的复核后生效。
- 规范：messaging-nats.md 第 4 节 subject 表、MQ-19 例外清单、第 9 节消费者表、第 13 节授权同步登记。

### 复审条件

- 产品配置的变更频率或下游副本数增长到广播造成可观测的负载。
- 出现需要按产品订阅变化的非缓存类消费者（应改用 durable）。

## 各方案优缺点

### A：内部接口 + 进程内缓存 + 失效广播 + TTL

- 优点：生效快；正确性不依赖广播；每个服务只需一个通用客户端。
- 缺点：增加一项 MQ-19 例外。

### B：内部接口 + 只靠 TTL

- 优点：不新增广播。
- 缺点：停用认证方式、删除产品、重置密钥、发布物模型后最长 TTL 内仍按旧配置处理；物模型发布后严格模式下的新属性会被拒绝一个 TTL 周期；缩短 TTL 又会放大回源量。

### C：每个服务用 durable 维护本地读模型

- 优点：不需要 core 订阅例外。
- 缺点：connector、processor 本身无状态，需要为此引入共享存储与对账；DOMAIN 只保留 7 天，仍需全量对账接口；实现分散在每个下游。

### D：product 写入下游共享 Valkey

- 优点：下游读取最快。
- 缺点：违反 LAY-41（每类 key 只有一个写入方、不访问其他服务的 key），Valkey 丢失时无权威来源可重建。

### E：事件携带累积存储 schema

- 优点：DDL 无需回源，乱序、重复、过期都安全；与 `pkg/tdx.EnsureSuperTable` 的输入直接对应。
- 缺点：最坏情况超过 64KB 推荐值。

### F：事件只带版本号

- 优点：事件很小。
- 缺点：每次发布都要回源一次；product 不可用时 DDL 延后。

### G：事件携带完整物模型

- 优点：信息最全。
- 缺点：体积不可控（最大 512 KiB 的文档），data 需要重复实现列计算，与 product 的计算可能不一致。

## 相关链接

- 设计文档：[product 设计](../design/product.md) §4 D7～D9、D11、D12、D21，§5.4、§6.3、§6.4、§9.2、§10；[总体设计](../architecture/platform-design.md) §5.3、§5.4、§5.5
- 规范：[NATS 消息规范](../standards/messaging-nats.md) MQ-19、MQ-24、MQ-25、第 13 节；[TDengine 规范](../standards/database-tdengine.md) TD-16、TD-27～TD-30；[分层规范](../standards/layering.md) LAY-41、LAY-43
- 相关 ADR：ADR-0026（core 订阅广播的受控例外）、ADR-0027（服务身份调用）、ADR-0034（`ResolveProductConfig` 按 `productKey` 查找时依赖的平台级路由表）、ADR-0035（沿用本 ADR 缓存与广播协议的设备认证上下文分发）
- 改动记录：[0046 P1 product 设计与契约](../0046-product-design-and-contracts.md)、[0053 product 内部接口与 productclient](../0053-product-internal-service-productclient.md)、[0099 P2 前置 ADR 评审与接受](../0099-p2-adr-acceptance.md)
