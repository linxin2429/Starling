# 0099 P2 前置 ADR 评审与接受

| 项目 | 内容 |
|---|---|
| 编号 | 0099 |
| 日期 | 2026-12-19 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [P1 交接 §3.4](0093-p1-completion-handoff.md#34-评审事项与下一阶段)、[ADR-0019](adr/0019-tdengine-stmt2-verification.md)、[ADR-0020](adr/0020-mochi-jetstream-puback-verification.md)、[ADR-0033](adr/0033-product-config-distribution-and-cache-invalidation.md)、[ADR-0034](adr/0034-global-business-key-routing-table.md)、[ADR-0035](adr/0035-device-auth-context-distribution-and-revocation.md) |

## 一、计划

### 1.1 背景与目标

P2 核心数据链路直接依赖 TDengine 写入、MQTT 提交点与会话接管、产品配置缓存、业务键路由和设备认证上下文五项决策，对应的 ADR 仍为「提议」。P1 交接要求在 P2 接入前核定 MQTT 依赖维护方案和认证缓存边界。本次对照已提交代码、规范和 P2 验收目标评审这五份 ADR，修订后改为「已接受」，作为 P2 设计与实现的依据。

### 1.2 范围

- 做：评审并修订 ADR-0019、0020、0033、0034、0035 的正文后接受；同步修订与之冲突或已过时的规范、总体设计、协议规范和服务设计文档；更新 ADR 索引，登记 ADR-0020 对 ADR-0007 约定 3 的部分取代。
- 不做：其他提议中的 ADR；代码、proto 字段与部署配置（proto 注释按 ADR 同步修订）；P2 服务设计（T1）。

### 1.3 方案要点

1. 每份 ADR 从「与已实现代码一致」「与规范和其他文档一致」「支撑 P2 验收」三个视角独立评审，阻断级与应修级发现逐条反驳核实，只采纳核实成立的发现。
2. 能直接修订正文解决的问题在提议状态下修订；需要所有者取舍的问题按推荐方案决定，写入对应 ADR 的约定与确认方式：

| ADR | 问题 | 决定 |
|---|---|---|
| 0019 | TDengine 整体不可用时，按 NAK 退避与 MaxDeliver 几分钟内转入 DLQ | 写入消费者熔断后暂停拉取，消息留在 EVENTS 缓冲，按可容忍的宕机时长确定容量并设积压告警；MaxDeliver 只处理毒消息 |
| 0019 | WAL fsync 周期未规定 | 保留默认周期，已确认数据的持久性由三副本跨故障域保证，掉电窗口写为残余风险 |
| 0019 | dnode 故障时实测单批停顿 | 如实记录停顿与上界，不放宽「三副本无感」口径，P5 定位停顿来源 |
| 0020 | mochi fork 维护方案 | 维持 fork，按月人工比对上游并分诊，安全修复按 SEC-91 时限处理，补丁向上游提交，报文解码器必须有 fuzz 测试 |
| 0020 | 会话注册表不可用或数据丢失 | 上线时 Valkey 不可用即拒绝；对账遇到条目缺失时在同一 Lua 脚本内核对 epoch 计数器后补登记，仅在被更新会话取代时断开，断开按节点限速 |
| 0020 | epoch 依赖 Valkey INCR，数据丢失后回退 | 以 Lua 生成「计数加一」与时间下限中的较大值，部分取代 ADR-0007 约定 3 |
| 0035 | durable 进入 DLQ 且广播丢失时在线会话没有吊销时限 | 支撑在线会话的认证缓存条目到期时主动回源，发现禁用、凭证变化或设备变化时断开 |
| 0035 | 依赖提议中的 ADR-0033、0034 | 本轮一并评审 ADR-0034，按 0034、0033、0035 的顺序接受 |

ADR 正文修订完成后再整体复核一轮，确认修订没有引入新的矛盾。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无代码改动；connector、processor、data、device、product 的设计约束随 ADR 生效 |
| API / proto | 仅在 ADR 要求时修订已有 proto 注释，不改字段 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无字段变化；MQ-19、MQ-54 等规范条款按 ADR 修订 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

ADR 接受后正文不再修改，后续变化只能由新 ADR 取代。修订有误时在提交前订正；已提交后以新 ADR 处理。

### 1.6 验证方式

逐条核对采纳的发现均已体现在正文中，被反驳的发现未被采纳；复核修订后的全部差异；执行 `make docs-lint` 与 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0099-p2-adr-acceptance.md` | 本记录 |
| 修改 | `docs/adr/0019-tdengine-stmt2-verification.md` | 修订后接受：写入并发与吞吐依据、整批拒绝时按消息二分拆批、`WAL_FSYNC_PERIOD` 与掉电持久性、TDengine 整体不可用时熔断并暂停拉取（约定 11）、dnode 下线时的单批停顿、确认方式 |
| 修改 | `docs/adr/0020-mochi-jetstream-puback-verification.md` | 修订后接受：mochi fork 维护方案、会话注册表不可用与数据丢失时的处理、epoch 取「计数加一」与时间下限中的较大值（部分取代 ADR-0007 约定 3）、三副本复测 |
| 修改 | `docs/adr/0033-product-config-distribution-and-cache-invalidation.md` | 修订后接受：权威 revision 回退的判定、按失败触发的复核、data-writer 按版本缓存存储 schema（约定 7）、确认方式与相关 ADR |
| 修改 | `docs/adr/0034-global-business-key-routing-table.md` | 修订后接受：路由表的写入策略与应用账号授权、适用范围、集成测试项 |
| 修改 | `docs/adr/0035-device-auth-context-distribution-and-revocation.md` | 修订后接受：按 `(device_id, revision)` 判断新旧、在线会话按 TTL 主动复核、吊销水位与纠偏、`connector-dom-device` 的 MaxDeliver 与 DLQ、认证缓存边界与审计方式 |
| 修改 | `docs/adr/README.md` | 五份 ADR 改为「已接受」，登记 ADR-0020 部分取代 ADR-0007，更新下一个可用编号 |
| 修改 | `docs/standards/database-tdengine.md` | TD-08、TD-17、TD-28、TD-35～TD-37、TD-54 与授权补偿表按 ADR-0019、ADR-0033 修订 |
| 修改 | `docs/standards/messaging-nats.md` | MQ-19 受控例外、第 9 节消费者表（`data-writer-tdengine`、`connector-dom-device`、`pkg/deviceclient` 订阅）、MQ-54、MQ-55、第 13 节授权表 |
| 修改 | `docs/standards/database-postgresql.md` | PG-27 的路由表例外引用已接受的 ADR-0034 |
| 修改 | `docs/standards/dependency-management.md` | DEP-50 写明 fork 与工作区的关系：不加入 `go.work`、各引用模块带同一条 `replace`、archcheck 校验与 `make test-third-party` 随 mochi fork 实现 |
| 修改 | `AGENTS.md` | 目录树登记 `third_party/`，§3.1 说明 fork 不是工作区模块 |
| 修改 | `docs/standards/security.md` | SEC-25 增加验签所需的服务间解析接口说明；按全平台唯一路由键缓存的例外 |
| 修改 | `docs/architecture/platform-design.md` | §5.5 TDengine 写入、账号与 Valkey 键；会话 epoch、注册表不可用与对账；下行回执取值；NetworkPolicy 与依赖组件；混沌测试手段 |
| 修改 | `docs/design/product.md` | D11、D12、§6.3 回源时序与回退判定、按失败触发的复核、`ResolveStorageSchema` 缓存与容量估算、P-N-5、Q1、Q2 与 ADR 状态 |
| 修改 | `docs/design/device.md` | D3、D8、认证上下文缓存与吊销、在线会话主动复核、状态丢失、容量与风险、D-N-1、D-N-7、Q1 与 ADR 状态 |
| 修改 | `docs/design/iam.md` | data-api 重放权限被滥用时对 `access_revoked` 的影响 |
| 修改 | `docs/protocol/device-protocol-v1.md` | `deviceSecret` 的分发范围、epoch 生成、注册表不可用时拒绝上线、下行回执与契约缺口 |
| 修改 | `docs/ops/local-environment.md` | connector 在部署 `connector-dom-device` 前切换独立口令；节点控制只授予 connector |
| 修改 | `docs/ops/tdengine-accounts.md` | data-api 只能访问专用 taosAdapter（TD-54） |
| 修改 | `api/proto/iot/product/v1/internal_service.proto`、`api/proto/iot/product/v1/events.proto` | 注释按 ADR-0033 约定 2、3、7 修订，字段不变 |
| 修改 | `api/proto/iot/device/v1/internal_service.proto`、`api/proto/iot/device/v1/events.proto` | 注释按 ADR-0035 约定 4、6 修订，字段不变 |
| 修改 | `api/gen/go/iot/product/v1/internal_service_grpc.pb.go`、`api/gen/go/iot/product/v1/events.pb.go`、`api/gen/go/iot/device/v1/internal_service_grpc.pb.go`、`api/gen/go/iot/device/v1/events.pb.go`、`api/gen/openapi/iot/product/v1/internal_service.swagger.json` | 随 proto 重新生成（只有注释变化） |

### 2.2 与计划的偏差

- 计划的同步范围是规范、总体设计、协议规范和服务设计文档。ADR-0033、ADR-0035 修订后，4 个 proto 文件的注释与新约定不一致，一并修订注释并重新生成代码，字段不变。
- ADR-0019 的 NetworkPolicy 约束与 ADR-0035 的 connector 授权涉及 ops 文档，同步修订了 `docs/ops/local-environment.md` 与 `docs/ops/tdengine-accounts.md`。
- ADR-0020 确定 mochi fork 不加入 `go.work`，与 AGENTS.md §3.1「每个组件都是工作区模块」的表述需要区分，同步修订了 AGENTS.md 与 DEP-50。
- ADR-0035 以 ADR-0034 为前提，本轮补评审了 ADR-0034：5 条应修发现核实成立（路由表 UPDATE 策略与已提交迁移一致、墓碑不可撤销、device 与 pki 不采用路由表），1 条被推翻。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make docs-lint` | markdownlint 0 个问题；309 个 Mermaid 图（165 个文件）渲染通过；改动记录与 ADR 的命名、编号检查通过 |
| `make ci` | 通过（退出码 0）：golangci-lint 各模块 0 个问题，`lint-tidy` 无差异；`-race` 单测全部通过；覆盖率门禁达标（pkg 96.54%、protocol 98.89%、各服务 biz 93.27%～98.99%）；相对 `main` 没有可统计的变更语句，跳过变更行覆盖率门禁；gitleaks 未发现泄漏 |

### 2.4 遗留问题与后续事项

以下事项不影响接受 ADR，由对应的 P2 设计或任务负责：

- data：P2 data 设计决定 `data-dom-tsl` 的 MaxDeliver（TDengine 整体不可用时不能让物模型发布事件按退避进入 DLQ），并登记到 `messaging-nats.md` 第 9 节（ADR-0033 评审）。
- data：P2 data 设计确定 DDL 的执行方：`data-dom-tsl` 由 leader 消费还是全部副本消费、依靠幂等 DDL 保证正确，writer 补偿时在本副本经 schema 管理器执行 DDL 还是转交 leader；再按选定方案统一 TD-27 与总体设计 §5.5 中「data 的 leader 执行」的措辞（ADR-0033 约定 5、7）。
- data：P2 data-writer 实现整批拒绝的拆分时，把 `pkg/tdx/write.go` 中 `WriteBatch` 注释的「调用方可二分定位」改为引用 TD-36（ADR-0019 约定 5）。
- data：P2 data-writer 接入 schema 缓存时，同步修正 `pkg/productclient/client.go` 中 `ResolveStorageSchema` 的注释（现为「data-writer 的补偿路径，不缓存」），改为与 ADR-0033 约定 7 一致：writer 按版本缓存，只有补偿路径强制回源。
- 平台：评估全链路的掉电持久性模型，统一说明 NATS 提交点（MQ-07 的三副本与默认 `sync_interval` 的 fsync 窗口）与 TDengine（`WAL_FSYNC_PERIOD`）的已确认数据在多数副本同时掉电时的丢失窗口，写入设计文档或新 ADR（ADR-0019 约定 7 评审）。
- connector：P2 connector-mqtt 的压测计划补充规模证据：连接规模、内存、会话对账耗时与跨节点接管时延（ADR-0020 评审）。
- connector：P2 connector 设计在 `observability.md` 登记 `iot_connector_revocation_watermark_regressions_total` 等吊销水位指标，以及 `connector-dom-device` 进入 DLQ 的 critical 告警（ADR-0035 约定 4）。
- product：调整 `pkg/productclient` 的默认容量：`DefaultMaxEntries`（20000，两种键合计）与 `DefaultMaxThingModels`（2000）低于 2 万产品的设计基线（product 设计第 12 节），规模上去后热路径会频繁回源（ADR-0033 评审）。
- processor：P2 processor 与 command 设计确定编译后校验器的缓存组件与容量上限；`pkg/productclient` 只缓存物模型文档，ADR-0033 约定 2 要求的「按同一键缓存由文档编译的校验器」目前没有组件负责。
- product：在 product 设计附录 A 增加 P2 前置项：connector、processor、command、data 接入 `pkg/productclient`（装配广播组件，在 `internal.callers` 与 NATS 授权中登记调用方），验收对应 ADR-0033 确认方式中的「P2 接入」一项。
- connector：建立 `third_party/mochi-mqtt` fork 时，在 archcheck 中校验 require 了 mochi 的模块（`services/connector`、`apps/allinone`、`test`）都带指向 fork 的同一条 `replace`，新增 `make test-third-party`（`-race`，含 fuzz 种子语料）并纳入 `make ci` 与 CI 的 test 作业，再登记到 AGENTS.md §4（ADR-0020 落地约定 6、DEP-50）。
- connector：`test/spike/mqtt/session.go` 的对账在条目缺失时直接断开，P2 connector 按 ADR-0020 落地约定 4 的对账规则实现并补注册表故障用例，同时订正原型注释。
- connector：ADR-0035 确认方式把 HTTP / CoAP 令牌的吊销验收列在 P2 connector 下，令牌由 P6 的 connector-http、connector-coap 签发，验收随 P6 执行。
- iam：按 SEC-25 为 `ResolveAccessKey` 补读取突增告警与值班手册（iam 设计附录 A N-17）。
- product：`pkg/productclient/cache.go` 包注释与 `cache_test.go` 中 `TestCacheMarkStaleAndRefresh` 的注释只写「重连或 slow consumer」，P2 接入时补上「订阅经服务器确认」（ADR-0033 约定 3）。
- product：在 `services/product/internal/data/route_integration_test.go` 增加用例：同一事务内 AllocateKey 成功后让后续写入返回错误，断言 `product_key_route` 中没有该产品 ID 的行，覆盖 ADR-0034 确认方式中的「业务事务回滚时路由行一并回滚」（现有用例中三次插入都冲突，路由行从未写入）。
