# 0057 P1 device 设计与契约

| 项目 | 内容 |
|---|---|
| 编号 | 0057 |
| 日期 | 2026-12-07 |
| 阶段 | P1 |
| 状态 | 已完成（设计与契约已按第 1、2 轮评审与第 3 轮定向复核修订，proto 与事件契约冻结；ADR-0035、ADR-0036 保持「提议」，设计第 20 节 Q1、Q2、Q4 待所有者决定，Q3、Q5、Q6、Q9、Q11、Q12 待评审） |
| 关联 | [device 设计](design/device.md)；总体设计 §2、§5.1、§5.5、§5.6、§6「device」、§10 P1；[设备协议](protocol/device-protocol-v1.md) §2.1、§2.4、§2.6、§2.8、§2.10、§4.5、§7.3、§11.4、§11.7、§14.5；[product 设计](design/product.md) §6.3、§6.5、附录 A P-N-1、P-N-2、P-N-6、P-N-7、P-N-11、P-N-12；[iam 设计](design/iam.md) §8.4、§9.2、§9.5、附录 A N-13；[apigw 设计](design/apigw.md) §8.2、D10；ADR-0013、ADR-0014、ADR-0026、ADR-0027、ADR-0028、ADR-0033、ADR-0034；新增 ADR-0035、ADR-0036；遗留 L-05、L-13、L-14、L-16、L-21、L-26、L-33（[0021](0021-p0-completion-handoff.md)） |

## 一、计划

### 1.1 背景与目标

总体设计 §10 要求每个阶段先冻结 proto、事件 schema 与共享库，并完成设计文档。P1 的 iam、apigw、product 已经交付（0024～0056），剩下 device 核心与 pki 基础。device 是 P1 验收「导入任务」「数据权限、BOLA」与 e2e 主线「建设备」的承载方，也是 P2 connector、processor、data、command 的上游（认证上下文、设备状态、设备集合）。调查发现以下问题需要设计裁决：

- 范围：总体设计 §6 列出的 device 职责（拓扑、影子、远程配置、文件、调试注入、动态注册、认证上下文等）哪些属于 P1「device 核心」，哪些只冻结契约，哪些后移。
- 产品协作：product 设计附录 A 给 device 的承诺（P-N-1 设备计数接口并替换 `DeviceCounter`、P-N-2 `device-dom-product` 与产品墓碑、`pkg/productclient` 接入）的具体表结构与流程。
- `deviceSecret` 的返回方式：协议 §2.1 与 SEC-25 要求「只在创建或重置时返回一次明文」，总体设计 §6 与 SEC-25 又允许「查看密钥（单独权限码 + 审计）」；返回明文的方法在 apigw 不可回放。
- 状态建模与落库：禁用（管理状态）与在线 / 离线（连接状态）混在一列；离线防抖的归属在协议（processor + scheduler）与 PG-62、MQ 消费者表（device）之间矛盾；高频状态写入与 etag、表膨胀的关系。
- connector 的认证上下文缓存如何在禁用、重置密钥、删除时立即失效，踢线由谁执行（MQ-19 的广播需要 ADR）；`(productKey, deviceName)` 在租户未知时如何定位租户（ADR-0034 点名了这个键）。
- 检索 DSL（API-61）没有文法、字段、语义与 SQL 编译方式，`protocol/dsl` 不存在。
- 导入导出需要的对象存储客户端（ADR-0013 的 `pkg/oss`）与长任务框架都不存在；iam 已约定由 device 先建立并复用。
- 遗留：P-N-6（列表、过滤、掩码、etag、分页辅助的抽取）要求在 device 设计前给出结论；P-N-7（iam 改用 `pkg/authz` 白名单与 `pkg/dekstore`）要求在 device 设计开工前完成，至今未完成。

目标：

1. 完成 `docs/design/device.md`（章节与深度对齐 product 设计），对总体设计 §6 device 的每一项职责标注「P1 实现 / P1 冻结契约 / 后续阶段」，推迟项进入附录 A 并写明落地阶段与验收。
2. 冻结 device 的 proto 契约（`api/proto/iot/device/v1/`）：对外服务、内部服务、错误原因、领域事件载荷与审计摘要，执行 `make proto` 生成代码与文档。
3. 给出 `protocol/dsl` 的完整文法、语义、上限与包 API，以及 DSL 到 SQL 的编译方式与安全约束。
4. 以 ADR 记录跨服务决策（设备认证上下文的分发、缓存失效广播与踢线；长任务与导入导出框架），更新 ADR 索引。
5. 给出 P-N-6 的评估结论与 P-N-7 的安排，以及前置任务 + T1～Tn 的任务拆分（改动记录编号从 0058 起）。

### 1.2 范围

- **做**：
  - 新建 `docs/design/device.md`；
  - 新建 ADR-0035（设备认证上下文的分发、缓存失效广播与踢线）、ADR-0036（长任务与导入导出框架），状态「提议」，并更新 `docs/adr/README.md`；
  - 新建 `api/proto/iot/device/v1/*.proto`（按设计第 9、10 节），`make proto` 生成 Go 代码、OpenAPI 与 `docs/api/error-codes.md`；
  - 新建平台通用的任务步骤消息 `api/proto/iot/event/v1/task.proto`（`TaskStep`，ADR-0036）；
  - 登记事件契约与样例（TEST-37）：device 产出的 5 种 ce-type（`iot.device.device.{changed,access_revoked,deleted}.v1`、`iot.device.{import,export}.step_scheduled.v1`）与 device 消费的 `iot.device.status.changed.v1`（新增 `DeviceEvent` 样例构造函数），写入 `api/testdata/events/` 并在 `api/events_sample_test.go` 登记，使后续实现任务都不需要修改 api 模块；
  - 同步修订与设计结论不一致的文档（设计附录 B 的清单）：设备协议 §2.1（`deviceSecret` 的查看）、§2.6（指标不按 `dn` 区分）、§14.6（不再列 `deviceinfo` 的单一归属）；总体设计 §5.1、§5.5（device 的存储与 S3 用途）；`messaging-nats.md` 的 subject、ce-type、消费者、MQ-19 第四项受控例外与 NATS 授权表；`database-postgresql.md` PG-62 的防抖措辞与设备表示例；`api-design.md` 设备示例中的 `device_name` 正则与状态枚举。
- **不做**：
  - 任何业务 Go 代码（`services/device`、`protocol/dsl`、`pkg/oss`、`pkg/lro` 与 P-N-6、P-N-7 均在后续任务 0058～0069）；
  - product 的 `DeviceCounter` 替换（随 device T2，设计第 19 节）；
  - apigw 后端登记与 iam 目录（T7）、部署配置与可观测资产（T8）。

### 1.3 方案要点

- **范围**：P1 交付设备注册（单个、批量）、凭证（`deviceSecret` 生成、信封加密、查看、重置）、启停、软删除、标签 / 昵称 / 位置、静态与动态分组、检索 DSL、异步导入导出（P1 验收「导入任务」）、状态落库、认证上下文与设备集合内部接口，以及 product 承诺的 P-N-1、P-N-2；拓扑、影子、远程配置、文件、动态注册、删除 saga 的回执与配额体系后移到 P4，在线调试注入后移到 P2。
- **身份与凭证**：`deviceId` 为 UUIDv7；`deviceName` 按协议 §2.1 校验、产品内唯一、删除后可复用（凭证与证书绑定到 `deviceId`）；不建 device 路由表，按 `productKey` 经 product 的路由（`pkg/productclient`）定位租户。`deviceSecret` 只在创建、批量创建与重置的响应中返回明文；之后经「查看密钥」（只允许用户主体、审计提交后返回）获取；导入任务不交付明文。
- **状态**：管理状态（启用标志）、激活时间与连接状态（独立的窄表 `device_connectivity`，按 epoch 合并）分开存储，对外合成 5 态；device 不做离线防抖（协议 §11.4）。
- **产品协作**：建设备事务对本库的产品状态行 `FOR SHARE`；`device-dom-product` 先向 product 核实，再以 `FOR UPDATE` 写墓碑并只删除竞态窗口内创建的设备。
- **认证上下文**：connector 经内部接口取得明文密钥与状态并在进程内缓存；`dom.device.device.changed` 以 core 广播失效各副本缓存（MQ-19 第四项受控例外），`dom.device.device.access_revoked` 由 connector 的 durable 消费者执行踢线（ADR-0035）。
- **检索 DSL**：`protocol/dsl` 实现 AIP-160 子集的解析与规范输出（零依赖、fuzz），字段白名单由 device 给出，data 层只以参数化片段编译 SQL；同一 DSL 用于列表、动态分组、导出与 Job 目标。
- **导入导出**：`pkg/oss`（落实 ADR-0013）+ `pkg/lro`（服务库任务表 + TASKS 流分步续跑，ADR-0036）；导入先解析入暂存表，再按 500 行一步建设备，失败明细写 `iot-exports`。
- **遗留**：P-N-6 结论为抽取（作为前置任务在 device T1 之前实施）；P-N-7 作为第一个前置任务。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无业务代码改动 |
| API / proto | 新增包 `iot.device.v1`（4 个对外服务共 27 个 RPC、`InternalService` 3 个 RPC、错误原因、事件载荷、审计摘要），全部为新增文件，`buf breaking` 兼容 |
| 数据库 / 迁移 | 无（表结构在设计中冻结，由 T1 迁移落地） |
| 事件契约 | 新增 `dom.device.device.changed`（core 广播，ADR-0035）、`dom.device.device.access_revoked`；细化已登记的 `dom.device.device.deleted` 载荷；登记 `device-status`、`device-dom-product`、`device-task-import`、`device-task-export` 的消费方式与幂等手段，以及 device 的 NATS 授权 |
| 配置 / 部署 | 无（T1 与 T8） |

### 1.5 风险与回滚

| 风险 | 缓解 |
|---|---|
| 规范先于实现修订（MQ-19 第四项例外依赖「提议」状态的 ADR-0035） | 修订处注明 ADR 编号与状态；所有者否决时由设计收尾记录回退文字，备选方案在 ADR 中已列出 |
| 认证上下文把明文 `deviceSecret` 交给 connector，扩大了密钥的驻留范围 | ADR-0035 写明理由与对策（调用方白名单只给 connector、响应字段 `SENSITIVITY_SECRET`、缓存 TTL 与广播失效）；所有者否决时改为「device 校验签名」方案，契约变更在 P2 connector 落地前完成 |
| 长任务框架与对象存储客户端是新的共享库，设计与 iam、data 的复用需求可能不一致 | 框架只提供状态机、分步续跑、取消与清理，业务步骤由服务实现；iam 用户导入（P4）与 data 导出（P2）落地时以兼容新增扩展 |
| 前置任务较多（P-N-7、P-N-6、protocol、pkg），拖慢 device 实现 | 第 19 节给出并行关系：两个 iam 相关任务串行，protocol 与 pkg 任务与之并行 |

回滚：本次只有文档、proto 与生成代码，撤销即可；撤销后重新执行 `make proto`。

### 1.6 验证方式

- `make proto` 二次执行无差异；`make lint-proto`（buf lint / format、api-linter、reason 全局唯一与错误码文档一致）；`make lint-breaking`；
- api 模块 `go build ./...`、`go test ./...`（含 `TestEventSamples`）；
- `make docs-lint`；
- 人工核对：每个 RPC 有 `auth` 与显式 `principal_types`；变更方法 `audit: true`；有副作用的方法带 `request_id`；内部方法 `internal: true` + SERVICE 且无 HTTP 映射；repeated 与 map 有上限；返回明文密钥或预签名 URL 的字段标注 `SENSITIVITY_SECRET`；权限码清单与设计第 9.4 节一致；api-linter 豁免写明理由。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0057-device-design-and-contracts.md` | 本改动记录 |
| 新增 | `docs/design/device.md` | device 服务设计（模板全部章节 + 检索 DSL、配置、容量、包结构、测试策略、任务拆分、附录 A D-N-1～D-N-26、附录 B 同步修订清单） |
| 新增 | `docs/adr/0035-device-auth-context-distribution-and-revocation.md` | ADR-0035（提议）：connector 经内部接口取得认证上下文并在进程内缓存，`dom.device.device.changed` 以 core 广播失效（MQ-19 第四项受控例外），`dom.device.device.access_revoked` 由 connector 的 durable 踢线，吊销水位按 `device_id` 存键并可由权威结果纠偏 |
| 新增 | `docs/adr/0036-long-running-task-framework.md` | ADR-0036（提议）：服务库任务表 + TASKS 流分步消息的长任务框架 `pkg/lro`（事务步骤、收尾步骤（不检查取消标记，`pending_state` 写入后不再改变）、终态钩子、清理），结果文件放在 `iot-exports` 并经写审计的专用方法签发预签名 URL |
| 新增 | `api/proto/iot/device/v1/{device_service,device_group_service,device_import_task_service,device_export_task_service,internal_service,types,errors,events,audit}.proto` | 4 个对外服务（29 个 RPC）+ `InternalService`（4 个 RPC）；`DeviceErrorReason` 15 个 reason；3 个领域事件载荷；5 个审计摘要 |
| 新增 | `api/proto/iot/event/v1/task.proto` | 平台通用的任务步骤消息 `TaskStep`（ADR-0036） |
| 新增 | `api/gen/go/iot/device/v1/*`、`api/gen/go/iot/event/v1/task.pb.go`、`api/gen/openapi/iot/device/v1/*`、`api/gen/openapi/iot/event/v1/task.swagger.json` | `make proto` 生成 |
| 新增 | `api/testdata/events/iot.device.{device.changed,device.access_revoked,device.deleted,import.step_scheduled,export.step_scheduled,status.changed}.v1.binpb` | TEST-37 事件样例（device 产出的 5 种 ce-type 与 device 消费的状态事件） |
| 修改 | `api/events_sample_test.go` | 登记上述 6 个 ce-type；新增 `taskStepSample`、`deviceEventSample` 样例构造函数 |
| 修改 | `docs/api/error-codes.md` | `make proto` 重新生成（新增 `DeviceErrorReason`，全仓 reason 97 个） |
| 修改 | `docs/adr/README.md` | 登记 ADR-0035、ADR-0036，下一个可用编号 0037，主题表 |
| 修改 | `docs/architecture/platform-design.md` | §5.1 离线防抖的归属与合成状态；§5.5 `iot-exports` 的用途；§5.6「上线」第 4 步；§6 device 的检索 DSL 示例 |
| 修改 | `docs/protocol/device-protocol-v1.md` | §2.1 `deviceSecret` 的查看；§2.6 指标不按 `dn` 区分；§2.7.1 连接时的指纹核对方式；§2.7.2 JITP 时序（device 只建设备，指纹由 pki 绑定）；§7.3 设备上报标签的 DSL 字段；§14.6 `deviceinfo/*` 的消费者 |
| 修改 | `docs/standards/messaging-nats.md` | MQ-19 第四项受控例外与 `dom.device.>` 发布属主；MQ-40、MQ-43 与第 15 节指标表（outbox 优先 subject、按 `(subject, id)` 的部分索引、`iot_mq_outbox_priority_lag_seconds`）；第 4 节 subject / ce-type 表；第 9 节消费者表（`device-status`、`device-dom-product`、`device-task-import`、`device-task-export`、`connector-dom-device`、认证上下文广播订阅）；第 13 节 device 授权行、`SERVICE_PERMISSIONS` 的拒绝项、data-api 重放权与剩余风险 |
| 修改 | `docs/standards/database-postgresql.md` | PG-62 防抖措辞；PG-17 允许 `jsonb_ops`；设备表示例（`device_name` 正则、状态拆分、`org_id` 及其「全部数据与本人范围的创建者可见」的 COMMENT、规范编号 PG-32 / PG-33 / PG-35） |
| 修改 | `docs/standards/api-design.md` | API-61 的 DSL 示例；设备示例中的 `device_name` 正则与合成状态说明 |
| 修改 | `docs/design/product.md` | D13、§6.5「过渡」、§11 两处配置说明、§18、§19 与附录 A P-N-1、P-N-2、P-N-6、P-N-7、P-N-12 的落地列指向 device 任务编号（计数接口 T2、`device-dom-product` T3、`DeviceCounter` 切换 T8） |
| 修改 | `docs/design/iam.md` | §3 导入任务框架指向 `pkg/lro`、`pkg/oss`（ADR-0036）；第 14 节 data-api 剩余风险与 messaging-nats.md 第 13 节一致（重放权含 `iot.evt.>`，伪造 `access_revoked`、`device.deleted` 与状态事件的后果与对策） |
| 删除 | 无 | — |

### 2.2 与计划的偏差

1. 第 1 轮评审（需求、API 契约、数据、事件、安全、可实施性六个视角，70 条发现：2 个 blocker、30 个 major、38 个 minor）后修订设计、ADR-0035、ADR-0036、proto 与规范，逐条处理如下（重复项合并为 53 项；64 条采纳、6 条部分采纳、0 条不采纳）。契约随之变化：对外 RPC 由 27 个增至 29 个（两个 `Generate*TaskDownloadUrl`），`InternalService` 由 3 个增至 4 个（`ResolveDeviceIdentity`）；实现任务增加 P-D5，编号顺延到 0058～0070（计划第 1.2、1.4 节的数字以本条为准）：

   | 发现 | 处理 |
   |---|---|
   | API-R1-1、SEC-R1-1（任务不受数据范围约束，低范围用户可读取、下载管理员的导出结果） | 已修正：任务按创建者隔离，范围为 ALL 的调用方可访问全部任务，其他调用方只能访问自己创建的任务，其余返回 `*_TASK_NOT_FOUND`；两个任务资源新增 `creator`，List 支持按 `creator` 过滤；D9、第 6.10 节、第 14 节、ADR-0036 约定 8、proto 服务注释与错误说明同步；T5 验收与第 17 节安全用例增加「低范围用户读取、取消、下载他人任务」 |
   | API-R1-2（生成上传地址 audit=false 违反 apigw 不变量） | 已修正：改为 `audit: true`，实体 `device_import_upload`、动作 `upload_url_generated`，新增 `DeviceImportUploadAuditSummary`（不含 URL）；D17、第 9.2 节同步 |
   | API-R1-3（预签名 URL 在任务资源中，使 4 个写方法不可回放、下载无审计） | 已修正：`PresignedFile` 改为不含 URL 的 `TaskResultFile`，新增 `GenerateDeviceImportTaskDownloadUrl`、`GenerateDeviceExportTaskDownloadUrl`（`read` 权限码、写审计 `download_url_generated`）；不可回放的方法为 8 个，任务的创建与取消可回放；D14、D19、第 6.9、6.10、8.5、9.2、9.3 节与 T7 同步 |
   | API-R1-4（取消的幂等语义自相矛盾） | 已修正：已是 CANCELED 时返回当前任务（不写审计），只有 SUCCEEDED、FAILED 返回 `DEVICE_TASK_FINISHED`；errors.proto、错误码文档、第 9.6、9.7 节同步，补「连续取消两次」单测 |
   | API-R1-5（DSL 字段名与取值和资源字段不一致） | 已修正：字段改为 `product_key`、`device_name`、`display_name`、`state`（取 `Device.State` 枚举名）、`tags.<key>`、`firmware_version`，引用类字段取资源名（`group="deviceGroups/<ID>"`、`department="departments/<ID>"`、`name="devices/<ID>"`），取值按格式校验、不合法返回 `value_invalid`；第 5.5 节、D12、D13、第 5.6 节、proto 注释、API-61 与总体设计 §6 的示例（附录 B）同步 |
   | API-R1-6、SEC-R1-9（`ListDeviceGroups` 的 `device` 过滤可探测范围外设备；`member_count` 暴露数量） | 已修正：`device` 过滤先校验可见性，不可见返回空列表；`member_count` 在注释中写明为全组数量，第 14 节登记为接受的信息暴露（只对 ALL 返回真实值会让同一分组在不同用户处数量不同，与成员上限的语义冲突） |
   | API-R1-7、SEC-R1-6（生成上传地址没有限流与配额，可占满共享 bucket） | 部分采纳：加入 `ratelimit.batch` 限流与每日配额 `quota.import_uploads_per_tenant_per_day`（默认 50），首步解析后删除源文件，第 8.5、12、14 节给出单租户上界（约 1.75 GiB / 7 天）。未采纳「未引用的上传对象更短的生命周期」：键以租户段打头，按前缀配置不可行，按对象标签过滤的生命周期在 SeaweedFS 上未经验证，配额已给出上界 |
   | API-R1-8（分页默认值、`skip`、filter 的长度口径不一致） | 已修正：`ListDevices` 默认 20（上限 500，D15 写明理由），任务列表增加 `skip`，全部 filter 统一 `max_bytes = 1024` |
   | API-R1-9（`*` 掩码的全量替换语义未写明） | 已修正：两个 Update 方法与第 9.3 节写明未提供的字段被清空（部门清空的后果、动态分组缺少 filter 返回 `INVALID_ARGUMENT`），补 service 单测 |
   | API-R1-10（休眠的两种枚举名） | 已修正：统一为 `STATE_SLEEPING`，库内取值与 DSL 一并改为 `sleeping` |
   | API-R1-11（人工核对引用的章节号错误） | 已修正：改为第 9.4 节 |
   | REQ-R1-1（pki 签发证书前的设备核对没有接口与验收，名称复用依赖它） | 已修正：在 0057 冻结 `InternalService.ResolveDeviceIdentity`（调用方白名单 pki，不含密钥，带范围快照），新增第 6.12 节与附录 A D-N-19（P1 pki 验收：按 `deviceId` 绑定指纹、同名重建后旧证书被拒），Q7 关闭，`internal.callers` 默认值登记 pki；D2 写明名称复用以 D-N-19 为前提 |
   | REQ-R1-2（JITP 设备侧没有落地阶段与验收） | 已修正：第 3.1 节增加 JITP 行（P4），新增 D-N-20（内部方法 `ProvisionDevice`、审计操作者、配额与协议 §2.7.2 的验收）；D-N-10 与 product P-N-12 写明各自兑现的部分 |
   | REQ-R1-3、DATA-R1-3、EVT-R1-3（同 epoch 乱序时激活时间不写入） | 已修正：激活时间与合并结果解耦，任何状态事件都可在激活时间为空或更晚时写入，取最早的事件时间；第 5.3、6.6 节、D4、D5、`Device.activate_time` 注释、PG 规范示例同步，G4 与第 17 节补「OFFLINE 先到、ONLINE 后到」用例 |
   | REQ-R1-4（墓碑产品下删除设备没有验收） | 已修正：G3、T3 验收与第 17 节并发用例增加该场景 |
   | REQ-R1-5（G9 没有分配到实现任务） | 已修正：G9 与第 17 节安全用例写明 T2、T4、T5、T6 各自负责的子集，T 任务验收列同步 |
   | REQ-R1-6、IMPL-R1-9（product 文档仍写「首个实现任务同一提交」；T2 切换计数后到 T8 之间本地全栈删除产品返回 UNAVAILABLE） | 已修正：product 的 `DeviceCounter` 切换移到 T8，与 compose 部署 device 同一提交；T2 只交付计数接口；product D13、§6.5 过渡、§11 两处配置、§18、§19 与附录 A P-N-1、P-N-2 同步；device 第 18 节写明各提交之间本地全栈的可用性 |
   | REQ-R1-7、DATA-R1-12（P1～P3 删除的设备事件过期后无人清理；软删除行无限增长） | 部分采纳：D-N-5 增加历史数据补清（扫描软删除行补发清理）与验收，软删除行在 P4 之前保留；第 12 节给出增长上界并新增 `iot_device_devices_deleted_total`，runbook 写临时处置。未采纳 P1 的物理清理平台任务：P4 补清依赖这些行 |
   | REQ-R1-8、DATA-R1-9（`sleeping` 与 `!=` 的编译缺失；只按设备名、`SELF`、`inactive` 等查询没有索引） | 已修正：补全 5 个取值的编译与 `!=` 的取反规则（连接状态缺失按 offline 计，五种状态互斥且完备），golden 用例 5 × 2；`product_key` 经 `device_product_state` 解析为产品 ID 复用唯一索引，原 `(tenant_id, product_key, name)` 索引换为 `(tenant_id, name text_pattern_ops)`；`SELF` 与 `inactive` / `disabled` 登记为已知的慢查询（第 8.6 节、Q15）；`department !=` 的空值语义写明 |
   | REQ-R1-9（事务外检查取消，取消后仍可能再建 500 台） | 已修正：采用 (a)，步骤事务锁任务行后检查取消标记；G6、第 6.8 节、ADR-0036 约定 4、proto 注释同步 |
   | REQ-R1-10（多个推迟项没有验收） | 已修正：D-N-11、12、14、15、17、18 补验收，D-N-17 定为 P5 |
   | REQ-R1-11（节点类型规则未定） | 已修正：直连、网关、子设备允许，边缘、视频返回新增的 `DEVICE_NODE_TYPE_UNSUPPORTED`；G1 每种节点类型一个用例，新增 D-N-22 |
   | REQ-R1-12（Jobs 的设备名清单目标无法表达） | 已修正：`ResolveDeviceTargetsRequest` 以兼容的 oneof 分支增加 `DeviceNameList{product_key, device_names(≤ 1000)}` |
   | REQ-R1-13（总体设计 §5.6「批量更新状态」未修订） | 已修正：附录 B 增加该条并修订原文 |
   | DATA-R1-1、EVT-R1-6（删除设备不扣减 `member_count`；加锁顺序缺失导致死锁与孤儿成员） | 已修正：第 6.1 节给出五类事务的加锁步骤（设备 → 分组 → 成员 / 连接状态 → 用量），删除设备按所在分组扣减 `member_count`，成员增删先对设备行 `FOR KEY SHARE` 并复核；D7、第 5.6、6.4、6.5 节同步，第 17 节补并发用例 |
   | DATA-R1-2、EVT-R1-7（状态事务与删除加锁顺序相反、留下孤儿连接状态行） | 已修正：状态事务先对设备行 `FOR KEY SHARE`（设备已删除得 0 行并 ack），再 UPSERT；代价写入 D4 与第 12 节，第 17 节补并发用例 |
   | DATA-R1-4、IMPL-R1-3（平台账号不能更新用量与暂存表；`pkg/lro` 没有终态钩子；卡住的排队任务不清理） | 已修正：采用 (a)，平台账号只读列出，置失败与删除按租户在应用账号中执行；`pkg/lro` 提供 `OnTerminal`，五条终态路径都调用；卡住判定覆盖排队中（创建时 `progress_time` 取创建时间）；第 7.2、8.3 节、ADR-0036 约定 5、6 与 P-D5 验收同步 |
   | DATA-R1-5（按 `id` 键集分页没有可用索引） | 已修正：设备集合解析与导出改为 `(created_at, id)` 键集，静态分组按成员表顺序；proto 注释不再承诺按 ID 升序；第 8.6 节补 EXPLAIN 项 |
   | DATA-R1-6、SEC-R1-7（消费者并发超过连接池；昂贵查询可占满连接池） | 已修正：`device-status` 每分区并发 1（每副本 8 个），第 12 节逐项列出连接预算并修正吞吐估算；内部点查询使用独立连接池；DSL 列表、计数、导出分页与设备集合解析按租户限制并发（`ratelimit.query_concurrency`），列表与计数语句超时 3s；第 13 节补失败模式 |
   | DATA-R1-7、EVT-R1-4、IMPL-R1-1（流式导出受 `HandlerTimeout` 约束，`InProgress` 不能延长） | 已修正：采用多步方案，导出每步上传一个约 8 MiB 的分片，`upload_id`、分片号、ETag 与游标记入任务表新增的 `checkpoint` 列，每页读取为独立短事务，终态显式中止分片上传；ADR-0036 去掉流式步骤，约定 3 改为 `Prepare` / `Apply` 两段且每步耗时小于 `HandlerTimeout`；SeaweedFS 的生命周期规则由 P-D4 验证 |
   | DATA-R1-8（`device_connectivity` 不能 HOT 更新） | 已修正：删除 HOT 与 fillfactor 的说法，写明写放大并调低 autovacuum 参数，索引膨胀列入 D-N-16 的观察项；未改为部分索引（状态切换仍写索引，需压测后再定） |
   | DATA-R1-10（Q8 否决 btree_gin 的理由不成立；PG-17 偏差未登记；规范编号错误） | 已修正：Q8 改为两种方案由 T2 的 EXPLAIN 决定；PG-17 修订为需要 `?` 时允许 `jsonb_ops`；PG-35、PG-32、PG-33 编号改正（含 PG 规范示例） |
   | DATA-R1-11（文件内重名、行状态枚举、配额不足的事务处理未定义） | 已修正：首步把文件内第二次及以后出现的同名行标为 invalid；按预生成的设备 ID 回填；`duplicated` 并入 `failed` + reason；配额不足用 SAVEPOINT 回滚本批插入并在同一事务内标记行与任务，整批失败为有意的语义 |
   | EVT-R1-1、SEC-R1-4（广播丢失或待复核时被吊销的设备可在其他副本重新上线） | 部分采纳：ADR-0035 约定 4 新增吊销水位（`connector-dom-device` 先写水位再踢线，CONNECT 的 Lua CAS 比较 `(device_id, revision)`，令牌校验同样比较），D-N-1 验收与 MQ-19 描述同步。未采纳「待复核条目只能在 UNAVAILABLE 时使用」：水位已保证吊销，不需要让重连风暴期间的每次认证都同步回源 |
   | EVT-R1-2、SEC-R1-3（同名重建后新设备的 revision 小于已观测值） | 已修正：已观测值改为 `(device_id, revision)`，`device_id` 不同即替换、不计回退告警，`CHANGE_CREATED` 无条件清除负缓存，签名失败限速回源复核；ADR-0035 约定 3、events.proto 注释、MQ-19 与 D-N-1 验收同步 |
   | EVT-R1-5（MaxDeliver 下的可容忍故障时长与 DLQ 处置未写明） | 已修正：第 10 节逐个 durable 给出可容忍时长，`device-status` MaxDeliver 20、`device-dom-product` 12、任务步骤 8，写明三类 DLQ 的处置与重放责任人（状态事件由运维重放，不授予服务 `iot.evt.>` 的重放权）；第 13 节措辞改为实际行为 |
   | EVT-R1-8、IMPL-R1-2（单个 FIFO relay 下导入会推迟吊销事件） | 已修正：导入的全局在途步骤降为 2、device 的 relay 每批 500 条，第 10、12、13 节量化产出速率；T5 验收实测 relay 吞吐与导入期间 `access_revoked` 的发布延迟，不满足时把在途步骤降到 1 |
   | EVT-R1-9（审计大小估算错误，标签修改的审计可能被置空） | 已修正：`device.updated` 只记录变化的字段与标签键、长值截断（audit.proto 注释、D17），第 10 节重算大小，补 100 个满长标签的用例 |
   | EVT-R1-10（data-api 可伪造 `device.deleted` 触发不可逆清理） | 已修正：第 14 节与 messaging-nats.md 第 13 节登记该风险；D-N-5 要求参与方清理前向 device 核实（P4 以兼容新增的内部方法提供），events.proto 注释同步 |
   | SEC-R1-2（密钥操作没有按设备数的约束，reset 无告警） | 已修正：新增 `ratelimit.secret_devices`（按设备数，单台与批量的查看、重置共用），`IotDeviceSecretRevealBurst` 改为 warning、10 分钟窗口，新增 `IotDeviceSecretResetBurst`；第 12、14 节给出估算 |
   | SEC-R1-5（共用口令的服务可伪造状态事件、任务步骤与 device 审计） | 部分采纳：`SERVICE_PERMISSIONS` 增加 deny `audit.device.>`、`task.device.>`，`iot.evt.>` 只授予 processor（D-N-21，P2 前置），device-status 校验 subject、`ce-tenant` 与消息体的租户一致并新增 `IotDeviceStatusInvalid`；STRIDE「T」补充。未采纳 epoch 单次跳变上限：Valkey 数据丢失后 epoch 的生成方式由 connector 决定（D-N-1），可能合法地大幅跳变 |
   | SEC-R1-8（「不信任调用方扩大范围」的说法不成立） | 已修正：改为「信任白名单调用方的快照，只保证结果不超出快照」，第 14 节登记已知缺口并新增 `IotDeviceInternalCallsBurst` |
   | SEC-R1-10（公式转义的范围与往返） | 已修正：三类输出共用转义函数，只作用于自由文本列，数值与时间列不加前缀，导入时去掉前缀，补往返用例 |
   | SEC-R1-11（`product_delete_time` 直接取 `ce-time`） | 已修正：限定在「处理时间减 24 小时」到处理时间之间（核实只能证明产品已删除；伪造很早的时间至多影响最近 24 小时创建、本已无法认证的设备，晚处理的合法事件按保留设备告警）；未采用「不早于状态行创建时间」：那样窗口仍覆盖全部设备 |
   | SEC-R1-12（已删除设备保留密文） | 已修正：删除事务清空 `secret_cipher` 与 `key_version`，CHECK 约束只要求未删除的行有密文，data 集成测试断言 |
   | SEC-R1-13（导入设备的 `created_by` 未规定） | 已修正：取任务创建者，补「`SELF` 用户导入后可见」用例 |
   | IMPL-R1-4（P-D1、P-D2 的文件归属遗漏） | 已修正：P-D1 补 `server/cmd_dek.go`（孤儿 DEK 清理留在 iam data）与 4 个测试文件，P-D2 补两服务 `server/{wire,register_*}.go` 与 product 集成测试中的调用点 |
   | IMPL-R1-5（e2e 无法以 connector、data 身份调用内部接口） | 已修正：采用 (a)，T1 在 `configs/device.yaml` 登记 `pkidev1`、`datadev1`、`connectordev1`，T8 把 `connectordev1` 加入 `COMPOSE_KEY_IDS` 并挂载公钥 |
   | IMPL-R1-6（文件归属重叠） | 已修正：分组文件改以 `group` 打头；内部接口端口按方法分文件（T2 `internal_count_ports.go`）；`.golangci.yml` 与 LAY-22 只由 P-D2 修改 |
   | IMPL-R1-7（T1 验收要求 durable 已创建，但 ConsumerSpec 在 T3、T5） | 已修正：T1 的桩不创建 consumer，durable 的创建列入 T3、T5 验收；业务指标改为各任务的 `metrics_<domain>.go` |
   | IMPL-R1-8（逐条 Handler 无法做每批一个 span） | 已修正：span 由 `pkg/mq` 按消息建立，批次级 span 随 D-N-16 |
   | IMPL-R1-10（P-D4 过大且 `pkg/lro` 没有签名级 API） | 已修正：拆为 P-D4（`pkg/oss`、随机串、生命周期）与 P-D5（`pkg/lro`），第 16 节给出 `pkg/lro` 的接口形态；编号顺延 |
   | IMPL-R1-11（对象存储生命周期未验证；`expired` 判定未写明） | 已修正：P-D4 验收在 SeaweedFS 上设置并读回两条生命周期规则，不支持时在 ADR-0013 登记并以显式中止代替；`expired` 按结束时间加生命周期天数判定，不访问对象存储 |

2. 第 2 轮评审（同样六个视角，49 条发现：1 个 blocker、20 个 major、28 个 minor）后再次修订设计、ADR-0035、ADR-0036、proto、协议与规范，逐条处理如下（重复项合并为 42 项；46 条采纳、3 条部分采纳、0 条不采纳）。proto 只有兼容的新增与注释修改：5 个请求消息新增 OPTIONAL 的 `request_id`，RPC 数不变；附录 A 新增 D-N-23～D-N-25；P-D5 增加 `pkg/mq/outbox` 的优先发布：

   | 发现 | 处理 |
   |---|---|
   | REQ-R2-1、API-R2-9（X.509 连接时的指纹核对没有负责方；JITP 时序与「指纹由 pki 绑定」矛盾；D-N-19 用 6902 作 P1 验收码；设备发起的证书轮换按名称重新解析会绑定到同名新设备） | 已修正：D-N-19 只验收 P1 pki 的签发前核对与按 `deviceId` 绑定（使用 pki 自己的错误原因）；新增 D-N-23（P2 connector 按指纹从 pki 取得绑定的 `deviceId` 并与认证上下文比较，验收「删除后同名重建，旧证书连接被拒」）与 D-N-24（P4 证书轮换以经认证的 `deviceId` 为准，核实接口兼容新增，验收「旧设备用旧证书申请轮换被拒」）；D2、第 3.1、3.2、6.12 节、`ResolveDeviceIdentity` 注释与 ADR-0035 确认方式同步；协议 §2.7.1 注明核对方式，§2.7.2 时序改为 device 只建设备并返回 `deviceId`、指纹由 pki 绑定，附录 B 登记 |
   | REQ-R2-2（「分组与属性变化没有下游需要」不成立，持续型 Job 与以分组为目标的告警无信号可用） | 已修正：删除该表述，新增 D-N-25（P3 / P4，默认以兼容新增的 `dom.device.device.updated` 与 `dom.device.group.members_changed` 让下游增量维护成员缓存，备选为带缓存与失效广播的内部查询，与 command、alarm、rule 设计一起选定；验收 10 秒内生效）；第 3.1、5.6、6.4、10 节与 D23 同步；`device_group_service.proto` 服务注释中的同一表述在第 3 轮复核（R3-consistency-5）时改正 |
   | REQ-R2-3（T2 验收含 T2 无法验证的 e2e 与认证上下文） | 已修正：T2 验收改为「G1（e2e 主线除外）、G2（认证上下文部分除外）」；T6 验收追加「重置后认证上下文返回新密钥与更大的 `credential_revision`」；T8 验收注明 e2e 主线即 G1 的 e2e 部分 |
   | REQ-R2-4（`DEVICE_DISABLED` 声称用于 P2 指令下发，但没有契约支撑） | 已修正：errors.proto 与第 9.6 节改为只列 device 产生的场景（P4 动态注册与 JITP），P1 没有返回它的方法，connector 依据认证上下文直接拒绝 |
   | REQ-R2-5、EVT-R2-6、IMPL-R2-7（第 13 节写 MaxDeliver 5，与第 7.2、10 节的 8 矛盾；S3 分片 30s × 3 次超过 `HandlerTimeout` 45s） | 已修正：第 13 节改为 MaxDeliver 8 并引用约 2～4 分钟的可容忍时长；S3 单次请求 10s（含分片），步骤内 S3 调用受步骤截止时间约束（读取 ≤ 15s、上传 ≤ 25s），超时按 S3 的 `UNAVAILABLE` 返回；T5 增加「S3 慢响应时失败原因可辨识」 |
   | REQ-R2-6（D-N-3、D-N-13 的验收不可执行） | 已修正：D-N-3 改为「push 订阅方 5 秒内收到实时消息，e2e 以 WebSocket / SSE 客户端断言」；D-N-13 改为 `STATE_SLEEPING` / `STATE_OFFLINE` 的判定与 DSL 可检索 |
   | REQ-R2-7（L-05、L-13 的处置不明） | 已修正：第 19 节末尾增加遗留项处置表：L-05 不由 device 交付（签名校验在 connector），移交 P2 connector 与 SDK 的前置任务；L-13 由 T1 以 `pkg/dekstore` 落实；其余遗留项写明归属任务 |
   | API-R2-1、DATA-R2-1（导入取消或失败时终态钩子删除暂存行，明细文件与计数丢失，已建设备无法取得密钥） | 已修正：`pkg/lro` 增加收尾阶段（`StepContext.Finish`、`RunnerOptions.Finalizer`、任务表 `pending_state`）：取消、配额不足、产品已删除先把剩余行标为失败并记下目标终态，收尾步骤写出 `failures.csv` 与 `result.csv` 后再进入终态并删除暂存行；计数每步累计写入 `result`；排队中取消、文件整体不合法、清理置失败、重投耗尽四条路径不生成文件，proto 注释与第 6.8 节写明；`DEVICE_TASK_FILE_UNAVAILABLE` 的 `rule` 区分 `not_ready` 与 `absent`（含已失败或已取消的导出）；ADR-0036 约定 1、3、4、5，第 7.2、16 节与 P-D5、T5 验收同步 |
   | API-R2-2（单台设备没有总量上限，500 台的列表与批量创建响应可能超过 apigw 4 MiB 接收上限，批量创建因此丢失明文密钥） | 已修正：单台设备的标签键值合计 ≤ 4096 字节（`protocol/tag.ValidateSet`，服务端判定，`rule=too_large`）；第 9.7 节按最坏标签给出上界（列表约 2.6 MiB、批量创建约 2.7 MiB、批量查看约 80 KB），并写明放宽上限时须缩小批量；D10、第 5.4、5.8、9.3 节与 `Device.tags` 注释同步；`device.updated` 审计不再需要截断长值，D17 与 audit.proto 删去截断规则 |
   | API-R2-3（两个任务 NOT_FOUND 的枚举注释未写「对调用方不可见」） | 已修正：errors.proto 注释补全并重新生成错误码文档 |
   | API-R2-4（取消的幂等语义在 proto 与设计中两种写法） | 已修正：第 6.8、6.10、9.7 节统一为「已请求取消或已是 CANCELED 时返回当前任务、不写审计」，单测增加「运行中的任务连续取消两次只有一条审计」；`pkg/lro.RequestCancel` 返回是否有变化 |
   | API-R2-5（5 个有副作用的 POST 方法缺少 `request_id`） | 已修正：采用方案一，`RevealDeviceSecret`、`BatchRevealDeviceSecrets`、`GenerateDeviceImportUploadUrl`、两个 `Generate*TaskDownloadUrl` 的请求新增 OPTIONAL 的 `request_id`；第 9.2、9.3、9.7 节同步；product 的 `RevealProductSecret` 同样缺少，登记为后续事项（第 2.4 节） |
   | API-R2-6、SEC-R2-8（`upload_id` 不绑定签发者，同租户他人可用别人的文件建任务；`request_id` 注释与实际行为不符） | 部分采纳：签发时把调用方的主体标识作为 `x-amz-meta-creator` 签入预签名 URL，创建任务时 HEAD 核对，不一致与对象不存在一样返回 `upload_not_found`；P-D4 验收增加元数据签入用例；`request_id` 注释改为实际行为。未采纳「一个上传只用一次」的唯一约束：绑定签发者之后只有签发者本人能重复引用，首步删除源文件后后一个任务失败，并发解析时后建设备的行按重名失败，不产生重复设备，不值得为此增加索引或表 |
   | API-R2-7（`department` 为空时的可见性与 `*` 清空部门的规则对 `SELF` 不成立） | 已修正：`Device.department` 与 `UpdateDevice` 注释、D9、第 9.3、9.6 节改为「为空时 ALL 与 SELF 的创建者可见；部门类范围必须指定部门」；补 `SELF` 用 `*` 清空部门的单测 |
   | API-R2-8（apigw 设计写死的不可回放集合未同步） | 已修正：T7 的文件归属与内容加入 `docs/design/apigw.md` 的 D10、§8.2 第 7 条与 §17（改为 iam 2 个、product 2 个、device 8 个的全集）；D19 与第 9.2 节注明 |
   | API-R2-10（`ResolveDeviceTargets` 注释与 D23 列 alarm、push，白名单没有） | 已修正：注释、D23、第 9.2、9.4、11 节改为 command、data、ota，其他服务需要时在接入时登记，未登记返回 `PERMISSION_DENIED` |
   | DATA-R2-2（`state` 以左连接加 `COALESCE` 编译，无法用连接状态索引，计数超时） | 已修正：改为 `EXISTS` / `NOT EXISTS` 半连接编译，左连接只用于取列；第 5.5.2、5.5.3、8.6、12 节与 dslsql golden 用例同步，写明带过滤时计数的代价 |
   | DATA-R2-3、SEC-R2-5（昂贵查询只有按租户的上限，多个租户可占满业务池） | 已修正：增加每副本全部租户合计的上限 `ratelimit.query_concurrency_total`（默认 4，配置校验 ≤ `db.max_conns` − 16），按租户的上限改为 2；第 12 节重算连接预算（消费者 ≤ 11、昂贵查询 ≤ 4、北向至少 5），第 13 节改写处置，T2 增加多租户并发慢查询的集成用例 |
   | DATA-R2-4（`device_connectivity` 有三个索引而不是两个；ER 图缺 `protocol`） | 已修正：D4、第 8.2、12 节改为三个索引并调整 WAL 估算；ER 图补 `protocol` |
   | DATA-R2-5（清理「结束超过 30 天」的任务没有索引） | 已修正：`pkg/lro.SchemaUp` 增加部分索引 `(end_time) WHERE state IN ('succeeded','failed','canceled')`，`device_task` 共 5 个索引；第 8.2、8.3 节与 ADR-0036 约定 1 同步 |
   | DATA-R2-6（导出各步的条件是否固化未写明） | 已修正：step 0 把解析出的产品 ID、内联后的动态分组条件与展开后的部门（至多 5000 个）写入检查点，后续步骤不再访问 iam；检查点上限改为 256 KiB；T5 增加「导出中途修改动态分组条件，结果仍按首步的条件生成」 |
   | DATA-R2-7（`device_import_row.device_id` 没有索引） | 已修正：第 8.2 节登记为 PG-34 的偏差（临时暂存表，不按 `device_id` 查询），ER 图把这条关系标为说明性 |
   | EVT-R2-1、SEC-R2-1（吊销水位只增，伪造的超大 revision 或主库回退会让设备永久无法上线） | 已修正：ADR-0035 约定 4 增加纠偏规则：回源的权威结果与水位属于同一 `device_id` 而 revision 仍更低时以权威结果为准、下调水位、放行并告警；D-N-1 验收补「伪造超大 revision 后设备一次回源即可上线并告警」；第 6.7、10、14 节、events.proto 注释与 messaging-nats.md 第 13 节对伪造 `access_revoked` 后果的描述同步 |
   | EVT-R2-2（吊销依赖的 `connector-dom-device` 沿用 MaxDeliver 5，半分钟故障即进 DLQ） | 已修正：ADR-0035 规定 MaxDeliver 20（写明 MQ-50 偏差理由）、进入 DLQ 即 critical 告警并立即重放；增加不依赖该 durable 的兜底：回源或广播刷新发现禁用、凭证变化、`device_id` 变化或已删除时断开本节点的旧会话；D-N-1 验收补「connector 的 Valkey 不可用数分钟后恢复，禁用仍然生效」；messaging-nats.md 消费者表同步 |
   | EVT-R2-3（批量创建与产品删除清理的 outbox 高峰会推迟 `access_revoked`；积压告警阈值与 5 秒目标不对应） | 已修正：采用 (b)，P-D5 为 `pkg/mq/outbox` 增加 `RelayConfig.PrioritySubjects`（每批先锁定优先 subject 的记录，不改表结构），device 配置 `access_revoked`；新增指标 `iot_mq_outbox_priority_lag_seconds` 与告警 `IotDeviceRevocationPublishLag`（> 10s 持续 2 分钟，critical）；T2 实测批量创建打满限流时的发布延迟；第 6.2、6.8、10、11、13 节与 ADR-0036 约定 9 同步 |
   | EVT-R2-4（D-N-21 收回整个 `iot.evt.>` 会阻断其他生产者与 EVENTS 的 DLQ 重放，「运维账号重放」没有定义） | 已修正：D-N-21 收窄为只拒绝 `iot.evt.*.status.>`（授予 processor 与重放的 data-api），其他 type 由各自的生产者设计决定；data-api 增加 `iot.evt.>` 的重放权并登记剩余风险；删除「运维账号重放」；第 10、14 节与 messaging-nats.md 第 9、13 节同步 |
   | EVT-R2-5（吊销水位的键与保留期未定，同名重建时可能互相覆盖） | 已修正：采用 (a)，水位按 `device_id` 单独存键，TTL 不短于令牌最长有效期（7 天）加认证缓存 TTL，CONNECT 时按上下文的 `device_id` 读取；D-N-1 验收补「删除、重建、禁用新设备都在缓存 TTL 内时旧上下文被拒」 |
   | SEC-R2-2（平台管理员代租户时绕过 `revealSecret` 权限码，可逐租户读出密钥） | 已修正：查看与批量查看密钥在 biz 中拒绝代租户主体（`HomeTenantID` 非空返回 `PERMISSION_DENIED`），其他操作保留旁路；D3、D18、第 6.3、9.2、9.4、14 节、proto 注释与安全用例同步 |
   | SEC-R2-3（只有任务权限码的角色能经导入建设备、经导出读设备清单） | 已修正：`GenerateDeviceImportUploadUrl`、`CreateDeviceImportTask` 另校验 `device:device:create`，`CreateDeviceExportTask`、`GenerateDeviceExportTaskDownloadUrl` 另校验 `device:device:read`（service 层经 `Authorizer.Authorize`）；方法注释、D18、第 9.2、9.4 节与越权矩阵同步 |
   | SEC-R2-4（导出结果总量没有上界） | 已修正：新增 `quota.export_tasks_per_tenant_per_day`（默认 20，用量表 `export_day` / `export_count`），创建导入与导出任务加入 `ratelimit.batch`；第 8.5、12 节按默认上限给出单租户 7 天约 2.8 GiB 的上界；新增 `iot_device_task_file_bytes_total` 与 `IotDeviceExportVolumeHigh` |
   | SEC-R2-6（低范围用户改写被管理员 Job 引用的动态分组条件，形成混淆代理） | 已修正：采用 (a)，修改动态分组条件与删除分组只允许数据范围为 ALL 的调用方，其他返回 `PERMISSION_DENIED`；D13、第 5.6、14 节、分组 proto 注释与第 17 节安全用例同步 |
   | SEC-R2-7（共用口令的服务可拉走 device 的 durable、删除 consumer、抢占 leader 租约） | 已修正：第 10 节「同步修改」与 messaging-nats.md 第 13 节为 `SERVICE_PERMISSIONS` 追加 device 四类 durable 的消费者 API 与 ack、两个 leader 键的 deny；`smoke.sh` 增加越权用例 |
   | SEC-R2-9（失败明细的 `detail` 可能回显输入而绕过公式转义） | 已修正：`detail` 只由固定字段路径与 `rule` 组成、不回显输入值，加单测断言 |
   | SEC-R2-10（device 的 S3 凭据可写全部 bucket） | 已修正：T8 在 `deploy/seaweedfs/start.sh` 新增只授予 `iot-exports` 读、写、列举的 `iot-device` 身份，开发凭据由 T1 写入 `.env.example` 并登记指纹；第 11、14 节写明，iam、data 复用时各自使用独立身份 |
   | SEC-R2-11（经重名错误探测范围外的设备名） | 已修正：第 14 节登记为接受的信息暴露（唯一约束决定，只暴露存在性），写明限流、配额与审计的约束 |
   | IMPL-R2-1（本地全栈不预建 TASKS 与 EVENTS，device 无法启动） | 已修正：T8 修改 `apps/iotctl/internal/natsinit`（`Streams` 增加 `TasksStream` 与 `EventsStream(0..P-1)`，分区数与 MaxBytes 取自 iotctl 配置，`Status` 同步校验）、`configs/iotctl/dev.yaml` 与 `docs/ops/iotctl.md`，验收「全新 `make up` 后 `iotctl nats status` 列出 TASKS 与 `EVENTS_0..7`」；第 16 节与 T1 写明 device 启动时 `VerifyStreams` 校验的流；EVENTS 的预建归属写入 D-N-21 |
   | IMPL-R2-2（任务清理组件归 T1，但终态钩子依赖 T2、T5 的仓储） | 已修正：采用 (a)，清理组件由 T5 在 `register_task.go` 中构造并作为组件返回，T1 只提供平台池与 leader 配置，registers 钩子可返回 `app.Component`；「任务清理后活动任务计数恢复、暂存行被删除」写入 T5 验收 |
   | IMPL-R2-3（`pkg/lro` 接口缺提交后回调、`Store` 构造与钩子注入、任务字段与列表） | 已修正：第 16 节补全 `NewStore(table, outbox, StoreOptions{OnTerminal, AfterTerminal})`（Runner、Cleaner、取消共用）、`Committed`、`Task` 的进度与时间字段；列表由服务的 data 层直接查询任务表；P-D5 验收增加「五条终态路径都在提交后调用 `AfterTerminal`，回滚时不调用」；导出的分片中止改在 `AfterTerminal` 中执行 |
   | IMPL-R2-4（SeaweedFS 不支持生命周期规则时的备选「定期清理」没有归属） | 部分采纳：P-D4 改为以实际行为确认 SeaweedFS 4.52 的生命周期支持并写入 0061；第 8.5 节写明两条规则是生产目标存储（云 S3 / OSS / COS、Ceph RGW 都支持）的部署前置条件，由部署配置并验证，SeaweedFS 只用于开发（ADR-0013 约定 8），不支持时只登记、开发环境接受残留。未采纳新建对象清理组件：正常失败与取消已由 `AfterTerminal` 显式中止分片上传，生产存储有生命周期，再建一套按库记录清理对象的组件与之重复 |
   | IMPL-R2-5（T2 的文件归属缺计数接口的测试、mock 与 go.mod 的连带修改） | 已修正：T2 归属改为 `server/register_internal*.go`（T6 只追加用例）、`internal/service/internal{,_test}.go`、`internal/biz/mock/mock_internal_count.go`；「允许的连带修改」放行因引入工作区内已有模块（含 `protocol`）修改 go.mod |
   | IMPL-R2-6（P-D4 未列 `pkg/testutil/images.go`） | 已修正：P-D4 归属加入该文件，新增 `SeaweedFSImage = "chrislusf/seaweedfs:4.52"` |
   | IMPL-R2-8（`pagination.Codec.Resolve` 会把 `ResolveDeviceTargets` 的页大小改为 20 / 500） | 已修正：P-D2 交付 `pagination.WithPageSizeLimits(def, max)`，归属加入 `pkg/pagination/pagination.go`，验收「`page_size=0` 取 1000、1000 不被截断」；第 6.11 节与 T6 验收同步 |

3. 第 3 轮定向复核（针对第 2 轮修正，12 条发现，均为 major）后修订设计、ADR-0036、proto 注释与规范，逐条处理如下（重复项合并为 9 项；12 条采纳、0 条部分采纳、0 条不采纳）。proto 只改注释（`buf breaking` 相对 a36e38f 与 d932fd3 均兼容）；附录 A 新增 D-N-26；P-D5 增加 `mq_outbox` 的部分索引：

   | 发现 | 处理 |
   |---|---|
   | R3-evt-sec-1、R3-api-data-2、R3-consistency-3（每副本合计 4 个的昂贵查询名额先到先得、超出即拒，两个租户的慢查询即可使其他租户的列表、设备集合解析与导出被拒；导出遇到 `RATE_LIMITED` 的语义未定；`pkg/ratelimit` 没有并发限制器，依赖的指标序列不存在） | 已修正：去掉总名额。DSL 列表与计数、`ResolveDeviceTargets` 改用独立的查询池（`query_db.max_conns` 8），池满时按到达顺序等待（pgxpool 的获取信号量为 FIFO），等待受请求截止时间约束、不拒绝；只保留每副本每租户 2 个的并发上限（`query.concurrency_per_tenant`，北向列表与设备集合解析分别计数），只有本租户超出才返回 `RATE_LIMITED`。导出的计数与分页读取在 `device-task-export` 的步骤内执行，并发由该 durable 限定、计入消费者的连接预算，不占查询池与按租户名额，不会因其他租户返回 `RATE_LIMITED`。业务池改为 16（消费者至多 11，北向点查询与写操作至少 5）；第 12 节按 Little 定律核算查询池（正常负载每副本约 5 个并发，8 个连接约 1.5 倍余量）并重算连接预算（2 副本合计约 78）。并发计数由 device 在 `internal/data/querylimit.go` 自建（T1），指标改为 `iot_device_query_rejections_total{op}`，删除「用 `pkg/ratelimit`」与 `iot_ratelimit_requests_total{limiter="device_query…"}`；`ResolveDeviceTargets` 的调用方超时改为 5s，语句超时 3s，internal-latency SLI 只统计三个点查询方法。D16、第 5.5.5、6.9、6.11、9.2、9.6、9.7、11、12、13、14、15、16 节与 errors.proto、internal_service.proto 注释同步；T2、T5、T6 与第 17 节增加「两个租户持续发出慢查询时，第三个租户的列表与计数、导出、`ResolveDeviceTargets` 都成功」。未按条件区分「昂贵」与「便宜」查询（R3-api-data-2 建议③）：是否走索引由规划器决定，按 DSL 静态分类不可靠；去掉总名额后，不带过滤的列表也只会排队、不会因全平台名额被拒 |
   | R3-evt-sec-2（优先探测与优先积压统计只能扫完整个普通积压，积压越大 relay 越慢） | 已修正：P-D5 在 `mq_outbox` 上增加部分索引 `idx_mq_outbox_subject_id (subject, id) WHERE published_at IS NULL AND dead_at IS NULL`（只加索引、不改列，由 `outbox.SchemaUp` 幂等建立），优先探测按每个优先 subject 做一次索引范围扫描，年龄统计同样走该索引；第 10 节「总量」改为按设计的产出速率估算积压（数十万至百万级）并写明每条记录多一次索引插入的代价；P-D5 验收增加「普通积压不少于 50 万条时单次优先探测走该索引（附 EXPLAIN），探测耗时、优先记录发布延迟与 relay 吞吐记入改动记录」；ADR-0036 约定 9、第 16 节同步 |
   | R3-api-data-1、R3-consistency-1（收尾与取消标记的配合未定义：取消触发的收尾会反复排入；收尾中再取消会改写真实结果并写「已取消」审计；取消路径上由谁把剩余行标为 `NOT_PROCESSED`，设计、ADR 与 P-D5 验收三处矛盾） | 已修正：采用推荐写法。普通步骤看到取消标记时框架不调用 `Apply`，只写 `pending_state=canceled` 并排入收尾；收尾步骤只核对状态与步骤号、不检查取消标记，`Apply` 结束后一律置为 `pending_state`，因此恰好执行一次；导入的收尾步骤负责把仍为 pending 的行计为 `NOT_PROCESSED`（写入 `failures.csv` 并累计进 `failed_count`），配额不足时步骤只标记本批行。`RequestCancel` 遇到 `pending_state` 非空的任务不修改任务、返回 changed=false：目标为 CANCELED 时服务返回当前任务，目标为 SUCCEEDED / FAILED 时返回 `DEVICE_TASK_FINISHED`（metadata `state` 为目标终态），都不写审计。ADR-0036 约定 3、4、5 与确认方式，设计第 6.8、6.10、7.2、9.6、9.7、16、17 节，P-D5、T5 验收，errors.proto 与 `CancelDeviceImportTask` 注释同步；P-D5 增加「由取消触发的收尾恰好执行一次后到达 CANCELED」「收尾中（目标 FAILED）再次取消，终态仍为 FAILED 且没有审计」，T5 增加「取消后 `failed_count` 含 `NOT_PROCESSED` 行」 |
   | R3-impl-1（生产存储的生命周期规则没有归属与验收；第 8.5 节「只有进程崩溃的残留依赖生命周期」说窄了） | 已修正：附录 A 新增 D-N-26（P5 生产部署为 `iot-exports` 配置两条规则，在目标存储上实测规则确实执行，并为 `iot-exports` 的对象量或容量设置告警）；第 8.5 节首段改为列出正常运行时就依赖生命周期删除的对象（结果文件、未被引用的上传对象、排队中被取消的任务的源文件、未记入检查点的分片上传与崩溃残留），`AfterTerminal` 只中止已记入检查点的分片上传；第 6.9 节同步；第 2.4 节 P5 增加 D-N-26 |
   | R3-consistency-2（`wireCtx` 字段缺 envelope、oss、NATS、内部池等，T2～T6 只能改 T1 独占的 `wire.go`；`infra.go` 漏内部池；共享指标没有归属，T6 没有指标文件） | 已修正：第 16 节列全 `wireCtx` 字段（四个池的 Transactor、envelope、对象存储客户端、NATS 连接、部门展开器、限流器、按租户的查询并发、clock、idgen、leader 配置），`infra.go` 补查询池与内部池；第 19 节并行约束增加「装配的接缝」；配额拒绝、查询超时与查询并发拒绝三个共用指标由 T1 的 `metrics.go` 定义并预置全部标签组合，后续任务只调用；T6 的文件归属增加 `internal/data/metrics_internal.go`；第 15 节同步 |
   | R3-consistency-4（P-D5 的独占文件不含注册 outbox 指标的 `pkg/mq/metrics.go`；MQ-40、MQ-43 与 mq 指标表没有同步优先发布） | 已修正：P-D5 的文件归属增加 `pkg/mq/metrics.go`（及其测试）、`pkg/mq/outbox/schema/up.sql` 与 `outbox_integration_test.go`；本次修订 messaging-nats.md：MQ-40 允许配置优先 subject 并写明索引，MQ-43 写明跨 subject 不再按记录 ID 有序、消费者按 revision / version 合并，指标表登记 `iot_mq_outbox_priority_lag_seconds{svc}`；设计附录 B 增加该行 |
   | R3-consistency-5（`DeviceGroupService` 服务注释仍写「没有下游需要」） | 已修正：改为「P1 不发布分组变化的领域事件；分组成员与条件变化的通知随设计文档附录 A D-N-25 以兼容新增的方式提供」，重新生成 OpenAPI；第 2 轮 REQ-R2-2 行补记该文件 |
   | R3-consistency-6（`CreateDevice` 与 `DEVICE_DEPARTMENT_INVALID` 注释仍写「范围不是全部数据却未指定部门」即报错；PG 规范示例的 `org_id` COMMENT 仍写「只有全部数据范围可见」） | 已修正：两处注释改为「数据范围为部门类（本部门、本部门及下级、自定义）却未指定部门」并注明全部数据与本人范围可以不指定，`make proto` 重新生成 `docs/api/error-codes.md`；PG 规范示例的 COMMENT 改为「为空表示只有全部数据范围与本人范围的创建者可见」，设计附录 B 同步 |
   | R3-consistency-7（iam 第 14 节 data-api 剩余风险没有 `iot.evt.>`，也没有 `device.deleted` 与状态事件的伪造后果） | 已修正：iam.md 该条改为与 messaging-nats.md 第 13 节一致：重放权为 `dom.>`、`audit.>`、`iot.evt.>`（拒绝四个 core 广播），列出伪造 `access_revoked`（踢线并抬高水位，回源后由权威结果纠偏并告警）、`device.deleted`（P4 参与方先向 device 核实，D-N-5）与 `iot.evt.*.status.*`（租户一致性校验、按 epoch 合并、`IotDeviceStatusStaleSpike`）的后果与对策；设计附录 B 增加该行 |

4. 同步修订的文档比计划第 1.2 节列出的多：协议 §2.7.1、§2.7.2（指纹由 pki 按 `deviceId` 绑定，评审 REQ-R2-1）与 §7.3（设备上报标签的 DSL 字段）；总体设计 §5.6「上线」第 4 步与 §6 的 DSL 示例；API-61 的示例；PG-17；`docs/design/product.md`（device 任务编号与 `DeviceCounter` 切换移到 T8）与 `docs/design/iam.md`（§3 指向 `pkg/lro`，第 14 节 data-api 剩余风险）；第 3 轮复核另修订 messaging-nats.md 的 MQ-40、MQ-43 与 mq 指标表。全部修订以设计附录 B 为准。
5. 计划第 1.4 节的契约规模以三轮评审后的结果为准（第 3 轮只改注释）：对外 4 个服务共 29 个 RPC，`InternalService` 4 个 RPC，`DeviceErrorReason` 15 个，审计摘要 5 个；后续任务为 5 个前置任务 + 8 个 device 任务，编号 0058～0070（计划第 1.2 节「不做」中的 0058～0069 以此为准）。
6. 计划第 1.6 节的人工核对之外，本次按提交要求执行了完整的 `make ci`（第 2.3 节）。

### 2.3 验证结果

工作目录：主工作树 `main`（提交前，改动未提交）。

| 命令 | 结果 |
|---|---|
| `make ci`（lint、docs-lint、test、test-scripts、cover-check、cover-diff、secrets） | 通过（退出码 0）。golangci-lint 10 个模块 0 个问题；buf lint / format、api-linter 通过，reason 全局唯一且 `docs/api/error-codes.md` 与 proto 一致；模块架构约束、actionlint、各模块 `tidy -diff` 通过；markdownlint 203 个文件 0 个问题，Mermaid 288 个图（152 个文件）渲染通过，改动记录与 ADR 命名检查通过；全部模块 `-race -shuffle` 单测通过（api 模块含 `TestEventSamples`，覆盖率 75.0%）；`check-change-record.sh` 自测 17 项通过；覆盖率门禁 pkg 96.39%、protocol 98.49%、apigw biz 98.99%、iam biz 98.26%、product biz 95.40%；cover-diff 报告「相对 main 没有可统计的变更语句」（本次只有生成代码、测试代码与文档）；gitleaks 未发现泄漏 |
| `make proto` | 通过：reason 全局唯一（97 个）；执行前后 `api/gen` 与 `docs/api/error-codes.md` 的 SHA-256 完全一致 |
| `make lint-breaking`（对比 `main`） | 通过（只新增文件，已有 proto 未改动） |
| 补全本记录后重跑 `make docs-lint` | 通过（markdownlint 0 个问题，Mermaid 288 个图渲染通过） |
| 第 3 轮复核：`make proto` 两次 | 通过：reason 全局唯一（97 个），重新生成 `docs/api/error-codes.md` 与 device 的 Go / OpenAPI 注释；两次执行后 `api/gen` 与 `docs/api/error-codes.md` 的 SHA-256 一致 |
| 第 3 轮复核：`make lint-proto` | 通过（buf lint / format、api-linter，reason 唯一且错误码文档与 proto 一致） |
| 第 3 轮复核：`make lint-breaking`（对比 `main`，即 d932fd3）与 `buf breaking --against '../.git#ref=a36e38f,subdir=api'`（0057 之前的 main） | 均通过（只改注释） |
| 第 3 轮复核：`cd api && go build ./... && go vet ./... && go test ./...` | 通过（含 `TestEventSamples`） |
| 第 3 轮复核：`make docs-lint` | 通过（markdownlint 203 个文件 0 个问题，Mermaid 288 个图渲染通过，改动记录与 ADR 命名检查通过） |
| 第 3 轮修订后：`make ci` | 通过（退出码 0）。golangci-lint 10 个模块 0 个问题；buf lint / format、api-linter 通过，reason 全局唯一且错误码文档与 proto 一致；模块架构约束、actionlint、各模块 `tidy -diff` 通过；markdownlint 203 个文件 0 个问题，Mermaid 288 个图（152 个文件）渲染通过；全部模块 `-race -shuffle` 单测通过（api 模块覆盖率 75.0%）；`check-change-record.sh` 自测 17 项通过；覆盖率门禁 pkg 96.41%、protocol 98.49%、apigw biz 98.99%、iam biz 98.26%、product biz 95.40%；cover-diff 报告相对 main 没有可统计的变更语句；gitleaks 未发现泄漏 |

人工核对（计划第 1.6 节）：33 个 RPC 都有 `auth` 与显式 `principal_types`；变更方法与签发下载、上传地址的方法 `audit: true`；有副作用的方法带 `request_id`（第 2 轮补齐 5 个）；内部方法为 `internal: true` + SERVICE 且没有 HTTP 映射；repeated 与 map 有上限；返回明文密钥或预签名 URL 的 9 个字段都标注 `SENSITIVITY_SECRET`（`Device` 与任务资源不含密钥与 URL，URL 只出现在签发上传地址与两个签发下载地址的响应中）；权限码清单与设计第 9.4 节一致。

未执行：`make check-generated`（改动未提交时按预期报「存在未提交的生成文件」，提交后由 CI 执行）；`make test-integration`（本次没有 data 层代码）。

### 2.4 遗留问题与后续事项

| 对象 | 事项 |
|---|---|
| 前置任务 P-D1（0058） | iam 改用 `pkg/authz.NewCallerAuthorizer` 与 `pkg/dekstore`（product P-N-7，设计 D21） |
| 前置任务 P-D2（0059） | 列表辅助公共包 `pkg/listing`、`pkg/aip`、`pkg/db` 与 `pkg/pagination` 的扩展，iam、product 改用；biz 禁止清单（product P-N-6，设计 D20） |
| 前置任务 P-D3（0060） | `protocol/dsl`、`protocol/identity`、`protocol/tag` 与 fuzz |
| 前置任务 P-D4（0061） | `pkg/oss`、`testutil.StartSeaweedFS`、`crypto.RandomBase62`、`iot-exports` 生命周期规则与 SeaweedFS 实测 |
| 前置任务 P-D5（0062） | `pkg/lro`（ADR-0036，收尾不检查取消标记、`pending_state` 写入后不再改变）与 `pkg/mq/outbox` 的优先发布（`(subject, id)` 部分索引、`pkg/mq/metrics.go` 中的优先积压指标） |
| T1～T8（0063～0070） | 见设计第 19 节：T1 骨架与全部表结构，T2 设备、凭证、DSL 列表与计数接口，T3 `device-dom-product` 与 `device-status`，T4 分组，T5 导入导出任务，T6 认证上下文、设备集合与设备身份，T7 apigw 接入与 iam 目录，T8 部署、product 计数切换、可观测与 e2e；如有其他改动先占用编号则整体顺延 |
| 跨服务（附录 A） | P1：D-N-19（pki 签发前核对与指纹绑定）；P2：D-N-1（connector 认证上下文、吊销水位与踢线）、D-N-2（在线调试注入）、D-N-3（任务推送）、D-N-16（状态批量写入与扩缩，压测后定）、D-N-21（状态事件发布权）、D-N-23（X.509 连接时的指纹核对）；P3 / P4：D-N-25（分组与属性变化通知）；P4：D-N-4、D-N-5、D-N-6、D-N-7、D-N-8、D-N-9、D-N-10、D-N-11、D-N-12、D-N-14、D-N-20、D-N-24；P5：D-N-15、D-N-17、D-N-18、D-N-26（生产存储 `iot-exports` 的生命周期配置与实测）；P6：D-N-13；P8 / P9：D-N-22 |
| 所有者决定 | ADR-0035、ADR-0036 保持「提议」；设计第 20 节 Q1、Q2（对应两份 ADR）、Q4（P3 设计前）待所有者决定，Q3、Q5、Q6、Q9、Q11、Q12 待评审；Q8、Q14 由 T2、T8 决定，Q13、Q15 待 P5；ADR 被否决时由设计收尾记录回退规范中的对应文字（MQ-19 第四项例外等） |
| product | `RevealProductSecret` 请求缺少 API-80 要求的 `request_id`（第 2 轮评审 API-R2-5 发现），以兼容新增的方式补上，另立 product 的改动记录处理 |
| 状态 | 已完成（设计与契约已按第 1、2 轮评审与第 3 轮定向复核修订，proto 与事件契约冻结，待所有者决定） |
