# device 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/device`（部署单元：1 个，`device serve`；一次性子命令 `migrate`；P1 没有运维子命令） |
| 负责人 | device 设计者（P1） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | P1 部分已实现（第 19.1 节），按第 1、2 轮评审与第 3 轮定向复核修订，见第 21 节；P2 部分（G11～G13、D25～D28）**待评审**；ADR-0035、ADR-0036 已接受；第 20 节中 P2 的问题（Q16～Q20）已决定，其余待评审与所有者决定 |
| 日期 | 2026-12-07（P1）；2026-12-24（P2：在线调试注入、真实状态流量、任务状态推送、新的内部调用方） |
| 实施阶段 | P1「device 核心」；P2 交付 G11～G13（第 19.2 节）；第 3 节逐项标注 P1 实现、P1 冻结契约与后移到 P2、P4、P5、P6、P7、P9 的部分 |
| 关联 ADR | [ADR-0035 设备认证上下文的分发、缓存失效广播与踢线](../adr/0035-device-auth-context-distribution-and-revocation.md)（新增，已接受）；[ADR-0036 长任务与导入导出框架](../adr/0036-long-running-task-framework.md)（新增，已接受）；依据：ADR-0006（PG 分库与 RLS）、ADR-0008（提交点与 epoch）、ADR-0010（UUIDv7）、ADR-0013（S3 对象存储）、ADR-0014（类 Alink 协议，校验器在 `protocol`）、ADR-0026（core 订阅广播的受控例外）、ADR-0027（服务身份调用）、ADR-0028（审计管道）、ADR-0029（GORM）、ADR-0033（产品配置的下游缓存）、ADR-0034（全局业务键路由表；本设计不为 device 建路由表，见 D2）（索引见 [ADR 索引](../adr/README.md)） |
| 关联改动记录 | [0057 P1 device 设计与契约](../0057-device-design-and-contracts.md)；实现：0058～0069、0075，见第 19.1 节；[0118 device 的 P2 修订设计](../0118-device-p2-revision-design.md)，任务见第 19.2 节 |
| 上游设计 | [总体设计](../architecture/platform-design.md) §2、§5.1、§5.5、§5.6、§6「device」、§10 P1；[P2 数据面共享契约](data-plane.md)（下文称「共享契约」）§5.13、§6.4、§8.1、§11.1、§13、§16；[processor 设计](processor.md) §6.9；[script 设计](script.md) §7.1；[push 设计](push.md) §5、§9.3；[data 设计](data.md) §6.6、§6.8；[设备协议](../protocol/device-protocol-v1.md) §2、§4.5、§7.3、§11.1、§11.4、§11.7、§14.5；[product 设计](product.md) §6.3、§6.5、附录 A P-N-1、P-N-2、P-N-6、P-N-7、P-N-11、P-N-12；[iam 设计](iam.md) §8.4、§8.6、§9.2、§9.5、附录 A N-13；[apigw 设计](apigw.md) §8.2、D10 |

> **P3 增量设计。** 分组、属性、设备范围与授权复核见 [P3 接入设计](p3-integration.md) §4。Q4、D-N-8、D-N-25、D-N-28 的交付范围见[需求追溯](p3.md#4-需求追溯)。

[0248](../0248-p3-scope.md) 在租户事务中最后锁定 `device_scope_clock`。设备、分组和静态关系的每次实际变化都写入 `device_scope_change`，并在同一事务登记失效提示。广播允许丢失和乱序。rule 通过 [目录客户端](../../pkg/deviceclient/rule_scope.go) 先读三段快照，再追赶完整事务。签名游标从首次签发起最多使用 15 分钟，翻页不续期。水位回退、序号断裂或起点过旧都要求重建目录。

`scope.change_retention` 默认 168 小时，配置不可低于该值。清理按租户逐批处理，每批最多 500 个连续序号。领导者 `security-sample.device` 在 UTC 分钟结束 30 秒后采集 MQTT 窗口，每五分钟向 IAM 批查[租户有效限额](p4-quota.md#14-事件)与实际设备数比较。限额缺失时跳过该租户的配额样本。QT-4 切换前，创建和导入仍使用 `quota.devices_per_tenant`。

原始窗口保留至少 7 天，规范样本保留至少 30 天。`device_security_source` 按租户和启动实例保留未确认退场的最近窗口终点。只在显式退场且连续 5 个完整零桶得到验证时撤销参与记录。漏报及首次重入不能推导恢复。未确认退场的失联实例持续标记覆盖不完整，须核实原实例确已停止并对账，不能直接用另一实例的低值覆盖。通过 `iot_device_security_windows_total` 的 `complete`、`incomplete` 区分完整和缺失窗口，结合 `audit.device.security.collected` 核查失败轮次。

## 1. 背景

- **业务场景**：设备是产品的实例。租户在某个产品下登记设备（`deviceName` 在产品内唯一），平台为每台设备生成 `deviceSecret`；设备用它签名连接平台（协议 §2.4）。用户在控制台按产品、标签、状态等条件检索设备，把设备组织成静态或动态分组，用于批量运维与 Job 目标；产线批量登记设备时用 CSV 导入，运营人员导出设备清单。device 管理这些注册信息、凭证、标签与分组，并把设备的认证上下文、在线状态与「条件 → 设备集合」提供给 connector、processor、data、command、ota（总体设计 §2、§6）。
- **现状与问题**：`services/device` 不存在；product 删除产品前查设备数用的是过渡实现（恒为 0，product D13）；`protocol` 只有 `tsl`、`topic`，没有检索 DSL 与设备身份校验；`pkg` 没有对象存储客户端与长任务框架。另有以下问题在文档与代码中没有答案：
  - 协议 §2.1 与 SEC-25 要求 `deviceSecret`「只在创建或重置时返回一次明文」，总体设计 §6 与 SEC-25 又要求支持「查看密钥（单独权限码 + 审计）」；返回明文的写方法在 apigw 不能回放首次结果（apigw D10）。
  - 规范示例把「禁用」与「在线 / 离线」放在同一个状态列；协议 §11.4 规定离线防抖由 processor 与 scheduler 完成，PG-62 与 MQ 消费者表却写「device 防抖后落库」。
  - connector 在认证时只知道 `{pk}.{dn}`，需要在租户未知时定位设备；禁用、重置密钥、删除后要让各 connector 副本的认证缓存立即失效并踢线，而 MQ-19 只允许 ADR 批准的广播。
  - 检索 DSL（API-61）只有一条示例，没有文法、字段、语义、SQL 编译方式与复杂度上限，示例中的字段名与资源字段不一致；固件版本字段的数据来自 P4 的 ota。
  - 导入导出要求异步任务（API-70～73）与 S3（ADR-0013 的 `pkg/oss` 未落地），iam 已约定由 device 先建立并复用（iam §3）。
  - 设备受部门数据范围约束（iam §8.4、product D15），device 是第一个落实该契约的服务。
  - 遗留：P-N-6（列表辅助的抽取）要求 device 设计前给出结论；P-N-7（iam 改用 `pkg/authz` 白名单与 `pkg/dekstore`）原定 device 设计开工前完成，尚未完成。
- **与其他服务的关系**：apigw 把北向 REST 转码到 device；device 经 `pkg/iamclient` 解析角色权限与展开部门，订阅权限变更广播；经 `pkg/productclient` 读取产品配置并订阅 `dom.product.product.changed`；消费 `dom.product.product.deleted`（产品墓碑）与 EVENTS 中的设备状态事件；product 调用 device 的设备计数接口；connector（P2）读取认证上下文并订阅设备变更广播；command、connector 的管理 API、data、push（P2）与 ota（P4）经内部接口把检索条件解析为设备集合或判断设备可见；device 把在线调试注入的模拟上行交给 processor（P2），把导入导出任务的状态推送给 push（P2）；审计经 AUDIT 流交给 iam。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 设备注册：单个创建与批量创建（≤ 500，原子）；`deviceId` 为 UUIDv7；`deviceName` 按协议 §2.1 校验、产品内唯一（只计未删除设备）；可在「开发中」与「已发布」的产品下创建；产品不存在、属于他租户或已有墓碑时拒绝；产品节点类型为直连、网关、子设备时允许，边缘、视频拒绝（第 6.1 节） | 协议 §2.1 的字符集与长度边界各一个用例；并发创建同名设备只有一个成功（`DEVICE_NAME_DUPLICATED`）；批量中任一项失败则全部不创建；五种节点类型各一个用例（边缘、视频返回 `DEVICE_NODE_TYPE_UNSUPPORTED`）；e2e 主线「建设备」经 apigw 通过 |
| G2 | 凭证：`deviceSecret` 为 32 位 `[A-Za-z0-9]`，`crypto/rand` 生成，信封加密落库；明文只在创建、批量创建、重置与查看的专用响应中出现；查看只允许用户主体、审计提交后返回；重置使旧值立即失效并递增凭证版本 | 库中只有密文；`Device` 的任何响应都不含密钥；查看密钥审计写入失败时不返回明文；应用主体查看被拒；重置后认证上下文返回新值与更大的 `credential_revision`，并发布 `device.changed` 与 `device.access_revoked` |
| G3 | 管理：详情、昵称、静态位置、用户标签（≤ 100 个）、所属部门的修改（PATCH + etag）；启用 / 禁用；软删除（名称可复用）；允许删除墓碑产品下的设备 | 每个 PATCH 字段一个用例；`sys_` 前缀的标签键被拒；禁用 / 启用 / 删除各自发布约定的事件（outbox 断言）；删除后同名可再创建且 `deviceId` 不同；产品已有墓碑时 `DeleteDevice` 成功，发布 `device.deleted`（`CAUSE_USER`）与 `access_revoked`，用量减 1，保留设备计数不再增长（T3）；删除后设备行不再有密文、所在静态分组的 `member_count` 减 1 |
| G4 | 状态：管理状态、激活时间与连接状态分开存储，对外合成 5 态；`device-status` 按 epoch 合并状态事件；激活时间与合并结果解耦，取已处理的状态事件中最早的事件时间；不做防抖 | 乱序、重复、同 epoch 内 ONLINE / SLEEPING / OFFLINE 的各种到达顺序，最终状态与「按 epoch、同 epoch 内按 ONLINE < SLEEPING < OFFLINE」一致（表驱动 + 并发用例）；同 epoch 的 OFFLINE 先到、ONLINE 后到时状态为离线且激活时间非空；状态事件与删除设备并发时不留下连接状态行；状态更新不改变设备 etag |
| G5 | 检索与分组：`protocol/dsl` 解析 AIP-160 子集；设备列表、动态分组、导出与设备集合解析使用同一 DSL 与字段白名单；静态分组成员维护；动态分组查询时求值 | 第 5.5 节每条文法与语义规则一个用例；`state` 的 5 个取值 × `=` / `!=` 的 golden SQL；`protocol/dsl` fuzz（解析不 panic、规范输出是不动点）；SQL 编译 fuzz（生成的 SQL 只由固定片段组成，参数个数与值个数一致）；DSL 示例 `product_key="x" AND tags.region="sh" AND state=STATE_ONLINE` 的列表结果正确；大表查询附 EXPLAIN（PG-37） |
| G6 | 异步导入导出：`deviceImportTasks` 与 `deviceExportTasks` 任务资源（Get、List、`:cancel`、签发下载地址）；CSV 经预签名 URL 上传与下载；导入按行部分成功并给出失败明细；导出分步写入分片上传；进程崩溃后从检查点继续，不重复建设备；任务只对创建者与全部数据范围的调用方可见 | P1 验收「导入任务」：e2e 导入 1000 行（含文件内重名、与已有设备重名、非法行）后状态 SUCCEEDED、成功数与失败明细正确；集成测试在任意步骤之间杀掉执行者后结果不变；取消请求提交后不再创建设备；导出文件不含密钥、公式转义可往返；低数据范围的用户读取、取消或下载他人的任务返回 `*_TASK_NOT_FOUND` |
| G7 | 产品协作：交付 `CountProductDevices`（T2）并在部署 device 的同一提交中替换 product 的 `DeviceCounter`（T8，P-N-1）；`device-dom-product` 核实后写产品墓碑、只清理竞态窗口内的设备（P-N-2）；接入 `pkg/productclient` | product 删除仍有设备的产品返回 `PRODUCT_HAS_DEVICES`，device 不可达返回 `UNAVAILABLE`，到达 device 的主体是 SERVICE(product)；并发「建设备 / 处理删除事件」后没有挂在已删除产品下的新设备；早于窗口的设备不被删除并告警；对仍存在的产品伪造的删除事件不产生墓碑、进入 DLQ |
| G8 | 下游契约：认证上下文（connector，P2 调用）、设备集合解析（command、data，P2 调用）、设备身份（pki，P1 调用）三个内部接口实现并冻结；`dom.device.device.changed` 广播、`dom.device.device.access_revoked`、`dom.device.device.deleted` | 内部接口 P99 < 20ms（认证上下文不含冷启动的 DEK 解包；设备集合解析按单页计、不含查询池排队；T6 以延迟测量记入改动记录，P5 压测确认）；每类写操作在同一事务内写出约定事件（outbox 断言）；TEST-37 样例 |
| G9 | 安全与多租户：全部租户表 RLS；设备受部门数据范围约束，BOLA 统一 `*_NOT_FOUND`；全部变更审计；服务主体按调用方白名单（N-13） | 越权矩阵覆盖全部对外 RPC × 主体类型 × 有无权限码 × 他租户资源 × 数据范围（ALL / 本部门及下级 / 本部门 / 自定义 / 本人）；写操作的 BOLA 用例断言属主数据、revision、outbox 都不变。按任务分配：T2 设备与批量查看密钥，T4 分组与成员可见性，T5 任务可见性与导出的范围快照，T6 设备集合与设备身份的范围快照（第 19 节） |
| G10 | 接入与运维：apigw 后端登记、iam 菜单与角色模板登记；指标、追踪、日志、看板、告警、SLO、runbook；compose 部署与 e2e | `make up` 后经 apigw 走通 e2e；`iot-device` 看板与告警规则测试通过；NATS 日志中 device 连接的 `Permissions Violation` 为 0 |
| G11 | 在线调试注入（P2）：有权限的用户或应用以设备身份注入一条模拟上行，得到 mid，按 mid 看到处理结果；模拟数据不写入时序库与最新值，不改变指令与设备状态。脚本执行与真实上行共用熔断与名额，不在隔离范围内（第 14 节已知缺口） | e2e：注入合法属性后，`GetMessageTrace` 与 `ListMessageLogs` 返回 `simulated = true`、`code = 200`，push 收到同一 mid 的属性更新，最新值与原始数据不变；注入不符合物模型的报文得到对应的协议错误码；不允许的 Topic、他人的设备、已禁用的设备分别得到第 6.13 节的错误；每次注入有一条审计，审计写入失败时不注入；注入的 `up_raw` 解码出应答元素时，对应指令的状态不变（D-N-2） |
| G12 | 真实状态流量（P2）：`device-status` 承受 10 万设备的重连尖峰 | `p2-reconnect-storm`（到达约 3400 条/秒，device 2 个副本）中，最后一台重连后 60 秒内积压清空；PostgreSQL 停机 5 分钟后恢复，DLQ 为空，连接状态与最后一个事件一致 |
| G13 | 向 P2 的调用方与订阅方提供所需数据（P2）：连接状态的 `epoch`、不超过 10 万台时精确的在线设备数、设备集合解析的新调用方与 `device_name`、导入导出任务的实时状态 | `connectivity.epoch` 与 push 的 `StatusUpdate.epoch` 相同；第 5.5 节的在线数用例；登记的调用方放行、其余服务被拒；各种目标返回的 `device_name` 都等于设备名；任务的进度与终态在 5 秒内到达 push 的订阅方（D-N-3） |

## 3. 范围与非目标

### 3.1 总体设计 §6 device 职责的阶段归属

阶段以总体设计 §10 为准：P1「device 核心」= 注册 / 凭证 / 标签 / 分组 / 检索 DSL / 导入导出（`docs/0004-project-handoff.md` 的定义），P1 验收含「导入任务」与「数据权限、BOLA」；P4 是网关子设备、影子、远程配置、NTP、文件、证书轮换 / JITP / CA 注册、动态注册、Jobs、OTA、配额与租户注销，设计见 [P4 总览](p4.md)。

| §6 职责 | 归属 | 说明（推迟项的落地与验收见附录 A） |
|---|---|---|
| 增删改查与批量创建 | **P1 实现** | 第 6.1、6.2 节 |
| 导入导出（异步） | **P1 实现** | 第 6.8、6.9 节；任务状态推送到 push（API-73）为 **P2**，见第 6.14 节（D-N-3） |
| 启用 / 禁用 | **P1 实现**（状态、审计与事件）；踢线由 connector 执行（P2，ADR-0035） | 第 6.4 节；P1 没有在线连接，事件契约在 P1 冻结 |
| 删除后的跨服务清理 | **P1 实现**软删除 + 墓碑 + `dom.device.device.deleted`；各服务清理回执与物理清理为 **P4**，见[清理与注销](p4-purge.md) | 第 6.4 节；D-N-5 |
| 密钥查看 / 重置（记审计） | **P1 实现** | 第 6.3 节 |
| 详情、昵称、位置、标签 | **P1 实现**（用户标签）；设备上报标签 `deviceinfo/*` 为 **P2 冻结格式、P4 实现** | 第 5.4 节；D-N-4，[设备数据与文件](p4-device-ops.md)第 5.7 节 |
| 检索 DSL（同时用于动态分组和 Job 目标） | **P1 实现**；字段 `firmware_version` 在 **P4** 由 device 消费 ota 的模块变化记录写入，见 [OTA 设计](ota.md)第 6.10 节 | 第 5.5 节；D-N-6 |
| 静态 / 动态分组 | **P1 实现** | 第 5.6 节；资源授权 `device.iot/DeviceGroup` 随 iam P4（D-N-12） |
| 拓扑（网关子设备） | **P4** | 协议第 9 章；归属存于设备行的 `gateway_id`，不另建表，见[网关与子设备](p4-gateway.md)（D-N-7） |
| 影子（version 乐观锁、delta、上线补发） | **P4**，规则写影子动作随完整能力交付，见 Q4 | D-N-8，[设备数据与文件](p4-device-ops.md)第 5.1～5.3 节 |
| 远程配置、设备文件 | **P4** | D-N-9，[设备数据与文件](p4-device-ops.md)第 5.4～5.6 节 |
| 在线调试注入 | **P2 实现**（没有 processor 时注入没有效果） | 第 6.13 节；D-N-2 |
| 动态注册（HTTPS 与 MQTT） | **P4**；P1 保存激活时间（6601 判定依据），product 已交付 `VerifyProductSignature`。设计见[设备凭据](p4-credentials.md)第 5 节 | D-N-10 |
| JITP 设备侧（connector 经内部接口建设备，指纹由 pki 绑定，协议 §2.7.2） | **P4**，见[设备凭据](p4-credentials.md)第 7 节 | D-N-20；兑现 product 附录 A P-N-12 中「JITP 运行链路」的 device 部分 |
| 设备证书签发前的身份核对（pki） | **P1 冻结契约并实现**（T6，`ResolveDeviceIdentity`）；pki 在 P1 接入，证书指纹由 pki 绑定到 `deviceId`；connector 连接时按指纹核对绑定的 `deviceId` 为 **P2**；设备发起的证书轮换为 **P4**，见[设备凭据](p4-credentials.md)第 8 节 | 第 6.12 节；D-N-19、D-N-23、D-N-24 |
| 认证上下文内部 API | **P1 冻结契约并实现**（T6）；调用方 connector 在 P2 接入，缓存客户端 `pkg/deviceclient` 随 connector 前置任务交付 | 第 6.7 节；ADR-0035；D-N-1 |
| 状态落库（总体设计 §5.6 第 4 步，按附录 B 修订为「按 epoch 合并后落库」） | **P1 实现**消费者与表结构（合成事件测试）；真实事件随 **P2** processor 产出，消费参数按真实流量调整，并改为批量写入（D-N-16） | 第 6.6、12 节 |
| 设备集合解析（data-api TD-23、Jobs、OTA 的目标） | **P1 冻结契约并实现**（T6）；P2 接入 command、connector、data、push，ota 在 P4 接入 | 第 6.11 节 |
| 分组成员与设备属性变化的下游通知（持续型 Job、以分组为目标的告警、按范围的数据转发） | **P3 / P4**，与 command、alarm、rule 的设计对接。持续型 Job 的消费为 P4，见 [Jobs 设计](p4-jobs.md)第 5.10 节 | D-N-25 |
| 产品设备计数（P-N-1）、产品墓碑（P-N-2） | **P1 实现**（T2、T3） | 第 6.5 节 |
| 配额 | P1 部署级配额（D16）；**P4** 起设备数、免预注册的产品设备数、网关子设备数与文件存储按套餐和租户覆盖值限制，见[配额与计量](p4-quota.md) | D-N-11 |
| 休眠态 | 表结构与合成规则 **P1** 支持 `sleeping`；LwM2M 队列模式的产出为 **P6** | D-N-13 |

### 3.2 非目标

| 能力 | 处理 | 理由 |
|---|---|---|
| 离线防抖 | 不做：device 只按 epoch 合并已防抖的状态事件 | 协议 §11.4、§14.5：防抖由 processor 托管给 scheduler；PG-62 与 MQ 消费者表的措辞随本设计改正（附录 B） |
| 设备日志（`thing/log/post`）的存储 | 不做：归 data（TDengine），P4 实现，见 [P4 数据面](p4-dataplane.md)第 9 节 | PG-07 禁止时序数据进 PG；协议 §7.4 |
| 设备轨迹与电子围栏 | 不做：device 只保存静态位置；轨迹（`loc` 事件）与围栏归 asset（P7） | SEC-122 的轨迹类敏感个人信息不在 device 存储 |
| 资源授权（数据范围之外的白名单补充） | **P4**，见 [P4 IAM 设计](p4-iam.md)第 5.7 节 | iam P1 只冻结模型 |
| 视频、边缘设备的登记与资产绑定 | **P9 / P8 / P7**；P1 的设备接口拒绝在边缘、视频类型的产品下建设备（`DEVICE_NODE_TYPE_UNSUPPORTED`） | 登记规则随 video、edge 设计确定（D-N-22） |
| 设备证书签发与指纹 | 归 pki（P1 基础）；device 不存证书，只提供身份核对接口；连接时的指纹核对归 connector（P2） | 第 6.12 节；D-N-19、D-N-23 |
| 租户停用的级联拒绝 | 不做：connector 与 apigw 处理；device 在 P4 随租户注销清理（[清理与注销](p4-purge.md)第 7.3 节） | 总体设计 §5.10 |
| XLSX 导入导出 | **不做**，只支持 CSV（D-N-14） | 不引入新依赖（excelize）与压缩包解析面（SEC-62）；CSV 满足导入任务验收 |
| 批量删除、批量修改标签 | 不做（P1）；需要时以兼容新增的自定义方法提供 | 没有验收需求 |
| 在线调试中模拟下线、应答、固件进度等上行，或以网关身份打包上报 | 不做：只允许第 6.13 节列出的 Topic | 共享契约 §5.13：连接状态与指令状态只由真实上行改变；下行调试使用 command 的单设备指令（真实下发） |
| 注入接口同步返回处理结果 | 不做：返回 mid，结果由 data 与 push 提供（第 6.13 节） | processor 异步处理；`msg_log` 与实时推送已包含结论与取值，不为一个调试接口增加应答通道 |
| Helm 生产部署 | P5 | 0088 已提供服务模板，P5 集成全量依赖并演练 |

## 4. 架构

```mermaid
flowchart LR
  subgraph callers["调用方"]
    GW["apigw（REST 转码、用户 / 应用主体令牌）"]
    PR["product（删除产品前计数）"]
    DN["connector（P2，认证上下文）<br/>command、connector、data、push（P2）、ota（P4）（设备集合）<br/>pki（P1，设备身份）"]
  end
  subgraph device["services/device（device serve）"]
    direction TB
    SRV["service 传输层<br/>DeviceService · DeviceGroupService · DeviceImportTaskService · DeviceExportTaskService · InternalService"]
    BIZ["biz 领域层<br/>设备与凭证 · 状态合成 · 数据范围 · 分组 · 检索字段白名单（protocol/dsl）· 导入导出步骤 · 在线调试注入（protocol/topic）· 配额"]
    DATA["data 数据层<br/>GORM 仓储 · DSL → SQL 编译 · outbox / 审计 · DEKStore · deviceSecret 加解密 · 任务表（pkg/lro）· 对象存储（pkg/oss）"]
    BG["后台组件<br/>outbox relay（leader outbox.device）· iam 权限广播 · 产品缓存广播<br/>device-status · device-dom-product · device-task-import / export · 任务清理（leader）"]
    SRV --> BIZ
    DATA --> BIZ
    BG --> DATA
  end
  subgraph deps["依赖"]
    PG[("PostgreSQL iot_device")]
    BUS[["NATS JetStream DOMAIN / AUDIT / TASKS / EVENTS_p / UPLINK_p"]]
    IAM["iam InternalService（角色权限、部门展开）"]
    PROD["product InternalService（产品配置）"]
    S3[("S3 iot-exports")]
    KMS["KMS / OpenBao Transit"]
  end
  GW -->|"gRPC + apigw 签发的内部主体令牌"| SRV
  PR -->|"CountProductDevices（SERVICE(product)）"| SRV
  DN -->|"InternalService（服务令牌，按调用方白名单）"| SRV
  DATA --> PG
  DATA --> KMS
  DATA --> S3
  BIZ -.->|"pkg/iamclient"| IAM
  BIZ -.->|"pkg/productclient（缓存）"| PROD
  BG -->|"outbox → dom.device.* / audit.device.* / task.device.*"| BUS
  DATA -->|"同步发布模拟上行 iot.up.p.sim（P2）"| BUS
  BG -.->|"core 发布 rt.tenant.task（P2）"| BUS
  BUS -->|"dom.product.product.deleted、iot.evt.*.status.>、task.device.>"| BG
  BUS -->|"core 订阅 dom.iam.permission.changed、dom.product.product.changed"| BG
  BUS -.->|"core 广播 dom.device.device.changed（每个 connector 副本，P2）"| DN
```

**组件说明**

| 组件 | 职责 | 部署单元 / 副本 | 备注 |
|---|---|---|---|
| service | proto ↔ 领域模型、update_mask 白名单、DSL 与 AIP-160 过滤、分页令牌、资源名解析 | `device serve`，≥ 2 副本 | grpcx 拦截器完成认证、主体类型、权限码与 protovalidate；服务主体按调用方白名单（D18） |
| biz | 用例编排；身份与标签规则（`protocol/identity`、`protocol/tag`）；状态合成；数据范围判定；检索字段白名单与 DSL 校验（`protocol/dsl`）；分组；导入导出的步骤；配额 | 同上 | 不依赖 proto / pgx / GORM / nats / pkg 基础设施包（depguard） |
| data | GORM 仓储、Transactor（RLS）、DSL → SQL 编译、数据范围条件、outbox 与审计写入、DEKStore、`deviceSecret` 的生成与信封加密、任务表与暂存表、对象存储、product / iam 客户端适配 | 同上 | `internal/data/{migrations,models_*.go}` |
| 后台组件 | outbox relay（leader `outbox.device`）；iam 权限广播（装配部门展开器）；`pkg/productclient` 的缓存与广播；durable 消费者 `device-status`（EVENTS_0..P-1）、`device-dom-product`（DOMAIN）、`device-task-import` 与 `device-task-export`（TASKS）；任务清理（leader `task-cleanup.device`） | 每副本运行；relay 与清理只在 leader 上运行；durable 按拉取分摊；数据库连接按第 12 节的预算分池 | 均为 `app.Component` |
| `device migrate` | goose 迁移（含 `mq_outbox` / `mq_inbox`、DEK 表、任务表与角色参数化 GRANT） | K8s Job / compose 一次性服务 | 账号 `device_migrator` |

device 在 P1～P3 都不使用 Valkey（D22）。P4 起只读设备会话，并保存注册、拓扑请求、标签、影子与上传会话的限速状态和注册 nonce，见 [P4 跨服务契约](p4-contracts.md)第 8.1 节。

**关键设计决策**

| # | 决策 | 理由 / 出处 |
|---|---|---|
| D1 | **P1 范围**：注册（单个、批量）、凭证、启停、软删除、标签 / 昵称 / 位置 / 部门、静态与动态分组、检索 DSL、异步导入导出、状态落库、认证上下文 / 设备集合 / 设备身份三个内部接口、P-N-1 与 P-N-2；其余按第 3.1 节后移并在附录 A 登记验收。认证上下文与设备集合虽然调用方在 P2，但实现成本小、与本阶段的数据模型强相关，P1 一并实现并冻结，P2 只需接入 | 总体设计 §10；`docs/0004-project-handoff.md`；第 3.1 节 |
| D2 | **身份**：`deviceId` 为应用生成的 UUIDv7，平台内部（事件、TDengine 子表、Job）一律用它；`deviceName` 按协议 §2.1 `^[A-Za-z0-9_@:-]{4,64}$` 校验（`protocol/identity`），产品内唯一只计未删除设备（部分唯一索引），**删除后可复用**；设备行保存不可变的 `product_key` 副本（DSL 与导出使用）。**不为 `(productKey, deviceName)` 建平台级路由表**：认证时先按 `productKey` 经 product 的路由表定位租户与产品（`pkg/productclient` 的 `ByProductKey`，有缓存与失效广播），再在该租户事务内按 `(product_id, name)` 查设备，路由的唯一性与墓碑已由 product 保证。名称复用的安全前提：新设备的 `deviceSecret` 重新生成；connector 签发的 HTTP / CoAP 令牌绑定 `deviceId` 与 `credential_revision`，认证缓存与吊销水位按 `deviceId` 区分同名的新旧设备（ADR-0035 约定 3～5）；pki 签发证书前经 `ResolveDeviceIdentity` 取得 `deviceId` 并把证书指纹绑定到它（第 6.12 节、D-N-19，P1 pki 的验收项），connector 连接时按指纹取得绑定的 `deviceId` 并与认证上下文的 `deviceId` 比较（D-N-23，P2 connector 的验收项），设备发起的证书轮换以经认证的 `deviceId` 为准、不按名称重新解析（D-N-24），旧设备的凭据都不能冒充新设备。若 pki 设计不采纳按 `deviceId` 绑定，名称复用推迟到绑定方式确定之后 | 协议 §2.1；ADR-0014 约定 3；ADR-0034 约定 5（device 不采用，路由键 `productKey` 已有路由表）；阿里云等平台允许删除后重建同名设备 |
| D3 | **`deviceSecret`**：32 位 base62（`pkg/crypto.RandomBase62`，拒绝采样），`pkg/crypto.Envelope` 信封加密存 `secret_cipher` + `key_version`（AAD `{tenant_id, device, secret, 设备 ID}`），事务外加密（PG-43）。`Device` 资源**不含**密钥字段；明文只出现在 `CreateDevice`、`BatchCreateDevices`、`ResetDeviceSecret`（创建与重置时返回一次，协议 §2.1、SEC-25）与 `RevealDeviceSecret`、`BatchRevealDeviceSecrets`（查看，SEC-25「单独权限码 + 审计」）的专用响应中。另经内部接口 `ResolveDeviceAuthContext` 分发到 connector 的进程内存，用于校验签名与派生 PSK。这是验签所需的服务间解析，不属于「查看密钥」，控制方式见 ADR-0035 约定 6 与 SEC-25 的说明。查看只允许 USER 主体且不接受平台管理员代租户操作的主体（D18），审计提交后才返回明文（同 product §6.6）；创建与重置允许 USER 与 APP（产线自动化用 AK/SK 登记设备并烧录密钥）。导入任务**不交付明文**：结果文件只列出设备，密钥经批量查看获取，避免明文落在对象存储中。重置使旧值立即失效并递增 `credential_revision` | SEC-04、SEC-23、SEC-25、PG-63；协议 §2.1、§2.8（重置后令牌立即失效）；apigw D10；ADR-0035 |
| D4 | **状态建模**：管理状态 `enabled`、激活时间 `activate_time`（已处理的状态事件中最早的事件时间，只会因乱序到达的更早事件而提前，不会推后或清空；P4 动态注册 6601 的依据）存设备表；连接状态（`online` / `offline` / `sleeping`、`epoch`、原因、协议、变化时间）存窄表 `device_connectivity`（每设备一行）。对外 `Device.state` 按第 5.3 节合成 5 态（未激活 / 在线 / 离线 / 休眠 / 禁用）。连接状态的更新不递增设备 `revision`、不改变 etag，不更新设备行的数据列；为与删除串行化，状态事务对设备行加 `FOR KEY SHARE`（每条事件在设备行上写一次锁标记，代价见第 12 节）。连接状态行的 `state` 有索引，状态切换不是 HOT 更新（每次写堆表与三个索引：主键、唯一键、状态索引），autovacuum 参数见第 8.2 节 | 总体设计 §5.1；PG-62；API-41（etag 只保护用户可写字段）；规范示例把两类状态放在同一列（附录 B 改正） |
| D5 | **状态落库**：durable `device-status`（每个 `EVENTS_{p}` 一个，过滤 `iot.evt.*.status.>`）按批处理已防抖的 `STATUS` 事件（每租户一个事务）：同一设备按 `epoch` 取大者，同一 epoch 内按 ONLINE < SLEEPING < OFFLINE 取后者，以条件 UPSERT 实现，天然幂等，不用 inbox；激活时间与合并结果无关（被判为过期的事件同样可以提前激活时间）；设备不存在或已删除时计为 `ignored` 并 ack。device **不做防抖**。消费参数见 D26 | 协议 §11.4、§14.5；ADR-0008 约定 7；MQ 幂等手段表「比较 version / epoch」 |
| D6 | **产品协作**：device 经 `pkg/productclient`（Client + Cache + Broadcast，ADR-0033）按 `ByID(租户, 产品)` 读取产品配置，校验产品存在且属于调用方租户；允许在「开发中」的产品下创建设备（与阿里云一致；物模型未发布时设备上报由 processor 返回 6100）。节点类型：直连、网关、子设备允许（P4 之前子设备只能登记，P4 起经网关登录，见[网关与子设备](p4-gateway.md)；直连时 connector 始终按协议 §2.10 拒绝）；边缘与视频返回 `DEVICE_NODE_TYPE_UNSUPPORTED`，由 edge（P8）、video（P9）登记（D-N-22）。墓碑由 device 自己维护：本库每个产品一行 `device_product_state`，建设备事务先 `INSERT … ON CONFLICT DO NOTHING` 再 `FOR SHARE` 读取，见墓碑返回 `DEVICE_PRODUCT_NOT_FOUND`；`device-dom-product` 先绕过缓存向 product 核实产品已不存在，再以 `FOR UPDATE` 写墓碑并只软删除 `created_at` 晚于「产品删除时间减 5 分钟」的设备（产品删除时间取 `ce-time`，并限定在「处理时间减 24 小时」到处理时间之间），更早的只计数告警（第 6.5 节） | product §6.5、附录 A P-N-1、P-N-2；MQ-65 补充（data-api 重放权） |
| D7 | **删除**：软删除（`deleted_at`，revision + 1），同一事务内清空 `secret_cipher` 与 `key_version`（已删除设备的密钥没有用途），物理删除该设备的静态分组成员行（所在分组的 `member_count` 相应减少）与连接状态行，租户用量减 1，发布 `device.deleted`、`device.changed`（`CHANGE_DELETED`）、`device.access_revoked`（`REASON_DELETED`）与审计；加锁顺序见第 6.1 节。设备行由 P4 在跨服务清理完成 30 天后物理删除，P1～P3 删除的设备由同一流程补清（D-N-5，[清理与注销](p4-purge.md)第 7.1 节），因此此前不物理删除。删除不检查产品状态，墓碑产品下的设备可以删除（P-N-2 要求） | 总体设计 §5.1；TD-60；product §6.5 |
| D8 | **认证上下文与失效**（ADR-0035）：`InternalService.ResolveDeviceAuthContext(product_key, device_name)` 只给 connector，返回明文 `deviceSecret`、租户 / 产品 / 设备 ID、禁用标志、`revision` 与 `credential_revision`；设备不存在、已删除、产品不存在或有墓碑统一返回 `DEVICE_NOT_FOUND`。connector 进程内缓存并由 `pkg/deviceclient`（P2）实现失效：device 对认证可见的变化（创建、禁用、启用、重置密钥、删除）同事务发布 `dom.device.device.changed`，各 connector 副本 core 订阅（MQ-19 第四项受控例外），按 `(deviceId, revision)` 失效（`deviceId` 不同即视为另一台设备）；需要断开连接的变化（禁用、重置密钥、删除）另发布 `dom.device.device.access_revoked`，由 connector 的 durable 消费者先写入并持久化该设备的吊销水位，再按自己的会话注册表踢线，只踢 `device_id` 相同且 `revision` 更小的会话（原因 `disabled` / `credential_reset` / `deleted`，不防抖，按会话类型断开）。任何路径（MQTT、HTTP / CoAP 换取令牌、DTLS-PSK、LwM2M、子设备登录）建立会话时，所用上下文的 `revision` 低于水位即被拒绝，令牌校验同样比较水位；在线会话按缓存 TTL 主动回源复核。广播丢失不影响吊销。签名校验在 connector（协议 §2.4 与 §2.9 的 PSK 派生都需要密钥） | 协议 §2.4、§2.8、§2.10、§11.7；SEC-44；MQ-19；LAY-43（热路径不同步跨服务调用） |
| D9 | **数据范围**：设备保存 `org_id`（可空：空表示只有 `ALL` 与 `SELF` 范围的创建者可见，`SELF` 的过滤条件是 `created_by` 等于调用方，iam §8.4）与带类型前缀的 `created_by`（iam §8.4 契约）。列表、导出、设备集合按 `ScopeFilter` 生成 SQL 条件（`ORG_AND_BELOW` 经 `pkg/iamclient.OrgExpander` 展开）；按 ID 访问用 `ScopeFilter.Allows`，不可见统一 `DEVICE_NOT_FOUND`。创建与改部门：调用方为 `ALL` 或 `SELF` 时部门可空（包括经 `*` 掩码清空），调用方为部门类范围（本部门、本部门及下级、自定义）时必填并且必须在调用方的范围内；部门存在性经展开接口确认；不存在或越出范围统一返回 `DEVICE_DEPARTMENT_INVALID`。部门删除后设备的 `org_id` 悬空，只有 `ALL` 可见，由管理员改部门（不消费 `dom.iam.department.deleted`，iam §10「P1 无必需消费者」）。分组不受数据范围约束（租户内共享的定义），但分组成员、导出结果与设备集合只含调用方（或任务创建者）可见的设备。导入导出任务按创建者隔离：范围为 `ALL` 的调用方可以读取、取消、下载租户内全部任务，其他调用方只能访问自己创建的任务（任务行的创建者等于调用方），其余一律 `*_TASK_NOT_FOUND`（任务结果含创建者范围内的设备，第 6.10 节）。导入创建的设备 `created_by` 取任务创建者，`SELF` 范围的创建者能看到自己导入的设备 | iam §8.4；SEC-52、SEC-53；PG-30 |
| D10 | **标签**：用户标签存设备表 `tags jsonb`（键值都是字符串），每设备 ≤ 100 个，键 `^[A-Za-z_][A-Za-z0-9_]{0,63}$`、值 ≤ 256 字节，全部键值合计 ≤ 4096 字节（使 500 台设备的列表与批量创建响应远小于 gRPC 4 MiB 的接收上限，第 9.7 节）；`sys_` 前缀为平台保留，P1 对外接口一律拒绝写入（没有平台写入方）；DSL 的 `tags.<key>` 在租户内过滤，不建索引（设备表启用 RLS，jsonb 运算符用不上索引，ADR-0038）。设备上报的标签（协议 §7.3 `deviceinfo/*`）与用户标签**分开存储**（P4 新增 `reported_tags` 列与 DSL 字段 `reported_tags.<key>`，D-N-4）：设备不能改写用户为分组与 Job 目标设置的标签，避免被攻破的设备把自己加入别的 Job | 协议 §4.7、§7.3；TD-22（标签不进 TDengine 标签） |
| D11 | **昵称、位置**：昵称即 `display_name`（≤ 64 字符，AIP-148）；位置复用 `iot.common.v1.GeoLocation`，按调用方给出的坐标系原样存储（不做转换），只表示设备的安装位置；设备运动轨迹不在 device | `common/v1/types.proto`；SEC-122 |
| D12 | **检索 DSL**：`protocol/dsl` 解析 AIP-160 子集（第 5.5 节文法：`AND` / `OR` / `NOT` / 括号、`= != < <= > >= :`、带引号字符串与裸标识符；优先级按 AIP-160，`OR` 高于 `AND`），只依赖标准库，有 fuzz 测试；字段白名单与取值类型由调用方（device biz）以 `Schema` 给出。字段名与取值跟资源字段一致（AIP-160）：`product_key`、`device_name`、`display_name`、`state`（取 `Device.State` 的枚举名）、`tags.<key>`、引用类字段取资源名（`group="deviceGroups/<ID>"`、`department="departments/<ID>"`、`name="devices/<ID>"`），每个取值按字段格式校验，不合法返回 `value_invalid` 而不是空结果。data 层把 AST 编译为只由固定 SQL 片段与绑定参数组成的条件，数据范围条件在 DSL 之外以 `AND` 连接。上限：1024 字节、20 个比较、深度 10、单值 256 字节、`group` 引用 5 个且展开后合计 50 个比较。`firmware_version` 字段的文法与「版本序」在 P1 冻结，数据由 P4 ota 提供，P1 引用它返回 `INVALID_ARGUMENT`（`rule=field_unavailable`），不静默返回空结果 | API-60～63；SEC-60、SEC-66；PG-39；DEP-02 |
| D13 | **分组**：静态分组（成员表）与动态分组（保存规范化 DSL，查询时求值，不物化）；类型创建后不可改；不嵌套；动态分组的条件不能引用 `group`（无递归）；DSL 的 `group="deviceGroups/<ID>"` 对静态分组展开为成员子查询、对动态分组内联其条件。每租户 ≤ 1000 个分组，静态分组 ≤ 100000 个成员；成员增删每次 ≤ 500 个、幂等；分组显示名在租户内唯一。修改动态分组的条件与删除分组只允许数据范围为 `ALL` 的调用方（Job、OTA 按发起者的范围引用分组，范围较小的用户不能改写其目标，第 5.6 节） | 总体设计 §6；API-21；第 5.6 节 |
| D14 | **导入导出**（ADR-0036）：`pkg/oss`（S3 客户端，落实 ADR-0013）+ `pkg/lro`（任务表 + TASKS 流分步续跑 + 取消 + 终态钩子 + 清理，iam 与 data 复用）。导入：客户端经预签名 PUT 上传 CSV（≤ 5 MiB、≤ 10000 行，大小与签发者签入 URL，只能由签发者本人用于创建任务）到 `iot-exports/{tenantId}/device/uploads/{uploadId}.csv`；第一步下载解析校验（含文件内重名）并写入暂存表 `device_import_row`，随后删除源文件；之后每步在一个事务内创建 ≤ 500 行并推进检查点（与任务表同库同事务，步骤号防重复），最后一步写失败明细与成功明细 CSV；按行部分成功；取消与可预期的失败（配额不足、产品已删除）先经收尾步骤写出两个明细文件再进入终态（第 6.8 节）。导出：首步计数并开始分片上传，之后每步按 `(created_at, id)` 键集读取到约 8 MiB 写成一个分片，分片号、ETag 与游标记入检查点，最后一步完成分片上传（≤ 100000 行，转义公式注入），不含密钥。任务资源不含下载地址：结果文件经 `Generate*TaskDownloadUrl` 签发短期预签名 GET（写审计、不落库） | API-70～73；ADR-0013；SEC-62、SEC-65；MQ-24；iam §3（device 先建立、iam 复用） |
| D15 | **列表与分页**：`ListDevices` 默认按 `create_time desc, id` 键集分页（`pagination.Codec.NextKeyset`），`page_size` 默认 20、上限 500（API 规范第 7 节的管理列表默认值；上限高于 100 是为控制台批量勾选设备），给出 `skip` 时按偏移（≤ 10000，PG-40）；`total_size` 以「最多数到 100000」的计数给出，超过时 `total_size_truncated=true`（大租户的精确计数代价不可控）；`order_by` 只允许 `create_time`。分组、任务列表沿用 iam / product 的 AIP-160 AND 子集（P-N-6 抽取后的 `pkg/listing`），都支持 `skip`；全部 `filter` 统一以 `max_bytes = 1024` 计字节（API-63） | API-50～53、API-62；PG-37、PG-40 |
| D16 | **配额与限流**：部署级配额记在租户用量表 `device_tenant_usage`，按 PG-46 条件 UPDATE 原子增减：每租户设备数（`quota.devices_per_tenant`，默认 100000，只计未删除；P4 起限额改由套餐与租户覆盖值给出，见[配额与计量](p4-quota.md)）、分组数（1000）、活动任务数（排队 + 运行，5）、每日签发的导入上传地址数（`quota.import_uploads_per_tenant_per_day`，默认 50，按 UTC 日重置）、每日创建的导出任务数（`quota.export_tasks_per_tenant_per_day`，默认 20，同上）；静态分组成员数（100000）记在分组行上；超出返回 `QUOTA_EXCEEDED`（metadata `quota`）。按租户在每个副本内用 `pkg/ratelimit.Local` 限流，事务之前判定，超出返回 `RATE_LIMITED`：批量类操作（批量创建、批量查看密钥、分组成员增删、生成上传地址、创建导入与导出任务；`ratelimit.batch`，默认每副本每租户 5 次/秒、突发 10）；密钥操作按设备数扣减（单台与批量的查看、重置；`ratelimit.secret_devices`，默认每副本每租户 20 台/秒、突发 2000，满足「导入 1 万台后批量查看」）；在线调试注入按次数（`ratelimit.debug`，默认每副本每租户 2 次/秒、突发 10，P2）。**范围查询**（DSL 列表与计数、设备集合解析）不经 `pkg/ratelimit`：它们只使用独立的查询连接池（`query_db.max_conns`，默认 8），不占业务池；device 在 `internal/data` 中按租户计数并发（`query.concurrency_per_tenant`，默认每副本每租户 2 个，北向列表与设备集合解析分别计数），名额占满时按到达顺序等待至多 200 ms，仍没有名额则返回 `RATE_LIMITED`。租户之间不设先到先得的总名额：查询池占满时请求按到达顺序等待连接（pgxpool 的获取信号量为 FIFO），等待受请求截止时间约束；单个租户至多占 2 个连接，其他租户的请求至多等到某条查询结束（语句超时 3s），不会因别的租户的慢查询被拒。导出的计数与分页读取在 `device-task-export` 的步骤内执行，并发由该 durable 限定（每副本 1），计入消费者的连接预算，不占查询池与按租户的名额（第 12 节）。按套餐区分的配额与免预注册的产品设备数配额随 P4（D-N-11） | PG-46；product D14；SEC-25 |
| D17 | **审计**：全部变更方法 `audit: true`，在业务事务内经 `pkg/audit.Recorder` 写 outbox；实体 `device`（`created`、`updated`、`deleted`、`enabled`、`disabled`、`secret_reset`、`secret_revealed`，P2 增加 `debug_requested`、`debug_failed`，D25）、`device_group`（`created`、`updated`、`deleted`、`devices_added`、`devices_removed`）、`device_import_task` / `device_export_task`（`created`、`canceled`、`download_url_generated`）、`device_import_upload`（`upload_url_generated`）。批量创建、批量查看与导入按设备逐条记录（每个被改动或暴露的资源一条）；导入建设备的审计操作者是任务创建者（任务行保存创建者快照），`device-dom-product` 清理用 `audit.SystemActor`。密钥类审计的前后值只含 `credential_revision`，不含密钥；签发 URL 的审计不含 URL（`audit.proto` 的两个摘要）；在线调试的审计不含报文内容（`DeviceDebugAuditSummary`）。`device.updated` 的前后值只含 `update_mask` 涉及的字段，`tags` 只含新增、删除或取值变化的键（标签合计 ≤ 4 KiB，前后值远小于 pkg/audit 单值 32 KiB 的上限） | ADR-0028；SEC-25、SEC-120 |
| D18 | **鉴权**：grpcx 的 `Authorizer` 为 `pkg/authz.NewCallerAuthorizer`：USER / APP 委托 `authz.New(iamclient, authz.WithStrictServiceScopes())`；SERVICE 按 `internal.callers` 逐方法放行，放行与拒绝都计数。对外方法只接受 USER 与 APP（查看密钥只接受 USER）；内部方法只接受登记的 SERVICE。保留 `pkg/authz` 的平台管理员旁路（代租户运维），但 `RevealDeviceSecret`、`BatchRevealDeviceSecrets` 在 biz 中拒绝代租户主体（`HomeTenantID` 非空返回 `PERMISSION_DENIED`）：平台人员不能借旁路逐租户读出设备密钥，需要时由租户管理员操作。`DebugDevice`（P2）接受代租户主体：运维排查需要它，模拟数据不写入、不改变指令与设备状态，审计另有平台租户的副本。任务方法的权限码不覆盖设备本身：`GenerateDeviceImportUploadUrl`、`CreateDeviceImportTask` 另经 `Authorizer.Authorize` 校验 `device:device:create`，`CreateDeviceExportTask`、`GenerateDeviceExportTaskDownloadUrl` 另校验 `device:device:read`（service 层在调用 biz 前完成，缺少返回 `PERMISSION_DENIED`）。部门展开器装配到权限广播处理器（`NewPermissionHandler(az, expander, maxJump)`，与 product 传 nil 不同） | iam N-13、§8.4；API-121 |
| D19 | **apigw 回放**：明文密钥与预签名 URL 字段标注 `SENSITIVITY_SECRET`；apigw 按响应消息的描述符静态判定能否回放（`Replayable`：响应中任何位置可能输出 SECRET 字段即不可回放），因此返回明文密钥或预签名 URL 的方法共 8 个不可回放：`CreateDevice`、`BatchCreateDevices`、`ResetDeviceSecret`、`RevealDeviceSecret`、`BatchRevealDeviceSecrets`、`GenerateDeviceImportUploadUrl`、`GenerateDeviceImportTaskDownloadUrl`、`GenerateDeviceExportTaskDownloadUrl`。任务资源不含 URL（只有 `TaskResultFile` 元数据），任务的创建与取消可以回放。apigw 对不可回放的方法只记「已完成」、同键重试返回 409（`completed_not_replayable`）；客户端此时按名称查询设备是否已建（需要密钥时查看（USER）或重置（APP）），或重新签发 URL（每次签发写审计）。8 个方法都是 `audit: true`，满足 apigw「已认证的非 GET 路由都由后端审计」的不变量。`DebugDevice`（P2）的响应只有 mid，可以回放：带同一 `Idempotency-Key` 重试得到首次的 mid，不会再注入一条，不可回放集合不变。apigw 设计 D10、§8.2 第 7 条中写死的不可回放集合（只有 iam 的 2 个）由 T7 改为当前全集（iam 2 个、product 2 个、device 8 个，以路由表一致性测试的期望集合为准），§17 的「新增后端时」一条补上该集合与人工确认要求 | apigw D10、§8.2 第 4、7 条；API-82 |
| D20 | **P-N-6 结论：抽取**。iam 与 product 的列表、过滤、字段掩码、etag、分页、资源名解析与编码注册表逐字相同或已分叉（iam 的过滤仍有多字节截断缺陷），device 会是第三份拷贝（LAY-45）。作为前置任务 0059 在 device T1 之前实施：纯包 `pkg/listing`（biz 可引用）、`pkg/db` 的 `ApplyFilter` / `ApplyOrder` / `ApplyPage`、`pkg/pagination.Pager`、service 层的 `pkg/aip`（etag、掩码、资源名、`Codec`）；iam、product 改用后删除各自实现。device 的设备检索另用 `protocol/dsl` | product 附录 A P-N-6；PG-39；LAY-45 |
| D21 | **P-N-7**：作为第一个前置任务 0058 实施（iam 改用 `pkg/authz.NewCallerAuthorizer` 与 `pkg/dekstore`，删除 iam 内的两份实现）；它与 P-N-6 都修改 iam，串行执行 | product 附录 A P-N-7 |
| D22 | **P1～P3 不使用 Valkey**：限流按副本在进程内（D16，含 P2 的调试注入）；消费者幂等靠状态比较（D5、第 10 节）；没有验证码与 nonce。P4 的限速（`iot:rl:device:*`）、注册 nonce 去重（`iot:nonce:device:*`）与会话读取随 P4 新增 Valkey ACL 用户（第 8.4 节，D-N-10） | 总体设计 §5.5；L-20 |
| D23 | **设备集合解析**：`InternalService.ResolveDeviceTargets(租户, 目标, 范围快照)` 把 DSL、分组、设备 ID 列表或某产品下的设备名列表（Jobs 的列表 / CSV 目标）解析为 `(device_id, product_id, device_name)` 的键集分页（每页 ≤ 1000；`device_name` 为 P2 新增），范围快照是发起者的数据范围（Job、OTA 由用户创建，执行时不能扩大到租户全部设备；device 信任白名单调用方给出的快照，只保证结果不超出快照）；data-api 的按设备元数据过滤（TD-23）、command 的单设备授权与 Jobs、connector 管理 API 的单设备授权、push 的订阅可见性（P2）、ota 用它（alarm 等需要时在接入时登记调用方白名单），结果不缓存在 device；需要在热路径上判断「设备是否属于某分组或条件」的下游（持续型 Job、以分组为目标的告警）不用它逐次查询，由 D-N-25 的变化通知增量维护 | TD-23、TD-42；API-71；SEC-52 |
| D24 | **任务拆分**：前置任务 0058（P-N-7）、0059（P-N-6）、0060（`protocol/dsl`、`protocol/identity`、`protocol/tag`）、0061（`pkg/oss`、`pkg/crypto` 补强）、0062（`pkg/lro`）→ T1～T8（0063～0069、0075，第 19.1 节）；P2 为 DR-1～DR-6（第 19.2 节） | product D22 的拆分方式 |
| D25 | **在线调试注入**（P2，第 6.13 节）：`DebugDevice` 校验设备可见、已启用、Topic 允许后，先提交审计，再把 `simulated = true` 的 `UplinkEnvelope` 同步发布到 `iot.up.{p}.sim` 并返回 mid。审计提交之前的步骤须在请求截止前 3.5 秒完成，否则返回 `UNAVAILABLE`、不注入。不校验报文内容；报文不超过 64 KiB；不经 outbox | 内容校验在 processor，device 再做一份会产生两套结论，且格式错误的报文正是调试对象；64 KiB 覆盖常见报文（MQ-24），`msg_log` 本身只保留 16 KiB 原文；经 outbox 会让报文在 PostgreSQL 中保留到清理期、结果受 relay 积压影响，发布失败也不能告诉调用方；预留的 3.5 秒容纳发布与失败审计，只要报文可能已经注入，调用方就能在请求时限内得到 mid；审计先于动作的做法同 [data 设计](data.md) §6.9 |
| D26 | **真实状态流量的消费参数**（P2，第 6.6、12 节）：`device-status` 改为批量处理（MaxBatch 100、MaxWait 100 ms），每分区 2 批并发，业务池 24 个连接，`MaxAckPending` 1500 | 重连尖峰 3400 条/秒时，逐条事务需要约 5 个核以上，每批约 20 条时不到 1 个核（第 12 节实测）；状态最多晚 100 ms 可见。`MaxAckPending` 按 MQ-53 以 4 个副本核算 |
| D27 | **任务状态推送**（P2，第 6.14 节）：由 `pkg/lro` 在任务事务提交后 core 发布 `TaskUpdate`，device 只在装配时提供发布器与资源名，不写自己的发布逻辑；发布失败只计数，订阅方以 `Get*Task` 为准 | ADR-0036 约定 10；API-73；与 data 的批量重放任务共用一份实现 |
| D28 | **供下游合并与核对的读取契约**（P2）：`DeviceConnectivity` 增加只读的 `epoch`，客户端按第 5.3 节的规则与推送合并；`ListDevices` 的 `total_size` 在结果不超过 100000 台时是精确值，与当页来自同一快照（第 5.5 节），修改计数方式时必须保持 | push 不判断新旧（push 设计 D12）；simulator 以在线数核对 10 万设备的上下线（device-sdk 设计 §6.12） |

## 5. 领域模型

### 5.1 概念与关系

| 概念 | 说明 | 所在表 |
|---|---|---|
| 设备 Device | 产品的实例；身份（`deviceId`、`productKey` + `deviceName`）、凭证、启用标志、激活时间、昵称、位置、标签、所属部门 | `device` |
| 连接状态 | 每设备一行：在线 / 离线 / 休眠、epoch、原因、协议、变化时间；由 `device-status` 写入 | `device_connectivity` |
| 产品状态行 | 每个出现过设备的产品一行；产品删除后的墓碑，建设备据此串行化（P-N-2） | `device_product_state` |
| 分组 DeviceGroup | 静态（成员表）或动态（DSL）；租户内共享 | `device_group`、`device_group_member` |
| 租户用量 | 每租户的设备数、分组数、活动任务数，配额的原子计数 | `device_tenant_usage` |
| 任务 | 导入、导出任务（`pkg/lro` 的任务表结构）；暂存的导入行 | `device_task`、`device_import_row` |
| 数据密钥 | `pkg/dekstore` 的 `tenant_data_key` | `tenant_data_key` |

### 5.2 身份与凭证

**身份**

| 标识 | 规则 | 校验位置 |
|---|---|---|
| `deviceId` | UUIDv7，应用生成（`pkg/idgen`）；资源名 `devices/{deviceId}`；对设备不可见 | — |
| `deviceName` | `^[A-Za-z0-9_@:-]{4,64}$`（协议 §2.1，大小写敏感）；产品内唯一（只计未删除设备）；创建后不可改（改名等于换身份）；删除后可复用（D2） | `protocol/identity.ValidateDeviceName`（biz）+ proto 正则 + CHECK 约束 |
| `productKey` | 产品的 `productKey` 的不可变副本，创建时从产品配置取得 | — |
| ClientId / Username | `{productKey}.{deviceName}`，由 `protocol/identity.ClientID` 生成，connector 用 `ParseClientID` 解析 | `protocol/identity` |

**凭证**

- 生成：`pkg/crypto.RandomBase62(32)`（逐字节拒绝采样，≥ 248 的字节丢弃；由 product 的 `data/secret.go` 移入 `pkg/crypto`，product 改用，前置任务 0061）。
- 存储：`secret_cipher bytea` + `key_version integer`；AAD 只含租户、表（`device`）、列（`secret`）与设备 ID，因此同一设备重置时只需重新加密新值。
- `credential_revision`：创建时为 1，每次重置加 1；认证上下文返回它，connector 把它写入签发的 HTTP / CoAP 令牌并在校验时比较，重置后已签发的令牌立即失效（协议 §2.8）。
- 返回明文的方法（D3）：

  | 方法 | 主体 | 权限码 | 审计 |
  |---|---|---|---|
  | `CreateDevice`、`BatchCreateDevices` | USER、APP | `device:device:create` | `device.created`（每台一条） |
  | `ResetDeviceSecret` | USER、APP | `device:device:resetSecret` | `device.secret_reset` |
  | `RevealDeviceSecret`、`BatchRevealDeviceSecrets` | USER | `device:device:revealSecret` | `device.secret_revealed`（每台一条，提交后才返回明文） |

- 只用 X.509 认证的产品下的设备也生成 `deviceSecret`（Q6）：PSK 由它派生，产品以后增加认证方式时不必补发密钥。

### 5.3 状态

**存储**：`device.enabled`（管理状态）、`device.activate_time`（激活时间）、`device_connectivity`（连接状态）。

**激活时间**：任何状态事件（ONLINE、SLEEPING、OFFLINE 都说明设备上线过）都可以设置激活时间，与该事件是否按合并规则写入无关：`UPDATE device SET activate_time = $t WHERE … AND deleted_at IS NULL AND (activate_time IS NULL OR activate_time > $t)`。因此激活时间是已处理的状态事件中最早的事件时间，只会因乱序到达的更早事件而提前，不会推后或清空；同一 epoch 的 OFFLINE 先于 ONLINE 落库时，晚到的 ONLINE 虽被判为过期，激活时间照常写入。条件只在激活时间为空或更晚时成立，稳态下不更新设备行。

**对外合成**（`Device.state`，只读；DSL 的 `state` 字段使用同一规则）：

| `enabled` | `activate_time` | `device_connectivity.state` | `Device.state` |
|---|---|---|---|
| false | 任意 | 任意 | `STATE_DISABLED` |
| true | 空 | — | `STATE_INACTIVE` |
| true | 非空 | `online` | `STATE_ONLINE` |
| true | 非空 | `sleeping` | `STATE_SLEEPING` |
| true | 非空 | `offline` 或无行 | `STATE_OFFLINE` |

五行的条件两两互斥且合起来覆盖全部情况，每台未删除的设备恰好属于一种状态（DSL 的 `!=` 据此编译为取反，第 5.5.2 节）。

- 禁用后连接状态照常落库（踢线之前可能仍收到事件），对外显示为禁用；启用后显示当时的连接状态。
- `Device.connectivity` 另给出连接状态的原始值（状态、变化时间、原因、协议），供控制台展示「最近一次离线原因」；并给出 `epoch`（P2 随状态推送增加，只读），客户端据此与实时推送按下面的合并规则取新（[push 设计](push.md) §9.3）。变化时间不能用于判断新旧：会话被其他节点接管时，旧会话的离线时间可能晚于新会话的上线时间。

**合并规则**（`device-status`，第 6.6 节）：事件 `(epoch, state)` 覆盖已存的值，当且仅当 `epoch > 已存 epoch`，或 `epoch = 已存 epoch` 且 `rank(state) > rank(已存 state)`，`rank`：ONLINE 1 < SLEEPING 2 < OFFLINE 3。依据：同一会话（epoch）内状态只会沿「上线 → 休眠 → 离线」推进（协议 §11.4 状态图），而新会话的 epoch 一定更大；`session_taken_over` 产生的旧 epoch 离线事件晚于新会话的上线事件到达时，因 epoch 更小被丢弃；先到时写入，随后被更大 epoch 的上线事件覆盖。**前提**：epoch 对同一设备单调递增，包括 Valkey 数据丢失之后（connector 按 ADR-0020 落地约定 4 以计数加一与时间下限中的较大值生成 epoch，D-N-1 验收）。

### 5.4 标签、昵称、位置与部门

| 字段 | 规则 | 违反时 |
|---|---|---|
| `display_name`（昵称） | ≤ 64 个字符，可空 | `INVALID_ARGUMENT`（protovalidate） |
| `tags` | ≤ 100 个；键 `^[A-Za-z_][A-Za-z0-9_]{0,63}$`（`protocol/tag.ValidateKey`）；值 ≤ 256 字节的 UTF-8、不含控制字符；全部键与值的字节数合计 ≤ 4096（`protocol/tag.ValidateSet`）；`sys_` 前缀（不区分大小写）为平台保留，对外接口写入一律拒绝；PATCH 掩码 `tags` 整体替换；导入的 `tags` 列按同一规则校验 | `INVALID_ARGUMENT`（metadata `field.<消息>.tags`，规则只涉及一个键时为 `field.<消息>.tags.<键>`，取值为 rule：`reserved_key`、`too_large` 等；如 `field.device.tags.sys_x = reserved_key`） |
| `location` | `GeoLocation`：经度 [-180, 180]、纬度 [-90, 90]、海拔 [-11000, 100000] 米、坐标系（未指定按 WGS-84）；原样存储；掩码 `location` 整体替换，置空即清除 | `INVALID_ARGUMENT` |
| `department` | `departments/{uuid}`（`iam.iot/Department`）；规则见 D9 | `DEVICE_DEPARTMENT_INVALID` |

### 5.5 检索 DSL

#### 5.5.1 文法

`protocol/dsl` 解析下列文法（AIP-160 的子集；关键字只认大写；不支持 AIP-160 的隐式 AND、`-` 取反、函数调用与数值字面量）：

```text
filter      = ws expression ws EOF ;
expression  = sequence { ws "AND" ws sequence } ;           (* AND 优先级最低 *)
sequence    = factor { ws "OR" ws factor } ;                (* AIP-160：OR 高于 AND *)
factor      = [ "NOT" ws ] term ;
term        = "(" ws expression ws ")" | comparison ;
comparison  = field ws comparator ws value ;
field       = name | name "." key ;                          (* 带 key 的只用于动态键字段，如 tags.region *)
name        = lower { lower | digit | "_" } ;
key         = ( letter | "_" ) { letter | digit | "_" } ;    (* 1～64 字节 *)
comparator  = "=" | "!=" | "<" | "<=" | ">" | ">=" | ":" ;
value       = string | bare ;
string      = '"' { char | "\" ( '"' | "\" | "*" ) } '"' ;  (* char 为除 " 与 \ 之外的 UTF-8 字符，不含控制字符 *)
bare        = ( letter | "_" | "*" ) { letter | digit | "_" } ;
ws          = { " " | "\t" } ;
```

- **优先级**：`NOT` > `OR` > `AND`（与 AIP-160 一致：`a AND b OR c` 即 `a AND (b OR c)`）。混用时建议加括号；规范输出（第 5.5.6 节）总是给混用处加括号，避免歧义。
- **关键字**：`AND`、`OR`、`NOT` 只在作为完整单词（`[A-Za-z0-9_]` 的最长连续串）出现时是关键字，`NOTx`、`STATE_ONLINEAND` 都是普通单词；`"1"AND`、`NOT(` 仍按关键字识别。文法中 `NOT` 后只能接 `term`，连续的 `NOT NOT` 须写作 `NOT (NOT …)`。
- **空条件**：空串或只含空白的条件等同于未填写（`Parse` 返回 nil Filter）。
- **`*`**：带引号字符串以未转义的 `*` 结尾表示前缀匹配（只允许 `=` 与声明了 `Prefix` 的字段）；`\*` 表示字面的星号；裸值 `*` 只用于 `:`（存在判断，如 `tags.region:*`）。
- **字符串**：只允许 `\"`、`\\`、`\*` 三种转义；值按 UTF-8 校验，≤ 256 字节。

#### 5.5.2 设备字段白名单

字段名与取值跟 `Device` 的资源字段一致（AIP-160）；引用其他资源的字段取资源名，与 `ListDeviceGroups` 的 `device` 过滤、`ResolveDeviceTargets.group` 的写法相同。

| 字段 | 类型 | 运算符 | 取值（按格式校验） | SQL 编译（`d` 为 `device`；`conn(…)` 为 `EXISTS (SELECT 1 FROM device_connectivity c WHERE c.tenant_id = d.tenant_id AND c.device_id = d.id AND c.state IN (…))` 半连接） | 索引支撑 |
|---|---|---|---|---|---|
| `product_key` | 文本 | `=`、`!=` | productKey（`^[A-Za-z0-9]{8,32}$`） | data 先按 `(tenant_id, product_key)` 在 `device_product_state` 中查出产品 ID（墓碑产品照常查到）：`=` → `d.product_id = $id`，`!=` → `d.product_id <> $id`；查不到时 `=` 编译为 `FALSE`、`!=` 编译为 `TRUE`（该产品下没有设备） | `uk_device_tenant_id_product_id_name` |
| `device_name` | 文本 | `=`、`!=`；`=` 支持前缀 | deviceName（`^[A-Za-z0-9_@:-]{4,64}$`，`identity.ValidateDeviceName`）或其前缀（1～64 个同样的字符，`identity.ValidateDeviceNamePrefix`） | `d.name = $v`；前缀：`(d.name ~>=~ $p AND d.name ~<~ $q)`（`$p` 为前缀，`$q` 为 `$p` 末字节加 1；deviceName 的字符集为 ASCII，字节序范围恰为以 `$p` 开头的名称，`text_pattern_ops` 的这两个运算符是 LEAKPROOF，见表后说明） | 与 `product_key` 的 `=` 同时出现时精确匹配用 `uk_device_tenant_id_product_id_name` 或 `idx_device_tenant_id_name`（规划器按代价选择）；单独使用或前缀用 `idx_device_tenant_id_name`（`name text_pattern_ops`） |
| `display_name` | 文本 | `=`；支持前缀 | 昵称或前缀 | `d.display_name = $v`；前缀：`d.display_name LIKE $p ESCAPE '\'`（`$p` 为转义 `%`、`_`、`\` 后的前缀再加 `%`） | 无（租户内过滤，受语句超时与查询并发限制约束） |
| `state` | 枚举 | `=`、`!=` | `STATE_INACTIVE` / `STATE_ONLINE` / `STATE_OFFLINE` / `STATE_SLEEPING` / `STATE_DISABLED`（裸值） | 按第 5.3 节：`STATE_ONLINE` → `d.enabled AND d.activate_time IS NOT NULL AND conn('online')`；`STATE_SLEEPING` → `d.enabled AND d.activate_time IS NOT NULL AND conn('sleeping')`；`STATE_OFFLINE` → `d.enabled AND d.activate_time IS NOT NULL AND NOT conn('online','sleeping')`（连接状态缺失按 `offline` 计）；`STATE_INACTIVE` → `d.enabled AND d.activate_time IS NULL`；`STATE_DISABLED` → `NOT d.enabled`。`!=` 编译为 `NOT (该取值的条件)`：各条件中的表达式都不为空（`EXISTS` 只取真或假），取反不受 SQL 三值逻辑影响，结果恰为其余四种状态。不使用左连接加 `COALESCE` 过滤：`COALESCE` 不是严格函数，规划器不能把左连接化简为内连接，条件也不能下推到连接状态的索引；列表与导出展示连接状态所需的左连接只用于取列，不参与过滤 | `idx_device_connectivity_tenant_id_state`（`STATE_ONLINE` / `STATE_SLEEPING` 的半连接以它驱动）；其余取值在租户内过滤（第 8.6 节） |
| `tags.<key>` | 动态键文本 | `=`、`!=`、`:`（只接受 `*`） | 字符串 | `=`：`d.tags @> jsonb_build_object($k, $v)`；`!=`：`NOT (d.tags @> …)`（没有该标签的设备也满足）；`:*`：`d.tags ? $k` | 无（`@>`、`?` 不是 LEAKPROOF，不建 GIN，租户内过滤，受语句超时与查询并发限制约束；ADR-0038） |
| `group` | 资源名 | `=` | `deviceGroups/<ID>`（带引号） | 静态：`EXISTS (SELECT 1 FROM device_group_member m WHERE m.tenant_id = d.tenant_id AND m.group_id = $g AND m.device_id = d.id)`；动态：内联该分组的条件（括号包围） | `uk_device_group_member_tenant_id_group_id_device_id` |
| `department` | 资源名 | `=`、`!=` | `departments/<ID>` | `=` → `(d.org_id IS NOT NULL AND d.org_id = $v)`；`!=` → `d.org_id IS DISTINCT FROM $v`（未指定部门的设备满足 `!=` 与 `NOT department = …`）；都不含下级部门 | `idx_device_tenant_id_org_id` |
| `name` | 资源名 | `=`、`!=` | `devices/<ID>` | `d.id = $v` | 主键 |
| `create_time` | 时间 | `<`、`<=`、`>`、`>=` | RFC 3339 带时区（带引号，格式见第 5.5.3 节） | `d.created_at <op> $v` | `idx_device_tenant_id_created_at_id` |
| `activate_time` | 时间 | 同上 | 同上 | `(d.activate_time IS NOT NULL AND d.activate_time <op> $v)`（未激活的设备不满足任何比较，`NOT` 之后满足） | 无 |
| `firmware_version` | 版本 | 全部比较运算符 | 版本串（带引号，第 5.5.7 节） | P4 启用前返回 `rule=field_unavailable`。P4 启用后：`!=` → `d.fw_version_key IS DISTINCT FROM $k`，其他 → `(d.fw_version_key IS NOT NULL AND d.fw_version_key <op> $k)`，`$k` 为 `dsl.VersionKey` 的结果（D-N-6）。引用它的动态分组不能用于规则范围，持续型 Job 的目标条件也不能使用它（[P4 跨服务契约](p4-contracts.md)第 7.2 节） | P4 新增 `idx_device_tenant_id_fw_version_key` |

- 字段名小写；枚举取值区分大小写；未登记的字段、运算符一律 `INVALID_ARGUMENT`（metadata `field.filter` 写明字节位置与 `rule`）；取值不符合字段格式（如 `name="abc"`、`group="<裸 ID>"`、productKey 含非法字符）为 `rule=value_invalid`，不静默返回空结果。
- 取值形式：枚举（`state`）只接受裸值；文本、资源名、时间、版本只接受带引号字符串；形式不符为 `value_invalid`，规范形式因此唯一。资源名为 `{集合}/{uuid}`，uuid 只接受 36 字符小写带连字符形式（与 API 输出一致，不做大小写归一）。
- 动态分组的条件使用同一张表，但不允许 `group` 字段（`rule=group_in_group_filter`）。
- `product_key` 用 productKey 而不是产品资源名，便于用户书写（总体设计 §6 的示例）；不校验该产品是否存在（不存在时没有匹配的设备）。经 `device_product_state` 解析为产品 ID，复用产品内名称唯一索引，并能匹配墓碑产品下保留的设备。
- 第 17 节的 `dslsql` golden 用例覆盖每个字段 × 每个运算符，其中 `state` 为 5 个取值 × `=` / `!=` 共 10 条。
- **RLS 与索引条件**：设备表 `FORCE ROW LEVEL SECURITY`，应用账号的查询中 RLS 策略是安全屏障，用户条件里只有 LEAKPROOF 的运算符能作为索引条件。`=`（`texteq`、`uuid_eq`）、时间比较、`text_pattern_ops` 的 `~>=~` / `~<~` 是 LEAKPROOF；`LIKE`（`textlike`）、jsonb 的 `@>`（`jsonb_contains`）与 `?`（`jsonb_exists`）不是，作为过滤条件执行。平台不为内置函数加 LEAKPROOF，只为 LEAKPROOF 运算符可用的查询形式建索引（ADR-0038、PG-77）。因此 `device_name` 的前缀编译为范围比较；`display_name` 的前缀保留 `LIKE`，`tags` 的条件保留 `@>` / `?`，两者都不建索引，在租户内过滤（T2 的 EXPLAIN，改动记录 0064 第 2.3 节）。
- 列表与计数语句经 pgx 的 describe-exec 模式执行（未命名语句，每次按实际取值规划），不使用缓存语句的通用计划，范围比较、半连接与分组子查询的索引选择与 EXPLAIN 一致。

#### 5.5.3 语义

| 规则 | 说明 |
|---|---|
| 缺失值 | 设备没有 `tags.x` 时：`tags.x = "v"` 为假，`tags.x != "v"` 为真，`tags.x:*` 为假；`activate_time` 为空时任何比较为假，`NOT (activate_time > "…")` 为真；未指定部门时 `department = …` 为假、`department != …` 为真；没有连接状态行按 `offline` 计 |
| `NOT` | 对子表达式取逻辑非；SQL 中空值按上一行的二值语义处理（编译时对可空列补 `IS NOT NULL` / `IS NULL`，或用 `IS DISTINCT FROM`、`EXISTS`），不出现 SQL 三值逻辑导致的「既不满足也不满足取反」 |
| 前缀 | 只对 `device_name`、`display_name` 的 `=`；前缀本身至少 1 个字符 |
| 时间 | RFC 3339 第 5.6 节 `date-time`：`YYYY-MM-DDThh:mm:ss[.小数](Z\|±hh:mm)`，必须带时区，各字段按范围校验且日期须存在；`T`、`Z` 只接受大写（规范形式唯一，并与 Go `time.RFC3339` 一致），不接受闰秒 `60`；按 UTC 比较 |
| 数据范围 | DSL 的结果总是再与调用方（或任务创建者、范围快照）的数据范围取交集；DSL 不能放宽范围 |
| 软删除 | 已删除的设备永远不出现在结果中（`d.deleted_at IS NULL` 固定附加） |
| 计数 | `ListDevices` 的 `total_size` 与当页设备来自同一快照（同一个 REPEATABLE READ 只读事务）。满足条件的设备不超过 100000 台时是精确值，`total_size_truncated` 为 false；超过时为 100000 且标记截断。例如 `page_size=1`、`state=STATE_ONLINE AND (product_key="…" OR product_key="…")` 得到的 `total_size` 就是这些产品此刻的在线设备数（D28） |

#### 5.5.4 上限与错误规则

| 上限 | 值 | `rule` |
|---|---|---|
| 字节数 | 1024（API-63） | `too_long` |
| 比较个数 | 20 | `too_many_comparisons` |
| 嵌套深度（括号与 `NOT` 的层数） | 10 | `too_deep` |
| 单个取值 | 256 字节 | `value_too_long` |
| `group` 引用 | 5 个；内联动态分组后合计比较 ≤ 50 | `too_many_groups` |
| 其他 | — | `syntax`、`unknown_field`、`operator_not_allowed`、`value_invalid`、`field_unavailable`、`group_not_found`（分组不存在或属于他租户，与不存在不区分）、`group_in_group_filter` |

- 字节数与层数的上限同时作用于输入与其规范形式（第 5.5.6 节）：规范形式在 `AND`、`OR` 混用处补的括号计入层数，补的空格计入字节数。输入未超限而规范形式超限时，报 `too_long`（`Pos` 为 0）或 `too_deep`（`Pos` 为超限节点的位置），`Message` 写明是规范形式超限。这样任何被接受的条件，其规范形式也被接受，动态分组保存的条件总能再次解析。
- `protocol/dsl` 判定除 `group` 三条规则之外的全部规则；`too_many_groups`、`group_not_found`、`group_in_group_filter` 需要查询分组，由 device biz 在 `Parse` 之后用 `Walk` 判定。

解析错误由 `dsl.Error{Pos, Rule, Message}` 表达（`Message` 不回显取值），service 层映射为 `INVALID_ARGUMENT`（`field.filter` = `"<rule> at <pos>"`）；对 `too_long` / `too_deep`，错误说明提示上限也约束规范形式（混用 `AND`、`OR` 时补的括号与空格计入）。

#### 5.5.5 复杂度与安全

- **注入**：SQL 只由编译器内置的固定片段拼接，字段名、运算符来自白名单表，所有取值（含 `tags.<key>` 的键）都作为绑定参数；LIKE 的取值转义 `%`、`_`、`\` 并声明 `ESCAPE`。编译器的 fuzz 测试断言：任意通过解析的输入生成的 SQL 只含白名单片段，占位符个数等于参数个数。
- **代价**：每条查询都带 `tenant_id` 条件（RLS 之外显式附加）与软删除条件；比较个数与深度有上限；DSL 列表与计数、设备集合解析的语句超时 3s（`query.statement_timeout`，低于北向 5s 截止时间），导出的计数与分页读取受 `db.statement_timeout`（5s）约束，超时（SQLSTATE 57014）返回 `TIMEOUT` 并计数 `iot_device_query_timeouts_total`，提示调用方缩小条件（请求自身的截止或取消，包括在查询池排队时到期，原样返回 `DEADLINE_EXCEEDED` / `CANCELLED`，不计数）；列表、计数与设备集合解析只使用独立的查询连接池，每副本每租户至多 2 个并发（D16，本租户超出时等待至多 200 ms，之后返回 `RATE_LIMITED`），池满时按到达顺序等待，慢查询再多也不占用业务池，也不会让其他租户的请求被拒；导出的读取在任务步骤内执行，并发由 durable 限定；北向调用频率由 apigw 限流；大租户上的典型查询（第 8.6 节）在 T2 附 `EXPLAIN (ANALYZE, BUFFERS)`（PG-37）。
- **不支持的写法**：前导通配（`*abc`）、正则、包含匹配、跨字段比较，均因无法使用索引而不提供。

#### 5.5.6 规范形式

`Filter.String()` 输出规范形式：关键字大写；比较（含 `:`，如 `tags.region : *`）与 `AND` / `OR` 两侧各一个空格；字符串统一用双引号，只转义 `"`、`\` 与位于末尾的字面 `*`；`AND` 下的 `OR`、`OR` 下的 `AND`、`NOT` 下的复合表达式加括号，其余括号去掉（`AND`、`OR` 各自可结合）；`NOT` 下的 `NOT` 写作 `NOT (NOT …)`，不化简。规范形式可能比输入更长、更深，上限同样约束它（第 5.5.4 节）。规范形式是 `Parse` 的不动点（fuzz 断言），用于：

- 动态分组保存规范化后的条件（同义写法得到相同的存储值）；
- 分页令牌的 `FilterHash`（租户 + 规范化条件 + 排序），条件变化时旧令牌失效（API-51）。

#### 5.5.7 版本序（`firmware_version`，P1 冻结语义，P4 启用）

`firmware_version` 是设备默认模块（OTA 模块 `default`）上报的固件版本（协议 §8.1 `/ota/device/inform`。P4 由 ota 发布模块变化记录，device 的消费者 `device-ota` 写入，见 [OTA 设计](ota.md)第 6.10 节）。版本串的格式为 `main [ "+" build ]`：`main` 与 `build` 都是以 `.` 或 `-` 分隔的非空段，段只含 `[A-Za-z0-9_]`；不另设长度上限（DSL 中受单值 256 字节约束）；不合法时 `rule=value_invalid`（`dsl.ErrInvalidVersion`）。比较按「版本序」：`main` 按 `.`、`-` 切分为段；两边逐段比较，数字段（`^[0-9]{1,9}$`）按数值，其他段按字节序，数字段小于非数字段；缺少的段视为 `0`；`+` 之后的构建元数据不参与比较。例：`1.2` = `1.2.0` < `1.2.1` < `1.10`；`1.2.0-rc1` 与 `1.2.0` 比较时，第 4 段 `rc1`（非数字）> 缺失的 `0`，因此 `1.2.0-rc1` > `1.2.0`（与 SemVer 的预发布规则不同，平台不区分预发布语义）。`protocol/dsl.VersionKey(v)` 把版本串编码为保持该顺序的字节串（P1 冻结）：去掉末尾取值为 0 的数字段（相等的版本编码相同）后逐段输出，数字段为 `0x01` + 4 字节大端数值，非数字段为 `0x02` + 原字节 + `0x00`，编码没有前缀歧义；P4 写入 `device.fw_version_key` 并建索引，SQL 比较该列；P1 的 fuzz 断言 `VersionKey` 的字节序与逐段比较一致，单测以 golden 用例固定编码字节。

### 5.6 分组

| 项 | 规则 |
|---|---|
| 类型 | `STATIC`（成员表）、`DYNAMIC`（保存规范化 DSL）；创建后不可改 |
| 显示名 | ≤ 64 个字符，租户内唯一（`DEVICE_GROUP_NAME_DUPLICATED`）；描述 ≤ 256 个字符 |
| 动态条件 | 第 5.5 节的设备 DSL，不允许 `group`；保存时校验并规范化；修改条件即时生效（查询时求值）；修改条件（规范形式变化；同义写法视为未修改，幂等返回）只允许数据范围为 `ALL` 的调用方，其他调用方返回 `PERMISSION_DENIED`（metadata `check=data_scope`）：Job、OTA 按发起者（常为 `ALL`）的范围快照求值分组，范围较小的用户若能改写条件，就能让管理员的升级或批量命令作用到自己范围之外的设备 |
| 成员 | 只有静态分组有成员；`:addDevices` / `:removeDevices` 每次 ≤ 500 个设备资源名，已是或不是成员的跳过（幂等）；被加入或移除的设备必须对调用方可见（否则整次请求返回 `DEVICE_NOT_FOUND`，metadata 给出第一个设备）；每组 ≤ 100000 个成员（`member_count` 在分组行上条件更新）。事务步骤（第 6.1 节的加锁顺序）：请求中的设备行按 id 排序后 `FOR KEY SHARE`，加锁后复核未删除与可见 → 分组行 `FOR UPDATE`（复核未删除、类型为静态）→ `INSERT … ON CONFLICT DO NOTHING` 或 `DELETE` 成员行 → 按实际增减的行数条件更新 `member_count`（增加时不超过上限） |
| 对动态分组增删成员、给静态分组设置条件 | `DEVICE_GROUP_TYPE_MISMATCH` |
| 删除 | 只允许数据范围为 `ALL` 的调用方（理由同上：删除会中断引用该分组的 Job），否则 `PERMISSION_DENIED`；分组行 `FOR UPDATE` → 物理删除成员行（同一事务，成员 ≤ 100000，按 1000 行分批删除）→ 分组行软删除（`member_count` 归零）→ 用量行分组数 − 1；引用该分组的 DSL（列表、导出、Job）之后报 `group_not_found` |
| 删除设备时 | 删除设备的事务按第 6.1 节的顺序锁住该设备所在的未删除静态分组，删除成员行并把各分组的 `member_count` 减去对应行数（第 6.4 节） |
| 查看成员 | 不提供单独的成员列表方法：`ListDevices(filter='group="deviceGroups/<ID>"')`，结果按调用方数据范围过滤；动态分组同样适用 |
| 设备所在的分组 | `ListDeviceGroups(filter='device="devices/<ID>"')`（只返回静态分组；动态分组需要逐个求值，不提供）。先用 `ScopeFilter.Allows` 校验该设备对调用方可见，不存在、已删除或不可见时返回空列表，与设备不存在不可区分（SEC-52） |
| 数据范围 | 分组本身不受数据范围约束（租户内共享的定义）；成员的可见性按设备的数据范围（D9）。`member_count` 是全组的成员数（含调用方范围外的设备），只暴露数量，第 14 节登记为接受的信息暴露 |
| Job 目标 | command 保存目标（DSL 或分组资源名），在 Job 开始时经 `ResolveDeviceTargets` 一次解析完毕（第 6.11 节）；分组的后续变化不影响运行中的一次性 Job（[Jobs 设计](p4-jobs.md)第 3.2 节）。持续型 Job（P4）与以分组为目标的告警需要「设备加入分组或标签变化」的信号，由 D-N-25 提供（P1 不发布分组与设备属性的变化事件） |

### 5.7 导入导出的文件格式

**导入 CSV**（UTF-8，可带 BOM；RFC 4180；首行为表头，列名区分大小写，未知列拒绝；≤ 5 MiB、≤ 10000 个数据行（配置，上限 100000）、单行 ≤ 4 KiB）：

| 列 | 必填 | 规则 |
|---|---|---|
| `deviceName` | 是 | 第 5.2 节 |
| `displayName` | 否 | 第 5.4 节 |
| `tags` | 否 | `k1=v1;k2=v2`；`;`、`=`、`\` 在值中以 `\` 转义；规则同第 5.4 节 |
| `longitude`、`latitude`、`altitude`、`coordinateSystem` | 否 | 经纬度必须同时提供；坐标系取 `WGS84` / `GCJ02` / `BD09`，缺省 `WGS84` |

产品与部门是任务参数（一个任务只导入到一个产品，部门对全部行生效）。整个文件不合法（表头缺少 `deviceName`、未知列、超过大小或行数、编码错误）时任务以 `DEVICE_IMPORT_FILE_INVALID` 失败；单行不合法只使该行失败。文件内同一 `deviceName` 出现多次时，第二次及以后出现的行在首步标为不合法（reason `DEVICE_NAME_DUPLICATED`），只导入第一次出现的行。

**失败明细 CSV**（`failures.csv`）：`rowNumber`（数据行号，从 1 起）、`deviceName`（原值）、`reason`（如 `INVALID_ARGUMENT`、`DEVICE_NAME_DUPLICATED`、`DEVICE_PRODUCT_NOT_FOUND`、`QUOTA_EXCEEDED`、`NOT_PROCESSED`）、`detail`（只由固定的字段路径与 `rule` 组成，如 `tags.region: reserved_key`，英文，不回显任何输入值；单测断言含 `=`、`+`、`@` 开头的非法输入不出现在 `detail` 中）。

**结果 CSV**（`result.csv`，导入成功的行）：`rowNumber`、`deviceName`、`device`（资源名）。控制台据此分页调用 `BatchRevealDeviceSecrets` 下载密钥（D3），文件本身不含密钥。

**导出 CSV**：`device`、`productKey`、`deviceName`、`displayName`、`state`、`department`、`tags`（同导入格式）、`longitude`、`latitude`、`altitude`、`coordinateSystem`、`activateTime`、`createTime`；不含密钥；≤ 100000 行（配置），超过时任务失败（`DEVICE_EXPORT_LIMIT_EXCEEDED`，metadata `limit`），提示缩小条件。导出不是快照：只导出创建时间不晚于首步开始时间的设备，执行期间被删除的设备可能出现也可能不出现。

**公式注入**（SEC-65）：三类输出文件（导出、失败明细、成功明细）经同一个转义函数：自由文本列（`deviceName`、`displayName`、`tags`）中以 `=`、`+`、`-`、`@`、制表符、回车开头的单元格前加 `'`；数值与时间列（经纬度、海拔、时间）按类型格式化后原样输出，不加前缀。导入时对以 `'` 开头、第二个字符属于上述字符的单元格去掉 `'`，使「导出 → 修改 → 再导入」能往返（`deviceName` 的字符集不含 `'`，去前缀没有歧义；昵称与标签值本身以 `'=` 等开头时导入后少一个 `'`，属于接受的代价）。

### 5.8 `protocol` 包 API

`protocol` 模块只用标准库（DEP-02）；device、connector、SDK、模拟器共用。前置任务 0060 交付下列全部 API。

```go
package dsl // protocol/dsl：设备检索 DSL（AIP-160 子集）的解析与规范输出

const (
    MaxFilterBytes     = 1024
    MaxComparisons     = 20
    MaxDepth           = 10
    MaxValueBytes      = 256
)

type Op int        // OpEq、OpNe、OpLt、OpLe、OpGt、OpGe、OpHas
type ValueKind int // ValueString（带引号）、ValueBare（裸标识符）、ValueAny（裸 *）
type Value struct {
    Kind   ValueKind
    Text   string // 已去掉引号与转义
    Prefix bool   // 带引号字符串以未转义的 * 结尾
}

// 表达式节点：*And、*Or、*Not、*Compare，均带字节偏移 Pos()；括号不产生节点。
// Expr 另有未导出方法，只有这 4 种节点实现，编译器（dslsql）可对节点做穷尽的类型分支。
type Expr interface{ Pos() int }
type And struct{ Left, Right Expr }
type Or struct{ Left, Right Expr }
type Not struct{ X Expr }
type Compare struct {
    Field string // 字段名，如 tags（由调用方的 Schema 决定）
    Key   string // 动态键，如 region；普通字段为空
    Op    Op
    Value Value
}

// TypeText（带引号字符串）、TypeEnum（Enum 中的裸值）、TypeUUID（带引号的 "{Collection}/{uuid}"，
// uuid 为 36 字符小写带连字符形式）、TypeTime（带引号的 RFC 3339，第 5.5.3 节）、TypeVersion（带引号的版本串，第 5.5.7 节）
type FieldType int
type Field struct {
    Name        string
    DynamicKey  bool     // 形如 name.key，必须带键；为 false 时不得带键
    Type        FieldType
    Ops         []Op
    Enum        []string // TypeEnum 的取值
    Prefix      bool     // 允许 = 的前缀匹配（只用于 TypeText）
    AllowAny    bool     // 允许 : *；与 Ops 中的 OpHas 须同时设置
    Unavailable bool     // 文法上存在但当前不可用（rule=field_unavailable）
    Collection  string   // TypeUUID 资源名的集合段，如 devices、deviceGroups
    // 可选的附加格式校验（如 productKey、deviceName 的字符集），类型校验通过后调用；
    // 返回 false 时 rule=value_invalid。前缀匹配时 Value.Prefix 为 true、Text 为前缀。
    Validate    func(Value) bool
}
type Schema struct {
    Fields []Field
    Limits Limits // 零值取包常量；只能收紧
}
type Limits struct{ MaxBytes, MaxComparisons, MaxDepth int }

type Filter struct {
    Root        Expr
    Comparisons int
}
// Parse 按文法解析并按 Schema 校验字段、运算符与取值（枚举、UUID 资源名、RFC 3339、版本串格式与字段的 Validate），
// 最后检查规范形式的字节数与层数（第 5.5.4 节）；空串或只含空白时返回 nil Filter。条件不合法时返回 *Error；
// Schema 为 nil 或定义不合法时返回非 *Error 的错误（见下方说明）。
func Parse(src string, s *Schema) (*Filter, error)
func (f *Filter) String() string                       // 规范形式（第 5.5.6 节）
func Walk(e Expr, fn func(Expr) bool)                   // 前序遍历，子节点按源码顺序
type Error struct{ Pos int; Rule, Message string }      // Rule 取第 5.5.4 节的取值（group 三条除外）；Message 不回显取值

// VersionKey 把版本串编码为保持「版本序」的字节串（第 5.5.7 节）。
func VersionKey(v string) ([]byte, error)
func CompareVersion(a, b string) (int, error)          // 返回 -1、0、1
var ErrInvalidVersion error                             // 版本串不合法
```

```go
package identity // protocol/identity：设备侧身份规则（协议 §2.1）

const (
    MinProductKeyBytes = 8
    MaxProductKeyBytes = 32
    MinDeviceNameBytes = 4
    MaxDeviceNameBytes = 64
)
// 哨兵错误，错误文本不含输入值。
var ErrInvalidProductKey, ErrInvalidDeviceName, ErrInvalidDeviceNamePrefix, ErrInvalidClientID error

func ValidateProductKey(pk string) error                // ^[A-Za-z0-9]{8,32}$
func ValidateDeviceName(dn string) error                // ^[A-Za-z0-9_@:-]{4,64}$
func ValidateDeviceNamePrefix(p string) error           // 1～64 个 deviceName 字符（DSL 的 device_name 前缀匹配）
func ClientID(pk, dn string) string                     // {pk}.{dn}
func ParseClientID(s string) (pk, dn string, err error) // 两段都校验
```

```go
package tag // protocol/tag：设备标签规则（协议 §4.7、§7.3）

const (
    MaxTagsPerDevice = 100
    MaxKeyBytes      = 64
    MaxValueBytes    = 256
    MaxTotalBytes    = 4096 // 全部键与值的字节数合计
    ReservedPrefix   = "sys_"
)
func ValidateKey(k string) error     // ^[A-Za-z_][A-Za-z0-9_]{0,63}$
func IsReserved(k string) bool       // 不区分大小写的 sys_ 前缀
func ValidateValue(v string) error   // UTF-8、≤ 256 字节、无控制字符
func ValidateSet(tags map[string]string) error // 条数 ≤ 100、合计 ≤ 4096 字节，并按键的字节序逐个校验键值（不检查保留前缀）

// 校验错误；Key 只在键合法而值不合法时填写，Message 不含输入值。
// Rule：invalid_key、invalid_value、too_many、too_large（保留前缀的 reserved_key 由 biz 用 IsReserved 判定）。
type Error struct{ Rule, Key, Message string }
```

- `dsl.Schema` 的定义检查：`Parse` 对下列定义错误返回非 `*Error` 的错误，使白名单配错在第一次解析时就失败（这些定义在运行时永远匹配不到或设置不生效）：`Limits` 放宽或为负；字段名不符合 `name` 文法；类型未定义；`Ops` 为空或含未定义的运算符；`AllowAny` 与 `OpHas` 不成对；`Prefix` 用于非 `TypeText` 或不含 `OpEq` 的字段；`TypeEnum` 的 `Enum` 为空或含不能写成裸值的取值；`(Name, DynamicKey)` 重复。
- 设备字段白名单（第 5.5.2 节）的 `Schema` 实例由 device biz 登记（T2）：资源名字段用 `Collection`，`product_key`、`device_name` 的字符集用 `Validate`（调用 `identity`）。
- `protocol/topic` 中未导出的 `validProductKey` 改为调用 `identity.ValidateProductKey`，长度预算引用 `identity.MaxProductKeyBytes`（同一前置任务）；`topic.MaxDeviceNameBytes` 保留并与 `identity` 常量对照测试。
- fuzz（TEST-32）：`dsl.Parse`（不 panic；成功则 `String` 后再 `Parse` 得到相同的规范形式）、`VersionKey`（字节序与 `CompareVersion` 一致）、`ParseClientID`（与 `ClientID` 往返）、`tag.ValidateKey`。

## 6. 关键流程

### 6.1 创建设备

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant G as apigw
  participant S as device service / biz
  participant PC as productclient（进程内缓存）
  participant I as iam 部门展开（OrgExpander 缓存）
  participant K as KMS（Envelope）
  participant D as PostgreSQL
  C->>G: POST /api/v1/devices
  G->>S: CreateDevice（内部主体令牌）
  S->>S: protovalidate；protocol/identity、protocol/tag 校验
  S->>PC: Config(ByID(租户, 产品))
  alt 产品不存在或属于他租户
    S-->>G: DEVICE_PRODUCT_NOT_FOUND
  else 节点类型为边缘或视频
    S-->>G: DEVICE_NODE_TYPE_UNSUPPORTED
  end
  opt 指定了部门或调用方为部门类范围
    S->>I: 展开调用方范围，确认部门存在且在范围内
  end
  S->>S: 生成 deviceId（UUIDv7）与 deviceSecret
  S->>K: 事务外加密 deviceSecret（AAD 绑定租户、表、列、设备 ID）
  S->>D: InTx(tenant)：取共享排队锁，INSERT device_product_state … ON CONFLICT DO NOTHING，再 SELECT … FOR SHARE
  alt 已有墓碑
    S-->>G: DEVICE_PRODUCT_NOT_FOUND（回滚）
  end
  S->>D: INSERT device … ON CONFLICT (tenant_id, product_id, name) WHERE deleted_at IS NULL DO NOTHING RETURNING id
  alt 无返回行
    S-->>G: DEVICE_NAME_DUPLICATED（回滚）
  end
  S->>D: outbox：dom.device.device.changed（CHANGE_CREATED）+ audit.device.device.created
  S->>D: 最后：条件 UPDATE 用量行 device_count + 1（不超过配额）
  alt 无返回行
    S-->>G: QUOTA_EXCEEDED（quota=devices_per_tenant，回滚）
  end
  D-->>S: 提交
  S-->>G: CreateDeviceResponse（Device + deviceSecret 明文）
  G-->>C: 200（apigw 不保存响应体，同键重试返回 409）
```

- **加锁顺序**（全部写事务统一）：产品排队锁与产品状态行 → 设备行（多台时按 id 升序）→ 分组行（多个时按 id 升序）→ 分组成员行与连接状态行 → 租户用量行 → 规则范围时钟行（最后）。P4 在租户用量行之前增加影子行、配置行、文件行与产品自动注册计数行，在它之后增加注册来源与异常窗口行、通知行，完整次序见[网关与子设备](p4-gateway.md)第 5.3 节。各事务按此顺序：

  | 事务 | 加锁步骤 |
  |---|---|
  | 建设备、批量创建、导入的一步 | 产品排队锁（共享）→ 产品状态行 `FOR SHARE` → 插入设备 → 用量行 → 规则范围时钟行 |
  | 删除设备（用户删除；`device-dom-product` 每批按设备 id 排序） | （产品清理时先取产品排队锁（独占）与产品状态行 `FOR UPDATE`）→ 设备行 `FOR UPDATE` → 查出该设备所在的静态分组，按 id 排序后对分组行 `FOR UPDATE`（跳过已删除的分组；`device-dom-product` 对整批设备所在的全部分组一次排序加锁，再逐台删除，批次之间不因分组顺序互等）→ 删除成员行、各分组 `member_count` 减去对应行数 → 删除连接状态行 → 用量行 → 规则范围时钟行 |
  | 分组成员增删 | 设备行按 id 排序 `FOR KEY SHARE`（加锁后复核未删除）→ 分组行 `FOR UPDATE` → 成员行 → 分组的 `member_count` |
  | 删除分组 | 分组行 `FOR UPDATE` → 分批删除成员行 → 用量行（分组数 − 1） |
  | 状态事件（第 6.6 节） | 设备行 `FOR KEY SHARE`（加锁后复核未删除）→ 连接状态行 UPSERT → 需要时更新设备行的激活时间。P4 改为：批内有设备需要写激活时间时，整批设备行按 id 排序 `FOR NO KEY UPDATE`，避免在事务内升级行锁（[网关与子设备](p4-gateway.md)第 5.3 节） |

  建设备对产品状态行只持共享锁，多个建设备事务互不阻塞。产品排队锁是按租户与产品取键的事务级 advisory lock，按到达顺序授予：建设备等待用量行时仍持有共享锁，只靠行锁时持续重叠的 `FOR SHARE` 会让写墓碑一直等待；有了排队锁，墓碑事务开始等待后，新的建设备事务排在它之后。`FOR KEY SHARE` 与更新激活时间、分组成员增删互不阻塞，只与删除设备的 `FOR UPDATE` 串行化，因此成员增删与状态事件不会给已删除的设备留下成员行或连接状态行；用量行与规则范围时钟行在事务末尾更新，持锁最短。所有事务都按同一方向取锁，不形成环（PG-44）。
- 产品存在性在事务前经缓存判断（快速失败），产品删除与建设备的竞态由墓碑行在事务内串行化（第 6.5 节），不依赖缓存。
- 同名冲突用 `ON CONFLICT … DO NOTHING`（重复部分唯一索引的谓词，PG-33），不产生使事务中止的 23505。

### 6.2 批量创建

- 请求为 1～500 个 `CreateDeviceRequest`，必须属于同一产品与同一部门（否则 `INVALID_ARGUMENT`，`field.requests`）；请求内 `deviceName` 重复返回 `INVALID_ARGUMENT`。
- 按租户限流（D16）→ 产品与部门校验一次 → 事务外生成并加密全部密钥 → 一个事务：产品状态行 `FOR SHARE`，一条多行 `INSERT … ON CONFLICT DO NOTHING RETURNING id, name`（id 由应用预先生成），返回行数小于请求数时以第一个冲突的名字返回 `DEVICE_NAME_DUPLICATED`（metadata `device_name`）并回滚；每台设备一条 `device.changed` 与一条审计；用量行一次加 N。
- 原子语义（API-21）：任一项失败则全部不创建。响应 `BatchCreateDevicesResponse` 按请求顺序返回每台设备与其明文密钥。
- 500 台设备的事务约 1000 条 outbox 记录，device 的 relay 每批 500 条（第 11 节），约 1 秒内发布完（第 12 节）。批量创建、导入与产品删除清理的高峰会让普通记录积压，吊销类事件经 relay 的优先发布不排在它们之后（第 10 节「总量」）。

### 6.3 重置与查看密钥

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant S as device biz
  participant D as PostgreSQL
  participant K as KMS（Envelope）
  alt ResetDeviceSecret（USER、APP）
    C->>S: ResetDeviceSecret（可带 etag）
    S->>S: 密钥操作限额扣减 1 台（超出返回 RATE_LIMITED）
    S->>S: 生成新 deviceSecret，事务外加密
    S->>D: InTx(tenant)：FOR UPDATE 读设备（BOLA 与数据范围，不可见返回 DEVICE_NOT_FOUND；etag）
    S->>D: 覆盖密文、credential_revision + 1、revision + 1
    S->>D: outbox：device.changed（CHANGE_SECRET_RESET）、device.access_revoked（REASON_CREDENTIAL_RESET）、audit.device.device.secret_reset
    D-->>S: 提交
    S-->>C: ResetDeviceSecretResponse（Device + 新明文）
  else RevealDeviceSecret / BatchRevealDeviceSecrets（只允许 USER）
    C->>S: Reveal（1 个或 ≤ 500 个设备）
    S->>S: 代租户主体（HomeTenantID 非空）返回 PERMISSION_DENIED
    S->>S: 密钥操作限额按台数扣减（超出返回 RATE_LIMITED）
    S->>D: 只读事务(tenant)：读密文与 key_version（全部可见才继续，否则 DEVICE_NOT_FOUND）
    S->>K: 事务外解密，明文只留在内存中
    alt 解密失败
      S-->>C: UNAVAILABLE（尚无任何写入）
    else 解密成功
      S->>D: InTx(tenant)：每台设备一条 audit.device.device.secret_revealed（不含密钥）
      alt 提交失败
        S-->>C: UNAVAILABLE（丢弃明文）
      else 提交成功
        S-->>C: 明文
      end
    end
  end
```

- 查看先解密、再提交审计、最后返回明文（同 product §6.6）：审计写不进去就不返回明文；解密失败时没有已提交的副作用，apigw 释放幂等占位后重试是安全的。
- 密钥操作限额（D16 `ratelimit.secret_devices`）按设备数计，单台与批量的查看、重置共用，在任何解密与写入之前判定：应用凭据或被透传的管理员令牌泄露时，读出或接管整个设备群所需的时间远长于告警窗口（第 12、14 节）。
- 重置没有宽限期：旧密钥立即失效。已上线的设备由 connector 按 `access_revoked` 踢线（`credential_reset`），设备用新密钥重连（协议 §11.7）。
- 单测：审计写入失败时响应不含明文；解密失败时没有审计记录；应用主体查看被拒；平台管理员代租户查看与批量查看被拒；批量查看中有一个不可见设备时整体返回 `DEVICE_NOT_FOUND` 且没有审计。

### 6.4 禁用、启用、删除与下游失效

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant S as device biz
  participant D as PostgreSQL
  participant R as outbox relay（leader）
  participant N as NATS DOMAIN
  participant CN as connector 各副本（P2，core 订阅）
  participant CK as connector-dom-device（P2，durable）
  C->>S: DisableDevice / EnableDevice / DeleteDevice（可带 etag）
  S->>D: InTx(tenant)：FOR UPDATE 读设备（BOLA、数据范围、etag）
  alt 状态已是目标值（禁用已禁用的设备等）
    S-->>C: 当前 Device（无写入、无事件、无审计）
  else 有变化
    S->>D: 写 enabled 或 deleted_at，revision + 1；删除时清空密文，锁所在分组并删除成员行、member_count 相应减少，删除连接状态行，最后用量行 − 1
    S->>D: outbox：device.changed、需要时 device.access_revoked 与 device.deleted、审计
    D-->>S: 提交
    S-->>C: Device 或 Empty
    R->>N: 发布领域事件
    N-->>CN: device.changed：按 (device_id, revision) 失效认证上下文缓存
    N->>CK: device.access_revoked：写吊销水位，查会话注册表，经 iot.node.{node}.ctl 踢线（0x98，不防抖）
  end
```

| 操作 | `device.changed`（`change`） | `device.access_revoked`（`reason`） | `device.deleted` |
|---|---|---|---|
| 创建、批量创建、导入 | `CHANGE_CREATED`（清除 connector 的负缓存） | — | — |
| 禁用 | `CHANGE_DISABLED` | `REASON_DISABLED` | — |
| 启用 | `CHANGE_ENABLED` | — | — |
| 重置密钥 | `CHANGE_SECRET_RESET` | `REASON_CREDENTIAL_RESET` | — |
| 删除（用户、产品墓碑清理） | `CHANGE_DELETED` | `REASON_DELETED` | 是 |
| 修改昵称、标签、位置、部门；查看密钥；分组变化 | P1 不发布（认证上下文不受影响，P1 没有消费方）；标签、部门与分组成员的变化事件随 D-N-25 以兼容新增的方式发布 | — | — |

- 删除允许墓碑产品下的设备（P-N-2）；删除后同名设备可以再创建（D2）。
- 清理回执与设备行的物理删除在 P4（D-N-5，[清理与注销](p4-purge.md)第 7.1 节）；P1 的软删除行保留（不含密文），不出现在任何 API 中，P4 的批次循环按 `purge_id` 为空补清此前删除的设备；增长上界与监控见第 12 节。

### 6.5 产品删除：`device-dom-product`（P-N-2）

```mermaid
sequenceDiagram
  autonumber
  participant N as NATS DOMAIN
  participant H as device-dom-product
  participant P as product InternalService
  participant D as PostgreSQL
  N->>H: dom.product.product.deleted（ce-tenant、ce-time、aggregate_id = 产品 ID）
  H->>H: 校验 ce-tenant 与 DomainEvent.tenant_id 一致（否则 Permanent → DLQ）
  H->>P: ResolveProductConfig(ByID(租户, 产品))，PRODUCT_NOT_FOUND 时再 ResolveProductConfig(ByProductKey(载荷 product_key))（均绕过缓存，1s）
  alt 任一返回产品（产品仍存在，或载荷的 product_key 仍属于存活的产品）
    H->>H: 不写墓碑、不删除；Permanent → DLQ，计数 unverified 并告警
  else product 不可用
    H->>H: Retry（NAK 退避重投）
  else 两次都 PRODUCT_NOT_FOUND
    H->>D: InTx(tenant)：取独占排队锁，INSERT device_product_state … ON CONFLICT DO NOTHING；SELECT … FOR UPDATE
    H->>D: 墓碑为空时写 tombstone_time = now、product_delete_time = ce-time 限定到 [T − 24h, T]（已有墓碑保持不变）
    H->>D: 取 created_at > product_delete_time − 5min 且未删除的最早 500 台，按 id 排序加锁；整批设备所在的分组按 id 排序 FOR UPDATE；逐台软删除（同第 6.4 节，含分组成员与连接状态）、用量 − n、事件与审计（system:device）
    opt 加锁后结果为空
      H->>D: 用新语句按同一窗口检查是否仍有未删除设备
    end
    D-->>H: 提交
    loop 仍有窗口内的设备
      H->>D: 下一个事务（同上，每批 500 台）
    end
    H->>D: 计数恰在下界或更早创建、仍未删除的设备（只读）
    opt 数量 > 0
      H->>H: iot_device_product_tombstone_retained_devices_total 增加该数量，WARN 日志（租户、产品、数量），告警
    end
    H-->>N: ack
  end
```

- **输入校验**：ce-type 不是 `iot.product.product.deleted.v1` 时 ack 并计为 `skipped`；`ce-tenant` 缺失或与 `DomainEvent.tenant_id` 不一致、`aggregate_type` 不是 `product`、`aggregate_id` 不是产品 ID、载荷 `product_key` 不满足 `^[A-Za-z0-9]{8,32}$`、缺少 `ce-time`，都按永久错误进 DLQ（不经核实，不计入 `iot_device_product_deletions_total`）。产品状态行不存在时以载荷的 `product_key` 建行（新行直接带墓碑）；该键在建行前已经过核实（见下一条），不属于任何存活的产品；本库中该键已被另一产品 ID 的状态行占用（只可能是已删除的产品，事件伪造或数据不一致）时不建行、按内部错误重投直至 DLQ，不影响那个产品。
- **墓碑只写一次。** `product_delete_time` 固定为首次成功立碑所用的裁剪值。只软删除窗口内未删除的设备，重投沿用原值继续清理，不用 inbox。保留设备的计数在重投时会重复上报，告警按「出现过」判定（`increase > 0`）。
- **核实**：data-api 持有 `dom.>` 的重放权（MQ-65 补充），墓碑与删除不可逆，因此先向 product 核实（第 14 节 STRIDE「T」）：先按 `ByID(租户, aggregate_id)`，返回 `PRODUCT_NOT_FOUND` 后再按 `ByProductKey(载荷 product_key)`，两次都绕过缓存，都为 `PRODUCT_NOT_FOUND` 才写墓碑。只核实产品 ID 时，伪造的事件可以用随机产品 ID 配上同租户在用产品的 `product_key`，在该产品尚无状态行（还没建过设备）时抢先建一行带墓碑的状态行，占住唯一键 `(tenant_id, product_key)`，使该产品此后无法建设备、DSL 的 `product_key` 解析到伪造的 ID；`product_key` 由 product 分配、全局唯一且不复用，按键核实为 `PRODUCT_NOT_FOUND` 时它只可能属于已删除的产品或从未分配。核实结果「产品仍存在」或「`product_key` 仍属于存活的产品」属于永久错误（重投不会改变），直接进 DLQ，计为 `unverified`。
- **两次核实都不能证明消息头的删除时间。** 核实后、进入清理事务前取时 `T`，将 `ce-time` 限定到 `[T − 24h, T]`，再减 5 分钟得到设备筛选下界。最早可追溯到 `T − 24h − 5min`，恰在边界的设备保留。若首批回滚，重试重新取时。若首次立碑用的 `T` 距原始事件已超过 24 小时，竞态设备也可能落在保留范围。
- **空批复核。** [查询](../../services/device/internal/data/product_deleted.go)先选最早的 500 台再加锁。若等锁期间这些候选全部被删，返回零行时后面仍可能有设备。[清理循环](../../services/device/internal/biz/product_deleted.go)在空批事务中用下一条 READ COMMITTED 语句按同一租户、产品、未删除条件和冻结窗口执行 `EXISTS`。有余项则提交当前批次，另起下一批。只有复核为空且提交成功才统计保留设备。查询或提交失败走重投。见 [501 台并发回归](../../services/device/internal/data/product_deleted_integration_test.go)。
- **旧版仍可能提前确认消息。** 新版提交一批后，重投给旧版仍可能漏掉余项。上线前按租户分批核对已有墓碑的产品及其冻结窗口内未删除的设备。停止旧版拉取并等在途批次退出后再复查，覆盖混跑期间旧版已确认的消息。仅替换副本不会自动重投已确认的消息。对这些余项沿用保留设备的人工核实流程，核准处置后复查窗口是否已空。
- **保留设备仍可列出且占用配额。** 墓碑提交后，device 新查认证上下文返回 `DEVICE_NOT_FOUND`。保留设备未经软删除，不会因此发布 `device.access_revoked`。connector 的产品配置与设备认证缓存仍可能命中旧值，沿用第 6.7 节的失效和主动复核规则。按 [IotDeviceRetainedUnderDeletedProduct 手册](../ops/runbooks/device/iot-device-retained-under-deleted-product.md)核对事件、墓碑与设备创建时间，经租户和产品负责人确认后，只对批准的设备用 `DeleteDevice` 删除。仍有竞态设备就不能判定 P-N-2 通过。需要继续使用的设备在新产品下重新创建。
- **建设备**：墓碑写入之后，建设备、批量创建与导入的事务在 `FOR SHARE` 时看到墓碑即返回 `DEVICE_PRODUCT_NOT_FOUND`（导入时该步全部行以此失败）。
- 消费者参数：MaxDeliver 12（有副作用但以状态实现幂等，提高投递次数以容忍 product 约 10 分钟的不可用，第 10 节），AckWait 30s，HandlerTimeout 24s；分批删除使单个事务 < 1s。

### 6.6 状态落库：`device-status`

```mermaid
sequenceDiagram
  autonumber
  participant P as processor（P2）
  participant S as scheduler（P2，离线防抖）
  participant N as NATS EVENTS_p
  participant H as device-status
  participant D as PostgreSQL
  P->>S: 断开：Schedule 防抖（epoch）
  S-->>P: 防抖到期（期间未以更大 epoch 上线）
  P->>N: iot.evt.{p}.status.{tenant}.{pid}（DeviceEvent STATUS，epoch、state、reason）
  N->>H: 拉取（BatchSize 100）
  H->>H: ce-type 不是状态事件时 ack，计为 skipped（MQ-51）；type≠STATUS、subject 的租户段 ≠ ce-tenant ≠ tenant_id 或字段非法时 Permanent，计为 invalid
  H->>D: InTx(tenant)：SELECT activate_time FROM device WHERE tenant_id = ? AND id = ? AND deleted_at IS NULL FOR KEY SHARE
  alt 无行（设备不存在或已删除，含等锁期间被删除）
    H-->>N: ack，计为 ignored
  else 设备存在
    H->>D: INSERT device_connectivity … ON CONFLICT (tenant_id, device_id) DO UPDATE … WHERE 按第 5.3 节合并规则更新
    opt activate_time 为空或晚于事件时间（与是否写入无关）
      H->>D: UPDATE device SET activate_time = event_time WHERE … AND (activate_time IS NULL OR activate_time > event_time)
    end
    D-->>H: 提交
    H-->>N: ack（写入计为 applied，被合并规则丢弃计为 stale）
  end
```

- 合并条件写在 SQL 中（`WHERE device_connectivity.epoch < EXCLUDED.epoch OR (… = … AND rank(…) < rank(EXCLUDED.state))`），并发投递与重投都得到相同结果，不需要 inbox；乱序到达的旧事件计为 `stale`。
- 先对设备行加 `FOR KEY SHARE`，与删除设备的 `FOR UPDATE` 串行化（第 6.1 节）：锁等待结束后数据库重新检查 `deleted_at`，设备已删除时得到 0 行，不会给已删除的设备留下连接状态行，激活时间也不会写到已删除的设备上。
- 写入不递增设备 `revision`，激活时间的写入也不改 `updated_at` 与 `updated_by`（激活是事件记录的事实，不是用户修改）；激活时间与合并结果解耦（第 5.3 节），P4 动态注册据此返回 6601。
- 字段校验：ce-type 不是 `iot.device.status.changed.v1` 时 ack 并计为 `skipped`（MQ-51，与第 6.5 节相同）；`state` 为 ONLINE / OFFLINE / SLEEP 之一、`epoch` ≥ 0、`reason` ≤ 32 字节且不含 NUL（PostgreSQL `text` 不接受，写入失败会被当作暂时错误重投）、`protocol` 为已知枚举（存小写协议名，未指定为空串）、`event_time` 存在，否则与租户不一致同样计为 `invalid` 并进 DLQ。与已存值相同的 `(epoch, state)`（重投、重复）不写入，计为 `stale`。连接状态行与激活时间写入时的主体为 `system:device`。
- **按批处理**：上图是一条事件的处理过程，实际由 `pkg/mq` 的批量 Handler 每次交付至多 100 条，按租户分事务，三条语句都以数组参数一次处理该租户的全部设备。同一设备在批内合并为一次写入：连接状态取 `(epoch, 状态秩)` 最大的事件，激活时间取全部事件中最早的时间。设备行与连接状态行都按设备 ID 升序加锁，两批包含相同设备时不会死锁。结果逐条返回：格式非法的事件单独进 DLQ；一个租户写入失败时只有该租户的事件退避重投，不影响同批的其他租户。按到达顺序能取代同批前面事件的，结果与该设备的写入结果相同（`applied` 或 `stale`），不能取代的计为 `stale`。
- 高频路径不逐条打 INFO 日志（LOG-60）；每批一个 span，以 span link 关联各条消息（OBS-43）。
- `stale` 按状态区分含义（指标 `iot_device_status_events_total` 的 `state` 标签，第 15 节）：过期的 OFFLINE 是正常现象，会话接管（`session_taken_over`）与回收者重复补发都会产生；过期的 ONLINE 说明新会话的 epoch 没有大于已存值，设备会一直显示为旧状态，由 `IotDeviceStatusStaleSpike` 告警。
- 生产方：状态事件只由 processor 产出（DLQ 重放由 data-api 发布）。模拟上行不会产生状态事件（共享契约 §5.13）。离线事件在防抖期满、且没有更大 epoch 的会话时产出，沿用断开信封的 mid、epoch 与断开时间；connector 节点宕机时，由其选主的回收者在节点租约过期后补发 `DISCONNECT(node_down)`，之后走同样的防抖（`docs/design/data-plane.md` §5.2、§5.3）。回收者重启或切换造成的重复离线事件（epoch 相同）按本节的合并规则计为 `stale`。
- 同一设备的事件落在同一分区，但不保证按序处理：每分区 2 个并发与多个副本都可能使同一设备的两条事件交错，结果由合并条件与行锁保证，与到达顺序无关。

**消费者参数**（每个 `EVENTS_{p}` 一个 durable；P1 的参数按合成事件确定，下表为 P2 真实流量下的取值）：

| 参数 | 值 | 依据 |
|---|---|---|
| 处理模式与并发 | 批量，每分区 2 批并发（每副本 16） | 重连尖峰约 3400 条/秒（共享契约 §13.3）。逐条事务的吞吐足够，但每条约占数据库与 device 合计 1.4 ms 以上的 CPU，尖峰时与认证、建会话争用（第 12 节） |
| MaxBatch / MaxWait | 100 / 100 ms | 尖峰时 2 个副本各在每个分区收到约 210 条/秒，100 ms 凑成约 20 条；处理变慢时排队的消息自动凑成更大的批。低流量时状态最多晚 100 ms 可见，变化时间取自事件，不受影响 |
| BatchSize | 100 | 每分区到达约 425 条/秒，一次拉取约 0.25 秒的量 |
| MaxAckPending | 1500 | MQ-53：4 个副本 × (100 + 2 × 100) = 1200，余 300 条供退避重投 |
| AckWait / HandlerTimeout | 30s / 10s | 单条约 5 ms；事务等待行锁或故障切换时由 HandlerTimeout 截止并退避重投；已拉取未处理的消息由 `pkg/mq` 续期，不受 AckWait 限制 |
| MaxDeliver | 20 | 条件 UPSERT 天然幂等，按 MQ-49 退避可容忍约 30 分钟的 PostgreSQL 不可用（第 10 节） |
| 业务连接池 | 每副本占用 16 个连接 | 与并发相同（第 12 节的分池） |

- PostgreSQL 不可用时失败的批逐条退避，不暂停拉取：在途达到 1500 条后该分区停止投递，其余积压留在 EVENTS（保留 24 小时）；恢复后，已退避的消息至多再等一个退避间隔（不超过故障时长，上限 5 分钟），新事件不等待它们。这些消息晚到不影响结果。

集成测试经 `mq.EventSubject` 发布合成事件，P2 e2e 使用 processor 产出的真实事件。

### 6.7 认证上下文（契约 P1，调用方 connector 在 P2）

```mermaid
sequenceDiagram
  autonumber
  participant CN as connector（pkg/deviceclient，P2）
  participant S as device InternalService
  participant PC as productclient（缓存）
  participant D as PostgreSQL
  participant K as Envelope（DEK 缓存）
  CN->>CN: protocol/identity 校验 {pk}.{dn}；按 (pk, dn) 查进程内缓存
  alt 未命中、已过 TTL 或 revision 小于已观测值
    CN->>S: ResolveDeviceAuthContext(product_key, device_name)（singleflight）
    S->>PC: Config(ByProductKey(pk))
    alt 产品不存在
      S-->>CN: DEVICE_NOT_FOUND
    else 产品存在
      S->>D: InTx(产品所属租户，只读)：按 (product_id, name) 读未删除的设备，并检查 device_product_state 无墓碑
      alt 不存在
        S-->>CN: DEVICE_NOT_FOUND（connector 负缓存 ≤ 30 秒）
      else 存在
        S->>K: 解密 deviceSecret
        S-->>CN: DeviceAuthContext（明文密钥、租户 / 产品 / 设备 ID、disabled、revision、credential_revision）
      end
    end
  end
  CN->>CN: 校验 et 窗口与 HMAC；通过后再检查 disabled 与节点类型（协议 §2.10）
```

- 设备不存在、已删除、产品不存在或有墓碑都返回 `DEVICE_NOT_FOUND`，connector 映射为与签名错误相同的原因码（协议 §2.10，避免枚举设备）。禁用的设备照常返回上下文（`disabled=true`），由 connector 在签名通过后拒绝（0x87）。product 不可用时原样返回 `UNAVAILABLE`（不当作设备不存在，connector 不做负缓存）；设备身份（第 6.12 节）同样如此。
- 只读主库（调用方按 `revision` 判断新旧，副本延迟会返回比已广播的值更旧的结果）；一次产品缓存查询、一次唯一索引查询与一次 DEK 缓存内的解密。
- 调用方只有 connector，device 不对它限流；到达率由 connector 限定：每节点建连引起的回源不超过 1000 次/秒，主动复核不超过 500 次/秒，4 个节点合计不超过 6000 次/秒（[connector 设计](connector.md) 第 12 节），低于第 12 节的单副本容量。
- 缓存与失效协议由 ADR-0035 约定（`pkg/deviceclient` 在 P2 实现，D-N-1）：按 `(pk, dn)` 缓存，TTL 5 分钟 ± 10% 抖动；按 `(device_id, revision)` 记录已观测值，`device_id` 相同时广播只提升 revision，`device_id` 不同（删除后同名重建）时直接替换、不计回退告警；重连与 slow consumer 时标记待复核并限速回源；负缓存 ≤ 30 秒，`CHANGE_CREATED` 无论 revision 大小都清除；用缓存的密钥校验签名失败或 DTLS-PSK 握手失败时，按键限速回源复核一次；正缓存、负缓存与已观测表都是有界 LRU，负缓存只接收存在的 `productKey`；缓存键不含租户是 SEC-55 的登记例外（`productKey` 全平台唯一），缓存值带 `tenant_id`。
- 吊销不依赖广播送达（ADR-0035 约定 4）：`connector-dom-device` 先把事件的 `revision` 作为该设备的吊销水位写入 connector 的 Valkey（按 `device_id` 单独存键，键中带租户，TTL 不短于令牌最长有效期 7 天加认证缓存 TTL），经 `WAITAOF` 持久化后再踢线；只踢 `device_id` 与事件相同且会话 `revision` 更小的会话，子设备只注销子设备会话、不断开网关。任何副本经任一路径（MQTT CONNECT、HTTP `/v1/auth` 与 CoAP `/auth` 换取令牌、DTLS-PSK 握手与会话恢复、LwM2M Register 与唤醒、`combine/login` 与 `batch_login`）建立会话时，在写会话的 Lua 中按所用认证上下文的 `device_id` 读取水位，`revision` 低于水位即拒绝，并绕过缓存回源；换取令牌时比较通过后才签发令牌。因此某个副本漏收广播或条目处于待复核状态时，被禁用、重置或删除的设备也不能用旧上下文重新上线；同名设备删除后重建时，新旧设备的水位互不覆盖。
- 水位的纠偏：回源从主库拿到的权威结果与水位属于同一 `device_id`、而 `revision` 仍低于水位时（伪造的 `access_revoked` 或权威库主库切换、PITR 丢失了已发布事件的事务），以权威结果为准：把水位下调为权威 `revision`，设备未禁用且凭证一致时允许建立会话，并计数告警。被吊销的设备不受影响：权威结果本身就是禁用、新凭证或 `DEVICE_NOT_FOUND`。
- 在线会话的主动复核：每个在线会话所依据的认证上下文在缓存 TTL 到期时由所在节点主动回源。回源或经 `device.changed` 广播刷新时，若发现 `disabled=true`、`credential_revision` 变化、`device_id` 变化或结果为 `DEVICE_NOT_FOUND`，就断开本节点上基于旧上下文建立的会话。广播至多一次、可能丢失，因此 `connector-dom-device` 停止且广播丢失时，已建立会话的吊销上限约为一个 TTL（ADR-0035 约定 4）。
- 状态丢失：水位所在 slot 的代标记缺失或被覆盖（Valkey 数据丢失、durable 新建或缺口、进入 DLQ）时，缓存条目回源后才能使用，HTTP / CoAP 令牌失效；Valkey 不可用时上线与令牌校验被拒绝（ADR-0035 约定 4）。

### 6.8 导入任务

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant S as device service / biz
  participant O as S3 iot-exports
  participant D as PostgreSQL
  participant T as device-task-import（TASKS 流）
  C->>S: GenerateDeviceImportUploadUrl(content_length_bytes)
  S->>S: 追加校验 device:device:create；按租户限流（ratelimit.batch）
  S->>D: InTx：用量行当日上传数 + 1（不超过 quota.import_uploads_per_tenant_per_day）、审计 upload_url_generated（不含 URL）
  S-->>C: upload_id、预签名 PUT URL（15 分钟，大小、类型与 x-amz-meta-creator 签入）
  C->>O: PUT {tenantId}/device/uploads/{upload_id}.csv
  C->>S: CreateDeviceImportTask(product, department, upload_id, request_id)
  S->>S: 追加校验 device:device:create；按租户限流；产品（含节点类型）、部门校验（同 6.1）
  S->>O: HEAD 对象（存在、大小 ≤ 5 MiB、元数据 creator 等于调用方，否则 DEVICE_IMPORT_FILE_INVALID）
  S->>D: InTx：INSERT device_task（QUEUED，参数与创建者快照）、用量行活动任务 + 1、outbox：task.device.import（step 0）、审计
  S-->>C: DeviceImportTask（QUEUED）
  T->>S: step 0
  S->>O: GET 源文件（≤ 5 MiB）
  S->>S: 解析 CSV，逐行校验格式与文件内重名
  S->>D: InTx：锁任务行（QUEUED → RUNNING；已请求取消则 CANCELED）；批量写入 device_import_row（pending / invalid）、total_rows、检查点 step 1、outbox：step 1
  loop 每步 ≤ 500 个 pending 行
    T->>S: step n
    S->>O: 只在 step 1：DELETE 源文件（事务外、幂等，失败只记日志与计数，由生命周期兜底）
    S->>S: 读取本批 pending 行，预生成设备 ID，生成并加密本批密钥（事务外）
    S->>D: InTx：任务行 FOR UPDATE；状态不是 RUNNING 或步骤号不一致则 ack 跳过；已请求取消则框架不调用本步 Apply（不写设备与暂存行），记下目标 CANCELED 并排入收尾
    S->>D: 产品状态行 FOR SHARE（墓碑：本批与其余 pending 行 failed（DEVICE_PRODUCT_NOT_FOUND），Finish（目标 FAILED））；SAVEPOINT；多行 INSERT device ON CONFLICT DO NOTHING RETURNING id, name；用量行条件更新
    alt 用量不足
      S->>D: ROLLBACK TO SAVEPOINT；本批行 failed（QUOTA_EXCEEDED），Finish（目标 FAILED）
    else 成功
      S->>D: 按返回的 id 回填行状态 created，未返回的行 failed（DEVICE_NAME_DUPLICATED）；事件与审计；累计计数、进度与检查点；还有 pending 行则 outbox：下一步，否则 Finish（目标 SUCCEEDED）
    end
  end
  T->>S: 收尾步骤（框架只核对状态与步骤号，不检查取消标记）
  S->>O: DELETE 源文件（幂等：首步之后被取消、或首步已没有 pending 行时由这里删除）
  S->>D: 读取失败行、成功行与仍为 pending 的行（短事务）
  S->>O: PUT failures.csv（pending 行写为 NOT_PROCESSED）、result.csv
  S->>D: InTx：pending 行置 failed（NOT_PROCESSED）并累计进 failed_count、结果文件；框架置 pending_state 为终态、end_time；终态钩子：删除本任务的暂存行、用量行活动任务 − 1
```

- **一步一事务**：建设备、暂存行状态与任务检查点在同一个事务内提交，步骤消息经 outbox 与之同事务入队，因此任意时刻杀掉执行者都不会重复建设备或漏建（ADR-0036）；消息重投时步骤号不一致即跳过。
- **行状态**：`pending`（待处理）、`invalid`（格式不合法或文件内重名，首步判定）、`created`、`failed`（`reason` 区分与已有设备重名、配额不足、产品已删除、未处理）。按预先生成的设备 ID 回填，同一批中不会有两行对应同一台设备（文件内重名已在首步剔除）。
- **收尾**（`pkg/lro` 的收尾阶段，第 16 节）：成功、取消、配额不足与产品已删除都不直接进入终态，而是记下目标终态（任务行的 `pending_state`，`error` 同时写入）并经 outbox 排入收尾步骤：成功与两种失败由本步 `Apply` 调用 `sc.Finish`（配额不足只标记本批行，产品已删除标记本批与其余 pending 行）；取消由框架在锁住任务行、看到取消标记时直接写入，不调用本步 `Apply`。收尾步骤是导入的 `Finalizer`，负责处理剩余未完成的业务行：事务外读取暂存行，写出 `failures.csv`（仍为 pending 的行写为 `NOT_PROCESSED`）与 `result.csv`；事务内把 pending 行置为 `failed`（`NOT_PROCESSED`）并累计进 `failed_count`，记录结果文件，之后框架置 `pending_state` 为终态并调用终态钩子删除暂存行。收尾步骤不检查取消标记，只核对状态与步骤号，因此恰好执行一次（重投按步骤号去重）。收尾期间任务仍为 RUNNING，通常只多一步。取消或失败前已建成的设备都列在 `result.csv` 中，用户可以据此经批量查看取得密钥（D3）。计数（成功、失败、总行数）每步累计写入 `result`，任何终态都有计数，取消与配额不足时的 `failed_count` 含 `NOT_PROCESSED` 行。
- **不生成明细文件的路径**：排队中被取消（尚无暂存行，也没有建设备）、首步判定文件整体不合法（`error` 已说明原因）、超过 `stuck_after` 被清理（含收尾期间）、步骤或收尾步骤返回永久错误或最后一次投递仍失败（无法可靠写文件）。这些任务只有 `error` 与已累计的计数，签发下载地址返回 `DEVICE_TASK_FILE_UNAVAILABLE`（`rule=absent`），proto 注释同步写明。
- **配额**：每步在 SAVEPOINT 之后插入设备、最后条件更新用量行；不足时回滚到保存点（设备不插入），在同一事务内把本批行标为 `QUOTA_EXCEEDED`，其余未处理的行由收尾步骤计为 `NOT_PROCESSED`，任务经收尾以 `QUOTA_EXCEEDED` 失败。剩余配额只够部分行时整批失败是有意的语义：一步要么全部按行判定、要么整体不生效，不出现「配额刚好用尽的半批」。
- **取消**：`CancelDeviceImportTask` 设置取消标记；QUEUED 的任务直接变为 CANCELED；RUNNING 的任务由执行者在下一步的事务内锁住任务行后检查取消标记，看到取消就不调用该步的 `Apply`、记下目标 CANCELED 并排入收尾，收尾步骤把未处理的行计为 `NOT_PROCESSED`、写出明细后置为 CANCELED。取消请求与步骤事务都要锁任务行，因此取消请求提交之后不会再有设备被创建；已创建的设备保留。已在收尾中的任务（`pending_state` 非空）不再改变去向：目标为 CANCELED（已请求取消）时返回当前任务，目标为 SUCCEEDED 或 FAILED 时返回 `DEVICE_TASK_FINISHED`（metadata `state` 为目标终态），都不写审计；已请求取消或已是 CANCELED 时再次取消返回当前任务（不写审计）；SUCCEEDED、FAILED 返回 `DEVICE_TASK_FINISHED`。
- **产品被删除**：某一步看到墓碑时该步全部行与其余 pending 行失败为 `DEVICE_PRODUCT_NOT_FOUND`，任务经收尾以该原因失败。
- **上传的签发者**：签发上传地址时把调用方的主体标识作为对象元数据 `x-amz-meta-creator` 签入预签名 URL（客户端按响应的 `headers` 原样携带，缺少或改动即签名不符）；创建任务时 HEAD 核对它等于调用方，不一致与对象不存在一样返回 `DEVICE_IMPORT_FILE_INVALID`（`rule=upload_not_found`）。同租户的其他用户即使从审计或任务资源得知 `upload_id`，也不能用别人上传的文件建任务。不强制「一个上传只用一次」：能重复引用的只有签发者本人，前一个任务的首步删除源文件后，后一个任务以 `upload_not_found` 失败；并发解析同一文件时后建设备的行按重名失败，不产生重复设备。
- **审计操作者与创建者**：任务创建者（任务行的创建者快照），设备的 `created_by` / `updated_by` 同样取它，`SELF` 范围的创建者能看到自己导入的设备；审计记录的 `request_id` 取任务 ID。
- **限额**：每租户活动任务 ≤ 5（`QUOTA_EXCEEDED`，quota=`active_tasks_per_tenant`）；全部副本合计在途的任务步骤由 `device-task-import` / `device-task-export` 的 MaxAckPending 限定（默认 2 / 2，第 10 节）。导入的在途步骤数约束 outbox 的产出速率；吊销类事件经 relay 优先发布，不受导入高峰影响（第 10 节，T5 实测）。

### 6.9 导出任务

- `CreateDeviceExportTask(filter)`：追加校验 `device:device:read`（D18）；按租户限流（`ratelimit.batch`）；解析并校验 DSL，保存规范化条件与**创建者的数据范围快照**（范围类型、部门 ID、创建者 `created_by`；不展开）；任务行、活动任务数、当日导出任务数（`quota.export_tasks_per_tenant_per_day`）与首步消息同事务写入。
- 执行（ADR-0036 的事务步骤，每步耗时有界，不依赖 `InProgress` 续期）：
  1. **step 0**：以服务身份展开范围快照（`ORG_AND_BELOW` 经 iam 展开）→ 编译 DSL → 计数（最多数到上限 + 1，超过时任务以 `DEVICE_EXPORT_LIMIT_EXCEEDED` 失败）→ `CreateMultipartUpload`（`{tenantId}/device/exports/{taskId}/devices.csv`）→ 事务内锁任务行，把 `upload_id`、总数、上界时间（首步开始时间）、空游标与**固化的查询条件**写入检查点，推进到 step 1。固化的查询条件是编译所需的全部输入：`product_key` 解析出的产品 ID、内联后的动态分组条件（规范形式；静态分组仍按成员子查询）与展开后的部门 ID 列表（iam `ExpandDepartments` 的结果上限 5000 个，约 185 KB，检查点上限因此为 256 KiB，第 8.2 节）。后续步骤只读取检查点、按同一份输入编译，不再访问 iam 与分组表的条件：导出中途修改动态分组条件或部门树不影响本任务，进度与首步计数口径一致。
  2. **step n**：按 `(created_at, id)` 键集逐页读取（每页 1000，每页一个独立的只读短事务，PG-43；与 step 0 的计数一样使用业务池中 `device-task-export` 的连接预算，不占查询池与按租户的查询名额，因此不会因其他租户的查询而返回 `RATE_LIMITED`），格式化并转义，直到缓冲达到约 8 MiB 或读完 → 以分片号 n 执行 `UploadPart`（事务外；重做时以同一分片号覆盖，结果相同）→ 事务内锁任务行，复核状态、步骤号与取消标记，记录分片号、ETag、游标与已导出行数，推进到 step n+1 或最后一步。
  3. **最后一步**：`CompleteMultipartUpload`（重做时若已完成，以 `Head` 确认对象存在且大小一致即视为完成）→ 事务内置 SUCCEEDED（终态钩子扣减活动任务数）。
  4. **失败与取消**：导出不注册收尾步骤，取消与失败直接进入终态（没有部分结果文件，签发下载地址返回 `rule=absent`）；任何 FAILED、CANCELED 都由 `pkg/lro` 在终态事务提交后调用 `AfterTerminal`，device 在其中按检查点的 `upload_id` 执行 `AbortMultipartUpload`（失败只计数），清理置失败与最后一次投递失败的路径同样经过它；进程崩溃留下的、以及 step 0 已创建但因取消或重投没有记入检查点的未完成分片，由 `iot-exports` 的 `AbortIncompleteMultipartUpload` 生命周期规则删除（生产存储由 D-N-26 配置并实测，P-D4 在 SeaweedFS 上实测，第 8.5 节）。
- 每步的最坏耗时由「约 8 MiB 的分片 + 读取到该大小所需的页数」决定，与导出总行数无关，`HandlerTimeout`（45s）足够；`export.max_rows` 因此可以按存储与用量设定，不受单步耗时约束。
- 对象在 `iot-exports` 生命周期（7 天）后删除；`result.file.expire_time` 为结束时间加生命周期天数，`expired` 按它与当前时间判定（不访问对象存储）。`progress_percent` 按已导出行数 / 首步计数计算，结束前至多 99，成功时为 100。

### 6.10 读取任务与结果

- **可见性**（对象级授权）：任务行保存创建者 `created_by`（资源字段 `creator`）。数据范围为 `ALL` 的调用方可以读取、取消、签发下载地址的范围是租户内全部任务；其他调用方只能访问 `created_by` 等于自己的任务，其余一律返回 `DEVICE_IMPORT_TASK_NOT_FOUND` / `DEVICE_EXPORT_TASK_NOT_FOUND`，`ListDevice*Tasks` 以同一条件过滤。理由：导出结果按创建者的范围快照生成，导入结果文件列出的设备与部门也可能在读者的范围之外，范围更小的用户不能借任务读到它们。
- `GetDeviceImportTask` / `GetDeviceExportTask` 按任务 ID 读取；任务资源只含结果文件的元数据（`TaskResultFile{size_bytes, expire_time, expired}`），不含下载地址。`ListDevice*Tasks` 按 `create_time desc` 分页（支持 `skip`），过滤 `state`、`create_time`、`creator`。
- 下载：`GenerateDeviceImportTaskDownloadUrl(name, file)` / `GenerateDeviceExportTaskDownloadUrl(name)` 校验可见性与文件状态（返回 `DEVICE_TASK_FILE_UNAVAILABLE`：任务未结束为 `rule=not_ready`，客户端稍后再试；已结束但没有该文件为 `rule=absent`，含导入无对应行或走不生成文件的终态路径、导出已失败或已取消，不会再有文件；已过期为 `rule=expired`），导出另需调用方具备 `device:device:read`（D18），签发 15 分钟的预签名 GET URL，并在事务内写审计 `download_url_generated`（`DeviceTaskDownloadAuditSummary`，不含 URL）后返回。URL 不落库、不写日志（LOG-50）。对象实际已缺失（如被生命周期提前删除）时 URL 照常签发，下载返回 404。
- 取消：已请求取消（`cancel_requested=true`）或已是 CANCELED 时返回当前任务（不写审计）；SUCCEEDED、FAILED，以及收尾中目标为 SUCCEEDED 或 FAILED 的导入任务返回 `DEVICE_TASK_FINISHED`（第 6.8 节、第 9.7 节）。单测：运行中的任务连续取消两次，只有一条审计；收尾中（目标 FAILED）的任务取消返回 `DEVICE_TASK_FINISHED` 且没有审计。

### 6.11 设备集合解析（契约 P1，调用方 P2 起）

```mermaid
sequenceDiagram
  autonumber
  participant J as command / connector / data-api / push / ota（服务身份）
  participant S as device InternalService
  participant I as iam 部门展开
  participant D as PostgreSQL（只读）
  J->>S: ResolveDeviceTargets（租户、目标：filter / group / device_ids / device_names、范围快照、page_token）
  S->>S: 解析 DSL（同第 5.5 节）；校验 page_token 的 FilterHash
  opt 范围快照为 DEPARTMENT_AND_BELOW
    S->>I: 展开部门（缓存）
  end
  S->>S: 按租户的设备集合解析并发（本租户超出时等待至多 200 ms，之后返回 RATE_LIMITED）
  S->>D: 查询池（满时按到达顺序等待）InTx(tenant，只读，语句超时 3s)：目标条件 AND 范围条件 AND 未删除，按键集取 ≤ page_size
  S-->>J: [(device_id, product_id, device_name)]、next_page_token、excluded_count
```

各调用方的用法：

| 调用方 | 用途 | 目标与到达率（P2 基线） |
|---|---|---|
| command | 单设备指令的对象级授权，取 `product_id` 与 `device_name`；Jobs（P4）解析目标 | 单个 `device_ids`，经 10 秒短时缓存后低于 100 次/秒 |
| connector 管理 API | 会话查询与踢线的对象级授权，取 `product_id` 与 `device_name` | 单个 `device_ids`，不缓存；人工操作，不计入容量 |
| data-api | 设备数据、日志与全链路查询的对象级授权；按设备元数据过滤（TD-23） | 单个 `device_ids`，或 `filter` / `group` 分页；与 Job 合计低于 50 页/秒 |
| push | 订阅设备的可见性，订阅时、每 5 分钟与部门树变化时刷新 | 每次 ≤ 1000 个 `device_ids`，按 5 分钟摊平约 33 次/秒 |

这些调用共用按租户的并发名额（每副本 2 个），名额占满时按到达顺序等待至多 200 ms。按设备 ID 解析一次约 2 ms，大量用户同时重连、刷新订阅与重读基线造成的瞬时并发由等待吸收，不影响同租户的指令。名额被慢查询长时间占用，或请求持续超出处理能力时，等不到名额的请求得到 `RATE_LIMITED`，command 与 connector 原样返回北向调用方，data-api 与 push 退避重试。

- 目标四选一：`filter`（DSL）、`group`（分组资源名）、`device_ids`（≤ 1000 个 ID）、`device_names`（某个产品下 ≤ 1000 个设备名，Jobs 的列表 / CSV 目标通常只有设备名）。后两者逐个按范围过滤，不存在、已删除或不可见的静默剔除并在响应中计数 `excluded_count`；产品不存在或属于他租户时全部剔除（`product_key` 与 DSL 一样按本租户的产品状态行解析，没有产品状态行即全部剔除）。墓碑产品仍有产品状态行，其下未删除的设备照常返回，与 DSL 目标和列表一致。device 新查认证上下文或设备身份时把墓碑产品当作不存在，保留设备按第 6.5 节由 `IotDeviceRetainedUnderDeletedProduct` 告警处置。动态分组按读取时保存的条件求值，条件无法解析（数据损坏）返回 `INTERNAL`，不归因于请求。
- 范围快照由调用方在用户创建 Job / OTA 任务时取自用户主体（`DataScope`、部门、发起者标识 `creator`，即该用户写入资源时的 `created_by`）。device 信任白名单调用方提供的快照（无法核实它来自真实用户），只保证结果不超出快照；调用方须保存并审计快照的来源用户（第 14 节已知缺口）。快照为空（`DATA_SCOPE_UNSPECIFIED`）时 fail closed 返回空集。
- 键集：DSL 目标与动态分组按 `(created_at, id)`，复用 `idx_device_tenant_id_created_at_id`（设备表没有 `(tenant_id, id)` 索引，按 `id` 排序会退化为跨租户的主键扫描或每页全量排序）；静态分组按成员的 `device_id` 键集（通常复用成员表的唯一索引，计划见第 8.6 节）；ID 与名称列表在 ≤ 1000 个条目内按列表顺序分页。顺序稳定、可续跑，但调用方不得依赖具体排序；单页 ≤ 1000，一次 Job 的全量遍历由调用方逐页拉取。页大小按本接口的默认值与上限规范化（`page_size=0` 取 1000、1000 不被截断），本接口用同一签名密钥另建一个带 P-D2 构造选项 `pagination.WithPageSizeLimits(1000, 1000)` 的 Codec，不套用管理列表的 20 / 500（T6 验收）。令牌摘要包含租户、目标种类与目标的规范形式（DSL 的规范形式、分组 ID、ID 或名称列表）以及范围快照（范围、排序后的部门 ID、`creator`），令牌中的位置按目标种类为 `(created_at, id)`、成员的 `device_id` 或列表下标。

### 6.12 设备身份（pki 签发证书前的核对，契约与实现 P1）

```mermaid
sequenceDiagram
  autonumber
  participant K as pki（服务身份）
  participant S as device InternalService
  participant PC as productclient（缓存）
  participant I as iam 部门展开
  participant D as PostgreSQL（主库，只读）
  K->>S: ResolveDeviceIdentity（租户、productKey、deviceName（取自 CN）、签发者的范围快照）
  S->>PC: Config(ByProductKey(pk))
  alt 产品不存在或属于其他租户
    S-->>K: DEVICE_NOT_FOUND
  else 产品属于该租户
    opt 范围快照为 DEPARTMENT_AND_BELOW 且有部门
      S->>I: 展开部门（缓存；iam 不可用时返回 UNAVAILABLE）
    end
    S->>D: InTx(tenant，只读)：按 (product_id, name) 读未删除的设备，检查无墓碑、在范围快照内
    alt 不存在或不可见
      S-->>K: DEVICE_NOT_FOUND
    else 存在
      S-->>K: product_id、device_id、disabled（不含密钥）
    end
  end
  K->>K: 签发证书，把证书指纹绑定到 device_id
```

- 协议 §2.7.1 要求证书 CN 为 `{pk}.{dn}`、连接时校验「证书指纹已绑定到该设备」。pki 在签发前经本接口确认设备存在、属于该租户并在发起者的数据范围内，再把指纹绑定到返回的 `device_id`；同名设备删除后重建时 `device_id` 不同，旧证书不能冒充新设备（D2）。
- 这一前提在连接时由 connector 兑现（D-N-23，P2）：connector 按证书指纹从 pki 取得绑定的 `device_id`（接口与失效规则见 ADR-0039，缓存与时限由 connector 设计给出），与认证上下文的 `device_id` 比较，不一致即拒绝。device 不存指纹，也不参与这一比较。
- 设备发起的证书轮换（协议 §7.6，P4）没有用户主体与范围快照：pki 以上行消息中经认证的 `device_id` 为准，不得按 `(pk, dn)` 调用本接口重新解析，否则同名重建后旧设备会拿到新设备的 `device_id`；轮换时经 P4 新增的 `BatchGetDeviceStatus` 核实设备仍存在且未禁用（D-N-24）。
- 调用方白名单只有 pki；不返回密钥；禁用的设备照常返回（`disabled=true`），是否签发由 pki 决定。证书吊销由 pki 负责。pki 在 P1 不消费 `dom.device.device.deleted` 自动吊销证书；证书仍绑定旧 `device_id`，设备已删除时 connector 取不到认证上下文，同名重建后绑定的 `device_id` 与认证上下文不一致，两种情况都拒绝连接（pki 设计第 5.3 节、ADR-0039，D-N-19）。

### 6.13 在线调试注入（P2）

用户在控制台以某台设备的身份发送一条上行报文，检查物模型、解析脚本与上报格式是否正确。注入的报文与真实上行走相同的处理路径，只是全程带 `simulated` 标记。

```mermaid
sequenceDiagram
  autonumber
  participant U as 控制台 / 应用（apigw）
  participant S as device DeviceService
  participant PC as productclient（缓存）
  participant D as PostgreSQL
  participant N as NATS UPLINK_p
  participant P as processor
  participant R as data / push
  U->>S: DebugDevice（name、topic、payload）
  S->>S: 权限码 device:device:debug、参数校验、按租户限流
  S->>D: 读设备（数据范围内、未删除）
  S->>PC: Config(ByID(租户, 产品))，自定义 Topic 未命中时 Recheck 一次
  S->>S: 设备已启用；Topic 在允许范围内；生成 mid 与信封
  S->>D: 提交审计 device.debug_requested（经 outbox）
  Note over S,D: 以上在请求截止前 3.5 秒没有完成时返回 UNAVAILABLE，不注入
  S->>N: iot.up.p.sim：UplinkEnvelope（simulated = true），等待 PubAck ≤ 2 秒
  alt PubAck
    S-->>U: mid
  else 没有 PubAck，或写入被拒绝
    S->>D: 提交审计 device.debug_failed
    S-->>U: TIMEOUT（metadata mid）或 UNAVAILABLE
  end
  N->>P: 处理：解码、校验、标准化，不去重、不应答
  P-)R: MessageTrace（msg_log）、属性更新（rt.tenant.prop）
  U->>R: 按 mid 查询处理结论；已订阅时收到属性更新
```

**校验顺序与错误**

| 次序 | 检查 | 不通过 |
|---|---|---|
| 1 | 参数：`topic` 1～256 字节，`payload` 1 字节～64 KiB | `INVALID_ARGUMENT` |
| 2 | 按租户的注入频率（`ratelimit.debug`，在读取数据库之前判定） | `RATE_LIMITED` |
| 3 | 设备存在、未删除、在调用方的数据范围内 | `DEVICE_NOT_FOUND` |
| 4 | 设备已启用。未激活、离线的设备都可以调试；禁用的设备不能产生真实上行，因此也不能注入 | `DEVICE_DISABLED` |
| 5 | 产品配置：不存在或已删除 / 无法取得 | `DEVICE_PRODUCT_NOT_FOUND` / `UNAVAILABLE` |
| 6 | Topic 名称合法 | `INVALID_ARGUMENT`（metadata `field.topic`） |
| 7 | Topic 在允许范围内（下表）；自定义 Topic 复核出错时按第 5 项返回 | `DEVICE_DEBUG_TOPIC_NOT_ALLOWED`（metadata `topic`） |
| 8 | 审计提交 | `UNAVAILABLE`，不注入 |
| 9 | 发布被明确拒绝（流写满、消息过大等） / 2 秒内没有 PubAck | `UNAVAILABLE` / `TIMEOUT`（metadata `mid`） |

**时限**：apigw 传来的请求时限为 5 秒。

- **第 3～8 项**使用的截止时间比请求的早 3.5 秒：发布 2 秒、失败审计 1 秒，其余 0.5 秒用于返回响应。等待数据库连接、产品配置回源、复核与审计事务都受它约束，到时没有完成即返回 `UNAVAILABLE`，不注入。没有截止时间的请求按 5 秒计。
- **第 9 项**及失败审计使用独立的时限，不随请求取消。因此报文可能已经注入时，处理仍在请求时限内结束，客户端得到 mid 或带 mid 的 `TIMEOUT`。
- `TIMEOUT` 只表示没有得到 PubAck。第 3～8 项的超时不返回 `TIMEOUT`：apigw 会按结果未知处理（API-82），而这时报文确定没有注入。

**允许的 Topic**

| Topic | 条件 |
|---|---|
| `/sys/{pk}/{dn}/thing/property/post`、`/sys/{pk}/{dn}/thing/event/{eventIdentifier}/post`、`/sys/{pk}/{dn}/thing/batch/post`、`/sys/{pk}/{dn}/thing/model/up_raw` | `{pk}`、`{dn}` 与设备一致 |
| `/{pk}/{dn}/user/{path}` | 同上，且产品有权限为 `pub` 或 `all`、路径相同的 Topic 类 |

- 判定使用 `protocol/topic` 的 `ACL.CanPublish`（不填网关与子设备）再按分类结果限定到上表。应答 Topic、`pack/post`、`history/post`、固件、子设备会话、NTP 与代子设备发布的 Topic 都不在范围内。子设备与网关可以作为调试对象，但只能以自己的身份上报，信封的 `gateway_id` 为空。
- 自定义 Topic 没有匹配的 Topic 类时，经 `pkg/productclient` 的 `Recheck` 绕过缓存回源一次（每副本每产品 10 秒一次，T2-6），避免刚添加的 Topic 类因缓存而被拒。只有取得配置后仍不匹配，或因限速没有回源时，才返回 `DEVICE_DEBUG_TOPIC_NOT_ALLOWED`：它是确定性结果，apigw 会为同一 `Idempotency-Key` 保存 24 小时，不能用来表示 product 故障。processor 使用自己的缓存再判定一次，仍不匹配时记 `code = 403`。
- 产品的数据格式与 Topic 不相称（如透传产品注入 `property/post`）不在这里拒绝，由 processor 给出与真实上行相同的结论。

**信封**（ce-type `iot.connector.uplink.received.v1`，`ce-source=/iot/device`，`Nats-Msg-Id`、`ce-id` 为 mid，`ce-time` 为 `receive_time`）

| 字段 | 取值 |
|---|---|
| `mid`、`receive_time` | 同一时刻生成。data 按 mid 的时间前缀 ± 1 秒查找报文记录（data 设计 §6.8），两者不能相差过大 |
| `kind`、`simulated` | `UPLINK_KIND_PUBLISH`、`true` |
| `tenant_id`、`product_id`、`device_id`、`product_key`、`device_name` | 取自设备行，不取请求中的值 |
| `protocol` | `PROTOCOL_MQTT`（Topic 按 MQTT 给出；信封不允许为空） |
| `topic`、`payload`、`qos` | 请求中的 Topic 与原始报文；`qos` 固定为 1 |
| `gateway_id`、`node`、`connection_id`、`epoch`、`remote_addr`、`properties`、`reason`、`downlink_mid` | 空或 0。没有节点与连接，processor 不会发送应答 |

- 发布到 `mq.UplinkSimSubject(p)`，`p = mq.Partition(device_id)`，与该设备的真实上行在同一分区。device 只有 `iot.up.*.sim` 的发布权（第 10 节）：即使信封写错或 device 被攻破，也不能产生真实上行与连接事件。
- 发布前以 `protovalidate` 校验信封，不合法视为程序错误（`INTERNAL`），不发布。
- 同步发布，不经 outbox。信封不是与业务数据同事务的领域事件；经 outbox 会让报文在 PostgreSQL 中保留到清理期，处理结果受 relay 积压影响，流写满也不能告诉调用方。

**审计**（D17）

- `device.debug_requested` 在发布之前提交，新值为 `DeviceDebugAuditSummary{mid, topic, payload_size_bytes}`，不含报文内容；发布没有成功时追加 `device.debug_failed`，结果为失败，`error_reason` 为 `UNAVAILABLE` 或 `TIMEOUT`（依赖 T2-18）。
- 只有 `debug_requested` 而没有 `debug_failed`，说明报文已注入，或结果未知（进程在发布前后退出、失败审计没有写入、审计事务到时限时提交已生效）；按 mid 查询可以确认。

**查看结果**

| 内容 | 位置 | 权限码 |
|---|---|---|
| 处理结论：`code`、`reason`、丢弃的数据点、事件数、处理耗时 | data `GetMessageTrace`（按 mid）、`ListMessageLogs`（按设备），`simulated = true` | `data:messageTrace:read`、`data:messageLog:read` |
| 标准化后的属性值 | push 的属性更新，`simulated = true`；报文产生的第一个事件沿用该 mid，其余事件的 mid 由它派生、毫秒时间前缀相同（协议 §14.5）；须在注入前订阅 | `data:property:read` |
| 自定义 Topic 与 `up_raw` 的脚本错误 | 报文记录的 `code`（6800～6802）与 `reason`；脚本本身用 product 的调试运行检查 | 同第一行 |

- 报文记录通常在 1～2 秒后可查，查询得到 `MESSAGE_TRACE_NOT_FOUND` 时稍后重试；UPLINK 积压或报文被转存等待脚本池时更久。
- 事件上报与自定义 Topic 不推送标准化结果，只有报文记录中的结论与事件数。
- 原始报文只在产品开启调试或结论不是 200 时写入报文记录（≤ 16 KiB，processor 设计 §6.6）；调用方自己持有报文，不需要读回。

**隔离的边界**

- **数据隔离**由下游保证：data-writer 与最新值跳过模拟事件，processor 不登记定时器、不应答，`up_raw` 的应答元素被丢弃，command 忽略模拟的应答（共享契约 §5.13）。P3 的规则引擎与告警消费 EVENTS 时须同样跳过模拟事件（D-N-28）。
- **脚本执行不隔离**：`up_raw` 与开启脚本的自定义 Topic 执行产品已发布的脚本，与真实上行共用该脚本版本的熔断和租户的脚本名额。注入的报文使脚本失控并达到熔断条件时（如连续 5 次超时，script 设计 §7.1），同一产品的脚本至少停用 30 秒，影响见第 14 节已知缺口。
- 因此脚本应先以同一报文在 product 调试运行（`RunScriptDraft`，不影响已发布版本的熔断），再用注入验证整条链路。

**限额**：`ratelimit.debug` 默认每副本每租户 2 次/秒、突发 10，2 个副本合计稳态至多 4 次/秒、约 256 KiB/秒，对 UPLINK 与 `msg_log` 的占用可以忽略。注入占用设备所在分区的处理能力，但不占用设备的连接限速。

### 6.14 任务状态推送（P2）

导入、导出任务的状态或进度每次变化并提交后，由 `pkg/lro` 向 core subject `rt.{tenant}.task` 发布 `TaskUpdate`（ce-type `iot.device.import.task_updated.v1`、`iot.device.export.task_updated.v1`），push 转发给有权限的订阅方（[push 设计](push.md) §5.2、§5.3）。

| 提交的任务事务 | 触发点 | 推送 |
|---|---|---|
| 首步使任务转为运行中；一步改变了进度 | `Runner` 在步骤事务提交后 | 是 |
| 一步没有改变状态与进度百分比 | — | 否 |
| 进入终态：执行者、排队中直接取消、清理置失败 | `Store.Committed`；取消时由 `CancelTask` 在事务提交后调用（P1 已有这一调用） | 是 |
| 创建任务；只写入取消标记 | — | 否：请求方已从响应得到当前状态，标记生效时由下一步推送 |

- device 的接入只有装配：在 `server/register_task.go` 构造 `lro.Store` 时，`StoreOptions` 传入 `Publisher`（`*mq.Publisher`）与 `Collections`（`import` → `deviceImportTasks`、`export` → `deviceExportTasks`）。触发点、消息内容与指标都在 `pkg/lro`（共享契约 §16.9，T2-9），与 data 的批量重放任务共用；device 不另写发布代码，装配测试断言推送的 `name` 与 `Get*Task` 的资源名相同。
- `TaskUpdate.created_by` 为任务的创建者，push 据此应用与第 6.10 节相同的可见性：数据范围为全部数据的用户，或任务的创建者。
- 发布失败或没有订阅方不影响任务：core 消息至多一次，只计指标，不重试；客户端按 push 设计 §9.3 的规则与 `Get*Task` 的结果合并。
- 发布量：每步至多一条，导入 1 万行约 20 余条；全部副本合计在途的导入、导出步骤各为 2，合计每秒数条。

## 7. 状态机

### 7.1 设备

图中按事务提交后可见的 `Device.state` 画出状态变化，另列删除终态。首批可直接提交休眠或离线。任一有效状态都能激活设备，迟到的同代上线只能提前激活时间，不能覆盖休眠或离线。不同批次和不同会话可以乱序提交，按第 5.3 节的 `(epoch, rank)` 取大，省略显示状态不变的更新。

```mermaid
stateDiagram-v2
  [*] --> 未激活: CreateDevice / BatchCreateDevices / 导入
  未激活 --> 在线: 首次提交 ONLINE
  未激活 --> 休眠: 首次提交 SLEEPING
  未激活 --> 离线: 首次提交 OFFLINE
  在线 --> 离线: OFFLINE（已由 processor 防抖）
  离线 --> 在线: ONLINE（更大的 epoch）
  在线 --> 休眠: SLEEPING
  离线 --> 休眠: SLEEPING（更大的 epoch）
  休眠 --> 在线: ONLINE（更大的 epoch）
  休眠 --> 离线: OFFLINE
  未激活 --> 禁用: DisableDevice
  在线 --> 禁用: DisableDevice（踢线）
  离线 --> 禁用: DisableDevice
  休眠 --> 禁用: DisableDevice
  禁用 --> 未激活: EnableDevice（从未激活）
  禁用 --> 在线: EnableDevice（当前在线）
  禁用 --> 休眠: EnableDevice（当前休眠）
  禁用 --> 离线: EnableDevice（已激活，连接离线或无连接行）
  未激活 --> 已删除: DeleteDevice
  离线 --> 已删除: DeleteDevice
  休眠 --> 已删除: DeleteDevice
  禁用 --> 已删除: DeleteDevice
  在线 --> 已删除: DeleteDevice（踢线）
  已删除 --> [*]
  note right of 禁用
    管理状态，与连接状态正交：禁用期间连接状态照常落库，
    对外显示为禁用；启用后显示当时的连接状态
  end note
```

已删除是终态，同名设备再创建时是新的 `deviceId`。

### 7.2 导入导出任务

```mermaid
stateDiagram-v2
  [*] --> STATE_QUEUED: Create*Task
  STATE_QUEUED --> STATE_RUNNING: 首步 Claim
  STATE_QUEUED --> STATE_CANCELED: Cancel
  STATE_RUNNING --> STATE_RUNNING: 完成一步，推进检查点
  STATE_RUNNING --> STATE_SUCCEEDED: 最后一步（收尾）完成
  STATE_RUNNING --> STATE_FAILED: 收尾完成（配额不足 / 产品已删除）；直接（文件不合法 / 超出导出上限 / 步骤永久错误 / 重投耗尽 / 清理）
  STATE_QUEUED --> STATE_FAILED: 超过 stuck_after 未开始（清理）
  STATE_RUNNING --> STATE_CANCELED: 收尾完成（导入）；直接（导出）
  STATE_SUCCEEDED --> [*]
  STATE_FAILED --> [*]
  STATE_CANCELED --> [*]
  note right of STATE_RUNNING
    导入导出都是一步一事务（检查点 + 下一步消息同事务）；
    导出的外部副作用（上传分片）重做时覆盖同一分片号；
    导入的取消与可预期失败先记下目标终态（pending_state），
    收尾步骤写出明细文件后才离开 RUNNING
  end note
```

- 进入任何终态时，`pkg/lro` 在同一事务内调用服务提供的终态钩子（`OnTerminal`）：device 在其中删除本任务的暂存行、扣减活动任务计数；事务提交后再调用 `AfterTerminal`（事务外，失败只计数不重试）：device 在其中中止导出未完成的分片上传。成功、取消（排队中直接取消、运行中经收尾或直接取消）、步骤永久失败（经收尾或直接）、最后一次投递失败与清理置失败五条路径都经过两个钩子，因此活动任务计数不会泄漏。状态与进度的每次变化在提交后推送给订阅方（第 6.14 节，P2）。
- 收尾：导入的 Runner 注册收尾步骤（第 16 节 `RunnerOptions.Finalizer`）。普通步骤的事务内看到取消标记（此时不调用 `Apply`），或 `Apply` 以 `sc.Finish(state, err)` 结束时，框架在同一事务内写入 `pending_state`（与 `error`）并排入收尾步骤；收尾步骤只核对状态与步骤号、不检查取消标记，它的 `Apply` 结束后框架一律置为 `pending_state`。`pending_state` 一经写入不再改变：收尾中再收到取消请求不改变任务（第 6.8 节），因此收尾恰好执行一次，不会因取消标记反复排入。收尾步骤自身返回永久错误或最后一次投递仍失败，或任务在收尾期间被清理时，直接置 FAILED（不生成文件），不再进入 `pending_state` 的目标（ADR-0036 约定 5）。导出不注册收尾步骤，取消与失败直接进入终态。
- 步骤返回永久错误（`mq.Permanent`、`lro.ErrInvalidTask`），或在最后一次投递（第 MaxDeliver = 8 次）仍失败时，执行者在返回错误之前把任务置为 FAILED（`error` 为原错误映射的 `google.rpc.Status`），消息随后照常进入 DLQ 并告警；任务步骤的 DLQ 不重放（任务已 FAILED，用户重新提交）。兜底：leader 的清理组件把超过 `task.stuck_after`（默认 1 小时）没有推进的任务置为 FAILED（运行中按 `progress_time`，排队中按创建时间：创建时 `progress_time` 取创建时间，例如首步消息因 TASKS 流 7 天 MaxAge 过期而丢失）。

### 7.3 产品状态行

```mermaid
stateDiagram-v2
  [*] --> 有效: 首次在该产品下建设备（INSERT … ON CONFLICT DO NOTHING）
  [*] --> 墓碑: device-dom-product 处理时尚无状态行
  有效 --> 墓碑: device-dom-product 核实产品已删除
  墓碑 --> [*]
  note right of 墓碑
    不可撤销：productKey 不复用，产品不能恢复；
    建设备、导入在 FOR SHARE 时看到墓碑即拒绝
  end note
```

#### TLA+ 模型

[ProductTombstone](tla/product-tombstone/ProductTombstone.tla) 描述一个产品上的三个建设备请求与一个写墓碑事务。请求可反复到来。已开始的事务在后续动作持续可执行时会继续推进。

- 现行加锁顺序下共 712 个状态。未读到墓碑的建设备事务提交前，墓碑不会写入（`NoCreateAfterTombstone`）。写墓碑一旦排队，最终会完成（`TombstoneCompletes`）。
- 滚动升级场景共 282 个状态。只有一个建设备请求使用排队锁，此时只检查前一条安全性质。
- 去掉行锁会破坏滚动升级期间的安全性质。去掉建设备的排队锁会使写者一直等待，弱公平性允许写者反复错过短暂空档。
- [旧方案对照](tla/product-tombstone/OverlapControl.tla) 单独假设写者不会无限次错过空档。一个建设备请求可反复到来，此时活性通过（16 个状态）。增加到两个时仍违反 `TombstoneCompletes`，共享锁可以持续重叠。此假设只用于区分成因，现行方案的检查不依赖它。
- 模型省略锁超时、事务回滚和其他表的锁。实际锁等待和排队顺序由 [PostgreSQL 集成测试](../../services/device/internal/data/product_deleted_integration_test.go) 验证。

[删除与连接状态验证附录](tla/registry/README.md) 补充以下模型。

- [DeletionWindow](tla/registry/DeletionWindow.tla) 的一个产品、至多两台设备验证重投不改窗口（39 个状态）。原始窗口清空只在首批及时的对照下通过（42 个状态）。[DeletionSettlement](tla/registry/DeletionSettlement.tla) 用至多四台设备、一个清理者和并发删除者，在 1,104 个状态检查裁剪、窗口外保护、确认前清空窗口及上报告警。成功批次持续发生时窗口最终清空。未验证真实行锁、告警送达和人工核准。
- [DeviceStatus](tla/registry/DeviceStatus.tla) 检查一台设备、两个 epoch、四个可重投的事件（2,112 个状态）。乱序提交仍取最大状态与最早激活时间，删除后迟到事件不能复活连接。未要求先提交上线，未模拟事件生成和真实数据库。

## 8. 数据模型

### 8.1 实体关系

```mermaid
erDiagram
  device_product_state ||..o{ device : "product_id（逻辑引用）"
  device ||..o| device_connectivity : "device_id"
  device ||..o{ device_group_member : "device_id"
  device_group ||..o{ device_group_member : "group_id"
  device_task ||..o{ device_import_row : "task_id"
  device_import_row ||..o| device : "device_id（导入成功后，说明性，不按它查询）"
  device {
    uuid id PK
    uuid tenant_id
    uuid product_id
    text product_key "不可变副本"
    text name "deviceName，部分唯一"
    text display_name
    boolean enabled
    timestamptz activate_time "可空"
    bytea secret_cipher "删除时清空"
    bigint credential_revision
    jsonb tags
    uuid org_id "可空，数据范围"
    bigint revision
    timestamptz deleted_at "可空"
  }
  device_connectivity {
    uuid id PK
    uuid tenant_id
    uuid device_id UK
    text state "online / offline / sleeping"
    bigint epoch
    text reason
    text protocol
    timestamptz change_time
  }
  device_product_state {
    uuid id PK
    uuid tenant_id
    uuid product_id UK
    text product_key UK
    timestamptz tombstone_time "可空，墓碑"
    timestamptz product_delete_time "可空，ce-time"
  }
  device_group {
    uuid id PK
    uuid tenant_id
    text display_name "租户内唯一"
    text type "static / dynamic"
    text filter "规范化 DSL，动态分组"
    integer member_count
    bigint revision
    timestamptz deleted_at "可空"
  }
  device_group_member {
    uuid id PK
    uuid tenant_id
    uuid group_id
    uuid device_id
  }
  device_tenant_usage {
    uuid id PK
    uuid tenant_id UK
    integer device_count
    integer group_count
    integer active_task_count
    date upload_day "导入上传配额的计数日"
    integer upload_count
    date export_day "导出任务配额的计数日"
    integer export_count
  }
  device_task {
    uuid id PK
    uuid tenant_id
    text kind "import / export"
    text state
    text pending_state "收尾中的目标终态，可空"
    bigint step "检查点"
    jsonb params "参数与创建者快照"
    jsonb checkpoint "导出的分片、游标与固化条件"
    jsonb result
    jsonb error
  }
  device_import_row {
    uuid id PK
    uuid tenant_id
    uuid task_id
    integer row_number
    text device_name
    text status "pending / invalid / created / failed"
    uuid device_id "可空"
  }
```

### 8.2 PostgreSQL 表清单

库 `iot_device`（`deploy/postgres/initdb` 已建库与 `device_{migrator,app,platform,ro}` 账号）。公共约定与 product 第 8.2 节相同：必备列 `id`（UUIDv7，应用生成）、`created_at` / `updated_at`（取自 `pkg/clock`）、`created_by` / `updated_by`（`user:<id>` / `app:<id>` / `system:<服务名>`）；全部表都是租户表（`tenant_id`，`ENABLE` + `FORCE ROW LEVEL SECURITY`，策略 `rls_<表>_tenant`）；状态列 `text` + `CHECK`；全部表与列有中文 COMMENT；不建物理外键，逻辑外键列有以 `tenant_id` 打头的索引；需要 etag 的表带 `revision`。**device 没有平台级表**（D2：不建路由表）。

| 表 | 主要列（除公共列） | 约束与索引 | 预计规模 |
|---|---|---|---|
| `device` | `product_id uuid`、`product_key text`（`^[A-Za-z0-9]{8,32}$`）、`name text`（`^[A-Za-z0-9_@:-]{4,64}$`）、`display_name text`（≤ 64 字符）、`enabled boolean NOT NULL DEFAULT true`、`activate_time timestamptz`（可空）、`secret_cipher bytea`、`key_version integer`（两列在删除时清空，`CHECK (deleted_at IS NOT NULL OR (secret_cipher IS NOT NULL AND key_version IS NOT NULL))`）、`credential_revision bigint NOT NULL DEFAULT 1`、`tags jsonb NOT NULL DEFAULT '{}'`（`CHECK (jsonb_typeof(tags) = 'object')`，条数与长度由应用校验）、`org_id uuid`（可空）、`longitude` / `latitude` / `altitude double precision`、`coordinate_system text`（`wgs84` / `gcj02` / `bd09`；四列同时为空或经纬度与坐标系同时非空，CHECK）、`revision bigint`、`deleted_at timestamptz`（可空） | `pk_device`；`uk_device_tenant_id_product_id_name`（`WHERE deleted_at IS NULL`；名称只在未删除设备中唯一，D2；DSL 的 `product_key` 解析为产品 ID 后也用它）；`idx_device_tenant_id_name`（`name text_pattern_ops`，`WHERE deleted_at IS NULL`；只按设备名的精确与前缀查找）；`idx_device_tenant_id_created_at_id`（同上）；`idx_device_tenant_id_org_id`（同上）。共 5 个索引（PG-35）；`tags` 不建索引（第 20 节 Q8） | 每租户 ≤ `quota.devices_per_tenant`（默认 10 万）；平台 P2 基线 100 万行，约 1.5 GB（含索引）；另有软删除行（第 12 节） |
| `device_connectivity` | `device_id uuid`、`state text`（`online` / `offline` / `sleeping`）、`epoch bigint`、`reason text`（≤ 32 字节）、`protocol text`（≤ 16 字节）、`change_time timestamptz`；表参数 `autovacuum_vacuum_scale_factor = 0.02`、`autovacuum_vacuum_cost_delay = 1`（ms） | `uk_device_connectivity_tenant_id_device_id`；`idx_device_connectivity_tenant_id_state`（`(tenant_id, state, device_id)`） | = 激活过的未删除设备数 |
| `device_product_state` | `product_id uuid`、`product_key text`、`tombstone_time timestamptz`（可空）、`product_delete_time timestamptz`（可空，限定后的 `ce-time`，第 6.5 节） | `uk_device_product_state_tenant_id_product_id`；`uk_device_product_state_tenant_id_product_key`（DSL 的 `product_key` 解析） | = 出现过设备或删除事件的产品数（每租户 ≤ 产品数） |
| `device_group` | `display_name text`（≤ 64 字符）、`description text`（≤ 256 字符）、`type text`（`static` / `dynamic`）、`filter text`（≤ 1024 字节，`CHECK ((type = 'dynamic') = (filter IS NOT NULL))`）、`member_count integer NOT NULL DEFAULT 0`（`CHECK >= 0`）、`revision`、`deleted_at`（可空） | `uk_device_group_tenant_id_display_name`（`WHERE deleted_at IS NULL`）；`idx_device_group_tenant_id_created_at`（同上） | 每租户 ≤ 1000 |
| `device_group_member` | `group_id uuid`、`device_id uuid` | `uk_device_group_member_tenant_id_group_id_device_id`；`idx_device_group_member_tenant_id_device_id` | 每组 ≤ 10 万 |
| `device_tenant_usage` | `device_count integer`、`group_count integer`、`active_task_count integer`、`upload_day date`（可空）、`upload_count integer`、`export_day date`（可空）、`export_count integer`；`CHECK` 均 ≥ 0 | `uk_device_tenant_usage_tenant_id` | 每租户 1 行 |
| `device_task` | `pkg/lro` 定义的列（ADR-0036）：`kind text`（`import` / `export`）、`state text`（`queued` / `running` / `succeeded` / `failed` / `canceled`）、`pending_state text`（可空，收尾中的目标终态 `succeeded` / `failed` / `canceled`，只在 `running` 时非空，CHECK）、`progress_percent smallint`（0～100）、`step bigint`（下一步的序号）、`attempt integer`、`cancel_requested boolean`、`params jsonb`（任务参数：产品、部门、上传 ID 或 DSL、创建者快照与范围快照，≤ 8 KiB）、`checkpoint jsonb`（步骤之间的进度：导出的 `upload_id`、分片号与 ETag、键集游标、已导出行数与首步固化的查询条件（展开后的部门至多 5000 个），≤ 256 KiB）、`result jsonb`（每步累计的计数与对象键，不含 URL）、`error jsonb`（`google.rpc.Status` 的 protojson）、`start_time`、`end_time`、`progress_time`（最近推进的时间，创建时取创建时间） | `idx_device_task_tenant_id_kind_created_at`；`idx_device_task_tenant_id_created_by_created_at`（非 `ALL` 范围的任务列表）；`idx_device_task_state_progress_time`（`WHERE state IN ('queued','running')`）与 `idx_device_task_end_time`（`(end_time) WHERE state IN ('succeeded','failed','canceled')`）：平台清理的两类只读扫描（卡住的任务、结束超过保留期的任务），不以 `tenant_id` 打头，见第 8.3 节；两者由 `pkg/lro.SchemaUp` 建立，共 5 个索引 | 每租户活动 ≤ 5；终态保留 30 天 |
| `device_import_row` | `task_id uuid`、`row_number integer`、`device_name text`、`display_name text`、`tags jsonb`、位置四列、`status text`（`pending` / `invalid` / `created` / `failed`）、`reason text`（`invalid` 与 `failed` 的原因，如 `DEVICE_NAME_DUPLICATED`、`QUOTA_EXCEEDED`、`NOT_PROCESSED`）、`detail text`（≤ 256 字节）、`device_id uuid`（可空，预先生成，成功时回填） | `uk_device_import_row_tenant_id_task_id_row_number`；`idx_device_import_row_tenant_id_task_id_status`（`(tenant_id, task_id, status, row_number)`）；`device_id` 不建索引（PG-34 的偏差：临时暂存表，只按任务读取，任务结束即删除，不按 `device_id` 关联查询，也不在巡检范围内） | 每任务 ≤ 1 万行（配置上限 10 万），任务结束时删除 |
| `tenant_data_key` | `pkg/dekstore` | 与 product 相同 | 每租户数行 |
| `mq_outbox` / `mq_inbox` | `pkg/mq/outbox.SchemaUp`（PG-21；device 的消费者以状态比较实现幂等，P1 不写 `mq_inbox`） | — | — |

- 软删除的设备保留设备行（P4 清理完成 30 天后物理删除，并用于 P4 上线时补清此前删除的设备，D-N-5），但密文在删除事务内清空；它的连接状态行与分组成员行在删除事务内物理删除。名称唯一约束是部分唯一索引，删除后可复用（D2）；`ON CONFLICT` 重复其谓词（PG-33）。
- 用量表按 PG-46 原子计数：首次使用时 `INSERT … ON CONFLICT (tenant_id) DO NOTHING` 建行；增加用 `UPDATE … SET device_count = device_count + $n WHERE tenant_id = $1 AND device_count + $n <= $limit RETURNING …`，没有返回行即 `QUOTA_EXCEEDED`；减少直接减（`CHECK >= 0` 兜底）；当日上传数用 `SET upload_count = CASE WHEN upload_day = $today THEN upload_count + 1 ELSE 1 END, upload_day = $today WHERE … AND (upload_day IS DISTINCT FROM $today OR upload_count < $limit)`，当日导出任务数（`export_day` / `export_count`）同理；放在事务最后（第 6.1 节加锁顺序）。
- 设备行上频繁变化的只有连接状态，已拆到 `device_connectivity`；`activate_time` 只在为空或有更早的事件时写入，稳态下不更新（PG-62）。状态事务对设备行的 `FOR KEY SHARE` 只写锁标记，不产生新的元组版本。
- `device_connectivity` 的状态切换会修改带索引的 `state` 列，不能走 HOT 更新：每次切换写一个新的堆元组并在三个索引（主键、唯一键、状态索引）中各插一项，因此表参数调低 autovacuum 的触发比例与代价延迟，及时回收死元组；状态尖峰下的索引膨胀列入 D-N-16 的压测观察项。
- `tags` 的条数与键值长度由应用校验，数据库只保证类型（对象）。`tags` 不建索引：`@>` 与 `?` 不是 LEAKPROOF，应用账号在 FORCE RLS 下不能以它们走 GIN（第 5.5.2 节表后说明），平台不为内置函数加 LEAKPROOF（ADR-0038、PG-77、PG-17 的例外），DSL 的 `tags.<key>` 条件在 `tenant_id` 打头的索引范围内过滤（第 8.6 节）。T1 建立的 `idx_device_tags` 由迁移 `20261207020100_drop_device_tags_index.sql` 删除（改动记录 0073）。
- 迁移版本段见第 19 节；角色名参数化的 GRANT、`tenant_data_key` 与 `device_task` 的平台策略（只有 SELECT，第 8.3 节）以 goose Go 迁移实现（同 product）。GRANT 撤销应用账号对 `device`、`device_product_state` 的 `DELETE` 与 `TRUNCATE`：设备行只软删除，P4 由专用的 `device_purge` 角色物理删除（D-N-5），应用账号的权限不变；产品墓碑不可撤销（第 7.3 节）。

#### 8.2.1 计数与行号的兼容扩展

上图和表清单列出当前版本的读取列。[0096](../0096-device-expand-counts.md) 按 PG-16、PG-51 在三张表各保留原列，并为下列七项增加同名加 `_v2` 后缀的可空 `bigint` 列。扩展列没有默认值。迁移用 `CHECK … NOT VALID` 检查新增或更新行的数值下界，允许旧实例插入空值，不扫描历史数据。设备的 `key_version` 依 PG-63 保持 `integer`。

| 表 | 扩展的原列 | 新实例的写入方式 |
|---|---|---|
| `device_tenant_usage` | `device_count`、`group_count`、`active_task_count`、`upload_count`、`export_count` | 建行初始化五项为零。每次条件更新以原列和 UTC 计数日计算变更值，在同一条语句内同步五项扩展值，包括任务终态回收。下界为 0 |
| `device_group` | `member_count` | 建组和软删除时置零。成员增删和设备删除按实际变化数调整，修改分组信息时从原列同步。下界为 0 |
| `device_import_row` | `row_number` | 批量创建暂存行时同时写入两列，推进状态时同步原行号。下界为 1，不含 CSV 表头 |

发布前先执行 `device migrate up`。滚动期间旧实例可能只写原列，因此扩展列非空也可能过期。所有读取、配额判断、排序和唯一性约束继续使用原列。按现有配置上限，设备数最多 1000 万、分组数 10 万、每组成员 100 万、活动任务 100、每日上传和导出各 1 万、导入行号 10 万。此阶段不提高上限。回滚应用时保留数据库扩展。

旧实例全部退出后，先按 PG-56 评审平台任务的最小权限与审计。现有平台角色没有这三张表的跨租户写权限。按租户分批幂等修复空值和差异，每批最多 5000 行，保留断点并复核并发写入。待差异为零、下界约束已验证、必填约束和导入行号的新索引就绪后，下一发布才可切读。停止旧写与删除旧列分版本进行，按 PG-54 保留回滚窗口。

### 8.3 平台任务（PG-28）

| 平台任务 | 账号与方式 | 审计 |
|---|---|---|
| 任务清理（leader `task-cleanup.device`，每小时，T5 构造）：找出结束超过 `task.retention`（30 天）的任务（`idx_device_task_end_time`）与超过 `task.stuck_after` 未推进的排队中、运行中任务（`idx_device_task_state_progress_time`）；之后逐个租户删除过期任务行，把卡住的任务置为 FAILED（经终态钩子删除暂存行、扣减活动任务计数） | 跨租户的只有只读列出：`device_platform` + `db.AsPlatform` 读取 `(tenant_id, id)`，`device_task` 的平台策略只授予 SELECT；删除与置失败在应用账号的 `InTx(tenant)` 中执行（与 iam 孤儿 DEK 清理「平台只读列出、租户池写入」相同），`device_tenant_usage`、`device_import_row` 不需要平台策略 | 每次运行在平台租户写一条 `audit.device.device_task.cleaned`（删除数、置失败数） |
| DEK 重新包装（KEK 轮换） | P4 提供运维子命令（L-25、D-N-17） | — |

P4 增加三项平台任务，随实施任务登记到上表：过期文件清理 `file-cleanup.device`（[设备数据与文件](p4-device-ops.md)第 7.3 节），删除清理 `purge.device`（[清理与注销](p4-purge.md)第 9.4 节），通知派发器枚举到期租户（[网关与子设备](p4-gateway.md)第 5.10 节）。

device 没有平台级表，也没有路由表（D2）。

### 8.4 Valkey key

P1～P3 不涉及（D22）。P4 登记：`iot:rl:device:*`（注册、拓扑请求、标签、影子与上传会话限速，`pkg/ratelimit`）、`iot:nonce:device:*`（注册 nonce 15 分钟去重，`authn.NewValkeyNonceStore`），只读 `iot:sess:*`（经 `pkg/session` 查询设备会话）。新增 Valkey ACL 用户 `device`，见 [P4 跨服务契约](p4-contracts.md)第 8.1 节（D-N-10）。

### 8.5 S3 对象

P4 起另用 bucket `iot-files` 保存远程配置与设备文件，由数据库记录驱动的选主任务清理，不依赖生命周期规则，见[设备数据与文件](p4-device-ops.md)第 7.3、7.4 节。本节其余内容只针对导入导出。

bucket `iot-exports`（ADR-0013；生命周期 7 天与「未完成分片上传 1 天后中止」）。两条规则是生产部署的前置条件：生产对象存储是同一部署环境内自托管的 SeaweedFS 集群（ADR-0037，禁止外部云存储服务），部署（P5 的基础设施代码或安装流程，D-N-26）须包含执行生命周期的 `weed admin` 与 `weed worker`、配置两条规则，并实测规则确实执行；本地开发的单进程 SeaweedFS 由 0061 在 `deploy/seaweedfs/init-buckets.sh` 写入同样的两条规则并以实际行为实测（0061 第 2.3 节）：SeaweedFS 4.52 支持这两条规则，执行者是 `weed admin` 调度的 `weed worker -jobType=s3_lifecycle`；本地 compose 的 `weed server` 不包含这两个进程，只保存规则、不执行，开发环境的残留对象与未完成分片上传保留到删除数据卷（`make clean-data CONFIRM=1`，即 `docker compose down -v`）为止（`docs/ops/local-environment.md` 第 6.5 节）。生产存储上两条规则的配置与实测是附录 A D-N-26 的交付物（P5）。device 不另建对象清理任务，正常运行时就依赖生命周期删除的对象有：全部导入、导出结果文件（7 天后过期）；签发后未被任务引用的上传对象、排队中就被取消的导入任务的源文件，以及首步判定文件整体不合法（任务直接失败、没有后续步骤）或首步之后源文件删除失败的源文件；step 0 在 `Prepare` 中已 `CreateMultipartUpload`、但事务内发现任务已取消或消息重投而没有记入检查点的分片上传，以及进程崩溃留下的未完成分片（1 天后中止）。`AfterTerminal` 只中止已记入检查点的分片上传。因此第 12 节的存储上界以这两条规则生效为前提：

| 对象键 | 写入方 | 内容 | 访问 |
|---|---|---|---|
| `{tenantId}/device/uploads/{uploadId}.csv` | 客户端（预签名 PUT，15 分钟，`Content-Length`、`Content-Type: text/csv` 与 `x-amz-meta-creator`（签发者）签入） | 导入源文件 | device 执行者 GET；首步提交后由下一步（step 1 或收尾步骤）的 `Prepare` 删除，未被任务引用的由生命周期删除 |
| `{tenantId}/device/imports/{taskId}/failures.csv` | device 执行者 | 失败明细（第 5.7 节） | 预签名 GET（经 `GenerateDeviceImportTaskDownloadUrl` 签发，15 分钟，写审计） |
| `{tenantId}/device/imports/{taskId}/result.csv` | device 执行者 | 成功行（不含密钥） | 同上 |
| `{tenantId}/device/exports/{taskId}/devices.csv` | device 执行者（分片上传，每步一个分片） | 导出结果 | 预签名 GET（经 `GenerateDeviceExportTaskDownloadUrl` 签发，同上） |

- 键只由服务端拼接：租户取自主体（或任务行），`uploadId`、`taskId` 为服务端生成的 UUIDv7，客户端不能指定键，因此不能引用他租户的对象（`pkg/oss.TenantKey` 校验每段）。
- 预签名 URL 与对象键不写日志（LOG-50）；预签名使用对外可达的端点（`oss.public_endpoint`），服务端读写使用内部端点。
- 对象与任务行之间没有事务：先写对象、再在事务内记录键；任务失败或取消时显式中止已记入检查点的分片上传，其余对象由生命周期删除。
- 单租户的存储上界（7 天生命周期内）：上传地址受每日配额约束（默认 50 次 × 5 MiB），未被引用的上传对象至多约 1.75 GiB；导出任务受每日配额约束（默认 20 个 × 默认上限 10 万行约 20 MB），至多约 2.8 GiB（`export.max_rows` 配到 100 万行时约 28 GiB，调大上限时应同时调小每日配额）；导入的结果文件与源文件同量级、不超过前者。活动任务数（5）只限制并发，不限制总量（第 12 节）。未采用「未引用的上传对象更短的生命周期」：键以租户段打头，按前缀配置生命周期不可行，按对象标签过滤的生命周期规则在 SeaweedFS 上未经验证，配额已给出上界。

### 8.6 典型查询与索引

T2 在改动记录中附下列查询在「单租户 100 万设备」数据集上的 `EXPLAIN (ANALYZE, BUFFERS)`（PG-37，以应用账号在 RLS 下执行；结果见改动记录 0064 第 2.3 节，`ResolveDeviceTargets` 各行由 T6 在同一数据集上记录，见改动记录 0068 第 2.3 节）：

| 查询 | 预期计划 |
|---|---|
| `ListDevices` 无过滤，首页与第 N 页（键集） | `idx_device_tenant_id_created_at_id` 范围扫描 + LIMIT |
| `product_key="pk" AND device_name="abc"` | `uk_device_tenant_id_product_id_name` 或 `idx_device_tenant_id_name` 等值查找（规划器按代价选择，两者都只取 1 行） |
| `device_name="abc"`、`device_name="abc*"`（不带产品） | `idx_device_tenant_id_name` 等值或前缀范围扫描（前缀为 LEAKPROOF 的 `~>=~` / `~<~` 范围，第 5.5.2 节） |
| `tags.region="sh"`、`tags.region:*` | 时间索引 + 过滤（`tags` 不建索引，ADR-0038）：常见标签在 LIMIT 内很快凑满；稀有标签的列表在匹配少于一页或集中在早期创建的设备时扫描整个租户，计数在匹配数不到截断值时总是扫描整个租户（100 万设备的大租户上，200 台均匀分布的稀有标签列表约 40ms、计数约 130ms），受 3s 语句超时约束 |
| `state=STATE_ONLINE`（10% 在线） | 半连接：`idx_device_connectivity_tenant_id_state` 范围扫描驱动 + 设备主键嵌套循环（或按时间索引扫描设备、逐行以唯一键探测，由规划器按选择度决定，两者都可用索引）；`STATE_OFFLINE` 为反半连接 |
| `group="deviceGroups/<静态分组>"` | 成员索引驱动（`uk_device_group_member_…` 范围扫描 + 设备主键 + top-N 排序）或按时间索引扫描设备、逐行以 `idx_device_group_member_tenant_id_device_id` 探测，由规划器按选择度决定：小分组（占租户比例低）走前者，代价与成员数成正比、与成员在时间上的分布无关；大分组走后者，在 LIMIT 内很快凑满。计数为成员索引驱动 |
| 数据范围 `ORG_AND_BELOW`（50 个部门） | `idx_device_tenant_id_org_id` 的 `= ANY` 或时间索引 + 过滤 |
| 数据范围 `SELF`（`created_by = $creator`） | 时间索引顺序扫描 + 过滤：没有 `created_by` 索引，`SELF` 用户的设备在大租户中占比很小时会扫描较多行，受语句超时与查询并发约束；登记为已知的慢查询，P5 压测后再决定是否建索引（Q15） |
| `state=STATE_INACTIVE`、`state=STATE_DISABLED` | 时间索引 + 过滤（低区分度，不单独建索引，PG-35）；同上登记 |
| `CountProductDevices` | `uk_device_tenant_id_product_id_name` 仅索引扫描 |
| 计数 `total_size`（最多数到 100000） | 子查询 `LIMIT 100001` 后计数：不带过滤时为时间索引的仅索引扫描；带 `state=STATE_ONLINE` 时为上一行的半连接，最坏约 10 万次主键探测（约 0.5～1 秒）；带没有索引的条件（`display_name` 前缀、`SELF`、`STATE_INACTIVE` / `STATE_DISABLED`、`tags`）时可能扫描整个租户，受 3s 语句超时约束，超时返回 `TIMEOUT`（Q15） |
| `ResolveDeviceTargets` 首页与第 N 页（DSL、动态分组、数据范围） | `idx_device_tenant_id_created_at_id` 键集范围扫描 + LIMIT，每页代价与页号无关 |
| `ResolveDeviceTargets` 静态分组目标 | 成员按 `device_id` 的键集范围扫描 + 设备主键，每页代价与页号无关：通常为 `uk_device_group_member_…`；分组成员占租户成员行的绝大多数时，规划器可能改用 `idx_device_group_member_tenant_id_device_id` 的同序范围扫描并按 `group_id` 过滤（顺序与代价相同） |
| `ResolveDeviceTargets` 的 `device_ids` / `device_names` | 设备主键 / `uk_device_tenant_id_product_id_name` 的 `= ANY` 查找（每页 ≤ 1000 个）；部门类范围下规划器可能与 `idx_device_tenant_id_org_id` 做位图合并 |
| 导出的分页读取 | 同 `ResolveDeviceTargets` 的 DSL 目标 |

## 9. API

### 9.1 proto 文件与服务

proto 位于 `api/proto/iot/device/v1/`（包 `iot.device.v1`，Go 包 `devicev1`），资源类型域名 `device.iot`，`grpcx.ServerDeps.Domain = "device.iot"`。全部 RPC 带 `(iot.common.v1.auth)` 与显式 `principal_types`、protovalidate 规则与中文注释；变更方法 `audit: true`；Create 与有副作用的自定义方法带 `request_id`（UUID，可空）；会被并发修改的资源带 `etag`；repeated 与 map 都有上限；返回明文密钥或预签名 URL 的字段标注 `(iot.common.v1.sensitivity) = SENSITIVITY_SECRET`。

| 文件 | 服务 | 方法 | 资源 |
|---|---|---|---|
| `device_service.proto` | `DeviceService` | Get / List / Create / Update / DeleteDevice、BatchCreateDevices、EnableDevice、DisableDevice、ResetDeviceSecret、RevealDeviceSecret、BatchRevealDeviceSecrets、DebugDevice（P2）（12 个） | `devices/{device}`（`device.iot/Device`） |
| `device_group_service.proto` | `DeviceGroupService` | Get / List / Create / Update / DeleteDeviceGroup、AddDeviceGroupDevices、RemoveDeviceGroupDevices（7 个） | `deviceGroups/{device_group}`（`device.iot/DeviceGroup`） |
| `device_import_task_service.proto` | `DeviceImportTaskService` | GenerateDeviceImportUploadUrl、CreateDeviceImportTask、Get / ListDeviceImportTask(s)、CancelDeviceImportTask、GenerateDeviceImportTaskDownloadUrl（6 个） | `deviceImportTasks/{device_import_task}`（`device.iot/DeviceImportTask`） |
| `device_export_task_service.proto` | `DeviceExportTaskService` | CreateDeviceExportTask、Get / ListDeviceExportTask(s)、CancelDeviceExportTask、GenerateDeviceExportTaskDownloadUrl（5 个） | `deviceExportTasks/{device_export_task}`（`device.iot/DeviceExportTask`） |
| `internal_service.proto` | `InternalService`（仅内部） | CountProductDevices、ResolveDeviceAuthContext、ResolveDeviceTargets、ResolveDeviceIdentity | — |
| `types.proto` | — | `DeviceConnectivity`、`TaskResultFile`、`TargetScope` | — |
| `events.proto` / `audit.proto` / `errors.proto` | — | 领域事件载荷；审计摘要；`DeviceErrorReason` | — |
| `api/proto/iot/event/v1/task.proto`（平台通用，ADR-0036） | — | `TaskStep{tenant_id, task_id, kind, step}`：TASKS 流上的任务步骤消息，iam、data 以后复用 | — |

`Device` 引用的外部资源：`product.iot/Product`（`products/{uuid}`）、`iam.iot/Department`（`departments/{uuid}`）；`TargetScope` 引用 `iot.iam.v1.DataScope`（api 模块内的枚举引用，不形成服务依赖）。位置复用 `iot.common.v1.GeoLocation`。

### 9.2 方法清单

主体列：U = `PRINCIPAL_TYPE_USER`，A = `PRINCIPAL_TYPE_APP`，S = `PRINCIPAL_TYPE_SERVICE`。「回放」指 apigw 的 `Idempotency-Key` 能否回放首次结果（D19）。

**DeviceService**

| RPC | HTTP | 权限码 | 主体 | audit | `request_id` | 返回 | 回放 |
|---|---|---|---|---|---|---|---|
| GetDevice | `GET /api/v1/{name=devices/*}` | `device:device:read` | U、A | — | — | `Device` | — |
| ListDevices | `GET /api/v1/devices` | `device:device:read` | U、A | — | — | `ListDevicesResponse` | — |
| CreateDevice | `POST /api/v1/devices`，body `device` | `device:device:create` | U、A | 是 | 是 | `CreateDeviceResponse`（`device` + `device_secret`） | 否 |
| BatchCreateDevices | `POST /api/v1/devices:batchCreate`，body `*` | `device:device:create` | U、A | 是 | 是 | `BatchCreateDevicesResponse` | 否 |
| UpdateDevice | `PATCH /api/v1/{device.name=devices/*}`，body `device` | `device:device:update` | U、A | 是 | — | `Device` | 是 |
| DeleteDevice | `DELETE /api/v1/{name=devices/*}` | `device:device:delete` | U、A | 是 | — | `Empty` | 是 |
| EnableDevice | `POST /api/v1/{name=devices/*}:enable`，body `*` | `device:device:enable` | U、A | 是 | 是 | `Device` | 是 |
| DisableDevice | `POST /api/v1/{name=devices/*}:disable`，body `*` | `device:device:disable` | U、A | 是 | 是 | `Device` | 是 |
| ResetDeviceSecret | `POST /api/v1/{name=devices/*}:resetSecret`，body `*` | `device:device:resetSecret` | U、A | 是 | 是 | `ResetDeviceSecretResponse` | 否 |
| RevealDeviceSecret | `POST /api/v1/{name=devices/*}:revealSecret`，body `*` | `device:device:revealSecret` | U（不含代租户主体） | 是 | 是 | `RevealDeviceSecretResponse` | 否 |
| BatchRevealDeviceSecrets | `POST /api/v1/devices:batchRevealSecret`，body `*` | `device:device:revealSecret` | U（不含代租户主体） | 是 | 是 | `BatchRevealDeviceSecretsResponse` | 否 |
| DebugDevice（P2） | `POST /api/v1/{name=devices/*}:debug`，body `*` | `device:device:debug` | U、A | 是（`debug_requested`、`debug_failed`，不含报文内容） | 是 | `DebugDeviceResponse`（`mid`） | 是 |

**DeviceGroupService**

| RPC | HTTP | 权限码 | 主体 | audit | `request_id` | 返回 |
|---|---|---|---|---|---|---|
| GetDeviceGroup | `GET /api/v1/{name=deviceGroups/*}` | `device:deviceGroup:read` | U、A | — | — | `DeviceGroup` |
| ListDeviceGroups | `GET /api/v1/deviceGroups` | `device:deviceGroup:read` | U、A | — | — | `ListDeviceGroupsResponse` |
| CreateDeviceGroup | `POST /api/v1/deviceGroups`，body `device_group` | `device:deviceGroup:create` | U、A | 是 | 是 | `DeviceGroup` |
| UpdateDeviceGroup | `PATCH /api/v1/{device_group.name=deviceGroups/*}`，body `device_group` | `device:deviceGroup:update` | U、A | 是 | — | `DeviceGroup` |
| DeleteDeviceGroup | `DELETE /api/v1/{name=deviceGroups/*}` | `device:deviceGroup:delete` | U、A | 是 | — | `Empty` |
| AddDeviceGroupDevices | `POST /api/v1/{name=deviceGroups/*}:addDevices`，body `*` | `device:deviceGroup:addDevices` | U、A | 是 | 是 | `AddDeviceGroupDevicesResponse` |
| RemoveDeviceGroupDevices | `POST /api/v1/{name=deviceGroups/*}:removeDevices`，body `*` | `device:deviceGroup:removeDevices` | U、A | 是 | 是 | `RemoveDeviceGroupDevicesResponse` |

**DeviceImportTaskService / DeviceExportTaskService**

| RPC | HTTP | 权限码 | 主体 | audit | `request_id` | 返回 | 回放 |
|---|---|---|---|---|---|---|---|
| GenerateDeviceImportUploadUrl | `POST /api/v1/deviceImportTasks:generateUploadUrl`，body `*` | `device:deviceImportTask:create`（另校验 `device:device:create`） | U、A | 是（`device_import_upload.upload_url_generated`，不含 URL） | 是 | `GenerateDeviceImportUploadUrlResponse` | 否 |
| CreateDeviceImportTask | `POST /api/v1/deviceImportTasks`，body `device_import_task` | `device:deviceImportTask:create`（另校验 `device:device:create`） | U、A | 是 | 是 | `DeviceImportTask` | 是 |
| GetDeviceImportTask | `GET /api/v1/{name=deviceImportTasks/*}` | `device:deviceImportTask:read` | U、A | — | — | `DeviceImportTask` | — |
| ListDeviceImportTasks | `GET /api/v1/deviceImportTasks` | `device:deviceImportTask:read` | U、A | — | — | `ListDeviceImportTasksResponse` | — |
| CancelDeviceImportTask | `POST /api/v1/{name=deviceImportTasks/*}:cancel`，body `*` | `device:deviceImportTask:cancel` | U、A | 是 | 是 | `DeviceImportTask` | 是 |
| GenerateDeviceImportTaskDownloadUrl | `POST /api/v1/{name=deviceImportTasks/*}:generateDownloadUrl`，body `*` | `device:deviceImportTask:read` | U、A | 是（`download_url_generated`，不含 URL） | 是 | `GenerateDeviceImportTaskDownloadUrlResponse` | 否 |
| CreateDeviceExportTask | `POST /api/v1/deviceExportTasks`，body `device_export_task` | `device:deviceExportTask:create`（另校验 `device:device:read`） | U、A | 是 | 是 | `DeviceExportTask` | 是 |
| GetDeviceExportTask | `GET /api/v1/{name=deviceExportTasks/*}` | `device:deviceExportTask:read` | U、A | — | — | `DeviceExportTask` | — |
| ListDeviceExportTasks | `GET /api/v1/deviceExportTasks` | `device:deviceExportTask:read` | U、A | — | — | `ListDeviceExportTasksResponse` | — |
| CancelDeviceExportTask | `POST /api/v1/{name=deviceExportTasks/*}:cancel`，body `*` | `device:deviceExportTask:cancel` | U、A | 是 | 是 | `DeviceExportTask` | 是 |
| GenerateDeviceExportTaskDownloadUrl | `POST /api/v1/{name=deviceExportTasks/*}:generateDownloadUrl`，body `*` | `device:deviceExportTask:read`（另校验 `device:device:read`） | U、A | 是（同上） | 是 | `GenerateDeviceExportTaskDownloadUrlResponse` | 否 |

- 任务资源只含结果文件的元数据（`TaskResultFile`），不含 URL，创建与取消可以回放；下载地址由两个 `Generate*TaskDownloadUrl` 方法签发并写审计，因此「谁下载过导出文件」可追溯（第 14 节「个人信息」）。签发下载地址使用 `read` 权限码：能读任务的主体本来就能下载其结果，不另设动作。
- 任务的可见性按创建者隔离（D9、第 6.10 节）：Get、List、Cancel 与签发下载地址对数据范围不是 `ALL` 的调用方只作用于自己创建的任务。
- 「另校验」的设备权限码（D18）：导入会创建设备、导出会读取设备清单，任务权限码不覆盖设备权限码，只含 `deviceImportTask:*` 或 `deviceExportTask:*` 的自定义角色不能借任务越过设备权限；缺少时返回 `PERMISSION_DENIED`，越权矩阵（G9）覆盖「只有任务权限码、没有设备权限码」的组合。
- 不可回放集合的同步：apigw 设计中写死的不可回放集合由 T7 改为当前全集（D19）。
- api-linter 豁免（行内注释写理由）：`CreateDevice` 返回 `CreateDeviceResponse` 而不是资源（`core::0133::response-message-name`：明文密钥只能放在专用响应中，`Device` 不含密钥，D3）；`BatchCreateDevicesResponse` 的结果项是 `CreatedDevice` 而不是 `Device`（`core::0233::response-resource-field`，同 D3）；`BatchRevealDeviceSecrets` 的 URI 动词 `:batchRevealSecret` 与单台的 `:revealSecret` 及权限码对应、`GenerateDeviceImportUploadUrl` 的 URI 动词 `:generateUploadUrl` 与两个 `Generate*TaskDownloadUrl` 的 `:generateDownloadUrl` 省略与集合或资源重复的名词（均为 `core::0136::http-uri-suffix`）；`ListDevicesResponse.total_size_truncated`（`core::0132::response-unknown-fields`，D15）；`Device.location` 引用平台共用的 `iot.common.v1.GeoLocation`（`core::0215::foreign-type-reference`）；内部方法没有 HTTP 映射（`core::0127::http-annotation`），`ResolveDeviceAuthContext` 直接返回 `DeviceAuthContext`（`core::0136::response-message-name`），与 product 的内部接口相同。

**InternalService**（`internal: true`，只接受 S，**没有 HTTP 映射**，apigw 不登记）

| RPC | 权限码 | 调用方白名单（`internal.callers` 默认值） | 超时（调用方） | 说明 |
|---|---|---|---|---|
| CountProductDevices | `device:productDevice:count` | product | 1s，不重试 | 未删除设备数（第 6.5 节、P-N-1） |
| ResolveDeviceAuthContext | `device:deviceAuthContext:resolve` | connector（P2 接入） | 1s，仅对 `UNAVAILABLE` 重试 | 第 6.7 节；响应含明文密钥 |
| ResolveDeviceTargets | `device:deviceTarget:resolve` | command、connector、data、push（P2 接入：command 做单设备授权，connector 的管理 API 做单设备授权并取 `product_id` 与 `device_name`，data-api 解析查询的设备集合，push 判断订阅设备的可见性）；ota（P4 接入时登记）；其他服务（如 alarm）需要时在接入时登记，未登记返回 `PERMISSION_DENIED` | 5s（含查询池排队，语句超时 3s） | 第 6.11 节 |
| ResolveDeviceIdentity | `device:deviceIdentity:resolve` | pki（P1 接入） | 1s，仅对 `UNAVAILABLE` 重试 | 第 6.12 节；不含密钥 |

调用身份：调用方以自身服务身份调用（ADR-0027）；服务主体令牌不带租户，因此对外方法一律不接受 SERVICE，内部方法的租户由请求参数给出（认证上下文由 productKey 经 product 的路由确定），device 只在该租户的事务内读取。内部方法只读主库。`CountProductDevices`、`ResolveDeviceAuthContext`、`ResolveDeviceIdentity` 是点查询，使用独立的内部连接池，不与北向查询和消费者争用连接（第 12 节）；`ResolveDeviceTargets` 是范围查询，与北向的 DSL 列表共用查询池（池满时按到达顺序等待，D16），按租户的并发与北向列表分别计数，因此控制台流量只会让它排队、不会让它被拒；调用方超时取 5s，覆盖排队与 3s 的语句超时。

### 9.3 关键消息

**`Device`**（`device_service.proto`）

| # | 字段 | 类型 | 行为与校验 |
|---|---|---|---|
| 1 | `name` | string | `IDENTIFIER`；`devices/{uuid}` |
| 2 | `product` | string | `REQUIRED`、`IMMUTABLE`（Create 必填由 biz 判定，`IGNORE_IF_ZERO_VALUE`，API-113）；`resource_reference = product.iot/Product`；`^products/[0-9a-f-]{36}$` |
| 3 | `product_key` | string | `OUTPUT_ONLY` |
| 4 | `device_name` | string | `REQUIRED`、`IMMUTABLE`（同上）；`^[A-Za-z0-9_@:-]{4,64}$` |
| 5 | `display_name` | string | `OPTIONAL`；`max_len = 64` |
| 6 | `state` | `Device.State` | `OUTPUT_ONLY`；`STATE_INACTIVE` / `STATE_ONLINE` / `STATE_OFFLINE` / `STATE_SLEEPING` / `STATE_DISABLED`（第 5.3 节） |
| 7 | `connectivity` | `DeviceConnectivity` | `OUTPUT_ONLY`；从未上线时为空 |
| 8 | `tags` | `map<string, string>` | `OPTIONAL`；`max_pairs = 100`；键 `^[A-Za-z_][A-Za-z0-9_]{0,63}$`，值 `max_bytes = 256`；`sys_` 前缀与键值合计 ≤ 4096 字节由 biz 判定 |
| 9 | `location` | `iot.common.v1.GeoLocation` | `OPTIONAL`；取值范围由 biz 校验（第 5.4 节） |
| 10 | `department` | string | `OPTIONAL`；`resource_reference = iam.iot/Department`；`^departments/[0-9a-f-]{36}$`（`IGNORE_IF_ZERO_VALUE`） |
| 11 | `activate_time` | Timestamp | `OUTPUT_ONLY` |
| 12 | `create_time` / 13 `update_time` | Timestamp | `OUTPUT_ONLY` |
| 14 | `etag` | string | `OPTIONAL`；`revision` 的十进制串，Update / Delete / Enable / Disable / Reset 校验，不符返回 `CONFLICT` |

**其他消息要点**

| 消息 | 字段 |
|---|---|
| `DeviceConnectivity`（`types.proto`） | `state`（嵌套枚举 `STATE_ONLINE` / `STATE_OFFLINE` / `STATE_SLEEPING`，与 `Device.State` 的命名一致）、`change_time`、`reason`（如 `keepalive_timeout`）、`protocol`（小写协议名，如 `mqtt`）、`epoch`（会话 epoch，P2 新增，只用于判断新旧） |
| `ListDevicesRequest` | `page_size`（0 取 20，超过 500 按 500）、`page_token`、`skip`（0～10000）、`filter`（DSL，`max_bytes = 1024`，第 5.5 节）、`order_by`（只允许 `create_time` / `create_time desc`，默认后者） |
| `ListDevicesResponse` | `devices`、`next_page_token`、`total_size`（int32，不超过 100000 时为精确值，与当页同一快照，第 5.5.3 节）、`total_size_truncated`（超过时为 true，此时 `total_size` 为 100000） |
| `CreateDeviceRequest` | `device`（REQUIRED）、`request_id` |
| `CreateDeviceResponse` | `device`、`device_secret`（SECRET） |
| `BatchCreateDevicesRequest` | `requests`（1～500 个 `CreateDeviceRequest`，内层 `request_id` 必须为空；同一产品与部门）、`request_id` |
| `BatchCreateDevicesResponse` | `devices`（按请求顺序的 `CreatedDevice{device, device_secret(SECRET)}`） |
| `UpdateDeviceRequest` | `device`（REQUIRED）、`update_mask`（允许 `display_name`、`tags`、`location`、`department`；省略掩码时取请求中非零的这四个字段，`tags` 与 `location` 整体替换；`*` 按 API-31 全量替换这四个字段，请求中未提供的被清空：未提供 `department` 即清空部门，调用方范围为部门类（本部门、本部门及下级、自定义）时因此返回 `DEVICE_DEPARTMENT_INVALID`，`ALL` 与 `SELF` 范围的调用方可以清空，未提供 `tags` 即清空全部标签。service 单测含一条 `*` 清空字段的用例与一条 `SELF` 调用方用 `*` 清空部门成功的用例） |
| `DeleteDeviceRequest` | `name`、`etag`（可空） |
| `EnableDeviceRequest` / `DisableDeviceRequest` | `name`、`etag`（可空）、`request_id` |
| `ResetDeviceSecretRequest` / `Response` | `name`、`etag`（可空）、`request_id` / `device`、`device_secret`（SECRET） |
| `RevealDeviceSecretRequest` / `Response` | `name`、`request_id` / `device_secret`（SECRET） |
| `BatchRevealDeviceSecretsRequest` / `Response` | `names`（1～500，不重复）、`request_id` / `secrets`（按请求顺序的 `DeviceSecret{device, product_key, device_name, device_secret(SECRET)}`） |
| `DebugDeviceRequest` / `Response`（P2） | `name`、`topic`（1～256 字节的完整 Topic）、`payload`（bytes，1～65536 字节，JSON 中为 Base64）、`request_id` / `mid`（UUIDv7） |
| `DeviceGroup` | `name`、`display_name`（Create 必填由 biz 判定，≤ 64）、`description`（≤ 256）、`type`（嵌套枚举 `TYPE_STATIC` / `TYPE_DYNAMIC`，`REQUIRED`、`IMMUTABLE`）、`filter`（≤ 1024 字节，动态分组必填；输出为规范形式）、`member_count`（`OUTPUT_ONLY`，静态分组的全组成员数，含调用方范围外的设备）、`create_time`、`update_time`、`etag` |
| `ListDeviceGroupsRequest` | `page_size`（默认 20，≤ 500）、`page_token`、`skip`、`filter`（`max_bytes = 1024`；AND 子集：`display_name`（`=`，支持前缀）、`type`（`TYPE_STATIC` / `TYPE_DYNAMIC`）、`device`（只支持 `= "devices/{id}"`，其他写法为 `INVALID_ARGUMENT`；只匹配静态分组成员，多个 `device` 条件取交集；任一设备对调用方不可见时结果为空））、`order_by`（`create_time`、`display_name`；默认 `create_time desc`） |
| `UpdateDeviceGroupRequest` | `device_group`、`update_mask`（`display_name`、`description`、`filter`；`*` 按 API-31 全量替换：未提供的 `description` 被清空，未提供 `display_name` 或动态分组未提供 `filter` 返回 `INVALID_ARGUMENT`） |
| `Add/RemoveDeviceGroupDevicesRequest` / `Response` | `name`（分组）、`devices`（1～500 个 `devices/{uuid}`，不重复）、`request_id` / `added_count`（或 `removed_count`）、`member_count` |
| `DeviceImportTask` | `name`、`state`（嵌套枚举 `STATE_QUEUED` / `STATE_RUNNING` / `STATE_SUCCEEDED` / `STATE_FAILED` / `STATE_CANCELED`，API-72）、`progress_percent`、`create_time`、`start_time`、`end_time`、`product`（REQUIRED、IMMUTABLE）、`department`（OPTIONAL、IMMUTABLE）、`upload_id`（REQUIRED、IMMUTABLE，UUID）、`result`（`OUTPUT_ONLY` `DeviceImportResult{total_rows, created_count, failed_count, failure_file, result_file}`）、`error`（`OUTPUT_ONLY` `google.rpc.Status`）、`cancel_requested`（`OUTPUT_ONLY`）、`creator`（`OUTPUT_ONLY`，`user:<ID>` / `app:<ID>`，决定可见性与导入设备的 `created_by`） |
| `DeviceExportTask` | 同上的公共字段（含 `creator`）；`filter`（OPTIONAL、IMMUTABLE，DSL，`max_bytes = 1024`）；`result`（`DeviceExportResult{row_count, file}`） |
| `TaskResultFile`（`types.proto`） | `size_bytes`、`expire_time`（结束时间加生命周期天数）、`expired`（按 `expire_time` 判定，不访问对象存储）；不含 URL |
| `Generate{Import,Export}TaskDownloadUrlRequest` / `Response` | `name`（导入另有 `file`：`FILE_FAILURES` / `FILE_RESULT`，必填）、`request_id` / `download_url`（SECRET）、`expire_time` |
| `GenerateDeviceImportUploadUrlRequest` / `Response` | `content_length_bytes`（proto 校验 1～67108864，即 `import.max_bytes` 可配置的最大值；超过当前配置值（默认 5 MiB）由服务端返回 `DEVICE_IMPORT_FILE_INVALID`（`rule=too_large`））、`request_id` / `upload_id`、`upload_url`（SECRET）、`headers`（`map<string,string>`，≤ 8 个，含 `Content-Type`、`Content-Length` 与 `x-amz-meta-creator`，客户端 PUT 时必须原样携带）、`expire_time` |
| `CreateDevice{Import,Export}TaskRequest` | 任务资源（REQUIRED）、`request_id` |
| `ListDevice{Import,Export}TasksRequest` / `Response` | `page_size`（默认 20，≤ 100）、`page_token`、`skip`（≤ 10000）、`filter`（`max_bytes = 1024`；`state`、`create_time`、`creator`） / 调用方可见的任务、`next_page_token`、`total_size` |
| `CancelDevice{Import,Export}TaskRequest` | `name`、`request_id` |

**内部消息**（`internal_service.proto`）

| 消息 | 字段 |
|---|---|
| `CountProductDevicesRequest` / `Response` | `tenant_id`、`product_id`（UUID，REQUIRED） / `device_count`（int64；产品不存在或已删除时为 0，不报错） |
| `ResolveDeviceAuthContextRequest` | `product_key`（`^[A-Za-z0-9]{8,32}$`）、`device_name`（`^[A-Za-z0-9_@:-]{4,64}$`） |
| `DeviceAuthContext` | `tenant_id`、`product_id`、`device_id`、`device_secret`（SECRET）、`disabled`（bool）、`revision`（int64）、`credential_revision`（int64） |
| `ResolveDeviceTargetsRequest` | `tenant_id`（UUID）；`oneof target { string filter（≤ 1024 字节） ; string group（deviceGroups/{uuid}） ; DeviceIdList device_ids（≤ 1000 个 UUID） ; DeviceNameList device_names（product_key + ≤ 1000 个设备名） }`；`scope`（`TargetScope`，REQUIRED）；`page_size`（0～1000，0 取 1000）；`page_token`（绑定租户、目标与范围快照） |
| `TargetScope`（`types.proto`） | `data_scope`（`iot.iam.v1.DataScope`，未指定时结果为空集）、`department_ids`（≤ 50 个 UUID，不重复）、`creator`（PG-15 的 `created_by` 格式 `user:<ID>` / `app:<ID>`，≤ 64 字节，`DATA_SCOPE_SELF` 时必填，由服务端判定；字段名避开 AIP-140 禁用的介词 `by`） |
| `ResolveDeviceTargetsResponse` | `targets`（`DeviceTarget{device_id, product_id, device_name}`，顺序稳定但不承诺具体排序；`device_name` 供 command 组装下行 Topic、connector 定位会话，与 `device_id` 同一快照读出，任何目标都不为空，P2 新增）、`next_page_token`、`excluded_count`（`device_ids` / `device_names` 中不存在或不在范围内被剔除的个数） |
| `ResolveDeviceIdentityRequest` / `Response` | `tenant_id`、`product_key`、`device_name`、`scope`（`TargetScope`，REQUIRED） / `product_id`、`device_id`、`disabled`（不含密钥） |

### 9.4 主体类型与权限码

格式 `device:<资源>:<动作>`，`read` 覆盖 Get 与 List。

| 资源 | 动作 | 允许的主体 | 平台专用 |
|---|---|---|---|
| `device` | `read`、`create`、`update`、`delete`、`enable`、`disable`、`resetSecret`、`debug`（P2） | USER、APP | 否 |
| `device` | `revealSecret` | USER | 否 |
| `deviceGroup` | `read`、`create`、`update`、`delete`、`addDevices`、`removeDevices` | USER、APP | 否 |
| `deviceImportTask` | `read`、`create`、`cancel` | USER、APP | 否 |
| `deviceExportTask` | `read`、`create`、`cancel` | USER、APP | 否 |
| `productDevice` | `count`（内部） | SERVICE（product） | 内部 |
| `deviceAuthContext` | `resolve`（内部） | SERVICE（connector） | 内部 |
| `deviceTarget` | `resolve`（内部） | SERVICE（command、connector、data、push；ota 与其他服务接入时登记） | 内部 |
| `deviceIdentity` | `resolve`（内部） | SERVICE（pki） | 内部 |

- 应用主体可以创建设备、批量创建与重置密钥（产线自动化），但不能查看已有设备的密钥：应用凭据泄露时，攻击者只能拿到它自己创建或重置的设备的密钥，重置会使合法设备掉线而暴露异常，不能静默读出存量设备的密钥；重置按设备数受密钥操作限额约束并有 `IotDeviceSecretResetBurst` 告警，循环重置整个设备群所需的时间远长于告警窗口（第 12、14 节）。
- `device:deviceAuthContext:resolve` 只能出现在 `connector` 下（配置校验强制，同 product 对 `productSecret:verify` 的约束）。
- 任务权限码不隐含设备权限码：导入任务的创建与上传地址另需 `device:device:create`，导出任务的创建与下载地址另需 `device:device:read`（D18）。
- 平台管理员代租户操作时经 `pkg/authz` 的旁路通过权限码检查，但不能查看设备密钥（D18）。
- `device:device:debug` 不隐含 `device:device:read` 与 data 的读权限：能注入不等于能看到结果。控制台的调试页面需要 `device:device:debug`、`data:messageLog:read` 或 `data:messageTrace:read`，查看推送的属性值另需 `data:property:read`。
- `device` 没有平台专用权限码；租户模板可以按资源写 `device:<资源>:*`。

### 9.5 iam 菜单与角色模板登记

由 T7 以单独提交修改 iam（文件归属见第 19 节）：

1. `services/iam/internal/data/catalog/menus.yaml` 追加目录 `device`（设备管理）：页面「设备」（`device:device:read`；操作新建与批量创建（`create`）、编辑、删除、启用、禁用、重置密钥、查看密钥）、「分组」（`device:deviceGroup:read`；操作新建、编辑、删除、添加设备、移除设备）、「导入任务」（`device:deviceImportTask:read`；操作新建、取消；下载结果文件随页面权限）、「导出任务」（`device:deviceExportTask:read`；操作新建、取消；下载同上）。内部权限码不上菜单。
2. `role_templates.yaml` 递增 `catalog_version`（2 → 3）：`tenant_admin` 逐资源追加 `device:device:*`、`device:deviceGroup:*`、`device:deviceImportTask:*`、`device:deviceExportTask:*`（不写 `device:*:*`：会匹配内部权限码的模式，且与 product 的写法保持一致）；`tenant_viewer` 逐资源追加四个 `:read`（不写 `device:*:read`，`Pattern.Covers` 要求通配段对通配段）。任务按创建者隔离（第 6.10 节），`tenant_viewer` 的 `read` 只能看到自己创建的任务，除非其数据范围为全部数据。
3. `catalog_test.go`：`templateDigests` 追加版本 3 的摘要（旧条目不改）；空导入 `api/gen/go/iot/device/v1`，`catalogPackages` 追加 `"iot.device.v1"`；参照 product 新增 device 的目录用例；`TestTemplateCoverage` 通过。
4. 内置模板追加 device 权限后，iam biz 的两组测试夹具 `user_helpers_test.go`（`userAdminPerms`）与 `grant_test.go`（`deptAdminPerms`）按「覆盖内置模板」核对（两组夹具已含 `device:*:*`，覆盖版本 3 新增的 device 权限，只更新注释），并新增用例固定「没有 device 权限的自定义管理角色不能再授予内置模板」的升级行为（0054 的先例）；归属直接列入 T7。
5. iam `internal.callers.device` 保持 `[iam:rolePermission:resolve, iam:department:expand]`（device 受数据范围约束，需要展开部门）。
6. iam 设计 §9.2、§9.5、§11 同步；发布说明写明：租户自定义的管理角色需要补上 device 权限，否则授予内置模板时返回 `PERMISSION_NOT_GRANTABLE`。

P2：`menus.yaml` 的「设备」页面追加操作「在线调试」（`device:device:debug`），并按 iam 设计 Q9 递增 `catalog_version`。`tenant_admin` 的 `device:device:*` 已覆盖该权限码，`tenant_viewer` 不授予，角色模板内容不变，新版本的摘要与上一版本相同。目录测试把菜单与 proto 声明的权限码逐一核对，因此这项修改与 `DebugDevice` 的生成代码同一次提交（iam 设计附录 B，IAM-P2-11；第 19.2 节）。

### 9.6 错误原因

`api/proto/iot/device/v1/errors.proto` 的 `DeviceErrorReason`（默认类别 `FAILED_PRECONDITION`；生成的 `Reason()` 去掉 `DEVICE_ERROR_REASON_` 前缀）：

| 值 | reason | code | 场景与 metadata |
|---|---|---|---|
| 1 | `DEVICE_NOT_FOUND` | NOT_FOUND | 设备不存在、已删除、属于他租户或不在调用方数据范围内（BOLA 统一）；认证上下文中还包括产品不存在或有墓碑。metadata `device`（按名称查找时为 `product_key`、`device_name`）。协议 §4.5 专用映射 404 |
| 2 | `DEVICE_DISABLED` | FAILED_PRECONDITION | 对禁用设备执行需要启用的操作：在线调试注入（P2），以及 P4 的动态注册与 JITP（D-N-10、D-N-20）；connector 依据认证上下文的 `disabled` 直接拒绝认证（协议 §2.10），不经本原因。metadata `device`。协议 §4.5 专用映射 6901 |
| 3 | `DEVICE_NAME_DUPLICATED` | ALREADY_EXISTS | 产品内已有同名的未删除设备。metadata `product`、`device_name` |
| 4 | `DEVICE_PRODUCT_NOT_FOUND` | NOT_FOUND | 建设备、批量创建、导入、在线调试注入时产品不存在、属于他租户或已有墓碑。metadata `product` |
| 5 | `DEVICE_DEPARTMENT_INVALID` | INVALID_ARGUMENT | 部门不存在或不在调用方的数据范围内（两者不区分）；调用方为部门类范围却未指定部门。metadata `department` |
| 6 | `DEVICE_NODE_TYPE_UNSUPPORTED` | FAILED_PRECONDITION | 建设备、批量创建、导入时产品的节点类型为边缘或视频（由 edge、video 登记，D-N-22）。metadata `product`、`node_type` |
| 7 | `DEVICE_DEBUG_TOPIC_NOT_ALLOWED` | FAILED_PRECONDITION | 在线调试注入的 Topic 不在允许范围内：不是允许的物模型上行、身份段不是该设备的，或产品没有授予该自定义 Topic 的发布权限（P2，第 6.13 节）。metadata `topic` |
| 10 | `DEVICE_GROUP_NOT_FOUND` | NOT_FOUND | 分组不存在、已删除或属于他租户。metadata `device_group` |
| 11 | `DEVICE_GROUP_NAME_DUPLICATED` | ALREADY_EXISTS | 租户内已有同名分组。metadata `display_name` |
| 12 | `DEVICE_GROUP_TYPE_MISMATCH` | FAILED_PRECONDITION | 对动态分组增删成员，或给静态分组设置条件。metadata `device_group`（创建时没有）、`type`（`TYPE_STATIC` / `TYPE_DYNAMIC`） |
| 20 | `DEVICE_IMPORT_TASK_NOT_FOUND` | NOT_FOUND | 导入任务不存在、属于他租户或对调用方不可见（第 6.10 节）。metadata `device_import_task` |
| 21 | `DEVICE_EXPORT_TASK_NOT_FOUND` | NOT_FOUND | 导出任务不存在、属于他租户或对调用方不可见。metadata `device_export_task` |
| 22 | `DEVICE_TASK_FINISHED` | FAILED_PRECONDITION | 取消已成功或已失败的任务，或已进入收尾、目标终态为成功或失败的导入任务（已取消或收尾目标为取消的任务再次取消返回当前任务，不报错）。metadata `state`（终态或收尾的目标终态） |
| 23 | `DEVICE_IMPORT_FILE_INVALID` | INVALID_ARGUMENT | 上传对象不存在、不是调用方签发的上传地址上传（与不存在不区分）、超过大小，或文件整体不合法（表头、编码、行数）；任务创建时或首步返回。metadata `rule`（`upload_not_found`、`too_large`、`header`、`encoding`、`too_many_rows`、`line_too_long`）、`row`（可空） |
| 24 | `DEVICE_EXPORT_LIMIT_EXCEEDED` | FAILED_PRECONDITION | 导出行数超过上限（任务的 `error`）。metadata `limit` |
| 25 | `DEVICE_TASK_FILE_UNAVAILABLE` | FAILED_PRECONDITION | 签发下载地址时结果文件不可下载。metadata `file`（`failures`、`result`、`devices`）、`rule`：`not_ready`（任务尚未结束，稍后再试）、`absent`（已结束但没有该文件：导入无对应行或走不生成文件的终态路径，导出已失败或已取消；不会再有文件）、`expired`（已按生命周期过期） |

公共原因复用：etag 冲突 `CONFLICT`；配额 `QUOTA_EXCEEDED`（metadata `quota`：`devices_per_tenant`、`device_groups_per_tenant`、`devices_per_static_group`、`active_tasks_per_tenant`、`import_uploads_per_tenant_per_day`、`export_tasks_per_tenant_per_day`）；批量操作、密钥操作设备数、在线调试注入与按租户的范围查询并发的限流 `RATE_LIMITED`（metadata `retry_after_ms`）；字段格式与 DSL `INVALID_ARGUMENT`（`field.*`，DSL 为 `field.filter`）；查询超时 `TIMEOUT`；在线调试注入没有得到 PubAck 时为 `TIMEOUT`（metadata `mid`），发布之前没有在时限内完成时为 `UNAVAILABLE`（第 6.13 节）。biz 在 `internal/biz/errors.go` 声明同名哨兵，`internal/service/errors_test.go` 遍历 `DeviceErrorReason_name` 校验一致，并向 `errorx.Catalog` 注册中英文模板。设备侧错误码：6601（已激活）、6200～6206（子设备）、6300～6302（影子）等随 P4 能力以兼容新增的 reason 登记到协议 §4.5（附录 A）：网关与子设备见[网关与子设备](p4-gateway.md)第 8.3 节，动态注册见[设备凭据](p4-credentials.md)第 12.3 节，影子、远程配置与设备文件见[设备数据与文件](p4-device-ops.md)第 8.3 节。

### 9.7 校验、幂等与兼容性

- **校验与部分更新**：资源消息同时用于 Create 与 PATCH，Create 必填字段（`Device.product` / `device_name`、`DeviceGroup.display_name` / `type`）带 `IGNORE_IF_ZERO_VALUE` 或只用零值合法的规则，必填语义由 biz 判定（API-113）；任务资源没有 Update，`product`、`upload_id` 的必填由 protovalidate 直接校验（格式规则不带 `IGNORE_IF_ZERO_VALUE`）；`update_mask` 白名单防批量赋值（SEC-54）；service 单测覆盖「只带单个字段的 PATCH 通过 protovalidate」（每个 Update 方法一例）。
- **幂等**：与 iam、product 相同，`request_id` 只接受、不去重；北向去重由 apigw 的 `Idempotency-Key` 负责（D19）。启用、禁用对已是目标状态的设备是无操作（不写审计、不发事件），分组成员增删对已是或不是成员的设备跳过，任务取消对已请求取消（`cancel_requested=true`）或已是 CANCELED 的任务返回当前任务（不写审计；SUCCEEDED、FAILED 与收尾目标为二者之一的导入任务返回 `DEVICE_TASK_FINISHED`），因此这些方法重复执行是安全的；创建类方法重复执行会再建一个对象（绕过 apigw 时）或因同名返回 `DEVICE_NAME_DUPLICATED`；查看密钥与签发地址重复执行再写一条审计（查看返回同一明文，签发返回新地址）；在线调试注入重复执行再注入一条、mid 不同，处理结果只是多一条报文记录。在线调试得到 `TIMEOUT` 时报文可能已注入，apigw 按「结果未知」处理，客户端先按 metadata 中的 mid 查询，再换新的 `Idempotency-Key` 重试（API-82）。单测覆盖「对排队中的任务连续取消两次，第二次成功且没有第二条审计」与「对运行中的任务连续取消两次，只有一条审计」与「收尾中（目标 FAILED）的任务取消返回 `DEVICE_TASK_FINISHED`，没有审计」。
- **`request_id`**：按 API-80，Create、有副作用的自定义方法（含只写审计与扣减限额的查看密钥、签发上传与下载地址）与批量方法都带 OPTIONAL 的 `request_id`；没有 `request_id` 的写方法只有 Update 与 Delete（AIP-155 不要求）。
- **限流**：批量创建、批量查看密钥、分组成员增删、生成上传地址、创建导入与导出任务、密钥操作设备数、在线调试注入与范围查询（DSL 列表与计数、设备集合解析）的并发按租户限流（D16；范围查询只在本租户超出时被拒，查询池满时排队而不拒绝），超出返回 `RATE_LIMITED`，在事务之前判定、没有副作用，apigw 按「确定未执行」释放幂等占位（API-82）。
- **响应大小**（apigw 的 gRPC 客户端接收上限 4 MiB，超过时 apigw 在本地返回 `RESOURCE_EXHAUSTED` 并按结果未知处理，对已提交的批量创建意味着明文密钥丢失，因此按最坏情况给出上界）：单台 `Device` 的 protobuf 编码最坏约 5.3 KiB（标签键值合计 ≤ 4096 字节加 100 个 map 条目约 400 字节的开销；其余字段：资源名、产品、productKey、设备名、≤ 64 字符的昵称（≤ 256 字节）、位置、部门、连接状态、三个时间与 etag，合计约 0.8 KiB）。`ListDevicesResponse` 500 台约 2.6 MiB；`BatchCreateDevicesResponse` 500 项（每项加 34 字节的密钥）约 2.7 MiB；`BatchRevealDeviceSecretsResponse` 500 项约 80 KB。三者都小于 4 MiB，且与请求体大小（apigw `max_body_bytes` 4 MiB）无关；标签合计上限（D10）是这一上界的前提，放宽它时须同时缩小这几个方法的批量上限。这些响应超过 apigw 幂等记录的 `max_response_bytes`，本来也不可回放。
- **兼容性**：P2 的变化都是兼容新增：`DeviceService.DebugDevice`、`DeviceConnectivity.epoch`、错误原因 `DEVICE_DEBUG_TOPIC_NOT_ALLOWED` 与审计摘要 `DeviceDebugAuditSummary`，不需要迁移（`device_connectivity` 已有 `epoch` 列）。P4 的拓扑、影子、远程配置、文件、动态注册以新服务或新方法兼容新增；`Device` 新增字段只做兼容新增（如 P4 的固件版本、设备上报标签）；P4 的 JITP 建设备（D-N-20）与删除核实（D-N-5）以 `InternalService` 的新方法兼容新增，全部内部方法与字段编号见 [P4 跨服务契约](p4-contracts.md)第 4、7 节。

## 10. 事件

**生产**（`ce-source=/iot/device`；DOMAIN、TASKS、AUDIT 经 outbox，与业务数据同事务，`Nats-Msg-Id` = outbox 记录 ID；调试注入同步发布，任务状态以 core 发布；消息体不含 `deviceSecret`，MQ-25）

| Stream | Subject | `ce-type` | 消息体 | `ce-tenant` | 消费者 |
|---|---|---|---|---|---|
| `DOMAIN` | `dom.device.device.changed` | `iot.device.device.changed.v1` | `DomainEvent` + `DeviceChangedPayload` | 设备所属租户 | **connector 各副本 core 订阅**（P2，MQ-19 第四项受控例外，ADR-0035）：失效认证上下文缓存；P1 无订阅方 |
| `DOMAIN` | `dom.device.device.access_revoked` | `iot.device.device.access_revoked.v1` | `DomainEvent` + `DeviceAccessRevokedPayload` | 同上 | connector（P2，durable `connector-dom-device`）：按会话注册表踢线；P1 无消费者 |
| `DOMAIN` | `dom.device.device.deleted` | `iot.device.device.deleted.v1`（已在 MQ ce-type 表登记，本设计补充载荷） | `DomainEvent` + `DeviceDeletedPayload` | 同上 | 只作通知，没有消费者。pki 不据此自动吊销证书（pki 设计第 5.3 节，D-N-19）。P4 的跨服务清理使用 `dom.device.device.purge_requested`，pki 随清理请求吊销证书（[清理与注销](p4-purge.md)第 11 节，D-N-5） |
| `TASKS` | `task.device.import`、`task.device.export` | `iot.device.import.step_scheduled.v1`、`iot.device.export.step_scheduled.v1`（与 subject 的 token 对应，MQ-29） | `iot.event.v1.TaskStep`（平台通用的任务步骤消息，ADR-0036；`task_id`、`kind`、`step`） | 任务所属租户 | device 自身（`device-task-import`、`device-task-export`） |
| `AUDIT` | `audit.device.{entity}.{action}`（entity：`device`、`device_group`、`device_import_task`、`device_export_task`、`device_import_upload`、`device_task`；action 见 D17 与第 8.3 节） | `iot.audit.record.created.v1` | `iot.event.v1.AuditRecord` | 资源所属租户；任务清理为平台租户 | iam（`iam-audit`） |
| `UPLINK_{p}` | `iot.up.{p}.sim`（P2，`mq.UplinkSimSubject`） | `iot.connector.uplink.received.v1` | `UplinkEnvelope`（`simulated = true`，第 6.13 节）；`Nats-Msg-Id` 为信封 mid | 设备所属租户 | processor（`processor-uplink`） |
| core | `rt.{tenant}.task`（P2，`mq.RealtimeSubject`） | `iot.device.import.task_updated.v1`、`iot.device.export.task_updated.v1` | `iot.event.v1.TaskUpdate`（`pkg/lro` 发布，第 6.14 节） | 任务所属租户 | push |

每次写操作发布的领域事件见第 6.4 节的表。P1 不为分组、任务、查看密钥与设备属性（标签、部门等）的变化发布领域事件：P1 没有消费方。持续型 Job、以分组为目标的告警与按范围的数据转发需要分组成员与设备属性的变化信号，由 D-N-25 以兼容新增的事件提供（P3 / P4）。

**载荷**（`events.proto`）

| 消息 | 字段 |
|---|---|
| `DeviceChangedPayload` | `device_id`、`product_id`、`product_key`、`device_name`（connector 按 `(product_key, device_name)` 索引缓存，按 `(device_id, revision)` 判断新旧）、`revision`（变化后的设备 revision，与 `aggregate_version` 相同）、`change`（嵌套枚举 `CHANGE_CREATED` / `CHANGE_DISABLED` / `CHANGE_ENABLED` / `CHANGE_SECRET_RESET` / `CHANGE_DELETED`）、`credential_revision` |
| `DeviceAccessRevokedPayload` | `device_id`、`product_id`、`product_key`、`device_name`、`reason`（嵌套枚举 `REASON_DISABLED` / `REASON_CREDENTIAL_RESET` / `REASON_DELETED`，对应协议 §11.7 的 `disabled` / `credential_reset` / `deleted`）、`revision`、`credential_revision` |
| `DeviceDeletedPayload` | `device_id`、`product_id`、`product_key`、`device_name`、`delete_time`、`cause`（嵌套枚举 `CAUSE_USER` / `CAUSE_PRODUCT_DELETED`） |

**审计摘要**（`audit.proto`）：`DeviceSecretAuditSummary{credential_revision}`（`secret_reset` / `secret_revealed` 的前后值）、`DeviceGroupMembershipAuditSummary{devices（≤ 500 个资源名）, member_count}`（`devices_added` / `devices_removed`）、`DeviceTaskCleanupAuditSummary{deleted_count, failed_count}`、`DeviceImportUploadAuditSummary{upload_id, content_length_bytes, expire_time}`（`upload_url_generated`）、`DeviceTaskDownloadAuditSummary{file, expire_time}`（`download_url_generated`）、`DeviceDebugAuditSummary{mid, topic, payload_size_bytes}`（`debug_requested` / `debug_failed`，P2）；签发 URL 的审计都不含 URL，在线调试的审计不含报文内容。设备、分组与任务的前后值使用资源消息本身（都不含密钥与 URL）；`device.updated` 只记录变化的字段与标签键（D17）。

**幂等与顺序语义**

| 事件 | `aggregate_type` | `aggregate_version` | 消费者的合并方式 |
|---|---|---|---|
| `device.changed` | `device` | 设备 `revision` | 只用于失效：按 `(device_id, revision)` 记录已观测值，`device_id` 相同时只提升 revision 并丢弃小于它的缓存条目，`device_id` 不同（同名重建）时直接替换、不计回退告警；`CHANGE_CREATED` 无条件清除负缓存；重复、乱序、丢失都安全（丢失由 TTL 兜底，吊销由 `access_revoked` 与吊销水位保证，ADR-0035） |
| `device.access_revoked` | `device` | 设备 `revision` | connector 先把 `revision` 写成该设备的吊销水位（按 `device_id` 存键，事件只提升水位；回源的权威结果低于水位时由 connector 下调并告警，ADR-0035 约定 4），再按 `(device_id, revision)` 判断：只断开 `device_id` 与事件相同、且建立时读到的 `revision` 小于事件值的会话（同名重建的新会话与已基于新状态建立的会话不踢）；重复执行无副作用 |
| `device.deleted` | `device` | 删除时的 `revision` | 终态，天然幂等。只作通知，不得据此执行不可逆清理 |

**大小**：三个领域事件约 250 字节；`TaskStep` 约 100 字节。审计记录中可能较大的有两类：500 个资源名的成员摘要约 25 KB；`device.updated` 的前后值各至多约 5 KB（标签合计 ≤ 4 KiB，D10），整条记录远小于 MQ-24 的 64 KB 建议上限与 pkg/audit 单值 32 KiB 的上限。

**总量**：设备事件量与写操作量相同：批量创建与导入每台设备一条 `device.changed` 与一条审计，导入 1 万台约 2 万条 outbox 记录。device 的 relay 每批 500 条（`outbox.batch_size`），导入步骤的全局在途数为 2（`device-task-import` 的 MaxAckPending），约每秒 1300 条 outbox 记录；但批量创建（`ratelimit.batch` 下单个租户两个副本合计可达约 1 万条/秒）、多个租户叠加与 `device-dom-product` 的清理批次都可能超过 relay 的发布能力，只靠限定产出不能保证吊销延迟。因此 relay **优先发布吊销类记录**（P-D5 为 `pkg/mq/outbox` 增加 `RelayConfig.PrioritySubjects`，device 配置为 `dom.device.device.access_revoked`）：每批先按记录 ID 锁定优先 subject 的待发布记录，再用普通记录补满本批。积压按上面的产出速率估算可达数十万条（单租户配额 10 万台的批量创建约 20 万条，多个租户叠加与产品删除清理可达百万级），只含 `id` 的部分索引 `idx_mq_outbox_id` 不能按 subject 定位，每批的探测都要扫完整个积压；因此 P-D5 在 `mq_outbox` 上增加部分索引 `idx_mq_outbox_subject_id (subject, id) WHERE published_at IS NULL AND dead_at IS NULL`（只加索引、不改列，由 `outbox.SchemaUp` 幂等建立），优先探测按每个优先 subject 做一次索引范围扫描（`subject = $s ORDER BY id LIMIT n`），优先积压的年龄统计同样走该索引，代价只与优先记录数有关、与普通积压无关；代价是每条 outbox 记录写入时多一次索引插入。优先发布改变了 `access_revoked` 与同一设备其他事件之间的发布顺序，消费方都按 `revision` 合并，不受影响。P-D5 在普通记录积压不少于 50 万条时实测单次优先探测的耗时（附 EXPLAIN）、优先记录的发布延迟与 relay 吞吐；T2 实测「批量创建打满限流时禁用设备的 `access_revoked` 发布延迟」，T5 实测导入期间的同一指标，记入改动记录。`device.changed` 是 core 广播，P2 起每个 connector 副本都会收到，单条消息很小，导入高峰约 700 条/秒，订阅方只做内存操作。

**消费**

`/readyz` 首次返回成功前，除了业务连接池与 NATS 检查通过，还须由 `mq.Consumer.Ready()` 确认 `device-dom-product` 和全部分区的 `device-status` 已建立 durable 并订阅通告。EVENTS 按兴趣保留，空环境应在此后才发布首批状态事件。运行中短暂暂停拉取不会撤销该首次启动信号，业务池与 NATS 仍持续接受检查。

| Stream | Subject 过滤 | 消费者 | 有无副作用 | 幂等方式（MQ-32） | MaxDeliver / AckWait / HandlerTimeout / DLQ | 可容忍的依赖故障时长 |
|---|---|---|---|---|---|---|
| `DOMAIN` | `dom.product.product.deleted` | `device-dom-product` | 写墓碑、软删除设备 | 状态比较：墓碑只写一次、只删除未删除的窗口内设备（第 6.5 节），不用 inbox | 12 / 30s / 24s / `dlq.device.device-dom-product` | product 或 PG 约 10～18 分钟 |
| `EVENTS_{p}`（每个分区一个） | `iot.evt.*.status.>` | `device-status` | 写连接状态与激活时间 | epoch 与状态秩的条件 UPSERT（第 5.3 节），不用 inbox | 20 / 30s / 10s / `dlq.device.device-status` | PG 约 30～60 分钟 |
| `TASKS` | `task.device.import` | `device-task-import` | 建设备、写暂存行与结果文件 | 按状态条件更新（MQ-32，ADR-0036 约定 3），条件键（`task_id`, `step`）：任务行的 `step` 与消息一致才执行，检查点与下一步消息同事务，不用 inbox | 8 / 60s / 45s / `dlq.device.device-task-import` | PG、S3、KMS 约 2～4 分钟；超过则任务 FAILED |
| `TASKS` | `task.device.export` | `device-task-export` | 写导出文件的分片 | 同上；分片按分片号覆盖上传，重做结果相同 | 8 / 60s / 45s / `dlq.device.device-task-export` | 同上 |
| core 订阅 | `dom.iam.permission.changed` | 每副本（`pkg/iamclient.Broadcast` + `NewPermissionHandler(az, expander, maxJump)`） | 只清进程内缓存（权限与部门展开） | `ObserveVersionBounded` 只增；`org_tree_version` 变大时清展开缓存 | 不适用（重连与 slow consumer 时 Purge） |
| core 订阅 | `dom.product.product.changed` | 每副本（`pkg/productclient.NewBroadcast`，组件名 `product-broadcast`） | 只失效产品配置缓存 | 按已观测 `revision`（ADR-0033） | 不适用（重连时标记待复核） |

- **可容忍的依赖故障时长**：pkg/mq 按投递次数指数退避（基数 1s、上限 5 分钟、50%～100% 抖动），达到 MaxDeliver 后转入 DLQ 并从 Interest 流中删除，因此依赖不可用时消息不会无限期「积压等待」。表中时长 ≈ 前 MaxDeliver − 1 次退避之和 + MaxDeliver × HandlerTimeout：`device-status` 的条件 UPSERT 天然幂等，MaxDeliver 取 20；`device-dom-product` 以状态实现幂等，取 12 以覆盖 product 的主库切换等分钟级故障（MQ-50 建议有副作用的消费者取 5，此处偏差的理由是幂等不依赖投递次数）；任务步骤取 8，超过后任务 FAILED，由用户重新提交。
- **DLQ 处置**（runbook）：`device-status` 的 DLQ 重放是安全的（epoch 合并），按 MQ-59 / MQ-60 由 data-api 重放回原 subject（data-api 因此持有 `iot.evt.>` 的重放权，登记为剩余风险，第 14 节），重放前确认 PG 已恢复；不重放时设备的下一个状态事件也会纠正连接状态。`device-dom-product` 的 DLQ 由 data-api 重放（`dom.>`），核实「产品仍存在」进入的 DLQ 不重放，按 `IotDeviceProductDeleteUnverified` 排查。任务步骤的 DLQ 不重放（任务已 FAILED）。
- **MaxAckPending**（MQ-53：不小于「副本数 × 每副本每 stream 的在途上限」，在途上限为 BatchSize + 并发数 × MaxBatch，逐条模式的 MaxBatch 视为 1，另留 NAK 的余量；副本数按共享契约 §6.4 取 4）：
  - `device-status` 每分区 1500：4 × (100 + 2 × 100) = 1200，余 300 条供 NAK。批次失败（锁等待超时）极少；PostgreSQL 整体不可用时在途占满即停止投递，见第 6.6 节。处理能力的核算见第 12 节。
  - `device-dom-product` 为 4，`device-task-import` 与 `device-task-export` 各为 2，都小于上述算式（任务步骤按 2 个副本为 2 × (1 + 1) = 4），是有意的偏差：这里的 MaxAckPending 就是全部副本合计的并发上限，用来限定删除清理与任务步骤的在途数，导入的在途步骤同时限定 outbox 的产出速率。代价是消息退避期间占用名额，同类任务最多推迟到任务失败（约 2～4 分钟）；积压见 `iot_mq_consumer_pending_messages`。
- 未知 ce-type 一律 ack 并计为 `skipped`（MQ-51）；租户与系统主体取自 `ce-tenant`（MQ-52），与消息体中的租户不一致时按永久错误进 DLQ。
- device 不订阅 `dom.iam.department.deleted`（D9）与租户事件（第 3.2 节）。

**NATS 授权**（T8 在 `deploy/nats/nats-server.conf` 新增 `DEVICE_PERMISSIONS` 与独立口令 `IOT_NATS_DEVICE_PASSWORD`，MQ-65、L-21；完整 subject 以该文件为准）：

| 方向 | 允许 |
|---|---|
| publish | `dom.device.>`、`audit.device.>`、`task.device.>`、`dlq.device.>`；leader 租约 KV：`outbox.device`、`task-cleanup.device`（按 key 逐个授权，MQ-65 补充）；JetStream API：`$JS.API.INFO`、`$JS.API.STREAM.INFO.{DOMAIN,AUDIT,TASKS,DLQ,EVENTS_0..EVENTS_7,KV_iot_leader}`、四类 durable 的 `CONSUMER.CREATE` / `DURABLE.CREATE` / `INFO` / `MSG.NEXT`（`DOMAIN.device-dom-product`、`EVENTS_{p}.device-status`、`TASKS.device-task-import`、`TASKS.device-task-export`）、对应的 `$JS.ACK.….>`、`$JS.API.STREAM.MSG.GET.{DOMAIN,EVENTS_{p},TASKS}`（MAX_DELIVERIES 转 DLQ）。P2 增加 `iot.up.*.sim`（在线调试注入）、`rt.*.task`（任务状态推送）与 `$JS.API.STREAM.INFO.UPLINK_{0..7}`（逐个列出，启动时校验流存在且包含 `.sim` subject，MQ-11） |
| subscribe | `dom.iam.permission.changed`、`dom.product.product.changed`（core 广播）；上述 durable 的 MAX_DELIVERIES 通告；`_INBOX.>` |
| 同步修改 | 共用的 `SERVICE_PERMISSIONS` 增加 deny：`dom.device.>`、`audit.device.>`、`task.device.>`（device 有副作用的输入与审计只能由 device 发布）；device 四类 durable 的 `$JS.API.CONSUMER.{CREATE,DURABLE.CREATE,DELETE,MSG.NEXT}.<stream>.<durable>` 与 `$JS.ACK.<stream>.<durable>.>`（`EVENTS_{p}` 按分区逐个列出），以及 leader 租约键 `$KV.iot_leader.outbox.device`、`$KV.iot_leader.task-cleanup.device`（共用口令的服务不能拉走并 ack device 的任务步骤、状态与产品删除事件，不能删除 device 的 consumer，也不能抢占 relay 的租约而推迟 `access_revoked`）。状态事件 `iot.evt.*.status.>` 的发布权只授予 processor（与重放的 data-api），作为 P2 processor 部署的前置条件登记在附录 A D-N-21；`iot.evt` 的其他 type 由各自的生产者设计决定（P1 没有状态事件的生产者，device-status 另做租户一致性校验，第 6.6 节）。data-api 的重放权增加 `iot.evt.>`（MQ-59 / MQ-60，EVENTS 消费者的 DLQ 由它重放），拒绝清单增加广播 `dom.device.device.changed`（没有 durable 消费者，不会进入 DLQ）；`smoke.sh` 中原先借用 device 用户验证「发布 `dom.product.>` 被拒」的用例改用仍使用共用口令的用户（如 pki），并新增 device 的越权用例（发布他人领域事件与审计、订阅他人 durable、删除 stream），以及「共用口令用户拉取 device 的 durable、写 device 的 leader 键被拒」 |

NATS 的 `*` 只匹配完整 token，`EVENTS_{p}` 按分区逐个列出（P=8，MQ-12）。0075 由 `iotctl nats init` 预建，每个分区限制 512 MiB（`events_max_bytes`），本地单副本共 4 GiB，给 10 GB 文件存储中的其他流和租约留出空间。生产容量按 MQ-10 测算。P1 已禁止共用账号发布状态，P2 由 processor 以独立账号接入。

P2 的授权由 T2-17 写入 `nats-server.conf`。`iot.up.*.sim` 不匹配 `iot.up.{p}`，因此 device 发不出真实上行与连接事件；`smoke.sh` 中 device 用户的用例：

| 操作 | 预期 |
|---|---|
| 发布 `iot.up.0.sim`，带不可能匹配的 `Nats-Expected-Last-Subject-Sequence` | 允许：流返回序号不符（`err_code` 10071），没有权限拒绝，也不写入消息 |
| 发布 `rt.<租户>.task` | 允许：没有权限拒绝 |
| 发布 `iot.up.0`、`iot.up.0.sim.x`、`iot.evt.0.status.<租户>.<产品>`、`iot.scriptretry.p0.sim`、`iot.down.<节点>`、`rt.<租户>.prop`、`rt.<租户>.status` | 拒绝 |
| 订阅 `iot.up.>`、`rt.>` | 拒绝 |

## 11. 配置

`services/device/conf.Config`（内嵌 `app.Config`；环境变量前缀 `IOT_DEVICE_`，层级用 `__`；密钥经 `*_FILE` 注入）：

| 键 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `app` | `app.Config` | `name=device` | 进程级配置 |
| `grpc` | `grpcx.ServerConfig` | `:9000` | 没有业务 HTTP 端点（管理端口由 `pkg/app` 提供） |
| `db` / `migrate` | `db.Config` / `conf.MigrateConfig`（内嵌 `db.Config`，另有 `app_role` / `platform_role`） | `device_app` / `device_migrator`、`device_app`、`device_platform`；业务池 `max_conns` 24（P1 为 16，随 `device-status` 的并发调整，第 12 节），`db.statement_timeout` 5s | 运行时经 PgBouncer 连主库；迁移直连；平台池只供任务清理的只读列出（第 8.3 节）；配置校验强制业务池 ≥ 消费者并发合计 + 5（第 12 节） |
| `db_platform` | `db.Config` | `device_platform`；`max_conns` 2，`allow_platform=true` | 平台池（第 8.3 节）：独立账号（口令为 `IOT_PG_PLATFORM_PASSWORD`，登记开发密钥指纹），只供任务清理的只读列出。查询池、内部池与 DEK 池由 `db` 派生（同一账号、`min_conns` 置 0），没有各自的连接串 |
| `internal_db.max_conns` | int | 8 | 内部点查询（计数、认证上下文、设备身份）的独立连接池，账号与业务池相同；与北向查询、消费者隔离（第 12 节） |
| `query_db.max_conns` | int | 8 | 范围查询（DSL 列表与计数、`ResolveDeviceTargets`）的独立连接池，账号与业务池相同；池满时按到达顺序等待，等待受请求截止时间约束（D16、第 12 节） |
| `query.statement_timeout` | duration | 3s | 查询池上的语句超时（低于北向 5s 截止时间）。由查询池的 Transactor（`wireCtx.queryTx`）在每个事务开始时以 `set_config('statement_timeout', …, true)`（SET LOCAL 语义）设置，不经连接启动参数：查询池与业务池同一账号，L-24 的 `ALTER ROLE` 方案不能区分两者，而启动参数经 PgBouncer 事务池时依赖 `track_extra_parameters` 的登记；查询池的连接参数与业务池相同 |
| `query.concurrency_per_tenant` | int | 2 | 每副本每租户同时执行（含等待连接）的范围查询数，北向列表与设备集合解析分别计数，超出时等待至多 200 ms，之后返回 `RATE_LIMITED`；1～8，不超过 `query_db.max_conns` |
| `nats` / `outbox` / `leader` | `mq.Config` / `outbox.RelayConfig` / `leader.Config` | pkg 默认，`nats.user=device`；`nats.partitions` 与 connector 一致（MQ-12）；`outbox.batch_size` 500；`outbox.priority_subjects` 为 `[dom.device.device.access_revoked]` | relay 每批 500 条，吊销类记录优先发布（第 10 节「总量」） |
| `kms` / `envelope` | `crypto.KMSConfig` / `crypto.EnvelopeConfig` | `local` / pkg 默认 | `deviceSecret` 信封加密 |
| `oss` | `oss.Config`（`pkg/oss`） | `endpoint`（内部）、`public_endpoint`（预签名用）、`region`、`path_style=true`、`access_key`、`secret_key`（secret）、`checksum=when_required`（SeaweedFS 兼容，ADR-0013）、`request_timeout`（单次请求，默认 10s）、`max_attempts`（每个操作的最大尝试次数，默认 3），后两项即第 13 节的 S3 超时与重试 | bucket 固定 `iot-exports`；凭据为 device 独立的 S3 身份，只授予 `iot-exports` 的读、写、列举（不含打标签与其他 bucket；本地由 T8 在 `deploy/seaweedfs/start.sh` 新增 `iot-device` 身份，开发值 `IOT_S3_DEVICE_ACCESS_KEY` / `IOT_S3_DEVICE_SECRET_KEY` 由 T1 写入 `.env.example`，secret key 登记指纹（access key 是标识，不登记）） |
| `principal_token` | `authn.PrincipalTokenConfig` + `keys`（kid 小写 → `{public_key, principal_types, service}`） | 60s；受众 `iot-internal` | `configs/device.yaml` 登记 `apigwdev1`（USER / APP / SERVICE(apigw)），以及只允许 SERVICE 主体的 `productdev1`（product）、`pkidev1`（pki）、`datadev1`（data）、`connectordev1`（connector，T8 加入 `COMPOSE_KEY_IDS`，e2e 用它调用认证上下文）、`commanddev1`（command，P2）、`pushdev1`（push，P2） |
| `service_token.active` / `service_token.keys` | string / `map[string]{private_key}` | `devicedev1`（`make env` 随机生成，已在 `COMPOSE_KEY_IDS` 中） | 同一组密钥建两个令牌源：调用 iam 用 `iamclient.NewTokenSource`（受众 `iot-internal-iam`），调用 product 用 `authn.NewServiceTokenSource`（受众 `iot-internal`） |
| `iam` / `product` | `grpcx.ClientConfig` | `dns:///iam:9000`、`dns:///product:9000`；超时 1s | 内部接口客户端；出站前清除上游主体令牌 |
| `product_cache` | `ttl`、`negative_ttl`、`refresh_rate` | pkg 默认（TTL 5 分钟、负缓存 30 秒、重连复核限速 50 次/秒） | 由 `conf.Config.ProductCacheOptions` 转为 `productclient.Options`，其余选项取 `productclient.DefaultOptions` |
| `internal.callers` | `map[string][]string` | `product: [device:productDevice:count]`；`connector: [device:deviceAuthContext:resolve, device:deviceTarget:resolve]`；`command: [device:deviceTarget:resolve]`；`data: [device:deviceTarget:resolve]`；`push: [device:deviceTarget:resolve]`；`pki: [device:deviceIdentity:resolve]`（ota 等其他调用方在接入时追加） | 只能出现内部权限码；`deviceAuthContext:resolve` 只能出现在 `connector` 下、`deviceIdentity:resolve` 只能出现在 `pki` 下（配置校验强制） |
| `pagination.key` / `pagination.previous_key` | string | — | `secret:"min=32"` |
| `quota.devices_per_tenant` | int | 100000 | 1～10000000；只计未删除的设备 |
| `quota.device_groups_per_tenant` | int | 1000 | 1～100000 |
| `quota.devices_per_static_group` | int | 100000 | 1～1000000 |
| `quota.active_tasks_per_tenant` | int | 5 | 1～100；排队与运行中的导入导出任务合计 |
| `quota.import_uploads_per_tenant_per_day` | int | 50 | 1～10000；每个 UTC 日签发的导入上传地址数 |
| `quota.export_tasks_per_tenant_per_day` | int | 20 | 1～10000；每个 UTC 日创建的导出任务数（与 `export.max_rows` 一起决定单租户导出文件的存储上界，第 8.5 节） |
| `import.max_rows` / `import.max_bytes` | int | 10000 / 5 MiB | 1～100000 / 64 KiB～64 MiB |
| `export.max_rows` | int | 100000 | 1～1000000；导出按约 8 MiB 一个分片分步执行，单步耗时与总行数无关（第 6.9 节） |
| `task.retention` / `task.stuck_after` | duration | 30 天 / 1 小时 | 任务清理（第 8.3 节） |
| `task.url_ttl` | duration | 15 分钟 | 预签名 URL 有效期（1 分钟～1 小时） |
| `ratelimit.batch` | `ratelimit.Limit` | 每秒 5 次、突发 10 | 每副本每租户；批量创建、批量查看密钥、分组成员增删、生成上传地址、创建导入与导出任务 |
| `ratelimit.secret_devices` | `ratelimit.Limit` | 每秒 20 台、突发 2000 | 每副本每租户，按设备数扣减；单台与批量的查看、重置密钥。`burst` 须 ≥ 500（`BatchRevealDeviceSecrets` 的 `names` 上限），否则超过 `burst` 台的批量查看必然被拒（`pkg/ratelimit` 对超过突发量的扣减返回 `INVALID_ARGUMENT`），配置校验在启动时拒绝 |
| `ratelimit.debug` | `ratelimit.Limit` | 每秒 2 次、突发 10 | 每副本每租户；在线调试注入（P2，第 6.13 节） |
| `broadcast.max_version_jump` | int | 1000 | iam 权限广播单次版本跳变上限 |

生产检查：`conf.CheckSecrets` 覆盖全部 secret 字段；`deploy/compose/.env.example` 中 device 用到的固定开发值（PG app、platform 与 migrator 口令、NATS 口令 `IOT_NATS_DEVICE_PASSWORD`、本地 KEK `IOT_DEVICE_KEK`、分页密钥、S3 开发凭据的 secret key `IOT_S3_DEVICE_SECRET_KEY`；access key 是标识、不带 `secret` 标签，不登记）的 SHA-256 指纹登记到 `DevSecretFingerprints`，经 `SecretPolicy.DenySHA256` 在生产环境拒绝；`conf_test` 与 `.env.example` 双向比对，前缀检查同时覆盖 `IOT_DEVICE_`、`IOT_NATS_DEVICE_` 与 `IOT_S3_DEVICE_`（product 只覆盖服务前缀，NATS 口令靠显式清单兜住），这些前缀下的变量要么登记了指纹，要么属于显式列出的非密钥变量（端口与 S3 access key）。本地示例 `configs/device.yaml`（不含口令）与 `.env.example` 的 device 段（端口 `IOT_DEVICE_GRPC_PORT=19004`、`IOT_DEVICE_ADMIN_PORT=19094`）由 T1 交付。

## 12. 容量评估

DOMAIN、AUDIT、TASKS、DLQ、EVENTS 各分区 的 MaxBytes、流量假设和维护窗口见[共享的 JetStream 容量评估](jetstream.md#1-单副本容量评估)。

| 维度 | 估算值 | 依据 / 假设 | 压测实测 |
|---|---|---|---|
| 设备 | P2 基线 100 万（1000 租户 × 平均 1000；单租户默认上限 10 万，可配到 1000 万） | 设计基线；P2 本机 10 万连接 | P5 |
| 设备表 | 每行约 600 字节（含 10 个标签）+ 6 个索引，100 万行约 1.5 GB | 标签 jsonb 平均 200 字节 | — |
| 北向 QPS | < 200/s，写 < 20/s（批量与导入除外） | 控制台与开放接口的管理操作 | — |
| 状态事件 | 稳态：10 万在线设备 × 每天 10 次上下线 ≈ 12 条/秒；尖峰：connector 节点滚动或网络故障时 10 万设备在 60 秒内重连，约 1700 条/秒（ONLINE）加同量的旧会话 OFFLINE，合计约 3400 条/秒 | 协议 §11；每批（每租户）一个事务：设备行 `FOR KEY SHARE`（写一次锁标记与 WAL）、一次条件 UPSERT（不是 HOT，写堆表与三个索引）与一次提交。尖峰时每批约 20 条，数据库与 device 合计 0.4～0.7 核（下文「状态落库」） | 单机 PostgreSQL 的分步实测见下文；端到端由 P2 压测确认（D-N-16） |
| 认证上下文 | 稳态约为在线设备数 / TTL（在线会话按 5 分钟 TTL 主动复核，10 万连接约 333/s），另加缓存未命中与广播触发的回源；冷启动：一个 connector 节点重启后其设备在 60 秒内全部回源，单节点 5 万设备约 830/s；上限由 connector 限定：每节点建连回源 1000/s 加主动复核 500/s，4 个节点合计 6000/s（第 6.7 节） | 每次一次产品缓存查询、一次唯一索引查询与一次 AES-GCM 解密（DEK 缓存），约 1 ms，内部池 8 个连接每副本约 8000/s，不受状态尖峰与北向查询影响 | P2 压测 |
| 设备集合解析 | 每页 1000 个 ID 约 20 ms，键集范围扫描使每页代价与页号无关；100 万设备的全量遍历约 20 秒 | `(created_at, id)` 键集（第 6.11 节） | P4（Jobs） |
| 导入 | 1 万行：解析约 1 秒；20 步 × 每步约 1.5 秒（500 次加密 + 多行 INSERT + 1000 条 outbox）≈ 30 秒（全局 2 个在途步骤时多个任务排队）；outbox 产出约 1300 条/秒 | 全部副本合计 2 个在途步骤 | T5 计时与 relay 吞吐记入改动记录 |
| 导出 | 10 万行约 20 MB：3 个分片步骤 + 首尾两步，合计约 20～40 秒；单步 ≤ 约 15 秒 | 键集每页 1000，约 8 MiB 一个分片 | T5 |
| 列表计数 | `total_size` 最多数到 100000：不带过滤最坏约 100 ms（仅索引扫描）；带 `state=STATE_ONLINE` 约 0.5～1 秒（半连接，约 10 万次主键探测）；带无索引条件时受 3s 语句超时约束（第 8.6 节） | 时间索引；连接状态索引 | T2 EXPLAIN |
| PG 连接 | 每副本：业务池 24（消费者与北向的点查询、写操作共用，分组的读取与列表（每租户 ≤ 1000 行，租户内的小查询）与在线调试注入也在其中：`device-status` 16、`device-dom-product` 1、任务步骤各 1（导出的计数与分页读取在其中），消费者合计至多 19，其余至少 5 个留给北向的点查询与写操作；范围查询不进业务池，慢查询再多，建设备、启停、重置也不排队等连接）+ 查询池 8（DSL 列表与计数、设备集合解析）+ 内部池 8 + DEK 池 4 + 平台池 2；每副本合计 46，2 副本 92，加 migrator 2 ≈ 94，经 PgBouncer；DEK 池 `min_conns` 0（不继承业务池） | PG-68；0049 的教训 | P2 压测 |
| 查询池 | 正常负载（Little 定律，并发 = 到达率 × 耗时）：北向 < 200/s 中列表约 50/s，每次列表加截断计数平均约 0.2 秒（不带过滤约 0.1 秒，带 `state` 条件 0.5～1 秒），合计约 10 个并发，2 副本各约 5 个；设备集合解析每页约 20 ms，P4 的 Job 与 data-api 合计 < 50 页/秒，约 1 个并发；P2 另有 command 的单设备授权（稳态 < 100 次/秒，单个 `device_ids` 的主键查找约 2 ms，command 侧 10 s 短时缓存）与 push 的订阅可见性刷新（按 5 分钟摊平约 33 次/秒，部门树变化时按范围快照合并、每副本每租户并发 ≤ 1），合计约 1 个并发（[P2 数据面共享契约](data-plane.md) §13.3）。每副本约 6 个并发，查询池 8 个连接有约 1.3 倍余量。异常负载：单个租户至多占 2 个连接（北向）加 2 个（设备集合解析），占满一个副本的查询池需要 4 个租户、或 2 个租户同时占满两类名额，并持续发出 3 秒的慢查询；即使占满，其他请求也只是按到达顺序等待，至多等到某条查询结束（≤ 3 秒），不会被拒，按租户的名额又使同一租户的后续请求排在已等待的请求之后；排队超过请求截止时间时返回 `TIMEOUT` | 第 8.6 节的耗时；FIFO 等待 | T2 EXPLAIN；P5 压测 |
| 软删除的设备行 | 每次删除留下一行（不含密文，约 400 字节，部分索引不含它），P1～P3 的上界等于累计删除数：100 万次删除约 0.4 GB | P4 在清理完成 30 天后物理删除（D-N-5）；监控 `iot_device_devices_deleted_total` 的速率与 PG 表大小，P4 起另看 `iot_device_purge_pending` | — |
| 导入上传对象 | 单租户 7 天内至多 50 次/天 × 5 MiB × 7 ≈ 1.75 GiB（未引用的上传对象）；已解析的源文件立即删除 | 每日上传配额与限流（D16） | — |
| 导出文件 | 单租户 7 天内至多 20 个/天 × 约 20 MB × 7 ≈ 2.8 GiB（默认 `export.max_rows` 10 万行）；每次导出另有一次截断计数与分页扫描，受每日配额与导出 durable 的并发（每副本 1）约束 | 每日导出配额与限流（D16、第 8.5 节） | — |
| 密钥操作 | 每副本每租户 20 台/秒、突发 2000：导入 1 万台后批量查看约 3 分钟完成；读出或重置 10 万台设备至少约 40 分钟，远长于 10 分钟的告警窗口 | `ratelimit.secret_devices` | — |
| 在线调试注入 | 人工操作，整体低于 10 次/秒；单租户上限 4 次/秒（2 副本）、每条 ≤ 64 KiB。每次一次主键读、一次审计事务与一次同步发布，不影响其他容量 | `ratelimit.debug` | — |
| 任务状态推送 | 合计每秒数条 core 消息，每条约 200 字节 | 第 6.14 节 | — |
| 实例 | 2 副本 × 1 核 / 512 MiB；状态尖峰与认证冷启动时 CPU 主要在 PG | 导入单步峰值内存约 10 MB（500 行 + 密文） | P5 |

**状态落库**（`device-status` 的参数依据，第 6.6 节）

2026-12-24 在本机单个 PostgreSQL 17 容器上以 pgbench 重放同一组语句：应用账号与 `FORCE ROW LEVEL SECURITY`，25 万台设备、其中 10 万台随机切换状态，同步提交；每次迭代另含一次脚本选取设备的查询。它测的是数据库能承受的速率，不含拉取、解码与 ack，端到端的结论以下面的判定为准。

| 写法 | 合计并发 | 吞吐 | 单条（批）延迟 |
|---|---|---|---|
| 逐条事务 | 8 | 约 1800 条/秒 | 4.4 ms |
| 逐条事务 | 16 | 约 3700 条/秒 | 4.3 ms |
| 逐条事务 | 32 | 约 7200～7400 条/秒 | 4.4 ms |
| 逐条事务，按 3400 条/秒匀速到达 | 16 | 3400 条/秒，排队平均 16 ms、最长 180 ms | 20.6 ms（含排队） |
| 逐条事务，按 3400 条/秒匀速到达 | 32 | 3400 条/秒，排队平均 0.4 ms、最长 31 ms | 4.8 ms（含排队） |
| 批量 UPSERT，每批 100 条、单租户 | 4 | 约 6.3 万条/秒 | 6.3 ms |

- 延迟主要是提交等待，几乎不随并发变化，因此逐条方式的吞吐与并发成正比；限制尖峰的不是吞吐，而是下表的 CPU 开销。生产的同步复制会延长提交，批量写入的吞吐仍远高于尖峰。
- 每条状态变化约 570 字节 WAL，尖峰约 2 MB/秒。约 350 万次更新后，表由 36 MB 增至 87 MB、索引由 44 MB 增至 72 MB，之后由 autovacuum 复用，第 8.2 节的表级参数足够。

2026-12-26 以 device 的仓储与用例实测每条状态事件的 CPU 开销（同类数据库容器，1 万台设备各上线、离线一次，合计并发 16；两轮，测试时本机另有其他负载，取值为两轮的范围）：

| 每批条数 | 吞吐 | PostgreSQL 每条 | device 每条 | 3400 条/秒合计 |
|---:|---|---|---|---|
| 1 | 1600～2100 条/秒 | 0.68～1.80 ms | 0.76～0.81 ms | 4.9～8.9 核 |
| 5 | 8100～9900 条/秒 | 0.20～0.38 ms | 0.16 ms | 1.2～1.9 核 |
| 20 | 2.4 万～3.3 万条/秒 | 0.07～0.15 ms | 0.05～0.06 ms | 0.4～0.7 核 |
| 100 | 7.5 万～10.9 万条/秒 | 0.03～0.06 ms | 0.02 ms | 0.2～0.3 核 |

**D-N-16 的结论**：`device-status` 改为批量写入（0210），凑批时长取 100 ms。逐条处理时，尖峰的状态写入约占 5 个核以上，device 的 2 个副本（各限 1 核）仅此一项就接近或超出限额，而同一时刻还要承担约 1700 次/秒的认证上下文查询。验收以 device-sdk 设计的压测场景 `p2-reconnect-storm` 为准（10 万台设备 60 秒内陆续断开、各自 8 秒后重连，约 20 万条状态事件；device 2 个副本）：

| 判定项 | 通过条件 |
|---|---|
| 积压 | 最后一台设备重连后 60 秒内 `device-status` 各分区的积压清空（全程平均须达到约 1600 条/秒） |
| 积压增长 | 注入期间各分区的积压不持续增长 |
| 业务池 | 注入期间按 `iot_db_pool_*` 增量计算的平均等待（等待耗时 ÷ 借出次数）低于 20 ms，期间北向的建设备与启停都成功 |
| 数据 | 结束后 simulator 核对在线数一致，DLQ 为空 |

同时记录单批耗时 P99、PG 的提交延迟与 WAL 速率、`device_connectivity` 表与索引的大小、连接数。不满足时先看瓶颈：提交延迟高于 8 ms 时检查存储与同步复制，业务池等待时提高并发与连接数。

2026-12-26 的正式结果为通过（[0184](../0184-p2-acceptance.md) 步骤 6，全部服务与压测端同在一台 Ryzen 7 5700X）：

| 项 | 结果 |
|---|---|
| 注入 | 状态事件 3205 条/秒，定时器投递 1675 条/秒 |
| 积压 | 最后一台设备重连后 262 ms 清空 |
| 业务池 | 注入期间借出约 1.28 万次，没有等待；期间三次建设备、停用、启用与删除都成功，每组 0.36～0.57 秒 |
| 数据 | 10 万台设备的在线状态与连接逐台一致，DLQ 为空 |
| 单批耗时 P99 | 474 ms（含等待 CPU，注入期间整机 16 个线程用满） |
| WAL、表与索引 | 整个实例 9.8 MB/秒；`device_connectivity` 表 37 MiB、索引 61 MiB，注入前后没有变化；连接数 58 |

提交延迟没有可用的测量值：`pg_stat_statements` 中的 `COMMIT` 不包含等待 WAL 落盘的时间。

**瓶颈与扩展**：首个瓶颈是 PG 的写入（状态尖峰、导入）与认证冷启动的读；device 无状态，可水平扩展副本（扩副本前按上表重算 PgBouncer 的连接预算）；状态写入已按批合并，按积压自动扩缩随 P5 的 KEDA 部署提供。设备数上 1000 万级时需要评估设备表按租户哈希分区（P5 压测项，D-N-18）。

## 13. 可靠性

**失败模式与降级**

| 故障场景 | 影响 | 检测 | 处置与降级 |
|---|---|---|---|
| PostgreSQL 不可用 | 管理接口、内部接口失败；消费者按退避重投 | `/readyz`、`iot_db_pool_*`、gRPC 5xx、`IotDeviceDlqMessages` | 返回 `UNAVAILABLE`；connector 使用已缓存的认证上下文继续认证已知设备（ADR-0035）；消费者在第 10 节的可容忍时长内恢复则无影响（状态事件约 30～60 分钟、任务步骤约 2～4 分钟），超过后消息转入 DLQ 并从 EVENTS 删除，按第 10 节的 DLQ 处置（状态事件由 data-api 重放或由下一次状态变化纠正；任务 FAILED，用户重新提交） |
| NATS 不可用 | outbox 积压：下游缓存失效、踢线与任务推进延迟 | `IotDeviceOutboxLagHigh` | 业务写入不受影响；恢复后补发；任务步骤随 outbox 恢复继续；connector 缓存 TTL 兜底 |
| product 不可用 | 新设备的产品校验（缓存未命中时）失败；`device-dom-product` 核实失败 | `iot_productclient_*` | 建设备返回 `UNAVAILABLE`；删除事件按退避重投，约 10～18 分钟内恢复则无影响，超过后进入 DLQ，由 data-api 重放；认证上下文对已缓存的产品不受影响 |
| 慢查询（一个或多个租户持续发出带无索引条件的 DSL 列表、计数或设备集合解析） | 查询池排队，其他租户的列表与设备集合解析变慢 | `iot_db_pool_*{pool="query"}` 的等待时长、`iot_device_query_rejections_total`、`iot_device_query_timeouts_total` | 范围查询只用查询池（D16），业务池（消费者、北向点查询与写操作）与内部池不受影响；每租户每副本至多 2 个（北向与设备集合解析分别计数），本租户超出时等待至多 200 ms，之后返回 `RATE_LIMITED`；查询池满时按到达顺序等待、不拒绝，3s 语句超时使每个连接至多被占 3 秒；导出的读取走导出 durable 的连接预算，不受影响。集成用例：两个租户持续发出慢查询时，第三个租户的列表与计数（T2）、`ResolveDeviceTargets`（T6）与导出（T5）都成功，建设备与启停（T2）、状态事件处理（T3）不超时 |
| iam 不可用 | 鉴权加载角色、部门展开失败 | `iot_authz_*` | authz 与展开缓存（5 分钟）吸收短时故障；超时 fail closed（`UNAVAILABLE`）；内部接口不依赖 iam（设备集合解析与设备身份在 `DEPARTMENT_AND_BELOW` 范围快照下除外：缓存未命中时经 iam 展开部门，iam 不可用返回 `UNAVAILABLE`，不当作设备不存在） |
| KMS 不可用 | 建设备、重置、查看与认证上下文（DEK 未缓存时）失败 | Envelope 错误率 | DEK 缓存 5 分钟；超时 `UNAVAILABLE` |
| S3 不可用 | 生成上传 URL 不受影响；任务创建（HEAD）与执行失败 | `iot_oss_requests_total{result="error"}` | 创建返回 `UNAVAILABLE`；执行步骤按第 10 节重投（MaxDeliver 8，约 2～4 分钟内恢复则无影响），耗尽后任务 FAILED（`error` 为 S3 的 `UNAVAILABLE`）并告警，可重新提交 |
| 伪造的 `product.deleted` | 若无核实将永久封住在用产品 | `iot_device_product_deletions_total{result="unverified"}` | 核实后进 DLQ 并告警（第 6.5 节） |
| 删除前计数被绕过（版本错配） | 存量设备挂在已删除产品下 | `IotDeviceRetainedUnderDeletedProduct` | 只告警不删除；runbook 处置 |
| epoch 回退（connector 的 Valkey 丢失 epoch），或已存的 epoch 异常偏大（伪造的状态事件） | 新会话的状态事件被当作旧事件丢弃，设备一直显示为旧状态 | `iot_device_status_events_total{state="online",result="stale"}` 增长（`IotDeviceStatusStaleSpike`） | connector 按 ADR-0020 落地约定 4 生成带时间下限的 epoch（D-N-1 验收），剩余风险为主从时钟偏差内的快速重连，设备下一次重连即恢复；已存 epoch 异常偏大时按 runbook 逐台处理：删除该设备的连接状态行，再用 connector 的踢线接口使它重连，新会话的 ONLINE 重新写入（P2 起） |
| EVENTS 或 processor 停顿 | 状态不更新，设备保持停顿前的状态 | `IotDeviceStatusConsumerLagHigh`、processor 与流的告警 | 恢复后按 epoch 合并补齐；EVENTS 保留 24 小时 |
| 调试注入时 NATS 不可用或 UPLINK 写满 | 注入失败，真实数据不受影响 | `iot_mq_publish_errors_total`、gRPC 错误码 | 返回 `TIMEOUT` 或 `UNAVAILABLE` 并记失败审计；不排队、不自动重试 |
| 任务状态推送失败 | 订阅方收不到进度 | `pkg/lro` 的推送计数 | 任务照常执行；客户端读取 `Get*Task` |
| 缺少 `iot.up.*.sim` 或 `rt.*.task` 的发布授权 | 服务照常就绪；注入一律返回 `TIMEOUT` 而从未写入，任务状态推送丢失 | `iot_mq_connection_events_total{event="error"}` 与日志「NATS 异步错误」中的 `Permissions Violation`；`pkg/lro` 的推送失败计数不增加，core 发布不返回这一错误 | 补齐 NATS 授权；发布新版本前按第 18 节验证 |
| 实例被杀 / 滚动升级 | 在途请求与任务步骤 | — | `pkg/app` 摘流 → 等在途 → drain；未 ack 的步骤消息重投，步骤号保证不重复执行；outbox 与清理 leader 由其他副本接管 |

**超时与重试**

| 调用 | 超时 | 重试 | 幂等保障 |
|---|---|---|---|
| 北向请求（经 apigw） | 5s | 不重试 | `Idempotency-Key`（返回明文的方法不回放）、etag；`request_id` 不去重 |
| 内部接口 | 1s（设备集合 5s，含查询池排队） | 调用方仅对 `UNAVAILABLE` 重试 | 只读 |
| device → iam / product | 1s | grpcx 默认 | 只读 |
| device → S3 | 单次请求 10s（含分片上传的每片）；步骤内的 S3 调用总时长受步骤 ctx 截止时间约束：读取源文件或分页读取 ≤ 15s、上传 ≤ 25s，合计小于 `HandlerTimeout` 45s | SDK 重试最多 3 次，重试不越过步骤截止时间；超时按 S3 的 `UNAVAILABLE` 返回，不以处理超时结束（T5 用例：S3 慢响应时任务的失败原因可辨识） | 对象键确定，重写覆盖 |
| KMS | 5s | Transit 客户端重试 | 只读 |
| 在线调试注入：读取、校验与审计 / 发布 / 失败审计（P2） | 请求截止前 3.5s 为止，到时返回 `UNAVAILABLE`、不注入 / 2s / 1s；后两项不随请求取消（第 6.13 节） | 不重试 | 每次注入的 mid 不同；重复注入只多一条模拟报文 |
| 任务状态推送（P2） | core 发布，不等待应答 | 不重试 | 订阅方按状态与进度合并 |

**提交点**：变更类操作在业务 + outbox + 审计同一事务提交后返回；批量创建是单事务；查看密钥先在事务外解密，审计事务提交后才返回明文；导入的每一步是单事务（检查点与下一步消息同事务）；在线调试注入在 UPLINK 返回 PubAck 后返回 mid，此时报文已持久化、尚未处理。

**一致性**：connector 缓存与踢线经 outbox 最终一致（目标 P99 < 5 秒，含批量创建与导入高峰：relay 优先发布 `access_revoked`，第 10 节「总量」；T2、T5 分别实测批量创建打满限流与导入 1 万行期间禁用设备的 `access_revoked` 发布延迟并记入改动记录；吊销类记录积压由 `IotDeviceRevocationPublishLag` 告警）；踢线在 connector 侧另有不依赖 `connector-dom-device` 的兜底（第 6.7 节，ADR-0035 约定 4）；设备状态与连接事件最终一致（取决于 processor 的产出延迟）；设备注册、凭证与配额在 device 内强一致。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 认证 | 只接受内部主体令牌（受众 `iot-internal`）：apigw 的 kid 可签 USER / APP / SERVICE(apigw)，各下游服务的 kid 只能签 `sub` 等于登记服务名的 SERVICE（ADR-0027） |
| 授权 | 每个 RPC 显式声明主体类型；USER / APP 经 `pkg/authz`（`WithStrictServiceScopes`）；SERVICE 只能调用内部方法并按调用方白名单逐方法放行（N-13）；查看密钥只允许 USER，且拒绝平台管理员代租户操作的主体；导入导出任务另校验设备权限码；修改动态分组条件与删除分组只允许 `ALL` 范围（D13、D18） |
| 多租户 | 租户只来自主体（内部接口来自请求参数或 product 路由）；全部表 RLS + 显式 `tenant_id` 条件；没有平台级表；跨租户只有任务清理一项平台任务，且平台账号只做只读列出（PG-28，第 8.3 节） |
| BOLA 与数据范围 | 设备按 ID 访问时校验租户（RLS）与数据范围（`ScopeFilter.Allows`），不可见统一 `DEVICE_NOT_FOUND`；写操作、计算类操作（批量查看、分组成员增删、导出、设备集合）同样过滤；DSL 不能放宽数据范围；分组成员与导出只含可见设备；`ListDeviceGroups` 的 `device` 过滤对不可见设备返回空；导入导出任务按创建者隔离（范围不是 `ALL` 的调用方只能访问自己创建的任务，第 6.10 节），任务按创建者的范围快照执行 |
| 敏感字段 | `deviceSecret` 信封加密（D3）；proto 标注 `SENSITIVITY_SECRET`，审计与日志脱敏；不进入领域事件；只经认证上下文交给 connector（ADR-0035）；导入不在对象存储中留下明文 |
| 输入 | DSL 有长度、比较数、深度与取值上限并经 fuzz（SEC-60、SEC-66）；导入文件有大小、行数、行长上限，预签名 PUT 签入长度（SEC-62）；CSV 输出转义公式注入（SEC-65）；`update_mask` 白名单（SEC-54） |
| 出站请求 | 只有平台内部的 iam、product、KMS、S3，地址来自配置；没有租户可控的出站地址（不需要 `pkg/egress`）；S3 凭据是 device 独立的身份，只能访问 `iot-exports`，对象键前缀由服务端拼接（第 11 节；iam、data 复用 `iot-exports` 时各自使用独立身份） |
| 在线调试注入（P2） | Topic 白名单加身份核对，自定义 Topic 按产品的 Topic 类；只有 `iot.up.*.sim` 的发布权，processor 按 subject 强制模拟语义；按租户限流；报文不写日志、不进审计；脚本执行与真实上行共用熔断（第 6.13 节、已知缺口） |
| 审计 | 全部变更同事务审计（D17）；查看密钥逐台审计；在线调试注入先审计后发布；平台人员代租户操作由 iam 另存平台副本（ADR-0028）；代租户读操作由 apigw 审计（ADR-0032） |
| 个人信息 | 设备位置是安装位置，不是人员轨迹；若租户把设备与个人关联，轨迹由 asset（P7）按 SEC-122 处理；导出文件含位置，下载地址只经 `GenerateDeviceExportTaskDownloadUrl` 签发（每次写审计、15 分钟有效），谁下载过可追溯 |

**STRIDE 威胁分析**

| 类别 | 威胁场景 | 对策 |
|---|---|---|
| S 伪装 | 被攻破的服务冒充 connector 读取任意设备的明文密钥；删除后重建同名设备时旧设备的凭据冒充新设备；被禁用或重置的设备在漏收广播的 connector 副本上用旧上下文重新上线 | 认证上下文只给 connector（配置校验强制）、kid 与服务名绑定、按调用方计数并告警；新设备重新生成密钥，令牌、缓存与吊销水位按 `deviceId` 区分新旧设备，证书指纹由 pki 绑定 `deviceId`（D2、第 6.12 节）；吊销水位使新会话不能基于旧上下文建立（ADR-0035 约定 4） |
| T 篡改 | 被攻破的 data-api 借 DLQ 重放权伪造 `product.deleted`（含很早的 `ce-time`）或 `device.deleted`；伪造 `dom.device.*` 让 connector 缓存反复失效或误踢；借在线调试注入伪造真实数据、指令应答或上下线；共用口令的服务伪造状态事件（`iot.evt.*.status.*`：永久写入激活时间、以超大 epoch 使真实事件被判为过期）、任务步骤或 device 的审计；设备改写用户标签把自己加入 Job | 写墓碑前向 product 核实产品 ID 与载荷的 `product_key` 都不再属于存活的产品（伪造事件不能给在用产品加墓碑，也不能抢占在用产品的 `product_key`），产品删除时间限定在处理时间前 24 小时内（第 6.5 节）；`device.deleted` 只作通知，P4 的跨服务清理由 `purge_requested` 触发，参与方动手前向 device 核实（D-N-5）；`dom.device.>` 只授予 device 发布，data-api 重放拒绝 `device.changed`，`access_revoked` 由 connector 按 revision 判断、水位可由权威结果纠偏；调试注入只能发布到 `.sim`，模拟数据不写时序库与最新值，应答、连接事件一律被 processor 丢弃（第 6.13 节）；`SERVICE_PERMISSIONS` 拒绝 `audit.device.>`、`task.device.>`、device durable 的拉取与 ack、device 的 leader 租约键，`iot.evt.*.status.>` 只授予 processor 与重放的 data-api（D-N-21）；device-status 校验 subject、`ce-tenant` 与消息体的租户一致，`IotDeviceStatusStaleSpike` 告警；设备上报标签与用户标签分开（D10） |
| R 抵赖 | 否认查看或重置过密钥、否认删除设备、否认修改标签、否认下载导出文件 | 全部变更、查看与签发下载地址逐次审计（含操作者与请求来源），标签修改只记录变化的键使审计不被截断，保留 ≥ 180 天 |
| I 信息泄露 | `deviceSecret` 经日志、事件、API、导入结果泄露；经设备名枚举他租户设备；预签名 URL 泄露；低范围用户经任务、分组探测范围外的设备 | 明文只在专用响应与认证上下文中出现，apigw 不保存其响应体；认证失败不区分「设备不存在」与「签名错误」（协议 §2.10）；对外 API 只在本租户内查找；URL 15 分钟有效、不写日志、不在任务资源中；任务按创建者隔离，`device` 过滤对不可见设备返回空；分组的 `member_count` 是全组数量（接受，见已知缺口） |
| D 拒绝服务 | 复杂 DSL 拖垮 PG 或占满连接池；超大导入文件；反复申请上传地址或反复导出占满共享的 `iot-exports`；高频批量操作；高频或大报文的调试注入占用 UPLINK 与脚本池，或反复注入使脚本失控的报文打开该产品脚本的熔断；状态事件洪泛；批量写入推迟吊销事件 | DSL 上限、语句超时、按租户的查询并发，范围查询与内部点查询各用独立连接池（查询池满时按到达顺序排队，不因其他租户被拒）；导入大小与行数上限、每租户活动任务 ≤ 5；上传地址与导出任务按租户限流与每日配额，源文件解析后删除（第 8.5 节）；relay 优先发布吊销事件；批量操作与调试注入按租户限流，注入的报文 ≤ 64 KiB，脚本熔断的剩余风险见已知缺口；状态写入是按设备的单行 UPSERT，事件量由 connector 准入限速约束 |
| E 权限提升 | 应用凭据泄露后读出存量设备的密钥或循环重置接管设备群；平台管理员账号借旁路逐租户读出设备密钥；低数据范围的用户经 DSL、分组或任务看到范围外的设备，或改写被管理员 Job 引用的动态分组使其作用到范围外的设备；只有任务权限码的角色经导入建设备、经导出读设备清单；他租户主体经内部接口读取设备 | 查看密钥只允许 USER 且拒绝代租户主体；查看与重置按设备数受密钥操作限额约束，`IotDeviceSecretRevealBurst`、`IotDeviceSecretResetBurst` 告警；数据范围总是附加在 DSL 之外；修改动态分组条件与删除分组只允许 `ALL`；任务另校验设备权限码、按创建者隔离；内部接口只接受服务主体 |

**已知缺口**

- 认证上下文把明文 `deviceSecret` 交给 connector，被攻破的 connector 能读出它缓存过与能查询到的全部设备的密钥。这是协议 §2.4 / §2.9（connector 校验 HMAC、派生 PSK）决定的；ADR-0035 记录了「device 校验签名」的备选方案与否决理由。补偿：调用方白名单、按调用方与结果计数并告警，代替逐次审计（ADR-0035 约定 6）；缓存只在内存中，有容量上限，不进入日志与 core dump。剩余风险：慢速的批量读取不会触发突增告警，发现它依赖 connector 主机与集群的入侵检测。
- 用户令牌在业务服务之间的透传重放（iam Q4 / N-13 的剩余风险①）：被攻破的业务服务拿到租户管理员的令牌后，可以在 60 秒内以该用户身份调用 device 的查看密钥。补偿：密钥操作按设备数限额（60 秒内每副本至多约 3200 台）、查看逐台审计、`IotDeviceSecretRevealBurst`（warning，10 分钟窗口）送安全值班。device 调用 iam、product 时清除上游令牌、改用服务身份，不扩大这个缺口。
- data-api 为 DLQ 重放持有 `dom.>` 与 `iot.evt.>` 的发布权：可以伪造 `device.access_revoked`（含超大 `revision`）让 connector 踢线并抬高吊销水位，被踢设备在一次绕过缓存的回源后以权威结果纠偏水位并重新上线，同时产生水位回退告警（ADR-0035 约定 4），不会永久无法上线，也不能改变设备状态与凭证；可以伪造 `device.deleted`，它只作通知，不触发清理；P4 起也可以伪造 `purge_requested`，参与方以 device 的 `ResolvePurge` 返回为准（[清理与注销](p4-purge.md)第 5.1 节，D-N-5）；可以伪造状态事件，device-status 校验 subject、`ce-tenant` 与消息体的租户一致，epoch 合并使重放安全，超大 epoch 由 `IotDeviceStatusStaleSpike` 暴露。登记在 messaging-nats.md 第 13 节的剩余风险中。
- 设备名在产品内唯一而数据范围按部门划分：范围较小的用户可以经 `CreateDevice` / `BatchCreateDevices` 的 `DEVICE_NAME_DUPLICATED`（批量时 metadata 给出第一个冲突的名字）或导入的失败明细，逐个探测范围外的设备名是否存在。接受：唯一约束决定了无法消除，只暴露存在性、不暴露任何属性；探测受 `ratelimit.batch`、每日上传配额与每次创建的审计约束（审计记录操作者），异常的创建失败可在审计中追查。
- 设备集合与设备身份接口信任白名单调用方给出的范围快照：白名单内的服务（command、connector、data、push、ota、pki）被攻破时，可以传入 `DATA_SCOPE_ALL` 枚举任意租户的设备集合与设备身份（不含密钥）。补偿：调用方白名单、`iot_device_internal_calls_total` 按方法计数与 `IotDeviceInternalCallsBurst` 告警；command、ota、pki 在各自设计中保存并审计快照的来源用户。
- 静态分组的 `member_count` 是全组成员数，范围较小的用户能看到分组中有多少台设备（看不到是哪些）。接受：分组是租户内共享的定义，数量不足以定位设备；只对 `ALL` 返回真实值会让同一分组在不同用户处显示不同的数量，与成员上限的语义冲突。
- 吊销水位保证任何路径（MQTT、HTTP / CoAP 换取令牌、DTLS-PSK、LwM2M、子设备登录）的新会话都不能基于旧上下文建立；HTTP / CoAP 令牌绑定签发时的 `revision` 与代号并比较水位（ADR-0035 约定 4、5）。具体实现由 connector 设计（P2）与 connector-coap 设计（P6）给出（D-N-1、D-N-7 验收）。
- 模拟数据的隔离依赖每个 EVENTS 消费者检查 `simulated`：P2 的消费者都已在各自设计中跳过，新增消费者漏掉检查会把调试数据当作真实数据。补偿：D-N-28 要求 P3 起的规则引擎、告警等消费者以反例测试验收；实时推送的客户端按 `simulated` 标记展示，不写入最新值。
- 在线调试注入可以打开已发布脚本的熔断。script-runner 的熔断以（租户、产品、脚本版本）为键，不区分模拟与真实（script 设计 §7.1）。只对一台设备有 `device:device:debug` 权限的主体，反复注入使脚本失控的报文，就能使该产品（含其数据范围之外的设备）的脚本每次停用至少 30 秒，并可反复触发。期间真实的透传上行按 6801 丢弃，开启脚本的自定义 Topic 只保留原文，透传指令以 `COMMAND_SCRIPT_FAILED` 结束；`ALINK_JSON` 产品的物模型上报不经脚本，不受影响。接受：真实设备上报同样的报文也会触发，根本的处置是修正脚本。补偿：`ratelimit.debug`、记录操作者与 mid 的审计、`IotScriptCircuitOpen` 告警，以及注入前先调试运行脚本（第 6.13 节）。是否完全隔离见 Q20。

## 15. 监控告警

**指标**（注册到 `app.Metrics()`，标签有界，不含租户 / 设备 / 产品，OBS-11）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_device_devices_created_total` | Counter | `source`（`api`、`batch`、`import`） | 创建的设备数 |
| `iot_device_devices_deleted_total` | Counter | `cause`（`user`、`product_deleted`） | 删除的设备数（软删除行的增长，第 12 节） |
| `iot_device_secret_operations_total` | Counter | `op`（`reveal`、`reset`） | 按设备计 |
| `iot_device_status_events_total` | Counter | `result`（`applied`、`stale`、`ignored`、`invalid`）、`state`（`online`、`offline`、`sleeping`，`invalid` 时为 `unknown`，P2 增加） | 状态事件处理结果（`invalid` 含租户不一致与字段非法；重复事件计为 `stale`）；`state` 用来区分正常的过期 OFFLINE 与异常的过期 ONLINE（第 6.6 节） |
| `iot_device_product_deletions_total` | Counter | `result`（`cleaned`、`unverified`、`retry`） | `device-dom-product` 处理结果（`retry` 为核实或清理暂时失败、等待重投，含 product 与 PostgreSQL 不可用；格式非法的事件直接进 DLQ，不计入） |
| `iot_device_product_tombstone_retained_devices_total` | Counter | — | 墓碑产品下保留的存量设备数 |
| `iot_device_quota_rejections_total` | Counter | `quota` | 配额拒绝 |
| `iot_device_internal_calls_total` | Counter | `caller`（登记的服务名或 `unknown`）、`method`、`result`（`allowed`、`denied`） | 内部接口按调用方计数（与 iam、product 同构） |
| `iot_device_auth_context_lookups_total` | Counter | `result`（`found`、`not_found`） | 认证上下文查询 |
| `iot_device_tasks_total` | Counter | `kind`（`import`、`export`）、`result`（`succeeded`、`failed`、`canceled`） | 任务结果 |
| `iot_device_task_duration_seconds` | Histogram | `kind` | 任务从开始到结束的耗时 |
| `iot_device_task_file_bytes_total` | Counter | `kind`、`file`（`failures`、`result`、`devices`） | 写入 `iot-exports` 的结果文件字节数（导出量与存储增长） |
| `iot_device_query_timeouts_total` | Counter | `op`（`list`、`export`、`targets`） | 查询超时 |
| `iot_device_query_rejections_total` | Counter | `op`（`list`、`targets`） | 按租户的范围查询并发超出（`RATE_LIMITED`） |
| `iot_device_filter_rejections_total` | Counter | `rule` | DSL 被拒（按第 5.5.4 节的 rule） |
| pkg 提供 | — | — | `grpc_server_*`（`grpc_service` 为 `iot.device.v1.<Service>`）、`iot_db_*`、`iot_mq_*`（含 outbox、四类 durable）、`iot_authz_*`、`iot_iamclient_*`、`iot_productclient_*`（device 是第一个接入方，产品看板的「下游产品缓存」分组与 `IotProductClientRevisionRegression` 由此生效）、`iot_leader_*`、`iot_ratelimit_requests_total{limiter=~"device_batch|device_secret|device_debug"}`、`iot_lro_*`（P2 含任务状态推送的计数，T2-9）、`iot_oss_*`、`iot_mq_outbox_priority_lag_seconds`（P-D5，优先 subject 中最老的待发布记录的年龄） |

告警按「增长」判断的固定标签组合在启动时预置为 0（product 的 `preinit` 做法）；以上业务指标在 `docs/standards/observability.md` 第 2.3 节登记（T8）。由多个任务共用的业务指标（`iot_device_quota_rejections_total`、`iot_device_query_timeouts_total`、`iot_device_query_rejections_total`）由 T1 在 `internal/data/metrics.go` 中定义，并按上表预置全部标签组合，后续任务只调用、不修改；`iot_device_internal_calls_total` 由 T1 的调用方白名单鉴权器计数，同样定义在 `metrics.go`（拒绝序列按 `Series()` 预置）；`metrics.go` 另提供各任务定义指标所用的创建、注册与预置辅助（预置辅助按每个标签的取值预置笛卡尔积，`iot_device_tasks_total{kind,result}` 这类多标签计数器同样适用）；其余业务指标按子领域定义在各任务自己的 `internal/data/metrics_<domain>.go` 中（第 19 节；`iot_device_auth_context_lookups_total` 在 T6 的 `metrics_internal.go`）。`iot_device_devices_created_total`（含 `source=import`）、`iot_device_devices_deleted_total`（含 `cause=product_deleted`）、`iot_device_secret_operations_total` 与 `iot_device_filter_rejections_total` 在 T2 的 `metrics_device.go` 中定义并预置全部标签；`data.NewDeviceMetrics` 可重复调用（同一注册表中已注册的同名指标直接复用），T3、T5 由此按 `product_deleted`、`import` 计数同一个指标；导入的计数在任务进入终态后由 `AfterTerminal` 按结果的 `created_count` 一次计入（`pkg/lro` 的普通步骤没有提交后钩子，按步计数会在事务回滚或重投时重复），任务的三个指标同样在 `AfterTerminal` 中记录。

在线调试注入不新增业务指标：调用量、错误与耗时看 `grpc_server_*{grpc_method="DebugDevice"}`，限流看 `iot_ratelimit_requests_total{limiter="device_debug"}`，发布失败看 `iot_mq_publish_errors_total`，每次注入可在审计中追查；报文的处理结论计入 processor 与 data 的指标。它是人工操作，也不设专门的告警。

**日志与追踪**：gRPC unary 拦截器为 `/iot.device.` 前缀的调用建 span，名为 `device.<RPC>`，属性 `iot.tenant_id`、`iot.device_id`；预期内的失败不标 Error；消费者的 span 由 `pkg/mq` 建立（`process <durable>`）：`device-status` 每批一个，以 span link 关联各条消息（OBS-43），其余消费者每条消息一个；任务每步一个 span（`device.task.<kind>.step`）。`DebugDevice` 的 span 带 `iot.mid`，发布时注入 `traceparent`，processor 的处理与它在同一条追踪中。日志不记录 `deviceSecret`（`log.Secret`）、预签名 URL、导入文件内容、精确位置与调试注入的报文（LOG-50～53）；`device-status` 不逐条打 INFO（LOG-60）。

**看板**：`deploy/observability/grafana/dashboards/iot-device.json`（uid `iot-device`）：RED 与 SLO 燃烧率、内部接口按调用方的调用量与拒绝、状态事件按状态与结果的处理量与各分区消费积压、在线调试注入的调用量与限流（P2）、产品删除处理、任务结果与耗时、密钥操作、配额与限流、outbox、依赖（PG / NATS / iam / product / KMS / S3）、运行时与选主。

**告警规则**（`deploy/observability/prometheus/rules/device.rules.yaml`，runbook 在 `docs/ops/runbooks/device/`）

| 告警 | 条件 | 级别 | 处置 |
|---|---|---|---|
| `IotDeviceApiAvailabilityBudgetBurn` | 对外接口可用性 SLO 多窗口燃烧率 | critical / warning | 查 PG、实例、依赖 |
| `IotDeviceInternalAvailabilityBudgetBurn` | 内部接口可用性 SLO 燃烧率 | critical / warning | 同上；认证上下文失败会影响 P2 的设备上线 |
| `IotDeviceInternalLatencyBudgetBurn` | 内部接口延迟 SLO 燃烧率 | critical / warning | 查慢查询、认证冷启动尖峰 |
| `IotDeviceInternalCallsDenied` | `increase(iot_device_internal_calls_total{result="denied"}[10m]) > 0` | warning | 新服务漏配白名单或服务被攻破 |
| `IotDeviceAuthContextBurst` | 10 分钟内 `iot_device_auth_context_lookups_total` 超过基线 10 倍且 > 10000 | info（送安全值班） | 区分 connector 冷启动、首次接入（P2 上线与压测开始时基线为 0，必然触发一次）与异常批量读取 |
| `IotDeviceInternalCallsBurst` | 10 分钟内 `iot_device_internal_calls_total{method=~".*/(ResolveDeviceTargets\|ResolveDeviceIdentity)",result="allowed"}` 超过基线 10 倍且 > 5000 | info（送安全值班） | 区分 Job 高峰、push 在部门树变化后的集中刷新、新调用方首次接入与白名单服务被攻破后的枚举（按 `caller` 查看） |
| `IotDeviceSecretRevealBurst` | 10 分钟内 `reveal` > 2000 | warning（送安全值班） | 复核审计中的操作者（导入后批量查看属正常） |
| `IotDeviceSecretResetBurst` | 10 分钟内 `reset` > 500 | warning（送安全值班） | 复核操作者；应用凭据泄露时攻击者可能循环重置以接管设备 |
| `IotDeviceStatusInvalid` | `increase(iot_device_status_events_total{result="invalid"}[10m]) > 0` | warning | 状态事件的租户不一致或格式错误：排查 NATS 授权与伪造的状态事件 |
| `IotDeviceProductDeleteUnverified` | `increase(iot_device_product_deletions_total{result="unverified"}[10m]) > 0` | warning | 排查伪造的 `product.deleted`（NATS 授权、data-api 重放） |
| `IotDeviceRetainedUnderDeletedProduct` | `increase(iot_device_product_tombstone_retained_devices_total[1h]) > 0` | warning | 按 runbook 核对后删除保留设备 |
| `IotDeviceStatusConsumerLagHigh` | `device-status` 积压 > 10000 持续 5 分钟 | warning | 查 PG 的提交延迟、业务池等待与副本数（第 12 节）；`iot_mq_consumer_ack_pending_messages` 达到 1500 而 PG 异常时，积压随 PG 恢复自动消化 |
| `IotDeviceStatusStaleSpike` | 10 分钟内 `state="online"` 的 `stale` > 100，且占全部 `state="online"` 事件的 10% 以上 | warning | 新会话的 epoch 没有大于已存值：核对 connector 的 epoch 生成与 Valkey 是否丢失数据（第 13 节）。DLQ 重放与 PostgreSQL 恢复后的积压重投也会触发，runbook 说明如何排除 |
| `IotDeviceConsumerEnsureFailing` | `increase(iot_mq_consumer_ensure_errors_total{consumer=~"device-.*"}[2m]) > 0` 持续 5 分钟 | critical | 查 NATS 授权与 stream（0045 的先例） |
| `IotDeviceTaskFailures` | 1 小时内 `iot_device_tasks_total{result="failed"}` > 5 | warning | 查失败原因（文件、配额、S3） |
| `IotDeviceQueryTimeouts` | 10 分钟内 `iot_device_query_timeouts_total` > 20 | info | 找出慢 DSL，评估索引 |
| `IotDeviceOutboxLagHigh` | `iot_mq_outbox_lag_seconds{svc="device"} > 60` 持续 5 分钟 | warning | 查 NATS 与 leader（批量创建与导入高峰时普通记录的积压属预期） |
| `IotDeviceRevocationPublishLag` | `iot_mq_outbox_priority_lag_seconds{svc="device"} > 10` 持续 2 分钟 | critical | 吊销事件发布超出第 13 节的 5 秒目标：查 NATS、leader 与 relay；被禁用、重置的设备可能仍在线 |
| `IotDeviceExportVolumeHigh` | 1 小时内 `iot_device_task_file_bytes_total{kind="export"}` 增量 > 5 GiB | info | 核对导出来源与每日导出配额，评估 `iot-exports` 用量 |
| `IotDeviceOutboxQuarantined` | `iot_mq_outbox_dead_records{svc="device"} > 0` | warning | 排查后 `outbox.Requeue` |
| `IotDeviceDlqMessages` | `dlq.device.>` 有新消息（pkg/mq 的 DLQ 指标） | warning | 按消费者 runbook 处理与重放 |

**SLO**（`deploy/observability/slo/device.yaml`，Sloth 规格；燃烧率规则先手写）

| SLO | 目标 | SLI |
|---|---|---|
| api-availability | 99.9%（30 天） | 对外服务未返回服务端错误码的比例 |
| internal-availability | 99.95%（30 天） | `InternalService` 未返回服务端错误码的比例（认证上下文在设备上线的关键路径上，目标高于 product） |
| internal-latency | 99%（30 天） | `InternalService` 的三个点查询方法（`CountProductDevices`、`ResolveDeviceAuthContext`、`ResolveDeviceIdentity`）耗时 ≤ 100ms 的比例 |

internal-latency 的 100ms 是告警口径，比 G8 的设计目标（P99 < 20ms）宽；设计目标由 T6 的延迟测量与 P5 压测验证。`ResolveDeviceTargets` 是范围查询，耗时随条件与查询池排队变化，只计入 internal-availability。

## 16. 包结构

```text
services/device/
├── go.mod                         go 1.27.5、不写 toolchain 行；replace api、pkg、protocol
├── cmd/device/main.go             cli.Execute：serve / migrate / version / probe（T1 写定后不再改动）
├── server/                        公开：装配（供 allinone 复用）
│   ├── server.go                  Serve、Migrate、New、Register、Handle
│   ├── infra.go                   db（业务池、查询池、内部池、DEK 小池、平台池）、nats、kms/envelope、oss、iam 客户端与
│   │                              部门展开器、product 客户端与缓存、密钥集与两个令牌源（OnStop 与健康检查；持续检查
│   │                              业务池与 NATS，对象存储不可用只影响导入导出，不摘流量，第 13 节）
│   ├── wire.go                    wireCtx 与 registers 钩子表（钩子可返回 app.Component：T3 的消费者、T5 的两个任务执行者
│   │                              与任务清理组件经它加入）。wireCtx 一次给全后续任务需要的依赖：tx（业务池）、queryTx
│   │                              （查询池，每个事务内设置 query.statement_timeout）、internalTx（内部池）及绑定各池的 data / queryData / internalData（仓储
│   │                              构造用）、platform（平台池）、writer（outbox 写入器，T5 的 lro.NewStore）、events、
│   │                              auditor、auditCodec / eventCodec、pager、scope、orgExpander、products、envelope
│   │                              （deviceSecret 加解密）与 dekStore、objects（iot-exports 的 pkg/oss bucket 句柄）、mq
│   │                              （NATS 连接，供 T3、T5 构造 mq.Consumer）、grpc、batch / secret 限流器、queryLimiter
│   │                              （按租户的范围查询并发）、metrics、authorizer（任务方法另校验设备权限码）、clock、
│   │                              idgen、leader 配置与 elector(key)（如 task-cleanup.device）
│   ├── authorizer.go              调用方白名单 Authorizer（pkg/authz.NewCallerAuthorizer）与拒绝序列预置
│   ├── components.go              outbox relay（优先 subject）、iam 权限广播（带部门展开器）、产品缓存与广播；
│   │                              启动时 mq.VerifyStreams 校验 DOMAIN、AUDIT、DLQ、TASKS、EVENTS_0..P-1
│   ├── register_device.go         设备（T2）
│   ├── register_internal.go       InternalService（T2 计数；T6 追加认证上下文、设备集合与设备身份）
│   ├── register_consumers.go      device-dom-product、device-status 及两者的首次就绪检查（T3）
│   ├── register_group.go          分组（T4）
│   ├── register_task.go           导入导出服务、lro.Store（终态钩子）、两个任务执行者与任务清理组件（T5；T1 的桩不创建）
│   ├── migrate.go、tracing.go
│   └── *_integration_test.go      模块内装配集成测试
├── conf/                          Config、DefaultConfig、Validate、LoadConfig、SecretPolicy
└── internal/
    ├── biz/                       errors.go、ports.go（Transactor、EventPublisher、Auditor、Clock、IDGenerator、RateLimiter、
    │                              QueryLimiter、ScopeResolver、ProductCatalog）、events.go、scope.go（数据范围判定）、state.go（5 态合成）；
    │                              device.go、device_{usecase,secret,filter,ports}*.go（注册、凭证、启停、删除、标签与部门规则；
    │                              device_filter.go 为 DSL 字段白名单）、connectivity*.go、product_deleted*.go、group*.go、
    │                              import_task*.go、export_task*.go、internal_{count,auth,targets,identity}*.go；
    │                              <domain>_ports.go（各自写 mockgen 指令，TEST-18）；mock/mock_<domain>.go
    ├── service/                   每个 gRPC 服务一个文件 + convert_<domain>.go、errors.go、principal.go（CallerFrom）、
    │                              consumer_status.go、consumer_product_deleted.go（MQ-02：消费者在 service 层）、
    │                              task_runner_import.go、task_runner_export.go（pkg/lro 的步骤实现）
    ├── data/                      data.go（Transactor）、outbox.go、auditor.go、dek.go、querylimit.go（按租户的范围查询并发）、
    │   │                          metrics.go（共享的注册、预置辅助与多任务共用的业务指标）、
    │   │                          metrics_<domain>.go（各子领域的业务指标）、scope.go（数据范围 SQL）、
    │   │                          product_catalog.go（productclient 适配）、各仓储、secret.go、usage.go、product_state.go、
    │   │                          dslsql.go（DSL → SQL 编译 + fuzz）、connectivity.go、group.go、task.go、
    │   │                          import_row.go、objects.go（pkg/oss 适配）、internal_*.go
    │   ├── migrations/            goose SQL + migrations.go（outbox、DEK 表、任务表、GRANT 与平台策略的 Go 迁移）
    │   └── models_<domain>.go     GORM 模型（T1 全部建好）
    └── testutil/                  集成测试辅助（建库、迁移、签内部令牌、合成状态事件）
```

- biz 不引用 `pkg/db`、`pkg/mq`、`pkg/crypto`、`pkg/authn`、`pkg/audit`、`pkg/iamclient`、`pkg/productclient`、`pkg/dekstore`、`pkg/oss`、`pkg/lro`、`pkg/aip`、`api/gen`（depguard，`.golangci.yml`；`pkg/productclient`、`pkg/oss`、`pkg/lro`、`pkg/aip` 由 P-D2 一次加入禁止清单）；可以引用 `protocol/dsl`、`protocol/identity`、`protocol/tag`、`pkg/listing`、`pkg/errorx`、`pkg/clock`、`pkg/idgen`、`pkg/principal`。数据范围的判定在 biz（主体 → 过滤条件），展开部门与生成 SQL 在 data。
- 列表、过滤、掩码、etag、分页、资源名解析与编码注册表使用 P-N-6 抽取的公共包（D20），device 内不再复制。

**P2 新增与修改的文件**（在线调试注入；其余 P2 改动都在既有文件内）

| 文件 | 内容 |
|---|---|
| `internal/biz/debug.go`、`debug_ports.go`、`mock/mock_debug.go` | `DebugUsecase.Inject`：限流、可见性、启用状态、产品配置、Topic 判定（`protocol/topic`，不依赖基础设施）、审计与发布的次序及时限；端口 `UplinkInjector`（发布一条模拟上行）、`TopicClasses`（取 Topic 类，未命中时复核一次） |
| `internal/data/debug_uplink.go` | 实现 `UplinkInjector`：组装信封、`protovalidate`、按分区同步发布，把 `mq.IsNoPubAck` 映射为 `TIMEOUT`、其余发布错误映射为 `UNAVAILABLE` |
| `internal/data/product_catalog.go` | 产品配置带出自定义 Topic 类；经 `productclient.Cache.Recheck` 实现 `TopicClasses` |
| `internal/service/device.go`、`convert_device.go` | `DebugDevice` 的转换；`DeviceConnectivity.epoch` |
| `server/register_device.go`、`wire.go`、`components.go`、`register_consumers.go`、`register_task.go` | 装配调试注入与 `device_debug` 限流器；`mq.VerifyStreams` 增加 UPLINK 各分区；`device-status` 的参数；`lro.StoreOptions` 传入 `Publisher` 与 `Collections` |

**共享库（前置任务交付）**

| 包 | 交付 | 要点 |
|---|---|---|
| `protocol/dsl`、`protocol/identity`、`protocol/tag` | 0060 | 第 5.8 节 |
| `pkg/listing`、`pkg/db`（`ApplyFilter` 等）、`pkg/pagination.Pager`、`pkg/aip` | 0059 | D20；API 以 0059 的改动记录为准（第 19 节 P-D2 列出了导出的符号） |
| `pkg/oss` | 0061 | `Open`（不访问网络）返回 `Client`，`Client.Bucket(name)` 返回 bucket 句柄（device 固定取 `iot-exports`），下列对象操作都在句柄上执行；`Bucket.Checker`（HeadBucket，bucket 不存在按 INTERNAL）；对象键类型 `Key` 只能经 `TenantKey` / `CheckTenantKey` 得到，全部对象操作只接受 `Key`（从类型上保证做过租户前缀校验，`Key` 实现 `slog.LogValuer` 脱敏）；`PresignPut`（签入 `Content-Length`、`Content-Type` 与 `x-amz-meta-*` 元数据）/ `PresignGet`（返回值实现 `slog.LogValuer` 脱敏）、`Head`、`Get`（带最大字节数）、`Put`、分片上传（`CreateMultipartUpload`、`UploadPart`、`CompleteMultipartUpload`、`AbortMultipartUpload`，调用方保存 `upload_id` 与 ETag 以便跨步骤续传）、`Delete`；`Config` 含第 11 节列出的全部字段（`request_timeout`、`max_attempts` 对应第 13 节）；错误映射到 errorx（对象或分片上传不存在为 NOT_FOUND，原因链含 `oss.ErrNotFound`；超过读取上限为 FAILED_PRECONDITION，含 `oss.ErrTooLarge`；超时、5xx、限流与网络错误为 UNAVAILABLE）；指标 `iot_oss_requests_total{op,result}`（`result` 取 `ok`、`not_found`、`error`，不存在单独计数，不计为错误）与 `iot_oss_request_duration_seconds{op}`；`testutil.StartSeaweedFS`；依赖 aws-sdk-go-v2（Apache-2.0，记录写明理由与许可证） |
| `pkg/lro` | 0062 | ADR-0036，签名级 API 见下方代码块：任务表 DDL（含两个清理用部分索引）、`Store`（终态钩子 `OnTerminal` 与提交后钩子 `AfterTerminal`）、事务步骤、收尾步骤、`Runner`（基于 `mq.Consumer`，一步一条 `TaskStep` 消息，最后一次投递失败时置 FAILED）、`Cleaner`（leader，平台账号只读列出、按租户写入）、指标 `iot_lro_*` |
| `pkg/mq/outbox` 优先发布 | 0062 | `RelayConfig.PrioritySubjects`：每批先按每个优先 subject 在新增的部分索引 `idx_mq_outbox_subject_id (subject, id) WHERE published_at IS NULL AND dead_at IS NULL` 上锁定待发布记录，再用普通记录补满；指标 `iot_mq_outbox_priority_lag_seconds`（在 `pkg/mq/metrics.go` 注册，统计同样走该索引）；只加索引、不改列，未配置时行为不变；规范 MQ-40、MQ-43 与 mq 指标表已由 0057 修订（第 10 节「总量」、附录 B） |
| `pkg/crypto.RandomBase62` | 0061 | 由 product `data/secret.go` 移入，product 改用 |
| P2：`pkg/mq`（`UplinkSimSubject`、`CETypeUplinkReceived`、`IsNoPubAck`）、`pkg/productclient`（`Recheck`）、`pkg/lro`（任务状态推送）、`pkg/audit`（`Result`、`ErrorReason`） | 共享契约 T2-1、T2-6、T2-9、T2-18 | 接口以共享契约第 16 节与各任务的改动记录为准。`pkg/lro` 的推送由 `StoreOptions` 新增的 `Publisher` 与 `Collections`（种类 → 资源名集合段）启用；`Publisher` 为空时不推送，不为空时没有登记的种类使装配失败 |

`pkg/lro` 的接口形态（P-D5 交付，T1 的迁移、T5 的 Store、步骤、Runner 与清理组件以此为契约；细节以 0062 的改动记录为准）：

```go
package lro // pkg/lro：服务内长任务（ADR-0036）

// 迁移形态同 pkg/dekstore。SchemaUp 返回任务表 <table> 的 DDL（租户表 + RLS；平台策略只授予 SELECT），含租户内的
// 两个列表索引 (tenant_id, kind, created_at)、(tenant_id, created_by, created_at) 与清理用的两个部分索引
// (state, progress_time) WHERE 未结束、(end_time) WHERE 已结束；Migration 把它包装为 goose Go 迁移，由服务登记到
// 自己的版本段。表名 ≤ 24 字节（派生的索引名不超过 63 字节）。
type Roles struct{ Platform string } // 平台任务账号，如 device_platform
func SchemaUp(table string, r Roles) (string, error)
func SchemaDown(table string) (string, error)
func Migration(version int64, table string, r Roles) (*goose.Migration, error)

type State string // queued、running、succeeded、failed、canceled

// 大小上限按写入的 JSON 字节数由 Store 校验：params ≤ 8 KiB、checkpoint ≤ 256 KiB、result ≤ 64 KiB。
const MaxParamsBytes, MaxCheckpointBytes, MaxResultBytes = 8 << 10, 256 << 10, 64 << 10

var ErrNotFound, ErrFinished, ErrInvalidTask error // 任务不存在；任务已结束（不能再取消）；字段或步骤结果非法

type Task struct {
    TenantID, ID    uuid.UUID
    Kind            string
    State           State
    PendingState    State           // 收尾中的目标终态；只在 running 时非空
    ProgressPercent int
    Step            int64           // 下一步的序号
    Attempt         int
    CancelRequested bool
    Params, Checkpoint, Result json.RawMessage
    Error           *status.Status
    CreatedBy       string          // 创建者（可见性与审计操作者）
    CreatedAt       time.Time
    StartTime, EndTime *time.Time
    ProgressTime    time.Time
}

// OnTerminal 在任务进入任何终态的同一事务内调用（成功、取消、永久失败、最后一次投递失败、清理置失败）。
type OnTerminal func(ctx context.Context, tx *gorm.DB, t *Task, to State) error

// AfterTerminal 在终态事务提交后调用（事务外，如中止分片上传）；返回的错误由框架计入
// iot_lro_after_terminal_errors_total 并记 WARN 日志，不重试；事务回滚时不调用。
type AfterTerminal func(ctx context.Context, t *Task, to State) error

type StoreOptions struct {
    Service       string        // 必填：subject task.<svc>.<kind>、ce-type、指标 svc 标签与 updated_by=system:<svc>
    OnTerminal    OnTerminal    // 必填
    AfterTerminal AfterTerminal // 可空
    Clock         clock.Clock   // 默认系统时钟
    IDs           idgen.Generator
    Metrics       *Metrics      // NewMetrics(reg)，iot_lro_*
    Logger        *slog.Logger
}

// NewStore 绑定任务表与 outbox；Store 中的两个钩子由 Runner、Cleaner 与 RequestCancel 共用，只注入一次。
func NewStore(table string, outbox *outbox.Writer, opts StoreOptions) (*Store, error)

// 所有写方法都在调用方给出的事务内执行。列表不由 pkg/lro 提供：服务的 data 层按 DDL 固定的列用自己的
// GORM 模型查询任务表（过滤与分页用 P-D2 的 pkg/db.ApplyFilter 与 pkg/pagination）。
func (s *Store) Create(ctx context.Context, tx *gorm.DB, t *Task) error // 同事务经 outbox 写入 step 0 消息
func (s *Store) Get(ctx context.Context, tx *gorm.DB, tenantID, id uuid.UUID) (*Task, error)
// RequestCancel（by 为请求者，写入 updated_by）：queued 直接 canceled（同事务调用 OnTerminal，提交后由调用方经
// s.Committed 触发 AfterTerminal）；running 且 pending_state 为空时设置 cancel_requested。其余情况不修改任务，
// 返回当前任务与 changed=false（服务据此不写审计）：已请求取消、已 canceled 或收尾目标为 canceled 时 err 为空
// （服务返回当前任务）；已 succeeded / failed 或收尾目标为二者之一（pending_state 写入后不再改变）时 err 为
// ErrFinished（服务映射为 DEVICE_TASK_FINISHED，metadata state 取 State 或 PendingState）。
func (s *Store) RequestCancel(ctx context.Context, tx *gorm.DB, tenantID, id uuid.UUID, by string) (t *Task, changed bool, err error)
func (s *Store) Committed(ctx context.Context, t *Task) // 事务提交后调用；任务刚进入终态时触发 AfterTerminal

// StepContext 是事务内步骤可用的操作：推进检查点（同事务写下一步消息）、进入终态或进入收尾；每步至多调用一次，
// 参数非法或重复调用返回 ErrInvalidTask（Apply 原样返回，按永久错误置 failed）。收尾步骤中只能调用 Succeed。
type StepContext interface {
    Advance(checkpoint, result json.RawMessage, progressPercent int) error // result 为累计的计数
    Succeed(result json.RawMessage) error    // 普通步骤直接 succeeded；收尾步骤写入最终结果
    Fail(err error) error                    // 直接 failed（不经收尾）；是步骤的正常结果，提交后 ack，消息不进 DLQ
    Finish(to State, err error) error        // 记下 pending_state（与 error）并排入收尾步骤；Runner 未注册 Finalizer 时等同直接进入终态
}

// Prepare 在事务外执行（读取对象、加密、上传分片等可重做的工作），结果交给 Apply；
// Apply 在锁住任务行、核对状态 / 步骤号之后，在同一事务内执行业务写入。普通步骤另核对取消标记：已请求取消时框架
// 不调用 Apply，直接写入 pending_state=canceled 并排入 Finalizer（未注册时直接 canceled）。
type Step interface {
    Prepare(ctx context.Context, t *Task) (any, error)
    Apply(ctx context.Context, tx *gorm.DB, t *Task, prepared any, sc StepContext) error
}

type RunnerOptions struct {
    Kind      string
    Steps     func(t *Task) (Step, error) // 按检查点选择步骤
    // Finalizer 是可选的收尾步骤：运行中看到取消标记或 Apply 调用 Finish 时排入，负责处理剩余未完成的业务行
    // （导入：仍为 pending 的行计为 NOT_PROCESSED 并累计进失败数）并写出结果。框架执行它时只核对状态与步骤号、
    // 不检查取消标记，Apply 结束后（调用 Succeed 或不给出结果）一律把任务置为 pending_state 并调用钩子，因此恰好执行一次。
    // 为空时取消与 Finish 直接进入终态（导出）。
    Finalizer Step
    // durable 默认 <svc>-task-<kind>、流 TASKS；FilterSubjects 与 Handler 由框架确定。MaxDeliver、AckWait、HandlerTimeout
    // 的默认值在构造时写入，最后一次投递按 NumDelivered ≥ MaxDeliver 判定。
    Consumer  mq.ConsumerSpec
}
// NewRunner 需要 NATS 连接以创建 mq.Consumer；Runner 实现 app.Component。置失败的事务与提交后的 AfterTerminal 各有
// 独立时限 max((AckWait − HandlerTimeout) / 3, 1s)，不受 handler 剩余时限影响。
func NewRunner(conn *mq.Conn, store *Store, tx Transactor, opts RunnerOptions) (*Runner, error)

// Transactor 以应用账号在租户事务中执行（RLS 按 tenantID 生效）；PlatformLister 以平台账号在只读事务中执行（db.AsPlatform）。
type Transactor interface {
    InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context, tx *gorm.DB) error) error
}
type PlatformLister interface {
    InReadOnly(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error
}
func NewTransactor(pool *db.DB) Transactor         // 业务池（<svc>_app）
func NewPlatformLister(pool *db.DB) PlatformLister // 平台池（<svc>_platform）

type CleanerOptions struct {
    Retention, StuckAfter time.Duration // 默认 30 天、1 小时
    Interval              time.Duration // 默认 1 小时
    BatchSize             int           // 每批列出的两类任务各自的上限，默认 500，每轮至多 20 批
    Elector               Elector       // 必填，leader.New(..., "task-cleanup."+svc, …)
    Audit                 func(ctx context.Context, deleted, failed int) error // 必填：每次运行写一条平台审计（PG-28）
    Logger                *slog.Logger
}
// NewCleaner 构造 leader 组件；卡住的任务以 ErrStuck（DEADLINE_EXCEEDED / TIMEOUT）置失败，经 store 的两个钩子。
// device 的清理组件由 T5 在 register_task.go 中构造。
func NewCleaner(store *Store, platform PlatformLister, tx Transactor, opts CleanerOptions) (*Cleaner, error)
func (c *Cleaner) RunOnce(ctx context.Context) (CleanupStats, error)
```

## 17. 测试策略

| 层 | 内容 | 门禁 |
|---|---|---|
| `protocol/dsl`、`identity`、`tag` 单测与 fuzz | 文法每条产生式、优先级（`a AND b OR c`）、转义与前缀、每条上限的边界（1024 / 1025 字节、20 / 21 个比较、深度 10 / 11）、每个 `rule`；规范形式的不动点；版本序；身份与标签的字符集边界；fuzz 见第 5.8 节 | `protocol/` ≥ 80% |
| biz 单测 | 状态合成（第 5.3 节全表）；合并规则（epoch × 状态秩的全部组合）；激活时间与合并结果解耦（同 epoch 的 OFFLINE 先到、ONLINE 后到时激活时间非空；更早的事件使激活时间提前）；数据范围判定（五种范围 × 部门有无 × 创建者）；创建的部门规则与节点类型规则；标签与位置规则；配额无返回行的映射；启停的无操作；查看密钥审计失败不返回明文、解密失败不写审计；密钥操作限额按设备数扣减；批量创建的原子性；产品删除处理的三个分支与删除时间的限定；分组类型规则与「非 `ALL` 调用方修改动态分组条件、删除分组被拒」；标签合计 4096 / 4097 字节的边界；`SELF` 调用方清空部门成功、部门类调用方被拒；导入行校验（含文件内重名）与步骤推进、取消（排队中连续取消两次，第二次成功且没有第二条审计；运行中连续取消两次只有一条审计）、配额不足（整批失败）、墓碑，三者都经收尾写出明细后进入终态，取消与配额不足的 `failed_count` 含 `NOT_PROCESSED` 行；收尾中再次取消不改变去向（目标为 CANCELED 时返回当前任务，目标为 SUCCEEDED / FAILED 时返回 `DEVICE_TASK_FINISHED`，都没有审计）；平台管理员代租户查看密钥被拒；`clock.NewFake` | `services/device/internal/biz` ≥ 70% |
| service 单测 | `errors_test.go`；update_mask 白名单；**只带单个字段的 PATCH 通过 protovalidate**（每个 Update 方法一例）；`*` 掩码清空未提供字段（每个 Update 方法一例）；DSL 错误到 `field.filter` 的映射（含 `value_invalid`）；**每个 RPC 的鉴权结果**（未声明 / 内部 / 权限码 / 主体类型 / 未登记服务 / 应用主体查看密钥 / 只有任务权限码而没有设备权限码）；`audit: true` 方法成功调用恰好一条审计（批量为每台一条），无操作调用没有审计；标签合计 4 KiB 的 PATCH 审计不被置空；失败明细的 `detail` 不回显输入值；消费者的 ce-type 路由与永久错误（含 subject 租户不一致）；CSV 的「导出 → 再导入」往返 | 变更行 ≥ 80% |
| DSL 编译单测与 fuzz | `dslsql` 每个字段与运算符生成的 SQL 片段（golden，`state` 5 个取值 × `=` / `!=`，连接状态以 `EXISTS` / `NOT EXISTS` 半连接编译）；空值语义（`NOT` 与可空列、`department !=` 与未指定部门）；`product_key` 解析不到时的 `FALSE` / `TRUE`；fuzz：任意通过 `dsl.Parse` 的输入编译后只含白名单片段、占位符个数等于参数个数 | `make test` |
| 模块内装配集成测试 | `server/*_integration_test.go`：testcontainers 起 PG / NATS / SeaweedFS，真实执行 `Migrate` 与 `Serve`；全部 RPC 的鉴权矩阵（`implemented()` 区分桩与实现）；outbox relay 与两个广播订阅的创建（T1）；四个 durable 的创建（T3、T5 各自追加断言） | `make test-integration` + `make cover-diff` |
| data 集成测试 | 迁移在空库成功、down 到 0 再 up；全部表 / 列有 COMMENT；**每张表的 RLS 隔离**与「省略 tenant 条件仍隔离」（TEST-49）；部分唯一索引（删除后同名可建）；`ON CONFLICT` 换名检测不中止事务；删除后设备行不再有密文；用量表条件更新（含当日上传数与当日导出任务数的跨日重置）；`device_connectivity` 合并 UPSERT 的并发；墓碑 `FOR SHARE` / `FOR UPDATE` 的串行化；`tags` 条件查询；数据范围 SQL；任务表的步骤号与检查点；任务清理后活动任务计数恢复、暂存行被删除；平台账号只能只读列出任务；GRANT | `make test-integration` |
| 并发用例 | 并发创建同名设备只有一个成功；并发「建设备 / 处理产品删除」后没有挂在墓碑产品下的新设备，早于窗口的设备保留；产品已有墓碑时删除其下设备成功且保留设备计数不再增长；配额边界并发不超额；同一设备的状态事件乱序并发写入得到确定结果；状态事件与删除设备并发后没有连接状态行、激活时间不写到已删除的设备上；删除设备后所在分组的 `member_count` 正确；并发「添加成员 / 删除设备」与「添加成员 / 删除分组」不产生孤儿成员、不死锁；导入执行者在每一步之间被杀后结果不变（无重复、无遗漏）；取消与导入步骤并发时取消提交后没有新设备；分组成员上限并发不超额；两个租户在每个副本上持续发出慢查询（各占满按租户的名额）时，第三个租户的列表与计数（T2）、`ResolveDeviceTargets`（T6）与导出（T5）都成功，建设备与启停（T2）、状态事件处理（T3）不超时 | 同上 |
| 安全用例 | 越权矩阵（G9）；他租户设备 / 分组 / 任务的 BOLA（含写操作与批量查看，断言属主数据、revision、outbox 不变）；数据范围五种情形下的列表、详情、写操作、导出与设备集合；DSL 不能扩大范围；低范围用户读取、取消、下载他人的导入导出任务返回 `*_TASK_NOT_FOUND`；`ListDeviceGroups(device=…)` 对不可见设备返回空；`SELF` 范围用户导入后可见自己导入的设备；用他人签发的 `upload_id` 创建导入任务返回 `DEVICE_IMPORT_FILE_INVALID`；平台管理员代租户查看与批量查看密钥被拒；只有任务权限码、没有设备权限码时创建导入导出任务与签发导出下载地址被拒；低范围用户改写被管理员引用的动态分组条件或删除分组被拒；`Device` 的任何响应都不含密钥；预签名 URL 只能指向本租户前缀；未登记服务调用内部接口被拒；认证上下文与设备身份对不存在、已删除与墓碑产品返回相同的 `DEVICE_NOT_FOUND` | T2（设备、批量查看密钥）、T4（分组）、T5（任务、导出）、T6（内部接口）各自的验收（第 19 节） |
| 事件样例 | 0057 已提交 device 产出的 5 种 ce-type 与消费的 `iot.device.status.changed.v1` 的样例，`api/events_sample_test.go` 逐个解码（TEST-37） | `make test` |
| 延迟测量 | T6：`TestInternalLatency`（`IOT_DEVICE_LATENCY=1` 开启），输出认证上下文、设备身份、计数与设备集合的 P50 / P99 / 最大值，记入改动记录（不对墙钟断言，TEST-02） | 手工 |
| 服务级集成场景 | `test/integration/device`（T8）：进程内启动 device + PG / NATS / SeaweedFS，product 与 iam 用替身：建设备 → 合成状态事件 → 查询状态 → 产品删除事件 → 导入导出 | 场景验收 |
| e2e | `test/e2e/device_test.go`（T8，经 apigw REST）：建产品与设备（主线）、批量创建、查看与重置密钥、启停、标签与 DSL 检索、静态与动态分组、**导入任务**（1000 行含重复与非法行）与导出、删除后同名重建、删除仍有设备的产品返回 `PRODUCT_HAS_DEVICES`、数据范围与 BOLA；内部接口由测试以 `connectordev1`（认证上下文）与 `datadev1`（设备集合）的本地密钥签发服务令牌经 gRPC 调用（两者由 T1 登记到 `configs/device.yaml`，`connectordev1` 由 T8 加入 `COMPOSE_KEY_IDS`）；清理沿用「停用租户 + `e2e-` 编码前缀」 | `make e2e` |

**P2 增加的测试**

| 层 | 内容 |
|---|---|
| biz 单测：调试注入 | 第 6.13 节错误表逐行，且前一项不通过时不执行后面的步骤（不查产品、不写审计、不发布）；Topic 真值表：四类系统 Topic、应答 Topic、`pack/post`、`history/post`、固件、子设备会话、他人的 `productKey` 或 `deviceName`、自定义 Topic 的 `pub` / `sub` / `all` / 不存在 / 复核后出现、名称不合法；网关与子设备只能以自己的身份；审计提交失败时不发布；发布失败时返回错误并写失败审计，失败审计也写不进时仍返回发布错误；客户端取消后仍完成发布或失败审计 |
| biz 单测：调试注入的时限 | 剩余时间不足 3.5 秒的请求、读取设备或产品配置到时限仍未返回：`UNAVAILABLE`，没有审计也没有发布；审计事务到时限：`UNAVAILABLE`，没有发布；没有截止时间的请求按 5 秒计；恰好在时限内完成审计时，发布与失败审计用满各自时限后仍在请求截止前返回。`Recheck` 出错返回 `UNAVAILABLE`，成功但仍不匹配或因限速没有回源返回 `DEVICE_DEBUG_TOPIC_NOT_ALLOWED`。时间推进用 `testing/synctest` |
| data 单测与集成 | 信封逐字段断言并通过 `protovalidate`；`mid` 的时间前缀与 `receive_time` 相同；同一设备的分区与 `mq.Partition` 一致；真实 NATS 上 `iot.up.{p}.sim` 收到一条、头齐全；流写满得到 `UNAVAILABLE`，流被删除或 PubAck 超时得到 `TIMEOUT`；日志与 span 中没有报文 |
| service 单测 | `DebugDevice` 的鉴权结果：USER、APP、代租户主体允许，SERVICE 拒绝，缺少 `device:device:debug` 拒绝（只有 `device:device:read` 时同样拒绝）；成功一条审计，失败两条；`payload` 0、1、65536、65537 字节的边界；响应可回放 |
| 状态落库 | 参数断言（并发 2、MaxAckPending 1500、业务池默认值通过配置校验，16 时启动失败）；任意到达顺序与分批方式的最终状态、激活时间与逐条处理相同；多批以不同顺序包含相同设备并发写入时不死锁；非法事件与其他租户的失败不影响同批的其他事件；两个消费者实例、每分区并发 2 下，同一组随机事件（含重复、乱序、同 epoch 的三种状态）的最终状态与逐条串行处理一致；PostgreSQL 停止 5 分钟后恢复，DLQ 为空；`state` 标签的取值，`invalid` 计为 `unknown` |
| 任务状态推送 | core 订阅 `rt.{tenant}.task`：导入成功、收尾失败、排队中取消、运行中取消、清理置失败、导出成功各得到预期序列，`name`、`created_by`、`error_reason` 正确；创建与只置取消标记不推送；事务回滚不推送；NATS 断开时任务照常完成 |
| 读取契约 | `connectivity.epoch` 与已存值相同；单租户 10 万台在线设备分属两个产品时，`state=STATE_ONLINE AND (product_key=… OR product_key=…)` 的 `total_size` 为 100000 且未截断，10 万零 1 台时截断；计数与当页同一快照（查询期间并发改变状态，两者一致） |
| 内部接口 | `connector`、`push` 调用 `ResolveDeviceTargets` 放行，未登记的服务拒绝；`deviceAuthContext:resolve` 出现在 `connector` 以外时启动失败。`ResolveDeviceTargets` 的五种目标（DSL、静态分组、动态分组、设备 ID 列表、设备名列表）返回的 `device_name` 都等于设备行的 `name`，翻页后同样成立 |
| 告警规则 | `promtool test rules`：大量过期 OFFLINE 不触发 `IotDeviceStatusStaleSpike`，过期 ONLINE 超过阈值与占比时触发 |
| NATS 授权 | `smoke.sh`：第 10 节的 device 用例表 |
| e2e（`test/e2e/device_debug_test.go`，经 apigw REST） | G11 的主线与反例；透传产品的 `up_raw`（请求元素照常处理、应答元素为 403 且指令状态不变）；添加自定义 Topic 类后立即注入；结束后最新值、原始数据与 `simulated = false` 的报文记录都没有变化 |
| 压测 | `p2-reconnect-storm`（device-sdk 设计 §6.12、§18），按第 12 节的判定表记录 |

## 18. 发布与回滚

- **迁移**：首次发布一次性建全部表（T1）；后续任务按版本段追加（第 19 节）；之后只做 expand / contract，兼容 N-1。P4 新增 `fw_version_key` 等列以 expand 方式加入。
- **发布顺序**：`device migrate` → `device serve`（内部接口可用）→ 升级 product（`DeviceCounter` 换为 device 客户端）→ apigw 后端登记与 iam 目录版本对用户开放 device 接口。product 升级后若 device 不可达，删除产品返回 `UNAVAILABLE`（不放行）；device 对用户开放之前已完成 product 升级，满足 product §18「先升级 product 再开放建设备」。新增内部接口调用方时，先在 device 的 `principal_token.keys` 与 `internal.callers` 登记，再上线调用方（pki 在 P1，connector、command、data、push 在 P2 按此登记）。
- **P2 的发布顺序**：没有数据库迁移。
  1. NATS 授权（T2-17）：UPLINK 流含 `iot.up.{p}.sim`，device 用户有 `iot.up.*.sim`、`rt.*.task` 的发布权与 UPLINK 的 `STREAM.INFO`。启动校验（MQ-11）只读取流信息：流不存在、不含 `.sim` subject 或没有 `STREAM.INFO` 时 device 启动失败，缺少两项发布权时照常启动（后果见第 13 节）。因此须以 device 用户执行第 10 节用例表中两项「允许」的用例，通过后才进入下一步；本地由 `make smoke` 执行。
  2. device：`epoch`、`device_name`、调用方白名单与 `device-status` 的新参数先于 connector、command、push 上线。
  3. iam 菜单与 apigw 路由，之后用户可以使用在线调试。processor 未部署时注入成功但没有处理结果，因此控制台入口在 processor 上线后开放。
- **P2 的回滚**：回滚应用版本即可。旧版本不认识 `DebugDevice`（返回 `UNIMPLEMENTED`），不返回 `epoch`（客户端按 0 处理，任何推送都会覆盖基线），也不返回 `device_name`：command 与 connector 上线后，不能单独把 device 回滚到 DR-1 之前，否则下发、会话查询与踢线失败。`device-status` 的 MaxAckPending 由最后启动的副本写入 durable，新旧版本并存时在 400 与 1500 之间变化，不影响正确性。
- **仓库提交之间的本地全栈**：T2 只交付 `CountProductDevices` 与模块内测试，product 仍用过渡实现（恒为 0）；T7 登记 apigw 路由，但 compose 中尚无 device，经 apigw 访问 device 接口返回 `UNAVAILABLE`；T8 在同一提交中加入 compose 的 device（迁移、服务、NATS 授权）并把 product 的 `DeviceCounter` 换为 device 客户端。因此 T2～T7 之间 `make up` 后 product 的删除照常可用，不会因 device 缺席返回 `UNAVAILABLE`；从 T8 起两者一起生效，与上面的发布顺序一致。
- **灰度**：device 无状态，按副本滚动；四类 durable 的处理逻辑对重投与并发安全（第 10 节），滚动期间新旧副本同时消费不影响结果。
- **回滚**：回滚应用版本，不执行 down 迁移。product 回滚到 T8 之前的版本会恢复「恒为 0」的计数，绕过设备检查；device 的墓碑清理只删除竞态窗口内的设备，存量设备只告警，因此不会误删，但 runbook 要求在有设备的环境中不把 product 回滚到该版本以下。`pkg/lro` 的任务表与步骤消息格式只做兼容新增，回滚后旧版本能继续执行进行中的任务。
- **Helm**（D-N-15）随 0088 交付[服务模板](../../deploy/helm/starling/README.md)。P1 的全栈验收使用 Compose，另以实际配置加载器验证 Helm 凭据与启动参数。全量依赖与生产演练随 P5 交付。

## 19. 实现任务拆分

### 19.1 P1

本设计（改动记录 0057）之后，实现拆为 5 个前置任务 + 8 个 device 任务。改动记录编号：P-D1 = 0058、P-D2 = 0059、P-D3 = 0060、P-D4 = 0061、P-D5 = 0062、T1 = 0063、T2 = 0064、T3 = 0065、T4 = 0066、T5 = 0067、T6 = 0068、T7 = 0069、T8 = 0075（原定 0070，因中间改动顺延）。

```mermaid
flowchart LR
  D["0057 设计与契约"] --> PD1["P-D1 0058 iam 改用 pkg/authz 白名单与 pkg/dekstore（P-N-7）"]
  PD1 --> PD2["P-D2 0059 列表辅助公共包（P-N-6）与 biz 禁止清单"]
  D --> PD3["P-D3 0060 protocol/dsl、identity、tag"]
  D --> PD4["P-D4 0061 pkg/oss、crypto.RandomBase62、bucket 生命周期"]
  D --> PD5["P-D5 0062 pkg/lro"]
  PD2 --> T1["T1 0063 骨架、全部表结构、共享机制"]
  PD4 --> T1
  PD5 --> T1
  T1 --> T2["T2 0064 设备、凭证、DSL 列表、计数接口"]
  PD3 --> T2
  T2 --> T3["T3 0065 device-dom-product 与 device-status"]
  T2 --> T4["T4 0066 分组"]
  T2 --> T5["T5 0067 导入导出任务"]
  T4 --> T6["T6 0068 认证上下文、设备集合与设备身份"]
  T1 --> T7["T7 0069 apigw 接入与 iam 目录登记"]
  T3 --> T8["T8 0075 部署、product 计数切换、可观测与 e2e"]
  T5 --> T8
  T6 --> T8
  T7 --> T8
```

| 任务 | 编号 | 依赖 | 内容 | 文件归属（独占） | 验收 |
|---|---|---|---|---|---|
| P-D1 iam 改用公共实现（P-N-7） | 0058 | 0057 | iam `server/authorizer.go` 改为 `authz.NewCallerAuthorizer`（拒绝序列经 `Series()` 预置，指标名与标签不变，未登记调用方取 `authz.UnknownCaller`）；`internal/data/dek.go` 改为 `dekstore.New`（不重跑已有的建表迁移，保留孤儿 DEK 清理所需的授权并核对 `UpdateWrapped` 与 `ErrNoPlatformPool` 的语义，`iam dek rewrap` 行为不变）；`pkg/crypto` 包注释中的推荐表结构改为指向 `pkg/dekstore`；删除 iam 内的两份实现；孤儿 DEK 清理（`ListOrphanDEKTenants` / `DeleteOrphanDEKs`）留在 iam data 中作为独立类型，`server/cmd_dek.go` 分别传入 `dekstore` 与该类型 | `services/iam/server/authorizer*.go`、`services/iam/server/{wire,infra,cmd_dek}.go` 中相关装配、`services/iam/internal/data/dek*.go`、`services/iam/internal/data/{data_integration_test,repo_unit_test,tenant_integration_test,app_integration_test}.go` 中调用 `NewDEKStore` 的位置、`services/iam/internal/data/metrics*.go` 中拒绝序列预置、`pkg/crypto/doc.go` | iam 全部单测与集成测试不改断言通过（`authorizer_test.go`、DEK 与 `cmd_dek_integration_test.go`、`server_integration_test` 的鉴权矩阵）；`iot_iam_internal_calls_total` 的序列不变 |
| P-D2 列表辅助公共包（P-N-6） | 0059 | P-D1 | 新增纯包 `pkg/listing`（`Page`、`FilterOp`、`FilterCondition`、`OrderField`、`Query`、`FilterField`、`ParseFilter`（ASCII 空白切分）、`ParseOrderBy`、`InvalidFilter`（`field.filter` 错误），只依赖 `pkg/errorx`；`pkg/errorx` 增加 `InvalidField`）；`pkg/db` 增加 `FilterColumn` 与 `ApplyFilter` / `ApplyOrder` / `ApplyPage`；`pkg/pagination` 增加 `Pager`（`Resolve`，`Codec()` 返回底层 Codec 供键集游标使用）/ `Page` / `Finish` 与 Codec / Pager 的构造选项 `WithPageSizeLimits(def, max)`（与 `WithMaxOffset` 同类：`Resolve` 按构造时给出的默认值与上限规范化 `page_size`，未给出时仍为 20 / 500；页大小约定不同的接口用同一签名密钥另建 Codec / Pager，`ResolveDeviceTargets` 用 1000 / 1000）；新增 service 层的 `pkg/aip`（`ResolveMask`、`ResolveLeafMask`、`MaskHas`、`Etag`、`ExpectedRevision`、`ErrConflict`（etag 不匹配，与 `biz.ErrConflict` 的 code、reason、消息相同）、`ParseID`、`ParseName`、`ParseChildName`、编码注册表 `Codec`）；iam、product 改用并删除各自的 `internal/service/{fieldmask,filter,paging,etag,auditcodec}*.go`、`internal/data/listing*.go` 与 biz 中的列表类型（人工编辑，不保留别名）；iam 的过滤修复多字节截断（新增断言）；`.golangci.yml` 与 LAY-22 一次把 `pkg/aip`、`pkg/productclient`（0053 遗留）、`pkg/oss`、`pkg/lro` 加入 biz 禁止清单（后两个包由 P-D4、P-D5 新建，禁止清单先于包存在不影响 lint），并写明 `pkg/listing` 可被 biz 引用；PG-39 的参考路径改为 `pkg/db.ApplyFilter` | `pkg/listing/**`、`pkg/db/listing*.go`、`pkg/pagination/{pager,pagination}*.go`、`pkg/aip/**`、`services/{iam,product}/internal/{service,data,biz}/**` 中的上述文件与调用点、`services/{iam,product}/server/{wire,register_*}.go` 与 `services/product/server/server_integration_test.go` 中 `NewPager`、`NewCodec`、`*service.Codec` 的调用点、`.golangci.yml` 的 biz 禁止清单、`docs/standards/layering.md` LAY-22、`docs/standards/database-postgresql.md` PG-39 | pkg 覆盖率 ≥ 80%；`pkg/listing` 的过滤 fuzz ≥ 60s；`WithPageSizeLimits(1000, 1000)` 时 `page_size=0` 取 1000、1000 不被截断；iam、product 原有单测与集成测试不改断言通过（多字节用例为新增断言） |
| P-D3 protocol 库 | 0060 | 0057 | 第 5.8 节 `protocol/dsl`（文法、Schema 校验、规范形式、版本序）、`protocol/identity`、`protocol/tag` 的全部 API 与 fuzz；`protocol/topic` 改用 `identity.ValidateProductKey`；`protocol/go.mod` 保持零依赖 | `protocol/dsl/**`、`protocol/identity/**`、`protocol/tag/**`、`protocol/topic/topic.go` 与其测试、`protocol/doc.go` | 第 17 节 protocol 行；fuzz 各 ≥ 60s 无失败；覆盖率 ≥ 80% |
| P-D4 对象存储与随机串 | 0061 | 0057 | `pkg/oss`（含分片上传的四个操作）与 `testutil.StartSeaweedFS`（第 16 节）；`pkg/crypto.RandomBase62` 并让 product 的 `data/secret.go` 改用；`deploy/seaweedfs/init-buckets.sh` 为 `iot-exports` 配置 7 天过期与「未完成分片上传 1 天后中止」两条生命周期规则（ADR-0013 约定 5）；以实际行为（不只是设置后读回）确认 SeaweedFS 4.52 是否执行这两条规则，结论写入 0061、第 8.5 节与 `docs/ops/local-environment.md`（SeaweedFS 只用于开发，生产的目标存储由 D-N-26 配置并实测，第 8.5 节） | `pkg/oss/**`、`pkg/testutil/seaweedfs*.go`、`pkg/testutil/images.go`（新增 `SeaweedFSImage = "chrislusf/seaweedfs:4.52"`，与 compose 一致）、`pkg/crypto/random*.go`、`pkg/go.mod` / `go.sum`、`services/product/internal/data/secret*.go`、`deploy/seaweedfs/init-buckets.sh`、`docs/ops/local-environment.md`（第 6.5 节的生命周期说明） | pkg 覆盖率 ≥ 80%；`pkg/oss` 集成测试（SeaweedFS）覆盖预签名 PUT 的长度约束、签入的 `x-amz-meta-creator` 在 HEAD 中可读且缺少或改动该头的上传被拒、租户前缀校验、超过最大字节数的读取被拒、分片上传的跨进程续传（保存 `upload_id` 与 ETag 后在新客户端完成）与中止；在 SeaweedFS 上设置两条生命周期规则并记录实际执行结果；product 单测不改断言通过 |
| P-D5 长任务框架与 outbox 优先发布 | 0062 | 0057 | `pkg/lro`（ADR-0036，第 16 节的接口形态，使用 0057 的 `eventv1.TaskStep`）：任务表 DDL（含 `checkpoint`、`pending_state` 与两个清理用部分索引，平台策略只授予 SELECT）、`NewStore`（`OnTerminal` / `AfterTerminal`）、事务步骤（`Prepare` / `Apply`）、收尾步骤（`Finish` 与 `RunnerOptions.Finalizer`）、`Runner`、`Cleaner`、指标 `iot_lro_*`；`pkg/mq/outbox` 的 `RelayConfig.PrioritySubjects`、部分索引 `idx_mq_outbox_subject_id` 与 `iot_mq_outbox_priority_lag_seconds`（第 10 节「总量」） | `pkg/lro/**`、`pkg/mq/outbox/{relay,store}*.go`、`pkg/mq/outbox/schema/up.sql`、`pkg/mq/outbox/outbox_integration_test.go`、`pkg/mq/metrics.go`（新指标的定义与注册，及其测试）（如需新依赖，`pkg/go.mod` / `go.sum` 与 P-D4 串行合入） | pkg 覆盖率 ≥ 80%；集成测试覆盖步骤号去重、检查点与下一步消息同事务（模拟提交失败）、在任意步骤之间杀掉执行者后结果不变、取消在步骤事务内生效（取消提交后不再调用普通步骤的 `Apply`）、注册收尾步骤时取消与 `Finish` 先经收尾再进入 `pending_state`（收尾步骤在最后一次投递仍失败时直接 FAILED）、由取消触发的收尾恰好执行一次后到达 CANCELED、收尾中（目标 FAILED）再次取消时 `RequestCancel` 返回 changed=false 且终态仍为 FAILED、五条终态路径都调用 `OnTerminal` 并在提交后调用 `AfterTerminal`（事务回滚时不调用）、优先 subject 的记录在普通记录积压时先发布（未配置时顺序不变），普通记录积压不少于 50 万条时单次优先探测走 `idx_mq_outbox_subject_id`（附 EXPLAIN），探测耗时、优先记录的发布延迟与 relay 吞吐记入改动记录、最后一次投递置 FAILED、步骤超过 `HandlerTimeout` 时按重投处理且最后一次置 FAILED、`Cleaner` 只以平台账号读取并按租户写入（排队中与运行中的卡住任务都被清理） |
| T1 骨架、全部表结构、共享机制 | 0063 | P-D2、P-D4、P-D5 | 模块与 `go.work`；`cmd/device/main.go`、`conf`（完整，含 `internal.callers` 校验、查询池与内部连接池、按租户的查询并发、各限流与配额）、`server`（`server`、`infra`（业务池、查询池、内部池、DEK 池、平台池）、`wire`（第 16 节列出的全部 `wireCtx` 字段）、`authorizer`、`components`、`migrate`、`tracing`，五个 `register_*.go` 桩：RPC 返回 UNIMPLEMENTED，消费者桩不创建 consumer）；**全部表结构迁移**（第 8.2 节全部表、RLS、COMMENT、GRANT、DEK 表、任务表与平台策略）与迁移集成测试；**全部 GORM 模型**；`biz/{errors,ports,events,scope,state}.go` + `service/errors_test.go` + 中英文模板；Transactor、outbox、Auditor、编码注册表；数据范围 SQL（`data/scope.go`）；productclient 适配（`data/product_catalog.go`）；iam 客户端、部门展开器与权限广播（L-14）；产品缓存与广播；outbox relay 的优先 subject；启动时 `VerifyStreams`（DOMAIN、AUDIT、DLQ、TASKS、EVENTS_0..P-1）；按租户的范围查询并发（`data/querylimit.go`，含 `iot_device_query_rejections_total`）；registers 钩子可返回 `app.Component`（任务清理组件由 T5 构造）；密钥字段的 `secret` 标签、开发密钥指纹（L-16）与 `.env.example` 的 device 段（含 device 独立的 S3 开发凭据）、`configs/device.yaml`（`principal_token.keys` 登记 `apigwdev1`、`productdev1`、`pkidev1`、`datadev1`、`connectordev1`，第 11 节）；共享的指标注册与预置辅助以及多任务共用的业务指标（`metrics.go`：`iot_device_quota_rejections_total`、`iot_device_query_timeouts_total`、`iot_device_query_rejections_total`，预置全部标签组合；调用方白名单鉴权器的 `iot_device_internal_calls_total`，拒绝序列按 `Series()` 预置），其余业务指标由后续任务在 `metrics_<domain>.go` 中追加 | `services/device/{go.mod,cmd,conf}/**`、`server/{server,infra,wire,authorizer,components,migrate,tracing}.go`、`server/register_*.go`（桩）、`server/server_integration_test.go`（`implemented()` 与 durable 断言由 T2～T6 追加）、`internal/data/{data,outbox,auditor,dek,querylimit,metrics,scope,product_catalog}.go` 及其测试、`internal/data/models_*.go`、`internal/data/migrations/` 中的 `migrations.go` 与 `2026120701*`、`internal/biz/{errors,ports,events,scope,state}*.go`、`internal/biz/mock/mock_ports.go`、`internal/service/{errors,principal}*.go`、`internal/testutil/**`、`go.work`、`configs/device.yaml`、`deploy/compose/.env.example` 的 device 段 | 迁移在空库成功；注释与 RLS 测试；`Serve` 就绪；全部 RPC 鉴权生效、桩返回 UNIMPLEMENTED；outbox relay 与两个广播订阅在启动时创建（四个 durable 的创建由 T3、T5 验收）；conf 测试：指纹与 `.env.example` 双向一致（前缀含 `IOT_NATS_DEVICE_`），`configs/device.yaml` 加模拟 compose 注入的 secret 在开发环境通过、生产环境被拒；数据范围 SQL 的单测覆盖五种范围；按租户的范围查询并发单测（同租户同类别超出被拒并计数，释放后恢复，不同租户、不同类别互不影响）；conf 测试覆盖业务池 ≥ 消费者并发合计 + 5 的校验 |
| T2 设备、凭证、DSL 列表与计数接口 | 0064 | T1、P-D3 | `DeviceService` 全部方法（第 6.1～6.4 节）：身份与标签规则、产品（含节点类型）与部门校验、墓碑 `FOR SHARE`、`deviceSecret` 生成与信封加密、批量创建、启停、删除（按第 6.1 节的加锁顺序清理成员行与 `member_count`、连接状态行，清空密文）、重置与查看（含批量与密钥操作限额）、用量与配额、限流、三种领域事件与审计（`device.updated` 只记录变化的标签键）；**DSL 列表**：`biz/device_filter.go` 字段白名单、`data/dslsql.go` 编译（含 `product_key` 经产品状态行解析、`group` 字段对分组表的读取）与 fuzz、键集分页与截断计数、经查询池与按租户的并发执行、3s 语句超时；**计数接口**（P-N-1 的 device 部分）：`InternalService.CountProductDevices`（`service/internal.go` 建立结构体并内嵌 Unimplemented，其余三个方法由 T6 实现）；大表查询的 EXPLAIN（含 Q8 的 GIN 形式比较）记入改动记录。product 的 `DeviceCounter` 切换在 T8 | `internal/{biz,service,data}/device.go`、`internal/{biz,service,data}/device_*.go`、`internal/biz/mock/mock_device*.go`、`internal/data/{secret,usage,product_state,dslsql,metrics_device}*.go`、`internal/service/convert_device*.go`、`internal/service/internal{,_test}.go`（计数部分）、`internal/{biz,data}/internal_count*.go`（含 `internal/biz/internal_count_ports.go`）、`internal/biz/mock/mock_internal_count.go`、`server/register_device*.go`、`server/register_internal*.go`（含 `register_internal_integration_test.go`，T6 只追加用例）、`internal/data/migrations/2026120702*`（如需） | G1（e2e 主线除外，归 T8）、G2（认证上下文部分除外，归 T6）、G3（墓碑产品下的删除除外）；G5 的列表部分；G9 中设备与批量查看密钥的部分（越权矩阵、五种数据范围、写操作的 BOLA 断言属主数据、revision、outbox 不变，含代租户主体查看被拒）；`CountProductDevices` 的模块内集成测试（主体为 SERVICE(product)、未登记服务被拒）；EXPLAIN 符合第 8.6 节（含 `state=STATE_ONLINE` 的半连接与带过滤的计数）；两个租户持续发出慢查询时，第三个租户的列表与计数成功，建设备与启停不超时（第 13 节；状态事件处理的部分归 T3）；批量创建打满限流时禁用设备的 `access_revoked` 发布延迟记入改动记录 |
| T3 产品删除与状态落库 | 0065 | T2 | `device-dom-product`（第 6.5 节，P-N-2）与 `device-status`（第 6.6 节）两个消费者：解码、核实、删除时间的限定、墓碑与窗口清理（按设备 id 排序加锁）、保留设备计数；设备行 `FOR KEY SHARE` 后的连接状态合并 UPSERT 与激活时间；租户一致性校验；两个 durable 的 ConsumerSpec 与创建；指标与预置 | `internal/{biz,data}/{connectivity,product_deleted}*.go`、`internal/biz/{connectivity,product_deleted}_ports.go`、`internal/biz/mock/mock_{connectivity,product_deleted}.go`、`internal/data/metrics_{connectivity,product_deleted}.go`、`internal/service/consumer_*.go`、`server/register_consumers*.go`、`internal/data/migrations/2026120703*`（如需） | G4（含激活时间与状态 / 删除并发的用例）；两个租户持续发出慢查询时状态事件处理不超时（第 13 节，在 T3 自己的集成测试中按 T2 `TestSlowQueryIsolation` 的方式构造慢查询）；G3 的墓碑部分：产品已有墓碑时 `DeleteDevice` 成功，发布 `device.deleted`（`CAUSE_USER`）与 `access_revoked`，用量减 1，保留设备计数不再增长；G7 的 P-N-2 部分：并发「建设备 / 处理删除事件」后没有挂在墓碑产品下的新设备；早于窗口的设备不被删除并计数；伪造事件不产生墓碑、进入 DLQ；`server_integration_test` 断言两个 durable 已创建 |
| T4 分组 | 0066 | T2 | `DeviceGroupService` 全部方法（第 5.6 节）；成员增删（幂等、上限、可见性、第 6.1 节的加锁顺序）；动态分组条件的校验与规范化；`ListDeviceGroups` 的 `device` 过滤（不可见设备返回空）；分组删除的成员分批清理；审计 | `internal/{biz,service,data}/group*.go`、`internal/biz/mock/mock_group*.go`、`internal/data/metrics_group.go`（如需）、`internal/service/convert_group.go`、`server/register_group*.go`、`internal/data/migrations/2026120704*`（如需） | G5 的分组部分；成员上限并发不超额；`group="deviceGroups/<ID>"` 对静态与动态分组的列表结果正确（使用 T2 的编译器）；并发「添加成员 / 删除设备」「添加成员 / 删除分组」不产生孤儿成员、不死锁，删除设备后 `member_count` 正确；G9 中分组与成员可见性的部分（写操作的 BOLA 断言属主数据、revision、outbox 不变） |
| T5 导入导出任务 | 0067 | T2 | `DeviceImportTaskService`、`DeviceExportTaskService`；上传 URL（限流、每日配额、审计）；任务创建（HEAD 校验、活动任务配额）；导入的解析（含文件内重名）、暂存、删除源文件、分步建设备（复用 T2 的建设备仓储方法，SAVEPOINT 处理配额）、结果与失败明细文件；导出的范围快照、首步固化条件与分片步骤；取消（步骤事务内检查）；导入的收尾步骤；`lro.Store` 与终态钩子（`OnTerminal` 删除暂存行、扣减活动任务；`AfterTerminal` 中止分片上传）；任务清理组件（`lro.NewCleaner`，在 `register_task.go` 中构造并作为组件返回）；上传签发者的绑定与核对；任务方法追加的设备权限码校验；每日导出配额；任务可见性（按创建者）；签发下载地址与审计；两个 durable 的创建 | `internal/{biz,service,data}/{import_task,export_task}*.go`、`internal/biz/mock/mock_{import_task,export_task}*.go`、`internal/data/{task,import_row,objects,metrics_task}*.go`、`internal/service/{convert_task,task_runner_*}*.go`、`server/register_task*.go`、`internal/data/migrations/2026120705*`（如需） | G6（P1 验收「导入任务」的服务内部分）：1000 行含文件内重名、与已有设备重名与非法行的导入结果正确；每一步之间杀掉执行者后结果不变；取消提交后不再建设备，已取消的任务再次取消成功，取消后 `failed_count` 含 `NOT_PROCESSED` 行；收尾中（目标 FAILED）再次取消返回 `DEVICE_TASK_FINISHED`、终态仍为 FAILED 且没有审计；两个租户持续发出慢查询时，第三个租户的导出成功；配额不足整批失败；墓碑；已建部分设备后取消、配额不足、产品被删除时，任务进入终态后能下载 `result.csv` 与 `failures.csv`，计数与行一致；任务清理后活动任务计数恢复、暂存行被删除；用他人签发的 `upload_id` 建任务被拒；导出不含密钥、公式转义可往返、超过上限失败、分片续传、导出中途修改动态分组条件后结果仍按首步的条件生成、失败或取消后分片上传被中止；S3 慢响应时任务的失败原因可辨识（S3 的 `UNAVAILABLE`，不是处理超时）；G9 中任务可见性与导出范围快照的部分（低范围用户读取、取消、下载他人的任务返回 `*_TASK_NOT_FOUND`；只有任务权限码、没有设备权限码被拒）；1 万行导入与 10 万行导出的耗时、relay 吞吐、导入期间禁用设备的 `access_revoked` 发布延迟记入改动记录；`server_integration_test` 断言两个 durable 已创建 |
| T6 认证上下文、设备集合与设备身份 | 0068 | T4 | `InternalService.ResolveDeviceAuthContext`（第 6.7 节）、`ResolveDeviceTargets`（第 6.11 节，四种目标，`(created_at, id)` 键集，使用 T2 的编译器与 T4 的分组）与 `ResolveDeviceIdentity`（第 6.12 节）；点查询使用 T1 的内部池，设备集合解析使用查询池与按租户的并发；`internal.callers` 的真实计数核对；延迟测量 | `internal/service/internal_{auth,targets,identity}*.go`、`internal/{biz,data}/internal_{auth,targets,identity}*.go`（含 `internal/biz/internal_{auth,targets,identity}_ports.go`）、`internal/biz/mock/mock_internal_{auth,targets,identity}.go`、`internal/data/metrics_internal.go`（`iot_device_auth_context_lookups_total`）、`server/register_internal.go`（只追加依赖）、`internal/service/internal.go`（只在构造函数中追加依赖字段）、`server/register_internal_integration_test.go`（只追加用例） | G8 的内部接口部分；G2 的认证上下文部分：重置密钥后认证上下文返回新密钥与更大的 `credential_revision`；认证上下文与设备身份对不存在、已删除、墓碑产品返回相同原因；禁用设备返回 `disabled=true`；`ResolveDeviceTargets` 的 `page_size=0` 返回 1000 条、1000 不被截断；两个租户持续发出慢查询（北向列表与设备集合解析）时，第三个租户的 `ResolveDeviceTargets` 成功；G9 中设备集合与设备身份的范围快照部分（快照不能被扩大，`device_ids` / `device_names` 剔除不可见设备）；§8.6 中 `ResolveDeviceTargets` 的 EXPLAIN；延迟测量记入改动记录 |
| T7 apigw 接入与 iam 目录登记 | 0069 | T1 | apigw：后端登记表追加 device 的四个对外服务、`configs/apigw.yaml` 与 `conf.DefaultConfig` 的 `backends.device`（`dns:///device:9000`）、模块内集成测试 `testConfig` 与一个经完整处理链到达 device 的用例、`backends_test.go`（每个后端的路由数加 device 29 条、受众映射、`TestRouteTableConsistency` 的不可回放集合加入第 9.2 节「回放：否」的 8 个方法（D19，均为 `audit: true`，「已认证非 GET 路由都审计」的断言不需要例外）、内部方法不注册的断言加入 device 的 4 个）、OpenAPI 文档测试的 tags 与操作数；apigw 设计 D10、§8.2 第 7 条中的不可回放集合改为当前全集（iam 2 个、product 2 个、device 8 个，以路由表一致性测试的期望集合为准），§17「新增后端时」一条补上该集合与人工确认要求；iam：第 9.5 节的菜单、模板（`catalog_version` 3）、`catalog_test.go`、biz 的两组夹具与升级行为用例、iam 设计 §9.2 / §9.5 / §11 同步 | `docs/design/apigw.md` 的 D10、§8.2 第 7 条与 §17、`services/apigw/server/backends*.go`、`services/apigw/server/register_docs{_test,_integration_test}.go`、`services/apigw/server/server_integration_test.go`、`services/apigw/conf/conf{,_test}.go`、`configs/apigw.yaml`、`services/iam/internal/data/catalog/**`、`services/iam/internal/biz/{user_helpers,grant}_test.go`、`docs/design/iam.md` 第 9.2、9.5、11 节 | apigw 的路由与 OpenAPI 聚合包含 device；apigw、iam 的单测与 `make test-integration` 通过；iam 目录对账测试扫描 `iot.device.v1` 并通过，`TestTemplateCoverage` 通过 |
| T8 部署、product 计数切换、可观测与 e2e | 0075 | T3、T5、T6、T7 | compose（`device-migrate`、`device`；apigw、product `depends_on`；secret `device_kek`、`nats_device_password`、`device_pagination_key` 与 S3 开发凭据；挂载 apigw、product、pki、data、connector 的公钥；serve 不挂载 migrator 口令；device serve 挂载 `pg_platform_password`（`IOT_DEVICE_DB_PLATFORM__PASSWORD_FILE`；`db_platform.dsn` 已在 `configs/device.yaml`）：`db_platform` 是必填配置，任务清理在 serve 内运行，与 iam 只由一次性服务注入平台连接的做法不同）；**同一提交中把 product 的 `DeviceCounter` 换为 device 客户端（P-N-1 的 product 部分）**：product `conf` 增加 `device` 客户端、`infra` 用同一组 `service_token.keys` 另建受众 `iot-internal` 的令牌源（出站前清除上游令牌）、`configs/product.yaml` 与测试；Makefile（`COMPOSE_KEY_IDS` 加入 `connectordev1`、`COMPOSE_SECRET_VARS`、`DEMO_IMAGES`、e2e 就绪检查、`make seed` 的演示设备 L-26）、`deploy/nats/nats-server.conf`（第 10 节）、`smoke.sh`、`iotctl nats init` 预建 TASKS 与 `EVENTS_0..P-1`（`apps/iotctl/internal/natsinit` 的 `Streams` 增加 `mq.TasksStream` 与 `mq.EventsStream(p)`，分区数与 MaxBytes 取自 iotctl 配置，`Status` 同步校验；device 的 NATS 授权没有建流权限，EVENTS 由 device 先经 iotctl 预建，P2 processor 沿用，附录 A D-N-21）、`deploy/seaweedfs/start.sh` 新增只授予 `iot-exports` 读、写、列举的 `iot-device` 身份、`prometheus.yaml` 抓取任务、看板、告警规则 + 规则测试、Sloth 规格、runbook、`test/integration/device`、`test/e2e/device_test.go`、`configs/iotctl/dev.yaml`（health 加 device；`migrate.services` 补上 product 与 device）、`docs/ops/iotctl.md`、`docs/ops/local-environment.md`、`docs/standards/observability.md` 指标登记（messaging-nats.md 的 subject、消费者与授权行已由 0057 登记，部署时只在实际 subject 与之不符时修订） | `deploy/compose/` 中 device 段与 `seed-device.sh`（`.env.example` 归 T1）、`deploy/nats/` 中 device 段与 `SERVICE_PERMISSIONS`、data-api 拒绝清单的修改、`deploy/compose/smoke.sh`、`deploy/observability/**/device*`、`deploy/observability/prometheus/prometheus.yaml` 的 device 抓取任务、`deploy/observability/grafana/dashboards/iot-device.json`、Makefile 中 device 段、`test/integration/device/**`、`test/e2e/{device_test,doc}.go`、`test/go.mod` / `go.sum`、`docs/ops/runbooks/device/**`、`docs/ops/{local-environment,iotctl}.md` 的 device 行与 TASKS、EVENTS 预建说明、`configs/iotctl/dev.yaml`（含分区数与 EVENTS 的 MaxBytes）、`apps/iotctl/internal/natsinit/**`、`deploy/seaweedfs/start.sh`、`docs/standards/observability.md` 的 device 段；product：`services/product/conf/conf{,_test}.go`、`services/product/server/{infra,register_product}.go`、`services/product/internal/data/device_counter*.go`、`services/product/server/*_integration_test.go` 中的删除用例、`configs/product.yaml` | `make up && make e2e` 通过（含 P1 验收「导入任务」「数据权限、BOLA」与主线「建设备」即 G1 的 e2e 部分，内部接口经 `connectordev1`、`datadev1` 调用）；全新 `make up` 后 `iotctl nats status` 列出 TASKS 与 `EVENTS_0..7`，device 启动时的 `VerifyStreams` 通过；device 的 S3 身份不能读写 `iot-exports` 以外的 bucket；P-N-1 验收：删除仍有设备的产品返回 `PRODUCT_HAS_DEVICES`、device 不可达返回 `UNAVAILABLE`、到达 device 的主体是 SERVICE(product)（product 集成测试以 device 替身记录调用身份）；告警规则测试通过；全新与重复 `make up` 后 NATS 日志中 device 连接的 `Permissions Violation` 为 0；`make smoke`、`make seed` 两次幂等；`iot_productclient_*` 在 device 抓取任务上可见 |

并行约束：

- `cmd/device/main.go`、`conf`（连同 conf 测试比对的 `configs/device.yaml` 与 `.env.example` 的 device 段）、`server/{server,infra,wire,authorizer,components}.go` 只在 T1 修改；T1 为每个子领域提供 `register_*.go` 桩（返回 UNIMPLEMENTED），T2～T6 只替换自己的文件。唯一的共享测试文件是 `server/server_integration_test.go`：鉴权矩阵以 `implemented()` 区分桩与真实实现（桩须返回 UNIMPLEMENTED，真实实现须返回业务结果，令牌主体用平台租户），T2～T6 只在 `implemented()` 中追加本任务实现的方法全名（`InternalService` 由 T2 追加 `CountProductDevices`、T6 追加另外三个），T3、T5 另在 durable 列表中追加本任务创建的 durable 名，不改其他内容。
- `InternalService` 的接缝：T2 创建 `service/internal.go`（结构体、构造函数、内嵌 `UnimplementedInternalServiceServer` 与计数方法）与 `server/register_internal.go`；T6 在独立文件中实现另外三个方法，只在构造函数与注册钩子中追加依赖，不改计数方法。
- **消费者与指标的接缝**：T1 的 `register_consumers.go`、`register_task.go` 桩不创建 consumer（避免桩处理函数丢消息或把消息送进 DLQ），ConsumerSpec 与处理函数由 T3、T5 写定（经 `wireCtx.mq` 构造 `mq.Consumer`）；多个任务共用的业务指标（配额拒绝、查询超时、查询并发拒绝）与调用方白名单鉴权器的计数 `iot_device_internal_calls_total`（拒绝序列按 `Series()` 预置）由 T1 的 `metrics.go` 定义并预置，后续任务只调用；其余业务指标由各任务在自己的 `internal/data/metrics_<domain>.go` 中用 `metrics.go` 的注册与预置辅助定义并预置（`preinit` 接受每个标签的取值、预置其笛卡尔积，多标签计数器同样适用；T6 为 `metrics_internal.go`）。
- **装配的接缝**：`wireCtx` 由 T1 一次给全第 16 节列出的依赖（业务池、查询池、内部池与平台池的 Transactor，envelope、对象存储客户端、NATS 连接、部门展开器、限流器、按租户的查询并发、clock、idgen 等），T2～T6 只在自己的 `register_*.go` 中取用，不修改 `wire.go` 与 `infra.go`。
- **全部表结构与 GORM 模型归 T1**：后续任务需要补充时按版本段新增迁移（T1 `20261207010000`～`20261207019999`，T2 `2026120702xxxx`，T3 `2026120703xxxx`，T4 `2026120704xxxx`，T5 `2026120705xxxx`，T6 `2026120706xxxx`），不修改已合入的迁移；模型只追加字段或方法，不改已有字段。
- **T8 后的增量迁移**遵循 PG-48，使用任务对应的 UTC 时间并在 `TestVersionSegment` 按完整文件名登记。T1 至 T6 的专用段保持原有范围。0096 新增 `20261216182500_expand_device_counts.sql`，迁移与应用的发布顺序见第 8.2.1 节。
- **接口与 mock 按子领域分文件**：T1 的 `biz/ports.go` 只放共享端口；各任务在 `biz/<domain>_ports.go` 定义自己的端口，mockgen 指令写在该文件中，生成 `mock/mock_<domain>.go`（`make gogen` 后无差异），不另建 `generate.go`。分组的文件统一以 `group` 打头（`group*.go`、`convert_group.go`、`register_group*.go`），与 T2 的 `device.go`、`device_*.go` 不重叠；内部接口的端口按方法分文件（T2 `internal_count_ports.go`，T6 `internal_{auth,targets,identity}_ports.go`）。
- **前置任务之间**：`.golangci.yml` 的 biz 禁止清单与 LAY-22 只由 P-D2 修改（一次加入四个包）；P-D4 与 P-D5 都可能修改 `pkg/go.mod`，后合入的一方先合入前者再整理依赖。
- **跨子领域的复用**：DSL 编译器（含 `group` 字段）与建设备的仓储方法归 T2，T4、T5、T6 直接使用（需要时只追加方法）；数据范围 SQL 归 T1。
- **允许的连带修改**（避免事后勘误）：后续任务的种子或迁移改变 T1 迁移测试的断言时，可以修改 `internal/data/data_integration_test.go` 中对应断言；任何任务可因引入工作区内已有模块（含 `protocol`，T2 起在非测试代码中使用）或测试依赖修改本模块的 `go.mod` / `go.sum`（只引入工作区已有依赖）。
- **组件的接缝**：T1 的 `components.go` 只装配共享组件（outbox relay、两个广播、`VerifyStreams`）；消费者、任务执行者与任务清理组件都由所属任务的 `register_*.go` 经 registers 钩子返回（T3、T5），任务清理所需的终态钩子因此与实现它的仓储在同一任务内。
- **覆盖率落点**：`server/`、`cmd/` 的变更行由模块内的装配集成测试覆盖；`test/integration/device` 在 `test` 模块，不计入 `services/device` 的 cover-diff，只用作场景验收。
- **api 模块**：proto、生成代码与事件样例全部在 0057 提交，实现任务不修改 api 模块；契约需要修正时另立改动记录。
- 每个任务一份改动记录、一个本地提交，提交前 `make ci`；有 data 改动时先 `make test-integration` 再 `cover-diff`；门禁中遇到无关的偶发失败另立改动记录修复（0056 的做法）。
- 跨服务配套（不在 device 任务内）：pki（P1）经 `ResolveDeviceIdentity` 核对设备并把证书指纹绑定到 `deviceId`（D-N-19）；connector 前置任务交付 `pkg/deviceclient`、吊销水位（含纠偏与兜底踢线）并保证 epoch 单调（D-N-1），以及连接时的证书指纹核对（D-N-23）；processor 产出 `STATUS` 事件，状态事件的发布权只授予 processor（D-N-21）；command、data 接入设备集合解析。

**遗留项处置**（0057 表头关联的 0021 遗留项）：

| 遗留项 | 处置 |
|---|---|
| L-05 `protocol` 的 alink、topic、签名包（协议 §2.5 测试向量与 fuzz），SDK 与模拟器按规范实现 | device 不需要签名包（设备签名的校验在 connector，ADR-0035），本设计不交付；移交 P2 connector 与 SDK 的前置任务，device 只交付 `protocol/identity`（P-D3），签名包复用其中的 ClientId 规则 |
| L-13 各服务 `DEKStore` 的 PG 实现 | T1 以 `pkg/dekstore` 落实（迁移、RLS、平台账号的只读策略），iam 的部分由 P-D1 完成 |
| L-14 iam 权限广播的部门展开 | T1（第 4 节组件说明、D18） |
| L-16 开发密钥指纹 | T1（第 11 节） |
| L-21 NATS 独立口令与授权 | T8（第 10 节） |
| L-26 演示设备种子 | T8（Q14） |
| L-33 服务设计文档 | 本设计 |

勘误（确认登记见改动记录 0060 §2.2，已经设计负责人确认）：P-D3（0060）实现时修正了第 5.5、5.8 节中未定义或需要随实现明确的文字，上文已改为实现后的有效行为：`dsl.Field` 增加 `Collection`（资源名的集合段）与 `Validate`（productKey、deviceName 等字符集校验），`Parse` 对 Schema 定义错误返回非 `*Error` 的错误，原 `Field` 无法表达第 5.5.2 节要求的 `value_invalid` 情形；`identity` 增加 `ValidateDeviceNamePrefix`、`MinProductKeyBytes` / `MaxProductKeyBytes` 与哨兵错误，`tag` 增加 `Error{Rule, Key, Message}`，前缀匹配需要比 `ValidateDeviceName` 更短的下限、biz 需要据此生成 `rule`；字节数与层数上限同时约束规范形式（第 5.5.4 节），规范形式在混用处补括号与空格，不这样约束就不能保证它是 `Parse` 的不动点；时间只接受 RFC 3339 `date-time` 的大写 `T`、`Z`、不接受闰秒，取值形式（枚举裸值、其余带引号）与 UUID 小写形式固定，使规范形式与 `FilterHash` 唯一；关键字按整词识别、只含空白等同空条件、`:` 与 `NOT (NOT …)` 的规范写法；`Compare.Field` 的示例由 `tag` 改为白名单中的 `tags`；版本串格式（第 5.5.7 节原文只给出比较规则，`+` 只用于分出构建元数据而不是段分隔符）与 `VersionKey` 编码字节。

勘误（确认登记见改动记录 0061 §2.2，已经设计负责人确认）：P-D4（0061）有以下与原文不同之处，上文已按实现修正。

- SeaweedFS 生命周期规则的实测结论不登记到 ADR-0013（已接受的 ADR 不得修改，AGENTS.md §2.2），改写入第 8.5 节与 `docs/ops/local-environment.md` 第 6.5 节；第 8.5 节与上表 P-D4 行删去「在 ADR-0013 的兼容性说明中登记」，P-D4 的文件归属以 `docs/ops/local-environment.md` 代替 `docs/adr/0013-*.md`。实测结论是「支持但本地 `weed server` 不执行」，不是原文假设的「不支持」；原文的「`make down -v` 清空」改为实际命令 `make clean-data CONFIRM=1`。
- P-D4 另修改了两处上表未列的测试文件，断言不变：`services/product/internal/data/product_test.go`（`TestRandomBase62` 对已删除的 product 副本的两处引用改为 `crypto.RandomBase62`、`crypto.Base62Alphabet`，否则无法编译）；`pkg/crypto/fuzz_test.go`（新增 `FuzzAppendBase62`）。
- 第 16 节 `pkg/oss` 的 API 摘要按实现补全：`Open` 返回 `Client`，对象操作在 `Client.Bucket` 返回的 bucket 句柄上执行，`Checker` 为 `Bucket.Checker`；对象键为 `Key` 类型，只能经 `TenantKey` / `CheckTenantKey` 得到；`PresignPut` 另签入 `x-amz-meta-*`；指标的 `result` 含 `not_found`，并给出耗时指标名。第 11 节 `oss` 配置补 `request_timeout`（默认 10s）与 `max_attempts`（默认 3），即第 13 节的 S3 超时与重试。

勘误（确认登记见改动记录 0062 §2.2，已经设计负责人确认）：P-D5（0062）交付的 `pkg/lro` 与第 16 节原先的接口形态有以下出入，第 16 节代码块与 ADR-0036 约定 1、4、5、6 已按实际 API 修订，T1、T5 以修订后的形态为契约：迁移改为 `SchemaUp(table, Roles) (string, error)`、`SchemaDown`、`Migration(version, table, Roles)`（形态同 `pkg/dekstore`，表名不超过 24 字节，另建两个租户内列表索引）；`NewRunner` 增加 NATS 连接参数；`RequestCancel` 增加请求者 `by`，目标或终态为成功、失败时同时返回 `ErrFinished`；`AfterTerminal` 返回 `error`（由框架计数）；`NewCleaner` 返回 `(*Cleaner, error)`，`Elector` 与 `Audit` 必填；`StoreOptions` 增加 `Service`（必填）、`Clock`、`IDs`、`Metrics`、`Logger`；`result` 不超过 64 KiB；收尾步骤中只能调用 `Succeed`（不给出结果同样进入 `pending_state`）。P-D5 另修改了上表未列的 `docs/standards/messaging-nats.md`（MQ-40 登记配置项 `outbox.priority_subjects` 与「只接受完整 subject」），以及本设计第 16 节、第 19 节与 ADR-0036 的上述描述。

勘误（确认登记见改动记录 0059 §2.2，已经设计负责人确认）：P-D2（0059）实现时明确了上表 P-D2 行与第 6.11 节中需要随实现确定的文字，上文已改为实现后的有效行为：`WithPageSizeLimits(def, max)` 是构造 `Codec` / `Pager` 时的选项（与 `WithMaxOffset` 同类），不是每次 `Resolve` 传入的参数，原文「按接口指定的选项」未写明这一点；页大小约定不同的接口（`ResolveDeviceTargets` 的 1000 / 1000）用同一签名密钥另建 Codec，令牌仍由条件摘要区分；新增导出符号 `listing.InvalidFilter`、`errorx.InvalidField`（三个公共包与 iam、product 的 `biz.InvalidField` 共用的字段错误构造）、`aip.ErrConflict`（`ExpectedRevision` 的 etag 不匹配错误，pkg 不能引用服务的 `biz.ErrConflict`）与 `Pager.Codec()`（键集游标需要底层 Codec）。

勘误（确认登记见改动记录 0063 §2.2，已经设计负责人确认）：T1（0063）实现时补全了以下原文未定义或与实现不一致的文字，上文已改为实现后的有效行为：第 11 节增加配置键 `db_platform`（平台池需要独立账号与口令，原文只写了平台池而没有它的连接配置），开发密钥指纹因此包含 `IOT_PG_PLATFORM_PASSWORD`，S3 开发凭据只登记 secret key（access key 不带 `secret` 标签，生产检查不覆盖它；第 11 节 `oss` 行同步），conf 测试的前缀检查另覆盖 `IOT_S3_DEVICE_`；第 11 节写明 `query.statement_timeout` 由查询池的 Transactor 在每个事务内以 `set_config(…, true)` 设置（原文未说明下发方式；查询池与业务池同一账号，L-24 的 `ALTER ROLE` 方案无法区分，连接启动参数经 PgBouncer 事务池时不可靠），`ratelimit.secret_devices.burst` 须 ≥ 500（否则超过 `burst` 台的批量查看必然被 `pkg/ratelimit` 拒绝）；第 19 节 T8 行补上 device serve 挂载 `pg_platform_password`（`db_platform` 必填、任务清理在 serve 内运行，与 iam 只由一次性服务注入平台连接不同）；`product_cache` 不直接使用 `productclient.Options`（其中含时钟与指标注册表等非配置字段，且字段名不能映射为配置键），只开放 `ttl`、`negative_ttl`、`refresh_rate` 三项；第 8.2 节写明 Go 迁移撤销应用账号对 `device`、`device_product_state` 的 `DELETE` 与 `TRUNCATE`；第 15 节与第 19 节 T1 行、「并行约束」的指标接缝写明 `iot_device_internal_calls_total` 与指标辅助也在 T1 的 `metrics.go`（调用方白名单鉴权器归 T1；`preinit` 预置多标签的笛卡尔积）；第 16 节 `wireCtx` 补上仓储构造所需的各池 `data`、`lro.NewStore` 所需的 outbox 写入器、`dekStore`、`metrics`、任务方法另校验设备权限码所需的 `authorizer` 与 `elector(key)`，`infra.go` 写明就绪检查不含对象存储。

勘误（确认登记见改动记录 0069 §2.2，已经设计负责人确认）：T7（0069）实现时修正了第 9.5 节第 4 条、D19 与上表 T7 行中和仓库现状不符的文字，上文已改为实现后的有效行为：iam biz 的两组夹具 `userAdminPerms`、`deptAdminPerms` 在 T7 之前已含 `device:*:*`（自定义角色用例需要覆盖 `device:*:read`），已经覆盖版本 3 模板新增的 device 权限，因此不追加权限、只更新注释，原文「同步追加」不需要执行；apigw 设计 §17 原先没有写出不可回放集合，T7 在其「新增后端时」一条中补上当前全集与人工确认要求，D10、§8.2 第 7 条按原计划改为当前全集，上表 T7 行的内容列同步修正。T7 另修改了上表 T7 行未列的文件：apigw 设计中按「只有 iam 一个后端」写的段落（§1 与其他服务的关系、§2 G1、§3 非目标表、§8.1 北向端点的路由数、§11 指标序列估算、附录 A G-N-1 的落地列）改为 iam、product、device 三个后端共 123 条路由；apigw 延迟预算 runbook `docs/ops/runbooks/apigw/iot-apigw-latency-budget-burn.md` 的常见原因、排查流程图与后端 gRPC 延迟查询加入 device。

勘误（确认登记见改动记录 0064 §2.2，已经设计负责人确认）：T2（0064）实现时修正了以下与实现不一致或原文未定义的文字，上文已改为实现后的有效行为：设备表 `FORCE ROW LEVEL SECURITY`，应用账号查询中只有 LEAKPROOF 的运算符能作为索引条件，`LIKE` 与 jsonb 的 `@>`、`?` 都不是——第 5.5.2 节 `device_name` 的前缀由 `LIKE … ESCAPE` 改为 `text_pattern_ops` 的 `~>=~` / `~<~` 范围比较（`display_name` 没有索引，保留 `LIKE`），表后增加「RLS 与索引条件」与 describe-exec 执行方式的说明；`department` 的 `=` 与 `activate_time` 的比较写明补 `IS NOT NULL`（第 5.5.3 节的二值语义原已要求）；第 8.2 节、第 8.6 节 `tags` 行与第 20 节 Q8 按 EXPLAIN 写明 GIN 在 D-N-27 落地前用不到、保留单列 GIN，附录 A 新增 D-N-27；第 8.6 节 `product_key + device_name` 由规划器在两个唯一或名称索引中选择，静态分组行由「成员索引驱动」改为成员索引驱动或按时间索引逐行探测、由规划器按选择度决定（EXPLAIN 中 50 台的小分组走前者，1 万台的分组走后者，计数均为成员索引驱动，小分组不扫描整个租户）；第 5.5.5 节「代价」写明请求自身的截止或取消不计入 `iot_device_query_timeouts_total`；第 5.4 节写明标签错误的 metadata 形式（`field.<消息>.tags[.<键>]` = rule）；第 15 节写明 `iot_device_devices_created_total`、`iot_device_devices_deleted_total`、`iot_device_secret_operations_total`、`iot_device_filter_rejections_total` 在 T2 的 `metrics_device.go`，`data.NewDeviceMetrics` 可重复调用供 T3、T5 计数同一指标；状态事件处理属于 T3（T2 时还没有 `device-status`），第 13 节、第 17 节与本节 T2、T3 行的慢查询隔离验收把「状态事件处理不超时」移到 T3，T2 验收建设备与启停不超时。

勘误（确认登记见改动记录 0065 §2.2，已经设计负责人确认）：T3（0065）实现时补全了以下原文未定义的文字，并有一处超出本节 T3 行的文件归属，上文已改为实现后的有效行为：第 6.5 节新增「输入校验」一条（ce-type、租户一致、`aggregate_type`、`aggregate_id`、载荷 `product_key` 与 `ce-time` 的校验与去向；产品状态行不存在时以载荷的 `product_key` 建带墓碑的新行，原文没有说明新行的 `product_key` 从何而来）；第 6.5 节的核实在按产品 ID 返回 `PRODUCT_NOT_FOUND` 后再按载荷的 `product_key` 绕过缓存核实一次，仍属于存活的产品时计为 `unverified` 进 DLQ（防止伪造事件以随机产品 ID 抢占在用产品的 `product_key`），时序图与第 14 节 STRIDE「T」的缓解同步修改；第 6.1 节加锁顺序表与第 6.5 节时序图写明 `device-dom-product` 对整批设备所在的分组一次排序加锁（原文按单台设备排序，两个批次之间可能因分组顺序死锁）；第 6.6 节时序图的校验步骤改为 ce-type 不符时 ack 并计为 `skipped`（MQ-51），type、租户与字段非法时计为 `invalid`（原文写 ce-type 不符也按 Permanent 处理）；第 6.6 节写明字段校验计为 `invalid`（含 `reason` 中的 NUL）、重复事件计为 `stale`、激活时间的写入不改 `updated_at` / `updated_by`、写入主体为 `system:device`；第 15 节写明 `iot_device_product_deletions_total{result="retry"}` 覆盖 product 与 PostgreSQL 的暂时失败、格式非法的事件不计入，`iot_device_status_events_total` 的 `invalid` 含字段非法。文件归属之外：T2 的 `internal/biz/device_usecase.go` 中 `deleteLocked` 改为只返回 `error`（原先另返回删除后的设备，`DeleteDevice` 与产品墓碑清理两处调用都不使用，golangci-lint 的 unparam 报告未使用的返回值），只改签名与两处调用，行为不变。

勘误（确认登记见改动记录 0066 §2.2，已经设计负责人确认）：T4（0066）实现时补全了以下原文未定义的文字，上文已改为实现后的有效行为：第 9.3 节 `ListDeviceGroupsRequest` 写明默认排序 `create_time desc`、`type` 的取值为枚举名、`device` 只支持 `= "devices/{id}"`（其他写法为 `INVALID_ARGUMENT`）且多个 `device` 条件取交集；第 9.6 节 `DEVICE_GROUP_TYPE_MISMATCH` 写明创建时没有 `device_group`、`type` 取枚举名；第 5.6 节写明删除分组时 `member_count` 归零并扣减分组数，修改动态条件以规范形式是否变化判定（同义写法幂等返回，不要求全部范围）；本节 T4 行的 `internal/data/metrics_group.go` 标为「如需」：第 15 节没有分组专属的指标，动态分组被拒的条件计入 T2 的 `iot_device_filter_rejections_total`，成员上限与分组数的拒绝计入 T1 的 `iot_device_quota_rejections_total`，T4 不新建该文件；第 12 节「PG 连接」行写明分组的读取与列表（含 `device` 过滤时读取设备归属）使用业务池（原文业务池只列点查询与写操作，没有说明分组列表用哪个池；分组每租户 ≤ 1000 行，属于租户内的小查询，不占查询池与按租户的查询名额）。

勘误（确认登记见改动记录 0067 §2.2，已经设计负责人确认）：T5（0067）实现时修正了以下与实现不一致或原文未定义的文字，上文已改为实现后的有效行为：`pkg/lro` 的步骤没有提交后钩子，导入源文件不在首步事务提交后的同一次处理中删除，而是由下一步（step 1 或收尾步骤）在事务外的 `Prepare` 中幂等删除（失败只记日志，`iot_oss_requests_total` 计数，由生命周期兜底）——第 6.8 节时序图与第 8.5 节上传对象一行已改；首步判定文件整体不合法时任务直接失败、没有后续步骤，源文件与删除失败的源文件一样由生命周期删除，第 8.5 节「依赖生命周期删除的对象」已补上；第 15 节写明导入的 `iot_device_devices_created_total{source="import"}` 与任务的三个指标在 `AfterTerminal` 中按任务一次记录。

勘误（确认登记见改动记录 0068 §2.2，已经设计负责人确认）：T6（0068）实现时修正了以下与实现不一致或原文未定义的文字，并有超出本节 T6 行文件归属的修改，上文已改为实现后的有效行为：第 6.11 节时序图把按租户的并发名额移到解析 DSL、校验令牌与展开部门之后、进入查询池之前（与 T2 的 `ListDevices` 相同，iam 展开的耗时不占名额；原图把名额画在最前）；第 6.11 节写明令牌摘要的组成（租户、目标种类与规范形式、范围快照）与各目标的位置编码、`device_names` 的 `product_key` 按本租户的产品状态行解析、墓碑产品下未删除的设备照常返回（原文只写了产品不存在或属于他租户时全部剔除，没有说明墓碑产品）、动态分组保存的条件无法解析时返回 `INTERNAL`；第 6.11 节「键集」一条把静态分组改为按成员的 `device_id` 键集、计划见第 8.6 节（原文写死复用成员表的唯一索引，与第 8.6 节的 EXPLAIN 结论不一致）；第 6.12 节时序图补上 `DEPARTMENT_AND_BELOW` 快照经 iam 展开部门一步，第 13 节「iam 不可用」一行的例外由只有设备集合解析改为设备集合解析与设备身份（设备身份同样要展开快照才能判定可见性）；第 6.7 节写明 product 不可用时认证上下文与设备身份原样返回 `UNAVAILABLE`；第 8.6 节按 EXPLAIN 修改静态分组目标一行（成员几乎都属于同一分组时规划器改用 `idx_device_group_member_tenant_id_device_id` 的同序范围扫描），新增 `device_ids` / `device_names` 一行，表头写明 `ResolveDeviceTargets` 的结果在 0068；第 17 节延迟测量一行补上设备身份。文件归属之外：T1 的数据范围 SQL `internal/data/scope.go` 中 `scopeCondition` 的判定顺序改为与 `authz.ScopeFilter.Allows` 一致，先判部门集合为空（`FALSE`）再判未展开——没有部门的「本部门及下级」（`department_ids` 可空，`iamclient.OrgExpander` 对空部门集合原样返回、`IncludeSubOrgs` 仍为 true）原先被当作未展开的编程错误返回 `INTERNAL`，设备集合解析、`ListDevices` 与导出都受影响，现为空集；其单测 `internal/data/scope_test.go` 的展开替身随之与真实展开器一致并追加该情形。T2 的单测 `internal/service/internal_test.go` 中 `NewInternalService` 的调用随构造函数追加的依赖改为传入 `nil`，并删除「其余方法返回 UNIMPLEMENTED」的断言（三个方法已实现），计数用例的断言不变；`internal/data/metrics_internal_test.go` 是 T6 指标文件的单测（T6 行只列出 `metrics_internal.go`）。

### 19.2 P2

P2 拆为六个任务（DR = device revision）。改动记录编号在各任务开工时按顺序取得；proto 已随 0118 定稿，实现任务不修改契约。

生成代码（`make proto`）合入时，同一次提交须包含下列修改，否则对应的单元测试失败；此后 `DebugDevice` 返回 `UNIMPLEMENTED`，直到 DR-3 合入：

| 服务 | 修改 | 对应的测试 |
|---|---|---|
| device | 错误哨兵 `DEVICE_DEBUG_TOPIC_NOT_ALLOWED` 与中英文消息模板 | `TestErrorsMatchProto` |
| iam | 菜单操作「在线调试」、`catalog_version` 与摘要、目录用例（第 9.5 节） | `TestMenusReconcileWithProto`、`TestDeviceCatalog` |
| apigw | device 的路由数 29 → 30 与合计、OpenAPI 的操作数（apigw 设计附录 B，GW-P2-9） | `TestBackendRoutes`、接口文档测试 |

```mermaid
flowchart LR
  D["0118 设计与契约"] --> R1["DR-1 读取契约与调用方白名单"]
  D --> R2["DR-2 device-status 真实流量参数与告警"]
  D --> R3["DR-3 在线调试注入"]
  D --> R4["DR-4 任务状态推送接入"]
  T1["T2-1 pkg/mq"] --> R3
  T6["T2-6 pkg/productclient"] --> R3
  T18["T2-18 pkg/audit"] --> R3
  T17["T2-17 NATS 授权"] --> R3
  T9["T2-9 pkg/lro 推送"] --> R4
  T17 --> R4
  R3 --> R5["DR-5 调试注入 e2e"]
  EXT["processor PR-5、data DA-5、<br/>data-api、push、command"] --> R5
  R2 --> R6["DR-6 D-N-16 压测判定"]
  SIM["SIM-6 压测环境与场景"] --> R6
  R1 --> UP["connector C9、command C3、push PU-7"]
  R4 --> PU8["push PU-8（任务推送 e2e）"]
  R1 --> PU8
```

| 任务 | 依赖 | 内容 | 主要文件 | 验收 |
|---|---|---|---|---|
| DR-1 读取契约与调用方白名单 | 0118 | `DeviceConnectivity.epoch` 从仓储带出并返回；`ResolveDeviceTargets` 的全部目标都返回 `device_name`，与 `device_id` 同一次读取；`internal.callers` 默认值为 `connector` 增加 `device:deviceTarget:resolve`、增加 `push`；`total_size` 契约的集成测试。`commanddev1`、`pushdev1` 的公钥随密钥对的生成由 command C1、push PU-7 登记到 `configs/device.yaml`，两者只核对本任务写好的白名单 | `internal/{biz,data,service}` 的连接状态与转换；`internal/biz/internal_targets_ports.go`（`DeviceTarget` 增加名称）、`internal/data/internal_targets.go`（读取的列与扫描）、`internal/service/internal_targets.go`；`conf/conf.go`、`configs/device.yaml` | 第 17 节「读取契约」「内部接口」两行；Get、List、Update、Enable、Disable、Reset 返回的 `connectivity` 都带 `epoch` |
| DR-2 `device-status` 真实流量参数与告警 | 0118 | 每分区并发 2、MaxAckPending 512、业务池默认 24（代码默认值与 `configs/device.yaml`）；指标增加 `state` 标签；`IotDeviceStatusStaleSpike` 的新条件与规则测试；看板；runbook：`stale-spike`（区分 epoch 回退、DLQ 重放与积压重投，逐台处理已存 epoch 异常偏大的步骤）、`status-consumer-lag-high`、`auth-context-burst`、`internal-calls-burst`；登记 observability 规范的指标标签 | `server/register_consumers.go`、`conf/conf.go`、`internal/data/metrics_connectivity.go`、`internal/biz/connectivity*.go`；`deploy/observability`、`docs/ops/runbooks/device` | 第 17 节「状态落库」「告警规则」两行；连接合计与第 12 节一致；runbook 的逐台处理在本机全栈执行一次：写入超大 epoch 后设备保持旧状态，按步骤处理后恢复在线 |
| DR-3 在线调试注入 | T2-1、T2-6、T2-17、T2-18 | 第 6.13 节全部内容：`DebugDevice`、Topic 判定、信封与发布、审计、限流配置 `ratelimit.debug`、`VerifyStreams` 增加 UPLINK；集成测试的鉴权矩阵追加该方法；经 apigw 完整处理链到达 device 的用例；看板 | 第 16 节 P2 文件表 | 第 17 节调试注入相关的 biz、data、service 各行与「NATS 授权」行；`make smoke` 通过；NATS 日志中 device 连接没有 `Permissions Violation`；UPLINK 流缺少 `.sim` subject 时启动失败 |
| DR-4 任务状态推送接入 | T2-9、T2-17 | `register_task.go` 传入 `Publisher` 与 `Collections`；推送失败的看板面板 | `server/register_task.go` | 第 17 节「任务状态推送」行；提交到收到消息 < 1 秒（集成测试以 eventually 等待，不用固定时长判断） |
| DR-5 调试注入 e2e | DR-3；processor、data（writer 与 api）、push 可用；反例需要 command | `test/e2e/device_debug_test.go` | `test/e2e` | G11 全部；对应 D-N-2 的验收与反例 |
| DR-6 D-N-16 压测判定 | DR-2、SIM-6 | 按第 12 节执行 `p2-reconnect-storm`，记录判定项与数据，回填第 12 节的实测列。不通过时按第 12 节的次序调整；需要批量写入时在本任务内实现并重新压测 | 改动记录、第 12 节；需要时 `internal/{biz,data,service}` 的连接状态 | 第 12 节的判定表全部满足；G12 |

- **并行**：DR-1、DR-2、DR-3、DR-4 互不依赖；DR-2 与 DR-3 都修改 `conf.go` 与 `configs/device.yaml`，后合入的一方先合入前者。
- **对其他服务的先后**：DR-1 与 DR-2 不依赖任何共享库任务，最先开工。DR-1 必须先于 command C3（下发流程）与 connector C9，两者用 `device_name` 组装下行 Topic 与会话键，为空时下发、会话查询与踢线都失败；也先于 push PU-7 与 PU-8（调用方白名单）。DR-2 先于任何 10 万连接的压测；DR-3 可以在 processor 之前合入，此时注入成功但没有处理结果（第 18 节）。
- **共享库任务不在本表**：T2-1、T2-6、T2-9、T2-17、T2-18 由共享契约第 16 节安排。T2-17 须包含第 10 节的 device 用例表。
- 每个任务一份改动记录、一个本地提交，提交前 `make ci`；有 data 改动时先 `make test-integration` 再 `cover-diff`。

## 20. 开放问题

| 编号 | 问题 | 结论 / 建议 | 状态 | 负责人 |
|---|---|---|---|---|
| Q1 | MQ-19 新增第四项受控例外 `dom.device.device.changed`；认证上下文把明文 `deviceSecret` 交给 connector | 按 ADR-0035 采纳：connector 必须持有密钥才能校验 HMAC 与派生 PSK（协议 §2.4、§2.9），热路径不能同步调用 device；广播只用于失效，踢线走 durable | 已决定：采用 ADR-0035（2026-12-19 接受） | 仓库所有者 |
| Q2 | 长任务框架 `pkg/lro`、平台通用的 `TaskStep` 与 `iot-exports` 的键布局 | 按 ADR-0036 采纳，iam 用户导入（P4）、data 的 DLQ 批量重放（P2）与异步导出（后续阶段）复用 | 已决定：采用 ADR-0036（2026-12-22 接受） | 仓库所有者 |
| Q3 | `deviceSecret` 在创建响应中返回明文（`CreateDevice` 因此不可回放），与 product「创建不返回、只经查看获取」不同 | 建议采纳：协议 §2.1 与 SEC-25 要求创建时返回一次；产线自动化（APP 主体）需要在创建时拿到密钥；只有返回明文密钥或预签名 URL 的 8 个方法不可回放，资源本身不含密钥与 URL。代价是 `CreateDevice` 需要 api-linter 豁免 | 待评审 | 仓库所有者 |
| Q4 | 规则写入影子期望值依赖 P4 的影子 | 采用完整影子随 P4 交付的方案。P3 目录不含该动作，发布时按未知动作拒绝，不提前提供孤立的 desired 写接口，见 [P3 设计](p3.md)。P4 的动作 `write_shadow` 见[设备数据与文件](p4-device-ops.md)第 5.8 节 | 已定：随 P4 交付 | device、rule |
| Q5 | `deviceName` 删除后可复用，与 ADR-0034「业务键删除后不复用」的原则不同 | 建议采纳：`deviceName` 不用于定位租户（路由键是 `productKey`），凭证、令牌与证书都绑定 `deviceId`，旧设备的凭据不能冒充新设备（D2）；客户的常见操作是「删除后重建同名设备」 | 待评审 | device 设计者 |
| Q6 | 只用 X.509 认证的产品下的设备是否生成 `deviceSecret` | 建议统一生成：PSK 由它派生，产品以后增加认证方式时不必补发 | 待评审 | device 设计者 |
| Q7 | 设备证书指纹的归属与 pki 签发时的设备校验 | 已定：指纹由 pki 存储并绑定 `deviceId`（不在 device）；pki 签发前经 0057 冻结的 `ResolveDeviceIdentity` 核对设备并取得 `deviceId`（第 6.12 节），落地与验收见 D-N-19 | 已定（契约在 0057 冻结，pki 设计据此实现） | device 设计者、pki 设计者 |
| Q8 | 设备标签 `tags` 的检索用什么索引 | 已定：不建索引（ADR-0038）。`@>`（`jsonb_contains`）与 `?`（`jsonb_exists`）不是 LEAKPROOF，应用账号在 FORCE RLS 下任何形式的 GIN 都不能作为索引条件（改动记录 0064 第 2.3 节的 EXPLAIN），平台不为内置函数加 LEAKPROOF；`tags` 条件在租户内过滤（100 万设备的大租户上，常见标签的列表亚毫秒，稀有标签的列表约 40ms、计数约 130ms），受 3s 语句超时与按租户的查询并发约束。T1 建立的 `idx_device_tags` 由 0073 删除。P5 压测不满足时按 ADR-0038 的复审条件重新评估 | 已定 | 仓库所有者 |
| Q9 | 应用主体可以重置密钥、不能查看密钥 | 建议采纳：产线需要「丢失响应后重置」；查看会静默暴露存量设备的密钥，只给用户主体（第 9.4 节） | 待评审 | 仓库所有者 |
| Q10 | 设备上报的标签与用户标签是否同一命名空间 | 建议分开（D10）；设备上报标签的 DSL 字段为 `reported_tags.<key>`（与用户标签 `tags.<key>` 对应），P4 实现 `deviceinfo/*` 时启用，见[设备数据与文件](p4-device-ops.md)第 5.7 节 | P4 设计已给出，实现待 P4 | device 设计者 |
| Q11 | `ListDevices.total_size` 只数到 100000 并给出截断标志，与 iam、product 的精确 `total_size` 不同 | 建议采纳：设备表是大表，精确计数代价不可控（PG-37、PG-40）；控制台显示「100000+」 | 待评审 | device 设计者 |
| Q12 | 导入导出只支持 CSV | 建议只做 CSV。P4 设计评估后不引入 XLSX（D-N-14） | 待评审 | 仓库所有者 |
| Q13 | `iot_device` 的复制方式（PG-70 推荐核心服务开启 quorum 同步复制） | 建议 P5 的 HA 部署对 `iot_device` 开启；异步复制下主库切换可能丢失最近的设备注册与凭证重置（凭证重置丢失会使设备用旧密钥仍能认证，runbook 要求切换后核对最近的重置审计） | 待 P5 | 运维 |
| Q14 | 演示设备种子（L-26） | `make seed` 在产品发布后以演示管理员经 apigw 幂等创建 `pump-001`、`pump-002`。仅 `DEVICE_SEED_EXPORT=1 make seed` 批量查看并写入 `tmp/` 下 0600 文件，用完即删 | 已实现（0075） | T8 实现者 |
| Q15 | `SELF` 数据范围（`created_by = $creator`）与 `state=STATE_INACTIVE` / `STATE_DISABLED` 在大租户上没有专用索引 | 建议 P1 不建：设备表已有 6 个索引（PG-35），这些查询受 3s 语句超时与按租户的查询并发约束，超时返回 `TIMEOUT`；P5 压测若显示常见，再评估 `(tenant_id, created_by)` 部分索引或替换现有索引 | 待 P5 | device 设计者 |
| Q16 | 应用主体（AK/SK）能否调用在线调试注入 | 允许：接入方的自动化测试需要它；模拟数据不写入、不改变指令与设备状态，另受权限码、限流与审计约束。接口发布后再收窄为只允许用户属于不兼容变更 | 已决定（0123） | 仓库所有者 |
| Q17 | 禁用的设备能否注入 | 拒绝（`DEVICE_DISABLED`）：禁用的设备不能产生真实上行，与真实路径一致；需要调试时先启用。放开是兼容的，可以以后调整 | 已决定（0123） | device 设计者 |
| Q18 | 注入报文的上限 64 KiB 低于真实上行的 256 KiB | 采纳：调试报文通常几 KiB，超过 64 KiB 的真实上报可以用 simulator 或真机验证；放宽是兼容的 | 已决定（0123） | device 设计者 |
| Q19 | 在线调试是否同时支持模拟下行 | 不做：command 的单设备指令已能向真机下发并给出结果；模拟设备行为由 simulator 提供 | 已决定（0123） | 仓库所有者 |
| Q20 | 注入触发的脚本执行是否与真实上行分开熔断 | 不分开（第 14 节已知缺口）：真实设备上报同样的报文也会触发熔断；product 的调试运行可以在不影响熔断的情况下先发现这类报文。分开需要在 script-runner 的请求中增加模拟标记、单独计数，并由 processor 把模拟与真实报文分批调用；都是兼容新增，可以以后加入 | 已决定（0123） | 仓库所有者 |

## 21. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-12-07 | — | 待评审 | 初稿（改动记录 0057） |
| 2026-12-11 | 第 1 轮六视角评审（需求、API 契约、数据、事件、安全、可实施性） | 修订后待第 2 轮评审 | 70 条发现（2 个 blocker、30 个 major、38 个 minor），合并重复后为 53 项；64 条采纳、6 条部分采纳、0 条不采纳，逐条处理见 0057 第 2.2 节。主要修改：导入导出任务按创建者隔离、下载地址改由写审计的专用方法签发（任务资源不含 URL，不可回放的方法降为 8 个）；吊销水位与按 `(device_id, revision)` 判断新旧，广播丢失与同名重建不再削弱吊销；激活时间与合并结果解耦；统一加锁顺序并维护 `member_count`，状态事务先锁设备行；导出改为分片的多步事务、`pkg/lro` 去掉流式步骤并增加终态钩子；任务清理的平台账号只读；DSL 字段与取值跟资源字段一致；新增 `ResolveDeviceIdentity`（pki）与设备名列表目标；连接池与消费者并发预算、MaxDeliver 与可容忍故障时长；密钥操作按设备数限额、上传地址限流与配额、查询并发限制；任务拆分增加 P-D5、product 计数切换移到 T8，编号顺延到 0070 |
| 2026-12-11 | 第 2 轮六视角评审（同上） | 修订后待所有者决定 | 49 条发现（1 个 blocker、20 个 major、28 个 minor），合并重复后为 42 项；46 条采纳、3 条部分采纳、0 条不采纳，逐条处理见 0057 第 2.2 节第 2 条。主要修改：导入的取消与可预期失败经 `pkg/lro` 的收尾步骤写出明细后再进入终态，`pkg/lro` 补齐 `NewStore`、`AfterTerminal`、`Finish` 与任务字段，清理组件改由 T5 构造；吊销水位按 `device_id` 存键并可由权威结果纠偏，`connector-dom-device` MaxDeliver 20 并有不依赖它的兜底踢线，relay 优先发布 `access_revoked`；X.509 连接时的指纹核对与证书轮换分别登记 D-N-23、D-N-24，分组与属性变化通知登记 D-N-25；`state` 改为半连接编译；昂贵查询增加按副本合计的上限；标签合计 ≤ 4 KiB 使 500 台的响应有上界；查看密钥拒绝代租户主体，任务方法另校验设备权限码，动态分组条件的修改与分组删除只允许 `ALL`；上传绑定签发者、每日导出配额、独立的 S3 身份与 NATS 共用口令的 durable / leader 键拒绝；导出首步固化条件；5 个方法补 `request_id`；T8 预建 TASKS 与 EVENTS |
| 2026-12-12 | 第 3 轮定向复核（针对第 2 轮修正） | 修订后待所有者决定 | 12 条发现（均为 major），合并重复后为 9 项，全部采纳，逐条处理见 0057 第 2.2 节第 3 条。主要修改：范围查询改用独立的查询池（池满时按到达顺序等待），只保留按租户的并发上限，去掉每副本合计 4 个的总名额，导出的读取走导出 durable 的连接预算，`ResolveDeviceTargets` 的调用方超时改为 5s，并发计数由 device 自建（指标 `iot_device_query_rejections_total`）；收尾步骤不检查取消标记、`pending_state` 写入后不再改变，取消时框架不调用 `Apply`，剩余 pending 行由收尾计为 `NOT_PROCESSED`；outbox 的优先探测增加 `(subject, id)` 部分索引并同步 MQ-40、MQ-43 与指标表；生产存储的生命周期登记 D-N-26；`wireCtx` 字段与共享指标的归属补全；分组服务、部门错误原因与 PG 规范示例、iam 第 14 节的剩余风险与设计一致 |
| 2026-12-24 | — | 待评审 | P2 修订（改动记录 0118）：G11～G13、D25～D28、第 6.13、6.14、19.2 节，以及第 10、12 节的消费参数 |
| 2026-12-24 | P2 部分第 1 轮评审 | 需修改后再评审 | 共 4 条发现，全部修正，处理结果见改动记录 [0118](../0118-device-p2-revision-design.md) 第 2.2 节 |

## 附录 A 遗留事项（本设计新增，D-N-xx）

| 编号 | 事项 | 落地与验收 |
|---|---|---|
| D-N-1 | connector 接入认证上下文：`pkg/deviceclient`（按 `(pk, dn)` 的缓存、按 `(device_id, revision)` 的已观测值、`device.changed` 广播失效、重连时标记待复核并限速回源、负缓存与 `CHANGE_CREATED`、签名或 PSK 握手失败时限速回源复核；正缓存、负缓存与已观测表为有界 LRU，负缓存只接收存在的 `productKey`，ADR-0035 约定 3）；durable `connector-dom-device`（DeliverNew，MaxDeliver 20，进入 DLQ 时发 critical 告警并按 runbook 立即重放，ADR-0035 约定 4）：先写吊销水位（按 `device_id` 存键并带租户段，与会话键同 slot，TTL 不短于令牌最长有效期加认证缓存 TTL），经 `WAITAOF` 持久化后再踢线；只踢 `device_id` 相同且 `revision` 更小的会话；写会话的 Lua 中按上下文的 `device_id` 比较水位并读取代标记（含 HTTP / CoAP 换取令牌：比较通过后才签发令牌，令牌的签发 `revision` 与代号取自这次比较）；回源的权威结果仍低于水位时以权威结果为准、下调水位并计数告警；在线会话按缓存 TTL 主动回源复核，发现禁用、凭证变化、`device_id` 变化或已删除即断开；代标记缺失或被覆盖（Valkey 数据丢失、durable 缺口、进入 DLQ）时条目先回源、令牌失效；HTTP / CoAP 令牌绑定 `deviceId`、`credential_revision`、签发时的 `revision` 与代号；会话 epoch 按 ADR-0020 落地约定 4 生成，Valkey 数据丢失后仍单调；明文只在正缓存条目中，不进入日志与 core dump（ADR-0035 约定 6）；device 的 `principal_token.keys` 登记 connector 的 kid（开发环境 `connectordev1` 已由 T1 登记）；connector 改用独立 NATS 口令，共用授权拒绝 `connector-dom-device` 与 `iot.node.*.ctl`（ADR-0035 约定 7），并在 MQ 消费者表中登记 | P2 connector 前置任务。验收：禁用、重置密钥、删除后 5 秒内设备被踢且不能重新上线，包括某个副本漏收 `device.changed` 广播、条目处于待复核状态时（不能在其他副本用旧上下文或旧令牌重新认证）；删除后同名重建：新设备立即可以上线、不计 revision 回退告警，删除广播丢失时旧密钥被拒；删除、重建同名设备、禁用新设备三步都发生在缓存 TTL 内时，旧上下文被拒；重置后旧令牌被拒；水位高于权威 revision（伪造超大 revision 的 `access_revoked`、主库回退）时设备在一次回源后可以上线并产生告警；connector 的 Valkey 不可用 5 分钟后恢复，期间的禁用仍然生效（`connector-dom-device` 的重投或在线会话的主动复核）；Valkey 清空后新会话的状态事件不被判为过期；同名设备删除后重建并上线，再重投旧设备的 `access_revoked`，新会话不被踢；durable 停止且广播被丢弃时，已建立的会话在一个 TTL 内被踢；删除代标记或删除 durable 后重启，漏收广播的副本不能用旧上下文或旧令牌上线；`appendonly no` 时消费者不 ack；禁用后再启用，禁用前签发的令牌被拒；随机 `deviceName` 下负缓存不超过上限；`make smoke` 中共用口令用户拉取或 ack `connector-dom-device`、发布 `iot.node.x.ctl` 都被拒。P2 设计见 [connector 设计](connector.md) 第 6.2.2、6.4、6.5 节（0101），随 C4、C6 实现 |
| D-N-2 | 在线调试注入：device 向调试注入专用的 `iot.up.{p}.sim`（`mq.UplinkSimSubject`）发布 `UplinkEnvelope{simulated=true}`（分区用 `mq.Partition`，device 作为 mid 的源头，`node`、`connection_id` 为空，`epoch` 为 0），单独权限码 `device:device:debug`、审计；NATS 授权加 `iot.up.*.sim`，不授予真实上行 `iot.up.*`。processor 按 subject 决定模拟语义：`.sim` 上的信封一律按模拟处理、只接受 `PUBLISH`，非 `.sim` 上 `simulated = true` 的信封丢弃，因此 device 凭据泄露时不能伪造真实上行与连接事件。可注入的 Topic：`thing/property/post`、`thing/event/{eid}/post`、`thing/batch/post`、`thing/model/up_raw` 与设备有 `pub` 权限的自定义 Topic，其他 Topic 的模拟信封由 processor 记 `MessageTrace(code = 403)` 后丢弃。模拟信封上的 `thing/model/up_raw` 只接受请求元素（属性、事件、批量上报），解码出的应答元素按 403 丢弃，不产出 REPLY 与派生的 PROPERTY，因此注入不能改变真实指令的状态；command 遇到 `simulated = true` 的应答与送达事件也直接 ack。模拟事件照常校验与标准化、进 `msg_log` 与实时推送，但不写设备时序库与最新值，不发系统应答（`docs/design/data-plane.md` §5.13） | P2（processor 之后）。验收：注入的上报经 processor 产出 `simulated=true` 的事件，不触发实时规则，不写入 TDengine 设备库与最新值；反例：注入的 `up_raw` 解码出应答元素时结果为 403，对应指令状态不变，`iot.rpc.reply.{mid}` 没有发布。设计见第 6.13 节，随 DR-3、DR-5 实现；「不触发实时规则」由 D-N-28 在 P3 验收 |
| D-N-3 | 任务状态变化推送到 push（API-73）：`pkg/lro` 在终态与进度变化时经 `mq.RealtimeSubject` 发布 | P2（随 push 实现）。验收：任务进度变化或进入终态后，push 的订阅方在 5 秒内收到对应的实时消息（经 `mq.RealtimeSubject`），e2e 以 WebSocket / SSE 客户端断言，不调用 `Get*Task` 轮询。协议、授权与验收任务见 [push 设计](push.md) §5.2、§5.3 与第 19 节 PU-8；device 的接入点见第 6.14 节，随 T2-9、DR-4 实现 |
| D-N-4 | 设备上报标签（协议 §7.3 `deviceinfo/update`、`delete`）：新增 `reported_tags` 列与 DSL 字段 `reported_tags.<key>`，`sys_` 写入返回 460；processor 的 `req.tag` 路由与 device 的消费者 | P4，设计见[设备数据与文件](p4-device-ops.md)第 5.7 节。验收：设备上报不改变用户标签；协议 §7.3 的每条规则一个用例 |
| D-N-5 | 删除后的跨服务清理，设计见[清理与注销](p4-purge.md)：device 按 ≤ 500 台一批发出 `purge_requested`，各服务（data、command、alarm、rule、pki、ota）经 `ResolvePurge` 核实后清理并回执，核实不通过时不清理并告警；**历史数据**：批次循环取 `deleted_at` 非空、`purge_id` 为空的设备行，P1～P3 删除的设备由同一循环补清（这些设备的 `device.deleted` 早已超过 DOMAIN 流 7 天的保留期）；清理完成 30 天后物理删除设备行；租户注销时清理该租户全部设备；产品清理等待「设备全部删除」的超时与挂起（P-N-11 的输入：`CountProductDevices` 只计未删除设备）。在此之前软删除行不物理删除（增长上界与监控见第 12 节；表膨胀明显时的临时处置写入 runbook：只能在确认下游没有该设备的数据后人工清理） | P4。验收：注销级联清理（含 TDengine 子表）；P4 上线前删除的设备，其 TDengine 子表与离线队列被清理；伪造的 `device.deleted`（设备仍存在）不触发清理；回执超时告警 |
| D-N-6 | `firmware_version` 字段：device 消费 ota 的模块变化记录，写入默认模块版本与 `fw_version_key`（`dsl.VersionKey`），建索引，DSL 去掉 `field_unavailable`。只支持默认模块 | P4，见 [OTA 设计](ota.md)第 6.10 节，任务 OT-10。验收：第 5.5.7 节的版本序用例在 SQL 上成立 |
| D-N-7 | 网关子设备的归属、`topo/*`、子设备动态注册与生命周期通知，见[网关与子设备](p4-gateway.md)第 5.1～5.4、5.10 节，任务 GW-2～GW-4。归属存于设备行，不建拓扑表，通知由 device 发送（[ADR-0055](../adr/0055-gateway-topology-and-sub-sessions.md)）；登录时比较吊销水位，子设备被吊销时只注销子设备会话、不断开网关（ADR-0035 约定 4） | P4。验收：协议第 9 章的每条规则一个用例；子设备被禁用、重置密钥、删除后，子设备会话被注销、网关保持在线，漏收广播的副本拒绝用旧上下文登录 |
| D-N-8 | 设备影子：文档上限、version 乐观锁、delta、上线后 5 秒补发（依赖 `pkg/downlink`、`pkg/session`）。规则写入沿用同一版本检查 | P4，设计见[设备数据与文件](p4-device-ops.md)第 5.1～5.3、5.8 节与 [ADR-0060](../adr/0060-device-shadow-storage-and-delivery.md)。验收覆盖协议第 6 章和规则动作。P3 验证拒绝提前发布 |
| D-N-9 | 远程配置（`iot-files`、`config/get` 与 `config/push`，推送经 command Jobs）、设备文件上传（init / complete / abort）、MQTT 分片下载授权文件 | P4，设计见[设备数据与文件](p4-device-ops.md)第 5.4～5.6 节。验收：协议 §7.1、§7.5、§8.5 的用例 |
| D-N-10 | 动态注册（HTTPS 与 MQTT）：格式校验、注册限速（每产品 10 次/秒、每来源 IP 5 次/分钟）、`et` 窗口与 nonce 15 分钟去重（Valkey，新增 ACL 用户 `device` 与前缀 `iot:rl:device:*`、`iot:nonce:device:*`）在调用 `VerifyProductSignature` 之前完成；`valid=false` → 6603、`DISABLED` → 6600、已激活 → 6601（新增 reason `DEVICE_ALREADY_ACTIVATED`）；每次注册重新生成密钥；激活前重复注册的审计与告警（指标不按 `dn` 区分）；免预注册受产品设备数配额约束（P-N-12）。设计见[设备凭据](p4-credentials.md)第 5 节 | P4，任务 CR-2、CR-3。验收：协议 §2.6 的每条规则一个用例。product 附录 A P-N-12 中「动态注册」由本条兑现，「JITP 运行链路」的 device 部分由 D-N-20 兑现 |
| D-N-11 | 按套餐区分的设备数配额、免预注册的产品设备数配额、网关子设备数（1500）；替换部署级 `quota.*` | P4，见[配额与计量](p4-quota.md)、[设备凭据](p4-credentials.md)第 5.5 节、[网关与子设备](p4-gateway.md)第 5.3 节。验收：套餐变更后配额 5 秒内生效（P99，广播丢失时不超过 5.5 分钟），超出返回 `QUOTA_EXCEEDED`；免预注册（动态注册、JITP）受产品设备数配额约束；子设备数上限的并发用例 |
| D-N-12 | 资源授权 `device.iot/DeviceGroup`：数据范围不可见时再查授权 | P4，见 [P4 IAM 设计](p4-iam.md)第 5.7 节。验收：数据范围不可见但被授权的设备可访问、未授权的仍返回 `DEVICE_NOT_FOUND`；越权矩阵增加「授权」维度 |
| D-N-13 | 休眠态：LwM2M 队列模式产出 `SLEEPING`，按 lifetime 判定离线 | P6。验收：LwM2M 队列模式设备在唤醒窗口结束后 `Device.state = STATE_SLEEPING`，超过 lifetime 未 Update 后为 `STATE_OFFLINE`（`connectivity.reason = lifetime_expired`）；DSL `state=STATE_SLEEPING` 能检索到休眠的设备 |
| D-N-14 | XLSX 导入导出（excelize，评估依赖、许可证与解压上限） | P4 设计的评估结论为不做，仍只支持 CSV，理由见[设备数据与文件](p4-device-ops.md)第 18 节 |
| D-N-15 | device 的 Helm 工作负载 | 0088 已补齐[服务模板](../../deploy/helm/starling/README.md)和渲染校验。全量依赖与生产演练随 P5 交付。 |
| D-N-16 | `device-status` 是否改为批量 UPSERT（`pkg/mq` 批量 Handler，批次级 span 以 span link 关联消息，OBS-43）以及 KEDA 扩缩 | 已决定改为批量写入（0210），参数见 D26，依据与验收条件见第 12 节，由 DR-6 执行验收：10 万连接整体重连时积压在 60 秒内清空；压测报告给出 `device_connectivity` 的索引膨胀与 autovacuum 表现、状态消费者占用的连接数。KEDA 扩缩随 P5 部署 |
| D-N-17 | KEK 轮换后的 `device dek rewrap` 运维子命令（L-25） | P4，见 [P4 IAM 设计](p4-iam.md)第 5.12 节，同时提供 `dek status` 与 `dek reencrypt`。验收：rewrap 后没有 DEK 由旧 KEK 包装，`device dek status` 确认后可以停用旧 KEK；reencrypt 后旧 DEK 版本不再被任何密文引用 |
| D-N-18 | 设备表按租户哈希分区的评估（1000 万设备级别） | P5 压测项。验收：压测报告给出是否分区的结论与依据（单租户 1000 万设备时列表、计数、设备集合解析的耗时） |
| D-N-19 | pki 设备证书签发前的身份核对与指纹绑定：pki 经 `ResolveDeviceIdentity`（0057 冻结，T6 实现）核对 CN 中的 `(pk, dn)` 存在、属于该租户、在签发者的数据范围内，取得 `deviceId` 并把证书指纹绑定到它；设备删除后，P1 不自动吊销证书，由连接时取认证上下文与核对 `deviceId` 拒绝（第 6.12 节、pki 设计第 5.3 节）；`internal.callers` 默认已登记 pki | P1 已完成（[0077](../0077-pki-service.md)、[0081](../0081-pki-deploy-observability-e2e.md)）。[PKI 设计](pki.md) 保留不可变绑定，连接时比较设备 ID。验收：签发前核对 `(pk, dn)`、租户与签发者的数据范围，不存在、属于他租户或不在范围内被拒（返回 pki 设计定义的错误原因，经 REST 签发时不使用设备侧的协议码）；指纹按 `deviceId` 绑定，pki 能按指纹查出绑定的 `deviceId`（D-N-23 的输入）。连接时的核对见 D-N-23，证书轮换见 D-N-24；D2 的名称复用以这三条为前提 |
| D-N-20 | JITP 设备侧（协议 §2.7.2）：内部方法 `ProvisionDevice`（以兼容新增方式加入 `InternalService`，调用方白名单 connector）在 3 秒内同步创建设备并返回 `deviceId`（指纹由 pki 绑定，与 D-N-19 一致）；审计操作者 `system:connector`，记录 CA 标识；受产品设备数配额约束（D-N-11）；CA 与产品的绑定、每个租户 CA 50 次/秒的限速由 connector / pki 在调用前完成。设计见[设备凭据](p4-credentials.md)第 7 节 | P4，任务 CR-8。验收：协议 §2.7.2 的每条规则一个用例（3 秒超时返回 0x87、CN 中的 `pk` 不属于 CA 允许的产品被拒、超限返回 0x9F）；重复的首次连接不重复建设备 |
| D-N-21 | 状态事件 `iot.evt.*.status.>` 的发布权只授予 processor 与重放 DLQ 的 data-api（共用的 `SERVICE_PERMISSIONS` 拒绝它），使 device-status 消费的状态事件不能被其他服务伪造；`iot.evt` 的其他 type 由各自的生产者设计决定，不在此整段拒绝；EVENTS 消费者的 DLQ 按 MQ-59 / MQ-60 由 data-api 重放（授予 `iot.evt.>` 的重放权，登记为剩余风险）。`EVENTS_0..P-1` 由 device T8 经 `iotctl nats init` 预建，processor 部署时沿用 | P2（processor 部署的前置条件）。验收：NATS 授权测试中 processor、data-api 以外的用户发布 `iot.evt.*.status.*` 被拒，发布其他 type 不受本条影响；data-api 重放 `device-status` 的 DLQ 消息成功。授权由 T2-17 写入 `nats-server.conf`（processor 使用独立用户，共用的 `SERVICE_PERMISSIONS` 拒绝整个 `iot.evt.>`），反例由 `smoke.sh` 验收，重放由 data 的死信重放任务验收；device 侧没有代码改动，租户一致性校验与 `IotDeviceStatusInvalid` 作为第二道检查保留 |
| D-N-22 | 边缘（P8）与视频（P9）设备的登记规则：由 edge、video 服务登记（或以新的内部方法经 device 登记），P1 的设备接口拒绝这两类产品（`DEVICE_NODE_TYPE_UNSUPPORTED`） | P8 / P9。验收：在对应设计中确定登记入口后，device 的节点类型规则与之一致，存量没有这两类设备 |
| D-N-23 | X.509 连接时的指纹核对（协议 §2.7.1「证书指纹已绑定到该设备」）：connector 按证书指纹从 pki 取得绑定的 `deviceId`（接口由 pki 提供；失效规则见 ADR-0039，缓存与时限由 connector 设计给出，缓存不新于失效信号时回源），与认证上下文的 `deviceId` 比较，不一致或没有绑定即拒绝（与签名错误相同的原因码）；ADR-0035 的确认方式同步列入 | P2（connector 前置任务，依赖 D-N-19）。验收：删除后重建同名设备，旧设备的证书连接被拒；新设备的证书正常连接；pki 吊销证书后，在失效信号送达时拒绝。P2 设计见 [connector 设计](connector.md) 第 6.2.2、6.4、6.5 节（0101），随 C4、C6 实现 |
| D-N-24 | 设备发起的证书轮换（协议 §7.6，经 processor 转给 pki）：以上行消息中经认证的 `deviceId` 为准，pki 不得按 `(pk, dn)` 调用 `ResolveDeviceIdentity` 重新解析；轮换时经新增的 `BatchGetDeviceStatus` 核实设备仍存在且未禁用，调用方白名单登记 pki。设计见[设备凭据](p4-credentials.md)第 8 节 | P4，任务 CR-9。验收：删除后同名重建，旧设备用旧证书申请轮换被拒；新设备轮换成功且新证书绑定新 `deviceId` |
| D-N-25 | 设备归属与组成员变化通过 `dom.device.device.updated` 和 `dom.device.group.members_changed` 广播失效。rule 按 `ListRuleScope`、`ListRuleScopeChanges`、`BatchGetRuleScope` 维护连续版本、成员段与强复核，动态范围在本地求值。alarm 通过托管规则使用这一结果，见[接入设计](p3-integration.md) §4。command 的持续型 Job 在 P4 以事件中的设备 ID 作候选并回源求值，见 [Jobs 设计](p4-jobs.md)第 5.10 节 | P3 / P4（落地方 device，对接 command、alarm、rule）。验收：持续型 Job 在设备加入分组或标签变化后 10 秒内纳入该设备；以分组为目标的告警在成员变化后 10 秒内生效；事件契约登记 messaging-nats.md 并有 TEST-37 样例 |
| D-N-26 | 生产对象存储 `iot-exports` 的生命周期：部署（基础设施代码或安装流程）为该 bucket 配置「对象 7 天过期」与「未完成分片上传 1 天后中止」两条规则（ADR-0013 约定 5）；device 的结果文件、未被引用的上传对象、排队中被取消的任务的源文件与未记入检查点的分片上传都依赖它们删除（第 8.5 节），第 12 节的单租户存储上界以此为前提；iam、data 复用 `iot-exports` 时同样依赖 | P5（生产部署）。验收：生产的 SeaweedFS 集群部署了 `weed admin` 与 `weed worker -jobType=s3_lifecycle`（ADR-0037 约定 3），在其上实测规则确实执行（不只是设置后读回）：过期对象被删除、未完成的分片上传被中止，结果写入 P5 的部署验证记录；`iot-exports` 的对象量或容量纳入存储监控并设置告警，规则失效时可以发现 |
| D-N-27 | 设备表 `FORCE ROW LEVEL SECURITY` 下，jsonb 的 `@>`（`jsonb_contains`）与 `?`（`jsonb_exists`）不是 LEAKPROOF，应用账号不能以它们走 GIN 索引。已决定（ADR-0038）：平台不为内置函数加 LEAKPROOF，删除 `idx_device_tags`，DSL 的 `tags.<key>` 条件保持租户内过滤（受 3s 语句超时与按租户的并发约束，第 5.5.2、8.6 节） | 已完成（改动记录 0073）：迁移 `20261207020100_drop_device_tags_index.sql` 删除索引，数据层集成测试断言索引不存在，`TestDeviceQueryExplain` 输出大租户稀有标签的列表与计数计划（符合第 8.6 节）。P5 压测不满足时按 ADR-0038 的复审条件重新评估 |
| D-N-28 | 新增的 EVENTS 消费者（rule、alarm、asset 等）对 `simulated = true` 的事件只 ack 并计数，不触发规则、告警与任何写入。P2 的消费者（data-writer、command）已在各自设计中跳过；`simulated` 是消息体字段，不能由 NATS 授权或 subject 过滤代替 | P3 由 rule 在求值前过滤，alarm 只收托管信号。注入满足条件的模拟属性，等待不变、无规则执行与告警，见[验收设计](p3-acceptance.md)。后续消费者仍须分别验收 |

## 附录 B 需同步修订的文档

P2（0118）涉及的共享文档，与本设计保持一致：

| 文档 | 位置 | 内容 |
|---|---|---|
| `docs/design/data-plane.md` | §6.4 `device-status` 行 | MaxAckPending / BatchSize 为 1500 / 100，批量（MaxBatch 100、MaxWait 100 ms）、并发 2（4 × (100 + 2 × 100) = 1200，余 300 条供 NAK） |
| 同上 | §11.1 device（增量）行、§16.17 | 增加 `$JS.API.STREAM.INFO.UPLINK_{p}`；`smoke.sh` 的 device 用例见第 10 节 |
| 同上 | §16.9 | `StoreOptions` 的 `Publisher`、`Collections` 与推送的触发点，与第 6.14 节一致 |
| `docs/design/processor.md` | §6.9 | 模拟信封的脚本执行与真实上行共用脚本版本的熔断与租户名额（第 14 节已知缺口） |
| `docs/standards/messaging-nats.md` | 第 13 节 device 行 | UPLINK 的 `STREAM.INFO`（启动时校验流） |
| `docs/standards/observability.md` | device 指标与告警表 | `iot_device_status_events_total` 的 `state` 标签；`IotDeviceStatusStaleSpike` 的条件；limiter `device_debug`。随 DR-2、DR-3 登记 |
| `docs/design/apigw.md` | 附录 B GW-P2-9 | device 由 29 条路由增至 30 条；不可回放集合不变 |
| `docs/design/iam.md` | 附录 B IAM-P2-11 | 设备页面增加操作「在线调试」（`device:device:debug`），递增 `catalog_version` |

P1 由 0057（设计与契约）一并修订，使规范与本设计一致：

| 文档 | 位置 | 修订 |
|---|---|---|
| `docs/protocol/device-protocol-v1.md` | §2.1 `deviceSecret` 行 | 创建与重置时返回一次明文；之后可经「查看密钥」获取（单独权限码、每次审计、只允许用户主体，SEC-25，`docs/design/device.md` §6.3）；平台内部另经认证上下文接口把明文分发到 connector 的进程内存，用于校验签名与派生 PSK（ADR-0035） |
| 同上 | §2.6「计入指标（`dn` 维度）」 | 改为「计入指标（不按 `dn` 区分，`dn` 只写入审计与日志，OBS-11）」 |
| 同上 | §14.6 消费者列 | `deviceinfo/*` 的消费者为 device（P4，设备上报标签），`log/post` 为 data |
| 同上 | §2.7.1 连接时校验 | 「证书指纹已绑定到该设备」注明：指纹与 `deviceId` 的绑定由 pki 维护，connector 按指纹取得绑定的 `deviceId` 并与认证上下文的 `deviceId` 比较（D-N-23） |
| 同上 | §2.7.2 JITP 时序图 | `C->>DV: 创建设备并绑定证书指纹` 改为 device 只创建设备并返回 `deviceId`，指纹由 pki 绑定到该 `deviceId`（D-N-20） |
| 同上 | §7.3 标签上报的 DSL 示例 | `tag.region="sh"` 改为 DSL 字段 `reported_tags.region`（P4，与用户标签 `tags.<key>` 分开，D10、D-N-4） |
| `docs/architecture/platform-design.md` | §5.1 生命周期「离线防抖」 | 注明防抖由 processor 托管给 scheduler，device 按 epoch 落库 |
| 同上 | §5.5 S3 | `iot-exports` 用于导入源文件与导入导出结果（device，ADR-0036） |
| 同上 | §5.6「上线」第 4 步 | 「device 批量更新状态」改为「device 按 epoch 合并状态事件后落库（批量条件 UPSERT，第 6.6 节）」 |
| 同上 | §6 device 的检索 DSL 示例 | 改为 `product_key="x" AND tags.region="sh" AND state=STATE_ONLINE AND firmware_version<"1.2"`（字段与取值跟资源字段一致，第 5.5.2 节） |
| `docs/standards/api-design.md` | API-61 的示例 | 同上 |
| `docs/standards/messaging-nats.md` | MQ-19 | 第四项受控例外 `dom.device.device.changed`（ADR-0035）；发布属主加 `dom.device.>`；`pkg/deviceclient` 按 `(device_id, revision)` 判断新旧，吊销另由水位保证 |
| 同上 | 第 4 节 subject / ce-type 表 | 新增 `dom.device.device.changed`、`dom.device.device.access_revoked`、`task.device.import` / `export`；`dom.device.device.deleted` 补充载荷 `DeviceDeletedPayload` |
| 同上 | 第 9 节消费者表 | `device-status` 的作用改为「按 epoch 合并已防抖的状态事件后落库」并写明幂等方式；`device-dom-product` 写明幂等方式；新增 `device-task-import`、`device-task-export`；新增 connector 的 `connector-dom-device`（P2）与 `dom.device.device.changed` 的广播订阅行 |
| 同上 | 第 13 节 | device 授权行（第 10 节）；`SERVICE_PERMISSIONS` 拒绝 `dom.device.>`、`audit.device.>`、`task.device.>`、device durable 的消费者 API 与 ack、device 的 leader 租约键，`iot.evt.*.status.>` 只授予 processor 与重放的 data-api（P2，D-N-21）；data-api 的重放权增加 `iot.evt.>`，拒绝 `dom.device.device.changed`；剩余风险补充伪造 `access_revoked`（水位由权威结果纠偏）、`device.deleted` 与状态事件 |
| 同上 | MQ-40、MQ-43、第 15 节 mq 指标表 | MQ-40 允许 relay 配置优先 subject（每批先取优先 subject 的记录，经按 `(subject, id)` 的部分索引定位）；MQ-43 写明优先发布打破跨 subject 的记录 ID 顺序，消费者按 revision / version 合并；指标表登记 `iot_mq_outbox_priority_lag_seconds{svc}`（P-D5 实现，第 10 节「总量」） |
| 同上 | 第 9 节消费者表 `device-status`、`connector-dom-device` 行 | `device-status` 的 DLQ 由 data-api 重放；`connector-dom-device` MaxDeliver 20、进入 DLQ 即 critical 告警，水位按 `device_id` 存键并可由权威结果纠偏 |
| `docs/standards/database-postgresql.md` | PG-62 | 「设备状态由 device 防抖后批量写入」改为「设备连接状态由 processor 防抖，device 按 epoch 合并写入独立的窄表」 |
| 同上 | PG-17 | jsonb 键查询的索引允许 `GIN (col)`（默认 `jsonb_ops`）：需要 `?` 存在判断时 `jsonb_path_ops` 不支持 |
| 同上 | 设备表示例 | `deviceName` 改为 `^[A-Za-z0-9_@:-]{4,64}$`；状态拆为 `enabled`、`activate_time` 与连接状态表（`sleeping`）；增加 `org_id`（COMMENT：为空表示只有全部数据范围与本人范围的创建者可见，D9）；规范编号改为 PG-33 |
| `docs/standards/api-design.md` | 设备示例 | `device_name` 正则改为 `{4,64}`；注明 `State` 为合成状态（`docs/design/device.md` §5.3） |
| `docs/design/product.md` | 附录 A P-N-1、P-N-2、P-N-6、P-N-7、P-N-12 的落地列 | 指向本设计与任务编号（0058、0059、0064、0065、0070）与 D-N-10、D-N-11、D-N-20 |
| 同上 | D13、§6.5「过渡」、§11 `service_token` 与 `device` 两处配置说明、§18 发布顺序、§19 跨服务配套 | 「device 首个实现任务在同一提交中替换计数客户端并交付 `device-dom-product`」改为：device T2（0064）交付计数接口，T3（0065）交付 `device-dom-product`，T8（0070）在部署 device 的同一提交中替换 product 的 `DeviceCounter`；device 在 T8 对用户开放建设备时三者都已合入 |
| `docs/design/iam.md` | §3 导入任务框架 | 指向 `pkg/lro`（ADR-0036） |
| 同上 | 第 14 节 data-api 剩余风险 | 与 messaging-nats.md 第 13 节一致：data-api 可发布 `dom.>`、`audit.>`、`iot.evt.>`（拒绝四个 core 广播）；列出伪造 `access_revoked`、`device.deleted` 与状态事件的后果与对策 |
