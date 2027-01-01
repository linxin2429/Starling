# 架构决策记录（ADR）索引

本目录收录影响架构、技术选型和跨服务契约的决策（AGENTS.md §2.2）。

- 规则：[ADR-0001 记录架构决策（MADR）](0001-record-architecture-decisions.md)、[文档规范](../standards/documentation.md)
- 模板：[docs/templates/adr.md](../templates/adr.md)（MADR 4.0 中文版）
- 与其他文档的分工：ADR 记录「为什么这样决定」；改动记录（`docs/NNNN-*.md`）记录「这次做了什么、怎么验证」；设计文档描述「系统当前是什么样」。

## 索引

| 编号 | 标题 | 状态 | 日期 | 取代关系 |
|---|---|---|---|---|
| ADR-0001 | [记录架构决策（MADR）](0001-record-architecture-decisions.md) | 已接受 | 2026-11-07 | — |
| ADR-0002 | [微服务架构与多模块工作区](0002-microservices-in-multi-module-workspace.md) | 已接受 | 2026-11-07 | — |
| ADR-0003 | [Go 1.27 与自动工具链](0003-go-1-27-toolchain.md) | 已被 ADR-0024 取代 | 2026-11-08 | — |
| ADR-0004 | [NATS JetStream 作为事件总线](0004-nats-jetstream-event-bus.md) | 已接受 | 2026-11-07 | — |
| ADR-0005 | [TDengine 作为时序存储](0005-tdengine-time-series-storage.md) | 已接受 | 2026-11-07 | — |
| ADR-0006 | [PostgreSQL 按服务分库并启用 RLS](0006-postgresql-per-service-with-rls.md) | 已接受 | 2026-11-07 | — |
| ADR-0007 | [基于 mochi-mqtt 自研 MQTT 接入网关](0007-mqtt-gateway-on-mochi-mqtt.md) | 已接受 | 2026-11-07 | — |
| ADR-0008 | [存储提交点与幂等](0008-storage-commit-points-and-idempotency.md) | 已接受 | 2026-11-07 | — |
| ADR-0009 | [手动依赖注入](0009-manual-dependency-injection.md) | 已接受 | 2026-11-07 | — |
| ADR-0010 | [UUIDv7 标识符](0010-uuidv7-identifiers.md) | 已接受 | 2026-11-07 | — |
| ADR-0011 | [可观测性标准栈](0011-observability-standard-stack.md) | 已接受 | 2026-11-07 | — |
| ADR-0012 | [脚本执行隔离（script-runner）](0012-script-runner-isolation.md) | 已接受 | 2026-11-07 | — |
| ADR-0013 | [S3 兼容对象存储](0013-s3-compatible-object-storage.md) | 已接受 | 2026-11-07 | — |
| ADR-0014 | [类 Alink 设备协议](0014-alink-style-device-protocol.md) | 已接受 | 2026-11-07 | — |
| ADR-0015 | [文档规范：Mermaid 图与改动记录](0015-documentation-mermaid-and-change-records.md) | 已接受 | 2026-11-07 | — |
| ADR-0016 | [规则与告警统一运行时](0016-unified-rule-engine-runtime.md) | 已接受 | 2026-11-07 | — |
| ADR-0017 | [选用 Valkey 替代 Redis](0017-valkey-instead-of-redis.md) | 已接受 | 2026-11-07 | — |
| ADR-0018 | [grpc-gateway 与 Google AIP](0018-grpc-gateway-and-google-aip.md) | 已接受 | 2026-11-07 | — |
| ADR-0019 | [TDengine STMT2 技术验证④：写入、schema 演进与故障切换的实测结论](0019-tdengine-stmt2-verification.md) | 已接受 | 2026-12-19 | — |
| ADR-0020 | [mochi-mqtt 在 JetStream 确认后回 PUBACK、平台自建会话接管与下行回执（技术验证①结论）](0020-mochi-jetstream-puback-verification.md) | 已接受 | 2026-12-19 | 部分取代 ADR-0007（落地约定第 3 条中「上线时用 INCR 生成 epoch」） |
| ADR-0021 | [LwM2M 服务端基于 go-coap v3 + pion/dtls v3 自研（技术验证②结论）](0021-lwm2m-go-coap-verification.md) | 提议 | 2026-11-08 | — |
| ADR-0022 | [GB28181 技术验证：sipgo 信令 + ZLMediaKit 媒体](0022-gb28181-sipgo-zlm-verification.md) | 提议 | 2026-11-08 | — |
| ADR-0023 | [分布式限流采用自研 GCRA Lua 脚本，不引入 redis_rate](0023-ratelimit-self-implemented-gcra.md) | 已接受 | 2026-12-22 | 部分取代 ADR-0017（落地约定第 2 条中的 redis_rate） |
| ADR-0024 | [全仓 go 指令升级为 1.27.3，不再单独声明 toolchain](0024-go-directive-1-27-3.md) | 已接受 | 2026-11-08 | 取代 ADR-0003 |
| ADR-0025 | [登录标识采用「租户编码 + 登录名」，refresh token 与 AK 自带租户路由，认证路径不使用平台账号](0025-iam-login-identity-and-tenant-routing.md) | 已接受 | 2026-11-09 | — |
| ADR-0026 | [会话即 refresh 令牌族（代数 + HMAC），令牌失效经 DOMAIN 事件交给 apigw，权限变更经 core 订阅广播到每个副本](0026-session-refresh-family-and-revocation-fanout.md) | 已接受 | 2026-11-09 | — |
| ADR-0027 | [用户访问令牌与内部主体令牌使用独立密钥集，内部令牌每个签发方一把密钥并按 kid 绑定主体，服务间调用 iam 一律使用自身服务身份](0027-internal-principal-token-keys.md) | 已接受 | 2026-11-09 | — |
| ADR-0028 | [业务审计由业务事务经 outbox 显式写入统一的 AuditRecord，按字段敏感级别注解脱敏，iam 幂等落库](0028-business-audit-pipeline.md) | 已接受 | 2026-11-09 | — |
| ADR-0029 | [PostgreSQL 数据访问改用 GORM（底层仍为 pgx 连接池），取代 sqlc + squirrel，迁移继续使用 goose SQL](0029-gorm-data-access.md) | 已接受 | 2026-11-09 | 部分取代 ADR-0006（sqlc vet 与 squirrel 相关约定） |
| ADR-0030 | [项目命名为 Starling，Go 模块路径改为 `github.com/linxin2429/Starling/<目录>`](0030-project-name-starling.md) | 已接受 | 2026-11-30 | 部分取代 ADR-0002（落地约定第 2 条的模块路径） |
| ADR-0031 | [apigw 的吊销表以「纪元 + 强制刷新」恢复、租户封禁表以「同步标记 + 全量重建」恢复，两个 durable 以 DeliverNew 创建](0031-apigw-state-loss-detection-and-recovery.md) | 已接受 | 2026-12-24 | 部分取代 ADR-0026（落地约定 4 末项的 `DeliverByStartTime` 重放重建；落地约定 6 中 apigw 订阅 `dom.iam.permission.changed`） |
| ADR-0032 | [代租户读操作由 apigw 审计：apigw 作为审计生产方，读审计以「同步发布并确认、失败即拒绝」代替 outbox](0032-apigw-delegation-read-audit.md) | 已接受 | 2026-12-24 | 部分取代 ADR-0028（审计只由业务事务经 outbox 写入：增加 apigw 代租户读审计的例外） |
| ADR-0033 | [下游以 product 的内部只读接口为权威来源并在进程内缓存，`dom.product.product.changed` 以 core 订阅广播失效各副本缓存，物模型发布事件携带累积存储 schema](0033-product-config-distribution-and-cache-invalidation.md) | 已接受 | 2026-12-19 | — |
| ADR-0034 | [全平台唯一的设备侧业务键（productKey）由服务库中的平台级路由表保证唯一并定位租户，路由表由租户接口在业务事务内写入](0034-global-business-key-routing-table.md) | 已接受 | 2026-12-19 | — |
| ADR-0035 | [connector 经 device 内部接口取得设备认证上下文（含明文密钥）并在进程内缓存，`dom.device.device.changed` 以 core 广播失效各副本缓存，踢线由 connector 消费 `dom.device.device.access_revoked` 执行](0035-device-auth-context-distribution-and-revocation.md) | 已接受 | 2026-12-19 | — |
| ADR-0036 | [服务内长任务以「服务库任务表 + TASKS 流分步消息」实现，检查点与下一步消息经 outbox 同事务提交，公共框架为 `pkg/lro`，结果文件放在 `iot-exports` 并经写审计的专用方法签发短期预签名 URL 下载](0036-long-running-task-framework.md) | 已接受 | 2026-12-22 | 部分取代 ADR-0008（「幂等」第 3 条中 `pkg/lro` 步骤消费者的 inbox 要求） |
| ADR-0037 | [对象存储只使用同一部署环境内自托管的 SeaweedFS 集群](0037-self-hosted-object-storage.md) | 已接受 | 2026-12-12 | 部分取代 ADR-0013（生产可用公有云对象存储或 Ceph RGW 的选项） |
| ADR-0038 | [行级安全表上不为内置函数加 LEAKPROOF，依赖非 LEAKPROOF 运算符的索引改写查询形式或不建](0038-no-leakproof-on-builtin-functions-under-rls.md) | 已接受 | 2026-12-12 | — |
| ADR-0039 | [设备证书绑定不可变设备 ID，按指纹核验并发布签名吊销列表](0039-pki-device-certificate-binding.md) | 已接受 | 2026-12-22 | — |
| ADR-0040 | [定时器经 scheduler 内部接口按版本登记与取消，到期消息经新增的 TIMERS 流投递给所属服务](0040-scheduler-timers-grpc-and-timers-stream.md) | 已接受 | 2026-12-22 | — |
| ADR-0041 | [消费者以状态条件更新或下游幂等代替 inbox，部分取代 ADR-0008「幂等」第 3 条](0041-state-conditional-update-idempotency.md) | 已接受 | 2026-12-22 | 部分取代 ADR-0008（「幂等」第 3 条中指令下发一类的 inbox 要求，含离线补发定时器、不含离线防抖） |
| ADR-0042 | [script-runner 在受限的执行子进程中运行租户脚本](0042-script-execution-subprocess.md) | 已接受 | 2026-12-24 | — |
| ADR-0043 | [没有 PostgreSQL 的服务对登记过的写操作同步发布审计，执行前后各写一条](0043-synchronous-audit-without-postgresql.md) | 已接受 | 2026-12-24 | 部分取代 ADR-0028（落地约定第 2 条的 outbox 写入与第 4 条的「每个资源一条、只记录成功」，只限登记的方法） |
| ADR-0044 | [定时器配额按有时限的缓存计数近似判定，部分取代 ADR-0040 约定 9 的硬上限](0044-scheduler-timer-quota-approximation.md) | 已接受 | 2026-12-24 | 部分取代 ADR-0040（落地约定第 9 条中「会使该（owner, 租户）超限的条目结果为 `QUOTA_EXCEEDED` 且不生效」的硬上限） |
| ADR-0045 | [会话吊销、租户停用与用户授权变化广播给每个 push 副本，约 5 秒内生效，广播丢失时以令牌到期兜底](0045-push-session-revocation-broadcast.md) | 已接受 | 2026-12-24 | 部分取代 ADR-0026（落地约定第 10 条的按版本接受，只限 push） |
| ADR-0046 | [data-api 的 TDengine 查询通道不能阻止写入，接受剩余风险并以补偿措施上线](0046-tdengine-reader-write-risk-acceptance.md) | 已接受 | 2026-12-24 | — |
| ADR-0047 | [同一处理批次的报文追踪按租户合并为一条消息，减少 NATS 的消息量](0047-batched-message-traces.md) | 已接受 | 2026-12-26 | — |
| ADR-0048 | [同批的后续脚本输入提前送入执行子进程，减少父子进程间的往返](0048-pipelined-script-inputs.md) | 已接受 | 2026-12-26 | 部分取代 ADR-0042（约定 4 的「一问一答」，逐条执行与归因不变） |
| ADR-0049 | [规则按接收时间选版，持久化决定与动作后再确认输入](0049-p3-rule-execution.md) | 已接受 | 2026-12-28 | 补充 ADR-0016 |
| ADR-0050 | [告警按有序信号推进，外部交付按目标独立追踪和补偿](0050-p3-signals-and-delivery.md) | 已接受 | 2026-12-28 | 补充 ADR-0008、0041 |
| ADR-0051 | [以计划时刻驱动周期任务，数据计算由 data 执行并按整窗发布](0051-p3-scheduling-and-analytics.md) | 已接受 | 2026-12-28 | 补充 ADR-0040、0016 |
| ADR-0052 | [按长期授权与当前权限的交集执行，隔离外部连接和凭据](0052-p3-access-and-isolation.md) | 已接受 | 2026-12-28 | 部分取代 ADR-0036 约定 8、10（rule 发布与更正的可见性） |
| ADR-0053 | [上行先固定规范化结果，再用连续处理凭证确定周期窗口](0053-p3-ingest-evidence.md) | 已接受 | 2026-12-28 | 补充 ADR-0008、0041、0051 |
| ADR-0054 | [报文追踪默认只记录异常结果，成功报文在产品开启调试时记录](0054-exception-only-message-traces.md) | 已接受 | 2026-12-28 | 部分取代 ADR-0047（每条上行都有追踪记录的要求） |
| ADR-0055 | [网关归属存子设备行，子设备会话沿用设备注册表](0055-gateway-topology-and-sub-sessions.md) | 已接受 | 2026-12-28 | 补充 ADR-0035、0040、0041 |
| ADR-0056 | [设备请求以 `req.<name>` 事件转发给属主服务，归档记录使用独立类型](0056-device-request-events.md) | 已接受 | 2026-12-28 | — |
| ADR-0057 | [冻结计划按身份保存判定依据，历史重算不经过上行与事件流](0057-multi-subject-plan-and-recompute.md) | 已接受 | 2026-12-28 | 补充 ADR-0053 |
| ADR-0058 | [注册规则集中在 device，租户 CA 按产品逐连接选择信任](0058-device-registration-and-tenant-ca.md) | 已接受 | 2026-12-28 | 补充 ADR-0039（约定 3 的证书信任来源增加租户 CA） |
| ADR-0059 | [证书轮换以原证书身份为准，吊销列表只收人工吊销，全部证书会话按批复核绑定](0059-certificate-renewal-and-crl-scope.md) | 已接受 | 2026-12-28 | 部分取代 ADR-0039（约定 5 的会话周期复核方式、约定 6 的吊销列表范围） |
| ADR-0060 | [设备影子存 PostgreSQL 单行文档，由 device 按最新内容直接下发](0060-device-shadow-storage-and-delivery.md) | 已接受 | 2026-12-28 | — |
| ADR-0061 | [批量任务由 command 内的 PostgreSQL 引擎执行，一次展开、两步放行、按设备计失败率](0061-command-jobs-engine.md) | 已接受 | 2026-12-28 | — |
| ADR-0062 | [升级包、版本与判定归 ota，执行状态归 command，平台签名绑定升级包的完整标识](0062-ota-ownership-and-signing.md) | 已接受 | 2026-12-28 | — |
| ADR-0063 | [登录分两步完成多因素认证，外部身份源由独立出站单元访问](0063-mfa-and-external-identity.md) | 已接受 | 2026-12-28 | 补充 ADR-0025、0026、0027（iam 持有一把只供调用 `iam-egress` 的内部主体令牌密钥） |
| ADR-0064 | [三员按权限集合互斥并由安全管理员任免，资源授权只放宽设备数据范围](0064-officers-and-resource-grants.md) | 已接受 | 2026-12-28 | — |
| ADR-0065 | [审计按小时生成摘要清单写入锁定存储，失败操作由公共拦截点异步记录](0065-audit-integrity-and-failure-audit.md) | 已接受 | 2026-12-28 | 补充 ADR-0028 |
| ADR-0066 | [限额由 iam 统一给出、计数留在资源所在的服务，用量由 data 定时读取绝对值](0066-tenant-quota-and-usage.md) | 已接受 | 2026-12-28 | — |
| ADR-0067 | [三级清理由归属服务编排，参与方核实后以只删角色分批清除并回执](0067-cascading-purge.md) | 已接受 | 2026-12-28 | 部分取代 ADR-0006（「账号分离」中以平台账号执行租户注销清理的条款） |
| ADR-0068 | [功能设计用 TLA+ 描述并用 TLC 检查，模型随设计文档入库](0068-tla-plus-for-functional-design.md) | 提议 | 2026-12-29 | — |
| ADR-0069 | [清除证明的零删除证据与写入排空](0069-purge-completion-evidence.md) | 已接受 | 2027-01-01 | 部分取代 ADR-0067（第 6 项「全部参与方重做」，iam 改为最后单独清理），其余为补充 |
| ADR-0070 | [替换和取消保留已到期定时器的投递依据，同版替换以逐条判重为前提](0070-matured-timer-replacement.md) | 已接受 | 2027-01-01 | 补充 ADR-0040 约定 3、5。同版改内容的约定由 ADR-0083 取代 |
| ADR-0071 | [OTA 灰度按可能取得升级参数的设备占用名额](0071-ota-stage-admission.md) | 已接受 | 2027-01-01 | 补充 ADR-0061、0062 |
| ADR-0072 | [connector 在写入分片校验租约截止并限制旧实例续约](0072-connector-write-lease.md) | 提议（2027-01-01 退回补充证据） | 2026-12-29 | 补充 ADR-0007、0020 |
| ADR-0073 | [在统一运行时按固定的上行截点结算流式规则](0073-rule-observation-cuts.md) | 提议 | 2026-12-29 | 补充 ADR-0016、0051、0053 |
| ADR-0074 | [按绑定内的对象区间分批生效，独立核对控制效果](0074-rule-scoped-execution.md) | 提议 | 2026-12-29 | 补充 ADR-0049、0050、0052 |
| ADR-0075 | [机组联合判断使用独立的分组告警对象](0075-rule-group-signals.md) | 提议 | 2026-12-29 | 补充 ADR-0050、0052 |
| ADR-0076 | [按逐条意图标识登记定时器并保存有界回执](0076-timer-intent-receipts.md) | 已否决 | 2027-01-01 | 现行做法见 ADR-0083 |
| ADR-0077 | [Outbox 交接前冻结旧任期并结清发布许可](0077-outbox-publication-handover.md) | 已否决 | 2027-01-01 | 现行边界见 ADR-0082 |
| ADR-0078 | [属性上报与属性获取应答限制展开字段数](0078-batch-field-budget.md) | 已接受 | 2027-01-01 | 补充 ADR-0014、0053 |
| ADR-0079 | [上行计划按来源位置保留独立头，按分区原子提交](0079-processor-atomic-publish.md) | 提议 | 2026-12-30 | 补充 ADR-0053 |
| ADR-0080 | [常规遥测改用攒帧日志，由单写者固定规范化结果](0080-telemetry-log.md) | 已接受 | 2026-12-31 | 对常规遥测部分取代 ADR-0053、0079，补充 ADR-0008 |
| ADR-0081 | [以三副本 NATS 直接读写验收 S0，默认启用遥测日志](0081-telemetry-default.md) | 已接受 | 2027-01-01 | 部分取代 ADR-0080 的 S0 与默认启用条件 |
| ADR-0082 | [Outbox 换主瞬间允许旧主发完已核验的一批](0082-outbox-handover-overlap.md) | 已接受 | 2027-01-01 | 部分取代 ADR-0004 约定 8、ADR-0008 幂等第 4 条（仅 outbox relay 以 revision 做 fencing 的表述） |
| ADR-0083 | [定时器同一版本以首次登记的内容为准，到期后不再接受](0083-timer-first-content.md) | 已接受 | 2027-01-01 | 部分取代 ADR-0040 约定 3（同版本登记的结果）、ADR-0070（同版改内容） |
| ADR-0084 | [处理次数上限由客户端判断，死信写入之前服务端不放弃消息](0084-client-side-delivery-limit.md) | 已接受 | 2027-01-01 | 补充 ADR-0031 约定 4（通告补转改为再次投递后补做死信） |
| ADR-0085 | [服务调用的写出结果未知后不再自动重发，不增加协议字段](0085-unknown-service-call-no-resend.md) | 已接受 | 2027-01-01 | 部分取代 ADR-0041 约定 1 第四点（服务调用不再依赖设备按 `id` 去重） |
| ADR-0086 | [规则窗口按设备登记来源缺口，并在缺口之后重新计时](0086-rule-source-gap-restart.md) | 已接受 | 2027-01-01 | 补充 ADR-0080 第 6 条 |

下一个可用编号为 **0087**，当前没有预留编号。

### 按主题浏览

| 主题 | ADR |
|---|---|
| 工程与流程 | 0001 记录架构决策、0002 多模块工作区、0030 项目命名与模块路径、0003 Go 工具链（已被 0024 取代）、0024 go 指令 1.27.3、0009 手动依赖注入、0015 文档与改动记录、0068 功能设计的 TLA+ 模型与检查 |
| 消息与可靠性 | 0004 NATS JetStream、0008 存储提交点与幂等、0033 产品配置的下游读取与缓存失效广播、0035 设备认证上下文的缓存失效广播与踢线、0036 长任务框架（任务表 + TASKS 分步消息）、0040 scheduler 定时器登记与 TIMERS 流、0044 定时器配额近似判定、0041 状态条件更新与下游幂等代替 inbox、0047 报文追踪按批合并、0054 报文追踪默认只记录异常、0070 替换与取消时的到期补投、0076 登记意图与回执（已否决）、0077 Outbox 发布交接（已否决）、0082 Outbox 换主重叠的边界、0083 定时器同版本以首次登记为准、0084 处理次数由客户端判断 |
| 存储 | 0005 TDengine、0006 PostgreSQL、0038 RLS 表不加 LEAKPROOF 与索引条件、0029 PostgreSQL 数据访问改用 GORM、0034 全平台唯一业务键的平台级路由表、0013 S3 对象存储、0037 自托管 SeaweedFS 集群、0036 导入导出结果文件与预签名下载、0017 Valkey、0019 TDengine STMT2 技术验证、0046 TDengine 查询通道的写入风险、0023 自研 GCRA 限流 |
| 接入与协议 | 0007 MQTT 接入网关、0014 类 Alink 设备协议、0020 mochi 提交点与会话接管验证、0021 LwM2M 基于 go-coap 自研、0022 GB28181 技术验证（sipgo + ZLMediaKit）、0035 设备认证上下文的分发、0072 节点租约与写入截止、0078 属性上报与获取应答展开字段上限 |
| API 与标识 | 0018 grpc-gateway 与 Google AIP、0010 UUIDv7 |
| 运行时与安全 | 0012 脚本执行隔离、0042 脚本在受限子进程中执行、0048 脚本输入提前送入、0016 规则与告警统一运行时 |
| P3 规则与交付 | 0049 选版与动作、0050 告警与回证、0051 周期与分析、0052 持续授权和隔离、0053 规范化与连续进度、0079 处理计划原子提交、0080 遥测日志、0081 默认启用条件、0086 来源缺口与重新计时 |
| 规则引擎后续能力 | 0073 流式规则的读取截点、0074 分批生效与控制效果、0075 分组告警对象 |
| P4 设备运维 | 0055 网关归属与子设备会话、0056 设备请求与归档记录、0057 多身份计划与历史重算、0058 动态注册与租户 CA、0059 证书轮换与吊销列表范围、0060 影子存储与下发、0061 批量任务引擎、0062 OTA 归属与平台签名、0063 多因素认证与外部身份源、0064 三员与资源授权、0065 审计完整性与失败审计、0066 配额与用量、0067 三级清理与租户注销、0069 清除证明与写入排空、0071 OTA 灰度名额 |
| 身份、权限与审计 | 0025 登录标识与租户路由、0026 会话 / refresh 令牌族与吊销分发、0045 push 的吊销广播、0027 内部主体令牌密钥与服务调用身份、0028 业务审计管道、0031 apigw 吊销表与租户封禁表的丢失检测与恢复、0032 代租户读操作由 apigw 审计、0043 没有 PostgreSQL 的服务同步审计、0039 设备证书绑定与签名吊销列表 |
| 可观测性 | 0011 可观测性标准栈 |

## 状态含义

| 状态 | 含义 | 允许的后续变化 |
|---|---|---|
| 提议 | 已起草，正在评审 | 正文可以修改；评审后变为「已接受」或「已否决」 |
| 已接受 | 决策生效，代码与文档必须遵守 | 正文不再修改；只能由新 ADR 取代或废弃 |
| 已否决 | 评审未通过，保留作为记录 | 不再变化 |
| 已废弃 | 决策不再适用，且没有替代决策（例如相关组件已下线） | 不再变化 |
| 已被 ADR-NNNN 取代 | 决策已由更新的 ADR 替代 | 不再变化 |

ADR 生命周期：

```mermaid
stateDiagram-v2
  [*] --> 提议: 新建 ADR
  提议 --> 提议: 评审修改
  提议 --> 已接受: 评审通过
  提议 --> 已否决: 评审否决
  已接受 --> 已被取代: 新 ADR 声明取代
  已接受 --> 已废弃: 新 ADR 宣布废弃
  已否决 --> [*]
  已被取代 --> [*]
  已废弃 --> [*]
```

规则：

- 已接受的 ADR **不再修改正文**，只允许更新 front matter 中的 `status` 与 `date`。两种情况都必须先有一份新 ADR 说明原因：
  - 被新 ADR 取代时，改为「已被 ADR-NNNN 取代」；
  - 被新 ADR 宣布废弃时，改为「已废弃」，并在本索引的「取代关系」列注明是哪份 ADR。
- 新 ADR 在「背景与问题」中写明「本 ADR 取代 ADR-xxxx」，并在本索引的「取代关系」列登记，例如「取代 ADR-0005」。
- P0 技术验证（设计文档 §10 的四项验证）的结论以新 ADR 记录：结论支持原决策时引用原 ADR；结论推翻原决策时取代原 ADR。

## 如何新增 ADR

1. 执行 `make next-change-id`，按 [文档规范](../standards/documentation.md) 新建本次修改的改动记录。写 ADR 本身也是一次修改。
2. 确定 ADR 编号时取本目录下现有最大编号加 1，并检查在途分支。ADR 编号与改动记录编号互不相关。
3. 复制模板 `docs/templates/adr.md` 为 `docs/adr/NNNN-<kebab-case 英文短名>.md`，`status` 写「提议」。
4. 按模板写清背景与问题、决策驱动因素、备选方案及优缺点（被否决的方案要写明理由）、决策结果与影响、确认方式和相关链接。图只用 Mermaid。
5. 评审（仓库所有者 + 架构组）。通过后把 `status` 改为「已接受」，`date` 改为接受日期；未通过则改为「已否决」。
6. 在本索引中登记新 ADR；如果取代或废弃旧 ADR，同时更新旧 ADR 的 `status` 与 `date`，并填写「取代关系」列。
7. 执行 `make docs-lint`（或 `make ci`），补全改动记录的「实际改动」后提交。
