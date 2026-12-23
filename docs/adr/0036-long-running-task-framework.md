---
status: 已接受
date: 2026-12-22
decision-makers: 仓库所有者 + 架构组
---

# ADR-0036 服务内长任务以「服务库任务表 + TASKS 流分步消息」实现，检查点与下一步消息经 outbox 同事务提交，公共框架为 `pkg/lro`，结果文件放在 `iot-exports` 并经写审计的专用方法签发短期预签名 URL 下载

## 背景与问题

API-70～73 规定导入、导出、重放等长操作不得同步执行，要返回 `<动作>Tasks` 任务资源（`state`、`progress_percent`、三个时间、`result`、`error`），支持 Get、List 与 `:cancel`。P1 验收包含 device 的「导入任务」；iam 的用户导入与日志导出（P4）、data 的 DLQ 批量重放（P2）与异步导出（后续阶段）、ota 等也需要同一能力，iam 设计已约定「由 device 先建立并复用」。

决策前，`pkg/mq` 已有 TASKS 流（WorkQueue）、`mq.TaskSubject`、outbox 与 `Delivery.InProgress()`，没有任务状态机、进度、取消、续跑与清理；ADR-0013 决定所有服务经 `pkg/oss` 访问 S3，`pkg/oss` 尚未实现。`pkg/mq` 的消费者要求处理超时不超过 AckWait 的 80%，分钟级的任务如果整条消息一次处理完，就要把 AckWait 调得很大，进程崩溃后的重投也随之变慢；而导入会建设备、写审计，重做必须不产生重复的副作用。

本 ADR 部分取代 ADR-0008「幂等」第 3 条，并作为 ADR-0041 约定 3 的例外：只限 `pkg/lro` 的步骤消费者，以任务行上步骤号的条件推进代替 inbox（含在步骤事务内扣减配额）；其他有副作用的消费者仍按 ADR-0008 与 ADR-0041 处理。

问题：服务内的长任务怎样做到可恢复、副作用不重复、可取消、可观测，并让各服务复用同一实现？

## 决策驱动因素

- 进程崩溃或重投后不重复副作用、不遗漏工作。
- 任务的副作用与任务进度在同一数据库中原子提交（PG-43：事务内不调用外部服务）。
- 遵守 JetStream 的 ack 时限，不依赖超长 AckWait。
- 租户隔离、审计与配额；结果文件不跨租户可达。
- 不新增服务与重型依赖，复用 outbox、`pkg/mq`、`pkg/leader`。
- 不做无意义的轮询。

## 备选方案

- A：任务行存在业务服务自己的库中；每一步对应 TASKS 流上的一条消息；步骤在一个事务内完成副作用、推进检查点，并经 outbox 写入下一步消息；公共框架 `pkg/lro`；结果文件放 `iot-exports`
- B：一条消息执行整个任务，靠长 AckWait 与 `InProgress` 心跳
- C：集中的任务服务（新服务或 scheduler）统一调度各服务的任务
- D：各服务以 goroutine 轮询任务表（`FOR UPDATE SKIP LOCKED`）执行
- E：引入工作流引擎（如 Temporal）

## 决策结果

选择：「A」。任务行、业务副作用与下一步消息在同一个服务库事务中提交，崩溃与重投都由「步骤号」去重，不需要 inbox；每步的耗时有界，AckWait 保持常规值；消息驱动避免轮询；框架是 `pkg` 中的库，不新增服务。导出这类写对象存储的任务同样拆成多步（每步上传一个分片，分片号、ETag 与游标记入检查点），不提供「一条消息跑完整个任务」的流式步骤：`pkg/mq` 的处理函数运行在固定的 `HandlerTimeout`（≤ AckWait 的 80%）之内，`InProgress` 只重置服务端的 AckWait，不能延长处理函数的截止时间，单步执行整个导出在数据量大时必然超时。

落地约定：

1. **任务表**：`pkg/lro.Migration(version, table, roles)` 以 goose Go 迁移创建 `<svc>_task`（DDL 由 `SchemaUp(table, roles)` 生成，形态同 `pkg/dekstore`，表名不超过 24 字节；租户表，RLS；平台策略只授予 SELECT，供清理任务只读列出），列：`id`、`tenant_id`、`kind`、`state`（`queued` / `running` / `succeeded` / `failed` / `canceled`）、`pending_state`（收尾中的目标终态，只在 `running` 时非空，约定 5）、`progress_percent`、`step`（下一步序号）、`attempt`、`cancel_requested`、`params jsonb`（任务参数与创建者快照，≤ 8 KiB）、`checkpoint jsonb`（步骤之间的进度，如分片上传的 `upload_id`、分片号与 ETag、键集游标与首步固化的查询条件，≤ 256 KiB）、`result jsonb`（每步累计的计数与对象键，任何终态都有计数，**不存预签名 URL**，≤ 64 KiB；三个 JSON 字段的上限由 `Store` 按写入的字节数校验）、`error jsonb`（`google.rpc.Status` 的 protojson）、`start_time`、`end_time`、`progress_time`（最近推进的时间，创建时取创建时间）与 PG-12 必备列（`created_by` 即创建者，决定可见性）。索引含租户内的两个列表索引 `(tenant_id, kind, created_at)`、`(tenant_id, created_by, created_at)` 与清理用的两个部分索引：`(state, progress_time) WHERE state IN ('queued','running')` 与 `(end_time) WHERE state IN ('succeeded','failed','canceled')`。服务的暂存表（如导入行）由服务自己定义；任务列表由服务的数据层按固定的列直接查询，框架不提供。
2. **消息**：subject `task.<svc>.<kind>`（`mq.TaskSubject`），ce-type `iot.<svc>.<kind>.step_scheduled.v1`，消息体 `iot.event.v1.TaskStep{tenant_id, task_id, kind, step}`，`Nats-Msg-Id` 为 outbox 记录 ID；durable 默认为 `<svc>-task-<kind>`，其中 kind 的下划线换成连字符（MQ-45 要求 kebab-case，如 kind `dlq_replay` 的 durable 为 `data-task-dlq-replay`）；subject 与 ce-type 保留 kind 原样。创建任务时，任务行、配额计数、审计与首步消息在同一事务内写入。
3. **步骤**（只有事务步骤一种）：
   - **幂等**：步骤消费者以状态条件更新代替 inbox，做法同 ADR-0041 第一类，条件键为（`task_id`, `step`）。`step` 只在持有任务行锁的事务内递增，库内业务写入（含扣减配额）、任务行推进与下一步消息在同一事务提交；任务已是终态或步骤号不一致即 ack，不产生库内业务写入，也不写 `mq_inbox`。与第一类的差别是 `Prepare` 在加锁判断之前执行，它的事务外写入不受步骤号保护，因此必须满足下一条的可重做要求。
   - 每步分两段：事务外的 `Prepare`（读取对象、加密、上传分片、向其他系统发布等，必须可以安全重做：重做时结果相同、覆盖同一目标（如以同一分片号重新上传），或由下游按稳定的业务键或消息 ID 幂等（如 DLQ 批量重放保持原 `ce-id`，MQ-60）；不满足的外部副作用不得放入步骤）与事务内的 `Apply`。执行者在事务内 `SELECT … FOR UPDATE` 任务行，状态不是 `queued` / `running` 或 `step` 与消息不一致即 ack 跳过；普通步骤看到已请求取消时不调用 `Apply`，进入收尾（约定 5）或直接置为 `canceled`；收尾步骤不检查取消标记（约定 5）；否则执行 `Apply`（同一事务内的业务写入），推进 `step`、`checkpoint`、累计的 `result`、进度与 `progress_time`，并经 outbox 写入下一步消息、进入收尾或置为终态。
   - 每步的耗时必须小于 durable 的 `HandlerTimeout`：服务按数据量把任务拆成有界的步骤（导入每步 ≤ 500 行；导出每步一个约 8 MiB 的分片），不依赖 `InProgress` 延长执行时间。
   - 同一任务任意时刻最多一条在途的步骤消息。
4. **取消**：`:cancel` 锁住任务行后设置 `cancel_requested`；`queued` 直接变为 `canceled`；`running` 由执行者在下一步的事务内（锁住任务行之后）看到取消标记时进入收尾或直接变为 `canceled`（约定 5）。取消请求与步骤事务都要锁任务行，因此取消请求提交之后不会再执行普通步骤的 `Apply`，除收尾步骤与终态钩子外不再有新的库内业务写入；提交时正在处理的那一步仍可能执行完它的 `Prepare`（事务外写入），其结果不记入检查点与 `result`；已完成步骤的副作用保留（服务在 API 注释中写明）。已在收尾中（`pending_state` 非空）的任务去向不再改变：`RequestCancel` 不修改任务。已请求取消、已是终态或已在收尾中时，`RequestCancel(ctx, tx, tenant, id, by)`（`by` 写入 `updated_by`）返回当前任务并告知调用方没有变化（服务据此不写审计）：目标或终态为 `canceled` 时只返回当前任务，目标或终态为 `succeeded` / `failed` 时同时返回 `lro.ErrFinished`，服务映射为「任务已结束」。
5. **收尾、失败与终态钩子**：
   - **收尾**：服务可以为某类任务注册收尾步骤（`RunnerOptions.Finalizer`），用于在进入终态前写出部分结果（如导入的失败明细与成功明细，使取消或失败前已产生的副作用可追溯）。注册后，普通步骤看到取消标记（不调用 `Apply`）、或 `Apply` 以 `Finish(state, err)` 结束时，框架在同一事务内写入 `pending_state`（与 `error`）并经 outbox 排入收尾步骤。收尾步骤负责处理剩余未完成的业务行（如导入把仍待处理的行计为未处理并累计进失败数）并写出结果；它的 `Prepare` / `Apply` 与普通步骤相同，但框架执行它时只核对状态与步骤号、不检查取消标记，`Apply` 结束后一律把任务置为 `pending_state`。`pending_state` 一经写入不再改变（约定 4），因此收尾恰好执行一次，不会因取消标记反复排入。收尾期间任务仍为 `running`。没有注册收尾步骤的任务，取消与 `Finish` 直接进入终态。
   - **失败**：除 `Finish` 以 `failed` 为目标（见上一条「收尾」）外，分两类。① 普通步骤以 `Fail(err)` 给出结果：这是步骤的正常结果，本次 `Apply` 的业务写入与 `failed` 在同一事务提交，消息 ack，不进 DLQ。② `Prepare`、`Apply` 或提交返回错误（含 panic 与超过 `HandlerTimeout`）：本步事务不提交。错误为永久错误（`mq.Permanent`、`ErrInvalidTask`）或已是最后一次投递（按 `NumDelivered` 与 MaxDeliver 判定）时，执行者先在新事务内把任务置为 `failed`（`error` 为原错误映射），再让消息按 `pkg/mq` 的规则进入 DLQ；其他错误退避重投。置失败的事务自身也失败时，永久错误在下次投递再试，最后一次投递则由约定 6 的清理置为 `failed`。普通步骤的 `Succeed` 与 `Fail`、第 ② 类失败、清理置失败都不经收尾。收尾步骤自身发生第 ② 类的永久错误或最后一次投递失败，或任务在收尾期间被清理时，任务直接进入 `failed`，不再进入 `pending_state` 的目标，这是「`pending_state` 一经写入不再改变」仅有的例外。以 `Fail`、第 ② 类失败或清理结束的任务没有收尾步骤写出的结果文件，只有 `error` 与已提交的累计计数，服务在 API 注释中写明。
   - **钩子**：两个钩子在 `NewStore` 时注入一次，Runner、Cleaner 与取消共用。任务进入任何终态（成功、取消、永久失败、最后一次投递失败、清理置失败）时，`pkg/lro` 在同一事务内调用 `OnTerminal(ctx, tx, task, state)`，由服务清理暂存行、扣减活动任务计数；事务提交后调用 `AfterTerminal(ctx, task, state) error`，由服务执行事务外的清理（如中止未完成的分片上传），返回的错误由框架计入 `iot_lro_after_terminal_errors_total` 并记日志、不重试，事务回滚时不调用。Runner 与 Cleaner 在自己的事务提交后自动触发；`RequestCancel` 运行在服务的事务内，服务必须在该事务提交后调用 `Store.Committed(ctx, task)`，由它计入终态指标并触发 `AfterTerminal`（任务没有在该事务内进入终态时不做任何事），事务回滚时不得调用。`NewStore(table, outboxWriter, StoreOptions{Service, OnTerminal, AfterTerminal, …})`：服务名决定 subject、ce-type、指标标签与系统写入的 `updated_by`；执行者为 `NewRunner(natsConn, store, transactor, RunnerOptions)`（需要连接以创建 `mq.Consumer`）。
6. **清理**：leader（`task-cleanup.<svc>`）以平台账号只读列出两类任务的 `(tenant_id, id)`：结束超过保留期（默认 30 天）的任务，与超过 `stuck_after` 未推进的排队中（按创建时间）或运行中（按 `progress_time`）任务；之后逐个租户以应用账号在 `InTx(tenant)` 中删除前者、把后者置为 `failed`（经终态钩子）。平台账号不写任何租户表，服务的用量表与暂存表不需要平台策略（PG-28 登记的平台任务，每次运行写一条平台审计）。构造为 `NewCleaner(store, platformLister, transactor, CleanerOptions) (*Cleaner, error)`，选主（`Elector`）与平台审计回调（`Audit`）必填。
7. **文件与下载**：经 `pkg/oss` 写入 `iot-exports`，对象键由服务端拼接（`TenantKey` 校验每段）：结果文件为 `{tenantId}/<svc>/<用途>/<任务 ID>/<文件名>`，客户端上传的源文件为 `{tenantId}/<svc>/uploads/<上传 ID>.<扩展名>`；上传使用预签名 PUT，长度、类型与签发者（对象元数据）签入 URL，创建任务时核对签发者等于调用方。任务资源**不含** URL，只含结果文件的元数据（大小、过期时间、是否过期），因此任务的创建与取消可以由 apigw 回放；下载地址由服务的专用方法（如 `Generate*TaskDownloadUrl`）签发：校验任务可见、文件已生成且未过期，写一条审计（不含 URL）后返回预签名 GET（默认 15 分钟，最长 1 小时），不落库、不写日志。`iot-exports` 设生命周期（7 天过期、未完成分片上传 1 天后中止，ADR-0013 约定 5；规则由部署中的 `weed admin` 与 `weed worker` 执行，ADR-0037 约定 3），过期按「结束时间 + 生命周期天数」判定，不访问对象存储。对象与任务行之间没有事务：先写对象再在事务内记录键，残留对象由生命周期删除。
8. **可见性**：任务结果可能包含创建者数据范围内的数据，因此任务按创建者隔离：数据范围为全部数据的调用方可以访问租户内全部任务，其他调用方只能访问自己创建的任务（`created_by` 等于调用方），其余一律按不存在处理；列表以同一条件过滤。服务在 API 注释中写明。
9. **配额与并发**：每租户活动任务数由服务的用量表按 PG-46 计数（终态钩子扣减）；全部副本合计的在途步骤由 durable 的 MaxAckPending 限定，也据此约束 outbox 的产出速率（同一服务的 outbox 只有一个 relay，大量任务记录会推迟其他事件的发布；有时效要求的事件由 relay 的优先 subject 先发布，`pkg/mq/outbox` 的 `RelayConfig.PrioritySubjects`，优先探测经 `mq_outbox` 上按 `(subject, id)` 的部分索引定位，代价与普通积压的大小无关，MQ-40，device 设计第 10 节）。
10. **推送**：任务状态或进度变化提交后，`pkg/lro` 经 core subject `rt.{tenant}.task`（`mq.RealtimeSubject`）发布 `iot.event.v1.TaskUpdate`，ce-type `iot.<svc>.<kind>.task_updated.v1`，供 push 转发（API-73）。它是实时提示而不是领域事件：至多一次，不经 outbox，不持久化，发布失败只计指标、不影响任务；客户端漏收时以任务的 Get 为准，乱序时按 `update_time` 保留较新的一条。push 只向同时满足两项条件的用户推送：持有该任务 Get 权限码，且按约定 8 可见该任务。由 P2 的 `pkg/lro` 实时推送任务（数据面契约 §16.9）交付，此前客户端以 Get 查询。

### 影响

**正面**

- 崩溃、重投、滚动升级都不会遗漏工作，库内副作用不重复；事务外的写入可能重做，按约定 3 可以安全重复；每步耗时有界，AckWait 取常规值。
- 业务服务只实现步骤函数与终态钩子，状态机、取消、失败、清理与指标（`iot_lro_*`）统一；iam、data、ota 直接复用。
- 结果文件不跨租户可达，也不越过创建者的数据范围；URL 短期有效、不落库，每次签发都有审计。

**负面**

- 每步一个事务与一条消息；下一步的消息要等 outbox relay 的下一次轮询（`pkg/mq/outbox` 默认 200 ms，空闲时退避到最长 2 s，MQ-41），并排在更早写入的 outbox 记录之后发布。每步的额外等待通常为百毫秒级，最长约 2 秒，outbox 有积压时更长（约定 9）。缓解：步骤按有界但足够大的数据量拆分，不拆成大量很小的步骤。本机实测 1 万行导入 22 步约 14 s（同时发布约 2 万条 outbox 记录），10 万行导出约 2.3 s（改动记录 0067）。
- 写对象存储的任务要自己维护分片检查点（`upload_id`、分片号与 ETag），实现比「一次写完整个文件」复杂。
- 任务表是租户表，清理需要平台账号只读列出（PG-28 登记）。
- 对象存储与数据库之间没有事务，依赖显式中止与生命周期清理残留对象。

### 确认方式

- `pkg/lro` 集成测试：步骤号去重；检查点与下一步消息同事务（模拟提交失败）；在任意步骤之间杀掉执行者后结果不变；取消在步骤事务内生效（取消提交后不再调用普通步骤的 `Apply`）；注册收尾步骤时取消与 `Finish` 先经收尾再进入目标终态；由取消触发的收尾恰好执行一次后到达 `canceled`；收尾中（目标 `failed`）再次取消时 `RequestCancel` 不改变任务并返回 `ErrFinished`，终态仍为 `failed`；五条终态路径都调用 `OnTerminal` 并在提交后调用 `AfterTerminal`（回滚时不调用）；最后一次投递置失败；步骤超过 `HandlerTimeout` 时按重投处理；清理只以平台账号读取、按租户写入，排队中与运行中的卡住任务都被清理。
- device 导入的集成测试与 e2e（P1 验收「导入任务」）。
- 推送：任务进度变化或进入终态后，订阅方在 5 秒内收到 `TaskUpdate`；发布失败不影响任务（P2）。

### 复审条件

- 出现跨服务编排的长任务（如租户注销 saga 的各服务回执）：本框架只覆盖服务内任务，saga 另行设计（P4）。
- 单租户任务量使 TASKS 流或任务表成为瓶颈。

## 各方案优缺点

### 方案 A

- 优点：原子、可恢复、无轮询；复用 outbox 与 TASKS；无新服务。
- 中性：服务需要把任务拆成有界的步骤。
- 缺点：每步一次消息往返；需要平台清理任务。

### 方案 B

- 优点：实现最简单。
- 缺点：崩溃后整任务重做，有副作用的任务（建设备、写审计）会重复；`pkg/mq` 的处理函数受 `HandlerTimeout`（≤ AckWait 的 80%）约束，`InProgress` 不能延长它，任务稍大就超时；长 AckWait 使重投变慢；进度与取消粒度粗。否决。

### 方案 C

- 优点：调度集中、可视化统一。
- 缺点：任务副作用在各服务库中，集中服务无法与之同事务提交，只能变成跨服务 saga；新增服务与跨服务依赖。否决。

### 方案 D

- 优点：不依赖 NATS。
- 缺点：需要按固定间隔轮询任务表（空轮询）、自行处理多副本的认领与租约；与已有的 outbox / TASKS 能力重复。否决。

### 方案 E

- 优点：功能完整（重试、可视化、长流程）。
- 缺点：引入重型依赖与独立的持久化集群，运维成本高；业务副作用仍要在服务库中保证幂等。否决。

## 相关链接

- 设计文档：[device 设计](../design/device.md) D14、§5.7、§6.8、§6.9、§6.10、§7.2、§8.5、§16；[P2 数据面共享契约](../design/data-plane.md) §5.15、§5.16、§6.3、§16.9；[iam 设计](../design/iam.md) §3
- 规范：API-70～73（[API 设计规范](../standards/api-design.md)）、MQ-24、MQ-32、MQ-45、MQ-48、MQ-60（[NATS 消息规范](../standards/messaging-nats.md)）、PG-28、PG-43、PG-46、SEC-62、SEC-65
- 相关 ADR：ADR-0004、ADR-0008（部分取代「幂等」第 3 条）、ADR-0013、ADR-0018、ADR-0037、ADR-0041
- 改动记录：[0057](../0057-device-design-and-contracts.md)、[0062](../0062-pkg-lro-outbox-priority.md)、[0067](../0067-device-import-export-tasks.md)、[0109](../0109-p2-dependent-adr-acceptance.md)
