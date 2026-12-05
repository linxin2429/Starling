# 0040 P1 apigw T2：吊销、uv、纪元、租户封禁与代租户

| 项目 | 内容 |
|---|---|
| 编号 | 0040 |
| 日期 | 2026-12-05 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [apigw 设计文档](design/apigw.md) §5.1、§5.4、§5.6、§5.7、§6.1、§6.2、§7.1、§7.2、§9、§12、§14、§16、§18（T2）；[ADR-0031](adr/0031-apigw-state-loss-detection-and-recovery.md)、[ADR-0032](adr/0032-apigw-delegation-read-audit.md)（均为提议）；上一份改动记录 [0039](0039-apigw-skeleton-gateway-auth.md)（T1） |

## 一、计划

### 1.1 背景与目标

T1（0039）交付了网关骨架，用户令牌签名校验之后的状态判定由 fail closed 的桩（503，带 `X-Tenant-Id` 为 403）代替，且 T1 不连接 NATS。T2 实现设计第 18 节 T2 行：

- 每个已认证用户请求一次 pipeline 读取 sid 吊销标记、uv 下限、纪元与封禁字段（本人租户、目标租户、`_synced`），按「吊销 → 封禁 → 刷新」的顺序判定；纪元缺失时 `SET NX` 初始化；
- `apigw-dom-token`、`apigw-dom-tenant` 两个 durable 消费者（`DeliverNew`、`OnGap`、`OnDeadLetter`、ack 前 `WAITAOF`）；
- 租户封禁哈希的事件合并（含 `tenant.created` 与跳变上限）与 `_gen` 全量重建（启动、未同步、未知租户、版本跳变、DLQ、周期对账），未知租户的有界等待；
- 代租户改写（目标停用时非 GET 拒绝）与代租户审计（ADR-0032：记录构造、同步发布、发布失败 503）；
- `apigw revocation reset-epoch`；
- T2 自己的启动钩子在后台连接 NATS（1s 起、上限 30s 退避，不阻塞就绪、不让进程退出）并 `VerifyStreams`（DOMAIN、DLQ），连接做成可共享组件供 T3 的 `app.changed` 广播使用；
- 为 T3 提供封禁哈希与纪元的读取端口和 AK 路径的判定方法（租户段预过滤、nonce 之后的封禁与纪元检查）。

### 1.2 范围

- 做（文件归属以设计第 18 节 T2 行为准）：
  - biz：`revocation.go`（用户状态判定 `Guard`、AK 路径判定、吊销事件应用、纪元维护、DLQ 后台处置）、`tenant_state.go`（事件合并、全量重建编排与每副本重建工作器、未知租户等待）、`delegation.go`（代租户目标解析与主体改写、审计记录构造与发布用例）、`revocation_ports.go`、`tenant_ports.go`，`mock/mock_{revocation,tenant}.go`；
  - data：`state_valkey.go`（状态读取 pipeline、纪元、吊销写入、封禁哈希写入与重建、`WAITAOF`）、`lua/{revocation,tenant}*.lua`、`iam_internal.go`（`ListTenantStates`）、`audit_publisher.go`；
  - service：`consumers.go`（两个 durable 的消息处理器）、`delegation_audit.go`（代租户审计中间件）；
  - server：`register_revocation*.go`（装配、共享 NATS 连接组件、后台组件）、`cmd_revocation.go`（`reset-epoch`）；
  - 测试：biz 表驱动单测（≥ 70%）、service 单测、data 集成测试（testcontainers Valkey）、装配与消息集成测试（Valkey + 进程内 NATS + 假 iam）。
- 不做：AK/SK（T3，只提供端口与判定方法）、限流与幂等（T4）、OpenAPI（T5）、部署接入与可观测资产（T6：compose、Valkey ACL、NATS 授权收紧、告警、runbook、e2e）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph server["server/register_revocation*.go"]
    LINK["natsLink（后台连接 + VerifyStreams，可共享）"]
    CT["apigw-dom-token 组件"]
    CN["apigw-dom-tenant 组件"]
    RB["重建工作器 / 启动重建 / 周期对账 / DLQ 处置"]
  end
  subgraph biz
    G["Guard（UserGuard + AK 判定）"]
    RA["RevocationApplier / Epochs"]
    TS["TenantStates（合并 + 重建）"]
    DA["DelegationAuditor"]
  end
  subgraph data
    SV["StateStore（Valkey，Lua + pipeline + WAITAOF）"]
    IS["TenantSource（ListTenantStates）"]
    AP["AuditPublisher（JetStream 同步发布）"]
  end
  LINK --> CT & CN & AP
  CT -->|"consumers.go"| RA
  CN -->|"consumers.go"| TS
  G --> SV
  G --> TS
  RA --> SV
  TS --> SV & IS
  DA --> AP
```

1. **状态读取**：`StateReader.ReadState` 以一次 pipeline 读取查询中要求的项（会话吊销与 uv、纪元、若干租户的封禁字段与 `_synced`），每次调用 200ms 上限（`stateValkeyCallTimeout`），失败计 `state_store_errors{op="read"}` 并返回 `ErrStateUnavailable`。用户判定顺序：代租户头校验（非 padm `TENANT_MISMATCH`、格式 `INVALID_ARGUMENT`）→ 读取 → `_synced` 缺失（触发异步重建，503）→ sid 吊销 → 本人租户（未知 → 有界等待重建；停用 → `TENANT_DISABLED`）→ 目标租户（未知 → 等待，确定不存在为 404；停用且非 GET → `TENANT_DISABLED`）→ 纪元（缺失则 `SET NX` 初始化，计 `missing`）→ uv 下限 → 纪元窗口 → 构造主体（代租户改写）。
2. **写入持久性**：消费者写入、纪元覆盖与 `_synced` 删除在同一连接上以 pipeline 发送写入与 `WAITAOF 1 <durable_replicas> <waitaof_timeout>`，计数不足即报错（不 ack）；Cluster 下经 `MasterForKey` 取键所在节点。`WAITAOF` 可能阻塞约 1 秒，超过请求路径客户端 200ms 的读超时，因此写入使用单独的 Valkey 客户端（读超时 = 200ms + `waitaof_timeout`）。
3. **纪元**：`{rev}` hash tag；请求路径 `SET NX`（值为脚本内 Valkey `TIME`）；`OnGap`（`consumer_gap`）、DLQ（`dlq`）与 `reset-epoch`（`manual`）覆盖并等待 `WAITAOF`。DLQ 处置由后台组件持有的待处理标记驱动，1s 起、上限 30s 退避重试直到成功。
4. **租户封禁**：单键 Lua 按版本合并（事件带跳变上限，全量结果不设上限）；重建 = begin（`HSETNX _gen`）→ 分页 `ListTenantStates`（游标失效从第一页重来）→ merge → finish（`_gen` 一致才写 `_synced`，否则 `lost`）。每副本一个重建工作器：请求合并、最小间隔、等待者只认「本请求到达后开始」的重建为确定结论，期间任一重建完成后表中出现该租户即放行。失败的重建（error 或 `lost`）由工作器按 1s 起、上限 30s 退避重新排队（开始间隔仍受最小间隔约束），直到一次成功。
5. **代租户审计**：路由 `audit = false` 且主体带 `htid` 时，缓冲后端响应，构造 `AuditRecord` 后经 JetStream 同步发布到 `audit.apigw.delegation.access`（等待 PubAck，超时取请求剩余截止时间与 `nats.publish_timeout` 的较小者），成功才写回；失败或 NATS 未连接返回 503。
6. **NATS**：`natsLink` 组件在 Run 内退避执行 `mq.Connect` 与 `VerifyStreams(DOMAIN, DLQ)`（不校验 AUDIT：T6 删除 `$JS.API.STREAM.INFO.AUDIT` 授权，审计只需发布权限），连接建立后供消费者组件、审计发布器与 T3 的广播订阅使用。nats.go 放弃重连（授权失败或用完 `max_reconnects`）、连接永久关闭时组件返回错误使进程退出，由编排系统重启，进程内不重建连接。
7. **T3 接入点**：`Guard.PrecheckTenant`（租户段预过滤）与 `Guard.CheckApp`（nonce 之后的封禁与纪元、nonce 恢复窗口）；装配结果经 `wireCtx` 上的一个字段共享（见 1.5）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw：替换 T1 的状态桩与 `reset-epoch` 桩；新增后台组件（NATS 连接、两个 durable、重建、对账、DLQ 处置） |
| API / proto | 不改 proto；新增代租户审计的发布（`audit.apigw.delegation.access`，`iot.event.v1.AuditRecord`） |
| 数据库 / 迁移 | 无；Valkey 键 `iot:apigw:{rev}:*`、`iot:apigw:tenant:states`（设计第 7.1 节） |
| 事件契约 | 消费 `dom.iam.token.revoked`、`dom.iam.tenant.{created,disabled,enabled}`；发布审计 |
| 配置 / 部署 | 只使用 T1 已定义的键；部署接入在 T6 |

### 1.5 风险与回滚

- T3 需要与 T2 共享 NATS 连接与判定对象，而钩子之间只共享 `wireCtx`（T1 的 `wire.go`）：计划在 `wireCtx` 上增加一个字段承载 T2 的装配结果，作为对 T1 文件的最小越界修改，在 2.2 记录。
- 回滚：恢复 `register_revocation.go` 与 `cmd_revocation.go` 的桩、删除 T2 新增文件；Valkey 中的状态键可整体删除（apigw 下次启动重建）。

### 1.6 验证方式

- `services/apigw`：golangci-lint（含 `integration` 标签）、`go test -race -shuffle=on`（biz ≥ 70%）、`go test -race -tags integration ./...`；
- 集成用例（设计第 16 节中属于 T2 的部分）：Lua 与 pipeline、slot 一致、`WAITAOF` 满足与 `appendonly no` 报错；消息：重复投递幂等、`DeliverNew`、Permanent 与超过 MaxDeliver 进 DLQ 后纪元被覆盖 / 表完成重建、删除 durable 后纪元被覆盖、序号缺口后 `_synced` 被删除并重建、NATS 停止时启动就绪且恢复后 durable 追平；装配：强制下线 `SESSION_REVOKED`、uv `TOKEN_REFRESH_REQUIRED`、删除纪元 / 封禁哈希后强制刷新 / 503 → 重建、租户停用与启用、代租户（非 padm、格式、未知租户回源成功、确定不存在 404、目标停用非 GET 拒绝）、伪造极大版本 `enabled` 后真实 `disabled` 仍生效、代租户审计发布成功与失败 503；断言第 18 节列出的指标计数；
- `make lint`、`make test`、`make test-integration`、`make ci`（含 `cover-diff`）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/apigw/internal/biz/revocation_ports.go`、`tenant_ports.go` | `StateReader`（一次读取会话吊销、uv、纪元与封禁字段）、`EpochStore`、`RevocationWriter`、`TenantStateStore`、`TenantStateSource`、`AuditPublisher` 与指标端口；`//go:generate` 写在各自文件中 |
| 新增 | `services/apigw/internal/biz/mock/mock_{revocation,tenant}.go` | mockgen 生成 |
| 新增 | `services/apigw/internal/biz/revocation.go` | `Guard`（实现 `UserGuard`；T3 用的 `PrecheckTenant`、`CheckApp`）、`Epochs`、`RevocationApplier`、`Recovery`（DLQ 待处理标记与后台处置）、`RetryUntil` / `Backoff` |
| 新增 | `services/apigw/internal/biz/tenant_state.go` | 租户事件合并（跳变上限）、每副本重建工作器（请求合并、最小间隔、`_gen` begin / finish、游标失效重来）、未知租户的有界等待、周期对账 |
| 新增 | `services/apigw/internal/biz/delegation.go` | `X-Tenant-Id` 校验、`Delegate` 主体改写、代租户审计记录构造与发布用例 |
| 新增 | `services/apigw/internal/biz/{revocation,tenant_state,delegation}_test.go`、`revocation_helpers_test.go`、`revocation_internal_test.go` | 表驱动单测与内存替身（Fake 时钟） |
| 新增 | `services/apigw/internal/data/state_valkey.go`、`lua/{revocation_epoch,revocation_uv,tenant_merge,tenant_begin,tenant_finish}.lua` | Valkey 状态表：读 pipeline（200ms 上限）、纪元 `SET NX` / 覆盖、吊销写入、封禁哈希合并与重建、写入后同一连接 `WAITAOF`（Cluster 下 `MasterForKey`，计数不足为 `ErrDurabilityInsufficient`）；键名常量与 `SessionKey` / `UserVersionKey` |
| 新增 | `services/apigw/internal/data/iam_internal.go` | `ListTenantStates` 客户端（`INVALID_ARGUMENT` → `ErrPageTokenInvalid`） |
| 新增 | `services/apigw/internal/data/audit_publisher.go` | 代租户审计转换为 `AuditRecord` 并同步发布到 `audit.apigw.delegation.access` |
| 新增 | `services/apigw/internal/data/state_valkey_integration_test.go`、`iam_internal_test.go`、`audit_publisher_test.go` | testcontainers Valkey（AOF；请求路径与状态写入两个客户端，与生产划分一致）、`TestStateKeys` 另起 cluster-enabled 容器以 `CLUSTER KEYSLOT` 校验 slot、bufconn 假 iam、进程内 NATS |
| 新增 | `services/apigw/internal/service/consumers.go`、`delegation_audit.go` 与测试 | 两个 durable 的消息处理器；代租户审计中间件（缓冲后端响应，PubAck 后写回） |
| 修改 | `services/apigw/server/register_revocation.go` | 替换 T1 的桩：装配状态表、用例、代租户审计与后台组件 |
| 新增 | `services/apigw/server/register_revocation_nats.go` | 共享 NATS 连接组件 `natsLink`（后台退避连接 + `VerifyStreams(DOMAIN, DLQ)`；连接永久关闭时返回错误使进程退出；`Component` 包装依赖连接的组件） |
| 新增 | `services/apigw/server/register_revocation_nats_test.go` | `natsLink` 单测（进程内 NATS + Fake 时钟）：stream 缺失时关闭连接并退避重试、`build` 失败与组件意外结束后退避重建、连接永久关闭时 Run 返回错误、ctx 取消时正常退出 |
| 修改 | `services/apigw/server/cmd_revocation.go`、`cmd_revocation_test.go` | 实现 `apigw revocation reset-epoch`（覆盖纪元并等待 `WAITAOF`）；`errMissingConfigFlag`；`stateWriterConfig` 单测 |
| 新增 | `services/apigw/server/register_revocation_integration_test.go` | 装配、消息与故障注入集成测试（见 2.3） |
| 修改 | `services/apigw/server/wire.go` | `wireCtx` 增加字段 `revocation`（见 2.2 第 1 条） |
| 修改 | `services/apigw/internal/biz/auth.go`、`auth_test.go` | `X-Tenant-Id` 格式非法按原因标记计入 `tenant_mismatch`（见 2.2 第 2 条） |
| 修改 | `services/apigw/conf/conf.go` | `cache.pool_size` 校验的错误消息改为说明状态写入客户端的连接池（见 2.2 第 6 条） |
| 修改 | `pkg/mq/conn.go`、`conn_test.go` | 新增只读访问器 `Conn.Closed()` 与单测（见 2.2 第 13 条） |
| 修改 | `services/apigw/server/server_integration_test.go` | `TestStubsFailClosed` 改为验证真实状态判定的 fail closed（见 2.2 第 3 条） |
| 修改 | `services/apigw/internal/service/gateway_test.go` | 传输层键加入 `grpc-accept-encoding`（见 2.2 第 4 条） |
| 修改 | `services/apigw/go.mod`、`go.sum` | `make tidy` 结果：uuid、go-redis、nats.go、testcontainers-go 与其 valkey 模块转为直接依赖，测试依赖 nats-server 等；均为仓库已有依赖，没有新增第三方依赖 |
| 修改 | `docs/design/apigw.md`（§5.4 审计字段表、未知租户时序图与说明、§5.6 时序图、§6.1 纪元计数、§7.1 持久性、§10 `cache` 行、§12「NATS 不可用」行、§14 `auth_requests` 与 `epoch_resets` 标签说明、告警 runbook 说明）、`docs/adr/0032-apigw-delegation-read-audit.md`（约定 3） | 见 2.2 第 2、5、6、7、10、12、13 条 |
| 新增 | `docs/0040-apigw-revocation-tenant-delegation.md` | 本记录 |

### 2.2 与计划的偏差

1. **越界修改 `server/wire.go`（T1 文件）**：钩子之间只共享 `wireCtx`，T3 需要复用 T2 的 `Guard`（AK 路径的封禁、纪元与 nonce 恢复窗口判定）与同一个 NATS 连接（`app.changed` 广播）。在 `wireCtx` 上增加一个字段 `revocation *revocationStage`（两行），由最先执行的 `registerRevocation` 填充。**T3 接入方式**：`w.revocation.guard.PrecheckTenant(ctx, akTenant)`（缓存未命中、回源之前：`PrecheckActive` 才回源，`PrecheckDisabled` / `PrecheckUnknown` 返回 `SIGNATURE_INVALID`，错误为 503）；nonce 占用之后 `w.revocation.guard.CheckApp(ctx, appTenant, signedAt)`（`TENANT_DISABLED`、`SIGNATURE_EXPIRED`、未知租户回源、503）；广播以 `w.revocation.nats.Component("iam-broadcast", func(conn *mq.Conn) (app.Component, error) { return iamclient.NewBroadcast(conn, …) })` 创建并作为钩子的返回组件，连接建立前不运行、出错后退避重建。
2. **越界修改 `internal/biz/auth.go`（T1 文件）**：`AuthResultOf` 把 `X-Tenant-Id` 格式非法（`INVALID_ARGUMENT`）计入 `tenant_mismatch`；否则会落入兜底的 `unavailable`，把客户端错误计成存储不可用。`errorx.Error` 的 `errors.Is` 只比较 reason，因此 `ErrTenantHeaderInvalid` 带私有原因标记（与 `ErrTenantUnknown` 的做法相同），`AuthResultOf` 按标记识别，其他 `INVALID_ARGUMENT`（如 T3 AK 路径的参数错误）仍计 `unavailable`。**计数口径**：`iot_apigw_auth_requests_total{result="tenant_mismatch"}` 含 `X-Tenant-Id` 被拒的两种情况，主体不是 padm 用户（403 `TENANT_MISMATCH`）与格式非法（400 `INVALID_ARGUMENT`）；已同步设计 §14。
3. **越界修改 T1 的 `server_integration_test.go`**：`TestStubsFailClosed` 依赖的状态桩已被替换；`stubGuard` 选项改名为 `keepGuard`（使用钩子装配的真实 `Guard`），用例改为签发 UUID 形式的令牌，在租户状态表从未同步（`iam_internal` 不可达）时断言 503 + `Retry-After: 1`，其余断言不变。令牌中的 `tid`、`sid`、`sub` 不是 UUID 时 `Guard` 按 `TOKEN_INVALID` 拒绝（iam 签发的都是 UUID，吊销键使用紧凑十六进制）。
4. **T1 的 `internal/service/gateway_test.go`**：service 包新引入 `pkg/mq` 后进程内注册了压缩器，gRPC 自动带 `grpc-accept-encoding`；把它加入单测的传输层键（与 server 集成测试一致），出站白名单逻辑不变。
5. **代租户审计的 `action` 固定为 `access`**：设计与 ADR-0032 约定 3 原写「从 RPC 名推出的动词」，但 iam-audit 校验 `action` 必须等于 subject 末段（`audit.apigw.delegation.access`），否则记录进 DLQ。保留设计规定的 subject，`action` 取 `access`，具体读操作由 `method`（RPC 全名）区分；同步修改设计 §5.4 字段表与 ADR-0032 约定 3（仍为提议状态）。
6. **等待 `WAITAOF` 的写入使用单独的 Valkey 客户端**：请求路径客户端的读超时为 200ms（D4），而 `WAITAOF` 在 everysec 下最长阻塞约 1 秒，同一 pipeline 的应答会被读超时截断。消费者写入、纪元覆盖、`_synced` 删除与 `reset-epoch` 改用读超时 = `cache.read_timeout` + `state_store.waitaof_timeout` 的客户端（`valkey-state-writer`，连接池独立）。写入客户端沿用 `cache.pool_size`，T1 `conf` 中「须大于两个消费者并发之和」的校验仍约束写入客户端的连接池，请求并发不再占用该池；T1 文件的越界修改只有 `conf.go` 中该校验的错误消息（改为说明写入客户端的连接池）。已同步设计 §7.1 与 §10 `cache` 行（删除「+ 请求并发」）。
7. **重建工作器的最小间隔以「推迟」实现**：间隔内到达的请求并入下一次重建，在间隔到期后执行，而不是丢弃；未知租户的等待者只把「本请求到达之后开始」的重建当作确定结论，期间任一重建完成后表中出现该租户即放行；受最小间隔限制在等待时长内开始不了新重建时返回 503。已同步设计 §5.4 的时序图（放行分支为「期间任一重建完成后表中出现 T」）与说明段落。
8. **依赖 NATS 的组件出错后退避重建**：`mq.Consumer` 在 durable 被删除等不可恢复错误时返回错误；`natsLink.Component` 不让它结束进程，而是 1s 起、上限 30s 退避后重新确保 durable（durable 将新建 → `OnGap` 覆盖纪元）。集成测试以「运行中删除 durable」验证。
9. **代租户审计发布不随客户端断开取消**：发布 context 去掉客户端取消、保留请求截止时间，再与 `nats.publish_timeout` 取较小者；避免客户端断开被计为审计失败（`IotApigwDelegationAuditFailing`）。
10. **`reset-epoch` 的计数**：运维子命令是独立进程，`iot_apigw_revocation_epoch_resets_total{reason="manual"}` 不会出现在 `apigw serve` 的指标中、`IotApigwRevocationEpochReset` 不会触发；子命令输出新纪元（时间与毫秒值）。已同步设计 §6.1、§14 标签说明与告警 runbook 的说明。
11. **启动重建总是执行**：不区分 `_synced` 是否存在，统一在后台退避执行一次（已同步的表上重建不影响请求）。
12. **`apigw-dom-token` 启动时不写纪元**：设计 §5.6 时序图中 durable 已存在且无缺口的分支原写 `SET NX` 纪元，与 ADR-0031 约定 3（其余情况下纪元只在缺失时由请求路径写入）及设计第 6.1 节、状态机、键表不一致；按 ADR 实现，启动不写纪元，已同步修正 §5.6。纪元缺失的任何情形都由请求路径 `SET NX` 在判定前初始化，安全性不变。
13. **越界修改 `pkg/mq`（不在 T2 文件清单内）：新增只读访问器 `Conn.Closed()`**：`natsLink` 需要发现 nats.go 放弃重连（同一服务器连续两次相同授权错误或用完 `max_reconnects`）后的永久关闭，此时 Run 返回错误使进程退出，由编排系统重启（不在进程内重建连接，避免消费者与审计发布器长期挂在死连接上）。没有其他干净的检测方式：`Watch` 没有 closed 事件，经 `WithNATSOptions` 传入 `nats.ClosedHandler` 会覆盖 mq 自己的 `onClosed`，使 `Close` 永久等待。已同步设计 §12「NATS 不可用」行。
14. **`TestDelegation` 不断言未知租户回源重建的 trigger**：提交门禁中 `make test-integration` 一次失败，原因是 `trigger="unknown_tenant"` 的成功重建计数为 0。按第 7 条的合并语义，回源请求会并入尚未开始的其他重建（如 durable 创建后 `OnGap` 触发的 `unsynced`），也可能由期间完成的其他重建放行，trigger 不确定，属于测试断言过严而非实现缺陷。用例改为断言放行前有一次在 iam 写入之后成功完成的重建（任意 trigger 的 `result="ok"` 计数增加）；未知租户的 trigger 与合并行为由 biz 单测覆盖。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `cd services/apigw && golangci-lint run --build-tags integration ./...` | 0 issues |
| `cd services/apigw && go test -race -shuffle=on -count=1 -cover ./...` | 全部通过；biz 98.6%、service 99.2%、conf 100%。新增与修改的单测：重建失败（error 两次、`lost` 一次）后工作器无新请求也按 1s / 2s 退避重试，开始间隔受最小间隔约束，成功写入 `_synced` 后不再排队（`unsynced/error` 2 次、`unsynced/ok` 1 次）；未知租户等待中更早的重建完成但没有租户时继续等待本请求的重建（之后出现则放行，仍不存在则 404）、重建后读表失败或表未同步为 `tenant_unknown`；等待中请求取消返回 `context.Canceled`（`CANCELLED`，认证结果 `unavailable`，不计 `tenant_unknown`）；`Guard.Check` 与 `CheckApp` 纪元缺失且 `SET NX` 失败为 503、不计 `missing`；`TestRecovery` 两次置位在 Run 启动前合并、成功后不再执行，Run 不重复记录 action 的失败日志；`AuthResultOf`：`X-Tenant-Id` 格式非法（含包装）计 `tenant_mismatch`、其他 `INVALID_ARGUMENT` 计 `unavailable`；代租户审计路径变量含非法 UTF-8 时替换为 U+FFFD；`natsLink` 单测（stream 缺失时连接不可见、组件不创建，补齐后建立；`build` 失败与组件意外结束后退避重建；连接永久关闭时 Run 返回错误、ctx 取消时返回 nil）；`stateWriterConfig` 读超时 = 200ms + 1500ms 且其余参数不变；`reset-epoch` 缺少 `--config` 按 `errMissingConfigFlag` 断言；pkg/mq `TestConnClosedChannel` |
| `cd services/apigw && go test -race -shuffle=on -count=20 ./internal/biz/`；`go test -race -run 'TestRecovery$' -count=3000 ./internal/biz/` | 均通过，0 失败 |
| `go test -race -count=1 -tags integration ./internal/data/` | 通过：空表读取、纪元 `SET NX` 与覆盖（值取 Valkey `TIME`、无 TTL）、吊销条目 TTL 与 uv 取最大值、事件合并（跳变上限边界、无条目以 0 为基准）与全量合并不设上限、`_gen` 共用 / 中途丢失 `lost` / 失效后旧重建不能完成、条目格式非法 fail closed、吊销键与纪元 `CLUSTER KEYSLOT` 相同（cluster-enabled 容器）、`WAITAOF` 副本计数不足（`waitaof_timeout` 1100ms 长于请求路径客户端 200ms 读超时，四个写入路径都得到 `ErrDurabilityInsufficient` 而不是 i/o 超时，证明写入走状态写入客户端）与 `appendonly no` 报错、Valkey 不可达 1 秒内 `UNAVAILABLE` 并计 `state_store_errors{op}` |
| `go test -race -count=2 -tags integration ./server/` | 通过（两轮）：强制下线 `SESSION_REVOKED`、uv `TOKEN_REFRESH_REQUIRED`、重复投递幂等、过期事件跳过、Permanent 进 DLQ 后纪元覆盖（`dlq`）；租户停用 / 启用、伪造极大版本 `enabled` 被拦截（`rejected_jump` + `version_jump` 重建）后真实 `disabled` 生效、`tenant.created` 入表、Permanent 进 DLQ 后重建（`dlq`）；删除封禁哈希 503 → 重建、删除纪元后旧令牌强制刷新、表丢失期间的停用在重建后生效；代租户（非 padm 403、格式 400、改写主体、`audit = false` 写审计且字段正确、`audit = true` 不重复写、目标停用 GET 放行 / DELETE 拒绝、未发事件的新租户回源成功、不存在 404、审计发布失败 503 且不返回后端响应）；NATS 中断时启动、就绪、处理已认证请求（代租户审计 503），恢复后 durable 创建、纪元覆盖并追平事件；durable 存在但消息已被删除（序号缺口）时启动覆盖纪元、删除 `_synced` 与 `_gen`（请求 503）并在重建后恢复；两个副本共用 NATS 与 Valkey 都能就绪，第二个副本重建期间两边都不返回 503，运行中删除 durable 后组件退避重建并覆盖纪元；Valkey 中断：已认证 1 秒内 503、匿名可用，租户事件超过 MaxDeliver 进 DLQ、恢复后重建完成处置，非法吊销事件（tenant_id 与 ce-tenant 不一致）在中断期间 Permanent 进 `apigw-dom-token` 的 DLQ、中断期间纪元覆盖不完成、恢复后纪元覆盖（`dlq`，纪元晚于事件发布时间），吊销事件恢复后生效；吊销事件在 Valkey 中断时超过 MaxDeliver 进 DLQ（缩短 user_token.ttl / entry_ttl / 退避），恢复后纪元覆盖（`dlq`）；Valkey 只接受连接不应答时 1 秒内 503；`reset-epoch` 覆盖纪元。断言了 `revocation_events`、`revocation_lag`、`revocation_epoch_resets`、`tenant_state_events`、`tenant_state_lag`、`tenant_state_rebuilds`、`state_store_errors`、`delegation_audit` 与 `iot_mq_dlq_messages_total` 的计数 |
| `make test-integration` | 首次运行 `TestDelegation` 因 trigger 断言失败（见 2.2 第 14 条）；修正后 `go test -race -count=5 -tags integration -run 'TestDelegation$' ./server/` 与 `-count=3 ./server/` 全部通过；重跑 `make test-integration` 全部模块通过（含 `services/iam` 与 `test`），`services/apigw/server` 集成覆盖率 72.8%（`-coverpkg=./...`） |
| `make ci`（lint、docs-lint、test、test-scripts、cover-check、cover-diff、secrets） | 退出码 0；`services/apigw/internal/biz/` 覆盖率 98.64%；变更行覆盖率 92.92%（1076/1158，基线 main）；`register_revocation_nats.go` 中 stream 校验失败、`build` 失败与组件意外结束三处分支已覆盖，`awaitTenant` 的继续等待、ctx 取消与读表失败分支已覆盖；gitleaks 无泄露 |

### 2.4 遗留问题与后续事项

- T3：按 2.2 第 1 条接入 `Guard.PrecheckTenant` / `Guard.CheckApp` 与 `natsLink.Component`。
- T6：Valkey ACL 集成测试确认 `WAITAOF` 可用；`deploy` 中的 Valkey 必须开启 AOF（`appendonly no` 时消费者不 ack，已由集成测试确认报错）；observability.md 登记指标；runbook 说明 `reset-epoch` 的输出与 `manual` 计数只在子命令输出中体现（2.2 第 10 条）。
- 以等价用例覆盖的第 16 节用例：
  - 「回调成功、durable 尚未创建时杀掉进程，重启后纪元仍被覆盖」与「删除 durable 后重启 apigw，纪元被覆盖」：重启与运行中重建走同一条路径（`runOnce` → `mq.NewConsumer` → `Run` → `checkGap`），两次运行之间不保留任何状态。由以下用例覆盖：`TestNATSRecovery`（纪元已存在、durable 缺失，消费者首次 Run 覆盖纪元，`consumer_gap`）；`TestReplicas`（运行中删除 durable，组件重建并覆盖纪元）；pkg/mq 的 `TestConsumerOnGap` 第 1 例与 `TestConsumerEnsureCanceledDuringBackoff`（durable 只在回调成功后创建，回调失败或 ctx 取消时不创建）。
  - 两个 durable 的「drain 不丢」：由 pkg/mq 的 `TestConsumerGracefulDrain` 覆盖。apigw 没有自己的 drain 逻辑，NATS 连接在全部组件退出后于 OnStop 关闭。
  - 「Valkey 停机超过 8 分钟后恢复」以「Valkey 中断期间发布吊销与停用事件、恢复后生效」代替（时长不影响判定逻辑）。
- 不在本任务的第 16 节用例：`app.changed`（T3）、ACL（T6）、刷新尖峰（T4）。
