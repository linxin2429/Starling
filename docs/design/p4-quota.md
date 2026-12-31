# P4 配额、计量、统计与仪表盘设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/iam`（限额来源）、`services/data`（用量与统计），执行配额的 device、product、rule、command、ota、pki、connector、processor，共享库 `pkg/quota`、`pkg/usage`、`pkg/iamclient` |
| 负责人与评审人 | 配额专题设计者 / 架构组、iam、data、connector、processor、运维 |
| 状态与日期 | 设计已确定，2026-12-28 |
| 实施阶段 | P4，批次 1 交付见[QT-1](../0277-p4-quota-contracts.md)、[QT-2](../0283-p4-quota-usage-libraries.md) |
| 批次 2 | [QT-3、QT-5、QT-9](../0352-iam-quota.md)，存量环境见[保留限额手册](../ops/runbooks/iam/quota-preserve.md) |
| 关联决策 | [ADR-0066](../adr/0066-tenant-quota-and-usage.md)、[ADR-0044](../adr/0044-scheduler-timer-quota-approximation.md)、[ADR-0026](../adr/0026-session-refresh-family-and-revocation-fanout.md) |
| 契约 | [P4 跨服务契约](p4-contracts.md)第 4.4、8.1、9、10 节。配额键、权限码、内部方法、Valkey 键、开关与上线顺序以它为准 |
| 相邻专题 | [设备凭据](p4-credentials.md)、[网关](p4-gateway.md)、[设备数据与文件](p4-device-ops.md)、[Jobs](p4-jobs.md)、[OTA](ota.md)、[IAM](p4-iam.md)、[数据面](p4-dataplane.md)、[清理与注销](p4-purge.md)、[部署与运维](p4-operations.md)、[验收](p4-acceptance.md) |
| 改动记录 | [0265](../0265-p4-detailed-design.md) |

## 1. 背景

一个试用租户把 10 万台测试设备接到平台上。所有租户的上限相同，平台无法按付费档位区分，也没有办法阻止它占满连接。另一个租户问「我这个月用了多少条消息」，平台无法回答：处理量指标不区分租户，报文日志默认只记录异常报文，并且只保留 15 天。

- **现状**：限额写在各服务的部署配置里，所有租户相同。`devices_per_tenant` 10 万，`products_per_tenant` 1000，`tsl_bytes_per_tenant` 1 GiB，应用数固定 1000。日消息数、在线连接数、规则数、用户数都没有上限。套餐只决定数据保留时间与功能开关。用量没有历史，也没有统计接口。
- **上下游**：文件、升级包、子设备、任务、租户 CA 的配额由各自专题实现，本文规定它们共用的写法、限额来源与初值。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| QT-G1 | 限额按套餐区分，并可按租户调整 | 修改套餐或覆盖值后，全部执行方在 5 秒内（P99）使用新值，丢失广播时不超过 5.5 分钟 |
| QT-G2 | 精确类配额在并发下不超发 | 限额 L、已用 L−1 时并发 32 个请求，恰好 1 个成功，其余返回 `QUOTA_EXCEEDED` |
| QT-G3 | 近似类配额的超发有上界且可测 | 日消息数超发不超过第 8.4 节的公式，排队指令数超发不超过第 6.4 节的公式 |
| QT-G4 | 配额检查不成为新的故障点 | Valkey 或 iam 停止 10 分钟，建连与上行的结果与未启用配额时一致。已缓存限额的租户，创建类操作照常 |
| QT-G5 | 用量可查、可对账 | 任一已结束 UTC 日的消息总量，与 processor 首次处理的报文数一致，误差只来自第 8.5 节列出的崩溃窗口 |
| QT-G6 | 用量采样不影响数据面 | 10 万租户时一轮采样在 4 分钟内完成，各提供方平均每秒收到的读取请求不超过 4 次 |
| QT-G7 | 用量逼近上限时租户管理员收到告警 | 任一受监控的配额达到 90%，10 分钟内产生告警，回落到 80% 后解除 |
| QT-G8 | 首页统计与用量查询可用 | 100 万设备的租户，概览接口缓存未命中时 P95 不超过 3 秒，命中时不超过 200 毫秒 |

## 3. 范围与非目标

| 不做 | 理由或归属 |
|---|---|
| 金额、账单、按量计费 | P10 商业化。用量只有数量，没有单价，不保存金额字段 |
| 套餐的在线编辑 | 套餐随发布变更并留在 git 历史，归 [IAM](p4-iam.md) 的非目标 |
| 「不限量」取值 | 每个键都是正整数。没有上限的资源在故障或滥用时无法保护，需要更大时给具体数值 |
| 超出限额后自动停用租户或删除数据 | 降级后只拒绝新增，已有资源由租户自行处理 |
| 分区内按租户的公平调度（processor Q3、MQ-57） | P4 不做，理由与剩余风险见[数据面](p4-dataplane.md)第 7.5 节 |
| apigw 执行租户配额 | 请求速率限制已有，资源配额由资源所属服务判断，apigw 只透传错误 |
| 按 `msg_log` 统计用量 | 默认只记录异常报文，允许丢弃，只保留 15 天，不能作为用量依据。只用于第 13.3 节的异常报文排行 |

## 4. 架构

### 4.1 组件

```mermaid
flowchart LR
  subgraph iamsvc["iam"]
    PLAN["plans.yaml<br/>套餐限额"]
    TEN[("tenant.quota_overrides<br/>租户覆盖值")]
    IRPC["BatchGetTenantQuotas"]
    PLAN --> IRPC
    TEN --> IRPC
  end
  subgraph exact["按数据库事务计数"]
    DEVS["device、product、rule<br/>command、ota、pki"]
  end
  subgraph hot["按 Valkey 计数"]
    CON["connector<br/>在线连接"]
    PROC["processor<br/>日消息"]
  end
  VK[("Valkey<br/>iot:node:conn、iot:proc:quota")]
  subgraph datasvc["data"]
    SMP["data-writer<br/>usage-sample.data（选主）"]
    TD[("TDengine<br/>iot_ops.usage")]
    API["data-api<br/>用量、统计、仪表盘"]
    SMP --> TD --> API
  end
  RULE["rule 安全告警"]
  IRPC -->|"QuotaCache"| DEVS
  IRPC -->|"QuotaCache"| CON
  IRPC -->|"QuotaCache"| PROC
  TEN -.->|"dom.iam.tenant.updated 广播"| DEVS
  TEN -.->|"广播"| hot
  CON --> VK
  PROC --> VK
  VK --> SMP
  DEVS -->|"BatchGetTenantUsage"| SMP
  IRPC --> SMP
  SMP -->|"dom.data.security.sampled"| RULE
```

限额只有一个来源，计数留在资源所在的服务，用量汇总只供查询与告警。汇总结果不参与任何一次放行判断，因此采样中断不影响业务。

### 4.2 关键决策

| 编号 | 决策 | 理由 |
|---|---|---|
| K1 | 限额等于套餐默认值加租户覆盖值，由 iam 计算有效值后返回 | 执行方不需要认识套餐，调整单个租户不必新增套餐 |
| K2 | 执行方缓存限额，用领域事件广播加速失效 | 建设备、建连、上行都不能依赖一次跨服务调用。广播丢失时靠 5 分钟有效期收敛 |
| K3 | 高频且要求精确的计数用单行条件更新，低频计数锁住租户级行后按实际行数计数 | 后者没有累计误差，也不需要给存量数据回填计数行，iam 的角色与应用上限已采用这种写法 |
| K4 | 排队指令使用带有效期的实际行数计数 | 单行计数器使单租户入队从 1538 次/秒降到 202 次/秒（第 16.1 节实测） |
| K5 | 在线连接由每个节点登记自己的绝对数，建连时一次 Lua 判定 | 单一计数器在节点崩溃后无法归零。按节点登记，到期即失效 |
| K6 | 日消息由每个 processor 进程登记自己的绝对累计，判断使用上次汇总加本地增量 | 重复写入同一绝对值不会多计，热路径不增加逐条往返 |
| K7 | 用量由 data 定时读取绝对值 | 契约 R7。读取失败只缺少一个点，下一次读到的仍是正确的累计 |
| K8 | 依赖不可用时，写数据库的控制面操作返回 `UNAVAILABLE`，建连与上行放行 | 前者可以稍后重试，后者中断会丢失设备数据 |

### 4.3 改动位置

| 模块 | 新增或修改 |
|---|---|
| `pkg/quota`（新增） | `keys.go`：配额键常量、取值上限与校验。`estimate.go`：由 `services/scheduler/internal/biz/quota.go` 移出的带有效期计数，限额改为每次调用传入。scheduler 改用它，行为不变 |
| `pkg/usage`（新增） | `iot:node:conn`、`iot:proc:quota` 的键构造、值编解码与批量读取。connector、processor、data 共用 |
| `pkg/iamclient` | 新增 `quotas.go`：`QuotaCache` 与 `dom.iam.tenant.updated` 的 `Handler`，复用现有 `NewBroadcast` |
| `services/iam` | 本专题：目录解析、租户覆盖值、`BatchGetTenantQuotas`、存储档位修改、`quota preserve` 子命令。用户与应用的扣减、iam 的 `BatchGetTenantUsage` 由 [IAM](p4-iam.md) 的 IA-12 实现 |
| `services/data` | `internal/biz/usage`（采样）、`internal/biz/stats`（查询与统计）、`internal/biz/dashboard`，`iot_ops.usage` 登记到固定表清单 |
| device、product、rule、command、connector、processor | 见第 6～8 节 |
| 部署 | 调用关系：processor 新增到 iam。data-writer 已连接 iam 与 product，新增到 device、rule-eval、command、ota、pki。NATS：各执行方账号与 data-api 允许订阅 `dom.iam.tenant.updated`，data-writer 允许发布 `dom.data.security.sampled`。Valkey ACL 见第 11.3 节。清单见[部署与运维](p4-operations.md) |

## 5. 限额模型与分发

### 5.1 套餐与覆盖值

`services/iam/internal/data/catalog/plans.yaml` 的每个套餐增加 `quotas`，键为契约 §9.1 的全部 17 个。例：

```yaml
  - code: standard
    default_storage_tier: d90
    features: [open_api]
    quotas:
      devices_per_tenant: 100000
      online_connections_per_tenant: 100000
      uplink_messages_per_day: 1000000000
      # 其余 14 个键同样必填
```

- 目录解析沿用严格模式。缺键、多出的键、非整数或越界都使 iam 启动失败。内部套餐 `platform` 也要给出全部键。
- 取值范围为 1～10^15，`sub_devices_per_gateway` 另外不超过 1500（协议 §9.1）。
- `tenant` 表增加 `quota_overrides`，只保存与套餐不同的键。有效值 = 覆盖值，没有覆盖时取套餐值。计算函数 `EffectiveQuotas` 位于 `services/iam/internal/biz/quota.go`，`BatchGetTenantQuotas`、`Tenant.quotas` 与 iam 自己的用户、应用扣减共用。
- `UpdateTenant` 的 `update_mask` 增加 `quota_overrides`，整体替换，规则与 `feature_overrides` 相同。需要 `iam:tenant:update`，只有平台租户的用户可以调用。平台租户自身的套餐与覆盖值不可修改，返回现有的 `PLATFORM_TENANT_PROTECTED`。
- 修改套餐不改变已有的覆盖值，被覆盖的键不会随新套餐变化。需要按新套餐执行时，在同一请求中同时提交 `plan` 与新的 `quota_overrides`。
- `Tenant.quotas` 为输出字段，返回全部键的有效值。`Plan.quotas` 返回套餐默认值，供比较。
- 审计内容记录变更前后不同的键与值。事件 `iot.iam.tenant.updated.v1` 的 `changed_fields` 增加 `quota_overrides`，`aggregate_version` 仍为租户行的 `revision`。
- 配额变化不改变任何权限，不递增 `grant_epoch`，不发布 `permission.changed`。`services/iam/internal/biz/grant_epoch.go` 的 `tenantGrantReduced` 不比较配额，用测试固定这一点。
- `plans.yaml` 的 `features` 由 [IAM](p4-iam.md) 的 IA-01 修改，`quotas` 由本专题修改，两处互不依赖。

### 5.2 一次调整怎样生效

```mermaid
sequenceDiagram
  autonumber
  participant A as 平台管理员
  participant I as iam
  participant N as NATS（core 订阅 DOMAIN 的 subject）
  participant S as 执行方的每个副本
  A->>I: PATCH /api/v1/tenants/{id}，quota_overrides
  I->>I: 事务：锁租户行，写覆盖值与 revision，写审计与 outbox
  I-->>A: 返回新的有效限额
  I->>N: dom.iam.tenant.updated（plan 或 quota_overrides）
  N-->>S: 每个副本各收到一份
  S->>S: 标记该租户的缓存过期，保留旧值
  S->>I: 下一次使用时回源（同一租户合并为一次）
  I-->>S: 新限额与 revision
  Note over S: 广播丢失时，缓存最长 5.5 分钟后自行过期
```

| 变化 | 行为 |
|---|---|
| 调高 | 缓存更新后立即可以新增 |
| 调低到当前用量以下 | 不删除资源，不断开连接。新增被拒绝，直到用量回落 |
| 日消息限额调低到当日已用以下 | 下一条可拒绝的上报返回 6900，UTC 零点恢复 |
| 租户停用 | 沿用 P2 的停用处置，与配额无关 |

### 5.3 `QuotaCache`

```go
// QuotaCache 缓存租户有效限额。构造时给出本服务使用的键，响应缺少任一键时整条视为无效。
type QuotaCache struct{ /* … */ }

// Get 用于可以等待的调用。命中未过期的值直接返回，过期时等待回源，回源失败返回旧值。
func (c *QuotaCache) Get(ctx context.Context, tenant uuid.UUID) (Quotas, error)

// Peek 不等待。返回当前保存的值（可能已过期），过期或缺失时在后台回源。
func (c *QuotaCache) Peek(tenant uuid.UUID) (Quotas, bool)
```

| 规则 | 取值与原因 |
|---|---|
| 容量 | 每副本 2 万租户，LRU 淘汰。每项约 500 字节 |
| 有效期 | 5 分钟 ±10%，避免同时过期 |
| 回源合并 | 同一租户同时只有一次请求。`Peek` 触发的回源每 20 毫秒或 100 个租户合并成一次 `BatchGetTenantQuotas` |
| 失效 | 广播到达时递增该租户的失效序号并标记过期。回源开始时记下序号，返回时序号已变则保存结果但仍保留过期标记，防止事件之前发出的读取覆盖新值 |
| 版本倒退 | 返回的 `revision` 小于已保存的值时不采用，立即再回源一次。第二次仍较小，说明 iam 的数据已回退（例如从备份恢复），以返回的结果为准并计 `result="regressed"` |
| 连接重建、订阅溢出 | `Handler.Reset` 把全部条目标记为过期，按使用逐个回源，不集中请求 |
| 租户不存在 | iam 不返回该租户，负缓存 30 秒，`Get` 返回 `NOT_FOUND` |
| 回源失败 | 有旧值就继续用旧值，并按 1 秒、2 秒……30 秒退避。旧值不因时间过长而作废 |
| 从未取到 | `Get` 返回 `UNAVAILABLE`。`Peek` 返回未知，由调用方放行并计数 |

`BatchGetTenantQuotas` 直接读取 `tenant` 主库，一条语句最多 100 个主键，不经过 iam 的本地缓存，避免事件之后读到旧值。契约 §4.4 登记的九个调用方是允许范围，`internal.callers` 随首次使用授予 `iam:tenantQuota:read`。批次 2 默认只给 rule 和 device。

逐个遍历全部租户的后台任务（data 的用量采样、device 的设备数采样）每批最多 100 个租户直接调用 `BatchGetTenantQuotas`，不经过 `QuotaCache`。否则租户数超过缓存容量时，每轮都会把在线请求正在使用的条目淘汰掉。

### 5.4 三档初值

以下数值已确定（契约 Q3）。以后调整只涉及 `plans.yaml`。

| 键 | basic | standard | enterprise | platform |
|---|---:|---:|---:|---:|
| `devices_per_tenant` | 1 万 | 10 万 | 100 万 | 10 万 |
| `auto_registered_devices_per_product` | 5000 | 5 万 | 50 万 | 5 万 |
| `sub_devices_per_gateway` | 200 | 1500 | 1500 | 1500 |
| `products_per_tenant` | 100 | 1000 | 5000 | 1000 |
| `tsl_bytes_per_tenant` | 256 MiB | 1 GiB | 8 GiB | 1 GiB |
| `rules_per_tenant` | 100 | 1000 | 5000 | 1000 |
| `subscriptions_per_tenant` | 5 | 20 | 100 | 20 |
| `file_storage_bytes_per_tenant` | 10 GiB | 100 GiB | 1 TiB | 100 GiB |
| `firmware_storage_bytes_per_tenant` | 5 GiB | 50 GiB | 500 GiB | 50 GiB |
| `queued_commands_per_tenant` | 1 万 | 20 万 | 200 万 | 20 万 |
| `online_connections_per_tenant` | 1 万 | 10 万 | 100 万 | 10 万 |
| `uplink_messages_per_day` | 1000 万 | 10 亿 | 100 亿 | 10 亿 |
| `active_jobs_per_tenant` | 10 | 50 | 200 | 50 |
| `continuous_jobs_per_tenant` | 2 | 10 | 50 | 10 |
| `tenant_cas_per_tenant` | 2 | 10 | 20 | 10 |
| `users_per_tenant` | 100 | 1000 | 1 万 | 1000 |
| `apps_per_tenant` | 5 | 50 | 1000 | 50 |

依据：

- `standard` 等于现有部署默认值（设备、产品、物模型存储），M1 压测使用的单租户 10 万设备、1 万条/秒约为每天 8.64 亿条，低于 10 亿。
- `enterprise` 的设备与连接数等于 M10 目标，每天 100 亿条约为 11.6 万条/秒。
- `basic` 按每台设备每 86 秒一条估算日消息数。
- 其余为产品假设，没有真实客户数据支撑。平台总容量仍由部署规模决定，单租户限额不代表预留的容量。

### 5.5 存量租户

升级前已存在的租户不能因为升级突然被拒绝。新增 iam 子命令，在启用执行方之前运行一次：

```text
iam quota preserve --before 2026-12-31T00:00:00Z [--set users_per_tenant=20000] [--dry-run]
```

- 对象为创建时间早于 `--before`、未注销的普通租户。平台租户没有套餐选择，跳过。
- 对下列键，若套餐值低于「升级前的实际上限」，写入覆盖值。已有覆盖的键不改。

| 键 | 升级前的实际上限 |
|---|---|
| `devices_per_tenant`、`products_per_tenant`、`tsl_bytes_per_tenant` | 部署配置中的 `quota.*`，默认 10 万、1000、1 GiB。部署改过时用 `--set` 给出 |
| `apps_per_tenant` | 1000 |
| `users_per_tenant`、`rules_per_tenant`、`subscriptions_per_tenant`、`queued_commands_per_tenant`、`online_connections_per_tenant`、`uplink_messages_per_day` | 之前没有套餐限制，取 `enterprise` 值 |

- P4 新增能力的键（文件、升级包、任务、子设备、自动注册、租户 CA）没有存量，直接按套餐。
- 每个租户一个事务，走与 `UpdateTenant` 相同的用例，产生审计与事件，操作者记为 `system`。重复执行没有变化。`--dry-run` 只输出每个租户将写入的键。
- 命令同时统计 iam 自己的用户数与应用数，已超过有效限额的租户在输出中列出，由操作者决定是否再调高。其他服务的超额租户在首轮采样后由 `ListTenantUsage` 查出。

### 5.6 修改存储档位

租户换到保留时间更长的套餐时，`storage_tier` 不会随套餐自动变化，因为它决定时序数据写入哪个库，与限额的生效方式不同。P4 开放单独修改：

- `UpdateTenant` 的 `update_mask` 增加 `storage_tier`，权限与平台租户保护同 `quota_overrides`，`changed_fields` 增加同名字段。只改套餐时档位不变，需要一起调整时在同一请求中提交两个字段。
- data 不需要改动。`data-dom-tenant` 收到更新事件后 10 秒内触发对账，新档位在对账后 2 分钟生效（[data 设计](data.md)第 5.3、6.11 节）。
- 只影响生效之后接收的数据，写入新档位的库。已有数据留在原库，按原保留天数到期，查询自动合并两个库。跨越换档时刻的周期规则窗口按现有规则返回 `DATA_COVERAGE_INCOMPLETE`，直到窗口完全落入可信范围。
- 降低档位与套餐收缩按同一规则处理：`tenantGrantReduced` 比较修改前后的 `storage_tier`，变短时递增 `grant_epoch`，长期授权需要重新复核。

#### TLA+ 模型

[Preserve](tla/tenant-quota/Preserve.tla) 在一个租户的一项覆盖上交错管理员写入、保留命令、回滚与提交后失联，共 27 个状态。锁内重读保证人工设置不会被旧快照覆盖，重跑只补缺失项，每次变更只写一次审计和事件。命令最多中断一次且继续重试时最终完成。略去分页、实际鉴权及套餐目录装载。

## 6. 各服务怎样扣减

### 6.1 三种写法

| 写法 | 适用 | 做法 |
|---|---|---|
| 条件更新计数行 | 创建频繁、单次数量大或已有计数行：设备、产品、物模型存储、文件与升级包字节、租户 CA | `UPDATE … SET used = used + n WHERE tenant_id = ? AND used + n <= limit RETURNING id`，没有返回行即超限。与资源行同一事务，在资源行写入之后加锁，尽量缩短持有时间。device 在它之后还要锁的行及次序见[网关](p4-gateway.md)第 5.3 节 |
| 串行后计数 | 数量不超过一万左右、写入不频繁：规则、订阅、用户、应用、任务、网关子设备 | 先锁住租户级（子设备为网关）的一行或取得租户级事务锁，再以新的语句 `count(*)` 实际行数，满足 `当前 + 新增 <= 限额` 才插入。没有计数行，不会与实际行数不一致。加锁与计数不能写成一条语句，否则计数仍使用等锁之前的快照 |
| 带有效期的计数 | 单行计数会成为瓶颈：排队指令 | 见第 6.4 节 |

限额在开启事务之前取得，由调用参数传入数据层。取到限额之后、提交之前限额被调低时，本次创建仍按旧值完成，误差不超过在途的请求数。

#### TLA+ 模型

[Admission](tla/tenant-quota/Admission.tla) 以同租户同类资源仅剩一个名额、两个新建请求建模，遍历 112 个状态。锁后另起语句计数，两个请求至多提交一条资源。每个请求至多中断一次且以相同身份重试时，最终只有一个占用名额，两个请求均得到结果。去掉串行锁或沿用等锁前的快照均会超发。模型固定本次请求使用的限额，略去受管资源过滤和授权判断。滚动发布期间，仍能接收新建请求的旧副本不执行此检查，所有写入副本升级后才能保证名额上限。

### 6.2 改造点

| 配额键 | 服务与现有位置 | 改动 |
|---|---|---|
| `devices_per_tenant` | device。`internal/data/usage.go` 的 `AddDevices(ctx, tenant, n, limit)` 已接受限额。调用点为 `biz/device_usecase.go` 的创建、`biz/import_task_steps.go` 的导入批次 | 用例构造参数由固定数值改为 `QuotaCache`。创建在开启事务前取一次，导入在 `PrepareImportBatch` 中取一次并随批次传给 `ApplyImportBatch`，取不到时该步骤按暂时故障重试。删除 `quota.devices_per_tenant` 配置，`server/register_device.go`、`register_task.go`、`security.go` 不再传入固定值 |
| `auto_registered_devices_per_product` | device，见第 6.3 节 | 由[设备凭据](p4-credentials.md)的注册与 JITP 建设备流程扣减 |
| `products_per_tenant`、`tsl_bytes_per_tenant` | product。`internal/data/usage.go` 的 `AddProduct`、`AdjustTSLBytes`，限额来自 `internal/biz/usage.go` 的 `Quota` | `Quota` 改为每次调用取得。删除 `quota.products_per_tenant`、`quota.tsl_bytes_per_tenant`。`iot_product_tenant_tsl_usage_ratio` 的分母随之改为租户自己的限额 |
| `rules_per_tenant` | rule。`internal/biz/catalog/edit.go` 的 `SaveRule`，写入在 `internal/data/drafts.go` | 首次创建时插入或锁定 `rule_quota (tenant_id, quota_type='RULE')` 行，再统计未删除且 `kind <> 'MANAGED'` 的规则。告警策略生成的受管规则不占名额 |
| `subscriptions_per_tenant` | rule。`internal/data/subscription/commit.go` 的 `Commit` 目前只在启用、修改、删除时先锁 `rule_sub_budget` 行，创建不锁 | 创建也先调用 `lockBudget`，锁内统计本租户未删除的订阅。原有的部署容量检查 `RULE_SUBSCRIPTION_QUOTA` 保留，它约束的是平台存储 |
| `users_per_tenant` | iam。`internal/biz/user_write.go` 的 `create` 目前不锁租户 | 由 [IAM](p4-iam.md) 第 5.14 节实现（IA-12）。事务开头调用 `Versions.LockTenant` 锁住 `tenant_setting` 行，统计 `deleted_at IS NULL` 的用户（含已停用），加本次数量后比较。批量导入与自动开通使用同一函数，不建用量表 |
| `apps_per_tenant` | iam。`internal/biz/app.go` 的 `insertApp` 已锁定并计数 | 同由 IA-12 实现。上限由常量 `MaxAppsPerTenant` 改为有效限额，错误由 `PRECONDITION_FAILED` 改为 `QUOTA_EXCEEDED`，删除常量 |
| `queued_commands_per_tenant` | command。`internal/biz/queue.go` 的 `enqueue` | 见第 6.4 节 |
| `online_connections_per_tenant` | connector | 见第 7 节 |
| `uplink_messages_per_day` | processor | 见第 8 节 |
| `sub_devices_per_gateway`、`file_storage_bytes_per_tenant` | device | 限额来源同 `devices_per_tenant`，计数分别见[网关](p4-gateway.md)与[设备数据与文件](p4-device-ops.md) |
| `active_jobs_per_tenant`、`continuous_jobs_per_tenant` | command | 见 [Jobs](p4-jobs.md)，租户级事务锁内计数 |
| `firmware_storage_bytes_per_tenant` | ota | 见 [OTA](ota.md) |
| `tenant_cas_per_tenant` | pki | 见[设备凭据](p4-credentials.md)，条件更新 `pki_tenant_usage` |

iam 计算自身配额时，在同一事务内由租户行与目录直接得出，不经过 `QuotaCache`。

### 6.3 免预注册设备数

动态注册与 JITP 由设备侧直接产生新设备，泄露的产品密钥或租户 CA 可能写入大量设备，因此另设每产品上限。计数行 `device_product_usage`、设备行的 `create_source` 与扣减语句由[设备凭据](p4-credentials.md)定义，本专题只约束三点：

- 计数行独立成表，不放进 `device_product_state`。创建设备时已对该行持有共享锁，再升级为更新锁会使并发创建互相等待而死锁。
- 加锁顺序中 `device_product_usage` 在 `device_tenant_usage` 之前，完整次序见[网关](p4-gateway.md)第 5.3 节。两个计数都成功才提交。
- 软删除与产品清理按 `create_source` 扣减，平台创建的设备不影响该计数。

### 6.4 排队指令数

排队指令占用 PG 与 Valkey。限制的目的是保护共享容量，允许少量超出。判定放在 `enqueue` 中写入设备队列之前，与现有「单设备队列已满」使用同一处理路径。

1. `job_id` 非空的指令不判断、不计数，其数量由 Jobs 的放行速率与在途上限约束。
2. `pkg/quota` 的计数器按租户保存一次实际行数。有效期 10 秒，达到 80% 后 1 秒，且不短于计数耗时的 20 倍。同一副本同一租户只有一个查询在执行。
3. 实际行数来自部分索引，查询最多数到「限额 + 1」：

   ```sql
   SELECT count(*) FROM (
     SELECT 1 FROM command
     WHERE tenant_id = $1 AND state = 'queued' AND job_id IS NULL
     LIMIT $2) t;
   ```

4. 只有异步指令会入队，同步调用不受此配额影响。超限时指令转为 `failed`，`error_reason` 为 `QUOTA_EXCEEDED`，与队列已满的处理相同，指令已经创建，审计与历史可查。创建请求内的首次下发超限时，调用方得到 HTTP 429。
5. 限额从未取到时按现有的 `ErrUnavailable` 处理，不写入队列。
6. `internal/biz/errors.go` 的可重试拒绝列表与失败原因列表、`internal/data/metrics.go` 的原因标签增加该值。rule 的 `internal/biz/workflow/input.go` 的 `confirmedNotSent` 把它列为「确定没有发送」，规则执行按未发送处理，不会等待结果。

**超出上界**：每个副本在一个有效期内只看得见自己新增的数量，因此超出量不大于「一个有效期加一次计数耗时」内其他副本为该租户入队的数量。达到 80% 之后有效期为 1 秒。以 4 个副本合计 1500 条/秒计，超出约 1100 条，占 `standard` 限额的 0.6%。`enterprise` 限额 200 万时，按 20.6 万条 10～26 毫秒推算，一次计数约 0.1～0.25 秒，有效期随之延长到 2～5 秒，超出约 0.3%。额度释放后，误拒最长持续一个有效期。

用量页面显示的是带采样时间的快照，不作为「还能再排多少条」的承诺。这一点满足 ADR-0044 对近似计数的限制，由 [ADR-0066](../adr/0066-tenant-quota-and-usage.md) 登记为第二项例外。

### 6.5 错误

- 北向统一返回 `RESOURCE_EXHAUSTED` / HTTP 429 / `QUOTA_EXCEEDED`，metadata 为 `quota`（配额键）与 `limit`（十进制字符串），不返回当前用量，用量需要 `data:usage:read`。
- device 与 product 的 `QuotaExceeded` 辅助函数增加 `limit` 参数。各服务配额拒绝计入 `iot_<svc>_quota_rejections_total{quota}`。
- 取不到限额时返回 `UNAVAILABLE`，不写入任何数据，不返回 `QUOTA_EXCEEDED`，避免调用者误以为需要升级套餐。
- 设备侧结果见契约 §9.1 的最后一列。

## 7. 在线连接配额

### 7.1 判定位置

放在 [connector 设计](connector.md) §6.1 第 8 步的最后：单设备连接频率检查（`Admission.Device`）之后，分区探测资格（`Events.Admit`）之前，代码在 `internal/biz/session/link.go` 的 `Reserve`。此时口令或证书已经通过校验，伪造的连接不会占用名额。

- 只统计直连设备与网关的 MQTT 连接。子设备共用网关连接，不计。动态注册用的连接不建立会话，也不计。
- 名额从判定成功开始占用，到该连接结束时释放。登记失败、被新连接取代、握手中断都要释放。
- 判定失败返回新的结果 `tenant_connections_full`，MQTT 5 回 `0x97`，MQTT 3.1.1 回 `0x03`，写连接日志与指标。官方 SDK 对 `0x97` 至少等待 5 分钟，因此必须避免误拒。

### 7.2 每节点的登记

`internal/biz/tenantquota` 为每个租户保存三个数：本节点使用中的连接 `used`，已在 Valkey 登记的名额 `held`，正在等待判定的连接数。Valkey 键 `iot:node:conn:{<tenant32>}` 是一个 Hash，字段为节点名，值为 `连接数:到期毫秒时间戳`。

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant L as link.Reserve
  participant Q as 节点内 tenantquota
  participant V as Valkey
  D->>L: CONNECT（已通过认证）
  L->>Q: 申请 1 个名额
  alt used 小于 held
    Q-->>L: 使用本地空闲名额，不访问 Valkey
  else 需要新名额
    Q->>Q: 与同租户等待者合并为一次请求
    Q->>V: conn_quota.lua（节点, held, 申请数, 限额, 有效期）
    V->>V: 清除过期节点，求其他节点之和
    V-->>Q: 批准数，写入新的绝对数
  end
  alt 已批准
    Q-->>L: 继续登记会话
  else 未批准
    L->>V: 读取 iot:sess:{pk.dn}
    alt 会话属于同一台设备
      L-->>D: 作为接管放行
    else
      L-->>D: CONNACK 0x97 / 0x03
    end
  end
```

`conn_quota.lua` 在一次原子执行中完成以下步骤：

1. 用 Valkey 自身的 `TIME` 取当前时间，节点时钟偏差不影响到期判断。
2. 遍历 Hash，删除其他节点已到期的字段，对未到期的求和，得到 `others`。字段格式错误时返回错误，不猜测数值。
3. `批准数 = 限额 > 0 ? max(0, min(申请数, 限额 − others − held)) : 申请数`。限额为 0 表示未知，只登记。
4. 新的绝对数 `held + 批准数` 大于 0 时写入本节点字段与到期时间，并续期整个键，等于 0 时删除字段。

因接管或依赖故障放行后，`used` 会暂时大于已登记的 `held`。因此申请名额时传入 `max(used, held)` 作为 `held`，续写、释放以及接管之后的登记都以 `used` 作为 `held`、申请数为 0 调用同一脚本，写回真实的连接数。

规则：

- **合并**。同一租户在一个节点上同时只有一次脚本调用，等待期间到达的申请进入下一次。压测中 88 万次申请只产生 5.8 万次调用。同节点并发写入不合并时，后写的绝对数会覆盖先写的，实测 1000 个名额只放行了 822 个，因此串行化是正确性要求。
- **释放**。`used` 减少后等待 200 毫秒，合并为一次写入。这段时间内的新连接直接使用空出的名额。
- **续写**。有连接的租户每 20 秒（带抖动）重写一次，字段有效期为其 3 倍。单次管道最多 100 个租户。
- **接管**。同一台设备重连到另一个节点时，旧连接尚未释放。满额时读取设备会话条目，租户与设备 ID 相同即放行，本租户总数暂时多 1，旧连接关闭后恢复。会话条目读取失败时放行并计数。
- **节点崩溃**。回收者（`internal/biz/reaper`）读到故障节点的一批会话后，先按其中的租户删除该节点的字段，再删除会话条目。故障节点的租约已失效，它自己也会关闭全部连接，所以提前扣除不会放进多余的连接。回收者没有处理到的字段在 60 秒内到期。
- **优雅摘流**。全部连接关闭后、进程退出前写出最后一次结果。

### 7.3 依赖不可用

| 情况 | 行为 |
|---|---|
| 限额从未取到 | 最多等待 500 毫秒（计入第 8 步的等待预算），仍未取到则放行并登记，计 `result="limit_unknown"` |
| Valkey 超时或错误 | 放行，本地 `used` 照常增加，计 `result="unavailable"`。脚本可能已执行，下一次写入的是绝对数，会自动修正。会话登记自身对 Valkey 的要求不变 |
| Valkey 数据丢失 | 每个节点在下一次续写或判定时写回自己的绝对数，20 秒内恢复。期间可能多放行 |
| 限额调低到当前连接数以下 | 不断开已有连接，新设备被拒绝，已在线设备的重连按接管放行 |

## 8. 日消息配额

### 8.1 口径

| 项 | 规则 |
|---|---|
| 消息数 | 设备发布的一条报文计 1，与拆出多少事件无关。在首次选定处理结果时计数 |
| 计入 | 属性、事件、批量、历史补传、打包、透传、自定义 Topic、设备日志、指令应答、设备请求、NTP，包括结果为错误码的报文，例如被限速得到 429 的请求 |
| 不计入 | 在线调试注入、来源无效的报文、命中重发窗口的报文、已有选定计划的平台重投、死信重放与报文重算。没有进入 UPLINK 的报文也不计：connector 限速拒绝的 PUBLISH、`combine/*`、动态注册 |
| 字节数 | 报文 payload 长度之和 |
| 数据点 | 被接受的属性点与事件数 |
| 拒绝数 | 因日配额得到 6900 的报文，不计入消息数 |
| 日界 | 处理时刻所在的 UTC 自然日（契约 R9）。跨零点的报文按处理时刻归属 |

计数位置：启用来源证明时，在 `internal/biz/ingest.go` 的 `selectPlan` 首次选定 `Decided` 结果之后。没有来源代的环境在 `dedup.go` 的 `record` 中登记。两处都排除 `Own` 与 `Duplicate`。上一次投递在选定结果之前中断的报文，重投时按首次处理计数，例如 processor 中途退出，或依赖不可用而退避。同一报文被两个副本同时首次处理时最多多计 1，进程崩溃时最多少计一个刷新间隔。

### 8.2 判定

判定位置与适用报文以[数据面](p4-dataplane.md)第 7.4 节为准：产品配置解析之后，脚本、拆分与重发窗口查询之前。

- 前提：结果尚未选定，不是在线调试、脚本池重试或死信重放。启用来源证明时，尚未选定结果的平台重投同样判定，不按投递次数区分。没有来源代的环境只在首次投递时判定，因为重投之前可能已经发布过部分事件。
- 超限的报文在 `work` 上标记 `over`，不进入脚本分组，`lookup` 跳过它且不登记重发窗口，`prepare` 返回 `CodeQuotaExceeded`（6900，`protocol/alink/code.go` 已有）。
- 选定的计划没有输出事件，`code=6900`，`reason=quota_exceeded`。重投读到同一计划，得到相同应答。
- 报文能否被 6900 拒绝只看 Topic 种类，由 `route.go` 的分派结果给出：

  | 处理 | Topic |
  |---|---|
  | 拒绝，6900 | `property/post`、`event/{eid}/post`、`batch/post`、`history/post`、`pack/post`、`log/post`、`up_raw`、自定义 Topic |
  | 只计数，照常处理 | 全部 `*_reply` 指令应答（含 `down_raw_reply`）、转为 `req.*` 的设备请求、NTP |

- `up_raw` 与 `down_raw_reply` 在现有分派中同为 `raw`，要按 `topic.Kind` 区分。设备用 `up_raw` 夹带的指令应答要执行脚本后才能识别，因此随透传一起被拒绝，对应指令按超时结束。用 `down_raw_reply` 应答的设备不受影响。
- 自定义 Topic 没有平台应答，超限时只在报文追踪中记录 6900。

### 8.3 本地计数与刷新

每个进程启动时生成一个 UUIDv7 作为写者 ID。每个（租户、UTC 日）保存本地绝对累计、上次成功写出的值，以及上次返回的全体合计。

```text
当日估计 = 上次返回的合计 + (本地累计 − 当时写出的本地累计)
超限     = 限额已知 且 当日估计 >= 限额
```

`usage_flush.lua` 对 `iot:proc:quota:{<tenant32>}:<yyyymmdd>` 执行：

1. 字段为写者 ID，值为 `消息:字节:数据点:拒绝`，都是该写者当日的绝对累计。
2. 若已保存的消息数与拒绝数之和大于本次的，说明本次是延迟到达的旧请求，忽略写入。
3. 否则覆盖写入，有效期设为 48 小时。
4. 返回全部写者的消息数之和。

| 时机 | 做法 |
|---|---|
| 平时 | 每 5 秒写出有新增的租户，管道每批 100 个 |
| 首次出现的租户 | 1 秒内写出一次，取得其他写者的合计 |
| 估计值达到 80% | 每 1 秒刷新，没有新增也刷新，以便及时看到其他写者的增量 |
| 跨过 UTC 零点 | 前一日的条目保留到写出成功，最长 10 分钟，之后丢弃并计数 |
| 优雅退出 | 消费者停止后写出一次，最长等待 2 秒 |
| Valkey 不可用 | 沿用上次合计加本地增量继续判断。从未取得合计时只用本地累计。恢复后写出绝对值，不丢失期间的计数 |

### 8.4 超发上界

达到 80% 之后，全体写者的合计最多滞后一个刷新间隔加一次超时：

```text
超发 ≤ 该租户全部入流速率 × (1 s + 0.25 s) + 各副本在途批次中的报文数
```

若租户在一个 5 秒间隔内就从 80% 以下越过 100%（只会发生在限额小于约 25 秒入流时），上界中的 1 秒改为 5 秒。实测属于这种情形：4 个副本合计 1 万条/秒、限额 15 万，放行 167,575 条，超出 17,575 条，相当于 1.8 秒的入流。`standard` 限额 10 亿、入流 1 万条/秒时，超发约 1.3 万条，占 0.0013%。

超限后报文仍要经过连接层、UPLINK 与计划写入，拒绝只省去脚本、拆分、事件与时序写入。持续超量发送的租户由 connector 的连接与单设备限速约束入口。

### 8.5 计数误差来源

| 来源 | 方向与上界 |
|---|---|
| 进程崩溃 | 少计，最多一个刷新间隔内该进程处理的报文 |
| 同一报文并发首次处理 | 多计，每条最多 1，只在投递超时重叠时发生 |
| Valkey 数据丢失 | 在线写者会写回自己的累计，已退出写者的累计丢失。`usage` 中已采样的值不受影响，日结算取较大者，见第 9.3 节 |

用量不作为计费依据。P10 需要按量计费时，要以来源证明中的完成凭证重新统计。

### 8.6 与其他上行限制的边界

四类限制分别保护不同的对象，互不替代：

| 限制 | 约束的量 | 判定处 | 数值来源 | 超限结果 |
|---|---|---|---|---|
| 单设备、网关上行限速（已有） | 每秒条数与字节 | connector，提交 UPLINK 之前 | 协议与部署配置 | MQTT 5 回 PUBACK 0x97，持续超限断开 |
| 在线连接配额 | 租户同时在线的连接数 | connector，CONNECT | 套餐与覆盖值 | CONNACK 0x97 / 0x03 |
| 日消息配额 | 租户每个 UTC 日的报文条数 | processor，解析产品配置之后 | 套餐与覆盖值 | 6900，连接保持 |
| 补传、打包、日志与设备请求限速 | 写入 EVENTS 的字节速率 | processor，日消息配额之后（[数据面](p4-dataplane.md)第 7.2 节） | 部署配置，不随套餐变化 | 429，进度与版本上报丢弃 |

- 设备请求计入日消息数，但只受限速约束。当日消息用尽的租户仍能完成升级、换证书与接收配置。
- 同一条补传或日志可能先后受两道判定：日配额已满时直接 6900，不消耗限速额度；日配额未满时再判限速。

## 9. 用量采样

### 9.1 一轮采样

data-writer 新增选主任务 `usage-sample.data`，与 `schema.data` 使用同一套选主与围栏校验（`services/data/server/leader.go` 的 `addLeaders`）。只有 `usage.sampling_enabled` 为真时才参加选主，打开条件见第 20 节。每个 5 分钟整点边界 `b` 之后 15 秒开始一轮，写入 `ts = b − 1 毫秒` 的一行。15 秒大于 processor 的正常刷新间隔，写入受阻时仍可能有增量迟到。

```mermaid
sequenceDiagram
  autonumber
  participant L as usage-sample.data（leader）
  participant V as Valkey
  participant P as 提供方（7 个服务）
  participant I as iam
  participant T as TDengine
  participant G as PostgreSQL（iot_data）
  L->>L: 等到边界 b 后 15 s，取租户路由快照
  loop 每页 100 个租户，8 页并行
    par 并行读取
      L->>V: 管道读 iot:node:conn 与 iot:proc:quota（日期取 b − 1 ms）
    and
      L->>P: BatchGetTenantUsage（每个服务 1 次，3 s）
    and
      L->>I: BatchGetTenantQuotas
    end
    L->>L: 校验租约围栏
    L->>T: 写 usage，只列出取到的列
    opt 有越过 80% 或需要解除的配额
      L->>G: 每租户一个事务：更新 usage_near_limit，写 outbox
    end
  end
  L->>G: 更新 usage_sampling 的完成边界与结算日
```

| 规则 | 内容 |
|---|---|
| 租户清单 | `services/data/internal/biz/route/tenants.go` 的 `Cache.Tenants()`，包含停用中的租户，不含已清除的租户 |
| 提供方 | device、product、rule、command、ota、iam、pki，键与计数来源见第 12.4 节。响应中缺少某个租户表示该租户没有数据，按 0 写入。返回了租户却缺少应有的键时，按来源失败处理 |
| 单个来源失败 | 重试 1 次。仍失败则该页不写这些列，其余列照常写入。查询时表现为该时刻没有取值，不会显示为 0 |
| 来源持续失败 | 同一来源连续 5 页失败时，本轮剩余页跳过它，下一轮重新尝试 |
| 时限 | 一轮最长 4 分钟，超时放弃剩余页，不影响下一轮 |
| 切换 leader | 新 leader 发现当前边界未完成时重新执行整轮。写入的 `ts` 相同，后写覆盖先写 |
| 错过的边界 | 不补采。累计类数值由下一个采样点体现，瞬时值留空 |
| 租户清理 | 清理中的租户由路由对账移出清单，每页写入前再核对一次。仍在途的写入可能重建子表，由[清理与注销](p4-purge.md)的复查删除 |

提供方实现 `BatchGetTenantUsage` 时逐租户使用现有应用账号的只读短事务（`pkg/db` 的 `ReadRow`，一次往返），或使用本服务已有的平台账号一次读取，两者都不改变行级隔离策略。单次响应 100 个租户，超时 3 秒。没有计数行的租户不返回。返回的租户必须带齐本服务的全部键。任一租户读取失败时整次调用返回错误，不能只漏掉该租户，否则 data 会把它记成 0。

### 9.2 写入的列

`usage` 每租户一张子表 `u_<tenant32>`，标签只有 `tenant_id`，主键只有 `ts`。主键不带写者或 mid：同一时刻只有一行，部分列写入依赖「相同 `ts` 只更新列出的列」，带复合主键时会产生多行。

| 列（均为 `BIGINT`） | 来源 | 口径 |
|---|---|---|
| `message_count`、`message_bytes`、`point_count`、`rejected_count` | Valkey `iot:proc:quota` | 当日累计，UTC 零点归零。读取成功但键不存在时写 0 |
| `connection_count` | Valkey `iot:node:conn` | 未到期节点之和 |
| `device_count`、`file_bytes` | device | 当前值，文件字节含上传预留 |
| `product_count`、`tsl_bytes` | product | 当前值 |
| `rule_count`、`subscription_count` | rule | 当前值，不含受管规则 |
| `queued_command_count`、`active_job_count`、`continuous_job_count` | command | 当前值 |
| `firmware_bytes` | ota | 当前值，含上传预留 |
| `tenant_ca_count` | pki | 当前值 |
| `user_count`、`app_count` | iam | 当前值 |

`auto_registered_devices_per_product` 与 `sub_devices_per_gateway` 不是租户级数值，不采样，用量接口只返回限额。

### 9.3 日结算

消息累计在 UTC 零点换键。只靠定时采样时，零点前最后 5 分钟的计数可能遗漏，因此前一日的键要在结束后继续读取。

1. 边界为 00:00 的一轮读取前一日的键（`b − 1 毫秒` 属于前一日），写入前一日 `23:59:59.999` 的行。重做同一轮时也按下一步合并，缺少日末行或累计列时用本次成功读到的值补齐。
2. 尚未结算时每轮重读该日的键。按租户和 UTC 日，对 `message_count`、`message_bytes`、`point_count`、`rejected_count` **分别取已写值与本次绝对累计的较大值**。任一列增加或缺失就一次写入合并后的四列，保留该时刻的其他列。6900 只增加拒绝数，消息数不变时仍要补写。写成功后才更新内存值。新 leader 或上次写入结果未知时，先分批从 `usage` 读回，不把读失败当作缺行。
3. 该日结束 2 小时后，首次为全部租户读到前一日的键并写入成功的一轮把该日标记为已结算，`usage_sampling.settled_day` 前移一天。结算只依赖 Valkey 与 TDengine，某个提供方持续失败不影响它。
4. 键在最后一次写入 48 小时后消失。只在当日零点附近上报过的租户，键最早在该日结束 24 小时后消失，因此 data-writer 停机不超过 22 小时，恢复后仍能得到完整的日总量。超过时，该日总量为停机前最后一次采样的值，接口标记 `complete=false`。
5. 四列在同一日内各自只增。Valkey 丢键后只恢复部分写者时，新旧合计可能一升一降，逐列保留已知下限，不能把两份合计相加，也不能据此找回未采样且已丢失的量。此规则不适用于瞬时值、跨日或人工调减累计。
6. 首次启用采样时插入 `usage_sampling`，`settled_day` 取前一个 UTC 日，更早的日子不补采。

**QT-G5 验收前提尚未满足**。结算保证以最终重读涵盖有效刷新、该租户日末写入按次序完成为前提。换主可重做未完成轮次。TDengine 对同一 `ts` 后写覆盖先写，若旧主在途写晚于结算落盘，逐列合并也无法阻止覆盖。联调需在旧写排空后逐列核对日末值与尚存的 Valkey 绝对值，差异按第 2 步补写并复读核实。此操作只能核实该次联调。QT-8 实施时必须证明运行中旧写已排空或迟到覆盖会被修复，再按 QT-G5 验收。键已丢失时保留不确定性，用量不作为计费依据。

#### TLA+ 模型

[UsageDay](tla/ota/UsageDay.tla) 取一个租户、一个 UTC 日、一个写者的四个可乱序重放快照。[逐列合并](tla/ota/UsageDay.columns.cfg) 探索 28 个不同状态，检查已写累计不回退，成功结算包含消息和拒绝的最高累计。允许最后一次刷新跨过首轮采样，也能在结算前过期。只投影消息与拒绝两列，未验证部分写者丢失、跨主在途写和真实数据库。配置和复现见[验证附录](tla/ota/README.md#日末拒绝累计)。采样与日结尚待 QT-8 实施。

[QuotaSignal](tla/alarm/QuotaSignal.tla) 检查第 9.4、10.3 节。一个已有策略的范围、四个桶、一次缺测，共 11 个不同状态。重复、乱序投递不能倒退窗口。首个完整低值桶使活动告警解除，强制要求它与前一桶相邻会[错过唯一一次解除](tla/alarm/README.md#配额告警的解除条件)。模型不含策略创建、跨范围更新和限额变更。

### 9.4 配额逼近样本

同一轮已经同时取得用量与限额，由 data 直接产生样本，不需要其他服务各自定时统计。

| 项 | 规则 |
|---|---|
| 范围 | 契约 §7.1 的八个新 `SCOPE_QUOTA_*`。设备数仍由 device 自己采样，`limit` 改为有效限额，不受 `usage.sampling_enabled` 影响 |
| 何时发送 | 每个范围独立判定。用量大于限额的 80% 时发送并加入观测列表。列表内的范围回落到 80% 及以下时发送最后一次样本，同时移出列表 |
| 内容 | `kind=KIND_QUOTA_NEAR_LIMIT`，`subject_id` 为租户 ID，窗口为 `[b − 5 分钟, b)`，`complete=true`，`value` 与 `limit` 为本轮取值 |
| 数据缺失 | 用量或限额任一未取到时本轮不发送，也不改变已记录的状态，已有告警保持不变 |
| 去重 | `usage_near_limit` 按 `window_end < 新值` 条件更新，与 outbox 写入同一事务。leader 切换后重跑同一轮不会重复发送 |
| 阈值 | [规则引擎](../../pkg/ruleengine/evidence.go)按完整的 5 分钟桶判断，达到 90% 触发，回落至 80% 及以下解除。断档中止连续计数，断档后的首个完整桶计为第一桶，足以解除配额告警 |

告警是否产生取决于租户或平台是否为该范围创建了告警策略。P4 不自动为存量租户创建策略。

## 10. 状态机

### 10.1 连接名额

```mermaid
stateDiagram-v2
  [*] --> waiting: 认证通过，本地没有空闲名额
  [*] --> held: 认证通过，本地有空闲名额
  waiting --> held: 脚本批准
  waiting --> held: 依赖不可用或限额未知，放行
  waiting --> held: 已满，但会话属于同一设备
  waiting --> rejected: 已满
  waiting --> released: 握手中断或超时
  held --> released: 连接结束、登记失败、被取代
  released --> [*]
  rejected --> [*]
```

| 状态 | 触发者与持久化 |
|---|---|
| `waiting` | 只在节点内存。等待时间受第 8 步剩余预算约束 |
| `held` | 计入本节点绝对数，200 毫秒内反映到 Valkey |
| `released` | 由 `link` 的结束路径触发，只释放一次。同一连接在认证重试中再次调用 `Reserve` 时沿用已有名额，租户变化时先释放再申请 |

### 10.2 日用量

```mermaid
stateDiagram-v2
  [*] --> open: UTC 零点，首次写出计数
  open --> closing: 该日结束
  closing --> closing: 每轮重读，逐列保留较大的日末累计
  closing --> settled: 结束满 2 小时，全部租户的该日累计读写成功
  closing --> incomplete: 键已过期仍未结算
  settled --> [*]
  incomplete --> [*]
```

`incomplete` 没有单独的字段：该日没有 `23:59:59.999` 的行，或 `settled_day` 越过它时采样缺失，查询据此返回 `complete=false`。`settled_day` 不会因某一日缺失而停止前移，跨过时计入 `iot_data_usage_unsettled_days_total` 并产生 critical 告警。

### 10.3 配额逼近

```mermaid
stateDiagram-v2
  [*] --> quiet
  quiet --> watching: 用量大于 80%，发送样本
  watching --> watching: 仍大于 80%，每 5 分钟发送
  watching --> quiet: 不大于 80%，发送最后一次样本
```

`watching` 的范围列表保存在 `usage_near_limit.scopes`，由采样 leader 更新。

## 11. 数据模型

### 11.1 实体关系

```mermaid
erDiagram
  tenant ||--o{ data_dashboard : "租户内多份"
  tenant ||--o| usage_near_limit : "仅越过 80% 的租户"
  tenant ||--o{ usage : "每 5 分钟一行"
  tenant {
    uuid id PK
    text plan_code
    jsonb quota_overrides
    bigint revision
  }
  usage_sampling {
    uuid id PK
    timestamptz last_round_end
    date settled_day
  }
  usage_near_limit {
    uuid id PK
    text_array scopes
    timestamptz window_end
  }
  data_dashboard {
    uuid id PK
    uuid tenant_id
    text display_name
    jsonb layout
    bigint revision
  }
  usage {
    timestamp ts PK
    varchar tenant_id "标签"
    bigint message_count
    bigint connection_count
    bigint device_count
  }
```

`tenant` 在 `iot_iam`，其余 PG 表在 `iot_data`，`usage` 在 TDengine 的 `iot_ops`。跨库只按 ID 关联，没有外键。

### 11.2 PostgreSQL

以下均为 P4 新增，必备列 `created_at`、`updated_at`、`created_by`、`updated_by` 按 PG 规范，不再列出。每张表、每列写 COMMENT。

**`tenant`（iot_iam，修改）**

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `quota_overrides` | `jsonb NOT NULL DEFAULT '{}'`，`ck_tenant_quota_overrides CHECK (jsonb_typeof(quota_overrides) = 'object')` | 键为配额键，值为整数。键与取值由应用校验，读取到未知键时忽略并记录日志，便于回滚 |

该列与 [IAM](p4-iam.md)、[清理与注销](p4-purge.md)给 `tenant` 增加的列合并在同一次迁移，由 IA-03 提供。iam 不建用量表，用户数与应用数从 `iam_user`、`app` 计数。

**`command`（iot_command，修改）**：部分索引 `idx_command_queued_tenant_id ON command (tenant_id) WHERE state = 'queued' AND job_id IS NULL`。`command` 按 `created_at` 分区，先以 `ON ONLY` 在父表建索引，再逐分区 `CREATE INDEX CONCURRENTLY` 并 `ATTACH`，迁移不包在事务中。`job_id` 列由 [Jobs](p4-jobs.md) 增加，本索引排在其后。

**`usage_sampling`（iot_data，平台级）**：只有一行，记录采样进度。

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `id` | `uuid`，主键 | 固定的 UUID 常量。迁移不写数据，由采样任务首次运行时插入 |
| `last_round_end` | `timestamptz NOT NULL` | 最近一次完整结束的边界 |
| `settled_day` | `date NOT NULL` | 已结算的最后一个 UTC 日 |

**`usage_near_limit`（iot_data，平台级）**

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `id` | `uuid`，主键 | 等于租户 ID，与 `tenant_storage` 的写法相同 |
| `scopes` | `text[] NOT NULL`，`CHECK (cardinality(scopes) <= 8)` | 仍在观测的范围。另一范围发出样本时保留本轮缺测的范围 |
| `window_end` | `timestamptz NOT NULL` | 已发送的最后窗口 |

`scopes` 变空的行在 1 小时后由采样任务删除。两张平台级表不含 `tenant_id` 列，登记到 PG-27 的平台级表清单。租户清理角色的行级限制见[清理与注销](p4-purge.md)。`data_writer_app` 只获得这两张表的 `SELECT, INSERT, UPDATE` 与 `usage_near_limit` 的 `DELETE`。

**`data_dashboard`（iot_data）**

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `id`、`tenant_id` | `uuid`，主键与租户 | 强制 RLS |
| `display_name` | `text NOT NULL`，1～64 字符 | 同租户可重名 |
| `layout` | `jsonb NOT NULL`，对象，`octet_length(layout::text) <= 262144` | 前端自定义的布局。平台不解释、不执行 |
| `revision` | `bigint NOT NULL DEFAULT 1` | etag 来源 |

索引 `idx_data_dashboard_tenant_id_created_at_id (tenant_id, created_at DESC, id DESC)`。硬删除。每租户最多 100 份，由 `data_tenant_usage` 新增的 `dashboard_count integer NOT NULL DEFAULT 0 CHECK (dashboard_count >= 0)` 条件更新保证，超出返回 `QUOTA_EXCEEDED`，metadata `quota=dashboards_per_tenant`。它是固定上限，不属于套餐键。

### 11.3 TDengine 与 Valkey

- 超级表 `iot_ops.usage`：`ts TIMESTAMP`，第 9.2 节的 18 个 `BIGINT` 列，标签 `tenant_id VARCHAR(32)`。库的 KEEP 为 400 天，已存在。DDL 由 schema 管理器执行，登记在 `services/data/internal/biz/schema/mirror.go` 的 `fixedTargets()` 与 `definition.go`。新增列只追加。
- 列名避免保留字。`subscriptions` 在 TDengine 3.4.3.9 中是保留字，建表时报语法错误，因此统一使用 `_count` 与 `_bytes` 后缀。
- Valkey 两个键见契约 §8.1。`iot:node:conn` 的有效期为续写间隔的 3 倍，`iot:proc:quota` 为 48 小时。data-writer 的 ACL 增加 `%R~iot:proc:quota:*` 与 `%R~iot:node:conn:*`，不获得写权限。

## 12. API

### 12.1 北向接口

| 方法 | 路径 | 权限码 | 说明 |
|---|---|---|---|
| `UsageService.GetQuotaUsage` | `GET /api/v1/quotaUsage` | `data:usage:read` | 本租户各配额键的限额与最近用量 |
| `UsageService.QueryUsage` | `GET /api/v1/usageRecords:query` | `data:usage:read` | 本租户用量历史 |
| `UsageService.ListTenantUsage` | `GET /api/v1/tenantUsages` | `data:tenantUsage:read` | 平台级，全部租户的用量 |
| `StatisticsService.GetOverview` | `GET /api/v1/statistics:overview` | `data:statistics:read` | 首页概览 |
| `StatisticsService.ListProductStatistics` | `GET /api/v1/productStatistics` | `data:statistics:read` | 按产品统计设备 |
| `StatisticsService.ListTopDevices` | `GET /api/v1/deviceStatistics:top` | `data:statistics:read` | 属性行数或异常报文最多的设备 |
| `DashboardService.CreateDashboard` | `POST /api/v1/dashboards` | `data:dashboard:create` | |
| `DashboardService.GetDashboard`、`ListDashboards` | `GET /api/v1/dashboards/{id}`、`GET /api/v1/dashboards` | `data:dashboard:read` | 列表不返回 `layout` |
| `DashboardService.UpdateDashboard` | `PATCH /api/v1/dashboards/{id}` | `data:dashboard:update` | `update_mask` 与 etag |
| `DashboardService.DeleteDashboard` | `DELETE /api/v1/dashboards/{id}` | `data:dashboard:delete` | |
| `TenantService.UpdateTenant`（既有） | `PATCH /api/v1/tenants/{id}` | `iam:tenant:update` | 增加 `quota_overrides` 与 `storage_tier`，见第 5.1、5.6 节 |

proto 位于 `api/proto/iot/data/v1` 的 `usage_service.proto`、`statistics_service.proto`、`dashboard_service.proto`，由 data-api 提供。除 `ListTenantUsage` 只接受 USER 外，其余 data 接口接受 USER 与 APP 主体。

权限码随 [IAM](p4-iam.md) 的目录第 9 版发布：`tenant_admin` 取 `data:usage:read`、`data:statistics:read` 与 `data:dashboard:*`，`tenant_viewer` 取 `data:usage:read`、`data:statistics:read` 与 `data:dashboard:read`，`platform_operator` 取 `data:tenantUsage:read`。

### 12.2 用量

`GetQuotaUsage` 与 `QueryUsage` 返回整个租户的数量，只允许数据范围为「全部」的调用者使用，与第 13.1 节的概览一致。

**`GetQuotaUsage`**，请求没有参数。响应 `items[]`，每个配额键一项：

| 字段 | 说明 |
|---|---|
| `quota`、`limit` | 配额键与有效限额，来自 `QuotaCache` |
| `used` | 最近 24 小时内最后一次非空采样，日消息数取当前 UTC 日。没有采样时缺省 |
| `as_of` | `used` 的采样时间 |
| `ratio` | `used ÷ limit`，保留 4 位小数，可大于 1 |
| `reset_time` | 只有日消息数返回，为下一个 UTC 零点 |

当日还没有采样时，日消息数的 `used`、`as_of` 与 `ratio` 缺省，不返回 0，因为此时无法区分「没有消息」与「没有采样」。`auto_registered_devices_per_product` 与 `sub_devices_per_gateway` 只返回 `limit`。

**`QueryUsage`**

| 参数 | 校验 |
|---|---|
| `metrics` | 1～6 个，枚举 `UsageMetric`，与第 9.2 节的列一一对应 |
| `start_time`、`end_time` | 左闭右开。`HOUR` 不超过 31 天，`DAY` 与 `MONTH` 不超过 400 天 |
| `granularity` | `HOUR`、`DAY`、`MONTH` |
| `time_zone` | IANA 时区，默认 `UTC`。只影响分桶边界，配额日界始终为 UTC |

响应为每个指标一组点，点带 `start_time`、`end_time`、`value`、`max`、`complete`。

- 流量类（消息、字节、数据点、拒绝）的 `value` 为桶内增量。读取方式是在每个内部桶取当日累计的最后值，同一 UTC 日内相邻相减，每个 UTC 日的第一个桶以 0 为起点。某个内部桶没有采样时，它的增量并入下一个有采样的桶，对应点的 `complete=false`。
- 内部桶为 1 小时。时区偏移不是整小时（例如 `+05:30`、`+05:45`）时为 15 分钟。日界由 `time/tzdata` 逐日计算，跨夏令时的一天可以是 23 或 25 小时。
- 连接数与排队数返回桶内最后值与最大值。其余存量返回最后值，`max` 缺省。
- 查询必须带 `tenant_id`、时间范围与 `LIMIT`，使用 data-api 现有的查询并发与 4 秒超时。

**`ListTenantUsage`**

- 只接受平台租户的用户主体，拒绝代其他租户访问的请求头，应用密钥与内部服务主体不可用。
- 参数：`usage_date`（可选，UTC 日期，缺省为当前），`tenant_ids`（≤ 100），`order_by`（`tenant_id`，或单个指标降序，如 `message_count desc`），`page_size`（1～100，默认 50），`page_token`。
- 按租户 ID 排序时以 `tenant_storage` 的主键翻页。按指标排序时只返回前 `page_size` 名，没有下一页。
- 每行包含 `tenant_id`、`plan`、全部指标的最近值、有效限额与 `as_of`。`total` 返回所选指标的平台合计与租户数。租户名称由调用方从 iam 的租户列表取得。
- 平台级查询由 `pkg/tdx` 新增的专用构造函数生成，只能用于 `iot_ops.usage`，表名与列名来自常量，必须带时间范围与 `LIMIT`。这是 TD-40「必须带 `tenant_id`」的受控例外，登记在时序库规范。同一查询的结果缓存 60 秒。
- iam 的 `GetPlatformOverview` 只提供租户数量等身份数据，两个接口互不调用。

### 12.3 错误

| 条件 | reason / HTTP |
|---|---|
| 配额键未知、值越界、参数或时间范围不合法 | `INVALID_ARGUMENT` / 400，指明字段 |
| 修改平台租户的配额 | `PLATFORM_TENANT_PROTECTED` / 400 |
| etag 不符 | `CONFLICT` / 409 |
| 仪表盘超过 100 份 | `QUOTA_EXCEEDED` / 429 |
| 仪表盘布局超过 256 KiB | `INVALID_ARGUMENT` / 400 |
| 时序库或 device 查询超时、不可用 | `TIMEOUT` / 504 或 `UNAVAILABLE` / 503，不返回残缺的统计 |
| 数据范围不是全部时查询配额用量、用量历史或设备排行 | `PERMISSION_DENIED` / 403 |

### 12.4 内部方法

`BatchGetTenantUsage` 的消息定义在 `api/proto/iot/common/v1/usage.proto`，7 个提供方共用：

```proto
message BatchGetTenantUsageRequest {
  // 1～100 个互不相同的租户 ID。
  repeated string tenant_ids = 1;
}
message BatchGetTenantUsageResponse {
  repeated TenantUsage usages = 1;
}
message TenantUsage {
  string tenant_id = 1;
  // 键为配额键，只含本服务负责的键。没有数据的租户不返回。
  map<string, int64> values = 2;
}
```

各提供方返回的键与计数来源如下。键与[契约](p4-contracts.md)第 9.1 节逐字一致，不使用第 9.2 节的列名：

| 提供方 | 键 | 计数来源 | 实现任务 |
|---|---|---|---|
| device | `devices_per_tenant` | `device_tenant_usage.device_count` | QT-7 |
| device | `file_storage_bytes_per_tenant` | `device_tenant_usage.file_bytes`，含配置、设备文件、上传预留与删除中的行 | QT-7 |
| product | `products_per_tenant`、`tsl_bytes_per_tenant` | `product_tenant_usage` 的 `product_count`、`tsl_bytes` | QT-7 |
| rule | `rules_per_tenant` | `rule_definition` 中未删除且非受管的行数 | QT-7 |
| rule | `subscriptions_per_tenant` | `rule_subscription` 中未删除的行数 | QT-7 |
| command | `queued_commands_per_tenant` | 第 6.4 节的部分索引计数，不含任务产生的指令 | QT-7 |
| command | `active_jobs_per_tenant`、`continuous_jobs_per_tenant` | `job` 中未结束的行数与其中持续型的行数，与创建时的判定同一条件 | QT-7 |
| pki | `tenant_cas_per_tenant` | `pki_tenant_usage.tenant_ca_count` | [设备凭据](p4-credentials.md)的 CR-6 |
| iam | `users_per_tenant`、`apps_per_tenant` | `iam_user`、`app` 中未删除的行数，含已停用 | [IAM](p4-iam.md) 的 IA-12 |
| ota | `firmware_storage_bytes_per_tenant` | `ota_tenant_usage.firmware_storage_bytes`，含上传预留 | [OTA](ota.md) 的 OT-5 |

`online_connections_per_tenant` 与 `uplink_messages_per_day` 由 data-writer 直接读取 Valkey，connector 与 processor 不实现该方法。data 只接受上表登记的「服务与键」组合，忽略并计数其他键。请求与响应定义在另一个包时，buf 的 `STANDARD` 与 `COMMENTS` 规则通过（独立 buf 模块核对）。

`device.SummarizeDevices` 的请求为 `tenant_id`、`TargetScope`（含[契约](p4-contracts.md)第 7.1 节新增的授权字段）、`group_by_product`、`product_ids`（≤ 100）。响应为 `total`、`activated`、`disabled`、`online`，分组时按 `total` 降序最多 1000 组，超出时 `truncated=true`。它在 device 的查询连接池执行，语句超时 3 秒，单租户并发 2。

### 12.5 兼容

- 全部为新增字段、方法与服务，`buf breaking` 通过。
- `CreateApp` 超限的 reason 由 `PRECONDITION_FAILED` 变为 `QUOTA_EXCEEDED`，HTTP 由 400 类变为 429，写入接口变更说明。
- 设备、产品的 `QUOTA_EXCEEDED` 增加 metadata `limit`，原有字段不变。

## 13. 统计与仪表盘

### 13.1 首页概览

| 内容 | 来源 | 数据范围 |
|---|---|---|
| 设备总数、已激活、已禁用、在线 | `device.SummarizeDevices` | 按调用者的部门范围与资源授权 |
| 产品数、规则数、连接数、今日消息、字节、数据点 | `usage` 最近采样，带 `as_of` | 只有数据范围为「全部」的调用者返回，其他调用者缺省 |

结果按（租户、数据范围摘要）在 data-api 进程内缓存 60 秒，同一键的并发请求合并。活跃告警数由现有的 `GET /api/v1/alarms:statistics` 提供，不在此重复。

### 13.2 按产品统计

返回产品 ID 与设备总数、激活、禁用、在线数，按设备总数降序翻页，每页 ≤ 100，最多 1000 个产品，超出时响应标明 `truncated=true` 并要求传入 `product_ids`。缓存规则同上。

### 13.3 设备排行

找出上报最多与出错最多的设备。参数为 `metric`、`product_id`、时间范围（≤ 24 小时，默认最近 1 小时）、`top_n`（1～100，默认 20）。

| `metric` | 来源与口径 | `product_id` | 用途 |
|---|---|---|---|
| `PROPERTY_ROWS` | `prop_{pid}` 按设备 `COUNT(*)`，时间为采样时间。换过档位的租户逐库统计后按设备相加 | 必填 | 找出上报最多的设备 |
| `ABNORMAL_MESSAGES` | `iot_trace.msg_log` 按设备 `COUNT(*)`，时间为接收时间。只计处理失败、有附加原因、部分丢弃与重复的报文，排除 `simulated=true` 与开启调试而记录的成功报文 | 可选 | 找出持续出错、重复发送或因日配额被拒绝（6900）的设备 |

- 成功报文默认没有报文日志（[ADR-0054](../adr/0054-exception-only-message-traces.md)），因此不按报文条数或字节数排行。属性行数不等于报文数：一条批量上报可以写入多行，采样时间相同的上报只有一行，事件与自定义 Topic 不计入。
- 补传的数据计入采样时间所在的时段，报文日志允许丢弃，因此响应固定带 `best_effort=true`，不用于核对用量。
- 按 TD-44 使用 `GROUP BY tbname`，不使用 `PARTITION BY tbname`，后者的耗时随子表数量增长。
- 只允许数据范围为「全部」的调用者使用。对部分范围的用户，先聚合再过滤会漏掉名次，先取设备清单再聚合在大范围下超过查询上限。

### 13.4 仪表盘

`data_dashboard` 保存前端布局，同一租户内共享，按权限码控制读写。`layout` 为 JSON 对象，平台只检查大小与类型。图表数据由前端以查看者自己的权限调用各查询接口取得，因此共享仪表盘不会扩大任何人的数据可见范围。创建、修改、删除写审计，审计中只记名称与大小，不记布局内容。

## 14. 事件

| 事件 | 方向 | 说明 |
|---|---|---|
| `dom.iam.tenant.updated` | iam 发布，执行方以 core 订阅广播接收 | 列为 MQ-19 第 9 项受控例外。与现有例外一样，丢失只推迟失效，不影响正确性。只在 `changed_fields` 含 `plan` 或 `quota_overrides` 时处理。该 subject 另有 `data-dom-tenant` 消费，仍允许 DLQ 重放，重放只会多一次回源 |
| `dom.data.security.sampled` | data 经 outbox 发布 | ce-type `iot.data.security.sampled.v1`，载荷 `SecuritySample`。幂等键为（范围、租户、`window_end`），消费者 `rule-security` 增加过滤 |

安全样本的种类、范围与来源有五处校验，配额的八个范围与[设备凭据](p4-credentials.md)第 14 节的注册异常、租户 CA 到期在 QT-9 中一次改完，避免出现某处已放行、另一处仍拒绝的中间版本：

| 位置 | 改动 |
|---|---|
| `api/proto/iot/event/v1/alarm.proto` 的 `security_sample.origin` | 增加 `KIND_REGISTRATION_ANOMALY = 5` 与范围 5～14。允许的组合增加：种类 5 对应范围 5，`KIND_CERT_EXPIRING` 对应范围 6，`KIND_QUOTA_NEAR_LIMIT` 对应范围 7～14。只有配额样本带 `limit` 的约束不变 |
| `api/proto/iot/alarm/v1/types.proto` 的 `AlarmPlatform` | 来源增加 `data`，种类增加 `REGISTRATION_ANOMALY`，范围增加 `REGISTRATION`、`TENANT_CA` 与八个 `QUOTA_*` |
| `services/alarm/internal/biz/policy.go` 的 `Security.Valid` | 按来源核对组合：`data` 只对应八个 `QUOTA_*`，`device` 增加 `REGISTRATION_ANOMALY / REGISTRATION`，`pki` 增加 `CERT_EXPIRING / TENANT_CA` |
| `pkg/ruleengine` 的 `validSecurityKind` 与 `securityThreshold` | 增加 `REGISTRATION_ANOMALY`：窗口 5 分钟，单个窗口不小于 5 触发，连续 3 个窗口为 0 解除。配额的判断不变 |
| `services/rule/internal/service/workflow/domain.go` 的 `trustedSample`，`biz/catalog/simulation.go` | `securitySource` 识别 `iot.data.security.sampled.v1`。范围 7～14 只来自 `data`，范围 4、5 只来自 `device`，范围 6 只来自 `pki` 且 `subject_id` 是租户 CA 的 ID，不与租户 ID 比较。末尾对未列出范围默认按 `device` 放行的分支改为拒绝。试算窗口按种类取值，配额与注册异常为 5 分钟 |

配额试算通过 `AlarmSample.limit` 携带样本所在窗口的生效上限，`value` 为整数用量，省略值等同于 0。模拟缺测时省略整个样本。上限必须为正，只允许配额样本设置。旧客户端未给上限时，该桶按未知处理，不触发开警或解除。试算不查询当前套餐，避免历史样例受后续调额影响。真实消费仍使用 `SecuritySample.limit`。

device 每批枚举至多 100 个候选租户，只为本轮需采样的租户在事务外调用一次 `BatchGetTenantQuotas`。缺少限额的租户本轮不发配额样本。在 45 秒轮次中等待 IAM 的预算合计为 10 秒，单次最多 3 秒。预算耗尽后跳过后续批查，失败计入审计，MQTT 窗口与清理仍执行。设备创建与导入的限额来源按 QT-4 切换。

`rule-security` 在 iam、device、pki 三项精确过滤上增加 `dom.data.security.sampled`。首次部署直接创建四项。已激活来源代的环境中，`nats init` 复核身份和配置后用 `UpdateConsumer` 原地扩展，保留创建时间、投递参数、确认位置和未确认消息，无须停机排空。NATS 没有按消费者配置版本更新的接口，升级过程中不要并发手工修改消费者。

旧版 rule-eval 启动时会把过滤写回三项。因此 `nats init` 预检和 `nats status` 接受上述两组过滤，其他组合一律报错。全部旧副本退出后，确认四项都存在再启用 data 的样本发送。Compose 和验收检查只接受四项。rule 的 NATS 授权按 durable 名称给出，无须新增权限。

### TLA+ 模型

- [QuotaConsumer](tla/quota-consumer/QuotaConsumer.tla) 检查一个消费者、一次升级和两条消息。默认 21 个状态，新旧副本混跑 41 个。原地更新保留确认进度和未决消息，配置异常时拒绝升级。最终放行要求旧副本退出，模型不保证并发人工修改可被检测。见[升级验证](tla/quota-consumer/README.md)。
- [Registration](tla/quota-registration/Registration.tla) 在一个策略、六个窗口的 128 个状态中核对重投及乱序。完整且连续的三个零值窗口才能解除注册异常。模型省略生产端采样与通知投递，见[注册告警验证](tla/quota-registration/README.md)。
- [QuotaSignal](tla/alarm/QuotaSignal.tla) 覆盖一个配额范围的四个窗口、11 个状态。断档保留当前告警，首个完整低值桶解除，迟到高值不重开。八个新范围及其来源分别用契约样本验证，data 实际发送留给 QT-8。
- [QuotaPreview](tla/quota-preview/QuotaPreview.tla) 用一个对象和两个延迟接收的桶检查试算首桶与显式生效下界，共 6 个状态，不模拟真实投递。
- [Sampling](tla/tenant-quota/Sampling.tla) 用三页候选、五个时间单位检查 IAM 故障下 MQTT 窗口仍能处理，共 17 个状态。若数据库也超时或调用方取消，本轮不保证处理完所有页。

## 15. 配置

| 服务 | 配置项 | 默认值 | 范围 |
|---|---|---|---|
| 执行方 | `quota_cache.ttl` | 5 分钟 | 1～10 分钟 |
| 执行方 | `quota_cache.capacity` | 20000 | 1000～200000 |
| connector | `quota.resolve_timeout` | 500 ms | 100 ms～2 s |
| connector | `quota.report_interval` | 20 s | 5～60 s。字段有效期固定为 3 倍 |
| processor | `quota.flush_interval` | 5 s | 1～10 s |
| processor | `quota.fast_flush_interval` | 1 s | 200 ms～`flush_interval` |
| processor | `quota.op_timeout` | 250 ms | 50 ms～1 s |
| data-writer | `usage.sampling_enabled` | `false` | 关闭时不采样、不发送逼近样本，已有数据保留、查询照常。各副本取相同值，修改后滚动重启生效 |
| data-writer | `usage.concurrency` | 8 页 | 1～32 |
| data-writer | `usage.source_timeout` | 3 s | 1～10 s |
| data-api | `statistics.cache_ttl` | 60 s | 0～10 分钟，0 为不缓存 |
| iam | `internal.callers` | 增加第 5.3 节的调用方与权限码 | — |

采样周期固定为 5 分钟，不提供配置：安全告警要求窗口恰好 5 分钟。

删除 `quota.devices_per_tenant`（device）、`quota.products_per_tenant` 与 `quota.tsl_bytes_per_tenant`（product）。device 的 `quota` 段中其余与套餐无关的上限（分组数、并发任务数等）保留。限额的执行不设开关，单个租户需要放宽时调整覆盖值。

压测环境目前用 `IOT_DEVICE_QUOTA__DEVICES_PER_TENANT` 把设备上限提到 12 万，使 10 万台设备在线时仍能创建探针设备、建立探针连接。旧配置删除后，`standard` 的设备数与连接数上限都是 10 万，恰好没有余量。压测的准备流程改为在创建租户之后、建第一台设备之前，用 `UpdateTenant` 写入 `quota_overrides`：`devices_per_tenant` 与 `online_connections_per_tenant` 均为 120000，并核对返回的有效限额。复用已有的压测租户时先核对限额，不足则补写，等待 5 秒生效后再继续。

## 16. 容量评估

### 16.1 实测

本机容器单节点，宿主机同时运行其他环境，数字只用于判断量级与方案取舍，不作为容量承诺。Valkey 8.1.11（2 CPU，AOF everysec），PostgreSQL 17.11（4 CPU），TDengine 3.4.3.9（4 CPU，8 GB）。

| 项目 | 结果 |
|---|---|
| 连接配额并发正确性：限额 1000，8 节点，200 并发，6 秒 | 峰值恰为 1000。成功 36.2 万、拒绝 52.0 万，脚本调用 5.8 万次 |
| 节点停止续写 | 到期后其他节点从 400 补到 1000，过期字段被清除 |
| 建连脚本，键内 20 个节点 | 1.8～2.1 万次/秒，p99 5～8 ms。单租户同一键 1.5 万次/秒 |
| 续写，管道 100 | 约 6.1 万条/秒 |
| 日计数脚本，25 个写者 | 约 2.1 万次/秒。20 个写者并发、含重试与中途删键，实际 491,005 等于汇总 491,005 |
| 采样读取，每页 100 租户 | 约 1080 页/秒 |
| 键内存 | 连接键 20 字段 944 B，日计数键 25 字段 1600 B |
| 单租户入队，16 连接 | 不计数 1538 次/秒（p50 10 ms），同事务更新一行计数 202 次/秒（p50 56 ms，p99 382 ms） |
| 排队数查询，20.6 万条排队、表内 200 万条 | 10～26 ms，部分索引 1.6 MB |
| 逐租户只读短事务，一次往返，8 并发 | 2 万租户 2.26 s |
| 10 万租户写入一轮 18 列 | 2.4～2.9 s，首轮含建子表 38 s |
| 10 万租户最近值取前 20 | 0.30～0.34 s |
| 单租户 270 天按日汇总、31 天按小时 | 9～15 ms、5～10 ms |
| 单租户 18 列最近非空值与时间 | 9～12 ms |
| 属性行数排行（10 列）：10 万台设备、1 小时 600 万行 | 0.13～0.19 s |
| 属性行数排行（10 列）：1 万台设备、24 小时 2880 万行 | 0.04～0.06 s |
| 报文表按设备计数，每条报文一行：10 万台设备、1 小时 600 万行 | 0.33～0.37 s，读取一列时 0.40～0.43 s。异常报文只占其中一部分 |
| `usage` 磁盘 | 576 万行带波动的数据约 58.5 MB，10.4 B/行 |

### 16.2 推算

| 项目 | 10 万租户 | M10（100 个租户、100 万设备） |
|---|---|---|
| 一轮采样的 RPC | 1000 页 × 8 次 = 8000 次 / 5 分钟，平均 27 次/秒，每个提供方 3.3 次/秒 | 8 次 |
| 一轮耗时 | 提供方约 11 s（8 并发），Valkey 1～2 s，写入约 3 s，合计远小于 4 分钟 | 小于 1 s |
| `usage` 行数 | 288 × 10 万 = 2880 万行/日，400 天 115 亿行，约 120 GB / 副本 | 2.9 万行/日 |
| 连接数续写 | 假设 100 万连接分布在 20 个节点，约 80 万个（节点、租户）组合，每 20 s 一次为 4 万条/秒 | 2000 个组合，100 条/秒 |
| 日计数刷新 | 假设 1 万个租户同时活跃、20 个写者，每 5 s 一次为 4 万次/秒 | 100 租户 × 20 写者 ÷ 5 s = 400 次/秒 |
| Valkey 内存 | 连接键约 95 MB，两天的日计数键约 320 MB（全部租户活跃） | 小于 1 MB |

**首个瓶颈**是单个 Valkey 分片上的续写与刷新。M10 的压力可以忽略。租户数达到数万且同时活跃时，依次采取：两个键已带租户哈希标签，可直接分布到集群的多个分片，把 `quota.report_interval` 调到 60 s，把 `quota.flush_interval` 调到 10 s（超发上界不变，因为 80% 之后使用 1 s）。

每条上行增加的成本只有进程内一次加锁累加与一次比较，同批同租户合并为一次。

## 17. 可靠性

### 17.1 依赖故障

| 故障 | 影响与处理 |
|---|---|
| iam 不可用 | 执行方继续使用已缓存的限额。没有缓存的租户：创建类操作返回 `UNAVAILABLE`，建连与上行放行并计数。采样仍写用量，不产生逼近样本 |
| Valkey 不可用 | 建连与上行放行（其自身对 Valkey 的依赖不变）。采样缺少五列。恢复后绝对值重新写入 |
| NATS 不可用 | 失效广播中断，限额最迟 5.5 分钟更新。逼近样本留在 outbox |
| 某个提供方不可用 | 该服务的列缺少采样点，其他列不受影响 |
| TDengine 不可用 | 本轮写入失败，不推进 `last_round_end` 与 `settled_day`。恢复后从当前边界继续，日总量由重读补齐 |
| iot_data 不可用 | 无法校验租约时停止写入。恢复后重新选主 |
| device 统计超时 | 概览返回 `TIMEOUT`，不影响用量接口 |

### 17.2 在各提交点之后崩溃

| 位置 | 崩溃后的结果 |
|---|---|
| iam 提交覆盖值，未发出事件 | outbox 继续发布。最坏由缓存过期收敛 |
| 设备行与计数行的事务 | 同一事务，全部提交或全部回滚 |
| 连接配额脚本已执行，节点未收到应答后崩溃 | 字段在 60 s 内到期，或由回收者删除 |
| 选定计划之后、本地计数之前 | 该条少计。重投读到已选定的计划，不再计数 |
| 本地计数之后、刷新之前 | 少计最多一个刷新间隔 |
| 用量已写入 TDengine，样本未提交 | 新 leader 重跑整轮，覆盖同一 `ts`，再写样本 |
| 样本已提交，进度未更新 | 重跑整轮，`window_end` 条件不成立，不重复发送 |

### 17.3 并发与重复

| 场景 | 处理 |
|---|---|
| 两个副本同时创建第 L 台设备 | 计数行更新串行，后者条件不成立返回超限，事务回滚 |
| 两个请求同时创建最后一个用户 | `LockTenant` 串行，后者计数后超限 |
| 套餐调整与创建并发 | 以取得限额的时刻为准，最多超出在途请求数 |
| 广播先到、旧回源结果后到 | 失效序号使旧结果保留过期标记，下一次使用时再回源。`revision` 变小的结果要由第二次回源确认才采用 |
| 刷新请求超时后迟到执行 | 脚本比较累计值，忽略较小的写入 |
| 两个 leader 短暂重叠 | 写同一 `ts` 的绝对值，结果差异只来自读取时刻。样本由条件更新去重 |

### 17.4 时钟

processor 用本机时间判断 UTC 日。副本之间相差 1 秒时，零点前后各 1 秒的报文可能计入相邻日，合计不变。连接配额的到期判断使用 Valkey 时间。采样边界使用 leader 的时间，节点时钟漂移由现有的 NTP 监控覆盖。

## 18. 安全

| 类别 | 威胁 | 对策与剩余风险 |
|---|---|---|
| 伪装 | 用他人设备名频繁建连，耗尽对方连接名额 | 配额判定在口令或证书校验之后，认证失败不占名额，另有来源 IP 限制 |
| 伪装 | 服务冒充 data 发布逼近样本 | NATS 按账号限制发布 subject，规则引擎核对来源、范围与租户三者一致 |
| 篡改、抵赖 | 租户管理员自行提高限额，或否认调整过 | `quota_overrides` 只能由平台租户用户修改，审计记录前后有效值与操作者 |
| 信息泄露 | 通过用量接口查看其他租户 | 租户接口只使用主体中的租户，不接受租户参数。平台接口另核对平台租户身份 |
| 信息泄露 | 部门用户从概览或用量接口推断全租户规模 | 租户级数值只返回给数据范围为全部的调用者，用量接口对其他调用者返回 403 |
| 信息泄露 | 错误信息暴露当前用量 | 只返回配额键与限额 |
| 拒绝服务 | 单个租户用大量连接或报文占满平台 | 连接与日消息配额，加上既有的单设备、来源 IP 与租户速率限制。日配额耗尽前的集中发送仍会影响同一分区，见[数据面](p4-dataplane.md)第 7.5 节 |
| 拒绝服务 | 泄露的设备密钥被用来耗尽租户日配额 | 单设备 30 条/秒的限速下，一台设备一天最多约 260 万条，超过 `basic` 的四分之一。逼近告警与设备排行用于定位，只发送自定义 Topic 的设备不在排行中，须开启产品调试后从报文日志中找出。处理方式是禁用设备 |
| 拒绝服务 | 反复打开统计接口拖慢数据库 | 60 秒缓存、请求合并、语句超时与租户并发上限 |
| 权限提升 | 借共享仪表盘查看无权数据 | 仪表盘只保存布局，数据查询使用查看者自己的权限 |

用量数值不含个人信息。`layout` 可能包含用户填写的文字，日志与追踪不记录其内容。

## 19. 监控告警

### 19.1 指标

标签中不出现租户、设备与产品 ID。

| 指标 | 类型 | 标签 |
|---|---|---|
| `iot_iamclient_quota_lookups_total` | counter | `result`（`hit`、`refresh`、`stale`、`missing`、`regressed`） |
| `iot_<svc>_quota_rejections_total` | counter | `quota`。device、product 已有，其余新增 |
| `iot_connector_quota_acquires_total` | counter | `result`（`granted`、`local`、`takeover`、`rejected`、`limit_unknown`、`unavailable`） |
| `iot_connector_quota_duration_seconds` | histogram | — |
| `iot_processor_quota_decisions_total` | counter | `result`（`allowed`、`rejected`、`unknown`），每批按数量累加 |
| `iot_processor_quota_flushes_total` | counter | `result`（`ok`、`error`、`dropped`） |
| `iot_processor_quota_flush_age_seconds` | gauge | 最久未写出的增量年龄 |
| `iot_data_usage_round_duration_seconds` | histogram | `result`（`complete`、`partial`、`failed`） |
| `iot_data_usage_last_round_timestamp_seconds` | gauge | 最近一次完整结束的边界 |
| `iot_data_usage_source_failures_total` | counter | `source` |
| `iot_data_usage_unsettled_days_total` | counter | 键过期前未能结算的天数 |
| `iot_data_usage_settled_timestamp_seconds` | gauge | 已结算日的结束时刻 |
| `iot_data_quota_samples_total` | counter | `scope` |

`iot_data_usage_last_round_timestamp_seconds` 与 `iot_data_usage_settled_timestamp_seconds` 由每个 data-writer 副本每分钟读取 `usage_sampling` 后导出，因此没有 leader 时仍能告警。`usage.sampling_enabled` 关闭时不导出，下面两条采样告警随之停用。

span 名为 `iamclient.quota.fetch`、`connector.quota.acquire`、`data.usage.round`、`data.usage.page`。看板：执行方各自的看板增加「配额拒绝」，`iot-data.json` 增加「用量采样」与「统计查询」，`iot-connector.json`、`iot-processor.json` 增加配额判定与刷新。`iot-product.json` 中引用旧配置名的面板同步修改。

### 19.2 告警

| 告警 | 条件 | 持续 | 级别 | runbook |
|---|---|---|---|---|
| `IotQuotaLimitUnknown` | 任一执行方 `limit_unknown`、`unknown` 或 `missing` 的占比大于 1% | 5 min | warning | `iam/iot-quota-limit-unknown.md` |
| `IotConnectorQuotaCheckFailing` | `unavailable` 占比大于 5% | 5 min | warning | `connector/iot-connector-quota-check-failing.md` |
| `IotProcessorQuotaFlushStale` | `iot_processor_quota_flush_age_seconds > 60` | 2 min | warning | `processor/iot-processor-quota-flush-stale.md` |
| `IotDataUsageSampleStale` | 距最近一次完整采样超过 15 min | 5 min | warning | `data/iot-data-usage-sample-stale.md` |
| `IotDataUsageDayUnsettled` | 前一日结束超过 6 h 仍未结算，或 `unsettled_days_total` 增加 | — | critical | `data/iot-data-usage-day-unsettled.md` |

runbook 路径相对 `docs/ops/runbooks/`。前三项出现时配额暂时不限制，不影响设备。`IotDataUsageDayUnsettled` 为 critical，是因为计数键会过期（第 9.3 节），过期后该日总量无法补齐。采样关闭超过 22 小时后重新打开，期间的日总量可能不完整，该告警会触发一次，确认是计划内关闭即可。另写操作类 runbook `docs/ops/runbooks/iam/tenant-quota-change.md`：查看超额租户、调整覆盖值与存储档位、更换套餐时清理不再需要的覆盖值、确认生效。

`IotProductTslStorageQuotaHit` 的说明与 runbook 由「提高部署配置」改为「调整租户覆盖值」。

### 19.3 SLO

| SLI | 目标 | 说明 |
|---|---|---|
| 限额变更生效时间 | P99 ≤ 5 s | 全栈验收测量，不设在线 SLI |
| 采样按时完成 | 99% / 30 天 | 每个边界后 5 分钟内完整结束的比例 |
| 用量与统计接口可用性 | 99.9% / 30 天 | 并入 data-api 的北向可用性 SLO |

`/readyz` 不增加检查项。限额与计数不可用时各服务仍应接收流量。

## 20. 发布与回滚

步骤编号与[契约](p4-contracts.md)第 10 节相同，图中只列本专题的内容。

```mermaid
flowchart LR
  A["1 proto、pkg/quota<br/>pkg/usage、QuotaCache"] --> B["2 data-writer 建 usage 表<br/>data-api、rule、alarm"]
  B --> C["3 iam：迁移、目录<br/>BatchGetTenantQuotas"]
  C --> P["iam quota preserve"]
  P --> D["4 connector<br/>连接配额生效"]
  D --> E["5 device、product、command<br/>ota、pki 改用租户限额"]
  E --> F["6 processor<br/>日消息配额生效"]
  F --> G["7 打开 usage.sampling_enabled"]
  G --> H["8 向租户公布<br/>用量、统计与仪表盘接口"]
```

- Valkey ACL、NATS 账号授权与网络策略在第 2 步之前下发。data 在 device 之外的四个新被调方 rule-eval、command、ota、pki，以及 processor、ota 在 iam 的验签公钥，随被调方的新镜像在同一步出现，由 Chart 的 `deferredIssuers` 控制，见[部署与运维](p4-operations.md)第 5.1 节。
- `rule-security` 的过滤由新版 iotctl 的 `nats init` 或新版 rule-eval 扩展为四项，先后都可以。第 2 步完成后核对过滤已含 `dom.data.security.sampled`，否则第 7 步产生的逼近样本没有消费者。
- 第 2 步与第 3 步之间，旧版 iam 没有 `BatchGetTenantQuotas`，rule 取不到限额，新建规则与订阅返回 `UNAVAILABLE`。已有规则与订阅的修改、发布和运行不受影响。两步要在同一维护窗口内连续完成。
- `iam quota preserve` 在 iam 全部副本升级后立即执行，先核对 `--dry-run` 的输出，完成后才进入第 4 步。执行之前，用量已超过套餐值的存量租户新建用户、应用、规则与订阅会得到 429。新建租户从第 3 步起直接使用套餐限额。
- 第 5 步删除旧配置项。环境变量或配置文件中残留的 `quota.devices_per_tenant` 等键不再生效，部署清单同步删除。
- 第 7 步要求第 4～6 步完成，且第 12.4 节的 7 个提供方都已升级。未升级的提供方只会使自己的列缺失，但会持续产生来源失败的计数。打开后等待一轮，用 `ListTenantUsage` 查出已超过限额的租户，逐个决定是否调高。
- 用量、统计与仪表盘接口没有单独的开关，第 3 步同步角色模板后即可调用。device 升级之前概览与产品统计返回 `UNAVAILABLE`，第一轮采样完成之前用量缺省、历史为空，因此第 8 步才向租户公布。
- **滚动期间**：旧版 connector 不登记连接，旧版 processor 不登记消息数，合计偏小，只会少拒绝。
- **回滚**：先关闭 `usage.sampling_enabled`，停止采样与逼近样本，已写入的用量保留。已产生的逼近告警保持原状态，由人工清除或在重新打开后解除。之后各服务可独立回退：旧版 device、product 恢复使用部署配置的限额，计数行兼容。旧版 iam 忽略 `quota_overrides` 列，但没有 `BatchGetTenantQuotas`，因此回退 iam 之前要先回退执行方。迁移只增加列、表与索引，不回滚。
- **应急放宽**：把该租户的键调到更大的值，5 秒内生效。Valkey 计数异常时删除对应的键，写者会写回自己的累计。

## 21. 测试

| 层级 | 用例 |
|---|---|
| 单元：`pkg/quota` | 目录缺键、多键、0、负数、超过上限逐一失败。计数器沿用 scheduler 现有用例，增加不同租户限额不同、限额在有效期内变化 |
| 单元：`QuotaCache` | 失效事件先于在途回源返回时下一次仍回源。`revision` 第一次倒退时保留原值，第二次回源仍较小时采用。回源失败返回旧值。从未取到时 `Get` 返回错误、`Peek` 返回未知。响应缺键视为失败。100 个租户的并发 `Peek` 合并为一次请求 |
| 单元：iam | 平台租户拒绝修改配额与存储档位。覆盖值整体替换。只改套餐时覆盖值与存储档位不变。`tenantGrantReduced` 对配额变化返回 false，对档位变短返回 true。`preserve` 第二次执行无变化，已有覆盖不改 |
| 单元：processor | 逐个 Topic 对照第 8.1、8.2 节的表，含 `log/post`、`up_raw`、`down_raw_reply` 与自定义 Topic。首次、选定结果之前中断后的重投、已有选定计划的重投、死信重放、在线调试。跨 UTC 零点。80% 切换刷新间隔。迟到的旧请求被忽略 |
| 单元：connector | 名额状态的每条迁移。同租户并发合并。同一连接重复 `Reserve` 只占 1 个。握手中断、登记失败、被取代后名额归还。接管或故障放行后，下一次写入登记的是真实连接数 |
| 单元：data | 跨日、半小时时区、夏令时切换日、缺桶、只有前一日末行等情形的增量计算。八个范围在 79%、80%、81%、90% 的发送与解除。用量或限额缺失时不发送。开关关闭时不参加选主、不发样本、不导出两个进度指标 |
| 单元：安全样本 | 五处校验共用一组组合用例：每个种类、范围与来源的合法组合全部通过，来源错误、种类与范围不匹配、租户 ID 不符、未列出的范围全部拒绝 |
| fuzz | Valkey 两种值的解码、`QueryUsage` 的时间与时区规划 |
| 集成：PostgreSQL | 设备 L−1 时 32 个并发创建恰好成功 1 个，规则、用户、应用、订阅同样。排队指令索引被使用（`EXPLAIN`） |
| 集成：Valkey | 两段脚本的并发正确性、节点到期、格式损坏、删键后恢复 |
| 集成：NATS | `rule-security` 已有三项过滤并留有未确认消息时，在已激活来源代的环境执行 `nats init`：过滤变为四项，未确认消息与确认位置不变，重复执行无变化。旧版 rule-eval 把过滤写回三项后，`nats status` 仍通过。过滤为其他取值时报错，不修改 |
| 集成：data | 一轮采样中途终止后重跑，行与样本各一份。某来源失败或返回的租户缺键时其他列照常写入，失败列为空值而不是 0，响应中缺少的租户写 0。某来源持续失败时前一日仍能结算。前一日键在零点后继续增长时末行更新 |
| 集成：日末只增加拒绝数 | 首轮消息 2、拒绝 0，随后 10 分钟内补刷 2、1，再重放 2、0。日末写入中断、写成功后丢回复、结算日提交失败分别重试并换主。结算后末行与 `QueryUsage` 小时、日增量各计 1 次拒绝，瞬时列不变。另测丢键后部分恢复时部分列下降、拒绝数增加，以及旧主在途写最后完成的核对与补写 |
| 集成：配额解除 | QT-9 先用契约样例验证八个新范围，QT-8 再与 rule、alarm 实际联调。每个范围带策略，依次采到 90%、缺测、80%、80%，第二桶让另一范围正常发送。核对本范围仅第一、三桶写出样本。顺序送达只开警、解除各一次，重复投递不追加动作。另用未接收过信号的独立策略先投第三桶再投第一桶，不得开警 |
| 故障 | 分别停止 iam、Valkey、NATS、TDengine 10 分钟，核对第 17.1 节。连接满额时终止一个 connector，原有设备全部能重连 |
| 全栈 | 调整套餐与覆盖值后 5 秒内各执行方生效。日消息限额 1000 的租户收到 6900、PUBACK 正常、连接保持。达到 90% 后产生告警，回落后解除。修改存储档位 3 分钟后接收的数据写入新库，跨越换档时刻的查询返回两个库的数据。跨租户调用用量、统计、仪表盘接口被拒绝，部门范围的用户调用用量接口得到 403 |
| 压测 | M1 上对比启用前后的上行 P99 与 processor CPU，增幅不超过 3%。10 万租户的合成数据完成一轮采样 |

## 22. 实施任务

| 编号 | 任务 | 依赖 | 验收 |
|---|---|---|---|
| QT-1 | proto：iam 字段与 `BatchGetTenantQuotas`、`storage_tier` 可更新、`common/v1/usage.proto`、data 三个服务、`device.SummarizeDevices` | — | `buf lint`、`buf breaking`、api-linter 通过，生成代码无差异 |
| QT-2 | `pkg/quota`（含 scheduler 计数器移出）、`pkg/usage`、`iamclient.QuotaCache` | QT-1 | 单元覆盖率 ≥ 80%，scheduler 原有测试不改断言全部通过 |
| QT-3 | iam：目录、覆盖值、修改存储档位、`BatchGetTenantQuotas`、`quota preserve`、runbook。用户与应用的扣减和 iam 的 `BatchGetTenantUsage` 由 [IAM](p4-iam.md) 的 IA-12 实现 | QT-1、QT-2、IA-03 的迁移 | 第 21 节 iam 用例。权限不因配额变化失效 |
| QT-4 | device、product 改用租户限额，删除旧配置，同步看板、规则、runbook 与引用旧配置名的规范。按第 15 节修改压测准备流程（`test/load/pipeline/gateway.go`）、`docker-compose.load.yaml` 与[压测手册](../ops/load-test.md) | QT-2、QT-3 | 并发不超发。仓库内不再有旧配置名（归档记录除外）。压测租户的有效限额为 12 万，10 万台设备在线时仍能创建设备与建立新连接 |
| QT-5 | rule 的规则数与订阅数配额 | QT-2、QT-3 | 并发用例通过，受管规则不占名额 |
| QT-6 | command 的排队配额与部分索引，rule 识别新原因 | QT-2、QT-3、Jobs 的 `job_id` 列 | 超出量符合第 6.4 节，规则动作按未发送处理 |
| QT-7 | device、product、rule、command 实现 `BatchGetTenantUsage`，键与计数来源见第 12.4 节。其余三个提供方由各自任务实现：iam 为 IA-12，pki 为[设备凭据](p4-credentials.md)的 CR-6，ota 为 [OTA](ota.md) 的 OT-5 | QT-1、QT-6 的索引，[设备数据与文件](p4-device-ops.md)的 DO-11、[Jobs](p4-jobs.md) 的 JB-2 | 每个服务 100 个租户 P99 小于 500 ms，跨租户隔离测试通过，任一租户失败时整次报错 |
| QT-8 | data-writer：`usage` 超级表、`usage.sampling_enabled`、采样、日结算、逼近样本，以及它所需的 Valkey ACL、NATS 发布权、到各提供方的调用方向与尚未登记的验签公钥 | QT-2、QT-7、IA-12、CR-6、OT-5 | 第 21 节 data 用例，七个提供方全部有取值，每个返回的租户带齐第 12.4 节的键，10 万租户一轮小于 4 分钟。开关关闭时没有采样、样本与进度指标 |
| QT-9 | 一次完成第 14 节的五处校验，含注册异常与租户 CA 到期的 `REGISTRATION_ANOMALY`、`SCOPE_REGISTRATION`、`SCOPE_TENANT_CA`。`rule-security` 的过滤扩展为四项，含 iotctl 的原地升级与各处登记。device 设备数采样改用有效限额。后两类样本的生成由[设备凭据](p4-credentials.md)的 CR-11 实现 | QT-1、QT-3 | 三类样本的触发与解除用例，五处共用的组合用例全部通过，伪造来源被拒绝。带 P3 三项过滤且已激活来源代的环境执行 `nats init`、`nats status` 均成功，过滤变为四项，确认位置不变，未确认的消息继续投递。其他过滤取值仍报错 |
| QT-10 | data-api：用量、平台用量、概览、产品统计、设备排行、仪表盘 | QT-8 | 第 12、13 节逐接口用例，越权用例全部被拒绝 |
| QT-11 | connector 在线连接配额 | QT-2、QT-3 | 第 7 节用例，故障场景中没有误拒 |
| QT-12 | processor 日消息配额。同时提交 processor 调用 iam `BatchGetTenantQuotas` 的方向与验签公钥，以及订阅 `dom.iam.tenant.updated` 的授权 | QT-2、QT-3、数据面 DP-5 | 超发符合第 8.4 节，M1 上行 P99 增幅不超过 3% |
| QT-13 | 指标、告警、看板、runbook、SLO | QT-8、QT-11、QT-12 | promtool 规则测试通过，每条告警有 runbook |
| QT-14 | 规范修订与全栈验收 | 以上全部 | QT-G1～QT-G8 逐项有记录 |

授权随首次使用它的任务提交：各执行方以 core 订阅接收 `dom.iam.tenant.updated` 的权限、调用 `BatchGetTenantQuotas` 的权限码登记随 QT-4、QT-5、QT-6、QT-11、QT-12，ota 与 pki 随各自专题的首个限额任务。processor 到 iam 的调用方向随 QT-12。

QT-7 与 QT-8 在批次 3C 中最后完成，等 QT-6、DO-11、CR-6、OT-5 合入后再判定用量对账，见[阶段总览](p4.md)第 5.2 节。

QT-14 的规范修订：PG-46 的示例改为各服务本地计数行，写明「串行后计数」（与[网关](p4-gateway.md)的条目合并），登记第二项近似计数。PG-27 登记两张平台级表。TD-13 的 `usage` 主键改为 `ts`，TD-40 登记平台级用量查询例外。MQ-19 登记第 9 项广播。`rule-security` 的过滤登记随 QT-9 修改。

## 23. 移交事项的归宿

| 来源 | 事项 | 位置 |
|---|---|---|
| 总体设计 §6、§10 | 套餐与配额、扣减、处理量计量、日配额、连接配额 | 第 5～8 节 |
| 总体设计 §6 data、§10 P4 | 首页概览、产品统计、Top N、租户日用量、套餐使用率、仪表盘配置 | 第 9、12、13 节。金额归 P10 |
| 总体设计 §6 alarm，alarm 设计 | 配额逼近告警 | 第 9.4、14 节 |
| 总体设计 §10「P2 范围边界」，数据面契约 §3.2 | 日消息 6900、在线连接 0x97 / 0x03 | 第 7、8 节 |
| device D-N-10、D-N-11、D-N-20 | 按套餐的设备数、免预注册的产品设备数、网关子设备数 | 第 6.2、6.3 节，子设备计数见[网关](p4-gateway.md) |
| product P-N-12、P-N-16 及用量 runbook | 产品设备数、产品数与物模型存储配额 | 第 6.2、6.3、19.2 节 |
| command C-N-7 | 租户级排队指令配额 | 第 6.4 节 |
| connector CN-N-4 | 在线连接配额 | 第 7 节 |
| processor PR-N-1 | 日配额与按租户用量 | 第 8、9 节 |
| processor Q3，MQ-57 | 分区内公平调度 | 不做，第 3 节 |
| iam §3.1、apigw §3.1 | 配额扣减、`QUOTA_EXCEEDED` | 第 6 节，用户与应用由 [IAM](p4-iam.md) 的 IA-12 实现，apigw 不执行 |
| data §3.1，`tenant_service.proto` 注释 | 开放修改租户存储档位 | 第 5.6 节，QT-3 |
| iam 套餐在线编辑 | — | 不做，第 3 节 |
| pki §P4 范围、rule-sink 订阅限额、P3 用量统计 | 按套餐限额与用量统计 | 第 6.2、9、12 节 |
| ADR-0044 复审条件 | 计数器用于新的用途 | 第 6.4 节与 ADR-0066 |

notify 的联系人、模板数量上限目前为先查后插，并发时可能超出。它是固定上限而不是套餐配额，不在本专题修改，建议单独修复。

## 24. 开放问题

| 编号 | 问题 | 建议 | 决定方与时间 |
|---|---|---|---|
| Q1 | 第 5.4 节的数值没有真实客户数据支撑 | 已定：按表中数值实施，P5 用压测与试用数据调整，只改 `plans.yaml` | 契约 Q3，P5 复核 |
| Q2 | 日配额按 UTC 重置，北京时间为 08:00 | 已定：使用 UTC。接口返回 `reset_time`，界面按用户时区显示 | 契约 Q4 |
| Q3 | 日消息用尽后只拒绝，不提供临时加量 | 由平台管理员调整覆盖值 | 产品，P10 商业化时复审 |
| Q4 | 设备排行在百万设备、24 小时范围内的耗时未测 | 超时返回错误，要求缩短时间范围。P5 压测后再决定是否预聚合 | data 负责人，P5 |

## 25. 评审记录

| 日期 | 评审人 | 结论与意见 | 处理结果 |
|---|---|---|---|
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过 | 见 [0269](../0269-p4-design-decisions.md) |
