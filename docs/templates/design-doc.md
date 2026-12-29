# {服务名} 服务设计

<!--
使用说明（填写完成后删除本注释及所有提示注释）：
1. 复制本模板到 docs/design/<svc>.md（<svc> 为 services/ 下的目录名，例如 docs/design/device.md）。
2. 所有图只用 Mermaid（flowchart / sequenceDiagram / stateDiagram-v2 / erDiagram / gantt），禁止 ASCII 图、截图和外链图片。
3. 提交前执行 make docs-lint，确保 markdownlint 与 Mermaid 渲染校验通过。
4. 设计文档描述「系统长什么样」；具体某次修改写改动记录（docs/NNNN-*.md），影响架构或跨服务契约的决策写 ADR（docs/adr/）。
5. 不适用的小节写「不涉及」并说明原因，不要直接删除小节。
-->

| 项目 | 内容 |
|---|---|
| 服务 | `services/{svc}`（部署单元：{例如 api / writer}） |
| 负责人 | {姓名或团队} |
| 评审人 | {架构组成员} |
| 状态 | 草稿 / 评审中 / 已批准 / 已废弃 |
| 日期 | YYYY-MM-DD |
| 实施阶段 | P? |
| 关联 ADR | {ADR-NNNN 标题}（索引见 [ADR 索引](../adr/README.md)） |
| 关联改动记录 | {docs/NNNN-xxx.md} |
| 上游设计 | [总体设计](../architecture/platform-design.md) §{章节} |

## 1. 背景

<!-- 为什么需要这个服务 / 这次重构：业务场景、现状问题、与总体设计的关系。引用总体设计的章节号。 -->

- 业务场景：
- 现状与问题：
- 与其他服务的关系：

## 2. 目标

<!-- 可验证的目标，最好带量化指标，验收时逐条核对。 -->

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | {例如：支持设备批量导入} | {例如：10 万条导入 ≤ 5 分钟，失败行可下载} |
| G2 | | |

## 3. 非目标

<!-- 明确不做什么，避免范围蔓延；写清楚由哪个服务 / 哪个阶段负责。 -->

- {例如：不负责设备认证，认证由 connector 调用 device 的内部 API 完成}
- {例如：本阶段不做跨区域复制}

## 4. 架构

<!-- 用 flowchart + subgraph 表达组件、依赖和边界。箭头表示依赖或调用方向；服务内部必须体现 service → biz ← data。 -->

```mermaid
flowchart LR
  subgraph callers["调用方"]
    APIGW["apigw（REST 转码）"]
    PEER["其他服务（gRPC 客户端）"]
  end
  subgraph svc["本服务 services/svc"]
    direction TB
    SRV["service 传输层<br/>gRPC handler / MQ consumer"]
    BIZ["biz 领域层<br/>实体 / 用例 / 仓储接口"]
    DATA["data 数据层<br/>仓储实现 / 外部客户端"]
    SRV --> BIZ
    DATA --> BIZ
  end
  subgraph deps["依赖组件"]
    PG[("PostgreSQL")]
    VK[("Valkey")]
    BUS[["NATS JetStream"]]
  end
  APIGW -->|gRPC| SRV
  PEER -->|gRPC| SRV
  BUS -->|"消费 EVENTS / DOMAIN"| SRV
  DATA --> PG
  DATA --> VK
  DATA -->|"outbox → DOMAIN"| BUS
```

**组件说明**

| 组件 | 职责 | 部署单元 / 副本 | 备注 |
|---|---|---|---|
| service | DTO ↔ 领域模型转换、参数校验、鉴权上下文 | | |
| biz | 用例编排、领域规则、仓储接口 | | 不依赖 proto / pgx / GORM / redis / nats / grpc / taos |
| data | 仓储实现、缓存、消息发布、外部客户端 | | migrations / GORM 模型在 `internal/data/` |

**关键设计决策**

<!-- 列出本服务内的重要取舍；影响架构或跨服务契约的，另写 ADR 并在此引用。 -->

- {决策}：{理由}（ADR-NNNN）

## 5. 关键流程

<!-- 每条核心链路一张 sequenceDiagram；体现提交点（何时 ack / 何时返回）、幂等键和失败分支。 -->

```mermaid
sequenceDiagram
  autonumber
  participant C as 调用方
  participant G as apigw
  participant S as service
  participant B as biz
  participant D as data
  participant P as PostgreSQL
  participant R as outbox relay
  participant N as NATS
  C->>G: POST /api/v1/examples（Idempotency-Key）
  G->>S: CreateExample（request_id）
  S->>B: Create(ctx, cmd)
  B->>D: 保存资源并写入 outbox（同一事务）
  D->>P: BEGIN · SET LOCAL app.tenant_id · INSERT · COMMIT
  alt 成功
    S-->>G: Example
    G-->>C: 200 OK
  else 违反唯一约束
    S-->>G: ALREADY_EXISTS（EXAMPLE_NAME_DUPLICATED）
    G-->>C: 409 Conflict
  end
  R->>P: 拉取未发布的 outbox 记录
  R->>N: 发布 dom.svc.example.created（Nats-Msg-Id = 事件 ID）
```

## 6. 状态机（可选）

<!-- 资源有生命周期时必须画 stateDiagram-v2，并在表格中写明每个迁移的触发者与前置条件。 -->

```mermaid
stateDiagram-v2
  state "草稿" as Draft
  state "生效" as Active
  state "停用" as Disabled
  state "已删除（墓碑）" as Deleted
  [*] --> Draft
  Draft --> Active: 发布
  Active --> Disabled: 停用
  Disabled --> Active: 启用
  Disabled --> Deleted: 删除 saga
  Deleted --> [*]
```

| 迁移 | 触发者 | 前置条件 | 副作用（事件 / 审计） |
|---|---|---|---|
| 草稿 → 生效 | {API / 定时任务 / 事件} | | |

### 6.1 TLA+ 模型

<!--
功能设计默认建模（ADR-0068）。涉及状态机、并发写入、加锁、跨服务流程、重投与乱序、重试与超时、额度预约或提交点时必须建模。
先列性质再写模型，用 make tla SPEC=<主题> 检查，评审前完成。只有单表增删改查、查询或展示时，将本节内容改成一行「- 不建模：具体理由」。
-->

- 模型：[{模块}](tla/{主题}/{模块}.tla)

| 性质 | 类型 | 说明 |
|---|---|---|
| {模型中的名称} | 不变量 / 活性 | {绝不能出现的状态，或最终必须发生的事情} |

- 检查范围：{参与者数量、状态数，覆盖的故障：重复、乱序、超时、副本退出、滚动升级}
- 反例配置：{去掉了哪项保护，找到了什么反例}
- 没有覆盖：{模型省略的内容，以及由哪些测试覆盖}

## 7. 数据模型

<!--
PostgreSQL：每张表必备 id uuid（UUIDv7）、tenant_id、created_at、updated_at、created_by、updated_by，按需加 deleted_at / revision；
禁止物理外键（关系用虚线表示逻辑关联）；每张表、每个列都写 COMMENT；开启 RLS。
TDengine：只由 data 服务的 schema 管理器执行 DDL；标签只放不可变 ID；属性列加 c_ 前缀。
细则见 database-postgresql.md、database-tdengine.md。
-->

```mermaid
erDiagram
  example ||..o{ example_item : "逻辑关联 example_id（无物理外键）"
  example ||..o{ prop_pid : "device_id 逻辑关联（跨存储）"
  example {
    uuid id PK "主键 UUIDv7"
    uuid tenant_id "租户 ID（RLS）"
    varchar name "名称，租户内唯一（部分唯一索引）"
    smallint status "状态枚举"
    bigint revision "乐观锁版本，生成 etag"
    timestamptz created_at "创建时间（UTC）"
    timestamptz updated_at "更新时间（UTC）"
    uuid created_by "创建人"
    uuid updated_by "更新人"
    timestamptz deleted_at "软删除时间（可选）"
  }
  example_item {
    uuid id PK "主键 UUIDv7"
    uuid tenant_id "租户 ID（RLS）"
    uuid example_id "所属 example（逻辑外键）"
    timestamptz created_at "创建时间（UTC）"
    timestamptz updated_at "更新时间（UTC）"
    uuid created_by "创建人"
    uuid updated_by "更新人"
  }
  prop_pid {
    timestamp ts PK "事件时间（毫秒）"
    double c_temperature "属性列，c_ 前缀"
    varchar c_mode "非数值属性"
    varchar tenant_id "TAG 不可变"
    varchar product_id "TAG 不可变"
    varchar device_id "TAG 不可变"
  }
```

**PostgreSQL 表清单**

| 表 | 说明 | 预计行数 / 增长 | 分区 | 关键索引 |
|---|---|---|---|---|
| `example` | | | 否 | `uk_example_tenant_id_name`（部分唯一，`deleted_at IS NULL`） |

**TDengine 超级表清单**（仅 data 服务或经 data 服务写入时填写）

| 库 | 超级表 | 子表命名 | 主键 | 标签 |
|---|---|---|---|---|
| `iot_d30` 等档位库 | `prop_{pid}` | `prop_{deviceId 32 位十六进制}` | `ts` | `tenant_id`、`product_id`、`device_id` |

**Valkey key**（写入方必须唯一）

| key 模式 | 写入方 | 内容 | TTL |
|---|---|---|---|
| `iot:{前缀}:*` | 本服务 | | |

**S3 对象**

| bucket | key 前缀 | 内容 | 生命周期 |
|---|---|---|---|
| `iot-files` | `{tenantId}/…` | | |

## 8. API

<!--
proto 位于 api/proto/iot/{domain}/v1/，包名 iot.{domain}.v1；遵循 Google AIP（资源化路径、PATCH + field_mask、etag、分页、长任务返回任务资源）。
每个 RPC 都必须带 protovalidate 校验规则、权限码注解（{模块}:{资源}:{动作}）和注释。写法见 api-design.md、error-codes.md。
-->

**proto 文件**：`api/proto/iot/{domain}/v1/{resource}.proto`

| RPC | HTTP 映射 | 权限码 | 幂等 | 说明 |
|---|---|---|---|---|
| `GetExample` | `GET /api/v1/examples/{id}` | `example:example:get` | 天然幂等 | |
| `ListExamples` | `GET /api/v1/examples?page_size=&page_token=&skip=`（page_size ≤ 500，返回 total_size） | `example:example:list` | 天然幂等 | 日志 / 时序类只用 `page_token` 游标 |
| `CreateExample` | `POST /api/v1/examples` | `example:example:create` | `Idempotency-Key` / `request_id` | |
| `UpdateExample` | `PATCH /api/v1/examples/{id}`（`update_mask` + `etag`） | `example:example:update` | etag 乐观锁 | |
| `DeleteExample` | `DELETE /api/v1/examples/{id}` | `example:example:delete` | 重复删除的语义需写明 | 删除 saga 见状态机 |
| `EnableExample` | `POST /api/v1/examples/{id}:enable` | `example:example:enable` | 天然幂等 | 自定义方法用 `:verb` |
| `ImportExamples` | `POST /api/v1/examples:import` | `example:example:import` | `Idempotency-Key` / `request_id` | 长任务：立即返回 `exampleImportTasks/{id}` 任务资源 |

**内部 API**（仅供其他服务调用，不经 apigw 暴露）

| RPC | 调用方 | 超时 | 说明 |
|---|---|---|---|
| | | | |

**错误 reason**（定义在 `api/proto/iot/{domain}/v1/errors.proto`，全局唯一，UPPER_SNAKE）

| reason | gRPC code | HTTP | 场景 |
|---|---|---|---|
| `EXAMPLE_NOT_FOUND` | `NOT_FOUND` | 404 | 资源不存在或不属于当前租户 |
| `EXAMPLE_NAME_DUPLICATED` | `ALREADY_EXISTS` | 409 | 名称在租户内重复 |
| `EXAMPLE_STATE_INVALID` | `FAILED_PRECONDITION` | 400 | 当前状态不允许该操作 |

**兼容性**：说明本次是否有破坏性变更（`buf breaking` 结果），以及废弃字段的迁移计划。

## 9. 事件

<!-- 列出本服务生产和消费的全部事件；subject 不带设备级 token；消息体为 protobuf（api/proto/iot/event/v1）；头部为 CloudEvents 字段 + traceparent + Nats-Msg-Id。命名与消费者参数见 messaging-nats.md。表中内容均为示例。 -->

**生产**

| Stream | Subject | `ce-type` | 消息体（proto） | 幂等键（`Nats-Msg-Id`） | 主要消费者 |
|---|---|---|---|---|---|
| `DOMAIN` | `dom.example.example.created` | `{按 messaging-nats.md 命名}` | `iot.event.v1.{Message}` | outbox 事件 ID | {缓存失效 / saga / 联动方} |
| `AUDIT` | `audit.example.example.updated` | `iot.audit.record.created.v1` | `iot.event.v1.{Message}` | 审计事件 ID | iam |

**消费**

| Stream | Subject 过滤 | 消费者（durable） | 有无副作用 | 幂等方式 | MaxDeliver / DLQ |
|---|---|---|---|---|---|
| `EVENTS_{p}` | `iot.evt.*.prop.>` | `{svc}-{用途}` | 有 | inbox 去重（键 = mid） | {n} 次后进入 `dlq.{svc}.>` |

**顺序与时间语义**：说明是否依赖顺序；新旧判定依据（事件时间 / version / epoch）；补传数据是否触发实时逻辑。

## 10. 容量评估

<!-- 以总体设计的容量基线（100 万连接、峰值 10 万 msg/s）为起点，写清假设与推导，压测后回填实测值。 -->

| 维度 | 估算值 | 依据 / 假设 | 压测实测 |
|---|---|---|---|
| 北向 QPS（读 / 写） | | {租户数 × 活跃用户 × 人均操作频率} | |
| 消息速率（消费 / 发布） | | {峰值 10 万 msg/s × 本服务处理占比} | |
| 在线连接数 | | {仅接入类服务填写} | |
| gRPC 并发 / 下游调用放大 | | {每个请求调用下游的次数} | |
| PostgreSQL 存储 | | {行数 × 行宽 × 保留期，含索引放大} | |
| TDengine 写入 / 存储 | | {行 / 秒，压缩后 GB / 天} | |
| Valkey 内存 | | {key 数 × 平均大小} | |
| S3 存储 | | {对象数 × 平均大小 × 保留期} | |
| 实例规格与副本数 | | {CPU / 内存 / 副本，HPA 或 KEDA 指标} | |

**瓶颈与扩展方式**：说明首个瓶颈在哪里，以及水平扩展的手段（分片、分区数 P、副本数）。

## 11. 可靠性

**失败模式与降级**

| 故障场景 | 影响 | 检测（指标 / 告警） | 处置与降级 |
|---|---|---|---|
| PostgreSQL 不可用 | | | |
| NATS 不可用或积压 | | | |
| Valkey 不可用 | | | |
| 下游服务超时 | | | |
| 实例被杀 / 滚动升级 | | | 优雅 drain，在途请求完成后退出 |

**超时与重试**

| 调用 | 超时 | 重试策略 | 幂等保障 |
|---|---|---|---|
| 北向请求 | {例如 5s，deadline 全链路传递} | 不重试 | `Idempotency-Key` |
| 下游 gRPC | | {仅幂等方法，指数退避 + 抖动，上限 N 次} | |
| 消息消费 | AckWait {n}s | NAK 指数退避，超过 MaxDeliver 进 DLQ | inbox / 覆盖写 |

**提交点与幂等**：写明每条链路在什么时刻算「已提交」（何时 ack、何时返回成功），以及重复投递时如何保证结果一致。

**一致性**：跨服务数据如何保证最终一致（outbox、saga、巡检任务）。

## 12. 安全

| 方面 | 设计 |
|---|---|
| 认证 | {北向 JWT / AK-SK 由 apigw 校验；服务间 mesh mTLS + 内部 principal 令牌} |
| 授权 | {每个 RPC 的权限码由拦截器校验；数据权限范围} |
| 多租户 | {所有读写携带并校验 tenant_id；PostgreSQL RLS 兜底} |
| 对象级权限（BOLA） | {在服务内校验资源归属与授权范围，列出需要校验的接口} |
| 敏感字段 | {字段清单；经 pkg/crypto 信封加密，存为 *_cipher + key_version；日志经 LogValuer 脱敏} |
| 出站请求 | {是否访问外部地址；必须经 pkg/egress} |
| 用户脚本 | {如需执行租户脚本，只能调用 script-runner} |
| 审计 | {哪些操作记审计，含变更前后值} |

**STRIDE 威胁分析**

| 类别 | 威胁场景 | 对策 |
|---|---|---|
| S 伪装 | {伪造令牌 / 设备身份} | |
| T 篡改 | {篡改请求或消息} | |
| R 抵赖 | {否认执行过敏感操作} | |
| I 信息泄露 | {跨租户读取、日志泄露敏感信息} | |
| D 拒绝服务 | {超大分页、慢查询、消息风暴} | |
| E 权限提升 | {越权调用管理接口} | |

## 13. 监控告警

<!-- 指标命名 iot_<子系统>_<名称>_<单位>，控制标签基数（禁止 device_id 等高基数标签）；细则见 observability.md、logging.md。 -->

**指标**

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_{子系统}_{名称}_total` | Counter | `result` | |
| `iot_{子系统}_{名称}_duration_seconds` | Histogram | `operation` | 带 exemplar 关联 trace_id |
| `iot_mq_consumer_pending_messages`（`pkg/mq` 提供） | Gauge | `stream`、`consumer` | 消费积压，KEDA 扩缩依据 |

**日志与追踪**：列出关键 span 名称、需要记录的业务字段（tenant_id、device_id 等），以及采样策略。

**看板**：{Grafana 看板 JSON 的入库路径与面板清单：RED、依赖、积压、业务指标}

**告警规则**

| 告警 | 表达式摘要 | 持续时间 | 级别 | runbook |
|---|---|---|---|---|
| `{AlertName}` | | | critical / warning | `docs/ops/runbooks/{svc}/{告警名 kebab-case}.md`（按 [runbook 模板](runbook.md) 编写） |

**SLO**（由 Sloth 生成多窗口燃烧率告警）

| SLI | 目标 | 窗口 | 说明 |
|---|---|---|---|
| 可用性：非 5xx 请求占比 | {99.9%} | 30d | |
| 延迟：P99 < {300ms} 的请求占比 | {99%} | 30d | |

**健康检查**：`/healthz` 只反映进程存活；`/readyz` 反映依赖就绪（列出纳入就绪判断的依赖）。

## 14. 发布与回滚

**数据库迁移**（expand / contract，兼容 N-1 版本）

1. expand：新增列 / 表 / 索引（`CREATE INDEX CONCURRENTLY`），新旧版本都能运行。
2. 发布新版本：先灰度，观察指标与 SLO，再全量。
3. 回填数据（如需要）：后台任务分批执行，可重入。
4. contract：确认没有旧版本实例后，在后续版本中删除旧列 / 旧逻辑。

**灰度策略**：{按服务、按租户或按比例；观察哪些指标；放量节奏}

**回滚步骤**

1. 回滚应用版本（Helm rollback 到上一版本）。
2. 迁移只前滚：依赖 N-1 兼容保证旧版本可在新 schema 上运行，不执行 down 迁移。
3. 如有数据修复，使用可重入的修复任务，并在改动记录中登记。

**配置与开关**：{新增配置项、默认值、功能开关；生产模式下默认密钥拒绝启动}

## 15. 开放问题

| 编号 | 问题 | 负责人 | 截止日期 | 结论 |
|---|---|---|---|---|
| Q1 | | | | |

## 16. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| YYYY-MM-DD | | 通过 / 需修改 | |
