# data 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/data`（部署单元：`data-writer`、`data-api`，同一二进制 `data serve`，由配置 `units` 区分；一次性子命令 `migrate`） |
| 负责人 | data 设计者（P2） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | **待评审** |
| 日期 | 2026-12-22 |
| 实施阶段 | P2「data（writer + api）」；第 3 节逐项标注 P2 实现与后移到 P3、P4、P5、P7 的部分 |
| 关联 ADR | [ADR-0005 TDengine 时序存储](../adr/0005-tdengine-time-series-storage.md)、[ADR-0008 提交点与幂等](../adr/0008-storage-commit-points-and-idempotency.md)、ADR-0010（UUIDv7）、ADR-0018（API 约定）、[ADR-0019 STMT2 写入验证](../adr/0019-tdengine-stmt2-verification.md)、ADR-0027（服务身份）、ADR-0028（审计管道）、ADR-0033（产品配置的下游缓存）、[ADR-0036 长任务框架](../adr/0036-long-running-task-framework.md)、ADR-0041（消费者幂等）、[ADR-0046 data-api 查询通道的写入风险](../adr/0046-tdengine-reader-write-risk-acceptance.md)、[ADR-0047 报文追踪合并](../adr/0047-batched-message-traces.md)、[ADR-0054 报文追踪的记录条件](../adr/0054-exception-only-message-traces.md)，均已接受；ADR-0046 的补偿措施是 data-api 生产上线的条件（第 14 节）。索引见 [ADR 索引](../adr/README.md) |
| 关联改动记录 | [0103 P2 data 设计与契约](../0103-data-design.md)；实现见第 19 节 |
| 上游设计 | [总体设计](../architecture/platform-design.md) §2、§5.5、§6「data」、§10 P2；[P2 数据面共享契约](data-plane.md)（下文简称「数据面契约」）；[TDengine 规范](../standards/database-tdengine.md)；[设备协议](../protocol/device-protocol-v1.md) §4、§5；[product 设计](product.md) §5.4；[device 设计](device.md) §6.11 |

> **P3 增量设计。** 状态与切换分析、插值、导出、降采样、合格属性镜像与执行归档见 [P3 数据设计](p3-data.md)。新增的业务类 DLQ 只允许原服务按[处置矩阵](p3-contracts.md) §9 补偿。 [上行设计](p3-ingest.md)要求扩宽原 data-writer-tdengine 过滤并逐序号登记，另收 processor 凭证。PG 整体不可用时相关通道暂停确认，不能靠缓存路由宣布完整。

## 1. 背景

- **业务场景**：设备上报的属性、事件、上下线、指令与报文追踪要长期保存并可查询。控制台需要最新值、历史曲线、窗口聚合，以及对异常报文、指令与调试期间的报文回答「这条消息去了哪里」；运维需要查看、重放或丢弃进入死信的消息。
- **输入**：processor 把上行转换为 `DeviceEvent` 写入 EVENTS，把需要留存的处理记录写入 TRACE（数据面契约 D13：默认只有异常与模拟报文，产品开启调试时为全部报文）；command 把指令状态写入 EVENTS 的 `cmd` 事件；product 发布物模型时给出累积存储 schema。这些契约由数据面契约 §6、§7、§10 定义，本文只引用。
- **与其他服务的关系**：

| 对方 | 关系 |
|---|---|
| processor、command | 只经 EVENTS、TRACE 交互，没有同步调用 |
| product | writer 与 api 经 `pkg/productclient` 读取存储 schema 与物模型 |
| iam | writer 用 `ListTenantStates` 对账租户档位；api 用 `ResolveRolePermissions` 做功能级授权 |
| device | api 用 `ResolveDeviceTargets` 做设备集合解析与对象级授权 |
| push | 引用本文登记的读权限码，不调用 data |
| apigw | 转码 `iot.data.v1` 的北向接口 |

## 2. 目标

| 编号 | 目标 | 指标 | 验证 |
|---|---|---|---|
| G1 | 写入零丢失 | 1 万 msg/s 持续 30 分钟，`prop_{pid}`、`event` 的行计数与发送侧按数据面契约 §12.7 的口径一致 | 压测 |
| G2 | 写入时延 | 稳态下事件 PubAck 到 TDengine 写入成功 P99 < 1 s，到 Valkey 最新值 P99 < 300 ms | 压测，`iot_data_writer_end_to_end_seconds`；指令日志的写入是否适用待确认，见 [0243](../0243-p2-merge-open-verification.md) A3 |
| G3 | TDengine 停机可恢复 | 停止全部写入用 taosAdapter 30 分钟：最新值、状态、指令照常；恢复后 15 分钟内补写完成（第 12 节），设备库行数完整，data 的 DLQ 为空，任何消息的 NumDelivered 不随熔断开合增长 | 混沌测试（数据面契约 G4） |
| G4 | 重投幂等 | 对 data 的每个 durable 注入重复投递与死信重放，行数不变；`cmd_log` 的 `revision` 与 command 的 PG 一致 | 集成测试 |
| G5 | schema 演进不停写 | 1 万 msg/s 下首次建表、加列与加宽 `VARCHAR` 期间没有消息进入 DLQ；从 `tsl.published` 提交到 DDL 完成 P99 < 5 s | 压测 |
| G6 | 查询时延 | 最新值 P99 < 100 ms；单设备 24 小时内一页原始数据 P99 < 500 ms；1 台设备 7 天按 1 小时聚合 P99 < 2 s | 压测（10 万设备、写入负载不停） |
| G7 | 查询隔离 | 一个租户以最多的属性路径并发聚合、持续超时并占满自己的名额时，其他租户的查询 P99 增量 < 20%，没有 `UNAVAILABLE` | 压测；尚未达标，见 [0243](../0243-p2-merge-open-verification.md) A1 |
| G8 | 越权为零 | 他租户、数据范围外、无权限码、应用主体访问死信接口全部被拒 | 越权矩阵（TEST-49） |
| G9 | 全链路可查 | 有报文记录的上行（数据面契约 D13）按 mid 在处理完成 5 s 内能查到处理记录及其事件；指令 mid 能查到指令流水，含设备应答的结果码与输出；没有报文记录时按第 6.8 节的规则返回 | e2e，分别使用默认产品与开启调试的产品 |
| G10 | 死信处置可追溯 | 每次重放与丢弃都先有审计；1 万条死信批量重放在 5 分钟内完成；执行者被 kill -9 后没有遗漏，重复发布由去重窗口与消费者幂等吸收，存储结果不重复 | 集成测试 |

## 3. 范围与非目标

### 3.1 总体设计 §6 data 职责的阶段归属

| 能力 | 阶段 | 说明 |
|---|---|---|
| 属性、扩展属性、事件、状态、指令流水写 TDengine | **P2** | 第 6.1、6.3 节 |
| 报文与连接追踪写 `iot_trace` | **P2** | 第 6.1 节 |
| Valkey 最新值与回填 | **P2** | 第 6.4 节 |
| schema 管理器、`data-dom-tsl`、写入补偿、DDL 审计 | **P2** | 第 6.5 节 |
| 租户档位路由、换档后多库归并 | **P2** | 第 6.11 节；修改档位的接口在 P4 开放，见[配额与计量](p4-quota.md)第 5.6 节，P2 以集成测试验证换档 |
| 最新值查询（单台、批量）、原始数据、窗口聚合 | **P2** | 第 6.6、6.7 节 |
| 事件、上下线、报文、连接日志查询 | **P2** | 第 6.6 节 |
| 按 mid 查全链路 | **P2** | 第 6.8 节 |
| DLQ 查看、重放、丢弃与批量重放任务 | **P2** | 第 6.9、6.10 节 |
| 状态分析（状态时长、状态切换）、插值查询 | P3 | 与规则引擎的窗口计算一起实现 |
| 降采样（`iot_rollup`，scheduler 触发）、SQL 周期聚合的内部接口 | P3 | TD-56 |
| 数据异步导出 | P3 | `pkg/lro` + 自托管对象存储的 `iot-exports` |
| 规则执行与告警流水查询 | P3 | 表 `rule_exec` 由 rule 的事件写入 |
| 统计计量（`usage`、设备概览、消息量 Top N）、仪表盘配置 | P4 | 见[配额与计量](p4-quota.md) |
| 设备日志、Job 与 OTA 流水、报文重放与重算 | P4 | 见 [P4 数据面](p4-dataplane.md)第 8～10 节 |
| 设备、产品、租户删除的数据清理 | P4 | 见[清理与注销](p4-purge.md)第 6 节；P2 不清理子表，已删除设备的数据按 KEEP 过期，P4 上线后补清 |
| 轨迹回放、资产指标 | P7 | — |
| 百万设备的生产规格复测 | P5 | ADR-0019 |

### 3.2 非目标

- 不做通用 SQL 查询接口，不接受客户端传入的表名、列名或条件表达式。
- 不承诺 `msg_log`、`conn_log` 完整：TRACE 是辅助数据，TDengine 停机期间写满后丢弃较早的追踪，按上限流量约保留最近 13 分钟（数据面契约 §13.2）。`msg_log` 默认也不含成功报文（D13），因此不能用它统计租户的消息数，按租户的用量由 P4 的计量提供。
- 指令的当前状态以 command 的 PostgreSQL 为准；`cmd_log` 是归档流水，可能落后。
- 不提供死信的批量丢弃：未处理的死信 14 天后过期。
- 不修正设备时间：超前或过旧的判定由 processor 完成（TD-39），writer 只丢弃早于 KEEP 的数据。P4 的设备日志例外：过旧的记录改用接收时间写入，见 [P4 数据面](p4-dataplane.md)第 8.3 节。

## 4. 架构

### 4.1 架构图

```mermaid
flowchart LR
  subgraph nats["NATS JetStream"]
    EVT[["EVENTS_p"]]
    TRC[["TRACE_p"]]
    DOM[["DOMAIN"]]
    DLQ[["DLQ"]]
    TSK[["TASKS"]]
  end
  subgraph writer["data-writer（≥ 2 副本）"]
    W1["data-writer-tdengine<br/>属性、事件、状态"]
    W2["data-writer-cmdlog<br/>选主运行"]
    W3["data-writer-trace"]
    W4["data-writer-latest"]
    SM["schema 管理器<br/>选主运行，含 data-dom-tsl"]
    RT["档位路由<br/>data-dom-tenant 与对账"]
    OB["outbox relay<br/>选主运行"]
  end
  subgraph api["data-api（≥ 2 副本）"]
    Q["查询：最新值、流水、聚合、全链路"]
    D["死信与批量重放任务"]
  end
  EVT --> W1
  EVT --> W2
  EVT --> W4
  TRC --> W3
  DOM --> SM
  DOM --> RT
  W1 --> TA1["taosAdapter（写入用）"]
  W2 --> TA1
  W3 --> TA1
  SM --> TA1
  W4 -->|"回填读取"| TA1
  W4 --> VK[("Valkey iot:dp")]
  TA1 --> TD[("TDengine")]
  TA2["taosAdapter（data-api 专用）"] --> TD
  Q --> TA2
  Q --> VK
  D --> DLQ
  D -->|"重放到原 subject"| nats
  TSK --> D
  writer --> PG[("PostgreSQL data 库")]
  api --> PG
  OB -->|"审计、任务步骤"| nats
  GW["apigw"] --> api
  writer --> PRD["product"]
  RT --> IAM["iam"]
  Q --> DEV["device"]
  Q --> PRD
```

### 4.2 部署单元

| 单元 | 内容 | 依赖 | 副本与资源（P2 压测） | 扩缩 |
|---|---|---|---|---|
| `data-writer`（`units: [writer]`） | 全部 writer 消费者、schema 管理器、档位路由、outbox relay | NATS、写入用 taosAdapter、Valkey（写）、PG、product、iam | 2 副本，各 2 核 / 1 GiB | KEDA，2～4 副本 |
| `data-api`（`units: [api]`） | 北向 gRPC、批量重放执行者、任务清理者 | 专用 taosAdapter、Valkey（只读）、NATS、PG、device、product、iam | 2 副本，各 2 核 / 1 GiB | HPA 按 CPU 70%，2～4 副本 |

- **data-writer 的扩缩**（MQ-74）：触发指标为 `data-writer-tdengine` 与 `data-writer-latest` 的积压；上限 4 与 MaxAckPending 的核算一致。`data-writer-cmdlog`、`data-dom-tsl` 只在 leader 上运行，`data-writer-trace` 可以丢弃旧数据，三者不参与触发。熔断暂停期间积压上升可能触发扩容，这时增加副本不会加快处理，但恢复后可用于补写，因此接受。
- 两个单元共用一个 Go 模块、一个 PG 库与服务身份 `data`，但使用各自的 NATS 用户、Valkey 用户、TDengine 账号与端点（数据面契约 §11）。单元之间的权限差异靠凭据与 NetworkPolicy 区分，不靠服务名。
- **部署清单**：两个单元使用同一镜像、同一环境变量前缀 `IOT_DATA_` 与同一个迁移作业，工作负载名为 `data-writer` 与 `data-api`，以 `IOT_DATA_UNITS` 指定单元。凭据字段、端口、网络放行、资源与扩缩方式都按工作负载名配置，抓取目标的 `service` 标签也取工作负载名。data-writer 只有管理端口；`data_platform` 口令、分页密钥与 apigw 的公钥只给 data-api。
- `units: [writer, api]` 只用于 `allinone` 与本机开发；生产配置检查拒绝同时启用两个单元，因为那样会让一个进程同时持有两套凭据。

### 4.3 关键设计决策

| 编号 | 决策 | 理由 |
|---|---|---|
| D1 | 全部 DDL 由 schema 管理器的 leader 执行，写入补偿经 PG 表 `schema_request` 转交 | 符合已接受的 ADR-0005 约定 5，不需要新 ADR；同一超级表的 DDL 天然串行；writer 不必在写路径上调用 DDL |
| D2 | `cmd` 事件由独立 durable `data-writer-cmdlog` 消费，只在 leader 上运行 | `cmd_log` 要先读已存 `revision` 再写，多副本并发会让旧状态覆盖新状态（TD-25）；独立消费后不拖慢属性写入 |
| D3 | 写 TDengine 的消费者共用一个熔断，写 Valkey 的消费者有自己的熔断；`data-writer-tdengine` 另受 product 熔断与补偿通道熔断控制。任一熔断打开时暂停拉取 | 依赖整体不可用不应消耗投递次数，也不应把大量正常消息送进 DLQ |
| D4 | 按事件 `receive_time` 选择档位库（`cmd_log` 按指令创建时间） | 重投与死信重放总是写回同一个库，覆盖写才能幂等 |
| D5 | `prop_ext.mid` 由事件 mid 与属性标识符确定性派生，保留时间前缀 | 同一报文的多个超长属性不互相覆盖，重投得到同一主键（product Q9） |
| D6 | 最新值键带「已回填」标记，读取方据此判断是否需要从 TDengine 补齐 | Valkey 丢失后第一条上报只含部分属性，没有标记就无法区分「设备没报过」与「还没回填」 |
| D7 | data-api 每次查询都经 device 校验设备可见性，不缓存 | 数据范围与设备归属随时可变，缓存会让撤权后仍能读取（TD-23、数据面契约 §8.1） |
| D8 | 查询在独立 goroutine 中执行，截止时间到即返回，名额在查询真正结束后才释放；writer 的预读、探测与回填使用同一方法 | 实测 adapter 失去响应时驱动要 30～45 s 才返回；不这样做，一次故障会占满请求与连接，writer 的处理超时也不成立 |
| D9 | 死信重放先提交审计再发布；按代码内的重放登记表核对原 subject | 重放持有多类 subject 的发布权，必须有不可绕过的记录，也不能借死信内容把消息送到其他域 |
| D10 | 死信资源名使用 DLQ 流序号，不另建索引表 | DLQ 流是唯一事实来源；序号唯一且单调，不需要双写（API-13 登记的例外，第 20 节 Q1） |
| D11 | 写会话按语句哈希固定，同一条语句正在执行时，后到的分组合并到下一次执行 | 属性写入按（产品 × 列集合）拆分，每次执行的行数很少；taosAdapter 为每条缓存语句占用一个线程和约 350 KB 内存，不能让每个会话都缓存全部语句（第 12 节实测） |
| D12 | 「属性未声明」与「取值超过声明宽度」由 writer 按存储 schema 判定，`schema_request` 只表示「把表结构补到产品最新 schema」 | 存储 schema 只增不减，缓存版本不低于事件版本时即可下结论；请求按超级表共享，不能让一条坏消息影响同表的其他消息 |

## 5. 领域模型

### 5.1 概念与关系

| 概念 | 含义 | 事实来源 |
|---|---|---|
| 存储 schema | 一个产品全部已发布属性的列与编码，单调只增（`StorageSchema`） | product；TDengine 实际结构是它的投影 |
| 租户存储记录 | 租户在各时间段使用的档位库 | iam 给出当前档位，data 的 `tenant_storage` 保存换档历史 |
| 最新值 | 设备每个属性采样时间最大的值 | TDengine；Valkey 是缓存 |
| 流水 | 事件、上下线、指令、报文、连接记录 | TDengine；指令状态以 command 为准 |
| 死信 | `dlq.{svc}.{durable}` 上的一条消息 | DLQ 流 |
| 批量重放任务 | 对一个消费者的一段死信分步重放 | `data_task`（`pkg/lro`） |

### 5.2 属性值的存储形式

| 物模型类型 | `prop_{pid}` 列 | 北向 `PropertyValue` |
|---|---|---|
| int、long | `INT` / `BIGINT` | `int_value` |
| float、double | `FLOAT` / `DOUBLE` | `double_value`（float 按单精度的最短十进制还原，不暴露 0.1f 的尾差） |
| bool | `BOOL` | `bool_value` |
| enum | `INT` | `int_value` |
| text | `VARCHAR(n)` | `string_value` |
| date | `BIGINT` | `int_value`（UTC 毫秒） |
| struct | 每字段一列 | `json_value`，由各字段组装；全部字段为 NULL 时视为没有值 |
| array、超长 text / struct | `prop_ext` 的一行 | text 为 `string_value`，其余为 `json_value` |

类型映射只在 `protocol/tsl` 实现一份（TD-17）；data 只把 `StorageColumn` 转为 `tdx.Column`，从列还原属性取值使用第 5.4 节的属性目录。

### 5.3 租户存储档位

- `tenant_storage.periods` 是按起始时间升序、首尾相接的时间段列表：

  ```json
  [
    {"database": "iot_d90", "start_time": null, "end_time": "2027-05-01T08:02:00Z"},
    {"database": "iot_d365", "start_time": "2027-05-01T08:02:00Z", "end_time": null}
  ]
  ```

- 第一段没有起点，覆盖任意早的时间，因此新发现的租户、积压消息与死信重放总能选到库；最后一段没有终点。时间为 RFC 3339 UTC，毫秒精度，区间左闭右开。
- 换档总是在末尾追加一段，生效时刻取「现在 + 2 分钟」与上一段起点中较晚者。全部副本每 30 s 刷新一次路由缓存，生效前都已看到新的一段，因此同一事件不会在不同副本上写入不同的库。
- 尚未生效的段也不替换、不删除：某个副本若因 PG 不可用而沿用旧路由，它写入的库仍在 `periods` 中。查询读取全部未过期时间段（结束时间晚于当前时间 − 该库 KEEP）的库，不按时间段边界剔除（第 6.6 节），因此沿用多久都能查到。同一个库可以出现在多段中，查询时只查一次。
- 设备数据按「事件的 `receive_time` 落在哪一段」选库，与处理时刻无关。`iot_trace` 不分档位。
- writer 与 api 都从 PG 读取路由，在进程内缓存。writer 负责对账与写入（第 6.11 节），api 只读：遇到未知租户时重读一次（每租户 5 s 至多一次），仍没有时返回 `UNAVAILABLE`。
- 各库的名称、档位与 KEEP 是 `pkg/tdx` 中的常量表（TD-06），`iotctl` 建库与 data 计算 `NotBefore`、最早可查时刻都用它。业务账号以 `SYSINFO 0` 创建，实测读不到 `ins_databases` 的 `keep` 列，因此不在运行时查询；库的实际参数与常量不一致由 `iotctl` 报告。

### 5.4 存储 schema 缓存

writer 与 api 各自按（租户, 产品）缓存 `StorageSchema`，以 `version` 标识，版本只增不减（ADR-0033 约定 7）。writer 的回源条件：

1. 缓存中没有该产品；
2. 事件的物模型版本大于缓存版本；
3. 事件没有携带物模型版本，且含有缓存中不存在的属性：每产品每 10 s 至多回源一次，限速窗口内的消息 NAK；
4. 写入补偿（第 6.5 节），不读缓存、强制回源。

api 在 `ProductConfig.thing_model_version` 大于缓存版本时回源。并发回源按产品用 singleflight 合并。

`StorageSchema` 是全部已发布版本的并集，因此缓存版本不低于事件的物模型版本（条件 3 为回源之后）时，下列情况重试也不会成功，按永久错误进 DLQ：

- 属性既没有对应的列，也不在 `ext_properties` 中；
- 取值的类型不符，或长度超过 schema 声明的宽度；
- product 返回产品不存在或尚未发布物模型。

**product 不可用**：需要回源而失败的消息按暂时性错误 NAK。连续 5 次 `UNAVAILABLE` 或超时后 product 熔断打开，`data-writer-tdengine` 暂停拉取，失败的消息返回 `mq.Hold`，不消耗投递次数；每 5 s（失败时翻倍，上限 30 s）对最近失败的产品回源一次，连续 3 次成功后恢复。只有缓存未命中才会调用 product，全部产品都有缓存时熔断不会打开。

**属性目录**：`property_id` → 各列的列名、物模型类型与 struct 字段原名。列名全部小写，两段列名又可能是 struct 属性的字段或模块的属性，不能由列名反推属性，因此目录由物模型正向生成：

1. 取 `StorageSchema.version` 对应版本的物模型，以 `tsl.ColumnName` 生成各属性与 struct 字段的列名；
2. 仍没有对应属性的列来自已废弃的属性或字段：对这些列去重后的每个 `first_version`，取该版本的物模型同样生成并合并，同一 struct 的字段取并集；
3. `ext_properties` 中的属性直接按 `encoding` 读取，不需要物模型定义。

合并后仍有列没有对应属性时报错，不忽略。物模型经 `ResolveThingModel` 取得，版本不可变；目录按（租户, 产品, `StorageSchema.version`）缓存，writer 的回填与 api 的查询共用同一实现。

### 5.5 属性查询模型

- 客户端以物模型标识符指定属性，模块属性写作 `{模块}:{属性}`，struct 字段在聚合中写作 `{属性}.{字段}`。
- 标识符经属性目录解析，因此已废弃的属性与 struct 字段的历史仍可查询。目录中没有的返回 `DATA_PROPERTY_NOT_FOUND`，metadata 带属性名。
- 时间范围为 `[start_time, end_time)`，两端都必填（TD-40）。起点早于租户可查询的最早时刻返回 `DATA_QUERY_RANGE_EXCEEDED`，不静默截断。最早时刻 = 当前时间 − 租户各时间段所在库 KEEP 的最大值，报文与连接日志为 15 天。
- 原始数据以「采样时间」为一条记录：同一时刻的多个属性合并为一条，未上报的属性不出现；所请求的属性都没有取值的时刻不产生记录。
- 数据点时间（最新值、原始数据、聚合窗口起点）在 API 中为毫秒时间戳字段 `ts`（ADR-0018 约定 4）；请求的时间范围与流水类记录的时间仍为 `Timestamp`。

### 5.6 死信

一条死信 = 原消息体 + 原消息头 + `Iot-Dlq-*` 头（来源流与序号、原 subject、消费者、投递次数、原因、进入时间，MQ-58）。来源（服务, durable）取自死信所在的 subject `dlq.{svc}.{durable}`，它受 NATS 授权约束，消息头不受约束。可重放需要同时满足：

1. 来源在重放登记表中；
2. 原 subject（`Iot-Dlq-Subject`）匹配该 durable 登记的过滤；
3. 原 subject 属于数据面契约 §5.16 列出的可重放集合，且不是 MQ-19 的前四项 core 广播 subject（没有 durable，不会产生死信）；
4. `ce-id`、`ce-type`、`ce-source`、`Iot-Dlq-Subject`、`Iot-Dlq-Consumer` 都存在且格式合法，`Iot-Dlq-Consumer` 与来源的 durable 相同。

不满足时返回 `DLQ_MESSAGE_NOT_REPLAYABLE`，metadata 的 `rule` 取 `consumer_unregistered`、`subject_mismatch`、`subject_denied`、`headers_invalid`。

重放登记表是代码内的常量表，与 [NATS 规范](../standards/messaging-nats.md) 消费者登记表由契约测试逐项比对。按脚本池建立的消费者以模式 `processor-script-{pool}` 登记：池名满足 `^[a-z0-9][a-z0-9-]{0,31}$` 即可，登记的过滤由池名推导为 `iot.scriptretry.{pool}` 与 `iot.scriptretry.{pool}.sim`，增减池时不改 data 的配置。登记表的作用是限制来源：某服务的凭据被盗后可以往自己的 `dlq.{svc}.>` 写入伪造死信，但不能借重放把消息送到它的消费者并不订阅的 subject。

## 6. 关键流程

### 6.1 设备数据与追踪写入

```mermaid
sequenceDiagram
  autonumber
  participant E as EVENTS_p
  participant W as data-writer-tdengine
  participant R as 路由与 schema 缓存
  participant TD as TDengine
  participant Q as DLQ
  E->>W: 一批（≤ 1000 条或 100 ms）
  W->>W: 解码、核对 subject 与信封，跳过 simulated
  W->>R: 租户的库、产品的列
  W->>W: 按（库, 超级表, 列集合）分组，合并同设备同 ts
  par 每组一次写入，单批 ctx 10 s
    W->>TD: STMT2 批量写入，同一语句的分组跨分区合并
  end
  alt 该消息涉及的分组全部成功
    W->>E: Ack
  else 表结构落后（缺表、缺列或列宽不足）
    W->>R: 补偿（第 6.5 节），重试一次
  else 单条非法
    W->>Q: 转入 DLQ
  else 存储整体不可用
    W->>W: 记入熔断，返回 Hold 或 NAK
  end
```

**处理规则**

1. 解码失败、`ce-tenant` 或 subject 中的租户与消息体不符：永久错误，进 DLQ。`DeviceEvent.simulated = true`：直接 ack，不写入。
2. PROPERTY 事件的每个时间组拆为 `prop_{pid}` 的一行与 `prop_ext` 的若干行；EVENT 写 `event`；STATUS 写 `status_log`。
3. 同一批内同一设备同一 ts 的属性行合并，后到的值覆盖先到的；列按字典序排列，只列出实际上报的列，从不绑定 NULL（TD-35）。
4. 一条消息可能分到多个组，全部组写入成功后才 ack。部分组失败时整条重投，已写入的组由覆盖写吸收。
5. 早于 `NotBefore`（当前 − KEEP + 1 天）的行计数后丢弃，不进 DLQ。KEEP 取自第 5.3 节的常量表。启用 P3 来源证明后，属性事件只要有一个数据点过期就整条不写，并登记保留期缺口。P4 改为按数据点处理：早于「接收时间 − KEEP + 2 天」的点只丢弃该点，不登记缺口；其余的点从接收到写入超过 1 天才会越过 `NotBefore`，这时仍整条不写并登记缺口。设备日志不丢弃，改用接收时间。见 [P4 数据面](p4-dataplane.md)第 8.3 节。

**合并执行**（D11）：`pkg/tdx` 按语句哈希固定写会话，因此同一条语句同一时刻只有一次执行。执行期间，其他分区的批次提交的同语句分组进入等待队列，在下一次执行中合并写入，每次 ≤ 1000 行且 < 1 MB。同一设备总在同一分区，合并不会产生重复主键。合并后的执行返回 `ErrInvalidData`、`ErrExpired` 或 `ErrSchemaMismatch` 时，各批次用自己的分组单独重写一次，再按下表处理。等待合并的时间计入该批次自己的 10 s，到期按单批超时处理。

**错误分类**

| 情形 | 处理 |
|---|---|
| 属性未声明、取值类型不符或超过声明宽度 | 组列时逐条消息判定（第 5.4 节；固定超级表的列宽取第 8.1 节的定义），该消息按永久错误进 DLQ |
| `WriteResult.Invalid` 中原因为 `tdx.ErrValueTooLong` 的行 | 取值已通过声明宽度检查，说明表列尚未加宽：按第 6.5 节补偿后重写涉及的消息一次；仍超长 NAK 退避 |
| `WriteResult.Invalid` 中的其他行 | 该行来自单条消息：该消息进 DLQ；来自合并行：拆成各消息单独写一次以定位来源，其余照常写入 |
| `ErrInvalidData`、`ErrExpired`（整批被拒） | 本次投递内按消息二分重写，定位到的非法消息进 DLQ，过期数据丢弃（TD-36）；剩余时间不足一次写入时停止拆分，未完成的 NAK |
| `ErrSchemaMismatch` | 按第 6.5 节补偿，重试一次；仍失败 NAK 退避 |
| `ErrUnavailable`（含磁盘空间不足，第 6.2 节）、单批超时 | 先记入熔断；熔断已打开返回 `mq.Hold`，否则 NAK 退避 |
| 其他（`TDENGINE_INTERNAL`） | NAK，达到 MaxDeliver 后进 DLQ |

**处理时间预算**：攒批 100 ms + 2 ×（单批 10 s + 关闭连接约 2 s）+ 补偿等待 5 s ≈ 29.1 s ≤ HandlerTimeout 30 s；AckWait 60 s（TD-36）。

**`data-writer-trace`** 的流程相同，写 `iot_trace` 的 `msg_log` 与 `conn_log`，与上面共用 TDengine 熔断。一条 `MessageTraceBatch` 展开为多行，逐条校验租户、分区与字段：任一条需要重试或暂停时整条消息重投，全部无效才算永久错误，部分无效只丢弃该条并计数（ADR-0047）；永久错误与超过投递次数的消息直接 Term 并计数，不进 DLQ。`MessageTrace.simulated = true` 照常写入 `msg_log`，并填写 `simulated` 列（数据面契约 D14）。`dropped` 序列化后超过 16000 字节时改写为 `{"truncated":true,"count":N,"items":[…]}`，保留放得下的前若干条。

**遥测日志来源**

启用 `telemetry.enabled` 后，data-writer 还要读取 `TELEMETRY_{p}` 中的常规属性与事件，原理、帧格式和切换步骤见[遥测日志](telemetry-log.md)。两个读者沿用消费者名 `data-writer-tdengine` 与 `data-writer-latest`，解码、写入、幂等和熔断也沿用上文与第 6.4 节，只有来源校验、进度和失败处理不同。

- **登记**：持有检查点租约的副本每秒查看 KV `iot_telemetry` 的读者名单，名单含两个读者后在一个事务中登记来源与起点，条件见 [P3 数据设计](p3-data.md#56-从上行到时序库的连续处理检查点)第 5.6 节。登记前不读取日志，也不影响就绪。登记后，副本完成两个读者的首次认领才就绪。已登记而 `telemetry.enabled` 为假时拒绝启动，否则没有读者推进位置，窗口会一直等待。
- **读取**：每个分区同一时刻由一个副本处理，位置按归属版本条件提交到 `telemetry_reader`，业务写入先于位置提交。租户、产品与设备只取自每条记录，属性的 `source_partition` 须等于分区数加 `p`、`source_seq` 须等于记录的原始帧序号，否则按非法输入处理。
- **依赖故障**：TDengine 或 Valkey 熔断、补偿通道暂停时整个分区原地等待，不推进位置，也不计次数。`iot_data` 不可用时，时序读者同样暂停，最新值读者继续写入，只是暂不提交位置，恢复后可能重读。
- **单条失败**：在本地最多写 3 次，其余记录都写成功后才把失败的记录转存到 `TELEMETRY_RETRY`，并在推进位置的同一事务登记 `telemetry_open`。同一批记录连续 3 轮触发熔断、期间其他写入却成功时，也按单条失败转存，避免一条记录停住整个分区。解码失败、违反契约等重试也不会成功的记录，以及本分区未决帧数达到 `max(256, 分区数) ÷ 分区数` 之后新失败的记录，不再转存，写入死信并登记缺口后才推进位置。解码时发生 panic 只影响该条记录，日志记录帧序号与下标。
- **重试**：每条未决最多尝试 8 次，次数在尝试前加一，依赖故障时退回。用尽后逐条写入死信，先登记各租户的缺口，再关闭未决。缺口表按租户隔离，不能与其他租户共用一个事务。中途退出时未决仍然打开，重投用相同的编号补齐，因此窗口不会在缺口登记之前就绪。
- **缺口**：由时序读者登记，只影响记录所属的租户，编号由来源代、流、序号和下标派生。处理器隔离的上报按原始日志的位置登记。损坏的帧、丢失的帧和无法识别租户的记录影响整个分区。最新值读者不登记缺口，之后的上报会覆盖。
- **裁剪**：两级日志由选举键 `telemetry-trim.data` 的持有者每 2 s 裁剪一次，使用处理计划维护的 NATS 身份。普通写入连接没有清理权。
- **维护**：每 15 s 更新未决指标。每分钟核对登记超过 1 小时的未决，重试消息已不存在并且再次查询时仍未关闭，才登记缺口并关闭。已关闭的标记保留 1 天。

### 6.2 TDengine 熔断

- 熔断是进程级共享对象，`data-writer-tdengine`、`data-writer-cmdlog`、`data-writer-trace`、`data-dom-tsl` 共用。
- **能读不能写**：dnode 的剩余空间低于 `minimalDataDirGB`（默认 2 GB）时，写入立即返回 `0x012E`，而查询与 `SERVER_STATUS()` 仍然成功，释放空间后数秒内恢复写入（实测，3.4.3.9）。`pkg/tdx` 把这类使整个 dnode 不可写的错误码归入 `ErrUnavailable`，由熔断处理。
- **打开**：写入与 writer 侧查询（`cmd_log` 预读、回填）分别计数，任一类连续 3 次返回 `ErrUnavailable` 或超时即打开，查询成功不会清零写入的计数。写入按消费者的一批计，批内任一分组失败即为失败，因此只有部分 dnode 不可写时也能打开。打开时对四个消费者调用 `Pause()`；处理中失败的消息返回 `mq.Hold`，留在本地续期，不消耗投递次数。
- **探测**：每 5 s 执行 `SELECT SERVER_STATUS()`，ctx 3 s；探测失败或恢复期内重新打开时间隔翻倍，上限 30 s，熔断关闭后复位。探测使用独立于查询池的连接，查询池占满时仍能反映服务端状态。它只说明可以连接，能否写入由恢复期的实际写入判断。
- **查询超时**：探测、预读与回填都在 ctx 到期时立即返回（D8）。已返回超时、仍占用连接的查询至多 4 个，达到上限时新的查询直接按不可用处理，不再占用连接。
- **暂停门**：每个消费者维护一组暂停原因，任一熔断打开即 `Pause()`，全部移除才 `Resume()`。`data-writer-tdengine` 的原因有三个：TDengine、product（第 5.4 节）、补偿通道（第 6.5 节）。
- **恢复**：连续 2 次探测成功后进入恢复期并 `Resume()`。恢复期内任何一次 `ErrUnavailable` 或超时立即重新打开，失败的消息同样返回 `mq.Hold`；连续 3 批写入成功后关闭。磁盘空间不足期间，熔断在打开与恢复中之间往复，间隔增长到上限后约每 60 s 试写一次，投递次数不增长；告警因此按「未关闭」的时长计算（第 15.2 节）。
- **启动**：TDengine 不可用时 writer 照常启动，熔断初始为打开。`data-writer-latest`、档位路由与 outbox relay 不受影响。就绪检查不包含 TDengine，否则停机期间 writer 全部副本会被摘除并反复重启。

### 6.3 `cmd_log`：先读后写

```mermaid
sequenceDiagram
  autonumber
  participant E as EVENTS_p（iot.evt.*.cmd）
  participant L as data-writer-cmdlog（leader）
  participant TD as TDengine
  E->>L: 一批（≤ 500 条或 200 ms）
  L->>L: 按 command_mid 取 revision 最大的一条
  L->>TD: 按库与租户查询已存 revision（设备、mid 集合、ts 范围）
  TD-->>L: 已存 revision
  L->>L: 校验 FencingToken，失败则整批 NAK
  L->>TD: 只写 revision 更大的整行
  L->>E: 全部 Ack，跳过的旧 revision 计数
```

- **串行保证**：消费者只在选主键 `cmdlog.data` 的 leader 上运行，每分区并发 1 批。同一设备的 `cmd` 事件总在同一分区，同一任期内同一 `command_mid` 的批次串行先读后写。
- **leader 切换**：`pkg/mq` 的处理 ctx 不随消费者停止而取消，因此 handler 把 leader 任期的 ctx 与处理 ctx 合并，失去租约时立即取消，由 `pkg/tdx` 关闭写连接中断请求。旧 leader 最晚在最后一次续约后 10 s 取消，约 2 s 后写请求中断；新 leader 最早在 15 s 后接管。每次写入前（含补偿后的重试）再次校验 FencingToken。TDengine 已接收、在连接关闭 3 s 之后才生效的旧写入仍可能覆盖新 `revision`，这是已知残余：以 command 的 PG 为准，由 G4 的一致性检查统计。
- **读取**：每个（库, 租户）一条语句，条件为 `tenant_id`、`device_id` 集合、`mid IN (…)`（每条语句 ≤ 200 个）与批内 `create_time` 的最小、最大值，结果行数以 mid 个数为上限。经写入用 taosAdapter 执行，一批的全部语句并发 4、共用 3 s。
- **处理时间预算**：攒批 200 ms + 读取 3 s + 2 ×（单批 8 s + 关闭连接约 2 s）+ 补偿等待 5 s ≈ 28.2 s ≤ HandlerTimeout 30 s。
- 每次写入携带全部列（TD-25）。`CommandRecord` 已保证是完整快照，缺失的可空字段绑定 NULL 是正确语义。
- 旧 `revision`（跨批重投、死信重放）跳过写入并 ack，计入 `iot_data_cmdlog_stale_revisions_total`。

#### 跨任期排空与核对

换主时仍有结果未知的写入，就无法证明修订单调。即使新主把修订 6 写入、确认并查到了 6，已通过复核的旧修订 5 此后仍可覆盖同一主键。两次写都成功时不会有死信。业务判断取 command 主库，涉及归档的 G4 验收仍失败。

在原表上实现 TD-25 需要旧任期**停止签发新写、已签发的每一次执行均有存储终局证据**。换主时没有证据的范围必须隔离，包括批量语句中所有无法逐行确认的键。若写前未持久记录受影响的键，就不能只隔离最后一批。实际隔离范围须扩大至能证明完整的分区，无法定位分区时覆盖整个 `cmdlog.data`。等待期间要核对 EVENTS 剩余容量。当前租约和 STMT2 没有提供这样的跨任期交接。未来自动切换还需验证驱动重试、请求超时、回执丢失与进程退出时能否取得终局证据。取不到时需重新评审存储方案与可用性目标。

按[故障核对与恢复](../ops/command-log-recovery.md)分批比对 command 与 `cmd_log`。同一时间线、来源稳定、旧写已排空、最新完整快照可由原通道重新提交时，缺失或落后项应在依赖恢复后收敛。未知结果必须重新读取两侧确认，不得由单次重放成功推断整批恢复。

#### TLA+ 模型

[CommandHistory](tla/ingest/CommandHistory.tla) 用一条指令、两个修订、两任 leader 检查 30 个状态。旧主在预读后换主，写前复核必须失败。旧主在复核后才换主，应另外让新修订先落盘、[旧写最后生效](tla/ingest/README.md#指令流水的已知残余)，按 G4 对比 PG 和归档。任期内串行只约束处理程序，无法保证 TD-25 所需的跨任期写入串行。若出现不一致，该场景未达 G4。交接前排空在途写的对照可保证该模型下修订不倒退。模型未检查实际延迟、PG 写入或自动修复，不能由租约交接推断两库最终一致。

- 不建模：新增的离线 SQL 只读两份已导出的投影，无写入、租约或重试状态。换主与在途写仍由上面的模型验证。

### 6.4 最新值与回填

**写入**：`data-writer-latest` 先执行第 6.1 节处理规则第 1 条（解码与租户核对失败进 DLQ；`simulated = true` 直接 ack 并计数，不写入、不触发回填），其余 PROPERTY 事件整批调用 `pkg/latest.Writer.Apply`：一次流水线提交，每条上报执行一次 Lua，按属性比较采样时间，大于或等于才覆盖，并把键 TTL 续为 30 天。每批最多 128 条或等待 20 ms，每分区并发 2 批。结果逐条返回：不可写的按 Valkey 熔断的规则退避或留在本地，单个键的错误只退避该条，其余照常确认。

**保留字段**：`@` 不是合法的物模型标识符字符，不会与属性冲突。

- `@backfilled` 表示该键已与 TDengine 合并过，`Apply` 返回键是否已有该标记。
- `@newest` 是全部属性中最大的采样时间，与属性在同一段 Lua 中更新，只增不减。上报中最早的采样时间不早于它时，每个属性都不早于已存的取值，直接一次写回；否则一次读出涉及的属性逐个比较，再一次写回需要覆盖的部分。键中没有该字段时先由已有属性求出。
- 合并规则与此无关，结果始终等于逐个属性按采样时间比较。基准中（每条 14 个属性）单次约 4.8 微秒，逐属性读写约 19.6 微秒。

```mermaid
sequenceDiagram
  autonumber
  participant L as data-writer-latest
  participant VK as Valkey
  participant BF as 回填队列（进程内）
  participant TD as TDengine
  L->>VK: Apply（LWW）
  VK-->>L: 已写入，键没有回填标记
  L->>BF: 按设备入队（去重、有界），带该消息的分区与流序号 S
  L->>L: Ack，不等待回填
  BF->>BF: 等待 data-writer-tdengine 在该分区的 AckFloor ≥ S
  BF->>TD: 逐库取各属性的最新值与采样时间
  BF->>VK: 逐属性 LWW 合并并写入标记
```

- **回填条件**：`data-writer-tdengine` 在该分区已确认到 S，说明此前的上报都已写入 TDengine。AckFloor 每分区每秒查询一次并缓存；等待超过 10 s 时放弃。触发消息来自 `TELEMETRY_{p}` 时，改为等待时序读者的位置达到该帧，并且该帧及之前没有未决。
- **范围**：查询该租户全部未过期时间段的库，逐属性取采样时间最大的值，相同时取较新的库。任一库查询失败时不写标记；全部库都没有该设备的子表（新设备）时直接写标记。尚未建立的列按没有取值处理（第 6.6 节）：此前的上报都已处理，列不存在说明没有写入过它的取值。
- **还原属性**：列到 `property_id`、struct 字段原名的对应关系取自属性目录（第 5.4 节），覆盖全部列与 `ext_properties`，含已废弃的属性。所用存储 schema 按第 5.4 节的条件回源，版本不低于触发消息的物模型版本，否则会漏掉新增的属性。
- 回填并发 8，队列上限 2 万台设备；队列满、TDengine 熔断打开、等待超时或取不到存储 schema、物模型时放弃，不写标记，设备下一次上报时再次触发。回填对 product 的调用不计入 product 熔断，该熔断打开时不调用。
- 10 万台设备全部丢失时，按每台约 5 ms、2 个副本各 8 并发估算约 30 s 完成。

**最新值的查询语句**（回填与 data-api 补齐共用，TD-59）：

- 普通属性查子表：`SELECT LAST(c1), COLS(LAST(c1), ts AS t1), LAST(c2), COLS(LAST(c2), ts AS t2), …`，带 `tenant_id`、时间范围与 `LIMIT 1`。`COLS` 给出每列自己的采样时间；`LAST(ts)` 是整张子表的最新时间，不能用作各列的时间。实测（3.4.3.9）10～20 列约 4～5 ms，100 列约 13 ms，500 列约 280 ms，因此每条语句 ≤ 100 列，列多的产品分多条。
- 时间范围从该库按 KEEP 计算的最早时刻到当前时间 + 6 分钟：采样时间可以比接收时间超前至多 5 分钟（协议 §4.6），另留 1 分钟时钟偏差。以当前时间为上界会漏掉这些取值，回填写入标记后也不会再补查。
- struct 的采样时间取各字段列中最大的一个，取值只含时间等于它的字段；时间更早的字段在最后一次上报中没有出现。这样与 Valkey 保存的整个 struct 一致。
- `prop_ext` 对每个属性取 (ts, mid) 倒序的第一行。

**Valkey 熔断**：`data-writer-latest` 有自己的熔断，10 s 内累计 10 次「不可写」后打开并暂停拉取，此后失败的消息返回 `mq.Hold`。没有它，Valkey 停止或写满几分钟就会使大量正常消息用完投递次数后进入 DLQ，挤占其他服务死信的保留空间。恢复后积压按采样时间合并，与顺序无关。

- **不可写**包括连接错误、超时，以及影响整个分片写入的应答：`OOM`、`READONLY`、`LOADING`、`MISCONF`、`MASTERDOWN`、`CLUSTERDOWN`、`NOREPLICAS` 与认证、授权失败。其他应答（如 `WRONGTYPE`）只影响单个键，按单条消息 NAK。
- 按累计而不是连续次数判定：Cluster 中一个分片不可写时，其他分片的成功会不断打断连续计数。
- **探测**：熔断记录最近一次失败的租户与设备，每 2 s 在该设备所在 slot 写入一个 10 s 过期的探测键（第 8.3 节），连续 2 次成功后恢复。不用 `PING`：实测（8.1.11）写满或降为只读副本后，`PING` 仍返回 `PONG`，写入返回 `OOM` 或 `READONLY`。

**读取（data-api）**：data-api 对 Valkey 只读，不写回。

| 情形 | 返回 |
|---|---|
| 键带标记 | 直接返回 Valkey 的值 |
| 键不存在或没有标记 | 以 TDengine 补齐，逐属性取采样时间较新者 |
| 需要补齐，而 TDengine 查询失败、超时、查询熔断打开或租户名额用尽 | 返回 Valkey 中已有的值（可能为空），`incomplete = true` |
| Valkey 不可用 | 全部从 TDengine 读取，计入 `result="fallback"`；TDengine 也不可用时返回 `UNAVAILABLE`，名额用尽时返回 `RATE_LIMITED` |

批量查询逐台设备标注 `incomplete`，不因一台设备降级而整体失败。最新值接口不分页，响应超过 `query.max_response_bytes` 时返回 `DATA_RESPONSE_SIZE_EXCEEDED`，由调用方减少设备或属性，不返回截断的结果。TDengine 停机后的补写期间 Valkey 又丢失数据时，补齐结果不含尚在积压中的上报，补写完成后恢复正常。

### 6.5 schema 管理器与 DDL

**职责**：选主键 `schema.data` 的 leader 执行全部 DDL（ADR-0005 约定 5、TD-26、TD-27）。leader 当选后按顺序执行：

1. 在四个设备库中幂等创建 `prop_ext`、`event`、`status_log`、`cmd_log`、`device_log`、`job_log`、`ota_log`，在 `iot_trace` 中创建 `msg_log`、`conn_log`，并补齐缺少的列；
2. 启动 `data-dom-tsl` 消费者；
3. 启动 `schema_request` 的处理循环；
4. 启动结构核对。

失去 leader 身份时四者一起停止。

**结构登记**：PG 表 `super_table` 按超级表保存平台要求建立的全部列与类型。每次执行 `EnsureSuperTable` 之前，先把目标列并入登记（加入新列，`VARCHAR` 取较宽者）并提交；有 DDL 可执行时，与开始审计在同一事务中。登记因此始终包含平台已执行和正在执行的全部 DDL，是结构核对的依据；它不依赖 product，产品删除之后仍然有效。

**物模型发布**：`data-dom-tsl` 收到 `dom.product.tsl.published` 后，在该租户当前及未过期的各档位库中用 `EnsureSuperTable` 创建或补齐 `prop_{pid}`：加列、加宽 `VARCHAR`，不改类型、不删列。`columns` 为空的产品不建表。租户档位未知时返回错误重试。

**写入补偿**（TD-28）：写入返回 `ErrSchemaMismatch`，或已通过声明宽度检查的取值返回 `ErrValueTooLong` 时，说明表结构落后于存储 schema，由 writer 请求 leader 补齐。`schema_request` 每个超级表一行，含义是「补到产品最新存储 schema」，固定超级表（`product_id` 为空）补到内置定义。

```mermaid
sequenceDiagram
  autonumber
  participant W as writer（任一副本）
  participant PG as PostgreSQL
  participant L as schema leader
  participant P as product
  participant TD as TDengine
  W->>W: 表结构落后，按超级表 singleflight
  W->>PG: UPSERT schema_request，request_seq 加 1 得到 n
  L->>PG: 每 200 ms 领取到期的 pending
  L->>P: ResolveStorageSchema（强制回源）
  L->>PG: 提交结构登记与 DDL 开始审计
  L->>TD: EnsureSuperTable：建表、加列、加宽
  L->>PG: 同一事务写结果审计，handled_seq 取领取时的 request_seq，置 done 或 failed
  W->>PG: 每 100 ms 查询，等待 handled_seq ≥ n 且不为 pending，最多 5 s
  alt done
    W->>P: 刷新本地 schema 缓存
    W->>TD: 重试写入一次
  else failed
    W->>W: 按下表处理
  else 超时
    W->>W: NAK 退避
  end
```

leader 对请求的处理结果：

| 结果 | 情形 | writer 对消息的处理 |
|---|---|---|
| `done` | 结构已补齐，或本来就满足 | 重试一次；仍失败 NAK（taosAdapter 的表结构缓存可能尚未刷新） |
| `failed`，`PRODUCT_NOT_FOUND` | 产品已删除或没有已发布的物模型 | 永久错误，进 DLQ |
| `failed`，`DATABASE_MISSING` | 库不存在（由 `iotctl` 建，属部署问题） | NAK，达到 MaxDeliver 后进 DLQ，修复后重放 |
| `failed`，`SCHEMA_CONFLICT` | 标签、主键或列类型与期望不一致，或表中有平台不支持的类型，只能人工处理 | 同上 |
| `failed`，`ROW_BUDGET_EXCEEDED` | 超过行长或列数预算 | 同上 |
| 保持 `pending` | TDengine、product 或 PG 暂时不可用、DDL 超时 | leader 从 1 s 起翻倍退避（上限 30 s）后重试，writer 等待超时后 NAK |

- `request_seq` 与 `handled_seq` 使等待者只读到自己请求之后的结果；处理期间到来的新请求保持 `pending`，不会被旧结果覆盖，先到的等待者一并等到新一轮结束。各列的更新规则见第 8.2 节。
- `failed` 之后再次请求会重新处理；同一副本对同一超级表 30 s 内沿用失败结果，不重复请求。
- **补偿通道熔断**：读写 `schema_request` 连续 3 次失败（PG 不可用）时打开，`data-writer-tdengine` 暂停拉取，失败的消息返回 `mq.Hold`；每 5 s 读取一次该表探测，连续 2 次成功后恢复。它只在需要补偿时才会打开。

**审计**（TD-31）：每组 DDL 在执行前提交 `schema_change_started`，执行后提交 `schema_change_finished`，含触发来源、库、超级表、变更列及其 `first_version` 与结果。先提交审计保证「执行过但没有记录」不会发生。没有 DDL 可执行时不写审计。

**`data-dom-tsl` 的 MaxDeliver 取 12**：TDengine 不可用由熔断暂停，不计投递次数；剩余的失败来自 PG 切换与单次 DDL 超时。按 MQ-49 的退避，12 次投递覆盖约 15 分钟，长于 PG 故障切换，也允许一次发布几百列时分多次投递完成（`EnsureSuperTable` 每次只补剩余的列）。结构冲突等只能人工处理的错误直接进 DLQ。它进入 DLQ 时触发 `IotDataTslDeadLetter`；写入补偿会在首次写入新列或更长的取值时补上结构，因此不丢数据。

**结构核对**（ADR-0046 约定 5）：专用 taosAdapter 不能阻止 schemaless 写入改变表结构，这类写入也不进入它的日志（第 14 节），因此 leader 在当选后与此后每小时把实际结构与登记比较一次：

1. 对 TD-06 列出的每个库，从 `information_schema.ins_stables` 读出全部超级表，再逐个 `DESCRIBE`，串行执行且每秒不超过 50 条；
2. 读完一个库的实际结构之后，才读取该库的登记。登记先于 DDL 提交且只增不减，因此正在执行的 DDL 与 leader 切换都不会造成误报；
3. 比较得出四类差异：没有登记的超级表（`stable`）、没有登记或类型不符的列（`column`）、固定三个标签之外或更宽的标签（`tag`）、比登记更宽的字符串列（`width`）。

差异只告警，不自动删除：每类的数量写入指标并触发 `IotDataSchemaDrift`，逐项记错误日志。处置按 runbook 进行：先按 data-api 被攻破调查，再由运维删除多余的表、列与标签；加宽的列不能缩回，确认后把登记中的宽度改为实际宽度。某个库读取失败时保留它上一次的结果，下一周期再核对；连续 3 小时没有完成全部库时触发 `IotDataSchemaCheckStale`。

### 6.6 原始数据与流水查询

```mermaid
sequenceDiagram
  autonumber
  participant C as apigw
  participant A as data-api
  participant DV as device
  participant PR as product 缓存
  participant TD as TDengine（专用 adapter）
  C->>A: ListPropertyRecords
  A->>A: 权限码、时间范围、页令牌校验
  A->>DV: ResolveDeviceTargets（设备, 数据范围快照）
  DV-->>A: 可见则返回产品 ID
  A->>PR: 属性标识符 → 列
  A->>A: 占用租户名额
  par 普通属性
    A->>TD: 子表按 ts 倒序或正序，任一所选列非空
  and 扩展属性
    A->>TD: px_ 子表按 (ts, mid) 分批读取
  end
  A->>A: 按 ts 归并，按 2 MiB 截断
  A-->>C: 一页与下一页令牌
```

- **可见性**：设备不存在、属于其他租户或不在数据范围内，统一返回 `DATA_DEVICE_NOT_FOUND`。
- **可见性解析的并发**：device 的每个副本只允许同一租户 2 个设备集合解析同时执行，超出立即返回 `RATE_LIMITED`（[device 设计](device.md) D16），而控制台打开一台设备的详情就会并行发出多个查询。因此 data-api 的每个副本对同一租户同时至多有 1 个 `ResolveDeviceTargets` 在途：
  - 后到的请求在自己的截止时间内排队。前一次调用返回后，`TargetScope` 完全相同的排队请求合并为一次调用，设备 ID 去重，合计不超过 1000 台，结果按各请求的设备集合拆分；`TargetScope` 不同的按到达顺序依次调用。合并后的调用使用自己的期限，不随其中某个请求取消。
  - 只合并尚未发出的请求，不复用已经返回的结果：每个请求得到的都是它到达之后才解析的结果，因此不是缓存（D7）。
  - 名额被其他调用方或 data-api 的其他副本占用时仍会收到 `RATE_LIMITED`，这时随机等待 50～150 ms 重试一次；剩余时间不足或再次失败时原样返回。`UNAVAILABLE` 原样返回。两种情况都不降级放行。
- **数据范围快照**：`TargetScope` 直接由主体构造，所有查询共用一个构造函数：

  | 字段 | 取值 |
  |---|---|
  | `data_scope` | 令牌的 `ds`；平台管理员（含代租户访问）为 `DATA_SCOPE_ALL`。`ds` 未指定时不调用 device，按不可见处理 |
  | `department_ids` | 令牌的 `orgs` 原值（至多 50 个）。「本部门及下级」由 device 展开，data-api 不调用 iam 的 `ExpandDepartments` |
  | `creator` | 只在「仅本人」时填写 `authz.CreatedBy(p)` |

- **租户名额**（TD-47，适用于全部 TDengine 查询）：每副本每租户 8 个，不超过查询连接池的 1/4。读取一台设备的语句占 1 个；聚合语句按设备数折算，每 13 台设备占 1 个，100 台设备占 8 个（折算值不超过租户名额上限 8）。一次请求先占一条语句所需的名额，空余不足时返回 `RATE_LIMITED`；单条语句名额超过单次请求并行上限（4）时顺次执行，且交互式重聚合（单条名额 > 4）另受副本级上限 `max(1, 租户名额 / 4)`（默认 2）约束，避免多租户大范围聚合抢占轻量单设备查询；有多条语句且单条名额未超过并行上限时再尝试占用更多，合计不超过 4 个，占不到就以已有的名额依次执行，不等待。聚合请求在调用设备可见性与模型检查前先快速核对名额，已满额的请求直接返回 `RATE_LIMITED`，不空耗下游 device RPC 与 PG。大范围聚合执行期间约占满 TDengine 的 1 个核，折算使一个租户在每个副本同时最多执行 1 条 100 台设备的聚合。名额在语句真正结束后才释放（D8），因此一个租户的慢查询即使已向调用方返回超时，占用的连接也不超过 8 个。
- **普通属性**：`prop_{pid}` 每个采样时刻一行，未上报的属性为 NULL。查询附加 `(列1 IS NOT NULL OR 列2 IS NOT NULL …)`，列为本次请求涉及的全部列（struct 取其全部字段列），取 `page_size + 1` 行；不加这一条件，其他属性单独上报的行会占满整页。实测（3.4.3.9）从 30 天、每秒一行的子表中取出每天一次的属性约 43 ms。
- **扩展属性**：`prop_ext` 每个（时刻, 属性）一行，设备重发时还有多个 mid。按 (ts, mid) 键集分批读取，每批 ≤ 256 行，直到得到 `page_size` 个完整时刻或数据读完；同一 (ts, 属性) 取 mid 最大的一行。读到下一个时刻的行或数据读完，前一个时刻才算完整。
- **归并**：按 ts 合并两侧，只输出两侧都已完整读过的时刻，至多 `page_size` 个，合计到 2 MiB 时提前结束本页。任一侧累计读到 2 MiB 时也停止读取，但第一个时刻总要读完整，因此只要还有数据，每页至少返回一个时刻，翻页总能前进。
- **页令牌**：由 `pkg/pagination` 签名，绑定查询条件；内容为最后一条的 ts（流水类为 ts 与 mid）。条件不同的令牌返回 `INVALID_ARGUMENT`。
- **换档**：时间段只决定写入哪个库，不用来剔除要查询的库。行时间是采样时间，迟到数据与沿用旧路由的副本写入的数据（第 5.3 节），可能落在采样时刻所在时间段以外的库里。因此查询该租户全部未过期时间段的库，每个库都查完整的时间范围，归并时同一时刻的同一属性（流水类为同一主键）取较新的库。没有换过档的租户只查一个库。
- **流水类**（事件、上下线、报文、连接）直接查子表，按 (ts, mid) 键集分页，`page_size` 上限 200，结果合计到 2 MiB 时提前结束本页。
- **表结构尚未就绪**（适用于全部属性查询，含聚合与最新值补齐）：

  | 情形 | 处理 |
  |---|---|
  | 子表或超级表不存在：设备从未上报，或换档后该产品还没有写入新库 | 该库按没有数据处理，其他库的结果照常合并 |
  | 列不存在：物模型刚发布，或 DDL 因故障延后 | 从 `information_schema.ins_columns` 读出该库的实际列，去掉缺失的列后重查一次；全部列都缺失的属性按没有数据处理 |
  | 库不存在：部署错误 | 返回 `UNAVAILABLE` 并记错误日志，不按没有数据处理 |

  读取实际列不能用 `DESCRIBE`：专用 taosAdapter 只放行 `SELECT`（第 14 节）。实测 `SYSINFO 0` 账号可以查询 `ins_columns`，5 万张子表时约 4 ms。

### 6.7 窗口聚合

- 请求的设备必须属于 `parent` 产品并全部可见，否则整体返回 `DATA_DEVICE_NOT_FOUND`，不返回部分结果。
- 每个属性路径一条语句：多设备或导出聚合查超级表 `SELECT tbname, _wstart, <聚合…> FROM prop_{pid} WHERE tenant_id = ? AND device_id IN (…) AND ts >= ? AND ts < ? AND c IS NOT NULL PARTITION BY tbname INTERVAL(w, offset) FILL(NONE)`，加 `SLIMIT` 与 `LIMIT`（TD-44），设备 ID 由子表名去掉 `p_` 前缀得到并核对属于请求的设备集合；单设备非导出聚合直接扫描设备子表 `p_{dev}`（附带 `tenant_id` 与 `product_id` 过滤和 `LIMIT`，TD-40、TD-42），避开超级表标签过滤与 `Data Exchange`。请求的全部函数放在同一条语句中，只取回有数据的窗口。
- **非空条件**：各属性分开上报时，某属性在其他属性的行中为 NULL。实测（3.4.3.9）不加 `c IS NOT NULL` 时，`TWA` 把没有数据的窗口算成 0，`FILL(NONE)` 返回空窗口。不同属性的条件不同，因此不能合并为一条语句。
- 一次请求至多 10 条语句（每多查一个库增加同样条数），按第 6.6 节的规则占用租户名额，共用 4 s 截止时间。实测单条语句按 1 小时聚合 30 天、每秒一行的数据约 22 ms。
- **上限**：每条序列 ≤ 10000 个窗口，序列数 × 窗口数 ≤ 50000，超出返回 `DATA_QUERY_POINTS_EXCEEDED`，在访问 TDengine 之前判定。取值很长（如 text 的 `FIRST`、`LAST`）使响应超过 `query.max_response_bytes` 时返回 `DATA_RESPONSE_SIZE_EXCEEDED`，不返回截断的结果。
- **时区**：窗口偏移 = (−UTC 偏移) mod 窗口宽度。有夏令时的时区在整个范围内使用 `start_time` 时刻的偏移，跨越切换点之后窗口边界与当地时间相差 1 小时，proto 注释中写明这一误差。
- **函数与类型**：下表中「数值」指 int、long、float、double，含 struct 的数值字段；写入 `prop_ext` 的属性不支持聚合。结果使用 `PropertyValue` 的哪个字段只由函数与属性类型决定，填充出的取值使用同一字段。

  | 函数 | 支持的属性类型 | 结果字段 |
  |---|---|---|
  | COUNT | 全部 | `int_value` |
  | FIRST、LAST | 全部 | 与属性取值相同：int、long、enum、date 为 `int_value`，float、double 为 `double_value`，bool 为 `bool_value`，text 为 `string_value` |
  | MIN、MAX | 数值、date | 同上 |
  | AVG、SUM、TWA、SPREAD、DIFF | 数值 | `double_value`，整数属性也是 |

- **整数的精度**：SUM 按双精度累加（`SUM(CAST(c AS DOUBLE))`），合计超过 2^53 时不再精确；直接对 `BIGINT` 求和溢出时不报错而返回错误的值（实测，3.4.3.9）。SPREAD 由 MAX − MIN、DIFF（窗口末值减首值）由 LAST − FIRST 计算，整数先精确相减再转换为双精度。
- **多库合并**：换过档的租户逐窗口合并各库的结果（第 6.6 节），没有换过档时直接使用唯一一个库的结果。

  | 函数 | 合并方式 |
  |---|---|
  | COUNT、SUM、MIN、MAX | 按定义合并 |
  | FIRST、LAST | 语句另取 `FIRST(ts)`、`LAST(ts)`，按采样时间取最早、最晚的一个 |
  | AVG、SPREAD、DIFF | 由合并后的 SUM 与 COUNT、MAX 与 MIN、LAST 与 FIRST 计算 |
  | TWA | 按各库在该窗口内首末采样时刻的跨度加权，跨度都为 0 时取平均 |

  误差有两项，都只出现在两个库都有数据的窗口及其相邻窗口：TWA 是近似值，因为 TDengine 用相邻窗口的点推算窗口边界的取值，而各库看不到对方的点；同一采样时刻在两个库都有取值时，COUNT 与 SUM 重复计入。
- **填充**：在合并后的完整窗口序列上由 data-api 计算，单库与多库使用同一实现。窗口起点为 `⌊(ts − offset) ÷ w⌋ × w + offset`，实测与 `_wstart` 一致。

  | `FillMode` | 空窗口的取值 |
  |---|---|
  | `NONE` | 不返回 |
  | `NULL` | 无值 |
  | `PREVIOUS`、`NEXT` | 前面、后面最近一个有数据的窗口的取值 |
  | `LINEAR` | 前后两个有数据的窗口按起始时间线性插值，结果字段为 `int_value` 时四舍五入；只支持数值类型 |

  COUNT 始终为实际个数，空窗口为 0，不参与填充；首尾没有可参照的窗口时无值；整个范围都没有数据的设备返回空序列。不使用 TDengine 的填充：实测（3.4.3.9）`FILL(PREV)`、`FILL(NEXT)` 把相邻窗口的 COUNT 与 SUM 一并复制到空窗口，`FILL(LINEAR)` 对 COUNT 也插值，都无法与真实数据区分；查多个库时，某个库的空窗口又取不到另一个库中相邻窗口的取值。

### 6.8 按 mid 查全链路

mid 是 UUIDv7，前 48 位是产生时刻（ADR-0010 允许在排查场景中使用它）。mid 自身不含设备，因此先按时间窗口在租户范围内定位，再校验设备。

```mermaid
flowchart TB
  A["messageTraces/{mid}"] --> B["窗口 = mid 时刻 ± 1 s"]
  B --> C["并行查 msg_log、conn_log、event、<br/>status_log、cmd_log（租户 + 时间 + mid）"]
  C -->|"未命中"| D["窗口扩大到 mid 时刻之前 120 s、<br/>之后 60 s 再查一次"]
  C -->|"命中"| E["得到设备"]
  D -->|"命中"| E
  D -->|"未命中"| F["按派生 mid 反查：mid 时间前缀相同的<br/>msg_log 行逐个验算 idgen.Derive"]
  F -->|"命中"| E
  F -->|"未命中"| X["MESSAGE_TRACE_NOT_FOUND"]
  E --> G["ResolveDeviceTargets"]
  G -->|"不可见"| I{"命中的报文与请求同 mid？"}
  I -->|"否"| X
  I -->|"是"| J["用第二轮窗口查同 mid 的事件键<br/>单独核对事件所属设备"]
  J -->|"未命中或不可见"| X
  J -->|"可见"| H
  G -->|"可见"| H["补齐关联记录并返回"]
```

- **第二轮窗口**：connector 把拒绝发布、拒绝订阅的记录按 60 s 合并，窗口结束时才写出，mid 也可能在这时生成，而 `conn_log.ts` 是窗口内首次发生的时间（connector 设计 §6.8），比 mid 时刻早 60 s 以上，因此下界取 120 s。
- **关联规则**：定位阶段只读键与派生数量，读正文前核对每台设备的可见性。`event`、`status_log`、`cmd_log` 在首轮与关联查询中都查该租户全部未过期时间段的库（第 6.6 节）。

| 关联 | 条件 | 时间范围 |
|---|---|---|
| 打包报文 → 事件 | 每批最多 256 个派生 mid，在租户内只查键，批量核实可见设备后限定设备与 mid 读取正文 | `receive_time` 前 120 秒至后 5 分钟，含两端 |
| 其他上行报文 → 事件 | 仅查发布设备，mid 属于按 `event_count` 计算的派生 mid 集合 | 从租户的最早可查时刻到 `receive_time` + 5 分钟，历史补传不跨子表扫描 |
| 事件 → 上行报文 | 先查本设备，未命中时在租户内查相同毫秒前缀，验算派生 mid 并核对网关可见性 | 事件的 `receive_time`。没有可见报文时只返回该事件 |
| 应答报文 → 指令 | `method` 相同；报文 `id` 为 UUID 时，它就是指令 mid | 按 mid 时刻 ± 1 s |
| 应答报文 → 指令（数字 ID 兼容） | `method` 与 `device_message_id` 都相同，取创建时间最晚的一条 | 应答时刻之前 7 天（指令最长有效期）内 |
| 指令 → 应答报文 | `method` 与 `device_message_id` 都相同，按时间取最早 10 条；只含有报文记录的应答，处理成功的应答默认没有 | 从创建时间到创建时间 + 7 天 10 分钟，不超过当前时间 |
| 连接事件 ↔ 上下线记录 | mid 相同 | 已在首轮窗口内查到 |

- **应答的判定**：应答报文的 `method` 取它对应的下行请求（协议 §14.5，透传取解码结果），设备主动上行的 `method`（如 `thing.property.post`）不会与下行请求相同，也就不关联指令。只比较 `id` 不够：主动上行的 `id` 由设备自选，用秒级时间戳时容易与指令的数字 ID 相同。
- 属性行不带 mid（`prop_{pid}` 主键只有 ts），因此结果中列出报文与它的处理结果，不列出写入的属性值；控制台用报文时间跳转到原始数据查询。模拟报文的事件不入库，只有报文记录。
- 第一条派生事件与报文同 mid。网关不可见时仍按该事件所属设备核对可见性。以单独派生的 mid 反查时，打包窗口内的目标事件不可见就返回 `MESSAGE_TRACE_NOT_FOUND`，不返回网关与其他子设备的事件。历史子设备事件超出定位窗口时，若可验算出可见网关的报文，只返回该报文，否则返回 `MESSAGE_TRACE_NOT_FOUND`。`cmd_log` 取 `revision` 最大的一行。离线排队的指令以创建时间为 ts，与 mid 时刻一致，仍在首轮窗口内。
- **可查范围**：`msg_log` 默认只有异常与模拟报文，产品开启 `runtime.debug_enabled` 期间处理的报文才全部有记录，开启之前的成功报文无法补查（数据面契约 D13、ADR-0054）。`iot_trace` 只保留 15 天，TDengine 停机期间 TRACE 写满时还会缺少较早的记录（第 3.2 节）。没有报文记录时，上下线记录仍可按 mid 查到，其他 mid 的结果如下：

  | 查询的 mid | 没有报文记录时的返回 |
  |---|---|
  | 事件 mid | 该事件本身，`message_logs` 为空。设备时间须落在第二轮窗口内，否则（如补报的历史事件）返回 `MESSAGE_TRACE_NOT_FOUND`，改用 `ListEventLogs` 按时间查询 |
  | 指令 mid | 指令流水，`message_logs` 为空；应答码与输出见 `command_log` |
  | 成功的属性上报、自定义 Topic 上行与指令应答的 mid | 没有可关联的记录，返回 `MESSAGE_TRACE_NOT_FOUND` |

  不按 `receive_time` 在租户范围内扫描，因为它不是主键列。
- **排查判断**：属性或事件已经落库，说明报文处理成功；有报文记录，说明结果异常、是模拟报文或产品开启了调试；两者都没有时有三种可能：报文没有进入 processor；报文不含数据点（processor 设计 §6.6），按成功处理但没有可落库的内容；追踪因 TRACE 是辅助数据而丢失。处理成功的自定义 Topic 上行在 P2 不落库，确认是否收到需要开启产品调试。
- 各语句按第 6.6 节的规则占用租户名额，共用 4 s 截止时间。
- 指令流水经 `cmd` 事件异步写入，展示的状态可能落后于 command；响应的 `command_log.update_time` 是该状态的变化时间，供界面标注。

### 6.9 死信查看、重放与丢弃

```mermaid
sequenceDiagram
  autonumber
  participant U as 平台运维（apigw）
  participant A as data-api
  participant PG as PostgreSQL
  participant W as outbox relay（data-writer）
  participant N as NATS
  U->>A: ReplayDlqMessage（流序号）
  A->>N: STREAM.MSG.GET.DLQ
  A->>A: 重放登记表与头部校验（第 5.6 节）
  A->>PG: 提交 replay_requested 审计（同事务写 outbox）
  PG-->>W: 发布审计
  A->>N: 发布到原 subject，Nats-Msg-Id = mid-rN，Iot-Replay = N
  alt PubAck（含 duplicate）
    A->>N: STREAM.MSG.DELETE.DLQ
    A-->>U: 成功
  else 发布失败或 PubAck 超时
    A->>PG: 提交 replay_failed 审计
    A-->>U: UNAVAILABLE，死信保留
  end
```

- **访问控制**：只允许平台租户的用户主体，拒绝平台管理员代租户操作的主体、应用主体与普通租户用户。死信可能含任意租户的数据，因此按平台运维数据管理。
- **N**：原消息 `Iot-Replay` 头的值加 1，没有该头时为 1；`ce-id` 与消息体不变，消费者的幂等手段照常生效（MQ-60）。同一条死信在流的去重窗口内被重放两次得到相同的 `Nats-Msg-Id`，第二次为 duplicate，视为成功。
- **审计先于动作**：PG 不可用时拒绝重放。动作之前写「已请求」审计，失败时追加结果为失败的审计，PubAck 超时的 `error_reason` 为 `TIMEOUT`，表示可能已发布。只有「已请求」而没有失败记录，说明已成功，或 data-api 在发布前后退出、结果未知；后一种情况死信仍在 DLQ 中，可以再次重放。归属租户与操作者见第 10 节。
- **PubAck 之后总是删除死信**：重放再次失败时会产生新的死信，`Iot-Dlq-*` 头更新、`Iot-Replay` 递增；保留旧条目只会造成重复处置。删除失败时返回成功并计数，残留条目重放时由消费者幂等吸收。
- **查看正文**：`GetDlqMessage` 按 `ce-type` 解码 protobuf，按 `sensitive` 标注脱敏后以 JSON 返回；无法解码时返回 ≤ 64 KiB 的原始字节。查看正文写审计，因为它跨租户读取业务数据。列表不返回正文。
- **丢弃**：必须填写原因；先写审计再删除。
- **遥测日志的死信**：一帧可能有多条死信，编号另含帧内下标 `Iot-Dlq-Index`，再次失败时追加 `-r<n>`。重放目标按来源区分，都要先核对来源代、日志的创建时间和原位置：

| 来源 | 重放目标 | 结果 |
|---|---|---|
| 三个读者用尽重试的记录 | 写回 `TELEMETRY_RETRY`，只交给原读者。写回 EVENTS 会让其他读者重复处理 | 时序记录写成功后，原缺口改为等待检查点核实，核实后进入重算，不直接结案 |
| `processor-telemetry` 隔离的信封 | 发布到 `iot.up.{p}`，来源头写分区 `P+p` 与原始帧序号 | 按现有链路处理，mid 不变，规则资格固定为不合格。原时段的缺口保留 |

**列表**：`ListDlqMessages` 按流序号升序，用 `next_by_subj` 从页令牌的序号向后取，每页 ≤ 50 条；带 `consumer` 过滤时 subject 为 `dlq.{service}.{durable}`，不带时为 `dlq.>`，列出全部死信。页令牌绑定过滤条件。`ListDlqConsumers` 用 `STREAM.INFO` 的 `subjects_filter` 一次得到各消费者的死信数，并标明是否可重放。

### 6.10 批量重放任务

按 `pkg/lro` 分步执行（ADR-0036），每步 ≤ 100 条。任务行的两个 JSON 字段：

| 字段 | 内容 |
|---|---|
| `params.consumer`、`message_start_time` | 来源消费者、可选的起始时间 |
| `params.last_sequence`、`total_count` | 创建时该 subject 的末尾序号与条数；只处理序号不大于它的死信，重放失败产生的新死信不会被同一任务再次处理 |
| `params.creator` | 创建者的主体快照，作为批次审计的操作者 |
| `checkpoint.cursor` | 已读取到的最大序号 |
| `checkpoint.planned` | 已审计、待发布的一批：序号与本次重放次数 n |
| `checkpoint.published` | 已发布并计数、待删除的一批序号 |

```mermaid
sequenceDiagram
  autonumber
  participant R as data-task-dlq-replay
  participant PG as data_task
  participant N as NATS
  Note over R,N: Prepare（事务外，可安全重做）
  R->>N: 删除 published 中的死信
  R->>N: 发布 planned 中的一批并等待 PubAck
  R->>N: 从 cursor 之后读取下一批，判定能否重放
  Note over R,PG: Apply（同一事务）
  R->>PG: 累计本批结果，写下一批的审计
  R->>PG: Advance：published 为本批，planned 为下一批，写下一步消息
```

- 首步的 `planned` 与 `published` 都为空，只读取并审计第一批。每一批在发布之前，审计已在上一步的事务中提交，与单条重放一样先审计后动作。
- 没有下一批时照常 Advance（`planned` 为空）；再下一步删除 `published` 后以 `Succeed` 结束。
- **执行者退出**：在发布之后、提交之前退出时，步骤重投会重新发布同一批，`Nats-Msg-Id` 相同，由流去重或消费者幂等吸收，计数不受影响。死信在计数提交之后才删除。
- **取消**：取消请求提交后不再执行 `Apply`，进入收尾步骤（Finalizer），它只删除 `published`。`planned` 中的一批可能已在 `Prepare` 中发布，也可能没有，条数计入 `unconfirmed_count`（≤ 100），死信原样保留；再次重放时由相同的 `Nats-Msg-Id` 或消费者幂等吸收。
- **失败**：目标流写满或 NATS 不可用时按 MQ-49 退避，5 次投递后任务失败，至多残留 `published` 与 `planned` 两批死信，处理方式与取消相同。终态任务的 `unconfirmed_count` 都取 `checkpoint.planned` 的条数。
- 执行时已不存在的死信（被单条重放、丢弃或过期）计入 `skipped`；不可重放的计入 `rejected`，结果中保留前 20 条的资源名，死信原样保留。
- **节奏**：每步通常不到 1 s，等待 outbox 轮询时最长约 2 s，即 50～200 条/s，低于各消费者的处理能力，不挤占实时流量。
- **配额**：同时进行的任务 ≤ 3 个，由 `data_tenant_usage.active_task_count` 计数。创建任务的事务内先以 `INSERT … ON CONFLICT (tenant_id) DO NOTHING` 确保该行存在，再执行条件更新（PG-46），此时没有更新到行即为超额，返回 `QUOTA_EXCEEDED`；`OnTerminal` 钩子在终态事务内扣减。
- 同一消费者允许有多个任务：两个任务处理同一条死信时，后处理的一方读不到该死信而计为跳过，或以相同的 `Nats-Msg-Id` 发布而被去重。
- **可见性**：任务归平台租户。数据范围为全部数据的调用者可以访问全部任务，其他调用者只能访问自己创建的任务，其余按不存在处理（ADR-0036 约定 8）。状态变化经 `rt.{平台租户}.task` 推送。

### 6.11 租户档位路由

- `data-dom-tenant` 消费租户创建与更新：创建事件带初始档位，直接写入第一段；更新事件不带档位，只触发对账。
- 对账经 `ListTenantStates` 在事务外逐页取全量，再对有变化的租户逐个开短事务：锁住该行，`aggregate_version` 更大时才更新，档位变化时追加一段并写换档审计（第 5.3 节）；没有记录的租户以 `ON CONFLICT DO NOTHING` 插入第一段。已过 KEEP 的旧段一并移除。
- 触发对账的时机：更新事件（10 s 防抖）、每 10 分钟、启动时、写入遇到未知租户时（最小间隔 5 s，singleflight）。对账后仍未知的租户，消息 NAK。
- 多个副本可以同时对账：行锁与版本条件保证一次变化只追加一段、只写一条审计。事件处理与对账使用同一条件更新，属 MQ-32「按状态 / 版本条件更新」类，不需要 inbox。
- 租户停用不影响写入与查询：停用由 apigw 与 connector 拦截，已进入 EVENTS 的数据照常写入。
- 专属库（TD-10）在 P2 不实现；`periods` 的每一段直接保存库名，后续增加专属库不改表结构。

## 7. 状态机

### 7.1 TDengine 熔断

```mermaid
stateDiagram-v2
  [*] --> Closed: 启动时探测成功
  [*] --> Open: 启动时探测失败
  Closed --> Open: 写入或查询连续 3 次不可用或超时
  Open --> Open: 探测失败，间隔翻倍至 30 s
  Open --> Recovering: 连续 2 次探测成功，恢复拉取
  Recovering --> Closed: 连续 3 批写入成功，间隔复位
  Recovering --> Open: 任一次不可用或超时，间隔翻倍
```

Valkey（第 6.4 节）、product（第 5.4 节）与补偿通道（第 6.5 节）的熔断只有关闭与打开两个状态：探测连续成功后直接关闭。

### 7.2 schema 请求

```mermaid
stateDiagram-v2
  [*] --> pending: 写入补偿 UPSERT
  pending --> done: DDL 成功或结构已满足
  pending --> failed: 产品不存在、库不存在、结构冲突、超过行长预算
  pending --> pending: 依赖暂时不可用，退避后重试
  done --> pending: 再次请求
  failed --> pending: 再次请求
```

`handled_seq` 小于 `request_seq` 即为 `pending`，从本轮开始超过 1 分钟触发 `IotDataSchemaRequestStuck`。

### 7.3 批量重放任务

状态机由 `pkg/lro` 提供（ADR-0036）：`queued → running → succeeded / failed / canceled`。排队中的任务取消时直接进入 `canceled`；运行中的任务请求取消后不再执行 `Apply`，经收尾步骤（第 6.10 节）进入 `canceled`；成功与失败不经收尾。

## 8. 数据模型

### 8.1 TDengine 超级表

标签固定为 `tenant_id`、`product_id`、`device_id`（`VARCHAR(32)`，紧凑形式），下表不重复列出。枚举值存小写文本。库参数由 `iotctl` 管理（TD-09）。

**`prop_{pid32}`**（设备库，子表 `p_`，主键 `ts`）：`ts` 为采样时间，其余列由 `StorageSchema.columns` 决定。

**`prop_ext`**（设备库，子表 `px_`，主键 `(ts, mid)`）

| 列 | 类型 | 说明 |
|---|---|---|
| `ts` | `TIMESTAMP` | 采样时间 |
| `mid` | `VARCHAR(32)` 主键 | 派生 ID，见下文 |
| `prop_id` | `VARCHAR(64)` | 属性标识符（模块属性含前缀） |
| `value` | `VARCHAR(16384)` | 原文（text）或规范 JSON |

派生规则：保留事件 mid 的 48 位时间前缀与 UUIDv7 的版本、变体位，其余 74 位取 `SHA-256("iot-prop-ext" ‖ 事件 mid 的 16 字节 ‖ prop_id)` 的前 74 位。结果仍是合法的 UUIDv7，按时间有序。规则在 `services/data/internal/biz` 实现，附固定输入输出的测试向量。

**`event`**（设备库，子表 `ev_`，主键 `(ts, mid)`）

| 列 | 类型 | 说明 |
|---|---|---|
| `ts` / `mid` | `TIMESTAMP` / `VARCHAR(32)` 主键 | 事件时间 / 事件 mid |
| `event_id` | `VARCHAR(64)` | 事件标识符 |
| `event_type` | `VARCHAR(8)` | `info`、`alert`、`error` |
| `params` | `VARCHAR(16000)` | 输出参数 JSON |
| `receive_time` | `TIMESTAMP` | 平台接收时间 |
| `backfill` | `BOOL` | 是否补报 |
| `time_corrected` | `BOOL` | 设备时间是否被平台修正 |

**`status_log`**（设备库，子表 `st_`，主键 `(ts, mid)`）

| 列 | 类型 | 说明 |
|---|---|---|
| `ts` / `mid` | 同上 | 连接或断开时间 / 信封 mid |
| `epoch` | `BIGINT` | 会话代 |
| `state` | `VARCHAR(16)` | `online`、`offline` |
| `reason` | `VARCHAR(32)` | 下线原因 |
| `node` | `VARCHAR(64)` | connector 节点；只用于运维排查，不由接口返回（第 9.1 节） |
| `remote_addr` | `VARCHAR(64)` | 设备来源地址；同 `node`，不由接口返回 |
| `protocol` | `VARCHAR(16)` | 接入协议 |

**`cmd_log`**（设备库，子表 `cmd_`，主键 `(ts, mid)`，按 TD-50 口径约 33.0 KB）

| 列 | 类型 | 说明 |
|---|---|---|
| `ts` / `mid` | 同上 | 指令创建时间 / `command_mid` |
| `revision` | `BIGINT` | 记录版本，只写更大者 |
| `type` | `VARCHAR(16)` | `property_set`、`property_get`、`service_invoke`、`raw`、`custom` |
| `mode` | `VARCHAR(8)` | `sync`、`async` |
| `state` | `VARCHAR(16)` | 当前状态：`created`、`queued`、`sent`、`delivered`、`succeeded`、`failed`、`timeout`、`expired`、`canceled`，与 command 的 PostgreSQL 列取值相同（[command 设计](command.md)第 8.2 节） |
| `method` / `topic` | `VARCHAR(128)` / `VARCHAR(256)` | 方法 / 下行 Topic |
| `qos` | `INT` | 下行 QoS |
| `device_message_id` | `VARCHAR(64)` | 设备侧报文 `id` |
| `params` / `output` | `VARCHAR(16000)` | 输入 / 输出参数 JSON |
| `reply_code` / `reply_message` | `INT` / `VARCHAR(256)` | 设备应答 |
| `error_reason` | `VARCHAR(64)` | 平台侧失败原因 |
| `created_by` | `VARCHAR(64)` | 发起者 |
| `attempts` | `INT` | 下发次数 |
| `sent_time`、`delivered_time`、`finish_time`、`expire_time` | `TIMESTAMP` | 各阶段时间 |
| `update_time` | `TIMESTAMP` | 该 `revision` 的状态变化时间，取自 `DeviceEvent.event_time` |

**`msg_log`**（`iot_trace`，子表 `msg_`，主键 `(ts, mid)`，约 33.2 KB）

| 列 | 类型 | 说明 |
|---|---|---|
| `ts` / `mid` | 同上 | 接收时间 / 上行 mid |
| `topic` / `method` | `VARCHAR(256)` | Topic / 方法 |
| `device_message_id` | `VARCHAR(64)` | 报文 `id` |
| `code` / `reason` | `INT` / `VARCHAR(64)` | 处理结果 |
| `payload_size` | `INT` | 原文字节数 |
| `payload` | `VARBINARY(16384)` | 仅产品开启调试或出错时有值 |
| `event_count` | `INT` | 产出的事件数，用于计算派生 mid |
| `process_latency_ms` | `BIGINT` | 从接收到事件提交 |
| `node` / `protocol` / `qos` | `VARCHAR(64)` / `VARCHAR(16)` / `INT` | 接入信息 |
| `simulated` / `duplicate` | `BOOL` | 调试注入 / 重复报文 |
| `dropped` | `VARCHAR(16000)` | 被丢弃数据点的 JSON 数组，没有时为 NULL |
| `gateway_id` | `VARCHAR(32)` | 代理网关 ID，直连及旧记录为 NULL |

只有符合数据面契约 D13 条件的报文才有一行；没有记录不表示报文没有收到（第 6.8 节）。

**`conn_log`**（`iot_trace`，子表 `conn_`，主键 `(ts, mid)`）

| 列 | 类型 | 说明 |
|---|---|---|
| `ts` / `mid` | 同上 | 发生时间 / 记录 ID |
| `kind` | `VARCHAR(24)` | 连接事件类别 |
| `epoch` | `BIGINT` | 会话代 |
| `node` / `remote_addr` / `protocol` / `mqtt_version` | `VARCHAR(64)` / `VARCHAR(64)` / `VARCHAR(16)` / `VARCHAR(8)` | 接入信息 |
| `reason_code` / `reason` / `detail` | `INT` / `VARCHAR(32)` / `VARCHAR(256)` | 原因 |
| `occur_count` | `INT` | 聚合窗口内的次数 |
| `auth_method` | `VARCHAR(16)` | 认证方式 |
| `keepalive_s` | `INT` | 保活时长 |
| `gateway_id` | `VARCHAR(32)` | 代理网关 ID，直连及旧记录为 NULL |

`device_log`、`job_log`、`ota_log` 的列定义见 [P4 数据面](p4-dataplane.md)第 9.1 节。按设备查询时先在相同过滤条件下沿时间索引取本页时间戳，再按 `(ts, mid)` 在本页覆盖的时间段排序和取正文。首尾完整包含同毫秒的记录，续页另包含游标所在毫秒，用复合键排除已返回的行。两次读取共用原查询时限和名额。

### 8.2 PostgreSQL

```mermaid
erDiagram
  tenant_storage {
    uuid id PK "租户 ID"
    text storage_tier
    jsonb periods
  }
  super_table {
    uuid id PK
    text database_name UK "与 stable_name 联合唯一"
    text stable_name UK
    jsonb columns
  }
  schema_request {
    uuid id PK
    text database_name UK "与 stable_name 联合唯一"
    text stable_name UK
    bigint request_seq
    bigint handled_seq
    text state
  }
  data_tenant_usage {
    uuid id PK
    uuid tenant_id UK
    bigint active_task_count
  }
  data_task {
    uuid id PK "pkg/lro 固定结构"
    uuid tenant_id "平台租户"
    text kind "dlq_replay"
    jsonb params "第 6.10 节"
    jsonb checkpoint "第 6.10 节"
  }
  tenant_storage ||--o{ super_table : "库名，逻辑关联"
  super_table ||--o| schema_request : "库名与表名，逻辑关联"
  data_tenant_usage ||--o{ data_task : "租户，逻辑关联"
```

| 表 | 类别 | 索引 | 清理 |
|---|---|---|---|
| `tenant_storage` | 平台级（PG-27）：writer 须读取全部租户的路由，不带 `tenant_id` 列，主键即租户 ID | 主键 | 不清理；已过 KEEP 的旧段由对账任务移除。P4 租户注销时最后删除该租户的行（[清理与注销](p4-purge.md)第 7.3 节） |
| `super_table` | 平台级：结构登记（第 6.5 节），每个超级表一行 | `uk_super_table_database_name_stable_name` | P4 产品清理或租户注销时，先删超级表再删登记（[清理与注销](p4-purge.md)第 6.3 节） |
| `schema_request` | 平台级：DDL 是平台运维动作，不对租户开放；每个超级表一行，不随请求次数增长 | `uk_schema_request_database_name_stable_name`；`idx_schema_request_next_attempt_at (next_attempt_at) WHERE state = 'pending'` | 同上 |
| `data_tenant_usage` | 租户级 + RLS；目前只有平台租户的一行，第一次创建任务时插入 | `uk_data_tenant_usage_tenant_id` | 不清理 |
| `data_task` | `pkg/lro` 的任务表，租户级 + RLS | 由 `lro.Migration` 创建 | `pkg/lro` 清理者，30 天 |
| `mq_outbox`、`mq_inbox` | `pkg/mq` 固定结构；data 的消费者都不使用 inbox（第 10 节） | 同其他服务 | relay 清理 |

下面四张表另有 `created_at`、`updated_at`（`timestamptz NOT NULL DEFAULT now()`）与 `created_by`、`updated_by`（`text NOT NULL`，≤ 64 字符）：前三张恒为 `system:data`，`data_tenant_usage` 取调用者。「约束」列的长度与取值都写成具名 `CHECK`；每表每列写 COMMENT，不建外键。

**`tenant_storage`**

| 列 | 类型 | 可空 | 默认 | 约束 | 说明 |
|---|---|---|---|---|---|
| `id` | `uuid` | 否 | — | 主键 | 租户 ID |
| `storage_tier` | `text` | 否 | — | `d30`、`d90`、`d365`、`d1095` | 当前档位 |
| `periods` | `jsonb` | 否 | — | 非空数组；首尾相接由应用校验 | 各时间段的库（第 5.3 节） |
| `aggregate_version` | `bigint` | 否 | — | ≥ 1 | 已应用的 iam 聚合版本 |

**`super_table`**

| 列 | 类型 | 可空 | 默认 | 约束 | 说明 |
|---|---|---|---|---|---|
| `id` | `uuid` | 否 | — | 主键 | UUIDv7 |
| `database_name`、`stable_name` | `text` | 否 | — | ≤ 64 字符 | 库名、超级表名 |
| `product_tenant_id`、`product_id` | `uuid` | 是 | `NULL` | 同时为空或同时非空 | 所属产品；为空表示固定超级表 |
| `columns` | `jsonb` | 否 | — | 对象 | 列名 → 类型，如 `{"ts":"TIMESTAMP","name":"VARCHAR(64)"}`；不含标签，标签固定为第 8.1 节的三个 |

**`schema_request`**

| 列 | 类型 | 可空 | 默认 | 约束 | 说明 |
|---|---|---|---|---|---|
| `id`、`database_name`、`stable_name`、`product_tenant_id`、`product_id` | 同上 | 同上 | 同上 | 同上 | 同上 |
| `request_seq` | `bigint` | 否 | — | ≥ 1 | 每次请求加 1 |
| `handled_seq` | `bigint` | 否 | 0 | 0～`request_seq` | 最近一次处理对应的 `request_seq` |
| `state` | `text` | 否 | — | `pending`、`done`、`failed` | 状态（第 7.2 节） |
| `error_code` | `text` | 是 | `NULL` | `PRODUCT_NOT_FOUND`、`DATABASE_MISSING`、`SCHEMA_CONFLICT`、`ROW_BUDGET_EXCEEDED` | 失败原因；只在 `failed` 时非空 |
| `error_message` | `text` | 是 | `NULL` | ≤ 1024 字符，超出部分截断 | 本轮最近一次失败的说明，含 `pending` 期间的暂时性错误；为空表示本轮没有失败 |
| `attempts` | `bigint` | 否 | 0 | ≥ 0 | 本轮的处理次数，用于退避 |
| `next_attempt_at` | `timestamptz` | 是 | `NULL` | 只在 `pending` 时非空 | 下次可领取的时间 |
| `requested_at` | `timestamptz` | 否 | — | — | 本轮开始的时间，等待时长由它计算 |
| `finished_at` | `timestamptz` | 是 | `NULL` | 只在 `pending` 时为空 | 本轮结束的时间 |

一轮从进入 `pending` 开始，到 `done` 或 `failed` 结束。各次更新的规则：

| 更新 | 条件 | 列的变化 |
|---|---|---|
| 新请求 | 行不存在，或状态为 `done`、`failed` | `request_seq` 加 1（新行为 1），开始新的一轮：`state = pending`，`attempts = 0`，`next_attempt_at` 与 `requested_at` 取当前时间，`error_code`、`error_message`、`finished_at` 清空 |
| 新请求 | 状态为 `pending` | 只把 `request_seq` 加 1，不改变退避 |
| 暂时性失败 | — | `attempts` 加 1，写 `error_message` 与按退避计算的 `next_attempt_at` |
| 处理完成 | `request_seq` 等于领取时的值 | `handled_seq = request_seq`，写 `state`、`error_code`、`error_message` 与 `finished_at`，清空 `next_attempt_at` |
| 处理完成 | 处理期间又有新请求 | `handled_seq` 取领取时的值，按「新请求」第一行的规则开始新的一轮，`request_seq` 不变 |

**`data_tenant_usage`**

| 列 | 类型 | 可空 | 默认 | 约束 | 说明 |
|---|---|---|---|---|---|
| `id` | `uuid` | 否 | — | 主键 | UUIDv7 |
| `tenant_id` | `uuid` | 否 | — | 唯一 | 租户 ID，RLS 列 |
| `active_task_count` | `bigint` | 否 | 0 | ≥ 0 | 未结束的批量重放任务数 |

**遥测日志的三张表**由 `pkg/mq/telemetry/journal` 定义，rule 库使用其中的 `telemetry_reader` 与 `telemetry_member`。它们是平台级基础设施表，跨租户且不启用 RLS（PG-21），只存标识和序号，只授权 `data_writer_app`。

| 表 | 内容 | 唯一键 | 保留 |
|---|---|---|---|
| `telemetry_reader` | 每个读者在每个分区的起点、位置、持有者、归属版本与续租时间 | 来源代、读者、分区 | 随来源代保留 |
| `telemetry_open` | 转存重试的帧：状态（`trying` 表示重试早于登记，`open` 为未决，`closed` 为已有结论）、已尝试次数、重试消息序号、涉及的租户 | 来源代、读者、分区、帧序号 | 未决不按时间删除，其余状态保留 1 天 |
| `telemetry_member` | 在线副本与最近活动时间，用于分配分区 | 副本 | 离线 1 小时后删除 |

### 8.3 Valkey

| 键 | 字段 | TTL | 读写 |
|---|---|---|---|
| `iot:dp:<tenant32>:{<device32>}`（哈希） | `property_id` → `<采样毫秒>:<PropertyValue protobuf>`；`@backfilled` → 回填完成的毫秒时间；`@newest` → 全部属性中最大的采样毫秒 | 30 天，每次写入续期 | data-writer 读写；data-api 与 P3 rule 只读 |
| `iot:dp:probe:<tenant32>:{<device32>}`（字符串） | 熔断探测键（第 6.4 节），内容无意义 | 10 s | data-writer |

### 8.4 对象存储

P2 不使用。P3 的导出写自托管对象存储的 `iot-exports`。

## 9. API

### 9.1 服务与方法

proto 位于 `api/proto/iot/data/v1/`，字段与校验以 proto 为准。

| 方法 | HTTP | 权限码 | 主体 |
|---|---|---|---|
| `PropertyService.GetLatestProperties` | `GET /api/v1/devices/{id}/latestProperties` | `data:property:read` | USER、APP |
| `PropertyService.BatchGetLatestProperties` | `GET /api/v1/latestProperties:batchGet` | `data:property:read` | USER、APP |
| `PropertyService.ListPropertyRecords` | `GET /api/v1/devices/{id}/propertyRecords` | `data:property:read` | USER、APP |
| `PropertyService.AggregatePropertyRecords` | `GET /api/v1/products/{id}/propertyRecords:aggregate` | `data:property:read` | USER、APP |
| `DeviceLogService.ListEventLogs` | `GET /api/v1/devices/{id}/eventLogs` | `data:eventLog:read` | USER、APP |
| `DeviceLogService.ListStatusLogs` | `GET /api/v1/devices/{id}/statusLogs` | `data:statusLog:read` | USER、APP |
| `DeviceLogService.ListMessageLogs` | `GET /api/v1/devices/{id}/messageLogs` | `data:messageLog:read` | USER、APP |
| `DeviceLogService.ListConnectionLogs` | `GET /api/v1/devices/{id}/connectionLogs` | `data:connectionLog:read` | USER、APP |
| `DeviceLogService.ListDeviceLogs` | `GET /api/v1/devices/{id}/deviceLogs` | `data:deviceLog:read` | USER、APP |
| `DeviceLogService.ListJobLogs` | `GET /api/v1/devices/{id}/jobLogs` | `data:jobLog:read` | USER、APP |
| `DeviceLogService.ListOtaLogs` | `GET /api/v1/devices/{id}/otaLogs` | `data:otaLog:read` | USER、APP |
| `MessageTraceService.GetMessageTrace` | `GET /api/v1/messageTraces/{mid}` | `data:messageTrace:read` | USER、APP |
| `DlqMessageService.ListDlqConsumers` | `GET /api/v1/dlqConsumers` | `data:dlqMessage:read` | 平台 USER |
| `DlqMessageService.ListDlqMessages` | `GET /api/v1/dlqMessages` | `data:dlqMessage:read` | 平台 USER |
| `DlqMessageService.GetDlqMessage` | `GET /api/v1/dlqMessages/{seq}` | `data:dlqMessage:read`（写审计） | 平台 USER |
| `DlqMessageService.ReplayDlqMessage` | `POST /api/v1/dlqMessages/{seq}:replay` | `data:dlqMessage:replay` | 平台 USER |
| `DlqMessageService.DiscardDlqMessage` | `POST /api/v1/dlqMessages/{seq}:discard` | `data:dlqMessage:discard` | 平台 USER |
| `DlqReplayTaskService.CreateDlqReplayTask` | `POST /api/v1/dlqReplayTasks` | `data:dlqReplayTask:create` | 平台 USER |
| `DlqReplayTaskService.GetDlqReplayTask`、`ListDlqReplayTasks` | `GET /api/v1/dlqReplayTasks[/{id}]` | `data:dlqReplayTask:read` | 平台 USER |
| `DlqReplayTaskService.CancelDlqReplayTask` | `POST /api/v1/dlqReplayTasks/{id}:cancel` | `data:dlqReplayTask:cancel` | 平台 USER |

- 调用方只有 apigw。P2 没有供其他服务调用的内部接口（数据面契约 §8.6）。
- `ListDeviceLogs` 按模块名和日志码精确匹配。TDengine 查询字面量无法保留 NUL，筛选条件 `module` 或 `code` 含 NUL 时返回 `INVALID_ARGUMENT`。
- `ListMessageLogs` 与 `GetMessageTrace` 默认查不到成功的属性上报、自定义 Topic 上行与指令应答；记录范围与没有报文记录时的返回见第 6.8 节。
- `ListStatusLogs` 不返回接入节点与设备来源地址。这两项属于连接日志，由 `ListConnectionLogs` 返回，需要 `data:connectionLog:read`。
- push 引用的权限码：`rt.*.prop` 用 `data:property:read`，`rt.*.status` 用 `data:statusLog:read`，批量重放任务的 `rt.*.task` 用 `data:dlqReplayTask:read`。

### 9.2 角色模板

| 模板 | 权限 |
|---|---|
| `tenant_admin` | `data:property:read`、`data:eventLog:read`、`data:statusLog:read`、`data:messageLog:read`、`data:connectionLog:read`、`data:messageTrace:read`、`data:deviceLog:read`、`data:jobLog:read`、`data:otaLog:read` |
| `tenant_viewer` | `data:property:read`、`data:eventLog:read`、`data:statusLog:read`、`data:jobLog:read`、`data:otaLog:read`（设备日志、报文原文、接入节点与设备来源地址不对只读角色开放） |
| `platform_operator` | `data:dlqMessage:*`、`data:dlqReplayTask:*` |

### 9.3 调用外部服务的错误映射

| 来源 | 返回 |
|---|---|
| device `RATE_LIMITED` | 按第 6.6 节重试一次，仍失败时原样返回 |
| device `UNAVAILABLE`、`DEADLINE_EXCEEDED` | 原样返回 |
| product 不可用且没有缓存 | `UNAVAILABLE` |
| TDengine 查询超时 | `DEADLINE_EXCEEDED` |
| TDengine 查询熔断打开 | `UNAVAILABLE`，不发出请求 |
| 上两行发生在最新值接口的补齐查询中 | 正常返回，`incomplete = true`（第 6.4 节） |
| TDengine 返回表、列或库不存在 | 按第 6.6 节「表结构尚未就绪」处理 |
| 重读后仍没有租户的路由 | `UNAVAILABLE` |
| 租户查询名额用尽 | `RESOURCE_EXHAUSTED`（`RATE_LIMITED`） |

**查询熔断**只反映 TDengine 或专用 adapter 是否可用：连接类错误，或查询超时后用 `SELECT SERVER_STATUS()`（1 s，每副本每秒至多一次）探测也失败，连续 5 次时打开 10 s，之后以同一探测决定恢复。探测使用独立于查询池的连接。探测成功的超时只说明该查询过慢或在等待连接，不计入熔断，由租户名额限制。

领域错误码见 `api/proto/iot/data/v1/errors.proto`。

## 10. 事件与审计

**消费**（ce-type、subject 与流以数据面契约 §6 为准）

| durable | 流 | 过滤 | AckWait / HandlerTimeout | MaxDeliver | MaxAckPending / BatchSize | 模式 | 幂等（MQ-32 类别） |
|---|---|---|---|---|---|---|---|
| `data-writer-tdengine` | `EVENTS_{p}` | `iot.evt.*.prop.>`、`iot.evt.*.event.>`、`iot.evt.*.status.>` | 60s / 30s | 8 | 6512 / 500 | 批量 1000 / 100 ms，并发 1 | TDengine 写入：(ts) 或 (ts, mid) 覆盖写 |
| `data-writer-cmdlog` | `EVENTS_{p}` | `iot.evt.*.cmd.>` | 60s / 30s | 8 | 2912 / 100 | 批量 500 / 200 ms，并发 1，仅 leader | TDengine 写入：(ts, mid) 覆盖写，`revision` 只写更大者 |
| `data-writer-latest` | `EVENTS_{p}` | `iot.evt.*.prop.>` | 30s / 10s | 8 | 2560 / 256 | 批量 128 / 20 ms，并发 2 | Valkey 最新值：按采样时间 LWW |
| `data-writer-trace` | `TRACE_{p}` | `iot.trace.*` | 60s / 30s | 5，`DisableDLQ` | 576 / 64 | 批量 64 / 100 ms，并发 1（一条消息含一组追踪） | TDengine 写入：(ts, mid) 覆盖写 |
| `data-dom-tsl` | `DOMAIN` | `dom.product.tsl.published` | 60s / 30s | 12 | 100 / 16 | 逐条，并发 1，仅 schema leader | 幂等 DDL（TD-29） |
| `data-dom-tenant` | `DOMAIN` | `dom.iam.tenant.created`、`dom.iam.tenant.updated` | 30s / 10s | 8 | 100 / 16 | 逐条，并发 1 | 按状态 / 版本条件更新：`aggregate_version` 更大才写 |
| `data-task-dlq-replay`（api） | `TASKS` | `task.data.dlq_replay` | 60s / 30s | 5 | 16 / 1 | 逐条，并发 1 | 按状态 / 版本条件更新：（`task_id`, `step`）；`Prepare` 可安全重做 |

`data-writer-cmdlog` 的 MaxAckPending：4 ×（100 + 500）= 2400，余 512 条供 NAK；`data-writer-latest`：4 ×（256 + 2 × 128）= 2048，余 512 条供 NAK（MQ-53）。全部消费者都不使用 inbox。

启用[遥测日志](telemetry-log.md)时，writer 另有以下读取。读取日志没有 durable，位置保存在 `telemetry_reader`，见第 6.1 节。

| 消费名 | 流与过滤 | 参数 | 幂等（MQ-32 类别） |
|---|---|---|---|
| `data-writer-tdengine`、`data-writer-latest` | `TELEMETRY_{p}`，按序读取 | 由位置提交代替逐条确认 | 与上表同名消费者相同 |
| `data-writer-tdengine-retry`、`data-writer-latest-retry` | `TELEMETRY_RETRY` 的 `iot.telretry.<读者>.*` | AckWait 60 s、HandlerTimeout 40 s，不限投递次数，MaxAckPending 取 256 与分区数的较大值，BatchSize 4 | 与原读者相同，次数保存在 `telemetry_open` |

**core 订阅**：writer 与 api 订阅 `dom.product.product.changed` 使产品缓存失效；api 另订阅 `dom.iam.permission.changed`。

**产出**：不新增领域事件与 ce-type。审计经 outbox 发往 `audit.data.{entity}.{action}`。归属租户按「被操作数据所属的租户」填写（ADR-0028 约定 1），平台人员操作其他租户的数据时，iam 自动在平台租户另存副本：

| `{entity}.{action}` | 时机 | 结果 | 归属租户 | 操作者 | 摘要消息 |
|---|---|---|---|---|---|
| `stable.schema_change_started` | 执行 DDL 之前 | 成功 | 产品所属租户；固定超级表为平台租户 | `system:data` | `SchemaChangeAuditSummary` |
| `stable.schema_change_finished` | 执行 DDL 之后 | 成功或失败 | 同上 | `system:data` | 同上 |
| `dlq_message.viewed` | 返回正文之前 | 成功 | 死信 `ce-tenant` 指向的租户；没有或格式非法时为平台租户 | 调用者 | `DlqMessageAuditSummary` |
| `dlq_message.replay_requested`、`discard_requested` | 发布、删除之前 | 成功 | 同上 | 调用者 | 同上 |
| `dlq_message.replay_failed`、`discard_failed` | 发布、删除失败或结果未知时 | 失败 | 同上 | 调用者 | 同上 |
| `dlq_message.batch_replay_requested` | 批量重放的上一步事务内，早于发布 | 成功 | 按死信的租户分组，每组一条，规则同上 | 任务创建者 | `DlqReplayBatchAuditSummary` |
| `dlq_replay_task.created`、`canceled` | 同一事务 | 成功 | 平台租户 | 调用者 | `DlqReplayTask` |
| `dlq_replay_task.cleaned` | 每次清理一条汇总 | 成功 | 平台租户 | `system:data` | `TaskCleanupAuditSummary` |
| `tenant_storage.changed` | 换档的同一事务 | 成功 | 该租户 | `system:data` | `TenantStorageAuditSummary` |

- 「已请求」类记录表示动作已获授权并即将执行，不表示已经成功。
- 失败记录由业务代码在明确的失败点提交，需要 `pkg/audit` 支持结果与失败原因（第 16 节）。它与 P4 的失败审计（ADR-0028 约定 4，事务外记录被拒绝的 RPC，见 [P4 IAM 设计](p4-iam.md)第 5.11 节）不重叠。

## 11. 配置

`services/data/conf.Config`，环境变量前缀 `IOT_DATA_`，密钥经 `*_FILE` 注入。

| 键 | 默认 | 单元 | 说明 |
|---|---|---|---|
| `units` | 必填 | — | `writer`、`api`；生产环境只允许其中一个 |
| `app` | `name=data` | 两者 | — |
| `grpc` | `:9000` | api | writer 不开放 gRPC 端口，健康检查走管理端口 |
| `db` / `migrate` | `data_app`，`max_conns` 10 / `data_migrator` | 两者 | — |
| `db_platform` | `data_platform`，`max_conns` 2 | api | 任务清理的只读列出 |
| `nats` | `data-writer` 或 `data-api` | 两者 | 用户随单元不同；`partitions` 与全局一致 |
| `leader` | pkg 默认（TTL 15 s） | 两者 | 键见第 6 节 |
| `tdengine` | `write_conns_per_db` 16、`max_stmts_per_conn` 256、`read_timeout` 12s；`max_open_conns`（查询池）writer 24、api 32；`max_idle_conns` 16（不超过 `max_open_conns`） | 两者 | writer 用 `iot_writer`，api 用 `iot_reader` 与专用端点；生产拒绝默认口令，端点 ≥ 2。writer 的查询池容纳回填 8、`cmd_log` 预读 4、DDL 1 与已放弃的查询 4 |
| `tdengine.breaker` | `failures` 3、`probe_interval` 5s、`probe_max_interval` 30s、`successes` 2 | writer | 第 6.2 节 |
| `writer.batch_timeout` / `schema_wait` | 10s / 5s | writer | 单批 ctx、补偿等待 |
| `writer.cmdlog_batch_timeout` / `cmdlog_read_timeout` | 8s / 3s | writer | 第 6.3 节 |
| `writer.product_breaker` / `schema_breaker` | `failures` 5 / 3、`probe_interval` 5s、`probe_max_interval` 30s、`successes` 3 / 2 | writer | 第 5.4、6.5 节 |
| `schema.check_interval` | 1h | writer | 结构核对的周期，第 6.5 节 |
| `latest.backfill_concurrency` / `backfill_queue` / `backfill_wait` | 8 / 20000 / 10s | writer | 第 6.4 节 |
| `latest.breaker` | `failures` 10、`window` 10s、`probe_interval` 2s、`successes` 2 | writer | Valkey 熔断，第 6.4 节 |
| `telemetry.enabled` | 独立运行 `false`，标准部署 `true` | writer | 读取遥测日志，第 6.1 节。启用时 `writer.ingest.source_epoch` 必填，分区数不超过 512。来源代登记后不能只关闭它 |
| `cache` | `cache.Config` 默认 | 两者 | 用户 `data-writer` 或 `data-api` |
| `route.refresh_interval` | 30s | 两者 | 从 PG 刷新路由缓存 |
| `route.reconcile_interval` / `activation_delay` | 10m / 2m | writer | 校验 `activation_delay` ≥ 3 × `refresh_interval` |
| `query.timeout` | 4s | api | 小于 apigw 的 5s 请求超时，使调用方得到明确的错误 |
| `query.concurrency_per_tenant` | 8 | api | 每副本每租户的查询名额，按语句读取的设备数折算（第 6.6 节），校验不超过 `tdengine.max_open_conns` 的 1/4；最新值只读 Valkey 时不占名额 |
| `query.request_parallelism` | 4 | api | 一次请求最多占用的名额，不大于上一项 |
| `query.max_response_bytes` | 2 MiB | api | 分页接口提前结束本页；最新值与聚合接口返回 `DATA_RESPONSE_SIZE_EXCEEDED`。小于 apigw 的 4 MiB 接收上限 |
| `query.breaker` | `failures` 5、`open_duration` 10s、`probe_timeout` 1s | api | 第 9.3 节 |
| `dlq.replay_step_size` / `max_active_tasks` | 100 / 3 | api | 第 6.10 节 |
| `iam` / `product` / `device` | 超时 1s / 1s / 5s | 按单元 | `ListTenantStates` 单独 5s，`ResolveThingModel` 单独 2s |
| `principal_token` | 受众 `iot-internal`，登记 apigw 的公钥 | api | — |
| `service_token` | kid `datadev1` | 两者 | — |
| `pagination.key` | — | api | ≥ 32 字节 |

启动时按第 6.1、6.3 节的算式校验两组写入超时都不超过 HandlerTimeout，并校验上表列出的查询并发关系。

## 12. 容量评估

输入取数据面契约 §13 的压测基线（10 万设备、1 万 msg/s）。

**属性写入**按（产品 × 列集合）拆分语句，是写入能力的瓶颈。以 200 个产品、每产品 5 种列集合（共 1000 条语句）、10 个 DOUBLE 列、每条消息 1 行的不利形态实测（TDengine 3.4.3.9，客户端与服务端同机，16 线程；两个进程各 8 个分区、16 个写会话）：

| 写入方式 | 稳态（每分区每 100 ms 约 66 条） | 补写（每批 1000 条） | taosAdapter |
|---|---|---|---|
| 会话先进先出，每会话缓存 256 条 | 约 4500 行/s，跟不上流入 | 单进程约 4800 行/s | 约 8200 个线程 |
| 会话先进先出，每会话缓存 1024 条 | — | 单进程约 9000 行/s | 单进程即 1.6 万个线程、5.6 GB；32 个会话时报 `Resource temporarily unavailable` |
| 按语句哈希固定会话，同语句合并执行（D11） | 约 1.02 万行/s，与流入相同，单批 P99 约 140 ms | 单进程 4.2 万行/s，两进程合计 5.1 万行/s | 约 2000 个线程 |

- taosAdapter 为每条缓存的 STMT2 语句占用一个线程和约 350 KB 内存。固定会话后每条语句在每个副本只缓存一份，总数为「副本数 × 语句数」。
- `max_stmts_per_conn` 256：单副本单库可容纳 16 × 256 = 4096 条语句，超过时淘汰并反映在未命中指标上。写入用 taosAdapter 的进程数上限（pids）取 16384 以上，内存按每 1000 条语句 0.4 GB 预留。

| 对象 | 估算 | 结论 |
|---|---|---|
| TDengine 行写入 | 属性 9600、事件 900、指令 300～400 行/s；报文记录默认负载下接近零，上限 1 万行/s（全部报文异常或产品开启调试）；重连尖峰另加状态与连接各 1700 行/s | 属性之外的写入都是固定列，每批只有一条语句，按 ADR-0019 实测的 36 万行/s 以上计，不构成瓶颈 |
| 停机恢复 | 30 分钟积压约 1900 万行；不利形态 5.1 万行/s，减去实时流入 1.05 万行/s | 约 8 分钟，另计拉取、解码与 TRACE 同时补写的开销，G3 取 15 分钟 |
| 4 副本 | 写会话每库 4 × 16，语句 4 × 1000 条，PG 连接 4 × 10 | taosAdapter 约 4000 个线程、1.6 GB，分到 2 个以上实例 |
| EVENTS 缓冲 | 28 GiB ÷ 10.8 MiB/s | 约 44 分钟 |
| 子表 | 10 万 ×（`p_`、`ev_`、`st_`、`msg_`、`conn_`）；`msg_` 在设备首次产生报文记录时才创建 | 上限约 50 万张 |
| Valkey 最新值 | 10 万 × 10 属性 | 约 50 MB |
| data-writer PG 连接 | 对账、补偿轮询、outbox | 每副本 < 5 |
| 查询 | 按 50 次/s 估算，平均 100 ms，约 5 个并发 | 专用 taosAdapter 2 实例；每副本查询连接 32，每租户至多占 8 |

生产规格（百万设备、10 万 msg/s）由 P5 重算。

## 13. 可靠性

| 故障 | 行为 | 恢复 |
|---|---|---|
| TDengine 或全部写入用 adapter 不可用 | 熔断打开，四个消费者暂停；最新值写入、路由照常；查询接口返回 `UNAVAILABLE`，最新值从 Valkey 返回，未回填的设备标注 `incomplete` | 自动补写；停机接近 EVENTS 缓冲时长时按下文介入 |
| TDengine 磁盘空间不足（能读不能写，第 6.2 节） | 熔断打开，四个消费者暂停，投递次数不增长；查询与最新值照常 | 扩容或清理后约 60 s 内自动开始补写；停机接近 EVENTS 缓冲时长时按下文介入 |
| 单个写入用 adapter 退出 | 驱动切换端点，不丢数据 | 自动 |
| adapter 假死 | 单批 10 s 超时，连续 3 次后熔断 | 存活探针重启 adapter |
| Valkey 不可用 | `data-writer-latest` 熔断暂停；最新值查询改读 TDengine | 自动，积压按 LWW 补写 |
| Valkey 写满或只读（能读不能写） | `data-writer-latest` 熔断暂停；最新值查询仍读 Valkey，停在暂停之前的取值 | 释放内存、扩容或恢复主节点后自动补写 |
| Valkey 数据丢失 | 设备下次上报时回填；期间查询从 TDengine 补齐 | 自动 |
| PG 不可用 | 写入照常，使用缓存中的路由；DDL、换档停止；出现需要补偿的消息时补偿通道熔断打开，`data-writer-tdengine` 整体暂停，由 EVENTS 缓冲（约 44 分钟）；死信重放被拒绝 | 探测成功后自动恢复 |
| schema leader 退出 | 最长约 15 s 没有 leader，补偿请求排队，写入方超时后 NAK | 自动接管，启动时重新执行幂等建表 |
| `cmdlog.data` leader 退出 | `cmd` 事件留在 EVENTS | 约 15 s 内接管 |
| product 不可用 | 全部产品都有缓存时照常；需要回源时（新产品，或故障期间重启的副本）product 熔断打开，该副本的 `data-writer-tdengine` 整体暂停，由 EVENTS 缓冲 | 探测成功后自动恢复 |
| iam 不可用 | 沿用已有路由；新租户的消息 NAK | 自动 |
| device 不可用 | 查询返回 `UNAVAILABLE` | 自动 |
| NATS 不可用 | 停止消费；查询照常，死信接口返回 `UNAVAILABLE` | 自动 |
| writer 被 kill -9 | 未 ack 的消息在 AckWait 后重投 | 覆盖写幂等 |

**EVENTS 缓冲不足的处置**（`IotDataEventsBufferLow`，数据面契约 §15.1 X-6）：

1. 计算剩余时间：`iot_mq_stream_buffer_seconds` 在各分区的最小值，与最早未消费消息距 MaxAge 24 h 的时间，取较小者。
2. 查找原因：消费者处于暂停状态时，由熔断指标确认是 TDengine、product 还是补偿通道，先恢复该依赖；没有暂停而积压上升时，检查写入时延与副本数。
3. 预计修复时间超过剩余时间时扩大 MaxBytes：调大 `events_max_bytes`（受 `stream_budget_bytes` 与 NATS 磁盘限制）后执行 `iotctl nats init`，全部分区合计每增加 10 GiB 约延长 15 分钟。该值只能调大，不能调回。
4. 停机接近 24 h 时，由运维用 `nats stream edit` 临时调大 EVENTS 的 MaxAge，补写完成后改回。MaxAge 是服务启动时校验的参数（MQ-11），这段时间内引用 EVENTS 的服务重启会失败，因此暂停发布。
5. 没有扩容条件时，EVENTS 写满后背压传到设备侧，设备收到 0x83 并重发，不会静默丢失。超过 MaxAge 被流删除的消息无法补写，按「设备 × 分钟」比对行计数评估缺口。

**停机顺序**：停止拉取 → 等待处理中的批次（≤ HandlerTimeout）→ 停止回填队列 → 关闭写会话与数据库连接；`preStop` 与宽限期取 45 s。

**数据一致性边界**：

- TDengine 与 Valkey 由两个独立消费者写入，两者之间短暂不一致；查询最新值时以 Valkey 为主。
- 查询按多数副本写入后的状态返回；写入成功到可查询的延迟由 TDengine 保证为即时可见。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 认证与授权 | 内部主体令牌；每个方法声明权限码与主体类型；死信与重放任务另要求平台租户用户。没有内部方法，SERVICE 主体调用任何方法都被拒绝：`principal_types` 不含 SERVICE，鉴权器另以 `authz.WithStrictServiceScopes()` 构造（iam N-13） |
| 多租户 | 每条 TDengine 语句带 `tenant_id`，由查询构造器强制；租户只来自主体 |
| 对象级授权 | 每次查询经 `ResolveDeviceTargets`，数据范围内不可见统一「不存在」 |
| 注入 | 表名、列名只由已校验的 ID 与物模型生成；字面量统一转义（TD-41） |
| 读写隔离 | 见下文 |
| 敏感数据 | 报文原文只在调试或出错时保存，保留 15 天，仅 `tenant_admin` 可读；死信正文脱敏并审计 |
| 凭据 | NATS、Valkey、TDengine 凭据单元间独立；全部口令经文件注入；日志不输出 SQL 中的业务值 |

**data-api 与 TDengine 的读写隔离**（ADR-0046、TD-55）

社区版不支持 `GRANT`，`iot_reader` 实际拥有全部权限，边界依赖专用 taosAdapter。以 TDengine 3.4.3.9 实测：

| 接口 | 拒绝规则的效果 |
|---|---|
| REST 与 WebSocket 上的 DROP、CREATE、ALTER、DELETE、SHOW 等非 SELECT 语句，含带注释前缀的 | **被拒绝** |
| REST 与 WebSocket 上的 `INSERT` | 未被拒绝 |
| STMT、STMT2 绑定写入 | 未被拒绝 |
| WebSocket schemaless 写入 | 未被拒绝，并能新建超级表、加列、加标签、加宽字符串列 |
| InfluxDB、OpenTSDB 等 HTTP 写入端点 | 关闭插件后返回 404 |

因此专用 taosAdapter 能阻止删除与 DDL 语句，**不能阻止写入，也不能阻止经 schemaless 改变表结构**。补偿措施：

1. data-api 只持有 `pkg/tdx` 的只读句柄，该类型没有写入与 DDL 方法，越权使用在编译期被拒绝；
2. 专用实例配置拒绝规则：`(?i)^\s*(?:[^s\s]|s[^e]|se[^l]|sel[^e]|sele[^c]|selec[^t]|select[a-z0-9_])`，只放行以 `SELECT` 开头的语句，并关闭全部协议插件；
3. 专用实例开启 SQL 与 STMT 的 CSV 日志并采集到 Loki。正常情况下它不应出现 INSERT 或 STMT 记录，出现即触发 `IotDataReaderAdapterWrite`（critical）；
4. schemaless 写入不进入该日志，由结构核对（第 6.5 节）发现多出的超级表、列、标签与加宽的列，触发 `IotDataSchemaDrift`（critical）；
5. NetworkPolicy 只允许 data-api 访问专用实例，并禁止 data-api 访问写入用实例；
6. 凭据独立并定期轮换；
7. 升级 TDengine 或 taosAdapter 时重新执行上表的全部测试。

**剩余风险**：data-api 进程被攻破后，攻击者可以写入或覆盖任意租户的时序数据，其中经 schemaless 且不改变结构的写入没有告警；还可以经 schemaless 改变表结构，加宽的列不能缩回，大量加列会耗尽该产品的行长与列数预算。攻击者不能删除数据、表与列。

**上线条件**：ADR-0046 已接受上述剩余风险。补偿措施全部到位并通过第 17 节的测试之后，data-api 才可在生产环境上线。

**STRIDE**

| 类别 | 威胁 | 对策 |
|---|---|---|
| S 伪装 | 其他服务冒充 data 发布任务步骤或拉取死信 | NATS 账号按单元授权；`task.data.>` 只授予 data-writer |
| T 篡改 | 借重放权伪造上行、领域事件或定时器到期 | 重放登记表限制原 subject；先审计后发布；各消费者收到的重放消息数超过 data-api 登记的发布数时触发 `IotDataReplayUnaccounted`（第 15.2 节） |
| T 篡改 | 被攻破的服务向自己的 DLQ 写入伪造死信等待重放 | 登记表使它只能到达该服务自己的消费者；重放前由人查看 |
| T 篡改 | data-api 被攻破后写入时序数据或改变表结构 | 上文的补偿措施；剩余风险见 ADR-0046 |
| R 抵赖 | 否认重放、丢弃或查看死信 | 每次操作带操作者的审计，保留 ≥ 180 天 |
| I 信息泄露 | 以 mid 枚举他租户消息；经聚合探测不可见设备 | 查询先按租户过滤，再校验设备可见性；任一设备不可见时整体返回不存在 |
| D 拒绝服务 | 大范围查询拖垮 TDengine；一个租户占满名额；毒消息阻塞分区 | 点数与范围上限、4 s 超时、按租户名额、独立 adapter；毒消息定位后进 DLQ，不阻塞同批 |
| E 权限提升 | 租户用户经死信接口读取其他租户数据；代租户身份执行平台操作 | 死信只对平台租户用户开放，拒绝代租户主体 |

## 15. 监控告警

### 15.1 指标

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_data_writer_messages_total` | counter | `consumer`、`result`（`written`、`skipped`、`expired`、`invalid`、`retry`、`held`） | 处理结果 |
| `iot_data_writer_batch_duration_seconds` | histogram | `consumer` | 单批处理耗时 |
| `iot_data_writer_end_to_end_seconds` | histogram | `consumer` | 事件发布到写入成功；桶为 10、25、50、100、250、500、750 ms，1、1.5、2.5、5、10、30、60、300、1800、3600 s |
| `iot_data_tdengine_circuit_state` | gauge | — | writer 的 TDengine 熔断：0 关闭、1 恢复中、2 打开 |
| `iot_data_valkey_circuit_open` | gauge | — | `data-writer-latest` 的 Valkey 熔断 |
| `iot_data_product_circuit_open` | gauge | — | writer 的 product 熔断（第 5.4 节） |
| `iot_data_schema_request_circuit_open` | gauge | — | 补偿通道熔断（第 6.5 节） |
| `iot_data_query_circuit_open` | gauge | — | data-api 的查询熔断（第 9.3 节） |
| `iot_data_cmdlog_stale_revisions_total` | counter | — | 跳过的旧 `revision` |
| `iot_data_schema_requests_total` | counter | `source`（`tsl_published`、`write_compensation`、`startup`）、`result` | DDL 处理；`result` 为 `succeeded` 或第 6.5 节的失败原因 |
| `iot_data_schema_request_age_seconds` | gauge | — | 最久 `pending` 的时长 |
| `iot_data_schema_drifts` | gauge | `kind`（`stable`、`column`、`tag`、`width`） | 结构核对发现、尚未处置的差异数（第 6.5 节），失去 leader 身份时清除 |
| `iot_data_schema_check_timestamp_seconds` | gauge | — | 最近一次核对完全部库的时间；当选时置为当前时间，失去 leader 身份时清除 |
| `iot_data_schema_cache_refreshes_total` | counter | `trigger` | 第 5.4 节四种条件 |
| `iot_data_route_refreshes_total` | counter | `trigger`、`result` | 路由对账 |
| `iot_data_route_unknown_tenant_total` | counter | — | 对账后仍未知 |
| `iot_data_latest_backfills_total` | counter | `result` | 回填，含放弃的原因 |
| `iot_data_latest_backfill_queue_length` | gauge | — | 回填队列长度 |
| `iot_data_queries_total` | counter | `query`（`latest`、`raw`、`aggregate`、`event_log`、`status_log`、`message_log`、`connection_log`、`device_log`、`job_log`、`ota_log`、`message_trace`）、`result` | 各查询的结果，含 `fallback`、`incomplete`、`rejected`、`timeout` |
| `iot_data_query_duration_seconds` | histogram | `query`（同上） | 从通过鉴权到得到结果的耗时，含可见性解析与排队；桶为 5、10、25、50、100、250、500 ms，1、1.5、2、2.5、4、5 s |
| `iot_data_queries_abandoned` | gauge | — | 已返回超时、仍在驱动中执行的查询 |
| `iot_data_dlq_operations_total` | counter | `operation`、`result`（`succeeded`、`duplicate`、`failed`） | 查看、重放、丢弃；批量重放按条计入 |
| `iot_data_dlq_replay_published_total` | counter | `consumer`（登记表中的 durable；全部 `processor-script-{pool}` 合计为 `processor-script`） | 预期由该消费者收到的重放消息数，见下文 |

- `iot_data_dlq_replay_published_total` 在每次发布之前累加：按重放登记表，原 subject 匹配到的每个 durable 各加 1。写回重试流的遥测日志死信只给原消费者加 1。单条、批量与步骤重投后的重复发布都计入，因此只会大于、不会小于消费者实际收到的数量。启动时为登记表中的全部取值预置 0，使第一次重放也能被 `increase` 统计。
- 脚本池的消费者合并计数，因此不需要知道有哪些池。`processor-uplink` 会把部分信封连同 `Iot-Replay` 头原样转存 SCRIPT_RETRY（数据面契约 §5.9），所以重放 `iot.up.*`、`iot.up.*.sim` 的死信时，除匹配的 durable 外另给 `processor-script` 加 1。
- 另使用 `pkg/mq`、`pkg/tdx`、`pkg/lro`、`pkg/leader` 的公共指标。标签不含租户、产品与设备（OBS-11）。
- 遥测日志的落后量、分区归属、转存、未决、裁剪时间与剩余缓冲使用 `pkg/mq/telemetry` 统一注册的 `iot_telemetry_*`，`reader` 为两个读者名。写入结果、单批耗时和端到端时延仍计入上表的 `iot_data_writer_*`，两条链路合并统计，`consumer` 取读者名。端到端时延从标准化帧写入日志时算起。

### 15.2 告警

| 告警 | 条件 | 级别 |
|---|---|---|
| `IotDataEventsBufferLow`（已登记） | EVENTS 有效缓冲 < 30 分钟，处置见第 13 节 | warning |
| `IotDataWriterCircuitOpen`（已登记） | TDengine 熔断未关闭（打开或恢复中）超过 5 分钟：`min_over_time(iot_data_tdengine_circuit_state[5m]) > 0` | warning |
| `IotDataWriterDependencyCircuitOpen` | product 或补偿通道熔断打开超过 5 分钟（`data-writer-tdengine` 已暂停） | warning |
| `IotDataWriterLagHigh` | `data-writer-tdengine` 未暂停且 pending > 10 万持续 5 分钟 | warning |
| `IotDataWriterDlq` | data 的任一 durable 新增死信 | warning |
| `IotDataTslDeadLetter` | `data-dom-tsl` 进 DLQ | critical |
| `IotDataOutboxLagHigh` | `max(iot_mq_outbox_lag_seconds{svc="data"}) > 60` 持续 5 分钟：审计延迟发布，批量重放任务停在当前步骤。检查 NATS、`outbox.data` 是否有 leader，以及 data-writer 对 `audit.data.>`、`task.data.>` 的发布权 | warning |
| `IotDataOutboxQuarantined` | `max(iot_mq_outbox_dead_records{svc="data"}) > 0`：有审计或任务步骤停止发布，修复原因后以 `iotctl outbox requeue --service data` 放回 | warning |
| `IotDataSchemaRequestStuck` | 最久 `pending` > 60 s 且 TDengine 熔断关闭 | critical |
| `IotDataSchemaConflict` | `iot_data_schema_requests_total` 出现失败（第 6.5 节四种原因） | warning |
| `IotDataRouteUnknownTenant` | 未知租户计数持续增长 5 分钟 | critical |
| `IotDataWriteErrors` | `iot_tdx_write_errors_total`（除 `expired`）占比 > 1% 持续 5 分钟 | critical |
| `IotDataWriteLatencyHigh` | `iot_tdx_write_duration_seconds` P99 > 1 s 持续 5 分钟 | warning |
| `IotDataLatestCircuitOpen` | Valkey 熔断打开超过 2 分钟 | critical |
| `IotDataQueryAvailabilityBudgetBurn` | 查询可用性 SLO 的多窗口燃烧率 | critical / warning |
| `IotDataQueryLatencyHigh` | 最新值、原始数据、聚合三项查询时延 SLO 的多窗口燃烧率 | critical / warning |
| `IotDataWriteLatencyBudgetBurn` | 写入时延 SLO 的多窗口燃烧率 | critical / warning |
| `IotDataDlqReplayed` | 发生死信重放 | info，`team: security` |
| `IotDataReplayUnaccounted` | 某消费者收到的重放消息多于 data-api 的发布记录，见下文 | critical，`team: security` |
| `IotDataReaderAdapterWrite` | 专用 taosAdapter 出现写入记录 | critical，`team: security` |
| `IotDataSchemaDrift` | `iot_data_schema_drifts` > 0 | critical，`team: security` |
| `IotDataSchemaCheckStale` | `iot_data_schema_check_timestamp_seconds` 早于 3 小时，或没有该指标持续 10 分钟 | warning |
| `IotInfraTdengineDnodeDown` | `taos_cluster_info_dnodes_alive` < `taos_cluster_info_dnodes_total` 持续 2 分钟 | critical |
| `IotInfraTdengineDiskHigh` | `taos_dnodes_info_disk_used` ÷ `taos_dnodes_info_disk_total` > 80% 持续 10 分钟 | warning |
| `IotInfraTdengineSubtablesSurge` | `taos_cluster_info_tbs_total` 24 小时增长超过 20% 且多于 1 万张 | warning |

- `team: security` 使告警送达安全值班；没有该标签的 info 级告警不通知任何人。
- 两个 outbox 指标由持有 `outbox.data` 的 data-writer 副本给出，其余副本为 0；data-api 写入的记录在同一张表中，也计入其中。因此按 `svc="data"` 取 `max`，不按 `service` 标签区分工作负载。批量重放任务 1 小时没有推进即由 `pkg/lro` 的清理者置为失败，此后放回的步骤按过期处理，需要重新创建任务。
- 写入时延在写入成功时记录：存储停机期间没有样本，由熔断告警负责；恢复补写时样本集中出现，`IotDataWriteLatencyBudgetBurn` 可能触发，runbook 先核对存储是否刚恢复、积压是否在下降。
- 三条 `IotInfraTdengine*` 与 `IotDataWriteErrors`、`IotDataWriteLatencyHigh` 共同满足 TD-63，数据来自 taosKeeper（TD-61）；本机环境目前关闭了 taosKeeper，由 DA-9 开启。

**`IotDataReplayUnaccounted`** 按消费者比较，`for: 2m`。消费侧先由聚合规则 `consumer:iot_mq_replayed_messages:increase15m` 把各脚本池合并：

```promql
sum by (consumer) (increase(iot_mq_replayed_messages_total{consumer!~"processor-script-.+"}[15m]))
or
label_replace(
  sum(increase(iot_mq_replayed_messages_total{consumer=~"processor-script-.+"}[15m])),
  "consumer", "processor-script", "", "")
```

告警表达式：

```promql
round(consumer:iot_mq_replayed_messages:increase15m)
  > 1.05 * round(sum by (consumer) (increase(iot_data_dlq_replay_published_total[25h])))
or
(consumer:iot_mq_replayed_messages:increase15m > 0)
  unless on (consumer) sum by (consumer) (iot_data_dlq_replay_published_total)
```

- 发布侧取 25 小时，覆盖消费者因熔断暂停、在 EVENTS 的 24 小时保留期内才消费的情形；系数 1.05 吸收 `increase` 的外推误差；第二段覆盖不在重放登记表中的消费者。
- **限制**：25 小时内同一消费者有合法重放时，数量更少的伪造不会被发现；重放过上行死信时，`processor-script` 的预期数偏大，同样如此；data-api 在被抓取之前退出会丢失增量，可能误报，runbook 以重放审计核对。它是逐次审计之外的补充手段，不能代替审计。

### 15.3 SLO

规格为 `deploy/observability/slo/data.yaml`，窗口与燃烧率倍数同 P1 各服务，对应第 15.2 节的三条燃烧率告警。

| SLO | 目标（30 天） | SLI |
|---|---|---|
| 查询可用性：北向接口非 5xx 比例 | 99.9% | `grpc_server_handled_total{grpc_service=~"iot[.]data[.]v1[.].+"}`，错误为 Unknown、Internal、Unavailable、DataLoss、DeadlineExceeded |
| 最新值查询时延 < 100 ms | 99% | `iot_data_query_duration_seconds{query="latest"}` |
| 原始属性、设备日志、任务尝试和 OTA 流水查询时延 < 500 ms | 99% | `iot_data_query_duration_seconds` 的 `raw`、`device_log`、`job_log`、`ota_log` 按请求合计 |
| 聚合查询时延 < 2 s | 99% | `iot_data_query_duration_seconds{query="aggregate"}` |
| 写入时延：事件发布到落库 < 1 s（熔断时段计入） | 99% | `iot_data_writer_end_to_end_seconds{consumer="data-writer-tdengine"}` |

看板 `deploy/observability/grafana/dashboards/iot-data.json` 分为写入、schema 与路由、查询、死信四组。

## 16. 包结构

```text
services/data/
  cmd/data/main.go              serve / migrate / version
  conf/                         配置与校验
  server/                       装配：wire_writer.go、wire_api.go、迁移入口；wire_telemetry.go 含遥测日志的登记、读者、裁剪与维护
  internal/
    biz/
      ingest/                   解码结果 → 行；合并、分组、二分、prop_ext mid 派生
      cmdlog/                   revision 选择
      circuit/                  熔断状态机与消费者暂停门
      schema/                   StorageSchema 缓存 → 结构差异、schema_request 处理、结构登记与核对；属性目录
      route/                    periods 计算、选库、换档
      latest/                   最新值写入、回填队列与合并规则
      query/                    属性解析、数据范围快照与可见性解析的合并、租户名额、分页归并、多库合并与填充、窗口计算
      trace/                    全链路关联
      dlq/                      重放登记表、可重放判定、批量重放步骤
    data/
      migrations/               goose
      tdengine/                 写入与同语句合并、schema 执行、查询（只读句柄）
      valkey/  pg/  nats/       最新值；路由、请求、任务；DLQ 流访问
      client/                   iam、product、device
    service/                    gRPC handler、消费者与遥测日志读者的 handler、审计摘要
```

- `biz` 只依赖接口；TDengine、Valkey、NATS、PG 的类型不进入 `biz`（depguard）。
- `biz/ingest` 的输出是与驱动无关的「库、超级表、列、值」结构，由 `data/tdengine` 转为 `tdx.Batch`，便于对分组与合并规则做纯单元测试。

**依赖的共享库增强**（接口与验收见数据面契约第 16 节的对应任务）

| 库 | 增强 | 任务 |
|---|---|---|
| `pkg/mq` | 批量消费、Pause / Resume、Hold；`ConsumerAckFloor`（回填条件）；`DLQStats`、`DLQGet`、`DLQNext`、`DLQDelete`（死信接口与批量重放）；重放消息计数 `iot_mq_replayed_messages_total{consumer}` | T2-1 |
| `pkg/idgen` | `Derive`：关联上行报文与它拆出的事件（第 6.8 节） | T2-2 |
| `pkg/productclient` | 编译物模型缓存，用于属性目录（第 5.4 节） | T2-6 |
| `pkg/latest` | `Apply` 成批写入，逐条返回回填标记或错误，不可写时为 `ErrUnavailable`；`Probe` 探测可写；`Reader` 返回完整性 | T2-7 |
| `pkg/lro` | durable 默认名、实时推送 | T2-9 |
| `pkg/tdx` | 写会话按语句哈希固定；磁盘空间不足归入 `ErrUnavailable`；`ErrValueTooLong`；库清单常量表；懒连接；只读句柄 `Reader`；ctx 到期立即返回的 `QueryRows`；使用独立连接的 `ServerStatus`；`LAST` + `COLS` 与 `SUM(CAST(c AS DOUBLE))` 表达式、`WhereIn` 与非空条件 `WhereAnyNotNull`；区分表、列、库不存在的查询错误；读取超级表实际列与库内超级表清单；首页即按 (ts, mid) 排序；语句缓存指标 | T2-10 |
| `pkg/audit` | `Entry` 增加结果与失败原因，供第 10 节的失败记录使用 | T2-18 |

## 17. 测试策略

集成测试使用与生产相同权限的账号（TDengine 为 `SYSINFO 0`，PG 为 `data_app`）。

| 层 | 内容 |
|---|---|
| biz 单测（≥ 70%） | 分组、合并与列排序（含同 ts 后到覆盖）；二分定位的全部分支；`prop_ext` mid 测试向量；熔断状态机与暂停门（假时钟，多个原因交错；写入失败与查询成功交错时仍打开；探测成功而写入持续失败时间隔增长；Valkey 部分分片不可写）；`revision` 选择；换档的选库与生效延迟，含生效前再次换档：两个副本刷新时刻错开，写入的库都在 `periods` 中，重投写回同一个库；窗口偏移（正负时区、夏令时、1 s～366 d）；多库合并与填充（见查询集成）；租户名额：请求内并发不等待、语句真正结束后才释放；`TargetScope` 的每种数据范围；可见性解析的合并（同一租户只有 1 个在途；只合并 `TargetScope` 相同的排队请求；一个请求取消不影响同一次调用中的其他请求；解析已经发出后才到达的请求不使用它的结果；`RATE_LIMITED` 只重试一次）；归并分页不漏不重、每页至少前进一个时刻（含边界时刻、`prop_ext` 多版本、`page_size` 小于同一时刻的扩展属性个数）；可重放判定四种 `rule`；struct 最新值只含最近一次上报的字段；响应大小上限 |
| fuzz | 页令牌解码、属性路径解析、死信头解析、`dropped` 截断后仍是合法 JSON |
| 契约测试 | 重放登记表与 NATS 消费者登记表一致（`processor-script-{pool}` 按模式比对）；属性目录覆盖 `StorageSchema` 的全部列，用例含大写标识符、模块属性与同形的 struct 字段、已废弃的属性、跨版本新增过字段的已废弃 struct；proto 权限码与 iam 目录一致；`DataErrorReason` 的每个取值都有领域错误与英文模板，模板占位参数与 proto 注释中的 metadata 一致 |
| 写入与 schema 集成 | 每个超级表的写入、重投、乱序；加列、加宽期间并发写入新列与更长的值，无死信、无丢失；`data-dom-tsl` 进 DLQ 后仍能经写入补偿加宽；同一超级表上一条坏消息与多条合法新列消息同时补偿，互不影响；补偿的各种结局；TDengine 停机期间发布加宽，恢复后 DLQ 为空；两副本争抢 leader；注入一条模拟报文后，`prop_{pid}`、`event` 与 `iot:dp` 不变，`msg_log` 有一行 `simulated = true` 且能按 mid 查到 |
| `cmd_log` 集成 | 乱序 `revision`、死信重放。旧 leader 在预读后失去租约，写前复核必须拒绝。另在复核通过后注入在途旧写，核对修订倒退能被识别，待旧写排空后重放最新完整快照并再查两侧 |
| 最新值集成 | 各属性采样时间不同；FLUSHALL 后回填结果与之前一致，产品含大写标识符、模块属性、struct、扩展属性与已废弃的属性，换档之后、TDengine 补写期间各重复一次；采样时间超前 4 分钟的取值也能回填；取不到物模型时不写标记；TDengine 不可用时返回 `incomplete` |
| 故障集成 | 停止与冻结 adapter（含 `data-writer-cmdlog` 与探测）、把 TDengine 数据目录占到低于 `minimalDataDirGB` 10 分钟后释放（期间查询照常，回填持续成功）、停止 Valkey、写满 Valkey 5 分钟后释放内存、停止 PG 5 分钟并触发补偿、停止 product 5 分钟并重启 writer：检查熔断、NumDelivered 不增长、DLQ 为空、恢复后行数一致；查询 4 s 内返回 |
| 查询集成 | 多个属性以不同列集合交错上报：翻页没有空记录，一页即取完稀疏属性；各聚合函数的结果等于单独上报该属性时的结果；函数与属性类型的每种组合都断言结果字段（第 6.7 节），含合计溢出 int64 的 long 属性；已废弃的 array 与 struct 属性的历史；换档前后的写入与查询，含换档后产品还没有写入新库；新属性的 DDL 未完成时返回其余属性；RLS；按 mid 查全链路：没有报文记录（成功报文默认没有，或已过期）、批量报文拆出多个事件、事件时间早于接收时间数小时、数字 ID 应答（含透传）、满 60 s 窗口才写出的 `PUBLISH_REJECTED` 记录；设备以与指令相同的数字 `id` 上报属性时，查指令只返回应答报文，查该属性报文不返回指令；device 的每租户名额为 2 时，同一租户同时查询 10 台不同的设备全部成功；设备移出调用者的数据范围之后到达的查询返回 `DATA_DEVICE_NOT_FOUND` |
| 多库查询集成 | 同一组数据分写两个库与只写一个库，全部聚合函数 × 五种 `FillMode` 的结果相同（TWA 不比较上述有误差的窗口，第 6.7 节）；用例含换档窗口在一侧为空、换档时刻两侧都有连续空窗口、换档后没有上报的设备、换档后补报换档前的数据；一个副本停止刷新路由，跨过换档时刻 10 分钟后再写入，原始数据、聚合与全链路都能查到 |
| 租户隔离集成 | 一个租户以 10 个属性路径的慢聚合并发占满名额并连续超时：它占用的连接不超过 8 个，其他租户的查询照常，查询熔断不打开；查询池占满时探测仍然成功 |
| 读写隔离（ADR-0046 确认方式） | 对专用 adapter 逐项执行第 14 节表中的语句与接口，结果写成断言：DDL 与删除必须被拒绝；写入接口的现状也写成断言，升级 TDengine 或 taosAdapter 后行为变化时测试失败以便重新评估；执行 INSERT 与 STMT 写入后 `IotDataReaderAdapterWrite` 触发；经 schemaless 新建超级表、加列、加标签、加宽后，四类差异都被核对发现并触发 `IotDataSchemaDrift`；NetworkPolicy 双向：data-api 不能连接写入用实例，其他服务不能连接专用实例 |
| 结构核对 | 建表、加列、加宽与 leader 切换期间反复核对没有差异；产品已删除的超级表没有差异；含 `NCHAR` 列或标签的表按差异上报而不是核对失败；某个库读取失败时保留上一次的结果 |
| 越权矩阵 | 每个方法 ×（无权限、他租户、范围外、应用、代租户、平台用户、服务主体）（TEST-49）；设备查询另含「本部门及下级」且下级部门超过 50 个、「仅本人」、数据范围未指定；`tenant_viewer` 调用它能访问的全部方法，响应中不出现接入节点与设备来源地址 |
| 死信与批量重放 | 空库上第一次创建任务成功；每步之间与发布后提交前 kill 执行者，结果不重不漏；在 `Prepare` 之前、发布之后 `Apply` 之前取消，未计数的死信都保留；上界之外的新死信不处理；并发创建任务不超过 3 个；失败审计的结果与原因；`device-status`、`iam-audit` 与 `processor-script-{pool}` 的死信可以单条与批量重放；装配测试断言 `dlq_replay` 的 `TaskUpdate.name` 为 `dlqReplayTasks/{id}`，与 `GetDlqReplayTask` 的资源名相同（契约第 16.9 节） |
| 告警规则 | `promtool`：一条属性重放（两个消费者）、一条状态重放（三个消费者）、一条透传上行重放后转存 SCRIPT_RETRY、SCRIPT_RETRY 死信重放、批量重放、熔断后延迟消费、启动后第一次重放、PubAck 超时都不触发 `IotDataReplayUnaccounted`；绕过 data-api 发布到上行、脚本池或未登记消费者的重放消息触发 |
| e2e | 真机模拟器上报 → 最新值、原始数据、聚合；开启调试的产品按 mid 查全链路，默认产品只有异常报文有记录；下发指令 → 按指令 mid 查全链路；制造非法事件 → 查看、重放、丢弃 |
| 压测 | 1 万 msg/s 30 分钟与行计数（G1）；停机 30 分钟（G3）；写入负载下的查询时延与租户隔离（G6、G7）；200 产品 × 5 列集合的稳态与补写 |

## 18. 发布与回滚

**首次上线顺序**：

1. `iotctl` 建 TDengine 库与账号，配置专用 taosAdapter，执行读写隔离测试；
2. NATS、Valkey 授权与 PG 账号；iam 登记权限码与 data 的白名单，product 与 device 登记 data 的 kid；
3. `data migrate`；
4. 部署 data-writer，确认 schema leader 已建好固定超级表，且每个 EVENTS 分区上 `data-writer-tdengine`、`data-writer-latest`、`data-writer-cmdlog` 三个 durable 都已存在（`nats consumer ls EVENTS_{p}`）；
5. 放开 processor 与 command 向 EVENTS 发布。EVENTS 是 Interest 流，没有匹配 durable 的消息不保留，也不进 DLQ；`data-writer-cmdlog` 由另一个选主键的 leader 建立，固定超级表就绪不能说明它已存在。以后增加 EVENTS 的 durable 时，同样先建立 durable 再开始发布；
6. 满足第 14 节的上线条件后部署 data-api，apigw 登记后端与路由。

**滚动更新**：先 writer 后 api。新旧 writer 并存时选主组件只有一个活动实例；固定超级表的新列由新版本 leader 添加，旧版本写入时不列出新列，互不影响。

**回滚**：直接回退镜像。TDengine 只加列不删列，PG 迁移按 expand / contract，旧版本可以继续工作。回退到没有 `data-writer-cmdlog` 的版本时，须先恢复 `data-writer-tdengine` 的过滤并删除新 durable，否则 `cmd` 事件会一直保留在 EVENTS 中；步骤写入 runbook。

**runbook**：TDengine 停机、磁盘空间不足与 EVENTS 缓冲不足（第 13 节）、product 或补偿通道熔断、schema 请求卡住与失败、未知租户、死信处置、重放计数不一致时的审计核对、专用 adapter 出现写入、结构核对发现差异、outbox 积压与隔离记录的放回、查询与写入 SLO 燃烧、换档、停机超过 24 小时的数据缺口评估、TDengine 节点与磁盘、增加 EVENTS durable 的顺序。

## 19. 实现任务拆分

```mermaid
flowchart LR
  L["共享库：T2-1、T2-2、T2-6、T2-7、<br/>T2-9、T2-10、T2-18"] --> A1
  T17["T2-17 授权基线"] --> A1
  A1["DA-1 骨架、迁移、装配"] --> A2["DA-2 schema 管理器与路由"]
  A1 --> A4["DA-4 最新值写入与 Valkey 熔断"]
  A2 --> A3["DA-3 TDengine 写入与熔断"]
  A3 --> A5["DA-5 cmd_log 与 trace"]
  A2 --> A6["DA-6 属性与流水查询"]
  A6 --> A7["DA-7 聚合与全链路"]
  A1 --> A8["DA-8 死信与批量重放"]
  A3 --> A11["DA-11 最新值回填"]
  A4 --> A11
  A6 --> A11
  A5 --> A9["DA-9 部署、观测、e2e"]
  A7 --> A9
  A8 --> A9
  A11 --> A9
  EXT["已部署的 connector、processor、<br/>scheduler、command，SDK-4"] --> A9
  A9 --> A10["DA-10 压测与混沌验收"]
  SIM["SIM-6 压测环境"] --> A10
```

| 任务 | 内容 | 验收 |
|---|---|---|
| DA-1 | 模块、`conf`、两个单元的装配、PG 迁移、健康检查、NATS / Valkey / PG 账号；领域错误与 11 个 reason 的英文模板（ERR-41、ERR-42）；各消费者共用的熔断状态机与暂停门（`biz/circuit`） | `GOWORK=off` 构建；迁移集成测试；TDengine 停止时 writer 能启动；生产配置同时启用两个单元被拒；服务主体调用任何方法都被拒；错误原因与英文模板的契约测试 |
| DA-2 | leader 执行的 schema 管理器、`data-dom-tsl`、`schema_request`、DDL 审计、结构登记与结构核对、`data-dom-tenant` 与对账；两个单元共用的路由读取与选库、存储 schema 缓存与属性目录 | G5 的功能部分（加列与加宽）；两副本下 DDL 只由 leader 执行；第 6.5 节各种结局；第 17 节结构核对用例；换档生效前后各副本选库一致，生效前再次换档不丢段；属性目录的契约测试；实测单表的行长、`VARCHAR` 与列数上限（product Q10），确认平台预算在其范围内 |
| DA-3 | `data-writer-tdengine`、分组与同语句合并、二分、TDengine / product / 补偿通道熔断 | G4；停止与冻结 adapter、磁盘空间不足、停止 product 与 PG 的故障用例；NumDelivered 不随 10 次开合增长 |
| DA-4 | `data-writer-latest`、Valkey 熔断 | 停止与写满 Valkey 各 5 分钟，无死信，恢复后补写完成；`simulated` 不写入 |
| DA-5 | `data-writer-cmdlog`、`data-writer-trace` | `revision` 乱序、重放、leader 切换（含预读之后失去租约）后与来源一致；`dropped` 截断；模拟报文写入 `msg_log` |
| DA-6 | 只读句柄、租户名额与查询熔断、可见性与数据范围快照、最新值与全部列表接口；最新值查询语句与表结构尚未就绪的处理（回填与聚合复用） | G8 的查询部分；分页不漏不重且总能前进；adapter 冻结时 4 s 内返回；`incomplete`；名额限制与独立探测的单元及集成用例 |
| DA-7 | 聚合、多库合并、填充、按 mid 查全链路（依赖 T2-2） | 第 17 节查询集成的聚合与全链路用例、多库查询、租户隔离 |
| DA-8 | 死信接口、重放登记表、重放计数、批量重放任务、任务配额 | G8 的死信部分；G10；第 17 节死信与批量重放用例；空库上第一次创建成功，3 个任务进行中时第 4 个返回 `QUOTA_EXCEEDED` |
| DA-9 | compose 与 Helm（两个工作负载，第 4.2 节）、专用 adapter、开启 taosKeeper、读写隔离测试、抓取任务、看板、告警、SLO、runbook、apigw 与 iam 登记、e2e | 第 17 节 e2e 通过；G9；`promtool` 规则测试；`make lint-helm`，且 `test/helm` 断言两个工作负载的凭据字段、网络放行与扩缩方式各自独立；两个单元的指标都能抓取到；第 17 节读写隔离用例全部通过，含告警触发与 NetworkPolicy 双向 |
| DA-10 | 压测与混沌 | G1、G2、G3、G5、G6、G7；200 产品 × 5 列集合的稳态与补写；结果写入改动记录 |
| DA-11 | 最新值回填：回填队列、AckFloor 条件、属性还原、标记 | 第 17 节最新值集成的回填用例 |

- DA-9 的部署、告警与读写隔离测试不等待其他 P2 服务，e2e 与 G9 需要图中列出的服务和设备端（[device-sdk 设计](device-sdk.md)的 SDK-4）。
- DA-10 使用 device-sdk 设计的 SIM-6 交付的压测环境与场景。
- 各任务对共享代码、配置、部署文件与本机环境文档的修改见附录 C。

DA-1 完成后，DA-2、DA-4、DA-8 可以并行；DA-2 完成后，DA-3 与 DA-6 可以并行。同时进行的任务修改的包互不重叠，例外是 `data/tdengine`（DA-3 改写入、DA-6 改查询）与 `data/valkey`（DA-4 改写入、DA-6 改读取），各改不同的文件；`server` 的装配按单元分文件。

## 20. 开放问题

| 编号 | 问题 | 建议 | 决定方 |
|---|---|---|---|
| Q1 | 死信资源名使用流序号而不是 UUID | 已决定：使用流序号，作为受控例外登记在 API-13。DLQ 重建后序号会变，但死信本身也随之消失 | 仓库所有者（0123） |
| Q2 | 查询超时 4 s 受 apigw 的 5 s 限制，长时间范围的聚合可能超时 | P2 接受，提示缩小范围或加大窗口；P3 由降采样与异步导出解决 | 架构组 |

## 21. 评审记录

尚未评审。

## 附录 A 遗留事项

**承接的事项**

| 来源 | 结论 |
|---|---|
| P-N-5、0099 `data-dom-tsl` MaxDeliver、DDL 执行方 | 第 5.4、6.5 节：leader 执行，MaxDeliver 12；DDL 审计含 `first_version` |
| product Q3（档位粒度） | 租户级，第 5.3、6.11 节 |
| product Q9（`prop_ext` 主键） | 第 8.1 节的派生规则 |
| product Q10（行长、`VARCHAR`、列数的实际上限） | DA-2 实测；上限更宽时也不放宽平台预算 |
| P-N-17（`cmd_log` 宽度与 `revision`） | 第 6.3、8.1 节 |
| L-23 / TD-55 | 第 14 节、ADR-0046 |
| L-51（语句缓存、taosWS 超时、吞吐复测） | 语句缓存与超时已实测（第 12 节、D8）；完整链路的吞吐由 DA-10 复测，生产规格由 P5 复测 |
| MQ-59、MQ-60、重放滥用、iam 审计重放 | 第 5.6、6.9、6.10 节；`audit.>` 的死信按同一登记表重放 |
| D-N-21（状态事件发布权） | data-api 可以重放 `device-status` 的死信，验收见第 17 节；MQ-19 的前四项 core 广播 subject 不可发布，由 `deploy/compose/smoke.sh` 的现有检查覆盖 |
| iam N-13（服务主体严格模式） | 第 14 节，DA-1 |
| X-6（EVENTS 缓冲告警的处置） | 第 13 节 |
| TD-23 | D7 |

**本设计新增**

| 编号 | 事项 | 承接 |
|---|---|---|
| DT-N-1 | 设备、产品、租户删除后清理子表与最新值；清理前向编排方（设备为 device，产品为 product，租户为 iam）核实；删除超级表时先删表、再删它的结构登记 | P4，见[清理与注销](p4-purge.md)第 6 节 |
| DT-N-2 | 导出、降采样、状态分析 | P3 |
| DT-N-3 | 不改变结构的 schemaless 写入检测不到（ADR-0046）；关注上游版本是否支持按接口关闭 | P5 |
| DT-N-4 | 生产规格下的写入会话数、副本数与 EVENTS 容量 | P5 |
| DT-N-5 | 专属库 | 有需求时 |

## 附录 B 共享契约与规范中的对应条款

| 文档 | 与本设计对应的内容 |
|---|---|
| 数据面契约 §5.14、§6.2、§6.4、§10.2、§11.1、§13.2 | `cmd` 事件由独立 durable `data-writer-cmdlog` 消费，选主键 `cmdlog.data`（D2、第 6.3 节） |
| 数据面契约 §9.1、§12.5、§16.7 | `iot:dp:*` 的保留字段 `@backfilled` 与探测键，`pkg/latest` 的接口（D6、第 6.4 节） |
| 数据面契约 §6.4、§12.1、§12.5 | 各熔断打开时暂停拉取的消费者与恢复行为（D3、第 6.2、6.4、6.5 节） |
| 数据面契约 §10.2、§11.3，TD-54、TD-55 | 专用 taosAdapter 的读写边界（第 14 节） |
| 数据面契约 §10.2、§13.2，TD-35 | 写会话按语句固定、`max_stmts_per_conn` 的口径与恢复补写速率（D11、第 12 节） |
| 数据面契约 §8.1、§11.4 | data-writer 调用 `product.ResolveThingModel`（第 5.4 节）；data-api 不调用 iam `ExpandDepartments`，`TargetScope` 由主体直接构造（第 6.6 节） |
| 数据面契约 §16.1、§16.7、§16.10、§16.18 | 共享库任务 T2-1、T2-7、T2-10、T2-18 的接口与验收（第 16 节） |
| [NATS 规范](../standards/messaging-nats.md) MQ-32、MQ-59、MQ-60、MQ-64、MQ-72 与消费者登记表 | 消费者与幂等手段、死信重放与重放计数、NATS 授权（第 5.6、6.9、10 节） |
| [TDengine 规范](../standards/database-tdengine.md) TD-13、TD-25、TD-27、TD-28、TD-36、TD-38、TD-43、TD-44、TD-47、TD-59、TD-61、TD-63 | 超级表列、`revision` 的串行、DDL 执行方与写入补偿、错误分类、查询保护与填充、最新值回填、监控（第 6、8.1、15 节） |
| [可观测性规范](../standards/observability.md)第 2.3、6.2 节 | 指标、告警与 SLO（第 15 节） |
| [API 规范](../standards/api-design.md) API-13、[安全规范](../standards/security.md) SEC-55 | 死信资源 ID 的例外（D10）；data-api 的剩余风险（第 14 节） |
| [iam 设计](iam.md) §9.2、§9.5、§11，[apigw 设计](apigw.md) §8.2 | 权限目录、角色模板与菜单，内部接口白名单；后端 `data` 与 18 条路由（第 9 节） |

## 附录 C 随实现任务登记的共享配置与代码

### C.1 T2-10：库清单

`apps/iotctl/internal/tdinit/tdinit.go` 的 `specs` 改为引用 `pkg/tdx` 的库清单常量表（TD-06），建库参数不变。

### C.2 DA-1：模块与英文消息模板

- `go.work` 增加 `./services/data`；archcheck 按 `services/*` 规则校验，不需要新增矩阵行。
- 以下英文模板在 `service.RegisterMessages` 中注册，占位参数取 `api/proto/iot/data/v1/errors.proto` 注释中的 metadata（ERR-41、ERR-42）：

  | reason | 英文模板 |
  |---|---|
  | `DATA_DEVICE_NOT_FOUND` | `Device not found: {devices}` |
  | `DATA_PROPERTY_NOT_FOUND` | `Property not found in the product's thing model: {property_ids}` |
  | `DATA_AGGREGATION_UNSUPPORTED` | `Property {property_path} does not support the requested aggregation or fill mode` |
  | `DATA_QUERY_RANGE_EXCEEDED` | `The start time is earlier than the retention period; the earliest available time is {earliest_time}` |
  | `DATA_QUERY_POINTS_EXCEEDED` | `The query requests {requested} points, exceeding the limit of {limit}; narrow the time range or increase the interval` |
  | `DATA_RESPONSE_SIZE_EXCEEDED` | `The response exceeds {limit_bytes} bytes; request fewer devices or properties` |
  | `MESSAGE_TRACE_NOT_FOUND` | `Message trace not found` |
  | `DLQ_MESSAGE_NOT_FOUND` | `Dead-letter message not found` |
  | `DLQ_MESSAGE_NOT_REPLAYABLE` | `The dead-letter message cannot be replayed ({rule})` |
  | `DLQ_REPLAY_TASK_NOT_FOUND` | `Dead-letter replay task not found` |
  | `DLQ_REPLAY_TASK_FINISHED` | `The task has finished ({state}) and cannot be canceled` |

### C.3 DA-9：iam 与 apigw 的代码

| 文件 | 修改 |
|---|---|
| `services/iam/conf/conf.go` | `Internal.Callers` 默认值中 `data` 一项为 `[iam:tenantState:read, iam:rolePermission:resolve]`，与 [iam 设计](iam.md) §11 一致，`conf_test.go` 同步；`configs/iam.yaml` 沿用代码默认值，`datadev1` 已登记，不需要修改 |
| `services/iam/internal/data/catalog/role_templates.yaml`、`menus.yaml` | 按 [iam 设计](iam.md) §9.5 登记第 9.2 节的角色模板与两组菜单（「数据查询」`data`、「平台运维」`platform-ops`）；`catalog_version` 递增并登记新摘要 |
| `services/iam/internal/data/catalog/catalog_test.go` | `catalogPackages` 追加 `iot.data.v1` 并空导入其生成代码；「任何普通租户模板都不匹配平台专用权限码」的单测覆盖 `data:dlqMessage:*` 与 `data:dlqReplayTask:*` |
| `services/apigw/server/backends.go`、`configs/apigw.yaml` | 后端登记表与 `backends` 增加 `data`：`dns:///data-api:9000`，受众 `iot-internal`，服务为 `iot.data.v1` 的 `PropertyService`、`DeviceLogService`、`MessageTraceService`、`DlqMessageService`、`DlqReplayTaskService` |

缺少新增权限的租户自定义管理角色，不能再授予 `tenant_admin`、`tenant_viewer`（iam 设计 §9.5 说明的预期行为），须写入发布说明。

### C.4 DA-9：本机环境文档

文件为 `docs/ops/local-environment.md`。NATS 与 Valkey 用户由 T2-17 建立。

- 第 5 节端口表增加三行：

  ```markdown
  | tdengine-reader-adapter | 6051 | `IOT_TDENGINE_READER_PORT` | 6041 | `IOT_BIND_ADDR` | data-api 专用 taosAdapter，只放行 SELECT 开头的语句，关闭协议插件，开启 SQL 与 STMT 日志（TD-55） |
  | data-api | 19014 / 19114 | `IOT_DATA_API_GRPC_PORT` / `IOT_DATA_API_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | gRPC（北向经 apigw）/ 管理端口（`/metrics`、`/readyz`）；没有业务 HTTP 端口 |
  | data-writer | 19115 | `IOT_DATA_WRITER_ADMIN_PORT` | 9090 | 固定 127.0.0.1 | 管理端口（`/metrics`、`/readyz`）；没有 gRPC 与业务 HTTP 端口 |
  ```

- 第 6 节增加 data 的凭据小节：

  | 凭据 | data-writer | data-api |
  |---|---|---|
  | PostgreSQL | `data_app` | `data_app`、`data_platform` |
  | NATS | `IOT_NATS_DATA_WRITER_PASSWORD`（T2-17 建立） | `IOT_NATS_DATA_API_PASSWORD`（已有） |
  | Valkey | `IOT_VALKEY_DATA_WRITER_PASSWORD`（已有） | `IOT_VALKEY_DATA_API_PASSWORD`（T2-17 建立） |
  | TDengine | `IOT_TDENGINE_WRITER_PASSWORD`（已有） | `IOT_TDENGINE_READER_PASSWORD`（已有） |
  | 服务令牌私钥 | `datadev1`（已有） | `datadev1`（已有） |
  | 其他 | — | `apigwdev1` 公钥；`IOT_DATA_PAGINATION_KEY` |

  迁移作业 `data-migrate` 只用 `data_migrator`。
- 第 6.4 节 `iot_reader` 一行的说明改为「data-api 查询，经 `tdengine-reader-adapter`；`SYSINFO 0`」。
- TDengine 的服务说明：容器开启 taosKeeper，Prometheus 抓取 `tdengine:6043`。

### C.5 DA-9：compose、`.env.example` 与 Makefile

- `deploy/compose/.env.example` 增加 `IOT_TDENGINE_READER_PORT=6051`、`IOT_DATA_API_GRPC_PORT=19014`、`IOT_DATA_API_ADMIN_PORT=19114`、`IOT_DATA_WRITER_ADMIN_PORT=19115`、`IOT_DATA_PAGINATION_KEY`。
- 新增 `configs/data.yaml`。
- `deploy/compose/docker-compose.yaml`：
  - 一次性服务 `data-migrate`，与 `tdengine-db-init`（iotctl 镜像，执行 `iotctl tdengine init` 建库）。建库目前只在 `make seed` 中执行，data-writer 启动时库须已存在。
  - 服务 `data-writer`、`data-api` 使用同一镜像 `starling/data` 与同一份 `configs/data.yaml`，以 `IOT_DATA_UNITS=writer`、`IOT_DATA_UNITS=api` 区分；NATS、Valkey、TDengine 的用户名与 TDengine 端点以环境变量给出，凭据只挂载 C.4 表中自己的一列。
  - 两个服务都为 `read_only`、`cap_drop: [ALL]`、`no-new-privileges`、`cpus: 2`、`mem_limit: 1g`、`GOMEMLIMIT=800MiB`、`stop_grace_period: 50s`；`depends_on` data-migrate、nats-init、valkey、tdengine-db-init、tdengine-init、iam、product，data-api 另依赖 device 与 `tdengine-reader-adapter`。压测时各 2 个副本。
  - 服务 `tdengine-reader-adapter`（taosAdapter，拒绝规则、插件与日志配置见第 14 节）。
  - `tdengine` 服务去掉 `TAOS_DISABLE_KEEPER`，开启 taosKeeper。
- `Makefile`：
  - `DEMO_IMAGES` 增加 `data`。
  - `COMPOSE_SECRET_VARS` 增加 C.4 表中 data 的口令变量与 `data_pagination_key=IOT_DATA_PAGINATION_KEY`。其中 `IOT_NATS_DATA_API_PASSWORD` 不在 `.env` 中，由 `env` 目标在生成 `nats-data-api.env` 时一并写出同值的 secret 文件 `nats_data_api_password`。
  - `IOT_E2E_HTTP_CHECKS` 增加：

    ```text
    data-writer=http://$$h:$${IOT_DATA_WRITER_ADMIN_PORT}/readyz,data-api=http://$$h:$${IOT_DATA_API_ADMIN_PORT}/readyz
    ```

### C.6 DA-9：Prometheus 与告警

`deploy/observability/prometheus/prometheus.yaml` 按服务逐个列出抓取任务，缺少下面两个任务时没有 `iot_data_*` 指标，data 的告警与 SLO 不会生效：

```yaml
  - job_name: data-writer
    scrape_protocols: [OpenMetricsText1.0.0, OpenMetricsText0.0.1, PrometheusText0.0.4]
    dns_sd_configs:
      - names: [data-writer]
        type: A
        port: 9090
        refresh_interval: 15s
    relabel_configs:
      - source_labels: [__meta_dns_name]
        target_label: service

  - job_name: data-api
    scrape_protocols: [OpenMetricsText1.0.0, OpenMetricsText0.0.1, PrometheusText0.0.4]
    dns_sd_configs:
      - names: [data-api]
        type: A
        port: 9090
        refresh_interval: 15s
    relabel_configs:
      - source_labels: [__meta_dns_name]
        target_label: service
```

- `tdengine-adapter` 任务的目标增加 `tdengine-reader-adapter:6041`；增加 taosKeeper 的抓取目标 `tdengine:6043`（路径 `/metrics`）。
- 新增 `deploy/observability/prometheus/rules/data.rules.yaml` 及规则测试、`deploy/observability/slo/data.yaml` 与看板 `iot-data.json`，内容见第 15 节；规则测试覆盖 `IotDataOutboxLagHigh` 与 `IotDataOutboxQuarantined` 的触发与恢复。
- 通用死信告警排除 data 的消费者，与 `IotDataWriterDlq`、`IotDataTslDeadLetter` 同时修改：`rules/mq.rules.yaml` 中 `IotMqDlqMessages`（warning）的 `consumer=~"iam-audit|apigw-dom-.*|device-.*"` 改为 `consumer=~"iam-audit|apigw-dom-.*|device-.*|data-writer-tdengine|data-writer-cmdlog|data-writer-latest|data-dom-.*|data-task-.*"`，其他服务已增加的取值保留。`docs/ops/runbooks/mq/iot-mq-dlq-messages.md` 中的同一表达式一并修改；`rules/tests/mq.rules.test.yaml` 增加 data 的死信只触发 `IotDataWriterDlq` 的用例。

### C.7 DA-9：iotctl

`IotDataOutboxQuarantined` 的处置依赖 `iotctl outbox requeue --service data`。服务名白名单、参数说明与手册的修改位置见 [command 设计](command.md)附录 C.9，由先开工的一方一次加入全部 P2 服务，或逐个追加。runbook 为 `docs/ops/runbooks/data/iot-data-outbox-quarantined.md`。

### C.8 DA-9：Helm

目录为 `deploy/helm/starling`。模板目前以一个名称同时表示服务与工作负载；data 有两个工作负载，因此在 `_helpers.tpl` 增加由工作负载名得到服务名的函数（`data-writer`、`data-api` → `data`，其余不变），镜像、环境变量前缀、配置文件名与 `keyIDs` 取服务名，其余取工作负载名：

| 文件 | 修改 |
|---|---|
| `templates/_helpers.tpl` | 上述函数；`starling.image` 取 `image.digests.data`。`starling.fields` 按工作负载名给出：两者都有 `APP__DEV_SECRET_SHA256`、`NATS__PASSWORD`、`CACHE__PASSWORD`、`TDENGINE__PASSWORD`、`DB__PASSWORD`、`SERVICE_TOKEN__KEYS__<data kid>__PRIVATE_KEY`；data-api 另有 `DB_PLATFORM__PASSWORD`、`PAGINATION__KEY`、`PRINCIPAL_TOKEN__KEYS__<apigw kid>__PUBLIC_KEY`；都没有 `KMS__TRANSIT__TOKEN`。`$issuers` 增加 `"data-api" (list "apigw")`，iam、product、device 的列表已含 `data` |
| `templates/_pod.tpl` | 环境变量前缀 `IOT_DATA_`、配置文件 `data.yaml`；两个工作负载各设 `IOT_DATA_UNITS`；data-writer 没有 gRPC 端口；资源为 2 核、1 GiB，`GOMEMLIMIT=800MiB`。按工作负载覆盖资源与 processor、push、script 的登记是同一处修改 |
| `templates/services.yaml`、`external-secrets.yaml` | 清单增加 `data-writer`、`data-api`，各自一个 Deployment、Service、PDB、ServiceMonitor 与 ExternalSecret（远端路径 `<prefix>/data-writer/serve`、`<prefix>/data-api/serve`）；迁移访问层只生成 `data` 一份（`<prefix>/data/migrate`）。data-writer 不生成 HPA，改为 KEDA `ScaledObject`：2～4 副本，触发器为 `data-writer-tdengine` 与 `data-writer-latest` 的积压；data-api 用 HPA，CPU 70%，2～4 副本 |
| `templates/migrate.yaml` | 清单增加 `data`，只有一个迁移作业，凭据为 `MIGRATE__PASSWORD` |
| `templates/network.yaml` | `$calls`：`apigw` 的列表增加 `data-api`；增加 `"data-writer" (list "iam" "product")`、`"data-api" (list "iam" "product" "device")`。`$deps` 增加 `"data-writer" (list "pool" "valkey" "tdengineWriter")`、`"data-api" (list "pool" "valkey" "tdengineReader")`，data-api 不放行写入用实例。迁移访问层以 `data` 生成，只放行 PostgreSQL |
| `values.yaml`、`values.schema.json` | `peers.tdengineWriter`、`peers.tdengineReader`（端口 6041）；`image.digests.data`；按工作负载覆盖的资源与副本上限；`keyIDs.data` 已有 |
| `README.md`、`test/helm` | 工作负载表与服务、迁移作业数量；断言两个工作负载的凭据字段、NetworkPolicy 与扩缩方式各自独立，data-writer 不接受 apigw 的入站；data-api 不能访问写入用 taosAdapter，其他工作负载不能访问专用 taosAdapter（ADR-0046） |

`starling.selector` 的 `app.kubernetes.io/name` 取工作负载名，迁移作业取 `data`；ServiceMonitor 的 `service` 标签取工作负载名，与 C.6 的抓取任务一致。
