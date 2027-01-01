# TDengine 时序库规范

本规范约束平台对 TDengine 的全部使用方式，适用于 data 服务（writer、api 两个部署单元）、`pkg/tdx`、`iotctl` 中的 TDengine 脚本，以及物模型发布时的行长预算校验。

- 上位约定：[AGENTS.md](../../AGENTS.md) §6；与本规范冲突时以 AGENTS.md 为准。
- 相关决策：[ADR-0005 TDengine 作为时序存储](../adr/0005-tdengine-time-series-storage.md)、[ADR-0008 存储提交点与幂等](../adr/0008-storage-commit-points-and-idempotency.md)、[ADR-0010 UUIDv7 标识符](../adr/0010-uuidv7-identifiers.md)、[ADR-0019 TDengine STMT2 技术验证④](../adr/0019-tdengine-stmt2-verification.md)（本规范中标注「实测」的结论均出自该 ADR）。
- 设计依据：[总体设计](../architecture/platform-design.md) §3、§5.3、§5.5、§5.8、§7.5、§9、§12。
- 相关规范：[NATS 消息规范](messaging-nats.md)、[PostgreSQL 规范](database-postgresql.md)、[安全规范](security.md)、[可观测性规范](observability.md)、[测试规范](testing.md)。

## 1. 约定与门禁

- **必须** / **禁止**：违反即阻断合并；**推荐**：默认遵守，偏离时在改动记录中写明理由。
- 每条规则带编号 `TD-NN`，评审意见直接引用编号。`pkg/tdx` 的函数名均为示意，以其 godoc 为准。
- 文中 SQL 的 `?` 表示由 `pkg/tdx` 绑定或安全转义的参数。

| 检查项 | 工具 / 门禁 |
|---|---|
| 查询三要素（时间范围、`tenant_id`、LIMIT） | `pkg/tdx` 查询构造器强制，缺任一要素即拒绝生成语句；data-api 单元测试覆盖 |
| DDL 只由 schema 管理器执行 | 只读句柄 + 专用 taosAdapter 的拒绝规则 + NetworkPolicy + 代码评审（TD-55） |
| 行长与列数预算 | 物模型发布校验（`protocol` 模块的 TSL 校验器，单元测试 + fuzz） |
| 写入幂等、自动建表、加列 | 集成测试（testcontainers，`make test-integration`）+ P0 技术验证 ④ |
| 命名、标签、类型映射 | 代码评审（第 14 节速查表） |

## 2. 访问边界与版本

- **TD-01 必须**：data 服务是 TDengine 的唯一访问方。其他服务需要写入时发事件（例如 command 经 outbox 把指令流水发布到 `iot.evt.{p}.cmd.{tenant}.{pid}`（`DeviceEvent` COMMAND，ce-type `iot.command.command.state_changed.v1`），由 data-writer 归档到 `cmd_log`）；需要读取时调用 data 的 gRPC 接口。rule 的 SQL 周期聚合规则、asset 的计算指标同样经 data 执行受限查询，由 data 强制注入租户条件和限额。测试工具的受控例外见 TD-54。
- **TD-02 必须**：版本固定到 3.4.x 的具体补丁版本：开发环境镜像为 `tdengine/tsdb:3.4.3.9`，生产使用经验证的同一补丁版本（不低于 3.4.2.8，流计算崩溃问题在该版本修复）。禁止使用 `latest` 等浮动标签。
- **TD-03 必须**：Go 驱动使用 `taosdata/driver-go` v3 的纯 WebSocket 实现：写入用 `ws/unified`（STMT2），查询用 `taosWS`；保持 `CGO_ENABLED=0`。
- **TD-04 必须**：升级按以下顺序执行：阅读发布说明，确认是否需要全集群停机 → 在预发环境演练升级与回滚 → 停机型升级安排在维护窗口 → 升级后确认 data-writer 积压回落、抽样核对写入完整性。维护窗口必须明显短于 EVENTS 流的实际缓冲时长（MaxAge 24h，以 MaxBytes 折算的有效缓冲时长为准，见 [NATS 消息规范](messaging-nats.md)），建议不超过 4 小时。
- **TD-05 必须**：版本变更（包括补丁升级）写改动记录；出现行为差异时补写 ADR。

## 3. 库设计

- **TD-06 必须**：按保留档位分库，多租户共享，库清单固定如下；新增库须改动记录与评审。

| 库 | 内容 | KEEP | 选项 |
|---|---|---|---|
| `iot_d30` / `iot_d90` / `iot_d365` / `iot_d1095` | 设备数据：属性、扩展属性、事件、状态、指令 / Job / OTA 流水；按租户套餐路由 | 30d / 90d / 365d / 1095d | `CACHEMODEL 'both'` |
| `iot_trace` | 报文日志 `msg_log`、连接日志 `conn_log` | 15d | `DURATION 1d` |
| `iot_ops` | 规则执行记录 `rule_exec`、计量 `usage` | 400d | — |
| `iot_rollup` | P3 小时与日降采样 | 默认 KEEP 3650d | — |

库清单（名称、档位、KEEP、DURATION）在 `pkg/tdx` 中以常量表定义一份，`iotctl` 建库、data 的过期过滤与查询范围校验都引用它。业务账号以 `SYSINFO 0` 创建，读不到库的 KEEP，不得依赖运行时查询。

- **TD-07 必须**：所有库使用 `PRECISION 'ms'`；生产 `REPLICA 3`，开发环境单节点为 1，由 `iotctl` 按环境参数化。设备数据库开启 `CACHEMODEL 'both'`（最新值缓存，可用于重建 Valkey 最新值）。短保留期的库相应调小 `DURATION`，满足 3.x 对 `KEEP` 与 `DURATION` 的约束（KEEP 不小于 DURATION 的 3 倍）。
- **TD-08 必须**：`VGROUPS` 在建库时按「dnode 数 × 单 dnode 核数」初估，并以压测校准；`CACHESIZE` 按子表数和最新值缓存的需要估算；`WAL_LEVEL` 取 2（实测与 1 的吞吐差异在噪声范围内，ADR-0019），`WAL_FSYNC_PERIOD` 保持 TDengine 默认值 3000ms：已确认数据的持久性由生产 `REPLICA 3` 跨故障域（不同节点与机架）保证，多数副本同时掉电时可能丢失最近一个 fsync 周期内已确认的数据，单副本环境不提供掉电零丢失（P2 的 kill -9 验收不覆盖掉电）。P5 在生产规格磁盘上复测 WAL 级别，并测量 `WAL_FSYNC_PERIOD=0` 的吞吐代价。这些参数建库后调整代价很高，必须在上线前确定。社区版不支持 `COMPACT DATABASE`，空间回收依赖 KEEP 过期与按档位分库。
- **TD-09 必须**：库参数以版本化脚本管理，由 `iotctl` 执行；脚本与执行结果写入改动记录。
- **TD-10 必须**：租户按套餐路由到档位库，路由表由 data 服务维护（存 PostgreSQL）并缓存。大客户可开专属库（命名建议 `iot_t<租户短码>_d<天数>`，以 data 服务设计文档为准）。租户换档后新数据写入新库，旧库数据按原 KEEP 自然过期；过渡期内由 data-api 按时间段路由到多个库并合并结果。
- **TD-11 禁止**：为每个租户建库（专属库除外）或为每个设备建库。

```sql
-- 由 iotctl 执行的版本化脚本（示意；VGROUPS 以压测结果为准）
CREATE DATABASE IF NOT EXISTS iot_d90
    KEEP 90d DURATION 10d REPLICA 3 PRECISION 'ms' CACHEMODEL 'both' VGROUPS 48;

CREATE DATABASE IF NOT EXISTS iot_trace
    KEEP 15d DURATION 1d REPLICA 3 PRECISION 'ms';
```

## 4. 超级表、子表与列

- **TD-12 必须**：超级表、列、标签名一律小写 snake_case。TDengine 标识符大小写不敏感（未加反引号时转为小写），因此物模型标识符映射为列名时统一转小写，物模型发布时拒绝转小写后发生冲突的标识符。
- **TD-13 必须**：超级表清单固定如下（标注「建议」的项设计文档未规定，以 data 服务设计文档为准）；新增超级表须改动记录与评审。

| 超级表 | 所在库 | 子表前缀 | 子表粒度 | 主键 | 内容 |
|---|---|---|---|---|---|
| `prop_{pid}` | `iot_d*` | `p_` | 每设备 | `ts` | 每个产品一张，每个属性一列 |
| `rprop_{pid}` | `iot_d*` | `rp_` | 每设备 | `(ts, mid)` | P3 合格数值镜像。原 PROPERTY 的 mid、receive_time、source_partition、source_seq 与稀疏数值列。沿用原路由与三标签 |
| `prop_ext` | `iot_d*` | `px_` | 每设备 | `(ts, mid)` | 超长或数组属性：`prop_id`、`value` |
| `event` | `iot_d*` | `ev_` | 每设备 | `(ts, mid)` | `event_id`、`event_type`、`params`（JSON 文本） |
| `status_log` | `iot_d*` | `st_` | 每设备 | `(ts, mid)` | 上下线与状态变化 |
| `cmd_log` | `iot_d*` | `cmd_` | 每设备 | `(ts, mid)` | 指令流水 |
| `device_log` | `iot_d*` | `dlog_` | 每设备 | `(ts, mid)` | 设备日志，每条一行 |
| `job_log` | `iot_d*` | `job_` | 每设备 | `(ts, mid)` | Job 执行流水 |
| `ota_log` | `iot_d*` | `ota_` | 每设备 | `(ts, mid)` | OTA 流水 |
| `msg_log` | `iot_trace` | `msg_` | 每设备 | `(ts, mid)` | 报文元数据，默认只有异常与模拟报文，产品开启调试时为全部报文（ADR-0054）；产品开启调试或出错时附 payload（不超过 16KB）；被丢弃数据点的 JSON 数组 `dropped VARCHAR(16000)`（规则见 `docs/design/data-plane.md` §10.2） |
| `conn_log` | `iot_trace` | `conn_` | 每设备 | `(ts, mid)` | 连接日志 |
| `rule_exec` | `iot_ops` | `rx_` | 每规则 | `(ts, mid)` | 记录时间与记录 ID，标签 `tenant_id,rule_id`。不可变修订另存 `wire_digest` |
| `rollup_1h` | `iot_rollup` | `rh_` | 每设备 | `(ts, mid)` | P3 小时窗口起点与批内确定 ID，设备三标签 |
| `rollup_1d` | `iot_rollup` | `rd_` | 每设备 | `(ts, mid)` | P3 日窗口起点与批内确定 ID，设备三标签 |
| `usage` | `iot_ops` | `u_` | 每租户 | `(ts, writer_id)` | 计量，`ts` 取整到分钟 |
| `asset_metric_{typeId}` | 租户档位库（建议） | `am_` | 每资产 | `ts` | 资产计算指标 |

设备与追踪表的写入来源见 [P2 数据面共享契约](../design/data-plane.md) §10.2 和 [P4 数据面](../design/p4-dataplane.md) §8～9。

| 超级表 | 来源事件或消息 | 写入的 consumer | 说明 |
|---|---|---|---|
| `prop_{pid}`、`prop_ext` | `DeviceEvent` PROPERTY（`iot.evt.{p}.prop.…`） | `data-writer-tdengine` | `StorageSchema.ext_properties` 中的属性写 `prop_ext`，其余写 `prop_{pid}` |
| `event` | `DeviceEvent` EVENT（`iot.evt.{p}.event.…`） | 同上 | — |
| `status_log` | `DeviceEvent` STATUS（`iot.evt.{p}.status.…`） | 同上 | — |
| `device_log` | processor LOG（`iot.evt.{p}.log.…`） | 同上 | ts 为日志时间，mid 从事件 mid 与条目下标派生 |
| `job_log` | command JOB_EXECUTION（`iot.evt.{p}.job.…`） | 同上 | ts 为尝试结束时间，mid 由 execution_id 与 attempt 派生 |
| `ota_log` | ota OTA_MODULE（`iot.evt.{p}.ota.…`） | 同上 | ts 为 event_time，mid 为事件 mid |
| `cmd_log` | `DeviceEvent` COMMAND（`iot.evt.{p}.cmd.…`，`CommandRecord`） | `data-writer-cmdlog` | ts = 指令创建时间，mid = `command_mid`，`revision` 列只写更大者（TD-25） |
| `msg_log` | `MessageTraceBatch` 中的 `MessageTrace`（`iot.trace.{p}`） | `data-writer-trace` | — |
| `conn_log` | `ConnectionTrace`（`iot.trace.{p}`） | 同上 | mid 列为记录 ID |

`raw`、`delivery`、`req.*` 与模拟设备事件不落设备库。设备日志、任务尝试和 OTA 变化按事件接收时间路由。任务尝试和 OTA 变化不接受模拟消息。

P2 各固定超级表的列定义见 [data 设计](../design/data.md) 第 8.1 节。`msg_log`、`conn_log` 的主键为 `(ts, mid)`；`prop_ext.mid` 由事件 mid 与属性标识符派生，保留事件 mid 的时间前缀。

P3 增量由 [ADR-0051](../adr/0051-p3-scheduling-and-analytics.md) 与[数据设计](../design/p3-data.md) §5、§7、§8 定义。

- `data-writer-tdengine` 仅将可信且 `rule_eligible=true` 的数值镜像到 `rprop_{pid}`。原表保持稀疏覆盖。两侧写入并登记处理进度后才确认。周期规则禁止回退普通历史或汇总。按 [ADR-0053](../adr/0053-p3-ingest-evidence.md) 核查原上行代、窗口和前缀。不同代的可信时间范围严格隔离。完整性边界须包含上线、模型变化、路由剪枝、档位 KEEP 与写入缺口。
- `data-rule-exec` 以同记录 ID 与原字节摘要写 `rule_exec`，更正分配新记录。不可变 `wire_digest VARCHAR(64)` 为原 protobuf 消息体的 SHA-256 小写十六进制。仅限 rule 发起内部批量核销。不得用授权过滤过的用户查询断言归档缺失。
- 降采样由 data-api 组织计算，data-writer 按冻结批次写入，见 TD-56。设备删除、保留期调整和磁盘估算覆盖所有新增子表与未发布代。

- **TD-14 必须**：子表名为「前缀 + 实体 ID 的 32 位十六进制」，如 `p_0190f3c25b7e7cc2a1f4d5e6f7a8b9c0`。子表只在首次写入时经 `USING … TAGS` 自动创建，禁止预建或手工建表。
- **TD-15 必须**：TDengine 内的 ID（表名、标签值、`mid` 列）一律使用 32 位小写十六进制的紧凑形式；API、PostgreSQL、日志、消息头使用 RFC 9562 标准形式（36 个字符）。两种形式由 `pkg/idgen` 互转，禁止各处自行转换。
- **TD-16 必须**：属性列命名：普通属性 `c_{prop}`；struct 展开为 `c_{prop}__{field}`；模块属性为 `c_{mod}__{prop}`，模块内的 struct 依此类推为 `c_{mod}__{prop}__{field}`。`c_` 前缀用于避开保留字与系统列。列名不超过 64 字节，物模型发布时校验展开后的长度。
- **TD-17 必须**：物模型类型按下表映射；映射规则只在 `protocol/tsl` 实现一份，由 product 在物模型发布时计算，经 `StorageSchema`（`dom.product.tsl.published` 与 `ResolveStorageSchema`）下发；data 的 schema 管理器只把 `StorageColumn` 转换为 `tdx.Column`，不自行映射（ADR-0033）。

| TSL 类型 | TDengine 列类型 | 说明 |
|---|---|---|
| `int` | `INT` | 32 位有符号整数 |
| `long` | `BIGINT` | 64 位有符号整数 |
| `float` | `FLOAT` | — |
| `double` | `DOUBLE` | — |
| `bool` | `BOOL` | — |
| `enum` | `INT` | 存枚举值 |
| `text` | `VARCHAR(n)` | n 为物模型定义的最大字节数；超过扩展阈值（默认 1024 字节，由 product 服务配置）的写入 `prop_ext`，`value` 列存原始 UTF-8 文本 |
| `date` | `BIGINT` | UTC 毫秒时间戳 |
| `struct` | 展开为多列 `c_{prop}__{field}` | 各字段按自身类型映射 |
| `array` | 写入 `prop_ext` | `value` 列存 JSON 文本（含超阈值 text 字段的 struct 同样整体写入 `prop_ext`）；每个 `prop_ext` 属性的编码由 `StorageSchema.ext_properties` 的 `encoding` 标明，读写方据此编解码，不依赖物模型类型 |

- **TD-18 必须**：文本列用 `VARCHAR(n)`（按 UTF-8 字节计长）；禁止 `NCHAR`（按每字符 4 字节存储，浪费行长预算）。
- **TD-19 禁止**：JSON 类型（TDengine 只允许标签为 JSON）；半结构化数据（如事件参数）存为 `VARCHAR` 中的 JSON 文本。
- **TD-20 推荐**：原始报文 payload 用 `VARBINARY` 存储（不超过 16KB）。

```sql
-- 由 schema 管理器根据物模型生成（示意）
CREATE STABLE IF NOT EXISTS prop_0190f3c35a1b7e2f9c4d8e6a1b2c3d4e (
    ts            TIMESTAMP,
    c_temperature DOUBLE,
    c_humidity    FLOAT,
    c_switch      BOOL,
    c_mode        INT,
    c_label       VARCHAR(64),
    c_gps__lat    DOUBLE,
    c_gps__lng    DOUBLE,
    c_motor__rpm  INT
) TAGS (
    tenant_id  VARCHAR(32),
    product_id VARCHAR(32),
    device_id  VARCHAR(32)
);

CREATE STABLE IF NOT EXISTS event (
    ts         TIMESTAMP,
    mid        VARCHAR(32) PRIMARY KEY,
    event_id   VARCHAR(64),
    event_type VARCHAR(8),
    params     VARCHAR(16000)
) TAGS (
    tenant_id  VARCHAR(32),
    product_id VARCHAR(32),
    device_id  VARCHAR(32)
);
```

## 5. 标签与复合主键

- **TD-21 必须**：标签只放不可变 ID：设备类超级表固定为 `tenant_id`、`product_id`、`device_id`（均为 `VARCHAR(32)`），顺序固定，`tenant_id` 在第一位（第一个标签自带索引）；其他超级表按粒度取相应的 ID（如 `usage` 只有 `tenant_id`）。
- **TD-22 禁止**：把可变属性（设备名、昵称、分组、区域标签、固件版本、在线状态）放进标签。修改标签需要逐个子表执行 `ALTER TABLE … SET TAG`，而且会改变历史查询的结果。
- **TD-23 必须**：需要按设备元数据（标签、分组、检索 DSL）筛选时，先由 device 服务解析出设备 ID 集合，再按 `device_id` 查询 TDengine。
- **TD-24 必须**：流水类与事件类超级表使用复合主键 `(ts, mid)`：第二列为 `mid VARCHAR(32) PRIMARY KEY`，(ts, mid) 相同的记录保留最后写入的一条，消息重投时覆盖写入即实现幂等（TDengine 3.3.0.0 起支持）。
- **TD-25 必须**：流水按 `(ts, mid)` 写入。`status_log`、`device_log`、`job_log`、`ota_log` 分别按一次状态变化、一条日志、一次任务尝试和一次模块变化写入不可变记录，重投以相同键重写同一行。任务和模块的当前状态以 command 和 ota 的 PostgreSQL 为准。
  - `cmd_log` 的 ts 为指令创建时间、mid 为 `command_mid`。状态推进时按更大的 `revision BIGINT` 重写整行。先在批内按 `command_mid` 取 `CommandRecord.revision` 最大的一条，再按 (ts, mid) 查出已存的 `revision`，只写入更大的。跨批重投与 DLQ 重放带来的旧 revision 跳过写入并 ack，计入指标。同一 `command_mid` 的先读后写不得并发，由选主运行的独立 durable `data-writer-cmdlog` 保证。指令当前状态以 command 的 PostgreSQL 为准。
  - `prop_{pid}` 以 `ts` 为主键，同一设备同一毫秒的多次上报在批内合并（TD-35）。跨批次在同一 ts 只写部分列时，**语句中未列出的列保留原值，列出但绑定 NULL 的列被覆盖为 NULL**。复合主键表绑定 NULL 的非主键列同样被覆盖，见 ADR-0019 验证 4、5。

反例与正例：

```sql
-- 反例：可变属性放进标签，改名或调整分组都要改标签，历史查询结果随之改变
CREATE STABLE prop_x (ts TIMESTAMP, c_temperature DOUBLE)
    TAGS (tenant_id VARCHAR(32), device_name VARCHAR(64), region VARCHAR(32), fw_version VARCHAR(16));

-- 正例：标签只有不可变 ID；设备名、区域、固件版本在 device 服务的 PostgreSQL 中维护
CREATE STABLE prop_x (ts TIMESTAMP, c_temperature DOUBLE)
    TAGS (tenant_id VARCHAR(32), product_id VARCHAR(32), device_id VARCHAR(32));
```

## 6. Schema 管理

- **TD-26 必须**：只有 data 服务的 schema 管理器（基于 `pkg/tdx` 的 schema 组件）可以执行 DDL。其他代码路径、其他服务、人工操作都不得执行 DDL；紧急情况下的人工 DDL 须事先写改动记录并留审计。
- **TD-27 必须**：事件驱动建表与加列：product 发布物模型后发出领域事件 `dom.product.tsl.published` → data 的 schema 管理器（`data-dom-tsl` 消费者）执行 `CREATE STABLE IF NOT EXISTS` 或 `ALTER STABLE … ADD COLUMN`。P3 的 `rprop_{pid}` 跟随数值模型演进。固定超级表（`prop_ext`、`event`、`status_log`、`cmd_log`、`msg_log`、`conn_log`，P3 增加 `rule_exec`、`rollup_1h`、`rollup_1d`）由 schema 管理器在启动时幂等创建；库由 `iotctl` 创建（TD-09）。schema 管理器由选主键 `schema.data` 的 leader 执行全部 DDL（ADR-0005 约定 5）。写入补偿（TD-28）由 writer 写 PG 表 `schema_request` 转交 leader，等待结果后重试一次。DDL 仍须幂等（TD-29），用于吸收 leader 切换与重复请求。每次执行 DDL 之前先把目标结构提交到 PG 登记表 `super_table`，leader 定期用它核对实际结构（TD-55）。
- **TD-28 必须**：写入补偿：writer 写入遇到表结构落后于存储 schema（`pkg/tdx.ErrSchemaMismatch`：列、超级表或库不存在；或取值未超过存储 schema 声明的宽度而返回 `pkg/tdx.ErrValueTooLong`：列尚未加宽）时，按超级表用 singleflight 合并并发请求，经 PG 表 `schema_request` 请求 schema 管理器的 leader 补齐：leader 经 `ResolveStorageSchema` 强制回源（ADR-0033 约定 7），把表结构补到产品最新存储 schema。成功后重试一次；仍失败则 NAK 退避，不得 ack。属性未声明、取值类型不符或超过声明宽度由 writer 在组列时按存储 schema 判定：缓存版本不低于事件的物模型版本时重试不会成功，按永久错误转入 DLQ，不请求补偿。加列、加宽后缓存语句失效（0x061B）或列元数据过期的情况由 `pkg/tdx` 自动重新 prepare（每批最多刷新 2 次），通常不会返回给调用方（实测负载下加列零错误）；刷新 2 次后仍报 0x061B（刷新期间反复执行 DDL）时作为 `ErrSchemaMismatch` 返回，按本条处理。
- **TD-29 必须**：DDL 全部幂等：建表用 `IF NOT EXISTS`；加列前用 `DESCRIBE` 比对现有结构，「列已存在」视为成功。
- **TD-30 必须**：只加列，不改类型、不删列、不改名，与物模型「已发布的标识符禁止改变类型」的约束一致；`VARCHAR` 只允许加宽（`ALTER STABLE … MODIFY COLUMN`），且加宽前重新校验行长预算。
- **TD-31 必须**：每条 DDL 都写审计：执行主体、触发来源（物模型版本或补偿写入）、语句、结果，经 AUDIT 流落库（见 [NATS 消息规范](messaging-nats.md)），并计入指标 `iot_tdx_schema_ddl_total`。
- **TD-32 必须**：删除类 DDL（`DROP TABLE`、`DROP STABLE`、`DROP DATABASE`）只由删除 saga 或 `iotctl` 执行（见第 11 节）。

```mermaid
sequenceDiagram
  participant PR as product
  participant DOM as NATS DOMAIN
  participant L as data schema 管理器（leader）
  participant W as data-writer（任一副本）
  participant PG as PostgreSQL
  participant T as TDengine
  participant AU as NATS AUDIT
  PR->>DOM: dom.product.tsl.published
  DOM->>L: 投递到 data-dom-tsl
  L->>PG: 提交结构登记与 DDL 开始审计（outbox）
  L->>T: CREATE STABLE IF NOT EXISTS 或 ALTER STABLE ADD / MODIFY COLUMN
  L->>PG: 提交 DDL 结果审计（outbox）
  PG-->>AU: outbox relay 发布审计
  W->>T: STMT2 批量写入
  T-->>W: 表结构落后（缺表、缺列或列宽不足）
  W->>W: singleflight 合并同一超级表的补偿请求
  W->>PG: 写入 schema_request
  L->>PG: 领取请求
  L->>PR: ResolveStorageSchema（不读缓存，强制回源）
  PR-->>L: 累积存储 schema
  L->>T: 执行幂等 DDL（前后同样提交审计）
  L->>PG: 写回处理结果
  W->>PG: 等待处理结果，超时则 NAK
  W->>T: 重试写入一次
  W->>W: 全部成功后 ack 对应的 EVENTS 消息
```

## 7. 写入

- **TD-33 必须**：业务数据只用 `ws/unified` 的 STMT2 参数绑定写入，禁止拼接 INSERT 语句。
- **TD-34 必须**：按子表攒批，满足「行数达到上限（默认 1000）」或「等待时间达到上限（默认 100ms）」任一条件即提交；单批请求体小于 1MB。
- **TD-35 必须**：同一批次内，同一设备同一 ts 的多条属性记录先合并为一行再写入（字段取并集，同名字段取后到者）。写入语句只列出实际上报的属性列，按「列集合」分批写入（每种列集合对应一条缓存的 STMT2 语句）；**禁止用 NULL 填充未上报的属性**，否则同 ts 已有的值会被覆盖为 NULL（TD-25）。写入列按固定顺序（字典序）列出，使同一列集合只对应一条语句。语句的键为（超级表、标签列、有序写入列），写会话按语句哈希固定，每条语句在每个副本只缓存一份；`max_stmts_per_conn` 按每会话分担的语句数设置：库内（产品 × 列集合）总数 ÷ `write_conns_per_db`，留 1 倍以上余量。taosAdapter 为每条缓存语句占用一个线程和约 350 KB 内存（实测，3.4.3.9），部署时按「副本数 × 语句数」设置线程上限与内存。同一条语句正在执行时，后到的分组合并到下一次执行，仍受每批 ≤ 1000 行与 1 MB 限制。也不得写入设备未上报的合成值（ADR-0019 约定 2）。
  - 此处按 ts 合并适用于普通 `prop_{pid}`。P3 的 `rprop_{pid}` 仅合并同设备、同 ts、同 mid 的合格列，保留不同 mid。读取先按原分区上行截点过滤，再对同一毫秒各列独立选 `(receive_time,mid)` 最大的非空值。具体列预算、同毫秒跨页和跨库归并见[分析设计](../design/p3-data.md)。
- **TD-36 必须**：一批全部写入成功后才 ack 对应的 JetStream 消息（ADR-0019 约定 4、5、11）。失败按类别处理：
  - 属性、事件、任务尝试和 OTA 变化逐点过滤严格早于 `receive_time − KEEP + 2 天` 的采样，边界点保留。丢弃量计入 `iot_data_writer_points_expired_total`，其余内容照常写入。全部被过滤也可确认，无来源缺口。属性与事件的原始完整性下界使用两天余量，镜像和连接状态保留一天。剩余数据在处理时因积压超过写入界限，参与证明的消息仍登记 `retention` 缺口。
  - 暂时性错误（连接中断、超时、taosAdapter 不可用、磁盘空间不足（`0x012E`，剩余空间低于 `minimalDataDirGB`），即 `ErrUnavailable` 与 ctx 超时）NAK 退避重试。这类失败**结果不确定（实测可能已生效）**，依赖覆盖写保证同一消息重投幂等；
  - schema 不一致按 TD-28 处理；
  - 客户端校验出的非法行（`WriteResult.Invalid`，类型无法转换、超长等）视为永久错误，计入指标后转入 DLQ，不阻塞同批其他数据；其中 `ErrValueTooLong` 而取值未超过存储 schema 声明宽度的，按 TD-28 处理；
  - 服务端拒绝整批（`WriteBatch` 返回 `ErrInvalidData` 或 `ErrExpired`）时，不整批 NAK，也不整批转入 DLQ，而是在本次投递内按消息二分拆批重写：定位到的非法消息用 `mq.Permanent` 转入 DLQ，定位到的过期数据按下一项丢弃，其余消息正常 ack；拆分中遇到暂时性错误、ctx 超时或 schema 不一致时停止拆分，尚未写成功的消息按对应类别处理；拆分总耗时须落在处理超时内；
  - 早于库 KEEP 的过旧数据在写入前用 `Batch.NotBefore` 过滤（取「当前时间 − KEEP + 1 天」，余量吸收时钟偏差；实测混入一行过期数据会导致整批被拒绝），计入 `iot_tdx_write_errors_total{kind="expired"}` 后丢弃、不进 DLQ，逐条诊断只在 DEBUG 级记录（LOG-60）；
  - 无法归类的错误（`TDENGINE_INTERNAL`）按暂时性错误 NAK 退避，达到 `MaxDeliver`（MQ-50）后转入 DLQ，避免毒消息无限重投。

  每批写入必须设置 ctx 超时（默认 10s；实测 taosAdapter 假死时不设超时单批会阻塞约 40 秒）。`data-writer-tdengine` 的处理超时 ≥ 攒批等待（TD-34）+ 2 ×（单批超时 + 关闭连接余量约 2s）+ TD-28 补 DDL 的超时，系数 2 为首次写入加补 DDL 后的 1 次重试，`pkg/tdx` 内部的瞬时错误重试与语句刷新共用单批 ctx、不计入；AckWait 按 MQ-48 取处理超时的 2 倍（例如单批 10s、DDL 超时 5s 时，处理超时 30s、AckWait 60s）。TDengine 整体不可用时，`data-writer-tdengine` 在连续出现 `ErrUnavailable` 或单批超时后熔断并暂停拉取；健康探测成功后恢复拉取，再由实际写入确认：磁盘空间不足时 `SERVER_STATUS()` 仍然成功，恢复期内再次失败须立即重新熔断；消息留在 EVENTS 中缓冲，不消耗投递次数，`MaxDeliver` 只用于隔离毒消息。EVENTS 写满后拒绝新的设备事件，背压传到 processor 和设备侧；EVENTS 同时有 MaxAge 24 小时（MQ-06），超过 MaxAge 的未消费消息由流删除、不进 DLQ，也不产生背压，这些消息此前已向上游确认，删除后无法补写。因此可容忍的宕机时长取「MaxBytes ÷ 峰值入流速率」与 24 小时中的较小者，超过时需在 MaxAge 到期前人工介入。EVENTS 的 MaxBytes 按目标峰值速率与可容忍的宕机时长确定，并设置积压水位告警（MQ-10 的有效缓冲时长与 `data-writer-tdengine` 的消费积压），具体数值写在 data 服务设计文档中。`data-dom-tsl`、`data-writer-cmdlog`、`data-writer-trace` 与 `data-writer-tdengine` 共用同一个 TDengine 熔断，TDengine 不可用期间同样暂停拉取。

  P2 基线（本机压测环境，[P2 数据面共享契约](../design/data-plane.md) §13）：EVENTS 每分区 MaxBytes 3.5 GiB（8 分区共 28 GiB）；1 万 msg/s（EVENTS 约 10.8 MiB/s，含 `batch/post` 拆出的事件）下可容忍 TDengine 宕机约 44 分钟，覆盖 30 分钟的验收要求；EVENTS 有效缓冲时长低于 30 分钟时告警。生产容量由 P5 按同一公式重算（[JetStream 容量设计](../design/jetstream.md)）。
- **TD-37 必须**：连接配置多个 taosAdapter 端点，由驱动做故障切换（driver-go 3.8.2 起支持）；单个端点不可用不得导致写入停止。实测：端点进程退出时几十毫秒内切换、零错误；三副本集群停止一个 dnode 零丢失，但 5 次运行（含 ADR-0019 第 7 次复核运行）中有 2 次出现 1 批停顿到单批超时（10s）后失败、重试恢复，停顿以单批超时为上界、来源尚未确定，P5 混沌测试单独停止 dnode（taosAdapter 保持运行）定位（ADR-0019 约定 8）。端点「假死」（进程冻结、连接不断开）只能靠 TD-36 的单批超时与 taosAdapter 的存活探针处理，部署时必须为 taosAdapter 配置存活探针。data-api 专用的 taosAdapter 同样配置多个端点。全部端点不可用时按 TD-36 熔断并暂停拉取。
- **TD-38 必须**：各存储的写入使用独立的 JetStream consumer（`data-writer-tdengine`、`data-writer-cmdlog`、`data-writer-latest`、`data-writer-trace`），互不阻塞（ADR-0008）。
- **TD-39 必须**：时间戳为 UTC 毫秒。超前超过 5 分钟的数据由 processor 改用服务器时间并打标。设备日志早于 TD-36 的接收界限时，writer 将该条 ts 改为接收时间加从零开始的条目下标（毫秒），`time_corrected=true`。重投不得按处理时刻重新计算。

```sql
-- STMT2 参数绑定：子表名、标签、列值均为参数，子表不存在时自动创建
INSERT INTO ? USING event TAGS (?, ?, ?) VALUES (?, ?, ?, ?, ?)
```

## 8. 查询

- **TD-40 必须**：每条查询同时具备三要素：时间范围（`ts >= ? AND ts < ?`）、`tenant_id` 条件、`LIMIT`（使用 `PARTITION BY` 时再加 `SLIMIT`）。`pkg/tdx` 的查询构造器缺少任一要素时拒绝生成语句。
- **TD-41 禁止**：`SELECT *`；使用客户端传入的表名或列名；拼接未经转义的用户输入。表名与列名只能由 data 服务根据已校验归属的 ID 和物模型生成。
- **TD-42 必须**：查询超级表并用标签过滤（`tenant_id` 必带）。单设备的高频查询可以直接查子表，但子表名必须由已经过对象级权限（BOLA）校验的 deviceId 生成。
- **TD-43 必须**：原始数据用 ts 游标分页（`ts < 游标 ORDER BY ts DESC LIMIT n`），复合主键表用 `(ts, mid)` 作游标（`ORDER BY ts DESC, mid DESC`）；禁止用 OFFSET 深翻页。只按 ts 翻页时查询必须恰好限定一个设备（多个设备同一 ts 都有数据时，一页截断在该 ts 中间会漏掉剩余行），`pkg/tdx` 的查询构造器对此强制校验；多设备翻页只能用于复合主键表，否则按设备分别查询。
- **TD-44 必须**：聚合用 `INTERVAL` + `FILL`；多设备查询用 `PARTITION BY tbname`，并用 `SLIMIT` 限制分组数、`LIMIT` 限制每组点数。
  - `PARTITION BY tbname` 逐张子表扫描，用时随子表数量增长，与时间范围无关。实测（3.4.3.9）12500 张子表、每张几行时要 71 秒。统计大量子表时改用 `GROUP BY tbname, TIMETRUNCATE(ts, 1m)`，按文件顺序扫描一次，同样的数据用时 0.7 秒；这种写法的 `LIMIT` 限制总行数，结果无序，不填充空窗口。
  - 属性超级表按列集合写入（TD-35），未上报的列为 NULL。查询属性时必须排除这些行：原始数据附加「所选列任一非空」，否则其他属性单独上报的行会占满整页；聚合为每个属性单独一条语句，并附加该列 `IS NOT NULL`。实测（3.4.3.9）聚合不加这一条件时，`TWA` 把没有数据的窗口算成 0，`FILL(NONE)` 返回空窗口。
  - 属性聚合使用 `FILL(NONE)`，空窗口由 data-api 填充。实测（3.4.3.9）`FILL(PREV)`、`FILL(NEXT)` 把相邻窗口的 `COUNT` 与 `SUM` 一并复制到空窗口，`FILL(LINEAR)` 对 `COUNT` 也插值，都无法与真实数据区分；租户换过档时，某个库的空窗口又取不到另一个库中相邻窗口的取值。
  - 对整数列求和使用 `SUM(CAST(c AS DOUBLE))`：直接对 `BIGINT` 求和溢出时不报错而返回错误的值（实测，3.4.3.9）。
- **TD-45 必须**：连接时区统一为 UTC。按租户时区对齐日界时，用 INTERVAL 的 offset 参数表达，offset =（24h − 租户时区的 UTC 偏移）mod 24h，UTC+8 对应 16h。日界边界用测试固定；有夏令时的时区在设计文档中说明误差。
- **TD-46 推荐**：状态分析用 `STATE_WINDOW`、`EVENT_WINDOW`、`COUNT_WINDOW`、`STATEDURATION`、`ELAPSED`；插值用 `INTERP`；时间加权平均用 `TWA`；变化量用 `SPREAD`、`DIFF`。
- **TD-47 必须**：每个租户的查询都有并发上限、超时和最大点数限制（默认值见下表，以 data 服务配置为准）。超出并发或点数上限返回 `RESOURCE_EXHAUSTED`，时间范围超出保留期返回 `OUT_OF_RANGE`（见 [错误码规范](error-codes.md)）。
- **TD-48 必须**：查询使用 `iot_reader` 账号与 `pkg/tdx` 的只读句柄（账号本身不构成授权边界，TD-52）。

| 保护项 | 默认值 |
|---|---|
| 单租户的查询名额 | 每副本 8，且不超过查询连接池的 1/4；读取一台设备的语句占 1 个，聚合语句每 13 台设备占 1 个（100 台占 8 个）；单条名额超单请求并行上限的交互式重聚合另受副本级上限约束 |
| 交互查询超时 | 4s（小于 apigw 的 5s 请求超时，使调用方得到明确的错误） |
| 导出单批超时 | 60s |
| 单序列最大点数 | 10 000 |
| 单次请求最多设备数 | 100 |
| 时间范围 | 不超过租户档位的 KEEP |

- 并发上限按同时执行的语句计，不按请求计：一次聚合或全链路查询包含多条语句，按请求计时一个租户就能占满连接池。
- 查询须在独立 goroutine 中执行，截止时间到即返回，并发名额在查询真正结束后释放：taosAdapter 失去响应时，`database/sql` 的调用要 30～45 s 才返回（实测，3.4.3.9 与 driver-go 3.8.2）。
- 单次响应另以 2 MiB 为上限：分页接口提前结束本页，不分页的接口（最新值、聚合）返回错误，不返回截断的结果。

反例：

```sql
-- 反例：SELECT *，没有时间范围、tenant_id 和 LIMIT
SELECT * FROM event WHERE device_id = '0190f3c25b7e7cc2a1f4d5e6f7a8b9c0';
```

正例：

```sql
-- 原始事件：显式列名、三要素齐全，按 ts 游标翻页
SELECT ts, mid, event_id, event_type, params
FROM event
WHERE tenant_id = ? AND device_id = ?
  AND ts >= ? AND ts < ?
ORDER BY ts DESC
LIMIT 200;

-- 多设备小时聚合：每个属性一条语句并排除未上报的行，每个设备一组，SLIMIT 限制设备数，LIMIT 限制每组点数；空窗口由 data-api 填充
SELECT tbname, _wstart, AVG(c_temperature) AS avg_temperature, MAX(c_temperature) AS max_temperature
FROM prop_0190f3c35a1b7e2f9c4d8e6a1b2c3d4e
WHERE tenant_id = ? AND device_id IN (?, ?, ?)
  AND ts >= ? AND ts < ?
  AND c_temperature IS NOT NULL
PARTITION BY tbname
INTERVAL(1h) FILL(NONE)
SLIMIT 100 LIMIT 1000;

-- 租户时区 UTC+8 的日用量：日窗口从当地 00:00（UTC 16:00）开始
SELECT _wstart, SUM(c_energy) AS energy
FROM prop_0190f3c35a1b7e2f9c4d8e6a1b2c3d4e
WHERE tenant_id = ? AND device_id = ?
  AND ts >= ? AND ts < ?
  AND c_energy IS NOT NULL
INTERVAL(1d, 16h) FILL(NONE)
LIMIT 400;

-- 运行状态持续时长：连续相同的 c_run_state 构成一个窗口
SELECT _wstart, _wend, c_run_state, ELAPSED(ts, 1s) AS duration_s
FROM prop_0190f3c35a1b7e2f9c4d8e6a1b2c3d4e
WHERE tenant_id = ? AND device_id = ?
  AND ts >= ? AND ts < ?
PARTITION BY tbname
STATE_WINDOW(c_run_state)
LIMIT 1000;
```

## 9. 行长与列数预算

- **TD-49 必须**：遵守 TDengine 的硬限制：单行不超过 48KB；每表最多 4096 列（含标签）；最多 128 个标签，标签总长不超过 16KB；单条 SQL 不超过 1MB。
- **TD-50 必须**：物模型发布时由 product 服务用 `protocol` 模块的 TSL 校验器检查：`prop_{pid}` 的 ts 列与全部已发布属性列（含已废弃仍保留的列，VARCHAR 取历史最大宽度）的定义长度合计小于 40KB（为协议开销留出余量，口径与 `pkg/tdx.CheckBudget` 一致）；列数（含 ts 与标签）不超过 4096。计算方法：定长类型按字节数计（`BOOL` 1、`INT` 4、`FLOAT` 4、`BIGINT` 8、`DOUBLE` 8、`TIMESTAMP` 8），`VARCHAR(n)` 按 n + 2 计。两处实现的一致性由 product 的对照测试保证（`docs/design/product.md` §5.4）。
  - 规则数值镜像 `rprop_{pid}` 单独检查列数。`ts`、`mid`、`receive_time`、`source_partition`、`source_seq` 和三个标签占 8 列。按 TSL 类型累计已发布的数值列（含已废弃），最多 4088 列。
- **TD-51 必须**：超长的 text、struct、array 属性写入 `prop_ext`（共享表，`(ts, mid)` 主键，列 `prop_id`、`value VARCHAR`），不占 `prop_{pid}` 的行长预算。

```text
示例：产品 A 定义了 50 个 text(1000) 属性和 20 个 double 属性
列宽合计 = 8（ts）+ 50 × (1000 + 2) + 20 × 8 = 50 268 字节 ≥ 40 960 字节（40KB）
结果：发布被拒绝。处理方式：缩短 text 的最大长度，或把低频的长文本属性改为写入 prop_ext
```

## 10. 账号、网络与开源版能力补偿

- **TD-52 必须**：账号分离，见下表，由 `iotctl` 脚本创建（`CREATE USER … SYSINFO 0`）。实测（ADR-0019）：社区版 3.4.3.9 **不支持 `GRANT`**（0x100，企业版功能），普通账号默认拥有全部库的建库、删库、DDL 与读写权限，因此账号分离只起到「凭据隔离与可轮换、审计可区分」的作用，**不构成授权边界**；读写权限的边界由下表「按库授权」一行的补偿措施保证。
- **TD-53 必须**：账号口令经 Secret 文件注入（`*_FILE` 约定）；生产环境检测到默认口令 `taosdata` 时服务拒绝启动（见 [配置规范](configuration.md)）。
- **TD-54 必须**：NetworkPolicy 只放行 data（writer、api）与 `iotctl` Job 访问 taosAdapter（6041 端口），并按实例区分：data-writer 与 `iotctl` Job 只访问写入用的 taosAdapter，data-api 只访问其专用 taosAdapter（TD-55「按库授权」的补偿依赖这一限制，ADR-0019 约定 10）；taosd 端口只在集群内部使用，应用不直连。
  - 受控例外：非生产环境（`app.env` 为 `dev`、`test`、`staging`）中，`simulator verify` 可以用 `iot_reader` 经专用查询 taosAdapter 做验收核对，只使用 `pkg/tdx` 的只读句柄与查询构造器，每次查询带 `tenant_id`；启用 NetworkPolicy 的压测集群须单独放行到专用实例。生产环境不部署 simulator，也不放行（ADR-0046）。
- **TD-55 必须**：开源版缺失的能力按下表补偿。若合规要求必须由数据库自身提供这些能力，评估企业版并写 ADR。

| 账号 | 权限 | 使用方 |
|---|---|---|
| `root` | 全部 | 只由 `iotctl` 用于初始化、库参数变更和升级；日常不使用，定期轮换口令 |
| `iot_writer` | 期望：设备数据库与 `iot_trace`、`iot_ops`、`iot_rollup` 的写入，以及建超级表、加列（社区版实际为全部权限） | data writer（含 schema 管理器） |
| `iot_reader` | 期望：上述库只读（社区版实际为全部权限） | data api；非生产环境中的 `simulator verify`（TD-54 的受控例外） |

| 缺失能力（企业版功能） | 补偿措施 |
|---|---|
| 传输加密 | 服务网格 mTLS 覆盖 data、taosAdapter、taosd 之间的全部链路 |
| 静态加密 | 磁盘加密（LUKS 或云盘加密） |
| 审计 | 应用层审计：DDL 与删除写 AUDIT 流；查询由 data-api 的访问日志与业务审计覆盖 |
| IP 白名单 | NetworkPolicy 只放行 data 与 `iotctl` |
| 按库授权（`GRANT`） | 代码路径隔离：DDL 只由 schema 管理器执行（TD-26），data-api 只持有 `pkg/tdx` 的只读句柄。data-api 使用独立的 taosAdapter（多端点，TD-37），以 `rejectQuerySqlRegex` 只放行 `SELECT` 开头的语句、关闭全部协议插件，NetworkPolicy 限定 data-api 只能访问该实例（TD-54）。实测（3.4.3.9）：DDL、`DELETE`、`SHOW` 被拒绝；**`INSERT`、STMT、STMT2 与 WebSocket schemaless 写入未被拒绝**，其中 schemaless 还能新建超级表、给已有的表加列、加标签与加宽字符串列。补偿：开启 SQL 与 STMT 日志，出现写入记录即告警；schema 管理器定期核对结构，发现平台没有创建的表、列、标签即告警（schemaless 写入不进入日志，不改变结构的写入检测不到）；凭据按账号分离、定期轮换。剩余风险已由 [ADR-0046](../adr/0046-tdengine-reader-write-risk-acceptance.md) 接受；补偿措施全部到位并通过测试之前，data-api 不在生产环境上线；升级 TDengine 或 taosAdapter 时重新执行隔离测试 |
| 分级存储 | 按保留档位分库；降采样写入 `iot_rollup`；按需导出归档到 S3 `iot-archive` |
| 跨集群复制 | CSI 卷快照 + taosdump 异地备份；恢复期间由 NATS EVENTS 缓冲补写 |

## 11. 降采样、备份与删除

- **TD-56 必须**。P3 由 scheduler 的租户日历驱动 data 按产品计算，固定写 `iot_rollup.rollup_1h`、`iot_rollup.rollup_1d`。普通汇总读原始历史。按 UTC 半开窗口计算，最近 3 小时和 2 天重复覆盖。相同批次使用相同内容和 `(ts,mid)`，每次重新计算产生独立代。校验完整后由 PG 原子切换读指针，禁止以同 ts 最后写入的一行代表已发布的结果。清空积压后按影响窗口推进 `repair_seq`。查询不得把保留期不足或名册不完整解释成零值。
- **TD-57 禁止**：未经单独验证就启用 TDengine 流计算；启用前须在压测环境验证稳定性并写 ADR。
- **TD-58 必须**：备份采用 CSI 卷快照 + `taosdump` 逻辑备份（导出到 S3），频率与保留期在运维文档中定义，并定期做恢复演练。
- **TD-59 必须**：Valkey 最新值（`iot:dp:*`）丢失时，从 TDengine 按设备子表用 `LAST(c), COLS(LAST(c), ts)` 逐列取最新值与它的采样时间回填（实测 10～20 列约 4～5 ms，每条语句 ≤ 100 列），限并发分批执行。`LAST(ts)` 是整张子表的最新时间，禁止当作各列的采样时间：各列最近一次上报的时间可能不同，写入错误的时间会使按采样时间比较的最新值不再更新。列与属性的对应关系由物模型按 `tsl.ColumnName` 正向生成，禁止由列名反推：列名全部小写，且 struct 属性的字段与模块的属性同形。回填须查询租户全部未过期时间段的库，时间上界取当前时间 + 6 分钟（采样时间可以超前接收时间 5 分钟，TD-39），并在触发回填的上报已写入 TDengine 之后执行。禁止用 `LAST_ROW` 回填：开启缓存后，同 ts 的部分列写入会让 `LAST_ROW` 对未写的列返回 NULL，与存储不一致；也不用带 tenant_id 等条件的超级表 `PARTITION BY tbname` 查询（实测不走缓存，200 设备约 150ms）。
  - P3 的规则依赖另验同槽 `iot:dp-proof:*`。最新值、采样时间、模型和资格必须指向同一观测与写入代。普通历史回填不得推导或生成资格，旧客户端退出和代次切换见[运行时设计](../design/rule-runtime.md)。
- **TD-60 必须**：数据删除由 saga 驱动并写审计：删除设备时，data 删除该设备在各库中的全部子表；注销租户时，按标签查出该租户的子表分批删除，专属库直接 `DROP DATABASE`；删除产品时，在其设备全部删除后执行 `DROP STABLE prop_{pid}`。

## 12. 监控

- **TD-61 必须**：服务端指标由 taosKeeper 导出到 Prometheus，覆盖 dnode / mnode / vnode 状态、写入与查询延迟、子表数量、磁盘用量。指标端点为 taosKeeper 的 `:6043/metrics`。
- **TD-62 必须**：应用侧指标由 `pkg/tdx` 统一输出（见下表）。标签只用有限取值的类别：`stable_kind` 取超级表类别（`prop`、`prop_ext`、`event`、`status_log` 等），禁止把 `prop_{pid}` 的实际表名、租户 ID、设备 ID 作为标签值。
- **TD-63 必须**：至少配置以下告警：写入错误率升高、写入延迟 P99 超阈值、dnode 离线、磁盘使用率超过 80%、子表数量异常增长；data-writer 的消费积压告警见 [NATS 消息规范](messaging-nats.md)。P2 的规则为 `IotDataWriteErrors`、`IotDataWriteLatencyHigh`、`IotInfraTdengineDnodeDown`、`IotInfraTdengineDiskHigh`、`IotInfraTdengineSubtablesSurge`（[可观测性规范](observability.md)）。

| 指标 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `iot_tdx_write_duration_seconds` | histogram | `db`、`stable_kind` | 单批写入耗时（含重试；成功与失败的批次都计入） |
| `iot_tdx_write_rows_total` | counter | `db`、`stable_kind` | 写入行数 |
| `iot_tdx_write_errors_total` | counter | `db`、`kind`（transient、schema、invalid、expired、canceled、internal） | 写入失败次数（invalid、expired 按行计，其余按批计；重试成功的瞬时错误不计） |
| `iot_tdx_batch_rows` | histogram | `stable_kind` | 每批行数 |
| `iot_tdx_query_duration_seconds` | histogram | `query_kind`（raw、agg、state、interp、meta） | 查询耗时（meta 为 `pkg/tdx` 内部的 DESCRIBE 与 information_schema 查询） |
| `iot_tdx_query_rejected_total` | counter | `reason`（concurrency、points、range） | 被保护机制拒绝的查询 |
| `iot_tdx_schema_ddl_total` | counter | `op`（create、add_column、modify_column、drop）、`result` | DDL 执行次数 |
| `iot_tdx_stmt_cache_total` | counter | `db`、`result`（hit、miss） | 写入时语句缓存的命中与未命中次数（P2，ADR-0019 确认方式） |
| `iot_tdx_stmt_prepare_total` | counter | `db`、`reason`（miss、refresh） | STMT2 prepare 次数：缓存未命中，或语句失效、执行失败后重新 prepare（P2，ADR-0019 约定 6） |

## 13. 数据模型示例

```mermaid
erDiagram
  prop_pid ||--o{ prop_subtable : "每设备一张子表"
  event ||--o{ event_subtable : "每设备一张子表"
  prop_pid {
    timestamp ts PK "毫秒时间戳"
    double c_temperature "数值属性"
    varchar c_label "text 属性"
    double c_gps__lat "struct 展开列"
    varchar tenant_id "TAG，不可变"
    varchar product_id "TAG，不可变"
    varchar device_id "TAG，不可变"
  }
  prop_subtable {
    varchar tbname PK "p_ 加 deviceId 的 32 位十六进制"
  }
  event {
    timestamp ts PK "事件时间"
    varchar mid PK "复合主键第二列，用于幂等"
    varchar event_id "事件标识"
    varchar event_type "info、alert、error"
    varchar params "JSON 文本"
    varchar tenant_id "TAG，不可变"
    varchar product_id "TAG，不可变"
    varchar device_id "TAG，不可变"
  }
  event_subtable {
    varchar tbname PK "ev_ 加 deviceId 的 32 位十六进制"
  }
```

## 14. 评审速查

| 检查点 | 规则 |
|---|---|
| 只有 data 服务访问 TDengine，其他服务经事件或 gRPC | TD-01 |
| 版本固定到补丁版本，升级有演练和维护窗口 | TD-02、TD-04 |
| 库、超级表、子表、列名符合命名约定，ID 用紧凑形式 | TD-06、TD-12 至 TD-16 |
| 类型映射正确，文本用 VARCHAR，没有 NCHAR 和 JSON 列 | TD-17 至 TD-19 |
| 标签只放不可变 ID，`tenant_id` 第一位 | TD-21、TD-22 |
| 流水表用 `(ts, mid)` 复合主键，指令状态按修订重写整行 | TD-24、TD-25 |
| DDL 只由 schema 管理器执行，幂等、只加列、有审计 | TD-26 至 TD-32 |
| STMT2 批量写入，批内合并，全部成功才 ack | TD-33 至 TD-36 |
| 查询三要素齐全，没有 `SELECT *` 和客户端传入的表名 | TD-40 至 TD-42 |
| 物模型行长预算与 `prop_ext` 分流 | TD-49 至 TD-51 |
| 账号分离、默认口令拒绝启动、NetworkPolicy | TD-52 至 TD-54 |
