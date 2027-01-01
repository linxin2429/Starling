# 0388 指令归档的每个修订各写一行

| 项目 | 内容 |
|---|---|
| 编号 | 0388 |
| 日期 | 2027-01-01 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [data 设计](design/data.md)第 6.3 节，[TD-25](standards/database-tdengine.md)，[反例清单](design/counterexample-backlog.md)第 10 条，[0297](0297-tla-coverage.md)、[0300](0300-tla-findings.md)、[0304](0304-counterexample-followup.md)、[0310](0310-counterexample-backlog.md) |

## 一、计划

### 1.1 背景与目标

command 每次改变指令状态都把修订加 1，并发布整条记录。data-writer 把它写入 TDengine 的 `cmd_log`，同一指令的全部修订共用一行，靠选主和写前查询保证只写更新的修订。

TDengine 没有条件写入。写请求超时、连接断开或任期结束之后，服务端仍可能让它生效，这时旧修订会覆盖已经确认的新修订。0304 在真实 TDengine 上复现过修订 6 被修订 5 覆盖。新修订的消息已经确认，不会再有消息触发修复，归档从此停在旧状态。

目标是让归档的最新修订不受写入顺序影响，不需要人工核对和修复。

### 1.2 范围

- 做：
  - `cmd_log` 的行标识、写入、查询和归并。
  - 删除 `cmdlog.data` 选主、写前查询和只为它们存在的配置、指标、授权、看板与手册。
  - 模拟器对归档的核对。
  - `CommandHistory` 模型，TD-25、data 设计与相关文档。
- 不做：
  - command 的 PostgreSQL 仍是指令当前状态的唯一依据。
  - 不增加两库之间的自动对账。

### 1.3 方案要点

- 每个修订写入不再变化的一行，行标识 `mid = idgen.Derive(command_mid, revision)`，另存 `command_mid` 列供查询归并。
- 查询按 `command_mid` 过滤，按 `(ts, revision)` 倒序取一行。
- 写入结果与顺序、并发和迟到无关，消费者在全部副本上运行，选主和写前查询不再需要。
- 原先批准的做法是由 command 提供内部接口，data 定期对账并修复。那样只能在覆盖发生之后补救，对账前查询仍会返回旧状态，还要增加接口、授权、任务和修复的并发控制。每个修订一行从根本上消除覆盖，并与 `status_log`、`job_log`、`ota_log` 的写法一致。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | data-writer、data-api、模拟器 |
| API / proto | 只改 `CommandRecord` 的注释，`CommandLog` 返回内容不变 |
| 数据库 / 迁移 | `cmd_log` 增加 `command_mid VARCHAR(32)`，由 schema 管理器自动补齐。升级前写入的行没有这一列的值，查询不再返回，随保留期清除。按指令 ID 追踪不到这些指令，按应答报文追踪时只返回报文。指令查询接口不受影响 |
| 事件契约 | 无 |
| 配置 / 部署 | 删除 `writer.cmdlog_batch_timeout` 与 `writer.cmdlog_read_timeout`，删除 data-writer 对租约键 `cmdlog.data` 的授权 |
| 可观测性 | 删除指标 `iot_data_cmdlog_stale_revisions_total` 及看板面板 |
| 存储 | 每条指令的归档约为原来的 2.5 倍，见 2.3 |

### 1.5 风险与回滚

- 新旧 data-writer 不能同时写入。两者的行标识不同，同一指令由新旧副本各写一部分时，新版查询会停在较早的修订，而消息已经确认，不会再修复。升级须先停止全部旧版 data-writer 再启动新版，停写期间消息留在 EVENTS，并登记接入中断。
- data-api 在 data-writer 之后升级。先升级 data-api 时表中还没有新列，追踪接口返回 503。data-writer 升级后、data-api 升级前，旧版 data-api 的追踪结果中指令流水不可靠。
- 旧版 data-writer 启动时要读取租约键 `cmdlog.data`。升级时最后收紧 NATS 授权，回退时先恢复授权。
- 回退后旧版的消息追踪中指令流水不可靠，新增的列可以保留。完整顺序见 [iotctl 手册](ops/iotctl.md#74-取消服务端投递上限)。

### 1.6 验证方式

- `make tla SPEC=ingest`，共用一行的两个反例必须违反对应性质。
- 真实 TDengine 上扣留旧修订的写入，新修订确认后再放行。
- 受影响模块的单元测试与定向集成测试。
- 独立审查后，与同批改动一起做最后一轮全量检查。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `services/data/internal/service/ingest_decode.go` | 派生行标识，保存 `command_mid`，修订超出 1～4294967295 时按内容无效处理 |
| 修改 | `services/data/internal/biz/schema/definition.go` | `cmd_log` 增加 `command_mid` |
| 修改 | `services/data/internal/data/tdengine/` | 指令按 `command_mid` 过滤、按修订倒序取一行，删除写前查询与写前租约校验 |
| 修改 | `services/data/internal/biz/ingest/`、`services/data/server/`、`services/data/conf/` | 指令消费者改为普通批量写入，删除选主、过滤步骤、配置与指标 |
| 删除 | `services/data/internal/biz/cmdlog/` | 写前选择修订的逻辑 |
| 修改 | `services/data/server/command_integration_test.go` 等测试 | 各修订独立保存、重投、死信重放和迟到写入 |
| 新增 | `services/data/server/leader_test.go` | 失去租约后拒绝结构变更，并取消正在排空的处理 |
| 修改 | `apps/simulator/internal/biz/verify/`、`internal/data/tdengine/` | 取每条指令的最新修订比对，同一修订出现两行才报重复 |
| 修改 | `deploy/nats/nats-server.conf`、`deploy/observability/grafana/dashboards/iot-data.json` | 删除租约键授权与面板 |
| 修改 | `api/proto/iot/event/v1/device_event.proto` 与生成代码 | 注释 |
| 修改、新增、删除 | `docs/design/tla/ingest/` | 重写 `CommandHistory`，配置见 2.3 |
| 删除 | `docs/ops/command-log-recovery.md`、`docs/ops/command-log-check.sql` | 覆盖不再发生，归档落后按死信手册重放 |
| 修改 | TD-25、消息规范、设计文档、升级手册、`docs/open-issues.md`、`CHANGELOG.md` | 同步现行行为 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `make tla SPEC=ingest`：49 个配置符合预期，`CommandHistory` 默认配置 3770 个状态。同一指令共用一行时，即使选主并在写前核对，`MonotoneHistory` 和 `AckedVisible` 仍被违反，且不需要换主，同一任期内写入超时即可发生。
- 真实 TDengine 3.4.3.9：修订 5 的写入在驱动边界扣留并返回超时，修订 6 写入并确认后再放行修订 5，两行都保留，重投修订 5 只重写同一行。乱序、重投、死信重放与跨库合并的用例通过。
- 升级前的行：数字 ID 产品按应答报文追踪时，修复前返回 503，错误为 `converting NULL to string is unsupported`。查询排除没有指令 ID 的行后，返回报文且不含指令流水。
- 存储：40 台设备、2 万条指令，每条 4 个修订，`params` 约 140 字节且取值随机，落盘后按 `information_schema.ins_disk_usage` 统计。每条指令一行占 1,654 KB，每个修订一行占 4,157 KB，平均每条指令由 83 字节增至 208 字节，为 2.5 倍。
- `services/data` 与 `apps/simulator` 单元测试带竞态检测通过。`TestDataIntegration`、`internal/data/tdengine` 全部集成用例与 `TestVerifyTDengine` 通过。
- `make test-integration MODULES='services/data apps/simulator'`：模拟器全部通过。`services/data` 除 `server` 包外全部通过，该包在机器同时运行另一轮全仓集成时超过 Go 默认的 10 分钟上限，没有断言失败。它的用例全部串行，单独运行也需要 9 分钟以上，另行改为并行。
- `make generate`、`make lint-breaking`、`make lint-focus`、`make docs-lint` 与 `scripts/verify-observability-rules.sh --grafana` 通过。

- 独立审查两轮。第一轮发现按应答报文追踪升级前指令时返回 503，以及升级、回退说明的两处错误。第二轮在真实 TDengine 上走过加列升级路径，确认已经修复，代码可以提交。

- TLA+ 范围（ingest）：只重写 `CommandHistory`。选主与写前核对已经删除，因此去掉只描述它们的 `NoStalePermit` 及 `drained`、`unfenced` 两个配置。保留并加强修订不倒退的性质，新增已确认修订可见的性质，影响限于 `cmd_log`。
- TLA+ 独立审查（ingest）：通过，未参与实现的审查代理核对了删去的性质、反例与原实现的对应关系，并从代码核实同一修订内容固定、行标识不冲突两项前提。
- TLA+ 版本（ingest）：eeb2f43b057ec8efdb8e9965b4de3fde41830fdf4347b599d46969eb3cd3dca9

### 2.4 遗留问题与后续事项

- 全仓集成、`make lint-helm`、全栈冒烟和 `make ci` 与同批改动一起在最后一轮执行，结果写入最后一份记录。
- 升级与回退步骤由代码和单项测试核对，没有在完整集群上演练。
