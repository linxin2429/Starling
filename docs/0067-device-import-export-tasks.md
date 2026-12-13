# 0067 device：导入导出任务（device T5）

| 项目 | 内容 |
|---|---|
| 编号 | 0067 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §5.7、§6.8～6.10、§7.2、§8.2、§8.3、§8.5、§9、§10、§13、§15、§16、§19（T5）；[0063](0063-device-skeleton-schema-shared.md)（T1）、[0064](0064-device-devices-secrets-dsl-count.md)（T2）；前置 [0061](0061-pkg-oss-random-base62.md)（`pkg/oss`）、[0062](0062-pkg-lro-outbox-priority.md)（`pkg/lro`）；ADR-0013、ADR-0036 |

## 一、计划

### 1.1 背景与目标

device 设计拆分的 T5：在 T1 的骨架与 T2 的设备仓储、DSL 编译器之上实现 `DeviceImportTaskService`（6 个方法）与 `DeviceExportTaskService`（5 个方法），以及两个任务执行者（`pkg/lro` 的事务步骤）与任务清理组件。完成后 G6（P1 验收「导入任务」的服务内部分）与 G9 中任务可见性、导出范围快照的部分在模块内可用；e2e 与部署归 T8。

### 1.2 范围

- 做（第 19 节 T5 行）：
  - 上传地址：追加校验 `device:device:create`、按租户限流、每日上传配额、审计 `device_import_upload.upload_url_generated`（不含 URL），预签名 PUT 签入长度、`text/csv` 与 `x-amz-meta-creator`。
  - 任务创建：导入核对产品（含节点类型）与部门、HEAD 校验上传对象（存在、大小、签发者），导出解析并校验 DSL、保存规范形式与创建者的范围快照；任务行、活动任务数（与当日导出数）、首步消息与审计同事务。
  - 导入执行：首步解析 CSV（表头、编码、大小、行数、行长、单行规则、文件内重名）并批量写入暂存行；之后每步 ≤ 500 个 pending 行，事务外预生成设备 ID 与加密密钥，事务内产品状态行 `FOR SHARE`（墓碑）→ SAVEPOINT → 复用 T2 的 `DeviceRepo.InsertDevices` → 设备数配额（不足时回滚到保存点）→ 回填行状态、事件与审计（操作者为任务创建者，`request_id` 为任务 ID）；收尾步骤写 `failures.csv` 与 `result.csv`，pending 行计为 `NOT_PROCESSED`；源文件在首步之后删除。
  - 导出执行：首步以服务身份展开范围快照、解析引用并固化条件（产品 ID、内联的动态分组条件、展开后的部门）、计数到上限 + 1、创建分片上传；之后每步按 `(created_at, id)` 键集读取（业务池，导出 durable 的连接预算）约 8 MiB 上传一个分片；最后一步完成分片上传（重做时以 Head 核对大小）。
  - 取消（步骤事务内检查，由 `pkg/lro` 执行）、读取、列表（`state`、`create_time`、`creator` 过滤，按创建者的可见性）、签发下载地址（文件状态 `not_ready` / `absent` / `expired`，审计 `download_url_generated`）。
  - `lro.Store` 与终态钩子（`OnTerminal` 删除暂存行、扣减活动任务；`AfterTerminal` 中止导出的分片上传并记任务指标）；两个 durable（`device-task-import`、`device-task-export`）；任务清理组件（`lro.NewCleaner`，leader `task-cleanup.device`，平台审计 `device_task.cleaned`）。
  - 指标（`metrics_task.go`）：`iot_device_tasks_total`、`iot_device_task_duration_seconds`、`iot_device_task_file_bytes_total`；导入建设备计 `iot_device_devices_created_total{source="import"}`，导出查询超时计 `iot_device_query_timeouts_total{op="export"}`。
  - 测试：biz 单测（CSV 解析与转义、步骤推进、取消、配额、墓碑、收尾）、service 单测（转换、鉴权追加校验、往返）、data 集成测试（暂存行、用量、任务列表、保存点、终态钩子、导出查询）、模块内装配集成测试（第 19 节 T5 行验收），测量（1 万行导入、10 万行导出、relay 吞吐、导入期间 `access_revoked` 发布延迟，`IOT_DEVICE_LATENCY=1` 开启）。
- 不做：设备集合解析与 `TargetScope` 内部接口（T6）；e2e、compose 中的 S3 身份、看板告警（T8）；修改 api 模块、T1 独占的 `wire.go` / `infra.go` / `conf`。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph service
    IS["DeviceImportTaskService / DeviceExportTaskService：转换、追加的设备权限码、过滤与分页"]
    RI["task_runner_import：lro.Step 适配（step 0、批次、收尾）"]
    RE["task_runner_export：lro.Step 适配（step 0、分片、完成）"]
  end
  subgraph biz
    UC["TaskUsecase：上传地址、创建、读取、列表、取消、下载"]
    IMP["导入步骤：CSV 解析、暂存、分批建设备、收尾明细"]
    EXP["导出步骤：固化条件、分页格式化、分片"]
  end
  subgraph data
    TS["TaskStore（包装 lro.Store）与终态钩子"]
    IR["ImportRowRepo、保存点"]
    OBJ["TaskObjects（pkg/oss 适配）"]
    EQ["ExportQueryRepo（复用 dslsql 与数据范围 SQL）"]
  end
  IS --> UC
  RI --> IMP
  RE --> EXP
  UC & IMP & EXP --> TS & IR & OBJ & EQ
```

- **分层**：biz 不引用 `pkg/lro`、`pkg/oss`：任务以 biz 的 `Task` 表示，`TaskStore`、`TaskObjects`、`ImportRowRepo`、`ExportQueryRepo`、`Savepointer` 等端口由 data 实现；`lro.Step` 的适配在 service（第 16 节 `task_runner_*.go`），把 `lro.StepContext` 适配为 biz 的步骤结果端口。步骤与钩子的 ctx 带业务池事务（`lro.NewTransactor` 与仓储绑定同一个池），biz 的仓储调用直接加入。
- **加锁顺序**：任务行（框架 `FOR UPDATE`）→ 产品状态行 `FOR SHARE` → 保存点内的设备与用量行（第 6.8 节时序：插入设备后条件更新用量，不足时回滚到保存点）→ 暂存行（只由持有任务行锁的本任务步骤与终态钩子修改，不与其他事务争用）。
- **复用**：建设备复用 `DeviceRepo.InsertDevices`、`ProductStateRepo.ShareProduct`、`UsageRepo.AddDevices`，产品、部门校验复用 `DeviceUsecase` 的规则；导出复用 `ResolveDeviceFilter`、DSL 编译器与数据范围 SQL（在 T5 的 data 文件中追加带上界时间的键集查询，不改 T2 文件）；活动任务、每日上传与导出计数作为 `UsageRepo` 的方法写在 T5 的文件中。
- **公式注入**：三类输出文件经同一个转义函数；导入对 `'` 加公式字符开头的自由文本单元格去掉前缀，「导出 → 再导入」可往返。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | `services/device`：导入导出两个服务、两个任务执行者与任务清理组件 |
| API / proto | 无（使用 0057 冻结的 proto） |
| 数据库 / 迁移 | 无新迁移（`device_task`、`device_import_row`、用量列由 T1 建好） |
| 事件契约 | 无变化：`task.device.import` / `task.device.export`（`TaskStep`）、`audit.device.{device_import_task,device_export_task,device_import_upload,device_task}.*`、导入产生的 `dom.device.device.changed` |
| 配置 / 部署 | 无新配置（`import`、`export`、`task`、`quota` 由 T1 交付）；NATS 授权与 S3 身份在 T8 |

### 1.5 风险与回滚

- 导入一步内多行写入与审计的耗时：每步 ≤ 500 台、密钥在事务外加密；1 万行导入耗时记入 2.3。
- 导出每步的耗时由约 8 MiB 的分片决定；S3 调用另设读取与上传的步骤内截止时间，S3 慢响应以 `UNAVAILABLE` 结束而不是处理超时。
- 对象与任务行之间没有事务：显式中止已记入检查点的分片上传，其余依赖 `iot-exports` 生命周期（本地 SeaweedFS 不执行，测试不依赖自动过期）。
- 回滚：服务尚未部署，回滚提交即可；没有新迁移。

### 1.6 验证方式

- `services/device`：`go build ./...`、`go vet ./...`（含 `-tags integration`）；`go test -race ./...`；`go test -race -tags integration ./...`；golangci-lint（两种 build tag）0 问题；`GOWORK=off go mod tidy -diff` 无差异；`go generate ./...` 后 mock 无差异。
- `make docs-lint`。
- 测量按 `IOT_DEVICE_LATENCY=1` 运行，结果记入 2.3。
- 提交前在最新 main 上执行全仓 `make test-integration`，再执行 `make ci`（`lint`、`docs-lint`、`-race` 单测、`test-scripts`、`cover-check`、合并集成覆盖率的 `cover-diff`、`secrets`）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/device/internal/biz/import_task_ports.go`、`export_task_ports.go` | 任务的领域类型与端口（`TaskStore`、`TaskUsageRepo`、`ImportRowRepo`、`Savepointer`、`TaskObjects`、`StepOutcome`、`ExportQueryRepo`），各自写 mockgen 指令 |
| 新增 | `services/device/internal/biz/mock/mock_import_task.go`、`mock_export_task.go` | mockgen 生成 |
| 新增 | `services/device/internal/biz/import_task.go` | 任务用例：上传地址、创建导入、读取、列表、取消、签发下载地址、结果文件的过期判定、清理审计 |
| 新增 | `services/device/internal/biz/import_task_csv.go` | 导入 CSV 的解析与逐行校验（含文件内重名）、三类输出文件与公式注入转义 |
| 新增 | `services/device/internal/biz/import_task_steps.go` | 导入的首步、批次步骤（保存点、配额、墓碑）与收尾步骤 |
| 新增 | `services/device/internal/biz/export_task.go` | 创建导出（规范化条件与范围快照）、首步固化条件与计数、分片步骤、完成分片上传 |
| 新增 | `services/device/internal/biz/import_task_test.go`、`import_task_csv_test.go`（含 fuzz）、`export_task_test.go` | biz 单测 |
| 新增 | `services/device/internal/data/task.go` | `TaskStore`（包装 `lro.Store`，列表按任务表的列查询）与终态钩子 `TaskHooks` |
| 新增 | `services/device/internal/data/task_usage.go` | `UsageRepo` 追加活动任务、每日上传与每日导出计数（PG-46 条件更新），终态钩子中的活动任务扣减 |
| 新增 | `services/device/internal/data/import_row.go` | 暂存行仓储与保存点 |
| 新增 | `services/device/internal/data/export_task.go` | 导出的上界时间键集查询与截断计数（复用 `deviceWhere` 与 describe-exec） |
| 新增 | `services/device/internal/data/objects.go` | `pkg/oss` 适配（对象键只经 `oss.TenantKey` / `CheckTenantKey`） |
| 新增 | `services/device/internal/data/metrics_task.go` | `iot_device_tasks_total`、`iot_device_task_duration_seconds`、`iot_device_task_file_bytes_total`（预置全部组合） |
| 新增 | `services/device/internal/data/task_integration_test.go` | data 集成测试 |
| 新增 | `services/device/internal/service/import_task.go`、`export_task.go`、`convert_task.go` | 两个 gRPC 服务、追加的设备权限码、转换与审计值编码 |
| 新增 | `services/device/internal/service/task_runner_common.go`、`task_runner_import.go`、`task_runner_export.go` | `lro.Step` 适配、步骤 span（`device.task.<kind>.step`）、审计请求 ID 取任务 ID、源文件删除 |
| 新增 | `services/device/internal/service/import_task_test.go`、`task_runner_common_test.go` | service 单测 |
| 新增 | `services/device/server/register_task_integration_test.go`、`register_task_rig_integration_test.go`、`register_task_measure_integration_test.go` | 模块内装配集成测试与测量 |
| 修改 | `services/device/server/register_task.go` | 替换 T1 的桩：两个服务、`lro.Store`（终态钩子）、两个执行者（`device-task-import`、`device-task-export`）与任务清理组件（leader `task-cleanup.device`）经 registers 钩子返回 |
| 修改 | `services/device/server/server_integration_test.go` | 只在 `implemented()` 追加 11 个任务方法、在 `expectedDurables` 追加两个 durable |
| 修改 | `services/device/go.mod` | `google.golang.org/genproto/googleapis/rpc` 由间接依赖改为直接依赖（`convert_task.go` 使用 `rpc/status`；工作区已有依赖、版本不变） |
| 修改 | `docs/design/device.md` | 第 6.8 节时序图、第 8.5 节、第 15 节按实现修正，第 19 节末尾追加 0067 勘误 |
| 新增 | `docs/0067-device-import-export-tasks.md` | 本记录 |

### 2.2 与计划及设计的偏差

以下各项已在设计中按实现修正，并在第 19 节末尾登记勘误（「确认登记见改动记录 0067 §2.2」）：

- **源文件的删除时机**：第 6.8 节时序图把 DELETE 画在首步事务提交之后的同一次处理中；`pkg/lro` 的普通步骤没有提交后钩子，因此改为由下一步（step 1 的批次步骤，或首步之后直接进入的收尾步骤）在事务外的 `Prepare` 中幂等删除，失败只记 WARN 日志（`iot_oss_requests_total{op="delete",result="error"}` 计数），由生命周期兜底。首步判定文件整体不合法时任务直接失败、没有后续步骤，源文件由生命周期删除。第 6.8 节时序图、第 8.5 节上传对象一行与「依赖生命周期删除的对象」已改。
- **任务相关指标的记录时机**：第 15 节没有说明导入建设备的 `source=import` 计数何时记录。按步在事务内计数会在回滚与重投时重复，步骤又没有提交后钩子，因此导入的建设备数与任务的三个指标都在 `AfterTerminal`（终态提交后）按任务一次记录；第 15 节已写明。

设计未定义、由本任务决定的点（不改变设计语义，未登记勘误）：

- **分层**：biz 以自己的 `Task` 表示任务，`TaskStore`、`TaskObjects`、`ImportRowRepo`、`Savepointer`、`ExportQueryRepo` 由 data 以 `pkg/lro`、`pkg/oss` 实现；`lro.StepContext` 由 service 适配为 `biz.StepOutcome`，步骤与钩子的 ctx 带业务池事务（`lro.NewTransactor` 与仓储绑定 `w.data` 的同一个池），仓储从 ctx 取事务。
- **建设备的复用方式**：导入不调用 T2 的 `createLocked`（它把同名冲突当作整批失败），而是直接复用 `ShareProduct`、`DeviceRepo.InsertDevices`（`ON CONFLICT DO NOTHING RETURNING`）与 `UsageRepo.AddDevices`，未写入的行按「与已有设备重名」失败；保存点包住插入与用量更新，配额不足时回滚到保存点。
- **文件内重名**：同名的第一次出现即使本身不合法，之后的同名行也标为 `DEVICE_NAME_DUPLICATED`（第 5.7 节「只导入第一次出现的行」的字面语义）。
- **导入的行级 `detail`**：取「字段路径: rule」，路径为 CSV 列名（`deviceName`、`displayName`、`tags[.<键>]`、`location`、`longitude` 等）或 `row`（列数不符），rule 取 `required`、`invalid_device_name`、`too_long`、`invalid_format`、`reserved_key`、`incomplete`、`invalid_number`、`out_of_range`、`invalid_coordinate_system`、`field_count`、`duplicated`；不回显取值。CSV 语法错误归入 `encoding`（带 `row`）。
- **导出 CSV 的取值形式**：`state` 为 5 态的 API 枚举名（如 `STATE_INACTIVE`），`department` 为资源名，`coordinateSystem` 为大写（导入不区分大小写），时间为 RFC 3339（UTC，纳秒精度）。
- **步骤内 S3 截止时间**：`biz.DefaultS3ReadBudget`（15s，含导出分页读取）与 `DefaultS3WriteBudget`（25s）由 `TaskLimits` 注入，集成测试以更短的值验证慢响应路径。
- **导出读取的步骤内上限**：导出步骤在分页读取时再核对一次累计行数不超过 `export.max_rows`（首步已计数，防御性检查），超过时同样以 `DEVICE_EXPORT_LIMIT_EXCEEDED` 失败。
- **导出的语句超时与条件失效**：首步或分片步骤中语句超时（`StatementTimedOut`）或引用的分组已删除，任务以 `TIMEOUT` / `INVALID_ARGUMENT`（`field.filter`）直接失败，不重投；其他错误按重投处理。超时计入 `iot_device_query_timeouts_total{op="export"}`。
- **任务列表的页大小**：默认 20、上限 100（与 proto 注释一致），分页令牌绑定集合、租户与过滤条件。

基线：分支起点为 `8f62c52`；提交前同步到最新 main `9d2d13d`（含 `0072`、`0073` ADR-0038 删除设备标签 GIN 索引、T3 `0065` `ec1759c`、T4 `0066` `9d2d13d`），完整保留 `0073`、T3 与 T4 对 `docs/design/device.md`（各节修改与 0065、0066 勘误）与 `services/device/server/server_integration_test.go`（T3 的 `expectedDurables` 与 T4 的 `implemented()` 7 个方法）的全部修改，并确认 `data/export_task.go` 全部查询符合 ADR-0038（LEAKPROOF 谓词与 `describe-exec`，无 `idx_device_tags` 漂移）；全仓门禁均在 `9d2d13d` 上通过。

评审处理（阶段 1 双评审，导入与 `pkg/lro` / 导出与转换、合入完整性与文档）：

| # | 发现 | 结论 | 处理 |
|---|---|---|---|
| 1 | 阻塞：导入 CSV 含 NUL（`0x00`）字节能通过 `utf8.Valid` 与 `encoding/csv`，写入 `device_import_row` 时触发 PG `22021`，被当作非永久错误重投 8 次进 DLQ，而非首步直接返回 `DEVICE_IMPORT_FILE_INVALID (rule=encoding)` | 成立 | `biz/import_task_csv.go` 的 `ParseImportFile` 拒绝 `bytes.IndexByte(data, 0) >= 0` 并返回 `FileInvalid(FileRuleEncoding, 0)`；`TestParseImportFileInvalid` 新增 `nul_device_name`、`nul_display_name`，`FuzzParseImportFile` 追加不含 NUL 断言 |
| 2 | 阻塞：`StepOutcome.Finish` 未持久最后一批累计的 `ImportResult` 与 `progress_percent`；收尾步骤耗尽重投失败或超时被清理后，`OnTerminal` 删清暂存行，导致终态任务计数陈旧（≤ 500 行导入甚至为 `created_count=0`），`AfterTerminal` 漏计 `iot_device_devices_created_total{source="import"}` | 成立 | `biz.StepOutcome.Finish` 扩展为 `(to, result, progressPercent, err)`；`service/task_runner_common.go` 的 `stepOutcome.Finish` 校验 JSON 对象大小与 `0..100` 进度并在 `o.sc.Finish` 成功后回写 `o.task.Result` 与 `o.task.ProgressPercent`（同一事务内由 `lro.Runner.finish -> advance -> repo.update` 落库，不改 `pkg/lro`）；`ApplyImportParse`（全不合法）、`ApplyImportBatch`（末批、空批）与 `failBatch`（墓碑含 `FailPending` 计数、配额不足）均经 `finishImport` 写入最新累计计数与进度；重新生成 `mock_import_task.go`，补充单测与集成测试 `TestImportTaskFinalizerFailurePreservesCounts`（300 行、`maxDeliver=1`、收尾强制失败后验证 `created_count=300`、`progress=99` 与 `iot_device_devices_created_total{source="import"} == 300`） |
| 3 | 阻塞：`DeleteImportSource` 未设独立超时，S3 挂起时会耗尽步骤 45s `HandlerTimeout` 并吞错，导致 step 1 或收尾以 `DEADLINE_EXCEEDED` 失败而非继续执行或返回可辨识的 S3 `UNAVAILABLE` | 成立 | `biz/import_task_steps.go` 的 `DeleteImportSource` 以 `context.WithTimeout(ctx, min(S3WriteBudget, 5s))` 限定删除超时；`TestDeleteImportSource` 断言传入的 context 带独立截止时间 |
| 4 | 阻塞（文档）：`0067` 状态仍为「进行中」、§1.6 与 §2.4 保留同步前交接说明、§2.2 缺 `9d2d13d` 基线与评审表、§2.3 仍为基于 `8f62c52` 的旧结果 | 成立 | 状态改为「已完成」，§1.6 / §2.2 / §2.3 / §2.4 全部更新为 `9d2d13d` 基线下的实测与全仓门禁结果 |
| 5 | 建议：`biz/export_task.go` 每行新建 `csv.NewWriter` 产生约 400 MB/10 万行临时分配 | 成立 | `PrepareExportChunk` 每个分片复用一个 `csv.NewWriter(&buf)`，每页结束调用 `Flush` 并检查 `Error`，删除未使用的 `appendCSV`；重测 10 万行导出由 3.6s 降至 2.3s |
| 6 | 建议：零行导出（`count == 0` 写出仅含表头的 CSV）缺少专门单测与集成断言 | 成立 | `biz/export_task_test.go` 新增 `TestPrepareExportStart/zero_rows` 与 `TestExportChunkStep/zero_rows_header_only`；`server/register_task_integration_test.go` 的 `TestExportTaskFlow` 增加零行导出下载与表头断言 |
| 7 | 建议：`ListTasks` 使用 `InReadOnly`（`READ COMMITTED`）而非 `InSnapshot`（`REPEATABLE READ`），与 `DeviceUsecase.List` / `GroupUsecase.List` 不一致 | 成立 | `biz/import_task.go` 的 `ListTasks` 改为 `InSnapshot`，保证列表与计数读取同一快照；更新 `TestTaskVisibility` 事务断言 |
| 8 | 建议：`data/task.go` 的 `AfterTerminal` 未防 `h.objects == nil`；`data/metrics_task.go` 的耗时未钳位非负 | 成立 | `AfterTerminal` 追加 `h.objects == nil` 防御判断；`TaskMetrics.Finished` 改用 `max(end.Sub(*start).Seconds(), 0)` |
| 9 | 建议：`parseImportTags(";")` 返回空 map 而非 `nil` 导致模糊测试往返不等；行长检查未剔除记录前的连续空行；单测补 `CreateImport` 非法部门与 `CancelTask` 收尾目标为成功 | 成立 | `parseImportTags` 在 `len(tags) == 0` 时返回 `nil, ""`；`ParseImportFile` 改用 `bytes.Trim(..., "\r\n")`；`FuzzParseImportFile` 追加 `";"` 与 NUL 种子并处理 2 列投影为 7 列超 4 KiB 情形（实跑 21.7 万次通过）；补全 `TestParseImportFileRows`、`TestCreateImport/department_invalid` 与 `TestCancelTask/finishing_to_succeeded` |
| 10 | 建议：`CancelTask` 存在 3 次同主键读取，`entry.Old` 取自加锁前快照 | 成立（非阻塞，保留现实现） | `kind` 与 `created_by` 均不可变，无越权或取消错任务风险；`TaskStore.RequestCancel` 需独立校验种类，`pkg/lro.Store.RequestCancel` 不返回加锁前镜像且 T5 不改 `pkg/lro`，保持端口简洁 |

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/device && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `go test -race -shuffle=on -count=1 ./...`（services/device） | 通过：conf、biz、data、migrations、service、server |
| `go test -fuzz=FuzzParseImportFile -fuzztime=5s ./internal/biz/`（services/device） | 通过：216,995 次执行 0 失败（含 `";"` 与 NUL 种子） |
| `make test-integration`（全仓，基于最新 main `9d2d13d`） | 通过（退出码 0）：api、apps/iotctl、pkg、protocol、sdk/device-go、services/apigw、services/device、services/iam、services/product、test 共 10 个模块，87 个包 ok；services/device 的 data 18.5s（含 `TestTaskStore`、`TestTaskUsage`、`TestImportRowsAndSavepoint`、`TestExportQuery`、`TestTaskCleanupHooks`）、migrations 1.1s、server 257.2s（含 T1～T4 全部集成测试与本任务的 `TestImportTaskFlow`、`TestImportTaskUploadRules`、`TestTaskVisibilityAndPermissions`、`TestImportTaskQuotaExceeded`、`TestExportTaskFlow`、`TestExportTaskLimitExceeded`、`TestExportUnderSlowQueries`、`TestImportTaskCancel`、`TestImportTaskFinishingCancel`、`TestImportTaskTombstone`、`TestImportTaskKillBetweenSteps`、`TestImportTaskFinalizerFailurePreservesCounts`、`TestExportResumeAndFrozenQuery`、`TestExportAbortOnCancelAndFailure`、`TestExportSlowObjectStorage`，以及 `TestServeAllRPCsAuthorized` 与 `TestComponentsOutboxRelayAndBroadcasts`） |
| `make ci`（全仓，基于最新 main `9d2d13d`，含 `lint`、`docs-lint`、`test`、`test-scripts`、`cover-check`、`cover-diff`、`secrets`） | 通过（退出码 0）：全部 11 个模块（含 tools）golangci-lint 0 issues，`lint-proto`（buf lint / format、api-linter、reason 唯一性）、模块架构检查、actionlint、`lint-tidy` 通过；`docs-lint`（markdownlint 219 个文件 0 issues、297 个 Mermaid 图（161 个文件）校验通过、改动记录与 ADR 命名编号检查通过）；全仓 `-race -shuffle=on` 单测通过；脚本自测 17 项通过；gitleaks no leaks found |
| 变更行覆盖率（`make ci` 的 `cover-diff`，`BASE=main`，基线 `9d2d13d`，合并全仓单测与 `make test-integration` 覆盖率） | 84.11%（1689/2008，要求 ≥ 80%）：`biz/export_task.go` 87.39%、`biz/import_task.go` 86.91%、`biz/import_task_csv.go` 96.48%、`biz/import_task_ports.go` 100.00%、`biz/import_task_steps.go` 79.82%、`data/export_task.go` 60.00%、`data/import_row.go` 74.83%、`data/metrics_task.go` 84.62%、`data/objects.go` 59.81%、`data/task.go` 77.48%、`data/task_usage.go` 75.56%、`service/convert_task.go` 96.61%、`service/export_task.go` 86.76%、`service/import_task.go` 93.04%、`service/task_runner_common.go` 96.08%、`service/task_runner_export.go` 100.00%、`service/task_runner_import.go` 100.00%、`server/register_task.go` 77.55% |
| 覆盖率门禁（`make ci` 的 `cover-check`） | `services/device/internal/biz/` 93.82%（1580/1684，要求 ≥ 70%）；`pkg/` 96.48%（9631/9982）、`protocol/` 98.89%（1780/1800）、`services/apigw/internal/biz/` 98.99%（683/690）、`services/iam/internal/biz/` 98.26%（4407/4485）、`services/product/internal/biz/` 95.40%（934/979） |
| `.cache/tools/bin/golangci-lint run ./...`、`--build-tags integration ./...`（services/device） | 0 issues |
| `GOWORK=off go mod tidy -diff`（services/device） | 无差异（`genproto/googleapis/rpc` 改为直接依赖），全仓 `make lint-tidy` 无差异 |
| `go generate ./...`（biz，mockgen） | 重新生成 `mock_import_task.go`、`mock_export_task.go`，与提交内容一致 |
| `IOT_DEVICE_LATENCY=1 go test -tags integration -count=1 -v -run TestTaskMeasurements ./server/` | 见下方测量（评审优化导出 CSV 复用后重测） |

测量（本机 WSL2，testcontainers 的 PG / NATS / SeaweedFS，单副本；只记录、不作断言）：

| 项目 | 结果 |
|---|---|
| 1 万行导入（全部合法） | 创建到结束 14.2s（开始到结束 14.1s），22 步（首步 + 20 批 + 收尾） |
| relay 吞吐（导入租户的 outbox 记录） | 20024 条在 14.3s 内发布，约 1404 条/秒（与第 10 节估算的约 1300 条/秒同级） |
| 导入期间禁用另一租户设备的 `access_revoked` 发布延迟 | 48 个样本：P50 91ms，P99 392ms，最大 392ms |
| 10 万行导出 | 创建到结束 2.3s（开始到结束 2.2s），文件 12.7 MB（12,677,923 字节），2 个分片 |

验收逐条：

| T5 验收 | 实现与测试 |
|---|---|
| 1000 行含文件内重名、与已有设备重名与非法行的导入结果正确 | `TestImportTaskFlow`（900 成功、100 失败，明细与计数一致，`detail` 不回显输入，审计操作者为创建者、`request_id` 为任务 ID，`SELF` 创建者可见导入的设备）；`TestParseImportFileRows`、`TestApplyImportBatch` |
| 每一步之间杀掉执行者后结果不变 | `TestImportTaskKillBetweenSteps`（每步提交前崩溃一次、每步之后停止执行者并重复投递全部历史步骤消息：无重复设备、无重复事件、无遗漏的行）；`TestImportTaskFinalizerFailurePreservesCounts`（单批导入收尾失败后已提交计数与指标不丢失） |
| 取消提交后不再建设备；已取消的任务再次取消成功；取消后 `failed_count` 含 `NOT_PROCESSED` | `TestImportTaskCancel`（排队中与运行中各连续取消两次只有一条审计）；`TestCancelTask` |
| 收尾中（目标 FAILED）再次取消返回 `DEVICE_TASK_FINISHED`、终态仍为 FAILED、没有审计 | `TestImportTaskFinishingCancel`；`TestCancelTask/finishing_to_failed`、`finishing_to_succeeded` |
| 两个租户持续慢查询时第三个租户的导出成功 | `TestExportUnderSlowQueries` |
| 配额不足整批失败 | `TestImportTaskQuotaExceeded`（1200 行、配额 600：第二批 500 行整批 `QUOTA_EXCEEDED`，其余 200 行 `NOT_PROCESSED`）；`TestApplyImportBatch` |
| 墓碑 | `TestImportTaskTombstone`；`TestApplyImportBatch` |
| 已建部分设备后取消、配额不足、产品被删除时能下载 `result.csv` 与 `failures.csv`，计数与行一致 | 上述三个用例均下载两个文件并核对行数与计数 |
| 任务清理后活动任务计数恢复、暂存行被删除 | `TestTaskCleanupHooks`（`lro.Cleaner` 置失败与删除、平台账号只读列出、清理审计）；各流程用例核对终态后 `active_task_count` 与暂存行 |
| 用他人签发的 `upload_id` 建任务被拒 | `TestImportTaskUploadRules`；`TestCreateImport/others_upload` |
| 导出不含密钥、公式转义可往返、零行导出含表头 | `TestExportTaskFlow`（下载文件不含任何设备密钥；`= + - @` 开头的设备名、昵称与标签加 `'`，导出列再导入后昵称、标签与位置不变；零行导出生成仅含表头的 CSV）；`TestExportRecordRoundTrip`、`TestPrepareExportStart/zero_rows`、`TestExportChunkStep/zero_rows_header_only`、`FuzzParseImportFile` |
| 超过上限失败 | `TestExportTaskLimitExceeded`；`TestPrepareExportStart/limit_exceeded` |
| 分片续传、导出中途修改动态分组条件后结果仍按首步条件生成 | `TestExportResumeAndFrozenQuery`（9 万行，第一个分片后停止执行者并修改分组条件，续传沿用同一 `upload_id`）；`TestPrepareExportStart/ok`（固化的产品 ID、内联条件与展开后的部门） |
| 失败或取消后分片上传被中止 | `TestExportAbortOnCancelAndFailure` |
| S3 慢响应时失败原因可辨识（`UNAVAILABLE`，不是处理超时） | `TestExportSlowObjectStorage` |
| G9：低范围用户读取、取消、下载他人的任务返回 `*_TASK_NOT_FOUND`；只有任务权限码、没有设备权限码被拒 | `TestTaskVisibilityAndPermissions`；`TestTaskVisibility`、`TestTaskDevicePermissions` |
| 1 万行导入与 10 万行导出耗时、relay 吞吐、导入期间 `access_revoked` 发布延迟记入改动记录 | `TestTaskMeasurements`（上表） |
| `server_integration_test` 断言两个 durable 已创建 | `expectedDurables` 追加 `TASKS: device-task-import, device-task-export`，`TestComponentsOutboxRelayAndBroadcasts` 通过 |

### 2.4 遗留问题与后续事项

- T8：`iot-device` S3 身份、NATS 授权（`task.device.>`、两个 durable、`task-cleanup.device` 租约键）、看板与告警（`IotDeviceTaskFailures`、`IotDeviceExportVolumeHigh`）、e2e 的导入导出场景。
- 生产存储上 `iot-exports` 两条生命周期规则的配置与实测（D-N-26，P5）：首步判定文件不合法的源文件、删除失败的源文件与未记入检查点的分片上传都依赖它。
