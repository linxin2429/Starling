# 0152 设备在线调试与状态推送

| 项目 | 内容 |
|---|---|
| 编号 | 0152 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已实现，重连压测见 0166 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/device.md) DR-1 至 DR-6、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 DR-1 至 DR-6 的验收要求，为 P2 核心数据链路交付设备在线调试与状态推送。

### 1.2 范围

本次涉及服务代码、开发配置、模块内测试、服务级集成与在线调试端到端场景。消息与缓存库、授权与监控部署、全栈压测分别由对应任务交付。

### 1.3 方案要点

- DR-1 在设备和连接状态的同一次查询读取会话 epoch，所有设备目标查询返回设备名，登记 connector 与 push 调用权限及 command、push 公钥。
- DR-2 将状态消费调整到每分区并发 2、MaxAckPending 512、业务池上限 24，区分过期上下线事件。
- DR-3 对调试注入实施权限与数据范围检查、限流、Topic 判定及发布前审计。只向模拟主题提交信封，不记录原报文。明确区分未注入与未收到发布确认。
- DR-4 为任务框架登记发布器和导入导出资源名。
- DR-5 通过 REST 与真实处理链验证模拟数据隔离，DR-6 按设计第 12 节记录重连场景结果，依据测试决定是否切换批量处理。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | services/device、configs/device.yaml |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 无迁移。依赖 UPLINK 模拟主题、状态广播授权、签发方密钥与业务连接预算 |

### 1.5 风险与回滚

调试流量可能触发与真实设备共用的脚本熔断。先隔离验证权限与审计，再接入真实链路。回滚时先关闭调试入口和依赖设备名的调用方，保留已写入的数据和审计。

### 1.6 验证方式

状态合并、模拟隔离、授权、真实消息与审计。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0152-p2-device.md` | 本记录 |
| 新增 | `services/device/internal/biz/{debug,debug_ports,debug_test,mock/mock_debug}.go` | 注入校验、发布与失败审计的独立时限、Topic 权限与配置复核 |
| 新增 | `services/device/internal/data/{debug_uplink,debug_uplink_test}.go` | 以 mid 的毫秒前缀填充接收时间，校验信封，发布至设备所在分区的模拟主题，区分明确拒绝与未得到确认 |
| 新增 | `services/device/server/{register_debug_integration_test,register_task_updates_integration_test,status_outage_integration_test}.go` | 真实消息、审计、限流、任务推送和长时间数据库故障恢复验证 |
| 新增 | `test/load/device/{observe,observe_test,northbound,postgres,postgres_integration_test,prometheus}.go` | 重连期间在两个设备服务副本上观测业务池、状态消费和数据库，并通过网关创建、禁用、启用和清理探测设备 |
| 修改 | `configs/device.yaml`、`services/device/conf/{conf,conf_test}.go` | 调用方与公钥、调试限流、消费并发以及业务连接池预算 |
| 修改 | `services/device/internal/biz/{connectivity,connectivity_ports,connectivity_test,mock/mock_connectivity,device,internal_targets_ports,ports}.go` | 增加状态结果维度、会话 epoch、目标设备名和审计失败原因 |
| 修改 | `services/device/internal/data/{device,device_test,device_integration_test,internal_targets,internal_targets_test,internal_targets_integration_test}.go` | 沿用同一次查询返回 epoch 与设备名，验证大规模在线计数与快照一致性 |
| 修改 | `services/device/internal/data/{device_query,export_task}.go` | 列表与导出共用固定列序扫描，在各自原有租户事务与连接池内读取 |
| 修改 | `services/device/internal/data/{auditor,connectivity_test,metrics_connectivity,product_catalog,product_catalog_test}.go` | 失败审计、状态标签、产品与 Topic 类校验和复核 |
| 修改 | `services/device/internal/service/{consumer_status,consumer_status_test,convert_device,convert_device_test,device,device_test,internal_targets,internal_targets_test}.go` | 模拟状态隔离、字段转换、调试 RPC、追踪与审计摘要 |
| 修改 | `services/device/server/{components,register_consumers,register_device,register_task,wire,wire_test}.go` | 校验 UPLINK 各分区，装配设备调试与状态消费，共享发布器并登记导入导出资源集合 |
| 修改 | `services/device/server/{authorizer_test,register_consumers_integration_test,register_device_integration_test,register_internal_integration_test,register_task_rig_integration_test,server_integration_test}.go` | 调用方、双副本乱序状态收敛、任务提交与回滚、缺失模拟主题时启动失败 |
| 修改 | `test/integration/device/{env_integration_test,main_integration_test}.go` | 服务级集成新增 UPLINK 与测试连接池预算 |
| 修改 | `test/go.mod` | 设备压测直接使用 pgx 和 PostgreSQL 测试容器，沿用原版本 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

- 含竞态检测与覆盖率的集成验证中，两个已有的 9 万行导出用例在读取首个 8 MiB 分片时遇到 15 秒超时。列表与导出改为按统一的设备列清单扫描，避免逐行调用 GORM 的列映射与反射。保留生产超时、分片大小和测试数据规模。集成测试补充全字段对照，并在任务提前结束时报告状态、步骤和失败原因。
- 长时故障验证使用独立的测试库，拒绝新连接并终止全部存量连接，持续满 5 分钟再恢复。这样可以隔离同一测试容器上的其他数据库。用例单独标记 `integration && chaos`。
- DR-5 的 `test/e2e/device_debug_test.go` 与 product 和 push 共用测试辅助函数，归入 [0165 联合验收](0165-p2-e2e.md)。DR-6 的设备专项由 SIM-6 调度，在首次断开至最后重连的 68 秒内采样，写入运行目录的 `device.json`。积压、DLQ 和在线集合由主流程核验。
- REST、gRPC、事件契约和调用方权限按既有 P2 设计实施，无新增迁移。服务无新增第三方依赖。压测和测试直接复用已有的 `github.com/jackc/pgx/v5` 与 `github.com/testcontainers/testcontainers-go/modules/postgres`（均为 MIT），用于只读观测和验证 PostgreSQL 17 的提交统计。

### 2.3 验证结果

- `services/device` 运行 `golangci-lint run --allow-parallel-runners --build-tags='integration,e2e,spike,chaos' ./...` 零告警。`go test -race -count=1 -shuffle=on -covermode=atomic -coverprofile="$TMPDIR/device3.out" ./...` 通过，biz 语句覆盖率 94.6%。
- 同目录运行 `go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/full3.out" ./...` 通过。验证了两个产品合计 10 万台在线时的未截断计数、10 万零 1 台时的截断与快照一致性、导出续传与上传中止、双副本乱序和重复状态收敛、真实 NATS 发布与任务推送。显式阻断 `debug_requested` 审计写入时没有发布，写满流和删除流分别返回 `UNAVAILABLE` 和带 mid 的 `TIMEOUT`。
- 同目录复跑 `go test -race -count=1 -v -tags integration -run '^Test(DebugDevice|DebugDevicePublishFailures|ExportResumeAndFrozenQuery|ExportAbortOnCancelAndFailure)$' -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/focused.out" ./server` 通过。两个导出用例分别耗时 22.86 秒与 28.22 秒。逐字检查日志，调试报文原文和 Base64 均未出现。
- `services/device` 运行 `go test -race -tags 'integration chaos' -timeout=15m -count=1 -v -run '^TestStatusDatabaseOutage$' ./server` 通过。数据库不可连接持续 5 分钟，期间 9 次重投，恢复后 epoch 为 8，无死信。
- `test` 运行 `go test -race -count=1 -tags integration ./integration/device` 和 `go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverprofile="$TMPDIR/load_i.out" ./load/device` 通过。后者覆盖 90.8%，使用监控权限读取到 3 次真实 COMMIT 的统计与 WAL 增量。`golangci-lint run --allow-parallel-runners ./e2e ./integration/device ./load/device` 零告警，`go test -tags e2e -c -o "$TMPDIR/e2e.test" ./e2e` 编译通过。
- 只将本任务的 `device3.out`、`full3.out` 和 `load_i.out` 置于验证目录，执行 `diffcover -base HEAD -dir "$TMPDIR/verified" -module-root github.com/linxin2429/Starling -min 80`，覆盖 457/484 个变更语句行（94.42%）。

独立双节点 Compose 全栈回归通过，包含设备生命周期、调试隔离与证书吊销。命令与用例清单核对见 0165。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

部署授权与监控见 0150、0162～0164，端到端隔离验证见 0165。重连场景需在有资源承载 10 万条连接的隔离环境执行 `make load SCENARIO=p2-reconnect-storm`。目前维持逐条 UPSERT，是否切换批量写入以第 12 节判定表的实测结果为准。
