# 0161 设备模拟器与结果核对

| 项目 | 内容 |
|---|---|
| 编号 | 0161 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/device-sdk.md) SIM-1 至 SIM-6、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 SIM-1 至 SIM-6 的验收要求，为 P2 核心数据链路交付设备模拟器与结果核对。

### 1.2 范围

本次交付 SIM-1 至 SIM-5、SIM-6 的场景文件及单机验证对端。压测环境、故障编排和跨组件验证单独联调。

### 1.3 方案要点

- 严格校验场景，按全局时刻和组内序号分片。每个设备通过 SDK 建连、收发和断开，按时间片开环调度。
- 按 DA-10 的 200 产品、每产品 5 个列集合核对要求，为纯属性场景提供显式的列集合数量选项。
- 经签名 REST 调用准备产品、脚本和设备并下发指令。凭据按批次落盘并同步，禁止把密钥写入报告。
- 以分钟窗口汇总设备侧记录，对照受限只读 TDengine 查询与北向接口，分别核对上行、在线集合、离线次数、指令与最新值。
- 核对状态与指令归档时双向检查缺失和多余，按产品清单校验超长属性记录，避免对整个产品重复扫描。验证停机窗口与超时处理。
- 为 `pkg/egress` 增加可选本地源地址，沿用现有解析和目标策略。支持多回环源地址，避免压测时耗尽临时端口。
- 按单机复测结果改进调度。保留每台设备的发送顺序，将批量断开与上行提交独立执行。验证队列边界、收尾时序与延迟统计。
- 为 `p2-script-alloc` 和 `p2-script-pool-down` 补充按阶段起点划分的每秒结果，以实际首次写出时刻关联注入窗口，核对恢复时限，不增加容量基线的聚合维度。
- 基于实际 PUBACK 记录成功重发，区分重复收到的指令和已经唯一执行且成功归档的重复指令。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | apps/simulator、configs/simulator、test/load/mochiserver、pkg/egress |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 按 SIM-1 至 SIM-6 对应设计实施，独立核对升级兼容性 |

### 1.5 风险与回滚

重点防范变更影响现有调用方。先在隔离环境验证，异常时关闭新增入口，回退对应应用与配置，保留已写入的数据，迁移只前滚。

### 1.6 验证方式

场景向量、凭据隔离、速率、结果比对和小规模演练。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0161-p2-simulator.md` | 本记录 |
| 新增 | `apps/simulator/{go.mod,go.sum,cmd/simulator/main.go}` | 独立模块、依赖与命令入口 |
| 新增 | `apps/simulator/assets/{assets.go,assets_test.go,json16.json,json32.json,json4.json,json8.json,raw4.js,vectors.json}` | TSL、脚本与两种编码的测试向量 |
| 新增 | `apps/simulator/internal/cli/{cli.go,cli_test.go,run.go,run_integration_test.go,verify.go,verify_integration_test.go}` | 命令树、执行、核对与真实适配器集成测试 |
| 新增 | `apps/simulator/internal/config/{config.go,config_test.go}` | 账号、脚本池和密钥装载 |
| 新增 | `apps/simulator/internal/biz/dispatch/{dispatch.go,dispatch_test.go}` | 下行与平台校时 |
| 新增 | `apps/simulator/internal/biz/fleet/{drive.go,fleet.go,fleet_test.go,queues.go,queues_test.go,shard_test.go,slot.go}` | 分片、连接、开环提交与断开控制 |
| 新增 | `apps/simulator/internal/biz/ledger/{device.go,device_test.go,raw.go,records.go,report.go,report_test.go,seconds.go,seconds_test.go,stats.go}` | 每设备计数、异步应答、按秒核对与分片合并 |
| 新增 | `apps/simulator/internal/biz/load/{generator.go,load_test.go,schedule.go}` | 时间片、配比与数据生成 |
| 新增 | `apps/simulator/internal/biz/provision/{provision.go,provision_test.go}` | 产品与设备的分批准备和续建 |
| 新增 | `apps/simulator/internal/biz/scenario/{action.go,model.go,scenario_test.go,timeline.go,validate.go}` | 场景解析、分片、时间线与动作校验 |
| 新增 | `apps/simulator/internal/biz/verify/{acceptance_test.go,commands.go,commands_test.go,diagnose.go,offline.go,presence.go,presence_test.go,uplink.go,uplink_test.go,verify.go,verify_test.go}` | 核对时序、设备在线集合、离线次数、指令与最新值 |
| 新增 | `apps/simulator/internal/data/credfile/{store.go,store_test.go}` | 设备凭据与证书的受限读写 |
| 新增 | `apps/simulator/internal/data/instrument/{metrics.go,metrics_test.go}` | Prometheus 指标 |
| 新增 | `apps/simulator/internal/data/netsim/{policy.go,pool.go,pool_test.go}` | 受控拨号、源地址池与模拟断线 |
| 新增 | `apps/simulator/internal/data/northbound/{client.go,client_test.go,commands.go,device.go,product.go,verify.go,verify_test.go}` | 签名平台请求 |
| 新增 | `apps/simulator/internal/data/recordfile/{reader.go,record_test.go,writer.go}` | 原子文件、压缩与读回 |
| 新增 | `apps/simulator/internal/data/sdkdevice/{broker_integration_test.go,downlink.go,factory.go,payload.go,payload_test.go,raw.go,raw_test.go,submit.go}` | SDK 适配、上下行和协议互通 |
| 新增 | `apps/simulator/internal/data/tdengine/{reader.go,reader_window.go,reader_window_test.go}` | 按产品与窗口执行的受限只读查询 |
| 新增 | `configs/simulator/{smoke,p2-baseline,p2-connector-kill,p2-debounce-kill,p2-reconnect-storm,p2-redelivery,p2-tdengine-outage}.yaml` | 冒烟、基线与故障场景 |
| 新增 | `configs/simulator/p2-script-{alloc,loop,medium,pool-down,slow,tenant}.yaml` | 脚本隔离与拥塞测试 |
| 新增 | `test/load/mochiserver/{fixture.go,main.go,main_test.go,README.md}` | 容量测试独立对端、一次性合成凭据与复现步骤 |
| 新增 | `pkg/egress/local_addr_test.go` | 本地源 IP 与目标限制回归 |
| 修改 | `pkg/egress/dialer.go` | `WithLocalAddr` 为指定的本地 IP 绑定由系统分配的端口 |
| 修改 | `docs/design/device-sdk.md` 第 6.6、6.7、8.2、11.2、11.3、12 节 | 有界并发调度、重发条件、记录字段、可选的 `column_sets` 字段与单机复测预算 |
| 修改 | `go.work`、`test/go.mod` | 同步工作区模块及本地依赖，按模块独立整理版本与校验和 |
| 删除 | 无 | — |

新增应用复用仓库既有依赖，直接依赖用途与许可证如下。

| 依赖 | 用途 | 许可证 |
|---|---|---|
| `github.com/google/uuid` v1.6.0、`google.golang.org/protobuf` v1.36.12 | 校验租户 ID、转码北向请求与响应 | BSD-3-Clause |
| `github.com/prometheus/client_golang` v1.25.0、`github.com/spf13/cobra` v1.10.2 | 指标与子命令解析 | Apache-2.0 |
| `go.yaml.in/yaml/v3` v3.0.5 | 严格解析场景与生成容量测试样本 | MIT、Apache-2.0 |
| `golang.org/x/sync` v0.25.0、`golang.org/x/sys` v0.50.0、`golang.org/x/time` v0.16.0 | 运行生命周期、文件描述符检查、北向请求限速 | BSD-3-Clause |
| `github.com/stretchr/testify` v1.12.1、`github.com/testcontainers/testcontainers-go` v0.45.0 | 断言、独立 TDengine 与只读适配器测试 | MIT |
| `github.com/mochi-mqtt/server/v2` v2.7.9 | 集成测试与容量测试对端，按 ADR-0020 指向仓库 fork | MIT |

### 2.2 与计划的偏差

- DA-10 要求 200 个产品、每个产品五种列集合。对纯属性分组增加可选 `groups[].column_sets`，未设置时沿用基线全列与半列的配比。
- `run` 先按 profile 校验固定物模型，逐条上行由平台的严格模式校验。保持 SDK 原有的队列、确认、重发与去重行为。
- 串行断开与提交会延迟后续设备的发送。每个分片保留一个时间片调度器，按设备序号分配至多 128 个提交协程，每个协程的队列最多放 64 个任务。临时断开使用独立队列，最多 32768 项。报文仍按每台设备的原顺序生成，延迟在调用 SDK 之前按原始时间片计算。多个协程同时为同组设备提交时，用原子比较交换保证每条真实应答只抵扣一次。分片失败会取消所有在途工作，正常结束时等待全部调度任务收尾。
- `verify uplink` 校验跨分片的产品归属、扩展属性计数与样本条数。基线、停机与多列集合场景均检查未确认、被拒绝、未归属的行和空样本，按各场景的预定类别检查是否产生了数据。两类停机试验允许缺少追踪，仍核对属性采样时间与设备库全部计数。
- `verify offline` 在停机场景同时核对 ONLINE 和 OFFLINE，拒绝跨状态重复 mid。其他故障按防抖余量和允许的降级检查 OFFLINE。`verify downlink` 对每个租户翻完指令列表后，按产品独立扫描归档，检查孤立、重复、缺失和内容差异。保留 `repeated_ids` 并单列 `repeated_executed_ids`，要求前两次接收都在运行区间内、执行一次、应答成功且归档唯一完整。各类别的实际和预期行数写入 `rows_by_kind`。
- 指令与状态按 5 分钟分段读取，超过 4096 行时对时间区间二分。单产品同一毫秒超过 4096 行时明确报错以避免截断。上行按产品与自然分钟分组，单条查询超时时按自然分钟缩小范围重查，单分钟仍超时即报错。抽样和缺口定位直接读取子表，仍带租户、产品、设备和时间条件。
- `test/load/mochiserver` 可直接生成一套独立凭据、配置和场景。为了测量压测端本身，校时请求也由这个对端按真实连接时间回答。它不访问北向账号、设备或数据库。
- 压测环境与跨服务故障编排由 [SIM-6 联调记录](0166-p2-load.md)说明。以下[单机容量验证](../test/load/mochiserver/README.md)只覆盖模拟器与回环 MQTT 对端。

### 2.3 验证结果

- 在 `apps/simulator` 以 `GOWORK=off` 执行 `go mod tidy`、`golangci-lint run --allow-parallel-runners ./...`、`golangci-lint run --allow-parallel-runners --build-tags integration ./...` 通过，两个构建标签组合均为 0 告警。
- `go test -race -shuffle=on -count=1 -coverprofile="$TMPDIR/unit-final.cover" ./...` 通过，模块语句覆盖率 82.3%，七个业务包覆盖率为 92.3%～100%。
- `go test -race -shuffle=on -count=20 -run "^Test(ConcurrentReplyCredit|VerifyArchiveIndependentOfPage|VerifyExtensionManifest|Downlink)$" ./internal/biz/load ./internal/biz/verify ./internal/biz/ledger` 通过。覆盖 32 个协程同时抵扣 1024 个分组的应答余额、第二次接收落在收尾期的归档、未启用扩展属性的产品意外出现扩展行等边界。
- `go test -v -race -shuffle=on -count=1 -tags integration -coverpkg=./... -coverprofile="$TMPDIR/integration.cover" ./...` 通过，`go tool cover -func="$TMPDIR/integration.cover"` 显示语句覆盖率 91.5%。在独立 TDengine 与受限查询适配器核对属性缺失、事件多余、跨租户隔离、追踪与指令归档。跨页读取 4098 行属性与 4097 行离线记录，页边界处有同毫秒不同 mid 的记录。空库配置错误与库不存在两组都退出 2，未生成缺失结论。
- 加入子表直读、分段查询和双向核对后，在 `apps/simulator` 以 `GOWORK=off GOMAXPROCS=2 taskset -c 13,15 go test -mod=readonly -race -count=1 -shuffle=on -timeout 4m -tags integration -coverpkg=./internal/biz/verify,./internal/data/tdengine -coverprofile="$TMPDIR/verify-it.cover" -v -run "^TestVerifyTDengine$" ./internal/cli` 复验，通过。TDengine 3.4.3.9 与只读 taosAdapter 用例耗时 27.48 秒，覆盖 5 个连续与稀疏自然分钟、跨产品、首尾裁剪、超量分组、同毫秒多行、分段、子表直读、缺表按零及租户隔离。与 `go test -mod=readonly -race -shuffle=on -count=1 -coverprofile="$TMPDIR/verify-unit.cover" ./internal/biz/verify ./internal/data/tdengine ./internal/cli` 合并后，TDengine 适配层覆盖 163 / 177，约 92.1%。
- `go test -run '^$' -fuzz '^FuzzScenario$' -fuzztime=60s -parallel=1 ./internal/biz/scenario`、`go test -run '^$' -fuzz '^FuzzRawFrame$' -fuzztime=60s -parallel=1 ./internal/data/sdkdevice` 通过。
- 单分片和四分片的 1000 台设备逐台比较各 30 条报文序列一致，分片分配无重复。回环 MQTT 5、3.1.1、TLS 双向认证、静默断开及首次建连未完成时退出码 4 的测试通过。
- `go test -race -count=3 -tags integration -run "TestDecodeFailureBeforePuback|TestRawOrderAndAmbiguity" ./internal/data/sdkdevice ./internal/biz/ledger` 通过。对端在发出 PUBACK 之前投递无 ID 的 6801 应答，模拟器用 SDK 的写前回调标记已发送的候选。每轮 4 条均配对为解码失败，未归属数与重复计数均为 0。
- 本地对端以 240 台和每秒 240 条运行 20 秒，分别执行单进程与四个 `simulator run --shard i/4` 进程再合并。两轮各确认 4800 条，480 个设备与类别组合的计数、序号增量、属性行数与最大确认序号均一致。
- 对端以 1000 台、每秒 1000 条运行 30 秒，单进程和四进程各确认 30000 条，2000 个设备与类别组合一致。调度延迟 P99 分别为 3.73、2.87 毫秒。
- 启用队列后增加 300 台同时断开，等待 5 至 10 秒后重连。模拟器每进程限制为 1 个逻辑处理器和 96 MiB Go 软上限。上述 1000 台的两轮各确认 30000 条，合并后的计数与序号仍然一致。
- 在回环对端用 120 台设备、6 个组执行 16 秒计量和 8 秒收尾，开启脚本场景的按秒聚合。单进程和四进程分别得到 144 个分组秒窗口、1920 次写出和 1864 条需要应答的成功上行，秒级直方图计数与按阶段统计一致。此项只验证结果聚合，未向真实脚本进程注入故障。
- `go test -race -shuffle=on -count=20 -timeout=90s -run "Test(Submit|Reset|Mute)" ./internal/biz/fleet` 通过。验证慢设备按序提交、工作队列的等待时间计入调度延迟、断开与上行并行、静默前等待提交完成、满队列取消与断开出错时退出。
- `go test -race -shuffle=on -count=1 -tags integration -cover ./internal/data/sdkdevice` 通过，覆盖率 86.9%。真实 MQTT 对端收到 30 条重发，原始字节均一致，对应 30 条全部得到成功 PUBACK。取消、仅尝试和尚未确认的回执没有计入成功重发数。
- 在 `test` 执行 `go test -race -count=1 -cover ./load/mochiserver` 与 `golangci-lint run --allow-parallel-runners ./load/mochiserver` 通过，覆盖率 80.2%。按照对端操作说明试跑 120 台、16 秒，确认 1920 条，运行有效。
- 在 `pkg` 执行 `go test -race -count=1 -cover ./egress` 与 `golangci-lint run --allow-parallel-runners ./egress` 通过，覆盖率 97.3%。
- 单机首次验证将模拟器和对端的 `GOMAXPROCS` 分别设为 4 和 2，10 万连接、每秒 1 万条、持续 10 分钟。第 200 秒断开 3 万台，120 秒后集中重连。600 万条均获确认，但另有 630 次非预期断开，调度延迟 P99 为 23.607 秒，峰值 RSS 为 4691544 KiB，运行按预期标为无效。随后减少常驻调用栈与每次上报的临时分配，并在保持全体同时离线至少 2 分钟的前提下分散重连。
- 第二轮由 `taskset` 将模拟器限制在 0、2、4、6 号 CPU，对端限制在 8、10 号 CPU，Go 内存软上限 4026531840 字节。峰值 RSS 降至 3993884 KiB，平均 1.66 核，计量期间约 1.93 核。3 万台同时离线 123.755 秒，未出现非预期断开。10 个分钟窗口各调度 60 万条，计量期间实际写出 5994172 条，收尾期写出 5828 条，全部确认。调度延迟 P99 为 1.484 秒，运行仍无效。重连与补发期间采样 12 秒，Go 垃圾回收辅助工作占 CPU 时间的 26.6%，串行断开占用调度协程 1.394 秒。
- 第三轮使用有界队列和 4093640704 字节（3904 MiB）Go 内存软上限。核心分配同第二轮，模拟器和对端分别设置 `GOMAXPROCS=4` 和 `GOMAXPROCS=2`。10 万设备以每秒 1 万条运行 10 分钟，3 万台同时离线 123.983 秒并全部恢复。峰值 RSS 为 3859008 KiB（3.680 GiB），平均 CPU 为 1.34 核，计量期间约 1.54 核，调度延迟 P99 为 44.78 毫秒。运行与合并均退出 0，操作说明中的 Python 校验通过。10 个分钟窗口均为 60 万条，调度超过 100 毫秒的有 20833 条，占 0.347%。计量期写出 5999985 条，收尾期写出 15 条，全部 600 万条均得到 PUBACK。要求平台应答的 5820174 条均返回 200，计量期写出到应答 P99 为 146.56 毫秒。断开动作从首台到末台用时 1.096 秒。最终在线 10 万，非预期断开、异常和透传未归属应答均为 0。

- 0166 在真实双节点开发栈执行 `make load SCENARIO=smoke`，空卷和保留卷重启后各通过一次。每次 6 台设备、351 条上行，在线集合、351 行属性、35 行事件和 60 行指令全部相符。

密钥扫描识别到两处连续数字、字母组成的测试产品标识。将 `internal/biz/verify/verify_test.go` 和 `internal/data/northbound/client_test.go` 的固定样例改为同长度且带明确测试前缀的公开产品标识，保留产品标识校验以及随机生成的测试签名材料。在 `apps/simulator` 执行 `GOWORK=off go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/sim-updated.out" ./...` 通过。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

- 10 万设备 REST 预置计时、真实网关限流及 30 分钟全链路负载以下游 SIM-6 运行记录为准。
