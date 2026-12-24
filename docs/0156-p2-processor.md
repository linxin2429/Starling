# 0156 设备上行处理与防抖

| 项目 | 内容 |
|---|---|
| 编号 | 0156 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已实现，规模验收见 0166 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/processor.md) PR-1 至 PR-6、PR-8、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 PR-1 至 PR-6、PR-8 的验收要求，为 P2 核心数据链路交付设备上行处理与防抖。

### 1.2 范围

实现 `services/processor`、`configs/processor.yaml` 及专属测试。服务消费 UPLINK、SCRIPT_RETRY 和 TIMERS，向运维人员提供三个脚本熔断接口。IAM 权限目录、apigw 路由、依赖服务的调用方清单和 PR-7 环境变更由各自的改动记录交付。P4 的上行不提前启用。

### 1.3 方案要点

- 先核对信封、消息头、来源及配置身份。按设备报文出现顺序校验取值，跨透传元素统一派生事件 ID。
- 模拟调试按第 6.9 节逐项过滤透传应答。验证含合法请求和越权应答的同一信封仍提交合法事件、推送和 403 追踪，且不能产生指令应答、上下线或下行送达。
- 一批中的非脚本消息与各租户的脚本消息并发处理。全部事件收到发布确认后才写去重窗口，实时推送与追踪独立计错。
- 验证同一批内各信封的发布调用、消息头和时延采样沿用本条父链路，隔离消息间的 baggage。通过单核基准核对重复解析与单组执行的开销，保留原有批配置、并发隔离、超时与异常处理。
- 按第 6.11 节核对消费者退出与连接关闭顺序。批次完成后统一等待主发布与 TRACE 两类在途确认，验证迟到确认、无确认、断连以及退出预算耗尽时的行为。
- 防抖登记按设备会话版本去重，到期按计划时刻和当前会话复核。调度与会话依赖故障时优先保证下线。
- 每个消费者独立维护暂停原因，流与产品配置故障时保留消息、探测恢复。脚本调用按池隔离，转存限制按租户执行。
- 熔断干预仅允许代租户的平台管理员访问，前置同步审计成功后写控制表，按序轮询到各副本。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | 新增 processor 可执行文件、gRPC、管理端口与两池脚本客户端 |
| API / proto 与事件契约 | 实现 ProcessorScriptCircuitService，以现有消息类型发布事件、追踪、下行及审计，无 proto 变动 |
| 数据库 / 迁移与部署 | 无业务数据库或迁移，Valkey 读写 `iot:proc:*`、只读 `iot:sess:*`，JetStream 使用既有流契约 |

### 1.5 风险与回滚

错误提前确认会丢失事件，错误重试会放大副作用。用逐条结果、确定性事件 ID、去重窗口和状态版本控制风险。异常时先阻止新增流量，停止拉取，等待在途批次，回退应用与配置，保留流和控制表。

### 1.6 验证方式

协议向量、重复消息、故障暂停、模拟注入、定时判定和权限。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0156-p2-processor.md` | 本记录 |
| 新增 | `services/processor/go.mod`、`services/processor/go.sum`、`services/processor/cmd/processor/main.go` | 独立服务模块与命令行入口 |
| 新增 | `configs/processor.yaml`、`services/processor/conf/{doc,conf,limits,tokens,conf_test}.go` | 默认值、池列表、密钥注入、时限与容量约束 |
| 新增 | `services/processor/server/{doc,server,wire,pipeline,admin}.go` | 服务身份、依赖装配、广播和消费者就绪、管理端授权和熔断干预 |
| 新增 | `services/processor/internal/biz/{doc,types,ports,errors,gate,pipeline,resolve,publish}.go` | 消费门、分组执行、分阶段时限、逐条确认与重试 |
| 新增 | `services/processor/internal/biz/{route,message,normalize,values,batch,raw,reply,dedup,script,load,status}.go` | 标准化、设备应答、去重、脚本转存控制与离线防抖 |
| 新增 | `services/processor/internal/biz/{override,override_sync}.go` | 干预的业务规则、版本复核与副本同步 |
| 新增 | `services/processor/internal/data/{doc,product_source,products,event,publisher,notify,circuit,streams,metrics}.go` | 缓存、序列化、JetStream 发布、原连接应答、熔断与指标 |
| 新增 | `services/processor/internal/data/{dedup,session,scheduler,script,override,override_product,audit}.go` | Valkey、会话读取、调度、脚本池、人工干预存储与审计 |
| 新增 | `services/processor/internal/service/{doc,consumer,envelope,override}.go` | 消费入口、消息头与信封核对、三条管理 RPC |
| 新增 | `services/processor/internal/{biz,data,service}/*_test.go`、`services/processor/server/*_test.go` | 单元、性质、fuzz、基准、真实中间件的集成和故障恢复测试 |
| 修改 | `go.work` | 登记 processor 模块 |

未删除文件。按 LAY-44 使用 `github.com/sony/gobreaker/v2` v2.4.0（MIT）实现依赖熔断。其余直接依赖沿用工作区的校验、协议、消息、缓存、追踪、指标和测试库。服务端只依赖本仓的 api、pkg 和 protocol。

### 2.2 与计划的偏差

- 各租户占用的脚本名额和过载处理在 `biz/load.go`，实际并发配额由 `pkg/scriptclient` 统一限制。按主题和租户组执行时，非脚本消息及其他租户可提前发布事件和应答。整批在 9.7 秒时结束仍未完成的操作，给消息层留出 300 毫秒返回逐条结果。
- 控制表使用独立 Valkey 客户端，禁用发生连接错误后的自动重发。两个客户端均启用 context 超时。先将控制表同步至本副本，再开始消费。普通上行的去重与会话查询使用另一连接池。
- 0165 首轮调试注入联调发现，发布计划把逐元素拒绝的追踪码 403 当成整封拒绝，导致模拟 `up_raw` 中合法属性一起丢失。按第 6.9 节将状态类信封的来源检查与上报的逐项校验分开。合法属性和事件照常等待发布确认，丢弃应答的信封保留 403 追踪，禁止改动真实指令。保留原端到端断言。
- 在每秒约 1000 条上报的小规模诊断中，EVENTS 消息头延续了单条信封的追踪，但异步提交时使用批次上下文，造成发布 span 和消息头分属两条链路。消费入口现在复用构造批次链接时提取的只读 `SpanContext`，不缓存请求上下文。EVENTS 与 SCRIPT_RETRY 使用对应信封的父链路提交，剥离批次 baggage。转存保留原始消息头。批次根采样由 0180 单独处理。
- 只有一个处理组、产品键或脚本调用时沿用当前协程。多个任务仍可并行，各自处理异常并等待全部任务结束。消费批次上限、凑批时间、并发度、各阶段预算与资源配额保持原值。
- 核对第 6.11 节时发现，nats.go v1.55.0 的 `jetstream/publish.go` 用独立订阅接收异步回执。`Conn.Drain` 会先清理这类订阅，只有普通请求的应答订阅推迟清理。为此在 `server/pipeline.go` 登记退出钩子，依靠 `pkg/app` 先等待消费者结束、再逆序清理的约定，在 NATS 关闭前等待回调完成。复用 EVENTS 与 SCRIPT_RETRY 合计 3072 个名额、TRACE 1024 个名额，正常批次不会等待其他批次。确认超时或连接关闭照常归还名额，应用退出期限更早时返回超时错误并继续关闭连接。
- 平台管理员未指定目标租户时在本人租户下核实产品，指定目标租户时以签发方确认的目标租户核实。三个方法对跨租户与不存在的产品都返回 `PROCESSOR_PRODUCT_NOT_FOUND`。部署与可观测配置由 0162 至 0164 记录，跨组件场景由 0165 和 0166 记录。

### 2.3 验证结果

以下命令在 `services/processor` 下以 `GOWORK=off` 执行。

- `go test -race -count=1 -shuffle=on -coverprofile="$TMPDIR/unit.cover" ./...` 通过。conf 覆盖率 100%，biz 96.0%，data 60.6%，service 86.2%，server 82.2%，命令行入口 0%。包括按每条消息的 traceparent 写入直方图 exemplar 的断言。
- `golangci-lint run --allow-parallel-runners ./...` 及加 `--build-tags='integration,chaos'` 两次均无告警。
- `go mod tidy -diff` 无差异。`go test -race -shuffle=on -count=1 -v -tags integration -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/int.cover" ./...` 通过，模块覆盖率 96.0%。EVENTS 写满、product 不可用和脚本池不可用各 10 轮，三个消费者观测到的最大投递次数均为 1。单分区删除 5 秒和 13 秒后重建各投递 4 次和 5 次，DLQ 为空。
- 异步发布压力用例先在高负载下暴露了测试计时问题。固定两秒的测试截止时间可能早于构造完 3072 条事件。现直接等 JetStream 报告 4096 个在途请求后取消等待，断言确认超时才回收名额。连续 10 轮停顿后，主发布和追踪的可用名额均恢复为 3072 和 1024。
- `go test -race -shuffle=on -count=1 -tags=integration -run '^Test(ReplayAfterRegistration|InterruptedCommit)$' -v ./server` 通过。验证登记后和发布后重投的幂等性，以及防抖内重连后再次断开时两次离线事件的身份。
- `go test -race -shuffle=on -count=1 -tags=integration -run '^TestEnvelopeTrace$' -v ./server` 通过。同一设备的两次上行分别使用不同采样链路，按报文 ID 核对 EVENTS、实时推送、TRACE 和设备应答均沿用各自的 trace ID。
- `go test -race -count=1 -timeout=15m -tags='integration,chaos' -run '^TestLongScriptOutage$' -v ./server` 两次通过。让健康检查保持可用、业务调用持续失败十分钟，恢复后才收到二进制应答。首轮等待 10 分 12.61 秒，SCRIPT_RETRY 投递 5 次。将测试替身的保活策略调至与 grpcx 一致后，复测等待 10 分 36.72 秒，投递 4 次。两次均解码 14 次，事件和追踪无重复，DLQ 为空。
- 过载集成用例缩小 SCRIPT_RETRY 至 1 MiB，同一租户发送 96 条 64 KiB 的报文，每条解码耗时 45 毫秒。一轮实测转存正文 460579 字节，采样时实际占用 463218 字节，67 条按租户配额降级为 6801，另一租户的上报与故障转存均成功。
- `go test -race -count=3 -shuffle=on ./internal/{biz,data,service}` 通过。在仓库根目录执行 `npx --offline --yes markdownlint-cli2@0.24.0 --no-globs docs/0156-p2-processor.md` 无告警。
- 调试注入回归在 `internal/biz/simulated_test.go`、`server/{peers,faults}_integration_test.go`。修复前复现合法事件未发送和失败未触发重试。修复后 `go test -race -count=3 -shuffle=on ./internal/biz`、`go test -race -shuffle=on -count=1 -tags=integration -run '^TestFailureIsolation$/模拟' -v ./server` 通过。后者用真实 NATS、Valkey 和脚本 gRPC 替身验证属性、实时推送、403 追踪、事件数以及未发布指令应答。另覆盖脚本重试流、拒绝元素排首位、读属性应答不能夹带属性、越权状态事件、来源伪造和发布失败后重投。测试按第 6.5 节区分属性实时推送与只写 EVENTS 的设备告警。
- 此次回归以 `go test -race -shuffle=on -count=1 -v -tags=integration -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/mixed.cover" -timeout=130s ./...` 复跑。首次仅新增的混合报文单测错误期待设备告警也实时推送，其余包均通过，其中 server 用时 107.726 秒。按第 6.5 节更正该单测后，`go test -race -tags integration -shuffle=on -count=1 -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/mixed-biz.cover" ./internal/biz` 和 `go test -race -count=1 -shuffle=on -coverprofile="$TMPDIR/mixed-unit.cover" ./...` 均通过，biz 覆盖率 96.1%。带 `integration,chaos` 的 lint 复查无告警。
- `go test -run '^$' -fuzz '^FuzzNormalize$' -fuzztime=5m -parallel=1 ./internal/data` 通过 471410 次。相同参数下 `FuzzRawElements` 通过 744203 次，补充保留非法解码报文的合法应答 ID 后复跑通过 527702 次。`./internal/service` 的 `FuzzTimerPayload` 通过 770447 次。
- `go test -run '^$' -fuzz=FuzzOverrideCodec -fuzztime=3s ./internal/data` 通过 3457 次。
- `go test -run '^$' -bench BenchmarkNormalize -benchmem ./internal/biz` 通过。AMD Ryzen 7 9800X3D、GOMAXPROCS=2 下，属性报文 4870 ns/op、2880 B/op、35 allocs/op，500 点批量报文 1221690 ns/op、1194896 B/op、5644 allocs/op。基准仅测单条标准化。
- `go test -race -shuffle=on -count=3 -run 'Override' ./internal/{biz,data,service}` 与 `go test -race -shuffle=on -count=1 -tags integration -run '^TestOverrideIntegration$' -coverpkg=./internal/biz,./internal/data,./internal/service ./internal/data` 通过。使用 Valkey 与 NATS 验证多副本同步、重启、表丢失、配额、审计前后失败和写入不确定性。

更新 processor 并保留开发栈数据卷重启后，执行 `make e2e E2E_FLAGS="-json -p 1 -timeout 15m"`，25 个用例全部通过。混合透传场景既收到合法属性，又保持追踪码 403 和原指令的状态、修订号及空应答。详见 0165。

#### 发布追踪和单协程路径复核

在原实现执行 `go test -run '^TestPublicationUsesEnvelopeTrace$' ./internal/data`，首条未采样信封的异步提交错误地使用已采样的批次 trace ID。修复后，23 项定向测试通过三轮竞态检查，覆盖同批采样与未采样消息、无效头与缺失头、发布上下文与消息头一致性、`tracestate`、原始转存头、取消与截止时间、单组异常、单脚本超时、脚本分批竞争及不同产品并发回源。`golangci-lint run --allow-parallel-runners --build-tags='integration,chaos' ./internal/{biz,data,service}` 无告警。

```sh
test_names='PublicationUsesEnvelopeTrace|BatchParentsPreserveDeliveryOrder|HistogramTraceExemplars'
test_names="$test_names|UnknownTypesAndBadMessages|Uplink|Timer"
test_names="$test_names|SingleGroupPanicIsolation|SingleScriptDeadline|ScriptBatchesProgressIndependently"
test_names="$test_names|ConcurrentProductKeys|BadConfig|BadModel|MissingModelRecheck"
test_names="$test_names|PoisonMessage|TenantDeadlineIsolation|RawAndOrdinaryProgressIndependently"
test_names="$test_names|ScriptDecodeFailures|ScriptBatchLimits|ScriptOverload|EncodingFailures"
test_names="$test_names|SimulatedRawMixedPublish|SimulatedRawMixedPublishRetry|RejectedRawEnvelopeNeverExecutes"
go test -race -count=3 -shuffle=on -run "^Test($test_names)$" ./internal/{biz,data,service}
```

前后版本均以 `GOMAXPROCS=1`、`GOWORK=off` 和 `nice -n 19 taskset -c 12` 执行。分别用 `go test -c -o "$TMPDIR/biz.test" ./internal/biz` 和 `go test -c -o "$TMPDIR/data.test" ./internal/data` 编译，按下表的正则与次数执行 `"$TMPDIR/$pkg.test" -test.run='^$' -test.bench="$pattern" -test.benchmem -test.benchtime="${n}x"`。前后交替五轮，取中位数。单次 CPU 时间由每个测试进程的用户态加内核态 CPU 时间除以迭代数，含进程启动。墙钟时长受同时进行的压测影响，仅作为对照。

| 包与基准正则 | 迭代数 | CPU µs/op 前 → 后 | 墙钟 ns/op 前 → 后 | B/op 前 → 后 | allocs/op 前 → 后 |
|---|---:|---:|---:|---:|---:|
| biz `^BenchmarkHandleSingleGroup$/^property$` | 20000 | 19.71 → 14.63 | 28329 → 20612 | 9328 → 9144 | 103 → 98 |
| biz `^BenchmarkHandleSingleGroup$/^raw$` | 20000 | 32.64 → 22.76 | 50725 → 33040 | 12120 → 11624 | 154 → 143 |
| data `^BenchmarkResolveOneHit$` | 100000 | 3.26 → 1.45 | 4935 → 1508 | 1504 → 1400 | 9 → 6 |
| data `^BenchmarkMessageContexts$` | 100000 | 3.29 → 1.18 | 4075 → 1840 | 2848 → 896 | 27 → 14 |

属性与透传基准使用内存端口，每轮清空去重记录。产品基准预热配置与编译缓存。追踪基准只计单条信封的批次链接提取和五次上下文恢复，原实现每次均重新解析消息头。上述结果不含网络、持久化和导出追踪的成本，整栈吞吐与尾延迟以 0166 为准。

#### 退出与异步发布确认

- `go test -race -count=3 -shuffle=on -run '^Test(PublisherDrainBudget|PublisherDrainConcurrentCompletion|PublicationUsesEnvelopeTrace|DrainBeforeConnectionClose)$' ./internal/data ./server` 通过。进程内 NATS 拦下 TRACE 回执，应用执行完发布清理钩子后、连接关闭前，连接仍正常且待确认数已清零。虚拟时钟覆盖 30 ms 的短退出预算、拒绝新发布、迟到的回调及并行归还最后两个名额。
- `go test -race -count=1 -tags=integration -run '^TestPublisherDrainNATS$' -v ./internal/data` 通过。隔离 NATS 上同时留下一条 EVENTS 和一条 TRACE，然后提前取消批次。先确认 EVENTS 时仍等待 TRACE，两个回执到齐才结束。两个回执都未返回的场景用时 5.00 秒，连接永久关闭的场景用时不足 0.01 秒。分别核对名额已归还、分区确认时刻及追踪失败计数。
- `go test -race -count=1 -tags=integration -run '^TestPressureRecovery$' -v ./internal/data` 复测通过，用时 53.34 秒。首轮占满 4096 个名额，连续十轮均在最终回调到达后恢复两类容量。`golangci-lint run --allow-parallel-runners --build-tags='integration,chaos' ./internal/data ./server` 无告警。

在 `services/processor` 执行 `GOWORK=off go test -mod=readonly -race -p 1 -count=3 -shuffle=on -tags=integration -run '^TestScriptRetryReplay$' -timeout=4m -v ./server` 通过，耗时 60.316 秒。调整测试类型位置后单轮复验和 `golangci-lint run --build-tags=integration,chaos ./server` 通过。`server/retry_replay_integration_test.go` 使用独立 NATS、Valkey 容器，覆盖共享、独占、退出中的旧池和模拟注入。真实消费端从 SCRIPT_RETRY 取得消息，故障转存后对从 DLQ 恢复的原始消息、新序号的重复消息和同序号的 NAK 补投逐项核对 ACK、去重计数与事件数。此项使用产品和脚本 gRPC 测试替身，在测试内按 data 契约恢复消息，运维 API 由 data 集成和端到端用例验证。

按本次交接要求，与收尾批次共用完整交付快照的 `make ci` 结果。静态检查、文档渲染、竞态测试、覆盖率门禁与密钥扫描通过。

### 2.4 遗留问题与后续事项

实际部署的 1 万条每秒、故障期间数据入库完整性和脚本租户隔离取 0166 的压测结论。模拟注入不写真实时序库、网关权限与 MQTT 设备联调取 0165 的全栈结果。P4 的网关打包与子设备会话不在本次范围。
