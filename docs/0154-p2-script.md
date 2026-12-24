# 0154 脚本执行与进程隔离

| 项目 | 内容 |
|---|---|
| 编号 | 0154 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/script.md) S1 至 S4、S6 至 S7、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 S1 至 S4、S6 至 S7 的验收要求，为 P2 核心数据链路交付脚本执行与进程隔离。

### 1.2 范围

本次涉及 `services/script`、`configs/script.yaml`、`pkg/testutil/images.go`、脚本专属的端到端与负载用例，以及 `docs/design/script.md` 中的单副本容量实测。部署、告警和许可总表由对应改动交付，跨组件验收在联调时执行。

### 1.3 方案要点

- 按方法核对内部服务身份与授权，校验批内唯一 ID 及 JSON 对象，在脚本版本下合并回源并核对摘要。
- 按租户计算排队与执行额度，给尚未占用槽位的租户保留最后一个空闲槽位。区分脚本资源失败、普通失败和平台过载。
- 按 ADR-0042 在 Linux 受限子进程中编译和执行，采用父子进程两层时限、CPU 时间复核、内存硬限制及批末回收。每条消息使用独立运行时。
- 按设计附录 B.4 使用 goja（MIT，含朗讯宽松许可与 BSD-3-Clause）解释脚本，gobreaker/v2（MIT）控制熔断与半开名额。仅在沙箱导入 goja。
- S7 单副本容量验证提供显式的 24 小时内存测试入口，与短测共用受限容器和真实执行子进程。持续采样父进程与子进程的常驻内存、容器内存与失败计数，短测核验采样和退出行为。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | `services/script`、`configs/script.yaml` |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 不使用持久存储。各池使用独立容器，由父进程控制固定数量的执行子进程 |

### 1.5 风险与回滚

脚本异常可能耗尽内存、占满 CPU 或让调用方误判平台故障。先在非特权隔离环境验证超限向量，按池灰度。异常时停止发布并回滚对应池镜像与配置，无数据迁移。

### 1.6 验证方式

接口鉴权、沙箱与帧模糊测试、资源超限、熔断与恢复。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0154-p2-script.md` | 本记录 |
| 新增 | `services/script/go.{mod,sum}`、`cmd/script/main.go`、`conf/{conf,conf_test}.go`、`configs/script.yaml` | 独立模块、命令、身份、配额、资源与熔断配置 |
| 新增 | `services/script/internal/biz/{script,errors,admission,breaker,execute}.go`、`{admission,breaker,execute}_test.go` | 领域模型、按租户准入与调度、按版本熔断、预算划分和逐条判定 |
| 新增 | `services/script/internal/data/{source,metrics}.go` 及测试、`cache/{cache,cache_test}.go` | 以本服务身份回源、版本与摘要校验、正负缓存、指标与追踪 |
| 新增 | `services/script/internal/data/{process,frame,sandbox}/` | Linux 上限和进程时钟、帧协议、内建函数白名单、编译和执行、单元与模糊测试 |
| 新增 | `services/script/internal/data/executor/{child,exchange,pool,session}.go`、`{container,pool,vectors,worker}_test.go` | 受限进程池、跨进程计时、回收补充、真实容器超限测试 |
| 新增 | `services/script/internal/service/{service,service_test}.go`、`server/{server,worker}.go`、`server/{server,integration,capacity,profile}_test.go` | 四个方法、授权、健康检查、服务装配、集成测试与单副本容量基准 |
| 新增 | `services/script/server/{soak,soak_config,soak_profile}_test.go` | 显式启动 24 小时或短时内存测试，校验参数和采样点，保留每个子进程及容器内存与请求失败计数 |
| 新增 | `test/load/scriptproxy/{proxy,calibrate,proxy_test}.go` | 扣住目标租户的请求，等受测副本终止后重置 TCP 连接，记录受影响的调用方。独立观测指定租户每次 DecodeRaw 的完成时间、耗时、输入条数与 gRPC 状态，另提供 20 次脚本试跑的耗时校准 |
| 修改 | `pkg/testutil/images.go` | 测试与发布共用固定摘要的 distroless 运行镜像 |
| 修改 | `docs/design/script.md` | 补充内存与槽位的实测边界、单副本数据、追踪字段和内部端口签名 |
| 修改 | `.golangci.yml` | 依赖守卫将脚本引擎限定在子进程沙箱包内 |
| 修改 | `go.work` | 同步工作区模块及本地依赖，按模块独立整理版本与校验和 |
| 删除 | 无 | — |

goja 固定为 `v0.0.0-20261107161106-d6eaa50db8bc`，仅由受限子进程的沙箱引用。主许可为 MIT，随附 `ftoa` 的 Lucent 宽松许可与 `ftoa/internal/fast` 的 BSD-3-Clause。其间接依赖 regexp2/v2（正则表达式，MIT，附 Go 的 BSD-3-Clause 与 .NET 的 MIT 声明）、go-sourcemap（源码映射，BSD-2-Clause）与 google/pprof（profile 格式，Apache-2.0）详见设计附录 B.4。熔断使用已引入的 gobreaker/v2 v2.4.0（MIT）。Linux 资源控制复用 x/sys（BSD-3-Clause），采样与追踪复用 Prometheus 和 OpenTelemetry（Apache-2.0）。测试复用 testcontainers-go（MIT）和 Moby API（Apache-2.0）配置受限容器。

### 2.2 与计划的偏差

- 在 `RLIMIT_DATA` 外增加基于启动时 `VmSize` 的 `RLIMIT_AS`。单次向量通过后，连续申请 1 GiB 的附加压测仍观察到少量成功响应，因此同时限制进程新增的虚拟地址空间。重新核验时显式读取缓冲区长度，防止测试只观察到未使用的表达式。
- 三个慢租户同时追赶时，先启动的租户可能已经占了两个槽位。若已有至少两个租户在执行且其中一个占用多个槽位，最后一个槽位额外要求申请租户只有一批在途，降低三者占满全部槽位的风险。持续高负载时仍需按集群实测复核等待时间。
- 源码读取与槽位取得端口附带函数和脚本标识，供日志归因。业务接口、事件契约、固定时间上限与配置默认值保持不变。
- 单副本容量基准原有的时限和逐条耗时记录不适合连续 24 小时运行。长测复用同一套静态程序、真实 gRPC 和容器限制，单独设置测试时限，以累计计数替代逐请求耗时数组，避免测试驱动占用随请求总数增长。
- `test/e2e/script_test.go` 使用 SDK 组合用例的公用辅助函数，连同其他端到端场景归入 0165 统一联调。仅有解码入口时，逐项检查 JSON 应答、最新值和 TDengine 原始记录的值与采样时间。自定义 Topic 同时验证正常转换与异常时保留原文。跨服务压测编排与实际运行结果由 0166 记录。

### 2.3 验证结果

以下命令在相应模块中执行，使用 `GOWORK=off`。

- `services/script` 下的 `go mod tidy` 与 `go test -race -shuffle=on -count=1 -coverprofile="$TMPDIR/script-final-unit.out" -timeout=2m ./...` 通过，模块覆盖率 90.1%，领域层 95.3%，服务适配层 100%。内核文件打开事件检查确认编译或执行时均未读取相对路径、绝对路径所指的源码映射文件。
- `IOT_TEST_SCRIPT_CPUSET=0,2 taskset -c 0,2 go test -v -race -shuffle=on -count=1 -tags=integration -timeout=9m -coverpkg=./... -coverprofile="$TMPDIR/script-final-it.out" ./...` 通过，`go tool cover -func="$TMPDIR/script-final-it.out"` 汇总为 92.2%。覆盖真实签名令牌、回源合并、错误映射、三个批量方法全部逐条状态、16 MiB 响应和草稿入口识别。256 条死循环输入耗时 312 ms 后整批熔断，另一租户随后成功解码。
- 容器集成测试在非 root、只读根、无 capabilities、2 核 2 GiB 下执行。17 个执行向量和 6 个编译向量分别重复 20 次。共 460 次请求，22 次超过 110 ms，最长 152.30 ms，均小于 250 ms。验证了资源软硬上限、环境变量白名单、父进程退出时子进程自动回收、失控退出归因、同批后续条目和跨租户回收。另启动 6 个占用 CPU 的进程并执行 2 万次典型解码，无误判超时。父进程与容器正常退出。
- `go test -run '^$' -fuzz '^FuzzReadFrame$' -fuzztime=12s -parallel=2 ./internal/data/frame` 通过。在 `./internal/data/sandbox` 用相同参数分别运行 `FuzzEncodeBytes`、`FuzzErrorMessage` 通过，异常消息模糊测试两轮分别执行 34981、7322 次。
- `go test -tags=integration -run '^$' -bench '^BenchmarkReplica$' -benchtime=1x -timeout=6m -count=1 -v ./server` 完成两种核数的单副本测量。设置 `IOT_TEST_SCRIPT_CPUSET`，分别以 `-bench '^BenchmarkReplica$/^2$'`、`-bench '^BenchmarkReplica$/^4$'` 绑定逻辑核心 0、2 和 0～3 复核。四核基线 3000/3000 条成功，满载每秒 2108 条。申请 1 GiB 共 349 次，280 次逐条失败、69 次整批熔断，未返回成功。四种失控场景中正常租户各 300 条全部成功，P99 最大增量 5.58 ms。四个混合组中轻量租户各 3200/3200 成功，排队 P99 最高 26.29 ms。宿主过载时混合组有平台拒绝，详见[容量评估](design/script.md#12-容量评估)。
- `test` 下的 `go test -race -shuffle=on -count=12 -timeout=75s -cover ./load/scriptproxy` 通过，覆盖率 95.2%，含真实 TCP 断连、客户端熔断、正常转发、指定租户解码耗时与草稿校准。`go test -tags=e2e -run '^$' ./e2e` 完成编译检查。
- `go test -p=1 -run '^TestSoakConfig$' -count=1 -race ./server` 通过，包含 24 小时配置、短测配置和非法输入。运行 `IOT_TEST_SCRIPT_CPUSET=0 IOT_TEST_SCRIPT_SOAK_CORES=1 IOT_TEST_SCRIPT_SOAK_RATE=10 IOT_TEST_SCRIPT_SOAK_DURATION=30s IOT_TEST_SCRIPT_SOAK_INTERVAL=5s go test -p=1 -count=1 -v -tags=integration,scriptsoak -run '^TestReplicaSoak$' -timeout=5m ./server` 通过。单核 2 GiB 容器内的 7 个采样点均观察到 4 个子进程。解码、编码各 150 条全部成功，无子进程超限或重启。父进程 RSS、子进程 RSS 合计与容器内存采样峰值分别为 42788、138900、55400 KiB。RSS 含共享页，不能与容器计量直接相加比较。仅验证[连续内存测试方法](design/script.md#121-单副本连续内存测试)，未运行完整 24 小时。
- 补充日志重连时的样本回填后，以相同参数和 `-run '^(TestReplicaSoak|TestSoakProgress)$'` 复验通过。30 秒内每 5 秒完成 50 条，父进程、子进程合计与容器的内存采样峰值分别为 42552、133768、54428 KiB。两轮容器均正常退出并清理。
- `golangci-lint run --allow-parallel-runners ./...` 通过，在同一模块分别加 `--build-tags=integration`、`--build-tags=scriptload,scriptvectors` 通过。追加长测驱动后，以 `./server` 为范围，分别使用默认标签、`scriptload`、`integration`、`integration,scriptsoak` 复核，均无告警。`test` 下的 `golangci-lint run --allow-parallel-runners --build-tags=e2e ./load/scriptproxy ./e2e` 通过。

按 0165 的首轮分组，在独立双节点 Compose 环境中执行 `make e2e`。`TestScriptDataPlane`、`TestRaw4ScriptVectors`、`TestProcessorScriptCircuit` 通过，未跳过。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

0166 第三轮小基线的 30 分钟稳态有一次 `EncodeRaw` 子进程超时。此次按交接要求暂停新增诊断改动。下轮保留 50/100/250 ms 的预算，在父进程的超时日志中补充进入收发协程、写完请求、读完响应的分段时间和子进程 CPU 用量，不记录报文、脚本或设备信息。

单副本短测无法覆盖 30 分钟基线、24 小时内存、多副本降级、SCRIPT_RETRY 积压恢复和实际终止服务容器。绑定四个逻辑核心时，两个慢租户组有 1 条超时，三个慢租户组有 3 条超时，后者两种时长控制下还分别有 48、64 条返回 `UNAVAILABLE`。共享主机过载时，部分轻量租户也未能及时获得槽位。需结合 0165、0166 的全链路结果验收。
