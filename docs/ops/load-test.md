# 本机压测与故障验收

本手册覆盖 P2 的单机部署和故障场景。负载与阈值见 [设备 SDK 与模拟器设计](../design/device-sdk.md) 第 6.12、15、18 节和 [数据面契约](../design/data-plane.md) 第 12 节。命令均在仓库根目录执行。主机需要 Linux、Go、Docker Engine、支持 `!override` 和 `!reset` 的 Compose v2、Bash、OpenSSL、jq 1.6 及以上版本和 flock。运行用户需要访问本机 Docker 的 Unix socket。请只在隔离的开发机执行。

## 1. 先验证日常环境

```bash
make up
make seed
make load SCENARIO=smoke
```

这一步只使用日常环境的 `demo` 租户。6 台模拟设备经映射端口连接第一个 connector，包含 MQTT 3.1.1、MQTT 5.0 和透传产品。稳态每秒 6 条上行、1 条指令，15 秒时核对在线集合，结束后核对上行、指令和归档。模拟器在宿主机运行，单独准备凭据。执行期间会创建应用、角色、产品和设备并写入测试数据。

若只做这一步，确认报告无需保留后在日常环境仍运行时执行 `make load-clean`。它会撤销 smoke 应用和密钥并删除关联角色，保留演示租户中的设备、产品与业务数据。**该命令也会删除当前工作树所属的整个压测项目和所有压测记录**。需要保留压测项目时，先保留 `tmp/load/` 并稍后统一清理。

## 2. 切换前检查

```bash
ulimit -Sn
ulimit -Hn
sysctl net.netfilter.nf_conntrack_max net.ipv4.tcp_max_tw_buckets
docker info --format '{{.DockerRootDir}}'
df -h . "$(docker info --format '{{.DockerRootDir}}')"
```

- 设备模拟进程的文件描述符上限至少为设备数的 1.1 倍加 1024。1 万设备至少 12024，10 万设备至少 111024。硬上限允许时可在当前会话执行 `ulimit -Sn 131072`。容器内 connector 设置为 131072。10 万设备要求 `net.netfilter.nf_conntrack_max` 至少 262144。两轮 10 万设备压测之间至少间隔 2 分钟，让上轮大量 TIME_WAIT 连接释放。
- 各 NATS 节点文件存储上限 64 GB，三节点满载约需 200 GB。还需考虑 Docker 镜像、TDengine、PostgreSQL、日志和 `tmp/load/` 的空间。先做小规模基线，根据实测增长量和剩余空间决定全规模验收窗口。压测脚本不修改内核参数、不清理宿主机磁盘。
- 请确认没有其他负载占用相同端口。四个接入节点使用宿主网络，MQTT 端口默认 1883、11883、21883、31883，gRPC 为 19021～19024，均只监听回环。simulator 和四个 connector 的管理端口 19120～19124 绑定 Docker 主机网关。62 个模拟器源地址来自 `127.0.64.0/26`，使用 Linux 的本地回环路由。
- 可用 `IOT_LOAD_PROJECT` 指定带后缀的项目名，例如 `starling-load-check`。额外端口通过 `IOT_LOAD_SIMULATOR_PORT`、`IOT_LOAD_CONNECTOR{1..4}_{MQTT,GRPC,ADMIN}_PORT`、`IOT_LOAD_NATS2_PORT`、`IOT_LOAD_NATS3_PORT` 设置，后两个默认 14222 和 24222。三个 NATS 节点、Valkey 和两台 device 的端口同时绑定回环与 Docker 网桥网关，供宿主网络的副本经内核 NAT 访问，不经过用户态 `docker-proxy`。默认 Docker 网桥无法自动识别时，可用 `IOT_LOAD_GATEWAY` 指定本机私网网关 IPv4。请在同一工作树、同一组环境变量下执行所有命令。其余业务端口和凭据复用 [本地环境](local-environment.md) 的 `deploy/compose/.env` 和 `make env` 生成的私有文件。

## 3. 启动独立项目并运行基线

标准部署默认启用遥测日志。P2 基线的处理时延只采集 `source="uplink"`，积压只检查 `processor-uplink`，两者均未覆盖遥测日志。复测历史 P2 基线时，在压测项目建流并启动后，使用该项目的管理配置执行 `iotctl nats telemetry close --all --execute`，按[遥测手册](telemetry-log.md)确认分区关闭且排空后再开始压测。

```bash
make down
make load-up
make load SCENARIO=p2-baseline-10k
```

`make down` 只停止当前工作树配置的日常项目并保留数据卷。压测脚本在日常项目仍运行、压测项目属于另一个工作树、工作目录与已有项目不匹配、已有压测命令占用锁时拒绝继续。独立项目默认名为 `starling-load`。基础部署和压测叠加文件由同一个 Compose 命令合并，服务健康检查与初始化完成后才返回。每个项目各自建立数据库和消息流，路由密码在本次压测目录中随机生成。脚本先启动三个 NATS 节点。各节点通过完整的 `/healthz` 后，脚本再通过首个节点的 `/jsz?streams=true` 检查元数据集群已有三个成员、元数据主节点已就绪、流清单齐全，且每个已有流都已选出主节点。新卷允许没有流。初始化任务随后按三副本建流。若节点持续未就绪，可在这三个容器的日志中检查路由连接、元数据选主、已有流与消费者是否追平，确认项目没有混用其他压测项目的数据卷。

压测集群关闭客户端地址通告。容器内业务服务使用三个 Compose 名称，宿主网络的接入和推送副本经网桥网关使用三个宿主端口，以便分散初始连接并在单节点停机时切换。每个 NATS 进程的 `GOMAXPROCS` 默认为 3，可在启动前用 `IOT_LOAD_NATS_PROCS` 改为其他正整数，设为空值时由运行时自动选择。取值依据见 [JetStream 设计第 6 节](../design/jetstream.md#6-节点-cpu-与并行度)。调优时记录每轮取值、宿主机负载及各节点的 CPU、路由和存储指标，保留三副本、文件存储与显式确认。叠加文件另外限制了各服务的 `GOMAXPROCS`，并用 `cpu_shares` 使 NATS、Valkey 与主链路在 CPU 争用时优先于观测组件，取值见[模拟器设计第 18 节](../design/device-sdk.md)。

用下列命令逐个检查运行状态。检查对象包括 `nats`、`nats-2`、`nats-3`，4 个 `connector-load-` 实例，processor、scheduler、command、data-writer、data-api、device 及每个脚本池各两个副本。第二个 device 服务名为 `device-2`。宿主网络的接入节点 1、3 通过 `IOT_DEVICE_GRPC_PORT` 访问第一台 device，2、4 通过 `IOT_LOAD_DEVICE2_GRPC_PORT`（默认 19025）访问第二台。两个端口绑定回环与网桥网关。这种静态分组仅适用于本机压测，单个 device 退出时其对应接入节点不会自动切换。两个 device 副本在本项目的租户配额为 12 万，允许 10 万模拟设备在线期间执行设备创建探针。设备专项仅在本项目给监控用户增加 `iot_device` 的 public schema 使用权，用于读取提交延迟。

```bash
docker ps --filter "label=com.docker.compose.project=${IOT_LOAD_PROJECT:-starling-load}" \
  --format '{{.Names}} {{.Status}}'
```

**设备会话管理仅在日常环境验证。** 按[模拟器设计第 18 节](../design/device-sdk.md)，4 个接入节点的 gRPC 仅监听宿主机回环地址。独立压测项目内，apigw 的 `dns:///connector:9000` 无法到达这些节点，`GET /api/v1/deviceSessions/{id}` 与 `POST /api/v1/deviceSessions/{id}:disconnect` 不可用。Compose 会等待 4 个接入节点的 HTTP 健康检查通过，网关自身的 `/readyz` 只检查路由表和 IAM 首次 JWKS 拉取。接入压测通过 MQTT 观察同身份接管，通过 Valkey 核实会话，模拟器通过 device 的在线设备列表核对在线集合。会话查询、主动断开和依赖会话查询的证书端到端用例应在日常环境执行。

每轮在准备和开始注入之前核对 8 个 UPLINK 分区均为 3 副本、有 leader 且其余两个副本同步。准备过程通过本机开发签发器取得平台令牌，建立含 `open_api` 的标准套餐租户、角色和签名应用，然后由 simulator 建立产品与设备，校验模型及连接地址。应用限流 200 次/秒，突发 400。批量开户时，登录和首次改密共用 IAM 每 IP 30 次/分钟的额度。遇到 HTTP 429 时，准备流程每 2 秒重试一次，最多等待 65 秒。独立项目使用压测专用租户，脚本场景使用真实池路由选择同池或异池租户。再次执行相同场景会复用已建立的身份，并按租户 UUID 复算脚本池。

小规模基线稳定后用 `make load SCENARIO=p2-baseline` 运行十万规模。预热 3 分钟，稳态 30 分钟，排空 5 分钟，另计准备、建连及核对时间。

三个 NATS 节点各有独立 exporter。启动后在 Prometheus 检查 `sum(up{job="nats"}) == 3`，并确认 `count(max by (stream_name) (jetstream_stream_last_seq{account_name="IOT",is_stream_leader="true"}))` 与完整流清单一致。选主时应等待下一轮抓取再核对，只抓单个节点会漏掉其他节点负责的流和消费者。日常项目只启用首个目标。

## 4. 选择场景

将表中名称传给 `make load SCENARIO=<名称>`。每次只运行一个场景。故障时刻以 simulator 写入 `shard-0/run.json` 的实际阶段起点为准。下表的相对时刻以稳态起点为零。

| 场景 | 负载或注入 | 主要判定 |
|---|---|---|
| `p2-baseline-10k` | 1 万设备，每秒上行 1000、下行 10 | 每分钟负载、行数与应答抽样、指令、P99 和分区积压 |
| `p2-baseline` | 10 万设备，每秒上行 1 万、下行 100 | 30 个稳态分钟的发送数各在目标 ±1% 内。处理与时序写入 P99 各低于 1 秒，最新值低于 300 ms。processor-uplink 待投递总数不超过 1 万且无持续增长 |
| `p2-baseline-single` | 基线流量集中于一个租户 | 与基线相同，供推送单租户验收复用 |
| `p2-connector-density` | 双租户基线全部直连一台接入节点，保留另外三台参与租约与回收 | 先按[单节点专项](../../test/load/connector/README.md#单节点十万-tcp-连接)启用隔离配置。核对十万连接、RSS、真实系统应答、业务指令、接入提交 P99 和基线各项 |
| `p2-reconnect-storm` | 第 1 分钟开始，10 万设备在 60 秒内断开，各自 8 秒后重连 | 尖峰第 10～60 秒内状态、定时器流量分别至少 3000、1500 条/秒。最后重连后 60 秒内 device-status 所有分区清空，并检查设备专项 |
| `p2-connector-kill` | 第 1 分钟终止第一个接入节点，保留到排空阶段后恢复 | 读取实际节点租约，过期后第 60 秒检查在线集合，最后重连不迟于终止后 120 秒，按设备检查写入 |
| `p2-debounce-kill` | 第 63 秒终止一个 processor 或 scheduler 副本，或停止 Valkey 130 秒 | 防抖截止时立即核对并写入 `verify-offline-deadline.json`，结束时再按降级计数复查离线记录。Valkey 场景还检查 processor-timer 死信 |
| `p2-redelivery` | 从上行、事件和定时器各类型抽取约 1%，延迟 30 秒复制。每个 durable 取至多 100 条已确认样本，经 data 死信重放。每分钟暂停一个接入节点 6 秒，共 5 次 | 重发上行获得肯定确认。重复收到至少 10 条指令，其中至少 1 条只执行一次并成功归档。重复的样本只来自属性设置，同一条服务调用重复收到即判失败。每个目标消费者确认后再核对一次在线集合 |
| `p2-tdengine-outage` | 稳态开始暂停读写适配器 30 分钟，继续发压 15 分钟 | 核对时序熔断、最新值、指令、状态、重投计数和恢复水位。恢复后 15 分钟内完成补写，检查含长属性的上行、离线、指令与死信 |
| `p2-data-column-sets` | 200 个产品分别轮换 5 种属性列集合，稳态 30 分钟，停机 30 分钟，恢复 15 分钟 | 检查稳态、时序故障期间最新值、恢复水位和最终行数 |
| `p2-script-loop` | 同一租户的 X、Y 使用相同脚本版本，X 死循环触发熔断后发布新版本 | X 返回 6801 或 6802，Y 全程成功，B 的 P99 增量小于 50 ms |
| `p2-script-alloc` | 原生函数、回溯正则、超大分配后，临时代理按租户 A 的请求中断指定脚本副本 | 逐副本日志核对熔断和退出次数。A 调用方侧熔断后停注入，B 在 60 秒内恢复，E 误伤后首个半开探测恢复，并核对 C 的时延和重投上限 |
| `p2-script-pool-down` | 停止一个脚本池的全部副本 10 分钟 | C、D 时延，A、B 补处理，处理积压，死信及最大投递次数 |
| `p2-script-slow` | A 的 1% 流量使用 45 ms 脚本，分普通、64 KiB 两种帧 | B、D 的 P99 增量不超过 50 ms，慢脚本过载返回 6801，大帧期间 SCRIPT_RETRY 至多占一半且上行不暂停 |
| `p2-script-medium` | A 的目标依次为 2、5、1.2 ms，各 5 分钟，最后只保留一个 processor | B、D 的 P99 低于 1 秒，各分区积压不持续增长 |
| `p2-script-tenant` | 透传流量归于 A，全部 processor 停止 2 分钟后恢复，再滚动重启脚本池 | 各阶段 A 全部成功，无预期之外的忙拒绝和过载转存 |

防抖故障需要分别运行三次。

```bash
make load SCENARIO=p2-debounce-kill FAULT=processor
make load SCENARIO=p2-debounce-kill FAULT=scheduler
make load SCENARIO=p2-debounce-kill FAULT=valkey
```

停止 Valkey 时刚好上线的设备，其 `command-status` 消息会在 5 次投递（约 10～15 秒）后进入死信（[command 设计](../design/command.md) 第 10.2 节）。`p2-redelivery`、`p2-tdengine-outage`、`p2-data-column-sets` 和 `p2-script-pool-down` 要求运行前没有任何死信，请先用平台接口 `dlqMessages/{sequence}:replay` 重放，或在停止 Valkey 之前执行这些场景。

重放场景在稳态第 7 分钟先核对一次在线集合并保留 `verify-presence-before-replay.json`。所有重放目标确认后、设备仍连接时再生成 `verify-presence.json`。在 `pipeline.json` 中检查 `replayed`、`repeated_ids`、`repeated_executed_ids` 和 `replay.connected`。

TDengine 故障先停止独立只读适配器，再暂停合并镜像中的写入适配器，保持 taosd 运行。自 `adapter_freeze` 观测写端，按两个适配器都已停机的 `adapter_stop` 至发起恢复的 `adapter_resume` 计足 30 分钟。发起恢复后的 15 分钟覆盖适配器就绪、8 个 UPLINK 分区确认、SCRIPT_RETRY 中已转存消息处理和各 EVENTS 分区的时序写入确认。每个写入消费者按过滤器取最后匹配的流序号，核对连续确认水位和未确认消息。重投不推进目标，终止和死信另行检查。补写耗时见 `catch_up_seconds`，排空后全量核对的 `verification_seconds` 单独列出。停机场景检查全部 45 个稳态分钟，多列集合场景分别检查 30 个稳态分钟、30 个停机分钟和 15 个恢复分钟，每分钟上行 60 万条，允许 ±1%。

两种停机场景的 `writer-outage.json` 记录两个写入副本的熔断时间、25 个消费者在关键时刻的状态、JetStream 通告和 TRACE 各分区保留的首个序号。检查 `pipeline.json` 中的 `outage.nak`、`outage.redelivered` 和 `outage.trace_evicted`。压测产品不开启调试，TRACE 只有异常报文与连接事件的追踪，`outage.trace_evicted` 为 0 属于正常结果，不影响判定。

- 开路前已投递的失败批次允许首次投递后 NAK 一次。首分钟每秒采样，按两个副本开路后首个服务端快照确定上界。最迟在对应分区没有在途拉取时完成结算。核对开路采样误差不超过 2 秒、在途拉取最长 5 秒、另留 2 秒采样时间。
- 停拉后至发起恢复，消费序号不得增长，消费者不得重建。恢复时按流、消费者和流序号配对每一条补投与第二次投递的 ACK，并核对确认进度和监控增量。未配对、重复、第三次投递、暂停期间重投均失败。
- 设备库的完整补写判定不包含 `iot_trace`。仅当 TRACE 的淘汰通告明确来自服务端容量限制，能匹配原投递且恢复前流首序号已经越过该消息时，才豁免该项补投。应用主动终止、其他流的淘汰和死信仍判失败。

慢脚本按每秒 9120 条验收，其中 A 占 1.096%。中等耗时场景每秒 10020 条，5 ms 阶段每秒 9520 条，A 占 5.252%。各阶段独立核对每组速率。崩溃场景中 E 用 40 ms 计算帧在 5 分钟内产生至少 100 批成功的慢解码，每批至少 13 条且超过 500 ms。代理终止进程的注入窗口更短，单列此窗口内的慢解码批次，并要求实际观察到同池 E 的调用与注入重叠。B 的首个成功应答须在停止注入后的 60 秒内返回，全部请求最终成功。E 若被误伤，熔断 5 分钟到期后给首次探测保留 2 秒 RPC 和 1 秒排队时间，首轮须恢复，后续完整秒段全部成功。

准备计算帧的场景会通过产品服务身份在真实脚本池校准每毫秒循环次数。按 B 每次成功上行的解码和应答编码两次执行修正计算耗时权重。结合 processor 的熔断切换日志和过载计数检查短暂暂停，排除人工干预。慢脚本、中等耗时和单租户场景在启动时要求 SCRIPT_RETRY 为空，执行均值偏离目标超过 15% 或 A 得到超时码时判为压力无效。脚本池必须有真实投递，最大投递次数按消费者 NAK 通告的最大投递次数加一计算，须小于 20。

满规模双租户与单租户基线同时按 [脚本设计 G10](../design/script.md) 检查 30 分钟的稳态。两个池各两个副本，检查 `timeout`、`batch_budget`、全部拒绝原因和熔断打开次数，任一增长即失败。缺少副本、采样缺口超过 20 秒、计数器复位或没有有效执行流量时，结果不能证明通过。核对 `pipeline.json` 中的 `steady.script_*` 指标和实际副本数。万设备小基线沿用原负载与 P99 检查。

积压每 5 秒检查一次，相邻采样和首末样本距阶段边界均不超过 6 秒。重连尖峰改为每秒检查，允许间隔 1.5 秒。每个分区和总计都按时间分为四段。若各段最低值严格递增且末段中位数高于首段，判为持续增长。样本达到 8 个时再检查后半段。死循环和三类资源耗尽各自最后四分之一窗口内应至少一次清空 UPLINK 积压。

## 5. 复用环境的专项

单节点十万试验须在启动前设置 `IOT_LOAD_CONNECTOR_DENSITY=1`，整个试验保持相同配置。按[接入专项](../../test/load/connector/README.md)依次验证容量与强制终止、摘流、业务稳态。记录进程 RSS、容器内存、交换区、CPU 限流和宿主机余量。出现换页、OOM、负载端资源不足或外部干扰时保留报告并排除该轮容量结论。切回普通基线时先停止独立项目再取消该变量。

专项从 `test/load/pipeline/environment.sh exec` 取得相同的压测工作树、项目和凭据。它会检查当前项目与互斥锁并构建宿主机模拟器。下列入口相互独立，切换大规模场景前需等待连接释放。

```bash
test/load/pipeline/environment.sh exec go test -count=1 -tags e2e -timeout 3h -v ./test/load/connector
test/load/pipeline/environment.sh exec go test -count=1 -tags e2e -timeout 3h -v ./test/chaos/connector
test/load/pipeline/environment.sh exec go test -count=1 -tags e2e -timeout 3h -v -run '^TestDataLoad$' ./test/load/data
test/load/pipeline/environment.sh exec test/load/command/run.sh quick
test/load/pipeline/environment.sh exec bash test/load/push/run.sh baseline
```

数据专项 `TestDataLoad` 在同一次双租户基线内验证 G5 的结构发布、G6 的查询延迟、G7 的大查询隔离。只统计当前稳态时段内目标设备与属性有值的查询。结果写入本轮 `data.json`，并复核稳态发送数与死信。请分别执行 `p2-baseline` 和两个停机场景核验独立的基线及故障恢复指标。

推送专项使用 iproute2 的 `ss` 检查端口占用。临时副本需要独立的 HTTP 与管理端口段，各 3 个连续端口。使用 `IOT_LOAD_PUSH_HTTP_PORT` 和 `IOT_LOAD_PUSH_ADMIN_PORT` 指定起点，默认分别为 18083、19096。黑洞实验用 `IOT_LOAD_TOXIPROXY_PORT`（默认 18474）和 `IOT_LOAD_TOXIPROXY_PROXY_PORT`（默认前者加一）。同机存在其他项目时，应为本次实验预留独立端口并沿用同一组环境变量。

接入专项见 [C11 验证说明](../../test/load/connector/README.md)，指令专项见 [负载与重连说明](../../test/load/command/README.md)，推送专项见 [本地环境第 13 节](local-environment.md#13-本机压测环境)。PG、JetStream 或网关的独立容量测试与上述整栈测试分别记录结果。

## 6. 留存结果与故障清理

- `verify` 的重查时限默认为 5 分钟，持续停机和 200 产品场景使用 15 分钟。模拟器子进程使用 `GOMAXPROCS=4`，Go 运行时内存软目标 `memory_limit_bytes` 设为 4093640704（3904 MiB），为其他常驻内存预留 192 MiB。是否满足 4 GiB 上限以实测 RSS 为准。
- 每次运行在 `tmp/load/<run_id>/` 写入当次场景、产品和设备预置耗时 `provision.json`、`shard-0/run.json`、`report.json` 和对应的 `verify-*.json`。观测积压时还有 `queues.json`。用 `pipeline.json` 中的 `event_ms` 核对真实故障时刻，用 `metrics` 复盘判据。上行、离线与指令报告的 `rows_by_kind` 分别给出预计和实际行数。每设备、每分钟、每类别行数与抽样记录共同构成核对依据。同一格内少一条又多一条可能抵消，结果不等同于逐报文身份校验。执行在准备阶段失败时可能只生成部分文件。
- `status=pass` 表示本场景全部检查通过。负载未达标、错过故障窗口、三副本未就绪或缺采样会得到 `invalid`，需要排除环境原因后重测。有效压力下指标或业务核对不通过为 `failed`，执行异常为 `error`。后三者都会使 Make 目标返回非零。原始 CLI 退出码 3、4 分别对应核对失败和运行无效。
- 凭据按场景放在 `tmp/load/scenarios/`，包括账号、应用密钥、设备口令和只读访问文件。工作目录权限 0700，凭据文件 0600。不要上传运行目录或把 Compose 展开结果写入日志。对外共享前从报告提取汇总数据。
- 在独立项目里只对本次运行临时静默 `IotCommandReplyUnmatchedSpike` 和 `IotMqStreamBufferLow{stream="AUDIT"}`，最迟 2 小时到期。Prometheus 目标文件为 `deploy/observability/prometheus/file_sd/load-test.local.yaml`。常规退出会自动删除发现文件、移除静默、恢复被注入的容器和 processor 的原始池地址。

如果测试进程被强制终止，先确认压测命令已退出，检查当前工作树的项目名和容器，再用 `make load-down` 停止并回收这些容器。核对发现文件确实来自该轮运行后清除残留文件，按 Alertmanager 中的运行编号撤销本轮静默。用 `make load-up` 重新创建容器，确认服务已就绪且积压排空后再测。不要手工删除仍需复用的 `tmp/load/project` 或 `nats.env`。

回到日常环境时先停止压测项目。

```bash
make load-down
make up
```

若需要保留压测卷、临时身份或结果，至此结束。确认无需保留后执行 `make load-clean`。若此前运行过 smoke 且日常项目未就绪，压测卷会先被清理，脚本保留本地记录并提示先恢复日常环境再执行一次清理，以便验证演示租户身份并撤销其临时应用。
