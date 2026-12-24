# 0160 Go 设备连接与消息客户端

| 项目 | 内容 |
|---|---|
| 编号 | 0160 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/device-sdk.md) SDK-1 至 SDK-5、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 SDK-1 至 SDK-5 的验收要求，补齐从真实设备连接、上行提交确认、下行处理到断线重连的 Go 客户端。重点验证在进程存活、连接反复中断时，已入队的 QoS1 上报能够续发，十分钟内相同下行不会重复执行。

### 1.2 范围

- 在 `sdk/device-go` 交付 P2 设备能力，在 `test/integration/sdk` 与 `test/e2e` 验证实现与服务端的互通。
- P2 的上行队列只存于内存。持久化上行、网关子设备、OTA、动态注册等留到 P4，仓库外发布另行决策。

### 1.3 方案要点

- 每次拨号新建连接，按 MQTT 5.0 和 3.1.1 的原因码与退避规则自行重连。超限报文在读取固定报头后拒绝，始终验证服务端证书。
- 每条上报只编码一次，按配额和速率写出，收到 PUBACK 后再按需等待应用应答，重试保留原始内容。
- 需要应答的下行先分配应答名额，按 method 与 id 记录执行结果。服务调用可并发，属性与透传指令串行。可选文件存储以追加记录、同步与原子替换保留进程中断证据。
- 依赖依据为设计附录 B.1。MQTT 5.0 与 3.1.1 分别选用 `github.com/eclipse/paho.golang` v0.23.0 和 `github.com/eclipse/paho.mqtt.golang` v1.5.1（双许可，采用 BSD-3-Clause），WS 与 WSS 使用 `github.com/gorilla/websocket` v1.5.3（BSD-2-Clause）。只在传输适配层引入这些依赖。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | sdk/device-go 与 SDK 测试 |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 不引入平台迁移；设备端可选权限 0600 的本地去重文件 |

### 1.5 风险与回滚

进程重启会丢失尚未确认的内存上报，重复处理不可逆设备指令存在风险。停机或回滚前检查 `Pending()`、保留设备去重文件，确保同一身份只运行一份客户端。

### 1.6 验证方式

使用脚本化对端与 `testing/synctest` 验证协议和时序，在真实 broker 上验证各传输与故障恢复，补充竞态、模糊、存储故障、端到端和单连接容量测试。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0160-device-sdk.md` | 本记录 |
| 修改 | `docs/design/device-sdk.md` | 第 9.1 节补充本地关联 ID、发送前回调与重发原因 |
| 修改 | `sdk/device-go/{doc.go,go.mod}` | 包说明、依赖与本地 protocol 替换 |
| 新增 | `sdk/device-go/go.sum`、`sdk/device-go/{client,config,credential,downlink,errors,hooks,model,run,uplink}.go` | 对外 API、认证、会话管理、物模型校验与消息编码 |
| 新增 | `sdk/device-go/internal/{events,inbound,outbox,session,transport,peertest}/` | 回调数据、执行队列、上行状态机、退避、两种 Paho 客户端和脚本化 MQTT 对端，含包内测试 |
| 新增 | `sdk/device-go/dedup/{file,store,store_test}.go` | 内存与可恢复文件存储 |
| 新增 | `sdk/device-go/{benchmark,config,downlink,example,heartbeat,lifecycle,model,queue,raw,session,uplink}_test.go` | 使用示例、容量基准、签名向量、时序与故障测试 |
| 新增 | `test/integration/sdk/{broker,sdk}_test.go` | 真实 mochi、动态端口与临时 CA，双节点切换及本地复位测试 |
| 修改 | `Makefile`、`AGENTS.md`、`docs/architecture/platform-design.md`、`docs/standards/{testing,definition-of-done,layering}.md` | SDK 使用与 pkg、protocol 相同的 80% 覆盖率门禁，包外测试按模块统计 |
| 修改 | `test/go.mod` | 登记 SDK 与协议依赖及本地替换 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

- 模拟器需区分协议层否定确认、掉线重传和业务应答重试。新增可选的 `WithPublicationID`、`UplinkAttempt.SentAt` 和 `RetryCause`。透传业务应答可能先于 PUBACK 到达，`UplinkSending` 在每次尝试写出上报前同步提供 ID 和时间，包含 QoS0 和重发，排除下行应答。回调需支持并发、不可阻塞。这些信息只在设备进程内使用，不改变 MQTT 报文、跨服务契约或平台应答规则。
- 零值配置使用默认收尾时限，应用显式选择立即停止时使用 `WithDrainTimeout(0)`。收尾从取消时开始计时，网络写入阻塞时也会按时中止。队列只在新一轮 `Run` 开始时重置收尾标记，避免订阅成功回调与取消交错时写出排队上报。
- MQTT 3.1.1 库会将任何本地关闭的套接字视作已主动发送 DISCONNECT。适配层在非优雅停止时将 `net.ErrClosed` 转为连接中断，修复模拟器复位后收不到离线通知、积压无法续发的问题。
- 为降低批量在线设备的内存成本，握手函数在进入消息循环前返回，避免长期保存拨号配置所在的栈帧。MQTT 5.0 每次均使用 Clean Start 和零会话过期时间，Paho 在连接内管理在途状态，跨连接仅由 SDK 队列保留重发内容。未指定物模型和逐点采样时间时，按属性表一次性编码。
- WebSocket 测试由临时 HTTP 服务完成握手，便于绑定系统分配的端口和测试分帧。协议解析、认证与收发仍由仓库的 mochi fork 处理。重复下行由设备侧测试拨号器在首次收到真实指令后注入相同业务 ID 的副本。
- 端到端程序 `test/e2e/{device_sdk,raw4_script}_test.go` 随 0165 统一交付。本模块新增依赖许可证见第 1.3 节，间接引用的 `golang.org/x/net` 与 `golang.org/x/sync` 均为 BSD-3-Clause。

### 2.3 验证结果

以下命令在相应模块内执行，使用 Go 1.27.5 和 `GOMAXPROCS=2`。SDK 自身设置 `GOWORK=off`，集成复测用独立工作区将 mochi 指向 0146 最终快照，最后一次 SDK 集成复测使用 `GOMAXPROCS=1`。

| 命令或场景 | 结果 |
|---|---|
| `go mod tidy`、`golangci-lint fmt ./...`、`golangci-lint run --allow-parallel-runners ./...` | 通过，SDK 无 lint 问题 |
| `go test -count=1 -race -shuffle=on -timeout=120s -covermode=atomic -coverpkg=./... -coverprofile=... ./...`、`go tool cover -func=...` | 通过，SDK 全模块语句覆盖率 95.7% |
| `go test -race -count=50 -run '^TestDrainBeforeAttach$' -timeout 120s .` | 两种协议均通过。固定收尾先于 SUBACK 处理完成的顺序，确认排队上报只在下一次 Run 发出。修复前两种协议均在 DISCONNECT 之前写出 PUBLISH |
| `go test -run '^$' -fuzz '^FuzzJournal$' -fuzztime=65s -parallel=1 ./dedup` | 通过，576761 次执行 |
| `go test -run '^$' -fuzz '^FuzzDispatch$' -fuzztime=65s -parallel=1 ./internal/inbound` | 通过，812250 次执行 |
| `go test -count=1 -race -tags integration -timeout=120s ./integration/sdk`、`golangci-lint run --allow-parallel-runners ./integration/sdk` | 通过。八种协议与传输组合均可上线、上报和应答，其中 TLS/WSS 为双向认证。5000 条 QoS1 在断开、切换节点、首发否定确认与丢失确认下均送达，重复 ID 的报文内容保持一致 |
| `go test -race -tags integration -count=3 -timeout=45s -run TestLegacySocketReset ./integration/sdk` | 通过，3.1.1 本地 TCP 强制复位后可重连并排空积压 |
| `mochi --devices 120 --rate 120 --duration 12s --hold 2s --margin 1s` 配合 `simulator run` | 同一场景修复前 32 条 abandoned，修复后 37 次复位全部重连，abandoned 为 0 |
| `go test -tags e2e -run '^$' ./e2e`、SDK 端到端测试文件的 `golangci-lint run --allow-parallel-runners` | 联编及静态检查通过 |

执行 `go test -race -count=15 -run '^Test(SendingBeforeAck|QoS0|RetryCauses|DrainBeforeAttach)$' -timeout 120s .` 通过。两种协议均验证了透传业务应答先于 PUBACK 到达时，设备已能取得本地关联 ID。另核对 QoS0、重发和收尾交错的回调时机。

单连接基准执行 `go test -run '^$' -bench '^BenchmarkIdleConnection$' -benchtime=1x -count=3 .`。在 Linux amd64 上预建 512 对 `net.Pipe` 与脚本化对端，完成系统订阅后 GC，按 Go 堆和栈使用量的净增量换算每条空闲连接的均值。三轮平均如下，未包含 TCP 内核缓冲区、TLS、下行处理及积压。

| 协议 | goroutine / 连接 | 堆字节 / 连接 | 栈字节 / 连接 | 合计 |
|---|---:|---:|---:|---:|
| MQTT 5.0 | 3 | 6148 | 10475 | 16.2 KiB |
| MQTT 3.1.1 | 11 | 10044 | 41173 | 50.0 KiB |

另用 `go test -run '^$' -bench '^BenchmarkPropertiesWithoutModel$' -benchtime=500ms -count=3 .` 验证无物模型、无逐点采样时间的 16 个属性。整表编码每次分配 576 字节、37 次分配。用 `-overlay` 切换回优化前的逐点编码后，每次分配 2336 字节、56 次分配。两者均取三轮结果，未使用受机器负载影响较大的耗时作验收依据。

按 0165 的首轮分组，在独立双节点 Compose 环境中执行 `make e2e`。`TestDeviceSDK`、`TestRaw4SDK`、`TestRaw4ScriptVectors` 通过，未跳过。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

- 上行队列仅在当前进程存活期间保留，按计划在 P4 增加磁盘补传。设备需自行妥善保管和隔离可选的去重文件。
