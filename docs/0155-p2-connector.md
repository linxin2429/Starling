# 0155 MQTT 接入与会话管理

| 项目 | 内容 |
|---|---|
| 编号 | 0155 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已实现，规模验收见 0166 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/connector.md) C1 至 C11、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 C1 至 C11 的验收要求，为 P2 核心数据链路交付 MQTT 接入与会话管理。

### 1.2 范围

- 实现 `services/connector`、`configs/connector.yaml` 与配套测试。P2 只装配 MQTT，复用 T2-1、T2-3 至 T2-6 及 T2-15，通过服务身份访问 product、device、pki 和 iam。
- C3 监听器在 `internal/service/mqtt/listener` 处理四种传输、受信 PROXY 来源与 TLS 证书更新。C4 的 X.509 绑定、签发者 CRL 验签与周期复核由 `internal/data/certificates` 处理。
- C4 准入包含基于 Valkey 的 GCRA 限流、节点令牌桶与黑名单热加载。C7 回收由所有节点观测租约，领导者以墓碑防止误恢复，等待离线事件提交后再清理索引。
- C6 包括租户启停同步、三个 DOMAIN durable、节点控制订阅与请求应答、会话接管、吊销和周期复核。
- C6 以真实 JetStream、Valkey 和 MQTT 会话覆盖三类 DOMAIN durable 的重复投递及 DLQ 重放。核对旧设备、旧租户状态和已吊销证书事件不会误断同名新设备、已重新启用的租户或密钥会话。
- 由消息库协作者补充 `pkg/mq/consumer.go` 和 `pkg/mq/consumer_ready_test.go`，通过 `Consumer.Ready()` 在全部分区建立 durable、订阅通告并启动消费后通知调用方，防止过早开放设备端口。
- 同步补充 `pkg/mq/broadcast` 的就绪通知。全部缓存失效广播完成订阅和服务端确认后，再允许设备接入。
- C8 包括 `internal/biz/downlink` 下的投递判定、广播和服务处理器，C9 包括 `internal/biz/admin`、`internal/data/management` 和两个管理 RPC 的注册与验证。
- C11 由设备 SDK 协作者在 `test/interop`、`test/e2e/connector_interop_test.go`、`test/load/connector` 与 `test/chaos` 实现互通验证、单节点压测和故障注入，与 SIM-6 共用压测环境。
- 按第 17 节将回收计时与适用范围补入 `docs/design/connector.md` 第 12 节及 `docs/protocol/device-protocol-v1.md` 附录 A。网关三副本吞吐量和集群故障实验随 0166 复核。
- NATS 与 Valkey 账号、网关路由、菜单、镜像、Compose、Helm、监控看板及联调由各自的改动记录跟踪。网关代理子设备、注册与 JITP 按既定范围推迟。

### 1.3 方案要点

1. 校验配置与密钥，核对分区与流。先续租、加载代标记、建立订阅，再启动四种监听。退出时先摘流，逐批断开并继续续租至连接事件确认。摘流等待覆盖在途 QoS1 和 QoS2 上行的确认写出，受提交时限约束。
2. 认证前后分别限速，签名与证书校验后核对设备和租户。登记脚本按代标记与吊销水位判定新鲜度，原子生成 epoch。按代次接管、复核和回收，已登记的会话即使没有发出 CONNACK 也发离线信封。
3. 分区独立管理提交状态，在 JetStream 确认后按序向设备写出成功回执。同名重建时按租户与设备 ID 隔离。管理接口先授权，踢线前后等待审计确认，按调用方的请求 ID 记录执行结果。
4. MQTT 使用已有的 mochi-mqtt v2.7.9 fork（MIT）。PROXY v1、v2 通过 `github.com/pires/go-proxyproto` v0.16.0（Apache-2.0）解码。复用 `github.com/gorilla/websocket`（BSD-2-Clause）处理 WS、WSS，`github.com/nats-io/jwt/v2` 与 `github.com/nats-io/nkeys`（Apache-2.0）签发每节点用户凭据。使用已有的 `golang.org/x/time/rate`（BSD-3-Clause）为每节点和连接提供令牌桶，使用 `go.yaml.in/yaml/v3` v3.0.5（MIT、Apache-2.0）严格解析黑名单。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | services/connector |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 无数据库迁移，新增 Valkey 会话、代标记、租户、租约、限流与请求去重键 |

### 1.5 风险与回滚

重点验证掉线、踢线与重连的交错，并防止缓存回源期间的旧结果覆盖吊销。回滚时停止准入、等待断开与信封确认，回退镜像与配置。不得直接删除在用的代标记与会话索引。

### 1.6 验证方式

协议互通、会话竞态、回执顺序、断链与恢复。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0155-p2-connector.md`、`configs/connector.yaml` | 记录与本地运行配置 |
| 新增 | `services/connector/{go.mod,go.sum,cmd/connector,conf,server}` | 入口、代标记重置、配置、节点凭证、装配、就绪与摘流，以及测试 |
| 新增 | `services/connector/server/{backend_integration_test,domain_replay_integration_test}.go` | 通过测试用 gRPC 服务切换同名设备身份，验证真实 MQTT 会话跨 DOMAIN 重投与死信重放 |
| 新增 | `services/connector/internal/biz` | 身份、会话及消息类型，`admission`、`auth`、`session`、`tenants`、`connevent`、`uplink`、`downlink`、`reaper`、`admin` 用例与测试 |
| 新增 | `services/connector/internal/data` | `registry` 与 Lua 脚本，`ratelimit`、`deviceauth`、`certificates`、`nodecontrol`、`tenants`、`management`、`publisher` 适配与测试 |
| 新增 | `services/connector/internal/{service,telemetry}` | 四种 MQTT 传输与引擎钩子、会话管理 gRPC、下行处理器、指标与日志，以及测试 |
| 新增 | `services/connector/internal/biz/{packet.go,session/{link.go,lifecycle.go,traffic.go,traffic_test.go,lifecycle_test.go}}`、`services/connector/internal/service/mqtt/engine/{engine.go,engine_test.go,publish.go,pubrec_test.go,matrix_test.go}` | 摘流等待 QoS2 确认回写，含阻塞、失败和重复报文的回归测试 |
| 修改 | `docs/design/connector.md`、`docs/protocol/device-protocol-v1.md` | 第 12 节与附录 A 补充单机回收实测、计时范围和设备重连约定，登记附录 B 修订记录 |
| 修改 | `pkg/mq/{consumer.go,broadcast/broadcast.go}` | 确认通告与广播订阅已到达服务端，并等待缓存重置或全部 durable 启动后通知就绪 |
| 新增 | `pkg/mq/{consumer_ready_test.go,broadcast/ready_test.go}` | 跨连接首条消息、异步权限拒绝、部分分区和缓存未就绪 |
| 新增 | `test/interop/{clients.go,matrix.go,matrix_test.go,relay.go,testdata/embedded.c}` | MQTT 3.1.1、5.0、嵌入式客户端与四种传输互通 |
| 修改 | `.golangci.yml` | 阻止领域层依赖 MQTT 协议引擎 |
| 修改 | `go.work`、`test/go.mod`、`test/go.sum` | 同步工作区模块及本地依赖，按模块独立整理版本与校验和 |
| 删除 | 无 | 无 |

本服务复用仓库内的 gRPC 与消息契约。第三方依赖除第 1.3 节所列外，复用 Cobra 作为子命令入口、protovalidate 校验消息、nats.go 访问 JetStream、Prometheus 导出指标、OpenTelemetry 传递采样上下文、gRPC 访问服务（Apache-2.0）。Google UUID、Protobuf、`golang.org/x/sync/errgroup` 分别负责 ID、编解码及并发任务（BSD-3-Clause），go-redis 提供单机与 Cluster 操作（BSD-2-Clause）。testify 与 testcontainers-go 用于断言和隔离真实依赖（MIT）。

互通测试使用 Paho Go MQTT 5.0 v0.23.0、Paho Go MQTT 3.1.1 v1.5.1、Paho Embedded C v1.1.0，均采用双许可中的 EDL-1.0（BSD-3-Clause）。C 客户端按固定版本及模块校验和获取，在测试临时目录编译，不分发二进制。

### 2.2 与计划的偏差

- 设计第 9.4 节所述的审计库限制已由 0131、0167 解除。管理员踢线前后调用 `audit.DirectRecorder`，复用身份提取与脱敏，每次都直接等待 JetStream PubAck。
- 首次双节点装配测试中，单个主节点一次提交全部 16,384 个代标记，在宿主高负载下触发网络超时。改为固定同一条主节点连接，每批 512 条，最后一次 `WAITAOF` 覆盖全部批次，成功后才替换本机观测结果。复测通过。
- 逐条清理回收条目在 `appendfsync always` 实验中 90 秒仅完成 33,726 条。改用按批 pipeline 执行带代次判断的释放脚本，依据逐项结果删除旧索引，保留新代次和损坏的条目。
- 初次检查租约后，跨槽写入索引也可能跨越租约有效期。新增受控时钟测试复现旧节点仍可登记的问题，登记前再次检查租约，过期则以零代次清理。已被回收的节点直接交给回收者处理。
- QoS2 上行提交成功后，mochi 在 `OnPublish` 返回后才同步写出 PUBREC。原先业务层先结束读取，摘流可能抢先断开连接。现在由 `OnPacketProcessed` 在写出、写失败或已放弃确认后结束本次读取。正常摘流最多等待提交时限，无需等待设备发送 PUBREL。会话等待确认期间只允许完成在途写入，接管、禁用和吊销可中断等待并立即断开。QoS1 仍通过有序队列跟踪写入。
- 共用 Compose 和压测环境的测试随 0165、0166 提交。本记录包含可独立运行的互通矩阵、节点集成和回收性能测试。
- 0165 热重启复测时，Embedded C 的 TCP 和 TLS 两个用例在等待下行时以状态码 5 退出。Paho 的 `MQTTYield` 为收包和发送 PUBACK 共用 250 ms 计时器，恰与设备状态查询间隔一致。驱动改用同一版本的 `waitfor` 等待完整 PUBLISH，沿用 12 秒命令超时，仍由 Paho 解析报文和发出确认。

### 2.3 验证结果

下列服务验证在 `services/connector` 下设置 `GOWORK=off` 执行。除单独说明外，验证仅使用测试自行创建的依赖实例。

- `go test -race -shuffle=on -count=1 -p 1 -timeout=3m -covermode=atomic -coverprofile="$TMPDIR/connector.unit" ./...` 通过。按 `go tool cover -func` 汇总单测语句覆盖 80.2%，其中业务层覆盖 1,859 / 1,948 条语句（95.4%）。
- `RYUK_RECONNECTION_TIMEOUT=1m go test -race -tags integration -coverpkg=./... -shuffle=on -count=1 -p 1 -timeout=3m -covermode=atomic -coverprofile="$TMPDIR/connector.it" ./...` 通过，模块语句覆盖 94.0%。首次默认运行时，限流测试创建 Valkey 容器遇到测试清理器 Ryuk 处于 `removing` 状态，延长其跨包重连等待后完整复跑通过。
- `go mod tidy -diff`、`go list -mod=readonly ./cmd/connector`、`golangci-lint run --allow-parallel-runners ./...` 与加上 `--build-tags integration,load` 的检查均通过。Gitleaks 对服务目录和互通套件扫描均未发现泄漏。对本记录和两份回填文档执行 `npx --yes --offline markdownlint-cli2@0.24.0 --no-globs docs/0155-p2-connector.md docs/design/connector.md docs/protocol/device-protocol-v1.md` 无告警。
- `go test -race -shuffle=on -p 1 -count=10 -coverprofile="$TMPDIR/session.unit" ./internal/biz/session` 通过，覆盖 94.6%，包含租约在索引与登记之间过期、收到回收通知和登记应答遗失。
- 用临时 `go test -race -mod=readonly -p 1 -count=1 -run '^TestDrainWaitsForQoS2Write$' -overlay=… ./internal/biz/session` 将 `EndRead` 恢复至业务提交返回时，复现 PUBREC 写出前连接就已关闭。修复后执行 `GOMAXPROCS=1 nice -n 15 go test -mod=readonly -p 1 -race -shuffle=on -count=10 -timeout=120s -run '^Test(Drain.*|QoS2.*|UplinkAndDelivery|GatewayResponseAndWill|NegotiationAndPublish|PublishResponseMatrix)$' ./internal/biz/session ./internal/service/mqtt/engine` 十轮通过。
- 受控时钟验证 QoS1、QoS2 两种确认完成顺序、摘流时限、四类踢线中断等待以及套接字断开。真实 mochi 读循环经 `net.Pipe` 暂停 PUBREC 编码，覆盖肯定确认、业务否认、ACL 拒绝和三种写失败，检查 PUBLISH 重复投递不会二次释放。协议矩阵同时覆盖 3.1.1 失败断开和 5.0 原因码。
- `GOMAXPROCS=1 nice -n 15 go test -mod=readonly -p 1 -race -shuffle=on -count=1 -timeout=120s -coverprofile="$TMPDIR/qos2.unit" ./internal/biz ./internal/biz/uplink ./internal/biz/session ./internal/service/mqtt/engine` 通过，四包语句覆盖率依次为 100%、88.6%、95.0%、95.0%。`GOMAXPROCS=1 nice -n 15 golangci-lint run --allow-parallel-runners --concurrency=1 ./internal/biz ./internal/biz/uplink ./internal/biz/session ./internal/service/mqtt/engine` 无告警。
- 分包执行 `go test -p 1 -run '^$' -fuzz "^$name$" -fuzztime=10s -parallel=1 "$pkg"`，`FuzzCombineReply` 25,315 次、`FuzzPropertyKey` 12,627 次、`FuzzPropertiesRoundTrip` 18,630 次均通过。另分别对 `FuzzProxyHeader`、`FuzzBlocklist`、`FuzzNodeControl` 运行 10 s，`FuzzSignedList` 运行 8 s，`FuzzCorrelationData` 运行 5 s，均通过。

- `go test -p 1 -tags integration -race -timeout=3m -count=1 -v -run '^Test(ConnectorNode|NodeFailureHandling|NodeRecoveryAndRevocation)$' ./server` 通过。在独立 Valkey、NATS、内存测试身份与实际 gRPC 服务端上启动两节点，覆盖服务令牌受众、MQTT 签名和上下行、设备确认、限额、跨节点接管、控制摘流、运维重置、端口冲突、墓碑、索引丢失和禁用事件。
- `GOMAXPROCS=1 RYUK_RECONNECTION_TIMEOUT=1m nice -n 15 go test -mod=readonly -p 1 -race -count=2 -shuffle=on -v -tags integration -run '^Test(DomainRedeliveryAndReplay|NodeRecoveryAndRevocation)$' -timeout 210s ./server` 两轮通过。`golangci-lint run --allow-parallel-runners --concurrency=1 --build-tags integration ./server` 无告警。
- `TestDomainRedeliveryAndReplay` 在隔离的 JetStream、Valkey AOF 和实际 MQTT 5 连接上运行。三个 durable 都在真实业务操作成功后分别注入临时错误和永久错误，核对同序号重投到第 2 次进入 DLQ。按原 subject、`ce-id` 和正文，以 `Nats-Msg-Id=<mid>-r1`、`Iot-Replay=1` 重放，收到 PubAck 后删除死信。等待 durable 确认并核对第 3 次业务处理，相同重放编号再次发布被 JetStream 去重。
- 同名重建后重放旧设备的 rev 5 吊销，旧 ID 的水位保持 6，新 ID 无水位，旧密钥重连被拒绝（0x86）。租户重新启用到版本 6 后重放版本 5 的停用，仍为启用。证书吊销的原投、重投和重放均触发绑定失效与 CRL 刷新请求，密钥会话持续在线。三种场景都核对原连接 ID、epoch、节点索引、QoS1 确认与 UPLINK 事件。本用例在接入侧按契约构造重放消息，data 重放 API 的鉴权和审计由该服务验证。
- 同套件的 `TestScopedNodeIdentity` 在真实 NATS operator 模式下验证用户 JWT 只能订阅本节点下行和控制主题。管理接口的独立集成测试使用真实 JetStream、单机及单节点 Cluster，占位应答丢失、执行中取消与审计失败均通过。
- 监听与节点控制组件执行 `go test -race -tags integration -shuffle=on -count=1 -cover ./internal/service/mqtt/listener ./internal/data/nodecontrol` 通过，覆盖 95.9% 和 97.5%。测试覆盖证书链错误保留旧配置，五类控制动作、三个 durable、重投和死信。
- `go test -race -shuffle=on -count=20 -cover ./internal/biz/reaper` 通过。另在实际 Valkey 单机与单分片 Cluster、NATS JetStream 上执行 `go test -race -shuffle=on -count=2 -tags integration -run '^TestReaper(Registry|Recovery)$' ./internal/data/registry`，覆盖真实回收、重连、损坏与修复、独占实例清空及索引丢失。
- `go test -count=1 -tags 'integration load' -run '^TestReaperCapacity$' -v ./internal/data/registry` 在独占单机实例上从首次扫描到清理完成用时 29.454 秒，回收 50,000 条，平均 1,697.6 条/秒。已核对流中消息总数、指标及索引清理。此计时不含选主和观察期。
- 分包运行 `go test -race -shuffle=on -count=20`，设备证书验证带 `-tags integration` 覆盖真实 ECDSA 签发链、CRL 倒退与恢复、限速复核，语句覆盖 95.6%。租户状态的业务和数据包分别为 100%，另通过 AOF 与内存 gRPC 两页快照恢复、版本跳变和落盘不足拒绝测试。
- 在 `pkg` 执行 `go test -race -shuffle=on -count=20 -run '^Test(Broadcast|Consumer)Ready' ./mq ./mq/broadcast` 及 `go test -race -shuffle=on -count=1 -cover ./mq ./mq/broadcast ./iamclient ./productclient ./deviceclient` 均通过，五包覆盖分别为 96.2%、98.6%、97.4%、98.6%、100%。两项消息库改动的局部 lint 均通过。
- 在 `test` 指向 0146 完整 fork 的临时工作区执行 `go test -tags integration -race -cover -count=1 ./interop` 通过，覆盖 91.0%。共十二种组合，含 QoS 0、1、2、延迟确认、双向同报文标识符和优雅断开。`go test -tags integration -fuzz=FuzzReadPacket -fuzztime=65s -parallel=1 -run '^$' ./interop` 通过。
- 在回环连接上，订阅完成后 250 ms 下发报文，修复前 32 次全部以状态码 5 退出。分别在 100 ms 和 300 ms 发送报文头与正文，8 次均未收到 PUBACK。修复后 40 次均收到确认并正常退出。新增 `TestEmbeddedDelayedPublish`，由真实 mochi 间隔 300 ms 写出报文头与正文，核对回调、一次 PUBACK 和正常断开。在 `test` 执行 `GOWORK=off go test -tags integration -mod=readonly -race -count=5 -timeout=90s -cover ./interop`，新增回归和原十二组互通矩阵全部通过，语句覆盖 91.4%。

按 0165 的首轮分组，在独立双节点 Compose 环境中执行 `make e2e`。`TestConnectorInterop`、`TestConnectorLifecycle`、`TestPKIOverGateway` 通过，未跳过。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

两节点 Compose、证书吊销和跨服务授权场景由 0165 验证，长时负载、三副本网关吞吐及故障注入由 0166 验证。本记录的单机计时只覆盖回收阶段。集群端到端离线耗时、单连接内存、接管延迟、重连时限与回源峰值需按同一环境的实测结果回填。P2 对网关的 `combine/*` 返回 501，子设备代理和动态注册保留至 P4。
