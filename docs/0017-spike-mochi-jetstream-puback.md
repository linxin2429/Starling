# 0017 技术验证①：mochi-mqtt 同步提交 JetStream 后回 PUBACK、跨节点踢线与下行回执

| 项目 | 内容 |
|---|---|
| 编号 | 0017 |
| 日期 | 2026-11-08 |
| 阶段 | P0 |
| 状态 | 已完成 |
| 关联 | 设计文档 §5.4、§5.6、§5.7、§5.8、§10 P0；[0004 项目交接](0004-project-handoff.md) §3.5.1「技术验证①」；ADR-0007、ADR-0008；[设备接入协议规范](protocol/device-protocol-v1.md) 4.8、4.9、11.5、11.7 节；ADR-0020 |

## 一、计划

### 1.1 背景与目标

ADR-0007 选定 mochi-mqtt v2.7.9 作为 MQTT 协议引擎，ADR-0008 规定 QoS1 上行的提交点是「JetStream PubAck 之后才回 PUBACK」，集群语义（会话注册表、epoch、跨节点踢线）由平台自建。这些都还没有经过实测。技术验证①要回答：

1. 在 mochi 的 `OnPublish` 钩子中同步等待 JetStream PubAck 是否可行，对吞吐与延迟的影响有多大（并发客户端数、payload 大小，同步等待 / 不等待 / 批量异步三种提交方式）；
2. JetStream 不可用时设备端的实际行为（不回 PUBACK、设备重发、`Nats-Msg-Id` 去重），能否做到零丢失与幂等；
3. 两个 broker 实例共享 Valkey 会话注册表、经 NATS 节点 subject 传递踢线指令（epoch 用 INCR、写入用 Lua CAS）能否保证同一 ClientId 只保留最新 epoch 的会话，包括并发上线竞态；
4. QoS1 下行能否用 `OnQosComplete` 产生「已送达」回执；
5. mochi 上游的维护状态，以及是否需要 fork 到 `third_party/`。

结论写入 ADR-0020；结论影响设计 §5.7 / §5.8 或协议规范时同步修订。

### 1.2 范围

- 做：
  - `test/spike/mqtt/`（test 模块）：基于 mochi v2.7.9 的接入节点原型——认证占位与 ACL、`OnPublish` 提交（四种提交方式与两种失败策略）、Valkey 会话注册表（INCR + Lua CAS 写入 / CAS 删除）、本地会话表与踢线（`iot.node.{node}.ctl`）、对账兜底、下行请求-应答（`iot.down.{node}`，`DownlinkMessage` / `DeliveryAck`）与 `OnQosComplete` 回执。
  - 单元测试（不加 tag，随 `make test` 运行）：进程内 NATS（`pkg/testutil/mqtest`）+ miniredis + paho 客户端，覆盖原型主要路径。
  - 技术验证用例（build tag `spike`）：testcontainers 启动 `nats:2.15.2` 与 `valkey/valkey:8.1.11`，覆盖提交点、JetStream 故障注入（经可控 TCP 代理）、跨节点踢线与并发竞态、下行回执、基准矩阵；`make spike-mqtt` 一键运行并清理。
  - ADR-0020（MADR）、ADR 索引；必要时修订设计 §5.7 / §5.8 与协议规范。
- 不做：
  - 生产级 connector-mqtt（真实认证、限流、节点租约与 leader 回收、TLS、WebSocket、指标与看板属于 P2）。
  - 真正 fork mochi 到 `third_party/`（本次只给结论与补丁范围，fork 在 P2 落地 connector 时执行）。
  - 三副本 JetStream 集群的性能数据（本次单节点，三副本在 P2 压测中补测）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph proc["测试进程"]
    D1["paho 3.1.1 / 5.0 客户端<br/>基准用原始 MQTT 客户端"]
    A["节点 A<br/>mochi v2.7.9 + 钩子"]
    B["节点 B<br/>mochi v2.7.9 + 钩子"]
    X["故障代理<br/>正常 / 黑洞 / 丢回包"]
    P["模拟 processor<br/>按 mid 与报文去重计数"]
  end
  subgraph ctr["容器（project 标签 iot-spike-mqtt）"]
    N["NATS 2.15.2 JetStream<br/>UPLINK_{p}"]
    V["Valkey 8.1.11<br/>会话注册表"]
  end
  D1 --> A
  D1 --> B
  A --> X --> N
  B --> N
  A <--> V
  B <--> V
  N -- "iot.node.{node}.ctl / iot.down.{node}" --> A
  N --> P
```

- 提交方式：`none`（不写 JetStream，基线）、`nowait`（异步发布不等 PubAck 即回 PUBACK）、`sync`（钩子内同步等待 PubAck，超时内用同一 `Nats-Msg-Id` 重试）、`pipelined`（批量异步：钩子异步发布后返回 `ErrRejectPacket`，PubAck 到达后按接收顺序自行写 PUBACK，单连接可有多条在途）。
- 失败策略：`nack`（协议规范 4.8 节：MQTT 5 回 PUBACK 0x83，3.1.1 断开）与 `withhold`（只为验证「不回 PUBACK、等设备重发」这一假设）。
- 会话注册表：`INCR` 生成 epoch；Lua CAS 只在新 epoch 大于已登记 epoch 时写入并返回旧会话；断开时 Lua CAS 只删除自己的 epoch；节点之间经 core NATS 请求-应答踢线，丢失时由周期对账兜底。
- 下行：`OnQosPublish` 记录「报文标识符 → 下行 mid」，`OnQosComplete` 产生「已送达」回执；同时验证 mochi 入站 / 出站报文标识符共用一个 inflight 表的问题。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（仅 test 模块） |
| API / proto | 无（复用 `UplinkEnvelope`、`DownlinkMessage`、`DeliveryAck`；契约缺口写入 ADR） |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | Makefile 新增 `spike-mqtt`；test 模块新增依赖 mochi-mqtt v2.7.9、paho.mqtt.golang、paho.golang、go-redis、miniredis、nats.go 及 testcontainers 的 nats / valkey 模块 |

### 1.5 风险与回滚

- 风险：基准数据受本机（WSL2）与单节点 JetStream 影响，只用于比较提交方式的相对差异；testcontainers 依赖本机 Docker。缓解：固定镜像版本，报告中注明环境。
- 回滚：删除 `test/spike/mqtt/`、Makefile 目标与新增依赖即可，不影响其他模块。

### 1.6 验证方式

- `make ci` 全绿（含新代码的 lint 与单测、变更行覆盖率）。
- `make spike-mqtt` 实际运行全部技术验证用例与基准矩阵，容器在结束后被清理。
- ADR-0020 记录实测数据与结论。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `test/spike/mqtt/doc.go` | 包文档：原型范围与验证项 |
| 新增 | `test/spike/mqtt/config.go` | 节点配置：提交方式、失败策略、Nats-Msg-Id 取值、超时、在途上限、对账间隔、冲突规避开关 |
| 新增 | `test/spike/mqtt/identity.go` | 设备身份（{pk}.{dn}）解析、ID 确定性派生与系统 Topic ACL |
| 新增 | `test/spike/mqtt/registry.go` | Valkey 会话注册表：INCR epoch、Lua CAS 写入与删除、pipeline 批量读取（hash tag 同槽） |
| 新增 | `test/spike/mqtt/session.go` | 本地会话表、上线登记与接管（本地断开 / 跨节点踢线请求-应答）、上线复核、周期对账、断开清理 |
| 新增 | `test/spike/mqtt/uplink.go` | OnPublish 提交：none / nowait / sync / pipelined（按序 PUBACK、在途背压）与 nack / withhold 失败处理 |
| 新增 | `test/spike/mqtt/downlink.go` | `iot.down.{node}` 下行（`DownlinkMessage` / `DeliveryAck`）、OnQosPublish / OnQosComplete 回执、报文标识符冲突规避 |
| 新增 | `test/spike/mqtt/hook.go` | mochi 适配钩子 |
| 新增 | `test/spike/mqtt/node.go` | 节点装配（mochi 能力配置、监听、订阅、对账协程、计数器、受管协程） |
| 新增 | `test/spike/mqtt/faultproxy.go` | 可控 TCP 故障代理（正常 / 黑洞 / 丢回包） |
| 新增 | `test/spike/mqtt/*_test.go`（不带 tag） | 单元测试：进程内 NATS + miniredis + paho 客户端，随 `make test` 运行 |
| 新增 | `test/spike/mqtt/*_spike_test.go` | 技术验证用例（build tag `spike`）：testcontainers 容器、故障注入零丢失、withhold 行为、跨节点踢线与竞态、下行回执与冲突、基准矩阵与报告 |
| 新增 | `docs/adr/0020-mochi-jetstream-puback-verification.md` | ADR-0020：实测结果、结论与 P2 落地约定 |
| 新增 | `docs/0017-spike-mochi-jetstream-puback.md` | 本改动记录 |
| 修改 | `test/go.mod`、`test/go.sum`、`go.work.sum` | 新增依赖（见下表）与 `make tidy` 结果 |
| 修改 | `Makefile` | 新增 `spike-mqtt` 目标（`-race` 验证用例 + 非 `-race` 基准，输出结果汇总，按标签兜底清理容器） |
| 修改 | `docs/architecture/platform-design.md` | §5.7 增加会话登记与接管（含被取代连接的隔离）、下行回执约定（含发送配额暂存缺陷）与 mochi fork 说明；§5.8 增加上行提交方式、失败处理与去重分层 |
| 修改 | `docs/protocol/device-protocol-v1.md` | 2.10 节补充并发连接中较旧连接的拒绝（0x88 / 0x03）；4.8 节按实测改写 connector 实现要点与单连接吞吐；11.7 节补充接管的竞态处理与被取代连接上的报文处理；附录 A、附录 B |
| 修改 | `docs/adr/README.md` | 登记 ADR-0020，更新主题索引；rebase 到 main 后 0019、0020、0022 均已使用，两处预留编号说明改为「当前没有预留编号」 |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加条目 |

新增第三方依赖（均在 test 模块，`GOWORK=off go get` 添加；版本经 `go list -m -versions` 与上游仓库核实为最新稳定版，均未归档）：

| 依赖 | 版本 | 许可证 | 维护状态 | 理由 |
|---|---|---|---|---|
| `github.com/mochi-mqtt/server/v2` | v2.7.9（2025-03-01） | MIT | 未归档；最新发布停滞约 20 个月，详见 ADR-0020「上游维护状态」 | 被验证的 MQTT 协议引擎（ADR-0007 选定） |
| `github.com/eclipse/paho.golang` | v0.23.0（2025-09-07） | EPL-2.0 / EDL-1.0 | 活跃（2026-10 仍有提交） | MQTT 5 设备客户端 |
| `github.com/eclipse/paho.mqtt.golang` | v1.5.1（2025-09-16） | EPL-2.0 / EDL-1.0 | 活跃（2026-11 仍有提交） | MQTT 3.1.1 设备客户端 |
| `github.com/redis/go-redis/v9` | v9.23.0 | BSD-2-Clause | 活跃（与 pkg 同版本） | 会话注册表客户端 |
| `github.com/alicebob/miniredis/v2` | v2.40.0 | MIT | 活跃（与 pkg 同版本） | 单元测试中的 Valkey 替身（支持 Lua） |
| `github.com/nats-io/nats.go` | v1.55.0 | Apache-2.0 | 活跃（与 pkg 同版本） | JetStream 异步发布（PubAckFuture） |
| `github.com/testcontainers/testcontainers-go/modules/nats`、`…/modules/valkey` | v0.45.0 | MIT | 活跃（与 pkg 同版本） | 技术验证用例的 NATS 与 Valkey 容器 |
| `github.com/google/uuid`、`google.golang.org/protobuf`、`github.com/dengxinlin/iot-platform/api` | v1.6.0、v1.36.12、本地 | BSD-3-Clause | — | 由间接依赖改为直接引用（UUID、proto 编解码、事件契约） |

镜像（不入库、只在 `make spike-mqtt` 中拉取）：`nats:2.15.2`、`valkey/valkey:8.1.11`（与 compose 及 `pkg/testutil/images.go` 一致），以及 testcontainers 自带的 `testcontainers/ryuk:0.14.0`。

### 2.2 与计划的偏差

- **单元测试不加 build tag**：与 0015 相同，只有依赖 Docker 的用例（`*_spike_test.go`）带 `spike`；其余单元测试用进程内 NATS 与 miniredis，随 `make test` 以 `-race` 运行（语句覆盖率 90.6%），保证原型代码在 CI 中受测试保护（TEST-47）。
- **基准不在 `-race` 下运行**：`-race` 会把吞吐降低一个数量级以上。`make spike-mqtt` 先以 `-race` 运行全部验证用例，再以非 `-race` 单独运行基准（`IOT_SPIKE_MQTT_BENCH=1`），两部分的结果表汇总后输出，`tmp/spike-mqtt` 在退出时删除。
- **基准客户端**：用自写的最小 MQTT 3.1.1 客户端（只实现 CONNECT、QoS1 PUBLISH、PUBACK）控制在途窗口与计时，避免 paho 内部队列影响测量；功能验证仍用两个 paho 客户端。
- **「不回 PUBACK → 设备重发」改为对照验证**：规格要求验证该路径。实测表明在平台的 clean start 语义下协议层不会重发（paho.golang 不重发；paho.mqtt.golang 只在自动重连时以非规范行为重发），因此原型同时实现了协议规范 4.8 节的否定确认（nack）并以它完成零丢失与幂等的证明，withhold 作为对照结果写入 ADR-0020。`Nats-Msg-Id` 去重的作用边界（只吸收节点自身重试）由单元测试 `TestUplinkAckLostDeduplicated` 与故障注入的「内容摘要」对照共同说明。
- **新增验证项**：规格之外补充了批量异步提交、内容摘要 Nats-Msg-Id 对照、mochi 报文标识符冲突（含钩子规避与 QoS2 无法规避的分析）、mochi 本地会话接管与 epoch 的冲突、踢线丢失后的对账、`OnDisconnect` 未回调时的清理，结论一并写入 ADR-0020。
- **未真正 fork mochi**：规格只要求给出结论；原型在未修改的 v2.7.9 上完成了全部验证项。ADR-0020 的结论是 P2 落地 connector 时 fork 到 `third_party/mochi-mqtt`，并列出必需与建议的补丁。
- **节点控制消息使用 `structpb.Struct`**：现有事件契约中没有节点控制消息，原型以 protobuf 的 `Struct` 承载（仍满足「消息体为 protobuf」）；ADR-0020 建议 P2 定义 `iot.connector.v1.NodeControl` 并登记 subject 与 ce-type。「已送达」回执同样缺少契约，ADR 给出了 `UPLINK_KIND_DELIVERED` 的建议。
- **评审修复（同一提交内，git commit --amend）**：
  - 发送配额耗尽的处理前提有误（major）：原实现与 ADR 认为 mochi 暂存（`Expiry<0`）的下行不会在本连接上写出，实际上 `processPacket` 末尾会在配额恢复后经 `NextImmediate` 写出一条暂存报文并把它删出 inflight（设备的 PUBACK 被忽略、配额泄漏 1）。原型改为：按 `OnQosPublish` / `OnQosComplete` 维护每连接未确认下行数，达到设备 Receive Maximum 时回 `RATE_LIMITED`（与 ADR 落地约定一致，不再回 `ERROR`）且不交给 mochi；mochi 仍暂存时（配额已泄漏）立即从 inflight 删除并回 `ERROR`。新增计数 `QuotaRejected`，新增单元测试 `TestDownlinkQuotaRecovers`（临时去掉两层处理时复现：第 3 条下行在设备确认第 1 条后被写出，随后的下行因配额泄漏被暂存）；`TestPacketIDCollision` 断言暂存报文已删出 inflight。ADR-0020 实测结果四改写并新增「问题二」，fork 必需补丁增加「`NextImmediate` 写出后不删除 inflight」。
  - 故障注入的幂等证据（minor）：新增「丢回包后快速恢复」阶段（节点进入重试退避时立即恢复），用例断言 PubAck 重复 > 0（节点重试被 `Nats-Msg-Id` 去重）、content 模式 UPLINK 条数 == 逻辑报文数、mid 模式重复数 ≤ 设备重发次数；ADR 表格与说明按新数据更新，并注明「按摘要去重后恰好一次」只说明重发内容相同。
  - withhold 用例的 MQTT 5 重连（minor）：改为 Clean Start=0 + Session Expiry 1 小时、跨连接复用同一份 paho 会话状态（autopaho 的做法），由节点断开连接模拟闪断，再以同一会话状态重连；平台回 Session Present=0、paho 清空会话状态不重发，用随后一条 QoS1 报文的 PUBACK 同步后断言 UPLINK 中没有 w5。测试辅助 `v5Config` 增加 `session` 字段。
  - 被取代连接的隔离（minor）：`OnPublish` 对已标记为被取代的连接既不提交也不确认（计数 `StalePublishes`）；`OnACLCheck` 的读检查对它返回 false，使主题扇出的下行与新订阅不会落到旧连接上（写检查不拒绝，避免 MQTT 5 设备收到 PUBACK 0x87 后放弃重发）。新增单元测试 `TestSupersededConnectionIsolated`；ADR 落地约定第 4 条、设计 §5.7、协议规范 11.7 节同步说明。
  - rebase 到 main（含 TDengine、GB28181 合并）：解决 `CHANGELOG.md`、`Makefile`、`docs/adr/README.md`、`test/go.mod`、`test/go.sum` 冲突，执行 `make tidy`。
- **评审前自查修复（同一提交内）**：节点关闭时 `wg.Add` 可能与 `wg.Wait` 并发，改为受 `lifeMu` 保护的 `spawn`；`TestKickLostReconciled` 在取消订阅后增加 `Flush`；paho.golang 先结束连接、再异步回调 `OnServerDisconnect`，断开原因码的断言改为 eventually。

### 2.3 验证结果

- `make -C <worktree> tools`：成功。
- `GOWORK=off go mod tidy`（test 模块）、`go work sync`：只改动 `test/go.mod`、`test/go.sum`、`go.work.sum`。
- `GOWORK=off go test -race -shuffle=on -count=3 ./spike/mqtt/`（test 模块）连续 8 轮通过；`-cover` 语句覆盖率 90.6%。
- `GOWORK=off go test -race -count=1 -tags spike ./spike/mqtt/`：通过（34.6s）；`-tags integration`：通过（本包没有 integration 用例，只运行单元测试）。
- `golangci-lint run ./spike/mqtt/...`（test 模块，含 `spike` tag）：0 issues。
- `make spike-mqtt`：运行两次（第二次在全部代码修改之后），均通过（验证用例 `-race` 34.8s / 34.5s，基准矩阵每格 2 秒），输出 ADR-0020 中的全部表格；结束后按 `com.docker.compose.project=iot-spike-mqtt` 过滤的容器为 0，`tmp/spike-mqtt` 已删除。第二次运行的 100 连接 × 8 KB 一格遇到存储写入停顿：sync / pipelined p99 约 2.2 秒但无丢失，nowait 有 924 条已确认报文未写入 UPLINK（写入 ADR-0020 结论 4、5）。其余关键数据（第一次运行；第二次差异在 ±20% 以内，故障注入中 mid 方式的重复为 14 条，竞态中 CAS 失败被拒 115 次）：
  - 单连接窗口 1：sync 比基线多约 0.47 ms；窗口 32：sync 约 2186 条/秒，pipelined 约 24573 条/秒；100 连接窗口 1：sync 60873 条/秒（p50 1.56 ms）。
  - 故障注入（8 台设备 × 150 条，黑洞 + 丢回包）：两种 Nats-Msg-Id 取值下均零丢失、去重后幂等；mid 方式 UPLINK 中 11 条重复由 processor 去重，内容摘要方式 0 条重复。
  - 跨节点接管 100 次：CONNECT → CONNACK p50 2.45 ms / p99 3.31 ms；并发竞态 30 轮 × 10 连接全部只保留最大 epoch；踢线丢失后 197 ms（对账间隔 200 ms）断开旧连接。
  - 下行回执：规避开启 200/200 且无提前回执；规避关闭时 10 次冲突后配额耗尽、下行停滞。
- `make ci`：全绿（各模块 golangci-lint 0 issues、archcheck 通过、markdownlint 0 issues、121 个 Mermaid 图渲染通过、`-race` 单测含 `test/spike/mqtt` 90.6%、pkg 覆盖率达标、`cover-diff` 变更行覆盖率 87.99%（828/941，基线 main）、gitleaks 无泄露）。
- `./scripts/check-change-record.sh --staged`、commitlint：通过。
- 评审修复后（rebase 到 main 之后）重新验证：
  - `make tidy`：成功；`GOWORK=off go test -race -shuffle=on -count=5 ./spike/mqtt/`：通过；`-tags integration`：通过（本包无 integration 用例）；`-tags spike`（testcontainers）：通过（34.5s）。
  - 改动前后各验证一次新用例的有效性：临时去掉预检与删除两层处理时 `TestDownlinkQuotaRecovers` 失败（第 4 条下行因配额泄漏回 ERROR），恢复后通过。
  - `TestSpikeOutageZeroLoss` 连续运行 4 次均通过：mid 方式重复 8～15 条（均 ≤ 设备重发 16 次），PubAck 重复 8 次；content 方式 0 条重复，PubAck 重复 16 次。
  - `make spike-mqtt`：通过（验证用例 `-race` 34.3s，基准矩阵 94.0s），ADR-0020 的故障注入、withhold、下行回执表格按本次输出更新；基准矩阵与原数据的差异在 ±20% 以内（如 100 连接窗口 1 的 sync 为 65727 条/秒、p50 1.45 ms），基准表保留原数据；结束后 `iot-spike-mqtt` 标签的容器为 0，`tmp/spike-mqtt` 已删除。
  - `make ci`：全绿（golangci-lint 各模块 0 issues、docs-lint、`-race` 单测、pkg 覆盖率 96.05%、`test/spike/mqtt` 各文件 83%～100%、变更行覆盖率 88.17%（850/964，基线 main）、gitleaks 无泄露）。

### 2.4 遗留问题与后续事项

- 下行发送配额：原型的「删出暂存报文」与 mochi 读协程的 `NextImmediate` 之间仍有极小的竞态窗口（只在配额已因其他缺陷泄漏时出现），由 ADR-0020 的 fork 补丁消除。
- ADR-0020 待仓库所有者与架构组评审，通过后改为「已接受」。
- P2 connector-mqtt：fork mochi 到 `third_party/mochi-mqtt` 并打 ADR-0020 落地约定第 6 条的补丁；实现批量异步提交、会话接管、对账与下行在途窗口；在三副本 JetStream 上复测基准矩阵并把网关场景结果写入协议规范附录 A。
- 契约：`UplinkKind` 追加 `UPLINK_KIND_DELIVERED`（「已送达」回执）、定义节点控制消息 proto，并在 NATS 消息规范登记 subject 与 ce-type（MQ-20、MQ-71）。
- 互通：用嵌入式客户端（如 Paho Embedded C）补测报文标识符冲突与延迟确认；`make spike-mqtt` 需要 Docker Hub 镜像，目前只在本地按需运行，不纳入 `make ci`。
