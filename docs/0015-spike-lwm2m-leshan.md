# 0015 技术验证②：基于 go-coap v3 的 LwM2M 服务端与 Leshan 互通

| 项目 | 内容 |
|---|---|
| 编号 | 0015 |
| 日期 | 2026-11-08 |
| 阶段 | P0 |
| 状态 | 已完成 |
| 关联 | 设计文档 §1（LwM2M 自研）、§6 connector、§10 P0；[0004 项目交接](0004-project-handoff.md) §3.5.1「技术验证②」；ADR-0021 |

## 一、计划

### 1.1 背景与目标

设计文档决定 LwM2M 不引入现成 Go 库，而是基于 plgd-dev/go-coap v3 自研（Go 生态没有成熟的 LwM2M 服务端库）。P0 需要用最小原型验证这条路线可行：自研服务端能与业界参考实现 Eclipse Leshan 的客户端完成注册与读写等核心流程，并把实测结论、问题与对 P6 connector-coap 的设计建议写入 ADR-0021。

### 1.2 范围

- 做：
  - 在 `test/spike/lwm2m/` 实现最小 LwM2M 服务端原型：注册接口（Register / Update / Deregister）、注册表与 lifetime 过期清理、服务端发起的 Read / Write / Execute / Observe（含取消）、内容格式编解码（TLV、SenML JSON、SenML CBOR、Text、Opaque、CoRE Link Format）、DTLS-PSK 接入与 PSK 身份到 endpoint 的绑定校验。
  - 单元测试：编解码表驱动测试与 fuzz 种子、注册表（Fake 时钟驱动的过期）、基于 go-coap 客户端的进程内端到端测试（随 `make test` 运行）。
  - 互通测试（build tag `spike`）：testcontainers 启动 eclipse-temurin 容器运行 Leshan demo client（Maven Central 下载、固定版本、校验 sha256），覆盖上述全部流程；`make spike-lwm2m` 一键运行并清理。
  - ADR-0021 记录实测结果、问题与 P6 建议；更新 ADR 索引；`.golangci.yml` 与测试规范登记新的 build tag `spike`。
- 不做：
  - 生产级 connector-coap（会话注册表、事件总线、多节点、限流等属于 P6）。
  - Bootstrap 服务器、X.509 / RPK、组合 Observe、Send、队列模式等 P6 全功能项（ADR 中给出建议）。
  - 把编解码沉淀到 `protocol/lwm2m`（P6 落地时迁移并补齐 fuzz 与覆盖率）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph host["测试进程（宿主机）"]
    T["Go 测试用例"] --> S["LwM2M 服务端原型<br/>go-coap v3 UDP / DTLS"]
    S --> R["注册表<br/>（clock 注入，lifetime 过期）"]
    S --> C["编解码<br/>TLV / SenML JSON / SenML CBOR / Text"]
  end
  subgraph ctr["容器（project 标签 iot-spike-lwm2m）"]
    L["Leshan demo client<br/>eclipse-temurin JRE"]
  end
  L -- "CoAP / DTLS-PSK<br/>host.docker.internal:随机端口" --> S
  S -- "Read / Write / Execute / Observe" --> L
```

- 服务端：go-coap v3 `mux.Router` 处理 `/rd` 与 `/rd/{id}`；下行请求复用设备最近一次上行的连接（`mux.Conn`），连接因不活跃被关闭时（仅 UDP）用 `udp.Server.NewConn` 按地址重建；DTLS 服务端用 pion/dtls v3，PSK 回调按身份查密钥，注册时校验 PSK 身份与 endpoint 绑定。
- 注册表：内存实现，时间来自 `pkg/clock`；`Sweep` 删除 lifetime 已过期（含宽限期）的注册，后台循环用 ticker 驱动。
- 互通：服务端监听 `0.0.0.0` 随机端口，容器通过 `host-gateway` 访问宿主；容器带 `com.docker.compose.project=iot-spike-lwm2m` 标签和 `iot-spike-lwm2m-` 名称前缀，由 testcontainers 在用例结束时删除。
- Update 的触发：服务端 Write `/1/0/1`（Lifetime）后 Leshan 自动发起 Update；同时用较短的通信周期验证客户端自发 Update。
- Deregister：向容器发送 SIGTERM，Leshan 关闭钩子发送 DELETE；lifetime 过期：SIGKILL 容器后等待注册表清理。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（仅 test 模块） |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | Makefile 新增 `spike-lwm2m`；`.golangci.yml` 的 `run.build-tags` 新增 `spike`；test 模块新增依赖 go-coap v3、pion/dtls v3、fxamacker/cbor v2、testcontainers-go、testify |

### 1.5 风险与回滚

- 风险：Leshan demo client 为 2.0.0 里程碑版本，行为可能随版本变化；容器访问宿主依赖 `host-gateway`（Docker 20.10+）。缓解：固定 jar 版本与 sha256、固定镜像 tag。
- 回滚：删除 `test/spike/lwm2m/`、Makefile 目标与 build tag 登记即可，不影响其他模块。

### 1.6 验证方式

- `make ci` 全绿（含新代码的 lint 与单测）。
- `make spike-lwm2m` 实际运行互通测试通过，容器在结束后被清理。
- ADR-0021 记录实测结果。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `test/spike/lwm2m/doc.go` | 包文档：原型范围与迁移去向 |
| 新增 | `test/spike/lwm2m/path.go` | LwM2M 路径模型与错误原因常量 |
| 新增 | `test/spike/lwm2m/value.go` | 资源值模型（string / integer / unsigned / float / boolean / opaque / time / objlnk / raw）与类型转换 |
| 新增 | `test/spike/lwm2m/tlv.go` | TLV 编解码（对象实例、资源、多实例资源、资源实例，8/16 位标识与 0–24 位长度） |
| 新增 | `test/spike/lwm2m/senml.go` | SenML JSON / CBOR 编解码（基础名解析、`vlo` 扩展、超出 int64 的 unsigned） |
| 新增 | `test/spike/lwm2m/content.go` | 内容格式常量与分派、Text / Opaque、CoRE Link Format 解析 |
| 新增 | `test/spike/lwm2m/registry.go` | 内存注册表（clock 注入，lifetime + 宽限期过期清理，同 endpoint 替换） |
| 新增 | `test/spike/lwm2m/psk.go` | PSK 凭据表（身份与 endpoint 一一绑定） |
| 新增 | `test/spike/lwm2m/server.go` | go-coap UDP / DTLS 服务端：注册接口、安全绑定校验、会话与观察登记、过期清理协程 |
| 新增 | `test/spike/lwm2m/handshake.go` | DTLS 监听包装：拦截 `HandshakeContext` 统计握手失败，不依赖 go-coap 错误文案 |
| 新增 | `test/spike/lwm2m/device.go` | 下行操作：Read / Discover / Write / Write-Attributes / Execute / Observe（观察随注册 / 连接失效而结束），CoAP 响应码到 errorx 的映射 |
| 新增 | `test/spike/lwm2m/*_test.go`（除 `leshan_spike_test.go`） | 单元测试、进程内服务端测试（go-coap 客户端模拟设备，含 DTLS）、4 个 fuzz 目标；随 `make test` 运行 |
| 新增 | `test/spike/lwm2m/leshan_spike_test.go` | Leshan 互通用例（build tag `spike`）：全流程、lifetime 过期、DTLS-PSK、安全绑定拒绝、DTLS CID 源地址变化 |
| 新增 | `test/go.sum` | test 模块依赖校验和 |
| 新增 | `docs/adr/0021-lwm2m-go-coap-verification.md` | ADR-0021：实测结果、问题与 P6 建议 |
| 新增 | `docs/0015-spike-lwm2m-leshan.md` | 本改动记录 |
| 修改 | `test/go.mod` | 新增依赖与本地模块 replace（`pkg`、`api`） |
| 修改 | `go.work.sum` | 工作区校验和随新增依赖更新 |
| 修改 | `Makefile` | 新增「技术验证」分组与 `spike-lwm2m` 目标（下载并校验 jar、运行互通用例、按标签兜底清理） |
| 修改 | `.golangci.yml` | `run.build-tags` 新增 `spike` |
| 修改 | `docs/standards/testing.md` | 测试分层表与 TEST-47 登记 build tag `spike` |
| 修改 | `docs/adr/README.md` | 登记 ADR-0021，更新下一个可用编号与主题索引 |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加条目 |

新增第三方依赖（均在 test 模块，`GOWORK=off go get` 添加，版本经 `go list -m -versions` 与上游仓库核实为最新稳定版，均未归档且近期仍有提交）：

| 依赖 | 版本 | 许可证 | 理由 |
|---|---|---|---|
| `github.com/plgd-dev/go-coap/v3` | v3.8.0（2026-11-06） | Apache-2.0 | 设计文档选定的 CoAP 底座（UDP / DTLS 服务端、mux、Observe、blockwise） |
| `github.com/pion/dtls/v3` | v3.1.15 | MIT | go-coap 的 DTLS 实现；原型直接使用其 PSK、CID 选项与连接状态（取 PSK 身份） |
| `github.com/fxamacker/cbor/v2` | v2.10.0 | MIT | SenML CBOR 编解码（设计文档 §4 选定） |
| `github.com/testcontainers/testcontainers-go` | v0.45.0 | MIT | 启动 Leshan 容器与临时网络（TEST-30） |
| `github.com/moby/moby/client`、`github.com/moby/moby/api` | v0.6.2、v1.56.1 | Apache-2.0 | 向容器发送信号、切换网络、查询 bridge 网关（testcontainers 的传递依赖，改为直接引用） |
| `github.com/stretchr/testify` | v1.12.1 | MIT | 断言与 Eventually（与 pkg 模块同版本） |
| `golang.org/x/sync` | v0.24.0 | BSD-3-Clause | errgroup 管理服务端协程 |

互通对端（不入库、不随产品分发）：Leshan demo client `2.0.0-M18`（Eclipse Leshan，EPL-2.0 / EDL-1.0，GitHub 标注 BSD-3-Clause），jar 从 Maven Central 下载并校验 sha256 `7519d31d94ef053aa9ccd269a12169b4d46f17cd7ffcdf1af437137114a59443`（与 Maven Central 发布的 `.sha256` 一致）；运行镜像 `eclipse-temurin:21.0.13_9-jre-alpine-3.22`（拉取时的摘要 `sha256:f816ce16bcad97d2e68420362bf37edd914a2a986b2b5aa4a7b3e7492128a0e8`）。

### 2.2 与计划的偏差

- **单元测试不加 build tag**：规格要求代码使用 build tag `spike`。实际只有依赖 Docker 与 Leshan 的 `leshan_spike_test.go` 加 `spike`；编解码、注册表与进程内服务端测试不依赖外部环境，不加 tag，随 `make test` 以 `-race` 运行（语句覆盖率约 96%），避免这部分代码在 CI 中失去测试保护。测试规范 TEST-47 已写明这一约定。
- **容器管理用 testcontainers 而不是 compose**：Leshan 客户端需要在用例中按场景启动多个实例、发送信号、切换网络，用 testcontainers 更直接。容器名带 `iot-spike-lwm2m-` 前缀，容器与临时网络都打 `com.docker.compose.project=iot-spike-lwm2m` 标签；服务端监听随机端口，不占用任何默认端口；`make spike-lwm2m` 退出时再按标签兜底清理。
- **新增验证项**：在规格之外补充了 DTLS Connection ID（含客户端源地址变化）、安全绑定拒绝（错误 PSK、已配置 PSK 的 endpoint 走非安全通道）、数据类型往返、Discover 与 Write-Attributes，结论一并写入 ADR-0021。
- **ADR 状态为「提议」**：结论需要仓库所有者与架构组评审后再改为「已接受」。
- **评审修复（同一提交内 amend）**：
  - 不活跃超时缺省值由 10 分钟改为 `DefaultLifetime + ExpiryGrace`，与 ADR-0021「不活跃超时不小于最大 lifetime」一致；注册 / 更新的 lifetime + 宽限期超过不活跃超时时记录告警日志。
  - 握手失败计数不再匹配 go-coap 错误文案 `handshake failed`：新增 `handshake.go`，包装 DTLS 监听并拦截 pion 连接的 `HandshakeContext`，按返回值计数（服务端停止导致的取消不计）。pion v3.1.15 没有握手结果回调，`WithOnConnectionAttempt` 只在握手前触发，无法区分成败。
  - `Server.Run`：任一 Serve 在 ctx 未取消时返回 nil（例如监听被外部关闭）会转成哨兵错误，errgroup 随之取消其余协程，Run 返回 `LWM2M_SERVE_FAILED`，不再挂住；Run 返回前等待异步取消观察的协程（各带 5 秒超时）。
  - Observe 与注册绑定：服务端按注册标识登记观察；注销、过期、被同一 endpoint 重新注册替换时结束该注册的全部观察（`Observation.Done` 关闭，之后到达的通知被丢弃）并异步向设备发送取消；Update 带来新连接、UDP 连接重建、DTLS 连接关闭时结束旧连接上的观察并记录日志。ADR-0021 问题 1、问题 5、建议 4 / 5 / 6 同步更新。
  - 互通用例断言加强：lifetime 过期增加上界（lifetime + 宽限期 + 2 个扫描间隔 + 1 秒）；`probe-*` 子测试改为表驱动断言（CBOR / LwM2M JSON 返回请求的格式且负载含资源值、解码报 `LWM2M_UNSUPPORTED_CONTENT_FORMAT`；LwM2M CBOR 为 4.06；Opaque 为 5.00 映射的 INTERNAL）。
- **未执行 `go work sync` 对 api / pkg 的改写**：`go work sync` 会把 `api`、`pkg` 的 `golang.org/x/net` 从 v0.61.0 升到 v0.62.0（go-coap 的传递依赖）。为避免与并行任务在 `pkg/go.mod` 上冲突，本次只保留 test 模块与 `go.work.sum` 的变化；工作区模式下 MVS 本就选用 v0.62.0，不影响构建与测试。
- **合入 main 时的变基（rebase 到 `9f25979`）**：
  - `CHANGELOG.md`：保留 main 上 0006～0014 的条目，本条目追加在其后（`### Fixed` 之前）。
  - `docs/adr/README.md`：ADR 表同时保留 ADR-0021 与 main 新增的 ADR-0023；「下一个可用编号」与「如何新增 ADR」第 2 步改为 0024，预留编号改为 0019、0020、0022；「按主题浏览」同时保留「存储 … 0023 自研 GCRA 限流」与「接入与协议 … 0021 LwM2M」。
  - `go.work.sum`：取双方条目并集（以 main 为基础追加本分支独有条目）。
  - `test/go.mod` / `test/go.sum`：main 上 `pkg` 新增依赖后执行 `make tidy`，test 模块的间接依赖 `github.com/Microsoft/go-winio` v0.6.2 → v0.6.3、`github.com/sirupsen/logrus` v1.9.4 → v1.10.2（均为 testcontainers 的传递依赖，与工作区 MVS 选择一致）。
  - main 已在 0012 中把 `api`、`pkg`、`tools` 的 `golang.org/x/net` 升到 v0.62.0，上一条与遗留事项中的 x/net 问题随之消除，`make tidy` 不再改写 `api` / `pkg`。

### 2.3 验证结果

- `make -C <worktree> tools`：成功。
- `GOWORK=off go mod tidy`（test 模块）、`GOWORK=off go build ./...`、`GOWORK=off go vet -tags spike ./...`：通过。
- `go test -race -shuffle=on -count=1 -cover ./spike/lwm2m/`：全部通过，语句覆盖率 96.1%。
- `go test -run '^$' -fuzz <目标> -fuzztime 20s`：`FuzzDecodeTLV`、`FuzzDecodeSenMLJSON`、`FuzzDecodeSenMLCBOR`、`FuzzParseLinkFormat` 均未发现问题。
- `golangci-lint run ./...`（test 模块，含 `spike` tag）：0 issues。
- `make spike-lwm2m SPIKE_FLAGS=-v`：下载并校验 jar 后运行全部用例，`ok … 45.6s`；`TestLeshanInterop`、`TestLeshanLifetimeExpiry`、`TestLeshanDTLSPSK`、`TestLeshanDTLSRejections`、`TestLeshanDTLSCIDRebinding` 全部 PASS（`-race`）。结束后 `docker ps -a` / `docker network ls` 按 `com.docker.compose.project=iot-spike-lwm2m` 过滤均为空，`tmp/spike-lwm2m` 已删除。
- 关键测量值：lifetime=10s、宽限期 1s 时，SIGKILL 后约 11.0s（距最后一次更新）产生过期事件；Observe `/3/0/13` 在三种格式下各收到 3 个通知；CID 场景源地址 `172.17.0.8` → `172.19.0.2` 后原注册不变、下行可达。
- `make ci`：全绿（golangci-lint 各模块 0 issues、archcheck 通过、markdownlint 55 个文件 0 issues、63 个 Mermaid 图渲染通过、`-race` 单测、pkg 覆盖率 94.41%、gitleaks 无泄露）。第一次运行时 `TestServerDTLSPSK/wrong-key` 在某个乱序下卡死 10 分钟：go-coap 的 `dtls.Dial` 不等待握手，pion 客户端握手无超时，PSK 错误时首个请求永久阻塞。已改为先用 `HandshakeContext` 带 3 秒超时完成握手再交给 go-coap，问题写入 ADR-0021；修复后 `go test -race -shuffle=on -count=6` 连续通过。
- `./scripts/check-change-record.sh --staged`、commitlint：通过。
- 评审修复后复验：
  - `GOWORK=off go test -race -shuffle=on -count=5 ./spike/lwm2m/`（test 模块）：通过；`-cover` 语句覆盖率 96.0%。新增用例覆盖观察随注销 / 过期 / 重新注册 / 连接变化结束、失效观察丢弃通知、监听被外部关闭后 Run 退出、缺省配置与 lifetime 告警；`TestServerReconnectAfterInactivity`、`TestServerDTLSUnreachableAfterClose` 增加观察失效断言；`TestServerDTLSPSK` 的握手失败计数改由监听包装提供后仍通过。
  - `make spike-lwm2m SPIKE_FLAGS=-v`（修复期间运行两次，最后一次为最终代码）：`ok … 47.1s`，5 个互通用例全部 PASS（`-race`）；过期距最后更新 11.01s / 11.10s（上界 13.4s）；`probe-cbor`、`probe-lwm2m+json`、`probe-lwm2m+cbor`、`probe-opaque` 断言通过；`TestLeshanDTLSRejections` 中错误 PSK 产生「dtls 握手失败」日志（`handshake error: context deadline exceeded`）并计数。结束后按 `com.docker.compose.project=iot-spike-lwm2m` 过滤的容器与网络均为 0。
  - `golangci-lint`（test 模块，含 `spike` tag）：首次 `make ci` 报 contextcheck（异步取消观察使用 `context.Background()`）与 revive 各若干项，改为由调用方传入 ctx、异步取消用 `context.WithoutCancel` + 超时后 0 issues。
  - `make ci`：全绿（各模块 golangci-lint 0 issues、archcheck 通过、markdownlint 0 issues、63 个 Mermaid 图渲染通过、改动记录 / ADR 命名检查通过、`-race` 单测含 `test/spike/lwm2m` 96.0%、pkg 覆盖率 94.41%、gitleaks 无泄露）。中途一次因其他 worktree 的 golangci-lint 占用锁（`parallel golangci-lint is running`）失败，重跑通过。
- 变基到 main（`9f25979`）后复验：
  - `make tidy`：仅 `test/go.mod` / `test/go.sum` 有上述间接依赖变化；`go work sync` 无额外改写。
  - `make ci`：全绿（含 `test-scripts`、`cover-check`、`cover-diff` 变更行覆盖率 94.35%（1369/1451，基线 main）、gitleaks 无泄露）。`make tools` 中 git-cliff 下载遇 GitHub 504，改用同版本（2.14.2，安装脚本已校验 SHA-256）的本地已安装二进制。
  - `go test -race -count=1 -tags integration ./spike/lwm2m/...`（test 模块）：通过。
  - `make spike-lwm2m`：下载并校验 jar 后 5 个互通用例全部通过（`ok … 45.3s`，`-race`）。

### 2.4 遗留问题与后续事项

- ADR-0021 待仓库所有者与架构组评审，通过后改为「已接受」。
- P6：编解码迁移到 `protocol/lwm2m` 并补齐 CBOR（60）、LwM2M JSON（11543）、LwM2M CBOR（11544）；注册表迁移到 Valkey；下行经 `iot.down.{node}` 路由；Bootstrap、X.509 / RPK、组合 Observe、Send、队列模式、对象 5；互通用例迁到 `test/interop` 并加入 Anjay（详见 ADR-0021「对 P6 connector-coap 的设计建议」）。
- ~~执行 `make tidy` 时 `go work sync` 会把 `api`、`pkg` 的 `golang.org/x/net` 升到 v0.62.0~~：已由 main 上的 0012 统一升级，无需再处理。
- `make spike-lwm2m` 需要访问 Maven Central 与 Docker Hub；CI 若要运行，需要预置镜像与 jar 缓存（目前只在本地按需运行，不纳入 `make ci`）。
