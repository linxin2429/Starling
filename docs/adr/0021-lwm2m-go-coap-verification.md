---
status: 提议
date: 2026-11-08
decision-makers: 仓库所有者 + 架构组
---

# ADR-0021 LwM2M 服务端基于 go-coap v3 + pion/dtls v3 自研（技术验证②结论）

## 背景与问题

平台要支持 LwM2M / NB-IoT 设备接入（设计文档 §0、§2 connector、§6 connector「LwM2M」）。设计文档已确定「Go 生态没有成熟的 LwM2M 库，基于 go-coap v3 自研」，并选用 go-coap v3 + pion/dtls v3（CID）作为 CoAP / DTLS 底座（§4）。这一路线此前没有经过实测，P0 把它列为技术验证②（§10）：自研服务端的注册与读写流程要能与业界参考实现 Eclipse Leshan 的客户端互通。

本 ADR 记录技术验证②的实测结果、遇到的问题和对 P6 connector-coap 的设计建议。结论支持设计文档的原决策（原决策未单独成 ADR，本 ADR 补齐）。

问题：基于 plgd-dev/go-coap v3 与 pion/dtls v3 自研的 LwM2M 服务端，能否与 Leshan 客户端完成注册生命周期、设备管理操作、主流内容格式与 DTLS-PSK 的互通，足以作为 P6 connector-coap 的基础？

## 决策驱动因素

- 互通性：与 Leshan（P0）、Anjay（P6）等主流实现互通，覆盖 LwM2M 1.0 / 1.1 的核心接口。
- 平台语义可控：注册表、会话、下行路由、休眠（队列模式）、限流都要与 NATS、Valkey、device 服务深度集成（ADR-0007 同样的考虑）。
- 技术栈统一：纯 Go、`CGO_ENABLED=0`，与其他服务同一套可观测性与错误模型。
- 安全：DTLS 1.2 PSK（P6 再加 X.509 / RPK），PSK 身份与 endpoint 强绑定；支持 CID，适应 NB-IoT 的 NAT 重绑定。
- 许可证与维护：不引入 AGPL / SSPL / BSL，不依赖已归档或停滞的库。

## 备选方案

- 方案 A：go-coap v3 + pion/dtls v3 自研 LwM2M 服务端（本次验证的方案）
- 方案 B：采用现有 Go LwM2M 库（如 cB-Sigma 等社区实现）
- 方案 C：部署 Eclipse Leshan Server（Java）作为独立 LwM2M 服务，经桥接接入平台
- 方案 D：通过 cgo 嵌入 C 实现（Anjay / Wakaama）

## 决策结果

选择：「方案 A：go-coap v3 + pion/dtls v3 自研」，因为技术验证②在 Leshan demo client 2.0.0-M18 上实测通过了全部验证项（见下文「实测结果」），go-coap 与 pion/dtls 都维护活跃、许可证友好（Apache-2.0 / MIT），而且平台语义可以完全掌控。遇到的问题都能在服务端代码或部署约定中解决，没有需要修改上游的阻断项。

验证环境与对端：

| 项目 | 版本 / 配置 |
|---|---|
| 服务端原型 | `test/spike/lwm2m`（go-coap v3.8.0、pion/dtls v3.1.15、fxamacker/cbor v2.10.0），`make spike-lwm2m` 运行 |
| 互通对端 | Leshan demo client `2.0.0-M18`（Maven Central `leshan-demo-client-2.0.0-M18-jar-with-dependencies.jar`，sha256 `7519d31d…a59443`），LwM2M 1.1，Californium / Scandium 传输 |
| 运行方式 | `eclipse-temurin:21.0.13_9-jre-alpine-3.22` 容器，testcontainers 启动；容器经 `host-gateway` 访问宿主机上随机端口的服务端 |
| 主机 | WSL2（16 核 / 30GB），Docker 29.8 |

互通用例的交互（非安全 CoAP 与 DTLS 相同，DTLS 先完成 PSK 握手）：

```mermaid
sequenceDiagram
  participant L as Leshan demo client
  participant S as LwM2M 服务端原型
  participant R as 注册表（clock 注入）
  L->>S: POST /rd?ep&lt&lwm2m&b（对象链接）
  S->>R: Register（同 endpoint 则替换）
  S-->>L: 2.01 Created，Location-Path /rd/{id}
  S->>L: GET / PUT / POST（Read、Write、Execute、Discover）
  L-->>S: 2.05 / 2.04 / 4.0x
  S->>L: GET Observe=0
  L-->>S: 2.05 + 后续通知
  S->>L: GET Observe=1（取消观察）
  S->>L: PUT /1/0/1（写 Lifetime）
  L->>S: POST /rd/{id}?lt=120（Update）
  L->>S: DELETE /rd/{id}（SIGTERM 时 Deregister）
  Note over S,R: 设备掉电（SIGKILL）后，清理协程在 lifetime + 宽限期后删除注册
```

### 实测结果

全部用例在 `make spike-lwm2m` 下通过（含 `-race`），单次运行约 50 秒，结束后容器与网络被清理。

| 验证项 | 结果 | 说明 |
|---|---|---|
| Register | 通过 | 解析 `ep`、`lt`、`lwm2m=1.1`、`b`（Leshan 上报 `UT`）、`Q` 与对象链接（含 `</3>;ver=1.2` 这类只有版本、没有实例的对象链接）；返回 2.01 与 Location-Path |
| Update（客户端自发） | 通过 | `-cp 5` 时 Leshan 每 5 秒发送不带参数的 Update；默认按 lifetime 自行提前调度（实测 lt=300 时约 53 秒、lt=10 时约 2 秒后首次 Update） |
| Update（服务端触发） | 通过 | 服务端写 `/1/0/1`（Lifetime）后，Leshan 立即发送带新 `lt` 的 Update |
| Deregister | 通过 | 向容器发送 SIGTERM，Leshan 关闭钩子发送 DELETE，服务端返回 2.02 |
| lifetime 过期 | 通过 | lt=10、宽限期 1 秒、扫描间隔 200ms：SIGKILL 后约 11.0～11.1 秒（距最后一次更新）产生过期事件，且没有 Deregister；用例断言下界 lifetime、上界 lifetime + 宽限期 + 2 个扫描间隔 + 1 秒 |
| Read 单资源 | 通过 | `/3/0/0` 在 Text、TLV、SenML JSON、SenML CBOR 下一致；4.04（不存在的实例）映射为 NOT_FOUND |
| Read 对象实例 / 对象 | 通过 | `/3/0` 与 `/3` 在 TLV、SenML JSON、SenML CBOR 下各解出 16 条记录 |
| Read 多实例资源 | 通过 | `/3442/0/1120` 在三种格式下解出资源实例 `/3442/0/1120/0` |
| 数据类型往返 | 通过 | 测试对象 3442 的 string、integer、unsigned（2^63）、float、boolean、opaque、time、objlnk 在三种格式下读取正确；用部分更新（POST）写入后读回一致 |
| Write | 通过 | Replace（PUT，Text / TLV / SenML JSON）、Partial Update（POST，SenML CBOR / TLV）；写只读资源返回 4.05，映射为 FAILED_PRECONDITION |
| Execute | 通过 | `/3303/0/5605`（重置最小 / 最大值）返回 2.04；执行只读资源返回 4.05 |
| Discover | 通过 | `/3/0` 返回 link-format 资源列表 |
| Observe / Notify / 取消 | 通过 | 观察 `/3/0/13`，TLV、SenML JSON、SenML CBOR 各收到 3 个通知，值随时间递增；Observe=1 取消成功 |
| 内容格式探测 | 见说明 | 均有断言：CBOR（60）与 LwM2M JSON（11543）Leshan 以请求的格式返回 2.05，负载含资源值，原型未实现解码（报 `LWM2M_UNSUPPORTED_CONTENT_FORMAT`）；LwM2M CBOR（11544）Leshan 返回 4.06；对字符串资源请求 Opaque，Leshan 返回 5.00 |
| DTLS 1.2 + PSK | 通过 | `TLS_PSK_WITH_AES_128_CCM_8`；注册携带 PSK 身份；安全通道上的 Read / Write / Observe / Deregister 正常 |
| DTLS Connection ID | 通过 | 服务端生成 8 字节 CID 并被 Leshan 使用；容器切换网络（源地址 `172.17.0.x` → `172.19.0.x`）后，Update 仍命中原注册，下行可达 |
| 安全绑定 | 通过 | 错误 PSK 导致握手失败；已配置 PSK 的 endpoint 走非安全 CoAP 注册被拒绝（4.03），Leshan 按 600 秒退避重试 |

同目录的单元测试（不依赖 Docker，随 `make test` 运行）覆盖编解码（含 LwM2M 规范中的 Device 对象 TLV 示例）、注册表（Fake 时钟）、基于 go-coap 客户端的进程内服务端行为，以及 4 个 fuzz 目标，语句覆盖率约 96%。

### 遇到的问题与处理

1. **go-coap 服务端的默认不活跃超时是 16 秒**：超时后连接被关闭。对 UDP，服务端可以用 `udp.Server.NewConn(addr)` 按注册地址重建下行连接（原型已实现并测试），但原连接上的观察随之失效（设备的通知到达新连接，新连接上没有对应的 token）；对 DTLS，会话只能由客户端重新握手建立。处理：原型的不活跃超时缺省为缺省 lifetime（86400 秒）+ 宽限期；注册或更新的 lifetime + 宽限期超过不活跃超时时记录告警日志；连接重建或关闭时结束其上的观察并记录日志。
2. **go-coap 的默认错误处理会直接打印**：`mux.NewRouter` 与各 Config 的默认 `Errors` 用 `fmt.Println` 输出，违反日志规范。处理：显式设置 `Router.SetErrorHandler` 与 `options.WithErrors`，统一写 `pkg/log`。
3. **DTLS 监听绑定 `0.0.0.0` 时，多网卡主机上的回包源地址会变**：pion/dtls 的 UDP 套接字不使用 `IP_PKTINFO`，回包源地址由路由决定。客户端源地址变化（NAT 重绑定）后，服务端回包从另一个本机地址发出，Scandium 将其视为陌生对端并丢弃（实测在宿主机多网桥环境复现）。处理：DTLS 绑定具体地址（Pod IP），CID 重绑定在绑定具体地址后验证通过。非安全 UDP 由 go-coap 的 ControlMessage 处理，不受影响。
4. **不启用 CID 时，客户端源地址变化后会话失效**：探测实测，服务端关闭 CID 时 Update 无法到达，下行超时，只能等客户端重新握手。NB-IoT 场景必须启用 CID。
5. **PSK 错误时没有告警**：客户端的 Finished 无法解密，按 RFC 6347 被静默丢弃，服务端只能靠握手超时释放状态（go-coap 缺省 30 秒）。处理：握手超时可配置（原型缺省 30 秒，测试 5 秒），并统计握手失败次数。go-coap 只把握手错误拼成文案交给 `Errors` 回调，pion 也没有握手结果回调；原型因此包装 DTLS 监听，把 Accept 得到的 `*dtls.Conn` 包一层并拦截 `HandshakeContext`（go-coap 用接口断言调用它），按返回值计数（服务端停止导致的取消不计），不依赖错误文案。客户端一侧同样没有兜底：go-coap 的 `dtls.Dial` 不等待握手完成，pion 客户端握手也没有超时，PSK 错误时会一直重传并卡住首个请求。simulator 与 Go SDK 应先用 `HandshakeContext` 带超时完成握手，再用 go-coap 的 `dtls.Client` 包装（原型的进程内测试已这样处理）。
6. **Observe 的回调在连接协程中执行**：首个响应也会交给回调；回调阻塞会拖住该连接的全部收包。4.xx 的首个响应只以错误文本返回，没有响应码。处理：回调只做解码与投递，耗时逻辑交给队列；需要精确错误码时先 Read 再 Observe。
7. **Leshan 的实现差异**：
   - `/3/0/6`（可用电源）在 demo 中返回 4.04，改用测试对象 3442 验证多实例资源；
   - 对字符串资源请求 Opaque 时返回 5.00（编码异常），而不是 4.06；
   - SenML 中的对象链接以 `vs`（字符串）返回，而 LwM2M 1.1 规定为 `vlo`；写入时 `vlo` 可以被接受。解码端必须两者都兼容；
   - unsigned 资源的值可能超出 int64（如 2^63），SenML JSON 解码要保留 uint64。
8. **测试环境**：testcontainers 的 `WithHostPortAccess` 基于 SSH 隧道，只支持 TCP，UDP 的容器到宿主访问改用 `host-gateway`。Leshan demo 带交互式控制台，Update 与 Deregister 分别通过写 Lifetime、发送 SIGTERM 触发，不依赖标准输入。

### 对 P6 connector-coap 的设计建议

```mermaid
flowchart LR
  DEV["LwM2M 设备"] -- "CoAP / DTLS（CID）" --> LB["UDP 负载均衡<br/>按源地址或 CID 粘滞"]
  LB --> C1["connector-coap 节点<br/>go-coap + pion/dtls"]
  C1 -- "注册 / 会话（唯一写入方）" --> V["Valkey<br/>注册表 + 过期索引"]
  C1 -- "上行：注册事件 / 通知" --> N["NATS JetStream"]
  N -- "iot.down.{node} 下行请求" --> C1
  C1 -- "PSK / 凭据查询" --> D["device 服务<br/>pkg/crypto 解密"]
```

1. **编解码沉淀到 `protocol/lwm2m`**：把原型的 Path、Value、TLV、SenML JSON / CBOR、Text / Opaque、link-format 迁入，补齐 CBOR（60）、LwM2M JSON（11543，兼容 1.0 设备）、LwM2M CBOR（11544，1.2），保持 fuzz 与 ≥ 80% 覆盖率。TLV 不带类型，需要结合 product 服务的「LwM2M 映射」（对象模型 DDF）解释值。
2. **注册表放在 Valkey**：connector 是唯一写入方（与 ADR-0007 的会话注册表一致）。用按过期时间排序的索引（ZSET）配合 leader 清理协程实现 lifetime 过期，产生 offline / sleep 事件；队列模式（`Q` 或 binding 含 `Q`）对应「休眠」状态，下行写入 command 的离线队列，在 Update 或通知到达时冲刷。
3. **下行路由到持有会话的节点**：UDP / DTLS 会话不能跨节点迁移。节点 ID 写入注册表，下行经 `iot.down.{node}` 请求-应答；负载均衡按源地址粘滞，启用 CID 后改为 CID 感知的路由。DTLS 监听绑定具体地址（见问题 3）。
4. **连接保持**：不活跃超时 ≥ 允许的最大 lifetime + 宽限期（原型缺省按 86400 秒 lifetime 设置），并限制设备可申请的 lifetime 上限，超出时告警或拒绝；UDP 连接被回收后按注册地址重建（原型已验证），同时结束原连接上的观察；DTLS 会话失效时返回 `DEVICE_UNREACHABLE`，等待设备重新握手。
5. **安全**：PSK 身份与 endpoint 一一绑定（原型已实现并验证）；配置了凭据的 endpoint 拒绝非安全注册；更新与注销必须来自同一安全身份；密钥由 device 服务经 `pkg/crypto` 解密下发；握手超时 10～30 秒，用 pion 的 `WithOnConnectionAttempt` 做按 IP 的握手限速，保留 HelloVerifyRequest cookie（pion 默认开启）；握手失败计数沿用原型的监听包装方式（见问题 5），不要匹配 go-coap 的错误文案。P6 增加 X.509 / RPK 与 Bootstrap 服务器。
6. **Observe 管理**：观察与「注册 + 下行连接」绑定。原型按注册标识登记观察：注销、过期、被同一 endpoint 的新注册替换时，统一结束该注册的全部观察（本地丢弃之后到达的通知，`Observation.Done` 关闭）并异步向设备发送取消；Update 带来新连接、UDP 连接因不活跃被回收后重建、DTLS 连接关闭时，结束旧连接上的观察。UDP 重建连接后观察不会自动恢复，必须重新建立。P6 由 connector 在 Register、Update（对象链接或连接变化）以及连接重建后按产品配置重建观察，并把观察失效作为事件上报；通知在回调中只解码并投递到 NATS，由 processor 处理；1.1 的 Send（`/dp`）与组合 Observe 在 P6 实现。
7. **错误与回执**：设备响应码统一映射为 errorx（原型的 `CoAPError`，原始码放入 metadata），command 回执区分 DEVICE_ERROR（4.xx / 5.xx）与 DEVICE_UNREACHABLE（超时 / 连接不可用）。
8. **注册标识**：原型使用 32 位十六进制 UUIDv7。NB-IoT 每次 Update 都携带 Location-Path，建议 P6 改用更短的标识（例如 10 字节以内的 base32），节省空口流量。
9. **可观测性**：注册数、Update / 过期 / 拒绝次数、握手失败次数、按操作与响应码分类的下行延迟，日志带 endpoint 与注册标识（脱敏 PSK 身份）。
10. **版本与能力**：go-coap 固定 v3.8.0（Q-Block 默认关闭，blockwise 默认开启、SZX 1024）；P6 需补测 blockwise 大负载（固件对象 5）与 Anjay 互通，互通用例从 `test/spike/lwm2m` 迁到 `test/interop`。

### 影响

**正面**

- 自研路线经实测可行，P6 可以直接在原型的编解码、注册表与下行操作上扩展。
- 纯 Go、`CGO_ENABLED=0`，与平台的错误模型、日志、时钟注入和测试规范一致。
- DTLS-PSK 与 CID 已实测，NB-IoT 的 NAT 重绑定有可行方案。

**负面**

- LwM2M 规范面大（Bootstrap、组合操作、Send、队列模式、X.509 / RPK、对象 5 固件升级），全部需要自行实现与互通测试。缓解：P6 分批实现，每项都以 Leshan / Anjay 互通用例验收。
- 依赖 go-coap 与 pion/dtls 两个上游的行为细节（不活跃超时、回包源地址、Observe 回调模型）。缓解：版本固定，升级时先跑 `make spike-lwm2m`，P6 后跑 `test/interop`。
- Leshan 2.0 仍是里程碑版本（M18），行为可能变化。缓解：jar 版本与 sha256 固定。

### 确认方式

- `make spike-lwm2m`：下载并校验 Leshan jar，运行 `test/spike/lwm2m` 的全部用例（build tag `spike`）。
- `make test`：同目录的单元测试、进程内服务端测试与 fuzz 种子。
- P6 验收：connector-coap 在 `test/interop` 中与 Leshan、Anjay 互通（含 DTLS、CID、队列模式、Bootstrap）。

### 复审条件

- go-coap 或 pion/dtls 停止维护、改变许可证，或出现无法在服务端代码中绕过的缺陷。
- P6 互通测试发现自研方案无法满足的规范要求。
- 出现成熟、维护活跃且许可证友好的 Go LwM2M 服务端库。

## 各方案优缺点

### 方案 A：go-coap v3 + pion/dtls v3 自研（选中）

- 优点：平台语义完全可控；纯 Go；上游活跃（go-coap 与 pion/dtls 在 2026-11 均有提交）；Apache-2.0 / MIT；实测与 Leshan 互通。
- 中性：编解码与注册接口工作量可控（原型非测试代码约 2700 行，含 TLV / SenML / 注册表 / 下行操作 / 观察生命周期 / DTLS 绑定校验）。
- 缺点：LwM2M 全功能需要自行实现；需要关注上游行为细节（见「遇到的问题」）。

### 方案 B：现有 Go LwM2M 库

- 优点：起步快。
- 缺点：公开可用的 Go LwM2M 库（cB-Sigma 等）功能不全、维护不活跃，缺少 DTLS / CID、SenML CBOR 与 1.1 接口，不满足生产要求（0004 交接文档 §3.5.1 已评估）。
- 否决理由：成熟度与维护风险不满足要求，只作为实现参考。

### 方案 C：Leshan Server 独立部署 + 桥接

- 优点：协议实现最完整，互通性最好。
- 缺点：Java 技术栈，额外运维一套系统；注册表、会话、下行路由、休眠语义都在平台之外，需要跨进程桥接，难以与 Valkey 会话注册表、NATS 提交点和多租户权限统一；集群能力需要自建。
- 否决理由：与平台的会话与提交点语义集成成本高，技术栈不统一。

### 方案 D：cgo 嵌入 Anjay / Wakaama

- 优点：C 实现成熟，Anjay 互通性好。
- 缺点：违反 `CGO_ENABLED=0` 与 distroless 镜像约定；Anjay 主要面向客户端；Wakaama 服务端能力有限；内存安全与调试成本高。
- 否决理由：构建约束与安全性不满足。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §0、§2、§4、§5.1（休眠状态）、§6 connector、§10 P0 / P6
- 规范：[测试规范](../standards/testing.md)（TEST-45、TEST-47）、[安全规范](../standards/security.md)、[错误码规范](../standards/error-codes.md)
- 相关 ADR：[ADR-0007 基于 mochi-mqtt 自研 MQTT 接入网关](0007-mqtt-gateway-on-mochi-mqtt.md)、[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)、[ADR-0017 选用 Valkey 替代 Redis](0017-valkey-instead-of-redis.md)
- 改动记录：[0015 技术验证②](../0015-spike-lwm2m-leshan.md)、[0004 项目交接](../0004-project-handoff.md) §3.5.1
- 代码：`test/spike/lwm2m/`、`Makefile` 目标 `spike-lwm2m`
- 外部资料：OMA LightweightM2M 1.1 Core / Transport 技术规范；RFC 7252（CoAP）、RFC 7641（Observe）、RFC 6690（Link Format）、RFC 8428（SenML）、RFC 6347（DTLS 1.2）、RFC 9146（DTLS CID）；[Eclipse Leshan](https://github.com/eclipse-leshan/leshan)、[plgd-dev/go-coap](https://github.com/plgd-dev/go-coap)、[pion/dtls](https://github.com/pion/dtls)
