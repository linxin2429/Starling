---
status: 提议
date: 2026-11-08
decision-makers: 仓库所有者 + 架构组
---

# ADR-0022 GB28181 技术验证：sipgo 信令 + ZLMediaKit 媒体

## 背景与问题

P9 的 video 服务要接入 GB28181 摄像头与 NVR：注册（摘要认证）、心跳、目录、实时点播，后续还有回放、PTZ、订阅与级联（设计文档 §6 video）。设计文档 §2 已选定「sipgo + x/text + 自研 ZLMediaKit 客户端」，§10 要求在 P0 用技术验证③确认这条路线可行：sipgo 能否承担 GB28181 信令，ZLMediaKit（下称 ZLM）能否以 `openRtpServer` 收取设备推送的 PS 流并对外播放，以及 UDP、TCP 被动、TCP 主动三种媒体传输模式各自的表现。

本 ADR 记录验证方法、实测结果与发现的问题，并据此给出 P9 的设计约束。它支持设计文档 §2 的原有选型，不取代任何已有 ADR。

问题：sipgo + ZLM 能否完成 GB28181 注册、目录与点播？点播默认采用哪种媒体传输模式？P9 需要提前规避哪些问题？

## 决策驱动因素

- 协议完整：REGISTER 摘要认证、MANSCDP（GB2312 编码）、带 `y=` 的 SDP、SSRC、INVITE / ACK / BYE 对话，均需与国标设备行为一致。
- 媒体可用：PS over RTP 的三种传输模式都能收流、转封装并播放（HTTP-FLV / HLS）。
- 穿透与部署：设备普遍位于 NAT 之后，信令与媒体需要能按源地址回送；SIP 节点可水平扩展（设计文档 §6「按设备路由、会话状态外置」）。
- 安全：口令不明文传输与存储；设备提供的媒体地址不能成为 SSRF 入口（AGENTS.md §8）；不使用 ZLM 默认 secret。
- 技术栈与许可证：纯 Go、`CGO_ENABLED=0`，依赖为宽松许可证且仍在维护。

## 备选方案

- 方案 A：sipgo（传输、事务、对话）+ 自研 GB28181 语义层 + ZLM 收流（原设计）
- 方案 B：直接使用现成的 Go GB28181 库（如 thinkgos/sip-gb28181、ghettovoice/gosip 系列）
- 方案 C：部署 Java 生态的 WVP-PRO 作为独立信令服务，video 服务通过其 API 集成
- 方案 D：媒体侧不用 ZLM，自研 RTP/PS 解包与转封装

## 决策结果

选择「方案 A」：验证中 sipgo v1.7.2 完整承担了 UDP / TCP 信令的事务与对话，GB28181 特有部分（MANSCDP、SDP、SSRC、摘要认证校验）只需数百行自研代码；ZLM 在三种传输模式下都能收流、按 SSRC 过滤并输出可播放的 HTTP-FLV。方案 B 的库成熟度与维护状态不足，方案 C 引入 Java 运行时且平台失去对信令与会话的掌控，方案 D 工作量与风险远高于收益。

落地约定（P9 必须遵守）：

1. **分层**：sipgo 只出现在 `services/video`（传输、事务、对话）；MANSCDP、SDP、SSRC、国标编码、摘要校验等无状态编解码放入 `protocol/gb28181`（只依赖标准库与 `golang.org/x/text`，附 fuzz 测试，TEST-32）。
2. **默认媒体模式为 TCP 被动**（平台 ZLM 监听、设备主动连接，`a=setup:passive`）；UDP 作为局域网低时延选项；TCP 主动只在设备无法外连时按设备配置启用。三种模式的对比见「验证过程与实测结果」。
3. **每路点播独立收流端口 + SSRC 过滤**：`openRtpServer` 传入 `ssrc`，流 ID 用 SSRC 的 8 位大写十六进制（与 ZLM 单端口模式的自动命名一致）。设备应答的 `y=` 与邀请不一致时以应答为准，调用 `updateRtpServerSSRC`，流 ID 保持邀请时的值（单测与端到端均已验证，UDP 与 TCP 被动模式下改用应答 SSRC 后流正常上线）。
   - **SSRC 分配必须按 ZLM 节点全局唯一并做占用检查**：附录 G 的 SSRC 只有 4 位流水号，一个域内实时流最多 10000 个；验证代码的进程内计数器在多信令节点（约定 11）或计数回绕时会撞号，导致 `openRtpServer` 因流已存在而失败或两路流串流。P9 以 ZLM 节点为单位在 Valkey 中分配（如 `SET iot:video:ssrc:{node}:{ssrc} {callID} NX EX` 循环探测空闲号，点播结束或节点重启时释放 / 过期），分配失败视为该节点容量耗尽并调度到其他节点。
   - 流 ID 不能只依赖 SSRC 推导：应答 SSRC 变更后、或不同 ZLM 节点上 SSRC 相同时，流 ID 仍须唯一。P9 的流 ID 由点播会话决定（如 `{设备编码}_{通道编码}` 或会话 ID），SSRC 只作过滤值；`openRtpServer` 返回「流已存在」时按冲突处理并重新分配，不能复用他人的收流端口。
4. **点播事务顺序**：分配 SSRC → `openRtpServer` → INVITE → 收到 200 OK 后**先登记会话再发 ACK** →（TCP 主动）`connectRtpServer`；任一步失败都要回滚（关闭收流端口、已建立的对话发 BYE）。设备在 ACK 后立即 BYE 是正常路径，必须能匹配到会话。
5. **发往设备的请求按注册源地址路由**（UDP 用 `received` / `rport` 语义，TCP 复用设备建立的连接），对话内请求发往对端源地址（sipgo `DialogUA.RewriteContact`）；Contact 只作记录。
   - **设备发来的请求同样校验源地址**：注册之后，设备的 MESSAGE / NOTIFY / BYE 必须来自注册时的源地址与传输协议（TCP 即同一条连接），否则回 403 并记录告警日志与计数。From 头可以任意伪造，只凭 From 识别设备会让任何能访问信令端口的一方注入心跳、伪造或劫持进行中的目录聚合、用已知 Call-ID 挂断点播。BYE 按发起点播时记录的设备源地址校验（设备注册过期后仍能正常挂断）。验证代码已实现并有 UDP / TCP 单测（`TestSpoofedSourceRejected`）。设备 NAT 映射变化后会收到 403，按国标流程重新注册即可恢复。
6. **摘要认证**：nonce 由签发时间 + 随机数 + HMAC 组成，多个信令实例共享密钥即可互验；用户名必须等于 From 中的设备编码；默认不声明 qop（国标设备普遍不支持）；nonce 过期回 401 `stale=true`，口令错误回 403。设备口令按 AGENTS.md §8 用 `pkg/crypto` 信封加密落库，nonce 密钥同样由 `pkg/crypto` 管理并支持轮换。
   - **重放风险与必需的缓解**：摘要只覆盖方法与 URI，不保护 Expires、Contact 等头，也不绑定源地址；GB28181 信令多为明文 UDP，截获一次 REGISTER 即可在 nonce 有效期内重放——从攻击者地址重放会覆盖注册源地址，使后续点播与目录查询发往攻击者；改成 `Expires: 0` 重放则可注销设备。P9 必须同时做到：
     1. **nonce 绑定信令源**：HMAC 覆盖签发时的源 IP:端口（TCP 即连接对端地址），校验时用当前请求的源地址重算；不一致回 401 重新质询并告警（攻击者没有口令，无法完成新一轮认证；合法设备恰逢 NAT 映射变化时也能自动恢复）。
     2. **凭证 `uri` 必须等于 Request-URI**（忽略 URI 参数、scheme 与 host 不区分大小写）。
     3. **nonce 一次性**：认证成功后用 Valkey `SET iot:video:nonce:{nonce} 1 NX PX {剩余有效期}` 登记，已使用的 nonce 回 401 `stale=true`。这同时挡住伪造源地址的 UDP 重放（第 1 条对可伪造源地址的 UDP 无效）。代价是每次注册刷新多一次 401 往返，设备本就不缓存 nonce，无兼容问题；若启用 qop，则改为按 nonce + nc 去重。
   - 验证代码已实现以上三条（进程内 `MemoryNonceStore` 代替 Valkey），并有单测覆盖「从其他地址重放」「同一地址重放」「URI 不符」「错误口令不消耗 nonce」。
7. **MANSCDP 编解码**：编码一律声明 `GB2312`、按 GBK 编码，不可表示的字符报错；报文上限 256KiB。解码规则：
   - 声明 UTF-8：必须是合法 UTF-8；声明其他非 GB 编码：拒绝。
   - 声明 GB 系列（或未声明）：默认按 GB18030 解码；只有内容是合法 UTF-8、**且其中的非 ASCII 字符全部属于中文常用区段**（汉字、通用标点、CJK 符号、全角字符）时才按 UTF-8 处理，以兼容「声明 GB2312、实际发 UTF-8」的设备。
   - 不能只凭 `utf8.Valid` 判断：约 900 个 GB2312 汉字（首字节 0xC2～0xDF、尾字节 0xA1～0xBF，约占 14%）的 GBK 编码本身就是合法的 2 字节 UTF-8，例如「路」（C2 B7）会被读成「·」，名称短或中文少的报文误判概率很高。GBK 误读为 UTF-8 只会产生 U+0080～U+07FF 的字符，因此按区段判断可以排除这类误判。
   - 残余风险：声明 GB 系列、实际发 UTF-8 且含「·」「°」等非中文区段字符的报文会被当作 GBK；极少数 GBK 字节序列恰好构成 3 字节 UTF-8 汉字时会被当作 UTF-8。P9 必须支持**按设备配置编码**（自动 / GB18030 / UTF-8）覆盖自动判断，并在解码出替换字符时计数告警。
8. **UDP 大报文**：sipgo 拒绝发送超过 1300 字节的 UDP 报文。目录响应必须按字节预算分片、平台按 SN 聚合并按 DeviceID 去重；平台下发的大报文（如批量配置）改走 TCP。
9. **设备提供的媒体地址是 SSRF 面**：TCP 主动模式下媒体服务会连接设备在 SDP 中给出的地址。至少拒绝主机名、未指定地址、组播地址与非法端口，并按 `pkg/egress` 的策略限制在设备所在网段（或与信令源地址一致）。
10. **ZLM 安全基线**：每个 ZLM 节点使用随机 API secret（镜像内置的默认 secret 是公开值），video 在生产模式下检测到默认 secret 必须拒绝启动；ZLM 的 API 鉴权失败返回 HTTP 200 + `code=-100`，客户端必须检查 `code`；ZLM API 只在内网开放。
11. **会话状态外置**（设计文档 §6）：设备注册信息（信令节点、源地址、传输协议、过期时间）存 Valkey；TCP 设备只能由持有连接的节点下发请求，跨节点的下发经 NATS 节点 subject 转给该节点。点播会话（Call-ID、SSRC、流 ID、ZLM 节点）同样外置，便于节点故障后清理；SSRC 与 nonce 的占用记录同样在 Valkey 中（约定 3、6）。
12. **拆除幂等**：BYE 后收流端（`closeRtpServer`）与发流端（设备 `stopSendRtp`）的拆除顺序天然存在竞态——一端先断开 TCP 媒体连接时，另一端会自动移除会话，随后的停止调用返回「不存在」（ZLM `stopSendRtp` 回 `code=-1`）。P9 的媒体调度在两侧都把「对端已关闭 / 会话不存在」视为成功，不计入错误。

### 影响

**正面**

- 信令与媒体路线得到端到端验证，P9 可以直接按上述约定设计 video 服务与 `protocol/gb28181`。
- 验证代码（`test/spike/gb28181/`）中的 MANSCDP、SDP、SSRC、摘要校验、ZLM 客户端可作为 P9 正式实现的起点，已有表驱动单测与 fuzz。
- 三种媒体模式的取舍与问题清单提前明确，避免 P9 返工。

**负面**

- sipgo 有若干包级可变全局变量（`sip.UDPMTUSize`、`sip.T1`、默认 logger 等），与仓库「禁止全局可变状态」的约定冲突。缓解：只在 video 的装配入口一次性设置，不在业务代码中修改。
- sipgo 存在就绪竞态与 TCP 引用计数告警（见问题清单），需要在 video 中做防护并跟踪上游。缓解：P9 压测时专项观察；必要时向上游提交修复或 fork 到 `third_party/`。
- ZLM 以镜像 digest 固定的 master 构建，没有语义化版本。缓解：升级前用本验证（`make spike-gb28181`）回归。

### 确认方式

- `make spike-gb28181`：自建 compose（项目名 `iot-spike-gb28181`），两个 ZLM + ffmpeg 测试源，运行 `-tags spike` 的端到端测试，结束后清理容器、网络与卷。
- `make ci` 中运行验证代码的单元测试与 fuzz 种子语料（进程内回环信令 + 媒体替身，覆盖 UDP / TCP 信令下三种媒体模式与失败回滚）。
- P9 验收时用真实设备或国标模拟器做互通测试（TEST-42）。

### 复审条件

- sipgo 停止维护、出现无法规避的缺陷，或许可证变化。
- ZLM 的 RTP 代理 API（`openRtpServer` / `connectRtpServer` / `startSendRtp*`）出现不兼容变更。
- P9 压测发现单 ZLM 节点的收流端口段、或 sipgo 单节点并发不满足容量基线。

## 验证过程与实测结果

### 验证环境

```mermaid
flowchart LR
  subgraph HOST["测试进程（127.0.0.1 随机端口）"]
    P["Platform<br/>sipgo 服务端（平台编码 34020000002000000001）"]
    D1["Device UDP 信令<br/>34020000001320000001"]
    D2["Device TCP 信令<br/>34020000001320000002"]
  end
  subgraph NET["compose 项目 iot-spike-gb28181"]
    ZM["zlm-main<br/>openRtpServer 收流"]
    ZC["zlm-cam<br/>模拟摄像头媒体输出"]
    F["camsrc<br/>ffmpeg testsrc2 H.264 + G.711A"]
  end
  D1 -- "SIP over UDP" --> P
  D2 -- "SIP over TCP" --> P
  P -- "HTTP API" --> ZM
  D1 -- "startSendRtp / startSendRtpPassive" --> ZC
  D2 -- "startSendRtp" --> ZC
  F -- "RTSP 推流 live/camera" --> ZC
  ZC -- "RTP/PS" --> ZM
  HOST -- "HTTP-FLV 拉流校验" --> ZM
```

- 软件：sipgo v1.7.2、icholy/digest v1.2.0、golang.org/x/text v0.43.0；ZLM 镜像 `zlmediakit/zlmediakit@sha256:96182a1d07cea1ed9ec6d8bdd9df5a0524b7dc3281f17ec7bf71967117806e94`（master，commit `fb32657`，构建于 2026-11-02）。
- 主机：WSL2，16 核 / 30GB，Docker 29.8；信令走回环地址，媒体只在 compose 网络内流动。
- 视频源：ffmpeg 现场生成 640×360、25fps、GOP 1 秒的 H.264 与 8kHz G.711A，不入库任何媒体文件。

### 点播时序（TCP 主动模式，最复杂的一种）

```mermaid
sequenceDiagram
  participant P as Platform（sipgo）
  participant ZM as zlm-main
  participant D as Device（sipgo）
  participant ZC as zlm-cam
  P->>ZM: openRtpServer（stream_id, ssrc, tcp_mode=2）
  ZM-->>P: port
  P->>D: INVITE（SDP TCP/RTP/AVP, a=setup:active, y=SSRC）
  D->>ZC: startSendRtpPassive（ssrc, type=PS）
  ZC-->>D: local_port（监听）
  D-->>P: 200 OK（SDP c=zlm-cam, m=local_port, a=setup:passive）
  P->>P: 登记会话（先于 ACK）
  P->>D: ACK
  P->>ZM: connectRtpServer（设备媒体地址）
  ZM->>ZC: TCP 连接
  ZC-->>ZM: RTP/PS（RFC 4571 分帧）
  P->>ZM: getMediaList 与 HTTP-FLV 校验
  P->>D: BYE
  D->>ZC: stopSendRtp（ssrc）
  P->>ZM: closeRtpServer
```

UDP 与 TCP 被动模式的差别：ZLM 以 `tcp_mode=0/1` 监听；设备在收到 ACK 后才调用 `startSendRtp`（UDP 绑定应答中声明的源端口，TCP 主动连接平台，应答端口按 RFC 4145 填 9）。

### 实测结果

审查修复后（nonce 绑定源地址与一次性、来源校验、SSRC 变更用例、5ms 轮询）连续运行 5 次完整的 `make spike-gb28181`，全部通过，结束后无残留容器、网络与卷；表中时延为 5 次的范围。首版验证另做过 1 次对照实验：把测试源 GOP 改为 3 秒，只运行 TCP 点播用例。

| 项目 | 结果 |
|---|---|
| 注册（无凭证 REGISTER → 401 质询 → 带摘要的 REGISTER → 200 OK，含 Date 校时头） | UDP / TCP 信令均通过，约 1ms；nonce 绑定源地址、一次性使用，刷新注册每次重新质询 |
| 错误口令 | 403，设备不在线；未注册设备的心跳与消息回 403 |
| 伪造来源（单测） | 冒用设备编码、从其他地址发送的心跳与 BYE 回 403，点播不受影响；从其他地址或同一地址重放 Authorization 均被拒绝 |
| 心跳（Notify/Keepalive） | 通过，平台记录最近心跳时间 |
| 目录（12 个通道，中文名称，GB2312） | UDP 信令按 800 字节预算分成 12 条 MESSAGE，13～16ms 聚合完成；TCP 信令 1 条 MESSAGE，5～10ms；中文往返一致 |
| UDP 点播 | INVITE→ACK 1～3ms；INVITE→主 ZLM 流在线 28～39ms；轨道 H264 + PCMA；HTTP-FLV 首个可播放关键帧 1～42ms |
| TCP 被动点播（平台监听） | INVITE→流在线 4～39ms（UDP 信令）、7～13ms（TCP 信令）；HTTP-FLV 首个可播放关键帧 1～77ms |
| TCP 主动点播（平台连接设备） | INVITE→流在线 0.999～1.045s（首版对照实验 GOP 3 秒时为 357ms）；HTTP-FLV 首个可播放关键帧 34～79ms；慢的原因见问题 8 |
| 设备应答 SSRC 与邀请不同 | UDP 与 TCP 被动模式下，平台按应答调用 `updateRtpServerSSRC` 后流正常上线并可播放，流 ID 保持邀请时的值 |
| 6 路并发点播（三种模式各 2 路） | 全部在线 1.042～1.051s（受 TCP 主动的时延主导），SSRC 互不重复 |
| BYE 后清理 | 设备 `stopSendRtp`、平台 `closeRtpServer` 后流在主 ZLM 下线；对端先断开时 `stopSendRtp` 的 `code=-1` 视为已停止（问题 13） |
| SSRC 过滤 | 收流端口 SSRC=200009999 时，发送 SSRC=200008888 的 RTP 被丢弃（ZLM 日志 `ssrc mismatched, rtp dropped`），3 秒内不上线 |
| ZLM API 错误 secret | HTTP 200 + `code=-100` |

> 测量分辨率：「INVITE→流在线」由测试进程以 5ms 间隔轮询 `getMediaList` 得到，分辨率约 5ms，另含一次 HTTP 往返；首版验证用 50ms 轮询，当时 UDP 与 TCP 被动的「53～56ms」只是第一个轮询点，并不能区分两种模式。zlm-main 日志中的 `All track ready use` 给出了 ZLM 内部的轨道就绪耗时：UDP 与 TCP 被动为 0～34ms。
>
> HTTP-FLV 首帧很快，是因为 ZLM 默认开启 GOP 缓存（`rtp_proxy.gop_cache=1`），播放器连上即收到最近的关键帧。

### TCP / UDP 媒体传输模式结论

| 模式 | SDP（平台邀请 / 设备应答） | ZLM 平台侧 | 设备侧 | 实测出流 | NAT 适应性 | 结论 |
|---|---|---|---|---|---|---|
| UDP | `RTP/AVP` | `openRtpServer tcp_mode=0` | ACK 后向 c=/m= 发送，绑定应答中的源端口 | 28～39ms | 设备在 NAT 后、平台有公网入口时可用；公网丢包会导致花屏 | 局域网 / 专网可选 |
| TCP 被动 | `TCP/RTP/AVP` + `setup:passive` / `setup:active`，应答端口 9 | `tcp_mode=1` 监听 | ACK 后主动连接平台 | 4～39ms | 设备主动外连，穿越设备侧 NAT；可靠传输 | **默认模式** |
| TCP 主动 | `setup:active` / `setup:passive` | `tcp_mode=2` + `connectRtpServer` | 先 `startSendRtpPassive` 监听，在应答中给出地址 | 约 1s（见问题 8，疑似验证环境所致） | 需要设备地址可达，NAT 后基本不可用；且有 SSRF 面 | 仅按设备配置启用 |

UDP 与 TCP 被动的时延在同一量级、差异在测量误差内，不能据此区分优劣。选择 TCP 被动作为默认模式的依据是 NAT 适应性、可靠传输，以及不需要媒体服务按设备给出的地址发起连接（无 SSRF 面），而不是时延。

### 发现的问题与处理

| # | 问题 | 影响 | 处理 / P9 建议 |
|---|---|---|---|
| 1 | sipgo 拒绝发送超过 `UDPMTUSize-200`（1300）字节的 UDP 报文（`ErrUDPMTUCongestion`） | 目录、批量配置等大报文在 UDP 下发不出去 | 目录按字节预算分片（验证中每个中文通道约 600 字节，UDP 下每条只能放 1 个），平台按 SN 聚合去重；大报文改走 TCP |
| 2 | sipgo 在 `ServeUDP` 协程内部才把监听套接字放入连接池，`ListenAndServe` 的就绪通知也早于这一步 | 启动后立即以监听地址为源发请求，会重新绑定同一端口并报 `address already in use` | 验证代码在启动后轮询连接池直到登记完成；P9 沿用，并向上游反馈 |
| 3 | sipgo TCP 连接偶发 `TCP ref went negative` 告警，经包级默认 logger 输出、无法注入 | 功能未受影响，但说明连接引用计数有缺陷，长连接场景可能泄漏或提前关闭 | P9 压测专项观察 TCP 连接数；跟踪上游，必要时 fork 修复 |
| 4 | sipgo `DialogServerSession.RespondSDP` 会阻塞到收到 ACK（最长 64×T1） | 处理器协程被占用；ACK 后的动作天然串行在其后 | 设备侧利用这一点在 ACK 后再发流；平台侧注意不要在处理器中持锁等待 |
| 5 | 设备在 ACK 后立即 BYE（如发流失败）时，若平台在 ACK 之后才登记会话，BYE 会得到 481 并泄漏收流端口 | 资源泄漏 | 先登记会话再发 ACK；收尾前再次确认会话仍存在，否则返回「设备已挂断」（约定 4） |
| 6 | ZLM `connectRtpServer` 连接失败（如 connection refused）后，对应的收流端口被一并销毁 | 不能原地重试 | 重试前重新 `openRtpServer`；把它作为点播失败处理 |
| 7 | ZLM `startSendRtpPassive` 的监听不会一直等待：手工实验中先监听、间隔数秒至十几秒再 `connectRtpServer` 时连接被拒绝，原因未进一步定位（可能是被动端口的等待超时） | 平台收到 200 OK 后迟迟不连会失败 | 平台在 ACK 后立即 `connectRtpServer`，并设超时 |
| 8 | TCP 主动模式出流约 1s，明显慢于另两种。zlm-main 日志显示：连接建立后约 74ms 收到首个 RTP、再 40ms 判定为 PS，此后 H264 轨道迟迟未就绪，约 0.88s 后才 `All track ready`（伴随 `Cached frame of unready track(H264) is too much, now cleared`），而 UDP / TCP 被动为 0～34ms。推测是模拟摄像头 zlm-cam 的 `startSendRtpPassive` 发送器在连接建立后没有从 GOP 缓存的关键帧开始发送，主 ZLM 要等到下一个带 SPS/PPS 的关键帧，耗时取决于测试源 GOP 与相位（GOP 3 秒的对照实验为 357ms）；稳定在 1s 左右的原因尚未定位，**不能视为 TCP 主动模式的固有开销** | 验证环境中的首屏时间 | 不作为默认模式（约定 2）的依据是 NAT 与 SSRF（见模式结论），而非时延；P9 用真实设备复测，如仍慢再结合 ZLM 源码定位 |
| 9 | ZLM 镜像内置公开的默认 API secret；鉴权失败仍返回 HTTP 200 | 默认配置下 API 可被任意调用；错误容易被忽略 | 约定 10；验证环境每次运行随机生成 secret |
| 10 | 现网设备存在「声明 GB2312、实际发 UTF-8」以及 GBK 扩展字的情况；而约 14% 的 GB2312 汉字的 GBK 编码本身是合法 UTF-8（如「路」= C2 B7 =「·」），只凭 `utf8.Valid` 判断会把短名称解成乱码 | 中文乱码 | 约定 7：GB 系列默认按 GB18030 解码，只有非 ASCII 字符全部属于中文区段的合法 UTF-8 才按 UTF-8 处理，并支持按设备配置编码；已有单测（含「路」「小楼」「目」等短 GBK 用例）与 fuzz |
| 11 | SDP 的 `c=` 可以是主机名，TCP 主动模式下媒体服务按设备给出的地址发起连接 | SSRF | 只接受 IP 字面量并做 egress 校验（约定 9） |
| 12 | 国标设备普遍不支持摘要认证的 qop，且 HA1 与口令等价 | 认证强度有限 | 默认不声明 qop、nonce 短时有效（5 分钟）；口令信封加密存储；P9 增加注册失败限流与告警 |
| 13 | BYE 后平台 `closeRtpServer` 与设备 `stopSendRtp` 并发：zlm-main 先断开 TCP 媒体连接时 zlm-cam 自动移除发送器，设备随后的 `stopSendRtp` 返回 `code=-1 msg="stopSendRtp failed"` | 无实际影响，但会被误计为媒体错误 | 验证代码把该返回视为已停止；P9 两侧拆除都把「对端已关闭」当作成功（约定 12） |
| 14 | 摘要只覆盖方法与 URI，不保护 Expires / Contact，也不绑定源地址；首版验证的无状态 nonce 在 5 分钟内可被重放（从攻击者地址重放可劫持点播路由，改为 `Expires: 0` 可注销设备），且未校验凭证 `uri` | 设备劫持与拒绝服务 | 约定 6：nonce 绑定信令源、`uri` 必须等于 Request-URI、nonce 一次性（Valkey `SET NX`）；验证代码已实现并有单测 |
| 15 | 首版验证只凭 From 识别设备，MESSAGE / BYE 不校验来源 | 伪造心跳、污染目录聚合、挂断他人点播 | 约定 5：必须来自注册源地址 / 同一 TCP 连接，否则 403；验证代码已实现并有单测 |
| 16 | 附录 G 的 SSRC 只有 4 位流水号（每域 10000 个），验证代码用进程内计数器分配且不检查占用，流 ID 由 SSRC 推导 | 多信令节点或计数回绕时撞号，`openRtpServer` 失败或串流 | 约定 3：按 ZLM 节点在 Valkey 中全局分配并检查占用，流 ID 不只依赖 SSRC，冲突时重新分配 |

### 未覆盖的范围

- 单端口复用收流（ZLM `rtp_proxy.port` / `openRtpServerMultiplex`）：没有 SSRC 白名单，任何发送者都能创建流，需要配合 `on_publish` 鉴权 hook，留到 P9 评估。
- 回放、下载、倍速、PTZ、目录订阅、报警与位置订阅、语音对讲、级联：P9 实现时再验证。
- ZLM hook（`on_stream_none_reader` 无人观看关闭、`on_rtp_server_timeout`、`on_stream_changed`）：验证中关闭了 hook，P9 的媒体调度需要基于它们实现。
- 真实设备互通：本验证的设备是 Go 模拟的 UA，P9 验收需与真实 IPC / NVR 或国标模拟器互通。

## 各方案优缺点

### 方案 A：sipgo + 自研 GB28181 层 + ZLM

- 优点：sipgo（BSD-2-Clause，2026-11 仍在发布）覆盖 RFC 3261 传输、事务与对话，支持 UDP / TCP / TLS / WS；GB28181 语义层代码量小、完全可控；ZLM 的 RTP 代理 API 直接覆盖三种传输模式与 SSRC 过滤，并能输出 HTTP-FLV / HLS / RTSP / RTMP / WebRTC。
- 中性：需要自研 MANSCDP、SDP（`y=`、`f=` 等私有字段）、SSRC 与摘要校验（含防重放），验证中约 900 行（含注释）。
- 缺点：sipgo 有若干缺陷与包级全局变量（问题 1～3）；ZLM 没有语义化版本。缓解措施见「影响」。

### 方案 B：现成的 Go GB28181 库

- 优点：开箱即有国标信令流程。
- 缺点：thinkgos/sip-gb28181 等项目规模小、维护不活跃，底层 SIP 栈不如 sipgo 完整；与平台的会话外置、按设备路由、观测体系集成需要大量改造。被否决。

### 方案 C：WVP-PRO 作为独立信令服务

- 优点：国标功能齐全、社区用户多。
- 缺点：引入 Java 运行时与独立数据库，违背纯 Go 技术栈；设备会话、权限、多租户与平台割裂，难以满足 BOLA 校验与统一观测；许可证与二次开发边界需要额外评估。被否决。

### 方案 D：自研 RTP/PS 收流与转封装

- 优点：媒体链路完全可控。
- 缺点：PS 解包、音视频同步、多协议输出、录制都要自研，工作量与风险远超收益；ZLM 已在验证中满足需求。被否决。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §2（video 与 ZLMediaKit）、§6（video 功能）、§10（P0 技术验证③）
- 规范：[测试规范](../standards/testing.md)（TEST-32、TEST-42、TEST-45、TEST-47）、[安全规范](../standards/security.md)
- 相关 ADR：ADR-0002（多模块工作区）、ADR-0011（可观测性标准栈）
- 改动记录：[0016 技术验证③](../0016-spike-gb28181-zlm.md)；交接文档 [0004](../0004-project-handoff.md) §3.5.1
- 验证代码：`test/spike/gb28181/`，运行入口 `make spike-gb28181`
