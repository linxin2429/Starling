# 0014 设备接入协议规范 v1（device-protocol-v1）

| 项目 | 内容 |
|---|---|
| 编号 | 0014 |
| 日期 | 2026-11-08 |
| 阶段 | P0 |
| 状态 | 已完成 |
| 关联 | 设计文档 §5.1、§5.2、§5.3、§5.6、§5.7、§5.8；ADR-0007、ADR-0008、ADR-0010、ADR-0012、ADR-0014；0003（事件契约 proto）；0004 §3.5.2 第 12 项 |

## 一、计划

### 1.1 背景与目标

ADR-0014 确定了「类 Alink 的 JSON 协议」，并约定完整规范写入 `docs/protocol/device-protocol-v1.md`。交接文档 0004 §3.5.2 第 12 项把该规范列为 P0 缺口：connector、processor、设备 SDK、simulator 都要以它为唯一协议依据，必须在 connector 实现（P2）之前完成。[错误码规范](standards/error-codes.md) 第 10 节也把设备侧数字码表与 errorx reason 的映射交给了这份文档。

目标：写出一份可直接据以编码和联调的协议规范，覆盖身份认证、Topic 体系与 ACL、统一报文、全部消息类型、在线判定、限流踢线、版本演进、多协议映射，以及与 `api/proto/iot/event/v1` 事件契约的字段对应关系。

### 1.2 范围

- 做：
  - 新增 `docs/protocol/device-protocol-v1.md`，内容覆盖：
    - 设备身份与认证：一机一密、一型一密（动态注册，HTTPS 与 MQTT 两种方式）、X.509 与 JITP、MQTT ClientId / Username / Password 签名算法、HTTP / CoAP 令牌、CoAP / LwM2M PSK 派生；给出由 Go 实际计算并经 openssl 交叉核对的测试向量。
    - Topic 体系：平台 Topic 统一使用 `/sys/…`、`/ota/…`、`/ext/…`、`/broadcast/…` 前缀，不使用 `$SYS`（mochi 拒绝客户端向大小写不敏感的 `$SYS` 前缀发布）；自定义 Topic 类；ACL 规则。
    - 统一 JSON 报文：请求、应答、统一错误码表、errorx reason 到设备错误码的映射、时间戳与时区、批量上报、大小限制、QoS 与重试语义、幂等（mid 与设备 `id`）。
    - 全部消息类型：属性上报 / 设置 / 获取、事件、服务调用（同步 RRPC / 异步）、影子、远程配置、NTP、OTA（含 MQTT 分片下载）、Job、文件上传、日志、标签、证书轮换、生命周期、网关子设备拓扑 / 上下线 / 代理上报、广播、自定义 Topic、透传（raw 与解析脚本）。
    - 在线 / 离线判定（心跳、遗嘱、防抖）、限流与踢线行为、协议版本演进规则。
    - CoAP / LwM2M / HTTP（及泛化 TCP / UDP、云云对接）到统一模型的映射概要。
    - 与 `UplinkEnvelope`、`DownlinkMessage`、`DeliveryAck`、`DeviceEvent` 字段的对应表，以及现有 proto 尚未覆盖、需要在后续阶段扩展的点。
    - 与阿里云 Alink 的差异清单（ADR-0014 落地约定第 8 条）。
  - 每个交互配 Mermaid `sequenceDiagram`，状态类内容配 `stateDiagram-v2`。
  - 在 CHANGELOG `[Unreleased]` 追加条目。
- 不做：
  - 不写任何 Go 代码：`protocol` 模块中的 alink / topic / 签名实现留给 P1/P2。计算测试向量的程序只放在 `./tmp/`，用完删除。
  - 不修改 proto：对应表中发现的 proto 缺口（如 `DeviceEventType` 尚无 ota / shadow / topo 等类型）只登记为遗留事项，由对应服务落地时按 MQ-71 扩展。
  - 不修改已接受的 ADR 与总体设计文档正文。

### 1.3 方案要点

- **以设计文档和 ADR 为约束**：Topic 表沿用设计文档 §5.2；一机一密口令格式沿用 §5.1 的 `v=1&et=<过期秒>&m=hmacsha256&s=<HMAC(deviceSecret, clientId\nusername\net)>`，本规范补足编码细节（UTF-8 密钥、十六进制小写签名、`et` 校验窗口）。
- **签名复用**：HTTP / CoAP 换取令牌、网关子设备 `topo/add` 与 `combine/login` 都复用同一个口令签名算法，降低 SDK 实现成本；动态注册与 PSK 派生使用带领域前缀的独立签名串，避免跨场景重放。
- **核对事实**：
  - mochi-mqtt v2.7.9 源码 `topics.go` 的 `IsValidFilter(filter, forPublish=true)` 用 `strings.EqualFold` 比较 `$SYS` 前缀，命中即拒绝；`server.go` 的 `processPublish` 对此直接丢弃报文（不应答）。ACL 拒绝时 QoS0 丢弃，MQTT 3.1.1 断开连接，MQTT 5 回 PUBACK 原因码 0x87。规范中的踢线和拒绝原因码以 mochi `packets/codes.go` 为准。
  - 字段对应表逐字段核对 `api/proto/iot/event/v1/envelope.proto` 与 `device_event.proto`。
- **文档结构**：概述 → 身份认证 → Topic 与 ACL → 报文与可靠性 → 各消息类型（每类：Topic、报文示例、时序图）→ 在线判定与连接管理 → 版本演进 → 多协议映射 → proto 对应表 → 与 Alink 差异 → 附录（测试向量、错误码、限制汇总）。
- **依赖**：不引入第三方依赖。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无代码改动。connector、processor、device、command、ota、pki 以及 SDK、simulator 后续以本规范为准实现 |
| API / proto | 无改动；登记 proto 待扩展项 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无改动；文档给出与现有事件契约的对应关系 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

- 风险：规范中的默认值（限流阈值、大小上限、超时）在压测前只是设计值。缓解：在规范中标明为默认值且可按产品 / 套餐配置，P2 压测后如需调整，走新的改动记录更新规范（向后兼容的调整不升主版本）。
- 风险：Mermaid 渲染失败或 markdownlint 报错。缓解：按 [文档规范](standards/documentation.md) 8.4 节的易错点书写，提交前执行 `make docs-lint`。
- 风险：示例中的密钥被 gitleaks 误报。缓解：示例密钥使用明显的占位值，提交前执行 `make secrets`。
- 回滚：纯文档改动，`git revert` 即可。

### 1.6 验证方式

- 测试向量：在 `./tmp/` 下用 Go 程序计算，并用 `openssl dgst -sha256 -hmac` 交叉核对，完成后删除程序。
- `make docs-lint`：markdownlint、Mermaid 渲染、改动记录命名全部通过。
- `make ci`：lint、docs-lint、`-race` 单测、覆盖率门禁、gitleaks 全部通过。
- `./scripts/check-change-record.sh --staged` 与 commitlint 校验提交信息。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/protocol/device-protocol-v1.md` | 设备接入协议规范 v1：15 章 + 2 个附录，31 张 Mermaid 图（26 张 `sequenceDiagram`、4 张 `stateDiagram-v2`、1 张 `flowchart`） |
| 新增 | `docs/0014-device-protocol-spec.md` | 本改动记录 |
| 修改 | `docs/standards/error-codes.md` | 第 10 节去掉「后续编写」，改为链接协议规范 4.4 节（码表）与 4.5 节（errorx reason 映射） |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 的 Added 追加本次条目 |
| 删除 | — | — |

规范内容与任务要求的对应：

| 要求 | 章节 |
|---|---|
| 设备身份；一机一密、一型一密、证书；ClientId / Username / Password 签名算法与测试向量；HTTP / CoAP 令牌；HTTPS 与 MQTT 动态注册；JITP | 第 2 章（2.1～2.10），向量见 2.5 节 TV-1～TV-5 |
| Topic 体系（`/sys/…` 前缀与 `$SYS` 说明）、自定义 Topic 类、ACL | 第 3 章 |
| 统一 JSON 报文、请求 / 应答 / 错误码、时间戳与时区、批量上报、大小限制、QoS 与重试、幂等（mid） | 第 4 章，批量与补传见 5.6、5.7 节 |
| 属性上报 / 设置 / 获取、事件、服务调用（同步 RRPC / 异步） | 第 5 章 |
| 影子 | 第 6 章 |
| 远程配置、NTP、标签、日志、文件上传、证书轮换 | 第 7 章 |
| OTA（含 MQTT 分片下载）、Job | 第 8 章 |
| 网关子设备拓扑、上下线、代理上报、打包上报、生命周期通知 | 第 9 章 |
| 广播、自定义 Topic 与解析脚本、透传 raw | 第 10 章 |
| 在线 / 离线判定（心跳、遗嘱、防抖）、限流与踢线 | 第 11 章 |
| 协议版本演进 | 第 12 章 |
| HTTP / CoAP / LwM2M（及 TCP / UDP、云云对接）映射 | 第 13 章 |
| 与 `UplinkEnvelope`、`DownlinkMessage`、`DeliveryAck`、`DeviceEvent` 的字段对应 | 第 14 章 |
| 与阿里云 Alink 的差异 | 第 15 章 |

### 2.2 与计划的偏差

- 新增一处计划外修改：`docs/standards/error-codes.md` 第 10 节原文写着协议规范「后续编写」，规范落地后改为直接链接，避免文档之间不一致。
- 设计文档 §5.2 的 Topic 表没有覆盖 MQTT 动态注册所需的 Topic，本规范新增 `/ext/register/{pk}/{dn}/request` 与 `/response`（只在注册连接中可用）；同样补充了 `thing/file/upload/request_reply`、`thing/job/update_reply` 等表中以「`_reply`」概括的应答 Topic 的具体名称。这些都是在设计文档框架内的细化，不改变已批准的设计，因此没有另写 ADR。
- 其余按计划执行，没有引入第三方依赖。

**评审后的修订**（同一提交内修正，未改变计划范围）：

- 4.8、11.6 节：上行未能提交时不再「不回 PUBACK、由设备按 MQTT 规则重发」。原因是平台强制 clean session，在途消息不会由协议层重传（MQTT 5 [MQTT-4.4.0-1]），不回确认会占满设备的在途窗口导致发布停住。改为：MQTT 5 回带原因码的 PUBACK / PUBREC（JetStream 写入失败 0x83、限流 0x97、ACL 0x87），MQTT 3.1.1 断开连接，设备在应用层用新的 PUBLISH 重发（`id` 不变），并给出 mochi `OnPublish` 的实现要点；时序图同步修正。0x96 只用于 DISCONNECT，单条超限改用 0x97；「持续超限」改为按 60 秒滑动窗口内被拒条数判定。11.7 节补充 3.1.1 被限流 / 写入失败断开的原因（新增 `uplink_unavailable`）。
- 6.3、11.5 节：去掉对「设备已完成订阅」信号的依赖，改为上线状态事件后固定延迟 5 秒补发；`NOT_SUBSCRIBED` 指令在会话内退避重试；影子由设备订阅后主动 `get` 兜底。14.6 节登记「订阅就绪信号有意不纳入契约」；3.4 节建议的订阅完成时限由 10 秒改为 5 秒；附录 A 增加补发延迟。
- 2.6 节：注册限速统一为 HTTP 429 + `code=6602`（MQTT 方式为 CONNACK 0x9F）；每次注册成功都重新生成 `deviceSecret` 并使旧值失效；补充 `productSecret` 泄露的风险与处置。13.1 节 HTTP 状态码映射补上 6602 → 429。
- 2.4、2.10 节：签名校验通过后检查节点类型，「子设备」产品直连返回 0x87（3.1.1 为 0x05，HTTP / CoAP 403）。
- 3.1、3.3、10.1 节：自定义 Topic 类与广播的 `{path}` 总长不超过 150 字节，保证按 `dn` 最长 64 字节实例化后不超过 256 字节的 Topic 上限。
- 3.4、10.2 节：明确设备上行不在 broker 内投递给任何订阅者（含自身），下行只由平台经 `DownlinkMessage` 发布；实现为 `OnPublish` 返回 `packets.CodeSuccessIgnore`。
- 14.1 节：`protocol` 取值补上 `PROTOCOL_GB28181`，并注明其由 video 服务使用、不走本协议。

**第二轮评审后的修订**（同一提交内修正，未改变计划范围）：

- 3.4、9.5 节：「网关代理子设备」ACL 改为逐条列出。发布：子设备的 `/sys/{subPk}/{subDn}/…` 上行 Topic（不含只属于网关的 `topo/*`、`sub/register`、`pack/post` 与 `cert/renew`）、`/ota/device/inform|progress/{subPk}/{subDn}`、有 `pub` 权限的自定义 Topic，条件是子设备已由本连接登录；订阅：`/sys/{subPk}/{subDn}/…` 下行与应答 Topic、`/ota/device/upgrade/{subPk}/{subDn}`、有 `sub` 权限的自定义 Topic、`/broadcast/{subPk}/…`，条件是存在拓扑关系。明确子设备不能使用 `/ext/ntp`、`/ext/register`、`/ext/session`。修正前网关代发的子设备 OTA 版本上报会被 ACL 拒绝，子设备 OTA 永远无法判定成功。
- 11.5、13.1、13.3、11.4 节：统一下行只在 command 离线队列中排队（connector 不本地暂存），`NO_SESSION` 回执不算失败、留在队列中；给出各接入方式的补发触发点。LwM2M 队列模式：窗口结束时发送 `kind=SLEEP` 信封产出 `state=SLEEP`，唤醒时以新 epoch 发送 `kind=CONNECT`（`lwm2m.wake=1`）产出 ONLINE，补发延迟为 0；修正时序图中 connector 本地排队的画法。HTTP：长轮询时 connector 先登记长轮询节点再向 command 拉取队列中的指令，不依赖上线状态事件。两项契约缺口（`UPLINK_KIND_SLEEP`、command 拉取接口）登记到 14.6 节。
- 11.3、2.10、11.8 节：遗嘱 Will Retain=1 时，MQTT 5 按 [MQTT-3.2.2-13] 回 CONNACK 0x9A 拒绝（mochi `validateConnect` 原生行为）；MQTT 3.1.1 由 connector 在 `OnPacketRead` 钩子中清除 `WillRetain` 后接受（mochi 的 `V5CodesToV3` 没有 0x9A 映射，否则会向 3.1.1 设备写出非法返回码）。原文「retain 标志被忽略」与 mochi 实际行为不符。
- 14.2、14.3 节：注明 `combine/*_reply`、`/ext/register/…/response` 与 HTTP / CoAP 同步响应由 connector 本地直接写出，不经过 `DownlinkMessage`；注册连接上的报文、令牌与注册请求、`combine` 请求本身不生成 `PUBLISH` 信封。
- 14.5、9.7 节：补全 `ConnectivityChange.state` 的来源（各信封类型与防抖结果到 ONLINE / OFFLINE / SLEEP 的映射）、`DeviceEvent.event_time`、`receive_time`、`hop`、`mid` 等公共字段与 `CommandReply.method`、`device_message_id`；明确 `gateway_offline` 按子设备产品防抖。
- 4.8、11.6 节：注明 mochi 单连接串行执行 `OnPublish`，同步提交使单连接 QoS1 吞吐约为 `1 / PubAck 往返时延`（推算值），网关 500 条/秒在 QoS1 下不一定可达；网关应使用 `pack/post`、`batch/post` 合并上报，P2 压测专项验证。
- 2.7.1 节：交叉引用「证书在线轮换见 7.7 节」改为 7.6 节。
- 附录 A：补充 LwM2M 唤醒补发延迟为 0、HTTP 长轮询单次拉取 50 条。

### 2.3 验证结果

- 测试向量：在 `./tmp/vec/` 用 Go 标准库（`crypto/hmac`、`crypto/sha256`、`hash/crc32`）计算 TV-1～TV-5、CRC-32 校验向量（`123456789` → `cbf43926`）与分片应答头长度（110 字节 → `0x006E`）；再用 `printf … | openssl dgst -sha256 -hmac …` 独立复算 TV-1、TV-4、TV-5，结果一致。程序已删除。
- mochi-mqtt 行为核对：`go mod download github.com/mochi-mqtt/server/v2@latest` 解析为 v2.7.9；阅读 `topics.go` 的 `IsValidFilter`（`strings.EqualFold` 比较 `$SYS` 前缀）、`server.go` 的 `processPublish`（非法 Topic 直接丢弃；ACL 拒绝时 QoS0 丢弃、3.1.1 断开、MQTT 5 回 0x87）以及 `packets/codes.go` 的原因码，规范第 3、11 章据此编写。评审修订时再次核对 `processPublish` 中 `OnPublish` 返回值的处理：`ErrRejectPacket` 直接返回（不回 PUBACK）；`CodeSuccessIgnore` 照常回 PUBACK 但跳过 `publishToSubscribers`；MQTT 5 且 QoS>0 时其他 `packets.Code` 被写入 PUBACK 的原因码（QoS2 也只回 PUBACK），3.1.1 时则继续正常处理。`packets.Code` 为可比较结构体（`Reason` + `Code`），`errors.Is` 按整体比较，因此 Code 同为 0x83 的自定义值不会被当作 `ErrRejectPacket`。MQTT 5 PUBACK / PUBREC 允许的原因码按 MQTT 5.0 §3.4.2.1 / §3.5.2.1 核对。
- `npx --yes markdownlint-cli2@0.24.0 --no-globs docs/protocol/device-protocol-v1.md docs/0014-device-protocol-spec.md`：0 issues。
- `make docs-lint`：markdownlint 55 个文件 0 issues；Mermaid 校验通过（全仓 91 个图，其中本规范 31 个）；改动记录与 ADR 命名、编号检查通过。
- `make ci`：退出码 0。golangci-lint 各模块 0 issues、模块架构检查通过、docs-lint 通过、`-race` 单测全部 ok、覆盖率门禁通过（pkg 94.41%）、gitleaks「no leaks found」（示例密钥均为 `DocsOnly…NotReal…` 形式的占位值，未被误报）。
- 第二轮评审修订的核对：阅读 mochi-mqtt v2.7.9 源码（`server.go` 的 `attachClient` 与 `validateConnect`：`Will.Retain && RetainAvailable == 0` 返回 `ErrRetainNotSupported`（0x9A），不区分协议版本；`SendConnack` 只按 `packets.V5CodesToV3` 映射 3.1.1 返回码，表中没有 0x9A；`clients.go` 的 `ReadPacket` 在解码 CONNECT 后即调用 `OnPacketRead`，早于 `ParseConnect` 与 `validateConnect`）；对照 `api/proto/iot/event/v1/device_event.proto` 核对 `DeviceEvent`、`ConnectivityChange`、`CommandReply` 全部字段；用 Python 脚本检查全文「N.N 节」交叉引用，除指向 MQTT 规范的 4.7.2 外全部有效。
- 第二轮修订后 `make docs-lint`：markdownlint 55 个文件 0 issues；Mermaid 校验通过（91 个图）；改动记录与 ADR 命名、编号检查通过。随后重新执行 `make ci`：退出码 0，golangci-lint 各模块 0 issues、模块架构检查通过、docs-lint 通过、`-race` 单测全部 ok、覆盖率门禁通过（pkg 94.41%）、gitleaks「no leaks found」。本任务只改文档，不涉及集成测试包，无需运行 `-tags integration`。
- `./scripts/check-change-record.sh --staged`：「✓ 已新增改动记录：docs/0014-device-protocol-spec.md」；`.cache/tools/bin/commitlint lint --message <提交信息文件>`：「✔ commit message」。

### 2.4 遗留问题与后续事项

- **proto 待扩展**（规范 14.6 节）：`DeviceEventType` 与 `DeviceEvent.payload` 目前只有 PROPERTY、EVENT、STATUS、REPLY；ota、job、shadow、topo、raw、`req.*` 等类型由对应服务落地时按 MQ-71 扩展。还需要在 proto 注释中补充：广播时 `DownlinkMessage.device_id` 为空的约定、`UplinkEnvelope.properties` 的键名约定。
- **设备重发去重的状态存储**（规范 4.9 节）：processor 的 10 分钟去重窗口需要存储位置；总体设计 §5.5 的 Valkey key 归属表中 processor 尚无前缀，由 processor 设计文档确定并登记。
- **实现**：`protocol` 模块的 alink（报文编解码）、topic（Topic 解析与 ACL 匹配）、签名（口令、注册、PSK 派生）包在 P1/P2 实现，单元测试必须包含 2.5 节测试向量，解析类代码配 fuzz 测试；设备 SDK 与 simulator 按本规范实现，e2e 覆盖各类 Topic。
- **默认参数待压测确认**：限流、大小上限、超时等默认值（附录 A）在 P2 压测后如需调整，走新的改动记录更新本规范。
- **契约扩展**（规范 14.6 节）：`UPLINK_KIND_SLEEP` 在 connector-coap 落地时追加到 proto；command 的 HTTP 长轮询拉取接口在 command 落地时定义（名称、权限码、原子出队语义）。
- **单连接同步提交吞吐**（规范 4.8 节）：P2 压测专项验证网关场景（三副本流）下单连接 QoS1 吞吐，结果写入附录 A。
- **CoAP 令牌选项号**：65001 位于 RFC 7252 的实验用途区间，若后续需要与第三方 CoAP 代理互通，再评估是否改用其他编号（兼容方式为两个编号并存）。
