# 设备接入协议规范 v1

| 项目 | 内容 |
|---|---|
| 协议版本 | v1（报文 `version` 字段取值 `1.0`） |
| 状态 | 生效。P4 契约与共享库先行，设备侧能力尚未启用，范围见 1.5 节 |
| 首次发布 | 2026-11-08（改动记录 [0014](../0014-device-protocol-spec.md)） |
| 依据 | [总体设计](../architecture/platform-design.md) §5.1、§5.2、§5.3、§5.6、§5.7、§5.8；[ADR-0014 类 Alink 设备协议](../adr/0014-alink-style-device-protocol.md)；P4 设计的内容另依据 [P4 跨服务契约](../design/p4-contracts.md) 与 [P4 总览](../design/p4.md) |
| 适用对象 | connector（mqtt / http / coap / tcp）、processor、device、command、ota、pki、设备 SDK（`sdk/device-go`）、simulator、edge-agent |

本文是设备与平台之间应用层协议的**唯一依据**。connector、processor、设备 SDK、simulator 的实现与本文不一致时，以本文为准；本文与总体设计、ADR 冲突时，以总体设计和 ADR 为准，并通过改动记录修正本文。

## 1. 概述

### 1.1 规范用语

- **必须 / 禁止**：强制要求，违反即视为不兼容实现。
- **应 / 不应**：推荐做法，偏离时要有充分理由。
- **可以**：可选能力。
- 本文中的「默认值」均可由产品配置或租户套餐在给定范围内调整；未特别说明时，范围上限即本文给出的上限。

### 1.2 术语

| 术语 | 含义 |
|---|---|
| `pk`（productKey） | 产品标识，由平台生成，全局唯一，不可修改 |
| `dn`（deviceName） | 设备名称，在产品内唯一，不可修改；更换 `dn` 等同于更换设备身份 |
| `deviceId` | 平台内部设备 ID（UUIDv7，ADR-0010），设备侧不可见、不使用 |
| `deviceSecret` | 一机一密的设备密钥 |
| `productSecret` | 一型一密的产品密钥，只用于动态注册 |
| 直连设备 | 自己与平台建立连接的设备（含网关本身） |
| 网关 / 子设备 | 子设备不直接连接平台，由网关代为认证、上报和接收下行 |
| `mid` | 平台内部消息 ID（UUIDv7），由接入层为每条上行生成，作为全链路幂等键（ADR-0008） |
| 报文 `id` | 设备报文中的消息 ID，只用于请求与应答配对，与 `mid` 无关 |
| 系统 Topic | 平台定义语义的 Topic（`/sys/…`、`/ota/…`、`/ext/…`、`/broadcast/…`） |
| 自定义 Topic | 产品定义的 Topic 类实例化后的 Topic（`/{pk}/{dn}/user/…`） |
| 物模型（TSL） | 产品的属性、事件、服务定义（总体设计 §5.3） |
| 接入层 | connector 各部署单元：mqtt、http、coap（含 LwM2M）、tcp |

### 1.3 协议栈与归一

所有接入协议在 connector 中归一为统一上行信封 `UplinkEnvelope` 与下行消息 `DownlinkMessage`（`api/proto/iot/event/v1/envelope.proto`），processor 及之后的链路与接入协议无关。MQTT 是主承载协议，本文的 Topic 与报文以 MQTT 为基准描述，其他协议按第 13 章映射到等价 Topic。

**协议归一总览**

```mermaid
flowchart LR
  MQ["MQTT 3.1.1 / 5.0<br/>TCP · TLS · WS · WSS"] --> CM["connector-mqtt"]
  HT["HTTPS 设备接口"] --> CH["connector-http"]
  CO["CoAP / DTLS"] --> CC["connector-coap"]
  LW["LwM2M 1.0 / 1.1"] --> CC
  TU["泛化 TCP / UDP"] --> CT["connector-tcp"]
  CM -->|"UplinkEnvelope"| UP[["NATS UPLINK"]]
  CH -->|"UplinkEnvelope"| UP
  CC -->|"UplinkEnvelope"| UP
  CT -->|"UplinkEnvelope"| UP
  UP --> PROC["processor<br/>与接入协议无关"]
  PROC -->|"DeviceEvent"| EVT[["NATS EVENTS"]]
  PROC -.->|"DownlinkMessage 系统回复"| CM
  CMD["command / device / ota"] -.->|"DownlinkMessage"| CM
```

### 1.4 通用约定

- **字符编码**：Topic、JSON 报文、口令均为 UTF-8，JSON 报文不得带 BOM。
- **JSON**：遵循 RFC 8259；对象键区分大小写；禁止重复键（平台遇到重复键按格式错误 400 处理）。
- **时间**：报文中的时间一律为 Unix 毫秒时间戳（UTC，整数），见 4.6 节；签名中的 `et` 为 Unix 秒。
- **接入端点**：默认端口如下，实际地址由部署决定。生产环境**必须**只开放加密端口（[安全规范](../standards/security.md) SEC-110）。

  | 协议 | 端口 | 说明 |
  |---|---|---|
  | MQTT over TCP | 1883 | 仅开发 / 内网，生产关闭 |
  | MQTT over TLS | 8883 | 生产主端口；TLS 1.2 / 1.3，服务端证书 ECDSA P-256 |
  | MQTT over WSS | 443（路径 `/mqtt`） | 子协议 `mqtt`；WS（无 TLS）仅开发使用 |
  | HTTPS 设备接口 | 443（路径前缀 `/v1`） | 见 13.1 节 |
  | CoAP / CoAP over DTLS | 5683 / 5684 | 5683 仅开发；DTLS 1.2，支持 Connection ID（RFC 9146） |
  | LwM2M 引导服务 | 5783 / 5784 | 5783 仅开发 |

### 1.5 实施状态

| 状态 | 范围 |
|---|---|
| 已实现（P1～P3） | MQTT 接入（3.1.1 与 5.0，含 WebSocket），一机一密与平台设备 CA 证书认证（2.3～2.5 节、2.7.1 节前半部分），物模型消息（第 5 章，5.7 节除外），广播、自定义 Topic 与透传（第 10 章），连接管理（第 11 章） |
| P4 尚未启用 | 动态注册（2.6 节），TLS 握手规则、租户 CA 与 JITP（2.7.1 节后半部分、2.7.2 节），历史补传（5.7 节），影子（第 6 章），远程配置、NTP、标签、设备日志、文件与证书轮换（第 7 章），OTA 与 Job（第 8 章），网关与子设备（第 9 章），11.6 节第二张表中的限额，以及正文中标注「P4 设计」的条目 |
| 未实现，P6 | HTTP、CoAP、LwM2M、泛化 TCP / UDP 接入与云云对接（2.8、2.9 节，第 13 章）。`POST /v1/register` 例外，它属于 P4 设计 |

P4 批次 1 已声明 14.5 节的事件契约，并提供 8.2 节的签名输入与验签、8.5 节的分片编解码。平台部署并启用对应能力之前，设备仍得到 3.2 节「能力未启用时的应答」。

## 2. 设备身份与认证

### 2.1 身份标识

| 标识 | 字符集与长度 | 规则 |
|---|---|---|
| `productKey` | `^[A-Za-z0-9]{8,32}$` | 平台生成（默认 11 位），全局唯一 |
| `deviceName` | `^[A-Za-z0-9_@:-]{4,64}$` | 产品内唯一；**不含** `.`、`/`、`+`、`#`、`$` 和空白，保证可以安全拼入 Topic 与 ClientId |
| ClientId / Username | `{pk}.{dn}` | 两者都**必须**严格等于 `{pk}.{dn}`，大小写敏感 |
| 物模型标识符（属性、事件、服务） | `^[A-Za-z_][A-Za-z0-9_]{0,63}$` | 自定义模块中的标识符写作 `{module}:{identifier}`。产品定义物模型时另受更严的规则约束（字母开头、不含连续下划线、不以下划线结尾、同一作用域内不区分大小写唯一且模块标识符与默认模块的属性、事件、服务标识符共享作用域、struct 字段不得命名为 `value` 或 `time`、服务标识符不得以 `_reply` 结尾（否则请求 Topic 与另一服务的应答 Topic 相同，§3.2）、带模块前缀的完整标识符不超过 64 字节，见 `docs/design/product.md` §4 D7、§5.3），设备侧按本列字符集解析即可 |
| `deviceSecret` / `productSecret` | 32 位 `[A-Za-z0-9]` | 由平台用 `crypto/rand` 生成，落库前信封加密（SEC-04）。`deviceSecret` 在创建（含批量创建）或重置时返回一次明文，之后可经「查看密钥」获取（单独权限码，每次写审计，只允许用户主体，SEC-25，`docs/design/device.md` §6.3），平台内部经认证上下文接口把明文交给接入层（connector）的进程内存，用于校验签名与派生 PSK，不落盘（ADR-0035）；`productSecret` 创建时不返回明文，经「重置」（响应返回新值）或「查看密钥」（单独权限码，每次写审计，只允许用户主体）获取（`docs/design/product.md` §6.6） |

接入层在认证前**必须**先按上表校验 ClientId 与 Username 的格式，不合法直接拒绝（2.10 节），防止 Topic 注入。

### 2.2 认证方式总览

| 方式 | 凭证 | 适用协议 | 说明 |
|---|---|---|---|
| 一机一密 | `deviceSecret` | MQTT、HTTP、CoAP | 口令签名（2.4 节）；HTTP / CoAP 用签名换取令牌（2.8 节） |
| 一型一密 | `productSecret` | HTTPS、MQTT（TLS） | 只用于动态注册，换取 `deviceSecret` 后改用一机一密（2.6 节） |
| X.509 证书 | 设备证书 + 私钥 | MQTT（TLS）、CoAP / LwM2M（DTLS） | 双向 TLS，证书 CN 为 `{pk}.{dn}`（2.7 节） |
| JITP | 租户 CA 签发的设备证书 | MQTT（TLS） | 首次连接时自动注册设备（2.7.2 节） |
| PSK | 由 `deviceSecret` 派生的预共享密钥 | CoAP / LwM2M（DTLS-PSK） | 2.9 节 |
| 子设备代理认证 | 子设备的 `deviceSecret` | 经网关 | 网关用子设备签名执行 `combine/login`（第 9 章） |

产品的「认证方式」配置决定设备可以使用的方式；设备使用产品未启用的方式时按认证失败处理。

### 2.3 MQTT 连接参数

| 参数 | 要求 |
|---|---|
| 协议版本 | MQTT 3.1.1（协议级别 4）或 5.0（协议级别 5）；不支持 3.1（协议级别 3），返回 CONNACK 0x01 |
| ClientId | `{pk}.{dn}` |
| Username | `{pk}.{dn}` |
| Password | 一机一密：2.4 节格式；动态注册：2.6.2 节格式；证书认证：留空（平台忽略） |
| Keep Alive | 30 ～ 1200 秒，推荐 60 秒，见 11.2 节 |
| Clean Session / Clean Start | 平台不跨连接保持会话：3.1.1 的 `cleanSession=0` 被当作 1 处理（CONNACK Session Present 恒为 0）；5.0 的 Session Expiry Interval 被平台改写为 0。设备**必须**在每次连接后重新订阅；未确认的 QoS1 / QoS2 上行不会由协议层重传，由设备在应用层重发（4.8 节） |
| Will | 可以设置，规则见 11.3 节 |
| 增强认证（MQTT 5 AUTH） | 不支持，携带 Authentication Method 时返回 CONNACK 0x8C |

MQTT 5 的 CONNACK 会携带平台能力：Maximum Packet Size（262144）、Retain Available（0）、Shared Subscription Available（0）、Topic Alias Maximum、Receive Maximum、Server Keep Alive（仅在设备取值越界时出现）。

### 2.4 一机一密口令签名算法

口令为 `application/x-www-form-urlencoded` 形式的键值对，键的顺序不限：

```text
v=1&et=<过期时间>&m=hmacsha256&s=<签名>
```

| 键 | 必填 | 说明 |
|---|---|---|
| `v` | 是 | 签名版本，固定为 `1` |
| `et` | 是 | 签名过期时间，Unix 秒（十进制整数） |
| `m` | 是 | 签名算法，固定为 `hmacsha256` |
| `s` | 是 | 签名，64 位小写十六进制 |

签名计算：

1. 待签名串 `S = clientId + "\n" + username + "\n" + et`，其中 `\n` 为单个换行符（0x0A），`et` 与口令中的取值逐字相同。
2. `s = lowercase_hex( HMAC-SHA256( key = UTF-8(deviceSecret), message = UTF-8(S) ) )`。密钥直接使用 `deviceSecret` 字符串的 UTF-8 字节，**不做**十六进制或 Base64 解码。

平台校验规则：

- `v`、`m` 取值不支持时返回认证失败。口令中的未知键被忽略（不参与签名），便于向后兼容扩展。
- 口令不超过 1024 字节。超长、缺少必填键、已知键（`v`、`a`、`et`、`n`、`m`、`s`）重复或取值格式不符时返回认证失败。`et` 只含十进制数字，不带符号与空白。
- `et` 必须满足 `now - 300 < et ≤ now + maxTtl`：允许设备时钟最多慢 5 分钟；`maxTtl` 由产品配置，默认 30 天，上限 3650 天（只用于无可靠时钟的设备，存在口令泄露后长期可用的风险，开启时需要评审）。
- 签名比较使用常量时间比较（SEC-33）；比较前把设备提交的 `s` 转为小写。
- 签名只在 CONNECT 时校验；连接建立后 `et` 到期不会导致断开。
- 校验通过后还要检查设备状态与节点类型：未激活或离线的设备可以上线；禁用、已删除的设备，以及节点类型为「子设备」的设备拒绝连接（2.10 节）。

**一机一密 MQTT 上线流程**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector-mqtt
  participant DV as device 认证接口
  participant V as Valkey 会话注册表
  participant P as processor
  D->>C: CONNECT clientId=username={pk}.{dn}，password=v=1...
  C->>C: 校验 ClientId 与 Username 格式、准入限速
  C->>DV: 查询认证上下文（本地缓存 + singleflight + 负缓存）
  DV-->>C: 密钥、设备状态、租户与产品 ID
  C->>C: 校验 et 窗口与 HMAC 签名
  C->>V: 生成 epoch，Lua CAS 写入会话
  V-->>C: 旧会话所在节点（如有）
  opt 存在旧会话
    C->>C: 经 iot.node.{node}.ctl 踢掉旧连接（0x8E）
  end
  C-->>D: CONNACK 0x00
  C->>P: UPLINK（kind=CONNECT，带 epoch）
  P->>P: 产出 status 事件（ONLINE）
```

### 2.5 签名测试向量

以下向量由 Go 标准库 `crypto/hmac` 计算，并用 `openssl dgst -sha256 -hmac` 交叉核对。示例中的密钥只用于文档，不对应任何真实设备。设备 SDK 与 connector 的单元测试**必须**包含这些向量。

| 编号 | 场景 | 输入 | 待签名串（`\n` 表示换行符） | 签名 `s` |
|---|---|---|---|---|
| TV-1 | 一机一密 | pk=`a1B2c3D4e5F`，dn=`dev-0001`，deviceSecret=`DocsOnlyDeviceSecretNotReal00001`，et=`1893456000` | `a1B2c3D4e5F.dev-0001\na1B2c3D4e5F.dev-0001\n1893456000` | `4f8128cec62cfcc67da5c1053b763d83776d3520bb30c08744b5c861a8747275` |
| TV-2 | 一机一密（dn 含 `_@:`） | pk=`a1B2c3D4e5F`，dn=`meter_07@floor:3`，deviceSecret=`DocsOnlyDeviceSecretNotReal00002`，et=`1767225600` | `a1B2c3D4e5F.meter_07@floor:3\na1B2c3D4e5F.meter_07@floor:3\n1767225600` | `6c93b8637de8e052f8ddc97fa7cf930077cd42f225e11fd06e23dbff84e319cb` |
| TV-3 | 子设备签名（`topo/add`、`combine/login`） | pk=`k9SubProd01`，dn=`sensor-0042`，deviceSecret=`DocsOnlyDeviceSecretNotReal00003`，et=`1893456000` | `k9SubProd01.sensor-0042\nk9SubProd01.sensor-0042\n1893456000` | `07e2d4fb23ead571743a90965362f84a08d716f7c78f87f9ed779bd61a08adc6` |
| TV-4 | 动态注册（2.6 节） | pk=`a1B2c3D4e5F`，dn=`dev-0002`，productSecret=`DocsOnlyProductSecretNotReal0001`，et=`1893456000`，n=`Qm9vdHN0cmFw0001` | `register\na1B2c3D4e5F\ndev-0002\n1893456000\nQm9vdHN0cmFw0001` | `a207cd285e37f2ef8b90f2a3d5dcf94dae0c28fc4099aa451ff0ca0fa284eb51` |
| TV-5 | PSK 派生（2.9 节） | pk=`a1B2c3D4e5F`，dn=`dev-0001`，deviceSecret=`DocsOnlyDeviceSecretNotReal00001` | `iot-psk-v1\na1B2c3D4e5F.dev-0001` | `b8f881e0aa27e169ddc5be68f5610541f12de3886404d0e3c6569679c9f359c0` |

TV-1 对应的完整 MQTT 连接参数：

```text
ClientId: a1B2c3D4e5F.dev-0001
Username: a1B2c3D4e5F.dev-0001
Password: v=1&et=1893456000&m=hmacsha256&s=4f8128cec62cfcc67da5c1053b763d83776d3520bb30c08744b5c861a8747275
```

参考实现（Go）：

```go
// Sign 计算一机一密口令签名：HMAC-SHA256(deviceSecret, clientId\nusername\net) 的小写十六进制。
func Sign(deviceSecret, clientID, username, et string) string {
    mac := hmac.New(sha256.New, []byte(deviceSecret))
    mac.Write([]byte(clientID + "\n" + username + "\n" + et))
    return hex.EncodeToString(mac.Sum(nil))
}
```

### 2.6 一型一密动态注册

> P4 设计，未实施。启用前的应答见 3.2 节。

一型一密用于产线无法逐台烧录 `deviceSecret` 的场景：同一产品的设备烧录相同的 `productSecret`，首次启动时用它换取本设备的 `deviceSecret`，之后改用一机一密连接。

产品配置决定注册模式：

| 模式 | 规则 |
|---|---|
| 预注册（白名单） | 设备必须已在平台创建，否则返回 6600 |
| 免预注册 | 设备不存在时自动创建（`dn` 按 2.1 节校验）；已存在时与预注册模式相同。自动创建受产品与租户的设备数配额约束，超限返回 6900 |

共同规则：

- **只能通过加密通道**（HTTPS、MQTT over TLS / WSS）注册，明文端口直接拒绝。
- 设备激活之后不能再注册：设备曾经上线或当前在线时返回 6601。重置密钥不改变激活状态，用户须把新密钥写入设备，或删除设备后重新创建。设备已禁用时返回 6901，不论是否激活。
- **每次注册成功都重新生成 `deviceSecret`**：设备激活前重复注册时，平台生成新密钥并使旧密钥立即失效，不返回已有的密钥。同一设备在激活前被重复注册时记录审计并计入指标（不按 `dn` 区分，`dn` 只写入审计与日志，OBS-11），供安全告警使用。
- 注册签名的待签名串为 `"register" + "\n" + pk + "\n" + dn + "\n" + et + "\n" + n`，密钥为 `productSecret` 的 UTF-8 字节，输出小写十六进制（向量 TV-4）。前缀 `register` 用于与设备口令签名做领域隔离。
- `et` 窗口比口令更严格：`now - 300 < et ≤ now + 600`。
- `n` 为设备生成的随机串（`^[A-Za-z0-9_-]{8,64}$`），平台在 15 分钟内对 `(pk, dn, n)` 去重，重复返回 6603，防止重放。一次请求无论成功失败都会占用 `n`，设备重试时**必须**使用新的 `et` 与 `n`。没有收到应答时同样重新注册，以最后一次收到的密钥为准。
- 限速（默认值）：每个产品 10 次/秒、突发 50，每个来源 IP 5 次/分钟（IPv6 按 /64 合并）。限速在签名校验之前，签名错误的请求同样计数。超限时 HTTPS 方式的状态码为 429、响应体 `code` 为 **6602**，并带 `Retry-After`；MQTT 方式在 CONNECT 阶段即拒绝，返回 CONNACK 0x9F（3.1.1 为 0x03）。
- 收到 6602、429、503 或没有收到应答时，设备按 11.8 节退避后重试；其他失败不自动重试。
- 响应中的 `deviceSecret` 只返回这一次；设备**必须**在收到后持久化，再断开注册连接。

**注册结果**

MQTT 一列中，CONNACK 原因码写作「5.0 / 3.1.1」；「在 `response` 中返回」指连接成功之后以 2.6.2 节的应答报文返回同一 `code`。

| 结果 | `code` | HTTPS 状态码 | MQTT |
|---|---|---|---|
| 成功 | 200 | 200 | 在 `response` 中返回 |
| 请求格式错误 | 400 | 400 | ClientId、Username 不合法 0x85 / 0x02，口令不合法 0x86 / 0x04，`request` 不合法时在 `response` 中返回 |
| 请求正文过大 | 413 | 413 | — |
| 请求过于频繁 | 6602 | 429 | 0x9F / 0x03 |
| 签名错误、`et` 越界或 nonce 重复 | 6603 | 400 | 0x86 / 0x04 |
| 产品未开启动态注册 | 6600 | 400 | 0x87 / 0x05 |
| 预注册模式下设备不存在 | 6600 | 400 | 在 `response` 中返回 |
| 设备已激活 | 6601 | 400 | 在 `response` 中返回 |
| 设备已禁用 | 6901 | 400 | 在 `response` 中返回 |
| 设备数超出配额 | 6900 | 400 | 在 `response` 中返回 |
| 租户停用 | 429 | 429 | 0x97 / 0x03 |
| 来源被拉黑 | 403 | 403 | 0x8A / 0x05 |
| 平台依赖不可用或处理超时 | 503 | 503 | 0x88 / 0x03，或在 `response` 中返回 |
| 平台内部错误 | 500 | 500 | 0x88 / 0x03，或在 `response` 中返回 |

**`productSecret` 泄露的风险与处置**：同一产品的全部设备共享 `productSecret`，一旦泄露，攻击者可以抢先注册所有已预注册但尚未激活的设备（免预注册模式下还能任意创建设备），拿到有效的 `deviceSecret`。上面的「每次注册重新生成密钥」保证合法设备随后注册时会使攻击者拿到的密钥失效（反之亦然，合法设备会因认证失败暴露异常），但不能阻止抢注本身。因此：

- 安全要求高的产品**应**使用一机一密烧录或 X.509 证书，不开启动态注册；需要开启时**应**使用预注册（白名单）模式，并在产线完成首次上线（激活）后再出厂，缩短设备处于「未激活」状态的窗口。
- 平台对以下情况告警：同一 `dn` 在激活前被重复注册、来源 IP 与产品常见来源不符、注册量突增。
- 确认泄露后，用户在平台**重置 `productSecret`**（旧值立即失效，之后用旧值签名的注册返回 6603），并对泄露窗口内注册、尚未正常上线的设备重置 `deviceSecret`；已激活的设备不受影响（6601 保证已激活设备不能被重新注册）。

#### 2.6.1 HTTPS 方式

```http
POST /v1/register HTTP/1.1
Host: iot-device.example.com
Content-Type: application/json

{"productKey":"a1B2c3D4e5F","deviceName":"dev-0002","v":"1","et":1893456000,"n":"Qm9vdHN0cmFw0001","m":"hmacsha256","s":"a207cd285e37f2ef8b90f2a3d5dcf94dae0c28fc4099aa451ff0ca0fa284eb51"}
```

成功响应（HTTP 200）：

```json
{"code":200,"msg":"success","data":{"productKey":"a1B2c3D4e5F","deviceName":"dev-0002","deviceSecret":"<32 位设备密钥>"}}
```

请求**必须**带 `Content-Type: application/json` 与 `Content-Length`，正文不超过 4096 字节，不使用分块传输。请求体的字段都为必填，平台忽略未知字段。一个连接只处理一次请求，平台应答后关闭连接，整个过程不超过 10 秒。

失败时响应体为 `{"code":6601,"msg":"device already activated"}` 的形式，`code` 与 HTTP 状态码见 2.6 节「注册结果」。

**HTTPS 动态注册**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant P as 平台
  D->>P: POST /v1/register（pk、dn、et、n、签名）
  P->>P: 检查来源 IP 与产品的注册限速
  alt 超过注册限速
    P-->>D: HTTP 429，code=6602
  else 未超限
    P->>P: 校验 et 窗口、nonce、签名与产品注册开关
    alt 设备存在且未激活，或免预注册且设备不存在
      P->>P: 生成新的 deviceSecret（旧值失效），记录审计
      P-->>D: HTTP 200，code=200，data 含 deviceSecret
      D->>D: 持久化 deviceSecret，之后按一机一密连接
    else 校验失败，或设备不满足注册条件
      P-->>D: code=6600、6601、6603、6900 或 6901
    end
  end
  P-->>D: 关闭连接
```

#### 2.6.2 MQTT 方式

设备以注册口令建立一个**仅用于注册**的 MQTT 连接：

```text
ClientId: a1B2c3D4e5F.dev-0002
Username: a1B2c3D4e5F.dev-0002
Password: v=1&a=register&et=1893456000&n=Qm9vdHN0cmFw0001&m=hmacsha256&s=a207cd285e37f2ef8b90f2a3d5dcf94dae0c28fc4099aa451ff0ca0fa284eb51
```

口令中 `a=register` 表示注册连接。注册连接的约束：

- 只允许先订阅 `/ext/register/{pk}/{dn}/response`，再发布一次 `/ext/register/{pk}/{dn}/request`（QoS0 或 QoS1）。次序不符、重复发布、使用其他 Topic 或通配订阅时，平台断开连接（MQTT 5 原因码 0x87）。
- 一条连接只处理一次注册，无论成功失败都不能在同一连接上重试，设备以新的 `et` 与 `n` 重新建立注册连接。`request` 不是合法 JSON 时应答 400，`id` 为空字符串，这次机会同样用完。
- 注册连接不允许设置遗嘱，否则返回 CONNACK 0x87（3.1.1 为 0x05）。TLS 握手中提交了客户端证书的连接按证书认证，不进入注册流程。
- 平台以 QoS1 发送 `response`（设备以 QoS0 订阅时为 QoS0），收到 PUBACK 后立即断开，最迟在发送后 5 秒断开（MQTT 5 原因码 0x00）。连接建立 60 秒仍未完成时断开（0x98），平台节点下线时断开（0x8B）。
- 注册连接不产生上线事件，不占用设备会话。

请求与响应报文：

```json
{"id":"1","version":"1.0","method":"register.request","params":{}}
```

```json
{"id":"1","code":200,"msg":"success","data":{"productKey":"a1B2c3D4e5F","deviceName":"dev-0002","deviceSecret":"<32 位设备密钥>"}}
```

**MQTT 动态注册**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant P as 平台
  D->>P: CONNECT（TLS，password 含 a=register）
  P->>P: 校验限速、et 窗口、nonce、签名与产品注册开关
  P-->>D: CONNACK 0x00（注册连接）
  D->>P: SUBSCRIBE /ext/register/{pk}/{dn}/response
  P-->>D: SUBACK
  D->>P: PUBLISH /ext/register/{pk}/{dn}/request
  P->>P: 核对设备状态，生成新的 deviceSecret
  P-->>D: PUBLISH response（code=200，含 deviceSecret）
  D->>D: 持久化 deviceSecret
  D-->>P: PUBACK
  P-->>D: DISCONNECT
  D->>P: 以一机一密口令重新 CONNECT
```

### 2.7 X.509 证书认证

#### 2.7.1 证书认证规则

- 设备与 connector 建立双向 TLS，TLS 在 connector 终止。
- 设备证书的 Subject CN **必须**为 `{pk}.{dn}`；ClientId 与 Username **必须**等于 CN；Password 留空（平台忽略）。
- 证书链必须由平台设备 CA 或租户已注册的 CA（2.7.2 节）签发；推荐 ECDSA P-256 密钥，RSA 至少 2048 位（[安全规范](../standards/security.md) SEC-31）。
- 连接时校验：链与有效期、吊销状态（证书被吊销后不能再连接，平台同时断开以它认证的连接，见 11.7 节；平台机制见 [ADR-0039](../adr/0039-pki-device-certificate-binding.md)）、证书已绑定到该设备、设备状态未禁用。证书绑定到具体的设备而不是设备名，因此同名设备删除后重建时旧证书不能连接。
- 证书在线轮换见 7.6 节。

**TLS 握手规则（P4 设计，未实施）**

- 设备证书的 RSA 密钥为 2048～4096 位。证书链最多 4 张，设备证书 DER 不超过 4096 字节。
- 平台证书须同时提交中间 CA 证书。租户 CA 必须是设备证书的直接签发者，设备提交的其他中间证书不参与验证。
- 平台在 TLS 握手中请求客户端证书，但不列出可接受的 CA 名单。设备配置了证书时**必须**照常提交，不能因为名单为空而省略。
- 证书不受信任、已过期、CN 不是 `{pk}.{dn}` 的形式、CN 中的产品不属于该租户 CA，或密钥、大小不符合要求时，TLS 握手失败，不返回 CONNACK。设备按 11.8 节「至少等待 5 分钟」一档退避。

#### 2.7.2 JITP（即时注册）

> P4 设计，未实施。启用前的应答见 3.2 节。

租户可以把自己的 CA 注册到平台（需证明持有 CA 私钥），并在产品上开启 JITP。使用该 CA 签发证书的设备首次连接时，平台自动创建设备并绑定证书，无需预先导入。

- CA 与产品的绑定关系由租户配置：CN 中的 `pk` 必须属于该 CA 允许的产品，否则 TLS 握手失败。
- 平台上已有同名设备，且该证书没有绑定过时，平台把证书绑定到这台设备。使用自有 CA 的设备换发证书后直接用新证书连接即可。证书已绑定到其他设备、已吊销，或同名设备已禁用时返回 0x87（3.1.1 为 0x05）。
- 产品没有开启 JITP 时，没有绑定过的证书按认证失败处理，返回 0x86（3.1.1 为 0x04）。
- 设备被删除后，它用过的证书不能再次自动注册，**必须**换发新证书。
- JITP 在连接过程中同步完成，单次处理超时 3 秒；失败时 CONNACK 0x87（3.1.1 为 0x05），设备按 11.8 节退避后重试。中途失败不需要人工处理，重试时平台从中断处继续。
- 限速：每个租户 CA 默认 50 次/秒，超限返回 0x9F（3.1.1 为 0x03）。已经绑定的证书不受此限制。
- 自动创建设备受产品与租户的设备数配额约束，超限返回 0x97（3.1.1 为 0x03）。
- 租户停用 CA 后不再绑定新证书，已绑定的证书照常使用。删除 CA、把产品移出该 CA 允许的范围，或租户导入的吊销列表包含该证书时，已绑定的证书失效，平台断开使用它的连接。产品重新加入允许范围后证书恢复可用，另外两种不可恢复。

**JITP 首次连接**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant P as 平台
  D->>P: TLS 握手（租户 CA 签发的设备证书）
  P->>P: 按 CN 中的 pk 选出允许该产品的租户 CA，校验证书
  D->>P: CONNECT clientId=username=CN
  P->>P: 确认证书没有绑定过，检查限速
  P->>P: 核对 CA 状态、产品与吊销列表
  opt 同名设备不存在
    P->>P: 创建设备（未激活）
  end
  P->>P: 把证书绑定到该设备
  P-->>D: CONNACK 0x00
  Note over D,P: 之后的连接直接按已绑定的证书认证
```

### 2.8 HTTP / CoAP 令牌

HTTP 与 CoAP 是无连接的请求模型，设备先用签名换取短期令牌，之后每个请求携带令牌。

- 换取令牌的签名与 2.4 节**完全相同**：`clientId = username = {pk}.{dn}`。
- 令牌对设备是不透明字符串（不超过 256 字节），设备**不得**解析其内容。
- 默认有效期 24 小时，产品可配置为 1 小时～7 天；平台在响应中给出 `expiresIn`（秒）。
- 设备应在过期前 10% 时间内主动续期；收到 401 时重新换取令牌后重试一次。
- 设备禁用、重置密钥或删除后，已签发的令牌立即失效；之后重新启用设备，原令牌也不会恢复有效。平台接入层的状态丢失后，已签发的令牌也可能失效（返回 401 / 4.01），设备按下文重新换取。

HTTP 换取令牌：

```http
POST /v1/auth HTTP/1.1
Host: iot-device.example.com
Content-Type: application/json

{"productKey":"a1B2c3D4e5F","deviceName":"dev-0001","clientId":"a1B2c3D4e5F.dev-0001","v":"1","et":1893456000,"m":"hmacsha256","s":"4f8128cec62cfcc67da5c1053b763d83776d3520bb30c08744b5c861a8747275"}
```

```json
{"code":200,"msg":"success","data":{"token":"<不透明令牌>","expiresIn":86400}}
```

- HTTP 请求在头部 `Authorization: Bearer <token>` 中携带令牌。
- CoAP 向 `POST /auth` 发送相同的 JSON（Content-Format 50），响应 2.05；后续请求在自定义选项 **65001**（`Iot-Token`，位于 RFC 7252 实验用途区间，关键选项）中携带令牌。

**HTTP / CoAP 令牌换取与使用**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant H as connector-http 或 coap
  participant DV as device 认证接口
  participant V as Valkey 会话注册表
  D->>H: POST /auth（签名）
  H->>DV: 查询认证上下文
  DV-->>H: 密钥与设备状态
  H->>H: 校验签名
  H->>V: 生成 epoch
  H->>V: 写入会话并比较吊销水位（同一段 Lua）
  alt 低于吊销水位
    V-->>H: 拒绝写入
    H->>DV: 绕过缓存回源，按最新上下文重新认证
    H-->>D: 设备已禁用、凭证已变或已删除时 401 或 403，不签发令牌
  else 写入成功
    V-->>H: 当前代号
    H->>H: 签发令牌（绑定签发 revision 与代号）
    H-->>D: code=200，token 与 expiresIn
  end
  D->>H: POST /topic/sys/{pk}/{dn}/thing/property/post（携带令牌）
  H->>H: 校验令牌与 ACL
  H-->>D: code=200（已持久化）
  alt 令牌过期或已吊销
    H-->>D: 401
    D->>H: 重新 POST /auth
  end
```

### 2.9 CoAP / LwM2M 的 PSK 派生

使用 DTLS-PSK 的设备不需要令牌：DTLS 会话本身完成认证。

- PSK Identity：`{pk}.{dn}`（UTF-8）。
- PSK：`HMAC-SHA256( key = UTF-8(deviceSecret), message = UTF-8("iot-psk-v1" + "\n" + pk + "." + dn) )` 的 32 字节**原始输出**（不是十六进制字符串）。向量 TV-5 给出的是该输出的十六进制表示。
- 设备也可以直接烧录平台导出的派生 PSK，而不保存 `deviceSecret`。
- 密码套件：PSK 模式使用 `TLS_PSK_WITH_AES_128_CCM_8`（LwM2M 规范的必选套件，受限设备普遍只支持它）；证书模式使用 `TLS_ECDHE_ECDSA_WITH_AES_128_CCM_8` 或 `TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256`。不提供 CBC 类套件。

### 2.10 认证失败与连接拒绝

| 场景 | MQTT 5 CONNACK | MQTT 3.1.1 CONNACK | HTTP / CoAP | 设备侧处理 |
|---|---|---|---|---|
| 协议版本不支持 | 0x84 | 0x01 | — | 不重试，升级固件 |
| ClientId / Username 格式不合法或二者不一致 | 0x85 | 0x02 | 400 / 4.00 | 不重试 |
| 签名错误、`et` 越界、令牌无效 | 0x86 | 0x04 | 401 / 4.01 | 校准时间后重试，连续失败转长退避 |
| 设备禁用、认证方式未启用、证书吊销、明文端口注册 | 0x87 | 0x05 | 403 / 4.03 | 长退避（≥ 5 分钟） |
| 客户端证书不受信任、已过期，或不符合 2.7.1 节的要求 | TLS 告警，没有 CONNACK | 同左 | — | 长退避（≥ 5 分钟），检查或更换证书 |
| JITP 失败或超时（P4 设计） | 0x87 | 0x05 | — | 长退避（≥ 5 分钟） |
| JITP 超出产品或租户的设备数配额（P4 设计） | 0x97 | 0x03 | — | 长退避 |
| 节点类型为「子设备」的设备直连（含 MQTT、HTTP / CoAP 令牌、DTLS-PSK、证书） | 0x87 | 0x05 | 403 / 4.03 | 不重试，改为经网关 `combine/login` 接入 |
| 设备或来源被拉黑 | 0x8A | 0x05 | 403 / 4.03 | 长退避 |
| 增强认证 | 0x8C | — | — | 不重试 |
| 遗嘱 Will Retain=1（11.3 节） | 0x9A | 不拒绝，按 retain=0 接受 | — | 不重试，把 Will Retain 改为 0 |
| 遗嘱 Topic 无发布权限（11.3 节） | 0x87 | 0x05 | — | 不重试，修正遗嘱 Topic |
| 准入限速（按 IP、租户、单设备） | 0x9F | 0x03 | 429 / 4.29 | 退避重试 |
| 租户连接数配额已满、租户停用 | 0x97 | 0x03 | 429 / 4.29 | 长退避 |
| 认证依赖或会话注册表不可用、设备所在的上行分区不可提交 | 0x88 | 0x03 | 503 / 5.03 | 退避重试 |
| 节点过载、节点摘流中 | 0x89 | 0x03 | 503 / 5.03 | 退避重试 |
| 同一设备的并发连接中较旧的连接（会话注册表中已有更大的 epoch，11.7 节） | 0x88 | 0x03 | — | 退避重试；频繁出现时检查是否有重复设备 |

动态注册的原因码见 2.6 节「注册结果」。认证失败的原因只记录在平台的连接日志（`conn_log`）中。设备不存在（含已删除）与签名错误返回相同的原因码；设备状态（禁用等）与节点类型只在签名校验通过后才检查和返回，避免枚举设备。

子设备签名与直连口令使用同一算法和同一待签名串（2.4 节、9.2 节），因此仅凭签名无法区分「网关代理」与「直连」。接入层**必须**在签名校验通过后检查产品节点类型：节点类型为「子设备」的设备只能经网关 `combine/login` 上线，直连一律按上表拒绝，从认证层面保证 9.1 节「子设备本身不建立连接」。

## 3. Topic 体系与 ACL

### 3.1 命名规则

- **前缀**：系统 Topic 只使用 `/sys/`、`/ota/`、`/ext/`、`/broadcast/` 四个前缀，自定义 Topic 使用 `/{pk}/{dn}/user/`。所有 Topic 以 `/` 开头。
- **不使用 `$SYS`**：MQTT 规范 4.7.2 节建议服务端阻止客户端用 `$SYS` 主题互相通信。平台嵌入的 mochi-mqtt v2.7.9 在 `IsValidFilter(topic, forPublish=true)` 中用 `strings.EqualFold` 比较前缀，凡是以 `$SYS`（**大小写不敏感**，`$sys`、`$Sys` 同样命中）开头的发布一律视为非法，`processPublish` 直接丢弃且不回 PUBACK。因此平台 Topic 统一用 `/sys/…`，设备**禁止**向任何 `$` 开头的 Topic 发布。connector 在 mochi 处理之前改写这类 Topic，使其按 ACL 拒绝应答（3.4 节），QoS1 / QoS2 发布不会得不到确认。
- **长度与层级**：Topic 不超过 256 字节、不超过 12 级；不得包含空层级（`//`）、空字符和 MQTT 通配符（发布时）。系统 Topic 在 `pk`、`dn` 取最大长度时也不超过该上限；自定义 Topic 类与广播的 `{path}` 长度另有约束（3.3 节、10.1 节），保证实例化后同样不超过该上限。
- **占位符**：`{pk}`、`{dn}` 按 2.1 节字符集；`{eid}`、`{sid}` 为物模型标识符，模块内为 `{module}:{identifier}`（`:` 在 MQTT Topic 中合法）。
- **应答 Topic**：请求 Topic 加 `_reply` 后缀；例外为 NTP 与动态注册（`request` / `response`）、影子（`shadow/update` / `shadow/get`）。

### 3.2 系统 Topic 总表

表中 `S` 表示 `/sys/{pk}/{dn}`。「上行」指设备发布、平台订阅；「下行」指平台发布、设备订阅。`method` 列给出报文中 `method` 字段的取值（4.1 节）。

| 功能 | Topic | 方向 | method | 应答 Topic | 章节 |
|---|---|---|---|---|---|
| 属性上报 | `S/thing/property/post` | 上行 | `thing.property.post` | `S/thing/property/post_reply` | 5.1 |
| 属性设置 | `S/thing/property/set` | 下行 | `thing.property.set` | `S/thing/property/set_reply`（上行） | 5.2 |
| 属性获取 | `S/thing/property/get` | 下行 | `thing.property.get` | `S/thing/property/get_reply`（上行） | 5.3 |
| 事件上报 | `S/thing/event/{eid}/post` | 上行 | `thing.event.{eid}.post` | `S/thing/event/{eid}/post_reply` | 5.4 |
| 服务调用 | `S/thing/service/{sid}` | 下行 | `thing.service.{sid}` | `S/thing/service/{sid}_reply`（上行） | 5.5 |
| 批量上报 | `S/thing/batch/post` | 上行 | `thing.batch.post` | `S/thing/batch/post_reply` | 5.6 |
| 历史补传 | `S/thing/history/post` | 上行 | `thing.history.post` | `S/thing/history/post_reply` | 5.7 |
| 网关打包上报 | `S/thing/pack/post` | 上行 | `thing.pack.post` | `S/thing/pack/post_reply` | 9.6 |
| 影子（设备侧） | `S/shadow/update` | 上行 | `report` / `get` / `delete` | `S/shadow/get`（`method=reply`） | 第 6 章 |
| 影子（平台侧） | `S/shadow/get` | 下行 | `reply` / `control` / `delta` | — | 第 6 章 |
| 远程配置获取 | `S/thing/config/get` | 上行 | `thing.config.get` | `S/thing/config/get_reply` | 7.1 |
| 远程配置推送 | `S/thing/config/push` | 下行 | `thing.config.push` | — | 7.1 |
| NTP | `/ext/ntp/{pk}/{dn}/request` | 上行 | —（专用报文） | `/ext/ntp/{pk}/{dn}/response` | 7.2 |
| 标签上报 / 删除 | `S/thing/deviceinfo/update`、`S/thing/deviceinfo/delete` | 上行 | `thing.deviceinfo.update` / `thing.deviceinfo.delete` | 加 `_reply` | 7.3 |
| 日志上报 | `S/thing/log/post` | 上行 | `thing.log.post` | `S/thing/log/post_reply` | 7.4 |
| 文件上传 | `S/thing/file/upload/request` | 上行 | `thing.file.upload.request` | `S/thing/file/upload/request_reply` | 7.5 |
| 文件分片下载 | `S/thing/file/download` | 上行 | `thing.file.download` | `S/thing/file/download_reply`（二进制） | 8.5 |
| 证书轮换 | `S/thing/cert/renew` | 上行 | `thing.cert.renew` | `S/thing/cert/renew_reply` | 7.6 |
| 生命周期通知 | `S/thing/disable`、`S/thing/enable`、`S/thing/credential_reset`、`S/thing/delete` | 下行 | `thing.disable` / `thing.enable` / `thing.credential_reset` / `thing.delete` | — | 9.8 |
| OTA 版本上报 | `/ota/device/inform/{pk}/{dn}` | 上行 | `ota.device.inform` | — | 8.1 |
| OTA 升级通知 | `/ota/device/upgrade/{pk}/{dn}` | 下行 | `ota.device.upgrade` | — | 8.2 |
| OTA 进度上报 | `/ota/device/progress/{pk}/{dn}` | 上行 | `ota.device.progress` | — | 8.3 |
| OTA 升级查询 | `S/thing/ota/firmware/get` | 上行 | `thing.ota.firmware.get` | `S/thing/ota/firmware/get_reply` | 8.4 |
| Job 通知 | `S/thing/job/notify` | 下行 | `thing.job.notify` | — | 8.6 |
| Job 状态上报 | `S/thing/job/update` | 上行 | `thing.job.update` | `S/thing/job/update_reply` | 8.6 |
| 拓扑管理 | `S/thing/topo/add`、`S/thing/topo/delete`、`S/thing/topo/get` | 上行 | `thing.topo.add` / `thing.topo.delete` / `thing.topo.get` | 加 `_reply` | 9.2 |
| 拓扑变更通知 | `S/thing/topo/change` | 下行 | `thing.topo.change` | — | 9.2 |
| 子设备动态注册 | `S/thing/sub/register` | 上行 | `thing.sub.register` | `S/thing/sub/register_reply` | 9.3 |
| 子设备上下线 | `/ext/session/{pk}/{dn}/combine/login`、`…/combine/logout`、`…/combine/batch_login`、`…/combine/batch_logout` | 上行 | `combine.login` / `combine.logout` / `combine.batch_login` / `combine.batch_logout` | 加 `_reply` | 9.4 |
| 透传上行 | `S/thing/model/up_raw` | 上行 | —（二进制） | `S/thing/model/up_raw_reply`（二进制） | 10.3 |
| 透传下行 | `S/thing/model/down_raw` | 下行 | —（二进制） | `S/thing/model/down_raw_reply`（上行，二进制） | 10.3 |
| 动态注册 | `/ext/register/{pk}/{dn}/request` | 上行 | `register.request` | `/ext/register/{pk}/{dn}/response` | 2.6.2 |
| 广播 | `/broadcast/{pk}/{path}` | 下行 | 不限（由业务定义） | — | 10.1 |
| 自定义 Topic | `/{pk}/{dn}/user/{path}` | 按 Topic 类 | 不限 | — | 10.2 |

`method` 的推导规则：`/sys/{pk}/{dn}/` 之后的路径把 `/` 换成 `.`；`/ota/device/{action}/{pk}/{dn}` 为 `ota.device.{action}`；`/ext/session/{pk}/{dn}/combine/{action}` 为 `combine.{action}`。影子 Topic 的 `method` 取报文内的动作名，不按路径推导。平台以 Topic 为准判定报文语义：报文携带的 `method` 与 Topic 推导结果不一致时返回 400。

**能力未启用时的应答**：影子、远程配置、NTP、标签、设备日志、文件、证书轮换、OTA、Job、网关与子设备、历史补传、动态注册与 JITP 属于 P4 设计。现在的平台没有实现它们；P4 部署后，除 NTP 外的能力由开关分批启用（[P4 跨服务契约](../design/p4-contracts.md)第 10 节）。未实现或未启用时，报文照常经 ACL 与提交（设备收到 PUBACK），平台按下表应答：

| 报文 | 未启用时的应答 |
|---|---|
| 能推导应答 Topic 的请求：`history/post`、`pack/post`、`shadow/update`（应答到 `S/shadow/get`，`method=reply`）、`config/get`、`deviceinfo/update`、`deviceinfo/delete`、`file/upload/request`、`cert/renew`、`topo/add`、`topo/delete`、`topo/get`、`sub/register`、`job/update`、`ota/firmware/get` | 对应应答 Topic 回 501（JSON） |
| `file/download` | 应答 Topic 回 501。P4 部署前为 JSON，部署后为 8.5 节的二进制帧 |
| `S/thing/log/post` | 产品未开启「设备日志」回 412，开启回 501 |
| `/ext/session/{pk}/{dn}/combine/*` | 对应 `_reply` 回 501 |
| `/ota/device/inform`、`/ota/device/progress` | 不应答（计数后丢弃） |
| NTP 请求 | P4 部署前不应答（计数后丢弃）。部署后按 7.2 节应答，没有开关 |
| 动态注册（2.6 节）、JITP（2.7.2 节） | MQTT 注册连接返回 CONNACK 0x87（3.1.1 为 0x05）；HTTPS 注册返回 HTTP 400，响应体没有设备错误码；租户 CA 签发的证书 TLS 握手失败 |

设备收到 501 后**应**停止使用该能力，直到下次上线再试。

### 3.3 自定义 Topic 类

产品可以定义 Topic 类，平台按设备实例化：

- 形式：`/{pk}/${deviceName}/user/{path}`，`{path}` 为 1～5 级，每级 `^[A-Za-z0-9_-]{1,64}$`。仅「订阅」权限的 Topic 类可以在 `{path}` 中使用 `+` 或末级 `#`。
- 长度：`{path}` 总长（含层级间的 `/`）**不超过 150 字节**。平台在创建 Topic 类时校验，并按 `dn` 取最大长度 64 字节计算实例化后的总长，保证 `1 + len(pk) + 1 + 64 + len("/user/") + len(path) ≤ 256`（`pk` 最长 32 字节时为 254 字节），任何合法设备实例化后都不超过 3.1 节的 Topic 长度上限。
- 权限：`pub`（设备发布）、`sub`（设备订阅）、`all`（两者）。
- 可选绑定**解析脚本**（10.2 节），在 script-runner 中把报文转换为 JSON。
- 自定义 Topic 的报文格式由产品自行约定，平台不校验 `id` 等字段，也不做物模型校验；平台不对自定义 Topic 发送应答。
- 每个产品最多 50 个 Topic 类。

### 3.4 ACL 规则

connector 在 SUBSCRIBE 与 PUBLISH 时逐条做 ACL 检查，规则只依据认证得到的身份（`pk`、`dn`、节点类型、已登录的子设备集合），不信任报文内容。

**直连设备（含网关自身）**

| 操作 | 允许的 Topic |
|---|---|
| 发布 | 3.2 节中方向为「上行」的 `/sys/{pk}/{dn}/…`、`/ota/device/inform/{pk}/{dn}`、`/ota/device/progress/{pk}/{dn}`、`/ext/ntp/{pk}/{dn}/request`；网关额外允许 `/ext/session/{pk}/{dn}/combine/…`；有 `pub` 权限的自定义 Topic |
| 订阅 | `/sys/{pk}/{dn}/` 下的全部下行与应答 Topic（可用 `/sys/{pk}/{dn}/+/…` 或 `/sys/{pk}/{dn}/#` 通配）、`/ota/device/upgrade/{pk}/{dn}`、`/ext/ntp/{pk}/{dn}/response`、网关的 4 个 `combine` 应答 Topic（如 `/ext/session/{pk}/{dn}/combine/login_reply`，也可以订阅 `/ext/session/{pk}/{dn}/#`）、`/broadcast/{pk}/…`、有 `sub` 权限的自定义 Topic |

**网关代理子设备**

本小节属于 P4 设计，启用前子设备的 Topic 一律按 ACL 拒绝。网关连接除了自身的 Topic，还可以代子设备收发下表列出的 Topic（`{subPk}`、`{subDn}` 为子设备身份）。表外的子设备 Topic 一律按 ACL 拒绝。

| 操作 | 允许的 Topic | 允许条件 |
|---|---|---|
| 发布 | 3.2 节中方向为「上行」的 `/sys/{subPk}/{subDn}/…`，但**不含**只属于网关的 `thing/topo/add`、`thing/topo/delete`、`thing/topo/get`、`thing/sub/register`、`thing/pack/post`，也不含 `thing/cert/renew`（子设备不使用证书认证） | 子设备已通过**本连接** `combine/login` 上线 |
| 发布 | `/ota/device/inform/{subPk}/{subDn}`、`/ota/device/progress/{subPk}/{subDn}` | 同上 |
| 发布 | 子设备产品中有 `pub` 权限的自定义 Topic `/{subPk}/{subDn}/user/…` | 同上 |
| 订阅 | `/sys/{subPk}/{subDn}/` 下的全部下行与应答 Topic（可用 `/sys/{subPk}/{subDn}/#` 通配） | 子设备与本网关存在拓扑关系（未登录也可以预先订阅） |
| 订阅 | `/ota/device/upgrade/{subPk}/{subDn}` | 同上 |
| 订阅 | 子设备产品中有 `sub` 权限的自定义 Topic | 同上 |
| 订阅 | `/broadcast/{subPk}/…` | 本网关至少与一个属于 `subPk` 的子设备存在拓扑关系；广播按订阅投递一份，不按子设备数量复制；该产品的拓扑关系全部解除后，最迟 5 分钟停止投递 |

子设备**不能**使用的 Topic（网关发布或订阅时按 ACL 拒绝）：

- `/ext/ntp/{subPk}/{subDn}/…`：子设备不单独校时，由网关用自身的 NTP（7.2 节）校时后同步给子设备。
- `/ext/register/{subPk}/{subDn}/…`：子设备动态注册走网关的 `thing/sub/register`（9.3 节）。
- `/ext/session/{subPk}/{subDn}/…`：子设备不能再挂载子设备。

拓扑关系删除或子设备被禁用后，网关连接上已建立的该子设备订阅不会被主动移除，但下行投递前会再次检查子设备是否已由本连接登录（9.5 节），因此不会再收到该子设备的报文；生命周期通知（9.8 节）除外。

**通配与拒绝行为**

- 通配订阅只要展开后有任何可能超出上表范围即拒绝，例如 `#`、`/sys/#`、`/sys/{pk}/+/…`、`/broadcast/#`。
- 不支持共享订阅（`$share/…`），MQTT 5 返回 SUBACK 0x9E。
- 订阅被拒绝：MQTT 5 SUBACK 原因码 0x87，MQTT 3.1.1 SUBACK 0x80。
- 网关订阅未登录子设备的 Topic 时，平台需要核实拓扑关系（P4 设计）。暂时无法核实时 MQTT 5 回 0x83，网关退避后重新订阅。一个 SUBSCRIBE 报文中未登录的子设备**不应**超过 50 个，超出的部分回 0x97。MQTT 3.1.1 一律回 0x80。
- 发布被拒绝（mochi `processPublish` 的实际行为）：QoS0 静默丢弃；QoS1/2 在 MQTT 5 下回 PUBACK / PUBREC 原因码 0x87，在 MQTT 3.1.1 下断开连接（无法表达否定确认）。
- 每次拒绝都记录连接日志并计入指标；同一连接 60 秒内被拒绝超过 100 次时平台断开连接（MQTT 5 原因码 0x87），视为异常设备。
- 例外（P4 设计）：网关代理发布的 Topic 在上表范围内，只是该子设备未在本连接登录（例如刚被禁用或解除拓扑关系）时，MQTT 5 仍回 0x87；MQTT 3.1.1 正常确认并丢弃报文，有应答 Topic 的在 `_reply` 回 6203，不断开连接。这类拒绝占用网关的上行配额（11.6 节），不计入上一条的 100 次。网关重新执行 `combine/login` 成功后再重发。
- 不支持 retained 消息：设备发布的 retain 标志被忽略（按 retain=0 处理），平台从不下发 retained 消息。
- **上行不在 broker 内路由**：设备（含网关代理子设备）发布的任何报文，包括系统 Topic 与自定义 Topic，都只进入平台上行链路（`UplinkEnvelope`），**不会**在 broker 内投递给任何 MQTT 订阅者，包括发布者自己。因此订阅 `/sys/{pk}/{dn}/#` 的设备不会收到自己上行的回显，设备之间也无法经 broker 直接通信（10.2 节）。设备收到的全部报文都由平台经 `DownlinkMessage` 发布。实现上，connector 的 mochi `OnPublish` 钩子不让上行进入 `publishToSubscribers`：QoS1 异步提交后返回 `packets.ErrRejectPacket`，收到 PubAck 后由 connector 写 PUBACK；QoS2 同步提交成功后返回 `packets.CodeSuccessIgnore`，由 mochi 回 PUBREC（4.8 节）。

**推荐订阅清单**（直连设备）：

```text
/sys/{pk}/{dn}/#
/ota/device/upgrade/{pk}/{dn}
/ext/ntp/{pk}/{dn}/response
/broadcast/{pk}/#
```

网关另加 `/ext/session/{pk}/{dn}/#`，以及每个子设备的 `/sys/{subPk}/{subDn}/#` 与 `/ota/device/upgrade/{subPk}/{subDn}`。设备**必须**在每次 CONNACK 之后重新订阅（2.3 节），并**应**在 CONNACK 后 5 秒内完成订阅：平台不感知订阅完成的时刻，离线补发与影子补发都在上线后固定延迟 5 秒开始（6.3 节、11.5 节）。

## 4. 报文格式与通用语义

### 4.1 请求报文

设备向平台的请求、平台向设备的请求（属性设置、服务调用、通知）都使用同一结构：

```json
{
  "id": "17310456000001",
  "version": "1.0",
  "ts": 1731045600000,
  "method": "thing.property.post",
  "params": {"temperature": 23.5, "switch": 1},
  "sys": {"ack": 1}
}
```

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `id` | string | 是 | 报文 ID，`^[A-Za-z0-9_-]{1,64}$`，用于请求与应答配对，见 4.9 节。为兼容旧设备，平台也接受 0～2^53−1 的 JSON 整数，并在应答中以十进制字符串返回 |
| `version` | string | 否 | 报文格式版本，v1 为 `1.0`；缺省按 `1.0` 处理，见第 12 章 |
| `ts` | integer | 否 | 报文时间，Unix 毫秒；缺省时取接入层接收时间，见 4.6 节 |
| `method` | string | 否 | 方法名，见 3.2 节；平台以 Topic 为准，设备可省略 |
| `params` | object 或 array | 是 | 业务参数，结构由各消息类型定义 |
| `sys.ack` | integer | 否 | 只对设备上行请求有效：`1`（默认）表示需要平台应答，`0` 表示不需要任何应答（包括错误应答） |

### 4.2 应答报文

```json
{"id": "17310456000001", "code": 200, "msg": "success", "data": {}}
```

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `id` | string | 是 | 与请求的 `id` 相同；平台无法取得请求 `id` 时为空字符串 `""`（见下文） |
| `code` | integer | 是 | 结果码，200 为成功，其余见 4.4 节 |
| `msg` | string | 否 | 结果说明，英文短句，便于排障；设备不得依赖其文本 |
| `data` | object 或 array | 否 | 结果数据；无数据时为 `{}` |

平台无法取得请求 `id` 时（报文 JSON 解析失败或缺少 `id`；透传 `up_raw` 解码失败或因租户侧整批错误无法执行脚本，10.3 节；透传解码输出中需要应答的元素都不带 `id`），平台应答的 `id` 填空字符串 `""`，不省略该字段，`data` 为 `{}`。设备 SDK 收到 `id` 为空的应答时，不与任何待确认的请求配对，只把 `code` 当作最近一次相关上行的错误通知。

设备对平台下行请求的应答（`set_reply`、`get_reply`、`{sid}_reply`）使用相同结构。

### 4.3 平台下行请求的 `id`

- 平台下行请求的 `id` 默认取指令的 `mid`（UUIDv7 的 36 位标准字符串），设备**必须**把它当作不透明字符串原样回传，长度按 64 字节预留。
- 只能处理数字 `id` 的旧设备，可以在产品上开启「数字 ID 兼容」：平台改为下发 1～4294967295 的十进制字符串，由 command 维护 `id` 与 `mid` 的映射（有效期与指令超时一致）。
- 不需要应答的平台通知（影子 `control` 与 `delta`、`config/push`、升级通知、Job 通知、拓扑变更与生命周期通知，P4 设计）不受该选项影响，`id` 始终为 UUIDv7 字符串。

### 4.4 统一错误码

`code` 是面向设备的数字码表，与平台 API 的 reason（[错误码规范](../standards/error-codes.md)）是两套体系。

| 区间 | 含义 | 设备侧处理原则 |
|---|---|---|
| 200 | 成功 | — |
| 400～499 | 请求错误（设备侧问题） | 修正后重发，不应原样重试。429 例外：按 4.8 节退避后用同一 `id` 重发 |
| 500～599 | 平台错误 | 按 4.8 节退避后重试。501 例外：停止使用该能力，直到下次上线 |
| 6000～6999 | 平台领域错误 | 按具体码处理 |
| 10000～19999 | 设备自定义错误码 | 只出现在设备对下行请求的应答中，平台原样记录。10000～10099 由平台官方设备 SDK 保留（10000 为未分类的失败，10001 为上次执行被中断、结果未知，10002 为应答超过报文上限），设备自定义码从 10100 起 |

**通用码**

| code | 含义 | 典型场景 |
|---|---|---|
| 200 | 成功 | — |
| 400 | 报文格式错误 | JSON 解析失败（含报文不是合法 UTF-8，1.4 节）、缺少必填字段、`method` 与 Topic 不一致、`version` 主版本不支持 |
| 401 | 未认证 | HTTP / CoAP 令牌缺失、过期或已吊销 |
| 403 | 无权限 | 资源不属于该设备、产品未开启对应功能、发布者不是网关却管理拓扑、不是以证书认证的连接申请证书轮换 |
| 404 | 资源不存在 | 设备、文件、配置、Job 不存在 |
| 409 | 冲突 | 资源已存在、并发修改冲突等通用冲突场景（影子版本冲突使用 6300），例如请求执行时已有更晚的拓扑、标签或证书变更 |
| 412 | 前置条件不满足 | 设备状态不允许当前操作、产品未开启日志上报、设备文件的总量已满 |
| 413 | 报文过大 | 超过 4.7 节的大小限制 |
| 429 | 请求过于频繁 | 单设备、网关、产品或租户限流（11.6 节） |
| 460 | 参数错误 | `params` 结构或取值不合法（物模型以外的参数校验），例如 `params` 不是对象、事件缺少 `value`、`batch/post` 的结构不对或数据点缺少 `value` 或 `time` |
| 500 | 平台内部错误 | — |
| 501 | 不支持 | 平台未实现或未启用该方法（3.2 节），或设备不支持该指令 |
| 503 | 服务不可用 | 平台过载、依赖不可用 |
| 504 | 超时 | 平台处理超时 |

**领域码**

| code | 含义 |
|---|---|
| 6100 | 产品物模型未发布 |
| 6101 | 属性标识符不存在 |
| 6102 | 属性值类型错误 |
| 6103 | 属性值超出范围（取值范围、枚举、长度、步长） |
| 6104 | 属性只读（属性设置时） |
| 6105 | 事件标识符不存在 |
| 6106 | 事件参数校验失败 |
| 6107 | 服务标识符不存在 |
| 6108 | 服务参数校验失败 |
| 6109 | 时间戳不合法（早于 2000-01-01 或无法解析） |
| 6200 | 子设备不存在 |
| 6201 | 子设备签名校验失败，含 `et` 越界与产品未启用一机一密 |
| 6202 | 子设备与网关不存在拓扑关系。历史补传与网关打包中也包括身份不存在 |
| 6203 | 子设备未登录 |
| 6204 | 子设备已禁用 |
| 6205 | 网关子设备数量超限 |
| 6206 | 子设备产品不允许挂载到该网关（产品不存在、节点类型不是子设备，或不属于同一租户） |
| 6300 | 影子版本冲突，或无法判断不带版本的写入的先后 |
| 6301 | 影子文档格式错误 |
| 6302 | 影子文档超过大小限制 |
| 6400 | 升级包不存在，或 `fileId` 无效、已过期、不属于该设备 |
| 6401 | 分片下载参数错误（偏移或长度越界） |
| 6402 | Job 执行状态冲突（已处于终态、已取消，或 `attempt` 不是当前尝试） |
| 6500 | 文件超过大小限制 |
| 6501 | 上传会话不存在、已放弃或已过期 |
| 6600 | 动态注册：设备不在白名单，或产品未开启动态注册；网关代注册时还包括产品不是同一租户的子设备产品 |
| 6601 | 动态注册：设备已激活，不能重复注册 |
| 6602 | 动态注册：请求过于频繁（HTTPS 方式，HTTP 状态码 429；MQTT 方式在 CONNECT 阶段返回 CONNACK 0x9F，见 2.6 节；网关代注册在应答中返回，见 9.3 节） |
| 6603 | 动态注册：签名错误、`et` 越界或 nonce 重复 |
| 6700 | 没有已发布的远程配置 |
| 6800 | 产品未配置解析脚本 |
| 6801 | 解析脚本执行失败 |
| 6802 | 解析脚本执行超时 |
| 6900 | 配额已用尽：租户日消息数（11.6 节），或动态注册时的设备数（2.6 节） |
| 6901 | 设备已禁用。子设备登录、历史补传与网关打包使用 6204 |
| 6902 | 证书请求不合法（CSR 签名错误、密钥不符合要求或 CN 不匹配） |

### 4.5 errorx reason 与设备错误码的映射

processor、connector 及应答设备请求的服务（device、ota、command 等）需要向设备返回错误时，按下表把 `pkg/errorx` 的 reason 转换为设备错误码：先查「专用映射」，查不到再按 gRPC 状态码兜底。新增领域 reason 时，如需设备区分处理，在专用映射中登记（走改动记录更新本文）。

**专用映射**

| reason | code |
|---|---|
| `INVALID_ARGUMENT` | 460；直连设备动态注册为 400 |
| `UNAUTHENTICATED` | 401 |
| `PERMISSION_DENIED`、`TENANT_MISMATCH` | 403 |
| `NOT_FOUND`、`DEVICE_NOT_FOUND` | 404 |
| `ALREADY_EXISTS`、`CONFLICT` | 409 |
| `PRECONDITION_FAILED` | 412 |
| `RATE_LIMITED` | 429；动态注册为 6602 |
| `QUOTA_EXCEEDED` | 6900；网关的子设备数超限为 6205 |
| `DEVICE_DISABLED` | 6901 |
| `PRODUCT_TSL_NOT_PUBLISHED` | 6100 |
| `PRODUCT_DYNAMIC_REGISTRATION_DISABLED`、`DEVICE_REGISTRATION_NOT_ALLOWED`（P4 设计） | 6600 |
| `DEVICE_ALREADY_ACTIVATED`（P4 设计） | 6601 |
| `DEVICE_REGISTRATION_SIGNATURE_INVALID`（P4 设计） | 6603 |
| `DEVICE_SHADOW_VERSION_CONFLICT`（P4 设计） | 6300 |
| `DEVICE_SHADOW_INVALID`（P4 设计） | 6301 |
| `DEVICE_SHADOW_TOO_LARGE`（P4 设计） | 6302 |
| `DEVICE_FILE_RANGE_INVALID`（P4 设计） | 6401 |
| `DEVICE_FILE_TOO_LARGE`（P4 设计） | 6500 |
| `DEVICE_FILE_UPLOAD_NOT_FOUND`（P4 设计） | 6501 |
| `DEVICE_FILE_QUOTA_EXCEEDED`（租户或单设备的文件总量已满，P4 设计） | 412 |
| `DEVICE_PRODUCT_CONFIG_NOT_FOUND`（P4 设计） | 6700 |
| `PKI_CSR_INVALID`（P4 设计） | 6902 |
| `SCRIPT_NOT_FOUND`（脚本版本不存在或未发布） | 6800 |
| `SCRIPT_COMPILE_FAILED`、`SCRIPT_CIRCUIT_OPEN`、`SCRIPT_TENANT_BUSY` | 6801 |
| `UNIMPLEMENTED` | 501 |
| `INTERNAL` | 500 |
| `UNAVAILABLE` | 503 |
| `TIMEOUT` | 504 |

**按 gRPC 状态码兜底**

| gRPC 状态码 | code |
|---|---|
| `INVALID_ARGUMENT`、`OUT_OF_RANGE` | 460 |
| `UNAUTHENTICATED` | 401 |
| `PERMISSION_DENIED` | 403 |
| `NOT_FOUND` | 404 |
| `ALREADY_EXISTS`、`ABORTED` | 409 |
| `FAILED_PRECONDITION` | 412 |
| `RESOURCE_EXHAUSTED` | 429 |
| `UNIMPLEMENTED` | 501 |
| `UNAVAILABLE` | 503 |
| `DEADLINE_EXCEEDED`、`CANCELED` | 504 |
| 其他 | 500 |

`SCRIPT_*` 为 script-runner 的整批错误（[P2 数据面共享契约](../design/data-plane.md) §8.3）；逐条执行结果不经过 errorx：超时为 6802，其他失败为 6801，由 `pkg/scriptclient` 映射。`SCRIPT_CIRCUIT_OPEN`（该租户脚本熔断打开）按 6801 逐条应答，平台不重投；`SCRIPT_TENANT_BUSY`（租户并发配额已满，脚本没有执行）由平台延后处理，超出平台的转存上限时才应答 6801；script-runner 自身不可用属平台故障，平台退避重投，不应答设备。子设备与拓扑（6200～6206，配额一项除外）、升级包（6400）与 Job（6402）的错误码由平台按判定结果直接给出，不经过上表（P4 设计）。物模型校验错误不经过 errorx：6101～6108 由 `protocol/tsl` 校验器直接产出；6100（物模型未发布）与 6109（时间戳不合法，需要接收时间，见 4.6 节）由 processor 判定（`docs/design/product.md` §5.6）。

### 4.6 时间戳与时区

- 协议中的时间一律为 **Unix 毫秒时间戳**（UTC 整数），包括 `ts`、属性的 `time`、`date` 类型属性的取值、NTP 字段。禁止使用带时区的字符串；为兼容旧设备，平台接受十进制数字字符串形式的毫秒时间戳。
- 时区只用于平台侧的展示、聚合与定时任务（由请求或任务给出 IANA 时区），设备协议不感知时区。日消息配额按 UTC 自然日计算（11.6 节）。
- 平台使用接入层接收时间（`UplinkEnvelope.receive_time`）作为基准校验设备时间：

| 情况 | 处理 |
|---|---|
| 未携带 `ts` 或属性 `time` | 使用接收时间；`batch/post`、`history/post`、`pack/post` 的数据点必须带 `time`，缺少时整条返回 460（5.6、5.7、9.6 节） |
| 超前接收时间超过 5 分钟 | 改用接收时间，事件标记 `event_time_corrected=true` |
| 早于 2000-01-01 或无法解析 | 按数据点判定，错误码 6109：严格模式下整条报文返回 6109 且不写入；宽松模式下丢弃该数据点并列入 `data.dropped`（`property/post` 列标识符，`batch/post` 列 `{identifier}@{time}`，`history/post` 与 `pack/post` 的写法见 5.7、9.6 节），其余数据点照常写入，`code=200`。报文顶层 `ts` 无法解析时整条返回 6109；报文顶层 `ts` 早于 2000-01-01 时，自带合法 `time` 的数据点照常处理，事件时间改用接收时间并标记 `event_time_corrected=true` |
| 实时 Topic（`property/post`、`event/{eid}/post`、`batch/post`、`pack/post`）落后接收时间超过产品配置的「迟到阈值」（默认 1 小时） | 照常写入，但标记 `backfill=true`，默认不触发实时规则 |
| `history/post` | 一律标记 `backfill=true` |
| 早于租户存储保留期 | 丢弃该数据点并计入指标，不影响同一报文中的其他数据点。应答不受影响，也不列入 `data.dropped`。P4 起判断时留出 2 天余量：保留期为 90 天时，早于接收时间 88 天的数据点即丢弃 |

设备日志（`log/post`，P4 设计）不适用上表的丢弃规则，过旧的记录改用接收时间，见 7.4 节。

### 4.7 大小与数量限制

| 项目 | 上限（默认） |
|---|---|
| MQTT 报文（含 Topic 与属性） | 256 KB（MQTT 5 在 CONNACK 中通告 Maximum Packet Size=262144；超限时 MQTT 5 以 0x95 断开，3.1.1 直接断开） |
| HTTP 请求体 | 256 KB（超限 413） |
| CoAP 请求体 | 64 KB，超过 1024 字节必须使用块传输（RFC 7959） |
| Topic | 256 字节，12 级 |
| `id` / `method` | 64 / 128 字节 |
| JSON 嵌套深度 | 16 层 |
| 单次属性上报的属性数 | 200 |
| 属性展开字段（`property/post`、`property/get_reply`、`batch/post`） | 校时、校验与合并后，单条属性事件（`batch/post` 按采样毫秒分组）最多 8,192 个（5.1、5.3、5.6 节） |
| `text` 属性值 | 物模型定义的长度，最大 10 KB（超长属性按总体设计 §5.3 存扩展表）。物模型定义期保证满足类型约束的取值放得下扩展表单值（16 KiB）、事件参数（16000 字节）与服务输入、输出参数（各 16000 字节）的上限（`docs/design/product.md` §5.3），超出这些上限的取值必然违反类型约束，按 6102 / 6103 / 6106 / 6108 返回 |
| `batch/post` 数据点 | 每报文 500 个（属性取值与事件合计） |
| 透传报文的解码输出 | 每报文合计 500 个数据点：属性与批量上报按数据点计，属性获取应答计 2，其他消息与没有数据点的上报计 1 |
| 单连接订阅数 | 100。网关为 3200（P4 设计，启用前同为 100），可容纳 1500 个子设备各 2 条及网关自身的订阅 |
| MQTT 5 用户属性 | 16 对，合计 4 KB |

以下限制随各能力启用，属于 P4 设计：

| 项目 | 上限（默认） |
|---|---|
| 动态注册的 HTTPS 请求体 | 4096 字节 |
| `history/post` | 每报文 500 个数据点（属性取值与事件合计），最多 50 个身份，发布者自身计 1 个 |
| `pack/post` | 每报文最多 50 个子设备，500 个数据点（含网关自身，属性取值与事件合计） |
| `topo/add`、`topo/delete`、`sub/register` | 每报文 50 个子设备 |
| `combine/batch_login`、`batch_logout` | 每报文 50 个子设备。`combine/*` 的报文不超过 64 KB |
| 影子文档 | 16 KB（规范化后的 `desired` 与 `reported` 合计，不计 `metadata`），嵌套 6 层，`desired` 与 `reported` 各 128 个键，键名 64 字节。单次 `params` 64 KB |
| 远程配置 | 单个文件 1 MB |
| 上报标签 | 每设备 100 个，键 64 字节，值 256 字节，键值合计 4 KB。用户在平台设置的标签另行计算，上限相同 |
| 日志上报 | 每报文 40 条，`content` 每条 4096 字节，`module`、`code`、`traceId` 各 64 字节（均按 UTF-8 字节计） |
| 文件上传 | 单个文件 100 MB，每设备同时 5 个未完成的上传会话。单设备的文件总数默认 1000 个、总量 1 GB，租户总量受套餐约束 |
| 证书轮换的 `csr` | 16,384 字节 |
| OTA 模块 | 每设备 20 个，`module`、`version` 各 64 字节 |
| 升级包 | 1 GB（HTTPS）、16 MB（MQTT 分片） |
| 文件分片 | 256 B～128 KB，默认 64 KB |
| 升级通知的 `extData` | 4 KB |
| `job/notify` 的 `jobDocument`、`job/update` 的 `statusDetails` | 32 KB、4 KB |

超限处理：能解析出 `id` 时返回 413（或对应领域码，见各消息的说明），否则丢弃并记录报文日志。本文的 KB、MB、GB 按 1024 进位，频率限制见 11.6 节。

### 4.8 QoS、提交点与重试

**上行**

- QoS0：至多一次，平台尽力处理，不确认。
- QoS1：平台在上行信封写入 JetStream 并收到 PubAck **之后**才回 PUBACK（ADR-0007、ADR-0008 的提交点）。收到原因码为 0x00 的 PUBACK 即表示平台已持久化该报文。
- QoS2：协议引擎支持，提交语义与 QoS1 相同（PUBREC 在持久化之后发送），端到端仍为至少一次；不推荐使用。
- 例外：`combine/*` 与动态注册的 `request` 由平台在连接上直接处理，PUBACK 只表示平台已经收到，结果以应答为准（9.4、2.6.2 节，P4 设计）。
- 推荐：属性、事件、应答使用 QoS1；高频且允许丢失的遥测可以用 QoS0。影子、配置、标签、日志、文件、证书、OTA、Job 与拓扑的上行使用 QoS1，NTP 使用 QoS0。

**上行未能提交时的行为**

平台不跨连接保持会话（2.3 节：3.1.1 的 `cleanSession=0` 按 1 处理，5.0 的 Session Expiry Interval 改写为 0，CONNACK Session Present 恒为 0）。按 MQTT 规范，客户端只在重连且会话被保留时才在协议层重发未确认的 PUBLISH（MQTT 5 [MQTT-4.4.0-1]；3.1.1 只在 `cleanSession=0` 重连时要求重发）；Session Present 为 0 时客户端必须丢弃会话状态，**在途消息不会由协议层重传**。因此平台在无法提交时**不得**「不回 PUBACK、等设备重发」——那会让在途消息永远得不到确认，占满客户端的在途窗口（3.1.1 的 in-flight 上限、MQTT 5 的 Receive Maximum），使设备的 QoS1 发布停住，而 PINGREQ 仍让连接保持存活。平台改为显式否定确认或断开连接，由设备在**应用层**重发：

| 场景 | MQTT 5，QoS1 | MQTT 5，QoS2 | MQTT 3.1.1，QoS1 / QoS2 | QoS0 | HTTP / CoAP |
|---|---|---|---|---|---|
| JetStream 写入失败（流满、超时、不可用） | PUBACK 0x83 | PUBREC 0x83 | 断开连接（`reason=uplink_unavailable`） | 丢弃，计入指标 | 503 / 5.03 |
| 上行限流（11.6 节） | PUBACK 0x97 | PUBREC 0x97 | 断开连接（`reason=rate_limited`） | 丢弃，计入指标 | 429 / 4.29 |
| ACL 拒绝（3.4 节，子设备未登录的例外见该节） | PUBACK 0x87 | PUBREC 0x87 | 断开连接（`reason=protocol_error`） | 丢弃 | 403 / 4.03 |

- MQTT 5 的 PUBACK / PUBREC 只使用规范允许的原因码（0x00、0x10、0x80、0x83、0x87、0x90、0x91、0x97、0x99）；0x96（Message rate too high）只用于 DISCONNECT（11.6 节、11.7 节）。原因码 ≥ 0x80 的 PUBREC 直接结束该 QoS2 流程，设备不再发送 PUBREL。
- connector 实现要点（mochi v2.7.9，实测见 ADR-0020）：QoS1 采用批量异步提交——`OnPublish` 钩子异步写入 JetStream 后返回 `packets.ErrRejectPacket`（mochi 不回确认），收到 PubAck 后由 connector 按接收顺序写出 PUBACK；提交失败时 MQTT 5 写出原因码为 0x83 的 PUBACK。QoS2 在钩子中同步写入 JetStream，成功时返回 `packets.CodeSuccessIgnore` 由 mochi 回 PUBREC；失败时 mochi 在错误码路径上只会回 PUBACK，因此由钩子自行写出带原因码的 PUBREC 后返回 `packets.ErrRejectPacket`（同步路径的 QoS1 失败可直接返回 Code 为 0x83 的 `packets.Code`，**不得**返回 `packets.ErrRejectPacket` 而不写确认，否则报文被静默丢弃）。MQTT 3.1.1 下 connector 关闭连接后返回 `packets.ErrRejectPacket`。
- 断开连接的目的是让 3.1.1 设备感知失败（3.1.1 无法表达否定确认）：设备重连（11.8 节退避）后在应用层重发未确认的报文。3.1.1 设备因此类原因被断开时同样计入 11.6 节的连接频率限制，避免形成重连风暴。
- **单连接吞吐**：mochi 在每个客户端的读循环中串行执行 `processPublish`（含 `OnPublish` 钩子）。若在钩子内同步等待 PubAck，同一连接上的 QoS1 / QoS2 上行一条接一条地等待，单连接吞吐上限约为 `1 / PubAck 往返时延`：单副本、本机实测约 2000 条/秒，三副本流的 PubAck 往返为 2～5 ms 时约 200～500 条/秒（推算）。QoS1 因此采用批量异步提交（上一条）：单连接最多 256 条在途（不超过服务端 Receive Maximum 1024），实测单连接约 2.5 万条/秒，PUBACK 仍在持久化之后、按接收顺序发出。QoS2 仍受同步提交的上限约束。QoS0 不需要提交点，connector **可以**异步发布（不等待 PubAck，失败只计入指标）。
- 网关**应**用 `thing/pack/post`（9.6 节，每报文最多 50 个子设备、500 个数据点）或 `thing/batch/post`（5.6 节）合并上报，以降低报文条数，而不是每个子设备每个数据点发一条；网关上报**不应**使用 QoS2。三副本流下的实际吞吐在 P2 压测中专项验证（网关场景），结果写入附录 A，必要时调整默认值。

**下行**

- 指令类（属性设置 / 获取、服务调用、通知、透传、自定义下行）默认 QoS1，设备回 PUBACK 即视为「已送达」；广播除外（10.1 节）。平台下行只使用 QoS0 / QoS1，不发送 QoS2 下行。
- 系统应答（`*_reply`、NTP 响应、影子 `reply`）使用 QoS0；应答丢失时由设备按下述规则重发请求。动态注册的 `response` 例外，使用 QoS1（2.6.2 节）。
- 系统应答只发到请求所在的连接，连接已断开时不补发。
- 平台处理积压时（P4 设计）：影子、配置、标签、上传、证书、拓扑、升级查询与 Job 上报在平台收到 30 秒之后才得到处理的，照常生效，不再应答；子设备注册超过 30 秒、NTP 与分片下载超过 10 秒的直接放弃，既不执行也不应答。设备按下述规则重发取得结果。
- 实际投递 QoS 为 min（发布 QoS，订阅 QoS），设备**应**以 QoS1 订阅。设备以 QoS0 订阅时平台不跟踪「已送达」：无需应答的下行在写出时即视为成功，需要应答的下行仍按应答或超时结束。
- 下行消息带过期时间（`DownlinkMessage.expire_time`），过期不再投递；MQTT 5 下同时设置 Message Expiry Interval。

**应用层重发**（设备侧，设备 SDK 内置）

- **未确认的 QoS1 / QoS2 上行**：设备在本地保留已发布、尚未收到成功 PUBACK / PUBREC 的报文。连接断开后，设备在重连并完成订阅后，把这些报文作为**新的 PUBLISH**（新的报文标识符，DUP=0）重新发布，JSON 报文的 `id` 与内容保持不变。
- **收到否定确认**：PUBACK / PUBREC 原因码为 0x83 或 0x97 时，按 11.8 节退避后以新的 PUBLISH 重发（0x83 按全抖动退避；0x97 至少等待 30 秒。退避期间暂停该设备的全部 QoS1 / QoS2 上行，不只是被拒绝的那一条），`id` 与内容不变；原因码为 0x87、0x90、0x99 时不应原样重发（修正固件或配置）。网关代理子设备收到的 0x87 可能是子设备未登录，重新 `combine/login` 成功后可以重发（3.4 节）。
- **需要应答的请求**（`sys.ack=1`）：设备在 10 秒内未收到应答时**可以**重发，最多 3 次，间隔按 2、4、8 秒加随机抖动；重发**必须**使用相同的 `id` 与完全相同的报文内容。`sub/register`、`combine/*` 与动态注册例外，见 4.9 节的表。
- 收到 5xx（501 除外）、429 或 6602 应答时按 11.8 节退避后重发；收到其他 4xx 与 6xxx 不应原样重试。收到 6900 时按 11.6 节处理。
- 平台对上述重发按 4.9 节去重，因此端到端为「至少一次 + 平台尽力去重」。
- **重连后的积压**：设备重发积压时**应**自行限速，使总速率低于 11.6 节的单设备限额。一次写出全部积压会触发限流：MQTT 5 设备可能因 60 秒内累计拒绝超过 100 条而被断开，MQTT 3.1.1 设备会在同一位置反复断开，积压无法排空。

**QoS1 上行的提交点与失败处理**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector
  participant N as NATS JetStream
  participant P as processor
  D->>C: PUBLISH QoS1 thing/property/post（id=42，报文标识符 7）
  C->>C: 生成 mid，组装 UplinkEnvelope
  C->>N: 发布 UPLINK（Nats-Msg-Id = mid）
  alt PubAck 成功
    N-->>C: PubAck
    C-->>D: PUBACK 0x00（报文标识符 7）
    N->>P: 拉取并处理
    P-->>D: post_reply（经 connector，QoS0）
  else 流满或超时，MQTT 5
    C-->>D: PUBACK 0x83（报文标识符 7），计入指标
    D->>D: 按 11.8 节退避
    D->>C: 新的 PUBLISH（报文标识符 8，相同 id=42 与内容）
  else 流满或超时，MQTT 3.1.1
    C--xD: 断开连接（reason=uplink_unavailable）
    D->>D: 退避后重连并重新订阅
    D->>C: 新的 PUBLISH（新报文标识符，相同 id=42 与内容）
  end
```

### 4.9 幂等：mid 与报文 id

- **mid**：接入层为每条收到的上行（以及 CONNECT、DISCONNECT 等连接事件）生成一个 UUIDv7 作为 `mid`，写入 `UplinkEnvelope.mid` 与 `Nats-Msg-Id`；之后的重投、重放沿用同一个 `mid`，派生消息（批量拆分等）按 [NATS 消息规范](../standards/messaging-nats.md) MQ-28 确定性派生。平台内部的去重与存储覆盖都以 `mid` 为键。
- **报文 id**：只用于配对。设备**必须**保证同一设备 24 小时内（包括重启前后）不复用 `id`，推荐「启动随机前缀 + 自增序号」或「毫秒时间戳 + 序号」。
- **设备重发**：设备重发的报文是一条新的上行，会得到新的 `mid`。平台对设备重发做尽力去重：processor 以（deviceId、method、`id`、报文 SHA-256 摘要）为键在 10 分钟窗口内去重，命中时不重复处理，只重新发送应答（code 与首次相同，不带 `data.dropped`）。这个窗口只适用于下表第一行的报文，其余报文由业务状态保证重复处理没有副作用。属性数据另由存储层保证不重复：同一设备同一时间戳的属性覆盖写入（总体设计 §5.5）。
- **下行重发**：平台重发同一指令时使用相同的 `id`。确定没有写出的指令会重新下发，设备此前没有收到过。写出结果未知时按操作区分：
  - **服务调用**（含透传产品）不再下发。平台等待设备的送达确认或应答，到指令有效期或首次可能写出后 10 分钟为止，先到者为准，因此一条服务调用至多写出一次。指令结束后到达的首次应答仍会记录。
  - **属性设置与属性获取**在 10 分钟内可能再次下发，重复执行的结果相同。
  - **设备去重**：设备**应**对 10 分钟内重复的下行 `id` 直接返回上次的应答结果而不重复执行。服务调用同样适用，以兼容结果未知时仍会重发的旧版平台。
  - **调用方再次调用**会产生新的 `id`，设备不能据此识别同一次业务操作。不可重复又需要安全重试的服务，**应**把业务操作号定义为输入参数，由设备与业务效果一起持久化。
- **平台通知重发**：升级通知、Job 通知与远程配置推送在设备重新上线后会再次发送，不受 10 分钟限制，按 8.2、8.6、7.1 节识别。

**设备以相同的 `id` 与内容重发的结果**

| 报文 | 结果 |
|---|---|
| 属性、事件、批量上报、历史补传、网关打包、设备日志，以及设备对下行请求的应答（透传报文按解码后的 `method` 与 `id` 判定） | 10 分钟内不重复处理，返回首次的 `code`。429、503、6202、6203、6204、6900 取决于平台、配额或拓扑的即时状态，不记入窗口，重发时重新判定 |
| 影子 `report`、`delete` | 与最近一次成功的写入相同时返回首次的结果，不再修改；其他情况重新判定（6.2 节） |
| 影子 `get`、`config/get`、`topo/get`、`ota/firmware/get`、`file/download` | 重新取得完整应答 |
| `deviceinfo/*`、`topo/add`、`topo/delete`、`job/update` | 要求的结果已经成立时返回 200，不产生第二次变化 |
| `file/upload/request` | `init` 返回同一上传会话，`complete`、`abort` 按会话状态应答（7.5 节） |
| `cert/renew` | 同一 CSR 可以取回同一张未吊销的证书（7.6 节） |
| `/ota/device/inform`、`/ota/device/progress` | 没有应答，重复上报不改变结果 |
| `sub/register` | 注册成功会再次生成密钥。重发**必须**使用新的 `id`，才能分清两次应答（9.3 节） |
| `combine/*` | 重复登录、登出按当前状态应答。重发使用新的 `id`（9.4 节） |
| 动态注册 | 会再次生成密钥。重发**必须**使用新的 `et` 与 `n`（2.6 节） |
| 自定义 Topic | 不去重 |

### 4.10 数据类型编码与容错

| 物模型类型 | JSON 编码 | 兼容输入 |
|---|---|---|
| `int`、`long`、`enum` | 整数 | 超出 ±(2^53−1) 的 `long` 用十进制字符串 |
| `float`、`double` | 数值 | 整数；禁止 `NaN`、`Infinity` |
| `bool` | `true` / `false` | `0` / `1`（产品开启「布尔按整数下发」时平台下行也用 `0` / `1`） |
| `text` | 字符串 | — |
| `date` | 整数（Unix 毫秒） | 十进制数字字符串 |
| `struct` | 对象 | 可缺少字段 |
| `array` | 数组 | — |

- **struct 与参数对象**：struct 取值、事件输出参数与服务输入 / 输出参数对象可以缺少任意字段或参数（物模型没有必填标记，缺少的字段不写入）；含物模型未定义的字段或参数时整个取值不合法（属性 6102、事件 6106、服务 6108），宽松模式下按数据点整体丢弃，`dropped` 不细化到字段（`docs/design/product.md` §5.3）。
- **宽进严出**：双方都**必须**忽略不认识的顶层字段与 `data` 中的未知字段；`params` 中的未知标识符按产品的物模型校验模式处理（严格模式返回 6101，宽松模式丢弃并记录在 `PropertyReport.dropped`）。
- 设备收到不认识的 `method` 或下行 Topic 时，对请求类返回 501，对通知类直接忽略。

## 5. 物模型消息

物模型消息的参数按产品**已发布**的物模型校验（总体设计 §5.3），校验器为 `protocol/tsl`。产品物模型未发布时，物模型类上行一律返回 6100。

### 5.1 属性上报

- 上行：`/sys/{pk}/{dn}/thing/property/post`
- 应答：`/sys/{pk}/{dn}/thing/property/post_reply`

```json
{
  "id": "a3f1-1001",
  "version": "1.0",
  "ts": 1731045600000,
  "params": {
    "temperature": 23.5,
    "switch": true,
    "location": {"value": {"lng": 121.47, "lat": 31.23}, "time": 1731045599000},
    "pump:speed": 1450
  },
  "sys": {"ack": 1}
}
```

- 属性值可以直接写值，也可以写成 `{"value": …, "time": …}` 为单个属性指定采样时间；未指定时使用 `ts`。判定规则：取值是 JSON 对象且含 `value` 键时按包装形式解析（只允许 `value` 与可选的 `time` 两个键，否则按 6102 处理）；其余按直接取值解析。物模型中 struct 的字段不得命名为 `value`、`time`（不区分大小写），因此 struct 属性的直接取值不会被误判为包装形式。
- 模块属性写作 `{module}:{identifier}`。
- 校验：严格模式下任何一个属性不合法（6101～6103，或属性 `time` 不合法 6109，4.6 节），整条报文返回对应错误码且不写入；宽松模式下丢弃不合法的属性，其余写入，应答 `code=200`，`data.dropped` 列出被丢弃的标识符。`data.dropped` 中的标识符超过 64 字节、`{time}`（5.6 节）超过 32 字节时截断，空字符串键写作 `(empty)`。
- 展开字段上限：逐属性校验与宽松丢弃后，按 5.6 节的计数规则统计保留属性的展开字段（每个根属性计 1，struct、array 内实际出现的每个标量再计 1）。超过 8,192 个字段时，严格与宽松模式均整条拒绝且不写入，需要应答时返回 413，不产生 `data.dropped`。

```json
{"id": "a3f1-1001", "code": 200, "msg": "success", "data": {"dropped": []}}
```

**属性上报**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector
  participant P as processor
  participant E as EVENTS 流
  D->>C: PUBLISH thing/property/post
  C->>P: UPLINK（经 JetStream，提交后回 PUBACK）
  P->>P: 时间戳校验、物模型校验、标准化
  P->>E: DeviceEvent（type=PROPERTY）
  opt sys.ack=1
    P->>C: DownlinkMessage（SYSTEM_REPLY）
    C-->>D: thing/property/post_reply
  end
  P->>P: ack UPLINK
```

### 5.2 属性设置

- 下行：`/sys/{pk}/{dn}/thing/property/set`
- 应答：`/sys/{pk}/{dn}/thing/property/set_reply`

```json
{"id": "0190f3f0-5b1c-7c3e-9a4d-2f6b8e1a0c11", "version": "1.0", "ts": 1731045600000, "method": "thing.property.set", "params": {"switch": false, "targetTemperature": 26}}
```

```json
{"id": "0190f3f0-5b1c-7c3e-9a4d-2f6b8e1a0c11", "code": 200, "msg": "success", "data": {}}
```

- 平台在下发前已按物模型校验参数（只读属性返回 6104 给调用方，不会下发）。
- 设备应答 `code=200` 只表示设备已接受设置；设备**应**在执行生效后通过 `property/post` 上报新值，平台以上报值为准更新最新值。
- 设备离线时，属性设置进入 command 的离线队列（带 TTL），设备上线后补发（11.5 节）。

**属性设置**

```mermaid
sequenceDiagram
  autonumber
  participant A as 调用方
  participant M as command
  participant C as connector
  participant D as 设备
  participant P as processor
  A->>M: SetProperty
  M->>M: 物模型校验，写指令记录
  M->>C: iot.down.{node}（PROPERTY_SET）
  C->>D: PUBLISH thing/property/set（QoS1）
  C-->>M: DeliveryAck WRITTEN
  D-->>C: PUBACK（已送达）
  D->>C: thing/property/set_reply
  C->>P: UPLINK
  P->>M: DeviceEvent（type=REPLY）
  M-->>A: 设置结果
  D->>C: thing/property/post（新值）
```

### 5.3 属性获取

- 下行：`/sys/{pk}/{dn}/thing/property/get`
- 应答：`/sys/{pk}/{dn}/thing/property/get_reply`

```json
{"id": "0190f3f0-6d2e-7a10-8b3c-4e5f6a7b8c9d", "version": "1.0", "ts": 1731045600000, "method": "thing.property.get", "params": ["temperature", "switch"]}
```

```json
{"id": "0190f3f0-6d2e-7a10-8b3c-4e5f6a7b8c9d", "code": 200, "msg": "success", "data": {"temperature": 23.6, "switch": true}}
```

- `params` 为空数组表示获取全部可读属性。
- 应答 `code` 为 200 且 `data` 是对象时，平台按物模型逐个校验 `data` 中的取值，校验通过的取值同时作为一次属性上报写入；不合法的取值逐个丢弃（记入 `PropertyReport.dropped`），其余取值照常写入，与产品的严格或宽松校验模式无关；没有取值通过校验时不写入。若校验通过的属性按 5.6 节规则展开超过 8,192 个字段，平台仍正常完成本次 `property/get` 指令应答（产出 `REPLY`），但丢弃本次派生的属性上报并记录异常追踪（`code=413`、`reason=too_large`）。该 Topic 不应答设备，校验错误与超限不回给设备。`data` 中的属性一律按直接取值解析，不接受 5.1 节的 `{"value": …, "time": …}` 包装形式；事件时间与各属性的采样时间都取应答的接收时间，不读取应答中的 `ts` 或 `time`（14.5 节）。
- 属性获取是同步语义：设备离线时直接失败，不进离线队列。时序与 5.5 节同步服务调用相同。

### 5.4 事件上报

- 上行：`/sys/{pk}/{dn}/thing/event/{eid}/post`
- 应答：`/sys/{pk}/{dn}/thing/event/{eid}/post_reply`

```json
{
  "id": "a3f1-1002",
  "version": "1.0",
  "ts": 1731045600000,
  "params": {"value": {"errorCode": 3, "detail": "overheat"}, "time": 1731045599500},
  "sys": {"ack": 1}
}
```

- `params.value` 为事件的输出参数，按物模型校验；`params.time` 可选，缺省取 `ts`。
- 事件级别（info / alert / error）取自物模型，设备不在报文中携带。
- 模块事件的 Topic 为 `…/thing/event/{module}:{eid}/post`。

**事件上报**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector
  participant P as processor
  participant E as EVENTS 流
  D->>C: PUBLISH thing/event/{eid}/post
  C->>P: UPLINK
  P->>P: 物模型校验，补充事件级别
  P->>E: DeviceEvent（type=EVENT）
  P-->>D: thing/event/{eid}/post_reply（经 connector）
```

### 5.5 服务调用

- 下行：`/sys/{pk}/{dn}/thing/service/{sid}`
- 应答：`/sys/{pk}/{dn}/thing/service/{sid}_reply`

```json
{"id": "0190f3f0-7e3f-7b21-9c4d-5f6a7b8c9d0e", "version": "1.0", "ts": 1731045600000, "method": "thing.service.reboot", "params": {"delaySeconds": 5}}
```

```json
{"id": "0190f3f0-7e3f-7b21-9c4d-5f6a7b8c9d0e", "code": 200, "msg": "success", "data": {"accepted": true}}
```

服务的调用方式由物模型定义：

| 调用方式 | 语义 | 超时 | 设备离线时 |
|---|---|---|---|
| 同步（RRPC） | 调用方等待设备应答，`data` 为服务输出参数 | 调用方指定，默认 5 秒，最大 30 秒 | 立即失败，不进离线队列 |
| 异步 | 平台确认下发即返回；设备完成后再发应答 | 指令有效期，默认 24 小时，最大 7 天 | 进入离线队列，上线后补发 |

- 同步调用的状态依次推进：已投递（接入节点 `DeliveryAck`）→ 已送达（设备 PUBACK）→ 已回复；超时先到则标记 TIMEOUT，之后到达的应答只记录、不再返回调用方。
- 平台内部：processor 把应答转为 `reply` 事件发布到 EVENTS；command 记录结果后再发布 core `iot.rpc.reply.{mid}`，交给等待应答的 command 副本，调用方拿到结果时结果已持久化（[P2 数据面共享契约](../design/data-plane.md) §5.6）。设备可见的行为不变。
- 设备**应**在同步服务中尽快应答；耗时操作应设计为异步服务，或先应答「已接受」再通过事件上报结果。
- 设备收到不支持的服务时返回 501；参数不合法返回 460；执行失败可返回 10000～19999 的自定义码。

**同步服务调用（RRPC）与超时**

```mermaid
sequenceDiagram
  autonumber
  participant A as 调用方
  participant M as command
  participant S as scheduler
  participant C as connector
  participant D as 设备
  participant P as processor
  A->>M: InvokeService（同步，超时 5s）
  M->>S: ScheduleTimers（rrpc，key = mid）
  M->>C: iot.down.{node}（SERVICE_INVOKE）
  C->>D: PUBLISH thing/service/{sid}
  C-->>M: DeliveryAck WRITTEN
  D-->>C: PUBACK（已送达）
  alt 设备在超时前应答
    D->>C: thing/service/{sid}_reply
    C->>P: UPLINK
    P->>M: reply 事件（EVENTS，command-reply）
    M->>M: 记录结果，发布 iot.rpc.reply.{mid}
    M->>S: CancelTimers（rrpc，key = mid）
    M-->>A: 服务输出
  else 超时先到
    M->>M: 条件更新：未终结的指令置 TIMEOUT（应答已先记录时返回已记录的结果）
    M-->>A: TIMEOUT
    S->>M: 定时器到期（TIMERS），只在等待方崩溃或未完成写入时兜底置 TIMEOUT
  end
```

**异步服务调用**

```mermaid
sequenceDiagram
  autonumber
  participant A as 调用方
  participant M as command
  participant C as connector
  participant D as 设备
  participant P as processor
  A->>M: InvokeService（异步）
  M->>C: iot.down.{node}（SERVICE_INVOKE）
  alt 设备在线
    C->>D: PUBLISH thing/service/{sid}
    C-->>M: DeliveryAck WRITTEN
    M-->>A: 已下发（指令 ID）
  else 设备离线
    C-->>M: DeliveryAck NO_SESSION
    M->>M: 写入离线队列
    M-->>A: 已排队（指令 ID）
  end
  D->>C: 稍后发送 thing/service/{sid}_reply
  C->>P: UPLINK
  P->>M: DeviceEvent（type=REPLY）
  M->>M: 更新指令结果并发布结果事件
```

### 5.6 批量上报

一条报文携带同一设备的多个属性、多个时间点和多个事件，减少报文数量。

- 上行：`/sys/{pk}/{dn}/thing/batch/post`
- 应答：`/sys/{pk}/{dn}/thing/batch/post_reply`

```json
{
  "id": "a3f1-1003",
  "version": "1.0",
  "ts": 1731045660000,
  "params": {
    "properties": {
      "temperature": [{"value": 23.5, "time": 1731045600000}, {"value": 23.7, "time": 1731045660000}],
      "humidity": [{"value": 41, "time": 1731045600000}]
    },
    "events": {
      "highTemperature": [{"value": {"temperature": 81.2}, "time": 1731045630000}]
    }
  }
}
```

- 每个数据点**必须**带 `value` 与 `time`。缺少任一项，或 `properties`、`events` 的结构不是上例的形式时，整条返回 460，与校验模式无关。
- processor 把报文拆分为多条标准化事件，派生 `mid` 按 MQ-28 确定性生成：`properties` 按数据点的 `time` 分组，每组产出一条属性事件（含该时间的全部标识符），按该时间在报文中首次出现的顺序排列；`events` 的每个数据点产出一条事件，排在属性事件之后，按标识符出现顺序与数组下标排列。上例产出 3 条：`1731045600000` 的属性组（`temperature`、`humidity`）、`1731045660000` 的属性组、`highTemperature` 事件。
- 时间判定按组：每条属性事件的事件时间取该组的 `time`（越界时改用接收时间），迟到标记与时间修正按该组时间逐组判定（4.6 节）；事件按自身 `time` 判定。
- 同一标识符的多个数据点在时间修正后 `time` 相同时，只保留数组中靠后的一个，struct 按字段合并，同一字段取靠后的值。被合并的数据点不列入 `data.dropped`。例如时钟快 5 分钟以上的设备上报同一属性的两个数据点，两点都改用接收时间，平台只写入后一个。
- 校验与宽松模式规则同 5.1 节；应答 `data.dropped` 中以 `{identifier}@{time}` 列出被丢弃的数据点。宽松模式下全部数据点都被丢弃时不产出事件，应答仍为 200 并带 `data.dropped`。
- 仅对 `batch/post`，逐点校验、宽松丢弃、时间修正和同名合并后，按修正后的 Unix 毫秒分别统计属性组的展开字段。每个保留的属性计 1，struct、array 内实际出现的每个标量再计 1。空对象与空数组只计根属性。数组中的对象本身不另计，例如 `[{},{"x":1,"y":2}]` 连同根属性共计 3。设备事件不占属性字段数。不同组不累加。
- 任何一组超过 8,192 个字段，严格、宽松模式均整条拒绝，属性与设备事件都不写入。需要应答时返回 413，该请求不产生 `data.dropped`。例如同组 16 个数组各含 512 个整数，共 8,208 个字段，虽只有 16 个数据点也会被拒绝。将最后一个数组减至 496 个整数时刚好达标。
- 发送端须核对同组的字段数，留意时钟超前可能让多个时间点校正到同一毫秒。只有业务允许分开处理时，才可把属性拆成不同 `id` 的合规请求。拆开后可能分别成功或失败，规则与订阅看到的同组字段和触发次数也会变化。依赖整组同时可见时应先调整采集方案。

### 5.7 历史补传

> P4 设计，未实施。启用前的应答见 3.2 节。

设备或网关在断网恢复后补传缓存数据（edge-agent 的断网续传同样使用本 Topic）。

- 上行：`/sys/{pk}/{dn}/thing/history/post`
- 应答：`/sys/{pk}/{dn}/thing/history/post_reply`

```json
{
  "id": "a3f1-1004",
  "version": "1.0",
  "params": [
    {
      "identity": {"productKey": "a1B2c3D4e5F", "deviceName": "dev-0001"},
      "properties": {"temperature": [{"value": 22.9, "time": 1731000000000}]},
      "events": {}
    },
    {
      "identity": {"productKey": "k9SubProd01", "deviceName": "sensor-0042"},
      "properties": {"pressure": [{"value": 101.2, "time": 1731000000000}]},
      "events": {}
    }
  ]
}
```

```json
{"id": "a3f1-1004", "code": 200, "msg": "success", "data": {"dropped": ["1/pressure@946684799000"]}}
```

- `identity` 可以是发布者自身，或与该网关存在拓扑关系的子设备（子设备**无需**在线）。设备不存在与不存在拓扑关系都返回 6202，子设备已禁用返回 6204。直连设备只能写自己，子设备经网关代理发布本 Topic 时也只能写自己。
- 同一身份在 `params` 中只能出现一次，重复时返回 460。每个数据点**必须**带 `value` 与 `time`，缺少 `identity` 或任一项时返回 460，与校验模式无关。超过 4.7 节的身份数或数据点数返回 413。
- 整条报文要么全部写入，要么全部不写。数据点按所属产品的物模型与校验模式处理：严格校验的产品有一个数据点不合法时，整条报文返回该点的错误码（6101～6103、6105、6106 或 6109），`msg` 以下述写法指明位置；产品物模型未发布时返回 6100。
- 宽松校验丢弃的数据点以 `{params 下标}/{identifier}@{time}` 列入 `data.dropped`，下标从 0 开始，`time` 超过 29 字节时截断。上例表示第二个身份的一个 `pressure` 数据点因早于 2000-01-01 被丢弃。
- 所有数据点标记 `backfill=true`，默认不触发实时规则，也不更新最新值中比现有值更旧的数据（最新值按事件时间 LWW）。超前接收时间 5 分钟以上的数据点按 4.6 节改用接收时间。同一身份的同一标识符在时间修正后 `time` 相同时，只保留数组中靠后的一个，规则同 5.6 节。
- 数据格式为透传的产品也使用本节的 JSON 报文，平台直接按物模型校验，不调用解析脚本。
- 平台按补传数据量限速（11.6 节），超出时返回 429，依赖暂时不可用时返回 503。两种情况都没有写入任何数据，设备**必须**保留本批缓存，退避后用同一 `id` 重发。
- 设备**应**按时间顺序、限速补传（默认不超过实时上报速率限制的一半），避免恢复瞬间冲击平台。设备**必须**在收到 200 之后才删除本批缓存，因此补传报文不能把 `sys.ack` 设为 0。PUBACK 不代表数据通过校验。

**断网恢复后的历史补传**

```mermaid
sequenceDiagram
  autonumber
  participant G as 网关或设备
  participant P as 平台
  Note over G: 断网期间数据写入本地缓存
  G->>P: 重新连接并订阅
  loop 每批不超过 500 个数据点
    G->>P: PUBLISH thing/history/post（QoS1）
    P-->>G: PUBACK（报文已持久化）
    P->>P: 核对身份与物模型，整条写入，标记 backfill=true
    alt code=200
      P-->>G: history/post_reply
      G->>G: 删除本批缓存
    else code=429 或 503
      P-->>G: history/post_reply
      G->>G: 保留缓存，退避后用同一 id 重发
    end
  end
```

## 6. 设备影子

> P4 设计，未实施。启用前的应答见 3.2 节。

设备影子是平台为每台设备保存的 JSON 文档，用于在设备离线时缓存期望状态、在上线后同步。

### 6.1 影子文档

```json
{
  "state": {
    "desired": {"color": "red", "brightness": 80},
    "reported": {"color": "green", "brightness": 60}
  },
  "metadata": {
    "desired": {"color": {"timestamp": 1731045600000}, "brightness": {"timestamp": 1731045500000}},
    "reported": {"color": {"timestamp": 1731045000000}, "brightness": {"timestamp": 1731045400000}}
  },
  "version": 12,
  "timestamp": 1731045600000
}
```

- `version`：文档版本，从未写入过的影子为 0。内容发生变化的一次修改加 1，一次请求同时更新 `reported` 并删除已达成的期望时只加一次，取值相同的重复上报不加。清空文档后继续递增，不归零。用于乐观锁与乱序判定。
- `metadata`：每个键最近一次写入的时间。设备上报的键取平台收到报文的时间，取值相同的重复写入也会更新。`timestamp` 为平台最近一次写入文档的时间。
- `delta`：`desired` 中与 `reported` 取值不同（深比较）的键，由平台计算，不存储。
- 合并粒度：只按 `desired`、`reported` 的顶层键合并，对象与数组作为整体替换，不逐层合并。
- 取值比较：按 JSON 语义比较，`80` 与 `80.0` 相等，对象的键序无关。绝对值超过 2^53−1 的数返回 6301，应改用十进制字符串。
- 键名：1～64 字节，不含控制字符。
- 当某个键的 `reported` 与 `desired` 相等时，平台自动从 `desired` 中删除该键（期望已达成）。平台写入的期望值与 `reported` 已经相等时，同样不保留。
- 影子与物模型属性相互独立：影子不做物模型校验，也不写入属性时序数据。

### 6.2 设备侧报文（`shadow/update`）

设备向 `/sys/{pk}/{dn}/shadow/update` 发布，`method` 取 `report`、`get`、`delete`：

```json
{"id": "s-101", "version": "1.0", "method": "report", "params": {"state": {"reported": {"color": "red"}}, "version": 12}}
```

```json
{"id": "s-102", "version": "1.0", "method": "get", "params": {}}
```

```json
{"id": "s-103", "version": "1.0", "method": "delete", "params": {"state": {"reported": {"brightness": null}}, "version": 13}}
```

- `params.version` 可选：携带时**必须**等于平台当前版本，否则返回 6300，应答 `data.version` 为当前版本。不携带时平台按接收时间逐键保留较新的值；某个键不存在、而平台在这条报文之后处理过删除时，无法判断先后，整条返回 6300，设备重新 `get` 后再上报。
- `report` 合并更新 `reported`；值为 `null` 的顶层键表示删除该键，更深层的 `null` 是普通取值。
- `delete` 删除指定键；`{"state": {"reported": null}}` 删除整个 `reported`，`{"state": {"desired": null}}` 删除整个 `desired`，`{"state": null}` 清空文档。
- 以相同的 `id` 和相同内容重发最近一次成功的 `report` 或 `delete`，返回首次的结果，不会再次修改。
- 错误码：`method` 不是上述三种返回 400；结构、键名、数值、嵌套层数或键数不符合要求返回 6301；合并后的文档或单次 `params` 超过 4.7 节的上限返回 6302；`report` 与 `delete` 过于频繁返回 429（11.6 节），`get` 不计入这项频率。

### 6.3 平台侧报文（`shadow/get`）

平台向 `/sys/{pk}/{dn}/shadow/get` 发布，`method` 取以下值：

| method | 触发 | 报文 |
|---|---|---|
| `reply` | 对 `report`、`get`、`delete` 的应答 | `{"id","method":"reply","code","msg","data"}`，`get` 的 `data` 为完整文档，其余为 `{"version": n}` |
| `control` | 用户、规则或批量任务修改 `desired`（含撤回，此时 `desired` 可能为 `{}`）且设备在线 | `{"id","version":"1.0","ts","method":"control","params":{"state":{"desired":{…}},"metadata":{…},"version":n}}`，携带完整 `desired`，`metadata` 只含 `desired` 部分 |
| `delta` | 设备上线后补发，或 `report` 后仍存在差异 | `{"id","version":"1.0","ts","method":"delta","params":{"state":{"delta":{…}},"version":n}}` |

`reply` 以 QoS0 发送；`control` 与 `delta` 以 QoS1 发送，不需要应答。以 6.1 节的文档为例，两种推送报文为：

```json
{"id": "0190f3f0-8f40-7c32-ad5e-60718293a4b5", "version": "1.0", "ts": 1731045600000, "method": "control", "params": {"state": {"desired": {"color": "red", "brightness": 80}}, "metadata": {"desired": {"color": {"timestamp": 1731045600000}, "brightness": {"timestamp": 1731045500000}}}, "version": 12}}
```

```json
{"id": "0190f3f0-9051-7d43-be6f-718293a4b5c6", "version": "1.0", "ts": 1731045605000, "method": "delta", "params": {"state": {"delta": {"color": "red", "brightness": 80}}, "version": 12}}
```

- 设备**必须**丢弃 `version` 不大于本地已应用版本的 `control` / `delta`（总体设计 §5.8：影子以 version 判定新旧）。
- 「已应用版本」只在设备应用了 `control`、`delta` 或 `get` 返回的期望之后更新。`report`、`delete` 应答中的 `data.version` 只用作下次写入的 `params.version`，**禁止**当作已应用版本：`report` 之后仍有差异时，随后的 `delta` 与该应答的版本相同。
- 平台连续修改 `desired` 时可能只下发最后一次的内容。
- 设备执行期望后用 `report` 上报新状态，平台据此删除已达成的期望键。
- 上线补发：平台在设备上线后登记补发，在本次连接满「补发延迟」（默认 5 秒，与 11.5 节相同）时发送。期间重新连接的，按新连接重新计时。届时设备仍在线且 `delta` 非空，则下发一次 `delta`，设备未订阅或已离线时不再重试。连接不足 5 秒时产生的 `control` 同样推迟到满 5 秒。平台不感知设备何时完成订阅。
- 使用影子的设备**应**在每次连接完成订阅后主动发送 `shadow/update method=get` 拉取完整文档，按 `version` 与本地状态比对。这样即使订阅晚于补发、补发报文丢失，设备也能同步到期望状态。`get` 返回的 `desired` 非空时，不论版本是否已应用，都说明平台还没有收到相应的上报，设备**应**应用后重新 `report`。

**影子同步**

```mermaid
sequenceDiagram
  autonumber
  participant U as 用户、规则或批量任务
  participant P as 平台
  participant D as 设备
  U->>P: 更新 desired（color=red）
  P->>P: 合并 desired，version 加 1，得到 n
  alt 设备在线
    P->>D: shadow/get method=control（version=n）
  else 设备离线
    P->>P: 保留 desired，等待上线
    D->>P: CONNECT，随后订阅 /sys/{pk}/{dn}/#
    P->>P: 等到本次连接满 5 秒，确认仍在线，读取最新影子
    P->>D: shadow/get method=delta（version=n）
    D->>P: shadow/update method=get（订阅完成后主动拉取）
    P-->>D: shadow/get method=reply（完整文档）
  end
  D->>D: 应用期望状态，已应用版本为 n
  D->>P: shadow/update method=report（reported.color=red，version=n）
  P->>P: reported 与 desired 相等，删除 desired.color，version 加 1
  P-->>D: shadow/get method=reply（data.version=n+1）
```

**期望键的生命周期**

```mermaid
stateDiagram-v2
  [*] --> 无期望
  无期望 --> 待同步: 平台写入 desired，且与 reported 不等
  待同步 --> 待同步: desired 改为其他值（version 加 1）
  待同步 --> 已达成: 设备 report 的值与 desired 相等
  待同步 --> 无期望: 平台撤回，或设备 delete 该 desired 键
  已达成 --> 无期望: 平台自动删除 desired 键
```

## 7. 配置、时间与设备管理类消息

> P4 设计，未实施。启用前的应答见 3.2 节。

### 7.1 远程配置

配置文件由用户在平台上传并发布，同一产品同时只有一个已发布的版本。设备通过预签名 HTTPS URL 下载，没有 HTTPS 能力的设备经 MQTT 分片下载。

- 设备拉取：`/sys/{pk}/{dn}/thing/config/get` → `/sys/{pk}/{dn}/thing/config/get_reply`
- 平台推送：`/sys/{pk}/{dn}/thing/config/push`（QoS1，不需要应答）

```json
{"id": "c-201", "version": "1.0", "method": "thing.config.get", "params": {"configScope": "product", "getType": "file"}}
```

```json
{
  "id": "c-201",
  "code": 200,
  "msg": "success",
  "data": {
    "configId": "0190f3f1-0a1b-7c2d-8e3f-405162738495",
    "fileId": "cfg-0190f3f1-0a1b-7c2d-8e3f-405162738495",
    "configSize": 9,
    "sign": "15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225",
    "signMethod": "SHA256",
    "url": "https://files.example.com/presigned-object-url",
    "urlExpireAt": 1731049200000,
    "getType": "file"
  }
}
```

示例中的配置文件内容为 ASCII `123456789`，共 9 字节，`sign` 为它的 SHA-256。

- `configScope` 目前只支持 `product`（产品级配置）；`getType` 只支持 `file`。其他取值返回 460。
- 没有已发布的配置时返回 6700。
- `config/push` 的 `params` 与 `get_reply` 的 `data` 相同。设备**必须**校验下载内容的 SHA-256 与 `sign` 一致后再应用；`configId` 未变化时可以跳过下载。
- 发布新配置后，`config/get` 立即返回新版本，平台不会自动推送，推送由用户创建任务完成。设备**应**在每次启动后执行一次 `config/get`，取得离线期间发布的配置。
- 推送任务结束之前，离线的设备在上线约 5 秒后收到推送。已经推送、但平台没有得到送达确认的，设备重新上线约 5 秒后再次收到，`id` 不变，下载地址可能更新。设备**应**在重新连接后同样处理推送，按 `configId` 判断是否需要下载。
- URL 有效期默认 1 小时，过期后重新执行 `config/get`。
- `fileId` 可选，值为 `cfg-` 加 `configId`。没有 HTTPS 能力的设备用它经 8.5 节分片下载同一文件。
- 同一产品的全部设备都能取得配置文件，文件中**禁止**放入单台设备的密钥。

**远程配置拉取与推送**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant P as 平台
  participant S as 下载服务器
  D->>P: thing/config/get
  P-->>D: thing/config/get_reply（预签名 URL、sign）
  D->>S: HTTPS GET 预签名 URL
  S-->>D: 配置文件
  D->>D: 校验 SHA-256 后应用
  Note over D,P: 用户创建配置推送任务时，平台下发 thing/config/push，设备同样下载并校验
```

### 7.2 NTP 时间同步

无 RTC 或时钟漂移的设备通过 NTP Topic 校时，由平台直接应答。

- 请求：`/ext/ntp/{pk}/{dn}/request`，报文 `{"deviceSendTime": 1731045600000}`
- 响应：`/ext/ntp/{pk}/{dn}/response`，报文 `{"deviceSendTime": 1731045600000, "serverRecvTime": 1731045600110, "serverSendTime": 1731045600125}`

字段均为 Unix 毫秒。`serverRecvTime` 为平台收到请求的时间，`serverSendTime` 为平台发出响应的时间。设备收到响应的本地时间记为 `deviceRecvTime`，则当前准确时间为：

```text
now = (serverRecvTime + serverSendTime + deviceRecvTime - deviceSendTime) / 2
```

- 推荐 QoS0；精度目标为 1 秒以内，不适合毫秒级校时。
- 报文没有 `id`、`version` 与 `params`，响应也没有 `code`。`deviceSendTime` 接受整数或十进制数字字符串，响应中原样返回；缺失或无法解析时平台不应答。
- 平台处理时刻晚于接收时间 10 秒以上时不应答，避免设备用滞后的结果校时。设备 10 秒内未收到响应时重新发起请求，使用新的 `deviceSendTime`。
- 设备**应**在上线后、以及每 24 小时校时一次；无 RTC 的设备**应**在发送带 `ts` 的报文前完成校时，否则省略 `ts`。
- 子设备不使用本 Topic，由网关为其校时。

**NTP 校时**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant P as 平台
  D->>P: /ext/ntp/{pk}/{dn}/request（deviceSendTime）
  P->>P: 记录接收时间 serverRecvTime
  P-->>D: /ext/ntp/{pk}/{dn}/response（含 serverSendTime）
  D->>D: 按公式计算当前时间
```

### 7.3 标签上报与删除

设备可以上报自身标签（如固件型号、安装区域），用户在平台上用它检索设备、定义动态分组和选择任务目标。上报标签与用户在平台上设置的标签分开保存，互不覆盖。

- 上报：`/sys/{pk}/{dn}/thing/deviceinfo/update` → `…/thing/deviceinfo/update_reply`
- 删除：`/sys/{pk}/{dn}/thing/deviceinfo/delete` → `…/thing/deviceinfo/delete_reply`

```json
{"id": "g-251", "version": "1.0", "params": [{"attrKey": "region", "attrValue": "sh"}]}
```

```json
{"id": "g-252", "version": "1.0", "params": [{"attrKey": "region"}]}
```

- 应答 `data` 为 `{}`。
- `params` 为 1～100 项，同一报文中的 `attrKey` 不能重复。`update` 按键合并，不影响未提到的键。删除不存在的键返回 200。
- `attrKey` 满足 `^[A-Za-z_][A-Za-z0-9_]{0,63}$`；以 `sys_` 开头的键为平台保留，设备不可写。`attrValue` 为字符串，不超过 256 字节，不含控制字符。
- 不符合以上要求，或合并后超过 4.7 节的标签上限时返回 460，整条不生效。上报与删除过于频繁返回 429（11.6 节）。
- 平台已处理过更晚的标签上报、且本条要求的结果没有成立时返回 409，设备重新上报当前标签。

### 7.4 设备日志上报

- 上行：`/sys/{pk}/{dn}/thing/log/post` → `/sys/{pk}/{dn}/thing/log/post_reply`

```json
{
  "id": "l-301",
  "version": "1.0",
  "params": [
    {"ts": 1731045600000, "level": "ERROR", "module": "net", "code": "E1001", "traceId": "", "content": "dns resolve failed"}
  ]
}
```

- `level` **必须**取 `ERROR`、`WARN`、`INFO`、`DEBUG`，区分大小写，`content` **必须**存在且不为空。`ts`、`module`、`code`、`traceId` 可以省略。
- `params` 为空、`level` 取值不对、`content` 缺失或为空、字段类型不对，或 `module`、`code`、`traceId` 超过 64 字节时返回 460。超过 40 条或 `content` 超过 4096 字节时返回 413。`ts` 无法解析时返回 6109。任何一条不合法时整条报文不写入。
- `ts` 省略时取接收时间。早于 2000-01-01、早于租户存储保留期（4.6 节），或超前接收时间 5 分钟以上时也改用接收时间，并在查询结果中标记，不丢弃该条日志。改用接收时间的条目依次加上它在报文中的下标，单位毫秒，使查询次序与上报一致。
- 产品未开启「设备日志」时返回 412，设备**应**停止上报直到下次上线。
- 日志按租户保留期存储，可在平台按设备检索；日志上报计入单设备上行限流，并另有平台与租户的总量限速（11.6 节），超出时返回 429。依赖暂时不可用时返回 503。两种情况都没有写入任何日志。
- 收到 200 表示平台已持久接收，查询结果可能稍晚出现。

### 7.5 文件上传

设备上传日志包、抓拍图片等文件。v1 只支持 HTTPS 预签名直传，不支持经 MQTT 分片上传。

- 上行：`/sys/{pk}/{dn}/thing/file/upload/request` → `/sys/{pk}/{dn}/thing/file/upload/request_reply`
- `params.op` 取 `init`、`complete`、`abort`。

```json
{"id": "f-401", "version": "1.0", "params": {"op": "init", "fileName": "crash-20261108.log", "size": 9, "sha256": "15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225", "purpose": "log"}}
```

```json
{"id": "f-401", "code": 200, "msg": "success", "data": {"uploadId": "0190f3f2-1b2c-7d3e-8f40-516273849506", "url": "https://files.example.com/presigned-put-url", "method": "PUT", "headers": {"Content-Type": "application/octet-stream", "x-amz-checksum-sha256": "FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU="}, "expireAt": 1731049200000}}
```

```json
{"id": "f-402", "version": "1.0", "params": {"op": "complete", "uploadId": "0190f3f2-1b2c-7d3e-8f40-516273849506"}}
```

示例中的文件内容为 ASCII `123456789`，共 9 字节。`sha256` 是它的 SHA-256，`x-amz-checksum-sha256` 是同一摘要的 Base64 形式。

- `fileName` 为 1～255 字节，不含控制字符、`/` 与 `\`。`size` 至少 1 字节。`sha256` 为 64 位小写十六进制。`purpose` 可选，满足 `^[a-z0-9_-]{1,32}$`，缺省为 `other`。不符合时返回 460。
- 设备**必须**原样使用返回的 `method`、`url` 与全部 `headers` 上传，不得增删或修改，`Content-Length` 等于申报的 `size`。内容与申报不符时上传得到 HTTP 400，请求头不符时得到 HTTP 403，文件都不会保存。
- 上传成功后发送 `{"op": "complete", "uploadId": "…"}`。平台核对文件大小与 SHA-256，一致则返回 200 并登记为设备文件。文件不存在时返回 460，会话保留，设备可以重新上传后再次 `complete`。大小或摘要不一致时返回 460 并删除已上传的内容，需要重新 `init`。平台暂时无法核对时返回 503，会话不变。
- 不再上传时发送 `{"op": "abort", "uploadId": "…"}`，平台释放占用的容量。`init`、`complete`、`abort` 之外的 `op` 返回 460。
- 以相同的 `id` 和相同内容重发 `init`，返回同一 `uploadId`，不重复占用容量，到期时间不变。会话已完成后，重发的 `init` 与 `abort` 返回 409，重复的 `complete` 返回 200。会话已放弃或过期后，重发的 `init` 返回 6501。重复 `abort` 返回 200。
- 上传会话默认 1 小时过期。未完成的会话以平台收到 `complete` 的时间判断，恰在到期时收到仍有效。未完成且超过期限才收到、会话已放弃或已进入删除时返回 6501。`uploadId` 不存在时 `complete` 与 `abort` 也返回 6501。
- 会话到期后，平台再保留 1 小时处理按时收到的 `complete`，不延长上传地址或接收期限。此后超时清理若先标记删除，尚未完成的请求不能恢复该会话。因此平台不保证按时收到的请求在任意长的积压后仍能完成。积压超过 30 秒的原请求仍执行但不再应答。重发得到 6501 而原请求结果未知时，先发送 `abort`。得到 409 表示文件已经完成。得到 200 或 6501 表示文件没有登记，如需重传，用新的 `id` 重新 `init`。
- 文件大小超过限制时 `init` 返回 6500，租户或单设备的文件总量不足时返回 412，未完成的上传会话过多或 `init` 过于频繁时返回 429。
- 文件保留期由平台设定，默认 30 天，到期后自动删除。

**文件上传**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant P as 平台
  participant S as 上传服务器
  D->>P: file/upload/request op=init
  P-->>D: request_reply（uploadId、预签名 URL、headers）
  D->>S: HTTPS PUT 文件
  alt 内容与摘要不符
    S-->>D: 400，不保存
  else 相符
    S-->>D: 200
    D->>P: file/upload/request op=complete
    P->>S: 核对大小与摘要
    P-->>D: request_reply code=200
  end
```

### 7.6 证书轮换

使用 X.509 认证的直连设备与网关可以在线申请新证书，子设备不使用本 Topic。

- 上行：`/sys/{pk}/{dn}/thing/cert/renew` → `/sys/{pk}/{dn}/thing/cert/renew_reply`

```json
{"id": "k-451", "version": "1.0", "params": {"csr": "<PEM 编码的 PKCS#10 CSR>"}}
```

```json
{"id": "k-451", "code": 200, "msg": "success", "data": {"certificate": "<PEM 编码的设备证书>", "caChain": ["<PEM 编码的中间 CA 证书>"], "serialNumber": "<证书序列号>", "notBefore": 1731045600000, "notAfter": 1738821600000}}
```

- CSR 的 CN **必须**为 `{pk}.{dn}`，密钥由设备本地生成，私钥不出设备。`csr` 不超过 16,384 字节，密钥为 ECDSA P-256 或 RSA 2048～4096 位。
- 新证书由平台设备 CA 签发，原证书由租户 CA 签发时也是如此。有效期默认 90 天，不超过平台中间 CA 的剩余有效期。`caChain` 的第一张是签发该证书的中间 CA 证书，设备用新证书连接时**必须**同时提交它（2.7.1 节）。
- 设备**必须**在发送请求前保存新私钥。没有收到应答时用同一 CSR 重发，可以取回同一张未吊销的新证书。改用新的密钥申请时，尚未使用过的上一张新证书作废。旧证书进入宽限期后不能再签发另一张证书，即使新证书被单独吊销也是如此。
- 设备持久化新证书后用它重新连接；新证书首次使用后，旧证书在宽限期（默认 7 天）后由平台吊销，仍在使用旧证书的连接随之断开。新证书从未使用时，旧证书一直有效到自然到期。
- 设备**应**在证书剩余 40% 有效期时申请，并加随机抖动。证书到期后不能连接，也就不能在线轮换。平台在证书到期前 30 天通过告警提醒，并可以经服务调用通知设备轮换。

| code | 场景 | 设备侧处理 |
|---|---|---|
| 200 | 已签发，或以同一公钥重发 | 核对证书的公钥与 CN，持久化后使用 |
| 403 | 当前连接不是证书认证，或所用证书已失效 | 停止，由用户处理 |
| 404、6901 | 设备不存在或已禁用 | 停止，由用户处理 |
| 460 | 缺少 `csr`、类型错误或超长 | 修正后重发 |
| 6902 | CSR 签名错误、密钥不符合要求或 CN 不匹配 | 修正后重发 |
| 409 | 新证书已经使用过，不能再用旧证书另签 | 改用新证书。新证书已丢失或被吊销时由用户在平台重新签发 |
| 429 | 同一张证书 60 秒内用不同密钥重复申请，或平台签发限速 | 退避后用同一 CSR 重发 |
| 500、503 | 平台故障，或平台暂时不能签发 | 同上 |

**证书在线轮换**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant P as 平台
  D->>D: 生成新密钥对与 CSR，先保存私钥
  D->>P: thing/cert/renew（CSR）
  P->>P: 核对当前证书、CN 与 CSR 签名，签发证书
  P-->>D: cert/renew_reply（新证书与 CA 链）
  D->>D: 持久化新证书
  D->>P: 断开后用新证书重新连接
  P->>P: 记录新证书首次使用
  P->>P: 宽限期后吊销旧证书，断开仍在使用它的连接
```

## 8. OTA 与 Job

> P4 共享库已提供[升级参数与签名校验](../../protocol/ota)和[分片编解码](../../protocol/chunk)。平台尚未启用升级与任务派发，启用前的应答见 3.2 节。

升级固件使用专用的 OTA Topic（8.1～8.5 节），需要设备执行自定义作业时使用 8.6 节的 Job Topic。平台按任务设定的速率与阶段逐步通知设备（平台侧见 [OTA 设计](../design/ota.md) 与 [Jobs 设计](../design/p4-jobs.md)）。

### 8.1 版本上报

- 上行：`/ota/device/inform/{pk}/{dn}`（无应答，QoS1）

```json
{"id": "o-501", "version": "1.0", "params": {"module": "default", "version": "1.2.0"}}
```

- 设备**必须**在每次上线后上报各模块的当前版本（每个模块一条，`module` 缺省为 `default`）。
- `module` 取 1～64 个字符，字符集为 `[A-Za-z0-9._-]`，每台设备最多 20 个模块。`version` 取 1～64 字节的可打印 ASCII，不含空格。不符合时平台忽略该条上报。
- 平台以版本上报判定升级成功：上报的版本与升级目标版本**逐字节相等**时，该设备的升级执行标记为 SUCCEEDED。`1.2` 与 `1.2.0` 视为不同的版本。
- 设备上报过 `step=100` 后重新上线，且上报的版本不是目标版本时，平台判定升级失败。因此设备启动新固件失败并回滚后，照常上报实际运行的版本即可，不需要另行上报失败。
- 差分升级期间上报的版本既不是源版本也不是目标版本时，平台判定升级失败，因为写入的基础已经改变。
- 平台能力未启用或超出平台限速（11.6 节）时，版本上报被丢弃且没有应答，设备在下次上线时重新上报。

### 8.2 升级通知

- 下行：`/ota/device/upgrade/{pk}/{dn}`（QoS1，无应答）

```json
{
  "id": "0190f3f3-2c3d-7e4f-9051-627384950617",
  "version": "1.0",
  "ts": 1731045600000,
  "method": "ota.device.upgrade",
  "params": {
    "jobId": "0190f3f3-0000-7a00-8000-000000000001",
    "module": "default",
    "version": "1.3.0",
    "size": 30,
    "isDiff": false,
    "signMethod": "SHA256",
    "sign": "adaa5f412a639e2a11941b367dc86812ca82b5e60d5a0ac3cfa7561fd6d35d34",
    "platformSign": "Vzn5JseMdoEnlBwo469TUS1+v6rJR30tZt8KhKekKfFRX8GfzAUwZ2odkdr7SIxNGZwuRlrAftv7ekp5p6qGDQ==",
    "platformSignKeyId": "ota202601",
    "dProtocol": "https",
    "url": "https://cdn.example.com/presigned-firmware-url",
    "urlExpireAt": 1731132000000,
    "extData": {}
  }
}
```

示例发给 `productKey` 为 `a1B2c3D4e5F` 的设备，升级包内容、摘要与签名取自下文「平台签名」的整包向量。

| 字段 | 说明 |
|---|---|
| `jobId` | 升级任务 ID（小写、带连字符的 UUID），设备在进度上报中**应**原样带回 |
| `module` / `version` | 模块按 8.1 节取值。目标版本为 1～64 字节，由字母、数字或下划线组成的非空段以 `.` 或 `-` 分隔，允许追加 `+` 和相同语法的构建信息。签名保留版本原文，包括构建信息 |
| `size` | 升级包字节数，至少 1，HTTPS 上限 1 GB，MQTT 分片上限 16 MB |
| `isDiff` | 是否差分包，必须显式给出 `true` 或 `false` |
| `baseVersion` | 差分包的源版本，仅 `isDiff=true` 时出现，遵守 8.1 节上报版本的字符与长度限制，且与目标版本不同。设备**必须**在写入前确认它与当前版本逐字节相等，否则上报 `step=-3` |
| `signMethod` / `sign` | 升级包摘要算法与小写十六进制摘要，取值 `SHA256`（推荐）或 `MD5`（仅用于兼容旧设备的完整性校验，见 SEC-32）。`MD5` 时没有平台签名，设备无法判断升级包的来源 |
| `platformSign` / `platformSignKeyId` | 平台对升级包标识的 Ed25519 签名（标准 Base64，带填充）及公钥 ID（`[a-z0-9]`，1～32 个字符），`signMethod=SHA256` 时两个字段都必须出现，`MD5` 时两个字段都省略，格式见下文「平台签名」。设备**应**内置平台 OTA 公钥并校验，校验失败、公钥 ID 未知或缺少签名时按 `step=-3` 处理 |
| `dProtocol` | 下载方式：`https`（预签名 URL / CDN）或 `mqtt`（8.5 节分片下载） |
| `url` / `urlExpireAt` | `https` 方式的下载地址与过期时间（Unix 毫秒），地址支持 `Range` 断点续传。此时省略 `fileId` 与 `blockSize`，过期后设备通过 8.4 节重新获取 |
| `fileId` / `blockSize` | `mqtt` 方式的文件 ID 与推荐分片大小（256～131072 字节），此时省略 `url`。升级包的 `fileId` 为 `fw-` 后接至少 1 个 `[A-Za-z0-9_-]` 字符，总长不超过 64 字节，只能由收到通知的设备使用，过期时间同样由 `urlExpireAt` 给出 |
| `extData` | 用户自定义的附加信息，JSON 对象，不超过 4 KB，原样透传 |

**平台签名**

签名输入是以下 7 行 UTF-8 文本，行与行之间用一个换行符（`0x0A`）分隔，末尾没有换行符：

| 行 | 内容 |
|---|---|
| 1 | 固定文本 `starling-ota-v1` |
| 2 | 设备所属产品的 `productKey`。子设备使用自己的 `productKey` |
| 3 | `module`，缺省时写 `default` |
| 4 | `version` |
| 5 | `baseVersion`，整包为空行 |
| 6 | `size`，十进制，无前导零 |
| 7 | `sign`，64 位小写十六进制 SHA-256 |

算法为 Ed25519（RFC 8032 的 PureEdDSA，不做预哈希）。设备**必须**用自己的 `productKey` 与自己计算出的文件大小、SHA-256 组成签名输入，不使用未经核对的值。平台会轮换签名密钥，设备**应**至少内置当前与下一把两个公钥，按 `platformSignKeyId` 选择。

校验向量，公钥（十六进制）为 `d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a`，该密钥只用于测试：

| 项 | 整包 | 差分包 |
|---|---|---|
| `productKey` / `module` / `version` | `a1B2c3D4e5F` / `default` / `1.3.0` | 同左 |
| `baseVersion` | 空 | `1.2.0` |
| 文件内容 | ASCII `starling firmware test vector` 后接一个 `0x0A`，共 30 字节 | 同左 |
| SHA-256 | `adaa5f412a639e2a11941b367dc86812ca82b5e60d5a0ac3cfa7561fd6d35d34` | 同左 |
| 签名输入长度 | 110 字节 | 115 字节 |
| `platformSign` | `Vzn5JseMdoEnlBwo469TUS1+v6rJR30tZt8KhKekKfFRX8GfzAUwZ2odkdr7SIxNGZwuRlrAftv7ekp5p6qGDQ==` | `WVzr24gXfZoB++7ls7Q5mjwj2imYIhGtyNrmGEURvgx+Mcblm+rh1ZRp7pJWobHJZMODSduQpRaBeTMfSurNAw==` |

用整包的签名校验差分包的签名输入必须失败，反之亦然。下载地址、任务 ID 和 `extData` 不在签名范围内，设备不得从中读取产品标识或覆盖待验签的字段。

**重复通知**

平台在设备重新上线、下载地址更换或升级重试时会再次发送通知：

- 模块的当前版本已等于通知中的 `version` 时，设备**不得**重新升级，**应**重新上报一次版本（8.1 节）。版本上报没有应答，平台没有收到时由此补上；
- 正在升级时收到 `module`、`version` 与 `sign` 都相同的通知，**应**继续当前升级，改用新的 `jobId`、`url` 或 `fileId`，不重新开始；
- 正在升级时收到同一模块的其他升级通知，未开始烧写时**应**改为执行新的升级，已开始烧写时忽略。

### 8.3 进度上报

- 上行：`/ota/device/progress/{pk}/{dn}`（无应答，QoS1）

```json
{"id": "o-502", "version": "1.0", "params": {"module": "default", "step": 45, "desc": "downloading", "jobId": "0190f3f3-0000-7a00-8000-000000000001"}}
```

| `step` | 含义 |
|---|---|
| 1～100 | 进度百分比（下载与安装合计） |
| -1 | 升级失败（通用） |
| -2 | 下载失败 |
| -3 | 校验失败（摘要、平台签名或差分源版本不符） |
| -4 | 烧写失败 |

- 进度上报**应**节流：每变化 5% 以上或每 10 秒最多一次。
- `step=100` 不代表成功，成功以重启后的版本上报为准（8.1 节）；超过任务超时仍未上报新版本，执行标记为 TIMED_OUT。
- 设备**必须**只在即将重启并切换到新固件时上报 `step=100`。推迟重启期间最多上报 99，否则断线重连时会以旧版本被判为失败。
- 不重启即可生效的模块在生效后直接上报新版本，可以不上报 `step=100`。
- 负数的 `step` 结束本次升级尝试，之后的重试由平台重新发送通知。`desc` 不超过 256 字节，超出部分被截断。
- `step` 取其他值、`jobId` 与平台正在进行的升级不同，或该模块没有正在进行的升级时，平台忽略该条上报。

### 8.4 升级查询

设备主动查询是否有待执行的升级（如上线后、或下载 URL 过期时）。

- 上行：`/sys/{pk}/{dn}/thing/ota/firmware/get`（QoS1）→ `/sys/{pk}/{dn}/thing/ota/firmware/get_reply`

```json
{"id": "o-503", "version": "1.0", "params": {"module": "default"}}
```

- `module` 缺省为 `default`，不符合 8.1 节的要求时返回 460。
- `data`：有待执行的升级时与 8.2 节 `params` 相同（下载地址重新签发）；没有时 `code` 仍为 200，`data` 为 `{}`。
- 只返回平台已经放行给该设备的升级。任务存在但尚未轮到该设备，或任务已取消时，结果同样是 `{}`。
- 设备尚未开始烧写而查询结果为 `{}` 时，**应**放弃当前升级并删除已下载的内容。
- 查询到升级视为设备已收到通知，不需要等待通知到达再开始。

### 8.5 MQTT 分片下载

无 HTTPS 能力的设备经 MQTT 分片下载文件，包括升级包与远程配置。

- 上行：`/sys/{pk}/{dn}/thing/file/download`（JSON，QoS1）
- 应答：`/sys/{pk}/{dn}/thing/file/download_reply`（**二进制**，QoS0）

请求：

```json
{"id": "d-601", "version": "1.0", "params": {"fileId": "fw-0190f3f0", "offset": 0, "size": 65536}}
```

- `fileId` 由平台在升级通知或远程配置中给出，设备原样使用：`fw-` 开头为升级包，`cfg-` 开头为远程配置。`fileId`、`offset` 缺失或字段类型错误返回 460。
- `size` 取 256～131072，省略时为 65536，不在范围内返回 6401。`offset + size` 超过文件长度时按实际剩余长度返回；`offset` 为负或不小于文件长度返回 6401。
- 升级包不超过 16 MB 时才能使用 MQTT 分片下载。
- 升级包的 `fileId` 过期、不属于该设备或文件已删除时返回 6400，设备用 8.4 节的查询取得新的 `fileId`，`sign` 与 `size` 未变时**可以**从已下载的偏移继续。远程配置不存在或不属于该设备的产品时返回 404，设备重新执行 `config/get`。
- 平台限制下载速率，超出时返回 429，设备按 4.8 节退避后重发同一分片。文件暂时无法读取时返回 503，处理相同。
- 设备**应**串行请求分片（同时最多 2 个在途请求），收到应答后再请求下一片。

应答报文由三部分顺序拼接：

| 偏移 | 长度 | 内容 |
|---|---|---|
| 0 | 2 字节 | JSON 头长度 N，无符号 16 位大端 |
| 2 | N 字节 | JSON 头（UTF-8） |
| 2 + N | `data.size` 字节 | 分片数据；`code` 不为 200 时没有这一部分 |

JSON 头：

```json
{"id":"1001","code":200,"data":{"fileId":"fw-0190f3f0","offset":0,"size":9,"fileLength":9,"crc32":"cbf43926"}}
```

- `crc32` 为分片数据的 CRC-32（IEEE 802.3 多项式，即 Go `hash/crc32.ChecksumIEEE`）的 8 位小写十六进制。校验向量：分片数据为 ASCII `123456789` 时 `crc32=cbf43926`。
- 上例 JSON 头长度为 110 字节，因此报文前两个字节为 `0x00 0x6E`，紧跟 110 字节 JSON 头，再跟 9 字节数据 `123456789`，全长 121 字节。
- 失败应答使用同一格式，只有头没有数据。例如 `{"id":"d-603","code":6401,"msg":"offset out of range"}` 的头长为 54，报文前两个字节为 `0x00 0x36`，全长 56 字节。JSON 头不超过 1024 字节，设备收到更长的头应丢弃该报文。
- 设备**必须**核对每个分片的 `crc32`，不一致时丢弃并重新请求。
- 全部分片下载完成后，设备**必须**校验完整文件：升级包用 8.2 节的 `sign`（及 `platformSign`），远程配置用 7.1 节的 `sign`。

**OTA 升级（HTTPS 或 MQTT 分片下载）**

```mermaid
sequenceDiagram
  autonumber
  participant P as 平台
  participant D as 设备
  participant S as 下载服务器
  D->>P: /ota/device/inform（当前版本 1.2.0）
  P->>D: /ota/device/upgrade（目标 1.3.0）
  alt dProtocol=https
    D->>S: HTTPS GET 预签名 URL
    S-->>D: 升级包
  else dProtocol=mqtt
    loop 直到下载完成
      D->>P: thing/file/download（fileId、offset、size）
      P-->>D: file/download_reply（JSON 头加分片）
    end
  end
  D->>P: /ota/device/progress（step 1 到 99）
  D->>D: 校验摘要与平台签名，烧写
  D->>P: /ota/device/progress（step=100）
  D->>D: 重启并切换到新固件
  D->>P: 重新上线，/ota/device/inform（实际运行的版本）
  alt 版本等于 1.3.0
    P->>P: 执行标记为 SUCCEEDED
  else 新固件启动失败，设备已回滚
    P->>P: 执行标记为 FAILED
  end
```

**设备侧升级状态**

```mermaid
stateDiagram-v2
  [*] --> 空闲
  空闲 --> 下载中: 收到 upgrade 通知，或查询到升级
  下载中 --> 校验中: 下载完成
  下载中 --> 失败: 下载失败 step=-2
  下载中 --> 空闲: 查询结果为空，放弃升级
  校验中 --> 烧写中: 摘要与平台签名校验通过
  校验中 --> 失败: 校验失败 step=-3
  烧写中 --> 重启中: 烧写完成，上报 step=100
  烧写中 --> 失败: 烧写失败 step=-4
  重启中 --> 空闲: 上报实际运行的版本
  失败 --> 空闲: 上报失败进度
```

### 8.6 Job

批量任务按目标设备逐个执行。属性、服务、配置、影子和 OTA 类任务使用各自的下行报文，设备不需要识别任务；只有 `message` 类 Job（下发自定义作业文档）使用以下 Topic。

- 下行：`/sys/{pk}/{dn}/thing/job/notify`（QoS1，没有应答 Topic，设备以 `job/update` 报告结果）
- 上行：`/sys/{pk}/{dn}/thing/job/update`（QoS1）→ `/sys/{pk}/{dn}/thing/job/update_reply`

```json
{"id": "0190f3f4-3d4e-7f50-8162-738495061728", "version": "1.0", "ts": 1731045600000, "method": "thing.job.notify", "params": {"jobId": "0190f3f4-0000-7b00-8000-000000000002", "attempt": 1, "status": "QUEUED", "timeoutAt": 1731049200000, "jobDocument": {"action": "rotate-logs"}}}
```

```json
{"id": "j-701", "version": "1.0", "params": {"jobId": "0190f3f4-0000-7b00-8000-000000000002", "attempt": 1, "status": "IN_PROGRESS", "progress": 30, "statusDetails": {"stage": "compress"}}}
```

```json
{"id": "j-701", "code": 200, "msg": "success", "data": {}}
```

通知的 `params`：

| 字段 | 说明 |
|---|---|
| `jobId` | 任务 ID，设备上报时原样带回 |
| `attempt` | 尝试编号，从 1 开始 |
| `status` | 设备在本次尝试中尚未上报过为 `QUEUED`，上报过为 `IN_PROGRESS` |
| `timeoutAt` | 本次尝试的截止时间，Unix 毫秒。超过后平台判为 `TIMED_OUT` |
| `jobDocument` | 用户自定义的作业文档，JSON 对象，不超过 32 KB |

- 设备可上报的 `status`：`IN_PROGRESS`、`SUCCEEDED`、`FAILED`、`REJECTED`。`progress` 取 0～100，`statusDetails` 为 JSON 对象，不超过 4 KB，两者可省略。字段缺失或取值不合法返回 460，超过大小返回 413。
- 设备**应**先上报 `IN_PROGRESS` 再上报结果，也可以直接上报 `SUCCEEDED` 或 `FAILED`，平台照常接受。`REJECTED` 表示设备不执行该作业，平台不会重试。
- 任务配置了重试时，平台在上一次尝试失败或超时后以更大的 `attempt` 重新下发同一 `jobId`，设备**应**重新执行。设备上报时**应**原样带回 `attempt`；省略时按当前尝试处理，编号与当前尝试不一致时返回 6402。平台已判定当前尝试超时或失败、尚未重新下发时，设备上报 `SUCCEEDED` 仍被接受，上报其他 `status` 返回 6402。
- 执行已处于终态（含平台侧的 `TIMED_OUT`、`CANCELED`）时，`update` 返回 6402，设备**应**停止执行。重复上报与终态相同的 `status` 返回 200。
- `jobId` 不存在、不属于该设备、没有下发给该设备，或属于 OTA 等其他类型的任务时返回 404。
- 设备上线 5 秒后，平台会重新下发尚未结束的执行，报文 `id`、`jobId`、`attempt` 不变，`status` 为设备最近上报的状态（未上报过为 `QUEUED`）。设备收到正在执行的同一 `jobId` 与 `attempt` 时**不应**重新开始。
- 进度上报**应**节流：每变化 5% 以上或每 10 秒最多一次。

**Job 执行状态**（设备视角的单次尝试。平台在通知写出后即把执行记为进行中，管理接口的状态见 [Jobs 设计](../design/p4-jobs.md)）

```mermaid
stateDiagram-v2
  [*] --> QUEUED: 平台下发本次尝试
  QUEUED --> IN_PROGRESS: 设备上报 IN_PROGRESS
  QUEUED --> SUCCEEDED: 设备直接上报 SUCCEEDED
  QUEUED --> FAILED: 设备直接上报 FAILED
  QUEUED --> REJECTED: 设备上报 REJECTED
  QUEUED --> CANCELED: 用户取消
  QUEUED --> TIMED_OUT: 超过 timeoutAt
  IN_PROGRESS --> SUCCEEDED: 设备上报 SUCCEEDED
  IN_PROGRESS --> FAILED: 设备上报 FAILED
  IN_PROGRESS --> REJECTED: 设备上报 REJECTED
  IN_PROGRESS --> TIMED_OUT: 超过 timeoutAt
  IN_PROGRESS --> CANCELED: 用户取消
  SUCCEEDED --> [*]
  FAILED --> [*]
  REJECTED --> [*]
  TIMED_OUT --> [*]
  CANCELED --> [*]
```

## 9. 网关与子设备

> P4 设计，未实施。启用前的应答见 3.2 节。

### 9.1 模型

- 产品的节点类型为「网关」的设备可以挂载子设备；子设备所属产品的节点类型必须为「子设备」，且与网关属于同一租户。一台子设备同一时刻最多属于一个网关。
- 子设备由网关代为认证（子设备签名）和收发消息，子设备本身不建立连接。
- 每个网关可以挂载的子设备数由租户套餐决定，最多 1500 个（拓扑关系）。同时在线的子设备不超过已挂载的数量。
- 子设备可以是一机一密，也可以由网关经 9.3 节动态注册获取密钥。

**子设备接入总览**

```mermaid
sequenceDiagram
  autonumber
  participant G as 网关
  participant P as 平台
  G->>P: thing/topo/add（子设备签名）
  P-->>G: topo/add_reply
  G->>P: combine/login（子设备签名）
  P->>P: 校验签名与拓扑关系，登记子设备会话
  P-->>G: combine/login_reply
  G->>P: 订阅 /sys/{subPk}/{subDn}/#
  G->>P: /sys/{subPk}/{subDn}/thing/property/post
  P->>P: 校验子设备已经由本连接登录
  Note over G,P: 子设备的上下行都经网关连接收发
```

### 9.2 拓扑管理

| 操作 | 上行 Topic（QoS1） | `params` | 成功时应答的 `data` |
|---|---|---|---|
| 添加 | `S/thing/topo/add` | 子设备签名对象数组，1～50 个 | `[{"productKey","deviceName"}]`，与请求一一对应 |
| 删除 | `S/thing/topo/delete` | `[{"productKey","deviceName"}]`，1～50 个 | 同左 |
| 查询 | `S/thing/topo/get` | `{}` | 本网关的全部子设备 `[{"productKey","deviceName"}]` |

子设备签名对象与 `combine/login` 相同（签名算法同 2.4 节，`clientId = username = {subPk}.{subDn}`，向量 TV-3）。`topo/add` 的请求：

```json
{"id": "t-901", "version": "1.0", "params": [{"productKey": "k9SubProd01", "deviceName": "sensor-0042", "clientId": "k9SubProd01.sensor-0042", "v": "1", "et": 1893456000, "m": "hmacsha256", "s": "07e2d4fb23ead571743a90965362f84a08d716f7c78f87f9ed779bd61a08adc6"}]}
```

成功与失败的应答：

```json
{"id": "t-901", "code": 200, "msg": "success", "data": [{"productKey": "k9SubProd01", "deviceName": "sensor-0042"}]}
```

```json
{"id": "t-901", "code": 6201, "msg": "sub-device signature invalid", "data": [{"productKey": "k9SubProd01", "deviceName": "sensor-0042", "code": 6201}]}
```

`topo/add` 对每个子设备独立校验，按下表的次序取第一个成立的结果：

| 子设备的情况 | code |
|---|---|
| 产品不存在、不属于同一租户，或节点类型不是「子设备」 | 6206 |
| 子设备不存在 | 6200 |
| 签名错误或 `et` 越界 | 6201 |
| 已与本网关存在拓扑关系 | 200，关系不变 |
| 平台已处理过该子设备同刻或更晚的拓扑请求或变更，包括结果为 200 但没有改变关系的请求 | 409 |
| 挂载后超过本网关的子设备数上限 | 6205 |
| 没有拓扑关系，或属于其他网关 | 200，挂载到本网关 |

- 任何一个子设备失败则整条不生效，不做部分添加。顶层 `code` 取请求次序中第一个失败项的码，`data` 只列出失败的子设备及各自的 `code`。
- 子设备已与其他网关存在拓扑关系时改挂到本网关：原网关上的子设备会话下线（原因 `topo_removed`），原网关收到 `topo/change`（`delete`）。
- 已禁用的子设备可以挂载，启用之前不能登录。
- `topo/delete` 中不属于本网关的子设备按成功处理。平台已处理过其中某个子设备同刻或更晚的拓扑请求或变更、而它仍属于本网关时返回 409，整条不生效。
- 同一子设备以平台记录的接收时刻为准，更早收到、更晚处理的请求不改变关系。同一微秒内的请求以先成功提交的为准，另一个请求已达到目标则成功，若需要改变关系则返回 409。重投也按当前关系判断。收到 409 时，网关先用 `topo/get` 确认当前关系，再决定是否重试。
- `params` 的结构不对、为空、字段缺失或同一子设备出现两次返回 460，超过 50 个返回 413。发布者的产品节点类型不是「网关」时，`topo/*` 与 `sub/register` 返回 403。
- 每个网关的 `topo/*` 与 `sub/register` 合计 5 次/秒、突发 40 次，超限返回 429。
- `topo/get` 的应答包含全部子设备，1500 个时接近 200 KB。网关**不应**在 CONNECT 中声明小于 256 KB 的 Maximum Packet Size，否则应答无法送达。

拓扑关系也可以由用户在平台上维护。平台侧的变更通过 `S/thing/topo/change`（QoS1，不需要应答）通知网关：

```json
{"id": "0190f3f5-4e5f-7061-9273-849506172839", "version": "1.0", "ts": 1731045600000, "method": "thing.topo.change", "params": {"action": "delete", "subList": [{"productKey": "k9SubProd01", "deviceName": "sensor-0042"}]}}
```

- `action` 取 `add`、`delete`、`enable`、`disable`，`subList` 最多 100 项。删除或禁用的子设备若在线，平台同时将其下线（原因 `topo_removed` 或 `disabled`）。
- 网关自己发起的 `topo/add`、`topo/delete`、`sub/register` 只有应答，不再收到 `topo/change`。
- 网关离线期间的通知不补发，重连后**应**用 `topo/get` 核对。

### 9.3 子设备动态注册

平台在同一微秒内收到同一台子设备的多次注册申请时，只有首次成功提交的请求更换密钥，其余通过资格检查的请求返回 409。因此网关最后发出的请求不一定成功。网关**必须**只处理最后一次请求的应答，若为 409，用新的 `id` 重试。

- 上行：`/sys/{pk}/{dn}/thing/sub/register`（QoS1）→ `/sys/{pk}/{dn}/thing/sub/register_reply`

```json
{"id": "t-902", "version": "1.0", "params": [{"productKey": "k9SubProd01", "deviceName": "sensor-0043"}]}
```

```json
{"id": "t-902", "code": 200, "msg": "success", "data": [{"productKey": "k9SubProd01", "deviceName": "sensor-0043", "deviceSecret": "<32 位设备密钥>"}]}
```

- 子设备产品必须开启动态注册，注册资格同 2.6 节。网关连接已认证，因此不再需要 `productSecret` 签名、`et` 与 `n`。产品限速按子设备数计算，不按来源 IP 限速，超限返回 6602。
- 每条请求 1～50 个子设备，整批成功或整批失败。注册成功后平台自动建立子设备与本网关的拓扑关系。任何一台失败时，应答的 `code` 为请求次序中第一个失败项的码，已有子设备的密钥与拓扑关系不变。
- 对尚未激活的子设备重复注册成功后会生成新密钥并使旧密钥失效。没有收到应答时**必须**用新的 `id` 重新注册，收到多次应答时以最后一次请求的应答为准。平台收到 30 秒之后才得到处理的注册请求不执行、不应答，已有密钥不变。
- 注册更换密钥时平台不发送 `credential_reset` 通知，网关从应答取得新密钥。

| code | 场景 |
|---|---|
| 403、460、413、429 | 同 9.2 节 |
| 6600 | 产品不属于同一租户、节点类型不是「子设备」、未开启动态注册，或预注册模式下子设备不存在 |
| 6601 | 子设备已激活（曾经上线或当前在线） |
| 6602 | 超过产品的注册限速 |
| 6901 | 子设备已禁用 |
| 6900 | 自动创建的子设备超出产品或租户的设备数配额 |
| 6202 | 子设备已与其他网关存在拓扑关系，不改挂 |
| 6205 | 超过本网关的子设备数上限 |
| 409 | 子设备已有更晚的注册、拓扑请求或变更，或存在同刻注册或挂载冲突，不更换密钥。网关用新的 `id` 重新注册 |

### 9.4 子设备上下线

| 操作 | 上行 Topic（QoS1） | `params` |
|---|---|---|
| 上线 | `/ext/session/{pk}/{dn}/combine/login` | 子设备签名对象 |
| 下线 | `/ext/session/{pk}/{dn}/combine/logout` | `{"productKey","deviceName"}` |
| 批量上线 | `/ext/session/{pk}/{dn}/combine/batch_login` | `{"deviceList": [子设备签名对象]}`，最多 50 个 |
| 批量下线 | `/ext/session/{pk}/{dn}/combine/batch_logout` | `{"deviceList": [{"productKey","deviceName"}]}`，最多 50 个 |

应答 Topic 为请求 Topic 加 `_reply`。单个上线与批量上线的报文：

```json
{"id": "s-903", "version": "1.0", "params": {"productKey": "k9SubProd01", "deviceName": "sensor-0042", "clientId": "k9SubProd01.sensor-0042", "v": "1", "et": 1893456000, "m": "hmacsha256", "s": "07e2d4fb23ead571743a90965362f84a08d716f7c78f87f9ed779bd61a08adc6"}}
```

```json
{"id": "s-903", "code": 200, "msg": "success", "data": {"productKey": "k9SubProd01", "deviceName": "sensor-0042"}}
```

```json
{"id": "s-904", "code": 200, "msg": "success", "data": [{"productKey": "k9SubProd01", "deviceName": "sensor-0042", "code": 200, "msg": "success"}, {"productKey": "k9SubProd01", "deviceName": "sensor-0043", "code": 6202, "msg": "not attached to this gateway"}]}
```

- 单个上下线的应答 `data` 为 `{"productKey","deviceName"}`，结果写在顶层 `code`。
- 批量操作允许部分成功：应答 `code=200`，`data` 为逐个结果 `[{"productKey","deviceName","code","msg"}]`。报文本身不合法、超过大小或触发网关级限流时，顶层 `code` 不为 200 且没有逐个结果。

| code | 场景 |
|---|---|
| 200 | 成功。子设备已在本连接登录且平台侧的设备信息没有变化时，重复登录也返回 200，不产生新的上下线 |
| 400、460、413 | 报文不是合法 JSON 或缺少 `id`；成员为空、字段缺失或同一子设备出现两次；超过 50 个或 64 KB |
| 6206、6200、6201、6202、6204 | 登录时依次为：产品不允许挂载、子设备不存在、签名错误、与本网关不存在拓扑关系、已禁用。登录已禁用的子设备不返回 6901 |
| 6203 | 下线时子设备没有在本连接登录 |
| 403 | 子设备已被拉黑 |
| 429 | 未应答的请求超过 32 条、同一子设备登录过于频繁、登录失败过多，或租户登录过于频繁（11.6 节） |
| 501 | 平台未启用子设备接入，网关在本次连接内不再登录 |
| 503 | 平台过载、依赖不可用，或未能在时限内完成 |

- 平台按收到的次序逐条处理同一连接的 `combine` 请求。网关**应**等上一条应答后再发下一条，同时未应答的请求最多 32 条，超出返回 429。
- 收到 429、503 或等待应答超过 10 秒时，网关按 4.8 节退避，用新的 `id` 重发。
- 平台侧信息有变化（例如重新挂载）后再次登录时，平台结束旧会话并建立新会话，旧会话的下线原因为 `gateway_offline`。
- 平台校验子设备签名、拓扑关系与子设备状态，登记会话之后才应答，因此收到 200 后可以立即代理发布。网关**应**先完成 `combine/login`，再订阅该子设备的 Topic、恢复上报；收到登出应答后再停止使用该子设备的 Topic。
- 同一子设备在另一个网关登录时，原网关上的子设备会话被踢下线（原因 `session_taken_over`）。

**子设备登录与网关下线级联**

```mermaid
sequenceDiagram
  autonumber
  participant G as 网关
  participant P as 平台
  G->>P: combine/login（子设备签名）
  P->>P: 核对产品、签名、拓扑关系与启用状态
  P->>P: 登记子设备会话
  P-->>G: combine/login_reply code=200
  P->>P: 子设备上线
  Note over G,P: 之后网关断开连接
  G--xP: 连接断开或心跳超时
  loop 该连接上登录的每个子设备
    P->>P: 结束会话，原因 gateway_offline，开始离线防抖
  end
```

### 9.5 代理上报与下行

- 子设备登录后，网关直接使用子设备自己的系统 Topic 收发消息，例如发布 `/sys/{subPk}/{subDn}/thing/property/post`、订阅 `/sys/{subPk}/{subDn}/thing/service/+`（服务 Topic 与 `_reply` 同级，订阅 `/sys/{subPk}/{subDn}/#` 更简单）。
- 报文格式、应答与错误码与直连设备完全相同。子设备未登录时的拒绝方式见 3.4 节。
- 发往子设备的下行投递到网关连接；子设备未登录时，按离线处理（进入离线队列或立即失败）；生命周期通知按 9.8 节投递，不要求子设备已登录。
- 子设备的 OTA（`/ota/device/inform|progress|upgrade/{subPk}/{subDn}`）、影子、配置、Job 同样使用子设备自己的 Topic，由网关转交；允许的 Topic 以 3.4 节「网关代理子设备」表为准。子设备不使用 NTP、`/ext/register` 与 `/ext/session` Topic。
- 子设备的上行合计占用网关连接的上行限额，下行除每个子设备自己的限额外，另受网关连接合计限额约束（11.6 节）。

### 9.6 网关打包上报

网关把自身与多个子设备的数据打包为一条报文，减少报文数量。

- 上行：`/sys/{pk}/{dn}/thing/pack/post`（QoS1）→ `/sys/{pk}/{dn}/thing/pack/post_reply`

```json
{
  "id": "p-801",
  "version": "1.0",
  "ts": 1731045600000,
  "params": {
    "properties": {"cpuUsage": [{"value": 37.5, "time": 1731045600000}]},
    "events": {},
    "subDevices": [
      {
        "identity": {"productKey": "k9SubProd01", "deviceName": "sensor-0042"},
        "properties": {"pressure": [{"value": 101.3, "time": 1731045600000}]},
        "events": {"leak": [{"value": {"level": 2}, "time": 1731045590000}]}
      }
    ]
  }
}
```

```json
{"id": "p-801", "code": 200, "msg": "success", "data": {"dropped": []}}
```

- `subDevices` 中的子设备**必须**已通过本连接登录，否则整条返回 6203。不存在或没有拓扑关系返回 6202，已禁用返回 6204。`subDevices` 中不能写网关自身，否则返回 6202，网关的数据放在 `params` 顶层。
- 每个数据点**必须**带 `value` 与 `time`。缺少 `identity`、`value` 或 `time`，或同一子设备出现两次时返回 460，与校验模式无关。超过 4.7 节的子设备数或数据点数返回 413。
- 报文发出后网关连接已断开的，平台按拓扑关系接受已提交的报文，不因子设备会话随连接清除而拒绝。
- 平台把报文拆分为网关与各子设备的数据，网关自身在前，子设备按数组次序；每个身份的属性按 `time` 分组，事件在属性之后。同一身份的同一标识符在时间修正后 `time` 相同时，只保留数组中靠后的一个。规则同 5.6 节。
- 整条报文要么全部写入，要么全部不写。数据点按所属产品的物模型与校验模式处理，规则与错误码同 5.7 节。宽松校验丢弃的数据点列入 `data.dropped`：网关自身写作 `{identifier}@{time}`，子设备写作 `{subDevices 下标}/{identifier}@{time}`，下标从 0 开始，`time` 超过 29 字节时截断。
- 数据格式为透传的子设备也可以出现在本报文中，平台直接按物模型校验，不调用解析脚本。
- 平台按拆分后的数据量限速（11.6 节），超出时返回 429；依赖暂时不可用时返回 503。两种情况都没有写入任何数据，设备退避后用同一 `id` 重发。
- 与 `history/post` 的区别：`pack/post` 是实时数据（按 4.6 节判定迟到），要求子设备在线。

### 9.7 子设备下线原因

| 原因 | 触发 |
|---|---|
| `sub_logout` | 网关发送 `combine/logout` 或 `combine/batch_logout` |
| `gateway_offline` | 网关连接断开或心跳超时，级联下线；子设备经同一网关的新连接重新登录时，旧会话也记此原因 |
| `session_taken_over` | 子设备在其他网关登录 |
| `kicked` | 管理员断开该子设备的会话，网关连接保持 |
| `topo_removed` | 拓扑关系被删除 |
| `disabled` | 子设备被禁用 |
| `credential_reset` | 子设备密钥被重置（平台按 9.8 节通知网关） |
| `deleted` | 子设备被删除 |

- 原因的取值约束同 11.7 节（小写字母、数字与下划线，不超过 32 字节）。
- `gateway_offline` 按子设备产品的离线防抖处理：网关在防抖期内重连并重新 `combine/login` 时，不产出子设备的离线事件。其余原因立即判定离线（14.5 节）。
- 网关重连后重新登录全部子设备需要数秒。子设备多于 500 台时，**应**把子设备产品的离线防抖设为 30 秒，避免每次重连都产生离线事件。

### 9.8 生命周期通知

平台在子设备被禁用、启用、重置密钥或删除时通知其网关（直连设备被禁用、重置密钥或删除时直接踢线，见 11.7 节，不发送通知）：

- 下行：`/sys/{subPk}/{subDn}/thing/disable`、`…/thing/enable`、`…/thing/credential_reset`、`…/thing/delete`（QoS1），`params` 为 `{}`，不需要应答。禁用、启用、删除时网关另收到 9.2 节的 `topo/change`，在同一连接上先收到本节通知，再收到 `topo/change`。两者内容一致，网关处理其中一条即可。
- 投递目标是变更发生时与该子设备存在拓扑关系的网关连接，不要求子设备已登录：禁用、重置密钥、删除时平台先注销子设备会话（9.7 节），通知随后送达。网关须按 3.4 节订阅该子设备的下行 Topic。网关不在线时通知不补发。没有拓扑关系的子设备不发送通知。
- 同一通知可能重复送达，`id` 相同，网关按 `id` 去重。
- 网关收到 `disable` 后**应**停止为该子设备上报，收到 `enable` 后可以重新执行 `combine/login`，收到 `delete` 后**应**删除本地的子设备配置与凭据。
- 网关收到 `credential_reset` 后**应**丢弃该子设备的旧密钥，停止为它代理上报，取得新密钥后再执行 `combine/login`。平台不经本协议向网关下发新密钥，新密钥由用户在平台重置时获得（2.1 节）并交给网关。网关错过通知时，用旧密钥执行 `combine/login` 返回 6201，代理上报按 3.4 节的「子设备未登录」拒绝。

## 10. 广播、自定义 Topic 与透传

### 10.1 广播

- Topic：`/broadcast/{pk}/{path}`，`{path}` 为 1～5 级，每级 `^[A-Za-z0-9_-]{1,64}$`，总长（含层级间的 `/`）不超过 150 字节，保证整个 Topic 不超过 256 字节（3.1 节）；command 在发起广播时校验，超限返回 `INVALID_ARGUMENT`。
- 由 command 的广播接口发起，投递给该产品下**当前在线且已订阅**匹配 Topic 的全部设备；离线设备不补发，设备不应答。
- 报文内容由业务自定义，平台不校验；默认 QoS0，可选 QoS1。QoS1 广播的 PUBACK 只完成 MQTT 流程，不作为「已送达」回执，平台只统计各接入节点写出的连接数。
- 限速：每个产品默认每秒 1 次广播。

**产品广播**

```mermaid
sequenceDiagram
  autonumber
  participant A as 调用方
  participant M as command
  participant C1 as connector 节点 1
  participant C2 as connector 节点 2
  participant D as 在线设备
  A->>M: Broadcast（pk、path、报文）
  par 扇出到全部接入节点
    M->>C1: iot.down.{node}（CUSTOM，device_id 为空）
  and
    M->>C2: iot.down.{node}（CUSTOM，device_id 为空）
  end
  C1->>D: PUBLISH /broadcast/{pk}/{path}（本节点匹配的订阅者）
  C2->>D: PUBLISH /broadcast/{pk}/{path}（本节点匹配的订阅者）
```

### 10.2 自定义 Topic

- Topic 类的定义见 3.3 节。设备向有 `pub` 权限的 Topic 发布任意格式的报文（JSON、文本或二进制）。
- processor 不做物模型校验，产出 `raw` 类事件（携带原始报文与 Topic），供规则引擎转发或联动；数据不写入属性时序表。
- Topic 类绑定了解析脚本时，processor 调用 script-runner 中的 `transformPayload(topic, bytes)` 把报文转换为 JSON 对象，转换结果随事件一起发布；脚本失败时事件携带错误码 6801 / 6802，原始报文保留。
- 平台向设备的自定义下行由 command 发起（`DOWNLINK_KIND_CUSTOM`），Topic 必须是该设备有 `sub` 权限的 Topic。
- 设备之间不能直接通信：设备上行不在 broker 内路由给任何订阅者（3.4 节），自定义 Topic 也不例外；需要 M2M 时，使用规则引擎的「回写设备 Topic」动作，由平台经 `DOWNLINK_KIND_CUSTOM` 下发。

### 10.3 透传（raw）

产品的数据格式设为「透传 / 自定义」时，设备用二进制报文表达物模型语义，由租户的解析脚本完成编解码（ADR-0012，脚本只在 script-runner 中执行）。

| Topic | 方向 | 内容 |
|---|---|---|
| `S/thing/model/up_raw` | 上行 | 设备的二进制上行报文 |
| `S/thing/model/up_raw_reply` | 下行 | 平台应答经脚本编码后的二进制 |
| `S/thing/model/down_raw` | 下行 | 平台下行请求（属性设置、服务调用等）经脚本编码后的二进制 |
| `S/thing/model/down_raw_reply` | 上行 | 设备对下行请求的二进制应答 |

解析脚本（JavaScript）有两个入口函数：

```javascript
// 设备二进制 → 标准 JSON 报文（4.1 / 4.2 节结构，必须包含 method，应答需包含 id 与 code）
function rawDataToProtocol(bytes) { /* 返回对象或对象数组 */ }

// 标准 JSON 报文 → 设备二进制
function protocolToRawData(json) { /* 返回字节数组 */ }
```

- 运行环境：`bytes` 为 `Uint8Array`，`json` 为对象；`protocolToRawData` 返回 `Uint8Array`、`ArrayBuffer` 或元素为 0～255 整数的数组。每条报文使用新的运行环境，全局变量不保留；时区为 UTC；不支持 `async` 入口函数与模块加载。可用的内建函数见 [script 设计](../design/script.md) §5.2、§5.3。
- 可以只实现需要的函数。没有实现 `protocolToRawData` 时，平台应答改用 JSON，`code` 保留处理结果。
- `rawDataToProtocol` 的输出按 `method` 分派，等同于设备在对应 Topic 上发送了该 JSON 报文（例如 `thing.property.post`、`thing.event.{eid}.post`、`thing.service.{sid}` 的应答），之后的校验、存储、应答完全相同。
- 输出中全部消息合计超过 500 个数据点（4.7 节）时，整条报文返回 413，不写入任何数据。
- 未超过总点数时，5.1、5.3、5.6 节的 8,192 展开字段上限逐个 `thing.property.post`、`thing.property.get` 应答与 `thing.batch.post` 元素判定。超限的请求元素整体失败（413），超限的 `thing.property.get` 应答保留 `REPLY`、丢弃派生属性并留下异常追踪，其他元素照常处理。平台按 `sys.ack` 汇总需要应答的请求，统一应答时取其中第一个非 200 的码，全部成功则为 200；`thing.property.get` 应答元素不参与请求应答码汇总。收到 413 不能据此认定整个透传数组都未写入。
- `thing.history.post` 与 `thing.pack.post` 不支持透传形式，脚本输出这两种消息时返回 501。透传产品的设备与网关直接用 JSON 发布 `history/post`、`pack/post`。
- 平台需要应答时，用 `protocolToRawData` 把应答编码后发往 `up_raw_reply`。
- 执行限制：单次 50 ms（含脚本顶层代码与结果序列化）、输出 256 KB、源码 128 KB、源码编译 100 ms；超时返回 6802，异常返回 6801，未配置脚本返回 6800。这些错误应答无法经脚本编码，以 JSON 发往 `up_raw_reply`，格式为 `{"id":"","code":6801,"msg":"…"}`：没有解码出的报文，`id` 按 4.2 节填空字符串；也无从判断 `sys.ack`，因此一律发送。
- 平台已处理、但应答经脚本编码失败时，同样改用 JSON 应答，`code` 保留处理结果（例如 200），`id` 取解码输出中第一个带 `id` 的请求元素。
- 非物模型类的 Topic（OTA、NTP、拓扑、影子等）在透传产品中仍使用 JSON。

**透传上行与下行**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector
  participant P as processor
  participant R as script-runner
  participant M as command
  D->>C: thing/model/up_raw（二进制）
  C->>P: UPLINK
  P->>R: rawDataToProtocol
  R-->>P: 标准 JSON（如 thing.property.post）
  P->>P: 按 method 分派，物模型校验与标准化
  P->>R: protocolToRawData（应答）
  R-->>P: 二进制应答
  P-->>D: thing/model/up_raw_reply（经 connector）
  Note over M,R: 平台下行时由 command 调用 script-runner 编码
  M->>R: protocolToRawData（属性设置请求）
  R-->>M: 二进制报文
  M->>C: iot.down.{node}（RAW）
  C->>D: thing/model/down_raw（二进制）
  D->>C: thing/model/down_raw_reply（二进制）
  C->>P: UPLINK
  P->>R: rawDataToProtocol
  R-->>P: 标准应答 JSON
  P->>M: DeviceEvent（type=REPLY）
```

## 11. 连接管理：在线判定、限流与踢线

### 11.1 在线判定

| 接入方式 | 上线 | 保活 | 下线 |
|---|---|---|---|
| MQTT | CONNACK 成功 | 心跳（11.2 节） | DISCONNECT、连接断开、心跳超时、被踢 |
| HTTP | 换取令牌成功或携带有效令牌的请求 | 任意有效请求或 `POST /v1/ping` | 超过产品心跳周期（默认 300 秒）无请求 |
| CoAP | `/auth` 成功或 DTLS-PSK 会话建立 | 任意有效请求或 CoAP Ping（空 CON 报文） | 超过产品心跳周期无请求 |
| LwM2M | Register | Update | De-register 或超过 lifetime 未 Update；队列模式见 13.3 节 |
| 子设备 | `combine/login` | 随网关连接 | `combine/logout`、网关下线等（9.7 节） |

- 每次上线由会话注册表生成单调递增的 `epoch`，所有状态事件携带 epoch；消费者按 epoch 丢弃乱序的旧状态（总体设计 §5.8）。
- 设备生命周期状态（未激活 / 在线 / 离线 / 休眠 / 禁用）由 device 服务维护，见总体设计 §5.1。

### 11.2 心跳

- MQTT Keep Alive 取 30～1200 秒，推荐 60 秒。平台在 1.5 倍 Keep Alive 内未收到任何报文即判定心跳超时并断开（MQTT 5 原因码 0x8D）。
- 越界处理：MQTT 5 由平台在 CONNACK 中返回 Server Keep Alive（小于 30 取 30，0 或大于 1200 取 1200）；MQTT 3.1.1 无法通告，平台按同样的规则截断后判定超时，设备**必须**遵守上述范围。
- 有业务报文时不需要额外发送 PINGREQ。

### 11.3 遗嘱

- 设备可以在 CONNECT 中设置遗嘱，遗嘱 Topic 必须是设备有发布权限的 Topic（通常为 `S/thing/event/{eid}/post` 或自定义 Topic），否则拒绝连接（MQTT 5 0x87 / 3.1.1 0x05）。
- 遗嘱只在**异常断开**时发布：心跳超时、网络中断、协议错误。正常 DISCONNECT、被踢、会话被接管、节点摘流不发布遗嘱。
- 遗嘱转为一条普通上行（`kind=PUBLISH`，属性 `mqtt.will=1`），先于该连接的 DISCONNECT 信封发出，之后按 Topic 正常处理（事件 Topic 走物模型校验）。
- 遗嘱的 retain 标志：平台不支持 retained 消息（2.3 节 Retain Available=0），设备**必须**把 Will Retain 置 0。
  - MQTT 5：Will Retain=1 时拒绝连接，CONNACK 0x9A（Retain not supported），符合 [MQTT-3.2.2-13]。这是 mochi v2.7.9 `validateConnect` 的原生行为（`Will.Retain && RetainAvailable == 0` 返回 `packets.ErrRetainNotSupported`）。
  - MQTT 3.1.1：协议无法通告「不支持 retain」，也没有对应的返回码；mochi 的 `validateConnect` 不区分协议版本，且 `V5CodesToV3` 没有 0x9A 的映射，会向 3.1.1 设备写出非法返回码 0x9A。因此 connector **必须**在 `OnPacketRead` 钩子中（该钩子在 CONNECT 解码后、`ParseConnect` 与 `validateConnect` 之前执行）对 `ProtocolVersion < 5` 的 CONNECT 把 `Connect.WillRetain` 清为 false，按 retain=0 接受连接，并在连接日志中记录。
- MQTT 5 的 Will Delay Interval 被忽略（平台以离线防抖代替）。

### 11.4 离线防抖

网络抖动会导致设备短时间内断开又重连。平台按产品配置的「离线防抖」时长（默认 5 秒，0～300 秒）延迟判定离线：

- 收到断开后不立即产出离线事件，而是启动防抖定时器（由 scheduler 托管）。
- 防抖期内出现 epoch 更大的上线，则取消离线判定：只产出新的上线事件（携带新 epoch、节点与地址），不产出离线事件。
- 防抖期满仍未重新上线，产出离线事件，`reason` 为断开原因。
- 被禁用、被删除、租户停用导致的断开不防抖，立即判定离线。

**设备连接状态（含防抖）**

```mermaid
stateDiagram-v2
  [*] --> 离线
  离线 --> 在线: 认证成功（epoch 增大）
  在线 --> 防抖中: 断开或心跳超时
  防抖中 --> 在线: 防抖期内重新上线（更大的 epoch）
  防抖中 --> 离线: 防抖期满，产出离线事件
  在线 --> 离线: 禁用或删除（不防抖）
  在线 --> 在线: 会话被新连接接管（更大的 epoch）
  在线 --> 休眠: LwM2M 队列模式唤醒窗口结束（SLEEP，epoch 不变）
  休眠 --> 在线: Update 或上行报文（唤醒，epoch 增大）
  休眠 --> 离线: 超过 lifetime 未 Update
```

**断开与防抖时序**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector
  participant P as processor
  participant S as scheduler
  D--xC: 网络中断
  C->>C: 1.5 倍 Keep Alive 后判定超时
  C->>P: UPLINK（kind=DISCONNECT，reason=keepalive_timeout，epoch=7）
  P->>S: Schedule（离线防抖 5s，epoch=7）
  alt 防抖期内重连
    D->>C: CONNECT
    C->>P: UPLINK（kind=CONNECT，epoch=8）
    P->>S: Cancel（epoch=7 的防抖）
    P->>P: 产出 ONLINE（epoch=8）
  else 防抖期满
    S->>P: 防抖到期
    P->>P: 产出 OFFLINE（epoch=7，keepalive_timeout）
  end
```

### 11.5 会话语义与离线补发

- 会话不跨连接、不跨节点保持（clean start，总体设计 §5.7）；设备每次连接后重新订阅。
- 设备离线期间的指令进入 command 的离线队列（`iot:cq:*`，带 TTL 与长度上限，超限按产品配置的覆盖策略丢弃最旧或拒绝最新）。
- 设备上线后，command 在消费到该设备的上线状态事件（`DeviceEvent` 类型 `STATUS`，ONLINE）后延迟「补发延迟」（默认 5 秒）开始补发，按指令创建顺序限速（默认每设备每秒 5 条）。补发前核对会话：设备已再次离线或 `epoch` 已变化时放弃本轮，等待新会话重新开始。
- 平台**不**感知设备何时完成订阅：订阅状态不进入事件契约（14.6 节），也不从 `/sys/{pk}/{dn}/#` 等通配订阅推断「已覆盖某个 Topic」。connector 只在投递时按本节点的订阅树判定是否有匹配的订阅，没有则回执 `NOT_SUBSCRIBED`。
- 投递回执为 `NOT_SUBSCRIBED` 的指令留在队列中，在本次会话内按 5、10、20、40 秒退避重试，之后每 60 秒重试一次（同一租户等待重试的指令过多时，平台限速会使间隔变长），直到指令过期、设备下线或投递成功；设备下次上线时重新开始补发。
- 投递回执为 `NO_SESSION` 的指令（设备已离线、已休眠，或 HTTP 设备当前没有挂起的长轮询）**不算失败**，留在（或放回）离线队列，等待下一个补发触发点；在指令过期前都不会丢弃。
- 写出结果未知的服务调用不补发（4.9 节），也不阻塞同一设备后面的指令。
- 同步服务调用和属性获取不进离线队列。
- 平台通知（P4 设计）不进离线队列，设备上线后按各自的规则补齐：影子见 6.3 节，升级与 Job 通知见 8.2、8.6 节，远程配置在推送任务结束之前由任务在设备上线约 5 秒后下发或重发（7.1 节）。推送任务之外的配置变化由设备用 `config/get` 取得。拓扑变更与生命周期通知不补发，由设备用 `topo/get` 取得最新状态（9.2 节）。

**下行排队位置**：所有接入协议的待投递下行**只**在 command 的离线队列中排队；connector 不在本地缓存下行，也不为休眠设备暂存报文。connector 收到无法立即写出的 `DownlinkMessage` 时，一律回执 `NO_SESSION`（或 `NOT_SUBSCRIBED`），由 command 保留在队列中。

**补发触发点**

| 接入方式 | 触发点 | 说明 |
|---|---|---|
| MQTT、CoAP（Observe）、子设备 | 上线状态事件（`STATUS`，`ONLINE`） | 延迟「补发延迟」（默认 5 秒）开始，留出订阅时间 |
| LwM2M 队列模式 | 唤醒产生的上线状态事件（13.3 节：唤醒时 connector 发送带新 epoch 的 `CONNECT` 信封） | 补发延迟为 0：LwM2M 没有订阅步骤，且唤醒窗口只有约 93 秒 |
| HTTP | 每次长轮询 `GET /v1/down` | connector 先向 command 拉取队列中的指令（13.1 节）；HTTP 设备不依赖上线状态事件补发 |

### 11.6 限流与配额

| 维度 | 默认值 | 超限行为 |
|---|---|---|
| 单设备上行消息速率 | 30 条/秒，突发 60 | MQTT 5：QoS1 回 PUBACK 0x97、QoS2 回 PUBREC 0x97，报文不写入，设备按 4.8 节在应用层退避重发；QoS0 丢弃。MQTT 3.1.1：QoS1/2 断开连接（`reason=rate_limited`），设备退避重连后在应用层重发；QoS0 丢弃。HTTP / CoAP：429 / 4.29 |
| 单设备上行字节速率 | 256 KB/秒 | 同上 |
| 网关上行（含子设备代理） | 500 条/秒、2 MB/秒（QoS1 下受单连接在途上限 256 与 PubAck 往返的约束，见 4.8 节；网关应使用 `pack/post`、`batch/post` 合并上报） | 同上 |
| 单设备下行速率 | 50 条/秒 | 超出的下行暂不投递（回执 `RATE_LIMITED`），由平台延后重试 |
| 单设备连接频率 | 每分钟 10 次 | CONNACK 0x9F（3.1.1 为 0x03），并在 60 秒内拒绝该设备的连接 |
| 来源 IP / 租户连接速率 | 按部署配置的令牌桶 | CONNACK 0x9F（3.1.1 为 0x03） |

以下限额随各能力启用，属于 P4 设计。设备收到 429 时按 4.8 节退避后重发：

| 维度 | 默认值 | 超限行为 |
|---|---|---|
| 租户在线连接数 | 按套餐，只计直连设备与网关，子设备与动态注册连接不计 | CONNACK 0x97（3.1.1 为 0x03）。已在线的设备重新连接时不受限制 |
| 租户日消息配额 | 按套餐，UTC 零点重置 | 应答 6900，报文不写入；连接保持，PUBACK 照常返回 |
| 动态注册 | 每产品 10 次/秒、突发 50；每来源 IP 5 次/分钟 | 6602（2.6 节） |
| JITP | 每个租户 CA 50 次/秒 | CONNACK 0x9F（3.1.1 为 0x03） |
| 网关连接的下行速率 | 合计 500 条/秒，其中每个子设备仍为 50 条/秒 | 超出的下行由平台延后重试 |
| 子设备登录 | 每个子设备每分钟 10 次；同一网关连接 60 秒内登录失败 300 次后不再受理登录；租户建立会话的速率按部署配置 | 逐个结果为 429 |
| 拓扑管理与子设备注册 | 每网关合计 5 次/秒，突发 40 次 | 应答 429 |
| 影子 `report`、`delete` | 每设备 1 次/秒，突发 20 次 | 应答 429 |
| 标签上报与删除 | 每设备合计 10 次/分钟，突发 20 次 | 应答 429 |
| 文件上传的 `init` | 每设备 6 次/分钟，突发 10 次 | 应答 429 |
| 证书轮换 | 同一张证书 60 秒内只接受一个新密钥；另按租户限制签发速率 | 应答 429 |
| 历史补传（`history/post`） | 平台 8000、租户 2000 折算点/秒，允许短时突发 | 应答 429，报文不写入 |
| 网关打包（`pack/post`） | 平台 40000、租户 10000 折算点/秒，允许短时突发 | 同上 |
| 设备日志（`log/post`） | 平台 307、租户 64 KB/秒，允许短时突发 | 同上 |
| 文件分片与上传请求（`file/download`、`file/upload/request`） | 平台 82、租户 20 KB/秒（按请求字节，每条至少计 1 KB），允许短时突发；分片下载另有总速率限制 | 应答 429 |
| 版本上报（`/ota/device/inform`） | 平台 32、租户 16 KB/秒（每条至少计 1 KB），允许设备集中重连的突发 | 丢弃，设备下次上线时重报 |
| 其他设备请求（影子、配置、标签、拓扑与子设备注册、OTA 进度与查询、Job、证书） | 平台 91、租户 32 KB/秒（每条至少计 1 KB），允许设备集中重连的突发 | 应答 429；OTA 进度没有应答，直接丢弃 |

- 1 折算点为 56 字节的平台存储量。标识符与取值较短时，补传的一个数据点约计 1 点；事件，以及打包中的每个身份、每个采样时间，另计约 13 点。设备**应**在一条报文中合并同一身份的多个数据点。
- 平台自身的依赖故障也可能使历史补传与设备日志返回 503，处理方式与 429 相同。
- 日消息配额按设备发布的报文条数计算，一条报文计 1，与其中的数据点数无关。用尽后，属性、事件、批量、历史补传、打包、透传上行与设备日志不写入，应答 6900；`sys.ack` 为 0 的上报与自定义 Topic 没有应答，平台直接丢弃。指令应答、NTP 与其他设备请求（影子、配置、OTA、Job、证书等）照常处理，但仍计入条数。用 `up_raw` 夹带的指令应答随透传上行一起被拒绝，用 `down_raw_reply` 发送的不受影响。透传上行的 6900 以 JSON 发往 `up_raw_reply`，格式同 10.3 节。
- 设备收到 6900 后**不应**原样重发，**应**降低上报频率或在本地缓存，UTC 零点之后或平台调整限额之后恢复。平台按多个处理节点的累计判断，用尽前后短时间内可能有少量报文仍被接受。

以下规则适用于上面两张表：

- 单设备连接频率只统计签名（或证书）校验通过的连接。校验失败的连接按（ClientId，来源 IP）另行计数，同样每分钟 10 次，超限只拒绝该来源，避免用错误口令使合法设备被限制。
- 持续超限：同一连接在 60 秒滑动窗口内被上行限流拒绝（含丢弃的 QoS0）累计超过 100 条时，平台断开连接（MQTT 5 原因码 0x96，3.1.1 直接关闭），并在 60 秒内拒绝其重连（CONNACK 0x9F / 0x03）。按条数累计而不是按「连续超限时长」判定，设备即使间歇发送也会被识别。
- 0x96（Message rate too high）只用于 DISCONNECT；PUBACK / PUBREC 不使用 0x96（MQTT 5 规范不允许），单条超限一律用 0x97（Quota exceeded）。
- 限流与配额的计数、拒绝都计入指标与连接日志，平台在租户维度告警。

### 11.7 踢线与断开原因

平台主动断开连接时，MQTT 5 发送带原因码的 DISCONNECT，MQTT 3.1.1 直接关闭 TCP 连接。

| 场景 | MQTT 5 原因码 | `ConnectivityChange.reason` | 是否防抖 | 设备侧处理 |
|---|---|---|---|---|
| 设备正常断开 | —（设备发 0x00） | `disconnect` | 是 | — |
| 心跳超时 | 0x8D | `keepalive_timeout` | 是 | 立即重连 |
| 网络中断 | — | `connection_lost` | 是 | 退避重连 |
| 同一设备在其他连接上线 | 0x8E | `session_taken_over` | 否（新连接已上线） | 检查是否有重复设备，**不应**自动抢占重连 |
| 管理员踢线、密钥重置 | 0x98 | `kicked` / `credential_reset` | 否 | 退避重连（密钥重置后需用新密钥） |
| 设备禁用或删除 | 0x98 | `disabled` / `deleted` | 否 | 长退避，之后认证将返回 0x87（禁用）或 0x86（已删除） |
| 租户停用 | 0x98 | `tenant_suspended` | 否 | 长退避 |
| 认证所用的设备证书被吊销，或签发它的租户 CA 被删除、不再允许该产品（2.7.2 节，P4 设计）。只断开以该证书认证的连接 | 0x98 | `certificate_revoked` | 否 | 更换证书后再重连；更换之前认证返回 0x87 或 TLS 握手失败（2.10 节），按长退避处理 |
| 持续超限 | 0x96 | `rate_limited` | 否 | 退避 ≥ 60 秒 |
| MQTT 3.1.1 的 QoS1 / QoS2 上行被限流（4.8 节） | —（3.1.1 直接关闭） | `rate_limited` | 否 | 退避重连后在应用层重发未确认报文 |
| MQTT 3.1.1 的 QoS1 / QoS2 上行报文无法写入 JetStream（4.8 节；MQTT 5 以 PUBACK / PUBREC 0x83 表达，不断开） | —（3.1.1 直接关闭） | `uplink_unavailable` | 是 | 退避重连后在应用层重发未确认报文 |
| 上线事件（`CONNECT` 信封）在提交时限内无法写入 JetStream（CONNACK 已写出） | 0x89（3.1.1 直接关闭） | `uplink_unavailable` | 是 | 退避重连（11.8 节，0x89 至少等待 30 秒） |
| ACL 违规过多、协议错误、MQTT 3.1.1 的 QoS1 / QoS2 发布被 ACL 拒绝 | 0x87 / 0x82 | `protocol_error` | 是 | 修正固件 |
| 报文过大 | 0x95 | `protocol_error` | 是 | 修正固件 |
| 节点摘流（滚动升级、缩容） | 0x8B | `node_drain` | 是 | 加随机抖动后重连，由负载均衡分配到其他节点 |
| 节点宕机 | —（连接已断） | `node_down` | 是 | 退避重连 |

- `ConnectivityChange.reason` 只用小写字母、数字与下划线，不超过 32 字节；新增原因（含 9.7 节的子设备原因）须满足同一约束。
- 设备被禁用、重置密钥或删除时：DTLS-PSK 会话与 LwM2M 注册由平台关闭 DTLS 会话并移除注册；网关子设备只注销子设备会话，网关连接保持，网关按 9.7、9.8 节处理。
- 节点宕机时，leader 在节点租约过期后回收该节点的会话并补发离线信封（总体设计 §5.6）。
- 摘流时 connector 分批断开连接（默认每秒不超过节点连接数的 1%），避免重连风暴。

**跨节点踢线（会话接管）**

```mermaid
sequenceDiagram
  autonumber
  participant D2 as 设备（新连接）
  participant B as connector 节点 B
  participant V as Valkey 会话注册表
  participant A as connector 节点 A
  participant D1 as 设备（旧连接）
  D2->>B: CONNECT
  B->>B: 认证
  B->>V: 生成 epoch，Lua CAS 写入新会话
  V-->>B: 旧会话在节点 A
  B->>A: iot.node.{node}.ctl 踢线（新 epoch）
  A->>D1: DISCONNECT 0x8E
  A->>A: 发送 DISCONNECT 信封（旧 epoch，不会覆盖新会话的状态）
  B-->>D2: CONNACK 0x00
```

- 旧会话在同一节点时直接断开，不发送踢线指令。踢线在写出新连接的 CONNACK 之前完成；踢线请求超时（默认 2 秒）不阻塞上线，由旧节点的周期对账兜底断开旧连接。
- 同一设备的多个连接并发上线时，epoch 由会话注册表中的 Lua 脚本生成（取计数加一与时间下限中的较大值，Valkey 数据丢失后仍单调，ADR-0020 落地约定 4）、写入由 Lua CAS 决定：写入失败的较旧连接收到 CONNACK 0x88（3.1.1 为 0x03，2.10 节）；写入成功但随后被更大 epoch 取代的连接收到 DISCONNECT 0x8E。最终只保留 epoch 最大的连接（ADR-0020 实测）。
- 会话注册表不可用时平台拒绝上线：CONNACK 0x88（3.1.1 为 0x03），设备按 11.8 节退避重连；已建立的连接不受影响。
- 旧连接被标记为已取代之后、断开之前，平台不确认它上面的 QoS1 / QoS2 上行（也不写入），也不再向它投递下行。设备**应**把这些未确认的报文在新连接上按 4.8 节重发。

### 11.8 重连与退避（设备侧要求）

- 退避算法：全抖动指数退避，第 n 次重试前等待 `random(0, min(120, 1 × 2^n))` 秒。
- 收到 CONNACK 0x86、0x87、0x8A、0x85、0x84、0x9A（3.1.1 的 0x02、0x04、0x05）等不可重试的原因码时，至少等待 5 分钟再尝试，并在本地记录告警。TLS 握手因客户端证书失败时同样处理。
- 收到 CONNACK 0x88、0x89、0x9F（3.1.1 的 0x03）时，至少等待 30 秒。CONNACK 0x97 表示租户停用、在线连接数已满，或 JITP 创建设备时超出设备数配额，至少等待 5 分钟（2.10 节的长退避）；3.1.1 的 0x03 无法区分这些情况，按至少 30 秒处理。PUBACK / PUBREC 的 0x97 按 4.8 节处理。
- 设备 SDK 内置上述策略（总体设计 §5.7「SDK 内置退避 + 抖动」）。

## 12. 协议版本演进

- **版本号**：协议主版本体现在规范文件名（`device-protocol-v1.md`）与报文 `version` 字段的主版本号；`version` 取 `主版本.次版本`，v1 当前为 `1.0`。
- **兼容变更**（只升次版本，不需要设备改动）：
  - 新增 Topic、`method`、可选字段、`data` 字段；
  - 新增错误码（设备按 4.4 节的区间处理未知码）；
  - 放宽限制（增大上限）；
  - 新增 MQTT 5 用户属性。
- **不兼容变更**（升主版本，新建 `device-protocol-v2.md`）：删除或重命名 Topic、字段，改变字段类型或语义，收紧限制，移除已有签名版本。
- **v1.0 受控例外**：经仓库所有者批准（`batch/post`）和委托评审（`property/post`、`property/get_reply`），在 v1.0 对 5.1、5.3、5.6 节统一增加单条属性事件 8,192 个展开字段上限，避免平台接受上报后规则服务无法消费。旧设备及透传脚本原本可能成功的超限 `property/post` 与 `batch/post` 改为 413，超限 `property/get_reply` 保留指令应答并丢弃派生属性，缺省版本同样适用。本项不另建 v2，不提供旧判定并存期。其余版本演进规则不变。迁移和回退见 [ADR-0078](../adr/0078-batch-field-budget.md)。
- **签名算法演进**：新签名算法以口令中新的 `v` 值引入，与旧值并存，属于兼容变更；旧 `v` 值的下线按不兼容变更处理。
- **并存与淘汰**：
  - 产品级配置「协议版本」决定该产品设备使用的主版本；平台至少同时支持当前与上一个主版本 24 个月。
  - 报文 `version` 的主版本不被平台支持时返回 400；缺省 `version` 按 `1.0` 处理。
  - 废弃的能力在本文标注「已废弃」，保留至少 12 个月，期间按使用量指标通知租户。
- **双方容错**：双方都**必须**忽略未知字段（4.10 节）；平台新增下行通知类 Topic 时，旧设备不订阅或忽略即可。
- **变更流程**：本文的每次修改都通过改动记录完成并在文末「修订记录」登记；不兼容变更还需要写 ADR，并在改动记录中写明迁移方案（[文档规范](../standards/documentation.md) 第 7 节）。

## 13. 多协议映射

各协议在 connector 中归一为与 MQTT 等价的 Topic 与 JSON 报文，写入 `UplinkEnvelope.topic` 与 `payload`，`protocol` 字段标明来源协议。

### 13.1 HTTP

| 能力 | 接口 | 说明 |
|---|---|---|
| 换取令牌 | `POST /v1/auth` | 2.8 节 |
| 动态注册 | `POST /v1/register` | 2.6.1 节，P4 设计 |
| 上行 | `POST /v1/topic{topic}` | 例如 `POST /v1/topic/sys/{pk}/{dn}/thing/property/post`；请求体为该 Topic 的报文（JSON：`application/json`，二进制：`application/octet-stream`） |
| 下行 | `GET /v1/down?wait=30` | 长轮询，`wait` 为 0～60 秒 |
| 保活 | `POST /v1/ping` | 204 |

- 上行在写入 JetStream 后返回（提交点与 MQTT QoS1 相同），响应体为 `{"code":200,"msg":"success","data":{}}`；写入失败返回 503（限流为 429），设备按 4.8 节在应用层重发；物模型校验结果等系统应答（`*_reply`）同样经长轮询获取，但系统应答不进离线队列：没有挂起的长轮询时直接丢弃（回执 `NO_SESSION`），设备按 4.8 节在应用层重发请求，因此需要应答的 HTTP 设备应保持长轮询。
- 长轮询响应：`{"code":200,"data":{"messages":[{"topic":"/sys/{pk}/{dn}/thing/property/post_reply","payload":"<Base64>","qos":0}]}}`，无消息时 `messages` 为空数组。写入 HTTP 响应即视为已投递，不保证送达，可靠性由指令超时与重试保证。
- **长轮询与离线队列**：HTTP 设备的下行只在 command 的离线队列中排队（11.5 节），由长轮询拉取，不依赖上线状态事件补发。connector 处理 `GET /v1/down` 的步骤：
  1. 在会话注册表中把该设备的长轮询节点登记为本节点（epoch 不变，不产生状态事件）。同一设备同时只保留一个长轮询，新的长轮询使旧的立即以空 `messages` 返回。
  2. 调用 command 的内部拉取接口（14.6 节），按指令创建顺序取出该设备未过期的指令，单次最多 50 条；取到则立即返回。**先登记再拉取**，保证在两步之间到达的指令要么被拉取、要么按会话路由推送到本节点，不会两头落空。
  3. 没有待投递指令时挂起最多 `wait` 秒，期间 command 新下发的 `DownlinkMessage` 按会话路由到本节点（`iot.down.{node}`），写入响应后立即返回。
- 拉取或推送的指令写入响应即视为已投递（`WRITTEN`）。没有挂起的长轮询时到达的 `DownlinkMessage`，connector 回执 `NO_SESSION`，指令留在离线队列，由下一次长轮询拉取。因此设备**应**在收到长轮询响应后立即发起下一次长轮询；长期不轮询的设备，其指令在过期前一直留在队列中。
- HTTP 状态码：成功 200；错误按 `code` 映射（400、401、403、404、413、429、500、503，409 与 412 照用；460 与领域码 6xxx 用 400，例外是 6602 用 429）。

**HTTP 上报与长轮询下行**

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant H as connector-http
  participant N as NATS JetStream
  participant P as processor
  participant M as command
  D->>H: POST /v1/topic/sys/{pk}/{dn}/thing/property/post
  H->>N: UPLINK（protocol=HTTP）
  N-->>H: PubAck
  H-->>D: 200 code=200
  D->>H: GET /v1/down?wait=30
  H->>H: 登记长轮询节点（epoch 不变）
  H->>M: 拉取离线队列中的指令
  M-->>H: 无待投递指令
  N->>P: 处理上行
  P->>H: post_reply（iot.down.{node}）
  H-->>D: 200 messages 含 post_reply
  D->>H: GET /v1/down?wait=30（立即发起下一次）
  H->>M: 拉取离线队列中的指令
  M-->>H: 长轮询间隙中入队的属性设置
  H-->>D: 200 messages 含 property/set
```

### 13.2 CoAP

| 能力 | 请求 | 说明 |
|---|---|---|
| 换取令牌 | `POST /auth` | 2.8 节；DTLS-PSK 会话无需令牌 |
| 上行 | `POST /topic/{topic 去掉开头的 /}` | Uri-Path 逐级对应 Topic 层级；令牌放在选项 65001 |
| 下行 | `GET /down`（Observe=0） | 平台以 CON 通知推送下行，设备回 ACK 即为已送达 |
| 保活 | CoAP Ping（空 CON） | — |

- Content-Format：JSON 为 50，二进制为 42。
- 响应码：成功 2.04（上行）/ 2.05（令牌）；错误 4.00、4.01、4.03、4.04、4.13、4.29、5.00、5.03，响应体同样带 `{"code","msg"}`。
- DTLS 1.2 开启 Connection ID（RFC 9146），NAT 重绑定后无需重新握手。

### 13.3 LwM2M

LwM2M 设备在 connector-coap 中按产品的「LwM2M 映射」（product 服务维护）与物模型互转，转换在接入层完成，processor 收到的已是标准 JSON。

| LwM2M 操作 | 统一模型 | 等价 Topic |
|---|---|---|
| Register（`POST /rd?ep={pk}.{dn}&lt=…&lwm2m=1.1&b=U`） | 上线（`kind=CONNECT`） | — |
| Update | 保活；携带对象列表变化时更新设备能力；队列模式下若设备处于休眠，同时视为唤醒（`kind=CONNECT`，新 epoch） | — |
| De-register | 下线（`kind=DISCONNECT`，`reason=disconnect`） | — |
| Observe / 组合 Observe 的 Notify、Send（1.1） | 属性上报 | `S/thing/property/post` |
| Read | 属性获取 | `S/thing/property/get` 及 `get_reply` |
| Write | 属性设置 | `S/thing/property/set` 及 `set_reply` |
| Execute | 服务调用 | `S/thing/service/{sid}` 及 `{sid}_reply` |
| Write-Attributes、Discover、Create、Delete | 管理操作 | 由 command 的 LwM2M 专用指令发起，应答以 `CommandReply` 返回 |
| 对象 5（Firmware Update） | OTA | 写 Package URI（5/0/1）后 Execute Update（5/0/2）；State（5/0/3）与 Update Result（5/0/5）映射为 OTA 进度，升级后版本（3/0/3）映射为版本上报 |

- Endpoint Name **必须**为 `{pk}.{dn}`；安全模式为 PSK（2.9 节）或 X.509（2.7 节），支持 Bootstrap。
- 支持的内容格式：TLV、SenML JSON、SenML CBOR、LwM2M JSON、Text、Opaque。
- 映射关系：对象 / 实例 / 资源路径对应物模型属性或服务，等价 Topic 报文的属性附带 `lwm2m.path`。
- **队列模式**（`b=UQ` 或 1.1 的 `Q` 参数）：设备每次通信后保持唤醒约 93 秒（`MAX_TRANSMIT_WAIT`），之后判定为「休眠」；超过 lifetime 未 Update 判定离线（`reason=lifetime_expired`）。
  - **进入休眠**：唤醒窗口结束时，connector 在会话注册表中把会话标记为休眠，并发送 `kind=SLEEP` 的上行信封（沿用当前 epoch）；processor 产出 `STATUS` 事件，`state=SLEEP`，不防抖。`UPLINK_KIND_SLEEP` 尚未进入 proto，登记在 14.6 节，在 connector-coap 落地时按兼容方式新增。
  - **唤醒**：休眠中的设备发来 Update 或任意上行时，connector 在会话注册表中生成新的 epoch（ADR-0020 落地约定 4），先发送 `kind=CONNECT` 的上行信封（新 epoch，`properties` 带 `lwm2m.wake=1`），再处理该请求；processor 产出 `STATUS` 事件，`state=ONLINE`。唤醒使用新 epoch，是因为同一 epoch 内的 ONLINE 与 SLEEP 事件无法按 epoch 排序（11.1 节）；迟到的旧 epoch 的 SLEEP 事件会被丢弃；同一 epoch 内的状态事件，消费者按 ONLINE < SLEEP < OFFLINE 的先后取最终状态。
  - **休眠期间的下行**：只在 command 的离线队列中排队（11.5 节），connector 不在本地暂存。command 看到设备处于休眠时直接入队；已推送到 connector 的下行回执 `NO_SESSION`，同样留在队列中。
  - **补发**：command 消费到唤醒产生的 `ONLINE` 事件后立即（补发延迟为 0）按指令创建顺序补发，必须在唤醒窗口内完成；窗口内未补发完的指令在下一次唤醒时继续。

**LwM2M 注册、观察与队列模式**

```mermaid
sequenceDiagram
  autonumber
  participant D as LwM2M 设备
  participant L as connector-coap
  participant P as processor
  participant M as command
  D->>L: Register（ep={pk}.{dn}，b=UQ）
  L->>P: UPLINK（kind=CONNECT，protocol=LWM2M）
  L->>D: Observe 映射的资源
  D-->>L: Notify（SenML CBOR）
  L->>L: 按 LwM2M 映射转为 thing.property.post
  L->>P: UPLINK（topic 为 S/thing/property/post）
  Note over D,L: 唤醒窗口结束，设备休眠
  L->>P: UPLINK（kind=SLEEP，epoch=7）
  P->>M: DeviceEvent（STATUS，state=SLEEP）
  M->>M: 属性设置进入离线队列（设备休眠）
  D->>L: Update（唤醒）
  L->>P: UPLINK（kind=CONNECT，epoch=8，lwm2m.wake=1）
  L-->>D: 2.04 Changed（Update 应答）
  P->>M: DeviceEvent（STATUS，state=ONLINE，epoch=8）
  M->>L: 补发属性设置（PROPERTY_SET，补发延迟为 0）
  L->>D: Write（映射的资源）
  D-->>L: 2.04 Changed
  L->>P: UPLINK（set_reply）
```

### 13.4 泛化 TCP / UDP 与云云对接

- **泛化 TCP / UDP**：connector-tcp 按产品配置拆包（分隔符、定长、长度字段、脚本），由租户的 JS 协议插件完成认证（输出 `pk`、`dn` 与签名）和编解码，结果同样归一为等价 Topic 与 JSON 报文（`protocol=TCP` / `UDP`）。
- **云云对接**：第三方平台（CTWing、OneNET 等）通过 HTTP 推送入口送入的数据，由 product 的云云对接适配转换为等价 Topic 报文（`protocol=CLOUD`）。

## 14. 与事件契约的对应关系

本章对应 `api/proto/iot/event/v1/envelope.proto` 与 `device_event.proto` 的当前定义（改动记录 0003，P2 的补充见 0100 与 [P2 数据面共享契约](../design/data-plane.md) §7），供接入层与平台组件的实现者核对，设备侧不需要实现。标注「P4 设计」的条目尚未进入 proto，字段与编号以 [P4 跨服务契约](../design/p4-contracts.md)第 3、7 节为准。

### 14.1 UplinkEnvelope

| 字段 | 来源 | 说明 |
|---|---|---|
| `mid` | connector 生成 | UUIDv7，同时作为 `Nats-Msg-Id` 与 `ce-id`（4.9 节） |
| `kind` | connector | 见 14.2 节 |
| `tenant_id`、`product_id`、`device_id` | 认证上下文 | 由 `pk`、`dn` 解析，设备不可伪造 |
| `product_key`、`device_name` | 认证上下文或 Topic | 网关代理时为子设备的 `pk`、`dn` |
| `gateway_id` | 认证上下文 | 网关代理子设备（`/sys/{subPk}/{subDn}/…`、`SUB_LOGIN`、`SUB_LOGOUT`），以及经网关下发的指令类下行产生的 `DELIVERED`（`device_id` 为子设备）时为网关的 deviceId；`pack/post`、`history/post` 由网关发布，`device_id` 为网关，子设备在报文中 |
| `protocol` | connector | `PROTOCOL_MQTT`、`PROTOCOL_HTTP`、`PROTOCOL_COAP`、`PROTOCOL_LWM2M`、`PROTOCOL_TCP`、`PROTOCOL_UDP`、`PROTOCOL_GB28181`、`PROTOCOL_CLOUD`。其中 `PROTOCOL_GB28181` 由 video 服务（video-sip，GB/T 28181 信令）使用，**不走本协议**，信令与上报格式见总体设计中 video 服务的视频信令设计，不适用本文的 Topic 与 JSON 报文 |
| `node`、`connection_id` | connector | 下行回复与踢线按节点路由 |
| `epoch` | 会话注册表 | 每次上线递增（11.1 节） |
| `topic` | MQTT Topic 或等价 Topic | HTTP、CoAP、LwM2M 为映射后的等价 Topic（第 13 章） |
| `payload` | 原始报文 | 不做任何改写；LwM2M 为转换后的 JSON |
| `qos` | MQTT QoS | HTTP 恒为 1；CoAP CON 为 1、NON 为 0 |
| `receive_time` | connector 接收时间 | 时间戳校验基准与 NTP `serverRecvTime` |
| `remote_addr` | 连接来源 | 经 PROXY protocol 还原 |
| `properties` | 协议附加属性 | 键名约定见下表 |
| `simulated` | 在线调试注入 | 设备上行恒为 false |
| `reason` | 断开原因 | `kind` 为 `DISCONNECT` / `SUB_LOGOUT` 时取 11.7 节、9.7 节的原因 |
| `downlink_mid` | connector | 只在 `DELIVERED` 信封中填写：被设备确认的下行 `DownlinkMessage.mid` |

`properties` 键名约定（键名只用小写字母、数字、`.` 与 `_`）：

| 键 | 含义 |
|---|---|
| `mqtt.version` | `3.1.1` 或 `5` |
| `mqtt.will` | 遗嘱转换的上行为 `1` |
| `mqtt.dup` | PUBLISH 的 DUP 标志为 `1` 时出现 |
| `mqtt.content_type`、`mqtt.response_topic`、`mqtt.correlation_data` | MQTT 5 属性，`correlation_data` 为 Base64 |
| `mqtt.user.{key}` | MQTT 5 用户属性。`{key}` 由属性名按顺序映射：① 转小写；② `[a-z0-9._]` 以外的字符替换为 `_`（结果为纯 ASCII）；③ 超过 54 字节时截断到 54 字节，使 `mqtt.user.{key}` 不超过 64 字节；④ 截断后与先出现的键重名时保留先出现的属性。属性名为空时键为 `mqtt.user.` |
| `mqtt.keepalive` | 上线信封中的 Keep Alive 秒数 |
| `http.content_type` | HTTP 请求的 Content-Type |
| `coap.content_format` | CoAP Content-Format |
| `lwm2m.path`、`lwm2m.content_format` | LwM2M 资源路径与内容格式 |
| `lwm2m.wake` | 队列模式唤醒产生的 `CONNECT` 信封为 `1`（13.3 节） |
| `auth.method` | 上线信封中的认证方式：`secret`、`x509`、`jitp`、`psk`、`token`、`sub`。`jitp` 只用于完成自动注册的那一次连接，此后为 `x509` |
| `auth.certificate`（P4 设计） | 当前连接所用客户端证书的 SHA-256 指纹，64 位小写十六进制。只在证书认证的连接发布 `cert/renew` 时出现 |

### 14.2 UplinkKind

| `UplinkKind` | 触发 |
|---|---|
| `UPLINK_KIND_PUBLISH` | 设备发布的报文（含遗嘱、HTTP / CoAP 上行、LwM2M 转换后的上行） |
| `UPLINK_KIND_CONNECT` | 直连设备上线（MQTT CONNACK、HTTP / CoAP 认证、LwM2M Register），以及 LwM2M 队列模式的唤醒（新 epoch，13.3 节） |
| `UPLINK_KIND_DISCONNECT` | 直连设备下线 |
| `UPLINK_KIND_SUB_LOGIN` | 子设备 `combine/login`（批量登录拆为多条） |
| `UPLINK_KIND_SUB_LOGOUT` | 子设备下线（9.7 节全部原因） |
| `UPLINK_KIND_SLEEP`（**待新增**，14.6 节） | LwM2M 队列模式唤醒窗口结束，设备进入休眠（13.3 节） |
| `UPLINK_KIND_DELIVERED` | 设备对 QoS1 指令类下行回 PUBACK（「已送达」回执，ADR-0020 落地约定 5；平台不发送 QoS2 下行）；`downlink_mid` 为被确认的下行 mid，同一下行的重复 PUBACK、被取代连接上的确认与广播（10.1 节）的 PUBACK 不产生信封。processor 一对一转为 `DELIVERY` 事件（14.5 节）。P4 设计起另包括 command 发送的通知（Job、升级与配置推送），不包括 device 发送的影子、拓扑与生命周期通知 |

以下请求由 connector 在本地处理，**不**生成 `UplinkEnvelope`：动态注册连接（2.6.2 节）上的 CONNECT 与 `/ext/register/…/request`（注册连接不占用设备会话，注册结果由 connector 调用 device 服务得到）；HTTP `POST /v1/auth`、`POST /v1/register` 与 CoAP `POST /auth`（设备因此上线时另发一条 `CONNECT` 信封，上线条件见 11.1 节）。`combine/*` 请求本身也不生成 `PUBLISH` 信封，由 connector 同步处理后只发送 `SUB_LOGIN` / `SUB_LOGOUT` 信封（9.4 节）。

### 14.3 DownlinkMessage 与 DownlinkKind

| 字段 | 说明 |
|---|---|
| `mid` | 指令或回复的内部 ID；指令类下行同时作为报文 `id`（4.3 节） |
| `tenant_id`、`device_id`、`product_key`、`device_name` | 目标设备；广播时 `device_id` 为空 |
| `gateway_id` | 子设备经网关下发时为网关 deviceId：指令类，以及影子推送、配置推送、升级通知与 Job 通知取子设备会话的网关；系统回复取原请求的网关；9.8 节的生命周期通知取变更发生时有拓扑关系的网关 |
| `connection_id` | 为空表示投递给设备当前会话，接入节点只写给 `tenant_id`、`device_id` 都与消息一致的会话，不一致（设备删除后按同名重建）回执 `NO_SESSION`；`gateway_id` 非空时投递给 `deviceId` 等于 `gateway_id` 的网关当前会话，网关无会话回执 `NO_SESSION`，指令类另要求子设备当前经该网关连接登录（9.5 节），生命周期通知不要求子设备已登录（9.8 节）；系统回复填写原上行的 `connection_id`，连接已变化时不投递 |
| `topic`、`payload`、`qos` | 设备实际收到的 Topic、报文与 QoS（4.8 节） |
| `expire_time` | 过期不投递；MQTT 5 同时设置 Message Expiry Interval |
| `properties` | `mqtt.response_topic`、`mqtt.correlation_data`、`mqtt.user.{key}` 等，键名同 14.1 节 |

| `DownlinkKind` | 对应 Topic |
|---|---|
| `DOWNLINK_KIND_SYSTEM_REPLY` | 由 processor 等平台服务产生的 `*_reply`（`combine/*_reply` 除外）、`/ext/ntp/…/response`、影子 `reply`、`file/download_reply`、`up_raw_reply` |
| `DOWNLINK_KIND_PROPERTY_SET` | `S/thing/property/set` |
| `DOWNLINK_KIND_PROPERTY_GET` | `S/thing/property/get` |
| `DOWNLINK_KIND_SERVICE_INVOKE` | `S/thing/service/{sid}` |
| `DOWNLINK_KIND_CUSTOM` | 自定义 Topic、`/broadcast/{pk}/…` |
| `DOWNLINK_KIND_RAW` | `S/thing/model/down_raw` |
| `DOWNLINK_KIND_NOTIFY` | 影子 `control` / `delta`、`config/push`、`/ota/device/upgrade/…`、`job/notify`、`topo/change`、`thing/disable`、`thing/enable`、`thing/credential_reset`、`thing/delete` |

`DOWNLINK_KIND_SYSTEM_REPLY` 只发布、不设 reply subject，接入节点不返回 `DeliveryAck`（系统应答为 QoS0，设备按 4.8 节重发）；其他类别以请求-应答取得 `DeliveryAck`。广播时 `device_id` 为空，由各接入节点按订阅扇出（10.1 节）。

**不经过 `DownlinkMessage` 的应答**：以下应答由 connector 在本地同步生成并直接写出到设备连接，不发布 `DownlinkMessage`，也没有 `DeliveryAck`：

- `/ext/session/{pk}/{dn}/combine/login_reply`、`logout_reply`、`batch_login_reply`、`batch_logout_reply`（9.4 节，connector 同步处理 `combine` 系列）；
- `/ext/register/{pk}/{dn}/response`（2.6.2 节，注册连接不占用设备会话，`DownlinkMessage` 按会话路由，无法投递到注册连接）；
- HTTP / CoAP 的同步响应体（令牌、动态注册、上行提交结果）。

### 14.4 DeliveryAck

| `DeliveryResult` | 含义 | 设备侧对应 |
|---|---|---|
| `WRITTEN` | 已写入设备连接（状态「已投递」） | QoS1 时设备随后回 PUBACK（状态「已送达」）；广播的 PUBACK 不产生「已送达」 |
| `NOT_SUBSCRIBED` | 设备未订阅该 Topic | 设备未按 3.4 节订阅 |
| `NO_SESSION` | 节点上没有该设备会话 | 设备已离线或已迁移到其他节点，或本节点该 deviceName 的会话属于其他 deviceId（设备删除后同名重建） |
| `RATE_LIMITED` | 触发单设备或网关连接的下行限流，或下行在途数达到设备的 Receive Maximum；下行未写入设备连接 | 11.6 节；发送方延后重试 |
| `EXPIRED` | 已过 `expire_time` | 不投递 |
| `ERROR` | 其他错误；下行未写入设备连接，`detail` 给出原因 | command 按 `detail` 决定：发布失败、发送配额耗尽等暂时性原因可以重试；主题不在设备允许范围、请求无法解析等永久性原因不重试，指令直接失败 |

回 `WRITTEN` 但没有产生「已送达」回执的下行可能已被设备收到，command 不能把它当作未投递而重试。

除 `WRITTEN` 外，每种回执都表示下行确定未写入设备连接，平台可以重新下发。各接入方式无法确认是否已写出时不返回回执，由 command 按结果未知处理，不能以 `ERROR` 代替。

`DeliveryAck.recipient_count` 只用于广播：本节点写出的连接数。

### 14.5 DeviceEvent

| 上行 | `DeviceEventType` | `payload` |
|---|---|---|
| `property/post`、`batch/post`、`history/post`、`pack/post`、`get_reply` 中的属性 | `PROPERTY` | `PropertyReport`（`points` 的 `property_id` 为标识符，模块属性为 `{module}:{identifier}`；`dropped` 为宽松模式丢弃的标识符，`batch/post` 为 `{identifier}@{time}` 且整条报文的丢弃列表只放在第一条属性事件中，`history/post` 与 `pack/post` 按身份分别列出，同样为 `{identifier}@{time}`、不带下标，放在该身份的第一条属性事件中（P4 设计）；`get_reply` 不区分校验模式，为未通过校验的标识符；`get_reply` 只在应答 `code` 为 200 且至少有一个取值通过校验时产出，5.3 节；`thing_model_version` 为校验所用的物模型版本） |
| `event/{eid}/post`、遗嘱事件 | `EVENT` | `EventReport`（`level` 取自物模型，`params_json` 为 `params.value`） |
| `CONNECT`、`DISCONNECT`（防抖期满）、`SUB_LOGIN`、`SUB_LOGOUT`、`SLEEP` | `STATUS` | `ConnectivityChange`（`state` 见下表；`epoch`、`node`、`remote_addr`、`protocol` 取自信封；`reason` 取信封 `reason`，上线类为 `connect`） |
| `set_reply`、`get_reply`、`{sid}_reply`、`down_raw_reply` | `REPLY` | `CommandReply`（`command_mid` 为下行 `id` 对应的 mid，数字 ID 兼容模式下为空，由 command 按 `device_message_id` 解析；`device_message_id` 为应答报文的 `id`；`method` 为对应下行请求的 `method`，如 `thing.service.reboot`，由应答 Topic 推导（去掉 `_reply` 后按 3.2 节规则），透传应答为 `rawDataToProtocol` 输出中的 `method`；`code`、`message`、`data_json` 取自应答的 `code`、`msg`、`data`） |
| 自定义 Topic 上行（`/{pk}/{dn}/user/{path}`） | `RAW` | `RawMessage`（`topic`、`payload` 为原报文；Topic 类开启脚本时 `content_json` 为 `transformPayload` 的输出；`script_code` 为脚本结果码：0 未执行，200 成功，6800 / 6801 / 6802 失败，失败时 `content_json` 为空、`payload` 保留原文） |
| `DELIVERED` 信封 | `DELIVERY` | `CommandDelivery`（`command_mid` 取信封 `downlink_mid`；`node`、`connection_id`、`epoch`、`qos` 取自信封） |
| —（不来自设备上行） | `COMMAND` | `CommandRecord`：command 在指令状态变化时经 outbox 发布的指令流水（`command_mid`、`revision`、`state` 与输入输出），data-writer 写入 `cmd_log` |
| `shadow/update`、`config/get`、`deviceinfo/*`、`topo/*`、`sub/register`、`file/*`、`ota/firmware/get`、`/ota/device/inform`、`/ota/device/progress`、`job/update`、`cert/renew` | `REQUEST`（P4 设计） | `DeviceRequest`（`topic`、`method`、`device_message_id`、`params` 原始 JSON、`want_ack`，以及应答所需的 `node`、`connection_id`、`epoch`；`cert/renew` 另带证书指纹）。由唯一的属主服务处理并应答（14.6 节） |
| `log/post` | `LOG`（P4 设计） | `DeviceLogReport`（1～40 条记录），由 data 写入时序库 |
| —（不来自设备上行） | `JOB_EXECUTION`（P4 设计） | `JobExecutionRecord`：command 在每台设备每次尝试结束时发布，由 data 写入时序库 |
| —（不来自设备上行） | `OTA_MODULE`（P4 设计） | `OtaModuleRecord`：ota 在模块版本变化或一次升级结束时发布，device 据此更新固件版本，data 写入时序库 |

**`ConnectivityChange.state` 的取值**

| 来源 | `state` | 说明 |
|---|---|---|
| `CONNECT`（含 LwM2M 唤醒）、`SUB_LOGIN` | `ONLINE` | 立即产出；防抖期内的重新上线同时取消防抖（11.4 节） |
| `DISCONNECT` 且原因需要防抖（11.7 节「是否防抖」为是）、`SUB_LOGOUT` 且 `reason=gateway_offline` | 收到时不产出；防抖期满仍未以更大 epoch 上线时产出 `OFFLINE` | `epoch`、`reason`、`node` 沿用断开信封；防抖期内重新上线则不产出（11.4 节） |
| `DISCONNECT` 且原因不防抖（11.7 节「是否防抖」为否）、`SUB_LOGOUT` 的其他原因（9.7 节） | `OFFLINE` | 立即产出；`session_taken_over` 的旧 epoch 事件不会覆盖新会话的状态，先于新会话的 `ONLINE` 到达时会短暂显示离线 |
| `SLEEP`（13.3 节，待新增） | `SLEEP` | 立即产出，不防抖，沿用当前 epoch |
| LwM2M 超过 lifetime 未 Update（connector 发送 `DISCONNECT`，`reason=lifetime_expired`） | `OFFLINE` | 按产品防抖配置处理 |

**公共字段**

| 字段 | 来源 |
|---|---|
| `mid` | 一对一转换沿用信封 `mid`（防抖期满产出的 `OFFLINE` 沿用断开信封的 `mid`）。一条信封产出多条事件时，对该信封的全部事件按产出顺序统一编号 0、1、2…：透传解码输出数组的元素依次展开，批量、打包、补传拆出的各条按拆分顺序（`batch/post` 为按 `time` 分组的属性事件在前、逐个数据点的事件在后，5.6 节），`get_reply` 先 `REPLY` 后 `PROPERTY`，编号跨元素连续。第 0 条沿用信封 `mid`，第 i 条为 `pkg/idgen.Derive(信封 mid, i)`：保留信封 `mid` 的毫秒时间前缀与 UUIDv7 版本位，仍是合法 UUIDv7（MQ-28）。例如单独的 `get_reply`：`REPLY` 用信封 `mid`，`PROPERTY` 用 `Derive(mid, 1)`。`COMMAND` 与 `OTA_MODULE` 的 `mid` 为 outbox 记录 ID，`JOB_EXECUTION` 的 `mid` 由执行 ID 与尝试编号派生 |
| `tenant_id`、`product_id`、`device_id`、`gateway_id` | 信封；`pack/post`、`history/post` 拆出的子设备事件取报文中子设备身份解析出的 ID，`gateway_id` 填网关 |
| `event_time` | `PROPERTY`：报文 `ts`；各数据点的 `PropertyPoint.sample_time` 取属性 `time`（缺省为 `ts`）。`batch/post` 与 `pack/post` 拆出的 `PROPERTY` 例外：取该组的 `time`，`backfill` 与 `event_time_corrected` 按该组时间判定（5.6 节）。`history/post` 每个身份只产出一条 `PROPERTY`，含多个 `sample_time`，`event_time` 取其中最早的一个，任一数据点改用接收时间时 `event_time_corrected` 为 true。`EVENT`：`params.time`（缺省为 `ts`；`batch/post`、`history/post`、`pack/post` 拆出的取该数据点的 `time`）。以上缺省或越界时按 4.6 节改用 `receive_time`。`get_reply` 派生的 `PROPERTY`（含 `down_raw_reply` 解码出的 `thing.property.get` 应答）：`event_time` 与全部 `sample_time` 都取信封 `receive_time`，不读取应答中的 `ts` 或取值里的 `time`，`event_time_corrected` 与 `backfill` 为 false（4.6 节的迟到判定只适用于实时 Topic，5.3 节）。`REPLY`：信封 `receive_time`（应答报文没有 `ts`，4.2 节）。`RAW`、`DELIVERY`、`REQUEST`、`LOG`：信封 `receive_time`。`COMMAND`：指令状态变化的时间。`JOB_EXECUTION`：本次尝试的结束时间。`OTA_MODULE`：引起变化的上报的接收时间，由平台结束升级时取处理时间。`STATUS`：connector 观察到状态变化的时间，即对应信封的 `receive_time`（防抖期满产出的 `OFFLINE` 也取断开信封的时间，而不是防抖到期时间） |
| `receive_time` | 信封 `receive_time` |
| `backfill` | 按 4.6 节判定，拆出的子设备事件使用子设备产品的迟到阈值；`STATUS`、`REPLY`、`REQUEST`、`LOG` 恒为 false |
| `event_time_corrected` | 按 4.6 节改用接收时间时为 true |
| `simulated` | 沿用信封 |
| `hop` | 设备上行产出的事件恒为 0；规则引擎回写设备（10.2 节）后由设备再次上报产生的事件同样为 0，循环触发的防护由 rule 服务在规则链路内部维护 |

### 14.6 设备请求路由与待扩展的契约

[DeviceEvent](../../api/proto/iot/event/v1/device_event.proto) 保留原有七类事件，P4 增加 `REQUEST`、`LOG`、`JOB_EXECUTION`、`OTA_MODULE` 四类（14.5 节）。类型与生产者见 [NATS 消息规范](../standards/messaging-nats.md) MQ-71。

设备请求统一使用 EVENTS 主题类型 `req.<name>`，每个名称只有一个属主服务（[ADR-0056](../adr/0056-device-request-events.md)，P4 设计）：

| 消息 | 主题类型 | 处理并应答的服务 |
|---|---|---|
| `shadow/update` | `req.shadow` | device |
| `config/get` | `req.config` | device |
| `deviceinfo/update`、`deviceinfo/delete` | `req.tag` | device（写入设备上报标签，与用户标签分开存储） |
| `topo/add`、`topo/delete`、`topo/get`、`sub/register` | `req.topo` | device |
| `file/upload/request`、`fileId` 不以 `fw-` 开头的 `file/download` | `req.file` | device |
| `fileId` 以 `fw-` 开头的 `file/download` | `req.firmware` | ota |
| `ota/firmware/get`、`/ota/device/inform`、`/ota/device/progress` | `req.ota` | ota（后两种没有应答） |
| `job/update` | `req.job` | command |
| `cert/renew` | `req.cert` | pki |

以下 P4 报文不使用 `req.<name>`：

| 消息 | 处理方式 |
|---|---|
| `log/post` | processor 校验并应答，主题类型 `log`，由 data 写入时序库 |
| `history/post`、`pack/post` | processor 拆分为 `PROPERTY` 与 `EVENT` 并应答 |
| NTP | processor 直接应答，不产出事件 |
| `combine/*`、动态注册 | connector 在连接上处理并应答，不经过上行信封（14.2 节） |

主题类型 `job`、`ota` 只承载 command、ota 发布的归档记录（`JOB_EXECUTION`、`OTA_MODULE`），`shadow`、`topo` 保留不用。

另有两项连接管理相关的契约缺口，在对应接入组件实现时补齐：

| 缺口 | 规划 | 需要的组件 | 说明 |
|---|---|---|---|
| LwM2M 进入休眠没有信封类型 | `UplinkKind` 新增 `UPLINK_KIND_SLEEP`（兼容变更，追加枚举值），processor 产出 `STATUS` 事件 `state=SLEEP`（`CONNECTIVITY_STATE_SLEEP` 已存在） | connector-coap、processor | 13.3 节；唤醒复用 `UPLINK_KIND_CONNECT`（新 epoch，`lwm2m.wake=1`），不另增类型 |
| HTTP 长轮询拉取离线队列 | command 新增内部 gRPC 接口（例如 `PullPendingDownlinks(device_id, max)`，名称与权限码在 command 实现该接口时确定），按指令创建顺序原子地取出未过期指令并记为已投递 | command、connector-http | 13.1 节；HTTP 设备不依赖上线状态事件补发 |

P2 已补齐的契约：下行「已送达」回执为 `UPLINK_KIND_DELIVERED`（`downlink_mid`）→ `DELIVERY` 事件（`CommandDelivery`，ce-type `iot.device.command.delivered.v1`）；节点控制为 `iot.event.v1.NodeControl` / `NodeControlResult`（`node_control.proto`，subject `iot.node.{node}.ctl`，ce-type `iot.connector.node.control_requested.v1` / `iot.connector.node.control_completed.v1`），只在 connector 节点之间使用。

**订阅就绪信号（有意不纳入契约）**：`UplinkKind` 只有 `PUBLISH`、`CONNECT`、`DISCONNECT`、`SUB_LOGIN`、`SUB_LOGOUT`、`DELIVERED`，没有承载「设备已完成订阅」的类型。本规范**有意不**新增此类信号（例如 `UPLINK_KIND_SUBSCRIBE`）：MQTT 设备通常用 `/sys/{pk}/{dn}/#` 等通配订阅，判定「是否覆盖某个下行 Topic」需要在 connector 做订阅树匹配并为每次订阅产出信封，收益有限；HTTP、CoAP、LwM2M 也没有等价概念（HTTP 由长轮询拉取，LwM2M 由唤醒事件触发补发，见 11.5 节）。MQTT、CoAP 与子设备的离线补发与影子补发统一在上线状态事件之后固定延迟 5 秒开始（6.3 节、11.5 节），未订阅时，指令按 11.5 节由 `DeliveryAck` 的 `NOT_SUBSCRIBED` 回执驱动重试，影子不重试，由设备在订阅完成后主动 `get` 同步（6.3 节）。今后如需精确的订阅就绪信号，再新增 `UplinkKind` 枚举值（属于兼容变更），并通过改动记录更新本节与 6.3、11.5 节。

以下约定已写入 proto 注释（`envelope.proto`）：广播时 `DownlinkMessage.device_id` 为空并由接入节点按订阅扇出（10.1 节）；`UplinkEnvelope.properties` 的键名约定（14.1 节）；NTP 应答由 processor 直接经 `SYSTEM_REPLY` 下发、不产出 `DeviceEvent`。

## 15. 与阿里云 Alink 的差异

本协议「类似」阿里云物联网平台 Alink，但不承诺逐字兼容（ADR-0014 落地约定第 8 条）。迁移设备时需要注意以下差异：

| 项目 | 阿里云 Alink | 本协议 |
|---|---|---|
| MQTT ClientId | `{clientId}\|securemode=…,signmethod=…,timestamp=…\|` | 固定为 `{pk}.{dn}`，无附加参数 |
| MQTT Username | `{dn}&{pk}` | `{pk}.{dn}` |
| MQTT Password | 对 `clientId…deviceName…productKey…timestamp…` 拼接串签名 | `v=1&et=…&m=hmacsha256&s=…`，签名串为 `clientId\nusername\net`（2.4 节） |
| 签名算法 | hmacmd5、hmacsha1、hmacsha256 | 只支持 hmacsha256 |
| 属性设置 Topic | `…/thing/service/property/set` | `…/thing/property/set` |
| 属性获取 | 通过服务调用实现 | 独立 Topic `…/thing/property/get` |
| 属性上报 method | `thing.event.property.post` | `thing.property.post` |
| 同步服务调用（RRPC） | `/sys/{pk}/{dn}/rrpc/request/{messageId}` | 物模型同步服务，复用 `…/thing/service/{sid}`（5.5 节） |
| 批量 / 历史 / 打包 | `thing.event.property.batch.post`、`thing.event.property.history.post`、`thing.event.property.pack.post` | `thing/batch/post`、`thing/history/post`、`thing/pack/post`（结构见 5.6、5.7、9.6 节） |
| 报文时间 | 无顶层 `ts` | 顶层 `ts`（Unix 毫秒），并有统一的时间戳校验规则 |
| 应答码 | 阿里云错误码表 | 本文 4.4 节统一错误码 |
| 影子 | `/shadow/update/{pk}/{dn}`、`/shadow/get/{pk}/{dn}`，设备清除 desired | `/sys/{pk}/{dn}/shadow/update`、`/sys/{pk}/{dn}/shadow/get`，期望达成后平台自动删除（第 6 章） |
| 动态注册 | MQTT 免预注册返回 deviceToken | 两种模式都返回 `deviceSecret`；MQTT 方式使用 `/ext/register/…` Topic |
| NTP 字段 | 字符串 | 整数（Unix 毫秒） |
| CoAP 令牌选项 | 2088 | 65001 |
| 下行 `id` | 数字字符串 | 默认为 UUIDv7 字符串，可开启数字 ID 兼容（4.3 节） |
| 会话保持 | 支持持久会话 | 不保持会话，离线指令由平台离线队列补发 |

不支持的 Alink 能力：`/ext/rrpc/…` 自定义 Topic RRPC、`thing/dsltemplate/get` 与 `thing/dynamicTsl/get`、经 MQTT 的文件分片上传、设备期望属性（`thing/property/desired/*`，由影子代替）、`$SYS` 及任何 `$` 开头的 Topic。

## 附录 A 默认参数汇总

所在章节属于 P4 设计的参数尚未实施，范围见 1.5 节。

| 参数 | 默认值 | 范围或上限 | 章节 |
|---|---|---|---|
| 口令 `et` 最大有效期 | 30 天 | 3650 天 | 2.4 |
| 口令长度 | — | 1024 字节 | 2.4 |
| 动态注册 `et` 窗口 | -300 秒～+600 秒 | — | 2.6 |
| 动态注册 nonce 去重窗口 | 15 分钟 | — | 2.6 |
| HTTP / CoAP 令牌有效期 | 24 小时 | 1 小时～7 天 | 2.8 |
| JITP 超时 | 3 秒 | — | 2.7.2 |
| JITP 限速（每个租户 CA） | 50 次/秒 | 部署配置 | 2.7.2 |
| 动态注册限速（每个产品） | 10 次/秒，突发 50 | 部署配置 | 2.6 |
| 动态注册限速（每个来源 IP） | 5 次/分钟 | 部署配置 | 2.6 |
| Keep Alive | 60 秒 | 30～1200 秒 | 11.2 |
| HTTP / CoAP 心跳周期 | 300 秒 | 产品配置 | 11.1 |
| 离线防抖 | 5 秒 | 0～300 秒 | 11.4 |
| 时间超前容忍 | 5 分钟 | — | 4.6 |
| 属性展开字段（`property/post`、`property/get_reply`、`batch/post`） | — | 单条属性事件（`batch/post` 每采样组）8,192 个 | 4.7、5.1、5.3、5.6 |
| 迟到阈值 | 1 小时 | 产品配置 | 4.6 |
| 同步服务调用超时 | 5 秒 | 30 秒 | 5.5 |
| 异步指令有效期 | 24 小时 | 7 天 | 5.5 |
| 设备重发去重窗口 | 10 分钟 | — | 4.9 |
| 设备应用层重试 | 10 秒未应答，最多 3 次 | — | 4.8 |
| 离线补发速率 | 每设备 5 条/秒 | — | 11.5 |
| 离线 / 影子补发延迟 | 上线后 5 秒（LwM2M 队列模式唤醒为 0） | — | 6.3、11.5、13.3 |
| HTTP 长轮询单次拉取 | 50 条 | — | 13.1 |
| 上行限流 | 30 条/秒（突发 60）、256 KB/秒 | 套餐 | 11.6 |
| 下行限流 | 每设备 50 条/秒，网关连接合计 500 条/秒（P4 设计） | 套餐 | 11.6 |
| 单连接订阅数 | 直连 100，网关 3200（P4 设计） | — | 4.7 |
| 网关子设备数 | 按套餐 | 不超过 1500 | 9.1 |
| 拓扑管理与子设备注册限速 | 每网关 5 次/秒，突发 40 次 | — | 9.2、11.6 |
| 同一连接未应答的 `combine` 请求 | 32 条 | — | 9.4 |
| 影子写入限速 | 每设备 1 次/秒，突发 20 次 | 部署配置 | 6.2、11.6 |
| 标签上报限速 | 每设备 10 次/分钟，突发 20 次 | 部署配置 | 7.3、11.6 |
| 预签名 URL 有效期 | 1 小时（配置、上传）；OTA 默认 24 小时，按任务配置 1～167 小时 | — | 7.1、7.5、8.2 |
| 设备文件保留期 | 30 天 | 部署配置 | 7.5 |
| 升级包大小 | — | 1 GB（HTTPS）、16 MB（MQTT 分片） | 8.2、8.5 |
| 每台设备的 OTA 模块数 | — | 20 | 8.1 |
| 证书轮换宽限期 | 7 天 | 部署配置 | 7.6 |
| 证书轮换最短间隔（不同密钥） | 60 秒 | — | 7.6 |
| 历史补传限速 | 租户 2000、平台 8000 折算点/秒 | 部署配置 | 5.7、11.6 |
| 网关打包限速 | 租户 10000、平台 40000 折算点/秒 | 部署配置 | 9.6、11.6 |
| 设备日志限速 | 租户 64、平台 307 KB/秒 | 部署配置 | 7.4、11.6 |
| 设备日志 `module`、`code`、`traceId` | — | 各 64 字节 | 7.4 |
| NTP 应答的最长处理时延 | 10 秒 | — | 7.2 |
| 透传脚本 | 单次执行 50 ms、输出 256 KB、源码 128 KB、源码编译 100 ms | — | 10.3 |
| 服务端 Receive Maximum（MQTT 5） | 1024 | — | 4.8 |
| 单连接在途上行（QoS1 批量异步提交） | 256 条 | ≤ 服务端 Receive Maximum | 4.8 |
| 网关上行限流 | 500 条/秒（突发 1000）、2 MB/秒 | 套餐 | 11.6 |
| 入站 Topic Alias Maximum（MQTT 5） | 8 | — | 2.3 |
| 平台下行在途（QoS1，每连接） | 64 | ≤ 设备的 Receive Maximum | 4.8 |

**节点宕机后的补发时长（11.7 节）**。单机 Valkey 和单副本 JetStream 测试中，回收者从首次扫描到完成 50,000 条 `node_down` 离线信封的确认与清理共用 29.454 秒。该结果不含租约等待、观察、选主和离线防抖。设备仍按 11.8 节退避重连。测试范围见 [connector 容量评估](../design/connector.md#12-容量评估)。

**三副本 QoS1 提交实测（4.8 节）**。单连接连续发包，每连接窗口 32，使用三副本文件存储，每格持续 2 秒。表中为 MQTT 3.1.1 试验节点的端到端 PUBACK 时延与吞吐，试验节点未启用产品限流。设备仍须遵守 11.6 节限额。命令、完整矩阵和未覆盖的场景见[接入专项](../../test/load/connector/README.md)。

| 连接数 | 载荷（字节） | 每连接窗口 | 同步条/秒 | 同步 P99（ms） | 批量异步条/秒 | 批量异步 P99（ms） |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 128 | 32 | 861 | 41.70 | 14,077 | 3.94 |
| 1 | 1024 | 32 | 825 | 58.82 | 14,003 | 7.06 |
| 1 | 8192 | 32 | 1,013 | 45.48 | 9,328 | 7.97 |

## 附录 B 修订记录

| 版本 | 日期 | 改动记录 | 说明 |
|---|---|---|---|
| 1.0 | 2026-11-08 | [0014](../0014-device-protocol-spec.md) | 首次发布 |
| 1.0 | 2026-11-08 | [0017](../0017-spike-mochi-jetstream-puback.md) | 技术验证①（ADR-0020）：2.10 节补充并发连接中较旧连接的拒绝；4.8 节按实测改写 connector 实现要点与单连接吞吐（QoS1 批量异步提交）；11.7 节补充接管的竞态处理与被取代连接上的报文处理；附录 A 补充 Receive Maximum 与在途上限。不改变报文格式 |
| 1.0 | 2026-12-19 | [0100](../0100-p2-data-plane-contracts.md) | P2 数据面共享契约。3.2 节：补充 P4 报文在 P2 的拒绝行为，即 P2 期间设备能看到的临时应答。4.2 节：平台无法取得请求 `id` 时应答的 `id` 为空字符串，设备 SDK 不据此配对请求。4.5 节：登记 `SCRIPT_*` 的映射。4.6、5.1 节：时间戳不合法（6109）改为按数据点判定，严格模式下整条报文拒绝且不写入，宽松模式下丢弃该数据点并列入 `data.dropped`，顶层 `ts` 无法解析时整条拒绝。4.8 节：平台不发送 QoS2 下行；设备以 QoS0 订阅时不跟踪「已送达」。4.9 节：自定义 Topic 不去重；透传报文按解码后的 `method` 与 `id` 去重。5.3 节：`get_reply` 的 `data` 按直接取值解析，不接受 `{"value","time"}` 包装，属性时间取应答的接收时间。5.5 节：同步调用应答改由 command 记录结果后发布（平台内部）。5.7、7.4 节：注明 P4 实现。10.1 节：QoS1 广播的 PUBACK 不算「已送达」。10.3 节：无法经脚本编码的错误应答格式为 `{"id":"","code":…}`，不受 `sys.ack` 影响。11.7 节：新增 `CONNECT` 信封无法提交时以 0x89 / `uplink_unavailable` 断开的规则、设备证书吊销时以 0x98 / `certificate_revoked` 断开以该证书认证的连接，以及原因的取值约束；9.7 节引用同一约束。14.1 节：MQTT 5 用户属性的键名映射（转小写、替换字符、截断到 54 字节、重名保留先出现的）。14.3、14.4 节：指令下行只写给设备 ID 一致的会话，同名重建时回 `NO_SESSION`。14.1～14.6 节：登记 `UPLINK_KIND_DELIVERED`（`downlink_mid`）、`DeliveryAck.recipient_count`、系统应答不回执、RAW / DELIVERY / COMMAND 事件、`PropertyReport.thing_model_version`、派生 mid 规则、`REPLY` 与 `get_reply` 派生 `PROPERTY` 的事件时间、`NodeControl`。以上调整在数据面首次实现（P2）之前完成，此前没有设备按旧语义接入，因此仍为 1.0，不升版本 |
| 1.0 | 2026-12-22 | [0109](../0109-p2-dependent-adr-acceptance.md) | 2.7.1 节：写明证书吊销状态由 connector 按吊销事件失效缓存、拉取签名 CRL 并周期复核（ADR-0039，平台内部）。不改变报文格式与设备侧行为 |
| 1.0 | 2026-12-24 | [0112](../0112-protocol-devicesign.md) | 2.4 节：写明口令的长度上限、重复键与 `et` 的格式要求，在平台首次实现之前补充，不影响按原规则生成的口令。附录 A 登记口令长度 |
| 1.0 | 2026-12-24 | [0101](../0101-connector-mqtt-design.md) | 2.10 节：区分 CONNACK 0x88（依赖不可用、上行分区不可提交）与 0x89（节点过载、摘流）。3.1 节：写明向 `$` 开头的 Topic 发布时按 ACL 拒绝应答。11.6 节：写明网关上行的字节速率，以及连接频率只统计校验通过的连接、校验失败按来源另计。附录 A 登记网关上行限流、入站 Topic Alias Maximum 与平台下行在途上限。不改变报文格式 |
| 1.0 | 2026-12-24 | [0102](../0102-processor-design.md) | 4.4、4.6、5.6 节：写明 460 与 6109 的划分，非法 UTF-8 回 400，以及顶层 `ts` 过早而数据点自带合法 `time` 时的处理。4.7、10.3 节：透传解码输出的数据点上限。5.1 节：`data.dropped` 中超长内容的截断与空字符串键的写法。不改变报文格式 |
| 1.0 | 2026-12-24 | [0104](../0104-command-design.md) | 11.5、13.1、13.3、14.6 节：离线补发的顺序由「入队顺序」明确为「指令创建顺序」，两者只在并发创建的指令之间可能不同。11.5 节：写明未订阅时的重试间隔会因平台按租户限速而变长。不改变报文格式与设备侧行为 |
| 1.0 | 2026-12-24 | [0106](../0106-script-runner-design.md) | 4.5 节：租户的脚本并发已满时先延后处理。10.3 节：写明解析脚本的运行环境、可以只实现需要的入口函数，以及源码大小与编译时间的限制；附录 A 同步。不改变报文格式 |
| 1.0 | 2026-12-24 | [0108](../0108-device-sdk-simulator-design.md) | 4.8 节：写明否定确认 0x83 与 0x97 的等待时间与暂停范围，以及重发积压时自行限速。4.4 节：10000～10099 由平台官方设备 SDK 保留。不改变报文格式与平台行为 |
| 1.0 | 2026-12-24 | [0155](../0155-p2-connector.md) | 附录 A 补充单机实测的离线信封回收时长与计时范围。协议参数、报文格式和重连规则不变。 |
| 1.0 | 2026-12-25 | [0166](../0166-p2-load.md) | 附录 A 补充三副本 QoS1 提交实测。协议参数、报文格式和限流规则不变。 |
| 1.0 | 2026-12-27 | [0265](../0265-p4-detailed-design.md) | P4 部分经详细设计修订，**待评审、未实施**。1.5 节：新增实施状态，区分已实现与 P4 设计。2.6 节：激活后不能再注册的判断依据、重试须换 `et` 与 `n`、限速口径、HTTPS 请求限制、MQTT 注册连接的次序与结果码表。2.7 节：TLS 握手不列出 CA 名单、租户 CA 须为直接签发者；JITP 遇到同名设备时绑定，证书在设备删除后不可复用，写明 CA 停用、删除、移除产品与导入吊销列表的影响。2.10 节：增加证书握手失败与 JITP 的行。3.2 节：分阶段拒绝行为改为能力未启用时的应答。3.4 节：子设备未登录时的发布不断开连接，暂时无法核实拓扑关系时的订阅应答，广播订阅的解除时限。4.3 节：通知类下行不使用数字 ID。4.4、4.5 节：6202、6206、6300、6400、6402、6501、6600、6602、6900、6902 等码的含义，429 以同一 `id` 重发，登记注册、影子、文件与配置类映射。4.6～4.9 节：历史补传、打包、日志与影子等报文的时间、大小、应答时限与重发结果，保留期判断留出 2 天余量。5.7、9.6 节：时间修正后重复的数据点按 5.6 节的规则合并。5.7、9.6 节：身份错误码、重复身份、整条成败、`data.dropped` 的下标写法与限速。第 6 章：合并粒度、数值范围、版本规则、不带版本的写入的次序判定、已应用版本与应答版本的区别、补发时机。第 7 章：远程配置增加可选 `fileId`，发布与推送分开，推送任务未结束时在设备上线后下发或重发；NTP 的不应答条件；标签与设备日志的校验与错误码；文件上传须原样携带校验和请求头，写明重发与容量超限；证书轮换的结果码、幂等与旧证书退役条件。第 8 章：版本逐字节相等与回滚判定；平台签名改为绑定产品、模块、版本、差分源版本、大小与 SHA-256，给出字节格式与校验向量，`MD5` 升级包不带平台签名；新增 `baseVersion`；重复通知、`step=100` 的时机、升级查询的范围、分片下载的错误与失败应答格式；Job 增加 `attempt`，写明重试与终态规则。第 9 章：拓扑变更的校验、先后次序与改挂，子设备注册的结果码与处理时限、登录的结果码与次序、`kicked` 下线原因、通知的种类与次序。10.3 节：历史补传与打包不支持透传形式。11.5、11.6 节：通知的补齐方式，P4 各项限额，日消息配额的计数单位与被拒绝的报文。11.8 节：CONNACK 0x97 与 2.10 节一致，按长退避处理。第 14 章：设备请求统一为 `req.<name>`，登记 REQUEST、LOG、JOB_EXECUTION、OTA_MODULE 与 `auth.certificate`，写明影子补发不因未订阅而重试。附录 A 同步。示例报文改为可以按正文算法重新算出的取值。平台签名的内容、JITP 绑定同名设备与 `topo/add` 改挂三项待所有者确认（[P4 跨服务契约](../design/p4-contracts.md)第 13 节 Q1、Q2、Q13）。平台此前没有启用过这些能力，没有存量设备受影响，P1～P3 已实现的报文格式与应答不变，只有保留期判断的余量不同，因此仍为 1.0 |
| 1.0 | 2026-12-28 | [0269](../0269-p4-design-decisions.md) | P4 部分的设计已确定，仍未实施，各处状态标注同步。8.2 节的平台签名内容、2.7.2 节同名设备的证书绑定与 9.2 节子设备改挂按原修订生效。不改变报文格式 |
| 1.0 | 2026-12-28 | [0270](../0270-merge-duplicate-batch-points.md) | 5.6 节：写明批量上报中同一标识符的多个数据点在时间修正后时刻相同时合并为一个。此前同一时刻的点依次写入同一行，最终取值相同。不改变报文格式与应答 |
| 1.0 | 2026-12-28 | [0280](../0280-p4-ota-signature.md) | 8.2 节补充整包、差分包、HTTPS 与 MQTT 通知的字段约束和验签范围，14.6 节同步 P4 新事件的契约状态。升级与任务派发尚未启用。 |
| 1.0 | 2026-12-29 | [0300](../0300-tla-findings.md) | P4 修订待评审，未实施。7.5 节区分完成请求接收期限与清理时刻，7.6 节明确吊销后继时的轮换结果，9.2～9.3 节补充同刻冲突与重投。不改变报文格式。 |
| 1.0 | 2026-12-30 | [0339](../0339-batch-field-budget.md) | 4.7、5.6、10.3 节与附录 A 增加批量上报每组 8,192 个展开字段的上限。超限整条批量请求改为 413，不写入属性或设备事件。第 12 章记录本项不兼容变更的 v1.0 受控例外。 |
| 1.0 | 2027-01-01 | [0382](../0382-adr-review.md) | 确认 0300 提出的两项 P4 修订。7.5 节：上传会话到期后保留 1 小时处理按时收到的 `complete`，补充 `abort` 得到 6501 时的处理。9.2、9.3 节：同一微秒内的冲突以先提交的为准，其余返回 409。相关能力尚未启用，不改变报文格式。 |
| 1.0 | 2027-01-01 | [0383](../0383-property-field-budget.md) | 4.7、5.1、5.3、10.3 节、第 12 章与附录 A 把单条属性事件 8,192 个展开字段的上限扩展到 `property/post` 与 `property/get_reply`，含透传解码。超限的 `property/post` 改为 413。超限的 `property/get_reply` 照常完成指令，丢弃派生属性并留下异常追踪。 |
| 1.0 | 2027-01-01 | [0389](../0389-offline-command-dedup.md) | 4.9、11.5 节：服务调用的写出结果未知后平台不再重发，属性操作照常重发，写明调用方再次调用时的业务判重。14.4 节：写明除 `WRITTEN` 外的回执都表示确定未写出。不改变报文格式，设备按 `id` 去重的要求不变。 |
