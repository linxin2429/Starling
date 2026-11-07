---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0014 类 Alink 设备协议

## 背景与问题

设备与云端之间需要一套应用层协议，覆盖以下能力（设计文档 §5.2、§6）：

- 属性上报、设置、获取；事件上报；服务调用（同步 / 异步）。
- 批量、历史补传、网关打包；设备影子；远程配置。
- 拓扑与子设备代理上下线；OTA 与 Job。
- 透传；标签、NTP、日志、文件、证书；生命周期；自定义 Topic 与广播。

MQTT 是主要承载方式，HTTP、CoAP、LwM2M、TCP / UDP 接入最终也要归一到同一套语义。目标客户以国内设备厂商为主，其中很多已经对接过阿里云物联网平台的 Alink 协议。

问题：设备使用什么样的 Topic 结构和报文格式与平台交互？

## 决策驱动因素

- 迁移成本低：设备厂商熟悉，改动少。
- 语义与物模型（TSL）一致：属性、事件、服务三类语义直接对应。
- 功能覆盖：网关子设备、OTA、影子、配置等都有现成的语义。
- 可调试：报文可读，便于联调和排障。
- 安全：Topic 结构便于按 `{pk}/{dn}` 做 ACL。
- 可扩展：协议可以版本化，能兼容二进制与私有格式设备。

## 备选方案

- 类 Alink 的 JSON 协议（Topic 结构 + 请求 / 应答报文）
- Sparkplug B
- 只支持 LwM2M
- 自定义二进制协议
- 云厂商私有协议（CTWing、OneNET 等）

## 决策结果

选择：「类 Alink 的 JSON 协议」，因为国内设备厂商熟悉、迁移成本低，语义直接对应物模型，功能覆盖完整，报文可读、易调试。

落地约定（完整规范将写入 `docs/protocol/device-protocol-v1.md`，由后续改动记录编写）：

1. **Topic**：按设计文档 §5.2 的表格定义，例如 `/sys/{pk}/{dn}/thing/property/post`、`/sys/{pk}/{dn}/thing/service/{sid}`、`/ota/device/upgrade/{pk}/{dn}`、`/ext/session/{pk}/{dn}/combine/login`、`/{pk}/{dn}/user/…`、`/broadcast/{pk}/…`。
2. **报文**：
   - 请求为 `{"id","version","ts","method","params","sys":{"ack":0|1}}`。
   - 应答为 `{"id","code","msg","data"}`，应答码使用协议规范中的统一错误码表。
3. **身份**：`productKey` 全局唯一，`deviceName` 在产品内唯一（不含 `.`）；MQTT 的 `clientId` 与 `username` 均为 `{pk}.{dn}`；平台内部统一使用 `deviceId`（UUIDv7，ADR-0010）。
4. **mid 与设备 id 分离**：connector 为每条上行生成 mid（UUIDv7）作为幂等键（ADR-0008）；设备报文里的 `id` 只用于请求与应答配对。
5. **协议归一**：connector 把各种接入协议归一为 `UplinkEnvelope` / `DownlinkMessage`（proto，定义在 `api` 模块），processor 及之后的链路与接入协议无关。
6. **二进制与私有格式设备**：通过 `thing/model/up_raw` / `down_raw` 透传，由租户脚本在 script-runner 中解码和编码（ADR-0012）。
7. **代码位置**：报文与 Topic 的解析、物模型校验放在 `protocol` 模块（alink、topic、tsl 等轻量包），由云端服务、edge-agent 与设备 SDK 共用。
8. **兼容声明**：协议「类似」阿里云 Alink，但不承诺逐字兼容；不支持或语义不同的地方在协议规范中逐项列出。协议通过 `version` 字段和规范文件名（`-v1`）做版本化。

协议归一后的数据流：

```mermaid
flowchart LR
  MQTT["MQTT 设备<br/>类 Alink Topic + JSON"] --> CONN["connector"]
  HTTP["HTTP / CoAP / LwM2M 设备"] --> CONN
  RAW["二进制设备<br/>up_raw 透传"] --> CONN
  CONN -->|"UplinkEnvelope（含 mid）"| BUS[["NATS UPLINK"]]
  BUS --> PROC["processor<br/>与接入协议无关"]
  PROC <-->|"解码脚本"| SCR["script-runner"]
```

### 影响

**正面**

- 设备厂商的学习和迁移成本低，SDK 与模拟器可以直接复用这套语义。
- 物模型驱动：属性、事件、服务的校验与存储都有明确依据。
- 报文可读，联调、排障和报文日志都很直观。
- 归一化信封让核心链路与接入协议解耦，新增接入协议不影响 processor。

**负面**

- JSON 报文开销较大，对 NB-IoT 等受限设备不友好。缓解：受限设备走 CoAP / LwM2M，或通过透传二进制加脚本解码。
- 设备身份与 `{pk}/{dn}` 绑定，更换 deviceName 等同于更换身份。
- 不是正式标准，规范与版本化由平台自行维护。
- Topic 中含有设备提供的标识，必须防范 Topic 注入（校验 pk / dn 字符集，严格执行 ACL）。

### 确认方式

- 设备 SDK 与 simulator 的 e2e 用例覆盖各类 Topic（设计文档 §11 e2e 主线）。
- 用 paho 客户端做互通测试。
- 协议解析、Topic 解析、物模型校验都有 fuzz 测试（[测试规范](../standards/testing.md)）。

## 各方案优缺点

### 类 Alink 的 JSON 协议（选中）

- 优点：国内厂商熟悉、语义完整、与物模型一致、易调试。
- 缺点：报文较大；不是正式标准，需要自行维护规范。

### Sparkplug B

- 优点：Eclipse 基金会的工业物联网规范，protobuf 报文，带出生 / 死亡状态管理。
- 缺点：面向 SCADA 与工业数据点模型，缺少物模型中的服务调用、OTA、影子等语义；国内消费类与商用设备厂商使用少。
- 否决理由：语义覆盖不足。将来可以作为边缘或接入插件按需适配。

### 只支持 LwM2M

- 优点：OMA 标准，对象模型规范，基于 CoAP，适合受限设备。
- 缺点：大部分设备使用 MQTT；对象模型较刚性，与物模型的灵活扩展不匹配。
- 否决理由：不能作为主协议。LwM2M 由 connector-coap 作为独立接入方式支持，并映射到物模型。

### 自定义二进制协议

- 优点：报文紧凑。
- 缺点：难以调试；每个设备厂商都要实现编解码；文档和工具成本高。
- 否决理由：可读性和接入成本差。二进制设备通过透传加脚本解码支持。

### 云厂商私有协议（CTWing、OneNET 等）

- 优点：已经接入这些云的设备不用改造。
- 缺点：各家协议不同，与平台语义不一致。
- 否决理由：不适合作为设备直连协议。这类设备通过 product 的云云对接适配接入。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §5.1、§5.2、§5.3、§5.8、§6
- 规范：[NATS 消息规范](../standards/messaging-nats.md)、[API 设计规范](../standards/api-design.md)、[测试规范](../standards/testing.md)
- 相关 ADR：[ADR-0007 基于 mochi-mqtt 自研 MQTT 接入网关](0007-mqtt-gateway-on-mochi-mqtt.md)、[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)、[ADR-0012 脚本执行隔离（script-runner）](0012-script-runner-isolation.md)、[ADR-0010 UUIDv7 标识符](0010-uuidv7-identifiers.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
