---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0007 基于 mochi-mqtt 自研 MQTT 接入网关

## 背景与问题

设备接入是平台的入口（设计文档 §5.1、§5.7、§6 connector）：

- 协议：MQTT 3.1.1 / 5.0，支持 TCP / TLS / WS / WSS 与 QoS 0/1/2。
- 规模：百万连接，每节点约 8 万连接，共约 15 个节点。
- 认证：一机一密、一型一密、X.509（含 JITP）、子设备代理认证；ACL 按 Topic 类授权。
- 平台语义：QoS1 提交点（JetStream 确认后才回 PUBACK）、跨节点踢线、会话 epoch、节点租约、下行请求-应答、限流、优雅摘流。

这些语义要和 NATS、Valkey、processor 深度集成。设计文档 §0 已确认「自研 Go 接入网关，MQTT 协议引擎用 mochi-mqtt v2」。已核实的事实：mochi-mqtt v2.7.9 同时支持 MQTT 5 和 3.1.1，hooks 齐全；但它不支持集群，上游开发也已停滞。

问题：MQTT 协议引擎用什么？集群语义放在哪一层实现？

## 决策驱动因素

- 提交点可控：必须能把 QoS1 的 PUBACK 推迟到 JetStream PubAck 之后（ADR-0008）。
- 平台掌控认证、ACL 与会话：会话注册表、epoch、踢线、限流都由平台实现。
- 技术栈统一：纯 Go、可嵌入，满足 `CGO_ENABLED=0`。
- 许可证：不引入 BSL、SSPL、AGPL 的接入组件（AGENTS.md §5）。
- 规模：单节点约 8 万连接，可以水平扩展。
- 可替换：协议引擎被适配层隔离，将来能替换或 fork。

## 备选方案

- 自研 connector，嵌入 mochi-mqtt v2.7.9 作为协议引擎
- EMQX（独立 broker，经桥接或规则引擎对接 NATS）
- VerneMQ
- HiveMQ Community Edition
- Eclipse Mosquitto
- 从零自研 MQTT 编解码与会话管理

## 决策结果

选择：「自研 connector，嵌入 mochi-mqtt v2.7.9 作为协议引擎」，因为它让平台完全掌控提交点、认证、ACL 和集群语义，同时复用成熟的 MQTT 编解码与协议状态机；它是纯 Go 实现，MIT 许可证。

落地约定：

1. **适配层隔离**：connector 服务内部用一层适配代码包住 mochi（设计文档 §5.7），只暴露认证、ACL、上下行、QoS 完成、断开这几个能力；关闭 `$SYS` 发布和 retained 过期清理。业务代码不得直接依赖 mochi 的类型。
2. **版本固定**：锁定 v2.7.9。需要修补时，fork 到 `third_party/` 并用 `replace` 引用，同时新建改动记录说明补丁内容。
3. **集群语义由平台实现**：
   - 会话注册表在 Valkey（`iot:sess:*`、`iot:node:*`），connector 是唯一写入方；上线时用 INCR 生成 epoch，再用 Lua CAS 写入会话。
   - 跨节点踢线：向旧节点发送 `iot.node.{node}.ctl` 指令。
   - 会话不跨节点保持（clean start），离线下发统一走 command 的离线队列（`iot:cq:*`）。
   - 节点租约过期后，由 leader 回收该节点的会话，并生成离线事件（node_down）。
   - 下行通过 `iot.down.{node}` 请求-应答，回执为 WRITTEN / NOT_SUBSCRIBED / NO_SESSION / RATE_LIMITED。
4. **提交点**：QoS1 消息在 UPLINK 收到 JetStream PubAck 后才回 PUBACK（P0 技术验证 ①）。
5. **防护**：accept 令牌桶（按 IP 与租户）、TLS 使用 ECDSA 并开启会话恢复、单设备消息速率与报文大小上限、租户连接配额、黑名单、分批摘流（设计文档 §5.7）。

设备重连到新节点时的踢线流程：

```mermaid
sequenceDiagram
  participant D as 设备
  participant B as connector 节点 B（新）
  participant V as Valkey 会话注册表
  participant A as connector 节点 A（旧）
  D->>B: CONNECT
  B->>B: 认证（本地缓存 + singleflight + 负缓存）
  B->>V: INCR epoch，Lua CAS 写入新会话
  V-->>B: 返回旧会话所在节点 A
  B->>A: iot.node.{node}.ctl 踢线（携带新 epoch）
  A->>A: 断开旧连接，忽略 epoch 更小的状态
  B-->>D: CONNACK
  B->>B: 生成 connect 消息，经 processor 产生带 epoch 的 status 事件
```

### 影响

**正面**

- 提交点、认证、ACL、会话、限流全部由平台代码掌控，可以端到端测试。
- 与 NATS、Valkey、OTel 的集成都在同一个 Go 进程内完成，没有额外的跨系统跳转。
- 纯 Go、MIT 许可证，满足构建与许可证约束。

**负面**

- 上游停滞，缺陷需要自己修复和维护。缓解：版本固定、适配层隔离、必要时 fork 到 `third_party/`。
- mochi 不支持集群，会话注册表、踢线、租约、摘流都要自己实现和验证。
- MQTT 5 特性和边界场景（will、会话过期、QoS2 流程、主题别名）需要自行做互通测试。
- 单节点约 8 万连接的性能目标需要压测确认。

### 确认方式

- P0 技术验证 ①：mochi 在 JetStream 确认后再回 PUBACK，并实现跨节点踢线；验证报告以新 ADR 记录。
- 互通测试：使用 paho 客户端覆盖 MQTT 3.1.1 / 5.0（设计文档 §7.9）。
- P2 验收：本机 10 万连接 + 1 万 msg/s 持续 30 分钟零丢失；kill -9 后没有幽灵在线。

### 复审条件

- 压测或互通测试发现 mochi 存在无法通过适配层或补丁解决的缺陷。
- 出现许可证友好、支持所需 hooks 且维护活跃的替代引擎。

## 各方案优缺点

### 自研 connector + mochi-mqtt v2.7.9（选中）

- 优点：平台语义完全可控；复用成熟编解码；纯 Go；MIT 许可证；可嵌入。
- 缺点：上游停滞；集群语义需要自建。

### EMQX

- 优点：集群成熟，功能丰富，性能高。
- 缺点：Erlang/OTP 技术栈与团队和 Go 代码库不匹配；把 PUBACK 推迟到 JetStream 确认之后，需要经 ExHook 等扩展机制做跨进程回调，增加延迟和故障点；需要额外运维一套系统；5.9 版本起开源版与企业版合并，改用 BSL 1.1 许可证，触碰许可证红线。
- 否决理由：许可证与提交点控制两项不满足。

### VerneMQ

- 优点：支持集群。
- 缺点：Erlang 技术栈；社区活跃度低；与平台提交点、会话语义的集成同样困难。
- 否决理由：维护风险与集成成本高。

### HiveMQ Community Edition

- 优点：协议实现完整，Apache-2.0。
- 缺点：Java 技术栈；社区版不支持集群；扩展需要用 Java 编写。
- 否决理由：集群与技术栈不匹配。

### Eclipse Mosquitto

- 优点：轻量、稳定。
- 缺点：C 语言实现；不支持集群（只能桥接）；插件接口为 C，难以承载百万连接下的平台语义。
- 否决理由：扩展性与集成能力不足。

### 从零自研 MQTT 编解码与会话

- 优点：完全掌控。
- 缺点：MQTT 3.1.1 / 5.0 细节多（属性、QoS2 流程、主题别名、流控），工作量和缺陷风险都很高。
- 否决理由：投入产出比低，mochi 已覆盖协议层。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §0、§5.1、§5.6、§5.7、§10、§12
- 规范：[NATS 消息规范](../standards/messaging-nats.md)、[安全规范](../standards/security.md)、[测试规范](../standards/testing.md)
- 相关 ADR：[ADR-0004 NATS JetStream 作为事件总线](0004-nats-jetstream-event-bus.md)、[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)、[ADR-0014 类 Alink 设备协议](0014-alink-style-device-protocol.md)、[ADR-0017 选用 Valkey 替代 Redis](0017-valkey-instead-of-redis.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
