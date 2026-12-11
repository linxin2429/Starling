---
status: 提议
date: 2026-12-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0035 connector 经 device 内部接口取得设备认证上下文（含明文密钥）并在进程内缓存，`dom.device.device.changed` 以 core 广播失效各副本缓存，踢线由 connector 消费 `dom.device.device.access_revoked` 执行

## 背景与问题

设备连接时只携带 `{productKey}.{deviceName}` 与口令签名（设备协议 §2.4）。connector 需要设备的 `deviceSecret` 才能校验 HMAC，DTLS-PSK 还要用它在握手时派生预共享密钥（协议 §2.9）；认证通过后还要检查设备是否禁用（§2.10）。设备与凭证由 device 管理，`deviceSecret` 信封加密存在 device 库中。

- 上线是热路径：connector 节点滚动或网络故障时，十万级设备会在一分钟内重连（总体设计 §5.6「本地缓存 + singleflight + 负缓存」），LAY-43 禁止热路径上逐次同步跨服务调用。
- 禁用、重置密钥、删除必须立即生效：禁用要立即踢线并拒绝后续认证（SEC-44），重置后旧密钥与已签发的 HTTP / CoAP 令牌立即失效（协议 §2.8），删除同样踢线（§11.7）。connector 的缓存在每个副本进程内，失效信号要到达每个副本；而 MQ-19 规定 core 订阅的缓存失效广播只能是 ADR 批准的受控例外（已有 ADR-0026 两项、ADR-0033 一项）。
- 踢线需要知道设备连在哪个节点：会话注册表在 connector 自有的 Valkey 前缀中（总体设计 §5.5），其他服务不能直接访问（LAY-41），只读包装 `pkg/session` 尚不存在。
- connector 认证时不知道租户。ADR-0034 点名 device 的 `(productKey, deviceName)` 会遇到「在租户未知时定位」的问题。

问题：connector 怎样在热路径上取得设备的认证上下文，并在禁用、重置密钥、删除时让全部副本的缓存立即失效、踢掉在线连接？

## 决策驱动因素

- 热路径不逐次同步调用 device；重连风暴时 device 的负载有界。
- 失效与踢线在秒级完成，信号丢失有兜底，重投与乱序不误踢新会话。
- 协议已经规定的校验位置（connector 校验 HMAC、派生 PSK）不变。
- 明文密钥的驻留范围尽量小，可审计、可告警。
- 复用已有模式（ADR-0033 的「权威接口 + 进程内缓存 + 按 revision 失效的广播」），不引入跨服务的 Valkey 访问。
- 不增加不必要的平台级表。

## 备选方案

- A：device 内部接口返回认证上下文（含明文密钥），connector 进程内缓存；`dom.device.device.changed` 以 core 广播失效各副本缓存（MQ-19 第四项受控例外）；踢线由 connector 的 durable 消费者处理 `dom.device.device.access_revoked`，按自己的会话注册表经节点控制 subject 执行；租户按 `productKey` 经 product 的路由定位
- B：密钥不出 device：device 提供「校验签名」与「派生 PSK」接口，connector 每次连接调用
- C：device 把认证上下文写入 Valkey 的共享缓存，connector 直接读取
- D：connector 只用短 TTL 缓存（如 30 秒），不订阅广播
- E：踢线由 device 直接经 `iot.node.{node}.ctl` 发起
- F：device 自建 `(productKey, deviceName)` 平台级路由表（ADR-0034 的模式）

## 决策结果

选择：「A」。connector 本来就要用密钥校验签名与派生 PSK（协议 §2.4、§2.9），把校验搬回 device 会把每次连接变成同步调用（B），而广播失效 + durable 踢线把「缓存一致性」与「有副作用的踢线」分开：前者可丢失、由 TTL 兜底，符合 MQ-19 受控例外的前提；后者需要至少一次送达，走 JetStream durable。租户定位复用 product 已有的路由表，不需要 device 的路由表（F）。

落地约定：

1. **接口**：`iot.device.v1.InternalService.ResolveDeviceAuthContext(product_key, device_name)`（权限码 `device:deviceAuthContext:resolve`，`internal: true`，只接受 SERVICE），调用方白名单只允许 `connector`，device 的配置校验强制这一点。返回 `tenant_id`、`product_id`、`device_id`、`device_secret`（明文，`SENSITIVITY_SECRET`）、`disabled`、`revision`、`credential_revision`。设备不存在、已删除、产品不存在或产品在 device 中有墓碑时统一返回 `DEVICE_NOT_FOUND`（connector 映射为与签名错误相同的原因码，协议 §2.10）；禁用的设备照常返回（`disabled=true`），由 connector 在签名通过后拒绝。接口只读主库。
2. **租户定位**：device 按 `productKey` 经 `pkg/productclient`（ADR-0033 的缓存，product 的 `product_key_route` 是权威）取得租户与产品 ID，再在该租户事务内按 `(product_id, device_name)` 查设备。device 不建平台级路由表；`deviceName` 删除后可以复用，因为它不用于定位租户，且新设备的凭证全部绑定新的 `deviceId`（约定 5）。
3. **缓存与失效广播**：device 对认证可见的变化（创建、禁用、启用、重置密钥、删除）在同一事务内经 outbox 发布 `dom.device.device.changed`（`DomainEvent` + `DeviceChangedPayload{device_id, product_id, product_key, device_name, revision, change, credential_revision}`，`aggregate_version` = 设备 `revision`）。connector 各副本对它建立不带队列组的 core 订阅（MQ-19 第四项受控例外，只用于失效进程内缓存），缓存客户端 `pkg/deviceclient`（P2 由 connector 前置任务交付）遵循 ADR-0033 的协议，并按设备身份区分新旧：按 `(product_key, device_name)` 缓存，每个键记录已观测的 `(device_id, revision)`：`device_id` 相同时广播只提升 revision，回源结果小于它时不写入并重新回源一次，仍小于时以权威结果为准并计数告警；`device_id` 不同（同名设备删除后重建，新设备的 revision 从 1 开始）时视为另一台设备，失效该键的条目并以新值替换已观测值，不比较 revision、不计回退告警（回源结果来自主库，以它为准）。NATS 重连与 slow consumer 时把条目标记为待复核、TTL 内继续使用并限速回源；TTL 5 分钟 ± 10% 抖动；负缓存不超过 30 秒，`CHANGE_CREATED` 无论 revision 大小都清除该键的负缓存；用缓存的密钥校验签名失败时，按键限速回源复核一次（覆盖重置密钥的广播丢失时合法设备用新密钥连接的情况）。缓存的一致性只影响「尽快看到新状态」，吊销的正确性由约定 4 的水位保证，不依赖广播送达。`dom.device.>` 只允许 device 的 NATS 用户发布；data-api 的 DLQ 重放拒绝 `dom.device.device.changed`（它没有 durable 消费者，不会进入 DLQ）。
4. **踢线**：需要断开连接的变化（禁用、重置密钥、删除）另在同一事务内发布 `dom.device.device.access_revoked`（`DeviceAccessRevokedPayload{device_id, product_id, product_key, device_name, reason, revision, credential_revision}`，`reason` 为 `DISABLED` / `CREDENTIAL_RESET` / `DELETED`）。connector 以 durable `connector-dom-device` 消费：先把事件的 `revision` 作为该设备的**吊销水位**写入 connector 自有的 Valkey（按 `device_id` 单独存键，不放在按 clientId 组织的会话注册表条目中，同名设备删除后重建时新旧设备的水位互不覆盖；事件只提升水位；设备不在线时同样写入；TTL 不短于 HTTP / CoAP 令牌的最长有效期（7 天，协议 §2.8）加认证缓存 TTL；键布局与集群下的 hash tag 由 connector 设计给出），再查会话注册表，经 `iot.node.{node}.ctl` 让所在节点断开（MQTT 5 原因码 0x98，`reason` 取 `disabled` / `credential_reset` / `deleted`，不防抖，协议 §11.7）；会话建立时读到的设备 `revision` 不小于事件的 `revision` 时不踢（该会话已基于新状态认证，避免重投误踢合法的重连）。任何副本建立 MQTT 会话时，在已有的「INCR epoch + Lua CAS 写会话」中按本次认证所用上下文的 `device_id` 读取水位并比较 `revision`，低于水位即拒绝写入、绕过缓存回源后重新认证；HTTP / CoAP 令牌的校验同样比较水位（实现由 connector 设计给出）。由此「水位写入之后不能再基于旧上下文建立会话，水位写入之前建立的会话随后被踢」，某个副本漏收 `device.changed` 或条目处于待复核状态都不影响吊销。

   - **水位的纠偏**：绕过缓存从主库回源后，权威结果与水位属于同一 `device_id` 而 `revision` 仍低于水位时（伪造的 `access_revoked`、权威库主库切换或 PITR 丢失了已发布事件的事务），以权威结果为准：把水位下调为权威 `revision`，设备未禁用且凭证一致时允许建立会话，并计数告警（`iot_connector_revocation_watermark_regressions_total`）。与 ADR-0033 处理权威 revision 回退的规则相同；被真实吊销的设备不受影响，因为权威结果本身就是禁用、新凭证或不存在。
   - **投递与兜底**：`connector-dom-device` 的 MaxDeliver 取 20（MQ-50 建议有副作用的消费者取 5，偏差理由：吊销的正确性依赖它送达，写水位与踢线都按 revision 幂等，提高投递次数以容忍约 30 分钟的 connector Valkey 或节点控制故障），进入 DLQ 时发 critical 告警，runbook 要求立即重放。另有不依赖这个 durable 的兜底：connector 回源或经 `device.changed` 广播刷新认证上下文时，若发现 `disabled=true`、`credential_revision` 变化、`device_id` 变化或结果为不存在，就断开本节点上基于旧上下文建立的会话（广播送达每个副本，副本只处理本节点的会话）。
   - Valkey 数据丢失时水位随之丢失，connector 在检测到状态丢失时让各副本清空认证缓存（与 epoch 单调的处理同属 connector 前置任务）。
5. **令牌与 epoch**：connector 签发的 HTTP / CoAP 令牌绑定 `device_id` 与 `credential_revision`，校验时与缓存及吊销水位比较，重置后旧令牌立即失效；同名设备重建后旧令牌因 `device_id` 不同而失效。会话 epoch 对同一设备必须单调，包括 Valkey 数据丢失之后（device 的状态落库按 epoch 合并，ADR-0008 约定 7）。
6. **密钥的驻留**：明文只在 device 的响应与 connector 进程内存中；connector 不落盘、不写 Valkey、不写日志；device 与 connector 都按调用方 / 结果计数，异常的批量读取告警（`IotDeviceAuthContextBurst`）。
7. **规范**：MQ-19 增加第四项受控例外并登记到 messaging-nats.md 第 9 节；第 13 节登记 device 与 connector 的授权；本 ADR 被否决时，device 的事件契约（`device.changed`、`access_revoked`）在 P2 connector 落地前按新决策修订。

### 影响

**正面**

- 认证的热路径只有进程内查找；重连风暴时只有缓存未命中的设备回源，device 的负载随 TTL 与广播失效有界。
- 失效（可丢失、TTL 兜底）与踢线（至少一次、可重投）分别使用合适的传输；踢线与吊销水位都不依赖广播送达，广播丢失只推迟「看到新状态」，不会让被吊销的设备重新上线。
- 按 `(device_id, revision)` 判断新旧，删除后同名重建（D2 允许名称复用）不产生假的 revision 回退告警，也不会让旧设备的缓存条目压住新设备。
- 不引入 device 访问 connector 的 Valkey、不增加平台级路由表，服务边界与 LAY-41 不变。

**负面**

- 明文 `deviceSecret` 离开 device：被攻破的 connector 能读出它缓存过或能查询到的设备密钥。缓解：调用方白名单只有 connector、配置校验强制、按调用方计数与告警、缓存只在内存；这一暴露由协议的校验位置决定（方案 B 也必须把 PSK 交给 connector）。
- MQ-19 的受控例外增加到四项，评审需要识别。缓解：与 ADR-0033 使用同一协议与同一类实现（`pkg/mq/broadcast`），订阅端只做内存失效。
- 吊销水位让每次建立 MQTT 会话多一次水位比较（在已有的 Lua CAS 中完成，不增加往返），HTTP / CoAP 令牌校验需要读取水位；Valkey 数据丢失时水位丢失，依赖 connector 清空认证缓存兜底。
- 认证上下文依赖 product 的路由（经缓存）：product 不可用且缓存未命中时新设备无法认证。缓解：产品配置缓存 TTL 5 分钟并在重连时标记待复核而不清空；connector 对 `UNAVAILABLE` 返回「认证依赖不可用」（0x88 / 0x89），设备退避重连。

### 确认方式

- device：集成测试断言禁用、启用、重置、删除各自在同一事务内写出约定的 `device.changed` 与 `access_revoked`；认证上下文对不存在、已删除、墓碑产品返回相同原因；配置校验拒绝把 `deviceAuthContext:resolve` 授予 connector 以外的服务。
- connector（P2）：禁用、重置、删除后 5 秒内设备被踢且不能重新上线，包括某个副本漏收 `device.changed` 广播或条目处于待复核状态时（该副本也不能用旧上下文或旧令牌重新认证）；重投的 `access_revoked` 不踢掉已用新状态认证的会话；删除后同名重建：新设备立即可以上线且不计回退告警，删除、重建、禁用新设备都发生在缓存 TTL 内时旧上下文被拒；水位高于权威 revision 时设备在一次回源后可以上线并产生告警；connector 的 Valkey 不可用数分钟后恢复，期间的禁用仍然生效；广播丢失时 TTL 内恢复；Valkey 清空后 epoch 仍单调、认证缓存被清空。
- X.509（P2，device 设计附录 A D-N-23）：connector 按证书指纹从 pki 取得绑定的 `device_id` 并与认证上下文的 `device_id` 比较，删除后同名重建时旧证书连接被拒；本 ADR 的「按 `device_id` 区分新旧设备」对证书认证由这一核对兑现。

### 复审条件

- 安全评审不接受明文密钥离开 device（届时评估「device 签发派生凭据」或在 connector 侧引入 HSM）。
- connector 副本数增长使广播量成为瓶颈（例如导入高峰每秒数千条 × 上百个副本）。

## 各方案优缺点

### 方案 A

- 优点：热路径无同步调用；失效与踢线可靠性各自满足；与 ADR-0033 同构，可复用实现与告警。
- 中性：P1 只有 device 侧，connector 在 P2 按约定接入。
- 缺点：明文密钥驻留在 connector 内存；新增一项 MQ-19 例外。

### 方案 B

- 优点：`deviceSecret` 不离开 device。
- 缺点：每次连接（含重连风暴）都同步调用 device，违反 LAY-43，device 成为上线吞吐的瓶颈与单点；DTLS-PSK 握手仍需要把派生出的 PSK 交给 connector，它与密钥同样敏感；HTTP / CoAP 令牌的签发也要同步依赖 device。否决。

### 方案 C

- 优点：connector 读取简单。
- 缺点：明文或可解密的密钥落在 Valkey 中，暴露面更大；device 写 connector 的 key 前缀违反 LAY-41 与 key 归属；Valkey 丢失时全部设备同时回源。否决。

### 方案 D

- 优点：不需要新的广播例外。
- 缺点：禁用后的设备在 TTL 内可以重新上线（踢线后立即重连成功），不满足 SEC-44「拒绝后续认证」；TTL 越短，重连风暴时 device 的负载越大。否决。方案 A 中广播同样可能丢失，A 用约定 4 的吊销水位补上这一点，而 D 没有任何吊销信号。

### 方案 E

- 优点：踢线不经 connector 的消费者。
- 缺点：device 需要读取 connector 的会话注册表才能知道节点（LAY-41），`pkg/session` 不存在；节点控制是 connector 的内部协议。否决。

### 方案 F

- 优点：认证路径不依赖 product。
- 缺点：`productKey` 已有全局路由表，再建一张会重复保存租户路由并增加平台级表；`deviceName` 不需要全局唯一。否决。

## 相关链接

- 设计文档：[device 设计](../design/device.md) D2、D8、§6.4、§6.7、§10；[product 设计](../design/product.md) §6.3；[总体设计](../architecture/platform-design.md) §5.5、§5.6
- 协议：[设备协议](../protocol/device-protocol-v1.md) §2.4、§2.8、§2.9、§2.10、§11.7
- 规范：MQ-19、MQ-65（[NATS 消息规范](../standards/messaging-nats.md)）、LAY-41、LAY-43、SEC-44
- 相关 ADR：ADR-0008、ADR-0026、ADR-0033、ADR-0034
- 改动记录：[0057](../0057-device-design-and-contracts.md)
