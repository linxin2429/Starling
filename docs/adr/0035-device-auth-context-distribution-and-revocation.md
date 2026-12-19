---
status: 已接受
date: 2026-12-19
decision-makers: 仓库所有者 + 架构组
---

# ADR-0035 connector 经 device 内部接口取得设备认证上下文（含明文密钥）并在进程内缓存，`dom.device.device.changed` 以 core 广播失效各副本缓存，踢线由 connector 消费 `dom.device.device.access_revoked` 执行

## 背景与问题

设备连接时只携带 `{productKey}.{deviceName}` 与口令签名（设备协议 §2.4）。connector 需要设备的 `deviceSecret` 才能校验 HMAC，DTLS-PSK 还要用它在握手时派生预共享密钥（协议 §2.9）；认证通过后还要检查设备是否禁用（§2.10）。设备与凭证由 device 管理，`deviceSecret` 信封加密存在 device 库中。

- 上线是热路径：P2 的目标是单机 10 万连接（总体设计 §10），connector 节点重启或网络故障时这些设备集中重连（device 设计 §12 按「一个节点重启后其设备在 60 秒内全部回源」估算）。总体设计 §5.6 规定认证使用「本地缓存 + singleflight + 负缓存」，LAY-43 禁止热路径上逐次同步跨服务调用。
- 禁用、重置密钥、删除必须立即生效：禁用要立即踢线并拒绝后续认证（SEC-44），重置后旧密钥与已签发的 HTTP / CoAP 令牌立即失效（协议 §2.8），删除同样踢线（§11.7）。设备经 MQTT、HTTP / CoAP 令牌、DTLS-PSK（CoAP 与 LwM2M）以及网关代理的子设备会话接入（协议 §2.8、§2.9、§9.4、§13），吊销要覆盖全部路径。connector 的缓存在每个副本进程内，失效信号要到达每个副本；而 MQ-19 规定 core 订阅的缓存失效广播只能是 ADR 批准的受控例外（已有 ADR-0026 两项、ADR-0033 一项）。
- 踢线需要知道设备连在哪个节点：会话注册表在 connector 自有的 Valkey 前缀中（总体设计 §5.5），其他服务不能直接访问（LAY-41），只读包装 `pkg/session` 尚不存在。
- connector 认证时不知道租户，进程内缓存因此无法按 SEC-55 以租户为键。`productKey` 已由 product 的平台级路由表 `product_key_route` 定位租户（ADR-0034），需要决定 device 是否另建 `(productKey, deviceName)` 路由表。
- 明文密钥要离开 device，需要说明它与 SEC-25（明文只在创建或重置时返回一次，查看需单独权限码并审计）的关系，以及在 connector 内存中驻留的边界。

问题：connector 怎样在热路径上取得设备的认证上下文，并在禁用、重置密钥、删除时让全部副本的缓存失效、踢掉各种接入方式下的在线会话，且在信号丢失或 Valkey 状态丢失时不放行被吊销的设备？

## 决策驱动因素

- 热路径不逐次同步调用 device；重连风暴与稳态下 device 的回源负载有界。
- 失效与踢线在秒级完成；广播丢失、durable 中断与 Valkey 状态丢失都有检测或兜底，已建立会话的吊销有不依赖 durable 的时间上限；重投与乱序不误踢新会话。
- 协议已经规定的校验位置（connector 校验 HMAC、派生 PSK）不变。
- 明文密钥的驻留范围与驻留时间尽量小；读取可按调用方计量与追溯，异常时告警。
- 复用已有模式：ADR-0033 的「权威接口 + 进程内缓存 + 按 revision 失效的广播」，ADR-0031 的状态丢失检测与 fail closed；不引入跨服务的 Valkey 访问。
- 不增加不必要的平台级表。

## 备选方案

- A：device 内部接口分发认证上下文（含明文密钥）+ connector 进程内缓存 + core 广播失效 + durable 踢线与吊销水位
- B：密钥不出 device，connector 每次连接调用 device 校验签名、派生 PSK
- C：device 把认证上下文写入共享 Valkey，connector 直接读取
- D：connector 只用短 TTL 缓存，不订阅广播
- E：device 直接经 `iot.node.{node}.ctl` 踢线
- F：device 自建 `(productKey, deviceName)` 平台级路由表

## 决策结果

选择：「A」。connector 本来就要用密钥校验签名与派生 PSK（协议 §2.4、§2.9），把校验搬回 device 会把每次连接变成同步调用（B）。A 把「缓存一致性」与「有副作用的吊销」分开：失效广播至多一次、可以丢失，由 TTL 与按 revision 比较兜底，符合 MQ-19 受控例外的前提；吊销需要至少一次送达，走 JetStream durable，并以 connector 自有 Valkey 中持久化的吊销水位阻止基于旧上下文建立新会话；已建立的会话另由 TTL 到期时的主动回源复核，durable 与广播同时失效时吊销仍有上限。租户定位复用 product 已有的路由表，不需要 device 的路由表（F）。

适用范围：本 ADR 约束 connector 的全部接入路径，包括 MQTT（P2 connector-mqtt）、HTTP / CoAP 令牌、DTLS-PSK 与 LwM2M（connector-coap，P6），以及网关子设备会话（P4，device 设计附录 A D-N-7）。各路径在各自的交付阶段实现，遵守同一套缓存、水位与踢线语义。

落地约定：

1. **接口**：`iot.device.v1.InternalService.ResolveDeviceAuthContext(product_key, device_name)`（权限码 `device:deviceAuthContext:resolve`，`internal: true`，只接受 SERVICE），调用方白名单只允许 `connector`，device 的配置校验强制这一点。返回 `tenant_id`、`product_id`、`device_id`、`device_secret`（明文，`SENSITIVITY_SECRET`）、`disabled`、`revision`、`credential_revision`。设备不存在、已删除、产品不存在或产品在 device 中有墓碑时统一返回 `DEVICE_NOT_FOUND`（connector 映射为与签名错误相同的原因码，协议 §2.10）；禁用的设备照常返回（`disabled=true`），由 connector 在签名通过后拒绝。接口只读主库。
2. **租户定位**：device 按 `productKey` 经 `pkg/productclient`（ADR-0033 的缓存，product 的 `product_key_route` 是权威，ADR-0034）取得租户与产品 ID，再在该租户事务内按 `(product_id, device_name)` 查设备。device 不建平台级路由表；`deviceName` 删除后可以复用，因为它不用于定位租户，且新设备的凭证全部绑定新的 `deviceId`（约定 5）。
3. **缓存与失效广播**：device 对认证可见的变化（创建、禁用、启用、重置密钥、删除）在同一事务内经 outbox 发布 `dom.device.device.changed`（`DomainEvent` + `DeviceChangedPayload{device_id, product_id, product_key, device_name, revision, change, credential_revision}`，`aggregate_version` = 设备 `revision`）。connector 各副本对它建立不带队列组的 core 订阅（MQ-19 第四项受控例外，只用于失效进程内缓存）。缓存客户端 `pkg/deviceclient`（P2 由 connector 前置任务交付）遵循 ADR-0033 的协议，并按以下规则工作：
   - **键与租户**：按 `(product_key, device_name)` 缓存。认证时还不知道租户，键无法包含租户，这是 SEC-55「进程内缓存的 key 必须包含租户」的例外，理由是 `productKey` 全平台唯一且永不复用（product 的 `product_key_route` 唯一约束保证，product 设计 D1、ADR-0034），一个键只属于一个租户；ADR-0033 按 `productKey` 缓存产品配置依据同一理由。缓存值带 `tenant_id`，命中后的 ACL、会话与事件处理都在该租户内进行。
   - **新旧判断**：每个键记录已观测的 `(device_id, revision)`。`device_id` 相同时广播只提升 revision，回源结果小于它时不写入缓存并重新回源，按 ADR-0033 约定 2 的规则判定：只有重新回源的结果仍小于回源开始时的已观测值，才以权威结果为准、重置已观测值并计数告警（回源期间到达更大的广播属于正常竞态，一次读取最多回源 3 次，第 3 次仍被超过时返回结果但不写缓存）；`device_id` 不同（同名设备删除后重建，新设备的 revision 从 1 开始）时视为另一台设备，失效该键的条目并以新值替换已观测值，不比较 revision、不计回退告警（回源结果来自主库，以它为准）。
   - **TTL 与复核**：TTL 5 分钟 ± 10% 抖动。NATS 重连与 slow consumer 时把条目标记为待复核、TTL 内继续使用并限速回源。负缓存不超过 30 秒，`CHANGE_CREATED` 无论 revision 大小都清除该键的负缓存。用缓存的密钥校验签名失败或 DTLS-PSK 握手失败时，按键限速回源复核一次（覆盖重置密钥的广播丢失时合法设备用新密钥连接的情况）。
   - **容量上限**：正缓存、负缓存与已观测表都是有界 LRU，容量可配置，淘汰按类别计数。正缓存容量不小于本节点的连接上限，使在线设备的条目通常常驻；已观测表沿用 ADR-0033 的有界 LRU，容量不小于正缓存容量。负缓存单独设上限，只接收 `productKey` 存在（经 `pkg/productclient` 确认）的键，并受准入限速（总体设计 §5.6，0x9F）与按 `productKey` 的回源限速约束，合法 `productKey` 下的随机 `deviceName` 也不能使它无界增长。默认值由 connector 设计按每节点连接数估算，P2 压测确认。淘汰只增加回源次数：已观测值被淘汰后的旧值回填只会推迟看到新状态，吊销由约定 4 保证。
   - **广播的作用**：缓存的一致性只影响「尽快看到新状态」，吊销的正确性由约定 4 的水位与主动复核保证，不依赖广播送达。
   - **发布权**：`dom.device.>` 只授予 device 的 NATS 用户发布。唯一例外是 data-api 的 DLQ 重放（MQ-65 的补充）：它可以重放 `access_revoked`（伪造的后果由约定 4 的水位纠偏限定），但被拒绝发布 `dom.device.device.changed`（它没有 durable 消费者，不会进入 DLQ）。
4. **踢线与吊销水位**：需要断开连接的变化（禁用、重置密钥、删除）另在同一事务内发布 `dom.device.device.access_revoked`（`DeviceAccessRevokedPayload{device_id, product_id, product_key, device_name, reason, revision, credential_revision}`，`reason` 为 `DISABLED` / `CREDENTIAL_RESET` / `DELETED`）。device 的 outbox relay 把这个 subject 列为优先 subject，导入等大批量 `device.changed` 积压时吊销不排在后面。connector 以 durable `connector-dom-device` 消费，每条事件依次执行：
   1. **写水位**：把事件的 `revision` 作为该设备的吊销水位写入 connector 自有的 Valkey。水位按 `device_id` 单独存键，不放在按 clientId 组织的会话注册表条目中，同名设备删除后重建时新旧设备的水位互不覆盖；键中带租户段（SEC-55；消费时取事件的租户，建立会话时取认证上下文的 `tenant_id`，校验令牌时取令牌记录的租户）。事件只提升水位；设备不在线时同样写入；TTL 不短于 HTTP / CoAP 令牌的最长有效期（7 天，协议 §2.8）加认证缓存 TTL。水位、代标记（见下文「状态丢失」）与该设备的会话键位于同一个 hash slot，具体键布局由 connector 设计给出。
   2. **持久化**：写入后在同一连接上执行 `WAITAOF`（本地落盘，并在配置数量的副本上 fsync；生产环境至少 1 个副本），成功后才踢线与 ack，与 ADR-0031 约定 7 相同。计数不足或 Valkey 未开启 AOF 时不 ack，按退避重投（fail closed）。
   3. **踢线**：查会话注册表。只有会话登记的 `device_id` 等于事件的 `device_id`，且会话认证所用上下文的 `revision` 小于事件的 `revision` 时才断开；同名设备重建后的新会话（`device_id` 不同）与已基于新状态认证的会话都不踢，`device_id` 不同时只写水位并 ack。会话注册表条目因此要登记认证所用的 `device_id` 与 `revision`。断开不防抖（协议 §11.7），本节点的会话直接断开，其他节点经 `iot.node.{node}.ctl` 通知所在节点，按会话类型执行：
      - MQTT：MQTT 5 发 DISCONNECT 0x98，`reason` 取 `disabled` / `credential_reset` / `deleted`；MQTT 3.1.1 直接关闭连接。
      - DTLS-PSK 会话与 LwM2M 注册：关闭 DTLS 会话并移除注册。
      - 网关子设备会话：只注销子设备会话，不断开网关连接，按协议 §9.8 通知网关，子设备的下线原因见协议 §9.7。
   4. **建立会话时比较水位**：任何基于设备凭证建立会话的路径，即 MQTT CONNECT、HTTP `POST /v1/auth` 与 CoAP `POST /auth` 换取令牌、DTLS-PSK 的完整握手与会话恢复、LwM2M Register 与队列模式唤醒（新 epoch）、`combine/login` 与 `batch_login`，都在以 Lua CAS 写会话注册表的同一段脚本中（ADR-0020 的会话接管时序；epoch 在此之前已按 ADR-0020 落地约定 4 的 epoch 脚本生成），按本次认证所用上下文的 `device_id` 读取水位与代标记并比较 `revision`；低于水位即拒绝写入，绕过缓存回源后重新认证。换取令牌时，这段脚本成功之后才向设备返回令牌，令牌绑定的签发 `revision` 与代号取自这一次比较；脚本拒绝时不签发令牌、不写会话。DTLS-PSK 在握手完成后、处理第一个请求之前完成这一步，低于水位时关闭 DTLS 会话。DTLS Connection ID 带来的 NAT 重绑定不是新会话，不比较。已签发令牌在后续请求中的校验见约定 5。

   由此「水位写入之后不能再基于旧上下文建立会话，水位写入之前建立的会话随后被踢」，某个副本漏收 `device.changed` 或条目处于待复核状态都不影响吊销。

   - **水位的纠偏**：绕过缓存从主库回源后，权威结果与水位属于同一 `device_id` 而 `revision` 仍低于水位时（伪造的 `access_revoked`、权威库主库切换或 PITR 丢失了已发布事件的事务），以权威结果为准：把水位下调为权威 `revision`，设备未禁用且凭证一致时允许建立会话，并计数告警（`iot_connector_revocation_watermark_regressions_total`）。与 ADR-0033 处理权威 revision 回退的规则相同；被真实吊销的设备不受影响，因为权威结果本身就是禁用、新凭证或不存在。
   - **投递与 DLQ**：`connector-dom-device` 的 MaxDeliver 取 20（MQ-50 对有副作用的消费者默认取 5，偏差理由：吊销依赖它送达，写水位与踢线都按 revision 幂等，提高投递次数以容忍约 30 分钟的 connector Valkey 或节点控制故障）。消息进入 DLQ 时发 critical 告警，runbook 要求立即重放；同时经 `pkg/mq.ConsumerSpec.OnDeadLetter` 覆盖全部代标记（见「状态丢失」），使漏写的水位不会放行旧上下文。
   - **在线会话的主动复核**：本节点按在线会话安排复核。每个会话所依据的认证上下文在缓存 TTL 到期时由本节点主动回源一次，不等待该设备下一次连接；会话记录所依据的 `device_id`、`revision` 与 `credential_revision`，条目被 LRU 淘汰时复核照常进行；待复核状态的条目同样在限速下回源。回源或收到 `device.changed` 广播时，若发现 `disabled=true`、`credential_revision` 变化、`device_id` 变化或结果为 `DEVICE_NOT_FOUND`，就断开本节点上基于旧上下文建立的会话；回源返回 `UNAVAILABLE` 时保留会话并退避重试，不当作吊销。广播不带队列组，每个副本都订阅，但它至多一次、可能丢失，不能作为吊销的保证；主动复核使 durable 停止且广播丢失时，已建立会话的吊销仍有约一个 TTL 的上限（5 分钟加 10% 抖动，再加回源限速的排队），正常路径仍由 durable 在秒级完成。稳态回源量约为「在线设备数 / TTL」：10 万在线连接约 333 次/秒，加上缓存未命中与广播触发的回源，低于 device 设计 §12 估算的单副本容量（约 8000 次/秒）。
   - **状态丢失**（参照 ADR-0031 的 fail closed）：
     - 检测：每个存放水位的 hash slot 有一个代标记（无 TTL，值为随机代号，以 `SET NX` 初始化），与该 slot 的水位、会话键一同丢失。部署的 Valkey 使用 `maxmemory-policy noeviction`（`deploy/valkey/valkey.conf`），不会单独淘汰其中的键。上文第 4 步的 Lua 一并读取代标记，缺失时以新代号初始化，并返回当前代号。
     - 处置：缓存条目与令牌记录最近一次与水位比较时读到的代号。代号变化即视为水位可能已丢失：条目绕过缓存回源后才能继续使用，令牌一律失效（HTTP 401 / CoAP 4.01，设备重新换取，协议 §2.8）。已建立的会话由主动复核在一个 TTL 内复核。
     - 部分丢失：第 2 步的 `WAITAOF` 保证已 ack 的水位已在本地落盘并在副本上 fsync，主机宕机与主从切换不会丢失它们。
     - durable 缺口：`connector-dom-device` 以 `DeliverNew` 创建。durable 将新建或存在序号缺口（`AckFloor.Stream + 1 < DOMAIN.State.FirstSeq`）时，经 `pkg/mq.ConsumerSpec.OnGap` 在创建或拉取之前覆盖全部代标记；回调失败则不创建、不拉取，退避重试（与 ADR-0031 约定 3 相同）。
     - Valkey 不可用：写会话与校验令牌读不到水位时一律拒绝（MQTT 回 0x88 / 0x89，HTTP / CoAP 回 503 / 5.03，协议 §2.10），不放行。
5. **令牌与 epoch**：connector 签发的 HTTP / CoAP 令牌绑定 `tenant_id`、`device_id`、`credential_revision`、签发时的设备 `revision` 与代号。校验时与认证上下文、吊销水位比较：`device_id` 或 `credential_revision` 与上下文不一致、上下文为禁用、签发时的 `revision` 低于水位、代号已变化，任一成立即失效。因此禁用、重置密钥、删除后旧令牌立即失效，禁用后再启用也不会让旧令牌恢复有效；同名设备重建后旧令牌因 `device_id` 不同而失效。会话 epoch 对同一设备必须单调，包括 Valkey 数据丢失之后（device 的状态落库按 epoch 合并，ADR-0008 约定 7；生成方式见 ADR-0020 落地约定 4）。
6. **密钥的驻留与审计**：
   - **驻留位置**：明文只出现在 device 的响应与 connector 进程内的正缓存条目中，校验签名、派生 PSK 时临时使用；派生的 PSK 只在握手期间使用，不另行保存；会话、会话注册表与令牌只保存 `device_id`、`revision`、`credential_revision` 与代号。条目过期或被淘汰后不再保留对明文的引用。只用 X.509 认证的连接为取得租户与 `device_id` 回源时（device 设计附录 A D-N-23），条目不保留 `device_secret`；同一设备之后改用口令签名或 PSK 时再回源一次。
   - **不外泄**：明文不落盘、不写 Valkey、不进入日志、错误信息、trace 属性与事件（字段标注 `SENSITIVITY_SECRET`，日志经 `log.Secret` 脱敏，LOG-51）。生产环境不设置 `GOTRACEBACK=crash`，容器的 `RLIMIT_CORE` 为 0，pprof 与调试端点默认关闭（observability.md 管理端口），进程内存不会以 core dump 的形式落盘。Go 的字符串与 `[]byte` 副本无法可靠清零，这是已接受的剩余风险。
   - **与 SEC-25 的关系**：`ResolveDeviceAuthContext` 是验签所必需的服务间解析，不属于 SEC-25 所说的人工「查看密钥」。它与 iam 的 `ResolveAccessKey`（iam 设计 Q11）采用同样的控制：单独的权限码 `device:deviceAuthContext:resolve`；只授予 connector 并由配置校验强制；只接受 SERVICE 主体；结果只在调用方的内存中缓存。
   - **审计方式**：不逐次写业务审计，每次连接写一条审计的量级与热路径不相容。读取的可追溯性由三部分组成：谁能读取由 device 的 `internal.callers` 配置决定，配置变更经评审与部署记录；每次读取按调用方、方法与结果计入 `iot_device_internal_calls_total{caller,method,result}` 与 `iot_device_auth_context_lookups_total{result}`，经 Prometheus / Thanos 保留，可按调用方与时间窗追溯读取量；被拒绝的调用（`IotDeviceInternalCallsDenied`）与读取突增（`IotDeviceAuthContextBurst`）告警。
7. **规范与部署前提**：
   - MQ-19 增加第四项受控例外并登记到 messaging-nats.md 第 9 节；第 13 节登记 device 与 connector 的授权。
   - SEC-25 增加对验签所需的服务间解析接口的说明（同时覆盖本 ADR 与 iam `ResolveAccessKey`）；SEC-55 登记「按全局唯一且能确定租户的路由键缓存」的例外。
   - 部署 `connector-dom-device` 之前：connector 按 MQ-64 改用独立的 NATS 用户与口令，授权与 messaging-nats.md 第 13 节的 connector 行一致；共用的 `SERVICE_PERMISSIONS` 拒绝 `connector-dom-device` 的 consumer API（`$JS.API.CONSUMER.{CREATE,DURABLE.CREATE,DELETE,MSG.NEXT}.DOMAIN.connector-dom-device`，含带过滤 subject 的 CREATE 形式）与 ack（`$JS.ACK.DOMAIN.connector-dom-device.>`），以及 `iot.node.*.ctl` 的发布与订阅。节点控制只授予 connector：踢线与摘流都由 connector 执行（总体设计 §2），connector 发布 `iot.node.*.ctl`（跨节点接管踢线与吊销踢线），只订阅本节点的 `iot.node.<自身节点>.ctl`；command 等其他服务不授予，local-environment.md 第 8 节的按服务授权表按此登记；`make smoke` 增加越权用例。`dom.device.device.changed` 的订阅不做限制：它是 core 广播，其他订阅者不影响 connector 收到消息，载荷也不含密钥，与 `dom.product.product.changed` 相同。

### 影响

**正面**

- 认证的热路径只有进程内查找；稳态回源约为「在线设备数 / TTL」（10 万连接约 333 次/秒），冷启动受准入限速约束。
- 失效（可丢失、TTL 兜底）与吊销（至少一次、可重投、写入持久化）分别使用合适的传输；广播丢失只推迟「看到新状态」，不会让被吊销的设备重新上线；水位丢失可被检测并 fail closed；durable 与广播同时失效时，已建立会话的吊销仍有约一个 TTL 的上限。
- 按 `(device_id, revision)` 判断新旧，踢线也比较 `device_id`：删除后同名重建（D2 允许名称复用）不产生假的 revision 回退告警，旧设备的缓存条目不会压住新设备，旧设备迟到的吊销事件也不会踢掉新设备。
- 不引入 device 访问 connector 的 Valkey、不增加平台级路由表，服务边界与 LAY-41 不变。

**负面**

- 明文 `deviceSecret` 离开 device：被攻破的 connector 能读出它缓存过或能查询到的设备密钥。缓解：调用方白名单只有 connector、配置校验强制、按调用方计数与告警、缓存只在内存且有上限、不进入 core dump；这一暴露由协议的校验位置决定（方案 B 也必须把 PSK 交给 connector）。剩余风险：慢速的批量读取（例如每秒十几次持续读取）不会触发按突增设计的 `IotDeviceAuthContextBurst`，发现它依赖 connector 主机与集群的入侵检测；Go 内存中的明文无法可靠清零。
- MQ-19 的受控例外增加到四项，评审需要识别。缓解：与 ADR-0033 使用同一协议与同一类实现（`pkg/mq/broadcast`），订阅端只做内存失效。
- 每次建立会话多读一次水位与代标记（在已有的 Lua CAS 中完成，不增加往返）；HTTP / CoAP 令牌校验需要读取水位；水位写入后等待 `WAITAOF`，everysec 下每条吊销最多再加约 1 秒，仍在 5 秒内。代标记被覆盖（Valkey 数据丢失、durable 缺口、DLQ）后，相应 slot 的缓存条目在下一次使用时全部回源，HTTP / CoAP 设备各重新换取一次令牌。
- 主动复核使 device 的稳态回源从「只在缓存未命中时」变为约「在线设备数 / TTL」。durable 停止且广播丢失时，在线会话最晚约一个 TTL 后才被踢，正常路径下 SEC-44 的「立即踢线」仍由 durable 秒级完成；复核期间 device 不可用时会话保留，上限顺延到 device 恢复后的下一次复核。
- 认证上下文依赖 product 的路由（经缓存）：product 不可用且缓存未命中时新设备无法认证。缓解：产品配置缓存 TTL 5 分钟并在重连时标记待复核而不清空；connector 对 `UNAVAILABLE` 返回「认证依赖不可用」（0x88 / 0x89），设备退避重连。

### 确认方式

- device：集成测试断言禁用、启用、重置、删除各自在同一事务内写出约定的 `device.changed` 与 `access_revoked`，relay 优先发布 `access_revoked`；认证上下文对不存在、已删除、墓碑产品返回相同原因；配置校验拒绝把 `deviceAuthContext:resolve` 授予 connector 以外的服务。
- connector（P2，MQTT）：
  - 禁用、重置、删除后 5 秒内设备被踢且不能重新上线，包括某个副本漏收 `device.changed` 广播或条目处于待复核状态时（该副本也不能用旧上下文或旧令牌重新认证）。
  - 重投的 `access_revoked` 不踢掉已用新状态认证的会话；同名设备删除后重建并上线，再重投旧设备的 `access_revoked`，新会话不被踢。
  - 删除后同名重建：新设备立即可以上线且不计回退告警；删除、重建、禁用新设备都发生在缓存 TTL 内时旧上下文被拒。
  - 水位高于权威 revision 时设备在一次回源后可以上线并产生告警。
  - durable 停止且广播被丢弃时，已建立的会话在一个 TTL（含抖动）内被踢。
  - connector 的 Valkey 不可用数分钟后恢复，期间的禁用仍然生效；Valkey 不可用期间上线与令牌校验被拒绝。
  - 删除代标记（模拟 Valkey 数据丢失）或删除 durable 后重启时，漏收广播的副本不能用旧上下文或旧令牌上线；`appendonly no` 时消费者不 ack。
  - 禁用后再启用，禁用前签发的令牌被拒。
  - 随机 `deviceName` 的连接请求下负缓存不超过上限，淘汰被计数。
  - 广播丢失时 TTL 内恢复；Valkey 清空后 epoch 仍单调。
  - `make smoke`：共用口令用户拉取或 ack `connector-dom-device` 被拒，发布 `iot.node.x.ctl` 被拒。
- connector-http、connector-coap（P6）与网关子设备（P4）：禁用、重置、删除后，漏收广播的副本拒绝用旧上下文换取 HTTP / CoAP 令牌，不写会话，回源后按权威结果处理；重置密钥后，漏收广播的副本拒绝旧 PSK 握手，新 PSK 在一次回源后握手成功；吊销后 DTLS 会话与 LwM2M 注册被关闭；子设备被吊销时只注销子设备会话，网关保持在线并收到通知。
- X.509（P2，device 设计附录 A D-N-23，ADR-0039）：connector 按证书指纹从 pki 取得绑定的 `device_id` 并与认证上下文的 `device_id` 比较，删除后同名重建时旧证书连接被拒；本 ADR 的「按 `device_id` 区分新旧设备」对证书认证由这一核对兑现。

### 复审条件

- 安全评审不接受明文密钥离开 device（届时评估「device 签发派生凭据」或在 connector 侧引入 HSM）。
- connector 副本数增长使广播量成为瓶颈（例如导入高峰每秒数千条 × 上百个副本）。
- P2 压测表明主动复核或冷启动的回源量超出 device 的容量。
- 本 ADR 的约定 2、3 以 ADR-0033、ADR-0034 为前提；两者之一被取代时，本 ADR 一并复审。

## 各方案优缺点

### 方案 A

- 优点：热路径无同步调用；失效与吊销的可靠性各自满足；与 ADR-0033 同构，可复用实现与告警。
- 中性：P1 只有 device 侧，connector 在 P2 按约定接入，其他接入路径在各自阶段接入。
- 缺点：明文密钥驻留在 connector 内存；新增一项 MQ-19 例外；主动复核带来与在线设备数成正比的稳态回源。

### 方案 B

- 优点：`deviceSecret` 不离开 device。
- 缺点：每次连接（含重连风暴）都同步调用 device，违反 LAY-43，device 成为上线吞吐的瓶颈与单点；DTLS-PSK 握手仍需要把派生出的 PSK 交给 connector，它与密钥同样敏感；HTTP / CoAP 令牌的签发也要同步依赖 device。否决。

### 方案 C

- 优点：connector 读取简单。
- 缺点：明文或可解密的密钥落在 Valkey 中，暴露面更大；device 写 connector 的 key 前缀违反 LAY-41 与 key 归属；Valkey 丢失时全部设备同时回源。否决。

### 方案 D

- 优点：不需要新的广播例外。
- 缺点：禁用后的设备在 TTL 内可以重新上线（踢线后立即重连成功），不满足 SEC-44「拒绝后续认证」；TTL 越短，重连风暴时 device 的负载越大。否决。方案 A 中广播同样可能丢失，A 用约定 4 的吊销水位与主动复核补上这一点，而 D 没有任何吊销信号。

### 方案 E

- 优点：踢线不经 connector 的消费者。
- 缺点：device 需要读取 connector 的会话注册表才能知道节点（LAY-41），`pkg/session` 不存在；节点控制是 connector 的内部协议。否决。

### 方案 F

- 优点：认证路径不依赖 product。
- 缺点：`productKey` 已有全局路由表，再建一张会重复保存租户路由并增加平台级表；`deviceName` 不需要全局唯一。否决。

## 相关链接

- 设计文档：[device 设计](../design/device.md) D2、D3、D8、§6.4、§6.7、§10、§12、附录 A D-N-1、D-N-7、D-N-23；[product 设计](../design/product.md) D1、§6.3；[iam 设计](../design/iam.md) Q11；[总体设计](../architecture/platform-design.md) §5.5、§5.6、§10
- 协议：[设备协议](../protocol/device-protocol-v1.md) §2.4、§2.8、§2.9、§2.10、§9.4、§9.7、§9.8、§11.7、§13.2、§13.3
- 规范：MQ-19、MQ-50、MQ-64、MQ-65（[NATS 消息规范](../standards/messaging-nats.md)）、LAY-41、LAY-43、SEC-21、SEC-25、SEC-44、SEC-55（[安全规范](../standards/security.md)）、LOG-51
- 相关 ADR：ADR-0007（会话注册表与 Lua CAS）、ADR-0008、ADR-0017（Valkey 部署）、ADR-0020（会话接管与 epoch）、ADR-0026、ADR-0031（状态丢失检测与 `WAITAOF`）、ADR-0033、ADR-0034、ADR-0039（证书指纹绑定）
- 改动记录：[0057 P1 device 设计与契约](../0057-device-design-and-contracts.md)、[0099 P2 前置 ADR 评审与接受](../0099-p2-adr-acceptance.md)
