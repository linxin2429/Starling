# P4 设备凭据设计

| 项目 | 内容 |
|---|---|
| 范围 | `services/connector`、`services/device`、`services/pki`，共享库 `protocol/devicesign`、`pkg/crypto`、`pkg/ratelimit`，`sdk/device-go`、`apps/simulator`。rule 与 alarm 只增加两类安全样本 |
| 负责人 / 评审人 | 接入组 / 架构组 |
| 状态与日期 | 设计已确定，2026-12-28，实施阶段 P4 |
| 代码基线 | `main` 的 `62fcc7b9`。批次 1 交付见[CR-1](../0273-p4-credential-contracts.md)，批次 2 的注册校验与设备库迁移见[CR-2](../0358-registration.md) |
| 决策 | [ADR-0058](../adr/0058-device-registration-and-tenant-ca.md)、[ADR-0059](../adr/0059-certificate-renewal-and-crl-scope.md)，设备请求走事件见 [ADR-0056](../adr/0056-device-request-events.md) |
| 上游 | [共享契约](p4-contracts.md)、[设备接入协议](../protocol/device-protocol-v1.md) §2.6、§2.7、§7.6、§9.3，[connector 设计](connector.md)、[device 设计](device.md)、[PKI 设计](pki.md) |
| 改动记录 | [0265](../0265-p4-detailed-design.md)、[0300](../0300-tla-findings.md)（按 ADR-0059 明确宽限判定，CR-9、CR-10 待实施） |

## 1. 背景

设备进入平台需要一份自己的凭据。目前只有两种来源：用户先建设备，再把 `deviceSecret` 烧进固件；或者用户在平台上逐台签发证书。产线上两种都不好用。固件通常整批相同，无法逐台写入密钥。已经有自己证书体系的客户，也不愿意让平台重新签发一遍。

证书还有另一头的问题：平台签发的证书默认 90 天到期，设备没有办法在线换新，到期就只能返厂或人工重新签发。

代码现状：

- connector 遇到注册口令直接拒绝，只信任平台设备 CA。
- device 已接通注册校验与 product 的 `VerifyProductSignature`。connector 的调用授权和密钥生成由 CR-3 接入。
- pki 能签发、吊销、按指纹核验平台证书，没有租户 CA，也没有轮换。
- 吊销列表包含该签发者全部已吊销的证书，不分原因，也不排除已过期的。开始轮换后，每台设备每 54 天产生一张退役证书，列表会很快超过 5 万条的上限。
- connector 的周期复核只覆盖有平台吊销列表的证书。租户 CA 没有平台出具的吊销列表，这条路径不适用。

本文补齐动态注册、租户 CA、即时注册（JITP）、证书轮换与会话复核。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 协议 §2.6 全部可用 | HTTPS、MQTT 3.1.1、MQTT 5、子设备四种途径，每条规则至少一个用例，结果码逐一核对 |
| G2 | 已激活设备不能被重新注册 | 100 个并发注册与首次上线交错，设备收到连接成功之后发起的注册一律回 6601，正在使用的密钥不变 |
| G3 | JITP 在一次连接内完成 | 空闲环境 P99 ≤ 1 s，硬上限 3 s。在每一步之后终止进程，重连都能续做，不产生重复设备 |
| G4 | 单个租户 CA 的问题只影响本租户 | 用租户 A 的 CA 为租户 B 的产品签发证书，TLS 握手失败。1000 张租户 CA 不影响握手成功率 |
| G5 | 证书在线轮换不中断业务 | 轮换前后同一 `deviceId`，旧证书在新证书首次使用 7 天后失效。重复投递不产生第二张证书 |
| G6 | 吊销在事件全部丢失时仍生效 | 平台证书与租户证书的会话都在 5 分 30 秒内断开 |
| G7 | 吊销列表不随轮换增长 | 100 万台设备连续轮换，列表条数只取决于人工吊销且未过期的数量 |

## 3. 非目标

- 不提供 EST、SCEP、CMP 等证书登记协议。协议只定义 `cert/renew`。
- 不替租户签发或托管租户 CA。平台只保存公开证书，不接收租户 CA 私钥。
- 不抓取租户 CA 的 CRL 分发点，也不查询 OCSP。租户主动导入 CRL。抓取会让外部地址影响连接路径，还要求这些地址长期可达。
- 平台吊销列表只供 connector 使用，不对第三方发布。
- 一型一密的 `productSecret` 重置、产品开关归 product，已实现。
- 子设备与网关的归属关系归[网关](p4-gateway.md)，配额数值与限额读取归[配额与计量](p4-quota.md)，删除流程归[清理与注销](p4-purge.md)。
- 会话进行中证书自然到期不断开连接，沿用 P2 行为。设备下次连接时被拒。

## 4. 架构

下图标出新增的组件与调用。实线为同步调用，虚线为事件或广播。

```mermaid
flowchart LR
  DEV["设备 / SDK"]
  GW["网关"]
  subgraph conn["connector"]
    REG["注册处理<br/>HTTPS 与 MQTT"]
    TLS["TLS 校验<br/>按 productKey 选信任"]
    SET["租户 CA 信任集合<br/>进程内只读快照"]
    JIT["JITP"]
    REV["证书会话复核"]
  end
  subgraph dev["device"]
    AUTH["注册校验<br/>限速、et、nonce"]
    ISS["注册用例<br/>建设备与换密钥"]
    WIN["注册异常统计"]
  end
  PROD["product<br/>签名校验"]
  subgraph pki["pki"]
    TCA["租户 CA 管理"]
    BIND["证书绑定"]
    REN["轮换消费者"]
    SWP["退役清扫"]
  end
  VK[("Valkey")]
  EVT[["EVENTS req.cert"]]
  DOM[["DOMAIN"]]
  DEV --> REG
  DEV --> TLS --> JIT
  SET --> TLS
  REG --> AUTH --> PROD
  AUTH --> VK
  REG --> ISS
  GW -.->|"sub/register 经 req.topo"| ISS
  ISS --> WIN
  JIT -->|"1 校验"| BIND
  JIT -->|"2 建设备"| ISS
  JIT -->|"3 绑定指纹"| BIND
  REV --> BIND
  DEV -.->|"cert/renew 经 processor"| EVT -.-> REN
  REN --> BIND
  SWP --> BIND
  TCA -.->|"tenant_ca.changed"| DOM -.-> SET
  BIND -.->|"certificate.revoked"| DOM -.-> REV
```

各服务的分工：

| 服务 | 负责 | 不负责 |
|---|---|---|
| connector | 接收 HTTP 与 MQTT，解析注册口令，TLS 信任判断，JITP 编排，会话复核 | 不判断注册资格，不做注册限速，不保存密钥 |
| device | 注册限速、`et`、nonce、资格、建设备、生成密钥、产品设备数配额、异常统计 | 不解析 TLS，不保存证书 |
| product | 校验一型一密签名，保存产品开关 | 不知道设备是否存在 |
| pki | 租户 CA、证书与指纹的绑定、轮换、退役、吊销列表 | 不按名称判断设备身份 |

主要取舍：

- **注册规则只在 device 实现一份。** connector 有两种传输，子设备还有第三条途径。限速、nonce 放在 connector 会出现三份实现，并需要多一份 Valkey 键归属。
- **HTTPS 注册由现有 WSS 监听按路径承接。** 设备域名、证书、负载均衡和 PROXY 协议都已就绪，不新增端口与部署单元。
- **TLS 阶段就按 `productKey` 选择信任的 CA。** 若把所有租户 CA 放进同一个信任池，一个租户的 CA 就能为别的租户签发可通过握手的证书，后续任何一处漏判都会造成跨租户冒充。
- **服务端不在握手中公布 CA 名单。** 实测 700 张 CA 时握手成功，1000 张时失败，原因是 `certificate_authorities` 扩展超过 65,536 字节。改为不带名单的请求后，四种常见 TLS 客户端都会照常发送证书（第 16.4 节）。
- **以 pki 主库的绑定作为放行依据。** 信任集合只用来筛掉无关证书，陈旧时最多误拒或多查一次库，不会放行已吊销的证书。

## 5. 动态注册

### 5.1 资格与结果

HTTPS、MQTT 与网关代注册共用下面的判定。「设备会话」指会话注册表中 `did` 与该设备 ID 相同的条目。

| 设备状态 | 预注册模式 | 免预注册模式 |
|---|---|---|
| 不存在或已删除 | 6600 | 创建设备并返回密钥 |
| 存在，已禁用 | 6901 | 6901 |
| 存在，`activate_time` 非空或有设备会话 | 6601 | 6601 |
| 存在，未激活 | 生成新密钥，旧密钥失效 | 同左 |

判断顺序是先「禁用」后「已激活」。两种结果都不修改数据。子设备产品的设备也可以用前两种途径取得密钥，但仍只能经网关登录。「开发中」的产品同样可以注册，与平台创建设备、设备连接的现有规则一致。

`activate_time` 由 `device-status` 消费者根据上线事件写入，比真正上线晚几百毫秒到几秒。为避免这段时间内被重新注册，device 另查一次会话注册表。事务内不能访问 Valkey（PG-43），因此先记下设备行的 `revision`，再查会话，最后在行锁内确认 `revision` 没有变化。每次注册都会使 `revision` 加 1，排队等锁的其他注册因此必须重查会话，不会用排队前的旧结论覆盖刚上线设备的密钥。connector 先写会话注册表，再回 CONNACK，因此设备收到连接成功之后发起的注册一定被拒绝。

剩余窗口有两个。一是会话查询与事务提交之间的几毫秒内设备恰好上线。二是设备上线后立即断开，而上线事件还没有处理完，这时会话已删除、激活时间未写入。两种情况都要求对方持有 `productSecret` 并恰好在首次上线的瞬间请求，结果是设备的密钥被更换。「激活前重复注册」告警会给出提示（第 14 节），处置是由用户重置密钥并写入设备。

### 5.2 HTTPS 方式

`features.registration` 打开后，WSS 监听（容器内 8084）按请求路径分派：

| 请求 | 处理 |
|---|---|
| `GET /mqtt` 且带升级头 | 现有 WebSocket 接入 |
| `POST /v1/register` | 动态注册 |
| 其他 | 沿用现状，回 400 并关闭 |

- 明文 `ws` 监听不提供注册，请求按「其他」处理。开关关闭时注册路径同样按「其他」处理。
- 分派发生在读完请求头之后。请求头上限沿用 16 KiB。代码放在新包 `services/connector/internal/service/register`，不引入 HTTP 路由框架。
- 连接总时限沿用 `mqtt.connect_timeout`（10 s），从接受连接算起。一次请求对应一个响应，响应带 `Connection: close` 与 `Cache-Control: no-store`。

请求要求：

| 项目 | 规则 | 不符合时 |
|---|---|---|
| `Content-Type` | `application/json`，允许 `charset=utf-8` | 400 |
| `Content-Length` | 必须有，1～4096。不接受 `Transfer-Encoding` | 缺少为 400，超过为 413 |
| `Expect` | 不支持 | 417 |
| 正文 | JSON 对象，无重复键。字段 `productKey`、`deviceName`、`v`、`et`、`n`、`m`、`s`，未知字段忽略 | 400 |
| `v`、`m` | `v` 为 `"1"`，`m` 为 `"hmacsha256"` | 400 |
| `et` | JSON 整数，1～2^53 | 400 |
| `s` | 64 位十六进制，大小写均可，传给下游前转为小写 | 400 |

字段解析放在 `protocol/devicesign`，新增 `ParseRegisterFields`，与 MQTT 口令解析共用同一组字段规则。

处理次序：

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector
  participant V as device
  participant K as Valkey
  participant P as product
  D->>C: POST /v1/register
  C->>C: 格式、黑名单
  C->>V: AuthorizeDeviceRegistration（2 s）
  V->>K: IP 限速，产品限速
  V->>V: et 窗口
  V->>K: 占用 nonce
  V->>P: VerifyProductSignature
  P-->>V: 租户、产品、注册模式
  V-->>C: 允许
  C->>C: 租户状态
  C->>V: RegisterDevice（3 s）
  V->>K: 查会话注册表
  V->>V: 行锁内核对 revision，写入新密钥
  V-->>C: deviceSecret
  C-->>D: 200，data 含 deviceSecret
```

- 两个方法使用独立的客户端配置 `device_registration`：`max_attempts=1`，不重试。默认客户端对 `UNAVAILABLE` 会重试，`AuthorizeDeviceRegistration` 重试会撞上自己占用的 nonce，`RegisterDevice` 重试会再换一次密钥。
- `RegisterDevice` 提交后响应丢失时，设备用新的 `n` 与 `et` 重新请求，得到新密钥。因为设备还没有激活，旧密钥没有使用者。
- 租户停用在签名校验通过后才返回，避免用注册接口探测租户状态。

### 5.3 MQTT 方式

注册连接使用单独的 `Link` 实现，不进入会话管理。它不写会话注册表，不产生 CONNECT 信封、上下线事件与连接追踪，也不触发接管。引擎使用内部连接 ID `register#<uuid>` 作为客户端标识，不会与同名设备的正式会话冲突。

**CONNECT 阶段**，按次序：

1. TLS 与 WSS 之外的连接、开关关闭、带遗嘱：0x87。
2. 带客户端证书的连接按证书认证，忽略口令，不进入注册流程。
3. 准入限速与黑名单沿用现有检查。
4. ClientId、Username 与口令格式检查沿用 `devicesign.Parse`。
5. 调用 `AuthorizeDeviceRegistration`，再查租户状态。结果按第 5.6 节映射为 CONNACK。
6. 通过后回 CONNACK 0x00，`Session Present` 为 0。会话过期时间按 0 处理，接收上限与报文上限沿用全局值。

**连接成功后**只接受以下动作，其他报文一律以 0x87 断开：

| 动作 | 规则 |
|---|---|
| 订阅 `/ext/register/{pk}/{dn}/response` | 必须是自己的 `pk`、`dn`，只允许一条，不接受通配符与共享订阅。授予 QoS1 |
| 发布 `/ext/register/{pk}/{dn}/request` | 必须先完成订阅。只处理一次，第二次发布断开。QoS0、QoS1 均可 |
| `PINGREQ`、`PUBACK`、`DISCONNECT` | 正常处理 |

收到请求后先确认 PUBACK，再调用 `RegisterDevice`，把应答以 QoS1 发到 `response`。应答的 `id` 取自请求，请求 JSON 非法时回 400 且 `id` 为空字符串，此次机会同样用完。

**断开时机**：应答写出后收到设备的 PUBACK 立即断开，最多等 5 秒，原因码 0x00；设备以 QoS0 订阅时写出后等 1 秒断开。连接建立满 60 秒仍未完成时以 0x98 断开。节点摘流时立即以 0x8B 关闭全部注册连接。

无论成功失败，一条连接只处理一次注册。失败后设备用新的 `n` 重新建立连接。

### 5.4 注册校验

`AuthorizeDeviceRegistration` 请求字段：`product_key`、`device_name`、`expire_time`（`et` 原文）、`nonce`、`signature`（小写十六进制）、`source_ip`、`channel`（`HTTPS`、`MQTT`）。响应：`tenant_id`、`product_id`。

处理次序与结果：

| 次序 | 检查 | 键或依据 | 不通过 |
|---|---|---|---|
| 1 | 字段格式，协议 §2.1 的命名规则 | — | `INVALID_ARGUMENT` |
| 2 | 来源 IP 限速，默认 5 次/分钟，突发 5 | `iot:rl:device:reg:ip:{<ip>}`，IPv6 按 /64 归并 | `RATE_LIMITED` |
| 3 | 产品限速，默认 10 次/秒，突发 50 | `iot:rl:device:reg:pk:{<pk>}` | `RATE_LIMITED` |
| 4 | `now − 300 < et ≤ now + 600` | 注入时钟 | `DEVICE_REGISTRATION_SIGNATURE_INVALID` |
| 5 | nonce 首次出现，有效期 15 分钟 | `iot:nonce:device:reg:<pk>:<dn>:<n>` | 同上 |
| 6 | 签名 | `product.VerifyProductSignature`，1 s | 同上。产品未开启为 `DEVICE_REGISTRATION_NOT_ALLOWED` |

- 限速用 `pkg/ratelimit`，nonce 用 `pkg/authn` 已有的 `ValkeyNonceStore`。限速在签名之前，防止无效签名消耗 product 的解密能力。代价是攻击者可以用无效请求占用某个产品的名额，每个来源 IP 每分钟最多 5 次。出现时用 connector 黑名单处理。
- `pk` 与 `n` 不含冒号，因此键中的 `dn` 即使含冒号也没有歧义。
- 两类键在确定租户之前使用，键中没有租户段。`productKey` 全平台唯一，且键只存计数与占位。此例外登记到 [安全规范](../standards/security.md) SEC-55。
- Valkey 不可用时返回 `UNAVAILABLE`，不降级为本地限速。没有 nonce 去重就不能防止重放。
- Valkey 丢失数据后，`et` 窗口内已用过的请求可以再重放一次。攻击者需要截获 TLS 内的请求，结果只是让未激活设备再换一次密钥。

### 5.5 生成密钥

`RegisterDevice` 请求字段：`tenant_id`、`product_id`、`device_name`、`source_ip`、`channel`。响应：`device_id`、`device_secret`（机密字段）、`created`。

device 用例分两步，由内部函数 `PrepareRegistration` 与 `RegisterInTx` 实现，子设备注册复用同一组函数（第 5.7 节）。

**第一步 `PrepareRegistration`，在事务外执行：**

1. 从产品缓存读取产品的注册开关、模式与节点类型，取产品与租户的设备数限额。
2. 按名称读取设备的 `id` 与 `revision`，**然后**查会话注册表。会话条目的 `tid`、`did` 与设备一致即视为在线。次序颠倒时，查完会话之后上线的设备不会被发现。
3. 生成 32 位随机密钥并封装。封装的附加数据绑定设备 ID，因此已有设备使用它自己的 ID，新设备使用此时预先生成的 ID。

设备不存在且为预注册模式时在这一步返回 `DEVICE_REGISTRATION_NOT_ALLOWED`。Valkey 或 KMS 不可用、限额从未取到时返回 `UNAVAILABLE`。

**第二步 `RegisterInTx`，在租户事务内执行：**

1. `ShareProduct`：取产品排队锁与产品状态行的共享锁，产品已删除时返回 `DEVICE_REGISTRATION_NOT_ALLOWED`。
2. 用一条 `SELECT … ORDER BY id FOR UPDATE` 锁定第一步读到的设备行。
3. 已有设备：行已不存在，或 `revision` 不等于第一步读到的值，返回「需要重做」。再按第 5.1 节判定，通过则更新密钥密文、密钥版本、`registered_at` 与 `revision`，写 outbox：`device.changed`（`CHANGE_SECRET_RESET`）、`device.access_revoked`（`REASON_CREDENTIAL_RESET`），写审计。写入代码与现有 `ResetSecret` 共用。
4. 新设备：以 `ON CONFLICT DO NOTHING` 插入。插入行数不足说明另一请求刚创建了同名设备，返回「需要重做」。
5. 依次增加产品的自动注册计数与租户设备数。任一超限则返回 `QUOTA_EXCEEDED`，整个事务回滚。
6. 更新来源网络与异常计数（第 14.1 节），新建设备时最后写规则范围变化日志。

返回「需要重做」时回滚整个事务，从第一步重新开始，最多 3 次，仍不一致返回 `UNAVAILABLE`。

自动创建的设备：`create_source='registration'`，`org_id` 为空，`created_by='system:connector'`，名称即 `dn`。部门为空的设备只对数据范围为「全部」的用户可见，由管理员分配部门。

**加锁次序**：产品排队锁与状态行（按 `product_id` 升序）→ 网关行与已有设备行合并，按 `id` 升序一次锁定 → 插入新设备（按 `product_id`、名称升序）→ 产品自动注册计数行（按 `product_id` 升序）→ 租户用量行 → 注册来源与异常窗口行 → 规则范围时钟行。软删除设备时，产品自动注册计数在成员行与连接状态行之后、租户用量行之前更新。这是 [device 设计](device.md) 第 6.1 节现有次序的扩展，与[网关](p4-gateway.md)第 5.3 节一致。

- 网关行只在子设备注册时出现。它与子设备同属设备表，标签写入、分组成员等事务按 `id` 升序锁多台设备，单独先锁网关行会与它们互相等待。
- 计数必须在插入之后：现有建设备事务持有刚插入的名称再等待用量行，次序相反会互相等待。

产品自动注册计数不能放在 `device_product_state`。第 1 步已经以共享方式锁住该行，并发事务再更新同一行会互相等待。实测 4 个并发客户端时 5 个事务有 4 个因死锁失败；计数放在独立行时 1719 个事务没有失败。因此新增 `device_product_usage`（第 11.2 节）。

### 5.6 结果映射

| 内部结果 | 设备码 | HTTP | CONNACK（5.0 / 3.1.1） |
|---|---|---|---|
| 成功 | 200 | 200 | 0x00 |
| `INVALID_ARGUMENT` | 400 | 400 | 0x85 / 0x02（标识不合法），0x86 / 0x04（口令不合法） |
| `RATE_LIMITED` | 6602 | 429，带 `Retry-After` | 0x9F / 0x03 |
| `DEVICE_REGISTRATION_SIGNATURE_INVALID` | 6603 | 400 | 0x86 / 0x04 |
| `DEVICE_REGISTRATION_NOT_ALLOWED` | 6600 | 400 | 0x87 / 0x05 |
| `DEVICE_ALREADY_ACTIVATED` | 6601 | 400 | 在应答中返回 |
| `DEVICE_DISABLED` | 6901 | 400 | 在应答中返回 |
| `QUOTA_EXCEEDED` | 6900 | 400 | 在应答中返回 |
| 租户停用 | 429 | 429 | 0x97 / 0x03 |
| 来源被拉黑 | 403 | 403 | 0x8A / 0x05 |
| 超时、`UNAVAILABLE` | 503 | 503 | 0x88 / 0x03 |
| 其他错误 | 500 | 500 | 0x88 / 0x03 |

HTTP 状态按协议 §13.1 映射。MQTT 应答阶段使用与 HTTPS 相同的设备码。0x86 的结果计入现有的认证失败限速，按 ClientId 与来源 IP 计数。

### 5.7 子设备注册

`sub/register` 走 `req.topo` 事件，由 device 的 `device-request` 处理。归属、应答与重投规则见[网关](p4-gateway.md)第 5.2 节。本文提供三个 device 内部函数：

| 函数 | 在哪里调用 | 作用 |
|---|---|---|
| `PrepareRegistration(ctx, tenant_id, items)` | 事务外 | 第 5.5 节第一步，一次准备 1～50 台 |
| `RegisterInTx(ctx, prepared, locked, at)` | 网关用例已开启的事务内 | 第 5.5 节第二步。`locked` 为调用方已锁定的设备行，非空时不再取产品状态行与设备行的锁。`at` 写入 `registered_at`，网关用例传事件的 `receive_time`，次序判定见[网关第 5.2 节](p4-gateway.md)的同刻待审方案。按请求次序返回每台的设备 ID、是否新建与明文密钥，或返回「需要重做」 |
| `LoadPendingSecrets(ctx, tenant_id, gateway_id, items)` | 事务外 | 重投命中 inbox 后再次应答时使用。读取未删除、归属仍为该网关、`activate_time` 为空的设备，解密并按请求次序返回当前密钥，不生成新密钥。任何一台不满足时不返回密钥，指出第一台不满足的原因：已激活，或已删除、归属已变 |

网关用例的调用次序：处理时刻晚于 `receive_time` 30 秒的消息直接确认，不调用这组函数，因为应答已经送不到网关，注册只会作废现有密钥；重投的消息先查 inbox，已处理的只调用 `LoadPendingSecrets`；其余先调用 `PrepareRegistration`，再开启事务写 inbox，按 `product_id` 升序对每个产品执行 `ShareProduct`，用一条语句按 `id` 升序锁定网关行与 `prepared` 中的已有设备行（`FOR NO KEY UPDATE`），调用 `RegisterInTx`，最后写入归属。返回「需要重做」时回滚整个事务，包括 inbox 行，从 `PrepareRegistration` 重新开始，最多 3 次。取得行锁后再核对一次 30 秒的期限，已超过时回滚并确认。重投的消息若不先查 inbox，会再次扣减限速，设备已上线时还会得到错误的结果码。

其他规则：

- 请求已由网关连接认证，不需要 `productSecret` 签名、`et` 与 nonce，也不按来源 IP 限速。
- 产品限速使用同一个键，由 `PrepareRegistration` 按设备数扣减，重做时不再扣减。突发 50 可以容纳一批最多 50 台。
- 子设备产品必须与网关同租户、节点类型为「子设备」、开启动态注册。不满足回 6600，不区分原因。
- 任何一台失败整批回滚，返回请求次序中第一个失败项的码。
- Valkey、KMS 或限额不可用时返回错误，不产生结果码，由网关用例按平台故障重投。
- 平台批量创建按请求次序插入，与本流程同时插入同一组名称时可能死锁，由 `db.InTx` 重试。

## 6. 租户 CA

### 6.1 登记与持有证明

```mermaid
sequenceDiagram
  autonumber
  participant U as 租户管理员
  participant K as pki
  participant P as product
  participant C as connector 全部副本
  U->>K: CreateTenantCa（CA 证书，允许的产品）
  K->>P: ResolveProductConfig（逐个产品）
  P-->>K: 产品属于本租户
  K->>K: 事务内写入 CA、产品与验证码，最后扣租户 CA 数
  K-->>U: PENDING_VERIFICATION，verificationCode
  U->>U: 用 CA 私钥签发 CN 等于验证码的证书
  U->>K: verify（验证证书）
  K->>K: 核对 CN、签名、有效期
  K->>K: 状态改为 ENABLED，写 outbox
  K-->>U: ENABLED
  K-->>C: dom.pki.tenant_ca.changed
  C->>K: ListTrustedTenantCas（该 CA）
  C->>C: 换入新快照
```

CA 证书的要求，任一不满足回 `PKI_TENANT_CA_INVALID`，`metadata.rule` 给出规则名：

| 规则名 | 要求 |
|---|---|
| `format` | 单张 PEM，DER ≤ 8192 字节，X.509 v3 |
| `ca` | `CA:TRUE`，KeyUsage 含 `keyCertSign` |
| `key` | ECDSA P-256，或 RSA 2048～4096 位 |
| `signature` | SHA-256、SHA-384 或 SHA-512。自签名证书可验证自身签名 |
| `validity` | 已生效，剩余有效期 ≥ 30 天 |
| `platform` | 不是平台的根 CA 或中间 CA，公钥也不相同 |

- 验证码为 32 位 Base62 随机串，24 小时有效，只在 `PENDING_VERIFICATION` 状态返回。它不是机密，知道它也无法伪造签名。过期后删除该记录重新登记。
- 验证证书必须由该 CA 直接签发、在有效期内、CN 等于验证码。平台只核对，不保存。
- 允许同一张 CA 证书被多个租户登记。同一集团的多个租户共用一套 CA 是合理场景，而且每个租户都要各自证明持有私钥，产品归属又互不重叠，不产生跨租户权限。同一租户内不能重复登记。
- 每张 CA 允许 1～100 个产品。产品须属于本租户、已发布、开启 X.509。`ResolveProductConfig` 不可用时回 `UNAVAILABLE`，不写入。
- 租户 CA 只能作为设备证书的**直接签发者**。使用多级 CA 的客户登记实际签发设备证书的那一级。
- pki 的写事务按同一次序加锁：租户 CA 行 → 产品行与序列号行 → 证书行（按 `id` 升序）→ `pki_tenant_usage`。登记与删除同一张 CA 的两个事务如果以相反次序取用量行，会在唯一索引上互相等待。

### 6.2 信任集合的同步

connector 每个副本在内存中保存一份不可变快照，用原子指针替换。内容为全部租户的 `ENABLED` 与 `DISABLED` 状态 CA：租户、CA ID、解析后的证书、状态、允许的产品（`product_key` 与 `product_id`）、`revision`。按 `product_key` 建索引。

| 时机 | 动作 |
|---|---|
| 启动，`features.jitp` 打开 | 分页读取全量，每页 200。全部读完后一次性换入 |
| 收到 `dom.pki.tenant_ca.changed` | 按 `tenant_ca_ids` 重读该 CA。响应中没有的 ID 从快照移除 |
| NATS 重连或慢消费者 | 全量重读 |
| 每 5 分钟 ±10% | 全量重读 |

- 广播使用不带队列组的 core 订阅，丢失由 5 分钟全量重读弥补。此用途登记为 MQ-19 的受控例外。
- 全量读取期间到达的广播先排队，换入后再逐个重读。单个 CA 的更新只接受 `revision` 更大的结果。
- 读取失败时保留旧快照并记录指标，按 1 s 起、上限 1 分钟的退避重试。
- 快照陈旧只有两种后果：新启用的 CA 或新允许的产品暂时不能用；已停用、删除的 CA 与已移除的产品仍能通过 TLS，但随后 pki 主库查询会拒绝新绑定与失效的证书。
- 首次加载完成前，用租户 CA 证书连接的设备收到 0x88，稍后重试。密钥认证与平台证书认证不受影响，因此加载状态不进入就绪检查。
- `features.jitp` 关闭时不加载、不订阅，只信任平台 CA。已经绑定租户证书的设备此时也不能连接。

四种操作的效果：

| 操作 | 尚未绑定的证书 | 已绑定的证书 |
|---|---|---|
| 停用 CA | 不再绑定 | 照常使用 |
| 从 CA 移除某个产品 | 该产品的证书握手失败 | 该产品的证书握手失败，绑定查询视为失效，已建会话最迟在一个复核周期内断开。重新加入产品后恢复 |
| 删除 CA | 握手失败 | 绑定查询立即视为失效，随后逐张吊销并断开会话，不可恢复 |
| 导入含该证书的 CRL | 拒绝绑定 | 1 分钟内吊销并断开会话，不可恢复 |

### 6.3 TLS 握手

TLS 监听由 `VerifyClientCertIfGiven` 改为 `RequestClientCert`，不设置 `ClientCAs`。每条连接经 `GetConfigForClient` 取得带独立 `VerifyConnection` 的配置，校验结果写入该连接的状态。

校验次序：

1. 没有客户端证书：放行，由 MQTT 层按口令认证。
2. 证书链 ≤ 4 张，叶证书 DER ≤ 4096 字节，叶证书密钥与签名算法符合第 6.1 节的 `key`、`signature` 两条。
3. CN 按 `{pk}.{dn}` 解析，格式不符即失败。
4. 用平台 CA 池验证，中间证书可取自设备提交的链，要求 `ClientAuth` 用途。通过则标记为平台证书。
5. 从快照取该 `pk` 允许的租户 CA，保留 Subject 等于叶证书 Issuer 的项。叶证书带 AuthorityKeyId 时再按它筛选。对剩余项建信任池验证，用途要求同第 4 步，**不使用**设备提交的其他证书。通过则记录命中的 CA。
6. `features.jitp` 已打开而快照未首次加载：标记为「待定」并放行握手，CONNECT 时回 0x88。
7. 都不通过：握手失败，不进入 MQTT 层。

- 第 5 步先筛选再验证。一个产品下有 12 张同名 CA 时，不筛选需要 573 微秒，一张时为 45 微秒。
- `VerifyConnection` 在设备证明持有私钥之前执行，因此只做计算，不产生副作用，不调用下游，也不计入限速。握手完成后才使用结果。
- TLS 会话恢复时同样执行 `VerifyConnection`。
- 会话状态只保留叶证书的指纹、序列号、到期时间、签发者类型与 ID，不保留整条证书链。

现有的 `allowedKey`、`allowedSignature` 从 pki 移到 `pkg/crypto`，由 connector 与 pki 共用。

## 7. 即时注册（JITP）

### 7.1 触发条件与步骤

同时满足以下条件才进入 JITP：叶证书由租户 CA 签发；产品已开启 JITP 与 X.509；指纹在 pki 中没有绑定；设备不存在，或存在且已启用。没有绑定又不满足条件的证书，按现有规则回 0x86（3.1.1 为 0x04）。其余条件都满足，只因快照中该 CA 为 `DISABLED` 或同名设备已禁用而不能绑定的，直接回 0x87（3.1.1 为 0x05）。子设备产品不能开启 JITP 与 X.509（product 已校验），不需要另行判断。

「设备不存在」与「没有绑定」必须来自本次 CONNECT 之后的读取：前者用 `deviceclient.LoadedAfter` 绕过最长 30 秒的负缓存，后者见第 9.2 节。否则设备在一个节点完成 JITP 后换到另一个节点重连，会被旧的「不存在」结论拒绝。

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector
  participant V as device
  participant K as pki
  D->>C: TLS 握手，按 pk 选出租户 CA
  D->>C: CONNECT，clientId = username = CN
  C->>V: ResolveDeviceAuthContext
  V-->>C: 不存在，或存在
  C->>K: ResolveCertificateBinding（设备存在时）
  K-->>C: 没有绑定
  C->>C: 租户状态、负缓存、每 CA 限速
  C->>K: AuthorizeCertificateProvisioning（证书 DER）
  K->>K: 主库核对 CA 状态、产品、链、序列号、指纹
  K-->>C: 允许，返回产品与设备名
  C->>V: ProvisionDevice
  V-->>C: device_id，created
  C->>K: BindDeviceCertificate（证书 DER，device_id）
  K-->>C: certificate_id
  C->>V: ResolveDeviceAuthContext（绕过缓存）
  C->>C: 按正常流程核验绑定、状态并登记会话
  C-->>D: CONNACK 0x00
  C->>C: CONNECT 信封，auth.method = jitp
```

1. **限速**：`iot:rl:connector:jitp:<tenant32>:{<tenantCa32>}`，50 次/秒，突发 50，超过回 0x9F。Valkey 不可用时沿用准入限速现有的本地限速。限速放在两次写入之前，已绑定的证书不经过它。
2. **校验**：`AuthorizeCertificateProvisioning` 在主库核对，不写入。CA 不是 `ENABLED` 为 `PKI_TENANT_CA_STATE_INVALID`，产品不允许为 `PKI_PRODUCT_NOT_ALLOWED`，序列号在已导入的 CRL 中或指纹已吊销为 `PKI_CERTIFICATE_REVOKED`。指纹已绑定时返回 `bound_device_id`，connector 发现它与当前设备不同，或当前设备不存在，立即拒绝。这一步防止为注定失败的证书建出没有凭据的设备。
3. **建设备**：`ProvisionDevice` 按名称加锁。已存在则返回原 ID，`created=false`；不存在则创建，`create_source='jitp'`，配额与加锁次序同第 5.5 节。产品未开启 JITP 或 X.509 时回 `DEVICE_REGISTRATION_NOT_ALLOWED`，设备禁用时回 `DEVICE_DISABLED`。
4. **绑定**：`BindDeviceCertificate` 在事务内对租户 CA 行取 `FOR SHARE`，重新核对第 2 步全部条件，再按指纹插入，冲突时读取已有行。同一设备且未吊销返回原记录，其他情况返回 `PKI_CERTIFICATE_REVOKED` 或 `PKI_CERTIFICATE_BOUND`。同一 CA 下序列号重复而指纹不同也返回 `PKI_CERTIFICATE_BOUND`，metadata 标明 `serial_number`。
5. **重新核验**：不信任前几步的返回值，绕过缓存重新取认证上下文和绑定，再走正常认证。

`auth.method=jitp` 只出现在完成 JITP 的那一次连接，此后为 `x509`。

### 7.2 时限与续做

整个过程共用 3 秒截止时间，单次调用最多 1 秒，每步不重试。任何一步失败或超时回 0x87（3.1.1 为 0x05），与协议 §2.7.2 一致。限速回 0x9F，配额超限回 0x97（3.1.1 都为 0x03）。

| 停止位置 | 留下的状态 | 下次连接 |
|---|---|---|
| 第 2 步之前或之中 | 无 | 从头执行 |
| 第 3 步提交后 | 设备已建，没有证书 | 设备已存在，绑定缺失，再次进入 JITP，`created=false`，继续绑定 |
| 第 4 步提交后 | 设备与证书都已就绪 | 绑定查询命中，走普通证书认证，不再计入 JITP 限速 |

不做补偿删除。删除刚建的设备可能与另一条并发连接的续做冲突，而保留的设备会在下次连接时用上。

同一设备并发两条连接时，设备行锁与指纹唯一约束保证只有一台设备、一条绑定。会话层再按现有接管规则留下一条。

证书被明确拒绝（CA 状态、产品不允许、已吊销、绑定到其他设备、设备禁用）时，节点内按指纹缓存 30 秒，期间直接回 0x87。依赖故障、超时、限速与配额不缓存。

### 7.3 设备已存在时的规则

共享契约 Q2 的决定：JITP 遇到同名设备已存在，且该证书没有绑定时，把证书绑定到这台设备。已绑定或已吊销的指纹不改绑。

这样做的原因：

- 第 7.2 节的续做依赖它。设备建好而绑定未完成时，下一次连接看到的就是「设备已存在」。
- 使用自有 CA 的客户自己换发证书。新证书第一次连接时必须能绑定到原设备，否则每次换证都要人工操作。
- CA 更换也走同一条路。登记新 CA 后，设备拿新 CA 签发的证书直接连接。

**风险**：租户 CA 私钥泄露后，攻击者可以为允许产品下的任意现有设备签发证书并接管它，包括原本使用密钥认证的设备。

限制措施：产品必须同时开启 X.509 与 JITP；CA 只对列出的产品有效；每次绑定写审计 `audit.pki.certificate.bound`，含设备、CA、来源 IP 与「设备是否原已存在」；停用 CA 立即阻止新绑定，删除 CA、移除产品或导入 CRL 使已绑定证书失效。

**没有采用的做法**：只允许绑定到 `create_source='jitp'` 且没有任何证书记录的设备，其余回 0x87。它能把 CA 泄露的影响限制在新设备上，代价是自有 CA 的客户换证必须经平台逐台放行，更换 CA 时全部设备都要如此。

删除设备后，它的证书绑定仍然保留，同一张证书不能再次自动注册，设备需要新证书。这与协议 §2.7.1「同名重建时旧证书不能连接」一致。

## 8. 证书轮换

### 8.1 申请

`cert/renew` 由 processor 转为 `req.cert`，pki 的 `pki-request` 消费。connector 只在证书会话发布该 Topic 时，把会话的指纹写入信封属性 `auth.certificate`。其他会话没有这个属性。

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector
  participant R as processor
  participant K as pki
  participant V as device
  D->>D: 生成新密钥并先保存
  D->>C: thing/cert/renew（CSR）
  C->>R: UPLINK，属性 auth.certificate
  R->>K: req.cert
  K->>V: BatchGetDeviceStatus
  K->>K: 事务外签发
  K->>K: 事务内锁旧证书行，写新证书
  K-->>C: SYSTEM_REPLY
  C-->>D: renew_reply（certificate、caChain）
  D->>D: 保存新证书
  D->>C: 断开，用新证书连接
  C->>K: ReportCertificateFirstUse
  K->>K: 旧证书 7 天后退役
```

处理次序：

| 次序 | 条件 | 应答与动作 |
|---|---|---|
| 1 | `simulated=true` | 只确认 |
| 2 | 指纹为空，或记录不存在、已吊销、已过期、签发它的租户 CA 已删除或不再允许该产品、`device_id` 与事件不同 | 403 |
| 3 | `params` 不是对象，缺少 `csr`，超过 16,384 字节 | 460 |
| 4 | CSR 签名错误，密钥或算法不允许，CN 不等于记录中的 `{pk}.{dn}` | 6902 |
| 5 | 设备不存在或已删除 | 404 |
| 6 | 设备已禁用 | 6901 |
| 7 | 已有未吊销的后继，公钥与 CSR 相同 | 200，返回同一证书 |
| 8 | 旧证书的 `retire_at` 非空 | 409，不另签 |
| 9 | 后继创建时间晚于本请求的 `receive_time` | 只确认，不应答 |
| 10 | 后继在 60 秒内签发 | 429 |
| 11 | 签发者剩余有效期不足 1 小时 | 503 |
| 12 | 超过租户签发限速 | 429 |
| 13 | 其他 | 作废未使用的后继，签发新证书，200 |

- 身份以事件的 `device_id` 与指纹为准。pki 不按 `(pk, dn)` 重新解析，因此同名重建后，旧设备即使仍有存活的连接，也不能为新设备取得证书。
- 事件的 `certificate_fingerprint` 在三种情况下为空：连接不是证书认证，属性格式不符时 processor 按空值转发，connector 仍是不写该属性的旧版本。pki 不查库，直接按第 2 条拒绝。
- 应答的 `caChain` 为 PEM 数组，第一张是签发新证书的平台中间 CA 证书，其后为根 CA 证书。设备用新证书连接时须同时提交第一张。
- 第 7 条只取回已有且未吊销的后继，不改变签发记录。第 8 条禁止进入宽限期的旧证书另签，单独吊销后继也不清空旧证书的 `retire_at`。设备在宽限期内丢失新证书或新证书已吊销时，由用户在平台重新签发。
- 与首次使用事务按相同顺序先锁旧证书行，再锁已有后继行，复读第 2、7～10 条所用的证书状态后再决定是否保存事务外签出的证书。`retire_at` 的写入不提升 `revision`，只比较版本会漏掉首次使用。
- 第 9 条使迟到的重投不会作废更新的证书。
- 第 13 条作废的证书以 `superseded` 吊销。每张旧证书最多有一张未吊销的后继，由部分唯一索引保证。

新证书一律由平台中间 CA 签发，包括原证书来自租户 CA 的设备，因为平台没有租户 CA 的私钥。有效期取 `default_validity`（90 天）与中间 CA 剩余有效期的较小值。

签发限速使用单独的桶，每副本每租户 20 次/秒，突发 100，不占用北向签发的 5 次/秒。超限时应答 429 并确认消息，由设备退避后用同一 CSR 重发。若留在队列里重投，成批轮换时会很快用完投递次数而进入 DLQ。

**失败处理**：

| 情况 | 结果 |
|---|---|
| device、PG、签发材料不可用 | NAK 退避重投，累计 5 次后进入 DLQ，可重放。设备按协议超时后重发 |
| 提交后应答发布失败 | 记录指标并确认。设备以同一 CSR 重发取得同一证书 |
| 提交后、确认前崩溃 | 重投命中第 7 条，再次应答 |
| 事务内发现旧证书行已变化 | 丢弃已签出的证书，按当前状态重新判定一次 |
| 处理时刻晚于 `receive_time` 30 秒 | 照常处理，不应答 |

消费者参数：`AckWait` 30 s，单条处理上限 10 s，每分区并发 2（8 个分区时每副本合计 16），一次拉取 8 条，`MaxAckPending` 64，`MaxDeliver` 5。64 按至多 4 个副本计算：4 ×（8 + 2）= 40，余量供退避中的消息。同一设备的事件在同一分区，但并发处理不保证次序，正确性由旧证书行锁与上表条件保证。

### 8.2 首次使用与退役

绑定查询与批量复核的响应带 `first_use_pending`，只在证书由轮换签发、且尚未记录首次使用时为真。P4 之前签发的证书和经 API 签发的证书没有旧证书可退役，始终为假，升级后不会出现集中上报。

1. 新证书会话登记成功后，connector 异步调用 `ReportCertificateFirstUse(tenant_id, fingerprint)`，1 秒，不影响 CONNACK。
2. pki 在事务内先锁旧证书行，再锁新证书行。新证书 `first_used_at` 为空时写入当前时间，旧证书 `retire_at` 为空时写入「当前时间 + 宽限期」。旧证书已吊销或记录已删除时只写前者。同一事务为旧证书写一条已解除的到期样本，结束它的到期告警。现有采样跳过已有解除样本的证书，因此宽限期内不会再次开警。
3. 调用失败不重试。`first_use_pending` 为真的绑定不进入正缓存，5 分钟内的会话复核会再次看到并补报。
4. 宽限期默认 168 小时，可配置为 24～720 小时，只对之后进入宽限的证书生效。

退役清扫在 `expiry.pki` 领导副本上每分钟执行一次，使用索引分批处理，每批 200 条，每轮最多 5000 条：

| 对象 | 动作 |
|---|---|
| `retire_at ≤ now` 且未吊销 | 以 `superseded` 吊销 |
| 处于 `DELETING` 的租户 CA 的未吊销证书 | 以 `ca_deleted` 吊销。全部处理完后置 `deleted_at` 并扣减计数 |
| `crl_applied = false` 的租户 CA：序列号在已导入 CRL 中的未吊销证书 | 以 `ca_crl` 吊销。没有剩余时置 `crl_applied = true`，条件是 `crl_number` 未再变化 |

清扫先经 `pki_platform` 连接取出租户与证书 ID（后两类取租户 CA ID，证书在租户事务中查找），再按租户分组，在业务连接的租户事务中更新。同一事务内按证书 `id` 升序加锁：`id` 是 UUIDv7，旧证书先于它的后继，次序与轮换、首次使用两个事务一致。每条吊销与现有 `Revoke` 一样在同一事务写状态、审计与 `dom.pki.certificate.revoked`。现有 `Journal.Record` 从请求主体取操作者，自动吊销没有请求主体，改为由调用方传入 `system:pki`。清扫中断后下一轮继续，已处理的行不再命中条件。领导权切换时两个副本短暂并行也只会有一个更新成功。

旧证书会话在退役时被断开，设备用新证书重连。新证书从未使用时，旧证书一直有效到自然到期，不会因为申请过轮换就失去接入能力。

### 8.3 到期与提醒

- 叶证书剩余 30 天以内由现有 `CERT_EXPIRING` 告警。SDK 默认在剩余 40% 时轮换（90 天证书为剩余 36 天），正常设备不会触发告警。
- 租户 CA 使用同一类告警，范围为 `SCOPE_TENANT_CA`（第 14.2 节）。
- 已经过期的证书不能连接，也就不能在线轮换。平台提供的恢复方式是在控制台重新签发。

## 9. 吊销列表与会话复核

### 9.1 平台吊销列表的范围

平台 CRL 只收录同时满足以下条件的证书：由该平台中间 CA 签发；吊销原因为人工（`manual`）；到期时间晚于当前时间减 1 小时。最后一条满足 RFC 5280 §3.3 关于到期后至少再出现一次的要求，因为 CRL 有效期为 1 小时。

轮换退役、设备删除、CA 删除、租户清除造成的吊销不进入列表，由绑定查询与会话复核负责。

connector 与 pki 的升级先后不能影响吊销，因此范围由请求方声明。`ResolveCertificateRevocationListRequest` 新增 `active_only`：

| 请求方 | 携带 | 得到 |
|---|---|---|
| P2 / P3 connector | 不带 | 全部已吊销证书，与现在相同 |
| P4 connector | `true` | 上述精简列表 |

P2 connector 把「新列表缺少旧序列号」判为数据回退。它若拿到精简列表会拒绝全部新会话。P4 connector 取消这条规则，**回退只看编号**：编号小于已接受的最高编号，或编号相同而内容不同。编号重新超过已接受的最高值时恢复正常。

编号的增长速度基本不变，因此 pki 数据回退后，编号大约经过「丢失的时长」就会追上旧值，之后 connector 不再拒绝。值班人员须在此之前按 runbook 停止 pki 并补写吊销记录，`IotConnectorCrlRegressed` 保持严重级别。主备切换只丢失几秒数据时，下一次拉取即自动恢复。

现有指标 `iot_pki_crl_max_entries` 统计该签发者全部已吊销的证书，`IotPkiCrlCapacityHigh` 在它达到 4 万时告警。统计条件须同时改为与精简列表相同，否则正常轮换约两天后就会误报。

`dom.pki.certificate.revoked` 载荷新增 `reason`。connector 收到 `manual` 或缺省时按现有流程刷新 CRL；其他原因只失效绑定缓存、断开会话并通知其他节点，不刷新 CRL。

### 9.2 哪些证书可以用缓存放行

| 证书 | 绑定缓存 | 条件 |
|---|---|---|
| 平台证书 | 最长 5 分钟 | 本节点持有该签发者有效的 CRL，且其中没有该序列号 |
| 租户 CA 证书 | 不缓存，「没有绑定」的结论也不缓存 | 每次建会话查主库 |
| `first_use_pending` 为真 | 不缓存 | 同上 |

租户 CA 没有平台出具的 CRL，按 ADR-0039 约定 4 就应逐次查库。「没有绑定」若沿用现有 30 秒负缓存，设备在 JITP 中途失败后的重连会被直接拒绝，不能续做。绑定查询在 PG 单实例上实测 3700 次/秒（[PKI 设计](pki.md) §10.3），高于集群每秒建立会话的上限 1700。

### 9.3 批量复核

每个节点一个循环，每 5 分钟 ±10% 覆盖本节点全部证书会话：

1. 取当前全部证书会话，按租户分组，每组按 500 个指纹切分。
2. 逐批调用 `BatchResolveCertificateBindings(tenant_id, fingerprints[1..500])`，最多 4 个并发，按 `x509.recheck_rate`（500 个指纹/秒）限速，单次 2 秒。
3. 按结果处理：

| 状态 | 动作 |
|---|---|
| `ACTIVE`，`device_id` 与会话一致 | 保留。`first_use_pending` 为真时补报首次使用 |
| `ACTIVE`，`device_id` 不一致 | 断开 |
| `REVOKED`、`NOT_FOUND` | 失效缓存并断开 |
| `EXPIRED` | 保留，沿用现有行为 |

   证书既已吊销又已过期时返回 `REVOKED`。未吊销但签发它的租户 CA 已删除、正在删除或不再允许该产品时，也返回 `REVOKED`；`ResolveCertificateBinding` 对同样的证书返回 `PKI_CERTIFICATE_NOT_FOUND`。

- 一批失败时记录指标并跳过，下一轮再查，不断开会话。
- 任一平台签发者处于编号回退状态时，本节点暂停全部复核，已建会话保留。绑定表与 CRL 编号在同一个库，编号回退说明绑定查询也可能缺少记录，继续复核会大面积断开正常设备。恢复步骤见 [PKI 设计](pki.md) §11.2 与 runbook `pki-data-rollback`。
- 该循环取代取不到 CRL 时的逐绑定复核。CRL 协程保留现有的两项工作：决定平台证书的缓存能否使用，以及收到新列表后断开序列号在其中的会话。
- connector 先于 pki 升级（共享契约第 10 节）。这段时间批量方法返回 `UNIMPLEMENTED`，按一批失败处理。旧 pki 出具的是完整列表，平台证书的吊销仍由 CRL 协程在一个周期内生效，租户证书此时还不存在。

生效时间：事件正常时为秒级。事件与节点控制都丢失时，最迟为一个复核周期，即 5 分钟加 10% 的抖动，共 5 分 30 秒。单节点 5 万条证书会话处理一轮需要 100 秒，每轮按租户与指纹的固定次序进行，因此每个会话的复核间隔仍为一个周期。

## 10. 状态机

### 10.1 租户 CA

```mermaid
stateDiagram-v2
  state "待验证" as Pending
  state "启用" as Enabled
  state "停用" as Disabled
  state "删除中" as Deleting
  state "已删除" as Deleted
  [*] --> Pending: 登记
  Pending --> Enabled: 验证通过
  Enabled --> Disabled: 停用
  Disabled --> Enabled: 启用
  Pending --> Deleted: 删除
  Enabled --> Deleting: 删除
  Disabled --> Deleting: 删除
  Deleting --> Deleted: 已绑定证书全部吊销
  Deleted --> [*]
```

| 迁移 | 触发者 | 条件 | 副作用 |
|---|---|---|---|
| 登记 | 用户 | 证书合格、产品合格、限额未满、同租户未登记过 | 审计 `created` |
| 待验证 → 启用 | 用户 | 验证码未过期，验证证书合格，CA 未过期 | 清空验证码，`tenant_ca.changed`，审计 `verified` |
| 启用 ⇄ 停用 | 用户 | `etag` 一致；启用要求 CA 未过期 | `tenant_ca.changed`，审计 |
| 增减产品（状态不变，删除中除外） | 用户 | `etag` 一致；新增产品的条件同登记 | 已验证过的 CA 发 `tenant_ca.changed`（`PRODUCTS_CHANGED`），审计 `updated` |
| 待验证 → 已删除 | 用户 | `etag` 一致 | 扣减计数，审计 `deleted` |
| 启用、停用 → 删除中 | 用户 | `etag` 一致 | `tenant_ca.changed`，审计 `deleted`，到期告警解除 |
| 删除中 → 已删除 | 清扫任务 | 该 CA 没有未吊销证书 | 扣减计数 |

- 进入删除中即不可恢复。绑定查询在这一刻开始按 CA 状态拒绝，不等逐张吊销完成。
- 已删除的行保留公开证书，供历史证书展示签发链。重新登记同一 CA 会产生新记录，之前吊销的指纹仍然无效。
- CA 到期不改变状态。TLS 校验会拒绝它签发的证书。

### 10.2 设备证书

```mermaid
stateDiagram-v2
  state "有效，未使用" as Fresh
  state "有效" as Active
  state "宽限期" as Retiring
  state "已吊销" as Revoked
  state "已过期" as Expired
  [*] --> Fresh: 轮换签发
  [*] --> Active: API 签发、JITP 绑定
  Fresh --> Active: 首次使用
  Fresh --> Revoked: 被更新的轮换取代
  Active --> Retiring: 后继首次使用
  Retiring --> Revoked: 宽限期满
  Active --> Revoked: 人工、设备删除、CA 删除、CRL 命中
  Retiring --> Revoked: 同上
  Active --> Expired: 到期
  Fresh --> Expired: 到期
  Retiring --> Expired: 到期
  Expired --> [*]
  Revoked --> [*]
```

「有效，未使用」「宽限期」由 `first_used_at`、`retire_at` 推出，北向 `state` 仍为 `ACTIVE`，另给出对应时间字段。吊销是终态。`first_used_at` 与 `retire_at` 的写入不改变 `revision`，沿用「revision 只有 1 与 2」的约束。

### 10.3 设备的注册状态

```mermaid
stateDiagram-v2
  state "不存在" as None
  state "未激活" as Inactive
  state "已激活" as Activated
  None --> Inactive: 用户创建、免预注册、JITP
  Inactive --> Inactive: 再次注册，换新密钥
  Inactive --> Activated: 首次上线
  Activated --> None: 删除
  Inactive --> None: 删除
```

已激活不可退回未激活。更换设备硬件时，由用户重置密钥并写入新设备，或删除后重建。

## 11. 数据模型

### 11.1 关系

```mermaid
erDiagram
  tenant_ca ||..o{ tenant_ca_product : "允许的产品"
  tenant_ca ||..o{ tenant_ca_revoked_serial : "导入的 CRL"
  tenant_ca ||..o{ device_certificate : "issuer_kind = tenant"
  pki_ca ||..o{ device_certificate : "issuer_kind = platform"
  device_certificate |o..o| device_certificate : "replaces_certificate_id"
  device ||..o{ device_certificate : "device_id，跨库逻辑关联"
  device_product_usage ||..o{ device : "自动注册计数"
  tenant_ca {
    uuid id PK
    uuid tenant_id
    text fingerprint
    text state
    bigint revision
    timestamptz deleted_at
  }
  tenant_ca_product {
    uuid id PK
    uuid tenant_ca_id
    uuid product_id
    text product_key
  }
  tenant_ca_revoked_serial {
    uuid id PK
    uuid tenant_ca_id
    text serial_number
  }
  device_certificate {
    uuid id PK
    uuid device_id
    text issuer_kind
    uuid issuer_id
    uuid replaces_certificate_id
    timestamptz first_used_at
    timestamptz retire_at
    text revoke_reason
  }
  device_product_usage {
    uuid id PK
    uuid product_id
    int auto_device_count
  }
  device {
    uuid id PK
    text create_source
    timestamptz registered_at
  }
```

所有新表都有必备列（PG 规范）、`tenant_id`、强制 RLS 与逐列注释，下面不重复。都不分区。

### 11.2 iot_device

`device` 新增两列：

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `create_source` | `text NOT NULL DEFAULT 'platform'`，取值 `platform`、`registration`、`jitp` | 建设备的途径。已有行为 `platform`。决定删除时是否扣减产品计数 |
| `registered_at` | `timestamptz` | 最近一次经动态注册取得密钥的时间。HTTPS 与 MQTT 取当前时间，子设备取请求的 `receive_time` |

新表 `device_product_usage`：

| 列 | 类型与约束 |
|---|---|
| `product_id` | `uuid NOT NULL`，唯一 `(tenant_id, product_id)` |
| `auto_device_count` | `bigint NOT NULL DEFAULT 0`，`CHECK (auto_device_count >= 0)` |

增加计数的语句为 `INSERT … ON CONFLICT DO NOTHING` 后执行条件更新 `SET auto_device_count = auto_device_count + n WHERE auto_device_count + n <= limit`，影响 0 行即超限。现有两条软删除路径（用户删除设备、`dom.product.product.deleted` 触发的批量删除）都在同一事务按产品汇总 `create_source` 不是 `platform` 的行数并扣减，次序见第 5.5 节。表为空即表示计数为 0，不需要回填。

新表 `device_registration_window`（只在出现异常时写入）：

| 列 | 类型与约束 |
|---|---|
| `window_start` | `timestamptz NOT NULL`，取整到 5 分钟，唯一 `(tenant_id, window_start)` |
| `repeat_count` | `bigint NOT NULL DEFAULT 0`，激活前重复注册次数 |
| `new_source_count` | `bigint NOT NULL DEFAULT 0`，出现新来源网络的次数 |

保留 30 天，由现有安全样本清理任务删除。

新表 `device_registration_source`：

| 列 | 类型与约束 |
|---|---|
| `product_id` | `uuid NOT NULL` |
| `network` | `cidr NOT NULL`，IPv4 取 /24，IPv6 取 /48，唯一 `(tenant_id, product_id, network)` |
| `last_seen_at` | `timestamptz NOT NULL`，同一天内不重复更新，索引用于清理 |

每个产品最多 200 行，90 天未出现的行由同一清理任务删除。

`security_sample` 的类型约束增加 `REGISTRATION_ANOMALY` 与 `REGISTRATION`。

### 11.3 iot_pki

新表 `tenant_ca`：

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `display_name` | `text NOT NULL`，1～64 字符 | — |
| `fingerprint` | `text NOT NULL`，64 位小写十六进制 | DER 的 SHA-256。唯一 `(tenant_id, fingerprint) WHERE deleted_at IS NULL` |
| `certificate_pem` | `text NOT NULL`，1～16384 字节 | 公开证书 |
| `subject` | `text NOT NULL`，≤ 1024 字节 | 展示用 |
| `start_time`、`expire_time` | `timestamptz NOT NULL`，`start_time < expire_time` | — |
| `state` | `text NOT NULL`，`PENDING_VERIFICATION`、`ENABLED`、`DISABLED`、`DELETING` | — |
| `verification_code`、`verification_expire_time` | `text`、`timestamptz`，仅待验证时非空，由 CHECK 约束 | — |
| `crl_number` | `numeric(49,0)` | 最近导入的 CRL 编号，RFC 5280 允许 20 字节 |
| `crl_digest` | `bytea`，32 字节 | 判断同编号是否同内容 |
| `crl_this_update` | `timestamptz` | — |
| `crl_applied` | `boolean NOT NULL DEFAULT true` | 导入时置假，清扫完成后置真。绑定在 CA 行锁内核对序列号，因此置真之后不会再出现未处理的命中 |
| `revision` | `bigint NOT NULL DEFAULT 1` | 任何影响信任的变化加 1，`etag` 由它生成 |
| `deleted_at` | `timestamptz` | — |

索引：`idx_tenant_ca_expire_time (expire_time) WHERE state IN ('ENABLED','DISABLED') AND deleted_at IS NULL`；`idx_tenant_ca_sweep (id) WHERE deleted_at IS NULL AND (state = 'DELETING' OR NOT crl_applied)`；`idx_tenant_ca_tenant_id_created_at_id`。

新表 `tenant_ca_product`：`tenant_ca_id`、`product_id`、`product_key`。唯一 `(tenant_ca_id, product_id)`，索引 `(tenant_id, product_id)` 供产品清理。

新表 `tenant_ca_revoked_serial`：`tenant_ca_id`、`serial_number`（小写十六进制，无前导零，1～40 位）、`revoke_time`。唯一 `(tenant_ca_id, serial_number)`。内容来自租户导入的 CRL，pki 数据回退后另按审计补写（第 15 节）。

新表 `pki_tenant_usage`：唯一 `(tenant_id)`，`tenant_ca_count integer NOT NULL DEFAULT 0 CHECK (tenant_ca_count >= 0)`。未到 `deleted_at` 的 CA 都计入。

`device_certificate` 的变化：

| 列或约束 | 内容 |
|---|---|
| `issuer_kind` | `text NOT NULL DEFAULT 'platform'`，`platform` 或 `tenant` |
| `replaces_certificate_id` | `uuid`，轮换时指向旧证书 |
| `public_key_sha256` | `text`，SubjectPublicKeyInfo 的摘要。P4 前的行为空 |
| `first_used_at`、`retire_at` | `timestamptz` |
| `revoke_reason` | `text`，`manual`、`superseded`、`device_deleted`、`ca_deleted`、`ca_crl`。`CHECK (revoke_reason IS NULL OR revoked_at IS NOT NULL)`。已吊销而原因为空的旧数据按 `manual` 处理 |
| `ck_device_certificate_serial_number` | 平台证书沿用 32 位规则；租户证书为 `^[1-9a-f][0-9a-f]{0,39}$` |
| `uk_device_certificate_replaces_certificate_id` | 部分唯一，`WHERE revoked_at IS NULL AND replaces_certificate_id IS NOT NULL` |
| `idx_device_certificate_crl` | `(issuer_id, expire_time, serial_number) INCLUDE (revoked_at)`，条件为已吊销、平台签发、原因为 `manual` 或空 |
| `idx_device_certificate_retire_at` | `(retire_at) WHERE revoked_at IS NULL AND retire_at IS NOT NULL` |
| `idx_device_certificate_purge` | `(expire_time) WHERE revoked_at IS NOT NULL`，供保留期清理。未吊销的行使用现有的 `idx_device_certificate_expire_time` |

- `revoke_reason` 不强制非空，使旧版本 pki 在滚动升级期间仍能吊销。
- 新约束以 `NOT VALID` 添加再 `VALIDATE`，索引用 `CONCURRENTLY` 建立。
- `internal/data/store.go` 中固定连接 `pki_ca` 的查询改为按 `issuer_kind` 左连接两张 CA 表，否则租户证书会查不到。
- `pki_request.method` 的取值增加 `ca_created`、`ca_verified`、`ca_enabled`、`ca_disabled`、`ca_crl_imported`，`certificate_id` 列的注释改为「结果资源的 ID」。
- `security_sample` 约束增加 `TENANT_CA` 范围。

角色授权：

| 角色 | 新增授权 |
|---|---|
| `pki_app` | 新表的 `SELECT`、`INSERT`、`UPDATE`，`tenant_ca_product` 的 `DELETE`；`device_certificate` 的 `UPDATE` 列增加 `first_used_at`、`retire_at`、`revoke_reason` |
| `pki_platform` | `tenant_ca`、`tenant_ca_product` 的 `SELECT` 与只读策略，供全量信任集合与清扫枚举；`device_certificate` 的 `SELECT` 列增加 `id`、`issuer_kind`、`retire_at`、`revoke_reason`，供清扫与精简列表 |
| `pki_purge` | 见[清理与注销](p4-purge.md)，同时用于下面的保留期清理与第 15 节 device 数据回退后的修正 |

**保留期**：到期超过 180 天的证书，无论是否吊销，都由清扫任务分批删除，每批 500 条：

1. 经 `pki_platform` 取出租户与证书 ID。
2. 在业务连接的租户事务中，为仍有未解除样本的证书写已解除样本，结束到期告警，再删除这些证书的 `security_sample` 行。现有样本清理为每张证书永久保留最后一条，不随证书删除会一直增长。
3. 经 `pki_purge` 连接按主键删除证书行，因此 `pki_purge` 不需要额外的列权限。

第 2、3 步都可以重复执行，中断后下一轮重做。device 数据回退后删除已不存在的设备的租户证书（第 15 节），也使用这两步。180 天与审计保留期一致，之后仍可从审计查到签发与吊销。`pki_app` 不获得证书表的 `DELETE`。

**平台连接的审计（PG-28）**：退役清扫与保留期清理在 `expiry.pki` 租约内运行，按租约周期汇总，获得与释放租约时各写一条 `audit.pki.certificate.swept`，含各类处理条数与失败条数。信任集合每次读取全量或指定 CA 写一条 `audit.pki.tenant_ca.listed`，分页时只在第一页写。两项随 CR-7、CR-9 登记到 [PostgreSQL 规范](../standards/database-postgresql.md) PG-28。

## 12. API

### 12.1 北向

资源 `tenantCas/{tenant_ca}`，服务 `TenantCaService`，文件 `api/proto/iot/pki/v1/tenant_ca_service.proto`（新增）。

| 方法 | 路径 | 权限码 | 主体 |
|---|---|---|---|
| `CreateTenantCa` | `POST /api/v1/tenantCas` | `pki:tenantCa:create` | USER |
| `GetTenantCa` | `GET /api/v1/tenantCas/{id}` | `pki:tenantCa:read` | USER、APP |
| `ListTenantCas` | `GET /api/v1/tenantCas` | `pki:tenantCa:read` | USER、APP |
| `UpdateTenantCa` | `PATCH /api/v1/tenantCas/{id}` | `pki:tenantCa:update` | USER |
| `DeleteTenantCa` | `DELETE /api/v1/tenantCas/{id}` | `pki:tenantCa:delete` | USER |
| `VerifyTenantCa` | `POST /api/v1/tenantCas/{id}:verify` | `pki:tenantCa:verify` | USER |
| `EnableTenantCa`、`DisableTenantCa` | `POST …/{id}:enable`、`:disable` | `pki:tenantCa:update` | USER |
| `ImportTenantCaCrl` | `POST …/{id}:importCrl` | `pki:tenantCa:importCrl` | USER、APP |

- 写方法都有 `audit: true`，拒绝平台管理员代租户操作。登记信任锚等于授予接入能力，应由租户自己完成。
- CA 影响整个产品的设备接入，不属于某个部门。读写都要求数据范围为「全部」，否则读方法返回空或 `NOT_FOUND`，写方法返回 `PERMISSION_DENIED`。
- 导入 CRL 允许 APP，使客户的 CA 系统可以自动推送。
- 权限码、菜单与内置角色模板由 [IAM](p4-iam.md) 汇总：`tenant_admin` 取得 `pki:tenantCa:*`，`tenant_viewer` 取得 `pki:tenantCa:read`。

`TenantCa` 字段：`name`、`display_name`、`certificate_pem`（创建后不可变）、`products`（`products/{id}`，1～100）、`state`、`fingerprint_sha256`、`subject`、`verification_code`、`verification_expire_time`、`crl_number`（十进制字符串）、`crl_update_time`、`start_time`、`expire_time`、`create_time`、`update_time`、`etag`。

| 方法 | 关键校验与行为 |
|---|---|
| Create | `request_id` 幂等，摘要含证书指纹与产品集合。响应为 `PENDING_VERIFICATION` |
| Update | `update_mask` 只接受 `display_name`、`products`，必须带 `etag`。移除产品使该产品已绑定的证书一并失效，效果见第 6.2 节，接口注释须写明 |
| Delete | 必须带 `etag`。启用或停用的 CA 返回 `state=DELETING` 的资源；待验证的 CA 直接删除，返回删除前的内容 |
| Verify | `verification_certificate_pem` ≤ 16 KiB。已启用且该 CA 未变时幂等返回当前资源 |
| Import CRL | `crl` 为 DER 字节，≤ 1 MiB，条目 ≤ 10,000。规则见下 |
| List | 过滤 `state`、`product`，默认按 `create_time` 降序 |

CRL 导入规则：由该 CA 签名；含 CRL 编号且大于已存编号；`this_update` 不晚于当前时间加 5 分钟；不接受增量 CRL；不满足回 `PKI_CRL_INVALID`，`metadata.rule` 给出原因。编号与摘要都相同时幂等返回。事务内对 CA 行加排他锁，只新增序列号，不删除。后来的 CRL 缺少旧序列号时保持已吊销，因为平台的吊销是终态。已绑定的证书在导入后 1 分钟内由清扫任务吊销，新绑定立即被拒绝。

`DeviceCertificate` 新增输出字段：`issuer_type = 17`（`PLATFORM`、`TENANT`）、`replaces = 18`、`first_use_time = 19`、`retire_time = 20`、`revoke_reason = 21`。`ListDeviceCertificates` 过滤增加 `issuer_id`，管理员删除 CA 前可据此查看受影响的证书数。租户证书的 `ca_chain_pem` 为该租户 CA 证书。

### 12.2 内部

方法名与权限码见共享契约第 4.1 节。补充字段如下。

| 方法 | 请求 | 响应 | 时限 |
|---|---|---|---|
| `pki.ListTrustedTenantCas` | `page_size` ≤ 200、`page_token`、`tenant_ca_ids[0..200]` | `tenant_id, tenant_ca_id, state, certificate_der, products[]{product_id, product_key}, revision` | 5 s |
| `pki.AuthorizeCertificateProvisioning` | `tenant_id, tenant_ca_id, certificate_der`（≤ 4096） | `product_id, product_key, device_name, bound_device_id` | 1 s |
| `pki.BindDeviceCertificate` | 同上，加 `device_id, source_ip, device_created` | `certificate_id, created` | 1 s |
| `pki.ReportCertificateFirstUse` | `tenant_id, fingerprint_sha256` | 空 | 1 s |
| `pki.BatchResolveCertificateBindings` | `tenant_id, fingerprints[1..500]` | 同序 `{state, device_id, certificate_id, first_use_pending}` | 2 s |
| `pki.ResolveCertificateBinding` | 不变 | 追加 `first_use_pending = 5` | 不变 |
| `pki.ResolveCertificateRevocationList` | 追加 `active_only = 2` | 不变 | 不变 |
| `pki.BatchGetTenantUsage` | `tenant_ids[1..100]`，消息定义在 `iot.common.v1` | `usages[]{tenant_id, values}`，`values` 只有一个键 `tenant_cas_per_tenant` | 3 s |

`BatchGetTenantUsage` 的调用方只有 data，权限码 `pki:tenantUsage:read`。逐个租户在只读短事务中读取 `pki_tenant_usage.tenant_ca_count`，没有计数行的租户不返回，任一租户读取失败时整次返回错误，与[配额与计量](p4-quota.md)对提供方的要求一致。

一页信任集合最多 200 张 CA，证书 1.6 MB 加产品标识 1.2 MB，低于 gRPC 默认 4 MiB 上限。`ListTrustedTenantCas` 跨租户读取，经 `pki_platform` 连接执行，只返回公开信息，调用方仅 connector。其余方法经业务连接与 RLS 执行。

pki 配置 `internal.callers` 中 connector 的权限码由 2 个增加到 7 个；device 的调用方登记增加 connector 的三个注册权限码与 pki 的 `device:deviceStatus:read`；product 的 `ResolveProductConfig` 登记 pki。pki 的配置校验目前只允许 connector 出现在 `internal.callers`，改为按权限码核对调用方：`pki:tenantUsage:read` 只允许 data，其余只允许 connector。

### 12.3 新增错误

`DeviceErrorReason` 使用共享契约第 7.1 节分给凭据的 40～49 段，`PkiErrorReason` 从现有最大值 6 之后按表中次序取 7～16。

| 服务 | reason | gRPC 码 | 说明 |
|---|---|---|---|
| device | `DEVICE_ALREADY_ACTIVATED = 40` | `FAILED_PRECONDITION` | 设备码 6601 |
| device | `DEVICE_REGISTRATION_NOT_ALLOWED = 41` | `FAILED_PRECONDITION` | 6600 |
| device | `DEVICE_REGISTRATION_SIGNATURE_INVALID = 42` | `UNAUTHENTICATED` | 6603 |
| pki | `PKI_TENANT_CA_NOT_FOUND` | `NOT_FOUND` | — |
| pki | `PKI_TENANT_CA_STATE_INVALID` | `FAILED_PRECONDITION` | 当前状态不允许 |
| pki | `PKI_TENANT_CA_INVALID` | `INVALID_ARGUMENT` | `metadata.rule` |
| pki | `PKI_TENANT_CA_DUPLICATED` | `ALREADY_EXISTS` | 本租户已登记 |
| pki | `PKI_VERIFICATION_FAILED`、`PKI_VERIFICATION_EXPIRED` | `FAILED_PRECONDITION` | 持有证明 |
| pki | `PKI_CRL_INVALID` | `INVALID_ARGUMENT` | `metadata.rule` |
| pki | `PKI_PRODUCT_NOT_ALLOWED` | `FAILED_PRECONDITION` | 产品不属于本租户或不在 CA 允许范围 |
| pki | `PKI_CERTIFICATE_REVOKED`、`PKI_CERTIFICATE_BOUND` | `FAILED_PRECONDITION` | 仅内部方法返回 |

设备码由 `protocol/alink` 按[设备协议](../protocol/device-protocol-v1.md)第 4.5 节的专用映射换算。前三项和既有的 `PKI_CSR_INVALID`（6902）目前不在映射表中，按 gRPC 状态码换算会得到 412、401 与 460，因此随[设备数据与文件](p4-device-ops.md)的 DO-1 一次加入，注册、`sub/register` 与 `cert/renew` 的应答都依赖它。

超过限额使用公共的 `QUOTA_EXCEEDED`，metadata 带 `quota` 与 `limit`（十进制字符串）。`quota` 在 pki 为 `tenant_cas_per_tenant`，在 device 为 `devices_per_tenant` 或 `auto_registered_devices_per_product`。

## 13. 事件与授权

**消费**：

| 服务 | 订阅 | 过滤 | 说明 |
|---|---|---|---|
| pki | durable `pki-request` | `iot.evt.*.req.cert.>` | 第 8.1 节。登记五处见共享契约第 7.3 节 |
| pki | durable `pki-dom-purge` | `dom.device.device.purge_requested`、`dom.product.product.purge_requested`、`dom.iam.tenant.purge_requested` | 第 13.1 节 |
| connector 每个副本 | core 订阅 | `dom.pki.tenant_ca.changed` | 第 6.2 节，MQ-19 受控例外 |
| connector | `connector-dom-pki`（现有） | `dom.pki.certificate.revoked` | 按 `reason` 决定是否刷新 CRL |

**生产**（均经 outbox）：

| subject | 载荷 | 时机 |
|---|---|---|
| `dom.pki.tenant_ca.changed` | `tenant_ca_id, revision, change`，`change` 为 `ENABLED`、`DISABLED`、`PRODUCTS_CHANGED`、`DELETED` | 与状态变化同一事务。登记待验证的 CA 不发布 |
| `dom.pki.certificate.revoked` | 追加 `reason = 6` | 每次吊销 |
| `dom.pki.security.sampled` | 增加 `SCOPE_TENANT_CA` 样本 | 第 14.2 节 |
| `dom.device.security.sampled` | 增加 `REGISTRATION_ANOMALY` 样本 | 第 14.1 节 |
| `audit.pki.tenant_ca.*` | `created`、`updated`、`verified`、`enabled`、`disabled`、`deleted`、`crl_imported` | 摘要含指纹、主体名、产品、编号，不含验证码 |
| `audit.pki.certificate.renewed`、`bound` | 证书 ID、设备 ID、序列号、签发者、来源 IP。轮换另含旧证书 ID，绑定另含设备是否原已存在 | 轮换与 JITP |
| `audit.pki.certificate.swept`、`audit.pki.tenant_ca.listed` | 范围、起止时间、条数、失败数，写入平台租户 | 平台连接的跨租户读取，见第 11.3 节 |
| `audit.device.device.registered` | 设备、途径、来源 IP、是否新建、是否重复 | 每次注册与 JITP 建设备 |

自动吊销沿用 `audit.pki.certificate.revoked`，操作者 `system:pki`。现有 `CertificateAuditSummary` 只有标识、指纹与是否吊销，追加吊销原因、序列号、旧证书 ID、来源 IP、设备是否原已存在五个字段。注册与 JITP 的操作者为 `system:connector`，子设备注册为 `system:device`。

**NATS 授权**：

- `pki` 账号增加：发布 `iot.down.*`（`SYSTEM_REPLY`）、`dom.pki.tenant_ca.changed`、上表新增的审计 subject、`dlq.pki.>`；`EVENTS_0`～`EVENTS_7` 上 `pki-request` 与 `DOMAIN` 上 `pki-dom-purge` 的消费权限；订阅 `dom.iam.tenant.updated`，用于失效限额缓存。`device` 账号同样增加这项订阅。
- `connector` 账号增加订阅 `dom.pki.tenant_ca.changed`。
- `data-api` 的 DLQ 重放权显式拒绝发布 `dom.pki.tenant_ca.changed`，与现有四项广播一致。伪造的广播只能让 connector 多查一次 pki，不能改变信任。

### 13.1 清理

公共流程、核实与回执见[清理与注销](p4-purge.md)。pki 的动作：

| 范围 | 动作 |
|---|---|
| 设备 | 该设备全部未吊销证书以 `device_deleted` 吊销。证书行按保留期删除 |
| 产品 | 删除 `tenant_ca_product` 中该产品的行，受影响的 CA `revision` 加 1 并发布 `PRODUCTS_CHANGED`。CA 没有剩余产品时保留，由用户处理 |
| 租户 | 每批 500 行删除该租户的证书、租户 CA、产品、序列号、用量、请求与样本，发布 `DELETED` |

device 在产品清理时删除 `device_registration_source` 与 `device_product_usage` 中该产品的行，在租户清理时另删 `device_registration_window`。

## 14. 安全样本与告警

### 14.1 注册异常

协议 §2.6 要求对三种情况告警。前两种需要按租户通知客户，作为安全样本；第三种由平台运维处理，使用 Prometheus。

| 情况 | 判定 | 通道 |
|---|---|---|
| 激活前重复注册 | 注册时 `registered_at` 已有值 | 安全样本 |
| 来源与常见来源不符 | 该产品没有出现过的来源网络。首个网络只登记不计数，满 200 个后停止判断 | 安全样本 |
| 注册量突增 | 5 分钟速率超过前一天同时段的 5 倍，且不低于每分钟 100 次 | `IotDeviceRegistrationSurge` |

安全样本 `KIND_REGISTRATION_ANOMALY`、`SCOPE_REGISTRATION`：来源 device，`subject_id` 为租户，窗口 5 分钟，`value` 为重复注册数加新来源数，无 `limit`。为两类租户生成：最近 1 小时有异常窗口的，以及最近 3 条样本不全为 0 的。没有异常的窗口取 0，使告警能解除。第二类使采样停止超过 1 小时、恢复之后仍能补出解除所需的 3 个 0。生成代码沿用现有安全采样轮次，与配额样本同在每 5 分钟的整点执行。

开警条件为单个窗口 `value ≥ 5`，连续 3 个窗口为 0 时解除。两个数字是设计假设，上线后按误报率调整。设备因超时正常重试也会计为重复注册，因此不对单次重复告警。

子设备注册只统计重复，不统计来源，因为来源是网关。JITP 建设备两项都不统计：它不改变 `registered_at`，每次绑定另有审计。

### 14.2 租户 CA 到期

沿用 `CERT_EXPIRING` 的开警与解除规则：剩余 30 天以内开警，只有解除样本才关闭。`SCOPE_TENANT_CA`，来源 pki，`subject_id` 为租户 CA 的 ID，`value` 为剩余秒数。每天为 `ENABLED`、`DISABLED` 状态的 CA 采样，进入删除中时写 `resolved`。

### 14.3 rule 与 alarm 的改动

安全样本的种类、范围与来源在以下五处校验。两类样本与[配额与计量](p4-quota.md)第 14 节的八个范围在该文任务 QT-9 的同一次提交中加入，避免出现某处已放行、另一处仍拒绝的中间版本。取值以共享契约第 7.1 节为准：

- `api/proto/iot/event/v1/alarm.proto` 的 `security_sample.origin`；
- `api/proto/iot/alarm/v1/types.proto` 的 `AlarmPlatform`；
- `services/alarm/internal/biz/policy.go` 的 `Security.Valid`；
- `pkg/ruleengine` 的 `securityThreshold` 与 `validSecurityKind`；
- `services/rule/internal/service/workflow/domain.go` 的 `trustedSample`，以及 `biz/catalog/simulation.go` 的窗口宽度。

租户在平台安全策略中选择「注册异常」后才会收到通知，与现有安全来源相同，平台不自动建立策略。

## 15. 可靠性

| 故障 | 影响 | 处理 |
|---|---|---|
| Valkey 不可用 | HTTPS 与 MQTT 动态注册拒绝（503 / 0x88）；子设备注册不应答，消息退避重投。JITP 限速降为本地，建会话本身也需要 Valkey | 设备退避重试 |
| device 不可用 | 注册与 JITP 失败。已绑定证书在认证上下文缓存内可连接 | 503 / 0x88，JITP 为 0x87 |
| product 不可用 | 注册签名无法核验，拒绝。JITP 用产品缓存 | 同上 |
| pki 不可用 | JITP 失败；租户证书与未缓存的平台证书不能新建会话；已建会话保留 | 0x88，复核顺延 |
| pki 的 KMS 不可用 | 轮换与北向签发停止，绑定与复核正常 | `req.cert` 退避重投 |
| 广播丢失 | 信任集合最多陈旧 5 分 30 秒 | 全量重读 |
| 吊销事件丢失 | 会话最多多保留 5 分 30 秒 | 批量复核 |
| 清扫停止 | 退役证书晚于预定时间失效，仍受到期时间限制 | `IotPkiSweepStale` |
| 节点崩溃 | 注册连接中断，已提交的密钥可能没有送达 | 设备用新 nonce 重新注册 |
| pki 数据回退 | 租户 CA、CRL 导入、绑定、吊销与轮换记录回到旧时间点。之后绑定并已吊销的租户证书没有任何记录，会被当作新证书重新绑定 | 见下 |
| device 数据回退 | 恢复点之后注册或经 JITP 建立的设备行丢失。使用密钥的设备认证失败。使用租户证书的设备，证书仍绑定在已不存在的设备 ID 上，每次重连都回 0x87 | 见下 |

**pki 数据回退**沿用 [PKI 设计](pki.md) §11.2，包括其中租户 CA 证书的步骤。以下各项在放开设备流量之前完成：

- 恢复点之后绑定、随后已吊销或设备已删除的租户证书，按审计把序列号写入 `tenant_ca_revoked_serial`，否则它们会经 JITP 重新绑定。
- 用审计 `audit.pki.tenant_ca.*` 核对恢复点之后停用、删除的 CA 与移除的产品，重新执行。
- 通知受影响的租户重新导入 CRL，因为 CRL 中尚未绑定过的条目不在审计里，平台无法自行恢复。

其余经 JITP 绑定的证书在设备重连时自动重新绑定。经轮换签发的证书需要设备用旧证书重新申请，旧证书已过期的由用户重新签发。

**device 数据回退**后，恢复点之后建立的设备已经丢失。使用密钥的从审计 `audit.device.device.registered` 列出，使用租户证书的从 `audit.pki.certificate.bound` 列出，按[部署与运维第 6.2 节](p4-operations.md#62-恢复到较早时间点后的修正)处理：

- 使用密钥的设备由租户在平台重置密钥，或重新注册。
- 使用租户证书且设备行已不存在的，不论设备由 JITP 还是由平台创建，在放开设备流量之前按第 11.3 节保留期清理的第 2、3 步，删除该设备 ID 下未吊销的租户证书行。设备重连时重新执行 JITP，得到新的设备 ID。需要保留部门与标签的，由租户先重建同名设备，证书会绑定到它。
- 恢复点之后有 `audit.device.device.deleted` 的设备已被用户删除，它的证书行保留，使原证书不能让已删除的设备再次自动注册（第 7.3 节）。已吊销的行同样保留，这些证书仍不能使用。
- 设备 ID 已不存在的平台证书不能重新绑定，由租户重建设备后重新签发。

两个库恢复到同一时间点时绑定一并丢失，不需要删除证书行，但仍须按上文补写吊销。

并发与次序：

| 场景 | 结果 |
|---|---|
| 两个注册请求同时到达同一设备 | 设备行锁串行。后一个发现 `revision` 变化，重查会话后再执行。都成功时后提交者的密钥有效，另一台随后认证失败，并计为重复注册 |
| 注册与首次上线同时发生 | 注册事务查到会话则回 6601；没有查到则注册提交后，吊销水位拒绝或断开用旧密钥建立的会话 |
| 注册与删除设备同时发生 | 设备行锁串行。删除先提交时按「不存在」处理 |
| 建设备与删除产品同时发生 | 产品状态行串行，沿用现有规则 |
| JITP 绑定与停用 CA 同时发生 | CA 行锁串行。停用提交后不再有新绑定 |
| JITP 绑定与导入 CRL 同时发生 | CA 行锁串行。绑定先提交时由清扫任务在 1 分钟内吊销 |
| 轮换申请与人工吊销同时发生 | 旧证书行锁串行。吊销先提交回 403；轮换先提交时，人工吊销只针对被指定的证书 |
| 轮换申请与新证书首次使用同时发生 | 旧证书行锁串行。首次使用先提交后，符合第 7 条的重发取回原证书，另签申请回 409 |

人工吊销旧证书不会连带吊销它的后继。怀疑私钥泄露时，应在控制台查看该设备的全部有效证书并逐张吊销，runbook 写明。

## 16. 容量

### 16.1 注册与 JITP

| 项目 | 数值 | 性质 |
|---|---|---|
| 单产品注册 | 10 次/秒，1 小时 3.6 万台 | 配置上限 |
| 单出口 IP | 5 次/分钟，每天 7200 台 | 配置上限。产线经一个出口集中激活时需提前调高 `registration.per_ip` |
| 单租户 CA 的 JITP | 50 次/秒，10 万台约 33 分钟 | 配置上限 |
| 注册对 device 主库 | 单产品满速 10 个事务/秒 | 推算，相对现有写入可忽略 |
| 全平台并发 JITP | 受集群建会话上限 1700 次/秒约束，每次 2 个写事务（device 建设备，pki 绑定） | 推算，未压测 |

### 16.2 轮换

按 100 万台证书设备、90 天有效期、剩余 36 天时轮换计算，每台每 54 天一张：

- 申请 1.85 万次/天，平均 0.21 次/秒。即使集中在 1 小时内也只有 5.1 次/秒，低于单副本 20 次/秒。
- 请求正文约 1.5 KB，EVENTS 增加约 28 MB/天，远低于共享契约第 11 节的 0.20 MiB/s。
- 证书行保留 90 天有效期加 180 天，每台约 5 行。100 万台为 500 万行，按实测每行约 1.2 KB（含索引）计 6 GB。

### 16.3 会话复核

100 万条证书会话每 5 分钟一轮，合计 3333 个指纹/秒。按每批 500 个计 6.7 次 RPC/秒。租户很分散时批次变小，上限由每节点 4 个并发与 500 个指纹/秒约束。

实测（PostgreSQL 17.11，60 万行证书，本机有其他负载，未达到生产规模）：

| 查询 | 耗时 |
|---|---:|
| 500 个指纹批量查绑定，首次 / 再次 | 6.92 ms / 2.96 ms |
| 从部分索引读取 17,701 条 CRL 条目 | 2.88 ms |
| 取 200 条到期退役证书 | 0.94 ms |

### 16.4 TLS

实测（单核，AMD Ryzen 7 9800X3D，Go 1.27.5）：

| 项目 | 结果 |
|---|---|
| 筛选后对 1 张候选 CA 建池并验证 | 45.0 µs |
| 同名 CA 3 张 / 12 张 | 134 µs / 573 µs |
| 不公布 CA 名单时客户端是否发送证书 | OpenSSL 3.6.2、mbedTLS 3.6.8、GnuTLS 3.8.14、wolfSSL 5.7.6，在 TLS 1.2 与 1.3 都发送 |
| 用未登记的 CA 签发的证书 | 两个版本都握手失败 |

节点 1000 次/秒建连时，租户 CA 验证约占 4.5% 的一个核。信任集合每张 CA 解析后约 2.8 KB，1 万张约 28 MB（推算）。

以上客户端为 Linux 上的库，嵌入式设备上的实现尚未逐一验证，列入 CR-14 的互通测试。

## 17. 安全

| 威胁 | 措施 | 剩余风险 |
|---|---|---|
| `productSecret` 泄露后抢先注册 | 已激活设备不可注册；每次注册换新密钥，抢注者与真实设备必有一方认证失败；重复与新来源告警；产品设备数配额 | 未激活设备仍可能被抢注。高安全产品应使用一机一密或证书 |
| 重放注册请求 | TLS、`et` 窗口、nonce 15 分钟去重 | Valkey 丢数据后窗口内可重放一次 |
| 枚举设备是否存在 | 6600、6601 只在签名校验通过后返回 | 持有 `productSecret` 者可以枚举 |
| 用租户 CA 冒充其他租户设备 | TLS 按 `pk` 选 CA；CA 登记时核对产品归属；绑定时主库复核；绑定按租户查询 | — |
| 登记他人的 CA | 必须用 CA 私钥签发验证证书 | — |
| 租户 CA 私钥泄露 | 停用 CA、移除产品、删除 CA、导入 CRL，效果见第 6.2 节；每次绑定有审计 | 见第 7.3 节，可接管允许产品下的设备 |
| 旧证书被盗后续期 | 旧证书进入宽限期后不能再轮换；同名重建不能换到新设备的证书 | 真实设备轮换之前，持有旧私钥者可以先换出新证书。真实设备随后轮换会使其作废或收到 409，两种情况都有审计 |
| 恶意 TLS 证书消耗 CPU | 链 ≤ 4 张，叶 ≤ 4096 字节，RSA ≤ 4096 位，先按签发者筛选，沿用本地 IP 建连限速 | — |
| 大量 CRL 条目 | 单次 1 万条、1 MiB，只解析该 CA 签名通过的内容 | — |
| 密钥进入日志 | `device_secret`、签名、CSR、验证码不写日志与追踪；响应字段标注机密；`msg_log` 只存大小 | — |
| connector 被攻破 | 只能为未激活的设备取得新密钥，不能修改已激活设备 | 可冒充经过它的设备，与 P2 相同 |

服务身份的变化：device 新增 Valkey 账号 `device`；pki 新增 product 客户端与数据库角色 `pki_purge`，仍不访问 Valkey；租户 CA 只有公开证书，不使用 `pkg/crypto` 封装。`tenantCa` 北向方法纳入越权矩阵：缺权、跨租户、数据范围不是「全部」、APP 主体、平台代租户五类。

## 18. 配置

| 服务 | 配置项 | 默认 | 范围 |
|---|---|---|---|
| connector | `features.registration`、`features.jitp` | `false` | — |
| connector | `device_registration.max_attempts` | 1 | 固定为 1，其他值拒绝启动 |
| connector | `x509.tenant_ca_resync_interval` | 5m | 1m～30m |
| connector | `x509.recheck_interval` | 5m | 1m～30m |
| connector | `x509.recheck_rate`（现有，改为指纹数） | 500/s | 100～5000 |
| connector | `admission.jitp` | 50/s，突发 50 | 速率 1～1000 |
| device | `registration.per_ip` | 5/min，突发 5 | 速率 1～6000/min |
| device | `registration.per_product` | 10/s，突发 50 | 速率 1～1000/s，突发 ≥ 50 |
| device | `cache.*` | 用户 `device` | — |
| pki | `renewal.grace` | 168h | 24h～720h |
| pki | `renewal.sweep_interval` | 1m | 10s～10m |
| pki | `renewal.rate_limit` | 20/s，突发 100 | 速率 1～200/s |
| pki | `retention.certificates` | 4320h（180 天） | ≥ 4320h |
| pki | `product.*` | 与现有 `device` 客户端同一组连接参数 | — |
| pki | `purge.db.*`（[清理与注销](p4-purge.md)定义） | 用户 `pki_purge` | 保留期清理也使用它，因此 `purge.enabled` 关闭时仍须配置 |

`features.jitp` 打开而 `mqtt.tls_addr` 与 `mqtt.wss_addr` 都为空时拒绝启动。产品设备数、租户设备数与租户 CA 数取自 iam 的有效限额，不设本地配置；读取失败时的行为见共享契约第 9.1 节。

## 19. 监控、告警与 SLO

| 指标 | 类型与标签 |
|---|---|
| `iot_device_registrations_total` | Counter，`channel`（`https`、`mqtt`、`sub`、`jitp`）、`result` |
| `iot_device_registration_duration_seconds` | Histogram，`method` |
| `iot_device_registration_anomalies_total` | Counter，`kind`（`repeat`、`new_source`） |
| `iot_connector_registrations_total` | Counter，`transport`、`result` |
| `iot_connector_registration_connections` | Gauge，当前注册连接 |
| `iot_connector_jitp_total` | Counter，`result` |
| `iot_connector_jitp_duration_seconds` | Histogram |
| `iot_connector_client_certificate_rejections_total` | Counter，`reason`（`size`、`key`、`name`、`untrusted`、`expired`、`pending`） |
| `iot_connector_trusted_tenant_cas` | Gauge，`state` |
| `iot_connector_tenant_ca_sync_timestamp_seconds` | Gauge，最近一次全量成功时间 |
| `iot_connector_certificate_recheck_timestamp_seconds` | Gauge，最近一轮完成时间 |
| `iot_connector_rechecks_total`（现有） | `kind="certificate"` 改为批量复核的逐指纹结果，其中 `result="revoked"` 是由复核而不是事件发现的吊销 |
| `iot_pki_renewals_total` | Counter，`result` |
| `iot_pki_renewal_duration_seconds` | Histogram，从 `receive_time` 到应答发布 |
| `iot_pki_certificates_overdue_retirement` | Gauge，已过 `retire_at` 仍未吊销 |
| `iot_pki_sweep_timestamp_seconds` | Gauge |
| `iot_pki_tenant_cas` | Gauge，`state` |
| `iot_pki_quota_rejections_total` | Counter，`quota` |

标签不含设备、租户、产品与 CA 标识。`result` 取第 5.6、7.1、8.1 节列出的结果名。

| 告警 | 条件 | 级别 |
|---|---|---|
| `IotDeviceRegistrationSurge` | 5 分钟速率大于前一天同时段 5 倍且 ≥ 100 次/分钟，持续 10 分钟 | 警告 |
| `IotDeviceRegistrationRepeatBurst` | 重复注册 ≥ 50 次/5 分钟 | 警告 |
| `IotDeviceRegistrationUnavailable` | 注册因依赖失败的比例 > 5%，持续 5 分钟，且 ≥ 10 次 | 严重 |
| `IotConnectorJitpFailures` | JITP 超时与依赖失败比例 > 5%，持续 10 分钟，且 ≥ 10 次 | 警告 |
| `IotConnectorTenantCaTrustStale` | 距最近全量成功 > 900 s | 警告 |
| `IotConnectorCertificateRecheckStale` | 距最近一轮完成 > 900 s 且有证书会话 | 严重 |
| `IotPkiRenewalFailures` | 轮换因依赖失败 > 5%，持续 15 分钟，且 ≥ 10 次 | 警告 |
| `IotPkiRetireBacklog` | 逾期未退役 > 1000，持续 15 分钟 | 警告 |
| `IotPkiSweepStale` | 距最近清扫 > 10 分钟 | 警告 |

每个告警对应 `docs/ops/runbooks/<服务>/` 下以告警名转小写短横线命名的手册，例如 `iot-pki-sweep-stale.md`。另加两份操作手册：`pki/tenant-ca-compromise.md`（租户 CA 泄露的处置）、`device/registration-batch-activation.md`（产线集中激活前调高限速与事后恢复）。

SLO：注册可用性 99.9%（分母不含 4xx 与限速）；JITP 在 3 秒内完成 99%；轮换从接收到应答 10 秒内 99%。写入 `deploy/observability/slo/` 的 device、connector、pki 三个文件。看板在三个服务现有看板各加一行。

## 20. SDK 与模拟器

### 20.1 设备 SDK

`sdk/device-go` 新增：

```go
// Register 用产品密钥换取设备密钥。成功后应用必须先持久化再连接。
func Register(ctx context.Context, cfg RegisterConfig) (deviceSecret string, err error)

// RenewCertificate 生成 CSR 并申请新证书。signer 的私钥须已由应用保存。
func (c *Client) RenewCertificate(ctx context.Context, signer crypto.Signer) (tls.Certificate, error)

// Reconnect 正常断开当前连接并立即用最新凭据重连。
func (c *Client) Reconnect(ctx context.Context) error
```

- `RegisterConfig`：`ProductKey`、`DeviceName`、`ProductSecret`、`Endpoints`、`TLS`、`ConnectTimeout`。端点支持 `https://`、`tls://`、`wss://`，拒绝明文方案。
- 重试：6602、429、503、超时与网络错误按协议 §11.8 退避，每次使用新的 `et` 与 `n`。6600、6601、6603、6900、6901 立即返回 `*RegisterError`，由应用处理。直到 `ctx` 结束。
- `RenewCertificate` 核对返回证书的公钥与 CN，不一致时返回错误。429、500、503 与超时按协议 §11.8 退避重试，以同一私钥重试得到同一证书；403、404、409、460、6901、6902 立即返回错误，由应用处理。直到 `ctx` 结束。
- 完整的轮换步骤为：生成并保存私钥，`RenewCertificate`，保存证书，`UpdateCredential`，`Reconnect`。SDK 不写磁盘，存储方式由应用决定。文档给出掉电安全的写入次序和示例。
- 建议在证书剩余 40% 有效期时轮换，并加 ±10% 抖动。提供 `RenewTime(cert) time.Time` 计算该时刻。
- 子设备注册在网关 SDK 中提供，见[网关](p4-gateway.md)。

### 20.2 模拟器

- `scenario.Group.Auth` 增加 `register_https`、`register_mqtt`、`jitp`。前两种由 `provision` 创建开启动态注册的产品，`jitp` 由 `provision` 生成临时 CA、登记并完成验证。
- 动作增加 `rotate_certificate`，参数为触发时刻与批次速率。
- 压测环境把 `registration.per_ip` 调到 6000/min，因为全部模拟设备来自少数地址。
- 新增场景 `p4-registration`（1 万台免预注册）、`p4-jitp`（1 万台，2 个租户各 1 张 CA）、`p4-cert-rotation`（1 万台证书设备在 10 分钟内轮换）。

## 21. 测试

| 层级 | 用例 |
|---|---|
| `protocol/devicesign` | 注册字段与口令解析结果一致；TV-4 向量；fuzz `ParseRegisterFields` |
| device biz | 第 5.1 节每个格子；第 5.4 节每一步的拒绝与次序，断言后续依赖没有被调用；配额三种超限；批量首个失败项 |
| device 集成 | 100 并发注册同一设备，结果只有 200 与 503，且只有最后一个 200 的密钥有效；在会话查询之后、加锁之前插入另一次注册，断言重查会话；并发免预注册不超过产品限额；与首次上线、删除设备、删除产品并发；网关行与子设备行由子设备注册、标签写入、分组成员变更同时加锁，不死锁；两条软删除路径后计数与实际行数一致；Valkey 断开时拒绝；PG 提交后丢失响应再注册；`LoadPendingSecrets` 返回当前密钥且不改变 `revision`，已激活、已删除、归属已变时不返回任何密钥 |
| connector 单元与引擎 | HTTPS 分派：`/mqtt`、`/v1/register`、其他路径、缺长度、分块、超长、重复键、请求走私样例；MQTT：第 5.3 节表格每行、第二次发布、60 秒超时、摘流；引擎中没有残留客户端与订阅 |
| connector TLS | 平台证书、租户证书、错误产品的租户证书、同名 CA、带无关中间证书、过期 CA、停用 CA、快照未加载、会话恢复；TLS 1.2 与 1.3 各一遍 |
| connector 复核 | 丢弃吊销事件与节点控制后会话按时断开；删除 CA、移除产品后租户证书会话按时断开；CRL 回退时不断开；一批失败不影响其他批；批量方法返回 `UNIMPLEMENTED` 时，平台证书的吊销仍经 CRL 生效 |
| pki biz 与集成 | 第 6.1 节每条规则；第 6.2 节四种操作的效果；CRL 导入每条规则；绑定的五种冲突；第 8.1 节表格每行，含三种指纹为空的来源；同一事件投递三次只有一张证书；两个副本同时清扫；轮换、首次使用、清扫与吊销并发不死锁；保留期清理后证书与样本都为零且到期告警解除；`BatchGetTenantUsage` 只允许 data，不返回没有计数行的租户；角色权限（`pki_app` 不能删除证书） |
| 数据回退 | pki：租户证书绑定并吊销后删除其证书行，执行恢复语句，`AuthorizeCertificateProvisioning` 返回 `PKI_CERTIFICATE_REVOKED`，不新建设备；没有吊销的租户证书重新绑定成功；设备已删除的租户证书不能重新绑定；CA 以新 ID 重新登记后执行语句，已重新绑定的证书在一轮清扫内吊销；语句重复执行结果不变。device：保留绑定、删除设备行，重连得到 0x87，删除未吊销的租户证书行之后重连重新建设备并绑定，已吊销的仍被拒绝。平台创建后用租户证书首连的设备同样能恢复。恢复点之后已删除的设备用原证书重连得到 0x87，不新建设备 |
| JITP 故障注入 | CA 停用与同名设备已禁用时 MQTT 5 得到 0x87、3.1.1 得到 0x05；在第 7.2 节每个停止位置终止 connector，换到另一个节点重连后立即续做，不受负缓存影响；每个下游分别延迟 2 秒，总时长不超过 3 秒；第 100 次重复首次连接不新增设备 |
| 兼容 | 旧 connector 与新 pki、新 connector 与旧 pki 两种组合下，签发、吊销、CRL 均正常 |
| rule / alarm | 两类样本的开警与解除，伪造来源被拒 |
| 越权矩阵 | 第 12.1 节全部方法 |
| e2e `test/e2e/credentials_test.go` | HTTPS、MQTT、子设备注册后上线；JITP 后上报；轮换后新旧证书；同名重建后旧证书不能轮换与连接；删除租户 CA 后设备断开；经 apigw 的租户 CA 全流程 |
| 互通 | 16.4 节四种 TLS 客户端，加 Paho C、ESP-IDF 与一种 RTOS 上的 mbedTLS |
| 压测 | 第 20.2 节三个场景 |

### TLA+ 模型

[RegistrationCheck](tla/registration-check/RegistrationCheck.tla) 用两个请求共享同一个 nonce，检查窗口内最多一个请求进入产品验签，且只有确认占用后才能验签。TLC 遍历 29 个状态。让结果未知的请求继续验签时，两条性质都能复现反例。模型假定 Valkey 保存占位直到到期，省略限速、时钟偏差、过期、存储丢失与产品响应。

[Renewal](tla/edge/Renewal.tla) 用一张旧证书、两次申请检查首次使用前不退役、进入宽限期后不能另签。正常场景 7 个不同状态，允许单独吊销后继时 9 个。省略自然到期、首次使用回报晚于后继替换及会话缓存。其他凭据模型见[验证附录](tla/edge/README.md#设备凭据)。

CR-9 集成用例在新证书首次使用提交后，以同一公钥重发取回原证书。单独吊销后继，等签发节流期结束，再用旧证书分别提交相同与不同公钥。两次均须得到 409，签发记录不增加，退役时间不变。另让首次使用在事务外签发与锁内复核之间提交，确保候选证书未保存。

## 22. 发布与回滚

步骤编号与[共享契约](p4-contracts.md)第 10 节相同：

1. proto、`protocol/devicesign`、`pkg/crypto`、错误码、NATS 与 Valkey 授权。
2. rule、alarm 识别新样本。
3. iam 提供权限目录与有效限额，否则建设备与登记租户 CA 会返回 `UNAVAILABLE`。
4. connector 全部副本。两个开关仍关闭，TLS 改为新的校验方式，会话复核改为批量。用平台证书设备回归连接、吊销与重连。到第 5 步完成前，批量复核一直失败，`IotConnectorCertificateRecheckStale` 会触发，发布窗口内按计划静默。
5. device 与 pki 的迁移和发布，次序不限。迁移只加列、加表、加索引与放宽约束，旧版本可继续运行。Valkey 账号 `device` 先于服务创建。核对 `pki-request`、`pki-dom-purge` 已建立，批量复核恢复。
6. processor 全部副本。
7. 打开 processor 的 `features.device_requests`，轮换可用。打开 connector 的 `features.registration`，在一个试点产品验证。再打开 `features.jitp`，核对每个副本的 `iot_connector_tenant_ca_sync_timestamp_seconds` 已更新。
8. 开放租户 CA 北向入口。试点租户登记 CA 后，核对 `iot_connector_trusted_tenant_cas` 与数据库一致。

`features.*` 需滚动重启生效。开关打开期间部分副本尚未重启时，设备可能连到旧配置的副本并收到 0x87，按退避重试即可。

**回滚**：

- 回退 connector 之前先关闭 `features.jitp` 与 `features.registration`。回退 pki 之前只需关闭 `features.jitp`，动态注册不经过 pki。关闭 JITP 后使用租户证书的设备无法连接，已建会话在下次重连时断开，须先告知租户。
- connector 可以回退到旧版本。旧版本只接受来源为 processor 的系统应答和来源为 command 的下行，会丢弃 device、command、ota、pki 的应答与 device 的通知，并把拓扑解除的吊销事件送入死信。因此先关闭 command 的 `features.jobs`，再关闭 processor 的 `features.split_uplink` 与 `features.device_requests`，回退 device，最后回退 connector，完整次序见[部署与运维第 5.5 节](p4-operations.md#55-回退矩阵)。
  - 旧版本请求全量 CRL，其中包含轮换退役的证书。100 万台轮换规模下约 3 天累计到 5 万条，此后 pki 拒绝出具，旧 connector 改为逐次查询主库并逐绑定复核，设备仍能连接，吊销仍生效。
  - 旧版本把列表缺少旧序列号判为数据回退并拒绝新会话。回退前先把 pki 的 `retention.certificates` 调大到不再删除任何证书，重新前进后再恢复。
  - 证书轮换随 `features.device_requests` 关闭而暂停，`cert/renew` 回 501。设备继续使用当前证书，SDK 默认在剩余 40% 有效期时申请，90 天的证书还有约 36 天可用。
- 只回退 device 时，先关闭 processor 的 `features.split_uplink`、`features.device_requests`，以及 connector 的 `features.registration`、`features.sub_devices`，旧版本没有注册的内部方法，也不返回子设备归属。`features.jitp` 可以保持打开：尚未绑定的租户证书首次连接被拒绝，已绑定的不受影响。旧版本软删除设备时不扣减自动注册计数，计数会偏大。重新前进后按 `create_source` 不是 `platform` 且未删除的实际行数重写一次 `device_product_usage`，步骤写入[部署与运维](p4-operations.md)。
- pki 回退二进制后，`pki-request` 没有消费者，请求最多在 EVENTS 保留 24 小时，设备收不到应答并按超时重试。重新前进后按第 8.1 节的判定处理积压。旧版本不认识租户证书，使用它们的设备在回退期间不能连接。批量复核返回 `UNIMPLEMENTED`，平台证书的吊销由 CRL 协程负责，已建立的租户证书会话不再复核。
- 迁移不执行 down。

## 23. 实施任务

| 编号 | 内容 | 依赖 | 完成条件 |
|---|---|---|---|
| CR-1 | proto：两个内部服务的方法与字段、`TenantCaService`、事件与样本、错误 reason；`devicesign.ParseRegisterFields`；密钥与签名算法检查移到 `pkg/crypto` | 共享契约评审通过 | `buf breaking` 通过，解析 fuzz 通过，pki 原有测试不变 |
| CR-2 | device：迁移、Valkey 客户端与账号、`AuthorizeDeviceRegistration` | CR-1 | 第 5.4 节用例通过，SEC-55 例外写入规范 |
| CR-3 | device：`RegisterDevice`、`PrepareRegistration`、`RegisterInTx`、`LoadPendingSecrets`、`ProvisionDevice`、`BatchGetDeviceStatus`、两级配额与两条软删除路径的扣减、审计，`internal.callers` 增加 connector 的三个权限码与 pki 的 `device:deviceStatus:read` | CR-2，限额缓存（QT-3），设备码映射（[设备数据与文件](p4-device-ops.md)的 DO-1） | 第 5.1、5.5、5.7 节用例通过，并发 1000 次无死锁，计数与实际设备数一致。网关的 GW-4 依赖本任务 |
| CR-4 | connector：HTTPS 注册 | CR-3 | 第 5.2、5.6 节用例通过，请求走私用例全部拒绝 |
| CR-5 | connector：MQTT 注册连接 | CR-3 | 第 5.3 节用例通过，`-race` 通过，注册连接不出现在会话注册表与连接事件中 |
| CR-6 | pki：租户 CA 迁移、用例、北向接口、CRL 导入、配额、`BatchGetTenantUsage` 与调用方校验。同时提交 pki 到 product 的调用方向与 product 侧的验签公钥，pki 发布 `dom.pki.tenant_ca.changed`、`audit.pki.tenant_ca.*` 与订阅 `dom.iam.tenant.updated` 的 NATS 授权 | CR-1，用量消息（QT-1），限额缓存（QT-3），IAM 权限目录 | 第 6.1、12.1、12.2 节用例与越权矩阵通过，全栈中完成一次登记与验证，变更事件由 pki 的账号发出 |
| CR-7 | connector：信任集合与 TLS 选择。同时提交 connector 订阅 `dom.pki.tenant_ca.changed` 的 NATS 授权与 `pki:trustedCa:read` | CR-6 | 第 6.2、6.3 节用例通过，1000 张 CA 下握手成功，跨租户证书被拒，全栈中停用 CA 后快照由广播更新 |
| CR-8 | JITP：pki 两个方法与 connector 编排。同时提交 pki 发布 `audit.pki.certificate.bound` 的 NATS 授权，以及 pki 的 `internal.callers` 中 connector 的 `pki:certificate:provision`、`pki:certificate:bind` | CR-3、CR-7 | 第 7 节用例与故障注入通过，CA 停用与同名设备禁用都得到 0x87，空闲 P99 ≤ 1 s |
| CR-9 | pki：`pki-request` 轮换、首次使用、清扫、证书与样本的保留期清理、`pki_purge` 连接。同时提交 `pki-request` 的消费授权与五处登记，以及 pki 发布 `iot.down.*`、`audit.pki.certificate.renewed`、`audit.pki.certificate.swept` 的授权 | CR-6，processor 转发（DP-5），设备码映射（DO-1），`pki_purge` 角色与授权（[清理与注销](p4-purge.md)） | 第 8 节表格逐行有用例，三次投递一张证书，全栈中设备收到 `renew_reply` |
| CR-10 | connector：`auth.certificate`、首次使用上报、批量复核；pki：精简 CRL、`iot_pki_crl_max_entries` 的统计条件、吊销原因与审计摘要字段；数据回退的恢复语句与用例。同时提交 pki 的 `internal.callers` 中 connector 的 `pki:certificate:reportUse`、`pki:certificate:resolve` | CR-8、CR-9 | 第 9 节用例与新旧版本组合通过，事件全丢时 5 分 30 秒内断开。第 21 节数据回退的用例通过 |
| CR-11 | 注册异常与租户 CA 到期两类样本的生成。第 14.3 节五处校验的修改与配额的八个范围合并为一次提交，在 QT-9 中完成，本任务不另改这五处 | CR-3、CR-6、QT-9 | 两类样本的开警、解除、伪造来源用例通过，采样停止超过 1 小时后告警仍能解除 |
| CR-12 | pki 清理参与方，含 `pki-dom-purge` 的消费授权与五处登记。本专题各任务已提交的 NATS、Valkey 授权与调用方向的 Helm 渲染、越权反例与汇总核对 | CR-2、CR-6、CR-7、CR-9，`pkg/purge` | 三种清理后残留为零，登记表测试通过。Compose 与 Chart 的授权一致，未授权的发布、订阅与调用全部被拒绝 |
| CR-13 | SDK 与模拟器 | CR-4、CR-5、CR-9 | 示例程序完成注册与掉电后轮换，三个场景可运行 |
| CR-14 | 指标、看板、告警、SLO、runbook（含按第 15 节更新 `pki-data-rollback.md`）、e2e、互通与压测 | 全部 | G1～G7 逐条留证，实测值写回第 16 节 |

NATS 与 Valkey 授权、调用方向与验签公钥、durable 登记随首次使用它们的任务提交，不等到 CR-12，否则全栈联调会被拒绝访问，见[总览第 5.1 节](p4.md#51-批次)。

随任务修改的规范：`security.md` SEC-55（CR-2）；`messaging-nats.md` 的 durable、MQ-19 例外、账号授权（CR-7、CR-9、CR-12）；`database-postgresql.md` PG-28 的两项平台任务（CR-7、CR-9）；`observability.md` 的指标与告警登记（CR-14）。

### 23.1 移交项归宿

| 移交项 | 归宿 |
|---|---|
| CN-N-3 与 connector 职责表的两行 | 第 5～9 节，CR-4、CR-5、CR-7、CR-8、CR-10 |
| D-N-10 | 第 5 节，CR-2、CR-3 |
| D-N-11（免预注册的产品设备数） | 第 5.5、11.2 节，CR-3。数值归[配额与计量](p4-quota.md) |
| D-N-20 | 第 7 节，CR-8 |
| D-N-24 | 第 8.1 节，CR-9 |
| D-N-7（子设备动态注册的规则） | 第 5.7 节，CR-3。归属与应答归[网关](p4-gateway.md) |
| D-N-5（证书） | 第 13.1 节，CR-12 |
| P-N-12 | 第 5、7 节。注册量突增与重复注册告警在第 14.1、19 节 |
| PKI 设计 P4 范围：在线轮换、租户 CA、持有证明、JITP | 第 6～9 节。租户注销归[清理与注销](p4-purge.md)，套餐限额归[配额与计量](p4-quota.md) |
| PKI 设计中生产 Chart、压测及灾备演练 | 属于 P5，保留在 [PKI 设计](pki.md)第 15 节 |
| ADR-0039 复审 | [ADR-0059](../adr/0059-certificate-renewal-and-crl-scope.md) 部分取代约定 5、6，其余继续有效 |
| [P2 数据面共享契约](data-plane.md)第 3.2 节的「动态注册、JITP」「证书轮换」两行 | 第 5、7、8 节，开关见第 22 节 |
| 协议 §3.2 分阶段拒绝表的动态注册一行 | 第 5.2、5.3 节，协议改为写明能力未启用时的应答 |
| [product 设计](product.md)第 14 节的已知缺口：注册量突增与重复注册没有告警 | 第 14.1、19 节，CR-11、CR-14 |
| S-N-2（注册与证书轮换部分） | 第 20 节，CR-13 |
| product 签名失败 runbook 中的 P4 步骤 | CR-14 更新该手册，加入 `iot_device_registrations_total` 的查法 |
| 总体设计 P4 范围「动态注册、JITP、证书轮换」 | 全文 |

### 23.2 本阶段不做

| 项目 | 理由 |
|---|---|
| 分片 CRL、增量 CRL | 精简后列表只含未过期的人工吊销，5 万条上限对应 100 万台中 5% 被人工吊销 |
| 硬件签名 | P4 没有这项需求。采用前按 ADR-0059 的复审条件重新评审 |
| 公开 CRL 分发点 | 没有第三方校验平台设备证书的需求 |

## 24. 开放问题

| 编号 | 问题 | 建议 | 影响 |
|---|---|---|---|
| CQ1 | JITP 遇到已存在设备时是否绑定（共享契约 Q2） | 已定：绑定，见第 7.3 节 | `ProvisionDevice`、`BindDeviceCertificate` 与协议 §2.7.2 |
| CQ2 | 注册异常的阈值 5 与 3 个窗口 | 先按此值上线，试点两周后按误报率调整 | 只改 `securityThreshold` 与模拟窗口 |

## 25. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过 | 见 [0269](../0269-p4-design-decisions.md) |
