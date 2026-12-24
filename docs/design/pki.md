# pki 服务设计

| 项目 | 取值 |
|---|---|
| 阶段 | P1 身份与模型，证书基础 |
| 模块 | `services/pki`，管理面 gRPC，REST 由 apigw 转码 |
| 契约 | [iot.pki.v1](../../api/proto/iot/pki/v1)，[ADR-0039](../adr/0039-pki-device-certificate-binding.md)（已接受） |
| 关联 | [0076](../0076-pki-design-and-contracts.md)、[0077](../0077-pki-service.md)、[0109](../0109-p2-dependent-adr-acceptance.md)、[总体设计](../architecture/platform-design.md) §2、§5.1、§6、§10，[设备协议](../protocol/device-protocol-v1.md) §2.7，[device](device.md) D-N-19、D-N-23、D-N-24 |

## 1. 背景

平台以 `productKey.deviceName` 作为设备证书的 CN。设备名可以复用，证书和密钥却可能存续多年。名称本身无法说明发证时的设备与连接中的设备是否相同。P1 在设备注册之后完成签发和吊销，向 P2 提供可核对的绑定与吊销列表。

## 2. 目标

| 编号 | 验收条件 |
|---|---|
| G1 | 导入 iotctl 的密封 CA 文件和被包裹的 DEK，验证链、指纹和密钥配对。重复导入不重置签发身份，不在数据库保存根私钥 |
| G2 | 用户或应用以正确签名的 CSR 签发客户端证书，校验证书链、用途、有效期和公钥。具备代生成权限的用户能一次性取得设备私钥 |
| G3 | 使用租户和真实发起者的数据范围核对设备，拒绝越权、禁用、CN 错配和错误签名。指纹只指向原设备 ID |
| G4 | 并发吊销只产生一次状态变更、审计和通知。事务提交后主库核验立即拒绝。签名 CRL 包含对应序列号且编号递增 |
| G5 | 经网关验证 IAM 目录、鉴权、分页、etag、不可回放、BOLA、同名重建，内部接口仅允许 connector 服务身份 |
| G6 | 本地初始化、重启、运行时依赖、最小权限、指标、日志、追踪、SLO、规则测试和处置手册可验证 |

## 3. 非目标

- P2 由 connector 终止 TLS、校验链与会话，负责实际连接拒绝、失效传播、会话复核与踢线。P1 验收使用签发的真实证书和受限服务身份。
- P4 接入设备在线轮换、租户 CA 注册与私钥持有证明、JITP 和租户注销。设备发起的轮换以连接认证得到的 ID 为准，禁止重新按名称绑定。
- 0088 已交付 [Helm 服务模板](../../deploy/helm/starling/README.md)，包含只读的迁移凭据和运行时独立的签名、验证与 Transit 配置。本地全栈沿用 Compose。生产依赖、容量压测和生产 KMS 运维随 P5 交付。

## 4. 架构

```mermaid
flowchart LR
  subgraph Ops["离线与一次性运维"]
    I["iotctl ca init / verify"] -->|"密封包"| B["pki import-ca"]
  end
  subgraph Plane["管理面"]
    G["apigw"] -->|"用户或应用"| P["pki"]
    P -->|"SERVICE pki"| D["device"]
    P -->|"角色权限"| A["iam"]
    P --> K["KMS"]
    P --> PG[("iot_pki")]
    P -->|"审计、证书吊销"| N["JetStream"]
    N -->|"iam 权限失效"| P
  end
  B --> PG
  B --> K
  C["connector（P2）"] -->|"指纹与 CRL"| P
  N -->|"吊销复核"| C
```

- `service` 只做资源名、主体、分页、错误与 protobuf 映射。`biz` 定义证书、身份、签名与仓储端口、授权和事务边界。`data` 负责 PostgreSQL、KMS、X.509、审计、outbox 和 device 客户端。`server` 装配与关闭资源。
- iam、device 走生成客户端，分别使用 `iot-internal-iam`、`iot-internal`。出站清除入站令牌。内部授权默认拒绝，服务令牌不携带租户。通过 `pkg/iamclient` 订阅权限广播并处理断线后的失效。
- 使用 `pkg/clock` 和 `pkg/idgen`。证书序列号由 `crypto/rand` 生成正的 128 位随机值，资源 ID 是 UUIDv7，两者用途不同。

## 5. 关键流程

### 5.1 导入

`iotctl ca init` 持有离线根密钥。一次性作业读取 [iotctl 文件规范](../ops/iotctl.md) 的 `pki.json`、证书文件、中间 CA 的 `*.key.sealed` 和 `dek-store.json`。只接受已知格式版本、合法文件名、相互匹配的代次、UUID、有效期和指纹。校验自签根、中间 CA 的路径长度为零、签发用途、CRL 用途、公开链与密封私钥的公钥。用 `pkg/crypto` 的 `platform / pki_ca / private_key / CA ID` 作为 AAD。校验不通过时不写库。

导入在平台事务内串行。相同 CA 再导入不得清除已签发证书、重置 CRL 编号或变更身份。只有经过完整验证的较新一代能变为当前签发者，历史签发者保留只读验证与 CRL 能力。KEK 重包裹后可重新导入同一代的密封材料。服务实例从数据库读取中间 CA，运行期不挂载离线目录或迁移凭据。

`pki import-ca --dir <目录>` 以 `pki_importer` 身份运行。最小输入为清单、两张当前代公开证书、当前中间 CA 的密封私钥与 DEK 文件。密封包读取限于指定目录内的普通文件，单文件上限为 1 MiB。导入和切换使用事务级咨询锁，签发提交使用对应的共享锁并再次确认当前代。

KEK 轮换按下列顺序执行。上线前在隔离环境演练，保留恢复所需旧版本。

1. 更新 KMS。先让所有副本可同时解开新旧版本。
2. 离线执行 `iotctl kek rewrap --pki-dir <目录>`。再次校验 CA，然后只把最小输入交给导入作业。
3. 重跑 `pki import-ca`。对历史代次按 DEK 版本取新包裹值，逐一验证可解开旧中间 CA 并匹配公钥，在同一事务中更新，任何一项失败整体回滚。用原证书有效期内的时间检查历史材料不会重新激活已过期的 CA。
4. 核对数据库各代 `kek_version` 和平台审计，验证当前签发与未过期历史 CRL。确认离线目录、在线数据库、其他共用同一 KEK 的服务和备份恢复都不再依赖旧版本后，才允许退役。离线目录检查本身不能证明数据库已更新。

### 5.2 签发

```mermaid
sequenceDiagram
  participant U as 用户或应用
  participant G as apigw
  participant P as pki
  participant D as device
  participant S as 签发器
  participant DB as iot_pki
  U->>G: 申请签发或显式代生成
  G->>P: 已认证主体、请求、跟踪上下文
  P->>P: 校验权限、数据范围来源、参数和限流
  P->>D: ResolveDeviceIdentity(tenant, pk, dn, scope)
  D-->>P: 设备 ID 与禁用状态
  alt 不可见或禁用
    P-->>G: 拒绝
  else 已核实
    P->>S: 校验 CSR 或生成密钥，构造客户端证书
    S-->>P: 叶证书与可选的一次性私钥
    P->>DB: 事务写证书、请求去重与审计
    DB-->>P: 提交成功
    P-->>G: 公开证书或一次性交付结果
    G-->>U: 响应
  end
```

1. 产品标识和设备名服从设备协议。调用者不能传入租户、部门、凭据身份或任意数据范围。以经过验证的主体构造 `TargetScope`，包括 ALL、部门、部门及下级、自定义与本人。device 负责展开与鉴权。产品不可见、设备不存在或越权均为 `PKI_DEVICE_NOT_FOUND`。已禁用返回 `PKI_DEVICE_DISABLED`。
2. CSR 至多 16 KiB，必须恰好是一个签名有效的 PKCS#10 请求。CN 必须唯一且与申请目标逐字节相等。接受 ECDSA P-256、RSA 2048 至 4096 位及强签名算法。只取公钥，签发端重新构造 Subject、用途和有效期，忽略外部要求的 CA、SAN、服务端用途或其他扩展。解析与验签入口需要 fuzz 测试。
3. 代生成只允许有独立权限的本租户用户。设备私钥为 P-256、PKCS#8 PEM，禁止存入数据库、幂等缓存、日志、审计或消息。显式代租户签发一律拒绝，避免管理员取得设备身份。
4. 有效期 validity 采用 Duration，省略时 90 天，最短 1 小时，最长 365 天。开始时间允许最多五分钟时钟偏差，但不得早于父证书生效时间。申请的截止时间超过 CA 寿命时拒绝。叶证书只用于客户端认证和数字签名。
5. 每次签发都要重新核对身份。原设备在核验后与事务提交间被删除时，证书仍然指向旧 ID。连接端必须比较设备 ID，不得只看 CN。

### 5.3 吊销与连接校验

```mermaid
sequenceDiagram
  participant U as 管理者
  participant P as pki
  participant DB as PostgreSQL
  participant N as DOMAIN
  participant C as connector
  U->>P: RevokeDeviceCertificate(name, etag)
  P->>P: 核对数据范围和原绑定
  P->>DB: 锁定租户证书行，比较 etag
  alt 首次吊销
    P->>DB: 更新状态和版本，写审计与吊销 outbox
  else 已吊销且版本符合
    P->>DB: 返回既有状态
  end
  DB-->>P: 提交
  P-->>U: 证书资源
  P-->>N: relay 发布吊销事件
  N-->>C: 使缓存失效并复核已有连接
  C->>P: ResolveCertificateBinding
  P-->>C: 已吊销的绑定返回 NOT_FOUND
  C->>P: ResolveCertificateRevocationList
  P-->>C: 签名 CRL 和单调递增的编号
```

- 权威状态是主库中的证书记录。仅未吊销且在有效期内的绑定可返回，pki 每次读主库，不缓存正向指纹结果。connector 从已核实的设备上下文取得租户，以实际证书计算指纹，核对签发链、时间、设备 ID、设备状态和吊销状态，任一项不符或无法核实则拒绝新连接。
- 新连接以主库绑定查询放行。connector 可以缓存绑定，但只有在持有该签发者验签通过、未过期且不含该序列号的 CRL 时才可以用缓存放行。取不到新 CRL 时，新连接逐次查询主库，已建会话保留并以绑定查询复核，绑定查询也不可用时拒绝新连接。重新拉取到的 CRL 编号低于拉取前已接受的最高编号，或编号相同而内容不同时，拒绝该签发者的新连接并告警，直到按[第 11 节](#11-可靠性)恢复。每次出具都会递增编号，恢复后的编号可能很快超过旧值，因此这项检查不能代替恢复流程中先补齐吊销记录、再提升编号的步骤。完整规则见 ADR-0039，缓存时长、复核周期与吊销生效时限由 connector 设计给出。
- CRL 是由中间 CA 签名的全量列表，按签发者分区。内部请求触发有审计的平台操作。按 CA 串行分配编号，仅读取所需的序列号和吊销时间，无租户或设备列表接口。KMS 解封在行锁之前，取得锁后再核对指纹、时间和编号。下一次更新不晚于一小时后，且不超过 CA 到期时间。签名或提交失败不返回结果。取列表的并发快照可能落后于刚提交的吊销，因此 CRL 不能单独作为放行依据，连接端的绑定缓存由吊销事件失效，并由周期复核兜底。
- 新证书与吊销记录分开保留。相同名称下的旧设备证书永不重绑。不在 P1 对 `device.deleted` 事件执行不可逆的自动吊销。ALL 范围管理员可按证书 ID 查询并吊销孤立记录，其他用户必须经实时数据范围核对原设备 ID。

## 6. 状态机

```mermaid
stateDiagram-v2
  [*] --> 有效: 签发并提交
  有效 --> 已过期: 到达截止时间
  有效 --> 已吊销: 管理者吊销
  已过期 --> 已吊销: 补记吊销
  已吊销 --> 已吊销: 幂等重复请求
```

有效期自然结束不改变 revision。吊销是唯一可写的终态，成功返回后没有恢复入口。

```mermaid
stateDiagram-v2
  [*] --> 当前: 首次导入
  当前 --> 当前: 相同身份重导入
  当前 --> 历史: 新一代生效
  历史 --> 历史: 维护旧链与 CRL
```

## 7. 数据模型

```mermaid
erDiagram
  PKI_CA ||--o{ DEVICE_CERTIFICATE : signs
  DEVICE_CERTIFICATE ||--o{ PKI_REQUEST : references
  PKI_CA {
    uuid id PK
    int generation UK
    text chain_pem
    bytea private_key_cipher
    bytea wrapped_dek
    bigint crl_number
  }
  DEVICE_CERTIFICATE {
    uuid id PK
    uuid tenant_id
    uuid device_id
    uuid issuer_id
    text serial_number
    text fingerprint_sha256 UK
    timestamptz expire_time
    timestamptz revoked_at
    bigint revision
  }
  PKI_REQUEST {
    uuid id PK
    uuid tenant_id
    uuid request_id
    text method
    uuid certificate_id
    timestamptz expire_time
  }
```

- 业务表有标准审计列和逐列注释，关系由代码维护。`device_certificate` 和 `pki_request` 强制 RLS，显式携带租户条件。证书按租户、设备、创建时间与 ID 建索引，签发者与序列号组合唯一，指纹唯一。业务账号不得删除证书。
- `pki_ca` 为平台级表（PG-27），每代保存可信公开链、密封密钥、版本、被包裹的 DEK 和 CRL 编号。业务账号只读，CA 身份、密封材料由运维作业更新。跨租户 CRL 与到期监控只使用 `pki_platform` 连接、授权列和显式平台上下文（PG-28），在平台租户记录审计。离线导入使用单独的 `pki_importer`，只可读取 CA、插入新代、更新密封材料和当前代标志、追加审计，不能设置 CRL 编号、操作租户表或建表。排障账号不可读取 CA 密文和 DEK。平台账号不参与设备证书的业务签发和吊销。
- `pki_request` 记录 24 小时的请求摘要、主体与公开结果。对同租户、方法、请求 ID 串行，内容或操作者变化拒绝。代生成的重复请求只返回冲突。到期记录可重用，清理按到期索引分批处理。北向另由 apigw 按 API-82 去重。
- `mq_outbox` 沿用共享迁移，业务变更和通知原子提交。PG 迁移用 goose，角色名经校验后授权。审计、业务表与签发材料以相同恢复点备份。

## 8. API 与权限

北向前缀为 `/api/v1`。权限码见 [服务契约](../../api/proto/iot/pki/v1/device_certificate_service.proto)，内部方法不注册到网关。

| 方法 | 路径 | 权限 | 主体 |
|---|---|---|---|
| GetDeviceCertificate | GET `/deviceCertificates/{id}` | `pki:deviceCertificate:read` | 用户、应用 |
| ListDeviceCertificates | GET `/deviceCertificates` | 同上 | 用户、应用 |
| IssueDeviceCertificate | POST `/deviceCertificates:issue` | `pki:deviceCertificate:issue` | 用户、应用 |
| GenerateDeviceCertificate | POST `/deviceCertificates:generate` | `pki:deviceCertificate:generate` | 本租户用户 |
| RevokeDeviceCertificate | POST `/deviceCertificates/{id}:revoke` | `pki:deviceCertificate:revoke` | 用户、应用 |
| ResolveCertificateBinding | 仅 gRPC | `pki:certificateBinding:resolve` | connector |
| ResolveCertificateRevocationList | 仅 gRPC | `pki:certificateRevocationList:read` | connector |

- Read 按 ID 越权统一 `PKI_CERTIFICATE_NOT_FOUND`。无过滤条件只允许 ALL。其他范围用 `product_key="a1B2c3D4e5F" AND device_name="pump-001"` 的等值组合筛选，查询前核实可见 ID，不可见返回空页。禁止未知字段、重复条件、单边条件与非等值操作。
- 列表默认按创建时间与 ID 倒序，支持 `create_time` 与 `create_time desc`。默认 20 条，最大 500 条。支持键集令牌和不超过 10000 的 skip，两者互斥。令牌绑定租户、条件、设备 ID 和排序，返回总数。
- 变更请求可携带 UUIDv4 `request_id`。吊销支持 `etag` 和 `If-Match`，不符返回 `CONFLICT`。授权失败或身份核实依赖异常时不写证书和审计成功记录。
- [错误码表](../api/error-codes.md) 登记专属原因。无效 CSR 和有效期分别使用 `PKI_CSR_INVALID`、`PKI_VALIDITY_INVALID`。错误消息不回显敏感内容。应用认证、权限、参数、配额和临时依赖错误复用公共原因。

## 9. 事件与审计

| 主题 | 载荷与提交点 | 处理 |
|---|---|---|
| `dom.pki.certificate.revoked` | `iot.pki.certificate.revoked.v1`，`DomainEvent` 包含 `CertificateRevokedPayload`，与首次吊销同事务 | P2 由 connector 失效绑定、刷新 CRL 和复核连接。按证书 ID、版本幂等 |
| `audit.pki.certificate.{issued,generated,revoked}` | `AuditRecord` 仅含公开标识和状态摘要，操作主体、租户与方法来自服务上下文 | iam 审计消费 |
| `audit.pki.ca.{imported,crl_signed,expiry_checked}` | 导入、平台签名 CRL 和到期检查的范围及结果 | 平台审计，禁止输出证书原文和密钥 |
| `dom.iam.permission.changed` | iam 权限变更，逐副本广播 | 更新进程内权限缓存 |

NATS 独立用户仅能发布本服务审计和吊销事件、操作 `outbox.pki` 和 `expiry.pki` 租约及所需管理主题，不能管理业务流。按 [MQ 规范](../standards/messaging-nats.md) 使用 mid 去重，核心安全判断不依赖消息准时到达。

## 10. 容量评估

DOMAIN、AUDIT 的 MaxBytes、流量假设和维护窗口见[共享的 JetStream 容量评估](jetstream.md#1-单副本容量评估)。

以下是初始估算，须在 P5 校准，不能作为实测承诺。

| 项目 | 估算与限制 |
|---|---|
| 连接池 | 每实例 20 条业务连接和 4 条平台连接。部署 N 个实例需预留 24N 条 PgBouncer 客户端连接，迁移与单连接导入作业另计。生产全部后端池合计不得超过 PostgreSQL 连接上限的 80% |
| 数据 | 百万张证书按每张约 2 KiB 的 PEM、绑定与元数据估算约 2 GiB，不含索引、审计和副本。公开链由每代 CA 共享 |
| 证书列表 | 500 张 × 约 4 KiB 的叶与链约 2 MiB。超大查询按页读取，限制过滤条件与偏移 |
| 签发 | 签名、设备核实与密钥解包必须有超时和限流，每副本默认每租户每秒 5 次、突发 20 次，签发与代生成共用一个桶，避免代生成消耗挤压指纹查询 |
| CRL | 每项按约 40 字节估算，5 万项约 2 MiB。单个签发者的吊销项硬上限为 50000，超过时拒绝出具，不输出截断的 CRL。接近上限时按评审方案扩容或评估分片。切换签发代次只让新证书计入新签发者，旧代已签发的证书吊销后仍计入旧代，已占用的容量也不会释放 |
| 到期提醒 | 受控平台任务统计未来 30 天内未吊销的叶证书和 CA 到期余量，指标无租户或序列号标签 |

## 11. 可靠性

- 签发前的网络读取、签名在持有证书行锁之前完成，事务内固定身份和结果。临时故障返回 `UNAVAILABLE`，不自动重试有副作用的方法。调用方丢失一次性响应时，先查询受影响设备的证书，再吊销和重新申请。
- 主库无法访问时停止签发、核验和吊销。KMS 不可用时，未能加载签名器的签发和 CRL 请求失败，已有公开证书、绑定核验和吊销写入不依赖私钥。但就绪检查包含签发材料，KMS 持续不可用时副本会被摘除，绑定核验随之不可用。
- NATS 断开时 outbox 保留待发布记录。恢复后按原 ID 发布，处理隔离记录前先核实失败原因。每个副本维护 iam 缓存，选主发布由 `pkg/leader` 和 `pkg/mq/outbox` 负责。
- 就绪检查包含数据库、当前签发材料和消息依赖。监控 CRL 编号与恢复点，数据库恢复导致编号倒退时先恢复权威吊销记录并提升编号，再允许连接。

## 12. 安全

API 仅通过经认证的边界暴露，生产北向使用 HTTPS。禁止在文档、测试夹具、仓库或镜像中保存 CA 或叶私钥。测试密钥使用标准库按运行生成。

### 12.1 STRIDE 威胁分析

| 类别 | 威胁 | 控制与验证 |
|---|---|---|
| S 身份伪造 | 冒用签发服务或复用同名设备身份 | 按签发方固定公钥、服务名与令牌受众。按租户和设备 UUID 绑定证书，测试同名设备删除重建和跨租户查询 |
| T 篡改 | 篡改 CSR、请求 CA 扩展、替换或回退 CA 材料 | 检查 CSR 长度、唯一 CN、签名与密钥策略，用独立客户端证书模板签发。运维入口导入密封包时核实文件路径、清单版本、签名链、指纹、公钥配对、AAD 与代次 |
| T 篡改 | 绕过吊销或重放过期的 CRL | 主库核对有效期与状态。消费方独立验签并检查编号与到期时间，事件仅触发失效与复核 |
| R 抵赖 | 否认签发、代生成、吊销或 CA 操作 | 证书变更与审计 outbox 同事务提交。按主体、租户、证书 ID、指纹和操作核对 [第 9 节](#9-事件与审计) 的审计，平台任务使用系统身份。测试审计写入失败时事务回滚 |
| I 信息泄露 | 获取或回放他人的设备私钥 | 代生成仅对有专门权限的本租户用户开放，私钥标记 SECRET 并单次交付。禁止在日志、缓存、数据库、事件或审计中保留私钥。测试重放冲突、拒绝响应和 outbox 内容 |
| D 拒绝服务 | 大量签名请求或过大的列表、CRL 耗尽资源 | 依 [第 10 节](#10-容量评估) 限制每副本的租户签发速率和查询页大小。单个签发者的吊销项超过 50000 时拒绝出具，不输出截断的 CRL，接近上限时告警并扩容。多副本部署需按副本数核算总签发负载 |
| E 权限提升 | 缺权、跨租户或超出数据范围操作证书，滥用内部服务权限 | 按方法校验主体类型和权限，再检查租户 RLS 与设备范围。平台代租户不得签发或代生成。仅 connector 可查绑定和取 CRL，pki 仅获设备身份查询权限 |

### 12.2 对外 RPC 越权矩阵

[gRPC 集成测试](../../services/pki/server/authorization_integration_test.go) 按 proto 逐个读取方法的权限声明，在同租户和其他租户分别去掉对应角色，保留其余证书权限。缺权必须返回 `PERMISSION_DENIED`，匿名调用返回 `UNAUTHENTICATED`。应用还需同时具备匹配的令牌范围，代生成仅允许用户调用。

[北向验收](../../test/e2e/pki_test.go) 以可读目标设备但无 PKI 权限的用户验证五个方法均返回 403。具备相应权限的其他租户用户、同租户 SELF 范围外的用户应得到以下结果。

| 操作 | 预期结果 |
|---|---|
| 按 ID 读取、吊销 | 404，`PKI_CERTIFICATE_NOT_FOUND` |
| 合法 CSR 签发、代生成 | 404，`PKI_DEVICE_NOT_FOUND` |
| 按产品和设备过滤列表 | 200，记录及总数为零，不发下一页令牌。非 ALL 无过滤条件时返回 403 |

拒绝后重新读取原证书并检查设备绑定。集成测试对照 PostgreSQL 的证书、幂等记录和证书审计及吊销事件数量，排除并行运行的 CA 到期检查。

## 13. 监控告警

管理端口暴露 `/healthz`、`/readyz`、`/metrics`。采用共享 gRPC 时延、返回码、池、授权、选主、outbox 指标和 PKI 专属指标。通过 trace_id 串联 apigw、pki 与 device，禁止在 span 中写 CSR 或证书正文。审计与日志按租户定位，指标使用有界结果、操作和服务标签。

| 指标或目标 | 使用方式 |
|---|---|
| 对外接口 30 天可用性 99.9% | 按 Unknown、Internal、Unavailable、DataLoss、DeadlineExceeded 计算错误预算 |
| 内部绑定核验 30 天可用性 99.95% | 单独计算认证关键路径，排除查无有效记录的业务拒绝 |
| 业务与运行 | 签发结果、吊销数、指纹核验、内部调用拒绝、到期量、CRL 生成与容量、CA 剩余寿命、outbox 延迟与隔离 |
| 告警与手册 | `iot-pki` 看板，Sloth 规格及多窗口燃烧率、私钥签发异常、CA 到期、吊销和依赖处置。部署任务交付 promtool 测试与逐条手册 |

到期巡检只在 `expiry.pki` 当选副本上执行，每轮上任立即刷新，默认每 15 分钟一次。巡检成功后一起更新 `iot_pki_expiring_certificates`、`iot_pki_issuer_expiration_timestamp_seconds`、`iot_pki_crl_max_entries`、`iot_pki_expiry_check_timestamp_seconds`。监控按当选副本和时间戳识别旧样本。`iot_pki_operations_total` 按 RPC 与 `ok/rejected/error` 统计请求（含重复），精确吊销次数以事务审计为准。`iot_pki_internal_calls_total` 记录内部授权判定。

## 14. 发布与回滚

1. 先发布生成契约。运行 pki 数据库迁移，生成或从受信离线包导入中间 CA。部署 NATS 最小授权、公钥、KEK 与分页密钥。
2. 检查 iam、device 已登记 pki 公钥与内部权限，发布 pki 并检查健康、验签、指纹和吊销。IAM 目录同步后开放网关，最后运行全栈验收。
3. 回滚时先停止新的签发与代生成，保留查询与吊销能力。只回退兼容的应用版本，保留已签发的绑定、吊销、outbox 和签发代次。不得回退 CA 私钥或 CRL 编号。迁移只前滚。

## 15. 开放问题与任务

| 事项 | 落地方式 |
|---|---|
| P1 服务实现 | [0077](../0077-pki-service.md) 已实现服务、导入、鉴权、持久化、指标和真实依赖测试 |
| P1 跨服务登记 | [0078](../0078-pki-apigw-iam-catalog.md) 已登记 5 条路由和 IAM 目录 v4。`tenant_admin` 获得 `pki:deviceCertificate:*`，`tenant_viewer` 获得 `pki:deviceCertificate:read`，两者均无内部权限 |
| P1 发布 | [0081](../0081-pki-deploy-observability-e2e.md) 已接入[本地全栈](../ops/local-environment.md#611-pki-的初始化与凭据)与 [PKI 值班手册](../ops/runbooks/pki/README.md)。`TestPKIOverGateway` 验收签发与吊销、权限、同名重建、CRL、吊销事件和一次性交付 |
| P1 越权矩阵 | [0090](../0090-pki-authorization-matrix.md) 已按 TEST-48 验证五个对外方法，覆盖缺权、跨租户、SELF 范围与拒绝后的持久化状态 |
| ADR-0039 | 已接受（[0109](../0109-p2-dependent-adr-acceptance.md)）。未替代现有 ADR |
| P2 接入 | D-N-23，实际连接与失效时限、分布式会话复核、CRL 拉取和缓存，规则按 ADR-0039，数值见 [connector 设计](connector.md) 第 6.5 节（0101）。connector 接入前把签发材料从就绪检查中分离，使 KMS 故障期间仍能核验绑定（ADR-0039 约定 4 的前提） |
| P4 与 P5 | 租户 CA、JITP、在线轮换、按套餐限额、生产 Chart、压测及灾备演练 |

## 16. 评审记录

| 日期 | 范围 | 结论 |
|---|---|---|
| 2026-12-16 | 实现前自查，审阅数据归属、签发者范围、CA 密文、同名重建及重试 | 将代生成与 CSR 权限分离。吊销通知只负责失效，指纹核验读主库。证书历史保留原 ID，限制低范围用户跨设备列表 |
| 2026-12-16 | API 合约校验 | 核对七个方法的权限、主体和 HTTP 边界，确认私钥为受限响应字段。固定吊销事件样例。人工架构评审另行记录 |
| 2026-12-17 | STRIDE 与越权测试自查 | gRPC 集成与独立栈北向测试确认权限不足、对象不可见与空页的边界。拒绝后证书和设备绑定保持不变 |
