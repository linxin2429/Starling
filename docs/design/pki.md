# pki 服务设计

| 项目 | 取值 |
|---|---|
| 阶段 | P1 身份与模型，证书基础 |
| 模块 | `services/pki`，管理面 gRPC，REST 由 apigw 转码 |
| 契约 | [iot.pki.v1](../../api/proto/iot/pki/v1)，[ADR-0039](../adr/0039-pki-device-certificate-binding.md)（已接受） |
| 关联 | [0076](../0076-pki-design-and-contracts.md)、[0077](../0077-pki-service.md)、[0109](../0109-p2-dependent-adr-acceptance.md)、[总体设计](../architecture/platform-design.md) §2、§5.1、§6、§10，[设备协议](../protocol/device-protocol-v1.md) §2.7，[device](device.md) D-N-19、D-N-23、D-N-24 |

> **P3 增量设计。** [P3 接入设计](p3-integration.md) §3 与[告警设计](alarm.md) 定义临期证书采样、覆盖与恢复条件。安全样本不携带证书正文、密钥或主体原文。

[0248](../0248-p3-scope.md) 增加 `security-sample.pki` 领导者。获得领导权后即巡检，之后每个 UTC 日开始时按租户扫描叶证书，每批最多 100 条。失败时最迟五分钟后重试。同一证书在一个 UTC 日内只保存一条在用样本，窗口终点取该轮实际开始时刻。剩余秒向下取整，可为负数。过期证书继续上报，平台 CA 沿用原巡检。

证书的设备绑定不可变，同一设备允许同时拥有多张叶证书。签发新证书无法证明旧证书已停用。替换流程必须以旧证书的权威吊销完成退役，吊销事务给该证书 ID 写入唯一解除证据。升级期间由旧副本执行的吊销在后续巡检补齐。若时钟回拨或同微秒吊销，终结窗口至少比前一窗口晚 1 微秒，事件发生时间与 `ce-time` 对齐到不早于窗口终点的毫秒。历史样本保留至少 30 天，每张证书最后一次在用和终结证据继续保留。用 `iot_pki_security_samples_total` 和 `audit.pki.security.collected` 对账。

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
- P4 接入设备在线轮换、租户 CA 注册与私钥持有证明、JITP，见[设备凭据](p4-credentials.md)。租户注销见[清理与注销](p4-purge.md)。设备发起的轮换以连接认证得到的 ID 为准，禁止重新按名称绑定。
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
- CRL 是由中间 CA 签名的全量列表，按签发者分区。P4 的 connector 改为只请求未过期的人工吊销，范围见[设备凭据](p4-credentials.md)第 9.1 节。内部请求触发有审计的平台操作。按 CA 串行分配编号，仅读取所需的序列号和吊销时间，无租户或设备列表接口。KMS 解封在行锁之前，取得锁后再核对指纹、时间和编号。下一次更新不晚于一小时后，且不超过 CA 到期时间。签名或提交失败不返回结果。取列表的并发快照可能落后于刚提交的吊销，因此 CRL 不能单独作为放行依据，连接端的绑定缓存由吊销事件失效，漏收的事件由周期复核发现。
- 新证书与吊销记录分开保留。相同名称下的旧设备证书永不重绑。不对 `device.deleted` 事件执行不可逆的自动吊销。P4 收到设备清理请求并经 device 核实后，吊销该设备的证书（[清理与注销](p4-purge.md)第 7.1 节）。ALL 范围管理员可按证书 ID 查询并吊销孤立记录，其他用户必须经实时数据范围核对原设备 ID。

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

### 10.1 内部接口的到达率

调用方只有 connector，参数见 [connector 设计](connector.md)第 6.5 节：每个节点对每个签发者每 5 分钟（±10%）拉取一次 CRL，绑定缓存 5 分钟，取不到 CRL 时每节点每秒最多逐个复核 500 个绑定。

| 接口 | P2 压测（4 节点） | 生产估算（15 节点） | 依据 |
|---|---|---|---|
| `ResolveCertificateRevocationList`，常态 | 每签发者 48 次/小时 | 每签发者 180 次/小时 | 每节点每 5 分钟一次；失败时每节点按 1～30 秒退避重试 |
| 同上，批量吊销期间 | 每节点每签发者最多 1 次/秒 | 同左 | 事件触发的拉取按签发者 1 秒内合并，同一签发者串行 |
| `ResolveCertificateBinding`，常态 | 不超过 X.509 设备的重连速率 | 同左 | 缓存命中且 CRL 有效时不查询 |
| 同上，全量重连且取不到 CRL | 3700 次/秒 | 9200 次/秒 | 集群建连上限 1700 次/秒加每节点 500 次/秒的复核 |

绑定查询是业务连接池上的一次唯一索引读取。2 个副本、每个 20 条连接、单次 2 毫秒时可达每秒约 2 万次，高于上表的峰值。

### 10.2 CRL 出具的耗时与调用时限

同一签发者的出具由 CA 行锁串行，并占用平台连接池，增加副本不能提高它的速率。本机实测的是一次调用的全程耗时，经 gRPC，含 PostgreSQL、本地 KMS 与审计写入；多节点一栏为同时调用时最慢的一次：

| 吊销数 | 大小 | 单个节点 | 4 个节点同时 | 15 个节点同时 |
|---|---|---|---|---|
| 10000 | 360 KB | 0.04 秒 | 0.14 秒 | 0.4 秒 |
| 50000（上限） | 1.8 MB | 0.14 秒 | 0.6 秒 | 1.7～3.1 秒 |

50000 条、15 个节点各自串行调用、每秒最多一次，持续 60 秒时，中位数约 2 秒，最慢 8.6 秒。

- **调用时限**：调用方为 CRL 单独设置 10 秒时限，绑定查询为 1 秒。CRL 沿用 1 秒时，上限规模下 15 个节点同时拉取有 8 个超时；超时的节点按「取不到新 CRL」处理，清除该签发者的绑定缓存并逐个复核会话，反而增加 pki 的负载。拉取在后台执行，较长的时限不影响设备建连。
- **超时的计数**：调用方超时的请求在 pki 侧多数计为 `rejected`（取消），少数计为 `error`（超过截止时间），后者会触发 critical 的 `IotPkiCrlSigningFailures`。排查时先按 `grpc_code` 区分超时与签发失败。
- 大小低于 gRPC 默认的 4 MiB 接收上限，调用方不需要调整它。

### 10.3 P2 容量复验

在 `services/pki` 执行下列命令。每轮持续五分钟，压测与常规集成测试分开运行。附加 `-short` 时每轮缩短至十秒，仅供核对环境。

```sh
GOMAXPROCS=8 go test -tags='integration,load' -run '^TestPKICapacity$/^Bindings$' -count=1 -timeout=6m -v ./server
GOMAXPROCS=4 go test -tags='integration,load' -run '^TestPKICapacity$/^CRL$' -count=1 -timeout=6m -v ./server
```

测试在同一进程中装配两个独立的 pki 实例，各自监听 TCP 端口，使用各自的业务连接池（20 条）与平台连接池（4 条）。实例共用临时 PostgreSQL、NATS 和本地 KMS。每个模拟 connector 使用独立的 gRPC 连接和服务令牌源，轮流分配到两个实例，禁用客户端自动重试。每秒分别检查两个实例的 `/readyz`。

- 先完成一次真实签发，按证书行宽构造查询所需的绑定与吊销元数据。每轮开始前解析完整 CRL，校验签名和条数。
- 第一轮在 1 万条有效测试绑定间轮转，按每秒 3700 次调度 111 万次查询，单次时限 1 秒。任一请求调度迟于计划一秒即判定压力不足。4 个节点在窗口中点同时拉取一次 1 万项的 CRL。
- 第二轮将吊销数增至 5 万。15 个节点分别串行拉取，每个节点的两次发起至少相隔一秒，单次调用时限 10 秒。两轮均按调用耗时的升序排列，以向上取整的排名计算 P99。

**[0166](../0166-p2-load.md) 的复验结果**。Go 1.27.5，Linux/amd64，16 个逻辑 CPU，约 30 GiB 内存。下表的 `GOMAXPROCS` 供两个 pki 实例与全部 gRPC 压测客户端共同使用，PostgreSQL 与 NATS 另在测试容器中运行。每轮的两副本合计 600 次就绪检查全部成功。

| 场景 | GOMAXPROCS | 成功次数 | P50 | P99 | 最大耗时 |
|---|---|---|---|---|---|
| 1 万条吊销，绑定查询 | 4 | 1110000 | 1.88 ms | 73.34 ms | 222.10 ms |
| 同轮 4 个节点同时拉取 CRL | 4 | 4 | 75.05 ms | 147.28 ms | 147.28 ms |
| 5 万条吊销，15 个节点并发拉取 CRL | 4 | 3379 | 1.322 s | 2.102 s | 2.681 s |
| 1 万条吊销，绑定查询复测 | 8 | 1110000 | 1.99 ms | 12.66 ms | 95.40 ms |
| 复测时 4 个节点同时拉取 CRL | 8 | 4 | 77.54 ms | 142.66 ms | 142.66 ms |

绑定查询在 `GOMAXPROCS=4` 下无失败，但 P99 超过 50 ms。保持两个实例、连接池、请求速率、时限与二进制完全相同，将压测进程并行度提高到 8 后，最大调度延迟从 230.52 ms 降至 62.87 ms，绑定 P99 降至 12.66 ms，全部请求成功。两次的 4 路周期 CRL 拉取均满足 1 秒要求。该结果仅适用于这组资源条件，生产应按压测端与服务端各自的 CPU 预算核对尾延迟。

5 万条吊销记录的 CRL 约 1.8 MB，15 个节点连续拉取五分钟，未出现超时或签名失败。保留 10 秒调用时限与 1 秒的事件合并间隔。较早的一次共享主机测试中，压测端未达到计划的绑定速率，且 CRL 出具发生数据库操作超时。生产需同时观察数据库锁等待与签发耗时，不能以进程就绪代替 CRL 出具能力。

## 11. 可靠性

- 签发前的网络读取、签名在持有证书行锁之前完成，事务内固定身份和结果。临时故障返回 `UNAVAILABLE`，不自动重试有副作用的方法。调用方丢失一次性响应时，先查询受影响设备的证书，再吊销和重新申请。
- 主库无法访问时停止签发、核验和吊销。KMS 不可用时，签发、代生成与 CRL 出具返回 `UNAVAILABLE`；公开证书的查询、绑定核验和吊销写入不依赖私钥，照常可用，副本也不被摘除。connector 此时按「取不到新 CRL」处理，逐次查询绑定。
- NATS 断开时 outbox 保留待发布记录。恢复后按原 ID 发布，处理隔离记录前先核实失败原因。每个副本维护 iam 缓存，选主发布由 `pkg/leader` 和 `pkg/mq/outbox` 负责。
- 监控 CRL 编号与恢复点。数据库恢复导致编号倒退时，先恢复权威吊销记录并提升编号，再允许连接，步骤见第 11.2 节。

### 11.1 就绪检查与启动

签发材料分两个方法检查：

| 方法 | 内容 | 用途 |
|---|---|---|
| `ChainReady` | 读取当前代 CA 的公开部分，校验指纹、有效期、签发链与共享环境禁止的 CA。不访问 KMS | 就绪检查 `pki-issuer`；启动检查 |
| `SignerReady` | `ChainReady` 的内容，另经 KMS 解封私钥并核对公钥 | 周期检查（第 13 节） |

就绪检查只包含绑定核验与吊销需要的依赖：

| 检查 | 是否包含 | 理由 |
|---|---|---|
| `postgres`（业务连接池） | 是 | 绑定核验与吊销都依赖它 |
| `pki-issuer`（`ChainReady`） | 是 | 没有有效的签发链说明尚未导入 CA 或配置错误，不应接收流量 |
| `nats` | 是 | 与其他服务一致。NATS 不可用时 connector 同样拒绝新会话，摘除 pki 不扩大影响 |
| `postgres-platform`（平台连接池） | 否 | 只有 4 条连接，由 CRL 出具与到期巡检使用。多个节点同时拉取大的 CRL 时，请求在 CA 行锁上排队并占满连接，健康检查的 Ping 可能超过 2 秒，会摘除副本并使绑定核验一起不可用 |
| KMS 与私钥 | 否 | 只影响签发与 CRL 出具，由第 13 节的 `iot_pki_signer_ready` 观测 |

**启动**：预发布与生产环境在监听端口之前依次执行 `ChainReady` 与平台连接池的一次 Ping，任一失败即拒绝启动，使错误的 CA 或平台账号口令在发布时暴露。`SignerReady` 失败不阻止启动，KMS 故障期间副本可以重启和扩容。

### 11.2 数据回退后的恢复

iot_pki 恢复到较早的时间点时，之后提交的吊销记录与 CRL 编号会丢失：已吊销的证书重新变为有效。connector 只能发现它已持有 CRL 的签发者编号倒退，重启过的节点发现不了，因此恢复期间 pki 必须停止服务。停止期间新的 X.509 连接被拒绝，已有会话保留。步骤由 DBA 与证书服务负责人执行：

```mermaid
flowchart TD
  A["把 pki 缩为 0 副本<br/>再恢复 iot_pki"] --> B["从 iam 审计取得<br/>恢复点之后的全部吊销"]
  B --> C["同一事务补写吊销记录<br/>并提升全部签发者的 CRL 编号"]
  C --> D["启动 pki，核对 CRL 与绑定"]
  D --> E{"connector 的编号倒退告警<br/>在一个周期内恢复"}
  E -->|是| F["登记并关闭"]
  E -->|否| G["逐节点滚动重启 connector"]
  G --> F
```

1. **停止 pki**，再执行数据库恢复。已经在回退后的数据上运行过的，立即停止。
2. **取得丢失的吊销**。以 DBA 账号查询 iot_iam，起点取恢复点之前 10 分钟：

   ```sql
   SELECT DISTINCT ON (resource_name)
          tenant_id, split_part(resource_name, '/', 2)::uuid AS certificate_id, created_at AS revoked_at
   FROM audit_log
   WHERE source = 'pki' AND resource_type = 'pki.iot/DeviceCertificate' AND action = 'revoked'
     AND result = 'succeeded' AND source_id IS NULL AND created_at >= '<恢复点 - 10 分钟>'
   ORDER BY resource_name, created_at;
   ```

   iam 的数据同时回退时，改用 DOMAIN 流中的 `dom.pki.certificate.revoked`，它保留 7 天，不随 PostgreSQL 回退。
3. **补写并提升编号**。以 DBA 账号连接 iot_pki，把上一步的结果导入临时表 `revoked`，在同一事务中执行：

   ```sql
   UPDATE device_certificate c
   SET revoked_at = r.revoked_at, revision = 2, updated_at = now(), updated_by = 'system:pki'
   FROM revoked r
   WHERE c.tenant_id = r.tenant_id AND c.id = r.certificate_id AND c.revoked_at IS NULL;

   UPDATE pki_ca
   SET crl_number = GREATEST(crl_number, extract(epoch FROM now())::bigint), updated_at = now(), updated_by = 'system:pki';
   ```

   编号每次出具加 1，长期平均远低于每秒 1 次，因此当前的 Unix 秒数一定大于曾经出具的任何编号，不需要查找原来的最高编号，重复恢复时同样成立。
4. **核对**：启动 pki；抽取步骤 2 中的证书，绑定查询返回 `PKI_CERTIFICATE_NOT_FOUND`；新出具的 CRL 编号不小于写入值，条目数等于库中的吊销数。
5. **恢复 connector**：`iot_connector_crl_regressed_issuers` 应在一个拉取周期内回到 0。恢复点之后签发、随后又吊销的平台证书在库中已没有记录，新 CRL 不含其序列号，connector 会一直停留在编号倒退状态；步骤 4 核对通过后，逐节点滚动重启 connector 即可。平台证书没有绑定记录时不会被放行，因此不需要为它们补写。租户 CA 签发的证书不同，见下文。
6. **善后**：恢复点之后签发的平台证书已失效，按审计中的 `issued`、`generated` 记录通知租户重新签发。直接写库不产生审计，在变更工单中记录执行人、审批人、行数与时间。

**租户 CA 证书（P4）**。启用 JITP 后，租户 CA 签发的证书没有绑定记录时会被当作新证书自动绑定。恢复点之后绑定、随后已吊销的证书，它的证书行与吊销记录一起丢失，不处理就会重新获得接入能力。因此上述步骤增加以下内容。除需要等租户重新登记 CA 或导入吊销列表的部分外，全部完成之前不放开设备流量：

- **第 2 步**的查询另取 `new_value ->> 'issuer_id'`、`new_value ->> 'serial_number'` 与 `new_value ->> 'revoke_reason'`。再从 `audit.pki.certificate.bound` 取恢复点之后绑定、而设备在恢复点之后已被删除的证书，加入同一份结果，吊销时间取设备删除时间，原因记 `device_deleted`。协议规定设备删除后它用过的证书不能再次自动注册。
- **第 3 步**的第一条语句同时写入 `revoke_reason = r.revoke_reason`，并在同一事务中执行：

  ```sql
  INSERT INTO tenant_ca_revoked_serial
         (id, tenant_id, tenant_ca_id, serial_number, revoke_time, created_at, updated_at, created_by, updated_by)
  SELECT r.certificate_id, r.tenant_id, a.id, r.serial_number, r.revoked_at, now(), now(), 'system:pki', 'system:pki'
  FROM revoked r
  JOIN tenant_ca a ON a.tenant_id = r.tenant_id AND a.id = r.issuer_id
  WHERE NOT EXISTS (
      SELECT 1 FROM device_certificate c WHERE c.tenant_id = r.tenant_id AND c.id = r.certificate_id)
  ON CONFLICT DO NOTHING;

  UPDATE tenant_ca a
  SET crl_applied = false, updated_at = now(), updated_by = 'system:pki'
  WHERE EXISTS (SELECT 1 FROM revoked r WHERE r.tenant_id = a.tenant_id AND r.issuer_id = a.id);
  ```

  第一条使这些序列号不能再绑定。第二条让清扫任务重新比对，pki 已在回退后的数据上运行过、证书已被重新绑定时，1 分钟内吊销并断开会话。两条语句重复执行结果不变。
- **CA 也在恢复点之后登记时**，库中没有该 CA，第一条语句不会写入它的序列号。租户重新登记得到新的 CA ID 后，按审计中的 CA 指纹找到对应关系，把结果中的 `issuer_id` 换成新 ID，再执行这两条语句。执行前已经绑定的同样由清扫任务吊销。
- **iam 的审计同时回退时**，领域事件只有签发者与指纹，没有序列号。启动 pki 之前把事件涉及的租户 CA 置为 `DISABLED`、`revision` 加 1，阻止新的绑定，仍有绑定记录的证书不受影响。租户导入包含这些证书的吊销列表后再启用，恢复点之后才绑定的设备在此之前不能连接。
- **第 4 步**另抽取写入 `tenant_ca_revoked_serial` 的证书，以 connector 的身份调用 `AuthorizeCertificateProvisioning`，应返回 `PKI_CERTIFICATE_REVOKED`。CRL 的条目数只与未过期的人工吊销比较。

表结构与清扫任务见[设备凭据](p4-credentials.md)第 8.2、11.3 节，CA 状态与吊销列表的恢复见该文第 15 节。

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
| 业务与运行 | 签发结果、吊销数、指纹核验、内部调用拒绝、到期量、CRL 生成与容量、签发材料是否可用、CA 剩余寿命、outbox 延迟与隔离 |
| 告警与手册 | `iot-pki` 看板，Sloth 规格及多窗口燃烧率、私钥签发异常、CA 到期、吊销和依赖处置。部署任务交付 promtool 测试与逐条手册 |

到期巡检只在 `expiry.pki` 当选副本上执行，每轮上任立即刷新，默认每 15 分钟一次。巡检成功后一起更新 `iot_pki_expiring_certificates`、`iot_pki_issuer_expiration_timestamp_seconds`、`iot_pki_root_expiration_timestamp_seconds`、`iot_pki_crl_max_entries`、`iot_pki_expiry_check_timestamp_seconds`。根 CA 到期时间由当前签发链的公开证书提供，只供运维告警，不纳入租户安全样本。监控按当选副本和时间戳识别旧样本。`iot_pki_operations_total` 按 RPC 与 `ok/rejected/error` 统计请求（含重复），精确吊销次数以事务审计为准。`iot_pki_internal_calls_total` 记录内部授权判定。

`/readyz` 不反映 KMS 状态，签发能力由每个副本的组件 `signer-check` 观测：启动后立即执行一次 `SignerReady`（第 11.1 节），之后每 30 秒一次，单次超时 5 秒。不选主，因为每个副本到 KMS 的网络与凭据都可能不同。

- 指标 `iot_pki_signer_ready`（gauge，无标签）：最近一次检查成功为 1，否则为 0，启动时预置 0。状态变化时记一条日志，失败为 ERROR，原因不含密钥材料；状态不变时不重复记录。
- 告警 `IotPkiSignerUnavailable`：`iot_pki_signer_ready == 0` 持续 2 分钟，按副本触发，级别 warning，`team: security`。已有会话与新连接在绑定核验可用时不受影响，因此不是 critical；CRL 出具已经失败时由 critical 的 `IotPkiCrlSigningFailures` 通知。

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
| P2 配套任务 | 第 10.2、11.1、11.2 节与第 13 节的 `signer-check` 由附录 A 的任务实施，在 connector 接入前完成 |
| ADR-0039 | 已接受（[0109](../0109-p2-dependent-adr-acceptance.md)）。未替代现有 ADR。P4 的 [ADR-0059](../adr/0059-certificate-renewal-and-crl-scope.md)（提议）接受后部分取代它的会话复核方式与 CRL 范围 |
| P2 接入 | D-N-23，实际连接与失效时限、分布式会话复核、CRL 拉取和缓存，规则按 ADR-0039，数值见 [connector 设计](connector.md) 第 6.5 节（0101）。connector 接入前把签发材料从就绪检查中分离，使 KMS 故障期间仍能核验绑定（ADR-0039 约定 4 的前提） |
| P4 | 租户 CA、JITP、在线轮换见[设备凭据](p4-credentials.md)，租户 CA 数限额见[配额与计量](p4-quota.md) |
| P5 | 生产 Chart、压测及灾备演练 |

## 16. 评审记录

| 日期 | 范围 | 结论 |
|---|---|---|
| 2026-12-16 | 实现前自查，审阅数据归属、签发者范围、CA 密文、同名重建及重试 | 将代生成与 CSR 权限分离。吊销通知只负责失效，指纹核验读主库。证书历史保留原 ID，限制低范围用户跨设备列表 |
| 2026-12-16 | API 合约校验 | 核对七个方法的权限、主体和 HTTP 边界，确认私钥为受限响应字段。固定吊销事件样例。人工架构评审另行记录 |
| 2026-12-17 | STRIDE 与越权测试自查 | gRPC 集成与独立栈北向测试确认权限不足、对象不可见与空页的边界。拒绝后证书和设备绑定保持不变 |

## 附录 A P2 配套任务

connector 接入时 pki 需要的代码、配置与文档修改。对外接口、数据库结构与事件契约都不变。设计见第 10.1、10.2、11.1、11.2 与 13 节，本附录只列任务、修改位置与验收。

### A.1 任务清单

| 编号 | 内容 | 依赖 | 验收 | 触发方 |
|---|---|---|---|---|
| PKI-P2-1 | 就绪检查与签发材料分离（第 11.1 节） | 无 | A.2 的用例 | connector C4，在它之前完成（ADR-0039 约定 4 的前提） |
| PKI-P2-2 | 组件 `signer-check`、指标、告警与值班手册（第 13 节） | 与 PKI-P2-1 同一次提交，否则签发材料失效没有监控 | A.3 的规则测试 | 同上 |
| PKI-P2-3 | 核对调用方登记（A.4），不需要修改代码 | 无 | A.4 的核对项 | connector C4 |
| PKI-P2-4 | 数据回退后恢复吊销记录与 CRL 编号的操作手册与集成测试（第 11.2 节） | 无 | A.6 的用例；手册在隔离环境执行一次 | connector C6：它的 `IotConnectorCrlRegressed` 手册指向此处 |
| PKI-P2-5 | 核验绑定查询与 CRL 出具的容量（第 10.1、10.2 节） | PKI-P2-1、connector C4 | A.5 的判定，结果写入改动记录并回填第 10 节 | connector C11 的压测 |
| PKI-P2-6 | 端到端验收吊销生效时限 | connector C6 | A.5 的用例 | connector C10 的 e2e |

### A.2 就绪检查与启动

- **修改位置**：`services/pki/internal/data/ca.go`（`Ready` 拆为 `ChainReady` 与 `SignerReady`，存储集成测试中原来使用 `Ready` 的断言改用 `SignerReady`）、`server/wire.go`（就绪检查）、`server/server.go`（启动检查）、`server/infra.go`（平台连接池只注册指标，不注册就绪检查）。
- **发布说明**：`/readyz` 不再反映 KMS 状态，依赖它判断签发能力的外部监控改用 `iot_pki_signer_ready`。

| 用例（`server/server_integration_test.go`，以可切换失败的 KMS 替身） | 预期 |
|---|---|
| KMS 失败 | `/readyz` 为 200；绑定查询与吊销成功；签发、代生成与 CRL 返回 `UNAVAILABLE`；`iot_pki_signer_ready` 为 0 |
| KMS 失败时重启副本 | 启动成功并就绪；KMS 恢复后一个检查周期内 `iot_pki_signer_ready` 为 1，签发恢复 |
| 预发布环境中没有当前代 CA，或当前代 CA 已过期 | 启动失败，错误指明签发链；运行中过期时 `/readyz` 为 503 |
| 平台连接池的 4 条连接全部被占用 | `/readyz` 为 200，绑定查询成功 |
| 预发布环境中平台账号口令错误 | 启动失败 |
| 业务连接池不可用 | `/readyz` 为 503 |

### A.3 签发材料的检查与告警

- **修改位置**：`services/pki/server/components.go`（组件）、`internal/data/metrics.go`（指标）、`deploy/observability/prometheus/rules/pki.rules.yaml`（告警）、`iot-pki` 看板。
- **规则测试**：为 0 持续 2 分钟触发，1 分钟后恢复不触发，两个副本中一个为 0 时只对该实例触发。
- **手册**：新增 `docs/ops/runbooks/pki/iot-pki-signer-unavailable.md`，排查顺序为 KMS 状态与网络、KEK 版本是否可解封、CA 与密封材料是否匹配。`iot-pki-crl-signing-failures.md` 第 3 节关于 `/readyz` 的一段改为「KMS 故障只影响签发与 CRL 出具，`IotPkiSignerUnavailable` 同时触发」，第 5 节增加「先按 `grpc_code` 区分调用方超时与签发失败」。`docs/ops/runbooks/pki/README.md` 的告警表增加一行。
- **规范**：`docs/standards/observability.md` 第 2.3 节「业务指标」表增加 pki 一行，列出 `iot_pki_signer_ready` 与第 13 节已有的指标。

### A.4 调用方登记

| 项目 | 现状 |
|---|---|
| kid | `configs/pki.yaml` 已登记 `connectordev1`，主体类型 `service` |
| 权限 | `internal.callers` 只允许 connector 使用 `pki:certificateBinding:resolve` 与 `pki:certificateRevocationList:read`，配置校验拒绝授予其他服务 |
| 其他 P2 服务 | 都不调用 pki，不登记。processor、command、data、push 以设备 ID 工作，不接触证书 |
| 事件 | `dom.pki.certificate.revoked` 由 `connector-dom-pki` 消费，pki 不需要登记消费者 |

核对项：compose 与 Helm 中 pki 的公钥配置包含 connector；connector 用自己的令牌调用两个方法成功；以其他服务的令牌调用得到 `PERMISSION_DENIED`，`iot_pki_internal_calls_total` 计数增加。

### A.5 容量与吊销生效时限的验收

**压测**以 2 个 pki 副本运行，期间 `/readyz` 不失败：

| 场景 | 判定 | 不满足时 |
|---|---|---|
| 1 万条吊销记录、4 个 connector 节点；绑定查询 3700 次/秒，持续 5 分钟 | P99 ≤ 50 毫秒，没有 `UNAVAILABLE` | 增加 pki 副本，仍不满足再调整业务连接池 |
| 同上，同时按 connector 的周期拉取 CRL | CRL 的 P99 ≤ 1 秒 | 检查 PostgreSQL 与 KMS 的耗时 |
| 5 万条吊销记录、15 个并发调用方，各自串行、每秒最多一次，时限 10 秒，持续 5 分钟 | 没有超时，P99 ≤ 5 秒 | 把 connector 由事件触发的拉取的合并间隔由 1 秒延长到 10 秒。拉取周期已是上限 5 分钟，再延长会突破吊销生效时限；增加 pki 副本无效，因为出具由 CA 行锁串行 |

结果更新第 10 节。

**吊销生效时限**，由 connector 执行，pki 只提供权威状态：

| 情形 | 已有会话断开 | 用例 |
|---|---|---|
| 正常 | 秒级，验收线为 5 秒 | e2e：以已签发证书建立 MQTT 会话，吊销后 5 秒内断开，重连得到认证失败；同一设备以密钥认证的会话不受影响 |
| 吊销事件与踢线信号都丢失，pki 可用 | 5.5 分钟内 | connector 集成测试（C6），缩短周期后执行 |
| CRL 出具失败，绑定查询可用 | 5.5 分钟，另加逐个查询的时间（5 万会话约 100 秒） | 同上，以 KMS 替身失败构造 |
| pki 不可用，或 CRL 编号倒退 | 保留会话，顺延到恢复后的首次复核；新的 X.509 连接被拒绝 | 同上 |

e2e 用例扩展 `test/e2e/pki_test.go` 的 `TestPKIOverGateway`，以设备 SDK（`sdk/device-go`）的 X.509 认证建立连接。

### A.6 数据回退后的恢复

新增手册 `docs/ops/runbooks/pki/pki-data-rollback.md`，内容为第 11.2 节的步骤与语句，另写明负责人、所需账号与变更工单的记录项。

用例（`services/pki/server/storage_integration_test.go`）：签发三张证书并吊销其中一张，取得 CRL；以超级用户把该行恢复为未吊销，`crl_number` 改为 0；执行第 11.2 节的两条语句后，绑定查询拒绝该证书，新 CRL 的编号大于原编号并包含其序列号；再次执行两条语句，吊销记录不变，编号不减小。

### A.7 开放问题

| 编号 | 问题 | 当前方案 | 状态 |
|---|---|---|---|
| PKI-PQ1 | iam 与 pki 的数据库一起回退，且恢复点早于 DOMAIN 的 7 天保留期时，丢失的吊销记录没有来源 | 恢复目标要求恢复点不早于 7 天前。超过时无法确认哪些证书已吊销，按安全事件处理，不恢复 X.509 连接 | 随 P5 灾备演练确认恢复目标与备份隔离 |
| PKI-PQ2 | 每次签发与出具都访问 KMS，没有缓存解封后的私钥 | 不缓存：私钥在内存中的时间最短，CRL 的到达率很低。代价是 KMS 故障立即影响签发 | P2 压测与 P5 复核 KMS 的调用量 |
| PKI-PQ3 | CRL 的 10 秒时限只比上限规模下实测的最慢一次（8.6 秒）多 1.4 秒 | 第 10.3 节复验 15 节点并发 P99 为 2.102 秒，最慢 2.681 秒，继续使用 10 秒时限。若环境变化后不再达标，按 A.5 调整合并间隔 | [0166](../0166-p2-load.md) 已复验，关闭 |
