# iotctl 运维命令行

| 项目 | 内容 |
|---|---|
| 代码 | `apps/iotctl`（独立模块，依赖 `pkg`、`api`） |
| 镜像 | `starling/iotctl:<版本>`（`make docker SVC=iotctl`，见 [容器镜像](container-images.md)） |
| 配置 | `--config`（默认 `/etc/iot/iotctl.yaml`，可选）+ `IOT_IOTCTL_` 环境变量 + `*_FILE` secret 文件；示例 `configs/iotctl/dev.yaml` |
| 关联 | 设计文档 §2；[安全编码规范](../standards/security.md) SEC-20～SEC-24、SEC-40；[TDengine 规范](../standards/database-tdengine.md) TD-06～TD-09；[NATS 规范](../standards/messaging-nats.md) MQ-07、MQ-11、MQ-42；改动记录 [0018](../0018-docker-build-and-iotctl.md)、[0035](../0035-iam-deploy-observability-integration.md) |

iotctl 负责平台的一次性与周期性运维动作：KEK、JWT 签名密钥、平台 CA 的初始化与轮换，PostgreSQL 分库、TDengine 库与 NATS JetStream 资源的初始化，种子数据，部署后健康检查，隔离事件恢复，以及把数据库迁移透传给各服务。

## 1. 命令总览

```mermaid
flowchart LR
  CLI["iotctl"] --> V["version"]
  CLI --> KEK["kek<br/>init · rotate · retire · rewrap"]
  CLI --> JWT["jwt<br/>init · rotate · activate · retire · status · keypair"]
  CLI --> CA["ca<br/>init · rotate · retire · verify · status"]
  CLI --> PG["pg init"]
  PG --> PGS["PostgreSQL 主库<br/>分库、角色、默认权限"]
  CLI --> TD["tdengine<br/>init · status · accounts"]
  CLI --> NATS["nats<br/>init · status · telemetry"]
  CLI --> OUTBOX["outbox requeue"]
  OUTBOX --> SVCDB["服务库 mq_outbox<br/>预览或恢复隔离记录"]
  CLI --> SEED["seed<br/>list · run"]
  CLI --> HC["health"]
  CLI --> MIG["migrate &lt;svc|all&gt; …"]
  KEK --> KMS["本地 keyring 文件 / OpenBao Transit"]
  CA --> KMS
  TD --> TDE["TDengine（taosAdapter）"]
  NATS --> JS["NATS JetStream<br/>DOMAIN · AUDIT · DLQ · TASKS · EVENTS<br/>UPLINK · TRACE · TIMERS · SCRIPT_RETRY · iot_leader"]
  HC --> DEPS["服务 /readyz · PostgreSQL · Valkey · NATS · TDengine · HTTP"]
  MIG --> BIN["服务二进制 migrate 子命令"]
```

| 命令 | 作用 | 需要的配置 |
|---|---|---|
| `version [--json]` | 版本信息 | 无 |
| `kek init/rotate/retire` | KEK 初始化、轮换、移除旧版本 | `kms.provider`；Transit 时需 `kms.transit.*` |
| `kek rewrap --pki-dir` | 把平台 CA 密钥库中的 wrapped DEK 升级到当前 KEK | `kms` |
| `jwt init/rotate/activate/retire/status` | 带清单与 JWKS 的签名密钥集（Ed25519，kid 为 JWK 指纹） | 无（只操作 `--dir`） |
| `jwt keypair --kid` | 按指定的小写 kid 生成一对 Ed25519 密钥文件 | 无（只操作 `--dir`） |
| `ca …` | 平台根 CA / 中间 CA | `kms`（`status`、`retire` 不需要） |
| `pg init --service 服务名` | 准备单个服务的 PostgreSQL 库、角色与默认权限 | `pg`（直连主库） |
| `tdengine init/status` | TDengine 库的版本化初始化 | `tdengine`（root 账号） |
| `tdengine accounts` | 核对业务账号身份并补建缺失账号，保留已有口令 | `tdengine`、`td_accounts` |
| `nats init/status` | 预建与校验业务流、消费兴趣、选主租约与初始关闭边界 | `nats`、`p3`（启用时） |
| `nats telemetry status/bootstrap/register/open/close/remove-reader` | 遥测日志的进度、首次引导、登记与按分区切换，修改状态须加 `--execute`（第 7.3 节） | `nats`、`p3`、`telemetry.enabled=true` |
| `nats guard-evidence --out 文件` | 只读核实控制流并输出停机恢复证据 | `nats`、`p3` 和已核实基线 |
| `outbox requeue` | 预览或恢复一个服务和租户范围内的隔离事件 | `outbox`（对应服务的 app 账号，见第 14 节） |
| `seed list/run` | 种子数据步骤 | 视步骤而定 |
| `health` | 探测服务与依赖 | `health` |
| `migrate` | 透传服务的 `migrate` 子命令 | `migrate` |

**输出约定**：结果写 stdout，只包含版本号、kid、指纹、文件路径等非秘密信息；错误写 stderr，退出码非 0。私钥、keyring 等秘密**只写入权限 0600 的文件**（所在目录新建时为 0700），绝不打印；写文件一律原子替换（临时文件 + fsync + rename），默认拒绝覆盖已有的密钥文件（需显式 `--force`）。

## 2. 配置

加载顺序与服务一致（[配置规范](../standards/configuration.md)）：结构体默认值 → YAML → `IOT_IOTCTL_` 环境变量（`__` 表示层级）→ `*_FILE`。`--config` 显式指定或设置了 `IOT_IOTCTL_CONFIG` 时，文件必须存在。

```yaml
env: prod                 # dev | test | staging | prod；staging 和 prod 执行密钥检查，prod 禁止本地 KEK
kms:                      # 与服务的 kms 配置段相同（pkg/crypto.KMSConfig）
  provider: transit
  transit:
    address: https://openbao.iot-system.svc:8200
    key_name: iot-kek
    token_file: /var/run/secrets/openbao/token
tdengine:                 # 管理连接，root 账号（TD-52）；口令经 IOT_IOTCTL_TDENGINE__PASSWORD_FILE 注入
  endpoints: ["taosadapter-0:6041", "taosadapter-1:6041"]
  user: root
nats:                     # 管理连接（pkg/mq.Config），iotctl 账号；口令经 IOT_IOTCTL_NATS__PASSWORD_FILE 注入
  servers: ["nats://nats.iot.svc:4222"]
  user: iotctl
  partitions: 8
# 以下为本地容量示例，按单份副本计，生产按 MQ-10 另行测算。
stream_budget_bytes: 21474836480
domain_max_bytes: 2147483648
audit_max_bytes: 2684354560
dlq_max_bytes: 536870912
tasks_max_bytes: 536870912
events_max_bytes: 536870912 # EVENTS、UPLINK 和 TRACE 分别按分区计算
uplink_max_bytes: 33554432
trace_max_bytes: 16777216
timers_max_bytes: 33554432
script_retry_max_bytes: 67108864
telemetry:                # 标准部署注入来源代后启用，建流后须保持启用，见第 7.3 节
  enabled: false          # 独立示例未配置 p3，标准部署按第 7.3 节开启
  raw_max_bytes: 67108864    # 原始日志，每分区
  log_max_bytes: 134217728   # 标准化日志，每分区
  retry_max_bytes: 67108864
  state_max_bytes: 16777216
health:
  timeout: 5s
  services:
    - { name: iam, url: "http://iam.iot.svc:9090/readyz" }
    - { name: product, url: "http://product.iot.svc:9090/readyz" }
    - { name: apigw, url: "http://apigw.iot.svc:9090/readyz" }
    - { name: device, url: "http://device.iot.svc:9090/readyz" }
  postgres:
    - { name: iot_device, dsn: "postgres://device_ro@pg-rw.iot.svc:5432/iot_device?sslmode=require" }
  valkey:
    - { name: main, addrs: ["valkey.iot.svc:6379"], username: iotctl }
  nats:
    - { name: main, servers: ["nats://nats.iot.svc:4222"], user: iotctl }
  tdengine:
    - { name: reader, endpoints: ["taosadapter-0:6041"], user: iot_reader }
  http:
    - { name: s3, url: "http://seaweedfs-s3.iot.svc:8333/healthz" }
migrate:                  # 仅本地 / 裸机部署使用（见 §10）；容器与 K8s 中直接运行服务镜像的 migrate 子命令
  bin_dir: /opt/iot/bin   # 裸机部署时各服务二进制所在目录
  config_dir: /etc/iot
  services: [iam, device, product, pki]
```

列表项中的口令（`health.*[].password`）无法用环境变量单独覆盖，生产环境把整份配置放入 Secret 挂载；本地开发复制为 `configs/iotctl/dev.local.yaml`（已被 `.gitignore` 忽略）后补充。

## 3. KEK（密钥加密密钥）

KEK 只用于包裹各服务的租户数据密钥（DEK），明文永不离开 KMS（SEC-20）。提供方由 `kms.provider` 决定：

| 提供方 | 用途 | init | rotate | retire |
|---|---|---|---|---|
| `local` | 仅开发与测试，`env=prod` 时拒绝 | 生成 `kek.keys`（0600）与 `kek.primary` | 追加新版本并设为主版本 | 移除旧版本 |
| `transit` | 生产（OpenBao / Vault Transit） | 创建 derived 的 aes256-gcm96 密钥（幂等） | Transit `rotate` | 不支持（由 `min_decryption_version` 管理） |

本地 KEK 的两个文件分别经 `IOT_<SVC>_KMS__LOCAL__KEYS_FILE`、`IOT_<SVC>_KMS__LOCAL__PRIMARY_FILE` 注入服务与 iotctl 自身。注意：`kek init` 之前不要设置这两个变量（配置加载会读取它们指向的文件）。

```bash
iotctl kek init --dir ./secrets/kek
export IOT_IOTCTL_KMS__LOCAL__KEYS_FILE=$PWD/secrets/kek/kek.keys
export IOT_IOTCTL_KMS__LOCAL__PRIMARY_FILE=$PWD/secrets/kek/kek.primary
```

**轮换流程**：

```mermaid
sequenceDiagram
  autonumber
  participant Ops as 运维
  participant C as iotctl
  participant K as KMS（keyring / Transit）
  participant S as 服务
  Ops->>C: kek rotate
  C->>K: 生成新版本并设为当前版本（旧版本保留用于解密）
  Ops->>S: 滚动重启（local：加载新密钥环）
  Ops->>C: kek rewrap --pki-dir（平台 CA 密钥库）
  C->>K: Rewrap 全部旧版本的 wrapped DEK
  Note over S: 各服务 DEKStore 的 Rewrap 由服务自身的维护任务执行（Envelope.RewrapDEKs）
  Ops->>C: kek retire --version 旧版本 --pki-dir …（local）
  C->>C: 检查 dek-store.json 中没有仍由旧版本包裹的 DEK，否则拒绝
```

`kek retire` 移除的版本若仍包裹着数据密钥，这些数据（含平台 CA 私钥）将永久无法解密，因此必须二选一：
`--pki-dir <平台 CA 目录>`（可重复）自动检查 `dek-store.json`，仍有该版本包裹的 DEK 时拒绝；
或在人工确认全部数据密钥（含各服务库中的）已 Rewrap 后加 `--yes`。

## 4. JWT 签名密钥

`jwt` 子命令生成两种形式的 Ed25519 密钥，iotctl 只写文件，不保存也不使用私钥：

| 形式 | 命令 | kid | 用途 |
|---|---|---|---|
| 独立密钥对 | `jwt keypair --kid` | 显式指定，`^[a-z0-9]{1,32}$` | iam 用户令牌签名密钥；各服务的内部主体令牌密钥 |
| 密钥集 | `jwt init/rotate/activate/retire/status` | RFC 7638 JWK 指纹（大小写混合） | 需要清单与 `jwks.json` 的离线轮换流程 |

**kid 必须小写**：配置加载会把环境变量键整体转为小写，kid 作为 map 键（`jwt.keys.<kid>`、`principal_token.keys.<kid>`）经环境变量注入时只剩小写形式，而 `jwt.active` 的取值保持原样，大小写不一致会导致配置校验失败、令牌 header 中的 kid 与校验方登记的 kid 不一致。因此 iam 使用的密钥一律用 `jwt keypair` 按小写 kid 生成；`jwt init` 生成的指纹 kid 不能用于 iam 配置。

### 4.1 独立密钥对

```bash
iotctl jwt keypair --dir ./secrets/keys --kid iamdev1          # 写出 iamdev1.key（PKCS#8 PEM，0600）与 iamdev1.pub（PKIX PEM，0644）
iotctl jwt keypair --dir ./secrets/keys --kid iamdev1 --force  # 替换已有的两个文件
```

任一文件已存在且未指定 `--force` 时报错退出，不写出任何文件。`--force` 先把两个文件都写成同目录的临时文件并 fsync，全部成功后再依次替换公钥、私钥：写入失败（磁盘满、权限不足等）或公钥替换失败时，已有的密钥对保持不变；只有公钥已替换而私钥替换失败时，目录中会是新公钥与旧私钥，报错会说明这一点，排除原因后重新执行即可。生成的文件按角色注入：

| 密钥 | 持有方配置 | iam 配置 |
|---|---|---|
| iam 用户令牌签名密钥（如 `iamdev1`） | — | `jwt.active: iamdev1`；私钥经 `IOT_IAM_JWT__KEYS__IAMDEV1__PRIVATE_KEY_FILE` 注入 `jwt.keys.iamdev1.private_key`。只验签的旧密钥只配置 `public_key` |
| 内部主体令牌密钥（如 `apigwdev1`、`productdev1`） | 签发方服务持有私钥 | 只登记公钥与签发策略：`principal_token.keys.<kid>.{public_key, service, principal_types}`；apigw 为 `user/app/service`，其余服务只允许 `service`。配置中出现私钥会被拒绝 |

预发布和生产环境通过 `IOT_IOTCTL_DEV_SECRET_SHA256_FILE` 注入[开发密钥拒绝清单](development-secret-policy.md)。密钥检查不改变 NATS 或 TDengine 的副本默认值。

本地环境由 `make env` 调用 `jwt keypair` 在 `deploy/compose/data/secrets/keys/` 下按需生成（已存在则跳过）：`iamdev1`，以及 `apigwdev1`、`productdev1`、`devicedev1`、`pkidev1`、`datadev1`、`connectordev1`。

轮换独立密钥对时生成新 kid（例如 `iamdev2`），按 iam 的[密钥轮换 runbook](runbooks/iam/key-rotation.md)先发布公钥、再切换签发方、旧令牌过期后移除旧 kid；不要对使用中的 kid 执行 `--force`。

### 4.2 密钥集

目录布局：`jwt-keyset.json`（清单）、`jwt-<kid>.key`（PKCS#8 私钥，0600）、`jwt-<kid>.pub`、`jwks.json`（全部未退役公钥）。kid 为 RFC 7638 JWK 指纹，校验方使用 `jwks.json` 或远程 JWKS。

```mermaid
stateDiagram-v2
  [*] --> active: jwt init
  [*] --> pending: jwt rotate（发布到 JWKS，尚不签名）
  pending --> active: jwt activate
  active --> verify: 新密钥 activate 后降级（只验签）
  verify --> [*]: jwt retire（旧令牌全部过期后）
```

```bash
iotctl jwt init --dir ./secrets/jwt
iotctl jwt rotate --dir ./secrets/jwt      # 全部校验方刷新 JWKS 后（≥ JWKS 缓存时间）
iotctl jwt activate --dir ./secrets/jwt    # 签发方重启或热加载后生效
iotctl jwt retire --dir ./secrets/jwt --kid <旧 kid>   # 访问令牌有效期（15 分钟）之后
```

`jwt rotate --activate` 一步完成发布与切换，只用于开发环境。`jwt init --force` 作废整个旧密钥集：新清单写出后删除目录中其余的 `jwt-*.key` / `jwt-*.pub`，不留无人引用的私钥文件。

## 5. 平台 CA

根 CA（不设路径长度限制，默认 20 年）签发中间 CA（pathlen 0，默认 5 年，到期不晚于根），算法 ECDSA P-256（SEC-31），序列号为 128 位随机数，NotBefore 回拨 5 分钟以容忍时钟偏差。私钥经 `pkg/crypto` 的 Envelope 信封加密后落盘（AAD 绑定 `platform / pki_ca / private_key / CA ID`），wrapped DEK 保存在同目录的 `dek-store.json`；没有 KEK 无法解密任何私钥。

| 文件 | 权限 | 说明 |
|---|---|---|
| `pki.json` | 0644 | 清单：各代 CA 的 ID、状态、有效期、SHA-256 指纹、文件名 |
| `dek-store.json` | 0600 | 被 KEK 包裹的 DEK |
| `root-ca-g<N>.crt`、`intermediate-ca-g<N>.crt` | 0644 | 证书 |
| `*.key.sealed` | 0600 | 私钥密文（`keyVersion` 为 DEK 版本，供 pki 服务导入 `private_key_cipher` + `key_version`） |
| `cross-root-g<N>-by-g<M>.crt` | 0644 | 根轮换时旧根为新根签发的交叉证书 |
| `ca-chain.pem` | 0644 | 当前中间 CA + 其根 CA |
| `trust-bundle.pem` | 0644 | 全部未退役的根 CA（设备与客户端信任库） |

```mermaid
stateDiagram-v2
  [*] --> active: ca init / ca rotate
  active --> previous: 同类 CA 被轮换（仍在信任库，已签发证书继续有效）
  previous --> retired: ca retire --id（移出信任库）
  retired --> [*]
```

```bash
iotctl ca init --dir ./secrets/pki --org "Example Corp"
iotctl ca verify --dir ./secrets/pki            # 校验指纹、私钥与证书匹配、签发关系、链、有效期
iotctl ca rotate intermediate --dir ./secrets/pki
iotctl ca rotate root --dir ./secrets/pki       # 新根 + 旧根交叉签名 + 新中间 CA
iotctl ca status --dir ./secrets/pki
```

- **中间 CA 轮换**：由当前根签发新一代中间 CA，旧中间 CA 转为 previous，其签发的设备证书在到期前继续有效。
- **根 CA 轮换**：先下发新的 `trust-bundle.pem`（同时含新旧根）到设备与客户端；过渡期内只信任旧根的设备可以经交叉证书验证新链（服务端下发「终端证书 + 新中间 CA + 交叉证书」）；全部设备更新信任库、旧链签发的证书全部过期后退役：**先** `ca retire` 旧中间 CA，**再** `ca retire` 旧根——根 CA 仍签发着未退役的 CA 时 `ca retire` 会拒绝。
- **为什么根 CA 不设 pathlen**：只信任旧根的设备要构建「终端证书 → 中间 CA → 交叉证书（新根）→ 旧根」，旧根之下有两张非自签发的 CA 证书，每多轮换一次再多一张；根 CA 若带 `pathlen=1`，经交叉证书的终端证书会以 `too many intermediates for path length constraint` 验证失败（RFC 5280 §4.2.1.9）。签发终端证书的约束由中间 CA 的 pathlen 0 保证。已有根 CA 带 pathlen 时 `ca verify` 会给出警告，须在投产前重新 `ca init`。

```mermaid
flowchart LR
  Leaf["终端证书"] --> I["中间 CA G(n)"]
  I --> R2["新根 G2（信任新根的设备）"]
  I --> X["交叉证书：G2 由 G1 签发"]
  X --> R1["旧根 G1（只信任旧根的设备）"]
```

- `ca verify` 除逐张校验外，还检查 `ca-chain.pem`（实际交给 pki 服务与 TLS 端点的文件）恰好是「当前中间 CA + 其签发者」且指纹与清单一致，并用当前中间 CA 在内存中签发一张临时终端证书（不落盘），验证它能经 `ca-chain.pem` 验证到 `trust-bundle.pem`、也能被只信任任一未退役旧根的设备经交叉证书验证。
- `ca verify` 默认在当前 CA 180 天内到期时给出警告（`--warn-days`），可放入定时任务。
- `ca init` / `ca rotate` 中途失败时回滚本次写出的证书与 sealed 私钥，`pki.json`、`ca-chain.pem`、`trust-bundle.pem` 保持原状，排除故障后直接重试即可。
- 根 CA 私钥仅在离线环境保管。`pki import-ca --dir <目录>` 使用受限导入账号，验证清单、证书链与密封的中间 CA 私钥后写入数据库。导入包只含 `pki.json`、`dek-store.json`、公开证书和密封的中间 CA 私钥。运行服务不挂载 CA 目录，参见[本地全栈](local-environment.md#611-pki-的初始化与凭据)。

## 6. TDengine 库与业务账号初始化

`tdengine init` 按版本化计划（当前 `v1`）幂等建库，已存在的库**不修改参数**，只比对并报告差异（TD-08：建库后调整代价很高，需评审后以新版本计划与改动记录处理）。

| 库 | KEEP / DURATION | 选项 |
|---|---|---|
| `iot_d30` / `iot_d90` / `iot_d365` / `iot_d1095` | 30d/10d、90d/10d、365d/30d、1095d/60d | `CACHEMODEL 'both'`，`CACHESIZE` 可选 |
| `iot_trace` | 15d / 1d | — |
| `iot_ops` | 400d / 30d | — |
| `iot_rollup` | 3650d / 90d | — |

全部库 `PRECISION 'ms'`、`WAL_LEVEL 2`。profile：`dev` 为 `REPLICA 1`，`prod` 为 `REPLICA 3`（默认按 `env` 选择）；`--vgroups`、`--cachesize` 按压测结果设置（TD-08）。

```bash
iotctl tdengine init --dry-run --profile prod --vgroups 48   # 只输出建库语句
iotctl tdengine init --profile prod --vgroups 48
iotctl tdengine status
```

预发布和生产环境（`env=staging` 或 `prod`）检测到弱口令（如默认的 `taosdata`）时拒绝执行（TD-53）。业务账号 `iot_writer` / `iot_reader` 在本地由 compose 的 `tdengine-init` 创建。

部署 Job 使用 `iotctl tdengine accounts` 补建缺失账号，使用 `iotctl tdengine accounts --check` 只读核对两个账号的属性和登录。该命令要求独立的 root、writer 和 reader 口令文件，保留已有口令。安装步骤、预发布与生产链路要求和恢复流程见 [TDengine 业务账号初始化](tdengine-accounts.md)。

## 7. NATS JetStream 初始化

服务启动时只校验 stream（`mq.VerifyStreams`），不创建也不修改；收紧授权后服务也没有建流与建 bucket 的权限。因此下列资源由部署流程用 `iotctl nats init` 预建，再启动服务（MQ-11）：

| 资源 | 定义来源 | 关键参数 |
|---|---|---|
| stream `DOMAIN` | `pkg/mq.DomainStream` | `dom.>`，Limits，7d，满时丢弃最旧，去重窗口 10m |
| stream `AUDIT` | `pkg/mq.AuditStream` | `audit.>`，WorkQueue，7d，满时拒绝新消息，去重窗口 10m |
| stream `DLQ` | `pkg/mq.DLQStream` | `dlq.>`，Limits，14d，满时丢弃最旧，去重窗口 2m |
| stream `TASKS` | `pkg/mq.TasksStream` | `task.>`，WorkQueue，7d，满时拒绝新消息，去重窗口 10m |
| stream `EVENTS_{p}` | `pkg/mq.EventsStream` | `iot.evt.{p}.>`，Interest，24h，满时拒绝新消息，去重窗口 2m |
| stream `UPLINK_{p}` | `pkg/mq.UplinkStream` | `iot.up.{p}` 与 `iot.up.{p}.sim`，WorkQueue，24h，满时拒绝新消息，去重窗口 2m |
| stream `TRACE_{p}` | `pkg/mq.TraceStream` | `iot.trace.{p}`，WorkQueue，24h，满时丢弃最旧，去重窗口 2m |
| stream `TIMERS` | `pkg/mq.TimerStream` | `timer.>`，WorkQueue，7d，满时拒绝新消息，去重窗口 10m |
| stream `SCRIPT_RETRY` | `pkg/mq.ScriptRetryStream` | `iot.scriptretry.>`，WorkQueue，24h，满时拒绝新消息，去重窗口 2m |
| 遥测日志 `TELEMETRY_RAW_{p}`、`TELEMETRY_{p}`、`TELEMETRY_RETRY`、`KV_iot_telemetry`（可选） | `pkg/mq.TelemetryStreams` | `telemetry.enabled=true` 时创建，没有时间上限，满时拒绝新消息，见第 7.3 节 |
| KV bucket `iot_leader` | `pkg/leader` 默认配置（`leader.EnsureBucket`） | 选主租约：TTL 15s，开启 LimitMarkerTTL，History 1，文件存储 |

部署工具与服务共用 `pkg/mq`、`pkg/leader` 的定义。容量按单份副本计算，所有上限均须为正。基础流共六个单流和每分区三个流，默认八分区，合计 10,208 MiB。P3 还要计入下表列出的流，按分区数和转发组数求和，八分区和一个转发组共 15.484375 GiB。启用遥测日志时本地默认再加约 1.6 GiB。本地预算 `stream_budget_bytes` 默认为 20 GiB，选主 KV、元数据和存储开销另计。

```bash
iotctl nats init                  # 生产和 P3 预发布默认 3，其余为 1
iotctl nats init --replicas 3     # 显式指定副本数
iotctl nats status                # 只校验；不一致时逐项报告，退出码非 0
```

- **init**：先只读预检所有目标流，已有正上限大于目标、已用字节超过目标、非空流将缩短 MaxAge、保留策略或存储类型不兼容时汇总失败，不改动任何资源。预检通过后逐流复核并幂等创建或更新。预建的 durable 若带有服务端投递上限则原地取消，不改变投递位置和在途消息（MQ-50）。bucket 不存在时创建，已存在时校验副本数、TTL 与删除标记，不做修改。
- **status**：校验所有预期 stream 存在且关键参数与服务启动校验一致，逐个显示 subject、检查各流及分区的 MaxBytes。核查业务流与 KV 的副本数量及多副本选主、跟随者状态。显式指定的副本数须在 status 时用相同的 `--replicas`。同时检查预建 durable 的参数、租约 TTL 与删除标记。适合放在部署流水线或排障时使用。
- **连接**：使用配置的 `nats` 段（`pkg/mq.Config`）与 iotctl 用户；本地 `deploy/nats/nats-server.conf` 中该用户不受服务授权限制，负责 stream 与 KV bucket 的创建、更新与运维。本地由 compose 的一次性服务 `nats-init` 在服务启动前执行 `nats init`。

升级已有环境前，先运行 `iotctl nats status` 和 `nats stream report`，保存已有上限、已用量和副本配置。历史上限为 -1 的流可以迁入有限容量。迁移前暂停相关写入并确认有足够磁盘余量。复核与更新之间存在并发窗口，JetStream 不提供跨流事务。中途失败时用 `status` 复查，修复后幂等重试，不删除业务流。

例如既有 DOMAIN 上限为 3 GiB，其余沿用本地示例，须保留较大容量并把每副本预算调到至少 9 GiB。先核实节点可用空间、存储上限及选主 KV 余量，以下两项应一起写入部署配置，确保重跑时仍生效。环境变量可用于受控维护窗口。

```bash
export IOT_IOTCTL_DOMAIN_MAX_BYTES=3221225472
export IOT_IOTCTL_STREAM_BUDGET_BYTES=9663676416
iotctl nats init
iotctl nats status
```

本地 `nats-init` 挂载 `configs/iotctl/dev.yaml`，服务地址替换为 Compose 内部地址。在仓库根目录可运行下列只读校验。任何分区调整都要同步服务配置与逐分区授权。已有环境不得直接缩减分区数或下调存量流容量。

```bash
docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo run --rm --no-deps -T nats-init nats status
```

### 7.1 P3 首次启用与核对

先封上行、状态发布、脚本重试和会写这些流的后台作业。排空 P2 业务，停旧消费者，撤销旧发布身份。按[部署步骤](../design/p3-operations.md)保存每条流的生产和确认位置、旧 DLQ 例外、缺失区间与凭据版本。操作员须独立核查丢失和过期数据。初始化时观察到空流只能说明当前没有积压，无法证明过去消息都成功处理。

以下为一个开发实例。代号文件只在首次部署时按批准的 UUIDv7 生成，所有副本共用。租户清单仅列可转发的真实 UUIDv7，每组至少一项，组间互斥。没有转发目标时省略 `SINK_GROUPS`。

```bash
export IOT_IOTCTL_P3__SOURCE_EPOCH_FILE=/run/secrets/ingest_source_epoch
export IOT_IOTCTL_P3__BASELINE_PATH=/var/lib/starling/ingest/baseline.json
export IOT_IOTCTL_P3__BLOCK_SIZE=4096
export IOT_IOTCTL_P3__SINK_GROUPS="default=$tenant_one,$tenant_two;canary-1=$tenant_three"
iotctl nats init --replicas 1
iotctl nats status --replicas 1
```

P3 支持单节点或三副本。预发布和生产仅接受三副本。未配置代号时仍可仅初始化 P2 资源，此时不得传基线路径或转发清单。P3 扩容依据[容量表](../design/p3-operations.md)另行分配，以下配置键均位于 `p3` 下，按单份副本计算。

| 配置键 | 本地默认容量 | 用途 |
|---|---:|---|
| `proc_plan_max_bytes` | 每分区 256 MiB | 首次选择的不可变结果，按已关闭位置回收 |
| 自动计算 | 至少 16 MiB | PROC_GUARD 每分区保存 1 个边界和 64 个校验槽。取 16 MiB 与分区数 × 65 × 2 KiB × 2 的较大值，含文件与在途写预留 |
| `ingest_receipts_max_bytes` | 1 GiB | 上行和重试处理凭证 |
| `rule_exec_max_bytes` | 1 GiB | 执行修订独立归档队列 |
| `sub_max_bytes` | 1 GiB | 托管订阅，每 subject 最多 100 万条 |
| `notify_max_bytes` | 256 MiB | 通知接管 |
| `sink_max_bytes` | 每组 256 MiB | 只绑定白名单租户，每目标最多 2048 条 |

1. `init` 按[共享清单](../design/p3-contracts.md)预建新 durable。旧 `data-writer-tdengine` 保留名称和确认位置，原地扩大过滤。每个 EVENTS 分区预建 `rule-eval` 和两个数据写者。`data-writer-latest` 仍只接收属性，沿用原确认位置和 30 秒、8 次、2560 条未确认上限。三者在基线采集后缺失或同名重建都拒绝启用。初始化和状态检查先枚举受管流，拒绝计划外的分区和转发组。检查预建消费者的过滤、显式确认、暂停状态、拉取模式、等待和在途上限，阻止未登记订阅改变留存或抢占。
2. 初始化在基线同目录先写 `.pending` 暂存文件，然后按分区以预期零序号建立 guard。核对流身份、实测位序、初始关闭位置与当时的 UPLINK 流尾后原子写出最终清单。在激活文件可见前，将受管流及预建消费者的创建时刻写入同路径加 `.topology` 后缀的文件。持久卷须允许初始化进程写入，processor 和 writer 使用同一卷的只读挂载。备份和恢复必须包括拓扑文件。正常重跑保留原点。
3. 中途失败时保持停流，检查暂存清单和真实流状态。在来源未变化的前提下重跑原命令。若基线丢失、同名物理流被替换、拓扑变化或旧边界回退，停止激活，保全证据并按[换代流程](../design/p3-ingest.md)处理。禁止删除基线、人工改零、删除旧消费者或直接写 PG 进度。
4. 只有在运行账号、权限、writer 检查点与消费兴趣都核实后才能放流。单独增加转发组时，先停止该组写入，核对清单与角色。首次加入且未写入的新流才可预建消费位置，核实后原子更新拓扑。同名流或订阅丢失不能通过自动重建恢复。原组移除租户需要先完成积压与权限交接。退役流保留原创建时刻，后续新组使用独立名称。

### 7.2 关闭确认不明时恢复

先停止 writer 和相关校验写入，在受审计的管理会话中记录操作者、工单、代号和待提交的原始意图。保存每次执行的输出与证据文件摘要。

```bash
iotctl nats status
iotctl nats guard-evidence --out "$protected_dir/guards.json"
```

命令按正式基线从控制流读回各分区的最后一条边界，检查物理身份和读前读后总位序。末条也可能是比较写校验槽。不得把流尾当作某一分区的关闭依据。命令只写新的 0600 文件，不写 NATS 或 PG。通过 writer 的 `writer.ingest.guard_recovery_path` 在受控恢复窗口挂载证据。由 writer 在原租约和持久化意图约束下核对。仍为原值时只允许按原条件重试，已为目标值时补记，其他情形隔离。恢复后移除临时挂载并复查检查点和清理游标。

### 7.3 遥测日志

标准部署默认启用[遥测日志](telemetry-log.md)。独立执行 iotctl 时，在同一来源代配置 `telemetry.enabled=true`（`IOT_IOTCTL_TELEMETRY__ENABLED`），`nats init` 增加两级日志、重试流、内部 KV 流和三个重试消费者。它们可以在 P3 激活之后加入，但必须是从未写入过的新流。之后把配置改回 `false`，`init` 与 `status` 会报告计划外的流。

| 命令 | 作用 | 拒绝执行的情况 |
|---|---|---|
| `nats telemetry status` | 输出读者、已打开的分区、各分区的来源位置与读者位置，以及能否打开开关 | 来源代不符 |
| `nats telemetry status --require-drained` | 全部关闭且两级日志、重试流都处理完时退出码为 0，否则列出原因 | 同上 |
| `nats telemetry bootstrap --execute` | 部署启用且开关从未写入时，登记读者并等待就绪后首次打开全部分区。保留已有开关，包含关闭和部分开启 | 缺少确认参数、来源代或身份不符、首次登记时日志已有写入、等待就绪超时或并发写入冲突 |
| `nats telemetry register [--execute]` | 核对激活清单与拓扑后，把三个读者加入名单。重复执行安全，会补上缺少的初始位置 | 清单或拓扑不一致，或首次登记时日志已有写入 |
| `nats telemetry open (--partitions 0,3 \| --all) [--execute]` | 打开指定分区，保留已打开的分区 | 任一读者尚未处理全部分区、任一分区没有 processor，或部署身份不一致 |
| `nats telemetry close (--partitions 0,3 \| --all) [--execute]` | 关闭指定分区 | 无条件执行，用于故障止损 |
| `nats telemetry remove-reader --reader <读者> [--execute]` | 把停用的读者移出名单 | 开关仍打开时移除三个必需读者，或移除最后一个读者 |

- `bootstrap` 是一次性部署作业，必须带 `--execute`。其他写命令不带 `--execute` 时只核对条件并输出将要发生的变化。
- 开关以版本条件写入，两人同时修改时后提交的一方会失败，重新执行即可。
- iotctl 看不到各服务的版本。登记前由操作者确认没有旧版副本，步骤见[启用手册](telemetry-log.md#2-打开)。

容量按每条 500 字节估算，取值依据见 [JetStream 容量设计](../design/jetstream.md#7-遥测日志)。扩容只能增大，扩容后重新执行 `nats init`。

### 7.4 取消服务端投递上限

旧版把处理次数上限写在 durable 的服务端配置中，新版改由客户端判断（[ADR-0084](../adr/0084-client-side-delivery-limit.md)）。从旧版升级时按以下顺序执行：

1. 确认 DLQ 可写、`iot_mq_dlq_unconfirmed_total` 近期没有增长，处理完 `data-writer-cmdlog` 的死信，并按[缓冲不足手册](runbooks/data/iot-data-events-buffer-low.md)确认 EVENTS 的可用时间足够完成第 2～4 步。升级后不再重放升级前指令的死信，否则追踪会显示过时的修订。
2. 停止全部旧版 data-writer，确认 Pod 都已退出，消息留在 EVENTS 中。Helm 部署由 KEDA 维持最小副本，只把 Deployment 缩到 0 会被拉回，须改为给 `ScaledObject` 加注解：

   ```bash
   kubectl -n "$namespace" annotate scaledobject "$release-data-writer" autoscaling.keda.sh/paused-replicas="0" --overwrite
   kubectl -n "$namespace" wait --for=delete pod -l "app.kubernetes.io/name=data-writer,app.kubernetes.io/instance=$release,app.kubernetes.io/component=serve" --timeout=120s
   ```

   停顿超过 15 秒会登记接入中断，窗口规则把这段时间记为缺口，期间出现积压和检查点停滞告警属于预期。
3. 用新版 `iotctl nats init` 取消预建 durable 的上限。
4. 启动新版 data-writer，自动补齐积压，再依次升级 processor 和 data-api。Helm 部署先用 `image.canary.data-writer` 只替换它的镜像摘要，再移除第 2 步的注解。data-writer 的检查点还要核对 processor 的 durable，要等新版 processor 启动后才能前进。
5. 滚动升级其余服务。它们在启动时取消自己 durable 的上限，之后每 15 秒核对一次。旧版副本重启写回上限时，新版副本会重新取消并记录 WARN 日志。
6. 最后收紧 NATS 授权，去掉 `MAX_DELIVERIES` 通告订阅、只为补转授予的 `STREAM.MSG.GET` 和租约键 `cmdlog.data`。提前收紧会使旧版副本无法启动。

新旧 data-writer 不能同时运行。旧版发现上限变化会停写，而且两者写入 `cmd_log` 的行标识不同，混写的指令在归档中会停在较早的修订。其余服务也不要长期混跑：上限取消后，旧版副本对使进程退出的消息没有次数限制。上限被写回到重新取消之间，用完次数的消息仍可能被服务端放弃。

回退时按以下顺序执行，写入同样会停顿：

1. 确认 DLQ 可写，且 `iot_mq_dlq_unconfirmed_total` 不再增长。恢复上限后，仍在等待写入死信的消息会被服务端放弃。
2. 恢复旧版的 NATS 授权，包括租约键 `cmdlog.data`。缺少它时旧版 data-writer 无法启动。
3. 按升级第 2 步的做法停止全部新版 data-writer，用 `nats consumer edit` 把它绑定的 `data-writer-tdengine`、`data-writer-latest`、`data-ingest-receipt` 和 `data-rule-exec` 的投递上限改回旧版的值，再启动旧版 data-writer。随后回退 processor 和 data-api，最后回退其余服务。旧版服务启动时写回自己的上限。回退后，旧版的消息追踪中指令流水不可靠，指令查询接口不受影响。
4. 全部副本回退后，用 `nats consumer info` 核对服务自建的 durable。iam、apigw 和 device 滚动时先起新副本再停旧副本，仍在运行的新版副本可能在旧版写回之后又取消上限。上限仍为 -1 时，重启该服务的一个旧版副本。

## 8. 种子数据

种子步骤实现 `seed.Step` 接口，注册后由 `seed run` 按依赖拓扑排序执行：

```go
type Step interface {
    Name() string        // kebab-case，全局唯一
    Description() string
    DependsOn() []string // 先执行的步骤
    Run(ctx context.Context, env *seed.Env) error // 必须幂等；env.DryRun 为 true 时不得产生副作用
}
```

```mermaid
flowchart LR
  REG["注册表<br/>（cli.defaultSeedSteps）"] --> PLAN["Plan：--only 带上依赖<br/>--skip 不能跳过依赖<br/>检测环与未知依赖"]
  PLAN --> RUN["Run：按序执行<br/>失败即停止"]
  RUN --> OUT["输出每步结果与耗时"]
```

约定：步骤从 `env.Config` 取服务地址等连接参数，只通过服务的 gRPC 生成客户端写入数据，不直接写其他服务的数据库；每次执行结果相同（先查后建或使用幂等键）。步骤在 `apps/iotctl/internal/cli` 的 `defaultSeedSteps` 中注册，当前注册表为空。

iam 的数据不经 iotctl 写入：平台租户与超级管理员由 `iam bootstrap` 创建，演示租户与用户由 `iam seed demo --password-file` 写入（`env=prod` 时拒绝执行）。调用 iam 内部接口需要内部主体令牌，iotctl 不持有任何内部令牌私钥，因此不提供 iam 的种子步骤。产品与设备种子由 `make seed` 调用独立脚本，经 apigw 以演示用户执行，详见[本地环境](local-environment.md)。

下面两条命令只核对注册表和执行计划。当前版本预期返回空清单。要在本地全栈创建演示用户、产品与设备，执行 `make up` 后再运行 `make seed`。

```bash
iotctl seed list
iotctl seed run --dry-run
```

## 9. 健康检查

并行探测配置中的全部目标，单项超时 `health.timeout`；任一失败时退出码为 1，适合部署后验收或 Helm hook。依赖探测复用 `pkg/db`、`pkg/cache`、`pkg/mq`、`pkg/tdx` 的就绪检查，与服务自身 `/readyz` 的判定一致。

```bash
iotctl -c /etc/iot/iotctl.yaml health --wait 5m --interval 5s   # 等待全部健康
iotctl health --json
```

## 10. 迁移透传

服务模块不能被 iotctl 引用（AGENTS.md §3.1），因此迁移通过执行服务二进制的 `migrate` 子命令完成，生产保护（禁止 down / reset）与日志都在服务内部：

```bash
iotctl migrate --bin-dir bin --config-dir /etc/iot device up     # 执行 bin/device migrate up -c /etc/iot/device.yaml
iotctl migrate all status                                       # 按 migrate.services 顺序执行
iotctl migrate --dry-run all up
```

服务名只允许小写字母、数字与 `-`；服务名之后的参数原样透传（含 `--to` 等标志），iotctl 自身的标志须写在服务名之前。

**适用范围**：迁移透传只用于本地开发（`make build` 产出的 `bin/`）与裸机部署（各服务二进制安装在同一目录）。容器镜像中每个服务镜像只有自己的 `/usr/local/bin/app`，iotctl 镜像也不含任何服务二进制，因此在容器与 K8s 中**不要**使用 `iotctl migrate`，而是直接运行对应服务镜像的 `migrate` 子命令（Helm 中作为 pre-upgrade Job 或 initContainer）：

```bash
docker run --rm -v /etc/iot:/etc/iot:ro starling/device:<tag> migrate up -c /etc/iot/device.yaml
```

## 11. 本地开发

需要全量 `make e2e` 时，在首次运行 `make env` 前按[全栈验收手册](p1-e2e.md#本地复现)准备隔离项目。日常环境省略 `make e2e`，避免注入截断事件。

```bash
make env         # 生成 deploy/compose/.env 与 secret 文件；调用 bin/iotctl jwt keypair 按需生成本地密钥对
make up          # 启动 compose 全栈：nats-init（iotctl nats init）→ iam 迁移与引导 → iam → device → product → apigw（各自先迁移）
make seed        # 构建 bin/iotctl，读取 deploy/compose/.env，执行 tdengine init、seed run、iam seed demo 与演示产品、设备种子
make e2e         # e2e：依赖健康冒烟、obsdemo REST，经 apigw 的 iam、product、device REST 与安全用例，以及 product 和 device 内部接口
bin/iotctl -c configs/iotctl/dev.yaml health   # 含 iam、device、product、apigw 的 /readyz（宿主管理端口 19091、19094、19093、19092）
```

## 12. 故障排查

| 现象 | 处理 |
|---|---|
| `kek init` / `jwt init` / `jwt keypair` 报「文件已存在 …（确认需要覆盖时使用 --force）」 | 默认不覆盖密钥文件；确认旧密钥不再使用后才加 `--force` |
| `jwt keypair` 报「kid … 非法」 | kid 只允许 1～32 位小写字母与数字（不含 `-`、`_` 与大写字母） |
| `nats status` 报 `mq: stream 与期望配置不一致` | 先按第 7 节确认上限与用量，保留较大的现有容量。缺失的流由 `nats init` 创建。保留策略或存储类型不一致时先评审迁移方案，在维护窗口保留存量消息和消费进度 |
| `nats init` / `nats status` 报告计划外的 `TELEMETRY_*` 流 | 遥测日志已建流，而配置改回了关闭。恢复 `telemetry.enabled=true`，暂停使用时执行 `nats telemetry close --all --execute` |
| `nats telemetry open` 列出「读者 … 尚未处理分区」或「分区 … 没有处理器」 | 对应服务没有启用遥测日志、没有就绪或副本不足。恢复后用 `nats telemetry status` 复查 |
| `nats init` / `nats status` 报 bucket `iot_leader` 的 TTL「不一致」或缺少 LimitMarkerTTL | bucket 由旧版本服务或手工创建、参数不同：停止全部使用选主的服务，删除该 bucket（`nats kv del iot_leader`，只含租约，可安全重建）后重新执行 `nats init`，再启动服务 |
| `nats init` 报 `replicas > 1 not supported in non-clustered mode` 或资源不足 | 副本数超过 NATS 集群节点数：单节点（本地开发）使用 `--replicas 1` 或 `env` 非 prod 的默认值 |
| `读取 secret 文件 …kek.keys` | `IOT_IOTCTL_KMS__LOCAL__KEYS_FILE` 指向的文件不存在：先 `kek init`，再设置变量 |
| `生产环境禁止使用本地 KEK` | `env=prod` 时必须使用 Transit |
| `解密 CA … 的私钥失败（KEK 不匹配或文件被篡改）` | 检查 KMS 配置是否为初始化时的 KEK；KEK 轮换后是否保留了旧版本并执行了 `kek rewrap` |
| `证书指纹与清单不一致` | 证书文件被替换：从备份恢复，不要手工修改 `pki.json` |
| `ca init` / `ca rotate` 报「文件已存在 …（该文件未被 pki.json 引用…）」 | 失败的操作会自动回滚；只有进程被强行中断（如 kill -9、断电）时才会留下残留。确认报出的文件未被 `pki.json` 引用后手动删除再重试（ca 子命令没有 `--force`） |
| `ca retire` 报「仍签发着未退役的 CA」 | 先退役由该根签发的旧中间 CA，再退役旧根 |
| `kek retire` 报「仍有 N 个数据密钥由 KEK vX 包裹」 | 先 `kek rewrap --pki-dir …`，各服务完成自身 DEK 的 Rewrap 后再移除 |
| `tdengine init` 报告差异 | 现有库参数与计划不同；评估后新增计划版本，不要直接 `ALTER DATABASE` |

## 13. PostgreSQL 分库初始化

[PG-04](../standards/database-postgresql.md) 在业务迁移前执行。每次明确选择一个服务，在受控的一次性作业中使用专用管理凭据直连主库的 `postgres` 库。管理角色需要创建角色与数据库、设置 `BYPASSRLS`、在连接数限制为零时授权及安装 `pg_stat_statements` 的权限。本地使用 `postgres` 超级用户。会话锁跨事务，禁止经过事务池。不要将管理口令挂载给应用或迁移作业。

```bash
export IOT_IOTCTL_ENV=staging
export IOT_IOTCTL_PG__DSN='postgres://postgres@pg-primary:5432/postgres?sslmode=verify-full&sslrootcert=/run/secrets/pg_ca.crt'
export IOT_IOTCTL_PG__PASSWORD_FILE=/run/secrets/pg_admin
export IOT_IOTCTL_PG__MIGRATOR_PASSWORD_FILE=/run/secrets/pki_migrator
export IOT_IOTCTL_PG__APP_PASSWORD_FILE=/run/secrets/pki_app
export IOT_IOTCTL_PG__PLATFORM_PASSWORD_FILE=/run/secrets/pki_platform
export IOT_IOTCTL_PG__RO_PASSWORD_FILE=/run/secrets/pki_ro
export IOT_IOTCTL_PG__PURGE_PASSWORD_FILE=/run/secrets/pki_purge
export IOT_IOTCTL_PG__IMPORTER_PASSWORD_FILE=/run/secrets/pki_importer
iotctl pg init --service pki
```

- 服务名限 `iam product device pki command scheduler rule alarm notify ota data asset edge video`。命令只接受 PostgreSQL URL，必须显式设置 `sslmode`，仅允许 TLS 参数。预发布和生产使用 `verify-full`、独立口令和 Secret 文件。
- 管理口令必须提供。只在新建角色时要求对应口令，存量角色保留口令。仅 `pki` 使用 `IMPORTER_PASSWORD_FILE`。该角色只能连接并使用 schema，导入所需的列权限由 PKI 迁移显式授予。若集群已有 `iot_monitor`，同时授予目标库连接权。
- 核对已有角色属性、库与 `public` 的所有者后执行授权，按 PG-42 设置超时。新对象的默认权限按迁移角色生效，已有对象的权限由迁移单独审查。完成后使用服务自身的 `migrate up`，业务连接按 PG-05 走 PgBouncer。
- 角色准备、建库与授权分步完成。失败时保留既有对象，缺失口令先补文件再重跑。所有权、角色属性或角色成员关系冲突先核实归属，命令拒绝接管。新库在撤销 PUBLIC 权限前将连接数限制为零。若进程此时中断，先由 DBA 核实建库记录和原有维护状态，收回 PUBLIC 的全部数据库权限，确认可以开放后再恢复连接限制并重跑。已暂停连接的库不会自动开放。

### 13.1 独立写入和转发账号

- `pg init --service data` 除通用账号外创建 `data_writer_app`。首次增加该角色时以 `IOT_IOTCTL_PG__WRITER_PASSWORD_FILE` 指定独立口令文件。它不能继承或切换至 `data_app` 或 `data_platform`。原账号已存在时可以只提供管理和新增角色所需的文件。
- `pg init --service rule` 创建无登录权限的 `rule_sink_app`。每个转发组分别执行一次，设 `IOT_IOTCTL_PG__SINK_GROUP`，首次创建时另设 `IOT_IOTCTL_PG__SINK_PASSWORD_FILE`。组名以小写字母开始，由小写字母、数字和连字符组成，最长 31 个字符，不能以连字符结尾，禁用 `app` 和 `confirmed`。登录名由 `rule_sink_` 加上组名组成，连字符替换为下划线。成员可以继承列权限，禁止角色切换和转授。
- 两类新增身份只预授 CONNECT 和 public schema USAGE。具体列授权与强制 RLS 由业务迁移完成。使用 PgBouncer 后复查 `session_user` 与组登录名一致。验证本组可用，跨组、跨租户、读取受限列及切换角色均被拒绝。

### 13.2 清理账号与 PgBouncer

按[部署顺序](../design/p4-operations.md#53-升级步骤)逐库初始化。预发布和生产为 11 个账号分别生成独立口令，创建前核对各文件内容互异。单次命令检查同一服务传入的口令没有复用。清理角色已有时可以省略 `IOT_IOTCTL_PG__PURGE_PASSWORD_FILE`。已有角色的属性或成员关系不符时须先核实来源。

在数据库命名空间的 PgBouncer 用户列表加入以下身份。使用事务池，保留客户端登录名，每个池限制两个后端连接。由数据库运维同步认证材料，应用 Chart 不管理连接池。

| 运行单元 | PgBouncer 登录名 |
|---|---|
| iam、product、device、pki | `iam_purge`、`product_purge`、`device_purge`、`pki_purge` |
| command、scheduler、ota | `command_purge`、`scheduler_purge`、`ota_purge` |
| data-writer、rule-eval、alarm、notify-api | `data_purge`、`rule_purge`、`alarm_purge`、`notify_purge` |

逐个登录 `iot_<服务>`，用 `SELECT session_user, current_user, current_setting('statement_timeout')` 核对两个身份均为预期账号且语句超时为 10 分钟。不能连接其他服务库，不能切换为平台角色。清理账号只有 CONNECT 与 public USAGE，表与列由各服务迁移按清单授权。

## 14. 恢复已隔离的 outbox 事件

P3 只允许修复隔离原因后恢复原始未发布记录，保留原始 mid，不能用于补发已确认过的消息。规则执行已获 PubAck 后发现归档缺口，走[受审的独立补偿流程](../design/rule.md)。

当 `iot_mq_outbox_dead_records` 大于零时，先按服务手册确定受影响租户和事件 ID（mid），修复 stream、权限、大小限制或发布代码等根因。仅授权值班人员可在受控作业中操作。命令只处理 `dead_at IS NOT NULL AND published_at IS NULL` 的记录。消费失败进入 DLQ 的消息按 [MQ-60](../standards/messaging-nats.md) 另行处置。

### 14.1 连接与选取范围

- 每次只选 `iam`、`product`、`device`、`pki`、`command`、`scheduler`、`data`、`rule`、`alarm` 或 `notify` 中的一个服务。用独立配置 `outbox.dsn` 或 `IOT_IOTCTL_OUTBOX__DSN`，连接该服务可写主库 `iot_<服务>`，账号限定为 `<服务>_app`。运行环境按 [PG-03、PG-05](../standards/database-postgresql.md) 使用 PgBouncer 事务池。命令在同一事务中复核数据库、实际登录身份和权限，拒绝超级用户、`BYPASSRLS`、建库、建角色、复制、建 schema 或公共 schema 内建对象权限、其他角色成员及 outbox 表所有者。
- 单独挂载 app 口令文件，只允许 `IOT_IOTCTL_OUTBOX__PASSWORD_FILE`。不要传明文口令、`pg init` 的管理凭据或 NATS 凭据。PostgreSQL URL 的查询参数仅允许 `sslmode`、`sslrootcert`、`sslcert` 和 `sslkey`。必须显式提供 `sslmode`，预发布和生产要求 [verify-full](https://www.postgresql.org/docs/17/libpq-ssl.html) 校验服务端证书链与主机名。
- `mq_outbox` 是 PG-21 基础设施表，不启用 RLS。`--tenant-id` 只选择指定 UUIDv7 租户。平台租户的审计记录用 `--tenant-id 00000000-0000-7000-8000-000000000001`。仅当记录的 `tenant_id IS NULL` 时用 `--platform`。两者互斥且必须选一个。
- 重复 `--id` 选取多个不同的标准 UUIDv7。漏填、空值、重复 ID 和逗号拼接均拒绝。显式 `--all` 仅覆盖本次选择的租户或空租户范围，不与 `--id` 组合。一次最多 1000 条，超限整批拒绝，用只读查询按 ID 分批核对。

### 14.2 预览、执行与验收

以下为预发布示例。作业系统提供已审批的 `tenant_id`、`mid` 和操作人标识 `operator`。先运行只读预览，确认输出的服务、租户、ID、次数和隔离时间。

```bash
export IOT_IOTCTL_ENV=staging
export IOT_IOTCTL_OUTBOX__DSN='postgres://device_app@pgbouncer:6432/iot_device?sslmode=verify-full&sslrootcert=/run/secrets/pg_ca.crt'
export IOT_IOTCTL_OUTBOX__PASSWORD_FILE=/run/secrets/device_app
iotctl outbox requeue --service device --tenant-id "$tenant_id" --id "$mid"
```

确认范围和根因修复后再执行。`--operator` 为 1 至 64 位英文字母、数字、点、下划线或短横线，以字母或数字开头。它是操作者声明，认证、授权和留档由受控作业系统负责。

```bash
iotctl outbox requeue --service device --tenant-id "$tenant_id" --id "$mid" \
  --execute --operator "$operator"
```

- 预览与执行是独立事务。执行时重新匹配当前隔离记录，按 ID 顺序[锁定候选行](https://www.postgresql.org/docs/17/explicit-locking.html#LOCKING-ROWS)。`--all` 可能包含预览后新隔离的事件，需固定清单时逐个列出 `--id`。不匹配、已恢复或已发布的 ID 会跳过，零匹配返回成功且写入数为零。
- 仅向 `pkg/mq/outbox.Requeue` 传入本事务锁定的非空 ID 集合。清除 `dead_at` 和 `next_attempt_at`，归零 `attempts`，保留原事件、ID 与失败摘要。更新数与锁定数不一致则回滚。数据库操作限时 30 秒，服务端超时也适用。
- 将作业身份、审批单、预览与执行 JSON 留在受限的变更记录中。`time` 为 UTC，`matched` 为命中数，`requeued` 为放回数，`records` 为放回前元数据。核对实际 ID 集合，不导出载荷、消息头、失败原文或凭据。命令失败先核对授权与库中状态，特别是提交断连或结果输出失败时，不盲目重试。
- 放回后由服务 relay 发布。核对 `published_at`、隔离数、发布指标和下游处理结果。`ce-id` 与 `Nats-Msg-Id` 保持原 mid。[JetStream 去重](https://docs.nats.io/learn/jetstream/publishing) 有时间窗口，消费端仍按 [MQ-33](../standards/messaging-nats.md) 幂等。已发布的事件不能撤回。再次隔离时停止重投并升级给服务负责人，保留原行，评估补偿。
