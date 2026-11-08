# iotctl 运维命令行

| 项目 | 内容 |
|---|---|
| 代码 | `apps/iotctl`（独立模块，依赖 `pkg`、`api`） |
| 镜像 | `iot-platform/iotctl:<版本>`（`make docker SVC=iotctl`，见 [容器镜像](container-images.md)） |
| 配置 | `--config`（默认 `/etc/iot/iotctl.yaml`，可选）+ `IOT_IOTCTL_` 环境变量 + `*_FILE` secret 文件；示例 `configs/iotctl/dev.yaml` |
| 关联 | 设计文档 §2；[安全编码规范](../standards/security.md) SEC-20～SEC-24、SEC-40；[TDengine 规范](../standards/database-tdengine.md) TD-06～TD-09；改动记录 [0018](../0018-docker-build-and-iotctl.md) |

iotctl 负责平台的一次性与周期性运维动作：KEK、JWT 签名密钥、平台 CA 的初始化与轮换，TDengine 库初始化，种子数据，部署后健康检查，以及把数据库迁移透传给各服务。

## 1. 命令总览

```mermaid
flowchart LR
  CLI["iotctl"] --> V["version"]
  CLI --> KEK["kek<br/>init · rotate · retire · rewrap"]
  CLI --> JWT["jwt<br/>init · rotate · activate · retire · status"]
  CLI --> CA["ca<br/>init · rotate · retire · verify · status"]
  CLI --> TD["tdengine<br/>init · status"]
  CLI --> SEED["seed<br/>list · run"]
  CLI --> HC["health"]
  CLI --> MIG["migrate &lt;svc|all&gt; …"]
  KEK --> KMS["本地 keyring 文件 / OpenBao Transit"]
  CA --> KMS
  TD --> TDE["TDengine（taosAdapter）"]
  HC --> DEPS["服务 /readyz · PostgreSQL · Valkey · NATS · TDengine · HTTP"]
  MIG --> BIN["服务二进制 migrate 子命令"]
```

| 命令 | 作用 | 需要的配置 |
|---|---|---|
| `version [--json]` | 版本信息 | 无 |
| `kek init/rotate/retire` | KEK 初始化、轮换、移除旧版本 | `kms.provider`；Transit 时需 `kms.transit.*` |
| `kek rewrap --pki-dir` | 把平台 CA 密钥库中的 wrapped DEK 升级到当前 KEK | `kms` |
| `jwt …` | 用户访问令牌签名密钥（Ed25519） | 无（只操作 `--dir`） |
| `ca …` | 平台根 CA / 中间 CA | `kms`（`status`、`retire` 不需要） |
| `tdengine init/status` | TDengine 库的版本化初始化 | `tdengine`（root 账号） |
| `seed list/run` | 种子数据步骤 | 视步骤而定 |
| `health` | 探测服务与依赖 | `health` |
| `migrate` | 透传服务的 `migrate` 子命令 | `migrate` |

**输出约定**：结果写 stdout，只包含版本号、kid、指纹、文件路径等非秘密信息；错误写 stderr，退出码非 0。私钥、keyring 等秘密**只写入权限 0600 的文件**（所在目录新建时为 0700），绝不打印；写文件一律原子替换（临时文件 + fsync + rename），默认拒绝覆盖已有的密钥文件（需显式 `--force`）。

## 2. 配置

加载顺序与服务一致（[配置规范](../standards/configuration.md)）：结构体默认值 → YAML → `IOT_IOTCTL_` 环境变量（`__` 表示层级）→ `*_FILE`。`--config` 显式指定或设置了 `IOT_IOTCTL_CONFIG` 时，文件必须存在。

```yaml
env: prod                 # dev | test | staging | prod；prod 时执行密钥检查并禁止本地 KEK
kms:                      # 与服务的 kms 配置段相同（pkg/crypto.KMSConfig）
  provider: transit
  transit:
    address: https://openbao.iot-system.svc:8200
    key_name: iot-kek
    token_file: /var/run/secrets/openbao/token
tdengine:                 # 管理连接，root 账号（TD-52）；口令经 IOT_IOTCTL_TDENGINE__PASSWORD_FILE 注入
  endpoints: ["taosadapter-0:6041", "taosadapter-1:6041"]
  user: root
health:
  timeout: 5s
  services:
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
migrate:                  # 仅本地 / 裸机部署使用（见 §9）；容器与 K8s 中直接运行服务镜像的 migrate 子命令
  bin_dir: /opt/iot/bin   # 裸机部署时各服务二进制所在目录
  config_dir: /etc/iot
  services: [iam, product, device, pki]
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

目录布局：`jwt-keyset.json`（清单）、`jwt-<kid>.key`（PKCS#8 私钥，0600）、`jwt-<kid>.pub`、`jwks.json`（全部未退役公钥）。kid 为 RFC 7638 JWK 指纹。签发方（iam）把 active 密钥的私钥文件注入 `authn.KeyConfig.PrivateKey`，校验方使用 `jwks.json` 或远程 JWKS。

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
- CA 私钥按 SEC-24 只由 pki 服务持有：pki 服务落地后通过导入流程读取 sealed 文件；iotctl 输出目录只在初始化 / 轮换 Job 与 Secret 中短暂存在。

## 6. TDengine 库初始化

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

生产环境（`env=prod`）检测到弱口令（如默认的 `taosdata`）时拒绝执行（TD-53）。业务账号 `iot_writer` / `iot_reader` 在本地由 compose 的 `tdengine-init` 创建。

## 7. 种子数据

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

约定：步骤从 `env.Config` 取服务地址等连接参数，只通过服务的 gRPC 生成客户端写入数据，不直接写其他服务的数据库；每次执行结果相同（先查后建或使用幂等键）。当前还没有业务服务，注册表为空；P1 起在 `apps/iotctl/internal/cli` 的 `defaultSeedSteps` 中注册（例如平台租户、超级管理员、演示产品与设备）。

```bash
iotctl seed list
iotctl seed run --only demo-devices --dry-run
```

## 8. 健康检查

并行探测配置中的全部目标，单项超时 `health.timeout`；任一失败时退出码为 1，适合部署后验收或 Helm hook。依赖探测复用 `pkg/db`、`pkg/cache`、`pkg/mq`、`pkg/tdx` 的就绪检查，与服务自身 `/readyz` 的判定一致。

```bash
iotctl -c /etc/iot/iotctl.yaml health --wait 5m --interval 5s   # 等待全部健康
iotctl health --json
```

## 9. 迁移透传

服务模块不能被 iotctl 引用（AGENTS.md §3.1），因此迁移通过执行服务二进制的 `migrate` 子命令完成，生产保护（禁止 down / reset）与日志都在服务内部：

```bash
iotctl migrate --bin-dir bin --config-dir /etc/iot device up     # 执行 bin/device migrate up -c /etc/iot/device.yaml
iotctl migrate all status                                       # 按 migrate.services 顺序执行
iotctl migrate --dry-run all up
```

服务名只允许小写字母、数字与 `-`；服务名之后的参数原样透传（含 `--to` 等标志），iotctl 自身的标志须写在服务名之前。

**适用范围**：迁移透传只用于本地开发（`make build` 产出的 `bin/`）与裸机部署（各服务二进制安装在同一目录）。容器镜像中每个服务镜像只有自己的 `/usr/local/bin/app`，iotctl 镜像也不含任何服务二进制，因此在容器与 K8s 中**不要**使用 `iotctl migrate`，而是直接运行对应服务镜像的 `migrate` 子命令（Helm 中作为 pre-upgrade Job 或 initContainer）：

```bash
docker run --rm -v /etc/iot:/etc/iot:ro iot-platform/device:<tag> migrate up -c /etc/iot/device.yaml
```

## 10. 本地开发

```bash
make up          # 启动 compose 全栈
make seed        # 构建 bin/iotctl，读取 deploy/compose/.env，执行 tdengine init 与 seed run
make e2e         # compose 依赖健康冒烟用例
```

## 11. 故障排查

| 现象 | 处理 |
|---|---|
| `kek init` / `jwt init` 报「文件已存在 …（确认需要覆盖时使用 --force）」 | 默认不覆盖密钥文件；确认旧密钥不再使用后才加 `--force` |
| `读取 secret 文件 …kek.keys` | `IOT_IOTCTL_KMS__LOCAL__KEYS_FILE` 指向的文件不存在：先 `kek init`，再设置变量 |
| `生产环境禁止使用本地 KEK` | `env=prod` 时必须使用 Transit |
| `解密 CA … 的私钥失败（KEK 不匹配或文件被篡改）` | 检查 KMS 配置是否为初始化时的 KEK；KEK 轮换后是否保留了旧版本并执行了 `kek rewrap` |
| `证书指纹与清单不一致` | 证书文件被替换：从备份恢复，不要手工修改 `pki.json` |
| `ca init` / `ca rotate` 报「文件已存在 …（该文件未被 pki.json 引用…）」 | 失败的操作会自动回滚；只有进程被强行中断（如 kill -9、断电）时才会留下残留。确认报出的文件未被 `pki.json` 引用后手动删除再重试（ca 子命令没有 `--force`） |
| `ca retire` 报「仍签发着未退役的 CA」 | 先退役由该根签发的旧中间 CA，再退役旧根 |
| `kek retire` 报「仍有 N 个数据密钥由 KEK vX 包裹」 | 先 `kek rewrap --pki-dir …`，各服务完成自身 DEK 的 Rewrap 后再移除 |
| `tdengine init` 报告差异 | 现有库参数与计划不同；评估后新增计划版本，不要直接 `ALTER DATABASE` |
