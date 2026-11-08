# 配置规范

| 项目 | 内容 |
|---|---|
| 适用范围 | 所有服务与应用的启动配置：加载顺序、命名、密钥注入、校验、变更方式 |
| 依据 | AGENTS.md §8；设计文档 §7.6、§9；12-Factor App；改动记录 0002（`pkg/conf`、`pkg/app`） |
| 门禁 | 启动时校验（不通过即拒绝启动）、gitleaks、代码评审 |
| 相关 | [安全规范](security.md)、[分层规范](layering.md)、[日志规范](logging.md) |

## 1. 原则（12-Factor）

- **CFG-01 必须**：配置与代码严格分离；同一个镜像在开发、测试、预发、生产环境中只通过配置区分，禁止按环境构建不同的镜像。
- **CFG-02 必须**：只有 `pkg/conf`（基于 koanf v2）读取配置来源；业务代码通过构造函数接收服务 `conf` 包中的配置结构体。
- **CFG-03 禁止**：业务代码调用 `os.Getenv`、`os.LookupEnv`、读取配置文件，或使用全局配置单例；禁止在 `init()` 中读取配置。
- **CFG-04 禁止**：把密钥写进代码、镜像、仓库、ConfigMap 或命令行参数。

## 2. 加载顺序与优先级

服务入口由 `pkg/app/cli` 统一提供（`serve`、`migrate`、`version` 子命令，以及容器健康检查用的内置 `probe`），配置由 `conf.Load` 按以下顺序加载，后者覆盖前者：

| 顺序 | 来源 | 说明 |
|---|---|---|
| 1 | 代码中的默认值 | 服务 `conf` 包的 `Default()` 返回填好默认值的结构体（进程级部分由 `app.DefaultConfig(name)` 提供），在 `conf.Load` 之前传入；默认值必须适合本地开发，且不含真实密钥 |
| 2 | YAML 配置文件 | 路径取 `--config` / `-c` 参数，其次是环境变量 `<前缀>CONFIG`（如 `IOT_DEVICE_CONFIG`），默认 `/etc/iot/<服务名>.yaml`；文件不存在时只使用默认值与环境变量。生产环境由 ConfigMap 挂载，本地开发示例放在 `configs/<服务名>.yaml` |
| 3 | 环境变量 `IOT_<SVC>_<KEY>` | 适合少量覆盖和容器编排注入 |
| 4 | Secret 文件（以 `_FILE` 结尾的环境变量） | 读取变量所指文件的内容作为对应键的值；密钥的唯一推荐注入方式 |

```mermaid
flowchart LR
  def["代码默认值<br/>conf.Default()"] --> file["YAML 文件<br/>--config / IOT_SVC_CONFIG"]
  file --> env["环境变量<br/>IOT_SVC_KEY"]
  env --> secret["Secret 文件<br/>IOT_SVC_KEY_FILE"]
  secret --> validate{"Validate()"}
  validate -->|"通过"| run["启动服务"]
  validate -->|"失败"| exit["输出全部问题<br/>非零退出"]
```

- **CFG-05 必须**：同一个键同时以明文环境变量和 `_FILE` 形式提供时，以 Secret 文件为准；部署清单中不得同时出现两者。
- **CFG-06 禁止**：在日志或命令输出中整体打印配置结构体（嵌套字段中的密钥不会被 slog 的 `LogValuer` 处理）；需要排障时逐项输出非敏感字段。

## 3. 命名

### 3.1 配置键

- **CFG-10 必须**：YAML 键使用 snake_case，按功能分组嵌套：`db.max_conns`、`grpc.addr`、`nats.urls`；结构体字段用 `koanf:"..."` 标签声明键名。所有服务共用的进程级配置（服务名、环境、日志、追踪、管理端口、优雅退出）放在 `app` 键下，对应 `app.Config`。
- **CFG-11 必须**：时长使用 Go duration 字符串（`"5s"`、`"500ms"`），对应字段类型为 `time.Duration`；大小、数量等带单位的数值在键名中写单位（`max_payload_bytes`）；字符串列表可以用逗号分隔的环境变量值表示。
- **CFG-12 禁止**：配置键以 `_file` 结尾。`pkg/conf` 把所有以 `_FILE` 结尾的环境变量都当作 Secret 文件读取，`tls.cert_file` 这样的键会被误读为文件内容；文件路径类配置用 `_path` 后缀（`tls.cert_path`、`tls.key_path`）。

### 3.2 环境变量

- **CFG-20 必须**：环境变量名为 `IOT_<SVC>_<KEY>`：
  - `<SVC>`：服务或应用名的大写形式，`-` 换成 `_`（`IOT_DEVICE_`、`IOT_CONNECTOR_`、`IOT_EDGE_AGENT_`），即 `cli.Spec.EnvPrefix`；
  - `<KEY>`：配置键大写，**层级之间用双下划线 `__` 分隔**，键名内部的单下划线保持不变（`pkg/conf` 去掉前缀后转为小写并把 `__` 换成 `.`）。

| 配置键 | 环境变量 |
|---|---|
| `app.env` | `IOT_DEVICE_APP__ENV` |
| `app.log.level` | `IOT_DEVICE_APP__LOG__LEVEL` |
| `db.max_conns` | `IOT_DEVICE_DB__MAX_CONNS` |
| `db.password`（密钥） | `IOT_DEVICE_DB__PASSWORD_FILE=/var/run/secrets/iot/db-password` |

- **CFG-21 必须**：同一服务的多个部署单元（如 data 的 api / writer）共用服务前缀，通过普通配置键区分部署单元，不另起前缀。
- **CFG-22 必须**：`apps/allinone` 按各服务自己的前缀加载各服务的配置，同一套环境变量在拆分部署和合并部署下含义一致。
- **CFG-23 推荐**：OpenTelemetry SDK 的标准环境变量（如 `OTEL_EXPORTER_OTLP_ENDPOINT`）按 OTel 规范生效，不纳入 `IOT_` 前缀；同一项不要在两处重复配置。

## 4. 密钥注入

- **CFG-30 必须**：密钥（数据库口令、NATS 与 Valkey 凭据、TDengine 账号、KMS / OpenBao 令牌、JWT 签名私钥、渠道凭据等）通过 `_FILE` 环境变量注入：变量值是文件路径，`pkg/conf` 读取文件内容作为该键的值。
- **CFG-31 必须**：生产环境的密钥由 ExternalSecrets 同步为 Kubernetes Secret，以只读卷挂载（文件权限 `0400`）；禁止用明文环境变量注入密钥（环境变量会出现在 `/proc/<pid>/environ`、崩溃转储和编排工具的界面中）。
- **CFG-32 必须**：密钥在配置结构体中用 `string` 保存，传给日志或格式化输出时一律包装为 `log.Secret`（输出恒为 `******`）；禁止把密钥字段放进会被序列化输出的结构（见 CFG-06）。
- **CFG-33 必须**：本地开发使用 `.env` 或 `configs/*.local.yaml`，这些文件已被 `.gitignore` 排除；仓库中只允许提交不含真实值的 `.env.example`。

## 5. 配置结构与校验

- **CFG-40 必须**：每个服务的配置结构定义在 `services/<svc>/conf`，内嵌 `app.Config`（键 `app`）；每个字段写中文注释（说明含义、单位、取值范围、默认值），作为将来自动生成配置文档的来源（生成工具与输出位置在后续改动记录中确定）。
- **CFG-41 必须**：配置结构实现 `Validate() error`（`conf.Validator` 接口，`conf.Load` 加载完成后自动调用），检查必填项、取值范围、格式（URL、地址、duration > 0）和字段间约束；用 `errors.Join` 汇总**全部**问题后一次性返回，而不是遇到第一个问题就停止。内嵌的 `app.Config` 已有自己的 `Validate`，需在外层调用。
- **CFG-42 必须**：加载或校验失败时 `serve` 子命令输出全部问题并以非零状态退出，不启动任何组件。

```go
// Package conf 定义 device 服务的配置。
package conf

// Config 是 device 服务的配置。
type Config struct {
    // App 是进程级配置（服务名、环境、日志、追踪、管理端口、优雅退出）。
    App app.Config `koanf:"app"`
    // DB 是设备库连接配置。
    DB DBConfig `koanf:"db"`
}

// DBConfig 是 PostgreSQL 连接配置。
type DBConfig struct {
    // DSN 是不含口令的连接串（经 PgBouncer）。
    DSN string `koanf:"dsn"`
    // Password 是口令，通过 IOT_DEVICE_DB__PASSWORD_FILE 注入。
    Password string `koanf:"password"`
    // MaxConns 是连接池上限，取值 1～200。
    MaxConns int `koanf:"max_conns"`
    // StatementTimeout 是语句超时。
    StatementTimeout time.Duration `koanf:"statement_timeout"`
}

// Default 返回带默认值的配置。
func Default() Config {
    return Config{
        App: app.DefaultConfig("device"),
        DB: DBConfig{
            DSN:              "postgres://device_app@localhost:6432/iot_device?sslmode=disable",
            MaxConns:         20,
            StatementTimeout: 5 * time.Second,
        },
    }
}

// Validate 校验配置，返回全部问题。
func (c *Config) Validate() error {
    errs := []error{c.App.Validate()}
    if c.DB.DSN == "" {
        errs = append(errs, errors.New("db.dsn 不能为空"))
    }
    if c.DB.MaxConns < 1 || c.DB.MaxConns > 200 {
        errs = append(errs, fmt.Errorf("db.max_conns 取值 1～200，实际为 %d", c.DB.MaxConns))
    }
    if c.DB.StatementTimeout <= 0 {
        errs = append(errs, errors.New("db.statement_timeout 必须大于 0"))
    }
    return errors.Join(errs...)
}
```

加载方式（示意，位于 `services/device/server` 的 `Serve` 中）：

```go
cfg := conf.Default()
if err := pkgconf.Load(&cfg,
    pkgconf.WithOptionalFile(configFile),
    pkgconf.WithEnvPrefix("IOT_DEVICE_"),
); err != nil {
    return fmt.Errorf("加载配置: %w", err)
}
```

本地开发配置示例（`configs/device.yaml`）：

```yaml
app:
  env: dev
  log:
    level: debug
  admin:
    addr: ":9090"
db:
  dsn: "postgres://device_app@localhost:6432/iot_device?sslmode=disable"
  max_conns: 10
  statement_timeout: 5s
```

## 6. 生产模式拒绝默认密钥

- **CFG-50 必须**：`app.env` 为 `prod` 时（`staging` 推荐同样严格），服务在启动校验阶段检查全部密钥配置，命中以下任一情况即拒绝启动：
  - 值为空（例如 NATS、Valkey、TDengine 未配置凭据）；
  - 值属于已知默认值列表，例如 TDengine 的 `taosdata`、`postgres`、`password`、`changeme`、`admin`、`secret`，以及仓库中 `configs/`、`deploy/compose` 使用的开发口令；
  - 是开发环境的签名密钥、本地 keyring 或开发 CA（按指纹识别）；
  - 低于最小强度（如 HMAC / 签名密钥短于 32 字节）。
- **CFG-51 必须**：拒绝启动时的错误信息只说明「哪个键不合规、原因是什么」，不输出密钥的值。
- **CFG-52 必须**：已知默认值列表与检查函数集中维护在 `pkg/conf`（`secret.go`）中；新增开发环境的默认口令时同步加入列表。
- **CFG-53 必须**：服务配置结构体中的每个密钥字段（口令、令牌、AK secret、签名 / HMAC 密钥、渠道凭据等）都加 `secret` 标签，由 `conf.Load` 统一检查，各服务不再自行实现；需要更严格的规则时在服务的 `Validate` 中补充。可能内嵌凭据的连接串与 URL 字段（数据库 DSN、`redis://`、`nats://`、代理 URL 等）加 `secret:"dsn"`，检查其中内嵌的口令。
- **CFG-54 推荐**：凭据放在独立的密钥字段中（通过 `*_FILE` 注入，CFG-30），连接串只写不含口令的部分；不要依赖 `PGPASSWORD` 等驱动级环境变量传递口令——它们不经过 `conf.Load`，检查覆盖不到。

### 6.1 `secret` 标签与自动检查

`conf.Load` 解码并执行 `Validate()` 之后，判断配置是否处于生产环境：目标结构体或它**任意层级**的导出字段（含嵌入字段、指针字段，值接收者与指针接收者均可）实现 `conf.Environment`（`IsProd() bool`）且返回 true。服务配置把 `app.Config` 放在顶层的 `app` 字段下（CFG-10），`app.Config` 已实现该接口，因此 `app.env: prod` 时检查自动生效，不需要额外调用；`allinone` 等聚合配置把各服务配置再嵌套一层时，递归查找同样能识别生产环境，检查不会因结构层级变化而静默失效。

```go
type Config struct {
    App app.Config `koanf:"app"`
    DB  DBConfig   `koanf:"db"`
}

type DBConfig struct {
    DSN      string `koanf:"dsn"      secret:"dsn"`         // 连接串：内嵌口令时同样检查
    Password string `koanf:"password" secret:""`            // 必填，最小长度 16
    HMACKey  string `koanf:"hmac_key" secret:"min=32"`      // 签名密钥至少 32 个字符
    Token    string `koanf:"token"    secret:"optional"`    // 功能未启用时可为空，非空时同样检查
}
```

| 标签选项 | 含义 |
|---|---|
| `required`（默认，可省略，即 `secret:""`） | 不能为空 |
| `optional` | 允许为空；非空时照常检查强度 |
| `min=N` | 最小长度（字符数），默认 `conf.DefaultSecretMinLength`（16）；与 `dsn` 同用时作用于内嵌口令 |
| `dsn` | 字段是连接串或 URL，本身不是密钥：允许为空、允许不含口令；含口令时对内嵌口令执行下表全部检查，错误信息为「内嵌口令…」。不能与 `required`、`optional` 同用 |

`dsn` 支持两种格式：URL（`scheme://user:pass@host[,host2]/path?password=…`，userinfo 中的口令按百分号转义解码，查询参数 `password` 同样识别）与 libpq 键值对（`host=… password='…'`，支持单引号与反斜杠转义）。连接串无法解析时按「连接串格式非法，无法检查内嵌口令」拒绝启动，不会静默放行。

`pkg` 中已标注的凭据字段如下；服务配置嵌入这些结构体后自动纳入检查，不需要重复标注：

| 字段 | 标签 | 说明 |
|---|---|---|
| `db.Config.DSN` | `dsn` | 推荐不含口令（CFG-54）；内嵌时检查 |
| `db.Config.Password` | `optional` | 证书认证等无口令场景可为空 |
| `cache.Config.Password` | 必填 | 每个服务一个 ACL 用户（CFG-50 要求 Valkey 必须配置凭据） |
| `cache.Config.SentinelPassword` | `optional` | 只在 Sentinel 模式使用 |
| `crypto.TransitConfig.Token` | `optional` | 与 `token_file` 二选一 |
| `crypto.LocalKMSConfig.Keys` | `optional` | 生产模式本身禁止本地 KEK（`KMSConfig.Validate`） |
| `authn.KeyConfig.PrivateKey` | `optional` | 只验签时配置公钥；开发私钥用 `SecretPolicy.DenySHA256` 按指纹拦截 |
| `egress.Config.ProxyURL` | `dsn` | 代理 URL 可能内嵌认证口令 |

标签可用于 `string`、`[]byte` 及以它们为底层类型的命名类型（如 `log.Secret`）；字段可以位于嵌套结构体、指针、切片、map 与接口中，错误信息中的键路径与配置键一致（如 `db.password`、`sinks.0.password`、`channels.sms.password`）。

生产环境下命中以下任一情况即拒绝启动（错误信息只包含键路径和原因，不含值，CFG-51）：

| 检查 | 说明 |
|---|---|
| 为空 | `required` 字段的值为空 |
| 已知默认值或弱口令 | 大小写不敏感地匹配内置列表（`taosdata`、`postgres`、`minioadmin`、`password`、`admin`、`changeme` 等）与 `SecretPolicy.Weak` |
| 占位符标记 | 包含 `changeme`、`replace-me`、`placeholder`、`example`、`dummy`、`insecure` 等片段 |
| 开发口令 | 以 `dev-`、`test-`、`local-`、`demo-`（或下划线形式）开头，例如 `deploy/compose` 使用的 `dev-pg-app` |
| 指纹 | 值的 SHA-256 命中 `SecretPolicy.DenySHA256`，用于拦截开发签名密钥、本地 keyring、开发 CA 等不便明文列出的值 |
| 长度不足 | 短于 `min=N` 或策略的默认最小长度 |
| 字符种类过少 | 不同字符少于 5 个（如 `aaaa…`、`abab…`） |

- 非生产环境只校验 `secret` 标签本身的写法（未知选项、`min` 非法、用于不支持的字段类型都会报错），不检查值，开发环境可以使用 `deploy/compose` 的开发口令。
- 需要调整策略（提高默认长度、追加弱口令或指纹）时，向 `conf.Load` 传入 `conf.WithSecretPolicy(conf.SecretPolicy{...})`；服务也可以在其他场景直接调用 `conf.CheckSecrets(cfg, policy)`。
- 当前只对 `prod` 强制；`staging` 需要同样严格时，由服务在 `Validate` 中对 staging 调用 `conf.CheckSecrets`。

## 7. 配置变更与动态配置

- **CFG-60 必须**：启动配置变更通过重新部署（滚动重启）生效；Helm values 与 ConfigMap 的变更走正常发布流程，并在改动记录中写明影响。
- **CFG-61 必须**：只有以下配置支持热更新：日志级别（管理端口 `PUT /loglevel`）、服务端 TLS 证书（文件变化后热加载）、存放在数据库或 Valkey 中的运行参数（限流阈值等）。新增热更新项需要在设计文档中说明一致性与回滚方式。
- **CFG-62 必须**：租户级的业务配置（套餐、功能开关、系统参数、字典）存放在 iam 等服务的数据库中，通过 API 管理，不放在部署配置里。
- **CFG-63 推荐**：平台级功能开关放在 `features.<名称>` 下，未完成的功能默认关闭。

## 8. Kubernetes 部署示例

```yaml
containers:
  - name: device
    args: ["serve", "--config", "/etc/iot/device.yaml"]
    env:
      - name: IOT_DEVICE_APP__ENV
        value: prod
      - name: IOT_DEVICE_DB__PASSWORD_FILE
        value: /var/run/secrets/iot/db-password
    volumeMounts:
      - name: config
        mountPath: /etc/iot
        readOnly: true
      - name: secrets
        mountPath: /var/run/secrets/iot
        readOnly: true
volumes:
  - name: config
    configMap:
      name: device-config
  - name: secrets
    secret:
      secretName: device-secrets
      defaultMode: 0400
```

## 9. 评审检查要点

- [ ] 新增配置项有注释、默认值和校验；时长用 duration，带单位的数值在键名中写单位
- [ ] 业务代码没有直接读取环境变量或文件；配置经构造函数传入
- [ ] 密钥通过 `_FILE` 注入，输出时包装为 `log.Secret`；键名不以 `_file` 结尾；没有整体打印配置
- [ ] 生产环境的空密钥与默认口令会被拒绝；新的开发默认口令已加入拒绝列表
- [ ] 需要热更新的配置在设计文档中说明了一致性与回滚方式
