# 0013 质量门禁加固：lint 规则、按服务覆盖率、错误码唯一性与文档、日志采样、生产密钥检查、改动记录钩子

| 项目 | 内容 |
|---|---|
| 编号 | 0013 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | 0004 §3.5.2 技术债 #1 #2 #3 #4 #5 #8；设计文档 §7.1、§7.3；AGENTS.md §2.1、§8；规范 GO-47、GO-80、SEC-02、SEC-03、ERR-02、LOG-61、CFG-50～CFG-54 |

## 一、计划

### 1.1 背景与目标

0004 交接文档 §3.5.2 列出了 P0 阶段尚未自动化的质量门禁。这些规则目前只能靠评审保证，首批业务服务落地前需要变成机器检查，否则违规代码会随服务数量增长而扩散。本次处理其中 6 项：

| # | 事项 | 目标 |
|---|---|---|
| 1 | lint 规则 | biz 层禁止 `panic`；services / apps 非测试代码禁止直接取系统时间；脚本引擎只能在 script-runner（及 edge-agent）中引用；services 禁止绕过 `pkg/egress` 的出站调用，并提供受控例外方式 |
| 2 | covercheck 按服务统计 biz 覆盖率 | 每个服务的 biz 单独达到 70%，不允许用一个服务的高覆盖率掩盖另一个服务 |
| 3 | 错误码 reason 全局唯一 + 错误码文档 | 跨 proto 包检查 reason 唯一性；从 proto 描述集生成 `docs/api/error-codes.md`，纳入 `make proto` / `make check-generated` |
| 4 | 日志采样 | `pkg/log` 提供可配置的高频日志采样（按 level + msg），error 及以上不采样，丢弃数可观测 |
| 5 | 生产环境拒绝默认 / 弱密钥 | `pkg/conf` 提供 `secret` 字段标注与检查，生产环境下加载配置时自动执行，不通过即拒绝启动 |
| 8 | 改动记录钩子误拦 | `check-change-record.sh --staged` 在 amend 与同一分支的后续提交上不再误拦 |

### 1.2 范围

- 做：
  - `.golangci.yml`：新增 forbidigo / depguard 规则，用 `exclusions.rules` 按路径限定范围；用临时样例实测每条规则会触发，验证后删除样例。
  - `tools/cmd/covercheck`：支持 `*` 通配一个路径段并按匹配结果分组统计；Makefile 改为按服务统计 biz；补测试。
  - 新增自研工具 `tools/cmd/errcodes`：读取 buf 构建的描述集，检查 reason 格式与全局唯一，生成 / 校验 `docs/api/error-codes.md`；接入 `make proto`、`make check-generated`、`make lint-proto`。
  - `pkg/log`：新增采样处理器与 `SamplingConfig`；`pkg/app` 接入时钟与丢弃计数指标。
  - `pkg/conf`：新增 `secret` 结构体标签、`CheckSecrets` 与生产环境自动检查。
  - `scripts/check-change-record.sh`：`--staged` 在分支已有新增改动记录时放行；新增脚本自测并纳入 `make ci`。
  - 同步更新规范：configuration、git-workflow、go-coding、security、logging、error-codes、standards/README。
- 不做：
  - 技术债 #6（e2e / seed / docker 脚本）、#7（git-cliff）、#9～#14（需所有者决定或属于后续阶段）。
  - `pkg/egress` 本身（由并行任务实现），本次只做「禁止绕过」的 lint 规则。
  - 变更行覆盖率（属于 CI 流水线任务）。

### 1.3 方案要点

**#1 lint 规则**：沿用已有的 forbidigo（`analyze-types: true`）与 depguard，规则全局声明，再用 `linters.exclusions.rules` 的 `path-except` + `text` 把规则限定到指定路径。每条 forbidigo 消息带固定标签（如 `[GO-80]`），排除规则按标签匹配，避免误伤其他 forbidigo 规则。

| 规则 | 实现 | 适用范围 | 例外 |
|---|---|---|---|
| biz 禁止 `panic`（GO-47） | forbidigo `^panic$` | `services/*/internal/biz/**` 非测试代码 | 无 |
| 禁止直接取系统时间（GO-80） | forbidigo `^time\.(Now\|Since\|Until\|After)$` | `services/**`、`apps/**` 非测试代码 | 模块根下 `cmd/<name>/` 的 main 包（`^(services\|apps)/[^/]+/cmd/`） |
| 脚本引擎（SEC-03） | depguard 禁止 `github.com/dop251/goja` | 全部文件 | `services/script/**`、`apps/edge-agent/**`（设计文档 §3 技术选型） |
| 出站必须经过 egress（SEC-02） | forbidigo：`http.Get/Head/Post/PostForm`、`http.DefaultClient`、`http.DefaultTransport`、`http.Client`、`http.Transport`、`net.Dial*`、`net.Dialer`、`tls.Dial*` | `services/**` 非测试代码 | 逐行 `//nolint:forbidigo // <理由>`（nolintlint 强制写理由），评审时检查理由；lint 覆盖不到的绕过方式见 SEC-72 |

**#2 covercheck**：规则模式中的 `*` 匹配一个路径段，按匹配到的实际前缀分组，每组单独判定，例如 `services/*/internal/biz/=70` 会输出 `services/device/internal/biz/`、`services/iam/internal/biz/` 等多行。没有通配符的规则保持原有的合并统计。

**#3 errcodes**：`make lint-proto` 已用 `buf build` 生成描述集 `.cache/api.binpb`（含源码注释）。新工具读取描述集，找出带 `(iot.common.v1.error_default_code)`（字段号 51001）的枚举，按与 `protoc-gen-go-errors` 相同的规则计算 reason 与 code，然后：

1. 校验 reason 格式（ERR-01）、全局唯一（ERR-02，跨包；`pkg/errorx` 内置的 `UNKNOWN`、`CANCELED` 视为保留字）；
2. 生成 Markdown 文档，按 proto 包分节，列出 reason、错误类别、HTTP 状态、枚举值、说明（取枚举值的前置注释）、是否废弃；
3. `-check` 模式只校验文档与生成结果一致，供 `make lint-proto`（进而 `make ci`）使用；写入模式供 `make proto` 使用；`make check-generated` 同时检查 `docs/api/error-codes.md` 无漂移。

```mermaid
flowchart LR
  proto["api/proto/**/*.proto"] -->|"buf build"| set[".cache/api.binpb<br/>描述集含注释"]
  set --> tool["errcodes"]
  tool -->|"reason 重复或格式错误"| fail["退出码 1"]
  tool -->|"make proto"| doc["docs/api/error-codes.md"]
  tool -->|"make lint-proto：-check"| diff{"与已提交文档一致？"}
  diff -->|"否"| fail
```

**#4 日志采样**：在 `contextHandler` 外层包一层采样处理器（与 zap 的 sampler 语义一致）：

- 以 `Tick`（默认 1s）为窗口，按 `level + msg` 计数；窗口内前 `First` 条全部输出，之后每 `Thereafter` 条输出 1 条（为 0 时丢弃其余全部）；
- 计数器为固定大小（4096 槽）的无锁哈希表，内存有上界；每槽把「窗口序号 + 计数」打包进一个 64 位原子值，窗口切换与计数在同一次 CAS 中完成，并发下每窗口输出条数精确；哈希冲突只会让两个键共享配额，不影响正确性；
- `slog.LevelError` 及以上不采样；
- 被丢弃的条数通过回调上报，`pkg/app` 注册指标 `iot_log_sampling_dropped_total{level}`；时钟使用注入的 `pkg/clock`；
- `log.New` 签名不变，新增 `log.NewWithOptions` 接收时钟与丢弃回调。

**#5 生产密钥检查**：

- 配置结构体用 `secret:"..."` 标签标注敏感字段，取值为逗号分隔的选项：`required`（默认，空值不合法）、`optional`（允许为空，非空时检查强度）、`min=N`（最小长度，默认 16）。
- `conf.CheckSecrets(target, policy)` 递归遍历结构体（含指针、切片、map），对标注字段检查：空值、已知默认 / 弱口令（大小写不敏感，含 `changeme`、`password`、`minioadmin` 等）、包含占位标记（`changeme`、`example`、`placeholder` 等）、长度不足、字符种类过少；报错只给出配置键路径，不输出值。
- `conf.Load` 在解码后检测运行环境：目标结构体或其任意层级的字段实现 `conf.Environment`（`IsProd() bool`，`app.Config` 已实现）且为生产环境时，自动执行 `CheckSecrets`，失败即返回错误，服务拒绝启动。
- `conf.WithSecretPolicy` 可调整最小长度、追加弱口令表。

**#8 改动记录钩子**：`--staged` 检查顺序：

1. 暂存区只有改动记录 → 放行；
2. 暂存区新增了改动记录 → 放行；
3. 计算基线 `merge-base(HEAD, <base>)`，`<base>` 取环境变量 `CHANGE_RECORD_BASE`，默认 `main`；当前分支就是基线分支时改用其上游（如有）；若 `<base>..HEAD` 已新增改动记录（同一任务的 amend 或后续提交）→ 放行；
4. 否则拒绝。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 目前尚无服务模块；新规则对之后所有 services / apps 生效 |
| API / proto | 无契约变化；新增生成文档 `docs/api/error-codes.md` |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | `app.log.sampling.*` 新配置项（默认开启：每秒每条消息前 100 条，之后每 100 条输出 1 条）；生产环境下密钥不合格会拒绝启动；新增指标 `iot_log_sampling_dropped_total{level}` |

### 1.5 风险与回滚

- lint 规则误报：规则按路径限定并有逐行例外方式；如影响面过大，回退 `.golangci.yml` 对应条目即可。
- 日志采样可能丢掉排障需要的低级别日志：ERROR 不采样、阈值可配、可关闭（`app.log.sampling.enabled=false`），丢弃数有指标。
- 生产密钥检查可能因阈值过严导致无法启动：报错信息给出具体键路径与原因；`min=N` 与 `WithSecretPolicy` 可调整。
- 回滚：整体 revert 本次提交即可，无数据迁移。

### 1.6 验证方式

- 临时样例实测 4 条 lint 规则全部触发、例外方式生效，之后删除样例。
- `go test -race` 覆盖 covercheck、errcodes、pkg/log 采样、pkg/conf 密钥检查；pkg 覆盖率 ≥ 80%。
- `make proto check-generated`：生成 `docs/api/error-codes.md` 且无漂移；构造重复 reason 验证工具报错。
- 改动记录脚本自测覆盖：新任务无记录被拒、同分支后续提交与 amend 放行、只改记录放行、`--range` 行为不变。
- `make ci` 全绿。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0013-quality-gates-hardening.md` | 本改动记录 |
| 新增 | `docs/api/error-codes.md` | 错误码目录（errcodes 生成，禁止手工修改） |
| 新增 | `tools/cmd/errcodes/main.go`、`main_test.go` | reason 格式 / 全局唯一 / 保留字检查，生成与校验错误码文档 |
| 新增 | `tools/internal/errorenum/errorenum.go`、`errorenum_test.go` | 错误枚举公共规则：选项读取、前缀与 reason 推导、code 名称与 HTTP 状态、reason 格式 |
| 新增 | `pkg/log/sampling.go`、`sampling_test.go`、`sampling_internal_test.go` | 采样处理器与 `SamplingConfig`、`DefaultSampling`；窗口计数器单测 |
| 新增 | `pkg/conf/secret.go`、`secret_test.go` | `secret` 标签、`CheckSecrets`、`SecretPolicy`、`Environment`、`WithSecretPolicy` |
| 新增 | `pkg/conf/dsn.go`、`dsn_internal_test.go` | `secret:"dsn"`：从 URL / libpq 键值对连接串中提取内嵌口令；表驱动单测与 fuzz（`FuzzDSNPassword`） |
| 新增 | `pkg/db/secret_test.go`、`pkg/cache/secret_test.go`、`pkg/crypto/secret_test.go`、`pkg/authn/secret_test.go`、`pkg/egress/secret_test.go` | 各包凭据字段在生产环境下的密钥检查；db 另有 `conf.Load` + `app.env=prod` 的端到端用例（连接串内嵌 compose 开发口令即拒绝启动） |
| 新增 | `scripts/check-change-record-test.sh` | 改动记录脚本自测（17 个场景） |
| 修改 | `.golangci.yml` | forbidigo 新增 `[GO-47]`、`[GO-80]`、`[SEC-02]` 规则（`pkg` 字段按包路径匹配，别名导入同样命中；`[SEC-02]` 含 `http.Client` / `http.Transport` 类型名；`[GO-80]` 只豁免模块根下 `cmd/<name>/`）；depguard 新增 `script-engine`；`exclusions.rules` 按路径限定范围；`apps/iotctl`、`apps/simulator` 的豁免收窄为打印类规则 |
| 修改 | `Makefile` | `proto` 生成错误码文档；`lint-proto` 增加 errcodes `-check`；`check-generated` 覆盖错误码文档；`cover-check` 按服务 / 应用统计 biz；新增 `test-scripts` 并纳入 `ci`；tools 的 lint / test 覆盖 `./internal/...`，工具编译依赖 `tools/internal` |
| 修改 | `tools/cmd/covercheck/main.go`、`main_test.go` | `*` 通配一个路径段并分组判定；`run()` 可测试化；百分比范围与通配位置校验；覆盖率 78.3% → 99.3% |
| 修改 | `tools/cmd/protoc-gen-go-errors/main.go`、`main_test.go` | 改用 `tools/internal/errorenum`，行为不变 |
| 修改 | `pkg/log/log.go` | `Config.Sampling`；`NewWithOptions` 与 `WithAttrs` / `WithClock` / `WithDropHook`；`New` 签名不变 |
| 修改 | `pkg/app/app.go`、`config.go`、`app_test.go` | 默认开启采样；注入进程时钟；注册 `iot_log_sampling_dropped_total{level}` |
| 修改 | `pkg/conf/conf.go` | `Load` 在 `Validate` 之后执行生产环境密钥检查，非生产环境校验标签写法 |
| 修改 | `pkg/db/config.go`、`pkg/cache/valkey.go`、`pkg/crypto/transit.go`、`pkg/crypto/kms.go`、`pkg/authn/keys.go`、`pkg/egress/client.go` | 凭据字段加 `secret` 标签：`db.dsn`（`dsn`）、`db.password`（`optional`）、`cache.password`（必填）、`cache.sentinel_password`、`kms.transit.token`、`kms.local.keys`、`keys[].private_key`（均 `optional`）、`egress.proxy_url`（`dsn`） |
| 修改 | `scripts/check-change-record.sh` | `--staged` 增加「分支已新增改动记录」放行逻辑与 `CHANGE_RECORD_BASE` |
| 修改 | `docs/standards/configuration.md` | CFG-52 落地、新增 CFG-53、CFG-54 与 6.1 节（`secret` 标签与 `dsn` 选项、检查项、策略、`pkg` 已标注字段清单） |
| 修改 | `docs/standards/git-workflow.md` | 钩子判定逻辑（含 Mermaid 流程图）、amend 与多提交场景、排障表 |
| 修改 | `docs/standards/go-coding.md`、`security.md`、`logging.md`、`error-codes.md`、`testing.md`、`definition-of-done.md`、`README.md` | 同步新门禁：GO-47、GO-80、GO-100、SEC-02/03/05、新增 SEC-72、LOG-61、ERR-02 与 5.1 节、TEST-52/54；从「待补齐的自动化」中移除已落地条目 |
| 修改 | `docs/api/error-codes.md` | rebase 到 main 后重新生成，纳入 main 新增的 `iot.authn.v1.AuthnErrorReason` |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加 Added / Fixed 条目 |

### 2.2 与计划的偏差

1. **goja 允许范围多了 `apps/edge-agent/**`**：任务规格写的是「除 `services/script/**` 外禁止」，但设计文档 §3 技术选型与 SEC-82 明确 edge-agent 在设备侧可以运行脚本，若只放行 script 服务，edge-agent 落地时会被误拦，因此一并放行。
2. **生产环境的判定值是 `prod`**：任务规格写作 `env=production`，项目中 `app.Config.Env` 的合法取值是 `dev/test/staging/prod`（`app.EnvProd = "prod"`），沿用现有取值，未新增 `production` 别名。
3. **`[GO-80]` 额外禁止 `time.Until`、`time.After`**：GO-80 原文即禁止 `time.After`，`time.Until` 与 `time.Since` 同类，一并纳入；`time.NewTimer` / `NewTicker`（GO-68 为「推荐」）未纳入。
4. **出站规则额外覆盖 `net.Dialer`、`tls.Dial*`、`tls.Dialer`、`http.DefaultTransport`、`http.Client`、`http.Transport`**：这些都是绕过 egress 的常见写法。最初未禁止 `http.Client` 类型以免误伤签名中的类型引用，评审指出 `&http.Client{}` + `Do` 可以无告警绕过；曾尝试用 gocritic ruleguard 只匹配复合字面量，但 ruleguard 规则文件需要从被检查模块解析 `github.com/quasilyte/go-ruleguard/dsl`，多模块工作区下每个服务模块都得引入该依赖，不可接受。最终改为在 services 中禁止书写这两个类型名：服务持有 `*egress.Client`，SDK 直接传入 `HTTPClient()` 的返回值，确需引用时逐行 `//nolint:forbidigo // 理由`。lint 覆盖不到的绕过方式（自定义 RoundTripper、第三方客户端库默认传输、底层套接字、`httputil.ReverseProxy` 等）在 SEC-72 中列出，依赖评审。
5. **新增 `tools/internal/errorenum`**：errcodes 与 protoc-gen-go-errors 需要完全一致的 reason / code 推导规则，抽成共用包而不是复制代码；Makefile 的 tools lint / test 范围相应扩大到 `./internal/...`。
6. **新增 `make test-scripts` 并纳入 `make ci`**：计划中写了脚本自测，落地时需要一个入口才能在门禁中执行。
7. **顺带移除 `docs/standards/README.md`「待补齐的自动化」中 3 条早已落地的过期条目**：LAY-21 的 depguard 路径（`.golangci.yml` 已是 `api/gen`）、lefthook 的 gofumpt 参数（已是 `-extra=group_params,clothe_returns`）、ADR 命名检查（`check-change-record.sh --names` 已覆盖 `docs/adr/`，本次自测也覆盖了该场景）。
8. **未改 `go.work.sum`**：执行 lint / test 时工具链会向 `go.work.sum` 追加校验和，与本任务无关，提交前已还原。

9. **评审后修正**（同一提交 amend）：`[GO-80]` 的 `cmd/` 豁免由任意名为 `cmd` 的目录收窄为 `^(services|apps)/[^/]+/cmd/`，避免 `internal/cmd` 之类的普通包被整体豁免；`conf` 的生产环境判定由「目标或顶层字段」改为递归查找任意层级（含值字段上的指针接收者实现），`allinone` 聚合配置嵌套 `app.Config` 时检查不再静默失效；采样计数器改为「窗口序号 + 计数」打包的单 CAS 实现，消除窗口切换时并发 `Store(1)` 覆盖计数导致的多输出，并发单测由区间断言改为精确断言；改正改动记录中写错的指标名。

10. **第二轮评审后修正**（同一提交 amend）：
    - **rebase 到 main**：分支原基于 `02633b4`，落后 main 4 个提交（0006 compose、0007 db / cache、0010 crypto / authn、0011 authz / egress / ratelimit）。rebase 时 `CHANGELOG.md` 冲突，按时间倒序把 0013 条目放在 0011 之前，`### Fixed` 小节保留；main 新增了 `AuthnErrorReason`，重新执行 `make proto` 更新 `docs/api/error-codes.md`（reason 由 14 个增至 19 个，仍全局唯一）。
    - **main 上的凭据字段补 `secret` 标签**：评审指出 main 新增的数据库、缓存、KMS、签名私钥等凭据字段都没有标注，合并后生产环境无法拦截 `dev-pg-app`、`dev-valkey-*` 等 compose 开发口令，#5 实际上没有覆盖最重要的凭据。现已标注（见 2.1），并在各包补充生产环境检查的单测。`db.password` 与 `kms.transit.token` 等取 `optional`，因为证书认证、`token_file` 等合法场景下它们为空；`cache.password` 取必填，与 CFG-50「Valkey 未配置凭据即拒绝启动」一致。
    - **新增 `secret:"dsn"` 选项**：评审指出口令内嵌在连接串中（`postgres://iot_app:dev-pg-app@…`、`redis://:pass@…`）时检查会被绕过。新增 `dsn` 选项：字段本身不是密钥，允许为空或不含口令；含口令时提取 URL userinfo / 查询参数 `password` 或 libpq 键值对中的 `password`，执行同样的检查，错误信息为「内嵌口令…」；无法解析时按格式非法拒绝启动，不静默放行。解析自研（约 100 行，未用 `url.Parse`，因为它不接受 PostgreSQL 多主机写法），未引入依赖，附 fuzz 测试。规范新增 CFG-54（推荐凭据放独立字段、连接串不带口令、不依赖 `PGPASSWORD` 等驱动级环境变量）。
    - `pkg/authn` 测试中的占位私钥字面量被 gitleaks `generic-api-key` 误报，改为运行时拼接。

11. **合并入 main 时与 0012（CI 流水线）、0014（设备协议规范）的交互**（同一提交 amend）：
    - rebase 冲突按语义合并、双方功能都保留：`Makefile` 同时保留 0012 的 `ISOLATED_TOOL_DIRS`（actionlint 子模块）、`cover-diff` 与 tools 覆盖率文件 `tools.out`，以及本任务的 `ERROR_CODES_DOC`、`tools/internal` 依赖与 `test-scripts`；tools 测试范围为 `./cmd/... ./internal/...` 且输出覆盖率；`make ci` 为 `lint docs-lint test test-scripts cover-check cover-diff secrets`。`CHANGELOG.md` 保留双方条目，`### Fixed` 置于 0012 的 `### Security` 之前（Keep a Changelog 小节顺序）。`docs/standards/` 的 README、testing、security、definition-of-done 合并两侧描述：变更行覆盖率按 0012 已启用（`make cover-diff`、TEST-57），covercheck 按本任务的 `*` 分组规则；「待补齐的自动化」中 0012 已落地的变更行覆盖率条目与本任务已落地的条目一并移除。
    - 最小修复：`.github/workflows/ci.yml` 的 test job 由 `make test cover-check` 改为 `make test test-scripts cover-check`，保证 CI 与 `make ci` 等价，执行脚本自测；`.github/actions/setup-tools` 的工具缓存 key 增加 `tools/internal/**/*.go`，否则 `errorenum` 变化时 CI 会复用过期的 errcodes / protoc-gen-go-errors 二进制。
    - 合并验证：`make tools`（git-cliff 官方下载返回 504，改为复用其他 worktree 中由 `scripts/install-git-cliff.sh` 校验 SHA-256 安装的同版本 2.14.2）后 `make ci` 全绿，变更行覆盖率 98.09%（770/785，基线 main）；`go test -race -count=1 -tags integration` 重跑 pkg 下 conf、log、app、db、cache、crypto、authn、egress 全部通过。

### 2.3 验证结果

| 验证 | 命令 / 方法 | 结果 |
|---|---|---|
| lint 规则实测 | 临时创建 `services/lintsample`、`services/script`、`apps/lintsample`、`apps/edge-agent` 四个模块（含真实 goja 依赖 `v0.0.0-20261107161106-d6eaa50db8bc`，仅用于样例），逐个执行 `GOWORK=off golangci-lint run ./...` | biz 中 `panic` → `[GO-47]`；biz / data / apps 中 `time.Now`、`time.Since` → `[GO-80]`；data 中 `http.DefaultClient`、`http.DefaultTransport`、`net.Dialer`、`net.Dial`、`tls.Dial`、别名导入 `h.DefaultClient` → `[SEC-02]`；`services/lintsample` 引用 goja → depguard `script-engine`。不触发的场景：`_test.go` 中的 `panic` / `time.Now` / `http.Get`，`cmd/` 下 main 包的 `time.Now`，data 层 `panic`，`apps/**` 的 `http.DefaultClient`，`services/script` 与 `apps/edge-agent` 引用 goja；`//nolint:forbidigo // 理由` 生效且不被 nolintlint 报告为未使用。验证后删除全部样例|
| lint 规则复测（评审后） | 临时创建 `services/lintsample`、`apps/lintsample` 模块，`GOWORK=off golangci-lint run ./...` | `&http.Client{Timeout: …}`、`http.Client{Transport: &http.Transport{}}`、`new(http.Client)`、`new(http.Transport)`、结构体字段 `*http.Client`、别名导入 `h.Client` / `h.Transport` → `[SEC-02]`；`services/x/internal/cmd`、`internal/data/sub/cmd`、`apps/x/internal/cmd` 中的 `time.Now` → `[GO-80]`。不触发：`cmd/<name>/main.go` 的 `time.Now`、`_test.go` 中的 `&http.Client{}`、`apps/**` 的 `&http.Client{}`、字段类型 `http.RoundTripper`、不书写类型名的 `ec.HTTPClient()`；逐行 `//nolint:forbidigo // 理由` 生效。验证后删除样例 |
| reason 重复检测 | 临时新增 `iot/zzdup/v1/errors.proto`（`NOT_FOUND` 与公共 reason 重名、占用保留字 `UNKNOWN`），`buf build` 后执行 `errcodes -check` | 退出码 1，两处问题均给出两侧位置；验证后删除 |
| 错误码文档 | `make proto` | rebase 后 `✓ reason 全局唯一（19 个），已生成 docs/api/error-codes.md` |
| 生成漂移 | 提交后 `make check-generated` | `✓ 生成代码与 proto 一致` |
| 单测 | `make test`（-race -shuffle）；tools：`go test -race ./cmd/... ./internal/...` | 全部通过；第二轮修正后 pkg/conf 97.5%、pkg/db 98.5%、pkg/cache 97.5%、pkg/crypto 97.3%、pkg/authn 95.0%、pkg/egress 97.3%、pkg/log 98.6%、pkg/app 95.0%；tools：covercheck 99.3%、errcodes 98.9%、errorenum 100%、protoc-gen-go-errors 92.3% |
| fuzz | `go test ./conf/ -run xxx -fuzz FuzzDSNPassword -fuzztime 20s` | 约 158 万次执行，无失败 |
| 集成测试 | `go test -race -tags integration ./conf/ ./db/ ./cache/ ./crypto/ ./authn/ ./egress/ ./log/ ./app/`（pkg 模块，testcontainers） | 全部通过（db、cache、crypto 的 OpenBao、authn 的 Valkey 起真实容器） |
| 覆盖率门禁 | `make cover-check` | rebase 后 `pkg/` 96.75%（4491/4642）；`services/*/internal/biz/`、`apps/*/internal/biz/`、`protocol/` 无可统计代码，跳过 |
| 脚本自测 | `make test-scripts` | 17 项全部通过 |
| 全量门禁 | `make ci`（rebase 与第二轮修正后） | 全绿：golangci-lint 各模块 0 issues、buf lint / api-linter / errcodes、archcheck、markdownlint 0 issues、Mermaid 77 个图通过、测试、覆盖率、脚本自测 17 项、gitleaks no leaks found |
| 提交检查 | `./scripts/check-change-record.sh --staged`、`commitlint lint --message` | 通过 |

本次没有新增第三方依赖（goja 只在临时样例模块中使用，未进入任何提交的 go.mod）；本次新增的测试均为单测，受影响包已有的集成测试已重跑通过。

### 2.4 遗留问题与后续事项

1. **ERROR 级别的日志风暴**：按规格 ERROR 及以上不采样，高频路径的 ERROR 仍需调用方按 LOG-61 的要求控制（边界记录一次、按批汇总）；若 P2 压测发现 ERROR 风暴，再评估按 reason 限速。
2. **staging 的密钥检查**：目前只对 `prod` 强制；CFG-50 推荐 staging 同样严格，需要时由服务在 `Validate` 中调用 `conf.CheckSecrets`，或后续给 `conf.Environment` 增加「严格模式」判定。
3. **开发签名密钥 / 开发 CA 的指纹清单**（含 `authn.KeyConfig.PrivateKey`）：机制（`SecretPolicy.DenySHA256`）已提供，具体指纹在 `pkg/crypto`、pki 的开发密钥落地后登记。
4. **直接在没有上游的 `main` 上 amend**：钩子无法区分 amend 与新提交，仍需 `LEFTHOOK_EXCLUDE=change-record`；推荐在功能分支上开发。
5. **AGENTS.md §3 的工具清单**未列出新增的 `errcodes`；修改 AGENTS.md 需要仓库所有者同意，留待所有者确认后补充。
6. 技术债 #6、#7、#9～#14 不在本次范围内，仍按 0004 §3.5.2 跟踪。
7. **后续服务的凭据字段**：NATS、TDengine、S3、ZLM、渠道凭据等配置结构体随各服务落地，届时按 CFG-53 加 `secret` / `secret:"dsn"` 标签；评审清单应检查新增凭据字段是否已标注。`PGPASSWORD` 等驱动级环境变量不经过 `conf.Load`，无法检查，CFG-54 要求不使用。
