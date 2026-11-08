# 0018 统一镜像构建与运维命令行 iotctl

| 项目 | 内容 |
|---|---|
| 编号 | 0018 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | 设计文档 §2（iotctl 职责）、§5.11、§7.8、§9；0004 §3.5.1「G 构建与运行配套」；[安全编码规范](standards/security.md) SEC-20～SEC-24、SEC-31、SEC-100；[TDengine 规范](standards/database-tdengine.md) TD-06～TD-09；[测试规范](standards/testing.md) TEST-39；0010（pkg/crypto、pkg/authn）、0008（pkg/tdx） |

## 一、计划

### 1.1 背景与目标

`make docker` 引用的 `scripts/docker-build.sh` 不存在，仓库也没有统一的 Dockerfile；设计文档 §2 规定的运维命令行 `iotctl`（KEK / JWT / 平台 CA 的初始化与轮换、TDengine 库初始化、种子数据、健康检查、迁移）尚未建立；`make seed`、`make e2e` 不可用（0004 §3.5.2 第 6 项）。本次按 0004 §3.5.1「G 构建与运行配套」交付（示例服务除外，由 P0 验收任务完成）：

1. 全部服务与应用共用的多阶段 Dockerfile 与构建脚本，`make docker` / `make docker SVC=iotctl` 可用。
2. `apps/iotctl` 模块与完整的子命令集。
3. `make seed`、`make e2e`（`test/e2e` 骨架 + compose 依赖健康冒烟用例），`make build` 构建 iotctl。
4. 运维文档 `docs/ops/iotctl.md`、`docs/ops/container-images.md`。

### 1.2 范围

- 做：
  - `deploy/docker/Dockerfile`、`scripts/docker-build.sh`、根目录 `.dockerignore`。
  - `apps/iotctl`：模块（go.mod + replace）、加入 `go.work`，核对 archcheck 依赖矩阵与 AGENTS.md §3.1。
  - iotctl 子命令：`version`、`kek`（init / rotate / retire / rewrap）、`jwt`（init / rotate / activate / retire）、`ca`（init / rotate / verify / status）、`tdengine`（init / status）、`seed`（list / run）、`health`、`migrate`。
  - `test/e2e` 骨架与冒烟用例；Makefile 新增 `seed`、`e2e` 目标；CI build job 增加 iotctl 镜像构建验证。
  - 单元测试与集成测试（TDengine、OpenBao Transit、PostgreSQL / Valkey / NATS 健康检查，testcontainers）。
- 不做：
  - P0 验收用的示例服务（由验收任务完成）。
  - PostgreSQL 库、角色与默认权限初始化（PG-04）、NATS stream 创建（MQ-11）、TDengine 业务账号（TD-52，本地由 compose 的 tdengine-init 完成）：各自需要与服务契约一起设计，记入遗留事项。
  - 各服务 DEKStore 中 wrapped DEK 的 Rewrap 与字段重加密任务（SEC-23、PG-66）：服务与其 DEKStore 尚未落地，本次只对 iotctl 自己产出的 CA 密钥库执行 Rewrap。
  - release 工作流的多架构镜像推送与 cosign 镜像签名（需要镜像仓库地址与凭据，记入遗留事项）。

### 1.3 方案要点

**镜像构建**

```mermaid
flowchart LR
  A["make docker SVC=iotctl"] --> B["scripts/docker-build.sh"]
  B --> C["解析 go.mod 的本地 replace<br/>求依赖闭包：apps/iotctl → pkg → api"]
  C --> D["tar 只打包闭包内模块中 git ls-files 列出的文件<br/>（不含 *_test.go 与被忽略的本地文件）+ Dockerfile"]
  D --> E["docker build -<br/>build 阶段：golang alpine，GOWORK=off，CGO_ENABLED=0"]
  E --> F["运行阶段：distroless static nonroot<br/>OCI label + ldflags 版本信息"]
  F --> G["只读根文件系统运行 version 校验"]
```

- 基础镜像按 tag + digest 固定：`golang:1.27.3-alpine3.24`、`gcr.io/distroless/static-debian13:nonroot`。
- build 阶段 `--platform=$BUILDPLATFORM` 交叉编译（`TARGETOS` / `TARGETARCH`），支持 `PLATFORMS=linux/amd64,linux/arm64` 多架构构建；`GOTOOLCHAIN=local`、`-trimpath`、`-buildvcs=false`，模块与编译缓存使用 BuildKit cache mount。
- 运行阶段只含一个静态二进制 `/usr/local/bin/app`，`USER 65532:65532`，不写任何文件，可在只读根文件系统、丢弃全部 capabilities 下运行（SEC-100）。
- 版本信息：ldflags 注入 `pkg/buildinfo`，同时写入 OCI 标准 label（title、version、revision、created、source 等）。

**iotctl**

```mermaid
flowchart TB
  CLI["iotctl（cobra）"] --> KEK["kek：本地 keyring 文件 / OpenBao Transit"]
  CLI --> JWT["jwt：Ed25519 签名密钥 + JWKS + 清单"]
  CLI --> CA["ca：根 CA / 中间 CA（ECDSA P-256）"]
  CLI --> TD["tdengine：版本化库计划（TD-06～TD-09）"]
  CLI --> SEED["seed：可插拔步骤（依赖排序、幂等）"]
  CLI --> HC["health：服务 /readyz + PG / Valkey / NATS / TDengine / HTTP"]
  CLI --> MIG["migrate：透传到服务二进制的 migrate 子命令"]
  CA --> ENV["pkg/crypto Envelope<br/>CA 私钥信封加密"]
  KEK --> KMS["pkg/crypto KMS"]
  ENV --> KMS
  JWT --> AUTHN["pkg/authn"]
  TD --> TDX["pkg/tdx"]
  HC --> PKG["pkg/db · cache · mq · tdx · health"]
```

- 配置：`--config`（默认 `/etc/iot/iotctl.yaml`，可选）+ `IOT_IOTCTL_` 环境变量 + `*_FILE` secret 文件（pkg/conf）；`env=prod` 时自动执行密钥检查，并禁止本地 KEK。
- 秘密只写文件、不打印：私钥、keyring 等秘密文件以 0600 原子写入（临时文件 + rename），目录 0700；默认拒绝覆盖已有文件（`--force` 才覆盖）；stdout 只输出版本号、kid、指纹、文件路径等非秘密信息。
- **KEK**：本地提供方生成 `kek.keys`（`ParseKeyring` 格式 `1:<base64>`）与 `kek.primary`，服务经 `IOT_<SVC>_KMS__LOCAL__KEYS_FILE` / `__PRIMARY_FILE` 注入；轮换追加新版本并切换主版本，`retire` 删除不再使用的旧版本；Transit 提供方调用 `EnsureKey` / `Rotate`。`rewrap` 把 CA 密钥库中的 wrapped DEK 升级到当前 KEK 版本（`Envelope.RewrapDEKs`）。
- **JWT**：`jwt-<kid>.key`（PKCS#8，0600）、`jwt-<kid>.pub`、`jwks.json` 与清单 `jwt-keyset.json`；轮换分两步：`rotate` 生成待用密钥并发布到 JWKS，`activate` 切换签名密钥（与 `authn.KeySet.Rotate` 的发布顺序一致），`retire` 在旧令牌过期后移除只验签密钥。
- **CA**：根 CA（不设路径长度限制）与中间 CA（pathlen 0），ECDSA P-256（SEC-31），128 位随机序列号；私钥经 `crypto.Envelope` 信封加密写入 `*.key.sealed`（AAD 绑定 platform / pki_ca / private_key / CA ID），wrapped DEK 存于目录内的 `dek-store.json`；清单 `pki.json` 记录各代 CA 的状态与指纹；`rotate intermediate` 由当前根签发新中间 CA，`rotate root` 生成新根、旧根交叉签名证书与新中间 CA，并重建 `ca-chain.pem`、`trust-bundle.pem`；`verify` 解封私钥（不输出）校验与证书公钥一致、链与有效期。
- **TDengine**：版本化库计划（`iot_d30/d90/d365/d1095`、`iot_trace`、`iot_ops`、`iot_rollup`），按 profile 参数化（dev：REPLICA 1；prod：REPLICA 3），统一 `PRECISION 'ms'`、`WAL_LEVEL 2`，设备库 `CACHEMODEL 'both'`；经 `tdx.EnsureDatabase` 幂等创建，已存在的库只比对参数并给出差异提示。
- **seed**：`Step` 接口（名称、说明、依赖、幂等 `Run`），注册表按依赖拓扑排序，支持 `--only`（自动带上依赖）、`--skip`、`--dry-run`；当前没有业务服务，注册表为空，框架与扩展方式写入文档。
- **health**：并行探测，单项超时，`--wait` 轮询直到全部健康或超时（时钟注入），`--json` 输出；任何一项失败时退出码非 0。
- **migrate**：`iotctl migrate <svc> <goose 参数…>` 执行 `<bin-dir>/<svc> migrate …`（服务名白名单校验，stdout / stderr 透传），`all` 按配置顺序逐个执行。

**Makefile 与 e2e**

- `make build` 已按 `apps/*/cmd/*` 构建，iotctl 自动纳入。
- `make seed`：构建 iotctl，读取 `deploy/compose/.env`，执行 `iotctl tdengine init` 与 `iotctl seed run`。
- `make e2e`：读取 `deploy/compose/.env` 映射为 `IOT_E2E_*`，运行 `test/e2e`（`-tags e2e`）；首个用例检查 compose 中 PostgreSQL、Valkey、NATS（JetStream）、TDengine、S3 与可观测性组件的健康。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（新增应用 `apps/iotctl`） |
| API / proto | 无 |
| 数据库 / 迁移 | TDengine：iotctl 可创建 TD-06 规定的库（幂等，不修改已有库） |
| 事件契约 | 无 |
| 配置 / 部署 | 新增 Dockerfile、镜像构建脚本、`.dockerignore`、`configs/iotctl/dev.yaml`；`go.work` 加入 `apps/iotctl`；Makefile 新增 `seed`、`e2e`；CI build job 增加镜像构建 |

### 1.5 风险与回滚

- iotctl 产出的文件格式（`pki.json`、`dek-store.json`、`*.key.sealed`、`jwt-keyset.json`）将被 pki / iam 服务读取，属于契约；格式带版本字段，后续只做向后兼容的扩展。
- 回滚：删除 `apps/iotctl`、`deploy/docker`、`scripts/docker-build.sh`、`test/e2e` 并还原 Makefile、`go.work`，不影响其他模块。

### 1.6 验证方式

- `make ci` 全绿；`go test -race -tags integration ./...`（apps/iotctl）通过。
- `make docker SVC=iotctl` 构建镜像并以只读根文件系统运行 `version`；`docker inspect` 查看 OCI label。
- 用独立 compose 项目名与端口启动本地全栈，执行 `make seed`、`make e2e` 通过，结束后删除该项目的容器与数据卷。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `deploy/docker/Dockerfile` | 全部服务与应用共用的多阶段 Dockerfile：`golang:1.27.3-alpine3.24` 构建（`GOWORK=off`、`CGO_ENABLED=0`、`GOTOOLCHAIN=local`、`-trimpath`、交叉编译、BuildKit cache mount）；`gcr.io/distroless/static-debian13:nonroot` 运行（`USER 65532:65532`、`/usr/local/bin/app`）；两者按 digest 固定；ldflags 版本信息与 OCI 标签 |
| 新增 | `scripts/docker-build.sh` | 解析名称或目录；按 go.mod 本地 replace 递归求模块闭包，tar 打包「Dockerfile + 闭包模块中 `git ls-files --cached --others --exclude-standard` 列出的文件（不含 `*_test.go`）」作为上下文，被 `.gitignore` 忽略的本地文件不会进入；`IMAGE_REPO` / `IMAGE_TAG` / `PLATFORMS` / `PUSH` / `VERIFY` / `GOPROXY`；构建后 `--read-only --cap-drop ALL --security-opt no-new-privileges` 运行 `version` 并检查运行用户 |
| 新增 | `.dockerignore` | 以仓库根目录为上下文直接构建时排除无关内容与密钥文件 |
| 新增 | `apps/iotctl/go.mod`、`go.sum` | 新模块，`replace` 指向 `../../pkg`、`../../api` |
| 新增 | `apps/iotctl/cmd/iotctl/main.go` | 入口：信号处理、`time/tzdata`（GO-83） |
| 新增 | `apps/iotctl/internal/cli/*.go` | cobra 命令树（`version`、`kek`、`jwt`、`ca`、`tdengine`、`seed`、`health`、`migrate`），外部依赖经 `Deps` 注入 |
| 新增 | `apps/iotctl/internal/config` | iotctl 配置（pkg/conf，`IOT_IOTCTL_` 前缀，`env=prod` 时密钥检查） |
| 新增 | `apps/iotctl/internal/fsutil` | 秘密文件原子写入（0600 / 目录 0700）、默认拒绝覆盖（硬链接落盘，无竞态） |
| 新增 | `apps/iotctl/internal/kek` | 本地 KEK 文件（`kek.keys` + `kek.primary`）的初始化 / 轮换 / 退役，Transit 的 EnsureKey / Rotate |
| 新增 | `apps/iotctl/internal/jwtkeys` | Ed25519 签名密钥目录、清单、JWKS，两阶段轮换与退役，用 `authn.NewKeySetFromConfig` 校验 |
| 新增 | `apps/iotctl/internal/pki` | 平台根 CA / 中间 CA 的初始化、轮换（含交叉证书）、退役（根 CA 仍签发着未退役的 CA 时拒绝）、Rewrap 与 Verify（含 `ca-chain.pem` 与清单一致性、内存临时终端证书的真实链验证）；根 CA 与交叉证书不设 pathlen；操作失败时回滚本次写出的文件；私钥经 `crypto.Envelope` 加密，wrapped DEK 存 `dek-store.json` |
| 新增 | `apps/iotctl/internal/tdinit` | TDengine 版本化库计划 v1、profile、Apply / Status / Diff |
| 新增 | `apps/iotctl/internal/seed` | 种子步骤框架：注册、依赖拓扑排序、only / skip、顺序执行 |
| 新增 | `apps/iotctl/internal/healthcheck` | 服务 / HTTP / PostgreSQL / Valkey / NATS / TDengine 探测（复用 pkg 的 Checker），`--wait` 轮询 |
| 新增 | `apps/iotctl/internal/migrate` | 透传到服务二进制 `migrate` 子命令（服务名白名单、绝对路径） |
| 新增 | `apps/iotctl/**/*_test.go` | 单元测试；集成测试 `tdinit_integration_test.go`（TDengine）、`healthcheck_integration_test.go`（PostgreSQL / Valkey / NATS / TDengine）、`cli/transit_integration_test.go`（OpenBao Transit 全流程） |
| 新增 | `configs/iotctl/dev.yaml` | 本地开发配置（不含口令） |
| 新增 | `test/e2e/doc.go`、`env_test.go`、`smoke_test.go` | e2e 骨架与 compose 依赖健康冒烟用例（14 个服务库 `<svc>_app` 登录、Valkey、NATS JetStream、TDengine `iot_reader`、ZLMediaKit API、S3 与可观测性就绪端点） |
| 新增 | `docs/ops/iotctl.md`、`docs/ops/container-images.md` | 运维文档（含 Mermaid 图） |
| 修改 | `go.work` | 加入 `./apps/iotctl` |
| 修改 | `Makefile` | `docker` 传入版本信息；新增 `iotctl`、`seed`、`e2e` 目标 |
| 修改 | `.github/workflows/ci.yml` | build job 增加 `make docker` |
| 修改 | `test/go.mod`、`test/go.sum` | e2e 引用 pkg/db、pkg/cache、pkg/mq 带来的 indirect 依赖（`make tidy`） |
| 修改 | `README.md`、`CONTRIBUTING.md`、`docs/standards/testing.md`、`docs/ops/local-environment.md` | 命令现状与镜像构建说明同步 |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加条目 |

**依赖**：没有新增第三方依赖。iotctl 直接依赖的 `github.com/spf13/cobra` v1.10.2（Apache-2.0）、`github.com/stretchr/testify` v1.12.1（MIT）、`github.com/testcontainers/testcontainers-go` v0.45.0（MIT）均已在 `pkg` 模块中使用，版本与之一致。镜像：`golang:1.27.3-alpine3.24`（index digest `sha256:fa3d5968…`）与 `gcr.io/distroless/static-debian13:nonroot`（index digest `sha256:25ac8f0c…`）均为 2026-11-08 用 `docker buildx imagetools inspect` 实际查询的当前版本。

**archcheck**：依赖矩阵中 `apps/*`（`allinone` 以外）允许 `api`、`pkg`、`protocol`、`sdk/*`，与 AGENTS.md §3.1 一致，`apps/iotctl` 只依赖 `pkg`、`api`，无需修改 archcheck；`make lint-arch` 通过。

### 2.2 与计划的偏差

1. **`kek` 本地文件格式**：计划中只写了「生成 kek.keys 与 kek.primary」；实现时确认 `pkg/conf` 的 `*_FILE` 会去掉末尾换行，两个文件可直接经 `IOT_<SVC>_KMS__LOCAL__KEYS_FILE` / `__PRIMARY_FILE` 注入，与服务配置完全一致。副作用是 `kek init` 之前不能设置这两个变量（配置加载会读取文件），已写入文档的注意事项与排障表。
2. **`ca rotate` 校验证书指纹**：初版只在 `verify` 中比对清单指纹；测试发现替换根证书文件后 `rotate intermediate` 仍会用被替换的证书签发，因此 `loadActive` 也校验指纹与私钥 / 证书公钥匹配。
3. **`seed.Env` 增加 `Config`**：计划中的 Env 只有输出与 dry-run；为了让后续步骤取得服务地址，`seed run` 加载配置并放入 Env。
4. **CI**：计划只写「CI build job 增加 iotctl 镜像构建验证」，实际为 `make docker`（构建全部可构建模块），服务落地后自动覆盖。
5. **只读校验放在构建脚本内**：`VERIFY=1`（默认）时脚本在构建后运行镜像，而不是另设 make 目标，`make docker` 本身即包含「实际构建并运行 version」的验证。
6. **审查后修正（根 CA 路径长度）**：初版根 CA 与交叉证书带 `pathlen=1`。根轮换后只信任旧根的设备要构建「终端证书 → 中间 CA → 交叉证书 → 旧根」，旧根之下有两张非自签发 CA，超出 pathlen=1，经交叉证书的**终端证书**全部验证失败（Go：`x509: too many intermediates for path length constraint`；OpenSSL：`path length constraint exceeded`）。初版测试与手工 openssl 校验都只验证了中间 CA，没有验证真实终端证书，因此未发现。现根 CA 与交叉证书不设 pathlen（签发终端证书的约束由中间 CA 的 pathlen 0 保证），测试改为由新中间 CA 签发真实终端证书，分别只用旧根 + 交叉证书、只用新根验证，并覆盖连续两次根轮换；`ca verify` 新增内存临时终端证书探针，并对带 pathlen 的根 CA 给出警告。尚无任何已签发的生产 CA，无需迁移。
7. **审查后修正（其他）**：
   - `ca verify` 读取并校验 `ca-chain.pem` 本身（恰为当前中间 CA + 其签发者两张、指纹与清单一致、可验证到信任库），而不是只校验清单中的中间 CA 证书文件。
   - `ca retire` 增加顺序保护：根 CA 仍签发着未退役的 CA 时拒绝，提示先退役旧中间 CA；文档写明退役顺序。
   - `ca init` / `ca rotate` 失败时回滚本次写出的证书与 sealed 私钥（sealed 内容改为由 session 统一写出并登记）；提交阶段写清单失败时恢复 `ca-chain.pem` / `trust-bundle.pem` 的原内容；同一代数可以直接重试。`fsutil.WriteFile` 的「已存在」错误不再附带 `--force` 提示（ca 子命令没有该标志），由调用方给出各自的提示。
   - `jwt init --force` 在新清单写出后删除目录中其余的 `jwt-*.key` / `jwt-*.pub`（按文件名约定匹配，旧清单损坏时同样有效）。
   - `kek retire` 新增 `--pki-dir`（可重复，检查 `dek-store.json` 中没有仍由该版本包裹的 DEK）与 `--yes`（人工确认），两者都未给出时拒绝执行。
   - `health` 的 HTTP 探测错误不再回显完整 URL：去掉 userinfo、查询串与片段，并剥掉 `*url.Error` 外层（其消息会带出原始 URL）；无法解析的 URL 只显示占位符。
   - `scripts/docker-build.sh` 的构建上下文改为 `git ls-files` 清单，被忽略的本地文件（`.env`、`*.local.yaml`、`*.key` 等）不再进入 BuildKit；脚本要求在 git 工作区中执行。
   - 文档写明 `iotctl migrate` 只适用于本地 / 裸机部署，容器与 K8s 中直接运行服务镜像的 `migrate` 子命令（镜像中只有各自的 `/usr/local/bin/app`）；配置示例的 `bin_dir` 改为裸机路径。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make ci` | 通过：lint（golangci-lint 全模块 0 告警、buf、archcheck、actionlint）、docs-lint（markdownlint、Mermaid 渲染、改动记录命名）、`-race` 单测、脚本自测、cover-check（pkg 96.05%）、cover-diff（变更行 89.80%，2359/2627，基线 main）、gitleaks；审查修正后重新执行，结果同上 |
| `cd apps/iotctl && go test -race -count=1 -tags integration ./...` | 通过：TDengine 3.4.3.9 上执行完整 dev 计划，7 个库参数与计划一致（验证了 `keep` / `duration` 的分钟换算）、重复执行幂等、参数不一致时只报告差异；PostgreSQL / Valkey / NATS / TDengine 健康检查（错误口令报告 DOWN）；OpenBao 2.7.2 Transit 上 `kek init`（幂等）→ `ca init` → `kek rotate` → `kek rewrap`（1 → 0）→ `ca rotate intermediate` → `ca verify`，换用另一把 Transit 密钥时 verify 失败；审查修正后重新执行全部通过 |
| 单元测试覆盖率（apps/iotctl，审查修正后） | cli 91.9%、config 100%、fsutil 81.2%、healthcheck 92.1%、jwtkeys 86.9%、kek 96.2%、migrate 95.6%、pki 84.1%、seed 100%、tdinit 100% |
| `make docker SVC=iotctl` | 通过：上下文只含 `api`、`apps/iotctl`、`pkg`；镜像约 60 MB，`User=65532:65532`，OCI 标签齐全；`docker run --read-only --cap-drop ALL --security-opt no-new-privileges iot-platform/iotctl:<版本> version` 输出 `iotctl dc7c5c6-dirty (commit dc7c5c6, …, go1.27.3)` |
| `make docker SVC=iotctl`（审查修正后，上下文改为 `git ls-files` 清单） | 通过：只读运行 `version` 输出 `iotctl cb0da67-dirty (…, go1.27.3)`；在 `apps/iotctl` 下临时放置 `.env`、`dev.local.yaml` 与一个未跟踪的普通文件，上下文清单（178 个文件）不含前两者、含后者、不含 `*_test.go`；验证后删除临时文件与该镜像标签 |
| `docker build -f deploy/docker/Dockerfile --build-arg SVC=apps/iotctl .` | 通过（以仓库根目录为上下文的直接构建路径） |
| 本地全栈（独立 compose 项目 `iot-g-docker-iotctl`，宿主端口整体 +20000，避免与其他任务冲突） | `make up` 全部 healthy；`make seed` 两次均成功（第一次建 7 个库，第二次全部「一致」）；`make e2e`：`TestSmokeDependencies` 全部子用例通过（14 个服务库、Valkey、NATS JetStream、TDengine、ZLMediaKit、S3、Prometheus、Alertmanager、Loki、Tempo、Grafana）；错误口令时用例失败；容器内 iotctl（`--network host --read-only`）执行 `tdengine status` 正常；`iotctl health` 对 PostgreSQL / Valkey / NATS / TDengine 与 HTTP 目标全部 UP。验证后 `make clean-data CONFIRM=1` 删除该项目的容器、数据卷与网络，并删除临时 `.env` |
| 手工冒烟（初版） | `kek init` → `ca init` → `ca rotate root` → `ca rotate intermediate` → `kek rotate` → `kek rewrap` → `ca verify` 全部 ok；秘密文件权限 0600，stdout 不含密钥。**更正**：当时的 openssl 校验只验证了中间 CA 证书（`intermediate-ca-g3.crt`），没有验证真实终端证书，「只信任旧根 + 交叉证书」的结论不成立（见 2.2 第 6 项） |
| 根轮换终端证书链（审查修正后） | 单元测试由新中间 CA 签发真实终端证书：只用旧根 + 交叉证书、只用新根均验证通过，连续两次根轮换后只信任 G1 / G2 / G3 任一根均通过；临时导出 PEM 用 OpenSSL 3.6.2 交叉核对：`openssl verify -CAfile root-ca-g1.crt -untrusted <中间 CA G3 + 两张交叉证书> leaf.crt`、只信任 G2、`-CAfile trust-bundle.pem -untrusted ca-chain.pem` 均为 OK；同样步骤把根 CA 改回 pathlen=1 时 OpenSSL 报 `path length constraint exceeded`、Go 报 `too many intermediates for path length constraint`，确认修正有效 |
| 手工冒烟（审查修正后） | `kek init` → `ca init` → `ca rotate root` → `ca rotate intermediate` → `kek rotate` → `kek retire --pki-dir`（未 Rewrap，拒绝）→ `kek rewrap` → `kek retire --pki-dir`（通过）→ `ca verify` 全部 ok（含 `ca-chain.pem` 一致性与「只信任 root G1」终端证书探针）→ 先退役旧根被拒绝并提示先退役 intermediate G1 |
| `./scripts/check-change-record.sh --staged`、commitlint | 通过 |

### 2.4 遗留问题与后续事项

1. **示例服务**（P0 验收任务）：用 app 骨架运行并接入 compose 可观测栈，届时 `make docker` 与 compose `demo` profile 一并使用本 Dockerfile。
2. **release 工作流的镜像 job**：多架构构建推送（`PLATFORMS=linux/amd64,linux/arm64 PUSH=1 make docker`）、cosign 镜像签名与 SBOM 需要镜像仓库地址与凭据，待仓库所有者确定后在 `release.yml` 补齐。
3. **iotctl 后续子命令**（不在本次规格内）：PostgreSQL 库、角色与默认权限初始化（PG-04，生产替代 initdb 脚本）；NATS stream 的创建与更新（MQ-11，配合 `deploy/nats/` 的 stream 清单）；TDengine 业务账号（TD-52，生产替代 tdengine-init）；`outbox.Requeue` 运维入口（0009 遗留）。
4. **各服务 DEK 的 Rewrap 与字段重加密**（SEC-23、PG-66）：服务的 DEKStore 落地后，由服务维护任务或 iotctl 新子命令调用 `Envelope.RewrapDEKs` / `Reencrypt`；本次 `kek rewrap` 只处理平台 CA 密钥库，`kek retire --pki-dir` 也只能检查平台 CA 的 `dek-store.json`，服务库中的 DEK 需人工确认后加 `--yes`；届时补充对服务 DEKStore 的检查。
5. **pki 服务导入平台 CA**：pki 服务落地时实现 sealed 文件（`iot-sealed-key-v1`）与 `dek-store.json` 的导入，私钥重新以 pki 自己的 DEKStore 加密落库。
6. **种子步骤**：P1 起注册平台租户、超级管理员、演示产品与设备等步骤（`cli.defaultSeedSteps`）。
7. **e2e 场景**：P1 起按设计文档 §11 补充业务场景，并接入 CI 的夜间任务。
