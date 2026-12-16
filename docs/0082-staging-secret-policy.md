# 0082 在预发布和生产拒绝开发口令与密钥材料

| 项目 | 内容 |
|---|---|
| 编号 | 0082 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [L-16](0021-p0-completion-handoff.md)、[CFG-50 至 CFG-53](standards/configuration.md)、[SEC-05](standards/security.md) |

## 一、计划

### 1.1 背景与目标

补齐预发布环境的自动密钥检查和本地开发密钥指纹拦截，避免复用本地签名密钥、KEK 与开发 CA。

### 1.2 范围

按 P1 实际配置覆盖 pkg/conf、应用与服务、iotctl 和部署时注入的开发指纹，补配置示例、运维说明与测试。保持迁移及 KMS 等其他生产行为的语义。

### 1.3 方案要点

使用可选的严格检查接口保持 IsProd 语义，合并静态开发值和动态生成的指纹到 SecretPolicy.DenySHA256。保留非敏感错误信息。对导入的本地 CA 和本地随机签名材料增加可执行的拒绝策略。

- `make env` 累加本地开发材料的摘要，以 `*_FILE` 方式向同一镜像注入。按 PEM 解码后的 DER 和 KEK 解码后的密钥字节检查，避免换行、版本号和密钥环顺序变化影响判断。
- 补齐 NATS 连接串、TDengine 口令、验签公钥和 CA 信任文件等实际配置入口。IAM 初始口令、PKI 导入和签发前复用同一策略。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | P1 服务、pkg、iotctl |
| API / proto | 无业务接口变化 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 配置加载、构建或部署指纹登记及本地密钥准备 |

### 1.5 风险与回滚

先部署独立凭据，失败先核查指纹和配置，禁止通过在共享环境切回 dev 绕过。

### 1.6 验证方式

覆盖 dev/test/staging/prod、嵌套配置、真实格式的密钥和证书、非默认值、错误脱敏与边界。执行必要的集成回归和 make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0082-staging-secret-policy.md` | 本记录 |
| 新增 | `pkg/conf/fingerprints.go`、`pkg/conf/fingerprints_test.go` | 追加部署清单，校验 KEK、证书链和签名密钥。测试用例在运行时生成真实密钥 |
| 新增 | `deploy/compose/register-dev-secrets.sh`、`docs/ops/development-secret-policy.md` | 开发材料登记、部署清单同步与回滚说明 |
| 新增 | `scripts/register-dev-secrets-test.sh` | 本地登记脚本的重复执行、轮换保留和错误脱敏自测 |
| 修改 | `pkg/conf/{conf,secret,secret_test,dsn,dsn_internal_test}.go`、`pkg/app/config.go` | 预发布独立开启严格检查，嵌套配置统一收集环境与指纹，确保同名 `*_FILE` 优先 |
| 修改 | `pkg/authn/{jwks,keys,principal_keys}.go`、`pkg/cache/valkey.go`、`pkg/grpcx/client.go`、`pkg/mq/config.go`、`pkg/tdx/config.go` | 验签公钥、连接串列表、TLS 文件和 TDengine 口令标签 |
| 修改 | `pkg/crypto/{kms,transit,secret_test}.go` | 多版本 KEK、Transit 令牌文件与 CA 校验，地址格式报错不输出原文 |
| 修改 | `apps/iotctl/internal/cli/{cli_test,pg,tdengine}.go`、`apps/iotctl/internal/config/{config,config_test}.go`、`apps/iotctl/internal/healthcheck/healthcheck.go` | 运维命令、探测配置和环境矩阵测试 |
| 修改 | `services/{apigw,iam,device,product,pki}/conf/{conf,conf_test}.go` | 五个服务的实际配置入口、验签材料和分页轮换密钥检查 |
| 修改 | `services/iam/server/{cmd_bootstrap,cmd_bootstrap_test,cmd_bootstrap_integration_test}.go` | 初始化和演示口令纳入预发布检查，保留生产登录白名单策略 |
| 修改 | `services/pki/internal/data/{ca,crl,store,bundle_test}.go`、`services/pki/server/{import,wire,server,server_integration_test,storage_integration_test}.go` | 在导入、启动、签发、CRL 和历史材料重包裹前检查根和中间 CA |
| 修改 | `Makefile`、`deploy/compose/docker-compose.yaml` | 本地登记材料并向服务和运维作业挂载只读摘要清单 |
| 修改 | `docs/standards/{configuration,security}.md`、`docs/ops/iotctl.md` | 更新 CFG-50、SEC-05、部署示例和运维命令说明 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按 CFG-01 选择运行时注入清单，所有环境复用同一镜像。核对配置时发现同名明文变量可能因枚举顺序覆盖 `*_FILE`，一并按 CFG-05 修复。为避免连接串中口令优先级与驱动不一致，预发布和生产环境一并拒绝重复指定口令的 URL 和 libpq 配置。未变更迁移、KMS 提供方限制或副本默认值，未引入新依赖。合并 0081 时补齐 pki-pg-init、pki-migrate、pki-ca-init、pki 四个进程的清单。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make env`、`bin/iotctl kek init`、`bin/iotctl ca init`、`cmp`、`openssl x509 -outform DER` | 在独立工作树生成材料。重复执行登记结果一致，根和中间 CA 的摘要均与 OpenSSL 一致 |
| `bin/iotctl tdengine init --dry-run` | 分别以 `staging` 和 `prod` 注入本地随机 KEK 和清单，均在连接前因 `kms.local.keys` 命中指纹而失败，错误不含密钥 |
| `docker compose --profile '*' --project-directory deploy/compose -f deploy/compose/docker-compose.yaml --env-file deploy/compose/.env config --format json` | 独立工作树核实 12 个服务和作业。合入 0081 后核实全部 16 个进程各有一份指纹清单挂载和对应的环境变量 |
| `go test ./pkg/{conf,crypto,authn,cache,mq,grpcx} ./services/{iam,device,apigw,pki,product}/conf ./apps/iotctl/internal/{config,cli}` | 通过。验证四种环境、嵌套配置、指纹累加、密钥轮换、错误脱敏和独立凭据放行 |
| `go test -race -count=1 -shuffle=on -coverprofile=tmp/conf.out ./pkg/conf`、`go test -run '^$' -fuzz='^FuzzDSNPassword$' -fuzztime=20s -parallel=2 ./pkg/conf` | 通过。配置包语句覆盖率 98.7%，连接串口令提取模糊测试最终执行 193,845 次 |
| `make test-scripts` | 通过。自动校验 PEM、KEK 和口令摘要，重复执行不变，轮换保留旧摘要，错误清单原样保留且不回显 |
| `cd services/pki && go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile=../../.cache/cover-integration/services_pki.out ./...` | 通过。开发根 CA 和中间 CA 各自阻止导入，数据库零写入。恢复带禁用 CA 的旧库时启动失败 |
| `cd services/iam && go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile=../../.cache/cover-integration/services_iam.out ./server -run 'Test(BootstrapCommand\|SeedDemoCommand)'` | 通过。预发布管理员引导、种子口令命中指纹均无写入，生产登录白名单策略保持生效 |
| `cd apps/iotctl && go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile=../../.cache/cover-integration/apps_iotctl.out ./internal/cli` | 通过。PostgreSQL 初始化及 OpenBao Transit 的预发布密钥轮换、CA 验证正常 |
| `make ci` | 通过。Go lint、模块边界、依赖整理、253 份 Markdown、305 张 Mermaid 图、全仓竞态测试与脚本自测全部通过。pkg 覆盖率 96.51%，protocol 98.89%，合并集成测试后变更行 98.37%（241/245）。gitleaks 未发现泄漏 |

合入 0081 后执行 `make env`、`make up`、`make seed`、`make smoke`，比对开发材料的 DER 摘要。14 份密钥文件新增开发标记，密钥与两份 CA 证书的 DER 均未变化。独立全栈完成 21 项冒烟和带清单核对的 `make e2e E2E_FLAGS='-json -p 1 -timeout 15m'`，两包 7 项全部执行。再次运行 `make ci` 和 `make test-integration`（单独指定覆盖目录）均通过。变更行覆盖率 99.17%（239/241）。

### 2.4 遗留问题与后续事项

清单不含明文，不入库。发布时需汇总各开发环境的清单并随 Secret 只读挂载，轮换后重新同步。未登记且不带开发标记的随机材料无法仅凭强度检查区分来源。已将指纹登记放在 0081 的本地 PKI 初始化之后。
