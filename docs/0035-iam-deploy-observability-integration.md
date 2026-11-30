# 0035 P1 iam T7：部署接入、可观测资产与集成场景

| 项目 | 内容 |
|---|---|
| 编号 | 0035 |
| 日期 | 2026-11-30 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [iam 设计文档](design/iam.md) §10、§11、§13、§14、§15、§17、§18、§19（T7）、附录 A（N-5、N-6、N-14）；[messaging-nats](standards/messaging-nats.md) §13；[observability](standards/observability.md) §2.3、§6；[0028](0028-iam-skeleton-schema-shared-ports.md)～[0034](0034-iam-audit-and-dek-rewrap.md) 交给 T7 的事项 |

## 一、计划

### 1.1 背景与目标

T1～T6 已完成 iam 全部业务能力，但 iam 还不能在本地全栈中运行：compose 里没有 iam，NATS 中没有 DOMAIN / AUDIT / DLQ stream（iam 启动时会校验并失败），Valkey 没有 iam 用户，也没有看板、告警、SLO、runbook 和服务级集成场景。T7 补齐这些交付物，使 `make up` 拉起可用的 iam，并满足 DoD 中可观测与运维相关的条目。

### 1.2 范围

- 做：
  - **iotctl**：新增 `iotctl nats init`（按 `pkg/mq` 定义幂等创建 DOMAIN、AUDIT、DLQ 和 leader 租约 bucket `iot_leader`）与 `iotctl nats status`（只校验）；新增 `iotctl jwt keypair`，按显式的小写 kid 生成一对 Ed25519 密钥文件（用于 iam 用户令牌签名密钥与各服务内部令牌密钥的本地生成；iotctl 只写文件，不持有、不使用私钥）；`configs/iotctl/dev.yaml` 增加 nats 段、iam 健康检查与迁移。
  - **compose**：一次性服务 `nats-init`（iotctl 镜像）、`iam-migrate`、`iam-bootstrap`、`iam-seed`（只供 `make seed`），常驻服务 `iam`（demo profile）；iam 的 secret 文件；`.env.example` 的 iam 段（宿主端口、Valkey / NATS 口令、bootstrap / seed 口令、HMAC 类密钥、KEK）。
  - **Makefile**：`make env` 生成 iam 的 secret 文件与本地密钥对；`make up` 保证建流与迁移、引导先于 iam 启动；`make seed` 增加 `iam seed demo`；`make e2e` 的就绪检查加入 iam `/readyz`；`DEMO_IMAGES` 增加 iam、iotctl。
  - **NATS 授权**：`deploy/nats/nats-server.conf` 中 iam、apigw 改用独立口令与 messaging-nats §13 的最小权限（含 JetStream API、`iam-audit` 拉取与 ack、leader KV 的 5 个键、core 订阅）；修正文档中 stream 定义位置与 leader KV 授权写法。
  - **Valkey ACL**：`deploy/valkey/start.sh` 新增 iam 用户（`~iot:iam:* ~iot:rl:iam:*`）。
  - **内部令牌密钥与 kid 策略**：本地为 apigw、product、device、pki、data 各生成一对内部令牌密钥，iam 只登记公钥及「服务名 + 主体类型」策略；kid 一律小写字母数字。
  - **配置**：`configs/iam.yaml`（不含口令）；`conf.DevSecretFingerprints` 登记 `.env.example` 中固定开发值的 SHA-256；`conf` 的 `Leader` 注释补列 `access-key-cleanup.iam`。
  - **可观测**：Prometheus 的 iam DNS SD 抓取任务；看板 `iot-iam.json`；`iam.rules.yaml`（设计 §15 的 13 条告警 + `IotIamValkeyFallback` + 4 个 SLI 的手写多窗口燃烧率告警）；Sloth 规格 `slo/iam.yaml`；Alertmanager 安全值班路由（`team="security"`）；`observability.md` 登记 iam 业务指标。
  - **业务 span**：iam gRPC 拦截器按 `iam.<Method>` 建 span、带 `iot.tenant_id`，预期内失败不标 Error；leader 后台任务各建一个 span。
  - **指标补充**：新增 `iot_iam_password_hash_max_concurrency`（Gauge），供 `IotIamPasswordHashSaturation` 计算并发占用率。
  - **runbook**：每条告警一份，另加首次引导、break-glass 解锁、平台租户白名单误配恢复、密钥轮换、SK 泄露处置、padm 操作复核。
  - **集成场景**：`test/integration/iam` 进程内启动 iam，走通 bootstrap → 建租户 → 管理员登录 → 部门 / 角色 / 用户 → 数据范围 → AK/SK 解析 → 审计可查。
  - **文档**：`local-environment.md`、`iotctl.md`、`messaging-nats.md`、`observability.md`、设计文档 §11 / §15 中与实现不一致之处。
- 不做：
  - Helm Chart（N-15，P5）；Sloth 生成工具链（N-6，P5，本次手写等价告警）。
  - `test/e2e/iam_test.go` 与 iam 的 REST e2e（N-14，随 apigw）。
  - 其他服务（apigw、product 等）的 NATS / Valkey 接入实现；本次只登记 apigw 的授权模板与各服务的内部令牌公钥。
  - `pkg/mq` 消费 span 补 `iot.tenant_id`（pkg 范围，登记为遗留）。
  - `user_service.proto` 的注释同步、`UnlockByUsername` 双条审计合并（继续顺延）。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant M as make up
  participant I as 基础设施（PG / Valkey / NATS）
  participant N as nats-init（iotctl）
  participant G as iam-migrate
  participant B as iam-bootstrap
  participant S as iam serve
  M->>I: 启动并等待 healthy
  M->>N: iotctl nats init：DOMAIN / AUDIT / DLQ + iot_leader
  M->>G: iam migrate up（iam_migrator）
  M->>B: iam bootstrap（平台租户已存在则直接成功）
  M->>S: 启动并等待 /readyz（VerifyStreams 通过）
```

1. **建流的唯一定义源**是 `pkg/mq` 的 `DomainStream` / `AuditStream` / `DLQStream`；`iotctl nats init` 只允许按环境调整副本数，不覆盖 iam `VerifyStreams` 比对的字段。leader bucket 由部署预建，服务收紧授权后不再需要建流权限。
2. **密钥材料**：PEM 不能放进 `.env`、私钥不得提交，因此由 `make env` 调用 `iotctl jwt keypair` 在已忽略的 `deploy/compose/data/secrets/` 下按需生成（已存在则跳过）。kid 固定为小写（`iamdev1`、`apigwdev1`、`productdev1`、`devicedev1`、`pkidev1`、`datadev1`），可直接用于 `IOT_IAM_..._FILE` 环境变量。随机生成的密钥不登记指纹；`.env.example` 中固定的开发值全部登记。
3. **NATS**：iam、apigw 改用独立口令（`IOT_NATS_IAM_PASSWORD`、`IOT_NATS_APIGW_PASSWORD`），权限按 messaging-nats §13，leader KV 逐键授权（`$KV.iot_leader.<用途>.iam`）。其他服务继续使用共享口令，待各自任务收紧。
4. **span**：在 `grpcx.NewServer` 的额外选项中挂 unary 拦截器（最内层，principal 已注入）；span 名取 RPC 方法名；`InvalidArgument`、`NotFound`、`AlreadyExists`、`FailedPrecondition`、`Unauthenticated`、`PermissionDenied`、`Aborted`、`OutOfRange`、`ResourceExhausted`、`Canceled` 只记 `rpc.grpc.status_code` 与 `iot.reason`，其余记 Error。Login / ChangeExpiredPassword 在解析出租户后补 `iot.tenant_id`。审计消费沿用 `pkg/mq` 逐条 process span（以生产方为父），设计 §15 的「按批建 span」改为与 §6.7 一致。
5. **告警**：outbox 与 consumer 积压用 `max by`（非 leader 置 0、各副本上报同值）；平台登录类告警带 `team: security`，Alertmanager 先于 info 黑洞路由到安全值班。SLO 以 gRPC 指标计算：可用性的错误码为 `Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded`，延迟用 `le="0.5"`（登录）与 `le="0.05"`（内部 RPC）。
6. **集成场景**在 `test` 模块中经 `services/iam/server` 的公开入口启动 iam，bootstrap 通过 `server.Commands()` 加临时配置文件执行；padm 与 apigw 令牌由测试签发。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam：新增 tracing 拦截器、后台任务 span、`password_hash_max_concurrency` 指标、开发密钥指纹；iotctl：新增 `nats`、`jwt keypair` 子命令 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无；部署侧预建 DOMAIN / AUDIT / DLQ 与 `iot_leader` |
| 配置 / 部署 | compose、`.env.example`、Makefile、NATS / Valkey 授权、Prometheus / Alertmanager、`configs/iam.yaml`、`configs/iotctl/dev.yaml` |

### 1.5 风险与回滚

| 风险 | 应对 |
|---|---|
| 收紧 NATS 权限后 iam 缺少某个 JetStream API 权限而启动或消费失败 | `make up` 实测 iam 就绪、审计落库、outbox 发布；smoke 验证越权发布被拒 |
| `.env` 新增变量导致已有本地环境 `make env` 报缺失 | 沿用现有检查，提示按 `.env.example` 补充，在 local-environment.md 说明 |
| 已有本地 NATS 中 leader bucket 由服务创建、参数不同 | `iotctl nats init` 对已存在的 bucket 只校验 TTL 等关键参数，不一致时报错并给出处置 |
| 规则文件没有 promtool 门禁 | 用 Prometheus 容器内的 promtool 校验规则并加载到本地 Prometheus |

回滚：回退本次提交即可；不涉及数据迁移。

### 1.6 验证方式

- `make ci`（lint、docs-lint、单测与覆盖率门禁）。
- `make test-integration`：新增的 `test/integration/iam` 场景与 iam 模块内集成测试。
- 本地全栈：`make up` 后 iam 就绪、`make smoke`、`make seed`、`make e2e` 就绪检查；Prometheus 抓到 iam、规则加载无错误；`promtool check rules`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `apps/iotctl/internal/natsinit/*`、`apps/iotctl/internal/cli/nats{,_test}.go` | `iotctl nats init / status`：按 `pkg/mq` 定义建 DOMAIN / AUDIT / DLQ，并经 `leader.EnsureBucket` 预建 `iot_leader`；status 只校验 |
| 新增 | `apps/iotctl/internal/jwtkeys/keypair{,_test}.go` | `iotctl jwt keypair --dir --kid [--force]`：按小写 kid 生成 Ed25519 密钥对；先写临时文件再提交，写入失败不动已有密钥对 |
| 修改 | `apps/iotctl/internal/{cli/jwt.go,cli/root.go,config/*,fsutil/fsutil.go,jwtkeys/jwtkeys.go}`、`apps/iotctl/go.mod` | 命令注册、`ConnectNATS` 注入点、`nats` 配置段；`fsutil` 拆出 `StageFile` / `Commit`；`nats.go` 改为直接依赖 |
| 修改 | `pkg/leader/leader{,_test}.go` | 导出 `EnsureBucket` / `VerifyBucket`，`leader.New` 复用 |
| 修改 | `pkg/mq/consumer.go`，新增 `pkg/mq/consumer_dlq_metrics_test.go` | 注册消费者时把 DLQ 的固定原因预置为 0，使「增长」类告警能发现首个事件 |
| 新增 | `services/iam/server/tracing{,_test}.go`、`services/iam/internal/biz/auth_trace_test.go` | gRPC 拦截器按 `iam.<RPC 方法名>` 建 span（`iot.tenant_id`、`iot.reason`、`rpc.grpc.status_code`，预期内失败不标 Error）；后台任务 `iam.CatalogSync` / `iam.SessionCleanup` / `iam.AccessKeyCleanup` |
| 修改 | `services/iam/server/{wire.go,components.go,register_session.go,register_app.go,infra.go,authorizer.go}` 及相关测试 | 挂载拦截器与后台任务 span；partman 改为只在当选期间运行且当选后立即维护一次（`leaderScoped`）；选主器带 `leader.WithMetrics`；内部调用拒绝计数按调用方 × 方法预置为 0 |
| 修改 | `services/iam/internal/biz/{auth.go,auth_refresh.go}` | 匿名的登录、过期改密、刷新在解析出租户后为 span 补 `iot.tenant_id` |
| 修改 | `services/iam/internal/data/{metrics.go,password.go}` 及测试，新增 `metrics_test.go` | 新增 `iot_iam_password_hash_max_concurrency`；登录、AK 解析、审计冲突的告警序列预置为 0；孤儿 DEK 指标说明 |
| 修改 | `services/iam/conf/conf{,_test}.go`、`services/iam/go.mod` | `DevSecretFingerprints` 登记 `.env.example` 中 iam 用到的全部固定开发值（测试读取 `.env.example` 校验指纹一致）；`Leader` 注释补 `access-key-cleanup.iam`；otel 三个包改为直接依赖 |
| 新增 | `configs/iam.yaml` | 本地配置（不含口令、不含平台连接），内部令牌 kid 策略：apigw 为 user / app / service，product / device / pki / data 只允许 service |
| 修改 | `deploy/compose/docker-compose.yaml`、`deploy/compose/.env.example` | `nats-init`、`iam-migrate`、`iam-bootstrap`、`iam`（demo）、`iam-seed` 与 `iam-dek-rewrap`（tools，平台连接只注入后者）；iam secret；宿主端口 18081 / 19001 / 19091；iam、apigw 的 NATS 口令与 iam 的 Valkey 口令 |
| 修改 | `Makefile` | `env` 生成 iam secret 与 6 对本地密钥；`DEMO_IMAGES` 加 iam、iotctl；`seed` 执行 `iam seed demo`；`e2e` 就绪检查加 iam；测试的 `TMPDIR` 不再传给前置目标 |
| 修改 | `deploy/nats/nats-server.conf` | iam、apigw 改用独立口令与 messaging-nats §13 的最小权限，leader KV 逐键授权 |
| 修改 | `deploy/valkey/start.sh`、`deploy/compose/smoke.sh` | iam ACL 用户；smoke 增加 iam 的 Valkey ACL 与 NATS 越权发布检查 |
| 新增 | `.gitleaks.toml` | 沿用默认规则，排除已被 git 忽略的本地生成目录（`deploy/compose/data/` 等） |
| 修改 | `deploy/observability/prometheus/prometheus.yaml`、`deploy/observability/alertmanager/alertmanager.yaml` | iam 的 DNS SD 抓取任务；`team="security"` 安全值班路由（先于 info 黑洞）；抑制规则拆为按实例与按告警名两条 |
| 新增 | `deploy/observability/prometheus/rules/iam.rules.yaml`、`rules/tests/iam.rules.test.yaml`、`deploy/observability/slo/iam.yaml`、`deploy/observability/grafana/dashboards/iot-iam.json` | 19 条告警（含 4 个 SLO 燃烧率告警）与记录规则、promtool 单元测试、Sloth 规格、看板 |
| 新增 | `docs/ops/runbooks/iam/**` | 索引、19 条告警各一份 runbook、6 份运维手册 |
| 新增 | `test/integration/iam/*`；修改 `test/go.mod`、`test/go.sum` | 服务级集成场景 |
| 修改 | `docs/design/iam.md`、`docs/standards/{observability,messaging-nats}.md`、`docs/ops/{local-environment,iotctl}.md`、`configs/iotctl/dev.yaml` | 与实现同步（见 2.2） |

### 2.2 与计划的偏差

1. **启动顺序**：没有分阶段执行 `compose_up`，改为 `iam` 以 `service_completed_successfully` 依赖 `nats-init`、`iam-bootstrap`（后者依赖 `iam-migrate`）。实测 `up --wait` 会按依赖跑完一次性服务再启动常驻服务，失败时整体非零退出。
2. **业务 span 的范围**：只为 iam 自有的三个 leader 后台任务建 span；partman 与 outbox relay 的循环在 pkg 中，不建业务 span（设计 §15 同步）。审计消费沿用 `pkg/mq` 逐条 process span，设计 §15 中「按批建 span」的表述已改为与 §6.7 一致。
3. **SLO 告警**：手写规则采用 Sloth 默认（google-30d）的四组窗口：critical 为 1h / 5m 超过 14.4 倍或 6h / 30m 超过 6 倍，warning 为 1d / 2h 超过 3 倍或 3d / 6h 超过 1 倍。设计原写的两组窗口已同步修改。手写仍偏离 OBS-81，引入 Sloth 工具链后改为生成（N-6）。
4. **新增告警 `IotIamPartmanStalled`**：分区维护停止或从未成功时，`iot_db_partman_future_partitions` 不会更新，`IotIamPartitionShortage` 无法发现，因此按 `iot_db_partman_runs_total{result="ok"}` 的增长另设告警（`for: 2h`，避开首次部署时只运行过一次的窗口）。
5. **「增长」类告警**：iam 与 `pkg/mq` 在启动时把固定标签的序列预置为 0，告警只用 `increase(...) > 0`，不再需要「新序列」分支，也不会因抓取失败误报。新版 iam 与新规则须同时上线（或规则先上线），否则旧规则会把新出现的 0 值序列当作新事件。
6. **平台连接池**：`configs/iam.yaml` 与常驻 iam 不配置 `db_platform`，平台连接只注入 tools profile 的 `iam-dek-rewrap`，保证 serve 进程不持有绕过 RLS 的连接。
7. **集成阶段修复的 iam 代码问题**：选主器未带指标（`iot_leader_*` 缺失）；partman 在启动时尚未当选而跳过首次维护，最长约 1 小时没有分区指标。改为当选后立即维护一次。
8. **Alertmanager 抑制**：原规则按 `[service, instance]` 相等抑制，iam 的聚合告警没有 `instance`，任一 iam critical 会压住全部 iam warning（含安全告警）。拆为两条：带 `instance` 的 critical 按实例抑制，其余按 `[service, alertname]` 抑制。
9. **密钥轮换**：iam 用户令牌密钥改用 `iotctl jwt keypair` 生成新的小写 kid。`jwt rotate` 生成的 RFC 7638 kid 大小写混合，无法经环境变量注入 iam（设计 §14 同步）。
10. **iotctl 不配置 iam gRPC 地址**：iotctl 与 iam 的交集只有 `/readyz` 健康检查与 migrate 透传，不需要内部令牌。
11. **工作区外改动**：`pkg/leader`（导出 bucket 函数）、`pkg/mq`（DLQ 序列预置）、`.gitleaks.toml` 不在 §19 的 T7 文件清单内，都是交付所必需的最小改动。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `make ci` | 通过：lint（含 archcheck、tidy）、docs-lint、`-race` 单测、覆盖率门禁（pkg 96.27%、iam biz 98.26%）、gitleaks 无泄露 |
| `make test-integration` + `make cover-diff` | 通过：iam 模块装配集成测试（含 partman 当选即维护、选主指标断言）与 `test/integration/iam` 场景通过；合并集成覆盖率后变更行覆盖率 92.72%（344/371） |
| promtool（`prom/prometheus:v3.16.0`）`check rules` / `test rules` | 51 条规则通过；单元测试覆盖抓取失败、重启、首次事件、partman 首次部署与停止、4 倍与 15 倍燃烧率 |
| `make up`（全新环境与重复执行各一次） | `nats-init` → `iam-migrate` → `iam-bootstrap` 依次成功，iam healthy；重复执行时迁移与引导均为无操作 |
| `make smoke`、`make seed`（两次）、`make e2e` | 通过（smoke 21 项；seed 第二次为无操作；e2e 包含 iam `/readyz`） |
| 运行中 iam 实测 | 审计落库、outbox 发布、5 个选主键当选、partman 未来分区 3；Prometheus `job="iam"` up，`iot-iam` 组规则全部健康；Grafana 加载 `iot-iam` 看板；Alertmanager 安全路由与抑制用合成告警验证；iam 不再持有 `postgres-platform` 连接池 |
| NATS 授权实测 | iam 发布 `dom.device.x` 被拒，发布 `dom.iam.*` 成功；NATS 日志中没有 iam 的权限违规 |
| 独立评审 | 6 个方向共 20 条发现，经逐条核实确认 18 条，已全部修复 |

### 2.4 遗留问题与后续事项

| 对象 | 事项 |
|---|---|
| N-6（P5） | 引入 Sloth 工具链后由 `slo/iam.yaml` 生成燃烧率告警，删除 `iam.rules.yaml` 中的手写规则 |
| N-14（apigw） | `test/e2e/iam_test.go` 与 iam 的 REST e2e；在此之前 `platform-admin-review.md` 用 `iam_ro` 只读 SQL 代替 `AuditService` 的 REST 查询 |
| data-api | DLQ 重放尚未交付；runbook 要求在 14 天保留期内保留死信、不要手工发回 `audit.>` |
| pkg/mq | 消费 span 缺少 `iot.tenant_id` 属性（OBS-41） |
| pkg/crypto | 没有 KMS / Envelope 错误指标，看板只能间接观察 KMS（设计 §13 的检测手段为「Envelope 错误率」） |
| 其他服务 | NATS 仍共用 `IOT_NATS_SERVICE_PASSWORD` 与宽权限，各服务落地时按 messaging-nats §13 收紧；内部令牌私钥已在本地生成，由各服务接入时使用 |
| 本地环境 | `iotctl migrate iam` 读取的 `configs/iam.yaml` 使用容器内主机名，宿主机迁移由 compose 的 `iam-migrate` 负责 |
| 顺延 | `user_service.proto` 中「`ResetUserPassword` 不能重置自己」的注释；`UnlockByUsername` 在平台租户记两条审计 |
