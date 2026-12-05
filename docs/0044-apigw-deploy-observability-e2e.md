# 0044 P1 apigw T6：部署接入、可观测资产与 e2e

| 项目 | 内容 |
|---|---|
| 编号 | 0044 |
| 日期 | 2026-12-05 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [apigw 设计文档](design/apigw.md) §7.1、§9、§10、§11、§12、§13、§14、§16、§17、§18（T6）、§19、附录 A（G-N-7）；[iam 设计文档](design/iam.md) §9.2、§11、附录 A（N-7、N-14）；ADR-0031、ADR-0032；[messaging-nats](standards/messaging-nats.md) §13；[observability](standards/observability.md) §2.3；前序 [0038](0038-pkg-apigw-prereq.md)（P-B）、[0039](0039-apigw-skeleton-gateway-auth.md)（T1）、[0040](0040-apigw-revocation-tenant-delegation.md)（T2）、[0041](0041-apigw-aksk.md)（T3）、[0042](0042-apigw-openapi-swagger-ui.md)（T5）、[0043](0043-apigw-ratelimit-idempotency.md)（T4）；[0035](0035-iam-deploy-observability-integration.md) §2.4（N-14、`platform-admin-review.md`） |

## 一、计划

### 1.1 背景与目标

T1～T5（0039～0043）已实现 apigw 的全部网关能力，但 apigw 还不能在本地全栈中运行：compose 里没有 apigw，Valkey 没有 apigw 用户，`configs/apigw.yaml` 不存在，NATS 授权仍保留 apigw 不再需要的 `$JS.API.STREAM.INFO.AUDIT` 与 `dom.iam.permission.changed` 订阅；也没有看板、告警、SLO、runbook、服务级集成场景和经 apigw 的 REST e2e（iam 遗留 N-14）。T6 按设计第 18 节 T6 行补齐这些交付物，使 `make up` 拉起可用的 apigw、iam 的北向 REST 全部经 apigw 访问，并满足 DoD 中部署、可观测与 e2e 相关的条目。

前序改动记录交给 T6 的事项（0039～0043 的 2.4 节）全部在本任务处理：

| 来源 | 事项 | 处理 |
|---|---|---|
| 0039 | `.env.example` 加入 `IOT_VALKEY_APIGW_PASSWORD=dev-valkey-apigw`（与 conf 登记的约定值一致） | 部署接入；`conf_test` 改为要求该变量存在 |
| 0039 | `configs/apigw.yaml` 与 compose 注入方式的加载用例、比较 iam 与 apigw 的 `user_token.ttl` | apigw `conf_test` |
| 0039、0040、0043 | observability.md 登记 apigw 指标（两个延迟 histogram 的桶说明与 `lagBucketsHelp` 一致） | 可观测资产 |
| 0040 | Valkey ACL 集成测试确认 `WAITAOF` 可用；deploy 中 Valkey 开启 AOF | `deploy/valkey/valkey.conf` 已开启 AOF（`appendonly yes`、`appendfsync everysec`）；smoke 以 apigw 用户执行 `WAITAOF`；`test/integration/apigw` 的 `TestValkeyACL` 与以 ACL 用户运行的服务级场景确认前缀隔离和 `WAITAOF` 可用 |
| 0040 | runbook 说明 `reset-epoch` 的输出与 `manual` 计数只在子命令输出中体现 | `iot-apigw-revocation-epoch-reset.md` |
| 0041 | `IotApigwAccessKeyResolveUnavailable`、`IotApigwAccessKeyResolveThrottled` 告警与 runbook；ACL 放行 `iot:nonce:apigw:*`、`iot:rl:apigw:*`；e2e 的 AK/SK 签名调用、轮换宽限与禁用后失效 | 可观测资产、部署接入、e2e |
| 0042 | `configs/apigw.yaml` 开启 `features.api_docs`；compose 与 e2e | 部署接入、e2e |
| 0043 | 本地 `idempotency.global_budget` 32 MiB；告警 `IotApigwIdempotencyRecordFailed`、`IotApigwIdempotencyQuotaExceeded`、`IotApigwRateLimitFallback` 与 runbook；ACL 放行 `iot:apigw:idem:*`（含在 `iot:apigw:*` 中）；e2e 的应用级限流 429 + `Retry-After` | 部署接入、可观测资产、e2e |
| 0043 | T3 / T4 集成测试中首个 AK/SK 调用在高负载下偶发 503（状态读触到 200ms 上限） | 测试阶段排查根因并修复（测试侧或代码侧按实际原因） |
| 0041 | `pkg/db` 的 `TestMaintainer` 在全仓并行负载下曾超时一次 | 不在本任务范围（与 apigw 无关），Gate 阶段如再出现则登记 |
| 0042 | GO-2026-6859（go1.27.4）、`vearutop/statigz` 维护状态 | 不在本任务范围（全仓 Go 版本升级另行处理） |

### 1.2 范围

- 做（文件归属以设计第 18 节 T6 行为准），分阶段实施：
  - **部署接入**：
    - compose 常驻服务 `apigw`（demo profile，只读根文件系统、`cap_drop: [ALL]`、`no-new-privileges`，依赖 Valkey、NATS、`nats-init` 与 iam healthy）及 secret（`nats_apigw_password`、`valkey_apigw_password`、内部令牌私钥 `apigwdev1.key`）；valkey 与 nats-box 注入 apigw 口令；
    - `.env.example`：`IOT_APIGW_HTTP_PORT=18082`、`IOT_APIGW_ADMIN_PORT=19092`、`IOT_VALKEY_APIGW_PASSWORD=dev-valkey-apigw`；
    - Makefile：`COMPOSE_SECRET_VARS` 加两项口令、`DEMO_IMAGES` 加 apigw、`make e2e` 加 `IOT_E2E_APIGW_URL` 等变量与 apigw `/readyz` 就绪检查；
    - Valkey ACL：用户 `apigw`（`~iot:apigw:* ~iot:rl:apigw:* ~iot:nonce:apigw:*` + `APP_CMDS`），确认本地 AOF 开启、`WAITAOF` 可用；
    - NATS 授权收紧：按设计第 9 节与 messaging-nats §13 删除 `$JS.API.STREAM.INFO.AUDIT` 与 `dom.iam.permission.changed` 订阅，保留 `audit.apigw.>`（代租户审计）；按 `pkg/mq` 与 nats.go 实际发出的 JetStream API 逐项核对（含 P-B 的 OnGap 查询与按起始序号创建 durable）；
    - `configs/apigw.yaml`（`features.api_docs: true`、`idempotency.global_budget` 32 MiB）；apigw `conf_test` 加载 `configs/apigw.yaml` 与 compose 注入方式、生产拒绝开发口令，并比较 iam 与 apigw 的 `user_token.ttl`；
    - `configs/iotctl/dev.yaml` 的 apigw 健康检查；`deploy/compose/smoke.sh` 的 apigw 检查（Valkey ACL、NATS 越权发布与订阅被拒）；
    - iam `internal.callers.apigw` 收紧为 `{PermResolveAccessKey, PermListTenantStates}`（G-N-7，只改设计列出的行）。
  - **可观测资产**：Prometheus 抓取任务；看板 `iot-apigw.json`；`apigw.rules.yaml`（第 14 节全部告警 + 两个 SLI 的手写多窗口燃烧率告警）与 promtool 单测；`IotInfraValkeyMemoryHigh`（`infra.rules.yaml`）及其 runbook，修正 `iot-infra-valkey-down.md`；Sloth 规格 `slo/apigw.yaml`；`docs/ops/runbooks/apigw/` 每条告警一份 runbook，另加内部令牌密钥轮换与状态表恢复手册（`reset-epoch`、删除单个用户的 uv 键、删除整个封禁哈希）；observability.md 第 2.3 节登记 apigw 指标。
  - **测试与文档**：`test/integration/apigw`（进程内真实 iam + apigw 的服务级场景）；`test/e2e/iam_test.go`（N-14）；`test/e2e/security/apigw_test.go`（经 apigw 的越权与伪造头黑盒用例）；排查并修复 T3 AK/SK 集成测试首次调用偶发 503 的根因；`local-environment.md`、`platform-admin-review.md`（改用 `AuditService` REST）；设计第 19 节与附录 A、iam.md N-7 / N-14 的状态同步。
- 不做：
  - Helm 模板（G-N-2，P5）；Sloth 生成工具链（与 iam N-6 相同，手写等价告警）；ZAP 扫描（G-N-4）；OpenAPI 3 转换（G-N-5）。
  - apigw 代码（`services/apigw/internal`、`server`）的功能变更：只在 T3 偶发 503 的根因落在代码侧时做最小修复。
  - 其他服务（product、device、pki）接入 apigw（G-N-1）。

### 1.3 方案要点

```mermaid
flowchart LR
  C["客户端（宿主 127.0.0.1:18082）"] --> G["apigw :8080"]
  G -->|"gRPC 转码 + 内部令牌"| I["iam :9000"]
  G -->|"JWKS"| IH["iam :8080"]
  G -->|"ACL 用户 apigw"| V["Valkey（AOF everysec）"]
  G -->|"用户 apigw"| N["NATS（DOMAIN / DLQ / audit.apigw.>）"]
  P["Prometheus"] -->|"DNS SD :9090"| G
  E["make e2e / smoke"] --> C
```

1. **部署顺序**（设计第 17 节）：NATS 授权与 Valkey ACL → iam 已登记 apigw 公钥（`configs/iam.yaml`，已完成）→ apigw。compose 中 apigw 依赖 iam healthy（JWKS 预热是就绪条件），`nats-init` 成功退出（DOMAIN、DLQ 已建）。启动期间 Valkey、NATS 不可用只延迟后台组件，不影响就绪。
2. **secret**：apigw 的口令与私钥全部经 `*_FILE` 注入；`apigwdev1.key` 已由 `make env` 随机生成，不登记指纹；`.env.example` 中两项固定口令的指纹已由 T1 登记，`conf_test` 双向比对。
3. **NATS 授权**按实际调用核对：`$JS.API.INFO`（连接检查）、`STREAM.INFO.DOMAIN` / `STREAM.INFO.DLQ`（`VerifyStreams` 与缺口判定）、两个 durable 的 `CONSUMER.INFO`（缺口查询）、`CONSUMER.CREATE.DOMAIN.<durable>`（多过滤条件时不带过滤 token，按起始序号创建走同一 subject）、`CONSUMER.MSG.NEXT`、`$JS.ACK.DOMAIN.<durable>.>`、`STREAM.MSG.GET.DOMAIN`（MAX_DELIVERIES 补转）、`dlq.apigw.>` 与 `audit.apigw.>` 发布；订阅 `_INBOX.>`、`dom.iam.app.changed`、两个 durable 的 MAX_DELIVERIES 通告。以 NATS 日志中没有 apigw 的权限违规为准。
4. **`user_token.ttl` 比较**：服务模块之间不能互相 import，apigw `conf_test` 以 `pkg/conf` 加载 `configs/iam.yaml` 的 `user_token` 段（底值为 iam `DefaultConfig` 同样使用的 `authn.DefaultUserTokenConfig()`），断言不大于 `configs/apigw.yaml` 加载后的 `user_token.ttl`。
5. **告警与 SLO**：按设计第 14 节与 iam 的写法手写多窗口燃烧率告警；每条告警、每个被引用的 `iot_apigw_*` 指标都有 promtool 单测覆盖。
6. **e2e 清理**：测试数据使用编码前缀 `e2e-` 的租户，结束时停用（iam Q5）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw 加入本地全栈；iam 的内部调用白名单收紧（apigw 只能调用 `ResolveAccessKey`、`ListTenantStates`） |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无；apigw 的 NATS 授权收紧（删除不再使用的两项） |
| 配置 / 部署 | 新增 `configs/apigw.yaml`；compose、`.env.example`（新增 3 个变量，已有本地 `.env` 需按 `make env` 的提示补充）、Makefile、Valkey ACL、NATS 授权、iotctl 健康检查、smoke；Prometheus、Grafana、告警规则、SLO、runbook |

### 1.5 风险与回滚

- 已有本地 `.env` 缺少新变量时 `make env` 报错并列出变量名：按提示从 `.env.example` 补充即可（local-environment.md 说明）。
- NATS 授权收紧可能漏掉实际需要的 API：以全新与重复 `make up` 后 NATS 日志中没有 apigw 的 `Permissions Violation` 为验收条件；回滚为恢复 `APIGW_PERMISSIONS`。
- iam 白名单收紧后 apigw 若调用了被移除的方法会得到 `PERMISSION_DENIED`：apigw 代码中没有 `ResolveRolePermissions` / `ExpandDepartments` 的调用（设计 §8.5），e2e 覆盖北向全部认证形态；回滚为恢复默认值一行。
- 全部改动只涉及部署与测试资产，回滚即回退本次提交。

### 1.6 验证方式

- 部署接入：`make env`、`make up`（全新：`make down` 后重建全部容器，apigw 首次启动时两个 durable 与纪元都不存在；重复：在运行中的全栈上再次执行）、`make smoke`；apigw healthy、`/readyz` 200；经 apigw 登录 demo 租户管理员成功；NATS 日志没有 apigw 的权限违规；`services/apigw/conf` 与 `services/iam/conf` 单测。
- 可观测资产：`promtool check rules` 与 `promtool test rules`；Prometheus 抓到 apigw、规则加载无错误；Grafana 看板加载。
- 测试：`make test-integration`（含 `test/integration/apigw`）、`make e2e`（含 `test/e2e/security`）。
- Gate：`make test-integration`、`make ci`；提交前重新执行 `make up`、`make smoke`、`make e2e` 并全部通过，结果写入 2.3。

## 二、实际改动

### 2.1 变更文件

部署接入阶段：

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `configs/apigw.yaml` | 本地全栈配置：compose 主机名、JWKS、`principal_token.active`、Valkey / NATS 用户 apigw、`idempotency.global_budget` 32 MiB、`features.api_docs: true`；头注释列出 `*_FILE` 映射 |
| 新增 | `docs/0044-apigw-deploy-observability-e2e.md` | 本改动记录 |
| 修改 | `deploy/compose/docker-compose.yaml` | 常驻服务 `apigw`（demo profile，依赖 Valkey、NATS、`nats-init`、iam healthy）；secret `valkey_apigw_password`、`nats_apigw_password`、`principal_apigwdev1_key`；valkey 与 nats-box 注入 apigw 口令；头注释 |
| 修改 | `deploy/compose/.env.example` | `IOT_APIGW_HTTP_PORT=18082`、`IOT_APIGW_ADMIN_PORT=19092`、`IOT_VALKEY_APIGW_PASSWORD=dev-valkey-apigw` |
| 修改 | `Makefile` | `COMPOSE_SECRET_VARS` 加 apigw 的 Valkey / NATS 口令；`DEMO_IMAGES` 加 apigw；`make e2e` 加 `IOT_E2E_APIGW_URL`、`IOT_E2E_IAM_SEED_PASSWORD` 与 apigw `/readyz` 就绪检查 |
| 修改 | `deploy/valkey/start.sh` | ACL 用户 `apigw`（`~iot:apigw:* ~iot:rl:apigw:* ~iot:nonce:apigw:*` + `APP_CMDS`） |
| 修改 | `deploy/nats/nats-server.conf` | `APIGW_PERMISSIONS` 收紧：删除 `$JS.API.STREAM.INFO.AUDIT`、`dom.iam.permission.changed` 订阅与两个 `$JS.API.CONSUMER.DURABLE.CREATE.*`；逐项注释用途 |
| 修改 | `deploy/compose/smoke.sh` | Valkey：apigw 三个前缀可写、`EVAL` 与 `WAITAOF` 可用、他人前缀与 `SCAN` / `FLUSHALL` 被拒、`appendonly yes`；NATS：apigw 可调用已授权的 JetStream API，伪造 iam 领域事件、发布他人审计与死信、查询 AUDIT、订阅 `dom.iam.permission.changed` 与 `dom.iam.>`、删除 stream 均被拒 |
| 修改 | `configs/iotctl/dev.yaml` | 健康检查加 apigw `/readyz`（19092） |
| 修改 | `services/apigw/conf/conf.go` | `DevSecretFingerprints` 注释改为现状（两项开发值均在 `.env.example` 中） |
| 修改 | `services/apigw/conf/conf_test.go` | 指纹比对要求变量存在；新增 `TestComposeConfigAndDevSecretsRejectedInProd`（`configs/apigw.yaml` + compose 注入方式加载、生产拒绝开发口令）与 `TestUserTokenTTLNotBelowIAM` |
| 修改 | `services/iam/conf/conf.go`、`services/iam/conf/conf_test.go` | `internal.callers.apigw` 收紧为 `{PermResolveAccessKey, PermListTenantStates}`（G-N-7）及对应断言 |
| 修改 | `docs/design/iam.md` | §9.2 `ResolveRolePermissions` 行、§11 `internal.callers` 默认值行（G-N-7） |
| 修改 | `docs/design/apigw.md` | D8、§7.1 ACL、§9 NATS 授权改为描述现状 |
| 修改 | `docs/standards/messaging-nats.md` | §13 apigw 行改为描述现状 |

可观测资产阶段：

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `deploy/observability/prometheus/rules/apigw.rules.yaml` | 组 `iot-apigw`：两个 SLI 各 7 个窗口的记录规则；设计第 14 节全部 21 条 apigw 告警（两个燃烧率告警各有 critical 与 warning 两条） |
| 新增 | `deploy/observability/prometheus/rules/tests/apigw.rules.test.yaml` | promtool 单测：增长类告警的首次事件、抓取失败与进程重启；带 for 的告警依次触发；重建单次 `lost` 不告警、持续失败告警；两条生效延迟告警的触发；签名失败的触发与不触发；两个 SLO 的 4 倍与 15 倍燃烧率；看板引用、告警未用到的指标按看板查询计算 |
| 新增 | `deploy/observability/prometheus/rules/tests/infra.rules.test.yaml` | `IotInfraValkeyMemoryHigh` 的 warning 与 critical，未设置 `maxmemory` 的实例不参与 |
| 新增 | `deploy/observability/slo/apigw.yaml` | Sloth 规格：`api-availability`（99.9%）、`api-latency`（≤ 1s 占比 99%） |
| 新增 | `deploy/observability/grafana/dashboards/iot-apigw.json` | 看板「IoT 平台 / API 网关 apigw」（uid `iot-apigw`，7 个分组行、35 个面板）：概览、认证与内部令牌、吊销与租户状态、AK/SK、限流幂等与代租户、依赖、运行时 |
| 新增 | `docs/ops/runbooks/apigw/`：`README.md`、20 份告警 runbook（`IotApigwDomainConsumerNak` 与 `IotApigwDomainConsumerStuck` 共用一份）、`state-table-recovery.md`、`principal-token-key-rotation.md` | 每条告警一份 runbook；状态表恢复手册（`reset-epoch` 与只在命令输出中的新纪元、删除单个用户的 uv 键、删除整个封禁哈希）；内部令牌密钥轮换手册 |
| 新增 | `docs/ops/runbooks/infra/iot-infra-valkey-memory-high.md` | `IotInfraValkeyMemoryHigh` runbook（含删除 `iot:apigw:idem:*` 的命令与写满后的 apigw 恢复顺序） |
| 修改 | `deploy/observability/prometheus/prometheus.yaml` | 抓取任务 `apigw`（DNS SD，端口 9090，`service` 标签取服务名） |
| 修改 | `deploy/observability/prometheus/rules/infra.rules.yaml` | `IotInfraValkeyMemoryHigh`（> 80% warning、> 95% critical，5m） |
| 修改 | `docs/ops/runbooks/infra/iot-infra-valkey-down.md` | 内存写满不会触发 `redis_up == 0`，指向 `IotInfraValkeyMemoryHigh`；Valkey 以空数据恢复时 apigw 的自动处置 |
| 修改 | `docs/standards/observability.md` | §2.3 登记 pkg 的认证、缓存与广播指标（`iot_authn_jwks_*`、`iot_iamclient_broadcast_*`、`iot_cache_pool_*`、`iot_mq_consumer_ensure_errors_total`）与「apigw 业务指标」（全部 19 个 `iot_apigw_*`，两个 lag 桶的说明与 `lagBucketsHelp` 一致；预置 0 的标签组合；北向 HTTP 桶与 `service="apigw"` 过滤） |
| 修改 | `docs/standards/messaging-nats.md` | MQ-72 指标表加 `iot_mq_consumer_ensure_errors_total` |
| 修改 | `docs/ops/local-environment.md` | 依据、`make docker-demo` / `make e2e`、profile、端口表加 apigw；Valkey 用户 `apigw`、AOF 与内存告警；NATS 的 apigw 授权改为现状；新增 §6.8 apigw 的 secret 与密钥；Grafana 看板、抓取任务、apigw 告警与 promtool 用法；§9 apigw 小节（拓扑、登录示例、`reset-epoch`）；排障两行；与生产的差异 |
| 修改 | `docs/ops/runbooks/iam/platform-admin-review.md` | 改用经 apigw 的 `AuditService` REST（`curl -G --data-urlencode`），删除 `iam_ro` SQL 替代查询；平台租户登录改为先取验证码（`auth:generateCaptcha`）再带 `captchaId` / `captchaAnswer` 登录，`TOKEN` 为空时按 `reason` 处理后重新取验证码；检查项加 apigw 的代租户读审计（`source = "apigw"`、`action = "access"`） |
| 修改 | `docs/ops/runbooks/iam/iot-iam-access-key-resolve-denied.md` | `internal.callers` 默认值描述同步 G-N-7（apigw 只能调用 `ResolveAccessKey`、`ListTenantStates`） |
| 修改 | `docs/design/apigw.md` | §14：pkg 指标行（otelgrpc 没有 Prometheus 指标）、看板描述（预算余量、`service="apigw"` 过滤）、`IotApigwStateStoreUnavailable` 按 `op`、`IotApigwTenantStateRebuildFailing` 改为持续失败（新增说明）、`IotApigwJWKSStale` 与 SLI 加 `service="apigw"`、`IotApigwDelegationAuditFailing` 不带 `instance` |

测试与文档阶段：

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `test/integration/apigw/main_integration_test.go`、`env_integration_test.go`、`scenario_integration_test.go` | 服务级场景：进程内经 `services/iam/server` 与 `services/apigw/server` 的公开入口启动真实 iam 与 apigw（PostgreSQL、开启 AOF 的 Valkey、NATS 由 testcontainers 提供），全部业务调用经 apigw 北向 REST：padm 建租户 → 租户管理员首次登录 → 部门、角色、用户 → 强制下线后 5 秒内 `SESSION_REVOKED`（refresh 同样失效）→ 分配角色后 5 秒内 `TOKEN_REFRESH_REQUIRED`、刷新后可用 → 停用租户后 5 秒内 `TENANT_DISABLED`、代租户只读放行写被拒、启用后恢复 → AK/SK 签名调用、错误 SK 401、禁用应用后失效。apigw 以 ACL 用户 `apigw` 连接 Valkey（TestMain 以随机口令按 `deploy/valkey/start.sh` 的 apigw 规则创建）；轮询条件只用返回错误的 `tryCall` / `trySigned` / `tryPadm`，不在 `Eventually` 的条件中调用 `require` |
| 新增 | `test/integration/apigw/acl_integration_test.go` | `TestValkeyACL`（表驱动，apigw 用户、同一连接）：三个前缀的 `SET` 与脚本写入成功，`WAITAOF 1 0 1000` 返回本地计数 1；脚本写他人前缀、`GET iot:iam:*`、`SET iot:sess:*`、`SCAN`、`KEYS`、`FLUSHALL`、`CONFIG GET` 均为 `NOPERM` |
| 新增 | `test/e2e/iam_test.go` | iam 经 apigw 的 REST e2e（N-14）：先经 apigw `/metrics` 确认 `rebuild_min_interval` 内没有全量重建（`awaitRebuildQuiet`），再新建租户并立即代租户开通用户与设置登录 IP 白名单（不加重试，503 时报告原因）；登录与首次改密；RBAC 允许 / 拒绝与数据范围过滤；代租户（非 padm `TENANT_MISMATCH`）、BOLA（他租户用户 404）、伪造 `X-Forwarded-For` 不能绕过登录 IP 白名单（`LOGIN_IP_DENIED`）；padm 代租户读用户后目标租户与平台租户中都能查到 `source = "apigw"` 的审计；AK/SK 签名调用、轮换宽限（宽限期内新旧密钥可用、宽限 0 的旧密钥失效）与禁用应用后失效；应用级限流 429 + `Retry-After`；强制下线后 5 秒内 401；停用租户后 5 秒内拒绝、代租户写被拒、启用恢复；测试租户编码前缀 `e2e-`，结束时停用；轮询条件只用返回错误的 `tryCall` / `trySigned` / `tryAuditLogs`（每次尝试独立的超时 context），超时后报告最后一次的错误与响应 |
| 新增 | `test/e2e/security/apigw_test.go`、`test/e2e/security/doc.go` | 黑盒安全用例：内部方法与未登记服务的路径 404 `ROUTE_NOT_FOUND`；未登录时伪造主体头 401；已登录用户伪造主体与 `x-iot-*` 头身份不变；三种方法覆盖头不改变路由到的方法（viewer 未被删除）；form POST 到只有 GET 的路由 405；`Grpc-Timeout: 1n` / `1H` 不导致 504 |
| 修改 | `services/apigw/server/register_aksk_integration_test.go`、`register_revocation_integration_test.go` | T3 偶发 503 的根因修复（见 2.2 测试与文档阶段第 1 条）：新增 `waitSettled`（先等两个 durable 创建，再等表同步后的 200），`startT3`、`TestRevocationEvents`、`TestTenantStateEvents`、`TestStateLossRecovery`、`TestDelegation`、`TestReplicas`（第一个副本在第二个副本启动前）使用它；`fakeInternal.block()` 使 `TestStateLossRecovery` 删除封禁哈希前阻塞 `ListTenantStates`；`TestTenantStateEvents` 的跳变用例改为断言跳变之后有一次成功的重建 |
| 修改 | `test/go.mod`、`test/go.sum`、`go.work.sum` | test 模块依赖 `services/apigw`（replace 指向本地；`make tidy` 的结果） |
| 修改 | `test/e2e/doc.go` | 包注释：iam 用例、security 子包与 `e2e-` 租户的停用清理 |
| 修改 | `Makefile` | `make e2e` 加 `IOT_E2E_IAM_JWT_KEY_FILE`（本地 `keys/iamdev1.key`）、`IOT_E2E_APIGW_ADMIN_URL`（apigw 管理端口，读 `/metrics`）与说明注释 |
| 修改 | `docs/ops/local-environment.md` | `make e2e` 的前置条件、iam 与安全用例、平台管理员令牌的签发方式、`IOT_E2E_APIGW_ADMIN_URL`；apigw 小节加 e2e 行；排障加「新建租户后立即访问返回 503」及 e2e 的剩余概率 |
| 修改 | `docs/ops/iotctl.md` | health 示例加 apigw；本地开发命令与 `iotctl health` |
| 修改 | `docs/design/apigw.md` | 关联改动记录加 0038～0044；§8.5 G-N-7 改为现状；§7.1 ACL 一句指向 `test/integration/apigw` 的 ACL 集成测试；§16 e2e 行说明平台管理员令牌、「不加重试」用例之前的重建静默检查与剩余概率；§18 全部任务已完成；附录 A G-N-7 已完成 |
| 修改 | `docs/design/iam.md` | 附录 A N-7、N-14 为已完成；§17 e2e 行与 §19 跨服务配套一句改为现状 |

### 2.2 与计划的偏差

部署接入阶段：

1. **NATS 授权另删除 `$JS.API.CONSUMER.DURABLE.CREATE.DOMAIN.apigw-dom-*`**：`pkg/mq` 只用 nats.go 的 `jetstream` 包，`CreateOrUpdateConsumer` 一律走 `$JS.API.CONSUMER.CREATE.<stream>.<durable>`（`FilterSubjects` 非空时也不带过滤 token），`jetstream` 包中没有任何地方使用旧的 `DURABLE.CREATE` API；全新部署与重复部署后 NATS 日志中 apigw 服务连接没有权限违规。`IAM_PERMISSIONS` 与 messaging-nats §13 通用清单中的同一项不在本任务范围，登记到 2.4。
2. **Makefile 的 e2e 变量**：本阶段加入 `IOT_E2E_APIGW_URL` 与 `IOT_E2E_IAM_SEED_PASSWORD`（demo 租户用户口令，不要求首次改密）；padm 相关用例需要的平台管理员凭据与改密处理随 e2e 用例一起确定。
3. **smoke 补充**：除设计列出的 ACL 与越权发布外，另断言 `CONFIG GET appendonly` 为 `yes`（`WAITAOF` 的前提）、apigw 不能订阅 `dom.iam.>`。
4. **文档提前同步**：设计 D8、§7.1、§9 与 messaging-nats §13 中「随 T6 删除 / 加入」的表述在本阶段改为描述现状。

可观测资产阶段：

1. **`IotApigwTenantStateRebuildFailing` 改为持续失败告警**（处置部署接入阶段登记的误报）：设计原为 `increase(...{result=~"error|lost"}[10m]) > 0`、0m、critical，每次全新部署或 durable 重建都会因启动重建与缺口回调并发而计一次 `lost` 并误报。改为 `sum by (instance) (increase(...[5m])) > 0`、`for: 10m`：失败的重建按 1s～30s 退避重试，持续失败时 5 分钟窗口内的增量一直大于 0。没有选择「启动重建等待缺口回调」：启动重建不能依赖 NATS（NATS 不可用时表仍需重建），多副本同时启动时其他副本的缺口回调同样会让本副本的重建 `lost`，代码侧改动消除不了跨副本的情况。单次失败的信号由其他告警覆盖：表未同步时已认证请求 503（可用性燃烧率），Valkey 数据丢失有纪元缺失（`IotApigwRevocationEpochReset`）。设计 §14 表格与说明已同步；promtool 单测覆盖「单次 `lost` 不告警、持续失败告警」。
2. **`iot_http_*` 与 `iot_authn_jwks_*` 按 `service="apigw"` 过滤**：设计的 SLI 只写了 `server="api"`，但 obsdemo 同样输出 `server="api"`，本地 Prometheus 中已有这类序列；这两类 pkg 指标改按抓取任务附加的 `service` 标签过滤（`iot_apigw_*`、`consumer="apigw-dom-*"`、`limiter="apigw_*"` 仍只用指标自身的标签）。规则文件头注释与设计 §14 写明 Helm 的 ServiceMonitor 须保留该标签。
3. **两条告警的聚合方式**：`IotApigwStateStoreUnavailable` 按 `op` 分组（runbook 区分读写，只有写失败时先查 Valkey 内存）；`IotApigwDelegationAuditFailing` 按服务求和、不带 `instance`，避免 Alertmanager 第一条抑制规则（同服务同实例的 critical 抑制 warning）压掉这条安全告警。
4. **看板与设计的差异**：gRPC 客户端没有 Prometheus 指标（`pkg/grpcx` 的 otelgrpc 客户端只生成追踪，进程没有 OTel MeterProvider），「iam 后端延迟」取 iam 服务端的 `grpc_server_handling_seconds`（对外服务只有 apigw 调用；InternalService 只取 `ResolveAccessKey`、`ListTenantStates`）；幂等全局预算余量没有指标，以 `acquired` 速率、`over_quota` / `bytes_over_quota` 计数与共用 Valkey 的内存使用率观察。设计 §14 的 pkg 指标行与看板描述已改为现状。
5. **规范与 runbook 的同步修改**：observability.md 另登记 P-B 与 T3 引入、此前未登记的 pkg 指标；messaging-nats MQ-72 表补 `iot_mq_consumer_ensure_errors_total`；iam 的 `iot-iam-access-key-resolve-denied.md` 中 `internal.callers` 默认值描述随 G-N-7 过时，同步修正一句。
6. **新增 `infra.rules.test.yaml`**：infra 规则此前没有 promtool 单测，`IotInfraValkeyMemoryHigh` 的单测放在新文件中，不并入 apigw 的测试文件。
7. **Alertmanager 不修改**：新告警的 `team: security` 沿用 0035 的安全值班路由，`severity` 与抑制规则沿用现有配置。
8. **`platform-admin-review.md` 只验证了 REST 查询部分**：经 apigw 以 demo 租户管理员调用 `GET /api/v1/auditLogs`（`curl -G --data-urlencode` 编码的 filter）得到 403「没有执行该操作的权限」（`tenant_admin` 没有 `iam:auditLog:read`），说明路由与编码可用。测试与文档阶段的 e2e 以测试自签的 padm 令牌经 apigw 调用 `ListAuditLogs`，验证了查询接口、filter 编码与 apigw 代租户审计记录（目标租户与平台租户中都能查到 `source = "apigw"`）。runbook 中平台租户的登录（带验证码）与 `platform_auditor` 角色没有自动执行：验证码须由人读出，见 2.4。

测试与文档阶段：

1. **T3 AK/SK 集成测试首次调用偶发 503 的根因在测试侧，不是 200ms 状态读上限**：在 `-race` 下同时运行 4～5 份 `server` 包集成测试可稳定复现。失败请求的耗时只有 6～17ms，消息是「认证状态暂不可用」（`ErrStateUnavailable`），`state_store_errors` 为 0，属于「租户状态表未同步」分支而不是 Valkey 超时。原因：`apigw-dom-tenant` 首次创建时的缺口回调删除 `_synced` 与 `_gen` 并触发重建（设计第 5.7 节的正常行为），回调的写入要先在状态写入客户端上新建连接并执行 `WAITAOF`，负载高时晚于启动重建落地；`startT3` 只等「一次 200」，此时回调可能尚未执行，之后表短暂回到未同步，下一个 AK 调用的预过滤得到 503。`TestAccessKeyResolveUnavailable` 中「`unavailable` 计数不足 2」与 `TestStateLossRecovery`「删除哈希后期望 503 却得到 200」（排队中的重建在断言前写回 `_synced`）是同一原因。修复：新增 `waitSettled`，先等两个 durable 创建（durable 只在缺口回调成功之后创建），再等表同步后的 200；`TestStateLossRecovery` 删除封禁哈希前阻塞 `ListTenantStates`。`TestReplicas` 有同样的竞争（第一个副本只等一次 200 与 `apigw-dom-token`，随后对两个副本各发一次不重试的请求），第一个副本改为在第二个副本启动前 `waitSettled`，第二个副本因此连接已存在的 `apigw-dom-tenant`，不会再使表失效。修复后 4 轮 × 5 份并发、每份 `-count=2`（共 40 次全量运行）全部通过。apigw 代码不变。
2. **e2e 中平台超级管理员的访问令牌由测试签发**：平台租户的验证码恒为 ALWAYS（iam 设计第 6.1 节），bootstrap 的初始口令首次登录改密后即失效，e2e 无法自动登录平台租户。`iam_test.go` 以本地全栈的用户令牌签名密钥 `keys/iamdev1.key`（Makefile 新增 `IOT_E2E_IAM_JWT_KEY_FILE`）按 iam 登录时的声明签发 padm 令牌，主体为经 `iam_app`（RLS，平台租户）查到的 bootstrap 管理员 `admin`；租户内用户一律经 apigw 登录（含首次改密）。服务级场景同样以测试持有的 iam 签名密钥签发 padm 令牌（与 `test/integration/iam` 相同）。设计 §16 的 e2e 行已写明。
3. **「新建租户后立即代租户写、不加重试」之前先确认 apigw 没有重建**：首次运行时该步骤得到 503「租户状态暂不可用」。apigw 对未知租户触发回源重建并最多等待 `unknown_wait`（1s）；两次重建的开始至少间隔 `rebuild_min_interval`（5s），间隔内已有重建开始时只能复用它，新租户不在其结果中即返回 503（设计第 5.4 节，不是缺陷）。等待只在重建完成时唤醒（`awaitTenant`），`tenant.created` 先到也不会缩短等待；而 `tenant.created` 经 iam outbox 发布，outbox 空闲时轮询间隔会退避到 2s。凡在该请求之前 5 秒内开始的全量重建都会导致 503：周期对账（`resync_interval` 10m）、apigw 刚启动时的启动重建或缺口重建、同一次运行中其他租户的回源，以及并行运行的 `test/e2e/security` 包，都不受测试顺序控制，只把这一步放在运行中最靠前的位置不能消除。e2e 改为在创建租户 B 之前经 apigw 管理端口 `/metrics` 轮询 `iot_apigw_tenant_state_rebuilds_total`（各标签之和），等它连续 6 秒（`rebuild_min_interval` 加余量）不变，再创建租户并立即代租户写；仍得到 503 时断言消息写明原因。Makefile 新增 `IOT_E2E_APIGW_ADMIN_URL`；设计 §16 与 local-environment.md 已说明，剩余概率见 2.4。
4. **安全用例以 demo 租户登录**：`test/e2e/security` 需要已登录用户，使用 `make seed` 写入的 demo 租户管理员（`IOT_E2E_IAM_SEED_PASSWORD`），只读或执行幂等的解锁 viewer，不改变 demo 数据；未执行 `make seed` 时登录失败并提示。另加 `test/e2e/security/doc.go`（包注释，未带构建标签的文件，与 `test/e2e/doc.go` 相同的做法）。
5. **文件归属之外的同步修改**：`services/apigw/server` 的两个 T2 / T3 集成测试文件（根因修复）；`test/e2e/doc.go`（包注释原写「经租户注销 saga 清理」，P1 实际为停用 `e2e-` 租户）。`services/apigw/conf/conf.go` 只改 `DevSecretFingerprints` 的注释：`.env.example` 已含 `IOT_VALKEY_APIGW_PASSWORD`，删除「由 T6 加入、按约定值比对」的过渡说明，指纹值不变。`services/apigw/conf/conf_test.go` 落实 0039 §2.4 交给 T6 的事项：指纹比对改为要求变量存在；新增 `configs/apigw.yaml` 与 compose 注入方式的加载和生产拒绝用例（`TestComposeConfigAndDevSecretsRejectedInProd`）；新增 `TestUserTokenTTLNotBelowIAM`。0039 §2.2 第 10 条原定把加载用例放在 T6 独占文件（如 `test/integration/apigw/**`）中，改放在 conf 包单测，是因为这些用例只读本地文件、不依赖 Docker，随 `make test` 运行。iam.md 除附录 A 的 N-7 / N-14 外，§17 e2e 行与 §19 跨服务配套一句中「由 apigw 交付」的表述改为现状。
6. **e2e 未覆盖登录失败**：「改密后旧口令不能登录」会让本机出口 IP 的登录失败计数增加，反复运行 `make e2e` 时可能触发验证码（AFTER_FAILURES），因此不在 e2e 中断言；口令错误返回 `LOGIN_FAILED` 由 iam 的 biz 单测覆盖（`auth_password_test.go`）。
7. **服务级场景以 apigw 的 ACL 用户连接 Valkey**：设计 §7.1 与 §16 要求的 ACL 集成测试放在 `test/integration/apigw`（`TestValkeyACL`），TestMain 按 `deploy/valkey/start.sh` 的 apigw 规则（`APP_CMDS` 展开后写成包级常量，注释要求两处一致）以随机口令创建用户 `apigw`；服务级场景中的 apigw 也以该用户连接，apigw 实际用到的命令（脚本、pipeline 读取、`SET NX PX`、`WAITAOF` 等）都在 ACL 约束下执行。iam 仍用 default 用户。在副本中去掉 `~iot:nonce:apigw:*` 时，`TestValkeyACL` 的 nonce 用例与场景的 AK/SK 子测试都失败（已还原）。
8. **`TestTenantStateEvents` 的跳变用例不再断言 `trigger="version_jump"`**：跳变触发的重建可能并入已排队的重建（设计第 5.7 节的合并语义），计数记在先到的触发原因下。改为在发布跳变事件前记下成功重建的计数，断言之后至少多一次成功的重建；触发原因由 biz 单测（`tenant_state_test.go`）覆盖。`trigger="dlq"` 的断言保留：此时表已同步、没有消费者缺口，周期对账间隔 ≥ 10m，不会有其他触发原因在排队。
9. **轮询条件中不调用 `require`**：testify 的 `Eventually` 在另一个 goroutine 中执行条件，条件里的 `require` 失败只会退出该 goroutine，`Eventually` 等满超时后报告「Condition never satisfied」，真实原因（例如一次 503）被掩盖，本应重试的非 2xx 也变成硬失败。e2e 与服务级场景改为返回错误的 `try*` 辅助函数，每次尝试使用独立的超时 context（不再每次注册 `t.Cleanup`），任何错误都继续轮询，超时后以 `t.Fatalf` 报告最后一次的错误与响应。

### 2.3 验证结果

部署接入阶段：

| 命令 | 结果 |
|---|---|
| `cd services/apigw && go test -race -count=1 ./conf/`；`golangci-lint run ./...` | 通过；0 issues。临时在 `configs/apigw.yaml` 设 `user_token.ttl: 10m` 时 `TestUserTokenTTLNotBelowIAM` 失败（已还原） |
| `cd services/iam && go test -race -count=1 ./conf/ ./internal/...`；`golangci-lint run ./conf/...` | 通过；0 issues |
| `docker compose … config -q`（四个 profile）；`bash -n smoke.sh`、`sh -n start.sh` | 通过 |
| `make env` | 通过，生成 `valkey_apigw_password`、`nats_apigw_password`；`keys/` 下已有密钥未改动 |
| `make down` + `make up`（全新） | 首次执行时 Docker 构建阶段下载 `swaggest/swgui` 卡住（proxy.golang.org 临时网络问题，宿主上同一下载随后恢复），中止后重新执行 `make up` 退出码 0；apigw healthy、`/readyz` 200；日志「NATS 已连接，DOMAIN 与 DLQ 校验通过」，两个 durable 新建时执行缺口回调（`revocation_epoch_resets{reason="consumer_gap"} 1`），租户状态表完成重建（`_synced`、`_gen` 已写入），`state_store_errors` 为 0 |
| 经 apigw（127.0.0.1:18082） | demo 租户 admin 登录 200；`GET /api/v1/account` 200；`auth:logout` 后 3 秒内同一令牌得到 401 `SESSION_REVOKED`（`revocation_events{kind="session",result="applied"} 1`）；`/docs/openapi.json`、`/.well-known/jwks.json` 200 |
| `make up`（重复）、`make seed` | 退出码 0；seed 报告 demo 已存在、未做修改 |
| `make smoke` | 21 项全部通过；NATS 日志中 `IOT/user:apigw` 的权限违规全部来自 smoke 的 NATS CLI 连接（9 条，均为预期的拒绝），apigw 服务连接 0 条；手工复核 apigw 用户 `SET iot:apigw:*` OK、`WAITAOF 1 0 1000` 返回 `1 0`、他人前缀与 `SCAN` 为 `NOPERM` |
| `bin/iotctl -c configs/iotctl/dev.yaml health` | 全部 UP（含 `service:apigw`） |
| `make e2e`（现有用例） | 通过，就绪检查含 apigw `/readyz` |
| `make docs-lint`、`make test-scripts` | 0 问题；17 项通过 |

可观测资产阶段：

| 命令 | 结果 |
|---|---|
| `docker run … prom/prometheus:v3.16.0 promtool check rules`（apigw、infra、iam） | 37、7、51 条规则，全部 SUCCESS |
| `promtool test rules`（`apigw.rules.test.yaml`、`infra.rules.test.yaml`、`iam.rules.test.yaml`） | 全部 SUCCESS（生效延迟组改为两条告警都触发后重新执行，三个文件仍全部 SUCCESS）。在 `./tmp` 的副本中把重建告警的 `for` 改为 1m 并改动期望、把 `IotApigwTenantStateLagHigh` 的阈值改为 5000，单测都按预期失败（确认用例能区分） |
| 规则与看板引用的 `iot_apigw_*` 逐个比对 | 19 个指标都在设计第 14 节表中，且都出现在 promtool 单测的输入序列里；每条告警的 `runbook_url` 文件都存在 |
| 本地 Prometheus（`restart prometheus` 后，`prometheus.yaml` 为单文件挂载，修改后须重启；规则目录改后 `/-/reload`） | `job="apigw"` 目标 `up`（`service="apigw"`）；`iot-apigw`、`iot-iam`、`iot-infra` 三组规则健康，无 `lastError`，当前无 pending / firing 告警 |
| 看板 35 个面板的 54 个查询逐个经 Prometheus `/api/v1/query` 执行 | 全部 `success`（无语法或标签错误） |
| Grafana `GET /api/dashboards/uid/iot-apigw`（管理员） | 已由 provisioning 加载（`meta.provisioned = true`，42 个顶层元素含 7 个分组行） |
| runbook 中的命令在本地全栈执行 | `apigw revocation reset-epoch`（compose `run --rm --no-deps apigw`）输出新纪元，Valkey 中纪元等于输出值；删除整个 `iot:apigw:tenant:states` 后经 apigw 的已认证请求先得到 503 `UNAVAILABLE`（`retry_after_seconds=1`），1 秒后恢复 200，`_synced` 与 `_gen` 重新出现、`rebuilds{trigger="unsynced",result="ok"}` 加 1；`--scan … iot:apigw:idem:* \| xargs UNLINK`、`--memkeys`、`nats consumer info DOMAIN apigw-dom-token`、`nats stream info AUDIT`、NATS 违规日志的 grep 均可执行 |
| 新增与修改文档的相对链接逐个检查 | 无失效链接 |
| `make docs-lint` | 170 个文件 0 问题；242 个 Mermaid 图通过 |

测试与文档阶段：

| 命令 | 结果 |
|---|---|
| 修复前：`go test -c -tags integration -race ./server/`，同时运行 5 份 `server.test -test.count=2` | 复现：`TestAccessKeyAuth`、`TestAccessKeyInvalidation`、`TestAppRateLimit` 首个 AK 调用 503「认证状态暂不可用」（6～17ms），`TestAccessKeyResolveUnavailable` 的 `resolves{result="unavailable"}` 为 0 或 1（请求在预过滤处 503，`state_store_errors` 为 0）；另有 `TestStateLossRecovery` 一次「期望 503 得到 200」 |
| 修复后：同上，4 轮 × 5 份并发 × `-count=2` | 40 次全量运行全部通过 |
| `cd test && go test -tags integration -race -count=1 ./integration/apigw/` | 通过（约 5 秒）；另以 3 份并发运行全部通过 |
| `cd test && golangci-lint run ./e2e/... ./integration/apigw/...`；`cd services/apigw && golangci-lint run ./...` | 0 issues；0 issues |
| `make e2e E2E_FLAGS="-v -run 'TestIAMOverGateway\|TestGatewaySecurity'"` | 首次运行：「新建租户后立即代租户写」得到 503（见 2.2 测试与文档阶段第 3 条）、`update_mask` 查询参数须用字段原名；调整后通过 |
| `cd services/apigw && go test -tags integration -race -count=20 -run 'TestReplicas$\|TestTenantStateEvents$' ./server/`；另以同一测试二进制 4 份并发、每份 `-test.count=10` | 通过；4 份全部退出码 0 |
| `cd test && go test -tags integration -race -count=3 ./integration/apigw/` | 通过（`TestValkeyACL` 12 个子测试、`TestGatewayScenario`，apigw 以 ACL 用户 `apigw` 连接）。临时去掉规则中的 `~iot:nonce:apigw:*` 时 nonce 用例与场景的 AK/SK 子测试失败（已还原） |
| `golangci-lint run --build-tags 'integration e2e' ./e2e/... ./integration/apigw/...`（test）；`golangci-lint run --build-tags integration ./...`（services/apigw）；gofumpt、goimports | 0 issues；0 issues；无格式差异 |
| `make e2e E2E_FLAGS="-v -run TestIAMOverGateway"`（加入重建静默检查后） | 在运行中的全栈上连续 4 次、`make up`（重建 apigw 容器）之后立即 1 次、`make seed` 之后立即 1 次，全部通过（每次 8～10 秒，其中静默检查约 6 秒） |
| `platform-admin-review.md` 修订后的平台租户登录 | 未执行：验证码须由人读出，自动化环境中不代替人识别验证码（见 2.4）；`auth:generateCaptcha` 经 apigw 返回 `captchaId` 与 PNG 图片 |

Gate（提交前）：

| 命令 | 结果 |
|---|---|
| `make test-integration`（评审修复后的最终工作树） | 退出码 0（约 7 分钟），61 个包 ok，含 `services/apigw/server`、`test/integration/apigw`、`test/integration/iam` |
| `make ci`（紧接 `make test-integration`） | 退出码 0（5 分 1 秒）：golangci-lint 各模块 0 issues、模块架构检查、actionlint、markdownlint 0 问题与 242 个 Mermaid 图、改动记录命名检查、`-race` 单测、`test-scripts` 17 项、覆盖率门禁（pkg 96.33%、apigw biz 98.99%、iam biz 98.26%）、变更行覆盖率 100%（合并集成覆盖率，1/1）、gitleaks 无泄漏 |
| `make up`（在运行中的全栈上重复执行） | 退出码 0；以当前工作树重建镜像与容器，全部 healthy |
| `make smoke` | 21 项全部通过 |
| `make e2e E2E_FLAGS=-v`（紧接 `make up` 与 `make smoke`） | 退出码 0：`TestIAMOverGateway` 7 个子测试（10.2 秒，含重建静默检查）、`TestObsDemoREST`、`TestSmokeDependencies`、`test/e2e/security` 的 `TestGatewaySecurity` 6 个子测试全部通过 |
| `make docs-lint`（本记录与文档定稿后再次执行） | 170 个文件 0 问题；242 个 Mermaid 图通过；改动记录命名检查通过 |

### 2.4 遗留问题与后续事项

本任务内各阶段登记的事项均已处理：全新部署时租户状态重建计一次 `lost` 的误报（2.2 可观测资产阶段第 1 条）；T3 AK/SK 集成测试偶发 503 的根因（2.2 测试与文档阶段第 1 条）；以 padm 经 `AuditService` REST 查询代租户审计（`iam_test.go`，覆盖查询接口、filter 编码与 apigw 代租户审计记录）。前序记录交给 T6 的事项按 1.1 的表格全部落实，其中 `pkg/db` 的 `TestMaintainer` 超时在本次 Gate 中未再出现。

本任务内仍有的限制：

- `platform-admin-review.md` 的平台租户登录（带验证码）与 `platform_auditor` 角色的查询没有演练：验证码须由人读出，e2e 不能自动执行。runbook 的「最后验证」保持「未演练」，由首次执行每周复核的审计管理员按 runbook 走通后更新。
- e2e「新建租户后立即代租户写」的剩余失败概率：重建静默检查之后到租户 B 的首个代租户请求之间（约 100ms），若恰有重建开始（周期对账，或并行运行的 `test/e2e/security` 包触发），该请求仍得到 503（设计第 5.4 节的已知性质），概率约为每次运行 0.1s / 600s。测试有意不重试，失败消息写明原因，重新运行即可。

本任务之外：

- `IAM_PERMISSIONS` 与 messaging-nats §13 通用清单中的 `$JS.API.CONSUMER.DURABLE.CREATE.*`：`pkg/mq` 不使用，可在 iam 的下一次授权调整中删除。
- iam-audit 的 durable 确保失败告警（0038 §2.4）仍待处理：在 `iam.rules.yaml` 的「审计落库」组新增 `IotIamAuditConsumerEnsureFailing`（`increase(iot_mq_consumer_ensure_errors_total{consumer="iam-audit"}[5m]) > 0`，`for: 2m`，critical），并补 runbook `docs/ops/runbooks/iam/iot-iam-audit-consumer-ensure-failing.md` 和 promtool 规则测试。按 0038 的约定，由 0044 之后的下一份 iam 改动记录承接，须在 apigw 上线、P-B 的 pkg 行为进入生产之前完成。在此之前，这类失败只能从 WARN 日志「确保 durable 失败，稍后重试」发现。
- 新建租户后立即访问该租户在 `rebuild_min_interval` 内只能复用更早的重建（设计第 5.4 节，返回 503 + `Retry-After: 1`）；控制台与 SDK 按 `Retry-After` 重试（G-N-8）。是否缩短 iam outbox 的空闲轮询上限（当前 2s）以缩小这一窗口，由 iam 的后续调整评估。
- 设计第 19 节的开放问题（Q1～Q7）状态不变：均依赖评审或 P5，与 T6 的交付无关。
- Helm 模板（G-N-2）、ZAP 扫描（G-N-4）、OpenAPI 3 转换（G-N-5）、其他服务接入 apigw（G-N-1）按附录 A 的落地阶段处理。
- 标准库漏洞 GO-2026-6859 与 `vearutop/statigz` 维护状态（0042 §2.4）仍待全仓 Go 版本升级处理。
