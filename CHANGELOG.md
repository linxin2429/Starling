# 变更日志

本文件记录本项目的所有重要变更。

- 格式遵循 [Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/)，版本号遵循 [语义化版本 2.0.0](https://semver.org/spec/v2.0.0.html)；v1.0.0 之前不承诺向后兼容。
- 小节使用 Keep a Changelog 的标准名称：`Added`（新增）、`Changed`（变更）、`Deprecated`（废弃）、`Removed`（移除）、`Fixed`（修复）、`Security`（安全）。
- 日常由提交者在 `[Unreleased]` 下手工维护条目；发布时用 `make changelog`（git-cliff，配置见 `cliff.toml`）依据 Conventional Commits 生成草稿，人工校对后写入对应版本小节（总体设计 §7.7）。type 与小节的对应关系见 [Git 工作流与提交规范](docs/standards/git-workflow.md)。

## [Unreleased]

### Added

- P4 [批次 2](docs/design/p4.md#51-批次) 支持由平台挂载、解除和查询网关的子设备，单网关上限取自租户限额。新增 ota 服务与隔离的 iam-egress 单元，业务入口尚未开放。设备请求消费、动态注册校验、批量任务存储和租户清理框架已建立，生产者与清理保持关闭。升级前须先由 iotctl 建立清理账号、发放新凭据，connector 须先于 device 升级，见 [0368](docs/0368-batch-two.md)。
- processor 支持按处理计划格式 2 保存并恢复多台设备的身份、资格依据与输出，保留格式 1。旧版副本不能恢复格式 2，升级完成前不得启用拆分，见 [0318](docs/0318-processing-plan-v2.md)。
- rule-eval 可按采样时间顺序处理同一属性的多次补传。只对声明接收历史数据的绑定展开，重投跳过已提交的采样组。单采样输入沿用原 MID。拆分生产者尚未启用，见 [0315](docs/0315-history-rule.md)。
- data-writer 支持消费设备请求、日志、任务尝试与 OTA 变化。新增三张设备归档表、死信重放限制和写入失败告警，须先升级读取方和 NATS 授权再启用生产者，见 [0316](docs/0316-device-archives.md)。
- data-api 支持按设备查询日志、任务尝试和 OTA 流水。报文与连接日志返回代理网关，按 MID 追踪打包事件时逐台核对可见性。三个查询共用原始数据 500 毫秒时延目标，见 [0320](docs/0320-archive-query.md)。
- P4 [批次 1](docs/design/p4.md#51-批次) 增加网关、凭据、设备运维、Jobs、OTA、配额、清理和 IAM 的接口与事件契约，提供设备文件、固件验签、下载限速、用量读取和多因素认证等共享库。业务接口按后续批次启用。
- P3 增加规则与场景、数据转发、托管订阅、告警策略与处置、九种渠道的通知、状态分析、降采样和 CSV / XLSX 导出，新增 rule、alarm、notify 三个服务。功能默认按租户分批放行，外部投递默认关闭。从 P2 升级须先停写并建立来源基线，步骤见 [P3 升级与回退](docs/ops/p3-upgrade.md)，已验证范围和未验项见[验收记录](docs/ops/p3-acceptance.md#实际执行结果)。
- P2 增加 MQTT 接入与会话管理、上行处理、设备指令、时序数据查询与死信管理、一次性定时器、隔离的产品脚本执行池及 WebSocket / SSE 实时推送。设备 Go SDK 和模拟器可用于接入验证。首次启用顺序见 [P1 升级到 P2](docs/ops/p2-upgrade.md)。
- 产品支持解析脚本草稿、调试、发布和版本回退。设备在线调试允许获授权的用户和应用注入模拟上行，结果可按消息 ID 追踪。调试与真实流量共享脚本熔断和租户名额。

- 仓库级工作约定 `AGENTS.md`（改动记录、ADR、Mermaid 图、多模块规则、编码与安全要点、完成定义），以及引用它的 `CLAUDE.md`。
- 总体设计文档 `docs/architecture/platform-design.md`（2026-11-07 批准的设计基线）。
- 多模块工作区 `go.work` 与模块骨架：`api`、`pkg`、`protocol`、`sdk/device-go`、`test`；全部模块统一为 `go 1.27.0` + `toolchain go1.27.3`（ADR-0002、ADR-0003）。
- 独立的开发工具模块 `tools`（不加入工作区），工具统一编译到 `.cache/tools/bin`：
  - 第三方工具：buf、golangci-lint、gofumpt、goimports、sqlc、goose、mockgen、gitleaks、govulncheck、go-licenses、api-linter、lefthook、commitlint，以及 protoc-gen-go、protoc-gen-go-grpc、protoc-gen-grpc-gateway、protoc-gen-openapiv2。
  - 自研工具：`archcheck`（模块依赖矩阵、本地 replace、go / toolchain 版本一致性检查）和 `covercheck`（多模块覆盖率汇总与门禁）。
- `Makefile`：本地开发与 CI 的统一入口，包括工具、依赖整理、代码生成、格式化、lint、文档检查、测试、覆盖率门禁、构建、本地环境和改动记录等目标（`make help`）。
- 质量门禁配置：`.golangci.yml`（golangci-lint v2，含复杂度阈值与 depguard 分层约束）、`.markdownlint-cli2.yaml`、`lefthook.yml`（提交钩子）、`.commitlint.yaml`（提交信息规范），以及 `.editorconfig`、`.gitattributes`、`.gitignore`。
- 脚本：`scripts/check-mermaid.sh`（Mermaid 渲染校验）、`scripts/check-change-record.sh`（改动记录检查）、`scripts/next-change-id.sh`（输出下一个改动记录编号）。
- 开发规范 `docs/standards/`（索引 + 17 篇专题，共 18 篇）：Go 编码、分层与模块、API 设计、错误码、日志、可观测性、PostgreSQL、TDengine、NATS 消息、配置、安全、测试、Git 工作流、代码评审清单、文档、依赖管理、完成定义。
- 首批架构决策记录 `docs/adr/`：ADR-0001 至 ADR-0018，以及索引 `docs/adr/README.md`。
- 文档模板 `docs/templates/`：改动记录、ADR（MADR 4.0）、服务设计文档、告警 runbook。
- 根目录文档：`README.md`、`CONTRIBUTING.md`、`SECURITY.md`、`CHANGELOG.md`。
- 改动记录 `docs/0001-bootstrap-repo-and-standards.md`。
- 改动记录 `docs/0002-pkg-foundation-core.md`。
- `pkg` 核心基础库（0002）：`app`（应用骨架、组件生命周期、优雅退出、管理端口 /healthz /readyz /metrics /buildinfo /loglevel）、`app/cli`（serve / migrate / version）、`conf`（YAML + 环境变量 + secret 文件）、`log`（slog JSON，trace_id 固定在顶层，脱敏）、`errorx`（与 gRPC 解耦的统一错误模型与多语言消息）、`otelx`（OTLP 追踪）、`metrics`（Prometheus + exemplar）、`health`、`clock`、`idgen`（UUIDv7）、`buildinfo`。
- 改动记录 `docs/0003-api-contracts-and-rpc-foundation.md`。
- API 契约与生成链（0003）：`api` 模块 buf v2 配置（STANDARD + COMMENTS，按 AIP 排除冲突规则）、api-linter、`iot.common.v1`（AuthRule 鉴权注解、错误码注解、通用错误原因、GeoLocation）、`iot.event.v1`（上行信封、下行消息、投递回执、设备事件、领域事件）、框架测试用 `iot.testing.v1.EchoService`；自研插件 `protoc-gen-go-errors`。
- RPC 基础库（0003）：`pkg/grpcx`（拦截器链：recovery / metrics / 访问日志 / 错误映射 / 方法注解鉴权 / protovalidate；health 服务；客户端负载均衡、重试、令牌透传、status 与 errorx 互转）、`pkg/httpx`（中间件、统一错误体、grpc-gateway 选项与请求头白名单）、`pkg/principal`（调用主体模型）；`make check-generated`。
- 改动记录 `docs/0004-project-handoff.md`：项目交接文档，涵盖当前进度、被终止任务的处理、P0 剩余任务规格、技术债、待确认约定、P1–P10 待办与环境要点；`.gitignore` 忽略 `.claude/worktrees/`。
- 改动记录 `docs/0005-worktree-and-tmp-location-rules.md`：`AGENTS.md` 新增 §2.5，约定 git worktree 统一放在 `.worktree/`、临时文件统一放在 `./tmp/`（禁止使用系统 `/tmp`），用完即删；`.gitignore` 忽略 `.worktree/`。
- 改动记录 `docs/0013-quality-gates-hardening.md`。
- 质量门禁加固（0013）：
  - `.golangci.yml` 按路径限定的新规则：`services/*/internal/biz` 禁止 `panic`（GO-47）；`services/**`、`apps/**` 非测试代码禁止 `time.Now/Since/Until/After`（GO-80，模块根下 `cmd/<name>` 的 main 包除外）；除 `services/script/**`、`apps/edge-agent/**` 外禁止引用 goja（SEC-03）；`services/**` 禁止绕过 `pkg/egress` 的出站调用，含自建 `http.Client` / `http.Transport`（SEC-02/SEC-72，逐行 `//nolint:forbidigo // 理由` 为受控例外）。
  - 自研工具 `errcodes`：从 proto 描述集检查 reason 格式与全局唯一（跨包，含 `UNKNOWN`、`CANCELED` 保留字），生成错误码目录 `docs/api/error-codes.md`；接入 `make proto`、`make lint-proto`、`make check-generated`。错误枚举的公共规则抽取为 `tools/internal/errorenum`，与 protoc-gen-go-errors 共用。
  - `covercheck` 支持 `*` 通配路径段并分组判定，`make cover-check` 改为按服务 / 应用分别统计 biz 覆盖率。
  - `pkg/log` 高频日志采样（`app.log.sampling`，按级别 + 消息文本，ERROR 及以上不采样），新增 `log.NewWithOptions`；`pkg/app` 默认开启采样并导出指标 `iot_log_sampling_dropped_total{level}`。
  - `pkg/conf` 的 `secret` 结构体标签与 `CheckSecrets`：`app.env=prod` 时 `conf.Load` 自动拒绝空值、默认 / 弱口令、占位符、开发口令、指纹命中、长度不足与低熵密钥（CFG-50～CFG-53、SEC-05）；生产环境判定递归查找任意层级的 `conf.Environment`，聚合配置同样生效。`secret:"dsn"` 选项检查连接串 / URL 中内嵌的口令；`pkg/db`、`pkg/cache`、`pkg/crypto`、`pkg/authn`、`pkg/egress` 的凭据字段已标注（CFG-54 推荐连接串不带口令）。
  - `make test-scripts`（纳入 `make ci`）与改动记录脚本自测 `scripts/check-change-record-test.sh`。
- 改动记录 `docs/0011-pkg-authz-egress-ratelimit.md`。
- 安全基础库（0011）：
  - `pkg/authz`：权限码解析与通配匹配（`device:*:read`、`*`）、`RoleProvider`、实现 `grpcx.Authorizer` 的授权器（缓存 key 为租户 + 角色 + perm_ver，平台管理员旁路，应用主体按 Scopes 求交集；按租户记录观测到的最大权限版本，旧令牌即使命中缓存也拒绝，`ObserveVersion` / `Invalidate` 供权限变更事件调用；singleflight 加载与调用方取消解耦）、数据范围 `ScopeFilter`、`CheckTenant`（`TENANT_MISMATCH`）。
  - `pkg/egress`：出站目标策略（默认禁止私网、回环、链路本地、CGNAT、云元数据、IPv6 ULA 及 NAT64 / 6to4 / Teredo / SIIT 等过渡地址，IPv6 只放行 `2000::/3`；云元数据地址不可被放行；支持 Allow / Deny 名单与端口白名单）、`ValidateURL`（拒绝带凭据的 URL 与十进制 / 八进制 / 十六进制等非规范 IP）、在 `Dialer.Control` 中按实际 IP 校验的拨号器（防 DNS rebinding）、HTTP 客户端（重定向逐跳校验与次数限制、超时、响应体上限、代理、不传播 baggage 与内部头；span 与错误信息不含 URL 路径和查询参数）、webhook HMAC 签名头 `X-Iot-Signature`。
  - `pkg/ratelimit`：Valkey 分布式 GCRA 限流（自研 Lua 脚本，基于 go-redis v9 `UniversalClient`；ADR-0023 部分取代 ADR-0017 中的 redis_rate）、本地按 key 令牌桶限流（LRU 淘汰）、降级组合 `Fallback`、指标装饰器，以及统一的 `Result`。
  - `pkg/internal/lru`（泛型 LRU + TTL）、`pkg/testutil`（Valkey 测试容器）；新增指标登记到可观测性规范。
- 改动记录 `docs/0010-pkg-crypto-authn.md`。
- 安全基础库（0010）：`pkg/crypto`（多版本 AES-256-GCM `Keyring`、`KMS` 接口与本地 / OpenBao Transit 实现、按租户 DEK 的信封加密 `Envelope`（带版本密文、KEK 轮换 Rewrap、DEK 轮换重加密）、argon2id 口令哈希、HMAC、安全随机数与常量时间比较）；`pkg/authn`（Ed25519 JWT 签发与校验、kid 轮换、JWKS 发布与远程缓存、`UserClaims`、内部主体令牌实现 `grpcx.TokenVerifier` / `grpcx.TokenSource`、AK/SK 签名与 Valkey / 内存 nonce 防重放）；认证错误原因 `iot.authn.v1.AuthnErrorReason`；集成测试镜像定义 `pkg/testutil`。
- 改动记录 `docs/0008-pkg-tdx-and-stmt2-verification.md`：TDengine 访问库 `pkg/tdx`（`taosWS` 查询 + `ws/unified` STMT2 写入，`CGO_ENABLED=0`；多端点故障切换、schema 管理、TSL 类型映射与行长预算、`WriteBatch` 自动建子表与错误分类、受限查询构造器、查询保护、`iot_tdx_*` 指标）；`pkg/testutil` 的 TDengine 测试容器；技术验证④代码 `test/spike/tdengine` 与 `make spike-tdengine`（build tag `spike`）；ADR-0019 记录实测结论，并据此修订设计文档 §5.5、TDengine 规范与测试规范 TEST-47。
- 改动记录 `docs/0007-pkg-data-access.md`。
- 数据访问基础库（0007）：`pkg/db`（pgx v5 连接池与 OTel 追踪、`iot_db_pool_*` / `iot_db_tx_*` 指标、`InTx` 事务入口（默认要求租户，缺失时返回 `ErrTenantRequired`，平台级表用 `TenantOptional` 豁免；嵌套事务校验隔离级别与只读要求）与 40001 / 40P01 退避重试、`(*DB).Tx` 按库取事务、`WithTenant` / `AsPlatform` 租户与平台模式、`MapError`、RLS 策略 SQL 生成、基于 goose v3 的 `Migrator` 与 `MigrateFunc`、按月分区维护 `Partman` 与维护组件）、`pkg/cache`（Valkey UniversalClient、`iot_cache_pool_*` 指标、otter v2 泛型本地缓存 `Local[K, V]`）、`pkg/pagination`（page_size / skip 规范化与 HMAC-SHA256 签名的 page token）、`pkg/testutil`（testcontainers 启动 PostgreSQL / Valkey）。
- 改动记录 `docs/0006-local-compose-stack.md`：本地全栈 compose 环境（`deploy/compose`，profile `infra` / `observability` / `tools`，预留 `demo`）。
  - 数据与中间件：PostgreSQL 17（14 个 `iot_*` 库，`<svc>_migrator` / `_app` / `_platform` / `_ro` 账号，app 非 owner 以保证 RLS 生效，按 PG-42 设置账号级超时）、Valkey 8（requirepass + 按 key 前缀授权的 ACL 用户，禁止 `KEYS` / `SCAN` / `RANDOMKEY`）、NATS 2.15（JetStream，SYS + IOT 账号，每服务一个用户）、TDengine 3.4（taosAdapter REST，业务账号 `iot_writer` / `iot_reader`）、SeaweedFS（`weed server -s3`，7 个平台 bucket）、ZLMediaKit（API secret、RTP 端口段）。
  - 可观测性：OTel Collector（OTLP + filelog 采集容器日志并解析 slog JSON，尾部采样）、Prometheus（exemplar、remote-write、OTLP 接收端、file_sd、基础告警规则）、Alertmanager → Mailpit、Loki（OTLP + structured metadata）、Tempo（metrics_generator）、Grafana（数据源三向关联、基础设施看板 `iot-infra`），以及 postgres / redis / nats exporter。
  - Makefile 本地环境目标 `env` / `up` / `up-infra` / `up-obs` / `down` / `ps` / `logs` / `clean-data`（`CONFIRM=1`）/ `smoke`；`deploy/compose/.env.example`；冒烟脚本 `deploy/compose/smoke.sh`（21 项检查）；无认证端口（SeaweedFS master / filer、NATS 监控、OTLP、Prometheus、Alertmanager、Loki、Tempo、Mailpit）固定只绑定 `127.0.0.1`。
  - 文档 `docs/ops/local-environment.md`（拓扑、端口、账号、NATS 生产 subject 授权方案、排障）与 5 份基础设施告警 runbook `docs/ops/runbooks/infra/`。
- 改动记录 `docs/0012-ci-pipeline.md`：GitHub Actions CI 工作流 `.github/workflows/ci.yml`（lint / docs / test / integration / cover-diff / security / build，汇总 job `ci-ok`；开发工具经复合 action `setup-tools` 缓存；PR 上执行 buf breaking、改动记录与逐提交 commitlint 检查、合并单元与集成测试覆盖率的变更行覆盖率门禁）与发布工作流骨架 `release.yml`（复用 CI、只针对发布二进制的 syft SBOM、cosign 无密钥签名、git-cliff 发布说明）；第三方 action 全部按 commit SHA 固定。
- 协作配置（0012）：`.github/dependabot.yml`（全部 Go 模块、tools、GitHub Actions、docker、docker-compose）、PR 模板、Issue 表单（缺陷、功能需求、入口配置）、`CODEOWNERS`。
- 开发工具（0012）：actionlint v1.7.12（独立子模块 `tools/actionlint`）与 `make lint-ci`（纳入 `make lint`）；自研 `tools/cmd/diffcover` 与 `make cover-diff`（变更行覆盖率 ≥ 80%，纳入 `make ci`，合并 `make test-integration` 以 `-coverpkg` 输出到 `.cache/cover-integration` 的覆盖率）；git-cliff 2.14.2（`scripts/install-git-cliff.sh` 校验 SHA-256 安装）、`cliff.toml`、`make changelog` / `make release-notes`；`scripts/check-commits.sh` 与 `make lint-commits`；`make security`（vuln + secrets + license-check）；`make vuln` 支持 `VULN_DB` 指定漏洞库镜像；`make lint-breaking` 支持 `BREAKING_BRANCH`；`make test` 同时输出 tools 模块的覆盖率文件。
- 改动记录 `docs/0014-device-protocol-spec.md`：新增设备接入协议规范 `docs/protocol/device-protocol-v1.md`（ADR-0014 的规范化落地），覆盖设备身份与认证（一机一密口令签名、一型一密 HTTPS / MQTT 动态注册、X.509 与 JITP、HTTP / CoAP 令牌、DTLS-PSK 派生，附测试向量）、Topic 体系与 ACL、统一报文与错误码（含 errorx reason 映射）、时间戳、大小限制、QoS 与幂等、全部消息类型、在线判定与防抖、限流与踢线、版本演进、HTTP / CoAP / LwM2M 映射、与事件契约 proto 的字段对应及与阿里云 Alink 的差异；`docs/standards/error-codes.md` 第 10 节改为链接该规范。
- 改动记录 `docs/0015-spike-lwm2m-leshan.md`：技术验证②——`test/spike/lwm2m` 基于 go-coap v3 + pion/dtls v3 的 LwM2M 服务端原型（注册 / 更新 / 注销与 lifetime 过期、Read / Write / Execute / Discover / Write-Attributes / Observe（随注册或连接失效自动结束）、TLV / SenML JSON / SenML CBOR / Text / Opaque 编解码、DTLS-PSK 与 CID、PSK 身份与 endpoint 绑定校验），与 Leshan demo client 2.0.0-M18 互通测试（build tag `spike`，`make spike-lwm2m`）；结论写入 ADR-0021；`.golangci.yml` 与测试规范登记 build tag `spike`。
- 改动记录 `docs/0009-pkg-messaging.md`。
- 消息基础库（0009）：`pkg/mq`（连接与重连指标、§5.4 全部标准 stream 与 `EnsureStreams` / `VerifyStreams`、subject 构造与 fnv-1a 分区、带 CloudEvents 头 / `Nats-Msg-Id` / traceparent 的发布器（同步、异步批量、core、Request/Reply）、实现结果语义表与 DLQ / MAX_DELIVERIES 通告补转 / 追踪续接 / 指标 / drain、按批拉取并为排队消息续期的消费者组件）、`pkg/mq/outbox`（嵌入 DDL、事务内写入、选主 relay、失败记录指数退避与隔离 / `Requeue`）、`pkg/mq/inbox`（区分处理中与已完成的 Valkey / 内存去重，PostgreSQL 事务内去重）、`pkg/leader`（NATS KV 选主、续约、fencing、让出）；测试辅助 `pkg/testutil/mqtest`；规范 MQ-06 / MQ-42 / MQ-48 / MQ-58 / MQ-73 与指标表补充。
- 改动记录 `docs/0016-spike-gb28181-zlm.md`：P0 技术验证③。`test/spike/gb28181/` 用 sipgo v1.7.2 实现 GB28181 平台与模拟设备（REGISTER 摘要认证、心跳、GB2312 MANSCDP 目录、INVITE 点播；nonce 绑定信令源且一次性使用以防重放，MESSAGE / BYE 校验注册源地址），两个 ZLMediaKit 实例收发 PS 流，验证 UDP、TCP 被动、TCP 主动三种媒体模式的在线与 HTTP-FLV 播放；`make spike-gb28181`（独立 compose 项目 `iot-spike-gb28181`，结束后清理）；测试规范 TEST-47 补充 `make spike-gb28181`；结论写入 ADR-0022 `docs/adr/0022-gb28181-sipgo-zlm-verification.md`（状态：提议）。
- 改动记录 `docs/0017-spike-mochi-jetstream-puback.md`：技术验证①——`test/spike/mqtt` 基于 mochi-mqtt v2.7.9 的接入节点原型（OnPublish 提交 UPLINK：none / nowait / sync / pipelined 四种提交方式与 nack / withhold 两种失败策略；Valkey 会话注册表的 INCR epoch + Lua CAS 写入与删除、经 `iot.node.{node}.ctl` 的跨节点踢线、上线复核与周期对账；`iot.down.{node}` 下行与 OnQosComplete「已送达」回执、按设备 Receive Maximum 的下行预检（规避 mochi 暂存下行延迟写出后删出 inflight 的缺陷）；被取代连接的上行 / 下行隔离；mochi 报文标识符冲突的钩子规避；可控故障代理），单元测试随 `make test` 运行，技术验证用例与基准矩阵（build tag `spike`，testcontainers `nats:2.15.2` / `valkey/valkey:8.1.11`）由 `make spike-mqtt` 运行；结论写入 ADR-0020（QoS1 批量异步提交、B1 否定确认、零丢失与 `Nats-Msg-Id` / processor 去重分工的实测、会话接管落地约定、fork mochi 到 `third_party/` 及必需补丁）；同步修订设计文档 §5.7 / §5.8 与设备接入协议规范 2.10、4.8、11.7 节及附录。
- 改动记录 `docs/0018-docker-build-and-iotctl.md`：统一镜像构建与运维命令行 iotctl（0004 §3.5.1 G，示例服务除外）。
  - 统一镜像构建：`deploy/docker/Dockerfile`（多阶段，build 阶段 `golang:1.27.3-alpine3.24`、运行阶段 `gcr.io/distroless/static-debian13:nonroot`，均按 digest 固定；`GOWORK=off`、`CGO_ENABLED=0`、交叉编译多架构、BuildKit 缓存；`USER 65532:65532`，只读根文件系统可运行；ldflags 版本信息与 OCI 标签）、`scripts/docker-build.sh`（按 go.mod 本地 replace 递归求模块闭包，只打包所需模块中 `git ls-files` 列出的文件为构建上下文，被忽略的本地文件不会进入；`IMAGE_REPO`、`IMAGE_TAG`、`PLATFORMS`、`PUSH`；构建后以 `--read-only --cap-drop ALL` 运行 `version` 校验）、根目录 `.dockerignore`；`make docker` / `make docker SVC=iotctl` 可用，CI build job 增加 `make docker`。
  - 新模块 `apps/iotctl`（加入 `go.work`）：`kek`（本地 keyring 文件 / OpenBao Transit 的初始化、轮换、退役（检查 `dek-store.json` 中没有仍由该版本包裹的 DEK），`rewrap` 升级平台 CA 密钥库的 wrapped DEK）、`jwt`（Ed25519 签名密钥、JWKS 与清单，两阶段轮换 rotate → activate → retire）、`ca`（平台根 CA / 中间 CA，ECDSA P-256，私钥经 `pkg/crypto` Envelope 信封加密落盘，根 CA 不设路径长度限制以保证根轮换后只信任旧根的设备可经交叉证书验证终端证书，中间 CA 轮换、根 CA 轮换含交叉证书、按签发关系排序的退役，`verify` 校验 `ca-chain.pem` 与清单一致并用内存中的临时终端证书验证真实链，失败的操作自动回滚）、`tdengine`（TD-06～TD-09 的版本化库计划 v1，dev / prod profile，幂等建库并报告参数差异）、`seed`（可插拔步骤框架：依赖拓扑排序、`--only` / `--skip` / `--dry-run`）、`health`（服务 `/readyz` 与 PostgreSQL / Valkey / NATS / TDengine / HTTP 探测，`--wait`、`--json`，错误信息中的 URL 去掉 userinfo 与查询串）、`migrate`（本地 / 裸机部署时透传到服务二进制的 `migrate` 子命令）、`version`；秘密只写 0600 文件、原子写入、默认拒绝覆盖，绝不打印；配置示例 `configs/iotctl/dev.yaml`。
  - `make iotctl`、`make seed`（初始化本地全栈的 TDengine 库并执行种子步骤）、`make e2e`（`test/e2e` 骨架与 compose 依赖健康冒烟用例，连接参数由 `deploy/compose/.env` 映射为 `IOT_E2E_*`）；`make build` 产出 `bin/iotctl`。
  - 文档 `docs/ops/iotctl.md`、`docs/ops/container-images.md`；README、CONTRIBUTING、测试规范中的命令现状同步更新。
- 改动记录 `docs/0019-p0-acceptance.md`：P0 总验收（设计文档 §10、0004 §3.5.1 / §3.5.2 逐项结论与证据，所有者待决事项与进入 P1 的前置条件）。
  - 可观测性示例服务 `obsdemo`（`test/cmd/obsdemo`、`test/obsdemo`）：`pkg/app` + `pkg/grpcx` + `pkg/httpx` 实现 `iot.testing.v1.EchoService`，grpc-gateway 经回环 gRPC 连接转码 REST；演示认证用 `pkg/authn` 签发内部主体令牌、`pkg/authz` 鉴权；gRPC / HTTP / 业务延迟直方图带 `trace_id` exemplar，日志带 `trace_id`；`probe` 子命令供 distroless 镜像的 healthcheck 使用。
  - compose `demo` profile 运行 obsdemo（只读根文件系统、丢弃 capabilities、`_FILE` secret），Prometheus 以 DNS 服务发现抓取（`iot-demo` 任务），Grafana 看板「IoT 平台 / 示例服务 obsdemo」（UID `iot-obsdemo`）；`make up` 先构建示例服务镜像并纳入 demo profile，新增 `make docker-demo`。
  - `scripts/verify-observability.sh` 与 `make verify-obs`：经 Grafana 数据源代理验证 exemplar → Tempo 追踪 → Loki 日志关联、span-metrics / service-graph 与数据源关联配置。
  - `deploy/docker/Dockerfile` 新增 `MAIN` 构建参数，`scripts/docker-build.sh` 支持 `test/cmd/<名称>` 目标；`make e2e` 新增示例服务 REST 用例。
- 改动记录 `docs/0021-p0-completion-handoff.md`：P0 完成后的项目交接（完成情况、所有者待决事项、遗留问题汇总 L-xx、P1 起步方式、环境与踩坑记录），取代 0004 的进度与待办部分。
- 改动记录 `docs/0022-bump-go-directive-1-27-3.md` 与 ADR-0024。
- 改动记录 `docs/0023-pkg-p1-prereq.md`：P1 首个服务接入前的 pkg 补强（0021 L-10、L-11、L-41）。
  - `pkg/app`：新增幂等的 `(*App).Close(ctx)`，供 `app.New` 之后、`Run` 之前装配失败时逆序执行已登记的 `OnStop` 清理并关闭管理端口与追踪导出；与 `Run` 收尾共用同一段释放逻辑，`Run` 结束后调用为无操作，`Close` 之后 `Run` 返回错误。`test/obsdemo` 装配失败时调用 `Close`；LAY-32 与装配示意同步。
  - `pkg/app/cli`：内置 `probe` 子命令（`--url` 默认 `http://127.0.0.1:9090/readyz`、`--timeout` 默认 3s，可由 `Spec.ProbeURL` 改默认地址；2xx 退出码为 0，不跟随重定向），供 distroless 镜像的容器 healthcheck 使用；obsdemo 改用内置版本，compose 中的用法不变；`docs/ops/container-images.md` 补充说明。
- 改动记录 `docs/0024-iam-design-and-contracts.md`：P1 iam 设计与契约冻结——服务设计文档 `docs/design/iam.md`；`api/proto/iot/iam/v1`（12 个 gRPC 服务、`IamErrorReason`、领域事件载荷）；全平台审计消息 `iot.event.v1.AuditRecord`；字段敏感级别注解 `(iot.common.v1.sensitivity)`；ADR-0025～0028（登录标识与租户路由、会话 / refresh 令牌族与吊销分发、内部主体令牌密钥、业务审计管道）；NATS 规范（两项缓存失效广播例外、「只追加写入」幂等手段、发布权归属与 data-api 重放例外）与总体设计 §5.5 的 iam 登记；SEC-41 改为「服务端不保存可直接使用的 refresh token」；iam 事件的二进制样例与 api 模块解码测试（TEST-37）；登记 SEC-43（管理员 MFA，截止 P4）、TEST-40、API-121 自助方法与 DoD Helm 四项偏差。
- 改动记录 `docs/0026-pkg-identity-authz-hardening.md`（iam 前置 P-A1）：`pkg/principal` 的 `htid`（代租户的操作者租户）与 `IssuedBy`；`pkg/authn` 的用户令牌 `uv` 声明、`orgs` 上限 50、内部令牌 kid 策略（kid 绑定允许的主体类型与服务名，ADR-0027）与只含公钥的校验方配置、iam 专用受众 `iot-internal-iam`；`pkg/authz` 的「模式覆盖模式」、带跳变上限的权限版本观测、`CreatedBy`；`pkg/grpcx` 的客户端信息可信判定与透传（SEC-67）；`pkg/mq` 的连接事件钩子；新包 `pkg/iamclient`（iam 内部接口客户端、部门展开缓存、权限 / AK 缓存失效广播订阅器）。
- 改动记录 `docs/0027-pkg-audit-and-partition-grants.md`（iam 前置 P-A2）：新包 `pkg/audit`（在业务事务内经 outbox 写入统一的 `AuditRecord`；ID 与发生时间同一次时钟读数；操作者从主体派生或显式指定；按 `(iot.common.v1.sensitivity)` 脱敏与 32 KiB 截断；跨租户副本 ID 派生，ADR-0028）；`idgen.NewV7At`；`pkg/db` 分区表新建分区时的权限语句（只追加表撤销应用账号的 UPDATE / DELETE / TRUNCATE，N-3）。
- 改动记录 `docs/0028-iam-skeleton-schema-shared-ports.md`（iam T1）：新模块 `services/iam`——入口与运维子命令、完整配置、组合根（四类连接池、Valkey、NATS、KMS、令牌密钥集，outbox relay、权限广播订阅、partman、平台目录同步组件，服务主体调用方白名单鉴权，JWKS）；全部表结构迁移（14 张表、RLS、COMMENT、按月分区、只追加授权）；领域错误、领域事件、三类版本与令牌失效、会话吊销与负责人应用联动、安全策略模型、功能开关、平台目录（菜单、内置角色模板、套餐）与同步；DEKStore、Valkey 登录状态、AIP-160 过滤与分页等共享机制；`InternalService.ResolveRolePermissions`。
- 改动记录 `docs/0034-iam-audit-and-dek-rewrap.md`（iam T6）：`iam-audit` 消费者（校验、幂等落库、平台租户副本、跨租户主键冲突判定）；`AuditService` 审计日志与登录日志查询（键集游标，时间窗绑定到游标）；`iam dek rewrap`（先清理孤儿 DEK 再重新包装，写平台级审计）；iam 启动时同时校验 DLQ stream。

### Changed

- Compose 和 Helm 默认启用常规上报的遥测日志。Compose 首次启动会等待读者就绪后打开全部分区。Helm 部署须先用 iotctl 建流，升级完成后执行首次引导。暂停时执行 `iotctl nats telemetry close --all --execute`，重启保留分区选择。详见[启用与回退手册](docs/ops/telemetry-log.md)。

- **设备协议 v1.0 收紧批量上报限制。** `batch/post` 校时合并后，任一采样组超过 8,192 个展开字段，整条请求按 413 拒绝，属性与设备事件均不写入。透传按批量元素判定。升级前核对设备与脚本，P2 兼容模式须先排空。计数与迁移说明见 [0339](docs/0339-batch-field-budget.md)。
- **设备协议 v1.0 收紧属性上报限制。** `property/post` 超过 8,192 个展开字段时按 413 拒绝，不写入属性。`property/get` 的应答超限时指令照常完成，但不写入其中的属性，并留下异常追踪。此前这类上报会使同一分区的窗口规则停止判断。升级要求与批量上报相同，见 [0383](docs/0383-property-field-budget.md)。
- **REST 查询参数和路径参数的整数格式收紧。** 不再接受前导 `+` 和前导零，例如 `+1`、`010`，返回 400。`updateMask` 的路径除 snake_case 外，也可使用 lowerCamelCase。详见 [0324](docs/0324-go-modules-upgrade.md)。
- data-writer 按接收时刻逐点检查属性与事件。30 天档位只接收最近 28 天的补传，其他档位同样预留两天。原始数据分析与导出的完整性下界后移一天。过早的设备日志改用接收时间保留，见 [0316](docs/0316-device-archives.md)。
- **IAM 权限目录升至第 9 版。** 第 8 版的长期授权仍可续租。内置角色新增权限后，有些自定义管理角色将无法再分配对应的内置角色或编辑持有该角色的用户。租户管理员请按[模板增量](docs/design/p4-iam.md#82-管理接口)逐项复核。企业版默认启用 OIDC 与 LDAP 套餐功能，其他套餐可按租户覆盖。部署配置的 `features` 仅保留默认关闭的 `tenant_purge`。
- **REST PATCH 清空字段需要显式掩码。** 省略查询参数 `updateMask` 时，网关不再从请求体推断掩码，空字符串、`false` 等零值不会覆盖原值。清空产品描述应同时传 `?updateMask=description` 和 `{"description":""}`。详见 [0121](docs/0121-patch-update-mask.md)。
- **IAM 目录升级至 7。** 内置模板加入会话、指令和数据查询权限。缺少新增权限的自定义管理角色无法继续分配相应的 `tenant_admin` 或 `tenant_viewer`，也可能无法编辑持有这些角色的用户。租户管理员应按[模板差异](docs/ops/p2-upgrade.md#2-租户管理员核对角色)逐资源复核。
- **REST 请求体在完整的 JSON 之后不能再有内容。** 除空白外的多余内容返回 400，此前被忽略。详见 [0323](docs/0323-dev-tools-upgrade.md)。
- PKI 将证书查询就绪与签发可用性分开。KMS 故障时查询仍可用，签发监控改看逐副本的 `iot_pki_signer_ready`。网关对 command 后端默认等待 33 秒，超时后应先查询指令记录。
- **报文日志默认只记录异常报文。** `GET /api/v1/devices/{id}/messageLogs` 只返回处理失败、应答编码失败、部分数据点被丢弃、重复和在线调试注入的报文，不再返回处理成功的报文。`GET /api/v1/messageTraces/{mid}` 查询成功的属性上报、自定义 Topic 上行或指令应答时返回 `MESSAGE_TRACE_NOT_FOUND`；查询指令时成功的应答不出现在 `messageLogs` 中，应答码与输出见 `commandLog`。确认数据是否处理成功应查属性历史或事件记录；联调需要逐条查看时，开启产品的 `runtime.debugEnabled`，生效后处理的报文全部记录并保存原文，联调结束后关闭。详见 [ADR-0054](docs/adr/0054-exception-only-message-traces.md)。

- `make ci` 并行执行互不依赖的检查；golangci-lint 与单元测试一次覆盖工作区全部模块，单元测试覆盖率输出到 `.cache/cover/workspace.out`；Mermaid 校验在同一浏览器页面内连续渲染，并拒绝空图与未闭合的围栏（0188）。
- 提交信息规则：header 只用英文，正文必须用中文写明背景、改动与验证，脚注必须用 `Refs:` 引用改动记录；由 `scripts/check-commit-msg.sh` 在提交钩子和 CI 中校验（0186）。
- `.golangci.yml`：biz 层 depguard 增加 `google.golang.org/protobuf` 与封装基础设施的 pkg 包（`pkg/db`、`pkg/mq`、`pkg/crypto`、`pkg/authn` 等），LAY-22 由评审保证改为工具强制（0028）。
- `pkg/grpcx`：方法未声明 `principal_types` 时，internal 方法只允许 SERVICE，其他方法只允许 USER 与 APP（API-121，此前允许 USER、APP、SERVICE）；`pkg/authz`：「仅本人」数据范围的 `ScopeFilter.CreatorID` 改为带类型前缀的 `created_by` 比较值（如 `user:<id>`，PG-15）（0026）。
- P1 iam 设计收尾（改动记录 `docs/0025-iam-design-finalization.md`）：ADR-0025～0028 改为「已接受」，`docs/design/iam.md` 状态改为「已批准」，实现任务编号顺延为 0026～0034；Q3：PG-12 / PG-27 写明平台级表不含 `tenant_id`；Q8：API-121 规定 `principal_types` 为空时 internal 方法只允许 SERVICE、其他方法只允许 USER 与 APP（`pkg/grpcx` 收紧在 P-A1）；Q9：P1 菜单目录集中在 iam；API-121 与 AGENTS.md §6 新增「本人自助方法」形态（关闭 0024 登记的偏差）；新增 API-113（资源消息零值校验）并修正 Device 模板；`api-design.md` 的 `buf.yaml` / `api-linter.yaml` 摘录与仓库文件一致、注解摘录补 `sensitivity`；PG-15 改为 `app:<应用 ID>`。
- 全仓 `go` 指令由 `go 1.27.0` + `toolchain go1.27.3` 改为 `go 1.27.3`，删除多余的 `toolchain` 行；ADR-0024 取代 ADR-0003（0022）。`sdk/device-go` 外部使用者的最低 Go 版本相应提高到 1.27.3。

### Removed

- scheduler 删除从未启用的内部接口 `ScheduleTimerIntents`、权限码 `scheduler:timer:scheduleIntents` 和登记回执表 `timer_receipt`。配置中授予过该权限码的部署须先移除，否则 scheduler 拒绝启动。见 [0395](docs/0395-remove-timer-intents.md)。

### Fixed

- 离线时长告警从本版本起真正发出。此前规则服务在发出告警之前用断开时刻核对设备是否仍然离线，而设备服务与规则服务保存的时间精度不同，绝大多数告警因此被跳过，执行记录显示 `CONNECTIVITY_CHANGED`。现在按会话代与连接状态核对，设备服务的记录落后时稍后重试。以前跳过的告警不会补发，升级时已经离线、告警又被跳过的设备，要等下次重新上线再离线才会告警，见 [0390](docs/0390-rule-gap-reset.md)。
- 规则服务漏掉上报后不再停止判断。窗口从缺口之后自动重新计时，已触发的告警保持原状态，设备一直沉默时缺报仍会告警。认得出设备的丢失只影响这台设备，认不出时才影响整个分区。连续次数条件会从 0 重新累计，同一次持续异常可能再触发一次。processor 与规则服务的升级没有先后要求，旧版规则副本全部退出约 2 分钟后，此前已经停止的窗口自动恢复，不需要停用再启用。新增告警 `IotRuleSourceGap` 与 `IotRuleSourceSealed`。指标 `iot_rule_catalog_blocked_total` 此前归为 `other` 的原因现在单独列出，按 `reason="other"` 写的查询需要调整，见 [0390](docs/0390-rule-gap-reset.md)。
- `EVENTS_{p}`、`DOMAIN` 或 `TIMERS` 重建、更换来源代，或者连错 NATS 之后，规则服务可以恢复。新增 `rule source-recovery inspect|apply`：先核对，再按摘要解除封存，把中间一段记为缺口，窗口重新计时。使用 `rule-eval` 已有的账号，没有新增配置。执行前须先升级全部 `rule-eval`，改正过 NATS 地址时还要先滚动重启，步骤见[处置手册](docs/ops/runbooks/rule/iot-rule-source-sealed.md)与 [0391](docs/0391-rule-source-recovery.md)。
- 规则服务可以接收结构体、数组和事件参数中超出 int64 范围的浮点数，正负都包括。此前一条这样的合规上报就会使同一分区的窗口规则停止判断，见 [0383](docs/0383-property-field-budget.md)。
- 接入节点被回收后，旧实例不再因 Valkey 换主丢失墓碑或长时间停顿而重新取得租约，避免设备实际在线却一直显示离线。回收者等墓碑在从库落盘后才清理会话，从库不可用时回收推迟。宕机节点残留的会话条目也不再压掉离线事件。升级 processor 前须先为 Valkey 用户 `processor` 增加 `%R~iot:node:index`，`registry.wait_replicas` 须等于每个分片的从库数，见 [0386](docs/0386-connector-lease.md)。
- 死信写不进去时不再丢失消息。原消息留在流中反复重试，DLQ 恢复后自动补写，不依赖服务端通告。升级时先执行 `iotctl nats init`，再滚动服务，最后收紧 NATS 授权，步骤见 [iotctl 手册](docs/ops/iotctl.md#74-取消服务端投递上限)。指标 `iot_mq_dlq_unconfirmed_total` 去掉 `stage` 标签，死信原因不再有 `max_deliver_advisory`，见 [0387](docs/0387-dead-letter-hold.md)。
- 指令归档不再被迟到的旧写入覆盖。`cmd_log` 改为每个修订保存一行，新增列 `command_mid`，data-writer 的全部副本同时写入。升级时须先停止全部旧版 data-writer 再启动新版，最后收紧 NATS 授权，步骤见 [iotctl 手册](docs/ops/iotctl.md#74-取消服务端投递上限)。升级前归档的指令不再出现在消息追踪中，随保留期清除，指令查询接口不受影响。配置 `writer.cmdlog_batch_timeout` 和 `writer.cmdlog_read_timeout` 已删除，见 [0388](docs/0388-command-archive.md)。
- processor 将 `batch/post` 中校时点与显式上报的同毫秒属性点合并到同一组，两个空 struct 合并后仍为 `{}`。P2 兼容模式升级和回滚前须按 [processor 发布与回滚](docs/design/processor.md#18-发布与回滚)排空原版本的消息，见 [0337](docs/0337-batch-millisecond.md)。
- 托管订阅的 WebSocket 客户端读到拉取响应后立即再次拉取，不再偶发收到 `CONFLICT`（0326）。
- 物模型在试算和发布时检查数值镜像列数，累计最多 4088 个数值列，含已废弃的列。属性表仍可容纳 4092 个混合类型的属性列，见 [0314](docs/0314-mirror-budget.md)。
- scheduler 对同一版本的重复登记以首次登记为准。未到期返回原 `fire_id`，已到期返回 `SUPERSEDED`，改到期时间或载荷必须升版。此前重试可能丢失已到期的触发或多出一次触发，设备上线瞬间入队的指令也可能漏发。全部 scheduler 副本升级后生效，见 [0385](docs/0385-timer-first-content.md)。
- 服务调用（含透传产品）的写出结果未知后不再自动重发，避免设备重启或去重记录过期、淘汰后重复执行。平台等待送达回执或应答。一直没有时，指令有效期先到置 `STATE_EXPIRED`，首次可能写出后先满十分钟置 `STATE_FAILED`，原因 `COMMAND_DELIVERY_UNKNOWN`，由调用方核实后决定是否重新调用。首次结果未知的异步服务调用返回 `STATE_CREATED`，此前为 `STATE_QUEUED`。属性设置、属性获取和自定义下行仍会重发，但排队中满十分钟仍未确认的会直接失败，不再等设备上线。指令以任何终态结束后，首次到达的应答都会补记，状态不变，此前只有 `STATE_TIMEOUT` 会补记。command 与 NATS 断开期间不发送指令，异步指令在恢复后重试。全部 command 副本升级后生效，见 [0389](docs/0389-offline-command-dedup.md)。
- script 的执行子进程不再因 Go 运行时缺陷（golang/go#81759）偶发停住，父进程繁忙时也不再把已写出的结果判为超时。此前合规脚本可能因此得到 6802（0185）。
- connector 把设备上线后的首次认证复核分散到整个周期。此前大批设备同时上线，5 分钟后会再次集中访问 device，复核的最长间隔不变（0192）。
- apigw 使用吊销记录有效期和租户状态同步水位判断 JetStream 消费缺口，减少长时间没有租户变更时副本重启触发的误重建。

- `pkg/crypto`：`Envelope` 加载 DEK 时，唯一的调用方取消会使加载结果不进入缓存，调用方查缓存未命中后另一次加载恰好完成时也会重复加载，导致 `TestEnvelopeLoadDetachedFromCaller` 偶发失败；缓存改为在合并的加载函数内复查与写入（0028）。
- `pkg/httpx`：grpc-gateway 中间件取不到路由模板（`runtime.HTTPPathPattern` 要到生成的 handler 内才设置），HTTP 指标与访问日志的 `route` 恒为 `unmatched`；改为在取不到时由 `runtime.HTTPPattern` 还原模板（0019）。
- `pkg/httpx`：`Tracing` 的 span 名在路由匹配前就已确定，恒为「方法 unmatched」；改为在内层返回后按路由模板更新 span 名并设置 `http.route`，并与 `Metrics` 共用路由容器，使推荐顺序 RequestID → Tracing → Metrics 下 HTTP 指标带 exemplar；`Tracing` 新增可选的 otelhttp 选项参数（0019）。
- `scripts/check-change-record.sh --staged` 在 `git commit --amend` 与同一分支的后续提交上误拦：当前分支相对 `merge-base(main)`（可用 `CHANGE_RECORD_BASE` 指定基线）已新增改动记录时放行（0013）。
- P0 审计收尾（0020）：补齐 `test/go.mod` 间接依赖；`make lint` 新增 `lint-tidy` 检查 go.mod 整理；测试类目标的临时文件改写到 `./tmp/gotest`；设计文档 §4 / §5.5 与 ADR-0023 及实际 Valkey key 前缀对齐。
- `pkg/authn`：`RemoteJWKS` 的调用方按旧缓存快照判断需要拉取、而另一次拉取恰好在其进入 singleflight 前完成时，会突破 `MinRefreshInterval`（或失败退避）重复拉取，导致 `TestRemoteJWKSCallerCancelDuringFetch` 偶发失败；按需刷新改为在合并后的拉取函数内复查拉取间隔（0023，L-41）。

### Security

- P2 分开部署时序读写单元、凭据和 taosAdapter。TDengine 社区版的查询通道仍可能写入或覆盖数据。按 [ADR-0046](docs/adr/0046-tdengine-reader-write-risk-acceptance.md) 完成全部补偿措施和测试后方可在生产环境上线 data-api。

- 内部主体令牌校验支持按 kid 限定主体类型与服务名：业务服务被攻破后不能伪造用户、平台管理员或其他服务（ADR-0027，0026）。
- 新增 SEC-67：客户端 IP 只由入口网关按可信代理规则自右向左还原，转发前删除客户端自带的转发头，内部服务不读取 `X-Forwarded-For`、不可信来源不参与 IP 白名单判定（0025）。
- 将 `api`、`pkg`、`tools` 模块的 `golang.org/x/net` 从 v0.61.0 升级到 v0.62.0，修复 trivy 报告的 CVE-2026-78661（`x/net/html` 拒绝服务，HIGH；govulncheck 判定当前代码不可达）（0012）。
