# 0093 P1 身份与模型验收、遗留事项核对及 P2 交接

| 项目 | 内容 |
|---|---|
| 编号 | 0093 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [阶段目标](architecture/platform-design.md#10-分阶段实施)、[P0 交接](0021-p0-completion-handoff.md)、[完成定义](standards/definition-of-done.md) |

## 一、计划

### 1.1 背景与目标

以仓库可重复的命令和验证数据核定 P1 的技术交付范围，给出本地验收证据、后续责任和进入 P2 的明确边界。

### 1.2 范围

核对 T8、P1 五个服务、P0 的 P1 遗留项和服务附录，更新首页、当前标准与运维导航，记录需要所有者或架构组确认的事项。不改写历史改动记录或已接受 ADR，不发布、不替代人工审批。

### 1.3 方案要点

按平台设计第 10 节逐项映射真实用例。用隔离环境从空卷启动并复用，再在原开发环境核验；汇总覆盖、生成代码、依赖、容器、部署和监控结果。将已交付内容与后续阶段的依赖分开登记。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、apigw、product、device、pki 与 iotctl 验收 |
| API / proto | 核对冻结契约 |
| 数据库 / 迁移 | 验证迁移、引导与重跑，不改历史 SQL |
| 事件契约 | 验证现有消息与重投行为 |
| 配置 / 部署 | 同步 README、设计与部署入口，验证现有配置 |

### 1.5 风险与回滚

使用隔离项目运行破坏性清理场景，仅回收该项目的临时卷。既有开发栈保留数据和密钥。文档如需订正，按证据更新并前滚。

### 1.6 验证方式

执行 make ci、make test-integration、覆盖率门禁、生成漂移与兼容检查、构建与安全检查。核实 seed 复跑、smoke、全量 e2e 无跳过、监控关联、告警、值班手册、镜像及本地提交记录。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0093-p1-completion-handoff.md` | 本记录 |
| 修改 | `README.md`、`CONTRIBUTING.md` | 补齐服务、阶段入口、部署与验收命令 |
| 修改 | `docs/design/iam.md`、`docs/design/product.md` | 按已交付实现修订服务附录，标出后续接入项 |
| 修改 | `docs/ops/iotctl.md`、`docs/ops/local-environment.md` | 校准种子预览与本地 e2e 说明 |
| 修改 | `docs/ops/runbooks/apigw/iot-apigw-{availability,latency}-budget-burn.md`、`docs/ops/runbooks/infra/iot-infra-valkey-memory-high.md` | 将两档告警的实际触发条件和处置说明写入值班手册 |
| 修改 | `docs/standards/{README,definition-of-done,git-workflow}.md` | 同步质量门禁、托管工作流和部署检查的实际入口 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

核对告警时发现 3 份手册遗漏同名告警的其他级别，已对照 Prometheus 中执行的规则修订。核对 0091 SQL 清单后另行安排 IAM、product、device 的兼容扩展及滚动升级验证。本记录保留扩展前的验收基线。隔离环境首轮观测检查另发现 Grafana 启动时后台更新插件会中断数据源，已单列后续任务。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `make build`、`make security` | 五个服务与 iotctl 使用 Go 1.27.5 构建。11 个工作区模块漏洞检查和许可证检查通过 |
| `make check-generated`、`make lint-breaking` | 103 个错误码全局唯一，生成目录无漂移。以临时分支分别指向 `744317b` 和 `9cce1e0`，buf 兼容性检查通过 |
| `make lint-helm`、`promtool check rules`、`promtool test rules` | Helm 4.3.3 模板与 Go 配置装配通过。224 条规则校验通过，7 份规则测试全部成功 |
| 隔离空卷 `make up UP_TIMEOUT=600`，连续两次 `make seed`，`make smoke` | 22 个常驻容器健康，8 个初始化任务退出码为 0。演示租户、水泵产品与两台设备可复用，冒烟通过 21 项 |
| 隔离环境 `make verify-obs` | 首次执行与 Grafana 后台更新 Prometheus 插件重叠，数据源健康检查返回 404，其余 14 项成功。日志确认插件重新注册后，重跑 15 项通过。已单独安排冷启动修复 |
| 隔离环境 `make e2e`、`scripts/check-e2e-results.sh` | 2 个包，7 个顶层用例。计入子测试 81 项全过，无跳过。任务清理前在只读事务核验千行 CSV 行号连续且无重复 |
| 业务端点与接口文档 | 五服务各自的 `healthz`、`readyz`、`buildinfo`、`metrics` 响应正常。网关 Swagger UI 可用，92 条路径、128 个公开操作，无内部路径。JWKS 与 IAM 相同，GET、HEAD 与未命中请求的计数和延迟标签分别正确 |
| 五服务的业务链路 | 在 Prometheus 的 e2e 时间窗中从网关 HTTP、各服务 gRPC 延迟直方图分别抽查 3 条 exemplar，均命中相同 ID 的 Tempo 追踪和 Loki 日志。补验 apigw、pki、device 的跨服务链路，抽样未检出私钥、CSR 或证书正文 |
| Grafana、Prometheus 和 JetStream 现场核验 | 查询 6 个看板的 282 个目标表达式并比对已部署的看板。核对 114 条告警、96 份手册、282 条手册查询和 14 个 SLO，表达式可执行，无流量序列允许为空。12 条流均为每条 8 GiB，19 条 MQ 规则正常，检查时无 MQ 告警 |
| Trivy 0.76.2 | 按 CI 的高危、严重级别及 `--ignore-unfixed` 条件扫描暂存区文件的依赖、密钥与配置，另查 7 个本地镜像的漏洞与密钥，均无阻断项 |
| `make lint-commits BASE=744317b`、`git diff --check 744317b..HEAD` | T8 至 0092 的 18 个提交通过 |
| `make test-integration`、`make cover-diff` | 通过 CI 后按模块分三组并行执行集成测试，11 个模块均通过，合并 11 份覆盖文件。相对 `744317b` 的变更行覆盖率 89.16%（2904/3257），相对 `9cce1e0` 为 93.83%（34537/36809） |
| 原开发栈 `make up`、重载 Prometheus 和 Alertmanager、两次 `make seed`、`make smoke`、`make verify-obs`、`make e2e` | 14 个卷名称与创建时间保持不变，原有密钥与证书经 DER 比对未改变。22 个常驻容器健康，8 个初始化任务成功，冒烟 21 项、示例观测 15 项、业务和依赖 e2e 81 项通过，无跳过。复核五服务端点、网关文档、看板、手册和各 3 条指标到追踪与日志的样本 |
| 本地文档链接、逐提交记录和 `gitleaks git --log-opts=744317b..HEAD --redact` | 抽取本次 13 个文档中的 296 个本地链接，路径与标题锚点检查通过。T8 至 0092 的每个提交各新增一份已完成记录，历史密钥扫描未发现泄漏 |
| `make ci` | 通过。308 个 Mermaid 图渲染成功，竞态单测及脚本回归通过。pkg 96.54%，protocol 98.89%，五服务业务层 93.27% 至 98.99%，密钥扫描通过。 |

### 2.4 遗留问题与后续事项

后续安排见 §3.4。交付以本地提交和可复现的验收命令为准，阶段评审、托管 CI 及正式发布仍由相应负责人决定。

## 三、交接内容

### 3.1 验收边界

[平台设计 §10](architecture/platform-design.md#10-分阶段实施) 的 P1 范围是 iam 核心、apigw、product、device 核心与 pki 基础。下表以通过网关的业务行为为入口，配合各服务的真实依赖测试。P1 的本地技术验收与仓库所有者、架构组的阶段评审分别留证。

| 验收项 | 已验证的行为 | 契约、实现与复现入口 |
|---|---|---|
| 登录、会话与权限 | 业务租户登录、首次改密、强制下线、租户封禁，RBAC、部门与本人数据范围，跨租户 BOLA 拒绝，代租户操作与审计 | [iam 设计](design/iam.md)、[服务部署](0035-iam-deploy-observability-integration.md)、[TestIAMOverGateway](../test/e2e/iam_test.go) |
| 网关与开放接口 | AK/SK 验签、凭据停用、限流、幂等、伪造头拒绝。公开文档与 JWKS 可用，内部方法不发布 REST 路由 | [apigw 设计](design/apigw.md)、[网关验收](0044-apigw-deploy-observability-e2e.md)、[TestGatewaySecurity](../test/e2e/security/apigw_test.go)、[JWKS 路由指标](0089-iam-jwks-route-observability.md) |
| 产品与物模型 | 发布与版本回溯，拒绝类型不兼容的修改，约束收紧需要确认，超行长预算在试算和发布时均可识别。覆盖模型导入、导出和复制 | [product 设计](design/product.md)、[服务部署](0055-product-deploy-observability-e2e.md)、[TestProductOverGateway](../test/e2e/product_test.go) |
| 设备与导入任务 | 创建、凭据重置、启停、分组、任务隔离、异步导入与导出逐项核对。千行 CSV 成功 997 行，两个重名和一个非法行可在错误明细定位。产品删除前按真实设备数判定，计数失败时拒绝删除 | [device 设计](design/device.md)、[T8 验收](0075-device-deploy-observability-e2e.md)、[TestDeviceOverGateway](../test/e2e/device_test.go) |
| 证书签发与吊销 | 导入密封的中间 CA，CSR 签发和代生成，私钥一次性交付，校验设备身份、同名重建、吊销事件、签名 CRL 与指纹查询。删除后重建的设备不能继承旧证书 | [pki 设计](design/pki.md)、[签发与持久化](0077-pki-service.md)、[网关与目录](0078-pki-apigw-iam-catalog.md)、[服务部署](0081-pki-deploy-observability-e2e.md)、[TestPKIOverGateway](../test/e2e/pki_test.go) |

[0090](0090-pki-authorization-matrix.md) 覆盖 PKI 的 5 个对外方法，[0092](0092-p1-rpc-permission-coverage.md) 补齐 iam、product、device 的 13 个方法在同租户缺少权限时的拒绝路径，并核对跨租户读写与任务边界。服务侧的授权检查与网关校验各自生效。业务租户经网关实际登录。平台租户开启验证码，[测试辅助函数](../test/e2e/iam_test.go)用本地密钥签发平台管理员测试令牌，平台管理员的交互式验证码登录不在这组端到端验证中。

### 3.2 复现与运维

1. 先按[本地环境](ops/local-environment.md)检查端口、版本与容量。旧环境对照 `deploy/compose/.env.example` 补齐缺少的键。对已有实例保留卷和密钥，在独立项目执行空卷验收。
2. 从仓库根目录执行 `make ci`、`make test-integration`。设置 `BASE` 后运行 `make cover-diff` 可合并单测与集成覆盖率。全阶段基线为 `9cce1e0`，本轮 T8 前基线为 `744317b`。
3. 依次执行 `make up UP_TIMEOUT=600`、两次单独的 `make seed`、`make smoke`、`make verify-obs`，最后按[验收手册](ops/p1-e2e.md)枚举并运行全部 e2e。核对清单时任一子用例跳过也判失败。`make verify-obs` 验证 obsdemo。五个业务服务另行在 Prometheus 查询带 `trace_id` 的延迟直方图样例，用同一 ID 在 Tempo 读取链路，在 Loki 按服务核对日志。
4. CI 的模板检查还需 `make lint-helm`。应用与迁移访问分开发布。空库的 IAM 引导及 PKI 导入应按 [Helm 手册](../deploy/helm/starling/README.md)单独授权。生产场景依赖真实的 SecretStore、网格及运维身份。

**隔离事件恢复。** [0085](0085-iotctl-outbox-requeue.md) 以真实 PostgreSQL、JetStream 验证发送失败、隔离、修复后重投与重复操作。运维人员先在 [iotctl 手册](ops/iotctl.md#14-恢复已隔离的-outbox-事件)确认目标服务、操作者、租户和消息 ID。默认只预览。平台租户按固定 ID 传 `--tenant-id`，仅无租户记录使用 `--platform`。执行需显式传 `--execute` 和 `--operator`。由原服务 relay 发布并沿用原 mid，消费端仍需幂等。业务消费者的 DLQ 重放是另一条流程。

### 3.3 P0 交接清单的 P1 部分

对照 [0021 §3.7](0021-p0-completion-handoff.md) 核定。跨阶段事项按已完成部分与后续使用方分开跟踪。

| 原编号 | P1 落点 | 后续归属 |
|---|---|---|
| L-05、L-07 | [0047](0047-protocol-tsl-topic.md) 与 [0060](0060-protocol-dsl-identity-tag.md) 实现 TSL 定义、Topic、DSL 与设备标识规则。网关交付聚合 OpenAPI、Swagger UI 和幂等处理 | 设备签名、Alink、运行时 TSL、SDK 和模拟器随 P2。OpenAPI 3 转换见网关 G-N-5 |
| L-10～L-12、L-41 | [0023](0023-pkg-p1-prereq.md) 补齐装配关闭、探针与 JWKS 竞态测试，[0089](0089-iam-jwks-route-observability.md) 为 ServeMux 路由回填模板 | 新增标准 HTTP 路由按 [OBS 规范](standards/observability.md) 接入 |
| L-13～L-17 | [授权与权限缓存](0026-pkg-identity-authz-hardening.md)、[审计与分区授权](0027-pkg-audit-and-partition-grants.md)、[DEK 存储](0058-iam-use-pkg-authz-dekstore.md)、网关吊销与内部主体校验、[开发材料拒绝策略](0082-staging-secret-policy.md)均已接入。IAM 的分区维护使用 leader 和独立连接，监控未来分区余量。[网关](design/apigw.md)不按 `perm_ver` 提前拒绝，权限版本由各服务的 `pkg/authz` 判断，对应 [ADR-0031 提议](adr/0031-apigw-state-loss-detection-and-recovery.md) | P4 在 `BeforeDrop` 接归档、完善审计防篡改。业务服务间的用户令牌仍共用受众，见 IAM N-13 |
| L-20～L-22、L-30 | 依使用方配置 Valkey、NATS 账号与权限。运维入口包括 [PG 初始化](0080-iotctl-pg-init.md)、[JetStream 初始化、容量与告警](0083-jetstream-capacity-alerts.md)、[隔离事件恢复](0085-iotctl-outbox-requeue.md)、[TDengine 账号核验](0086-iotctl-tdengine-accounts.md) | P2 为新调用方分配独立权限并接入消费者 DLQ 重放。P5 按真实峰值复核容量 |
| L-23～L-25 | 本地 TDengine 业务账号可独立核验。PKI 已接入密封包、受限导入和离线重新包装，IAM 有 [DEK 重包装](0034-iam-audit-and-dek-rewrap.md) | 社区版账号分离不能提供库级读写限制。P2 按 TD-55 部署查询隔离。P4 做字段重加密。PgBouncer 超时、其余服务 KEK 轮换与退役核对随生产部署落实 |
| L-26～L-27 | `iam bootstrap` 创建平台身份，`make seed` 写入演示租户、管理员、只读用户、水泵产品和两台设备。落地 [全栈工作流](0087-p1-e2e-workflow.md)、[Helm](0088-p1-service-helm.md)、[迁移和镜像检查](0091-deployment-lint.md)。数据访问按 ADR-0029 使用 GORM | 推送、镜像发布与托管 CI 首跑由所有者安排 |
| L-31～L-33、L-40 | 五个服务有设计、值班手册和 SLO。指标覆盖身份认证和 JWKS。已完成 [Go 安全补丁](0079-go-security-patch.md)、[第三方清单](0084-p1-third-party-inventory.md)、本地依赖和镜像扫描 | 制品分发时按[第三方许可核对流程](security/third-party-licenses.md)生成实际 SBOM 并准备适用材料 |

### 3.4 评审事项与下一阶段

**数据库。** [历史 SQL 清单](ops/deployment-lint.md#历史发现待评审)保存了 11 份旧迁移的 25 项整数类型提示。PG-52 禁止修改已合入迁移。15 个计数或排序字段按 PG-16 启动兼容扩展，分为 IAM 2 个、product 6 个、device 7 个。计数上限不变。新增列后先双写，保留旧列为读取与约束依据，待旧实例退出后再按 PG-56 分批回填并校验。切读、停写旧列和清理必须跨发布完成。其余 10 项包括 PG-63 要求的密钥版本、受限的配置值和目录版本，具体取值与历史告警仍由数据模型评审确认。

**管理员登录。** [IAM §14](design/iam.md#14-安全) 已登记 SEC-43 偏差。所有者将管理员 MFA（TOTP）安排到 P4。当前环境使用口令，平台侧在生产配置中强制登录来源网段，收紧锁定和会话策略，设置专门告警并要求每周复核审计。P4 前任何生产上线评审都必须重新核对这项偏差。

**人工决定。** [ADR 索引](adr/README.md)的 ADR-0019～0023、0031～0036、0039 仍为提议。尤其在 P2 接入前需核定 ADR-0020 的 MQTT 依赖维护方案和 ADR-0035 的认证缓存边界。仓库所有者和架构组保留阶段签收与 ADR 的决定权。生产网关文档开放策略、[平台审计员复核](ops/runbooks/iam/platform-admin-review.md)、托管 CI 启用、镜像仓库、授权、根目录 LICENSE 和[安全联系渠道](../SECURITY.md)也需要相应负责人确认。本轮未发布、推送或代签。

| 阶段 | 接手内容 |
|---|---|
| P2 核心数据链路 | 先冻结 connector-mqtt、processor、data、command 等依赖的 proto 和事件。复用 product 配置与存储结构、device 认证与目标查询、PKI 指纹绑定和签名 CRL。连接时比对不可变设备 ID，消费吊销并处置已连接会话。补齐状态事件生产授权（D-N-21）、读写隔离与 DLQ 重放。压测覆盖 10 万连接和每秒 1 万消息持续 30 分钟，以及重连、幂等和存储故障恢复 |
| P4 设备运维 | 动态注册、租户 CA、JITP、在线证书更新、审计归档与增强验收。同步补齐管理员 MFA、全量越权矩阵与 ZAP 验收 |
| P5 生产化 | [0068 的设备查询](0068-device-internal-auth-targets-identity.md)在 10 万设备、单页 1000 条、无索引条件 `tags.k:*` 下 P99 两次为 18.6 ms 和 22.77 ms，未稳定满足 20 ms 目标。按 [ADR-0038](adr/0038-no-leakproof-on-builtin-functions-under-rls.md)保留 RLS，按 G8 复测。另验证生产 Valkey 副本与隔离、Sloth 告警生成、集群密钥和网络策略、HA、容量、备份与恢复 |

其余后续事项沿用[总体设计的分阶段计划](architecture/platform-design.md#10-分阶段实施)和各服务附录，不将后续容量目标、生产演练或远程 CI 记为本地验收结果。
