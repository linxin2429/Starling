# 0055 P1 product T7：部署接入、可观测资产与 e2e

| 项目 | 内容 |
|---|---|
| 编号 | 0055 |
| 日期 | 2026-12-07 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) G4、G8、§4、§10、§11、§13、§15、§17、§18、§19（T7）、§20 Q7；[0046](0046-product-design-and-contracts.md)（设计与契约）；前序 [0049](0049-product-skeleton-schema-shared.md)（T1）～[0054](0054-apigw-product-backend-iam-catalog.md)（T6）；[0053](0053-product-internal-service-productclient.md) §2.5、[0054](0054-apigw-product-backend-iam-catalog.md) §2.4 交给 T7 的事项；参照 [0035](0035-iam-deploy-observability-integration.md)（iam T7）、[0044](0044-apigw-deploy-observability-e2e.md)（apigw T6）；[messaging-nats](standards/messaging-nats.md) §13；[observability](standards/observability.md) §2.3、§6；遗留 L-21、L-26（[0021](0021-p0-completion-handoff.md)） |

## 一、计划

### 1.1 背景与目标

T1～T6（0049～0054）已完成 product 的全部业务能力、内部接口、`pkg/productclient`，以及 apigw 的后端登记与 iam 目录登记，但 product 还不能在本地全栈中运行：compose 里没有 product，NATS 中 product 用户仍共用服务口令与宽松授权，apigw 已登记 `backends.product` 却没有可连接的后端；也没有看板、告警、SLO、runbook、服务级集成场景和经 apigw 的 REST e2e。T7 按设计第 19 节 T7 行补齐这些交付物，使 `make up` 拉起可用的 product、产品与物模型的北向 REST 全部经 apigw 访问，并满足 DoD 中部署、可观测与 e2e 相关的条目。

验收（§19 T7）：`make up && make e2e` 通过，含 P1 验收「物模型发布、兼容性与行长预算检查」（G4：发布成功、改类型被拒 `PRODUCT_TSL_INCOMPATIBLE`、超预算被拒 `PRODUCT_TSL_BUDGET_EXCEEDED`、收紧项需确认）；告警规则测试通过。

前序改动记录交给 T7 的事项全部在本任务处理：

| 来源 | 事项 | 处理 |
|---|---|---|
| 0053 §2.5 | `iot_productclient_*` 指标（含 `iot_productclient_refreshes_total{result}`）与告警 `IotProductClientRevisionRegression` 登记到 `observability.md` 与规则文件；e2e 场景覆盖内部接口 | 可观测资产；e2e 以下游服务的本地密钥（`devicedev1`、`datadev1`）签发服务令牌，经 product 的 gRPC 端口调用内部接口；服务级场景经 `pkg/productclient` 的缓存与广播 |
| 0054 §2.4（标注「暂缓」） | compose 中的 product 服务与 apigw `depends_on` | 部署接入 |
| 设计 §20 Q7 | 演示产品种子（L-26） | 按建议实现：`make seed` 在 iam 种子之后经 apigw REST 以 demo 租户管理员创建演示产品 |

### 1.2 范围

- 做（文件归属以设计第 19 节 T7 行为准）：
  - **部署接入**：
    - compose：`x-product` 公共段（只读根文件系统、`cap_drop: [ALL]`、`no-new-privileges`，非 secret 配置只来自挂载的 `configs/product.yaml`，secret 经 `IOT_PRODUCT_*_FILE` 注入）；一次性服务 `product-migrate`（依赖 PostgreSQL healthy）；常驻服务 `product`（demo profile，依赖 PostgreSQL、NATS healthy，`nats-init`、`product-migrate` 成功退出，iam healthy）；apigw `depends_on` product healthy；secret `product_kek`（`IOT_PRODUCT_KMS__LOCAL__KEYS_FILE`）、`nats_product_password`、`product_pagination_key`、`principal_productdev1_key`（product 的服务身份私钥）；product 挂载 apigw、device、data 的内部令牌公钥（`configs/product.yaml` 的 `principal_token.keys`）；nats 与 nats-box 注入 `IOT_NATS_PRODUCT_PASSWORD`。
    - Makefile：`COMPOSE_SECRET_VARS` 加 `nats_product_password`、`product_kek`、`product_pagination_key`；`COMPOSE_KEY_IDS` 已含 `productdev1`（核对，注释写明 product 挂载自己的私钥）；`DEMO_IMAGES` 加 product；`make e2e` 加 product `/readyz` 就绪检查与 `IOT_E2E_PRODUCT_GRPC_ADDR`、`IOT_E2E_KEYS_DIR`；`make seed` 在 iam 种子之后执行演示产品种子。
    - NATS：`PRODUCT_PERMISSIONS` 与独立口令 `IOT_NATS_PRODUCT_PASSWORD`（messaging-nats §13 product 行：`dom.product.>`、`audit.product.>`、JetStream 账号信息与 DOMAIN / AUDIT 的 stream 查询、leader KV `outbox.product`；订阅 `_INBOX.>` 与 `dom.iam.permission.changed`）。
    - `smoke.sh`：product 以独立口令连接、可调用已授权的 JetStream API；伪造 iam 领域事件、发布他人审计与死信、发布 `dlq.product.>`、订阅 `dom.device.>` 与 `dom.product.>`、删除 stream 均被拒。
    - 演示产品种子（Q7）：`deploy/compose/seed-product.sh`（bash + curl），经 apigw 以 demo 租户管理员登录，幂等地创建演示产品「演示水泵」（品类水泵的标准模板）、发布物模型 v1 并发布产品。
  - **可观测资产**：Prometheus 抓取任务 `product`（DNS SD，管理端口 9090，`service` 标签取服务名）；看板 `iot-product.json`（uid `iot-product`）；`product.rules.yaml`（设计第 15 节全部告警，三个 SLI 的记录规则与手写多窗口燃烧率告警）与 promtool 单测 `product.rules.test.yaml`；Sloth 规格 `slo/product.yaml`；`docs/ops/runbooks/product/` 每条告警一份 runbook 与索引；`observability.md` §2.3 登记 product 业务指标与 `iot_productclient_*`。
  - **测试与文档**：`test/integration/product`（进程内启动 product，PostgreSQL、NATS 由 testcontainers 提供，iam 内部接口由测试替身提供；内部令牌经 gRPC 走通建产品 → 编辑物模型 → 发布 → 内部接口读取 → 广播收到，`pkg/productclient` 的缓存经真实广播失效）；`test/e2e/product_test.go`（经 apigw REST：建产品、Topic 类、物模型发布成功 / 改类型被拒 / 超预算被拒 / 收紧项需确认 / 回溯、导入导出、复制、重置与查看密钥、BOLA、大物模型草稿同键重试 409 后经 `GetThingModelDraft` 确认；内部接口经 gRPC）；`test/go.mod` 依赖 `services/product`（服务级场景经公开入口启动）；`docs/ops/local-environment.md` 的 product 行与小节；设计 §20 Q7 的结论记在本记录 2.2（设计文档不在 T7 的文件归属内）。
- 不做：
  - Helm 模板（P-N-8，P5）；Sloth 生成工具链（与 iam、apigw 相同，手写等价告警）。
  - product 代码（`services/product/internal`、`server`、`conf`）的功能变更；`configs/product.yaml` 与 `.env.example` 的 product 段（T1 已交付，本任务只核对）。
  - 其他服务用户的 NATS 授权收紧（共用的 `SERVICE_PERMISSIONS` 只加入对 `dom.product.>` 的发布禁止，其余随各服务自己的部署任务收紧）；下游服务接入 `productclient`（device P1 起）。
  - 新增 iotctl 子命令或 seed 步骤（Q7 建议经 apigw REST，product 无法从租户编码解析租户 ID）。

### 1.3 方案要点

```mermaid
flowchart LR
  C["客户端 / e2e / make seed"] -->|"127.0.0.1:18082"| G["apigw :8080"]
  G -->|"aud = iot-internal（apigwdev1）"| P["product :9000"]
  P -->|"ResolveRolePermissions（productdev1，aud = iot-internal-iam）"| I["iam :9000"]
  P --> PG[("PostgreSQL iot_product")]
  P -->|"用户 product：outbox → dom.product.* / audit.product.*"| N["NATS"]
  N -->|"dom.iam.permission.changed"| P
  E2E["e2e（devicedev1 / datadev1 服务令牌）"] -->|"127.0.0.1:19003 InternalService"| P
  PR["Prometheus job product（DNS SD :9090）"] --> P
```

1. **发布顺序**（设计第 18 节）：`nats-init` / `product-migrate` → `product`（依赖 iam healthy：鉴权经 iam 解析角色权限；就绪本身不依赖 iam）→ apigw（`depends_on` product healthy，apigw 就绪不依赖后端连接，依赖只保证 `make up` 完成时 product 路由可用）。
2. **secret**：product 的口令、KEK、分页密钥与服务身份私钥全部经 `*_FILE` 注入，映射与 `configs/product.yaml` 头注释、`services/product/conf` 的 `TestComposeConfigAndDevSecretsRejectedInProd` 一致；`productdev1` 由 `make env` 随机生成，不登记指纹。
3. **NATS 授权按实际调用核对**：以全新与重复 `make up` 后 NATS 日志中没有 product 服务连接的权限违规为准；product 没有 durable consumer，不需要 `dlq.product.>` 与拉取授权，也不需要 DLQ stream 查询。
4. **告警与 SLO**：按设计第 15 节与 iam / apigw 的写法手写多窗口燃烧率告警（internal-availability 99.9%、internal-latency ≤ 100ms 占比 99%、api-availability 99.9%）；按「增长」判断的告警依赖 product 启动时预置为 0 的标签组合（`data.Metrics.preinit`、内部调用拒绝序列）；`IotProductClientRevisionRegression` 对全部下游求和（`iot_productclient_*` 由下游服务注册，P1 中尚无下游）。每条告警都有 promtool 单测。
5. **e2e**：测试租户编码前缀 `e2e-`、结束时停用（与 iam 相同）；物模型计算类操作按租户限流（每副本 2 次/秒、突发 10），用例按租户拆分并只在得到 `RATE_LIMITED` 时轮询重试（无副作用）；内部接口由测试以 `keys/devicedev1.key`、`keys/datadev1.key` 按下游服务的身份签发服务令牌（与 iam e2e 以 `iamdev1` 签发 padm 令牌的做法相同）。
6. **演示产品种子**：脚本只用 bash 与 curl（与 smoke 相同的依赖），按显示名查询判断是否已存在，每一步检查 HTTP 状态码并在失败时输出响应体后非零退出；重复执行补齐未完成的步骤（物模型未发布、产品未发布）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | product 加入本地全栈；apigw 的 product 路由可用 |
| API / proto | 无 |
| 数据库 / 迁移 | 无新增迁移；`product-migrate` 在本地库 `iot_product` 上执行 T1～T3 的迁移 |
| 事件契约 | 无；product 改用独立 NATS 口令与最小授权 |
| 配置 / 部署 | compose（product、product-migrate、secret、apigw 依赖）、Makefile、NATS 授权、smoke、seed 脚本；已有本地 `.env` 需按 `make env` 的提示补充 `.env.example` 中 product 的 5 个变量；Prometheus、Grafana、告警规则、SLO、runbook |

### 1.5 风险与回滚

- NATS 授权可能漏掉实际需要的 JetStream API：以全新与重复 `make up` 后 NATS 日志中 product 服务连接没有 `Permissions Violation` 为验收条件；回滚为恢复 product 用户的 `SERVICE_PERMISSIONS`。
- apigw 依赖 product healthy 后，product 无法启动会使 `make up` 失败：这是期望的行为（北向路由依赖它），排障见 local-environment.md。
- e2e 受限流与租户状态表重建影响：限流只在得到 `RATE_LIMITED` 时轮询；新租户经 `eventually` 等待进入 apigw 的租户状态表。
- 全部改动只涉及部署、测试与文档资产，回滚即回退本次提交。

### 1.6 验证方式

- 部署接入：`make env`、`make up`（重复执行在运行中的全栈上）、`make smoke`、`make seed`（两次，第二次为幂等）；product healthy、`/readyz` 200；经 apigw 查询演示产品；NATS 日志没有 product 服务连接的权限违规；`services/product/conf` 单测。
- 可观测资产：`promtool check rules` 与 `promtool test rules`（`prom/prometheus:v3.16.0`）；Prometheus 抓到 product、规则加载无错误；看板查询逐个经 Prometheus 执行；Grafana 加载看板。
- 测试：`cd test && go test -race -tags integration ./integration/product/...`；`make e2e`（含 `TestProductOverGateway`）。
- Gate：`make test-integration`、`make ci`；提交前在运行中的全栈上重新执行 `make up`、`make smoke`、`make e2e`。

## 二、实际改动

### 2.1 变更文件

部署接入：

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `deploy/compose/docker-compose.yaml` | `x-product` 公共段（只读根文件系统、`cap_drop: [ALL]`、`no-new-privileges`；挂载 `configs/product.yaml`；`IOT_PRODUCT_*_FILE` 注入 PG 应用口令、NATS 口令、`product_kek`、分页密钥、`productdev1` 私钥与 apigw、device、data 的公钥）；一次性服务 `product-migrate`（另注入 migrator 口令 `pg_migrator_password`，常驻的 serve 不挂载）；常驻服务 `product`（gRPC 19003、管理端口 19093，依赖 PostgreSQL、NATS、`nats-init`、`product-migrate`、iam healthy）；apigw `depends_on` product healthy；secret `nats_product_password`、`product_kek`、`product_pagination_key`、`principal_productdev1_key`；nats 与 nats-box 注入 `IOT_NATS_PRODUCT_PASSWORD`；头注释 |
| 修改 | `Makefile` | `COMPOSE_SECRET_VARS` 加三项；`COMPOSE_KEY_IDS` 注释（`productdev1` 已在列表中）；`DEMO_IMAGES` 加 product；`make seed` 在 iam 种子之后执行演示产品种子；`make e2e` 加 `IOT_E2E_KEYS_DIR`、`IOT_E2E_PRODUCT_GRPC_ADDR` 与 product `/readyz` 就绪检查 |
| 修改 | `deploy/nats/nats-server.conf` | `PRODUCT_PERMISSIONS`（发布 `dom.product.>`、`audit.product.>`、`$JS.API.INFO`、DOMAIN / AUDIT 的 stream 查询、leader KV `outbox.product`；订阅 `_INBOX.>`、`dom.iam.permission.changed`）；product 用户改用独立口令 `IOT_NATS_PRODUCT_PASSWORD`；共用的 `SERVICE_PERMISSIONS` 禁止发布 `dom.product.>`（MQ-65 发布方唯一） |
| 修改 | `deploy/compose/smoke.sh` | NATS 检查加 product：以独立口令调用已授权的 JetStream API；伪造 iam 权限广播、发布他人领域事件 / 审计、发布 `dlq.product.>`、查询 DLQ stream、订阅 `dom.device.>` / `dom.product.>` / `dom.iam.app.changed`、删除 stream 均被拒；共用口令的 device 用户发布 `dom.product.>` 被拒 |
| 新增 | `deploy/compose/seed-product.sh` | 演示产品种子（Q7）：bash + curl，经 apigw 以 demo 租户管理员登录，按显示名幂等地创建「演示水泵」、发布物模型 v1、发布产品，只补齐未完成的步骤；第一个租户请求（只读查询）在 503 时重试至多 15 秒，等待新建的 demo 租户进入 apigw 租户状态表；口令与访问令牌经临时文件传给 curl（不出现在进程参数中），口令按 JSON 转义 |
| 修改 | `configs/iotctl/dev.yaml` | 健康检查加 product `/readyz`（19093） |
| 修改 | `docs/ops/iotctl.md` | 本地开发命令（`make up` 顺序、`make seed`、`make e2e`、health 含 product 19093）与 health 配置示例加 product |
| 修改 | `docs/standards/messaging-nats.md` | 第 13 节授权表引导句加 `PRODUCT_PERMISSIONS` 与 product 的独立口令 |

可观测资产：

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `deploy/observability/prometheus/prometheus.yaml` | 抓取任务 `product`（DNS SD，端口 9090，`service` 标签取服务名） |
| 新增 | `deploy/observability/prometheus/rules/product.rules.yaml` | 组 `iot-product`：三个 SLI 各 7 个窗口的记录规则；设计第 15 节全部 12 条告警（三个燃烧率告警各有 critical 与 warning 两条，共 15 条规则） |
| 新增 | `deploy/observability/prometheus/rules/tests/product.rules.test.yaml` | promtool 单测：增长类告警的首次事件、抓取失败与进程重启、放行与其他配额不触发；签名失败占比与次数两个条件；查看密钥的阈值与 `team: security`；限流按 limiter；outbox 的 `for` 与 max 聚合；三个 SLO 的 4～5 倍与 15～16 倍燃烧率，业务错误码与 InternalService 不计入对外接口 |
| 新增 | `deploy/observability/slo/product.yaml` | Sloth 规格：`internal-availability`（99.9%）、`internal-latency`（≤ 100ms 占比 99%）、`api-availability`（99.9%） |
| 新增 | `deploy/observability/grafana/dashboards/iot-product.json` | 看板「IoT 平台 / 产品与物模型 product」（uid `iot-product`，8 个分组行、40 个面板）：概览与 SLO、内部接口按调用方、物模型发布与预算与配额、签名与密钥、outbox、依赖、下游产品缓存、运行时与选主 |
| 新增 | `docs/ops/runbooks/product/`：`README.md` 与 12 份告警 runbook | 每条告警一份，按 runbook 模板 |
| 修改 | `docs/standards/observability.md` | §2.3 业务指标表加 product 行；新增「product 业务指标」（9 个 `iot_product_*`、预置 0 的标签组合、依赖的 pkg 指标）与 `pkg/productclient` 指标（`iot_productclient_revision_regressions_total`、`iot_productclient_refreshes_total{result}`、`iot_productclient_broadcast_*`） |

测试与文档：

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `test/integration/product/main_integration_test.go`、`env_integration_test.go`、`scenario_integration_test.go` | 服务级场景：进程内经 `services/product/server` 启动 product（PostgreSQL、NATS 由 testcontainers 提供，iam 内部接口为替身）；以测试签发的 apigw 用户令牌走通建产品（品类模板、动态注册）→ Topic 类 → 编辑并发布 v1；device / data 以服务身份经 `pkg/productclient` 读取配置、物模型与存储 schema；DOMAIN 上的 `tsl.published` 载荷与 `ResolveStorageSchema` 相同；产品缓存经真实的 `dom.product.product.changed` 广播失效（TTL 5 分钟内看到新 revision 与 v2）；签名校验、白名单拒绝与 BOLA |
| 新增 | `test/e2e/product_test.go` | 经 apigw REST（两个 `e2e-` 测试租户）：建产品、Topic 类、物模型发布成功 / 改类型被拒（`PRODUCT_TSL_INCOMPATIBLE`）/ 收紧项需确认 / 回溯、行长预算（试算 50268 字节与 `PRODUCT_TSL_BUDGET_EXCEEDED`）、导出导入与复制、查看与重置密钥、内部接口（`devicedev1` / `datadev1` 服务令牌经 gRPC：配置、物模型、存储 schema、签名校验、白名单）、BOLA、大物模型草稿同键重试 409 `completed_not_replayable` 后经 `GetThingModelDraft` 确认 |
| 修改 | `test/go.mod` | 依赖 `services/product` 与 `protocol`（replace 指向本地） |
| 修改 | `test/e2e/doc.go` | 包注释加 product 用例 |
| 修改 | `docs/ops/local-environment.md` | 依据、快速开始与 make 目标、profile、端口、NATS 账号、§6.9 product 的 secret 与密钥、Grafana 看板、抓取任务、product 告警（含 e2e 每次预期触发的 `IotProductInternalCallsDenied`）、生产授权方案表、§9 product 小节、排障两行、与生产的差异 |
| 新增 | `docs/0055-product-deploy-observability-e2e.md` | 本记录 |

### 2.2 与计划的偏差

1. **文件归属之外的同步修改（已经设计负责人确认）**：以下四处不在设计第 19 节 T7 行的文件归属内，都是使现有文档与配置描述本任务交付后的实际状态（与 apigw T6 对 apigw 的同类处理相同），不改变任何服务的代码行为。设计负责人（0046）于 2026-12-07 确认接受四处修改，设计第 19 节已补 T7 的勘误。

   | 文件 | 修改 | 理由 |
   |---|---|---|
   | `configs/iotctl/dev.yaml` | 健康检查加 product `/readyz`（19093） | `iotctl health` 覆盖 demo profile 的全部服务 |
   | `test/e2e/doc.go` | 包注释列出 product 用例 | 包注释原只列 iam 用例 |
   | `docs/ops/iotctl.md` | 本地开发命令与 health 示例加 product | 原文的 `make up` 顺序、`make seed`、`make e2e` 与 health 端口已与实际不符 |
   | `docs/standards/messaging-nats.md` | 第 13 节授权表引导句加 `PRODUCT_PERMISSIONS` 与 product 的独立口令 | 表中 product 行已存在（0046），引导句仍只列 iam、apigw |

   设计 §20 Q7 的结论只记在本记录，不修改设计文档：**按建议实现**，`make seed` 在 iam 种子之后执行 `deploy/compose/seed-product.sh`，经 apigw REST 以 demo 租户管理员幂等地创建「演示水泵」（品类水泵的标准模板）、发布物模型 v1 并发布产品；不新增 product 运维子命令（product 无法从租户编码解析租户 ID）。设计文档中 Q7 的状态由设计负责人更新。
2. **服务级场景的 iam 用替身**：设计 §17 写明场景为「product + PG / NATS」，因此 iam 的 `ResolveRolePermissions` 由测试替身提供，用户主体令牌由测试持有的 apigw 签名密钥签发；经真实 iam 与 apigw 的路径由 e2e 覆盖。
3. **演示产品种子用 bash 脚本**：Q7 建议经 apigw REST 创建，不新增 product 运维子命令；为不扩大文件归属（`apps/iotctl` 的 seed 步骤不在 T7 归属内）且 `make seed` 中 iam 种子在 iotctl 步骤之后执行，用与 `smoke.sh` 相同依赖（bash、curl）的脚本实现，JSON 只按字段名提取（兼容 protojson 冒号后的随机空格）。
4. **`SERVICE_PERMISSIONS` 加入对 `dom.product.>` 的发布禁止**：计划只收紧 product 自己的用户；但共用口令的 16 个服务用户仍可伪造 `dom.product.product.changed`（使下游缓存失效）与 `dom.product.product.deleted`（device 据此写墓碑），与 MQ-65 及设计 §14 STRIDE「T 篡改」的对策不符。本地 compose 中没有其他业务服务使用共用口令，禁止不影响现有流量，因此在本任务加入，并在 smoke 中验证 device 用户发布被拒。`dom.iam.>` 属于 iam 的授权范围，不在本任务修改，登记到 2.4。
5. **product 的 serve 不挂载 migrator 口令**：计划中 serve 与 migrate 共用同一组 secret；但 serve 不需要 `<svc>_migrator`（库的 owner，可关闭 RLS，本地各服务共用同一口令）。`migrate.password` 在 `pkg/db` 中为可选 secret（`secret:"optional"`），开发与生产校验都不要求 serve 配置它，因此只在 `product-migrate` 注入。iam 的 `x-iam` 有相同写法，不在本任务修改，登记到 2.4。
6. **本地 `.env` 补变量**：仓库所有者运行中的全栈的 `deploy/compose/.env` 由旧模板生成，缺少 `.env.example` 中 product 的 5 个变量（T1 已加入模板）；按 local-environment.md 的约定从 `.env.example` 原样补充后执行 `make up`，其他内容未改动。
7. **门禁中 apigw 的两个单测偶发失败**：第一次 `make test-integration` 中 apigw 的 `TestTenantStateRebuilderMergesRequests` 挂起到包超时、`TestIdempotencyOutcomes/截止时间到` 断言失败，与本任务的改动无关，原因都是测试本身的竞态（goroutine 调度先后、网关与后端截止时间同时到期）。另立改动记录 [0056](0056-apigw-fix-flaky-unit-tests.md) 修复并单独提交，不计入本任务。

### 2.3 验证结果

开发阶段：

| 命令 / 检查 | 结果 |
|---|---|
| `docker compose … --profile infra --profile observability --profile demo --profile tools config -q`；`bash -n smoke.sh seed-product.sh` | 通过 |
| `make up`（在仓库所有者运行中的全栈上执行，重建 demo 镜像） | 退出码 0；product、apigw、iam healthy；product 日志「当选 leader outbox.product」；`/readyz` 的 PostgreSQL 与 NATS 检查 UP |
| NATS 日志中 `IOT/user:product` 的权限违规 | product 服务连接 0 条（`make up`、`make seed`、e2e 之后）；10 条全部来自 smoke 的 NATS CLI 连接，均为预期的拒绝 |
| `make seed`；再次执行 `seed-product.sh` | 首次创建「演示水泵」、发布物模型 v1 与产品；再次执行报告已存在、物模型版本 1、已发布，不做修改；product 的 `iot_mq_outbox_relayed_total{result="published"}` 为 7 |
| `make smoke` | 21 项全部通过（含 product 的 NATS 越权用例） |
| `promtool check rules`（四个规则文件）与 `promtool test rules`（四个测试文件），`prom/prometheus:v3.16.0` | product 36 条规则 SUCCESS；四个测试文件全部 SUCCESS。在 `./tmp` 的副本中改动查看密钥阈值、outbox 延迟阈值、签名次数阈值与延迟 SLI 的桶，对应用例都按预期失败（确认用例能区分，副本已删除） |
| 本地 Prometheus（重启加载 `prometheus.yaml`，`/-/reload` 加载规则） | `job="product"` 目标 up（`service="product"`）；组 `iot-product` 36 条规则 health 为 ok；e2e 中 data 调用签名校验、device 读存储 schema 的预期拒绝使 `IotProductInternalCallsDenied` 进入 firing，10 分钟窗口后解除 |
| 看板 40 个面板（含 8 个分组行）的 47 个查询逐个经 Prometheus `/api/v1/query` 执行 | 全部 `success` |
| Grafana `GET /api/dashboards/uid/iot-product` | 已由 provisioning 加载（`meta.provisioned = true`，40 个顶层元素） |
| `cd test && go test -race -count=1 -tags integration ./integration/product/` | 通过（`TestProductScenario` 约 1.5 秒，包约 6 秒） |
| `make e2e E2E_FLAGS=-v` | 通过：`TestProductOverGateway` 7 个子测试（约 4.6 秒，含限流重试）、`TestIAMOverGateway`、`TestObsDemoREST`、`TestSmokeDependencies`、`test/e2e/security` |
| `cd services/product && go test -race -count=1 ./conf/` | 通过（`configs/product.yaml` 与 compose 注入方式的加载用例） |
| `golangci-lint run --build-tags 'integration e2e' ./e2e/... ./integration/...`（test）；gofumpt、goimports | 0 issues；无格式差异 |
| `make lint` | 退出码 0：各模块 golangci-lint 0 issues、错误码一致性、模块架构检查、actionlint、`tidy -diff` 无差异 |
| `make docs-lint`、`make test-scripts` | markdownlint 198 个文件 0 问题、273 个 Mermaid 图通过、改动记录命名通过；17 项通过 |

评审后的修正（compose secret、NATS 共用授权、种子脚本、e2e 守卫与文档）：

| 命令 / 检查 | 结果 |
|---|---|
| `docker compose … up -d --no-build product-migrate product`（运行中的全栈）；容器挂载 | `product-migrate` 退出码 0（没有可执行的迁移）；product healthy、`/readyz` 200；serve 的 `/run/secrets` 中没有 `pg_migrator_password`，环境变量中没有 `IOT_PRODUCT_MIGRATE__PASSWORD_FILE`；`product-migrate` 挂载了 migrator 口令 |
| NATS 配置重载（`SIGHUP`）后 nats-box 以 device 用户发布 `dom.product.smoke.manual` | `Permissions Violation for Publish`；同一用户发布其他 subject 成功 |
| `make smoke` | 21 项全部通过；NATS 日志中 device 用户发布 `dom.product.smoke.<随机>` 被拒（smoke 新增用例） |
| 种子脚本对本地桩服务（`./tmp` 下的 HTTP 桩，用后删除） | 查询前两次返回 503 时重试约 2 秒后完成创建、发布物模型与发布产品；一直 503 时约 15 秒后输出步骤名与响应体、退出码 1；含 `"`、`\` 与非 ASCII 字符的口令经 JSON 转义后桩端收到原值；含控制字符的口令直接报错；运行期间 12 次采样 curl 进程参数，均不含口令与令牌；临时目录已删除 |
| `deploy/compose/seed-product.sh`（运行中的全栈） | 报告「演示水泵」已存在、物模型版本 1、已发布 |
| NATS 日志中服务连接的权限违规 | product 服务连接 0 条；全部来自 smoke 与手工验证的 NATS CLI 连接 |
| `make e2e E2E_FLAGS=-v` | 通过：`TestProductOverGateway` 7 个子测试、`TestIAMOverGateway`、`TestObsDemoREST`、`TestSmokeDependencies`、`test/e2e/security` |

全新环境（`make clean-data && make up && make seed`）的种子路径未在本地执行：会清空仓库所有者运行中的全栈数据；503 重试逻辑由上面的桩验证。

Gate（提交前，含 0056 的测试修复）：

| 命令 / 检查 | 结果 |
|---|---|
| `make test-integration` | 第一次因 apigw 两个单测的竞态失败（见 2.2 第 7 条，0056 修复）；修复后重跑退出码 0：`services/product/server` 51.2s、`test/integration/product` 7.5s 等全部通过 |
| `make ci` | 退出码 0：lint 各模块 0 issues、错误码一致性、模块架构、actionlint；markdownlint 199 个文件 0 问题、273 个 Mermaid 图通过；`-race` 单测通过；覆盖率门禁（product biz 95.40%）；cover-diff 相对 main 没有可统计的变更语句；gitleaks 无泄露 |
| `make up`（运行中的全栈，以当前代码重建 demo 镜像） | 退出码 0；product、apigw、iam healthy |
| `make smoke` | 21 项全部通过 |
| `make e2e E2E_FLAGS=-v` | 退出码 0：`TestProductOverGateway` 7 个子测试（7.5 秒，含「兼容性：改类型被拒、收紧项需确认与回溯」「行长预算：试算与发布被拒」）、`TestIAMOverGateway`、`TestObsDemoREST`、`TestSmokeDependencies`、`test/e2e/security` 全部通过 |
| `make verify-obs` | 15 项通过 |
| `deploy/compose/seed-product.sh`（运行中的全栈） | 幂等：「演示水泵」已存在，物模型版本 1，`STATE_PUBLISHED` |
| 本轮 `make up` 之后 NATS 日志中的权限违规 | 26 条，全部来自 smoke 的 NATS CLI 连接；服务连接 0 条 |

评审：评审共 9 项发现（均为 minor），全部处理，无驳回。7 项按建议修改；T7-COR-02 按方案 (b) 处理（撤回对设计文档的修改，四处归属外修改登记在 2.2 第 1 条，已经设计负责人确认）；T7-SEC-2 部分修正（`SERVICE_PERMISSIONS` 禁止发布 `dom.product.>`，`dom.iam.>` 属于 iam 的授权范围，记入 2.4）；T7-COR-01 的全新环境种子路径未实跑（见上文）。

### 2.4 遗留问题与后续事项

- 前序交给 T7 的事项（1.1 表格）全部落实：`iot_productclient_*` 已登记、`IotProductClientRevisionRegression` 已有规则与单测；e2e 与服务级场景覆盖内部接口；compose 中的 product 与 apigw `depends_on` 已加入。
- `IotProductClientRevisionRegression` 与看板的「下游产品缓存」分组依赖下游服务注册的 `iot_productclient_*`：P1 中尚无下游接入，device 首个实现任务接入 `productclient` 后生效（届时在 device 的抓取任务上验证一次）。
- 其他服务用户的 NATS 授权（`SERVICE_PERMISSIONS`）已禁止发布 `dom.product.>`，仍允许发布 `dom.iam.>` 等其他服务的领域事件：由 iam 的下一次授权调整与各服务的部署任务改为独立口令与最小授权（MQ-65）。
- iam 的 `x-iam` 公共段仍让常驻的 iam serve 挂载 `pg_migrator_password`（本地各服务的 migrator 共用同一口令）：由 iam 的下一次部署调整改为只注入 `iam-migrate` 及以它为基础的一次性服务。
- 文件归属之外的四处同步修改（2.2 第 1 条）已经设计负责人确认，设计第 19 节已补勘误；设计 §20 Q7 已更新为由 T7 的 `seed-product.sh` 落实。
- 演示产品种子的全新环境路径（`make clean-data && make up && make seed`）未在本地执行，首次在全新环境执行 `make seed` 时确认一次。
- Helm 模板（P-N-8，P5）；Sloth 生成工具链（与 iam N-6 相同，手写等价告警）。
- runbook 均为「未演练」，由首次真实处置或演练后更新「最后验证」。
