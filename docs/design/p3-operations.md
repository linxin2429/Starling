# P3 部署、隔离与故障处置设计

| 项目 | 内容 |
|---|---|
| 阶段与状态 | P3，待评审，2026-12-27 |
| 责任 | 平台运维负责环境、容量、发布和恢复。服务负责人维护各自的权限、探针、看板与值班手册，安全负责人审查出站策略 |
| 依据 | [改动记录 0239](../0239-p3-detailed-design.md)、[总体设计](../architecture/platform-design.md) §5、§9、§10、[阶段总览](p3.md)、[共享契约](p3-contracts.md)、[授权与隔离决策](../adr/0052-p3-access-and-isolation.md) |
| 适用范围 | P2 升级、空环境首装、按租户放量与恢复。以下配置、容量、命令和演练都是实施目标，尚无 P3 实测结论 |

## 1. 背景、目标与非目标

P3 在既有数据面增加三个服务。规则求值会延长 EVENTS 消息的保留，外部目标故障可能积压在服务内，租户停用可能与已提交的动作交叉。发布要证明三件事。所有会接收新消息的消费者先就位。只有两个出站单元能连接核准的外部目标。恢复时逐条核对外部效果，禁止凭数据库回退重新下发。

本文以主线和 `feat/p2` 的 `72160c3` 及当时的部署文件为基线。路径均相对仓库根目录。落地前先核对 P2 合入版本及其验收记录。

| 对照项 | 主线与 P2 的区别 | P3 要改的接口 |
|---|---|---|
| [应用 Chart](../../deploy/helm/starling/README.md) | 主线以 P1 为主。P2 默认两个脚本池，12 个服务、14 个常驻工作负载、7 个库迁移，另有迁移、TDengine 读写访问层 | 新增三个镜像、五类常驻单元、一个隔离的规则脚本池。单个 sink 分组时合计 15 个服务、20 个常驻工作负载、10 个库迁移 |
| [本地环境](../ops/local-environment.md) | P2 增加 `docker-compose.load.yaml`、宿主机 connector、双实例 device 与 push 压测端口 | 叠加清单与普通清单分开验端口、资源及项目归属。压测沿用独立卷和项目互斥 |
| [JetStream 容量](jetstream.md) | 主线实际为 8 GiB 流预算、节点 `10GB`。P2 开发流合计 10208 MiB，预算 10 GiB、节点 `12GB`。压测单副本 52.5 GiB、每节点 `64GB` | 先扩存储、预算与授权，再建流和消费者。§5.2 给出三套取值 |

业务表、状态机及 API 分属[规则](rule.md)、[转发与订阅](rule-sink.md)、[告警](alarm.md)、[通知](notify.md)、[调度](p3-scheduler.md)与[分析](p3-data.md)。此专题不引入业务表、公共 RPC、消息类型或独立业务服务。P4 的租户注销 saga、影子、Jobs、网关拓扑，P7 的资产与围栏，P8 的边缘执行不在此次放行范围。P5 完成生产级全栈容量及灾备复验。P3 仍须完成[四项验收](p3-acceptance.md)与本阶段的升级恢复演练。

## 2. 工作负载与调用边界

图中只画新增的网络边界和关键路径。两个出站单元都主动向所属服务请求本次派发授权。外部目标没有入站通道。

```mermaid
flowchart LR
  subgraph north["北向入口"]
    GW["apigw"]
    WS["订阅 WSS 路由"]
    PUSH["push"]
  end
  subgraph private["无公网出站"]
    EV["rule-eval"]
    SCRIPT["script-r0"]
    AL["alarm"]
    NA["notify-api<br/>含 worker"]
    IAM["iam"]
    BUS[["JetStream"]]
  end
  subgraph outbound["独立网络策略与身份"]
    SK["rule-sink 分组"]
    NE["notify-egress"]
  end
  GW -->|"gRPC"| EV
  GW --> AL
  GW --> NA
  WS --> EV
  EV --> SCRIPT
  EV --> IAM
  AL --> IAM
  NA --> IAM
  EV -->|"信号"| AL
  AL -.->|"通知意图"| BUS
  EV -.->|"转发或通知意图"| BUS
  BUS -.-> NA
  BUS -.-> SK
  AL -.->|"实时提示"| PUSH
  NA -.->|"实时提示"| PUSH
  SK -->|"单次授权"| EV
  NE -->|"领取与交回"| NA
  SK -->|"TLS"| TARGET["登记的外部目标"]
  NE -->|"TLS"| CHANNEL["通知渠道"]
```

### 2.1 进程、地址与端口

每个常驻工作负载都用所属服务镜像运行 `serve`，由 `server` 装配该单元的处理器。沿用 [CFG-21](../standards/configuration.md) 的服务配置前缀，严格限制单一工作模式。配置文件名分别是 `rule.yaml`、`alarm.yaml`、`notify.yaml` 和 `script.yaml`。部署名、签发身份和镜像名分别解析。

| 工作负载 | 进程配置 | 宿主机到容器的映射，TCP | 内部令牌签发身份 |
|---|---|---|---|
| `rule-eval` | `IOT_RULE_UNITS=eval` | gRPC 19030 → 9000，管理 19130 → 9090，订阅 WS 18090 → 8080 | `rule` |
| `rule-sink-default` | `IOT_RULE_UNITS=sink`、`IOT_RULE_SINK__GROUP=default` | 仅管理 19131 → 9090 | `rule-sink-default` |
| `alarm` | 单模式，含升级、导出等后台处理器 | gRPC 19032 → 9000，管理 19132 → 9090 | `alarm` |
| `notify-api` | `IOT_NOTIFY_UNITS=api`，同进程运行 worker | gRPC 19033 → 9000，管理 19133 → 9090 | `notify` |
| `notify-egress` | `IOT_NOTIFY_UNITS=egress` | 仅管理 19134 → 9090 | `notify-egress` |
| `script-r0` | 复用 script 镜像，`IOT_SCRIPT_POOL__NAME=r0`，仅接规则脚本 | gRPC 19035 → 9000，管理 19135 → 9090 | `script`，独立 kid |

1. 普通 Compose 只绑回环。端口变量用 `IOT_RULE_EVAL_GRPC_PORT`、`IOT_RULE_EVAL_ADMIN_PORT`、`IOT_RULE_EVAL_HTTP_PORT` 等编排变量，不能作为服务配置键注入。分组增加或单元扩为多副本时，叠加清单清空固定宿主端口，在项目网络内按实例抓取。启动前校验最终展开的地址和协议，计入 P2 的 19021～19025、19120～19124 与 push 专项的 18084、18085。禁止打印含 Secret 的展开结果。
2. Compose 使用工作负载 DNS，生产 gRPC 地址用 `dns:///<release>-<工作负载>:9000`。例如 `IOT_APIGW_BACKENDS__RULE__TARGET` 指向 `rule-eval`。其他客户端使用配置键 `rule.target`、`notify.target`、`data.target`，由 Chart 映射到对应工作负载，禁止把带连字符的部署名直接插进环境变量键。将 P2 的脚本地址渲染扩展到 `script.rulePools`，仅 rule-eval 注入 `IOT_RULE_SCRIPT__POOLS__R0__TARGET`。正式执行上限 2 s、草稿 5 s，均只调用一次，分别配置，不能让旧模板的统一 2 s 超时截断草稿。
3. 生产 Ingress 只在证书有效且鉴权回归通过后启用 `ingress.ruleSubscriptions`，默认关闭。前缀 `/ws/v1/ruleSubscriptions/` 只到 rule-eval，服务严格匹配 `GET /ws/v1/ruleSubscriptions/{subscription_id}/groups/{group_id}`。保留 `/api/v1/realtime/` 到 push，其余 `/api/` 到 apigw，包括入站 Webhook。对订阅和 push 均开启升级转发，禁缓冲、禁上游重试，空闲超时默认 90 s 且不少于三倍心跳间隔。
4. WS 仅供本租户 ALL 范围的 APP，拒绝携带 Origin。经 apigw 换 30 s 有效的单次票据，首帧提交，不进 URL。验证失败直接断开。连接最长 5 min，授权租约最长 5 s，断连或权限失效时停止派发并清除本地票据材料。重连使用新票据和服务端确认水位。

### 2.2 gRPC 与验签图

下表是 P2 之上的增量。调用方只获得[配套服务](p3-integration.md)和[共享契约](p3-contracts.md)列出的方法权限。同一条边同时生成调用地址、客户端出站、服务端入站及服务端验签公钥。双方若已有同方向流量，仅补方法白名单和测试。

| 发起方 | 目标工作负载 | 用途与约束 |
|---|---|---|
| apigw | rule-eval、alarm、notify-api | 北向显式注册的 RPC。禁止把 InternalService 注册到转码路由 |
| rule-eval | iam、device、product、command、alarm、notify-api、data-api、scheduler、script-r0 | 权限、范围与物模型、动作派发、信号、告警增量 `alarm.ListInstanceChanges`、路由、聚合、归档核销、定时、脚本。跨服务调用放在管理面或已入库的后台工作中 |
| alarm | iam、product、device、rule-eval、notify-api、scheduler | 托管修订、对象复核、路由与升级。生产者与消费者相互回调时不共用数据库事务 |
| notify-api | iam、alarm、rule-eval | 复核来源意图与授权、值班解析。只有 notify 可调 `ResolveNotificationRecipients` |
| rule-sink-分组 | rule-eval | 仅 `AuthorizeSinkAttempt`。按 `IssuedBy` 定组，复核租户、目标、投递或测试意图、尝试及租约代次 |
| notify-egress | notify-api | 只允许 §4.1 的四个派发方法，不接受由业务端发起的连接 |
| script-r0 | rule-eval | 仅取规则脚本。独立 `script.rulePools` 与原池、待命池、排空池互斥，不加入 processor 的脚本重试分发 |
| data-api、command | iam | 增加 `BatchCheckGrants`。data-api 另连 scheduler 管理周期任务。scheduler 验 rule、alarm、data 的签名并新增分页密钥，无业务出向 RPC |
| data-api | device | 封流后以 `system:data` 强读存量连接状态建立基线。仅 data 开启 `ResolveDeviceTargets` 的 `include_connectivity` 分支，禁止用户借用该身份 |
| command | rule-eval | 仅 `AuthorizeCommandDispatch`，命令实际下发前核对意图、当前授权和设备范围 |
| connector | device | 原边增加安全样本上报。push 仍从既有身份链与实时通道取得信息 |

data-api 在 rule 的既有专用 gRPC 通道上增授 `data:ruleExecution:batchCheck`，只允许服务身份 `rule` 调用 `BatchCheckRuleExecutionRecords` 核销同一租户与规则的 1～100 个原归档键及摘要。禁止北向转码、用户代理、返回正文或把查询权下放给 sink。`QueryRuleAggregate` 仅读有来源证明的数值镜像。reader 仍经只读适配器，schema 迁移和镜像写入仅由 data-writer 经写端执行。无需给 rule 开放 TDengine、对象存储或新的 NATS 数据读权限。

按 [ADR-0027](../adr/0027-internal-principal-token-keys.md) 启用严格 SERVICE 范围。访问 iam 前清空上游令牌，由 `pkg/iamclient` 签 `iot-internal-iam`，其余内部调用用 `iot-internal`。服务端同时核对网格身份、kid 绑定的主体类型与服务、方法及对象归属。只有 apigw 能转签 USER、APP。规则脚本池只接受 rule 的公钥，rule 只信规则池独立的 `scriptr01` 等 kid。按工作负载解析签发者和 kid，禁止沿用 P2 仅按服务名去重的公钥映射。

### 2.3 Compose 和 Helm 交付

| 交付位置 | 具体增量 | 核验 |
|---|---|---|
| `Makefile`、`scripts/docker-build.sh`、[Dockerfile](../../deploy/docker/Dockerfile) | 注册三个服务，复用同一镜像运行不同单元及迁移。对照生产 `image.digests`、`image.canary` 和服务版本 | 每个服务单独构建，核对 `version`、签名、SBOM、镜像摘要和无根运行 |
| `deploy/compose/`、`configs/` | 补 `.env.example` 的变量名、`make env` 生成与登记开发密钥、新旧卷引导、三次迁移、初始化等待、探针及压测叠加 | 新项目和保留 P2 数据卷各走一次，重跑迁移无待办，入口前核对所有消费者。临时压测项目不占普通卷 |
| `deploy/helm/starling/templates/` | 更新 P2 的 `_workloads.tpl`、`_helpers.tpl`、`_env.tpl`、`_pod.tpl`，以及访问层、迁移、Secret、Service、Ingress、NetworkPolicy、扩缩和监控模板。同步 values、schema 和校验模板 | 验证空库引导、常规升级、脚本池及 sink 增减组。检查完整调用图与实际部署子图，未部署单元不能获得网络权限 |
| `test/helm/`、`deploy/observability/` | 使用真实 conf 加载渲染值。单元间交换凭据、漏字段、角色冲突、重复端口、误开公网、缺依赖都要有失败用例。接入 ServiceMonitor、Grafana、PrometheusRule 与 Sloth | `make lint-helm` 通过后在目标 CNI 和网格验证真实连接，填入各告警的 `runbook_url` |

新组名匹配 `^[a-z]([a-z0-9-]{0,29}[a-z0-9])?$`，禁止用 `app` 或 `confirmed` 作为组名，避免数据库角色与确认 inbox 名称冲突。配置校验、建组、pginit、iotctl、Compose 和 Helm 必须一致拒绝。Helm 复核含 release、分组与后缀的实际合成名，Service 超过 [Kubernetes 的 63 字符上限](https://kubernetes.io/docs/concepts/overview/working-with-objects/names/) 时拒绝渲染，不截断。组名、NATS 用户、数据库登录名、签名 kid 与租户清单逐组绑定。缺清单即停止该组，空列表不表示全部租户。

## 3. 存储、密钥和网络

### 3.1 分库与 RLS

[本地建库脚本](../../deploy/postgres/initdb/10-iot-databases.sh)和 [iotctl](../ops/iotctl.md) 的服务枚举已经包含 rule、alarm、notify。它们只提供基础库和通用角色，不能据此判定三库表结构或 sink 身份就绪。生产每个库使用单独的 `iotctl pg init --service <svc>` 配置，拒绝接管所有者或角色属性不符的旧库。开发旧卷须显式补角色和授权，不能依赖容器重启重放初始化脚本。

| 数据库与角色 | 持有人 | 权限边界 |
|---|---|---|
| `iot_rule` 的 `rule_app`、`rule_platform` | rule-eval | 租户事务及发布、状态、动作、订阅和 outbox。跨租户池只列登记的候选键、到期时间、计数等 |
| `iot_rule` 的 `rule_sink_<组>` | 对应组的 sink | 独立 LOGIN，连字符改为下划线，继承 `rule_sink_app` NOLOGIN 的列级权限。仅能读本组必要的投递定位信息、认领、记尝试和提交结果，不能读密文材料、密钥、修改策略或冒充 relay |
| `iot_alarm` 的 `alarm_app`、`alarm_platform` | alarm | 信号、实例、流水与导出在租户事务内写。跨租户只列到期、对账和 LRO 清理候选 |
| `iot_notify` 的 `notify_app`、`notify_platform` | notify-api | 受理、分发、回执与站内信在租户事务内写。跨租户只列到期、超期或待对账候选。notify-egress 无数据库身份 |
| `iot_data` 的 `data_app`、`data_platform` 与新增 `data_writer_app` | 前两者仅 data-api，后者仅 data-writer | 五张常驻和两张离线 `ingest_*` 平台表按 [PG-27](../standards/database-postgresql.md) 登记。`data_app` 只读 `ingest_health`、`ingest_checkpoint`、`ingest_progress` 和 `ingest_plan_gc` 需要的列，`data_platform`、`data_ro` 无权访问这七张表。writer 内部组件按列更新，业务明细仍强制租户 RLS |
| 各库 `<svc>_migrator` | 该服务的 `migrate` 作业 | 对象所有者，NOBYPASSRLS，直连主库，使用 goose。常驻单元不挂这三份凭据 |

- 租户表及月分区执行 ENABLE 和 FORCE RLS，使用 [pkg/db](../../pkg/db/rls.go) 的 `current_setting('app.tenant_id')::uuid` 约束 `USING` 与 `WITH CHECK`。经 `db.WithTenant` 与事务入口设置事务局部值，查询仍显式带租户条件。API 取认证主体，内部方法校验 SERVICE、调用关系与可信意图，消费者比对 subject、`ce-tenant`、负载及本地权威行。每表覆盖无上下文失败、跨租户读空与写拒绝、直读子分区和连接复用。
- 扩展 `apps/iotctl/internal/pginit`、Compose 建库和旧卷升级流程，为每个组校验并配置单独的登录名、CONNECT、schema USAGE 及受限角色。不得加入 `rule_app` 或授予跨组角色切换。PgBouncer 后端须保留组登录名。组字段结合 [session_user](https://www.postgresql.org/docs/17/functions-info.html) 做 `AS RESTRICTIVE TO rule_sink_app` 检查，读写都要满足租户和组。默认的多个许可策略会取并集，见 [PostgreSQL 17 行安全](https://www.postgresql.org/docs/17/ddl-rowsecurity.html)。未能独立验证组的表不授权给 sink。单测之外，通过真实池交替使用两组、两个租户检验隔离。
- `iotctl` 创建的 `_platform` 持有 BYPASSRLS。真正限制其可读范围的是显式 GRANT。逐表校验列权限，不依赖 `app.bypass_rls` 拦住越权查询。按 [PG-28](../standards/database-postgresql.md) 用 `db.AsPlatform` 读取登记的候选，再切回应用账号逐租户复核、加锁和更新。每次任务写主体、范围、起止和结果，只有登记的持续任务可按租约汇总。rule、alarm、notify 在共用迁移后撤回平台池对 `tenant_data_key` 的读取权限。常驻平台登录无密钥读写权。
- 切换 P2 共用的 data 业务账号前，pginit 与迁移先创建 `data_writer_app` 并授予[分析设计](p3-data.md)列出的必要权限。两个应用登录均非 owner、NOBYPASSRLS、无相互成员关系，清除 PUBLIC 与不需要的默认表权限。writer 独立 Secret 和 PgBouncer 登录，验证旧账号不能修改处理前缀。每副本 api 仍为业务 10 和平台 2，writer 业务 10，维护循环复用该池，M1 共 44、最大 88 个客户端。`ingest_health`、`ingest_progress`、`ingest_bitmap`、`ingest_checkpoint`、`ingest_plan_gc` 以及[离线恢复](p3-ingest-recovery.md)的 `ingest_recovery_audit`、`ingest_retired_epoch` 按 PG-27 管理，严禁写入租户业务内容。常驻 API 仅按列读取重放和检查点需要的来源与关闭边界，不得改写技术进度。`make smoke` 对照实际列权限，缺少必要列、越界和表级写入权限都判失败。
- IAM 现有 [平台任务](iam.md)将 `iam_platform` 限于 `iam dek rewrap`。其[迁移授权](../../services/iam/internal/data/migrations/migrations.go)含跨租户密钥行更新和删除权限，禁止挂入 `iam serve`。安全采样复用 `iam_app` 读取平台表 `tenant` 的 ID，再逐租户 `db.WithTenant` 核对，沿用目录同步的边界。device、pki、command 的新增巡检仅增授候选列，原 CRL、定时意图等授权只用于原任务。
- rule、alarm、notify 及新增 cron 流水的 scheduler，均以本服务镜像在 `migrate up` 末尾调用 [Partman.Maintain](../../pkg/db/partman.go)，另加每日一次的 `migrate partitions` 独立作业。迁移与维护在同一库共用部署互斥锁，维护只持迁移访问层的凭据和网络权限，失败保留作业记录。每次覆盖当月与未来 3 个 UTC 月，缺任一月份即修复，未来不足 2 个时告警。禁止 DEFAULT 分区。子分区同批设置 RLS 并撤销默认 DML 中多余的权限。仅在分区上界早于保留起点且无未决依赖时分离、按需归档和删除。按月存储的尝试流水不能替代跨月幂等约束。
- `mq_outbox`、`mq_inbox` 沿用 PG-21。每库只有该服务指定的 relay，租户事务内只记意图，不在事务内调用其他服务、对象存储或总线。恢复时保留原始业务键和 outbox ID。inbox 至少 30 d，覆盖 14 d 的 DLQ 窗口。超出业务去重保留窗口的历史材料只供对账，不能直接重发。
- rule 库在共享 DDL 之后用 PG-48 的 Go 迁移单独为 `mq_inbox` 加行策略并更正表注释。sink 调用 [inbox.MarkTx](../../pkg/mq/inbox/inbox.go) 需要对 `consumer,mid` 两列既能 INSERT 又能 SELECT。[指定冲突列的写入](https://www.postgresql.org/docs/17/sql-insert.html) 还要满足 [SELECT 策略](https://www.postgresql.org/docs/17/sql-createpolicy.html)。两种策略都要求本组租户内有效派发行匹配 mid。接管名只接受本组的 `rule-sink-<组>`，确认名 `rule-sink-confirmed` 还须存在对应投递行。禁止其他读写。rule-eval 的应用角色保留业务去重和 relay 清理权限。回归测试覆盖同事务回滚与重投、跨组伪造 mid、清理超期记录。

### 3.2 运行凭据与最小连接集合

P2 Chart 的 `starling.fields` 和 `network.yaml` 有按服务名自动添加 DB、NATS、外部依赖的逻辑。改为按**工作负载和角色**选择。下表列出 §2.2 之外的固定出站依赖及授权，端口为生产目标 Pod 端口。开发环境直接连接本地 PG 5432，生产运行池经 PgBouncer 6432。

| 工作负载 | 依赖与凭据 | 禁止范围 |
|---|---|---|
| rule-eval | PG 应用、平台和 DEK 池，NATS 4222，Valkey 6379，Transit 8200，分页密钥，规则入站及订阅所需的受限配置 | 无 TDengine、平台 S3、公网 |
| rule-sink-分组 | PG 组池，分组 NATS 用户，签发私钥，本组出口清单 | 无平台池、Transit、Valkey、平台 S3、iam 和其他组凭据 |
| alarm | PG 应用、平台和 DEK 池，NATS、Transit、分页密钥、S3 8333 的告警导出身份 | 无 Valkey、TDengine、公网 |
| notify-api | PG 应用、平台和 DEK 池，NATS、Transit、分页与隐私索引所需密钥 | 无 Valkey、S3、TDengine、公网 |
| notify-egress | 专属签发私钥与出口清单 | 无 PG、NATS、Valkey、Transit、S3、iam 和常驻渠道凭据 |
| script-r0 | 池专属签发私钥及 rule 公钥，执行子进程复用既有隔离限制 | 无存储、NATS、product、公网或其他脚本池凭据 |
| data-api、data-writer | 增加彼此独立的 S3 身份。data-api 写导出和私有暂存，writer 只读降采样批次，另持计划维护专用 NATS 身份 | 保留 [TDengine 读写隔离要求](../adr/0046-tdengine-reader-write-risk-acceptance.md)。两者不能连接对方的 taosAdapter |
| `migrate` 作业 | PG 5432、`MIGRATE__PASSWORD` 和开发密钥禁止清单 | 无业务入站、签发私钥、Transit、缓存、NATS 或 S3 |

1. 常驻单元另允许固定 DNS 的 TCP/UDP 53、OTel Collector TCP 4317 和 Prometheus 到管理端口 9090 的抓取。迁移作业只再允许 DNS。只对入口控制器开放 rule-eval 的 8080。服务端和调用方同时约束 gRPC 9000。出站单元和 data-writer 不监听 9000。监控 8222 只给受控的采集和扩缩组件。
2. 工作负载使用 `<release>-<workload>-config` 和 `<prefix>/<workload>/serve`，迁移使用 `<release>-<svc>-migrate-config` 和 `<prefix>/<svc>/migrate`。非敏感字段放 ConfigMap。通过 [ExternalSecret](https://external-secrets.io/latest/api/externalsecret/) 逐项映射密钥，只读挂入 `/var/run/secrets/iot`，`defaultMode: 0400`。检查 UID/GID 65532 和 fsGroup 的实际可读权限。例如 `IOT_RULE_DB__PASSWORD_FILE` 指向 `DB__PASSWORD` 文件。三个新服务的运行池分别映射 `DB__PASSWORD`、`DB_PLATFORM__PASSWORD`、`DEK_DB__PASSWORD`，保留 IAM 原有 `DB_DEK__PASSWORD` 键。禁用自动挂载服务账号令牌，禁提权、只读根文件系统、丢弃全部 Linux capabilities。配置校验要能拒绝多挂的高权限字段。
3. `make env` 生成独立开发材料并登记摘要。预发、生产用 `APP__DEV_SECRET_SHA256` 和 [开发材料策略](../ops/development-secret-policy.md) 拒绝默认凭据。KMS 只允许 HTTPS 的固定 Transit，按服务独立 KEK。三库分别用独立 `_app` 连接池和 `pkg/dekstore` 保存每租户的包装 DEK。`pkg/crypto` 以租户、表、列、行 ID 绑定密文与 `key_version`，不把明文写入快照、队列、追踪、审计或错误。
4. 验签轮换先分发新公钥和 kid 策略并验证全部副本，再切签发方 active。末次旧签发后至少等 60 s 加允许时钟偏差再撤旧公钥。同步 Secret 的版本和 `configRevision`，每阶段实际发起一组新旧身份正反例。渠道凭据按其业务修订切换，旧连接池排空再销毁。KEK 轮换与业务字段换 DEK 分开登记，按 PG-66 分批重包或重加密，核验在用行、历史密文和仍可恢复的备份后才退役旧版本。
5. `iot-exports` 沿用 [ADR-0036](../adr/0036-long-running-task-framework.md) 的 `{tenantId}/<svc>/…`。为 alarm、data-api 和 data-writer 分发独立身份，writer 的读权限仅限 `{tenantId}/data/rollup/`。仅 data-api 可读写删除 `iot-exports/{tenant}/data/aggregate-stage/{read_id}/{attempt_id}`。聚合跨页统计的每个暂存对象最多 64 KiB，禁止签发，writer、alarm、通用账号都不可读。以 PG 指针及摘要核对，按[分析设计](p3-data.md)完成即释放，孤立或无活动进度超过 1 h 的对象清理前先失效旧引用。同时收紧旧 device 和通用账户。现有 [SeaweedFS 开发配置](../../deploy/seaweedfs/start.sh) 以桶为单位，不能直接证明前缀隔离。生产用目标对象存储的策略逐前缀验证读、写、列举与签名下载，跨服务或访问暂存对象的负例必须被拒。仅服务端构造键，下载前重验完整授权，已签发 URL 在过期前仍可能有效。7 d 过期、未完成分片 1 d 回收须验证实际删除。[开发初始化](../../deploy/seaweedfs/init-buckets.sh) 只配置规则，生产另需 [SeaweedFS 的执行组件](../adr/0037-self-hosted-object-storage.md)。

### 3.3 外部网络

按 [SEC-70～72](../standards/security.md) 从网络和应用两层校验。只有 rule-sink 和 notify-egress 有受限的公网连接权限。租户审批的业务目标仍需命中运维审核的出口清单。清单版本、变更单、适用组、主机、协议、端口、地址段、责任人和退役时间同时入账。收件地址、凭据、URL 查询参数不入账。

- `rule-sink-<组>` 按已启用适配器分别允许 TLS 的 TCP 443、9093、5671、8883、4222、6380、5432、3306。notify-egress 只允许 HTTPS 443 与隐式 TLS 的 SMTP 465。按目标网段和端口对生成规则，不能把所有网段和所有端口做笛卡尔积。公网 NATS、数据库与集群内同端口是不同目的地，分别验 IP、主机和凭据。
- 每个工作负载同时隔离 Ingress 和 Egress，环境、release、工作负载及角色标签需匹配。跨命名空间的 Pod 与 namespace 选择器置于同一个 peer。公网使用明确批准的 `ipBlock`，剔除平台、节点、Pod、Service、控制面、元数据与保留网段，IPv4 和 IPv6 同验。禁用代理、透明转发和通配公网放行。节点与网格出口另设防火墙限制，限制能在命名空间创建带受信标签 Pod 的主体。[Kubernetes NetworkPolicy](https://kubernetes.io/docs/concepts/services-networking/network-policies/) 的多条许可取并集，地址改写顺序依赖环境，节点自身流量还有例外。逐路径实测最终策略，不能以模板渲染成功代替。
- [pkg/egress 的 allow_cidrs](../../pkg/egress/policy.go) 可额外放行默认拒绝的网段，不能用来限定公网范围。生产保持该字段为空，明确 `allow_hosts`、`allowed_ports` 和平台 `deny_cidrs`。主机校验后再用同一策略核对所有解析结果，[通用拨号器](../../pkg/egress/dialer.go) 的 `ControlContext` 按实际 IP 复核。当前拨号器可能过滤部分禁址继续选可用地址，P3 的严格解析器先拒绝任何混合禁址答案。配置、连接测试、重试、连接池重建、SDK 拓扑发现共用检查，无法注入受控拨号器的驱动不能启用。
- 使用目标原主机校验证书，最低 TLS 1.2。HTTP 禁跟随重定向，显式 `max_redirects=0` 覆盖[客户端默认值](../../pkg/egress/client.go)。受控 Webhook 签名并带消息 ID，厂商协议使用专用认证，剥离内部认证和追踪头。按租户、目标及凭据修订隔离连接池，策略收紧先停止发放授权、关闭相关长连接再核验。权限变更不能只等待网络规则刷新。
- Compose 默认只接隔离测试端，常规 CI 和压测无生产目标或真实调用凭据。专用测试网络中的模拟端只允许固定地址和端口，禁止把测试豁免复制到生产。真实收件独立环境使用核准目标、短期身份、测试收件人和费用上限。Compose 结果不能代替集群 CNI 的出口证据。

## 4. 持续授权和租户生命周期

### 4.1 授权的提交点

持续授权由直接登录本租户的 USER 授予，要求 `DATA_SCOPE_ALL` 和完整动作权限。长期运行版本保留授权主体、权限清单、范围、对象和修订摘要，以及 IAM 的 `tenant_epoch`、`principal_epoch`、`grant_epoch`。需要审批时同时固定审批人。新增出站端点须通过目标测试及业务审批，业务审批与运维网络放行相互独立。平台代租户、服务账号和 APP 触发不能替代长期授权。运行时权限复核见[身份和集成设计](p3-integration.md)。

下图是两个出站单元共同的时序约束。图中的事务分别在各自服务库内完成。租户停用与最后一次写出之间存在竞态，在途效果必须保留证据。

```mermaid
sequenceDiagram
  autonumber
  participant W as 出站进程
  participant B as 所属服务内侧
  participant A as 身份与范围权威服务
  participant D as 本服务数据库
  participant T as 核准目标
  W->>B: 申请已领取意图的一次派发
  B->>D: 校验归属、租约、版本和未决状态
  B->>A: 批量复核授予人、范围、对象与三项授权代次
  A-->>B: 当前授权快照或拒绝
  alt 超时、缺项、失权或代次变化
    B->>D: 记录暂缓或终结旧代
    B-->>W: 拒绝交付材料
  else 授权有效
    B->>D: 比较租约和修订，提交唯一尝试
    B-->>W: 本次材料与最晚开始时间
    W->>W: 核对时限、目标、协议及真实连接地址
    W->>T: 受控写出
    alt 收到可验证回证
      T-->>W: 受理或送达证据
      alt rule-sink
        W->>D: 按组和尝试 ID 提交有限结果
      else notify-egress
        W->>B: 按尝试 ID 报告结果
        B->>D: 核验并归并
      end
    else 请求可能送达但结果不可证
      B->>D: 超租约后标记未知并安排对账
    end
  end
```

- `iam.BatchCheckGrants` 每批同租户至多 100 项，按主库同一快照检查。同时比对租户、USER 或 APP 主体及租户共享权限三项代次与授权快照。初次授权记录全链每个主体的三项代次，续租和派发必须带原 `expected_epochs`。任一缺失或变化都拒绝沿用旧授权，恢复到相同权限集合也不能复活旧意图。禁止用复核返回的新值更新旧意图。匹配与连接租约从发起复核起最长 5 s，每 2 s 主动续租。收到吊销、权限变更或停租广播即作废。重连、慢消费者、版本倒退、广播丢失嫌疑也要重验。调用失败不得延长旧租约，迟到的旧复核响应不得覆盖新失效记录。
- 每批具体派发需重新强校验，许可从复核起最多 1 s，实际截止时间取各授权、版本、工作租约和业务到期时间的最早值。超时未写出时丢弃材料，按本服务的尝试状态处理。结果不明时只做状态查询或回证核对，禁止重发整条链。command 在物理下发与离线补发前还需调 `rule.AuthorizeCommandDispatch`，rule 增加 command 的验签公钥与该方法的入站权限。
- 在 rule-eval 和 command 分别挂载同一份只读、经审核的 `rule_command_targets`，按租户、产品、方法或 Topic、版本固定风险、已验证的设备幂等键映射、保留期限与验收证据摘要。发布和实际派发均检查版本及适用范围。缺项、过期或摘要不一致时拒绝相应动作。变更先停止受影响路径，两个单元全部切换后用批准的目标复验，再恢复派发。M1 不发命令，命令端到端验收单独准备该清单。
- sink 由本组登录账号按尝试和租约代次把有限结果写回 rule 库。notify-egress 仅调用 `GetDispatchOffer`、`ArmDispatch`、`GetDispatchMaterial`、`ReportDispatch`，报告失败只重试报告。未取得本次材料不得复用旧密钥或连接授权。
- API 变更请求沿用稳定 UUIDv4 的 `request_id`，动作、投递和通知有各自的 UUIDv7。重试、复核、补偿要关联原业务键，不能用 24 h API 请求去重窗口替代业务去重。

### 4.2 停用、恢复与注销边界

下图表示 P3 各单元对租户的放行条件。状态从 IAM 权威代次、已发布版本及其授权推导，无新增租户状态表。

```mermaid
stateDiagram-v2
  state "待核验" as Pending
  state "可运行" as Active
  state "暂停派发" as Hold
  state "旧代封存" as Retired
  [*] --> Pending
  Pending --> Active: 主库确认启用且授权与范围齐全
  Active --> Hold: 租约失效或权威不可用
  Hold --> Active: 同代复核通过且意图有效
  Hold --> Retired: 确认停租或失权
  Active --> Retired: 确认停租或代次变化
  Retired --> Pending: 重新授权并建立新版本
```

| 时机 | 运维动作和服务行为 | 验证 |
|---|---|---|
| 开通 | 核对 IAM 内置角色目录、TDengine 档位、出口套餐与明确的 sink 组映射。初始化范围快照并追平增量，再发布绑定。密钥按需创建 | 先用零外发试跑验证目标、权限和状态代，未授权租户不能命中 |
| 临时失联 | 停止发放本批许可，关闭已过期的连接，按租户退避。对已接管意图保留检查点。依赖恢复后复核当前代次、到期与授权 | 故障覆盖 5 s 租约上限和重复投递，其他租户继续运行 |
| 停用或失权 | IAM 停用租户推进 `tenant_epoch`。主体授权、共享权限的撤回分别推进 `principal_epoch`、`grant_epoch`，与权威变更同事务提交。各服务失效缓存、停 WS 和新动作，清扫旧代等待并按版本取消登记，抑制尚未发出的通知和重试。仅收敛已发送的回执、审计及对账。停止新下载签名，必要时撤销对象访问 | 丢弃所有广播，分别验证快速停启租户、撤销后立即恢复主体和角色授权，旧代消息、延时、离线命令、订阅票据、出站租约均不得获新许可。已出站的尝试保留原状态 |
| 重新启用 | IAM 保持已增加的代次。核对主库、密钥、配额和范围，重新授权配置并显式发布，新建状态段。查明原因前不恢复旧任务 | 用新旧两个意图分别验证，新代可发，旧代终止或隔离。不得按当前用户替换原审批人 |
| 注销请求 | P3 按停用处理，盘点跨库任务、订阅、对象、密钥、归档与保留义务。P4 起按[清理与注销](p4-purge.md)提交 `DeleteTenant`，冷静期内由运维移出 SINK 路由，到期自动清除并签发证明 | 保留未清事项清单，不删除租户来消除积压，不提前签发数据清除证明 |

## 5. 容量和可靠性

### 5.1 进程与连接预算

按[混合验收模型](p3-acceptance.md)估算。M1 是 10 万连接、每秒 1 万条 PROPERTY、30 min 稳态，共 1800 万条事件、3600 万个属性值。M1、M10 每条都含已注册的两个合法属性，温度参与规则，辅助序号 `seq` 只用于核对。M10 租户和负载扩大十倍后每秒 10 万条事件、20 万个属性值，作为 P5 集群定容输入。默认单组 `default`。开发每单元一个副本，M1 的 eval 和 sink 各两个副本，其他持久交付单元至少两个副本。下表是生产部署起点，CPU 按核，内存按 GiB。PG 客户端列按应用、平台、DEK 三池分开，DEK 使用独立连接池及同一应用账号。

| 工作负载 | 副本下限～上限 | 每副本请求 / 上限 | 每副本 PG 客户端 | 扩容依据 |
|---|---:|---|---|---|
| rule-eval | 2～16 | 2 核 4 GiB / 4 核 8 GiB | 24 + 2 + 2 | 每分区 `rule-eval` 的积压、CPU 与最老可派发意图 |
| rule-sink 每组 | 2～8 | 1 核 1 GiB / 2 核 2 GiB | 8 + 0 + 0 | 本组 durable 积压和健康目标的待执行量，单目标熔断不驱动无限扩容 |
| alarm | 2～8 | 2 核 2 GiB / 4 核 4 GiB | 24 + 4 + 2 | CPU、到期积压、信号与风暴桶延迟 |
| notify-api | 2～8 | 2 核 2 GiB / 4 核 4 GiB | 24 + 2 + 2 | `notify-send` 与到期待办积压、CPU |
| notify-egress | 2～16 | 1 核 0.5 GiB / 2 核 1 GiB | 无 | 可发且未受厂商限额阻断的最老派发、CPU |
| script-r0 | 2～6 | 1 核 1 GiB / 4 核 2 GiB | 无 | 沿用独立脚本池 60% CPU 目标和子进程内存预算 |

1. 三个新增库的连接需求在每单元两副本时为 `2 × (28 + 8 + 30 + 28) = 188`，最大为 `16 × 28 + 8 × 8 + 8 × 30 + 8 × 28 = 976`。每增一个 sink 组再留 64 个客户端。P2 本地 PG 为 400 连接，不能照搬到压测。M1 以 800 连接为预检起点，核对 P1、P2、P3 实际池上限合计不超过 640，其余留给迁移、运维和故障恢复。超限时先按实际服务容量调整池与 PG 内存，再启动负载。
2. 生产按 [PG-67～70](../standards/database-postgresql.md) 运行事务池，保留原用户，显式开启命名预备语句支持或选择无命名预备语句的查询模式。最少可用的 PgBouncer 实例也要容纳全部客户端。滚动时另计退出中的连接，保守按单组两个完整世代预留 1952 个新增客户端再加其他服务。逐库、逐账号、逐池实例的服务端连接上限合计不得超过 PG `max_connections` 的 80%。例如两台池实例每台给新增角色合计 120 个后端连接，需为原有池外另留 240 个后端槽。切主重连加抖动，验证峰值等待和超时。
3. 保持 P2 的高优先级仅用于 connector 和 processor。按[上行设计 §6.3](p3-ingest.md)另计原 processor 每副本上调 1 GiB 内存限额至 3 GiB，`GOMEMLIMIT=2400MiB`，增加一个 NATS 连接，技术异步上限 640。该增量另计于 P2 基线，不含在新工作负载请求合计内。依赖的 data-api、data-writer 各 2～4 副本，分别按 4 核 2 GiB 和 2 核 2 GiB 复核。PG、WAL、索引和历史备份按[各服务](p3.md)峰值与月分区保留期独立核算。scheduler 额外按 100 GiB 预留 cron 流水，另计一次性 timer。M1 先实测单位写放大，不能由每秒 100 个动作推断只写 100 行。
4. 同一 Deployment 只允许一个扩缩控制器。按流扩缩用 [KEDA JetStream](https://keda.sh/docs/2.21/scalers/nats-jetstream/) 的 ScaledObject，按分区逐个配置 stream、consumer、实际账号和 `lagThreshold`。其他信号通过同一对象的触发器加入，非队列工作负载用 HPA。CPU 默认目标 70%。队列起点取单副本健康实测每秒处理量乘允许排队秒数，按最忙分区选副本，未校准前固定 M1 副本。达到上限仍积压先排查依赖、租户和配额，扩上限前重算 MQ-53、连接和内存。
5. 新增单元设 PDB 至少存活 1 个，跨节点分布、反亲和。含持久消费者的单元滚动 `maxUnavailable=1`、`maxSurge=0`。script-r0 与 notify-egress 用 `maxUnavailable=0`、`maxSurge=1`，额外副本不放宽租户派发配额。整条链停机先限制上游新增并让存量收敛。每个 Pod 收到 SIGTERM 时按 [MQ-62](../standards/messaging-nats.md) 先撤就绪并关闭本地新许可，再停拉取，等待在途处理，逐条 ack 或 nak，执行 `Drain()`，最后释放 relay 租约。单个消费者排空时间必须短于其 AckWait 及容器宽限。默认 30 s AckWait 的消费者排空最多 20 s。管理面和 worker 各自处理截止时间要短于进程停止预算，后者短于容器退出宽限期。即使无额外副本，[退出中的 Pod](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/) 也可能仍占资源。按全部活跃拉取者核对在途量，超过设计上限的副本只预热不领工作。
6. 在表内六种单元各两副本时请求合计 18 核 21 GiB。加上两个 data 单元各两副本为 30 核 29 GiB，S1 额外双副本组再加 2 核 2 GiB，尚未计其余服务和中间件。M1 必须单独核对可用主机，禁止挤占 P2 规定的本机验收环境。每个 eval 副本为 M1 范围索引单列 1 GiB。按每台设备 1 KiB 加 4 个各 64 B 的关系条目，10 万设备双缓冲约 244 MiB，尚未计 Go 堆、编译计划与窗口。M10 同口径裸数据已约 2.38 GiB。全量复制索引时增副本不能降低单副本用量，M10 前按实际 RSS 调大请求与上限，容量不足拒绝新发布。

### 5.2 JetStream 节点与有效时间

下表给出单副本 MaxBytes 的 GiB 数，已汇总同类流。各环境 `P=8`，UPLINK、EVENTS、TRACE 分别均分到八个分区。PROC_PLAN 一行是八个分区的计划段总额，每分区分别 0.25、4、32 GiB。PROC_GUARD 为八分区共用的 16 MiB，按一份计入。其余各行是独立流。SINK 先计一个组。流名、过滤、投递、ACL 和 DLQ 按[共享契约](p3-contracts.md)。保留现网更大的上限，逐流扩大后重新求和。

| 流或预算 | 开发 R1 | M1 三节点 R3 | M10 五节点 R3 |
|---|---:|---:|---:|
| UPLINK | 0.25 | 12 | 128 |
| EVENTS | 4 | 28 | 384 |
| TRACE | 0.125 | 4 | 48 |
| SCRIPT_RETRY | 0.0625 | 2 | 24 |
| INGEST_RECEIPTS | 1 | 8 | 8 |
| PROC_PLAN | 2 | 32 | 256 |
| PROC_GUARD | 0.015625 | 0.015625 | 0.015625 |
| TIMERS | 0.03125 | 1 | 4 |
| DOMAIN | 2 | 16 | 192 |
| AUDIT | 2.5 | 2.5 | 48 |
| TASKS | 0.5 | 0.5 | 4 |
| DLQ | 0.5 | 0.5 | 8 |
| RULE_EXEC | 1 | 8 | 8 |
| SINK_default | 0.25 | 4 | 4 |
| SUB | 1 | 8 | 128 |
| NOTIFY | 0.25 | 4 | 8 |
| **单副本合计** | **15.484375** | **130.515625** | **1252.015625** |
| `stream_budget_bytes` 对应 GiB | 20 | 160 | 1536 |
| 每节点 `max_file_store` 的配置字面量 | `24GB` | `192GB` | `1920GB` |

- 同步 `apps/iotctl/internal/config` 默认值、`configs/iotctl/dev.yaml`、`deploy/nats/nats-server.conf`、`deploy/nats/nats-cluster.conf` 和环境专用取值。`stream_budget_bytes` 依列顺序写入整数 `21474836480`、`171798691840`、`1649267441664`。`natsinit` 校验单副本总额，选主 KV、存储开销及重建余量另外核对。`max_file_store` 的三档实测期望分别为 `25769803776`、`206158430208`、`2061584302080` 字节。上线前验证恰达预算可通过，超过一字节即拒绝。扩大分区计划、SINK 组数或旧流上限均应重算。
- 开发单副本合计 15856 MiB。M1 的 S1 故障对照多一组时合计 134.515625 GiB，仍低于单副本预算。M1 三节点总业务上限为 391.546875 GiB，双组时为 403.546875 GiB。按每节点 192 GiB 共 576 GiB 准备文件存储，另计文件系统、监控、测试证据和其他数据库空间。配置后核对 exporter 实际返回的字节数。三节点 R3 丢一台可保仲裁，无法在原余下两台上恢复三份副本。
- M10 单组三份业务副本合计 3756.046875 GiB。五节点失一台后重建，均摊每台约 939.01 GiB，实际须逐台验证分区放置、不可分割的最大流、选主 KV、复制日志和重建临时空间。超过账号、节点或业务流预算任一项均暂停新组接入。以上是存储预留，IOPS、复制带宽与 fsync 延迟须在对应负载下另测。
- 停顿型队列的剩余秒数取 `min((MaxBytes - 已用字节) / 峰值入流字节速率, MaxAge - 最老未完成消息年龄)`，按分区取最小值并扣除处置余量。设计容量按目标缓冲时间乘 1.2，覆盖 TDengine 维护时目标至少为维护窗口的 1.5 倍。每条双属性消息含头先按 1 KiB，实测若更大须调高。data 扩大 EVENTS 过滤范围后，RAW、REPLY、DELIVERY、COMMAND 等额外持有的字节、确认延迟和带宽都要计入。M1 按 P2 更保守的 11100 条/s 估算，空 EVENTS 约可容纳 44 min。单分区偏斜会缩短时间。M10 以 111000 条/s 同口径约 60 min。RULE_EXEC 每条 2 KiB，M1 每秒 100 条、M10 每秒 1000 条，8 GiB 分别约 11.65 h 和 69.9 min，不能按 24 h 安排停机。
- 在上述速率和均匀分区假设下，按 1.2 和 1.5 两个系数反推的维护窗口上限分别约 24.5 min、33.6 min。M1 的 30 min 故障演练另设场地，不能照此安排生产维护。若要为 11100 条/s 的产线安排 30 min 维护，空 EVENTS 至少需 `11100 × 1024 × 1800 × 1.5 × 1.2` 字节，约 34.30 GiB，另计现有积压与偏斜，必须先扩整套预算。
- PROC_PLAN 每个实际源位置含头先按 1.5 KiB，开发、M1、M10 分别采用 `2^12`、`2^18`、`2^20` 个位置一块，单块约 6、384、1536 MiB。M1、M10 只按每秒 1 万、10 万个 PROPERTY 源位置均匀分布且完全停止回收，从空流到 80% 停止线分别约 29.83、23.86 min。按最忙分区、分片、并发败选、脚本和状态流量重测。M1 的 30 min TDengine 故障场景须保持回执合并与满足条件的计划回收可用，不能假设计划也可停 30 min。
- INGEST_RECEIPTS 每批含头估 2 KiB，M1、M10 每秒 1000、2000 批，8 GiB 空流按字节约可容纳 69.9、34.95 min。24 h 仅是最长保留。按 1.2 和 1.5 系数反推，涉及回执停收的维护上限分别约 38.8、19.4 min。实际按源分散、脚本重试、批次大小和未发积压重测，禁止直接用峰值事件数除以 64 估批数。计划段按 §7.6 单独检查，不能拿已清空的回执空间替代未释放的计划容量。
- DOMAIN、SUB 使用 Limits，历史最远可回看时间按 `min(MaxAge, MaxBytes / 持续入流字节速率)` 估计，再用实际首序号和最老消息时间核实。DOMAIN 每条按 2 KiB，M1 的通知结果 10 条/s，另假设告警、修订及其他领域事件 10 条/s，合计 20 条/s，16 GiB 约 4.85 d。M10 按 200 条/s、192 GiB 约 5.83 d。两档都可能早于 7 d 被淘汰。7 d 是保留上限，P3 不承诺可回放整周，必须能识别缺口并按 §8 对账。若需保满 7 d，按上述速率和 1.2 系数分别至少预留 28 GiB 和 277 GiB，并重算总预算。
- SUB 假设 2 KiB/条、10 和 100 条/s，8 和 128 GiB 均能容纳 72 h。只要实际均值分别超过约 3.24、5.18 KiB 就可能提前产生缺口。单订阅还受其条数和期限限制。组确认不延长保留。SINK 每条指针按 4 KiB 上限、每目标 2048 条，开发 16 个目标折合 128 MiB，生产 256 个目标折合 2 GiB，另留存储和瞬时波动空间。单目标触顶与分组流满分开处置。
- NOTIFY 同样按 2 KiB/条、10 和 100 条/s，理论字节缓冲约 58.3、11.65 小时，受 24 h 上限再次裁剪。单条的业务过期时间可能更早，实际可发余量还要扣除接管与授权时间。按[通知预算](notify.md)另测真实载荷和重试。

### 5.3 Valkey 与消息授权

- P2 `deploy/valkey/start.sh` 已预留 `rule` 账号，读写 `iot:rs:*`、只读 `iot:dp:*`。P3 另为 rule-eval 开通 `iot:rl:rule:*` 限流与下述设备证明的只读权限。禁止枚举键空间和写最新值。订阅票据在 `iot:rs:ticket:*` 下缓存 30 s 的定位信息，单次使用由租户事务内的 CAS 保证。状态投影按[运行时](rule-runtime.md)采用单键 Lua 比较版本，TTL 为 86400 s，PG `rule_state` 是恢复依据。
- P2 `pkg/latest/writer.go` 定义的最新值键 `iot:dp:<tenant32>:{<device32>}` 与新增的 `iot:dp-proof:<tenant32>:{<device32>}` 按相同设备 ID 同槽。仅 data-writer 对两者有读写权，增配 `~iot:dp-proof:*`。同一次 `EVALSHA/EVAL` 完成版本比较、更新或失效及续期，核对 `HMGET/HVALS/HSET/HDEL/DEL/TIME/EXPIRE` 等脚本所需权限。同毫秒只有同代既有证明与本次完整证明、值字节均一致才可原样保留。不同 `mid`、不同字节、资格冲突或已撤证的同毫秒写一律不签。撤证后仅更晚且越过安全下界的合格点才可重新签发。`MarkBackfilled` 不创建证明。验证实际写入、回填与连接重建，不因脚本缺权限而回退到只写原键。
- rule-eval 对两键只授 [Valkey 的读取模式](https://valkey.io/topics/acl/) `%R~iot:dp:*` 和 `%R~iot:dp-proof:*`。用 `EVALSHA_RO` 或 [EVAL_RO](https://valkey.io/commands/eval_ro/) 在主节点的同一脚本里先以 `HSTRLEN` 限制字段宽度，再用 `HMGET` 核对两键，关闭 `read_only`、`route_by_latency`、`route_randomly`。测试直接写和通过本服务其他 Lua 脚本改写两键都被拒绝。data-api、通用 reader、processor 与出站单元不获得证明访问权，禁止使用共享管理口令。失去当前 `@proof_epoch`、指纹不匹配、过期、缺值、回填无证明或路由不可信均返回 `UNKNOWN`，不能改查普通历史推断。
- 冷填时核验本轮 `@fill_id`，普通历史完整后再由主节点 `TIME` 固定 `F=@backfilled` 和 `H=@proof_floor`。有 §7.6 的连续检查点、旧输入和相应原始历史完整可证时取 `H=F+2s`。普通回填完整、无已知缺口但缺少加速证据时，覆盖 P2 允许的 5 min 未来点，取 `H=F+302s`。采样时间必须严格晚于 H，不追认等待中已写的旧点。平台接收端、Valkey 主与候选主相对 UTC 绝对误差各不超过 1 s。已知缺口不能靠等待放行。时钟失证、超界、回拨或无法排除切主丢失撤证时，冻结相关写证、读证与待派发动作，核查既发效果，按 §6.2 换代。
- 假设 M10 活跃 1 万状态键、典型每键 1 KiB，加两倍余量及一个从副本约 40 MiB。若每键接近 64 KiB，单份载荷就约 625 MiB，另计键、过期索引、碎片、票据、限流与复制。按租户状态数量和字节双限额准入。监测原有会话和最新值余量，不允许以淘汰这些键给规则腾空间。
- P2 `deploy/nats/nats-server.conf` 仍为 rule、alarm、notify 配置共用 `SERVICE_PERMISSIONS`。上线前移除三个旧入口，按实际单元和组换独立用户，补齐其他旧用户的拒绝项。选主键、逐分区消费者与重放范围分别核对。普通业务账号不得建删流、清空流或操作其他组的消费者。出站通知和脚本池完全不发放 NATS 凭据。

### 5.4 审计与生产预算

按 [API-124](../standards/api-design.md)、[SEC-120](../standards/security.md) 对有副作用的授权、读取后改变订阅状态的请求以及敏感收件人解析保留脱敏业务审计。执行尝试证据和审计分别有保留责任。以 M1 稳态连续运行估算，每秒 80 次 `AuthorizeSinkAttempt`、10 次订阅领取、10 次确认、10 条站内信各两次收件人解析，合计 120 条/s。旧有业务假设 15 条/s，合计 135 条/s。M10 全部乘十。每条按 1.5 KiB 估算，投递重试、批量接口、管理写和真实渠道负载另测，旧业务也要重新取样。

| 估算项 | M1 速率持续 | M10 速率持续 |
|---|---:|---:|
| §5.2 测试场地空 AUDIT 的预计缓冲 | 3.60 h | 6.90 h |
| AUDIT 满足 24 h 缓冲并乘 1.2 后向上取整 | 21 GiB | 201 GiB |
| 仅上调 AUDIT 后的生产单副本流总量，单组 | 149.015625 GiB | 1405.015625 GiB |
| 相应生产业务流预算 / 每节点文件存储 GiB | 160 / 192 | 1536 / 1920 |
| 独占数据盘按文件存储上限占 80% 折算，GiB/节点 | 240 | 2400 |
| 全部审计按 7 d 保留的源 outbox 载荷估计 | 117 GiB | 1168 GiB |
| [iam](iam.md) 按默认 365 d 的审计载荷估计 | 5.95 TiB | 59.47 TiB |
| 转发与订阅 inbox 单独按 30 d 估算 | 78.8 GiB | 788 GiB |

- M1 与 M10 测试保留 24 h 缓冲告警和实测证据，用专门的告警接收端。生产 AUDIT 提档后三份合计 447.046875、4215.046875 GiB。M10 失一节点后均摊约 1053.76 GiB/台。生产按提档后的总量复核，取实测峰值与该表较大者。若扩大 DOMAIN、增加分组或延长设备维护窗口，独立累加并重新分配。实际磁盘还要覆盖日志和非 JetStream 数据，预留的 20% 仅用于吸收偏斜与恢复。不能用磁盘标称容量配置业务流上限。
- 估算采用全量 outbox 路径。实际的同步审计或已获准缩短保留的部分单列。PG 数据另计行、索引与分区跨月余量，按 [IAM 存储估算](iam.md) 的索引倍数先乘 2，再测 WAL、从库、备份、维护空间及回放速率。转发每成功动作两条、订阅每条一条，按 170 或 1700 条/s、192 B/条。还需叠加其他 inbox、状态和执行流水。验收必须验证 `iam-audit` 的实测消费能力和积压追赶速度，禁止因审计积压跳过审计。

### 5.5 可信样本与归档核销的增量

采用[运行时](rule-runtime.md)和[分析设计](p3-data.md)的满载假设。下表的最新值证明是原 P2 最新值和 §5.3 规则状态之外的增量。镜像与执行摘要按逻辑行估算，不预扣压缩收益。独立待核销行与已发 outbox 同时计量。

| 资源 | 估算依据 | M1 | M10 |
|---|---|---:|---:|
| Valkey 新增属性证明 | 每台设备两个合法属性，含字段开销平均 192 B/属性，双键代次与额外键头合计 384 B/设备 | 73.24 MiB/份 | 732.42 MiB/份 |
| 证明内存预留 | 两倍容量余量和一份从副本，共四倍 | 293 MiB | 2930 MiB |
| 证明更新负载 | 每条 PROPERTY 一个脚本，每属性正证明 97 B，流量只计新增的证明字节 | 2 万份/s，1.94 MB/s | 20 万份/s，19.4 MB/s |
| TDengine 合格数值镜像 | 温度和 `seq` 同一 `(ts,mid)` 占一行，80 B/行，全部合格，档位 `d90` 保留 90 d | 1 万行/s，单份每日 64.37 GiB，共 5.66 TiB | 10 万行/s，单份每日 643.73 GiB，共 56.58 TiB |
| TDengine 执行摘要 | 增加 `wire_digest` 后按 576 B/行，保留 400 d | 100 条/s，单份 1.81 TiB | 1000 条/s，单份 18.10 TiB |
| TDengine 小时与日汇总 | 每台设备一条序列，每天 `24 × 3 + 2 = 74` 行含正常重算，每行 256 B，保留 3650 d | 单份 6.29 TiB | 单份 62.89 TiB |
| TDengine 增量合计 | 前三项未舍入的单份估计合计，三副本乘 1.3 | 53.65 TiB，内含镜像 22.07 TiB | 536.52 TiB，内含镜像 220.65 TiB |
| PG 检查点及缺位位图 | 每秒一份 2 KiB 检查点保留 48 h。另按三类来源各 24 h 缺位、每 8192 位含索引 2 KiB | 337.5 MiB，加 0.60 GiB | 337.5 MiB，加 6.03 GiB |
| PG 连接前缀 | 每台含候选、索引 512 B | 48.83 MiB | 488.28 MiB |
| PG `rule_archive_pending` | 按 2 KiB/条，暂未核销的 60 s / 1 d / 30 d 载荷 | 11.72 MiB / 16.48 GiB / 494.38 GiB | 117.19 MiB / 164.79 GiB / 4943.85 GiB |

- Valkey 按设备样本用运维权限抽测 `MEMORY USAGE`、主从流量和脚本耗时，禁止扫描全库。按最满主分片复核 P2 会话、最新值和新增状态的总占用。70% 预警，85% 停止新增准入。用实际设备数、属性个数与平均宽度重算，不假设永远每台两个属性。同毫秒逐项比较最多额外增加两次脚本内 HMGET，M1、M10 约每秒 2 万、20 万次。全冷启动另增至少 10 万、100 万次回填脚本及检查点核实和跨库读取。M1 的 3 min 预热短于保守等待 302 s，跨设备专项先等真实冷填、越界和新上报，再分别测有证和无证路径。
- data-writer 处理回执在每副本 10 个 PG 连接中至多占 4 个。按[分析设计](p3-data.md) M1 两副本、M10 四副本，保留 25% 吞吐余量时平均处理不超过 6.4 ms。确认热块锁竞争、每秒检查点、乱序空洞、状态重连和扩宽 EVENTS 消费后的 WAL 与复制。补测 writer 增副本导致的源批次变化，禁止因 PG 池告急跳过登记。
- TDengine 另计原数据、其他路径、索引、WAL、备份与异常修复代次。测同一设备同毫秒覆盖、跨产品和档位分布下的双写吞吐。数据盘达 80% 时按[分析设计](p3-data.md)暂停非必要重算和新增任务，保留必要写入及修复空间。PG 待核销区另计行、索引、复制、膨胀及 WAL。30 d 仍须显式处置，不能把满 30 d 当作可自动回收的保证。

## 6. 首装、升级与回滚

### 6.1 发布前置

同一份清单渲染应用、三套访问层、流及用户、目标清单、观测规则和验收参数。记录版本摘要、环境、值班人、授权单、旧配置版本、回退镜像、迁移版本、容量复核时间和采样时钟偏差。禁止在报告中保存 Secret 或带凭据的连接串。

1. 候选构建通过 `make ci`、`make lint-helm` 与[阶段验收](p3-acceptance.md)对应环境的前置检查。复核新旧 proto、权限目录、错误码和 IAM 存量角色的差异，特别是已有通配授权与 APP。完成备份可恢复性抽查和 P2 回归。任一依赖没有兼容读写版本，先拆分发布。
2. 空环境建立库、拥有人、受限登录、KEK、受信身份、S3 访问、TDengine 账号以及监控。租户 ID 由 [IAM](../../services/iam/internal/biz/tenant.go) 生成。未建账时先不启用任何 sink 组，基础部署后补齐清单。没有有效清单的 sink 组不建流、不发凭据、不启动、不接受绑定。禁止为引导临时开放 `sink.>`。
3. 既有 P2 升级先冻结变更，限制新接入、设备上行、新指令与管理写。确认旧生产者已排空或记录不可变的最后提交点，核对分区、outbox、在途指令、重试与定时任务。约定切换起点，关闭新规则发布、订阅入口和外部目标。即将触发的旧任务仍由兼容版本承接。无法在允许的停顿和缓冲内完成时终止切换。
4. 授权运维上下文执行下列前检。保存已有流上限、用量、保留策略、分区、消费者水位和副本。对照新清单逐项核准差异。只允许预期的新增或扩容。旧的无限额流按实测用量、峰值和维护窗口转为有界，禁止缩小正在使用的上限、修改分区数或在线替换存储类型。

```bash
iotctl --config "$config" nats status
nats stream report
```

扩容并核对可用空间后执行建流。下例面向三副本环境，开发单节点改为 1。P3 扩展 `iotctl` 的预建和校验清单，另验每个流与 KV bucket 的实际副本、leader、跟随者追赶状态及集群授权。中途失败先查差异再幂等重跑，跨流变更无原子性。

```bash
set -eu
iotctl --config "$config" nats init --replicas 3
iotctl --config "$config" nats status
nats stream report
```

### 6.2 本地及集群引导

**Compose** 沿用 `make env`、`make up`、`make smoke`、`make verify-obs`。P2 把 `s3-init` 放在常驻服务健康之后，P3 将其在 demo 下改为 alarm、data 依赖的前置作业，移出对应的事后执行列表。纯 infra 仍单独初始化。三库迁移、建流、初始化与消费者检查使用 [service_completed_successfully](https://docs.docker.com/compose/how-tos/startup-order/)。就绪先后取决于真实依赖，禁止成对配置相互回调服务的启动依赖。

- 保留 P2 `wait-data-consumers.sh` 的检查。追加独立的一次性检查器，使用仅能读取所需流与消费者元数据的账号，等待 §6.3 的新增项。让 eval 可在对端尚未启动时先注册消费者，出站任务等到各自依赖就绪再领。拦住 connector、外部入口和可触发新业务的测试驱动。超时指出具体缺项，停止启动。writer 只加 §7.6 明列的检查点元数据权限，其他消费者信息由检查器核对。
- 每个本地服务的健康检查与集群同路径。`stop_grace_period` 不短于 §6.3 的容器宽限，不能沿用短于导出步骤的默认停止时限。超时检查迁移退出码、凭据、选主和消费者详情，修复后重跑。旧卷检查建库脚本遗漏和权限差异。不得用 `clean-data` 证明旧卷可升级。

**Helm** 沿用 P2 三套先行访问层。[pre-install](https://helm.sh/docs/topics/charts_hooks/) 在普通资源之前执行，禁止迁移等待尚未由应用创建的凭据。以下示例只在已授权集群执行。变量分别对应已有发布名、审核过的非敏感取值文件、应用命名空间和两个 TDengine 适配器命名空间。

```bash
set -eu
chart=deploy/helm/starling
helm upgrade --install "${release}-reader" "$chart" -n "$readns" -f "$values" \
  --set-string readerAccessFor="$release" --set-string readerClientNamespace="$ns" --wait
helm upgrade --install "${release}-writer" "$chart" -n "$writens" -f "$values" \
  --set-string writerAccessFor="$release" --set-string writerClientNamespace="$ns" --wait
helm upgrade --install "${release}-access" "$chart" -n "$ns" -f "$values" \
  --set-string migrationAccessFor="$release" --wait
for svc in iam product device pki scheduler command data rule alarm notify; do
  kubectl -n "$ns" wait --for=condition=Ready --timeout=180s \
    "externalsecret/${release}-$svc-migrate"
done
helm template "$release" "$chart" -n "$ns" -f "$values" --show-only templates/migrate.yaml
```

1. 对照十份迁移凭据、十份网络策略、ConfigMap、非敏感字段与 Job 标签。失败停止。Job 只运行兼容旧版的 expand。重跑前核对 goose 历史、已提交 DDL、并发索引和锁等待。租户数据由 PG-56 登记的平台任务分批回填，每次不超过 5000 行，限速并保存水位，追平再切读。常驻镜像分阶段覆盖时，迁移镜像取数据写入方，对应 `image.canary.data-writer`、`rule-eval`、`notify-api` 的摘要。同一服务禁止新单元要求尚未安装的表。
2. 空库首次执行受控迁移、IAM 管理员引导、PKI 密封包导入，再撤销临时授权。**仅初次安装**运行 `helm install "$release" "$chart" -n "$ns" -f "$values" --set writerBootstrap=true --wait --timeout 25m`。只起原 writer 及其依赖、调度和接入准备单元。排除 script-r0 和新增常驻单元。检查 16 个 scheduler 分片、全部固定超级表、原 data 消费者及 `data-rule-exec`。此时若已有系统巡检到期，由 TIMERS 暂存，完整部署核对最近应巡检日。
3. 确认入口限制仍在，再执行 `helm upgrade "$release" "$chart" -n "$ns" -f "$values" --set writerBootstrap=false --wait --timeout 25m`。既有环境直接走完整部署。先更新 IAM、范围来源、scheduler 和其余兼容提供方，再分批更新调用方及业务入口。首次切换可信写入时 data-writer 与 processor 按下述专用顺序执行，不能套用兼容滚动。自动切换前必须兼容混合版本。IAM 新旧写入方混部时冻结影响授权的管理写与授权签发。确认所有旧写入方退出、三项代次初始化或推进、缓存和在途旧复核失效后，才发新许可。禁止在旧设备写入方仍可能漏记变更时建立最终范围基线。完整部署期间旧业务接收端仍须能处理已提交任务。
4. 空环境先按无组清单完成公共部分。仅允许受控客户端通过 apigw 调用必要的 IAM 管理方法，建立验收租户。核对真实 ID 后补齐 §3.1 组身份、列权限和出口策略，按含组的清单重新执行建流、访问层检查与完整升级。Compose 首装同序，在 `make smoke` 建立验收租户后由引导流程核对并加入该组。该流程按租户编码查重，拒绝复用归属不明的旧租户。生产入口和自动发送在组验证完成前都保持关闭。
5. 扩展 Helm 测试验证空环境和升级清单。常驻和迁移各自的适用版本、部分失败后的幂等重跑、访问层遗留策略、双 Secret 轮换、关闭入口时的后台行为都要有结果。禁止升级到或回滚到 `writerBootstrap=true`。只有旧版本和存量任务均已退出、回退窗口关闭，才在后续独立迁移中执行 contract。

**从 P2 切换到可信写入** 时，Compose 和 Helm 都要保留旧写入者全部退出的证据。在同一环境的维护窗口内分步执行。

1. 冻结新上行、指令入口、状态发布与设备增删，暂停可重放到相关分区的作业。保留当前消费者，排空旧 UPLINK、脚本重试、待发及所有在途 EVENTS，逐分区核实 `device-status` 与时序状态处理。排空防抖待办或证明其不早于基线切点。保存生产及确认水位、DLQ 例外清单、旧镜像与凭据版本。禁止将仍由旧 processor 处理的事件记入新的覆盖区间。
2. 在编排清单中停止旧 writer 的自动扩缩和自动拉起，按 MQ-62 退出所有旧写端和回填进程，确认没有残留 Pod、脚本、离线重放及可复用的旧身份。收回旧凭据并逐节点断开已有写连接。[ACL SETUSER](https://valkey.io/commands/acl-setuser/) 只停用账号不会驱逐已认证连接，受控维护可在换代空档按用户执行 [CLIENT KILL](https://valkey.io/commands/client-kill/)，复核旧连接为零且旧凭据重连失败。未确认退场时禁止写新证明。
3. 部署流程为整个可信写入代分配一个 UUIDv7，经只读配置 `latest.proof_epoch` 同步给全部 data-writer 和 rule-eval。核对 `IOT_DATA_LATEST__PROOF_EPOCH` 和 `IOT_RULE_LATEST__PROOF_EPOCH` 的值。两键的 `@proof_epoch` 均以 `p3/` 加无连字符的该 UUID 编码，读者按同一规则校验。空环境也须在首个 writer 启动前分配。禁止每副本、每次启动自行生成。兼容原地升级可沿用同代。
4. 封流时把 `data-writer-tdengine` 原 durable 的三个过滤器原位改为 `iot.evt.*.>`，严禁删除重建。以已核清的旧尾初始化 §7.6 的前缀，空流为零。复核每个流与 durable 的创建时间、过滤器、来源代、真实池集合、计划段和回执。先启动新版 data-writer，由 `schema.data` 创建或核对固定表、执行摘要列、产品数值镜像和路由。升级所有 processor、data-api 与 eval，检查每个副本的镜像摘要与配置，恢复完整副本数和控制器。旧 processor、旧 writer、旧回填和旧消息没有退出前，禁止开通依赖可信点的规则。逐个验证 §6.3 的消费者并用合成数据验证合格、补传、模拟、过迟、未来点和混合批次。
5. 选静止时刻 K，已纳入连接基线的全部状态变化严格早于 K。按[连接状态设计](p3-data.md)由 data-api 审计并以平台身份逐租户枚举全部有效设备，再按每页至多 1000 个明确 ID 调用 device，第二次请求才打开 `require_current_scope=true, include_connectivity=true`（后者为字段 11）。核实组织版本、ID 全集和真实连接时刻，保留完成标记。中途写入、缺项、旧版响应或过滤变化须重做，禁止用 K 替换原变化时间。静止检查与基线提交前只允许不改变该基线的隔离探针。
6. 核对每个路由段的可证实起点、版本、实际 KEEP、物模型与未修复区间，按[分析设计](p3-data.md)登记连续覆盖。镜像的 `source_from` 不早于可信切换，`complete_from` 取路由下界、来源起点、模型生效和不可恢复缺口的右界中最晚者。剪枝或语义变化须前推对应边界、更新 `coverage_revision` 并失效缓存。样本过迟、旧表缺标记、旧版最新值或恢复后重写的普通历史均不延长覆盖。只有整窗落入可信范围且无相交缺口时才允许该窗口参与规则。试切换与新建路由都要复核边界前后 1 ms 和跨档位窗口。

### 6.3 入口放行检查

按 [OBS-60～62](../standards/observability.md) 配置管理端口。`/healthz` 只检查进程，启动探针每 5 s、最多连续失败 60 次，存活每 10 s，就绪每 5 s，超时均为 3 s。`/readyz` 对启动完成、必要的 PG、MQ、缓存和工作循环逐项检查，单项最长 1 s，短时缓存。gRPC Health 与其一致。出站单元检查策略版本、必要的内部通道和领取循环，不拨业务目标。单一厂商或租户故障仅关闭相应路径，拒绝以递归调用对端就绪接口作为依赖检查。alarm 与 data-api 的导出步骤最多 90 s，另为两个收尾阶段各留 10 s，进程退出预算 120 s、容器宽限 150 s。notify 两单元分别按 30 s、45 s 配置。其余新增单元按 45 s、60 s 处理，长连接主动通知重连，到时未提交的工作不确认。

[Interest 保留](https://docs.nats.io/learn/jetstream/retention-policies) 不能补回消费者创建之前已经移除的事件。先用只读上下文确认以下对象，自动检查还要比较过滤、确认、投递、最大在途、实际拉取和 leader。命令成功只证明可以获取元数据。

```bash
set -eu
for p in 0 1 2 3 4 5 6 7; do
  nats stream info "PROC_PLAN_$p"
  nats consumer info "UPLINK_$p" processor-uplink
  for name in data-writer-tdengine data-writer-latest data-writer-cmdlog device-status rule-eval; do
    nats consumer info "EVENTS_$p" "$name"
  done
done
for name in data-dom-tsl rule-security rule-alarm rule-notify alarm-notify; do
  nats consumer info DOMAIN "$name"
done
for name in rule-timer alarm-timer data-timer notify-timer; do
  nats consumer info TIMERS "$name"
done
for name in data-task-dlq-replay data-task-export alarm-task-export rule-task-publish rule-task-recompute; do
  nats consumer info TASKS "$name"
done
nats stream info PROC_GUARD
nats consumer info INGEST_RECEIPTS data-ingest-receipt
nats consumer info RULE_EXEC data-rule-exec
nats consumer info NOTIFY notify-send
nats consumer info SUB rule-sub-index
for group in "$@"; do
  nats consumer info "SINK_$group" "rule-sink-$group"
done
```

- 每个 processor 按 [PropertyPoint 的逐点资格](p3-contracts.md)填写 `optional bool rule_eligible=4`。要求非模拟、非补传，且处理后的 `sample_time ≤ receive_time`、差值不超过当时产品 `LateThreshold`。缺失和 false 均不合格，不能让设备、租户脚本或重放工具补标。切换后出现缺位的旧来源须登记受影响区间。true 与信封矛盾时隔离并登记缺口。灰度同时检查边界等号、迟到多 1 ms、同包冷热两点和产品配置变更，确认每个属性的判定独立。
- 逐档核对 `data-writer-tdengine` 的写入。模拟消息沿用 P2 的跳过策略。普通表与扩展表按原计划写，合格数值按同一接收路由写入 `iot_d*.rprop_{pid}` 的 `rp_{device32}` 子表。按 `(ts,mid)` 核对同毫秒不同报告。所有本条必需的写入和 PG 序号登记完成后才能 ack。镜像失败时保留原消息和覆盖缺口，按原键、原路由重试，禁止另建一个抢占相同流量的消费者。普通降采样仍读原表。规则聚合不得以原表或降采样兜底。核对单边成功时对应消费者的确认位置，不假设两套存储原子提交。
- 在 `data-writer-latest` 做同槽探针。确认冷填完成，验证两种 H 前 1 ms 和恰等时均不得签发。依次写入严格晚于 H 的合格值、同毫秒同值的不合格点、同毫秒原值重投及更大毫秒的合格新点，规则读取依次得到有证明、未知、未知和有新证明。另验过期 `@fill_id` 的晚到结果无效。检查每次写入后的代次与字段指纹。旧 writer 能保留原值字节而绕过证明更新，探针成功也必须单独核实旧写者已经退场。
- 最后一个循环接收清单中每个实际组作为脚本位置参数。无组时不传参数。核对参数集合与已审批清单完全一致。另验原 command、processor、接入与审计链路。检查没有遗留测试观察者占用 Interest。核对 WS 单次票据、范围水位、计划加载、时钟、服务签名、公网拒绝、对象读写、分区、真实 CNI、审计与告警路由。用授权的单租户合成链路验证决策、告警、站内信与归档，先不允许客户外发。
- 对照部署清单核验 `PROC_GUARD` 和八个 `PROC_PLAN_{p}` 的逐 subject 限制、代次和初始边界。常规升级禁止重新初始化 guard。新代在封流时按 §7.6 为每分区核准激活前的最后源序号，由 iotctl 以预期 0 初始化并登记实际 guard 序号。各分区共享流，禁止硬编码返回 1。核对 PG 和技术流一致才能启用 processor。
- 核对实际解码池对应的 `processor-script-<pool>` 及 SCRIPT_RETRY 模拟和普通过滤集合，排除专用于规则的 r0。逐分区对照 §7.6 的计划段、平台回执和首个可信检查点。放行探针覆盖旧消息重投、逐项跳过、模拟和跨分区转存。未证明连续性的区间不得启用完整窗口。
- 生产每个发布阶段按冻结的合资格租户清单取累计集合。先一个受控租户，再 10%、50%、100%，向上取整，跳过重复集合。通过配置发布、授权与绑定生效时间控制，不随机分流同一租户的消息。未生效租户仍有正常 P2 业务流量。每阶段至少 30 min，且有有效样本和逐键对账，再核准下一批。需外发的租户还须核对对应渠道的 E1、N1 及出口策略。
- 任一未授权实际连接、错误收件、效果重复、证据丢失、代次倒退或无法证明隔离，立即停放量并处置。连续 5 min 健康负载下规则决策 P99 超过 500 ms、首次派发 P99 超过 2 s 或原数据面违反验收门槛，暂停新批。先对照变更前基线和分区，再决定缩回受影响批次。样本不足保持当前阶段，不把无流量当作达标。

### 6.4 调组和回退

- 迁移 sink 租户时先暂停其新转发，其他动作继续。核对未发、未确认、PG 接管、待重试及未知结果，排空旧组到明确终态或完成隔离。将该租户从旧流和账号移出，确认无重叠后才加入新流与登录映射。若是旧组最后一个租户，先禁旧组发布并按已排空的流退役流程处理，不能渲染空 Subjects。检查新组权限、目标容量和受控收件再解冻。迁移空隙由源端挡住新动作，不允许双写或沿用旧许可。
- 未激活阶段失败，保持入口受限，恢复兼容的配置与镜像组合，用相同检查确认原链路。已激活后先暂停有风险的派发及新版本，保留结果、对账、审计与必要消费者。评估是否能读取所有已持久化的计划、密文、状态、定时任务和新事件。只有满足兼容条件才以原摘要重新 upgrade，保留新版安全策略和数据库结构。否则隔离相应路径并前滚修复。
- 回退到不兼容的 processor 或 writer 前先停规则对最新值证明、数值镜像和相应触发的使用，封存覆盖终点，按 §6.2 撤销写入能力并断开在途连接。对已接受的归档和双写义务保留兼容处理能力，不能由旧版抢占。再次启用或自不可信备份恢复时重新分配 `latest.proof_epoch`，重新检查连续覆盖，禁止沿用旧证明或用 P2 的 `@backfilled` 标记恢复资格。
- 退回不识别首次规范化结果和回执的版本前，先停源并核实 §7.6 的未决计划、回执、脚本及连续检查点，保留能处理旧代的版本至全部收敛。禁止让旧 processor 接管未完成的原上行，或为绕过缺口而缩窄 EVENTS 过滤。重算任务和聚合暂存须先排空或按原任务取消，保留清理能力。
- 回退不得删流或 durable、执行生产 down、清空水位、撤掉仍在使用的公钥，也不能将所有 rule-eval 缩为 0 继续无限接入。已有 Interest 未确认会占用 EVENTS。若需要暂停求值，按剩余分区容量限流，必要时暂停上游。不得跳过已生效义务来清积压。维持能识别新任务的兼容版本直至收敛。已下发命令或已送达通知另按业务授权处置，恢复旧镜像不会撤回这些效果。

## 7. 观测与故障处置

### 7.1 当班视图

在 P2 的 `iot-infra` 和服务看板中增加 P3 总览。首屏按环境、release、工作负载和副本展示最近发布、就绪、错误率、时延、队列、硬性余量与审计写入。第二屏按源输入、有效决策、动作、接管、尝试及可证明终态分别计数。多个动作、重试和合并均会改变数量，依靠业务查询核对关系，禁止用吞吐差直接推算丢件。

- 在 `deploy/observability/prometheus/rules/mq.rules.yaml` 的流大小、序号、入流、积压、确认和无确认规则同时加入 RULE_EXEC、NOTIFY、SUB 及所有 SINK 组。读取实际账号 leader 的待投递和已投递未确认数之和，同名 durable 按流分开。暂停只抑制对应实例的派生噪声，缺采集、消费端全部离线、硬性容量和 DLQ 告警常开。Limits 的占用会自然接近上限，另看保留头部的推进速度、消费水位差和缺口计数。
- 指标只用已登记的低基数标签，单指标单实例最多 1000 条序列。禁止租户、设备、业务 ID、收件人、URL、完整 subject 作标签。以 exemplar 转 Tempo，沿 span link、trace_id 和边界日志转 Loki，再在授权界面查原意图。高权限操作与敏感材料访问单独写审计。保留脱敏证据与报告摘要，禁止导出正文、密钥或个人资料。
- 每份告警按 [runbook 模板](../templates/runbook.md) 建 `docs/ops/runbooks/<svc>/<告警名>.md`，附脱敏查询、操作界限、回退和复验。服务级 SLI 各自生成 30 d Sloth 规则与快慢燃烧率告警，用历史回放和规则测试校准。演练观察的是预警和处置闭环，短窗不能替代 30 d SLO。

在已锁定环境和 release 的数据源执行以下只读查询。值班人先核对序列是否齐全，再与 §6.3 的实际流配置和对应服务日志交叉确认。

| 检查 | PromQL | 处置起点 |
|---|---|---|
| EVENTS 与执行记录缓冲 | `min(iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-7]"})`、`min(iot_mq_stream_buffer_seconds{stream="RULE_EXEC"})` | EVENTS 低于 1800 s 触发既有告警。RULE_EXEC 同时监控归档水位和剩余时间，接近维护窗口先停维护 |
| 处理回执缓冲 | `min(iot_mq_stream_buffer_seconds{stream="INGEST_RECEIPTS"})` | 持续 2 min 低于 1800 s 预警。按 §5.2 复核 MaxAge、最老消息和计划段的更短余量。无采样时检查流、采集和副本 |
| 未交付及未确认 | `max by (stream_name,consumer_name) (stream_consumer:iot_mq_backlog_messages:max)` | 非暂停消费者连续增长 10 min 排查。积压且 10 min 无确认升级处置。对照最新确认时间、乱序与限额 |
| 事务已提交但未发 | `max by (svc) (iot_mq_outbox_lag_seconds)`、`sum(iot_mq_outbox_dead_records)` | 最老超过 60 s 或任何隔离、新增 DLQ，查对应 relay、流容量、选主和服务事务 |
| 调度分片 | `count(max by (election) (iot_leader_is_leader{election=~"shard-[0-9]+[.]scheduler"}) == 1) or vector(0)` | 少于 16 个时查租约与副本。另核对每个分片仅有一个有效持有者及最近的到期记录 |
| 网络与授权 | `sum by (reason) (increase(iot_egress_blocked_total[5m]))` | 区分应用拒绝、CNI 拒绝、证书错误与上游失败。拒绝激增查变更单，任何实际越权按安全事件处理 |

critical 5 min 内确认，目标 30 min 内缓解，15 min 未缓解升级服务负责人，30 min 升级架构组。跨服务数据丢失风险直接升级。warning 30 min 内确认，目标 4 h。疑似安全事件立即通知安全负责人和仓库所有者。影响多数租户超过 1 h 按同级上报。记录首次发生、影响范围、各提交点数量、处置人、恢复及遗留核查，恢复后持续观测至少 30 min。

### 7.2 四项验收失败时的处置

以下是按[验收设计](p3-acceptance.md)执行故障演练或值班时的处置顺序。所有注入都限于授权场地和受控目标。线上只采信已有监控、业务证据和按授权执行的恢复验证。

| 触发条件 | 先收敛影响 | 复验与恢复 |
|---|---|---|
| S1 单目标持续超时、`TARGET_QUEUE_FULL` 或同组健康端恶化 | 先看目标熔断、租户预算、PG 已接管量和 JS 分组余量。目标级限制只拦该目标。PG 单目标 4096 条或 64 MiB、单租户 16384 条或 256 MiB，以先到者为准。subject 2048 条与整流耗尽分开验证。未知 10077 或前次未确认时保留原业务键，不能断言永远失败。整流满暂停该组并恢复存储或接管能力 | 隔离场地将 X 阻断 15 min，另对第 2049 条、流满与 PubAck 丢失分轮验证。Y、Z、W 各 7200 条的 5 s 内成功率 ≥99.9%，P99 ≤2 s 且比无故障增加 ≤`max(20% × 基线,100 ms)`。健康积压 5 min 内清空，订阅 900 个序号连续。逐键核对 X 的已提交、失败、待查与未结，按受控探测恢复，未知不盲发 |
| A1 活动实例异常、信号缺号、封桶或升级逾期 | 先查原动作、托管修订、缺号、定时到期、抑制关系和桶成员。按受影响策略暂停错误派发，继续保留信号与处置流水。缺号按原动作补查。分开查通知请求、接管及终态，禁止逐成员补发已合并的桶 | 两轮各 1000 台，最终 2000 实例均清除、700 次有效升级。按序核对 800、700、800、800、800 个成员，共 3900 个引用。5 份请求、5 封站内信，另一租户独立 150 封。校验重复到期、丢响应和重启均无额外发送 |
| E1 禁止地址实际连通、身份越组、重定向绕过或泄密 | 立即停止签发材料，隔离受影响单元，撤销该组身份和厂商凭据，关闭连接与缓存。保留策略版本、DNS 答案分类、地址族、CNI 流日志、拦截原因和尝试摘要。按安全事件核实所有受影响尝试，禁止加宽名单恢复 | 逐适配器复验混合 DNS、重绑定、双栈、TLS、重定向、协议发现与代理变量。用专用受控地址分别证明应用拦截和网络独立拒绝，禁止目的的成功连接为零。正例和跨组反例同时通过再重发身份 |
| N1 真实渠道漏收、错收、重复、回证不一致或费用异常 | 停止对应路由和测试身份，核对来源意图、通知 ID、派发 ID、尝试、厂商流水和接收端证据。保持实际受理等级，已写出但结果未知只查证。禁止重开新请求覆盖失败。错收按安全事件升级 | 在重新取得测试授权后独立复验站内信、Webhook、邮件、阿里云与腾讯云短信、阿里云语音、钉钉、飞书和企业微信机器人。每项 3/3，源提交至终端各 ≤10 min，短信与语音另验 24 h 厂商成功回证，末次发送后观察 24 h 无重复、错收或意外计费。缺授权或缺终端保留未验 |

处置完成后重新核对租户、规则与路由修订、凭据版本、保留期和人员审批。E1、N1 的恢复需安全负责人复核。补偿只能从原服务的失败项发起，保留原键和已成功分支。

### 7.3 依赖故障与巡检

| 现象 | 定位与恢复 |
|---|---|
| PG 断连、切主或池耗尽 | 查三池等待、最老事务、死锁、复制与可用副本。熔断有副作用的提交并停止相应领取。丢失提交结果时从新主按原业务键核实，再继续原待办。连接按租户和副本错峰恢复。出现历史回退按 §8 处理 |
| IAM、device、KMS 或缓存不可用 | 查租约年龄、密钥版本、范围连续水位和投影修订。仅同代、有效期内的许可可用。无法解密不发材料，无法验范围不产生新动作。修复依赖后先对账再恢复。Valkey 投影按 PG 回填，缺测不可伪造零值。脚本池故障不允许外发原始报文 |
| NATS 无 leader、持续无 PubAck、积压逼近上限 | 先查仲裁、磁盘、消费者确认与 ACL，再按最短余量限制生产者。整体故障暂停拉取并续期在途，毒消息单独隔离。恢复后核对 durable 水位、旧中间状态、重投与最终业务行，逐组增速。未证实未送达的工作不得重新编号 |
| RULE_EXEC 堵塞、TDengine 维护超时或对象存储异常 | 查写端熔断、固定表、磁盘和最老未归档序号。只通过 data-writer 恢复写入，同一 `(ts,mid)` 核实覆盖。导出逐步核对对象摘要、分片和检查点，未确认对象禁止签发。已过期汇总批次从可信原数据重做，缺原始数据登记缺口 |
| DLQ 新增、outbox 隔离 | 按来源、原始头、版本、租户、业务键和授权查明原因。修复后先检查本地接管或终态。允许的设备事件和业务计时按[分析设计](p3-data.md)的重放白名单恢复。SINK、SUB、NOTIFY、RULE_EXEC、任务、新业务 DOMAIN 和巡检消息禁裸重放。只处理有审计的明确范围，留存修复依据和结果 |

告警回流按每个租户连续的 `alarm_change_seq` 比较 alarm 源端和 rule 已处理水位。出现跳号、重连、停机或最早可读时间前移时，rule 通过 `alarm.ListInstanceChanges` 从最后连续位置补查。首次启用冻结起点，服务重启及每 2 s 对活动租户核对尾部，覆盖最后一条也丢失的情况。只在按原顺序处理并提交后前移水位，重复按原事件和实例修订吸收。已超出 30 d 源端保留期或序号回退时隔离受影响的回流，记录缺口并人工核对。不能用单实例的最新修订、反向信号序号或 DOMAIN 的流序号代替租户水位。

每日确认四个分区维护 Job 完成。缺未来分区先用目标版本的 `migrate partitions` 修复，然后以应用账号确认租户写入、子分区 RLS 和表权限。若过期清理未完成，先保留数据、检查磁盘与锁等待，禁止强行删除仍承担幂等或对账责任的分区。

PG-18 孤儿巡检与 DDL 分开运行。按[调度设计](p3-scheduler.md)，UTC 每日 02:00、02:05、02:10、02:15 分别为 rule、alarm、data、notify 投递 `timer.<owner>.orphan_check`。前三者复用各自 `<owner>-timer`，notify-api 的 `notify-timer` 只过滤 `timer.notify.orphan_check`。核对固定平台租户、最近应巡检日、任务检查点、完成审计与零孤儿。启动和每小时补查漏日，合并遗漏任务，从已提交进度恢复。发现孤儿先确定原业务保留条件及影响，禁止级联删除。既有服务的新增平台扫描另按[集成设计](p3-integration.md)核对，禁止授予单独的全表修复身份。

### 7.4 执行摘要的核销与修复

运行看板分别显示 RULE_EXEC 发布、写端接管、TD 整行写入、rule 核销和仍未解决的缺口。流的 PubAck、消费者 ack、归档查证属于不同阶段。按[共享契约](p3-contracts.md)和[规则归档设计](rule.md)只对原记录逐项结清。看板同时显示 `iot_rule_archive_checks_total{result}`、`iot_rule_archive_pending_bytes`、`iot_rule_archive_repairs_total{result}`、`iot_rule_archive_gaps` 与最老未核销年龄。

1. rule 将原执行修订、outbox 和独立的 `rule_archive_pending` 在同一事务提交。保存原始消息字节、定位、`record_time`、`record_id` 与 `wire_digest`。7 d outbox 清理前须在同租户事务确认已核销存根，或把未决项的原发布确认时刻写入待核销行，不能带走待核销正文。登记后 60 s 起查本地发布进度。首轮远端核对不早于实际发布后 60 s。按租户、规则和 UTC 日最多再合批 10 s，满 100 条即查。每租户跨 eval 副本至多一个核对请求，每个 data-api 副本同时最多受理四个。事务外调用 §2.2 的专用接口，预算 2 s，核对原时间、ID 和预期摘要。服务异常、缺项、截断或不可验证均作 `UNKNOWN`，整批契约异常时一项也不核销，授权失败先查服务身份。按请求顺序逐项比对批内唯一的 `check_id` 及状态枚举，即使全为 MATCH 也要拒绝交换了两项位置的响应。
2. 只有 `MATCH` 才提交核销并释放正文。`CONFLICT` 时封存冲突记录，检查原始编码、存储覆盖和写端权限，禁止覆盖。`MISSING` 时无原 PubAck 就只修原发布链。有积压先恢复正常消费，检查在途工作与未决补偿。距最近 PubAck **严格超过 10 min** 后再查权威存储，仍明确缺失、目的端可用、无未决补偿且权限有效才补发。
3. 只有 eval 的 `system:rule` 后台任务能依已审核策略在原意图上登记 `rule_replay` 和审计。保持原 subject、`ce-id`、记录时间、ID 和消息体字节，仅更新传输补偿头 `Nats-Msg-Id=<mid>-r<n>`、`Iot-Replay: n`。通信重试沿用本轮补偿编号，补发后继续核销。每租户最多 2 条/s，M1 集群最多 20 条/s，M10 为 200 条/s，挤占正常链路时先停补发。禁止重新执行规则、命令、告警或通知。
4. 最老待核销超过 10 min 或独立存储额度达 70% 触发 `RuleArchiveUnverified` 并限制新准入。额度达 85% 拒绝扩大输入范围，95% 暂停相关输入并向上游传递背压，磁盘保护线更早时提前处置。距 `record_time` 满 30 d 仍未核实，停止自动补发，逐键登记可查询的 `GAP`、覆盖范围和原因，同事务完成审计后才允许关闭。冲突和未决义务继续保留，迟到修复追加证据。任一冲突或未修复 GAP 触发 `RuleArchiveConflict`。

### 7.5 数据连续性的预警与演练

| 触发 | 处置 | 复验 |
|---|---|---|
| 新版写端切换后出现旧 `proof_epoch`、越权读写或证明与值不一致 | 禁用受影响的跨设备判断。先查退场记录、节点连接、双键 TTL、写脚本和主从切换。按 §6.2 重建可信边界。预期无证明的旧值、无资格样本和实际故障分别计数 | 对照旧回填、单键过期、同毫秒覆盖、卸载脚本后重试和主从切换。两键在同一个槽，规则读者不能改写。未知值不能当成零、正常或触发依据 |
| `IotDataMirrorCoverageLost` 在 5 min 内新增至少一个缺口 | 立即暂停与缺口相交的规则窗口。比对分区确认、已处理路由、物模型与 `coverage_revision`。查清可恢复区间和永久缺口，不缩窗、不伪造证明 | 在原表已写而镜像未写时中断一个 writer。重投后同路由两处均可核对才恢复覆盖。另测混合新旧标记、档位切换、路由剪枝及无完整来源的旧历史 |
| 5 min 内出现一次冲突触发 `IotDataArchiveMismatch`，新增过期或不可恢复记录触发 `IotDataRuleExecGap` | 冲突立即隔离，按 §7.4 分类。先查监听身份、隔离队列、TD 读取是否完整、占用与有效缓冲，禁止将不可查解释为记录不存在 | 分别注入写后回包丢失、相同键不同摘要、读取超时、缺项、7 d 清理、10 min 边界与 30 d 未核实。只有符合全部条件的缺失项会按原字节补发，所有真实业务效果数不变 |
| 汇总逾期持续 10 min 或连续 5 min 无统计触发 `IotDataRollupLate`。5 min 内新增任一次批次冲突或已发布行缺失触发 `IotDataBatchIntegrityFailure` | 暂停异常代次的发布，核对源覆盖、名册、批次摘要、当前代次和目标时刻。确认原时序补齐后，同一故障编号只分配一次递增的 `repair_seq`，按原 `target_fire_at` 推进受影响窗口。旧代保持 STALE，禁止移动调度时间或重跑业务动作 | 制造原定时刻已经发布、稍后补齐时序的窗口。验证旧代迟到写入不能抢回新代，修复按原窗口生成完整结果，全部核对后切指针。原始资料已过期时登记缺口 |

**恢复时序覆盖。** 按[分析设计](p3-data.md)分别核对原始数据与镜像的 `coverage_gap`。writer 每 5 s 刷新租户健康证明，超过 15 s 未刷新就停止依赖完整区间的计算。实际恢复写入后固定首份覆盖恢复时刻的 §7.6 检查点。实写探针通过，三类实际处理前缀覆盖目标，并核清过期、未清 DLQ、消费者重建和最大投递次数造成的遗漏，才可补算。仅有连续确认水位或空队列不能证明无缺失，仍缺证的区间继续冻结，永久缺失登记 GAP。回放同一故障两次须保持同一修复序号。

**区分清积压与补发。** M1 以 100 条/s 停写 30 min，正常队列中约有 18 万条、352 MiB。按[故障验收](p3-acceptance.md)带新流量在 15 min 内追平，写入能力至少应达 `100 + 180000 / 900 = 300` 条/s，还要实测原始写入与归档并行时的尾延迟。仅在另开的隔离故障场地验证丢失记录的限速补发。假如同等数量全部缺失，按集群 20 条/s 即使无重试也至少需 150 min，不能按正常消费的追平期限核算。

### 7.6 上行处理、计划和回执

按[上行设计](p3-ingest.md)和[分析设计](p3-data.md)分别登记 `source_epoch` 与 §6.2 的 `latest.proof_epoch`。前者为部署时生成的 UUIDv7，绑定集群、拓扑、流创建时刻、处理链和启用水位。常规滚动保持原代。更换证明代不改变上行来源。每次上线保存各分区首尾、消费者身份、计划段、未决缺口和检查点的脱敏摘要。

| 工作身份 | 开通范围 | 上线验证 |
|---|---|---|
| processor | 首个派生发布前把不可变结果写入本分区 `PROC_PLAN`，仅 processor 可取正文。计划使用内网加密链路和加密卷，凭据不入计划，日志、看板和运维导出不显示载荷。处理成功后发 `ingest.receipt.{p}` 或 `ingest.receipt.script` | 并发处理同一原位置，改变产品阈值、脚本或模型并重投。验证输出、顺序、ID 和字节全都沿用首次决定。独立检查无输出、已确认转存与回复阶段，调试链不产生真实资格 |
| data-writer | 增加 `INGEST_RECEIPTS` 的消费权。按实际分区增加 `$JS.API.STREAM.INFO.UPLINK_{p}`、`$JS.API.CONSUMER.INFO.UPLINK_{p}.processor-uplink`。按已登记池增加 `$JS.API.STREAM.INFO.SCRIPT_RETRY` 及 `$JS.API.CONSUMER.INFO.SCRIPT_RETRY.processor-script-{pool}` | 既有 EVENTS 元数据权限沿用。启动检查器核对 `device-status`。拒绝 writer 读取 UPLINK、SCRIPT_RETRY 或计划正文、拉取 processor 的工作、修改其消费者及发送回执 |
| `ingest-plan-maintainer` | 由 data-writer 内部维护循环单独连接 NATS，使用独立 Secret 和该身份，只操作获准的计划段元数据及轮转 | 普通 writer 连接不能维护计划，维护身份不能读正文或发布业务事件。验证连接切换、租约失效、并发重复执行和其他分区被拒。无独立 Deployment、宿主端口或新增 gRPC 调用 |

**计划段的配额与退役**

- `PROC_PLAN_{p}` 和 `PROC_GUARD` 均为独立的 Limits、File、DiscardNew，MaxAge 为 0，单 subject 最多一条，禁止单条删除、直接读取和普通消费。前者启用 `DiscardNewPerSubject`，只允许维护账号按块 Purge。后者关闭 `DiscardNewPerSubject`，禁止 Purge。生产三副本，开发单副本。仅受控的 iotctl 可建流或扩容。初始化后缺少 guard 或代次不符时停写并查证，不自动重建。
- 用 `e` 表示去连字符的小写来源代，`p` 为分区，`s` 为原序号，`b` 为按 §5.2 的固定块长对 `s−1` 整除所得块号。processor 允许写本分区计划头、片及 `ingest.control.<e>.<p>.verify.<slot>`，每分区 64 个静态槽，部署时分配 0～63，重启复用。允许普通 `MSG.GET` 与必要 INFO，拒绝改 guard 和清理。发布前先按[上行设计](p3-ingest.md)以本次读取的 guard 序号为条件校验本批，不能使用上次成功的槽值或重复 PubAck。计划流、保护流和来源流的序号禁止跨流比较。
- 持有效 PG 租约的维护者逐区核实实际 UPLINK 完成前缀、对应 SCRIPT_RETRY 已决且没有未决依赖，在 `ingest_plan_gc` 记录 `intent`、目标、租约版本和原 `guard_seq`。由维护连接以该 guard 的原流序号为条件，单调推进 `ingest.control.<e>.<p>.guard` 的 `retired_through`。确认非重复 PubAck，按原租约和意图提交实际 guard 序号与关闭边界后，才可清理 PG 已登记的关闭范围。释放计划无需等待 EVENTS 落库，绝不能据此开放窗口。
- 维护身份仅可条件写上述 guard、取必要 INFO 及向枚举的 `$JS.API.STREAM.PURGE.PROC_PLAN_{p}` 请求清理。无 MSG.GET、直接读取、建删流、写计划或修改业务消费者权限。[NATS 权限](https://docs.nats.io/learn/security/authorization)只限定请求 subject，[Purge 过滤条件](https://docs.nats.io/reference/jetstream/api/stream/purge)在请求体中。可信维护组件只接受已关闭的范围，整块构造 `ingest.plan.<e>.<p>.block.<b>.>`。低流量 10 min 仍未满一块，可先按相同流程关闭已证实的连续前缀，再逐个用 `ingest.plan.<e>.<p>.block.<b>.<s>.>` 清理，单轮至多 32 次请求，每分区至多 10 次/s。按序保存游标和审计，不接收外部过滤器。拒绝空值、跨块和全流清理。验证无权限的普通 writer、错误分区、尚未关闭的块及旧代请求全部失败。
- 主切、租约丢失或条件写结果不明时冻结清理。重查 PG 仍不明时，由受审计的 iotctl 仅读相应 guard，比对 `intent`、保护流序号、关闭位置和 PG 提交记录，禁止自行倒退或覆盖。已关闭的块若有旧写端迟到片，核清原关闭证据后仍按原精确过滤器清理。无法证明提交连续时封旧代、审计缺口并切新代。整次换代先核旧流、凭据和保留需求。若新旧两套有重叠，按同时存在的全部实际 MaxBytes 另行扩容。
- 各分区按计划字节、最早未关闭块、剩余秒数和在途最坏写量检查。`PROC_GUARD` 单列占用与槽数。用量达 70% 限流，80% 停止新接入。若不足以写完当前未决项，更早停止，保留实际落盘、复制及修复空间。源项平均占用乘块长须能在停止线前写完一块，达不到则先扩容。出现 `10077` 先核实已选头、分区占用和关闭边界，不能据拒绝码假设写入成功。满且没有可清理的已证范围时先扩容，禁止删除未关闭位置。

**回执与窗口检查**

1. `INGEST_RECEIPTS` 只绑定 `ingest.receipt.*`，WorkQueue、DiscardNew、24 h、去重 10 min。processor 在同一来源、分区或池合批，每批 1～64 个已处理的实际序号。按平台级消息发布并省略 `ce-tenant`，只含来源、序号与下游已确认上界，不带设备、租户清单和载荷。先确认全部业务输出或合法转存，再确认回执发布，最后 ack 源项。回执失败则保留源项并退避，禁止只靠短期去重判定已完成。
2. `data-ingest-receipt` 以 DeliverAll、显式确认消费。批量 64，并发 4，单次处理一条，AckWait 30 s、处理 10 s、最多投递 8 次。四副本最大在途基数 `4 × (64 + 4 × 1) = 272`，MaxAckPending 2048。实际序号按块合并位图，PG 提交后确认。`data-writer-tdengine` 同理，PROPERTY、EVENT、STATUS 先落目的数据，STATUS 还要更新连接前缀。合法模拟和已识别的非目标类型只登记序号。未知类型留下未证缺位，不能用最大序号或确认游标跳过。PG 整体不可用时暂停两路拉取，按原键恢复。
3. 一名持有效租约的 writer 每秒取样。按上行各区 U、所有真实脚本池共享的重试流 R、事件各区 E 的顺序，逐级固定目标并对照 PG 实际处理连续前缀。每级纳入前一级已确认的产出上界。首个覆盖窗口的取样一旦固定就等待原切点，禁止随积压改取更晚的流尾。记录缺位所在级和最早序号。流重建、来源代不符或不可证丢失时封闭受影响的区间，按 GAP 流程核清并换代。禁止人工填满位图或裸重放回执。
4. `IotDataCheckpointStalled` 在可用检查点滞后超过 15 s 持续 1 min 时预警。超过 5 min、确认无法补齐或来源代改变立即升级 critical。`IotDataStatusPrefixAtRisk` 在旧状态基线距离完整性下界不足 1 h 且下一基线未就绪时预警。优先核对状态折叠，冻结 KEEP 缩短，不能用当前在线状态倒推缺失区间。
5. 演练在部分输出已确认、回执已发未确认、PG 提交响应丢失三个位置分别杀进程。注入跨池乱序、回执重复、回执过期及缺少真实序号。取证须区分处理成功和仅重投成功，验证缺失原位置不会因为他处成功被跳过。第一个缺位未核清时保持背压、暂停相关窗口、换代或登记缺口，禁止清空尚有未决项的计划。

### 7.7 规则聚合更正

- 按[规则任务](rule.md)给 rule-eval 增加 `task.rule.recompute` 发布和 `rule-task-recompute` 的 TASKS 消费权限，进度提示复用 `rt.{tenant}.task`。批量 8、并发 2、单条处理，AckWait 30 s、处理 10 s、最多投递 5 次。16 副本在途基数 160，MaxAckPending 512。仅传 TaskStep 定位。每租户至多两个在途更正，按实测速率把步骤重试和其他 TASKS 一并计入 §5.2，禁止用增加消费者副本突破业务并发配额。
- apigw、push 和 rule-eval 联验 `ruleRecomputeTasks/{task_id}`。只有直接发起人持有 `rule:recomputeTask:read` 且仍具相关数据和执行读权才可见。取消另验 `rule:recomputeTask:cancel`。核对进度断线、同租户他人、授权收缩及跨租户访问。提示丢失时按原任务查询。
- `DATA_INGEST_PENDING` 按原页延迟下一步，不占住消费者等待检查点。按 §3.2 查私有暂存、PG 引用和租约。模拟缺片、过期、撤权与取消，未获完整结果不能切换修订。恢复必须沿用该轮已固定的来源边界，不能静默换窗。人工统计更正不产生第二次业务动作，执行摘要核销也不得启动重算任务。

## 8. 备份、恢复与证据

现场步骤见[升级与恢复手册](../ops/p3-upgrade.md#7-发布回退与隔离恢复)。原位补证、旧代封存与新代切换按[接入恢复操作手册](p3-ingest-recovery.md)执行。归档读端与库恢复前先[冻结核销](p3-data.md#55-执行摘要核销)，明确旧状态损失后才可按[连接前缀补建流程](../ops/p3-upgrade.md#53-指定设备的连接前缀补建)重新取证。

按[总体设计](../architecture/platform-design.md)与 PG-69 在生产使用 CloudNativePG 一主两从，WAL 持续归档到独立 S3 备份域，保留全量基线和完整时间线。按 [PG-70](../standards/database-postgresql.md)，生产的 iam、device、pki、scheduler 和 rule、alarm、notify 启用 quorum 同步复制，至少一个同步副本。演练主库故障，核验已确认提交、切换延迟和失去同步副本时的可用性。提交点不能证明时暂停相关派发，禁止切到落后的异步副本继续投递。备份域与 `iot-exports` 的权限和到期策略独立。TDengine 用卷快照和 taosdump，JetStream 留流备份、配置和消费者进度，观测存储启用 S3 版本管理。密钥、信任根与旧 KEK 的可恢复性单独演练，禁止将解密材料随同业务备份打包。

| 阶段 | 操作 | 转入下一阶段的条件 |
|---|---|---|
| 封存 | 隔离旧集群写入、订阅、调度、对象签发及公网出站。记录故障区间、数据库备份时间线与 WAL 位置、流首尾序号与确认、TDengine 水位、S3 版本、密钥及配置修订。保存厂商和设备可查的原流水 | 旧集群无法再派发。恢复场地只有获准的运维连接，不能凭旧证书对外写入 |
| 恢复存储 | 先恢复密钥能力和 PG。逐库 PITR，核对迁移历史、分区、RLS、审计及去重行。再恢复总线、TDengine 和对象。记录每套存储最后可证明的时刻。禁止假设同一 UTC 时间代表跨服务一致快照 | 主从与集群仲裁健康，恢复点偏差已量化。未处置的时间段有独立隔离清单 |
| 重建身份与目录 | 恢复 IAM 及范围源。对照外部保存的停租、撤权和审批记录，防止 `tenant_epoch`、`principal_epoch`、`grant_epoch`、角色版本或可用密钥倒退。无法证明时冻结相关租户，推进到可证明的新代并重新授权。丢弃旧票据与短许可，按 PG 重建规则状态和目录。旧租约不得充当恢复后的持有证明 | 主库授权正反例、快停快启、广播丢失及范围回退均通过。缺历史区间的输入保持隔离 |
| 核对可信数据 | 按 §7.6 交叉核对源身份、不可变计划、实际处理前缀、回执、检查点和未决重试。PG 回退时暂停计划回收，核对 data 的所有已确认提交。无法证明连续性时封闭旧代、冻结读和清理，审计并换代，禁止按旧副本水位重建已选结果。不可信恢复须按 §6.2 更换证明代。逐路由核对覆盖、原始和镜像写入。对 PG 与 TDengine 恢复点之间的修订，核对待核销项、已核销存根、已发 outbox 及归档行。PG 已核销而 TDengine 回退且原文已释放时，先找可验证的完整备份，缺失则明确登记恢复缺口，禁止按摘要重构原文 | 受影响区间隔离，缺口有证据。仅符合 §7.4 条件的待核销项进入补发。原时序补齐后按 §7.5 验证修复代次 |
| 核对进度 | 在无外发条件下对齐 scheduler 和各 owner 的游标、待发快照、消息与已提交事实。按域对象修订及 §7.3 的连续水位核查 DOMAIN 缺口，已判定信号按原序号补查，SUB 缺口须经客户确认及授权处理。禁止用当前状态冒充历史触发。未提交但消息存在时须重新校验原意图 | 逐项分类为已完成、可安全继续、已终结、结果不明、事实缺失。已确认即被淘汰的 Interest 或 WorkQueue 消息不得假设有完整副本 |
| 恢复业务 | 依 §6.3 复核消费者和分片。先恢复查询、审计和回证，再恢复可核实的内部工作。验证命令、告警、订阅、通知与外部目标的原业务键，最后按租户灰度恢复派发 | 旧代和已成功分支重发为零。结果不明或事实缺失的工作不得自动产生新副作用。证据不足的租户或分支继续隔离 |

恢复期间用隔离命名空间、入口策略、只读核对作业和分阶段启用的服务身份实施上述顺序。备份核验与离线对账时常驻写入方副本为零，禁用扩缩与定时作业，验证旧集群凭据已经失效。每个服务在自己的账号范围内核对，再按受控业务键汇总差异。进入整套常驻服务启动前，未决工作必须已在本地隔离，入口限制和公网拒绝仍在。不能只靠关闭 Ingress 阻止后台动作。

每季度至少一次恢复演练。P3 覆盖同一批动作分处 PG 提交、消息确认、远端写出及回证前后的不同恢复点，另演练丢失一份备份、旧 KEK 不可用和恢复场地容量不足。报告列出各存储最后连续可证数据点、缺口数量与范围、首次可读和可派发时刻、完全追平耗时、人工处置与业务签收。记录实际 RPO、RTO 及其适用负载。P5 按生产规模复验，不能把单副本重启时间写成灾备承诺。

## 9. 实施拆分与评审

### 9.1 任务与依赖

| 顺序与负责人 | 依赖与交付位置 | 验收产物 |
|---|---|---|
| 1 平台、存储与安全 | [共享契约](p3-contracts.md)冻结后更新 `pkg/mq`、`pkg/latest`、`apps/iotctl`、`deploy/{nats,postgres,valkey,seaweedfs}`，实施三库授权、data 平台表列授权、组账号、计划段与流预算、凭据和机密检查 | 原卷升级与重复引导差异清单，RLS 与服务账号正反例，逐流及逐节点实测容量 |
| 2 服务与构建 | 依赖 1 的登录、契约与迁移。补 `services/*/{conf,server}`、各服务迁移、processor 原始决定固化与逐点判定、回执和连续检查点、`schema.data` 和双写、执行归档核销、脚本隔离池、探针、每日维护、`configs/` 与镜像注册 | 单元错误配置拒启、互换身份失败、真实池交替隔离、日界和跨月验证 |
| 3 运维与测试 | 依赖 1、2。按 §2.3 扩展 Compose、Helm、`test/helm` 与部署流水线，按 §7 接入观测、Sloth 和 `docs/ops/runbooks` | 首装与升级两套证据，入口前置失败、混合版本、轮换与 CNI 验证，真实告警进出及看板定位 |
| 4 值班、验收与服务负责人 | 依赖 3。按[验收专题](p3-acceptance.md)分场地做 P2 回归、M1、四项验收和恢复演练，更新 `docs/ops/` | 环境清单、脱敏报告、资源复算、故障时间线、回退与逐键恢复结果。外发复验另附授权和费用结算 |

### 9.2 开放问题与评审状态

本设计待评审。部署边界与默认值已给出，尚无待选的部署模式。生产地址清单、实际消息与数据库行大小、复制及恢复耗时、M10 资源上限均需实施测量和审批。缺少对应环境证据的路径保持关闭，不能以此文作为上线批准。
