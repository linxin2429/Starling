# P4 部署与运维设计

| 项目 | 内容 |
|---|---|
| 范围 | P4 的部署单元、跨服务登记、容量汇总、首装、升级、回退、恢复、观测与应急操作 |
| 责任 | 平台运维负责环境、容量、发布与恢复。服务负责人维护各自的权限、探针、看板与手册。安全负责人审查出站放行、签名密钥与锁定桶 |
| 状态与日期 | P4，设计已确定，2026-12-28。以下单元、配置、命令与容量都是实施目标，部署文件尚未变更 |
| 关联决策 | [ADR-0062](../adr/0062-ota-ownership-and-signing.md)、[ADR-0063](../adr/0063-mfa-and-external-identity.md)、[ADR-0065](../adr/0065-audit-integrity-and-failure-audit.md)、[ADR-0066](../adr/0066-tenant-quota-and-usage.md)、[ADR-0067](../adr/0067-cascading-purge.md)、[ADR-0037](../adr/0037-self-hosted-object-storage.md) |
| 契约 | [P4 跨服务契约](p4-contracts.md)。内部方法、durable、存储身份、开关与八个上线步骤以它为准 |
| 相邻专题 | [阶段总览](p4.md)、[网关](p4-gateway.md)、[设备凭据](p4-credentials.md)、[设备数据与文件](p4-device-ops.md)、[Jobs](p4-jobs.md)、[OTA](ota.md)、[IAM](p4-iam.md)、[配额与计量](p4-quota.md)、[清理与注销](p4-purge.md)、[数据面](p4-dataplane.md)、[验收](p4-acceptance.md) |
| 前一阶段 | [P3 部署设计](p3-operations.md)、[P3 部署手册](../ops/p3-upgrade.md)、[应用 Chart](../../deploy/helm/starling/README.md) |

## 1. 背景与范围

P4 改动除脚本执行以外的全部服务，新增两个工作负载，并在上行主链路上增加新的事件类型与计划格式。同一次发布里，读者必须先认识新内容，写者才能打开开关，次序错了会在来源证明中留下无法补齐的缺口，或把消息永久送进死信。登记点分散在 NATS、PostgreSQL、Valkey、SeaweedFS、Chart 与 Compose 的多个文件中，漏掉一处的后果是启动失败，或者没有任何报错的权限过宽。

本文把九份专题与契约中的部署内容汇总成一份可以照着执行的清单。

| 问题 | 在哪里定义 |
|---|---|
| 内部方法、durable、Valkey 键、对象前缀、开关、八个上线步骤 | [契约](p4-contracts.md)第 4、7、8、10 节 |
| 告警阈值、指标标签、SLO 公式、单服务的失败处理 | 各专题，本文第 7 节给出全部名称与链接 |
| 单服务的容量依据与实测过程 | 各专题，本文第 4 节只做跨服务合计 |
| 登记点总表、连接与存储合计、命令级步骤、回退次序、恢复修正、应急操作 | 本文 |

各专题定义的数值在本文的汇总表中只出现一次并注明来源。两处不一致时，以专题和契约为准，并修正本文。

**本文不包含**：外部网络的下载缓存（CDN）选型，多地域与多活，P5 的全栈容量与灾备演练。P3 的换代、规则分组调整与执行摘要核销沿用 [P3 部署设计](p3-operations.md)，不重复。

**前提**：P3 已按 [P3 部署手册](../ops/p3-upgrade.md)上线，来源代处于 `active` 状态，全部检查点连续，没有未处理的缺口。P2、P3 未完成的验收项按[契约 Q10](p4-contracts.md#13-已确定的取值)在同一候选版本上补完。

## 2. 工作负载与调用边界

### 2.1 部署单元

P4 之后共 16 个服务、22 个常驻工作负载（单个转发组、两个通用脚本池、一个规则脚本池）、11 个迁移 Job 与 4 个分区维护 CronJob。P3 分别为 15、20、10、4。

下图只画新增的单元、新增的调用方向与外部边界。实线是同步调用，虚线是事件。

```mermaid
flowchart LR
  subgraph edge["入口"]
    GW["apigw"]
    CN["connector"]
  end
  subgraph core["业务单元，无公网出站"]
    IAM["iam"]
    DEV["device"]
    PRO["product"]
    PKI["pki"]
    CMD["command"]
    OTA["ota（新增）"]
    PRC["processor"]
    DW["data-writer"]
    RE["rule-eval"]
    SCH["scheduler"]
  end
  subgraph out["独立出站策略"]
    IEG["iam-egress（新增）"]
  end
  subgraph store["存储"]
    BUS[["JetStream"]]
    PG[("PostgreSQL<br/>经 PgBouncer")]
    S3[("SeaweedFS S3")]
  end
  IDP["企业身份源<br/>OIDC、LDAP"]
  DEVICE["设备"]
  CDN["下载缓存"]

  GW --> OTA
  CMD -->|"准备升级"| OTA
  OTA -->|"回报结果"| CMD
  OTA --> IAM
  OTA --> PRO
  OTA --> DEV
  PRC -->|"子设备身份"| DEV
  PRC -->|"限额"| IAM
  PKI -->|"产品归属"| PRO
  SCH -->|"注销核实"| IAM
  DW -->|"用量与渲染"| DEV
  DW --> RE
  DW --> CMD
  DW --> OTA
  DW --> PKI
  DW --> PRC
  IAM -->|"仅 iam 专用密钥"| IEG
  IEG -->|"TLS 443、636、389"| IDP
  PRC -.->|"设备请求"| BUS
  BUS -.->|"版本、分片请求"| OTA
  OTA --> PG
  OTA --> S3
  DEVICE --> CN
  DEVICE -->|"限时地址下载"| CDN
  CDN --> S3
```

| 工作负载 | 镜像与模式 | 监听 | 依赖 | 不得注入 |
|---|---|---|---|---|
| `ota` | `ota`，单模式 | gRPC 9000，管理 9090 | PgBouncer、NATS、S3、otel | Valkey、KMS、TDengine |
| `iam-egress` | `iam`，`IOT_IAM_UNITS=egress` | gRPC 9000，管理 9090 | otel，配置的身份源地址 | PG、NATS、Valkey、KMS、S3、令牌签发密钥。出现任一项即拒绝启动 |

`iam-egress` 与 `notify-egress` 的差别是它接受来自 iam 的同步调用，所以必须有 gRPC 端口和入站策略，并且没有 iam 的 8080 端口。

### 2.2 资源与副本

只列新增或改变的工作负载，其余沿用 Chart 现值。

| 工作负载 | 副本 | 请求 / 上限 | `GOMEMLIMIT` | 说明 |
|---|---|---|---|---|
| `ota` | 固定 2，不按 CPU 伸缩 | 1 核 1 GiB / 2 核 1 GiB | 800 MiB | 退出宽限 150 秒，等待升级包核对步骤结束。PDB 至少存活 1。见 [OTA](ota.md) 第 18.1 节 |
| `iam-egress` | 2～4，CPU 70% | 250m 256 MiB / 1 核 512 MiB | 400 MiB | 瓶颈是身份源延迟，以每身份源并发 8 隔离，见 [IAM](p4-iam.md) 第 10 节 |
| `iam` | 3～6 | 1 核 512 MiB / 2 核 1 GiB | 800 MiB | Chart 目前没有单列 iam，使用 1 核 1 GiB 的公共默认值与最少 2 副本，本阶段显式登记 |
| `device` | 2～6 | 1 核 768 MiB / 2 核 1 GiB | 800 MiB | 新增分片缓存 64 MiB、文件请求缓冲与 16 个连接，见[设备数据与文件](p4-device-ops.md)第 11 节 |
| `command` | 2～4 | 1 核 640 MiB / 1 核 640 MiB | 512 MiB | CSV 目标解析最多占用约 64 MiB，见 [Jobs](p4-jobs.md) 第 11 节 |
| `connector` | 4～5，不变 | 不变 | 不变 | 单节点直连与子设备会话合计上限 5 万，由 `mqtt.max_sessions` 限制 |
| `processor`、`data-writer`、`rule-eval` | 不变 | 不变 | 不变 | 计划格式 2 与用量采样的内存增量由 DP-10、QT-8 实测后决定是否调整 |

KEDA 触发器增加 `command-job`，以 `EVENTS_{p}` 的单分区积压计，起点 100 条，与 `command-reply` 相同。`ota`、`device`、`pki` 的新消费者只触发告警，不驱动扩容，因为它们的瓶颈是数据库。

### 2.3 新增调用方向

新增 17 条。Chart 的 `starling.calls` 同时生成调用方的目标地址、双方的网络策略和被调方要登记的验签公钥，所以每条只在一处声明。公钥随被调方的新镜像出现，由第 5.1 节的 `deferredIssuers` 控制。Compose 与 `configs/*.yaml` 要分别补目标地址、`principal_token.keys` 与 `internal.callers`，由下表的任务随功能一起提交，Chart 中的边由 OP-2 汇总。

| 调用方 | 被调方 | 方法 | 被调方新增的验签公钥 | 任务 |
|---|---|---|---|---|
| apigw | ota | 北向 OTA 方法 | `apigw` | OT-5 |
| command | ota | `GetUpgradePackage`、`PrepareUpgrades` | `command` | JB-8、OT-7 |
| ota | command | `ReportJobExecutions` | `ota` | JB-7、OT-8 |
| ota | iam | `BatchGetTenantQuotas`、`ResolvePurge`、`ReportPurge`、调用者权限 | `ota` | IA-05、OT-5、OT-11 |
| ota | product | `ResolveProductConfig`、清理核实 | `ota` | OT-5、OT-11 |
| ota | device | `ResolveDeviceTargets`、清理核实 | `ota` | OT-6、OT-11 |
| pki | product | `ResolveProductConfig`、清理核实 | `pki` | CR-6、CR-12 |
| processor | iam | `BatchGetTenantQuotas` | `processor` | IA-05、QT-12 |
| processor | device | `BatchResolveSubDevices` | `processor` | GW-8 |
| scheduler | iam | `ResolvePurge`、`ReportPurge` | `scheduler` | IA-05、PG4-09 |
| iam | iam-egress | 四个身份源方法 | iam 专用密钥 | IA-05、IA-06 |
| data-writer | device | `BatchGetTenantUsage`、`ListTenantDeviceIds`、清理核实 | 已登记 `data` | QT-8、PG4-10 |
| data-writer | rule-eval | `BatchGetTenantUsage` | `data` | QT-8 |
| data-writer | command | `BatchGetTenantUsage` | `data` | QT-8 |
| data-writer | ota | `BatchGetTenantUsage` | `data` | OT-5、QT-8 |
| data-writer | pki | `BatchGetTenantUsage` | `data` | QT-8 |
| data-writer | processor | `RenderUplink` | `data` | DP-8 |

scheduler 目前没有出向业务调用，要同时新增 SERVICE 签名密钥与 iam 客户端。其他新方法走 P3 已有的方向，只补 `internal.callers` 的方法权限，包括 connector 调用 device、pki、iam，alarm 与 rule-eval 调用 device，device 调用 iam 与 product，以及各清理参与方调用编排方。最小契约见[契约第 4 节](p4-contracts.md#4-内部调用登记)。

### 2.4 网络与外部访问

| 位置 | 放行 | 拒绝 |
|---|---|---|
| `iam-egress` 出站 | DNS、otel，以及 `egress.destinations.iam-egress` 列出的身份源网段与 443、636、389 端口 | PG、NATS、Valkey、KMS、S3、其他业务单元 |
| `iam-egress` 入站 | iam 的 9000，Prometheus 的 9090 | 其他全部来源 |
| `iam` 出站 | 原有依赖，加 S3 8333 与 `iam-egress` 9000 | 全部外部地址 |
| `ota` 出站 | DNS、otel、PgBouncer、NATS、S3 8333、iam、product、device、command | 外部地址、Valkey、KMS |
| `device` 出站 | 增加 Valkey 6379 | — |
| `command` 出站 | 增加 S3 8333、ota 9000 | — |
| SeaweedFS | 业务命名空间只能访问 S3 8333 | filer 8888、master 9333 与卷服务器端口。直接访问它们可以绕过对象锁 |
| 设备下载 | 设备经对象存储的公开入口，以限时签名地址上传自己的文件、下载配置与升级包。下载缓存只缓存升级包与配置 | 列举、无签名的访问 |

- 私网身份源须同时满足两处：`iam-egress` 的 `egress.private_targets` 按租户登记网段与端口，网络策略放行同一网段。只配一处时连接失败，不会扩大可达范围。
- SeaweedFS 部署在应用 Chart 之外。隔离 filer、master 与卷服务器端口的策略由存储命名空间的维护者下发，验证方法见第 5.3 节第 0 步。
- 本地 Compose 把 filer 与 master 端口映射到宿主机回环，供调试使用，不具备这层隔离。锁定桶不能被绕过这一点只能在集群中验证。

## 3. 登记点

每项给出文件与负责的任务。凭据只写变量名，值由部署系统注入。

NATS、Valkey、对象存储的授权，调用方向与验签公钥，以及 durable 的登记，随首次使用它们的能力任务一起提交，否则全栈联调会被拒绝访问。DP-9、GW-14、CR-12、JB-10、OT-14 只渲染 Chart、补授权反例并汇总核对，分工见[阶段总览第 5.1 节](p4.md#51-批次)。

### 3.1 PostgreSQL 与 PgBouncer

| 对象 | 内容 | 位置 | 任务 |
|---|---|---|---|
| 新库 `iot_ota` | 库与 `ota_migrator`、`ota_app`、`ota_platform`、`ota_ro` 已在初始化清单中，P4 起由 ota 使用 | `deploy/postgres/initdb/10-iot-databases.sh`、`apps/iotctl/internal/pginit` | OT-4 |
| 11 个清理账号 | `iam_purge`、`product_purge`、`device_purge`、`pki_purge`、`command_purge`、`scheduler_purge`、`data_purge`、`rule_purge`、`alarm_purge`、`notify_purge`、`ota_purge`。可登录，`NOBYPASSRLS`，不继承其他角色。`statement_timeout` 10 分钟，`lock_timeout` 5 秒，事务空闲 60 秒 | 本地 `deploy/postgres/init-purge.sh`，集群 `pginit.Config` 的 `purge_password`，只接受 `IOT_IOTCTL_PG__PURGE_PASSWORD_FILE` | PG4-04 |
| 清理口令 Secret | 每个服务一份，键名 `PURGE__DB__PASSWORD`，挂载后由 `IOT_<服务>_PURGE__DB__PASSWORD_FILE` 指向。预发布与生产要求 11 个口令互不相同，本地共用一个 | Chart 的 `starling.fields` 与 ExternalSecret、Compose secrets | PG4-04 |
| PgBouncer | 用户清单增加 `ota_app`、`ota_platform` 与 11 个清理账号。每个实例的池大小见第 4.1 节 | 数据库命名空间的 Pooler 配置，不在应用 Chart 中 | OP-3 |
| 迁移 | `ota` 加入迁移清单，直连主库。其余服务的表、列、索引与授权随各自迁移完成 | Compose 的 `ota-migrate`，Chart 的 `starling.migrations`、`migrate.yaml` | OT-4，Chart 部分 OT-14 |
| 清理账号的表授权 | 由各服务清单 `manifest.yaml` 生成并在迁移时执行，不手工授予 | `services/<svc>/internal/data` | PG4-05 |

- 本地 Compose 在 PostgreSQL 就绪后运行 [purge-pg-init](../../deploy/postgres/init-purge.sh)，空库和存量卷共用。集群逐库运行 `iotctl pg init --service <svc>`，已有角色不需要再提供口令，重复执行结果相同。
- pki 是例外：证书与样本的保留期清理也使用 `pki_purge`，因此 `purge.enabled` 关闭时 pki 仍须注入该口令。其他服务在开关关闭时可以缺少它。

### 3.2 NATS

`deploy/nats/nats-server.conf` 按账号逐条授权。`ota` 从共用的 `SERVICE_PERMISSIONS` 中移出，使用独立口令 `IOT_NATS_OTA_PASSWORD`。每个新 durable 要授予创建、查询、拉取、确认与投递次数超限通知，并允许向 `dlq.<svc>.<durable>` 发布。

| 账号 | 发布增加 | 消费与订阅增加 | 选主键增加 | 任务 |
|---|---|---|---|---|
| `device` | `iot.down.*`。`dom.device.>` 已包含新事件 | `device-shadow`、`device-request`、`device-file`、`device-ota`、`device-dom-purge`；core 订阅 `dom.iam.tenant.updated`、`dom.iam.app.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled` | `file-cleanup.device`、`purge.device` | DO-3、DO-6、DO-11、OT-10、QT-4、PG4-10 |
| `product` | —，`dom.product.>` 已包含新事件 | `product-dom-purge`；core 订阅 `dom.iam.tenant.updated` | `purge.product` | PG4-11、QT-4 |
| `iam` | `task.iam.>`、`rt.*.task` | `iam-task-user-import`、`iam-task-audit-export`、`iam-task-login-export`，查询 `TASKS` | `log-seal.iam`、`directory-sync.iam`、`grant-sweep.iam`、`task-cleanup.iam`、`object-cleanup.iam`、`overview.iam`、`purge.iam` | IA-05、PG4-12 |
| `pki` | `iot.down.*`、`dom.pki.tenant_ca.changed`、`audit.pki.tenant_ca.*`、`audit.pki.certificate.*` 的新动作、`audit.pki.*.failed` | `pki-request`、`pki-dom-purge`；core 订阅 `dom.iam.tenant.updated` | `purge.pki` | CR-6、CR-8、CR-9、CR-12、IA-17 |
| `connector` | — | core 订阅 `dom.pki.tenant_ca.changed`、`dom.iam.tenant.updated`。`connector-dom-device` 参数改为每批 50、`MaxAckPending` 600 | — | CR-7、GW-6、QT-11 |
| `processor` | `iot.evt.*.req.>`、`iot.evt.*.log.>` | core 订阅 `dom.device.device.changed`、`dom.iam.tenant.updated` | — | DP-5、GW-8、QT-12 |
| `command` | `iot.evt.*.job.>`、`dom.command.>`、`rt.*.task`、`$JS.API.STREAM.INFO.DOMAIN` | `command-job`、`command-dom-device`、`command-dom-purge`；core 订阅 `dom.iam.tenant.updated` | `jobs.command`、`purge.command` | JB-6、JB-7、PG4-09、QT-6 |
| `ota`（新授权块） | `iot.evt.*.ota.>`、`iot.down.*`、`task.ota.verify`、`audit.ota.>` | `ota-report`、`ota-firmware`、`ota-dom-command`、`ota-task-verify`、`ota-dom-purge`；core 订阅 `dom.iam.permission.changed`、`dom.iam.tenant.updated`、`dom.product.product.changed` | `outbox.ota`、`report.ota`、`maintenance.ota`、`task-cleanup.ota`、`purge.ota` | OT-4～OT-7、OT-9，清理部分 OT-11 |
| `data-writer` | `dom.data.security.sampled`、`rt.*.task`（重算进度） | `data-task-message-replay`、`data-dom-purge` | `usage-sample.data`。清理在既有 `schema.data` 租约内执行 | QT-8、DP-8、PG4-08 |
| `data-api` | —。重放拒绝项增加 `dom.pki.tenant_ca.changed`、三个 `purge_requested`、`dom.iam.user.credential_changed`、`dom.data.security.sampled` | core 订阅 `dom.iam.tenant.updated` | — | DP-2、QT-10 |
| `rule-eval` | — | `rule-dom-purge`，`rule-security` 增加过滤 `dom.data.security.sampled`；core 订阅 `dom.iam.tenant.updated` | `purge.rule` | PG4-09、QT-5、QT-9 |
| `alarm`、`scheduler` | — | `alarm-dom-purge`、`scheduler-dom-purge` | `purge.alarm`、`purge.scheduler` | PG4-09 |
| `notify-api` | — | `notify-dom-iam`、`notify-dom-purge` | `purge.notify` | IA-19、PG4-09 |
| `startup-check` | — | 只读查询 P4 全部 durable 的状态，供放行前核对 | — | OP-1 |

新增 durable 共 26 个名称：EVENTS 每分区 8 个，DOMAIN 13 个，TASKS 5 个。按 8 个分区计为 82 个消费者实例。每个名称登记以下五处，缺一处时拓扑测试失败或 `iotctl nats status` 报「未登记消费者」：

1. `apps/iotctl/internal/natsinit/topology.go` 的 `legacyConsumer()`。
2. `services/data/internal/biz/dlq/registry.go`，写明是否允许重放。取值见[契约第 7.3 节](p4-contracts.md#73-新增-durable)。
3. `test/internal/p3check/consumers.go`。
4. [消息规范](../standards/messaging-nats.md)的登记表。
5. `deploy/nats/nats-server.conf` 的权限块。

保留 P3 数据卷执行 `make up` 时，`nats-init` 先于 rule-eval 运行，把 `rule-security` 的三项过滤原地扩展为四项。失败时 rule-eval 不会启动。混跑期间 `nats status` 接受三项或四项，详见[配额设计第 14 节](p4-quota.md#14-事件)。

本地 `deploy/compose/wait-data-consumers.sh` 核对 `rule-security` 的四项过滤。OP-1 另需支持核对 P4 新增的 durable。由新增的一次性任务 `p4-consumers-ready` 执行，使用同一脚本与 `startup-check` 身份，等 device、pki、command、ota、iam、notify-api、data-writer 健康后运行，只由 processor 与 apigw 依赖。不能加入 `p3-consumers-ready`，因为 command 等待它成功退出才启动，而 command 的三个 durable 由 command 启动时创建，两者会互相等待。

**流不变**。不新增流，也不修改 UPLINK、EVENTS、SCRIPT_RETRY、INGEST_RECEIPTS 的配置。它们的配置计入来源代的拓扑摘要，修改会使全部检查点停止推进，只能随新的来源代调整，见[契约第 11 节](p4-contracts.md#11-events-预算)。

### 3.3 Valkey

| 用户 | 改动 | 位置 | 任务 |
|---|---|---|---|
| `device`（新增） | 读写 `iot:rl:device:*`、`iot:nonce:device:*`，只读 `iot:sess:*`。口令 `IOT_VALKEY_DEVICE_PASSWORD` | `deploy/valkey/start.sh`、Compose、Chart 的 `CACHE__PASSWORD` 与 `network.yaml` | CR-2，DO-3 共用 |
| `data-writer` | 增加只读 `iot:proc:quota:*`、`iot:node:conn:*` | `deploy/valkey/start.sh` | QT-8 |
| `connector`、`processor`、`iam`、`command` | 不变，现有前缀已包含新键 | — | — |

普通业务用户仍禁止 `KEYS`、`SCAN` 与 `RANDOMKEY`。ACL 修改后先执行正反例，再下发到使用它的服务。

### 3.4 对象存储

身份在 `deploy/seaweedfs/start.sh` 生成，桶在 `deploy/seaweedfs/init-buckets.sh` 创建，Chart 名单在 `values.yaml` 的 `objectIdentities` 与 `_p3.tpl`。集成测试的 `pkg/testutil/seaweedfs.go` 使用同一组身份。

| 身份 | 动作与范围 | 任务 |
|---|---|---|
| `iot-device` | 增加 `iot-files/{t}/device/*` 的读写，两个前缀都增加列举 | DO-2、PG4-06 |
| `iot-ota`（新增） | `iot-firmware/{t}/ota/*` 读、写、列举 | OT-5 |
| `iot-command`（新增） | `iot-exports/{t}/command/*` 读、写、列举 | JB-8 |
| `iot-iam`（新增） | `iot-exports/{t}/iam/*` 与 `iot-archive/{t}/iam/*` 读、写、列举，`iot-audit-seal` 读、写、列举。不含保留期修改、桶配置与绕过保留 | IA-05 |
| `iot-data-writer` | 由只读 `data/rollup/*` 扩大为 `iot-exports/{t}/data/*` 读、写、列举 | PG4-06 |
| `iot-alarm`、`iot-data-api` | 在自己的前缀上增加列举 | PG4-06 |
| `iot-app` | 移除 `iot-files`、`iot-firmware`、`iot-archive`，否则持有它的进程可以改写审计归档与清除证明 | DO-2、OT-14、IA-05 |

| 桶 | 改动 | 任务 |
|---|---|---|
| `iot-audit-seal`（新增） | 创建时启用对象锁与版本，桶级默认保留 `COMPLIANCE`，天数由 `AUDIT_SEAL_RETENTION_DAYS` 给出，默认 790，开发环境 1 | IA-05 |
| `iot-exports` | 沿用 7 天到期与分片 1 天中止的规则。规则由生产存储执行，业务清理不依赖它 | — |
| 其他桶 | 不变。`iot-files`、`iot-firmware`、`iot-archive` 不设生命周期，由属主服务清理 | — |

锁定桶有两条不可逆的约束：已有桶不能事后启用对象锁，保留天数生效后只能延长。归档年限按[契约 Q12](p4-contracts.md#13-已确定的取值) 取 1 年，建桶前按「审计在线保留 365 天 + 归档保留 365 天 + 60 天」复核天数。部署方有更长的留存要求时，在建桶前一并调大两项配置。

### 3.5 签名密钥与其他机密

| 机密 | 用途与约束 | 位置 | 任务 |
|---|---|---|---|
| `ota` 的 SERVICE 签名密钥 | 调用 iam、product、device、command。本地 kid 为 `otadev1` | Chart `keyIDs`、`Makefile` 的 `COMPOSE_KEY_IDS`、被调方的 `principal_token.keys` | OT-4 |
| `scheduler` 的 SERVICE 签名密钥 | 调用 iam。本地 kid 为 `schedulerdev1` | 同上 | PG4-09 |
| iam 调用方签名密钥 | 只用于 `iam-egress`，受众 `iot-internal-iam-egress`，主体类型 SERVICE、服务名 `iam`。与 iam 签发用户令牌的密钥分开 | `external_identity.principal_key`，`iam-egress` 只登记这一个公钥 | IA-05 |
| 新增调用方向的公钥 | 见第 2.3 节的表。随被调方的新镜像在同一步登记，见第 5.1 节 | 被调方 `principal_token.keys` | 同第 2.3 节 |
| OTA 平台签名私钥 | Ed25519，kid 如 `ota202601`。由 `iotctl jwt keypair --dir <受控目录> --kid <kid>` 生成，私钥为 `<受控目录>/<kid>.key`，公钥为同名的 `.pub`。私钥不进入备份之外的任何副本 | `signing.keys.<kid>.private_key`、`signing.active` | OT-4 |
| OTA 下载令牌密钥 | `file_token.key`、`file_token.previous_key`，至少 32 字节 | ota Secret | OT-9 |
| ota 与 command 的对象存储密钥、device 的 Valkey 口令、ota 的 NATS 口令 | 每个工作负载独立 | Chart `starling.fields`、ExternalSecret | 对应任务 |
| LDAP 绑定口令、OIDC 客户端密钥 | 由 iam 信封加密后存库，调用 `iam-egress` 时随请求传递，不落盘 | 数据库，不进入部署配置 | IA-07 |

### 3.6 应用 Chart

| 文件（`deploy/helm/starling/`） | 改动 | 任务 |
|---|---|---|
| `templates/_workloads.tpl` | `starling.calls` 按第 2.3 节补 17 条。`starling.issuers` 去掉 `deferredIssuers` 为该被调方列出的签发方，公钥、环境变量与机密字段随之不渲染。`starling.service` 把 `iam-egress` 归到 iam 镜像，`starling.issuer` 为 iam 使用专用 kid。`starling.migrations` 增加 `ota`。`starling.ports` 使 `iam-egress` 只有 9000 与 9090。首装子图加入 `iam-egress` | OP-2，与 IA-05、OT-14 合并 |
| `templates/_helpers.tpl` | 每个工作负载的机密字段：`PURGE__DB__PASSWORD`、device 的 `CACHE__PASSWORD`、iam、command、ota 的 `OSS__SECRET_KEY`、scheduler 与 iam 的签名私钥、ota 的签名与令牌密钥。`iam-egress` 没有机密字段，iam 调用方公钥由配置给出 | OP-2 |
| `templates/_env.tpl`、`_p3.tpl` | `IOT_IAM_UNITS`，对象存储身份名单增加 `command`、`ota`、`iam`。`starling.targets` 对 iam 调用 `iam-egress` 这条边输出 `IOT_IAM_EXTERNAL_IDENTITY__EGRESS_ADDR=dns:///<release>-iam-egress:9000`，按通用规则得到的 `IOT_IAM_IAM__TARGET` 没有配置项读取，不生成 | OP-2 |
| `templates/network.yaml` | 依赖表：device 增加 valkey，iam 与 command 增加 s3，ota 为 pool 与 s3。`iam-egress` 与 `notify-egress` 使用同一分支，只放行 otel 与 `egress.destinations` | OP-2 |
| `templates/_pod.tpl`、`services.yaml`、`autoscaling.yaml` | ota 宽限 150 秒，不生成扩缩对象，因此 Deployment 显式设置 `replicas: 2`，否则只运行 1 个副本。新 Service，KEDA 的 `command-job` 触发器 | OP-2 |
| `templates/migrate.yaml`、`external-secrets.yaml` | ota 的迁移 Job 与 Secret | OT-14 |
| `values.yaml`、`values.schema.json` | `keyIDs`、`objectIdentities`、`workloadResources`、`goMemoryLimit`、`workloadScaling`、`keda.lagThreshold`、`egress.destinations.iam-egress`、第 5.1 节的四个值。`image.canary` 的允许名单增加 `iam-egress`，`image.digests` 增加 `ota` | OP-2 |
| `test/helm/` | 期望集合更新，断言 ota 的副本数为 2、iam 得到 `iam-egress` 的地址。反例：`iam-egress` 注入数据库或 NATS 配置，`iot-iam` 之外的工作负载取得锁定桶身份，漏登记公钥，被列入 `deferredIssuers` 的公钥仍被渲染，延后部署的工作负载仍生成迁移 Job | OP-2 |

### 3.7 Compose 与工具

| 位置 | 改动 | 任务 |
|---|---|---|
| `Makefile` | `COMPOSE_KEY_IDS` 增加 `otadev1`、`schedulerdev1`、iam 调用方密钥与 `ota202601`，`DEMO_IMAGES` 增加 `ota`，机密文件映射增加第 3.1～3.5 节的变量，`IOT_E2E_HTTP_CHECKS` 增加两个新单元 | OP-1 |
| `deploy/compose/docker-compose.yaml` | `ota-migrate`、`ota`、`iam-egress`。后者只接入新的内部网络 `iam-outbound` 与 otel，iam 同时接入该网络。PostgreSQL 的 `max_connections` 由 400 改为 500 | OP-1 |
| `deploy/compose/docker-compose.load.yaml` | 加入两个新单元，ota 为 2 副本。`max_connections` 由 800 改为 1000，见第 4.1 节 | OP-1 |
| 压测租户的限额：`docker-compose.load.yaml`、`test/load/pipeline`、[压测手册](../ops/load-test.md) | 删除 `IOT_DEVICE_QUOTA__DEVICES_PER_TENANT`。准备流程创建租户后以 `UpdateTenant` 写 `quota_overrides`，`devices_per_tenant` 与 `online_connections_per_tenant` 均为 120000，等限额缓存更新后再建设备。`standard` 套餐的两项限额都是 10 万，恰好等于基线规模，不覆盖时额外的探针设备会超限 | QT-4、OP-1 |
| `deploy/compose/.env.example`、`check-ports.sh` | 端口只绑定回环：ota 的 gRPC 19036、管理 19136，iam-egress 的 gRPC 19037、管理 19137 | OP-1 |
| `deploy/compose/init-p4.sh`（新建） | 生成 P4 的口令与密钥，写入独立目录并整套登记。`init-p3.sh` 要求材料成套、缺件时拒绝补发，因此不在其中追加 | OP-1 |
| `deploy/compose/register-dev-secrets.sh` | 登记 P4 开发材料的指纹，生产配置使用它们时拒绝启动 | OP-1 |
| `deploy/compose/smoke.sh` | 共用口令账号的反例由 `ota` 改为 `asset`，增加 ota、command、iam 的 NATS 与 S3 正反例。`iot-app` 的读写正例改用 `iot-edge`，并断言它访问 `iot-files`、`iot-firmware`、`iot-archive` 被拒绝 | DO-2（`iot-files` 的用例）、OT-14、OP-1 |
| `apps/iotctl/internal/outboxops/config.go` | 服务名单增加 `ota` | OT-4 |
| `deploy/observability/` | 抓取目标、规则、SLO、看板，见第 7 节 | 各专题观测任务，OP-5 汇总 |

### 3.8 服务配置

| 动作 | 键 | 说明 |
|---|---|---|
| 删除 | device 的 `quota.devices_per_tenant`，product 的 `quota.products_per_tenant`、`quota.tsl_bytes_per_tenant` | 限额改由 iam 提供。残留的键不再生效，从 `configs/`、Compose 与 Chart 中一并删除 |
| 新增，默认关闭 | 契约第 10 节的 9 个开关：7 个 `features.*`、`usage.sampling_enabled`、`purge.enabled` | 打开次序见第 5.4 节 |
| 新增，必填 | iam 的 `external_identity.egress_addr`、`external_identity.redirect_uri`、`external_identity.principal_key`、`oss.*`；ota 的 `signing.*`、`file_token.key`；command 的 `ota.*`、`oss.*`；scheduler 的 `iam.target` | 缺少时拒绝启动 |
| 打开注销前必填 | iam 的 `purge.tenant.backup_retention` | 取值规则见第 6.4 节 |

旧镜像会忽略未知配置键，因此新 Chart 可以在镜像升级之前下发。例外有两个逐条校验的集合：apigw 的 `backends` 多出一条即拒绝启动；`principal_token.keys` 出现未登记的签发方，或只有公钥而没有 `service` 时拒绝启动。在对应镜像升级之前，由第 5.1 节的 `apigw.excludeBackends` 与 `deferredIssuers` 去掉多出的条目。

## 4. 容量

基线为 M1：10 万在线设备、每秒 1 万条设备事件，规则、告警与通知按 P3 的 M1 口径运行。单服务的依据在各专题，本节只做合计。标为「实测」的数值来自各专题在本机的测试，「推算」由实测值或配置上限计算得出，「假设」没有真实数据支撑，由 [验收](p4-acceptance.md) 的压测回填。

### 4.1 PostgreSQL

**每副本连接池上限**，按业务、平台、数据密钥与专用池合计：

| 工作负载 | P3 | P4 | 变化 |
|---|---:|---:|---|
| iam | 26 | 26 | 其中 2 条直连，用于分区维护 |
| product | 24 | 24 | — |
| device | 46 | 62 | 请求池 `request_db` 16 |
| pki | 24 | 24 | — |
| scheduler | 28 | 28 | — |
| command | 36 | 44 | 任务池 `db_jobs` 8。其中 2 条直连，用于分区维护 |
| data-api | 12 | 12 | — |
| data-writer | 10 | 10 | — |
| rule-eval | 28 | 28 | — |
| rule-sink 每组 | 8 | 8 | — |
| alarm | 30 | 30 | — |
| notify-api | 28 | 28 | — |
| ota | — | 18 | 业务 16，平台 2 |
| 11 个清理账号 | — | 22 | 每个服务只有选主副本使用 2 条，不随副本数增加 |

**各环境合计**：

| 口径 | P3 | P4 | 上限 | 结论 |
|---|---:|---:|---|---|
| 开发 Compose，各单元 1 副本 | 300 | 364 | `max_connections` 400 的 80% 为 320 | 改为 500，80% 为 400 |
| 压测 Compose，iam、product、pki 各 1 副本，其余 2 副本 | 526 | 632，再加一个转发组为 648 | 800 的 80% 为 640 | 改为 1000，80% 为 800 |
| 双副本直连，iam 3 副本 | 626 | 732 | 800 的 80% 为 640 | 双副本的直连环境须设为 1000，或经 PgBouncer |
| 生产全部单元达到最大副本，PgBouncer 客户端 | 2096 | 2282 | 示例值 `max_client_conn` 2000 | 每个 PgBouncer 实例设为 3000 |

- 压测环境的算式：P3 为 74 + 2×226，P4 为 74 + 2×250，再加 ota 2×18 与清理 22。74 是三个单副本服务之和。P3 验收的 S1 场景会增加一个转发组，两个副本共 16 条。连接上限提高后按实测复核 PostgreSQL 容器的内存。
- 生产最大值的算式：iam 6×26、product 6×24、device 6×62、pki 6×24、scheduler 6×28、command 4×44、data-api 4×12、data-writer 4×10、rule-eval 16×28、rule-sink 8×8、alarm 8×30、notify-api 8×28、ota 2×18，加清理 22，合计 2282。其中约 20 条为 iam 与 command 的直连，不经过 PgBouncer。
- 滚动发布时 iam、product、device、pki、scheduler 各多一个副本，再加 164，共约 2446。任一 PgBouncer 实例须能单独承担全部客户端，因此取 3000，并同步提高文件描述符上限。每增加一个转发组再加 64。
- PgBouncer 每个实例新增的服务端池：`ota_app` 16、`ota_platform` 2、11 个清理账号各 2、`device_app` 加 16、`command_app` 加 8，合计 64。两个实例为 128 个后端连接。下发前核对 `Σ(池大小) × 实例数 + 直连 + 迁移 ≤ max_connections × 80%`，不足时先提高 PostgreSQL 的连接上限与内存。

**空间增量**（推算，含索引，不含 WAL 与备份）：

| 数据 | 规模假设 | 占用 |
|---|---|---:|
| 任务与执行明细 | 每周一次 10 万台任务，保留 90 天 | 1.2 GB |
| 设备影子 | 10 万台，平均文档 1.5 KB | 0.3 GB |
| 规则写影子的记录 | 平均每秒 20 次，保留 7 天 | 3 GB |
| 设备证书 | 100 万台证书设备，每台约 5 行 | 6 GB |
| 模块版本 | 100 万台、1.5 个模块 | 1.2 GB |
| 审计日志新索引 | 每秒 135 条，其中 120 条来自 P3 的规则与通知，每行 99 字节，365 天 | 421 GB |
| 清理运行记录 | 100 万台存量，保留 90 天 | 0.06 GB |
| 合计 | — | 约 433 GB |

合计中 97% 是审计索引，占用 `iot_iam`。审计日志表本身按同一速率计入 [P3 部署设计第 5.4 节](p3-operations.md#54-审计与生产预算)，不在上表。

提交压力最大的是 device 与 command。影子写入实测每次约 1.7～1.9 KB WAL，规范 PG-78 的 `max_wal_size` 按压测峰值重算。

### 4.2 JetStream

P4 不改流容量，新流量从现有余量中支出。分配与限速见[契约第 11 节](p4-contracts.md#11-events-预算)，单条消息大小见[数据面](p4-dataplane.md)第 12.1 节。

| 流 | 入流变化 | 容量（M1，单份） | 写满时间 | 性质 |
|---|---|---:|---:|---|
| EVENTS | 10.84 → 11.93 MiB/s | 28 GiB | 约 40 分钟，突发额度同时用完时 38.8 分钟 | 单条实测，合计推算 |
| PROC_PLAN | 14.65 → 约 15.9 MiB/s | 32 GiB | 约 34 分钟，到 80% 停止准入约 27.5 分钟 | 推算 |
| UPLINK | 10 → 约 10.7 MiB/s | 12 GiB | 约 19.1 分钟 | 推算 |
| AUDIT | 失败审计每副本最多 5 条/秒，每条 1.5 KiB。约 40 个副本时加 200 条/秒，生产最大副本约 75 个时加 375 条/秒 | 测试 2.5 GiB，生产 21 GiB | 与原有 135 条/秒同时持续时，40 个副本为测试约 1.45 小时、生产约 12.2 小时，75 个副本为生产约 8 小时 | 上限推算 |
| DOMAIN | 假设 20 → 21.5 条/秒，每条 2 KiB | 16 GiB | 约 4.5 天，原 4.85 天 | 假设 |
| TASKS | 导入、导出、核对与重算的分步消息，每天数千条以内 | 0.5 GiB | 不受影响 | 假设 |
| DLQ | 正常为零 | 0.5 GiB | — | — |

- **EVENTS 没有余量。** 全部限速按平台与租户两级生效，不得在运行中调高任一类的平台值而不同时调低另一类。批量任务的归档没有按租户的字节限速，由平台放行速率约束：每分钟 3600 台、每台约 2.4 KB，正好等于这一类的 0.14 MiB/s。需要更大总量时随新的来源代扩容。
- **一个属主停机会占住 EVENTS。** 该流等全部 durable 确认后才释放消息。`req.*` 平均最多 0.20 MiB/s，属主停机 1 小时滞留不超过 0.70 GiB，24 小时约 16.9 GiB。维护某个属主服务不超过 2 小时可以不动开关，更长时先关闭 `features.device_requests`。
- **维护窗口。** 按 1.5 倍维护时长与 1.2 倍余量反推：TDengine 或 rule-eval 停机由 EVENTS 决定，计划停机不超过约 22 分钟，P3 同口径为 24.5 分钟。processor 全部停机由 UPLINK 决定，不超过约 10 分钟，因此 processor 只做滚动升级。
- **告警余量。** 现有规则在 EVENTS 低于 30 分钟、UPLINK 低于 15 分钟、DOMAIN 与 AUDIT 低于 24 小时时触发。P4 之后 EVENTS 空流约 40 分钟，占用超过四分之一即告警，因此积压告警要按计划内维护静默，不能放宽阈值。
- **AUDIT 的 8～12.2 小时**只在失败审计达到限量上限并持续时出现，此时 `IotMqStreamBufferLow` 会触发，提示有人在持续试探。失败审计按副本与租户限量，超出即丢弃并计数，不挤占成功审计的发送。安全负责人若要求攻击期间仍保留 24 小时，容量按 `(135 + 5 × 装配失败审计的副本数) × 1.5 KiB × 86400 秒 × 1.2` 计算，40 个副本约 50 GiB，75 个副本约 76 GiB，并重算节点存储。75 个副本为 iam、product、device、pki 各 6，connector 5，processor、command、data-api 各 4，rule-eval 16，alarm、notify-api 各 8，ota 2。

### 4.3 Valkey

| 键 | 规模 | 占用 | 性质 |
|---|---|---:|---|
| 子设备会话 | 5 万台 / 100 万台，每台 589 字节 | 28 MiB / 560 MiB | 单条实测 |
| 在线连接计数 | 10 万租户，每租户 944 字节 | 约 95 MB | 单条实测 |
| 日消息计数 | 10 万租户，每租户每天 1600 字节，保留两天 | 约 320 MB | 单条实测 |
| 登录第二步 | 每秒 50 次，保留 300 秒 | 约 10 MB | 推算 |
| 限速键与注册 nonce | 每键不超过 200 字节，按活跃租户计 | 小于 50 MB | 假设 |

M1（100 个租户、5 万台子设备）约增加 40 MB，现有 512 MB 的开发默认值与 1 GB 的压测值不变。M10（100 万台子设备）约增加 0.6 GB，内存按现有用量加增量后留 30% 余量。命令量的首个瓶颈是连接续写与日计数刷新，两者合计在数万活跃租户时达到每秒 8 万次，处理次序见[配额与计量](p4-quota.md)第 16.2 节。

### 4.4 TDengine

| 超级表 | 位置与保留 | 估算 | 性质 |
|---|---|---|---|
| `device_log` | 各档位库，随租户档位 | 假设 833 行/秒：每天 2.9 GB，90 天约 260 GB。用满 307 KiB/s 的平台额度时，每条日志消息 10 行约 1500 行/秒、90 天约 480 GB，单条消息行数更多时最高约 3200 行/秒、约 1 TB | 每行 200 字节、压缩比 5 为假设，速率按[数据面](p4-dataplane.md)的计费公式推算 |
| `job_log`、`ota_log` | 各档位库 | 每周一次 10 万台任务，90 天合计约 0.4 GB | 每行 300 字节为假设 |
| `usage` | `iot_ops`，400 天 | 10 万租户约 120 GB，1000 租户约 1.2 GB | 每行 10.4 字节实测 |

以上为单副本占用。磁盘按 `device_log` 的 M1 假设值规划，上线后每周用实际增量重算可用天数，不足 60 天时先收紧产品的日志开关，再扩盘。

删除子表不会释放磁盘：社区版不支持 `COMPACT`，空间随数据文件过期释放（实测）。大租户注销后，磁盘占用按原保留期逐步下降，容量规划不得把已注销租户的空间提前计为可用。

### 4.5 对象存储与出站带宽

| 用途 | 算式 | 结果 |
|---|---|---|
| 设备文件 | 每个 `standard` 租户至多 100 GiB，默认保留 30 天 | 按 `file_storage_bytes_per_tenant` 已用量的实际合计扩容，限额合计只表示理论上限 |
| 升级包 | 每个 `standard` 租户至多 50 GiB | 同上 |
| 审计归档 | 每秒 135 条 × 985 字节 | 保留 1 年共 4.2 TB，压缩前。压缩率未测 |
| 封口清单 | 1000 租户约 300 KB/小时 | 每年 2.6 GB，保留 790 天约 5.7 GB，期间不能删除 |
| 用户与日志导出 | 单次至多约 1 GB，保留 7 天 | 可忽略 |

设备文件与升级包按实际用量计，其余合计单份约 4.2 TB，几乎全部是审计归档。SeaweedFS 按副本数乘以上述数值，并为恢复预留一倍的封口清单空间，因为锁定对象只能复制到新桶，见第 6.3 节。

| 流量 | 算式 | 峰值 |
|---|---|---|
| HTTPS 升级，单个任务的默认速率 | 每分钟 1000 台 × 10 MiB（包大小为假设） | 1.4 Gbit/s |
| HTTPS 升级，平台上限 | 每分钟 3600 台 × 10 MiB | 5.0 Gbit/s，须经下载缓存 |
| 配置文件推送 | 每分钟 1000 台 × 1 MiB | 0.14 Gbit/s |
| MQTT 分片 | 平台稳态 5.1 MiB/s，两个 ota 副本突发 16 MiB/s | 0.13 Gbit/s，占用 connector 出口 |

全部任务共用平台上限，因此下载缓存或对象存储公开入口的带宽按「平台上限 × 平均包大小」配置。带宽不足时，运维按 `每分钟台数 ≤ 入口带宽 × 60 ÷ 包大小` 调低 `jobs.platform_rate_per_minute`，1 Gbit/s 的入口与 10 MiB 的包约为每分钟 715 台。

### 4.6 上线与运营中会触及的限速

| 限速 | 取值 | 影响与调整时机 |
|---|---|---|
| 版本上报 | 32 KiB/s，突发 256 MiB。单租户 16 KiB/s，突发 128 MiB | 单租户约 13.1 万台可在一次重连中全部上报。用尽后完全恢复需 128 MiB ÷ 16 KiB/s ≈ 2.3 小时 |
| 注册 | 单出口 IP 每分钟 5 次，单产品每秒 10 次 | 产线集中激活前临时调高，见第 9.3 节 |
| JITP | 单租户 CA 每秒 50 次 | 10 万台约 33 分钟，由该限速决定，需要更快时调高 connector 的 `admission.jitp`。多个租户同时进行时，合计受集群建会话每秒 1700 次约束 |
| 任务放行 | 平台每分钟 3600 台，全部任务共用。单个任务默认每分钟 1000 台 | 按平台上限，10 万台约 28 分钟，100 万台约 4.6 小时。由 EVENTS 的归档预算决定，提高前重算[契约第 11 节](p4-contracts.md#11-events-预算) |
| 清理删表 | 每秒 2000 张 | 清理时写入延迟升高则下调，见 [`IotPurgeOverdue`](p4-purge.md#172-告警) 的处置 |

## 5. 首装、升级与回退

步骤编号与[契约第 10 节](p4-contracts.md#10-上线顺序与开关)一致，另加第 0 步准备。以下命令在 P4 实施后写入 `docs/ops/p4-upgrade.md`，并在预发布环境完整执行一次后才能用于生产。变量沿用 [P3 部署手册](../ops/p3-upgrade.md)：`$chart`、`$values`、`$ns`、`$release` 与 iotctl 的 `$config`。另用 `$stage` 表示分阶段值文件，`$secrets` 为清理口令文件的目录，`$evidence` 为发布记录目录，`$cutover_utc` 为 iam 开始升级的 UTC 时刻。

### 5.1 分阶段发布的方式

`helm upgrade` 一次渲染全部工作负载，因此每一步只通过一份分阶段值文件 `$stage` 改变镜像摘要。为此 Chart 增加四个值：

| 值 | 作用 | 为什么需要 |
|---|---|---|
| `deferredWorkloads` | 列出的工作负载不生成 Deployment、扩缩对象与迁移 Job，保留网络策略与机密 | 第 2 步 iam 仍是旧镜像，旧镜像不认识 `egress` 模式，提前创建 `iam-egress` 会使整次发布等待超时。ota 的迁移与服务在第 5 步才需要 |
| `apigw.excludeBackends` | 不向 apigw 注入列出的后端地址 | apigw 启动时要求配置的后端集合与镜像内的登记完全相同，旧镜像得到 `ota` 会拒绝启动，新镜像则需要它的地址。这个值必须与 apigw 镜像在同一步改变 |
| `deferredIssuers` | 按被调方列出暂不登记的签发方，不渲染对应的公钥、环境变量与机密字段。调用方的目标地址与双方的网络策略照常生成 | 旧版 rule-eval、command、pki、processor 只接受固定的签发方，多出一把公钥就拒绝启动。这个值必须与被调方的镜像在同一步改变 |
| `workloadConfigRevision.<工作负载>` | 只重启一个工作负载，默认取全局 `configRevision` | 递增全局值会同时重启全部工作负载，包括 connector，造成全部设备重连 |

配置分两处维护，修改时遵守以下规则：

- 每个工作负载的外置 ConfigMap 与它的镜像在同一步更新。例如旧 iam 遇到未知的内部权限码会拒绝启动，所以 `internal.callers` 使用代码默认值，已经在外置配置中覆盖它的环境随第 3 步修改。
- 新增验签公钥时，Chart 挂载的公钥与 ConfigMap 中 `principal_token.keys.<kid>` 的 `service`、`principal_types` 必须同时出现，只有其中一处时服务拒绝启动。两者都随被调方的新镜像在同一步出现，并从 `deferredIssuers` 移除该被调方。回退该被调方的镜像时，在同一步恢复这两处。
- device、product 的旧配额键保留到第 5 步，与镜像同时删除。提前删除会让旧镜像退回代码默认限额。

```bash
set -euo pipefail
apply_stage() {
  helm upgrade "$release" "$chart" -n "$ns" -f "$values" -f "$stage" \
    --set writerBootstrap=false --wait --timeout 25m
}
# 列出一个工作负载全部副本的镜像摘要，用于确认没有旧副本
running() {
  kubectl -n "$ns" get pod \
    -l "app.kubernetes.io/instance=$release,app.kubernetes.io/name=$1,app.kubernetes.io/component=serve" \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
}
# 在运行中的副本内执行一次性子命令：工作负载、配置文件名、参数
run_in() {
  kubectl -n "$ns" exec "deployment/$release-$1" -- \
    /usr/local/bin/app --config "/etc/iot/$2.yaml" "${@:3}"
}
```

### 5.2 发布前置

| 检查 | 通过依据 | 不通过时 |
|---|---|---|
| 预发布演练 | 同一候选版本在预发布环境完成第 0～8 步、每个开关的一次关闭与重开、一次租户注销 | 不进入生产 |
| 报文重算 | [DP-8](p4-dataplane.md) 已在真实存储通过第 17 节用例 10、11，能核实在途写终局和最后落盘后的汇总 | 重算没有独立开关。第 2 步升级 data 之前就要核实，不能等到第 8 步公布接口时再查 |
| 数据保护 | 11 个业务库、TDengine、SeaweedFS 与 JetStream 有可恢复的备份，记录各自的时间点 | 先补备份 |
| P3 状态 | 来源代为 `active`，`coverage_gap` 没有未处理的行，八个分区的 `guard` 连续，`iotctl nats status` 通过 | 先按 P3 手册处理 |
| 连接与存储 | 第 4 节的 PgBouncer、`max_connections`、NATS 与 TDengine 余量已核对 | 先扩容 |
| 取值核对 | 部署值与[契约第 13 节](p4-contracts.md#13-已确定的取值)的 Q3、Q6、Q12 一致，或部署方已书面给出自己的取值。清除证明文案已经法务审核 | 归档年限与锁定天数没有核对时不进入第 0 步，锁定桶在该步创建，保留天数之后不能缩短。套餐没有核对时不进入第 3 步。冷静期没有核对或文案没有审核时不打开 `features.tenant_purge` |
| 通知 | 提前 3 个工作日告知全部管理员：iam 升级后 15 分钟内须重新登录并绑定验证器。告知租户维护窗口内不能新建规则与订阅 | 推迟第 3 步 |
| 运维账号 | 至少两名平台管理员能登录，验证器可用，一人持有恢复码 | 先补齐，避免全部管理员同时无法登录 |

#### 大型 IAM 库的预迁移

第 3 步前，先在近期可恢复快照上按生产吞吐预演 `iam migrate up`。记录审计和登录日志校验、最大月份索引的耗时、锁等待、临时空间、WAL 增量与副本延迟。现有 Helm 迁移 Job 的时限为 300 秒，默认单条 SQL 上限 15 分钟。校验约束可能扫描所有月份，按 4.2 TB、1 GB/s 估计，一次顺序读取就需约 70 分钟。不得用此估算代替实测。

若预演无法在上述时限内完成，先在维护窗口独立执行本次 IAM 扩展迁移。使用与第 3 步相同的 IAM 镜像摘要、迁移配置、网络策略、迁移账号和主库直连地址。不得使用业务账号、连接池代理或另一个版本的迁移工具。

1. 单独启动一次性作业，复用 IAM 迁移 Job 的镜像入口、`args: [migrate, up]` 与挂载，去掉 Helm 钩子注解，使用独立作业名。将 Job 的 `activeDeadlineSeconds` 设为大于预演总耗时并留有重试余量的有限值。外层等待时限和集群另设的 Pod 时限要覆盖整个作业。暂停并行发布及人工 DDL。
2. 仅给该作业设置 `IOT_IAM_MIGRATE__STATEMENT_TIMEOUT`，大于预演的最慢单条语句且小于作业时限。连接上限至少为 2，分别供 goose 的会话锁和无事务索引使用。保持 `lock_timeout=5s`，等锁超时后换低峰重试。旧服务可继续使用原有列。
3. 观察数据库负载和复制延迟。中断后先确认旧作业已退出，用同版 `iam migrate status` 确认进度，再重新执行 `up`。遇到同名异构索引时停止升级，核对归属，禁止盲删。检查 `idx_role_binding_source` 和 `idx_audit_log_tenant_id_received_at_id` 有效、审计分区索引全部挂载、三个日志表的未来分区均已预建，再恢复正常 Helm 发布。常规钩子复用已登记的迁移版本，无须改长默认超时。回退应用时保留表、列和已有数据。

### 5.3 升级步骤

「直接回退」指把该步的镜像摘要改回旧值，恢复该工作负载的 ConfigMap 与 `deferredIssuers` 条目，再执行 `apply_stage`。ota 与 iam-egress 没有旧镜像，回退它们是指重新列入 `deferredWorkloads`，不改镜像摘要。需要先做其他动作的见第 5.5 节。

| 步 | 操作 | 核对与放行条件 | 能否直接回退 |
|---|---|---|---|
| 0 准备 | 创建清理账号与 PgBouncer 用户，创建锁定桶与对象存储身份，下发 Valkey ACL、NATS 授权、网络策略与新密钥。升级 iotctl。以**旧镜像**下发新 Chart | 见下方命令。全部旧镜像副本就绪，connector 没有重启 | 能。锁定桶保留 |
| 1 契约 | 确认候选镜像来自同一提交，proto 与权限目录第 9 版已合入 | `buf breaking` 通过，镜像摘要与签名逐个核对 | 不涉及运行环境 |
| 2 读者 | data-writer → data-api → rule-eval → rule-sink → alarm、push、notify | 新副本全部就绪。各档位库的 `device_log`、`job_log`、`ota_log` 与 `iot_ops` 的 `usage` 已建。`coverage_gap` 没有新增行，八个分区的检查点持续前进 | 第 7 步之前能。data 已受理重算时先按第 5.5 节排空 |
| 3 身份 | iam-egress → apigw → iam → `iam quota preserve` | 存量租户管理员能看到新菜单。两步登录可用。`quota preserve` 的差异清单已签认。`iam sod list` 已逐条处理或登记。**第 2、3 步在同一窗口内完成** | iam 升级之前，apigw、iam-egress 能。iam 升级之后 apigw 不能单独回退，否则全部管理员无法登录，须先按第 5.5 节回退 iam |
| 4 接入 | connector，开关全部关闭 | 五分钟内连接数恢复，直连设备的认证与吊销回归通过 | 第 5 步升级 device 之前能。之后要先回退 device，否则旧 connector 会丢弃 device 的通知，并把新的拓扑原因送入死信 |
| 5 属主 | pki、product → device、scheduler → ota → command | 迁移成功。第 5 步命令中的 durable 逐个存在。证书复核告警恢复 | 第 7 步之前能，按相反次序 |
| 6 上行 | processor | 每个副本为新版本，UPLINK 无新增积压，P3 的计划与来源证明指标不变 | 第 7 步之前能 |
| 7 开关 | 按第 5.4 节第 1～5 项 | 每项各自的条件 | 关闭开关 |
| 8 开放 | 按第 5.4 节第 6～9 项，向租户公布接口 | 每项各自的条件 | 关闭开关，已执行的清理不可恢复 |

第 2 步与第 3 步之间，旧 iam 不提供租户限额，新建规则与订阅返回 `UNAVAILABLE`，已有规则正常运行。第 4 步与 pki 升级之间，`IotConnectorCertificateRecheckStale` 会触发，按计划静默，因此第 5 步先升级 pki。

**第 0 步**：

```bash
# 11 个清理账号，每个服务使用独立的口令文件
for svc in iam product device pki command scheduler data rule alarm notify ota; do
  IOT_IOTCTL_PG__PURGE_PASSWORD_FILE="$secrets/$svc-purge" \
    iotctl --config "$config" pg init --service "$svc"
done
# 迁移访问层增加 ota，然后等待全部 Secret 就绪
helm upgrade --install "${release}-access" "$chart" -n "$ns" -f "$values" \
  --set-string migrationAccessFor="$release" --wait
for svc in iam product device pki scheduler command data rule alarm notify ota; do
  kubectl -n "$ns" wait --for=condition=Ready --timeout=180s "externalsecret/${release}-$svc-migrate"
done
# $stage：全部 image.digests 为旧摘要，另加下方的三个值
apply_stage
```

```yaml
deferredWorkloads: [ota, iam-egress]
apigw:
  excludeBackends: [ota]
deferredIssuers:
  iam: [processor, ota, scheduler]
  device: [processor, ota]
  product: [ota, pki]
  pki: [data]
  rule-eval: [data]
  command: [data, ota]
  processor: [data]
```

- 生产环境尚未建立 `iot_ota` 时，对 ota 执行 `pg init` 还要给出迁移、业务、平台、只读四个账号的口令文件，其他服务只需要清理口令。
- NATS、Valkey 与 SeaweedFS 的配置由各自的维护流程下发，逐节点生效后执行正反例：新账号能访问自己的前缀，访问其他前缀被拒。
- 从业务命名空间的一个 Pod 访问 SeaweedFS 的 filer、master 与卷服务器端口必须失败，S3 端口成功。用 `iot-iam` 身份向 `iot-audit-seal` 写入一个测试对象，确认返回到期日，再确认删除该版本被拒绝。测试对象会保留到到期日。用 `iot-app` 身份读写 `iot-files`、`iot-firmware`、`iot-archive` 必须都被拒绝。
- 旧 iotctl 会把 P4 的 durable 报为未登记消费者，因此本步之后只使用新版本。新版本在 rule-eval 升级之前接受 `rule-security` 的三项过滤。
- 本步会使新增了凭据或地址的旧镜像工作负载滚动一次。开关放在各工作负载的 ConfigMap 中，Chart 不为 connector 增加变量，所以它的 Pod 模板不变，设备不会重连。

**第 2 步**依次修改 `$stage` 并执行 `apply_stage`，每次一项：

1. `image.canary.data-writer` 设为新摘要。迁移 Job 使用同一镜像先扩展表结构。
2. `image.digests.data` 设为新摘要，移除 canary，data-api 随之滚动。
3. `image.canary.rule-eval` 设为新摘要，从 `deferredIssuers` 移除 `rule-eval`，同时更新它的 ConfigMap。稳定后改 `image.digests.rule` 并移除 canary。
4. `image.digests` 的 `alarm`、`push`、`notify`。

```bash
running data-writer; running rule-eval
iotctl --config "$config" nats status --replicas 3
nats consumer info DOMAIN rule-security   # 过滤包含 dom.data.security.sampled
```

**第 3 步**：

1. `deferredWorkloads` 改为 `[ota]`，`image.canary.iam-egress` 设为新摘要。
2. `image.digests.apigw` 设为新摘要，同时清空 `apigw.excludeBackends`。
3. `image.digests.iam` 设为新摘要，移除 canary，从 `deferredIssuers` 移除 `iam`，同时更新 iam 的 ConfigMap。
4. 全部 iam 副本为新版本后立即执行限额保留，再执行存量检查：

```bash
running iam
run_in iam iam quota preserve --before "$cutover_utc" --dry-run | tee "$evidence/quota-preserve.txt"
# 逐租户核对输出后去掉 --dry-run 执行。部署曾修改过旧限额时用 --set 给出实际值
run_in iam iam quota preserve --before "$cutover_utc"
run_in iam iam sod list
```

限额保留完成之前不得进入第 4 步：connector 升级后会按套餐限制在线连接，用量高于套餐值的存量租户会被拒绝。

**第 4 步**设 `image.digests.connector`。它逐个副本摘流，设备按退避重连到其他节点。

**第 5 步**依次设 `image.digests` 的 `pki` 与 `product`，`device` 与 `scheduler`，`ota`（同时清空 `deferredWorkloads`），`command`。每次都从 `deferredIssuers` 移除本次升级的服务，并更新它的 ConfigMap，device、product 的 ConfigMap 同时删除旧配额键。完成后逐个核对 durable：

```bash
for p in 0 1 2 3 4 5 6 7; do
  for name in device-shadow device-request device-file device-ota \
              pki-request command-job ota-report ota-firmware; do
    nats consumer info "EVENTS_$p" "$name" >/dev/null || { echo "缺少 EVENTS_$p/$name"; exit 1; }
  done
done
for name in command-dom-device ota-dom-command notify-dom-iam; do
  nats consumer info DOMAIN "$name" >/dev/null || { echo "缺少 $name"; exit 1; }
done
for name in iam-task-user-import iam-task-audit-export iam-task-login-export \
            ota-task-verify data-task-message-replay; do
  nats consumer info TASKS "$name" >/dev/null || { echo "缺少 $name"; exit 1; }
done
```

`iotctl nats status` 只报告未登记的消费者，不报告缺少的 P4 durable，因此这一步不能省略。EVENTS 不会为晚建立的消费者补发消息，缺一个就不能进入第 7 步。`<svc>-dom-purge` 在 `purge.enabled` 打开后才建立，留到第 8 步核对。

**第 6 步**设 `image.digests.processor`，更新它的 ConfigMap，`deferredIssuers` 至此清空。它按序号逐个停旧起新，用 `running processor` 确认没有旧版本后才能打开开关。

### 5.4 打开开关

每次只改一个工作负载：更新它的 ConfigMap，递增 `workloadConfigRevision.<工作负载>`，执行 `apply_stage`。每项观察至少 30 分钟，异常时关闭该开关。

| 次序 | 开关 | 打开前 | 打开后核对 |
|---:|---|---|---|
| 1 | processor `features.device_requests` | 第 1～6 步完成，全部 durable 已核对。文件完成与同刻拓扑、代注册的协议已确认，[E05、E10 专项](p4-acceptance.md#反例对应的专项验证)通过 | 试点设备的影子读取、配置拉取得到应答。`IotDeviceRequestLagHigh` 未触发，EVENTS 写满时间仍高于 30 分钟的告警线 |
| 2 | processor `features.split_uplink` | 全部 processor、rule-eval 为新版本 | 先用一个网关补传与打包，核对规则输入与历史数据，再放开 |
| 3 | connector `features.sub_devices` 与 `features.registration` | 第 1 项已稳定 | 一次滚动重启完成两项，见下文「存量设备的版本」。试点网关登录 24 小时，试点产品完成注册 |
| 4 | connector `features.jitp` | device、pki 就绪 | 每个副本的 `iot_connector_tenant_ca_sync_timestamp_seconds` 已更新。登记第一张租户 CA 后 `iot_connector_trusted_tenant_cas` 各副本一致。之后才向租户开放租户 CA 接口 |
| 5 | data-writer `usage.sampling_enabled` | 第 4～6 步完成，七个用量提供方已升级 | 等待一轮（5 分钟），没有 `IotDataUsageSampleStale`。用 `ListTenantUsage` 列出已超过限额的租户，逐个决定调高限额或通知租户 |
| 6 | command `features.jobs` | device、ota、data-writer 就绪，至少一个 `ACTIVE` 签名密钥 | 先创建一个验证任务，再创建不超过 100 台的任务，核对放行、结果与 `job_log`，然后开放 |
| 7 | 各服务 `purge.enabled` | 清理账号可连接，`purge.run_retention` 在各服务取值相同 | 见下方次序 |
| 8 | iam `features.tenant_purge` | 第 7 项全部完成并稳定 7 天，预发布完成一次注销且残留为零，`purge.tenant.backup_retention` 已按第 6.4 节设置 | 先注销一个内部测试租户，核对证明与残留，再开放接口 |
| 9 | 公布没有开关的接口 | 第 1～8 项稳定 | 影子、产品配置、用量、统计、仪表盘、重算、资源授权、身份源接口写入租户文档 |

**灰度和注销的版本核对**（[ADR-0071](../adr/0071-ota-stage-admission.md)、[ADR-0069](../adr/0069-purge-completion-evidence.md)）

- 第 6 项前确认 [E15 专项](p4-acceptance.md#反例对应的专项验证)通过，[Jobs 第 1.2 节](p4-jobs.md)列出的其他开放条件也已满足。核对全部 command 和 ota 副本，不能混入通知未写出就退还阶段名额的版本。回退前关闭新任务入口，终结存量任务并核实模块占用已释放。
- 第 7 项前先升级能识别零删除回执的 iam，再核对参与方、所有可写进程及其登记。旧写入进程全部退出且后端在途请求已结清，才可启动清理。核对[第 7.4 节演练](p4-acceptance.md#74-中断乱序与伪造)中各存储在中断后自动结清许可和旧写的证据，缺失时不得打开对应清理。第 8 项前演练一次缺字段回执，确认无法签发。注销运行中不能回退到忽略证明位的 iam。

**`purge.enabled` 的次序**：

1. 先打开参与方：data、command、alarm、rule、pki、ota、notify、scheduler、iam。逐个核对 `<svc>-dom-purge` 存在且没有积压，过滤与[契约第 7.3 节](p4-contracts.md#73-新增-durable)一致。iam 在 `features.tenant_purge` 关闭时不会开始任何租户清除。
2. 再打开 product。
3. 最后打开 device，先设 `purge.device.max_active_batches=1` 观察一天，用残留核对工具抽查 100 台，再恢复默认值 8 清理存量。

**存量设备的版本**：设备只在上线时上报固件版本。第 1 项打开之前已在线的设备没有版本记录，对它们发起的升级会一直等待，状态为 `VERSION_NOT_REPORTED`。第 3 项的 connector 滚动重启使设备重新上线，正好补齐，因此它必须在第 1 项之后执行。

- 单租户在线设备不超过约 13 万台时，正常滚动即可。
- 超过时，版本上报会超出单租户 128 MiB 的突发额度并被丢弃。每重启约 13 万台的连接后暂停，等额度恢复，约 2.3 小时：

```bash
kubectl -n "$ns" rollout pause "deployment/$release-connector"
# iot_ratelimit_requests_total{limiter="version"} 不再有拒绝，并满约 2.3 小时后继续
kubectl -n "$ns" rollout resume "deployment/$release-connector"
```

- 不急于升级固件时可以不重启，等设备自然重连。第 3 项之后仍缺少版本的设备，再执行一次 `kubectl rollout restart` 补齐。

#### TLA+ 模型

[PurgeRole](tla/purge-role/PurgeRole.tla) 检查一个服务在会话锁下重复初始化角色的 10 个不同状态。角色事务后中断再执行不能替换口令，有额外权限的已有角色不能获得授权。模型省略 SQL、其他账号与超时值，由数据库集成和本地冒烟核对。

[PurgeFence](tla/purge/PurgeFence.tla) 对一台已删除设备、一个写入实例和一条可重放的消息检查排空。默认 86 个状态，混跑 92 个状态。旧实现未退出时不能启动屏障，写入超时不能作为排空确认。只有屏障持续满足且成功扫描持续发生才要求最终完成。模型未验证真实驱动能否提供终局证据，未覆盖备份回退，实施时须单独演练。

### 5.5 回退矩阵

回退按上线的相反次序进行，先关开关并排空，再回退镜像。数据库迁移只前滚，超级表、流与 durable 保留。已打开 `purge.enabled` 时，先关闭 device、product、iam 的开关，停止新建清理。

以下规则适用于整张表：

- 回退镜像时，在同一步恢复该工作负载的 ConfigMap 与 `deferredIssuers` 条目，否则旧镜像会因未登记的公钥拒绝启动。
- iam-egress 使用 iam 的镜像。把 `image.digests.iam` 改回旧值的同一步，必须把 `iam-egress` 重新列入 `deferredWorkloads`。旧镜像不认识 `egress` 模式，启动失败会使整次发布等待超时。
- 需要关闭 `features.device_requests` 时，先关闭 `features.jobs`，等在途执行结束或强制取消。关闭请求转发会丢弃版本上报，已经升级成功的设备会被判为超时。
- 回退任何一个用量提供方（iam、device、product、rule-eval、command、ota、pki）之前，先关闭 `usage.sampling_enabled`，否则每轮采样都登记来源失败。

| 单元 | 回退前必须完成 | 回退期间的影响 |
|---|---|---|
| processor | 关闭 `features.split_uplink` 与 `features.device_requests` 并重启。记录各分区 UPLINK 与 SCRIPT_RETRY 的末尾序号，等 `processor-uplink` 与全部 `processor-script-*` 的确认位置越过它们 | 设备请求、历史补传与打包回 501，日消息配额停止 |
| rule-eval | 先按上一行关闭 `features.split_uplink` 并排空。再记录 EVENTS 各分区末尾序号，等 `rule-eval` 越过。停用含 `write_shadow` 的规则版本，把使用 `reported_tags` 的分组改为用户标签或停用。按 device、pki 两行先回退这两个服务，使注册异常与租户 CA 到期两类安全样本不再产生 | 多采样补传进入死信（未排空时）。规则数限额停止。device 与 pki 不能一起回退时，旧版会把这两类样本送入禁止重放的死信，须静默 `rule-security` 的死信告警 |
| data-writer、data-api | 停止受理重算，取消未结束任务，确认存储侧在途写已结束、受影响的汇总已在最后一次落盘后修复。关闭 device、product、iam 的 `purge.enabled`，data 的清理做完。按 ADR-0069，存在仍须拦截写入的墓碑时，禁止恢复不参与排空的旧写入进程。再按下文「停止归档」四步排空新类型 | 旧版本可能写回已清除租户的存储路由。若已发生，隔离旧进程、确认在途写已结束，重新升级后执行 `iam purge reopen --since <首个注销开始清除之前的时刻> --participant data` |
| connector | 依次关闭 `features.jitp`、`features.registration`、`features.sub_devices` 并滚动重启，`iot_connector_sub_sessions` 归零，回收者没有待处理节点。关闭 `features.split_uplink` 与 `features.device_requests`，按下一行回退 device，等 `connector-dom-device` 没有积压。pki 的 `retention.certificates` 调大到不再删除证书。告知使用租户证书的租户 | 使用租户证书的设备不能连接，子设备不能登录，全部设备请求回 501。旧版只接受来源为 processor 的系统应答与来源为 command 的下行，会丢弃 device、command、ota、pki 的请求应答和 device 的通知，因此前面各项不能省略 |
| device | 关闭 `features.split_uplink` 与 `features.device_requests`，三个请求 durable 与 `device-ota` 排空。关闭 connector 的 `features.registration` 与 `features.sub_devices`。`features.jitp` 可以保持打开，关闭它会使全部使用租户证书的设备断线。停用含 `write_shadow` 的规则版本，处理使用 `reported_tags` 的分组 | 影子与文件清理暂停，设备请求、历史补传与打包回 501。子设备不能登录，动态注册停止，尚未绑定的租户证书首次连接被拒绝，已绑定的不受影响。旧版本软删除设备不扣减自动注册计数，重新升级后按下文重写 |
| command | 关闭 `features.jobs`，等待在途执行结束或强制取消，不得保留未结束的任务 | 不能创建任务。单设备指令不受影响 |
| ota | 关闭 `features.jobs`。首个版本没有可回退的上一版本，自身故障时前滚修复。为回退 iam 而需要停止它时，重新列入 `deferredWorkloads` | 升级停止 |
| pki | 先关闭 `features.jitp`，告知使用租户证书的租户 | `pki-request` 没有消费者，请求在 EVENTS 最多保留 24 小时。批量复核返回 `UNIMPLEMENTED`，平台证书的吊销仍由吊销列表生效 |
| alarm | 停用使用 `by_gateway` 的抑制策略 | 网关离线时子设备各自告警。旧版拒绝配额逼近（新增的八个范围）、注册异常与租户 CA 到期的信号，回退期间既不开警也不解除。重新升级后，仍未恢复的由后续样本重新开警，回退期间已恢复正常的由人工清除 |
| scheduler、notify | 关闭各自的 `purge.enabled` | 注销停在这两个参与方 |
| product | 先关闭 device、product 的 `purge.enabled` | 恢复使用部署配置的限额，需补回旧配置键。登记租户 CA 与创建升级包返回错误 |
| push | 无 | 任务进度的新种类不推送 |
| apigw | 先按下一行回退 iam。新版 iam 要求管理员完成第二步登录，旧 apigw 没有对应路由，包括平台管理员在内都无法登录。iam 不能回退时，apigw 只能前滚修复。`apigw.excludeBackends` 设为 `[ota]`，与镜像同一步 | 新接口返回 404 |
| iam-egress、iam | 先回退调用 `BatchGetTenantQuotas` 与 `ResolveResourceGrants` 的服务，其中 ota 按上文列入 `deferredWorkloads`。iam-egress 与 iam 在同一步处理，前者同样列入 `deferredWorkloads`。**存在 `deleting`、`purging`、`deleted` 状态的租户时不能回退，只能前滚。** 把 `audit.retention` 与 `login_log.retention` 各调大一个回滚期限，否则旧版本会不经归档删除过期分区 | 第二步登录失效，须恢复 [iam 设计](iam.md)第 14 节列出的补偿控制并限时重新升级。审计封口停止，恢复后按顺序补齐 |

**停止归档**：旧版 data-writer 不认识 `req.*`、`log`、`job`、`ota` 四种类型，收到一条就登记 `coverage_gap` 并停住该分区的来源证明，全部租户的周期规则随之受阻。关闭开关不会让未结束的任务停止归档，因为超时、取消与结束仍照常处理。按以下次序：

1. 关闭 `features.jobs`，等全部任务进入终态，或逐个 `CancelJob(force=true)`。`iot_command_job_jobs` 中未结束的状态归零。
2. 完成 processor 一行。`command-job`、`ota-report`、`ota-dom-command` 没有积压。
3. 确认 `iot_ota_occupied_modules` 为 0，`iot_mq_outbox_lag_seconds{svc=~"command|ota"}` 为 0。从此刻起到 data-writer 重新升级之前，不执行 `ota reconcile-device-version` 与 `command job republish`，它们会产生新的归档记录。
4. 记录 EVENTS 各分区的末尾序号，等 `data-writer-tdengine` 的确认位置越过，再回退 data-writer 与 data-api。

其他说明：

- **rule-eval 重新升级后**，租户 CA 到期由次日的样本补上。注册异常如果在回退期间已恢复正常，解除样本已经丢失，告警由人工清除。
- **device 重新升级后**，按 `create_source` 不是 `platform` 且未删除的实际行数重写 `device_product_usage`。它以产品为单位在一个事务内执行：锁定该产品的用量行，统计实际行数，写回，记录审计。由 OP-4 提供为 `device registration recount` 子命令，不手工执行 SQL。
- **关闭 `usage.sampling_enabled`** 后，已触发的配额逼近告警保持原状，由人工清除或等重新打开后解除。
- 第 8 步开始清理之后，只能停在当前游标，已删除的数据不能通过回退恢复。

### 5.6 首装

空环境中全部镜像为同一版本，没有存量数据，不需要分阶段值文件。在 [P3 首装流程](../ops/p3-upgrade.md#42-先配置访问层再部署应用)上增加以下内容：

1. **依赖**：11 个业务库连同清理账号一次建立。创建锁定桶与全部对象存储身份，下发 NATS、Valkey 与网络策略。准备第 3.5 节的密钥，至少一把 OTA 签名密钥。
2. **引导**：执行 11 个迁移，完成 iam 管理员与 pki 的 CA 引导。`writerBootstrap=true` 的首装子图包含 data-writer、scheduler、iam、iam-egress、product、device、pki 与产品脚本池。
3. **完整部署**：`deferredWorkloads`、`deferredIssuers` 与 `apigw.excludeBackends` 为空，以 `writerBootstrap=false` 升级，全部开关关闭。执行第 5.3 节第 5 步的 durable 核对。
4. **管理员**：平台管理员首次登录时改密并绑定验证器，保存恢复码，再建立第二名平台管理员。
5. **开关**：按第 5.4 节的次序逐项打开。没有存量租户与设备，因此不执行 `iam quota preserve`，也不需要重启 connector 补齐版本，`purge.device.max_active_batches` 直接使用默认值。
6. **放行**：第 1～6 项稳定后开放北向与设备入口，第 7、8 项的条件与升级相同。

本地 Compose 的空环境使用 `make env`、`make up`、`make smoke`。保留 P3 数据卷时，先按 `.env.example` 在 `.env` 中补齐新变量，再补建清理账号，因为初始化脚本只在空数据目录中自动执行。脚本从容器的环境变量读取口令，所以先用新的环境变量重建 `postgres` 容器，数据卷不变：

```bash
make env
dc=(docker compose --project-directory deploy/compose -f deploy/compose/docker-compose.yaml
  --env-file deploy/compose/.env --profile infra)
"${dc[@]}" up -d --wait postgres
"${dc[@]}" exec postgres /docker-entrypoint-initdb.d/10-iot-databases.sh
make up
make smoke
```

## 6. 备份与恢复

隔离旧集群、逐库恢复、来源与证明换代、按租户恢复派发的总流程沿用 [P3 部署设计第 8 节](p3-operations.md#8-备份恢复与证据)与 [P3 部署手册第 7.2 节](../ops/p3-upgrade.md#72-需要还原存储时)。本节只写 P4 增加的备份对象与修正动作。

### 6.1 增加的备份对象

| 对象 | 方式 | 丢失的后果 |
|---|---|---|
| `iot_ota` | 与其他业务库相同：基线加 WAL 归档 | 模块版本、占用与升级包登记丢失 |
| `iot-firmware`、`iot-files` | SeaweedFS 异地副本或快照 | 已登记的升级包、配置与设备文件无法下载。升级包可由用户重新上传 |
| `iot-archive/{t}/iam/`、`iot-audit-seal` | 复制到独立备份域，备份账号与业务账号分开 | 审计归档与封口清单丢失后，无法证明历史记录未被修改 |
| OTA 签名私钥、租户数据密钥的主密钥 | 离线保管，单独演练，不随业务备份打包 | 私钥丢失后只能用已内置在设备中的其他公钥继续升级 |
| `device_log`、`job_log`、`ota_log`、`usage` | 随 TDengine 备份 | 设备日志、任务流水与用量历史缺失，不影响控制链路 |

### 6.2 恢复到较早时间点后的修正

以下动作在放开流量之前执行，全部写审计。`T` 为备份时间点，`purge reopen` 的 `--since` 一律按[清理设计 §12.4](p4-purge.md#124-恢复备份之后)「`--since` 取值」确定，恢复多个存储时取最早的一个并减去时钟偏差余量。核对期间保持 `features.jobs`、`purge.enabled`、`features.tenant_purge`、`usage.sampling_enabled` 关闭。表中动作执行完后先打开 `purge.enabled`，确认重做的清理已开始、墓碑已生效，再放开流量。清理的 25 小时复查可以在恢复业务后继续。恢复过 iot_iam 时，`features.tenant_purge` 还要等下表列出的注销申请逐个核对完才能打开。

按 [ADR-0069](../adr/0069-purge-completion-evidence.md)，恢复任何参与方的库前都要隔离原删除执行器，核实后端旧删除请求已结束。备份可能缺失已发出的许可，不能靠重置任务或重启消除不确定性。完整回退顺序见[清理设计 §12.4](p4-purge.md#124-恢复备份之后)。

| 恢复的对象 | 恢复后的错误状态 | 修正 |
|---|---|---|
| **任一参与方的库、TDengine 或对象存储** | 已清除的设备、产品与租户数据重新出现 | 对 device、product、iam 分别执行 `<svc> purge reopen --since T --participant <服务>`。它把两类清理标记为重做：`T` 之后完成的，以及仍未完成的清理，只排除该服务在 `T` 之前已经完成当前轮的。没有回执的同样重做。data 重新写入墓碑，阻止旧数据再次写入 |
| **iot_device** | ① `T` 之后的删除丢失，设备重新出现。② 影子 `version` 变小，设备会丢弃版本不大于本地的 `control`，期望值再也送不到。③ `T` 之后注册的设备与新密钥丢失，这些设备不能连接。④ 子设备归属回退 | ① 按 iam 审计中 `T` 之后的 `DeleteDevice` 重新删除。② 逐租户、分批执行 `UPDATE device_shadow SET version = version + 1000000`。③ 使用密钥的设备按 `audit.device.device.registered` 列出，通知租户在平台重置密钥或重新注册。使用租户证书的按 `audit.pki.certificate.bound` 列出 `T` 之后绑定、签发者为租户 CA 且设备行已不存在的证书，不论设备由 JITP 还是由平台创建：pki 中仍有指向旧设备 ID 的绑定，设备每次重连都会被拒绝。其中 `T` 之后没有 `audit.device.device.deleted` 的，放开流量前用 pki 的清理账号按主键删除未吊销的证书行，方法同[设备凭据](p4-credentials.md)第 11.3 节保留期的第 2、3 步，设备重连时重新执行 JITP。需要保留部门与标签的，由租户先重建同名设备，证书会绑定到它。`T` 之后已被删除的设备保留证书行，不能借此再次自动注册。已吊销的行保留。平台签发的证书由租户重建设备后重新签发。④ 网关重连后按 `topo/get` 核对，由租户补挂载 |
| **iot_product** | `T` 之后的删除丢失 | 按审计中的 `DeleteProduct` 重新删除 |
| **iot_ota** | ① 模块行 `revision` 小于 device 已应用的值，新的版本变化被忽略。② `T` 之后结束的任务仍占用模块，对这些设备的新升级一直被推迟，执行停在 `QUEUED`，占用释放后自动放行，不需要重建任务 | ① 执行手册 `restore-revision.md`：分批、逐租户 `UPDATE ota_device_module SET revision = revision + 1000000`。② ota 启动后执行 `command job republish --since T`，按当前 `revision` 重新发布任务状态，ota 据此释放占用。核对完成后，在没有批量任务放行时对受影响租户执行 `ota reconcile-device-version`，或先把 `jobs.platform_rate_per_minute` 调低到 1200：该命令约占 0.09 MiB/s，与批量任务共用 0.14 MiB/s 的归档预算 |
| **iot_command** | ① 已下发的执行回到未下发状态，继续放行会重复下发。② 任务 `revision` 小于 ota 已应用的值，结束事件被忽略，占用不释放 | ① 保持 `features.jobs` 关闭，按 `job_log` 与审计列出 `T` 之后有过动作的任务，全部 `CancelJob(force=true)`，由租户按剩余设备重建。无法核对时按有动作处理。② 先执行 `UPDATE job SET revision = revision + 1000000`，再取消 |
| **iot_pki** | 吊销记录、吊销列表编号、`T` 之后轮换与绑定的证书丢失 | 按 [pki 设计第 11.2 节](pki.md#112-数据回退后的恢复)停止 pki 后补写吊销，并补写 `revoke_reason`。租户证书在 `T` 之后被吊销，或它的设备在 `T` 之后被删除，而库中已没有该证书的行时，按审计中的签发者与序列号写入 `tenant_ca_revoked_serial`，否则它会被当作未绑定的证书，经 JITP 重新绑定并放行。签发它的 CA 也在 `T` 之后登记的，等租户重新登记后按新的 CA 写入。写入的证书抽样核对，`AuthorizeCertificateProvisioning` 应返回 `PKI_CERTIFICATE_REVOKED`。按 `audit.pki.tenant_ca.*` 重做停用、移除产品与删除。通知租户重新导入吊销列表。丢失的新证书由设备重新申请，旧证书已过期的设备由平台重新签发 |
| **iot_iam** | ① 注销进度回退：已清除的租户回到停用或冷静期，`T` 之后撤回的注销重新出现，到期后会清除正在营业的租户。② 封口与已锁定的清单不一致，停止推进。③ 套餐、覆盖值、授权、任免与 TOTP 绑定回退 | ① 执行 `iam purge reconcile`。有清除证明的租户按证明重新清理。仍处于 `deleting` 且没有证明的租户全部列出，`purge_time` 改为 max(原值, 现在 + `purge.tenant.grace_period`)，再逐个与租户及 Loki 中的审计记录核对，重新撤回或保留。`T` 之后开始清除而尚未完成的租户不在它的输出中，在打开 `purge.enabled` 之前按[清理与注销第 12.4 节](p4-purge.md#124-恢复备份之后)查出名单并停用，登记为不得启用。`features.tenant_purge` 打开后立即对它们重新申请注销，开关关闭时接口会拒绝。② 以锁定的清单为准，核对差异后 `iam audit acknowledge --from --to`，再对受影响区间执行 `iam audit verify`。③ 按审计逐项重做，三员任免与停用优先。重置 `T` 之后更换过验证器的用户。随后滚动重启 device 与 push，使它们丢弃版本更高的授权缓存 |
| **iot_data** | 用量结算进度、墓碑和写入进程登记可能回退 | 重新采样补写用量。计数键已过期的日总量无法补齐，按告警手册登记。按 [ADR-0069](../adr/0069-purge-completion-evidence.md)，先隔离恢复前全部可写实例并确认存储侧旧请求已结束，按[清理设计 §6.1](p4-purge.md) 重建登记与墓碑，重新核对排空证据。禁止复用备份中的确认 |
| **Valkey** | 注册 nonce、登录挑战、限速、当日计数与连接名额丢失 | 不需要修正。计数在 20 秒内由写者写回，进行到第二步的登录重新开始。已使用的注册签名在有效窗口内可以被重放一次，仍受同一设备的注册规则约束 |
| **iot-files、iot-firmware** | 行存在而对象缺失 | 列出缺失对象，升级包标记后由用户重新上传，配置重新创建版本，设备文件登记为丢失 |

`version`、`revision` 的抬高必须在对应服务启动前执行，并一次覆盖全部租户。增量 1000000 远大于一次恢复窗口内的变化次数。多次恢复时每次都要重新抬高。

### 6.3 锁定桶

- 对象锁只能在建桶时启用，恢复也必须写入一个新建并启用对象锁的桶，不能写入普通桶后再转换。
- 复制到新桶后，对象的到期日按新桶的默认天数重新计算，只会更晚。桶名改变时，用 iam 的部署配置指向新桶，旧桶保留到全部对象到期。
- 复制完成后，对最早一份清单到当前的全部范围执行 `iam audit verify`，再与 Loki 中 `manifest_sha256` 的记录抽样比对。两处一致后才恢复封口。
- 按版本复制。同一对象在源桶有多个版本或删除标记时先停止，按 `IotIamAuditTampered` 处置。

### 6.4 备份保留期与清除证明

清除证明中的 `backupsUntil` 等于「完成时刻 + `purge.tenant.backup_retention`」。iam 无法核实备份系统，因此这个值由运维保证：

1. `backup_retention` 取以下各项的最大值：PostgreSQL 基线与 WAL、TDengine 快照、SeaweedFS 异地副本、JetStream 备份、人工导出的临时备份。锁定桶只含摘要，不计入。
2. 它不得大于 `purge.run_retention`（默认 90 天），否则备份恢复时已没有可供重做的清理记录。备份保留超过 90 天时，先在全部服务调大 `run_retention`。
3. 延长任何一种备份的保留期之前先调大配置。已经签发的证明不会改变，因此证明所写日期之前生成的旧备份仍须按原日期删除。
4. 每月抽查一次：取一份 `backupsUntil` 已过的证明，确认所有备份介质中没有早于该日期的副本。

## 7. 观测

下表汇总全部新增项。阈值、标签与公式以所链接的专题为准。

### 7.1 指标

| 专题 | 指标 |
|---|---|
| [网关](p4-gateway.md#13-监控告警)，8 个 | `iot_connector_sub_sessions`、`iot_connector_sub_logins_total`、`iot_connector_sub_logouts_total`、`iot_connector_combine_duration_seconds`、`iot_connector_combine_rejected_total`、`iot_device_topology_changes_total`、`iot_device_notices_total`、`iot_device_notice_oldest_due_seconds` |
| [设备凭据](p4-credentials.md#19-监控告警与-slo)，17 个 | `iot_device_registrations_total`、`iot_device_registration_duration_seconds`、`iot_device_registration_anomalies_total`、`iot_connector_registrations_total`、`iot_connector_registration_connections`、`iot_connector_jitp_total`、`iot_connector_jitp_duration_seconds`、`iot_connector_client_certificate_rejections_total`、`iot_connector_trusted_tenant_cas`、`iot_connector_tenant_ca_sync_timestamp_seconds`、`iot_connector_certificate_recheck_timestamp_seconds`、`iot_pki_renewals_total`、`iot_pki_renewal_duration_seconds`、`iot_pki_certificates_overdue_retirement`、`iot_pki_sweep_timestamp_seconds`、`iot_pki_tenant_cas`、`iot_pki_quota_rejections_total` |
| [设备数据与文件](p4-device-ops.md#14-监控告警)，8 个 | `iot_device_requests_total`、`iot_device_request_duration_seconds`、`iot_device_request_replies_total`、`iot_device_shadow_writes_total`、`iot_device_shadow_document_bytes`、`iot_device_files_total`、`iot_device_file_cleanup_overdue_seconds`、`iot_device_file_chunk_bytes_total` |
| [Jobs](p4-jobs.md#14-监控告警)，11 个，前缀 `iot_command_job_` | `jobs`、`releases_total`、`execution_results_total`、`release_delay_seconds`、`trip_delay_seconds`、`wakeups_total`、`paused_total`、`resolve_rows_total`、`lease_recoveries_total`、`loop_errors_total`、`loop_last_success_timestamp_seconds` |
| [OTA](ota.md#15-监控告警)，17 个，前缀 `iot_ota_` | `module_events_total`、`settlements_total`、`version_regressions_total`、`prepare_items_total`、`occupied_modules`、`reports_total`、`report_oldest_seconds`、`query_sli_total`、`package_checks_total`、`package_check_duration_seconds`、`firmware_requests_total`、`firmware_bytes_total`、`firmware_throttled_total`、`firmware_cache_requests_total`、`signing_unavailable_total`、`quota_rejections_total`、`internal_calls_total` |
| [IAM](p4-iam.md#13-监控告警)，18 个 | `iot_iam_mfa_verifications_total`、`iot_iam_mfa_challenges_total`、`iot_iam_mfa_enforced`、`iot_iam_external_logins_total`、`iot_iam_egress_requests_total`、`iot_iam_egress_request_duration_seconds`、`iot_iam_directory_sync_total`、`iot_iam_directory_users_disabled_total`、`iot_iam_identity_role_sync_skipped_total`、`iot_iam_separation_rejections_total`、`iot_iam_resource_grant_resolves_total`、`iot_device_resource_grants_ignored_total`、`iot_iam_log_seal_last_window_timestamp_seconds`、`iot_iam_log_seal_verifications_total`、`iot_iam_log_archive_total`、`iot_iam_leader_task_last_success_timestamp_seconds`、`iot_audit_failures_recorded_total`、`iot_audit_failures_dropped_total` |
| [配额与计量](p4-quota.md#19-监控告警)，13 个 | `iot_iamclient_quota_lookups_total`、`iot_<svc>_quota_rejections_total`（各执行方一个，计为一项）、`iot_connector_quota_acquires_total`、`iot_connector_quota_duration_seconds`、`iot_processor_quota_decisions_total`、`iot_processor_quota_flushes_total`、`iot_processor_quota_flush_age_seconds`、`iot_data_usage_round_duration_seconds`、`iot_data_usage_last_round_timestamp_seconds`、`iot_data_usage_source_failures_total`、`iot_data_usage_unsettled_days_total`、`iot_data_usage_settled_timestamp_seconds`、`iot_data_quota_samples_total` |
| [清理与注销](p4-purge.md#17-监控告警)，16 个 | `iot_purge_runs`、`iot_purge_oldest_run_seconds`、`iot_purge_oldest_receipt_seconds`、`iot_purge_completed_total`、`iot_purge_jobs`、`iot_purge_blocked`、`iot_purge_deleted_total`、`iot_purge_step_duration_seconds`、`iot_purge_unverified_total`、`iot_device_purge_pending`、`iot_product_purge_pending`、`iot_data_tombstones`、`iot_data_tombstone_refresh_timestamp_seconds`、`iot_data_tombstone_skipped_total`、`iot_iam_tenant_deletions`、`iot_iam_tenant_purge_due_timestamp_seconds` |
| [数据面](p4-dataplane.md#15-监控告警)，12 个 | `iot_processor_requests_total`、`iot_processor_split_messages_total`、`iot_processor_split_units_total`、`iot_processor_split_degraded_total`、`iot_processor_limit_degraded_total`、`iot_processor_subdevice_cache_requests_total`、`iot_processor_device_logs_total`、`iot_processor_ntp_total`、`iot_processor_render_items_total`、`iot_data_writer_unproven_failures_total`、`iot_data_writer_points_expired_total`、`iot_data_message_replay_messages_total` |

限速统一使用既有 `iot_ratelimit_requests_total{limiter,result}`。指标标签都不含租户、设备、产品与任务标识，需要定位租户时查日志或审计。

### 7.2 告警

共 74 条：专题定义 64 条，另有 10 条错误预算告警见第 7.3 节。级别为 critical 的加粗，其余为 warning，注明 info 的除外。除注明路由外送平台值班。

| 服务目录 | 告警 |
|---|---|
| `connector` | `IotConnectorSessionsNearLimit`、`IotConnectorSubLoginFailureBurst`、**`IotConnectorSubLoginUnavailable`**、`IotConnectorJitpFailures`、`IotConnectorTenantCaTrustStale`、**`IotConnectorCertificateRecheckStale`**、`IotConnectorQuotaCheckFailing` |
| `device` | `IotDeviceNoticeBacklog`、`IotDeviceRegistrationSurge`、`IotDeviceRegistrationRepeatBurst`、**`IotDeviceRegistrationUnavailable`**、**`IotDeviceRequestLatencyBudgetBurn`**（另有 warning 级）、`IotDeviceShadowLagHigh`、`IotDeviceRequestLagHigh`、`IotDeviceFileLagHigh`、`IotDeviceObjectStoreFailing`、`IotDeviceFileCleanupStalled`、`IotDeviceFileMismatchSpike`（info） |
| `pki` | `IotPkiRenewalFailures`、`IotPkiRetireBacklog`、`IotPkiSweepStale` |
| `command` | **`IotCommandJobLoopStalled`**、`IotCommandJobReleaseFailing`、`IotCommandJobWakeupMissed`、`IotCommandJobLeaseRecoverySpike` |
| `ota` | **`IotOtaReportStalled`**、**`IotOtaDeadLetter`**、**`IotOtaOutboxStalled`**、**`IotOtaSigningUnavailable`**、`IotOtaPackageCheckMismatch`、`IotOtaFirmwareThrottled`、`IotOtaFirmwareStorageErrors`、`IotOtaInternalCallsDenied`、**`IotOtaAvailabilityBudgetBurn`**（另有 warning 级）、**`IotOtaQueryLatencyBudgetBurn`**（另有 warning 级） |
| `iam` | **`IotIamAuditTampered`**（安全值班）、**`IotIamAuditSealUnprotected`**、`IotIamAuditSealStalled`、`IotIamLogArchiveFailing`、**`IotIamMfaNotEnforced`**、`IotIamMfaFailureSpike`（安全值班）、`IotIamExternalLoginFailing`、`IotIamDirectorySyncHalted`、`IotIamLeaderTaskStalled`、`IotAuditFailuresDropped`、`IotQuotaLimitUnknown` |
| `processor` | `IotProcessorDeviceReportsDropped`、`IotProcessorSubDeviceResolveFailing`、`IotProcessorLimitDegraded`、`IotProcessorSplitLimited`、`IotProcessorQuotaFlushStale` |
| `data` | `IotDataLogWriteFailed`、`IotDataMessageReplayFailed`、`IotDataUsageSampleStale`、**`IotDataUsageDayUnsettled`** |
| `purge` | `IotPurgeParticipantSilent`、`IotPurgeBlocked`、`IotPurgeOverdue`、**`IotTenantPurgeStuck`**、`IotPurgeUnverifiedRequest`（安全值班）、`IotProductPurgeSuspended`、`IotTenantPurgeImminent`（info）、`IotDataTombstoneStale`、`IotDevicePurgeBacklog` |

- 规则写入同名服务的 `*.rules.yaml`，`ota.rules.yaml` 与 `purge.rules.yaml` 为新文件。每条告警在 `docs/ops/runbooks/<服务目录>/` 有一份手册，文件名为告警名的小写短横线形式。`IotQuotaLimitUnknown` 与 `IotAuditFailuresDropped` 由多个服务产生，手册放在 `iam`。
- 既有 `IotProductTslStorageQuotaHit` 的处置由「提高部署配置」改为「调整租户覆盖值」。新增消费者的积压、死信与租约由既有通用规则覆盖，`mq.rules.yaml` 的服务名单增加 `ota`。
- 开关关闭时相应指标没有样本。规则不用 `absent()` 判断这些指标，避免关闭功能就触发告警。

### 7.3 SLO

窗口均为 30 天。错误预算告警的名称以本表为准，两级窗口与既有 SLO 相同，每条告警各有一份手册。

| 规格文件 | SLO | 目标 | 错误预算告警 |
|---|---|---|---|
| `connector.yaml` | 子设备登录结果不是 `unavailable` | 99.9% | `IotConnectorSubLoginAvailabilityBudgetBurn` |
| `connector.yaml` | `combine/batch_login` 5 秒内应答 | 99% | `IotConnectorSubLoginLatencyBudgetBurn` |
| `connector.yaml` | JITP 3 秒内完成 | 99% | `IotConnectorJitpLatencyBudgetBurn` |
| `device.yaml` | 注册可用性，不计 4xx 与限速 | 99.9% | `IotDeviceRegistrationAvailabilityBudgetBurn` |
| `device.yaml` | 设备请求 2 秒内应答 | 99% | `IotDeviceRequestLatencyBudgetBurn` |
| `pki.yaml` | 证书轮换 10 秒内应答 | 99% | `IotPkiRenewalLatencyBudgetBurn` |
| `command.yaml` | 任务放行延迟不超过 5 秒 | 99% | `IotCommandJobReleaseLatencyBudgetBurn` |
| `command.yaml` | 熔断延迟不超过 3 秒 | 99.9% | `IotCommandJobTripLatencyBudgetBurn` |
| `ota.yaml`（新） | 北向可用性 | 99.9% | `IotOtaAvailabilityBudgetBurn` |
| `ota.yaml` | 升级查询 3 秒内应答 | 99% | `IotOtaQueryLatencyBudgetBurn` |
| `iam.yaml` | 封口窗口结束后 1 小时内完成 | 99% | `IotIamAuditSealTimelinessBudgetBurn` |
| `data.yaml` | 用量采样在边界后 5 分钟内完成 | 99% | `IotDataUsageSampleTimelinessBudgetBurn` |
| `purge.yaml`（新） | 设备批次 5 天内完成清理 | 99% | `IotPurgeTimelinessBudgetBurn` |

沿用既有 SLO、只扩大范围的有四处：device 与 iam 的北向可用性纳入新方法，processor 的处理时延纳入请求与拆分，data-api 的可用性与查询时延纳入流水、用量与统计。限额变更 5 秒内生效由验收测量，不设在线 SLO。

### 7.4 看板

| 看板 | 改动 |
|---|---|
| `iot-ota.json`（新） | 任务结果、准备与跳过原因、回报积压、分片下载、签名与核对 |
| `iot-purge.json`（新） | 进行中的清理与阶段、按参与方的回执时长、删除速率、墓碑、冷静期到期分布 |
| `iot-connector.json` | 子设备会话与登录、注册与 JITP、信任集合、连接配额 |
| `iot-device.json` | 设备请求、影子、文件与配置、拓扑与通知、注册 |
| `iot-pki.json` | 轮换、退役、租户 CA |
| `iot-iam.json` | 多因素与外部登录、审计完整性 |
| `iot-command.json` | 任务状态、放行与结果、唤醒来源、租约恢复 |
| `iot-processor.json` | 设备请求、拆分与限速、日配额刷新 |
| `iot-data.json` | 日志与流水、重算任务、用量采样、统计查询 |
| `iot-product.json` | 引用旧配额配置名的面板改为租户限额 |

### 7.5 操作手册

| 目录 | 手册 | 任务 |
|---|---|---|
| `docs/ops/` | `p4-upgrade.md`：第 5 节的正式版本 | OP-6 |
| `runbooks/pki/` | `tenant-ca-compromise.md`，更新 `pki-data-rollback.md` | CR-14 |
| `runbooks/device/` | `registration-batch-activation.md`、`product-config-rollout.md`、`shadow-restore.md` | CR-14、DO-15、OP-6 |
| `runbooks/ota/` | `signing-key-rotation.md`、`signing-key-compromise.md`、`restore-revision.md` | OT-15 |
| `runbooks/iam/` | `mfa-reset.md`、`identity-provider-onboarding.md`、`officer-appointment.md`、`audit-verify.md`、`tenant-quota-change.md`，更新 `key-rotation.md`、`platform-admin-review.md`、`iot-iam-platform-admin-login.md` | IA-20、QT-3 |
| `runbooks/command/` | `job-emergency-stop.md`、`restore-jobs.md` | OP-6 |

操作手册共 14 份，不含升级手册与告警手册。每份在预发布环境按步骤执行一次，记录执行人与日期后才算完成。

## 8. 故障处置速查

先看是否刚做过发布或开关变更，是则先关闭最近打开的开关。EVENTS 的剩余写满时间在所有处置中优先：`IotDataEventsBufferLow`（低于 30 分钟）触发时先减少流入，再查原因。

| 现象 | 先查 | 处置 | 手册 |
|---|---|---|---|
| EVENTS 某分区持续上涨 | `iot_mq_stream_buffer_seconds`，哪个 durable 积压，包括新增的八个 | 属主可在 30 分钟内恢复时等待。否则关闭 `features.device_requests`，恢复后重开。不得删除 durable，也不得清流 | 对应服务的积压告警 |
| 设备请求全部超时，EVENTS 正常 | 属主服务的数据库等待与错误码 `6300` 占比 | 属主数据库故障时请求会自然过期，恢复后设备重试，无需补发 | `IotDeviceRequestLagHigh` |
| 全部网关子设备登录失败 | `iot_connector_sub_logins_total{result="unavailable"}`，device 的内部方法 | device 恢复后网关自动重试。`signature`、`not_attached` 占比高时多为个别网关配置错误，查日志定位 | `IotConnectorSubLoginUnavailable`、`IotConnectorSubLoginFailureBurst` |
| 历史补传、打包被拒绝 | `iot_ratelimit_requests_total{limiter=~"history\|pack"}`，device 的子设备解析 | 限速属正常保护，设备会重试。解析失败时恢复 device，不关闭开关 | `IotProcessorSplitLimited`、`IotProcessorSubDeviceResolveFailing` |
| 升级任务大量超时 | 版本上报是否被丢弃，对象存储与下载缓存 | 先 `PauseJob`。确认丢弃后按第 5.4 节等额度恢复，对仍在进行中的设备断开会话使其重报 | `IotProcessorDeviceReportsDropped`、`IotOtaReportStalled` |
| 任务不再放行 | 选主 `jobs.command`，任务的暂停原因 | 循环停滞时重启持有租约的副本。授权失效、升级包不可用由租户处理 | `IotCommandJobLoopStalled`、`IotCommandJobReleaseFailing` |
| 升级包不能下发 | `iot_ota_signing_unavailable_total`，升级包的 `sign_key_id` | 配置中缺少该 kid 时补回公钥。属于泄露处置时保持移除 | `IotOtaSigningUnavailable` |
| 影子期望值未送达 | `iot_device_notice_oldest_due_seconds`，设备是否订阅 | Valkey 或 NATS 恢复后派发器自动补发。未订阅的设备在上线后主动读取 | `IotDeviceNoticeBacklog` |
| 使用租户证书的设备不能连接 | 每副本信任集合的更新时间与数量，CA 的状态与产品 | 某个副本陈旧时重启该副本。CA 被停用只影响新绑定 | `IotConnectorTenantCaTrustStale` |
| 证书吊销后仍在线 | 证书复核的最近完成时间，pki 可用性 | 恢复 pki。紧急时用 `DisconnectDeviceSession` 断开单台设备 | `IotConnectorCertificateRecheckStale` |
| 全部管理员不能登录 | Valkey、iam 日志中的第二步结果、节点时钟 | Valkey 恢复前不降级。时钟偏差超过 30 秒先校时。验证器丢失时用恢复码，再不行执行 `iam user reset-mfa` | `IotIamMfaFailureSpike`、`mfa-reset.md` |
| 企业登录失败 | `iot_iam_egress_requests_total` 的 `stage` | 网络策略与 `egress.private_targets` 是否都包含该网段。身份源故障时本地账号不受影响 | `IotIamExternalLoginFailing` |
| 目录核对停止 | 日志中的待禁用人数 | 一轮超过 10% 时不执行。确认身份源查询正确后由管理员处理，不调高阈值 | `IotIamDirectorySyncHalted` |
| 审计封口停止或报不一致 | 是否刚做过数据库恢复，锁定桶是否可写 | 刚恢复过按第 6.2 节。没有恢复而不一致时按安全事件处理，保全数据库、桶与日志，不执行 `acknowledge` | `IotIamAuditTampered`、`IotIamAuditSealStalled` |
| 租户报告被限流而用量不高 | Valkey 中该租户的计数键，限额是否回退 | 按第 9.6 节调整。计数异常时删除对应键，写者写回自己的累计 | `IotQuotaLimitUnknown`、`tenant-quota-change.md` |
| 用量曲线缺数据 | 采样选主 `usage-sample.data`，某个提供方的失败数 | 恢复提供方，已错过的瞬时值不补。前一日总量未结算须在计数键过期前处理 | `IotDataUsageSampleStale`、`IotDataUsageDayUnsettled` |
| 清理长期不完成 | `iot_purge_blocked` 的原因，参与方回执时间 | `SINK_ROUTE_CONFIGURED` 见第 9.5 节。`RESIDUE_RECURRING` 排查写入来源与零删除证据后再 `iam purge resume --id`。按[清理设计 §5.3、§6.1、§18](p4-purge.md) 核实 `DELETE_NOT_DRAINED` 的旧删除请求已结束，核对 `WRITER_NOT_DRAINED` 对应进程和后端在途写，禁止凭心跳超时移除登记 | `IotPurgeBlocked`、`IotTenantPurgeStuck` |
| 出现核实不通过的清理请求 | 请求来源与编排方记录 | 按安全事件调查 NATS 账号。参与方已拒绝执行，数据不受影响 | `IotPurgeUnverifiedRequest` |
| 清理期间写入变慢 | TDengine 写入时延与删表速率 | 调低 `purge.data.drop_rate`，必要时 `purge.enabled=false` | `IotPurgeOverdue` |
| `coverage_gap` 新增行 | data-writer 是否混有旧版本，事件类型 | 停止扩大开关范围，按 P3 的缺口流程登记，不手工改写进度 | [P3 部署设计第 7.6 节](p3-operations.md#76-上行处理计划和回执) |

## 9. 日常运维与应急操作

### 9.1 OTA 签名密钥

**计划轮换**，跨度取决于设备固件的更新周期，通常数月：

1. `iotctl jwt keypair --dir <受控目录> --kid <新 kid>` 生成密钥对，私钥 `<新 kid>.key` 存入机密库后从目录中删除。配置中只加入 `signing.keys.<新 kid>.public_key`，重启 ota。`ListOtaSigningKeys` 显示为 `PUBLISHED`。
2. 发布内置新公钥的固件，仍用旧密钥签名。按模块版本统计覆盖率。
3. 覆盖率达到要求后加入新私钥，把 `signing.active` 切到新 kid，重启 ota。创建一个验证任务，确认设备验签通过。
4. 只信任旧公钥的设备全部迁移后，移除旧私钥，保留旧公钥，使已签名的升级包仍可下发。

**私钥泄露**，发现后立即执行：

1. 暂停全部升级任务，或直接关闭 `features.jobs`。
2. 在同一次配置变更中移除该 kid 的私钥**和公钥**，并把 `signing.active` 切到另一把设备已内置的密钥，重启 ota。此后用泄露密钥签名的升级包都不再下发，包括重试与重新通知。
3. 通知租户用新的当前密钥重新创建升级包。
4. 核对审计中该密钥启用期间创建的全部升级包，逐个确认来源。已从平台之外流出的恶意固件，设备会认为签名有效，须由租户阻断其他分发渠道。
5. 只内置了泄露公钥的设备无法远程修复，列出清单由租户现场处理。因此设备固件从第一版起至少内置两个公钥。

### 9.2 租户 CA 私钥泄露

停用 CA 只阻止新的绑定，不影响已绑定的证书。泄露时按下列次序处理：

1. **立即停用**该 CA，阻止攻击者用伪造的证书注册新设备。pki 从提交起拒绝新的绑定，各 connector 副本随后更新，丢失广播时最迟 5 分 30 秒。
2. 查 `audit.pki.certificate.bound`，列出可疑时间段内绑定的证书、设备与来源 IP，由租户确认哪些不是自己的。
3. 只有少数可疑证书时，逐张吊销，或由租户用该 CA 签发吊销列表并导入，1 分钟内断开连接。禁用误建的设备。
4. 无法区分真伪而需要立即断开时，从 CA 移除受影响的产品：这些产品的证书不能握手，已有会话在一个复核周期内断开。误操作时重新加入产品即可恢复。
5. 确认全部证书都不再可信后**删除 CA**：证书逐张吊销并断开，不可恢复。先确认设备有其他认证方式或能更换证书，否则会永久离线。
6. 租户登记新 CA，设备换发证书后恢复。人工吊销一张旧证书不会连带吊销它轮换产生的后继，须分别处理。

### 9.3 产线集中激活

单个出口 IP 的注册默认每分钟 5 次，一条产线数百台设备共用一个出口时会被限速。

1. 激活前一个工作日确认：产品已开启动态注册，`auto_registered_devices_per_product` 与 `devices_per_tenant` 有余量，单产品每秒 10 次的上限满足节拍。
2. 更新 device 的 `registration.per_ip`，按「每分钟台数 × 1.5」取值，不超过每分钟 6000 次，重启生效，登记恢复时间。该值对全部出口生效，因此期间关注 `IotDeviceRegistrationSurge`。
3. 激活结束后恢复默认值，核对注册数量与来源 IP。`IotDeviceRegistrationRepeatBurst` 触发时检查产线是否重复烧录同一设备名。

关闭 `features.jitp` 之前，查出仍有已绑定租户证书设备的租户，提前通知。关闭后这些设备在下次重连时被拒绝，重新打开并完成信任集合加载后恢复。

### 9.4 批量任务失控

目标选错、固件有缺陷或下发速率压垮依赖时，按影响范围选择：

| 情况 | 操作 | 效果 |
|---|---|---|
| 单个任务，需要判断 | `PauseJob` | 停止展开、新增放行与重试。已占用模块的设备即使没收到通知，仍可能通过 `firmware/get` 取得升级参数，结果照常汇入 |
| 单个任务，确定错误 | `CancelJob(force=true)` | 同时取消进行中的执行。ota 观察到结束前仍可能应答查询，已发出的参数不能撤回，设备可能继续烧写 |
| 多个租户，或暂停接口不可用 | command 的 `features.jobs` 设为 `false` 并重启 | 拒绝创建，全部任务停止放行。超时、取消与结束照常处理 |
| 有缺陷的固件已开始下载 | 在上述之外，在对象存储公开入口或下载缓存上阻断该对象的路径 | 未下载完的设备失败并保留旧版本。对象恢复访问前不要重试任务 |

- 不要用关闭 `features.device_requests` 停止升级。它会丢弃版本上报，已经升级成功的设备会被判为超时。
- 停止之后按执行明细和模块占用核对影响范围。保留阶段编号的设备均须纳入，包括准备结果未知或已取消的设备。再结合设备版本决定修复包的目标范围。
- 需要回滚到旧版本时，先暂停或普通取消原任务，等在途执行全部结束后再创建回滚任务。强制取消会提前释放占用，仍在下载的设备当前版本还是旧版本，回滚任务会把它们记为已是目标版本，之后它们却可能切换到有缺陷的版本。已经强制取消的，等原单次时限过去后，按 `firmware_version` 检索仍在运行缺陷版本的设备，再对它们创建回滚任务。
- 平台放行总速率由 `jobs.platform_rate_per_minute` 控制，默认每分钟 3600 台，由全部任务共用。依赖过载时可临时调低，不需要停止全部任务。调高会超出 EVENTS 的归档预算，须先重算[契约第 11 节](p4-contracts.md#11-events-预算)。

### 9.5 租户注销

**误操作撤回**：冷静期（默认 30 天）内由平台管理员调用 `UndeleteTenant`，租户回到停用状态，再单独启用。冷静期结束、状态转为 `purging` 之后不能撤回。清除刚开始就发现有误时，立即关闭**全部参与方**的 `purge.enabled`，停止后续批次。只关闭 iam 不会停止参与方已经接手的任务。开关不能撤回在途删除。已删除的内容只能从备份中取回，由所有者决定。恢复备份前须按第 6.2 节隔离旧执行器，核清已发许可对应的后端请求。

**从转发组移出租户**：rule 发现配置中仍有该租户时会停止清理，并上报 `SINK_ROUTE_CONFIGURED`。`IotTenantPurgeImminent` 在到期前 72 小时触发，此时执行：

1. 确认该租户已停用，没有新的转发。核对所在组的 `rule-sink-<组>` 中没有该租户未发、未确认与结果未知的投递，有则先按 [P3 部署设计第 6.4 节](p3-operations.md#64-调组和回退)排空或隔离。
2. 准备移除该租户的部署值与配置，先不下发：`sink.groups.<组>.tenants`、`rollout.internal`、`rollout.external`、`subscriptions.tenants`，以及 rule-eval 与 `rule-sink-<组>` 的 ConfigMap 中 `sink` 段的租户清单，二者必须与部署值一致。
3. 缩小流的 subject。`iotctl nats init` 按设计拒绝移除已有的 subject，因此用 iotctl 账号直接编辑流。先确认流中没有该租户的消息，再只保留其余租户。`$group` 为组名，`$tenant32` 与 `<id32>` 为去掉连字符的租户 ID：

   ```bash
   nats stream subjects "SINK_$group" "sink.$tenant32.>"   # 应输出 No subjects found
   nats stream edit "SINK_$group" --subjects "sink.<id32>.>,sink.<id32>.>" --force
   ```

   从 iotctl 的 `p3.sink_groups` 删除该租户，执行 `iotctl --config "$config" nats status --replicas 3` 核对，再同步 NATS 账号的发布与订阅授权。流与消费者的创建时间不变，不影响已登记的部署身份。
4. 紧接着下发第 2 步准备的 ConfigMap 与部署值，执行 `helm upgrade`，逐副本确认新配置。`rule-sink` 启动时要求流的 subject 与配置完全一致，因此第 3、4 步之间不要重启该组。
5. 它是组内最后一个租户时，不能留下空的租户清单或空的 subject。改为从部署值中删除整个组，确认 `rule-sink-<组>` 已停止后，用 iotctl 账号删除 `SINK_<组>` 流，再从 `p3.sink_groups` 删除该组并核对状态。组名登记在部署身份中，之后不能再次使用。
6. 清理自动恢复，核对该租户的 rule 回执转为 `completed`。

**完成后**：冷静期结束后，清除约需 26～28 小时，其中业务库删除约 10～35 分钟（最大的表 1000 万行），其余主要是 25 小时复查与第二轮核对，推算过程见[清理与注销第 14 节](p4-purge.md#14-容量)。保存证明中的 `backupsUntil` 到备份系统的到期清单，按第 6.4 节执行删除。

### 9.6 配额临时调整

1. 按[调整租户限额与存储档位](../ops/runbooks/iam/tenant-quota-change.md)核对当前用量与配额键。QT-8 和 QT-10 交付后可用 `ListTenantUsage` 核查超额租户。区分真实增长与计数异常，后者按第 8 节处理。
2. 调用 `PATCH /api/v1/tenants/{id}?updateMask=quotaOverrides`。该字段整体替换，先读出现有覆盖值，合并后携带最新 `If-Match` 提交。变更单中写明原因与到期日。
3. 正常情况下约 5 秒后复核已接入执行方。广播丢失时默认缓存最长 5.5 分钟过期，下一次成功回源后生效。
4. 平台总容量不随单租户限额变化。调高 `online_connections_per_tenant` 或 `uplink_messages_per_day` 前，先按第 4 节核对接入节点数与 EVENTS 余量。
5. 到期后恢复。平台没有自动到期的覆盖值，由发起人登记日历提醒，每月复核全部覆盖值。

### 9.7 死信

死信保留 14 天。先按服务手册消除根因，再决定是否重放。重放由 data-api 执行，禁止的类型会被拒绝。

| 类别 | 消费者 | 处理 |
|---|---|---|
| 可以重放 | `device-shadow`、`device-request`、`device-ota`、`pki-request`、`command-job`、`ota-report`、`ota-dom-command` | 根因消除后重放。超过 30 秒的设备请求只提交状态、不再应答。`sub/register` 例外，超过 30 秒只确认、不注册，由网关用新的 `id` 重新注册。`ota-report` 与 `device-ota` 按版本条件更新，可以安全重复 |
| 不重放，由设备重试 | `device-file`、`ota-firmware` | 地址与分片只在当时有效，直接确认并关闭 |
| 不重放，由系统修复 | `command-dom-device`、`<svc>-dom-purge` | 前者由 24 小时重扫补上，后者由编排方每小时以内重发 |
| 不重放，由发起人重做 | `iam-task-user-import`、`iam-task-audit-export`、`iam-task-login-export`、`ota-task-verify`、`data-task-message-replay` | 任务转为失败，由发起人重新创建 |
| 不重放，人工判断 | `notify-dom-iam` | 凭据变更的站内信缺失，按审计告知本人 |

设备请求的死信只显示类型、大小、错误与时间，不显示正文，因为其中可能有签名与证书请求。`ota-*` 消费者的死信都触发 critical 的 `IotOtaDeadLetter`：`ota-report` 影响升级判定，`ota-dom-command` 会使模块一直被占用。

### 9.8 例行检查

| 周期 | 检查 |
|---|---|
| 每日 | EVENTS 与计划段的写满时间，`IotDataUsageDayUnsettled`，封口的最近窗口，进行中的注销与到期时间 |
| 每周 | TDengine 实际日增量与可用天数，`device_log` 占比，被隔离的 outbox 行，证书逾期退役数量 |
| 每月 | 限额覆盖值复核，超额租户，三员任免与平台管理员名单，`backupsUntil` 到期的备份抽查，用 `iam audit verify` 复核上月全部窗口 |
| 每季度 | 一次隔离恢复演练，覆盖第 6.2 节至少三种库。一次租户 CA 泄露与 OTA 签名密钥泄露的桌面演练。内部令牌密钥按 [Chart 手册](../../deploy/helm/starling/README.md)轮换 |
| 按安全计划 | 主密钥与租户数据密钥轮换：`<svc> dek status`、`rewrap`、`reencrypt`，步骤见 [IAM](p4-iam.md) 第 5.12 节 |

## 10. 实施任务

本文的任务只包含跨专题的合并、环境与演练。单服务的登记由第 2.3、3 节各行所列的专题任务随功能提交，合并顺序见[阶段总览第 5.1 节](p4.md#51-批次)。多个任务都要改的文件由一个任务合并并核对遗漏：NATS 授权、`natsinit`、死信登记表与消费者核对清单归 OP-1，Chart 归 OP-2。OP-1 中两个新单元的 Compose 骨架、账号与端口随批次 2 完成，因为批次 3 的联调需要它们，其余任务在批次 5。

| 编号 | 内容 | 依赖 | 完成条件 |
|---|---|---|---|
| OP-1 | 本地环境：第 3.7 节的 Compose、`Makefile`、`init-p4.sh`、端口、开发密钥登记、烟测正反例。PostgreSQL 连接上限日常环境改为 500、压测环境改为 1000。压测租户改用覆盖值。合并 NATS 授权与 durable 的五处登记，`startup-check` 的只读授权加入 P4 durable，新增 `p4-consumers-ready` 核对它们。本地默认打开全部开关 | OT-4、IA-05、PG4-04、CR-2，压测部分 QT-4，消费者核对 QT-9 | 空环境与保留 P3 数据卷的环境各启动一次，后者的 `nats-init` 把 `rule-security` 原地扩展为四项过滤，`make smoke` 通过。压测环境能启动，单租户 10 万台设备之外仍可创建探针设备。两个新单元的端口只绑定回环 |
| OP-2 | 应用 Chart：第 3.6 节全部文件，第 5.1 节的四个值，汇总各专题提交的 Chart 片段 | OT-14、IA-05、JB-10、DP-9、GW-14、CR-12、PG4-09 | `make lint-helm` 通过。第 5.3 节每一步的值文件都能渲染，第 0 步渲染出的环境变量与机密能通过 P3 镜像中 iam、device、product、pki、rule-eval、command、processor 与 apigw 的配置校验。`iam-egress` 与 `ota` 的反例全部被拒绝。只改一个工作负载的配置修订时，其他 Pod 模板不变 |
| OP-3 | 集群依赖：PgBouncer 用户与池、`max_connections`、NATS 与 Valkey 的生产配置、SeaweedFS 身份（含 `iot-app` 收回三个桶）与端口隔离、锁定桶 | OP-2 | 第 5.3 节第 0 步的正反例全部通过并留证 |
| OP-4 | 运维子命令：`device registration recount`、`command job republish --since` | CR-3、JB-6、OT-7 | 重复执行结果不变，全部写审计。恢复用例证明 ota 的占用被释放，自动注册计数与实际行数一致 |
| OP-5 | 观测汇总：第 7 节的完整性测试，10 条错误预算告警与手册，`slo/generate.sh` 的服务清单 | GW-14、CR-14、DO-15、JB-11、OT-15、IA-20、QT-13、PG4-14、DP-9 | 74 条告警各有规则测试与手册，名称与第 7.2、7.3 节一致。关闭全部开关时没有告警触发 |
| OP-6 | 手册：`docs/ops/p4-upgrade.md`、`job-emergency-stop.md`、`restore-jobs.md`、`shadow-restore.md` | OP-1～OP-4 | 由未参与编写的人按手册在预发布环境完成一次 |
| OP-7 | 演练：升级、每个开关的关闭与重开、第 5.5 节矩阵的逐个回退（含 data-writer、data-api 的停止归档，以及先回退 iam 再回退 apigw）、第 6.2 节 device、command、ota、pki、iam 与 TDengine 的恢复、一次租户注销，第 4 节的容量核对。预置状态见[验收](p4-acceptance.md)第 9.2 节 | OP-5、OP-6、[验收](p4-acceptance.md)环境 | 记录每一步的耗时与核对输出，`coverage_gap` 没有新增行。推算值替换为实测值，超出预算的项有处理结论 |

## 11. 开放问题

| 编号 | 问题 | 建议 | 决定人与时间 |
|---|---|---|---|
| OP-Q1 | 锁定桶的保留天数生效后不能缩短 | 已定：归档 1 年，按 790 天建桶（契约 Q12）。在 SeaweedFS 上逐个延长已有清单的到期日没有验证，OP-3 建桶时一并验证 | 运维，OP-3 |
| OP-Q2 | 生产 AUDIT 流是否为失败审计的持续上限预留 24 小时 | 先保持 21 GiB，按上线后实测调整。需要预留时按第 4.2 节的公式，生产最大副本约需 76 GiB | 安全负责人与运维，OP-7 |
| OP-Q3 | 是否提供下载缓存，决定允许的放行速率 | 首个生产环境没有缓存时，按第 4.5 节的公式限制 `jobs.platform_rate_per_minute` | 运维，OP-3 |
| OP-Q4 | 备份实际保留期尚未确定，影响清除证明的日期 | 不超过 90 天，确定后写入 `purge.tenant.backup_retention` | 运维与所有者，打开 `features.tenant_purge` 之前 |
| OP-Q5 | `iot-audit-seal` 的跨备份域复制尚未在 SeaweedFS 上验证 | OP-7 在预发布环境复制一次并用 `iam audit verify` 复核 | 运维，OP-7 |

## 12. 评审记录

| 日期 | 评审人 | 结论与意见 | 处理结果 |
|---|---|---|---|
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过 | 锁定桶改为 790 天，见 [0269](../0269-p4-design-decisions.md) |
