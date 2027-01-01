# IoT 云平台后端总体设计

> 状态：已批准（2026-11-07）。本文是平台的总体设计基线，后续变更通过 ADR（`docs/adr/`）和改动记录（`docs/NNNN-*.md`）演进。

## 0. 背景（Context）

**现状**

- `/home/dengxinlin/workspace/iot-platform` 是空仓库：只有 `.git`，分支 `master`，没有提交。
- 本机：16 核 / 30GB / 925GB 磁盘，Go 1.26.6，Docker 29.8 / Compose v5.5，protoc。buf 未安装，改由 `go.mod` 的 tool 指令引入。

**目标**

- 从 0 到 1 建设一个**功能完备、可生产运行、符合大公司开发规范**的 IoT 云平台**后端**。
- 不做前端，但 API 完整，可直接对接控制台。

**已确认的决策**

| 项目 | 决策 |
|---|---|
| 架构 | 微服务 |
| 设备接入 | 自研 Go 接入网关，MQTT 协议引擎用 mochi-mqtt v2 |
| 时序库 | **TDengine** |
| 可观测性 | 业界标准方案：OpenTelemetry + Prometheus + Grafana + Loki + Tempo + Alertmanager |
| 文档 | **所有图使用 Mermaid** |
| 扩展模块 | 全选：资产与空间、LwM2M/NB-IoT、边缘网关（含 edge-agent）、GB28181 视频 |
| 容量基线 | **百万级在线**：100 万连接、峰值 10 万 msg/s，可水平扩展到千万级 |
| module | 多模块工作区，模块路径前缀 `github.com/linxin2429/Starling/`（ADR-0002）；Go 1.27.5（ADR-0024，取代 ADR-0003） |
| CI | GitHub Actions |
| 提交 | 每阶段验收后按 Conventional Commits 本地提交（不推送）；首次提交前把分支改名为 `main` |

**2026-11 核实的关键事实**

- **TDengine**
  - 开源版（AGPL-3.0，作为独立服务使用、不修改源码）包含集群和三副本 Raft 高可用。
  - 复合主键：3.3.0.0 起支持把第二列设为 PRIMARY KEY，(ts, key) 相同的记录保留最后写入的一条。
  - 当前版本线为 3.4.x。流计算在 3.3.7 重构，到 3.4.2.8 才修复崩溃问题。
  - 限制（3.x 文档）：单行 48KB、每表最多 4096 列（含标签）、最多 128 个标签（总长 16KB）、单条 SQL 1MB。
  - **以下是企业版功能**：传输加密、静态加密、审计、IP 白名单、分级存储、跨集群复制。
  - 部分版本升级要求全集群停机。
  - Go 驱动 driver-go v3 有纯 WebSocket 实现（`ws/unified` 支持 STMT2，v3.8.2 起支持 taosAdapter 高可用）。
- **mochi-mqtt v2.7.9**：MQTT5 和 3.1.1 都支持，hooks 齐全；不支持集群；上游停滞。
- **LwM2M**：Go 生态没有成熟的 LwM2M 库，基于 go-coap v3 自研。
- **其他依赖**：sipgo v1.7 活跃；google/wire 已归档（因此用手动依赖注入）；MinIO 社区版已归档（因此统一走 S3 协议）；goja 没有内存上限（脚本需要进程隔离）。
- **NATS**：2.15 为最新版。

**独立架构评审中被采纳的修订**

- **存储写入解耦**：每个存储由独立的消费者写入。
- **新增两个服务**：scheduler（统一定时器）、script-runner（脚本进程隔离）。
- **出站防护**：统一出站（egress）SSRF 防护。
- **服务拆分**：device 拆成 product 和 device；PKI 独立成服务。
- **规则与告警**：共用一个评估运行时；OTA 构建在 Jobs 之上。
- **NATS 设计**：subject 中不带设备级 token；用内部 mid 做幂等。
- **阶段顺序**：核心链路先做到生产可用；P0 先完成技术验证。

---

## 1. 总体架构

```mermaid
flowchart LR
  UI["控制台 / 开放 API / 第三方"] -->|HTTPS| GW["apigw"]
  UI -->|WSS| PUSH["push"]
  GW -->|gRPC| SVC["管理面服务<br/>iam · product · device · pki · command · scheduler<br/>rule · alarm · notify · ota · data-api · asset · edge · video"]
  DEV["设备 / 网关 / edge-agent"] -->|"MQTT · HTTP · CoAP · LwM2M · TCP/UDP"| CONN["connector<br/>mqtt / coap / http / tcp"]
  CAM["GB28181 / ONVIF 摄像头"] -->|SIP| VID["video-sip"] --> ZLM["ZLMediaKit"]
  CONN -->|UPLINK| BUS[["NATS JetStream"]]
  VID -->|UPLINK| BUS
  BUS -->|UPLINK| PROC["processor"]
  PROC <-->|gRPC 批量| SCR["script-runner"]
  PROC -->|"EVENTS · TRACE"| BUS
  BUS -->|"EVENTS · TRACE · RULE_EXEC"| WR["data-writer"]
  BUS -->|"EVENTS · DOMAIN · TIMERS"| EVAL["rule-eval"]
  UI -->|"WSS 托管订阅"| EVAL
  EVAL -->|"RULE_EXEC · SUB · NOTIFY"| BUS
  BUS -->|NOTIFY| NA["notify-api"]
  NX["notify-egress"] -->|领取和报告| NA
  NX --> EXT
  BUS -.->|core 实时订阅| PUSH
  WR --> TD[("TDengine")]
  WR --> VK[("Valkey 最新值")]
  SVC --> PG[("PostgreSQL")]
  SVC -->|"iot.down.{node}"| CONN
  EVAL -->|SINK 队列| SINK["rule-sink（egress）"] --> EXT["外部系统"]
  SVC -.->|outbox → DOMAIN| BUS
```

**架构原则**（每条都有对应 ADR，记录在 `docs/adr/`）

1. **契约先行**：proto 和事件 schema 是唯一事实来源。
2. **数据单一归属**：每张表、每类 key 只有一个写入方。
3. **热路径不做同步跨服务调用**：靠本地读模型 + 事件失效；例外只有 [LAY-43](../standards/layering.md#7-跨服务交互) 登记的脚本执行（ADR-0012）与定时器登记（ADR-0040），P4 设计另增加历史补传与网关打包时的子设备身份批量核对（[P4 契约](../design/p4-contracts.md) §4.4）。
4. **投递语义**：至少一次 + 幂等 + 以事件时间为准。
5. **存储写入解耦**。
6. **零信任**：每个服务自行鉴权，数据库开启 RLS 兜底。
7. **可观测性内建**。

**上行链路与 QoS1 提交点**

```mermaid
sequenceDiagram
  participant D as 设备
  participant C as connector
  participant N as NATS JetStream
  participant P as processor
  participant W as data-writer
  participant T as TDengine
  D->>C: PUBLISH QoS1 thing/property/post
  C->>N: UPLINK（Nats-Msg-Id = mid）
  N-->>C: PubAck
  C-->>D: PUBACK
  N->>P: 批量拉取
  P->>P: 解码 → 时间戳校验 → 物模型校验 → 标准化
  P->>N: 发布 EVENTS / TRACE
  P-->>C: post_reply（iot.down.{node}）
  C-->>D: post_reply
  P->>N: ack UPLINK
  N->>W: EVENTS（每个存储独立消费者）
  W->>T: STMT2 批量写入（自动建子表）
  W->>N: ack
```

---

## 2. 服务清单（19 个服务 + 4 个工具）

| 服务 | 部署单元 | 核心职责 | 自有存储 |
|---|---|---|---|
| `apigw` | 1 | REST↔gRPC 转码；JWT/AK-SK 认证；会话吊销、用户授权版本与租户封禁检查（权限版本由各服务 authz 判定）；限流、幂等；访问日志；OpenAPI | Valkey |
| `push` | 1 | WebSocket/SSE 实时订阅：属性、状态、指令结果、任务状态；告警与站内信（P3） | — |
| `iam` | 主单元 / egress（P4） | 租户/套餐/配额；用户/部门/客户；角色权限菜单、数据权限、资源授权；MFA/SSO/LDAP；应用 AK/SK；审计/登录日志；租户生命周期与注销。**egress** 只访问企业身份源（P4，[设计](../design/p4-iam.md)） | PG（日志表按月分区）、S3（P4：导入导出、归档、审计封口） |
| `product` | 1 | 品类与模板、产品、物模型（版本化）、Topic 类、解析脚本、LwM2M 映射、网络组件 | PG |
| `device` | 1 | 设备注册与凭证、生命周期、标签、分组、检索 DSL、拓扑、影子、远程配置、设备文件（含配置的 MQTT 分片下载）、在线调试、状态落库 | PG、S3、Valkey（P4） |
| `pki` | 1 | 平台 CA/中间 CA；签发、吊销/CRL、轮换；租户 CA 注册与 JITP 校验。私钥不出服务 | PG（密文） |
| `connector` | mqtt / coap(+lwm2m) / http / tcp | 多协议接入、认证、ACL；会话注册表（唯一写入方）；下行、踢线、限流、摘流；节点租约；管理 API | Valkey |
| `processor` | 1 | 解码（脚本交给 script-runner）→ 物模型校验 → 标准化 → 发 EVENTS/TRACE → 回复设备 → ack | — |
| `data` | api / writer | **writer**：按存储拆成独立消费者，写 TDengine 和 Valkey 最新值，并负责 TDengine schema 演进，P4 另执行用量采样、报文重算和删除后的数据清理。**api**：历史/聚合/状态分析/轨迹查询、全链路排查、统计、计量、导出、DLQ 重放、报文重算任务、降采样任务 | TDengine、Valkey、PG、S3 |
| `command` | 1 | 属性读写、服务调用（同步 RRPC / 异步）、自定义下行、广播、离线队列、**通用 Jobs 引擎** | PG、Valkey、S3（P4：任务的 CSV 目标文件）。指令与任务流水经 `cmd`、`job` 事件由 data-writer 写入 TDengine |
| `scheduler` | 1 | 统一持久化定时器：延迟、超时、持续时长、cron（带时区）、取消；分片 + 租约；其他服务经内部 gRPC 按版本登记与取消，到期经 TIMERS 流投递给所属服务（ADR-0040） | Valkey、PG |
| `script` | 按租户哈希分组 | script-runner：goja 沙箱加固、超时与大小限制、按租户分池、熔断隔离 | — |
| `rule` | eval / sink | **eval** 承担场景、托管告警、转发过滤、周期聚合、发布与托管订阅。**sink** 按分组隔离部署，按租户与目标独立投递 | PG、Valkey |
| `alarm` | 1 | 告警配置/模板/设备级覆盖；实例生命周期；去重/升级/静默；拓扑抑制与风暴聚合；值班排班；统计 | PG（流水按月分区） |
| `notify` | api / egress | **api** 管理渠道、模板、接收人、订阅、发送策略、站内信、公告与回证。**egress** 隔离外部连接 | PG（记录按月分区） |
| `ota` | 1 | 升级包（核对/签名/差分/模块）与测试设备验证；设备模块版本、升级占用与成功判定；MQTT 分片下载。批量任务由 command 的 Jobs 执行（P4，[设计](../design/ota.md)） | PG、S3 |
| `asset` | 1 | 资产类型与资产树、设备绑定、通用关系、子树统计、电子围栏、资产计算指标 | PG（资产指标经 data 服务读写 TDengine） |
| `edge` | 1 | 边缘节点、驱动/点位、配置包同步、边缘规则、远程运维、安全隧道中继 | PG、S3 |
| `video` | sip / api | GB28181 信令（按设备路由）、点播/回放/PTZ/录像、报警/位置订阅、ONVIF、RTSP 代理、媒体调度、云录像、级联 | PG、S3 |

| 工具 | 说明 |
|---|---|
| `edge-agent` | 上云链路、本地 broker、Modbus/OPC UA、本地规则（共享运行时）、断网续传、A/B 签名自升级、隧道客户端 |
| `simulator` | 多设备、多认证方式的设备模拟与分布式压测，并核对发送与落库、断开与离线记录、指令执行次数：P2 覆盖 MQTT（一机一密、X.509），网关子设备与 OTA 随 P4，LwM2M 等接入协议随 P6，GB28181 随 P9（`docs/design/device-sdk.md`） |
| `iotctl` | 迁移、种子数据、超管、KEK/JWT/平台 CA 初始化与轮换、TDengine 库初始化、健康检查。业务密文的重加密由各服务的子命令执行（P4，[设计](../design/p4-iam.md) §5.12） |
| `allinone` | 单进程合并部署 profile，用于开发和小规模私有化 |

---

## 3. 基础设施与版本

**数据与中间件**

| 组件 | 版本 | 用途 | 生产高可用 |
|---|---|---|---|
| PostgreSQL | 17.x | 元数据、可变状态；审计/通知/告警流水（按月分区） | CloudNativePG 1 主 2 从；PgBouncer ≥1.21；WAL 归档到 S3；PITR |
| **TDengine** | 3.4.x（≥3.4.2.8，实施时固定补丁版本） | 设备属性（数值与非数值）、事件、上下线、指令/Job/OTA 流水、报文日志、规则执行记录、计量、资产指标 | 3+ dnode、3 mnode；库 `REPLICA 3`；taosAdapter 无状态多副本 |
| Valkey | 8.x | 会话、最新值、离线队列、规则状态、定时器、限流、缓存 | Cluster 3 主 3 从；按服务配置 ACL |
| NATS | 2.15.x（JetStream） | 消息总线、请求应答、KV（选主/租约） | 5 节点；流 R3；每个服务独立账号并做 subject 授权 |
| S3 兼容存储 | — | 固件、文件、导出、录像、边缘包、归档、Loki/Tempo/Thanos 后端 | 同一部署环境内自托管的 SeaweedFS 集群，禁止外部云存储服务（ADR-0037）；开发环境用单进程 SeaweedFS |
| ZLMediaKit | 固定 release | RTP 收流、协议转换、录制 | 多实例，由 video 调度；hostNetwork 暴露 RTP 端口段 |

**可观测性（业界标准栈）**

| 领域 | 方案 |
|---|---|
| 埋点 | OpenTelemetry Go SDK（追踪），prometheus/client_golang（指标，带 exemplar），slog JSON（日志，带 trace_id） |
| 采集 | OpenTelemetry Collector：DaemonSet agent 用 filelog 采集容器日志并接收 OTLP；gateway 负责尾部采样 |
| 指标 | Prometheus（Prometheus Operator / kube-prometheus-stack）+ **Thanos**（高可用与长期存储，后端 S3） |
| 日志 | **Loki**（OTLP 原生接入，后端 S3） |
| 追踪 | **Tempo**（OTLP，后端 S3） |
| 告警 | PrometheusRule + Alertmanager（路由到钉钉/企微/飞书/邮件）；SLO 用 Sloth 生成多窗口燃烧率告警 |
| 可视化 | Grafana（看板即代码）；打通指标 exemplar → 追踪 → 日志的关联跳转 |
| 剖析（可选） | pprof；Pyroscope 持续剖析 |

存储后端通过 OTel Collector exporter 解耦，也可以切换到 Elasticsearch/OpenSearch 或 Jaeger。

**仅用于测试**：Kafka、RabbitMQ、Mailpit、Leshan/Anjay、Modbus/OPC UA 模拟器、toxiproxy。

## 4. Go 技术栈

| 领域 | 选型 |
|---|---|
| API | grpc-go、protobuf、grpc-gateway v2（OpenAPI v2）、protovalidate-go、buf（lint/breaking）、api-linter |
| 基础 | koanf v2、log/slog、OpenTelemetry（otelgrpc/otelhttp/otlptrace/NATS 头传播）、prometheus client_golang、x/sync |
| 数据 | GORM（pgx v5 连接池之上，ADR-0029，部分取代 ADR-0006 的 sqlc + squirrel）；goose v3（advisory lock）；**taosdata/driver-go v3**（`ws/unified` STMT2 写入 + `taosWS` 查询，纯 Go）；aws-sdk-go-v2 s3 |
| 缓存/消息 | go-redis v9（UniversalClient）、自研 GCRA 限流脚本（`pkg/ratelimit`，ADR-0023）、otter v2、nats.go jetstream |
| 接入 | mochi-mqtt v2.7.9（适配层）、go-coap v3 + pion/dtls v3（CID）、自研 LwM2M（fxamacker/cbor）、go-proxyproto |
| 视频 | sipgo、x/text（GB2312/GBK）、use-go/onvif、自研 ZLMediaKit 客户端 |
| 规则/脚本 | expr-lang/expr（MaxNodes + 内存预算）、goja（仅用于 script-runner 与 edge-agent） |
| 安全 | golang-jwt v5（EdDSA）、argon2id、go-oidc v3 与 go-ldap v3（P4，只由 iam-egress 使用，ADR-0063）、标准库实现的 TOTP（P4）、crypto/x509、信封加密（KMS/OpenBao Transit） |
| 外部集成 | franz-go、amqp091-go、paho.golang / paho.mqtt.golang、go-sql-driver/mysql、go-mail、云厂商短信/语音 SDK |
| 容错/边缘 | gobreaker v2、backoff v5；grid-x/modbus、gopcua/opcua、bbolt |
| 其他 | google/uuid（v7）、paulmach/orb、excelize、coder/websocket、cobra |
| 测试 | testify、go.uber.org/mock、testcontainers-go、go-cmp、原生 fuzz、toxiproxy |

---

## 5. 核心设计

### 5.1 设备身份、认证与生命周期

**身份**

- `productKey` 全局唯一，`deviceName` 在产品内唯一（字符集不含 `.`）。
- 内部统一使用 `deviceId`（UUIDv7）。

**认证方式**

1. **一机一密**：
   - `clientId=username={pk}.{dn}`
   - `password=v=1&et=<过期秒>&m=hmacsha256&s=<HMAC(deviceSecret, clientId\nusername\net)>`
2. **一型一密**：通过 HTTPS 或 MQTT 注册，换取 deviceSecret。支持预注册白名单或免预注册，均有限速。
3. **X.509**：
   - TLS 在 connector 终止，证书 CN=`{pk}.{dn}`。
   - 签发、租户 CA 注册 + JITP、CRL 由 pki 负责。
   - 支持在线轮换；服务端证书热加载。
4. **HTTP/CoAP token**：用签名换取短期 token。
5. **子设备**：网关通过 `combine/login` 代为认证；网关下线时子设备级联下线。

动态注册、租户 CA、JITP 与在线轮换随 P4 实现，设计见[设备凭据](../design/p4-credentials.md)。子设备的归属、登录与通知见[网关与子设备](../design/p4-gateway.md)。

**生命周期状态**

- 状态集：未激活 / 在线 / 离线 / **休眠** / 禁用。
- 休眠：用于 LwM2M 队列模式和 NB 设备，按 lifetime 判定。
- 禁用：立即踢线，并拒绝后续认证。
- 离线防抖：按产品配置，默认 5s；由 processor 托管给 scheduler 完成（协议 §11.4），device 只按会话 epoch 合并已防抖的状态事件后落库（`docs/design/device.md` §5.3、§6.6）。
- 对外状态是合成值：管理状态（启用 / 禁用）、激活时间与连接状态分开存储，按 `docs/design/device.md` §5.3 合成上述 5 态。
- **删除设备、产品与注销租户**：软删除与停止接入已实现，跨服务清理与注销随 P4 实现（[清理与注销](../design/p4-purge.md)、ADR-0067）：
  1. 归属服务软删除后发出清理请求，各服务收到后先向它核实，不以事件内容为依据；
  2. data 写墓碑挡住迟到的写入，各服务分批清理 TDengine、PG、Valkey 与对象存储，核零后回执；
  3. 租户注销前有可撤回的冷静期，全部回执后再复核，直到有一整轮删除数为零，才签发清除证明。

### 5.2 设备协议（类 Alink JSON，规范见 `docs/protocol/device-protocol-v1.md`）

| 功能 | 上行（设备→云） | 下行（云→设备） |
|---|---|---|
| 属性 | `/sys/{pk}/{dn}/thing/property/post`、`…/set_reply`、`…/get_reply` | `…/post_reply`、`…/property/set`、`…/property/get` |
| 事件 / 服务 | `…/thing/event/{eid}/post`、`…/thing/service/{sid}_reply` | `…/event/{eid}/post_reply`、`…/thing/service/{sid}` |
| 批量 / 历史 / 网关打包 | `…/thing/batch/post`、`…/thing/history/post`（补传标记）、`…/thing/pack/post` | `_reply` |
| 影子 | `/sys/{pk}/{dn}/shadow/update`（report/get/delete） | `/sys/{pk}/{dn}/shadow/get`（reply/control/delta） |
| 远程配置 | `…/thing/config/get` | `…/thing/config/push`、`…/get_reply` |
| 拓扑 / 子设备 | `…/thing/topo/{add,delete,get}`、`/ext/session/{pk}/{dn}/combine/{login,logout,batch_*}`、`…/thing/sub/register` | `_reply`、`…/thing/topo/change` |
| OTA / Job | `/ota/device/inform/{pk}/{dn}`、`/ota/device/progress/{pk}/{dn}`、`…/thing/ota/firmware/get`、`…/thing/file/download`、`…/thing/job/update` | `/ota/device/upgrade/{pk}/{dn}`、`…/file/download_reply`、`…/thing/job/notify` |
| 透传 | `…/thing/model/up_raw` | `…/thing/model/down_raw` |
| 标签 / NTP / 日志 / 文件 / 证书 | `…/thing/deviceinfo/{update,delete}`、`/ext/ntp/{pk}/{dn}/request`、`…/thing/log/post`、`…/thing/file/upload/request`、`…/thing/cert/renew` | `_reply` / `response` |
| 生命周期 | — | `…/thing/{disable,enable,delete}` |
| 自定义 / 广播 | `/{pk}/{dn}/user/…`（按 Topic 类授权） | 同左；`/broadcast/{pk}/…` |

- **报文格式**：
  - 请求：`{"id","version","ts","method","params","sys":{"ack":0|1}}`
  - 应答：`{"id","code","msg","data"}`，配统一错误码表。
- **协议归一**：connector 把所有协议归一为 `UplinkEnvelope` / `DownlinkMessage`（proto）。
- **mid**：内部 mid（UUIDv7）由 connector 生成，作为幂等键。设备自带的 id 只用于请求与应答配对。

### 5.3 物模型（TSL）

- **结构**：属性（读写模式）、服务（同步/异步）、事件（info/alert/error）、自定义模块。
- **数据类型**：int / long / float / double / bool / enum / text / date / struct / array。
- **版本**：草稿 → 发布后不可变。
- **兼容约束**：已发布的标识符**禁止改变类型**，只能新增或废弃。这与 TDengine 只能加列、不能改列类型的约束一致。
- **行长预算**：
  - 发布时校验：单产品属性列合计必须小于 40KB，留出余量以低于 48KB 的单行上限。
  - 超长的 text/struct/array 属性存到扩展表。
- **校验器**：发布时预编译，`protocol/tsl` 由各服务共享（规则与包 API 见 `docs/design/product.md` §5.3～§5.6）。

### 5.4 消息总线（NATS）

P3 的流、消息字段与探针见[共享契约](../design/p3-contracts.md) §4～§11。以下列出规划边界，P3 增量随对应阶段实施。P4 不新增流，新增的事件类型、领域事件与消费者见 [P4 契约](../design/p4-contracts.md) §3、§7。

| Stream | Subject（不含设备级 token） | 保留策略 | 生产者 → 消费者 |
|---|---|---|---|
| `UPLINK_{p}` | `iot.up.{p}`（p = hash(deviceId) % P，生产环境 P=8）；在线调试注入为 `iot.up.{p}.sim` | WorkQueue，MaxAge 24h + MaxBytes | connector / video / device 注入（只发布 `.sim`） / data-api 重放 → processor |
| `EVENTS_{p}` | `iot.evt.{p}.{type}.{tenant}.{pid}`（type ∈ prop / event / status / reply / delivery / log / ota / job / shadow / topo / loc / raw / cmd / alarm / geofence / req.*。P4 起设备请求统一用 req.*，ota、job 为归档记录，shadow、topo 保留不发布） | Interest，MaxAge 24h + MaxBytes | processor / command（`cmd`、P4 的 `job`，经 outbox）/ ota（P4 的 `ota`，经 outbox）等 → data-writer（每个存储一个消费者）、rule、command、ota、device、pki（P4）、asset、edge、video；push 走 core 订阅 |
| `TRACE_{p}` | `iot.trace.{p}` | WorkQueue | connector / processor → data-writer → TDengine `iot_trace` |
| `RULE_EXEC` | `rule.exec.{tenant}` | WorkQueue，MaxAge 24h + MaxBytes | rule → data-writer → TDengine `iot_ops.rule_exec` |
| `INGEST_RECEIPTS` | `ingest.receipt.{p}`、`ingest.receipt.script` | WorkQueue，MaxAge 24h + MaxBytes | processor → data-writer，登记上行与脚本实际完成位置 |
| `PROC_PLAN_{p}` | `ingest.plan.<e>.<p>.block.>` | Limits，无自动过期，禁止覆盖 | processor 临时保存规范化输出，只回收已证位置 |
| `PROC_GUARD` | `ingest.control.<e>.*.guard` 和 `ingest.control.<e>.*.verify.*` | Limits，独立 16 MiB | data-writer 维护关闭边界，processor 校验可用性 |
| `TIMERS` | `timer.{svc}.{kind}`（`{svc}` 为登记定时器的服务） | WorkQueue，MaxAge 7d + MaxBytes | scheduler（到期）/ data-api 重放 → 所属服务的 durable（P2 为 processor、command，P3 增加 rule、alarm、data 和 notify 的巡检，见 ADR-0040、0051） |
| `SCRIPT_RETRY` | `iot.scriptretry.{pool}`、`iot.scriptretry.{pool}.sim`（`{pool}` 为 script-runner 池名） | WorkQueue，MaxAge 24h + MaxBytes | processor（脚本池不可用或租户过载时转存上行信封）/ data-api 重放 → processor 的每池 durable，按池隔离重试（`docs/design/data-plane.md` §5.9） |
| `DOMAIN` | `dom.{svc}.{entity}.{action}` | Limits 7d | outbox relay → 缓存失效、清理请求（P4）、联动 |
| `TASKS` / `NOTIFY` / `AUDIT` | `task.{svc}.>` / `notify.{tenant}.request` / `audit.>` | WorkQueue | 内部任务 / 通知请求 / 业务审计（含变更前后值） |
| `SINK_{分组}` | `sink.{tenant}.{target}` | WorkQueue | rule-eval → rule-sink（按租户×目标隔离） |
| `SUB` | `sub.{tenant}.{subscriptionId}` | Limits | 托管订阅队列，客户经 HTTP/WebSocket 拉取并 ack |
| `DLQ` | `dlq.{svc}.>` | Limits 14d | 按 MQ-49、50 转入，data-api 受权查看与处置。P3 新增业务事件与外发仅由原服务补偿 |

**消息格式**

- 头部：CloudEvents 字段（`ce-id`=mid / `ce-type` / `ce-source` / `ce-time` / `ce-tenant`）+ `traceparent` + `Nats-Msg-Id`。
- 消息体：protobuf。
- 上述消息头约定覆盖业务消息和处理凭证。[ADR-0053](../adr/0053-p3-ingest-evidence.md) 的两类内部存储只做条件写，禁用去重 ID。[上行设计](../design/p3-ingest.md)给出代次、分区、凭证、确认点、满流和恢复。P3 在停发排清后先扩原写者过滤、建立规则兴趣及可信基线，再启用新输入。

**core subject**

- `iot.down.{node}`：下行请求-应答。回执取值：WRITTEN / NOT_SUBSCRIBED / NO_SESSION / RATE_LIMITED / EXPIRED / ERROR。
- `iot.node.{node}.ctl`：节点控制。
- `iot.rpc.reply.{mid}`：同步调用的应答，由 command 的 `command-reply` 消费者记录结果后发布给发起调用的副本。
- `rt.{tenant}.{type}`：实时推送。processor 发布 `prop`、`status`，command 发布 `cmd`，`pkg/lro` 发布 `task`，P3 由 alarm 和 notify 分别发布 `alarm`、`inbox`，P4 的 command 也为批量任务发布 `task`。push 只按有活动连接的租户订阅 `rt.{tenant}.>`，不消费 JetStream。

**消费框架 `pkg/mq`**

- 批量拉取，用 MaxAckPending 做背压。
- NAK 带指数退避，超过 MaxDeliver 后进 DLQ；MaxDeliver 只用于隔离单条消息的问题，依赖整体不可用时（TDengine 不可用、EVENTS 写满）`data-writer-tdengine`、`processor-uplink` 等熔断并暂停拉取，不消耗投递次数（P2 数据面共享契约 §6.4）。
- 提供 inbox 去重，以及优雅 drain。

TDengine 停机维护期间，EVENTS 起缓冲作用。有效缓冲时长取「MaxBytes ÷ 峰值入流速率」与 MaxAge 24 小时中的较小者（ADR-0019 约定 11、TD-04、TD-36）：写满后背压传到 processor 和设备侧，超过 MaxAge 的未消费消息由流删除、无法补写。维护窗口必须明显短于有效缓冲时长。

### 5.5 存储设计

**数据归属**

| 数据 | 存储 | 写入方 |
|---|---|---|
| 设备属性、事件、上下线、指令/Job/OTA 流水、报文日志、规则执行、计量、资产指标 | TDengine | data-writer（指令流水由 command 发 cmd 事件后归档，P4 的 Job、OTA 流水与设备日志同样经 EVENTS 归档） |
| 元数据、可变状态 | PostgreSQL（各自服务） | 各自服务 |
| 审计/登录日志 | PostgreSQL 月分区（保留 ≥ 180 天） | iam |
| 通知记录 | PostgreSQL 月分区 | notify |
| 告警流水 | PostgreSQL 月分区 | alarm |
| 最新值 | Valkey | data-writer |
| 会话 | Valkey | connector |

**TDengine 库与表设计**（schema 由 data 服务统一管理）

- **库**（按保留档位划分，多租户共享）：

  | 库 | 内容 | 保留 | 公共选项 |
  |---|---|---|---|
  | `iot_d30` / `iot_d90` / `iot_d365` / `iot_d1095` | 设备数据，按租户套餐路由；大客户可开专属库 | KEEP 对应天数 | `REPLICA 3`、`PRECISION 'ms'`、`CACHEMODEL 'both'`（最新值缓存，可用于重建 Valkey） |
  | `iot_trace` | 报文日志、连接日志 | KEEP 15d | — |
  | `iot_ops` | 规则执行记录、计量 | KEEP 400d | — |
  | `iot_rollup` | P3 小时与日降采样 | KEEP 默认 3650d | — |

- **超级表**：

  | 超级表 | 列 | 说明 |
  |---|---|---|
  | `prop_{pid}`（每产品一张） | `ts` + 每个属性一列：数值类型原生映射；text 用 VARCHAR；date 用 BIGINT；struct 展开为 `c_{prop}__{field}`；模块属性为 `c_{mod}__{prop}` | 标签只放不可变 ID：`tenant_id`、`product_id`、`device_id`；时间戳相同则覆盖，保证幂等 |
  | `rprop_{pid}`（P3） | 同档位 `(ts,mid)`、接收时刻、原分区与原序号、数值列 | 仅存合格点。周期规则先验原来源代和完整前缀，再逐列选同毫秒最新合格项。禁止从普通历史推断资格 |
  | `prop_ext` | `ts`、`mid` PK、`prop_id`、`value` VARCHAR | 超长或数组属性；共享表 |
  | `event` | `ts`、**`mid` 复合主键**、`event_id`、`event_type`、`params`（JSON 文本） | 共享表 |
  | `status_log` / `cmd_log` | 均以 `(ts, mid)` 作复合主键 | 每次状态变化写入一行，查询取最新一行 |
  | `device_log` / `job_log` / `ota_log`（P4） | 均以 `(ts, mid)` 作复合主键 | 每条日志、每次尝试、每次模块变化一行，写入后不变 |
  | `msg_log` / `conn_log`（在 `iot_trace`） | 默认只存元数据：topic、类型、码、大小、时延、节点 | `msg_log` 默认只记录失败、部分丢弃、重复等异常报文与模拟报文，产品开启调试时记录全部（ADR-0054）；产品开启调试或出错时才存 payload（≤16KB） |
  | `rule_exec`（在 `iot_ops`，P3） | `(ts,mid)` 是记录时间与记录 ID | 每规则一张子表，执行修订独立保存，按消息体摘要核销 |
  | `rollup_1h` / `rollup_1d`（在 `iot_rollup`，P3） | `(ts,mid)` 是窗口起点与批内派生 ID | 每设备分别一张子表，按 PG 已发布代读取 |
  | `usage`（在 `iot_ops`，P4） | 每租户一张子表，每 5 分钟一行，主键只有 `ts` | 由 data 的选主任务定时读取各处的绝对值后写入（ADR-0066） |
  | `asset_metric_{typeId}` | — | 资产计算指标 |

- **设备子表**：命名为 `{前缀}_{deviceId 32 位十六进制}`，写入时自动建表（`USING … TAGS`）。

- **schema 演进**：
  - 全部 DDL 由 data 的 schema 管理器在选主的 leader 上执行（ADR-0005 约定 5、TD-27，`docs/design/data.md` §6.5）：物模型发布触发领域事件后，执行 `CREATE STABLE IF NOT EXISTS`、`ALTER STABLE ADD COLUMN` 或加宽字符串列；固定超级表在当选后幂等创建。
  - 写入时遇到表结构落后于存储 schema，writer 按超级表用 singleflight 合并请求，经 PG 表 `schema_request` 转交 leader 补齐，成功后重试一次（TD-28）。

- **写入**（经 `pkg/tdx`，实测结论见 ADR-0019）：
  - `ws/unified` STMT2 参数绑定，按表攒批；常规遥测下每批每张子表约 1 行，单节点实测约 36～53 万行/秒（约为峰值 10 万行/秒的 4 倍），每表多行时可达约 200 万行/秒。
  - 同批次内同一设备同一 ts 的多条记录先合并再写。
  - 只写实际上报的属性列，列按固定顺序列出，按列集合分批，不用 NULL 或合成值填充缺失属性：同一 ts 的后续写入只覆盖列出的列、未列出的列保留，绑定 NULL 会把已有值覆盖为 NULL。
  - 每批设置超时（默认 10s），消费者的处理超时与 AckWait 按 TD-36 设置；写入前按库 KEEP（留 1 天余量）过滤过旧数据（混入一行过期数据会使整批被拒绝）；服务端拒绝整批时按消息二分拆批，非法消息转入 DLQ；超时与连接类失败结果不确定，NAK 后重试，由覆盖写保证同一消息重投幂等。
  - 全部成功后才 ack JetStream。TDengine 整体不可用时，`data-writer-tdengine` 熔断并暂停拉取，消息在 EVENTS 中缓冲，恢复后补写；EVENTS 容量按可容忍的宕机时长规划（TD-36）。
  - 已确认数据的持久性由 `REPLICA 3` 跨故障域保证（`WAL_LEVEL 2`，`WAL_FSYNC_PERIOD` 默认 3000ms）；多数副本同时掉电时可能丢失最近一个 fsync 周期内已确认的数据，单副本环境不提供掉电零丢失（TD-08、ADR-0019 约定 7）。
  - 连接配置多个 taosAdapter 端点，实现故障切换；taosAdapter 配置存活探针以摘除假死实例。data-api 使用专用 taosAdapter，NetworkPolicy 限定其只能访问该实例。

- **查询**（data-api）：
  - **原始数据**：按 ts 游标分页。
  - **聚合**：`INTERVAL` + `FILL`，多设备用 `PARTITION BY tbname`；日界按租户时区对齐，用 INTERVAL offset 实现。
  - **状态分析**按有效会话代次与采样间隔算运行、停机和未知时长。`STATE_WINDOW`、`EVENT_WINDOW` 等算子的适用条件见 [P3 数据设计](../design/p3-data.md) §4。
  - **其他函数**：`INTERP`（插值）、`TWA`（时间加权平均）、`SPREAD` / `DIFF`。
  - **保护措施**：每个租户的查询有并发上限、超时和最大点数。

- **降采样**：默认由 data 服务的定时任务（scheduler 触发）把小时/日聚合写入 `iot_rollup`；最近的窗口会重算，以容纳迟到数据。TDengine 流计算作为可选优化，需单独验证稳定性后启用。

- **租户隔离**：
  - 由应用层强制：data 服务是唯一访问方，所有查询都带 `tenant_id` 标签条件，并按库路由。
  - TDengine 账号：writer 和 reader 使用不同账号。社区版不支持 `GRANT`（ADR-0019 实测），账号分离不构成授权边界，删除与 DDL 语句由代码路径隔离与 data-api 专用 taosAdapter 的 SQL 拒绝规则阻止，写入不能阻止（ADR-0046），并由 NetworkPolicy 限定 data-api 只能访问专用实例（`database-tdengine.md` TD-52、TD-54、TD-55）。

- **安全补偿**（这些能力在开源版中缺失）：
  - 传输加密：服务网格 mTLS。
  - 静态加密：磁盘加密（LUKS 或云盘加密）。
  - IP 白名单：NetworkPolicy，只放行 data 服务与 `iotctl` Job；data-writer 与 `iotctl` Job 只能访问写入用的 taosAdapter，data-api 只能访问其专用 taosAdapter（TD-54）。
  - 按库授权：代码路径隔离（data-api 只持有只读句柄）+ 专用 taosAdapter 拒绝 DDL 与删除语句；不能拒绝写入，剩余风险与补偿见 TD-55。
  - 审计：在应用层完成。

**Valkey key 归属**（ACL 按 key 模式授权）

| key 模式 | 写入方 | 内容 |
|---|---|---|
| `iot:sess:*` | connector | 会话注册表 `iot:sess:{<pk>.<dn>}`（按认证前的路由键，不带租户段，读取方比对条目中的 `did` / `tid`，SEC-55）与 epoch 计数器；吊销水位 `iot:sess:{<pk>.<dn>}:wm:<tenant32>:<device32>` 与会话键同一 slot，代标记 `iot:sess:gen:{<slottag>}` 每个 slot 一个（ADR-0035）；踢线接口的 `request_id` 去重 `iot:sess:req:*` |
| `iot:node:*` | connector | 节点租约 `iot:node:<node>`（TTL 15s，每 5s 续约；被回收后写墓碑，保留 24 小时）、节点索引 `iot:node:index`（节点 → 租约到期时间，回收者据此发现宕机节点）、节点会话索引 `iot:node:{<node>}:sess`、每租户在线连接数 `iot:node:conn:{<tenant32>}`（P4，字段为节点）、租户停用状态 `iot:node:tenants`（可由 iam `ListTenantStates` 重建） |
| `iot:proc:*` | processor | 上行去重窗口（每设备按 5 分钟分桶，查询接收时间的前两个分桶到处理时刻所在分桶，最多到后两个），Valkey 不可用时放行并计数；脚本熔断的人工干预（各副本轮询）；P4 增加每租户当日用量累计 `iot:proc:quota:*`，以及历史补传、打包、设备请求与设备日志的限速 |
| `iot:dp:*` | data-writer | 最新值，按事件时间做 LWW，事件时间相等时覆盖（同一消息重投结果不变）；TTL 30 天，每次写入续期；保留字段 `@backfilled` 表示该键已与 TDengine 合并，`@newest` 为全部属性的最大采样时间。丢失后由 data-writer 从 TDengine 逐列取 `LAST` 与它自己的采样时间回填（不用 `LAST_ROW`，见 ADR-0019），条件见 TD-59 |
| `iot:cq:*` | command | 离线指令队列（只存指令 mid，报文在 command 的 PG）、数字 ID 的分配计数、队列丢失检测的代标记 |
| `iot:dp-proof:*` | data-writer | P3 逐属性来源证明，与最新值同槽原子维护。无证明的历史回填不参与控制 |
| `iot:rs:*` | rule | P3 规则状态投影、托管订阅票据定位。生效与恢复依赖 PG 中的决定 |
| `iot:sch:*` | scheduler | 近端到期索引（2 秒内到期的登记，PG 为事实来源）、副本名单，见 `docs/design/scheduler.md` §8.5 |
| `iot:iam:*` | iam | 登录验证码答案（HMAC）、登录失败计数与锁定标记（键中登录名与 IP 只存 HMAC），见 `docs/design/iam.md` §8.5；P4 增加登录第二步与外部登录的一次性状态 |
| `iot:apigw:*` | apigw | 会话吊销标记、用户授权版本下限、吊销表纪元、租户状态（封禁）表、幂等记录，见 `docs/design/apigw.md` §7.1 |
| `iot:rl:*` | 使用 `pkg/ratelimit` 的服务（apigw、connector、command 等） | 分布式限流状态（GCRA，ADR-0023）；P2 有 `iot:rl:connector:*`（连接频率、IP 与租户准入）与 `iot:rl:command:*`（每产品广播频率），P4 增加 `iot:rl:connector:jitp:*`（每个租户 CA 的 JITP 频率）与 `iot:rl:device:*`（注册、拓扑请求、标签、影子与上传会话） |
| `iot:ib:*` | 有副作用的消费者（`pkg/mq/inbox`） | 消费去重记录；P2 没有使用方（P2 消费者以状态条件更新、下游幂等或确定 mid 等 MQ-32 登记的手段实现幂等，ADR-0041） |
| `iot:nonce:*` | apigw、device（P4），均用 `pkg/authn` | apigw 为 AK/SK 签名防重放 nonce，device 为动态注册 nonce |

其他服务通过 `pkg/session`（command、processor 与 P4 的 device 读会话注册表）、`pkg/latest`（data-api 与 P3 的 rule 读最新值）、`pkg/usage`（P4 的 data-writer 读在线连接数与当日用量）只读访问。键的结构、TTL 与容量见 `docs/design/data-plane.md` §9，P4 新增的键见 [P4 契约](../design/p4-contracts.md) §8.1。

`iot:rl:*`、`iot:ib:*`、`iot:nonce:*` 三类前缀由多个服务共用：各服务的 ACL 用户按「服务名 + 前缀」细分（例如 `iot:ib:<consumer>:*`），随 P1 首批使用方落地时加入 `deploy/valkey/start.sh`。iam 的 ACL 用户只授权 `iot:iam:*` 与 `iot:rl:iam:*`（不使用 `iot:ib:*`）；apigw 的 ACL 用户只授权 `iot:apigw:*`、`iot:rl:apigw:*` 与 `iot:nonce:apigw:*`（不使用 `iot:ib:*`）。P4 新增 device 的 ACL 用户，读写 `iot:rl:device:*` 与 `iot:nonce:device:*`，只读 `iot:sess:*`。

**PostgreSQL**：last_seen 这类高频写不落主表；高频流水表按月分区，由自研 partman 预建分区、按期删除。

**S3 bucket**：`iot-firmware`、`iot-files`、`iot-exports`、`iot-video`、`iot-edge`、`iot-archive`、`iot-observability`，P4 增加启用对象锁的 `iot-audit-seal`（审计封口清单，ADR-0065）。

- key 前缀为 `{tenantId}/…`。`iot-audit-seal` 例外，清单覆盖全部租户，按小时分键。
- 上传下载走预签名 URL，可接 CDN。
- `iot-exports` 存放导入源文件与导入导出结果（device 的设备导入导出首先使用，长任务框架 `pkg/lro` 与对象存储客户端 `pkg/oss` 见 ADR-0036），生命周期 7 天。P4 新增的对象由归属服务的清理任务删除，不依赖桶生命周期规则（[P4 契约](../design/p4-contracts.md) §8.2）。

### 5.6 关键链路

1. **上线**：
   1. 认证：本地缓存 + singleflight + 负缓存；超出准入限速时回 CONNACK 0x9F。
   2. 先把会话登记到本节点的会话索引（供宕机回收），再以一段 Lua 完成登记：核对代标记，按认证上下文的 `device_id` 比较吊销水位，低于水位即拒绝（ADR-0035），生成 epoch（取「计数加一」与 Valkey `TIME` 微秒值中的较大值，Valkey 数据丢失后仍单调，ADR-0020 约定 4），写入会话条目。Valkey 不可用时拒绝上线（CONNACK 0x88）。
   3. 向旧节点发踢线指令。
   4. 生成 connect 消息 → processor 产生带 epoch 的 status 事件 → device 按 epoch 合并状态事件后落库（批量条件 UPSERT，`docs/design/device.md` 第 6.6 节）。
2. **上报**：见 §1 时序图。
3. **同步调用**：
   1. command 在同一 PG 事务中写入指令记录、`cmd` 事件（`mq_outbox`）与 rrpc 定时器登记意图（command 库内的意图表，由定时器登记者批量调用 `ScheduleTimers` 补登记，ADR-0040）；提交后请求副本另直接在 scheduler 登记 rrpc 超时定时器（与登记者的重复登记得到 `UNCHANGED`），并订阅 `iot.rpc.reply.{mid}`；scheduler 不可用时不下发，记录置 FAILED，直接返回 `UNAVAILABLE`（`docs/design/data-plane.md` §5.5、§5.6、§12.1）。
   2. 状态依次推进：已投递（节点回执）→ 已送达（PUBACK）→ 已回复。
   3. processor 只发布 reply 事件；command 的 `command-reply` 消费者记录结果后发布 `iot.rpc.reply.{mid}` 并取消超时定时器，发起调用的副本收到后返回；超时先到时，发起调用的副本以条件更新把未终结的记录置为 TIMEOUT 后再返回，条件落空（应答已先记录）时返回已记录的结果；定时器到期经 TIMERS 只在该副本崩溃或未完成写入时兜底置 TIMEOUT（[P2 数据面共享契约](../design/data-plane.md) §5.6）。设备可见的行为不变。
4. **离线指令**：
   1. 设备离线时，指令的 mid 进入离线队列 `iot:cq`（带 TTL 和长度上限），报文留在 command 的 PG。
   2. 设备上线后，按指令创建顺序限速补发。
5. **节点宕机**：节点租约过期后，connector 选主的回收者对注册表中仍指向该节点的会话补发 `DISCONNECT(node_down)` 信封并删除条目，之后与普通断开一样经 processor 防抖，到期产出离线事件（node_down）。
6. **领域事件**：
   1. 业务数据与 outbox 在同一事务中写入。
   2. relay 通过 NATS KV 租约选主，每批发布前核验租约。换主瞬间旧主可能发完已核验的一批，重复由去重与消费端幂等吸收（ADR-0082）。
   3. 发布时用 `Nats-Msg-Id` 去重。

```mermaid
sequenceDiagram
  participant A as 调用方(API/规则/Job)
  participant M as command
  participant S as scheduler
  participant C as connector
  participant D as 设备
  participant P as processor
  participant R as command-reply（任一副本）
  A->>M: InvokeService(sync, timeout)
  M->>S: ScheduleTimers(rrpc, key = mid)
  M->>M: 订阅 iot.rpc.reply.{mid}
  M->>C: iot.down.{node}（DownlinkMessage）
  C->>D: PUBLISH thing/service/{sid}
  C-->>M: 回执 WRITTEN
  D-->>C: PUBACK（→ 已送达）
  D->>C: thing/service/{sid}_reply
  C->>P: UPLINK
  P->>R: reply 事件（EVENTS）
  R->>R: 记录结果
  R-)M: iot.rpc.reply.{mid}
  R->>S: CancelTimers(rrpc, key = mid)
  M-->>A: 返回结果
```

### 5.7 接入集群要点

- **mochi 适配层**：
  - 位置：`services/connector/internal/service/mqtt/engine`，是唯一引用 mochi 类型的包（connector 设计第 16 节）。
  - 只暴露认证、ACL、上下行、QoS 完成、断开这几个能力。
  - 关闭 $SYS 发布和 retained 过期清理（v2.7.9 无法关闭 $SYS 发布，只能把间隔设为极大值）。
  - mochi fork 到 `third_party/mochi-mqtt`（基于 v2.7.9），补丁只修复入站 / 出站报文标识符共用 inflight 表、发送配额耗尽时暂存的下行延迟写出后被删出 inflight 等问题，范围见 ADR-0020。
- **会话语义**：会话不跨节点保持（clean start）。离线下发统一走 command 队列，并写入文档。
- **会话登记与接管**（ADR-0020 实测）：
  - CONNECT 时依次：认证并在本地登记（待定状态）→ `SADD` 节点会话索引 → 一段 Lua 核对代标记与吊销水位、生成 epoch（取计数加一与时间下限中的较大值）并写入注册表 → 踢掉旧会话（本节点直接断开；跨节点经 `iot.node.{node}.ctl` 请求-应答，超时不阻塞上线）→ CONNACK。
  - 代标记或水位核对不通过时绕过缓存回源后重新登记，一次 CONNECT 合计至多 3 次；登记次数用尽、写出 CONNACK 之前已被更大的 epoch 取代，或 Valkey 不可用时，回 CONNACK 0x88（3.1.1 为 0x03）。
  - mochi 内部客户端 ID 改写为连接级唯一的 `{clientId}#{epoch}`，同一 ClientId 的接管只由注册表决定，不使用 mochi 的本地会话接管。
  - CONNACK 之后复核注册表；周期对账兜底踢线指令丢失，以及 mochi 未回调 OnDisconnect 的连接；断开时用 Lua CAS 只删除自己的 epoch。对账读取出错时跳过本轮；条目 epoch 大于本连接时断开；条目缺失或 epoch 小于本连接时（不论条目属于哪个节点），在同一段 Lua 中核对 epoch 计数器，计数器大于本连接 epoch（已被更新的会话取代）才断开，否则用本连接的会话覆盖该条目；对账引起的断开按节点分批限速（ADR-0020 落地约定 4）。
  - 已被取代、尚未断开的旧连接：上行不提交也不确认（设备在新连接上重发），下行扇出与新订阅由 ACL 读检查拒绝；踢线指令到达之前旧连接已提交的上行保留（信封带 epoch，只用于排障）。
- **下行回执**：OnQosPublish 记录报文标识符，OnQosComplete 产生「已送达」回执（需区分入站 QoS1 的完成）；connector 自行限制单设备下行在途数不超过设备的 Receive Maximum（超出回执 `RATE_LIMITED`），不依赖 mochi 的发送配额（mochi 暂存的下行会在配额恢复后写出并删出 inflight，确认被忽略）；回 `RATE_LIMITED` / `ERROR` 的下行保证不会被写出。
- **防重连风暴**：
  - accept 令牌桶，按 IP 和租户分别限制连接速率。
  - TLS 使用 ECDSA 并开启会话恢复。
  - SDK 内置退避 + 抖动。
  - 摘流时分批断开；离线补发限速。
- **资源保护**：
  - 单设备消息速率和字节数限制、报文大小上限。
  - 黑名单；租户在线连接数配额（P4）。
- **管理 API**：会话查询、踢线、节点、连接统计（P2 提供单设备的会话查询与踢线，其余后移，见 §10）。

### 5.8 可靠性语义

- **上行提交点**（ADR-0008、ADR-0020）：
  - QoS1 采用批量异步提交：OnPublish 钩子异步发布到 UPLINK，收到 PubAck 后按接收顺序写出 PUBACK，单连接在途上限 256；QoS2 在钩子内同步等待 PubAck。不采用「不等 PubAck 即回 PUBACK」。
  - 提交超时内以同一 `Nats-Msg-Id` 重试；仍失败时 MQTT 5 回 PUBACK / PUBREC 0x83，MQTT 3.1.1 断开，设备在应用层重发（协议规范 4.8 节）。不采用「不回 PUBACK、等设备重发」：clean start 下协议层不会重发。
- **至少一次 + 幂等**：
  - mid 作为 `Nats-Msg-Id`：JetStream 去重吸收接入节点自身的重试（PubAck 丢失）；设备重发得到新的 mid，由 processor 以（deviceId、method、报文 id、摘要）为键在 10 分钟窗口内尽力去重（协议规范 4.9 节）。
  - 消费端按 [MQ-32](../standards/messaging-nats.md#7-幂等顺序与时间) 登记的手段实现幂等：有副作用的消费者用 inbox 去重，登记为不使用 inbox 的类别除外，如按状态 / 版本条件更新、下游幂等或确定 mid、只追加写入（ADR-0041）；API 使用 `Idempotency-Key`。
  - TDengine 按 (ts) 或 (ts, mid) 覆盖写入。
  - 外部 sink 带 `X-Iot-Message-Id`。
- **时间戳校验**：
  - 超前超过 5 分钟：改用服务器时间并打标。
  - 过旧数据：按 Topic 类型分别处理。
  - 补传数据默认**不触发**实时规则。
- **顺序**：不保证全局顺序。最新值、影子、状态分别以事件时间、version、epoch 判定新旧。
- **隔离与容错**：存储消费者独立；sink 按租户×目标隔离并带熔断；gRPC deadline 全链路传递；优雅 drain。

### 5.9 规则与告警统一运行时（`pkg/ruleengine`，云端与边缘共用）

P3 分工见[详细设计](../design/p3.md)、[运行时](../design/rule-runtime.md)和 [ADR-0049](../adr/0049-p3-rule-execution.md)。发布前类型检查、预编译和建立候选索引。以可信接收时间选发布版本，原地切换时保留旧决定所需的引用。边缘执行在 P8 落地。

- **事件匹配**按租户、类型、产品、设备与字段缩小候选。模拟输入或确定无关的输入提前结束。无状态的纯谓词不命中可直接确认。
- **条件表达式**使用受限 expr 与固定函数。宿主事先合并跨设备取值请求，按新鲜度、资格与模型校验。表达式求值不发 RPC。资产属性随 P7 接入。
- **窗口状态**：
  - 支持持续时长、防抖/计数、变化检测。
  - 云端以 PG 事务登记有业务影响的状态、等待和动作。提交后用 Lua CAS 更新 Valkey 投影，投影可从 PG 恢复。
  - 以事件时间为准，允许一定乱序。
  - 定时交给 scheduler。
- **运行保护**：hop 计数防止循环触发；每条规则有频率上限、冷却期和生效时段。
- **规则类型**：
  - 场景联动
  - 告警规则：由 alarm 注册为托管规则，动作为触发或解除告警
  - 数据转发
  - **周期聚合规则**由 scheduler 的 cron 驱动。rule 按原计划时刻和租户窗口请求 `data.QueryRuleAggregate`。SQL 只由 data 构造。P3 用于设备聚合告警，资产计算指标随 P7 接入
- **告警增强**：
  - 产品级模板 + 设备级阈值覆盖
  - P3 按显式父对象抑制，P4 增加按网关归属的自动父子关系（[网关与子设备](../design/p4-gateway.md)）
  - 风暴聚合
  - 升级与值班排班

### 5.10 多租户与权限

- **隔离**：
  - 数据层强制注入 `tenant_id`。
  - PG 开启 **RLS** 兜底：事务内 `SET LOCAL app.tenant_id`，应用账号不是表 owner。
  - TDengine 用标签过滤 + 按库路由；NATS subject 带租户；S3 key 带租户前缀。
- **认证**：
  - access token：JWT（EdDSA），15 分钟，带 kid。
  - refresh token：存哈希，每次轮换，检测到重放即吊销。
  - 携带 `perm_ver`，权限变更即时生效。
  - apigw 检查会话吊销表；push 按吊销广播断开连接（ADR-0045）。
- **授权**：
  - 权限码格式为 `{模块}:{资源}:{动作}`，声明在 proto option 上，CI 校验。
  - 每个服务的拦截器统一校验（零信任）。
  - 对象级权限（BOLA）在服务内校验。
- **数据权限**：
  - 范围：全部 / 本部门及下级 / 本部门 / 本人 / 自定义。
  - 支持"客户"层级（B2B2C）和资源授权。
- **三员分立**：系统管理员、安全管理员、审计管理员。P4 增加互斥校验，并由安全管理员在租户内任免安全管理员与审计管理员（ADR-0064）。
- **配额**：现有设备、产品数量上限在所属服务内用条件 UPDATE 原子扣减。P4 的限额由 iam 按套餐与租户覆盖值给出，扣减仍在资源所属服务，按资源选用条件 UPDATE、锁租户行后计数或近似计数（[配额与计量](../design/p4-quota.md)、ADR-0066）。
- **租户停用**：级联拒绝连接并踢线。

### 5.11 安全

- **密钥管理**：
  - 信封加密：KEK 由 KMS / OpenBao Transit 托管，开发环境用本地 keyring。
  - DEK 按租户隔离。
  - 加密范围：设备/产品密钥、AK secret、渠道凭据、中间 CA 私钥（在线环境仅 pki 持有，根 CA 私钥离线保管）。
- **egress 出站防护**：
  - `pkg/egress` 统一处理所有出站请求，包括 RTSP 代理。
  - 在 `Dialer.Control` 中按实际 IP 校验，防 DNS rebinding。
  - 重定向逐跳校验；出站请求带 HMAC 签名。
  - 出站工作负载单独部署，配合 NetworkPolicy。
- **脚本执行**：只在 script-runner 中运行。
  - 内建函数加固、超时中断、大小上限。
  - 按租户分池；脚本在受限的执行子进程中运行，超时或内存超限时只终止该子进程；出现异常即熔断并告警。
  - expr 设置 MaxNodes 和内存预算。
- **账号与传输**：
  - NATS / Valkey / PG / TDengine 每个服务独立账号，最小权限。
  - 设备侧 TLS / DTLS / mTLS；北向 HTTPS；服务间 mesh mTLS（同时补齐 TDengine 开源版缺失的传输加密）。
- **账号安全**：密码策略、锁定、验证码、TOTP（P4）、IP 白名单；AK/SK 签名 + nonce 防重放。
- **合规**：等保 2.0 三级、OWASP ASVS L2、PIPL 映射；STRIDE 威胁建模；许可证合规（TDengine/Loki/Grafana 等 AGPL 组件均以独立服务形式使用、不修改源码，并记录在案）。

### 5.12 可观测性（标准栈落地规范）

- **指标**：
  - 命名：`iot_<子系统>_<名称>_<单位>`，遵循 Prometheus 命名规范。
  - 覆盖 RED/USE 和业务指标：连接、消息速率、处理延迟、消费积压（KEDA 据此扩缩）、TDengine 写入、脚本耗时、指令 RTT、Job/OTA、定时器积压。
  - 用 exemplar 关联 traceId。
- **追踪**：
  - OTel 上下文经 gRPC / HTTP / NATS 头传播，一条设备消息可以从接入一路追到外部 sink。
  - Collector 做尾部采样：错误和慢请求全量保留。
- **日志**：
  - slog JSON 输出到 stdout，固定字段包括 trace_id / span_id / tenant_id / device_id。
  - 由 OTel Collector 采集写入 Loki；敏感字段经 LogValuer 脱敏。
- **交付物**：每个服务配齐 Grafana 看板（JSON 入库）、PrometheusRule 告警、SLO（Sloth）和 runbook。
- **业务与平台日志分开**：
  - 设备报文日志、规则执行记录属于产品功能，存 TDengine，通过 API 提供给租户。
  - 平台运行日志存 Loki，只给运维使用。

---

## 6. 功能清单（同时作为验收清单）

本节覆盖全部阶段。P3 的范围、依赖和逐项验收见[需求追溯](../design/p3.md#4-需求追溯)。后续阶段的动作在 P3 发布时显式拒绝。P4 的范围、不做的事与去向见 [P4 需求追溯](../design/p4.md#4-需求追溯)，设计已确定，尚未实施。

**iam**

- 租户：
  - 创建（同时初始化管理员与 TDengine 档位）、停用、注销（P4：可撤回的冷静期、级联清理与清除证明，`docs/design/p4-purge.md`）
  - 套餐、功能开关；按套餐与租户覆盖值给出配额（P4，`docs/design/p4-quota.md`）
  - 安全策略：MFA（P4）、密码策略、IP 白名单
- 用户与组织：
  - 用户：增删改查与批量导入（导入任务随 P4）、启用/禁用、重置、强制下线、会话管理
  - 部门/客户树
- 权限：
  - 角色、权限、菜单
  - 数据范围；资源授权（P4）
  - 三员分立：P1 提供内置角色，互斥校验与租户内任免随 P4
- 认证：
  - 密码 + 验证码 + 锁定
  - TOTP（P4）
  - OIDC / LDAP（首次登录自动开通，P4）
  - 刷新、吊销、JWKS
- 应用：AK/SK（范围、白名单、限流、轮换）
- 日志：审计日志（变更前后值）、登录日志，保留 ≥ 180 天，可查询；导出、归档、防篡改与失败操作审计随 P4
- 平台运营总览（P4）
- P4 部分的详细设计：`docs/design/p4-iam.md`
- 系统配置、字典，以及菜单与套餐的在线编辑：没有使用方，不提供（[P4 契约](../design/p4-contracts.md) §13 Q8，理由见 [P4 IAM 设计](../design/p4-iam.md) §3）

**product**

- 品类与标准模板
- 产品：
  - 增删改查、发布、复制
  - 节点类型：直连 / 网关 / 子设备 / 边缘 / 视频
  - 协议、数据格式、认证方式、动态注册与 JITP 开关
  - 心跳与离线防抖、校验模式、日志/调试开关（存储档位为租户级，由 iam 管理，见 `docs/design/product.md` §3）
- 物模型：草稿、发布、版本、回溯、导入导出；兼容性与行长预算检查
- 其他：Topic 类、解析脚本（调试运行）、LwM2M 映射、网络组件、云云对接适配（CTWing / OneNET）

**device**

- 设备管理：
  - 增删改查与批量创建、导入导出（异步）
  - 启用/禁用、删除与跨服务清理（P4，`docs/design/p4-purge.md`）
  - 密钥查看/重置（记审计）
  - 详情、昵称、位置、标签
- 检索与分组：
  - 检索 DSL：`product_key="x" AND tags.region="sh" AND state=STATE_ONLINE AND firmware_version<"1.2"`（字段与取值跟资源字段一致，`docs/design/device.md` §5.5），同时用于动态分组和 Job 目标
  - 静态 / 动态分组
- 拓扑（P4，`docs/design/p4-gateway.md`）
- 影子（version 乐观锁、delta、上线补发）、远程配置、设备文件、上报标签（P4，`docs/design/p4-device-ops.md`）
- 在线调试注入
- 动态注册：HTTPS 与 MQTT 两种方式，子设备由网关代为注册（P4，`docs/design/p4-credentials.md`）
- 认证上下文内部 API

**pki**

- CA 管理：平台根 CA / 中间 CA
- 设备证书：签发（CSR 或平台生成）、吊销与 CRL、到期提醒、在线轮换（P4）
- 租户 CA：注册（验证证书）、JITP（P4，`docs/design/p4-credentials.md`）

**connector**

- MQTT：
  - 3.1.1 / 5.0（TCP / TLS / WS / WSS），QoS 0/1/2
  - will 转为事件；MQTT5 全部属性
- 认证与会话：认证、ACL、会话、踢线；动态注册、JITP 与子设备会话（P4）
- HTTP：auth、上报、长轮询下行
- CoAP / DTLS：CID、Observe
- LwM2M：
  - 注册 / 更新 / 注销、Bootstrap
  - 读写执行、发现、写属性、创建删除
  - Observe / 组合 Observe、Send、队列模式
  - PSK / X.509
  - TLV / SenML JSON / SenML CBOR / LwM2M JSON / Text / Opaque
  - 对象 5（FOTA）
- 泛化 TCP / UDP：动态监听、拆包（分隔符 / 定长 / 长度字段 / 脚本）、JS 插件
- 云云对接 HTTP 推送入口
- 运行保护：限流、租户在线连接数配额（P4，`docs/design/p4-quota.md`）、黑名单、PROXY protocol、连接日志、优雅摘流、节点租约、管理 API

**processor**

- 处理流程：系统 Topic 全路由；透传解码；物模型校验；时间戳校正；设备重发去重
- 消息整理：补传打标；拆分批量上报（P2）与历史补传、网关打包消息（P4，`docs/design/p4-dataplane.md`）
- 设备请求与设备日志（P4，ADR-0056）：请求核对形式后转发给属主服务，由属主应答；日志校验后写入 EVENTS
- 连接状态：产出上下线事件，经 scheduler 完成离线防抖
- 输出：发布事件、回复设备、实时推送；直接应答 NTP（P4）；产生 TRACE
- 脚本熔断的人工干预入口（平台管理员）
- 计量与配额：按租户累计当日消息、字节与数据点，检查日配额（P4，ADR-0066）

**data**

- writer：
  - TDengine 写入：属性、扩展属性、事件、状态、指令、Job、OTA、报文、执行记录、计量
  - 最新值写 Valkey
  - TDengine schema 演进
  - 消费者相互独立，可分别扩缩
- 属性查询：
  - 最新值（支持批量）、原始数据（游标分页）
  - 窗口聚合：avg / min / max / sum / count / first / last / twa / spread / diff
  - 插值、多设备对比、轨迹回放
- **状态分析**：运行 / 停机 / 状态持续时长，基于状态窗口、事件窗口和计数窗口
- 日志与流水：事件、指令、规则执行、报文、连接与上下线；设备日志、Job、OTA（P4）。告警流水的权威查询及导出由 alarm 提供
- 排查：按 mid 查全链路；用保存的原始报文重算历史（P4，不经过上行与事件流，ADR-0057）；DLQ 查看 / 重放 / 丢弃
- 统计与计量（P4，`docs/design/p4-quota.md`）：首页概览、产品统计、Top N；租户日用量与套餐使用率。金额归 P10 商业化
- 导出与汇总：异步导出（CSV / Excel → S3）、仪表盘配置存储（P4）、降采样汇总任务

**command**

- 指令类型：属性读写、服务调用（同步 / 异步）、透传、自定义 Topic、广播
- 离线缓存：TTL、上限、覆盖策略
- 指令管理：取消、QoS 回执、结果事件；指令记录保留 30 天，更早的流水由 data-api 查询 `cmd_log`
- 透传产品下行编码；脚本熔断的人工干预入口（平台管理员）
- **Jobs 引擎**（P4）：
  - 目标：列表 / 分组 / 产品 / DSL / CSV
  - 类型：属性 / 服务 / 消息 / 配置 / 影子 / OTA
  - 调度：立即、定时、持续型
  - 执行控制：分阶段放行、速率、在途上限、超时、重试；失败率超阈值自动暂停
  - 操作：暂停 / 恢复 / 取消
  - 状态：QUEUED → IN_PROGRESS → SUCCEEDED / FAILED / TIMED_OUT / REJECTED / CANCELED，可看明细与统计
  - 详细设计：`docs/design/p4-jobs.md`

**scheduler**

- 定时类型：延迟、超时（P2）；持续时长、cron（带时区，P3）
- 定时操作：按版本登记与取消（P2）；查询（P3，按 rule 的需要）
- 可靠性：16 个分片与租约、副本间均衡、in-flight 回收、幂等投递
- 配额：每个（登记方, 租户）的未结束定时器上限
- 可观测：积压与延迟指标

**script**

- decode / encode / transform 批量执行，草稿脚本运行
- goja 在受限的执行子进程中运行：内建函数白名单，单条 50 ms，编译、内存、输出与源码大小上限
- 按租户哈希分池，每租户并发与字节配额
- 按租户 × 产品 × 脚本版本熔断隔离与告警

**rule**

- 数据转发：
  - 源：消息类型 × 范围
  - 处理：expr 过滤、模板 / 脚本转换
  - 目的地：
    - HTTP、Kafka、RabbitMQ、MQTT、NATS
    - Redis、PostgreSQL、MySQL、TDengine（外部实例）
    - ClickHouse、Elasticsearch、InfluxDB
    - S3 归档、回写设备 Topic（M2M）
  - 托管订阅队列：消费组、ack、积压
  - 运维：连接测试、重试与 DLQ、熔断、启停、统计
- 场景联动：
  - 触发：属性、事件、上下线、指令结果、告警、cron、手动、入站 Webhook、围栏、周期聚合
  - 条件：AND / OR、时间段、持续时长、防抖、跨设备状态
  - 动作：
    - 设备控制
    - 通知
    - 告警触发 / 解除
    - 延迟
    - 执行或启停场景
    - Webhook
    - 写影子期望值（P4，与设备影子一起交付）
    - 发布 Topic
    - 写资产指标（P7）
  - 编排：if / else-if 分支；串行 / 并行
  - 运行控制：生效时段、冷却期、频率上限
  - 记录与调试：执行记录、调试与试运行

**alarm**

- 告警配置：
  - 基本信息：等级 1–5；目标为产品 / 设备 / 分组 / 资产 / 平台
  - 规则：模板 + 设备级覆盖；类型含阈值、事件、离线时长、SQL 周期聚合、场景触发
  - 判定参数：窗口、自动恢复条件、去重键
  - 处置策略：通知、静默、升级
- 告警实例：状态机（触发 → 计数 → 确认 → 处理记录 → 清除 → 关闭），带流水
- 降噪：拓扑抑制、风暴聚合
- 值班排班
- 统计：等级、产品、趋势、Top N、MTTA / MTTR；支持导出、按资产子树查询
- 平台安全告警：认证失败突增、连接抖动、证书将到期、配额逼近上限；P4 增加注册异常、租户 CA 将到期与其余配额
- 实时推送

**notify**

- 渠道：邮件、阿里云 / 腾讯云短信、阿里云语音、钉钉 / 飞书 / 企微机器人、Webhook、站内信；渠道连接测试
- 模板：变量、多语言、预览
- 接收人：用户 / 角色 / 部门 / 值班组 / 外部地址；订阅偏好
- 发送策略：重试、限流、合并窗口、免打扰
- 记录、站内信、公告；账号凭据变化的站内信（P4）

**ota**

- 升级包：预签名直传，完成后由平台核对内容；SHA256，`MD5` 仅兼容旧设备且不签名；平台签名绑定产品、模块、版本、差分源版本、大小与摘要（ADR-0062）；多模块；差分包
- 验证：通过测试设备验证后才能发起批量升级
- 批量升级（基于 Jobs）：
  - 目标：全部 / 指定 / 分组 / 标签 / 版本 / CSV
  - 动态模式（持续型 Job）。版本条件用任务参数 `source_versions` 在放行时判断，不作为持续型任务的目标条件
  - 策略：灰度、时间窗口、速率、超时、重试；失败率超阈值自动暂停
- 下载：HTTP 预签名 / CDN 或 MQTT 分片；以设备上报的新版本判定成功
- 扩展场景：子设备升级（P4）、LwM2M 对象 5（P6）、edge-agent 升级（P8）
- 详细设计：`docs/design/ota.md`（P4）

**asset**

- 资产模型：类型（自定义 schema）、资产树（增删改查 / 移动）
- 关联：设备绑定、类型化有向关系
- 子树统计：设备数、在线数、告警数
- 电子围栏：多边形 / 圆形，产生进出事件
- 计算指标：以托管 SQL 周期规则实现，结果写入 `asset_metric_*`，可查历史

**edge**

- 节点管理：绑定、激活、状态与资源指标
- 驱动与点位：
  - Modbus TCP / RTU：寄存器、类型、字节序、缩放、轮询
  - OPC UA：端点、安全策略、节点、订阅
  - 点位与物模型映射及写回
- 下发与同步：边缘规则下发；配置包版本化，下发后回报生效状态
- 远程运维：重启、日志拉取、agent 升级；安全隧道（WebSocket 中继，SSH / 端口转发，全程审计）
- **edge-agent**：
  - 上云链路、本地 broker、驱动、本地规则
  - 断网缓存：bbolt，有上限，恢复后经 history Topic 补传
  - 配置应用、健康上报
  - A/B 签名升级，失败自动回滚
  - 隧道客户端

**video**

- GB28181-2016 / 2022 信令：
  - 注册（摘要认证）、心跳、目录查询与订阅、设备信息 / 状态
  - 点播（UDP / TCP 主动与被动）、回放、下载、倍速与拖动
  - PTZ / 预置位 / 巡航、录像查询
  - 报警订阅（接入平台告警）、位置订阅（接入轨迹）
  - 语音广播（可选）
- SIP 部署：按设备路由，源 IP 亲和，会话状态外置
- 流媒体：
  - 媒体节点调度、按需拉流、无人观看自动关闭
  - 播放鉴权、多协议播放地址
- 其他接入：ONVIF、RTSP / RTMP 代理
- 云录像：计划 → 切片 → S3 → 索引 → 回放 → 按期清理
- 国标级联：向上注册、目录推送、点播转发
- 设备中心同步：视频设备登记与状态同步

**apigw / push**

- apigw：
  - 路由转码、OpenAPI 聚合 + Swagger UI
  - CORS、请求体与超时限制
  - 认证、内部 principal 令牌（60 秒）
  - 分层限流：IP / 用户 / 租户 / 应用
  - 幂等、统一错误、i18n（中 / 英）、访问日志
- push（[设计](../design/push.md)）：
  - WebSocket 与 SSE 端点，由 Ingress 直接转发，不经 apigw
  - 用户令牌认证与连接内更换令牌；按更新类型的权限码与设备可见性两级过滤
  - 会话吊销、租户停用与用户授权变化广播到每个副本，约 5 秒内关闭连接或要求换令牌（ADR-0045）
  - 按设备列表订阅属性、状态、指令结果；推送导入导出与 DLQ 批量重放的任务状态，P4 增加批量任务、用户导入、日志导出与报文重算
  - 心跳、有界发送队列、慢消费者保护与丢失通知

---

## 7. 工程规范（大公司开发规范，落地为 `docs/standards/` + CI 门禁）

### 7.1 代码规范

- **基准**：Uber Go Style Guide + Google Go Style Guide + Effective Go。
- **格式化**：gofumpt + goimports（本地前缀 `github.com/linxin2429/Starling`）。
- **golangci-lint v2**：

  | 类别 | 启用项 |
  |---|---|
  | 正确性 | errcheck、govet、staticcheck、bodyclose、sqlclosecheck、rowserrcheck、contextcheck、errorlint、nilerr、exhaustive、noctx |
  | 安全 | gosec |
  | 风格与质量 | revive、gocritic、misspell、unparam、prealloc、copyloopvar、nolintlint |
  | 复杂度上限 | gocognit ≤ 20、cyclop ≤ 15、funlen ≤ 80 行、lll ≤ 120 |
  | 依赖约束 | depguard |
  | 禁用项（forbidigo） | `fmt.Print*`、标准库 `log`、biz 层 panic |

- **编码约定**：
  - ctx 作为第一个参数；错误用 `%w` 包装，禁止吞错。
  - 每个 goroutine 都有明确的所有者（errgroup）。
  - 禁止全局可变状态；接口定义在使用方；通过 `clock` 注入时间。
  - 注释用中文，标识符用英文；导出符号必须写文档注释。

### 7.2 分层与依赖约束（参考 Kratos）

```text
services/<svc>/
  cmd/<svc>/  main 入口：serve / migrate / version 子命令
  server/     公开：装配（手动 DI）、gRPC/HTTP/消费者注册、生命周期（供 allinone 复用）
  conf/       公开：配置结构、默认值、校验
  internal/
    service/  传输层：gRPC handler、MQ consumer（DTO↔领域、参数校验）
    biz/      领域层：实体/值对象/用例/仓储接口/领域事件（不依赖 proto/pgx/gorm/redis/nats/grpc/taos）
    data/     数据层：仓储实现（GORM 模型与查询）、Valkey、NATS、外部客户端、migrations/
```

- 依赖方向固定为 `service → biz ← data`，由 depguard 强制检查。
- 跨服务只能通过两种方式：gRPC 生成的客户端，或 `api/iot/event` 中的事件契约。
- 禁止引用其他服务的 `internal` 包。

### 7.3 API 规范（Google AIP）

- **资源与方法**：
  - 路径：`/api/v1/{复数}/{id}`。
  - 自定义方法用 `:verb`，批量操作用 `:batchXxx`。
  - 更新用 PATCH + field_mask，用 etag 做乐观锁。
  - 长任务返回 Job 资源（LRO 模式）。
  - 幂等：`request_id` 或 `Idempotency-Key`。
- **JSON 约定**：
  - 字段用 lowerCamelCase。
  - int64 和枚举一律输出为字符串；枚举以 `*_UNSPECIFIED=0` 开头。
  - 时间用 RFC3339，时序点用毫秒时间戳。
- **分页**：
  - 管理列表：page / page_size，上限 500，返回 total。
  - 日志和时序：page_token 游标。
- **错误（AIP-193）**：
  - gRPC 返回 status + ErrorInfo。
  - HTTP 统一返回 `{code, reason, message, requestId, details}`。
  - reason 定义在 proto 枚举中，由自研 `protoc-gen-go-errors` 生成辅助函数和错误码文档。
  - 错误信息支持中英文。
- **契约检查**：buf lint + api-linter + buf breaking 全部作为 CI 门禁。

### 7.4 日志规范

- **格式**：slog JSON，固定字段包括 service、version、env、trace_id、span_id、request_id、tenant_id、user_id、device_id。
- **错误记录**：只在边界处记一次。
- **安全与性能**：用 LogValuer 脱敏；高频路径采样。
- **分工**：apigw 只产生访问日志（代租户的非审计方法除外：由 apigw 补写业务审计，ADR-0032）；业务审计由各服务通过 outbox 发出，没有 PostgreSQL 的服务对登记过的写操作同步发布（ADR-0043）。

### 7.5 数据库规范（参考《阿里巴巴开发手册》数据库规约）

**PostgreSQL**

- **命名与必备列**：
  - 表名、列名用 snake_case。
  - 必备列：`id uuid`、`tenant_id`、`created_at`、`updated_at`、`created_by`、`updated_by`；按需加 `deleted_at` / `revision`。
  - 索引命名前缀为 `pk_` / `uk_` / `idx_`；软删除表的唯一约束用部分唯一索引。
- **约束与安全**：
  - 禁止物理外键和级联，由应用层保证一致性，另有巡检任务兜底。
  - 开启 RLS；每个表、每个列都要有 COMMENT。
- **查询**：
  - 禁止 `SELECT *`（GORM 固定开启 `QueryFields`）；全部使用参数化查询；列表强制分页上限。
  - 设置 statement_timeout 和 lock_timeout。
- **迁移**：
  - goose 管理，文件名为 `YYYYMMDDHHMMSS_desc.sql`。
  - 生产环境只前滚，采用 expand/contract 并兼容 N-1 版本；建索引用 CONCURRENTLY。
  - squawk 检查迁移脚本，禁止 GORM 自动迁移（ADR-0029）；迁移由 K8s Job 执行。
- **字段类型**：敏感字段存为 `*_cipher` + `key_version`；时间一律用 timestamptz（UTC）。

**TDengine**

- **命名**：超级表 / 列 / 标签用 snake_case，属性列加前缀 `c_`，以避开保留字。
- **标签**：只放不可变 ID。
- **DDL 管理**：只允许 data 服务的 schema 管理器执行，所有 DDL 都要记录审计。
- **查询约束**：必须带时间范围、`tenant_id` 条件和 LIMIT。
- **库参数**：库参数变更以版本化脚本管理，脚本由 `iotctl` 执行。

### 7.6 配置规范

- 遵循 12-Factor：YAML 默认值 → 环境变量 `IOT_<SVC>_<KEY>` → Secret 文件，后者覆盖前者。
- 启动时校验配置；生产环境检测到默认密钥则拒绝启动。
- 配置文档自动生成。

### 7.7 Git 与协作

- **分支**：
  - 主干开发，`main` 设为受保护分支。
  - 功能分支前缀：`feat/`、`fix/`、`refactor/`、`docs/`、`chore/`、`perf/`、`test/`。
- **合并**：PR + CODEOWNERS 评审，Squash Merge。
- **版本**：热修复用 `release/x.y` 分支；版本号遵循 SemVer。
- **提交**：Conventional Commits，scope 为服务名或 pkg 名；header 用英文，正文用中文详细说明改动。
- **lefthook 钩子**：gofumpt、buf format、gitleaks、改动记录检查、提交信息校验（golangci-lint 由 `make ci` 执行）。
- **模板**：
  - PR 模板包含：变更说明、测试证据、风险与回滚、关联 ADR。
  - 提供 Issue 模板。
- **变更日志**：用 git-cliff 生成 CHANGELOG。

### 7.8 CI 质量门禁（GitHub Actions；本地可用 `make ci` 等价执行）

| 门禁 | 内容 |
|---|---|
| lint | golangci-lint、buf lint/breaking、api-linter、生成代码漂移检查、hadolint、helm lint、squawk、gitleaks |
| **docs-lint** | Markdown lint；所有 ```` ```mermaid ```` 代码块用 mermaid-cli 渲染校验 |
| test | `go test -race -shuffle=on`；变更行覆盖率 ≥ 80%，biz ≥ 70%，pkg / protocol / sdk ≥ 80% |
| integration | testcontainers：PG / Valkey / NATS / TDengine / SeaweedFS |
| security | govulncheck；trivy（HIGH/CRITICAL 阻断）；go-licenses；syft 生成 SBOM；cosign 签名 |
| build | 多架构镜像（amd64/arm64），ldflags 注入版本 |
| e2e | compose 全栈；主干每次合并和夜间各跑一次 |

### 7.9 测试分层

| 层级 | 要求 |
|---|---|
| 单元 | 表驱动；禁止 sleep；时钟可控 |
| fuzz | 解析器、TSL、ACL、DSL、拆包器 |
| 集成 | 真实依赖 |
| 契约 | proto 与事件 |
| e2e | 模拟器 + REST |
| 互通 | Leshan、Anjay、GB28181、paho |
| 压测 | — |
| 混沌 | toxiproxy + kill |
| 安全 | 越权矩阵、ZAP |

### 7.10 文档规范（**所有图一律使用 Mermaid**）

- **图的类型统一**：
  - 架构 / 部署 / C4 → `flowchart`（使用 subgraph）
  - 交互链路 → `sequenceDiagram`
  - 状态机（设备生命周期、告警、Job/OTA 执行、会话）→ `stateDiagram-v2`
  - 数据模型（PG 表、TDengine 超级表）→ `erDiagram`
  - 路线图 → `gantt`
- **禁止外链图片和手绘截图**；所有图都在 CI 中渲染校验。
- **目录结构**：

  | 目录 / 文件 | 内容 |
  |---|---|
  | `docs/adr/` | ADR（MADR 模板） |
  | `docs/architecture/` | C4 各层级（Mermaid） |
  | `docs/design/<svc>.md` | 背景、目标、非目标、架构、数据模型、API、事件、容量、可靠性、安全、监控告警、发布回滚 |
  | `docs/protocol/` | 设备接入协议 |
  | `docs/api/` | OpenAPI + 错误码目录（自动生成） |
  | `docs/ops/` | 部署、容量、内核调优、备份恢复、升级回滚、runbook |
  | `docs/security/` | STRIDE / ASVS / 等保映射、许可证清单 |
  | `docs/standards/` | 开发规范 |
  | 根目录 | README、CONTRIBUTING、SECURITY |

### 7.11 服务完成定义（DoD）

一个服务要满足以下全部条件才算完成：

- proto 带校验、权限注解和注释
- biz 单测达标，data 层有集成测试
- 迁移脚本带注释
- 指标、追踪、日志、健康检查齐备
- 有 Helm 模板、看板、告警规则和 SLO
- 有设计文档（含 Mermaid 图）和 runbook
- e2e 场景通过

---

## 8. 仓库结构

> 2026-11-07 更新：按仓库所有者要求改为**多模块工作区**（每个组件一个独立 Go module），详见 ADR-0002；Go 版本升级为 1.27（ADR-0003）。

```text
Starling/
├── go.work                      # 多模块工作区（tools 不加入）
├── api/                         # [模块] proto/iot/<domain>/v1 + gen/go、gen/openapi（生成代码入库 + 漂移检查）
├── pkg/                         # [模块] 基础设施共享库：app conf log otelx grpcx httpx errorx authn authz crypto clock
│                                #   idgen pagination db tdx cache mq leader ratelimit egress session latest downlink …
├── protocol/                    # [模块] 设备协议轻量库：alink topic tsl dsl lwm2m gb28181（禁止重型依赖）
├── sdk/device-go/               # [模块] Go 设备 SDK
├── services/<svc>/              # [模块] 19 个服务各一个模块
│   ├── cmd/<svc>/main.go        #   入口：serve / migrate / version
│   ├── server/  conf/           #   公开：装配入口与配置结构（供 allinone 复用）
│   └── internal/{service,biz,data}/
├── apps/{edge-agent,simulator,iotctl,allinone}/   # [模块] 各一个模块
├── test/                        # [模块] e2e / integration / load / interop / chaos / spike
├── tools/                       # [独立模块] 第三方开发工具 + archcheck / covercheck / protoc-gen-go-errors
├── deploy/{docker,compose,helm/starling,nats,tdengine,observability/…,zlm}/
├── configs/  docs/  scripts/
└── Makefile  AGENTS.md  CLAUDE.md  .golangci.yml  lefthook.yml  .commitlint.yaml  .markdownlint-cli2.yaml …
```

**模块规则**

- 本地模块依赖用 `replace` 指向相对路径；依赖矩阵由 `make lint-arch`（archcheck）校验，矩阵见[分层与模块规范](../standards/layering.md)第 2 节。
- `go` 版本全仓统一为 `go 1.27.5`，不写 `toolchain` 行（ADR-0024）。
- 开发工具统一编译到 `.cache/tools/bin`（`make tools`），不污染业务模块依赖图。
- 所有服务共用一个 Dockerfile（多阶段、`CGO_ENABLED=0`、distroless nonroot、只读根文件系统）。构建时按服务只拷贝其依赖的模块，在 `GOWORK=off` 下构建。

**关键文件**（P0 起建立）

| 文件 | 用途 |
|---|---|
| `AGENTS.md` | 仓库工作约定（改动记录、ADR、Mermaid、模块规则） |
| `docs/adr/*` | ADR：多模块、Go 1.27、TDengine、NATS、mochi、手动 DI、无外键、UUIDv7、可观测性栈等 |
| `docs/protocol/device-protocol-v1.md` | 设备接入协议 |
| `api/proto/iot/common/v1/annotations.proto` | 公共注解（权限、审计） |
| `api/proto/iot/event/v1/*.proto` | 事件契约 |
| `pkg/mq` | 消息总线封装 |
| `pkg/tdx` | TDengine 访问封装 |
| `pkg/session` | 会话注册表的键构造、编解码与只读访问 |
| `services/connector/internal/biz/session`、`internal/data/registry` | 本地会话表与会话编排；注册表写入（Lua） |
| `deploy/compose/docker-compose.yaml` | 本地全栈环境 |

---

## 9. 部署与运维

**开发 / 演示**

- 全栈运行在 `deploy/compose`：
  - 依赖（单节点）：PG、Valkey、NATS、TDengine + taosAdapter、SeaweedFS、ZLMediaKit
  - 可观测性：OTel Collector、Prometheus、Alertmanager、Grafana、Loki、Tempo
  - 全部业务服务（simulator 在宿主机上运行，不是 compose 服务）
- 常用命令：`make up`、`make seed`、`make e2e`。

**生产（Helm Chart `starling`）**

| 方面 | 方案 |
|---|---|
| 工作负载 | 每个部署单元一个 Deployment |
| 设备接入 | connector 用 LoadBalancer + PROXY protocol（1883/8883/8083/8084、UDP 5683/5684、泛化端口） |
| 视频 | video 的 SIP 走源 IP 亲和；ZLM 用 hostNetwork |
| 弹性与可用性 | HPA（CPU，以及 KEDA 依据 NATS 积压扩缩）、PDB、反亲和、拓扑分布；优先级：connector / processor 最高 |
| 网络 | NetworkPolicy：TDengine 只放行 data 与 `iotctl` Job，data-writer 与 `iotctl` Job 只能访问写入用的 taosAdapter，data-api 只能访问其专用 taosAdapter；出站工作负载另行受限；SeaweedFS 的 filer、master 与卷服务器端口不对业务网络开放，直接访问它们可以绕过对象锁（P4，ADR-0065） |
| 密钥与配置 | ExternalSecrets |
| 监控与迁移 | ServiceMonitor / PodMonitor；迁移用 Helm hook Job |
| 依赖组件 | 示例 values 覆盖 CloudNativePG、NATS 官方 Chart、TDengine（StatefulSet 3+ dnode + 写入用与 data-api 专用两组 taosAdapter Deployment）、Valkey、kube-prometheus-stack + Thanos、Loki、Tempo、OpenTelemetry Operator / Collector |

**容量规划**（百万级初始估算，需以压测校准）

| 组件 | 规格 |
|---|---|
| connector | 每节点约 8 万连接，共 15 节点（8C16G） |
| processor | 8–10 个（4C8G）；超过 4 个副本前按 MQ-53 重新核算各消费者的 MaxAckPending（processor 设计第 10 节） |
| NATS | 5 节点（8C32G NVMe），P=8 |
| Valkey | 6 分片主从 |
| TDengine | 3–6 dnode（16C64G NVMe）；VGROUPS 按 dnode × 核数规划；约 500 万子表；写入峰值 10 万行/秒（余量很大）；压缩后约 15GB/天 |
| PG | 1 主 2 从 |

内核调优：文件句柄、somaxconn、端口范围、TCP 内存、conntrack。

**备份恢复**

- PG：PITR。
- TDengine：卷快照（CSI），并用 taosdump 做逻辑备份。
- NATS：流备份。
- Loki / Tempo / Thanos：数据在 S3，开启版本化。
- 定期做恢复演练。

**发布与运维**

- 发布：迁移先行（expand/contract），滚动升级，按服务灰度，配套回滚手册。
- TDengine 升级：若版本要求整集群停机，在维护窗口执行，期间由 EVENTS 缓冲写入；维护窗口必须明显短于有效缓冲时长（「MaxBytes ÷ 峰值入流速率」与 MaxAge 24 小时中的较小者，ADR-0019 约定 11、TD-04、TD-36）。
- SLO：平台 SLO + 错误预算告警。

---

## 10. 分阶段实施

每个阶段都要求可运行、可验收；验收通过后在本地提交。

| 阶段 | 范围 | 验收标准 |
|---|---|---|
| **P0 工程基座 + 技术验证** | 仓库骨架；规范文档与 ADR（Mermaid）；工具链；lint/buf/errors 插件；pkg 基础库（app/conf/log/otelx/grpcx/errorx/db/tdx/cache/mq/outbox/inbox/leader/crypto/authn/authz/egress/idgen/clock）；compose 依赖与可观测栈；GitHub Actions（含 docs-lint）；iotctl 骨架。**四项技术验证**：①mochi 等 JetStream 确认后再回 PUBACK，并实现跨节点踢线；②go-coap v3 LwM2M 与 Leshan 互通；③sipgo + ZLMediaKit 完成 GB28181 点播；④TDengine STMT2（ws/unified）批写吞吐、自动建子表、在负载下 ADD COLUMN、复合主键幂等 | `make ci` 全绿；依赖全部 healthy；示例服务的指标、追踪、日志能在 Grafana 中互相关联跳转；四份验证报告写入 ADR |
| **P1 身份与模型** | iam 核心；apigw；product；device 核心；pki 基础 | e2e：登录、RBAC、数据权限、BOLA、AK/SK、限流；物模型发布、兼容性与行长预算检查；导入任务；证书签发与吊销 |
| **P2 核心数据链路** | connector-mqtt、processor、data（writer + api）、command 基础、scheduler、script-runner、push、Go SDK + simulator | **本机 10 万连接 + 1 万 msg/s 持续 30 分钟零丢失**；kill -9 后无幽灵在线；重投保持幂等；TDengine 宕机期间链路不阻塞，恢复后补写完整；脚本资源耗尽时被隔离 |
| **P3 规则 / 告警 / 通知** | [rule、alarm、notify](../design/p3.md) 及 data、scheduler、push、授权、指令与隔离接入。含 eval、sink、egress 和托管订阅 | sink 故障只影响对应租户；告警风暴演练通过；SSRF / DNS rebinding 被拦截；通知实际送达。见[验收证据](../design/p3-acceptance.md) |
| **P4 设备运维能力** | [设计](../design/p4.md)已确定，尚未实施：[网关子设备](../design/p4-gateway.md)、[证书轮换 / JITP / CA 注册、动态注册](../design/p4-credentials.md)、[影子、远程配置、文件、上报标签](../design/p4-device-ops.md)、[NTP、设备日志、历史补传、报文重算](../design/p4-dataplane.md)、[Jobs](../design/p4-jobs.md)、[OTA](../design/ota.md)、[IAM 全量](../design/p4-iam.md)、[配额、计量、统计与仪表盘](../design/p4-quota.md)、[设备与产品清理、租户注销](../design/p4-purge.md) | 越权矩阵、ZAP、OTA 失败率熔断演练、注销级联清理（含 TDengine 子表）。见[验收设计](../design/p4-acceptance.md) |
| **P5 生产化** | Helm 全量与依赖 values、HA 部署、备份恢复、升级回滚、看板 / 告警 / SLO / runbook、混沌测试、百万级压测方案与本机基线报告、安全评审 | 演练报告：故障注入零丢失、恢复时间达标；无高危漏洞；升级回滚通过 |
| **P6 多协议扩展** | connector-http；connector-coap + LwM2M 全功能；connector-tcp；云云对接 | Leshan / Anjay 互通；各协议上下行；休眠态正确 |
| **P7 资产与空间** | asset、告警资产传播、资产维度数据权限 | 子树统计；围栏触发场景；计算指标写入 TDengine |
| **P8 边缘** | edge、edge-agent、安全隧道 | Modbus / OPC UA 数据上云；断网补传；离线规则；隧道 SSH；升级回滚 |
| **P9 视频** | video 全功能 + ZLMediaKit + ONVIF + 云录像 + 级联 | 注册、目录、点播、回放、PTZ、报警入平台；级联到第二实例 |
| **P10 增值与发布** | 计费账单（不含支付）、License、国密 TLCP（可选）、JT/T 808 插件、allinone、文档终稿、v1.0.0 | 回归全绿；发布物齐全：镜像、Chart、SBOM、签名、CHANGELOG |

**P2 范围边界**（P2 各服务之间的共享契约见 `docs/design/data-plane.md`，其 §3.2 列出全部后移项与 P2 的拒绝行为）：

| 后移项 | 承接阶段 | P2 的行为 |
|---|---|---|
| command 通用 Jobs 引擎（设备群批量操作） | P4，与 OTA 同批，见 [Jobs](../design/p4-jobs.md) | 只支持单设备指令与按产品广播 |
| data 状态分析、插值、异步导出、降采样 | P3（降采样依赖 scheduler cron） | 只提供最新值、原始数据、窗口聚合与流水查询，按 mid 查全链路，DLQ 查看、重放与丢弃 |
| data 统计计量、仪表盘配置、设备日志、报文重算、删除后的数据清理 | P4，见[配额与计量](../design/p4-quota.md)、[数据面](../design/p4-dataplane.md)、[清理与注销](../design/p4-purge.md) | 清理功能上线前，已删除设备的数据按 KEEP 过期；上线后由同一流程补清 |
| push 告警、站内信 | P3（随 alarm、notify） | 只推送属性、状态、指令结果，以及 device 导入导出与 data-api DLQ 批量重放的任务状态 |
| 设备日志 `thing/log/post`、历史补传 `thing/history/post` | P4，见[数据面](../design/p4-dataplane.md) | 日志：产品未开启回 412，开启回 501；历史补传回 501 |
| NTP | P4，见[数据面](../design/p4-dataplane.md) | 不应答，计数；应答路径已在 P2 冻结 |
| 租户日消息配额（6900） | P4，见[配额与计量](../design/p4-quota.md) | 不检查 |
| 租户在线连接数配额（协议 §11.6，CONNACK 0x97 / 0x03） | P4，见[配额与计量](../design/p4-quota.md) | connector 不计数、不检查；租户停用仍按 P2 的停用处置回 0x97 / 0x03 |
| 定时器 cron、持续时长与查询接口 | P3（随 rule） | scheduler 只提供一次性定时器的登记与取消；排障使用只读账号与 runbook |
| connector 管理 API 的节点列表、连接统计、黑名单管理 | P5 | 只提供单设备的会话查询与踢线；节点与连接统计看指标与看板，黑名单使用部署文件 |

**执行方式**

1. 每个阶段先冻结 proto、事件 schema、共享 pkg，并完成设计文档（含 Mermaid 图）。
2. 按服务并行开发：相互独立的服务交给子代理分目录实现，主线负责集成。
3. 按 §11 验证，通过后本地提交。

---

## 11. 验证方案

**每阶段固定流程**

1. `make ci`：lint + docs-lint + 单测（-race）+ 覆盖率
2. `make test-integration`
3. `make up && make e2e`

**e2e 主线**（`test/e2e`），依次覆盖：

1. 建租户、产品/物模型、设备
2. 模拟器上线（四种认证 + 子设备）→ 上报；P2 为一机一密与 X.509，动态注册、JITP 与子设备随 P4
3. 查询：历史、聚合、状态窗口、最新值、事件；按 mid 查全链路
4. 实时推送、属性设置、同步调用
5. 离线补发、场景告警、通知送达
6. Job / OTA
7. 断网补传
8. 互通：LwM2M、GB28181、边缘

**压测**

- 本机（WSL2，多 loopback 源地址）：10 万连接 + 1 万 msg/s 持续 30 分钟，处理延迟 P99 < 1s，零丢失。
- 集群：100 万连接 / 10 万 msg/s，方案见 `docs/ops/load-test.md`。

**混沌**

- 手段：用 toxiproxy 注入延迟与分区；分别 kill connector、processor、NATS 单节点、TDengine 单个 dnode（三副本应无感；单独 kill dnode、taosAdapter 保持运行，定位 ADR-0019 记录的单批停顿来源）、Valkey 主节点。
- 验证：至少一次语义成立、无幽灵在线、可自动恢复。

**安全**

- 用例：越权、租户隔离（含 RLS 兜底）、SSRF、脚本沙箱。
- 扫描：ZAP、govulncheck、trivy。

**可观测性验收**

- 任取一条设备消息，能在 Grafana 中从指标 exemplar 跳到 Tempo 追踪，再跳到 Loki 日志。

---

## 12. 风险与对策

| 风险 | 对策 |
|---|---|
| mochi 上游停滞（v2.7.9 的 inflight 缺陷没有可用的上游修复） | 按 ADR-0020 fork 到 `third_party/mochi-mqtt`，只打最小补丁并为 `packets` 解码器补 fuzz 测试；适配层隔离；每月人工比对上游 `main` 与 `release/2.8.0` 并分诊，安全修复按 SEC-91 时限移植，补丁向上游提 PR；做 paho 互通测试与三副本压测 |
| TDengine 开源版缺少传输/静态加密、审计、IP 白名单 | mesh mTLS、磁盘加密、NetworkPolicy、应用层审计；如有合规硬性要求，可评估企业版 |
| TDengine 部分版本升级需全集群停机 | 选在维护窗口，窗口明显短于 EVENTS 有效缓冲时长（MaxBytes ÷ 峰值入流速率与 MaxAge 24 小时取小，TD-04、TD-36）；每次升级前先读发布说明，演练回滚 |
| TDengine 行长、列数上限 | 物模型发布时校验行长预算；超长属性写入扩展表 |
| TDengine 流计算成熟度 | 降采样默认用应用层任务；流计算单独验证后再作可选优化 |
| 子表数量大（约 500 万） | VGROUPS 规划；监控 mnode/vnode 指标；租户按档位分库 |
| LwM2M / GB28181 协议复杂 | 底层用成熟库；P0 验证；做互通测试和 fuzz |
| goja 资源耗尽 | 进程隔离、内建函数加固、按租户分池、熔断 |
| 定时器规模（大面积离线时瞬时产生百万级定时器） | 分片 + 批量处理；惰性取消（到点后检查状态）；监控积压 |
| AGPL 组件（TDengine / Grafana / Loki / Tempo） | 均以独立服务形式部署、不修改源码；在许可证清单中登记 |
| 工程体量极大 | 契约先行、共享库、并行开发、每阶段可运行验收、核心优先 |
| 本机资源限制压测规模 | 本机出基线；集群压测方案写入文档 |
