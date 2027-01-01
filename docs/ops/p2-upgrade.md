# 从 P1 升级到 P2

适用于已有 iam、apigw、product、device、pki 的环境。全新安装按 [Helm 部署手册](../../deploy/helm/starling/README.md) 单独执行空库引导。P2 增加七个服务，默认将 data 拆为读写两个单元，script 拆为两个池，共十四个常驻工作负载。

本阶段设备接入只开放 MQTT。动态注册、JITP、网关子设备、其他协议接入和 cron 定时器见[后续阶段范围](../design/data-plane.md#32-后移项与承接阶段)。仓库中的设备 Go SDK 可配合模拟器使用，对外发布的模块版本和工具链支持按 [0123](../0123-p2-open-questions-decided.md) 另行确定。

升级前先改调用方，清点租户自定义管理角色，保存当前镜像摘要、配置版本、授权、库版本和消息积压基线。**放行真实流量前，逐分区核实 EVENTS 消费者。生产上线 data-api 前，完成第 4 节的隔离验证。** 模板检查、探针和本地冒烟只覆盖其中一部分。

## 1. 调用方先改什么

### PATCH 必须显式指定要清空的字段

REST 的字段掩码只来自查询参数 `updateMask`，网关停止从 JSON 请求体推断掩码。省略时，iam、product、device 按接口规则合并有值的字段。曾依赖发送 `""`、`false`、`0` 或空列表来清空字段的客户端需要更新。gRPC 继续传 `update_mask`。参见 [API-31](../standards/api-design.md#5-更新patch-与-field_mask) 与 [0121](../0121-patch-update-mask.md)。

例如先对可编辑的测试产品读取当前 `etag`。下列请求将描述清空，其他字段保持原值。资源 ID、鉴权信息与 `etag` 取实际值。

```http
PATCH /api/v1/products/{id}?updateMask=description HTTP/1.1
Content-Type: application/json

{"description":"","etag":"<最新 etag>"}
```

- 先更新客户端再切换 apigw。用已有描述的测试产品做对照，省略掩码更新显示名并带空描述，原描述应保留。再用显式掩码清空并回读确认。
- `etag` 放在请求体中用于乐观锁，勿列入掩码。遇到 HTTP 409 `CONFLICT` 先重新读取并核对变更。不要把部分更新改成 `updateMask=*`，这会替换全部可更新字段。嵌套更新也尽量列到叶子字段，见 [UpdateProduct](../../api/proto/iot/product/v1/product_service.proto)。

### 指令、模拟上行与实时客户端

- command 后端默认截止时间 33 秒，普通后端默认 5 秒。同步读取属性和同步调用服务要留出完整等待时间。按[指令契约](../../api/proto/iot/command/v1/command_service.proto)，REST 从首次请求起使用 `Idempotency-Key`，gRPC 使用 `request_id`。网关超时、断连或收到指令 `TIMEOUT` 时结果可能未知。先按错误中的 `command` 查记录，缺少标识时按设备和创建时间查询。重试沿用原键与原请求，禁止盲目换键重发。写入队列、收到 PUBACK 与设备业务应答是三个不同阶段。
- `POST /api/v1/devices/{id}:debug` 接受有 `device:device:debug` 权限且可访问目标设备的用户或应用。只向已启用设备注入允许的上行，最大 64 KiB。返回 `mid` 表示已提交，处理结果另查消息追踪。模拟数据可出现在报文日志、追踪和实时推送中，不应写入属性历史或最新值，也不能改变连接或指令状态。模拟与真实上行共享脚本熔断和租户名额，异常报文在隔离产品上验证。通过 command 调试下行会真实投递。
- push 使用 WebSocket 或 SSE，订阅前后的数据以业务查询为准。断线重连后重新订阅并刷新快照，实时通知无离线重放保证。
- 设备端遵循[设备协议](../protocol/device-protocol-v1.md)的重连与重发规则。MQTT 5 收到 PUBACK 或 PUBREC 的 `0x97` 时暂停该设备的 QoS1 / QoS2 上行，至少 30 秒后使用相同的业务 ID 和内容重新发布。CONNACK 的 `0x97` 按连接长退避处理。

## 2. 租户管理员核对角色

iam 通过 `catalog.iam` 选主，按租户将内置角色模板从目录版本 6 升为 7，并递增权限版本。同步不改动自定义角色。**原先能分配内置角色的自定义管理员可能失去这项能力。** 同步后先回读角色，确认内置模板已更新。检查 `iot_iam_catalog_syncs_total{result="error"}` 的增量和失败租户，权限版本过旧时刷新登录令牌。

| 本次新增的权限 | 分配 `tenant_admin` 所需覆盖范围 | 分配 `tenant_viewer` 所需覆盖范围 |
|---|---|---|
| 会话 | `connector:deviceSession:*` | `connector:deviceSession:read` |
| 指令 | `command:command:*`、`command:property:*`、`command:service:*`、`command:message:*`、`command:broadcast:*` | `command:command:read` |
| 数据 | `data:property:read`、`data:eventLog:read`、`data:statusLog:read`、`data:messageLog:read`、`data:connectionLog:read`、`data:messageTrace:read` | `data:property:read`、`data:eventLog:read`、`data:statusLog:read` |

1. 升级前列出需继续委派管理职责的自定义角色，并保留有权修改角色的租户管理员账号。表中仅列版本 7 增量。更早的部署还需按[完整模板](../../services/iam/internal/data/catalog/role_templates.yaml)核对既有权限及数据范围，包括版本 5 的 `product:script:*` 或 `product:script:read`。版本 6 的在线调试已由管理员的 `device:device:*` 覆盖。
2. 经租户确认后，由具备相应权限的用户读取 `GET /api/v1/roles/{id}`，保留所需原有权限，合并获批的逐资源权限。通过 `PATCH /api/v1/roles/{id}?updateMask=permissions` 提交完整的 `permissions` 列表和当前 `etag`。列表是替换语义。平台专属的脚本熔断、死信管理权限不能授予普通租户。避免 `command:*:*`、`data:*:*` 或宽泛的 `<模块>:*:read`。不再需要委派的角色保留原权限。
3. 按 [IAM 设计附录 B.4](../design/iam.md#b4-角色模板与测试夹具)用测试用户验证授权与拒绝。缺少可授予权限时，分配角色会返回 `PERMISSION_NOT_GRANTABLE`，`check=permission` 和 `permission` 指出首项缺口。编辑、禁用、重置口令或为持有此角色的用户分配角色时也可能被拒绝，`check=target` 需核对目标权限和数据范围。只校验数据范围的解锁、强制下线不受这项模板调整影响。

## 3. 变更窗口与基础依赖

### 3.1 保留现有状态并配置新身份

- 暂停会影响迁移的写入，记录恢复点、在途请求、未完成任务、outbox、流配置、持久消费者的确认位置及待处理数。阻止 MQTT 新接入、在线调试、指令创建、脚本发布及透传产品发布。确认没有遗留的上行或指令即将触发新发布。已有流量的环境先排空并核对副作用。
- 先在所有验签副本登记新的公钥、`kid`、允许的主体类型与内部方法白名单，再启用调用方签发。签发方只挂载自己的私钥。过渡期保留旧公钥和原有服务授权。不要将本地开发密钥、口令或 CA 复制到预发布和生产环境。核对 IAM 的 JWKS、令牌寿命、刷新密钥和[开发材料禁止清单](development-secret-policy.md)。
- 下表按服务身份列出 P2 要增加或复核的调用关系。data-api 与 data-writer 共用 `data` 服务签名身份，运行时只投影各自需要的凭据。以[服务配置](../../configs/)与 [Helm 凭据说明](../../deploy/helm/starling/README.md#2-配置与凭据)核对实际取值。

| 验签服务 | 需要核对的调用方 |
|---|---|
| iam | connector、command、data、push |
| device | connector、command、data、push。connector 还需解析设备目标的权限 |
| product | connector、processor、command、data、script |
| pki | connector 的设备证书绑定与吊销查询 |
| scheduler | processor、command |
| 两个 script 池 | product、processor、command |
| connector、processor、command、data-api | apigw。核对每个 RPC 的主体类型和权限约束 |

### 3.2 PostgreSQL 和 JetStream

以下 `iotctl` 命令省略配置参数。操作时用 `iotctl --config "$config" …` 显式选择对应环境和作业的配置，按[工具手册](iotctl.md)挂载各自的凭据文件。

1. 使用[独立管理凭据](iotctl.md#13-postgresql-分库初始化)按库核对 `iot_command`、`iot_scheduler`、`iot_data` 的所有者与角色。缺少时由数据库部署流程分别执行 `iotctl pg init --service command`、`--service scheduler`、`--service data`，每次切换到对应服务的凭据。迁移使用直连的迁移身份。不要重做已有租户的 IAM 引导、替换 PKI 根或清空 P1 数据。此前的[计数列扩展](p1-counts-upgrade.md)沿用其兼容规则。生产环境还须核验下方的 scheduler 同步复制条件。
2. 用新版部署工具和目标环境配置先运行 `iotctl nats status`、`nats stream report`。初次核对可能缺少新流。保存差异，核实磁盘、实际副本数和消息保留时间。P2 默认 8 分区，UPLINK、EVENTS、TRACE 各 8 个流，另有 DOMAIN、AUDIT、DLQ、TASKS、TIMERS、SCRIPT_RETRY 和选主桶 `iot_leader`。所有服务和逐分区授权必须使用相同的分区数。
3. 按[容量计划](../design/jetstream.md)和[初始化说明](iotctl.md#7-nats-jetstream-初始化)设置各流正上限与每副本预算。已有较大上限须保留。核对本次流变更后，由部署账号执行 `iotctl nats init`，再执行 `iotctl nats status`，后者必须成功。副本数另查实际流配置。预检通过后逐流更新，途中失败可能只更新一部分，先复查差异再幂等重跑。禁止删除流或重置消费位置来消除差异。
4. 按[生产授权说明](local-environment.md#8-nats-生产环境-subject-授权方案)配置 NATS 和 Valkey 最小权限。核对 processor、command、scheduler 的重试和定时器主题，区分 data-api 与 data-writer 的账号。每个 UPLINK 分区同时接收真实和模拟主题。验证 device 能读 UPLINK 流信息并发布 `iot.up.*.sim`、`rt.*.task`，不能发布真实上行。发布权限缺失可能在启动后才暴露。生产 connector 使用受限 NATS 签名种子，核对独立节点权限、Valkey AOF 与 `WAITAOF` 副本确认（`registry.wait_replicas` 等于每个分片的从库数），以及 TLS 服务证书和客户端 CA。

**生产 scheduler 同步复制**。依据 [scheduler 设计 Q3](../design/scheduler.md) 和 [PG-70](../standards/database-postgresql.md)，`iot_scheduler` 上线前应配置 quorum 同步复制，至少等待一个同步副本确认。异步复制下切主可能丢失已登记的离线防抖定时器。由数据库管理员在主库核对 `SHOW synchronous_standby_names`，确认仲裁数量、候选列表和故障切换目标一致。在调度服务实际使用的连接上确认 `SHOW synchronous_commit` 为 `on` 或 `remote_apply`，并在 `pg_stat_replication` 核实候选副本的 `state` 为 `streaming`、`sync_state` 为 `quorum` 且数量满足配置。条件不满足时暂停生产切换，先恢复复制。单机 Compose 只验证本地持久化，P5 将实测同步复制下的 G3 与 G6。

## 4. 单独核验 TDengine 读写隔离

**生产放行条件见 [ADR-0046](../adr/0046-tdengine-reader-write-risk-acceptance.md)。任何一项未通过，停止生产 data-api 上线。** 如果完整应用清单会同时创建 data-api，须在应用升级前完成这项验证。仅关闭外部路由仍会让进程持有读端凭据。

| 检查 | 预期结果 |
|---|---|
| 进程与账号 | data-api 只持有 [`tdx.Reader`](../../pkg/tdx/reader.go)，不暴露写入、DDL、任意 SQL 或底层连接。读写单元分别使用独立的 `iot_reader` 和 `iot_writer` 口令，按期轮换。管理作业临时取得 root 凭据，完成后撤销 |
| 端点和网络 | 分离 taosAdapter 的实例、服务选择器与 DNS。核对目标集群 CNI、服务网格和其他策略合并后的实际连接。data-api 只能到读端，data-writer 只能到写端，其他业务服务不能访问专用读端。临时初始化作业仅获写端授权，结束后复验授权已撤销 |
| 读端拒绝规则 | `rejectQuerySqlRegex` 只放行以 SELECT 开头的语句，关闭协议插件。用隔离测试验证 REST 和 WebSocket 的查询成功、DDL 和 DELETE 被规则拒绝，禁用的 HTTP 写入端点返回 404。连接失败或 SQL 语法错误不能当成拒绝成功 |
| 告警和结构 | 开启专用实例的 SQL、STMT 日志并采集，验证首条异常写入可触发 `IotDataReaderAdapterWrite`。schema 管理器当选后及每小时核对一次结构，额外超级表、列、标签和字符串加宽应触发 `IotDataSchemaDrift`。保留证据，禁止自动删表或删列 |
| 版本变化 | 每次升级 TDengine 或 taosAdapter，重跑 ADR 的完整矩阵，核对读写隔离、日志脱敏、实际告警路由与恢复。任何结果发生变化都要重新评估 |

TDengine 社区版 3.4.3.9 的普通账号有写权限。即使专用适配器启用拒绝规则，REST / WebSocket 的 INSERT、STMT / STMT2 和 schemaless 写入仍可能成功。若读端进程失陷，可覆盖任意租户的数据。schemaless 还可能改变表结构，未改变结构的写入可能既无日志也无漂移告警。

按 [TDengine 账号手册](tdengine-accounts.md)核对或初始化库与账号，使用写端的受限管理作业执行 `iotctl tdengine status` 和 `iotctl tdengine accounts --check`。缺少时按已审批的建库计划执行 `iotctl tdengine init` 与 `iotctl tdengine accounts`，再复核。只有 data-writer 的 schema 管理器负责业务超级表和列。

下列回归使用临时测试实例，要求 Docker 和对应镜像，告警脚本还需 Python 3。它们会执行真实写入，仅在隔离环境运行。目标集群的实际网络和采集路径仍需分别验证。

```bash
set -euo pipefail
(
  cd services/data
  go test -race -count=1 -tags=integration,e2e -run '^TestAdapter(Isolation|SchemaAlert)$' ./server
)
deploy/observability/otel-collector/test-reader-alert.sh
```

## 5. 发布与放行顺序

以下是功能依赖与放行次序。一次 Helm 升级可并发启动多个 Deployment，不能依赖 Pod 的启动先后保护流量。

- **已有 P1 环境**按 [Chart 第 3 节](../../deploy/helm/starling/README.md#3-首次部署和升级顺序)先部署读写访问策略和独立迁移访问层，确认七份迁移凭据已同步。以 `writerBootstrap=false` 升级完整应用。新设备入口、调试和指令创建保持关闭，直至以下检查通过。禁止对已有 release 启用 `writerBootstrap=true`，也不要回滚到引导清单。
- **全新安装**按 Chart 手册完成空库迁移、IAM 引导与 PKI 密封包导入，用 `writerBootstrap=true` 首装写端及依赖。确认固定超级表与写入消费者后，才切换为完整部署。更新外置配置或凭据时同步调整 `configRevision`。

| 阶段 | 放行前核对 |
|---|---|
| 1. 七个库 | iam、product、device、pki、scheduler、command、data 分别以迁移身份执行 `migrate up`，核对 goose 版本并确认重跑无待办。P1 的业务库中 product 增加[脚本存储](../../services/product/internal/data/migrations/20261224155937_create_product_scripts.sql)和[约束验证](../../services/product/internal/data/migrations/20261224155938_validate_product_scripts.sql)。iam 目录由服务同步，device、pki 本阶段无新 DDL |
| 2. 身份与设备 | 确认 iam 已完成目录同步，检查 JWKS、旧令牌拒绝与新令牌授权。先确认所有 device 副本能返回会话 `epoch` 和目标 `device_name`，再启用 connector、command、push。核对 `device-status` 每分区并发 2、MaxAckPending 512 和业务池容量。pki 在 KMS 故障时仍可查询绑定，另外检查每个副本的 `iot_pki_signer_ready`，不能仅看 `/readyz` |
| 3. product 与脚本 | 按[上线前台账检查](runbooks/product/README.md#上线前核对服务标识符)逐租户核对以 `_reply` 结尾的服务标识符，保留历史台账，改用新标识符。先让全部 product 副本识别脚本字段、支持 `ResolveProductScript`，再启用 script-p0、script-p1。检查各池就绪、`iot_script_worker_slots` 和实际取脚本能力。product、processor、command 的池列表与专属租户映射应一致 |
| 4. 写端与调度 | data-writer 的 `schema.data` 与 `cmdlog.data` 分别选主。检查固定超级表、物模型订阅及每个分区的三个写入消费者。scheduler 的登记探针只覆盖登记池，另确认 TIMERS、平台池和 16 个分片各有持有者 |
| 5. 生产者和消费者 | 确认写端就绪后启动 processor、command 的消费和投递，先核验定时器消费者再接受登记。检查 UPLINK、脚本重试、应答、送达和状态消费者。依赖就绪后启用 connector，核对节点租约、会话复核、管理接口及跨节点接管 |
| 6. 查询与入口 | data-api 只在读端验证通过后放行。apigw 的 data 后端指向 data-api，其他新后端为 connector、processor、command。核对产品脚本与在线调试路由。push 独立接收 `/api/v1/realtime/ws`、`/api/v1/realtime/sse`，优先于 apigw 的 `/api/`。首发显式设置 `ingress.realtime=false`，核对鉴权、来源和升级头，关闭缓冲和上游重试。空闲超时至少 75 秒并覆盖三倍心跳间隔，默认 90 秒。先限测试租户再开放实时入口 |

### 5.1 逐分区检查消费者

EVENTS 采用 Interest 保留策略。没有匹配消费者时，发布成功的消息也可能不保留，无法从 DLQ 找回。固定超级表建好只证明 schema 初始化，不能证明指令日志订阅存在。

在有查询权限且指向目标账号的 NATS CLI 上下文中执行。默认八分区，其他部署按实际 `nats.partitions` 设置 `partitions`。**先执行写端检查，再放开发布方。** 对照[写端过滤条件](../../services/data/server/consumers.go)核实 tdengine 处理 prop、event、status，latest 处理 prop，cmdlog 处理 cmd。某项缺失或过滤条件不符时停止放行，检查两个 leader 的日志和授权。

```bash
set -euo pipefail
partitions=8
nats consumer info DOMAIN data-dom-tsl
for ((p=0; p<partitions; p++)); do
  for name in data-writer-tdengine data-writer-latest data-writer-cmdlog; do
    nats consumer info "EVENTS_$p" "$name"
  done
done
```

完整应用启动后，在同一终端继续核对消费位置、未确认数量和积压趋势。池名随实际部署调整。静默流没有新消息时不要求确认位置推进。

```bash
for ((p=0; p<partitions; p++)); do
  nats consumer info "UPLINK_$p" processor-uplink
  nats consumer info "TRACE_$p" data-writer-trace
  for name in device-status command-reply command-delivery command-status; do
    nats consumer info "EVENTS_$p" "$name"
  done
done
nats consumer info TIMERS processor-timer
nats consumer info TIMERS command-timer
for pool in p0 p1; do
  nats consumer info SCRIPT_RETRY "processor-script-$pool"
done
nats consumer info AUDIT iam-audit
for name in apigw-dom-tenant apigw-dom-token device-dom-product data-dom-tenant \
            connector-dom-device connector-dom-pki connector-dom-tenant; do
  nats consumer info DOMAIN "$name"
done
for name in device-task-import device-task-export data-task-dlq-replay; do
  nats consumer info TASKS "$name"
done
```

### 5.2 开放测试租户

1. 先回归 P1 的登录、角色授权、产品 PATCH、设备导入导出、证书绑定与吊销。验证旧令牌被拒、新登录成功。apigw 按吊销条目有效期与租户同步水位判断缺口，保留现有 durable。认证请求持续 503 时按[状态表恢复手册](runbooks/apigw/state-table-recovery.md)排查。
2. 用独立测试产品和设备建立 TLS 或 WSS 连接。校验登录、上报、PUBACK、按租户查询原始数据和最新值、断线与重连状态、接管和吊销。逐步启用脚本、透传产品、指令、广播和推送，按消息 ID 串联提交、处理、设备应答和状态记录。核对跨租户查询被拒、重发不重复执行、模拟上行隔离。
3. 观察[指标、看板与告警](local-environment.md#71-数据面看板与告警)，重点检查新死信、审计与 outbox 积压、过期会话、脚本熔断、指令终结延迟和读端告警。按最短分区核对 `iot_mq_stream_buffer_seconds`，EVENTS 缓冲低于 30 分钟时先处理[写端容量告警](runbooks/data/iot-data-events-buffer-low.md)。保留脱敏的版本、时间窗、计数、处理结果与阻断原因。异常未解释前暂停扩大流量。

## 6. 失败处理与回退边界

1. 在入口停止新增调试、脚本发布与指令创建。实时入口可关闭 `ingress.realtime`，客户端回到手动查询。遇到读端可疑写入，立即隔离 data-api，按[读端告警手册](runbooks/data/README.md#读端日志与安全告警)保全证据并核对影响范围。保持写端与正常消费运行。
2. 保留 command 的消费者、终结扫描、定时器及存量会话，核对未终结指令、广播、排队与重试意图。等待已接受的同步请求结束后再摘除相关后端。apigw 保持最大后端截止时间小于 HTTP 停止时限，后者小于应用停止时限。逐节点摘除 MQTT 流量，留足连接排空、续租与断线事件提交时间。核对积压与重投，避免直接终止所有消费者。
3. 只恢复能理解已写入数据和事件的镜像与配置。保留读写访问策略、旧验签公钥、审计、吊销水位、CRL 编号、会话代次、流及消费位置。生产数据库迁移只前滚，不执行 down、不清卷。后续修复通过更高目录版本或新增迁移发布。

| 已跨过的边界 | 处理 |
|---|---|
| iam 已同步模板 | 旧副本不会降低目录版本。自定义角色变更按审批记录逐项复核，用新版本修正模板 |
| 设备依赖方已上线 | 旧 device 缺失 `device_name` 和 `epoch`，不能单独回退。先停用相关指令、会话和状态推送入口。存在设备时保持 product 的真实设备计数检查 |
| 解析脚本已发布 | 只回退到识别 `script_version` 与 Topic 脚本开关的产品版本。旧副本即使返回相同 `revision` 也会丢失配置字段。撤下脚本管理入口不会停掉已发布脚本。池变更先切三方路由，再由 processor 排空旧池的重试消息 |
| 写端已有积压 | 保持消费过滤条件覆盖原有事件。不要提前删 durable。需要切到不同消费拓扑时，先按 [data 回退要求](../design/data.md#18-发布与回滚)准备兼容消费者并核对未确认消息。P1 没有对应写端，不能用 P1 部署代替排空 |
| 签发或吊销异常 | 暂停新签发，保留证书查询与吊销能力。回退到旧 pki 前先恢复 KMS。禁止回退 CA 私钥、绑定和吊销记录 |

## 7. 隔离环境复核与证据

在独立检出中使用独立的开发 secret 目录、工程名、端口与卷。先按[本地环境手册](local-environment.md#10-多套环境并存)准备能复现 P1 的测试环境，建项目时就按[全栈验收手册](p1-e2e.md#本地复现)设置隔离项目名。沿用该隔离工程的既有卷和密钥，按 `deploy/compose/.env.example` 补齐新增配置，保留原值。仅更换 `COMPOSE_PROJECT_NAME` 无法隔离同一检出下的 `deploy/compose/data/secrets`。禁止在共享环境执行带种子写入、真实设备操作或故障注入的演练。

```bash
set -euo pipefail
make env
make up UP_TIMEOUT=600
make ps
make smoke
make seed
make e2e
make verify-obs
```

本地 Compose 的 [data-consumers-ready](../../deploy/compose/wait-data-consumers.sh) 等待物模型订阅和八分区写入消费者。演练时还需核对过滤条件和既有租户数据，记录真实失败与恢复结果。

已记录的单项验证包括 [PKI 签发故障与恢复](../0147-pki-signing-health.md)、[IAM 目录与授权](../0148-iam-p2.md)、[网关超时与吊销缺口](../0149-apigw-p2.md)、[隔离环境流与 ACL](../0150-p2-streams-acl.md) 和 [Helm 离线检查](../0163-p2-helm.md)。完整端到端结果以 [0165](../0165-p2-e2e.md) 为准，规模与故障数据以 [0166](../0166-p2-load.md) 为准。未经实测的集群隔离、容量与故障恢复仍需在目标环境验证。
