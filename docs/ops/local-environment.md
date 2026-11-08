# 本地全栈环境（deploy/compose）

| 项目 | 内容 |
|---|---|
| 适用范围 | 本机开发、联调、演示与技术验证；不得用于共享或生产环境 |
| 入口 | `make up` / `make smoke` / `make verify-obs`（`make help` 的「本地环境」分组） |
| 配置 | `deploy/compose/docker-compose.yaml`、`deploy/{postgres,valkey,nats,tdengine,seaweedfs,zlm,observability}/**` |
| 口令与端口 | `deploy/compose/.env`（由 `.env.example` 生成，已被 git 忽略） |
| 依据 | 设计文档 §3、§5.4、§5.5、§5.12、§9；ADR-0011；改动记录 0006、0019（demo profile 与示例服务） |

## 1. 前置条件

| 依赖 | 要求 | 说明 |
|---|---|---|
| Docker Engine | 24 及以上（本机验证 29.8） | Linux 或 WSL2 中的原生 Docker Engine。Docker Desktop 的容器日志目录不在宿主机上，需修改 `IOT_DOCKER_CONTAINERS_DIR` 或接受容器日志不进 Loki |
| Docker Compose | v2.24 及以上（本机验证 v5.5） | 用到 `--wait --wait-timeout`、`dockerfile_inline`、healthcheck `start_interval` |
| bash、curl | — | `make smoke` 在宿主机上执行；其余工具（psql、valkey-cli、nats、aws、telemetrygen）都在容器内运行 |
| jq | 1.6 及以上 | `make verify-obs` 解析 Grafana / Prometheus / Tempo / Loki 的 JSON 响应 |
| git | — | `make up` 构建示例服务镜像，构建上下文取自 `git ls-files`（见[容器镜像](container-images.md)） |
| 资源 | 4 核 / 8GB 内存 / 30GB 磁盘以上 | 全部服务空载约占用 1.4GB 内存、镜像共约 8.7GB（0006 实测） |

## 2. 快速开始

```bash
make up          # 生成 .env（首次）→ 构建示例服务镜像 → 启动 infra + observability + demo → 等待全部 healthy → 执行初始化（TDengine 账号、S3 bucket）
make smoke       # 冒烟验证：账号权限、存储、追踪 / 日志 / 指标 / 告警链路
make verify-obs  # 示例服务的指标 exemplar → Tempo 追踪 → Loki 日志关联验证（第 9 节）
make e2e         # e2e 用例：依赖健康 + 示例服务 REST
make ps          # 查看状态
make logs S=nats # 跟踪某个服务的日志（S 可写多个，省略则跟踪全部）
make down        # 停止并删除容器，保留数据卷
make clean-data CONFIRM=1   # 删除容器与全部数据卷（不可恢复）
```

只需要部分组件时：`make up-infra`（数据与中间件）、`make up-obs`（可观测性栈）。

| 目标 | 作用 |
|---|---|
| `make env` | 由 `.env.example` 生成 `.env`（已存在则不覆盖），检查 `.env` 是否缺少模板中新增的变量，并生成 compose secret 文件（`deploy/compose/data/secrets/`，已被 git 忽略） |
| `make docker-demo` | 构建 demo profile 的镜像（`scripts/docker-build.sh obsdemo`），标签为 `.env` 中的 `COMPOSE_PROJECT_NAME` |
| `make up` | 先执行 `docker-demo`，再启动 `infra` + `observability` + `demo`，等待全部常驻服务 healthy，再逐个执行初始化服务（失败即中止） |
| `make up-infra` / `make up-obs` | 只启动对应 profile |
| `make down` | `down --remove-orphans`，保留数据卷 |
| `make ps` / `make logs` | 查看状态 / 日志 |
| `make clean-data` | 需要 `CONFIRM=1`，执行 `down -v` 删除全部数据卷 |
| `make smoke` | 执行 `deploy/compose/smoke.sh` |
| `make verify-obs` | 执行 `scripts/verify-observability.sh`（第 9 节） |

## 3. 拓扑

```mermaid
flowchart LR
  subgraph host["宿主机（默认只绑定 127.0.0.1）"]
    dev["本机运行的服务 / iotctl / 测试"]
    browser["浏览器"]
  end

  subgraph infra["profile: infra"]
    pg[("PostgreSQL 17<br/>14 个 iot_* 库")]
    vk[("Valkey 8<br/>ACL 按 key 前缀")]
    nats["NATS 2.15<br/>JetStream · SYS + IOT 账号"]
    td[("TDengine 3.4<br/>taosd + taosAdapter")]
    sw[("SeaweedFS<br/>weed server -s3")]
    zlm["ZLMediaKit"]
    tdinit["tdengine-init<br/>业务账号"]
    s3init["s3-init<br/>7 个 bucket"]
  end

  subgraph obs["profile: observability"]
    otel["OTel Collector<br/>OTLP + filelog"]
    prom["Prometheus<br/>exemplar · remote-write · OTLP"]
    am["Alertmanager"]
    mail["Mailpit"]
    loki[("Loki")]
    tempo[("Tempo<br/>metrics_generator")]
    graf["Grafana"]
    exp["postgres / redis / nats<br/>exporter"]
  end

  dev -->|"SQL / RESP / NATS / REST / S3"| infra
  dev -->|"OTLP 4317/4318"| otel
  tdinit --> td
  s3init --> sw
  otel -->|"traces（尾部采样）"| tempo
  otel -->|"logs（OTLP）"| loki
  otel -->|"metrics（OTLP）"| prom
  tempo -->|"span-metrics / service-graph<br/>remote_write"| prom
  exp --> pg & vk & nats
  prom -->|"抓取"| exp & otel & loki & tempo & sw & td
  prom --> am --> mail
  graf --> prom & loki & tempo & am
  browser --> graf & mail
```

日志采集：所有容器使用 json-file 日志驱动并附带 compose 标签，Collector 的 filelog 读取宿主机的 `/var/lib/docker/containers`，只保留本 compose 项目（`COMPOSE_PROJECT_NAME`）的容器日志。

```mermaid
sequenceDiagram
  participant S as 服务容器（slog JSON）
  participant D as Docker json-file
  participant C as OTel Collector（filelog）
  participant L as Loki
  S->>D: stdout 一行 JSON
  D->>C: {"log", "stream", "time", "attrs": {compose 标签}}
  C->>C: 过滤项目 → service.name ← compose 服务名
  C->>C: 解析 slog：time / level → 时间与级别，msg → body，trace_id / span_id → 追踪上下文，service → service.name
  C->>L: OTLP（service_name 为索引标签，其余字段为 structured metadata）
```

## 4. profile

| profile | 服务 | 说明 |
|---|---|---|
| `infra` | postgres、valkey、nats、tdengine、tdengine-init、seaweedfs、s3-init、zlmediakit | `*-init` 为一次性初始化服务，幂等，可重复执行 |
| `observability` | otel-collector、prometheus、alertmanager、loki、tempo、grafana、mailpit、postgres-exporter、redis-exporter、nats-exporter | otel-collector / loki / tempo 的官方镜像没有 shell，compose 用 `dockerfile_inline` 叠加静态 busybox（`busybox:1.38.0-musl`）做 healthcheck，镜像名 `iot-platform-local/*` |
| `tools` | nats-box、aws-cli、telemetrygen | 一次性工具：`docker compose ... run --rm <服务> <命令>`，smoke 也用它们 |
| `demo` | obsdemo（P0 示例服务）；后续的业务服务、模拟器 | 见第 9 节 |

镜像版本全部固定：

| 类别 | 镜像 |
|---|---|
| 数据存储 | `postgres:17.11`、`valkey/valkey:8.1.11`、`tdengine/tsdb:3.4.3.9`、`chrislusf/seaweedfs:4.52` |
| 消息 | `nats:2.15.2-alpine`（与 `nats:2.15.2` 同版本；默认镜像基于 scratch，没有 healthcheck 可用的命令） |
| 媒体 | `zlmediakit/zlmediakit@sha256:96182a1d07cea1ed9ec6d8bdd9df5a0524b7dc3281f17ec7bf71967117806e94`（上游只发布滚动标签，按 digest 固定） |
| 可观测性 | `otel/opentelemetry-collector-contrib:0.165.0`、`prom/prometheus:v3.16.0`、`prom/alertmanager:v0.34.2`、`grafana/grafana:13.2.5`、`grafana/loki:3.6.20`、`grafana/tempo:2.10.10` |
| exporter | `prometheuscommunity/postgres-exporter:v0.20.1`、`oliver006/redis_exporter:v1.97.0-alpine`、`natsio/prometheus-nats-exporter:0.20.3` |
| 其他 | `axllent/mailpit:v1.33.1`、`busybox:1.38.0-musl`、`natsio/nats-box:0.20.2`、`amazon/aws-cli:2.39.6`、`ghcr.io/open-telemetry/opentelemetry-collector-contrib/telemetrygen:v0.165.0` |

## 5. 端口

宿主端口默认只绑定 `127.0.0.1`（`IOT_BIND_ADDR`）。需要局域网设备（摄像头、网关）接入时改为 `0.0.0.0`。

「绑定」列为「固定 127.0.0.1」的端口没有认证，**不受 `IOT_BIND_ADDR` 影响**，始终只对本机开放（`make smoke` 会校验）：SeaweedFS filer 可以绕过 S3 身份直接读写全部 bucket（包括 `iot-firmware`），master 可查看与操作集群；NATS 监控、OTLP、Prometheus、Alertmanager、Loki、Tempo、Mailpit 也都可被任意调用者读取、写入或静默告警。它们只用于本机调试；确需远程访问时用 SSH 端口转发，不要改 compose 文件对外发布。

| 服务 | 宿主端口（默认） | 变量 | 容器端口 | 绑定 | 用途 |
|---|---|---|---|---|---|
| postgres | 5432 | `IOT_PG_PORT` | 5432 | `IOT_BIND_ADDR` | SQL |
| valkey | 6379 | `IOT_VALKEY_PORT` | 6379 | `IOT_BIND_ADDR` | RESP |
| nats | 4222 | `IOT_NATS_PORT` | 4222 | `IOT_BIND_ADDR` | 客户端 |
| nats | 8222 | `IOT_NATS_MONITOR_PORT` | 8222 | 固定 127.0.0.1 | 监控（`/varz`、`/jsz`、`/healthz`） |
| tdengine | 6030 | `IOT_TDENGINE_PORT` | 6030 | `IOT_BIND_ADDR` | 原生协议（taos CLI） |
| tdengine | 6041 | `IOT_TDENGINE_REST_PORT` | 6041 | `IOT_BIND_ADDR` | taosAdapter REST / WebSocket（服务使用的端口） |
| seaweedfs | 8333 | `IOT_S3_PORT` | 8333 | `IOT_BIND_ADDR` | S3 API |
| seaweedfs | 9333 | `IOT_SEAWEEDFS_MASTER_PORT` | 9333 | 固定 127.0.0.1 | master（集群状态；无认证，仅调试） |
| seaweedfs | 8888 | `IOT_SEAWEEDFS_FILER_PORT` | 8888 | 固定 127.0.0.1 | filer（浏览文件；无认证，绕过 S3 身份，仅调试） |
| zlmediakit | 8080 | `IOT_ZLM_HTTP_PORT` | 80 | `IOT_BIND_ADDR` | HTTP API / HTTP-FLV / HLS |
| zlmediakit | 8554 | `IOT_ZLM_RTSP_PORT` | 554 | `IOT_BIND_ADDR` | RTSP |
| zlmediakit | 1935 | `IOT_ZLM_RTMP_PORT` | 1935 | `IOT_BIND_ADDR` | RTMP |
| zlmediakit | 10000（TCP + UDP） | `IOT_ZLM_RTP_PORT` | 同宿主端口 | `IOT_BIND_ADDR` | GB28181 单端口收流 |
| zlmediakit | 30000-30019（TCP + UDP） | `IOT_ZLM_RTP_PORT_RANGE` | 同宿主端口 | `IOT_BIND_ADDR` | `openRtpServer` 动态端口段 |
| otel-collector | 4317 / 4318 | `IOT_OTLP_GRPC_PORT` / `IOT_OTLP_HTTP_PORT` | 4317 / 4318 | 固定 127.0.0.1 | OTLP gRPC / HTTP |
| prometheus | 9090 | `IOT_PROMETHEUS_PORT` | 9090 | 固定 127.0.0.1 | UI / API |
| alertmanager | 9093 | `IOT_ALERTMANAGER_PORT` | 9093 | 固定 127.0.0.1 | UI / API |
| grafana | 3000 | `IOT_GRAFANA_PORT` | 3000 | `IOT_BIND_ADDR` | UI |
| loki | 3100 | `IOT_LOKI_PORT` | 3100 | 固定 127.0.0.1 | API |
| tempo | 3200 | `IOT_TEMPO_PORT` | 3200 | 固定 127.0.0.1 | API |
| mailpit | 8025 / 1025 | `IOT_MAILPIT_UI_PORT` / `IOT_MAILPIT_SMTP_PORT` | 8025 / 1025 | 固定 127.0.0.1 | 邮件 UI / SMTP |
| obsdemo | 18080 / 19000 / 19090 | `IOT_DEMO_HTTP_PORT` / `IOT_DEMO_GRPC_PORT` / `IOT_DEMO_ADMIN_PORT` | 8080 / 9000 / 9090 | 固定 127.0.0.1 | 示例服务 REST / gRPC / 管理端口（`/metrics`、`/readyz`） |

- RTP 端口要求宿主端口与容器端口一致：设备按 SDP 中的端口推流，ZLMediaKit 只知道容器内的端口。修改这两个变量会同时作用于端口映射和 ZLMediaKit 配置。
- exporter、Collector 自身指标（8888）、taosAdapter `/metrics` 不映射到宿主，只在 compose 网络内被 Prometheus 抓取。
- 多套环境并存时，所有端口变量（含 ZLMediaKit 的 RTP 端口段）之间也不能重叠：Docker 对端口段中某个端口已被占用的情况可能只是不发布该容器的端口而不报错（容器仍为 healthy），`make smoke` 的 ZLMediaKit 检查会因此失败。
- 宿主机的 9090 被 Prometheus 占用，与 `pkg/app` 管理端口的默认值 `:9090` 冲突：在宿主机上直接运行服务时，把 `app.admin.addr` 改为其他端口（如 `:19090`）。

## 6. 账号

全部口令来自 `deploy/compose/.env`，配置文件中不出现口令：PostgreSQL 由初始化脚本读取环境变量，Valkey、SeaweedFS、ZLMediaKit 由启动脚本根据环境变量生成配置，NATS 配置用 `$VAR` 引用环境变量，TDengine 使用镜像原生的 `TAOS_ROOT_PASSWORD`。

> 修改 `.env` 中的口令后：Valkey、NATS、SeaweedFS、ZLMediaKit 在容器重建（`make up`）时生效；PostgreSQL、TDengine root、Grafana 管理员只在首次初始化时读取口令。PostgreSQL 执行 `docker compose ... exec postgres /docker-entrypoint-initdb.d/10-iot-databases.sh` 同步；TDengine 业务账号由 `make up` 中的 tdengine-init 同步，root 口令需在 TDengine 中手工 `ALTER USER`；Grafana 用 `docker compose ... exec grafana grafana cli admin reset-admin-password <口令>`；或者 `make clean-data CONFIRM=1` 后全部重建。

### 6.1 PostgreSQL

14 个库：`iot_iam`、`iot_product`、`iot_device`、`iot_pki`、`iot_command`、`iot_scheduler`、`iot_rule`、`iot_alarm`、`iot_notify`、`iot_ota`、`iot_data`、`iot_asset`、`iot_edge`、`iot_video`。每个库 `iot_<svc>` 有四个账号（database-postgresql.md PG-03）：

| 账号 | 口令变量 | 属性与权限 | 使用方 |
|---|---|---|---|
| `postgres` | `IOT_PG_SUPERUSER_PASSWORD` | 超级用户 | 只用于初始化与排障 |
| `<svc>_migrator` | `IOT_PG_MIGRATOR_PASSWORD` | 库与 `public` schema 的 owner，`NOBYPASSRLS` | `<svc> migrate` |
| `<svc>_app` | `IOT_PG_APP_PASSWORD` | **非 owner**，`NOBYPASSRLS`；经默认权限获得 migrator 所建表的 DML、序列使用权 | 服务运行时 |
| `<svc>_platform` | `IOT_PG_PLATFORM_PASSWORD` | `BYPASSRLS`；表级 DML 由迁移脚本按表显式 `GRANT`（PG-28） | 登记过的跨租户平台任务 |
| `<svc>_ro` | `IOT_PG_RO_PASSWORD` | 非 owner，`NOBYPASSRLS`，经默认权限获得只读 | 排障、报表 |
| `iot_monitor` | `IOT_PG_MONITOR_PASSWORD` | `pg_monitor` | postgres-exporter |

- app 账号不是表的 owner，加上 `FORCE ROW LEVEL SECURITY`，RLS 才对它生效；`make smoke` 会在 `iot_device` 中建临时表验证跨租户读写被拒绝、未设置租户时报错（fail closed）。
- 账号级超时按 PG-42 用 `ALTER ROLE … SET` 设置，与生产一致，本地集成测试同样会触发锁等待与长事务超时；`make smoke` 校验全部 56 个服务账号的 `rolconfig`：

  | 账号 | `statement_timeout` | `lock_timeout` | `idle_in_transaction_session_timeout` |
  |---|---|---|---|
  | `<svc>_app` | 5s | 2s | 30s |
  | `<svc>_ro` | 30s | 2s | 30s |
  | `<svc>_platform` | 60s | 5s | 60s |
  | `<svc>_migrator` | 15min | 5s | 60s |

- `PUBLIC` 对库和 `public` schema 的默认权限已收回；函数的 `EXECUTE` 只授予 app 与 platform。
- 已预加载 `pg_stat_statements` 并在每个库中创建扩展。
- 连接串示例（宿主机）：`postgres://device_app:<IOT_PG_APP_PASSWORD>@127.0.0.1:5432/iot_device?sslmode=disable`。
- 生产环境由 `iotctl` 初始化库、角色与默认权限，每个账号独立口令，经 PgBouncer 连接（PG-04、PG-05）。

### 6.2 Valkey

| 用户 | 口令变量 | key 权限 | 命令权限 |
|---|---|---|---|
| `default` | `IOT_VALKEY_PASSWORD` | 全部 | 全部（`requirepass`，只用于运维与 iotctl） |
| `connector` | `IOT_VALKEY_CONNECTOR_PASSWORD` | 读写 `iot:sess:*`、`iot:node:*` | 全部命令去掉 `@admin`、`@dangerous` 与 `KEYS`、`SCAN`、`RANDOMKEY`；无 pub/sub 频道 |
| `data-writer` | `IOT_VALKEY_DATA_WRITER_PASSWORD` | 读写 `iot:dp:*` | 同上 |
| `command` | `IOT_VALKEY_COMMAND_PASSWORD` | 读写 `iot:cq:*`；只读 `iot:sess:*`、`iot:node:*` | 同上 |
| `rule` | `IOT_VALKEY_RULE_PASSWORD` | 读写 `iot:rs:*`；只读 `iot:dp:*` | 同上 |
| `scheduler` | `IOT_VALKEY_SCHEDULER_PASSWORD` | 读写 `iot:sch:*` | 同上 |
| `reader` | `IOT_VALKEY_READER_PASSWORD` | 只读 `iot:sess:*`、`iot:node:*`、`iot:dp:*` | 只有 `@read`、`@connection`，去掉 `@dangerous` 与 `KEYS`、`SCAN`、`RANDOMKEY` |
| `monitor` | `IOT_VALKEY_MONITOR_PASSWORD` | 无 | `INFO`、`PING`、`CONFIG GET`、`CLIENT LIST`、`SLOWLOG`、`LATENCY`、`MEMORY STATS` 等 |

- ACL 的 key 模式只约束带 key 参数的命令。`KEYS`、`SCAN`、`RANDOMKEY` 遍历整个 keyspace，会返回其他前缀的 key 名（含租户与设备 ID），`KEYS` 还会阻塞 Valkey，因此所有业务用户都禁止这三个命令（`make smoke` 有反向用例）。业务代码只按确定的 key 访问；确需遍历时只能用 `default` 账号在运维工具中执行。
- key 前缀与写入方来自设计文档 §5.5；其他服务经 `pkg/session`、`pkg/latest` 只读访问时使用 `reader`。
- apigw（会话吊销、限流、幂等）、`pkg/cache`、`pkg/mq` inbox 等新的 key 前缀先登记到设计文档 §5.5，再在 `deploy/valkey/start.sh` 中增加对应用户，并同步 `.env.example`。
- `maxmemory 512mb` + `noeviction`：状态类数据不允许被淘汰，满时拒绝写入（runbook `IotInfraValkeyDown`）。

### 6.3 NATS

| 账号 | 用户 | 口令变量 | 本地授权 |
|---|---|---|---|
| `SYS` | `sys` | `IOT_NATS_SYS_PASSWORD` | 系统账号：`nats server list / report` 等运维查询 |
| `IOT` | `iotctl` | `IOT_NATS_IOTCTL_PASSWORD` | 账号内不受限：stream、KV bucket 的创建、更新、清空、删除 |
| `IOT` | `apigw`、`push`、`iam`、`product`、`device`、`pki`、`connector`、`processor`、`data`、`command`、`scheduler`、`script`、`rule`、`alarm`、`notify`、`ota`、`asset`、`edge`、`video` | `IOT_NATS_SERVICE_PASSWORD`（本地共用） | 禁止 `$JS.API.STREAM.DELETE.>`、`$JS.API.STREAM.PURGE.>`，其余放行 |

- JetStream 只对 `IOT` 账号开启（文件存储，`max_file_store` 10GB）；SYS 与 IOT 的 subject 空间互相隔离。
- stream 不在服务端配置中：由 iotctl 按 `deploy/nats/` 中的定义创建与更新（MQ-11）。
- 生产 subject 授权方案见第 8 节。

### 6.4 TDengine

| 账号 | 口令变量 | 说明 |
|---|---|---|
| `root` | `IOT_TDENGINE_ROOT_PASSWORD` | 镜像首次初始化时设置；只用于 schema 初始化与运维 |
| `iot_writer` | `IOT_TDENGINE_WRITER_PASSWORD` | data-writer 写入；`SYSINFO 0` |
| `iot_reader` | `IOT_TDENGINE_READER_PASSWORD` | data-api 查询；`SYSINFO 0` |

- 口令须满足 TDengine 的复杂度要求：8～16 位，包含大写、小写、数字、特殊字符中的至少三类。
- 库与超级表由 data 服务的 schema 管理器创建（database-tdengine.md），库级 `GRANT` 随建库由 iotctl / data 执行，因此 tdengine-init 只建账号、不授权。
- 只运行 taosd 与 taosAdapter（关闭 taosKeeper、taos-explorer、taosX）；Prometheus 抓取 taosAdapter 的 `/metrics`。

### 6.5 S3（SeaweedFS）

| 身份 | 变量 | 权限 |
|---|---|---|
| `admin` | `IOT_S3_ADMIN_ACCESS_KEY` / `IOT_S3_ADMIN_SECRET_KEY` | 全部（建桶、生命周期等运维操作） |
| `iot-app` | `IOT_S3_APP_ACCESS_KEY` / `IOT_S3_APP_SECRET_KEY` | 7 个平台 bucket 的 Read、Write、List、Tagging；不能建删桶 |

bucket：`iot-firmware`、`iot-files`、`iot-exports`、`iot-video`、`iot-edge`、`iot-archive`、`iot-observability`（设计文档 §5.5），由 s3-init 幂等创建。客户端使用 path-style 访问，endpoint 为 `http://127.0.0.1:8333`，region 任意（如 `us-east-1`），校验和设为 `WhenRequired`。

### 6.6 其他

| 组件 | 账号 / 密钥 | 变量 |
|---|---|---|
| ZLMediaKit | HTTP API secret（只允许字母、数字、`_`、`-`） | `IOT_ZLM_SECRET` |
| Grafana | 管理员 | `IOT_GRAFANA_ADMIN_USER` / `IOT_GRAFANA_ADMIN_PASSWORD` |
| Mailpit | 无认证，接受任意 SMTP 认证 | — |

## 7. 可观测性

| 用途 | 地址（默认端口） | 说明 |
|---|---|---|
| Grafana | `http://127.0.0.1:3000` | 数据源 Prometheus / Loki / Tempo / Alertmanager 已预置；看板「IoT 平台 / 基础设施」（UID `iot-infra`） |
| Prometheus | `http://127.0.0.1:9090` | 告警规则 `deploy/observability/prometheus/rules/`；业务服务抓取目标 `file_sd/*.yaml` |
| Alertmanager | `http://127.0.0.1:9093` | 全部告警发邮件到 Mailpit；`severity="info"` 不通知 |
| Mailpit | `http://127.0.0.1:8025` | 查看告警邮件 |

**服务接入**

- 追踪：`app.telemetry.enabled=true`，`app.telemetry.endpoint=127.0.0.1:4317`（容器内为 `otel-collector:4317`），`app.telemetry.sample_ratio=1.0`。
- 指标：在 `deploy/observability/prometheus/file_sd/iot-services.yaml` 登记管理端口（格式见文件注释），30 秒内自动生效；抓取使用 OpenMetrics 格式以保留 exemplar。
- 日志：以容器运行时直接输出 slog JSON 到 stdout，Collector 自动采集；在宿主机上直接运行的服务，日志不经过 Docker，不会进入 Loki。

**三向关联**（observability.md 第 4 节）

| 起点 | 跳转 | 配置 |
|---|---|---|
| Prometheus 指标的 exemplar | Tempo 追踪 | Prometheus 数据源 `exemplarTraceIdDestinations`（标签 `trace_id`） |
| Loki 日志 | Tempo 追踪 | Loki 数据源派生字段，匹配 structured metadata `trace_id` |
| Tempo 追踪 | Loki 日志 / Prometheus 指标 | `tracesToLogsV2`（按 `service_name` + `trace_id`）、`tracesToMetrics`（span-metrics）、`serviceMap` |

**采样**：Collector 尾部采样保留全部错误与慢请求（`IOT_TAIL_SAMPLING_SLOW_MS`，默认 1000ms），其余按 `IOT_TAIL_SAMPLING_PERCENT` 保留（本地默认 100，生产 10）。

**保留期**：Prometheus 7 天、Loki 7 天、Tempo 3 天。

**基础告警**：`IotInfraTargetDown`、`IotInfraPostgresDown`、`IotInfraValkeyDown`、`IotInfraNatsJetstreamStorageHigh`、`IotInfraOtelExportFailing`，runbook 位于 `docs/ops/runbooks/infra/`。

## 8. NATS 生产环境 subject 授权方案

本地环境为了不阻碍开发，服务用户只禁止了破坏性的 stream 操作。生产环境按 MQ-64、MQ-65 做最小授权：

1. **账号与凭据**：NATS 运行在 operator（JWT）模式，账号与用户由 `nsc` 管理并纳入配置即代码（`deploy/nats/`，私钥不入库）；账号仍为 `SYS` + `IOT`，`IOT` 内**每个部署单元**一个用户（如 `connector-mqtt`、`data-writer`、`data-api`、`rule-eval`、`rule-sink`），用户凭据（`.creds`）经 ExternalSecrets 挂载，服务以 `nats.creds_path` 读取。
2. **默认拒绝**：每个用户只授予 publish / subscribe 允许列表，禁止 `>` 全通配；JetStream API 只授予自己 durable 相关的 subject。
3. **通用授权**（所有服务用户）：

   | 方向 | subject | 用途 |
   |---|---|---|
   | publish | `$JS.API.INFO`、`$JS.API.STREAM.INFO.<自己用到的 stream>` | 启动时校验 stream（MQ-11） |
   | publish | `$JS.API.CONSUMER.CREATE.<stream>.<durable>.>`、`$JS.API.CONSUMER.INFO.<stream>.<durable>` | 幂等创建与查询自己的 durable |
   | publish | `$JS.API.CONSUMER.MSG.NEXT.<stream>.<durable>` | 拉取 |
   | publish | `$JS.ACK.<stream>.<durable>.>` | ack / nak / term |
   | subscribe | `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<durable>` | `pkg/mq` 补转超过最大投递次数的消息（MQ-50） |
   | publish | `$JS.API.STREAM.MSG.GET.<stream>`（stream 开启 `allow_direct` 时为 `$JS.API.DIRECT.GET.<stream>`） | 按通告中的序号取回原消息转入 DLQ（MQ-50） |
   | publish | `dom.<svc>.>`、`audit.<svc>.>`、`dlq.<svc>.>`、`task.<svc>.>` | outbox relay、业务审计、死信、内部任务 |
   | publish / subscribe | 选主 KV bucket 中本服务的 key（`$KV.<bucket>.<svc>.>`）及该 bucket 的 JetStream API | outbox relay 选主（`pkg/leader`，bucket 名由该库确定） |
   | subscribe | `_INBOX.<svc>.>` | PubAck 与请求应答（客户端设置自定义 inbox 前缀） |

   `<stream>` 与 `<durable>` 都必须写成具体名称，逐个列出：NATS 的 `*` 只匹配完整 token，`EVENTS_*`、`<svc>-*` 这类写法只是字面量，匹配不到任何 subject。分区流逐个展开（`EVENTS_0` … `EVENTS_7`），durable 取第 4 点表中「拉取的 durable」列的完整名称（如 `data-writer-tdengine`），两者的组合由生成脚本输出。
4. **按服务追加**（subject 与 durable 见 messaging-nats.md 第 4、10 节）：

   | 部署单元 | 追加的 publish | 追加的 subscribe | 拉取的 durable |
   |---|---|---|---|
   | connector-* | `iot.up.*`、`iot.trace.*` | `iot.down.<自身节点>`、`iot.node.<自身节点>.ctl`（allow_responses） | — |
   | processor | `iot.evt.>`、`iot.trace.*`、`iot.rpc.reply.*`、`iot.down.*` | — | `processor-uplink`（UPLINK） |
   | data-writer | — | — | `data-writer-tdengine`、`data-writer-latest`（EVENTS）、`data-writer-trace`（TRACE） |
   | data-api | `iot.up.*`（报文重放）、DLQ 重放目标 subject | — | 只读 DLQ：`$JS.API.STREAM.MSG.GET.DLQ` |
   | command | `iot.down.*`、`iot.node.*.ctl` | `iot.rpc.reply.*` | `command-reply`（EVENTS） |
   | device | `iot.up.*`（调试注入） | — | `device-status`（EVENTS） |
   | rule-eval | `sink.>`、`sub.>` | — | `rule-eval`（EVENTS） |
   | rule-sink | — | — | `rule-sink-<分组>`（SINK_<分组>） |
   | ota | — | — | `ota-progress`（EVENTS） |
   | notify | — | — | `notify-send`（NOTIFY） |
   | iam | `notify.>` | — | `iam-audit`（AUDIT） |
   | push | — | `rt.>` | — |
   | video-sip | `iot.up.*` | — | 按 video 设计文档登记 |
   | 其余服务 | `notify.>`（需要发通知时）、`rt.<tenant>.>` 的发布方按设计文档登记 | — | 按设计文档登记的完整 durable 名（如 `<svc>-dom-<用途>`，DOMAIN） |

5. **示例**（processor，operator 模式下由 `nsc edit user` 生成，以下为等价的服务端配置写法）：

   ```text
   processor: {
     publish: {
       allow: [
         "iot.evt.>", "iot.trace.*", "iot.rpc.reply.*", "iot.down.*",
         "dom.processor.>", "audit.processor.>", "dlq.processor.>",
         "$JS.API.INFO",
         "$JS.API.STREAM.INFO.UPLINK_0", "$JS.API.STREAM.INFO.EVENTS_0", "$JS.API.STREAM.INFO.TRACE_0",
         "$JS.API.CONSUMER.CREATE.UPLINK_0.processor-uplink.>",
         "$JS.API.CONSUMER.INFO.UPLINK_0.processor-uplink",
         "$JS.API.CONSUMER.MSG.NEXT.UPLINK_0.processor-uplink",
         "$JS.ACK.UPLINK_0.processor-uplink.>",
         "$JS.API.STREAM.MSG.GET.UPLINK_0"
       ]
     }
     subscribe: {
       allow: [
         "_INBOX.processor.>",
         "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.UPLINK_0.processor-uplink"
       ]
     }
   }
   ```

   分区 1～7 的 subject 按同样方式展开，由生成脚本输出，不手写。
6. **变更流程**：新增 subject 或 durable 时，同时修改 messaging-nats.md 的登记表与本授权方案（MQ-20），在测试环境用对应用户跑一遍集成测试确认没有 `Permissions Violation`（nats-server 日志与 `gnatsd_varz_*` 指标可见）后再发布。

## 9. demo profile 与关联验证

`demo` profile 运行由本仓库构建的服务。目前只有 P0 验收用的可观测性示例服务 **obsdemo**（`test/cmd/obsdemo`、`test/obsdemo`，改动记录 0019）；P1 起的业务服务与模拟器按同样的约定加入。

```mermaid
flowchart LR
  user["curl / e2e / verify-obs"] -->|"REST 18080"| demo["obsdemo<br/>httpx → grpc-gateway → grpcx<br/>EchoService"]
  demo -->|"OTLP traces"| otel["OTel Collector"]
  demo -->|"stdout slog JSON"| docker["Docker json-file"] -->|"filelog"| otel
  otel --> tempo[("Tempo")]
  otel --> loki[("Loki")]
  prom["Prometheus<br/>job iot-demo（DNS SD）"] -->|"/metrics（OpenMetrics + exemplar）"| demo
  tempo -->|"span-metrics / service-graph"| prom
  graf["Grafana<br/>看板 iot-obsdemo"] --> prom & tempo & loki
```

**约定**

- 服务定义写在 `deploy/compose/docker-compose.yaml` 的 `demo` 段（`profiles: [demo]`）。镜像由统一 Dockerfile 构建（`make docker-demo`，即 `scripts/docker-build.sh <名称>`，见[容器镜像](container-images.md)），标签为 compose 项目名、`pull_policy: never`，多套环境互不覆盖。新增服务时把名称加入 Makefile 的 `DEMO_IMAGES`。
- 运行约束与生产 Pod 一致：`read_only: true`、`cap_drop: [ALL]`、`no-new-privileges`。distroless 镜像没有 shell 与 wget，healthcheck 使用 `pkg/app/cli` 内置的 `probe` 子命令（`["CMD", "/usr/local/bin/app", "probe"]`，参数见[容器镜像](container-images.md)第 2 节）。
- 口令以 `_FILE` 形式注入（CFG-30）：compose `secrets` 的文件由 `make env` 根据 `.env` 生成到 `deploy/compose/data/secrets/`（只读根文件系统的服务只支持 `file` 来源的 secret）。
- 追踪导出到 `otel-collector:4317`（`app.telemetry.sample_ratio=1`）；日志输出 slog JSON 到 stdout，由 Collector 采集；Prometheus 以 DNS 服务发现抓取管理端口（`iot-demo` 任务，`service` 标签取服务名），容器未运行时解析不到地址，不会产生 down 目标。
- 依赖用 `depends_on` 声明；需要迁移的服务用同一镜像的 `migrate` 子命令作为一次性服务（`<svc>-migrate`），并加入 Makefile 的 `COMPOSE_INIT_SERVICES`。

**obsdemo**

| 项 | 内容 |
|---|---|
| REST | `GET /api/v1/testing/public-echo/{message}`（匿名）、`POST /api/v1/testing/echo`（需 `Authorization: Bearer $IOT_DEMO_API_TOKEN`）、`POST /api/v1/testing/fail`（按请求返回错误，如 `{"code":5,"reason":"DEVICE_NOT_FOUND"}`） |
| 认证 | 模拟 apigw：Bearer 令牌校验通过后用进程内临时 Ed25519 密钥签发内部主体令牌，gRPC 服务端按 `(iot.common.v1.auth)` 注解鉴权 |
| 指标 | `grpc_server_handling_seconds`、`iot_http_request_duration_seconds`、`iot_obsdemo_echo_duration_seconds`（均带 `trace_id` exemplar）、`iot_obsdemo_echo_requests_total` |
| 看板 | Grafana「IoT 平台 / 示例服务 obsdemo」（UID `iot-obsdemo`）：RED 指标（延迟面板显示 exemplar）、最近的追踪、日志 |

```bash
curl -s http://127.0.0.1:18080/api/v1/testing/public-echo/hello
set -a; . deploy/compose/.env; set +a   # 读取 IOT_DEMO_API_TOKEN
curl -s -X POST -H "Authorization: Bearer ${IOT_DEMO_API_TOKEN}" -d '{"message":"hi"}' http://127.0.0.1:18080/api/v1/testing/echo
```

**关联验证 `make verify-obs`**（`scripts/verify-observability.sh`，依赖 jq）：向 obsdemo 发送带 `traceparent` 的请求，然后全部经 Grafana 的数据源代理（即在 Grafana 中点击跳转时实际走的路径）验证：

1. Prometheus / Loki / Tempo 数据源 health 正常，关联配置齐全（exemplar → Tempo、Loki 派生字段 → Tempo、Tempo → Loki / Prometheus、serviceMap），示例服务看板已加载；
2. gRPC、HTTP、业务三个延迟直方图都有 exemplar，且 `trace_id` 属于本次发出的请求；
3. 该 trace 在 Tempo 中可查，包含 obsdemo 的 HTTP、gRPC 与业务 span；
4. 用 Tempo 数据源 `tracesToLogsV2` 的查询模板，在 Loki 中按该 `trace_id` 查到 obsdemo 的日志，日志带 `trace_id` 字段（Loki 派生字段据此跳回 Tempo）；
5. Tempo 的 span-metrics 与 service-graph 已写入 Prometheus。

`VERIFY_TIMEOUT`（默认 180 秒）控制异步链路的最长等待时间，`VERIFY_REQUESTS`（默认 30）控制请求数。

**在 Grafana 中手工跳转**：打开看板 `iot-obsdemo` → 在「HTTP P99 延迟」等面板上悬停 exemplar 菱形点 →「查看追踪」进入 Tempo → 在 span 上点击「Logs for this span」进入 Loki → 展开日志行，`trace_id` 派生字段「查看追踪」回到 Tempo。

## 10. 多套环境并存

同一台机器上运行多套环境（如并行开发的多个 worktree）时，在各自的 `deploy/compose/.env` 中修改：

- `COMPOSE_PROJECT_NAME`：容器、网络、数据卷都以它为前缀，Collector 也只采集该项目的日志；
- 全部宿主端口变量（含 `IOT_ZLM_RTP_PORT`、`IOT_ZLM_RTP_PORT_RANGE`）。

`make smoke` 读取同一份 `.env`，会自动使用修改后的端口。

## 11. 排障

| 现象 | 排查 |
|---|---|
| `make up` 报 `缺少 IOT_xxx` | `.env` 由旧模板生成，缺少新变量：执行 `make env` 查看缺少的变量，参照 `.env.example` 补充 |
| `make up` 报端口被占用（`address already in use`） | `ss -ltnp \| grep <端口>` 找到占用进程；或在 `.env` 中改端口 |
| `make up` 超时，某服务一直 `starting` | `make logs S=<服务>`；`docker inspect --format '{{json .State.Health}}' <容器>` 查看 healthcheck 输出；首次启动拉镜像较慢，可调大 `UP_TIMEOUT`（秒） |
| postgres 一直不 healthy | 首次启动会执行建库脚本（约 10 秒）；脚本失败时看 `make logs S=postgres`。数据卷已存在时不会重新执行初始化 |
| 修改口令后连接失败 | 见第 6 节说明；本地数据不重要时直接 `make clean-data CONFIRM=1 && make up` |
| tdengine-init 失败：口令不满足复杂度 | 按第 6.4 节要求修改 `IOT_TDENGINE_*_PASSWORD` |
| NATS 客户端报 `Permissions Violation` | nats-server 日志会记录用户与 subject（`make logs S=nats`）；本地只禁止删除、清空 stream，这类操作改用 iotctl 用户 |
| Valkey 报 `NOPERM` | `valkey-cli ... ACL LOG` 查看被拒绝的 key / 命令；对照第 6.2 节确认使用了正确的用户 |
| Loki 中看不到容器日志 | 确认 Docker 数据目录与 `IOT_DOCKER_CONTAINERS_DIR` 一致；`make logs S=otel-collector` 查看 filelog 报错；只采集 Collector 启动之后产生的日志 |
| Tempo 中查不到追踪 | 尾部采样等待 10 秒后才导出；确认 `IOT_TAIL_SAMPLING_PERCENT` 未被调低；服务的 `app.telemetry.endpoint` 指向 4317 |
| Grafana 数据源报错 | `make smoke` 的「Grafana 数据源 health」一项会输出各数据源的错误信息 |
| 告警邮件收不到 | Alertmanager 首次通知等待 `group_wait` 10 秒；在 Mailpit 搜索告警名；`make logs S=alertmanager` |
| ZLMediaKit API 返回 `-100` | secret 错误或来源地址不在 `allow_ip_range` 中 |
| 磁盘占用过大 | `docker system df -v` 查看各数据卷；`make clean-data CONFIRM=1` 清空本项目数据 |

## 12. 与生产环境的差异

| 方面 | 本地 | 生产 |
|---|---|---|
| 高可用 | 全部单节点 | 见设计文档 §3、§9 |
| PostgreSQL | 直连；同类账号共用口令；初始化脚本建库 | CloudNativePG + PgBouncer；iotctl 初始化；每账号独立口令 |
| NATS | 口令认证；只禁止破坏性 stream 操作 | operator（JWT）模式；按 subject 最小授权（第 8 节）；R3 |
| TDengine | 单节点，root 口令来自 `.env` | 3+ dnode；`REPLICA 3`；NetworkPolicy 只放行 data |
| 对象存储 | SeaweedFS 单进程 | 云 OSS / S3 或 Ceph RGW，Loki / Tempo / Thanos 后端同样在 S3 |
| 可观测性 | 单个 Collector 兼任 agent 与 gateway；Prometheus 无 Thanos；本地文件存储 | DaemonSet agent + gateway；Thanos；S3 后端 |
| 采样 | 其余请求保留 100% | 10%（以压测结果校准） |
| 传输加密 | 无 | 服务网格 mTLS / 组件 TLS |
| 密钥注入 | `.env` 环境变量 | ExternalSecrets 挂载的 Secret 文件（`*_FILE`） |
