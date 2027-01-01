# 本地全栈环境（deploy/compose）

| 项目 | 内容 |
|---|---|
| 适用范围 | 本机开发、联调、演示与技术验证；不得用于共享或生产环境 |
| 入口 | `make up` / `make smoke` / `make verify-obs`（`make help` 的「本地环境」分组） |
| 配置 | `deploy/compose/docker-compose.yaml`、`deploy/{postgres,valkey,nats,tdengine,seaweedfs,zlm,observability}/**` |
| 口令与端口 | `deploy/compose/.env`（由 `.env.example` 生成，已被 git 忽略） |
| 依据 | 设计文档 §3、§5.4、§5.5、§5.12、§9；ADR-0011；改动记录 0006、0019（demo profile 与示例服务）、0035（iam 接入）、0044（apigw 接入）、0055（product 接入）、0075（device 接入）、[0081](../0081-pki-deploy-observability-e2e.md)（pki 接入）、[P3 上线与恢复](p3-upgrade.md) |

## 1. 前置条件

| 依赖 | 要求 | 说明 |
|---|---|---|
| Docker Engine | 24 及以上（本机验证 29.8） | Linux 或 WSL2 中的原生 Docker Engine。Docker Desktop 的容器日志目录不在宿主机上，需修改 `IOT_DOCKER_CONTAINERS_DIR` 或接受容器日志不进 Loki |
| Docker Compose | v2.24 及以上（本机验证 v5.5） | 用到 `--wait --wait-timeout`、`dockerfile_inline`、healthcheck `start_interval` |
| bash、curl | — | `make smoke` 在宿主机上执行；其余工具（psql、valkey-cli、nats、aws、telemetrygen）都在容器内运行 |
| jq | 1.6 及以上 | `make up` 在启动前检查最终端口映射，`make verify-obs` 解析 Grafana / Prometheus / Tempo / Loki 的 JSON 响应 |
| git | — | `make up` 构建示例服务镜像，构建上下文取自 `git ls-files`（见[容器镜像](container-images.md)） |
| OpenSSL | 3.0 及以上 | 生成并验证本机 MQTT、HTTPS 和 WSS 服务端证书 |
| 资源 | 至少 4 核、8 GiB 内存、30 GiB 可用磁盘 | 镜像构建、全栈联调和规模压测对资源的需求不同。压测前单独核对连接、CPU、存储与端口余量 |

## 2. 快速开始

以下命令适用于独立空环境。**完整 `make e2e` 会在 EVENTS 注入截断消息并留下处理证明缺口。** 如需全量验收，在首次启动前按[全栈验收手册](p1-e2e.md#本地复现)准备可回收的隔离项目，日常环境跳过这一步验收。专项检查见 [P3 功能验收](p3-acceptance.md)。保留旧卷时请先按 [P3 升级手册](p3-upgrade.md)封存上行与写入者，检查凭据、幂等水位及对象权限。重建空卷无法验证原有数据的升级路径。

```bash
make up          # 构建镜像，依次建流、建库、迁移、校验写入消费者并启动服务
make smoke       # 冒烟验证：账号权限、存储、追踪 / 日志 / 指标 / 告警链路
make verify-obs  # 示例服务的指标 exemplar → Tempo 追踪 → Loki 日志关联验证（第 9 节）
make partitions  # 在四个库独立检查月分区
make seed        # 创建演示租户、演示产品与设备，并预置独立的 p3subscriber
make e2e         # 需要先 make seed，验证 MQTT、读写、下行、规则、告警、站内信、托管订阅与北向安全
make ps          # 查看状态
make logs S=nats # 跟踪某个服务的日志（S 可写多个，省略则跟踪全部）
make down        # 停止并删除容器，保留数据卷
make clean-data CONFIRM=1   # 删除容器与全部数据卷（不可恢复）
```

只需要部分组件时：`make up-infra`（数据与中间件）、`make up-obs`（可观测性栈）。

| 目标 | 作用 |
|---|---|
| `make env` | 由 `.env.example` 生成 `.env`（已存在则不覆盖），检查 `.env` 是否缺少模板中新增的变量，生成 compose secret 文件（`deploy/compose/data/secrets/`，已被 git 忽略），并调用 `bin/iotctl jwt keypair` 按需生成本地 Ed25519 密钥对（`data/secrets/keys/`，已存在则跳过，见第 6.7 节），按第 6.11 节初始化 PKI 开发材料 |
| `make docker-demo` | 构建 `DEMO_IMAGES` 列出的本仓库镜像，标签取 `.env` 中的 `COMPOSE_PROJECT_NAME`。模拟器作为宿主进程单独运行 |
| `make up` | 启动 `infra`、`observability` 和 `demo`。在启动前检查端口映射。应用等待数据库、建流、S3 和消费者检查成功。首次上线顺序见第 9 节 |
| `make seed` | 需先 `make up`：iotctl 初始化 TDengine 库并执行种子步骤，然后运行 `iam-seed`（`iam seed demo`，演示租户 `demo` 与用户 `admin`、`viewer`，口令为 `IOT_IAM_SEED_PASSWORD`；已存在则不修改），接着执行 `deploy/compose/seed-product.sh`：经 apigw 以 demo 租户管理员登录，创建演示产品「演示水泵」（品类水泵的标准模板）、发布物模型 v1 并发布产品；已存在时只补齐未完成的步骤（product 设计 §20 Q7）。最后执行 `deploy/compose/seed-device.sh`，按产品和设备名补齐 `pump-001`、`pump-002`，不覆盖已存在的设备 |
| `make e2e` | 需先 `make up` 与 `make seed`：e2e 用例（`test/e2e`，含 `test/e2e/security`），检查 P1 服务与数据面各副本 `/readyz`，用 SDK 验证 MQTT，用 WS 和 SSE 验证 push。iam、product、device 与 pki 的 REST 用例全部经 apigw（`IOT_E2E_APIGW_URL`）：测试租户编码以 `e2e-` 开头、结束时停用；「新建租户后立即代租户写」之前先读 apigw 管理端口的 `/metrics`（`IOT_E2E_APIGW_ADMIN_URL`），确认 `rebuild_min_interval` 内没有全量重建；平台租户的验证码恒为 ALWAYS，平台超级管理员 `admin` 的访问令牌由测试以本地用户令牌签名密钥 `keys/iamdev1.key`（`IOT_E2E_IAM_JWT_KEY_FILE`）签发；安全用例以 demo 租户管理员登录（`IOT_E2E_IAM_SEED_PASSWORD`）；product 的内部接口由测试以 `keys/devicedev1.key`、`keys/datadev1.key`（`IOT_E2E_KEYS_DIR`）按 device、data 的服务身份签发令牌，经 product 的 gRPC 端口（`IOT_E2E_PRODUCT_GRPC_ADDR`）调用。device 内部接口由 `connectordev1` 与 `datadev1` 通过 `IOT_E2E_DEVICE_GRPC_ADDR` 验证。pki 的内部接口和签发链分别通过 `IOT_E2E_PKI_GRPC_ADDR` 与 `IOT_E2E_PKI_TRUST_FILE` 核对 |
| `make partitions` | 按顺序运行 scheduler、rule、alarm、notify 的独立 `migrate partitions`，凭据仅来自迁移作业 |
| `make verify-obs-p3` | 只读核验与受控追踪、消息编号关联的 P3 业务观测数据，使用方法见 [P3 手册](p3-upgrade.md) |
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
    s3init["s3-init<br/>8 个 bucket"]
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
| `infra` | postgres、valkey、nats、tdengine、tdengine-init、tdengine-reader-adapter、seaweedfs、s3-init、zlmediakit | `*-init` 为一次性初始化服务，幂等，可重复执行 |
| `observability` | otel-collector、prometheus、alertmanager、loki、tempo、grafana、mailpit、postgres-exporter、redis-exporter、nats-exporter | otel-collector / loki / tempo 的官方镜像没有 shell，compose 用 `dockerfile_inline` 叠加静态 busybox（`busybox:1.38.0-musl`）做 healthcheck，镜像名 `starling-local/*` |
| `tools` | nats-box、aws-cli、telemetrygen、iam-seed、iam-dek-rewrap 及四个分区维护作业 | 一次性工具，用 `run` 指定服务运行，不需要用 `--profile tools` 启用：nats-box、aws-cli、telemetrygen 直接 `docker compose ... run --rm <服务> <命令>`（smoke 也这样用）；iam-seed、iam-dek-rewrap 依赖 infra 的服务，运行时带 `--profile infra --profile demo`（第 9 节）。`iam-seed` 只由 `make seed` 执行。单独启用 `--profile tools` 时，compose 找不到 iam-seed 依赖的 infra 服务，会报 `depends on undefined service` |
| `demo` | obsdemo、iam、device、product、pki、apigw、scheduler、script-p0 / p1 / r0、processor、command、data-writer / api、connector-1 / 2、push、rule-eval / sink-default、alarm、notify-api / egress、local-ingress 及各项前置作业 | 见第 9 节 |

镜像版本全部固定：

| 类别 | 镜像 |
|---|---|
| 数据存储 | `postgres:17.11`、`valkey/valkey:8.1.11`、`tdengine/tsdb:3.4.3.9`、`chrislusf/seaweedfs:4.52` |
| 消息 | `nats:2.15.4-alpine`（与 `nats:2.15.4` 同版本；默认镜像基于 scratch，没有 healthcheck 可用的命令） |
| 媒体 | `zlmediakit/zlmediakit@sha256:96182a1d07cea1ed9ec6d8bdd9df5a0524b7dc3281f17ec7bf71967117806e94`（上游只发布滚动标签，按 digest 固定） |
| 可观测性 | `otel/opentelemetry-collector-contrib:0.165.0`、`prom/prometheus:v3.16.0`、`prom/alertmanager:v0.34.2`、`grafana/grafana:13.2.5`、`grafana/loki:3.6.20`、`grafana/tempo:2.10.10` |
| exporter | `prometheuscommunity/postgres-exporter:v0.21.1`、`oliver006/redis_exporter:v1.99.0-alpine`、`natsio/prometheus-nats-exporter:0.20.3` |
| 开发入口 | `nginx:1.31.11-alpine`，签票和托管订阅使用同一 TLS 终止点 |
| 其他 | `axllent/mailpit:v1.34.0`、`busybox:1.38.0-musl`、`natsio/nats-box:0.20.2`、`amazon/aws-cli:2.39.6`、`ghcr.io/open-telemetry/opentelemetry-collector-contrib/telemetrygen:v0.166.0` |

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
| iam | 18081 / 19001 / 19091 | `IOT_IAM_HTTP_PORT` / `IOT_IAM_GRPC_PORT` / `IOT_IAM_ADMIN_PORT` | 8080 / 9000 / 9090 | 固定 127.0.0.1 | HTTP（只有 `/.well-known/jwks.json`）/ gRPC / 管理端口（`/metrics`、`/readyz`） |
| product | 19003 / 19093 | `IOT_PRODUCT_GRPC_PORT` / `IOT_PRODUCT_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | gRPC（对外服务经 apigw 转码；`InternalService` 供下游服务与 e2e 调用）/ 管理端口（`/metrics`、`/readyz`）；没有业务 HTTP 端口 |
| pki | 19005 / 19095 | `IOT_PKI_GRPC_PORT` / `IOT_PKI_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部查绑定和 CRL，证书管理经 apigw |
| device | 19004 / 19094 | `IOT_DEVICE_GRPC_PORT` / `IOT_DEVICE_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口，北向经 apigw |
| apigw | 18082 / 19092 | `IOT_APIGW_HTTP_PORT` / `IOT_APIGW_ADMIN_PORT` | 8080 / 9090 | 固定 127.0.0.1 | 北向 REST（`/api/v1/...`、`/.well-known/jwks.json`、`/docs`）/ 管理端口（`/metrics`、`/readyz`） |
| tdengine-reader-adapter | 6051 | `IOT_TDENGINE_READER_PORT` | 6041 | `IOT_BIND_ADDR` | data-api 专用查询端点，限制 SQL 前缀，启用 SQL、STMT 审计 |
| scheduler | 19006 / 19106 | `IOT_SCHEDULER_GRPC_PORT` / `IOT_SCHEDULER_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| script-p0 | 19010 / 19110 | `IOT_SCRIPT_P0_GRPC_PORT` / `IOT_SCRIPT_P0_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| script-p1 | 19011 / 19111 | `IOT_SCRIPT_P1_GRPC_PORT` / `IOT_SCRIPT_P1_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| processor | 19012 / 19112 | `IOT_PROCESSOR_GRPC_PORT` / `IOT_PROCESSOR_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| command | 19013 / 19113 | `IOT_COMMAND_GRPC_PORT` / `IOT_COMMAND_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| data-api | 19014 / 19114 | `IOT_DATA_API_GRPC_PORT` / `IOT_DATA_API_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| connector-1 | 19016 / 19116 | `IOT_CONNECTOR1_GRPC_PORT` / `IOT_CONNECTOR1_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| connector-1 | 1883 / 8883 / 8083 / 8084 | `IOT_CONNECTOR1_MQTT_PORT` / `IOT_CONNECTOR1_MQTTS_PORT` / `IOT_CONNECTOR1_WS_PORT` / `IOT_CONNECTOR1_WSS_PORT` | 1883 / 8883 / 8083 / 8084 | `IOT_BIND_ADDR` | MQTT、MQTT over TLS、WS 与 WSS，后两者使用 `/mqtt` |
| connector-2 | 19017 / 19117 | `IOT_CONNECTOR2_GRPC_PORT` / `IOT_CONNECTOR2_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| connector-2 | 21883 / 28883 / 28083 / 28084 | `IOT_CONNECTOR2_MQTT_PORT` / `IOT_CONNECTOR2_MQTTS_PORT` / `IOT_CONNECTOR2_WS_PORT` / `IOT_CONNECTOR2_WSS_PORT` | 1883 / 8883 / 8083 / 8084 | `IOT_BIND_ADDR` | MQTT、MQTT over TLS、WS 与 WSS，后两者使用 `/mqtt` |
| data-writer | 19115 | `IOT_DATA_WRITER_ADMIN_PORT` | 9090 | 固定 127.0.0.1 | 仅管理端口 |
| push | 18083 / 19096 | `IOT_PUSH_HTTP_PORT` / `IOT_PUSH_ADMIN_PORT` | 8080 / 9090 | 固定 127.0.0.1 | WS 与 SSE、管理端口 |
| rule-eval | 19030 / 18090 / 19130 | `IOT_RULE_EVAL_GRPC_PORT` / `IOT_RULE_EVAL_HTTP_PORT` / `IOT_RULE_EVAL_ADMIN_PORT` | 9000 / 8080 / 9090 | 固定 127.0.0.1 | 内部 gRPC、订阅 WS 和管理端口 |
| rule-sink-default | 19131 | `IOT_RULE_SINK_DEFAULT_ADMIN_PORT` | 9090 | 固定 127.0.0.1 | 隔离网络，经 local-ingress 透传管理端口 |
| alarm | 19032 / 19132 | `IOT_ALARM_GRPC_PORT` / `IOT_ALARM_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| notify-api | 19033 / 19133 | `IOT_NOTIFY_API_GRPC_PORT` / `IOT_NOTIFY_API_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC 与管理端口 |
| notify-egress | 19134 | `IOT_NOTIFY_EGRESS_ADMIN_PORT` | 9090 | 固定 127.0.0.1 | 隔离网络，经 local-ingress 透传管理端口 |
| script-r0 | 19035 / 19135 | `IOT_SCRIPT_R0_GRPC_PORT` / `IOT_SCRIPT_R0_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 隔离网络，经 local-ingress 透传 gRPC 和管理端口 |
| iam-egress | 19037 / 19137 | `IOT_IAM_EGRESS_GRPC_PORT` / `IOT_IAM_EGRESS_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 隔离网络，经 local-ingress 透传 gRPC 和管理端口 |
| ota | 19036 / 19136 | `IOT_OTA_GRPC_PORT` / `IOT_OTA_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | gRPC 健康检查和管理端口 |
| local-ingress | 18443 | `IOT_LOCAL_HTTPS_PORT` | 8443 | 固定 127.0.0.1 | 本地 HTTPS 与 WSS |
| simulator | 19120 | `IOT_SIMULATOR_APP__ADMIN__ADDR` 或 `make load` 的 `IOT_LOAD_SIMULATOR_PORT` | 宿主进程 | 默认 127.0.0.1，压测时使用 Docker 宿主网关地址 | `/metrics`、`/healthz`，独立开发运行另可开 pprof |
| device-2 | 19025 | `IOT_LOAD_DEVICE2_GRPC_PORT` | 9000 | 固定 127.0.0.1 | 仅压测环境，供接入节点 2 和 4 调用设备认证 gRPC |
| connector-load-1～4 | 1883、11883、21883、31883 / 19021～19024 / 19121～19124 | `IOT_LOAD_CONNECTOR{1..4}_{MQTT,GRPC,ADMIN}_PORT` | 宿主网络 | MQTT 与 gRPC 固定 127.0.0.1，管理端口绑定宿主网关地址 | MQTT over TCP / gRPC / 管理端口（`/metrics`、`/readyz`） |

- `make up` 通过 `deploy/compose/check-ports.sh` 检查 Compose 最终清单。相同协议的同址或通配冲突、非回环的调试端口、无效端口都会中止启动。另需核对宿主机上其他项目、进程和桥接子网。
- 本地入口为 `https://127.0.0.1:18443`，信任链为 `deploy/compose/data/secrets/p3/tls/ca.crt`。REST 走 `/api/v1/`，push 走 `/api/v1/realtime/`，托管订阅 WSS 走 `/ws/v1/ruleSubscriptions/`。代理保留原始 Host，覆盖协议和来源头。签票与升级使用同一客户端地址。直接连接 18090 并伪造转发头会被拒绝。
- RTP 端口要求宿主端口与容器端口一致：设备按 SDP 中的端口推流，ZLMediaKit 只知道容器内的端口。修改这两个变量会同时作用于端口映射和 ZLMediaKit 配置。
- exporter、Collector 自身指标（8888）、taosAdapter `/metrics` 不映射到宿主，只在 compose 网络内被 Prometheus 抓取。
- 多套环境并存时，所有端口变量（含 ZLMediaKit 的 RTP 端口段）之间也不能重叠：Docker 对端口段中某个端口已被占用的情况可能只是不发布该容器的端口而不报错（容器仍为 healthy），`make smoke` 的 ZLMediaKit 检查会因此失败。
- 宿主机的 9090 被 Prometheus 占用，与 `pkg/app` 管理端口的默认值 `:9090` 冲突：在宿主机上直接运行服务时，把 `app.admin.addr` 改为其他端口（如 `:19090`）。

## 6. 账号

除本地生成的数据面消息、缓存和 PKI 导入、消息账号口令外，其余口令来自 `deploy/compose/.env`，配置文件中不出现口令：PostgreSQL 由初始化脚本读取环境变量，Valkey、SeaweedFS、ZLMediaKit 由启动脚本根据环境变量生成配置，NATS 配置用 `$VAR` 引用环境变量，TDengine 使用镜像原生的 `TAOS_ROOT_PASSWORD`。本仓库构建的服务（obsdemo、iam、apigw、device、product、pki、iotctl）不读 `.env`：`make env` 把需要的变量写成 secret 文件，以 compose secret 挂载并经 `*_FILE` 注入（第 6.7 节）。

> 修改 `.env` 中的口令后：Valkey、NATS、SeaweedFS、ZLMediaKit 在容器重建（`make up`）时生效；PostgreSQL、TDengine root、Grafana 管理员只在首次初始化时读取口令。PostgreSQL 执行 `docker compose ... exec postgres /docker-entrypoint-initdb.d/10-iot-databases.sh` 同步；TDengine 业务账号由 `make up` 中的 tdengine-init 同步，root 口令需在 TDengine 中手工 `ALTER USER`；Grafana 用 `docker compose ... exec grafana grafana cli admin reset-admin-password <口令>`；或者 `make clean-data CONFIRM=1` 后全部重建。

### 6.1 PostgreSQL

14 个库：`iot_iam`、`iot_product`、`iot_device`、`iot_pki`、`iot_command`、`iot_scheduler`、`iot_rule`、`iot_alarm`、`iot_notify`、`iot_ota`、`iot_data`、`iot_asset`、`iot_edge`、`iot_video`。每个库 `iot_<svc>` 有四个通用账号（database-postgresql.md PG-03）。`iot_pki` 另有导入账号 `pki_importer`，由 `pki-pg-init` 创建，权限见第 6.11 节。

| 账号 | 口令变量 | 属性与权限 | 使用方 |
|---|---|---|---|
| `postgres` | `IOT_PG_SUPERUSER_PASSWORD` | 超级用户 | 只用于初始化与排障 |
| `<svc>_migrator` | `IOT_PG_MIGRATOR_PASSWORD` | 库与 `public` schema 的 owner，`NOBYPASSRLS` | `<svc> migrate`、iam 的分区维护器 |
| `<svc>_app` | `IOT_PG_APP_PASSWORD` | **非 owner**，`NOBYPASSRLS`；经默认权限获得 migrator 所建表的 DML、序列使用权 | 服务运行时 |
| `<svc>_platform` | `IOT_PG_PLATFORM_PASSWORD` | `BYPASSRLS`；表级 DML 由迁移脚本按表显式 `GRANT`（PG-28） | 登记过的跨租户平台任务 |
| `<svc>_ro` | `IOT_PG_RO_PASSWORD` | 非 owner，`NOBYPASSRLS`，经默认权限获得只读 | 排障、报表 |
| `data_writer_app` | `p3/pg_data_writer_password` | 只操作写入者授权的表与列，不持有平台权限 | data-writer |
| `rule_sink_default` | `p3/pg_rule_sink_default_password` | 仅继承无登录角色 `rule_sink_app`，有限列权限与本组 RLS | rule-sink-default |
| `iot_monitor` | `IOT_PG_MONITOR_PASSWORD` | `pg_monitor` | postgres-exporter |

- app 账号不是表的 owner，加上 `FORCE ROW LEVEL SECURITY`，RLS 才对它生效；`make smoke` 会在 `iot_device` 中建临时表验证跨租户读写被拒绝、未设置租户时报错（fail closed）。
- PostgreSQL 就绪后，`purge-pg-init` 为 P4 的 11 个库补建清理账号，原有账号保留口令。`make env` 首次生成 `data/secrets/pg_purge_password`，该文件须与数据卷一起保存。挂载缺失或登录失败时按备份恢复口令，再运行 `make up`。本地各清理账号共用这个口令。
- 账号级超时按 PG-42 用 `ALTER ROLE … SET` 设置，与生产一致，本地集成测试同样会触发锁等待与长事务超时；`make smoke` 校验 56 个通用账号和 11 个清理账号的 `rolconfig`：

  | 账号 | `statement_timeout` | `lock_timeout` | `idle_in_transaction_session_timeout` |
  |---|---|---|---|
  | `<svc>_app` | 5s | 2s | 30s |
  | `<svc>_ro` | 30s | 2s | 30s |
  | `<svc>_platform` | 60s | 5s | 60s |
  | `<svc>_migrator` | 15min | 5s | 60s |
  | `<svc>_purge` | 10min | 5s | 60s |

- `PUBLIC` 对库和 `public` schema 的默认权限已收回；函数的 `EXECUTE` 只授予 app 与 platform。
- 已预加载 `pg_stat_statements` 并在每个库中创建扩展。
- 连接串示例（宿主机）：`postgres://device_app:<IOT_PG_APP_PASSWORD>@127.0.0.1:5432/iot_device?sslmode=disable`。
- 生产环境由 [`iotctl pg init`](iotctl.md#13-postgresql-分库初始化) 直连主库初始化库、角色与默认权限，每个账号独立口令，业务经 PgBouncer 连接（PG-04、PG-05）。

iam、product、device、pki、scheduler、command、data、rule、alarm、notify 和 ota 使用 `migrate up`。`rule-pg-init` 和 `data-pg-init` 先核对通用角色并初始化专属账号。作业仅挂载运行迁移所需的配置与凭据。独立部署方式见 [Helm 工作负载说明](../../deploy/helm/starling/README.md)。

### 6.2 Valkey

升级已有环境时，在 `deploy/compose/.env` 补充独立的 `IOT_VALKEY_DEVICE_PASSWORD`，执行 `make env` 更新凭据文件。先更新 Valkey ACL，再启动 device。

processor 的到期判定需要读取 `iot:node:index`。升级已有环境时先重启 `valkey` 容器，由 `start.sh` 生成新的授权，再更新 processor。自行维护 ACL 的环境先执行 `ACL SETUSER processor '%R~iot:node:index'` 并写回 ACL 配置。ACL 不随复制传播，Cluster 的每个主从节点都要执行。次序颠倒时 processor 照常运行，但短暂断开后重连的设备会多一条离线记录，并触发 [`IotProcessorTimerSessionDegraded`](runbooks/processor/iot-processor-timer-session-degraded.md)。

| 用户 | 口令变量 | key 权限 | 命令权限 |
|---|---|---|---|
| `default` | `IOT_VALKEY_PASSWORD` | 全部 | 全部（`requirepass`，只用于运维与 iotctl） |
| `connector` | `IOT_VALKEY_CONNECTOR_PASSWORD` | 读写 `iot:sess:*`、`iot:node:*`、`iot:rl:connector:*`（连接频率、IP 与租户准入限流） | 全部命令去掉 `@admin`、`@dangerous` 与 `KEYS`、`SCAN`、`RANDOMKEY`；无 pub/sub 频道 |
| `processor`（P2） | `IOT_VALKEY_PROCESSOR_PASSWORD` | 读写 `iot:proc:*`（去重窗口）；只读 `iot:sess:*`、`iot:node:index`（`%R~`，离线防抖到期复核） | 同上 |
| `data-writer` | `IOT_VALKEY_DATA_WRITER_PASSWORD` | 读写 `iot:dp:*` 与 `iot:dp-proof:*` | 同上 |
| `data-api`（P2） | `IOT_VALKEY_DATA_API_PASSWORD` | 只读 `iot:dp:*`（`%R~`，最新值查询） | 同上 |
| `command` | `IOT_VALKEY_COMMAND_PASSWORD` | 读写 `iot:cq:*`、`iot:rl:command:*`（广播频率）；只读 `iot:sess:*`、`iot:node:*` | 同上 |
| `rule` | `IOT_VALKEY_RULE_PASSWORD` | 读写 `iot:rs:*` 和 `iot:rl:rule:*`，仅可读取 `iot:dp:*` 和 `iot:dp-proof:*` | 同上 |
| `scheduler` | `IOT_VALKEY_SCHEDULER_PASSWORD` | 读写 `iot:sch:*` | 同上 |
| `device` | `IOT_VALKEY_DEVICE_PASSWORD` | 读写 `iot:rl:device:*`、`iot:nonce:device:*`，只读 `iot:sess:*` | 建连、集群槽查询、`HGETALL`、`GET`、`SET`、`EVAL`、`EVALSHA`、`TIME` |
| `reader` | `IOT_VALKEY_READER_PASSWORD` | 只读 `iot:sess:*`、`iot:node:*`、`iot:dp:*` | 只有 `@read`、`@connection`，去掉 `@dangerous` 与 `KEYS`、`SCAN`、`RANDOMKEY` |
| `iam` | `IOT_VALKEY_IAM_PASSWORD` | 读写 `iot:iam:*`（登录失败计数、锁定标记、验证码）、`iot:rl:iam:*`（登录限流） | 同 `connector` |
| `apigw` | `IOT_VALKEY_APIGW_PASSWORD` | 读写 `iot:apigw:*`（吊销表与纪元、租户封禁哈希、幂等记录）、`iot:rl:apigw:*`（分层限流与幂等预算）、`iot:nonce:apigw:*`（AK/SK 防重放） | 同 `connector`；吊销与封禁写入在 ack 前执行 `WAITAOF`（属于 `@slow @connection`，可用） |
| `monitor` | `IOT_VALKEY_MONITOR_PASSWORD` | 无 | `INFO`、`PING`、`CONFIG GET`、`CLIENT LIST`、`SLOWLOG`、`LATENCY`、`MEMORY STATS` 等 |

- ACL 的 key 模式只约束带 key 参数的命令。`KEYS`、`SCAN`、`RANDOMKEY` 遍历整个 keyspace，会返回其他前缀的 key 名（含租户与设备 ID），`KEYS` 还会阻塞 Valkey，因此所有业务用户都禁止这三个命令（`make smoke` 有反向用例）。业务代码只按确定的 key 访问；确需遍历时只能用 `default` 账号在运维工具中执行。
- key 前缀与写入方来自设计文档 §5.5；其他服务经 `pkg/session`、`pkg/latest` 只读访问：command、processor、data-api 使用各自用户中的只读权限（[P2 数据面共享契约](../design/data-plane.md) §11.2），其余只读方使用 `reader`。processor 和 data-api 的口令默认由 `make env` 在首次启动时分别生成，保存在 `data/secrets/` 下。
- `pkg/cache`、`pkg/mq` inbox 等新的 key 前缀先登记到设计文档 §5.5，再在 `deploy/valkey/start.sh` 中增加对应用户，并同步 `.env.example`。
- `appendonly yes` + `appendfsync everysec`：apigw 与 connector 的 `WAITAOF` 依赖 AOF，关闭后吊销与封禁消费者不再 ack，宕机接入节点的会话也不再回收（`make smoke` 校验 AOF 已开启）。
- `IOT_VALKEY_MAXMEMORY=512mb` + `noeviction`：状态类数据不允许被淘汰，满时拒绝写入、读取仍然成功，`redis_up` 不变；由 `IotInfraValkeyMemoryHigh`（80% warning、95% critical）提前告警（[runbook](runbooks/infra/iot-infra-valkey-memory-high.md)）。P2 压测环境（10 万在线设备、1 万 msg/s）的 Valkey 数据约 290 MB，`maxmemory` 至少 1 GiB（data-plane.md §9.1）。

### 6.3 NATS

| 账号 | 用户 | 口令变量 | 本地授权 |
|---|---|---|---|
| `SYS` | `sys` | `IOT_NATS_SYS_PASSWORD` | 系统账号：`nats server list / report` 等运维查询 |
| `IOT` | `iotctl` | `IOT_NATS_IOTCTL_PASSWORD` | 账号内不受限：stream、KV bucket 的创建、更新、清空、删除 |
| `IOT` | `iam` | `IOT_NATS_IAM_PASSWORD` | 最小授权（`IAM_PERMISSIONS`）：发布 `dom.iam.>`、`audit.iam.>`、`dlq.iam.>`；拉取 AUDIT 上的 `iam-audit`；订阅 `dom.iam.permission.changed`；leader 租约 key `outbox.iam`、`partman.iam`、`cleanup.iam`、`catalog.iam`、`access-key-cleanup.iam`、`security-sample.iam` |
| `IOT` | `apigw` | `IOT_NATS_APIGW_PASSWORD` | 最小授权（`APIGW_PERMISSIONS`）：发布 `audit.apigw.>`（代租户审计）、`dlq.apigw.>`；查询 DOMAIN 与 DLQ stream，创建、查询、拉取与 ack DOMAIN 上的 `apigw-dom-token`、`apigw-dom-tenant`，读取 DOMAIN 的单条消息（MAX_DELIVERIES 补转）；订阅 `dom.iam.app.changed` 与两个 durable 的 MAX_DELIVERIES 通告 |
| `IOT` | `product` | `IOT_NATS_PRODUCT_PASSWORD` | 最小授权（`PRODUCT_PERMISSIONS`）：发布 `dom.product.>`（含产品缓存失效广播）、`audit.product.>`；查询 DOMAIN 与 AUDIT stream；leader 租约 key `outbox.product`；订阅 `dom.iam.permission.changed`；没有 durable consumer，不需要 `dlq.product.>` |
| `IOT` | `device` | `IOT_NATS_DEVICE_PASSWORD` | 独立授权，发布 `dom.device.>`、`audit.device.>`、`task.device.>`、`dlq.device.>`、`iot.up.*.sim` 与 `rt.*.task`。按流授权四类消费者，以及 `outbox.device`、`task-cleanup.device`、`security-sample.device` 三把租约和 iam、product 广播 |
| `IOT` | `data-api` | `make env` 随机生成 `data/secrets/nats-data-api.env` | 查询和受控重放 DLQ，消费重放任务、导出任务与定时事件。按分区查询 PROC_PLAN 元数据，禁止读取计划内容。监听产品和授权失效广播，含 APP 变更。第 8 节列出重放限制。 |
| `IOT` | `connector`（每节点）、`processor`、`data-writer`、`command`、`scheduler`、`push`（P2） | 独立口令 `IOT_NATS_CONNECTOR_PASSWORD`、`IOT_NATS_PROCESSOR_PASSWORD`、`IOT_NATS_DATA_WRITER_PASSWORD`、`IOT_NATS_COMMAND_PASSWORD`、`IOT_NATS_SCHEDULER_PASSWORD`、`IOT_NATS_PUSH_PASSWORD`（留空由 `make env` 生成） | 按 [NATS 规范](../standards/messaging-nats.md) 第 13 节与 [P2 数据面共享契约](../design/data-plane.md) §11.1 的最小授权：connector 发布 `iot.up.*`、`iot.trace.*`、`iot.node.*.ctl`、`audit.connector.>`，订阅 `iot.down.*`、`iot.node.*.ctl`（本地为静态账号，不能限定到单个节点；生产按节点限定，第 8 节）、`dom.device.device.changed`、`dom.product.product.changed`、`dom.iam.permission.changed`；processor 发布自己产出的 `iot.evt` 类型、`iot.scriptretry.>`（脚本池不可用或租户过载时转存）、`iot.trace.*`、`iot.down.*`、`rt.*.prop`、`rt.*.status`、`audit.processor.>`；data-writer 只拉取自己的 durable 并发布 `audit.data.>`、`task.data.>`（data 的 outbox relay）；command 发布 `iot.down.*`、`iot.evt.*.cmd.>`、`iot.rpc.reply.*`、`rt.*.cmd`、`audit.command.>`；scheduler 只发布逐项登记的定时主题与 `audit.scheduler.>`；push 只订阅 `rt.>`、`dom.iam.permission.changed`、`dom.iam.token.revoked` 与 `dom.iam.tenant.disabled`（后两项见 ADR-0045）。script-runner 没有 NATS 账号。P3 的计划、回执与执行归档增量见第 8 节 |
| `IOT` | `pki` | `make env` 随机生成 `data/secrets/pki/nats.env` | `PKI_PERMISSIONS` 发布吊销、安全采样与审计、操作 `outbox.pki`、`expiry.pki`、`security-sample.pki` 租约、校验流并订阅 IAM 权限广播 |
| `IOT` | `rule-eval`、`rule-sink-default`、`alarm`、`notify-api` | `p3/nats.env` 的独立口令 | 依服务限定生产、拉取、确认、审计与选主。只有 eval 可发布到登记租户的 SINK 和 SUB |
| `IOT` | `ingest-recovery` | `p3/nats_ingest_recovery_password` | 离线补证与换代作业专用。只读指定流及消费者元数据、PROC_GUARD 原始记录，独立于维护账号。 |
| `IOT` | `ingest-plan-maintainer`、`startup-check` | `p3/nats.env` 的独立口令 | 前者只能核对计划元数据、推进 guard、清理计划段，后者只查询登记的流与消费者 |
| `IOT` | `ota` | `p4/nats_ota_password` | 单独口令，授权见第 8 节 |
| `IOT` | `asset`、`edge`、`video` | `IOT_NATS_SERVICE_PASSWORD`（本地共用） | 仅允许冒烟测试、JetStream INFO 与请求响应收件箱 |

- `make env` 将数据面凭据按用户写入独立的 `*_password` 文件并登记开发摘要。NATS 服务端与运维工具读取 `nats-p2.env`、`nats-data-api.env` 和 `p3/nats.env`，Valkey 服务端读取 `valkey-p2.env`，业务进程只读自己的口令。可在 `.env` 中为新增账号分别指定 16～128 位字母、数字、下划线或连字符。保留原有的 data-api 重放口令文件。
- JetStream 只对 `IOT` 账号开启（文件存储，`max_file_store` 24GB）；SYS 与 IOT 的 subject 空间互相隔离。
- 业务流和租约定义来自 `pkg/mq`、`pkg/leader`，demo 由 `nats-init` 幂等执行 `iotctl nats init`。日常实例在 P2 的 30 条业务流之外增加 8 条 PROC_PLAN 分区流，以及 PROC_GUARD、INGEST_RECEIPTS、RULE_EXEC、NOTIFY、SUB 和 SINK_default。每副本业务流预算 20 GiB，现状由 `iotctl nats status` 核对。[遥测日志](telemetry-log.md#8-本地环境)由 `IOT_TELEMETRY_LOG_ENABLED` 控制，默认建流。首次启动由 `telemetry-bootstrap` 登记读者并等到就绪，随后打开全部分区。重启不覆盖已有开关。应用无建流权限。`deploy/nats/render-p3.sh` 只按完整小写 UUIDv7 渲染真实来源代与获准租户，保留口令引用。
- 精确授权见 `deploy/nats/nats-server.conf` 和 [NATS 规范](../standards/messaging-nats.md) 第 13 节。`make smoke` 验证每个已接入账号及共用账号，覆盖真实与模拟上行、脚本转存、重放与任务推送。负例会在 nats-server 留下来自 NATS CLI 的预期拒绝记录，排障时应区分服务进程与测试客户端。
- 生产 subject 授权方案见第 8 节。

### 6.4 TDengine

| 账号 | 口令变量 | 说明 |
|---|---|---|
| `root` | `IOT_TDENGINE_ROOT_PASSWORD` | 镜像首次初始化时设置；只用于 schema 初始化与运维 |
| `iot_writer` | `IOT_TDENGINE_WRITER_PASSWORD` | data-writer 写入；`SYSINFO 0` |
| `iot_reader` | `IOT_TDENGINE_READER_PASSWORD` | data-api 查询；`SYSINFO 0` |

- 口令须满足 TDengine 的复杂度要求：8～16 位，包含大写、小写、数字、特殊字符中的至少三类。
- `tdengine-init` 创建账号，`tdengine-db-init` 调用 iotctl 创建库。只有 data-writer 的 schema leader 能创建超级表。社区版的独立凭据无法隔离读写。专用适配器的 SQL 过滤仍允许部分写入，本地网络亦未实行生产 NetworkPolicy。生产前须落实 [ADR-0046 的全部补偿措施](../adr/0046-tdengine-reader-write-risk-acceptance.md)。
- 启用 taosd、taosAdapter 与 taosKeeper，另起一个连接同一 taosd 的查询适配器。两套适配器分别采集指标，读端 SQL 和 STMT 原文日志不得发往 Loki。

### 6.5 S3（SeaweedFS）

| 身份 | 变量 | 权限 |
|---|---|---|
| `admin` | `IOT_S3_ADMIN_ACCESS_KEY` / `IOT_S3_ADMIN_SECRET_KEY` | 全部（建桶、生命周期等运维操作） |
| `iot-app` | `IOT_S3_APP_ACCESS_KEY` / `IOT_S3_APP_SECRET_KEY` | 允许读写、列举和标记固件、视频、边缘及可观测性桶，不能建删桶 |
| `iot-iam` | `p4/s3_iam_secret_key` | 仅允许读写和列举 `iot-archive/{tenant}/iam/*`、`iot-exports/{tenant}/iam/*` 与 `iot-audit-seal`，无权修改对象保留期 |
| `iot-device` | `IOT_S3_DEVICE_ACCESS_KEY` / `IOT_S3_DEVICE_SECRET_KEY` | 仅允许读写和列举 `iot-exports/{tenant}/device/*` 与 `iot-files/{tenant}/device/*` |
| `iot-alarm` | `p3/s3_alarm_secret_key` | 仅允许读写和列举 `iot-exports/{tenant}/alarm/*` |
| `iot-data-api` | `p3/s3_data_api_secret_key` | 仅允许读写和列举 `iot-exports/{tenant}/data/*`，暂存对象不签发 |
| `iot-data-writer` | `p3/s3_data_writer_secret_key` | 仅允许读写和列举 `iot-exports/{tenant}/data/*`，供清理导出结果、聚合暂存和降采样对象 |

s3-init 幂等创建 `iot-firmware`、`iot-files`、`iot-exports`、`iot-video`、`iot-edge`、`iot-archive`、`iot-observability` 和 `iot-audit-seal`。客户端使用 path-style 访问，endpoint 为 `http://127.0.0.1:8333`，region 任意（如 `us-east-1`），校验和设为 `WhenRequired`。

首次升级先按 `.env.example` 补齐端口，运行 `make env` 在 `data/secrets/p4` 成套生成独立凭据，已存在且缺件时须从同一份备份恢复。封口桶在创建时开启版本与 COMPLIANCE 锁，开发环境的 `AUDIT_SEAL_RETENTION_DAYS` 默认为 1 天，不能缩短。生产默认 790 天，创建前须核实留存要求。冒烟验证会留下受保护的测试版本，本地调试端口不能用于生产部署。

生命周期：s3-init 为 `iot-exports` 写入「对象 7 天后过期」与「未完成分片上传 1 天后中止」两条规则（ADR-0013 约定 5，device 设计第 8.5 节）。SeaweedFS 4.52 支持这两条规则，执行者是 `weed admin` 调度的 `weed worker -jobType=s3_lifecycle`；本地全栈只运行 `weed server`，不包含这两个进程，因此规则只保存、不执行，导入导出的残留对象与未完成分片上传会一直保留，直到 `make clean-data CONFIRM=1` 删除数据卷（实测见改动记录 0061 第 2.3 节）。生产存储上的规则由部署配置并实测（device 设计附录 A D-N-26）。

### 6.6 其他

| 组件 | 账号 / 密钥 | 变量 |
|---|---|---|
| ZLMediaKit | HTTP API secret（只允许字母、数字、`_`、`-`） | `IOT_ZLM_SECRET` |
| Grafana | 管理员 | `IOT_GRAFANA_ADMIN_USER` / `IOT_GRAFANA_ADMIN_PASSWORD` |
| Mailpit | 无认证，接受任意 SMTP 认证 | — |

### 6.7 iam 的 secret 与密钥

iam 与 iam-egress 分别将 `configs/iam.yaml`、`configs/iam-egress.yaml` 只读挂载为 `/etc/iot/iam.yaml`，部署身份和地址由 Compose 注入。密钥由 `make env` 写到 `deploy/compose/data/secrets/`，挂载为 `/run/secrets/<名称>`，经 `IOT_IAM_*_FILE` 注入。`iam-migrate` 仅挂载迁移口令与开发材料指纹清单。常驻的 `iam` 通过独立连接执行分区维护，仍需迁移口令。`iam-bootstrap`、`iam-seed` 与 `iam-dek-rewrap` 均不挂载迁移口令、出站签名私钥与 S3 凭据。引导口令只挂载给 `iam-bootstrap`，演示口令只挂载给 `iam-seed`。平台连接（`iam_platform`，`BYPASSRLS`）只供 `iam dek rewrap`，由 `iam-dek-rewrap` 以环境变量 `IOT_IAM_DB_PLATFORM__DSN` 与 `IOT_IAM_DB_PLATFORM__PASSWORD_FILE` 注入。

| 用途 | `.env` 变量 / 来源 | secret 文件 | 配置键 |
|---|---|---|---|
| PostgreSQL | `IOT_PG_APP_PASSWORD`、`IOT_PG_MIGRATOR_PASSWORD` | `pg_app_password`、`pg_migrator_password` | `db` / `db_dek`、`migrate` 的 `password` |
| PostgreSQL 平台连接（只挂载给 `iam-dek-rewrap`） | `IOT_PG_PLATFORM_PASSWORD` | `pg_platform_password` | `db_platform.password`（`db_platform.dsn` 同样只在该服务中注入） |
| Valkey / NATS | `IOT_VALKEY_IAM_PASSWORD`、`IOT_NATS_IAM_PASSWORD` | `valkey_iam_password`、`nats_iam_password` | `cache.password`、`nats.password` |
| 本地 KEK | `IOT_IAM_KEK`（`<版本>:<base64 32 字节>`） | `iam_kek` | `kms.local.keys`（主版本 `kms.local.primary`） |
| HMAC 类密钥 | `IOT_IAM_REFRESH_KEY`、`IOT_IAM_CAPTCHA_KEY`、`IOT_IAM_PII_HMAC_KEY`、`IOT_IAM_KEY_HASH_KEY`、`IOT_IAM_PAGINATION_KEY`（各 ≥ 32 字符、互不相同） | `iam_refresh_key` 等 | `refresh.keys.refreshdev1.key`、`captcha.key`、`pii.hmac_key`、`login.key_hash_key`、`pagination.key` |
| 平台超级管理员初始口令 | `IOT_IAM_BOOTSTRAP_PASSWORD` | `iam_bootstrap_password` | `iam bootstrap --admin-password-file`（首次登录须修改） |
| 演示用户口令 | `IOT_IAM_SEED_PASSWORD` | `iam_seed_password` | `iam seed demo --password-file` |
| IAM 出站调用 | `make env` 生成，kid `iamegressdev1` | iam 挂载私钥，iam-egress 仅挂载公钥和开发指纹清单 | `external_identity.principal_key` 与 `principal_token.keys.iamegressdev1.public_key` |
| IAM 新调用方公钥 | `processordev1`、`schedulerdev1`、`otadev1` | `keys/<kid>.pub` | Compose 为每个调用方指定对应的服务身份，预置公钥不授予调用权限 |
| 用户令牌签名私钥 | `make env` 生成，kid `iamdev1` | `keys/iamdev1.key` | `jwt.keys.iamdev1.private_key`（`jwt.active: iamdev1`） |
| 内部令牌公钥 | `make env` 生成，kid `apigwdev1`、`productdev1`、`devicedev1`、`pkidev1`、`datadev1`、`connectordev1`、`commanddev1`、`pushdev1` | `keys/<kid>.pub` | `principal_token.keys.<kid>.public_key`（服务名与主体类型在 `configs/iam.yaml`：apigw 为 user / app / service，其余只有 service） |

- 密钥对由 `bin/iotctl jwt keypair --dir deploy/compose/data/secrets/keys --kid <kid>` 生成，`<kid>.key` 为 PKCS#8 私钥，`<kid>.pub` 为 PKIX 公钥，两个文件都已存在时跳过。内部令牌私钥只给相应签发方。重新生成某个 kid 时删除它的两个文件后执行 `make env`，再重建相关容器。
- kid 一律为小写字母数字：`pkg/conf` 会把环境变量键转为小写，大小写混合的 kid 与 `configs/iam.yaml` 中的键对不上。
- `.env.example` 中 iam 使用的固定开发值（含 KEK）登记在 `services/iam/conf` 的 `DevSecretFingerprints`，生产环境命中即拒绝启动；单元测试逐项比对 `.env.example`，修改这些值时同步更新指纹。

### 6.8 apigw 的 secret 与密钥

apigw 的非 secret 配置只来自 `configs/apigw.yaml`（只读挂载为容器内的 `/etc/iot/apigw.yaml`；本地开启 `features.api_docs`，`idempotency.global_budget` 为 32 MiB）；secret 同样由 `make env` 写到 `deploy/compose/data/secrets/`，经 `IOT_APIGW_*_FILE` 注入。apigw 不连接 PostgreSQL。

| 用途 | `.env` 变量 / 来源 | secret 文件 | 配置键 |
|---|---|---|---|
| Valkey / NATS | `IOT_VALKEY_APIGW_PASSWORD`、`IOT_NATS_APIGW_PASSWORD` | `valkey_apigw_password`、`nats_apigw_password` | `cache.password`、`nats.password` |
| 内部令牌签名私钥 | `make env` 生成，kid `apigwdev1` | `keys/apigwdev1.key`（compose secret `principal_apigwdev1_key`） | `principal_token.keys.apigwdev1.private_key`（`principal_token.active: apigwdev1`；公钥登记在 `configs/iam.yaml`） |

- 两个口令的固定开发值登记在 `services/apigw/conf` 的 `DevSecretFingerprints`，生产环境命中即拒绝启动；单元测试比对 `.env.example`，并以 compose 的注入方式加载 `configs/apigw.yaml`。
- iam 的 `user_token.ttl` 不得超过 apigw 的 `user_token.ttl`（apigw 拒绝寿命更长的令牌），`services/apigw/conf` 的单元测试比较两份配置；轮换内部令牌密钥见 [apigw 内部令牌密钥轮换](runbooks/apigw/principal-token-key-rotation.md)。
- 已有的 `.env` 由旧模板生成时缺少 `IOT_APIGW_HTTP_PORT`、`IOT_APIGW_ADMIN_PORT`、`IOT_VALKEY_APIGW_PASSWORD`：`make env` 会报错并列出变量名，按 `.env.example` 补充即可，`data/secrets/keys/` 下已有的密钥不受影响。

### 6.9 product 的 secret 与密钥

product 的非 secret 配置只来自 `configs/product.yaml`（只读挂载为容器内的 `/etc/iot/product.yaml`，`product`、`product-migrate` 共用）；secret 同样由 `make env` 写到 `deploy/compose/data/secrets/`，经 `IOT_PRODUCT_*_FILE` 注入（映射写在 `configs/product.yaml` 头注释中）。product 没有平台任务，不注入平台连接；`productSecret` 的 DEK 由 DEKStore 以 `db` 配置派生的小连接池读写。

| 用途 | `.env` 变量 / 来源 | secret 文件 | 配置键 |
|---|---|---|---|
| PostgreSQL | `IOT_PG_APP_PASSWORD`、`IOT_PG_MIGRATOR_PASSWORD` | `pg_app_password`、`pg_migrator_password`（只挂载到 `product-migrate`：migrator 是库的 owner，常驻的 `product` 不需要） | `db`、`migrate` 的 `password` |
| NATS | `IOT_NATS_PRODUCT_PASSWORD` | `nats_product_password` | `nats.password` |
| 本地 KEK | `IOT_PRODUCT_KEK`（`<版本>:<base64 32 字节>`） | `product_kek` | `kms.local.keys`（主版本 `kms.local.primary`） |
| 分页密钥 | `IOT_PRODUCT_PAGINATION_KEY`（≥ 32 字符） | `product_pagination_key` | `pagination.key` |
| 服务身份签名私钥 | `make env` 生成，kid `productdev1` | `keys/productdev1.key`（compose secret `principal_productdev1_key`） | `service_token.keys.productdev1.private_key`（`service_token.active: productdev1`；公钥登记在 `configs/iam.yaml`，product 以服务身份调用 iam 的 `ResolveRolePermissions`） |
| 内部令牌公钥 | `make env` 生成，kid `apigwdev1`、`devicedev1`、`datadev1` | `keys/<kid>.pub` | `principal_token.keys.<kid>.public_key`（服务名与主体类型在 `configs/product.yaml`：apigw 为 user / app / service，device、data 只有 service；内部方法按 `internal.callers` 逐方法放行） |

- 五个固定开发值（两个 PostgreSQL 口令、NATS 口令、KEK、分页密钥）登记在 `services/product/conf` 的 `DevSecretFingerprints`，生产环境命中即拒绝启动；单元测试比对 `.env.example`，并以 compose 的注入方式加载 `configs/product.yaml`。
- 已有的 `.env` 由旧模板生成时缺少 `IOT_PRODUCT_GRPC_PORT`、`IOT_PRODUCT_ADMIN_PORT`、`IOT_NATS_PRODUCT_PASSWORD`、`IOT_PRODUCT_PAGINATION_KEY`、`IOT_PRODUCT_KEK`：`make env` 会报错并列出变量名，按 `.env.example` 补充即可。

### 6.10 device 的 secret 与密钥

`configs/device.yaml` 提供非敏感配置。`make env` 从本地环境生成 secret 文件，旧环境须参照模板补齐 `IOT_DEVICE_*`、`IOT_NATS_DEVICE_PASSWORD` 和 `IOT_S3_DEVICE_*` 变量，勿覆盖原有 KEK 或签名密钥。

| 用途 | 来源 | 文件或挂载范围 |
|---|---|---|
| 业务、迁移、任务清理 | `IOT_PG_APP_PASSWORD`、`IOT_PG_MIGRATOR_PASSWORD`、`IOT_PG_PLATFORM_PASSWORD` | `pg_app_password` 与 `pg_platform_password`。仅 `device-migrate` 挂载 `pg_migrator_password`，serve 使用平台池只读列出待清理任务 |
| 发布消费、对象存储 | `IOT_NATS_DEVICE_PASSWORD`、`IOT_S3_DEVICE_SECRET_KEY` | `nats_device_password`、`s3_device_secret_key`。访问标识从 `IOT_S3_DEVICE_ACCESS_KEY` 读取 |
| 信封加密与分页 | `IOT_DEVICE_KEK`、`IOT_DEVICE_PAGINATION_KEY` | `device_kek`、`device_pagination_key` |
| 出站签名 | `make env` | `devicedev1` 私钥，供 iam 与 product 验证 |
| 入站验签 | `make env` | `apigwdev1`、`productdev1`、`pkidev1`、`datadev1`、`connectordev1` 公钥。服务身份再按方法授权 |

### 6.11 pki 的初始化与凭据

`make env` 在 `deploy/compose/data/secrets/pki/` 下创建本机专用的 KEK、开发 CA、导入账号和消息账号口令以及分页密钥。从 0075 升级的 `.env` 只需补充两个 PKI 端口变量。首次准备使用仓库内 `tmp/` 暂存，完整生成后才移入受限目录。重跑会核验 CA 链和密封材料。已有材料残缺时从匹配数据库的同一份备份恢复，禁止为保留的数据库另造同代 CA。

| 作业或服务 | 以文件注入的凭据 | 权限范围 |
|---|---|---|
| `pki-pg-init` | `pg_superuser_password`、`pg_importer_password` | PKI 作业中只有该引导作业持有管理口令，调用 [iotctl pg init](iotctl.md#13-postgresql-分库初始化) 补建受限导入账号 |
| `pki-migrate` | `pg_migrator_password` | 仅执行迁移 |
| `pki-ca-init` | `pg_importer_password`、`pki_kek`、`pki_kek_primary` 和只读导入包 | 导入中间 CA 并写审计，无租户业务表权限 |
| `pki` | `pg_app_password`、`pg_platform_password`、`pg_purge_password`、`nats_pki_password`、KEK 与主版本、分页密钥、`pkidev1` 私钥、`apigwdev1` 和 `connectordev1` 公钥 | 业务按租户访问。平台连接只供巡检和 CRL。清理口令为必填项。运行时没有管理员、迁移或导入口令 |

宿主机 `ca/` 保留完整开发材料。`import/` 仅允许 `pki.json`、`dek-store.json`、各代公开证书和密封的中间 CA 私钥。根私钥始终不进入容器。容器只读挂载单个 Secret 或导入子目录，宿主机父目录权限为 0700。所有本地材料均禁止用于预发布和生产。

### 6.12 数据面凭据与服务发现

- `make env` 生成 `connectordev1`、`commanddev1`、`processordev1`、`scriptdev1`、`pushdev1` 等服务密钥对。只给调用方挂自己的私钥，接收方按 `principal_token.keys` 挂公钥。账号和密钥指纹汇入 `dev-secret.sha256`。开发材料不得复用到生产。
- command 与 data 分别使用 `IOT_COMMAND_PAGINATION_KEY`、`IOT_DATA_PAGINATION_KEY`。首次留空会随机生成，以后保留。两者须独立且至少 32 字节。轮换后重新从第一页查询。
- `deploy/compose/data/secrets/mqtt/trust.pem` 仅用于客户端校验 MQTT 服务端。两个接入节点共用本机服务端证书，签发根的私钥生成后销毁。设备证书使用独立 PKI 信任链。证书有效期不足 7 天、链损坏或密钥不匹配时，`make env` 会重新生成整套材料。重新创建两个接入容器并同步客户端信任根。
- 两个接入节点的共享 DNS 名为 `connector`。调试跨节点行为时通过 `connector-1` 和 `connector-2` 的独立端口指定节点。明文 1883 和 8083 只用于开发，生产默认关闭。
- 脚本服务按池部署为 `script-p0` 和 `script-p1`。产品服务、处理器和指令服务使用相同池名。只向执行子进程交付脚本，不给该子进程传服务密钥。

### 6.13 P3 本地开发材料

- `make env` 在 `deploy/compose/data/secrets/p3/` 一次性生成专属 PG、NATS、S3 口令，rule、alarm、notify 的 KEK，各服务分页密钥、通知目的指纹密钥以及来源代和证明代。服务签名按 `ruledev1`、`rulesinkdev1`、`alarmdev1`、`notifydev1`、`notifyegressdev1` 和 `scriptr0dev1` 分离。丢失或损坏时应恢复同一批材料，脚本拒绝在不完整的目录内换代。常驻业务进程仅挂载自身材料。禁止提交任何开发凭据。
- `source_epoch` 绑定上行流、计划和回执，`proof_epoch` 绑定可信最新值。两者均为独立 UUIDv7。`nats-init` 在 `ingest-baseline` 命名卷中持久化 `/var/lib/starling/ingest/baseline.json`。processor 和 data-writer 只读挂载该卷。开发配置每块 4096 条，processor 固定验证槽 0。未完成旧代排空、授权切换与清单核验时不应更换任一代。
- `make seed` 在原有 demo 外另建非生产租户 `p3subscriber`，保留 ID 为 `019ba570-0000-7000-8000-000000000001`。管理员和只读用户使用现有演示口令。只有 `IOT_P3_DELIVERY_TENANTS` 明列的租户获得转发和订阅发布许可。修改清单先排空相关动作和消息，再更新映射、NATS ACL 与流，核对真实租户 ID。默认单组 16 槽，可通过 `IOT_P3_SINK_SLOTS` 设置到 256，每租户至少一槽。
- 五个服务的八个运行单元共用两份逗号分隔的租户清单。仅开发示例显式设置 `IOT_P3_ROLLOUT_INTERNAL=*` 开放内部新动作，并将 `IOT_P3_ROLLOUT_EXTERNAL` 限定为上述验收租户，供 WSS 签票、拉取与续租。外部清单必须是内部清单的子集。任一项值为空时，对应的新动作关闭。原有历史查询、停用、取消和结果核对仍可用。
- 旧卷升级时 `make env` 会列出旧 `.env` 缺少的变量。保留全部原值，补齐新增项并先将两份放行清单都设为空。按[升级手册](p3-upgrade.md)核实基线和隔离后再按租户逐批放行。修改放行清单后重建 rule-eval、rule-sink-default、notify-api、notify-egress、alarm、command、data-api 和 data-writer，确认所有副本收敛。
- 在独立的模拟设备验收项目中，可用 `IOT_P3_RULE_CONFIG`、`IOT_P3_COMMAND_CONFIG` 指定对应服务 YAML 的只读副本。仅为已核验的模拟器目标在两端配置相同的 `rule_command_targets` 和证据摘要。测试后移除临时路径并重建受影响单元。迁移作业继续使用原配置。
- 日常环境不启用通知外部渠道或转发目标，notify-egress、rule-sink-default 和 script-r0 只接入对应的 Docker 内部网络。站内信可独立验证。rule 与 command 的设备指令证据清单默认均为空。正式启用前按[运行凭据与外发审批](../design/p3-operations.md#33-外部网络)配置并独立验收。

### 6.14 离线补证与换代

- 按[上行恢复方案](../design/p3-ingest-recovery.md)审批后，使用 `data ingest-recovery inspect` 核对证据。保存原文并收集独立审批签名，满足条件后再运行 `data ingest-recovery apply`。两步均在隔离的短期作业中运行，触及 PG 的操作按审批单复核范围。
- 以[离线配置](../../configs/data-recovery.yaml)建立独立受控副本。示例的审批公钥表为空，默认拒绝。配置当前环境的主库、NATS 端点、分区数、脚本池、真实副本数和对应来源代的基线文件。按需只读挂载，使用 `IOT_DATA_MIGRATE__PASSWORD_FILE` 和 `IOT_DATA_RECOVERY__NATS__PASSWORD_FILE` 分别指向主库迁移口令与补证口令。禁止使用常驻 data-writer、维护连接或 iotctl 的 NATS 凭据。
- 本地 `make env` 将独立随机口令保存至 `deploy/compose/data/secrets/p3/nats_ingest_recovery_password`，仅文件所有者可读写。`p3/nats-recovery.env` 只供 NATS 服务端验证。工具箱、迁移任务、业务进程和启动检查均不挂载。首次升级尚无此身份的旧版 P3 时，初始化脚本核对原单机及集群 ACL 后增发离线口令，保留其余口令和两种代次。已签发的口令遗失时从同一备份恢复。
- 本地模板按第 8 节为八个分区、两个脚本池逐项授权。使用其他拓扑时同步调整实际分区、脚本池与 ACL。仅 NATS 连接为只读，PG 的补证或换代会改变持久状态。作业退出后撤回挂载及临时访问权限。

### 6.15 OTA 的本地账号与密钥

旧环境先按 `.env.example` 补入两个 OTA 端口，执行 `make env`。它为 NATS 独立生成 `p4/nats_ota_password`，为服务身份和固件分别生成 `keys/otadev1`、`keys/ota202601` 密钥对并登记指纹。已有 P4 目录缺少口令时须从同一套备份恢复。启动全栈时 `ota-migrate` 使用现有 `iot_ota` 库，服务等待迁移与 `nats-init` 成功。检查 `/readyz` 和 `iot_leader_is_leader{election="outbox.ota"}`，所有副本中应有一个值为 1。

## 7. 可观测性

| 用途 | 地址（默认端口） | 说明 |
|---|---|---|
| Grafana | `http://127.0.0.1:3000` | 数据源 Prometheus / Loki / Tempo / Alertmanager 已预置；看板「IoT 平台 / 基础设施」（UID `iot-infra`）、「IoT 平台 / 设备与分组 device」（UID `iot-device`）、「IoT 平台 / 设备证书 pki」（UID `iot-pki`）、「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）、「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）、「IoT 平台 / 产品与物模型 product」（UID `iot-product`） |
| Prometheus | `http://127.0.0.1:9090` | [告警规则](../../deploy/observability/prometheus/rules/) 和 [抓取配置](../../deploy/observability/prometheus/prometheus.yaml)。容器使用 DNS，宿主进程用 `file_sd/*.yaml` |
| Alertmanager | `http://127.0.0.1:9093` | 通过 Mailpit 接收告警邮件。`team="security"` 含 info 级发给 `security-oncall@iot.local`，其余 info 不发信。重复症状按[抑制规则](../../deploy/observability/alertmanager/alertmanager.yaml)合并 |
| Mailpit | `http://127.0.0.1:8025` | 查看告警邮件 |

**服务接入**

- 开启 `app.telemetry.enabled`。容器向 `otel-collector:4317` 发送 OTLP，宿主机进程使用 `127.0.0.1:4317`。管理面本地头部采样比例为 1。connector 的普通设备消息按 `app.telemetry.sample_ratio` 采样，默认 1%。只有服务端核验的产品 `debug_enabled` 能强制头部采样，外部追踪头不能改变决定。
- Compose 服务通过 DNS 发现，Prometheus 以 OpenMetrics 抓取管理端口 9090 并保留 exemplar。通常任务名和 `service` 都取服务名，`obsdemo` 使用 `iot-demo` 任务。DNS 记录消失后目标也会消失，排查时要同时核对实例数与抓取状态。
- 宿主机进程在 `deploy/observability/prometheus/file_sd/iot-services.yaml` 登记管理端口，30 秒内自动生效。Collector 从 Docker 采集容器输出的 slog JSON，宿主进程的标准输出不会自动进入 Loki。

**三向关联**（observability.md 第 4 节）

| 起点 | 跳转 | 配置 |
|---|---|---|
| Prometheus 指标的 exemplar | Tempo 追踪 | Prometheus 数据源 `exemplarTraceIdDestinations`（标签 `trace_id`） |
| Loki 日志 | Tempo 追踪 | Loki 数据源派生字段，匹配 structured metadata `trace_id` |
| Tempo 追踪 | Loki 日志 / Prometheus 指标 | `tracesToLogsV2`（按 `service_name` + `trace_id`）、`tracesToMetrics`（span-metrics）、`serviceMap` |

**尾部采样**只处理头部已采样的追踪。Collector 保留全部错误与慢请求（`IOT_TAIL_SAMPLING_SLOW_MS`，默认 1000ms），其余按 `IOT_TAIL_SAMPLING_PERCENT` 保留（本地默认 100，生产 10）。

**保留期**：Prometheus 7 天、Loki 7 天、Tempo 3 天。

**基础告警**：`IotInfraTargetDown`、`IotInfraPostgresDown`、`IotInfraValkeyDown`、`IotInfraValkeyMemoryHigh`、`IotInfraNatsJetstreamStorageHigh`、`IotInfraOtelExportFailing`，值班入口位于 `docs/ops/runbooks/infra/`。TDengine 还需检查 [IotInfraTdengineDnodeDown](runbooks/infra/iot-infra-tdengine-dnode-down.md)、[IotInfraTdengineDiskHigh](runbooks/infra/iot-infra-tdengine-disk-high.md) 和 [IotInfraTdengineSubtablesSurge](runbooks/infra/iot-infra-tdengine-subtables-surge.md)。

**iam 告警**：`rules/iam.rules.yaml`（组 `iot-iam`，含 SLO 燃烧率告警），runbook 位于 `docs/ops/runbooks/iam/`；平台租户登录类告警带 `team: security`，按上表送安全值班。

**apigw 告警**：`rules/apigw.rules.yaml`（组 `iot-apigw`，含北向可用性与延迟 SLO 燃烧率告警），runbook 位于 `docs/ops/runbooks/apigw/`；版本跳变、纪元重置、签名失败、回源限额、出站令牌缺失与代租户审计告警带 `team: security`。

**product 告警**：`rules/product.rules.yaml`（组 `iot-product`，含内部接口可用性与延迟、对外接口可用性的 SLO 燃烧率告警），runbook 位于 `docs/ops/runbooks/product/`；`IotProductSecretRevealBurst` 带 `team: security`；`IotProductClientRevisionRegression` 使用下游服务注册的 `iot_productclient_*`，下游接入 `pkg/productclient` 之后生效。`make e2e` 有意让 data 调用 `VerifyProductSignature`、device 调用 `ResolveStorageSchema` 并被拒绝，因此每次运行后 `IotProductInternalCallsDenied`（warning）都会进入 firing 并投递到 Mailpit，10 分钟窗口过后自动解除；只有这两个组合时属于预期（见 [runbook](runbooks/product/iot-product-internal-calls-denied.md)）。

**pki 告警**见[证书值班手册](runbooks/pki/README.md)。证书接口和内部绑定核验分别按 99.9% 和 99.95% 计算 30 天可用性。代生成私钥突增、吊销失败、CRL 签名失败、内部调用拒绝与 CA 到期送安全值班。

**device 告警**见 [手册索引](runbooks/device/README.md)，含对外和内部可用性、内部点查询延迟三项 SLO。`team=security` 的异常读取与密钥操作投递到安全值班邮箱。

### 7.1 数据面看板与告警

在 Grafana 按 UID 打开看板。下表列出日常环境的预期抓取数。压测使用 `iot-load-test` 联合看板，模拟器和宿主网络中的四个接入节点由压测工具临时写入 `file_sd/load-test.local.yaml`。

| 值班手册 | 看板 UID | `service` 与副本数 | 首先检查 |
|---|---|---|---|
| [设备接入](runbooks/connector/README.md) | `iot-connector` | `connector` × 2 | 连接结果、分区停顿、会话登记和吊销 |
| [上行处理](runbooks/processor/README.md) | `iot-processor` | `processor` × 1 | 上行积压、暂停、熔断和端到端时延 |
| [脚本执行](runbooks/script/README.md) | `iot-script` | `script` × 2 | 按 `pool` 核对两个池的槽位、排队和执行失败 |
| [调度](runbooks/scheduler/README.md) | `iot-scheduler` | `scheduler` × 1 | 分片归属、投递水位和到期延迟 |
| [指令](runbooks/command/README.md) | `iot-command` | `command` × 1 | 首次写出、设备应答和重试积压 |
| [遥测日志](runbooks/telemetry/README.md) | `iot-telemetry` | 由 connector、processor、data-writer、rule-eval 输出，未启用时没有数据 | 开关、分区归属、落后量与缓冲 |
| [时序数据](runbooks/data/README.md) | `iot-data` | `data-api`、`data-writer` 各 1 | 独立读写路径、结构核对和缓冲余量 |
| [实时订阅](runbooks/push/README.md) | `iot-push` | `push` × 1 | 认证、队列、丢弃和吊销延迟 |

完整启动后，在 Prometheus 分别执行下面两条查询。第一条应与上表一致。第二条中 `tdengine-adapter` 应有两个目标，`taoskeeper` 和 `otel-tdengine-reader` 各一个。数量不足时先在 Targets 页区分抓取失败和服务发现缺失。

```promql
count by (service) (up{service=~"connector|processor|script|scheduler|command|data-(api|writer)|push"} == 1)
```

```promql
count by (job) (up{job=~"tdengine-adapter|taoskeeper|otel-tdengine-reader"} == 1)
```

发送一条可入库的 QoS 1 属性上报后，对照 `iot_connector_uplink_results_total{result="committed"}`、`iot_processor_messages_total{result="ok"}` 与 `iot_data_writer_messages_total{consumer="data-writer-tdengine",result="written"}` 是否增长。上游暂停时先查 [EVENTS 缓冲](runbooks/data/iot-data-events-buffer-low.md) 与 [UPLINK、TIMERS 和 TRACE 缓冲](runbooks/mq/iot-mq-data-plane-buffer-low.md)。调度停顿会抑制相关的指令降级告警，写入熔断会抑制上游暂停通知。完整告警状态仍可在 Prometheus 查看。

`tdengine-reader-adapter` 的原始 CSV 只读挂入 Collector，过滤后只把 INSERT 或 STMT 类别和固定正文送入 Loki。`otel-collector:8889` 在发生写入时短暂导出计数。需要验证首次告警与脱敏时，在仓库根目录运行 [`deploy/observability/otel-collector/test-reader-alert.sh`](../../deploy/observability/otel-collector/test-reader-alert.sh)。它依赖 Docker 和 Python 3，使用隔离网络与临时实例。CSV 不覆盖 WebSocket schemaless 写入，仍须落实 [ADR-0046](../adr/0046-tdengine-reader-write-risk-acceptance.md) 的隔离措施。

### 7.2 规则验证

[服务 SLO](../../deploy/observability/slo/) 对应各服务的记录规则与燃烧率告警。`rules/tests/*.rules.test.yaml` 不参与 Prometheus 的日常加载。在仓库根目录执行以下命令，使用与部署相同的镜像测试所有规则。

```bash
(
  cd deploy/observability/prometheus/rules || exit 1
  docker run --rm --network none -v "$PWD:/rules:ro" --workdir /rules \
    --entrypoint /bin/promtool prom/prometheus:v3.16.0 test rules tests/*.rules.test.yaml
)
```

修改 `prometheus.yaml`（单文件挂载）后需要重启容器（`docker compose ... restart prometheus`）；`rules/` 是目录挂载，修改后 `curl -X POST http://127.0.0.1:9090/-/reload` 即可。

## 8. NATS 生产环境 subject 授权方案

本地已接入的服务按第 6.3 节使用独立授权。其余未接入的服务使用共用账号。生产环境按 MQ-64、MQ-65 分配最小权限。

1. **账号与凭据**：NATS 运行在 operator（JWT）模式，账号与用户由 `nsc` 管理并纳入配置即代码（`deploy/nats/`，私钥不入库）；账号仍为 `SYS` + `IOT`，`IOT` 内**每个部署单元**一个用户（如 `connector-mqtt`、`data-writer`、`data-api`、`rule-eval`、`rule-sink`），用户凭据（`.creds`）经 ExternalSecrets 挂载，服务以 `nats.creds_path` 读取。connector 例外：挂载 scoped signing key 的种子（`nats_signing.seed`），由进程以节点 ID 为 name 自签用户 JWT，权限模板把订阅限定到自身节点（[connector 设计](../design/connector.md) 第 14 节）。
2. **默认拒绝**：每个用户只授予 publish / subscribe 允许列表，禁止 `>` 全通配；JetStream API 只授予自己 durable 相关的 subject。
3. **通用授权**按每个用户的实际用途筛选。只访问元数据的账号不授予消息读取、发布或管理能力。

   | 方向 | subject | 用途 |
   |---|---|---|
   | publish | `$JS.API.INFO`、`$JS.API.STREAM.INFO.<自己用到的 stream>` | 启动时校验 stream（MQ-11） |
   | publish | `$JS.API.CONSUMER.CREATE.<stream>.<durable>`、`$JS.API.CONSUMER.DURABLE.CREATE.<stream>.<durable>`、`$JS.API.CONSUMER.INFO.<stream>.<durable>` | 幂等创建与查询自己的 durable（`pkg/mq` 以 `FilterSubjects` 建 durable，请求 subject 不带过滤 subject） |
   | publish | `$JS.API.CONSUMER.MSG.NEXT.<stream>.<durable>` | 拉取 |
   | publish | `$JS.ACK.<stream>.<durable>.>` | ack / nak / term |
   | subscribe | `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<durable>` | `pkg/mq` 补转超过最大投递次数的消息（MQ-50） |
   | publish | `$JS.API.STREAM.MSG.GET.<stream>`（stream 开启 `allow_direct` 时为 `$JS.API.DIRECT.GET.<stream>`） | 按通告中的序号取回原消息转入 DLQ（MQ-50） |
   | publish | `dom.<svc>.>`、`audit.<svc>.>`、`dlq.<svc>.>`、`task.<svc>.>` | outbox relay、业务审计、死信、内部任务 |
   | publish | 选主 key 逐个授权（key 为「用途.服务」，如 `outbox.iam`）：`$KV.iot_leader.<key>`、`$JS.API.DIRECT.GET.KV_iot_leader.$KV.iot_leader.<key>`、`$JS.API.CONSUMER.CREATE.KV_iot_leader.*.$KV.iot_leader.<key>`；bucket 级的 `$JS.API.STREAM.INFO.KV_iot_leader`、`$JS.API.CONSUMER.DELETE.KV_iot_leader.*`、`$JS.FC.KV_iot_leader.>` | `pkg/leader` 选主：竞选 / 续约 / 让出、读取、watch（bucket `iot_leader` 由 `iotctl nats init` 预建，messaging-nats.md 第 13 节） |
   | subscribe | `_INBOX.>` | PubAck、JetStream API 应答、拉取与 watch 的投递（`pkg/mq` 未设置自定义 inbox 前缀；需要按服务隔离应答时先在 `pkg/mq` 支持 inbox 前缀，再收紧为 `_INBOX.<svc>.>`） |

   `<stream>` 与 `<durable>` 都必须写成具体名称，逐个列出：NATS 的 `*` 只匹配完整 token，`EVENTS_*`、`<svc>-*` 这类写法只是字面量，匹配不到任何 subject。分区流逐个展开（`EVENTS_0` … `EVENTS_7`），durable 取第 4 点表中「拉取的 durable」列的完整名称（如 `data-writer-tdengine`），两者的组合由生成脚本输出。
4. **按服务追加**。表内“授权失效事件”指 `dom.iam.permission.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled`，APP 变更另列。按[上行授权](../design/p3-operations.md#76-上行处理计划和回执)逐分区、脚本池和槽位登记。用[开发权限模板](../../deploy/nats/nats-server.conf)核对具体 subject、拒绝表和消费者名称。生产使用当前来源代、独立处理槽、真实租户及分组。

   | 部署单元 | 追加的 publish | 追加的 subscribe | 拉取的 durable |
   |---|---|---|---|
   | connector-* | `iot.up.*`、`iot.trace.*`、`iot.node.*.ctl`（跨节点接管踢线与吊销踢线，节点控制只授予 connector）、`audit.connector.>`（踢线的同步审计，ADR-0043）；选主 key `reaper.connector`（节点宕机回收者） | `iot.down.<自身节点>`、`iot.node.<自身节点>.ctl`（只订阅本节点，allow_responses）、`dom.device.device.changed`、`dom.product.product.changed`、`dom.iam.permission.changed` | `connector-dom-device`、`connector-dom-pki`、`connector-dom-tenant`（DOMAIN） |
   | processor | `iot.evt.*.prop.>`、`iot.evt.*.event.>`、`iot.evt.*.status.>`、`iot.evt.*.reply.>`、`iot.evt.*.raw.>`、`iot.evt.*.delivery.>`、`iot.scriptretry.>`（脚本池不可用或租户过载时转存信封）、`iot.trace.*`、`iot.down.*`（系统应答）、`rt.*.prop`、`rt.*.status`、`audit.processor.>`（脚本熔断人工干预的同步审计，ADR-0043）。当前来源代本分区计划头、分片与本槽验证，`ingest.receipt.<分区>`、`ingest.receipt.script`。允许读取对应计划与控制流，禁止写 guard 和清理计划 | `dom.product.product.changed` | `processor-uplink`（UPLINK）、`processor-timer`（TIMERS）、各池的 `processor-script-{pool}`（SCRIPT_RETRY，按池名逐个列出） |
   | data-writer | `audit.data.>`（DDL 与重放审计）、`task.data.>`（批量重放任务步骤），经 data 唯一的 outbox relay；选主 key `outbox.data`、`schema.data`、`cmdlog.data`，启用遥测日志时另加 `telemetry-trim.data` | `dom.product.product.changed` | `data-writer-tdengine`、`data-writer-cmdlog`、`data-writer-latest`（EVENTS）、`data-writer-trace`（TRACE）、`data-dom-tsl`、`data-dom-tenant`（DOMAIN）、`data-ingest-receipt`（INGEST_RECEIPTS）、`data-rule-exec`（RULE_EXEC）。额外按上行授权检查 processor 的流和消费者元数据 |
   | ingest-recovery | 按下文逐项授权 JetStream 查询 | 仅 `_INBOX.>` | 无，不授予拉取和确认 |
   | ingest-plan-maintainer | 仅当前来源代已登记分区的 guard，精确授权计划与控制流 INFO、分区计划 PURGE | — | 无。不授予 MSG.GET、控制流 PURGE 或计划发布 |
   | data-api | DLQ 重放目标按模板逐项校验，保留拒绝表。命中禁重放领域事件、孤儿巡检、通知、转发、订阅、归档、任务或上行凭证时不允许从此入口发布。另授予 `rt.*.task`、`dlq.data.>`、选主 `task-cleanup.data` | `dom.product.product.changed`、授权失效事件、`dom.iam.app.changed` | `data-task-dlq-replay`、`data-task-export`（TASKS）、`data-timer`（TIMERS）。DLQ 统计、读取与删除。按分区授予 UPLINK、PROC_PLAN 和 SCRIPT_RETRY 的流 INFO，不授予计划消息读取、写入或清理 |
   | command | `iot.down.*`、`iot.evt.*.cmd.>`（outbox relay）、`iot.rpc.reply.*`、`rt.*.cmd`、`audit.command.>`；选主 key `outbox.command`、`finalize.command`、`cq-rebuild.command` | `iot.rpc.reply.*`、`dom.product.product.changed`、授权失效事件 | `command-reply`、`command-delivery`、`command-status`（EVENTS）、`command-timer`（TIMERS） |
   | scheduler | 已登记的 `timer.{owner}.{kind}` 逐项授权，含四个 `orphan_check`、`audit.scheduler.>`（outbox relay）；选主 key `shard-00.scheduler`～`shard-15.scheduler`（逐个列出）、`outbox.scheduler` | — | — |
   | device | `task.device.>`、`dom.device.>`、`audit.device.>`、`dlq.device.>`；P2 增加 `iot.up.*.sim`（在线调试注入，不含真实上行 `iot.up.*`）、`rt.*.task`（`pkg/lro`），选主增加 `security-sample.device` | `dom.iam.permission.changed`、`dom.product.product.changed` | `device-status`（各 EVENTS 分区）、`device-dom-product`（DOMAIN）、`device-task-import` 与 `device-task-export`（TASKS） |
   | rule-eval | 已登记租户各自的 `sink.<租户>.*`、`sub.<租户>.*`，`rule.exec.*`、`notify.*.request`、`task.rule.publish`、`task.rule.recompute`、`rt.*.task`、`audit.rule.>`，选主 `outbox.rule`、`task-cleanup.rule` | 授权失效事件、`dom.iam.app.changed`、`dom.product.product.changed`、`dom.device.device.updated`、`dom.device.group.members_changed`、`dom.device.device.changed` | `rule-eval`（EVENTS）、`rule-timer`（TIMERS）、`rule-alarm`、`rule-notify`、`rule-security`（DOMAIN）、`rule-task-publish`、`rule-task-recompute`（TASKS）、`rule-sub-index`（SUB）。核销仅增加 RULE_EXEC 的 INFO、MSG.GET 与 `data-rule-exec` 的消费者 INFO，各组 SINK 仅 INFO |
   | rule-sink-<组> | `dlq.rule.rule-sink-<组>` | — | `rule-sink-<组>`（SINK_<组>），不可访问其他组 |
   | ota | `iot.evt.*.ota.>`、`iot.down.*`、`task.ota.verify`、`audit.ota.>`，选主 `outbox.ota`、`report.ota`、`maintenance.ota`、`task-cleanup.ota` | — | — |
   | alarm | `dom.alarm.instance.changed`、`notify.*.request`、`task.alarm.export`、`rt.*.alarm`、`rt.*.task`、`audit.alarm.>`，选主 `outbox.alarm`、`task-cleanup.alarm` | 授权失效事件、`dom.iam.app.changed`、`dom.product.product.changed`、`dom.device.device.updated`、`dom.device.group.members_changed` | `alarm-timer`（TIMERS）、`alarm-notify`（DOMAIN）、`alarm-task-export`（TASKS） |
   | notify-api | `dom.notify.delivery.changed`、`rt.*.inbox`、`audit.notify.>`，选主 `outbox.notify` | 授权失效事件 | `notify-send`（NOTIFY）、`notify-timer`（TIMERS） |
   | notify-egress | 无 NATS 账号 | — | — |
   | iam | `dom.iam.>`、`audit.iam.>`、`task.iam.>`、`rt.*.task`，选主含安全样本、封口、目录同步、授权与任务维护 | `dom.iam.permission.changed` | `iam-audit`（AUDIT），预置用户导入、审计与登录导出任务的消费权限 |
   | apigw | — | `dom.iam.permission.changed`、`dom.iam.app.changed` | `apigw-dom-token`、`apigw-dom-tenant`（DOMAIN） |
   | product | — | `dom.iam.permission.changed` | —（只经 outbox 发布 `dom.product.>`、`audit.product.>`） |
   | pki | `dom.pki.security.sampled`、`dom.pki.certificate.revoked`、[设计 §9](../design/pki.md#9-事件与审计) 列出的审计主题 | `dom.iam.permission.changed` | 无，选主使用 `outbox.pki`、`expiry.pki`、`security-sample.pki` |
   | push | — | `rt.>`（按有活动连接的租户订阅 `rt.{tenant}.>`）、`dom.iam.permission.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled` | — |
   | script-runner | 无 NATS 账号 | — | — |
   | video-sip | `iot.up.*` | — | 按 video 设计文档登记 |
   | 其余服务 | `notify.>`（需要发通知时）、`rt.<tenant>.>` 的发布方按设计文档登记 | — | 按设计文档登记的完整 durable 名（如 `<svc>-dom-<用途>`，DOMAIN） |

   `ingest-recovery` 的完整发布清单如下。将 `<p>` 和 `<pool>` 分别展开为实际分区号和已登记的产品脚本池名。只授予这些查询和应答，不允许管理流、清理计划、写 guard、读取计划正文或订阅任何业务主题。

   - `$JS.API.INFO` 和 `$JS.API.STREAM.MSG.GET.PROC_GUARD`。
   - `$JS.API.STREAM.INFO.` 依次接 `UPLINK_<p>`、`EVENTS_<p>`、`PROC_PLAN_<p>`、`SCRIPT_RETRY`、`INGEST_RECEIPTS`、`PROC_GUARD`。
   - `$JS.API.CONSUMER.INFO.` 依次接 `UPLINK_<p>.processor-uplink`、`EVENTS_<p>.data-writer-tdengine`、`EVENTS_<p>.data-writer-latest`、`SCRIPT_RETRY.processor-script-<pool>`、`INGEST_RECEIPTS.data-ingest-receipt`。
   - 登记过遥测日志时，再加 `$JS.API.STREAM.INFO.` 接 `TELEMETRY_RAW_<p>`、`TELEMETRY_<p>`、`KV_iot_telemetry`，以及 `$JS.API.STREAM.MSG.GET.KV_iot_telemetry`。

   启用[遥测日志](telemetry-log.md)时，connector、processor、data-writer、rule-eval、data-api 和 ingest-plan-maintainer 还要增加授权，逐项见 [NATS 规范](../standards/messaging-nats.md)第 13 节，完整 subject 以[开发权限模板](../../deploy/nats/nats-server.conf)为准。connector 的授权要写入 scoped signing key 的权限模板，不能只改静态账号。

5. **示例**仅节选 processor 在分区 0 的基础权限。完整配置还须按第 4 点授权当前来源代与验证槽。下方采用与 `nsc edit user` 等价的服务端格式。

   ```text
   processor: {
     publish: {
       allow: [
         "iot.evt.*.prop.>", "iot.evt.*.event.>", "iot.evt.*.status.>",
         "iot.evt.*.reply.>", "iot.evt.*.raw.>", "iot.evt.*.delivery.>",
         "iot.scriptretry.>",
         "iot.trace.*", "iot.down.*", "rt.*.prop", "rt.*.status",
         "audit.processor.>",
         "dlq.processor.>",
         "$JS.API.INFO",
         "$JS.API.STREAM.INFO.UPLINK_0", "$JS.API.STREAM.INFO.EVENTS_0", "$JS.API.STREAM.INFO.TRACE_0",
         "$JS.API.STREAM.INFO.TIMERS", "$JS.API.STREAM.INFO.SCRIPT_RETRY",
         "$JS.API.STREAM.INFO.DLQ", "$JS.API.STREAM.INFO.AUDIT",
         "$JS.API.CONSUMER.CREATE.UPLINK_0.processor-uplink",
         "$JS.API.CONSUMER.DURABLE.CREATE.UPLINK_0.processor-uplink",
         "$JS.API.CONSUMER.INFO.UPLINK_0.processor-uplink",
         "$JS.API.CONSUMER.MSG.NEXT.UPLINK_0.processor-uplink",
         "$JS.ACK.UPLINK_0.processor-uplink.>",
         "$JS.API.STREAM.MSG.GET.UPLINK_0",
         "$JS.API.CONSUMER.CREATE.TIMERS.processor-timer",
         "$JS.API.CONSUMER.DURABLE.CREATE.TIMERS.processor-timer",
         "$JS.API.CONSUMER.INFO.TIMERS.processor-timer",
         "$JS.API.CONSUMER.MSG.NEXT.TIMERS.processor-timer",
         "$JS.ACK.TIMERS.processor-timer.>",
         "$JS.API.STREAM.MSG.GET.TIMERS",
         "$JS.API.CONSUMER.CREATE.SCRIPT_RETRY.processor-script-p0",
         "$JS.API.CONSUMER.DURABLE.CREATE.SCRIPT_RETRY.processor-script-p0",
         "$JS.API.CONSUMER.INFO.SCRIPT_RETRY.processor-script-p0",
         "$JS.API.CONSUMER.MSG.NEXT.SCRIPT_RETRY.processor-script-p0",
         "$JS.ACK.SCRIPT_RETRY.processor-script-p0.>",
         "$JS.API.STREAM.MSG.GET.SCRIPT_RETRY"
       ]
     }
     subscribe: {
       allow: [
         "_INBOX.>",
         "dom.product.product.changed",
         "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.UPLINK_0.processor-uplink",
         "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.TIMERS.processor-timer",
         "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.SCRIPT_RETRY.processor-script-p0"
       ]
     }
   }
   ```

   以池 `p0` 为例；分区 1～7 和其他池的 subject 由生成脚本按同样方式展开，不手写。
6. **变更流程**：新增 subject 或 durable 时，同时修改 messaging-nats.md 的登记表与本授权方案（MQ-20），在测试环境用对应用户跑一遍集成测试确认没有 `Permissions Violation`（nats-server 日志与 `gnatsd_varz_*` 指标可见）后再发布。

## 9. demo profile 与关联验证

`demo` 包含用于 OTLP 验证的 obsdemo、控制面、两台 MQTT 接入节点、两个产品脚本池、一个规则脚本池、数据面与 P3 业务服务。模拟器在宿主机运行。

```mermaid
flowchart LR
  N["nats-init"] --> W["data-writer"]
  T["tdengine-init"] --> D["tdengine-db-init"] --> W
  W --> C["data-consumers-ready"]
  N --> H["rule-eval / rule-sink-default"]
  F["s3-init"] --> W & R["data-api"] & L["alarm"]
  H & C & R & L & J["notify-api"] --> K["p3-consumers-ready"]
  K --> P["processor"]
  K --> M["command"]
  V["device"] --> M
  V & M --> P
  P --> B["connector-1 / connector-2"]
  B --> G["apigw"]
  R --> G
  G --> X["本地 TLS 入口"]
  S["scheduler"] --> P & M
  A["script-p0 / script-p1"] --> P & M
```

EVENTS 按兴趣保留消息。首次启动时，`data-consumers-ready` 通过 NATS 核对 `DOMAIN` 上的 `data-dom-tsl` 与每个 `EVENTS_0` 至 `EVENTS_7` 分区上的 `data-writer-tdengine`、`data-writer-latest`、`data-writer-cmdlog`。缺一项都会阻止 processor 和 command 启动。两道放行检查都核实流名、持久名称、过滤集合、显式确认与拉取模式。写入端的旧过滤集合须经封流核实后由新服务更新为 `iot.evt.*.>`，避免沿用旧消费者配置遗漏来源。检查超时后，执行 `make logs S="data-consumers-ready data-writer nats"` 查看缺失的消费者及失败原因，修复后再执行 `make up`。不要仅以 writer 的 HTTP 就绪判定流已可写。

`p3-consumers-ready` 以只读元数据身份核对各分区的 `rule-eval`，以及 DOMAIN、TIMERS、TASKS、INGEST_RECEIPTS、RULE_EXEC、SUB、NOTIFY 与 SINK_default 上的持久消费者。完整清单见[放行检查](../design/p3-operations.md#63-入口放行检查)。失败时执行 `make logs S="p3-consumers-ready nats-init"` 检查缺失项和授权，禁止直接删除 durable。全栈下 `s3-init` 是 device、alarm、data-api 和 data-writer 的前置作业。

processor 在 device 和 command 就绪后启动，确保设备状态、指令应答及投递回执都有对应的持久消费者。两台 connector 在 processor 就绪后启动。apigw 等待所有业务后端就绪后再开放 REST 入口。这些顺序只用于首次启动。运行期间的故障由各服务按设计重试、暂停或降级。

rule-eval 在日常环境将归档核对速率限制为每秒 4 次，按 20 GiB 声明规则库待核销载荷的预留容量。叠加 M1 配置时为每秒 4 次、512 GiB。这两个参数分别是 `workflow.archive_rpc_per_second` 和 `workflow.archive_reserved_bytes`。改变预留值前先核实实际余量，并另计行和索引开销、WAL、膨胀与备份。详见[归档核销预算](../design/p3-operations.md#55-可信样本与归档核销的增量)。

停止容器时，Compose 的 `stop_grace_period` 必须覆盖先摘流、再停止组件的全过程。各业务单元按[发布与入口检查](../design/p3-operations.md#63-入口放行检查)和服务自己的退出约束分配时间。表中进程时限指 `app.shutdown.timeout`，不含 `app.shutdown.drain_delay`。

| 业务单元 | 进程时限 | 容器宽限 |
|---|---:|---:|
| alarm、data-api | 120 秒 | 150 秒 |
| data-writer、rule-eval、rule-sink-default、script-r0 | 45 秒 | 60 秒 |
| notify-api、notify-egress | 30 秒 | 45 秒 |
| connector 各节点 | 150 秒 | 180 秒 |
| apigw、command、push | 40 秒 | 50 秒 |
| 其他常驻业务进程 | 30 秒 | 45 秒 |

alarm 和 data-api 为最长 90 秒的导出步骤及提交收尾预留时间。data-writer 与 data-api 共用配置文件，由 `IOT_DATA_APP__SHUTDOWN__TIMEOUT=45s` 单独设置写入单元。两个通知单元先预留 5 秒摘流，未核实的投递由重启后的对账流程处理。

以下链路用于验证 obsdemo 的观测数据关联。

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
- 依赖用 `depends_on` 声明。启动前必须完成的一次性步骤（迁移、引导、建流）写成一次性服务（如 `<svc>-migrate` 用同一镜像的 `migrate` 子命令，`restart: "no"`），常驻服务以 `condition: service_completed_successfully` 依赖它们：`make up` 的 `docker compose up --wait` 会按依赖顺序执行并等待它们成功退出，任一失败则常驻服务不启动、`make up` 失败。仅运行 infra 时，`compose_jobs` 单独列出 `s3-init` 和 `tdengine-init`（`up --wait` 会把它们的退出视为失败，改为在常驻服务 healthy 之后用 `run --rm` 执行）。只供手工或 `make seed` 执行的一次性服务放进 `tools` profile（以 `extends` 复用其他服务时用 `profiles: !override [tools]` 覆盖继承来的 profile），`make up` 不会运行。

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

本地 Grafana 在空卷上使用镜像随附的签名数据源插件。已有卷可能加载此前安装的其他版本，见[两种环境的验收记录](../0098-grafana-plugin-startup.md)。Compose 通过 [`GF_PLUGINS_PREINSTALL_DISABLED=true`](https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/#preinstall_disabled) 关闭启动时的后台预装，避免验收期间更新插件。保留原有 `grafana-data` 卷及插件签名校验。环境维护者应随镜像升级和安全修复复核镜像内与卷中已有的插件，核对 Grafana 实际加载的版本、签名和安全公告，再分别验证空卷和保留卷的启动与观测链路。

`VERIFY_TIMEOUT`（默认 180 秒）控制数据源检查和各异步链路的重试时限，`VERIFY_REQUESTS`（默认 30）控制请求数。数据源每轮均检查 Prometheus、Loki 和 Tempo，三者必须同轮返回 HTTP 200 且 `status` 为 `OK`。超时仍失败时按输出的数据源排查。HTTP 000 检查连接，404 核对数据源 UID 与插件注册日志，200 仍失败时核对上游连接与数据源配置。勿公开凭据或健康响应正文。

**在 Grafana 中手工跳转**：打开看板 `iot-obsdemo` → 在「HTTP P99 延迟」等面板上悬停 exemplar 菱形点 →「查看追踪」进入 Tempo → 在 span 上点击「Logs for this span」进入 Loki → 展开日志行，`trace_id` 派生字段「查看追踪」回到 Tempo。

**iam**

```mermaid
sequenceDiagram
  autonumber
  participant M as make up（up --wait）
  participant I as postgres / valkey / nats
  participant N as nats-init（iotctl）
  participant G as iam-migrate
  participant B as iam-bootstrap
  participant S as iam serve
  M->>I: 启动并等待 healthy
  par
    M->>N: iotctl nats init：DOMAIN / AUDIT / DLQ + iot_leader
  and
    M->>G: iam migrate up（iam_migrator）
  end
  G-->>M: 成功退出
  M->>B: iam bootstrap（平台租户已存在则直接成功）
  N-->>M: 成功退出
  B-->>M: 成功退出
  M->>S: 启动并等待 /readyz（校验 stream 与 bucket）
```

| 项 | 内容 |
|---|---|
| 服务 | 常驻 `iam`（`serve`）；一次性 `nats-init`、`iam-migrate`、`iam-bootstrap`（每次 `make up` 都执行，均幂等）；tools profile 的 `iam-seed`（只由 `make seed` 执行）与 `iam-dek-rewrap`（KEK 轮换后手工执行，见[密钥轮换](runbooks/iam/key-rotation.md)） |
| 配置 | `configs/iam.yaml`（非 secret）+ secret 文件（第 6.7 节） |
| 平台超级管理员 | 租户编码 `platform`、登录名 `admin`，初始口令 `IOT_IAM_BOOTSTRAP_PASSWORD`，首次登录须修改；本地不要求平台租户登录 IP 白名单 |
| 演示数据 | `make seed`：租户 `demo`，用户 `admin`、`viewer`，口令 `IOT_IAM_SEED_PASSWORD` |
| 指标 / 告警 | Prometheus 任务 `iam`（DNS 服务发现，管理端口 9090）；规则 `rules/iam.rules.yaml`，runbook `docs/ops/runbooks/iam/` |
| 就绪检查 | `curl -s http://127.0.0.1:19091/readyz`；`make e2e` 同样检查 |

```bash
curl -s http://127.0.0.1:18081/.well-known/jwks.json   # iam 用户令牌公钥（kid iamdev1）
make logs S="nats-init iam-migrate iam-bootstrap iam"  # 查看启动过程
# iam 的一次性子命令（break-glass 解锁等）：iam 的服务依赖 infra 的服务，需同时启用 infra 与 demo
docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo \
  run --rm --no-deps iam-migrate <子命令>
```

**apigw**

iam 的北向 REST 全部经 apigw 访问（宿主 18082）；iam 自身的 HTTP 端口只提供 JWKS。

```mermaid
flowchart LR
  C["curl / e2e<br/>127.0.0.1:18082"] --> G["apigw :8080<br/>认证 · 限流 · 幂等 · 转码"]
  G -->|"gRPC + 内部令牌"| I["iam :9000"]
  G -->|"JWKS"| IH["iam :8080"]
  G -->|"ACL 用户 apigw"| V[("Valkey<br/>吊销 · 封禁 · 幂等")]
  G -->|"用户 apigw"| N["NATS<br/>apigw-dom-token / tenant"]
  P["Prometheus<br/>job apigw（DNS SD）"] -->|"/metrics"| G
```

| 项 | 内容 |
|---|---|
| 服务 | 常驻 `apigw`（`serve`），依赖 Valkey、NATS、`nats-init` 成功退出与 iam healthy（JWKS 首次拉取成功是就绪条件） |
| 配置 | `configs/apigw.yaml`（非 secret）+ secret 文件（第 6.8 节） |
| 后台组件 | 两个 durable（`apigw-dom-token`、`apigw-dom-tenant`）、纪元、租户状态表全量重建都在后台退避重试，不影响就绪；全新部署时 durable 新建会写入一次纪元（`consumer_gap`，触发一次 `IotApigwRevocationEpochReset`） |
| 文档 | `http://127.0.0.1:18082/docs/`（Swagger UI）、`/docs/openapi.json`（本地开启 `features.api_docs`） |
| 指标 / 告警 | Prometheus 任务 `apigw`（DNS 服务发现，管理端口 9090）；规则 `rules/apigw.rules.yaml`，runbook `docs/ops/runbooks/apigw/` |
| 就绪检查 | `curl -s http://127.0.0.1:19092/readyz`；`make e2e` 同样检查 |
| e2e | `test/e2e/iam_test.go`（iam 的登录、RBAC、数据范围、BOLA、AK/SK、限流、吊销、停用与代租户）与 `test/e2e/security`（越权与伪造头），见第 2 节 `make e2e` |

```bash
set -a; . deploy/compose/.env; set +a   # 读取 IOT_IAM_SEED_PASSWORD（make seed 之后）
TOKEN=$(curl -s -X POST http://127.0.0.1:18082/api/v1/auth:login -H 'Content-Type: application/json' \
  -d "{\"tenant\":\"demo\",\"username\":\"admin\",\"password\":\"${IOT_IAM_SEED_PASSWORD}\"}" | jq -r .tokens.accessToken)
curl -s http://127.0.0.1:18082/api/v1/account -H "Authorization: Bearer ${TOKEN}"
# apigw 的一次性子命令（重置吊销表纪元，见 runbooks/apigw/state-table-recovery.md）
docker compose --project-directory deploy/compose --env-file deploy/compose/.env --profile infra --profile demo \
  run --rm --no-deps apigw revocation reset-epoch
```

**product**

产品、物模型与 Topic 类的北向 REST 全部经 apigw 访问；product 没有业务 HTTP 端口，gRPC 端口（宿主 19003）只供下游服务调用内部接口（本地由 e2e 以下游服务的身份调用）。

```mermaid
flowchart LR
  C["curl / e2e / make seed<br/>127.0.0.1:18082"] --> G["apigw"]
  G -->|"gRPC + 内部令牌（apigwdev1）"| P["product :9000"]
  E["e2e（devicedev1 / datadev1）<br/>127.0.0.1:19003"] -->|"InternalService"| P
  P -->|"ResolveRolePermissions（productdev1）"| I["iam :9000"]
  P -->|"CountProductDevices（productdev1）"| D["device :9000"]
  P --> PG[("PostgreSQL iot_product")]
  P -->|"用户 product：dom.product.* / audit.product.*"| N["NATS"]
  PR["Prometheus<br/>job product（DNS SD）"] -->|"/metrics"| P
```

| 项 | 内容 |
|---|---|
| 服务 | 一次性 `product-migrate`（`migrate up`，含品类树与标准模板种子）；常驻 `product`（`serve`），依赖 PostgreSQL、NATS、`nats-init` 与 `product-migrate` 成功退出、iam 与 device healthy；apigw 依赖 product healthy |
| 配置 | `configs/product.yaml`（非 secret）+ secret 文件（第 6.9 节） |
| 后台组件 | outbox relay（leader `outbox.product`）、iam 权限变更广播订阅；就绪只检查 PostgreSQL 与 NATS |
| 演示数据 | `make seed` 经 apigw 以 demo 租户管理员创建「演示水泵」并发布物模型 v1 与产品（`deploy/compose/seed-product.sh`，幂等） |
| 指标 / 告警 | Prometheus 任务 `product`（DNS 服务发现，管理端口 9090）；看板 `iot-product`；规则 `rules/product.rules.yaml`，runbook `docs/ops/runbooks/product/` |
| 就绪检查 | `curl -s http://127.0.0.1:19093/readyz`；`make e2e` 同样检查 |
| e2e | `test/e2e/product_test.go`（建产品、Topic 类、物模型发布与兼容性、行长预算、导入导出、复制、密钥、BOLA、大物模型草稿的幂等重试，内部接口经 gRPC），见第 2 节 `make e2e` |

```bash
set -a; . deploy/compose/.env; set +a   # make seed 之后
TOKEN=$(curl -s -X POST http://127.0.0.1:18082/api/v1/auth:login -H 'Content-Type: application/json' \
  -d "{\"tenant\":\"demo\",\"username\":\"admin\",\"password\":\"${IOT_IAM_SEED_PASSWORD}\"}" | jq -r .tokens.accessToken)
curl -s http://127.0.0.1:18082/api/v1/products -H "Authorization: Bearer ${TOKEN}"
```

**device**

```mermaid
flowchart LR
  A["apigw"] -->|"用户或应用"| D["device"]
  P["product"] -->|"删除前计数"| D
  D -->|"产品配置与删除核实"| P
  D -->|"权限与部门"| I["iam"]
  D --> PG[("iot_device")]
  D <-->|"事件、任务与租约"| N["JetStream"]
  D -->|"结果文件"| S[("iot-exports")]
  U["导入导出客户端"] -->|"短期签名地址"| S
```

- `device-migrate` 先执行迁移。device 等待 iam、PostgreSQL、NATS、`nats-init` 与 SeaweedFS 就绪，按需调用 product。product 等待 device 就绪，再开放网关。Compose 内部 gRPC 使用 DNS A 记录，关闭额外的 TXT 服务配置查询。
- `product` 删除前清除上游令牌，用自己的服务身份调用 `CountProductDevices`。有设备时返回 `PRODUCT_HAS_DEVICES`，调用失败时返回 `UNAVAILABLE`。有设备的环境不得回退到 0075 之前的 product。
- `make seed` 默认不保留设备密钥。用通用 MQTT 客户端手工连接演示设备时，运行 `DEVICE_SEED_EXPORT=1 make seed`，两台设备的批量查看结果写入仓库 `tmp/demo-devices.*` 随机文件，权限 0600。只向本机当前用户显示路径，用完立即删除，禁止提交或粘贴内容。
- `test/e2e/device_test.go` 经网关覆盖创建、密钥、分组、权限、1000 行导入与导出。`test/integration/device` 以真实中间件验证状态和产品删除事件。MQTT 联调通过两台 connector 访问设备会话。

**设备证书服务 pki**

```mermaid
flowchart LR
  PG["pki-pg-init"] --> M["pki-migrate"] --> CA["pki-ca-init"] --> P["pki"]
  G["apigw"] -->|"签发、代生成、吊销、查询"| P
  E["e2e 的 connector 身份"] -->|"绑定与 CRL"| P
  P -->|"设备标识与数据范围"| D["device"]
  P -->|"角色权限"| I["iam"]
  P --> DB[("iot_pki")]
  P <-->|"权限广播、审计、吊销与租约"| JS["NATS"]
```

- 管理入口为 `http://127.0.0.1:19095/readyz`，业务入口为网关的 `/api/v1/deviceCertificates`。先检查数据库、签发者、平台连接和消息依赖，再开放签发。
- `make e2e E2E_FLAGS='-run ^TestPKIOverGateway -v'` 验证 CSR、独立信任根、私钥仅交付一次、数据范围、同名重建、实时指纹绑定、吊销事件与 CRL。用例使用本地服务密钥验证 connector 的受限 gRPC 调用。随后经 MQTT 双向 TLS 建立设备会话，吊销证书后检查连接被关闭、证书重连被拒绝，其他设备的密钥会话不受影响。
- NATS、Prometheus、Grafana 的权限与规则由 `make smoke` 检查。旧栈新增抓取任务后可用 `docker compose --project-directory deploy/compose --profile observability kill -s HUP prometheus` 重新加载配置。按请求 ID、trace_id 关联网关、pki、device 与 iam，禁止将密钥或证书正文放入诊断记录。

## 10. 多套环境并存

同一台机器上运行多套环境（如并行开发的多个 worktree）时，在各自的 `deploy/compose/.env` 中修改：

- `COMPOSE_PROJECT_NAME`：容器、网络、数据卷都以它为前缀，Collector 也只采集该项目的日志；
- 全部宿主端口变量（含 `IOT_ZLM_RTP_PORT`、`IOT_ZLM_RTP_PORT_RANGE`）。
- 独立的 `IOT_LOCAL_INGRESS_SUBNET`、`IOT_LOCAL_INGRESS_RANGE` 与 `IOT_LOCAL_INGRESS_IP`。例如先划一个空闲 /28，前半段 /29 用于动态地址，固定代理地址取末个可用主机地址。apigw 与 rule-eval 只信任此地址的 /32。
- 采用独立的 Compose 目录和开发密钥目录。不同环境的来源代、证明代、签名密钥和卷互不复用。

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
| NATS 客户端报 `Permissions Violation` | nats-server 日志会记录用户与 subject（`make logs S=nats`）。iam、apigw、product、device 是最小授权，对照 `deploy/nats/nats-server.conf` 的 `IAM_PERMISSIONS` / `APIGW_PERMISSIONS` / `PRODUCT_PERMISSIONS` 与 messaging-nats.md 第 13 节补齐；其余服务用户只禁止删除、清空 stream，这类操作改用 iotctl 用户 |
| `make env` 生成密钥对失败 | 只存在 `<kid>.key`、`<kid>.pub` 之一时 iotctl 拒绝覆盖：删除 `deploy/compose/data/secrets/keys/` 下该 kid 残留的文件后重试 |
| `make up` 失败在 `nats-init` | `make logs S=nats-init`：stream 或 `iot_leader` 已存在但参数与 `pkg/mq` / `pkg/leader` 的定义不一致（如旧环境中由服务自建的 bucket TTL 不同）时报错退出；用 `nats-box` 以 iotctl 用户查看（`nats stream info <名称>`），确认本地数据可丢弃后删除该 stream 或 bucket，再 `make up` |
| `make up` 失败在 `iam-migrate` / `iam-bootstrap` | `make logs S="iam-migrate iam-bootstrap"`：常见原因是 `.env` 中 iam 的密钥缺失或过短（每个 ≥ 32 字符且互不相同）、`configs/iam.yaml` 与 secret 不一致；`iam-bootstrap` 在平台租户已存在时直接成功，不会修改已有数据 |
| iam 一直不 healthy | `make logs S=iam`；`curl -s http://127.0.0.1:19091/readyz` 查看未就绪的依赖。启动时校验 DOMAIN / AUDIT / DLQ 失败说明 `nats-init` 未执行成功；Valkey 报 `NOPERM` 对照第 6.2 节的 `iam` 用户 |
| product 一直不 healthy，或 `make up` 失败在 `product-migrate` | `make logs S="product-migrate product"`；`curl -s http://127.0.0.1:19093/readyz`。启动时校验 DOMAIN / AUDIT 失败说明 `nats-init` 未执行成功；配置校验失败多为 `.env` 缺少 product 的变量或 `keys/` 下缺少 `productdev1`、`devicedev1`、`datadev1` 的密钥文件（`make env` 生成）。apigw 依赖 product healthy，product 不起时 `make up` 同样失败 |
| `make seed` 的演示产品步骤失败 | 脚本输出失败的步骤、HTTP 状态与错误原因：登录失败先确认 `iam seed demo` 已执行；`UNAVAILABLE` 时确认 product 与 apigw healthy；修复后重新执行 `make seed`（已完成的步骤不会重复） |
| pki 初次启动或升级中断 | 依次查 `make logs S="pki-pg-init pki-migrate pki-ca-init pki"`。确认管理员口令仍与原卷匹配、导入材料和 KEK 来自同一批次、当前 CA 与数据库已有代次一致。按[证书值班手册](runbooks/pki/README.md)恢复，保留原卷和吊销状态 |
| device 不就绪，或产品删除报 `UNAVAILABLE` | 查看 `make logs S="device-migrate device product"`，检查 `http://127.0.0.1:19094/readyz`、流配置、数据库连接及 `productdev1` 的公钥。禁止跳过设备计数 |
| 导入或导出签名请求失败 | 核对 `IOT_S3_PORT`、本机时间、请求头与 `iot-exports` 权限。不要替换签名地址中的主机或端口，避免记录完整 URL |
| apigw 一直不 healthy | `make logs S=apigw`；`curl -s http://127.0.0.1:19092/readyz`。就绪只需要路由表与 iam JWKS 首次拉取成功：先确认 iam healthy、`curl -s http://127.0.0.1:18081/.well-known/jwks.json` 返回公钥。Valkey、NATS 不可用不影响就绪，只延迟后台组件 |
| 经 apigw 的已认证请求返回 503 `UNAVAILABLE`，匿名的登录正常 | apigw 对状态读取 fail closed：Valkey 不可用或单次超过 200ms、租户状态表尚未完成重建（全新部署后的最初几秒）。`curl -s http://127.0.0.1:19092/metrics \| grep -E 'state_store_errors\|tenant_state_rebuilds'`；Valkey 报 `NOPERM` 对照第 6.2 节的 `apigw` 用户 |
| 新建租户后立即访问该租户（登录后的首个请求、代租户）返回 503「租户状态暂不可用」 | `tenant.created` 尚未经 outbox（空闲时轮询间隔最长 2s）到达 apigw，而回源重建受 `tenant_state.rebuild_min_interval`（5s）限制只能复用更早的重建（apigw 设计第 5.4 节）；按 `Retry-After: 1` 重试即可。e2e 的「新建租户后立即代租户写」不重试，在确认静默之后到请求之间恰有重建开始（周期对账或并行的安全用例）时同样得到 503，概率约为每次运行 0.1s / 600s，重新运行即可 |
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
| NATS | 口令认证；已部署服务独立授权，共用账号限制见第 6.3 节；stream 与 bucket 单副本，由 `nats-init` 创建 | operator（JWT）模式；按 subject 最小授权（第 8 节）；R3（`iotctl nats init --replicas 3`） |
| TDengine | 单节点，root 口令来自 `.env` | 3+ dnode；`REPLICA 3`；NetworkPolicy 只放行 data |
| 对象存储 | SeaweedFS 单进程（生命周期规则只保存、不执行） | 同一环境内自托管的 SeaweedFS 集群（含执行生命周期的 `weed admin` 与 `weed worker`），禁止外部云存储服务（ADR-0037）；Loki / Tempo / Thanos 后端同样在其上 |
| 可观测性 | 单个 Collector 兼任 agent 与 gateway；Prometheus 无 Thanos；本地文件存储 | DaemonSet agent + gateway；Thanos；S3 后端 |
| 采样 | 其余请求保留 100% | 10%（以压测结果校准） |
| 传输加密 | 无（apigw 调用 `ResolveAccessKey` 时 SK 以明文 gRPC 传输，apigw 设计 §13 R-4） | 服务网格 mTLS / 组件 TLS |
| apigw | 单副本；北向直连宿主端口，没有可信代理；Valkey 单节点，`state_store.durable_replicas` 为 0 | 多副本经 Ingress；`gateway.trusted_proxies` 配置为 Ingress 地址；`durable_replicas` ≥ 1（等于每个分片的副本数） |
| connector | Valkey 单节点，`registry.wait_replicas` 为 0，只等主节点落盘 | `registry.wait_replicas` 等于每个分片的从库数，Helm 的 `connector.waitReplicas` 默认为 1，对应 3 主 3 从 |
| 密钥注入 | 基础设施组件读 `.env` 环境变量；本仓库构建的服务读 `make env` 生成的 secret 文件（`*_FILE`），密钥对本地生成，KEK 为固定开发值（`kms.provider=local`） | ExternalSecrets 挂载的 Secret 文件（`*_FILE`）；KEK 在 OpenBao / Vault Transit，开发值按指纹拒绝 |

## 13. 本机压测环境

使用 [压测与故障验收手册](load-test.md) 中的场景和前置检查。日常项目执行 `make up`、`make seed` 后可直接运行 `make load SCENARIO=smoke`。其他场景先执行 `make down`（保留日常卷），再执行 `make load-up`、`make load SCENARIO=p2-baseline`。测试结束后执行 `make load-down` 和 `make up` 恢复日常项目。压测项目名默认为 `starling-load`，与日常项目共用宿主端口，各自使用独立的数据卷。确认无需保留报告和凭据后，`make load-clean` 删除压测卷与 `tmp/load/`，并回收演示租户的临时压测应用密钥。

- simulator 在宿主机运行。4 个宿主网络的 connector-load 节点仅开启第 5 节所列端口，依赖使用宿主机的本地映射。日常的两个 connector 不参加压测。这样避免端口代理将设备来源合并成网桥地址，保留按来源 IP 的准入控制。4 个 MQTT 端口均低于默认临时端口范围。
- 独立压测项目内，4 个 connector 的 gRPC 只绑定宿主机回环，apigw 无法访问设备会话管理接口。网关就绪检查不覆盖此连接。会话查询和主动断开的端到端测试请在日常环境运行，压测的在线集合经 device 核对。
- 单个节点上限 5 万条连接，任一个退出后其余三个按 85% 容量仍可接纳 10 万台。processor、command、scheduler、data-writer、data-api、device 与每个脚本池各 2 个副本，只有第一个 device 对宿主机映射端口。约 3400 条/秒的状态尖峰需要这两个 device 副本。JetStream 三节点三副本，每节点文件存储 64 GB，建议为 NATS 预留约 200 GB 磁盘。
- Linux 默认回环可直接使用 `127.0.64.0/26` 的 62 个设备源地址。每个进程的文件描述符上限至少为连接数乘以 1.1 再加 1024。十万连接场景要求 `net.netfilter.nf_conntrack_max` 至少 262144。默认 `net.ipv4.tcp_max_tw_buckets` 约 13 万，断开一次会产生大量 TIME_WAIT，两次大规模运行间隔至少两分钟。
- 默认每秒建连 1000 台。重连尖峰约 1700 台/秒，分布在 62 个源地址与 2 个租户上，平均约 28 台/秒/地址、850 台/秒/租户，低于每地址 100 和每租户 1000 的准入阈值。接入节点被终止后集中重连，预计会有约 1.1 万次 0x89 或 0x9F，通常约 36 秒恢复，验收上限为 120 秒。
- 北向请求来自同一来源 IP，上限 200 次/秒。基线下发 100 次/秒，在线核对和时钟抽样总计不超过 10 次/秒。压测按租户配置应用，应用限流 200 次/秒，突发 400。准备阶段建立含 `open_api` 的租户，按保留档位选择 `storage_db`，按路由函数筛选满足同池和异池要求的租户。
- 压测期间仅临时静默 `IotCommandReplyUnmatchedSpike` 和 `IotMqStreamBufferLow{stream="AUDIT"}`。前者由补齐应答流量的约 200 次/秒无匹配应答触发，后者由每秒约 100 条指令审计使缓冲降至约 6 小时触发。其他流告警保留。

### 推送专项

先按本手册准备独立压测项目并执行 `make load-up`。在仓库根目录运行下列命令，参数为一个或多个场景名，按给出的次序执行。使用同一套设备的场景放在一次执行里，只登录一次；`baseline`、`control`、`slow`、`overload`、`interrupt`、`revoke` 共用一套，`rolling`、`blackhole`、`device`、`nats` 共用一套。`slow` 须排在 `control` 之后，`revoke` 会使登录会话失效，宜放在最后。

```bash
bash test/load/pipeline/environment.sh exec bash test/load/push/run.sh baseline control slow overload interrupt revoke
```

脚本使用 iproute2 的 `ss` 检查端口占用，核对压测项目名与工作目录，暂停该项目的 Compose push，使用同一镜像、4 核、1536 MiB 内存和 `GOMEMLIMIT=1228MiB` 在宿主网络启动临时副本。默认使用回环地址的 TCP 18083～18085 和 Docker 宿主网关的 TCP 19096～19098。`IOT_LOAD_PUSH_HTTP_PORT`、`IOT_LOAD_PUSH_ADMIN_PORT` 分别设置两组端口的起点，每组需预留 3 个连续端口。黑洞场景还使用回环上的 `IOT_LOAD_TOXIPROXY_PORT`（管理端口，默认 18474）和 `IOT_LOAD_TOXIPROXY_PROXY_PORT`（代理端口，默认管理端口加一）。进程的文件描述符软上限至少为 65536。临时抓取目标写入 `deploy/observability/prometheus/file_sd/load-push.local.yaml`，退出时脚本删除该文件、回收临时副本并重新启动原 push。若脚本被强制中止，请先检查独立压测项目中带 `starling.push.run` 标签的容器和抓取文件，确认原 push 恢复再继续。

各场景的设备数、速率与稳态时长见 [推送设计 17.2 节](../design/push.md#172-压测布置)。每租户 250 个用户，各半使用全部数据和本部门及下级范围。后者订阅分配给测试部门的 500 台设备中的一部分。每个用户登录一次，用同一会话建立 20 个连接。客户端从 `127.0.64.1` 至 `127.0.64.62` 轮流绑定源地址。单连接默认订阅 20 台设备，收到确认后回读属性基线，每 5 分钟复核。登录阶段按 IAM 每 IP 每分钟 30 次的默认限额安排，500 次登录约需 17 分钟，在模拟器启动前完成。每个场景开始前各会话先换一次令牌，使到期前的换令牌落在观测窗口内。停止 taosAdapter 时只统计停机的 30 分钟。

| 场景名 | 负载或故障 | 主要核对项 |
|---|---|---|
| `baseline` | 两租户、单副本、1 万个 WebSocket 连接 | G1 写出和端到端时延、内存、共享令牌刷新 |
| `single` | 10 万台设备集中在一个租户，按默认租户上限建立 5000 个连接 | 单租户回调处理能力与 G1 时延 |
| `control`、`slow` | 两次运行各有 100 个连接订阅 500 台设备。第二次将其限速至每秒 30 KB，另让 900 个连接停止读取 | G4 正常端时延增量、丢弃提示或慢读关闭、心跳关闭与内存 |
| `overload` | 向第一个租户的实时属性主题额外发压，短暂收回第二个租户角色的状态日志读取权后恢复 | 上游丢弃、另一租户的端到端时延和换令牌通知 |
| `rolling` | 两个副本依次替换，先启动新副本，等就绪再关闭旧副本 | G5 连接恢复和全部重订阅用时 |
| `revoke` | 两个副本，临时停用一个租户并强制下线另一租户的 10 个用户 | G7 的 5200 个连接及时关闭，相关会话停止刷新，其余连接的 G1 时延 |
| `adapter`、`connector` | 与 SIM-6 同场停止 taosAdapter 30 分钟或杀死一个 connector | 推送类型、时延、上游丢弃，或 `node_down` 与重连后的状态 |
| `interrupt` | 先对副本 0 发送 SIGKILL 并重新启动，再对承接全部连接的副本 1 发送 SIGSTOP 后恢复 | 主链路验收、NATS 摘除中断副本的耗时 |
| `device`、`nats` | 停止两个 device 副本 10 分钟或停止 NATS 集群 10 秒后恢复 | 可见集合到期暂停和恢复，或丢失通知、恢复投递与吊销漏收告警 |
| `blackhole` | 双副本下使用临时 Toxiproxy 容器丢弃一条连接双向数据，另一副本接手重连 | 断开检测、重连、重新订阅与服务端关闭时间 |

脚本通过额外的 NATS 订阅按 `mid` 将客户端实际收到的属性更新与 `receive_time` 对齐，从 Prometheus 读取写出时延、上游丢弃、关闭原因和进程驻留内存。通过后将聚合结果写入 `tmp/load/push/<场景名>.json`。账号清单保存在对应场景设备凭据文件旁的 `push-load_a.json` 和 `push-load_b.json`，权限为 0600，含测试口令，禁止上传。清理压测卷和凭据前先保留所需的聚合报告。
