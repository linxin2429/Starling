# 0006 本地全栈 compose 环境：依赖组件、可观测性栈与冒烟验证

| 项目 | 内容 |
|---|---|
| 编号 | 0006 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | 设计文档 §3、§5.4、§5.5、§5.12、§9；ADR-0004、ADR-0005、ADR-0006、ADR-0011、ADR-0013、ADR-0017；0004 §3.5.1「A 本地全栈 compose 环境」 |

## 一、计划

### 1.1 背景与目标

P0 后续的技术验证（mochi PUBACK、GB28181）、示例服务和各服务的集成联调都需要一套可一键拉起、与生产拓扑一致的本地依赖环境。本次按 0004 §3.5.1 A 的规格交付：

1. `deploy/compose/docker-compose.yaml`：数据与中间件（PostgreSQL、Valkey、NATS、TDengine、SeaweedFS、ZLMediaKit）和可观测性栈（OTel Collector、Prometheus、Alertmanager、Loki、Tempo、Grafana、Mailpit、三个 exporter），每个服务都有 healthcheck，端口可用环境变量覆盖。
2. 各组件的配置即代码：`deploy/{postgres,valkey,nats,tdengine,seaweedfs,zlm,observability}/**`，账号按最小权限划分（PG 的 app 账号不是 owner、Valkey ACL 按 key 前缀、NATS SYS + IOT 账号每服务一个用户）。
3. Makefile「本地环境」目标：`up` / `up-infra` / `up-obs` / `down` / `ps` / `logs` / `clean-data`（`CONFIRM=1`）/ `smoke`。
4. `smoke.sh`：逐项验证账号、权限与可观测性链路（telemetrygen 发出的 trace / log 能在 Tempo / Loki 查到，Grafana 数据源 health 正常）。
5. 运维文档 `docs/ops/local-environment.md`：Mermaid 拓扑图、端口表、账号表、排障说明、生产 NATS subject 授权方案、`demo` profile 预留说明。

### 1.2 范围

- 做：
  - 上述 5 项；基础设施告警规则及对应 runbook（OBS-72 要求每条告警有 runbook）；基础设施 Grafana 看板。
  - `.env.example`（全部开发口令），`make up` 时自动复制为 `.env`（已被 `.gitignore` 忽略）。
- 不做：
  - 业务服务容器与 `demo` profile 的实际服务（只在文档中预留位置，由任务 G 及之后的服务落地）。
  - NATS stream 定义（由消息基础库任务 D 与 `iotctl` 负责，MQ-11）；TDengine 库与超级表（由 data 服务 schema 管理器负责）。
  - 生产 Helm Chart（P5）。

### 1.3 方案要点

**profile 划分**

| profile | 内容 | 目标 |
|---|---|---|
| `infra` | postgres、valkey、nats、tdengine（+ tdengine-init）、seaweedfs（+ s3-init）、zlmediakit | `make up-infra` |
| `observability` | otel-collector、prometheus、alertmanager、loki、tempo、grafana、mailpit、postgres-exporter、redis-exporter、nats-exporter | `make up-obs` |
| `tools` | nats-box、aws-cli、telemetrygen（一次性工具，供 smoke 与手工排障使用） | `docker compose run --rm` |
| `demo`（预留） | 业务服务与模拟器 | 文档说明，后续任务实现 |

`make up` 同时启用 `infra` 与 `observability`，并用 `--wait` 等待全部服务 healthy。

**口令注入**：全部口令只出现在 `.env.example` / `.env`；配置文件中不写口令：

| 组件 | 方式 |
|---|---|
| PostgreSQL | `docker-entrypoint-initdb.d` 下的 shell 脚本读取环境变量建库建角色 |
| Valkey | 启动脚本根据环境变量生成 ACL 用户配置后 `exec valkey-server` |
| NATS | 配置文件用 `$VAR` 引用环境变量（nats-server 原生支持） |
| TDengine | 镜像原生的 `TAOS_ROOT_PASSWORD`；业务账号由 tdengine-init 经 REST 创建 |
| SeaweedFS | 启动脚本根据环境变量生成 S3 identities 配置 |
| ZLMediaKit | 启动脚本把 secret 写入配置后启动 |

**无 shell 镜像的 healthcheck**：nats 使用同版本的 `-alpine` 变体；otel-collector、loki、tempo 的官方镜像没有 shell 和 wget，用 `dockerfile_inline` 叠加静态链接的 busybox（`busybox:1.38.0-musl`）后执行 `busybox wget` 探活。

**日志采集**：所有容器使用 json-file 日志驱动并附带 compose 标签；Collector 的 filelog 读取 `/var/lib/docker/containers`，只保留本 compose 项目的容器日志，解析 slog JSON（`time` / `level` / `msg` / `trace_id` / `span_id` / `service`）后经 OTLP 写入 Loki。

**冒烟链路**

```mermaid
sequenceDiagram
  participant S as smoke.sh
  participant T as telemetrygen
  participant C as otel-collector
  participant TP as Tempo
  participant L as Loki
  participant P as Prometheus
  participant G as Grafana
  S->>T: traces（status=Error，唯一 service.name）
  T->>C: OTLP gRPC
  C->>TP: 尾部采样后导出
  S->>T: logs（带同一 trace_id）
  T->>C: OTLP gRPC
  C->>L: OTLP HTTP
  S->>TP: 轮询 TraceQL 搜索
  S->>L: 轮询 LogQL（trace_id 结构化元数据）
  TP->>P: metrics_generator remote_write
  S->>P: 轮询 span-metrics
  S->>G: 数据源 health
```

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无业务服务改动；后续服务按文档接入 compose 与可观测栈 |
| API / proto | 无 |
| 数据库 / 迁移 | 本地 PostgreSQL 建 14 个库与 `<svc>_migrator` / `_app` / `_platform` / `_ro` 角色；生产由 `iotctl` 初始化（PG-04） |
| 事件契约 | 无；NATS 账号与用户划分，生产 subject 授权方案写入文档 |
| 配置 / 部署 | 新增 `deploy/**`、`.env.example`、Makefile 本地环境目标 |

### 1.5 风险与回滚

- 默认端口可能与本机其他进程冲突：所有宿主端口经 `.env` 覆盖，项目名可经 `COMPOSE_PROJECT_NAME` 覆盖，默认只绑定 `127.0.0.1`。
- filelog 需要读取宿主的 Docker 日志目录（root 权限），Collector 以 root 运行，仅限本地开发；生产由 DaemonSet 按 Kubernetes 日志路径采集。
- 回滚：删除 `deploy/**` 与 Makefile 目标即可，不影响代码模块。

### 1.6 验证方式

- `make up` 后全部服务 healthy；`make smoke` 全部通过；结果写入本记录。
- `make ci` 全绿（含 docs-lint 的 Mermaid 渲染与 gitleaks）。
- 验证结束后 `docker compose down -v` 释放端口与数据卷。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `deploy/compose/docker-compose.yaml` | 本地全栈：16 个常驻服务 + 2 个初始化服务 + 3 个工具；profile `infra` / `observability` / `tools`；全部有 healthcheck、命名卷、可覆盖的宿主端口（默认绑定 `127.0.0.1`；无认证端口固定绑定 `127.0.0.1`，不受 `IOT_BIND_ADDR` 影响）、json-file 日志驱动附 compose 标签 |
| 新增 | `deploy/compose/.env.example` | 全部开发口令、宿主端口、项目名与尾部采样参数 |
| 新增 | `deploy/compose/smoke.sh` | 冒烟脚本，21 项检查（见 2.3） |
| 新增 | `deploy/postgres/initdb/10-iot-databases.sh` | 14 个库、`<svc>_migrator` / `_app` / `_platform` / `_ro` 与 `iot_monitor` 账号、PG-42 账号级超时（`ALTER ROLE … SET`）、默认权限、`pg_stat_statements`；幂等，可手工重复执行 |
| 新增 | `deploy/valkey/valkey.conf`、`deploy/valkey/start.sh` | 持久化与内存策略；启动时按环境变量生成 `requirepass` 与 ACL 用户（connector / data-writer / command / rule / scheduler / reader / monitor）；业务用户禁止 `KEYS` / `SCAN` / `RANDOMKEY`，避免泄露其他前缀的 key 名 |
| 新增 | `deploy/nats/nats-server.conf` | JetStream 文件存储、监控端口、SYS + IOT 账号、iotctl 与 19 个服务用户，口令以 `$VAR` 引用环境变量 |
| 新增 | `deploy/tdengine/init-users.sh` | tdengine-init：经 REST 幂等创建 / 同步 `iot_writer`、`iot_reader` |
| 新增 | `deploy/seaweedfs/start.sh`、`deploy/seaweedfs/init-buckets.sh` | 生成 S3 身份（admin、iot-app 只能读写 7 个 bucket）后 `weed server -s3`；s3-init 幂等建桶 |
| 新增 | `deploy/zlm/config.ini`、`deploy/zlm/start.sh` | ZLMediaKit 覆盖配置（secret、hook 关闭、RTP 单端口与端口段）；启动时替换占位符 |
| 新增 | `deploy/observability/otel-collector/config.yaml` | OTLP + filelog（只采集本项目容器，解析 slog JSON 与 trace_id）、尾部采样、导出到 Tempo / Loki / Prometheus |
| 新增 | `deploy/observability/prometheus/prometheus.yaml`、`rules/infra.rules.yaml`、`file_sd/iot-services.yaml` | 抓取配置（组件、exporter、file_sd 业务服务）、OTLP 设置、5 条基础告警 |
| 新增 | `deploy/observability/alertmanager/alertmanager.yaml` | 告警邮件发往 Mailpit，info 不通知，critical 抑制同实例 warning |
| 新增 | `deploy/observability/loki/loki.yaml`、`deploy/observability/tempo/tempo.yaml` | Loki（OTLP、structured metadata、保留 7 天）；Tempo（metrics_generator remote_write 到 Prometheus，保留 3 天） |
| 新增 | `deploy/observability/grafana/provisioning/{datasources,dashboards}/*.yaml`、`dashboards/iot-infra.json` | 数据源三向关联（exemplar → Tempo、Loki trace_id → Tempo、Tempo → Loki / Prometheus / serviceMap）；基础设施看板 |
| 新增 | `docs/ops/local-environment.md` | 拓扑（Mermaid）、profile、镜像、端口表、账号表、可观测性接入、NATS 生产 subject 授权方案、`demo` profile 预留、多环境并存、排障、与生产的差异 |
| 新增 | `docs/ops/runbooks/infra/*.md`（5 份） | 每条基础告警一份 runbook（OBS-72） |
| 新增 | `docs/0006-local-compose-stack.md` | 本改动记录 |
| 修改 | `Makefile` | 本地环境目标 `env` / `up` / `up-infra` / `up-obs` / `down` / `ps` / `logs` / `clean-data`（`CONFIRM=1`）/ `smoke` |
| 修改 | `README.md`、`CONTRIBUTING.md` | 命令表更新为可用 |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加条目 |

**新增的第三方镜像**（无新增 Go 依赖；版本均于 2026-11-08 经 Docker Hub / GHCR 查询，取最新稳定版）

| 镜像 | 用途 | 许可证 | 维护状态 |
|---|---|---|---|
| `prometheuscommunity/postgres-exporter:v0.20.1` | PostgreSQL 指标 | Apache-2.0 | prometheus-community 维护，最新发布 2026-07 |
| `oliver006/redis_exporter:v1.97.0-alpine` | Valkey 指标（alpine 变体带 wget 用于 healthcheck） | MIT | 活跃，最新发布 2026-11-04 |
| `natsio/prometheus-nats-exporter:0.20.3` | NATS / JetStream 指标 | Apache-2.0 | NATS 官方，最新发布 2026-10-21 |
| `axllent/mailpit:v1.33.1` | 告警邮件接收 | MIT | 活跃，最新发布 2026-11-07 |
| `ghcr.io/open-telemetry/opentelemetry-collector-contrib/telemetrygen:v0.165.0` | 冒烟测试发送 trace / log，与 Collector 同版本 | Apache-2.0 | OpenTelemetry 官方 |
| `natsio/nats-box:0.20.2` | NATS CLI（tools profile、smoke） | Apache-2.0 | NATS 官方，最新发布 2026-11-03 |
| `amazon/aws-cli:2.39.6` | 建桶（s3-init）与 S3 冒烟检查 | Apache-2.0 | AWS 官方，最新发布 2026-11-06 |
| `busybox:1.38.0-musl` | 静态 busybox，叠加到无 shell 镜像中做 healthcheck；只在本地构建，不分发 | GPL-2.0（独立可执行文件，不与平台代码链接） | Docker 官方镜像 |

已在 ADR-0005、ADR-0011 中登记的 AGPL 组件（TDengine、Grafana、Loki、Tempo）均以独立服务、不修改源码的方式使用。

### 2.2 与计划的偏差

1. **NATS 使用 `nats:2.15.2-alpine`**（规格为 `nats:2.15.2`）：默认镜像基于 scratch，没有可用于 healthcheck 的命令；alpine 变体是同一版本的服务端。
2. **`make up` 分两步执行**：`docker compose up --wait` 会把已退出的一次性容器视为失败（实测 `tdengine-init exited (0)` 导致 `make up` 失败），因此先对常驻服务 `up -d --wait`，再用 `run --rm` 逐个执行初始化服务（`COMPOSE_INIT_SERVICES`），任一失败即中止。
3. **本地账号口令按类共用**：PostgreSQL 同类账号（如全部 `_app`）、NATS 全部服务用户各共用一个口令，避免 `.env` 出现上百个变量；生产每个账号独立口令（文档第 6、12 节已注明）。
4. **本地 NATS 授权较粗**：服务用户只禁止删除、清空 stream，其余放行；按 subject 的最小授权方案写入文档第 8 节，待各服务的 subject 与 durable 落地后在生产配置中实施。
5. **Valkey 额外增加 `reader`、`monitor` 用户**：设计 §5.5 要求其他服务只读访问会话与最新值，exporter 需要独立的最小权限账号。
6. **TDengine 关闭 taosKeeper、taos-explorer、taosX**，指标改为抓取 taosAdapter 的 `/metrics`；tdengine-init 只建账号不授权（库由 data 服务的 schema 管理器创建）。
7. **ZLMediaKit 默认宿主端口**：HTTP 用 8080、RTSP 用 8554（避免 80 / 554 特权端口）；RTP 端口要求宿主与容器一致，因此两个 RTP 变量同时作用于映射和配置。
8. **`.env.example` 放在 `deploy/compose/`**（与 compose 文件同目录），新增 `make env` 目标负责生成并检查缺失变量。
9. **冒烟项多于规格**：额外验证了 RLS 实际隔离、ACL 负向用例、NATS 去重与服务用户不能删流、S3 业务身份不能建桶、ZLM secret、Prometheus 目标全部 up 与规则加载、容器日志 filelog 链路、Tempo span-metrics、Alertmanager → Mailpit。
10. **新增 5 份基础设施告警 runbook**：计划中已列入范围，OBS-72 要求每条告警都有 runbook。
11. **审查后修正**（同一提交内 amend）：
    - PostgreSQL 服务账号补齐 PG-42 账号级超时（app 5s/2s/30s、ro 30s/2s/30s、platform 60s/5s/60s、migrator 15min/5s/60s），本地与生产的锁等待、长事务超时行为一致；冒烟增加 `rolconfig` 与实际会话值校验。
    - Valkey ACL 的 key 模式不约束遍历类命令：业务用户（含 reader）一律禁止 `KEYS`、`SCAN`、`RANDOMKEY`，reader 额外去掉 `@dangerous`；冒烟增加 6 个反向用例。
    - 无认证端口（SeaweedFS master / filer、NATS 监控、OTLP、Prometheus、Alertmanager、Loki、Tempo、Mailpit）固定绑定 `127.0.0.1`，不随 `IOT_BIND_ADDR=0.0.0.0` 对局域网开放（filer 可绕过 S3 身份读写全部 bucket）；审查只指出 SeaweedFS，其余同类端口一并处理。冒烟增加端口绑定检查，文档端口表增加「绑定」列。
    - 文档第 8 节 NATS 生产授权方案：去掉 `<svc>-*` 这类不生效的 token 内通配，改为逐个列出具体 durable；通用授权补充 MQ-50 所需的 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<durable>` 订阅与 `$JS.API.STREAM.MSG.GET.<stream>`（`allow_direct` 时 `$JS.API.DIRECT.GET.<stream>`）发布权限，processor 示例同步更新。

### 2.3 验证结果

在本 worktree 中使用独立项目名与端口（`.env` 中 `COMPOSE_PROJECT_NAME=iot-lcs`，全部宿主端口改为 2xxxx / 4xxxx 段），避免与其他任务冲突：

| 命令 | 结果 |
|---|---|
| `make clean-data` | 未带 `CONFIRM=1` 时拒绝执行并提示 |
| `make down && make up-infra && make up-obs` | 分 profile 启动成功，16 个常驻服务全部 healthy，两个初始化服务成功执行 |
| `make clean-data CONFIRM=1 && make up` | 空数据卷全新启动，57 秒内 16 个常驻服务全部 healthy，s3-init 建 7 个 bucket、tdengine-init 建 2 个账号 |
| `make smoke` | **21 项全部通过**，耗时约 75 秒（见下表；审查修正后重新执行 `make clean-data CONFIRM=1 && make up && make smoke`） |
| Prometheus `/api/v1/alerts`、`/api/v1/rules` | 无告警触发，5 条规则 `health=ok` |
| `docker stats` | 16 个常驻容器空载内存合计约 1.4GB |
| shellcheck（`koalaman/shellcheck:stable` 容器） | 7 个脚本无告警 |
| `docker run otel/opentelemetry-collector-contrib:0.165.0 validate` | Collector 配置校验通过 |
| `make docs-lint` | markdownlint 0 issues；Mermaid 渲染通过；改动记录命名检查通过 |
| `make secrets` | no leaks found |
| `make ci` | 全部通过（lint、docs-lint、`-race` 测试、覆盖率门禁、gitleaks） |
| `docker compose exec postgres /docker-entrypoint-initdb.d/10-iot-databases.sh` | 在已初始化的库上重复执行成功（幂等） |
| `IOT_BIND_ADDR=0.0.0.0 docker compose ... config` | 无认证端口（如 filer 8888）的 `host_ip` 仍为 `127.0.0.1` |
| 手工 `valkey-cli --user connector SCAN 0 MATCH *`、`--user reader KEYS *` | 均返回 `NOPERM` |
| `make clean-data CONFIRM=1` | 验证结束后删除本任务的容器、网络与数据卷，释放端口 |

`make smoke` 检查项：

| 分组 | 检查项 |
|---|---|
| 容器 | 全部服务 healthy，初始化容器成功退出；11 个无认证端口只绑定 `127.0.0.1` |
| PostgreSQL | 14 个库可用 migrator / app 账号连接；56 个服务账号的 PG-42 超时与建议值一致、device_app 会话实际生效；app 非 owner，RLS 隔离生效（跨租户写入被拒、租户 B 读不到租户 A、未设置租户时报错、app 不能建表） |
| Valkey | ACL 用户按 key 前缀授权（16 个正负用例，含 `KEYS` / `SCAN` / `RANDOMKEY` 被拒） |
| NATS | JetStream 可用、Nats-Msg-Id 去重、服务用户可发布读取但不能删流、SYS 账号可查询服务端 |
| TDengine | REST 可用，`iot_writer` / `iot_reader` 可登录 |
| S3 | 7 个 bucket 齐全；`iot-app` 可读写删对象、不能建桶 |
| ZLMediaKit | 正确 secret 返回 code 0，错误 secret 返回 -100 |
| 可观测性 | Prometheus 全部抓取目标 up；基础告警规则已加载；Grafana 数据源 health（Prometheus、Loki、Tempo）与 Alertmanager 代理正常；看板 `iot-infra` 已加载；telemetrygen 的追踪在 Tempo 可查；telemetrygen 的日志在 Loki 按 trace_id 可查；容器 stdout 的 slog JSON 经 filelog 采集并可按 trace_id 查询；Tempo span-metrics 写入 Prometheus；Alertmanager 告警邮件送达 Mailpit |

### 2.4 遗留问题与后续事项

1. **demo profile**：业务服务、迁移一次性服务与模拟器随任务 G 及各服务落地，约定见 `docs/ops/local-environment.md` 第 9 节。
2. **exemplar → Tempo → Loki 的端到端跳转**需要真实服务验证（P0 示例服务，任务 G / 技术验证①）。
3. **NATS stream 定义**（`deploy/nats/` 中的 stream 清单）与 iotctl 的创建逻辑由任务 D / G 完成；生产 subject 授权需在 subject 与 durable 落地后生成配置。
4. **新的 Valkey key 前缀**（apigw 会话吊销 / 限流 / 幂等、`pkg/cache`、inbox、nonce）需先登记设计文档 §5.5，再增加 ACL 用户。
5. **TDengine 库级授权**随 data 服务 schema 管理器或 iotctl 的建库流程实现。
6. **许可证清单**（`docs/security/`）尚未建立，届时登记 TDengine、Grafana、Loki、Tempo 等 AGPL 组件与 busybox。
7. CI 中运行 compose 冒烟（如夜间任务）可在任务 F 的流水线中考虑。
