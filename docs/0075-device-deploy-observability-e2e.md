# 0075 device 接入本地全栈、产品删除计数、可观测性与端到端验收（T8）

| 项目 | 内容 |
|---|---|
| 编号 | 0075 |
| 日期 | 2026-12-16 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §2、§10、§15、§17～19（T8，原预留 0070）、[product 设计](design/product.md) P-N-1、[0055](0055-product-deploy-observability-e2e.md)、0063～0069 |

## 一、计划

### 1.1 背景与目标

device 已具备设备、分组、导入导出与内部接口，网关已登记路由。本地全栈仍缺少 device，product 删除前的计数固定为零。本次在同一次发布中接通两端，验收设备创建、导入、权限边界与运维链路。

### 1.2 范围

- 完成 T8 的 Compose、迁移、NATS、对象存储、iotctl、演示种子、product 调用、观测资产、运维文档与测试。
- 沿用现有 API、事件与数据模型。PKI、实际设备连接、P5 压测与统一 Helm Chart 保持设计中的阶段安排。

### 1.3 方案要点

- 由 iotctl 预建 TASKS 和各分区 EVENTS 并核查配置。按服务拆分凭据，限制 NATS 发布、消费与 S3 桶访问。先迁移、启动 device，再启动 product 与 apigw。
- product 使用独立受众的服务令牌调用 CountProductDevices，清除入站凭据，计数失败时拒绝继续删除。
- 为外部与内部接口定义可用性 SLO，为内部点查询定义延迟 SLO。补齐指标、看板、告警规则、规则测试与处置手册。
- 用真实中间件验证事件处理与导入导出，再通过网关 REST 与内部 gRPC 验证主流程及越权拒绝。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device、product、apigw 启动依赖、iotctl |
| API / proto | 沿用 0057 的契约 |
| 数据库 / 迁移 | 使用 T1 已有迁移，serve 不挂载迁移口令 |
| 事件契约 | 沿用既有 subject 与载荷，补流和授权 |
| 配置 / 部署 | Compose、密钥、NATS、SeaweedFS、Prometheus、Grafana、Sloth、演示环境 |

### 1.5 风险与回滚

- 服务间相互调用不得形成启动依赖环。设备服务不可用时产品删除应失败，不能退回恒零计数。
- 保留已有环境数据，在隔离的项目中验证全新部署。禁止提交本地配置、凭据和二进制。
- 回滚应用时保留迁移与消息数据。有设备的环境禁止回滚至缺少真实设备计数的 product 版本。

### 1.6 验证方式

- 配置静态检查、Go 单测与装配集成测试，覆盖 product 的真实调用身份、非零计数与不可达。
- 全新及重复启动，执行 make up、make seed、make smoke、make e2e、make verify-obs。核对流、NATS 权限日志、S3 隔离、抓取目标和看板查询。
- 用 promtool 校验规则和测试，执行 make test-integration、make ci，检查变更行覆盖率、暂存区和改动记录。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0075-device-deploy-observability-e2e.md` | 本记录 |
| 新增 | `deploy/compose/{seed-common,seed-device}.sh` | 共用登录、脱敏错误与设备种子 |
| 新增 | `services/product/internal/data/device_counter_test.go` | 计数调用、超时、无效响应与故障 |
| 新增 | `test/e2e/device_test.go`、`test/integration/device/{main,env,scenario}_integration_test.go` | 网关、内部身份与真实依赖场景 |
| 新增 | `deploy/observability/grafana/dashboards/iot-device.json`、`deploy/observability/slo/device.yaml`、`deploy/observability/prometheus/rules/{device.rules.yaml,tests/device.rules.test.yaml}` | 看板、SLO、规则和测试 |
| 新增 | `docs/ops/runbooks/device/README.md`、`docs/ops/runbooks/device/iot-device-*.md`（21 份，清单见[索引](ops/runbooks/device/README.md)） | 路由、排查与补偿边界 |
| 修改 | `Makefile`、`deploy/compose/{docker-compose.yaml,seed-product.sh,smoke.sh}`、`deploy/nats/nats-server.conf`、`deploy/seaweedfs/start.sh`、`deploy/observability/prometheus/prometheus.yaml` | 服务与密钥装配、权限、抓取与冒烟验证 |
| 修改 | `apps/iotctl/internal/{cli/nats.go,cli/nats_test.go,config/config.go,natsinit/natsinit.go,natsinit/natsinit_test.go}`、`configs/iotctl/dev.yaml` | 新增 TASKS、分区 EVENTS 建流与状态核查，补健康检查和迁移清单 |
| 修改 | `configs/product.yaml`、`services/product/conf/{conf,conf_test}.go`、`services/product/internal/{biz/product_ports,data/device_counter,data/product_test}.go` | 真实设备计数替代过渡实现，删除恒零用例 |
| 修改 | `services/product/server/{infra,register_product,register_product_integration_test,server_integration_test}.go` | 独立受众、关闭连接、验签与删除行为 |
| 修改 | `test/{go.mod,go.sum,e2e/doc.go,e2e/product_test.go}` | 注册本地 device 依赖，复用网关客户端和服务令牌 |
| 修改 | `docs/design/{device,product}.md`、`docs/ops/{iotctl,local-environment}.md`、`docs/standards/{messaging-nats,observability}.md` | 实际任务编号、种子、部署和监控口径 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

- T8 原预留 0070。开始时最新记录为 0074，按仓库规则使用 0075。为了移除旧恒零测试并共享登录和鉴权，调整了 product 的测试及端口注释、演示脚本、e2e 助手和 iotctl 配置层。
- 现有 NATS 没有独立的 data-api 用户。本次预留仅供受限重放的身份，`make env` 在忽略目录随机生成口令。在 processor 上线前即禁止共用账号发布状态，避免 P1 存在伪造入口。每个 EVENTS 分区的本地上限设为 512 MiB。
- 首次登录时 Compose DNS 的 gRPC TXT 查询拖过了请求时限。只在本地服务上关闭 TXT 服务配置查询，保留正常的 DNS 名称解析。开发环境沿用已有密钥与数据卷。
- Q14 的明文设备密钥仅在 `DEVICE_SEED_EXPORT=1 make seed` 时写到仓库临时目录，常规种子不留明文。读取突增告警以此前一小时的十分钟均值作基线，无历史样本时使用绝对门槛。
- 测试模块经本地 device 模块引入已有对象存储依赖，未增加新技术选型或新许可证类型。

### 2.3 验证结果

| 验证 | 结果 |
|---|---|
| `make tidy`、product 的 `go test -race -count=1 -tags integration ./conf ./internal/data ./server` | 通过。验签确认主体为 SERVICE(product)，已有设备、不可达和零设备三个结果分别拒绝、拒绝和允许删除 |
| `make test-integration` | 全仓通过，含 device 真实 PG / NATS / SeaweedFS 场景、合成状态、产品删除及导入导出 |
| `make up`、`make seed`、`make smoke`、`make e2e` | 既有环境与新建的 `starling-t8-check` 项目均通过。隔离项目使用 `COMPOSE_ENV=tmp/t8/isolated.env`，修正初次端口冲突后全新及重复启动成功。两台演示设备重复执行不变。显式导出验证 0600 文件、两条结果后立即移除。两套环境各 21 项冒烟通过，覆盖 NATS 允许和拒绝、S3 跨桶拒绝与观测资产加载 |
| `make e2e E2E_FLAGS=-v` | 经网关验证设备 CRUD、启停与重置、分组、同名重建、BOLA、操作者任务隔离、产品删除保护和内部服务权限。千行导入成功 997，重名 2、非法 1，下载明细及导出逐台比对通过 |
| `docker compose … run --rm --no-deps -T nats-init nats status` | DOMAIN、AUDIT、DLQ、TASKS、EVENTS_0 至 EVENTS_7 与 iot_leader 全就绪。两套 NATS 日志排除冒烟负例的 NATS CLI 后，服务连接权限违规均为 0 |
| `make verify-obs`、Grafana / Prometheus HTTP 校验 | 15 项关联检查通过。两套环境的 `up{job="device"}` 均为 1。隔离环境看板与仓库一致，56 条查询均返回样本，productclient 指标可见 |
| `promtool check rules /rules/*.yaml`、`promtool test rules /rules/tests/*.yaml` | Prometheus 3.16.0 下所有规则及五组测试文件通过。device 的 21 条记录规则与 24 条告警规则运行状态均为 ok |
| `make ci` | 通过。lint 零告警，299 个 Mermaid 图通过，脚本检查 17 项通过，竞态单测通过，device biz 94.39%，product biz 95.40%，变更行覆盖率 90.91%（80/88），未发现密钥 |
| `git diff --cached --check`、`scripts/check-change-record.sh --staged`、`gitleaks git --staged --redact --no-banner` | 通过 |

### 2.4 遗留问题与后续事项

- 本项交付 P1 的设备核心。真实接入、processor 状态生产者和 data-api 重放工具按后续服务设计接入。P5 统一 Chart、压测与生产对象生命周期演练继续按 D-N-15、D-N-16、D-N-26 跟踪。
- pki 基础签发和吊销以及 D-N-19 属于下一项 P1 工作。
