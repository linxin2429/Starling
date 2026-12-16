# 0081 完成 P1 设备证书的全栈部署、观测与端到端验收

| 项目 | 内容 |
|---|---|
| 编号 | 0081 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [PKI 设计](design/pki.md) §§13–15、[device D-N-19](design/device.md)、[0077](0077-pki-service.md)、[0078](0078-pki-apigw-iam-catalog.md)、[0080](0080-iotctl-pg-init.md) |

## 一、计划

### 1.1 背景与目标

让全栈可从空卷或保留数据的环境启动 PKI，验证签发前的设备身份与授权、设备 ID 绑定、私钥单次交付、吊销与 CRL。交付可复核的部署、监控、告警与处置流程。

### 1.2 范围

- 交付本地开发用的随机密钥、CA、最小授权与一次性作业，接入 apigw 和 Compose 全链路，补充 smoke、e2e、看板、SLO、告警测试与逐条 runbook。
- 沿用已冻结的契约。连接建立时的实际 TLS 握手和断线处置由 P2 connector 承担。租户自有 CA、JITP 及轮换流程按 P4 安排，生产 Chart 与压测按 P5 安排。

### 1.3 方案要点

1. 在受限本地目录保留 KEK 和开发 CA。导入作业只读声明过的文件。公开根证书可以进入密封包，根私钥始终留在宿主机。显式区分管理、迁移、导入、业务和平台账号。
2. 在 IAM 与设备服务已信任的服务身份下启动 pki。专用 NATS 凭据仅允许写入本服务的业务和审计主题、维护两把租约和订阅权限广播。apigw 等待 pki 健康。
3. 用 REST 测试签发、代生成、鉴权与吊销。经受限的内部客户端验证绑定与 CRL，对照同名重建设备的 ID。验证实际采集数据、告警触发和查询。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | pki、apigw、iam、device、iotctl、test/e2e |
| API / proto | 复用 P1 REST、内部 gRPC 和已有权限 |
| 数据库 / 迁移 | 使用 0080 准备 pki_importer，执行已交付的迁移 |
| 事件契约 | 原有 DOMAIN、AUDIT 及 IAM 权限广播 |
| 配置 / 部署 | Compose、NATS、Prometheus、Grafana、SLO、运维手册 |

### 1.5 风险与回滚

新增密钥不得写入版本库或日志。私钥文件缺失或不完整时停止引导，不覆盖旧数据。先停用网关的证书入口，再停 pki，保留数据库、密封材料与已有吊销结果。不得通过恢复旧快照回退 CRL。

### 1.6 验证方式

验证初始化复跑、缺失材料、凭据隔离和 NATS 负授权。分别在已有卷与独立空卷运行全栈，重复 seed，执行 smoke、e2e 和观测关联验证。用 promtool、Prometheus 与 Grafana 检查告警、SLO 和面板，执行变更行覆盖率与 make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0081-pki-deploy-observability-e2e.md` | 本记录 |
| 新增 | `deploy/compose/init-pki.sh`、`scripts/pki-env-test.sh` | 独立凭据、KEK、CA 和密封包投影的准备与自测 |
| 新增 | `test/e2e/pki_test.go` | 真实北向请求、受限服务身份、独立信任根、吊销事件和 CRL 验证 |
| 新增 | `deploy/observability/{grafana/dashboards/iot-pki.json,slo/pki.yaml,prometheus/rules/pki.rules.yaml,prometheus/rules/tests/pki.rules.test.yaml}` | 39 条面板查询、2 项 SLO、14 条记录规则和 14 条告警规则含测试 |
| 新增 | `docs/ops/runbooks/pki/README.md` 与其中列出的 11 个 `iot-pki-*.md` | 逐告警排查、处置和回滚 |
| 修改 | `Makefile`、`configs/pki.yaml`、`deploy/compose/{.env.example,docker-compose.yaml,smoke.sh}` | 分库授权、迁移、导入、服务与网关启动顺序，PKI 内部端口与健康验证 |
| 修改 | `deploy/nats/nats-server.conf`、`deploy/observability/prometheus/prometheus.yaml` | 独立授权、两把租约、目标发现 |
| 修改 | `docs/design/{device,pki}.md`、`docs/ops/{iotctl,local-environment}.md`、`docs/standards/messaging-nats.md` | D-N-19、部署图、凭据与授权 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

未引入依赖。核对发现 iam 和 device 已挂载 pkidev1 公钥，保留该配置。部署补齐签发方私钥并逐进程核实实际挂载。按 90 天的默认有效期，在 CA 余量不足 120 天时预警、低于 90 天时升级。巡检指标仅采用当前当选实例。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `scripts/pki-env-test.sh`、`make env`、`docker compose config --quiet` 及 `docker inspect` 核对挂载 | 通过。密钥文件缺失、根私钥混入导入目录时拒绝。重跑文件摘要不变。运行中服务无管理、迁移和导入口令，无根私钥 |
| `make up`、`make seed`、`make smoke`、`make e2e E2E_FLAGS=-v`、`make verify-obs` | 现有卷和独立空卷（指定独立 `COMPOSE_ENV`）均通过。两套环境各 22 个容器 healthy、8 个作业成功退出。空卷 seed 两次，原卷复用原演示数据。每套 21 项冒烟、7 组 e2e、15 项关联验证通过 |
| `make e2e E2E_FLAGS='-run ^TestPKIOverGateway -v'`、`cd test && golangci-lint run --build-tags e2e ./e2e/...` | 通过。按租户和数据范围拒绝、无效 CSR、停用设备、私钥两层防重放、同名重建保持原设备 ID、吊销后实时失效、NATS 真实事件和已验签 CRL 通过 |
| Grafana / Prometheus / Tempo / Loki HTTP 核验 | 两套环境 28 条规则均为 ok、看板 39 条查询均返回样本。11 份手册与 2 份 SLO 的 29 条表达式可执行。5 个签发请求 exemplar 对应的追踪均含 apigw、pki、device，用请求拒绝场景核实同一 trace_id 的三方日志，抽检未见私钥或证书正文 |
| `make cover-diff`、暂存区 `gitleaks git --staged --redact` | 无非测试 Go 语句行改动，扫描通过 |
| `promtool check rules /rules/*.yaml`、`promtool test rules /rules/tests/*.yaml` | Prometheus 3.16.0 的 6 组文件全部通过。验证快慢窗口、业务拒绝排除、主从交接、无流量与恢复 |
| `make ci` | 通过。全仓 lint、264 份 Markdown、306 张 Mermaid、竞态单测、脚本与覆盖率门禁、密钥扫描全部通过。 |

### 2.4 遗留问题与后续事项

本地验证采用开发 CA。P2 的实际连接认证需对照不可变设备 ID 并复核吊销，P4 处理 JITP、租户 CA 与在线轮换。生产部署、压测与故障演练按 P5 执行。ADR-0039 的接受状态由所有者和架构组决定。
