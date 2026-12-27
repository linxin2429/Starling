# 0147 分离证书查询和签发可用性

| 项目 | 内容 |
|---|---|
| 编号 | 0147 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/pki.md) PKI-P2-1 至 4、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 PKI-P2-1 至 4 的验收要求，为 P2 核心数据链路交付分离证书查询和签发可用性。

### 1.2 范围

本次涉及 services/pki、签发告警和操作手册 及配套测试。遵循已确定的 P2 范围，跨组件部署验证在联调时执行。

### 1.3 方案要点

将公开链校验和平台池启动检查与签发可用性拆开。每个副本启动立即检查签发材料，30 秒复核，5 秒时限，指标和告警逐副本输出。核对 connector 内部授权，使用隔离数据库演练幂等补写吊销及提升 CRL 编号。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | services/pki、签发告警和操作手册 |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 按 PKI-P2-1 至 4 对应设计实施，独立核对升级兼容性 |

### 1.5 风险与回滚

签发异常不再摘除副本，必须同时交付 `iot_pki_signer_ready` 与告警。回退应用前先确认 KMS 可用，保留原始吊销记录和已递增的编号。生产数据恢复仅由授权 DBA 按手册执行。

### 1.6 验证方式

就绪、签发失败与恢复、权限和告警规则测试。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0147-pki-signing-health.md` | 本记录 |
| 新增 | `services/pki/server/{components_test.go,signing_integration_test.go}` | 签发检查周期、超时、状态切换、停机取消、重启与授权矩阵 |
| 新增 | `docs/ops/runbooks/pki/{iot-pki-signer-unavailable,pki-data-rollback}.md` | 签发材料排障、吊销记录与 CRL 编号恢复 |
| 修改 | `services/pki/internal/data/{ca,metrics}.go` | 单独校验公开链，解封错误脱敏，注册逐副本签发指标 |
| 修改 | `services/pki/server/{components,infra,server,wire}.go` | 平台池只参与启动检查，运行时按 30 秒周期检查签发，5 秒超时 |
| 修改 | `services/pki/server/{server,storage}_integration_test.go` | 复用服务装配，IAM 与 device 替身接受平台默认空闲探活，演练数据回退后两次恢复 |
| 修改 | `deploy/observability/prometheus/rules/{pki.rules.yaml,tests/pki.rules.test.yaml}`、`deploy/observability/grafana/dashboards/iot-pki.json` | 签发材料告警、规则测试与分实例看板 |
| 修改 | `docs/ops/runbooks/pki/{README,iot-pki-crl-signing-failures}.md` | 发布时切换监控口径，区分调用方超时与签发失败 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

无功能偏差。KMS 故障用例独立成文件，在实际存储与 gRPC 装配中只切换 KMS 的解封失败。PKI-P2-3 复用已有 connector 公钥及方法授权。长测中仅用于准备数据的 IAM 与 device 替身在空闲 90 秒后拒绝默认探活，因此对齐了替身与 `pkg/grpcx` 的探活约束。没有新增依赖、数据库迁移或契约变更。

### 2.3 验证结果

- 在以 P1 为基线、仅更新本任务代码的隔离副本的 `services/pki` 执行 `golangci-lint run --allow-parallel-runners ./...`，零告警。`go test -race -count=1 -shuffle=on -covermode=atomic -coverprofile="$TMPDIR/pki-unit.out" ./...` 通过，biz 覆盖 93.3%。
- 同目录 `go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/pki-it.out" ./...` 通过。实测 KMS 中断可重启，平台池耗尽仍可查询绑定，签发和 CRL 返回不可用，解封恢复后下个检查周期指标回到 1。错误平台口令、过期或缺失的签发链阻止预发布环境启动，运行中 CA 过期和业务池关闭时就绪返回 503。
- 核对 `configs/pki.yaml`、Compose 与 Helm 的 connector 公钥声明。两项内部 RPC 均允许 connector，拒绝 apigw 并计数。隔离 PostgreSQL 上按手册签发三张、吊销一张后回退，再两次执行恢复语句，核对绑定、权威吊销时间、CRL 号和序列号。
- `docker run --rm --network none --cpus=1 -v "$PWD/deploy/observability/prometheus:/etc/prometheus:ro" --entrypoint /bin/promtool prom/prometheus:v3.16.0 test rules /etc/prometheus/rules/tests/pki.rules.test.yaml` 通过，覆盖单副本连续故障、短时故障与恢复。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

`/readyz` 不再反映 KMS 状态，外部签发监控改用 `iot_pki_signer_ready`。观测规范汇总见 0164。PKI-P2-5 容量测试与 PKI-P2-6 端到端吊销验证分别在 0166、0165 记录。
