# 0256 P3 运行单元与部署隔离

| 项目 | 内容 |
|---|---|
| 编号 | 0256 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/p3-operations.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付服务构建、独立账号、存储初始化、本地 Compose 和 Helm 部署。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：服务构建、独立账号、存储初始化、本地 Compose 和 Helm 部署，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/p3-operations.md)与[共享契约](design/p3-contracts.md)落实新增服务与既有依赖的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增服务与既有依赖 |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | 部署配置、密钥引用和权限策略，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 随 P3 部署统一核对所需依赖和角色 |

### 1.5 风险与回滚

重点检查部署配置、密钥引用和权限策略的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对服务构建、独立账号、存储初始化、本地 Compose 和 Helm 部署，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `deploy/compose/{init-p3.sh,check-ports.sh,local-ingress.conf}`、`deploy/nats/render-p3.sh`、`configs/data-recovery.yaml` | 本地材料初始化、端口核对、HTTPS 同源入口、来源代授权渲染和离线恢复配置 |
| 新增 | `deploy/helm/starling/templates/{_p3,_cidr}.tpl` | 规则、转发、告警和通知单元，出口地址校验 |
| 新增 | `scripts/p3-env-test.sh`、`test/helm/{p3,recovery}_test.go`、`test/chaos/natscluster/*_integration_test.go`、`test/internal/p3check/` | 材料升级、渲染、真实账号权限和消费者清单的核对 |
| 修改 | `deploy/{compose,docker,helm/starling,nats,seaweedfs,valkey}`、`configs/iotctl/dev.yaml` | 接入六个 P3 运行单元、迁移与分区作业，分离各服务的存储、缓存和总线权限，设置退出宽限与容量 |
| 修改 | `Makefile`、`scripts/{ci-e2e,ci-e2e-test}.sh`、`.github/workflows/p1-e2e.yml` | 增加分区维护与观测核对目标，全栈验收纳入 P3 并放宽时限 |
| 新增 / 修改 | `test/e2e/run.sh`、`scripts/check-e2e-results.sh` | 全栈验收入口，来源截断注入最后单独执行，清单与结果逐项一致 |
| 修改 | `test/helm`、`test/load/pipeline`、`test/go.{mod,sum}` | 校验各环境配置与权限边界，回放工具识别新增消费者 |
| 修改 | `docs/ops/{local-environment,p1-e2e}.md`、`deploy/helm/starling/README.md` | 说明启动、升级、放量开关、退出时限和恢复授权 |
| 删除 | 无 | 保留 P2 服务与端口 |

### 2.2 与计划的偏差

- 签票与订阅要求同源 HTTPS，本地增加 nginx 1.31.11-alpine（BSD-2-Clause）反向代理，仅用于开发环境。
- 内部与外部放量名单在预发布和生产默认为空，并拒绝通配。只有本地示例开放内部动作和指定的种子租户。
- 增加离线恢复专用的只读账号，常驻进程和 Helm 发布均不持有其凭据。
- 原退出宽限可能短于请求和归档的收尾时间，各单元改为按各自时限设置容器宽限。

### 2.3 验证结果

- 在 test 执行 `go test -race -tags helm -count=1 ./helm` 与 `go test -race -tags integration -count=1 ./chaos/natscluster ./internal/p3check` 通过。前者装载开发、预发布和生产的渲染结果，后者用三节点 NATS 核对各账号的允许与拒绝操作。
- `helm lint --strict deploy/helm/starling`、`scripts/{p3-env-test,mqtt-env-test,ci-e2e-test}.sh`、`actionlint` 和 `hadolint` 通过。
- 在独立全栈上执行 `make smoke`，逐账号核对 PostgreSQL、Valkey、NATS 和对象存储的实际权限，越权请求均被拒绝。
- `make ci BASE=main` 通过。独立全栈的启动、重启和升级结果记入 0258。

### 2.4 遗留问题与后续事项

未在真实集群验证网络策略、证书签发和滚动发布。容量参数来自设计估算，未做压测。
