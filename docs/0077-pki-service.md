# 0077 P1 PKI 服务与 CA 导入

| 项目 | 内容 |
|---|---|
| 编号 | 0077 |
| 日期 | 2026-12-16 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [PKI 设计](design/pki.md)、[0076](0076-pki-design-and-contracts.md)、[ADR-0039](adr/0039-pki-device-certificate-binding.md)、[P0 交接](0021-p0-completion-handoff.md) L-25 |

## 一、计划

### 1.1 背景与目标

将 0076 的契约实现为可独立迁移、导入 CA 并提供服务的 Go 模块。复用 iotctl 已有密封格式、device 身份核实与 iam 授权，在真实 PostgreSQL 和 NATS 上验证持久化、权限、审计与事件。

### 1.2 范围

- 实现 CA 导入、签发、一次性代生成、查询、吊销、绑定核验、CRL、有效期统计、审计、选主、配置和测试。
- 网关、目录登记、Compose 编排、监控部署与对外 e2e 由后续记录交付。连接认证与在线轮换分别属于 P2 和 P4。

### 1.3 方案要点

- 在服务边界使用共享拦截器。业务端口隔离 PostgreSQL、密钥、设备身份、X.509 与消息实现。设备解析显式使用 pki 服务身份和原申请者的范围，绑定不可变 ID。
- 验证离线清单和链、密封中间 CA 密钥与 DEK，保留历史签发者。以平台专用角色获取最小投影，串行签名完整 CRL 并记录审计。
- 强制 RLS，变更、审计、通知和请求去重同一事务。证书私钥只随首次代生成成功返回。严格解析 CSR 并重建受限证书模板。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 `services/pki`，使用 iam 和 device 既有接口 |
| API / proto | 实现 0076 的七个方法 |
| 数据库 / 迁移 | 新增 CA、设备证书、请求去重和共享 outbox，分离业务、平台与迁移角色 |
| 事件契约 | 发布证书吊销和审计，消费授权广播 |
| 配置 / 部署 | 服务配置、工作区和运行入口，本次不改默认全栈 |

### 1.5 风险与回滚

重点验证同名重建、租户和范围越权、密封包混用、重复提交、并发吊销、CRL 截断和代生成泄漏。回滚先停止新增签发，保留密封 CA、证书、吊销状态和已递增的 CRL 编号。生产迁移仅前滚。

### 1.6 验证方式

执行 `make tidy`、模块竞态单测、模糊测试、真实依赖集成测试、模块独立构建、`make ci`、暂存改动记录与密钥检查。验证证书与 CRL 签名、角色最小权限和事务失败路径。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0077-pki-service.md`、`configs/pki.yaml`、`services/pki/go.{mod,sum}`、`services/pki/cmd/pki/main.go`、`services/pki/conf/{conf,conf_test}.go` | 计划、命令、独立模块和分角色配置 |
| 新增 | `services/pki/internal/biz/{errors,ports,issue,query,issue_test,query_test}.go`、`mock/mock_ports.go` | 授权范围、去重和事务、签发与查询用例、生成 mock 与竞态单测 |
| 新增 | `services/pki/internal/data/{bundle,ca,crl,device,journal,metrics,sign,store,bundle_test,sign_test}.go`、`migrations/{20261216145700_create_pki.sql,migrations.go}` | 密封包、X.509、受限平台操作、签发与状态、审计、事件、监控、迁移、单测及 fuzz |
| 新增 | `services/pki/internal/service/{certificates,internal,certificates_test}.go` | 五个管理 RPC、两个内部 RPC、错误国际化和契约测试 |
| 新增 | `services/pki/server/{server,infra,wire,components,authorizer,tracing,migrate,import}.go`、`{server,certificates,storage}_integration_test.go` | 手动装配、选主、追踪、控制面和真实依赖集成测试 |
| 修改 | `go.work`、`docs/design/pki.md`、`docs/standards/database-postgresql.md` | 注册工作区、导入账号、运行参数、密钥重包裹和容量说明 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

- 按 PG-03 将一次性导入与迁移进一步分离，增加 `pki_importer`。复用 `services/*` 依赖矩阵，不修改已允许该目录的通用架构规则。使用仓库已有依赖和许可证，不引入新的第三方库。
- 为防 KEK 退役误伤旧证书，导入时同步验证并刷新历史 CA 的 wrapped DEK。CRL 解封在取得行锁前，签名、递增编号和审计在同一事务。运维密钥仍由 iotctl 管理。
- 数据层的集成测试由 `server` 发起，经 gRPC、受限角色和管理员只读断言检查实际持久化结果。事务失败测试在隔离容器中短暂撤销 outbox 写权限，随后恢复。IAM 与 device 在本次测试中用核对令牌签发者、受众和范围的 gRPC 替身，真实服务联调归发布任务。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `make tidy`、`make generate`、`git diff --exit-code` | 通过。重复生成无差异，103 个错误原因全局唯一 |
| 在 `services/pki` 执行 `GOWORK=off go build ./...`、`golangci-lint run ./...` | 独立构建成功，零告警 |
| `go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile=../../.cache/cover-integration/services_pki.out ./...` | PostgreSQL 17、NATS、实际 iotctl 文件交接、三代 CA、KEK v1 退役、历史 CRL、权限和隔离验证通过。模块合并语句覆盖率 88.0% |
| `go test -run '^$' -fuzz '^FuzzCSR$' -fuzztime=25s -parallel=6 ./internal/data` | 644486 次执行通过。拒绝重复 CN、签名篡改、非允许密钥、重叠 PEM，忽略 CA 与 SAN 扩展 |
| `TestPKIIntegration` | 八路代生成只交付一次私钥，八路吊销仅一条审计和一条通知，六份并发 CRL 编号连续。验证事件载荷、审计不含私钥、主库立即失效、同名重建与跨租户拒绝、启动异常清理 |
| `make cover-diff`、`git diff --cached --check`、`scripts/check-change-record.sh --staged`、`gitleaks git --staged --redact --no-banner` | 通过 |
| `make ci` | 通过。305 张 Mermaid 图、全仓竞态单测及密钥扫描通过，PKI 变更行覆盖率 82.82%（1509/1822） |

### 2.4 遗留问题与后续事项

下一项登记 apigw 与 IAM 目录。部署时先准备专用导入账号，再迁移、导入、启动、验证观测与真实 REST 场景。离线运维需在退役 KEK 前确认数据库及备份恢复路径。P2 负责真实连接校验和断线时限，在线轮换和租户 CA 归 P4。
