# 0090 补齐证书管理权限矩阵、跨租户校验与威胁模型

| 项目 | 内容 |
|---|---|
| 编号 | 0090 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [TEST-48](standards/testing.md)、[服务完成标准 §5](standards/definition-of-done.md)、[PKI 设计](design/pki.md) |

## 一、计划

### 1.1 背景与目标

核对五个证书资源 RPC 的授权边界，防止缺权或跨租户请求泄露资源。补齐 PKI 对拒绝服务、抵赖等风险的处置说明。

### 1.2 范围

针对 P1 对外 PKI 方法的 gRPC 权限矩阵和北向 e2e，补充 STRIDE 与证据。仅在发现偏差时修复现有实现，不调整 API。

### 1.3 方案要点

对照冻结的 proto 校验覆盖范围。分角色断言缺权拒绝，有权但跨租户或跨数据范围时隐藏对象，列表不返回不可见记录。覆盖有效 CSR 的越权签发和拒绝后的状态不变。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | pki 与验收用例 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

测试固定使用合成材料，清理自建数据。回退测试和文档不影响在线数据。

### 1.6 验证方式

真实数据库与受限身份，执行 -race 单测、集成、独立全栈证书 e2e 和 make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0090-pki-authorization-matrix.md` | 本记录 |
| 新增 | `services/pki/server/authorization_integration_test.go` | 从五个对外方法的 proto 授权声明生成负向用例，检查 gRPC 错误、响应可见性和拒绝后的持久化状态 |
| 修改 | `services/pki/server/server_integration_test.go` | IAM 替身按四个单权限角色授予，设备替身按创建者约束 SELF |
| 修改 | `services/pki/server/certificates_integration_test.go` | 在真实数据库和 NATS 套件中接入权限矩阵，复用合法 CSR 构造并合并原有单点检查 |
| 修改 | `test/e2e/pki_test.go` | 对照设备只读用户、受限证书管理员和其他租户，验证五种操作的 HTTP 状态、错误原因、列表、证书和绑定 |
| 修改 | `docs/design/pki.md` | 补全 STRIDE、按请求与主体区分的拒绝语义及验证入口 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

未发现实现偏差。额外验证匿名、服务、应用角色与令牌范围、平台代理签发限制。越权请求均使用合法参数，拒绝后对照证书、幂等记录、证书审计和吊销事件的数量，并复核原证书内容。

### 2.3 验证结果

- `go test -race -count=1 -run '^TestPKI' ./api` 通过，授权、审计和私钥敏感性契约未变。
- `go test -race -tags integration -shuffle=on -count=1 ./services/pki/...` 通过。使用 testcontainers 运行 PostgreSQL 和 NATS、以受限数据库角色运行服务。IAM 与设备服务使用进程内 gRPC 替身。
- 主工作区使用独立 Compose 项目，通过 `make e2e COMPOSE_ENV=tmp/p1/isolated.env E2E_FLAGS="-overlay=$PWD/tmp/p1/overlay90.json -run ^TestPKIOverGateway -v -p 1 -timeout 15m"` 叠加本次 `test/e2e/pki_test.go`。Get、List、Issue、Generate、Revoke、吊销后 CRL 和同名重建均通过，共 3.27 秒。
- `make ci BASE=435472f` 通过。全仓 lint、306 张 Mermaid 图、竞态单测、脚本测试、覆盖率门禁与密钥扫描均通过。PKI 业务层覆盖率 93.27%。改动只涉及测试和文档，变更行门禁无可统计语句。

合入主干时保留 0088 的 Helm 配置说明。再次执行 `go test -race -count=1 -run ^TestPKI ./api`、pki 模块 `go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverpkg=./... ./...` 和 `make ci`，全部通过。通过隔离全栈的 `make e2e` 运行实际合入的测试，两个包、7 个顶层用例、含子用例共 81 项均通过，清单检查零跳过。

### 2.4 遗留问题与后续事项

本次范围内无遗留。新增对外证书 RPC 必须同步提供可执行请求，方法集合与矩阵不符时集成测试失败。
