# 0078 登记 PKI 北向路由与证书权限

| 项目 | 内容 |
|---|---|
| 编号 | 0078 |
| 日期 | 2026-12-16 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [PKI 设计](design/pki.md) §8、[0076](0076-pki-design-and-contracts.md)、[0077](0077-pki-service.md)、[0069](0069-device-apigw-iam-catalog.md) |

## 一、计划

### 1.1 背景与目标

把已实现的五个证书管理接口纳入北向 REST 和 OpenAPI，校验权限目录升级前后的委派边界，防止一次性设备私钥被网关保存或回放。

### 1.2 范围

- 增加 apigw 后端与路由，登记 IAM 菜单和内置模板，同步设计、排障查询、单测与集成测试。
- 沿用既有授权、审计、幂等和目录同步机制。Compose、告警看板与真实全栈场景单列。

### 1.3 方案要点

只登记 `DeviceCertificateService`，受众 `iot-internal`，不自动重试。核对两条内部 RPC 无 REST 路由。明确不可回放的第 13 个方法 `GenerateDeviceCertificate`，验证同键重试只执行一次，日志与 Valkey 无私钥。目录版本升至 4，管理员逐资源授权，查看者只有证书读权限。用 v3 自定义角色验证不得委派超出自己权限的内置模板。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw、iam |
| API / proto | 公开既有五条 HTTP 注解，聚合 128 个操作。无 proto 变更 |
| 数据库 / 迁移 | 目录同步升级内置角色，不增加迁移 |
| 事件契约 | 不变，复用权限变更通知 |
| 配置 / 部署 | 新增 `backends.pki`。先同步权限、发布 pki，再切入网关 |

### 1.5 风险与回滚

旧版本自定义管理角色可能因授权范围不足失去部分委派能力。按需审核补充权限。异常时回退网关入口，目录内容需以更高版本前滚更正，禁止降低目录版本或删除用户数据。

### 1.6 验证方式

运行 apigw 与 iam 单测及真实依赖集成测试，核对 API 聚合、路由、敏感字段、权限扫描、模板覆盖与目录升级，再运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0078-pki-apigw-iam-catalog.md` | 本记录 |
| 修改 | `configs/apigw.yaml`、`services/apigw/conf/{conf,conf_test}.go` | 登记 `dns:///pki:9000`，单次尝试，检查四个后端默认值 |
| 修改 | `services/apigw/server/{backends,backends_test,register_docs_test,register_docs_integration_test,server_integration_test}.go` | 5 条 HTTP 注解、令牌受众、内部方法隔离、OpenAPI 权限和一次性交付 |
| 修改 | `services/iam/internal/data/catalog/{menus.yaml,role_templates.yaml,catalog_test.go}` | 证书菜单、目录 v4、摘要和四个服务的 proto 对账 |
| 修改 | `services/iam/internal/biz/{grant_test,user_helpers_test}.go`、`services/iam/internal/data/data_integration_test.go` | 覆盖 v4 夹具、旧自定义角色委派与 PostgreSQL 版本升级 |
| 修改 | `docs/design/{apigw,iam,pki}.md`、`docs/ops/runbooks/apigw/iot-apigw-latency-budget-burn.md` | 128 条路由、13 个不可回放方法、目录升级与后端查询 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

增加真实 PostgreSQL 上的目录升级测试，模拟旧副本在新副本之后再运行。复用网关既有的 Valkey 检查，使用测试标记模拟私钥。未增加依赖。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `make check-generated` | 通过，生成物无漂移 |
| 在 apigw、iam 模块执行 `golangci-lint run ./...` | 零告警 |
| 两个模块分别执行 `go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile=<模块覆盖率文件> ./...` | 网关初跑发现默认后端个数断言仍为 3，修正为 4 后全量通过。OpenAPI 包含 128 个操作，代生成只出现一次明文，同键重试 409，Valkey 与日志无标记值。IAM 全部通过，包含目录同步、模板覆盖和自定义角色升级边界 |
| 在 iam 模块执行 `go test -race -count=1 -tags integration -run '^TestPKICatalogUpgrade$' ./internal/data` | v3 到新版升级后租户权限版本只增一次，管理员与查看者的证书权限正确，新旧副本重跑均不改变结果 |
| 在 test 模块执行 `go test -race -shuffle=on -count=1 -tags integration ./integration/apigw` | 通过 |
| `git diff --cached --check`、`scripts/check-change-record.sh --staged`、`make cover-diff` | 通过，变更行覆盖率 100%（13/13） |
| `make ci` | 通过。249 份 Markdown、305 张 Mermaid 图、竞态单测、覆盖率和密钥检查均通过 |

### 2.4 遗留问题与后续事项

发布前需要按 [PKI 设计 §14](design/pki.md) 准备 CA、导入账号和服务依赖，验收实际 REST 签发、核验、吊销与跨租户隔离。部署时提示租户复核自定义角色，不自动扩大权限。
