# 0089 补齐 IAM 的 JWKS 路由指标与追踪

| 项目 | 内容 |
|---|---|
| 编号 | 0089 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [L-12](0021-p0-completion-handoff.md)、[IAM 设计](design/iam.md) |

## 一、计划

### 1.1 背景与目标

解决非网关的标准 ServeMux 在匹配到 IAM 的 JWKS 路由后，外层追踪与指标仍归为 unmatched 的问题。

### 1.2 范围

pkg/httpx 的标准路由包装与 IAM JWKS 接入。保留原 JWKS 响应、缓存语义及未命中行为。

### 1.3 方案要点

在路由匹配处把已登记的低基数模板交给 httpx 现有路由上下文。覆盖 GET、HEAD、未知路径、错误方法等情况，不以传入路径作为指标标签。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、pkg/httpx |
| API / proto | 接口不变 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 修正 IAM 路由观测标签 |

### 1.5 风险与回滚

错误路由标签会影响聚合，回滚包装与接入即可，无需数据回滚。

### 1.6 验证方式

验证真实中间件下的指标与追踪，执行 go test -race、模块回归、make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0089-iam-jwks-route-observability.md` | 本记录 |
| 修改 | `pkg/httpx/{middleware,httpx_test,tracing_test}.go` | 提供 `ServeMuxRoute`，按登记模板回填路径，验证日志、span 和时延 exemplar |
| 修改 | `services/iam/server/{http,server_integration_test,testenv_integration_test}.go` | 在 JWKS 匹配处接入包装，验证真实服务的响应、缓存头和两项 HTTP 指标 |
| 修改 | `docs/standards/observability.md` | 补充 OBS-40 的标准库路由注册示例 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

访问日志单独使用时也会创建路由模板容器。请求没有被复制时，外层仍能看到带方法的原始 `Pattern`，因此优先读取显式回填的路径，保留未包装路由原有的回退行为。无新增依赖。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| 修复前运行 `go test -race -count=1 -tags integration -run '^TestServeEndToEnd$' ./services/iam/server` | 复现问题。成功的 GET、HEAD 在 JWKS 路由下计数均为 0，GET 成功与 404 合并在 `unmatched` 下计数为 2 |
| `go test -race -shuffle=on -count=1 ./pkg/httpx ./services/iam/server ./services/apigw/internal/service` | 通过。覆盖方法和主机前缀、路径变量、HEAD 复用 GET、请求副本、未知路径与错误方法，校验 span 名和属性、访问日志及 exemplar 的追踪 ID |
| `go test -race -tags integration -shuffle=on -count=1 -covermode=atomic -coverpkg=./services/iam/... -coverprofile=.cache/cover-integration/services_iam.out -run '^TestServeEndToEnd$' ./services/iam/server` | 修复后通过。真实 PostgreSQL、NATS 和 Valkey 容器下验证 GET、HEAD 的缓存头与 JWKS 路由，以及 404 和 405 继续计入 `unmatched` |
| `go test -race -shuffle=on -count=50 -cpu=1,4 -run '^Test(ServeMuxRoute.*|TracingRouteAndExemplar|AccessLogAndMetrics)$' ./pkg/httpx`、`go test -race -tags integration -shuffle=on -count=3 -run '^TestServeEndToEnd$' ./services/iam/server` | 单核和四核各 50 轮、IAM 集成 3 轮均通过 |
| `make ci BASE=435472f`、`git diff --cached --check` | 通过。267 份文档和 306 张图、全部静态检查、竞态测试与脚本自测通过。pkg 96.53%、protocol 98.89%、变更行 100%（10/10），gitleaks 无发现 |

主干分三组执行 `make test-integration`，11 个模块均通过。再次执行 `make ci`，变更行 10/10，密钥扫描无发现。隔离栈升级前实测 GET、HEAD 的 200 与 GET 404 均标为 `unmatched`。重建后核对 IAM 指标端点、Prometheus 和缓存响应头，GET、HEAD 成功的请求计数与耗时均回填 `/.well-known/jwks.json`，404 保留 `unmatched`。再执行 `make e2e` 并与清单比对，两包 7 个顶层用例通过，零跳过。

### 2.4 遗留问题与后续事项

无本项未完成的代码。部署后 IAM 已命中的 JWKS 请求会从 `unmatched` 分出，历史指标保留原标签。
