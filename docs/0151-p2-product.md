# 0151 产品解析脚本版本管理

| 项目 | 内容 |
|---|---|
| 编号 | 0151 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/product.md) PS-1 至 PS-4、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 PS-1 至 PS-4 的验收要求，为 P2 核心数据链路交付产品解析脚本版本管理。

### 1.2 范围

本次涉及 services/product、protocol/tsl 及配套测试。遵循已确定的 P2 范围，跨组件部署验证在联调时执行。

### 1.3 方案要点

1. 仅对台账中新增的服务检查 `_reply`，把单个产品的存储异常在来源处标记为 `cause=data_corrupted`。
2. 按产品维护单例草稿与只插入的版本，源码原样保存在启用 RLS 的 PostgreSQL 表。复制产品时只复制草稿，脚本字节计入租户 `tsl_bytes`。
3. 在事务外通过 script-runner 调试和检查入口，锁定产品后复核草稿版本、入口要求、Topic 类与容量，审计和配置事件一并提交。内部脚本接口只对 script 开放，原样交付存储摘要。
4. 同步调用方、脚本池、指标、追踪与用户和应用主体测试。apigw、IAM、监控文件与部署清单由对应改动登记。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | product、protocol/tsl、默认脚本池、配额、限流与 P2 下游公钥 |
| API / proto 与事件契约 | 复用 0117 的 ScriptService、ResolveProductScript 与 CHANGE_SCRIPT_PUBLISHED |
| 数据库 / 迁移与部署 | 增加脚本草稿表、版本表及产品与 Topic 类扩展列，升级副本后开放脚本接口 |

### 1.5 风险与回滚

旧副本无法返回脚本字段，混合部署期间不能启用发布。回滚先关闭北向写入口，发布过脚本的环境只回滚到识别脚本字段的应用版本，保留已发布版本与台账，迁移只前滚。

### 1.6 验证方式

迁移和路由回滚、并发版本、配额和权限矩阵。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

服务文件以 `services/product/` 为根目录。表中的花括号列出同目录文件的可变部分。

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0151-p2-product.md` | 本记录 |
| 新增 | `internal/biz/script{,_ports,_publish,_usecase,_usecase_test}.go`、`internal/biz/mock/mock_script.go` | 虚拟初始草稿、原始字节摘要、调试、发布、只读版本与快照 |
| 新增 | `internal/data/migrations/20261224155937_create_product_scripts.sql`、`20261224155938_validate_product_scripts.sql` | 产品版本指针与 Topic 开关、草稿与版本表、RLS、分步约束校验 |
| 新增 | `internal/data/{models_script,script,script_migration_integration_test,script_runner,script_runner_test}.go` | 持久化和运行池适配、迁移验证 |
| 新增 | `internal/service/{convert_script,convert_script_test,script_service}.go` | ScriptService 七个 RPC、字段掩码和分页 |
| 新增 | `server/{register_panic_integration_test,register_script,register_script_integration_test}.go` | 注册、权限、跨租户隔离、并发发布、回滚与异常分类验证 |
| 修改 | `protocol/tsl/{issue,plan,plan_test}.go` | 仅拦截台账中新加入的以 `_reply` 结尾的服务，含模块服务 |
| 修改 | `configs/product.yaml`、`conf/conf{,_test}.go`、`go.mod`、`go.sum` | 新调用方及其签发密钥、脚本池、发布与调试限流、版本配额 |
| 修改 | `internal/biz/{errors,events,internal_usecase,product,product_ports,product_tsl,product_tsl_test,product_usecase,topic_class,topic_class_test,usage}.go` | 异常分类、透传发布前置条件、Topic 入口约束及用量 |
| 修改 | `internal/data/{data_integration_test,metrics,metrics_test,models_product,models_product_test,models_topic_class,product,product_init,route_integration_test,thing_model,topic_class}.go`、`internal/data/migrations/migrations{,_test}.go` | 存储损坏识别、草稿复制、版本表收回修改与清空权限、路由事务回滚 |
| 修改 | `internal/service/{convert_product,convert_topic_class,internal,product_service_test,thing_model_service,topic_class_service}.go` | ResolveProductScript 仅向 script 返回存储原文和摘要，映射产品版本与 Topic 开关 |
| 修改 | `server/{authorizer_test,infra,register_internal,register_internal_integration_test,register_topic_class,server_integration_test,tracing,tracing_test,wire}.go` | 服务身份、限流、池连接生命周期、指标、追踪、日志脱敏和 RPC 授权矩阵 |
| 修改 | `test/go.mod`、`test/go.sum` | 同步 product 测试依赖的 gobreaker/v2 间接版本和校验和 |
| 删除 | 无 | 无 |

脚本源码按收到的字节保存，调试入参和返回内容、脚本源码均不进入审计、指标与日志。发布先在事务外调用运行池，再持有产品行锁复核草稿、入口、Topic 与版本配额。生成版本、更新产品与草稿、写入审计和配置事件、扣减剩余容量在同一事务提交。复制产品时只复制已保存的草稿，关闭 Topic 脚本开关，版本从零开始。

### 2.2 与计划的偏差

- 由本次改动一次登记 connector、processor、command 和 script 的调用权限与签发方，避免各服务重复修改同一配置。默认池写入本地示例配置，程序校验显式配置，避免部署自定义池与隐式默认池合并。
- 通过 `pkg/scriptclient` 间接引入 `github.com/sony/gobreaker/v2` v2.4.0（MIT），用于脚本池熔断。
- [0165](0165-p2-e2e.md) 统一收录端到端测试。产品场景修改 `test/e2e/product_test.go` 并新增 `test/e2e/product_script_test.go`，覆盖透传与 JSON 产品的脚本调试、版本发布与 Topic 绑定。

### 2.3 验证结果

- 在 `protocol/` 执行 `GOWORK=off golangci-lint run --allow-parallel-runners ./tsl`、`go test -race -shuffle=on -count=1 -coverprofile="$TMPDIR/tsl.out" ./tsl`，通过，覆盖率 98.4%。`go test -run '^$' -fuzz '^FuzzPlan$' -fuzztime 8s -parallel 2 ./tsl` 通过。
- 在 `services/product/` 执行 `GOWORK=off go mod tidy`、`GOWORK=off golangci-lint run --allow-parallel-runners ./...`、`go test -race -count=1 -shuffle=on -covermode=atomic -coverprofile="$TMPDIR/product-ut.out" ./...`，通过，biz 覆盖率 88.4%。
- 在同目录执行 `go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/product-it.out" ./...`，通过。真实 PostgreSQL、NATS 与产品 gRPC 服务验证迁移、跨租户访问、服务身份、损坏分类、版本并发及配额回滚。运行池使用受信 gRPC 测试服务。
- 在仓库根目录执行 `migrationlint`，新增 SQL 无警告。执行 `diffcover -base HEAD -dir "$TMPDIR" -module-root github.com/linxin2429/Starling -min 80` 合并上述三个覆盖率文件，变更行覆盖率 91.19%（807/885）。`git diff --check` 作用于本次文件，通过。
- 在 `test/e2e/` 执行 `go test -tags e2e -run '^$' {env,smoke,iam,product,product_script}_test.go` 和 `golangci-lint run --allow-parallel-runners --build-tags e2e {env,smoke,iam,product,product_script}_test.go`，场景编译和静态检查通过。

按 0165 的首轮分组，在独立双节点 Compose 环境中执行 `make e2e`。`TestProductOverGateway`、`TestProductScriptOverGateway`、`TestProductJSONTopicScript` 通过，未跳过。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

- 目标环境升级前按产品运行手册只读核对历史 `_reply` 服务，保留已发布台账。先执行迁移并升级全部产品副本、注入服务公钥，再开放入口。
- 实际脚本运行池、网关与部署联调由 [0162](0162-p2-compose.md)、[0163](0163-p2-helm.md)、[0165](0165-p2-e2e.md) 跟踪。看板、告警与运行手册由 [0164](0164-p2-observability.md) 跟踪。
