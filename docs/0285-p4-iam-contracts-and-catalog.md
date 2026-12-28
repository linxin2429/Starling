# 0285 P4 IA-01 IAM 接口与权限目录第 9 版

| 项目 | 内容 |
|---|---|
| 编号 | 0285 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [IA-01](design/p4-iam.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

使各专题新增权限随同一版目录同步，保留未被撤销的长期授权。

### 1.2 范围

- 做：iam 的 proto、错误原因、事件与契约样例；汇总全部专题的权限目录第 9 版、菜单与角色模板；目录同步只在权限减少时递增 `grant_epoch`；`plans.yaml` 的 `features` 段。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 IA-01 为准。保留旧字段号，补充边界校验与兼容样例，集中核对生成结果及第 9 版权限目录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、iam-egress、所有新增北向接口 |
| API / proto | 增量声明，保持已发布接口兼容 |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 凭据变化与资源授权变更 |
| 配置 / 部署 | 内置菜单、角色模板与套餐目录 |

### 1.5 风险与回滚

漏登或误授权限会破坏租户边界，逐项核对描述符、模板和升级行为。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

`buf lint`、`buf breaking`、`TestMenusReconcileWithProto`、`TestTemplateCoverage` 通过，`ota:package:deploy` 已登记为由业务层核对的权限码；第 8.2 节模板表逐项断言，`iam:user:*` 不匹配任免权限码；由第 8 版升到第 9 版后既有长期授权仍可续租，减少权限的升级仍使其失效。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0285-p4-iam-contracts-and-catalog.md` | 本项工作与全批次集成验证记录 |
| 新增 | `api/p4_cross_domain_test.go`、`services/apigw/server/p4_contract_test.go`、`test/interop/validation_test.go` | 按资源属主、转发字段、枚举编号、公开消息树与全量路由校验跨服务契约，逐种消息编译校验规则 |
| 新增 | `api/proto/iot/iam/v1/{identity_provider_service,resource_grant_service,user_import_task_service,audit_log_export_task_service,login_log_export_task_service,platform_service,task}.proto`、`api/proto/iot/iam/egress/v1/internal_service.proto` | 定义身份源、资源授权、用户导入、两类日志导出、平台总览与独立出站单元。 |
| 新增 | `api/p4_iam_contract_test.go`、`api/testdata/events/iot.iam.{user.credential_changed,user_import.*,audit_export.*,login_export.*}.v1.binpb`、`services/iam/internal/service/p4_contract_test.go` | 检查鉴权、敏感标记、历史读者、七份事件样本与校验规则。 |
| 新增及修改 | `api/gen/{go,openapi}/iot/iam/`、`api/gen/go/iot/event/v1/audit_record.pb.go`、`docs/api/error-codes.md` | 更新 Go、gRPC、网关、OpenAPI 和错误原因索引。 |
| 新增 | `services/iam/internal/data/catalog/{catalog_p4_test.go,testdata/role_templates_v8.yaml}` | 冻结第 8 版模板并校对原摘要，逐项断言 7 个模板的变化和权限边界 |
| 新增 | `services/iam/internal/data/catalog_sync_integration_test.go`、`services/iam/server/catalog_grant_integration_test.go` | 真实数据库复核长期授权，运行 gRPC 接口鉴权矩阵 |
| 修改 | `api/proto/iot/{command,data,device,ota,pki}/v1/*_service.proto`、`api/gen/{go,openapi}/iot/`、`api/*_test.go` | 合入各专题北向 RPC、权限与审计选项、转码及关联测试，与 IAM 一起登记本批 115 个北向方法 |
| 修改 | `api/proto/iot/device/v1/errors.proto`、`services/device/internal/{biz,service}/errors.go` | 增加设备分组授权的领域错误 50、51 和英文文案 |
| 修改 | `pkg/iamclient/{lease.go,grants_test.go}` | 核验事件和载荷后区分资源授权变化与长期授权失效，损坏的事件仍触发重新核验 |
| 修改 | `services/apigw/server/{backends,register_docs}_test.go`、`services/data/server/register_query_test.go`、`services/device/server/server_integration_test.go` | 同步已有服务转码表、实际注册方法与授权用例 |
| 修改 | `test/internal/p3routes/{implementation,routes}_test.go` | 登记待接入的 `ResolveResourceGrants`，核对 IAM 内部方法总数为 11 |
| 修改 | `test/go.mod` | 互操作测试直接使用工作区已有的 protovalidate v1.4.0（Apache-2.0），无新增版本 |
| 修改 | `docs/design/{p4,p4-contracts,p4-dataplane,p4-gateway,p4-credentials,p4-device-ops,p4-jobs,ota,p4-iam,p4-quota,p4-purge}.md` | 对照各任务记录标明契约和业务实现边界，明确部分解析仅用于缺口定界 |
| 修改 | `api/proto/iot/{event/v1/device_operations,data/v1/device_log_service}.proto` 及生成物、改动记录 0275、0277、0278、0286 | 说明归档终态沿用 Jobs 编号，统一专题用语 |
| 修改 | `api/proto/iot/iam/v1/{account_service,audit_service,auth_service,errors,events,internal_service,security_policy_service,tenant_service,user_service}.proto`、`api/proto/iot/event/v1/audit_record.proto` | 新增登录挑战、本人绑定与身份关联、职务任免、初始管理员、资源授权复核与版本、凭据变化通知及失败审计合并次数。 |
| 修改 | `api/events_sample_test.go`、`services/iam/internal/{biz,service}/errors.go`、`services/iam/server/authorizer_test.go`、`docs/standards/api-design.md` | 登记事件样本、26 项错误的中英文消息、内部方法指标，以及独立部署单元的包名和调用边界。 |
| 修改 | `services/iam/internal/data/catalog/{catalog.go,catalog_test.go,menus.yaml,role_templates.yaml,plans.yaml}` | 菜单增加 67 项权限，6 个模板扩权，保留平台超级管理员和既有授权检查顺序。补充 OTA 描述符对账，登记业务复核权限 `ota:package:deploy`，更新套餐功能 |
| 修改 | `services/iam/internal/biz/{catalog_sync.go,catalog_sync_test.go,grant_test.go}`、`services/iam/internal/data/{catalog_sync.go,data_integration_test.go}` | 在租户锁内读取实际权限和数据范围，只有权限减少或范围变化才推进 `grant_epoch`，目录升级照常更新 `perm_version` 并发送事件 |
| 修改 | `services/iam/internal/biz/{catalog,features,tenant}.go`、`services/iam/conf/{conf.go,conf_test.go}`、`services/iam/server/wire.go`、`configs/iam.yaml` | 移除预留功能和套餐级平台开关，企业版加入 `oidc`、`ldap`，历史覆盖中的失效编码忽略。保留注销部署开关 |
| 修改 | `services/iam/internal/biz/{account,app_helpers,app_resolve,grant_review,menu,misc,tenant_helpers,tenant}_test.go`、`services/iam/internal/data/tenant_integration_test.go`、`services/iam/internal/service/{app_service,convert_menu,convert_tenant,internal_resolve_access_key,tenant_service}_test.go` | 更新套餐和租户测试，覆盖已移除功能编码、租户覆盖及真实创建事件 |
| 修改 | `docs/design/iam.md`、`CHANGELOG.md` | 补充升级规则、配置与自定义角色影响 |
| 删除 | 无 | |

### 2.2 与计划的偏差

根据[共享契约的上线顺序](design/p4-contracts.md#10-上线顺序与开关)，将各专题的北向 RPC 声明和菜单统一登记。18 个独立 gRPC 服务的 83 条路由先在测试中装配，已有服务随描述符增加 32 条路由。未实现的方法沿用 gRPC 默认处理。未开启业务开关或增加生产后端。

目录与升级逻辑按计划实施。权限目录按[第 8.2 节](design/p4-iam.md#82-管理接口)保留系统管理员的 `iam:resourceGrant:*`。该通配在字符串层面可以匹配内部解析权限，内部接口仍先检查主体类型，再按服务名与权限码检查调用方。没有提前给服务开通调用权限。

原有登录和过期改密接口中的验证码答案也补上了敏感标记，与目录登录采用相同规则。保留原有令牌字段，通过校验规则约束令牌和挑战只返回其一，避免把既有字段移入 `oneof` 导致生成的客户端不兼容。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，累计变更行覆盖率 99.57%。在 UTC 时区合并单元与集成覆盖率，变更语句行覆盖 1,604/1,611。未覆盖的 7 行涉及恢复码重复重取、非法下行主题和两处目录同步异常分支。`pkg`、`protocol`、`sdk` 单测覆盖率分别为 95.15%、98.93%、95.66%，所有业务层均达到门槛。
- 比较基线与本批 proto，保留全部既有方法，新增 156 个 RPC 和 20 份事件样本。集成期间另行复核了[清理回执](0289-verify-object-purge-responses.md)、[预约撤销](0290-fix-ota-reservation-refunds.md)和[网关工作器退出](0291-isolate-gateway-rebuild-test.md)。
- 在全批代码上运行 `GOMAXPROCS=4 make test-integration`，23 个模块均通过。增加对象存储与预约回归用例后另以 `SHARD=1/3` 至 `3/3` 按模块分组复验通过，各组使用独立的覆盖率目录。
- 最终版本以 `GOMAXPROCS=3 GOFLAGS=-timeout=25m make test-integration SHARD=i/4` 分四组执行，`i` 取 1 至 4。保留竞态检测，按 `go list -m` 核对 23 个工作区模块均已通过，合并四个 `COVER_IT_DIR` 中的覆盖率数据。已逐文件核对集成测试工作树和提交内容，程序与测试一致。
- 基于 `78735c87` 执行 `GOMAXPROCS=2 make build`，编译全部 17 个服务与应用程序。`GOMAXPROCS=2 make license-check` 覆盖全部 23 个工作区模块，通过。
- 合并全部专题后运行 `make generate`。原有设备目标 mock 的导入分组经仓库指定的 `goimports -local github.com/linxin2429/Starling` 格式化后与基线一致。核对生成的 Go、OpenAPI、错误码文档和 mock，工作树没有额外差异。
- 以 `main` 的 `78735c87` 为基线运行 `make -j2 lint-proto lint-breaking BREAKING_BRANCH=main`，通过。用 Helm 4.3.3 执行 `make lint-helm`，五组严格检查、配置装载和迁移隔离测试通过。
- 执行 `make proto` 和 `make -j2 lint-proto lint-breaking BREAKING_BRANCH=main` 通过。再次生成后核对 IAM 与事件的生成文件，校验值一致。
- 在 `api/` 执行 `go test -run '^TestEventSamples$' -update-event-samples`，新增一份凭据变化事件和六份任务事件样本，历史样本未改动。
- 执行 `go test -race -count=1 -shuffle=on ./api/... ./services/iam/internal/service/... ./services/iam/internal/biz/... ./services/iam/server/...` 通过，覆盖匿名与本人操作、仅服务主体的内部接口、敏感标记、登录及审计的旧读者、LDAP 与 OIDC 参数、批量请求和授权查询边界。
- 对以上四个范围执行 `golangci-lint run --allow-parallel-runners`，缩短日志导出错误的英文模板后复跑为零告警。`git diff --check`、`./scripts/check-change-record.sh --names` 和 `npx --offline --yes markdownlint-cli2@0.24.0 --no-globs docs/0285-*.md docs/api/error-codes.md docs/standards/api-design.md` 通过。
- 在单独的目录工作树通过临时工作区和 `-overlay=tmp/ia01-overlay.json` 引用其余专题的生成物与错误登记，`go test -race -count=1 -shuffle=on ./services/iam/...` 和 `golangci-lint run --allow-parallel-runners ./services/iam/...` 通过。目录与菜单双向对账、7 个模板及任免权限边界均通过。
- `go test -race -count=1 -shuffle=on -tags integration -overlay=tmp/ia01-overlay.json ./services/iam/internal/data ./services/iam/server` 选跑目录、长期授权、服务调用方及用户鉴权测试，通过 PostgreSQL、Valkey 和 NATS 复核。第 8 版升级后可继续续租，收窄权限后旧租约失效。持有系统管理员角色的用户与应用不能调用 `ResolveResourceGrants`，缺少权限的服务也被拒绝。
- 在独立 Compose 项目使用相同的业务代码，执行 `make up UP_TIMEOUT=600`、`make partitions`、两次 `make seed`、`make smoke`（22 项）和 `make verify-obs` 全部通过。使用 `make e2e E2E_FLAGS='-json -p 1 -timeout 30m'` 与同版本的 `-list ^Test` 结果对账，`scripts/check-e2e-results.sh` 确认 P1～P3 的 2 个包、42 个顶层用例通过，无跳过。截断事件注入在最后执行，完成后已回收该项目的容器、卷、网络和本地镜像。
- 初次预合并集成检查中，设备导出清理用例的首个分片等待超时。保留原有截止时间和断言，在汇总代码运行 `go test -race -count=2 -tags integration -timeout=15m -covermode=atomic -coverpkg=./services/device/... -run '^TestExportAbortOnCancelAndFailure$' ./services/device/server`，两次均通过。

### 2.4 遗留问题与后续事项

各方法的业务实现、身份出站策略、数据迁移、调用方登记、凭据通知订阅和失败审计落库按后续 IA 任务实施。接入新增的 `AccountService` 自助方法时须显式拒绝代租户会话，保留原有五个自助方法的操作范围。清理参与方就绪前保持注销开关关闭。
