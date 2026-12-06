# 0054 apigw：接入 product 后端与 HTTP 耗时指标方案 (b)，同时登记 iam 目录（product T6）

| 项目 | 内容 |
|---|---|
| 编号 | 0054 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) G8、D19、§9.1、§9.3、§9.4、§19（T6）；[apigw 设计](design/apigw.md) §8.2、§8.7、附录 A G-N-1、G-N-6；[iam 设计](design/iam.md) §9.2、§9.5、§11；[0046](0046-product-design-and-contracts.md) §2.2；[0048](0048-pkg-product-prerequisites.md)（`httpx.WithDurationRouteWildcard`）；[0049](0049-product-skeleton-schema-shared.md)（T1）；[0044](0044-apigw-deploy-observability-e2e.md)（apigw 可观测资产） |

## 一、计划

### 1.1 背景与目标

product 设计第 19 节拆分的 T6：让 apigw 把 product 的四个对外服务暴露到北向 REST 与 OpenAPI 聚合文档，并在 product 接入前把 apigw 的 HTTP 耗时 histogram 切换为方案 (b)（`route` 取固定值 `*`，G-N-6、D19），避免 `iot_http_request_duration_seconds` 的序列数超过 OBS-12；同时在 iam 目录中登记 product 的菜单与角色模板（第 9.4 节），并把 iam `internal.callers.product` 收紧为最小权限。

验收（§19 T6）：apigw 的路由与 OpenAPI 聚合包含 product；apigw 的 `make test-integration` 通过；iam 目录对账测试扫描 `iot.product.v1` 并通过，`TestTemplateCoverage` 通过。另按任务要求：apigw 与 iam 的全部单测、集成测试与 promtool 规则测试通过。

### 1.2 范围

- 做：
  - apigw 后端登记表追加 `product`（受众 `iot-internal`）：`CategoryService`、`ProductService`、`ThingModelService`、`TopicClassService`；`InternalService` 没有 `google.api.http`，不登记。
  - `conf.DefaultConfig` 与 `configs/apigw.yaml` 增加 `backends.product`（`dns:///product:9000`），conf 测试同步。
  - `backends_test.go`：`iamRoutes` 改名为 `gatewayRoutes`，去掉「全部 RPC 以 `/iot.iam.v1.` 开头」的断言，改为按后端核对 RPC 所属包与路由数（iam 65、product 29）；`TestRouteTableConsistency` 的不可回放集合加入 `ResetProductSecret`、`RevealProductSecret`；`TestGatewayResolvesEveryRoute` 随登记表覆盖 product 的全部路由。
  - `register_docs_test.go`：tags 断言加入 product 的四个服务；`register_docs{_test,_integration_test}.go` 的 operationId 按 RPC 全名通用解析（`/<包>.<服务>/<方法>` → `<服务>_<方法>`）。
  - `server_integration_test.go`：`testConfig` 增加 product 后端；北向耗时 histogram 的断言改为 `route="*"`，并核对 `iot_http_requests_total` 的 `route` 仍取路由模板；新增经完整处理链调用 product 路由的用例（受众 `iot-internal`、到达 product 后端）。
  - `http.go` 使用 `httpx.WithDurationRouteWildcard()`。
  - 可观测资产中按 `route` 的耗时查询：看板 `iot-apigw.json`「P99 耗时」改按 `method`；规则测试 `apigw.rules.test.yaml` 的耗时输入序列改为 `route="*"`；runbook `iot-apigw-latency-budget-burn.md` 的拆分查询与看板面板名同步，按 RPC 的延迟改看后端 `grpc_server_handling_seconds`。`apigw.rules.yaml` 与 `slo/apigw.yaml` 的耗时查询不按 `route` 聚合，核对后不改。
  - iam：`menus.yaml` 追加 `product` 目录；`role_templates.yaml` 的 `catalog_version` 1 → 2 并按第 9.4 节追加权限；`catalog_test.go` 登记版本 2 的摘要、空导入 `iot/product/v1` 并让对账同时扫描 `iot.product.v1`；`conf.DefaultConfig` 的 `internal.callers.product` 收紧为 `[iam:rolePermission:resolve]`，conf 测试断言。
  - 文档：iam 设计 §9.2（`ExpandDepartments` 调用方不含 product）、§9.5（模板摘要与菜单目录表）、§11（`internal.callers` 默认值）；apigw 设计附录 A G-N-6 的落地列标注已实施（0054）。
- 不做：compose 中的 product 服务、apigw `depends_on`、Prometheus 抓取、product 看板 / 告警 / runbook、e2e（T7）；`observability.md` 的 product 指标段（T7）；apigw 设计正文其他章节中「65 条 iam 路由」等容量描述（不在 T6 文件归属内，见 2.4）。

### 1.3 方案要点

```mermaid
flowchart LR
  C["北向客户端"] --> GW["apigw（路由表 = iam 65 + product 29）"]
  GW -->|"aud = iot-internal-iam"| IAM["iam :9000"]
  GW -->|"aud = iot-internal"| P["product :9000"]
  P -->|"ResolveRolePermissions（internal.callers.product）"| IAM
  GW -.->|"iot_http_request_duration_seconds{route=&quot;*&quot;}"| M["Prometheus"]
  P -.->|"grpc_server_handling_seconds（按 RPC）"| M
```

- **后端登记**：`backends()` 追加 `{Name: "product", Audience: "iot-internal"}`（`authn.DefaultPrincipalTokenConfig().Audience`），infra 已为 `iot-internal` 建好签发器与服务令牌源，装配不变；product 的 `principal_token.keys` 已在 T1 登记 apigw 公钥。`checkBackendConfig` 要求 `backends` 键集合与登记表一致，因此默认配置与 `configs/apigw.yaml` 同步增加 `product`。
- **不可回放**：由 `service.Replayable` 按响应消息是否含 `SENSITIVITY_SECRET` 字段自动判定，测试断言集合恰为 iam 的 2 个 + product 的 2 个。
- **耗时指标**：`httpx.Metrics(..., WithDurationBuckets(northboundBuckets), WithDurationRouteWildcard())`；`iot_http_requests_total` 的 `route` 不变。SLO 记录规则只按 `le` 汇总，不受影响。
- **iam 目录**：`product` 目录下「品类」（读为页面权限，新建 / 编辑 / 删除为 `platform_only` 操作）、「产品」（八个操作），产品页下嵌套「物模型」「Topic 类」两个详情页签（与「访问密钥」在应用页下的写法相同）；内部权限码不上菜单。`tenant_admin` 追加 `product:product:*`、`product:thingModel:*`、`product:topicClass:*`、`product:category:read`；`tenant_viewer` 逐资源追加读权限；`platform_operator` 追加 `product:category:*`。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw：新增 product 后端连接与 29 条北向路由；HTTP 耗时 histogram 的 `route` 固定为 `*`。iam：目录版本 2（leader 按版本自动重写各租户内置角色并发出 `permission.changed`）；product 调用方不再允许 `ExpandDepartments` |
| 现有租户的授权行为 | 同步到版本 2 后，`tenant_admin`、`tenant_viewer` 含 product 权限。租户自定义的管理角色（例如只有 `iam:user:*`、`iam:department:*`、`iam:role:*`）若没有对应的 product 权限，就不再覆盖这两个模板：分配 `tenant_viewer` / `tenant_admin` 返回 `PERMISSION_NOT_GRANTABLE`（`check=permission`，如 `permission=product:product:read`）；对持有它们的用户编辑、删除、禁用 / 启用、重置口令、分配角色返回 `PERMISSION_NOT_GRANTABLE`（`check=target`）；解锁、强制下线、吊销会话不受影响。处理：租户管理员给自定义管理角色补上 product 的逐资源权限（管理只读用户需要 `product:{product,thingModel,topicClass,category}:read`；管理系统管理员还需要 `tenant_admin` 的 product 写权限）；`tenant_admin` 本身与 padm 不受影响。这是可授予性防越权的预期行为，不放宽规则；iam 设计 §9.5 已写明，发布说明需提示租户管理员 |
| API / proto | 无（使用 0046 冻结的 proto） |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无新增；目录同步沿用 `permission.changed` |
| 配置 / 部署 | `configs/apigw.yaml` 与 apigw 默认配置新增 `backends.product`；T7 之前本地全栈没有 product，经 apigw 调用 product 路由返回 `UNAVAILABLE`（apigw 就绪不依赖后端连接）；看板与 runbook 的耗时查询改按 `method` |

### 1.5 风险与回滚

- 看板与告警若仍按 `route` 拆分耗时会得到单条 `*`：已逐一核对 apigw 的规则、SLO、看板与 runbook 中的耗时查询。
- iam 目录版本 2 触发全部租户内置角色重写：属于目录同步的既有机制（iam §5.3），由目录单测守护内容。
- 没有 product 权限的自定义管理角色升级后不能再分配或完整管理只读用户与系统管理员（见 1.4「现有租户的授权行为」）：对租户可见，属于失败时拒绝，不扩大任何权限。缓解：发布说明提示租户管理员给自定义管理角色补 product 权限；`grant_test.go` 的用例固定该行为（未补权限的自定义管理角色分配 `tenant_viewer` 与重置只读用户被拒、解锁仍可执行）。当前处于 P1 实现阶段，尚无已部署租户。
- 回滚：还原本次提交；iam 目录版本回退不会让已重写的租户角色回退（同步只在版本更小时重写），需要回滚时以新版本号发布旧内容。

### 1.6 验证方式

- `services/apigw`：`go test -race -shuffle=on ./...`；`go test -race -tags integration ./...`；`golangci-lint run --build-tags integration ./...`。
- `services/iam`：`go test -race -shuffle=on ./...`；`go test -race -tags integration ./...`；`golangci-lint run --build-tags integration ./...`。
- `test/integration/apigw`：`go test -race -tags integration ./integration/apigw/...`（apigw 默认配置新增后端后，场景测试仍以 iam 为后端运行）。
- promtool：`docker run ... prom/prometheus:v3.16.0 test rules` 跑 apigw、iam 规则测试；`promtool check rules`。
- 门禁阶段：`make ci`、`make test-integration`、`make cover-diff`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `services/apigw/server/backends.go` | 登记表追加 `product` 后端（受众 `iot-internal`）：`CategoryService`、`ProductService`、`ThingModelService`、`TopicClassService` |
| 修改 | `services/apigw/server/http.go` | 北向 `httpx.Metrics` 加 `httpx.WithDurationRouteWildcard()`，注释说明方案 (b) |
| 修改 | `services/apigw/conf/conf.go` | `DefaultConfig().Backends` 增加 `product`（`dns:///product:9000`，`max_attempts = 1`） |
| 修改 | `services/apigw/conf/conf_test.go` | 默认配置与 `configs/apigw.yaml` 的 `backends` 含 `product`、键集合与登记表一致 |
| 修改 | `configs/apigw.yaml` | `backends.product.target: dns:///product:9000` |
| 修改 | `services/apigw/server/backends_test.go` | `iamRoutes` 改名 `gatewayRoutes`；新增 `splitRPC`；`TestBackendRoutes` 按后端核对 RPC 归属与路由数（iam 65、product 29）、受众、缺少 product 配置时装配失败；`TestRouteTableConsistency` 不可回放集合加入 `ResetProductSecret`、`RevealProductSecret`；`TestGatewayResolvesEveryRoute` 随登记表覆盖 product 全部路由，并断言 product 的 `InternalService` 没有对外路由 |
| 修改 | `services/apigw/server/register_docs_test.go` | tags 断言加入 product 的四个服务；operationId 由 `operationID`（按 RPC 全名通用解析）生成，含单测；product 方法的 security 断言（密钥操作与品类写入只有 Bearer） |
| 修改 | `services/apigw/server/register_docs_integration_test.go` | operationId 通用解析；断言聚合文档按后端的操作数（iam 65、product 29） |
| 修改 | `services/apigw/server/server_integration_test.go` | 抽出 `recorder`；新增假 product（`GetProduct`）与 `verifyPrincipalFor`；`testConfig` 增加 product 后端；`TestReadinessGate` 的耗时桶断言改为 `route="*"`；新增 `TestProductBackend`（经完整处理链到达 product、令牌受众 `iot-internal` 且被 iam 受众拒绝、`iot_http_requests_total` 按路由模板、耗时 histogram 只有 `route="*"`） |
| 修改 | `deploy/observability/grafana/dashboards/iot-apigw.json` | 「P99 耗时（按路由）」改为「P99 耗时（按 HTTP 方法）」，查询按 `method` 聚合，描述指向后端 `grpc_server_handling_seconds` |
| 修改 | `deploy/observability/prometheus/rules/tests/apigw.rules.test.yaml` | 延迟燃烧率用例的输入序列改为 `route="*"`，并断言 `service:apigw_api_slow:ratio_rate5m` 的取值 |
| 修改 | `docs/ops/runbooks/apigw/iot-apigw-latency-budget-burn.md` | 看板面板名、按 `method` 的拆分查询、后端 gRPC 延迟查询覆盖 iam 与 product，说明按路由的慢请求看访问日志 |
| 修改 | `services/iam/internal/data/catalog/menus.yaml` | 追加 `product` 目录：品类（写操作 `platform_only`）、产品（八个操作），产品页下的物模型与 Topic 类页签 |
| 修改 | `services/iam/internal/data/catalog/role_templates.yaml` | `catalog_version` 2；`platform_operator` 加 `product:category:*`，`tenant_admin` 加逐资源的 product 权限，`tenant_viewer` 加逐资源读权限；两个模板的描述同步 |
| 修改 | `services/iam/internal/data/catalog/catalog_test.go` | `templateDigests` 登记版本 2；空导入 `iot/product/v1`，对账扫描 `iot.iam.v1` 与 `iot.product.v1`（包未注册即失败）；新增 `TestProtoPermissionsScanProduct`、`TestProductCatalog` |
| 修改 | `services/iam/conf/conf.go` | `internal.callers.product` 收紧为 `[iam:rolePermission:resolve]` |
| 修改 | `services/iam/conf/conf_test.go` | 断言 product 与 device 的默认调用方权限 |
| 修改 | `services/iam/internal/biz/user_helpers_test.go` | 系统管理员夹具 `userAdminPerms` 补上 `tenant_admin` 新增的 product 权限（见 2.2） |
| 修改 | `services/iam/internal/biz/grant_test.go` | 部门管理员夹具 `deptAdminPerms` 只补 `tenant_viewer` 新增的四个 product 读权限（见 2.2）；新增 `iamOnlyAdminPerms` 与用例：未补 product 权限的自定义管理角色分配 `tenant_viewer`、重置只读用户返回 `PERMISSION_NOT_GRANTABLE`，解锁仍可执行 |
| 修改 | `docs/design/iam.md` | §9.2 `ExpandDepartments` 调用方不含 product；§9.5 模板摘要与菜单目录表、模板追加业务模块权限对自定义管理角色的影响；§11 `internal.callers` 默认值 |
| 修改 | `docs/design/apigw.md` | 附录 A G-N-6 落地列：已实施 |
| 新增 | `docs/0054-apigw-product-backend-iam-catalog.md` | 本记录 |

### 2.2 与计划及设计的偏差

- **iam biz 测试夹具（超出 §19 T6 文件归属）**：iam biz 的用户与授权单测以真实目录构造内置角色，测试调用方的权限 `userAdminPerms`（`user_helpers_test.go`）与 `deptAdminPerms`（`grant_test.go`）按「系统管理员 / 部门管理员覆盖 `tenant_admin` / `tenant_viewer`」写成。模板加入 product 权限后，这两组夹具不再覆盖模板，6 个用例（`TestUserDelete`、`TestCheckAssignRoles`、`TestCheckManageUser` 等）以 `PERMISSION_NOT_GRANTABLE` 失败。`userAdminPerms` 追加 `tenant_admin` 的 product 权限，`deptAdminPerms` 只追加 `tenant_viewer` 的四个 product 读权限（与其「覆盖 tenant_viewer」的定位一致），原有断言不变；另新增用例固定升级对自定义管理角色的影响（1.4）。这种失败也说明了现有租户自定义管理角色在升级后的行为，已写入 1.4、1.5 与 iam §9.5。§19 的文件归属未列这两个文件，已经设计负责人确认并在 product 设计 §19 补勘误，确认登记：

  | 项目 | 内容 |
  |---|---|
  | 确认人 | 设计负责人（0046） |
  | 确认时间 | 2026-12-07，随 T6 门禁与提交任务下达 |
  | 依据 | 修改这两个测试文件是内置模板追加 product 权限的必然结果：夹具按「覆盖内置模板」的定位补齐权限，原有断言不变；新增用例固定自定义管理角色的升级行为 |
  | 结论 | 两处修改保留；product 设计 §19 并行约束之后补勘误，T6 的文件归属以勘误为准 |

- **`apigw.rules.yaml`、`slo/apigw.yaml` 未修改**：两者的耗时查询只按 `le` 汇总、不按 `route` 聚合，切换后结果不变；规则测试新增对记录规则取值的断言作为佐证。
- **apigw 看板的后端延迟面板**：「iam 后端延迟 P99」只覆盖 iam；product 的服务端延迟面板随 T7 的 `iot-product` 看板提供，本任务只在 runbook 的排查查询中加入 product。
- **重命名的执行方式**：`iamRoutes` → `gatewayRoutes` 在三个测试文件中的替换以 `sed` 完成（违反「不用脚本改写代码」的约定）。评审已核对：`services/`、`test/` 下不再有 `iamRoutes`，相关 diff 只替换标识符，没有误改；设计负责人（0046）已于 2026-12-07 接受这一偏差。之后的重命名用逐处编辑或 gopls rename。

### 2.3 验证结果

提交门禁：

| 命令 / 检查 | 结果 |
|---|---|
| `make test-integration` | 通过（73 个包 ok，无 FAIL） |
| `make ci` | 通过：golangci-lint 全部模块 0 issues；markdownlint 0 issues、Mermaid 263 个图；`-race` 单测全部通过；覆盖率 pkg 96.41%、protocol 98.49%、apigw biz 98.99%、iam biz 98.26%、product biz 95.40%；变更行覆盖率 100%（18/18，合并集成覆盖率，基线 main）；gitleaks 无泄漏 |

开发阶段：

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/apigw && go test -race -shuffle=on -count=1 ./...` | 通过 |
| `cd services/apigw && go test -race -count=1 -tags integration ./...` | 通过（`server` 14.0s；`TestProductBackend`、`TestDocsEndpoints`、`TestReadinessGate` 已确认执行） |
| `cd services/iam && go test -race -shuffle=on -count=1 ./...` | 通过 |
| `cd services/iam && go test -race -count=1 -tags integration ./...` | 通过（`server` 270s、`internal/data` 34.7s） |
| `cd test && go test -race -count=1 -tags integration ./integration/apigw/... ./integration/iam/...` | 通过（apigw 默认配置新增 product 后端后，场景测试仍正常） |
| `golangci-lint run --build-tags integration ./...`（apigw、iam） | 0 issues |
| `gofumpt -l`（apigw、iam）、`GOWORK=off go mod tidy -diff`（apigw、iam） | 无输出 |
| `promtool test rules`（`prom/prometheus:v3.16.0`）：`apigw`、`iam`、`infra` 规则测试 | SUCCESS |
| `promtool check rules apigw.rules.yaml iam.rules.yaml` | SUCCESS（37、52 条） |
| `make docs-lint` | 通过（markdownlint 0 issues、Mermaid 263 个图、改动记录命名） |
| 评审修正后：`cd services/iam && go test -race -shuffle=on -count=1 ./...`；`golangci-lint run --build-tags integration ./...`；`gofumpt -l internal/biz`；`make docs-lint` | 通过；0 issues；无输出；通过（本轮只改 iam biz 单测文件与文档，biz 没有 integration 标签的测试，集成测试结果沿用上表） |

评审：设计符合性、规范与测试、安全并发三个视角共 6 项发现（确认 1 项、minor 5 项），全部处理，无驳回；越界修改与 `sed` 重命名两项偏差已由设计负责人确认（见 2.2）。

### 2.4 遗留问题与后续事项

- T7（暂缓，按仓库所有者 2026-12-07 的决定先不实现）：compose 中的 product 服务与 apigw `depends_on`；在此之前本地全栈经 apigw 调用 product 路由返回 `UNAVAILABLE`（apigw 就绪不依赖后端连接）。
- apigw 设计正文中按「只有 iam 一个后端」写的描述（§1、§8.1 的「65 条路由」，§11 容量评估的「约 68 个 (method, route) 组合」）未随本任务更新（不在 T6 文件归属内），耗时 histogram 的序列数已按方案 (b) 与路由数无关，下次修改 apigw 设计时同步。
- 生成的 OpenAPI 文档中，`expand_slashed_path_patterns` 把 `categories/*`、`topicClasses/*` 的路径参数命名为 `{categorie}`、`{topicClasse}`（按去掉末尾 `s` 推导单数），只影响文档中的参数名，路由与请求不受影响；属于 product 契约（0046）的生成结果，建议在下一个 product proto 改动中评估（例如在 http 注解中显式给出变量名）。
- §19 文件归属勘误（已解决）：T6 修改了归属之外的 `services/iam/internal/biz/user_helpers_test.go`、`grant_test.go`，已经设计负责人（0046）确认（确认登记见 2.2 第一条），product 设计 §19 勘误段已补上对应条目。
- 发布说明：版本 2 目录上线时提示租户管理员给自定义管理角色补 product 权限（见 1.4）。
