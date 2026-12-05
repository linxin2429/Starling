# 0042 P1 apigw T5：OpenAPI 聚合与 Swagger UI

| 项目 | 内容 |
|---|---|
| 编号 | 0042 |
| 日期 | 2026-12-05 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [apigw 设计文档](design/apigw.md) §4（D12）、§8.1、§8.7、§10（`features.api_docs`）、§13、§16、§18（T5）；[API 设计规范](standards/api-design.md) API-150～152；[依赖管理规范](standards/dependency-management.md) DEP-10；上一份改动记录 [0041](0041-apigw-aksk.md)（T3） |

## 一、计划

### 1.1 背景与目标

T1（0039）的文档钩子 `registerDocs` 是不注册任何路由的桩。T5 实现设计第 18 节 T5 行：

- iam 11 个对外 proto（`*_service.proto`，不含 `internal_service.proto`）补文件级 `openapiv2_swagger`：标题、版本、Bearer JWT 与 AK/SK 两个安全方案、默认安全要求；
- `app_service.proto` 中 `ip_allowlist` 的注释改为「签名校验通过后判定」，与 T3 的实现一致；
- api 模块新增 `api/openapi.go`：`//go:embed gen/openapi`，导出 `OpenAPIFS()`；
- apigw 启动时只合并后端登记表中服务所在 proto 文件的 `*.swagger.json`，结果缓存；北向提供 `GET /docs/openapi.json` 与 Swagger UI（`GET /docs/`），由 `features.api_docs` 控制。

### 1.2 范围

- 做（文件归属以设计第 18 节 T5 行为准）：
  - proto：`api/proto/iot/iam/v1/*_service.proto`（11 个，只加文件选项与上述注释）及 `make proto` 的生成代码；
  - api：`api/openapi.go`；
  - service：`openapi.go`（合并）、`docs.go`（`/docs/openapi.json` 与 Swagger UI 处理器）及单测；
  - server：`register_docs.go`（替换 T1 桩）与装配集成测试；
  - 依赖：`github.com/swaggest/swgui`（`v5emb`），按 DEP-10 登记；
  - 设计第 18 节：执行顺序为 T5 先于 T4，按「取现有最大编号加 1」规则，T5 使用 0042、T4 改用 0043（只改编号，不改任务内容）。
- 不做：限流与幂等（T4）；`configs/apigw.yaml` 中 `features.api_docs: true`、compose、e2e 与可观测资产（T6）；OpenAPI 3 转换（G-N-5）；ZAP 扫描（G-N-4）。

### 1.3 方案要点

```mermaid
flowchart LR
  P["iam *_service.proto<br/>openapiv2_swagger"] -->|make proto| J["api/gen/openapi/**/*.swagger.json"]
  J -->|go:embed| FS["api.OpenAPIFS()"]
  B["后端登记表 backends()"] --> M["service.MergeOpenAPI"]
  R["路由表 + AuthRule"] --> M
  FS --> M
  M -->|启动时生成一次| D["/docs/openapi.json"]
  D --> UI["/docs/ Swagger UI（swgui v5emb）"]
```

- 文件选择：由登记服务的描述符取所在文件路径（`iot/iam/v1/user_service.proto` → `iot/iam/v1/user_service.swagger.json`），同一文件只读一次；`internal_service`、`events`、`errors`、`types`、`testing` 不在登记表中，自然排除。
- 合并规则（设计第 8.7 节）：
  - `paths` 取并集，同一路径同一方法重复即启动失败；只保留 `operationId`（`<服务>_<方法>`）对应已登记服务方法的操作，与路由表逐条对应（HTTP 方法与路径骨架一致，每条路由恰好出现一次），否则启动失败；
  - 路径参数与路径中的占位符一一对应：http 注解中只匹配字面量的变量（`{name=account}`、`{account.name=account}`、`{security_policy.name=securityPolicy}`）展开后没有占位符，生成器仍输出其必填路径参数，合并时删除（字段路径按 JSON 名换算）；其余不对应占位符的路径参数、或没有参数的占位符即启动失败；
  - `definitions` 取并集，同名定义内容必须相同，否则启动失败；补充统一错误体 `ErrorBody`（`{code, reason, message, requestId, details}`），每个操作加 `default` 响应引用它；
  - `tags` 只保留已登记服务；`securityDefinitions` 与默认 `security` 取各文件的 `openapiv2_swagger`，各文件不一致即启动失败；
  - 每个操作按 AuthRule 写入 `security`：匿名为 `[]`；其余按允许的主体类型（未声明时按 API-121 默认 USER 与 APP）列出 `BearerAuth`（USER）与 `AccessKeyAuth`（APP），使文档与实际认证形态一致；
  - `info` 取平台标题与构建版本。
- Swagger UI：`swgui/v5emb` 内嵌静态资源，显式关闭其 `Proxy`（它会用 `http.DefaultTransport` 原样转发 `?proxy=<url>`，绕过 `pkg/egress`；SEC-72：服务内不发起出站请求），由回归测试 `TestRegisterDocsNoProxy` 守护；只提供 Bearer 调试，AK/SK 需要签名，无法在浏览器中在线调用（安全方案描述中说明）。
- `/docs/` 下只接受 GET / HEAD，其余返回 405 `METHOD_NOT_ALLOWED`（统一错误体）；`/docs/` 下页面与内嵌资源以外的路径返回 404 `ROUTE_NOT_FOUND`（统一错误体）；指标与追踪的 route 统一记为 `/docs/`。

依赖登记（DEP-10）：

| 依赖 | 版本 | 用途 | 许可证 | 维护状态 | 备选方案 | 引入的模块 |
|---|---|---|---|---|---|---|
| `github.com/swaggest/swgui` | v1.8.9 | Swagger UI 静态资源与页面（`v5emb`，内嵌 swagger-ui v5.32.8） | Apache-2.0 | 活跃，最近发布 2026-07-08（`go list -m`） | 自行 `go:embed` swagger-ui 发行包（需自行跟进上游版本与安全修复）；CDN 版本（生产引入外部资源，不采用） | `services/apigw` |
| `github.com/vearutop/statigz`（间接） | v1.4.0（swgui 声明的版本，MVS 选定；最新为 v1.5.0） | swgui 内嵌资源的预压缩静态文件服务，编入二进制 | MIT | 最近发布 v1.5.0（2025-04-09），master 最近提交 2025-10-04（`go list -m github.com/vearutop/statigz@latest` / `@master`），超过 12 个月无发布或提交，不满足评审清单「维护状态」一项。评审说明：作为 swgui `v5emb` 的传递依赖引入，版本由 swgui 的 go.mod 决定（v1.4.0）；约 1k 行纯 Go，只为内嵌静态资源提供预压缩文件服务，不发起出站请求、不执行外部脚本；许可证与漏洞检查见 2.3；随 swgui 升级跟进，swgui 更换或放弃该依赖时随之移除 | — | `services/apigw` |
| `github.com/andybalholm/brotli`（间接） | v1.2.6（模块图选定） | 只被 statigz 的测试引用，`go list -deps ./cmd/apigw` 确认不编入二进制，仅出现在 go.mod 的 indirect 中 | MIT | 活跃，最近发布 2026-11-09 | — | `services/apigw` |

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw：`features.api_docs = true` 时北向新增 `/docs/openapi.json`、`/docs/`；默认关闭，行为不变 |
| API / proto | iam 11 个对外 proto 新增文件选项（只影响生成的 OpenAPI 文档与描述符中的选项），`ip_allowlist` 注释修正；`buf breaking` 不受影响 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无新增配置键（`features.api_docs` 由 T1 定义）；本地开启由 T6 的 `configs/apigw.yaml` 完成 |

### 1.5 风险与回滚

- 合并失败会阻止 apigw 启动（只在开启 `features.api_docs` 时执行），这是有意的 fail-fast：文档与路由表不一致时在发布前暴露。
- 回滚：关闭 `features.api_docs` 即不再合并与注册；或回退本次提交。

### 1.6 验证方式

- `make proto` 后再次执行无差异（生成结果稳定）；`make check-generated` 的等价检查通过（重新生成后与 `api/gen` 无差异）；`buf lint`、api-linter 通过。
- service 单测：合并排除未登记服务、路径冲突与定义冲突即失败、匿名操作 `security: []`、按主体类型的安全要求、路由表与文档一一对应（方法与路径骨架）、路径参数与占位符一一对应、`ErrorBody` 与 `default` 响应；处理器的方法限制、未知路径 404、Content-Type、route 回填、不代理出站请求。
- 装配集成测试：开启开关后 `/docs/openapi.json` 只含已登记路由（与路由表逐条比对），`/docs/` 返回 Swagger UI 页面与静态资源；关闭时 404 `ROUTE_NOT_FOUND`。
- apigw 与 api 模块的 golangci-lint、`-race` 单测、`make test-integration` 中 apigw 的装配集成测试。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `api/openapi.go`、`api/openapi_test.go` | `//go:embed gen/openapi` 与 `OpenAPIFS()`（以 `gen/openapi` 为根） |
| 新增 | `services/apigw/internal/service/openapi.go`、`openapi_test.go` | `MergeOpenAPI`：按登记服务选文件、合并与校验（与路由表逐条对应：方法与路径骨架 `pathSkeleton`；路径参数与占位符一一对应 `pathParameters`，删除只匹配字面量的变量的参数）、按 AuthRule 写 `security`、`ErrorBody` 与 `default` 响应；合成描述符与文档覆盖成功路径（含同名 tag 去重、单例路径的参数删除）与各项可达的校验失败分支（含路径漂移、未知路径参数、占位符缺参数、字面量变量字段不存在）；`TestErrorBodySchemaMatchesHTTPX` 校验 `ErrorBody` 定义与 `httpx.ErrorBody` 的 JSON 字段一致 |
| 新增 | `services/apigw/internal/service/docs.go`、`docs_test.go` | `RegisterDocs`：`/docs/openapi.json` 与 swgui `v5emb`（显式 `Proxy: false`），只接受 GET / HEAD，页面与内嵌资源以外的路径返回 404 `ROUTE_NOT_FOUND`（`knownAsset`），route 统一为 `/docs/`；子测试逐条覆盖页面、资源、405、404 与指标，`TestRegisterDocsNoProxy` 断言 `?proxy=<url>` 不发起出站请求 |
| 新增 | `services/apigw/server/register_docs_test.go`、`register_docs_integration_test.go` | 真实内嵌文档与后端登记表的合并（操作与路由表一一对应、每个操作的 `in: path` 参数集合等于路径中的占位符集合（含 `/api/v1/account*`、`/api/v1/securityPolicy`）、各类操作的 `security`、`$ref` 完整）；完整北向链路的端点、405、指标 route 与关闭时 404 |
| 修改 | `services/apigw/server/register_docs.go` | 替换 T1 桩：`features.api_docs` 为 true 时启动时合并（失败即启动失败）并注册 `/docs/` |
| 修改 | `api/proto/iot/iam/v1/*_service.proto`（11 个） | 文件级 `openapiv2_swagger`（标题、版本、`BearerAuth` 与 `AccessKeyAuth` 安全方案、默认 `BearerAuth`）；`app_service.proto` 的 `ip_allowlist` 注释改为「由 apigw 在签名校验通过后判定」 |
| 修改 | `api/buf.gen.yaml` | protoc-gen-openapiv2 增加 `expand_slashed_path_patterns=true`（见 2.2） |
| 修改 | `api/gen/go/iot/iam/v1/*_service.pb.go`（11 个）、`api/gen/openapi/iot/iam/v1/*_service.swagger.json`（11 个） | `make proto` 生成 |
| 修改 | `services/apigw/go.mod`、`go.sum`、`go.work.sum` | 新增 swgui 依赖（`make tidy`） |
| 修改 | `docs/standards/api-design.md` | API-150 的生成选项增加 `expand_slashed_path_patterns=true` |
| 修改 | `docs/design/apigw.md` | 第 18 节编号：T5 = 0042、T4 = 0043（正文、Mermaid 图与表格；任务内容不变）；同步 2.2 中的实现差异：§8.1 第 10 行补 `/docs/` 只接受 GET / HEAD（其余 405）；§8.7「合并」改为与实现一致（`expand_slashed_path_patterns`、与路由表逐条对应含路径骨架、路径参数与占位符一一对应、`info.title` 常量、每个操作按主体类型写入 `security`、`consumes` / `produces` 一致性）；D12 改为按主体类型写入 `security` 并说明 `expand_slashed_path_patterns`；§16 service 单测一行的 OpenAPI 合并用例 |
| 新增 | `docs/0042-apigw-openapi-swagger-ui.md` | 本记录 |

### 2.2 与计划的偏差

- **编号顺序**：设计第 18 节原定 T4 = 0042、T5 = 0043；实际 T5 先于 T4 执行，按「取 `docs/` 下现有最大编号加 1」的规则，T5 使用 0042，T4 改用 0043。已同步修改设计第 18 节的编号（只改编号，任务、依赖与文件归属不变）。
- **越出文件归属：`api/buf.gen.yaml` 与 API-150**：原生成选项把 `{name=users/*}` 输出为 `/api/v1/{name}`，iam 各文件的 `GET /api/v1/{name}`、`DELETE /api/v1/{name}`、`POST /api/v1/{name}:disable` 等跨文件重复（Swagger 2.0 的路径键不含变量模式），按设计第 8.7 节「paths 重复即启动失败」无法合并。根因在生成器输出，采用 protoc-gen-openapiv2 自带的 `expand_slashed_path_patterns=true`（`/api/v1/users/{user}`、`/api/v1/apps/{app}/accessKeys/{accessKey}`），65 个操作的路径全部唯一，grpc-gateway 的实际路由不变（Swagger UI 发出的 `/api/v1/users/<id>` 仍匹配 `{name=users/*}`）。这一改动只影响生成的 OpenAPI 文档，`buf breaking` 通过；同步更新 API-150 列出的生成选项。没有在 apigw 中改写路径，因为那等于自己实现一遍生成器已有的展开逻辑。
- **单例路径的路径参数**：`expand_slashed_path_patterns=true` 会把只匹配字面量的变量（`{name=account}`、`{account.name=account}`、`{security_policy.name=securityPolicy}`）展开成没有占位符的路径（`/api/v1/account`、`/api/v1/securityPolicy`），但仍输出对应的必填 `in: path` 参数，6 个操作因此违反 Swagger 2.0「路径参数必须对应路径段」的要求。生成文件与 `buf.gen.yaml` 保持不变（API-152），由合并步骤按路由模板识别这类变量（模式不含 `*`），把字段路径按 JSON 名换算后删除对应参数；其余不对应占位符的路径参数、或没有参数的占位符即启动失败。
- **`security` 按主体类型写入**：设计第 8.7 节只要求匿名操作写入 `security: []`；实现同时按 AuthRule 的 `principal_types`（未声明时按 API-121 默认 USER 与 APP）为每个操作写入 `BearerAuth` / `AccessKeyAuth`，否则文件级默认值会把只接受用户的写操作也标成可用 AK/SK、或把接受应用的读操作标成只能用 Bearer。仍只依据 proto 注解（API-152）。只接受 SERVICE 主体的非 internal 方法在北向没有可用认证方式，合并时报错。
- **路由表交叉校验**：除设计列出的规则外，合并结果须与路由表逐条对应（`operationId` = `<服务>_<方法>`，HTTP 方法一致，变量展开后的路径骨架一致，每条路由恰好一个操作），因此内嵌的 swagger 与内嵌的 Go 描述符不一致时网关启动失败。两者相对 proto 源文件都过期（忘记 `make proto`）的情况由 CI 中的 `make check-generated` 发现。
- **`info.title`**：设计写「取 apigw 配置与构建版本」，但 `conf` 归 T1 且没有标题配置；标题使用常量 `Starling API`，版本取 `buildinfo.Version`。
- **依赖维护状态例外**：间接依赖 `vearutop/statigz` 超过 12 个月无发布或提交，不满足依赖评审清单「最近 12 个月内有发布或提交」；评审说明见 1.3 依赖登记表，随 swgui 升级跟进。

- **评审修复要点**：合并增加路径参数与占位符一一对应（`pathParameters`）、文档路径与路由表路径骨架比对（`pathSkeleton`）；`/docs/` 下未知路径由 Swagger UI 的默认响应改为统一错误体 404 `ROUTE_NOT_FOUND`（`knownAsset`）；swgui 显式 `Proxy: false` 并加回归测试；新增 `ErrorBody` 与 `httpx.ErrorBody` 的一致性测试；补齐合并失败分支与同名 tag 去重用例，测试改为表驱动子测试；依赖登记补 statigz 维护状态例外与 `go-licenses` / `govulncheck` 结果；为满足 lint 复杂度上限，把操作的参数、`security` 与 `default` 响应改写拆到 `rewriteOperation`。

以上与设计不同的各项（`expand_slashed_path_patterns`、按主体类型写入 `security`、路由表交叉校验、`info.title`）已同步到设计 §8.1、§8.7、D12、§16。

### 2.3 验证结果

- `make proto`：生成成功。`make check-generated` 的提交前等价检查：它会先 `make proto`，再要求 `api/gen` 与错误码文档对 HEAD 无差异，所以只有提交后才能直接运行。提交前做了两项等价检查：一是再次执行 `make proto` 后，`git diff -- api/gen docs/api/error-codes.md` 的哈希不变，说明工作树中的生成文件就是当前 proto 的生成结果；二是把 `api/proto`、`buf.yaml`、`buf.lock`、`buf.gen.yaml` 复制到 `tmp/` 下执行 `buf generate`，与 `api/gen` 做 `diff -r`，结果无差异。`api/gen` 下没有新增的未跟踪文件。
- `cd api && buf breaking --against '../.git#branch=main,subdir=api'`：通过；`make lint-proto`（buf lint、buf format、api-linter、reason 唯一）：通过。
- 合并结果核对：11 个文件共 65 个操作，路径与方法无重复，同名定义内容一致；`InternalService` 的文件不被读取；每个操作的 `in: path` 参数集合等于路径中的占位符集合（`/api/v1/account`、`/api/v1/account:changePassword`、`/api/v1/account:revokeSession`、`/api/v1/securityPolicy` 的 6 个操作的字面量变量参数已删除，`TestRegisterDocs` 断言）。
- `go test -race ./internal/service/`（`services/apigw`）：通过；`addTag`、`withDefaultResponse`、`fileOptions`、`jsonEqualMaps`、`pathParameters`、`literalVars`、`jsonFieldPath` 覆盖率 100%，`openapi.go` 未覆盖的只有不可达的编码失败与 `jsonEqual` 解析失败分支。
- `go test -race -tags integration ./...`（`services/apigw`，含 testcontainers Valkey）：全部通过，其中 `TestDocsEndpoints`（含 `/docs/` 下未知路径 404 `ROUTE_NOT_FOUND`）、`TestDocsDisabled` 覆盖完整北向链路。
- `go-licenses check ./... --disallowed_types=forbidden,restricted`（`services/apigw`，与 `make license-check` 相同参数）：通过。
- `govulncheck ./...`（`services/apigw`）：swgui、statigz 及其他第三方导入包无漏洞；报告一个可达的标准库漏洞 GO-2026-6859（`net/http@go1.27.3`，修复于 go1.27.4），与本次依赖无关，属工具链版本问题；另有一个 required module 中的漏洞代码不可达。
- `make test-integration`（全部模块，`-race -tags integration`）：通过，无失败用例；apigw `server` 包集成覆盖率 73.0%。
- `make ci`（在上一条之后执行）：通过（全部模块 golangci-lint 0 issues、lint-proto、lint-arch、actionlint、lint-tidy、docs-lint（Mermaid 217 个图）、`-race -shuffle` 单测、cover-check（pkg 96.32%、apigw biz 98.69%、iam biz 98.26%）、gitleaks 无泄露）。cover-diff 合并单元与集成测试覆盖率：变更行覆盖率 97.02%（358/369，要求 ≥ 80%）；`internal/service/docs.go` 100%、`openapi.go` 97.52%、`register_docs.go` 85.71%。

### 2.4 遗留问题与后续事项

- `configs/apigw.yaml` 中开启 `features.api_docs`、compose 与 e2e 由 T6 完成。
- 生产是否开放 `/docs/` 仍待设计第 19 节 Q3 决定（默认关闭）。
- ZAP 对聚合文档的扫描（G-N-4）、OpenAPI 3 转换（G-N-5）不在本任务范围。
- 标准库漏洞 GO-2026-6859（`net/http`，修复于 go1.27.4）：全仓 Go 版本需升级到 go1.27.4（`go.work` 与各模块 go.mod），另行处理，不在本任务范围。
- 间接依赖 `vearutop/statigz` 超过 12 个月无发布或提交：随 swgui 升级跟进，swgui 更换或放弃该依赖时随之移除。
