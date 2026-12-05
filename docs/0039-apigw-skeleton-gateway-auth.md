# 0039 P1 apigw T1：服务骨架、转码、认证、内部令牌、错误与日志

| 项目 | 内容 |
|---|---|
| 编号 | 0039 |
| 日期 | 2026-12-05 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [apigw 设计文档](design/apigw.md) §4、§5.1、§5.3、§7.2、§8.1～§8.4、§10、§14、§15、§16、§18（T1）；[ADR-0018](adr/0018-grpc-gateway-and-google-aip.md)、[ADR-0025](adr/0025-iam-login-identity-and-tenant-routing.md)、[ADR-0027](adr/0027-internal-principal-token-keys.md)；上一份改动记录 [0038](0038-pkg-apigw-prereq.md)（P-B） |

## 一、计划

### 1.1 背景与目标

apigw 设计（0037）把实现拆成 P-B 与 T1～T6，P-B（0038）已提交。T1 新建 `services/apigw` 模块，交付能独立运行的网关骨架：按后端登记表把 iam 的 65 条对外路由经 grpc-gateway 转码到 iam；用户访问令牌（JWKS）认证与匿名路由；按目标后端受众签发内部主体令牌（没有认证结果时 fail closed）；出站 metadata 白名单；客户端 IP 还原、截止时间、413、405、CORS、安全头；统一错误体与英文模板；完整访问日志；就绪闸门；全部 `iot_apigw_*` 指标的定义与预置。T2～T5 的能力（吊销与封禁、代租户、AK/SK、限流与幂等、OpenAPI）只提供设计规定的桩，由各自任务替换 `register_*.go`。

### 1.2 范围

- 做（文件归属以设计第 18 节 T1 行为准）：
  - 模块：`services/apigw/go.mod`、`go.work` 登记（archcheck 对 `services/*` 自动匹配，无需改依赖矩阵）。
  - `cmd/apigw/main.go`：`serve` / `version` / `probe` 与 `server.Commands()`（`revocation reset-epoch` 桩），不注册 `migrate`。
  - `conf`：设计第 10 节的全部配置键、默认值与校验（含 T2～T5 使用的键），`SecretPolicy`、`DevSecretFingerprints`、`LoadConfig`。
  - `server`：`server.go`、`infra.go`（Valkey 客户端、内部令牌密钥集与两个受众的签发器、`RemoteJWKS`、`iam_internal` 连接）、`backends.go`（iam 11 个对外服务）、`wire.go`（stages 结构与钩子调度）、`http.go`（第 4 节管线）、`components.go`（JWKS 后台刷新、就绪闸门）；`register_{revocation,aksk,limits,docs}.go` 桩、`cmd_revocation.go` 桩；`server_integration_test.go`。
  - `internal/biz`：`route.go`（路由表、匿名限流类别）、`auth.go`（凭据选择、JWT 判定顺序、用户主体构造、认证结果标签）、`errors.go`、`ports.go`、`generate.go` 与 `mock/mock_ports.go`。
  - `internal/data`：`usertoken.go`（`RemoteJWKS` + `UserTokenVerifier` 适配）、`metrics.go`（第 14 节全部 `iot_apigw_*` 指标、记录方法与预置 0）。
  - `internal/service`：`clientip.go`（+ fuzz）、`deadline.go`、`gateway.go`（ServeMux 与认证中间件）、`routes.go`（`BackendSpec` / `BuildRoutes`、`replayable` 计算 + fuzz）、`outbound.go`（按受众的 TokenSource、metadata 白名单、stats 探针）、`jwks.go`、`messages.go`。
- 不做：
  - T2～T5 的能力：吊销、uv、纪元、租户封禁、代租户改写与审计、AK/SK、分层限流、幂等、OpenAPI 与 Swagger UI；
  - 部署接入与可观测资产（compose、Valkey ACL、NATS 授权、`configs/apigw.yaml`、`.env.example`、看板、告警、SLO、runbook、e2e，属于 T6）。

### 1.3 方案要点

1. **请求管线**（设计第 4 节）：`RequestID → Tracing（只用 TraceContext 传播器）→ Metrics（北向专用桶）→ AccessLog（app.AccessLogger，INFO）→ Recover → SecurityHeaders → CORS → ClientIP → IP 限流（T4 钩子，T1 空操作）→ BodyLimit → Deadline → http.ServeMux`。`ServeMux` 只注册 `/.well-known/jwks.json`、`/api/`（grpc-gateway）、`/docs/`（T5 钩子，T1 不注册），其余返回 `ROUTE_NOT_FOUND`。
2. **路由表**：`service.BuildRoutes(backends())` 从全局 proto 注册表取服务描述符，逐方法校验（非流式、有 AuthRule、非 internal、有 `google.api.http` 且不用 `additional_bindings` / `custom` / `response_body`），以「HTTP 方法 + 规范化模板」为键建立只读表；值含 RPC 全名、后端、匿名、匿名限流类别、权限码、`audit`、`replayable`（递归检查响应消息中非 `INPUT_ONLY` 的 `SENSITIVITY_SECRET` 字段，按消息全名去重防循环）。
3. **认证中间件**（`runtime.WithMiddlewares`，位于 httpx 路由回填之后）：以 `r.Method + httpx.GatewayRoute(ctx)` 查表，查不到为 `INTERNAL`；匿名路由删除凭据头、写入匿名标记；其余按凭据选择（缺凭据或 Bearer 与 AK 头并存为 `UNAUTHENTICATED`）走 JWT（biz `Authenticator`：`Verify` → T2 的 `UserGuard`）或 AK/SK（T3 钩子）；随后限流（T4 钩子），把认证结果放入私有 ctx 键并删除凭据类请求头。
4. **出站**：每个后端一个 `grpcx.Dial` 连接（`max_attempts = 1`），TokenSource 按 ctx 中的认证结果签发：主体 → 按受众签发内部主体令牌；匿名标记 → 该受众的 apigw 服务令牌；都没有 → `INTERNAL`，计数 `outbound_token_errors{reason="no_auth_result"}` 并写 ERROR 日志。另挂出站 metadata 白名单拦截器与 stats 探针（记录 `OutPayload` / `InTrailer`，供 T4）。
5. **桩**（fail closed）：`UserGuard` 桩对带 `X-Tenant-Id` 的已认证请求返回 403 `TENANT_MISMATCH`，其余返回 503 `UNAVAILABLE`（`Retry-After: 1`）；AK/SK 桩返回 `UNAUTHENTICATED`；限流与幂等为空操作；文档不注册；`apigw revocation reset-epoch` 返回「未实现」。
6. **就绪闸门**：只含路由表（构建成功即满足）与 JWKS 首次拉取成功；Valkey、NATS 不计入就绪，启动期间不可用也不让进程退出（T1 不连接 NATS）。JWKS 由后台组件 `RemoteJWKS.Run` 周期刷新。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 apigw 服务模块；iam 不变 |
| API / proto | 不改 proto；消费 iam 的生成代码、`iot.authn.v1`、`iot.common.v1`、`iot.apigw.v1` 错误原因 |
| 数据库 / 迁移 | 无（apigw 没有数据库） |
| 事件契约 | 无（T1 不连接 NATS，不订阅、不发布） |
| 配置 / 部署 | 新增 `services/apigw/conf`；部署接入在 T6 |

### 1.5 风险与回滚

- 新模块不被其他模块依赖，回滚即删除模块与 `go.work` 中的一行。
- 路由模板规范化与 `httpx.GatewayRoute` 必须一致，否则认证中间件查表失败返回 500：由全路由解析测试覆盖。

### 1.6 验证方式

- `services/apigw` 的 golangci-lint、`go test -race`（biz ≥ 70%）、fuzz 种子、`go test -tags integration ./server/...`（testcontainers Valkey、bufconn 假 iam、httptest JWKS；T1 不连接 NATS，不起 NATS 容器）。
- 集成用例：JWT 与匿名走通、白名单 metadata、伪造头、方法覆盖、form POST 405、`Grpc-Timeout` 无效、504 `TIMEOUT`（英文模板、访问日志 `error_reason`）、绕过认证中间件时后端收不到 `x-iot-principal`、InternalService 与 testing.v1 路径 404、就绪闸门、Valkey 或 NATS 不可用时仍能启动并就绪。
- `make lint`、`make docs-lint`、`make test`、`make cover-check`、`make cover-diff`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `go.work` | 登记 `./services/apigw` |
| 新增 | `services/apigw/go.mod`、`go.sum` | 模块 `github.com/linxin2429/Starling/services/apigw`，`replace` 指向 `../../api`、`../../pkg`；没有新增仓库外的第三方依赖（grpc-gateway、grpc、protobuf、genproto、prometheus、otel、gomock、testify、testcontainers 均为仓库已有依赖） |
| 新增 | `services/apigw/cmd/apigw/main.go` | `serve` / `version` / `probe` 与 `server.Commands()`；不注册 `migrate` |
| 新增 | `services/apigw/conf/conf.go`、`conf_test.go` | 设计第 10 节全部配置键、默认值与校验；`Backend(name)` 补齐后端默认值；`SecretPolicy`、`DevSecretFingerprints`（`IOT_NATS_APIGW_PASSWORD`、`IOT_VALKEY_APIGW_PASSWORD`）、`LoadConfig`；`MinRetryWindow`（按退避抖动下限计算的累计重投） |
| 新增 | `services/apigw/server/server.go` | `Serve`、`New`、`Register`、`Run`、`HTTPAddr`、`AdminAddr` |
| 新增 | `services/apigw/server/infra.go`、`infra_test.go` | Valkey 客户端（不连通）、内部令牌密钥集与两个受众的签发器和服务令牌源、`RemoteJWKS`（带拉取指标）、`iam_internal` 连接（复用受众 `iot-internal-iam` 的服务令牌源）；单测覆盖 `principal_token.ttl = 10s` 时装配成功 |
| 新增 | `services/apigw/server/backends.go` | 后端登记表：iam 的 11 个对外服务 |
| 新增 | `services/apigw/server/wire.go` | 路由表、错误目录、`stages` 与阶段钩子调度、grpc-gateway 与后端连接（TokenSource、出站白名单、stats 探针） |
| 新增 | `services/apigw/server/http.go` | 第 4 节北向处理链与 ServeMux（JWKS、`/api/`、其余 `ROUTE_NOT_FOUND`），北向专用耗时桶 |
| 新增 | `services/apigw/server/components.go` | JWKS 后台刷新组件；就绪闸门（路由表、JWKS 首次拉取成功） |
| 新增 | `services/apigw/server/register_{revocation,aksk,limits,docs}.go` | T2～T5 的桩：状态判定 fail closed（503，带 `X-Tenant-Id` 为 403），AK/SK 返回 401，限流与幂等空操作，文档不注册 |
| 新增 | `services/apigw/server/cmd_revocation.go` | `revocation reset-epoch` 桩（返回「未实现」） |
| 新增 | `services/apigw/server/backends_test.go`、`cmd_revocation_test.go` | 路由表（65 条、匿名类别、一致性）、全路由解析与 form POST 405、方法覆盖；子命令桩 |
| 新增 | `services/apigw/server/server_integration_test.go` | 装配集成测试（testcontainers Valkey、bufconn 假 iam、httptest JWKS）；Valkey 不可用、NATS 不可用时仍能启动、就绪并处理请求 |
| 新增 | `services/apigw/internal/biz/{route,auth,errors,ports,generate}.go`、`mock/mock_ports.go` 与测试 | 路由表与匿名限流类别；凭据选择、JWT 判定顺序、用户主体构造、认证结果标签；apigw 产生的全部错误原因；`UserTokenVerifier`、`UserGuard` 端口 |
| 新增 | `services/apigw/internal/data/{usertoken,metrics}.go` 与测试 | `RemoteJWKS` + `authn.UserTokenVerifier` 适配；第 14 节全部 `iot_apigw_*` 指标、记录方法与预置 0 |
| 新增 | `services/apigw/internal/service/{clientip,deadline,gateway,routes,outbound,jwks,messages}.go` 与测试 | 客户端 IP 还原（+ `FuzzClientIP`）、截止时间、认证中间件、`BuildRoutes` 与 `replayable`（+ `FuzzRouteTemplate`）、按受众的 TokenSource、出站白名单与 stats 探针、北向 JWKS、英文模板 |
| 修改 | `docs/design/apigw.md` | 第 5.6、9、10、12 节：`apigw-dom-token` 默认 MaxDeliver 改为 500，累计重投按退避抖动下限计算；租户事件重投时长改为约 1～2 小时；第 15 节 `infra.go` 不连接 NATS（见 2.2 第 9、11 条） |
| 修改 | `docs/0039-apigw-skeleton-gateway-auth.md` | 本记录 |

### 2.2 与计划的偏差

1. **后端配置经 `conf.Config.Backend(name)` 读取**：配置文件或环境变量只给出 `backends.<名>.target` 时，koanf 按条目整体解码 map，`DefaultConfig` 中该条目的 `timeout`、`max_attempts` 会丢失（`conf_test` 复现）。因此 `max_attempts` 的校验改为「只能为 1（可省略）」，使用时由 `Backend` 固定为 1 并补齐 grpcx 默认的 `timeout`、`keepalive_time`。行为与设计第 10 节「`max_attempts` 强制为 1」一致。
2. **模板规范化未复用 httpx 的同一函数**：`httpx` 只导出 `GatewayRoute(ctx)`，规范化正则未导出，`service.NormalizeTemplate` 使用相同的正则；`TestGatewayResolvesEveryRoute` 对 iam 全部 65 条路由断言两者一致（任何不一致都会让认证中间件查表失败）。不为此回改 pkg。
3. **`BuildRoutes` 从方法描述符读取 AuthRule**：与 `grpcx.LookupAuthRule` 对全局注册表的解析相同；改为读传入描述符的选项，使启动校验的每个失败分支都能用合成描述符测试（`BuildRoutesFrom`）。
4. **`iam_internal` 连接在 T1 的 `infra.go` 创建**：T2（`ListTenantStates`）与 T3（`ResolveAccessKey`）共用，`infra.go` 只在 T1 修改，因此由 T1 建立（复用 `openTokens` 为受众 `iot-internal-iam` 创建的 apigw 服务令牌源），T2 / T3 直接使用 `w.infra.iamInternal`。
5. **biz 的错误集中定义**：`biz/errors.go` 一次定义 apigw 自身会产生的全部错误原因（含 T2～T4 使用的 `SESSION_REVOKED`、`TENANT_DISABLED`、`APP_IP_DENIED` 等），与错误目录、proto 一致性测试放在同一处；`ErrTenantUnknown` 以原因标记与其他 `UNAVAILABLE` 区分（`biz.IsTenantUnknown`），供 `tenant_unknown` 指标标签使用。
6. **装配的测试替换项**：`server` 内部增加未导出的 `registerOptions`（bufconn 拨号选项、钩子执行后替换 `stages`、取得后端连接），只供模块内集成测试使用，`New` / `Register` 的公开签名不变。
7. **就绪闸门的 JWKS 检查在首次成功后保持通过**：之后的拉取失败由 `RemoteJWKS` 在 `max_stale` 内沿用旧数据，并由 `IotApigwJWKSStale` 告警（设计第 14 节「首次拉取成功」）。
8. **服务令牌的提前刷新时长**取 `min(15s, principal_token.ttl / 4)`：`principal_token.ttl` 允许小于默认的 60 秒，固定 15 秒会让较短的 ttl 无法创建令牌源。`iam_internal` 连接使用同一个令牌源，不另建固定提前 15 秒的令牌源（`infra_test` 以 ttl = 10s 回归）。
9. **未在设计中给出的细节**：吊销与租户状态生效延迟 histogram 的桶取 `{0.1 … 1200}` 秒（覆盖到 `revocation.entry_ttl`，帮助文本按 OBS-14 说明自定义桶）；`cache.pool_size` 显式配置时须大于两个消费者的并发之和（为 0 时使用 go-redis 默认值）；`apigw-dom-token` 的累计重投按 `mq.Backoff` 抖动下限（名义延迟的 50%）计算，默认 MaxDeliver 500 时为 1243.5 秒 ≥ 20 分钟；设计第 9、10 节同步更新；同时携带 Bearer 与 AK 头计入 `auth="jwt", result="missing"`。
10. **Valkey 开发口令按约定值登记指纹**：`IOT_NATS_APIGW_PASSWORD` 与 `IOT_VALKEY_APIGW_PASSWORD` 两项指纹都已在 T1 登记。`.env.example` 中的 Valkey 口令由 T6 加入，T1 按命名约定值 `dev-valkey-apigw` 登记；`conf_test` 在该变量出现前用约定值比对，出现后改用实际值并要求与约定值一致，同时保留双向一致（没有过期条目）与生产拒绝（`nats.password`、`cache.password`）的检查。`configs/apigw.yaml` 与 compose 注入方式的加载及生产拒绝用例依赖 T6 的文件，由 T6 在其独占文件（如 `test/integration/apigw/**`）中完成。
11. **T1 不连接 NATS**：设计第 15 节目录说明原把 NATS 连接与 `VerifyStreams` 归入 `infra.go`；T1 改为不连接 NATS，以满足第 12、14 节「启动期间 NATS 失败不让进程退出、能就绪」（第 16 节对应集成用例 `TestNATSDownKeepsReadiness`）。T1 本身没有消费者、不发布消息。T2 的 `apigw-dom-token` / `apigw-dom-tenant` 消费者组件在 Run 内按 1s 起、上限 30s 退避执行 `mq.Connect` 与 `VerifyStreams`（连接与组件都经 `register_revocation.go` 钩子返回，不改 `infra.go`）；代租户审计发布器在连接建立前按设计返回 503。实现时可以循环调用 `mq.Connect`，也可以先在 pkg/mq 增加非阻塞连接选项。设计第 15 节 `infra.go` 一行同步修改；`conf.nats` 的键、默认值、校验与口令指纹保持不变，供 T2 直接使用。
12. **JWKS 不可用带 `Retry-After: 1`**：JWT 路径（`data.UserTokens.Verify`）与北向 `/.well-known/jwks.json` 在 JWKS 不可用（`UNAVAILABLE`）时补充 `retry_after_seconds = 1`，按设计第 8.4 节输出 `Retry-After`；其余错误原样返回。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `cd services/apigw && golangci-lint run ./...`（含 `integration` 构建标签） | 0 issues |
| `cd services/apigw && go test -race -shuffle=on -count=1 -cover ./...` | 全部通过；biz 100%、data 100%、conf 100%、service 99.7%；`TestValidateErrors` 每个用例按只出现在目标校验中的错误片段断言，覆盖复合条件的各子条件与边界；`TestMinRetryWindow` 覆盖 MaxDeliver 482 不通过、483 通过 |
| `go test -run '^$' -fuzz FuzzClientIP -fuzztime 20s`、`-fuzz FuzzRouteTemplate -fuzztime 15s`（`internal/service`） | 通过（约 72 万次与 66 万次执行，无失败） |
| `cd services/apigw && go test -race -count=1 -tags integration ./...` | 全部通过：JWT 与匿名到 bufconn 后端（metadata 只有白名单项，内部令牌由 apigw 按 kid 签发、受众 `iot-internal-iam` 验签通过）、桩 fail closed、form POST 到 `/api/v1/users:batchGet` 返回 405、方法覆盖不改变 RPC、`Grpc-Timeout: 1n` / `1H` 无效（后端截止时间等于 `gateway.request_timeout`）、413、504 `TIMEOUT`（英文模板，访问日志 `error_reason = TIMEOUT`）、绕过认证中间件时后端收不到调用且计 `outbound_token_errors`、InternalService 与 testing.v1 路径 404、北向 JWKS、就绪闸门（JWKS 不可用时 JWT 请求与北向 JWKS 返回 503 且 `Retry-After: 1`）、Valkey 不可用与 NATS 不可用时启动后就绪并处理请求、启动失败路径 |
| `make lint-arch`、`GOWORK=off go mod tidy -diff`、`go work sync` | 通过，`go.work.sum` 与其他模块无变化 |
| `make ci`（lint、docs-lint、test、test-scripts、cover-check、cover-diff、secrets） | 全部通过（全部模块 golangci-lint 0 issues、buf / api-linter、archcheck、actionlint、tidy 检查；全部模块 `-race` 单测；`services/apigw/internal/biz/` 覆盖率 100%；gitleaks 无泄露） |
| `make docs-lint` 的三项（markdownlint、Mermaid 渲染校验、改动记录命名） | 通过 |
| `make test-integration` | 全部模块通过（含 `services/iam/server` 与 `test/integration/iam`）；`services/apigw/server` 集成覆盖率 73.4%（`-coverpkg=./...`） |
| `make ci`（在 `make test-integration` 之后执行，`cover-diff` 合并全部模块单元与集成覆盖率） | 退出码 0；变更行覆盖率 93.60%（1156/1235，基线 main）；`services/apigw/internal/biz/` 100%（67/67） |

### 2.4 遗留问题与后续事项

- T2：在 Run 内退避建立 NATS 连接并校验 DOMAIN / DLQ stream（见 2.2 第 11 条），补充「NATS 停止 → 启动、就绪、恢复后 durable 追平」的集成用例。
- T6：在 `.env.example` 中加入 `IOT_VALKEY_APIGW_PASSWORD=dev-valkey-apigw`（取值须与 conf 登记的约定值一致）；`configs/apigw.yaml` 与 compose 加载用例、比较 iam 与 apigw 的 `user_token.ttl`（见 2.2 第 10 条）；observability.md 登记两个延迟 histogram 时，桶的说明与 `lagBucketsHelp` 一致。
- T2～T5 按设计替换 `register_*.go` 与 `cmd_revocation.go`；`stages` 的字段即各阶段的接入点（`userGuard`、`delegationAudit`、`accessKeys`、`ipLimit`、`limiter`、`idempotency`、`docs`）。
