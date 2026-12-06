# 0048 pkg：product 前置补强（调用方白名单、广播组件、DEKStore、HTTP 耗时路由选项、删除 tdx.FromTSL）（product P-C2）

| 项目 | 内容 |
|---|---|
| 编号 | 0048 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) D18、D19、D21、§8.2、§8.3、§10、§19（P-C2）、附录 A P-N-7；[0046](0046-product-design-and-contracts.md)；[iam 设计](design/iam.md) §8.3、§9.2；[apigw 设计](design/apigw.md) 附录 A G-N-6；ADR-0026、ADR-0033；TD-17；遗留 L-13 |

## 一、计划

### 1.1 背景与目标

product 设计（0046）的实现拆分中，P-C2 把 product 需要、目前只在 iam 内或 `pkg/iamclient` 内实现的能力抽取到 `pkg`，并完成两处 `pkg` 调整，T1 起的 product 任务依赖它：

- `pkg/authz`：调用方白名单 Authorizer（D18），从 iam `server/authorizer.go` 抽取；
- `pkg/mq/broadcast`：通用的 core 广播订阅组件（MQ-19 受控例外），从 `pkg/iamclient.Broadcast` 抽取，`pkg/productclient`（T5）以组件名 `product-broadcast`、指标子系统 `productclient` 复用；
- `pkg/dekstore`：`crypto.DEKStore` 的 PostgreSQL 实现与 `tenant_data_key` 的 Go 迁移（L-13），从 iam `internal/data/dek.go` 抽取；
- `pkg/httpx`：`iot_http_request_duration_seconds` 的 `route` 取固定值 `*` 的选项（G-N-6 方案 b，D19）；
- `pkg/tdx`：删除 `FromTSL` 与 `TSL*` 常量（映射只在 `protocol/tsl`，TD-17、D21）。

### 1.2 范围

- 做：上述五项与单测；DEKStore 集成测试（testcontainers）；`pkg/iamclient.Broadcast` 改为 `pkg/mq/broadcast` 的薄封装（组件名 `iam-broadcast`、指标 `iot_iamclient_broadcast_*` 与帮助文本不变，iam 的广播单测断言不变）；`docs/standards/` 中对应条目（观测指标登记、MQ-19 实现说明、SEC-21 的 PG 实现、PG-48 / PG-76 的 Go 迁移例外、LAY-22 清单）。
- 不做：iam 改用 `pkg/authz` 调用方白名单与 `pkg/dekstore`（P-N-7，iam 的下一个改动）；apigw 切换到 `route` 固定值（product T6）；`pkg/productclient`（T5）；product 服务本身（T1 起）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph pkg
    CA["authz.CallerAuthorizer"] -->|"USER / APP"| AZ["authz.Authorizer"]
    BC["mq/broadcast.Broadcast"]
    DS["dekstore.Store + Migration"]
  end
  IAMC["iamclient.Broadcast（薄封装：iam-broadcast、iot_iamclient_broadcast_*）"] --> BC
  PC["productclient.Broadcast（T5：product-broadcast、iot_productclient_broadcast_*）"] -.-> BC
  PRODUCT["product server（T1）"] -.-> CA
  PRODUCT -.-> DS
  IAM["iam（P-N-7 改用）"] -.-> CA
  IAM -.-> DS
```

- **调用方白名单**（`pkg/authz/caller.go`）：`NewCallerAuthorizer(users *Authorizer, callers map[string][]string, methods []string, observe func(caller, method, result string))`。非 SERVICE 主体委托 `users`；SERVICE 主体按服务名查权限码集合（`authz.Set`），不采用 `Authorizer` 的「无 Scopes 即放行」。放行与拒绝都回调 `observe`，未登记的调用方以 `unknown` 回调。`Series()` 返回「已登记调用方与 `unknown`」×「内部方法全名」的全部组合，供服务预先输出 `result="denied"` 的 0 值序列。构造时校验权限码、调用方名（非空、不得为 `unknown`）、方法列表非空与回调非空。行为与 iam 现有实现一致（拒绝返回 `PERMISSION_DENIED`，metadata 带 `permission`）。
- **广播组件**（`pkg/mq/broadcast`）：`New(conn, logger, Config{Name, Subsystem, Description}, handlers, opts...)`；`Handler` 接口、`ErrIgnored`、结果与重置原因常量、`DecodeDomainEvent`（校验 ce-type、tenant 一致与载荷类型）都从 `pkg/iamclient` 平移，指标名为 `iot_<Subsystem>_broadcast_messages_total` / `_resets_total`，帮助文本由 `Description` 拼出（iam 取「iam 缓存失效广播」，与现有文本逐字相同）。`pkg/iamclient` 以类型别名与包装函数保留现有 API（`Handler`、`BroadcastOption`、`WithRegisterer`、`NewBroadcast`、`Broadcast`），`handlers.go` 不改。
- **DEKStore**（`pkg/dekstore`）：`New(service string, pool, platform *db.DB, clk, ids)`，写入者为 `system:<service>`；每个方法在独立连接池上自开 `WithTenant` 短事务，`ListStale` 用平台池 + `AsPlatform` 只读事务，未配置平台池时返回 `ErrNoPlatformPool`；哨兵错误 `crypto.ErrDEKNotFound` / `ErrDEKExists`。`Migration(version, Roles{Platform})` 返回 goose Go 迁移：建表、唯一约束与索引、COMMENT、`db.EnableRLS`（租户策略 + 只对平台账号且 `app.bypass_rls = on` 时放行的平台策略）、平台账号在本表上只有 `SELECT`（先 `REVOKE ALL` 再 `GRANT SELECT`，`ListStale` 所需；重新包装经租户池 `UpdateWrapped`）。表结构与 iam 的 `tenant_data_key` 相同。
- **httpx**：`WithDurationRouteWildcard()` 使耗时 histogram 的 `route` 取 `*`；标签名集合与帮助文本不变，`iot_http_requests_total` 的 `route` 照常取路由模板。
- **tdx**：删除 `FromTSL`、`TSL*` 常量与 `TestFromTSL`；其余类型与预算 API 不变。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、apigw 经 `pkg/iamclient` 使用广播组件：API、组件名、指标名与帮助文本不变；日志文本改为通用表述并带 `component` 字段 |
| API / proto | 无 |
| 数据库 / 迁移 | 新增 `pkg/dekstore.Migration`（product T1 使用）；现有服务的迁移不变 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

- `pkg/iamclient` 的薄封装若改变了指标或组件名，会影响 iam / apigw 的看板与告警：由 iam 的广播单测（断言不变）与新增的指标名、帮助文本断言守护。
- `FromTSL` 删除前已确认仓库内无调用方。
- 回滚：还原本次提交；新增包尚无生产调用方。

### 1.6 验证方式

- `pkg` 模块 `go test -race -shuffle=on`（`authz`、`mq/broadcast`、`iamclient`、`dekstore`、`httpx`、`tdx`），pkg 覆盖率 ≥ 80%。
- `go test -tags integration ./dekstore/...`（RLS、平台策略、哨兵错误、迁移注释完整性）。
- iam、apigw 模块编译与相关单测通过（`iamclient` API 不变）。
- `golangci-lint` 对 `pkg` 零告警；`make ci`、`make test-integration`（pkg）在门禁阶段执行。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/authz/caller.go` | `CallerAuthorizer`、`NewCallerAuthorizer`、`CallObserver`、`Series()`；常量 `CallAllowed`、`CallDenied`、`UnknownCaller` |
| 新增 | `pkg/authz/caller_test.go` | 服务主体放行 / 拒绝都回调、通配权限、未登记与名为 `unknown` 的调用方归为 `unknown`、非服务主体委托且不回调、拒绝错误的 reason 与 metadata、`Series` 的组合与顺序、构造校验 |
| 新增 | `pkg/mq/broadcast/broadcast.go` | 通用 core 广播订阅组件：`Config{Name, Subsystem, Description}`、`New`、`WithRegisterer`、`Handler`、`ErrIgnored`、`Result*` / `Reset*` 常量、`DecodeDomainEvent` |
| 新增 | `pkg/mq/broadcast/broadcast_test.go` | applied / ignored（含包装的 `ErrIgnored`）/ invalid 计数、按 subject 分发、订阅确认后重置不计数、重连重置、slow consumer 只重置对应处理器、断开不重置、指标名与帮助文本、构造校验、Run 的订阅与确认失败、`DecodeDomainEvent` |
| 修改 | `pkg/iamclient/broadcast.go` | 改为 `pkg/mq/broadcast` 的薄封装：`Handler`、`BroadcastOption`、`Broadcast` 为类型别名，`NewBroadcast` / `WithRegisterer` 为包装函数，组件名 `iam-broadcast`、子系统 `iamclient`、帮助文本不变；`handlers.go` 未改 |
| 修改 | `pkg/iamclient/broadcast_test.go` | 断言不变；读取指标改为从注册表收集，slow consumer 与断开改经 NATS 连接的回调触发（原先直接访问组件内部字段与方法）；新增 `TestBroadcastMetricContract` 守护指标名与帮助文本 |
| 新增 | `pkg/dekstore/dekstore.go` | `Store`（`crypto.DEKStore` 的 PG 实现）、`New`、`Table`、`MaxListLimit`、`ErrNoPlatformPool` |
| 新增 | `pkg/dekstore/migration.go` | `Roles`、`SchemaUp`、`SchemaDown`、`Migration` |
| 新增 | `pkg/dekstore/dekstore_test.go` | 假驱动单测：读写流程、写入者与参数、哨兵错误、`ListStale` 的上限与只读事务、参数非法不访问库、驱动错误包装、迁移 SQL 与参数校验 |
| 新增 | `pkg/dekstore/dekstore_integration_test.go` | 迁移（注释完整、RLS、两条策略的适用角色、平台账号只有 SELECT、Down）；生命周期与哨兵错误；RLS（租户隔离、WITH CHECK、未设置租户时报错、应用账号自行打开 `app.bypass_rls` 无效、平台账号只有 AsPlatform 才跨租户且不能改写）；与 Envelope 联用（业务事务回滚不影响 DEK、KEK 轮换后 `RewrapDEKs` 与解密） |
| 修改 | `pkg/httpx/middleware.go` | `WithDurationRouteWildcard()` 与 `RouteWildcard`；`Metrics` 的耗时 histogram 按选项取 `route` |
| 修改 | `pkg/httpx/metrics_test.go` | 新增 `TestMetricsDurationRouteWildcardSharesRegistry` |
| 修改 | `pkg/tdx/types.go` | 删除 `FromTSL` 与 `TSL*` 常量 |
| 修改 | `pkg/tdx/types_test.go` | `TestFromTSL` 改为 `TestColumnTypeSQLAndBytes`（保留类型写法与字节数的覆盖） |
| 修改 | `docs/standards/observability.md` | 广播指标改为 `iot_<子系统>_broadcast_*`（`iamclient`、`productclient`）；`iot_http_request_duration_seconds` 的 `route` 说明 |
| 修改 | `docs/standards/messaging-nats.md` | MQ-19：订阅、计数与重置由 `pkg/mq/broadcast` 完成 |
| 修改 | `docs/standards/security.md` | SEC-21：保存在 PostgreSQL 时使用 `pkg/dekstore` |
| 修改 | `docs/standards/database-postgresql.md` | PG-48 / PG-76：引用部署角色名的语句与由 `pkg` 提供结构的共享表（`pkg/mq/outbox`、`pkg/dekstore.Migration`）可用 goose Go 迁移，仍遵守 PG-19、PG-50 至 PG-53 |
| 修改 | `docs/standards/layering.md` | LAY-22 的禁止清单加入 `pkg/dekstore`（depguard 规则见遗留事项） |
| 新增 | `docs/0048-pkg-product-prerequisites.md` | 本记录 |

### 2.2 与计划的偏差

- **iam 广播单测的取数方式**：原测试直接读取组件的未导出字段（`messages`、`resets`）并调用 `onConnEvent`，组件移到 `pkg/mq/broadcast` 后无法访问。改为从注册表按指标名与标签读取，slow consumer 与断开经 `*nats.Conn` 的 `ErrorHandler()` / `DisconnectErrHandler()` 回调触发（走真实的 `mq.Conn` 事件路径）；全部断言不变。
- **日志文本**：组件日志改为通用表述并带 `component` 字段（原为「iam 广播消息非法，已忽略」等），构造与运行错误的前缀为组件名（如 `iam-broadcast: 确认订阅: …`）；指标与组件名不变。
- **DEKStore 与 iam 实现的差异**（iam 行为不变，P-N-7 改用时生效）：版本号超出 `integer` 范围时返回错误而不是截断（避免读写到别的版本）；`CreatedAt` 转为 UTC（与 `crypto.WrappedDEK` 的文档一致）；`ListStale` 的 `limit ≤ 0` 取上限 `MaxListLimit`；平台账号在本表上先 `REVOKE ALL` 再只授予 `SELECT`（`ListStale`；重新包装经租户池的 `UpdateWrapped`；平台策略对全部命令放行，收回默认权限可能带来的写权限，测试环境的默认权限即授予平台账号 DML），iam 另有孤儿 DEK 清理所需的 `UPDATE`、`DELETE`，改用时由 iam 自己的迁移保留。
- **httpx 选项名**：`WithDurationRouteWildcard()`，取值常量 `RouteWildcard`（设计只描述行为）。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd pkg && go test -race -shuffle=on -count=1 -cover ./authz/... ./mq/... ./iamclient/... ./dekstore/... ./httpx/... ./tdx/...` | 通过；覆盖率 `authz` 99.7%、`mq/broadcast` 98.4%、`iamclient` 97.4%、`dekstore` 95.7%（单测）、`httpx` 96.7%、`tdx` 93.4% |
| `cd pkg && go test -tags integration -race -count=1 -cover ./dekstore/` | 通过；覆盖率 97.4% |
| `cd services/apigw && go test -tags integration -race -run TestAccessKeyInvalidation ./server/` | 通过（经 `iamclient.NewBroadcast` 的 AK 缓存失效） |
| `services/iam`、`services/apigw` 的 `go test -race ./server/`；iam、apigw、test、iotctl 编译与 `go vet -tags integration,e2e` | 通过 |
| `cd pkg && golangci-lint fmt --diff ./... && golangci-lint run ./...` | 无格式差异；0 issues |
| `cd pkg && GOWORK=off go mod tidy -diff`、`make lint-arch` | 无差异；通过 |
| `make docs-lint` | 178 个文件 0 issues；Mermaid 257 个图通过；改动记录命名检查通过 |
| `make test-integration` | 通过；全部模块无失败，`pkg/dekstore`、`pkg/iamclient` 的集成测试通过 |
| `make ci` | 通过：lint 0 issues；docs-lint 通过（Mermaid 257 个图）；`-race` 单测全部通过；覆盖率门禁 `pkg` 96.34%；`cover-diff`（合并集成测试覆盖率）变更行 97.40%（300/308，基线 `main`）；gitleaks 无泄漏 |

### 2.4 评审情况

评审共 8 条发现（均为 minor），全部修改：改动记录中 LAY-22 的表述（2 条）、PG-48 / PG-76 缺少 Go 迁移例外、LAY-22 清单缺 `pkg/dekstore`、缺少未设置租户时报错的断言、广播组件日志不带 ctx、平台账号写权限缺少断言、测试辅助函数 `counterValue` 吞错。补充平台账号写权限断言时发现迁移只 `GRANT SELECT`、未收回默认权限授予的 DML，平台账号可跨租户改写 wrapped DEK；已改为先 `REVOKE ALL` 再 `GRANT SELECT`，并由单测与集成测试覆盖。无驳回的意见。

### 2.5 遗留问题与后续事项

- P-N-7：iam 改用 `authz.NewCallerAuthorizer`（以 `Series()` 预置 `iot_iam_internal_calls_total` 的拒绝序列，回调指向 `Metrics.InternalCall`）与 `pkg/dekstore`（迁移中保留 iam 的孤儿 DEK 清理授权），删除 iam 内的两份实现。
- `.golangci.yml` 的 LAY-22（biz 禁止依赖基础设施 pkg）deny 列表不含 `pkg/dekstore`，biz 直接 import 它不会被拦截，需另行补充 `github.com/linxin2429/Starling/pkg/dekstore`（`layering.md` 清单已登记）；`.golangci.yml` 不在本任务文件归属内。`pkg/mq/broadcast` 已被现有 `pkg/mq` 条目按前缀覆盖。
- `pkg/crypto` 包注释中的推荐表结构（`tenant_data_keys`）可改为指向 `pkg/dekstore`，不在本任务文件归属内。
- product T6：apigw 改用 `WithDurationRouteWildcard()` 并同步规则、SLO、看板与 runbook。
