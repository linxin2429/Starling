# 0058 iam：改用 pkg/authz 调用方白名单与 pkg/dekstore（device P-D1，product P-N-7）

| 项目 | 内容 |
|---|---|
| 编号 | 0058 |
| 日期 | 2026-12-11 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §19（P-D1，随 0057 合入）；[product 设计](design/product.md) 附录 A P-N-7；[0048](0048-pkg-product-prerequisites.md) §2.2；[iam 设计](design/iam.md) §6.6、§8.3、§9.2；遗留 L-13 |

## 一、计划

### 1.1 背景与目标

0048（product P-C2）把 iam 的服务主体调用方白名单与 DEKStore 分别抽取到 `pkg/authz.CallerAuthorizer` 与 `pkg/dekstore.Store`，iam 仍保留各自的原实现（P-N-7）。device 设计把「iam 改用公共实现」列为前置任务 P-D1。本次删除 iam 内的这两份实现，改用 pkg 实现，避免两份代码长期并存。

这是纯重构：iam 的外部行为、指标、审计、错误语义和迁移结果都不变。pkg 实现与 iam 原实现之间的差异逐条核对，结果见 1.3 节。

### 1.2 范围

- 做：
  - `server/authorizer.go` 改为调用 `authz.NewCallerAuthorizer`：拒绝序列经 `Series()` 预先输出；指标名和标签不变；未登记的调用方取 `authz.UnknownCaller`。
  - `data.Metrics.InitInternalCallDenials(callers, methods)` 改为逐组合调用的 `InitInternalCallDenial(caller, method)`，与 product 一致。
  - `internal/data/dek.go` 改为 `dekstore.New` 的薄封装：`NewDEKStore` 返回 `*dekstore.Store`，并删除 iam 自己的 DEKStore 实现。
  - 孤儿 DEK 清理（`ListOrphanDEKTenants` / `DeleteOrphanDEKs`）留在 iam data 中，成为独立类型 `OrphanDEKStore`。`server/cmd_dek.go` 分别传入 Envelope（基于 dekstore）和该类型。
  - `pkg/crypto` 包文档中的推荐表结构改为指向 `pkg/dekstore`。`DEKStore` 接口注释里「推荐表结构见包文档」这句话随之改写。
  - 调整调用 `NewDEKStore` / `newCallerAuthorizer` / `InitInternalCallDenials` 的测试调用处，断言不变。
- 不做：
  - 不改迁移：不重跑或替换已有的 `tenant_data_key` 建表迁移，也不登记 `dekstore.Migration`。iam_platform 的现有授权保持不变。
  - 不改配置、proto、事件，也不改 iam 设计文档的行为描述。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph server
    W["wire.go newGRPC"] --> CA["authz.NewCallerAuthorizer + Series() 预置"]
    NW["wire.go newWireCtx"] --> DS["data.NewDEKStore → dekstore.New(iam, db_dek, db_platform)"]
    DS --> ENV["crypto.Envelope"]
    CMD["cmd_dek.go runDEKRewrap"] -->|"Rewrap"| ENV
    CMD -->|"Orphans"| OS["data.OrphanDEKStore(db_dek, db_platform)"]
  end
  CA -->|"observe"| M["data.Metrics.InternalCall → iot_iam_internal_calls_total"]
```

**调用方白名单：pkg/authz 与 iam 原实现的差异**

| 差异 | iam 原实现 | pkg 实现 | 结论 |
|---|---|---|---|
| 判定逻辑 | 非 SERVICE 主体委托 `users`；SERVICE 主体按服务名查集合，`AllowsCode` 放行 | 相同 | 无差异 |
| 结果与错误 | `allowed` / `denied`；拒绝时返回 `PERMISSION_DENIED`，消息为「调用方无权调用该内部接口」，metadata 带 `permission` | 相同（`CallAllowed` / `CallDenied` 的取值相同） | 无差异 |
| 未登记的调用方 | 标签记为 `unknown` | `UnknownCaller = "unknown"` | 无差异 |
| 拒绝序列预置 | 登记的调用方加上 `unknown`，乘以 `InternalService` 的全部方法 | `Series()` 给出同一集合（调用方排序后输出） | 序列集合相同；预置顺序不影响指标 |
| 构造校验 | 只校验权限码 | 另外要求 `users`、`observe` 不为空，`methods` 不为空，调用方名不为空且不等于 `unknown` | iam 装配时 `users` 恒不为空，`observe` 取 `Metrics.InternalCall` 的方法值（nil 接收者安全），方法固定为 4 个；配置里的服务名不会是空串（koanf 键）。只有把服务命名为 `unknown` 时启动会失败，原实现会把它和未登记调用方混在同一个标签下，属于配置错误，提前暴露更好 |
| 构造错误文本 | `iam: internal.callers.<svc>: …` | `iam: internal.callers: authz: 调用方 <svc>: …` | 只影响启动失败时的日志文本，配置校验 `validateInternal` 先于它执行 |

**DEKStore：pkg/dekstore 与 iam 原实现的差异**（0048 §2.2）

| 差异 | iam 原实现 | pkg 实现 | 结论 |
|---|---|---|---|
| 事务与连接池 | 每个方法在 `db_dek` 上自开 `WithTenant` 短事务；`ListStale` 用平台池 + `AsPlatform` 的只读事务 | 相同 | 无差异 |
| 写入者 | `system:iam` | `system:<service>`，传入 `data.ServiceName = "iam"` | 无差异 |
| 哨兵错误 | `ErrDEKNotFound`、`ErrDEKExists`（约束名 `uk_tenant_data_key_tenant_id_version`） | 相同 | 无差异 |
| `UpdateWrapped` | 在 `db_dek` 租户短事务内更新 `wrapped`、`kek_version`、`updated_at`、`updated_by`；影响 0 行时返回 `ErrDEKNotFound` | 相同 | 无差异，`iam dek rewrap` 的重新包装路径不变 |
| 驱动错误包装 | `<op>: MapError(err)`，op 为「读取当前 DEK」等 | `dekstore: <op>: MapError(err)`，op 文本相同 | 错误码和 `errors.Is` 链不变，只是消息多了前缀 |
| 未配置平台池 | `errNoPlatformPool`（未导出，「iam: 未配置 db_platform…」） | `dekstore.ErrNoPlatformPool` | `iam dek rewrap` 在打开连接前先检查 `PlatformPoolEnabled()`，并返回 `errNoPlatformConfig`；serve 不调用 `ListStale`。因此生产路径走不到这个错误。孤儿清理类型也返回 `dekstore.ErrNoPlatformPool`，同一种情况只用一个哨兵 |
| 版本号超出 `integer` | 截断到 `MaxInt32` 后照常读写 | 返回错误 | Envelope 生成的版本从 1 递增，KEK 版本来自 KMS，正常路径不会超界。只有损坏的密文头才可能带来超界版本，原实现会查 `MaxInt32` 版本并得到 `ErrDEKNotFound`，现在得到普通错误。iam 没有任何代码按 `ErrDEKNotFound` 区分解密错误，两者都按内部错误处理，因此对外语义不变 |
| `CreatedAt` | 驱动返回的时区 | 转为 UTC | iam 不读 `WrappedDEK.CreatedAt`（孤儿判定在 SQL 中完成），无影响 |
| `ListStale` 的 `limit ≤ 0` | `min(limit, 10000)` | 取 `MaxListLimit` | `Envelope.RewrapDEKs` 会拒绝 `batchSize ≤ 0`，CLI 限制在 1～10000，走不到这个分支 |
| `ListStale` 结果 | 没有记录时返回 nil，事务重试时会追加到旧结果 | 返回空切片，每次重试都重建结果 | 调用方只看 `len`；重试不再可能带入重复条目，只是修正，不改变正常路径 |
| 迁移与授权 | 迁移 `20261111010100` 建表；`20261111019000` 建平台策略，并授予 iam_platform `SELECT, UPDATE, DELETE` | `dekstore.Migration` 会先 `REVOKE ALL`，再只授予 `SELECT` | iam **不登记** `dekstore.Migration`，已有迁移不变，迁移结果和授权不变。两边的表结构、约束和索引名相同，`Store` 可以直接读写 iam 的表 |

**孤儿 DEK 清理**：接收者从 `*DEKStore` 换成 `*OrphanDEKStore`（字段只有 `pool`、`platform`），该类型只在 `iam dek rewrap` 中构造。平台池 + `AsPlatform` 只读列出、`db_dek` 租户短事务删除、列出 SQL、`maxListLimit` 和其余错误文本都不变，差异只有两处：

- 未配置平台池时的哨兵改为 `dekstore.ErrNoPlatformPool`。`iam dek rewrap` 在打开连接前已经用 `PlatformPoolEnabled()` 拦截，生产路径走不到；集成测试只断言返回错误。
- 删除语句由 GORM 按 `tenantDataKeyModel` 生成改为原生 SQL 常量 `deleteOrphanDEKsSQL`，条件不变（租户、`created_at <` 截止时间、租户行不存在），影响行数仍取 `RowsAffected`。`tenantDataKeyModel` 原来只剩这一个使用者，随之删除，表的列映射只由 `pkg/dekstore` 维护。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 只涉及 iam：内部实现替换，外部行为、指标（`iot_iam_internal_calls_total` 的序列）、审计和错误码不变 |
| API / proto | 无 |
| 数据库 / 迁移 | 无（不新增、不修改迁移） |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

- 风险：预置的拒绝序列和原实现不一致，会影响告警。`authorizer_test.go`、`metrics_test.go` 的序列数和序列内容断言保持不变，用它们来守护。
- 风险：DEK 读写语义有偏差，可能导致已有密文无法解密。由 iam 的 DEK、Envelope、孤儿清理和 `cmd_dek` 集成测试守护（断言不变）。
- 回滚：还原本次提交，不涉及数据和迁移。

### 1.6 验证方式

- `cd services/iam && go build ./... && go vet ./... && go vet -tags integration ./... && go test -race ./...`
- `cd services/iam && go test -tags integration -race ./...`（依赖 Docker）：重点是 `TestDEKStoreAndEnvelope`、`TestOrphanDEKs`、`cmd_dek_integration_test`，以及 `server_integration_test` 的鉴权矩阵。
- `pkg/crypto` 的 `go vet` 和单测（只改了注释）；对改动模块运行 golangci-lint。
- 提交前：`make test-integration`（只跑 iam 模块，生成集成覆盖率）后执行 `make ci`（含 docs-lint 与合并集成覆盖率的 cover-diff）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0058-iam-use-pkg-authz-dekstore.md` | 本记录 |
| 修改 | `services/iam/server/authorizer.go` | 删除 iam 自己的 `callerAuthorizer`。`newCallerAuthorizer` 改为调用 `authz.NewCallerAuthorizer`（回调为 `Metrics.InternalCall`），并按 `Series()` 预置拒绝序列；`internalMethods` 保留 |
| 修改 | `services/iam/server/wire.go` | 删除 `wireCtx.dekStore` 字段；`data.NewDEKStore` 返回 `*dekstore.Store` 和 error，只用来构造 Envelope |
| 修改 | `services/iam/server/cmd_dek.go` | `Orphans` 改为传入 `data.NewOrphanDEKStore(db_dek, db_platform)`，`Rewrap` 仍为 `Envelope.RewrapDEKs`（底层是 dekstore） |
| 修改 | `services/iam/internal/data/dek.go` | 删除 iam 自己的 DEKStore 实现，改为 `dekstore.New(ServiceName, …)` 的薄封装 |
| 修改 | `services/iam/internal/data/dek_orphan.go` | 孤儿 DEK 清理成为独立类型 `OrphanDEKStore`（实现 `biz.OrphanDEKStore`）；事务、列出 SQL 和错误文本不变；未配置平台池时返回 `dekstore.ErrNoPlatformPool`；删除改用原生 SQL 常量 `deleteOrphanDEKsSQL`，条件不变 |
| 修改 | `services/iam/internal/data/models.go` | 删除 `tenantDataKeyModel`（DEK 读写已由 `pkg/dekstore` 负责，孤儿删除改用原生 SQL 后不再使用） |
| 修改 | `services/iam/internal/data/metrics.go` | `InitInternalCallDenials(callers, methods)` 改为 `InitInternalCallDenial(caller, method)`（`result` 取 `authz.CallDenied`） |
| 修改 | `pkg/crypto/doc.go`、`pkg/crypto/dekstore.go` | 删除包文档中的推荐表结构，改为指向 `pkg/dekstore`；`DEKStore` 接口注释同步修改 |
| 修改 | `services/iam/server/authorizer_test.go` | 原用例只把 `users` 参数从 nil 改为 `authz.New(nil)`（pkg 要求非空），断言不变。新增 `TestCallerAuthorizerCountsServiceCalls`：校验 allowed / denied 计数和 unknown 归类后 `iot_iam_internal_calls_total` 的完整序列；拒绝返回 `PERMISSION_DENIED` 并带 `permission`；调用方名 `unknown` 被拒 |
| 修改 | `services/iam/internal/data/metrics_test.go` | 改为逐组合调用 `InitInternalCallDenial`，断言（完整序列文本）不变 |
| 修改 | `services/iam/internal/data/{data_integration_test,repo_unit_test,tenant_integration_test,app_integration_test}.go` | `NewDEKStore` 改为同时返回 error，补 `require.NoError`；断言不变 |
| 修改 | `services/iam/internal/data/dek_orphan_integration_test.go` | 孤儿列出和删除改由 `NewOrphanDEKStore` 调用，「未配置平台池」改用 `NewOrphanDEKStore(db_dek, nil)`；断言不变 |

iam 内的两份实现（`callerAuthorizer` 类型、`DEKStore` 类型）随 `authorizer.go`、`dek.go` 的改写一并删除，没有删除整个文件。迁移目录没有任何改动。

### 2.2 与计划的偏差

- `pkg/crypto/dekstore.go` 不在原定的文件范围内：它的接口注释写着「推荐表结构见包文档」，包文档删除表结构后这句话会失效，所以同步改为指向 `pkg/dekstore`。
- `wireCtx.dekStore` 字段删除：重构后它只用来构造 Envelope，孤儿清理改用独立类型，这个字段就没有其他读者了。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd services/iam && go build ./... && go vet ./... && go vet -tags integration ./...`；`cd pkg && go vet ./crypto/` | 通过 |
| `cd services/iam && go test -race -count=1 ./...` | 全部通过（conf、biz、data、catalog、weakpw、service、server） |
| `cd services/iam && go test -tags integration -race -count=1 ./...`（Docker 29.8） | 全部通过：data 36s，server 272s（含 `server_integration_test` 的鉴权矩阵） |
| `go test -tags integration -race -v -run 'TestDEKStoreAndEnvelope\|TestOrphanDEKs\|TestTenantProvisionRollback\|TestSecretSealerEnvelope' ./internal/data/`；`-run TestDEKRewrapCommand ./server/` | 5 个用例都实际执行并通过（没有跳过） |
| `golangci-lint fmt --diff` 和 `golangci-lint run --build-tags integration`（iam）；`golangci-lint run ./crypto/...`（pkg） | 无格式差异；0 issues |
| `cd services/iam && GOWORK=off go mod tidy -diff` | 无差异（没有新增依赖，`pkg/dekstore` 属于已依赖的 pkg 模块） |
| `make test-integration MODULE_DIRS=$PWD/services/iam`（只跑 iam 模块，生成集成覆盖率） | 通过：data 36s，server 275s |
| `make ci`（提交前在最终文件状态上完整执行一次） | 通过（exit 0）：全部模块 golangci-lint 0 issues、reason 唯一性、架构检查、actionlint、tidy-diff 通过；markdownlint 0 issues、Mermaid 274 个图通过、改动记录命名检查通过；全模块 `-race` 单测与脚本测试通过；覆盖率门禁通过（pkg 96.39%、iam biz 98.26%）；变更行覆盖率 88.00%（22/25，基线 main，合并 iam 集成覆盖率）；gitleaks 无泄露 |

### 2.4 遗留问题与后续事项

- 迁移 `20261111019000` 授予 iam_platform 的 `UPDATE, DELETE ON tenant_data_key`，在当前代码中没有使用：重新包装和孤儿删除都在 `db_dek`（iam_app）的租户短事务内执行，平台池只做只读列出。本次按纯重构要求保留不变。若要收紧为只授予 `SELECT`（与 `pkg/dekstore.Migration` 一致），需要 iam 新增一条迁移，属于权限变更，应另立任务。
