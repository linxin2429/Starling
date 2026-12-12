# 0059 pkg：抽取列表、过滤、分页、掩码、etag 与编码注册表公共包（device P-D2，product P-N-6）

| 项目 | 内容 |
|---|---|
| 编号 | 0059 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) D20、§16、§19（P-D2）；[product 设计](design/product.md) D20、附录 A P-N-6；[0049](0049-product-skeleton-schema-shared.md)（iam 过滤多字节截断）；[0058](0058-iam-use-pkg-authz-dekstore.md)（P-D1） |

## 一、计划

### 1.1 背景与目标

iam 与 product 各有一份列表辅助：`internal/service/{fieldmask,filter,paging,etag,auditcodec}.go`、`internal/data/listing.go` 与 biz 中的列表类型（`Page`、`FilterOp`、`FilterCondition`、`OrderField`、`ListQuery`）。product 的那份由 iam 复制而来，之后又各自演化（product 修了过滤的多字节截断、编码注册表支持返回错误、增加了按叶子展开的掩码与资源名解析）。device 会是第三份拷贝（LAY-45），device 设计 D20 的结论是抽取为公共包，作为前置任务 P-D2 在 device T1 之前完成。

目标：

- 新增纯包 `pkg/listing`（biz 可引用）、`pkg/db` 的列表辅助、`pkg/pagination.Pager` 与按接口指定的页大小、service 层的 `pkg/aip`。
- iam、product 改用公共包，删除各自的实现与 biz 列表类型，不保留别名。
- iam 的过滤解析改为只按 ASCII 空白切分，修复多字节截断（新增断言）。
- biz 禁止清单一次加入 `pkg/aip`、`pkg/productclient`、`pkg/oss`、`pkg/lro`，并写明 `pkg/listing` 可被 biz 引用。

除 iam 过滤的多字节修复外，iam、product 的外部行为（错误 reason / field / 消息、page_token 格式与兼容性、etag 取值、过滤语义、审计编码）都不变。

### 1.2 范围

- 做：
  - `pkg/listing`：`Page`、`FilterOp`（`OpEq`～`OpGe`）、`FilterCondition`、`OrderField`、`Query`、`FilterField`、`ParseFilter`（ASCII 空白切分）、`ParseOrderBy`、`InvalidFilter`（iam 的日志、会话、用户等过滤在通用解析之后还要报告 `field.filter` 错误）；只依赖 `pkg/errorx`；过滤 fuzz。
  - `pkg/db/listing.go`：`ColumnKind`（`ColText`、`ColUUID`、`ColTime`、`ColBool`、`ColInt`）、`FilterColumn`、`ApplyFilter`、`ApplyOrder`、`ApplyPage`。
  - `pkg/pagination`：`pager.go` 新增 `Pager`（`NewPager`、`Codec`、`Resolve`）、`Page`（`Listing`、`Size`）、`Finish`；`pagination.go` 新增 Codec 选项 `WithPageSizeLimits(def, max)`，`Codec.Resolve` 按 Codec 的默认值与上限规范化 page_size（未设置时仍为 20 / 500）。
  - `pkg/aip`：`ResolveMask`、`ResolveLeafMask`、`MaskHas`、`Etag`、`ExpectedRevision`、`ErrConflict`、`ParseID`、`ParseName`、`ParseChildName`、编码注册表 `Codec`（`NewCodec`、`Register`、`Encode`）。
  - iam、product：删除 `internal/service/{fieldmask,filter,paging,etag,auditcodec}*.go`、`internal/data/listing*.go`、biz 的列表类型与 product 的 `service.ParseID` 等资源名解析（iam 的 `ParseID` 接受 `uuid.Nil`，改为包内的 `parseID` 保留原语义，见 1.3）；全部调用点（service、data、biz、mock、server 的 `wire.go`、product `server_integration_test.go`）改用公共包；iam `data.ValueEncoder` 的方法名改为 `Encode`（与 product 的 `data.Encoder` 一致）。原测试移入对应的 pkg 包，留在服务中的测试只改调用方式、不改断言。
  - `.golangci.yml` 的 biz 禁止清单、`docs/standards/layering.md` LAY-22、`docs/standards/database-postgresql.md` PG-39 的参考路径。
- 不做：
  - 不把 iam 中各资源自己的资源名解析（`parseUserName`、`parseTenantName`、`parseSessionName` 等，错误 metadata 各不相同）改为 `aip.ParseName`。
  - 不改 proto、迁移、配置与部署。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph pkg
    L["pkg/listing<br/>Query、FilterCondition、ParseFilter、ParseOrderBy"]
    P["pkg/pagination<br/>Codec、WithPageSizeLimits、Pager、Page、Finish"]
    D["pkg/db<br/>FilterColumn、ApplyFilter、ApplyOrder、ApplyPage"]
    A["pkg/aip<br/>掩码、etag、资源名、Codec"]
  end
  P --> L
  D --> L
  L --> E["pkg/errorx"]
  A --> E
  subgraph 服务
    S["service"] --> L
    S --> P
    S --> A
    B["biz"] --> L
    DA["data"] --> D
    DA --> L
  end
```

- 依赖方向：`pkg/listing` 只依赖 `pkg/errorx`，biz 可以引用；`pkg/pagination` 与 `pkg/db` 依赖 `pkg/listing`（`Page.Listing()` 返回 `listing.Page`，`ApplyFilter` 接收 `listing.FilterCondition`）；`pkg/aip` 依赖 protobuf 与 gRPC metadata，只能在 service / server 使用，进入 biz 禁止清单。
- 页大小：`WithPageSizeLimits(def, max)` 是 Codec 的构造选项（与 `WithMaxOffset` 同类），默认值必须大于 0、上限不小于默认值，否则 `NewCodec` 报错。需要不同页大小的接口用同一密钥另建一个 Codec / Pager（device 的 `ResolveDeviceTargets` 用 `WithPageSizeLimits(1000, 1000)`：`page_size=0` 取 1000，1000 不被截断）。签名密钥相同，令牌仍由条件摘要中的资源集合名区分。`NormalizePageSize` 保持 20 / 500 不变。
- `Pager.Codec()` 供 offset 之外的分页使用（iam 审计日志的键集令牌原来直接读 `Pager.codec`）。
- 错误：`pkg/errorx` 新增 `InvalidField(field, message)`（`INVALID_ARGUMENT`、reason `INVALID_ARGUMENT`、消息「请求参数校验失败」、metadata `field.<field>`），`pkg/listing`、`pkg/aip`、`pkg/db` 与两个服务的 `biz.InvalidField` 都用它构造 `field.filter` / `field.order_by` / `field.update_mask` 等错误，取值与原 `biz.InvalidField` 逐字相同。`db.ApplyFilter` 遇到不合法的条件（前缀条件的 Op 不是 `OpEq`、Op 未定义）返回非 errorx 错误（对外为服务内部错误），不再生成 `LIKE` 或默认 `=`；`ParseFilter` 不会产生这类条件，只拦截直接构造条件的编程错误。`aip.ErrConflict` 与两个服务的 `biz.ErrConflict` 的 code、reason、消息相同，`errors.Is` 按 reason 判等，调用方与测试中的 `errors.Is(err, biz.ErrConflict)` 仍成立。

**iam 与 product 两份实现的差异与取舍**

| 位置 | iam | product | 取舍与理由 |
|---|---|---|---|
| `filter.go` 空白判断 | `unicode.IsSpace(rune(byte))`：字节 0x85、0xA0 被当作空白，多字节 UTF-8 字符（如 Å、à）被截断，得到非法 UTF-8 的值或解析错误 | 只认 ASCII 空白（`\t \n \v \f \r` 与空格） | 取 product。这是 0049 记录的缺陷修复；iam 新增断言（多字节值不被切分）。对 ASCII 输入两者逐字节等价（`unicode.IsSpace` 在 0x00～0x7F 内与 ASCII 空白集合相同） |
| `filter.go` 其余部分 | 运算符、转义、前缀通配、上限（10 个条件、值 256 字节）、错误文本 | 相同 | 无差异 |
| `FuzzParseFilter` | 只断言错误类别、条件数、字段、值长度、前缀字段 | 另外断言运算符合法、大小比较只出现在 Ordered 字段、前缀条件只与 `=` 组合且值不含 `*`、末尾 `*` 必须转为前缀、合法 UTF-8 输入不得产生非法 UTF-8 的值 | 取 product 的不变式，种子合并两边 |
| `fieldmask.go` | `ResolveMask`、`MaskHas` | 相同，另有 `ResolveLeafMask`（省略掩码时按叶子展开） | 取并集；`ResolveMask` 与 `MaskHas` 逐字相同 |
| `paging.go` | `NewPager` 失败时为 `iam: 创建分页器: …` | `product: 创建分页器: …` | pkg 返回 `pagination: 创建分页器: …`，两个服务的 `wire.go` 再加服务名前缀（`iam: pagination: 创建分页器: …`），只影响启动失败的日志文本；其余逐字相同 |
| `etag.go` | 返回 `biz.ErrConflict` | 相同 | pkg 返回 `aip.ErrConflict`（code、reason、消息相同）；对外错误不变 |
| 编码注册表 | `AuditCodec`：`RegisterAuditValue(c, func(T) proto.Message)`、`EncodeAuditValue`；未注册时 `iam: 审计值类型 %T 未注册编码`；不检查空消息 | `Codec`：`NewCodec(kind)`、`Register(c, func(T) (proto.Message, error))`、`Encode`；编码函数的错误带类型包装；编码结果为 nil 时报错 | 取 product（能力是 iam 的超集）。iam 的注册改为包装成返回 `(m, nil)` 的函数；部门审计值在路径非法时仍 panic（原断言不变）。iam 的编码函数都返回具体类型的指针，不会得到 nil 接口，新增的空消息检查不改变 iam 的结果。错误前缀改为 `aip:`，只出现在内部日志中（`errorx.From` 把非 errorx 错误转为「服务内部错误」） |
| `ParseID` | `uuid.Nil` 视为合法 | `uuid.Nil` 按「不存在」处理 | 两边各自保留。`aip.ParseID` 取 product 的语义（product 的调用点不变）。iam 在 `apps/{app}`、`roles/{role}`、`apps/{app}/accessKeys/{key}` 的解析中改用包内的 `parseID`（接受 Nil），因为 Nil 在 iam 中会继续进入 biz：访问密钥名中的应用为 Nil 时返回 `APP_NOT_FOUND`（metadata `app_id`），而不是解析阶段的 `ACCESS_KEY_NOT_FOUND`；update_mask、etag、page_token、grace_period 等校验错误也先于 NOT_FOUND 返回。改用 product 语义会改变这些 reason 与错误优先级 |
| `ParseName`、`ParseChildName` | 无 | 有 | 移入 `pkg/aip`；iam 不改用（见 1.2「不做」） |
| `data/listing.go` | `Column`、`applyFilter`、`applyOrder`、`applyPage` | 相同 | 无差异；类型改名为 `db.FilterColumn`，函数导出 |
| biz 列表类型 | `Page`、`FilterOp`、`FilterCondition`、`OrderField`、`ListQuery` | 相同 | 无差异；`ListQuery` 改名为 `listing.Query`。`FilterOp` 的取值（`OpEq` = 1 … `OpGe` = 6）不变，iam `ListDepartments` 以 `int(Op)` 计入令牌条件摘要，已签发的 page_token 继续有效 |

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、product：内部实现替换。对外行为只有 iam 过滤的多字节修复（原来被截断或报错的合法输入现在按原样解析） |
| API / proto | 无 |
| 数据库 / 迁移 | 无（生成的 SQL 与参数不变，由移入 pkg 的 SQL 断言守护） |
| 事件契约 | 无（product 事件载荷仍经同一个编码注册表） |
| 配置 / 部署 | 无 |
| 规范 / lint | `.golangci.yml` biz 禁止清单新增 4 个包；LAY-22 与 PG-39 文字更新 |

### 1.5 风险与回滚

- 风险：page_token 不兼容导致翻页失败。令牌格式、签名与条件摘要的计算都在原有的 `pagination.Codec` 中，`Pager` 只搬家不改逻辑；两个服务分页相关的单测与集成测试断言不变。
- 风险：错误 field / 消息变化。pkg 与 `biz.InvalidField` 共用 `errorx.InvalidField`，服务中的错误断言不变。
- 风险：编码注册表行为变化导致审计缺值。iam 全部注册与审计相关测试断言不变；集成测试覆盖审计写入。
- 回滚：还原本次提交；不涉及数据与迁移。

### 1.6 验证方式

- `pkg`：`go build`、`go vet`（含 `-tags integration`）、`go test -race ./listing/... ./db/... ./pagination/... ./aip/...`，四个包覆盖率 ≥ 80%；`go test -run '^$' -fuzz FuzzParseFilter -fuzztime 60s ./listing/`。
- `WithPageSizeLimits(1000, 1000)`：单测断言 `page_size=0` 取 1000、`page_size=1000` 不被截断、超过上限按上限。
- iam、product：`go build ./...`、`go vet ./...`、`go vet -tags integration ./...`、`go test -race ./...`、`go test -tags integration -race ./...`（依赖 Docker）。
- golangci-lint（pkg、iam、product，含 `--build-tags integration`）0 问题；三个模块 `GOWORK=off go mod tidy -diff` 无差异。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0059-pkg-listing-aip-helpers.md` | 本记录 |
| 新增 | `pkg/listing/{listing,filter}.go`、`filter_test.go` | 列表类型、`ParseFilter`（ASCII 空白切分）、`ParseOrderBy`、`InvalidFilter`；单测合并两份实现的用例，新增 ASCII 空白、0xA0 不作分隔符等用例；`FuzzParseFilter` 取 product 的不变式并合并两边的种子 |
| 新增 | `pkg/db/listing.go`、`listing_test.go` | `ColumnKind`、`FilterColumn`、`ApplyFilter`、`ApplyOrder`、`ApplyPage`；SQL 与参数断言沿用原 `listing_test.go`，另加同一列多条件与不合法条件（前缀 + 非 `OpEq`、未定义的 Op）；`ApplyOrder` 注释写明 `tiebreak` 必须是代码常量列名（PG-39） |
| 新增 | `pkg/pagination/pager.go`、`pager_test.go` | `Pager`（`NewPager(key, previous, opts...)`、`Codec`、`Resolve`）、`Page`（`Listing`、`Size`）、`Finish`；测试合并两份 `TestPager`，另测偏移超限与 `WithPageSizeLimits(1000, 1000)` |
| 修改 | `pkg/pagination/pagination.go`、`pagination_test.go` | Codec 选项 `WithPageSizeLimits(def, limit)`，`NewCodec` 校验默认值 > 0 且不大于上限；`Resolve` 按 Codec 的默认值与上限规范化；`NormalizePageSize` 仍为 20 / 500；包文档补充 `Pager` |
| 新增 | `pkg/aip/{doc,fieldmask,etag,name,codec}.go` 及各自的 `_test.go` | `ResolveMask`、`ResolveLeafMask`、`MaskHas`、`Etag`、`ExpectedRevision`、`ErrConflict`、`ParseID`、`ParseName`、`ParseChildName`、`Codec`（`NewCodec`、`Register`、`Encode`）；测试沿用 product 的用例并加入 iam 的 SecurityPolicy 掩码用例 |
| 修改 | `pkg/errorx/constructors.go`、`errorx_test.go` | 新增 `InvalidField(field, message)` 及单测 |
| 修改 | `services/{iam,product}/internal/biz/errors.go` | `InvalidField` 改为调用 `errorx.InvalidField`（签名与取值不变） |
| 删除 | `services/iam/internal/service/{fieldmask,filter,paging,etag,etag_test,auditcodec}.go` | 改用 pkg；iam 没有单独的 `fieldmask_test`、`filter_test`、`paging_test`，这些测试在 `helpers_test.go` 中 |
| 删除 | `services/product/internal/service/{fieldmask,filter,paging,etag,auditcodec}.go` 及各自的 `_test.go` | 改用 pkg，测试移入 pkg |
| 删除 | `services/{iam,product}/internal/data/listing.go`、`listing_test.go` | 改用 `pkg/db`，测试移入 `pkg/db/listing_test.go` |
| 修改 | `services/{iam,product}/internal/biz/ports.go` | 删除 `Page`、`FilterOp`、`FilterCondition`、`OrderField`、`ListQuery` |
| 修改 | `services/iam/internal/biz/{app,app_key,app_ports,department,department_ports,role,role_ports,session,session_ports,tenant,tenant_ports,user,user_ports}.go`；`services/product/internal/biz/{category,category_ports,product_ports,product_usecase,thing_model_ports,thing_model_usecase}.go` | 端口与用例签名改用 `listing.Query` / `listing.FilterCondition` / `listing.Page` |
| 修改 | `services/iam/internal/biz/mock/mock_{app,department,role,session,tenant,user}.go`；`services/product/internal/biz/mock/mock_{category,product,thing_model}.go` | `go generate`（mockgen）重新生成 |
| 修改 | `services/iam/internal/data/{app,app_access_key,department,role,session,tenant,user}.go`；`services/product/internal/data/{category,product,thing_model}.go` | 白名单改为 `db.FilterColumn`，调用 `db.ApplyFilter` / `ApplyOrder` / `ApplyPage` |
| 修改 | `services/iam/internal/data/auditor.go` | `ValueEncoder` 的方法名 `EncodeAuditValue` 改为 `Encode`（由 `aip.Codec` 实现） |
| 修改 | `services/product/internal/data/outbox.go` | `Encoder` 注释改为指向 `aip.Codec` |
| 修改 | `services/iam/internal/service/{app_service,audit_filter,audit_paging,audit_service,convert_account,convert_app,convert_department,convert_menu,convert_policy,convert_role,convert_session,convert_tenant,convert_user,dek_audit,department_service,internal,internal_list_tenant_states,menu_service,principal,role_service,session_service,tenant_service,user_service}.go` | 改用 `listing` / `pagination` / `aip`；`principal.go` 的 `ParseID` 改为包内的 `parseID`（接受 `uuid.Nil`，语义不变），`convert_app.go`、`convert_role.go` 的资源名解析调用它；审计值注册改为 `aip.Register`（编码函数包装为返回 `(m, nil)`）；`audit_paging.go` 的两个方法改为接收 `*pagination.Pager` 的函数，经 `Codec()` 签发与解析键集令牌；`convert_department.go` 删去「编码函数不能返回错误」的过时说明 |
| 修改 | `services/product/internal/service/{category_service,convert_category,convert_product,convert_storage_schema,convert_topic_class,internal,principal,product_service,thing_model_service,topic_class_service}.go` | 改用 `listing` / `pagination` / `aip`；`principal.go` 删除 `ParseID`、`ParseName`、`ParseChildName` |
| 修改 | `services/iam/server/wire.go`、`services/product/server/wire.go` | `pagination.NewPager`（错误加服务名前缀）、`aip.NewCodec` |
| 修改 | `services/product/server/server_integration_test.go` | `aip.NewCodec("事件载荷")` |
| 修改 | iam、product 其余测试（`*_test.go`，见 `git diff --stat`） | 只改调用方式与类型名（`listing.*`、`pagination.NewPager`、`aip.*`、`Codec.Encode`），断言不变 |
| 修改 | `services/iam/internal/service/helpers_test.go` | 删除已移入 pkg 的 `TestResolveMask`、`TestParseFilter`、`FuzzParseFilter`、`TestParseOrderBy`、`TestPager`、`TestAuditCodec`（同样的断言在 `pkg/aip`、`pkg/listing`、`pkg/pagination` 中）；`TestCallerFrom` 中的 `ParseID` 改为 `parseID`，断言不变 |
| 修改 | `services/iam/internal/service/{convert_app,convert_role}_test.go` | 新增断言：`apps/<Nil>`、`roles/<Nil>`、`apps/<Nil>/accessKeys/<id>` 解析成功并返回 Nil，由 biz 决定后续错误 |
| 修改 | `services/product/internal/service/principal_test.go` | 删除只测 `aip.ParseID` / `ParseName` / `ParseChildName` 的 `TestParseNames`、`TestParseNamesErrors`（同样的用例在 `pkg/aip/name_test.go`） |
| 修改 | `services/iam/internal/service/convert_user_test.go` | 新增 `TestParseUserFilterMultibyte`：`display_name = Åà* AND username = Åà` 解析为完整的多字节值（原实现会把 0x85、0xA0 当作空白截断并报错） |
| 修改 | `.golangci.yml` | biz 禁止清单加入 `pkg/productclient`、`pkg/oss`、`pkg/lro`、`pkg/aip`，注释写明纯工具包（含 `pkg/listing`）可被 biz 引用 |
| 修改 | `docs/standards/layering.md` | LAY-22 与 5.1 节：`pkg/aip` 禁止、`pkg/listing` 可用；禁止清单补齐四个包 |
| 修改 | `docs/standards/database-postgresql.md` | PG-39 的参考改为 `pkg/db` 的 `FilterColumn` 与 `ApplyFilter` / `ApplyOrder` / `ApplyPage` |
| 修改 | `docs/design/device.md` | 第 19 节 P-D2 行写明 `WithPageSizeLimits` 是 Codec / Pager 的构造选项，补列 `listing.InvalidFilter`、`errorx.InvalidField`、`aip.ErrConflict`、`Pager.Codec()`；第 6.11 节写明 `ResolveDeviceTargets` 另建带该选项的 Codec；第 19 节末尾追加勘误 |
| 修改 | `docs/design/product.md` | D20、第 16 节目录树与 biz 依赖说明改为描述公共包；附录 A P-N-6 的落地列写明由 0059 完成；第 19 节 T1 行注明相应辅助已由 0059 改为公共包 |
| 修改 | `docs/design/iam.md` | 第 16 节目录树与数据访问说明改为描述公共包；第 19 节 T1 行注明相应辅助已由 0059 改为公共包 |

### 2.2 与计划的偏差

- `WithPageSizeLimits` 是 Codec 的构造选项，不是 `Resolve` 的逐次参数：与 `WithMaxOffset` 一致，`Pager.Resolve(req, hashParts...)` 的签名保持不变；需要 1000 / 1000 的接口（device `ResolveDeviceTargets`）用同一密钥另建 `pagination.NewPager(key, previous, pagination.WithPageSizeLimits(1000, 1000))` 或 `NewCodec`。已与 device 设计终稿核对：`ResolveDeviceTargets` 的键集分页用 `Codec.Resolve` + `NextKeyset`，`ListDevices` 用默认 20 / 500 的 Codec（键集与 `skip` 偏移），两者各建一个 Codec 即可满足；设计原文「按接口指定的选项」未写明是构造选项，已改为描述实际 API，并在设计第 19 节末尾追加勘误。确认登记：设计文字的修改与新增导出符号（下面三条）已经设计负责人确认。
- `listing.InvalidFilter` 未出现在设计列出的符号中：iam 的日志、会话、用户、租户、部门过滤在 `ParseFilter` 之后还要报告 `field.filter` 错误，原来用 service 包内的 `invalidFilter`，抽取后由 `pkg/listing` 提供，device 也会用到。
- `aip.ErrConflict` 为新增导出：它是 `ExpectedRevision` 的返回值（原来引用各服务的 `biz.ErrConflict`）。
- 文件归属之外的修改：`pkg/errorx/constructors.go`、`errorx_test.go` 与两个服务的 `biz/errors.go`（评审建议的共用 `InvalidField`，见下方「评审发现的处理」）；`docs/design/device.md`（与终稿核对后的勘误）、`docs/design/product.md`、`docs/design/iam.md`（只改描述当前代码结构的文字，使其不再指向已删除的服务内文件；`T1` 行是任务交付记录，只追加「已由 0059 改为公共包」的注明，不改原有内容）。
- 本分支原基于 cebfbdd（P-D1 的早先提交），收尾时移到最新 main（5816988，含 P-D1 的 199e539 与 P-D3 的 5816988），无冲突。
- iam 的 `ListTenantStates` 自带页大小规范化（0、负数或超过 1000 取 1000），本次不改为 `WithPageSizeLimits`：改用后负数会变为 `INVALID_ARGUMENT`，属于外部行为变化。
- 评审发现的处理：
  - iam 资源名解析改用 `aip.ParseID` 会拒绝 `uuid.Nil`，改变 iam 的 reason（`APP_NOT_FOUND` → `ACCESS_KEY_NOT_FOUND`）与错误优先级：成立，已修复。iam 保留包内的 `parseID`（接受 Nil），新增 Nil 解析断言；1.3 的 `ParseID` 行已改写。
  - `ApplyFilter` 对前缀 + 非 `OpEq`、未定义的 Op 不报错（分别生成 `LIKE` 与 `=`）：成立，已修复。这类条件返回非 errorx 错误（对外为服务内部错误），新增 `TestApplyFilterInvalidCondition`。校验放在白名单查找之后，iam 原有的「未登记字段、Op 为零值」用例仍得到 `field.filter` 错误，断言不变。
  - `ApplyOrder` 的 `tiebreak` 未说明来源约束：成立，已在注释中写明必须是代码常量列名、不得来自请求（PG-39）；未改类型，调用点不变。
  - 三个包各有一份 field 校验错误构造：成立，已修复。`pkg/errorx` 新增 `InvalidField`，`pkg/listing`、`pkg/aip`、`pkg/db` 与两个服务的 `biz.InvalidField` 共用。
  - 记录未包含 `make ci` 与 `make cover-diff` 的结果：成立，已执行，结果见 2.3。
  - product `principal_test.go` 与 iam `TestCallerFrom` 中保留了 pkg 测试的副本：product 的两个测试成立，已删除；iam 的部分在修复第一条后改为测试 iam 自己的 `parseID`，不再是 pkg 测试的副本，保留。
  - `aip.ErrNilMessage` 无调用方却导出：成立，已删除哨兵错误，编码结果为 nil 时直接返回带「编码结果为空」文本的错误，测试改为断言错误文本。
  - 2.2 中记录了改动记录本身的更正过程：成立，已删除该条，启动错误文本只在 1.3 的 `paging.go` 行说明。
  - worktree `tmp/` 下残留实现阶段的临时文件：成立，已删除 `tmp/rv/` 与 `tmp/wd.txt`。

### 2.3 验证结果

下表为基于 main `5816988` 的结果。提交后又移到 main 的 `2059e23`（0061 P-D4、0062 P-D5 已合入）之上：只有设计第 19 节末尾的勘误段与 P-D4、P-D5 的勘误冲突，各段都保留；随后在 `2059e23` 上重跑：`make test-integration` 中只有与本任务无关的 `test/spike/mqtt` 的 `TestPacketIDCollision/不规避` 偶发失败（单独重跑 5 次通过，原因为断言早于服务端的异步回执，另立 0071 修复），其余模块全部通过；`make ci` 通过（退出码 0，变更行覆盖率 99.50%，395/397）。

| 命令 / 检查 | 结果 |
|---|---|
| `cd pkg && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `cd pkg && go test -race -count=1 ./...` | 全部通过 |
| `cd pkg && go test -race -cover ./errorx/ ./listing/ ./db/ ./pagination/ ./aip/` | errorx 100.0%、listing 98.2%（补用例后 99.1%）、db 97.7%、pagination 99.1%、aip 100.0% |
| `cd pkg && go test -run '^$' -fuzz FuzzParseFilter -fuzztime 65s ./listing/`（评审修复后重跑） | 通过：65s，约 1258 万次执行，无失败 |
| `TestResolvePageSizeLimits`、`TestPagerPageSizeLimits` | `WithPageSizeLimits(1000, 1000)`：`page_size=0` 取 1000，1000 不被截断，1001 按 1000；未设置时仍为 20 / 500；非法组合被 `NewCodec` 拒绝 |
| `cd services/iam && go build ./... && go vet ./... && go vet -tags integration ./... && go test -race -count=1 ./...` | 通过（conf、biz、data、catalog、weakpw、service、server） |
| `cd services/iam && go test -tags integration -race -count=1 ./...`（Docker，评审修复后重跑） | 通过：data 41s，server 299s |
| `cd services/product && go build ./... && go vet ./... && go vet -tags integration ./... && go test -race -count=1 ./...` | 通过 |
| `cd services/product && go test -tags integration -race -count=1 ./...`（Docker，评审修复后重跑） | 通过：data 19s，server 53s |
| `services/apigw`、`apps/iotctl`：`go build ./... && go vet ./...`；`test`：`go vet ./...`、`go vet -tags integration ./...` | 通过 |
| `golangci-lint run ./...` 与 `golangci-lint run --build-tags integration ./...`（pkg、iam、product） | 均 0 issues；`golangci-lint fmt --diff` 无差异 |
| `GOWORK=off go mod tidy -diff`（pkg、iam、product） | 无差异（未新增依赖） |
| `npx markdownlint-cli2@0.24.0`（全仓）；本记录的 Mermaid 图用 `minlag/mermaid-cli:12.0.1` 渲染；`scripts/check-change-record.sh --names` | 0 issues；渲染成功；命名检查通过 |
| 服务测试断言核对：`git diff -U0 -- 'services/**/*_test.go'` 中的 assert / require 行在类型名还原后与原文一致 | 除新增的多字节用例与 iam 的 Nil 解析用例外没有断言变化；被删除的断言均来自移入 pkg 的辅助测试 |
| 移到最新 main（5816988）后 `make test-integration`（全部模块，Docker） | 通过：iam data 39s、server 284s；product data 16s；其余模块全部 ok |
| 移到最新 main 后 `make ci`（BASE 默认 main；lint、docs-lint、`-race` 单测、test-scripts、cover-check、cover-diff（合并上一步的集成覆盖率）、secrets） | 通过：各模块 golangci-lint 0 issues，markdownlint 0 issues，Mermaid 290 个图校验通过，test-scripts 17 项通过；cover-check pkg 96.51%、protocol 98.89%、apigw biz 98.99%、iam biz 98.26%、product biz 95.40%；变更行覆盖率 99.24%（394/397，未覆盖的是两个 `wire.go` 中 `NewPager` 失败时的返回，以及 `pkg/listing/filter.go` 裸值为空的分支；后者随后补了用例 `empty_bare_value`（`state = (`），见下一行）；gitleaks 无泄漏 |
| `cd pkg && go test -race -count=1 -cover ./listing/`（补用例后）、`golangci-lint run ./listing/...` | 通过，listing 覆盖率 99.1%；0 issues |

### 2.4 遗留问题与后续事项

- iam 的 `ListTenantStates` 仍自带页大小规范化（负数取 1000），改为 `WithPageSizeLimits` 会使负数返回 `INVALID_ARGUMENT`；是否统一需要单独评估外部行为变化。
- iam 各资源自己的资源名解析（`parseUserName` 等）未改为 `aip.ParseName`（错误 metadata 各不相同，见 1.2）。
