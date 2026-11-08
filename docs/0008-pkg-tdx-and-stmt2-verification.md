# 0008 TDengine 访问库 pkg/tdx 与 STMT2 技术验证④

| 项目 | 内容 |
|---|---|
| 编号 | 0008 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 + 技术验证 |
| 状态 | 已完成 |
| 关联 | 设计文档 §5.5、§10；`docs/standards/database-tdengine.md`；ADR-0005、ADR-0008；新增 ADR-0019；交接文档 0004 §3.5.1 C |

## 一、计划

### 1.1 背景与目标

data 服务（writer、api）是 TDengine 的唯一访问方（TD-01），它依赖一套统一的访问库来完成连接、schema 管理、STMT2 批量写入和受限查询。设计 §10 把「TDengine STMT2 批写吞吐、自动建子表、负载下 ADD COLUMN、复合主键幂等」列为 P0 四项技术验证之一，TD-25 还要求确认「无复合主键的属性表跨批次只写部分列时的覆盖语义」。

本次目标：

1. 实现 `pkg/tdx`，满足交接文档 3.5.1 C 的全部交付物，且能以 `CGO_ENABLED=0` 编译（只用 `taosWS` 与 `ws/unified`）。
2. 在真实的 `tdengine/tsdb:3.4.3.9` 上实际执行验证 1–8 项，结论写入 ADR-0019。
3. 结论影响 §5.5 时，同步修订设计文档与 TDengine 规范。

### 1.2 范围

- **做**：
  - `pkg/tdx`：配置、连接（多 taosAdapter 端点）、健康检查、标识符校验、TSL 类型映射与行长预算、schema 操作、STMT2 批量写入（自动建子表、错误分类、瞬时错误重试、指标）、查询构造器（三要素强制、INTERVAL、`PARTITION BY tbname`、游标分页）、查询保护（并发、点数、时间范围）。
  - `pkg/testutil`：TDengine 测试容器（镜像版本集中定义，TEST-25）。
  - 单元测试（覆盖率 ≥ 80%）、fuzz（标识符与查询构造器）、集成测试（`//go:build integration` + testcontainers）。
  - 技术验证代码 `test/spike/tdengine`（build tag `spike`）与 `make spike-tdengine` 目标；`.golangci.yml` 的 `run.build-tags` 与测试规范 TEST-47 登记新 tag。
  - ADR-0019 及索引；必要时修订设计文档 §5.5 与 `database-tdengine.md`。
- **不做**：
  - data 服务本身（writer 攒批、singleflight 补偿 DDL、JetStream ack 逻辑属于 P2）。
  - TDengine 账号授权脚本与 `iotctl` 建库脚本（任务 G / P2）。
  - 本地 compose 中的 TDengine 服务（任务 A）。

### 1.3 方案要点

**连接**：`tdx.Open` 用同一份 `unified.Config` 创建两类连接，均为纯 Go WebSocket 实现。

- 查询与 DDL：`taosWS.NewConnector` + `sql.OpenDB`，得到 `*sql.DB` 连接池。
- 写入：若干个 `ws/unified` 客户端组成写会话池，每个会话缓存已 prepare 的 STMT2 语句。
- 多个 taosAdapter 端点 + `autoReconnect`，由驱动做故障切换（TD-37）；连接时区固定 UTC（TD-45）。
- 驱动的参数插值不转义字符串，因此 `tdx` 不使用 `?` 插值：查询构造器自行生成字面量，ID 一律校验为 32 位十六进制，其余字符串统一转义。

**写入**：`WriteBatch` 生成 `INSERT INTO ? USING db.stable (标签列) TAGS (?, …) (列) VALUES (?, …)`，一次 Exec 绑定多张子表；按 prepare 返回的字段类型做值转换，超出范围或类型不符返回 `ErrInvalidData`。

```mermaid
flowchart LR
  B["WriteBatch(batch)"] --> V["校验：标识符、列数、行数、值类型"]
  V --> S["取写会话<br/>（按 SQL 复用 STMT2）"]
  S --> E["Bind + Exec"]
  E -->|成功| M["指标：行数 / 耗时 / 批大小"]
  E -->|连接类错误| R["退避重试（时钟注入）"]
  R --> S
  E -->|列不存在等| SM["ErrSchemaMismatch<br/>（丢弃缓存语句）"]
  E -->|超出 KEEP| EX["ErrExpired"]
  E -->|值非法| IV["ErrInvalidData"]
```

**错误分类**：`ErrSchemaMismatch`（调用方按 TD-28 补 DDL 后重试）、`ErrInvalidData`（永久错误转 DLQ）、`ErrExpired`（过旧数据丢弃）、`ErrUnavailable`（重试耗尽，NAK 退避）。

**指标**：按 TD-62 输出 `iot_tdx_*` 七个指标，标签只用低基数取值。

**技术验证**：testcontainers 启动 `tdengine/tsdb:3.4.3.9`（随机端口、独立网络），逐项验证：

| # | 验证项 | 方法 |
|---|---|---|
| 1 | STMT2 吞吐 | 批量 100 / 500 / 1000 / 5000 行 × 并发 1 / 4 / 8 / 16，统计 rows/s 与单批 P50 / P99 |
| 2 | 自动建子表 | `USING … TAGS` 写入新子表，核对子表数与标签值；同批多子表 |
| 3 | 负载下 ADD COLUMN | 持续写入时执行 `ALTER STABLE … ADD COLUMN`，记录写入错误、延迟抖动和旧语句是否失效 |
| 4 | 复合主键 | `(ts, mid)` 相同覆盖、`mid` 不同共存，NULL 写入语义 |
| 5 | 无复合主键表同 ts 部分列写入 | 显式列子集与绑定 NULL 两种方式，核对其他列是置 NULL 还是保留，给出明确结论 |
| 6 | CACHEMODEL 下 LAST 延迟 | `none` / `last_row` / `last_value` / `both` 四种库各写同样数据，测 `LAST` / `LAST_ROW` 的 P50 / P99 |
| 7 | KEEP | 写入早于 KEEP 的数据的错误码；KEEP 与 DURATION 约束 |
| 8 | 多端点故障切换 | 一个 taosd + 两个 taosAdapter，写入中停掉当前 adapter，验证切换与数据完整；三副本集群验证方案写入 ADR |

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（data 服务在 P2 使用本库） |
| API / proto | 无 |
| 数据库 / 迁移 | 无（TDengine schema 由 data 服务运行时管理） |
| 事件契约 | 无 |
| 配置 / 部署 | `pkg/go.mod` 新增 driver-go、testcontainers-go；`test/go.mod` 依赖 pkg；Makefile 新增 `spike-tdengine`；`.golangci.yml` 的 build tag `spike`（合并时 main 已由 0015 加入） |

### 1.5 风险与回滚

- **驱动行为与文档不一致**：以实测为准，写入 ADR；驱动封装在 `pkg/tdx` 内部，替换驱动只影响本包。
- **并行任务冲突**：`pkg/go.mod`、`Makefile`、`.golangci.yml`、`test/go.mod` 可能与其他任务冲突，合并时按「取并集 → tidy」处理。
- **回滚**：删除 `pkg/tdx`、`pkg/testutil/tdengine.go`、`test/spike/tdengine` 与相关依赖，撤销文档修订即可；无数据迁移。

### 1.6 验证方式

- `CGO_ENABLED=0 go build ./...`（pkg 模块）。
- `make ci` 全绿（lint、docs-lint、`-race` 测试、覆盖率、gitleaks）。
- `go test -race -tags integration ./tdx/...`（pkg 模块）实际通过。
- `make spike-tdengine` 实际执行，数据写入 ADR-0019。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0008-pkg-tdx-and-stmt2-verification.md` | 本改动记录 |
| 新增 | `docs/adr/0019-tdengine-stmt2-verification.md` | 技术验证④报告（状态：提议），含验证 1～8 与补充的账号权限验证的实测数据与结论 |
| 新增 | `pkg/tdx/client.go`、`config.go` | `Config`（多 taosAdapter 端点、超时、连接池、写会话、重试）、`Open` / `DB()` / `Checker()` / `Close()`；查询用 `taosWS` 连接池，写入用按库划分的 `ws/unified` 会话池；关闭驱动不安全的客户端插值 |
| 新增 | `pkg/tdx/session.go` | 写连接与 STMT2 语句缓存（LRU）、写会话池；写连接的 WebSocket 握手超时可配置（`DialTimeout`） |
| 新增 | `pkg/tdx/write.go` | `WriteBatch`：STMT2 + `USING … TAGS` 自动建子表、同名子表合并、按 prepare 返回的列元数据转换类型、逐行收集非法行（含标签个数不符的子表）、`NotBefore` 过滤过期行、语句过期后强制重新 prepare（每批最多 2 次）、超长值在当前会话上复核一次列宽、瞬时错误指数退避重试（时钟注入）、ctx 到期中断请求 |
| 新增 | `pkg/tdx/schema.go` | `EnsureDatabase` / `DescribeDatabase`、`EnsureSuperTable`（含复合主键）、`AddColumns`（先 DESCRIBE 再比对，加列与加宽 VARCHAR，行长预算复核，并发加列视为成功）、`DescribeSuperTable`、`DropTables` |
| 新增 | `pkg/tdx/query.go` | 受限查询构造器（时间范围、tenant_id、LIMIT 三要素强制；INTERVAL/FILL、`PARTITION BY tbname` + SLIMIT、STATE_WINDOW、INTERP、`(ts[, 主键])` 游标分页（只按 ts 翻页时强制单设备，复合主键游标显式按 `(ts, 主键)` 排序）、函数白名单）与 `Client.Query` |
| 新增 | `pkg/tdx/guard.go` | 查询保护：租户并发、点数 / 设备数、时间范围不超过 KEEP |
| 新增 | `pkg/tdx/ident.go`、`types.go`、`errors.go`、`metrics.go` | 标识符校验与子表命名、TSL 类型映射与行长预算、错误分类（服务端错误码取自镜像内 `taoserror.h`）与 errorx 哨兵、`iot_tdx_*` 指标 |
| 新增 | `pkg/tdx/*_test.go` | 单元测试（脚本化 database/sql 驱动与写连接替身）、3 个 fuzz 目标（标识符、字符串转义、查询构造器防注入）、集成测试 `tdx_integration_test.go` |
| 新增 | `pkg/testutil/tdengine.go` | TDengine 测试容器（随机端口、可加入网络、只运行 taosAdapter 的模式；build tag `integration \|\| spike`） |
| 修改 | `pkg/testutil/images.go`、`doc.go` | 镜像常量 `TDengineImage` 集中定义；包注释注明 TDengine 容器同时用于 `-tags spike` |
| 新增 | `test/spike/tdengine/*_spike_test.go` | 技术验证代码（build tag `spike`），含三节点集群验证 |
| 修改 | `pkg/go.mod`、`pkg/go.sum`、`test/go.mod`、`go.work.sum`；新增 `test/go.sum` | 新增依赖（见 2.5）；test 模块依赖 pkg（replace 指向 `../pkg`、`../api`） |
| 修改 | `Makefile` | 新增 `spike-tdengine` 目标 |
| 修改 | `docs/standards/testing.md` | TEST-47 登记 `spike` tag；分层表中的技术验证行 |
| 修改 | `docs/standards/database-tdengine.md` | 按 ADR-0019 修订 TD-08、TD-25、TD-28、TD-35～TD-37（TD-36 补充 `TDENGINE_INTERNAL` 的处理）、TD-43（单设备 ts 游标限制）、TD-52、TD-55（补偿表）、TD-59、指标表（登记 `query_kind=meta`、计数口径） |
| 修改 | `docs/architecture/platform-design.md` | §5.5 写入约定、最新值回填方式、社区版授权限制与补偿 |
| 修改 | `docs/adr/README.md` | 登记 ADR-0019；保留 main 的编号说明（下一个可用编号 0024，0020、0022 预留给其余 P0 技术验证） |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加条目 |

### 2.2 与计划的偏差

| 偏差 | 原因 |
|---|---|
| 验证 8 除单节点 + 两个 taosAdapter 外，还实际运行了三节点集群（3 dnode、3 mnode、REPLICA 3）与 taosAdapter 假死（`docker pause`）场景 | 镜像入口脚本支持 `TAOS_FIRST_EP` 组建集群，本机资源足够，实测比只写方案更有说服力 |
| 新增补充验证：账号权限（TD-52 原定「在 P0 技术验证中确认」） | 实测发现社区版不支持 `GRANT`，影响规范中的账号分离设计，同步修订 TD-52、TD-55 与设计文档 |
| `Config` 增加 `DialTimeout`；`WriteBatch` 在执行中也响应 ctx（到期时关闭写连接中断请求） | 验证 8 发现 taosAdapter 假死时驱动请求不受 ReadTimeout 约束（单批阻塞约 40s），驱动默认握手超时 45s |
| gorilla/websocket 由驱动间接依赖的 v1.5.0 升到 v1.5.3 并成为直接依赖 | 自定义写连接的拨号函数需要引用其类型；顺带取最新补丁版本 |
| ADR-0019 状态为「提议」 | 按 ADR 流程，需仓库所有者与架构组评审后改为「已接受」 |
| 查询保护 `Guard` 超出交接文档列出的交付物 | TD-62 规定 `iot_tdx_query_rejected_total` 由 `pkg/tdx` 统一输出，因此一并实现 TD-47 的三类保护 |
| 审查后修复：写入的语句刷新逻辑重写 | 原实现用缓存语句校验出任何非法行都丢弃语句并换会话重试，最多 `WriteConnsPerDB + 1` 次；并发时其他写入不断在被清空的会话上重新 prepare，本批刷新次数耗尽后以 `TDENGINE_INTERNAL` 整批失败，且每个含非法行的批次都会清掉一条缓存语句。改为：只有「超长」类非法行（可能源于加宽 DDL 后的过期列宽）才在当前会话上重新 prepare 一次复核，复核结果即最终结果；执行失败后下一次尝试强制重新 prepare（每批最多 2 次），不再依赖换会话 |
| 审查后修复：`checkTable` 校验标签个数 | 标签个数不符原本在驱动 Bind 时报错并被归为 internal，与「标签非法只影响该子表（Row=-1）」不符 |
| 审查后修复：只按 ts 的游标限定单设备；复合主键游标显式 `ORDER BY ts, 主键` | 多设备超级表查询在同一 ts 有多行时，只按 ts 翻页会漏行；复合主键游标显式排序后由集成测试 `TestCompositeCursorAcrossDevices` 在多设备、同 ts 场景下验证升降序均不漏不重 |
| 审查后修复：指标口径 | 瞬时错误改为只在重试耗尽时按批计数（原来每次重试都 +1）；失败批次的耗时也计入 `write_duration_seconds`；规范指标表登记 `query_kind=meta` |
| 审查后修复：rebase 到最新 main | 解决与 main 的冲突：`TDengineImage` 移入 `pkg/testutil/images.go`，删除重复的包注释，`tdengine.go` 加 build tag `integration \|\| spike`（testcontainers 不再是 pkg 的非测试依赖）；ADR 索引保留 main 的编号说明 |
| 合并到 main 时：不再修改 `.golangci.yml` | main 已由 0015（LwM2M 技术验证②）把 `spike` 加入 `run.build-tags`，本任务的同一改动在 rebase 后为空；TEST-47 与分层表合并双方表述（tag 由 0015 引入，`make spike-tdengine` 为示例）；ADR 索引同时登记 0019 与 main 的 0021、0023，预留编号更新为 0020、0022；`pkg/go.mod`、`test/go.mod` 与 mq / LwM2M 任务的依赖取并集（klauspost/compress 取较高的 v1.20.3）后 `make tidy` |
| 审查后修复：ADR-0019 数据来源 | 原 ADR 称数据取自「最后一次运行」并引用已删除的 `tmp/spike-tdengine.txt`，与本记录「取自倒数第二次」矛盾；统一为「表格取自第 5 次、账号权限与集群第 4 次结果取自第 6 次」，并补跑第 7 次作为复核，把其 `RESULT` 输出全文作为附录入库 |

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `CGO_ENABLED=0 GOWORK=off go build ./...`（pkg 模块） | 通过 |
| `GOWORK=off go test -race -shuffle=on -count=3 ./tdx/`（pkg 模块） | 通过，`pkg/tdx` 覆盖率 93.5% |
| `go test -run='^$' -fuzz=<目标> -fuzztime=15s ./tdx/`（3 个 fuzz 目标） | 均通过，未发现失败输入 |
| `GOWORK=off go test -race -count=1 -tags integration ./tdx/`（pkg 模块） | 通过（约 33s）：schema 生命周期、自动建子表与查询（游标、INTERVAL + PARTITION、STATE_WINDOW、INTERP、三要素）、复合主键幂等、加列与加宽后继续写入、KEEP、部分列语义、错误码 |
| `make spike-tdengine` | 共完整运行 7 次，第 3 次起全部通过。ADR-0019 正文表格取自第 5 次，账号权限与验证 8 集群第 4 次结果取自第 6 次（约 371s）；第 7 次为审查修复后的复核运行（约 357s，10 个验证全部通过，验证 3 写入 14 158 批、错误 0），其 `RESULT` 输出全文作为 ADR-0019 附录入库 |
| 审查修复后：`GOWORK=off go test -race -shuffle=on -count=3 ./tdx/`（pkg 模块） | 通过；新增 `TestWriteBatchCachedStatementInvalidRows`、`TestWriteBatchConcurrentInvalidRows`（4 个会话、200 个并发批次、每批 1 行合法 + 1 行非法：类型非法时 prepare ≤ 4 次，超长时 ≤ 4 + 200 次，均无错误）、`TestWriteBatchRefreshForcesFreshStatement` |
| 审查修复后：`GOWORK=off go test -race -count=1 -tags integration ./tdx/ ./testutil/`（pkg 模块） | 通过（约 37s），含新增 `TestCompositeCursorAcrossDevices`（多设备同 ts、Limit 2 翻页，升降序均不漏不重；标签个数不符与类型非法只隔离对应子表 / 行） |
| 审查修复后：`CGO_ENABLED=0 GOWORK=off go build ./...`；`go list -deps ./tdx/` | 通过；`pkg/tdx` 的依赖中不含 testcontainers |
| `make ci`（rebase 到最新 main 后） | 全绿：lint（含 `spike` tag 与 actionlint）、docs-lint（111 个 Mermaid 图）、`-race` 单测、覆盖率（pkg 96.01%）、变更行覆盖率 93.23%、gitleaks |
| 合并到 main 前（rebase 到 080a8f3 后）：`make tools && make ci`；`go test -race -count=1 -tags integration ./tdx/... ./testutil/...`（pkg 模块）；`go vet -tags spike ./spike/...`（test 模块） | 全绿：覆盖率 pkg 96.05%、变更行 93.23%、gitleaks 无泄漏；`pkg/tdx` 集成测试通过（约 38s）；spike 代码 vet 通过 |

验证 5 的明确结论：无复合主键的属性表在同一 ts 只写部分列时，**未列出的列保留原值**（落盘前后一致），**绑定 NULL 的列被覆盖为 NULL**。据此 data-writer 只写上报列、禁止用 NULL 填充缺失属性（TD-25、TD-35）。

### 2.4 遗留问题与后续事项

- ADR-0019 需仓库所有者与架构组评审，通过后改为「已接受」。
- 审查修复期间 GitHub 下载 git-cliff 发布包持续返回 504，本 worktree 的 `make tools` 复用了本机另一 worktree 已安装的同版本二进制（`git-cliff 2.14.2`，版本经脚本同样的方式核对）；与本次代码无关。
- 超长值触发的列宽复核每批最多多一次 prepare；若设备持续上报超长字符串，P2 可按 `iot_tdx_write_errors_total{kind="invalid"}` 观察并在 processor 侧按物模型提前截断或拒绝。
- data-api 专用 taosAdapter 的 `rejectQuerySqlRegex` 配置在 P2 落地 data 服务时验证（TD-55 补偿项）。
- 吞吐数据来自共享主机上的单节点，P5 在生产规格磁盘与网络下复测（含 `WAL_LEVEL`）。
- 查询连接池（taosWS）的握手超时为驱动默认 45s 且无法配置，data-api 的查询需要设置 ctx 超时并依赖 taosAdapter 存活探针；可关注驱动后续版本是否开放配置。
- 列集合较多的产品会增加缓存语句数量，P2 统计实际列集合数后再调整 `MaxStmtsPerConn`。
- 本地 compose 中的 TDengine（任务 A）与 `iotctl` 建库脚本（任务 G）需采用本 ADR 的库参数（`WAL_LEVEL 2`、`CACHEMODEL 'both'`、KEEP ≥ 3 × DURATION）。

### 2.5 新增第三方依赖

| 依赖 | 版本 | 理由 | 许可证 | 维护状态 |
|---|---|---|---|---|
| `github.com/taosdata/driver-go/v3` | v3.8.2（2026-07-09，最新） | TDengine 官方 Go 驱动；只使用纯 Go 的 `taosWS` 与 `ws/unified`，不引用 taosSql / wrapper | MIT | 官方维护，未归档，最近提交 2026-09 |
| `github.com/testcontainers/testcontainers-go` | v0.45.0（2026-11-05，最新） | 集成测试与技术验证启动真实依赖（TEST-25） | MIT | 活跃，未归档 |
| `github.com/gorilla/websocket` | v1.5.3（2024-06，最新） | 驱动的传递依赖；自定义写连接拨号函数需引用其类型 | BSD-2-Clause | 未归档，2023 年恢复维护后更新较慢（最近提交 2025-03），属驱动依赖，随驱动评估 |
