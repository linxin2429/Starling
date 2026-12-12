# 0073 device：删除设备标签 GIN 索引，RLS 表不为内置函数加 LEAKPROOF（ADR-0038）

| 项目 | 内容 |
|---|---|
| 编号 | 0073 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §5.5.2、§8.2、§8.6、§20 Q8、附录 A D-N-27；[0064](0064-device-devices-secrets-dsl-count.md) 第 2.3 节（EXPLAIN）；[ADR-0006](adr/0006-postgresql-per-service-with-rls.md)；新增 [ADR-0038](adr/0038-no-leakproof-on-builtin-functions-under-rls.md) |

## 一、计划

### 1.1 背景与目标

设备表 `FORCE ROW LEVEL SECURITY`。应用账号查询时 RLS 策略是安全屏障，用户条件中只有 LEAKPROOF 的运算符能作为索引条件。0064 第 2.3 节的 EXPLAIN 表明 jsonb 的 `@>`（`jsonb_contains`）与 `?`（`jsonb_exists`）不是 LEAKPROOF，应用账号用不上 `idx_device_tags`（GIN），`tags` 条件只能在租户内过滤：100 万设备的大租户上，稀有标签的列表约 37ms、计数约 131ms，受 3s 语句超时与按租户的查询并发约束。设计附录 A D-N-27 列出三种处理方式，等待平台决定。

仓库所有者已决定采用 D-N-27 的方案 ②：不把内置函数标为 LEAKPROOF，删除 `idx_device_tags`，`tags` 检索保持租户内过滤；P5 压测若不满足再评估。

目标：

1. 以 ADR-0038 记录平台级结论：行级安全表上不为内置函数加 LEAKPROOF；依赖非 LEAKPROOF 运算符的索引在 FORCE RLS 下无效，服务改写为 LEAKPROOF 运算符可用的形式，或不建这类索引。
2. device 以新迁移删除 `idx_device_tags`，消除用不到的索引带来的写放大与存储开销。
3. 测试、代码注释、设计文档与数据库规范改为描述当前有效行为。

### 1.2 范围

- 做：
  - 新增 ADR-0038，更新 ADR 索引（索引行、下一个编号 0039、主题表）。
  - `docs/standards/database-postgresql.md`：新增索引规则 PG-77（RLS 表上的索引条件只能是 LEAKPROOF 运算符，指向 ADR-0038）；PG-17（jsonb 键查询要有索引）、PG-36（`pg_trgm` GIN）补充与 PG-77 的关系；评审速查表登记。
  - 迁移 `20261207020100_drop_device_tags_index.sql`：删除 `idx_device_tags`，Down 按原定义重建。
  - `data_integration_test.go`：断言 `idx_device_tags` 不存在，设备表索引数 6 改为 5。
  - `device_explain_integration_test.go`：去掉标为 LEAKPROOF 与 GIN 形式比较的步骤，保留稀有标签列表与计数在当前状态（租户内过滤）下的 EXPLAIN，作为 D-N-27 的验收依据。
  - `dslsql.go`、`device_query.go` 中关于 `tags` 与 GIN 的注释改为当前行为并引用 ADR-0038。
  - `docs/design/device.md`：D10、第 5.5.2 节 `tags` 行与表后说明、第 8.2 节索引清单与说明、第 8.6 节 `tags` 行与计数行、第 17 节 data 集成测试中的 GIN 查询、第 20 节 Q8（已定）、附录 A D-N-27（由 0073 完成，指向 ADR-0038）。
- 不做：
  - 不改 DSL 的语法、语义与 SQL 编译（`tags` 仍编译为 `@>` / `?`）。
  - 不改 `pkg/db` 列表辅助的 `LIKE` 前缀（只用于小表的租户内过滤，见 ADR-0038 影响）。
  - 不改第 19 节（这是所有者的新决定，不是实现偏差）与第 21 节评审记录；不改 0064 等历史改动记录。

### 1.3 方案要点

- **ADR-0038**：决策为「不在内置函数上加 LEAKPROOF；RLS 表上的索引只为 LEAKPROOF 运算符可用的查询形式而建」。备选方案：① 超级用户把 `jsonb_contains`、`jsonb_exists`（及 `textlike` 等）标为 LEAKPROOF；② 租户内检索走不带 RLS 的只读视图并由服务显式附加租户条件；③ 删除用不到的索引、保持租户内过滤（选中）。否决理由：① 依赖超级用户在每个库执行、升级与恢复后易丢失、函数报错可能携带取值，破坏 RLS 的保证；② 绕开 RLS 的 fail-closed 保证，租户隔离退化为由每条 SQL 自觉附加条件。
- **迁移**：`DROP INDEX CONCURRENTLY IF EXISTS idx_device_tags`，单独成文件并加 `-- +goose NO TRANSACTION`（PG-55）。不并发的 `DROP INDEX` 需要设备表的 `ACCESS EXCLUSIVE` 锁，会排在长查询之后并阻塞后续读写；`CONCURRENTLY` 不阻塞，与设备表是否已有存量数据无关。Down 以 `CREATE INDEX CONCURRENTLY IF NOT EXISTS` 按原定义重建（只供开发回退，PG-50）。版本 `20261207020100` 在 T2 版本段，排在 T3～T6（0703～0706 段）之前，满足 `TestVersionSegment` 与 goose 顺序。
- **设备表索引**：删除后为 5 个（`pk_device`、`uk_device_tenant_id_product_id_name`、`idx_device_tenant_id_name`、`idx_device_tenant_id_created_at_id`、`idx_device_tenant_id_org_id`）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device：删除一个索引，查询计划不变（应用账号原本就用不上该索引） |
| API / proto | 无 |
| 数据库 / 迁移 | device 新增迁移 `20261207020100_drop_device_tags_index.sql`（`NO TRANSACTION`，`DROP INDEX CONCURRENTLY`） |
| 事件契约 | 无 |
| 配置 / 部署 | 无；数据库规范新增 PG-77，影响全部使用 RLS 的服务的索引设计评审 |

### 1.5 风险与回滚

- 风险：大租户的稀有标签列表与计数仍为租户内过滤（约 37ms / 131ms，100 万设备），设备数继续增长时可能接近语句超时。缓解：受按租户的查询并发与 3s 语句超时约束，超时返回 `TIMEOUT`；P5 压测若不满足，按 ADR-0038 写新 ADR 重新评估。
- 风险：`DROP INDEX CONCURRENTLY` 中途失败会留下 INVALID 索引。处理：按 PG-55 重新执行迁移（`IF EXISTS` 使重试幂等）。
- 回滚：生产只前滚；需要恢复索引时写新的前滚迁移以 `CREATE INDEX CONCURRENTLY` 重建。开发环境可执行本迁移的 Down。

### 1.6 验证方式

- `cd services/device && go build ./... && go vet ./... && go vet -tags integration ./...`
- `go test -race ./...`（含 `TestVersionSegment`）
- `go test -race -tags integration ./internal/data/... ./server/...`（迁移 up / down 往返、索引断言、RLS 测试、DSL 语义测试）
- `IOT_DEVICE_EXPLAIN=1 go test -tags integration -run TestDeviceQueryExplain ./internal/data/`：EXPLAIN 用例在删除索引后仍能运行
- `golangci-lint run ./...` 与 `--build-tags integration ./...`
- `make docs-lint`
- `make test-integration` 与 `make ci`（提交前）

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0073-device-drop-tags-gin-index.md` | 本记录 |
| 新增 | `docs/adr/0038-no-leakproof-on-builtin-functions-under-rls.md` | ADR-0038（已接受）：RLS 表上不为内置函数加 LEAKPROOF，依赖非 LEAKPROOF 运算符的索引改写查询形式或不建；备选「标记 LEAKPROOF」「无 RLS 只读视图」「规范化检索表」及否决或暂不采用的理由；复审条件 |
| 新增 | `services/device/internal/data/migrations/20261207020100_drop_device_tags_index.sql` | `NO TRANSACTION`；Up `DROP INDEX CONCURRENTLY IF EXISTS idx_device_tags`；Down 以 `CREATE INDEX CONCURRENTLY IF NOT EXISTS` 按原定义重建 |
| 修改 | `docs/adr/README.md` | 索引登记 ADR-0038，下一个编号 0039，「存储」主题加 0038，新增步骤中的当前最大编号改为 0038 |
| 修改 | `docs/standards/database-postgresql.md` | 文首「相关决策」登记 ADR-0038；新增 PG-77（RLS 表上只为 LEAKPROOF 运算符可用的查询形式建索引，按类型列举 LEAKPROOF 的运算符及查询方法，禁止 `ALTER FUNCTION … LEAKPROOF`）；PG-17 增加 RLS 表上 jsonb GIN 的例外；PG-36 注明 `pg_trgm` GIN 在 RLS 表上用不上；PG-37 要求以应用账号在 RLS 下执行 EXPLAIN；评审速查表新增一行 |
| 修改 | `services/device/internal/data/data_integration_test.go` | `TestSchemaCommentsAndRLS`：设备表索引数 6 改为 5，断言 `idx_device_tags` 不存在 |
| 修改 | `services/device/internal/data/device_explain_integration_test.go` | 删除标为 LEAKPROOF 与两种 GIN 形式比较的步骤；稀有标签的列表（`=`、`:*`）与计数并入主用例，以当前状态（租户内过滤）输出计划 |
| 修改 | `services/device/internal/data/dslsql.go`、`services/device/internal/data/device_query.go` | `tags` 条件的注释改为当前行为（不走索引、租户内过滤，ADR-0038） |
| 修改 | `docs/design/device.md` | D10；第 5.5.2 节 `tags` 行与「RLS 与索引条件」说明；第 8.2 节设备表索引（5 个）与 `tags` 说明；第 8.6 节 `tags` 行与计数行；第 17 节 data 集成测试的 `tags` 条件查询；第 20 节 Q8（已定）；附录 A D-N-27（由 0073 完成，指向 ADR-0038） |

### 2.2 与计划的偏差

实现与计划一致。评审后做了以下修正：

| 评审意见 | 核实 | 处理 |
|---|---|---|
| PG-77 把 LEAKPROOF 运算符概括为「`=`、大小比较」过宽 | 成立：`postgres:17.11` 中 `numeric_eq` / `numeric_lt` / `numeric_ge`、`jsonb_eq` / `jsonb_lt`、`array_eq` / `array_lt` 的 `proleakproof` 为 `f`；`text`、`uuid`、`int2/4/8`、`bool`、`date`、`timestamptz`、`bytea`、`inet` 的 `=` 与 `<` 为 `t` | PG-77 改为按类型列举，写明以 `pg_operator.oprcode` → `pg_proc.proleakproof` 的查询为准，并以 `numeric(19,4)` 金额列为反例；ADR-0038 落地约定 2 补充「同一类型的运算符不一定都是 LEAKPROOF，`numeric`、jsonb、数组的比较都不是」 |
| 记录中「稀有标签列表扫描整个租户」与「过滤掉 99980 行」矛盾 | 成立：200 台稀有标签设备均匀分布，LIMIT 21 反向扫描 100001 行即凑满（100001 − 21 = 99980），约为大租户的 10%；只有计数扫描整个租户 | 2.3 节 EXPLAIN 表改为「时间索引反向扫描约 10 万行凑满一页」；设计 §8.6 `tags` 行改为「列表在匹配少于一页或集中在早期创建的设备时扫描整个租户，计数在匹配数不到截断值时总是扫描整个租户」 |
| ADR-0038 复审条件提到「规范化检索表」，但备选方案中没有 | 成立 | 备选方案与「各方案优缺点」新增「为不能改写的检索建规范化检索表」（多一张表、写放大、与 `tags` 列的一致性、DSL 改为半连接 / 反连接），暂不采用的理由为当前代价在约束之内；决策结果与复审条件引用该方案 |
| ADR-0038 背景中账号没有 BYPASSRLS 引用 PG-22 不准确 | 成立：账号属性在 PG-03 的账号表中 | 改为「PG-03、PG-22」 |
| 规范文首「相关决策」没有登记 ADR-0038 | 成立 | 文首「相关决策」加入 ADR-0038 |
| 验证缺 `make ci` | 成立 | 提交前执行 `make test-integration` 与 `make ci`，结果见 2.3 节 |

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `cd services/device && go build ./... && go vet ./... && go vet -tags integration ./...` | 通过 |
| `go test -race -count=1 ./...`（services/device） | 通过：conf、biz、data、migrations（含 `TestVersionSegment`，新迁移在 T2 版本段）、service、server |
| `go test -race -tags integration -count=1 ./internal/data/... ./server/...` | 通过：data 14.4s（含 `TestSchemaCommentsAndRLS` 的索引断言、`TestMigrateDownAndUp` 全部 down 到 0 再 up，即新迁移的 Down 与 Up 都在真实库上以 `NO TRANSACTION` 执行）、migrations 1.0s、server 105.5s |
| `.cache/tools/bin/golangci-lint run ./...`、`--build-tags integration ./...`（services/device） | 0 issues |
| `make docs-lint` | markdownlint 0 issues（215 个文件）；294 个 Mermaid 图校验通过；改动记录与 ADR 的命名、编号检查通过 |
| `IOT_DEVICE_EXPLAIN=1 go test -tags integration -run TestDeviceQueryExplain -v ./internal/data/` | 通过，26 条计划；数据集写入与 ANALYZE 34s |
| `make test-integration`（全仓） | 通过：87 个包 ok，无 FAIL；services/device 的 data 14.9s、migrations 1.1s、server 105.1s |
| `make ci` | 通过：golangci-lint 逐模块 0 issues、`lint-proto`（buf lint / format、api-linter、reason 唯一性）、模块架构检查、actionlint、`lint-tidy` 通过；docs-lint（markdownlint 0 issues、294 个 Mermaid 图、改动记录与 ADR 命名编号检查）通过；`-race` 单测全部通过；覆盖率门禁达标（pkg 96.47%、protocol 98.89%，device biz 93.29%）；变更行覆盖率相对 main 没有可统计的变更语句（本次 Go 改动只有注释与集成测试）；`check-change-record.sh` 自测 17 项通过；gitleaks 无泄露 |
| 移到 main `ab512b2`（0072 合入，无冲突）后：`make ci` | 通过（退出码 0；变更行无可统计语句） |
| `postgres:17.11` 中查询 `pg_proc.proleakproof`（核对 ADR-0038 与 PG-77 的列举） | `texteq`、`text_lt`、`text_ge`、`uuid_eq`、`uuid_lt`、`timestamptz_lt`、`int8eq`、`text_pattern_ge`、`text_pattern_lt` 以及 `int2` / `int4`、`bool`、`date`、`bytea`、`inet`（`network_*`）的 `=` 与 `<` 为 `t`；`textlike`、`jsonb_contains`、`jsonb_exists`、`jsonb_eq` / `jsonb_lt`、`numeric_eq` / `numeric_lt` / `numeric_ge`、`array_eq` / `array_lt`、`pg_trgm` 的 `similarity_op`、`word_similarity_op` 为 `f` |

删除索引后 `tags` 条件的 EXPLAIN（应用账号在 RLS 下执行，页大小 20；计划与 0064 第 2.3 节相同，应用账号原本就用不上该索引）：

| 查询 | 计划要点 | 执行时间 |
|---|---|---|
| `tags.region="sh"` / `tags.region:*` | `idx_device_tenant_id_created_at_id` 反向扫描 + `@>` / `?` 过滤 | 0.19 / 0.06ms |
| 稀有标签 `tags.rare="x"` / `:*` | 同上，时间索引反向扫描约 10 万行凑满一页（过滤掉 99980 行，约为大租户的 10%） | 66.6（冷缓存，读取 3511 页）/ 12.2ms |
| 小租户 `tags.region="sh"` | 租户索引 + 过滤 + 排序 | 1.3ms |
| 计数 `tags.region="sh"` / `tags.rare="x"` | 并行顺序扫描 + 过滤 | 175 / 170ms |

耗时与 0064 同级（0064 中稀有标签列表 37ms 为热缓存），远低于 3s 语句超时，符合第 8.6 节。

### 2.4 遗留问题与后续事项

- P5 压测：大租户的稀有标签列表与计数若不满足语句超时或延迟目标，按 ADR-0038 的复审条件评估（优先备选方案「规范化检索表」），结论写新 ADR。
- 其他服务设计 RLS 表的索引时按 PG-77 评审；当前 iam、product 的列表前缀条件（`pkg/db` 的 `LIKE`）没有对应的 `text_pattern_ops` 索引，只用于单租户数据量小的表，不受影响。
