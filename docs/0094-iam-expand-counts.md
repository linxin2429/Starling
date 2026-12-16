# 0094 扩展 IAM 登录失败计数与部门排序列并兼容旧实例

| 项目 | 内容 |
|---|---|
| 编号 | 0094 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [PG-16、PG-51 至 PG-57](standards/database-postgresql.md)、[迁移检查](0091-deployment-lint.md)、[P1 清单核对](0093-p1-completion-handoff.md) |

## 一、计划

### 1.1 背景与目标

0091 的历史迁移报告中存在实际属于计数或序号的 integer 列。业务上限虽未超出范围，仍需按 PG-16 使用 bigint。先完成当前发布允许的兼容扩展与双写。

### 1.2 范围

限定 iam 的登录失败次数、部门排序号。校验权限目录版本的可存储上界，避免同步时静默截断。不改原始迁移、API、事件、权限、配额或业务语义，不删除旧列，不直接改列类型，不在 SQL 迁移中回填租户数据。

### 1.3 方案要点

新增 goose 前滚迁移，增加带注释的可空 bigint 列。新版程序在原事务内从同一个结果写入两列，继续使用原列判断条件和提供读结果。新列不作为当前版本的读依据，避免旧实例单写产生的空缺或差异影响在线请求。补充真实 PostgreSQL 下的迁移、写入、旧实例兼容与恢复同步用例，更新服务设计，明确历史回填与切读的发布条件。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam 内部持久化与集成测试 |
| API / proto | 不变 |
| 数据库 / 迁移 | 仅增列，沿用 RLS 与既有角色 |
| 事件契约 | 不变 |
| 配置 / 部署 | 应用发布前先运行 migrate up，旧程序兼容新增列 |

### 1.5 风险与回滚

新增列只对应用双写生效。业务回滚可运行旧程序并保留扩展后的结构。旧实例全部退出后才能按 PG-56 在受控平台任务中分批校验与回填。下一版本评审切读，后续才停止旧写和清理旧列。

### 1.6 验证方式

执行受影响包的竞态单测、真实 PostgreSQL 集成测试、Squawk 与 make ci，确认原迁移未变，仍可用旧应用写入，重跑迁移与新版双写正确。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0094-iam-expand-counts.md` | 本记录 |
| 新增 | `services/iam/internal/data/migrations/20261216182500_expand_iam_counts.sql` | 两个可空 bigint 列、注释及登录失败计数的非负约束 |
| 新增 | `services/iam/internal/data/count_expansion_integration_test.go` | 真实 PostgreSQL 验证升级、旧实例写入、双写恢复、事务回滚、RLS、非负约束和目录版本边界 |
| 修改 | `services/iam/internal/biz/{catalog.go,misc_test.go}`、`services/iam/internal/data/catalog_sync.go` | 拒绝存储范围外的目录版本，取消写入时的静默截断 |
| 修改 | `services/iam/internal/data/{auth.go,department.go,user.go,models_department.go,models_user.go}` | 新建、排序更新、失败、锁定、成功登录与解锁按原列双写 |
| 修改 | `services/iam/internal/data/{auth_integration_test.go,user_models_test.go,user_unit_test.go}` | 核对计数状态、增列与模型一致性、批量插入语句 |
| 修改 | `docs/design/iam.md` | 记录过渡期的读写依据、校验、回填和切读顺序 |
| 删除 | 无 | 既有迁移与原始列完整保留 |

### 2.2 与计划的偏差

原 `failed_login_count` 有非负约束，扩展列沿用该约束。按 PG-54 使用 `NOT VALID` 避免本次部署扫描历史行。允许空值，未加两列相等约束，兼容旧程序。更新原批量写入测试，按列清单长度计算参数位置并校验两列在同一条 SQL 中。

### 2.3 验证结果

以下 Go 命令在 `services/iam` 执行。

- `go test -race -count=1 -shuffle=on ./internal/biz ./internal/data ./internal/data/catalog` 通过。
- `go test -race -tags integration -shuffle=on -count=1 -run '^Test(IAMCounts|AuthRepoRecordLogin|SchemaComments)' ./internal/data` 通过。
- 在仓库根目录使用 0091 的 `migrationlint` 检查 22 份 SQL，仅报告 25 项原有历史发现，新增迁移零告警，未放宽任何规则。
- `go test -race -tags integration -count=1 -shuffle=on -covermode=atomic -coverpkg=./internal/data -coverprofile="$PWD/../../.cache/cover-integration/services_iam_data.out" ./internal/data` 通过，覆盖率 97.1%。PostgreSQL 测试库退到 `20261111019000`，以旧列清单插入数据，再前滚两次。新列保持可空、无默认值，历史行和旧写入方的空缺不影响读取。新版同步双写、旧实例单写后的校正、失败窗口与清零、事务回滚、RLS 阻止越权、非负约束拒绝负数（`23514`）和目录版本边界均通过。
- `go test -race -count=1 -tags integration -shuffle=on -run '^Test(MigrationJob|MigrateAndCommands|CatalogSyncComponent|ServeEndToEnd)$' ./server` 通过，覆盖独立迁移作业、命令行、同步组件与服务端到端装配。
- 仓库根目录运行 `make ci` 通过，静态检查、285 份 Markdown、308 个 Mermaid 图、全仓竞态单测、脚本自测及密钥扫描均通过。IAM 业务层覆盖率 98.26%，合并数据层集成覆盖率后变更语句行覆盖率 100%（15/15）。

合入主干时，`make ci` 与 `services/iam` 的全模块竞态集成测试再次通过。Squawk 检查 22 份迁移，仍仅有 25 条历史提示。另在该服务目录用 `go test -race -count=1 -shuffle=on -overlay=<临时映射> -tags integration -v ./internal/data` 保留新迁移、还原合入前的业务代码及其测试，131 个顶层 Test 用例通过。FuzzRefreshDecode 的种子用例也通过，旧版本兼容复测无跳过。

### 2.4 遗留问题与后续事项

按 PG-51、PG-56，历史租户行的回填和切读不在本次发布内。旧实例全部退出后需单独为回填任务评审最小权限，分批核对并恢复空值及差异，验证非负约束，再按发布顺序切读、停写与清理原列。若应用回退，保留扩展结构并在下一轮切读前重新核对。目录版本仍使用 integer，API、事件与角色授权不变。
