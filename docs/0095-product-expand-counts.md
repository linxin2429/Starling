# 0095 扩展产品配额与物模型计数列并兼容旧实例

| 项目 | 内容 |
|---|---|
| 编号 | 0095 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [PG-16、PG-51 至 PG-57](standards/database-postgresql.md)、[迁移检查](0091-deployment-lint.md)、[P1 清单核对](0093-p1-completion-handoff.md) |

## 一、计划

### 1.1 背景与目标

0091 的历史迁移报告中存在实际属于计数或序号的 integer 列。业务上限虽未超出范围，仍需按 PG-16 使用 bigint。先完成当前发布允许的兼容扩展与双写。

### 1.2 范围

限定 product 的产品数量、物模型版本和台账的列数与行字节数，以及分类排序号。不改原始迁移、API、事件、权限、配额或业务语义，不删除旧列，不直接改列类型，不在 SQL 迁移中回填租户数据。

### 1.3 方案要点

新增 goose 前滚迁移，增加带注释的可空 bigint 列。新版程序在原事务内从同一个结果写入两列，继续使用原列判断条件和提供读结果。新列不作为当前版本的读依据，避免旧实例单写产生的空缺或差异影响在线请求。补充真实 PostgreSQL 下的迁移、写入、旧实例兼容与恢复同步用例，更新服务设计，明确历史回填与切读的发布条件。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | product 内部持久化与集成测试 |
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
| 新增 | `docs/0095-product-expand-counts.md` | 本记录 |
| 新增 | `services/product/internal/data/migrations/20261216182603_expand_product_counts.sql` | 四表六个可空 `bigint` 列、注释和 `NOT VALID` 范围约束，保留测试环境回退路径 |
| 新增 | `services/product/internal/data/counts_integration_test.go` | 真实 PostgreSQL 迁移、旧版本单写、新版同步、事务回滚和 RLS |
| 修改 | `services/product/internal/data/{models_category,models_thing_model,models_usage}.go` | 扩展列类型、插入列清单，保留原读取列 |
| 修改 | `services/product/internal/data/{category,product_init,thing_model,usage}.go` | 在原语句内同步写入排序、台账、版本预算和租户数量 |
| 修改 | `services/product/internal/data/{models_product_test,migrations/migrations_test}.go` | 检查读写列差异、初始迁移版本段及新增迁移文件名 |
| 修改 | `docs/design/product.md` | 补齐存储模型、种子与历史数据过渡说明 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

首次单测显示 `TestVersionSegment` 只接受 T1～T5 预分配的初始号段。本次保留初始号段规则，单独登记新增 SQL 的完整文件名，并对嵌入的 SQL 版本逐个校验 UTC 时间戳。未修改既有 SQL 和 Go 迁移。新列沿用原值域的 `CHECK` 约束，按 PG-54 分阶段验证。

### 2.3 验证结果

- 在仓库根目录执行 0091 提供的 `migrationlint`，共扫描 22 份 SQL 迁移，25 项历史发现保持原样，新增迁移无告警。
- 在 `services/product` 执行 `go test -race -shuffle=on -count=1 ./internal/data/...`，通过。
- 在 `services/product` 执行 `go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile=../../.cache/cover-integration/services_product.out ./...`，全部通过。新增用例在 PostgreSQL 17.11 的旧结构写入数据后执行两次 `up`，验证历史行与十个种子品类不被回填、旧实例单写后的排序和配额、新版本与台账同步、超额回滚和租户隔离。
- 在 `services/product` 执行 `go test -race -count=1 -shuffle=on -tags integration -overlay=../../tmp/legacy-data/overlay.json -run '^Test(CategoryRepo|UsageQuota|UsageQuotaConcurrent|ThingModelRepo|ProductInit.*|ProductRepo|CategoryAndProductFlow|ThingModelFlow)$' -v ./internal/data ./server`，8 项通过。临时 overlay 使用 `c8a12fb` 原版的 7 个仓储与模型文件和配套单测，保留新迁移，验证旧版读写逻辑在扩展后仍能完成品类、并发配额、产品与物模型发布等流程。
- `make ci BASE=c8a12fb` 通过，含静态检查、文档与 308 张 Mermaid 图校验、竞态单测、脚本自测、覆盖率门禁和密钥扫描。product 业务层覆盖率 95.40%，合并集成测试后变更行覆盖率 100%（25/25）。

合入主干时，`make ci` 与 `services/product` 的全模块竞态集成测试再次通过。Squawk 检查 23 份迁移，仍仅有 25 条历史提示。另在该服务目录用 `go test -race -count=1 -shuffle=on -overlay=<临时映射> -tags integration -v ./internal/data` 保留新迁移、还原合入前的业务代码及其测试，54 个顶层 Test 用例通过。旧版本兼容复测无跳过。

### 2.4 遗留问题与后续事项

本次仅完成扩展和双写。旧程序仍可回滚，单写时新列允许为空或过期。原始品类种子不会写新列，即使新建库也要在后续核对。旧写入者退出后按[设计第 8.2 节](design/product.md#82-postgresql-表清单)安排受限平台任务回填，分批校验并准备排序索引，后续发布再切读与清理。物模型版本的应用账号仍无更新权限。
