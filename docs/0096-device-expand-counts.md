# 0096 扩展设备用量、成员计数与导入行号并兼容旧实例

| 项目 | 内容 |
|---|---|
| 编号 | 0096 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [PG-16、PG-51 至 PG-57](standards/database-postgresql.md)、[迁移检查](0091-deployment-lint.md)、[P1 清单核对](0093-p1-completion-handoff.md) |

## 一、计划

### 1.1 背景与目标

0091 的历史迁移报告中存在实际属于计数或序号的 integer 列。业务上限虽未超出范围，仍需按 PG-16 使用 bigint。先完成当前发布允许的兼容扩展与双写。

### 1.2 范围

限定 device 的设备与分组数量、活跃任务数、上传和导出次数、分组成员数、导入行号。不改原始迁移、API、事件、权限、配额或业务语义，不删除旧列，不直接改列类型，不在 SQL 迁移中回填租户数据。

### 1.3 方案要点

新增 goose 前滚迁移，增加带注释的可空 bigint 列。新版程序在原事务内从同一个结果写入两列，继续使用原列判断条件和提供读结果。新列不作为当前版本的读依据，避免旧实例单写产生的空缺或差异影响在线请求。补充真实 PostgreSQL 下的迁移、写入、旧实例兼容与恢复同步用例，更新服务设计，明确历史回填与切读的发布条件。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device 内部持久化与集成测试 |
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
| 新增 | `docs/0096-device-expand-counts.md` | 本记录 |
| 新增 | `services/device/internal/data/migrations/20261216182500_expand_device_counts.sql` | 为三张表新增七个可空 bigint 列、中文注释与三个 NOT VALID 下界约束 |
| 修改 | `services/device/internal/data/migrations/migrations_test.go` | 保留原版本段和重复检查，登记本次增量文件名，验证 UTC 时间 |
| 新增 | `services/device/internal/data/counts_integration_test.go` | 从前一版结构升级，验证迁移重跑、旧版写入、配额、下界检查、回滚、RLS、重新同步及跨批导入 |
| 修改 | `services/device/internal/data/{usage,group_usage,task_usage}.go` | 首次建行初始化五项计数，条件更新同时同步全部扩展值，涵盖日切和终态扣减 |
| 修改 | `services/device/internal/data/{device,group,import_row}.go` | 成员增删、设备及分组删除、分组更新、批量导入及状态推进同步扩展值 |
| 修改 | `services/device/internal/data/models_{group,usage,import_row}.go` | 映射可空扩展列，保留原列的读取与排序语义 |
| 修改 | `services/device/internal/data/models_test.go`、`services/device/internal/data/{device,group,task,export}_integration_test.go` | 对照表结构及模型，核对并发变更、配额、日切和任务清理后的两列 |
| 修改 | `docs/design/device.md` | 第 8.2.1 节登记过渡期读写、约束、业务上限与切读条件，第 19 节说明 T8 后的增量命名 |
| 删除 | 无 | 保留全部历史迁移 |

### 2.2 与计划的偏差

按原计划实施兼容扩展。`TestVersionSegment` 首次运行时只识别 T1 至 T6 的预留版本段。核对第 19 节后，为 T8 后的本次增量按 PG-48 单独登记完整文件名，保持各任务原有范围并新增 UTC 解析校验。数值下界独立于原列，允许旧实例单写。更新租户用量的任一计数时，同时从原列恢复其余四个扩展值。

### 2.3 验证结果

- 根目录执行 0091 的 `migrationlint`，Squawk 检查 22 份迁移，原有 25 项历史发现完整保留，新增迁移零发现。
- 在 `services/device` 执行 `go test -race -count=1 -shuffle=on ./internal/data/...`、`golangci-lint run ./internal/data/...` 通过。
- `go test -race -tags integration -count=1 -shuffle=on -run '^Test(CountMigrationRollingUpgrade|ImportRowNumberBatches|MigrateDownAndUp|VersionSegment)$' ./internal/data/...` 通过。PostgreSQL 实测旧实例可插入空扩展列，七项非法下界值均被拒绝，跨租户更新影响零行，业务错误同时回滚两列，1001 行导入跨批写入一致。
- 在 `services/device` 执行 `go test -race -tags integration -count=1 -shuffle=on -covermode=atomic -coverpkg=./... -coverprofile=../../tmp/device-validation.out ./...` 全部通过。使用本次 UTC 文件名复验了设备、分组、导入导出与清理路径，将覆盖率复制到 `.cache/cover-integration/services_device.out` 供变更行检查。
- `make ci BASE=c8a12fb` 通过。全仓 lint、285 份 Markdown、308 张 Mermaid 图、竞态单测与脚本检查均通过。合并集成覆盖率后变更语句行 52/52，密钥扫描无发现。`git diff --cached --check` 通过。

主干合入时 `make ci` 与 `services/device` 的全模块竞态集成测试再次通过，变更语句覆盖 52/52。Squawk 检查 24 份迁移，仅报告原 25 项历史提示。

另在 `services/device` 复测新旧应用共用新表结构。全程使用 testcontainers 的临时 PostgreSQL，未对开发环境执行数据写入。

- 保留新迁移，用 `go test -race -count=1 -shuffle=on -tags integration -overlay=<旧版映射> -v ./internal/data` 载入合入前的 9 个实现文件和配套测试。90 个顶层 Test 用例通过，3 个按开关运行的查询计划用例跳过。仅旧版 `TestModelsMatchSchema` 失败。该测试要求当前模型和所有表列一一对应，旧模型无法列出新增的 7 个列名。
- 在临时映射中仅为上述两处列集合比较加入这 7 个列名，保持精确相等和旧模型的实际写入、读回断言。设置 `IOT_DEVICE_EXPLAIN=1` 并以 `-timeout=20m` 重跑，94 个顶层 Test 用例全部通过，无跳过。仓库没有修改这两处断言。
- 用当前代码执行 `IOT_DEVICE_EXPLAIN=1 go test -tags integration -count=1 -run '^Test(ModelsMatchSchema|CountMigrationRollingUpgrade|ImportRowNumberBatches|ResolveDeviceTargetsExplain|DeviceQueryExplain|ProductDeletedExplain)$' -v -timeout=15m ./internal/data`，6 项全部通过，含原始模型一致性检查。每个查询计划测试含一个 100 万设备租户、500 个各 2000 台设备的租户。新旧代码均执行 45 条计划，设备列表与查询 26 条、设备目标 13 条、产品删除处理 6 条，扫描节点分类计数一致。

### 2.4 遗留问题与后续事项

滚动期间允许旧实例产生空缺和差异，查询、配额判断及索引仍使用原列。旧实例退出后按 PG-56 单独评审平台任务权限，分批校验和回填。下界约束验证、必填约束、行号新索引和切读按后续版本实施，停止旧写和删列按 PG-54 分阶段发布。此次没有扩大权限或调整业务上限。
