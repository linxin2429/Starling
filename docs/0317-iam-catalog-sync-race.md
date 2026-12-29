# 0317 消除 IAM 集成测试与启动目录同步的竞态

| 项目 | 内容 |
|---|---|
| 编号 | 0317 |
| 日期 | 2026-12-29 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [IAM 设计](design/iam.md)第 5.3、9.5 节、TEST-03、[0303](0303-incremental-ci.md) |

## 一、计划

### 1.1 背景与目标

`main` 在 `d8a58be1` 上的 GitHub CI 失败（运行 52493825572）。唯一失败的作业是 `integration (1)`，`TestAuthRefreshIntegration` 准备数据时报 `ROLE_CODE_DUPLICATED`。目标是消除这一偶发失败的根因，使 `main` 的 CI 恢复通过。

### 1.2 范围

- 做：IAM 集成测试的建租户辅助、依赖它的同步用例和回归测试。
- 不做：目录同步的实现与调度、CI 工作流、Dependabot 升级 PR。

### 1.3 方案要点

iam 当选 `catalog.iam` 的 leader 后立即同步一次平台目录，为目录版本落后的租户写入内置角色。这一步在后台执行，可能晚于 `/readyz` 就绪。测试辅助写入的租户目录版本为 0，首轮同步落在「建租户」与「用例写入模板角色」之间时，两者写入同一角色编码。

生产中开通租户在同一事务内写入内置角色和当前目录版本，不存在这个窗口。因此让测试租户默认处于当前目录版本，与开通完成的租户一致，同步按版本跳过它，结果不再取决于时刻。验证同步本身的用例用 `CatalogBehind` 声明租户版本落后。

没有采用等待首轮同步结束的做法。测试库中没有租户时，首轮同步不产生可观察的结果，等待需要为测试在服务中增加信号。

只调整测试数据，无新增状态转换或并发协议，不单独建模。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无，仅 iam 的测试代码 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

若有用例依赖首轮同步补写角色或递增权限版本，改动后会稳定失败，由 iam 全部集成测试核对。可单独撤回本提交。

### 1.6 验证方式

临时推迟首轮同步并在建租户后等待，把窗口放大到必现，对比修复前后的 `TestAuthRefreshIntegration`。新增回归测试在修复前须因角色编码冲突失败。随后执行 iam 全部集成测试、`make test-integration` 与完整 `make ci`，推送后以 GitHub CI 的结果为准。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `services/iam/internal/testutil/testutil.go` | `CreateTenant` 默认写入当前目录版本。`TenantSpec` 以 `CatalogBehind` 取代没有用例使用的 `CatalogVersion`，声明租户版本落后 |
| 修改 | `services/iam/internal/data/catalog_sync_integration_test.go` | 新增 `TestCatalogSyncSkipsFixtureTenant`，核对同步不改动默认的测试租户，用例可以写入模板角色 |
| 修改 | `services/iam/internal/data/data_integration_test.go` | 两个目录同步用例声明租户版本落后 |
| 修改 | `services/iam/server/server_integration_test.go` | 同步组件用例声明租户版本落后。`TestServeEndToEnd` 直接断言角色不存在，不再轮询等待首轮同步结束 |

### 2.2 与计划的偏差

集成测试只运行 iam 模块（`make test-integration SHARD=13/23`，分片数等于模块总数）。改动的辅助位于 `services/iam/internal`，其他模块无法引用。全部分片由推送后的 GitHub CI 执行。

### 2.3 验证结果

- 复现：临时让首轮同步推迟 2 秒，并在平台租户建好后等待 4 秒。修复前 `TestAuthRefreshIntegration` 以与 CI 相同的调用链报 `ROLE_CODE_DUPLICATED`，修复后在同样的等待下通过。临时等待已移除。
- 回归测试：`TestCatalogSyncSkipsFixtureTenant` 在修复前因同步改动了租户、写入角色报 `ROLE_CODE_DUPLICATED` 而失败，修复后通过。
- iam 全部集成测试（带 `-race`）通过。
- 完整 `make ci` 通过，没有可统计的生产代码变更行。
- 自审核对了 iam 中调用 `SyncTenant`、`SyncAll` 和启动同步组件的全部集成用例，依赖版本落后的三个用例均已声明。
- 尚未验证：GitHub CI 需推送后才能运行。

### 2.4 遗留问题与后续事项

- Dependabot 的 #27 因 `paho.golang` 的 `AddToSession` 签名变化编译失败，#25 因 `lefthook` 与 `glob` 的版本不兼容编译失败，两者需要单独适配。#5 和 #14 只有 `docs` 作业失败，须由负责人按 [Git 工作流](standards/git-workflow.md)第 5 节追加改动记录。其余升级 PR 的失败未分析。
