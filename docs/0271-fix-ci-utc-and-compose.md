# 0271 修复 UTC 时区与 Compose 2.38 下的失败项

| 项目 | 内容 |
|---|---|
| 编号 | 0271 |
| 日期 | 2026-12-28 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [0259](0259-fix-github-ci.md)、[0258](0258-p3-acceptance.md)、[本地环境说明](ops/local-environment.md) |

## 一、计划

### 1.1 背景与目标

P3 合入 `main` 后首次在 GitHub 上运行 `ci`（run 52317385674），五个用例失败，本机检查全部通过。目标是修复两种环境的差异，使 `ci` 通过。

| job | 用例 | 根因 |
|---|---|---|
| integration | `TestInspectionPostgres`、`TestStoreEndToEnd/Rollback`、`TestBranchesCrash` | 断言直接比较 `time.Time`。数据库读出的时间使用本地时区，从 JSON 恢复的时间在 UTC 环境中使用 `time.UTC`，时刻相同而内部表示不同。本机为东八区，两者恰好一致 |
| lint | `TestComposeMigrationAccess` | Compose 2.38.2 的 `config` 输出不含 `env_file`，测试据此判断口令文件的归属，因此找不到 NATS 的补证口令文件 |
| lint | `TestComposeClusterConfig` | 压测编排把 `!reset` 写在多个服务共用的 YAML 锚点中，2.38.2 没有对每个服务都生效，接入节点同时带有 `network_mode` 与 `networks`，编排无效 |

最后一项不只影响测试：[本地环境说明](ops/local-environment.md)支持 Compose v2.24 及以上，而 `make load-up` 在 2.38.2 上无法解析编排。

### 1.2 范围

- 做：修复上表五个用例，使压测编排在 2.38.2 与 5.5.1 上得到相同的结果。
- 不做：修改服务代码；调整压测环境的副本、端口与资源；改变支持的 Compose 版本范围。

### 1.3 方案要点

- 时间断言只比较时刻。单个游标比较时刻与 ID；重放结果含多层时间字段，按序列化内容比较，其余字段的覆盖不变。
- Compose 检查在替身口令文件中写入标记变量，由合并后的服务环境判断口令文件的归属。它检查 `extends` 与合并之后的最终结果，不依赖各版本的输出字段。替身位于临时目录，检查不读取本地口令，因此不再需要 `--no-env-resolution`。
- 压测编排的 `!reset` 从共用锚点移到各服务中。`x-scaled` 使用同样的写法，一并修改。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | `docker-compose.load.yaml` 的写法改变，5.5.1 的展开结果不变，正在运行的压测环境不需要重建 |

### 1.5 风险与回滚

新增多副本服务时若忘记写 `ports: !reset []`，副本会争用宿主端口，`TestComposeClusterConfig` 会检查多副本服务没有端口映射。回滚只需还原本次提交。

### 1.6 验证方式

- 三个集成用例分别以 `TZ=UTC` 与 `TZ=Asia/Shanghai` 运行。
- 编排用例分别用 Compose 2.38.2 与 5.5.1 运行，并比较修改前后与两个版本之间的展开结果。
- 执行 `make ci`，推送后核对 GitHub 上的 `ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0271-fix-ci-utc-and-compose.md` | 本记录 |
| 修改 | `services/data/internal/data/pg/inspection_integration_test.go` | 游标分别比较时刻与 ID |
| 修改 | `services/rule/internal/data/sink/recovery_integration_test.go`、`services/rule/internal/data/workflow/branches_crash_notify_integration_test.go` | 首次结果与重放结果按序列化内容比较 |
| 修改 | `test/helm/compose_test.go`、`test/helm/recovery_test.go` | 由合并后的服务环境判断口令文件的归属；端口检查覆盖全部多副本服务 |
| 修改 | `deploy/compose/docker-compose.load.yaml` | `!reset` 从 `x-scaled`、`x-connector` 移到各服务 |

### 2.2 与计划的偏差

原有的端口检查只覆盖部分多副本服务，没有包括 `scheduler`、`script-p0` 与 `script-p1`。改为检查副本数大于 1 的全部服务。

### 2.3 验证结果

- 修改前以 `TZ=UTC` 运行三个集成用例，全部失败，`TZ=Asia/Shanghai` 全部通过；修改后两种时区均通过。
- 修改前用 Compose 2.38.2 运行两个编排用例，错误与 GitHub 上一致；修改后 `test/helm` 的全部用例在 2.38.2 与 5.5.1 上通过，`make lint-helm` 通过（helm 4.3.3）。
- 压测编排在 5.5.1 上的展开结果与修改前逐字节相同。2.38.2 与 5.5.1 的展开结果只在 `bind.create_host_path` 默认值的显示方式上不同。
- `make ci` 通过。没有启动压测环境。

### 2.4 遗留问题与后续事项

`make ci` 不包含 `lint-helm`，它需要另外安装 helm，因此编排问题只能由 GitHub 上的 lint job 发现。修改 `deploy/compose` 或 Helm 模板后，应在本机执行 `make lint-helm`。
