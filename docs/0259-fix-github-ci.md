# 0259 修复 GitHub CI 的失败项

| 项目 | 内容 |
|---|---|
| 编号 | 0259 |
| 日期 | 2026-12-27 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | ADR-0019、ADR-0020、DEP-50、SEC-91、TD-06～TD-08、改动记录 0243 |

## 一、计划

### 1.1 背景与目标

`main` 在 GitHub 上的 `ci` 与 `p1-e2e` 工作流持续失败，本机检查却能通过。目标是找出两种环境的差异并修复根因，使两个工作流通过。

| job | 现象 | 根因 |
|---|---|---|
| integration | `TestApplyRealTDengine` 建库 `iot_rollup` 时报 `Vnodes exhausted` | TDengine 的 vnode 上限默认为 CPU 核数 × 2 + 5。运行器为 4 核，上限 13；库计划有 7 个库，每个库默认 2 个 vgroup，共需 14 |
| integration | `TestSandboxVectors/recycle/1` 没有得到编译成功的样本 | 样例常量 `1n<<1000000000n` 占 119 MiB，在运行器上求值总是超过 100 ms 编译时限 |
| integration | 全部模块在一个 job 中串行执行，约需 35 分钟，一个模块失败后其余模块不再执行 | P2 增加了大量集成测试，失败项只能逐个暴露，每次都要重新等待 |
| lint | `TestComposeMigrationAccess` 中 `docker compose config` 退出码 1 | 运行器自带 Compose 2.38.2，带 `--no-env-resolution` 时仍要求 `env_file` 存在；干净检出中没有 `make env` 生成的 `data/secrets/*.env` |
| security | trivy 在 `third_party/mochi-mqtt/go.mod` 报告 12 个 HIGH | fork 按 ADR-0020 保留上游 go.mod，其中的旧版本不进入产物；`services/connector` 实际构建使用的版本均已包含修复 |
| p1-e2e | 首次写入种子失败 | `make seed` 先执行 `iotctl tdengine init`，与建库失败的原因相同 |

### 1.2 范围

- 做：修复上表的失败项，以及修复后在同一工作流中暴露出的其他失败。
- 不做：调整 TDengine 库计划与 vgroup 数；升级 fork 的上游依赖；处理 Dependabot 的 PR。

### 1.3 方案要点

- 测试容器与本地 Compose 的 TDengine 显式设置 `TAOS_SUPPORT_VNODES=32`，容量不再随机器核数变化。库计划不变，已有环境不会出现参数差异。
- 沙箱样例的常量改为 `1n<<550000000n`（约 66 MiB）。子进程的 `VmData` 仍超过 128 MiB 的更换阈值，求值耗时约为原来的 55%。被测的时限与阈值不变。
- 集成测试按模块序号轮流分成三个 job 并行执行。新增模块自动归入其中一个分片；`SHARD` 没有选中任何模块时报错。
- Compose 检查使用临时项目目录，并按 `docker-compose.yaml` 中的 `env_file` 放置空文件；命令失败时输出 Compose 的错误信息。
- trivy 只排除 `third_party/mochi-mqtt/go.mod` 一个文件。引用 fork 的模块仍被扫描，fork 代码的可达漏洞由 govulncheck 检查。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 本地 Compose 的 TDengine 新增 `TAOS_SUPPORT_VNODES`，下次 `make up` 会重建该容器，数据卷保留 |
| CI | `integration` 变为三个 job，覆盖率产物改名为 `coverage-integration-<序号>`；trivy 排除一个文件 |

### 1.5 风险与回滚

- vnode 上限只限制可创建的数量，不增加已有 vnode 的资源占用。
- fork 的 go.mod 不再由 trivy 检查，上游安全修复仍按 ADR-0020 每月人工比对。
- 回滚：还原本次提交。

### 1.6 验证方式

- 用 `docker run --cpus=4` 复现 vnode 上限并确认设置生效。
- 用 Compose 2.38.2 与本机版本分别运行 `TestComposeMigrationAccess`。
- 在受限容器中测量不同常量的求值耗时与 `VmData`，运行 `TestWorkerContainer`。
- 核对三个分片的模块合计等于全部模块且没有重复。
- 在 GitHub 运行器上对修复分支执行 `ci`（含 PR 才执行的检查）与 `p1-e2e`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0259-fix-github-ci.md` | 本记录 |
| 修改 | `pkg/testutil/tdengine.go`、`deploy/compose/docker-compose.yaml` | 设置 `TAOS_SUPPORT_VNODES=32` |
| 修改 | `services/script/internal/data/executor/vectors_test.go` | 缩小编译期常量样例 |
| 修改 | `test/helm/compose_test.go` | 使用临时项目目录与空的 `env_file`，失败时输出错误信息 |
| 修改 | `Makefile` | `test-integration` 支持 `SHARD=<序号>/<总数>` |
| 修改 | `.github/workflows/ci.yml` | integration 分为三个 job，cover-diff 合并各分片的覆盖率，trivy 排除 fork 的 go.mod |
| 修改 | `docs/standards/git-workflow.md` | 更新 integration 与 cover-diff 的说明 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `docker run --cpus=4` 时 `support_vnodes` 为 13，设置后为 32；`TestApplyRealTDengine` 通过。
- `TestComposeMigrationAccess` 在 Compose 2.38.2 与 5.5.1 上通过。
- 限制为 1 核时，`1n<<1000000000n` 12 次中有 3 次超过编译时限；`1n<<500000000n` 与 `1n<<600000000n` 全部通过，`VmData` 分别为 133～137 MiB 与 145～150 MiB。`TestWorkerContainer` 通过。
- 三个分片合计 19 个模块，与 `go list -m` 一致，没有重复；`SHARD=4/3` 报错退出。
- 本机 `make ci` 的各项检查通过。`golangci-lint` 首次因本机负载过高超过 10 分钟时限，单独重跑后通过。
- `p1-e2e` 在 GitHub 上通过（run 52062870494）：2 个包、25 个顶层用例，无跳过。
- PR #24 的 `ci` 全部 job 通过（run 52066831887），包括 PR 才执行的 `buf breaking`、改动记录、提交信息检查和 `cover-diff`。三个集成测试分片各用 11～12 分钟，`cover-diff` 下载并合并了三份分片覆盖率。

### 2.4 遗留问题与后续事项

无。
