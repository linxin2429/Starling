# 0020 P0 完整性审计的收尾修正

| 项目 | 内容 |
|---|---|
| 编号 | 0020 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 + 技术验证（收尾） |
| 状态 | 已完成 |
| 关联 | [0019 P0 总验收](0019-p0-acceptance.md)；设计文档 §4、§5.5；ADR-0023；AGENTS.md §2.5、§3.1 |

## 一、计划

### 1.1 背景与目标

0006–0019 合入后做了一次只读的 P0 完整性审计，结论是 P0 已完成、没有 blocker，另有若干 minor 缺口。本次修正其中可以直接机械处理的几项，让文档、门禁与代码一致。

### 1.2 范围

- 做：
  - `test/go.mod` 未 tidy（缺 `github.com/kylelemons/godebug` 间接依赖）：执行 `make tidy`；
  - 新增 `make lint-tidy`（逐模块 `go mod tidy -diff`）并纳入 `make lint`，防止再次漂移；
  - 测试类目标（`test`、`test-integration`、`e2e`、`spike-*`）把 `TMPDIR` 指向仓库 `./tmp/`，满足 AGENTS.md §2.5；
  - 设计文档 §4：限流选型由 `redis_rate v10` 改为自研 GCRA（ADR-0023）；
  - 设计文档 §5.5：登记 pkg 实际使用的 Valkey key 前缀 `iot:rl:*`、`iot:ib:*`、`iot:nonce:*`；
  - `release.yml` 中已过时的注释（任务 G 已完成，images job 缺的是镜像仓库地址与凭据）。
- 不做（需要仓库所有者决定或属于 P1）：
  - ADR-0019～0023 状态评审、LICENSE、安全邮箱；
  - 推送仓库让 GitHub Actions 实际运行、govulncheck / trivy 实跑（当前 vuln.go.dev 访问返回 EOF）；
  - Valkey 新前缀对应的 ACL 用户（随 P1 使用这些前缀的服务一起加）；
  - `pkg/app` 装配失败时的 `Close`、第三方许可证清单 `docs/security/`、MQ-10 指标（列入 P1 前置）。

### 1.3 方案要点

- `lint-tidy` 对工作区每个模块与 tools 模块执行 `GOWORK=off go mod tidy -diff`，有差异即失败。
- `TMPDIR` 用目标级变量导出，只影响测试类目标；目录由 order-only 前置条件创建。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | Makefile 新增 `lint-tidy`、测试目标的 `TMPDIR`；`test/go.mod`；设计文档；`release.yml` 注释 |

### 1.5 风险与回滚

只涉及门禁、依赖整理与文档。`lint-tidy` 若误报，可从 `lint` 的前置中移除。回滚即还原本提交。

### 1.6 验证方式

`make tidy` 后 `make lint-tidy` 通过；`make ci` 全绿。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0020-p0-audit-followups.md` | 本改动记录 |
| 修改 | `test/go.mod` | `make tidy` 补齐间接依赖 `github.com/kylelemons/godebug` |
| 修改 | `Makefile` | 新增 `lint-tidy` 并纳入 `lint`；`test`、`test-integration`、`e2e`、`spike-*` 的 `TMPDIR` 指向 `./tmp/gotest` |
| 修改 | `tools/cmd/diffcover/main_test.go` | 「不是 git 仓库」用例设置 `GIT_CEILING_DIRECTORIES`，不再依赖临时目录位于仓库之外 |
| 修改 | `docs/architecture/platform-design.md` | §4 限流选型改为自研 GCRA（ADR-0023）；§5.5 登记 `iot:rl:*`、`iot:ib:*`、`iot:nonce:*` |
| 修改 | `.github/workflows/release.yml` | 更新 images job 的过时注释 |
| 修改 | `AGENTS.md`、`README.md`、`CONTRIBUTING.md` | 命令表中 `make lint` 的说明加上 go.mod 整理检查 |
| 修改 | `CHANGELOG.md` | 追加条目 |

**仓库外的操作**：删除了 P0 并行任务的测试运行在 2026-11-08 留下的 8 个悬空匿名卷，以及从脏工作树构建的镜像 `iot-platform/iotctl:22294eb-dirty`。2026-09-15 的匿名卷不属于本项目，保留；`iot-platform-local/*` 镜像按 0006 的约定保留。

### 2.2 与计划的偏差

- `TMPDIR` 改到仓库内后，`diffcover` 的「不是 git 仓库」用例失败：`t.TempDir()` 位于仓库内，git 向上找到了本仓库。按测试意图修正用例（限制 git 的查找上界），没有回退 `TMPDIR` 方案。
- `AGENTS.md`、`README.md`、`CONTRIBUTING.md` 的命令表同步更新，计划中未列出。

### 2.3 验证结果

- `make tidy` 后 `make lint-tidy`：api、apps/iotctl、pkg、protocol、sdk/device-go、test、tools 全部无差异。
- `TMPDIR=./tmp/gotest` 下 `go test -race -count=3 ./cmd/diffcover/` 通过。
- `make ci` 退出码 0：lint（含 lint-tidy）、docs-lint（139 个 Mermaid 图）、`-race` 单测、脚本自测、覆盖率门禁（pkg 96.10%）、gitleaks 无泄漏。
- 集成测试在 `TMPDIR=./tmp` 下的可用性：P0 审计已用该设置执行 `make test-integration`，6 个模块 42 个包全部通过，本次未重复执行。

### 2.4 遗留问题与后续事项

见 1.2「不做」：ADR-0019～0023 评审、LICENSE、安全邮箱、推送后 CI 实跑与漏洞扫描、新 Valkey 前缀的 ACL 用户、`pkg/app` 的 `Close`、`docs/security/` 许可证清单、MQ-10 指标。这些是进入 P1 前的待办，由仓库所有者决定优先级。
