# 0186 提交信息规则：英文 header 与必填的改动说明

| 项目 | 内容 |
|---|---|
| 编号 | 0186 |
| 日期 | 2026-12-25 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [Git 工作流](standards/git-workflow.md)第 4 节；[AGENTS.md](../AGENTS.md) §2.4；[0012](0012-ci-pipeline.md)（提交信息检查） |

## 一、计划

### 1.1 背景与目标

仓库所有者要求提交信息详细说明改动，定义统一的书写规则，并且 header 不使用中文。此前 header 要求用中文描述，正文可选，只看提交历史无法得知一次提交具体改了什么。

目标是只读提交信息就能知道为什么改、改了哪些内容、如何验证，并由提交钩子和 CI 检查。

### 1.2 范围

- 做：在 AGENTS.md 与 Git 工作流规范中定义规则；增加单条提交信息的校验脚本，提交钩子和区间检查共用；增加脚本自测。
- 不做：不改写已有提交；不改变改动记录、分支与合并的规则。

### 1.3 方案要点

- header 为 `<type>(<scope>): <English description>`，只含 ASCII 可打印字符，不超过 100 字节，建议不超过 72。
- 正文必填，用中文写，固定为「背景：」「改动：」「验证：」三节，涉及接口、数据、事件、配置或部署时增加「影响：」。「改动：」逐条列出。
- 脚注必须用 `Refs:` 引用改动记录；`!` 与 `BREAKING CHANGE:` 同时出现。
- 通用格式由 commitlint 按 `.commitlint.yaml` 检查；commitlint 没有限制 header 字符和正文结构的规则，由 `scripts/check-commit-msg.sh` 补充。
- 撤销提交写成 `revert(<scope>): <English description>`，与其他类型使用同一套规则。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无运行时影响；提交钩子、`make lint-commits` 与 CI 的 docs job 按新规则检查，git-cliff 草稿的条目变为英文 |

### 1.5 风险与回滚

`feat/p2` 等分支上已有中文 header 的提交，在这些分支上执行 `make lint-commits` 会报错。合并到 `main` 时按规范 squash，只需最终的提交符合新规则。回滚只需撤销本次提交。

### 1.6 验证方式

脚本自测覆盖合规与各类不合规的提交信息；在临时仓库中经真实的提交钩子提交；`make ci`；本次提交自身通过校验。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0186-commit-message-rules.md` | 本记录 |
| 新增 | `scripts/check-commit-msg.sh` | 校验一条提交信息：调用 commitlint，并检查 header 字符范围、正文各节、`Refs:`、破坏性变更标记；`--header-only` 只校验 header |
| 新增 | `scripts/check-commit-msg-test.sh` | 上述脚本与 `check-commits.sh` 的自测，由 `make test-scripts` 执行 |
| 修改 | `scripts/check-commits.sh` | 逐个提交调用 `check-commit-msg.sh`；提交区间无效时报错退出 |
| 修改 | `.commitlint.yaml` | header 上限改为 100 字节；增加 scope 字符范围、句末句号和首尾空格检查；关闭默认忽略规则，使 `Revert "..."` 也受检查 |
| 修改 | `lefthook.yml` | commit-msg 钩子改为调用 `check-commit-msg.sh`，命令名为 `commit-message` |
| 修改 | `AGENTS.md`、`docs/standards/git-workflow.md` | 定义提交信息的格式、各节要求、脚注、正反示例与常见问题 |
| 修改 | `CONTRIBUTING.md`、`docs/standards/README.md`、`docs/standards/code-review-checklist.md`、`docs/architecture/platform-design.md`、`.github/PULL_REQUEST_TEMPLATE.md` | 同步规则摘要与检查方式 |
| 修改 | `Makefile`、`.github/workflows/ci.yml` | 更新 `lint-commits` 与 CI 步骤的说明文字 |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 的 Changed 增加一条 |

### 2.2 与计划的偏差

- 编号使用 0186：`main` 上的下一个编号是 0124，但 0124–0185 已由尚未合并的 `feat/p2` 与 `fix/script-timeout` 使用。
- 原 `check-commits.sh` 在提交区间无效时输出「没有需要校验的提交」并返回成功，随本次改写一并修正。

### 2.3 验证结果

- `scripts/check-commit-msg-test.sh`：30 项通过，覆盖合规信息、各类不合规信息、合并与 fixup 提交、Dependabot 提交和无效区间。
- 在临时克隆中安装 lefthook 后实际提交：中文 header 被拒绝；用 `-F`、编辑器加 `-v`、在 worktree 中提交合规信息均通过。
- `AGENTS.md` 与 Git 工作流规范中的三个完整示例均通过校验；git-cliff 能从新格式的提交生成草稿。
- `make ci` 的全部检查通过，分组执行：先执行 `lint`；其余 `docs-lint`、`test cover-check cover-diff`、`test-scripts secrets` 三组并行执行。Mermaid 校验 421 个图；本次没有 Go 代码变更，变更行覆盖率不适用。
- 本次提交的信息通过 `scripts/check-commit-msg.sh`。
- 未验证：GitHub Actions 上的实际运行（仓库不推送远端）。

### 2.4 遗留问题与后续事项

- 本仓库当前没有安装提交钩子（`.git/hooks` 中只有示例文件），执行 `make hooks` 后规则才会在提交时自动检查。钩子对全部 worktree 生效，各 worktree 须先执行 `make tools`。
- `feat/p2` 与 `fix/script-timeout` 上已有的提交不符合新规则，合并时 squash 为符合规则的提交。
