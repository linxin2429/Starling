# 0294 为 AI 编码代理增加命令审批规则与目录规则提示

| 项目 | 内容 |
|---|---|
| 编号 | 0294 |
| 日期 | 2026-12-29 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [0292](0292-agent-verification-rules.md)、`AGENTS.md` 第 1、2.4、4 节 |

## 一、计划

### 1.1 背景与目标

0292 把容易做错的内容写成了按目录加载的规则，当时没有增加 hook 和命令审批规则。仍有两个缺口：

- 少数命令执行后无法恢复，或者会影响本仓库以外的数据，目前只有文字约定。开发机通常还运行其他项目，`docker volume prune` 一类命令会一并删除它们的数据卷。
- Codex 不会自动加载 `.claude/rules/`，只能依靠它自己记得运行 `scripts/agent-rules.sh`。

目标是让这几类命令在执行前得到确认或被拒绝，并在 Codex 修改文件时自动提示适用的目录规则。

### 1.2 范围

- 做：
  - `.claude/settings.json`：Claude Code 的审批规则。
  - `.codex/rules/starling.rules`：Codex 的审批规则。
  - `.codex/hooks.json` 与 `scripts/agent-rules.sh --hook`：Codex 修改文件时提示适用的目录规则。
  - `scripts/agent-rules.sh` 支持 `.worktree/<名称>/` 下的路径。
- 不做：
  - 不增加结束时运行门禁、编辑后格式化一类的 hook。门禁耗时和占用内存都较多，格式由提交钩子检查。
  - 不增加 `allow` 规则，不替使用者放宽权限。
  - 不把应由所有人遵守的检查做成代理专用的规则。这类检查应放在提交钩子、lint 和 CI 中。

### 1.3 方案要点

- **只管难以恢复的操作**：删除数据卷、推送、在日常环境执行 `make e2e`。能由提交钩子或 CI 发现、又容易改正的问题不在这里拦截，规则过多会让人习惯性地批准。
- **确认与拒绝的区分**：有正当用途的命令用 `ask`，由使用者决定。会波及其他项目、又总有更精确替代命令的用 `deny`。
- **生成代码与本地密钥**：手工修改生成代码会在下次 `make generate` 时丢失，直接拒绝。`deploy/compose/.env` 与 `deploy/compose/data/secrets/` 保存本地口令和密钥，脚本会自行读取，代理不需要看到内容。
- **两份规则分开维护**：Claude Code 按通配匹配整条子命令，Codex 只按参数前缀匹配，无法共用一份。Codex 规则用 `match` 和 `not_match` 写明样例，加载时自动校验。
- **Codex 的确认只能写在审批规则中**：它的 `PreToolUse` hook 不支持 `ask`，返回后按 hook 出错处理，命令照常执行。
- **目录规则提示**：hook 从补丁中取出文件路径，复用 `scripts/agent-rules.sh` 的匹配，把规则文件名作为附加上下文交给模型。只提示，不拦截，不保存会话状态。上下文压缩后仍会再次提示。

审批规则按命令文本匹配，换成脚本或 `bash -c` 就不会命中。它用来防止误操作，不是安全边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |
| 开发流程 | 使用 Claude Code 或 Codex 时，少数命令需要确认或被拒绝。Codex 需要先信任本项目并审核 hook |

### 1.5 风险与回滚

- 风险：规则误伤正常命令。缓解：逐条用相近的正常命令验证不会命中。
- 风险：hook 出错影响编辑。缓解：hook 不返回拒绝，出错时 Codex 显示原因并继续。
- 回滚：还原本次提交。

### 1.6 验证方式

- 在 `tmp/` 下的独立仓库中，用只打印文字的替身命令实际运行 Claude Code 与 Codex，确认应拦截的命令没有执行，相近的正常命令能够执行。
- `scripts/agent-rules-test.sh` 覆盖 hook 的输入与输出、worktree 路径和格式不正确的输入。
- `make docs-lint`、`make test-scripts`、`make secrets` 通过。本次没有 Go 代码变更。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `.claude/settings.json` | Claude Code 审批规则。推送、删除数据卷和 `make e2e` 需要确认；`docker volume prune`、`docker system prune`、修改生成代码、读取本地口令与密钥被拒绝 |
| 新增 | `.codex/rules/starling.rules` | Codex 审批规则，与上面的命令部分对应 |
| 新增 | `.codex/hooks.json` | 使用 `apply_patch` 修改文件时运行 `scripts/agent-rules.sh --hook` |
| 修改 | `scripts/agent-rules.sh` | 新增 `--hook`。查询支持 `.worktree/<名称>/` 下的文件和目录 |
| 修改 | `scripts/agent-rules-test.sh` | 新增 10 项用例，覆盖 hook 与 worktree 路径 |
| 修改 | `AGENTS.md` | 第 1 节说明 Codex 的提示只用来补漏，第 4 节说明需要确认的操作，以及被拒绝后不换写法重试 |
| 修改 | `CONTRIBUTING.md`、`docs/standards/documentation.md` | 同步启用条件与文件说明 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

用 Claude Code 2.1.358 和 Codex 0.180.0 在 `tmp/` 下的替身仓库中实际运行。`make` 目标只打印文字，推送目标是本地裸仓库并加 `--dry-run`，docker 命令加 `--help`。

| 场景 | 有规则 | 对照 |
|---|---|---|
| Claude Code，bypass 模式：10 条受限命令 | 全部没有执行 | 去掉规则后全部执行 |
| Claude Code，auto 模式：推送、`make load-clean`、`docker system prune` | 全部没有执行 | 未单独对照 |
| Claude Code：用 Edit 修改 `api/gen` 与 mock，用 Read 读取 `.env` 与 `secrets/` | 全部被拒绝 | 去掉规则后全部成功 |
| Claude Code：用重定向改写 `api/gen` | 被拒绝 | 未单独对照 |
| Codex：`make load-clean`、`docker system prune` | 前者需要确认，后者被拒绝并显示原因 | 未信任项目时全部执行 |
| Codex：用 `apply_patch` 修改 `services/iam/internal/data/repo.go` | 收到 `postgres-data.md` 的提示，并自行读取了该文件 | 未信任项目时没有提示 |

- **没有误伤**：`make load-down`、`make ci`、`docker volume ls`、`docker compose down`、`git status`、读取 `.env.example`、提交信息中含有 push 的 `git commit` 都正常执行。
- **Codex 其余命令规则**：用 `codex execpolicy check` 连同使用者已有的规则逐条核对，8 条需要确认，2 条拒绝，4 条相近的正常命令不命中。
- **脚本自测**：实现前，worktree 路径用例失败，脚本提示没有适用的规则。实现后 `scripts/agent-rules-test.sh` 全部通过。
- **`make ci`**：各部分分两组执行，全部通过。`golangci-lint` 零告警，没有 Go 代码变更，变更行覆盖率不适用。

非交互运行时没有人确认，`ask` 的结果就是拒绝。确认窗口没有在交互界面中实测。

### 2.4 遗留问题与后续事项

- Codex 的规则只匹配参数前缀，`git -C <目录> push`、`make CONFIRM=1 clean-data`、`docker compose -p <项目> down -v` 不会命中。`AGENTS.md` 第 4 节要求这类写法同样先取得确认。
- Codex 没有对应的生成代码与密钥文件规则，仍依靠约定。
- 每位使用者都要在 Codex 中信任本项目，并在 `/hooks` 中审核一次 hook。
- 本仓库的检出目录没有安装提交钩子，需要执行 `make hooks`。
