# 0005 约定 worktree 与临时文件的存放位置

| 项目 | 内容 |
|---|---|
| 编号 | 0005 |
| 日期 | 2026-11-08 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | `AGENTS.md`；0004（`.gitignore` 忽略 `.claude/worktrees/`） |

## 一、计划

### 1.1 背景与目标

AI 代理和贡献者创建 git worktree、临时文件的位置不统一：worktree 有的放在 `.claude/worktrees/`，临时文件常写到系统 `/tmp`。
系统 `/tmp` 不随仓库走，容易残留、难以排查，也可能和其他项目互相干扰。
本次在 `AGENTS.md` 中明确规则：worktree 统一放在仓库根目录的 `.worktree/` 下，临时文件统一放在仓库根目录的 `./tmp/` 下，不再需要时立即删除。

### 1.2 范围

- 做：
  - `AGENTS.md` 新增「§2.5 工作区与临时文件」；
  - `.gitignore` 忽略 `/.worktree/`（`/tmp/` 已忽略）；
  - `CHANGELOG.md` 补充条目。
- 不做：
  - 不修改历史改动记录 0004 中关于 `.claude/worktrees/` 的描述，以本记录为准；
  - 不改动代码和测试（测试里的 `/tmp/d.yaml` 只是参数字符串，不落盘）。

### 1.3 方案要点

- worktree：`git worktree add .worktree/<name> -b <branch>`；任务结束后 `git worktree remove` 并删除分支。
- 临时文件：放在 `./tmp/` 下，用完删除；禁止写到系统 `/tmp`。
- 两个目录都加入 `.gitignore`，避免误提交。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | `.gitignore` 新增 `/.worktree/` |

### 1.5 风险与回滚

只改文档和忽略规则，无运行时风险。回滚即还原本提交。

### 1.6 验证方式

`make docs-lint`、`make ci` 通过。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0005-worktree-and-tmp-location-rules.md` | 本改动记录 |
| 修改 | `AGENTS.md` | 新增 §2.5 工作区与临时文件 |
| 修改 | `.gitignore` | 忽略 `/.worktree/` |
| 修改 | `CHANGELOG.md` | 补充本次条目 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

`make ci` 通过（退出码 0）：lint、docs-lint（含 Mermaid 与改动记录命名检查）、`-race` 单测、覆盖率门禁（pkg 94.41%）、gitleaks 均无告警。

### 2.4 遗留问题与后续事项

- Claude Code 子代理的 `isolation: worktree` 默认仍创建在 `.claude/worktrees/`，由工具决定，不受本规则约束；`.gitignore` 中对它的忽略保留。
