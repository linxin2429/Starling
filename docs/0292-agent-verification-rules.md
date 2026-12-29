# 0292 补充代理的验证、审查与检查前移约定，增加按目录加载的规则

| 项目 | 内容 |
|---|---|
| 编号 | 0292 |
| 日期 | 2026-12-29 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [AGENTS.md](../AGENTS.md)、[0288](0288-streamline-agents-md.md)、[文档规范](standards/documentation.md)、[测试规范](standards/testing.md) |

## 一、计划

### 1.1 背景与目标

仓库所有者要求参考两类材料优化代理的工作方式：Addy Osmani 的两篇文章（[How I use Claude Code to build apps](https://x.com/addyosmani/status/2132737146096353512)、[How to hand Claude Code bigger work](https://x.com/addyosmani/status/2136723307953262903)），以及检查前移（shift left）的做法。主线是减少人工介入：代理能自己验证结果，不能靠修改标准通过验收，难以撤回的改动先经独立审查，出过的错由最早能发现它的检查拦住。

对照现有约定，以下内容缺失或只散落在各处：

| 缺口 | 现状 |
|---|---|
| 目录特有的限制 | 分散在约 6800 行规范和近 300 份改动记录中，代理动手前不知道该查哪一条 |
| 在运行的系统上验证改动 | `AGENTS.md` 只写了 `make ci` 和集成测试。完整 `make e2e` 会留下处理证明缺口，这一限制只写在运维手册中 |
| 保护验收标准 | 只写了覆盖率阈值不下调，没有涉及压测负载、判定阈值和测试断言 |
| 独立审查 | 评审清单没有说明哪些改动必须由未参与实现的一方审查 |
| 检查前移 | 没有约定。同一类原因造成过多次偶发失败，仍靠逐个修复 |
| 跨会话恢复 | 没有约定失败的尝试和下一步写在哪里 |

### 1.2 范围

- 做：
  - 在 `AGENTS.md` 中补充上述约定。
  - 在 `.claude/rules/` 中按目录编写规则，并提供查询和检查脚本。
- 不做：
  - 不修复整理过程中发现的项目问题，核实后登记在 2.4 节。
  - 不改变 `docs/standards/` 对代码的要求、门禁和阈值。
  - 不增加 hook、命令审批规则和定时任务。
  - 功能设计使用 TLA+ 的工具与规则单独记录。

### 1.3 方案要点

- 沿用 0288 的取舍标准：只写从代码中看不出来、又容易做错的内容，写明原因，不使用强调语气，章节编号不变。
- **按目录加载**：Claude Code 打开与 `paths` 匹配的文件时加载对应规则，不占用其他任务的上下文。各服务模块目录结构相同，一个通配即可覆盖全部服务，不必在每个模块放一份说明。
- **其他工具**：Codex 启动时只读取仓库根到当前目录的 `AGENTS.md`，它的 `.rules` 文件只控制命令审批，不承载编码指导。规则只维护一份，由 `scripts/agent-rules.sh <路径>` 列出适用的文件。
- **依据**：每条规则都来自规范、ADR、改动记录或代码注释，写入前核对原文。工具已能拦截并说明原因的不写。
- **防止规则失效**：规则最容易坏在引用的文件、函数或编号变化之后没有人发现，由 `scripts/agent-rules.sh --check` 在 `make docs-lint` 中检查，同时覆盖 `AGENTS.md`。
- 文章建议用 `NOTES.md` 保存长任务的上下文，用 `PRODUCT.md`、`DESIGN.md`、`SECURITY.md` 说明原则。本仓库的改动记录、总体设计、设计文档和安全规范已承担这些作用，只补充入口。
- 文章建议不得跳过测试。本仓库按 TEST-03 允许隔离当天无法修复的不稳定测试，约定中保留这一例外。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |
| 开发流程 | `make docs-lint` 增加代理规则检查，`make test-scripts` 增加它的自测。重命名被规则引用的文件或函数时须同步规则 |

### 1.5 风险与回滚

- 风险：新增内容使 `AGENTS.md` 重新变长，或与规范冲突。缓解：控制在 150 行以内，目录特有的内容放入 `.claude/rules/`，逐条核对引用。
- 风险：检查产生误报，妨碍无关的提交。缓解：只核对明确的仓库路径和标识符，忽略占位符和被 git 忽略的运行目录。
- 回滚：还原本次提交。

### 1.6 验证方式

- 检查脚本的自测覆盖每一类失效引用，并确认检查会失败。
- 在 Claude Code 中打开匹配与不匹配的文件，确认只加载对应的规则。
- `AGENTS.md` 不超过 150 行，已有章节编号不变。
- `make ci` 通过，提交信息通过 `scripts/check-commit-msg.sh`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0292-agent-verification-rules.md` | 本记录 |
| 新增 | `.claude/rules/*.md` | 15 份按目录加载的规则：PostgreSQL 迁移与数据访问、TDengine、Valkey、API 契约、消息、服务分层、MQTT 接入、设备协议、脚本执行、测试、端到端与压测、部署、可观测性、文档 |
| 新增 | `scripts/agent-rules.sh`、`scripts/agent-rules-test.sh` | 按路径列出适用的规则，检查规则与 `AGENTS.md` 的引用是否仍然有效，以及它的自测 |
| 修改 | `AGENTS.md` | 第 1 节增加规则与安全取舍的入口；2.1 节增加跨会话恢复；2.4 节写明改 Compose 也要运行 `make lint-helm`；新增 2.6 节审查与检查前移；第 4 节增加有破坏性的命令；第 7 节增加不变量、运行验证、性能对比和验收标准 |
| 修改 | `Makefile`、`.markdownlint-cli2.yaml` | `make docs-lint` 执行代理规则检查，markdownlint 覆盖 `.claude/rules/` |
| 修改 | `docs/standards/documentation.md`、`README.md`、`CONTRIBUTING.md` | 同步文档体系与 `make docs-lint` 的说明 |

### 2.2 与计划的偏差

- 最初只计划修改 `AGENTS.md`，并把同类错误第二次出现作为增加预防措施的条件。仓库所有者随后要求增加目录规则，并补充检查前移的材料，改为每次修复错误都考虑能否前移检查，代价明显超过风险时只写回归测试。

### 2.3 验证结果

- **按目录加载**：在 Claude Code 中打开 `services/device/internal/data/product_state.go` 只加载 `postgres-data.md`，打开 `docs/standards/documentation.md` 只加载 `docs.md`，打开 `scripts/` 下的文件不加载任何规则。没有在 Codex 中实测，它按 `AGENTS.md` 的说明运行 `scripts/agent-rules.sh` 查找规则。
- **检查会失败**：`scripts/agent-rules-test.sh` 共 21 项通过，其中 10 项确认通配写错、文件移走、函数改名、make 目标或编号不存在时检查失败。
- **独立审查**：由未参与编写的代理对照规范、ADR、改动记录和代码核对，提出 10 项确认有误的问题，核实后全部修正。其中两项是检查看起来通过、实际没有检查到：
  - 向 `scripts/agent-rules.sh` 传入目录时没有任何输出，会被误认为没有规则。先补用例确认失败，修复后通过。
  - TLA+ 反例配置会被无关的错误满足，在引入 TLA+ 的改动中一并处理。
- **`make ci`**：各部分分别执行，全部通过。单元测试与各项覆盖率达标，本次没有 Go 代码变更，变更行覆盖率不适用。`golangci-lint` 第一次与其他检查并行时，因本机内存不足被 earlyoom 终止，单独执行后零告警。规则与脚本修正后，重新执行 `make docs-lint` 和 `make test-scripts` 通过。

### 2.4 遗留问题与后续事项

整理规则时发现以下问题，均已对照原文核实，本次没有修改。

**代码与测试**

| 问题 | 位置 | 影响 |
|---|---|---|
| 迁移 `archive_indexes` 在一个文件中并发建 6 个索引 | `services/rule/internal/data/migrations/20261227050710_archive_indexes.sql` | 违反 PG-55。中途失败后重试，残留的无效索引会被跳过 |
| 没有检查已合入的迁移是否被修改 | `tools/cmd/migrationlint` | 违反 PG-52 时不会被发现。`history.go` 只登记历史告警涉及的 11 份 SQL，并注明禁止为新迁移扩充，补救时应与 `main` 比较，不要往里添加 |
| alarm、notify、rule 没有检查表与列注释的用例 | 三个服务的 `internal/data` | 漏写 COMMENT 不会被发现（TEST-27） |
| 两个 reason 没有英文消息：`RULE_GROUP_PAUSED`、`RULE_SUBSCRIPTION_RANGE_INVALID` | `services/rule/internal/biz/subscription/model.go` | 英文客户端收到中文（ERR-42） |
| `TestLoginStateUnavailable` 关闭 miniredis 来模拟故障 | `services/iam/internal/data/unit_test.go` | 端口被并行用例复用时偶发失败，0258 已登记 |
| `Eventually` 的条件函数内调用 `require`，共 4 处 | `pkg/lro/lro_integration_test.go`、`pkg/mq/outbox/relay_integration_test.go`、`services/device/server/register_task_integration_test.go` | 断言失败时不会立即报告原因，而是等到超时 |
| 手写 subject 过滤 `iot.trace.*` | `services/data/server/consumers.go` | 违反 MQ-14 |
| 测试库的平台账号为 `NOBYPASSRLS`，生产初始化使用 `BYPASSRLS` | `pkg/testutil/postgres.go`、`apps/iotctl/internal/pginit/init.go` | 平台账号的行为与生产不一致，用例可能漏掉权限问题 |

**规范与实现不一致**

| 文档 | 不一致之处 |
|---|---|
| `docs/standards/go-coding.md` 末尾的检查表 | 写 GO-80 没有自动检查，正文与 `.golangci.yml` 已由 forbidigo 拦截 |
| `docs/standards/layering.md` 末尾的检查表 | 写 biz 不依赖基础设施类 `pkg` 包靠评审，实际由 depguard 拦截 |
| `docs/standards/messaging-nats.md` 的账号授权表 | 写共用账号「其余放行」，`deploy/nats/nats-server.conf` 只允许烟测主题和账号自查 |
| `docs/standards/api-design.md` 第 18 节 | 新增 API 清单缺少网关登记和权限目录两步 |
| `docs/standards/testing.md` | TEST-43 称压测手册「后续编写」，文件已存在。TEST-47 只允许三个构建标签，实际还有 `helm`、`load`、`chaos` 和脚本专用标签 |
| `docs/standards/definition-of-done.md` | 看板文件名写为 `<svc>.json`，实际为 `iot-<svc>.json` |
| `docs/standards/observability.md` 的产物表 | 写 SLO 规则均为生成，其中 10 个服务是手写 |
| `docs/ops/deployment-lint.md` | 用行号链接 PostgreSQL 规范，行号已经失准 |

**可以前移为自动检查的规则**

以下规则目前只能写成文字。改为检查后，应从 `.claude/rules/` 中删除对应条目。

| 规则 | 建议的检查 |
|---|---|
| 新增对外 RPC 要在网关登记 | 单元测试比对 proto 中带 HTTP 映射的服务与 `services/apigw/server/backends.go` 的登记，未登记的须列入待实现清单 |
| 修改菜单时递增 `catalog_version` | 摘要测试同时覆盖 `menus.yaml` |
| 新的迁移版本大于已有版本 | `migrationlint` 与 `main` 比较版本号 |
| 新的 Valkey key 前缀加入 ACL | 公共的 `StartValkey` 使用与 `deploy/valkey/start.sh` 相同的 ACL 启动容器 |
| `protocol` 只依赖标准库 | archcheck 拒绝 `protocol/go.mod` 中的第三方依赖 |
| 移动文件后更新跨文件链接 | `make docs-lint` 检查相对链接和章节锚点 |
| 不认识的配置键 | `pkg/conf` 对未使用的键报错 |

**环境**

- 本仓库的检出目录没有安装提交钩子，执行 `make hooks` 后才会在提交时检查格式、密钥、改动记录和提交信息。文档与代理规则不在钩子中检查，由 `make ci` 负责。
- 2026-12-29 从 goproxy.cn 下载依赖时连接被断开。`GOPROXY` 用逗号分隔时，只有返回 404 或 410 才会尝试下一个地址，连接失败不会回退。
