# 文档规范

> 适用范围：仓库内的全部 Markdown 文档，包括改动记录、ADR、设计文档、协议规范、运维文档、安全文档、开发规范和根目录说明文档。
>
> 优先级：AGENTS.md > `docs/standards/` > 其他文档。本文展开 AGENTS.md §2.1（改动记录）、§2.2（ADR）、§2.3（文档图表）和设计文档 §7.10。

## 1. 总则

- **必须**：文档与代码同库，并在同一次修改中更新。行为变了而文档没变，视为修改未完成（DoD，见 [完成定义](definition-of-done.md)）。
- **必须**：用中文撰写；技术名词、标识符、命令、配置键保留英文。推荐在中文与英文、数字之间加一个空格。
- **必须**：每次修改开始前新建改动记录（第 3 节）；架构级决策写 ADR（第 4 节）。
- **必须**：所有图使用 Mermaid（第 8 节）。**禁止** ASCII 画图、截图和外链图片。
- **必须**：[最后一轮](../../AGENTS.md#24-提交与分支)通过 `make docs-lint`（`make ci` 已包含该步骤）。
- **禁止**：手工修改自动生成的文档（第 11 节）。
- **禁止**：在文档中写入密钥、口令、证书私钥、真实的内网地址或个人信息。示例统一使用占位值（如 `example.com`、`<token>`）。提交钩子中的 gitleaks 会拦截疑似密钥。

## 2. 文档体系与目录

| 路径 | 内容 | 模板或生成方式 |
|---|---|---|
| `AGENTS.md` | 仓库级工作约定，优先级最高 | — |
| `.claude/rules/*.md` | 只与某些目录有关的代理规则，文件开头的 `paths` 写明适用范围 | — |
| `.claude/settings.json`、`.codex/` | Claude Code 与 Codex 的命令审批规则，以及提示目录规则的 Codex hook。两边的命令规则同步修改 | — |
| `README.md`、`CONTRIBUTING.md`、`SECURITY.md`、`CHANGELOG.md` | 项目简介、贡献流程、漏洞报告、版本变更说明 | — |
| `docs/NNNN-*.md` | 改动记录，每次修改一份 | [change-record.md](../templates/change-record.md) |
| `docs/open-issues.md` | [未解决的问题](../open-issues.md)，用法见第 3.7 节 | — |
| `docs/adr/` | 架构决策记录与 [索引](../adr/README.md) | [adr.md](../templates/adr.md) |
| `docs/architecture/` | 总体设计与 C4 各层级视图 | — |
| `docs/design/<svc>.md` | 服务（或跨服务专题）设计文档 | [design-doc.md](../templates/design-doc.md) |
| `docs/protocol/` | 设备接入协议规范，如 `device-protocol-v1.md` | — |
| `docs/api/` | API 参考（规划中，如错误码目录） | 计划自动生成（第 11 节） |
| `docs/ops/` | 部署、容量规划、内核调优、备份恢复、升级回滚、runbook | [runbook.md](../templates/runbook.md) |
| `docs/security/` | STRIDE 威胁模型、OWASP ASVS 与等保映射、许可证清单 | — |
| `docs/standards/` | 开发规范（本目录） | — |
| `docs/templates/` | 文档模板 | — |

文件命名：

- 使用小写英文 kebab-case，例如 `database-postgresql.md`。
- 根目录约定俗成的文件除外（`README.md`、`CONTRIBUTING.md`、`SECURITY.md`、`CHANGELOG.md`、`AGENTS.md`、`CLAUDE.md`）。
- 有版本的规范在文件名中带版本号，例如 `device-protocol-v1.md`。

各类文档的分工：

| 文档 | 回答的问题 | 生命周期 |
|---|---|---|
| 设计文档 | 系统现在是什么样、为什么这样设计 | 随系统演进持续更新 |
| ADR | 某个关键决策为什么这样做、放弃了什么 | 接受后不可修改，只能被取代 |
| 改动记录 | 这一次修改计划做什么、实际做了什么、怎么验证的 | 修改完成后归档，不再改动 |
| 未解决的问题 | 仓库里还有哪些已核实、尚未处理的问题 | 发现时登记，解决后删除 |
| CHANGELOG | 某个版本对使用者有哪些变化 | 发布时整理 |
| runbook | 某个告警触发后怎么排查和处置 | 随告警规则更新 |

## 3. 改动记录

### 3.1 何时写

- 任何修改都要写：代码、配置、脚本、依赖、文档。修改**开始前**先建记录并写「计划」。
- 唯一例外：只修改改动记录本身的提交（例如补写「实际改动」），不需要再新增记录。

### 3.2 命名与编号

- 文件名：`docs/NNNN-<kebab-case 英文短名>.md`，例如 `docs/0012-add-ota-jobs.md`。
- 校验正则：`^docs/[0-9]{4}-[a-z0-9]+(-[a-z0-9]+)*\.md$`（`scripts/check-change-record.sh --names`）。
- `NNNN` 取现有最大编号加 1，执行 `make next-change-id` 获取，它统计全部 worktree（含未提交的记录）与本地分支。编号全局唯一，只增不减，不复用、不重排。
- 一次修改只对应一份记录，不要把多次修改塞进同一份记录。
- 放弃的修改保留记录，状态改为「已放弃」并写明原因，编号同样不再复用。

### 3.3 内容与模板

模板为 [docs/templates/change-record.md](../templates/change-record.md)，各部分要求如下：

| 部分 | 何时写 | 要求 |
|---|---|---|
| 头部信息表 | 开工前 | 编号、日期、阶段（P0–P10 或「日常」）、状态、关联（设计文档章节、ADR、上一份记录） |
| 1.1 背景与目标 | 开工前 | 为什么要改，改完要达到什么结果 |
| 1.2 范围 | 开工前 | 分「做」和「不做」两部分列出 |
| 1.3 方案要点 | 开工前 | 关键设计；需要画图时用 Mermaid |
| 1.4 影响面 | 开工前 | 服务、API / proto、数据库 / 迁移、事件契约、配置 / 部署五项逐一填写，没有影响写「无」 |
| 1.5 风险与回滚 | 开工前 | 风险点、缓解措施、回滚步骤 |
| 1.6 验证方式 | 开工前 | 写具体可执行的命令与验收标准，例如 `make ci`、`make test-integration` |
| 2.1 变更文件 | 完成后 | 按新增 / 修改 / 删除列出路径与说明 |
| 2.2 与计划的偏差 | 完成后 | 偏差及原因，没有偏差写「无」 |
| 2.3 验证结果 | 完成后 | 实际执行的命令与结果摘要，不能只写「通过」 |
| 2.4 遗留问题与后续事项 | 完成后 | 本次未完成、未验证的内容。需要后续处理的同时登记到未解决的问题（第 3.7 节） |

引入第三方依赖时，在「方案要点」中写明依赖名称、版本、许可证和选择理由（见 [依赖管理规范](dependency-management.md)）。

### 3.4 状态流转

```mermaid
stateDiagram-v2
  [*] --> 计划中: 新建记录并写完「计划」
  计划中 --> 进行中: 开始编码
  进行中 --> 已完成: make ci 通过并补全「实际改动」
  计划中 --> 已放弃: 决定不做
  进行中 --> 已放弃: 中止并写明原因
  已完成 --> [*]
  已放弃 --> [*]
```

### 3.5 与提交的关系

- 提交钩子（lefthook pre-commit 中的 `change-record`）执行 `scripts/check-change-record.sh --staged`：本次提交只要包含改动记录以外的文件，就必须**新增**一份改动记录。
- 因此一次修改在 `main` 上通常对应一个提交，提交时记录状态为「已完成」，且已补全「实际改动」。短期分支上的中间提交、`git commit --amend` 的处理方式，以及合并时的 squash 要求，见 [Git 工作流规范](git-workflow.md)。
- 改动记录与它描述的修改放在同一个提交中；提交信息格式与引用方式同样见 [Git 工作流规范](git-workflow.md)。

### 3.6 相关工具

| 命令 | 作用 |
|---|---|
| `make next-change-id` | 输出下一个改动记录编号 |
| `make changes` | 列出全部改动记录 |
| `scripts/check-change-record.sh --names` | 检查命名规则与编号唯一性（`make docs-lint`） |
| `scripts/check-change-record.sh --staged` | 提交钩子：检查暂存区是否新增了记录 |
| `scripts/check-change-record.sh --range <base>..<head>` | CI：检查提交区间内是否新增了记录 |

### 3.7 未解决的问题

[未解决的问题](../open-issues.md)只列当前仍然存在、需要处理的问题。改动记录完成后不再修改，从中看不出问题后来是否解决，要查现状时看这份清单。

- **登记**：在当前代码上核实后，写明问题、来源编号、现状和下一步。先查有没有同一问题，有则只补充来源编号，便于看出哪些问题反复出现。
- **不登记**：总体设计中尚未开始的阶段功能、设计文档或 ADR 已接受的限制、只存在于某台开发机的环境问题。
- **删除**：修复、确认不成立或决定不处理时，在同一提交中删除该条，原因写进改动记录。决定不处理的限制写进对应的设计文档或 ADR。
- **安全缺陷**：仓库是公开的，尚未修复的可利用缺陷只写影响和处理方向，不写利用方法。
- 引用文件、标识符和规则编号时用反引号，不写行号。`make docs-lint` 会核对它们仍然存在，失败时先确认问题是否已经随代码消失。
- 两个分支同时增删条目而冲突时，保留双方的增删。

## 4. 架构决策记录（ADR）

### 4.1 何时写

影响架构、技术选型或跨服务契约的决策必须写 ADR（AGENTS.md §2.2），例如：

- 引入、替换或移除中间件、存储、核心第三方库；
- 调整服务边界、部署单元或数据归属；
- 改变事件契约、API 的兼容策略或全局约定（错误模型、ID、时间语义）；
- 调整全局工程约束（Go 版本、模块规则、代码生成方式、质量门禁）；
- P0 技术验证的结论（确认原决策或取代原决策）。

不需要写 ADR 的情况：服务内部的实现细节（写进设计文档）、依赖的补丁或次版本升级、缺陷修复（写改动记录即可）。

### 4.2 格式与编号

- 路径：`docs/adr/NNNN-<kebab-case 英文短名>.md`。编号取 `docs/adr/` 下现有最大编号加 1，与改动记录编号互不相关。可以用下面的命令查看当前最大编号：

  ```bash
  ls docs/adr | grep -E '^[0-9]{4}-' | sort | tail -n 1
  ```

- 格式：MADR 4.0，模板为 [docs/templates/adr.md](../templates/adr.md)。
  - 文件以 YAML front matter 开头，包含 `status`、`date`、`decision-makers`，可选 `consulted`、`informed`；不要写 `title` 键。
  - 正文依次为：一级标题 `ADR-NNNN 中文标题`、背景与问题、决策驱动因素、备选方案、决策结果（含「影响」，分「正面」「负面」两组；可选「确认方式」「复审条件」）、各方案优缺点、相关链接。
- 被否决的方案必须写清否决理由；「相关链接」至少指向设计文档章节、相关规范和相关 ADR。

### 4.3 状态与不可修改原则

| 状态 | 含义 |
|---|---|
| 提议 | 起草与评审中，正文可以修改 |
| 已接受 | 决策生效，代码与文档必须遵守 |
| 已否决 | 评审未通过，保留作为记录 |
| 已废弃 | 决策不再适用，且没有替代决策 |
| 已被 ADR-NNNN 取代 | 决策已由更新的 ADR 替代 |

- **已接受的 ADR 不再修改正文**，包括错别字。唯一允许的改动是更新 front matter 中的 `status` 与 `date`，并且必须先有一份新 ADR 说明原因。
- `date` 记录最近一次状态变更的日期。

### 4.4 取代与废弃流程

1. 新建改动记录，写新 ADR。在新 ADR 的「背景与问题」中写明「本 ADR 取代 ADR-xxxx」及原因。
2. 新 ADR 被接受后，把旧 ADR 的 `status` 改为「已被 ADR-NNNN 取代」（废弃场景改为「已废弃」），并更新 `date`。
3. 在 [ADR 索引](../adr/README.md) 中登记新 ADR，并填写「取代关系」列。
4. 同步更新受影响的设计文档与规范，使它们与新决策一致。

### 4.5 评审与索引

- ADR 由仓库所有者与架构组评审；评审通过后状态改为「已接受」。
- 新增 ADR 或修改 ADR 状态时，必须在同一次修改中更新 [ADR 索引](../adr/README.md)。
- 改动记录的「关联」字段引用相关 ADR；评审清单会检查架构级改动是否遗漏 ADR。

## 5. 设计文档

- **位置**：`docs/design/<svc>.md`，每个服务一份；跨服务的专题写成 `docs/design/<topic>.md`。
- **时机**：服务或较大功能编码前完成，并经过评审。每个阶段开始时，先冻结 proto、事件 schema 和共享 pkg，并完成设计文档（设计文档 §10「执行方式」）。
- **模板**：[docs/templates/design-doc.md](../templates/design-doc.md)。必备章节（设计文档 §7.10）：背景、目标、非目标、架构、数据模型、API、事件、容量评估、可靠性、安全、监控告警、发布回滚、开放问题。
- **必备图**（全部 Mermaid）：
  - 架构图：`flowchart`，用 subgraph 标出服务、模块或部署边界。
  - 关键链路：至少一张 `sequenceDiagram`。
  - 状态机：每个有状态的实体一张 `stateDiagram-v2`，例如设备生命周期、告警实例、Job / OTA 执行。
  - 数据模型：PostgreSQL 表与 TDengine 超级表用 `erDiagram`。
- **维护**：设计文档描述当前状态，随实现演进持续更新；重大取舍另写 ADR，并在设计文档中链接。

### 5.1 TLA+ 模型

- **必须**：功能设计用 TLA+ 建模（[ADR-0068](../adr/0068-tla-plus-for-functional-design.md)），评审之前 `make tla` 通过。只有单表增删改查、查询或展示的功能可以不建模，在设计文档中写明理由。
- **位置**：`docs/design/tla/<主题>/`。文件开头的注释写明对应的设计章节、代码位置和省略的内容。
- **配置**：文件名以第一个点之前的部分作为模块名。

  | 文件 | 要求 |
  |---|---|
  | `<模块>.cfg` | 每个模块必备，至少检查一条业务性质并通过 |
  | `<模块>.<场景>.cfg` | 补充场景，至少检查一条业务性质并通过 |
  | `<模块>.<场景>.violation.cfg` | 去掉关键保护或还原有缺陷的方案。第一行写 `\* 预期反例：<性质名>`，TLC 必须找到违反它的反例 |

- **必须**：同一模块内，正常配置检查的业务性质与预期反例的性质集合相同。类型检查 `TypeOK` 不计入业务性质。编码前可以用 `make tla SPEC=<主题>` 检查。本地 `make ci` 核对设计依据和审查记录，全量模型由独立的 `make tla` 和 GitHub Actions 的 docs 作业执行。
- **设计文档**：按[模板](../templates/design-doc.md)第 6.1 节写「TLA+ 模型」小节，用相对链接指向具体的 `.tla` 文件，说明检查的性质、参与者数量、状态数和没有覆盖的部分。符合豁免条件时写 `- 不建模：具体理由`。新增设计必填，旧设计在修改功能时补齐。
- **活性检查**：`SYMMETRY` 可能使 TLC 漏报活性反例。正常配置和反例配置出现这条警告都会失败，纯安全性质可以使用对称性约简。
- **范围与审查**：改动既有模型或配置可能删除性质、反例或缩小探索范围。由未参与实现的人或代理对比修改前后的参与者、故障、约束和公平性假设。核对缩减的理由和影响，验收标准变化须事先获准。审查通过后，在本次新增的改动记录中按主题填写以下三行，主题取目录名。

  ```text
  - TLA+ 范围（{主题}）：{变更理由、影响和保留的验证}
  - TLA+ 独立审查（{主题}）：通过，{审查者及结论依据}
  - TLA+ 版本（{主题}）：{审查时核对的 SHA-256}
  ```

- **审查版本**：`make docs-lint` 在缺少有效审查时输出当前主题的版本行。请审查者核对该版本后随结论一并记录。版本由主题下全部 `.tla` 和 `.cfg` 的路径及内容计算，保留缩进、预期反例声明及其是否位于首行，忽略其他空行及普通整行 `\*` 注释。分叉后新增的模型和配置以首次提交为基准，后续改动同样要求审查。版本变化后须复核，自动检查只能核对记录和版本是否匹配，审查者对结论负责。
- **示例**：[ProductTombstone.tla](../design/tla/product-tombstone/ProductTombstone.tla) 描述建设备与写产品墓碑的加锁，反例配置还原了改动记录 0263 修复的缺陷。
- 编写步骤与建模要点见 `.claude/rules/design.md`。

## 6. Runbook

- 每条告警规则（PrometheusRule）都必须有对应的 runbook，并在告警的 `runbook_url` 注解中给出链接。没有 runbook 的告警不能上线。
- 模板为 [docs/templates/runbook.md](../templates/runbook.md)：告警含义、影响、排查步骤、处置、升级路径。
- runbook 存放在 `docs/ops/` 下，具体组织方式见 [可观测性规范](observability.md)。
- 排查步骤必须可执行：写出具体的看板名称、PromQL / LogQL 查询或命令，不写「查看日志」这类泛泛的描述。

## 7. 其他文档

- **协议规范**（`docs/protocol/`）：文件名带大版本号；交互流程用 `sequenceDiagram`。不兼容的变更新建下一个版本的文件，并在改动记录中写明迁移方案。
- **API 参考**（`docs/api/`）：由工具生成，见第 11 节。
- **运维文档**（`docs/ops/`）：部署、容量、内核调优、备份恢复、升级回滚、runbook。操作步骤用编号列表，命令放在代码块中。
- **安全文档**（`docs/security/`）：STRIDE 威胁模型（数据流图用 `flowchart`）、OWASP ASVS 与等保 2.0 映射、许可证清单（登记以独立服务形式使用的 AGPL 组件）。
- **开发规范**（`docs/standards/`）：每条规则写成「必须 / 禁止 / 推荐」，尽量给出正反示例和对应的工具或门禁，并与 AGENTS.md 保持一致。

## 8. Mermaid 图规范

### 8.1 图类型选择

只使用以下 5 种 Mermaid 图类型（AGENTS.md §2.3）。确需其他类型时，先修改本规范（走改动记录）。

| 场景 | 类型 | 典型用途 |
|---|---|---|
| 架构、部署、C4 各层级、数据流 | `flowchart` | 服务拓扑、模块依赖、部署视图，用 subgraph 表示边界 |
| 交互时序 | `sequenceDiagram` | 上行链路、同步调用、认证流程 |
| 状态机 | `stateDiagram-v2` | 设备生命周期、告警实例、Job / OTA 执行、会话 |
| 数据模型 | `erDiagram` | PostgreSQL 表、TDengine 超级表 |
| 计划 | `gantt` | 阶段路线图、交付计划 |

不使用 Mermaid 的实验性 C4 语法（`C4Context` 等），C4 视图统一用 `flowchart` + subgraph 表达。

### 8.2 书写约定

- **节点**：节点 ID 用简短的英文（如 `GW`、`PROC`），显示文字写在带双引号的标签里，换行用 `<br/>`，例如 `PROC["processor<br/>解码与校验"]`。
- **形状语义**：`["…"]` 表示服务或组件，`[("…")]` 表示数据库或存储，`[["…"]]` 表示消息流或队列。
- **连线语义**：实线 `-->` 表示同步调用或主数据流；虚线 `-.->` 表示异步、事件或可选路径。连线标签写协议或 subject，例如 `-->|"gRPC"|`。
- **方向**：数据流水线用 `LR`，分层架构用 `TB`，依赖关系图可以用 `BT`。
- **规模**：每张图建议不超过 25 个节点，复杂的图拆成多张。
- **说明**：每张图前用一句话或加粗短语说明图的内容，图中的缩写在正文中解释。
- **样式**：不使用 `%%{init}%%` 主题配置、`style`、`classDef` 等自定义样式，保证亮色、暗色主题下都可读；不使用 `click` 交互和外部链接。
- **sequenceDiagram**：参与者用 `participant X as 中文名`；分支用 `alt` / `else` / `end`，循环用 `loop`，并行用 `par`；说明用 `Note over A,B: …`；返回消息用虚线箭头 `-->>`。
- **stateDiagram-v2**：状态名可以直接用中文，也可以用 `state "中文名" as Id` 定义；转换上标注触发事件或条件。
- **erDiagram**：实体名用真实表名（snake_case 英文），属性写成「类型 名称 键 "注释"」，中文只写在注释里。平台禁止物理外键，关联列不标 `FK`，在注释中写「逻辑关联 表.列」。TDengine 的超级表名中含占位符时，用英文占位（如 `prop_pid`），并在注释中说明命名规则。
- **gantt**：`dateFormat YYYY-MM-DD`；任务用 `id` 标识，依赖写 `after id`；状态用 `done`、`active`、`crit`。

### 8.3 示例

以下示例均可渲染，内容为简化示意。

**flowchart：上行链路组件**

```mermaid
flowchart LR
  DEV["设备"] -->|"MQTT"| CONN["connector"]
  subgraph bus["NATS JetStream"]
    UP[["UPLINK"]]
    EVT[["EVENTS"]]
  end
  CONN --> UP
  UP --> PROC["processor"]
  PROC --> EVT
  EVT --> WR["data-writer"]
  WR --> TD[("TDengine")]
  WR --> VK[("Valkey 最新值")]
  EVT -.->|"事件订阅"| RULE["rule-eval"]
```

**sequenceDiagram：同步服务调用与超时**

```mermaid
sequenceDiagram
  autonumber
  participant A as 调用方
  participant M as command
  participant S as scheduler
  participant C as connector
  A->>M: InvokeService（同步，超时 5s）
  M->>S: Schedule（timeout，mid）
  M->>C: 下行请求 iot.down.{node}
  C-->>M: 回执 WRITTEN
  alt 设备在超时前回复
    C->>M: 设备应答（经 processor 转发）
    M->>S: Cancel（mid）
    M-->>A: 返回结果
  else 超时先到
    S->>M: 超时触发
    M-->>A: TIMEOUT
  end
```

**stateDiagram-v2：设备生命周期**

```mermaid
stateDiagram-v2
  [*] --> 未激活: 注册
  未激活 --> 在线: 首次上线
  在线 --> 离线: 断开（离线防抖）
  离线 --> 在线: 重新上线
  在线 --> 休眠: 进入队列模式
  休眠 --> 在线: 唤醒并上报
  休眠 --> 离线: 超过 lifetime
  在线 --> 禁用: 禁用并立即踢线
  离线 --> 禁用: 禁用
  禁用 --> 离线: 启用
  禁用 --> [*]: 删除
```

**erDiagram：PostgreSQL 表关系**

```mermaid
erDiagram
  product ||--o{ device : "逻辑关联 product_id"
  device ||--o{ device_group_member : "逻辑关联 device_id"
  device_group ||--o{ device_group_member : "逻辑关联 group_id"
  product {
    uuid id PK "主键 UUIDv7"
    uuid tenant_id "租户 ID，RLS 过滤列"
    text product_key UK "全局唯一"
    timestamptz created_at "创建时间 UTC"
  }
  device {
    uuid id PK "主键 UUIDv7"
    uuid tenant_id "租户 ID，RLS 过滤列"
    uuid product_id "逻辑关联 product.id"
    text device_name "产品内唯一"
    text secret_cipher "设备密钥密文"
    int4 key_version "数据密钥版本"
  }
  device_group {
    uuid id PK "主键 UUIDv7"
    uuid tenant_id "租户 ID"
    text name "分组名称"
  }
  device_group_member {
    uuid id PK "主键 UUIDv7"
    uuid group_id "逻辑关联 device_group.id"
    uuid device_id "逻辑关联 device.id"
  }
```

**gantt：服务交付计划（日期为示意）**

```mermaid
gantt
  title 服务交付计划示例
  dateFormat YYYY-MM-DD
  axisFormat %m-%d
  section 设计
  设计文档与评审 :done, d1, 2026-11-09, 5d
  冻结 proto 与事件契约 :active, d2, after d1, 3d
  section 实现
  biz 与 data 层 :i1, after d2, 10d
  service 层与装配 :i2, after i1, 5d
  section 验收
  集成测试与 e2e :t1, after i2, 5d
  看板 告警 runbook :t2, after i2, 3d
```

### 8.4 易错点

以下问题会导致渲染失败或显示错误（已用 mermaid-cli 12.0.1 实测）。渲染失败时，`make docs-lint` 会报出文件与行号；显示错误不会报错，只能靠评审发现。

1. **渲染失败**：节点标签含有半角括号等特殊字符却没加引号。写 `A["连接 (TLS)"]`，不要写 `A[连接 (TLS)]`。
2. **渲染失败**：连线标签含有半角括号等特殊字符却没加引号。写 `A -->|"gRPC (内部)"| B`。
3. **渲染失败**：用全小写的 `end` 作为 flowchart 节点 ID，它会被当作 subgraph 的结束符。改用 `End` 或其他 ID。
4. **渲染失败**：sequenceDiagram 的消息文本中出现分号（会被当作语句分隔符）或 `#`（实体编码前缀）。
5. **渲染失败**：erDiagram 的关系缺少冒号后的标签（如 `a ||--o{ b`），或属性只写了名称、缺少类型。
6. **显示错误**：以 `o` 或 `x` 开头的节点 ID 紧贴在连线后面时，会被解析成圆头或叉头箭头（如 `A---oB`）。节点 ID 用多个字母，并在连线两侧留空格。
7. **显示错误**：gantt 任务名中的半角冒号会被当作任务名与属性的分隔符，任务名被截断。
8. **显示错误**：标签中的 `<svc>` 这类尖括号文本会被当作 HTML 标签吞掉。需要显示时写成 HTML 实体 `&lt;svc&gt;`。
9. **漏检**：Mermaid 代码块必须以单独一行 ```` ```mermaid ```` 开始，以单独一行 ```` ``` ```` 结束。校验脚本按这个格式提取代码块，不符合格式的图不会被校验。

## 9. Markdown 书写规范

- **标题**：每个文件只有一个一级标题（文档标题）；标题层级逐级递增，不跳级；标题末尾不加标点（包括中文的「：」「。」）。
- **空行**：标题、列表、表格、代码块的前后各留一个空行。「**小标题**」这类加粗行后面紧跟列表时，中间也要空一行。
- **列表**：无序列表统一用 `-`，嵌套缩进 2 个空格；有序列表按 1、2、3 递增；列表项内的代码块和表格缩进到列表内容的位置。
- **代码块**：使用三个反引号的围栏代码块，并且**必须标注语言**，例如 `go`、`proto`、`sql`、`yaml`、`json`、`bash`、`http`、`promql`；目录树、日志、纯文本用 `text`。代码块中的 Go 代码用 4 个空格缩进，不用 Tab（markdownlint 的 MD010 规则同样检查代码块）。命令前不要加 `$` 提示符。
- **表格**：有表头和分隔行；单元格内不要出现 `|`，确需出现时转义为 `\|`；单元格内换行用 `<br/>`。
- **链接**：仓库内文件用相对路径链接，例如 `[Go 编码规范](go-coding.md)`；外部地址写成 `[描述](https://…)` 或 `<https://…>`，不要出现裸 URL；链接文字要能说明目标，不要写「这里」「链接」。避免链接到文内锚点（`#…`）：中文标题的锚点规则容易出错，需要时在正文中写章节号。
- **强调**：加粗用 `**`，不使用斜体。
- **行长**：不限制（MD013 已关闭），一个段落可以写在一行内。
- **标点**：中文语句用全角标点；代码、命令、英文术语内部用半角。
- **HTML**：只允许表格中的 `<br/>` 与 `<!-- 注释 -->`；不使用 `<img>`。
- **front matter**：只有 ADR 和 `.claude/rules/` 使用 YAML front matter。ADR 不写 `title` 键，规则文件只写 `paths`。

## 10. 校验与门禁

### 10.1 make docs-lint

`make docs-lint` 依次执行五步，任何一步失败都会中止：

1. `scripts/check-tla-docs.mjs`：核对第 5.1 节的模型链接、豁免理由和审查版本。与 `BASE` 的分叉点比较，本地默认用 `main`，没有时用 `origin/main`。PR 用目标分支提交，推送用推送前的提交。工作区含未跟踪的文件，暂存区单独核对。修改未建模的历史设计时提示核对功能范围。提交钩子调用 `make tla-staged` 复核暂存内容，暂存模型的主题版本须与实际运行 TLC 的工作区一致。
2. `npx --yes markdownlint-cli2@0.24.0`：按 `.markdownlint-cli2.yaml` 检查全部 `**/*.md`，排除 `node_modules`、`bin`、`gen`、`third_party`、`deploy/compose/data`、`.cache`、`tools`。
3. `./scripts/check-mermaid.sh`：提取全部 Markdown 中以单独一行 ```` ```mermaid ```` 开头的代码块，由 `scripts/render-mermaid.mjs` 用 mermaid-cli 12.0.1 自带的 mermaid 与 Chromium 逐个渲染，同一浏览器页面连续渲染多张图。优先使用 Docker 镜像 `minlag/mermaid-cli:12.0.1`；没有 Docker 时回退到镜像内同版本的 npm 包 `npx @mermaid-js/mermaid-cli@12.0.0`（需要本机能运行 Chromium）。渲染失败、空图或围栏未闭合时输出「文件:行号」与原因。
4. `./scripts/check-change-record.sh --names`：检查改动记录的命名与编号唯一性。
5. `./scripts/agent-rules.sh --check`：检查 `.claude/rules/` 的 `paths` 能匹配到文件，以及这些规则、`AGENTS.md` 和 `docs/open-issues.md` 引用的路径、make 目标、代码标识符、规则编号、ADR 与改动记录仍然存在。

开发时的 `make ci-incremental` 仍枚举实际工作区（含未跟踪文件），仅第 2、3 步可复用成功记录。同一仓库的工作树共用 Git 公共目录下的 `starling-cache/docs/`，无 Git 元数据的源码副本使用本地 `.cache/docs/`。Markdown 按路径、内容、根配置、Node.js 版本和 npm 安装的工具及依赖锁定信息匹配。没有锁定信息、使用嵌套配置或外部规则时，交给原 CLI 全量检查。Mermaid 每次重新核对围栏，按图源码、检查及渲染脚本和 Docker 镜像 ID 匹配。没有本地镜像或使用 npx 时全量渲染。

运行中修改输入后需重新检查。独立 `make docs-lint`、最后一轮的 `make ci` 和远端作业始终执行全量校验。缓存失效与并发写入的约定见[增量文档检查设计](../design/ci-cache.md)。

markdownlint 在默认规则基础上做了以下调整（`.markdownlint-cli2.yaml`）：

| 规则 | 设置 | 原因 |
|---|---|---|
| MD013 行长 | 关闭 | 中文长行常见 |
| MD024 重复标题 | 只禁止同级兄弟标题重复 | 允许多个「计划」「实际改动」这类小节 |
| MD033 内联 HTML | 关闭 | 允许表格中的 `<br/>` |
| MD036 用强调代替标题 | 关闭 | 允许「**小标题**」写法 |
| MD041 首行必须是一级标题 | 关闭 | ADR 以 front matter 开头 |
| MD055、MD056、MD060 表格风格 | 关闭 | 不强制表格管道风格与列数 |

其余规则保持默认。常见报错有：MD040（代码块缺少语言）、MD031 / MD032 / MD022 / MD058（代码块、列表、标题、表格前后缺少空行）、MD026（标题末尾有标点）、MD034（裸 URL）、MD010（Tab 缩进）、MD029（有序列表编号）、MD047（文件末尾缺少换行）。

### 10.2 提交钩子与 CI

- `make hooks` 安装 lefthook 钩子。pre-commit 中的 `change-record` 执行 `--staged` 检查。`docs-lint` 耗时较长，在最后一轮通过 `make ci` 运行。
- CI（`.github/workflows/ci.yml` 的 docs job）执行与本地一致的 `make docs-lint`；在 PR 上另用 `--range origin/<目标分支>...HEAD` 检查提交区间内是否新增了改动记录。

### 10.3 本地排错

- 只检查单个文件：`npx --yes markdownlint-cli2@0.24.0 --no-globs docs/standards/documentation.md`（`--no-globs` 让工具忽略配置中的 `globs`，只检查参数指定的文件）。
- 自动修复格式问题：`npx --yes markdownlint-cli2@0.24.0 --fix`，修复后必须检查 diff。
- Mermaid 渲染失败时，按报错的「文件:行号」定位代码块，对照第 8.4 节的易错点修改，然后重新执行 `./scripts/check-mermaid.sh`。不要把设计内容粘贴到外部在线编辑器调试。
- 环境要求：Node.js（用于 npx）；Docker，或 Node.js + Chromium（用于 Mermaid 渲染）。

## 11. 自动生成的文档

| 文档 | 生成来源 | 生成方式 |
|---|---|---|
| 错误码目录（规划，计划放在 `docs/api/`） | `api/proto/iot/<domain>/v1/errors.proto` 中的错误原因枚举 | 生成工具尚未实现；当前 protoc-gen-go-errors 只生成 `Reason()`、`Code()` 方法 |
| OpenAPI 文档（`api/gen/openapi/`） | proto 的 `google.api.http` 注解与注释 | protoc-gen-openapiv2，随 `make proto` 生成，`make check-generated` 做漂移检查；apigw 聚合后提供 Swagger UI（P1） |
| 配置参考 | 各服务 `conf` 包中的配置结构 | 见 [配置规范](configuration.md) |

- **禁止**手工修改生成的文档。需要改内容时修改源头（proto 注释、errors.proto、配置结构），然后重新生成。
- 生成的 Markdown 同样要通过 markdownlint（`docs/api/` 不在忽略列表中），生成器必须输出符合规范的格式。
- 生成结果与源头一起提交；CI 做生成代码漂移检查（设计文档 §7.8）。

## 12. 提交前自查清单

- [ ] 已新建本次修改的改动记录，「计划」与「实际改动」都已填写，状态为「已完成」
- [ ] 架构级决策已写 ADR，并更新了 ADR 索引
- [ ] 受影响的设计文档、协议规范、runbook、规范文档已同步更新
- [ ] 所有图都是 Mermaid，没有 ASCII 图、截图或外链图片
- [ ] 代码块都标注了语言，示例中没有真实密钥或内网地址
- [ ] 没有手工修改生成的文档
- [ ] `make docs-lint` 通过
