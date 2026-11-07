---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0015 文档规范：Mermaid 图与改动记录

## 背景与问题

项目体量大，多个 AI 代理与人类贡献者并行开发；仓库**只做本地提交、不推送远端**（AGENTS.md §2.4），因此没有远端 PR 可以承载讨论和上下文，每次改动的来龙去脉只能沉淀在仓库里。

设计、协议、ADR 中有大量架构图、时序图、状态机、数据模型和计划图，如果用图片或 ASCII 画图，很快会和文字脱节，也无法评审差异。仓库所有者提出了两项要求：

- 所有图一律使用 Mermaid（设计文档 §0）。
- 每次修改都要在 `docs/` 下新建一份四位编号的改动记录，写明计划和实际改动（[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)）。

问题：文档中的图用什么方式绘制？每次改动的上下文以什么形式记录，并如何保证执行？

## 决策驱动因素

- 文本化：图和文字一样可以 diff、评审、搜索。
- 原生渲染：GitHub、GitLab、主流 IDE 直接渲染，不需要额外服务。
- 可校验：CI 和本地都能自动检查语法，坏图不能合入。
- 对中文友好：不受全角字符宽度影响。
- 可追溯：每次修改都有计划、影响面、风险、验证结果，并能被工具强制。
- 低摩擦：模板化，工具自动给出编号。

## 备选方案

- Mermaid 图 + 每次修改一份编号改动记录（钩子与 CI 强制）
- PlantUML
- draw.io 或图片
- ASCII 画图
- D2 / Structurizr
- 只靠提交信息或 PR 描述记录上下文
- 只维护 CHANGELOG

## 决策结果

选择：「Mermaid 图 + 每次修改一份编号改动记录」，因为 Mermaid 是纯文本、被主流平台原生渲染、可以在 CI 中渲染校验；改动记录则在没有远端 PR 的工作方式下，为每次修改保留完整上下文，并由提交钩子强制执行。

落地约定（详见 [文档规范](../standards/documentation.md)）：

1. **图**：
   - 设计文档、改动记录、ADR、协议规范中的所有图都用 Mermaid，按场景选择类型：架构 / 部署 / C4 用 `flowchart`，交互时序用 `sequenceDiagram`，状态机用 `stateDiagram-v2`，数据模型用 `erDiagram`，计划用 `gantt`。
   - **禁止** ASCII 画图、截图和外链图片。
   - 目录树、代码、配置片段不属于图，照常用代码块。
2. **改动记录**：
   - 每次修改开始前，在 `docs/` 下新建 `NNNN-<kebab-case 英文短名>.md`，编号用 `make next-change-id` 获取。
   - 使用模板 `docs/templates/change-record.md`：开工前写「计划」，完成后补「实际改动」。
   - 一次修改只对应一份记录，编号只增不减、不复用。
3. **ADR**：独立编号，规则见 ADR-0001。
4. **校验**：`make docs-lint` 依次执行：
   - markdownlint（`npx --yes markdownlint-cli2@0.24.0`，配置 `.markdownlint-cli2.yaml`）；
   - Mermaid 渲染校验（`scripts/check-mermaid.sh`，使用 mermaid-cli 12.0.1，优先 Docker 镜像 `minlag/mermaid-cli:12.0.1`，没有 Docker 时回退到 npx）；
   - 改动记录命名检查（`scripts/check-change-record.sh --names`）。
5. **强制**：
   - lefthook 的 pre-commit 钩子执行 `scripts/check-change-record.sh --staged`：提交中只要包含改动记录以外的文件，就必须新增一份改动记录。
   - CI 用 `--range <base>..<head>` 检查提交区间。
   - `make ci` 包含 `docs-lint`。

### 影响

**正面**

- 图与文字同源，评审时能看到图的 diff；坏图在本地和 CI 就被拦截。
- 每次修改都有可检索的计划与验证记录，AI 代理和新成员可以快速理解历史。
- 不依赖远端平台，符合只本地提交的工作方式。

**负面**

- Mermaid 的布局控制能力有限，复杂的图需要拆成多张。
- 渲染校验需要 Docker（或 Node.js + Chromium），每张图耗时数秒，图多时 `make docs-lint` 较慢。
- 每次修改都要写记录，小改动也有固定成本。只修改改动记录本身的提交不要求新增记录。
- 钩子要求每个包含非记录文件的提交都新增一份记录，因此一次修改在 `main` 上通常对应一个提交；短期分支上的中间提交需要按 [Git 工作流规范](../standards/git-workflow.md) 处理，合并时 squash。

### 确认方式

- `make docs-lint` 与 `make ci` 通过；pre-commit 钩子生效（`make hooks` 安装）。
- `make changes` 能列出全部改动记录，编号连续且唯一（`--names` 检查）。
- 评审清单检查：新增的图是否为 Mermaid，改动记录是否已补全「实际改动」。

## 各方案优缺点

### Mermaid + 编号改动记录（选中）

- 优点：纯文本、原生渲染、可校验；改动上下文完整且由钩子强制。
- 缺点：布局受限；校验需要 Docker；记录有书写成本。

### PlantUML

- 优点：图类型丰富，布局能力强。
- 缺点：需要 Java 和 Graphviz，或者把图发到外部渲染服务（存在内容外泄风险）；GitHub 不能原生渲染。
- 否决理由：工具链重，渲染不便。

### draw.io 或图片

- 优点：所见即所得，表达自由。
- 缺点：二进制文件无法 diff，容易与文字脱节；外链图片会失效。
- 否决理由：不可评审、不可校验。

### ASCII 画图

- 优点：不需要任何工具。
- 缺点：维护困难；中文等全角字符宽度不一，会把对齐弄乱；无法自动校验。
- 否决理由：可维护性差。

### D2 / Structurizr

- 优点：布局美观，Structurizr 对 C4 建模支持完善。
- 缺点：需要额外的工具链；GitHub 不能原生渲染。
- 否决理由：引入成本高于收益。

### 只靠提交信息或 PR 描述

- 优点：没有额外文件。
- 缺点：仓库只做本地提交，没有远端 PR；提交信息篇幅有限，写不下计划、风险与验证结果，也难以检索。
- 否决理由：无法承载完整上下文。

### 只维护 CHANGELOG

- 优点：面向用户，按版本汇总变化。
- 缺点：只记录「变了什么」，没有计划、影响面与验证过程。
- 否决理由：CHANGELOG 用于发布说明，不能替代工程记录。两者并存。

## 相关链接

- 仓库约定：[AGENTS.md](../../AGENTS.md) §2.1（改动记录）、§2.3（文档图表）、§2.4（提交与分支）
- 设计文档：[总体设计](../architecture/platform-design.md) §0、§7.8、§7.10
- 规范：[文档规范](../standards/documentation.md)、[Git 工作流规范](../standards/git-workflow.md)
- 模板：[改动记录模板](../templates/change-record.md)、[ADR 模板](../templates/adr.md)
- 脚本：[check-mermaid.sh](../../scripts/check-mermaid.sh)、[check-change-record.sh](../../scripts/check-change-record.sh)、[next-change-id.sh](../../scripts/next-change-id.sh)
- 相关 ADR：[ADR-0001 记录架构决策（MADR）](0001-record-architecture-decisions.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
