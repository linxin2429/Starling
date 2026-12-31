# Git 工作流与提交规范

本规范定义分支模型、提交信息、改动记录与提交的关系、提交钩子，以及合并与发布约定。依据为 [AGENTS.md](../../AGENTS.md) §2（优先级最高）、[总体设计](../architecture/platform-design.md) §7.7、§7.8，以及配置文件 [.commitlint.yaml](../../.commitlint.yaml)、[lefthook.yml](../../lefthook.yml)、[cliff.toml](../../cliff.toml)、[CI 工作流](../../.github/workflows/ci.yml) 和脚本 [check-change-record.sh](../../scripts/check-change-record.sh)、[check-commit-msg.sh](../../scripts/check-commit-msg.sh)、[check-commits.sh](../../scripts/check-commits.sh)。

## 1. 规则速览

| 规则 | 级别 | 门禁 |
|---|---|---|
| 每次修改新增一份改动记录 `docs/NNNN-*.md` | 必须 | pre-commit `change-record`；CI 用 `--range` 检查提交区间 |
| 最后一轮本地通过 `make ci` | 必须 | 见 [AGENTS.md §2.4](../../AGENTS.md#24-提交与分支)，CI 执行同等门禁 |
| 提交信息遵循 Conventional Commits：header 用英文，正文用中文详细说明改动（第 4 节） | 必须 | commit-msg `commit-message`；CI 对 PR 中每个提交执行 `make lint-commits` |
| 不提交密钥、二进制和本地配置 | 必须 | pre-commit `gitleaks`、`.gitignore`、`make secrets` |
| Go 文件用 gofumpt 格式化 | 必须 | pre-commit `gofumpt`、`make lint` |
| proto 文件用 buf format 格式化 | 必须 | pre-commit `buf-format`、`make lint-proto` |
| 禁止 `git commit --no-verify` | 必须 | 约定；CI 兜底 |
| 合并到 `main` 只用 Squash Merge | 必须 | 远端启用后由托管平台设置强制 |
| 只做本地提交，不推送远端 | 必须 | 约定（除非仓库所有者明确要求） |

## 2. 端到端流程

```mermaid
flowchart LR
  A["从 main 拉出短期分支<br/>或直接在本地 main 上修改"] --> B["make next-change-id<br/>新建改动记录（计划）"]
  B --> C["编码 / 文档 / 测试"]
  C --> R["按需执行集成分片<br/>完成必要的独立审查与修改"]
  R --> D["按改动执行提交检查<br/>最后单独运行 make ci"]
  D -->|失败| C
  D -->|通过| E["补写改动记录<br/>实际改动 / 验证结果"]
  E --> F["git commit<br/>pre-commit 与 commit-msg 钩子"]
  F -->|钩子失败| C
  F -->|通过| G["Squash Merge 回 main<br/>（分支开发时）"]
  G --> H["保留在本地<br/>不推送远端"]
```

## 3. 分支模型

### 3.1 主干

- `main` 是唯一的长期分支，任何时刻都必须可构建，并能通过 `make ci`。
- 远端启用后，`main` 设为受保护分支：禁止直接推送、强推和删除；只能通过 PR 合并，合并前必须 CI 全绿并经 CODEOWNERS 评审。
- 当前只做本地开发：一次修改可以直接在本地 `main` 上形成一个提交；较大、需要分步完成或可以并行的工作，在短期分支上完成后再 squash 合并回 `main`。
- 禁止改写 `main` 上已有的历史：不对 `main` 执行 rebase、`git reset --hard` 回退已有提交或强推。需要撤销时使用 `git revert`（见第 5 节）。

### 3.2 短期分支

| 前缀 | 用途 | 示例 |
|---|---|---|
| `feat/` | 新功能 | `feat/0012-ota-jobs` |
| `fix/` | 缺陷修复 | `fix/0015-session-epoch` |
| `refactor/` | 不改变外部行为的重构 | `refactor/0021-mq-consumer` |
| `perf/` | 性能优化 | `perf/0030-tdx-batch-write` |
| `test/` | 只补充或调整测试 | `test/0031-alink-fuzz` |
| `docs/` | 只修改文档 | `docs/0032-api-pagination` |
| `chore/` | 构建、CI、依赖、工具等维护工作（build / ci 类改动也用该前缀） | `chore/0033-bump-golangci-lint` |
| `release/x.y` | 发布维护分支，只接受缺陷与安全修复（见第 9 节） | `release/1.2` |

- **命名**：`<前缀>/<NNNN>-<kebab-case 英文短名>`。`NNNN` 是对应的改动记录编号，短名与改动记录文件名一致，全部小写。
- **生命周期**：尽量短，建议不超过 3 个工作日。长期不合并的分支容易与 `main` 产生代码冲突和改动记录编号冲突。
- **同步 `main`**：只在自己的分支上执行 `git rebase main`；不对他人共享的分支做 rebase。
- **清理**：合并后删除分支。

## 4. 提交信息

### 4.1 格式

```text
<type>(<scope>): <English description>

背景：<为什么改：问题现象与原因，或需求来源>

改动：
- <模块或对象>：<具体改了什么>
- <模块或对象>：<具体改了什么>

影响：<接口、数据库、事件、配置、部署或兼容性的变化>

验证：<执行的检查与结果，未验证的部分>

Refs: docs/NNNN-<短名>.md
Co-Authored-By: <姓名> <邮箱>
```

- header 只用英文，正文用中文。
- 正文必填，「背景」「改动」「验证」三节缺一不可；「影响」在有相应变化时必填，没有时省略。
- header、正文各节、脚注之间各空一行，脚注之间不空行。

### 4.2 type

| type | 用途 | 示例 |
|---|---|---|
| `feat` | 新功能 | `feat(device): support bulk device import` |
| `fix` | 缺陷修复 | `fix(connector): keep session epoch after cross-node kick` |
| `refactor` | 不改变外部行为的重构 | `refactor(mq): split consumer retry logic` |
| `perf` | 性能优化 | `perf(tdx): merge STMT2 batch writes by child table` |
| `docs` | 只修改文档 | `docs(standards): add pagination rules` |
| `test` | 只修改测试 | `test(protocol): add fuzz tests for the alink parser` |
| `build` | 构建系统、依赖、tools 模块、Makefile | `build(tools): upgrade golangci-lint and buf` |
| `ci` | CI 工作流与质量门禁配置（工作流、lefthook、lint 配置） | `ci(repo): add docs-lint job` |
| `chore` | 不属于以上类型的维护工作 | `chore(repo): ignore local tool caches` |
| `revert` | 撤销已有提交，「背景」写明被撤销提交的哈希与原因 | `revert(device): remove bulk device import` |

type 必须小写。纯格式调整归入 `chore`，或随相关修改一起提交。

### 4.3 scope

- **必填**，只使用小写字母、数字和连字符。
- **只写一个**：改动跨多个范围时，选影响最大的一个，并在「改动」中列出其他范围。

| 类别 | 取值 | 示例 |
|---|---|---|
| 服务 | `services/` 下的目录名 | `device`、`connector`、`apigw` |
| 应用 | `apps/` 下的目录名 | `edge-agent`、`simulator`、`iotctl`、`allinone` |
| 模块 | 模块目录名 | `api`、`protocol`、`sdk`、`test`、`tools` |
| pkg 子包 | `pkg/` 下的包名 | `errorx`、`log`、`mq`、`db` |
| 仓库级 | `repo`：Makefile、lint 与钩子配置、脚本等跨模块工程配置；`deps`：批量升级依赖 | `build(repo): …`、`build(deps): …` |
| 文档 | 文档目录名 | `standards`、`adr`、`design`、`ops` |

### 4.4 描述

- 用英文写「做了什么」，以动词原形开头、首字母小写，例如 `support bulk device import`；标识符和专有名词保留原有大小写。
- 整个 header 只能包含 ASCII 可打印字符，中文、全角标点和 emoji 都会被拒绝。
- 不以句号结尾，不写 `update code`、`fix bug` 这类没有信息量的描述。
- header（含 type 与 scope）为 10–100 字节，建议不超过 72。

### 4.5 正文与脚注

正文的目标是让读者不看 diff 也能知道为什么改、改了什么、是否验证过。方案取舍、文件清单等细节写在改动记录中。

| 节 | 要求 |
|---|---|
| 背景 | 缺陷写现象与原因，功能写需求；撤销写被撤销提交的哈希与原因 |
| 改动 | 以「- 」开头逐条列出，覆盖本次提交的全部改动。每条写明改动对象和改后的行为；接口、字段、配置项、默认值、错误原因写出具体名称与取值。生成代码等机械修改合并为一条 |
| 影响 | 接口、数据库、事件契约、配置、部署、兼容性的变化，以及使用者需要采取的操作 |
| 验证 | 执行的命令、关键用例与结果；没有验证的部分及原因 |

- 每行不超过 200 字节（约 66 个汉字），超出时换行，列表的续行缩进两个空格。
- 正文的行首不要写「英文单词 + 半角冒号 + 空格」，这种写法会被解析为脚注；列表项不受影响。

| 脚注 | 用途 | 示例 |
|---|---|---|
| `Refs:` | **必填**，关联本次的改动记录，可附带 ADR | `Refs: docs/0012-add-ota-jobs.md, ADR-0008` |
| `BREAKING CHANGE:` | 破坏性变更必填，说明变更与迁移方式 | `BREAKING CHANGE: Device.secret 字段已删除` |
| `Co-Authored-By:` | 结对作者或 AI 编码代理 | `Co-Authored-By: 姓名 <邮箱>` |

### 4.6 破坏性变更

- 在 type / scope 后加 `!`，并在脚注写 `BREAKING CHANGE:`，两者同时使用。
- **属于破坏性变更**：北向 REST / gRPC 契约的不兼容修改（`make lint-breaking` 报错）、事件契约或 subject 变化、设备协议不兼容、配置项改名或删除、需要人工介入的数据库迁移、命令行参数不兼容。
- **必须同时做到**：在改动记录中写明迁移方案和回滚方式；涉及跨服务契约时写 ADR；v1.0.0 之后升级主版本号。

### 4.7 示例

**正确示例**

```text
fix(api): take PATCH update masks only from the query

背景：省略 updateMask 时，grpc-gateway 会从请求体推断掩码，请求体中的零值字段因此被写入，
携带 etag 的请求返回 INVALID_ARGUMENT，与 API-31 不一致。

改动：
- api：protoc-gen-grpc-gateway 与 protoc-gen-openapiv2 设置 allow_patch_feature=false，重新生成代码，
  接口文档为每个 PATCH 接口列出查询参数 updateMask
- apigw：新增 TestPatchMaskOnlyFromQuery，逐个核对 PATCH 接口传给后端的掩码
- standards：API-31 写明 REST 掩码只取自查询参数

影响：省略 updateMask 时不再写入零值字段，清空字段须显式列出，例如 ?updateMask=description。

验证：新增用例在修改前失败、修改后通过；make ci、make lint-breaking 通过。

Refs: docs/0121-patch-update-mask.md
```

```text
feat(api)!: remove plaintext secret from device detail

背景：设备详情会返回密钥明文，持有只读权限的用户也能看到，且没有审计记录。

改动：
- api：删除 Device.secret，原字段号与字段名标记为 reserved
- device：GetDevice 与 ListDevices 不再解密密钥

影响：客户端须改用 GetDeviceSecret 获取密钥，每次调用都会记录审计。

验证：make ci 与 device 集成测试通过；make lint-breaking 只报告预期的字段删除。

Refs: docs/0042-remove-device-secret-field.md
BREAKING CHANGE: Device.secret 字段已删除，请改用 GetDeviceSecret 获取密钥。
```

**错误示例**

| 提交信息 | 问题 | 检查方式 |
|---|---|---|
| `feat(device): 支持批量导入设备` | header 含中文 | 工具 |
| `Feat(device): support bulk import` | type 大写 | 工具 |
| `feat: support bulk import` | 缺少 scope | 工具 |
| `feat(device,product): support bulk import` | 写了多个 scope | 工具 |
| `feat(device): support bulk import.` | 描述以句号结尾 | 工具 |
| 只有 header，或正文缺少必填的节 | 没有说明改动 | 工具 |
| `fix(device): fix bug` | 描述没有信息量 | 评审 |
| 「改动：- 优化若干逻辑」「改动：- 见改动记录」 | 没有写出具体改动 | 评审 |

工具指 `scripts/check-commit-msg.sh`：通用格式由 commitlint 按 `.commitlint.yaml` 检查，header 字符范围、正文结构和脚注由脚本检查。合并提交与 `fixup!` 类提交不校验。

## 5. 改动记录与提交

**基本规则**

1. 一次修改对应一份改动记录（[AGENTS.md](../../AGENTS.md) §2.1），通常也对应一个提交：在工作区完成修改、补写「实际改动」后一次性提交。
2. 首次提交必须**新增**一份改动记录。短期分支上同一任务的后续提交沿用该记录。只修改已有改动记录的提交不受此限制。
3. 改动记录与它所描述的修改放在同一个提交中，提交信息脚注用 `Refs:` 引用该记录。
4. 编号冲突：并行分支用了同一个编号时，后合并的一方改用下一个可用编号，并同时修改文件名和标题中的编号；已经进入 `main` 的记录不再改号。

**钩子的判定逻辑**（`scripts/check-change-record.sh --staged`，先比较暂存区与 `HEAD`，再看当前分支已有的提交）

| 情况 | 结果 |
|---|---|
| 暂存区只包含改动记录（`docs/NNNN-*` 的新增或修改） | 通过 |
| 暂存区包含其他文件，且新增（状态 A）了至少一份 `docs/NNNN-*.md` | 通过 |
| 暂存区没有新增改动记录，但当前分支相对基线的分叉点（`merge-base`）之后的提交中已新增改动记录 | 通过（`git commit --amend` 或同一任务在同一分支上的后续提交） |
| 以上都不满足 | 拒绝提交 |

- **基线分支**：取环境变量 `CHANGE_RECORD_BASE`，默认 `main`。基线分支不存在时不放行（按严格规则处理）。
- **直接在基线分支上提交**：分叉点改为基线分支的上游（如 `origin/main`），即「尚未推送的提交」视为本分支的提交；没有上游时只看暂存区。
- 自测脚本 `scripts/check-change-record-test.sh` 覆盖上述全部场景，由 `make test-scripts-local`（属于 `make ci`）和完整的 `make test-scripts` 执行。

```mermaid
flowchart TD
  start["git commit"] --> onlyRec{"暂存区只有改动记录？"}
  onlyRec -->|"是"| pass["通过"]
  onlyRec -->|"否"| added{"暂存区新增了改动记录？"}
  added -->|"是"| pass
  added -->|"否"| base{"能确定分叉点？<br/>merge-base(HEAD, 基线)"}
  base -->|"否"| reject["拒绝提交"]
  base -->|"是"| branch{"分叉点之后的提交<br/>新增过改动记录？"}
  branch -->|"是"| pass
  branch -->|"否"| reject
```

`docs/adr/` 下的 ADR 不算改动记录。CI 使用 `--range <base>..<head>` 检查整个提交区间至少新增一份改动记录；`make docs-lint` 使用 `--names` 检查命名格式与编号唯一性。

**特殊场景**

- **修正最后一个提交**：在功能分支上 `git commit --amend` 时，被修正的提交已经新增了改动记录，钩子自动放行，无需跳过检查。直接在 `main` 上且没有上游时无法区分 amend 与新提交，钩子会拒绝；此时只跳过这一项检查，其他钩子照常执行：

  ```bash
  LEFTHOOK_EXCLUDE=change-record git commit --amend
  ```

  只允许用于修正刚刚产生、且本身已包含新增改动记录的提交，并且推荐的做法是在功能分支上开发。
- **分支上的多个提交**：同一修改在短期分支上分多次提交时，第一个提交新增改动记录，后续提交由钩子自动放行；合并回 `main` 时 squash 成一个提交，该提交会重新经过全部钩子。
- **撤销提交**：执行 `git revert --no-commit <提交>`，新建一份改动记录说明撤销原因和影响，再以 `revert(<scope>): <English description>` 提交，正文按第 4.5 节编写。
- **Dependabot 的依赖升级 PR**：机器人无法编写改动记录，CI 的改动记录检查会失败。合并前由负责人检出该分支，追加一个只新增改动记录的提交（说明升级内容、许可证与兼容性评估），CI 通过后再 squash 合并；Dependabot 此后不再自动 rebase 该分支，需要时手工处理冲突。机器人生成的提交正文（升级明细与链接）不含第 4.5 节要求的内容，且无法靠追加提交修正，因此 `scripts/check-commits.sh` 对作者为 `dependabot[bot]` 的提交只校验 header；squash 合并时由负责人把提交信息改写为符合第 4 节的格式。

## 6. 提交钩子

钩子由 lefthook 管理，执行 `make hooks` 安装（依赖 `make tools`，内部执行 `lefthook install`）。钩子直接调用 `.cache/tools/bin` 中的工具，无需全局安装。原则是 pre-commit 只做快速检查，完整门禁由 `make ci` 和 CI 负责；pre-commit 中的命令并行执行。

| 钩子 | 命令名 | 触发条件 | 检查内容 | 失败时 |
|---|---|---|---|---|
| pre-commit | `gofumpt` | 暂存了 Go 文件（排除 `**/gen/**`） | `gofumpt -l -extra` 列出未格式化的文件 | 执行 `make fmt` 后重新暂存 |
| pre-commit | `lint-staged` | 暂存了 Go 文件（排除 `third_party/**`） | `make lint-staged` 对暂存文件所在的包运行 golangci-lint，规则与 `make lint-go` 相同。检查读取工作区，同包或依赖中未暂存的内容也会影响结果 | 按提示修改后重新暂存。其他包由最后一轮的 `make ci` 检查 |
| pre-commit | `buf-format` | 暂存了 `api/**/*.proto` | `buf format -d --exit-code` | 在 `api/` 目录执行 `buf format -w` 后重新暂存 |
| pre-commit | `gitleaks` | 每次提交 | `gitleaks git --staged --no-banner --redact` 扫描暂存区 | 移除密钥；已经泄露的密钥立即轮换；确认是误报时登记到 `.gitleaksignore` 并在改动记录中说明 |
| pre-commit | `change-record` | 每次提交 | `scripts/check-change-record.sh --staged` | 新增改动记录（见第 5 节） |
| pre-commit | `tla-staged` | 暂存了设计、模型或改动记录 | `make tla-staged` 核对暂存的设计依据、模型版本和审查记录 | 核对待提交版本，按[文档规范第 5.1 节](documentation.md#51-tla-模型)复验 |
| commit-msg | `commit-message` | 每次提交 | `scripts/check-commit-msg.sh` 校验提交信息 | 按第 4 节修改提交信息 |

```mermaid
sequenceDiagram
  participant Dev as 开发者
  participant Git as git
  participant LH as lefthook
  Dev->>Git: git commit
  Git->>LH: pre-commit
  par 并行检查
    LH->>LH: gofumpt（暂存的 Go 文件）
  and
    LH->>LH: golangci-lint（暂存的 Go 包）
  and
    LH->>LH: buf format（暂存的 proto 文件）
  and
    LH->>LH: gitleaks（暂存区）
  and
    LH->>LH: 改动记录检查
  and
    LH->>LH: 暂存的设计与模型审查依据
  end
  LH-->>Git: 全部通过
  Git->>LH: commit-msg
  LH->>LH: 校验提交信息
  LH-->>Git: 通过
  Git-->>Dev: 提交完成
```

- **禁止**使用 `git commit --no-verify` 绕过钩子。
- 确需跳过单项检查时，用 `LEFTHOOK_EXCLUDE=<命令名>` 只跳过该项，并在改动记录中说明原因（第 5 节「直接在 `main` 上 amend」的场景除外）。
- `gitleaks` 与 `commit-message` 在任何情况下都不得跳过。

## 7. 提交前检查清单

每次提交都检查暂存区和提交信息。全量测试只在[最后一轮](../../AGENTS.md#24-提交与分支)按累计改动执行，中间提交记录定向验证结果和待跑项。

- [ ] 已新增或更新本任务的改动记录。中间提交写明进度和待跑项，最后一轮补全「实际改动」（文件清单、偏差、验证结果、遗留问题），状态为「已完成」
- [ ] 必要的独立审查、修改和复核已完成
- [ ] 涉及功能设计时已按[文档规范第 5.1 节](documentation.md#51-tla-模型)单独运行 `make tla`
- [ ] 改动了数据访问、`pkg` 基础设施、消息处理或外部依赖时，无分片的 `make test-integration` 通过
- [ ] 改动了 proto 时，`make lint-breaking` 没有意料之外的破坏性变更
- [ ] 生成代码已用 `make generate` 重新生成，并与源文件一起提交
- [ ] 新增第三方依赖已在改动记录中写明理由与许可证
- [ ] 最后单独运行 `make ci` 通过（lint、docs-lint、test、test-third-party、test-scripts-local、cover-check、cover-diff、secrets）
- [ ] 暂存区里没有二进制、密钥和本地配置
- [ ] 提交信息符合第 4 节

## 8. 合并策略与 PR

**合并方式**

- 只允许 Squash Merge：一个 PR（或一个短期分支）在 `main` 上只形成一个提交，`main` 保持线性历史；禁用 merge commit 和 rebase merge。
- squash 提交的 header 就是 PR 标题；正文与脚注同样按第 4 节编写，「改动」覆盖分支上的全部改动。
- 本地合并短期分支：

  ```bash
  git switch main
  git merge --squash feat/0012-ota-jobs
  git commit                       # 触发全部钩子，提交信息按第 4 节编写
  git branch -D feat/0012-ota-jobs # squash 合并不会把分支标记为已合并，需要强制删除
  ```

**PR 要求**（远端启用后生效）

- 标题使用符合第 4 节的英文 header。
- PR 模板（[.github/PULL_REQUEST_TEMPLATE.md](../../.github/PULL_REQUEST_TEMPLATE.md)）包含：
  - **变更说明**：做了什么、为什么做。
  - **关联**：改动记录 `docs/NNNN-*.md`、ADR、设计文档。
  - **测试证据**：实际执行的命令（`make ci`、`make test-integration`、e2e 等）和结果摘要。
  - **风险与回滚**：影响面、回滚步骤、数据库迁移是否满足只前滚和 N-1 兼容。
  - **检查清单**：本文第 7 节和[完成定义](definition-of-done.md)。
- 评审：由 [CODEOWNERS](../../.github/CODEOWNERS) 指定的负责人批准，评审要点见[代码评审清单](code-review-checklist.md)。
- Issue：使用 `.github/ISSUE_TEMPLATE/` 中的缺陷报告与功能需求表单；不开放空白 issue，安全漏洞按 [SECURITY.md](../../SECURITY.md) 私下报告。
- CI：[ci.yml](../../.github/workflows/ci.yml) 的全部 job 通过（总体设计 §7.8），分支保护只需把汇总 job `ci-ok` 设为必需检查。各 job 只调用 make 目标，本地可逐项复现：

  | job | 内容 | PR 上额外执行 |
  |---|---|---|
  | lint | `make lint check-generated`、[`make lint-helm`](../../deploy/helm/starling/README.md)（工具经 `.github/actions/setup-tools` 缓存后 `make tools`）（golangci-lint、buf lint / format、api-linter、archcheck、testcheck、actionlint、[Squawk、Hadolint](../ops/deployment-lint.md)、生成代码漂移） | `make lint-breaking BREAKING_BRANCH=<目标分支>` |
  | docs | `make docs-lint`、`make tla` | `scripts/check-change-record.sh --range origin/<目标分支>...HEAD`；`make lint-commits BASE=origin/<目标分支>` |
  | test | `make test cover-check`，上传覆盖率产物 `coverage` | — |
  | integration | 分三个 job 并行执行 `make test-integration SHARD=<序号>/3`，各自上传覆盖率产物 `coverage-integration-<序号>` | — |
  | cover-diff | 仅 PR：依赖 test 与 integration，下载全部覆盖率产物 | `make cover-diff BASE=origin/<目标分支>`（合并单元与集成测试覆盖率），报告写入 Step Summary |
  | security | trivy 文件系统扫描（HIGH / CRITICAL 阻断）；`make security`（govulncheck、gitleaks、go-licenses） | — |
  | build | `make build` | — |

- [P1 全栈验收](../ops/p1-e2e.md)由独立的 [p1-e2e.yml](../../.github/workflows/p1-e2e.yml) 在托管运行器按夜间计划或手动运行。它核对实际运行清单并拒绝跳过，未接入 PR 必需检查。
- 工作流约定：汇总 job `ci-ok` 把 `skipped` 视为通过（cover-diff 只在 PR 上运行）；开发工具由本地复合 action `.github/actions/setup-tools` 按工具模块、自研工具源码、工具安装脚本、Makefile 与 go.work 的哈希缓存 `.cache/tools/bin`，只需单个工具的步骤（`make lint-commits`、`make cover-diff`）由 make 单独编译该工具；默认只读权限（`contents: read`），需要更多权限的 job 单独声明；PR 上新的推送会取消同一 PR 的旧运行；第三方 action 按 commit SHA 固定（[依赖管理规范](dependency-management.md) DEP-45）；修改工作流后执行 `make lint-ci`（actionlint）。
- 规模：建议单个 PR 不超过约 400 行有效改动（不含生成代码），过大时拆分。

**合入后复盘**

每周一次，范围是上次复盘之后合入 `main` 的提交。由没有参与这些改动的人或代理只读分析，结果写成一份改动记录。

1. 收集修复类提交、`main` 上失败的 CI、新登记的[未解决的问题](../open-issues.md)和反复修改的文件。
2. 每个修复回答三个问题：哪次提交引入，最早哪一步能拦住，当时为什么没有拦住。认为某项检查能拦住时，在修复前的代码上运行它来证明。
3. 同类缺陷出现在三份记录中时，改成检查，或写明做不到的原因。偶发失败登记过两次时，先当作产品缺陷查清原因。经常误报的检查，修正或删除。
4. 从中选出最多三个行动项，优先选影响大、反复登记的，各自单独提交。其余登记到未解决的问题。连续两次没有行动项时改为每月一次。

## 9. 版本与发布

### 9.1 语义化版本

版本号遵循 SemVer 2.0.0，格式为 `vMAJOR.MINOR.PATCH`：

| 位 | 何时递增 |
|---|---|
| MAJOR | 公开契约不兼容：北向 REST / gRPC、事件契约、设备协议、配置项、需要人工介入的迁移 |
| MINOR | 向后兼容的新功能 |
| PATCH | 向后兼容的缺陷修复与安全修复 |

- v1.0.0 之前（P0–P9）不承诺兼容；按总体设计 §10，在 P10 发布 v1.0.0。之前如需标记里程碑，使用 `v0.y.z`。
- API 版本（`/api/v1`、proto 包 `iot.<domain>.v1`）和设备协议版本独立于产品版本号，规则见 [API 设计规范](api-design.md) 和 [ADR-0014](../adr/0014-alink-style-device-protocol.md)。

### 9.2 tag

- 次版本在 `main` 上打 tag，补丁版本在 `release/x.y` 上打 tag，一律使用附注 tag：`git tag -a v1.2.0 -m "v1.2.0"`。
- tag 一经创建不移动、不删除；发现问题时发布新的补丁版本。
- 构建时由 `git describe --tags --always --dirty` 生成版本号，经 ldflags 注入 `pkg/buildinfo`（见 Makefile 中的 `LDFLAGS`）。
- tag 同样只在本地创建，推送需要仓库所有者明确要求。

### 9.3 发布分支与热修复

```mermaid
flowchart LR
  A["main 上发布 vX.Y.0"] --> B["从 tag 创建 release/x.y"]
  C["缺陷先在 main 修复<br/>fix/NNNN-xxx → Squash Merge"] --> D["cherry-pick -x 到 release/x.y"]
  B --> D
  D --> E["release/x.y 上执行 make ci 与回归测试"]
  E --> F["打补丁 tag vX.Y.Z"]
  F --> G["更新 CHANGELOG 并发布"]
```

- `release/x.y` 在发布次版本 `vX.Y.0` 时从 tag 创建，只接受缺陷与安全修复，不接受新功能。
- 修复先合入 `main`，再回移到 `release/x.y`：执行 `git cherry-pick -x --no-commit <提交>` 后正常 `git commit`，让钩子照常检查；`-x` 记录来源提交，原提交新增的改动记录会随之进入发布分支。
- 只存在于旧版本的问题可以直接在 `release/x.y` 上修复（同样新增改动记录），并评估是否需要同步到 `main`。

### 9.4 CHANGELOG

- [CHANGELOG.md](../../CHANGELOG.md) 采用 Keep a Changelog 1.1.0 格式，未发布的变更记在 `[Unreleased]` 下。
- 日常由提交者在 `[Unreleased]` 下手工追加条目（改动记录要求同步 CHANGELOG）。
- 发布时由 git-cliff 依据 Conventional Commits 生成草稿，人工校对后写入对应版本小节（总体设计 §7.7）：

  ```bash
  make changelog                 # [Unreleased] 草稿 → .cache/CHANGELOG.draft.md
  make changelog TAG=v0.2.0      # 把未发布的提交按 v0.2.0 命名，用于发布前整理版本小节
  make release-notes             # 最新 tag 的发布说明（release 工作流使用）
  ```

  - git-cliff 由 `make tools` 安装（`scripts/install-git-cliff.sh`，固定版本并校验 SHA-256），配置见仓库根目录的 `cliff.toml`。
  - 草稿的条目取自英文 header，校对时改写为中文。草稿只包含可由提交类型推断的条目；用户可感知的 `refactor`、`Deprecated`、`Removed` 等由人工补充，并与 `[Unreleased]` 中手工维护的条目合并去重。
- type 与小节的对应关系（`cliff.toml` 按此配置）。破坏性变更 `type!` 一律在条目前标注「破坏性变更」，所在小节按 type 决定：`feat!` 记入 `Added`，`fix!` 记入 `Fixed`（安全修复仍记入 `Security`），其余 type 的 `type!`（如 `perf!`、`refactor!`、`build!`）记入 `Changed`：

| type | CHANGELOG 小节 |
|---|---|
| `feat` | `Added` |
| `fix` | `Fixed`；安全修复（scope 为 `security`，或正文含 CVE / GHSA 编号、「安全」字样）记入 `Security` |
| `perf`、`refactor`（仅当用户可感知行为变化时） | `Changed` |
| 删除功能 / 标记废弃 | `Removed` / `Deprecated` |
| `docs`、`test`、`build`、`ci`、`chore` | 默认不记录 |

### 9.5 发布物

自 P10 起，每个正式版本的发布物包括：多架构镜像（amd64 / arm64）、Helm Chart、SBOM（syft）、cosign 签名和 CHANGELOG。发布前必须 `make ci`、`make test-integration` 与 e2e 全部通过。

推送 `vX.Y.Z` tag 后由 [release.yml](../../.github/workflows/release.yml) 自动发布：

```mermaid
flowchart LR
  T["推送 tag vX.Y.Z"] --> C["复用 ci.yml<br/>全部门禁"]
  C --> B["make build<br/>ldflags 注入版本"]
  B --> S["syft 生成 SPDX SBOM"]
  S --> K["sha256 校验和<br/>cosign 无密钥签名"]
  K --> N["git-cliff 发布说明"]
  N --> R["gh release create<br/>预发布版本自动标记"]
```

[镜像构建脚本](../../scripts/docker-build.sh)已经支持本地构建。发布镜像、签名与推送需在仓库所有者确定镜像仓库和凭据后接入发布工作流。

## 10. 推送约定

- **只做本地提交，不推送远端**（[AGENTS.md](../../AGENTS.md) §2.4），分支和 tag 都一样，除非仓库所有者明确要求。
- 该约定适用于所有贡献者和 AI 编码代理；代理不得自行添加 remote、推送或创建远端 PR。
- 获准推送时，只推送约定的分支或 tag；禁止对 `main` 和 `release/*` 强推。

## 11. 禁止提交的内容

| 类别 | 示例 | 防护 |
|---|---|---|
| 构建产物与二进制 | `bin/`、`dist/`、`*.exe`、`*.test` | `.gitignore` |
| 测试与剖析输出 | `.cache/`、`coverage.*`、`*.out`、`*.prof`、`*.pprof` | `.gitignore` |
| 密钥与证书 | 口令、令牌、`*.pem`、`*.key`、`*.crt`、`*.p12`、`*.pfx`、`*.jks` | `.gitignore` + gitleaks |
| 本地配置 | `.env`、`.env.*`（`.env.example` 除外）、`*.local.yaml`、`*.local.yml` | `.gitignore` |
| 运行数据 | `deploy/compose/data/` | `.gitignore` |
| IDE 与系统文件 | `.idea/`、`.vscode/*`（`extensions.json` 除外）、`.DS_Store` | `.gitignore` |

生成的源代码（proto、mock）需要入库，由 CI 做漂移检查；测试所需的证书和密钥在测试运行时生成，不入库。

## 12. 常见问题

| 现象 | 处理 |
|---|---|
| 钩子报找不到 `.cache/tools/bin/…` 下的工具 | 执行 `make tools`，必要时重新执行 `make hooks` |
| 提示「本次改动未新增改动记录」 | 执行 `make next-change-id`，新建 `docs/NNNN-xxx.md` 并 `git add` |
| 提交信息未通过校验，需要修改后重试 | 刚才的内容保存在 `git rev-parse --git-path COMMIT_EDITMSG` 指向的文件中；复制到 `tmp/` 下修改，再执行 `git commit -F <文件>` |
| `header-max-length` 报错 | 缩短描述，header 不超过 100 字节，细节写入正文 |
| `at least one empty line required after header` | 在 header 与正文之间加一个空行 |
| `at least one empty line required after body` | 在正文与脚注之间加一个空行；正文行首有「英文单词 + 半角冒号 + 空格」时改写该行 |
| `type-enum` 报错 | type 用小写，并且在允许的列表内 |
| 修正最后一个提交时被 `change-record` 拒绝 | 功能分支上会自动放行；检查当前分支是否基于 `main`，或用 `CHANGE_RECORD_BASE=<基线分支>` 指定基线；直接在没有上游的 `main` 上时执行 `LEFTHOOK_EXCLUDE=change-record git commit --amend`（见第 5 节） |
| gitleaks 报警 | 移除并轮换密钥；确认是误报时登记到 `.gitleaksignore`，并在改动记录中说明 |
| `make cover-diff` 报变更行覆盖率不足 | 按输出中的「未覆盖行」补测试；只由集成测试覆盖的代码（data 层等）需要先执行 `make test-integration` 生成 `.cache/cover-integration`，cover-diff 会自动合并；不在任何覆盖率文件中的文件单独列出、不计入统计 |
| CI 的 docs job 报「本次改动未新增改动记录」 | PR 的提交区间内没有新增 `docs/NNNN-*.md`，补充改动记录（Dependabot PR 见第 5 节） |
| `make lint-ci` 报错 | 按 actionlint 的提示修改工作流；本机安装 shellcheck 后可同时检查 `run` 脚本 |
