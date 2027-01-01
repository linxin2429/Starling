# Starling 本地复盘证据收集器

需要 Python 3.10+、Git 2.36+ 和完整的本地 main 分支。仅使用标准库。以 Linux、Python 3.12 和 Git 2.56 验证。收集器不联网、不安装依赖、不调用仓库脚本、不切换分支、不写 Starling，也不自动运行旧版本代码。

## 第一次运行

从仓库根目录执行。下面示例取本地 main 最近 20 个主干提交，输出到仓库外的新目录。

```bash
python3 -B scripts/retro/retro.py --repo . \
  --range 'main~20..main' --out ../retro-week-01
```

周复盘用上次 manifest.json 的 end_inclusive 作为 BASE。例如上次截止点为 0351 的提交时，可使用下面的命令。只在本地 main 确实包含该提交时适用。

```bash
python3 -B scripts/retro/retro.py --repo . \
  --range '4587350792f2e36ecd571a9f710f9d78cd43ada2..main' \
  --ci ../runs.json --min-touches 2 --out ../retro-week-02
```

- BASE 排除，END 包含。支持 SHA、标签、分支及 main~N 等祖先写法。两个端点都须在本地 main 的第一父链上。非线性合并只记相对第一父的落地改动，并给出提示。相等端点产生空区间，当前清单仍可查看。
- 无快照时省略 --ci。只有本地提交的团队可看 ci.json 的 text_candidates。它们不计入线上失败。
- 输出父目录须存在，目标必须是全新的目录。拒绝目标仓库、其 Git 目录、关联工作树及指向其中的符号链接。不要将命令输出重定向到仓库中。缺失对象、浅克隆、部分克隆、非法范围、无法解析的表格或快照会报错并返回 2。成功返回 0，数据缺口写入 warnings。
- 程序将输入仓库当作可信的本地 Git 项目。仅支持 UTF-8 文件名及文档。按本地提交取证，未保存的改动、工作区与暂存区均不计入。短引用可能移动，复核时使用清单里的完整 SHA。
- 默认按每条问题全部不同来源编号计数。可多次给出 --exclude-source 0351 这样的参数，只影响重复统计及候选筛选。原始来源和变更详情始终保留。

## 离线 CI 数据

Git 提交不能证明某次 GitHub Actions 是否运行。收集器只接收本地文件，不查询凭据或 GitHub。支持 GitHub Actions REST 的 workflow_runs 响应、分页数组、gh run list 的 JSON 数组。仅在需要准备快照的联网机器上，可单独执行以下只读导出。此步骤不属于工具运行流程，文件请放在仓库外。

```bash
gh api --paginate --slurp \
  'repos/linxin2429/Starling/actions/workflows/ci.yml/runs?branch=main&per_page=100' \
  > ../runs.json
```

已有 gh run list 数据时，建议包含 databaseId、attempt、headSha、headBranch、workflowName、event、status、conclusion、createdAt、url。示例可用下方的演示命令生成。也可附上 jobs 数组，失败项可提供 name 和 conclusion。REST 输入优先识别 path，无 path 时按 ci 名称匹配。

筛选条件为范围内完整 head SHA、main、ci.yml 和 push 或 workflow_dispatch。排除 PR、其他工作流和其他分支，按运行 ID 与重跑序号去重。相同键内容冲突会报错。failure、timed_out、startup_failure、action_required 归入需要复查的失败，保留原结论。取消、跳过、中立和未完成均分列。一次运行多次失败时，failed_run_count 计一次，failed_attempt_count 按尝试计数。

未提供快照时失败数为 null。提供快照后数字仅代表匹配到的记录，零不保证全绿。批量推送可能只有最后一个 SHA 有运行。列表导出常只含最近一次尝试，无法还原早先失败。未匹配的提交、缺少的重跑序号和过滤计数分别见 unmatched_shas、warnings、ignored。不会从一次成功推断此前成功。请勿混用其他仓库的导出。

## 证据包契约 · starling.retro/v1

除交接说明外，均为 UTF-8 JSON。对象按键排序，提交按从旧到新排列。文件与行号指向所列提交，行号从 1 开始。清单最后写入，缺少清单或文件哈希不符的目录应视为不完整。输入、选项、本地主干和运行环境不变时，输出不依赖墙钟时间或输出路径。

| 文件 | 如何使用 |
|---|---|
| manifest.json | 查看两端 SHA、本地 main、范围口径、阈值、摘要、警告及每个载荷文件的 SHA-256 |
| commits.json | 完整提交说明、父提交、提交时间、Refs 路径、变更状态及改名来源。可据此补查漏选的修复 |
| fixes.json | kind 为 fix 的是规范头，包括带 ! 的变体。candidate 来自描述或记录标题中的修复词，需复核。附修复前版本、记录、命中位置和相关测试路径 |
| records.json | 改动记录的背景、验证、遗留段落，含 at、blob、path 与行号。略去方案要点。in_range 为 false 的记录只用于解释跨周候选 |
| issues.json | 当前清单 end_rows、基线和期末对象、端点净差 net、逐提交 events、每份改动记录遗留段落前后值 record_changes |
| duplicates.json | 截止点的重复来源与重复行、去重计数、规则触发信号，以及按测试名、文件名、标识符或相同描述找到的 record_candidates |
| ci.json | 快照哈希、匹配的运行与失败、缺口、过滤计数、文字线索。没有日志时不判断原因 |
| hotspots.json | 每个路径在不同提交中出现的次数及提交列表。默认至少两次，降序排列，同次数按路径排序。改名计入新路径，删除计入删除前路径，不将改名前后的历史合并 |
| REVIEW.md、review.json | 独立代理的复盘要求与待填写草稿。复制到包外填写，每个修复都留有引入点、最早拦截、漏过原因和重放证据的位置 |

清单按“问题、来源、现状与下一步或建议”解析。按问题文本对齐，折叠空白、部分 Markdown 标记及全半角差异。来源支持四位编号、编号链接及区间。来源去重，排序和行号变化不算更新。改写问题标题可能表现为删除和新增，不推断已解决。首次建表可能包含历史存量。对同一条目，新增来源在 updated 的 sources_added 中，期间短暂存在的条目可从 events 追踪。

review_check 表示至少三份不同记录，investigate_flaky 表示达到偶发问题的两份门槛。清单按整行文字识别偶发性质，历史候选要求至少两份记录分别出现偶发信号。历史扫描以基线已有记录及区间内新增、修改或引用的记录为准，不遍历基线前已删除的旧版本。相同文件名、类名或描述只表明值得对照。文字规则会有误报和漏报，涉及同类缺陷的结论须人工复核。

## 独立分析

将整个输出目录交给未参与这些改动的复盘者，先读 REVIEW.md。证据含原始提交信息和文档片段，可能含内部信息，不会自动脱敏或上传。包中没有完整代码和运行日志。复核代码需要相应的只读仓库。以 fixes.json 中的 before 与 sha 为参数，可以这样查看修改范围。

```bash
git diff --no-ext-diff --no-textconv "$BEFORE" "$SHA" --
```

复盘者应尝试证伪。只有在另行准备的隔离环境获得修复前失败与修复后通过的可核查结果后，才能认定某项检查有效。最多建议三个独立行动，其余经核实的问题交维护者处理。工具不自动回写记录、安排计划或创建提交。

## 测试与样例

从仓库根目录执行。脚本自测由仓库的 make test-scripts-local 自动发现，也可以单独运行。测试在仓库的 tmp 子目录创建临时仓库，执行后自动清理每个用例。

```bash
./scripts/retro-test.sh
(cd scripts/retro && python3 -B -m tests.demo ../../../retro-demo)
```

演示命令会在仓库外的新目录生成虚构仓库、runs.json 和 evidence 证据包，展示一次失败后重跑成功、两次偶发登记、第三份来源、区间内短暂登记及文件变动频次。

## 依据

- [0351 首次复盘](../../docs/0351-open-issues.md)
- [Git 工作流第 8 节](../../docs/standards/git-workflow.md)
- [仓库约定](../../AGENTS.md)与[文档规范第 3.7 节](../../docs/standards/documentation.md)
