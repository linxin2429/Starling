# 0188 缩短 make ci 的执行时间

| 项目 | 内容 |
|---|---|
| 编号 | 0188 |
| 日期 | 2026-12-25 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [0012](0012-ci-pipeline.md)（CI 门禁）；[0187](0187-iam-auth-limit-flaky-test.md)（限流测试在高负载下的偶发失败）；`feat/p2` 分支上的 0182（Mermaid 批量渲染）；[文档规范](standards/documentation.md) |

## 一、计划

### 1.1 背景与目标

`make ci` 是每次提交前的必跑门禁，目前各项检查依次执行，一次需要十分钟以上。在同一台机器上有其他任务运行时，逐项测得的耗时如下：

| 步骤 | 耗时 | 主要原因 |
|---|---|---|
| Mermaid 渲染 | 数分钟 | 421 张图各启动一次 Chromium，并重新加载 mermaid 与字体 |
| `test` | 120 秒 | 逐模块执行，每个模块都要等最慢的包结束才能开始下一个 |
| `lint-go` | 85 秒，缓存命中时 36 秒 | 逐模块重复加载相同的依赖 |
| 其余步骤合计 | 约 26 秒 | 依次执行 |

目标是在不减少任何检查内容、不缓存检查结论的前提下明显缩短总时间。

### 1.2 范围

- 做：复用浏览器页面渲染 Mermaid；一次 golangci-lint 与一次 `go test` 覆盖工作区全部模块；`make ci` 并行执行互不依赖的检查。
- 不做：不改变检查范围、规则和覆盖率阈值；不跳过未变更的模块；不调整集成测试与 GitHub Actions 的 job 划分。

### 1.3 方案要点

```mermaid
flowchart LR
  ci[make ci] --> test & docs[docs-lint] & lint & scripts[test-scripts] & secrets
  test --> check[cover-check] --> diff[cover-diff]
  docs --> check
  lint --> check
  scripts --> check
  secrets --> check
```

- Mermaid：`scripts/render-mermaid.mjs` 使用 mermaid-cli 自带的 mermaid 与 puppeteer，启动少量浏览器，每个浏览器在同一页面内依次渲染。每张图单独报告成败，错误仍定位到源文件和行号。Docker 与 npx 两种方式共用这个脚本。
- `lint-go`、`test`：把 `go list -m` 得到的全部模块目录作为参数一次传入，由工具在所有包之间调度。`tools` 不在工作区内，仍单独执行。
- `golangci-lint` 使用 `--allow-parallel-runners`。默认的全局文件锁会让多个 worktree 同时执行 `make ci` 时直接失败，而它的缓存按内容寻址，可以并发使用。
- `make ci` 以 `-j4` 执行互不依赖的检查，每个目标的输出在结束时整体打印；覆盖率门禁读取单元测试结果，最后执行。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无运行时影响。单元测试覆盖率由每模块一个文件变为 `workspace.out` 与 `tools.out`，CI 的产物路径 `.cache/cover/*.out` 不变 |

### 1.5 风险与回滚

- 同一页面连续渲染可能受前一张图影响。用全部现有图和一组错误图与逐图执行 mermaid-cli 的结论比对。
- 并行会提高瞬时 CPU 与内存占用，可能暴露依赖时间的测试。在有其他负载的机器上重复执行 `make ci` 确认。
- 回滚只需撤销本次提交。

### 1.6 验证方式

比对改动前后的 lint 原始问题数、测试包数、覆盖率语句块和 Mermaid 结论；人为引入各类错误，确认 `make ci` 失败并指出位置；测量改动后的 `make ci` 总耗时。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `scripts/render-mermaid.mjs` | 复用浏览器页面渲染全部图，逐图报告成败 |
| 新增 | `scripts/check-mermaid-test.sh` | 代码块提取、错误定位与 npx 回退的自测，由 `make test-scripts` 执行 |
| 新增 | `docs/0188-speed-up-make-ci.md` | 本记录 |
| 修改 | `scripts/check-mermaid.sh` | 调用新渲染脚本；拒绝空图与未闭合的围栏；临时文件写到 `tmp/` |
| 修改 | `Makefile` | `lint-go`、`test` 一次覆盖工作区全部模块；`ci` 并行执行；`test` 开始时清空 `.cache/cover` |
| 修改 | `AGENTS.md`、`README.md`、`CONTRIBUTING.md`、`CHANGELOG.md`、`docs/standards/{testing,documentation,go-coding}.md` | 同步命令说明、覆盖率文件名与 GNU make 最低版本（4.0） |

### 2.2 与计划的偏差

- 并行执行时 `TestAuthLimiterKeys` 失败了一次，原因是单次 Valkey 调用的 250 ms 上限按真实时间计算。`feat/p2` 的 045a265（改动记录 0187）已修复同一问题，以 cherry-pick 引入，单独成为一个提交。
- 无 Docker 时的回退固定为 `@mermaid-js/mermaid-cli@12.0.1`，而 npm 上没有这个版本，回退无法执行。改为镜像内的实际版本 12.0.0。

### 2.3 验证结果

耗时（16 核，测量时机器上有其他任务，负载 9 至 29）：

| 步骤 | 改动前 | 改动后 |
|---|---|---|
| Mermaid 渲染 422 张图 | 约 481 秒（由 16 张图 18.2 秒折算） | 9.9 秒 |
| `test` | 120 秒 | 32 至 35 秒 |
| `lint-go` 工作区模块，缓存命中 | 36 秒 | 4 秒 |
| `lint-go` 工作区模块，无缓存 | 未单独测量 | 79 秒，内存峰值 4.3 GB |
| `make ci` | 约 12 分钟（各步骤相加） | 36 至 45 秒（lint 缓存命中） |

检查内容与改动前一致：

- lint：两种方式检出的原始问题数、按路径排除后的数量和 `nolint` 处理数相同（10098、2311、211），最终均为 0 个问题。
- 测试：工作区的 93 个包全部执行，两种方式的覆盖率语句块集合相同，各门禁的覆盖率差异不超过 0.01 个百分点。
- Mermaid：从每种图各取最多 5 张并各生成一个随机破坏的版本，加上空文件、无效类型、错误 front matter 等，共 48 张；与逐张执行 `mmdc` 的结论逐一相同，均为 20 张失败。

失败路径：同时加入未使用的函数、失败的测试和语法错误的图，`make ci` 退出码非零，三处错误都给出文件与行号。npx 回退用 12.0.0 渲染一张正确和一张错误的图，结论正确。

`make ci` 通过。

### 2.4 遗留问题与后续事项

- lint 缓存失效时（首次运行、升级 golangci-lint 或修改基础模块），总耗时由 `lint-go` 决定，约 80 秒以上。
- 一次加载全部模块使 lint 的内存峰值随模块数增长。GitHub Actions 的 lint job 使用相同目标，运行器内存不足时需按模块分组。
- `feat/p2` 合并时会与本次改动冲突：`scripts/check-mermaid.sh` 与 `scripts/check-mermaid-test.sh` 采用本次的版本；`sdk/*` 需要 `-coverpkg=./...`，应从 `MODULE_PKGS` 中分出单独执行；`test-third-party` 加入 `ci` 的并行目标。
