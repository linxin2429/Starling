# 0074 将 Starling 平台架构快照纳入版本管理

| 项目 | 内容 |
|---|---|
| 编号 | 0074 |
| 日期 | 2026-12-14 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [平台设计](architecture/platform-design.md)、[架构快照](../.archify/architecture-starling-platform-20261211-200155/starling-platform.html)，快照对应提交 `a36e38f` |

## 一、计划

### 1.1 背景与目标

将已有的 Starling 架构图、源数据和历次检查记录作为一次独立提交保存在本地 `main`，便于回看生成时的平台架构和验证依据。

### 1.2 范围

- 纳入 `.archify/architecture-starling-platform-20261211-200155/` 下的全部 13 个文件及本记录。
- 保留现有文件内容和目录结构。此次不重新生成架构图，不改动平台设计、服务实现或构建流程。

### 1.3 方案要点

核对 `candidate.json` 标注的仓库版本，使用交付回执和最后一轮检查记录验证源数据与 HTML 的摘要。保留各轮记录，区分早期检查结果与最终交付结果。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无，快照仅供查阅 |

### 1.5 风险与回滚

快照只反映 `a36e38f` 时的架构，后续实现以对应版本的代码和设计文档为准。检查记录包含生成环境的绝对路径，在其他机器上查阅时可从本记录的相对链接打开 HTML。需要回滚时可撤销本次独立提交。

### 1.6 验证方式

解析全部 JSON，核对源数据与 HTML 的 SHA-256、交付回执和检查结果。执行 `make ci`，对暂存区执行密钥扫描和改动记录检查，确认提交范围及文件内容。

## 二、实际改动

### 2.1 变更文件

下表中的快照文件均相对于 `.archify/architecture-starling-platform-20261211-200155/`。

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `candidate.json`、`starling-platform.html` | 架构图源数据和可离线打开的交互页面 |
| 新增 | `starling-platform.delivery.json` | 最终交付回执 |
| 新增 | 根目录、`review-2/`、`review-3/` 下各一组 `starling-platform.{browser-check,finalize,finalize-summary}.json` | 三轮检查的浏览器结果、完整报告和摘要，共 9 份 |
| 新增 | `review-chrome-auto/starling-platform.browser-check.json` | 单独运行的浏览器检查结果 |
| 新增 | 仓库根目录下的 `docs/0074-archive-starling-archify.md` | 本记录 |
| 修改 | 无 | |
| 删除 | 无 | |

### 2.2 与计划的偏差

无。保留了生成文件的原始字节，便于用交付回执校验。

### 2.3 验证结果

- `python3` 解析 12 份 JSON，结合 `git show` 核对 `a36e38f` 的 20 个文件、24 处引用的行号范围，全部有效。源数据和 HTML 的字节数与 SHA-256 均与交付回执及 `review-3/` 的报告一致。
- `node <archify>/bin/archify.mjs check <快照目录>/starling-platform.html --require-provenance` 通过。快照根目录的首轮浏览器检查记录为跳过，最终 HTML 对应的 `review-3/` 和 `review-chrome-auto/` 检查记录均为通过。
- `node <archify>/bin/archify.mjs browser-check <快照目录>/starling-platform.html --out-dir <临时目录> --json --require-provenance` 复测通过。首次启动 Chrome 时临时目录过长，改用仓库的 `tmp/` 后，4 种视口均无溢出。
- `git show :<路径>` 核对全部 13 个快照文件，暂存内容与原文件逐字节一致。`git diff --cached --check` 仅报告生成的 HTML 中有 15 行尾随空格，为保持交付回执有效予以保留。
- `./scripts/check-change-record.sh --staged` 通过。`.cache/tools/bin/gitleaks dir .archify --no-banner --redact` 和 `.cache/tools/bin/gitleaks git --staged --no-banner --redact` 均未检出密钥。
- `make ci` 退出码为 0。静态检查、221 个 Markdown 文件、298 张 Mermaid 图、全仓竞态检测单测、17 项脚本自测、覆盖率和密钥扫描均通过。本次未改动 Go 代码，变更行覆盖率无可统计语句。

### 2.4 遗留问题与后续事项

查阅快照时以 `review-3/` 的完整报告为准。快照的基线 `a36e38f` 尚未包含 device 服务实现，当前服务架构可查阅[平台设计](architecture/platform-design.md)。
