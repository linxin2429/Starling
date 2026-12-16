# 0087 接入 P1 全栈回归与 CI 验证入口

| 项目 | 内容 |
|---|---|
| 编号 | 0087 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [L-26](0021-p0-completion-handoff.md)、[平台设计 §10–11](architecture/platform-design.md)、[0081](0081-pki-deploy-observability-e2e.md) |

## 一、计划

### 1.1 背景与目标

让现有 Compose 环境的业务 e2e、冒烟与观测校验可在仓库 CI 中重复执行，覆盖 P1 关键路径。

### 1.2 范围

提交仓库内的全栈 CI 定义、必要的检查与使用文档。仅做本地验证，不触发外部工作流、不发布、不推送、不操作已有栈。

### 1.3 方案要点

按仓库约定提供隔离的 CI 入口，使用受限权限和已锁定的工具版本。检查冷启动、幂等种子、smoke、e2e 和观测，避免失败输出凭据或上传未脱敏日志。无论结果如何，只清理该次 CI 自建资源。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | test、CI |
| API / proto | 无 |
| 数据库 / 迁移 | 仅 CI 独立数据卷 |
| 事件契约 | 无 |
| 配置 / 部署 | GitHub Actions 与验证说明 |

### 1.5 风险与回滚

工作流定义可独立回退。隔离项目名和构建标签，禁止碰触共享卷或向外发送敏感诊断。

### 1.6 验证方式

通过 actionlint、静态安全检查与 make ci。相同入口在本地最终 P1 独立 Compose 栈执行一次，远端运行由所有者推送后进行。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `.github/workflows/p1-e2e.yml` | UTC 18:17 与手动入口，固定 action 版本、只读权限、分支并发控制与独立回收步骤 |
| 新增 | `scripts/ci-e2e.sh` | 项目隔离、镜像预拉取、两轮种子、冒烟、观测、全量 e2e 和受限输出 |
| 新增 | `scripts/check-e2e-results.sh`、`scripts/ci-e2e-test.sh` | 清单与实际结果核对，以及资源归属、失败回收、跳过与输出防泄露自测 |
| 新增 | `docs/ops/p1-e2e.md`、`docs/0087-p1-e2e-workflow.md` | 触发、复现、排查和本记录 |
| 修改 | `Makefile`、`CONTRIBUTING.md`、`docs/standards/testing.md` | 接入验收和清理目标，登记全栈 CI 与现有 jq 工具在脚本自测中的用途 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

在检查退出码之外加入用例清单核对。缺连接参数时，业务和安全测试会调用 `t.Skipf`，实测即使全数跳过也会返回两包通过。CI 因此按包核对本次提交的顶层用例，并拒绝任何跳过。使用全栈已有的 jq，未新增第三方依赖。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `make lint-ci test-scripts` | actionlint 通过。17 项记录检查与 19 项全栈脚本自测通过，包括第二轮种子失败、镜像预拉取失败、启动中断、清理失败、跨尝试隔离、日志防泄露、子用例跳过和包级结果缺失 |
| `bash -n` 及 `koalaman/shellcheck:v0.11.0` 对三个脚本逐个检查 | 语法与 ShellCheck 通过 |
| 独立临时清单执行 `docker compose --profile '*' config --format json`、`pull --dry-run --ignore-buildable` | 项目名与应用镜像标签一致。当前基线预拉取 16 个第三方镜像，跳过 6 个业务镜像和 3 个本地构建镜像 |
| 清空连接参数后在 `test` 执行 `go test -race -count=1 -tags e2e -json -p 1 -timeout 15m ./e2e/...`，与同参数 `-list ^Test` 清单核对 | 两包的 6 个顶层用例全部跳过，检查器按预期拒绝。合成完整通过事件后通过，未访问在线服务 |
| 临时仓库中执行 `make ci-e2e` 与 `make ci-e2e-clean`，运行真实 `make env` 和 Compose 配置解析，在 Docker 命令替身中模拟构建中断与回收 | 核对 14 个卷及业务镜像标签归属，构建失败后隐藏原始输出、清除临时密钥和状态目录。逐项删除、复制、跳过和追加失败记录的 32 组输入全部被拦截 |
| `actionlint -shellcheck`、Trivy 0.76.2 离线 `fs --scanners secret` 及工作流字段检查 | 均通过。仅夜间与手动触发，两个 action 的 SHA 与仓库现有 CI 一致，未配置上传或写权限 |
| `make ci`、`git diff --cached --check` | 通过。253 份 Markdown 和 305 张 Mermaid 图通过，竞态测试及 36 项脚本自测通过，pkg 96.46%、protocol 98.89%。无 Go 变更语句，变更行门禁自动跳过。gitleaks 无发现 |

合入主干后再次执行 `make ci`，282 份 Markdown、307 个 Mermaid 图及所有门禁通过。在本机隔离项目运行 `make up UP_TIMEOUT=600`、两轮 `make seed`、`make smoke` 与 `make verify-obs`，21 项冒烟和 15 项关联全部通过。按照工作流的参数枚举并运行 `make e2e`，`scripts/check-e2e-results.sh` 核对 2 个包、7 个顶层用例，含子用例共 76 项通过，无跳过。未执行托管环境专用的清理与远端工作流。

### 2.4 遗留问题与后续事项

本次在本地校验工作流定义和脚本，未触发远程任务、变更仓库设置、推送或操作已有全栈。合并 P1 各分支后的独立全栈实测由阶段总验收记录。托管运行器的首次冷启动耗时与磁盘峰值需在所有者启用工作流后确认。
