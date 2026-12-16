# 0098 稳定本地 Grafana 数据源插件冷启动

| 项目 | 内容 |
|---|---|
| 编号 | 0098 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [P1 全栈验收](0087-p1-e2e-workflow.md)、[本地环境](ops/local-environment.md)、[可观测性规范](standards/observability.md) |

## 一、计划

### 1.1 背景与目标

隔离栈冷启动期间 Grafana 的 Prometheus 插件被后台更新短暂卸载，数据源健康检查返回 404。目标是让固定版本的本地 Grafana 在无外网时启动所需数据源，避免更新和验收并发产生偶发失败，同时保留持续异常的失败信号。

### 1.2 范围

检查本地 Compose 的 Grafana 镜像、插件来源和配置，按验证结果收敛启动行为，补齐验收脚本、回归测试与运维说明。保留数据卷、签名校验和现有验收项目。生产部署、业务协议和服务代码不在本次范围内。

### 1.3 方案要点

用断网的一次性实例核实镜像内的 Prometheus、Loki、Tempo 插件，区分空数据目录与已有插件目录。优先通过本地配置避免后台更新竞争，必要时复用已有的有界重试。持续缺少插件、健康检查失败等仍须阻断验收，输出不含凭据。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 本地 Grafana 与观测验收 |
| API / proto | 无 |
| 数据库 / 迁移 | 无业务数据库变更 |
| 事件契约 | 无 |
| 配置 / 部署 | 本地 Compose 与验收脚本 |

### 1.5 风险与回滚

启动策略变化可能影响插件升级和已有数据目录。核验旧目录保留情况并记录更新办法。必要时恢复原配置和脚本后重建 Grafana 容器，保留卷。

### 1.6 验证方式

以独立、断网、临时 Docker 容器验证所选镜像和插件策略。运行脚本正反例与 `make ci BASE=ea6f51f`。既有 Compose 项目和卷保持原状，全栈验收由 P1 交接统一执行。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0098-grafana-plugin-startup.md` | 记录故障、配置对照与验证边界 |
| 新增 | `scripts/verify-observability-test.sh` | 以 curl 替身覆盖恢复和持续故障，随 `make test-scripts` 执行 |
| 修改 | `deploy/compose/docker-compose.yaml` | 在本地 Grafana 关闭启动预装，保留签名检查 |
| 修改 | `scripts/verify-observability.sh` | 数据源就绪复用 `eventually`，同时核验 HTTP、响应结构与健康状态，仅报告 UID 与 HTTP 结果 |
| 修改 | `docs/ops/local-environment.md` | 说明更新职责、重试与数据源排查 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

范围与计划一致。只设 `GF_PLUGINS_PREINSTALL_AUTO_UPDATE=false` 虽可避免三个数据源的版本查询，后台仍会尝试安装五个推荐应用。选择单独设置 [`GF_PLUGINS_PREINSTALL_DISABLED=true`](https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/#preinstall_disabled)，以镜像自带的签名插件提供全栈验收所需的数据源。保留现有卷，不指定任何插件版本。

### 2.3 验证结果

| 命令与场景 | 结果 |
|---|---|
| `docker run --rm --network none --pull never` 检查 `grafana/grafana:13.2.5` | 镜像摘要 `sha256:9f7aa1e1e3246aade5792d35a738049f7f32f89cd51d1956cf426a4e86268a84`。`/usr/share/grafana/data/plugins-bundled` 包含 Prometheus 13.2.4、Loki 13.2.2、Tempo 13.3.0 |
| 同一镜像断网启动，挂载仓库只读 provisioning 与看板，对比默认、仅关闭自动更新、仅关闭预装、两者同时关闭 | 默认启动会查询三个数据源的远程版本。单独关闭预装后，空数据目录和预放三份同版本签名插件的目录均未出现后台预装日志。`/api/admin/settings` 确认选项生效，`/api/plugins` 显示三者已启用且签名均为 `valid`。健康请求已到达各插件，断网无法连接对应上游，按预期返回错误 |
| 同一断网容器在独立临时文件系统内依次启动、停止、保留 Grafana 数据库并加入镜像中的签名插件后再次启动 | 两次插件版本、签名与启用状态一致。`sha256sum` 与 `cmp` 确认已有插件目录文件未被改写 |
| `docker compose --profile observability config --format json`（独立项目，读取 `.env.example`）与 `jq` 断言 | 已渲染禁用预装的单项配置，未放行无签名插件 |
| `bash -n` 检查两个脚本，`./scripts/verify-observability-test.sh` | 首轮 404 后完整重试三项并恢复。持续 404、连接超时、HTTP 200 但健康状态异常、空响应均退出 1，日志包含数据源及 HTTP 结果，未包含模拟凭据 |
| `make ci BASE=ea6f51f` | 通过。静态检查、308 幅 Mermaid 图、改动记录编号、竞态测试、脚本自测、模块覆盖率与密钥扫描通过。无可统计的 Go 变更语句 |
| `python3` 回环 HTTP 服务配合真实 `curl` 调用脚本中的 `check_datasource_health` | 共 9 种响应、27 次请求。仅单份健康 JSON 和 HTTP 200 同时满足时通过。异常状态、无效或多份 JSON、空正文、204、301、404、500 均失败，标准输出和错误输出均未出现模拟凭据 |
| 主干 `make ci` 与 Trivy 0.76.2 | 308 个 Mermaid 图、竞态单测、脚本自测与覆盖率门禁通过，密钥扫描通过。按 CI 的高危、严重级别和 `--ignore-unfixed` 条件扫描暂存区文件的依赖、配置与密钥，以及 7 个本地应用镜像的漏洞和密钥，均无阻断项 |
| 隔离空卷 `make up UP_TIMEOUT=600`，两次 `make seed`，`make smoke`、`make verify-obs`、`make e2e` 与清单核对 | 22 个常驻容器健康，8 个初始化任务成功。首次执行即通过 21 项冒烟和 15 项观测检查。2 个包、7 个顶层用例，计入子测试 81 项全过，无跳过。插件版本与镜像随附版本相同，3 个数据源均返回 HTTP 200 和 `OK`，签名均为 `valid` |
| 隔离栈保留卷，连续两次 `docker compose up --no-deps --force-recreate -d --wait grafana` | 每次就绪后立即核对三项数据源，插件版本、启用状态和签名保持不变。两次 `make verify-obs` 各通过 15 项。三次启动日志均未发现后台安装或插件未注册记录。五个应用收到 SIGTERM 后均以 0 退出，已回收隔离项目及其卷和镜像标签 |
| 主干 `make test-integration`、`make cover-diff BASE=744317b` 与 `make cover-diff BASE=9cce1e0` | 通过 CI 后按模块分三组并行执行，11 个模块、96 个包通过，11 份覆盖文件齐全。T8 以来变更行覆盖率为 89.46%（2996/3349），整个 P1 为 93.83%（34570/36844） |
| 原开发环境 `make up UP_TIMEOUT=600`、`sha256sum`、`cmp` 与 Grafana API | 14 个卷保留，更新前后本地配置与密钥目录的校验值一致。Grafana 启动预装已关闭。实际加载 Prometheus 13.3.2、Loki 13.2.6、Tempo 13.5.1，签名均为 `valid`，插件文件与更新前一致。三项健康检查均返回 HTTP 200 和 `OK`，未发现后台安装或插件未注册日志。Prometheus、Alertmanager 通过 SIGHUP 重载，容器与启动时间未变 |

原开发栈重复执行两次 `make seed` 后，`make smoke` 的 21 项、`make verify-obs` 的 15 项、`make e2e` 的 81 项全部通过。`scripts/check-e2e-results.sh` 核对两个包和 7 个顶层用例，无跳过。22 个常驻容器健康，8 个初始化任务成功。

两套环境分别在五个服务中各抽查 3 个指标样本，均能按同一追踪 ID 查询到 Tempo 追踪与 Loki 日志。每套均核对 6 个看板的 282 条查询、114 条告警、96 份手册中的 282 条查询及 14 个 SLO。查询均可执行，无对应流量时允许结果为空。

### 2.4 遗留问题与后续事项

首次并发实验中，20 秒就绪窗口内 Grafana 尚在迁移数据库。改用各自的临时内存文件系统并延长实验探测窗口后完成上述对照。断网测试只核实已随镜像分发的签名插件及同版本副本，不覆盖任意第三方扩展，亦未连接真实上游。[0093](0093-p1-completion-handoff.md) 记录了首次冷启动期间的 404。本次按[全栈手册](ops/p1-e2e.md)补验空卷和已有开发栈，数据库兼容性与升级结果见 [0097](0097-p1-schema-compatibility-acceptance.md)。环境维护者负责跟踪安全公告，随修复和镜像升级复核实际加载的版本、签名与数据源可用性。
