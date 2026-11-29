# 0036 项目命名为 Starling，模块路径迁移并推送 GitHub

| 项目 | 内容 |
|---|---|
| 编号 | 0036 |
| 日期 | 2026-11-30 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | ADR-0030（部分取代 ADR-0002 的模块路径约定）；0035 预留给 iam T7（[iam 设计](design/iam.md) §19），本记录顺延使用 0036 |

## 一、计划

### 1.1 背景与目标

仓库所有者将项目命名为 **Starling**（椋鸟），并建立了 GitHub 仓库 `https://github.com/linxin2429/Starling`。原模块路径 `github.com/dengxinlin/iot-platform/<目录>` 不对应任何远端仓库。目标：模块路径与产品名迁移到新名字，并把本地 `main` 推送到该仓库。

### 1.2 范围

- 做：
  - 全部模块的模块路径改为 `github.com/linxin2429/Starling/<目录>`，包括 import、`go.mod`、proto `go_package`、`buf.gen.yaml`、golangci-lint、archcheck、Makefile、Dockerfile；
  - 产品名与小写标识 `starling`：README、AGENTS.md、compose 项目名与本地镜像名、镜像仓库前缀、发布产物、Grafana provider、令牌默认 `iss`、egress User-Agent、Helm Chart 名（文档）、CODEOWNERS、OCI 标签；
  - 写 ADR-0030；
  - 添加远端 `origin` 并推送 `main`。
- 不做：
  - 领域前缀 `iot`（proto 包、权限码、`IOT_` 环境变量、`iotctl`、NATS subject、TDengine 库名、令牌 `aud`、Grafana 看板标题与 UID）；
  - 历史改动记录与已接受 ADR 正文中的旧路径（历史保留）；
  - 本机仓库目录名 `iot-platform`。

### 1.3 方案要点

- 模块路径是纯字符串替换：经仓库所有者同意，对精确字符串 `github.com/dengxinlin/iot-platform` 批量替换（排除 `docs/NNNN-*.md` 与 `docs/adr/` 下的已接受 ADR），再逐行比对差异只含该路径；生成代码以 `make generate` 复核无漂移。
- 其余改名逐处手工编辑。
- 大小写与 GitHub 仓库名一致（`Starling`），理由见 ADR-0030。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无行为变化；用户令牌与内部主体令牌的默认 `iss` 由 `iot-platform` 改为 `starling` |
| API / proto | `go_package` 路径变化，proto 包名与线上契约不变 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | compose 项目名 `starling`；镜像前缀 `starling/*`、`starling-local/*`；发布产物 `starling_*` |

### 1.5 风险与回滚

- 本地已有 compose 卷、网络与镜像以 `iot-platform` 为前缀，改名后 `make up` 新建空环境；已存在的 `deploy/compose/.env` 仍写着旧项目名，需要删除后由 `make env` 重新生成，或手动修改。
- 改名前签发的令牌因 `iss` 变化而失效（仅本地）。
- 回滚：`git revert` 本次提交。推送是对外发布，无法撤回已公开的内容；推送前用 gitleaks 扫描全部历史。

### 1.6 验证方式

- `make generate` 后 `git diff --exit-code api/gen`；
- `make ci`；
- 推送前 `gitleaks git` 扫描全部历史；推送后 `git ls-remote` 核对。

## 二、实际改动

### 2.1 变更文件

共 570 个文件。

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/adr/0030-project-name-starling.md` | ADR-0030 |
| 新增 | `docs/0036-rename-to-starling.md` | 本记录 |
| 修改 | `**/go.mod`（含 `tools`、`tools/actionlint`）、`**/*.go`（`services/iam` 277、`pkg` 157、`test` 42、`apps/iotctl` 29、`tools` 10 个文件等） | 模块路径与 import 替换；`make tidy` 按新路径重排 require |
| 修改 | `api/buf.gen.yaml`、`api/gen/**` | buf managed mode 的 `go_package` 前缀；生成代码由 `make generate` 重新生成（proto 源文件不含该路径，未改动） |
| 修改 | `.golangci.yml`、`Makefile`、`deploy/docker/Dockerfile` | goimports 本地前缀、depguard 规则、`MODULE_ROOT` 与 `-X` 路径；OCI 标签（description、source、url、vendor）；`docker-demo` 默认标签 `starling` |
| 修改 | `pkg/authn/{user,principal}.go` 及测试 | 默认 `iss` 改为 `starling` |
| 修改 | `pkg/egress/client.go`、`pkg/conf/secret.go` | User-Agent `starling-egress/1`；弱口令清单增加 `starling` |
| 修改 | `deploy/compose/docker-compose.yaml`、`deploy/compose/.env.example`、`scripts/docker-build.sh`、`deploy/observability/grafana/provisioning/dashboards/dashboards.yaml`、`test/spike/gb28181/compose/compose.yaml` | compose 项目名、本地镜像 `starling-local/*`、镜像前缀 `starling`、Grafana provider 名 |
| 修改 | `.github/workflows/release.yml`、`.github/CODEOWNERS`、`.github/ISSUE_TEMPLATE/config.yml` | 发布产物前缀 `starling_`；代码负责人 `linxin2429`；链接指向新仓库 |
| 修改 | `README.md`、`AGENTS.md`、`CONTRIBUTING.md`、`docs/architecture/platform-design.md`、`docs/design/iam.md`、`docs/standards/*`、`docs/ops/{container-images,iotctl,local-environment}.md`、`docs/adr/README.md` | 产品名、模块路径、镜像名、Helm Chart 名、`iss`；ADR 索引登记 0030，下一个可用编号 0031 |

### 2.2 与计划的偏差

- Grafana 看板文件夹保留「IoT 平台」，只改 provider 名：看板标题统一为「IoT 平台 / …」，运行手册按标题引用，文件夹名与之保持一致。
- `make ci` 首次运行时 `lint-tidy` 失败：新路径的字母序变化使 go.mod 的 require 顺序需要重排，执行 `make tidy` 后通过。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| 替换前后逐行比对（旧、新路径都归一后排序对比） | 除替换路径外无其他差异 |
| `make tools && make generate` | 通过；生成代码已按新 `go_package` 重新生成 |
| `make ci` | 通过：golangci-lint 0 issues、buf、archcheck、actionlint、lint-tidy、docs-lint（171 个 Mermaid 图）、`-race` 单测、覆盖率 pkg 96.26% / iam biz 98.26% / 变更行 100%、gitleaks |
| `gitleaks git . --redact`（全部 34 个提交） | no leaks found；历史中没有 `.env`、私钥文件或大体积二进制 |

未运行 `make test-integration`：本次只改标识，不改数据层逻辑，`make ci` 已合并最近一次集成测试的覆盖率。

### 2.4 遗留问题与后续事项

- 本机已有的 `deploy/compose/.env` 仍是 `COMPOSE_PROJECT_NAME=iot-platform`，需要删除后重新执行 `make env`，或手动改为 `starling`；旧的 `iot-platform_*` 卷与 `iot-platform*` 镜像需要手动清理（`docker compose -p iot-platform down -v`）。
- 本机仓库目录名仍是 `iot-platform`，不影响构建。
