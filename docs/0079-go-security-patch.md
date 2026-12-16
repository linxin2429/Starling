# 0079 修复 P1 全仓依赖扫描发现的可达漏洞

| 项目 | 内容 |
|---|---|
| 编号 | 0079 |
| 日期 | 2026-12-16 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [P0 交接 L-40](0021-p0-completion-handoff.md)、[ADR-0024](adr/0024-go-directive-1-27-3.md) 落地约定 4、[DEP-43、DEP-44](standards/dependency-management.md) |

## 一、计划

### 1.1 背景与目标

P1 收尾已能访问漏洞库。旧版本执行 `make vuln` 在 api 报告四项可达漏洞。[GO-2026-6859](https://pkg.go.dev/vuln/GO-2026-6859) 影响 HTTP，[GO-2026-7038](https://pkg.go.dev/vuln/GO-2026-7038) 影响 JSON，[GO-2026-7051](https://pkg.go.dev/vuln/GO-2026-7051) 和 [GO-2026-7052](https://pkg.go.dev/vuln/GO-2026-7052) 同时涉及标准库与 x/net。仅将验证工具链切至 Go 1.27.5，PKI 仍命中 x/net。按仓库已接受的补丁升级策略消除可达项并复扫。

### 1.2 范围

- 同步所有 Go 版本指令、构建镜像及摘要、当前维护文档。升级受影响的 Go 依赖及必要的传递依赖，复核 CI 同等范围的漏洞、密钥与许可证检查。
- 保留历史改动记录、已接受 ADR 和专门测试旧格式的样例。保持 API、数据库与业务行为不变，不发布镜像。

### 1.3 方案要点

使用 Go 1.27.5，不新增 toolchain 行。升级 `golang.org/x/net` 至 v0.64.0，按模块要求同步 `x/crypto`、`x/sys`、`x/term` 和 `x/text`。保留校验和数据库与按摘要固定的镜像。对 Trivy 和 govulncheck 的实际结果分别核对，禁止通过禁用扫描或忽略漏洞过关。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 所有 Go 模块及 tools 工具 |
| API / proto | 不变 |
| 数据库 / 迁移 | 不变 |
| 事件契约 | 不变 |
| 配置 / 部署 | Go 最低补丁版本及 SDK 使用方要求同步，CI 按 go.work 自动选取，构建镜像固定对应摘要 |

### 1.5 风险与回滚

补丁会使旧编译缓存失效，离线环境需要预置校验过的新工具链和依赖。若出现回归，保留安全修复，按受影响依赖或构建环节单独前滚，禁止重新发布命中已知可达漏洞的二进制。

### 1.6 验证方式

执行 `make tidy`、`make tools`、`make generate`、`make ci` 与 `make security`，核对构建镜像、可执行文件版本与重新生成结果。使用与工作流版本相同的 Trivy 扫描受版本控制的文件。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0079-go-security-patch.md` | 本记录 |
| 修改 | `go.work`、`go.work.sum`、`{api,apps/iotctl,pkg,services/{apigw,device,iam,pki,product},test,tools}/go.{mod,sum}`、`{protocol,sdk/device-go,tools/actionlint}/go.mod` | 统一 Go 补丁版本，更新 x 系列和测试模块的 WebSocket 依赖与校验和 |
| 修改 | `deploy/docker/Dockerfile`、`docs/ops/container-images.md` | 构建阶段镜像及多架构索引摘要 |
| 修改 | `AGENTS.md`、`README.md`、`CONTRIBUTING.md`、`docs/architecture/platform-design.md`、`docs/standards/layering.md`、`docs/design/{iam,apigw,product,device}.md` | 同步当前版本要求和目录样例，保留历史工单、已接受 ADR 及旧版工具链解析测试 |
| 修改 | `Makefile`、`docs/standards/dependency-management.md` | 显式传递实际 GOROOT，增加许可证扫描前置自检 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

- 依赖整理还把 `golang.org/x/sync` 升至 v0.25.0。上述六项 x 依赖的许可证均为 BSD-3-Clause，核对了模块内的 [Go 许可文件](https://go.dev/LICENSE)。x/crypto 升级也覆盖 [GO-2026-5932](https://pkg.go.dev/vuln/GO-2026-5932)。
- 首次全仓复扫在最后的 test 模块发现 [GO-2026-6940](https://pkg.go.dev/vuln/GO-2026-6940)，由 GB28181 验证代码经 SIP 库间接使用。将已有 `github.com/gobwas/ws` 从 v1.3.2 升至 v1.5.0（[MIT](https://github.com/gobwas/ws/blob/v1.5.0/LICENSE)），整理掉旧 pool 的直接 require。没有增加第三方库。
- 旧版许可证检查退出成功，但对 PKI 入口给出了空报告。经 `-trimpath` 编译的 go-licenses v2.0.1 在本机没有获得 GOROOT，标准库路径前缀退化为根目录。对同一二进制显式传 `go env GOROOT` 后识别出 83 条。增加 [google/uuid](https://github.com/google/uuid/blob/v1.6.0/LICENSE) 作为已知样本，检查器输出为空也拒绝通过。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `make tidy`、tools 两个模块的 `GOWORK=off go mod tidy`、`make tools`、13 个模块逐个 `GOWORK=off go mod verify` | 全部通过。重复整理无差异，开发工具使用 Go 1.27.5 |
| `make generate`、`git diff --exit-code`、`make check-generated` | 生成结果一致，103 个错误原因全局唯一 |
| `make build`、`go version -m bin/<入口>`、`IMAGE_TAG=starling-p1-check PUSH=0 make docker` | 6 个发布入口均链接 Go 1.27.5 与 x/net v0.64.0。7 个本地镜像通过非 root、只读文件系统、丢弃 capabilities 运行 version 的校验 |
| tools 执行 `GOWORK=off go test -race -shuffle=on -count=1 ./cmd/... ./internal/...`，test 执行 `go test -race -shuffle=on -count=1 ./spike/gb28181` | 全部通过 |
| `make security`、用空输出的替身执行 `make license-check`、6 个入口执行 `go-licenses report` | 11 个工作区模块均无可达漏洞，gitleaks 通过，11 个模块的实际许可检查通过。空输出替身被拒绝。6 个入口的报告去重为 110 条。工具对汇编文件提示无法继续追踪，需结合镜像与组件清单核对 |
| `git checkout-index --all --prefix=<仓库临时快照>`、`trivy fs --scanners vuln,secret,misconfig --severity HIGH,CRITICAL --ignore-unfixed --exit-code 1` | 与 CI 相同的 0.76.2，漏洞库更新时间 2026-12-16 13:30 UTC。首次下载超过默认 5 分钟，延长下载超时后成功。扫描 13 个 go.mod 与 Dockerfile，相同严重性门槛下无阻断项。密钥扫描仅使用受版本控制的内容 |
| 针对 7 个 `docker image save` 归档逐一 `trivy image --input <文件> --scanners vuln,secret --severity HIGH,CRITICAL --ignore-unfixed --exit-code 1` | 全部通过。每份报告同时检测 Debian 13.7 与 Go 可执行文件，无阻断项。容器未获得 Docker socket |
| `make ci` | 最终版本通过。250 份 Markdown、305 张 Mermaid 图、所有模块的静态检查与竞态单测均通过，本次无业务 Go 语句行变更 |

### 2.4 遗留问题与后续事项

交付前核对第三方清单和镜像随附文件。PKI 发布时用升级后的构建链重新构建并执行完整业务回归。
