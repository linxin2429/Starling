# 依赖管理规范

| 项目 | 内容 |
|---|---|
| 适用范围 | 各模块的 Go 依赖、本地模块之间的依赖、`tools` 模块中的开发工具、非 Go 工具与容器镜像的版本 |
| 依据 | AGENTS.md §3.1、§5、§8；设计文档 §3、§4；[ADR-0002 微服务架构与多模块工作区](../adr/0002-microservices-in-multi-module-workspace.md)、[ADR-0024 全仓 go 指令升级为 1.27.3](../adr/0024-go-directive-1-27-3.md)（取代 ADR-0003） |
| 门禁 | `make tidy`、`make lint-arch`（archcheck）、depguard（`deprecated-and-archived`）、`make vuln`（govulncheck）、`make license-check`（go-licenses）、代码评审 |
| 相关 | [分层规范](layering.md)、[安全规范](security.md)、[Go 编码规范](go-coding.md) |

## 1. 原则

- **DEP-01 必须**：先用标准库；其次从设计文档 §4 已批准的技术栈中选；都不满足时才引入新依赖，并按第 2 节评审。
- **DEP-02 必须**：依赖越靠近底层越要克制：`protocol`、`sdk/device-go` 只允许标准库和极少量轻量库；`api` 只依赖 protobuf、gRPC、grpc-gateway、protovalidate 等契约运行时；`pkg` 的依赖会传递给所有服务，引入前评估影响面。
- **DEP-03 禁止**：引入已归档、长期无人维护、或需要 CGO 的库（所有二进制以 `CGO_ENABLED=0` 构建）。

## 2. 新增依赖评审

```mermaid
flowchart TD
  need["需要新能力"] --> std{"标准库或已批准技术栈<br/>能否满足"}
  std -->|"能"| use["直接使用"]
  std -->|"不能"| lic{"许可证是否允许"}
  lic -->|"AGPL · SSPL · BSL · GPL 等"| reject["拒绝<br/>或改为独立服务形式并写 ADR"]
  lic -->|"允许"| health{"维护状态 · 安全 · CGO · 依赖规模"}
  health -->|"不达标"| alt["寻找替代方案"]
  health -->|"达标"| record["写入改动记录<br/>理由 · 许可证 · 替代方案"]
  record --> adr{"是否影响架构或技术选型"}
  adr -->|"是"| writeadr["另写 ADR"]
  adr -->|"否"| merge["评审通过后引入"]
  writeadr --> merge
```

评审清单（全部满足才能引入）：

| 维度 | 要求 |
|---|---|
| 必要性 | 说明为什么标准库和已有依赖不够；评估自己实现的成本 |
| 许可证 | 在允许列表内（第 3 节）；记录 SPDX 标识 |
| 维护状态 | 仓库未归档；最近 12 个月内有发布或提交；问题与安全修复有响应 |
| 安全 | govulncheck 无可达漏洞；没有构建期执行的外部脚本 |
| 构建 | 纯 Go，不需要 CGO；支持 amd64 与 arm64 |
| 规模 | 引入的传递依赖数量可接受（对比 `go mod graph` 前后差异） |
| API 稳定性 | 优先 v1 及以上版本；v0 版本需要说明风险和隔离方式（只在 data 层或适配层使用） |
| 替代方案 | 至少列出一个备选及未选原因 |

- **DEP-10 必须**：新增第三方依赖时，在改动记录的「方案要点」或「实际改动」中登记：

  | 依赖 | 版本 | 用途 | 许可证 | 维护状态 | 备选方案 | 引入的模块 |
  |---|---|---|---|---|---|---|
  | `github.com/example/lib` | v1.4.2 | …… | Apache-2.0 | 活跃，最近发布 2026-10 | 标准库实现（成本高） | `pkg` |

- **DEP-11 必须**：影响架构或技术选型的依赖（新的存储、消息、协议引擎、运行时框架）另写 ADR。

## 3. 许可证策略

| 类别 | 许可证 | 策略 |
|---|---|---|
| 允许 | MIT、BSD-2-Clause、BSD-3-Clause、Apache-2.0、ISC、Zlib、0BSD、Unlicense、CC0-1.0 | 可直接作为库依赖 |
| 有条件允许 | MPL-2.0 等文件级 copyleft | 只能不加修改地作为库使用；修改其文件须按许可证公开 |
| 禁止作为库依赖 | GPL、LGPL、AGPL、SSPL、BSL（Business Source License）、Commons Clause、无许可证或无法识别的许可证 | 不得链接进二进制；确有需要的组件只能以独立服务形式部署、不修改源码，并写 ADR、登记许可证清单 |

- `make license-check` 显式传入当前工具链的 `GOROOT`，先用已知依赖 `github.com/google/uuid` 校验扫描器确实识别到 BSD-3-Clause，避免裁剪编译路径后误判全部源码为标准库。随后对每个模块执行 `go-licenses check --disallowed_types=forbidden,restricted`：AGPL 等被分类为 forbidden，GPL、LGPL 等被分类为 restricted，命中即失败。SSPL、BSL 这类许可证可能无法被自动识别，评审时必须人工确认。
- 人工登记的许可证：`github.com/dop251/goja` 的 `ftoa` 目录使用朗讯宽松许可（扫描器标识 `LicenseRef-MIT-Lucent`），条件与 MIT 同类，只要求保留声明，准许随 goja 链接进二进制（0123）。其他依赖出现该标识时另行登记。
- 已按此策略做出的选择（供参考）：Redis 改为 RSAL/SSPL 后选用 Valkey（[ADR-0017](../adr/0017-valkey-instead-of-redis.md)）；密钥服务用 OpenBao 而非改为 BSL 的 Vault；对象存储统一走 S3 协议，开发与生产都用自托管的 SeaweedFS（Apache-2.0，[ADR-0013](../adr/0013-s3-compatible-object-storage.md)、[ADR-0037](../adr/0037-self-hosted-object-storage.md)）；TDengine、Grafana、Loki、Tempo 等 AGPL 组件只以独立服务形式使用（[ADR-0005](../adr/0005-tdengine-time-series-storage.md)、[ADR-0011](../adr/0011-observability-standard-stack.md)）。

## 4. 禁用与替代清单

depguard 规则 `deprecated-and-archived`（`.golangci.yml`）对所有文件生效：

| 禁止 | 原因 | 替代 |
|---|---|---|
| `github.com/golang/protobuf` | 已废弃 | `google.golang.org/protobuf` |
| `github.com/pkg/errors` | 已归档 | 标准库 `errors` + `pkg/errorx` |
| `github.com/google/wire` | 2025 年 8 月归档 | 手动依赖注入（[ADR-0009](../adr/0009-manual-dependency-injection.md)） |
| `io/ioutil` | 已废弃 | `io`、`os` |
| `math/rand`（v1） | 全局状态、不适合安全场景 | `math/rand/v2`；安全场景用 `crypto/rand` |
| `github.com/sirupsen/logrus`、`go.uber.org/zap` | 统一日志方案 | `log/slog`（`pkg/log`） |

其他约定（评审把关）：

| 场景 | 使用 | 不使用 |
|---|---|---|
| Valkey / Redis 客户端 | `github.com/redis/go-redis/v9` | `github.com/go-redis/redis`（旧路径）、其他客户端混用 |
| JWT | `github.com/golang-jwt/jwt/v5` | `github.com/dgrijalva/jwt-go`（已废弃） |
| UUID | `github.com/google/uuid`（v7，经 `pkg/idgen`） | 其他 UUID 库 |
| TDengine 驱动 | `github.com/taosdata/driver-go/v3` 的 WebSocket 实现 | 需要 CGO 的原生驱动 |
| 对象存储 | `aws-sdk-go-v2` 的 S3 客户端 | 厂商专有 SDK |
| MQTT 客户端 | `eclipse/paho.golang`（5.0）、`eclipse/paho.mqtt.golang`（3.1.1），按双许可中的 BSD-3-Clause 使用；设备侧只经 `sdk/device-go` 使用 | 在 `services` 或 `apps` 中自行封装另一套重连与重发 |

## 5. 多模块依赖规则

- **DEP-20 必须**：每个模块维护自己的 `go.mod` 与 `go.sum`，一并提交；`go.work` 与 `go.work.sum` 也提交。
- **DEP-21 必须**：本地模块依赖写成 `require <模块> v0.0.0-00010101000000-000000000000`，并用 `replace` 指向相对路径；间接依赖的本地模块同样需要 replace（详见 [分层规范](layering.md)）。archcheck 校验 replace 的存在与路径。
- **DEP-22 必须**：整理依赖只用 `make tidy`：逐模块执行 `GOWORK=off go mod tidy`，再执行 `go work sync`，把工作区统一选定的版本写回各模块，使同一个第三方依赖在各模块中版本一致。
- **DEP-23 禁止**：在仓库根目录执行 `go get` 或 `go mod tidy`（根目录不是模块）；手工编辑 `go.sum`。
- **DEP-24 必须**：添加依赖在目标模块目录中执行，例如 `cd services/device && GOWORK=off go get github.com/example/lib@v1.4.2`，随后执行 `make tidy`。
- **DEP-25 必须**：`replace` 只允许两种用途：指向本地模块的相对路径；指向 `third_party/<名称>` 中的 fork（见第 8 节）。禁止 replace 到绝对路径、个人 fork 或远程分支。

## 6. tools 模块

- **DEP-30 必须**：所有用 Go 编写的开发工具（buf、protoc 插件、goose、mockgen、gofumpt、goimports、golangci-lint、govulncheck、api-linter、gitleaks、lefthook、commitlint、go-licenses、actionlint 等）通过 `tools/go.mod` 的 `tool` 指令固定版本；自研工具放在 `tools/cmd/<名称>`（archcheck、covercheck、diffcover、protoc-gen-go-errors）。
  - 与主模块依赖冲突、无法共用一个 `go.mod` 的工具，放到 `tools/<名称>/` 子模块中单独固定（同样用 `tool` 指令，`go` / `toolchain` 与工作区一致），并登记到 Makefile 的 `ISOLATED_TOOL_DIRS`。目前有两个：actionlint 依赖 `go.yaml.in/yaml/v4` rc.3，与 golangci-lint（gosec）要求的版本不兼容；lefthook 使用 `github.com/gobwas/glob` v0 的接口，与 golangci-lint（depguard、protogetter）要求的 v1 不兼容。
  - 非 Go 编写的工具（如 Rust 实现的 git-cliff、Java 实现的 tla2tools）由 `scripts/install-<名称>.sh` 从官方发布页下载固定版本，并校验写死在脚本中的各平台 SHA-256，安装到 `.cache/tools/bin`，同样由 `make tools` 触发。
- **DEP-31 必须**：工具由 `make tools` 编译到 `.cache/tools/bin`，Makefile 与 lefthook 只调用这里的二进制；禁止要求开发者用 `go install` 全局安装工具。
- **DEP-32 禁止**：把 `tools` 加入 `go.work`（archcheck 会报错）；业务模块依赖 `tools` 模块。原因：工具的大量依赖经 MVS 会抬升业务模块的依赖版本。
- 新增第三方工具的步骤：
  1. `cd tools && GOWORK=off go get -tool <包路径>@<版本>`；
  2. 把包路径加入 Makefile 的 `TOOL_PKGS`（二进制名取路径最后一段，`/vN` 版本后缀不计）；
  3. 执行 `make tools` 验证，并在改动记录中登记版本与用途。

## 7. 版本固定与升级

- **DEP-40 必须**：所有版本精确固定：Go 依赖由 `go.mod` / `go.sum` 固定；`npx` 调用写明版本（`markdownlint-cli2@0.24.0`）；Docker 镜像写明标签（`minlag/mermaid-cli:12.0.1`、`tdengine/tsdb:3.4.3.9`），生产部署清单同时固定镜像摘要；CI 中使用的非 Go 工具（squawk、hadolint、trivy、syft、cosign、Sloth、git-cliff 等）同样固定版本。
- **DEP-41 禁止**：在脚本、文档、部署清单中使用 `latest` 或浮动标签；无理由地依赖伪版本（未发布的提交）。
- **DEP-42 必须**：CI 以只读模式解析依赖（golangci-lint 已配置 `modules-download-mode: readonly`）；`GOSUMDB` 保持开启，禁止关闭校验。国内网络可设置 `GOPROXY=https://goproxy.cn,direct`。
- **DEP-43 必须**：升级节奏：
  - 安全修复：按 [安全规范](security.md) SEC-91 的时限处理；
  - 例行升级：每月检查一次（`go list -m -u all`，逐模块），以独立的改动记录批量升级；
  - 主版本升级、基础设施组件升级（PostgreSQL、TDengine、NATS、Valkey）：单独的改动记录，必要时写 ADR，并在 compose 环境完成回归。
- **DEP-44 必须**：Go 版本升级同时修改 `go.work` 与全部模块（含 tools）的 `go` 指令以及构建镜像 `deploy/docker/Dockerfile`（archcheck 校验一致性），并在改动记录中说明原因（参考 [ADR-0024](../adr/0024-go-directive-1-27-3.md)）。
- **DEP-45 必须**：GitHub Actions 工作流中的第三方 action 一律按完整的 commit SHA 固定，行尾注释对应的版本号（`uses: actions/checkout@<40 位 SHA> # v7.0.1`）；SHA 必须实际查询（`git ls-remote https://github.com/<owner>/<repo> 'refs/tags/<tag>^{}'` 或 `gh api`），附注 tag 取解引用后的提交。action 安装的工具（trivy、syft、cosign 等）同样显式指定版本。
- **DEP-46 必须**：依赖升级 PR 由 Dependabot 每周一生成（`.github/dependabot.yml`）：覆盖全部 Go 模块目录（业务模块与 tools 模块分开分组）、GitHub Actions、Dockerfile 与 compose 镜像；提交信息前缀为 `build(deps)` / `ci(deps)`。tools 模块的工具以 `tool` 指令声明，在 `go.mod` 中全部标记为 `// indirect`，而 Dependabot 默认只升级直接依赖，所以 tools 那一组必须配置 `allow: [{dependency-type: all}]`；本地复合 action（`.github/actions/*`）的目录要单独列入 github-actions 一组。Dependabot PR 同样要通过 CI 全部门禁，并由负责人在该分支上追加改动记录后合并（处理流程见 [Git 工作流](git-workflow.md) 第 5 节）。

## 8. fork 与 vendor

- **DEP-50 必须**：需要修补上游库时（例如 mochi-mqtt 上游停滞时），fork 到 `third_party/<名称>`，保留原许可证与版权声明，在其中的 README 记录基线版本与全部补丁；通过 `replace` 指向该目录，并写改动记录（必要时写 ADR）。fork 与工作区的关系如下（mochi-mqtt 的具体约定见 ADR-0020）：
  - fork 保留上游的 `go.mod`（上游模块路径与 `go` 指令），不加入 `go.work`。AGENTS.md §3.1 的工作区模块规则（模块路径、`go` 版本一致、依赖矩阵）以及逐模块执行的 lint、单元测试与覆盖率门禁都不适用于 fork。
  - go.mod 中 require 了被 fork 库的每个模块，都带同一条指向 `third_party/<名称>` 的 `replace`（DEP-25），使工作区模式与 `GOWORK=off` 下的 tidy 和镜像构建都解析到 fork。archcheck 须校验这些模块都带这条 `replace`。
  - fork 自带的测试与 fuzz 测试须由 `make test-third-party` 以 `-race` 运行，该目标纳入 `make ci` 与 CI 的 test 作业。
  - 上述 archcheck 校验与 `make test-third-party` 在 P2 建立 mochi fork 时随 fork 一并实现（ADR-0020 落地约定 6）。
- **DEP-51 推荐**：修补同时尝试回馈上游；上游合并后移除 fork。
- **DEP-52 禁止**：提交 `vendor/` 目录。

## 9. 移除依赖

- 删除代码引用后执行 `make tidy`，确认 `go.mod`、`go.sum` 中不再出现；同步从改动记录和许可证清单中移除。

## 10. 评审检查要点

- [ ] 新依赖有改动记录登记（用途、许可证、维护状态、备选方案）
- [ ] 许可证在允许列表内；没有引入需要 CGO 的库
- [ ] 依赖加在正确的模块中，`protocol`、`sdk`、`api` 没有引入重型依赖
- [ ] 执行过 `make tidy`、`make lint-arch`、`make vuln`、`make license-check`
- [ ] 本地模块依赖有正确的 replace；没有 replace 到绝对路径或个人 fork
- [ ] 工具类依赖只在 `tools` 模块中，并已加入 `TOOL_PKGS`（或 `ISOLATED_TOOL_DIRS`）
