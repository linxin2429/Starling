# 0323 升级开发工具并隔离 lefthook

| 项目 | 内容 |
|---|---|
| 编号 | 0323 |
| 日期 | 2026-12-29 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | Dependabot #25、#11、#10，[依赖管理规范](standards/dependency-management.md) DEP-30、DEP-46，[API 规范](standards/api-design.md) |

## 一、计划

### 1.1 背景与目标

Dependabot #25 一次升级 `tools` 与 `tools/actionlint` 的 146 个模块，工具编译失败，lint、test 和 security 三个作业随之失败。目标是采用能够共同工作的版本，并避免机器人每周重复提出无法采用的升级。

### 1.2 范围

- 做：工具版本、lefthook 的模块隔离、新版插件的生成代码、新版 linter 报告的问题、Dependabot 配置。
- 不做：业务模块的依赖（见 0324）。

### 1.3 方案要点

- `golangci-lint` 2.16 经 depguard 和 protogetter 要求 `gobwas/glob` v1，`lefthook` 2.3.3 使用 v0 的 `glob.Glob`。v1 删除了该类型，两者不能共用一个 `go.mod`。按 DEP-30 把 lefthook 放到 `tools/lefthook`，做法与 actionlint 相同。
- `buf` 1.75.0 起依赖未发布的 `protobuf`，1.76.0 要求 v1.37.0-rc.1。`protoc-gen-go` 与它同模块，会使生成代码出自预发布版。保持 `buf` 1.74.0、`protobuf` 1.36.12 以及 `buf` 使用的 `go.lsp.dev` 旧版本。
- `tablewriter` 1.x（#10）删除了 `api-linter` 2.4.1 使用的接口，上游没有适配版本，不采用。`ini.v1`（#11）不再被任何工具依赖，由 #25 移除。
- 以上暂不采用的升级写入 `.github/dependabot.yml` 的 `ignore`，注明原因和删除条件。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无实现改动 |
| API / proto | REST 请求体在完整的 JSON 之后还有非空白内容时返回 400，此前忽略多余内容 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 开发工具与 Dependabot 配置 |

### 1.5 风险与回滚

请求体校验由 `protoc-gen-grpc-gateway` 2.35.0 的生成代码引入。发送合法 JSON 的客户端不受影响，拼接多个 JSON 值的客户端会从静默丢弃变为收到错误。撤回本提交即可恢复。

### 1.6 验证方式

编译全部工具，用新版 linter 检查全部模块，重新生成代码后核对差异，执行 `make security` 与完整 `make ci`。合并前以 PR 的 GitHub CI 覆盖全部集成测试。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `tools/go.mod`、`tools/go.sum`、`tools/actionlint/` | golangci-lint 2.15.0 → 2.16.0、commitlint 0.12.0 → 0.13.0、goose 3.29.0 → 3.30.2、grpc-gateway 插件 2.33.0 → 2.35.0、govulncheck 1.9.0 → 1.11.0、x/tools 0.52.0 → 0.54.0 及其间接依赖 |
| 新增 | `tools/lefthook/` | lefthook 2.2.2 → 2.3.3，独立模块 |
| 修改 | `Makefile`、`scripts/ci-test.sh` | 登记隔离的工具目录 |
| 修改 | `.github/dependabot.yml` | 增加 `tools/lefthook`，忽略暂时无法采用的四项升级 |
| 修改 | `.github/workflows/ci.yml` | 文档检查在 PR 上以 `origin/<目标分支>` 为基线 |
| 修改 | `api/gen/go/**/*.pb.gw.go` | 由新版插件生成 |
| 修改 | `pkg/httpx/gateway_test.go` | 新增 `TestGatewayBodyTrailingData` |
| 修改 | `sdk/device-go/client.go` | 删除新版 gosec 不再需要的 `nolint`，保留原因注释 |
| 修改 | `test/spike/gb28181/zlm.go` | 拼接 URL 路径前转义各段（gosec G125） |
| 修改 | `CHANGELOG.md`、`CONTRIBUTING.md`、`docs/standards/dependency-management.md`、`docs/standards/api-design.md` | 同步隔离的工具与请求体规则 |

### 2.2 与计划的偏差

首次推送后 GitHub CI 有两个作业失败，均已修复：

- `docs`：文档检查以 `pull_request.base.sha` 为基线，它停在 PR 创建时的提交，而检出的是与当前 `main` 的合并结果，`main` 后来的设计文档被当成本 PR 的改动。改用 `origin/<目标分支>`，与同一作业的其他步骤一致。
- `security`：`tools/lefthook` 独立后按 lefthook 自身的要求选到 `golang.org/x/net` 0.61.0，含两个高危漏洞（CVE-2026-78661、CVE-2026-97044），升到 0.64.0。

### 2.3 验证结果

- 新版 `golangci-lint` 首次检查报告 3 处问题，修复后全部模块为 0。
- `TestGatewayBodyTrailingData` 在重新生成代码之前失败（返回 200 且请求到达服务），生成之后通过。
- 生成代码的差异只有 `*.pb.gw.go` 的请求体校验，`protoc-gen-go` 与 OpenAPI 文档的输出不变。
- 由未参与实现的代理独立审查。按意见删除了没有作用的 `protobuf` 忽略规则，补上 `go.lsp.dev/*`。
- 文档检查以旧基线 `b56ff2a5` 运行时，报告与 GitHub CI 相同的两处错误，以 `origin/main` 运行时通过。
- 本机无法下载 trivy 的漏洞库，`x/net` 的修复由 GitHub CI 的 `security` 作业验证。
- `make security` 与完整 `make ci` 通过。

### 2.4 遗留问题与后续事项

- `protobuf` 1.37.0 正式发布后，删除 `ignore` 中的 `buf` 与 `go.lsp.dev/*` 条目并升级。
- 上游适配后，删除 `tablewriter` 与 `glob` 条目，并评估 lefthook 能否并回 `tools`。
