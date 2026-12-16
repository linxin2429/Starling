# 0086 补足 iotctl 的 TDengine 业务账号初始化

| 项目 | 内容 |
|---|---|
| 编号 | 0086 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [L-22](0021-p0-completion-handoff.md)、[TD-52、TD-53](standards/database-tdengine.md)、ADR-0019 |

## 一、计划

### 1.1 背景与目标

用可重复执行的 iotctl 运维入口准备 iot_writer、iot_reader，补足 P1 本地引导到 P2 数据服务使用前的账号初始化和核查。

### 1.2 范围

只管理 TD-52 已定义的业务账号。保留本地 infra 可独立启动的能力。不引入 data 服务 DDL 或企业版授权。

### 1.3 方案要点

保持账号名单固定，凭据来自专用 Secret 文件，核验口令和连接安全边界、错误脱敏、重复执行安全性。社区版凭据分离的限制在文档中明确说明。

- 在 `iotctl tdengine accounts` 提供只读核查与缺失账号补建。复用 `tdengine` 管理连接，新增 `td_accounts` 专属配置。现有建库、种子与本地 infra 流程保持独立。
- 经 `pkg/tdx` 的受限账号方法读取系统目录，只允许 root 创建两个固定的 `SYSINFO 0` 业务账号。沿用 WebSocket 驱动，避免通用 SQL 或口令参数入口。
- 执行写入前核对全部口令与已有账号状态。新旧账号均使用各自的 Secret 建立独立连接，已有账号或并发创建时也需验证，禁止重置、删除或授权。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iotctl、pkg/tdx |
| API / proto | 无业务接口变化 |
| 数据库 / 迁移 | TDengine 业务身份，无超级表变更 |
| 事件契约 | 无 |
| 配置 / 部署 | 运维说明和命令配置 |

### 1.5 风险与回滚

默认不重置已存在的业务口令，禁止清库和删除账号。失败核查账号现状和 Secret 后重试。

### 1.6 验证方式

单元测试覆盖异常输入、敏感值与幂等行为。实际 TDengine testcontainers 验证两类账号连接及重复引导，执行 make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0086-iotctl-tdengine-accounts.md` | 本记录 |
| 新增 | `pkg/tdx/accounts.go`、`pkg/tdx/accounts_test.go` | 固定账号、口令字符与长度校验、系统目录核查、安全建账号和错误脱敏 |
| 新增 | `apps/iotctl/internal/tdinit/accounts.go`、`apps/iotctl/internal/tdinit/accounts_test.go` | 核查配置、登录、补建与并发冲突处理 |
| 新增 | `apps/iotctl/internal/cli/tdengine_accounts.go`、`apps/iotctl/internal/cli/tdengine_accounts_test.go`、`apps/iotctl/internal/cli/tdengine_accounts_integration_test.go` | 账号命令、Secret 文件来源与真实容器验证 |
| 新增 | `docs/ops/tdengine-accounts.md` | 运行要求、凭据、核查和故障处置说明 |
| 修改 | `apps/iotctl/internal/cli/tdengine.go`、`apps/iotctl/internal/cli/cli_test.go`、`apps/iotctl/internal/tdinit/tdinit.go` | 注册命令，区分建库和账号管理接口 |
| 修改 | `apps/iotctl/internal/config/config.go`、`docs/ops/iotctl.md` | 接入 `td_accounts` 专属配置及命令索引 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按 TD-03 和 `pkg/tdx.Client.DB` 的只读约定，在 `pkg/tdx` 内新增受限的账号管理操作。沿用现有 WebSocket 驱动和 0082 的 `StrictSecrets` 与开发密钥拒绝清单，未新增依赖。TDengine 3.4.3.9 实测口令长度 8 至 255 字节，故账号命令接受比本地 Compose 示例说明更长的口令。服务网格已提供 mTLS 的部署可显式声明 `td_accounts.mesh_mtls`，不用另设 WSS 终止端点。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `go test -race -count=1 -shuffle=on -coverprofile=tmp/td.out ./pkg/tdx ./apps/iotctl/internal/{tdinit,cli,config}` | 通过。tdx 93.6%，tdinit 和 config 各 100%，cli 92.5%。预发布和生产校验指纹、传输条件及口令来源，异常不写入，错误脱敏 |
| `go test -count=1 -race -tags integration -run '^TestTDAccountsRealTDengine$' ./apps/iotctl/internal/cli` | 通过。全新 TDengine 3.4.3.9 实例首次核查失败，初始化后两账号独立登录，`CURRENT_USER()` 与预期一致。并发重复创建不覆盖，错密失败后原口令验证通过 |
| `cd apps/iotctl && go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile=../../.cache/cover-integration/apps_iotctl.out ./internal/cli ./internal/tdinit` | 通过。验证 8 和 255 字节口令的建号及登录，覆盖业务口令允许的特殊字符。已有建库计划及 iotctl 的其他集成用例正常 |
| `make iotctl`、`bin/iotctl tdengine accounts --dry-run`、`bin/iotctl tdengine accounts --check` | 纯 Go 构建成功。离线预览仅输出固定账号与策略，未挂载凭据的核查命令返回非零 |
| `go run -tags integration ./tmp/check_td_binary.go` | 临时验证程序在全新 testcontainer 中先用现有 `deploy/tdengine/init-users.sh` 建账号，再运行编译出的 `iotctl tdengine accounts`，前后分别执行 `--check`。三次核验均成功，既有口令未变。容器和临时文件已清理 |
| `cd apps/iotctl && GOWORK=off go test -race -shuffle=on -count=3 ./internal/{cli,config,tdinit}` | 通过。关闭工作区后各包独立构建，三轮竞态测试均通过 |
| `make ci`、`make cover-diff BASE=a328721` | 通过。全仓 lint、255 份 Markdown、305 张 Mermaid 图、竞态测试和脚本自测均通过。pkg 96.53%，protocol 98.89%，相对 main 的累计变更行 93.05%（含 0082），仅本项 100%（205/205）。gitleaks 未发现泄漏 |

合入主干时按模块分三组运行 `make test-integration`，11 个模块全部通过，`make ci` 再次通过，变更行覆盖率 100%（205/205）。用 `CGO_ENABLED=0 go build` 构建 iotctl，在保留既有账号的独立全栈分别执行 `iotctl tdengine accounts --dry-run` 和 `iotctl tdengine accounts --check`，iot_writer 和 iot_reader 的 SYSINFO 均为 0，原口令未变且没有出现在输出中。

### 2.4 遗留问题与后续事项

保留 `make up-infra` 和开发专用 `tdengine-init` 的现有行为。社区版不支持库级 `GRANT`，两个业务身份可独立审计与轮换。L-23 的 data api 独立 taosAdapter 及读写限制仍按 P2 安排。`mesh_mtls` 只记录部署方声明，实际网格策略由部署方核实。
