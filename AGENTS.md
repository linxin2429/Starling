# AGENTS.md

本文件是仓库级的工作约定，适用于所有 AI 编码代理（Claude Code、Codex、Cursor 等）和人类贡献者。

- 总体设计：`docs/architecture/platform-design.md`
- 详细规范：`docs/standards/`
- 规范冲突时的优先级：本文件 > `docs/standards/` > 其他文档

---

## 1. 项目概览

| 项目 | 说明 |
|---|---|
| 名称 | Starling：IoT 云平台后端（Go 微服务），仓库 `https://github.com/linxin2429/Starling`（ADR-0030） |
| 代码组织 | **多模块工作区**（`go.work`）。每个组件都是独立的 Go module，模块路径为 `github.com/linxin2429/Starling/<目录>`（`third_party/` 下的 fork 除外，见 §3.1） |
| Go 版本 | 1.27（全仓 `go 1.27.5`，不写 toolchain 行；本机版本较低时 GOTOOLCHAIN=auto 自动下载，ADR-0024） |
| 目标 | 功能完备、可生产运行、符合大公司开发规范的 IoT 云平台**后端**（不含前端） |
| 架构 | 19 个微服务 + `edge-agent` / `simulator` / `iotctl` / `allinone`。服务间用 gRPC；北向 REST 由 `apigw` 转码 |
| 数据与中间件 | NATS JetStream（事件总线）、PostgreSQL 17（元数据，按服务分库）、TDengine 3.4（时序）、Valkey 8（缓存/会话/状态）、S3 兼容对象存储 |
| 可观测性 | OpenTelemetry + Prometheus/Thanos + Loki + Tempo + Grafana + Alertmanager |
| 实施阶段 | P0–P10，见设计文档 §10；当前进度以 `docs/` 下编号最大的改动记录为准 |

---

## 2. 强制工作流程（每次修改都必须遵守）

### 2.1 改动记录（必须）

每次修改**开始前**，在 `docs/` 目录下新建一份改动记录：

- **文件名**：`NNNN-<kebab-case 英文短名>.md`
  - `NNNN` 是四位数字，取 `docs/` 下现有最大编号加 1，例如 `docs/0012-add-ota-jobs.md`。
  - 编号全局唯一、只增不减，不复用、不重排。
  - 一次修改只对应一份记录，不要把多次修改塞进同一份。
- **模板**：`docs/templates/change-record.md`
- **开工前，写「计划」**：
  - 背景与目标
  - 范围（做什么、不做什么）
  - 方案要点
  - 影响面：服务、API、数据库、事件契约、配置、部署
  - 风险与回滚
  - 验证方式
- **完成后，补「实际改动」**：
  - 变更文件清单，分新增 / 修改 / 删除
  - 与计划的偏差及原因
  - 验证结果：实际执行的命令和结果摘要
  - 遗留问题与后续事项
- **检查与工具**：
  - 提交钩子和 CI 都会检查本次提交是否**新增**了改动记录：`scripts/check-change-record.sh`。
  - `make next-change-id` 输出下一个可用编号；`make changes` 列出全部改动记录。

### 2.2 架构决策记录（ADR）

- 影响架构、技术选型或跨服务契约的决策，必须写 ADR。
- 路径：`docs/adr/NNNN-<title>.md`，使用 MADR 模板。ADR 自己独立编号，不占用改动记录的编号。
- ADR 一旦被接受就不再修改。需要变更时，新写一份 ADR 并标注「取代 ADR-xxxx」。

### 2.3 文档图表

- 设计文档、改动记录、ADR、协议规范里的**所有图都用 Mermaid**。
- **禁止** ASCII 画图、截图和外链图片。
- 按场景选择图类型：

  | 场景 | Mermaid 类型 |
  |---|---|
  | 架构 / 部署 / C4 | `flowchart` |
  | 交互时序 | `sequenceDiagram` |
  | 状态机 | `stateDiagram-v2` |
  | 数据模型 | `erDiagram` |
  | 计划 | `gantt` |

- 目录树、代码、配置片段不属于"图"，照常用代码块。
- `make docs-lint` 会渲染校验所有 Mermaid 代码块。

### 2.4 提交与分支

- **提交时机**：**每完成一个任务（即一份改动记录对应的工作），就立即提交该任务的全部代码**。提交内容必须包含这份改动记录，并且记录的「实际改动」已经补全。不要把多个任务攒到一起提交，也不要把半成品混入提交。
- **提交前**：必须本地通过 `make ci`，内容包括 lint、docs-lint、`-race` 单测和覆盖率门禁。
- **提交信息**：遵循 Conventional Commits，**header 只用英文，正文用中文详细说明改动**。完整规则与示例见 `docs/standards/git-workflow.md` 第 4 节，由 `scripts/check-commit-msg.sh` 在提交钩子和 CI 中校验。

  ```text
  feat(device): support bulk device import

  背景：设备只能逐个创建，批量开通耗时过长。

  改动：
  - api：新增 ImportDevices，单次最多 1000 台
  - device：按 100 台一批写入，失败时整批回滚

  影响：新增权限码 device:device:import。

  验证：make ci 与 device 集成测试通过。

  Refs: docs/0012-add-device-import.md
  ```

  - **header**：`<type>(<scope>): <English description>`，只含 ASCII 字符，不超过 100 字节（建议 72），以动词原形开头，不以句号结尾。`type` 取 feat / fix / refactor / perf / docs / test / build / ci / chore / revert；`scope` **必填**，取服务名、模块名或 pkg 名。
  - **正文**：「背景」「改动」「验证」必填，涉及接口、数据库、事件、配置、部署或兼容性时必须写「影响」。「改动」逐条覆盖本次提交的全部改动，写明对象和改后的行为，使读者不看 diff 也能知道改了什么。
  - **脚注**：`Refs:` 必填，引用本次的改动记录；破坏性变更在 header 加 `!` 并写 `BREAKING CHANGE:`。
- **分支**：主干为 `main`；功能分支命名为 `feat/xxx`、`fix/xxx` 等。
- **推送**：**只做本地提交，不推送远端**，除非仓库所有者明确要求。
- **禁止**：不得提交生成的二进制文件、密钥、证书私钥、`.env` 等本地配置。

### 2.5 工作区与临时文件

- **git worktree**：统一创建在仓库根目录的 `.worktree/` 下，例如 `git worktree add .worktree/<name> -b feat/xxx`。任务结束后用 `git worktree remove` 删除 worktree，并清理不再需要的分支。
- **临时文件**：**禁止**写到系统 `/tmp` 目录，统一放在仓库根目录的 `./tmp/` 下（需要时自行创建）。不再需要时立即删除，不要留下残留文件。
- `.worktree/` 和 `tmp/` 都已加入 `.gitignore`，其中的内容不得提交。

---

## 3. 仓库结构与模块

```text
go.work                     多模块工作区（列出全部业务模块；tools 不加入）
api/                        [模块] Protobuf 契约（proto/iot/<domain>/v1）+ 生成代码（gen/go、gen/openapi）
pkg/                        [模块] 基础设施共享库（app/log/errorx/db/mq/authn/crypto/egress …）
protocol/                   [模块] 设备协议轻量库（alink/topic/tsl/dsl …），禁止引入重型依赖
sdk/device-go/              [模块] Go 设备 SDK
services/<svc>/             [模块] 19 个微服务，每个一个模块：
                              cmd/<svc>/   main 入口（serve / migrate / version 子命令）
                              server/      公开：装配与运行入口（供 allinone 复用）
                              conf/        公开：配置结构
                              internal/    service（传输层）/ biz（领域层）/ data（数据层，含 migrations）
apps/<app>/                 [模块] edge-agent / simulator / iotctl / allinone
test/                       [模块] e2e / integration / load / interop / chaos / spike
tools/                      [独立模块，不加入工作区] 第三方开发工具 + 自研工具（archcheck / covercheck / diffcover / protoc-gen-go-errors）
third_party/                上游库的 fork（保留上游 go.mod，不加入 go.work，经 replace 引用；P2 建立 mochi fork 时创建，ADR-0020/DEP-50）
deploy/                     docker / compose / helm / 组件配置 / 可观测性配置
configs/  docs/  scripts/
```

### 3.1 多模块规则（由 `make lint-arch` 校验）

**本地模块依赖矩阵**

| 模块 | 允许依赖的本地模块 |
|---|---|
| `api`、`protocol` | 无 |
| `pkg` | `api` |
| `sdk/*` | `protocol` |
| `services/*` | `api`、`pkg`、`protocol`（**禁止依赖其他服务模块**） |
| `apps/allinone` | `api`、`pkg`、`protocol`、`services/*` |
| `apps/*`（其他） | `api`、`pkg`、`protocol`、`sdk/*` |
| `test` | 任意 |

**其他约束**

- 每个本地依赖都要在 go.mod 中用 `replace` 指向相对路径。这样 `GOWORK=off` 时模块也能独立 tidy 和构建，Docker 也只需拷贝相关模块。
- 所有模块的 `go` / `toolchain` 版本必须与 `go.work` 一致。
- 新增模块的步骤：
  1. 建立 go.mod；
  2. 加入 `go.work`；
  3. 在 archcheck 依赖矩阵和本表中登记；
  4. 运行 `make tidy`。
- 依赖整理用 `make tidy`：逐个模块执行 `GOWORK=off go mod tidy`，再运行 `go work sync`。不要在仓库根目录执行 `./...`，因为根目录不是模块。
- `third_party/` 下的 fork 不是工作区模块：保留上游的模块路径和 `go` 指令，不加入 `go.work`，不受模块路径、版本一致性和依赖矩阵约束，也不在逐模块的 lint、单测和覆盖率门禁之内。require 该上游库的每个模块都要带同一条指向 fork 目录的 `replace`，archcheck 须校验这条 `replace`；fork 自带的测试由 `make test-third-party` 运行并纳入 `make ci`。这项 archcheck 校验与 `make test-third-party` 在 P2 建立 mochi fork 时随 fork 一并实现，详见 ADR-0020 落地约定 6。

---

## 4. 常用命令

| 命令 | 作用 |
|---|---|
| `make help` | 列出全部目标 |
| `make tools` | 编译全部开发工具到 `.cache/tools/bin` |
| `make modules` | 列出工作区模块 |
| `make tidy` | 逐模块 tidy + `go work sync` |
| `make generate` | 生成 proto / mock 代码 |
| `make fmt` | gofumpt + goimports |
| `make lint` | golangci-lint（全部模块）+ buf lint + 模块架构检查 + actionlint + go.mod 整理检查（`lint-tidy`） |
| `make docs-lint` | markdownlint + Mermaid 渲染校验 + 改动记录命名检查 |
| `make test` | 单元测试（-race -shuffle，全部模块）+ 覆盖率输出 |
| `make cover-diff` | 变更行覆盖率门禁（≥ 80%，相对 `BASE`，默认 `main`；合并单元与集成测试覆盖率） |
| `make test-integration` | 集成测试（`-tags integration`，依赖 Docker；覆盖率输出到 `.cache/cover-integration`） |
| `make ci` | 本地等价于 CI 门禁，**提交前必跑** |
| `make up` / `make down` | 启动 / 停止本地全栈（deploy/compose） |
| `make load-up` / `make load-down` | 启动 / 停止本机压测环境，与日常环境不能同时运行 |
| `make load` | 本机压测或故障场景（`SCENARIO=<场景名>`，除 `smoke` 外依赖压测环境） |
| `make load-clean` | 清理压测数据卷、`tmp/load/` 下的凭据和运行记录及 `smoke` 创建的应用密钥 |
| `make build` | 构建全部服务与应用二进制到 `bin/` |
| `make next-change-id` | 输出下一个改动记录编号 |

---

## 5. 编码规范要点（完整版见 `docs/standards/`）

- **代码风格**：遵循 Uber Go Style Guide + Google Go Style Guide；用 gofumpt 格式化；golangci-lint 零告警。
- **服务内分层**：
  - 依赖方向只能是 `service → biz ← data`。
  - `biz` 不得 import 基础设施包（pgx、GORM、database/sql、redis、nats、grpc、http、taos、生成的 proto 代码），由 depguard 强制检查。
- **服务边界**：服务之间只能通过 gRPC 生成客户端（`api` 模块）或 `api/proto/iot/event` 事件契约交互。
- **依赖注入**：手动构造注入，装配集中在 `services/<svc>/server`。禁止 init() 副作用和全局可变状态。
- **错误处理**：
  - 统一使用 `pkg/errorx`，带 reason 的领域错误。
  - 用 `%w` 包装；禁止吞错。
  - 只在边界（handler / consumer）记录一次日志。
- **日志**：使用 `pkg/log`（slog JSON），带固定字段，敏感信息必须脱敏。禁止 `fmt.Print*` 和标准库 `log`。
- **上下文与并发**：
  - `context.Context` 作为第一个参数，不存入结构体。
  - 每个 goroutine 都要有所有者和退出路径（errgroup）。
- **时间与 ID**：时间通过 `pkg/clock` 注入；ID 使用 UUIDv7（`pkg/idgen`）。
- **注释**：注释用中文，标识符用英文；所有导出符号必须写文档注释。
- **依赖管理**：
  - 新增第三方依赖时，需在改动记录中写明理由和许可证。
  - 警惕 AGPL / SSPL / BSL 许可证。
  - 不引入已归档、无人维护的库。
  - 开发工具只放在 `tools` 模块。

## 6. API / 数据 / 消息规范要点

- **API**：
  - 遵循 Google AIP。资源化路径 `/api/v1/{复数}/{id}`；自定义方法用 `:verb`；更新用 PATCH + field_mask。
  - 错误体格式为 `{code, reason, message, requestId, details}`。
  - 每个 RPC 都要在 proto option 中声明 `auth` 与权限码 `{模块}:{资源}:{动作}`。例外只有两种，都须在 proto 注释写明理由并经评审：匿名方法（`allow_anonymous`）；只作用于调用者本人的自助方法（不设权限码，但必须显式声明不含 SERVICE 的 `principal_types`）。详见 `docs/standards/api-design.md` API-121。
  - 由 `buf breaking` 守护向后兼容。
- **PostgreSQL**：
  - 必备列：`id uuid`、`tenant_id`（平台级表除外，PG-27）、`created_at`、`updated_at`、`created_by`、`updated_by`。
  - 禁止物理外键；每张表、每列都写 COMMENT；禁止 `SELECT *`。
  - 迁移用 goose，生产环境只前滚（expand/contract）。
  - 开启 RLS，由 `pkg/db` 在事务内设置 `app.tenant_id`。
- **TDengine**：
  - DDL 只能由 data 服务的 schema 管理器执行。
  - 查询必须带时间范围、`tenant_id`、LIMIT。
  - 标签只放不可变 ID。
- **NATS**：
  - subject 不带设备级 token。
  - 消息体为 protobuf，消息头为 CloudEvents 字段 + `traceparent` + `Nats-Msg-Id`（值为 mid）。
  - 消费端必须幂等；有副作用的消费者使用 inbox 去重，MQ-32 登记的按状态 / 版本条件更新、下游幂等或确定 mid、只追加写入三类除外（ADR-0041）。
- **多租户**：所有数据访问都必须携带并校验 `tenant_id`；对象级权限（BOLA）在服务内部校验。

## 7. 测试要求

- **单元测试**：表驱动；禁止 sleep，改用 eventually 辅助函数；时钟可控。
  - 覆盖率门禁：pkg / protocol / sdk ≥ 80%、biz ≥ 70%、变更行 ≥ 80%。
- **集成测试**：使用 testcontainers 起真实依赖，文件头加 `//go:build integration`。
- **fuzz**：协议解析、TSL、DSL、拆包器等解析类代码必须有 fuzz 测试。
- **e2e**：放在 `test/e2e`，使用模拟器 + REST 客户端，跑在 compose 全栈上。

## 8. 安全红线

- 不得提交任何密钥、口令、证书私钥。gitleaks 门禁会拦截。
- 出站 HTTP / TCP 请求（webhook、sink、外部拉流等）必须经过 `pkg/egress`，以防 SSRF。
- 租户上传的脚本只能在 `script-runner` 中执行；其他服务禁止内嵌执行用户脚本。
- 敏感字段（设备密钥、AK secret、渠道凭据、CA 私钥）必须经 `pkg/crypto` 做信封加密后再落库。
- 生产模式下检测到默认密钥或口令，服务必须拒绝启动。

## 9. 完成定义（DoD）

一个服务或功能，只有满足以下全部条件才算完成：

- proto 带校验规则、权限注解和注释
- biz 单测达标，data 层有集成测试
- 迁移脚本带注释
- 指标、追踪、日志、健康检查齐全
- Helm 模板、Grafana 看板、告警规则、SLO 齐全
- 设计文档（含 Mermaid 图）和 runbook 齐全
- e2e 场景通过
- 改动记录已补全「实际改动」
