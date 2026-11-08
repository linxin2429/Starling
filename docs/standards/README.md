# 开发规范索引

本目录是 IoT 云平台后端的开发规范，把 [AGENTS.md](../../AGENTS.md) 的要点和 [总体设计](../architecture/platform-design.md) §7「工程规范」展开为可执行的条目：每条规范都写明「必须 / 禁止 / 推荐」、给出正反示例，并指出由哪个工具或门禁保证。

## 1. 适用范围与优先级

- **适用对象**：仓库内全部代码、配置、脚本与文档；人类贡献者和 AI 编码代理同样适用。
- **优先级**：AGENTS.md > `docs/standards/` > 其他文档（总体设计、服务设计文档、README 等）。规范之间或规范与其他文档冲突时，按此顺序取舍，并通过改动记录修正低优先级的一方。
- **已知的过时描述**：总体设计 §8 原「单 go.mod」的描述已由多模块工作区取代（[ADR-0002](../adr/0002-microservices-in-multi-module-workspace.md)），设计文档 §7.2 中 `internal/<svc>/...` 的目录写法以 [分层规范](layering.md) 的 `services/<svc>/...` 为准。
- **生效时间**：规范对新代码立即生效；规范涉及的组件（如 `pkg/mq`、protoc-gen-go-errors、CI 工作流）尚未落地时，相关条目在组件落地的改动记录中一并兑现，组件落地前的代码不得与规范冲突。

## 2. 用语

| 用语 | 含义 |
|---|---|
| **必须** | 硬性要求，违反即不得合入 |
| **禁止** | 硬性禁止，违反即不得合入 |
| **推荐** | 默认做法；偏离时在代码注释或改动记录中写明理由 |
| **可以** | 允许但不要求 |
| 示意 | 文中 `pkg/*` 等尚在实现的包，其函数名与签名以 godoc 为准，规范约束的是行为而不是具体 API |

规则带编号，评审意见直接引用编号（如「违反 GO-45」）。编号只增不改；废弃的规则保留编号并标注「已废弃」。

## 3. 规范清单

| 文档 | 主题 | 规则前缀 | 主要门禁 |
|---|---|---|---|
| [go-coding.md](go-coding.md) | Go 编码：命名、注释、错误、context、并发、全局状态、时间与 ID、golangci-lint 规则、nolint | GO | `make fmt`、`make lint` |
| [layering.md](layering.md) | 服务目录与分层、依赖方向、手动 DI、跨服务交互、多模块依赖矩阵、新增模块 | LAY | `make lint-arch`、depguard |
| [api-design.md](api-design.md) | Google AIP 落地、proto 风格、分页、幂等、JSON、校验、权限码、兼容性、grpc-gateway、OpenAPI | API | `make lint-proto`、`make lint-breaking`、api-linter |
| [error-codes.md](error-codes.md) | 错误模型、规范错误码与 HTTP 映射、reason 命名、错误体、i18n、生成辅助函数 | ERR | buf lint、protoc-gen-go-errors 校验 |
| [logging.md](logging.md) | slog JSON、固定字段、级别、边界记录、脱敏、采样、访问日志与审计的区分 | LOG | forbidigo、depguard |
| [observability.md](observability.md) | 指标命名与基数、RED/USE、exemplar、追踪传播与采样、健康检查、看板 / 告警 / SLO / runbook | OBS | 评审、DoD |
| [database-postgresql.md](database-postgresql.md) | 分库、命名、必备列、RLS、索引、查询、迁移、分区、敏感字段、PgBouncer | PG | gosec、sqlc vet、squawk、集成测试 |
| [database-tdengine.md](database-tdengine.md) | 分库、超级表与子表、列与标签、复合主键、schema 管理、写入、查询三要素、行长预算 | TD | `pkg/tdx` 查询构造器、集成测试 |
| [messaging-nats.md](messaging-nats.md) | stream 与 subject、消息头、幂等、outbox / inbox、消费者、背压、DLQ、版本兼容 | MQ | `pkg/mq`、buf breaking、集成测试 |
| [configuration.md](configuration.md) | 12-Factor、加载顺序、环境变量命名、Secret 文件、启动校验、拒绝默认密钥 | CFG | 启动校验 |
| [security.md](security.md) | 安全红线、信封加密、密码学、认证授权、多租户与 BOLA、输入、SSRF、脚本隔离、供应链、合规 | SEC | gitleaks、gosec、govulncheck、go-licenses |
| [testing.md](testing.md) | 测试分层、单测、mock、集成、fuzz、e2e、互通、压测、混沌、覆盖率门禁 | TEST | `make test`、`make cover-check`、`make test-integration` |
| [git-workflow.md](git-workflow.md) | 分支、Conventional Commits、改动记录与提交、钩子、Squash Merge、SemVer、只本地提交 | — | lefthook、commitlint、`check-change-record.sh` |
| [code-review-checklist.md](code-review-checklist.md) | 代码评审清单 | — | 评审 |
| [documentation.md](documentation.md) | 改动记录、ADR、设计文档、runbook、Mermaid、Markdown 书写、自动生成文档 | — | `make docs-lint` |
| [dependency-management.md](dependency-management.md) | 新增依赖评审、许可证、多模块 replace、tools 模块、版本固定与升级 | DEP | `make tidy`、`make vuln`、`make license-check` |
| [definition-of-done.md](definition-of-done.md) | 功能与服务的完成定义检查表 | — | 评审、阶段验收 |

## 4. 门禁总览

```mermaid
flowchart LR
  dev["编码"] --> hook["pre-commit<br/>gofumpt · buf format<br/>gitleaks · 改动记录检查"]
  hook --> msg["commit-msg<br/>commitlint"]
  dev --> ci["make ci<br/>lint（含 actionlint）· docs-lint · test<br/>cover-check · cover-diff · secrets"]
  ci --> commit["本地提交"]
  msg --> commit
  commit -.->|"推送后（远端启用时）"| gh["GitHub Actions ci.yml<br/>lint · docs · test · integration<br/>security · build"]
```

| 时机 | 内容 | 命令 |
|---|---|---|
| 提交时（自动） | gofumpt、buf format、gitleaks、改动记录检查、commitlint | `make hooks` 安装 lefthook |
| 提交前（必跑） | golangci-lint、buf lint/format、api-linter、archcheck、actionlint、markdownlint、Mermaid 渲染、单测（-race）、覆盖率、变更行覆盖率、密钥扫描 | `make ci` |
| 按需 | 集成测试、契约破坏性检查、生成代码漂移检查、提交信息检查、漏洞扫描、许可证检查 | `make test-integration`、`make lint-breaking`、`make check-generated`、`make lint-commits`、`make security` |
| CI（`.github/workflows/ci.yml`） | 以上全部，加 PR 改动记录检查、trivy 文件系统扫描（HIGH / CRITICAL 阻断）；发布时（`release.yml`）生成 SBOM 并 cosign 签名 | push main、PR 自动触发 |
| CI（规划） | squawk、sqlc vet、hadolint、helm lint、镜像构建与扫描、e2e | 随对应产物的改动记录落地 |

## 5. 待补齐的自动化

以下规则目前只能靠评审保证，或依赖的实现尚未完成，计划在后续改动记录中补齐：

| 规则 | 现状 | 计划 |
|---|---|---|
| biz 层禁止依赖生成的 proto 代码（LAY-21） | depguard 中的路径仍是单模块时期的 `…/iot-platform/gen` | 改为 `…/iot-platform/api/gen` |
| AIP 标准方法可以直接返回资源（API 规范第 1.1 节） | `api/buf.yaml` 未排除 `RPC_REQUEST_RESPONSE_UNIQUE`、`RPC_RESPONSE_STANDARD_NAME`；`api/api-linter.yaml` 未禁用 `core::0133::request-id-field` | 第一个业务服务的 proto 落地时同步修改 |
| reason 全平台唯一（ERR-02） | protoc-gen-go-errors 不做跨文件检查 | 在插件或 `make lint-proto` 中增加检查 |
| 生产模式拒绝默认密钥（CFG-50～CFG-52、SEC-05） | `pkg/conf` 尚未提供统一检查 | 随安全基础库落地 |
| apigw 完整访问日志（LOG-71） | `httpx.AccessLog` 对成功请求固定记 DEBUG | apigw 落地时增加级别配置 |
| 高频路径日志采样（LOG-61） | `pkg/log` 未提供采样处理器 | P2 前补充 |
| 方法不允许返回 405（错误码规范第 3 节） | 网关路由错误经 `CodeUnimplemented` 映射为 501 | 在 `pkg/httpx` 中修正 |
| biz 层禁止 `panic`（GO-47） | forbidigo 未配置 | 为 `internal/biz` 增加 forbidigo 规则 |
| 禁止直接调用 `time.Now()`（GO-80） | 无检查 | forbidigo 规则，豁免 `pkg/clock` 与 `main` |
| 禁止 `init()` 副作用与全局可变状态（GO-70、GO-71） | gochecknoinits、gochecknoglobals 未启用 | 评估启用并配置豁免 |
| service 不得直接依赖 data、biz 不得依赖基础设施类 `pkg` 包（LAY-22、LAY-23） | 无检查 | 扩展 depguard 或 archcheck |
| 只有 script-runner 与 edge-agent 可以引用脚本引擎（SEC-03） | 无检查 | depguard 规则 |
| 出站请求必须经过 `pkg/egress`（SEC-02） | 无检查 | 评估自定义 lint 或 depguard |
| lefthook 的 gofumpt 规则与 `.golangci.yml` 一致 | 钩子使用 `-extra`（开启全部 extra 规则） | 改为 `-extra=group_params,clothe_returns` |
| ADR 文件命名与编号 | `check-change-record.sh` 只检查 `docs/` 顶层 | 扩展脚本覆盖 `docs/adr/` |

## 6. 修改规范

1. 修改规范与修改代码一样，先新建改动记录（`make next-change-id`）。
2. 规范变化涉及架构、技术选型或跨服务契约时，同时写 ADR（见 [文档规范](documentation.md)）。
3. 规范与 AGENTS.md 冲突时，先改 AGENTS.md（需仓库所有者同意），再改规范；不得只改规范。
4. 同步更新受影响的 [代码评审清单](code-review-checklist.md)、[完成定义](definition-of-done.md) 和相关配置（`.golangci.yml`、Makefile 等），保证规范、清单与工具三者一致。
5. `make docs-lint` 通过后提交。
