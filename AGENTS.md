# AGENTS.md

仓库级工作约定，适用于 AI 编码代理和人类贡献者。这里只写从代码中看不出来、又容易做错的内容，完整规则在 [`docs/standards/`](docs/standards/README.md)。优先级：本文件 > `docs/standards/` > 其他文档。本文件是摘要，规范中登记的受控例外仍然有效。

## 1. 项目与文档入口

Starling 是 IoT 云平台的后端，不含前端。目标是能在生产环境长期运行，设计和验收都按生产标准，不按演示项目取舍。

- 系统设计与实施阶段（P0–P10）：[总体设计](docs/architecture/platform-design.md)。各服务与各阶段的设计在 `docs/design/`，当前进度看最近的改动记录。
- 动手前先查相关的 [ADR](docs/adr/README.md) 和设计文档，很多看似可以简化的做法是权衡或实测后的决定。
- 规范篇幅较长，用 `rg` 按主题找到相关条目再读。讨论和记录中引用规则编号，例如 `PG-38`。

## 2. 工作流程

### 2.1 改动记录

每次修改开始前，按[模板](docs/templates/change-record.md)新建 `docs/NNNN-<kebab-case 英文短名>.md` 并写完「计划」，完成后补全「实际改动」。仓库以本地提交为主，没有 PR 承载讨论，改动的来龙去脉只留在这里。提交钩子和 CI 会检查是否新增了记录。

- 改动记录就是本仓库的计划文档，不另建 `docs/plans/`。
- 一个任务对应一份记录。编号用 `make next-change-id` 获取，只增不减，不复用、不重排。

### 2.2 架构决策记录（ADR）

影响架构、技术选型或跨服务契约的决策写 ADR，与改动记录分开编号。已接受的 ADR 不改正文，错别字也不改；决策变化时新写一份并标注「取代 ADR-xxxx」，这样能查到每个决策当时的依据。

### 2.3 文档图表

图只用 Mermaid 的 `flowchart`、`sequenceDiagram`、`stateDiagram-v2`、`erDiagram`、`gantt`，不用 ASCII 画图、截图和外链图片，因为图需要像文字一样比较差异，并由 `make docs-lint` 校验。目录树、代码和配置片段照常用代码块。

### 2.4 提交与分支

每完成一个任务就提交，包含它的全部改动和已补全的改动记录。不攒多个任务，不提交半成品、构建产物和本地配置。

提交前按改动内容依次检查：

1. 改了 proto：`make generate` 更新生成代码，再跑 `make lint-breaking`。它与本地 `main` 比较，在 `main` 上提交之后再跑就检查不出问题。
2. 改了数据访问代码、`pkg` 基础设施包或消息处理：`make test-integration`。它要在 `make ci` 之前运行，变更行覆盖率门禁会合并它的结果。
3. 新增或升级依赖：`make security`。改了 Helm 模板：`make lint-helm`。
4. 任何改动：`make ci`。它不包含前三项。

提交信息的 header 用英文：`<type>(<scope>): <description>`。正文用中文写「背景」「改动」「验证」，接口、数据库、事件、配置、部署或兼容性有变化时加「影响」，脚注写 `Refs: docs/NNNN-<短名>.md`。「改动」要让读者不看 diff 也知道改了什么。格式细节与示例见 [Git 工作流](docs/standards/git-workflow.md)第 4 节。

- 只做本地提交，仓库所有者明确要求时才推送。
- 主干是 `main`，短期分支用 squash 合并。不改写 `main` 已有的历史，不用 `--no-verify` 绕过钩子。

### 2.5 工作区与临时文件

- git worktree 建在仓库根目录的 `.worktree/<名称>`，任务结束后删除 worktree 和不再需要的分支。
- 临时文件放在仓库根目录的 `./tmp/`，用完删除，不写系统 `/tmp`，那里的文件容易残留，也可能与其他项目互相干扰。

## 3. 多模块工作区

每个组件是独立的 Go 模块，由 `go.work` 组合。仓库根目录不是模块，在根目录执行 `go test ./...` 或 `go mod tidy` 会失败，应使用 make 目标，或进入具体的模块目录。

### 3.1 模块规则

`make lint-arch` 检查模块依赖矩阵、本地 `replace` 和 Go 版本一致性。矩阵和新增模块的步骤见[分层规范](docs/standards/layering.md)第 2、9 节。

- 服务模块之间不互相依赖，只通过 `api` 的 gRPC 客户端或 `api/proto/iot/event` 的事件契约交互，以保证独立扩缩和故障隔离。
- `protocol` 和 `sdk` 也用于设备与边缘侧，不引入 grpc、pgx、nats 这类重型依赖。
- 依赖整理只用 `make tidy`，它会同步各模块选定的版本。
- `third_party/` 是上游库的 fork，保留上游的 `go.mod`，不加入 `go.work`，不受模块路径、版本一致性、依赖矩阵和逐模块门禁约束。引用该库的每个模块都用 `replace` 指向 fork，它的测试由 `make test-third-party` 运行。

## 4. 常用命令

`make help` 列出全部目标。下面几个有不易察觉的行为：

| 命令 | 说明 |
|---|---|
| `make test-integration` | 依赖 Docker。每次运行先清空已有的集成覆盖率，依次运行 `SHARD=1/3` 等分片时只留下最后一片的结果 |
| `make up`、`make load-up` | 分别启动日常全栈环境与压测环境，两者不能同时运行 |
| `make load-clean` | 删除当前工作树的压测项目、数据卷和 `tmp/load/` 下的全部记录 |

## 5. 编码约定

完整规则见 [Go 编码规范](docs/standards/go-coding.md)和[分层规范](docs/standards/layering.md)，风格、复杂度和大部分禁用项由 `make lint` 检查。

- 服务内依赖方向为 `service → biz ← data`。`biz` 不依赖基础设施包和生成的 proto 代码，需要数据库、消息或外部服务时自己定义接口，由 `data` 实现。
- 依赖在 `services/<svc>/server` 中手动构造注入，不用 `init()` 副作用和全局可变状态，便于测试时替换时钟、ID 生成器和仓储。
- 领域错误用 `pkg/errorx`。错误只在边界（拦截器、消费者或后台任务入口）记录一次，中间层包装后返回，否则同一个错误会重复出现并误导排查。
- 日志用 `pkg/log`，密钥、令牌、个人信息和报文正文不写入日志。
- ID 用 `pkg/idgen` 生成 UUIDv7，时间从注入的 `pkg/clock` 获取。
- 每个 goroutine 都有负责等待它结束的所有者和明确的退出路径。
- 注释用中文，标识符用英文。
- 新增第三方依赖时，在改动记录中写明理由和许可证。不引入已归档或无人维护的库，也不引入 AGPL、SSPL、BSL 等许可证的库，允许范围见[依赖管理规范](docs/standards/dependency-management.md)第 3 节。`make license-check` 可能识别不出 SSPL 和 BSL，需要人工确认。开发工具只放在 `tools` 模块。

## 6. API、数据与消息

以下规则大多在违反后仍能通过编译和单元测试，但会造成数据泄露或难以恢复的问题。

- **多租户**：所有数据访问都携带并校验 `tenant_id`。对外接口的租户取自认证主体，不取自请求参数；内部方法与消费者的租户来源见 PG-24、MQ-52。对象级权限在服务内部校验，权限码表达不了「这个对象是否属于调用者」。
- **API**（[规范](docs/standards/api-design.md)）：遵循 Google AIP。每个 RPC 声明 `auth` 和权限码 `{模块}:{资源}:{动作}`，未声明的方法会被拒绝。匿名方法与本人自助方法是仅有的两种例外，写法和评审要求见 API-121。
- **PostgreSQL**（[规范](docs/standards/database-postgresql.md)）：
  - 租户表启用 RLS，读写都在 `pkg/db` 的事务入口内执行，由它设置 `app.tenant_id`。绕过入口直接用连接池时没有租户上下文。
  - 不建物理外键。它会带来隐式写放大和锁竞争，也会阻碍分区、在线迁移和租户注销时的批量删除。
  - 迁移只前滚，并兼容上一个版本的应用，因为滚动升级期间新旧版本同时运行。
  - 必备列见 PG-12。每张表、每一列都写 COMMENT，查询显式列出列名。
- **TDengine**（[规范](docs/standards/database-tdengine.md)）：DDL 只由 data 服务的 schema 管理器执行。标签只放不可变 ID，设备名等可变属性留在 PostgreSQL。查询带时间范围、`tenant_id` 和 `LIMIT`。
- **NATS**（[规范](docs/standards/messaging-nats.md)）：
  - subject 不带设备级 token，否则 subject 数量会随设备数增长到百万级，拖垮服务端的路由和过滤。
  - 消息会重复投递，消费者必须幂等。有副作用的消费者用 inbox 去重，MQ-32 表中写明不使用 inbox 的类别除外（ADR-0041）。
  - 新增 subject 和消费者时，在规范的登记表中登记，并同步账号授权。

## 7. 测试

完整规则见[测试规范](docs/standards/testing.md)。

- 不用 `time.Sleep` 等待结果或推进时间，`testing/synctest` 气泡内除外。等待用 `require.Eventually` 一类的辅助函数，推进时间用 `pkg/clock` 的 Fake 时钟。
- 缺陷修复附带能复现该缺陷的回归测试。
- 集成测试用 testcontainers 启动真实依赖，文件首行写 `//go:build integration`。
- 协议、物模型（TSL）、检索 DSL、拆包器等解析类代码要有 fuzz 测试。
- 端到端测试在 `test/e2e`，用模拟器和 REST 客户端驱动 Compose 全栈。
- 覆盖率阈值由 `make ci` 检查，不下调。

## 8. 安全红线

违反任何一条都不能合入，自动检查的范围见[安全规范](docs/standards/security.md)第 1 节。

- 不提交密钥、口令、证书私钥和 `.env`。一旦提交就按泄露处理，需要轮换，删除文件不够。
- 访问租户或外部地址的 HTTP / TCP 请求（webhook、sink、外部拉流等）都经过 `pkg/egress`，防止 SSRF。
- 租户脚本只在 `script-runner` 中执行，其他服务不内嵌脚本引擎。单个脚本可能耗尽进程内存，影响全部租户。
- 设备密钥、AK secret、渠道凭据、CA 私钥等敏感字段经 `pkg/crypto` 信封加密后再落库。这一条没有自动检查。
- 预发布和生产环境检测到默认密钥或口令时，服务拒绝启动。

## 9. 完成定义

服务或功能只有在契约、测试、迁移、可观测性、部署、文档和 e2e 都达到[完成定义](docs/standards/definition-of-done.md)中对应级别的要求时才算完成。服务的看板、告警、SLO、runbook 和 Helm 模板都是交付内容，不留到以后补。未满足的项写入改动记录，不表述为已完成。
