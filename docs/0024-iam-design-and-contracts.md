# 0024 P1 iam 设计与契约冻结

| 项目 | 内容 |
|---|---|
| 编号 | 0024（协调方原预分配 0023；main 已提交 0023-pkg-p1-prereq，rebase 后改用 0024） |
| 日期 | 2026-11-08（第 3 轮修订 2026-11-09） |
| 阶段 | P1 |
| 状态 | 已完成（第 3 轮已处理第 2 轮四方复审意见与所有者决定；ADR-0025～0028 保持「提议」，待所有者评审） |
| 关联 | [0021 交接](0021-p0-completion-handoff.md) §3.6～§3.8；总体设计 §2、§5.5、§5.10、§6 iam、§10 P1；ADR-0025～0028；L-10、L-11、L-13～L-17、L-20～L-22、L-26、L-30、L-33 |

## 一、计划

### 1.1 背景与目标

P0 已完成，P1 从 iam 开始。总体设计 §10「执行方式」要求每个阶段先冻结 proto、事件 schema、共享 pkg 并完成设计文档；0021 §3.8 把「冻结 P1 proto / 事件、写服务设计文档」列为 P1 的前置条件。iam 是第一个业务服务，也是身份根，P0 遗留的多个跨服务问题（认证前的租户定位、会话吊销如何到 apigw、权限变更如何到每个副本、审计消息契约与 `AuthRule.audit` 的执行者、内部令牌密钥的持有方）都要在 iam 设计中给出答案。

目标：

1. 完成 iam 服务设计文档 `docs/design/iam.md`（Mermaid 图、领域模型、表设计、平台级表与平台任务清单、Valkey key、事件、权限码与内置角色、数据范围契约、配置、可观测性、错误码、安全与 STRIDE、包结构、测试策略、实现任务拆分）。
2. 冻结 iam 的 API 契约：`api/proto/iot/iam/v1/*.proto`（对外与内部 RPC、错误原因、领域事件载荷），并补齐全平台共用的审计消息 `iot.event.v1.AuditRecord`。
3. 把跨服务决策写成 ADR（状态「提议」），把与 iam 契约直接相关的 subject、ce-type、消费者、Valkey 前缀登记到规范与总体设计。
4. 给出可并行实施的任务拆分（4～7 个任务），使 P1 iam 的实现可以开工。

### 1.2 范围

- **做**：
  - 新建 `docs/design/iam.md`；
  - 新建 `api/proto/iot/iam/v1/` 下的 proto（auth、account、tenant、security_policy、user、session、department、role、menu、app、audit、internal 共 12 个服务，加 types、events、errors），新建 `api/proto/iot/event/v1/audit_record.proto`，在 `api/proto/iot/common/v1/annotations.proto` 新增字段扩展 `sensitivity`；执行 `make proto` 并提交生成代码与 `docs/api/error-codes.md`；
  - 新建 ADR-0025～0028 并更新 ADR 索引；
  - 在 `docs/standards/messaging-nats.md` 登记 iam 的 subject / ce-type / 消费者、core 订阅广播的两项受控例外（`permission.changed`、`app.changed`）、「只追加写入」幂等手段、发布权归属与 data-api 重放例外，在总体设计 §5.5 登记 `iot:iam:*`；
  - 按所有者对 Q7 的决定修订 `docs/standards/security.md` 的 SEC-41 措辞；
  - 按 TEST-37 为 iam 的 10 个 DOMAIN ce-type 与 `iot.audit.record.created.v1` 提交二进制事件样例（`api/testdata/events/`）与 api 模块解码测试；
  - CHANGELOG 条目。
- **不做**：
  - 任何服务实现代码（`services/iam` 模块、迁移、sqlc 查询都在后续任务）；
  - apigw、product、device、pki 的设计（只给出 iam 侧的 apigw 契约）；
  - pkg 改动（`pkg/audit` 等列为前置任务 P-A）；
  - 部署配置（compose、Valkey ACL、NATS stream、看板与告警）——在 T7 实施；
  - 修订 PG-03（待决事项 2a，所有者决定沿用现行 PG-03）、修正 `principal_types` 注释与 api-design.md 的过时摘录与模板、API-121 的自助方法形态、安全规范的可信代理规则（列入遗留 N-8、N-12、N-16，另起改动）。

### 1.3 方案要点

```mermaid
flowchart LR
  CTX["上下文资料<br/>pkg / 规范 / 构建 / 契约"] --> DESIGN["设计文档<br/>docs/design/iam.md"]
  DESIGN --> PROTO["proto 冻结<br/>iam/v1 + AuditRecord + sensitivity"]
  DESIGN --> ADR["ADR-0025～0028"]
  PROTO --> GEN["make proto<br/>生成代码 + 错误码文档"]
  ADR --> REG["规范登记<br/>messaging-nats、§5.5"]
  GEN --> GATE["门禁<br/>lint-proto / breaking / docs-lint"]
  REG --> GATE
```

关键决策（详见设计文档第 4 节与各 ADR）：

1. 登录标识「租户编码 + 登录名」；refresh token 与 AK 自带租户路由；平台租户为固定 ID 的真实租户；认证路径不用平台账号（ADR-0025）。
2. 会话即 refresh 令牌族，令牌为「代数 + HMAC」，旧代数重放吊销整族，5 秒宽限幂等重发；令牌失效经 `dom.iam.token.revoked` 交给 apigw；租户权限版本变化经 `dom.iam.permission.changed` 由各服务副本 core 订阅广播（ADR-0026）。
3. 用户令牌私钥只在 iam，内部主体令牌独立密钥集、公钥经配置分发（ADR-0027）。
4. 审计在业务事务内经 outbox 显式写入统一的 `AuditRecord`，按 `(iot.common.v1.sensitivity)` 脱敏，iam 以主键幂等落库，无租户的审计归入平台租户（ADR-0028）。
5. 平台级表只有 `tenant`；平台账号只用于 DEK 重新包装，因此 iam 迁移不依赖待决事项 2a 的结论。
6. 菜单、角色模板、套餐为内嵌平台目录；数据范围对外契约为「资源存 `org_id`，按 `orgs` / `ExpandDepartments` 过滤」。
7. 后移到 P4：MFA / TOTP（所有者已选 Q1 方案 b：P1 以补偿控制登记 SEC-43 偏差，截止 P4）、OIDC / LDAP、配额、注销 saga、三员互斥绑定校验、用户导入任务、日志导出、资源授权 API、审计哈希链；P1 预留模型与开关。
8. （第 2 轮新增）其他服务以自身服务身份调用 iam 内部接口，内部令牌每个签发方一把密钥、kid 绑定主体类型与服务名（ADR-0027）；吊销按 sid / 用户授权版本判定，不比较时间；租户权限版本、部门树版本、用户授权版本三者分离；可授予性覆盖数据范围，并新增目标可管理性；代租户由 apigw 改写 `tid` 并记录 `htid`；单事务创建租户；DEK 独立连接池；审计来源与租户校验、跨租户副本。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无代码改动；确定 iam 的结构与实现任务 |
| API / proto | 新增 `iot.iam.v1`（12 个服务、68 个 RPC，全部显式声明主体类型、`IamErrorReason` 37 个 reason、事件载荷）；新增 `iot.event.v1.AuditRecord`；`iot.common.v1` 新增 `Sensitivity` 枚举与字段扩展 51003（只新增，`buf breaking` 兼容）；`iot.event.v1.DomainEvent.aggregate_version` 只改注释；生成代码与 OpenAPI；api 模块新增事件样例与解码测试 |
| 数据库 / 迁移 | 无迁移；设计文档确定 14 张表的结构、RLS、分区与授权，供 T1 落地 |
| 事件契约 | 新增 10 个 DOMAIN 事件类型、AUDIT 消息类型；新增 core 订阅广播的受控例外（MQ-19）；登记消费者 |
| 配置 / 部署 | 无；设计文档给出配置结构与 Valkey 前缀 `iot:iam:*`、`iot:rl:iam:*`、NATS 发布 / 订阅授权（messaging-nats §13）、各服务内部令牌 kid 策略 |
| pkg | 无代码改动；新增前置任务 P-A1（principal `htid`、authn `uv` 与 kid 策略、authz 模式覆盖、grpcx 客户端信息、mq 重连钩子、`pkg/iamclient`）与 P-A2（`pkg/audit`、分区权限钩子） |
| 文档 | 新增设计文档、4 份 ADR；修改 ADR 索引、messaging-nats.md、security.md（SEC-41）、总体设计 §5.5、CHANGELOG；重新生成 `docs/api/error-codes.md` |

### 1.5 风险与回滚

| 风险 | 缓解 |
|---|---|
| 契约冻结后实现中发现缺口 | 首次发布前（P1 内）允许兼容性新增；字段删改须经 ADR / 改动记录；`buf breaking` 守护 |
| 所有者否决某项 ADR（如 refresh 代数 + HMAC、core 订阅例外） | 设计文档与 ADR 中给出了备选方案，影响限于对应实现任务 |
| 与并行任务的编号冲突 | 已 rebase 到 main（`243bc37`，含 0022、0023、ADR-0024）并合并 ADR 索引与 CHANGELOG；本记录改用 0024，ADR 0025～0028 不变 |
| `annotations.proto` 变更影响其他模块 | 只新增扩展；api 模块编译与生成幂等已验证 |

回滚：本次只有契约与文档。回滚即删除新增的 proto、生成代码、设计文档与 ADR，并撤销索引、规范、CHANGELOG 与 `annotations.proto` 的修改，重新 `make proto`。

### 1.6 验证方式

- `make proto` 生成成功，二次生成无差异；`make lint-proto`（buf lint、buf format、api-linter 零问题、errcodes reason 全局唯一）通过；`make lint-breaking` 通过；api 模块 `go build ./...`、`go vet` 通过。
- `make docs-lint`（markdownlint、Mermaid 渲染、改动记录命名）通过。
- `make lint` 中与 proto、架构相关的部分通过（本次不涉及 Go 模块代码）。
- api 模块 `go test ./...`（含 `TestEventSamples`）与 golangci-lint 通过；protovalidate 实测：只带单个字段的 Update 请求通过校验。
- 人工核对：每个 RPC 有 `(iot.common.v1.auth)`；变更类方法 `audit: true`；全部对外方法显式声明 `principal_types`；有副作用的方法带 `request_id`；内部方法 `internal: true` + `PRINCIPAL_TYPE_SERVICE` 且无 HTTP 映射；repeated / map 字段有上限；设计文档的权限码清单与 proto 一致。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0024-iam-design-and-contracts.md` | 本改动记录 |
| 新增 | `docs/design/iam.md` | iam 服务设计文档 |
| 新增 | `docs/adr/0025-iam-login-identity-and-tenant-routing.md` | ADR-0025（登录标识、租户路由、代租户改写与 `htid`） |
| 新增 | `docs/adr/0026-session-refresh-family-and-revocation-fanout.md` | ADR-0026（refresh 令牌族、按 sid / `uv` 吊销、三版本、两项缓存失效广播、租户事件按版本合并） |
| 新增 | `docs/adr/0027-internal-principal-token-keys.md` | ADR-0027（每签发方一把内部密钥、kid 绑定、iam 专用受众、服务调用身份、调用方白名单、剩余风险） |
| 新增 | `docs/adr/0028-business-audit-pipeline.md` | ADR-0028（审计管道、ID / 来源 / 租户 / 操作者租户校验、平台租户副本） |
| 新增 | `api/proto/iot/iam/v1/{account,app,audit,auth,department,internal,menu,role,security_policy,session,tenant,user}_service.proto` | 12 个服务 |
| 新增 | `api/proto/iot/iam/v1/{types,events,errors}.proto` | 枚举、事件载荷、错误原因 |
| 新增 | `api/proto/iot/event/v1/audit_record.proto` | 全平台审计消息 |
| 新增 | `api/gen/go/iot/iam/v1/*`、`api/gen/go/iot/event/v1/audit_record.pb.go`、`api/gen/openapi/iot/iam/v1/*`、`api/gen/openapi/iot/event/v1/audit_record.swagger.json` | 生成代码 |
| 新增 | `api/events_sample_test.go`、`api/testdata/events/*.binpb`（11 个） | TEST-37 事件样例与解码测试（iam 的 10 个 DOMAIN ce-type + `iot.audit.record.created.v1`） |
| 修改 | `api/proto/iot/common/v1/annotations.proto`、`api/gen/go/iot/common/v1/annotations.pb.go` | 新增 `Sensitivity` 与字段扩展 `sensitivity` |
| 修改 | `api/proto/iot/event/v1/domain_event.proto`、`api/gen/go/iot/event/v1/domain_event.pb.go` | 只改 `aggregate_version` 注释（为 0 时不得按版本丢弃） |
| 修改 | `docs/api/error-codes.md` | errcodes 重新生成（新增 37 个 iam reason） |
| 修改 | `docs/adr/README.md` | 登记 ADR-0025～0028（与 main 的 ADR-0024 合并），下一个编号 0029 |
| 修改 | `docs/standards/messaging-nats.md` | MQ-19 受控例外（两项广播、重连 Purge、跳变上限、发布权唯一）；MQ-32 幂等手段表增加「只追加写入」；MQ-44 交叉说明；ce-type 表与消费者表登记 iam；第 13 节发布权归属、data-api 重放例外、`dlq.*` 与 leader KV、iam 相关授权表 |
| 修改 | `docs/standards/security.md` | SEC-41 按 Q7 决定改为「服务端不保存可直接使用的 refresh token（只存哈希或服务端 MAC 状态）」 |
| 修改 | `docs/architecture/platform-design.md` | §5.5 登记 `iot:iam:*` 与 iam 的 ACL 范围（单一属主前缀放在一组，共用前缀改为直接列出） |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 条目 |

### 2.2 与计划的偏差

1. 编号：协调方预分配 0023，但 main 已提交 `0023-pkg-p1-prereq`；rebase 到 main（`243bc37`）后本记录改用 0024。ADR 从 0025 起（0024 已被 go 指令升级占用）。实现任务编号已由协调方确定：P-A1 = 0025、P-A2 = 0026、T1 = 0027、T2 = 0028、T3 = 0029、T4 = 0030、T5 = 0031、T6 = 0032、T7 = 0033（第 3 轮没有新增任务）。
2. 后移到 P4（理由见设计文档第 3 节）：用户批量导入任务（P1 以 `BatchCreateUsers` ≤ 100 替代）、审计 / 登录日志导出（P1 以游标查询替代）、资源授权的表与 API（P1 只冻结模型）、审计哈希链。
3. 资源授权、菜单与套餐不入库：菜单 / 角色模板 / 套餐为 iam 内嵌的平台目录，平台级表只剩 `tenant`；内置角色的权限由目录同步任务写入 `role_permission`（第 2 轮改动）。
4. 内部方法命名：模板中的 `LookupAccessKey` 被 api-linter 判为 Get 的同义词，改为 `ResolveAccessKey`；`Login` / `Logout` 与少量自助接口按 api-linter 行内豁免（理由写在 proto 注释中）。
5. 范围扩大（第 3 轮）：按所有者决定修订 SEC-41；按 TEST-37 在本次契约冻结中一并提交事件样例与 api 模块解码测试（原计划未列）。
6. **登记的规范偏差**（所有者决定或本设计登记，均有截止阶段）：

| 偏差条目 | 内容与理由 | 补偿 / 处理 | 截止 |
|---|---|---|---|
| SEC-43 管理员 MFA | 所有者选 Q1 方案 b：P1 不做 TOTP；TOTP 的绑定、恢复与重置流程放进 P1 会推迟身份根与全部业务服务的开工 | 平台租户登录 IP 白名单强制（客户端 IP 按可信代理规则还原）、平台租户更严的锁定 / 验证码 / 会话边界与 Valkey 故障时拒绝登录、平台管理员登录与失败告警、`padm` 操作全量审计并在平台租户存副本、`platform_super_admin` 不可经 API 分配、平台租户不开放应用（设计文档第 14 节） | P4 |
| TEST-40 e2e 清理 | 注销 saga 在 P4，P1 e2e 无法经 saga 清理（所有者已定 Q5） | 「停用租户 + 测试专用租户编码前缀」过渡 | P4 |
| AGENTS.md §6 / API-121 每个 RPC 声明权限码 | `Logout` 与 `AccountService` 5 个方法只作用于调用者本人，任何已登录用户（包括没有角色的用户）都必须能执行，用权限码表达会要求把它加进每个角色、漏配即无法注销 | `principal_types: [USER]` + biz 只取主体本人；规范修订列遗留 N-12 | P1 内另起改动修订规范 |
| DoD §5.5 Helm 模板 | 仓库尚无 Helm Chart，总体设计把「Helm 全量」放在 P5 | P1 以 compose 为部署基线，设计文档给出 Chart 所需的探针、资源、副本数与密钥清单（遗留 N-15）；SLO 规格与手写燃烧率告警仍在 T7 交付 | P5 |

**第 2 轮评审处理**（3 个 blocker 与全部 major 已修正，minor 基本采纳）：

| 评审意见 | 处理 | 落点 |
|---|---|---|
| 内部 RPC 调用身份与 grpcx 透传冲突（安全 / API blocker） | 采纳方案 A：经 `pkg/iamclient` 清除上游令牌、以自身服务身份调用；每签发方一把密钥，kid 绑定主体类型与服务名（N-4 前移到 P-A1）；iotctl 不持私钥，种子改为 `iam seed demo` | ADR-0027 重写；设计 §9.2、§19 |
| `aggregate_version` 与「丢弃旧版本」矛盾（数据 blocker、安全 / API major） | 采纳：逐事件定义语义，`token.revoked` / `permission.changed` / `app.changed` 取 0、天然幂等 | `events.proto`；设计 §10 |
| `ResolveAccessKey` 对任意服务主体暴露 SK | 采纳：调用方白名单只放行 apigw + biz 复核 + 按调用方计数告警；以服务端白名单代替 `WithStrictServiceScopes`（令牌 Scopes 由签发方自填，不能约束被攻破的签发方）；中长期方案列 Q11 | `internal_service.proto`；设计 §9.2、§14 |
| 代租户与 `CheckTenant` 冲突 | 采纳 `htid` 与 apigw 改写 `tid`；**不采纳**修改 `CheckTenant` / `NewScopeFilter`：`tid` 改写为目标租户后，现有代码在 `p.TenantID == tenantID` 时放行、对平台管理员按 `p.TenantID` 不限范围，无需改动 | ADR-0025 第 7 条；设计 §9.3 |
| 凭据与授权方法未声明主体类型 | 采纳：全部对外方法显式声明，写方法只接受 USER | 全部服务 proto；设计 §9.1 |
| 可授予性不约束目标用户 / 数据范围 | 采纳：数据范围可授予性 + 目标可管理性；删除 `skip_password_change`；`platform_super_admin` 不可经 API 分配；解锁 / 下线 / 吊销只要求数据范围（不会让调用方获得目标身份） | `user_service.proto`、`role_service.proto`；设计 §9.4 |
| 匿名永久锁定与枚举预言机；Valkey 故障 fail open | 采纳：锁定 1 分钟～4 小时自动到期、过验证码阈值后只计验证码正确的尝试、库内锁定只在口令正确后判定、对称 TTL；库内兜底计数、降级限额、平台租户 `UNAVAILABLE` | `security_policy_service.proto`；设计 §6.1、§8.5、§13 |
| `x-iot-client-ip` 可伪造 | 采纳：只在携带 apigw kid 令牌时采信，否则取对端地址并用最严限额 | `auth_service.proto`；设计 §9.3 |
| `cutoff_time` 精度与并发竞态 | 采纳：改为按 sid 与用户授权版本 `uv` 判定，登录 / 刷新 `FOR SHARE` 与版本递增串行 | `events.proto`；ADR-0026；设计 §6.3 |
| 审计 / 事件完整性 | 采纳：NATS 发布权唯一、iam-audit 校验 source / 租户 / 时间、`tenant_id` 必填、广播跳变上限 | `audit_record.proto`；messaging-nats §13；ADR-0028 |
| 两段事务建租户 | 采纳：单事务，删除补偿与巡检 | 设计 §6.6 |
| 管理员 MFA（SEC-43） | 部分采纳：默认方案 b，P1 补偿控制并登记偏差；是否前移 TOTP 由所有者决定（Q1） | 设计 §3、§14 |
| 模板摘要无存放处 | 采纳：`catalog_version` + 目录同步入库 | 设计 §5.3 |
| 权限与版本读取一致性 | 采纳：REPEATABLE READ 同一快照、只走主库 | 设计 §5.3 |
| 平台审计看不到代租户操作 | 采纳方案 a：跨租户副本（确定性 ID，保留时间前缀） | 设计 §6.7；`audit_service.proto` |
| AK 缓存与 pv 递增导致 401 | 采纳变体：应用主体 `pv=0`（authz 对 `version ≤ 0` 不做版本比较，`ObserveVersion` 照常清缓存），删除响应中的 `perm_version` | `internal_service.proto`；设计 §9.3 |
| core 订阅重连丢消息 | 采纳：重连 / slow consumer 时 Purge，`pkg/mq` 钩子列入 P-A1 | ADR-0026；messaging-nats MQ-19 |
| 令牌 orgs 过大；部门变化递增 pv | 采纳：令牌不含展开结果、`orgs` ≤ 50、`custom_departments` ≤ 50；部门变化只递增 `org_tree_version` | `role_service.proto`、`department_service.proto`；设计 §5.2、§8.4 |
| 写偏斜 | 采纳：`tenant_setting`、`iam_user`、`app` 行锁约定与并发集成测试 | 设计 §5.3、§17 |
| DEK 与业务事务混用 | 采纳：`db_dek` 独立池、事务外加密 | 设计 §8.3 |
| 应用主体 ID 不一致 | 采纳：统一为应用 UUID；PG-15 与 principal 注释修订列 N-8 | 设计 §8.2、§8.4 |
| 任务拆分低估依赖 | 采纳：注册钩子、T2 前置、文件归属去重、拆 P-A1 / P-A2 | 设计 §19 |
| minor | 采纳：`request_id` 补齐 13 个请求、`roles` 改 OPTIONAL、subject 与注释修正、MQ-44 / §13 登记、定长 MAC 与一钥一用、未知租户编码对称处理、区间查询、软删除影响面、停用租户不逐用户吊销、DOMAIN 对账契约、`last_login_*` 不递增 revision、负责人处理、bootstrap 语义、break-glass 解锁、口令最小长度 12 + 弱口令表 + 历史；部分采纳：保留字符类别与 90 天过期默认值（等保取舍，设计 §14 说明）；SEC-41 条文修订（第 3 轮按 Q7 决定完成） | 各 proto；设计各节 |

**第 3 轮处理**：第 3 轮（第 2 轮复审：安全、数据、API、计划四方，共 26 个 major、约 30 个 minor，无 blocker）处理。major 全部修正，未反驳；minor 全部采纳（个别以登记已知缺口的方式处理）。重复意见合并列出（安全 / 数据 / API 三方都指出的 `app.changed` 广播矛盾、安全与 API 都指出的 `tenant_viewer` 模板）：

| 来源与级别 | 评审意见 | 处理 | 落点 |
|---|---|---|---|
| 安全 major | 库内锁定只在口令正确后判定，形成口令正确性预言机（Valkey 故障、锁标记丢失、失败窗口长于锁定时长） | 采纳全部 4 点：库内锁定期内不论口令对错都返回 `LOGIN_FAILED`（照常 argon2id、不签发）；`ACCOUNT_LOCKED` 只由口令校验前的 Valkey 锁标记产生；写锁的同一步清零 Valkey 与库内计数，锁定只由 `locked_until` / `lk` 决定，锁定期内不计数；Valkey 不可用时改用对称的进程内计数，`AFTER_FAILURES` 达阈值才 `UNAVAILABLE`；补「Valkey 故障 / `lk` 丢失时对错口令响应一致」用例 | 设计 §6.1、§8.5、§13、§14、§17；`auth_service.proto`、`security_policy_service.proto`、`errors.proto` |
| 安全 major | ADR-0027「影响面限于自身」不成立：grpcx 透传的用户 / `padm` 令牌可被重放到 iam，并可伪造 `x-iot-client-ip`；authz 默认对无 Scopes 的服务主体放行 | 采纳方案 (a)：iam 专用受众 `iot-internal-iam`（apigw 按目标服务签发受众，`pkg/iamclient` 用独立 TokenSource），透传令牌受众不符即拒，客户端信息只在 apigw kid + 正确受众的令牌伴随时采信；第 (2) 点如实登记为剩余风险并列 N-13（各服务启用 `WithStrictServiceScopes` 与按调用方白名单）；改正 ADR-0027 正面影响、D7、Q4 | ADR-0027 第 5 条与影响；设计 D7、D8、§9.2、§9.3、§11、§14、Q4；`internal_service.proto`、`auth_service.proto` |
| 安全 major | 客户端 IP 还原规则缺失（XFF 取最左值可伪造；不可信来源的对端地址仍参与白名单判定） | 采纳：apigw 只按 RemoteAddr + 可信代理 CIDR 从 XFF 自右向左取第一个不可信地址、转发前删除 `x-forwarded-*`；iam 不读 XFF，不可信来源的对端地址只用于限流、不参与白名单（配置了白名单即 `LOGIN_IP_DENIED`）；规范补充列 N-16 | 设计 §6.1、§9.3、§17、N-7、N-16；`auth_service.proto` |
| 安全 major | 目标可管理性未覆盖应用，低权限应用管理员可为高权限应用签发 SK | 采纳：CreateAccessKey、RotateAccessKey、DeleteAccessKey、UpdateApp（任何字段）、EnableApp、DeleteApp 要求应用有效权限与数据范围被调用方覆盖，不可见返回 `APP_NOT_FOUND`；补安全用例 | 设计 D13、§9.4、§17；`app_service.proto` |
| 数据 major | 签发路径在 READ COMMITTED 下可能签出「新 pv + 旧数据范围」 | 采纳方案 (b)：登录 / 刷新先读 `perm_version` 再读角色与数据范围（交错只会得到会被判陈旧的旧 pv）；补并发用例 | 设计 §5.3、§6.1、§6.2、§17；ADR-0026 第 4 条 |
| 数据 major | `ExpandDepartments` 结果与 `org_tree_version` 不同快照 | 采纳：`REPEATABLE READ` 只读事务同一快照；补并发用例 | 设计 §5.3、§8.4、§9.2、§17；`internal_service.proto` |
| 数据 major | 「最后一个系统管理员」、`DeleteRole` 与绑定、`DeleteDepartment` 与调入用户的写偏斜 | 采纳：`DisableUser` / `DeleteUser` / `AssignUserRoles` 纳入租户级串行；引用的 `role` / `department` 行 `FOR KEY SHARE`，删除方 `FOR UPDATE`；补并发用例 | 设计 §5.3、§17 |
| 数据 major | 未规定锁顺序，刷新与禁用 / 改密、登录挤下线与刷新存在死锁环；登录 `FOR SHARE` 再 UPDATE 会锁升级死锁 | 采纳：全局锁顺序 `tenant_setting` → `role` / `department` → `iam_user` → `session` → `app`；刷新先无锁读 session 再按序加锁；登录统一 `FOR UPDATE`；同步改正 ADR-0026 的措辞 | 设计 §5.3、§6.1、§6.2、§6.3；ADR-0026 第 3、4 条 |
| 数据 major | 跨租户副本的 `actor_tenant_id` 未校验，可向任意租户写入伪造审计 | 采纳：`actor_tenant_id` 只能为空、等于 `tenant_id` 或等于平台租户，否则进 DLQ；副本只写平台租户 | 设计 §6.7、§10；ADR-0028 第 5 条；`audit_record.proto` |
| 数据 major | `occur_time` 7 天下限与 DLQ 14 天重放窗口冲突 | 采纳：下限放宽到 30 天（配置下限 15 天） | 设计 §6.7、§10、§11、§13；ADR-0028；`audit_record.proto` |
| 数据 major | 「发布权唯一」与 data-api 重放冲突；授权表缺 `dlq.*` 与 leader KV | 采纳：data-api 登记为唯一重放例外（授 `dom.>` / `audit.>`，显式拒绝两个广播 subject），说明它与防伪造论证的关系并登记剩余风险；授权表补 `dlq.{svc}.>`、leader KV | messaging-nats 第 13 节；设计 §10、§14 |
| 数据 / API / 安全 major（合并） | apigw 以 core 订阅 `app.changed` 与 MQ-19「例外只有一项」矛盾 | 采纳方案 (a)：`app.changed` 作为第二项受控例外写入 MQ-19、第 9 节消费者表与 ADR-0026（第 9 条），apigw 重连 / slow consumer 时清空 AK 缓存，60 秒 TTL 兜底 | messaging-nats MQ-19、第 9 节；ADR-0026；设计 §6.4、§9.3、§10；`events.proto` |
| 数据 major | 租户状态事件只写「可」按版本去重，重投的旧 `disabled` 会无限期封禁 | 采纳：改为「必须」，apigw 存 `(state, aggregate_version)` 只接受更大版本；data 同样适用；列入 N-7 | 设计 §6.3、§9.3、§10；ADR-0026 第 10 条；`events.proto` |
| API major | 资源消息「Create 必填」字段无 `IGNORE_IF_ZERO_VALUE`，Update 无法部分更新 | 采纳：User / Role / App / Tenant / Department / SecurityPolicy / RateLimit 的相关字段加 `IGNORE_IF_ZERO_VALUE` 或去掉零值必然违规的规则（`min_len: 1`、`min_items: 1`、`not_in: [0]`），Create 必填由 biz 判定；用 protovalidate v1.4.0 实测 7 个只带单字段的 Update 请求全部通过、非法登录名仍被拒；`api-design.md` 模板修订列 N-12 | 各资源 proto；设计 §9.1、§17 |
| API major | UserService 注释把解锁、强制下线纳入目标可管理性，与设计相反 | 采纳：服务注释与两个方法注释改为只要求数据范围 | `user_service.proto` |
| API major | 版本跳变上限无法用现有 authz 接口实现 | 采纳：P-A1 新增 `Authorizer.ObserveVersionBounded`（无基准时只清缓存、不提升版本），P-A1 文件归属加 `pkg/authz/{authorizer,scope}*.go` | 设计 §6.5、§10、§19；ADR-0026 第 7 条；messaging-nats MQ-19 |
| API major | 跨租户副本的 `AuditLog.tenant` 在表中无对应列 | 采纳：`audit_log.origin_tenant_id`（+ 部分索引），副本各列取值写定，`ListAuditLogs` 可按 `tenant` 过滤 | 设计 §6.7、§8.1、§8.2；ADR-0028；`audit_service.proto` |
| API major | `Logout` 与 `AccountService` 无权限码，违反 AGENTS.md §6 / API-121 且未登记 | 采纳方案 (a)：登记为偏差（见本节第 6 条），规范修订列 N-12 | 设计 §9.1；本记录 |
| 计划 major | `server/`、`cmd/` 装配代码没有模块内测试落点，T1 无法单独通过 cover-diff | 采纳：T1 拥有 `server/server_integration_test.go`，T2～T6 各自追加 `register_<domain>_integration_test.go`；注明 `test/integration/iam` 不计入 cover-diff | 设计 §16、§17、§19 |
| 计划 major | T2 / T3 循环依赖（安全策略、tenant 仓储、功能开关） | 采纳：tenant 只读仓储、`SecurityPolicy` 读模型与边界合并、功能开关判定移到 T1 | 设计 §19 |
| 计划 major | T4 写 `login_log` 依赖 T6 才接入的 partman | 采纳：partman 装配与 `PartitionSpec` 移到 T1，T6 只验证保留期与告警；`register_<domain>.go` 钩子可返回 `app.Component`，`components.go` 只汇总 | 设计 §16、§19 |
| 计划 major | P-A2 依赖 P-A1 的 `htid` 未写出 | 采纳：P-A2 依赖改为 P-A1，依赖图补边 | 设计 §19 |
| 计划 major | 共享文件归属冲突（service 公共辅助、`interfaces.go` 与 mock、InternalService、JWKS、cmd 注册、弱口令表） | 采纳 6 项：公共辅助归 T1；端口按子领域分文件、mock 分文件生成；InternalService 由 T1 定义、各任务补 `internal_<method>.go`；JWKS 归 T1；T1 提供 `cmd_bootstrap.go` / `cmd_dek.go` 桩并在 main 注册；弱口令表移到 `internal/data/weakpw/` | 设计 §16、§19 |
| 计划 major | TEST-37 事件样例无人认领 | 采纳：本次在 api 模块提交 11 个样例与 `TestEventSamples`（缺样例或未登记即失败，只生成缺失文件、不覆盖历史样例） | `api/events_sample_test.go`、`api/testdata/events/`；设计 §17 |
| 计划 major | Helm 与 SLO 无任务认领、未登记偏差 | 采纳：SLO 规格与手写燃烧率告警归 T7（Sloth 工具链 N-6 → P5）；Helm 登记为 DoD §5.5 偏差，截止 P5（N-15） | 设计 §15、§18、§19；本节第 6 条 |
| 安全 minor | 登录事务未在锁内复核状态 | 采纳：`FOR UPDATE` 后复核 `state`、`deleted_at`、`password_hash`、`locked_until` 与租户状态；补「登录与禁用 / 重置口令交错」用例 | 设计 §6.1、§17 |
| 安全 minor | break-glass 解锁不清 Valkey 锁标记 | 采纳：与 `UnlockUser` 共用 biz 端口，删除 `lk` / `lf`，Valkey 不可达时明确提示并非零退出 | 设计 §4、§8.5 |
| 安全 minor | 租户自定义策略泄露编码是否存在 | 采纳：改为「默认策略下不可区分」，登记已知缺口，提供 `allow_tenant_login_policy_override=false` 选项 | 设计 §6.1、§8.5、§11、§14；ADR-0025 第 2 条 |
| 安全 / API minor（合并） | `tenant_viewer` 写成 `*:*:read` 有歧义且无法被 `tenant_admin` 覆盖 | 采纳：逐模块列举，增加模板覆盖关系的目录单测 | 设计 §9.5 |
| 安全 minor | padm 是否豁免目标可管理性未明确 | 采纳：padm（含代租户）豁免覆盖与数据范围判定，`USER_PROTECTED` 仍适用；越权矩阵加用例 | 设计 §9.4、§17；`user_service.proto`、`app_service.proto` |
| 安全 minor | `ChangeExpiredPassword` 缺少流程规定 | 采纳：复用 Login 完整流水线，只在口令过期或需改密时受理，否则 `LOGIN_FAILED`；补安全用例 | 设计 §6.1、§17；`auth_service.proto` |
| 数据 minor | 建租户失败留下孤儿 DEK | 采纳：事务外预查编码，承认孤儿 DEK 并由 `iam dek rewrap` 清理（新指标），改正「不需要补偿」的措辞 | 设计 §6.6、§8.3、§15 |
| 数据 minor | RLS 下读不到他租户行；未校验 `id` = `ce-id`；引用了不存在的「MQ-33 方案 ②」 | 采纳：mismatch 判定改为「插入未生效且本租户查不到」；校验 `id` = `ce-id`；MQ-32 表新增「只追加写入」一行并修正引用 | 设计 §6.7、§10；messaging-nats MQ-32 |
| 数据 minor | 审计 ID 时间与分区键月末可能跨分区 | 采纳：`pkg/audit` 用同一次时钟读数生成 ID 与 `occur_time`；`GetAuditLog` 按 ID 时间 ±1 天查询 | 设计 §6.7、§19 P-A2；ADR-0028；`audit_record.proto`、`audit_service.proto` |
| 数据 minor | platform-design「后三类前缀」被新行打乱 | 采纳：`iot:iam:*` 移到单一属主组，共用前缀直接列名 | `platform-design.md` §5.5 |
| 数据 minor | AK 时序图仍写「读 perm_ver」 | 采纳：改为读应用、密钥、绑定、负责人部门、租户状态与 `open_api` | 设计 §6.4 |
| API minor | errors.proto 注释未同步 | 采纳：`ACCOUNT_LOCKED`、`PASSWORD_POLICY_VIOLATED`（`weak_password`、`reused`）、`PERMISSION_NOT_GRANTABLE`（metadata `check`）；重新生成 error-codes.md | `errors.proto`；设计 §9.4、§9.6 |
| API minor | P-A2 未定义审计操作者映射与计数规则 | 采纳：`Entry.Actor` 可显式传入、`system:*` 映射、认证类匿名方法以被认证用户为操作者；级联变更每资源一条、幂等无操作不记 | 设计 §19 P-A2；ADR-0028 第 2、4 条 |
| API minor | 租户关闭 `open_api` 后 AK 仍可用 | 采纳：`ResolveAccessKey` 增加 `open_api` 判定；关闭时发布租户级 `app.changed`（新增枚举值 `CHANGE_TENANT_APPS_DISABLED`，兼容性新增） | `internal_service.proto`、`events.proto`；设计 §6.4、§9.2、§9.3 |
| API minor | apigw 封禁表无法重建，N-9 推迟到 P2 | 采纳：N-9 前移到 T3（`InternalService.ListTenantStates`，兼容性新增，调用方 apigw、data） | 设计 §9.2、§9.3、§10、§19 |
| API minor | SELF 的 `created_by` 比较值与 PG-15 格式不一致；`service:` 与 `system:` 不一致 | 采纳：比较值为「类型前缀:ID」，P-A1 新增 `authz.CreatedBy(p)` 并让 `ScopeFilter.CreatorID` 带前缀；服务主体统一为 `system:<svc>`，N-8 补登 | 设计 §8.2、§8.4、§19、N-8 |
| API minor | ADR-0027 kid 策略把 DEVICE 主体排除在外 | 采纳：改为「每个 kid 登记允许的主体类型集合」，接入层 DEVICE 签发方随 P2 登记 | ADR-0027 第 3 条；设计 §9.2、§11 |
| API minor | 审计查询「缺省 24 小时」与「必带」矛盾 | 采纳：统一为可选、缺省 24 小时、范围 ≤ 31 天 | `audit_service.proto` |
| API minor | 菜单目录缺 `iam:menu:read` 节点，「密钥管理」覆盖不了 4 个权限码 | 采纳：`iam:menu:read` 作为根节点隐式权限并在对账测试中显式豁免；访问密钥拆为页签 + 3 个操作 | 设计 §9.5 |
| API minor | `DomainEvent.aggregate_version` 注释无条件「据此丢弃」 | 采纳：改为「大于 0 时可按版本去重，为 0 时不得按版本丢弃，以各载荷注释为准」 | `domain_event.proto` |
| 计划 minor | e2e 无收口项 | 采纳：新增 N-14（apigw 实现任务交付，前置 T7，验收含 Q5 清理方式）；T7 在 `make e2e` 就绪检查加入 iam | 设计 §17、§19、N-14 |
| 计划 minor | T7 文件归属缺 observability.md、test/go.mod；`deploy/**` 等整目录独占与并行冲突 | 采纳：补齐，并把 deploy、Makefile、configs 改为按文件 / 段落归属 | 设计 §19 |
| 计划 minor | 过期访问密钥清理无人认领 | 采纳：归 T5，复用 leader `cleanup.iam` | 设计 §19 |
| 计划 minor | 记录中缺 `make ci` 证据 | 采纳：提交前已在暂存全部改动后执行 `make ci`、`make lint-breaking`、`make check-generated` 与 `check-change-record.sh --staged`，结果见 2.3 | 本记录 2.3 |

**所有者决定**（2026-11-09）：Q1 选方案 b（SEC-43 偏差，见第 6 条）；Q7 接受「代数 + HMAC」并修订 SEC-41；Q12 P1 三员由平台超级管理员代租户开通、租户内自助开通放 P4；Q2 沿用现行 PG-03；Q5 e2e 用「停用租户 + 测试专用编码前缀」过渡；Q10 编号确认；Q4、Q11 按当前方案并登记为已知风险。ADR-0025～0028 保持「提议」，由所有者后续评审。设计文档第 20 节已把这些问题标为「已定」。

### 2.3 验证结果

在 worktree `.worktree/iam-design`（分支 `feat/iam-design`，基于 `243bc37`）执行（第 3 轮修订后重新执行）：

| 命令 | 结果 |
|---|---|
| `make proto` | 成功；「reason 全局唯一（56 个）」，重新生成 `docs/api/error-codes.md`；再次执行后 `api/gen` 与 `docs/api/error-codes.md` 无差异（生成幂等） |
| `make lint-proto` | 通过：buf lint、buf format、api-linter 0 问题、errcodes 一致 |
| `make lint-breaking` | 通过（退出码 0） |
| `make docs-lint` | 通过（退出码 0）：markdownlint 94 个文件 0 问题；Mermaid 158 个图渲染通过；改动记录与 ADR 命名、编号检查通过 |
| `cd api && go test -count=1 ./... && go vet .` | 通过（含 `TestEventSamples`：11 个样例全部解码，登记与样例一一对应） |
| `cd api && golangci-lint run ./...` | 0 问题 |
| protovalidate v1.4.0 实测（`tmp/` 下临时程序，已删除） | UpdateUser / UpdateRole / UpdateApp / UpdateSecurityPolicy（`password_policy.history_count`）/ UpdateAccount / UpdateTenant / UpdateDepartment 只带单个字段均通过；非法登录名仍报 `user.username` 违规 |

提交前门禁（`git add -A` 暂存全部改动后执行，2026-11-09）：

| 命令 | 结果 |
|---|---|
| `make ci` | 通过（退出码 0），各环节如下 |
| 其中 `lint-go` | 7 个模块（api、apps/iotctl、pkg、protocol、sdk/device-go、test、tools）golangci-lint 均 0 issues |
| 其中 `lint-proto` | 通过：reason 全局唯一，`docs/api/error-codes.md` 与 proto 一致 |
| 其中 `lint-arch` / `lint-ci` / `lint-tidy` | 模块架构约束通过；actionlint 通过；7 个模块 `go mod tidy -diff` 无差异 |
| 其中 `docs-lint` | markdownlint 94 个文件 0 问题；Mermaid 158 个图（66 个文件）渲染通过；改动记录与 ADR 命名、编号检查通过 |
| 其中 `test` | 全部模块 `-race -shuffle` 通过（api 模块含 `TestEventSamples`），无 FAIL |
| 其中 `test-scripts` | `check-change-record.sh` 自测 17 项全部通过 |
| 其中 `cover-check` | pkg 覆盖率 96.14%（≥ 80%）；protocol 与各 biz 无可统计代码，跳过 |
| 其中 `cover-diff` | 相对 main 没有可统计的变更语句（本次只有生成代码与测试），跳过 |
| 其中 `secrets` | gitleaks 未发现泄露 |
| `make lint-breaking` | 通过（退出码 0） |
| `make check-generated` | `make proto` 后工作区与暂存区无差异（`git diff --exit-code -- api/gen docs/api/error-codes.md` 通过，生成幂等）；第二步「无未提交生成文件」因生成文件只暂存、尚未提交而报错，属预期，提交后即满足 |
| `./scripts/check-change-record.sh --staged` | 通过：已新增改动记录 `docs/0024-iam-design-and-contracts.md` |

### 2.4 遗留问题与后续事项

- 设计文档第 20 节：Q3（PG-27 解释）、Q6（`request_id` 去重位置，随 apigw 设计）、Q8、Q9 待架构组；ADR-0025～0028 待所有者评审（保持「提议」）。其余 Q 已定。
- 设计文档附录 A 遗留事项 N-1～N-16，其中规范修订类（N-8、N-12、N-16）另起改动；N-13（各业务服务收敛服务主体放行与令牌透传）须在 product / device / pki 设计中落实；N-14（iam e2e）由 apigw 实现任务交付；N-15（Helm）P5。
- 已登记的规范偏差（第 2.2 节第 6 条）：SEC-43 截止 P4、TEST-40 截止 P4、API-121 / AGENTS.md §6 自助方法待规范修订、DoD §5.5 Helm 截止 P5。
- 已知风险（所有者确认）：Q4（apigw 被攻破可签任意用户主体；业务服务之间的令牌透传重放与服务主体默认放行）、Q11（SK 明文交给 apigw）；另有 data-api 作为重放方的发布权、租户自定义登录策略可区分租户编码（设计文档第 14 节「已知缺口」）。
- TEST-37：本次只为 iam 新增的 11 种 ce-type 提交样例；P0 已定义的 `iot.device.*` 等事件类型的样例随各自服务的实现任务补齐（`TestEventSamples` 的登记表随之扩充）。
- 实现任务编号：P-A1 0025、P-A2 0026、T1 0027、T2 0028、T3 0029、T4 0030、T5 0031、T6 0032、T7 0033（已确定）。
