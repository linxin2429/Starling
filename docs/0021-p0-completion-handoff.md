# 0021 项目交接：P0 完成后的进度、待决事项与 P1 起步

| 项目 | 内容 |
|---|---|
| 编号 | 0021 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 + 技术验证（已完成），P1 未开始 |
| 状态 | 已完成 |
| 关联 | [0004 项目交接](0004-project-handoff.md)（被本文取代）；0005～0020；`docs/architecture/platform-design.md`；`AGENTS.md` |

> **接手者请先读**：
>
> 1. `AGENTS.md`：强制规则，包括改动记录、提交方式、Mermaid、多模块约定、worktree 与临时文件位置。
> 2. 本文第三章：P0 的完成情况、需要仓库所有者决定的事项、按类别汇总的遗留问题、P1 起步方式。
> 3. [0019 P0 总验收](0019-p0-acceptance.md) §2.4：逐条对照验收标准的报告与证据。
> 4. `docs/architecture/platform-design.md`：已批准的总体设计。
>
> 本文是截至 2026-11-08 的完整交接，取代 [0004](0004-project-handoff.md) 中的进度与待办部分；0004 第三章中仍然有效的背景信息（所有者的历次决策、§3.5.3 待确认约定、P1–P10 阶段表）在本文中引用或重述。后续进度以 `docs/` 下编号最大的改动记录为准。

## 一、计划

### 1.1 背景与目标

仓库所有者要求「更新本次任务的 handoff 文档」。「本次任务」指从 0004 交接之后到 P0 完成的全部工作：0005（worktree 与临时文件约定）、0006～0019（P0 剩余任务与总验收，由多代理流水线并行完成）、0020（P0 审计收尾）。

目标：形成一份可以直接据以进入 P1 的交接文档，覆盖：

- P0 每个任务的产出、提交与验证情况；
- 新增的基础库、工具、命令与文档的索引，避免接手者重复造轮子；
- 四项技术验证与 ADR-0023 的结论摘要；
- 需要仓库所有者决定的事项；
- 各改动记录「遗留问题」的汇总，按类别与落地阶段归档，不遗漏；
- 环境要点与踩坑记录（含本轮新增的）；
- P1 的前置条件与推荐起步方式。

### 1.2 范围

- **做**：
  - 新建本交接文档；
  - 在 0004 文首加一行指向本文的提示（不改动 0004 的其他内容）；
  - 在 CHANGELOG 中追加条目。
- **不做**：任何功能开发与规范修改。

### 1.3 方案要点

- 内容来源：0006～0020 各改动记录的「实际改动」与「遗留问题」、ADR-0019～0023、0019 的验收报告、P0 完整性审计结果、多代理流水线中各任务的偏差与遗留说明，以及仓库实际状态（`git log`、`make help`、各模块 `go.mod`）。
- 遗留问题统一编号（L-xx），每项注明来源记录与落地阶段，便于后续改动记录引用。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |
| 文档 | 新增本文；0004 文首新增一行提示；CHANGELOG |

### 1.5 风险与回滚

只涉及文档，没有运行风险。回滚时删除本文件，并撤销 0004 与 CHANGELOG 的改动即可。

### 1.6 验证方式

`make docs-lint` 通过；`make ci` 通过；`git status` 干净；不存在残留的 worktree 与分支。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0021-p0-completion-handoff.md` | 本交接文档 |
| 修改 | `docs/0004-project-handoff.md` | 文首增加「已被 0021 取代」的提示 |
| 修改 | `CHANGELOG.md` | 追加交接条目 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `make docs-lint`、`make ci` 通过（结果见本次提交）。
- `git worktree list` 只有主检出；`git branch` 只有 `main`；`./tmp` 已删除。

### 2.4 遗留问题与后续事项

见第三章 3.6、3.7。

## 三、交接内容

### 3.1 接手顺序与关键位置

| 顺序 | 位置 | 说明 |
|---|---|---|
| 1 | `AGENTS.md` | 仓库最高优先级约定。`CLAUDE.md` 通过 `@AGENTS.md` 引用它 |
| 2 | 本文 | 进度、待决事项、遗留问题 |
| 3 | [0019](0019-p0-acceptance.md) §2.4 | P0 验收报告（逐条证据） |
| 4 | `docs/architecture/platform-design.md` | 总体设计。§4、§5.5、§5.7、§5.8 已按 P0 的验证结论修订 |
| 5 | `docs/protocol/device-protocol-v1.md` | 设备接入协议规范（connector、processor、SDK、simulator 的唯一依据） |
| 6 | `docs/standards/README.md` | 18 篇开发规范的索引（规则有编号：GO-、API-、PG-、TD-、MQ-、SEC-、CFG-、LOG-、OBS-、TEST- 等） |
| 7 | `docs/adr/README.md` | ADR-0001～0023 的索引。**下一个 ADR 编号是 0024** |
| 8 | `docs/ops/` | 本地环境、iotctl、容器镜像、基础设施 runbook |
| 9 | `docs/0006`～`0020-*.md` | 各任务的计划、实际改动、偏差与遗留 |
| 仓库外 | `/home/dengxinlin/.claude/projects/-home-dengxinlin-workspace-iot-platform/memory/` | Claude 会话记忆（决策与工作规则摘要） |

**编号**：下一个改动记录编号是 **0022**（`make next-change-id`），下一个 ADR 编号是 **0024**。

### 3.2 仓库所有者的决策与要求

0004 §3.2 的第 1～11 项仍然有效（从 0 到 1 的完整后端、可生产运行、大公司规范、微服务、自研 mochi 接入网关、扩展模块全选、TDengine、Mermaid、标准可观测栈、百万级在线、GitHub Actions、AGENTS.md、改动记录、多模块、一个任务一个提交、只做本地提交不推送、提交身份）。本轮新增：

| # | 要求 / 决策 | 落地位置 |
|---|---|---|
| 12 | git worktree 统一放在仓库根目录 `.worktree/`；临时文件统一放在 `./tmp/`，禁止写系统 `/tmp` | AGENTS.md §2.5（0005）；测试类目标的 `TMPDIR`（0020） |
| 13 | 「完成 P0」：按依赖关系用多代理流水线并行完成 P0 剩余全部任务（含四项技术验证） | 0006～0019 |
| 14 | 更新本次任务的 handoff 文档 | 本文 |

所有者在本轮**没有**对以下事项表态，仍按原定方案执行：LwM2M、GB28181 技术验证照常在 P0 完成（未采纳「推迟到 P6 / P9」的建议）。

### 3.3 P0 完成情况

**结论**：设计文档 §10 的 P0 验收标准全部满足（证据见 0019 §2.4）；只读的完整性审计没有发现 blocker，审计发现的可机械修正项已在 0020 处理。

**提交历史**（分支 `main`，全部为本地提交，未推送；每个提交恰好新增一份改动记录）

| 提交 | 改动记录 | 内容 |
|---|---|---|
| `02633b4` | 0005 | worktree 放 `.worktree/`、临时文件放 `./tmp/` 的约定 |
| `2f83e16` | 0011 | `pkg/authz`、`pkg/egress`、`pkg/ratelimit`；ADR-0023 |
| `6c7b08b` | 0007 | `pkg/db`、`pkg/cache`、`pkg/pagination`、`pkg/testutil` |
| `10675ff` | 0006 | 本地全栈 compose 与冒烟验证 |
| `e11a023` | 0010 | `pkg/crypto`、`pkg/authn` |
| `d1eca8c` | 0012 | GitHub Actions、协作模板、`diffcover`、git-cliff、actionlint |
| `11ae8db` | 0014 | 设备接入协议规范 v1 |
| `9f25979` | 0013 | 质量门禁加固（路径限定 lint 规则、按服务 biz 覆盖率、`errcodes`、日志采样、生产默认密钥拒绝启动、改动记录钩子误拦） |
| `f6d4391` | 0015 | 技术验证② LwM2M（ADR-0021） |
| `080a8f3` | 0009 | `pkg/mq`（含 outbox、inbox）、`pkg/leader` |
| `dc7c5c6` | 0008 | `pkg/tdx`、技术验证④（ADR-0019） |
| `ca49446` | 0016 | 技术验证③ GB28181（ADR-0022） |
| `fff129b` | 0018 | 统一 Dockerfile、`scripts/docker-build.sh`、`apps/iotctl`、`make seed` / `make e2e` |
| `22294eb` | 0017 | 技术验证① mochi（ADR-0020） |
| `3cc3b00` | 0019 | P0 总验收：示例服务 obsdemo、`make verify-obs`、验收报告 |
| `403ac75` | 0020 | P0 审计收尾：`lint-tidy`、测试 `TMPDIR`、设计文档对齐 |
| （本次） | 0021 | 本交接文档 |

提交顺序与编号不一致是因为 0006～0019 并行开发、按完成先后串行合并；编号在开工前预分配。

**质量状况**（截至 `403ac75`）

| 项 | 结果 |
|---|---|
| `make ci` | 通过：lint（6 个工作区模块 + tools；golangci-lint、buf、api-linter、errcodes、archcheck、actionlint、lint-tidy）、docs-lint（139 个 Mermaid 图）、`-race` 单测、脚本自测 17 项、覆盖率门禁、gitleaks |
| 覆盖率 | `pkg` 合计 96.10%（门禁 80%）；0019 时变更行覆盖率 85.40%（门禁 80%） |
| `make test-integration` | 6 个模块、42 个包全部通过（审计时在 `TMPDIR=./tmp` 下执行） |
| 全栈验收（0019） | `make up` 17 个常驻服务 healthy；`make smoke` 21 项、`make verify-obs` 15 项、`make e2e` 全部通过；`make build`、`make docker` 通过 |
| `make license-check` | 通过 |
| `make vuln` | **未能执行**：本机访问 `vuln.go.dev` 返回 EOF（见 L-40） |
| GitHub Actions | **从未实际运行**：仓库未推送（见 3.6） |

**仓库现状**

```text
iot-platform/
├── AGENTS.md  CLAUDE.md  README.md  CONTRIBUTING.md  SECURITY.md  CHANGELOG.md  Makefile  cliff.toml
├── .github/   workflows/{ci,release}.yml  actions/  dependabot.yml  CODEOWNERS  PR / Issue 模板
├── go.work    use: api  apps/iotctl  pkg  protocol  sdk/device-go  test（tools 不加入）
├── api/       [模块] proto/iot/{common,event,testing}/v1 + gen/go、gen/openapi
├── pkg/       [模块] app(+cli) conf log errorx otelx metrics health clock idgen buildinfo principal
│                     grpcx httpx db cache pagination tdx mq(+outbox,inbox) leader
│                     crypto authn authz egress ratelimit testutil internal
├── protocol/  [模块] 仅 doc.go（alink / topic / 签名等在 P1/P2 实现）
├── sdk/device-go/ [模块] 仅 doc.go
├── apps/iotctl/   [模块] kek / jwt / ca / tdengine / migrate / seed / health
├── test/      [模块] e2e/  obsdemo/  cmd/obsdemo/  spike/{tdengine,mqtt,lwm2m,gb28181}/
├── tools/     [独立模块] archcheck covercheck diffcover errcodes protoc-gen-go-errors + 第三方工具
├── deploy/    compose/  docker/  nats/  observability/  postgres/  seaweedfs/  tdengine/  valkey/  zlm/
├── scripts/   check-change-record(.sh, -test.sh)  check-commits  check-mermaid  docker-build
│              install-git-cliff  next-change-id  verify-observability
└── docs/      0001–0021 改动记录  adr/(0001–0023)  architecture/  standards/(18)  protocol/  api/  ops/  templates/
```

`services/` 目录尚不存在（19 个服务全部未开始）；`configs/` 只有 iotctl 相关的示例配置。

### 3.4 已建立的核心机制（接手后直接复用）

0004 §3.3 列出的 `pkg/app`、`pkg/app/cli`、`pkg/conf`、`pkg/errorx`、`pkg/log`、`pkg/grpcx`、`pkg/httpx`、代码生成与模块门禁仍然有效，以下是本轮新增或变化的部分。细节以各包 godoc 与对应改动记录为准。

**数据访问（0007）**

- `pkg/db`：pgx v5 连接池（惰性建连、三类超时经 RuntimeParams 下发、`iot_db_pool_*` 指标、自写追踪器、Checker）；`db.Querier`（即 sqlc 所需的 DBTX，命名受 revive 约束）；`InTx`（ctx 内事务、嵌套加入、40001 / 40P01 退避重试）；`WithTenant` 设置 `app.tenant_id`、`AsPlatform` 设置 `app.bypass_rls`（只有 `allow_platform` 的池接受）；`EnableRLS` 生成 ENABLE + FORCE 与 fail-closed 策略；`MapError`；`Migrator`（goose v3 Provider + 会话锁，生产拒绝 down / redo / reset，`MigrateFunc` 直接接入 `cli.Spec.Migrate`）；`Partman` 与带 leader 钩子的 `Maintainer`。
- `pkg/cache`：Valkey（go-redis v9 UniversalClient，standalone / cluster / sentinel、ACL、TLS、redisotel、`iot_cache_pool_*`）；`Local[K,V]`（otter v2，TTL、`GetOrLoad` 去重加载、NotFound 负缓存、命中率指标）。
- `pkg/pagination`：page_size / skip 规范化；HMAC-SHA256 签名的 page token（offset 或 keyset + 过滤条件哈希，支持密钥轮换）。**校验失败返回公共 reason `INVALID_ARGUMENT` + `field.page_token`**（规范优先，取代 0004 中的 `INVALID_PAGE_TOKEN`）。
- `pkg/testutil`：集中定义测试镜像版本与集成测试辅助（每个测试独立库与 migrator / app / platform 三个账号）。

**时序（0008）**：`pkg/tdx`——多端点 `Config`、`EnsureDatabase` / `EnsureSuperTable`（复合主键）/ `AddColumns`（DESCRIBE 比对）/ `DropTables`、标识符校验、TSL 类型映射、行长预算、`WriteBatch`（STMT2 + `USING … TAGS` 自动建子表、`ErrSchemaMismatch`、瞬时错误重试、`iot_tdx_*` 指标）、强制时间范围与 LIMIT 的查询构造器。只用 `taosWS` / `ws/unified`，`CGO_ENABLED=0`。

**消息（0009）**

- `pkg/mq`：连接（NKey / Creds / TLS、重连指标 `iot_mq_*`、drain）；`EnsureStreams`（设计 §5.4 全部标准 stream，幂等）；subject 构造与 fnv-1a 分区；发布（`Nats-Msg-Id`、CloudEvents 头、traceparent；同步、异步批量、core、Request/Reply）；`Consumer`（app.Component；nil→Ack、`mq.Retry`→NakWithDelay、`mq.Permanent`→DLQ+Term、其他→退避 Nak、MaxDeliver→DLQ+Term）。
- `pkg/mq/outbox`：嵌入 DDL；`Writer.Add(ctx, pgx.Tx, Event)`；`Relay`（选主 + `FOR UPDATE SKIP LOCKED` + 发布 + 标记 + 清理 + 隔离）。
- `pkg/mq/inbox`：**接口为 `Acquire` / `Complete` / `Release`**（取代 0004 中的 `Seen`），Valkey（Lua）与内存两种实现，默认前缀 `iot:ib:`。
- `pkg/leader`：NATS KV 选主、TTL/3 续约、失主取消 ctx、`FencingToken`、按 revision 让出。

**安全（0010、0011、0013）**

- `pkg/crypto`：Keyring（AES-256-GCM 多版本）、KMS（本地 + OpenBao / Vault Transit）、按租户 DEK 的信封加密（`DEKStore` 接口 + 内存实现、带版本密文、KEK 轮换与 `RewrapDEKs` / `Reencrypt`）、argon2id、HMAC、安全随机、常量时间比较。
- `pkg/authn`：Ed25519 JWT（kid、轮换）、JWKS 生成与远程拉取缓存、`UserClaims`；内部主体令牌——**已实现 `grpcx.TokenVerifier` 与 `grpcx.TokenSource`**；AK/SK 签名与 `NonceStore`（Valkey / 内存，前缀 `iot:nonce:`）。
- `pkg/authz`：权限码通配匹配、`RoleProvider`、**已实现 `grpcx.Authorizer`**（租户 + 角色 + perm_ver 缓存、平台管理员旁路、应用主体 Scopes 求交集、`ObserveVersion` / `Invalidate`、可选 `WithStrictServiceScopes`）、`ScopeFilter`、`CheckTenant`（`TENANT_MISMATCH`）。
- `pkg/egress`：目标策略、`Dialer.Control` 按实际 IP 校验、受控 HTTP 客户端（逐跳重定向校验、超时、响应体上限、代理）、通用 `DialContext`、`ValidateURL`、webhook 签名。
- `pkg/ratelimit`：自研 GCRA Lua（ADR-0023，前缀 `iot:rl:`）+ 本地按 key 限流（LRU），统一 `Result`。
- `pkg/conf`：`secret` 标签与 `CheckSecrets`，`prod` 环境下空值 / 已知默认值 / 过短 / 指纹黑名单（`SecretPolicy.DenySHA256`）拒绝启动。
- `pkg/log`：高频路径采样（`app.log.sampling`，ERROR 及以上不采样）。

**HTTP 修正（0019）**：`pkg/httpx` 的 `Metrics` / `AccessLog` / `Tracing` 现在能在 grpc-gateway 路由上得到正确的 route 模板（之前恒为 `unmatched`），`Tracing` 新增 `opts ...otelhttp.Option`。

**示例服务（0019）**：`test/obsdemo` + `test/cmd/obsdemo` 是「一个服务如何接入 app / grpcx / httpx / authn / authz / otelx / metrics / log」的参考实现，首批服务照此装配；自带 `probe` 子命令供 distroless 镜像做 healthcheck。

**工具与门禁（0012、0013、0020）**

- `tools/cmd/diffcover`：变更行覆盖率（`make cover-diff`，合并单元与集成覆盖率）。
- `tools/cmd/errcodes`：reason 全局唯一检查 + 生成 `docs/api/error-codes.md`（`make proto` / `lint-proto` / `check-generated`）。
- `tools/cmd/covercheck`：biz 覆盖率按服务 / 应用分别判定。
- `.golangci.yml`：按路径限定的 forbidigo / depguard 规则——biz 禁 panic、services / apps 禁 `time.Now` / `time.Since`、除 script-runner 外禁 goja、services 禁绕过 egress 的出站。
- `make lint-tidy`：逐模块 `go mod tidy -diff`。
- `scripts/check-change-record.sh`：相对 `merge-base(main)` 已新增记录时放行（修复 amend 与同分支后续提交误拦），`scripts/check-change-record-test.sh` 自测。
- git-cliff：`scripts/install-git-cliff.sh`（固定版本与 SHA-256），`make changelog` / `release-notes`。

**本地环境与运维（0006、0018、0019）**

- `make env / up / up-infra / up-obs / down / ps / logs / clean-data CONFIRM=1 / smoke / verify-obs / seed / e2e`；profile：`infra` / `observability` / `tools` / `demo`。
- 账号：PG 14 个库 × `_migrator` / `_app` / `_platform` / `_ro` + `iot_monitor`；Valkey 按前缀分 ACL 用户；NATS SYS + IOT 账号、每服务一个用户；SeaweedFS 7 个 bucket；口令只在 `deploy/compose/.env`（由 `.env.example` 生成）。
- 多套环境并存：在 `.env` 中改 `COMPOSE_PROJECT_NAME` 与端口（`docs/ops/local-environment.md`）。
- `iotctl`：KEK 初始化 / 轮换 / rewrap / retire、JWT 签名密钥、平台根 CA / 中间 CA（私钥信封加密为 `iot-sealed-key-v1`）、TDengine 建库、migrate 透传、seed 框架、health 探测（`docs/ops/iotctl.md`）。
- 镜像：`deploy/docker/Dockerfile`（多阶段、`CGO_ENABLED=0`、distroless nonroot，只拷贝目标依赖的模块），`make docker SVC=<目标>`；`PUSH=1` 时默认不含 `test/cmd/*`（`docs/ops/container-images.md`）。

### 3.5 技术验证与新 ADR 结论摘要

| ADR | 结论 | 对后续阶段的约束 |
|---|---|---|
| ADR-0019 TDengine STMT2（④） | STMT2 + `ws/unified` 为唯一写入方式；单节点 batch=1000、并发 8 约 200 万行/秒（设计峰值约 20 倍）；**部分列写入：未列出的列保留原值、绑定 NULL 的列被覆盖** → 按上报列集合分语句写（A1）；最新值回填用逐子表 `LAST(列)`（不用 `LAST_ROW`）；每批 ctx 超时由 tdx 关闭连接中断；`WAL_LEVEL 2` | P2 data-writer 的合并与写入策略；本地 / iotctl 建库参数（`CACHEMODEL 'both'`、KEEP ≥ 3 × DURATION） |
| ADR-0020 mochi（①） | QoS1 批量异步提交（PubAck 之后回 PUBACK，单连接吞吐约为同步的 11 倍）、QoS2 同步；失败时否定确认（MQTT 5 回 0x83，3.1.1 断开），故障注入零丢失；跨节点踢线用 Valkey epoch（INCR）+ Lua CAS + NATS 节点 subject；`OnQosComplete` 下行回执；**mochi v2.7.9 有两处损坏 inflight 的缺陷，决定 fork 到 `third_party/mochi-mqtt` 并打补丁** | P2 connector-mqtt；协议规范 4.8 节；需新增 `UPLINK_KIND_DELIVERED` 与节点控制消息 proto |
| ADR-0021 LwM2M（②） | go-coap v3 + pion/dtls v3 自研服务端，与 Leshan 2.0.0-M18 完成注册生命周期、Read / Write / Execute / Observe、多种内容格式、DTLS-PSK 互通 | P6 connector-coap：编解码迁入 `protocol/lwm2m`，注册表进 Valkey，补 Bootstrap、X.509 / RPK、队列模式、Anjay 互通 |
| ADR-0022 GB28181（③） | sipgo v1.7.2 + 自研 GB28181 语义层 + ZLMediaKit；注册（摘要认证）、目录、点播通过；三种媒体传输模式都能收流并输出可播放 HTTP-FLV；**默认媒体模式为 TCP 被动** | P9 video：sipgo 只出现在 `services/video`，无状态编解码放 `protocol/gb28181`（附 fuzz） |
| ADR-0023 限流 | 不引入 redis_rate（维护状态不佳），自研约 40 行 GCRA Lua，时间取 Valkey `TIME` | 部分取代 ADR-0017 中对限流库的表述；设计文档 §4 已同步 |

**ADR-0019～0023 的状态都是「提议」**，见 3.6 第 1 项。

### 3.6 需要仓库所有者决定的事项

```mermaid
flowchart LR
  O1["1 评审 ADR-0019～0023"] --> P1["P1 开工"]
  O2["2 确认 0004 §3.5.3 约定<br/>（含平台 DB 账号方案）"] --> P1
  O3["3 推送与启用 CI"] --> SEC["漏洞扫描、CI 实跑"]
  O4["4 镜像仓库地址与凭据"] --> REL["release images job"]
  O5["5 LICENSE"] --> DIST["对外分发"]
  O6["6 安全联系邮箱"] --> DIST
  O7["7 AGENTS.md 补列 errcodes"] --> DOC["文档一致"]
```

| # | 事项 | 现状 | 阻塞什么 |
|---|---|---|---|
| 1 | **评审 ADR-0019～0023**，接受后改为「已接受」 | 全部为「提议」。其中 ADR-0020「fork mochi 到 `third_party/`」直接决定 P2 的依赖与维护方式 | P1 / P2 开工 |
| 2 | **确认 0004 §3.5.3 的约定**（分页用 skip + total_size、长任务用任务资源而非 longrunning、错误枚举只出现在 service / data 层、AIP 风格 `name`、`read` 覆盖 Get 与 List、数据库账号四分、事件与消费者命名、ADR 状态流转） | 已按此执行 | P1 proto 冻结 |
| 2a | 其中**平台数据库账号**：推荐 `<svc>_platform` 改为 `NOBYPASSRLS` + 只授予平台角色的平台策略（`pkg/db` 已同时支持），现行规范 `database-postgresql.md` PG-03 写的是 `BYPASSRLS` | 0007 2.2 第 2 项 | 若采纳需修订 PG-03，iotctl 按此建角色 |
| 3 | **何时推送远端并启用 CI**（Actions、Dependabot、CODEOWNERS、分支保护、`ci-ok` 设为必需检查、Squash Merge） | GitHub Actions 从未实际运行；按约定只做本地提交 | CI 实跑、govulncheck / trivy 结果 |
| 4 | **镜像仓库地址与凭据** | `release.yml` 缺 images job（多架构、cosign、SBOM） | 发布镜像 |
| 5 | **项目许可证 LICENSE** | 不存在 | 对外分发 |
| 6 | **SECURITY.md 安全联系邮箱** | 占位 `security@example.com` | 对外分发 |
| 7 | **AGENTS.md §3 工具清单补列 `errcodes`** | 0013 认为修改 AGENTS.md 需所有者同意，留待确认（0020 已在 §4 命令表补充 `lint-tidy`） | 无（文档一致性） |
| 8 | Dependabot PR 是否豁免「必须新增改动记录」 | 现行规则下 Dependabot PR 需人工补记录（0012 遗留 5） | 推送后评估 |

### 3.7 遗留问题汇总（按类别，L-xx 编号供后续引用）

**A. 契约与协议（P1 / P2 冻结 proto 时处理）**

| # | 事项 | 来源 | 落地阶段 |
|---|---|---|---|
| L-01 | `DeviceEventType` / `DeviceEvent.payload` 只有 PROPERTY、EVENT、STATUS、REPLY；ota、job、shadow、topo、raw、`req.*` 按 MQ-71 扩展；proto 注释补充广播时 `DownlinkMessage.device_id` 为空、`UplinkEnvelope.properties` 键名约定 | 0014 | 各服务落地时 |
| L-02 | `UplinkKind` 追加 `UPLINK_KIND_DELIVERED`；定义节点控制消息 proto；在 NATS 规范登记 subject 与 ce-type（MQ-20、MQ-71） | 0017 / ADR-0020 | P2 |
| L-03 | `UPLINK_KIND_SLEEP`（connector-coap）；command 的 HTTP 长轮询拉取接口 | 0014 | P6 / P2 |
| L-04 | processor 10 分钟去重窗口的存储前缀（设计 §5.5 尚无 processor 前缀） | 0014 | P2 processor 设计 |
| L-05 | `protocol` 模块的 alink、topic、签名包（含协议规范 2.5 节测试向量与 fuzz）；SDK 与 simulator 按规范实现 | 0014 | P1 / P2 |
| L-06 | 协议规范附录 A 的默认参数（限流、大小、超时）与单连接同步提交吞吐在 P2 压测后确认；CoAP 令牌选项号 65001 的互通评估 | 0014 | P2 / P6 |
| L-07 | apigw 的 OpenAPI 聚合与 Swagger UI；幂等键在网关还是服务端去重（API-82） | 0004 §3.5.2 #13 | P1 apigw 设计 |

**B. 基础库补强（首批服务接入前或接入时）**

| # | 事项 | 来源 | 落地阶段 |
|---|---|---|---|
| L-10 | `pkg/app` 缺少装配失败时的 `Close`（`app.New` 之后失败时 OTel exporter 未关闭） | 0019 2.5 第 5 项 | P1 首个服务前 |
| L-11 | 把 obsdemo 的 `probe` 子命令沉淀为 `pkg/app/cli` 内置子命令 | 0019 2.5 第 1 项 | P1 |
| L-12 | 直接使用 `http.ServeMux` 时 route 为 `unmatched`，需提供自动回填路由模板的包装 | 0019 2.5 第 6 项 | 出现非网关 HTTP 路由时 |
| L-13 | 各服务 `DEKStore` 的 PostgreSQL 实现（迁移、RLS、`ListStale` 的平台账号） | 0010 | P1 iam / device |
| L-14 | 每个副本订阅 iam 权限变更事件并调用 `ObserveVersion` / `Invalidate`（SEC-40）；iam 的 `RoleProvider` 保持租户级 perm_ver 语义；生产是否启用 `WithStrictServiceScopes` | 0011 | P1 |
| L-15 | apigw：会话吊销与 `perm_ver` 检查、把用户 / AK-SK 主体签为内部主体令牌、`SecretLookup` 的 iam 客户端、认证指标 | 0010 | P1 |
| L-16 | staging 环境的密钥检查（目前只对 `prod` 强制）；开发签名密钥 / 开发 CA 指纹登记到 `SecretPolicy.DenySHA256`；新增凭据字段按 CFG-53 标注 `secret` | 0013 | P1 起 |
| L-17 | partman 接入 `pkg/leader`；分区归档到 S3 经 `BeforeDrop`；`iot_db_partman_future_partitions < 2` 告警 | 0007 | 首个分区表服务 |
| L-18 | ERROR 级日志风暴如在 P2 压测出现，评估按 reason 限速 | 0013 | P2 |
| L-19 | go-redis `redis.Script` 客户端计算 SHA-1，若启用 FIPS 140-3 严格模式需评估 | 0011 | 按需 |

**C. 部署与配置**

| # | 事项 | 来源 | 落地阶段 |
|---|---|---|---|
| L-20 | Valkey ACL 用户：`iot:rl:*`、`iot:ib:*`（需放行 EVAL / EVALSHA / SET / DEL）、`iot:nonce:*` 已在设计 §5.5 登记，ACL 用户按「服务 + 前缀」随使用方加入 `deploy/valkey/start.sh`，同步 `.env.example` | 0006、0009、0010、0020 | P1 首批使用方 |
| L-21 | `deploy/nats/` 的 stream 清单与生产 subject 授权（MQ-11、MQ-64）；放行 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>`；本地 NATS 目前只禁止删除 / 清空 stream | 0006、0009 | P1 / P2 |
| L-22 | iotctl 后续子命令：PG 库 / 角色 / 默认权限初始化（PG-04）、NATS stream 创建更新（MQ-11，调用 `EnsureStreams`）、TDengine 业务账号（TD-52）、`outbox.Requeue` 运维入口 | 0009、0018 | P1 / P2 |
| L-23 | TDengine 库级 GRANT；data-api 专用 taosAdapter 的 `rejectQuerySqlRegex`（TD-55） | 0006、0008 | P2 data |
| L-24 | PgBouncer 场景在 `track_extra_parameters` 登记三类超时（或改由 `ALTER ROLE` 设置） | 0007 | Helm（P5） |
| L-25 | 各服务 DEK 的 Rewrap 与字段重加密；`kek retire` 对服务 DEKStore 的检查；pki 导入平台 CA 的 sealed 文件与 `dek-store.json` | 0018 | P1 pki / P4 |
| L-26 | 种子步骤（平台租户、超级管理员、演示产品与设备，`cli.defaultSeedSteps`）；e2e 业务场景按设计 §11 补充并接入 CI 夜间任务 | 0018 | P1 起 |
| L-27 | `release.yml` images job（见 3.6 第 4 项）；hadolint、helm lint、squawk、sqlc vet、e2e 随产物加入 CI；可选的 CI 夜间 compose 冒烟 | 0006、0012、0018 | 推送后 / P5 |

**D. 可观测性与文档**

| # | 事项 | 来源 | 落地阶段 |
|---|---|---|---|
| L-30 | `iot_mq_stream_buffer_seconds`（MQ-10）用 nats-exporter 指标做 recording rule；MQ-73 告警（含 outbox 隔离记录）与 runbook | 0009 | P1 / P5 |
| L-31 | 认证相关指标（签发 / 校验、失败原因、JWKS 拉取） | 0010 | P1 apigw |
| L-32 | `docs/security/` 第三方许可证清单（TDengine、Grafana、Loki、Tempo 为 AGPL，busybox 等） | 0006、审计 | P1 前 |
| L-33 | `docs/design/<svc>.md` 服务设计文档、`docs/security/*` 安全文档 | 0004 §3.5.2 #14 | 随各服务 |
| L-34 | Tempo 搜索列表中 `verify-obs` 的 trace 显示「root span not yet received」（curl 携带 traceparent 所致），不影响按 trace_id 查询与跳转 | 0019 | 无需处理 |

**E. 质量与工具**

| # | 事项 | 来源 | 落地阶段 |
|---|---|---|---|
| L-40 | `make vuln` 未能在本机执行（`vuln.go.dev` EOF）；trivy 只在 CI 执行，从未实跑。可配 `VULN_DB` 镜像，或推送后以 CI 为准 | 0019、审计 | P1 前 |
| L-41 | **偶发失败的测试**：`pkg/authn` 的 `TestRemoteJWKSCallerCancelDuringFetch`（期望 1 次获取、实际 2 次，`-shuffle=1794131024721957650`），同 seed `-count=30` 无法复现；需排查用例的时序假设 | 0016 | 尽快 |
| L-42 | lefthook 钩子未安装（`make hooks`）；直接在没有上游的 `main` 上 amend 时钩子仍会误拦，需 `LEFTHOOK_EXCLUDE=change-record`（推荐在功能分支开发） | 0004 #8、0013 | 按需 |
| L-43 | diffcover 以语句块行范围判定；集成测试 `-coverpkg=./...` 只统计本模块；本地 `.cache/cover-integration` 不随代码修改失效，以 CI 为准 | 0012 | 已知限制 |
| L-44 | 本机未安装 shellcheck 时 `make lint-ci` 不检查 workflow 的 `run` 脚本（CI 运行器自带） | 0012 | 已知限制 |
| L-45 | `make spike-*` 依赖 Docker Hub / Maven Central，不纳入 `make ci`，只在本地按需运行 | 0015、0017 | 已知限制 |

**F. 各阶段落地时的技术验证后续**

| # | 事项 | 来源 | 落地阶段 |
|---|---|---|---|
| L-50 | fork mochi 到 `third_party/mochi-mqtt` 并打 ADR-0020 落地约定第 6 条的补丁（消除下行配额与 `NextImmediate` 的竞态）；实现批量异步提交、会话接管、对账与下行在途窗口；三副本 JetStream 上复测基准并写入协议规范附录 A；用 Paho Embedded C 补测报文标识符冲突与延迟确认 | 0017 | P2 |
| L-51 | TDengine：吞吐在生产规格磁盘 / 网络下复测（含 `WAL_LEVEL`）；taosWS 握手超时 45s 不可配，查询需设 ctx 超时；统计实际列集合数后调整 `MaxStmtsPerConn`；超长字符串由 processor 按物模型截断或拒绝 | 0008 | P2 / P5 |
| L-52 | LwM2M：编解码迁入 `protocol/lwm2m` 并补 CBOR / LwM2M JSON / LwM2M CBOR；注册表进 Valkey；下行经 `iot.down.{node}`；Bootstrap、X.509 / RPK、组合 Observe、Send、队列模式、对象 5；互通用例迁到 `test/interop` 并加入 Anjay | 0015 / ADR-0021 | P6 |
| L-53 | GB28181：sipgo TCP 引用计数告警与 UDP 就绪竞态向上游反馈；TCP 主动模式约 1s 出流原因未定位；一次性 nonce、SSRC 全局分配用 Valkey；ZLM 单端口复用、hook 回调、回放 / PTZ / 订阅 / 级联、真实设备互通 | 0016 / ADR-0022 | P9 |

### 3.8 P1 起步

**P1 的前置条件**（0019 §2.4.5）

1. 所有者确认 3.6 第 1、2 项（第 5、6 项不阻塞开发，但阻塞对外分发）。
2. 按设计文档 §10「执行方式」：冻结 P1 的 proto（iam、product、device、pki 与 apigw 路由）、事件 schema 与共享 pkg，完成各服务设计文档 `docs/design/<svc>.md`（含 Mermaid 图）。
3. apigw 设计中确定 OpenAPI 聚合方式与幂等键去重位置（L-07）。
4. 首个服务接入前完成 L-10（`pkg/app.Close`）与 L-11（probe 子命令），并处理 L-41（偶发失败的测试）。
5. 首批服务沿用 obsdemo 的接入方式：HTTP 中间件顺序、`make verify-obs` 的检查方法、demo profile 约定（`docs/ops/local-environment.md` 第 9 节）。

**推荐顺序**

```mermaid
flowchart LR
  D["所有者决定<br/>ADR 与约定"] --> F["冻结 P1 proto / 事件<br/>写服务设计文档"]
  B["L-10 / L-11 / L-41<br/>pkg 补强"] --> S1
  F --> S1["iam 核心 + apigw"]
  F --> S2["product（物模型）"]
  S1 --> S3["device 核心"]
  S2 --> S3
  S1 --> S4["pki 基础"]
  S3 --> E["P1 e2e：登录 / RBAC / 数据权限 /<br/>BOLA / AK-SK / 限流 / 物模型 / 导入 / 证书"]
  S4 --> E
```

**P1–P10 阶段表**：见 0004 §3.5.4（内容未变化，P0 已完成，P1–P10 全部未开始）；各阶段完整功能点见设计文档 §6，19 个服务的职责与存储归属见 §2。

### 3.9 环境与工具要点（含踩坑记录）

0004 §3.6 的主机与工具链说明仍然有效（WSL2 16 核 / 30GB、Docker 29.8、Go 1.27.3 由 GOTOOLCHAIN=auto 下载、`make tools` 编译到 `.cache/tools/bin`、tools 模块需 `GOWORK=off`、Mermaid 渲染用 `minlag/mermaid-cli:12.0.1`）。踩坑 1～12 仍然适用，本轮从 13 继续编号。本轮新增：

**依赖与版本**（直接依赖的完整列表见各模块 `go.mod`；理由、许可证与维护状态见对应改动记录）

| 类别 | 依赖 |
|---|---|
| 数据 | pgx v5.12.0、goose v3.29.0、go-redis v9.23.0（+ redisotel）、otter v2.4.0、taosdata/driver-go v3.8.2 |
| 消息 | nats.go v1.55.0、nats-server v2.15.2（测试内嵌） |
| 安全 | golang-jwt v5.3.1、x/crypto v0.58.0 |
| 测试 | testcontainers-go v0.45.0（postgres / valkey / nats 模块）、miniredis v2.40.0 |
| 技术验证（test 模块） | mochi-mqtt v2.7.9、paho.golang v0.23.0、paho.mqtt.golang v1.5.1、go-coap v3.8.0、pion/dtls v3.1.15、fxamacker/cbor v2.10.0、sipgo v1.7.2、icholy/digest v1.2.0、x/text v0.43.0 |
| 镜像 | 见 `docs/ops/local-environment.md`（全部固定版本；ZLMediaKit 按 digest 固定） |

**踩坑记录（续）**

- 坑 13：**并行开发的编号**：多个任务并行时改动记录与 ADR 编号必须**开工前预分配**，不能各自执行 `make next-change-id`；合并时 `docs/adr/README.md` 索引按语义合并。
- 坑 14：**并行合并**：按完成先后**串行** rebase 到 main；`go.mod` / `go.sum` 取依赖并集与较高版本后 `make tidy`；`CHANGELOG.md` 保留双方条目；`pkg/testutil` 等共享测试辅助按文件合并、镜像常量去重。每次合并后复跑 `make ci`。
- 坑 15：**`docker compose up --wait` 会把正常退出的一次性容器判为失败**：`make up` 分两步——先等常驻服务 healthy，再用 `run --rm` 逐个执行初始化服务。
- 坑 16：**无 shell 的官方镜像无法做 healthcheck**：nats 用 `-alpine` 变体；otel-collector、loki、tempo 通过 `dockerfile_inline` 叠加静态 busybox，本地镜像名 `iot-platform-local/*`（有意保留，不要清理）；distroless 业务镜像用二进制自带的 `probe` 子命令。
- 坑 17：**只读根文件系统的服务不能用 `environment` 来源的 compose secret**：改为 `make env` 生成 `deploy/compose/data/secrets/*` 并用 `file` 来源（`data/` 已被忽略）。
- 坑 18：**grpc-gateway 中间件拿不到 `runtime.HTTPPathPattern`**：字符串模板要到生成的 handler 内部才写入 context，`pkg/httpx` 改为由 `runtime.HTTPPattern` 还原。
- 坑 19：**测试临时目录**：`make test` / `test-integration` / `e2e` / `spike-*` 的 `TMPDIR` 指向 `./tmp/gotest`。依赖「临时目录不在 git 仓库内」的测试要设置 `GIT_CEILING_DIRECTORIES`（参见 `tools/cmd/diffcover/main_test.go`）。
- 坑 20：**网络受限**：`vuln.go.dev` 返回 EOF（用 `VULN_DB=<镜像>`）；GitHub 发布包下载曾持续 504（git-cliff 由 `scripts/install-git-cliff.sh` 安装并校验 SHA-256，失败时重试）。
- 坑 21：**testcontainers 会留下匿名卷**：并行跑大量集成测试后用 `docker volume ls -f dangling=true` 检查，只删除自己产生的。
- 坑 22：**本地 ZLMediaKit 端口**：HTTP 用 8080、RTSP 用 8554（避开特权端口）；RTP 端口要求宿主与容器一致。
- 坑 23：**pgx 的 DBTX 接口不能叫 `db.DBTX`**（revive 的包名重复规则），命名为 `db.Querier`，sqlc 只要求方法集一致。

### 3.10 继续开发的流程

1. **开始一个任务**：`make next-change-id` 取号（并行时由协调方预分配，见坑 13）；按模板新建 `docs/NNNN-<kebab>.md`，先写「计划」。
2. **隔离**：在功能分支上开发，worktree 放 `.worktree/<名称>`（`git worktree add .worktree/<名称> -b feat/xxx main`），临时文件放 `./tmp/`。新 worktree 先执行 `make tools`。
3. **开发**：遵守 AGENTS.md 与 `docs/standards/`；参考 obsdemo 的装配方式；单测 `-race`、禁止 sleep；真实依赖写成 `//go:build integration` + testcontainers（镜像版本取自 `pkg/testutil`）。
4. **验证**：`make ci`；有集成测试时 `make test-integration`（或对相关包 `go test -race -tags integration`）；改了 proto 执行 `make proto check-generated`；改了 compose 或可观测栈执行 `make up smoke verify-obs e2e` 后 `make clean-data CONFIRM=1`。
5. **收尾**：补全「实际改动」，状态改为「已完成」；CHANGELOG `[Unreleased]` 追加条目；`./scripts/check-change-record.sh --staged` 与 commitlint（`.cache/tools/bin/commitlint lint --message <文件> </dev/null`）；本地单提交（正文末尾加 `Co-Authored-By` 行），**不推送**；合入 main 后删除 worktree 与分支。
6. **多任务并行**：本轮 0006～0019 采用的方式可以复用——每个任务独立 worktree 与分支，实现后由独立审查者对照规格审查（最多两轮修复），再由合并方串行 rebase、复跑门禁、fast-forward 合入 main，最后做一次只读完整性审计。

### 3.11 关键文件索引

| 文件 | 作用 |
|---|---|
| `AGENTS.md` | 仓库约定（最高优先级） |
| `Makefile` | 统一入口（`make help`） |
| `go.work` / `go.work.sum` | 多模块工作区 |
| `.golangci.yml` | lint 规则（depguard 分层、按路径限定的 forbidigo 规则） |
| `.github/workflows/ci.yml`、`release.yml` | CI（lint / docs / test / integration / cover-diff / security / build + ci-ok）与发布骨架 |
| `api/proto/iot/common/v1/annotations.proto` | `AuthRule` 与错误码注解 |
| `api/proto/iot/event/v1/*.proto` | 上行信封、下行消息、投递回执、设备事件、领域事件 |
| `docs/api/error-codes.md` | 错误码文档（`errcodes` 生成） |
| `docs/protocol/device-protocol-v1.md` | 设备接入协议规范 |
| `deploy/compose/docker-compose.yaml`、`deploy/compose/.env.example`、`deploy/compose/smoke.sh` | 本地全栈 |
| `deploy/docker/Dockerfile`、`scripts/docker-build.sh` | 统一镜像构建 |
| `scripts/verify-observability.sh` | 指标 / 追踪 / 日志关联的自动验证 |
| `test/obsdemo/`、`test/cmd/obsdemo/` | 服务接入参考实现 |
| `test/spike/*` | 四项技术验证原型（`make spike-*`） |
| `apps/iotctl/` | 运维命令行 |
| `docs/ops/local-environment.md`、`docs/ops/iotctl.md`、`docs/ops/container-images.md`、`docs/ops/runbooks/infra/` | 运维文档 |
| `docs/adr/0019`～`0023-*.md` | P0 新增 ADR（均为「提议」） |
