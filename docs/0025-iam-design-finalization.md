# 0025 P1 iam 设计收尾：ADR 接受、开放问题定稿与规范修订

| 项目 | 内容 |
|---|---|
| 编号 | 0025 |
| 日期 | 2026-11-09 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [0024 iam 设计与契约冻结](0024-iam-design-and-contracts.md)；[iam 设计文档](design/iam.md) §9.1、§9.3、§19、§20、§21、附录 A；ADR-0025～0028；遗留 N-8、N-12、N-16 |

## 一、计划

### 1.1 背景与目标

0024 提交了 iam 设计与契约，设计文档状态仍为「评审中」：ADR-0025～0028 为「提议」，开放问题 Q3、Q8、Q9 待架构组定，规范修订类遗留 N-8、N-12、N-16 计划「P1 内另起改动」。在开始 iam 实现之前把这些收尾，使实现任务面对的是已批准的设计和一致的规范。

仓库所有者 2026-11-09 决定：

1. ADR-0025～0028 按现有内容全部接受；
2. Q3、Q8、Q9 全部按设计文档的建议定稿；Q8 的代码改动（`pkg/grpcx` 默认主体类型）放进 P-A1，本次只改规范与设计。

目标：设计文档状态改为「已批准」；规范与 iam 契约、代码现状一致；实现任务可以开工。

### 1.2 范围

- **做**：
  - ADR-0025～0028 状态改为「已接受」，同步 ADR 索引；
  - Q3：`database-postgresql.md` 的 PG-12 / PG-27 写明平台级表不含 `tenant_id` 列；
  - Q8：`api-design.md` API-121 与 §14 写明 `principal_types` 为空时的默认值（非 internal 方法为 USER + APP，internal 方法为 SERVICE），并把代码收紧与 proto 注释同步写进 P-A1 的范围；
  - Q9：设计文档登记结论（P1 菜单目录集中在 iam，P4 评估服务注册）；
  - N-8：`api-design.md` §2 的 `buf.yaml`、`api-linter.yaml` 摘录与仓库实际文件一致，§4.3 的说明相应修改，§14 的注解摘录补上 `sensitivity`；PG-15 示例 `app:<AK>` 改为 `app:<应用 ID>`；
  - N-12：API-121 与 AGENTS.md §6 允许「本人自助方法」形态（`permission` 为空 + 显式 `principal_types` + 评审说明）；`api-design.md` 的 Device 模板为「Create 必填」字段补 `IGNORE_IF_ZERO_VALUE`，§13 新增对应规则；
  - N-16：`security.md` 新增可信代理与 `X-Forwarded-For` 处理规则；
  - 设计文档：状态「已批准」、第 19 节实现任务编号顺延（本记录占用 0025）、第 20 节 Q3 / Q8 / Q9 与 ADR 评审状态、第 21 节评审记录、附录 A 的 N-8 / N-12 / N-16 落地情况；
  - CHANGELOG 条目。
- **不做**：
  - 任何代码改动：`pkg/grpcx` 默认值收紧、`annotations.proto` 中 `principal_types` 注释修订、`pkg/principal` 的 `ID` 字段注释同步，都在 P-A1；
  - 修改 0024 改动记录（历史记录保持原样，任务编号以设计文档第 19 节为准）；
  - apigw 设计（N-7、N-14）。

### 1.3 方案要点

```mermaid
flowchart LR
  OWNER["所有者决定<br/>ADR 接受、Q3/Q8/Q9 按建议"] --> ADR["ADR-0025～0028<br/>状态改为已接受"]
  OWNER --> SPEC["规范修订<br/>PG-12/15/27、API-121、§2/§13/§14、SEC-67"]
  OWNER --> AG["AGENTS.md §6<br/>自助方法形态"]
  ADR --> DESIGN["iam 设计文档<br/>已批准、任务编号顺延"]
  SPEC --> DESIGN
  AG --> DESIGN
  DESIGN --> PA1["P-A1（0026）<br/>新增 grpcx 默认值收紧"]
```

1. **实现任务编号顺延**：设计文档原定 P-A1～T7 = 0025～0033，本记录按「现有最大编号 + 1」占用 0025，实现任务整体顺延为 0026～0034，依赖关系与文件归属不变。
2. **`principal_types` 默认值（Q8）**：现行 `pkg/grpcx.checkPrincipalType` 在未声明时允许 USER、APP、SERVICE，与 proto 注释和 API-121 的「USER 与 APP」不一致；但简单收紧为 USER + APP 会让未声明主体类型的 `internal: true` 方法（如 `iot.testing.v1.EchoService.InternalEcho`）谁都调不了。规范定为：未声明时 internal 方法只允许 SERVICE，其他方法只允许 USER 与 APP；已有 proto 扫描结果为 iam 全部非匿名方法已显式声明，只有测试用 `EchoService` 依赖默认值，P-A1 改代码时一并验证。
3. **自助方法（N-12）**：API-121 新增第三种合法形态——只作用于调用者本人的方法，`permission` 为空、`allow_anonymous` 为 false、显式声明不含 SERVICE 的 `principal_types`，biz 只取主体本人，proto 注释写明理由；0024 登记的对应偏差随之关闭。
4. **可信代理（N-16）**：SEC-67 写入设计文档第 9.3 节已定的规则：只有入口网关还原客户端 IP，按对端地址与可信代理 CIDR 自右向左取第一个不可信地址，转发前删除客户端自带的 `x-forwarded-*` / `forwarded` / `x-real-ip`，内部服务只在可信调用方令牌伴随时采信内部 metadata，不读取 XFF。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无代码改动 |
| API / proto | 无 proto 改动；API-121 / §14 的默认主体类型与自助方法形态成为规范 |
| 数据库 / 迁移 | 无；PG-12 / PG-27 只澄清平台级表的必备列 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |
| 文档 | 修改 AGENTS.md §6、ADR-0025～0028 与索引、`api-design.md`、`database-postgresql.md`、`security.md`、`docs/design/iam.md`、CHANGELOG |

### 1.5 风险与回滚

| 风险 | 缓解 |
|---|---|
| 规范已写默认值收紧，但 grpcx 在 P-A1 之前仍放行 SERVICE | 现有对外 proto 都显式声明了主体类型，不受影响；P-A1 是 iam 实现的第一个任务，窗口期内没有新服务上线；P-A1 范围已写明 |
| ADR 接受后正文不再修改 | 实现中发现需要调整时按规定新写 ADR 取代 |
| 任务编号顺延后与 0024 中的预分配编号不一致 | 本记录与设计文档第 19 节写明以第 19 节为准 |

回滚：本次只改文档，`git revert` 即可。

### 1.6 验证方式

- `make docs-lint`（markdownlint、Mermaid 渲染、改动记录命名检查）通过；
- `make ci` 全量通过；
- 人工核对：设计文档、规范与 ADR 中不再有「待架构组」「提议」等与本次决定矛盾的描述；实现任务编号在设计文档内一致。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0025-iam-design-finalization.md` | 本记录 |
| 修改 | `docs/adr/0025-iam-login-identity-and-tenant-routing.md`、`docs/adr/0026-session-refresh-family-and-revocation-fanout.md`、`docs/adr/0027-internal-principal-token-keys.md`、`docs/adr/0028-business-audit-pipeline.md` | `status` 改为「已接受」，`date` 改为 2026-11-09；正文不变 |
| 修改 | `docs/adr/README.md` | 四份 ADR 的状态与日期 |
| 修改 | `docs/design/iam.md` | 状态「已批准」、关联 0025；§8.2 PG-15 说明；§9.1 自助方法改为 API-121 形态、主体类型默认值说明；§9.3 引用 SEC-67；§19 实现任务编号顺延为 0026～0034，P-A1 增加 grpcx 默认主体类型收紧、`annotations.proto` 注释与 §14 摘录同步（文件归属加 `pkg/grpcx/interceptors*.go`、`annotations.proto`）；§20 Q3 / Q8 / Q9 / Q10 定稿；§21 新增批准记录；附录 A 的 N-8（规范部分）、N-12、N-16 标为已完成 |
| 修改 | `docs/standards/api-design.md` | §2 的 `buf.yaml`、`api-linter.yaml` 改为仓库文件全文并删除过时的「必须加入排除项」段落；§4.3 说明与 Device 模板（`product`、`device_name` 加 `IGNORE_IF_ZERO_VALUE`）；§13 新增 API-113 与常用规则一行；§14 注解摘录补 `sensitivity`；API-121 改为三种形态并写明默认主体类型；§18 检查清单两项 |
| 修改 | `docs/standards/database-postgresql.md` | PG-12、PG-27：平台级表不含 `tenant_id`；PG-15：`app:<应用 ID>`、`system:<服务名>` |
| 修改 | `docs/standards/security.md` | 新增 SEC-67（可信代理与转发头）；§17 检查要点一项 |
| 修改 | `docs/standards/code-review-checklist.md` | 输入处理条目的编号范围扩到 SEC-67 |
| 修改 | `AGENTS.md` | §6：`auth` 声明的两种例外（匿名、本人自助）；PostgreSQL 必备列注明平台级表除外 |
| 修改 | `CHANGELOG.md` | Changed、Security 各一条 |

### 2.2 与计划的偏差

- 计划外补充两处一致性修订：`AGENTS.md` §6 的 PostgreSQL 必备列注明「平台级表除外」（与 Q3 同源）；`code-review-checklist.md` 的 SEC 编号范围随 SEC-67 扩展。
- §2 的 `api-linter.yaml` 摘录同样过时（缺 `core::0133::request-id-field`），与 `buf.yaml` 一并改为全文，§4.3 中「另禁用 request-id-field」的说明随之删除。

### 2.3 验证结果

- Device 模板：把 §4.3 的 proto 原样放入临时文件 `api/proto/iot/device/v1/device_service.proto` 执行 `make lint-proto`，buf lint、buf format、api-linter 均通过（exit 0）；对照组放入缺注释的 `bad.proto` 时失败（exit 2），证明临时文件确被检查；验证后已删除临时文件，`git status` 中 `api/` 无改动。
- 已有 proto 扫描（Q8）：`iot/iam/v1` 12 个服务中，除 4 个匿名方法外全部显式声明 `principal_types`；`iot/testing/v1/echo.proto` 的 `InternalEcho`（`internal: true`）未声明，是唯一依赖默认值的方法，已写入 P-A1 的单测要求。
- `make docs-lint`：markdownlint 95 个文件 0 问题；Mermaid 159 个图校验通过；改动记录与 ADR 命名、编号检查通过。
- `make ci`：exit 0（lint、docs-lint、`-race` 单测、pkg 覆盖率 96.16%、变更行覆盖率无可统计语句跳过、gitleaks 无泄露、改动记录脚本自测 17 项通过）；补全本节后再次执行 `make docs-lint` 通过。

### 2.4 遗留问题与后续事项

- P-A1（0026）：`pkg/grpcx.checkPrincipalType` 按 API-121 收紧默认值，同步 `annotations.proto` 中 `principal_types` 注释、`api-design.md` §14 摘录与 `pkg/principal` 的 `ID` 字段注释。
- Q6（`request_id` 去重位置）随 apigw 设计；N-7、N-13、N-14 在 apigw 与各业务服务设计中落实；N-15（Helm）P5。
- 下一步按设计文档第 19 节从 P-A1（0026）开始实现。
