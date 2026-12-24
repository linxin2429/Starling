# 0119 iam、apigw、pki 的 P2 配套任务设计

| 项目 | 内容 |
|---|---|
| 编号 | 0119 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [iam 设计](design/iam.md) 附录 B；[apigw 设计](design/apigw.md) 附录 B；[pki 设计](design/pki.md) 第 10、11、13 节与附录 A；[P2 数据面共享契约](design/data-plane.md) §8、§11、§15～§17；[ADR-0031](adr/0031-apigw-state-loss-detection-and-recovery.md) 约定 3；[ADR-0039](adr/0039-pki-device-certificate-binding.md) 约定 4；[0116 P2 契约修订](0116-p2-contract-revision.md)；[0117 product 的 P2 修订](0117-product-p2-revision-design.md) |

## 一、计划

### 1.1 背景与目标

connector、processor、data、command、scheduler、script-runner、push 接入时，iam、apigw、pki 都需要修改代码、配置或文档。这些要求分散在八份 P2 设计、共享契约与三份 P1 设计的遗留事项中，其中几项只写了要求，没有给出可实施的方案。本次逐项核对，为三个服务各给出一份 P2 配套任务清单，并补齐缺少的设计，使每一项都能直接开工。

### 1.2 范围

- 做：
  - 三份设计各新增一节「P2 配套任务」附录：编号、内容、依赖、修改位置、验收、触发它的 P2 任务。行为的变化写在正文对应章节。
  - iam：调用方与 kid 的完整清单、菜单节点的 YAML、角色模板与受影响的测试夹具、`IotIamAccessKeyResolveBurst` 规则、push 依赖的事件契约测试、审计容量核对。
  - apigw：按后端的截止时间与逐级的退出时限、`pkg/mq` 的缺口判定（R-8）及 apigw、connector 四个 durable 的取值、后端登记涉及的全部位置、同步等待路由在 Go 代码与告警规则之间的一致性检查、指标序列数、同步等待期间的在途请求核对。
  - pki：就绪检查与签发材料分离、签发材料的检查与告警、调用方与到达率核对、CRL 的调用时限、吊销生效时限的验收、数据回退后恢复吊销记录与 CRL 编号的步骤。
  - 把三个服务的结论同步到共享契约与 connector、processor、command 设计。
- 不做：
  - 不写服务代码、配置与部署清单，由各任务实施。
  - 不修改 proto：现有契约满足全部要求。

### 1.3 方案要点

- **缺口判定**：NATS 不能区分「匹配的消息已处理完、其他消息过期」与「匹配的消息未投递就过期」，两者的消费者状态完全相同。因此由派生状态给出覆盖时刻，与被删除消息的发布时间比较。覆盖时刻之后有消息被删除一律按缺口处理，可能误报，不会漏报。
- **按后端的截止时间**：外层取全部后端的最大值，路由匹配后收紧。默认值在读取时补齐，YAML 只写地址时不会丢掉 command 的 33 秒。
- **退出时限**：北向 HTTP 服务有自己的停止时限，默认 15 秒，到时强制断开连接。各时限逐级放宽并由配置校验保证：后端截止时间的最大值 33 秒、`http.shutdown_timeout` 36 秒、`app.shutdown.timeout` 40 秒、compose 的 `stop_grace_period` 50 秒。
- **pki 就绪检查**：只包含绑定查询需要的依赖。KMS 与平台连接池移出就绪检查，由新的指标与告警观测。
- **CRL 调用时限**：同一签发者的出具由 CA 行锁串行，上限规模下多个节点同时拉取会超过 1 秒，因此 CRL 单独使用 10 秒时限，绑定查询仍为 1 秒。
- **CRL 编号恢复**：直接提升到当前 Unix 秒数，不需要查找曾经出具的最高编号。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 设计层面涉及 iam、apigw、pki 与 `pkg/mq`、`pkg/httpx`；本次不改代码 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 设计中给出：apigw 增加 `backends.<名>.request_timeout`，`http.shutdown_timeout` 改为 36s，`app.shutdown.timeout` 改为 40s，compose 的 apigw 增加 `stop_grace_period: 50s`；connector 调用 CRL 接口的时限为 10s；iam 增加三个 kid 与调用方 |

### 1.5 风险与回滚

- `CoveredUntil` 的取值若晚于派生状态的真实覆盖范围，会漏报缺口。取值的依据与余量写在 apigw 设计第 9 节与附录 B.5，并以边界用例校验。
- pki 的 `/readyz` 不再反映 KMS 状态，依赖它判断签发能力的外部监控需要改用新指标。
- 本次只有文档，回滚只需撤销提交。

### 1.6 验证方式

- markdownlint、改动记录命名检查、新增图的 Mermaid 渲染。
- 菜单与角色模板、四个后端的登记、缺口判定以原型运行单元与集成测试；告警表达式以 `promtool` 测试；恢复用的 SQL 在 PostgreSQL 17 上执行；CRL 出具的并发耗时与 HTTP 强制断开以现有代码实测。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0119-p1-services-p2-tasks.md` | 本记录 |
| 修改 | `docs/design/iam.md` | 新增附录 B「P2 配套任务」，14 项 |
| 修改 | `docs/design/apigw.md` | 第 9 节的缺口判定与取值，第 10、12 节的后端截止时间与退出时限，第 13 节 R-8；新增附录 B「P2 配套任务」，11 项 |
| 修改 | `docs/design/pki.md` | 第 10.1、10.2 节的到达率与 CRL 调用时限，第 11.1 节的就绪检查与启动，第 11.2 节的数据回退恢复，第 13 节的签发材料检查与告警，第 15 节的任务登记；新增附录 A「P2 配套任务」，6 项 |
| 修改 | `docs/design/connector.md` | 两个 durable 的 `CoveredUntil`，拉取 CRL 的时限，编号倒退的恢复步骤，iam 目录的指向 |
| 修改 | `docs/design/data-plane.md` | §8.1 的 CRL 调用时限，§16.1、§17.1 的任务归属 |
| 修改 | `docs/design/command.md`、`docs/design/processor.md` | 附录：apigw 的退出时限与路由集合一致单测，iam 目录的指向 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

| 验证 | 结果 |
|---|---|
| `npx --yes markdownlint-cli2@0.24.0` | 0 个问题 |
| `scripts/check-change-record.sh --names` | 通过 |
| `iam.md`、`apigw.md`、`pki.md` 的全部 Mermaid 图，以 `minlag/mermaid-cli:12.0.1` 渲染 | 通过 |
| 菜单与角色模板原型（connector、processor、command、data） | `services/iam/internal/data/catalog` 的全部单测通过。`internal/biz` 有 6 个用例因测试夹具缺少新权限失败，已列入附录 B.4 的修改清单 |
| 四个后端的登记原型 | 路由表共 164 条，没有冲突，OpenAPI 可合并，不可回放集合不变。失败的只有写死数量与后端名称的断言，已列入附录 B.2 |
| 缺口判定原型（NATS 2.15.2） | 附录 B.5 的 `pkg/mq` 用例通过，`TestConsumerOnGap*` 的断言不变。随机组合 MaxMsgs、MaxBytes、清空、按序号清除、已投递未确认与服务器重启，2159 次判定漏报 0 次；只看 `AckFloor` 的条件漏报 274 次 |
| HTTP 停止时限（`pkg/httpx` 默认配置，请求处理 25 秒，1 秒后停止） | 停止后 15 秒强制关闭，客户端得到 EOF。这是 `http.shutdown_timeout` 必须大于后端截止时间的依据 |
| `promtool test rules`：`IotIamAccessKeyResolveBurst`、`IotPkiSignerUnavailable` | 突增、滚动重启、没有历史数据、短暂失败四类场景的结果与设计一致 |
| 恢复吊销记录与 CRL 编号的 SQL（PostgreSQL 17，迁移中的表结构） | 吊销补写成功，编号提升；重复执行结果不变 |
| CRL 出具（现有 pki 代码，经 gRPC，PostgreSQL 17 与 NATS 容器，本地 KMS） | 50000 条、15 个节点同时调用：时限 1 秒时 8～10 个超时，时限 5 秒与更长时全部成功，最慢 1.7～3.1 秒。各自每秒最多一次、持续 60 秒、时限 10 秒时没有失败，两轮最慢 8.6 秒与 3.2 秒；合并间隔取 10 秒时最慢 3.5 秒。10000 条、15 个节点最慢 0.4 秒 |
| `make ci` | 2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描 |

原型只用于验证设计，没有提交。CRL 的耗时在开发机上测得，同时有其他负载，只用于确定时限的量级。以下内容未经运行验证：`BackendDeadline` 中间件与新的退出时限、路由集合一致的单测、`signer-check` 组件、同步等待的内存估算、绑定查询的容量判定，分别由 GW-P2-1、GW-P2-2、PKI-P2-2、GW-P2-11、PKI-P2-5 验证。

### 2.4 遗留问题与后续事项

- 告警、指标与规范条目的登记随对应任务合入：observability 的 `iot_pki_signer_ready`（PKI-P2-2）、SEC-25 的告警说明（IAM-P2-13）、messaging-nats 的缺口判定说明（GW-P2-3）。
- 开放问题见 iam 附录 B.8、apigw 附录 B.8、pki 附录 A.7。
