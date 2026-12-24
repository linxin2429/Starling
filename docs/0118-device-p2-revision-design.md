# 0118 device 的 P2 修订设计

| 项目 | 内容 |
|---|---|
| 编号 | 0118 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) 第 6.6、6.11、6.13、6.14、10、12、18、19.2 节与附录 A D-N-2、D-N-3、D-N-16、D-N-21；[P2 数据面共享契约](design/data-plane.md) §5.13、§6.4、§8.1、§11.1、§16；[processor 设计](design/processor.md) §6.9；[script 设计](design/script.md) §7.1；[push 设计](design/push.md) §9.3、附录 B.2；[device-sdk 设计](design/device-sdk.md) §6.12；[0057 P1 device 设计](0057-device-design-and-contracts.md)；[0116 P2 契约修订](0116-p2-contract-revision.md) |

## 一、计划

### 1.1 背景与目标

device 在 P1 完成了设备注册、认证上下文、设备集合解析、状态落库与导入导出。进入 P2 后，这些能力第一次接到真实流量，另有几项登记为 P2 的事项还没有设计：

| 来源 | 需要 device 给出的内容 |
|---|---|
| 附录 A D-N-2、共享契约 §5.13 | 在线调试注入的北向接口、授权、审计、限流、信封与结果查看方式 |
| 附录 A D-N-3、ADR-0036 约定 10 | 导入导出任务状态推送的接入点 |
| 附录 A D-N-16 | `device-status` 是否改为批量写入的判定方法 |
| 附录 A D-N-21 | 状态事件发布权的兑现位置 |
| push 设计附录 B.2 | `DeviceConnectivity.epoch` |
| device-sdk 设计 §6.12 | 在线设备数的精确 `total_size` |
| connector、command、data、push 设计 | `ResolveDeviceTargets` 与认证上下文的新调用方与到达率 |

目标是给出可以直接开工的设计、契约与任务拆分，并以实测数据确定 `device-status` 在真实流量下的参数。

### 1.2 范围

- 做：
  - 修订 `docs/design/device.md`：目标 G11～G13、决策 D25～D28，第 6.6、6.7、6.11 节的 P2 内容，新增第 6.13 节（在线调试注入）与第 6.14 节（任务状态推送），以及 API、事件与授权、配置、容量、可靠性、安全、监控、测试、发布、任务拆分、开放问题与附录；
  - 修改 `api/proto/iot/device/v1/`：新增 `DebugDevice`、`DeviceConnectivity.epoch`、错误原因与审计摘要；
  - 以同一组 SQL 测量状态落库的吞吐，确定并发、连接池与 MaxAckPending；
  - 契约合入所需的代码：错误哨兵与中英文消息、iam 的菜单操作、apigw 的路由数断言；
  - 同步共享契约、NATS 规范与 iam、processor 设计。
- 不做：
  - 功能实现、配置文件、告警规则、看板与 runbook，由设计第 19.2 节的任务修改；
  - `docs/standards/observability.md` 的指标标签与告警条件，随 DR-2、DR-3 登记；
  - P4 及以后的事项。

### 1.3 方案要点

- **在线调试注入**：`POST /api/v1/{name=devices/*}:debug`，权限码 `device:device:debug`，接受 USER 与 APP。校验设备可见、已启用与 Topic 允许后，先提交审计，再同步发布 `simulated = true` 的信封到 `iot.up.{p}.sim`，返回 mid。审计提交之前的步骤须在请求截止前 3.5 秒完成，否则返回 `UNAVAILABLE`、不注入。报文内容由 processor 判定，调用方按 mid 在 data 查看结论，属性值经 push 推送。
- **注入的隔离边界**：模拟数据不写入时序库与最新值，不改变指令与设备状态；脚本执行与真实上行共用脚本版本的熔断与租户名额，登记为已知缺口与 Q20。
- **状态落库**：仍逐条处理。每分区并发 1 → 2，业务池 16 → 24，MaxAckPending 400 → 512。指标增加 `state` 标签，过期告警只看 ONLINE。
- **D-N-16**：以 `p2-reconnect-storm` 判定，通过条件与批量方案写在设计第 12 节。
- **任务状态推送**：触发点与发布都在 `pkg/lro`（T2-9），device 只在装配时提供发布器与资源名。
- **读取契约**：`epoch` 随连接状态返回；`total_size` 在不超过 10 万台时精确，现有实现已满足，补集成测试固定。
- **内部接口**：白名单增加 connector（设备集合）与 push，不新增方法；`ResolveDeviceTargets` 的全部目标返回 `device_name`（字段已由 `4db3204` 加入 proto，由 DR-1 实现，先于 command C3 与 connector C9）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device；apigw 增加一条路由；iam 增加一个菜单操作；connector、command、data、push 为已有内部接口的调用方 |
| API / proto | `DeviceService.DebugDevice`、`DeviceConnectivity.epoch`、`DEVICE_DEBUG_TOPIC_NOT_ALLOWED`、`DeviceDebugAuditSummary`，都是兼容新增；其余为注释 |
| 数据库 / 迁移 | 无（`device_connectivity` 已有 `epoch` 列） |
| 事件契约 | device 新增两处生产：`iot.up.{p}.sim`、`rt.{tenant}.task`；审计动作 `debug_requested`、`debug_failed`；不新增事件类型 |
| 配置 / 部署 | `ratelimit.debug`；业务池默认 24；`internal.callers` 增加两项；NATS 授权增加 `iot.up.*.sim`、`rt.*.task` 与 UPLINK 的 `STREAM.INFO`（T2-17） |

### 1.5 风险与回滚

| 风险 | 处理 |
|---|---|
| 模拟数据混入真实数据 | device 只有 `.sim` 的发布权，processor 按 subject 强制模拟语义；P2 的消费者都跳过模拟事件，P3 新增的消费者由 D-N-28 约束 |
| 反复注入使脚本失控的报文，打开该产品脚本的熔断，真实透传上行与透传指令受影响 | 限流、审计与 `IotScriptCircuitOpen` 告警；先用 product 的 `RunScriptDraft` 检查脚本（设计第 14 节已知缺口、Q20） |
| 缺少 `iot.up.*.sim` 或 `rt.*.task` 的发布授权时 device 照常就绪，注入一律 `TIMEOUT`，任务推送丢失 | 上线 device 之前以 device 用户执行授权用例（设计第 18 节） |
| device 在 DR-1 之前的版本不返回 `device_name`，下发、会话查询与踢线失败 | command 与 connector 在 DR-1 之后上线，此后 device 不单独回滚到 DR-1 之前 |
| 单机实测的吞吐在生产的同步复制下达不到 | 单条提交 8 ms 时合计并发 32 仍约 4000 条/秒，高于尖峰；最终以压测判定（DR-6） |
| 每副本连接数由 38 增至 46 | 第 12 节已重算连接预算，扩副本前按表核对 |

本次只改文档与 proto，P2 实现尚未开始；需要撤销时回退本次提交。

### 1.6 验证方式

- proto：`buf lint`、`buf format -d --exit-code`、`buf breaking`（对 `main`）、api-linter、错误原因唯一性检查；在临时副本中生成代码并运行受影响模块的单元测试，找出必须同次提交的修改。
- 文档：markdownlint、Mermaid 渲染、改动记录命名检查。
- 参数：以 pgbench 重放 `device-status` 与在线计数的 SQL。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0118-device-p2-revision-design.md` | 本记录 |
| 修改 | `docs/design/device.md` | P2 修订，范围见第 1.2 节 |
| 修改 | `docs/design/data-plane.md` | §11.1、§16.17、§17.1：device 的授权、授权用例与任务归属 |
| 修改 | `docs/design/{processor,iam}.md`、`docs/standards/messaging-nats.md` | 模拟信封共用熔断；「在线调试」菜单操作；UPLINK 的 `STREAM.INFO` |
| 修改 | `api/proto/iot/device/v1/device_service.proto` | 新增 `DebugDevice` 与请求、响应消息 |
| 修改 | `api/proto/iot/device/v1/types.proto` | `DeviceConnectivity.epoch = 5` |
| 修改 | `api/proto/iot/device/v1/errors.proto` | 新增 `DEVICE_DEBUG_TOPIC_NOT_ALLOWED = 7`；`DEVICE_DISABLED`、`DEVICE_PRODUCT_NOT_FOUND` 的注释增加调试注入 |
| 修改 | `api/proto/iot/device/v1/audit.proto` | 新增 `DeviceDebugAuditSummary` |
| 修改 | `api/gen/**`、`docs/api/error-codes.md` | 由 `make proto` 生成 |
| 修改 | `services/device/internal/{biz,service}/errors.go` | `DEVICE_DEBUG_TOPIC_NOT_ALLOWED` 的哨兵与英文模板 |
| 修改 | `services/device/server/server_integration_test.go` | 鉴权矩阵增加 `DebugDevice`，实现之前返回 `UNIMPLEMENTED` |
| 修改 | `services/iam/internal/data/catalog/{menus,role_templates}.yaml`、`catalog_test.go` | 菜单操作「在线调试」，`catalog_version` 6，角色模板不变 |
| 修改 | `services/apigw/server/{backends_test,register_docs_integration_test}.go` | device 的路由数 30 |

### 2.2 与计划的偏差

- 没有得到 PubAck 时返回 `TIMEOUT`（metadata `mid`）而不是 `UNAVAILABLE`。apigw 把后端的 `UNAVAILABLE` 当作「确定未执行」并允许用同一幂等键重试（API-82），而此时报文可能已经注入。
- `mid` 与 `receive_time` 规定为同一时刻生成：data 按 mid 的时间前缀 ± 1 秒查找报文记录（data 设计 §6.8）。
- `device-dom-product` 与两个任务消费者的 MaxAckPending 小于 MQ-53 的算式。它们用这个值限定全部副本合计的并发，保持不变，在设计第 10 节写明为偏差。

P2 部分第 1 轮评审共 4 条发现（1 条 must-fix、3 条 should-fix），核实后都属实，处理如下：

| 发现 | 核实依据 | 处理 |
|---|---|---|
| `DeviceTarget.device_name` 没有任务承接 | `biz.DeviceTarget` 没有名称字段，`targetColumns` 不含 `d.name`，service 只填 `device_id` 与 `product_id` | 列入 DR-1 的内容、文件与验收；第 17 节增加五种目标的用例；第 18、19.2 节写明先后与回滚限制 |
| 注入会打开已发布脚本的熔断 | script 设计 §7.1 的熔断键为（租户、产品、脚本版本），processor 设计 §6.9 对模拟信封没有另行区分 | G11、D18、第 6.13 节写明隔离边界；第 14 节登记已知缺口；Q20 登记是否分开；proto 注释提示先运行 `RunScriptDraft` |
| 审计提交前没有时限，复核出错的返回值没有规定 | 等待连接、最长 3 秒的产品配置回源与审计事务只受请求时限约束 | 第 6.13 节规定审计提交之前的步骤在请求截止前 3.5 秒完成，否则返回 `UNAVAILABLE`。这条时限已覆盖产品配置与 `Recheck`，不另设合计上限；`Recheck` 出错返回 `UNAVAILABLE` |
| 只缺发布授权时 device 照常启动 | `mq.VerifyStreams` 只读取流信息；在 NATS 2.15.2 上复现 | 第 13、18 节写明实际表现与检测方式；第 10 节的两项「允许」用例通过后才上线 device |

### 2.3 验证结果

**契约与配套代码**

- `make lint-proto`、`make lint-breaking`、`make check-generated`：通过，reason 全局唯一。
- iam、product、device、apigw、pki 的单元测试：通过。
- 集成测试：device 的 `TestServeAllRPCsAuthorized` 覆盖 `DebugDevice` 的鉴权；apigw 的 `server` 包全部通过，接口文档含新路由。
- `make ci`：2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描

**NATS 授权**（NATS 2.15.2 容器）

- device 用户只有 `$JS.API.INFO` 与 UPLINK 的 `STREAM.INFO` 时，`mq.VerifyStreams` 返回成功；JetStream 发布等满 2 秒后超时，流中没有消息；core 发布与 `Flush` 都返回成功。权限拒绝只出现在异步错误回调中。
- device 用户有 `iot.up.*.sim` 与 `rt.*.task` 时，带不可能匹配的 `Nats-Expected-Last-Subject-Sequence` 发布 `iot.up.0.sim`，得到 `err_code` 10071，没有写入消息；发布 `iot.up.0` 与 `rt.t.prop` 被拒绝，发布 `rt.t.task` 没有权限拒绝。

**状态落库实测**（PostgreSQL 17 容器，`shared_buffers` 256 MB，同步提交；应用账号与 `FORCE ROW LEVEL SECURITY`；25 万台设备，10 万台随机切换状态；本机 16 核，同时有其他负载）

| 写法 | 并发 | 结果 |
|---|---|---|
| 逐条事务 | 8 / 16 / 24 / 32 | 1822 / 3764 / 4493 / 7387 条/秒，延迟约 4.3～4.5 ms；24 并发一次受同机负载影响 |
| 逐条事务，按 3400 条/秒到达 | 16 | 平均延迟 20.6 ms，其中排队 16 ms，最长排队 180 ms |
| 逐条事务，按 3400 条/秒到达 | 32 | 平均延迟 4.8 ms，其中排队 0.4 ms，最长排队 31 ms |
| 批量 UPSERT，每批 100 条、单租户 | 4 / 8 | 约 6.3 万 / 12 万条/秒，每批 6.3～6.6 ms |
| 在线计数，10 万台在线、两个产品取或 | 1 | 结果精确，44 ms；32 并发写入时 50～53 ms |

- 约 46 万次更新产生 263 MB WAL（每条约 570 字节）；约 354 万次更新后表由 36 MB 增至 87 MB、索引由 44 MB 增至 72 MB，期间 autovacuum 执行 5 次。

### 2.4 遗留问题与后续事项

1. 实现由设计第 19.2 节的 DR-1～DR-6 完成。`DebugDevice` 在 DR-3 合入之前返回 `UNIMPLEMENTED`，`DeviceConnectivity.epoch` 在 DR-1 合入之前恒为 0。
2. 开放问题 Q16～Q20 待评审：应用主体能否注入、禁用的设备能否注入、64 KiB 上限、是否支持模拟下行、注入触发的脚本执行是否与真实上行分开熔断。Q16 须在接口发布前决定。
3. 吞吐数据来自单机 PostgreSQL，最终由 DR-6 的压测判定。
