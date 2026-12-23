# 0109 接受 P2 依赖的五份 ADR

| 项目 | 内容 |
|---|---|
| 编号 | 0109 |
| 日期 | 2026-12-22 |
| 阶段 | P2 |
| 状态 | 进行中 |
| 关联 | [0100 P2 数据面共享契约冻结](0100-p2-data-plane-contracts.md)、[数据面契约 §17.2 Q2](design/data-plane.md#172-开放问题)、[ADR-0023](adr/0023-ratelimit-self-implemented-gcra.md)、[ADR-0036](adr/0036-long-running-task-framework.md)、[ADR-0039](adr/0039-pki-device-certificate-binding.md)、[ADR-0040](adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[ADR-0041](adr/0041-state-conditional-update-idempotency.md) |

## 一、计划

### 1.1 背景与目标

P2 依赖五份仍为「提议」的 ADR。数据面契约 §17.2 Q2 要求 ADR-0040、0041 在 processor、command、scheduler 设计开工前接受，ADR-0023、0036、0039 在 P2 实现前评审。仓库所有者于 2026-12-22 决定接受 ADR-0040、0041，并同意 ADR-0023、0036、0039 对照 P1 代码核对后接受。本次完成核对、状态变更，并使规范与设计文档按已生效的决策表述。

### 1.2 范围

- 做：
  - ADR-0040、0041 改为「已接受」，删除规范、总体设计与数据面契约中以两份 ADR 的接受为条件的生效标注，修订 AGENTS.md §6 的 NATS 条目。
  - ADR-0023、0036、0039 对照 P1 已实现的代码核对正文，订正不一致之处后改为「已接受」，同步引用它们状态的设计文档。
  - 更新 ADR 索引与数据面契约 §17.2。
- 不做：其他提议中的 ADR（0021、0022、0031、0032）；代码行为改动；P2 服务设计（0101～0108）。

### 1.3 方案要点

1. ADR-0040、0041 的决策与约定不变，只把以「接受」为条件的表述改为现行规则。
2. ADR-0023、0036、0039 各由一名评审者对照代码、规范与数据面契约核对，另一名独立核实，只采纳核实成立的发现。发现需要业务或风险取舍的问题时先请所有者决定。
3. 编号 0101～0108 已分配给并行编写的 P2 服务设计，本次使用 0109。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无代码行为改动；P2 的 processor、command、scheduler 可按 ADR-0040、0041 设计与实现 |
| API / proto | 只修订注释，字段不变 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无字段变化；MQ-03、MQ-32 与消费者表的条件标注删除后规则立即生效 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

ADR 接受后正文不再修改，后续变化只能由新 ADR 取代，因此核对须在提交前完成。

### 1.6 验证方式

检索确认没有遗留的条件标注与过时状态；执行 `make docs-lint` 与 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0109-p2-dependent-adr-acceptance.md` | 本记录 |
| 修改 | `docs/adr/0040-scheduler-timers-grpc-and-timers-stream.md`、`docs/adr/0041-state-conditional-update-idempotency.md` | 改为已接受，删除以接受为条件的表述；ADR-0041 约定 3 注明 `pkg/lro` 步骤事务内扣减配额的例外 |
| 修改 | `docs/adr/0023-ratelimit-self-implemented-gcra.md` | 订正后接受：服务必须使用专属 key 前缀；Valkey 故障时降级或拒绝由使用方按用途选择，单次判定须有时间上限；依赖表述限定为分布式限流 |
| 修改 | `docs/adr/0036-long-running-task-framework.md` | 订正后接受：区分步骤结果 `Fail` 与返回错误的 DLQ 行为；写明部分取代 ADR-0008「幂等」第 3 条；事务外写入须可安全重做；durable 命名、对象键、`Store.Committed`、任务推送的消息与授权、每步等待时间 |
| 修改 | `docs/adr/0039-pki-device-certificate-binding.md` | 订正后接受：核验顺序与租户来源；CRL 不可用时改查 pki 主库，编号倒退时拒绝；吊销通知到全部节点并周期复核；按模板补全影响与相关链接 |
| 修改 | `docs/adr/README.md` | 五份 ADR 的状态、日期与取代关系 |
| 修改 | `AGENTS.md` | §6 NATS 条目写明不使用 inbox 的三类消费者 |
| 修改 | `docs/standards/{messaging-nats,layering,api-design,database-postgresql,security,code-review-checklist}.md` | 删除条件标注；MQ-32、MQ-34 登记例外与 connector 断开会话类；API-72 任务结果不含下载地址；PG-48 补 `pkg/lro.Migration`；SEC-24 区分在线的中间 CA 与离线的根 CA 私钥 |
| 修改 | `docs/architecture/platform-design.md`、`docs/protocol/device-protocol-v1.md` | 幂等手段、CA 私钥与 CRL 获取方式的表述 |
| 修改 | `docs/design/{data-plane,device,pki,apigw}.md` | ADR 状态、Q2 等开放问题的结论、证书吊销与绑定缓存、消费者幂等类别与条件键、CRL 容量上限 |
| 修改 | `docs/ops/runbooks/pki/iot-pki-crl-{capacity-high,signing-failures}.md` | CRL 不可用时的影响与处置 |
| 修改 | `api/proto/iot/event/v1/node_control.proto`、`api/proto/iot/device/v1/device_import_task_service.proto` 及生成代码 | 只修订注释 |

### 2.2 与计划的偏差

- 核对 ADR-0023、0036、0039 得到 25 条发现，独立核实后全部成立。其中「connector 取不到新 CRL 时是否放行」属于风险取舍，由仓库所有者决定为改查 pki 主库。
- ADR-0039 在所有者决定之外补充了三点，使各条约定能同时成立：CRL 拉取失败不影响断开会话与通知其他节点；编号倒退期间保留已建会话；编号相同而内容不同也按数据回退处理。
- 复核发现 MQ-34、评审清单与总体设计仍无条件要求 inbox，与 ADR-0036、0041 矛盾，一并修订。MQ-32 增加 connector 断开会话的一类，依据为 ADR-0035 约定 4 与 ADR-0039 约定 5。
- 两个 proto 文件的注释与 ADR-0036、0039 不一致，修订注释并重新生成代码。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| 两个视角复核全部差异 | 10 条问题均属实并已修订 |
| 检索「接受后生效」等条件标注与五份 ADR 的「提议」标注 | `docs/standards`、`docs/architecture`、`docs/design`、`docs/ops`、`docs/protocol` 中没有遗留 |
| `make proto`、`make lint-proto` | 通过，生成代码只有注释变化 |

### 2.4 遗留问题与后续事项

- pki：就绪检查包含签发材料，每次都向 KMS 解封中间 CA 私钥。KMS 持续故障时全部 pki 副本会被摘除，绑定查询随之不可用，ADR-0039 约定 4 的「改查主库」在这种情况下不起作用。connector 接入前须把签发材料从就绪检查中分离（pki 设计第 15 节）。
- `pkg/lro`：默认 durable 名按 ADR-0036 约定 2 把 kind 的下划线换成连字符，由数据面契约 T2-9 实现。
- AGENTS.md §6 列出三类不使用 inbox 的消费者，MQ-32 另登记了 connector 断开会话的一类，是否写入 AGENTS.md 由仓库所有者决定。
- 仍为提议的 ADR：0021、0022、0031、0032，P2 不依赖它们。
