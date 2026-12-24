# 0116 按八份服务设计修订 P2 共享契约与规范

| 项目 | 内容 |
|---|---|
| 编号 | 0116 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [P2 数据面共享契约](design/data-plane.md) 与 [0100](0100-p2-data-plane-contracts.md)；[0101](0101-connector-mqtt-design.md)～[0108](0108-device-sdk-simulator-design.md) 八份服务设计；[0110](0110-p2-design-adrs.md) |

## 一、计划

### 1.1 背景与目标

八份服务设计在细化时提出了对共享契约的修订，以及需要登记到规范、总体设计、设备协议与 P1 服务设计的内容。同一处常被几份设计同时涉及，逐份合入会反复改写并留下不一致。本次一次合入，使共享文件与八份设计一致，成为共享库（T2）与服务实现的依据。

### 1.2 范围

- 做：
  - 修订 `docs/design/data-plane.md`：流程、消费者、键、授权、容量与验收、T2 共享库接口；
  - 登记指标、告警、授权、消费者、受控例外与依赖到 `docs/standards/`；
  - 同步总体设计、设备协议、P1 服务设计与 proto 注释；
  - 跨服务一致性复核，修正复核发现的问题。
- 不做：共享库与服务代码、compose、Helm、Prometheus 规则与 runbook。它们由实现任务修改，取值写在各设计的附录「随实现任务登记的共享配置与代码」。

### 1.3 方案要点

- 每处修订的原因写在提出它的设计中，共享文件只写现行规则。
- 两份设计对同一处给出不同文字时，以负责该行为的服务设计为准。
- 规范例外按推荐方案写入，并在第 2.4 节列出，由仓库所有者确认。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | P1 服务无代码改动；iam、apigw、device、product、pki 的设计登记新调用方、后端与权限 |
| API / proto | 只改注释，并新增 `iot.scheduler.v1` 的审计摘要消息；北向接口随各服务设计提交 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 不新增事件类型；消费者与授权表有调整 |
| 配置 / 部署 | 无，取值见各设计附录 |

### 1.5 风险与回滚

只改文档与 proto 注释。P2 服务尚未实现，修订没有已上线的使用方；需要撤销时回退本次提交。

### 1.6 验证方式

跨服务一致性复核（上行与会话、下行与指令、查询与推送、SDK 与平台、登记完整性）；`make lint-proto`、`make lint-breaking`、`make docs-lint`、`make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0116-p2-contract-revision.md` | 本记录 |
| 新增 | `api/proto/iot/scheduler/v1/audit.proto` | 分片租约任期的审计摘要（PG-28 受控例外的汇总审计） |
| 修改 | `api/proto/iot/{device,event,iam,product,scheduler,script}/v1/*.proto` | 只改注释：字段填写规则、调用方、错误原因的产生条件 |
| 修改 | `api/gen/**`、`docs/api/error-codes.md` | 由 `make proto` 生成 |
| 修改 | `docs/design/data-plane.md` | 见下表 |
| 修改 | `docs/design/jetstream.md` | 四个新流的单分区容量、本地与压测环境的 `stream_budget_bytes` 与 `max_file_store` |
| 修改 | `docs/design/{iam,apigw,device,product,pki}.md` | 新的调用方、权限码、角色模板、后端与按后端的截止时间、`device-status` 的消费参数 |
| 修改 | `docs/architecture/platform-design.md` | 服务清单、功能清单、存储与关键链路、阶段计划 |
| 修改 | `docs/protocol/device-protocol-v1.md` | 错误码、限流与配额、透传、断开原因、SDK 保留的错误码范围 |
| 修改 | `docs/ops/local-environment.md` | P2 服务的 NATS 与 Valkey 账号、压测 profile |
| 修改 | `docs/standards/{api-design,configuration,database-postgresql,database-tdengine,dependency-management,layering,logging,messaging-nats,observability,security,testing}.md` | 指标与告警登记、授权表、消费者登记、受控例外、TDengine 写入与查询规则 |
| 修改 | `docs/adr/0046-tdengine-reader-write-risk-acceptance.md`、`docs/adr/README.md` | 状态改为已接受 |

共享契约 `docs/design/data-plane.md` 的主要修订：

| 章节 | 修订 |
|---|---|
| §5.1～§5.3 | 登记、注销与节点回收的先后次序；吊销水位与代标记；防抖登记失败时的处理 |
| §5.5～§5.8 | 离线排队与补发、指令状态的合并规则、同步调用的时限、广播回执的计数口径 |
| §5.9 | 脚本池不可用或租户过载时转存 SCRIPT_RETRY；解码输出的处理与数据点上限 |
| §5.15、§5.16 | 实时推送的主题与权限；死信单条与批量重放的边界 |
| §6 | 新增流、消费者参数、core 订阅；与 NATS 规范第 9 节逐项相同 |
| §8、§9、§11 | gRPC 调用总览与截止时间、Valkey 键全表、NATS / Valkey / TDengine 授权 |
| §12、§13 | 提交点、幂等、故障场景、容量与验收映射 |
| §16 | T2 共享库 18 项的接口与验收 |

### 2.2 与计划的偏差

- ADR-0046 随本次改为已接受，由仓库所有者授权编写者决定。
- 上下线记录 `StatusLog` 不返回接入节点与设备来源地址，这两项只由连接日志返回。该消息随 [0103](0103-data-design.md) 新增，没有使用方。

### 2.3 验证结果

| 检查 | 结果 |
|---|---|
| 跨服务一致性复核（上行与会话、下行与指令、查询与推送、SDK 与平台、登记完整性） | 29 条，其中 5 条必须修改；全部属实并处理 |
| `make proto`、`make lint-proto`、`make lint-breaking` | 通过；全部 `errors.proto` 的 reason 没有重复，没有不兼容的改动 |
| 完整检查 `make ci` | 2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描 |

### 2.4 遗留问题与后续事项

- 按推荐方案写入、由仓库所有者确认的事项集中列在 [P2 设计交接](0120-p2-design-handoff.md)第 3.6 节，不影响开工。
- 共享配置与代码中的取值（compose、授权、告警规则、指标预置）由实现任务写入，见各设计的附录。
- 容量与时延的数值多数来自单机实测与推算，由各服务的压测任务回填。
