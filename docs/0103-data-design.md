# 0103 P2 data（writer + api） 设计与契约

| 项目 | 内容 |
|---|---|
| 编号 | 0103 |
| 日期 | 2026-12-22 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [data 服务设计](design/data.md)；[P2 数据面共享契约](design/data-plane.md) §5.14、§5.16、§6、§10、§15.4、§17.1；[总体设计](architecture/platform-design.md) §2、§5.5、§6「data」、§10；[TDengine 规范](standards/database-tdengine.md)；ADR-0005、ADR-0008、ADR-0019、ADR-0028、ADR-0033、ADR-0036、ADR-0041、[ADR-0046](adr/0046-tdengine-reader-write-risk-acceptance.md)；[0100 P2 数据面共享契约冻结](0100-p2-data-plane-contracts.md) |

## 一、计划

### 1.1 背景与目标

P2 数据面需要 data 服务把 EVENTS 与 TRACE 写入 TDengine 与 Valkey，并对外提供查询与死信管理。共享契约（0100）已确定事件、消费者、库表归属与授权边界，留给 data 设计的事项列在数据面契约 §17.1。本次完成 data 服务的设计文档与北向 proto，使实现任务可以并行开工。

### 1.2 范围

- 做：
  - 新建 `docs/design/data.md`：writer 与 api 两个部署单元的完整服务设计，回答数据面契约 §15.4、§17.1 分配给 data 的全部事项，包括 TDengine 写入与熔断、schema 管理器的执行方、`cmd_log` 的串行方式、`prop_ext` 的主键派生、档位路由、最新值回填、查询保护、按 mid 查全链路、死信重放与批量重放任务、读写隔离。
  - 新建 `api/proto/iot/data/v1/`：属性查询、设备流水查询、全链路查询、死信管理、批量重放任务五个北向服务，以及错误原因与审计摘要。
  - 以 TDengine 3.4.3.9 实测影响设计的几项行为，结论写入设计：data-api 专用 taosAdapter 的 SQL 拒绝规则、查询超时、逐列最新值语句、属性分开上报时的翻页与窗口聚合、磁盘空间不足时的读写行为，以及按（产品 × 列集合）拆分语句时的写入与补写速率；以 Valkey 8.1.11 实测写满与只读时的应答。
  - 整理需要在共享文件登记的内容与对共享契约的修订，由 [0116](0116-p2-contract-revision.md) 与其他服务设计的修订一次合入。
- 不做：
  - 服务代码、迁移、部署配置与共享库改动，由设计 §19 的实现任务完成。
  - 状态分析、统计计量、异步导出、降采样、仪表盘配置、轨迹回放、设备日志等后移项，只在设计 §3 注明承接阶段。
  - 数据面契约、规范与其他服务设计的修改，由 0116 完成。

### 1.3 方案要点

- **writer**：按存储拆分的独立消费者。`data-writer-tdengine` 写属性、扩展属性、事件与状态；`cmd_log` 需要先读后写，由选主运行的 `data-writer-cmdlog` 单独消费，保证同一指令串行；`data-writer-trace` 写 `iot_trace`；`data-writer-latest` 写 Valkey 最新值并在发现键不完整时回填。写会话按语句固定，同一条语句的分组合并执行，使补写速率高于流入。TDengine 熔断由写 TDengine 的消费者共用；`data-writer-tdengine` 在 product 或补偿通道不可用时、`data-writer-latest` 在 Valkey 不可写时同样暂停拉取，正常消息不进 DLQ。
- **schema 管理器**：按 ADR-0005 约定 5 由 leader 执行全部 DDL，执行前先登记目标结构，并定期核对实际结构；写入补偿（缺表、缺列、列宽不足）经 PG 表 `schema_request` 转交 leader，写入方等待结果后重试一次；属性是否已声明由写入方按存储 schema 判定。
- **属性目录**：列到属性的对应关系由物模型正向生成，writer 的回填与 api 的查询共用，已废弃的属性仍可查询。
- **api**：查询经受限构造器，每个租户同时执行的语句数有上限，一个租户的慢查询占不满连接池；对象级授权经 device `ResolveDeviceTargets`；租户换过档时合并各库的结果，空窗口的填充在合并后计算；死信只对平台租户用户开放，重放前先提交审计，并按来源消费者登记表核对原 subject；批量重放按 `pkg/lro` 分步执行。
- **读写隔离**：data-api 只访问专用 taosAdapter。实测拒绝规则能拦截 DDL 与删除语句，不能拦截 INSERT、STMT、STMT2 与 schemaless 写入，其中 schemaless 还能改变表结构；按 ADR-0046 以只读句柄、日志告警、结构核对与 NetworkPolicy 补偿。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | data 新服务（writer、api）；iam 权限目录、apigw 后端登记随实现任务修改 |
| API / proto | 新增 `iot.data.v1`，全部为新文件，`buf breaking` 无基线冲突 |
| 数据库 / 迁移 | 设计 data 的 PG 库（`tenant_storage`、`super_table`、`schema_request`、`data_tenant_usage`、`data_task`、`mq_outbox`、`mq_inbox`）与 TDengine 固定超级表；本次不建表 |
| 事件契约 | 不新增 ce-type；调整 `cmd` 事件的消费者、`iot:dp:*` 的一个保留字段与一个探测键、暂停拉取的条件、data-writer 调用的 product 接口、data-api 调用的 iam 接口与共享库任务的内容（见设计附录 B） |
| 配置 / 部署 | 设计 data-api 专用 taosAdapter、KEDA 与 HPA、taosKeeper、NATS 与 Valkey 授权、告警；本次不改部署 |

### 1.5 风险与回滚

- 专用 taosAdapter 不能拦截写入：ADR-0046 已接受剩余风险；补偿措施全部到位并通过测试之后，data-api 才可在生产环境上线（设计 §14），不影响实现。
- 设计依据的契约修订随 0116 合入，两者须一起合入主干，否则设计与数据面契约不一致。
- 本次只新增文档与 proto，回滚即删除新增文件。

### 1.6 验证方式

- `api/proto/iot/data/v1` 通过 `buf format`、`buf lint` 与 api-linter；reason 与全部 `errors.proto` 无重复。
- `docs/design/data.md` 与本记录通过 markdownlint 与 Mermaid 渲染校验。
- 逐项核对数据面契约 §15.4、§17.1 的 data 事项在设计中有明确结论。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/design/data.md` | data 服务设计；附录 C 为随实现任务登记的共享配置与代码 |
| 新增 | `docs/0103-data-design.md` | 本记录 |
| 新增 | `api/proto/iot/data/v1/{property,device_log,message_trace,dlq_message,dlq_replay_task}_service.proto` | 五个北向服务，18 个方法 |
| 新增 | `api/proto/iot/data/v1/{types,errors,audit}.proto` | 公共消息、11 个错误原因、审计摘要 |
| 新增 | `api/gen/go/iot/data/v1/`、`api/gen/openapi/iot/data/v1/` | 由 `make proto` 生成 |
| 修改 | `docs/api/error-codes.md` | 由 `make proto` 生成，增加 `DataErrorReason` |

### 2.2 与计划的偏差

- 生成代码与错误码文档随 proto 在本次提交。
- 设计需要的数据面契约修订随 0116 合入：
  - §5.14、§6.2、§6.4、§10.2、§11.1、§13.2：`cmd` 事件由独立 durable `data-writer-cmdlog` 消费。
  - §9.1、§12.5、§16.7：`iot:dp:*` 的「已回填」标记与探测键，`pkg/latest` 的接口。
  - §6.4、§12.1、§12.5：`data-writer-latest`、`data-writer-tdengine` 在所依赖的服务不可用时暂停拉取。
  - §10.2、§11.3：专用 taosAdapter 不能阻止写入（ADR-0046）。
  - §10.2、§13.2：`max_stmts_per_conn` 的口径与恢复补写速率。
  - §8.1、§11.4：data-writer 调用 `product.ResolveThingModel`；data-api 不调用 iam `ExpandDepartments`。
  - §12.5、§16.1、§16.10、§16.18：共享库任务 T2-1、T2-10 的补充要求，以及 T2-18 `pkg/audit` 支持失败结果。
- 规范例外随 0116 登记：API-13 允许 `dlqMessages/{sequence}` 使用 DLQ 流序号作为资源 ID。其余登记到规范、总体设计、iam 与 apigw 设计的内容同批合入，对应条款见设计附录 B。

### 2.3 验证结果

- 独立复核四轮，发现逐条核实并处理，结论写入设计。
- TDengine 3.4.3.9 实测（临时容器）：
  - 专用 taosAdapter 的拒绝规则能阻止 DDL 与删除语句，不能阻止 INSERT、STMT、STMT2 与 schemaless 写入；schemaless 能新建超级表、加列、加标签、加宽字符串列。
  - 200 个产品 × 5 种列集合（1000 条语句）时，写会话按语句固定并合并同语句的分组，两个进程合计补写约 5.1 万行/秒，现有写入方式约 4800 行/秒；taosAdapter 为每条缓存语句占用一个线程和约 350 KB 内存。
  - 逐列取最新值与采样时间，10～20 列约 4～5 毫秒，500 列约 280 毫秒，因此每条语句不超过 100 列。
  - 未上报的列为 NULL：不加非空条件时，翻页得到空记录，`TWA` 把没有数据的窗口算成 0；`FILL(PREV)`、`FILL(NEXT)` 会复制 `COUNT` 与 `SUM`；`BIGINT` 直接求和溢出时返回错误的值而不报错。
  - 占满数据目录后写入返回 `0x012E`，`SERVER_STATUS()` 仍然成功；释放空间后 8 秒内恢复写入。
- Valkey 8.1.11 实测：写满后 `EVAL` 返回 `OOM`，降为副本后返回 `READONLY`，两种情形下 `PING` 都成功。
- `IotDataReplayUnaccounted` 的表达式用 promtool v3.16.0 验证：上行重放、转存 SCRIPT_RETRY、两个池批量转存与 SCRIPT_RETRY 死信重放都不触发，伪造的重放触发。
- `api/proto/iot/data/v1` 通过 `buf lint`、`buf format`、api-linter 与错误原因唯一性检查。
- 设计与本记录通过 markdownlint，设计的 13 个 Mermaid 图渲染成功。
- `make ci` 的全部检查项：2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描。

### 2.4 遗留问题与后续事项

需要确认的事项（设计第 20 节）：

- Q1：死信资源 ID 使用 DLQ 流序号，已作为 API-13 的例外登记。
- Q2：查询超时 4 秒受 apigw 的 5 秒限制，长时间范围的聚合可能超时，P3 由降采样与异步导出解决。

已知剩余风险与未验证的部分：

- data-api 被攻破后可以写入或覆盖时序数据，经 schemaless 还能改变表结构，剩余风险由 ADR-0046 接受；其中不改变表结构的写入检测不到；25 小时内同一消费者有合法重放时，数量更少的伪造重放不会被告警发现（设计第 15.2 节）。
- 单表行长、`VARCHAR` 与列数的实际上限由 DA-2 实测；完整链路的吞吐与停机恢复由 DA-10 压测，设计第 12 节的数值来自单机写入实测与估算。
- 角色模板增加 data 的读权限后，缺少这些权限的租户自定义管理角色不能再授予 `tenant_admin`、`tenant_viewer`，须写入发布说明。

实现由设计第 19 节的 DA-1～DA-11 完成；后续阶段的事项见设计附录 A 的 DT-N-1～DT-N-5。
