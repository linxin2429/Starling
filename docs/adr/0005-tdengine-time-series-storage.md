---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0005 TDengine 作为时序存储

## 背景与问题

设备侧数据是平台体量最大的数据（设计文档 §5.5、§9）：

- 数据种类：设备属性（既有数值，也有 text、date、struct/array 展开后的字段）、事件（参数为 JSON 文本）、上下线、指令 / Job / OTA 流水、报文日志、规则执行记录、计量、资产指标。
- 规模：约 500 万子表；写入峰值 10 万行/秒；压缩后约 15GB/天。
- 业务要求：按租户套餐决定保留期（30 / 90 / 365 / 1095 天）；重投或重放时幂等覆盖，不能产生重复行；支持按设备查询历史、窗口聚合、插值、状态分析（运行 / 停机时长）和最新值。

早期选型讨论中，VictoriaMetrics 和 ClickHouse 都曾作为候选。仓库所有者最终决定使用 TDengine（设计文档 §0「已确认的决策」）。本 ADR 记录这一决策、被替换候选的原因，以及开源版的限制与补偿措施。

问题：设备时序数据存在哪里？

## 决策驱动因素

- 数据形态：非数值列（字符串属性、事件参数）必须作为一等公民支持。
- 保留期：能按租户档位设置不同保留期。
- 幂等：重投时按 (ts) 或 (ts, mid) 覆盖写入，而不是产生重复数据。
- 模型映射：产品对应一类表结构，设备对应一张表，便于自动建表与按设备查询。
- 查询能力：窗口聚合、插值、状态窗口 / 事件窗口 / 计数窗口、时间加权平均、最新值缓存。
- 高可用：开源版具备集群与三副本。
- 纯 Go 驱动：`CGO_ENABLED=0` 构建（distroless 镜像）。
- 许可证可控：AGPL 组件只能以独立服务形式使用、不修改源码。
- 仓库所有者的决策。

## 备选方案

- TDengine 3.4.x 开源版
- VictoriaMetrics
- ClickHouse
- TimescaleDB

## 决策结果

选择：「TDengine 3.4.x 开源版」，因为它原生支持非数值列、按库设置保留期、(ts, 第二列) 复合主键覆盖写，超级表 / 子表模型与「产品 / 设备」天然对应，并且内置状态分析类窗口函数；这也是仓库所有者的决策。

落地约定（详见设计文档 §5.5 与 [TDengine 规范](../standards/database-tdengine.md)）：

1. **版本**：3.4.x 版本线，补丁版本固定。开发环境镜像为 `tdengine/tsdb:3.4.3.9`（满足设计文档要求的 ≥ 3.4.2.8，流计算崩溃问题已修复）。开源版许可证为 AGPL-3.0，只作为独立服务部署，不修改源码，并登记在许可证清单中。
2. **库按保留档位划分**：`iot_d30` / `iot_d90` / `iot_d365` / `iot_d1095`（KEEP 对应天数，`REPLICA 3`、`PRECISION 'ms'`、`CACHEMODEL 'both'`），以及 `iot_trace`（15 天）、`iot_ops`（400 天）、`iot_rollup`（降采样）。租户按套餐路由到对应库，大客户可开专属库。
3. **超级表与子表**：每个产品一张 `prop_{pid}`，属性列加 `c_` 前缀；`event`、`status_log`、`cmd_log`、`job_log`、`ota_log` 以 `(ts, mid)` 为复合主键；子表名为 `{前缀}_{deviceId 32 位十六进制}`，写入时自动建表。
4. **标签只放不可变 ID**：`tenant_id`、`product_id`、`device_id`。
5. **schema 演进**：只有 data 服务的 schema 管理器（leader）可以执行 DDL，且只做 `CREATE STABLE IF NOT EXISTS` 与 `ALTER STABLE ADD COLUMN`；物模型已发布的标识符禁止改类型（设计文档 §5.3）。
6. **写入**：driver-go v3 的 `ws/unified` STMT2 参数绑定，按表攒批，同批次内同一设备同一 ts 先合并；全部写成功后才 ack JetStream（ADR-0008）；连接配置多个 taosAdapter 端点。
7. **查询**：只能经 data-api，必须带时间范围、`tenant_id` 条件与 LIMIT；每个租户有并发上限、超时和最大点数。
8. **降采样**：默认由应用层定时任务（scheduler 触发）写入 `iot_rollup`；TDengine 流计算仅作为可选优化，需单独验证后启用。
9. **开源版缺失能力的补偿**：传输加密用服务网格 mTLS；静态加密用磁盘加密（LUKS 或云盘加密）；IP 白名单用 NetworkPolicy（只放行 data 服务）；审计在应用层完成。若有合规硬性要求，再评估企业版。

### 影响

**正面**

- 一个存储覆盖数值与非数值属性、事件和各类流水，不需要为字符串数据再引入第二套存储。
- 保留期按库管理，与租户套餐档位直接对应，到期由数据库自动清理。
- 复合主键覆盖写让重投天然幂等，与至少一次语义配合良好。
- 状态窗口、事件窗口、计数窗口、`INTERP`、`TWA` 等函数直接支撑设备运行分析需求。
- `CACHEMODEL 'both'` 缓存最新值，可用于重建 Valkey 中的最新值。

**负面**

- 开源版缺少传输加密、静态加密、审计、IP 白名单、分级存储和跨集群复制（均为企业版功能），只能用上面的补偿措施覆盖。
- 硬限制：单行 48KB、每表最多 4096 列（含标签）、最多 128 个标签（总长 16KB）、单条 SQL 1MB。缓解：物模型发布时校验单产品属性列合计 < 40KB，超长的 text / struct / array 属性写入扩展表 `prop_ext`。
- 部分版本升级要求全集群停机。缓解：在维护窗口执行，期间由 NATS 缓冲最多 24 小时写入；升级前阅读发布说明并演练回滚。
- 流计算成熟度不足（3.3.7 重构，3.4.2.8 才修复崩溃），降采样走应用层任务。
- 约 500 万子表对 mnode / vnode 有压力。缓解：按 dnode × 核数规划 VGROUPS，监控 mnode / vnode 指标，租户按档位分库。
- 社区规模和人才储备小于 PostgreSQL、ClickHouse；AGPL 许可证需要持续做合规登记。

### 确认方式

- P0 技术验证 ④（设计文档 §10）：STMT2（`ws/unified`）批写吞吐、自动建子表、负载下执行 `ADD COLUMN`、复合主键幂等。验证报告以新 ADR 记录（ADR-0001 第 7 条）。
- P2 验收：TDengine 宕机期间链路不阻塞，恢复后补写完整。
- 混沌测试：kill 单个 dnode，三副本应无感。

## 各方案优缺点

### TDengine 3.4.x 开源版（选中）

- 优点：非数值列、按库保留期、复合主键覆盖写、超级表 / 子表模型、丰富的时序窗口函数、开源版含集群与三副本、纯 Go WebSocket 驱动。
- 缺点：企业版才有的安全能力需要补偿；行长与列数上限；部分升级需停机；AGPL 许可证。

### VictoriaMetrics

- 优点：Prometheus 兼容，压缩率高，运维简单，Apache-2.0。
- 缺点：样本值只有 float64，存不了字符串属性和事件参数，需要再加一套存储；500 万设备 × 多个属性会产生海量设备级高基数序列；按租户 / 档位区分保留期依赖企业版的 retention filters，或拆成多个实例；没有按 (ts, key) 覆盖写的幂等语义。
- 否决理由：数据形态不匹配，且仓库所有者已决定使用 TDengine。

### ClickHouse

- 优点：OLAP 能力强，SQL 丰富，支持字符串，压缩率高，生态成熟。
- 缺点：去重依赖 ReplacingMergeTree 等后台合并，属于最终一致，查询时需要 `FINAL` 或 `argMax`，代价高；单设备最新值与状态窗口分析需要额外建模（物化视图等）；高频小批量写入需要额外攒批或异步插入；集群运维（Keeper、分片与副本）更重。
- 否决理由：幂等覆盖和设备级时序查询都需要额外建模，运维更重，且仓库所有者已决定使用 TDengine。

### TimescaleDB

- 优点：基于 PostgreSQL，SQL 与生态完整。
- 缺点：压缩、连续聚合等关键能力属于 Timescale License（非 OSI 开源许可）；在 10 万行/秒、约 500 万序列的规模下，单实例写入与水平扩展能力有限。
- 否决理由：许可证与规模两方面都不理想。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §0、§3、§5.3、§5.5、§9、§10、§12
- 规范：[TDengine 规范](../standards/database-tdengine.md)、[安全规范](../standards/security.md)
- 相关 ADR：[ADR-0004 NATS JetStream 作为事件总线](0004-nats-jetstream-event-bus.md)、[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)、[ADR-0010 UUIDv7 标识符](0010-uuidv7-identifiers.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
