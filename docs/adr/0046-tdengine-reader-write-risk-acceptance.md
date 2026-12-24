---
status: 已接受
date: 2026-12-24
decision-makers: 仓库所有者 + 架构组
---

# ADR-0046 data-api 的 TDengine 查询通道不能阻止写入，接受剩余风险并以补偿措施上线

## 背景与问题

TDengine 社区版不支持 `GRANT`，普通账号对全部库拥有读写与 DDL 权限。ADR-0019 约定 10 与 TD-55 规定，data-api 经专用 taosAdapter 访问 TDengine，由 `rejectQuerySqlRegex` 拒绝 DDL 与写入；P2 须验证这项补偿，不通过时记录残余风险，或评估企业版并写 ADR。

data 设计阶段在 TDengine 3.4.3.9 上测试，专用实例的拒绝规则只放行以 `SELECT` 开头的语句，结果如下：

| 途径 | 结果 |
|---|---|
| REST、WebSocket 上的 `DROP`、`CREATE`、`ALTER`、`DELETE`、`SHOW`，含带注释前缀的语句 | 被拒绝 |
| REST、WebSocket 上的 `INSERT` | **未被拒绝** |
| STMT、STMT2 绑定写入 | **未被拒绝** |
| WebSocket schemaless 写入 | **未被拒绝**，并且会改变表结构：新建了超级表，给平台已有的超级表增加了列与标签，把 `VARCHAR(8)` 加宽为 `VARCHAR(64)` |
| InfluxDB、OpenTSDB 等 HTTP 写入端点 | 关闭协议插件后返回 404 |

专用实例能阻止删除数据，能阻止以 SQL 修改表结构；不能阻止写入与覆盖，也不能阻止经 schemaless 新建超级表、加列、加标签与加宽字符串列。

问题：在不能由数据库或 taosAdapter 阻止写入的情况下，data-api 是否上线，以什么措施控制风险？

## 决策驱动因素

- 剩余风险的前提是 data-api 进程已被攻破：它的北向接口只有查询与死信管理，不接受 SQL。
- 影响有界：不能删除数据、表与列；报文与事件在 JetStream 中另有短期副本。
- 能被发现：异常写入应触发告警。
- 成本：企业版许可费用，以及对部署方式与自托管要求的影响。

## 备选方案

- A：接受剩余风险，以代码、配置、网络与告警补偿
- B：采用 TDengine 企业版，用 `GRANT` 限定只读
- C：自研只读代理，解析 taosAdapter 的协议并拒绝写入
- D：data-api 不持有 TDengine 凭据，查询改由另一个内部单元执行

## 决策结果

选择：「A」。补偿措施全部到位并通过测试之后，data-api 才可在生产环境上线。仓库所有者知悉上表的实测结果后，于 2026-12-24 授权编写者决定是否接受剩余风险，编写者决定接受。

约定：

1. **只读句柄**：data-api 只持有 `pkg/tdx` 的只读类型，它没有写入、DDL 与取得底层连接的方法，误用在编译期失败。
2. **专用实例**：data-api 使用独立的 taosAdapter 与 `iot_reader` 账号；拒绝规则只放行以 `SELECT` 开头的语句；关闭全部协议插件。
3. **网络**：NetworkPolicy 只允许 data-api 访问专用实例，并禁止它访问写入用的实例。
4. **告警**：专用实例开启 SQL 与 STMT 日志并采集。正常情况下不应出现 `INSERT` 或 STMT 记录，出现即触发安全告警 `IotDataReaderAdapterWrite`（critical）。
5. **结构核对**：schemaless 写入不进入上述日志。schema 管理器在当选后与此后每小时核对一次各库的结构，发现平台没有创建的超级表、列、标签，或宽度超过存储 schema 的字符串列时触发安全告警，不自动删除。经 schemaless 写入而没有改变结构的数据检测不到。
6. **凭据**：`iot_reader` 的口令独立注入，定期轮换。
7. **升级**：升级 TDengine 或 taosAdapter 时重新执行上表的全部测试。

剩余风险：data-api 被攻破后，攻击者可以：

- 写入或覆盖任意租户的时序数据，其中经 schemaless 且不改变结构的写入没有告警；
- 新建超级表，给已有的超级表加列、加标签、加宽字符串列。社区版的列与标签可以由 schema 管理器删除，加宽的列不能缩回；大量加列会耗尽行长与列数预算，使对应产品的物模型无法继续加列。

攻击者不能删除数据、表与列。

本 ADR 是 ADR-0019 约定 10 第三项（验证不通过时记录残余风险并写 ADR）的执行结果。上线条件中「`INSERT` 与 STMT / STMT2、schemaless 写入被拒绝」由上述补偿措施代替；DDL 语句与删除被拒绝、NetworkPolicy 拦截 data-api 访问写入用的实例，仍须在上线前验证通过。

### 影响

**正面**

- 不引入商业许可，部署方式不变。
- 删除与 DDL 语句在通道上被阻止，常规写入与结构变化能被发现。

**负面**

- 数据完整性依赖 data-api 不被攻破，一部分 schemaless 写入检测不到。缓解：data-api 不直接对外，请求经 apigw 认证；查询只由构造器生成，不接受 SQL 文本；镜像为 distroless、非 root、只读根文件系统。
- 需要多维护一组 taosAdapter 与其日志采集。

### 确认方式

- 集成测试按上表逐项执行，结果与预期不同时失败：被拒绝的途径必须被拒绝；未被拒绝的途径一旦能被拒绝，说明上游行为变化，应重新评估本 ADR。
- 向专用实例执行 `INSERT` 与 STMT 写入时，告警触发；经 schemaless 新建超级表、加列后，结构核对触发告警。
- NetworkPolicy 测试：data-api 不能连接写入用的实例，其他服务不能连接专用实例。

### 复审条件

- TDengine 社区版提供库级授权，或 taosAdapter 能拒绝写入。
- 客户的合规要求必须由数据库提供只读授权，此时评估企业版。
- data-api 增加接受用户表达式或 SQL 片段的接口。

## 各方案优缺点

### A 接受剩余风险并补偿

- 优点：没有许可费用；常见的误用与常规写入可以阻止或发现。
- 缺点：不是强制的授权边界，一部分 schemaless 写入检测不到。

### B 企业版

- 优点：由数据库强制只读。
- 缺点：商业许可费用，自托管用户也要购买才能获得同等保护；平台其余部分只需要社区版。否决理由：成本与收益不相称，保留为合规要求出现时的选项。

### C 自研只读代理

- 优点：可以阻止全部写入。
- 缺点：要跟随 taosAdapter 的 REST、WebSocket、STMT2 与 schemaless 协议持续维护，每个查询多一跳；解析遗漏时同样失效。否决理由：维护成本高，效果取决于解析是否完整。

### D 由另一个内部单元执行查询

- 优点：data-api 没有 TDengine 凭据。
- 缺点：data-api 本身就是只接受内部调用的查询单元，再拆一层只是把同样的权限移到下一个进程，并增加一次网络往返与一个部署单元。否决理由：风险减少有限。

## 相关链接

- 设计：`docs/design/data.md`
- 规范：[TDengine 规范](../standards/database-tdengine.md) TD-52～TD-55；[安全规范](../standards/security.md) SEC-101
- 相关 ADR：[ADR-0005 TDengine 时序存储](0005-tdengine-time-series-storage.md)、[ADR-0019 STMT2 写入验证](0019-tdengine-stmt2-verification.md) 约定 10
- 改动记录：[0110 P2 服务设计依赖的 ADR](../0110-p2-design-adrs.md)（起草）、[0116 按八份服务设计修订 P2 共享契约与规范](../0116-p2-contract-revision.md)（接受）
