# 0358 设备动态注册校验与存储结构

| 项目 | 内容 |
|---|---|
| 编号 | 0358 |
| 日期 | 2027-01-01 |
| 阶段 | P4 批次 2，CR-2 |
| 状态 | 已完成 |
| 关联 | [设备凭据](design/p4-credentials.md) §5.4、§11.2、[ADR-0058](adr/0058-device-registration-and-tenant-ca.md)、[CR-1](0273-p4-credential-contracts.md) |

## 一、计划

### 1.1 背景与目标

HTTPS 和 MQTT 使用同一个注册校验入口。产品验签前拒绝超速、时间窗外和重复请求。为后续设备来源、产品用量与注册异常统计准备存储。

### 1.2 范围

实现 device 内部方法、限速配置、SEC-55 例外和迁移。Valkey 账号、连接与访问范围由同批 DO-3 建立。按 CR-3 计划保留 connector 的注册调用授权和密钥生成步骤，本次不开放设备注册。

### 1.3 方案要点

来源 IP、产品按顺序调用分布式限速。以注入时钟校验过期时间，原文交给 product 验签。租户身份由 product 返回，限速与 nonce 都发生在确定租户之前。模型核对同一产品、设备和 nonce 的并发请求至多一个到达验签，未知结果不能放行。迁移扩展设备表、增加三个租户表和安全样本类型。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device 使用 product 既有验签方法 |
| API / proto | 实现已有 AuthorizeDeviceRegistration 契约 |
| 数据库 / 迁移 | 扩展 iot_device，无存量回填 |
| 事件契约 | 不新增事件或生产者 |
| 配置 / 部署 | 新增注册来源和产品限速配置，共用 device 的 Valkey |

### 1.5 风险与回滚

Valkey 结果未知时拒绝请求，调用方须换用新 nonce。Valkey 数据丢失会丢失窗口内的去重记录。回退保留兼容列和表，关闭调用方入口。

### 1.6 验证方式

运行注册模型和预期反例。逐项检查顺序、签名错误、依赖故障、时间边界、IPv6 归并、真实 Valkey 的并发去重、数据库迁移与跨租户隔离。按整批安排在最终版本执行全量验证。

## 二、实际改动

### 2.1 变更文件

- `services/device/internal/biz`、`internal/data`、`internal/service` 与 `server` 接入 `AuthorizeDeviceRegistration`。来源地址统一 IPv4 映射，IPv6 按 /64 限速。只在两次限速、过期窗口与 nonce 检查通过后调用现有 product 客户端。保留过期时间原文，不区分签名错误与重复请求。
- `services/device/conf` 和 `configs/device.yaml` 提供注册限速与校验。授权配置仅允许 connector 获取该权限。补充 SEC-55 两类注册键的租户例外，移除 `test/internal/p3routes` 对该方法的待实施登记。
- `services/device/internal/data/migrations` 增加创建途径、上次注册时间、按产品计数、异常窗口、来源网络和安全样本约束。三个新表均强制 RLS，平台账号无访问权。原表的检查约束在下一份迁移验证。

### 2.2 与计划的偏差

遵循 PG-16，三项新计数统一用 `bigint`，同步设备凭据 §11.2。放宽安全样本约束的语句对 Squawk 的 `ban-drop-constraint` 作单条豁免，原有三类样本的校验条件在同一语句中保留。

### 2.3 验证结果

- 编码前 `make tla SPEC=registration-check` 通过。29 个状态，允许未知结果继续验签时分别找到重复验签和未确认占用的反例。
- 定向竞态测试通过。配置加载和边界、校验顺序、未知占用、过期时间上下界、验签响应与错误映射、RPC 契约和 `TestP3Handlers` 均通过。
- 真实 PostgreSQL 定向集成测试验证所有迁移可执行、本地回退后再升级、RLS 跨租户隔离、平台权限、存量写法的默认值、计数与网段约束、样本类型和来源组合。`make lint-sql` 没有新增发现。
- 引入同批 DO-3 的客户端与配置后，`make lint-focus` 报告 0 项问题。注册相关的竞态测试复核通过。
- 使用同批 DO-3 的客户端、配置与部署 ACL，`TestAuthorizeDeviceRegistration` 通过。真实 gRPC 和单节点 Valkey Cluster 下，HTTPS 与 MQTT 以同一 nonce 并发调用，替身 product 只收到一次带 device 服务身份的验签。核对 IPv6 限速、非法请求不消耗名额、拒绝非 connector 调用、撤销脚本权限后返回 UNAVAILABLE，及会话只读与其他账号键不可读。
- 独立审查指出 Cluster 节点外还有重试循环。`TestAuthorizeDeviceRegistration/lost_nonce_reply` 在主节点执行 SET NX 后注入 EOF。只关闭单节点自动重试时观测到 2 次写入，测试失败。使用 DO-3 的 `ProtectRequestWrites` 后只写一次，nonce 仍被占用，校验返回 UNAVAILABLE 且保留 EOF。
- 合入批次分支后，单测 `TestModelColumns` 因模型新增 `create_source`、`registered_at` 而列清单未登记失败，两列登记为暂无通用读取方后通过。复跑模型、`make lint-sql`、受影响包的单测、`TestModelsMatchSchema`、`TestAuthorizeDeviceRegistration` 与迁移隔离集成，全部通过。

### 2.4 遗留问题与后续事项

整批的全仓验证由合入阶段执行。本次仅实现内部校验，既有生产配置未开放调用。注册执行与 connector 接入按[设备凭据实施任务](design/p4-credentials.md#23-实施任务)进行。
