# 0248 设备范围与平台安全来源

| 项目 | 内容 |
|---|---|
| 编号 | 0248 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/p3-integration.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付设备范围变更序列、强复核、连接和证书等平台安全数据。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：设备范围变更序列、强复核、连接和证书等平台安全数据，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/p3-integration.md)与[共享契约](design/p3-contracts.md)落实device、product、connector、pki 及共享客户端的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device、product、connector、pki 及共享客户端 |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | 范围修订与安全样本、DOMAIN，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 随 P3 部署统一核对所需依赖和角色 |

### 1.5 风险与回滚

重点检查范围修订与安全样本、DOMAIN的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对设备范围变更序列、强复核、连接和证书等平台安全数据，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/deviceclient/rule_{broadcast,changes,scope,scope_test}.go`、`services/device/internal/biz/{rule_scope,scope_reader,security,security_round}*.go`、本记录 | 目录、增量追赶、对象范围、强复核和可信安全样本 |
| 新增 | `services/device/internal/data/{scope_journal,scope_notices,scope_reader,security,security_cleanup}.go`、`migrations/2026122705190*.sql`、相关集成测试、`internal/service/{rule_scope,security}.go`、`server/security.go` | 范围事务与通知、主库读取、MQTT 上报、未退场记录、租户配额及清理 |
| 新增 | `services/connector/internal/biz/security/`、`internal/data/deviceauth/security*.go`、`services/pki/internal/data/{security,security_sample}*.go`、`migrations/20261227051901_create_security_sample.sql`、`server/security_integration_test.go` | 采集认证失败和连接抖动，按叶证书逐日确认临期和终结 |
| 修改 | `api/proto/iot/device/v1/rule_scope.proto` 的退场标记及对应生成字段 | 兼容区分实例退场与未报告 |
| 修改 | `pkg/deviceclient/client.go`、`pkg/productclient/cache{,_test}.go`、`services/product/{conf,internal/service}/`、`configs/product.yaml` | 划分内部调用者的配置与物模型访问，开启刷新时拒绝低于已知版本的数据 |
| 修改 | `services/device/{conf,internal/biz,internal/data,internal/service,server}/` 中设备、组、导入、目标、删除、迁移授权、指标、装配与测试，`configs/device.yaml` | 限定连接与目录证据范围，写入时原子记录变动，支持可维护的保留期 |
| 修改 | `services/connector/internal/{biz/auth,biz/session,telemetry}/`、`server/{runtime,wire}.go`、`services/pki/internal/data/{journal,store,metrics,migrations/migrations}.go`、`server/components.go` 及相应测试 | 接入实际启动实例和会话，处理并发吊销和漏发补齐，从当前签发链读取根 CA 到期时间作为独立指标 |
| 修改 | `docs/design/{alarm,connector,device,p3-integration,pki,product}.md` | 登记变化序号、接管、安全样本和权限限制 |
| 删除 | 无 | 保留原有目标解析和 P2 缓存配置 |

### 2.2 与计划的偏差

仅凭零值无法推断一个连接节点退场。给现有上报增加可选的 `retired` 标记，连续五个完整零窗口且没有活动会话才申请退场，由设备服务复核并持久化。旧节点默认仍在采集。凭证以最近已提交窗口为下界，避免同微秒吊销或墙钟回拨导致无法解除。无新增第三方依赖。与规则引擎直接联测的两项回归随该模块落地。

### 2.3 验证结果

- 在 `services/{device,connector,product,pki}` 分别运行 `go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... ./...` 的功能集成用例。使用独立的 PG、NATS、Valkey 等验证迁移、权限、目录变动、强读、同一成员重新入组、消息重放和证书吊销。未启用 load 标记，分批复验排除既有延迟与吞吐测试。
- `cd pkg && go test -race -count=1 -shuffle=on -cover ./deviceclient ./productclient` 通过。已知版本以上的主库读取连续三次未追上时，刷新路径返回不可用，保留水位。旧配置维持原有策略。
- `make proto`、`make lint-proto lint-breaking BREAKING_BRANCH=main`、`make ci BASE=main` 通过。含增量字段、生成物、文档、迁移、静态检查、竞态单测与变更覆盖率校验。

### 2.4 遗留问题与后续事项

实例永久失联时，缺报仍为不完整，需运维确认摘流和数据范围后对账。证书重签不能证明旧证书已失效。真实替换、设备影子和动态网关沿后续阶段计划。未进行压测。
