# 0247 持续授权与通知收件范围

| 项目 | 内容 |
|---|---|
| 编号 | 0247 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/p3-integration.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付授权版本、APP 身份、授权复核、收件人与权限目录、安全样本。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：授权版本、APP 身份、授权复核、收件人与权限目录、安全样本与部署授权的租户清单，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/p3-integration.md)与[共享契约](design/p3-contracts.md)落实iam、共享认证与授权客户端的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、共享认证与授权客户端 |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | 租户纪元、身份与授权持久化、DOMAIN，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 统一核对依赖、角色及内部动作与外部派发的租户放行名单 |

### 1.5 风险与回滚

重点检查租户纪元、身份与授权持久化、DOMAIN的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对授权版本、APP 身份、授权复核、收件人与权限目录、安全样本，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/iamclient/{grants,grants_test,lease,lease_snapshot,lease_snapshot_test,recipients,recipients_test}.go`、`pkg/rollout/`、本记录 | 批量复核、可撤销租约、收件人披露、内外两级租户名单 |
| 新增 | `services/iam/internal/biz/{grant_epoch,grant_review,recipients,security_sample}{,_test}.go` | 核对租户、主体及授权代次，按当前组织和有效状态去重，按分钟封存可信失败样本 |
| 新增 | `services/iam/internal/data/{grant_epoch,grant_review,recipients,security_sample}.go`、`{grant_epoch,grant_plan,security_sample}_integration_test.go`、`migrations/20261227052{1,2,3}00_*.sql` | 扩展、校验及样本迁移，主库快照、最少字段披露、样本与 outbox 同事务 |
| 新增 | `services/iam/internal/service/internal_{grants,grants_test,recipients}.go`、`services/iam/server/{register_grants_integration_test,register_grant_broadcast_integration_test,security_sample,security_sample_test}.go` | 签名身份、服务范围、主节点巡检及真实依赖测试 |
| 修改 | `api/{proto,gen/go}/iot/iam/v1/events.*`、`pkg/authn/principal{,_test}.go`、`pkg/principal/principal.go`、`pkg/iamclient/client.go` | 传播 APP 身份及签发方约束，扩展权限变更事件的失效原因 |
| 修改 | `services/iam/internal/biz/` 的 app、owner、密钥、部门、角色、用户、租户、目录、版本、种子和对应测试与 mock | 授权收窄及恢复不能重用旧许可，提供独立测试租户 |
| 修改 | `services/iam/internal/data/` 的模型、版本、租户、指标、outbox 与测试、`internal/service/` 的调用者校验、租户与密钥查询及测试 | 稳定身份、批量上限、事务回滚和授权变动广播 |
| 修改 | `services/iam/{conf,server}/` 的配置、启动、引导、注册与装配、`configs/iam.yaml`、`docs/design/iam.md` | 区分各内部调用者，收件资料按用途最小化，登记安全巡检 |
| 删除 | 无 | 保留旧调用方与权限变更订阅 |

### 2.2 与计划的偏差

增加只读的 `pkg/rollout`，供后续各服务按同一套规则解析内部与外部名单。默认关闭，外部必须是内部的子集，只有 dev/test 支持显式通配。沿用既有权限广播和 ACL，给无会话的停用、删除与套餐收缩增加代次失效原因。其他会话无需被吊销，旧权限版本可能需要刷新。同一租约按已观察到的代次和复核次序拒绝迟到的旧结果。无新增第三方依赖。

### 2.3 验证结果

- `cd pkg && go test -race -shuffle=on -count=1 -cover ./principal ./authn ./iamclient ./rollout` 通过。名单包覆盖 100%，授权客户端覆盖 98.9%。`go test -run='^$' -parallel=1 -fuzz='^FuzzRollout$' -fuzztime=5m ./rollout` 通过。
- 在 `services/iam` 运行 `go test -race -tags integration ./internal/data -run 'Test(ReviewQueryPlans|UserRepoSubtreeUsesPathIndex)' -count=1 -v`，开启 RLS 的 PG 17.11 应用账号读取含 5000 部门、20000 用户及 60000 登录事实的固定夹具。收件人路径读取 400 行，命中 619 块。100 人联系字段投影走主键位图，命中 50 块。分钟窗口使用分区内租户和时间索引，初版命中 44 块。增加同一条 SQL 的分区归属、待分离和 UTC 边界校验后，复验命中 48 块。该结果只核验查询计划。
- `go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -timeout=30m -p=1 -parallel=1 ./...` 验证 PG、Valkey、NATS 和签名 gRPC，覆盖主库复核、越权、授权收缩与恢复、501 人拒绝、审计失败和窗口幂等。并发初测的防枚举用例出现 18.2% 的耗时偏差，保持原 10% 门禁，独立重跑通过。
- `go test -race -tags integration -count=1 -run '^TestGrant(RevocationBroadcast|BroadcastFailureRollsBack|ReviewService)$' ./server` 通过。无会话用户停用与删除、保留 Open API 的套餐收缩均使旧租约失效，广播登记失败连同变更回滚。数据层 `TestSecuritySampleRequiresPartition` 证实分区缺失、孤表及错误边界不封可信零值。
- `make proto`、`make lint-proto lint-breaking BREAKING_BRANCH=main`、`make ci BASE=main` 通过。

### 2.4 遗留问题与后续事项

各消费方随所属模块验证快速撤权和派发前复核。套餐与角色变更对全链路的影响还需在隔离环境中核验。未使用真实收件资料或外部通道，未做压测。
