# 0245 P3 平台与消息基础设施

| 项目 | 内容 |
|---|---|
| 编号 | 0245 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/p3-contracts.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付共享消息类型、流初始化和权限、工作区与工具校验。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：共享消息类型、流初始化和权限、工作区与工具校验，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/p3-contracts.md)与[共享契约](design/p3-contracts.md)落实pkg、iotctl、工作区、工具、消息约定的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | pkg、iotctl、工作区、工具、消息约定 |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | 消息持久化、工作队列和归档，保留旧订阅进度，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 随 P3 部署统一核对所需依赖和角色 |

### 1.5 风险与回滚

重点检查消息持久化、工作队列和归档，保留旧订阅进度的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对共享消息类型、流初始化和权限、工作区与工具校验，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/mq/ingest/`（含单元、集成、权限、失败注入与 fuzz 语料）、`pkg/mq/{pipeline,sub}{,_test}.go`、`pkg/mq/p3_events_test.go` | 绑定物理流的激活与恢复凭证、条件选头和分片、整批比较写、按位置清理、消费回执、订阅精确读取及跨版本事件 |
| 新增 | `pkg/mq/outbox/archive{,_test,_integration_test}.go`、`pkg/lro/delayed{_test,_integration_test}.go` | 规则归档分队列、租户事务核销、超时与延迟用例 |
| 新增 | `pkg/notifyclient/`、`pkg/crypto/prepare{,_test}.go`、`pkg/egress/{target,target_test,permit}.go` | 通知请求摘要、密钥预热和缓存读取、分目标出站限制与许可时效检查 |
| 新增 | `pkg/metrics/series{,_test}.go`、`pkg/app/readiness_test.go` | 有界指标和真实就绪探测结果 |
| 新增 | `apps/iotctl/internal/natsinit/{activation_test,baseline,consumers,plan,recovery,topology,topology_test}.go`、本记录 | 初始化与校验服务端兴趣、转发组和恢复证据 |
| 修改 | `pkg/mq/{async_test,consumer,event,jetstream_integration_test,metrics,pause_test,stream,stream_test,subject,subject_test}.go`、`pkg/testutil/mqtest/containers.go` | P3 流与过滤、精确限流错误、扩容安全检查、分流暂停指标、三节点测试夹具 |
| 修改 | `pkg/mq/outbox/{outbox,relay,store,store_test}.go`、`pkg/lro/{cleaner,cleaner_test,fakes_test,lro_integration_test,realtime,realtime_test,repo,repo_test,runner,step,store}.go` | 同事务登记最早投递时刻，核对租户、路由与发布确认，过期任务联动清理并按任务筛选实时更新 |
| 修改 | `pkg/db/partman{,_test}.go`、`pkg/app/admin.go`、`pkg/egress/{client,client_test,dialer,policy,url}.go`、`pkg/httpx/clientip{,_test}.go` | 分区分离前回查、就绪观测、拨号与写入许可、可信代理入口协议判断 |
| 修改 | `apps/iotctl/internal/{cli,config,natsinit,pginit,outboxops}/` 的建流、建库、隔离事件恢复命令和测试 | 单副本预算默认 20 GiB，P3 预发布与生产三副本。预建独立 writer 账号、NOLOGIN 转发组和每组登录。新增三服务原始未发布记录恢复 |
| 修改 | `.golangci.yml`、`docs/design/p3-contracts.md`、`docs/ops/iotctl.md`、`docs/standards/messaging-nats.md` | 约束业务层依赖，说明部署原点、权限、恢复和指标 |
| 删除 | 无 | 兼容未启用来源代的 P2 建流 |

### 2.2 与计划的偏差

新服务在各自交付时加入工作区，保持每批次均能独立编译。已有架构检查按服务目录应用依赖矩阵。复用现有库，无新增第三方依赖。恢复证据和正式基线分别保存，避免事后观测改变激活位置。控制流同时含比较写校验槽，恢复按每分区 guard 的实际序号校验。容量复核发现 1024 分区时固定容量不足，保持八分区 16 MiB，按每分区 65 条、含头每条 2 KiB 和同量开销预留扩大上限，并计入总预算。将物理流和预建消费者身份单独写入 `.topology`，防止缺失的旧队列被误当作首次新增。规则归档要求先装配核销保护，批次清理按发布时刻和 ID 继续扫描，防止一个租户的整页失败记录挡住其他租户。

### 2.3 验证结果

- `cd apps/iotctl && go test -race -tags integration -count=1 ./internal/cli ./internal/natsinit` 覆盖真实 PG 17 的组间访问拒绝、登录与角色属性漂移、恢复幂等和三副本 JetStream 初始化。首次旧 data 恢复夹具未提供 writer 文件，修复后连同三项新服务再次验证。
- `cd pkg && go test -race -tags integration -count=1 ./mq ./mq/outbox -run 'TestIntegration(StreamUsageCluster|RuleArchive)'` 两项分别通过。核实单 subject 满和全流满、延迟记录、错流确认、普通队列不清归档、失败租户回滚和其他租户清理。
- `cd pkg && go test -race -count=25 -tags integration -run '^TestNotifyTaskFilter$' ./lro` 通过。开发中一次不完整的订阅测试未收到任务更新，完成两次步骤投递后重复验证。
- 对 `pkg/mq/ingest` 的 `FuzzHead`、`FuzzReceipt`、`FuzzRetrySource` 和 `pkg/notifyclient` 的 `FuzzDigest` 分别执行 `go test -parallel=1 -run '^$' -fuzz '^目标名$' -fuzztime 5m` 通过。首轮发现内联正文前出现分片清单仍可解析，已收紧头解析并保留回归语料。
- 在 `pkg` 和 `apps/iotctl` 内运行 `go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -skip '^TestIntegrationRelayPriorityBacklog$' ./...`，排除 50 万条吞吐测试，其余均通过。旧 `TestPublishAsyncErrorKinds` 复用同一目录删流再建，曾出现 JetStream 10049。改为逐子用例独立建流和显式删除，`go test -race -count=20 -tags integration -run '^TestPublishAsyncErrorKinds$' ./mq` 通过。
- 交叉复核后，以 `go test -race -count=1 ./internal/natsinit` 检验遗漏分区和组、同名重建、暂停、未登记订阅、待恢复文件损坏及预算边界。单独运行 `go test -race -count=1 -tags integration -run '^Test(IntegrationRuleArchive|RuleArchiveOptions|PGStoreClaim)$' ./mq/outbox` 核实按确认结果取时、跨批跳过失败租户和回绕重查。新增 SUB 存储丢失及流尾回退的反例先在原实现失败，修改后正常拒绝。PG 17.11 中 B 组被转授时初始化 A 组也会失败，恢复后幂等重跑。
- `make ci BASE=main` 通过静态规则、文档、竞态单测与覆盖率门禁。初轮发现恢复校验分支过多，已提取边界判断。

### 2.4 遗留问题与后续事项

各服务在自己的批次接入上述基线与权限，空卷、保留卷和升级联调另计。生产容量、副本故障域及实际网络策略仍须在部署现场验证。本次未执行压测或生产操作。
