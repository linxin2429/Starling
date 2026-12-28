# 0250 上行处理与来源证明

| 项目 | 内容 |
|---|---|
| 编号 | 0250 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/p3-ingest.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付首个规范化输出、逐点资格、可靠转存与处理凭证。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：首个规范化输出、逐点资格、可靠转存与处理凭证，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/p3-ingest.md)与[共享契约](design/p3-contracts.md)落实processor 及其入口依赖的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | processor 及其入口依赖 |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | UPLINK、SCRIPT_RETRY、处理凭证、条件存储，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 随 P3 部署统一核对所需依赖和角色 |

### 1.5 风险与回滚

重点检查UPLINK、SCRIPT_RETRY、处理凭证、条件存储的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对首个规范化输出、逐点资格、可靠转存与处理凭证，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/processor/internal/biz/{ingest,ingest_batch,eligibility_test,ingest*_test}.go` | 按实际投递位序确定处理阶段，逐点判断资格。先固化决定，再发布和登记回执 |
| 新增 | `services/processor/internal/data/{ingest*,plan_*,receipt_publisher*,message_metric_test}.go` | 校验来源和双连接，约束内存与计划空间，保存可复用的决定和原始输出字节，合并已确认回执 |
| 新增 | `services/processor/internal/service/{position*,observe_result_test}.go`、`server/ingest*.go` | 提取原始和本轮物理坐标，装配确认回调及真实集群回归 |
| 修改 | `services/processor/{conf,server}/` 中配置、校验、流水线和装配 | 增加激活代、只读基线、独立校验槽与副本检查。未启用时沿用原行为 |
| 修改 | `services/processor/internal/biz/{dedup,normalize,pipeline,ports,publish,resolve,script,types}.go` | 区分正式、模拟、无输出、迟到和转存，纠正同批新旧重投的去重顺序 |
| 修改 | `services/processor/internal/data/{event,metrics,notify,products*,publisher,trace}.go`、`internal/service/{consumer*,envelope}.go` | 检查重连后的实际来源，统一暂停发布与凭证，加入低基数指标、错误分类和重投校验 |
| 修改 | `docs/design/processor.md` | 记录上行、转存、接管与恢复时序及运行配置 |
| 删除 | 无 | 保留旧配置、产品脚本池与答复能力 |

### 2.2 与计划的偏差

对业务和技术连接分别核实流身份并禁用重连期缓冲，防止单侧切到错误的同名集群后继续签发。按上行分区暂停新决定，保护已选定计划及最早阻塞原项的补全空间。已有消费者的投递上界只限定本地补全资格，不作为来源连续性的证明。未增加第三方依赖或数据库迁移。数据端的重放保留和关闭范围校验归后续数据任务。

### 2.3 验证结果

- 在 `services/processor` 运行 `go test -race -count=1 -shuffle=on -covermode=atomic -coverpkg=./... -coverprofile=... ./...`，单元测试语句合计覆盖 89.9%。`go test -race -count=4 -shuffle=on ./internal/data` 通过。
- `go test -tags integration -race -shuffle=on -count=1 -covermode=atomic -coverpkg=./... -run '^Test(Ingest.*|ProcessorFlow|ModelReplay|ResendBeforeOriginal|ScriptRetryReplay)$' ./server ./internal/data` 通过。使用真实 NATS、Valkey 及独立三副本集群，核对并发选定、部分发布后中断、原始字节、跨集群错连、重启、迟到资格、非法状态拒绝和脚本转存。
- `go test -run '^$' -fuzz '^FuzzProcessingPlan$' -fuzztime 4s -parallel 1 ./internal/data` 冒烟通过。普通和 integration 标签静态检查均通过。
- `make ci BASE=main` 通过，包含竞态、文档图校验及变更覆盖率。

### 2.4 遗留问题与后续事项

新来源代仅在核对原流、旧写者退出和消费者交接完成后启用。单靠旧实例不能提供新的规则控制资格。真实分区规模下的预算和时延留待后续压测。
