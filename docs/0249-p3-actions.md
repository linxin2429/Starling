# 0249 规则下行与隔离脚本

| 项目 | 内容 |
|---|---|
| 编号 | 0249 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/p3-integration.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付规则命令幂等接管、迟发许可与隔离转换。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：规则命令幂等接管、迟发许可与隔离转换，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/p3-integration.md)与[共享契约](design/p3-contracts.md)落实command、script 及共享客户端的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | command、script 及共享客户端 |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | 指令持久化、终态因果和脚本隔离池，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 随 P3 部署统一核对所需依赖和角色 |

### 1.5 风险与回滚

重点检查指令持久化、终态因果和脚本隔离池的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对规则命令幂等接管、迟发许可与隔离转换，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/rulecommand/{digest,targets}*.go`、`pkg/scriptclient/rule{,_test}.go` | 规范化业务键与请求摘要，核验经审批的接收目标，将脚本转换限制在专属池 |
| 新增 | `services/command/internal/{biz/{resend,rule*,rollout_test}*,data/{resend_repo,rule*}*,service/rule*}.go`、`server/rule_integration_test.go` | 以动作和请求双键接管，复核授权、持久化未知写出状态和混排补发进度，按原命令对账 |
| 新增 | `services/command/internal/data/migrations/20261227{132700_add_rule_action,145600_validate_terminal_revision,145700_create_resend_cursor}.sql` | 追加首终态修订、非分区动作映射和按设备唯一的会话游标，约束分步验证 |
| 新增 | `services/script/internal/{data/rule_source_test,service/rule*}.go`、`server/rule_integration_test.go`、`configs/script-rule.yaml` | 按版本、节点和摘要定位不可变脚本。草稿单次执行，规则池和产品池分离 |
| 修改 | `api/proto/iot/command/v1/{audit,internal_service}.proto` 及对应的两个 `.pb.go` | 记录规则接管和写出证据，旧响应缺字段时保持待核实 |
| 修改 | `services/command/{conf,internal/{biz,data,service},server}/`、`configs/command.yaml` | 配置租户分批与审批清单。收紧平台扫描列权限，新增后台复核、写前校验与对账指标。保留用户历史查询和纯人工离线路径 |
| 修改 | `services/script/{go.mod,conf,internal/{biz,data,service},server}`、`pkg/scriptclient/`、`services/processor/internal/data/script.go` | 明确转换脚本引用。限制沙箱输入、输出、并发、内存和错误内容，版本级熔断 |
| 修改 | `docs/design/{command,p3-integration,script}.md`、`docs/standards/database-postgresql.md` | 登记游标、跨租户扫描、保护条件、隔离池和兼容路径 |
| 删除 | 无 | 沿用已有指令、广播和定时器链路 |

### 2.2 与计划的偏差

同一离线队列混合人工和规则指令时，纯定时器重试会使规则复核与后一条人工指令互相超越。为混排设备增加受会话代次和领取令牌约束的游标，重复上线只合并提示，每批最多 5 条，结算后间隔至少一秒。过期持有者不能再推进。新增内部响应字段用于分辨尝试、回证和未核实状态。脚本服务将已有的 `buf.build/go/protovalidate v1.4.0`（Apache-2.0）转为直接依赖，校验转换请求，版本不变。

### 2.3 验证结果

- 在 `pkg` 执行 `go test -race -shuffle=on -count=1 -cover ./scriptclient ./rulecommand`，覆盖率分别为 95.3% 和 96.5%。业务键 `FuzzBusinessKey` 单进程冒烟通过。
- 在 `services/command` 执行 `go test -race -count=1 -shuffle=on -tags integration -coverpkg=./... -covermode=atomic ./...` 及 `TestRule`、`TestRepository` 分组复验。以真实 PostgreSQL、NATS、Valkey 验证并发接管、跨月、过期请求、离线失权、满队列、回证丢失和接收端幂等。清理映射后仍按原设备范围查询历史。业务单测覆盖率 88.5%。
- 在 `services/script` 运行 `go test -race -shuffle=on -count=1 -tags integration -run '^TestRule' ./...`，验证隔离子进程、独立内存预算、脚本摘要、异常脱敏、不可用与恢复。原有 `TestWorkerContainer` 的回收计数断言曾间歇失败，固定双核复测三次和整组功能向量均通过，未修改断言。
- `make proto`、`make lint-proto lint-breaking BREAKING_BRANCH=main`、`make ci BASE=main` 通过。

### 2.4 遗留问题与后续事项

规则动作默认关闭。危险目标需先完成实际接收端持久去重验收，再按租户、产品和操作审批。模拟接收端的测试不替代生产证明。原有脚本回收用例的计时波动仍需跟踪。未向真实设备或外部目标派发，未做压测。
