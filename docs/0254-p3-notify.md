# 0254 通知路由与实际交付

| 项目 | 内容 |
|---|---|
| 编号 | 0254 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/notify.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付渠道、审批、模板、收件偏好、站内信、公告、派发与回执。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：渠道、审批、模板、收件偏好、站内信、公告、派发与回执，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/notify.md)与[共享契约](design/p3-contracts.md)落实notify-api、notify-egress的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | notify-api、notify-egress |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | 通知库、NOTIFY、交付结果与实时提示，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 随 P3 部署统一核对所需依赖和角色 |

### 1.5 风险与回滚

重点检查通知库、NOTIFY、交付结果与实时提示的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对渠道、审批、模板、收件偏好、站内信、公告、派发与回执，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/notify/{cmd/notify,conf,server}`、`configs/{notify,notify-egress}.yaml` | notify-api 与 notify-egress 两个运行单元，独立配置、凭据、权限、健康探针与放量开关 |
| 新增 | `services/notify/internal/{biz,data,mapping,observe,service}` | 渠道、模板、路由、偏好、收件证明、通知受理、合并、站内信、公告、结果与补偿 |
| 新增 | `services/notify/internal/{biz,data,service}/dispatch`、`internal/data/adapter` | 单次发送许可、物理发送账本、八类外部协议、回证验签和只读查证 |
| 新增 | `services/notify/internal/data/migrations/` | 配置、结果、派发、公告激活、修复凭证与依赖等待的前滚迁移及角色授权 |
| 新增 | `docs/ops/notify-repair.md` | 隔离消息的双人签名核验、恢复与撤销步骤 |
| 修改 | `docs/design/{notify,p3-contracts}.md` | 说明授权返回字段、合并边界、回证、公告预约、恢复和平台扫描审计 |
| 修改 | `go.work` | 登记通知模块 |
| 删除 | 无 | 首次交付 |

### 2.2 与计划的偏差

- 通知授权核对增加事件类型、合并范围、风暴标记和原始消息标识。来源返回缺少这些字段时停止派发，因此须先升级 rule 和 alarm，再升级 notify。
- 查证使用原批准人、渠道修订与用途冻结后的摘要，后续审批不能扩大原通知的查询权限。
- 增加离线修复命令 `notify repair-intake`，默认只检查。未挂载可信公钥时拒绝执行。
- 未引入新的第三方依赖和厂商 SDK。

### 2.3 验证结果

- 在 services/notify 执行 `go test -race -tags integration -count=1 -p=2 -timeout=30m -covermode=atomic -coverpkg=./... -run '^Test' ./...` 通过，使用独立的 PostgreSQL 17.11 和 NATS 容器。覆盖受理、合并、撤权、限额、回证冲突、公告、修复和最小权限。
- 八类外部协议均经 `pkg/egress` 连接本机 TLS 测试端验证，没有访问供应商。
- FuzzTemplateExpansion、FuzzProviderReply、FuzzWebhookReceipt、FuzzAddress 和 FuzzDispatchMaterial 各运行 5 分钟，全部通过。
- 协议兼容检查、`golangci-lint run --build-tags=integration ./...` 与迁移检查通过。
- `make ci BASE=main` 通过，包含文档、模块边界、迁移、竞态单测和变更行覆盖率。

### 2.4 遗留问题与后续事项

未做压测，也未向真实邮箱、手机号或群组发送。对外渠道默认关闭，真实收件验收须另行取得账号与授权。逐表隔离、进程中断接管和整链路结果分别记入 0268、0261 和 0258。
