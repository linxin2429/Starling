# 0255 网关与实时推送接入

| 项目 | 内容 |
|---|---|
| 编号 | 0255 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/p3-integration.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付公开资源、专用入口、APP 订阅与撤权、告警及本人站内信提示。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：公开资源、专用入口、APP 订阅与撤权、告警及本人站内信提示，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/p3-integration.md)与[共享契约](design/p3-contracts.md)落实apigw、push的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw、push |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | 网关路由与 rt 订阅，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 随 P3 部署统一核对所需依赖和角色 |

### 1.5 风险与回滚

重点检查网关路由与 rt 订阅的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对公开资源、专用入口、APP 订阅与撤权、告警及本人站内信提示，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/apigw/internal/service/signed_body*.go`、`server/signed_actions_integration_test.go` | 签名动作的正文校验、单次完成标记和真实链路测试 |
| 新增 | `services/push/internal/data/hints*.go`、`testdata/*.golden.json`、`internal/biz/hints_test.go`、`server/hints_integration_test.go` | 告警、站内信和任务提示的解码、固定样本及双副本推送测试 |
| 修改 | `services/apigw/{conf,internal,server}`、`configs/apigw.yaml` | 接入 data、rule、alarm、notify 四类公开资源，限制调用主体、签名时间窗、来源地址和机密响应 |
| 修改 | `services/push/{internal,server}` | 按设备、平台、本人和任务发起人过滤提示，写出前复核授权代次，增加延迟与丢弃指标 |
| 修改 | `api/proto/iot/push/v1/realtime.proto` 与 Go 生成物 | 告警与站内信对外帧补充字段校验 |
| 修改 | `pkg/httpx/{middleware,metrics_test}.go` | 新增资源按后端归并指标标签，日志和追踪保留完整路由 |
| 修改 | `docs/design/{apigw,push}.md` | 说明公开入口、签名动作、提示授权和重连补读 |
| 删除 | 无 | 未移除既有入口 |

### 2.2 与计划的偏差

- 用户授权版本原先只由撤权广播推高，广播延迟时同一会话可退回旧版本。现在每次采用令牌都会推高会话下限，旧令牌不能恢复已收回的范围。
- 同名设备订阅替换因配额失败后，本人站内信曾持续暂停。现在重新核对待解析范围，只解除对应的暂停原因。
- 签票和拉取的幂等缓存只保存完成标记，重复请求返回已完成且不可重放，机密内容不进入缓存。
- 流配置核对自 0245 起包含消息数量上限，原撤权缺口用例靠缩小该上限制造缺口，会使网关拒绝接入。用例改为清理最早两条消息模拟保留期删除，流配置保持不变。
- 未引入新的第三方依赖，无数据库迁移。

### 2.3 验证结果

- 在 services/apigw 和 services/push 分别执行 `go test -race -tags integration -count=1 -p=2 -timeout=30m -covermode=atomic -coverpkg=./... -run '^Test' ./...` 通过。使用真实 Valkey、NATS 和双副本 WebSocket、SSE 连接，身份与业务后端采用协议替身。
- FuzzHintDecoder、FuzzStreamRequest、FuzzClientFrame 和 FuzzSignedWebhook 各运行 5 分钟，全部通过。
- 协议兼容检查与 `golangci-lint run --build-tags=integration ./...` 通过。
- `make ci BASE=main` 通过，包含文档、模块边界、竞态单测和变更行覆盖率。

### 2.4 遗留问题与后续事项

未做压测。跨服务的撤权、重连和业务结果由 0258 的整链路场景验证。
