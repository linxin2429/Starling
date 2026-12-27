# 0126 设备认证上下文缓存

| 项目 | 内容 |
|---|---|
| 编号 | 0126 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/data-plane.md) T2-5、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 T2-5 的验收要求，为 P2 核心数据链路交付设备认证上下文缓存。

### 1.2 范围

负责 `pkg/deviceclient` 与 `pkg/internal/lru` 的通用缓存操作和配套测试。产品存在性判定、按产品准入、吊销水位、主动会话复核与踢线属于 connector。

### 1.3 方案要点

按 [ADR-0035](adr/0035-device-auth-context-distribution-and-revocation.md) 约定 3、6 处理认证材料。

- 单独限制正负缓存和已观测版本的条目数。以开始回源的时间标记新鲜度。相同设备只提升版本，重建后按新设备 ID 判断。订阅确认、重连或处理变慢后，保留可用条目并限速复核。
- 同键回源合并，等待方独立取消。更高的新鲜度要求或签名校验需要密钥而共享结果不能满足时，重新读取。证书路径不保存本次回源的明文。缓存到期或淘汰时释放对密钥的引用。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | pkg/deviceclient |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 不增加持久化表和部署凭据，缓存仅驻于进程 |

### 1.5 风险与回滚

最主要的风险是广播与回源竞态使旧凭证重新生效。通过双重版本判定、认证时限和容量边界测试验证。接入方回滚前需摘除新接入节点，结果不得落盘。

### 1.6 验证方式

并发回源、密钥最小化、失效广播和竞态测试。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0126-device-auth-cache.md` | 本记录 |
| 新增 | `pkg/deviceclient/{client,cache,options,metrics,fetch,expiry,refresh,broadcast}.go` | 服务身份读取、认证缓存、主动过期、限速复核、广播和指标 |
| 新增 | `pkg/deviceclient/{client,cache,concurrency,broadcast,broadcast_fuzz}_test.go` | gRPC、NATS 订阅、并发时序、密钥最小化与模糊测试 |
| 修改 | `pkg/internal/lru/{lru,lru_test}.go` | 只读查询、遍历、淘汰值返回及测试 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

无。借助最小堆和单个定时器按到期时间主动解除正缓存对密钥的引用，失效、替换和容量淘汰同时移除堆元素。未引入第三方依赖。

### 2.3 验证结果

- 在 `pkg` 运行 `go test -race -shuffle=on -count=10 -coverprofile="$TMPDIR/d-work.out" ./deviceclient ./internal/lru`，两包均通过，语句覆盖率各 100%。覆盖同键回源合并、代标记与密钥要求不同的并发请求、失效广播与回源竞态、同名设备重建、版本回退、容量、抖动及过期。
- 在 `pkg` 运行 `go test -run='^$' -fuzz='^FuzzChangedHandler$' -fuzztime=5s ./deviceclient`，通过。
- 在 `pkg` 运行 `golangci-lint run --allow-parallel-runners ./deviceclient ./internal/lru`，零告警。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

产品存在性与回源准入、每节点容量与最大连接数的约束、吊销水位和在线会话复核在 connector 接入与压测任务验证。
