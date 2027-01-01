# 0380 隔离 IAM 引导命令的幂等性检查与后台采样

| 项目 | 内容 |
|---|---|
| 编号 | 0380 |
| 日期 | 2027-01-01 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [主线 CI](https://github.com/linxin2429/Starling/actions/runs/53090672498/job/164401239145)、[IAM 设计](design/iam.md)、[ADR-0028](adr/0028-business-audit-pipeline.md) |

## 一、计划

### 1.1 背景与目标

主线 `TestBootstrapCommand` 两次快照之间，后台任务产生了新一轮登录采样审计，`audit.iam.scan.security_sample` 从 2 条变为 4 条。引导命令的无写入检查应独占测试库，同时保留后续 gRPC 验收。

### 1.2 范围

仅调整 IAM 集成测试环境的启动顺序。不改业务、权限、消息、表结构或生产启动流程。

### 1.3 方案要点

分离测试库准备和服务启动。用同一份测试配置和数据库完成命令检查后再运行服务，核实新建管理员可以创建租户。对首次完成引导的 outbox 断言完整事件集合，后续仍比较全部 subject 与条数。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| IAM 测试 | 引导阶段无其他写入者，其他用例使用原有启动入口 |
| 服务、API、数据库、消息、配置 | 无变更 |

### 1.5 风险与回滚

保持配置校验、就绪等待和资源清理顺序。首次启动后仍执行真实 gRPC 调用。回退测试提交即可恢复原有准备流程。

### 1.6 验证方式

以完整事件集合复现后台写入，带竞态检测重复验证。复测 IAM 集成测试和完整 CI。只调整测试准备步骤，不涉及业务状态机变化。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `services/iam/server/testenv_integration_test.go` | 分离准备和启动 |
| 修改 | `services/iam/server/cmd_bootstrap_integration_test.go` | 引导命令独占数据库后再启动服务 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 保留原启动顺序，新增首次引导完整 outbox 集合校验后，在 `services/iam` 运行 `go test -race -tags=integration -count=1 -run '^TestBootstrapCommand$' ./server`，多出 2 条后台采样审计，测试失败。
- 隔离启动时序后同一测试 `-count=5` 通过。独立审查通过。`make test-integration MODULES=services/iam` 全模块通过，其中 server 包用时 152.41 秒。此次只改 IAM 测试准备顺序及断言，未改数据访问与消息处理代码。
- 与 0381 一起执行完整 `make ci` 通过，合并了 IAM 集成覆盖率。无生产代码变更。

### 2.4 遗留问题与后续事项

无。
