# 0291 隔离网关租户状态重建的取消和退出测试

| 项目 | 内容 |
|---|---|
| 编号 | 0291 |
| 日期 | 2026-12-29 |
| 阶段 | P4 批次 1 回归验证 |
| 状态 | 已完成 |
| 关联 | [网关设计](design/apigw.md)、[测试规范](standards/testing.md) |

## 一、计划

### 1.1 背景与目标

批次 CI 的 `TestTenantStateRebuilderExit` 在竞态检测下等待 10 分钟后超时。调用方取消只会结束等待，先前提交的重建请求仍在队列里。工作器如果先取走这次请求，下一次启动重建就会等最小间隔，测试却还在等待启动重建返回，假时钟不会前进。

### 1.2 范围

只修改该用例的测试装配，独立验证未启动时取消等待、最小间隔内退出工作器。保留原有断言和时限。

### 1.3 方案要点

两个场景分别使用新的重建队列，测试显式拥有工作器的取消与退出路径。重建策略与请求合并逻辑保持原样。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apigw 单元测试 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

两个用例必须继续覆盖各自的取消路径，不能用延时或跳过断言来掩盖竞争。可单独回退测试修改。

### 1.6 验证方式

核对超时栈和请求入队顺序，在竞态检测下重复运行该用例、网关业务层及 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0291-isolate-gateway-rebuild-test.md` | 记录问题和验证 |
| 修改 | `services/apigw/internal/biz/tenant_state_test.go` | 两个取消场景分别创建租户状态重建器 |
| 删除 | 无 | |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，累计变更行覆盖率 99.79%。
- 在临时 `-overlay` 中等待工作器取走首次请求再调用启动重建，`go test -race -timeout=6s -run '^TestTenantStateRebuilderExit$' ./services/apigw/internal/biz` 复现超时。等待栈与首次 CI 一致，分别停在 `RebuildNow` 和 `RunRebuilder`。
- 修正后执行 `GOMAXPROCS=8 go test -race -count=1000 -timeout=30s -shuffle=on -run '^TestTenantStateRebuilderExit$' ./services/apigw/internal/biz` 和 `go test -race -count=20 -shuffle=on ./services/apigw/internal/biz` 均通过。
- `golangci-lint run --allow-parallel-runners ./services/apigw/internal/biz` 零告警，`git diff --check` 通过。

### 2.4 遗留问题与后续事项

无。重建请求在调用方取消后的行为保持不变。
