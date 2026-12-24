# 0179 产品跨模块集成场景接入脚本池

| 项目 | 内容 |
|---|---|
| 编号 | 0179 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [产品脚本](0151-p2-product.md)、[产品设计第 17 节](design/product.md)、[脚本池客户端](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

全仓集成测试中的 `TestProductScenario` 仍使用 P1 的装配。0151 引入脚本池后，产品服务启动前要求显式配置至少一个共享池。现有场景在配置校验阶段失败，后续产品、物模型与下游缓存断言均未执行。目标是使这个场景在 P2 配置下完整运行。

### 1.2 范围

- 修复 `test/integration/product` 的测试依赖装配，保留全部业务断言和真实 PostgreSQL、JetStream、产品 gRPC 服务。
- 不改生产配置、服务代码、脚本执行策略、接口或数据库结构。测试仅使用隔离的本机依赖。

### 1.3 方案要点

对照产品服务的配置校验与模块内集成测试，为场景提供可达的本机脚本池目标并明确其生命周期。复核内部调用方与签发方是否匹配，继续运行正式配置校验、迁移与就绪探测。测试替身不得执行租户脚本。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 只影响产品跨模块集成测试 |
| API / proto | 复用已有 gRPC 契约 |
| 数据库 / 迁移 | 保留现有测试库和正式迁移 |
| 事件契约 | 保留原有 JetStream 流、缓存与事件断言 |
| 配置 / 部署 | 仅补充进程内测试配置，部署无变化 |

### 1.5 风险与回滚

测试目标配置不正确可能让就绪探测或后台连接失败。使用回环地址、系统分配端口和测试清理函数隔离依赖。回滚时撤销本次测试装配，原场景将再次在启动校验处失败。

### 1.6 验证方式

在 `test` 模块定向执行开启竞态检测及随机顺序的 product 集成测试、golangci-lint，并检查本记录格式。全仓门禁由 P2 集成工作统一执行。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0179-product-integration-pools.md` | 本记录 |
| 修改 | `test/integration/product/env_integration_test.go` | 共享池 `p0` 与 IAM 替身共用本机 gRPC 端口，显式限制单次调用，拒绝意外草稿请求，清理阶段等待服务退出 |
| 修改 | `test/integration/product/main_integration_test.go` | 说明脚本池替身职责 |
| 修改 | `test/integration/product/scenario_integration_test.go` | 增加产品默认使用 Alink JSON、脚本版本为零、Topic 未开启脚本三项断言 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

无。保留正式配置校验及原有签发方、内部调用方、迁移和断言。该场景无脚本调用需求，脚本池收到草稿请求便报告测试失败。未增加依赖。

### 2.3 验证结果

- 在 `test` 执行 `GOMAXPROCS=2 go test -p 1 -count=1 -race -shuffle=on -tags integration -timeout=5m -run '^TestProductScenario$' -v ./integration/product`，独立 PostgreSQL 17.11 与 NATS 2.15.2 容器中的真实产品场景通过。覆盖两次物模型发布、事件与存储结构一致性、缓存失效、动态注册签名、调用方权限与租户隔离。
- 在 `test` 执行 `GOMAXPROCS=2 golangci-lint run --allow-parallel-runners --concurrency 1 --build-tags integration ./integration/product`，无告警。
- 在仓库根目录执行 `gofumpt -l test/integration/product/*go`、`git diff --check -- test/integration/product` 与 `npx --offline --yes markdownlint-cli2@0.24.0 --no-globs docs/0179-product-integration-pools.md`，均通过。

首次独立工作树 `make ci` 在 MQTT 原型的 `TestTakeoverAcrossNodes` 失败，两个踢线请求中只有一次走到踢线计数。该竞态的复现及处理见 [0181](0181-mqtt-takeover-barrier.md)。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

全仓门禁由 P2 集成工作统一执行。
