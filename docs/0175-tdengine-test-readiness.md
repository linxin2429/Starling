# 0175 等待 TDengine 测试容器的数据节点就绪

| 项目 | 内容 |
|---|---|
| 编号 | 0175 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [0129 时序库支持](0129-tdx-p2.md)、[0166 压测与故障验收](0166-p2-load.md) |

## 一、计划

### 1.1 背景与目标

TDengine 3.4.3.9 的 taosAdapter 已能响应 SQL 请求时，数据节点可能尚未具备分配虚拟节点的条件。G5 结构观测首次建库偶发 0x0334（Out of dnodes），需要在共享测试容器入口消除这个启动窗口。

### 1.2 范围

修改 `pkg/testutil` 中的 TDengine 启动探针，补充无效响应与真容器立即建库测试。保留现有容器启动接口、生产连接和业务重试语义。

### 1.3 方案要点

通过已映射的 taosAdapter 只读检查节点状态，验证响应码和数据。保留适配器单独启动、只读白名单和集群扩容等路径。复用原有超时和轮询机制。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 使用 testutil 的集成与验证测试 |
| API、数据库和事件契约 | 无变更 |
| 配置和部署 | 不改生产配置与部署 |

### 1.5 风险与回滚

节点正在加入集群时不能要求它提前完成尚需后续命令的注册。覆盖直接启动、单独适配器和多节点测试。发现兼容性问题时回退测试探针及配套用例。

### 1.6 验证方式

单测响应判定，真实镜像首次建库、只读适配器、集群与数据专项复验，局部 lint 与提交前 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0175-tdengine-test-readiness.md` | 本记录 |
| 新增 | `pkg/testutil/tdengine_integration_test.go` | 响应校验、首次建库及第二个节点加入 |
| 修改 | `pkg/testutil/tdengine.go` | 查询 information_schema.ins_dnodes，仅在查询成功且至少一个 ready 节点支持分配 vnode 时返回 |
| 修改 | `services/apigw/go.sum`、`services/device/go.sum`、`services/iam/go.sum`、`services/pki/go.sum` | 补齐测试容器建库验证所用 TDengine 驱动的间接依赖校验和 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

无。测试复用既有 TDengine 3.4.3.9 镜像和 Go 依赖，探针不写数据，未增加建库重试或固定等待。

### 2.3 验证结果

- 在 `pkg` 执行 `go test -p=1 -race -count=3 -tags integration -timeout=5m -run '^Test(DnodeProbe|TDengineFirstDatabase)$' ./testutil`，10 组响应判定、三轮新容器启动后首次建库及第二个节点加入均通过。
- 在 `pkg` 执行 `go test -p=1 -race -tags integration -count=1 -timeout=4m -run '^TestReaderSelectiveAdapter$' ./tdx`，单独运行的只读适配器与白名单验证通过。
- 在 `test` 执行 `go test -p=1 -race -tags integration -count=1 -timeout=4m -run '^Test(SchemaObserver|TDengineLimits)$' ./load/data`，首次建库、只读结构观测和物理边界均通过。
- 在 `pkg` 执行 `golangci-lint run --allow-parallel-runners --build-tags=integration ./testutil`，无告警。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

探针只保证启动时有可用节点。多副本场景仍按其自身的节点数量要求检查集群就绪。
