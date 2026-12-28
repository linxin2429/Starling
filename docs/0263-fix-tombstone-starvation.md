# 0263 修复写产品墓碑被持续建设备阻塞

| 项目 | 内容 |
|---|---|
| 编号 | 0263 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) 第 6.1、6.5 节，[0248](0248-p3-scope.md) |

## 一、计划

### 1.1 背景与目标

全模块集成回归中，`TestProductDeletionRacesCreate` 在 P3 代码上稳定失败，在 main 上通过。建设备事务先对产品状态行取 `FOR SHARE`，再等待租户用量行。0248 在用量行之后增加了规则范围记账，持锁时间变长，多个建设备事务的共享锁首尾相接。PostgreSQL 的行锁不会让新的共享请求排在独占请求之后，写墓碑的 `FOR UPDATE` 因此一直等到锁超时，已删除的产品仍可继续建设备。

目标是让写墓碑按到达顺序取得锁，不受后续建设备数量影响。

### 1.2 范围

- 做：为建设备与写墓碑增加同一产品的排队锁，补充确定性的排队用例，修正注入发布失败的旧用例，更新加锁顺序说明。
- 不做：不改变建设备之间的并行方式，不调整锁超时、接口、表结构和事件。

### 1.3 方案要点

两侧访问产品状态行之前，先按租户与产品取事务级 advisory lock。建设备取共享锁，写墓碑取独占锁。该锁由 PostgreSQL 按到达顺序授予，墓碑事务开始等待后，新的建设备事务排在它之后，提交后看到墓碑并被拒绝。原有行锁保留，滚动升级期间新旧副本仍能互相串行化。

```mermaid
sequenceDiagram
  participant A as 先到的建设备
  participant T as 写墓碑
  participant B as 后到的建设备
  A->>A: 取得共享排队锁
  T->>T: 请求独占排队锁，等待 A
  B->>B: 请求共享排队锁，排在 T 之后
  A->>A: 提交
  T->>T: 写墓碑并提交
  B->>B: 看到墓碑，返回 DEVICE_PRODUCT_NOT_FOUND
```

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device |
| API / proto | 无 |
| 数据库 / 迁移 | 无结构变化，建设备与产品清理事务各增加一条加锁语句 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

每个建设备事务只涉及一个产品，排队锁总在其他锁之前取得，不形成环。写墓碑等待期间，同一产品的新建设备请求会短暂等待，时长以锁超时为上限。回滚代码即可恢复原行为。

### 1.6 验证方式

- 新用例依次安排先到的建设备、写墓碑和后到的建设备，断言三者按到达顺序完成，并在未修复的代码上失败。
- 重复运行原竞态用例，再运行 device 全模块集成测试与 `make ci BASE=main`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | 无 | |
| 修改 | `services/device/internal/data/{product_state,product_deleted}.go` | 建设备取共享排队锁，写墓碑取独占排队锁，均在访问产品状态行之前 |
| 修改 | `services/device/internal/data/product_deleted_integration_test.go` | 增加先到建设备、写墓碑、后到建设备的排队用例 |
| 修改 | `services/device/server/register_debug_integration_test.go` | 服务就绪后再收紧流容量，用来触发发布失败 |
| 修改 | `docs/design/device.md` | 加锁顺序增加排队锁和规则范围时钟行，说明排队的作用 |
| 删除 | 无 | |

### 2.2 与计划的偏差

- `TestDebugDevicePublishFailures` 原先在建流时就把容量改为 1。0245 起服务启动会核对流的部署配置，不符即拒绝启动，因此改为就绪后再调整。生产代码不受影响。
- 未引入新的第三方依赖。

### 2.3 验证结果

- 修复前，`TestProductDeletionRacesCreate` 在 P3 代码上单独并行运行三次全部失败，在 main 上两次均通过。修复后连续三次通过，每次约 1.2 秒。
- 新增的 `TestTombstoneQueuesBeforeLaterCreates` 在 main 的旧实现上失败，修复后通过。
- device 全模块集成测试带竞态检测通过，`golangci-lint run --build-tags=integration ./...` 零告警。
- `make ci BASE=main` 通过。

### 2.4 遗留问题与后续事项

无。
