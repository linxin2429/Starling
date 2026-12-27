# 0215 scheduler 按主键标记已投递的定时器

| 项目 | 内容 |
|---|---|
| 编号 | 0215 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [scheduler 设计](design/scheduler.md) 第 8.4 节，[P2 阶段验收](0184-p2-acceptance.md) 步骤 6 |

## 一、计划

### 1.1 背景与目标

`p2-reconnect-storm-01a2b033d1d97ec4b69a2bce1cb41689` 的风暴期间，scheduler 平台账号的 16 个 PostgreSQL 进程占用 1.67 个核，全部为用户态。`pg_stat_statements` 显示，标记已投递的语句平均每次标记 11 行，访问 1092 个数据块，用时 8.3 ms。

执行计划没有使用主键，而是沿部分索引 `idx_timer_tenant_id_owner`（只含未结束的行）读取全部未结束的定时器，再与传入的 ID 逐行比较：

- 平时未结束的定时器接近 0，统计信息据此估计只有 1 行，扫描部分索引看起来比按主键查找便宜。
- 重连尖峰积压上万个定时器时，每次标记都扫描全部积压，负载越高越慢。

目标：标记的开销只与本次标记的行数有关。

### 1.2 范围

- 做：修改标记语句的条件，使规划器只能按主键定位。
- 不做：修改表结构与索引；修改其他语句（到期扫描、下一到期时间与配额计数按各自的索引读取，`pg_stat_statements` 中没有同类问题）。

### 1.3 方案要点

条件由 `state = 'pending'` 改为 `ended_at IS NULL`。表约束 `ck_timer_lifecycle` 保证两者等价，但规划器不会据此推导出部分索引可用，只剩主键。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | scheduler |
| API / 数据库结构 / 事件契约 / 配置 / 部署 | 无 |

### 1.5 风险与回滚

结果集不变。回滚镜像即可。

### 1.6 验证方式

- 集成测试：统计信息认为没有未结束的行、实际有 2 万行时，标记 1、16、500 行的执行计划都按主键定位；修改前失败。
- 在压测库上对比两种写法的用时与访问的数据块。
- `make ci`；重跑 `p2-reconnect-storm`。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `services/scheduler/internal/data/due.go`：标记语句的条件改为 `ended_at IS NULL`。
- `services/scheduler/internal/data/timer_integration_test.go`：新增 `checkMarkPlan`。
- `docs/design/scheduler.md` 第 8.4 节：更新语句与依据。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `checkMarkPlan` 在修改前失败，执行计划与压测库相同；修改后 scheduler 数据层集成测试全部通过。
- 压测库（68.8 万行，其中 2 万行未结束，在回滚的事务中执行）标记 11 行：

| 写法 | 用时 | 访问的数据块 |
|---|---:|---:|
| `state = 'pending'` | 13.0 ms | 6818 |
| `ended_at IS NULL` | 0.94 ms | 292 |

- `make ci` 通过。
- `p2-reconnect-storm` 与其他修复一起重跑，结果记录在 [P2 阶段验收](0184-p2-acceptance.md) 步骤 6。

### 2.4 遗留问题与后续事项

无。
