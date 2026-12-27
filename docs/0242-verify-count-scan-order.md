# 0242 上行核对按文件顺序统计行数

| 项目 | 内容 |
|---|---|
| 编号 | 0242 |
| 日期 | 2026-12-27 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [模拟器设计](design/device-sdk.md) 第 6.11 节、[TDengine 规范](standards/database-tdengine.md) TD-44、[0184](0184-p2-acceptance.md) |

## 一、计划

### 1.1 背景与目标

10 万连接、每秒 1 万条的基线（`p2-baseline-01a2b457618675179d34b4fa7dd18229`）负载有效，平台指标全部达标，`simulator verify uplink` 却以 `context deadline exceeded` 结束。

慢查询日志显示，统计事件行数的一条语句用时 72 秒，超过 30 秒的读取时限。超时后按自然分钟拆小时间范围，13 秒的范围仍用 71 秒。

`PARTITION BY tbname INTERVAL(1m)` 的执行计划是 `mode=grp_order`：逐张子表扫描。一个产品有 12500 张事件子表，每张只有几行，时间花在逐表查找数据块上，与时间范围无关。

目标：10 万设备的核对查询在读取时限内完成，核对口径不变。

### 1.2 范围

- 做：核对行数的语句改为按文件顺序扫描；`pkg/tdx` 的查询构造器支持这种分组；同步更新设计与规范。
- 不做：调整 data 服务的聚合查询。它们限定了具体设备，子表很少。

### 1.3 方案要点

在同一个库、12500 台设备、5 分钟范围内比较：

| 写法 | 扫描方式 | 事件 | 属性 |
|---|---|---:|---:|
| `PARTITION BY tbname INTERVAL(1m)`（原写法） | 逐表 | 70.9 秒 | 2.9 秒 |
| `PARTITION BY tbname`，每次 1 分钟 | 逐表 | 72.4 秒 | 3.0 秒 |
| `GROUP BY tbname, TIMETRUNCATE(ts, 1m)`（采用） | 按文件顺序 | 0.69 秒 | 0.45 秒 |

- `pkg/tdx` 新增 `TimeBucket` 与 `GroupByTbname`，生成 `GROUP BY tbname, TIMETRUNCATE(ts, 1m)`。`LIMIT` 限制总行数，不使用 `SLIMIT`。
- 核对时 `LIMIT` 取（设备数 + 1）× 窗口数。每台设备在每个窗口最多一行，因此出现多余的子表时，即使结果被截断，也至少返回设备数加 1 张子表，仍能发现归属错误。
- 查询耗时与时间范围成正比后，不再需要超时拆分，删除 `countWindows`。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无，data 服务的查询不变 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

`pkg/tdx` 增加两个导出函数；`simulator verify uplink` 的判定与输出不变。

### 1.5 风险与回滚

新写法的结果无序，核对逻辑按（设备，窗口）建立索引，不依赖顺序。回滚即还原提交。

### 1.6 验证方式

- `pkg/tdx` 单元测试与真实 TDengine 的集成测试。
- `apps/simulator` 的 `verify` 集成测试：完整分组、稀疏分组、区间边界、其他产品与多余子表。
- 在 10 万设备的基线数据上比较两种写法的结果与耗时。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `pkg/tdx/query.go`、`query_test.go`、`tdx_integration_test.go` | 新增 `TimeBucket` 与 `GroupByTbname`，只支持秒、分钟与小时，不能与窗口、`PARTITION BY` 或游标同时使用 |
| 修改 | `apps/simulator/internal/data/tdengine/reader.go` | `Counts` 改用新的分组，一次查询全部窗口 |
| 修改 | `apps/simulator/internal/data/tdengine/reader_window.go`、`reader_window_test.go` | 删除 `countWindows` 及其测试 |
| 修改 | `docs/design/device-sdk.md` | 第 6.11 节的查询语句与 `LIMIT` 取值 |
| 修改 | `docs/standards/database-tdengine.md` | TD-44 补充大量子表的统计写法，TD-40 说明 `SLIMIT` 用于 `PARTITION BY` |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `pkg/tdx` 与 `apps/simulator/internal/cli` 的单元测试、集成测试通过。
- 用修复后的程序核对 `p2-baseline-01a2b457618675179d34b4fa7dd18229` 的全部上行数据，用时 98 秒：属性 17,626,353 行、事件 1,650,546 行全部一致，1768 个抽样命中。
- `make ci` 通过。

### 2.4 遗留问题与后续事项

无。
