---
paths:
  - "pkg/tdx/**"
  - "services/data/internal/data/tdengine/**"
  - "services/data/internal/biz/ingest/**"
  - "services/data/internal/biz/query/**"
  - "services/data/internal/biz/rollup/**"
  - "services/data/internal/biz/schema/**"
  - "apps/iotctl/internal/tdinit/**"
---

# TDengine

- 只写实际上报的列，不用 nil 填充缺失的列。nil 会把同一时刻已有的值覆盖为 NULL（TD-35）。
- 回填最新值用 `LastWithTime`。各列最近一次上报的时间可能不同，`LAST(ts)` 是整张子表的时间，不能当作某一列的采样时间（TD-59）。
- 查询属性时排除所选列全为空的行（TD-44），否则其他属性单独上报的行会占满整页。整数求和用 `SumDouble`，`BIGINT` 求和溢出时不报错。
- `QueryRows` 超时返回后，驱动和 scan 回调可能仍在运行。回调不要写调用方共享的结果，等返回的 channel 关闭后再归还查询名额。
- 写入前设置 `NotBefore` 过滤过期数据。一行早于保留期的数据会使整批被拒。
- 子表在首次写入时才创建，查询返回 `ErrTableNotFound` 时按没有数据处理。
- 按设备统计大量子表时用 `GroupByTbname`。`PARTITION BY tbname INTERVAL(...)` 逐张扫描子表，缩小时间范围也不会变快（0242）。
