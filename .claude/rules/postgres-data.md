---
paths:
  - "services/*/internal/data/**/*.go"
  - "pkg/db/**"
---

# PostgreSQL 数据访问

- `InTx` 遇到死锁或序列化冲突会重新执行整个闭包，因此要带出闭包的变量在开头重置，闭包内不产生事务外的副作用。翻译数据库错误时保留原错误，丢了 SQLSTATE 就不会重试。
- 必须在事务内调用的仓储方法先取 ctx 中的事务，取不到就返回错误，写法参考 `services/device/internal/data/data.go`。在事务外访问租户表没有租户上下文，报错却像是数据有问题。
- 新增写事务前，查本服务设计文档中的加锁顺序。同一张表锁多行时按 id 升序。
- 同一事务不要先取共享锁再升级，并发时会互相死锁。
- 共享行锁可以不断重叠，使独占锁一直等不到。两侧先取事务级 advisory lock 排队，见 0263 与 `services/device/internal/data/product_state.go` 的 `queueProduct`。加锁方案属于设计内容，先用模型验证。
- 待处理表平时接近空表，规划器据此选的索引在积压时会扫描全部行（0215、0224）。这类查询用积压数据断言执行计划。
- 带 RLS 的表上，`LIKE`、jsonb 的 `@>` 等条件用不上索引（PG-77、ADR-0038）。用应用账号看 `EXPLAIN`，不要用超级用户。
- 写库后直接返回给调用方的时间先截断到微秒，包括 biz 传入的时刻，否则与读回的值不相等。写法参考 `services/product/internal/data/product.go` 的 `storedNow`。
