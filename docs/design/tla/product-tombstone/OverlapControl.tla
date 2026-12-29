------------------------- MODULE OverlapControl -------------------------
\* docs/design/device.md 的产品墓碑加锁对照，见 0263 与 product_state.go 的 queueProduct。
\* 沿用 ProductTombstone 的抽象，仅比较旧方案中一个与两个建设备请求的活性。
EXTENDS ProductTombstone

\* 排除写者无限次错过空档的调度，单独检查共享锁持续重叠。
\* PostgreSQL 未承诺此强公平性，现行方案仍用原模块的 Spec。
OverlapSpec == Spec /\ SF_vars(GrantRow(Writer))
=========================================================================
