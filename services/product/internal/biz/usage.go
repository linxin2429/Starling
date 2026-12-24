package biz

// 租户用量与配额（设计 D14、第 8.2 节）：产品数与物模型存储计费字节记在 product_tenant_usage，按 PG-46 用条件 UPDATE
// 原子增减，与业务写入同一事务并放在事务的最后（D6）。

// ProductOverheadBytes 是每个产品（含软删除且未清理的）计入 tsl_bytes 的固定开销：覆盖产品行、路由行、台账等，
// 使「反复建产品再删除」受物模型存储配额约束；软删除产品的字节在 P4 saga 清理时才退还。
const ProductOverheadBytes int64 = 4 << 10

// Quota 是部署级配额（conf.quota.*；按套餐区分的配额随 P4，P-N-16）。
type Quota struct {
	// ProductsPerTenant 为每租户未删除的产品数上限。
	ProductsPerTenant int
	// TSLBytesPerTenant 为每租户物模型存储计费字节上限。
	TSLBytesPerTenant int64
	// ThingModelVersionsPerProduct 为每产品已发布物模型版本数上限（T3 使用）。
	ThingModelVersionsPerProduct int
	// ScriptVersionsPerProduct 为每产品已发布脚本版本数上限。
	ScriptVersionsPerProduct int
}
