package tdx

// DatabaseSpec 是 TD-06 确定的库参数。业务账号无权读取库的 KEEP，写入、查询与建库使用同一份清单。
type DatabaseSpec struct {
	// Name 为物理库名。
	Name string
	// Tier 为设备库的保留档位（如 d90），其他库为空。
	Tier string
	// KeepDays 为数据保留天数。
	KeepDays int
	// DurationDays 为单个文件覆盖的天数。
	DurationDays int
}

// DatabaseSpecs 按建库顺序返回库清单。调用方修改返回值不会改变后续结果。
func DatabaseSpecs() []DatabaseSpec {
	return []DatabaseSpec{
		{Name: "iot_d30", Tier: "d30", KeepDays: 30, DurationDays: 10},
		{Name: "iot_d90", Tier: "d90", KeepDays: 90, DurationDays: 10},
		{Name: "iot_d365", Tier: "d365", KeepDays: 365, DurationDays: 30},
		{Name: "iot_d1095", Tier: "d1095", KeepDays: 1095, DurationDays: 60},
		{Name: "iot_trace", KeepDays: 15, DurationDays: 1},
		{Name: "iot_ops", KeepDays: 400, DurationDays: 30},
		{Name: "iot_rollup", KeepDays: 3650, DurationDays: 90},
	}
}

// LookupDatabase 按物理库名查找库，未知库返回 false。
func LookupDatabase(name string) (DatabaseSpec, bool) {
	for _, s := range DatabaseSpecs() {
		if s.Name == name {
			return s, true
		}
	}
	return DatabaseSpec{}, false
}

// DatabaseForTier 按保留档位查找设备库。空档位和未知档位都不能用于写入。
func DatabaseForTier(tier string) (DatabaseSpec, bool) {
	for _, s := range DatabaseSpecs() {
		if s.Tier != "" && s.Tier == tier {
			return s, true
		}
	}
	return DatabaseSpec{}, false
}
