package purge

// Manifest 是服务内嵌的清理清单。各级处置独立声明。
type Manifest struct {
	Service  string
	Tables   []Table
	Objects  []ObjectPrefix
	Valkey   []ValkeyKey
	TDEngine []Stable `yaml:"tdengine"`
}

// Table 声明主键及租户、产品和设备的筛选列。
type Table struct {
	Name          string
	Key           []string
	TenantColumn  string `yaml:"tenant_column"`
	ProductColumn string `yaml:"product_column"`
	DeviceColumn  string `yaml:"device_column"`
	Tenant        Disposition
	Product       Disposition
	Device        Disposition
	PurgeDelete   bool `yaml:"purge_delete"`
}

// Disposition 是某一级的处置，空值表示该级不涉及此项。
type Disposition struct {
	Action    string
	Reason    string
	Retention string
}

// 清理动作，只有 delete 由通用执行器执行。
const (
	ActionDelete    = "delete"
	ActionCustom    = "custom"
	ActionExpires   = "expires"
	ActionRetained  = "retained"
	ActionAnonymize = "anonymize"
	ActionNone      = "none"
)

// ObjectPrefix 对应租户 ID 下的模块前缀。
type ObjectPrefix struct {
	Bucket string
	Module string
	Tenant Disposition
}

// ValkeyKey 描述一个键模式。
type ValkeyKey struct {
	Pattern string
	Tenant  Disposition
	Device  Disposition
}

// Stable 声明超级表名、子表前缀及所在库。
type Stable struct {
	Name      string
	Prefix    string
	Databases []string
	Tenant    Disposition
	Product   Disposition
	Device    Disposition
}
