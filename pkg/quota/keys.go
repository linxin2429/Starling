// Package quota 提供套餐配额校验与服务内的近似计数器（ADR-0044、ADR-0066）。
// 限额由 iam 给出，实际计数只在资源归属服务执行。
package quota

import (
	"fmt"
	"slices"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 套餐键与 P4 共享契约第 9.1 节一致。固定的部署上限不属于套餐。
const (
	DevicesPerTenant                = "devices_per_tenant"
	AutoRegisteredDevicesPerProduct = "auto_registered_devices_per_product"
	SubDevicesPerGateway            = "sub_devices_per_gateway"
	ProductsPerTenant               = "products_per_tenant"
	TSLBytesPerTenant               = "tsl_bytes_per_tenant"
	RulesPerTenant                  = "rules_per_tenant"
	SubscriptionsPerTenant          = "subscriptions_per_tenant"
	FileStorageBytesPerTenant       = "file_storage_bytes_per_tenant"
	FirmwareStorageBytesPerTenant   = "firmware_storage_bytes_per_tenant"
	QueuedCommandsPerTenant         = "queued_commands_per_tenant"
	OnlineConnectionsPerTenant      = "online_connections_per_tenant"
	UplinkMessagesPerDay            = "uplink_messages_per_day"
	ActiveJobsPerTenant             = "active_jobs_per_tenant"
	ContinuousJobsPerTenant         = "continuous_jobs_per_tenant"
	TenantCAsPerTenant              = "tenant_cas_per_tenant"
	UsersPerTenant                  = "users_per_tenant"
	AppsPerTenant                   = "apps_per_tenant"

	// MaxLimit 是套餐与覆盖值的通用上限。
	MaxLimit int64 = 1_000_000_000_000_000
	// MaxSubDevicesPerGateway 是设备接入协议第 9.1 节规定的单网关上限。
	MaxSubDevicesPerGateway int64 = 1500
)

// Keys 按固定顺序返回全部套餐键。调用方可以安全修改返回的切片。
func Keys() []string {
	return []string{
		DevicesPerTenant, AutoRegisteredDevicesPerProduct, SubDevicesPerGateway,
		ProductsPerTenant, TSLBytesPerTenant, RulesPerTenant, SubscriptionsPerTenant,
		FileStorageBytesPerTenant, FirmwareStorageBytesPerTenant, QueuedCommandsPerTenant,
		OnlineConnectionsPerTenant, UplinkMessagesPerDay, ActiveJobsPerTenant,
		ContinuousJobsPerTenant, TenantCAsPerTenant, UsersPerTenant, AppsPerTenant,
	}
}

// Validate 校验单个配额键与限额。覆盖值可只提供部分键，0 不表示不限量。
func Validate(key string, value int64) error {
	if !slices.Contains(Keys(), key) {
		return errorx.InvalidField("quota", "未知的套餐配额键")
	}
	upper := MaxLimit
	if key == SubDevicesPerGateway {
		upper = MaxSubDevicesPerGateway
	}
	if value < 1 || value > upper {
		return errorx.InvalidField(key, fmt.Sprintf("限额必须在 1 至 %d 之间", upper))
	}
	return nil
}

// ValidatePlan 严格校验套餐目录，缺少或多出任意键均失败。
func ValidatePlan(limits map[string]int64) error {
	for _, key := range Keys() {
		value, ok := limits[key]
		if !ok {
			return errorx.InvalidField(key, "套餐缺少配额键")
		}
		if err := Validate(key, value); err != nil {
			return err
		}
	}
	if len(limits) != len(Keys()) {
		return errorx.InvalidField("quotas", "套餐含未知的配额键")
	}
	return nil
}
