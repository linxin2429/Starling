package iamclient

import (
	"context"
	"slices"
	"time"
	"uuid"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
)

const (
	// SubjectTenantUpdated 是套餐与租户覆盖值失效广播的主题。
	SubjectTenantUpdated = "dom.iam.tenant.updated"
	// TypeTenantUpdated 是租户更新领域事件的 ce-type。
	TypeTenantUpdated = "iot.iam.tenant.updated.v1"
)

// Subject 实现 Handler。
func (*QuotaCache) Subject() string { return SubjectTenantUpdated }

// Handle 仅在套餐或覆盖值变动时使该租户限额过期。广播不提供限额，旧值保留用于故障降级。
func (c *QuotaCache) Handle(_ context.Context, m *mq.Message) error {
	var payload iamv1.TenantUpdatedPayload
	ev, err := decodeDomainEvent(m, TypeTenantUpdated, &payload)
	if err != nil {
		return err
	}
	tenant, err := uuid.Parse(ev.GetTenantId())
	if err != nil || tenant == uuid.Nil() {
		return errorx.InvalidField("tenant_id", "限额广播缺少有效租户")
	}
	version := ev.GetAggregateVersion()
	if version <= 0 {
		return errorx.InvalidField("aggregate_version", "租户更新事件需要正版本")
	}
	fields := payload.GetChangedFields()
	if !slices.Contains(fields, "plan") && !slices.Contains(fields, "quota_overrides") {
		return errIgnored
	}
	return c.invalidateQuota(tenant, version)
}

func (c *QuotaCache) invalidateQuota(tenant uuid.UUID, version int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, _ := c.entries.Peek(tenant)
	load := c.active[tenant]
	if entry == nil && load == nil {
		return errIgnored // 从未读取的租户无需建立条目。
	}
	// 初次读取和 LRU 淘汰后可能只有在途请求。重复或乱序的广播不得取消失败退避。
	if (entry != nil && version <= entry.observed) || (load != nil && version <= load.observed) {
		return errIgnored
	}
	if entry != nil {
		entry.observed = version
		entry.until = time.Time{}
	}
	if load != nil {
		load.observed = version
	}
	return nil
}

// Reset 在订阅确认、重连、溢出时标记全部条目过期，含仍在途的读取。下一次使用时再按需复核。
func (c *QuotaCache) Reset() {
	c.mu.Lock()
	c.generation++
	c.mu.Unlock()
}
