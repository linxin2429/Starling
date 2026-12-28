package biz

import (
	"context"
	"maps"
	"time"

	"github.com/google/uuid"
)

// ScopeDevice 是规则使用的最小设备投影。批量读取中 Revision=0 表示无法确认对象存在。
type ScopeDevice struct {
	ID          uuid.UUID         `json:"device_id"`
	ProductID   uuid.UUID         `json:"product_id"`
	ProductKey  string            `json:"product_key"`
	Name        string            `json:"device_name"`
	DisplayName string            `json:"display_name,omitempty"`
	OrgID       uuid.UUID         `json:"department_id,omitzero"`
	Tags        map[string]string `json:"tags,omitempty"`
	Disabled    bool              `json:"disabled"`
	Revision    int64             `json:"revision"`
	// Connectivity 仅按显式请求从同一主库快照读取，不参与变化日志。
	Connectivity *Connectivity `json:"-"`
}

// ScopeGroup 是规则使用的最小分组投影。成员变化有独立序号。
type ScopeGroup struct {
	ID       uuid.UUID `json:"group_id"`
	Type     GroupType `json:"type"`
	Filter   string    `json:"filter,omitempty"`
	Revision int64     `json:"revision"`
}

// ScopeMember 是静态分组中的一条成员关系。
type ScopeMember struct {
	GroupID  uuid.UUID `json:"group_id"`
	DeviceID uuid.UUID `json:"device_id"`
}

// ScopeRow 只携带一种投影。
type ScopeRow struct {
	Device *ScopeDevice `json:"device,omitempty"`
	Group  *ScopeGroup  `json:"group,omitempty"`
	Member *ScopeMember `json:"member,omitempty"`
}

// ScopeDelta 是设备、分组或静态成员的绝对前后像。单侧缺失表示创建或删除。
type ScopeDelta struct {
	Before *ScopeRow `json:"before,omitempty"`
	After  *ScopeRow `json:"after,omitempty"`
}

// ScopeChange 是租户连续日志的一项，事务的完整性由 Ordinal 与 PartCount 保证。
type ScopeChange struct {
	ScopeDelta
	Seq                int64
	Ordinal, PartCount int32
	ChangedAt          time.Time
}

// ScopeJournal 在业务事务已有的设备、分组和用量写入后，最后取租户范围锁并追加日志与广播。
type ScopeJournal interface {
	AppendScope(ctx context.Context, tenantID uuid.UUID, deltas []ScopeDelta) error
}

func scopeDevice(d *Device) *ScopeRow {
	return &ScopeRow{Device: &ScopeDevice{
		ID: d.ID, ProductID: d.ProductID, ProductKey: d.ProductKey, Name: d.Name,
		DisplayName: d.DisplayName, OrgID: d.OrgID, Tags: maps.Clone(d.Tags),
		Disabled: !d.Enabled, Revision: d.Revision,
	}}
}

func scopeGroup(g *DeviceGroup) *ScopeRow {
	return &ScopeRow{Group: &ScopeGroup{ID: g.ID, Type: g.Type, Filter: g.Filter, Revision: g.Revision}}
}

// recordDevices 将整批创建或删除记在同一个事务版本下。删除时以整设备墓碑失效所有静态关系。
func recordDevices(ctx context.Context, journal ScopeJournal, tenantID uuid.UUID, ds []*Device, create bool) error {
	deltas := make([]ScopeDelta, len(ds))
	for i, d := range ds {
		if create {
			deltas[i].After = scopeDevice(d)
		} else {
			deltas[i].Before = scopeDevice(d)
		}
	}
	return journal.AppendScope(ctx, tenantID, deltas)
}

func recordMembers(ctx context.Context, journal ScopeJournal, g *DeviceGroup, ids []uuid.UUID, add bool) error {
	deltas := make([]ScopeDelta, len(ids))
	for i, id := range ids {
		row := &ScopeRow{Member: &ScopeMember{GroupID: g.ID, DeviceID: id}}
		if add {
			deltas[i].After = row
		} else {
			deltas[i].Before = row
		}
	}
	return journal.AppendScope(ctx, g.TenantID, deltas)
}

func (uc *DeviceUsecase) recordUpdate(ctx context.Context, before, after *Device) error {
	if before.Enabled == after.Enabled && before.DisplayName == after.DisplayName && before.OrgID == after.OrgID &&
		maps.Equal(before.Tags, after.Tags) {
		return nil
	}
	change := ScopeDelta{Before: scopeDevice(before), After: scopeDevice(after)}
	return uc.d.Journal.AppendScope(ctx, before.TenantID, []ScopeDelta{change})
}

func (uc *GroupUsecase) recordDefinition(ctx context.Context, before, after *DeviceGroup) error {
	if before.Filter == after.Filter {
		return nil
	}
	change := ScopeDelta{Before: scopeGroup(before), After: scopeGroup(after)}
	return uc.d.Journal.AppendScope(ctx, before.TenantID, []ScopeDelta{change})
}
