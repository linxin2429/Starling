package biz

import (
	"context"
	"errors"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/protocol/dsl"
)

// 分组用例（设计第 5.6、6.1 节、D13）。写事务按第 6.1 节的顺序加锁：设备行（成员增删，按 id 排序 FOR KEY SHARE）→ 分组行
// （FOR UPDATE）→ 成员行 → 租户用量行（最后）。分组本身不受数据范围约束；成员的可见性按设备的数据范围判定。P1 不发布分组的
// 领域事件（D-N-25），全部写操作在同一事务内写审计。

// 规则名（INVALID_ARGUMENT 的 metadata 取值）。
const (
	// RuleDuplicateDevice 表示成员增删的请求内设备重复。
	RuleDuplicateDevice = "duplicate_device"
	// RuleTooManyDevices 表示成员增删的设备数不在 1～500 之内。
	RuleTooManyDevices = "too_many_devices"
)

// GroupQuota 是分组用例使用的部署级配额（D16）。
type GroupQuota struct {
	// GroupsPerTenant 为每租户未删除的分组数上限。
	GroupsPerTenant int
	// DevicesPerStaticGroup 为每个静态分组的成员数上限。
	DevicesPerStaticGroup int
}

// GroupDeps 是分组用例的依赖。Groups 与 Usage 绑定业务池（Tx）。
type GroupDeps struct {
	Journal ScopeJournal
	Tx      Transactor
	Auditor Auditor
	IDs     IDGenerator
	Groups  GroupRepo
	Usage   GroupUsageRepo
	Scope   ScopeResolver
	// BatchLimiter 为批量类操作的按租户限流（成员增删，每次扣 1）。
	BatchLimiter RateLimiter
	Metrics      GroupMetrics
	Quota        GroupQuota
}

// GroupUsecase 实现 DeviceGroupService 的业务规则。
type GroupUsecase struct{ d GroupDeps }

// NewGroupUsecase 创建分组用例。
func NewGroupUsecase(d GroupDeps) *GroupUsecase { return &GroupUsecase{d: d} }

// GroupSettings 是分组可由用户设置的字段（UpdateDeviceGroup 的掩码作用于它）。
type GroupSettings struct {
	DisplayName string
	Description string
	// Filter 为动态分组的条件（原样输入，保存规范形式）。
	Filter string
}

// CreateGroupInput 是创建分组的输入。
type CreateGroupInput struct {
	TenantID uuid.UUID
	Type     GroupType
	GroupSettings
}

// UpdateGroupInput 是 UpdateDeviceGroup 的输入：Fields 为规范化后的掩码（GroupUpdatableFields 的子集），Values 中对应的
// 字段生效（未提供的字段为零值，即清空）。
type UpdateGroupInput struct {
	TenantID         uuid.UUID
	ID               uuid.UUID
	ExpectedRevision int64
	Fields           []string
	Values           GroupSettings
}

// GroupList 是列表结果。
type GroupList struct {
	Groups []*DeviceGroup
	// Total 为满足条件的分组数。
	Total int64
}

// Get 读取分组（租户内共享，不受数据范围约束）。
func (uc *GroupUsecase) Get(ctx context.Context, tenantID, id uuid.UUID) (*DeviceGroup, error) {
	var out *DeviceGroup
	err := uc.d.Tx.InReadOnly(ctx, tenantID, func(ctx context.Context) error {
		var err error
		out, err = uc.d.Groups.GetGroup(ctx, tenantID, id, LockNone)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// List 分页列出分组并给出总数。带 device 过滤时先确认这些设备都对调用方可见（不存在、已删除或不可见时返回空列表，与设备
// 不存在不可区分，SEC-52），再只列出它们都是成员的静态分组。
func (uc *GroupUsecase) List(ctx context.Context, tenantID uuid.UUID, q GroupQuery) (*GroupList, error) {
	var scope authz.ScopeFilter
	if len(q.DeviceIDs) > 0 {
		var err error
		if scope, err = uc.callerScope(ctx); err != nil {
			return nil, err
		}
	}
	out := &GroupList{}
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		if len(q.DeviceIDs) > 0 {
			owners, err := uc.d.Groups.DeviceOwners(ctx, tenantID, q.DeviceIDs, false)
			if err != nil {
				return err
			}
			if firstInvisible(scope, q.DeviceIDs, owners) != uuid.Nil {
				return nil
			}
		}
		var err error
		if out.Groups, err = uc.d.Groups.ListGroups(ctx, tenantID, q); err != nil {
			return err
		}
		out.Total, err = uc.d.Groups.CountGroups(ctx, tenantID, q)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Create 创建分组：显示名与类型必填；静态分组不能带条件（DEVICE_GROUP_TYPE_MISMATCH）；动态分组的条件必填，校验后保存
// 规范形式（不允许 group 字段）。事务内写入分组后分组数 + 1（不超过配额），写审计 created。
func (uc *GroupUsecase) Create(ctx context.Context, in CreateGroupInput) (*DeviceGroup, error) {
	switch {
	case in.DisplayName == "":
		return nil, InvalidField("device_group.display_name", RuleRequired)
	case in.Type != GroupTypeStatic && in.Type != GroupTypeDynamic:
		return nil, InvalidField("device_group.type", RuleRequired)
	case in.Type == GroupTypeStatic && in.Filter != "":
		return nil, ErrDeviceGroupTypeMismatch.WithMetadata("type", in.Type.String())
	}
	g := &DeviceGroup{
		ID: uc.d.IDs.New(), TenantID: in.TenantID, DisplayName: in.DisplayName, Description: in.Description,
		Type: in.Type, Revision: 1, CreatedBy: CreatedBy(ctx), UpdatedBy: CreatedBy(ctx),
	}
	if in.Type == GroupTypeDynamic {
		canonical, err := uc.canonicalFilter(in.Filter)
		if err != nil {
			return nil, err
		}
		if canonical == "" {
			return nil, InvalidField("filter", RuleRequired)
		}
		g.Filter = canonical
	}
	var out *DeviceGroup
	err := uc.d.Tx.InTx(ctx, in.TenantID, func(ctx context.Context) error {
		created, err := uc.d.Groups.InsertGroup(ctx, g)
		if err != nil {
			return err
		}
		out = created
		if err := uc.d.Usage.AddGroups(ctx, in.TenantID, 1, uc.d.Quota.GroupsPerTenant); err != nil {
			return err
		}
		if err := uc.d.Journal.AppendScope(ctx, in.TenantID, []ScopeDelta{{After: scopeGroup(created)}}); err != nil {
			return err
		}
		entry := groupAudit(created, actionGroupCreated)
		entry.New = created
		return uc.d.Auditor.Record(ctx, entry)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// canonicalFilter 校验动态分组的条件并返回规范形式；空串或只含空白时返回空串。被拒时计入
// iot_device_filter_rejections_total 并返回 *dsl.Error。
func (uc *GroupUsecase) canonicalFilter(src string) (string, error) {
	f, err := ParseGroupFilter(src)
	if err != nil {
		var de *dsl.Error
		if errors.As(err, &de) {
			uc.d.Metrics.FilterRejected(de.Rule)
		}
		return "", err
	}
	if f == nil {
		return "", nil
	}
	return f.String(), nil
}

// Update 按掩码更新显示名、描述与条件（第 9.3 节）。显示名在掩码中时不能为空；条件只用于动态分组：静态分组设置非空条件返回
// DEVICE_GROUP_TYPE_MISMATCH，动态分组清空条件返回 INVALID_ARGUMENT；修改动态分组的条件（规范形式变化）要求调用方数据范围
// 为全部（PERMISSION_DENIED，metadata check=data_scope）。合并后与当前相同时幂等返回（不写库、etag 不变、没有审计）。
func (uc *GroupUsecase) Update(ctx context.Context, in UpdateGroupInput) (*DeviceGroup, error) {
	if slices.Contains(in.Fields, GroupFieldDisplayName) && in.Values.DisplayName == "" {
		return nil, InvalidField("device_group.display_name", RuleRequired)
	}
	scope, err := ScopeFrom(ctx)
	if err != nil {
		return nil, err
	}
	var out *DeviceGroup
	err = uc.d.Tx.InTx(ctx, in.TenantID, func(ctx context.Context) error {
		cur, err := uc.lockGroup(ctx, in.TenantID, in.ID, in.ExpectedRevision)
		if err != nil {
			return err
		}
		next, err := uc.merge(cur, in.Fields, in.Values)
		if err != nil {
			return err
		}
		changed := changedGroupFields(cur, next)
		if len(changed) == 0 {
			out = cur
			return nil
		}
		if slices.Contains(changed, GroupFieldFilter) {
			if err := RequireAllScope(scope); err != nil {
				return err
			}
		}
		updated, err := uc.d.Groups.UpdateGroup(ctx, next)
		if err != nil {
			return err
		}
		out = updated
		if err := uc.recordDefinition(ctx, cur, updated); err != nil {
			return err
		}
		entry := groupAudit(updated, actionGroupUpdated)
		entry.Old, entry.New, entry.ChangedFields = cur, updated, changed
		return uc.d.Auditor.Record(ctx, entry)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// merge 返回把 values 中 fields 列出的字段写入 cur 的副本。
func (uc *GroupUsecase) merge(cur *DeviceGroup, fields []string, values GroupSettings) (*DeviceGroup, error) {
	next := cur.Clone()
	for _, f := range fields {
		switch f {
		case GroupFieldDisplayName:
			next.DisplayName = values.DisplayName
		case GroupFieldDescription:
			next.Description = values.Description
		case GroupFieldFilter:
			if err := uc.applyFilter(next, values.Filter); err != nil {
				return nil, err
			}
		}
	}
	return next, nil
}

// applyFilter 把条件写入 g：静态分组只接受空条件（与 Create 相同，按原样判定），动态分组的条件校验后保存规范形式，
// 不能为空。
func (uc *GroupUsecase) applyFilter(g *DeviceGroup, src string) error {
	if g.Type != GroupTypeDynamic {
		if src != "" {
			return groupTypeMismatch(g)
		}
		return nil
	}
	canonical, err := uc.canonicalFilter(src)
	if err != nil {
		return err
	}
	if canonical == "" {
		return InvalidField("filter", RuleRequired)
	}
	g.Filter = canonical
	return nil
}

// changedGroupFields 返回取值不同的字段（按 GroupUpdatableFields 的顺序）。
func changedGroupFields(a, b *DeviceGroup) []string {
	var out []string
	if a.DisplayName != b.DisplayName {
		out = append(out, GroupFieldDisplayName)
	}
	if a.Description != b.Description {
		out = append(out, GroupFieldDescription)
	}
	if a.Filter != b.Filter {
		out = append(out, GroupFieldFilter)
	}
	return out
}

// Delete 删除分组（第 5.6 节）：只允许数据范围为全部的调用方（删除会中断引用该分组的 Job，D13），在读取分组之前判定；
// 分组行 FOR UPDATE（etag）→ 分批删除成员行并软删除 → 分组数 − 1，写审计 deleted。之后引用该分组的 DSL 报 group_not_found。
func (uc *GroupUsecase) Delete(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64) error {
	scope, err := ScopeFrom(ctx)
	if err != nil {
		return err
	}
	if err := RequireAllScope(scope); err != nil {
		return err
	}
	return uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		cur, err := uc.lockGroup(ctx, tenantID, id, expectedRevision)
		if err != nil {
			return err
		}
		if _, err := uc.d.Groups.DeleteGroup(ctx, tenantID, id); err != nil {
			return err
		}
		if err := uc.d.Usage.RemoveGroups(ctx, tenantID, 1); err != nil {
			return err
		}
		if err := uc.d.Journal.AppendScope(ctx, tenantID, []ScopeDelta{{Before: scopeGroup(cur)}}); err != nil {
			return err
		}
		entry := groupAudit(cur, actionGroupDeleted)
		entry.Old = cur
		return uc.d.Auditor.Record(ctx, entry)
	})
}

// lockGroup 以 FOR UPDATE 读取分组并校验 etag（expected 为 0 表示不校验）。
func (uc *GroupUsecase) lockGroup(ctx context.Context, tenantID, id uuid.UUID, expected int64) (*DeviceGroup, error) {
	cur, err := uc.d.Groups.GetGroup(ctx, tenantID, id, LockUpdate)
	if err != nil {
		return nil, err
	}
	if expected != 0 && expected != cur.Revision {
		return nil, ErrConflict
	}
	return cur, nil
}

// AddDevices 向静态分组添加设备（第 5.6 节）：1～500 个不重复的设备，按租户限流后在一个事务内按第 6.1 节的顺序加锁；
// 全部设备须对调用方可见（否则以请求顺序中第一个不可见的设备返回 DEVICE_NOT_FOUND，不做任何修改）；已是成员的跳过，
// 成员数不超过上限（QUOTA_EXCEEDED，devices_per_static_group）。有实际加入的设备时写一条审计 devices_added。
func (uc *GroupUsecase) AddDevices(ctx context.Context, tenantID, groupID uuid.UUID, deviceIDs []uuid.UUID,
) (*GroupMembership, error) {
	return uc.changeMembers(ctx, tenantID, groupID, deviceIDs, actionGroupDevicesAdded,
		func(ctx context.Context) ([]uuid.UUID, int64, error) {
			return uc.d.Groups.AddMembers(ctx, tenantID, groupID, deviceIDs, uc.d.Quota.DevicesPerStaticGroup)
		})
}

// RemoveDevices 从静态分组移除设备（语义同 AddDevices；不是成员的跳过）。有实际移除的设备时写一条审计 devices_removed。
func (uc *GroupUsecase) RemoveDevices(ctx context.Context, tenantID, groupID uuid.UUID, deviceIDs []uuid.UUID,
) (*GroupMembership, error) {
	return uc.changeMembers(ctx, tenantID, groupID, deviceIDs, actionGroupDevicesRemoved,
		func(ctx context.Context) ([]uuid.UUID, int64, error) {
			return uc.d.Groups.RemoveMembers(ctx, tenantID, groupID, deviceIDs)
		})
}

// changeMembers 是成员增删的公共流程：校验请求 → 限流 → 展开调用方范围 → 事务（设备 FOR KEY SHARE 并复核可见 → 分组
// FOR UPDATE 并复核类型 → apply 增删成员与 member_count → 审计）。
func (uc *GroupUsecase) changeMembers(ctx context.Context, tenantID, groupID uuid.UUID, deviceIDs []uuid.UUID,
	action string, apply func(ctx context.Context) ([]uuid.UUID, int64, error),
) (*GroupMembership, error) {
	if err := validateGroupDevices(deviceIDs); err != nil {
		return nil, err
	}
	if err := uc.d.BatchLimiter.AllowN(ctx, tenantID, 1); err != nil {
		return nil, err
	}
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	out := &GroupMembership{}
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		owners, err := uc.d.Groups.DeviceOwners(ctx, tenantID, deviceIDs, true)
		if err != nil {
			return err
		}
		if id := firstInvisible(scope, deviceIDs, owners); id != uuid.Nil {
			return deviceNotFound(id)
		}
		g, err := uc.d.Groups.GetGroup(ctx, tenantID, groupID, LockUpdate)
		if err != nil {
			return err
		}
		if g.Type != GroupTypeStatic {
			return groupTypeMismatch(g)
		}
		changed, count, err := apply(ctx)
		if err != nil {
			return err
		}
		out.Changed, out.MemberCount = len(changed), count
		if len(changed) == 0 {
			return nil
		}
		if err := recordMembers(ctx, uc.d.Journal, g, changed, action == actionGroupDevicesAdded); err != nil {
			return err
		}
		entry := groupAudit(g, action)
		entry.New = &GroupMembershipAudit{Devices: inRequestOrder(deviceIDs, changed), MemberCount: count}
		return uc.d.Auditor.Record(ctx, entry)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// validateGroupDevices 校验成员增删的设备：1～500 个、不重复（proto 已校验，biz 再判定一次）。
func validateGroupDevices(ids []uuid.UUID) error {
	if len(ids) == 0 || len(ids) > MaxGroupDevicesPerRequest {
		return InvalidField("devices", RuleTooManyDevices)
	}
	seen := make(map[uuid.UUID]bool, len(ids))
	for _, id := range ids {
		if seen[id] {
			return InvalidField("devices", RuleDuplicateDevice)
		}
		seen[id] = true
	}
	return nil
}

// firstInvisible 返回 ids 中（按给定顺序）第一个不存在、已删除或对已展开的范围 scope 不可见的设备；全部可见时返回 uuid.Nil。
func firstInvisible(scope authz.ScopeFilter, ids []uuid.UUID, owners map[uuid.UUID]Owner) uuid.UUID {
	for _, id := range ids {
		o, ok := owners[id]
		if !ok || !Visible(scope, o) {
			return id
		}
	}
	return uuid.Nil
}

// inRequestOrder 按请求顺序返回 changed 中的设备。
func inRequestOrder(request, changed []uuid.UUID) []uuid.UUID {
	set := make(map[uuid.UUID]bool, len(changed))
	for _, id := range changed {
		set[id] = true
	}
	out := make([]uuid.UUID, 0, len(changed))
	for _, id := range request {
		if set[id] {
			out = append(out, id)
		}
	}
	return out
}

// callerScope 返回调用主体已展开的数据范围（「本部门及下级」经 iam 展开）。
func (uc *GroupUsecase) callerScope(ctx context.Context) (authz.ScopeFilter, error) {
	f, err := ScopeFrom(ctx)
	if err != nil {
		return authz.ScopeFilter{}, err
	}
	return uc.d.Scope.Resolve(ctx, f)
}

// groupAudit 返回分组的审计条目骨架（实体 device_group）。
func groupAudit(g *DeviceGroup, action string) AuditEntry {
	return AuditEntry{
		TenantID: g.TenantID, Entity: auditEntityDeviceGroup, Action: action, ResourceType: DeviceGroupResourceType,
		ResourceName: DeviceGroupResourceName(g.ID),
	}
}
