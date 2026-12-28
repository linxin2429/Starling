package biz

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/dsl"
)

// 设备集合解析（设计 D23、第 6.11 节）：目标与发起者的范围快照取交集并排除已删除的设备；范围查询只用查询池（语句超时
// query.statement_timeout）与按租户的 targets 类别并发（与北向列表分别计数，D16）。DSL 目标与动态分组按 (created_at, id)
// 升序键集，静态分组按成员表 (group_id, device_id) 键集，ID 与名称列表按列表顺序以下标分页。

// MaxTargetsPageSize 是设备集合解析的页大小上限，也是 page_size 为 0 时的默认值（第 6.11 节）。
const MaxTargetsPageSize = 1000

// TargetKind 是设备集合的目标种类（四选一）。
type TargetKind int

// 目标种类。
const (
	TargetFilter TargetKind = iota + 1
	TargetGroup
	TargetDeviceIDs
	TargetDeviceNames
)

// TargetPosition 是设备集合解析的分页位置，按目标种类只使用其中一项。
type TargetPosition struct {
	// After 为 DSL 目标与动态分组的键集游标；nil 表示从头开始。
	After *DeviceCursor
	// AfterMember 为静态分组上一页最后一台设备的 ID；uuid.Nil 表示从头开始。
	AfterMember uuid.UUID
	// Offset 为 ID 与名称列表中本页第一个条目的下标。
	Offset int
}

// TargetsInput 是设备集合解析的输入。
type TargetsInput struct {
	TenantID uuid.UUID
	// Scope 为发起者的范围快照。
	Scope ScopeSnapshot
	// RequireCurrentScope 指定需要按当前主库快照展开部门。
	RequireCurrentScope bool
	// ExpectedOrgTreeVersion 为授权复核时取得的组织树版本。
	ExpectedOrgTreeVersion int64
	// IncludeConnectivity 仅 data 的明确 ID 列表可用。
	IncludeConnectivity bool
	// Kind 为目标种类，决定下列哪一项有效。
	Kind TargetKind
	// Filter 为 ParseFilter 的结果；nil 表示不过滤（范围内的全部设备）。
	Filter *dsl.Filter
	// GroupID 为分组目标的分组 ID。
	GroupID uuid.UUID
	// DeviceIDs 为设备 ID 列表（不重复）。
	DeviceIDs []uuid.UUID
	// ProductKey 与 DeviceNames 为某个产品下的设备名列表（不重复）。
	ProductKey  string
	DeviceNames []string
	// Position 为本页位置；PageSize 为规范化后的页大小（1～MaxTargetsPageSize）。
	Position TargetPosition
	PageSize int32
}

// TargetPage 是一页设备集合。
type TargetPage struct {
	Targets []DeviceTarget
	// Next 为下一页位置；nil 表示没有更多数据。
	Next *TargetPosition
	// Excluded 为 ID 与名称列表本页处理的条目中被剔除（不存在、已删除或不在范围内）的个数。
	Excluded int
}

// InternalTargetsDeps 是设备集合解析的依赖。
type InternalTargetsDeps struct {
	// QueryTx 为查询池的事务入口；Targets、Groups、FilterRefs 绑定查询池。
	QueryTx      Transactor
	Scope        ScopeResolver
	Current      CurrentDepartments
	QueryLimiter QueryLimiter
	Targets      TargetRepo
	Groups       TargetGroupReader
	FilterRefs   FilterRefRepo
	Metrics      TargetMetrics
}

// InternalTargetsUsecase 实现 InternalService.ResolveDeviceTargets。
type InternalTargetsUsecase struct{ d InternalTargetsDeps }

// NewInternalTargetsUsecase 创建设备集合解析用例。
func NewInternalTargetsUsecase(d InternalTargetsDeps) *InternalTargetsUsecase {
	return &InternalTargetsUsecase{d: d}
}

// errTargetPosition 表示分页位置与目标种类不符（令牌已绑定目标，只有令牌被篡改或实现缺陷才会出现）。
var errTargetPosition = InvalidField("page_token", "page_token 与本次请求的目标不一致，请从第一页重新查询")

// ParseFilter 按设备字段白名单解析 DSL 目标（与 ListDevices 相同），被拒时计入 iot_device_filter_rejections_total。
func (uc *InternalTargetsUsecase) ParseFilter(src string) (*dsl.Filter, error) {
	f, err := ParseDeviceFilter(src)
	uc.countFilterRejection(err)
	return f, err
}

// countFilterRejection 在 err 为被拒的 DSL 时计数。
func (uc *InternalTargetsUsecase) countFilterRejection(err error) {
	var de *dsl.Error
	if errors.As(err, &de) {
		uc.d.Metrics.FilterRejected(de.Rule)
	}
}

// Resolve 解析一页设备集合：范围快照转为过滤条件（本人范围缺少发起者返回 INVALID_ARGUMENT，未指定范围为空集）并经 iam
// 展开 → 按租户的 targets 并发名额 → 查询池的快照事务内按目标读取。语句超时返回 TIMEOUT 并计数（StatementTimedOut）；
// DSL 引用的分组不存在为 group_not_found（*dsl.Error）；分组目标不存在返回 DEVICE_GROUP_NOT_FOUND。
func (uc *InternalTargetsUsecase) Resolve(ctx context.Context, in TargetsInput) (*TargetPage, error) {
	scope, err := uc.targetScope(ctx, in)
	if err != nil {
		return nil, err
	}
	release, err := uc.d.QueryLimiter.Acquire(ctx, in.TenantID, QueryOpTargets)
	if err != nil {
		return nil, err
	}
	defer release()
	var page *TargetPage
	err = uc.d.QueryTx.InSnapshot(ctx, in.TenantID, func(ctx context.Context) error {
		var err error
		page, err = uc.resolve(ctx, in, scope)
		return err
	})
	if err != nil {
		uc.countFilterRejection(err)
		if StatementTimedOut(ctx, err) {
			uc.d.Metrics.QueryTimedOut(QueryTimeoutTargets)
			return nil, ErrTimeout.WithCause(err)
		}
		return nil, err
	}
	return page, nil
}

// targetScope 在进入设备事务前完成强复核。部门树已变时，旧授权不能继续扫描。
func (uc *InternalTargetsUsecase) targetScope(ctx context.Context, in TargetsInput) (authz.ScopeFilter, error) {
	if in.IncludeConnectivity && (!in.RequireCurrentScope || in.Kind != TargetDeviceIDs) {
		return authz.ScopeFilter{}, InvalidField("include_connectivity", "请按设备 ID 批量强复核")
	}
	scope, err := in.Scope.Filter(in.TenantID)
	if err != nil {
		return authz.ScopeFilter{}, err
	}
	if !in.RequireCurrentScope || !scope.IncludeSubOrgs {
		return uc.d.Scope.Resolve(ctx, scope)
	}
	if in.ExpectedOrgTreeVersion <= 0 {
		return authz.ScopeFilter{}, InvalidField("expected_org_tree_version", "复核下级部门必须提供有效的组织树版本")
	}
	if len(scope.OrgIDs) == 0 {
		return authz.ScopeFilter{TenantID: scope.TenantID}, nil
	}
	ids, version, err := uc.d.Current.ExpandDepartments(ctx, scope.TenantID, scope.OrgIDs)
	if err != nil {
		return authz.ScopeFilter{}, fmt.Errorf("复核部门范围: %w", err)
	}
	if version != in.ExpectedOrgTreeVersion {
		return authz.ScopeFilter{}, ErrOrgTreeChanged
	}
	scope.OrgIDs, scope.IncludeSubOrgs = ids, false
	return scope, nil
}

// resolve 按目标种类读取一页（在查询池的事务内）。
func (uc *InternalTargetsUsecase) resolve(ctx context.Context, in TargetsInput, scope authz.ScopeFilter,
) (*TargetPage, error) {
	switch in.Kind {
	case TargetFilter:
		filter, err := ResolveDeviceFilter(ctx, uc.d.FilterRefs, in.TenantID, in.Filter)
		if err != nil {
			return nil, err
		}
		return uc.byKeyset(ctx, in, filter, scope)
	case TargetGroup:
		return uc.byGroup(ctx, in, scope)
	case TargetDeviceIDs:
		return uc.byIDs(ctx, in, scope)
	case TargetDeviceNames:
		return uc.byNames(ctx, in, scope)
	default:
		return nil, fmt.Errorf("device: 未知的设备集合目标种类 %d", in.Kind)
	}
}

// byKeyset 按 (created_at, id) 键集读取满足条件的设备（DSL 目标与动态分组）。
func (uc *InternalTargetsUsecase) byKeyset(ctx context.Context, in TargetsInput, filter *DeviceFilter,
	scope authz.ScopeFilter,
) (*TargetPage, error) {
	if in.Position.AfterMember != uuid.Nil || in.Position.Offset != 0 {
		return nil, errTargetPosition
	}
	rows, err := uc.d.Targets.ListTargets(ctx, in.TenantID, filter, scope, in.Position.After, in.PageSize+1)
	if err != nil {
		return nil, err
	}
	page := &TargetPage{Targets: rows}
	if len(rows) > int(in.PageSize) {
		page.Targets = rows[:in.PageSize]
		last := page.Targets[len(page.Targets)-1]
		page.Next = &TargetPosition{After: &DeviceCursor{CreatedAt: last.CreatedAt, ID: last.DeviceID}}
	}
	return page, nil
}

// byGroup 解析分组目标：动态分组按其保存的条件求值（同 DSL 目标），静态分组按成员表键集读取。
func (uc *InternalTargetsUsecase) byGroup(ctx context.Context, in TargetsInput, scope authz.ScopeFilter,
) (*TargetPage, error) {
	g, err := uc.d.Groups.GetGroup(ctx, in.TenantID, in.GroupID, LockNone)
	if err != nil {
		return nil, err
	}
	if g.Type == GroupTypeDynamic {
		expr, err := ParseGroupFilter(g.Filter)
		if err != nil || expr == nil {
			return nil, storedFilterInvalid(g.ID, err)
		}
		filter, err := ResolveDeviceFilter(ctx, uc.d.FilterRefs, in.TenantID, expr)
		if err != nil {
			return nil, err
		}
		return uc.byKeyset(ctx, in, filter, scope)
	}
	if in.Position.After != nil || in.Position.Offset != 0 {
		return nil, errTargetPosition
	}
	rows, err := uc.d.Targets.ListGroupMembers(ctx, in.TenantID, in.GroupID, scope, in.Position.AfterMember,
		in.PageSize+1)
	if err != nil {
		return nil, err
	}
	page := &TargetPage{Targets: rows}
	if len(rows) > int(in.PageSize) {
		page.Targets = rows[:in.PageSize]
		page.Next = &TargetPosition{AfterMember: page.Targets[len(page.Targets)-1].DeviceID}
	}
	return page, nil
}

// storedFilterInvalid 返回动态分组保存的条件无法解析时的内部错误（数据损坏）。原因只保留文本：保留 *dsl.Error 会被
// service 层映射为请求的 filter 不合法（INVALID_ARGUMENT），而请求本身没有错。
func storedFilterInvalid(id uuid.UUID, err error) error {
	cause := errors.New("条件为空")
	if err != nil {
		cause = errors.New(err.Error())
	}
	return errorx.Internal(errorx.ReasonInternal, "分组保存的条件无法解析").
		WithMetadata("device_group", DeviceGroupResourceName(id)).WithCause(cause)
}

// listWindow 返回列表目标本页的下标区间 [start, end)。
func listWindow(n int, pos TargetPosition, size int32) (int, int, error) {
	if pos.After != nil || pos.AfterMember != uuid.Nil || pos.Offset < 0 || pos.Offset > n {
		return 0, 0, errTargetPosition
	}
	return pos.Offset, min(pos.Offset+int(size), n), nil
}

// listPage 按列表顺序组装一页：found 中没有的条目计为剔除；end 之后还有条目时给出下一页位置。
func listPage[K comparable](keys []K, found map[K]DeviceTarget, end, n int) *TargetPage {
	page := &TargetPage{Targets: make([]DeviceTarget, 0, len(found))}
	for _, k := range keys {
		if t, ok := found[k]; ok {
			page.Targets = append(page.Targets, t)
		} else {
			page.Excluded++
		}
	}
	if end < n {
		page.Next = &TargetPosition{Offset: end}
	}
	return page
}

// byIDs 解析设备 ID 列表的本页条目。
func (uc *InternalTargetsUsecase) byIDs(ctx context.Context, in TargetsInput, scope authz.ScopeFilter,
) (*TargetPage, error) {
	start, end, err := listWindow(len(in.DeviceIDs), in.Position, in.PageSize)
	if err != nil {
		return nil, err
	}
	ids := in.DeviceIDs[start:end]
	read := uc.d.Targets.DevicesByIDs
	if in.IncludeConnectivity {
		read = uc.d.Targets.ConnectedTargets
	}
	found, err := read(ctx, in.TenantID, ids, scope)
	if err != nil {
		return nil, err
	}
	return listPage(ids, found, end, len(in.DeviceIDs)), nil
}

// byNames 解析设备名列表的本页条目：productKey 经本租户的产品状态行解析为产品 ID（与 DSL 的 product_key 一致），
// 没有产品状态行（产品不存在、属于他租户或其下从未有设备）时本页条目全部剔除。
func (uc *InternalTargetsUsecase) byNames(ctx context.Context, in TargetsInput, scope authz.ScopeFilter,
) (*TargetPage, error) {
	start, end, err := listWindow(len(in.DeviceNames), in.Position, in.PageSize)
	if err != nil {
		return nil, err
	}
	names := in.DeviceNames[start:end]
	products, err := uc.d.FilterRefs.ProductIDs(ctx, in.TenantID, []string{in.ProductKey})
	if err != nil {
		return nil, err
	}
	found := map[string]DeviceTarget{}
	if productID, ok := products[in.ProductKey]; ok {
		if found, err = uc.d.Targets.DevicesByNames(ctx, in.TenantID, productID, names, scope); err != nil {
			return nil, err
		}
	}
	return listPage(names, found, end, len(in.DeviceNames)), nil
}
