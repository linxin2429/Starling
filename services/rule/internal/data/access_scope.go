package data

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

func scopeUUID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil && id.String() == raw
}

func deviceMetadata(d *devicev1.RuleScopeDevice) catalog.Metadata {
	return catalog.Metadata{
		ProductID: d.GetProductId(), ProductKey: d.GetProductKey(), DeviceName: d.GetDeviceName(),
		DisplayName: d.GetDisplayName(), DepartmentID: d.GetDepartmentId(), Tags: maps.Clone(d.GetTags()),
		Disabled: d.GetDisabled(), Revision: d.GetRevision(),
	}
}

func groupMetadata(g *devicev1.RuleScopeGroup) catalog.Metadata {
	return catalog.Metadata{
		Dynamic: g.GetType() == devicev1.DeviceGroup_TYPE_DYNAMIC, Filter: g.GetFilter(), Revision: g.GetRevision(),
	}
}

func scopeMutation(seq int64, row *devicev1.RuleScopeRow) catalog.Mutation {
	m := catalog.Mutation{Seq: seq}
	switch {
	case row.GetDevice() != nil:
		d := row.GetDevice()
		m.Key = catalog.Key{Kind: "DEVICE", Parent: d.GetDeviceId(), ID: d.GetDeviceId()}
		m.Data = deviceMetadata(d)
	case row.GetGroup() != nil:
		g := row.GetGroup()
		m.Key = catalog.Key{Kind: "GROUP", Parent: g.GetGroupId(), ID: g.GetGroupId()}
		m.Data = groupMetadata(g)
	default:
		member := row.GetMember()
		m.Key = catalog.Key{Kind: "MEMBER", Parent: member.GetGroupId(), ID: member.GetDeviceId()}
	}
	return m
}

// Changes 先取连续增量。只有首次装载或设备目录明确报告缺口时才重建，旧成员段由投影事务全部关闭。
func (a *Access) Changes(ctx context.Context, m catalog.Mark) (catalog.Changes, error) {
	if !scopeUUID(m.TenantID) || m.ScopeSeq < 0 {
		return catalog.Changes{}, catalog.ErrIncomplete
	}
	ctx = serviceCall(ctx)
	if m.Ready {
		rows, seq, err := a.Scope.ScopeChanges(ctx, m.TenantID, m.ScopeSeq)
		if err == nil {
			return orderedChanges(rows, seq), nil
		}
		const gap = devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_RULE_SCOPE_GAP
		if !errorx.IsReasonOf(grpcx.FromError(err), gap) {
			return catalog.Changes{}, fmt.Errorf("读取设备目录增量: %w", err)
		}
	}
	s, err := a.Scope.ScopeSnapshot(ctx, m.TenantID)
	if err != nil {
		return catalog.Changes{}, fmt.Errorf("重建设备目录: %w", err)
	}
	if s.Seq < m.ScopeSeq {
		return catalog.Changes{}, catalog.ErrIncomplete
	}
	out := fullScope(s)
	out.Gap = m.Ready
	return out, nil
}

// 禁止合并相同键。生成新成员段需要保留同一批中所有移出与重入。
func orderedChanges(rows []*devicev1.RuleScopeChange, seq int64) catalog.Changes {
	out := catalog.Changes{Through: seq, Rows: make([]catalog.Mutation, len(rows))}
	for i, c := range rows {
		r := c.GetAfter()
		if r == nil {
			r = c.GetBefore()
		}
		out.Rows[i] = scopeMutation(c.GetScopeSeq(), r)
		out.Rows[i].Delete = c.GetAfter() == nil
	}
	return out
}

// 首次重建以追齐后的水位建立当前成员，静态成员始终排在两端对象之后。
func fullScope(s *deviceclient.RuleScope) catalog.Changes {
	out := catalog.Changes{Full: true, Through: s.Seq, Rows: make([]catalog.Mutation, 0, len(s.Devices)+len(s.Groups))}
	for _, id := range slices.Sorted(maps.Keys(s.Devices)) {
		out.Rows = append(out.Rows, catalog.Mutation{
			Key: catalog.Key{Kind: "DEVICE", Parent: id, ID: id}, Seq: s.Seq, Data: deviceMetadata(s.Devices[id]),
		})
	}
	for _, id := range slices.Sorted(maps.Keys(s.Groups)) {
		out.Rows = append(out.Rows, catalog.Mutation{
			Key: catalog.Key{Kind: "GROUP", Parent: id, ID: id}, Seq: s.Seq, Data: groupMetadata(s.Groups[id]),
		})
	}
	for _, id := range slices.Sorted(maps.Keys(s.Membership)) {
		for _, group := range slices.Sorted(maps.Keys(s.Membership[id])) {
			if s.Membership[id][group] {
				key := catalog.Key{Kind: "MEMBER", Parent: group, ID: id}
				out.Rows = append(out.Rows, catalog.Mutation{Key: key, Seq: s.Seq})
			}
		}
	}
	return out
}

// Verify 批量强读具体的来源和目标。跨批水位必须完全相同，返回的局部证明不能推进目录水位。
func (a *Access) Verify(ctx context.Context, tenant string, devices, groups []string) (catalog.Proof, error) {
	if !scopeUUID(tenant) || len(devices) == 0 || len(groups) > 32 {
		return catalog.Proof{}, catalog.ErrIncomplete
	}
	// 并发更新可能切开跨批读取。只能在同一许可时限内丢弃全部旧证明并重读，不能拼接。
	call, cancel := context.WithTimeout(serviceCall(ctx), time.Second)
	defer cancel()
	var minimum int64
	for range 2 {
		proof, shifted, err := a.readProof(call, tenant, devices, groups, minimum)
		if err != nil || shifted == 0 {
			return proof, err
		}
		minimum = shifted
	}
	return catalog.Proof{}, catalog.ErrIncomplete
}

func (a *Access) readProof(ctx context.Context, tenant string, devices, groups []string, minimum int64) (
	catalog.Proof, int64, error,
) {
	proof := catalog.Proof{
		Seq: -1, Active: make(map[string]catalog.Metadata, len(devices)),
		Groups: make(map[string]catalog.Metadata, len(groups)), Membership: make(map[string]map[string]bool),
	}
	for batch := range slices.Chunk(devices, 256) {
		resp, err := a.Scope.BatchScope(ctx, tenant, batch, groups, false)
		if err != nil {
			return catalog.Proof{}, 0, fmt.Errorf("批量复核设备和组: %w", err)
		}
		if resp.GetScopeSeq() < minimum || resp.GetScopeSeq() < proof.Seq {
			return catalog.Proof{}, 0, catalog.ErrIncomplete
		}
		if proof.Seq >= 0 && proof.Seq != resp.GetScopeSeq() {
			return catalog.Proof{}, resp.GetScopeSeq(), nil
		}
		proof.Seq = resp.GetScopeSeq()
		addBatch(&proof, resp)
	}
	return proof, 0, nil
}

func addBatch(p *catalog.Proof, b *devicev1.BatchGetRuleScopeResponse) {
	for _, g := range b.GetGroups() {
		if g.GetFound() {
			p.Groups[g.GetGroupId()] = groupMetadata(g)
		}
	}
	for i, d := range b.GetDevices() {
		if !d.GetFound() {
			continue
		}
		id := d.GetDeviceId()
		p.Active[id] = deviceMetadata(d)
		bits := b.GetMembership()[i]
		if bits == 0 {
			continue
		}
		p.Membership[id] = make(map[string]bool)
		for j, g := range b.GetGroups() {
			if bits&(1<<j) != 0 {
				p.Membership[id][g.GetGroupId()] = true
			}
		}
	}
}

// Visible 只返回在原主体当前范围内可读的显式设备。禁用设备仍可查看，派发另行强读在用状态。
func (a *Access) Visible(ctx context.Context, actor catalog.Actor, ids []string) ([]string, error) {
	scope, err := visibleScope(actor)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(ids))
	for batch := range slices.Chunk(ids, 1000) {
		req := &devicev1.ResolveDeviceTargetsRequest{
			TenantId: actor.TenantID, Scope: scope, PageSize: 1000,
			RequireCurrentScope: true, ExpectedOrgTreeVersion: actor.OrgTreeVersion,
			Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{
				DeviceIds: &devicev1.DeviceIdList{DeviceIds: batch},
			},
		}
		call, cancel := context.WithTimeout(serviceCall(ctx), 2*time.Second)
		res, err := a.Devices.ResolveDeviceTargets(call, req)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("复核设备可见范围: %w", err)
		}
		visible, err := visibleIDs(res, batch)
		if err != nil {
			return nil, err
		}
		out = append(out, visible...)
	}
	return out, nil
}

func scopeCreator(kind, id string) string {
	if !scopeUUID(id) {
		return ""
	}
	switch kind {
	case "USER":
		return "user:" + id
	case "APP":
		return "app:" + id
	default:
		return ""
	}
}

func visibleScope(a catalog.Actor) (*devicev1.TargetScope, error) {
	if !scopeUUID(a.TenantID) || a.OrgTreeVersion < 0 {
		return nil, catalog.ErrDenied
	}
	s := &devicev1.TargetScope{DataScope: iamv1.DataScope(a.Scope)}
	switch s.GetDataScope() {
	case iamv1.DataScope_DATA_SCOPE_ALL:
		if !a.All {
			return nil, catalog.ErrDenied
		}
	case iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW:
		if a.OrgTreeVersion == 0 {
			return nil, catalog.ErrDenied
		}
		s.DepartmentIds = slices.Clone(a.Departments)
	case iamv1.DataScope_DATA_SCOPE_DEPARTMENT, iamv1.DataScope_DATA_SCOPE_CUSTOM:
		s.DepartmentIds = slices.Clone(a.Departments)
	case iamv1.DataScope_DATA_SCOPE_SELF:
		if a.Creator == "" || a.Creator != scopeCreator(a.Type, a.ID) {
			return nil, catalog.ErrDenied
		}
		s.Creator = a.Creator
	default:
		return nil, catalog.ErrDenied
	}
	return s, nil
}

func visibleIDs(res *devicev1.ResolveDeviceTargetsResponse, ids []string) ([]string, error) {
	if res.GetNextPageToken() != "" || res.GetExcludedCount() < 0 ||
		len(res.GetTargets())+int(res.GetExcludedCount()) != len(ids) {
		return nil, catalog.ErrIncomplete
	}
	visible := make([]string, 0, len(res.GetTargets()))
	for _, target := range res.GetTargets() {
		// 服务按请求顺序排除不可见条目，不得返回额外对象或缺少 P3 证明的旧响应。
		i := slices.Index(ids, target.GetDeviceId())
		if i < 0 || !scopeUUID(target.GetDeviceId()) || target.Disabled == nil ||
			!target.GetCreateTime().IsValid() || !scopeUUID(target.GetProductId()) {
			return nil, catalog.ErrIncomplete
		}
		visible = append(visible, target.GetDeviceId())
		ids = ids[i+1:]
	}
	return visible, nil
}
