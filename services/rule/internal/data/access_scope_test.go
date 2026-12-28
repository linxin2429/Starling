package data

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

type accessScopeRPC struct {
	devicev1.InternalServiceClient
	t                          *testing.T
	tenant, product, id, group string
	seq                        int64
	snapshots                  int
	batchCalls                 int
	gap, shift                 bool
	unstable, regress          bool
	err                        error
	targets                    *devicev1.ResolveDeviceTargetsResponse
	request                    *devicev1.ResolveDeviceTargetsRequest
}

func scopeTokenContext(t *testing.T) context.Context {
	t.Helper()
	ctx := principal.WithToken(t.Context(), "caller")
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(grpcx.HeaderPrincipal, "caller"))
}

func checkAccessService(ctx context.Context, t *testing.T) {
	t.Helper()
	md, _ := metadata.FromOutgoingContext(ctx)
	assert.Empty(t, md.Get(grpcx.HeaderPrincipal))
	token, _ := principal.Token(ctx)
	assert.Empty(t, token)
}

func newAccessScope(t *testing.T) (*Access, *accessScopeRPC) {
	t.Helper()
	f := &accessScopeRPC{t: t, tenant: idgen.NewString(), product: idgen.NewString(), id: idgen.NewString(), group: idgen.NewString(), seq: 4}
	return &Access{Scope: deviceclient.NewScopeClient(f), Devices: f}, f
}

func (f *accessScopeRPC) device(id string) *devicev1.RuleScopeDevice {
	return &devicev1.RuleScopeDevice{
		DeviceId: id, Found: true, Revision: 1, ProductId: f.product, ProductKey: "testProd001", DeviceName: "device",
		Tags: map[string]string{"zone": "east"},
	}
}

func (f *accessScopeRPC) rows() []*devicev1.RuleScopeRow {
	return []*devicev1.RuleScopeRow{
		{Item: &devicev1.RuleScopeRow_Device{Device: f.device(f.id)}},
		{Item: &devicev1.RuleScopeRow_Group{Group: &devicev1.RuleScopeGroup{
			GroupId: f.group, Type: devicev1.DeviceGroup_TYPE_STATIC, Found: true, Revision: 1,
		}}},
		{Item: &devicev1.RuleScopeRow_Member{Member: &devicev1.RuleScopeMember{DeviceId: f.id, GroupId: f.group}}},
	}
}

func (f *accessScopeRPC) ListRuleScope(ctx context.Context, r *devicev1.ListRuleScopeRequest, _ ...grpc.CallOption) (
	*devicev1.ListRuleScopeResponse, error,
) {
	checkAccessService(ctx, f.t)
	f.snapshots++
	require.Equal(f.t, f.tenant, r.GetTenantId())
	rows := f.rows()
	idx := int(r.GetSection()) - 1
	p := &devicev1.ListRuleScopeResponse{BaseSeq: f.seq, Rows: rows[idx : idx+1]}
	if idx < 2 {
		p.NextSection = r.GetSection() + 1
		p.NextPageToken = p.GetNextSection().String()
	}
	return p, f.err
}

func (f *accessScopeRPC) ListRuleScopeChanges(ctx context.Context, r *devicev1.ListRuleScopeChangesRequest, _ ...grpc.CallOption) (
	*devicev1.ListRuleScopeChangesResponse, error,
) {
	checkAccessService(ctx, f.t)
	require.Equal(f.t, f.tenant, r.GetTenantId())
	if f.err != nil {
		return nil, f.err
	}
	page := &devicev1.ListRuleScopeChangesResponse{ThroughSeq: f.seq, HeadSeq: f.seq}
	if r.GetAfterSeq() == f.seq {
		return page, nil
	}
	if f.gap {
		return nil, errorx.FromReason(devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_RULE_SCOPE_GAP, "缺口")
	}
	rows := f.rows()
	at := func(n int64) *timestamppb.Timestamp { return timestamppb.New(time.Unix(n, 0)) }
	page.Changes = []*devicev1.RuleScopeChange{
		{ScopeSeq: 1, PartCount: 2, ChangedAt: at(1), After: rows[0]},
		{ScopeSeq: 1, PartCount: 2, Ordinal: 1, ChangedAt: at(1), After: rows[1]},
		{ScopeSeq: 2, PartCount: 1, ChangedAt: at(2), After: rows[2]},
		{ScopeSeq: 3, PartCount: 1, ChangedAt: at(3), Before: rows[2]},
		{ScopeSeq: 4, PartCount: 1, ChangedAt: at(4), After: rows[2]},
	}
	return page, nil
}

func (f *accessScopeRPC) BatchGetRuleScope(ctx context.Context, r *devicev1.BatchGetRuleScopeRequest, _ ...grpc.CallOption) (
	*devicev1.BatchGetRuleScopeResponse, error,
) {
	checkAccessService(ctx, f.t)
	f.batchCalls++
	require.Equal(f.t, f.tenant, r.GetTenantId())
	assert.False(f.t, r.GetIncludeConnectivity())
	out := &devicev1.BatchGetRuleScopeResponse{ScopeSeq: f.seq}
	switch {
	case f.batchCalls > 1 && f.shift:
		out.ScopeSeq++
	case f.unstable:
		out.ScopeSeq += int64(f.batchCalls)
	case f.regress:
		out.ScopeSeq -= int64(f.batchCalls)
	}
	for _, id := range r.GetGroupIds() {
		out.Groups = append(out.Groups, &devicev1.RuleScopeGroup{
			GroupId: id, Found: id == f.group, Type: devicev1.DeviceGroup_TYPE_STATIC, Revision: 1,
		})
	}
	for _, id := range r.GetDeviceIds() {
		d := f.device(id)
		var bits uint32
		if id == f.id {
			d.Found = false
		} else if len(out.Groups) > 0 {
			bits = 1
		}
		out.Devices = append(out.Devices, d)
		out.Membership = append(out.Membership, bits)
	}
	return out, f.err
}

func (f *accessScopeRPC) ResolveDeviceTargets(ctx context.Context, r *devicev1.ResolveDeviceTargetsRequest, _ ...grpc.CallOption) (
	*devicev1.ResolveDeviceTargetsResponse, error,
) {
	checkAccessService(ctx, f.t)
	f.request = r
	return f.targets, f.err
}

func TestAccessScopeChanges(t *testing.T) {
	t.Parallel()
	a, f := newAccessScope(t)
	ctx := scopeTokenContext(t)
	m := catalog.Mark{TenantID: f.tenant}
	initial, err := a.Changes(ctx, m)
	require.NoError(t, err)
	assert.True(t, initial.Full)
	require.Len(t, initial.Rows, 3)
	for i, key := range []catalog.Key{
		{Kind: "DEVICE", Parent: f.id, ID: f.id},
		{Kind: "GROUP", Parent: f.group, ID: f.group},
		{Kind: "MEMBER", Parent: f.group, ID: f.id},
	} {
		assert.Equal(t, key, initial.Rows[i].Key)
		assert.Equal(t, f.seq, initial.Rows[i].Seq)
	}
	m.Ready = true
	updates, err := a.Changes(ctx, m)
	require.NoError(t, err)
	assert.False(t, updates.Full)
	require.Len(t, updates.Rows, 5)
	assert.True(t, updates.Rows[3].Delete)
	assert.False(t, updates.Rows[4].Delete)
	assert.Equal(t, updates.Rows[3].Key, updates.Rows[4].Key)
	assert.Equal(t, f.seq, updates.Through)
	assert.Equal(t, 3, f.snapshots)
	f.gap = true
	rebuilt, err := a.Changes(ctx, m)
	require.NoError(t, err)
	require.False(t, initial.Gap)
	require.False(t, updates.Gap)
	initial.Gap = true
	require.Equal(t, initial, rebuilt)
	m.ScopeSeq = 5
	_, err = a.Changes(ctx, m)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	f.err = errors.New("设备服务不可用")
	_, err = a.Changes(ctx, m)
	require.ErrorIs(t, err, f.err)
	m.Ready = false
	_, err = a.Changes(ctx, m)
	require.ErrorIs(t, err, f.err)
	_, err = a.Changes(ctx, catalog.Mark{})
	require.ErrorIs(t, err, catalog.ErrIncomplete)
}

func TestAccessScopeVerify(t *testing.T) {
	t.Parallel()
	a, f := newAccessScope(t)
	ctx := scopeTokenContext(t)
	ids := make([]string, 1, 257)
	ids[0] = f.id
	for range 256 {
		ids = append(ids, idgen.NewString())
	}
	groups := []string{f.group, idgen.NewString()}
	proof, err := a.Verify(ctx, f.tenant, ids, groups)
	require.NoError(t, err)
	require.Equal(t, 2, f.batchCalls)
	assert.Equal(t, f.seq, proof.Seq)
	require.Len(t, proof.Active, 256)
	assert.NotContains(t, proof.Active, f.id)
	require.Len(t, proof.Groups, 1)
	assert.True(t, proof.Membership[ids[1]][f.group])
	assert.Equal(t, "east", proof.Active[ids[1]].Tags["zone"])
	f.batchCalls, f.shift = 0, true
	proof, err = a.Verify(ctx, f.tenant, ids, groups)
	require.NoError(t, err)
	assert.Equal(t, f.seq+1, proof.Seq)
	assert.Equal(t, 4, f.batchCalls)
	f.batchCalls, f.shift, f.unstable = 0, false, true
	_, err = a.Verify(ctx, f.tenant, ids, groups)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	assert.Equal(t, 4, f.batchCalls)
	f.batchCalls, f.unstable, f.regress = 0, false, true
	_, err = a.Verify(ctx, f.tenant, ids, groups)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	_, err = a.Verify(ctx, f.tenant, nil, nil)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	f.err = errors.New("无法复核")
	_, err = a.Verify(ctx, f.tenant, ids, nil)
	require.ErrorIs(t, err, f.err)
}

func TestAccessVisible(t *testing.T) {
	t.Parallel()
	a, f := newAccessScope(t)
	ctx := scopeTokenContext(t)
	actor := catalog.Actor{
		TenantID: f.tenant, ID: idgen.NewString(), Type: "USER", OrgTreeVersion: 8,
		Scope: int32(iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW), Departments: []string{idgen.NewString()},
	}
	target := &devicev1.DeviceTarget{DeviceId: f.id, ProductId: f.product, Disabled: new(true), CreateTime: timestamppb.New(time.Unix(1, 0))}
	ids := []string{f.id, idgen.NewString()}
	f.targets = &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{target}, ExcludedCount: 1}
	visible, err := a.Visible(ctx, actor, ids)
	require.NoError(t, err)
	assert.Equal(t, []string{f.id}, visible)
	require.True(t, f.request.GetRequireCurrentScope())
	assert.Equal(t, actor.OrgTreeVersion, f.request.GetExpectedOrgTreeVersion())
	assert.Equal(t, actor.Departments, f.request.GetScope().GetDepartmentIds())
	assert.Equal(t, ids, f.request.GetDeviceIds().GetDeviceIds())
	actor.OrgTreeVersion = 0
	_, err = a.Visible(ctx, actor, ids)
	require.ErrorIs(t, err, catalog.ErrDenied)
	actor.Scope = int32(iamv1.DataScope_DATA_SCOPE_SELF)
	_, err = a.Visible(ctx, actor, ids)
	require.ErrorIs(t, err, catalog.ErrDenied)
	actor.Creator = "user:" + actor.ID
	_, err = a.Visible(ctx, actor, ids)
	require.NoError(t, err)
	assert.Equal(t, actor.Creator, f.request.GetScope().GetCreator())
	actor.Type = "APP"
	_, err = a.Visible(ctx, actor, ids)
	require.ErrorIs(t, err, catalog.ErrDenied)
	actor.Creator = "app:" + actor.ID
	_, err = a.Visible(ctx, actor, ids)
	require.NoError(t, err)
	assert.Equal(t, actor.Creator, f.request.GetScope().GetCreator())
	target.Disabled = nil
	_, err = a.Visible(ctx, actor, ids)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	target.Disabled = new(false)
	f.targets.NextPageToken = "bad"
	_, err = a.Visible(ctx, actor, ids)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	f.err = errors.New("组织树已变")
	_, err = a.Visible(ctx, actor, ids)
	require.ErrorIs(t, err, f.err)
}
