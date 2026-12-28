//go:build integration

package server

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestRuleScopeRPCs(t *testing.T) {
	e := newInternalEnv(t)
	f := e.newScopeFixture(t)
	tenant := f.tenant.String()
	ctx := serviceCtx(t, e.rule)
	const start = devicev1.RuleScopeSection_RULE_SCOPE_SECTION_DEVICE
	req := &devicev1.ListRuleScopeRequest{TenantId: tenant, Section: start, PageSize: 1}
	_, err := e.internal.ListRuleScope(serviceCtx(t, e.alarm), req)
	require.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err))
	rows := map[devicev1.RuleScopeSection]int{}
	for i := 0; ; i++ {
		require.Less(t, i, 10)
		p, err := e.internal.ListRuleScope(ctx, req)
		require.NoError(t, err)
		assert.EqualValues(t, 7, p.GetBaseSeq())
		require.Len(t, p.GetRows(), 1)
		rows[req.GetSection()]++
		if i == 0 {
			bad := proto.CloneOf(req)
			bad.PageToken = p.GetNextPageToken()
			bad.TenantId = idgen.New().String()
			_, err = e.internal.ListRuleScope(ctx, bad)
			require.Error(t, err)
			bad.TenantId = tenant
			bad.Section = devicev1.RuleScopeSection_RULE_SCOPE_SECTION_GROUP
			_, err = e.internal.ListRuleScope(ctx, bad)
			require.Error(t, err)
			// 扫描途中发生禁用。所有分段的 S 必须保持不变。
			_, err = e.devices.DisableDevice(f.admin, &devicev1.DisableDeviceRequest{Name: f.byName["dev-b"].GetName()})
			require.NoError(t, err)
		}
		if p.GetNextPageToken() == "" {
			break
		}
		req.Section, req.PageToken = p.GetNextSection(), p.GetNextPageToken()
	}
	assert.Equal(t, 4, rows[start])
	assert.Equal(t, 2, rows[devicev1.RuleScopeSection_RULE_SCOPE_SECTION_GROUP])
	assert.Equal(t, 2, rows[devicev1.RuleScopeSection_RULE_SCOPE_SECTION_MEMBER])
	checkScopeChanges(t, e, f)
	checkStrongScope(t, e, f)
}

func checkScopeChanges(t *testing.T, e *internalEnv, f *scopeFixture) {
	t.Helper()
	ctx := serviceCtx(t, e.rule)
	q := &devicev1.ListRuleScopeChangesRequest{TenantId: f.tenant.String(), AfterSeq: 5, PageSize: 1}
	var changes []*devicev1.RuleScopeChange
	for i := 0; ; i++ {
		require.Less(t, i, 5)
		p, err := e.internal.ListRuleScopeChanges(ctx, q)
		require.NoError(t, err)
		assert.EqualValues(t, 8, p.GetThroughSeq())
		changes = append(changes, p.GetChanges()...)
		if i == 0 {
			_, err = e.devices.EnableDevice(f.admin, &devicev1.EnableDeviceRequest{Name: f.byName["dev-b"].GetName()})
			require.NoError(t, err)
			bad := proto.CloneOf(q)
			bad.ThroughSeq = 9
			bad.PageToken = p.GetNextPageToken()
			_, err = e.internal.ListRuleScopeChanges(ctx, bad)
			require.Error(t, err)
		} else {
			assert.EqualValues(t, 9, p.GetHeadSeq())
		}
		if p.GetNextPageToken() == "" {
			break
		}
		q.ThroughSeq, q.PageToken = p.GetThroughSeq(), p.GetNextPageToken()
	}
	require.Len(t, changes, 4)
	assert.EqualValues(t, 6, changes[0].GetScopeSeq())
	assert.EqualValues(t, 2, changes[0].GetPartCount())
	assert.EqualValues(t, 1, changes[1].GetOrdinal())
	assert.NotNil(t, changes[1].GetAfter().GetMember())
	assert.NotEmpty(t, changes[2].GetAfter().GetGroup().GetFilter())
	assert.False(t, changes[3].GetBefore().GetDevice().GetDisabled())
	assert.True(t, changes[3].GetAfter().GetDevice().GetDisabled())
}

func checkStrongScope(t *testing.T, e *internalEnv, f *scopeFixture) {
	t.Helper()
	q := &devicev1.BatchGetRuleScopeRequest{
		TenantId: f.tenant.String(), IncludeConnectivity: true,
		DeviceIds: []string{deviceID(f.byName["dev-a1"]), deviceID(f.byName["dev-a"]), idgen.New().String()},
		GroupIds:  []string{idgen.New().String(), strings.TrimPrefix(f.static.GetName(), "deviceGroups/")},
	}
	b, err := e.internal.BatchGetRuleScope(serviceCtx(t, e.rule), q)
	require.NoError(t, err)
	assert.EqualValues(t, 9, b.GetScopeSeq())
	assert.Equal(t, []uint32{2, 0, 0}, b.GetMembership())
	assert.False(t, b.GetGroups()[0].GetFound())
	assert.NotNil(t, b.GetDevices()[0].GetConnectivity())
	assert.Equal(t, f.deptA.String(), b.GetDevices()[1].GetDepartmentId())
	assert.False(t, b.GetDevices()[2].GetFound())
	assert.Nil(t, b.GetDevices()[2].GetConnectivity())
	target := &devicev1.ResolveDeviceTargetsRequest{
		TenantId: q.GetTenantId(), Scope: f.snapshots()["org_and_below_a"],
		RequireCurrentScope: true, ExpectedOrgTreeVersion: 2, IncludeConnectivity: true,
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{DeviceIds: q.GetDeviceIds()}},
	}
	_, err = e.internal.ResolveDeviceTargets(serviceCtx(t, e.data), target)
	assert.Equal(t, "DEVICE_ORG_TREE_CHANGED", reasonOfErr(err))
	target.ExpectedOrgTreeVersion = 1
	_, err = e.internal.ResolveDeviceTargets(serviceCtx(t, e.rule), target)
	assert.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err))
	got, err := e.internal.ResolveDeviceTargets(serviceCtx(t, e.data), target)
	require.NoError(t, err)
	require.Len(t, got.GetTargets(), 2)
	for _, d := range got.GetTargets() {
		assert.NotNil(t, d.Disabled)
		assert.NotNil(t, d.GetCreateTime())
		assert.NotNil(t, d.GetConnectivity())
	}
}
