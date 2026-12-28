package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

type scopeFixture struct {
	biz.SecurityRepo
	clk     *clock.Fake
	wm      biz.ScopeWatermark
	rows    []biz.ScopeRow
	changes []biz.ScopeChange
	batch   biz.ScopeBatch
	err     error
}

func (f *scopeFixture) Watermark(context.Context, uuid.UUID) (biz.ScopeWatermark, error) {
	return f.wm, f.err
}

func (f *scopeFixture) Rows(context.Context, uuid.UUID, biz.ScopeSection, biz.ScopePosition, int) ([]biz.ScopeRow, error) {
	return f.rows, nil
}

func (f *scopeFixture) Changes(context.Context, uuid.UUID, biz.ChangeQuery) ([]biz.ScopeChange, error) {
	return f.changes, nil
}

func (f *scopeFixture) Batch(context.Context, uuid.UUID, biz.ScopeSelection) (*biz.ScopeBatch, error) {
	return &f.batch, nil
}

func (f *scopeFixture) AcceptWindow(context.Context, biz.SecurityWindow) (bool, error) {
	return true, f.err
}

func newScopeFixture(t *testing.T) (*InternalService, *scopeFixture) {
	t.Helper()
	f := &scopeFixture{clk: clock.NewFake(convNow), wm: biz.ScopeWatermark{HeadSeq: 2}}
	svc := newInternalSvcEnv(t).svc
	svc.rules = RuleDeps{
		Clock:    f.clk,
		Scope:    biz.NewRuleScopeUsecase(directTx{}, f, noLimit{}),
		Security: biz.NewSecurityUsecase(biz.SecurityDeps{Tx: directTx{}, Clock: f.clk, Repo: f}),
	}
	return svc, f
}

func scopeCaller(t *testing.T, name string) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeService, ID: name})
}

func TestScopeCursor(t *testing.T) {
	t.Parallel()
	svc, f := newScopeFixture(t)
	ctx := scopeCaller(t, "rule")
	row := biz.ScopeRow{Device: &biz.ScopeDevice{ID: convID, Revision: 1, OrgID: convOrg}}
	f.rows = []biz.ScopeRow{row, row}
	req := &devicev1.ListRuleScopeRequest{
		TenantId: convTenant.String(), Section: devicev1.RuleScopeSection(biz.ScopeDevices), PageSize: 1,
	}
	first, err := svc.ListRuleScope(ctx, req)
	require.NoError(t, err)
	require.Len(t, first.GetRows(), 1)
	assert.Equal(t, convOrg.String(), first.GetRows()[0].GetDevice().GetDepartmentId())
	token := first.GetNextPageToken()
	hash := scopeHash(convTenant, biz.ScopeDevices)
	decoded, err := svc.decodeScope(token, hash)
	require.NoError(t, err)
	assert.Equal(t, convID, decoded.Position.ID)
	assert.EqualValues(t, 2, decoded.Position.BaseSeq)
	for _, h := range []string{scopeHash(convOrg, biz.ScopeDevices), scopeHash(convTenant, biz.ScopeGroups), changeHash(convTenant, 0, 2)} {
		_, err = svc.decodeScope(token, h)
		require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	}
	req.PageToken = token + "!"
	_, err = svc.ListRuleScope(ctx, req)
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	req.PageToken = token
	f.clk.Advance(15*time.Minute - time.Nanosecond)
	f.wm.HeadSeq = 5
	second, err := svc.ListRuleScope(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, first.GetBaseSeq(), second.GetBaseSeq())
	req.PageToken = second.GetNextPageToken()
	f.clk.Advance(time.Nanosecond)
	_, err = svc.ListRuleScope(ctx, req)
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	future, err := svc.encodeScope(scopeToken{Issued: f.clk.Now().Add(time.Second)}, hash)
	require.NoError(t, err)
	_, err = svc.decodeScope(future, hash)
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
}

func TestScopeChangesHighWater(t *testing.T) {
	t.Parallel()
	svc, f := newScopeFixture(t)
	ctx := scopeCaller(t, "rule")
	req := &devicev1.ListRuleScopeChangesRequest{TenantId: convTenant.String(), ThroughSeq: 2, PageSize: 1}
	a := biz.ScopeChange{Seq: 1, PartCount: 1, ChangedAt: convNow}
	b := biz.ScopeChange{Seq: 2, PartCount: 1, ChangedAt: convNow.Add(time.Microsecond)}
	f.changes = []biz.ScopeChange{a}
	f.wm.HeadSeq = 4
	first, err := svc.ListRuleScopeChanges(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, first.GetNextPageToken())
	req.PageToken = first.GetNextPageToken()
	req.ThroughSeq = 3
	_, err = svc.ListRuleScopeChanges(ctx, req)
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	req.ThroughSeq = 2
	f.changes = []biz.ScopeChange{b}
	f.wm.HeadSeq = 3
	_, err = svc.ListRuleScopeChanges(ctx, req)
	require.ErrorIs(t, err, biz.ErrRuleScopeGap)
	f.wm.HeadSeq = 5
	last, err := svc.ListRuleScopeChanges(ctx, req)
	require.NoError(t, err)
	assert.Empty(t, last.GetNextPageToken())
	f.wm.FloorSeq = 1
	_, err = svc.ListRuleScopeChanges(ctx, req)
	require.ErrorIs(t, err, biz.ErrRuleScopeGap)
}

func TestScopeEncodingBudget(t *testing.T) {
	t.Parallel()
	svc, f := newScopeFixture(t)
	ctx := scopeCaller(t, "rule")
	row := biz.ScopeRow{Device: &biz.ScopeDevice{
		ID: convID, Revision: 1, DisplayName: strings.Repeat("a", scopePageBudget/2),
	}}
	f.rows = []biz.ScopeRow{row, row}
	req := &devicev1.ListRuleScopeRequest{TenantId: convTenant.String(), Section: devicev1.RuleScopeSection(biz.ScopeDevices)}
	page, err := svc.ListRuleScope(ctx, req)
	require.NoError(t, err)
	require.Len(t, page.GetRows(), 1)
	require.NotEmpty(t, page.GetNextPageToken())
	assert.LessOrEqual(t, proto.Size(page), 3<<20)
	a := biz.ScopeChange{Seq: 1, PartCount: 1, ChangedAt: convNow, ScopeDelta: biz.ScopeDelta{After: &row}}
	b := biz.ScopeChange{Seq: 2, PartCount: 1, ChangedAt: convNow.Add(time.Microsecond), ScopeDelta: biz.ScopeDelta{Before: &row}}
	f.changes = []biz.ScopeChange{a, b}
	creq := &devicev1.ListRuleScopeChangesRequest{TenantId: convTenant.String()}
	changes, err := svc.ListRuleScopeChanges(ctx, creq)
	require.NoError(t, err)
	require.Len(t, changes.GetChanges(), 1)
	assert.NotEmpty(t, changes.GetNextPageToken())
	row.Device.DisplayName = strings.Repeat("a", 3<<20)
	_, err = svc.ListRuleScope(ctx, req)
	require.ErrorIs(t, err, biz.ErrRuleScopeGap)
	_, err = svc.ListRuleScopeChanges(ctx, creq)
	require.ErrorIs(t, err, biz.ErrRuleScopeGap)
	f.batch.Devices = []biz.ScopeDevice{*row.Device}
	_, err = svc.BatchGetRuleScope(ctx, &devicev1.BatchGetRuleScopeRequest{
		TenantId: convTenant.String(), DeviceIds: []string{convID.String()},
	})
	require.ErrorIs(t, err, biz.ErrRuleScopeGap)
}

func TestScopeRejectsInvalidCalls(t *testing.T) {
	t.Parallel()
	svc, f := newScopeFixture(t)
	ctx := scopeCaller(t, "rule")
	_, err := svc.ListRuleScope(t.Context(), nil)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	_, err = svc.ListRuleScopeChanges(ctx, &devicev1.ListRuleScopeChangesRequest{TenantId: uuid.Nil.String()})
	require.Error(t, err)
	for _, section := range []biz.ScopeSection{0, biz.ScopeMembers, 4} {
		_, err = svc.ListRuleScope(ctx, &devicev1.ListRuleScopeRequest{
			TenantId: convTenant.String(), Section: devicev1.RuleScopeSection(section),
		})
		require.Error(t, err)
	}
	for _, req := range []*devicev1.BatchGetRuleScopeRequest{
		{},
		{TenantId: convTenant.String()},
		{TenantId: convTenant.String(), DeviceIds: []string{"invalid"}},
		{TenantId: convTenant.String(), DeviceIds: []string{convID.String()}, GroupIds: []string{"invalid"}},
		{TenantId: convTenant.String(), DeviceIds: []string{convID.String(), strings.ToUpper(convID.String())}},
	} {
		_, err = svc.BatchGetRuleScope(ctx, req)
		require.Error(t, err)
	}
	f.err = errors.New("主库不可用")
	_, err = svc.BatchGetRuleScope(ctx, &devicev1.BatchGetRuleScopeRequest{
		TenantId: convTenant.String(), DeviceIds: []string{convID.String()},
	})
	require.ErrorIs(t, err, f.err)
	var pos biz.ScopePosition
	setScopeKey(&pos, &biz.ScopeRow{Group: &biz.ScopeGroup{ID: convOrg}})
	assert.Equal(t, convOrg, pos.ID)
	setScopeKey(&pos, &biz.ScopeRow{Member: &biz.ScopeMember{GroupID: convOrg, DeviceID: convID}})
	assert.Equal(t, convID, pos.DeviceID)
	assert.Nil(t, scopeRow(&biz.ScopeRow{}))
}

func TestSecurityReportValidation(t *testing.T) {
	t.Parallel()
	svc, f := newScopeFixture(t)
	ctx := scopeCaller(t, "connector")
	end := convNow.Truncate(time.Minute)
	req := &devicev1.ReportSecurityWindowRequest{
		TenantId: convTenant.String(), BootId: idgen.NewString(), RequestId: uuid.NewString(),
		WindowStart: timestamppb.New(end.Add(-time.Minute)), WindowEnd: timestamppb.New(end),
	}
	_, err := svc.ReportSecurityWindow(scopeCaller(t, "rule"), req)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	for _, edit := range []func(*devicev1.ReportSecurityWindowRequest){
		func(r *devicev1.ReportSecurityWindowRequest) { r.BootId = "bad" },
		func(r *devicev1.ReportSecurityWindowRequest) { r.RequestId = "bad" },
		func(r *devicev1.ReportSecurityWindowRequest) { r.RequestId = idgen.NewString() },
		func(r *devicev1.ReportSecurityWindowRequest) { r.WindowEnd = nil },
		func(r *devicev1.ReportSecurityWindowRequest) { r.AuthFailures = -1 },
	} {
		bad := proto.CloneOf(req)
		edit(bad)
		_, err = svc.ReportSecurityWindow(ctx, bad)
		require.Error(t, err)
	}
	f.err = errors.New("事务回滚")
	_, err = svc.ReportSecurityWindow(ctx, req)
	require.ErrorIs(t, err, f.err)
	f.err = nil
	resp, err := svc.ReportSecurityWindow(ctx, req)
	require.NoError(t, err)
	assert.True(t, resp.GetDuplicate())
}
