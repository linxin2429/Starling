package biz

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
)

type repairFake struct {
	Authority
	grants                                          []Grant
	proof                                           Evidence
	ledgerErr, grantErr, sourceErr                  error
	written                                         *RepairOrder
	replayed, invalid, skip, self, expired, missing bool
}

func (f *repairFake) Valid() bool       { return !f.invalid }
func (f *repairFake) CanDispatch() bool { return !f.invalid }
func (f *repairFake) Check(ctx context.Context, _ uuid.UUID, in []Grant) ([]Grant, error) {
	f.grants = in
	if !f.skip {
		TrackGrant(ctx, f)
	}
	for i := range in {
		in[i].Scope = principal.ScopeAll
		in[i].PrincipalEpoch, in[i].GrantEpoch, in[i].TenantEpoch = 1, 1, 1
	}
	if f.self {
		in[0].Scope = principal.ScopeSelf
	}
	if f.missing {
		return in[:1], nil
	}
	return in, f.grantErr
}

func (f *repairFake) Source(context.Context, uuid.UUID, *Intent) (Evidence, error) {
	return f.proof, f.sourceErr
}

func (f *repairFake) RepairRecorded(context.Context, *RepairOrder) (bool, error) {
	return f.replayed, f.ledgerErr
}

func (f *repairFake) RestoreIntake(_ context.Context, o *RepairOrder, apply bool,
	valid func() bool,
) (RepairResult, error) {
	f.invalid = f.expired
	if !valid() {
		return "", ErrDenied
	}
	if !apply {
		return RepairChecked, nil
	}
	f.written = o
	return RepairApplied, nil
}

func repairSetup(t *testing.T) (Repairer, *RepairOrder, *repairFake) {
	t.Helper()
	now := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC)
	o := &RepairOrder{
		TenantID: idgen.New(), RequestID: uuid.New(), IssueID: idgen.New(),
		Inspector: idgen.New(), Approver: idgen.New(), OriginalInternal: true,
		ApprovedAt: now, ExpiresAt: now.Add(15 * time.Minute), QuarantinedAt: now.Add(-time.Minute),
		Intent: Intent{MID: idgen.New(), Source: SourceAlarm, OccurredAt: now, ExpiresAt: now.Add(time.Hour)},
	}
	f := &repairFake{proof: Evidence{Authorized: true, Until: now.Add(time.Second), OriginalMID: o.Intent.MID.String()}}
	gate, err := (rollout.Config{Internal: o.TenantID.String(), External: o.TenantID.String()}).Compile("test")
	require.NoError(t, err)
	return Repairer{Ledger: f, Authority: f, Clock: clock.NewFake(now), Gate: gate}, o, f
}

func TestRepairerRechecksAuthorityAndNeverWidensRollout(t *testing.T) {
	r, o, f := repairSetup(t)
	result, err := r.Run(t.Context(), o, false)
	require.NoError(t, err)
	require.Equal(t, RepairChecked, result)
	require.Nil(t, f.written)
	require.Len(t, f.grants, 2)
	for _, grant := range f.grants {
		require.ElementsMatch(t, []string{
			"notify:notification:read", "notify:route:publish", "notify:route:use",
			"alarm:alarm:read", "alarm:security:read",
		}, grant.Permissions)
	}
	o.Intent.Source = SourceRule
	result, err = r.Run(t.Context(), o, true)
	require.NoError(t, err)
	require.Equal(t, RepairApplied, result)
	require.True(t, f.written.Intent.ExternalDenied)
	require.Contains(t, f.grants[0].Permissions, "rule:rule:read")
	o.OriginalExternal = true
	_, err = r.Run(t.Context(), o, true)
	require.NoError(t, err)
	require.False(t, f.written.Intent.ExternalDenied)
	r.Gate, err = (rollout.Config{Internal: o.TenantID.String()}).Compile("test")
	require.NoError(t, err)
	_, err = r.Run(t.Context(), o, true)
	require.NoError(t, err)
	require.True(t, f.written.Intent.ExternalDenied)
	f.replayed, f.sourceErr = true, ErrDenied
	result, err = r.Run(t.Context(), o, true)
	require.NoError(t, err)
	require.Equal(t, RepairRecorded, result)
}

func TestRepairerDenials(t *testing.T) {
	for _, mutate := range []func(*RepairOrder, *repairFake){
		func(o *RepairOrder, _ *repairFake) { o.OriginalInternal = false },
		func(o *RepairOrder, _ *repairFake) { o.TenantID = idgen.New() },
		func(o *RepairOrder, _ *repairFake) { o.Inspector = o.Approver },
		func(o *RepairOrder, _ *repairFake) { o.Intent.Source = "OTHER" },
		func(o *RepairOrder, _ *repairFake) { o.QuarantinedAt = o.ApprovedAt.Add(time.Second) },
		func(o *RepairOrder, _ *repairFake) { o.ExpiresAt = o.ExpiresAt.Add(time.Nanosecond) },
		func(o *RepairOrder, _ *repairFake) { o.ExpiresAt = o.ApprovedAt },
		func(o *RepairOrder, _ *repairFake) { o.Intent.ExpiresAt = o.ApprovedAt },
		func(_ *RepairOrder, f *repairFake) { f.grantErr = ErrDenied },
		func(_ *RepairOrder, f *repairFake) { f.sourceErr = ErrUnavailable },
		func(_ *RepairOrder, f *repairFake) { f.ledgerErr = ErrConflict },
		func(_ *RepairOrder, f *repairFake) { f.missing = true },
		func(_ *RepairOrder, f *repairFake) { f.expired = true },
		func(_ *RepairOrder, f *repairFake) { f.skip = true },
		func(_ *RepairOrder, f *repairFake) { f.self = true },
		func(_ *RepairOrder, f *repairFake) { f.proof.Authorized = false },
		func(_ *RepairOrder, f *repairFake) { f.proof.OriginalMID = idgen.NewString() },
		func(o *RepairOrder, f *repairFake) { f.proof.Until = o.ApprovedAt },
	} {
		r, o, f := repairSetup(t)
		mutate(o, f)
		_, err := r.Run(t.Context(), o, true)
		require.Error(t, err)
		require.Nil(t, f.written)
	}
}
