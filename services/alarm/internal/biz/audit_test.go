package biz_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func testQuiet(f *testutil.Fixture, id string) biz.Definition {
	now := f.Clock.Now()
	return biz.Definition{DisplayName: "定时维护", Quiet: biz.Quiet{
		PolicyID: id, Start: now, End: now.Add(time.Hour), Reason: "检修",
	}}
}

func TestSecuritySilences(t *testing.T) {
	f := testutil.New()
	ctx, e := f.Context(t), f.Engine
	def := f.Definition()
	def.Escalations = []biz.Escalation{{Offset: time.Hour, Route: def.Route}}
	def.Spec = biz.Spec{Kind: biz.Platform, Platform: &biz.Security{Source: "iam", Kind: "AUTH_FAILURE", Scope: "IAM"}}
	policy := f.Publish(t, f.Create(t, biz.Policy, def))
	require.True(t, f.Releases[1].Definition.Route.Security)
	require.True(t, f.Releases[1].Definition.Escalations[0].Route.Security)
	q := testQuiet(f, policy.ID)
	create := biz.Edit{Kind: biz.Silence, Create: true, Update: func(v *biz.Definition) error { *v = q; return nil }}
	f.SecurityDenied = true
	_, err := e.EditConfig(ctx, f.Command("", "silence", "create"), create)
	require.ErrorIs(t, err, biz.ErrDenied)
	f.SecurityDenied = false
	q.Quiet.DeviceIDs = []string{f.Device}
	_, err = e.EditConfig(ctx, f.Command("", "silence", "create"), create)
	require.ErrorIs(t, err, biz.ErrPolicy)
	q.Quiet.DeviceIDs = nil
	security := f.Create(t, biz.Silence, q)
	clear(f.Managed)
	clear(f.Releases)
	ordinary := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	normal := f.Create(t, biz.Silence, testQuiet(f, ordinary.ID))
	c := f.Command(security.ID, "silence", "read")
	f.SecurityDenied = true
	_, err = e.GetConfig(ctx, c, biz.Silence)
	require.ErrorIs(t, err, biz.ErrDenied)
	list, err := e.ConfigList(ctx, c, biz.Silence, listing.Query{})
	require.NoError(t, err)
	require.Equal(t, int64(1), list.Total)
	require.Equal(t, normal.ID, list.Rows[0].ID)
	_, err = e.EditConfig(ctx, f.Command(security.ID, "silence", "revoke"),
		biz.Edit{Kind: biz.Silence, Expected: security.Revision, Delete: true})
	require.ErrorIs(t, err, biz.ErrDenied)
	move := func(current biz.Resource, target string) error {
		edit := biz.Edit{Kind: biz.Silence, Expected: current.Revision, Update: func(v *biz.Definition) error {
			v.Quiet.PolicyID = target
			return nil
		}}
		_, err := e.EditConfig(ctx, f.Command(current.ID, "silence", "update"), edit)
		return err
	}
	require.ErrorIs(t, move(security, ordinary.ID), biz.ErrDenied)
	require.ErrorIs(t, move(normal, policy.ID), biz.ErrDenied)
	f.SecurityDenied = false
	require.NoError(t, move(normal, policy.ID))
	patch := biz.Edit{Kind: biz.Silence, Expected: security.Revision, Update: func(d *biz.Definition) error {
		d.DisplayName = "维护"
		return nil
	}}
	command := f.Command(security.ID, "silence", "update")
	updated, err := e.EditConfig(ctx, command, patch)
	require.NoError(t, err)
	require.NoError(t, move(updated, ordinary.ID))
	f.SecurityDenied = true
	_, err = e.EditConfig(ctx, command, patch)
	require.ErrorIs(t, err, biz.ErrDenied)
	f.SecurityDenied = false
	q = testQuiet(f, ordinary.ID)
	q.Quiet.DeviceIDs = []string{idgen.NewString()}
	_, err = e.EditConfig(ctx, f.Command("", "silence", "create"), create)
	require.ErrorIs(t, err, biz.ErrPolicy)
	q.Quiet.DeviceIDs = []string{f.Device}
	f.Denied = true
	_, err = e.EditConfig(ctx, f.Command("", "silence", "create"), create)
	require.ErrorIs(t, err, biz.ErrPolicy)
}

func TestSecurityIncidents(t *testing.T) {
	sources := []biz.Security{
		{Kind: "AUTH_FAILURE", Scope: "IAM", Source: "iam"},
		{Kind: "AUTH_FAILURE", Scope: "MQTT", Source: "device"},
		{Kind: "CONNECTION_FLAP", Scope: "MQTT", Source: "device"},
		{Kind: "QUOTA_NEAR_LIMIT", Scope: "DEVICE_COUNT", Source: "device"},
		{Kind: "CERT_EXPIRING", Scope: "LEAF", Source: "pki"},
	}
	for _, source := range sources {
		t.Run(source.Kind+"_"+source.Scope, func(t *testing.T) {
			f := testutil.New()
			d := f.Definition()
			d.Spec = biz.Spec{Kind: biz.Platform, Platform: &source}
			p := f.Publish(t, f.Create(t, biz.Policy, d))
			s := f.Signal(p, 1, biz.Raise)
			source.SubjectID = idgen.NewString()
			s.Object = biz.Object{Platform: &source}
			s.ScopeRevision, s.SegmentID = 0, ""
			if source.Scope != "LEAF" {
				require.ErrorIs(t, s.Envelope(), biz.ErrInvalid)
				source.SubjectID = f.User.TenantID
			}
			alert := f.Apply(t, s)
			f.Drain(t)
			n := one(t, f.Memory.Notices)
			permit, err := f.Engine.CheckDispatch(t.Context(), authorization(n))
			require.NoError(t, err)
			require.True(t, permit.Allowed)
			require.Equal(t, n.Mid, permit.OriginalMid)
			require.Equal(t, p.ID, permit.MergeScope)
			require.Equal(t, "TRIGGER", permit.EventType)
			f.SecurityDenied = true
			_, err = f.Engine.Alarm(f.Context(t), f.Command(alert.AlarmID, "alarm", "read"))
			require.ErrorIs(t, err, biz.ErrDenied)
			permit, err = f.Engine.CheckDispatch(t.Context(), authorization(n))
			require.NoError(t, err)
			require.False(t, permit.Allowed)
			require.Empty(t, permit.MergeScope)
			f.SecurityDenied = false
			s.Sequence, s.Kind, s.ActionID = 2, biz.Clear, idgen.NewString()
			result := f.Apply(t, s)
			require.Equal(t, alert.AlarmID, result.AlarmID)
			f.Drain(t)
			require.Len(t, f.Memory.Notices, 2)
		})
	}
}

func TestReviewLongPreparation(t *testing.T) {
	f, p := fixture(t)
	f.Engine.Config.ManualAfter = time.Minute
	s := f.Signal(p, 2, biz.Raise)
	require.Equal(t, biz.Buffered, f.Apply(t, s).Outcome)
	p.Status = biz.Preparing
	f.Memory.Configs[p.ID] = p
	f.Clock.Advance(3 * time.Second)
	f.Drain(t)
	cursor := one(t, f.Memory.Cursors)
	require.False(t, f.Memory.Review[cursor.ID])
	f.Clock.Advance(time.Minute)
	f.Drain(t)
	require.True(t, f.Memory.Review[cursor.ID])
}

func TestSceneRollout(t *testing.T) {
	f := testutil.New()
	d := f.Definition()
	d.Spec = biz.Spec{Kind: biz.Scene, ProductID: f.Product, DeviceIDs: []string{f.Device}, Signals: []biz.SignalKind{biz.Raise}}
	d.Route, d.NotifyClear = biz.Route{}, false
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	s := f.Signal(p, 1, biz.Raise)
	s.Evidence.Kind = biz.Scene
	s.BindingID, s.VersionID = idgen.NewString(), idgen.NewString()
	s.SceneVersionID, s.ActionNode = s.VersionID, "alarm"
	s.Grant = biz.Grant{
		ID: idgen.NewString(), AuthorizerID: f.User.ID, TenantEpoch: 1, GrantEpoch: 1, PrincipalEpoch: 1,
		Permissions: []string{"rule:rule:publish"},
	}
	id := f.Apply(t, s).AlarmID
	f.Drain(t)
	require.NotEmpty(t, id)
	gate := f.Engine.Gate
	f.Denied = true
	f.Engine.Gate = rollout.Gate{}
	f.Clock.Advance(time.Minute)
	f.Drain(t)
	require.False(t, f.Memory.Instances[id].ReviewRequired)
	f.Engine.Gate = gate
	f.Clock.Advance(time.Minute)
	f.Drain(t)
	require.True(t, f.Memory.Instances[id].ReviewRequired)
}

func TestEscalationHeld(t *testing.T) {
	f := testutil.New()
	d := f.Definition()
	d.Escalations = []biz.Escalation{{Offset: 30 * time.Second, Route: d.Route}}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	f.Memory.Block = biz.Holds{Quiet: true}
	id := f.Apply(t, f.Signal(p, 1, biz.Raise)).AlarmID
	f.Drain(t)
	f.Clock.Advance(30 * time.Second)
	require.NoError(t, f.Engine.Fire(t.Context(), proof(f.Schedules[id])))
	f.Drain(t)
	require.Empty(t, f.Memory.Notices)
	var active, held int
	for i := range f.Memory.History {
		record := &f.Memory.History[i]
		switch record.Change {
		case biz.Escalated:
			active++
		case biz.EscalationHeld:
			held++
			require.Equal(t, biz.Silenced, record.Disposition)
			require.Equal(t, int32(1), record.Stage)
			require.NotZero(t, record.RecheckAt)
		}
	}
	require.Equal(t, 1, held)
	require.Zero(t, active)
	f.Memory.Block = biz.Holds{}
	f.Clock.Advance(30 * time.Second)
	f.Drain(t)
	n := one(t, f.Memory.Notices)
	require.Equal(t, int32(1), n.Stage)
	permit, err := f.Engine.CheckDispatch(t.Context(), authorization(n))
	require.NoError(t, err)
	require.Equal(t, "ESCALATE", permit.EventType)
	for i := range f.Memory.History {
		if f.Memory.History[i].Change == biz.Escalated {
			active++
		}
	}
	require.Equal(t, 1, active)
}

func TestUncertainAtBucketClose(t *testing.T) {
	f := testutil.New()
	d := f.Definition()
	d.Storm = &biz.Storm{Window: 60 * time.Second, Threshold: 2}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	id := f.Apply(t, f.Signal(p, 1, biz.Raise)).AlarmID
	f.Drain(t)
	f.Memory.Block = biz.Holds{Uncertain: true}
	f.Clock.Advance(time.Minute)
	closing := one(t, f.Schedules)
	require.NoError(t, f.Engine.Fire(t.Context(), proof(closing)))
	f.Drain(t)
	require.Equal(t, biz.UnknownParent, f.Memory.Instances[id].Disposition)
	require.Empty(t, f.Memory.Notices)
	c := one(t, f.Memory.Candidates)
	require.Equal(t, f.Clock.Now(), c.UncertainSince)
	require.Equal(t, f.Clock.Now().Add(30*time.Second), c.RecheckAt)
	f.Clock.Advance(29 * time.Second)
	f.Drain(t)
	require.Empty(t, f.Memory.Notices)
	f.Clock.Advance(time.Second)
	f.Drain(t)
	require.Equal(t, biz.Allowed, f.Memory.Instances[id].Disposition)
	require.Len(t, f.Memory.Buckets, 2)
	c = one(t, f.Memory.Candidates)
	next := f.Schedules[c.BucketID]
	f.Clock.Advance(30 * time.Second)
	require.NoError(t, f.Engine.Fire(t.Context(), proof(next)))
	f.Drain(t)
	require.Len(t, f.Memory.Notices, 1)
}

func TestSecurityTemplateBoundaries(t *testing.T) {
	f := testutil.New()
	security := biz.Security{Source: "iam", Kind: "AUTH_FAILURE", Scope: "IAM"}
	for _, mutate := range []func(*biz.Spec){
		func(s *biz.Spec) { s.Low = true },
		func(s *biz.Spec) { s.ClearEvent = "cleared" },
		func(s *biz.Spec) { s.Unit = "°C" },
		func(s *biz.Spec) { s.Parameters.Threshold = new(0.0) },
		func(s *biz.Spec) { s.Parameters.Lateness = new(time.Duration(0)) },
	} {
		d := f.Definition()
		d.Spec = biz.Spec{Kind: biz.Platform, Platform: &security}
		mutate(&d.Spec)
		_, err := d.Effective(nil)
		require.ErrorIs(t, err, biz.ErrPolicy)
	}
}

func TestUntrustedOriginalMid(t *testing.T) {
	f, p := fixture(t)
	f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	n := one(t, f.Memory.Notices)
	n.Mid = ""
	f.Memory.Notices[n.ID] = n
	permit, err := f.Engine.CheckDispatch(t.Context(), authorization(n))
	require.ErrorIs(t, err, biz.ErrHistory)
	require.False(t, permit.Allowed)
}
