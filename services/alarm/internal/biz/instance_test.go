package biz

import (
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func baseSignal() (Signal, Release, KeyState) {
	at := time.Date(2026, 12, 1, 1, 2, 3, 0, time.UTC)
	d := coldRoom()
	id := idgen.NewString
	s := Signal{
		TenantID: id(), PolicyID: id(), ActionID: id(), PolicyRevision: 1,
		BindingID: id(), VersionID: id(), ScopeRevision: 1, SegmentID: id(),
		Grant:  Grant{ID: id(), AuthorizerID: id(), TenantEpoch: 1, PrincipalEpoch: 1, GrantEpoch: 1, Permissions: d.Permissions()},
		Object: Object{ProductID: d.Spec.ProductID, DeviceID: id()}, Sequence: 1, Kind: Raise,
		Evidence: Evidence{Kind: Threshold, Identifier: "temp", Reason: "TEMP_HIGH"},
		Cause:    Cause{Mid: id(), RootMid: id(), CausationMid: id(), Hop: 1}, EventTime: at, ReceiveTime: at,
	}
	r := Release{
		ID: id(), ResourceID: s.PolicyID, TenantID: s.TenantID, Kind: Policy, Definition: d, Grant: s.Grant,
		Revision: 1, BindingID: s.BindingID, VersionID: s.VersionID, Status: Active, EffectiveAt: at,
	}
	k := KeyState{ID: id(), PolicyID: s.PolicyID, Object: s.Object, Tuple: []byte{0}}
	return s, r, k
}

func TestSignalIdentityAndHandover(t *testing.T) {
	s, r, _ := baseSignal()
	require.NoError(t, s.Envelope())
	raw, err := s.Validate(r)
	require.NoError(t, err)
	require.Equal(t, []byte{0}, raw)
	bad := s
	bad.Cause.Hop = 9
	require.ErrorIs(t, bad.Envelope(), ErrInvalid)
	bad = s
	bad.Grant.PrincipalEpoch++
	_, err = bad.Validate(r)
	require.ErrorIs(t, err, ErrSignal)
	bad = s
	bad.SegmentID = ""
	require.Error(t, bad.Envelope())
	bad = s
	bad.Grant.ID = ""
	require.Error(t, bad.Envelope())
	policy := Resource{Desired: 2, Active: 1, Status: Preparing}
	for _, test := range []struct {
		status   string
		seq, rev int64
		fence    *Fence
		want     Outcome
	}{
		{Preparing, 7, 1, nil, Buffered},
		{Preparing, 1, 2, nil, Buffered},
		{Handover, 7, 1, nil, Buffered},
		{Handover, 1, 2, nil, Buffered},
		{Handover, 7, 1, &Fence{Previous: 1, Next: 2, Compatible: true, Final: 7}, Applied},
		{Handover, 8, 1, &Fence{Previous: 1, Next: 2, Compatible: true, Final: 7}, 0},
		{Handover, 7, 1, &Fence{Previous: 1, Next: 2, Final: 7}, Skipped},
		{Handover, 7, 1, &Fence{Previous: 1, Next: 2, Compatible: true, Final: 7, Done: true}, Stale},
		{Disabled, 7, 1, nil, Skipped},
		{Failed, 7, 1, nil, Applied},
		{Failed, 1, 2, nil, Skipped},
		{Active, 7, 1, nil, Stale},
		{Active, 1, 2, nil, Applied},
		{Active, 1, 3, nil, 0},
	} {
		policy.Status = test.status
		if test.status == Active {
			policy.Active = 2
		}
		s.PolicyRevision, s.Sequence = test.rev, test.seq
		got, err := policy.Gate(s, test.fence)
		require.Equal(t, test.want, got)
		require.Equal(t, test.want == 0, err != nil)
	}
}

func TestSignalStates(t *testing.T) {
	s, r, k := baseSignal()
	now := s.ReceiveTime
	first, err := k.Accept(s, Incident{}, r.Definition, now)
	require.NoError(t, err)
	require.True(t, first.Control && first.Display)
	i := first.Incident
	require.Equal(t, i.ID, k.ActiveAlarmID)
	s.Sequence++
	again, err := k.Accept(s, i, r.Definition, now.Add(time.Second))
	require.NoError(t, err)
	require.Equal(t, int64(2), again.Incident.HitCount)
	require.Equal(t, i.Revision, again.Incident.Revision)
	require.Equal(t, i.DisplayRevision+1, again.Incident.DisplayRevision)
	require.False(t, again.Control)
	ack := Operation{AlarmID: i.ID, Actor: "user:" + idgen.NewString(), Expected: i.Revision, Kind: Accepted}
	c, err := again.Incident.Handle(ack, &k, Threshold, now)
	require.NoError(t, err)
	require.True(t, c.CancelTimer)
	require.Equal(t, now.Add(time.Second), c.Incident.AcknowledgedAt)
	_, err = c.Incident.Handle(ack, &k, Threshold, now)
	require.ErrorIs(t, err, ErrConflict)
	note := Operation{
		AlarmID: i.ID, Actor: ack.Actor, Expected: c.Incident.Revision, Kind: Noted, RecordID: idgen.NewString(),
		Cipher: []byte("encrypted"), KeyVersion: 2,
	}
	c, err = c.Incident.Handle(note, &k, Threshold, now)
	require.NoError(t, err)
	require.Equal(t, Handling, c.Incident.State)
	require.Equal(t, note.RecordID, c.Record.ID)
	require.True(t, c.Control)
	note.Expected = c.Incident.Revision
	c, err = c.Incident.Handle(note, &k, Threshold, now)
	require.NoError(t, err)
	require.False(t, c.Control)
	s.Kind = Clear
	s.Sequence++
	c, err = k.Accept(s, c.Incident, r.Definition, now)
	require.NoError(t, err)
	require.Equal(t, Cleared, c.Incident.State)
	require.Empty(t, k.ActiveAlarmID)
	dup, err := k.Accept(s, Incident{}, r.Definition, now)
	require.NoError(t, err)
	require.Equal(t, Skipped, dup.Result.Outcome)
	require.Equal(t, "NO_ACTIVE", dup.Result.Reason)
	closeOp := Operation{AlarmID: i.ID, Actor: ack.Actor, Expected: c.Incident.Revision, Kind: Concluded, Reason: "FIXED"}
	c, err = c.Incident.Handle(closeOp, &k, Threshold, now)
	require.NoError(t, err)
	require.Equal(t, Closed, c.Incident.State)
}

func TestManualClearLatch(t *testing.T) {
	for _, kind := range []Kind{Event, Scene, Offline, Threshold, Missing, Aggregate, Platform} {
		s, r, k := baseSignal()
		t0 := s.ReceiveTime
		opened, err := k.Accept(s, Incident{}, r.Definition, t0)
		require.NoError(t, err)
		op := Operation{AlarmID: opened.Incident.ID, Kind: Resolved, Reason: "MAINTENANCE", Expected: 1}
		c, err := opened.Incident.Handle(op, &k, kind, t0)
		require.NoError(t, err)
		require.Equal(t, "MANUAL", c.Incident.ClearMode)
		dup, err := c.Incident.Handle(op, &k, kind, t0)
		require.NoError(t, err)
		require.Empty(t, dup.Record.ID)
		c, err = k.Accept(s, Incident{}, r.Definition, t0)
		require.NoError(t, err)
		if kind == Event || kind == Scene {
			require.Equal(t, Applied, c.Result.Outcome)
			continue
		}
		require.Equal(t, Skipped, c.Result.Outcome)
		s.Kind = Clear
		_, err = k.Accept(s, Incident{}, r.Definition, t0)
		require.NoError(t, err)
		require.False(t, k.AwaitExit)
		s.Kind = Raise
		c, err = k.Accept(s, Incident{}, r.Definition, t0)
		require.NoError(t, err)
		require.NotEqual(t, opened.Incident.ID, c.Incident.ID)
	}
}

func TestTimerEvidence(t *testing.T) {
	s, r, k := baseSignal()
	c, err := k.Accept(s, Incident{}, r.Definition, s.ReceiveTime)
	require.NoError(t, err)
	i := c.Incident
	steps := []Escalation{{Offset: time.Minute}, {Offset: 2 * time.Minute}, {Offset: 3 * time.Minute}}
	intent := i.NextTimer(s.TenantID, steps)
	require.NotNil(t, intent)
	id := idgen.NewString()
	proof := Proof{
		TenantID: s.TenantID, Kind: EscalationTimer, Key: i.ID, Version: 1,
		FireAt: intent.FireAt, FireID: id, State: Fired, PayloadDigest: sha256.Sum256(nil),
	}
	state, err := intent.VerifyProof(proof, intent.FireAt)
	require.NoError(t, err)
	require.Equal(t, Verify, state)
	proof.Authoritative = true
	state, err = intent.VerifyProof(proof, intent.FireAt)
	require.NoError(t, err)
	require.Equal(t, Fired, state)
	proof.PayloadDigest = [32]byte{}
	state, err = intent.VerifyProof(proof, intent.FireAt)
	require.ErrorIs(t, err, ErrHistory)
	require.Equal(t, Review, state)
	proof.PayloadDigest = sha256.Sum256(nil)
	intent.FireID = id
	proof.Authoritative = false
	state, err = intent.VerifyProof(proof, intent.FireAt)
	require.NoError(t, err)
	require.Equal(t, Fired, state)
	advance, merged := i.Advance(*intent, steps, i.RaisedAt.Add(150*time.Second))
	require.Len(t, merged, 1)
	require.Equal(t, int32(2), advance.Incident.Stage)
	next := advance.Incident.NextTimer(s.TenantID, steps)
	require.Equal(t, int64(3), next.Version)
	dup, _ := advance.Incident.Advance(*intent, steps, i.RaisedAt.Add(time.Hour))
	require.Empty(t, dup.Record.ID)
}

func TestStormGroupingAndSuppression(t *testing.T) {
	s, r, k := baseSignal()
	d := r.Definition
	d.Route = Route{ID: idgen.NewString(), Revision: 2}
	d.NotifyClear = true
	d.Escalations = []Escalation{{Offset: 80 * time.Second, Route: d.Route}}
	c, err := k.Accept(s, Incident{}, d, s.ReceiveTime)
	require.NoError(t, err)
	i := c.Incident
	for _, test := range []struct {
		h    Holds
		want string
		wait bool
	}{
		{Holds{Blocked: true}, Disabled, false},
		{Holds{Denied: true}, Revoked, false},
		{Holds{Parent: true, Quiet: true}, Inhibited, true},
		{Holds{Quiet: true}, Silenced, true},
		{Holds{Uncertain: true}, UnknownParent, true},
		{Holds{}, Allowed, false},
	} {
		got, wait := test.h.Decision(i, 0)
		require.Equal(t, test.want, got)
		require.Equal(t, test.wait, wait)
	}
	plan, ok := i.Plan(s.TenantID, d, FirstStage, i.RaisedAt)
	require.True(t, ok)
	b := plan.BucketAt(Storm{Threshold: 20, Window: 20 * time.Second}, i.RaisedAt)
	require.Equal(t, int64(0), b.Due.Unix()%20)
	members := make([]Candidate, 1001)
	for index := range members {
		members[index] = plan
		members[index].ID = idgen.NewString()
		members[index].BucketID = b.ID
	}
	members[0].Cause.Hop = 6
	for _, tc := range []struct{ n, groups int }{{0, 0}, {19, 19}, {20, 1}, {21, 1}, {1001, 2}} {
		require.Len(t, b.Groups(members[:tc.n]), tc.groups)
	}
	group := b.Groups(members)[0]
	require.Len(t, group, 1000)
	group[1].Cause.Hop = 7
	n, err := FormNotification(group, b, b.Due)
	require.NoError(t, err)
	require.Equal(t, int32(8), n.Cause.Hop)
	require.Equal(t, int64(1000), n.Count)
	require.Equal(t, b.Due, n.OccurredAt)
	bad := slices.Clone(group)
	bad[0].TenantID = idgen.NewString()
	_, err = FormNotification(bad, b, b.Due)
	require.ErrorIs(t, err, ErrSignal)
}

func TestDeliveryCorrection(t *testing.T) {
	s, r, k := baseSignal()
	d := r.Definition
	d.Route = Route{ID: idgen.NewString(), Revision: 1}
	c, err := k.Accept(s, Incident{}, d, s.ReceiveTime)
	require.NoError(t, err)
	plan, ok := c.Incident.Plan(s.TenantID, d, 0, c.Incident.RaisedAt)
	require.True(t, ok)
	n, err := FormNotification([]Candidate{plan}, Bucket{}, s.ReceiveTime)
	require.NoError(t, err)
	n.Digest = make([]byte, 32)
	require.True(t, n.Authorizes(n.ActionID, n.Route.ID, 1, n.Digest, s.ReceiveTime))
	require.False(t, n.Authorizes(n.ActionID, n.Route.ID, 1, n.Digest, n.ExpiresAt))
	r1 := Receipt{
		NotificationID: n.ID, ActionID: n.ActionID, BusinessKey: n.BusinessKey, RouteID: n.Route.ID,
		RouteRevision: 1, Revision: 2, State: "UNKNOWN", Pending: 1, Digest: []byte{1},
		ReconcileUntil: s.ReceiveTime.Add(72 * time.Hour),
	}
	ok, err = n.AcceptReceipt(r1, s.ReceiveTime)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, n.NextCheck.IsZero())
	r1.Digest = []byte{2}
	_, err = n.AcceptReceipt(r1, s.ReceiveTime)
	require.ErrorIs(t, err, ErrSignal)
	r1.Revision = 1
	ok, err = n.AcceptReceipt(r1, s.ReceiveTime)
	require.NoError(t, err)
	require.False(t, ok)
	r1.Revision = 3
	r1.State = "DELIVERED"
	r1.Pending = 0
	ok, err = n.AcceptReceipt(r1, s.ReceiveTime.Add(71*time.Hour))
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, n.NextCheck.IsZero())
}
