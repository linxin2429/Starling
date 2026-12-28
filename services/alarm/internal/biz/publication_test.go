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

func TestTemplatePublication(t *testing.T) {
	f := testutil.New()
	ctx, e := f.Context(t), f.Engine
	base := f.Definition()
	base.Spec.DeviceIDs = nil
	base.Overridable = []string{"threshold", "clear_threshold"}
	template := f.Publish(t, f.Create(t, biz.Template, base))
	b := idgen.NewString()
	d := f.Definition()
	d.TemplateID, d.TemplateRevision = template.ID, template.Active
	d.Spec = biz.Spec{DeviceIDs: []string{f.Device, b}, Overrides: []biz.Override{{
		DeviceID: b, Parameters: &biz.Parameters{Threshold: new(6.0), ClearThreshold: new(4.0)},
	}}}
	draft := f.Create(t, biz.Policy, d)
	preview := f.Command(draft.ID, "policy", "preview")
	impact, err := e.Preview(ctx, preview)
	require.NoError(t, err)
	require.Equal(t, int64(2), impact.Objects)
	now := f.Clock.Now()
	sample := biz.Sample{DeviceID: f.Device, Identifier: "temperature", Value: 8.5, ReceiveTime: now, EventTime: now}
	run := f.Command(draft.ID, "policy", "test")
	_, err = e.Simulate(ctx, run, nil, now)
	require.ErrorIs(t, err, biz.ErrInvalid)
	result, err := e.Simulate(ctx, run, []biz.Sample{sample}, now.Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, []string{"CHECKED"}, result.Diagnostics)
	require.Empty(t, f.Memory.Signals)
	require.Empty(t, f.Managed)
	p := f.Publish(t, draft)
	for _, revision := range []int64{0, 1} {
		rows, err := e.Overrides(ctx, preview, revision)
		require.NoError(t, err)
		require.Equal(t, d.Spec.Overrides, rows)
	}
	display, err := e.ConfigList(ctx, preview, biz.Policy, listing.Query{})
	require.NoError(t, err)
	require.Equal(t, int64(1), display.Total)
	change := biz.Edit{Kind: biz.Policy, Expected: p.Revision, Update: func(d *biz.Definition) error {
		d.Spec.Overrides[0].Parameters.Threshold = new(7.0)
		return nil
	}}
	p, err = e.EditConfig(ctx, f.Command(p.ID, "policy", "updated"), change)
	require.NoError(t, err)
	_, err = e.EditConfig(ctx, f.Command(p.ID, "policy", "updated"), change)
	require.ErrorIs(t, err, biz.ErrConflict)
	impact, err = e.Preview(ctx, f.Command(p.ID, "policy", "preview"))
	require.NoError(t, err)
	require.Equal(t, int64(1), impact.Reset)
	require.Contains(t, impact.Diagnostics, "WAIT_RESET")
	p = f.Publish(t, p)
	require.Equal(t, int64(2), p.Active)
	_, err = e.Publish(ctx, f.Command(p.ID, "policy", "rollback"), biz.Publication{Kind: p.Kind, Expected: p.Revision, Rollback: 1})
	require.NoError(t, err)
	f.Drain(t)
	require.Equal(t, int64(3), f.Memory.Configs[p.ID].Active)
	rows, err := e.Overrides(ctx, preview, 3)
	require.NoError(t, err)
	require.Equal(t, d.Spec.Overrides, rows)
}

func TestHandoff(t *testing.T) {
	f, p := fixture(t)
	alarm := f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	f.FencesList = []biz.Fence{{
		Final: 2, Compatible: true, Object: biz.Object{ProductID: f.Product, DeviceID: f.Device},
	}}
	old := f.Signal(p, 2, biz.Raise)
	f.Signals[2] = biz.Recovery{Signal: old, RequestID: idgen.NewString()}
	p = f.Publish(t, p)
	f.Clock.Advance(2 * time.Second)
	f.Drain(t)
	p = f.Memory.Configs[p.ID]
	require.Equal(t, int64(2), p.Active)
	require.True(t, one(t, f.Memory.Fences).Done)
	require.Equal(t, int64(2), one(t, f.Memory.Instances).HitCount)
	cleared := f.Apply(t, f.Signal(p, 1, biz.Clear))
	require.Equal(t, alarm.AlarmID, cleared.AlarmID)
	i := one(t, f.Memory.Instances)
	require.Equal(t, int64(1), i.OpeningRevision)
	require.Equal(t, int64(2), i.LastSignalRevision)
}

func TestSyncFailures(t *testing.T) {
	f := testutil.New()
	ctx, e := f.Context(t), f.Engine
	p := f.Create(t, biz.Policy, f.Definition())
	req := biz.Publication{Kind: biz.Policy, Expected: p.Revision}
	_, err := e.Publish(ctx, f.Command(p.ID, "policy", "publish"), req)
	require.NoError(t, err)
	_, err = e.Publish(ctx, f.Command(p.ID, "policy", "publish"), req)
	require.ErrorIs(t, err, biz.ErrConflict)
	f.ManageError = biz.ErrUnavailable
	work, err := e.Claim(ctx)
	require.NoError(t, err)
	require.Len(t, work, 1)
	require.ErrorIs(t, e.Process(ctx, work[0]), biz.ErrUnavailable)
	f.ManageError = nil
	f.Clock.Advance(2 * time.Second)
	f.Revoked = true
	f.Drain(t)
	p = f.Memory.Configs[p.ID]
	require.Equal(t, biz.Failed, p.Status)
	require.Zero(t, p.Active)
	require.Empty(t, f.Managed)
	f.Revoked = false
	p = f.Publish(t, p)
	require.Equal(t, biz.Active, p.Status)
	remove := biz.Edit{Kind: p.Kind, Expected: p.Revision, Delete: true}
	_, err = e.EditConfig(ctx, f.Command(p.ID, "policy", "deleted"), remove)
	require.ErrorIs(t, err, biz.ErrInUse)
	req.Expected, req.Disable = p.Revision, true
	_, err = e.Publish(ctx, f.Command(p.ID, "policy", "disabled"), req)
	require.NoError(t, err)
	f.Drain(t)
	remove.Expected = f.Memory.Configs[p.ID].Revision
	f.Memory.ReferenceError = biz.ErrInUse
	_, err = e.EditConfig(ctx, f.Command(p.ID, "policy", "deleted"), remove)
	require.ErrorIs(t, err, biz.ErrInUse)
	require.Equal(t, 1, f.Memory.Usage["policies"])
	f.Memory.ReferenceError = nil
	deleted, err := e.EditConfig(ctx, f.Command(p.ID, "policy", "deleted"), remove)
	require.NoError(t, err)
	require.True(t, deleted.Deleted)
	require.Zero(t, f.Memory.Usage["policies"])
}

func TestLocalPolicies(t *testing.T) {
	f := testutil.New()
	ctx, e := f.Context(t), f.Engine
	now := f.Clock.Now()
	d := biz.Definition{DisplayName: "值班", Roster: biz.Roster{
		TimeZone: "UTC", AnchorDate: "2026-12-07", Weeks: 1, Fallback: []string{f.User.ID},
	}}
	r := f.Publish(t, f.Create(t, biz.OnCall, d))
	ids, revision, err := e.OnDuty(ctx, r.TenantID, r.ID, now)
	require.NoError(t, err)
	require.Equal(t, r.Active, revision)
	require.Equal(t, d.Roster.Fallback, ids)
	_, _, err = e.OnDuty(ctx, r.TenantID, r.ID, now.Add(time.Minute))
	require.ErrorIs(t, err, biz.ErrHistory)
	periods, err := e.PreviewSchedule(ctx, f.Command(r.ID, "roster", "preview"), now, now.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, periods, 1)
	d = f.Definition()
	d.Spec = biz.Spec{Kind: biz.Scene, DeviceIDs: []string{f.Device}, ProductID: f.Product, Signals: []biz.SignalKind{biz.Raise, biz.Clear}}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	require.Empty(t, f.Managed)
	spec, err := e.SceneTarget(ctx, p.TenantID, p.ID, p.Active)
	require.NoError(t, err)
	require.Equal(t, d.Spec.DeviceIDs, spec.DeviceIDs)
	_, err = e.SceneTarget(ctx, p.TenantID, p.ID, 9)
	require.ErrorIs(t, err, biz.ErrPolicyNotFound)
	silence := f.Create(t, biz.Silence, biz.Definition{
		DisplayName: "维护", Quiet: biz.Quiet{
			PolicyID: p.ID, DeviceIDs: []string{f.Device}, Levels: []int32{3},
			Start: now, End: now.Add(time.Hour), Reason: "例行检查",
		},
	})
	e.Gate = rollout.Gate{}
	edit := biz.Edit{Kind: biz.Silence, Expected: silence.Revision, Update: func(*biz.Definition) error { return nil }}
	_, err = e.EditConfig(ctx, f.Command(silence.ID, "silence", "update"), edit)
	require.ErrorIs(t, err, biz.ErrState)
	edit.Delete = true
	_, err = e.EditConfig(ctx, f.Command(silence.ID, "silence", "revoke"), edit)
	require.NoError(t, err)
}

// TestSealedHandoffRequiresKnownPrefix 完整清单漏键时，旧实例和已接管但尚无连续前缀的旧动作均须阻断。
func TestSealedHandoffRequiresKnownPrefix(t *testing.T) {
	f := testutil.New()
	d := f.Definition()
	d.Spec.DeviceIDs = nil
	q := f.Publish(t, f.Create(t, biz.Policy, d))
	original := f.Apply(t, f.Signal(q, 1, biz.Raise))
	f.Drain(t)
	c := f.Command(q.ID, "policy", "published")
	p, err := f.Engine.Publish(f.Context(t), c, biz.Publication{Kind: q.Kind, Expected: q.Revision})
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, f.Engine.Process(ctx, workOf(t, f, biz.Sync)))
	p.Active = p.Desired
	waiting := f.Signal(q, 1, biz.Raise)
	waiting.Object.DeviceID = idgen.NewString()
	require.Equal(t, biz.Buffered, f.Apply(t, waiting).Outcome)
	unseen := f.Signal(p, 1, biz.Raise)
	unseen.Object.DeviceID = idgen.NewString()
	require.Equal(t, biz.Buffered, f.Apply(t, unseen).Outcome)
	require.NoError(t, f.Engine.Process(ctx, workOf(t, f, biz.HandoffSync)))
	require.ErrorIs(t, f.Engine.Process(ctx, workOf(t, f, biz.HandoffSync)), biz.ErrHistory)
	require.Equal(t, biz.Buffered, f.Apply(t, f.Signal(p, 1, biz.Clear)).Outcome)
	require.Equal(t, biz.Firing, f.Memory.Instances[original.AlarmID].State)
	held := f.Signal(p, 1, biz.Clear)
	held.Object = waiting.Object
	require.Equal(t, biz.Buffered, f.Apply(t, held).Outcome)
	newKey := f.Signal(p, 1, biz.Raise)
	newKey.Object.DeviceID = idgen.NewString()
	opened := f.Apply(t, newKey)
	require.Equal(t, biz.Applied, opened.Outcome)
	fresh := f.Memory.Instances[opened.AlarmID]
	has, err := f.Memory.HasCursor(ctx, fresh.KeyID, q.Active)
	require.NoError(t, err)
	require.False(t, has)
	require.Equal(t, biz.Handover, f.Memory.Configs[q.ID].Status)
}
