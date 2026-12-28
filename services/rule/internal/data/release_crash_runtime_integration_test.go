//go:build integration

package data

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type releaseScheduler struct {
	wf.Scheduler
	due map[string]wf.TimerProof
}

func (s *releaseScheduler) Timers(_ context.Context, waits []wf.Wake, cancel bool) ([]wf.TimerProof, error) {
	out := make([]wf.TimerProof, len(waits))
	for i := range waits {
		w := &waits[i]
		id := idgen.NewString()
		out[i] = wf.TimerProof{
			TenantID: w.TenantID, Kind: w.Kind, ID: w.ID, Generation: w.Generation,
			MID: id, FireID: id, FireAt: w.FireAt, PayloadDigest: sha256.Sum256(w.Payload),
			Digest: sha256.Sum256([]byte(id)), Status: "CREATED",
		}
		if cancel {
			out[i].Status = wf.Canceled
		} else {
			s.due[w.DeviceID] = out[i]
		}
	}
	return out, nil
}

func (r *releaseReplica) tick(t *testing.T, op string, want int) {
	t.Helper()
	n, err := r.runtime.TickTimers(t.Context(), r.Tenant, op, 10)
	require.NoError(t, err)
	require.Equal(t, want, n, op)
}

// 缺报的前两次 RAISE 已编号。只设置一次额度耗尽的前置条件，使第三个动作
// 通过正式决定事务进入待复核。后续接管、租约失效和编号都走业务实现。
func (r *releaseReplica) alarms(t *testing.T, first catalog.Release) wf.Action {
	t.Helper()
	ctx := t.Context()
	r.advance(t, first.EffectiveAt)
	require.NoError(t, r.cat.Refresh(ctx, r.Tenant))
	sched := &releaseScheduler{due: map[string]wf.TimerProof{}}
	r.runtime.Scheduler = sched
	r.tick(t, wf.Activate, 3)
	r.tick(t, wf.Register, 3)
	require.Len(t, sched.due, 3)
	r.advance(t, first.EffectiveAt.Add(5*time.Second))
	for _, dev := range []string{r.A, r.B} {
		p := sched.due[dev]
		require.True(t, p.FireAt.Equal(r.clock.Now()))
		require.NoError(t, r.runtime.ObserveTimer(ctx, p))
	}
	r.tick(t, wf.Settle, 2)
	r.advance(t, first.EffectiveAt.Add(6*time.Second))
	require.NoError(t, r.reader.InTx(ctx, r.Tenant, func(ctx context.Context) error {
		return changed(r.reader.DB.Conn(ctx).Exec(`UPDATE rule_guard SET tokens=0,accounted_at=?,updated_at=?
            WHERE tenant_id=? AND owner_id=? AND kind='RATE'`, r.clock.Now(), r.clock.Now(), r.Tenant, first.Version.RuleID))
	}))
	require.NoError(t, r.runtime.ObserveTimer(ctx, sched.due[r.C]))
	r.tick(t, wf.Settle, 1)
	r.clock.Advance(time.Second)
	claimed, err := r.storage.Claim(ctx, r.Tenant, "ACTION", 8)
	require.NoError(t, err)
	require.Len(t, claimed, 3)
	var review wf.Action
	for i := range claimed {
		a := &claimed[i]
		require.Equal(t, "RAISE", a.Intent.Signal)
		if a.Dispatch.DeviceID == r.C {
			require.Empty(t, a.Wire)
			require.Equal(t, wf.Waiting, a.View.Status)
			require.Equal(t, int64(1), a.ReviewRevision)
			review = *a
		} else {
			require.NotEmpty(t, a.Wire)
		}
	}
	require.NotEmpty(t, review.View.ID)
	return review
}

func (r *releaseReplica) point(device string, at time.Time) wf.Input {
	mid := idgen.NewString()
	return wf.Input{
		Consumer: "rule-eval", ObjectType: "DEVICE", Digest: sha256.Sum256([]byte(mid)),
		Envelope: re.Envelope{
			TenantID: r.Tenant, ProductID: r.Product, DeviceID: device, ObjectID: device, Source: re.Property,
			MID: mid, RootMID: mid, ReceiveTime: at, EventTime: at,
			Fields: map[string]re.Reading{"temperature": {
				Value: re.Value{Type: re.Double, Double: 5}, SampleTime: at, Unit: "℃", ModelVersion: 1,
				Proven: true, Eligible: true, Complete: true,
			}},
		},
	}
}

type releaseDecision struct {
	ID                         string
	Candidates, DecisionDigest []byte
}

func (r *releaseReplica) decision(t *testing.T, in wf.Input, want string) releaseDecision {
	t.Helper()
	var d releaseDecision
	require.NoError(t, r.reader.InTx(t.Context(), r.Tenant, func(ctx context.Context) error {
		return found(r.reader.DB.Conn(ctx).Raw(`SELECT id,candidates,decision_digest FROM rule_input
            WHERE tenant_id=? AND consumer=? AND input_mid=? AND received_at=?`,
			r.Tenant, in.Consumer, in.Envelope.MID, in.Envelope.ReceiveTime).Scan(&d))
	}))
	digest := sha256.Sum256(d.Candidates)
	require.Equal(t, digest[:], d.DecisionDigest)
	var rows []struct {
		BindingID, VersionID, ExecutionID string
		Revision                          int64
		Actions                           []string
	}
	require.NoError(t, decode(d.Candidates, &rows))
	require.Len(t, rows, 1)
	require.Equal(t, want, rows[0].VersionID)
	return d
}

func (r *releaseReplica) moveReview(t *testing.T, old wf.Action, at time.Time) {
	t.Helper()
	ctx := t.Context()
	previous, err := r.selectAt(ctx, r.C, at.Add(-time.Millisecond))
	require.NoError(t, err)
	next, err := r.selectAt(ctx, r.C, at)
	require.NoError(t, err)
	require.Equal(t, previous.StateEpoch, next.StateEpoch)
	// 即使先按真实接收时间重新选择、取得当前目录代，也不得越过活动策略头。
	_, err = r.storage.NumberSignal(ctx, old, previous, r.cat)
	require.ErrorIs(t, err, catalog.ErrConflict)
	claims, err := r.storage.Claim(ctx, r.Tenant, "ACTION", 8)
	require.NoError(t, err)
	var current wf.Action
	for i := range claims {
		if claims[i].View.ID == old.View.ID {
			current = claims[i]
		}
	}
	require.Equal(t, old.View.ID, current.View.ID)
	require.Equal(t, int64(2), current.ReviewRevision)
	require.Greater(t, current.Lease, old.Lease)
	require.Empty(t, current.Wire)
	issued, err := r.storage.NumberSignal(ctx, current, next, r.cat)
	require.NoError(t, err)
	var sig alarmv1.AlarmSignal
	require.NoError(t, proto.Unmarshal(issued.Wire, &sig))
	require.Equal(t, next.VersionID, sig.GetVersionId())
	require.Equal(t, int64(2), sig.GetPolicyRevision())
	require.Equal(t, int64(1), sig.GetSignalSeq())
	require.Equal(t, old.View.ID, sig.GetActionId())
	_, err = r.storage.NumberSignal(ctx, current, next, r.cat)
	require.Error(t, err)
}

func (r *releaseReplica) checkFences(t *testing.T) {
	t.Helper()
	q := catalog.Query{Actor: catalog.Actor{TenantID: r.Tenant, All: true}, RuleID: r.Policy, Limit: 10}
	rows, from, err := r.cat.Fences(t.Context(), q, 2)
	require.NoError(t, err)
	require.Equal(t, int64(1), from)
	require.Len(t, rows, 3)
	expected := map[string]int64{r.A: 2, r.B: 1, r.C: 0}
	for i := range rows {
		f := &rows[i]
		require.Contains(t, expected, f.ObjectID)
		require.Equal(t, expected[f.ObjectID], f.Sequence)
		require.Equal(t, f.ObjectID != r.B, f.Compatible)
		delete(expected, f.ObjectID)
	}
	require.Empty(t, expected)
}
