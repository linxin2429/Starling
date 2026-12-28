//go:build integration

package workflow

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type testChanges struct{ page wf.AlarmPage }

func (tc *testChanges) Page(context.Context, string, int64) (wf.AlarmPage, error) {
	return tc.page, nil
}

func (x *rig) alarm(seq int64, alarmID string) wf.Input {
	b := x.cat.b
	now := x.db.now()
	id := uid()
	return wf.Input{
		Consumer: "rule-alarm-apply", AlarmID: alarmID, AlarmSeq: seq, ObjectType: "DEVICE",
		Digest: sha256.Sum256([]byte(id)), Raw: []byte(id),
		Envelope: re.Envelope{
			TenantID: x.tenant, ProductID: b.ProductID, DeviceID: b.DeviceID, ObjectID: b.DeviceID, EventTime: now,
			ReceiveTime: now, Source: re.Alarm, PolicyID: b.PolicyID, State: "RAISED", MID: id, Revision: seq,
		},
	}
}

func alarmFlow(t *testing.T, x *rig) {
	x.device()
	d := definition(notify("notify"))
	d.Trigger = re.Trigger{Kind: re.Alarm, PolicyID: x.cat.b.PolicyID, States: []string{"RAISED"}}
	x.compile(t, d)
	ctx := t.Context()
	first, second := x.alarm(1, uid()), x.alarm(2, uid())
	first.Suppressed = true
	tc := &testChanges{page: wf.AlarmPage{Earliest: 1}}
	x.engine.Changes = tc
	ok, err := x.engine.TickAlarmCheck(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, x.engine.AcceptChange(ctx, second))
	require.NoError(t, x.engine.AcceptChange(ctx, second))
	conflict := second
	conflict.Digest[0] ^= 1
	require.Error(t, x.engine.AcceptChange(ctx, conflict))
	ok, err = x.engine.TickChange(ctx, x.tenant)
	require.NoError(t, err)
	require.False(t, ok)
	tc.page = wf.AlarmPage{Earliest: 1, Last: 2, Through: 2, Changes: []wf.Input{first, second}}
	ok, err = x.engine.TickAlarmCheck(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	for _, want := range []bool{true, true, false} {
		ok, err = x.engine.TickChange(ctx, x.tenant)
		require.NoError(t, err)
		require.Equal(t, want, ok)
	}
	runs, err := x.engine.ListExecutions(ctx, wf.Query{TenantID: x.tenant, All: true, Limit: 10})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, second.Envelope.MID, runs[0].InputMID)
	x.clk.Advance(2 * time.Second)
	tc.page = wf.AlarmPage{Earliest: 4, Last: 5, Through: 5}
	ok, err = x.engine.TickAlarmCheck(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, x.engine.AcceptChange(ctx, x.alarm(3, uid())))
	ok, err = x.engine.TickChange(ctx, x.tenant)
	require.NoError(t, err)
	require.False(t, ok)
}
