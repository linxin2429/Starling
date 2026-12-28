package catalog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// 告警变化触发的版本必须等待起始界限，其他触发来源不受影响。
func TestAlarmStartGate(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	def := stop(ruleengine.Alarm)
	def.Trigger.PolicyID, def.Trigger.States = idgen.NewString(), []string{"RAISED"}
	r, b := f.save(t, def, Selector{})
	task, err := f.Publish(ctx, f.plan(t, r, b))
	require.NoError(t, err)
	f.lines.unstarted = true
	p, err := f.Prepare(ctx, r.TenantID, task.ReleaseID)
	require.NoError(t, err)
	step, err := f.Apply(ctx, p, Checkpoint{})
	require.NoError(t, err)
	require.False(t, step.Done)
	require.Equal(t, f.now().Add(time.Second), step.RetryAt)
	require.Equal(t, "PREPARING", f.store.view.Releases[0].State)
	f.lines.unstarted = false
	release := f.advance(t, task.ReleaseID)
	require.Equal(t, "COMMITTED", release.State)

	f.lines.unstarted = true
	other, bind := f.save(t, stop(ruleengine.Manual), Selector{})
	task, err = f.Publish(ctx, f.plan(t, other, bind))
	require.NoError(t, err)
	require.Equal(t, "COMMITTED", f.advance(t, task.ReleaseID).State)
}
