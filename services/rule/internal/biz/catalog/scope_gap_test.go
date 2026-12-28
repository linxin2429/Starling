package catalog

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type gapAccess struct {
	Access
	err   error
	calls int
}

func (a *gapAccess) Changes(_ context.Context, m Mark) (Changes, error) {
	a.calls++
	return Changes{Through: m.ScopeSeq}, a.err
}

func TestScopeGapDisable(t *testing.T) {
	f := setup(t)
	f.devices()
	ctx := t.Context()
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	p := f.plan(t, r, b)
	task, err := f.Publish(ctx, p)
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	lost := &gapAccess{Access: f.access, err: errors.New("设备目录断开")}
	f.access = lost
	f.store.clk.Advance(time.Hour)
	p.Change, p.Operation = f.change(), "DISABLE"
	p.Expected = r.Revision
	task, err = f.Publish(ctx, p)
	require.NoError(t, err)
	prepared, err := f.Prepare(ctx, p.TenantID, task.ReleaseID)
	require.NoError(t, err)
	step, err := f.Apply(ctx, prepared, Checkpoint{})
	require.NoError(t, err)
	require.True(t, step.Done)
	require.False(t, f.store.view.Releases[0].Items[0].Enabled)
	platform := workflow.Selection{TenantID: p.TenantID, At: f.now(), Kind: ruleengine.Security}
	_, err = f.Select(ctx, platform)
	require.NoError(t, err)
	require.Zero(t, lost.calls)
	require.ErrorIs(t, f.Refresh(ctx, p.TenantID), lost.err)
	platform.DeviceID = "A"
	_, err = f.Select(ctx, platform)
	require.ErrorIs(t, err, lost.err)
	require.Equal(t, 2, lost.calls)
}

func TestScopeGapInvalidation(t *testing.T) {
	f := setup(t)
	f.devices()
	ctx := t.Context()
	tenant := f.store.actor.TenantID
	access := &gapAccess{Access: f.access}
	f.access = access
	_, err := f.loadTracked(ctx, tenant, true)
	require.NoError(t, err)
	require.Equal(t, 1, access.calls)
	// 失效通知不能被紧随其后的平台查询消费，使设备请求套用原凭证。
	f.Wake(tenant, 2)
	access.err = ErrIncomplete
	_, err = f.load(ctx, tenant, false, true)
	require.NoError(t, err)
	_, err = f.loadTracked(ctx, tenant, false)
	require.ErrorIs(t, err, access.err)
	require.Equal(t, 2, access.calls)
	access.err = nil
	_, err = f.load(ctx, tenant, true, true)
	require.NoError(t, err)
	require.Equal(t, 3, access.calls)
	_, err = f.loadTracked(ctx, tenant, true)
	require.NoError(t, err)
	require.Equal(t, 3, access.calls)
}

func TestScopeGapSnapshot(t *testing.T) {
	ctx := t.Context()
	s := Snapshot{}
	full := scopeFull(1)
	delta, err := buildProjection(ctx, s, full, scopeTime(1))
	require.NoError(t, err)
	require.False(t, delta.Gap)
	full.Gap = true
	_, err = buildProjection(ctx, s, full, scopeTime(1))
	require.ErrorIs(t, err, ErrIncomplete)
	s.Ready = true
	delta, err = buildProjection(ctx, s, full, scopeTime(2))
	require.NoError(t, err)
	require.True(t, delta.Gap)
	full.Full = false
	_, err = buildProjection(ctx, s, full, scopeTime(2))
	require.ErrorIs(t, err, ErrIncomplete)
}
