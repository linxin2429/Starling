//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type historyTimeout struct {
	*Store
	attempts int
}

func (s *historyTimeout) Commit(ctx context.Context, b wf.Batch, c wf.Catalog, d wf.Destinations) (wf.CommitResult, error) {
	result, err := s.Store.Commit(ctx, b, c, d)
	s.attempts++
	if err == nil && s.attempts == 2 {
		return wf.CommitResult{}, context.DeadlineExceeded
	}
	return result, err
}

// 第二组提交成功但应答丢失。用新存储实例重投，不能重复进入已提交组或跨租户命中。
func historyFlow(t *testing.T, x *rig) {
	x.device()
	b := &x.cat.b
	b.PolicyID, b.PolicyRevision = "", 0
	d := definition(re.Node{ID: "done", Version: 1, Stop: &re.Stop{}})
	d.Trigger = re.Trigger{Kind: re.Property, Fields: []string{"temp"}, Historical: true}
	plan, ds := re.Compile(t.Context(), d, re.Schema{}, re.Capabilities{Historical: true})
	require.Empty(t, ds)
	params, ds := plan.Bind(nil, nil)
	require.Empty(t, ds)
	b.Plan, b.Definition, b.Parameters = plan, d, params
	in := x.point(3)
	in.Envelope.Backfill = true
	value := in.Envelope.Fields["temp"]
	value.Eligible = false
	in.Envelope.Fields["temp"] = value
	for i := 1; i < wf.MaxHistoryPoints; i++ {
		value.SampleTime = value.SampleTime.Add(-time.Millisecond)
		in.ExtraSamples = append(in.ExtraSamples, wf.Sample{Path: "temp", Reading: value})
	}
	in.Envelope.EventTime = value.SampleTime
	ctx := t.Context()
	first := &historyTimeout{Store: x.db}
	x.engine.Store = first
	_, err := x.engine.Process(ctx, in)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 2, first.attempts)
	next := &historyTimeout{Store: NewStore(x.db.Options), attempts: 2}
	x.engine.Store = next
	_, err = x.engine.Process(ctx, in)
	require.NoError(t, err)
	require.Equal(t, wf.MaxHistoryPoints, next.attempts, "本地续期应直接跳过前两组")
	in.Redelivered = true
	_, err = x.engine.Process(ctx, in)
	require.NoError(t, err)
	require.Equal(t, wf.MaxHistoryPoints, next.attempts)

	root, err := idgen.Parse(in.Envelope.MID)
	require.NoError(t, err)
	mids := []string{in.Envelope.MID, idgen.Derive(root, 500).String(), idgen.Derive(root, 999).String()}
	done, err := next.CommittedHistory(ctx, in, mids)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{mids[1]: true, mids[2]: true}, done)
	other := in
	other.Envelope.TenantID = uid()
	done, err = next.CommittedHistory(ctx, other, mids)
	require.NoError(t, err)
	require.Empty(t, done)
	in.Digest[0] ^= 1
	_, err = x.engine.Process(ctx, in)
	require.ErrorIs(t, err, corrupt())
}

func historySinkFlow(t *testing.T, x *rig) {
	x.device()
	x.engine.SetSink(&testDest{})
	b := &x.cat.b
	b.PolicyID, b.PolicyRevision = "", 0
	d := definition(re.Node{ID: "send", Version: 1, Action: &re.Action{Kind: re.Sink, Target: uid(), Revision: 1}})
	d.Trigger = re.Trigger{Kind: re.Property, Fields: []string{"temp"}, Historical: true}
	plan, ds := re.Compile(t.Context(), d, re.Schema{}, re.Capabilities{Historical: true})
	require.Empty(t, ds)
	params, ds := plan.Bind(nil, nil)
	require.Empty(t, ds)
	b.Plan, b.Definition, b.Parameters = plan, d, params
	in := x.point(4)
	in.Envelope.Backfill = true
	r := in.Envelope.Fields["temp"]
	r.Eligible = false
	in.Envelope.Fields["temp"] = r
	r.SampleTime = r.SampleTime.Add(-time.Second)
	in.ExtraSamples = []wf.Sample{{Path: "temp", Reading: r}}
	for attempt, retry := range []bool{false, false, true} {
		in.Redelivered = retry
		result, err := x.engine.Process(t.Context(), in)
		require.NoError(t, err)
		require.Equal(t, attempt > 0, result.Duplicate)
		var actions, paths int64
		require.NoError(t, x.db.transaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
			if err := tx.Table("rule_action").Where("tenant_id=?", x.tenant).Count(&actions).Error; err != nil {
				return err
			}
			return tx.Table("rule_path").Where("tenant_id=? AND root_mid=?", x.tenant, in.Envelope.MID).
				Distinct("input_mid").Count(&paths).Error
		}))
		require.EqualValues(t, 2, actions)
		require.EqualValues(t, 2, paths)
	}
}
