//go:build integration

package server

import (
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// 即使拿到了合法双签的清单，也必须把原位、目标位与身份摘要再对照受控重放凭据。
func (r *recoveryRig) rejectChangedWitness(t *testing.T, raw []byte) {
	t.Helper()
	var req coverage.RecoveryRequest
	require.NoError(t, json.Unmarshal(raw, &req))
	req.Witness.MID = idgen.New()
	changed, err := json.Marshal(req)
	require.NoError(t, err)
	require.ErrorIs(t, r.job.Apply(t.Context(), changed, r.approve(t, changed)), coverage.ErrEvidence)
	req.Witness.Target++
	changed, err = json.Marshal(req)
	require.NoError(t, err)
	require.ErrorIs(t, r.job.Apply(t.Context(), changed, r.approve(t, changed)), coverage.ErrEvidence)
}

func (r *recoveryRig) testIsolation(t *testing.T) {
	r.round(t)
	ctx, epoch := t.Context(), r.j.Epoch
	for _, pool := range []*db.DB{r.d.App, r.d.Writer} {
		job := *r.job
		job.DB = pool
		_, err := job.Inspect(ctx, coverage.Seal, epoch, nil)
		require.ErrorContains(t, err, "主库迁移账号")
	}
	_, err := r.job.Inspect(ctx, coverage.Seal, idgen.New(), nil)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	_, err = r.job.InspectModel(ctx, epoch, nil)
	require.ErrorIs(t, err, coverage.ErrEvidence)
	_, err = r.job.Inspect(ctx, coverage.Repair, epoch, nil)
	require.ErrorIs(t, err, coverage.ErrEvidence)
	w := &coverage.ReplayWitness{RequirePlan: true}
	_, err = r.job.Inspect(ctx, coverage.Repair, epoch, w)
	require.ErrorIs(t, err, coverage.ErrEvidence)
	_, err = r.job.Inspect(ctx, coverage.Seal, epoch, w)
	require.ErrorIs(t, err, coverage.ErrEvidence)
	offline := *r.job
	offline.Inspector = nil
	_, err = offline.Inspect(ctx, coverage.Timeline, epoch, nil)
	require.ErrorIs(t, err, coverage.ErrEvidence)
	_, err = offline.Inspect(ctx, coverage.Seal, epoch, nil)
	require.NoError(t, err)
	r.rejectInFlight(t)
}

func (r *recoveryRig) rejectInFlight(t *testing.T) {
	t.Helper()
	ctx, i := t.Context(), r.job.Inspector
	for _, seq := range []int64{0, 1} {
		_, err := i.Recovery(ctx, coverage.Repair, &coverage.ReplayWitness{RequirePlan: true, Uplink: seq}, false)
		require.Error(t, err, "原计划缺失或序号非法")
	}
	raw, err := r.job.Inspect(ctx, coverage.Timeline, r.j.Epoch, nil)
	require.NoError(t, err)
	approval := r.approve(t, raw)
	_, err = i.Conn.JetStream().Publish(ctx, mq.UplinkSimSubject(0), []byte("in-flight"))
	require.NoError(t, err)
	require.ErrorIs(t, r.job.Apply(ctx, raw, approval), coverage.ErrEvidence, "存在实际待投的消息")
	_, err = r.job.Inspect(ctx, coverage.Activate, r.j.Epoch, nil)
	require.ErrorIs(t, err, coverage.ErrIdentity, "新来源必须完全静止且为空")
}
