//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type repairFixture struct {
	api         *pg.Control
	writer      pg.Evidence
	q, other    coverage.Request
	request     inspection.PrefixRepair
	seeds       []inspection.Seed
	cut, oldCut time.Time
}

func newRepairFixture(t *testing.T, d *testutil.DB) *repairFixture {
	t.Helper()
	ctx := t.Context()
	j, _ := newJournal(t, d)
	api, writer, q := newCoverage(t, d, j)
	_, c, _ := newControl(t, d, q.TenantID)
	c.Evidence = api
	b, err := c.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	q.CreatedAt = b.CutAt.Add(-time.Hour)
	other := q
	other.DeviceID = idgen.New()
	seeds := make([]inspection.Seed, 0, 2)
	for _, r := range []*coverage.Request{&q, &other} {
		seeds = append(seeds, inspection.Seed{
			Target:    query.Target{ProductID: r.ProductID, DeviceID: r.DeviceID},
			CreatedAt: r.CreatedAt, Prefix: coverage.Prefix{
				Verified: true, CutAt: b.CutAt, Epoch: 7, Rank: 1,
				EffectiveAt: b.CutAt.Add(-time.Minute),
			},
		})
	}
	require.NoError(t, c.StageBaseline(ctx, b, seeds, true))
	request := inspection.PrefixRepair{
		TenantID: q.TenantID, SourceEpoch: j.Epoch, CheckpointID: idgen.New(),
		DeviceIDs: []uuid.UUID{q.DeviceID, other.DeviceID}, Quiesced: true,
	}
	_, err = c.CheckRepair(ctx, request)
	require.Error(t, err)
	now, cut := j.Clock.Now(), j.Clock.Now().Add(-5*time.Second)
	const add = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,
 state,lease_version,observed_at) VALUES(?,?,?,?,'{0,0}','uplink',1,?)`
	require.NoError(t, d.Writer.Conn(ctx).Exec(add, request.CheckpointID, j.Epoch, cut, make([]byte, 32), now).Error)
	const finish = `UPDATE ingest_checkpoint SET max_retry_seq=0,max_event_seq='{0,0}',
 events='{0,0}',retry_seq=0,state='ready',settled_at=? WHERE id=?`
	require.NoError(t, d.Writer.Conn(ctx).Exec(finish, now, request.CheckpointID).Error)
	for i := range seeds {
		seeds[i].Prefix.CutAt = cut
		seeds[i].Prefix.EffectiveAt = b.CutAt.Add(-time.Second)
	}
	return &repairFixture{c, writer, q, other, request, seeds, cut, b.CutAt}
}

func (f *repairFixture) incident(at time.Time) coverage.Incident {
	return coverage.Incident{
		TenantID: f.q.TenantID, ProductID: f.q.ProductID, DeviceID: f.q.DeviceID,
		IncidentID: idgen.New(), Sources: coverage.StatusGap, Cause: "retention", Start: at, End: at.Add(time.Millisecond),
	}
}

func (f *repairFixture) proof(t *testing.T, q coverage.Request) coverage.Prefix {
	t.Helper()
	v, err := f.api.Coverage(t.Context(), q)
	require.NoError(t, err)
	return v.Prefix
}

func (f *repairFixture) prepare(t *testing.T) inspection.RepairPoint {
	t.Helper()
	point, err := f.api.CheckRepair(t.Context(), f.request)
	require.NoError(t, err)
	require.True(t, f.cut.Equal(point.CutAt))
	return point
}

func testInspectionRepair(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	f := newRepairFixture(t, d)
	initial, other := f.proof(t, f.q), f.proof(t, f.other)
	require.True(t, initial.Valid())
	g := f.incident(f.oldCut.Add(-time.Second))
	require.NoError(t, f.writer.RecordGap(ctx, g))
	require.False(t, f.proof(t, f.q).Verified)
	require.Equal(t, other, f.proof(t, f.other))
	before := f.prepare(t)
	_, err := f.api.CommitRepair(ctx, f.request, before, f.seeds)
	require.Error(t, err)
	require.NoError(t, f.writer.AdvanceLoss(ctx, g.TenantID, g.IncidentID))
	require.False(t, f.proof(t, f.q).Verified)
	_, err = f.api.CommitRepair(ctx, f.request, before, f.seeds)
	require.Error(t, err)
	point := f.prepare(t)
	f.seeds[0].Prefix.Epoch--
	_, err = f.api.CommitRepair(ctx, f.request, point, f.seeds)
	require.Error(t, err)
	f.seeds[0].Prefix.Epoch++
	n, err := f.api.CommitRepair(ctx, f.request, point, f.seeds)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.False(t, f.proof(t, f.q).Verified)
	f.q.Start = f.cut
	now := f.proof(t, f.q)
	require.True(t, now.Valid())
	require.True(t, now.CutAt.Equal(f.cut))
	require.True(t, now.EffectiveAt.Equal(initial.EffectiveAt))
	require.Equal(t, other, f.proof(t, f.other))
	n, err = f.api.CommitRepair(ctx, f.request, f.prepare(t), f.seeds)
	require.NoError(t, err)
	require.Zero(t, n)
	require.NoError(t, f.writer.RecordGap(ctx, f.incident(f.cut)))
	_, err = f.api.Coverage(ctx, f.q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	require.Equal(t, other, f.proof(t, f.other))
}

func testInspectionRepairRace(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	f := newRepairFixture(t, d)
	point := f.prepare(t)
	require.NoError(t, f.writer.Observe(ctx, f.request.SourceEpoch, []coverage.Observation{{
		TenantID: f.q.TenantID, ProductID: f.q.ProductID, DeviceID: f.q.DeviceID,
		Epoch: 9, At: f.oldCut.Add(-time.Minute), State: "offline",
	}}))
	_, err := f.api.CommitRepair(ctx, f.request, point, f.seeds)
	require.Error(t, err)
	require.EqualValues(t, 9, f.proof(t, f.q).Epoch)
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_progress SET tail_seq=1 WHERE stream='UPLINK_0'").Error)
	_, err = f.api.CheckRepair(ctx, f.request)
	require.Error(t, err)
	f.api.Clock.(*clock.Fake).Advance(16 * time.Minute)
	_, err = f.api.CheckRepair(ctx, f.request)
	require.Error(t, err)
}

// 已补写的更高代次先落在前缀上，真实事件位和三段截点随后闭合，重投不刷新有效期。
func testInspectionLateStatus(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	f := newRepairFixture(t, d)
	g := f.incident(f.oldCut.Add(-time.Second))
	g.Stream, g.Sequence, g.Cause = "EVENTS_0", 1, "write"
	require.NoError(t, f.writer.RecordGap(ctx, g))
	require.False(t, f.proof(t, f.q).Verified)
	observation := coverage.Observation{
		TenantID: f.q.TenantID, ProductID: f.q.ProductID, DeviceID: f.q.DeviceID,
		At: g.Start, Epoch: 8, State: "offline",
	}
	require.NoError(t, f.writer.Observe(ctx, f.request.SourceEpoch, []coverage.Observation{observation}))
	require.False(t, f.proof(t, f.q).Verified)
	w := d.Writer.Conn(ctx)
	require.NoError(t, w.Exec("UPDATE ingest_progress SET contiguous_seq=1,tail_seq=1 WHERE stream='EVENTS_0'").Error)
	const checkpoint = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,
 state,lease_version,observed_at) VALUES (?,?,clock_timestamp(),?,'{0,0}','uplink',1,clock_timestamp())`
	id := idgen.New()
	require.NoError(t, w.Exec(checkpoint, id, f.request.SourceEpoch, make([]byte, 32)).Error)
	const done = `UPDATE ingest_checkpoint SET max_retry_seq=0,retry_seq=0,max_event_seq='{0,0}',
 events='{1,0}',state='ready',settled_at=clock_timestamp() WHERE id=?`
	require.NoError(t, w.Exec(done, id).Error)
	for range 2 {
		require.NoError(t, f.writer.Recover(ctx, f.q.TenantID))
		require.NoError(t, f.writer.RecordGap(ctx, g))
		p := f.proof(t, f.q)
		require.True(t, p.Valid())
		require.EqualValues(t, 8, p.Epoch)
		require.EqualValues(t, 3, p.Rank)
		require.True(t, p.EffectiveAt.Equal(g.Start))
	}
	// 缺设备身份时保守地阻断整个产品，同一事故重投不得重新缩窄。
	g = f.incident(f.oldCut.Add(-2 * time.Second))
	require.NoError(t, f.writer.RecordGap(ctx, g))
	idOnly := g
	g.DeviceID = uuid.Nil
	require.NoError(t, f.writer.RecordGap(ctx, g))
	require.NoError(t, f.writer.RecordGap(ctx, idOnly))
	require.False(t, f.proof(t, f.other).Verified)
}

// 已确认的旧代区间到新静止点为止。缺少确认版本时不允许把旧损失解释为已核清。
func testInspectionPreviousEpoch(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	api, _, q := newCoverage(t, d, j)
	_, ctl, _ := newControl(t, d, q.TenantID)
	ctl.Evidence = api
	q.CreatedAt = b.CapturedAt.Add(-3 * time.Hour)
	block := coverage.Incident{
		TenantID: q.TenantID, IncidentID: idgen.New(), Sources: coverage.StatusGap,
		Start: b.CapturedAt.Add(-time.Hour), End: b.CapturedAt, Cause: "epoch",
	}
	require.NoError(t, api.RecordGap(ctx, block))
	require.NoError(t, api.AdvanceLoss(ctx, q.TenantID, block.IncidentID))
	_, err := ctl.ClaimBaseline(ctx, q.TenantID)
	require.Error(t, err)
	mark := func(verified bool) {
		t.Helper()
		const update = `UPDATE coverage_gap g SET watermarks=jsonb_build_object('epoch',?::uuid),
 status_loss_revision=CASE WHEN ? THEN (SELECT revision FROM data_coverage c
 WHERE c.tenant_id=g.tenant_id AND c.source='status' AND c.product_id IS NULL AND c.property_path IS NULL) END
 WHERE tenant_id=? AND incident_id=?`
		require.NoError(t, api.DB.InTx(db.WithTenant(ctx, q.TenantID.String()), func(work context.Context) error {
			return api.DB.Conn(work).Exec(update, idgen.New(), verified, q.TenantID, block.IncidentID).Error
		}))
	}
	mark(false)
	_, err = ctl.ClaimBaseline(ctx, q.TenantID)
	require.Error(t, err)
	mark(true)
	batch, err := ctl.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	seed := inspection.Seed{
		Target: query.Target{DeviceID: q.DeviceID, ProductID: q.ProductID}, CreatedAt: q.CreatedAt,
		Prefix: coverage.Prefix{Verified: true, CutAt: batch.CutAt},
	}
	require.NoError(t, ctl.StageBaseline(ctx, batch, []inspection.Seed{seed}, true))
	v, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.True(t, v.Prefix.Valid())
	require.True(t, v.Prefix.CutAt.Equal(b.CapturedAt))
	// 单独还原了前缀但无法核实永久损失的审批记录时，已有批次也不能继续使用。
	require.NoError(t, api.DB.InTx(db.WithTenant(ctx, q.TenantID.String()), func(work context.Context) error {
		const clearProof = "UPDATE coverage_gap SET verified_at=NULL WHERE tenant_id=? AND incident_id=?"
		return api.DB.Conn(work).Exec(clearProof, q.TenantID, block.IncidentID).Error
	}))
	v, err = api.Coverage(ctx, q)
	require.NoError(t, err)
	require.False(t, v.Prefix.Verified)
}
