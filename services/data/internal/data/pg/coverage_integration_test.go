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
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func newCoverage(t *testing.T, d *testutil.DB, j *pg.Journal) (pg.Evidence, pg.Evidence, coverage.Request) {
	t.Helper()
	now := j.Clock.Now()
	q := coverage.Request{
		TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New(), Source: coverage.Status,
		Start: now.Add(-time.Minute), End: now.Add(-time.Second), CreatedAt: now.Add(-30 * time.Minute),
	}
	catalog := route.Catalog{"d30": {Name: "iot_d30", KeepDays: 30}}
	store := pg.Routes{DB: d.Writer}
	_, err := store.Apply(t.Context(), route.State{TenantID: q.TenantID, Tier: "d30", Version: 1}, catalog, now, time.Minute)
	require.NoError(t, err)
	api := pg.Evidence{DB: d.App, Clock: j.Clock, Catalog: catalog}
	writer := pg.Evidence{DB: d.Writer, Clock: j.Clock, Catalog: catalog}
	_, err = api.Coverage(t.Context(), q)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.NoError(t, d.Writer.Conn(t.Context()).Exec("UPDATE ingest_health SET blocked=false,checked_at=?", now).Error)
	return api, writer, q
}

func testCoverage(t *testing.T, d *testutil.DB) {
	j, _ := newJournal(t, d)
	api, writer, q := newCoverage(t, d, j)
	t.Run("prefix", func(t *testing.T) { testPrefix(t, api, writer, q) })
	t.Run("model", func(t *testing.T) { testSemanticPath(t, api, writer, q) })
	t.Run("pin", func(t *testing.T) { testPin(t, api, j, q.TenantID) })
	t.Run("gaps", func(t *testing.T) { testGaps(t, api, writer, q) })
}

func testPrefix(t *testing.T, api, writer pg.Evidence, q coverage.Request) {
	ctx := t.Context()
	before, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.True(t, before.Prefix.Verified)
	require.True(t, before.Prefix.CutAt.Equal(q.CreatedAt))
	next := coverage.Prefix{Verified: true, CutAt: q.Start, Epoch: 12, Rank: 1, EffectiveAt: q.Start.Add(-11 * time.Second)}
	require.NoError(t, api.SavePrefix(ctx, q, before, next))
	stale, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	obs := func(epoch int64, state string, offset int) coverage.Observation {
		return coverage.Observation{
			TenantID: q.TenantID, ProductID: q.ProductID, DeviceID: q.DeviceID,
			At: q.Start.Add(time.Duration(offset) * time.Second), Epoch: epoch, State: state,
		}
	}
	rows := []coverage.Observation{obs(11, "offline", -1), obs(12, "online", -15), obs(13, "online", 0)}
	require.NoError(t, writer.Observe(ctx, before.Epoch, rows))
	require.Error(t, api.SavePrefix(ctx, q, stale, next))
	v, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.Equal(t, int64(12), v.Prefix.Epoch)
	require.True(t, v.Prefix.EffectiveAt.Equal(q.Start.Add(-15*time.Second)))
	require.NoError(t, writer.Observe(ctx, before.Epoch, []coverage.Observation{obs(12, "sleep", -2)}))
	v, err = api.Coverage(ctx, q)
	require.NoError(t, err)
	require.Equal(t, int64(2), v.Prefix.Rank)
	require.True(t, v.Prefix.EffectiveAt.Equal(q.Start.Add(-2*time.Second)))
	require.Error(t, writer.Observe(ctx, before.Epoch, []coverage.Observation{obs(0, "sleep", -2)}))
	q.DeviceID, q.CreatedAt = idgen.New(), time.Time{}
	v, err = api.Coverage(ctx, q)
	require.NoError(t, err)
	require.False(t, v.Prefix.Verified)
}

func testSemanticPath(t *testing.T, api, writer pg.Evidence, q coverage.Request) {
	ctx := t.Context()
	key := schema.Key{TenantID: q.TenantID, ProductID: q.ProductID}
	q.Source, q.Path, q.ModelVersion = coverage.Mirror, "p", 1
	_, err := api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	dir := schema.Directory{"p": {ID: "p", Columns: []schema.Field{{Name: "c_p", Unit: "m", Type: tsl.TypeInt}}}}
	require.NoError(t, writer.RegisterModel(ctx, key, 1, dir))
	require.NoError(t, api.RegisterModel(ctx, key, 2, dir))
	v, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.Equal(t, int64(2), v.ModelVersion)
	require.Equal(t, int64(1), dir["p"].CompatibleSince)
	dir["p"].Columns[0].Unit = "kg"
	require.NoError(t, writer.RegisterModel(ctx, key, 3, dir))
	require.True(t, dir["p"].Frozen)
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	require.ErrorIs(t, writer.RegisterModel(ctx, key, 1, dir), biz.ErrCoverageIncomplete)
}

func testPin(t *testing.T, api pg.Evidence, j *pg.Journal, tenant uuid.UUID) {
	ctx := t.Context()
	now := j.Clock.Now()
	req := coverage.Read{
		TenantID: tenant, BindingID: idgen.New(), VersionID: idgen.New(), OccurrenceID: idgen.New(),
		ReadID: idgen.NewV7At(now), Start: now.Add(-time.Minute), End: now.Add(-2 * time.Second),
	}
	_, err := api.Pin(ctx, req)
	require.ErrorIs(t, err, biz.ErrIngestPending)
	insert := func(at time.Time, state, u string) uuid.UUID {
		t.Helper()
		id := idgen.New()
		const stmt = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,
 state,lease_version,observed_at) VALUES (?,?,?,?,?::bigint[],?,1,?)`
		require.NoError(t, j.DB.Conn(ctx).Exec(stmt, id, j.Epoch, at, make([]byte, 32), u, state, now).Error)
		return id
	}
	first := insert(req.End, "uplink", "{8,11}")
	second := insert(now, "uplink", "{19,12}")
	const mark = `UPDATE ingest_checkpoint SET state='ready',settled_at=?,max_retry_seq=0,retry_seq=0,
   max_event_seq='{0,0}',events='{0,0}' WHERE id=?`
	require.NoError(t, j.DB.Conn(ctx).Exec(mark, now, second).Error)
	_, err = api.Pin(ctx, req)
	require.ErrorIs(t, err, biz.ErrIngestPending)
	require.Error(t, j.DB.Conn(ctx).Exec("UPDATE ingest_checkpoint SET state='ready' WHERE id=?", first).Error)
	require.NoError(t, j.DB.Conn(ctx).Exec(mark, now, first).Error)
	_, err = api.Pin(ctx, req)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	const uplinks = `UPDATE ingest_progress SET contiguous_seq=20 WHERE stream IN ('UPLINK_0','UPLINK_1')`
	require.NoError(t, j.DB.Conn(ctx).Exec(uplinks).Error)
	got, err := api.Pin(ctx, req)
	require.NoError(t, err)
	require.Equal(t, first, got.CheckpointID)
	require.Equal(t, []int64{8, 11}, got.Uplink)
	req.Correction = true
	_, err = api.Pin(ctx, req)
	require.Error(t, err)
	req.ReadID = idgen.NewV7At(now)
	got, err = api.Pin(ctx, req)
	require.NoError(t, err)
	require.Equal(t, second, got.CheckpointID)
	clk := clock.NewFake(now)
	api.Clock = clk
	clk.Advance(36 * 24 * time.Hour)
	testPrune(t, api, tenant, req.ReadID)
	require.NoError(t, j.DB.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", clk.Now()).Error)
	_, err = api.Pin(ctx, req)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	require.NoError(t, j.DB.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", now).Error)
}

func testGaps(t *testing.T, api, writer pg.Evidence, q coverage.Request) {
	ctx := t.Context()
	q.Source = coverage.Raw
	initial, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	incident := coverage.Incident{
		TenantID: q.TenantID, ProductID: q.ProductID,
		IncidentID: coverage.IncidentKey(initial.Epoch, "EVENTS_0", 4),
		Sources:    coverage.RawGap | coverage.MirrorGap, Start: q.Start, End: q.End, Cause: "write",
		Stream: "EVENTS_0", Sequence: 4,
	}
	require.NoError(t, writer.RecordGap(ctx, incident))
	require.NoError(t, writer.RecordGap(ctx, incident))
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	require.NoError(t, writer.Recover(ctx, q.TenantID))
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	require.NoError(t, writer.DB.Conn(ctx).Exec(`UPDATE ingest_progress SET contiguous_seq=4 WHERE stream='EVENTS_0'`).Error)
	const checkpoint = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,
 state,lease_version,observed_at)
 VALUES (?,?,clock_timestamp(),?,'{0,0}','uplink',1,clock_timestamp())`
	cid := idgen.New()
	require.NoError(t, writer.DB.Conn(ctx).Exec(checkpoint, cid, initial.Epoch, make([]byte, 32)).Error)
	require.NoError(t, writer.DB.Conn(ctx).Exec(`UPDATE ingest_checkpoint SET retry_seq=0,max_retry_seq=0,
 max_event_seq='{0,0}',events='{4,0}',state='ready',settled_at=clock_timestamp() WHERE id=?`, cid).Error)
	require.NoError(t, writer.Recover(ctx, q.TenantID))
	require.NoError(t, writer.Recover(ctx, q.TenantID))
	require.NoError(t, writer.RecordGap(ctx, incident))
	v, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.Equal(t, int64(1), v.RepairSeq)
	require.Greater(t, v.Revision, initial.Revision)
	incident.Cause = "retention"
	incident.IncidentID = idgen.New()
	require.NoError(t, api.RecordGap(ctx, incident))
	require.NoError(t, writer.AdvanceLoss(ctx, q.TenantID, incident.IncidentID))
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
}

// 已到期限的上行向量不能再供重试读取，仍有关联分片的墓碑留给巡检。
func testPrune(t *testing.T, api pg.Evidence, tenant, read uuid.UUID) {
	t.Helper()
	ctx := db.WithTenant(t.Context(), tenant.String())
	require.NoError(t, api.DB.InTx(ctx, func(ctx context.Context) error {
		const add = `INSERT INTO rule_aggregate_batch(id,tenant_id,read_id,params_digest,device_digest,proof_digest)
 VALUES (?,?,?,?,?,?)`
		digest := make([]byte, 32)
		return api.DB.Conn(ctx).Exec(add, idgen.New(), tenant, read, digest, digest, digest).Error
	}))
	require.NoError(t, api.Prune(ctx, tenant))
	var ids []uuid.UUID
	require.NoError(t, api.DB.InTx(ctx, func(ctx context.Context) error {
		const lookup = `SELECT read_id FROM rule_aggregate_read WHERE tenant_id=? AND uplink IS NULL`
		return api.DB.Conn(ctx).Raw(lookup, tenant).Scan(&ids).Error
	}))
	require.Equal(t, []uuid.UUID{read}, ids)
}
