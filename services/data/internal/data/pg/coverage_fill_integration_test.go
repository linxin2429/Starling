//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func testFill(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	_, writer, q := newCoverage(t, d, j)
	now := j.Clock.Now()
	device := ingest.Device{TenantID: q.TenantID, ProductID: q.ProductID, DeviceID: q.DeviceID}
	trigger := latest.Trigger{
		Device: device, Stream: b.Events[0].Name, Version: 1, Sequence: 1,
		FillID: idgen.New(), FillTime: now,
	}
	dir := schema.Directory{"Temp": {ID: "Temp", Columns: []schema.Field{{Name: "c_temp", Type: tsl.TypeDouble, Unit: "C"}}}}
	require.NoError(t, writer.RegisterModel(ctx, schema.Key{TenantID: q.TenantID, ProductID: q.ProductID}, 1, dir))
	q.Source = coverage.Raw
	snapshot, err := writer.Coverage(ctx, q)
	require.NoError(t, err)
	_, err = writer.VerifyFill(ctx, trigger, nil, dir)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	verify := func() (latest.Verification, error) { return writer.VerifyFill(ctx, trigger, snapshot.Databases, dir) }
	_, err = verify()
	require.ErrorIs(t, err, biz.ErrIngestPending)
	_, _, err = j.Confirm(ctx, []coverage.Completion{{Stream: trigger.Stream, Sequences: []int64{1}, Written: true}})
	require.NoError(t, err)
	proof, err := verify()
	require.NoError(t, err)
	require.Equal(t, j.Epoch, proof.Epoch)
	require.True(t, proof.Complete)
	require.False(t, proof.Accelerated)
	const insert = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,
        state,lease_version,observed_at) VALUES (?,?,?,?,?::bigint[],'uplink',1,?)`
	id := idgen.New()
	require.NoError(t, d.Writer.Conn(ctx).Exec(insert, id, j.Epoch, now, make([]byte, 32), "{0,0}", now).Error)
	settle := func(at time.Time) {
		t.Helper()
		require.NoError(t, d.Writer.Conn(ctx).Exec(`UPDATE ingest_checkpoint SET settled_at=?,state='ready',
 max_retry_seq=0,retry_seq=0,max_event_seq='{0,0}',events='{1,0}' WHERE id=?`, at, id).Error)
	}
	settle(now.Add(time.Millisecond))
	proof, err = verify()
	require.NoError(t, err)
	require.False(t, proof.Accelerated)
	settle(now)
	proof, err = verify()
	require.NoError(t, err)
	require.True(t, proof.Accelerated)
	// 换代后所有旧路径保留截至新代起点的损失事实。健康新代能恢复，暴露新代缺口则拒绝。
	setLoss := func(interval string) {
		t.Helper()
		require.NoError(t, d.Migrator.InTx(db.WithTenant(ctx, q.TenantID.String()), func(ctx context.Context) error {
			return d.Migrator.Conn(ctx).Exec(`UPDATE data_coverage SET loss_through=source_from+?::interval,
 revision=revision+1 WHERE tenant_id=? AND product_id=? AND property_path='Temp'`, interval, q.TenantID, q.ProductID).Error
		}))
	}
	setLoss("1 millisecond")
	_, err = verify()
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	setLoss("0 seconds")
	proof, err = verify()
	require.NoError(t, err)
	require.True(t, proof.Complete)
	require.True(t, proof.Accelerated)
	// 数量相同、语义不同的旧目录即使读完所有列，也不能发布任何回填证明。
	stale := schema.Directory{"Temp": {ID: "Temp", Columns: []schema.Field{{Name: "c_temp", Type: tsl.TypeDouble, Unit: "K"}}}}
	_, err = writer.VerifyFill(ctx, trigger, snapshot.Databases, stale)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	// 普通键先建立 K，另一副本稍后登记新增列，活跃设备的 K 会一直复用。
	writer.Clock = clock.NewFake(now.Add(time.Millisecond))
	dir["Humidity"] = schema.Property{
		ID: "Humidity", Columns: []schema.Field{{Name: "c_humidity", Type: tsl.TypeDouble, Unit: "%"}},
	}
	trigger.Version = 2
	require.NoError(t, writer.RegisterModel(ctx, schema.Key{TenantID: q.TenantID, ProductID: q.ProductID}, 2, dir))
	proof, err = verify()
	require.NoError(t, err)
	require.True(t, proof.Complete)
	require.False(t, proof.Accelerated)
	dir["Temp"].Columns[0].Unit = "K"
	require.NoError(t, writer.RegisterModel(ctx, schema.Key{TenantID: q.TenantID, ProductID: q.ProductID}, 3, dir))
	_, err = verify()
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	trigger.FillTime = now.Add(3 * time.Second)
	_, err = verify()
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
}
