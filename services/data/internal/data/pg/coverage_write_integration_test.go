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
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type modelSource struct {
	version int64
	unit    string
}

func (s modelSource) Resolve(context.Context, schema.Key) (*schema.Storage, error) {
	return &schema.Storage{
		Version: s.version, Columns: []tsl.Column{{Name: "c_temp", Type: tsl.ColumnFloat, FirstVersion: 1}},
		ExtProperties: []tsl.ExtProperty{{Identifier: "Note", Encoding: tsl.ExtText}},
	}, nil
}

func (s modelSource) Model(context.Context, schema.Key, int64) (*tsl.Model, error) {
	return &tsl.Model{Properties: []tsl.Property{{
		Identifier: "Temp", DataType: tsl.DataType{Type: tsl.TypeFloat, Float: &tsl.FloatSpecs{Unit: s.unit}},
	}}}, nil
}

func (modelSource) Select(context.Context, uuid.UUID, time.Time) (route.Database, error) {
	return route.Database{Name: "iot_d30", KeepDays: 30}, nil
}

func TestCrossReplicaWriteModels(t *testing.T) {
	ctx := t.Context()
	server, err := pkgtest.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Terminate()) })
	d := testutil.NewDB(t, server, clock.Real())
	j, _ := newJournal(t, d)
	_, writer, q := newCoverage(t, d, j)
	guard := pg.WriteModels{Evidence: writer, Epoch: j.Epoch}
	replica := func(version int64, unit string) ingest.Planner {
		s := modelSource{version: version, unit: unit}
		cache := schema.NewCache(s, schema.Options{Clock: j.Clock, Semantics: writer})
		return ingest.Planner{Clock: j.Clock, Routes: s, Schemas: cache, Models: guard}
	}
	a := replica(1, "C")
	now := j.Clock.Now()
	m := ingest.Message{
		Device: ingest.Device{TenantID: q.TenantID, ProductID: q.ProductID, DeviceID: q.DeviceID},
		Mid:    idgen.New(), Version: 1, Received: now, At: now,
		Source: &ingest.Source{Epoch: j.Epoch, Sequence: 1},
		Points: []ingest.Point{{ID: "Temp", Time: now, Value: 2.0, Eligible: new(true)}},
	}
	plain := m
	plain.Mid, plain.Unproven, plain.Source, plain.Version = idgen.New(), true, nil, 0
	note := m
	note.Mid = idgen.New()
	note.Points = []ingest.Point{{ID: "Note", Time: now, Value: "ok", Eligible: new(true)}}
	all := []ingest.Message{m, plain, note}
	rows, results := a.Prepare(ctx, all)
	require.NoError(t, results[0].Err)
	require.NoError(t, results[1].Err)
	require.NoError(t, results[2].Err)
	require.Len(t, rows, 4)
	// B 登记兼容版本，A 的缓存及在途旧报告仍可用。
	_, results = replica(2, "C").Prepare(ctx, all)
	require.NoError(t, results[0].Err)
	rows, _ = a.Prepare(ctx, all)
	require.Len(t, rows, 4)
	// 当前产品版本只发布了一部分路径。旧目录没有证据继续写，不能误认为已知不兼容。
	require.NoError(t, d.Migrator.InTx(db.WithTenant(ctx, q.TenantID.String()), func(ctx context.Context) error {
		const sql = `UPDATE data_coverage SET model_version=1 WHERE tenant_id=? AND product_id=?
 AND source='mirror' AND property_path='Temp'`
		return d.Migrator.Conn(ctx).Exec(sql, q.TenantID, q.ProductID).Error
	}))
	rows, results = a.Prepare(ctx, []ingest.Message{m})
	require.Empty(t, rows)
	require.Equal(t, ingest.Retry, results[0].Outcome)
	require.ErrorIs(t, results[0].Err, biz.ErrCoverageIncomplete)
	_, results = replica(2, "C").Prepare(ctx, []ingest.Message{m})
	require.NoError(t, results[0].Err)
	// 另一副本确认单位改变。A 的目录从未刷新，也必须和新副本一样隔离已冻结的路径。
	_, results = replica(3, "K").Prepare(ctx, all)
	require.ErrorIs(t, results[0].Err, ingest.ErrInvalid)
	rows, results = a.Prepare(ctx, all)
	require.ErrorIs(t, results[0].Err, ingest.ErrInvalid)
	require.ErrorIs(t, results[1].Err, ingest.ErrInvalid)
	require.NoError(t, results[2].Err)
	require.Len(t, rows, 1)
	require.Equal(t, schema.Extension, rows[0].Target.Stable)
	// 跳过一个发布版本，即使最后版本看似相同，扩展路径也已不能证明连续。
	_, results = replica(5, "K").Prepare(ctx, []ingest.Message{note})
	require.ErrorIs(t, results[0].Err, ingest.ErrInvalid)
	rows, results = a.Prepare(ctx, []ingest.Message{note})
	require.Empty(t, rows)
	require.ErrorIs(t, results[0].Err, ingest.ErrInvalid)
	missing := []ingest.ModelPath{{ProductID: q.ProductID, Version: 1, Field: schema.SemanticPath{Path: "absent"}}}
	_, err = guard.Limits(ctx, q.TenantID, missing)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	guard.Epoch = idgen.New()
	_, err = guard.Limits(ctx, q.TenantID, missing)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
}
