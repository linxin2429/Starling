//go:build integration

package pg_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func TestAnalyticsPostgres(t *testing.T) {
	server, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate()) })
	t.Run("aggregate", func(t *testing.T) { testAggregate(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("export", func(t *testing.T) { testExport(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("export_proof", func(t *testing.T) { testExportProof(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("archive_guard", func(t *testing.T) { testArchiveGuard(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("flow", func(t *testing.T) { testRollupFlow(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("policy", func(t *testing.T) { testPolicy(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("schedule", func(t *testing.T) { testSchedule(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("window", func(t *testing.T) { testWindow(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("retry", func(t *testing.T) { testWindowRetry(t, testutil.NewDB(t, server, clock.Real())) })
}

func testAggregate(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, _ := newJournal(t, d)
	api, writer, q := newCoverage(t, d, j)
	q.Source, q.Path, q.ModelVersion = coverage.Mirror, "p", 1
	key := schema.Key{TenantID: q.TenantID, ProductID: q.ProductID}
	dir := schema.Directory{"p": {ID: "p", Columns: []schema.Field{{Name: "c_p", Type: tsl.TypeInt}}}}
	require.NoError(t, writer.RegisterModel(ctx, key, 1, dir))
	snapshot, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	ledger := pg.AggregateLedger{Evidence: api}
	batch := ruleagg.Identity{ReadID: idgen.New(), RequestID: uuid.New(), Request: q, Proof: snapshot}
	batch.ParamsDigest[0] = 1
	first, err := ledger.Acquire(ctx, &batch)
	require.NoError(t, err)
	_, err = ledger.Acquire(ctx, &batch)
	require.ErrorIs(t, err, biz.ErrIngestPending)
	other := batch
	other.ParamsDigest[0] = 2
	_, err = ledger.Acquire(ctx, &other)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	first.Plan, err = ruleagg.NewPlan([][]int64{{70000}}, 1)
	require.NoError(t, err)
	require.NoError(t, ledger.Prepare(ctx, &first))
	other.RequestID = uuid.New()
	second, err := ledger.Acquire(ctx, &other)
	require.NoError(t, err)
	second.Plan = first.Plan
	require.ErrorIs(t, ledger.Prepare(ctx, &second), biz.ErrIngestPending)
	first.Plan.Part = 1
	ref := ruleagg.Ref{TenantID: q.TenantID, ReadID: batch.ReadID, AttemptID: idgen.New()}
	require.NoError(t, ledger.Save(ctx, &first, ref, false))
	require.ErrorIs(t, ledger.Save(ctx, &first, ref, false), biz.ErrIngestPending)
	current, err := ledger.Acquire(ctx, &batch)
	require.NoError(t, err)
	require.Equal(t, first.Plan, current.Plan)
	require.Equal(t, ref, current.Ref)
	require.NoError(t, ledger.Save(ctx, &current, ruleagg.Ref{}, true))
	next, err := ledger.Acquire(ctx, &batch)
	require.NoError(t, err)
	require.Empty(t, next.Plan)
	require.Empty(t, next.Ref)
	next.Proof.Revision++
	require.ErrorIs(t, ledger.Save(ctx, &next, ruleagg.Ref{}, true), biz.ErrIngestPending)
	require.Error(t, d.Writer.Conn(ctx).Exec("SELECT stage_id FROM rule_aggregate_batch").Error)
	require.Error(t, d.Platform.Conn(ctx).Exec("SELECT stage_id FROM rule_aggregate_batch").Error)
}
