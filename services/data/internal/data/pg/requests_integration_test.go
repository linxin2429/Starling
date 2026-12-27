//go:build integration

package pg_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func registry(t *testing.T, d *testutil.DB) (pg.Registry, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(time.Unix(1700000000, 0).UTC())
	recorder, err := audit.NewRecorder("data", outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: clk}),
		audit.WithClock(clk))
	require.NoError(t, err)
	return pg.Registry{DB: d.App, Clock: clk, Audit: recorder, IDs: idgen.V7{}}, clk
}

func testRequest(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	reg, clk := registry(t, d)
	target := schema.Target{Database: "iot_d30", Stable: schema.Commands}
	plan := schema.Plan{Target: target, Trigger: schema.Compensation}
	require.NoError(t, reg.Probe(ctx))
	require.NoError(t, reg.Complete(ctx, plan, nil, nil))
	enqueue := func(want int64) {
		n, err := reg.Enqueue(ctx, target)
		require.NoError(t, err)
		require.Equal(t, want, n)
	}
	first := func() schema.Request {
		requests, _, err := reg.Due(ctx)
		require.NoError(t, err)
		require.Len(t, requests, 1)
		return requests[0]
	}
	check := func(want int64, state, code string) {
		handled, actual, cause, err := reg.Status(ctx, target)
		require.NoError(t, err)
		assert.Equal(t, want, handled)
		assert.Equal(t, state, actual)
		assert.Equal(t, code, cause)
	}
	enqueue(1)
	r := first()
	enqueue(2)
	require.NoError(t, reg.Complete(ctx, plan, &r, nil))
	check(1, "pending", "")
	require.Error(t, reg.Complete(ctx, plan, &r, nil))
	r = first()
	require.NoError(t, reg.Complete(ctx, plan, &r, errors.New("temporary")))
	clk.Advance(750 * time.Millisecond)
	enqueue(3)
	requests, age, err := reg.Due(ctx)
	require.NoError(t, err)
	assert.Empty(t, requests)
	assert.Equal(t, 750*time.Millisecond, age)
	clk.Advance(250 * time.Millisecond)
	r = first()
	require.Equal(t, int64(3), r.Sequence)
	require.Equal(t, int64(1), r.Attempts)
	require.NoError(t, reg.Complete(ctx, plan, &r, schema.ErrConflict))
	check(3, "failed", "SCHEMA_CONFLICT")
	enqueue(4)
	check(3, "pending", "")
	r = first()
	assert.Zero(t, r.Attempts)
	require.NoError(t, reg.Complete(ctx, plan, &r, nil))
	check(4, "done", "")
}

func testRegistry(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	reg, _ := registry(t, d)
	key := schema.Key{TenantID: uuid.New(), ProductID: uuid.New()}
	target := schema.ProductTable("iot_d365", key)
	plan := schema.Plan{
		Target: target, Trigger: schema.Compensation, Version: 3, Created: true,
		Columns: []schema.Column{{Name: "ts", Kind: "TIMESTAMP"}, {Name: "c_note", Kind: "VARCHAR", Width: 128}},
		Changes: []string{"add_column c_note VARCHAR(128) v3"},
	}
	_, err := reg.Enqueue(ctx, target)
	require.NoError(t, err)
	requests, _, err := reg.Due(ctx)
	require.NoError(t, err)
	require.Len(t, requests, 1)
	require.Equal(t, target, requests[0].Target)
	require.NoError(t, reg.Begin(ctx, plan))
	require.NoError(t, reg.Complete(ctx, plan, &requests[0], schema.ErrBudget))
	checkAudit(ctx, t, d)
	plan.Changes = nil
	plan.Columns[1].Width = 32
	require.NoError(t, reg.Begin(ctx, plan))
	tables, err := reg.Registered(ctx, target.Database)
	require.NoError(t, err)
	assert.Equal(t, "VARCHAR(128)", tables[target.Stable]["c_note"])
	plan.Columns[1].Kind = "INT"
	require.ErrorIs(t, reg.Begin(ctx, plan), schema.ErrConflict)
	plan.Product.TenantID = uuid.New()
	require.ErrorIs(t, reg.Begin(ctx, plan), schema.ErrConflict)
	_, err = reg.Enqueue(ctx, plan.Target)
	require.ErrorIs(t, err, schema.ErrConflict)
}

func checkAudit(ctx context.Context, t *testing.T, d *testutil.DB) {
	t.Helper()
	var records []struct {
		Subject string
		Payload []byte
	}
	require.NoError(t, d.Migrator.Conn(ctx).Raw("SELECT subject,payload FROM mq_outbox ORDER BY subject").Scan(&records).Error)
	require.Len(t, records, 2)
	assert.Equal(t, "audit.data.stable.schema_change_finished", records[0].Subject)
	assert.Equal(t, "audit.data.stable.schema_change_started", records[1].Subject)
	rec := new(eventv1.AuditRecord)
	require.NoError(t, proto.Unmarshal(records[0].Payload, rec))
	assert.Equal(t, eventv1.AuditRecord_RESULT_FAILED, rec.GetResult())
	assert.Equal(t, "ROW_BUDGET_EXCEEDED", rec.GetErrorReason())
}
