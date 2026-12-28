package latest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type clippedHistory struct{ missing string }

func (h clippedHistory) Load(_ context.Context, _ ingest.Device, db route.Database,
	_ schema.Directory, _ time.Time,
) (Samples, error) {
	return Samples{AllColumns: db.Name != h.missing}, nil
}

func TestColdKeyRequiresEveryPhysicalColumn(t *testing.T) {
	t.Parallel()
	for _, db := range []string{"iot_d30", "iot_d365"} {
		t.Run(db, func(t *testing.T) {
			q, b, tr := newRecovery()
			full := Verification{Epoch: idgen.New(), Complete: true, Accelerated: true}
			p := &proofBackend{backend: b, guarded: []Verification{full, full}}
			q.deps.Proof, q.deps.Store = p, p
			q.deps.History = clippedHistory{missing: db}
			tr.FillID = idgen.New()
			require.Equal(t, "succeeded", q.fill(t.Context(), tr))
			require.True(t, p.committed.Complete)
			require.False(t, p.committed.Accelerated)
		})
	}
}

type proofBackend struct {
	*backend
	guarded   []Verification
	committed Verification
}

func (p *proofBackend) VerifyFill(context.Context, Trigger, []route.Database, schema.Directory) (Verification, error) {
	if len(p.guarded) == 0 {
		return Verification{}, ErrUnavailable
	}
	current := p.guarded[0]
	p.guarded = p.guarded[1:]
	return current, nil
}

func (p *proofBackend) MarkProofBackfilled(_ context.Context, _ Trigger, points []ingest.Point, v Verification) error {
	p.mark = points
	p.marks++
	p.committed = v
	return p.markErr
}

func TestColdKeyRequiresMatchingSnapshots(t *testing.T) {
	t.Parallel()
	full := Verification{Epoch: idgen.New(), RouteRevision: 3, Revision: 4, ModelVersion: 9, Complete: true, Accelerated: true}
	slow := full
	slow.Accelerated = false
	moved := full
	moved.RouteRevision++
	for _, tc := range []struct {
		name  string
		guard []Verification
		want  Verification
		label string
	}{
		{"known", []Verification{full, full}, full, "succeeded"},
		{"history", []Verification{slow, full}, slow, "succeeded"},
		{"changed", []Verification{full, slow}, slow, "succeeded"},
		{"route", []Verification{full, moved}, Verification{}, "unproven"},
		{"unavailable", []Verification{full}, Verification{}, "unproven"},
		{"no_history", []Verification{{}, full}, Verification{}, "unproven"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, b, tr := newRecovery()
			p := &proofBackend{backend: b, guarded: tc.guard}
			q.deps.Proof = p
			q.deps.Store = p
			tr.FillID = idgen.New()
			require.Equal(t, tc.label, q.fill(t.Context(), tr))
			require.Equal(t, 1, b.marks)
			require.Equal(t, tc.want, p.committed)
			require.Empty(t, p.guarded)
		})
	}
	q, _, tr := newRecovery()
	tr.FillID = idgen.New()
	require.Equal(t, "valkey_error", q.fill(t.Context(), tr))
	require.True(t, q.deps.Valkey.IsOpen())
}
