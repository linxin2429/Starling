package latest

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Verification 在回填前后各取一次。只有读前已成立的完整检查点才可缩短冷键等待。
type Verification struct {
	Epoch                                 uuid.UUID
	Revision, RouteRevision, ModelVersion int64
	Complete, Accelerated                 bool
}

// ProofGuard 在主库核实原始历史范围、语义与三段处理凭证。
type ProofGuard interface {
	VerifyFill(context.Context, Trigger, []route.Database, schema.Directory) (Verification, error)
}

// ProofStore 提交已核实的本代回填，保留未核实键的冷状态。
type ProofStore interface {
	MarkProofBackfilled(context.Context, Trigger, []ingest.Point, Verification) error
}

func (q *Queue) guard(ctx context.Context, t Trigger, dbs []route.Database, dir schema.Directory) Verification {
	if t.FillID == uuid.Nil || q.deps.Proof == nil {
		return Verification{}
	}
	v, err := q.deps.Proof.VerifyFill(ctx, t, dbs, dir)
	if err != nil {
		return Verification{}
	}
	return v
}

func (q *Queue) mark(ctx context.Context, t Trigger, points []ingest.Point, proof Verification) error {
	if t.FillID == uuid.Nil {
		return q.deps.Store.MarkBackfilled(ctx, t.Device, points)
	}
	store, ok := q.deps.Store.(ProofStore)
	if !ok {
		return ErrUnavailable
	}
	return store.MarkProofBackfilled(ctx, t, points, proof)
}

func (before Verification) checked(after Verification) Verification {
	if !before.Complete || before.Epoch == uuid.Nil || before.Epoch != after.Epoch ||
		before.Revision != after.Revision ||
		before.RouteRevision != after.RouteRevision || before.ModelVersion != after.ModelVersion || !after.Complete {
		before = Verification{}
	}
	before.Accelerated = before.Accelerated && after.Accelerated
	return before
}
