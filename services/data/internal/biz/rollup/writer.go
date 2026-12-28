package rollup

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Writes 在 writer 端只能领取、重试或确认所选批次。
type Writes interface {
	ClaimBatch(context.Context, uuid.UUID) (Batch, error)
	Confirm(context.Context, Batch, error) error
}

// Destination 固定模板执行一次有界的确定性覆写。
type Destination interface {
	WriteRollup(context.Context, Batch, []schema.Field, []analytics.Metric) error
}

// Writer 使用独立的 PG、对象与 TDengine 账号，不能发布代次。
type Writer struct {
	Internal InternalGate
	Store    Writes
	Stage    Staging
	Products Catalog
	Sink     Destination
}

// Run 每次只持有一个写租约，未知结果重写同一批次。
func (w Writer) Run(ctx context.Context, tenant uuid.UUID) (bool, error) {
	if !w.Internal.includes(tenant) {
		return false, nil
	}
	b, err := w.Store.ClaimBatch(ctx, tenant)
	if err != nil || b.ID == uuid.Nil {
		return false, err
	}
	if b.TenantID != tenant {
		return false, biz.ErrPermissionDenied
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	err = w.apply(work, b)
	if errors.Is(err, errPaused) {
		return false, nil
	}
	// 写入已发生或结果未知时，即使名单收紧也必须保留核销结果。
	return true, errors.Join(err, w.Store.Confirm(ctx, b, err))
}

func (w Writer) apply(ctx context.Context, b Batch) error {
	if err := b.Validate(); err != nil {
		return err
	}
	metrics, err := w.Stage.Get(ctx, b)
	if err != nil {
		return err
	}
	_, dir, err := w.Products.Product(ctx, b.TenantID, b.ProductID)
	if err != nil {
		return err
	}
	fields, err := Fields(dir, b.Paths)
	if err != nil {
		return ErrIntegrity
	}
	if err := b.Check(fields, metrics); err != nil {
		return err
	}
	if !w.Internal.includes(b.TenantID) {
		return errPaused
	}
	return w.Sink.WriteRollup(ctx, b, fields, metrics)
}
