package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/mq/inbox"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Consume 在同一租户事务内建立收件凭证并执行本地状态迁移，错误一起回滚。
func (r *Repository) Consume(ctx context.Context, tenant, durable, id string, fn func(context.Context) error) error {
	if !biz.IsID(id) {
		return biz.ErrSignal
	}
	return r.InTx(ctx, tenant, func(ctx context.Context) error {
		first, err := inbox.MarkTx(ctx, r.tx(ctx), durable, uuid.MustParse(id))
		if err != nil || !first {
			return err
		}
		return fn(ctx)
	})
}
