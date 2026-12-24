package data

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func (r *Repository) change(ctx context.Context, tid uuid.UUID, lock func(*gorm.DB) (biz.Command, error),
	fn func(*biz.Change) error,
) (biz.Command, error) {
	var m biz.Change
	var old biz.Command
	var events []mq.Event
	err := r.tenant(ctx, tid, func(ctx context.Context, tx *gorm.DB) error {
		c, err := lock(tx)
		if err != nil || c.ID == uuid.Nil {
			return err
		}
		old, m.Command = c, c
		if err := fn(&m); err != nil || !m.Dirty {
			return err
		}
		if err := r.persist(ctx, tx, &old, &m); err != nil {
			return err
		}
		for i := range m.Events {
			event, e := r.events.append(ctx, tx, &m.Events[i])
			if e != nil {
				return e
			}
			events = append(events, event)
		}
		return nil
	}, db.WithMaxRetries(0))
	if err != nil {
		return biz.Command{}, err
	}
	for i := range events {
		r.events.push(ctx, events[i])
		r.events.metrics.transition(ctx, &old, &m.Events[i])
		old = m.Events[i]
	}
	return m.Command, nil
}

func (r *Repository) persist(ctx context.Context, tx *gorm.DB, old *biz.Command, m *biz.Change) error {
	if err := updateCommand(ctx, tx, old, &m.Command); err != nil {
		return err
	}
	if err := r.requestFailure(ctx, tx, m); err != nil {
		return err
	}
	for i := range m.Intents {
		if err := r.insertIntent(tx, m.Intents[i]); err != nil {
			return err
		}
	}
	if m.AuditCancel {
		return r.events.commandAudit(ctx, tx, &m.Command, old)
	}
	return nil
}

func updateCommand(ctx context.Context, tx *gorm.DB, old, c *biz.Command) error {
	by := system
	if c.State == biz.Canceled {
		by = actor(ctx)
	}
	res := tx.Exec(`UPDATE command SET state=?,revision=?,payload=?,reply_code=?,reply_message=?,
         output_json=NULLIF(?,''),error_reason=?,attempts=?,retry_step=?,dispatch_until=?,unconfirmed_at=?,
         sent_at=?,delivered_at=?,replied_at=?,finished_at=?,updated_at=?,updated_by=?
         WHERE tenant_id=? AND id=? AND created_at=? AND device_id=? AND state=? AND revision=?`,
		c.State, c.Revision, c.Payload, c.ReplyCode, c.ReplyMessage, c.OutputJSON, c.ErrorReason,
		c.Attempts, c.RetryStep,
		nullableTime(c.DispatchUntil), nullableTime(c.UnconfirmedAt), nullableTime(c.SentAt),
		nullableTime(c.DeliveredAt), nullableTime(c.RepliedAt), nullableTime(c.FinishedAt), c.UpdatedAt, by,
		old.TenantID, old.ID, old.CreatedAt, old.DeviceID, old.State, old.Revision)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return biz.ErrConflict.WithMetadata("command", c.Name())
	}
	return nil
}
