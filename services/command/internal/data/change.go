package data

import (
	"context"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// change 是一次状态变更及其在提交后需要推送的事件。
type change struct {
	old    biz.Command
	next   biz.Change
	events []mq.Event
}

// apply 以 c 为当前内容执行 fn，把幂等结果、意图、审计与事件排入事务，并更新 c。指令行由调用方写回。
func (r *Repository) apply(ctx context.Context, p *db.Pipeline, c *biz.Command, fn func(*biz.Change) error,
) (change, error) {
	ch := change{old: *c, next: biz.Change{Command: *c}}
	m := &ch.next
	if err := fn(m); err != nil || !m.Dirty {
		return ch, err
	}
	tx := p.Writes(ctx)
	if err := r.persist(ctx, tx, &ch.old, m); err != nil {
		return ch, err
	}
	for i := range m.Events {
		event, err := r.events.append(ctx, tx, &m.Events[i])
		if err != nil {
			return ch, err
		}
		ch.events = append(ch.events, event)
	}
	*c = m.Command
	return ch, nil
}

func (r *Repository) persist(ctx context.Context, tx *gorm.DB, old *biz.Command, m *biz.Change) error {
	if err := r.updateRule(tx, old, &m.Command); err != nil {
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
	if m.Rule != nil {
		return r.events.ruleAudit(ctx, tx, &m.Command, old)
	}
	return nil
}

// announce 在提交后推送事件并计数。
func (r *Repository) announce(ctx context.Context, ch *change) {
	old := ch.old
	for i := range ch.events {
		r.events.push(ctx, ch.events[i])
		r.events.metrics.transition(ctx, &old, &ch.next.Events[i])
		old = ch.next.Events[i]
	}
}

// editor 返回写回指令时的更新者。
func editor(ctx context.Context, c *biz.Command) string {
	if c.State == biz.Canceled {
		return actor(ctx)
	}
	return system
}

// updateCommand 按主键写回。事务持有行锁，且 c 由锁定后读到的内容得出，不会覆盖其他事务的修改。
func updateCommand(tx *gorm.DB, c *biz.Command, by string) error {
	return tx.Exec(`UPDATE command SET state=?,revision=?,payload=?,reply_code=?,reply_message=?,
         output_json=NULLIF(?,''),error_reason=?,attempts=?,retry_step=?,dispatch_until=?,unconfirmed_at=?,
         sent_at=?,delivered_at=?,replied_at=?,finished_at=?,updated_at=?,updated_by=?,
         terminal_revision=NULLIF(CAST(? AS bigint),0)
         WHERE tenant_id=? AND id=? AND created_at=?`,
		c.State, c.Revision, c.Payload, c.ReplyCode, c.ReplyMessage, c.OutputJSON, c.ErrorReason,
		c.Attempts, c.RetryStep,
		nullableTime(c.DispatchUntil), nullableTime(c.UnconfirmedAt), nullableTime(c.SentAt),
		nullableTime(c.DeliveredAt), nullableTime(c.RepliedAt), nullableTime(c.FinishedAt),
		c.UpdatedAt, by, c.TerminalRevision,
		c.TenantID, c.ID, c.CreatedAt).Error
}
