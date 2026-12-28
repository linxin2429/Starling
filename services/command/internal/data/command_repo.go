package data

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

const commandCols = `id,tenant_id,product_id,device_id,product_key,device_name,type,mode,state,revision,
    method,topic,qos,COALESCE(numeric_id,0),params_json,array_to_string(property_ids,','),
    reply_code,reply_message,COALESCE(output_json,''),error_reason,attempts,retry_step,deadline_at,
    dispatch_until,unconfirmed_at,sent_at,delivered_at,replied_at,finished_at,created_at,updated_at,created_by,
 trace_parent,COALESCE(terminal_revision,0)`

const commandSelect = "SELECT " + commandCols + ",payload FROM command "

func scanCommand(row scanner, c *biz.Command) error {
	var ids sql.NullString
	var lease, maybe, sent, delivered, replied, finished sql.NullTime
	err := row.Scan(&c.ID, &c.TenantID, &c.ProductID, &c.DeviceID, &c.ProductKey, &c.DeviceName,
		&c.Type, &c.Mode, &c.State, &c.Revision, &c.Method, &c.Topic, &c.QoS, &c.NumericID, &c.ParamsJSON, &ids,
		&c.ReplyCode, &c.ReplyMessage, &c.OutputJSON, &c.ErrorReason, &c.Attempts, &c.RetryStep, &c.Deadline,
		&lease, &maybe, &sent, &delivered, &replied, &finished, &c.CreatedAt, &c.UpdatedAt,
		&c.Creator, &c.TraceParent, &c.TerminalRevision, &c.Payload)
	if err != nil {
		return err
	}
	if ids.Valid && ids.String != "" {
		c.PropertyIDs = strings.Split(ids.String, ",")
	}
	c.DispatchUntil, c.UnconfirmedAt, c.SentAt = lease.Time, maybe.Time, sent.Time
	c.DeliveredAt, c.RepliedAt, c.FinishedAt = delivered.Time, replied.Time, finished.Time
	return nil
}

// 标识符由 TSL 校验，不允许逗号。空字符串表示获取全部可读属性，NULL 表示没有属性列表。
func properties(c *biz.Command) any {
	if c.Method == "thing.property.get" || c.Method == "thing.property.set" {
		return strings.Join(c.PropertyIDs, ",")
	}
	return nil
}

func insertCommand(ctx context.Context, tx *gorm.DB, c *biz.Command) error {
	var payload []byte
	if c.Mode == biz.Async {
		payload = c.Payload
	}
	return tx.Exec(`INSERT INTO command
        (id,tenant_id,product_id,device_id,product_key,device_name,type,mode,state,revision,
        method,topic,qos,numeric_id,params_json,property_ids,payload,
        reply_code,reply_message,error_reason,attempts,retry_step,deadline_at,dispatch_until,unconfirmed_at,
        created_at,updated_at,created_by,updated_by,trace_parent)
        VALUES (?,?,?,?,?,?,?,?,?,?, ?,?,?,NULLIF(CAST(? AS bigint),0),?,string_to_array(?,','),?,
        0,'','',0,0,?,?,?, ?,?,?,?,?)`,
		c.ID, c.TenantID, c.ProductID, c.DeviceID, c.ProductKey, c.DeviceName, c.Type, c.Mode, c.State, c.Revision,
		c.Method, c.Topic, c.QoS, c.NumericID, c.ParamsJSON, properties(c), payload,
		c.Deadline, nullableTime(c.DispatchUntil), nullableTime(c.UnconfirmedAt),
		c.CreatedAt, c.UpdatedAt, c.Creator, c.Creator, parentTrace(ctx),
	).Error
}

// Create 同一事务写入幂等记录、初始状态、截止意图、事件和审计。
func (r *Repository) Create(ctx context.Context, c biz.Command, req biz.Request) error {
	var event mq.Event
	k := biz.Key{TenantID: c.TenantID, ID: c.ID}
	err := r.create(ctx, k, req, "command", c.Name(), func(ctx context.Context, tx *gorm.DB) error {
		if err := insertCommand(ctx, tx, &c); err != nil {
			return err
		}
		if err := r.insertRule(tx, &c, req); err != nil {
			return err
		}
		if err := r.insertIntent(tx, c.DeadlineIntent()); err != nil {
			return err
		}
		ev, err := r.events.append(ctx, tx, &c)
		if err != nil {
			return err
		}
		event = ev
		return r.events.commandAudit(ctx, tx, &c, nil)
	})
	if err == nil {
		r.events.push(ctx, event)
	}
	return err
}

func missingCommand(id uuid.UUID) error {
	return biz.ErrCommandNotFound.WithMetadata("command", "commands/"+id.String())
}

// Get 由 mid 直接推导分区键。不接受其他设备或租户的记录。
func (r *Repository) Get(ctx context.Context, ref biz.Ref) (biz.Command, error) {
	c, err := r.readCommand(ctx, ref, commandSelect)
	if err == nil && c.Creator == biz.RuleCreator {
		return r.ruleSnapshot(ctx, c.Ref)
	}
	return c, err
}

// History 与列表一样只读指令自身的公开历史。执行快照按独立期限清理，不影响北向设备授权和保留期检查。
func (r *Repository) History(ctx context.Context, ref biz.Ref) (biz.Command, error) {
	return r.readCommand(ctx, ref, "SELECT "+commandCols+",NULL::bytea FROM command ")
}

func (r *Repository) readCommand(ctx context.Context, ref biz.Ref, columns string) (biz.Command, error) {
	at, ok := idgen.Timestamp(ref.ID)
	if !ok {
		return biz.Command{}, missingCommand(ref.ID)
	}
	query := columns + "WHERE tenant_id=? AND id=? AND created_at=?"
	args := []any{ref.TenantID, ref.ID, at}
	if ref.DeviceID != uuid.Nil {
		query += " AND device_id=?"
		args = append(args, ref.DeviceID)
	}
	var c biz.Command
	err := r.row(ctx, ref.TenantID, func(row scanner) error { return scanCommand(row, &c) }, query, args...)
	if errors.Is(err, sql.ErrNoRows) {
		return biz.Command{}, missingCommand(ref.ID)
	}
	return c, translate(err)
}

// Change 取得行锁，依据锁定后的内容计算并写回，事务之外不复用读到的状态。同一租户同时到达的变更合并提交，
// fn 只能依赖传入的内容，合并的事务回滚时会重新执行。
func (r *Repository) Change(ctx context.Context, ref biz.Ref, fn func(*biz.Change) error) (biz.Command, error) {
	var ch change
	w := &write{ref: ref}
	w.apply = func(p *db.Pipeline, c *biz.Command) (bool, error) {
		var err error
		ch, err = r.apply(ctx, p, c, fn)
		w.by = editor(ctx, c)
		return ch.next.Dirty, err
	}
	if err := r.submit(ctx, ref.TenantID, w); err != nil {
		return biz.Command{}, err
	}
	r.announce(ctx, &ch)
	return ch.next.Command, nil
}

// EvictFirst 仅淘汰当前最早且未被下发租约占用的 QUEUED 指令。
func (r *Repository) EvictFirst(ctx context.Context, k biz.Key, now time.Time) (uuid.UUID, error) {
	var ch change
	err := r.pipeline(ctx, k.TenantID, func(ctx context.Context, p *db.Pipeline) error {
		var c biz.Command
		err := p.QueryRow(ctx, func(row scanner) error { return scanCommand(row, &c) },
			commandSelect+`WHERE tenant_id=? AND device_id=? AND state='queued'
            AND (dispatch_until IS NULL OR dispatch_until<=?) `+readyForQueue+`
            ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`,
			k.TenantID, k.ID, now)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := loadRule(ctx, p, &c, true); err != nil {
			return err
		}
		ch, err = r.apply(ctx, p, &c, func(m *biz.Change) error { m.Evict(now); return nil })
		if err != nil {
			return err
		}
		return updateCommand(p.Writes(ctx), &c, system)
	})
	if err != nil {
		return uuid.Nil, err
	}
	r.announce(ctx, &ch)
	return ch.next.ID, nil
}
