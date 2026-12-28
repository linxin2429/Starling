package dispatch

import (
	"context"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// charge 在租户短锁内先完整试算，未全部获准就不写任何预扣。
type charge struct {
	biz.Dimension
	biz.Bucket
	Start time.Time
}

func (s *Store) reserve(ctx context.Context, t string, dims []biz.Dimension, now time.Time) (time.Time, error) {
	charges := make([]charge, 0, len(dims))
	var due time.Time
	for _, d := range dims {
		r := charge{Dimension: d, Start: time.Unix(0, 0).UTC()}
		if d.Daily {
			r.Start = now.UTC().Truncate(24 * time.Hour)
		}
		if err := s.readBucket(ctx, t, &r); err != nil {
			return time.Time{}, err
		}
		until := r.Reserve(d, now)
		if !until.IsZero() && d.Daily {
			return time.Time{}, capacity()
		}
		if until.After(due) {
			due = until
		}
		charges = append(charges, r)
	}
	if !due.IsZero() {
		return due, nil
	}
	for i := range charges {
		if err := s.writeBucket(ctx, t, charges[i], now); err != nil {
			return time.Time{}, err
		}
	}
	return time.Time{}, nil
}

func (s *Store) readBucket(ctx context.Context, t string, r *charge) error {
	var row struct {
		Units int
		Hits  []byte
	}
	q := s.db.Conn(ctx).Raw(`SELECT units,hits FROM notify_budget WHERE tenant_id=?
		AND dimension=? AND subject_hmac=? AND window_start=? FOR UPDATE`, t, r.Name, r.Subject, r.Start).Scan(&row)
	if q.Error != nil || q.RowsAffected == 0 {
		return db.MapError(q.Error)
	}
	r.Bucket.Units = row.Units
	return biz.Decode(row.Hits, &r.Hits)
}

func (s *Store) writeBucket(ctx context.Context, t string, r charge, now time.Time) error {
	until := now.Add(r.Window)
	if r.Daily {
		until = r.Start.Add(r.Window)
	}
	hits, err := biz.Encode(r.Hits)
	if err != nil {
		return err
	}
	return once(s.db.Conn(ctx).Exec(`INSERT INTO notify_budget
		(id,tenant_id,dimension,subject_hmac,window_start,window_end,units,hits,
		created_at,updated_at,created_by,updated_by) VALUES (?,?,?,?,?,?,?,?::jsonb,?,?,'notify','notify')
		ON CONFLICT (tenant_id,dimension,subject_hmac,window_start) DO UPDATE SET
		window_end=EXCLUDED.window_end,units=EXCLUDED.units,hits=EXCLUDED.hits,
		updated_at=EXCLUDED.updated_at,updated_by='notify'`, s.id(), t, r.Name, r.Subject, r.Start, until,
		r.Bucket.Units, string(hits), now, now))
}

func (s *Store) slot(ctx context.Context, d *record, op biz.Operation, now time.Time) (time.Time, error) {
	var row struct {
		Total, Target int
		First         time.Time
	}
	q := s.db.Conn(ctx).Raw(`SELECT count(1) AS total,count(1) FILTER (WHERE subject_hmac=?) AS target,
		min(expires_at) AS first FROM notify_slot WHERE tenant_id=? AND dimension=? AND expires_at>?`,
		d.TargetKey, d.TenantID, op, now)
	if err := one(q, &row); err != nil {
		return time.Time{}, err
	}
	if row.Total >= 8 || op == biz.Probe && row.Total >= 2 || op == biz.Send && row.Target >= 2 {
		return earlier(row.First, now.Add(250*time.Millisecond)), nil
	}
	return time.Time{}, nil
}

func (s *Store) saveSlot(ctx context.Context, d *record, w *work, a *attempt) error {
	return once(s.db.Conn(ctx).Exec(`INSERT INTO notify_slot
		(id,tenant_id,attempt_id,dimension,subject_hmac,expires_at,created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,?,?,'notify','notify')`, s.id(), d.TenantID, a.ID, w.Operation, d.TargetKey,
		a.ArmedAt.Add(biz.WorkLease), a.ArmedAt, a.ArmedAt))
}

func (s *Store) release(ctx context.Context, t, id string) error {
	q := s.db.Conn(ctx).Exec(`DELETE FROM notify_slot WHERE tenant_id=? AND attempt_id=?`, t, id)
	return db.MapError(q.Error)
}

func (s *Store) circuitKey(d *record, op biz.Operation, revision int64) []byte {
	return s.index(d.TenantID, "circuit", d.ChannelID, string(d.AccountKey), string(d.IdentityKey),
		strconv.FormatInt(d.ChannelRevision, 10), strconv.FormatInt(d.PolicyRevision, 10),
		strconv.FormatInt(revision, 10), string(op))
}

func (s *Store) throttleKey(d *record, op biz.Operation) []byte {
	return s.index(d.TenantID, "throttle", string(d.AccountKey), string(op))
}

func (s *Store) circuit(ctx context.Context, t string, key []byte) (biz.Circuit, error) {
	var row struct {
		Samples          []byte
		OpenUntil        time.Time
		Holder           string
		Blocked          bool
		Streak, Cooldown int
	}
	q := s.db.Conn(ctx).Raw(`SELECT samples,open_until,holder,blocked,streak,cooldown
		FROM notify_circuit WHERE tenant_id=? AND subject_hmac=? FOR UPDATE`, t, key).Scan(&row)
	if q.Error != nil || q.RowsAffected == 0 {
		return biz.Circuit{}, db.MapError(q.Error)
	}
	c := biz.Circuit{
		OpenUntil: row.OpenUntil, Holder: row.Holder, Blocked: row.Blocked,
		Streak: row.Streak, Cooldown: row.Cooldown,
	}
	err := biz.Decode(row.Samples, &c.Hits)
	return c, err
}

func (s *Store) saveCircuit(ctx context.Context, t string, key []byte, c biz.Circuit) error {
	b, err := biz.Encode(c.Hits)
	if err != nil {
		return err
	}
	now := s.now()
	q := s.db.Conn(ctx).Exec(`INSERT INTO notify_circuit
		(id,tenant_id,subject_hmac,open_until,holder,blocked,streak,cooldown,samples,
		created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,?,?,?::jsonb,?,?,'notify','notify')
		ON CONFLICT (tenant_id,subject_hmac) DO UPDATE SET
		open_until=EXCLUDED.open_until,holder=EXCLUDED.holder,blocked=EXCLUDED.blocked,
		streak=EXCLUDED.streak,cooldown=EXCLUDED.cooldown,samples=EXCLUDED.samples,
		updated_at=EXCLUDED.updated_at,updated_by='notify'`,
		s.id(), t, key, nullable(c.OpenUntil), nullable(c.Holder), c.Blocked, c.Streak, c.Cooldown, string(b), now, now)
	return once(q)
}

func (s *Store) finishCircuit(ctx context.Context, d *record, a *attempt, e biz.Evidence) error {
	t := d.TenantID
	c, err := s.circuit(ctx, t, a.CircuitKey)
	if err != nil {
		return err
	}
	probe := c.Holder == a.ID
	c.Complete(a.ID, s.now(), e.Reason, e.RetryAfterSeconds)
	if err := s.saveCircuit(ctx, t, a.CircuitKey, c); err != nil {
		return err
	}
	if probe && !c.Blocked && c.OpenUntil.IsZero() {
		return s.wake(ctx, t, a.CircuitKey)
	}
	if e.Reason != "RATE_LIMIT" {
		return nil
	}
	key := s.throttleKey(d, a.Operation)
	hold, err := s.circuit(ctx, t, key)
	if err != nil {
		return err
	}
	hold.Hold(c.OpenUntil)
	return s.saveCircuit(ctx, t, key, hold)
}
