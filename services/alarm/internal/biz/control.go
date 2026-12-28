package biz

import (
	"context"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
)

const readAlarm = "alarm:alarm:read"

func (e *Engine) visible(ctx context.Context, c Command, o Object, permissions ...string) (Scope, error) {
	var ids []string
	if o.DeviceID != "" {
		ids = []string{o.DeviceID}
	}
	_, scope, err := e.scoped(ctx, c.TenantID, ids, o.Platform != nil, append(permissions, readAlarm)...)
	return scope, err
}

// Alarm 先读取最小不可变引用，完成对象校验后才读取证据。
func (e *Engine) Alarm(ctx context.Context, c Command) (Incident, error) {
	ref, err := e.read(ctx, c.TenantID, func(ctx context.Context) (Object, error) {
		return e.Store.IncidentObject(ctx, c.ID)
	})
	if err != nil {
		return Incident{}, err
	}
	access, err := e.visible(ctx, c, ref)
	if err != nil {
		return Incident{}, err
	}
	return e.checkedRead(ctx, c.TenantID, access, func(ctx context.Context) (Incident, error) {
		return e.Store.Incident(ctx, c.ID, Unlocked)
	})
}

// Alarms 先取授权交集再分页，平台安全视图单独授权。
func (e *Engine) Alarms(ctx context.Context, c Command, q listing.Query, ids []string, platform bool,
) (Page[Incident], error) {
	visible, access, err := e.scoped(ctx, c.TenantID, ids, platform, readAlarm)
	if err != nil {
		return Page[Incident]{}, err
	}
	return e.checkedRead(ctx, c.TenantID, access, func(ctx context.Context) (Page[Incident], error) {
		return e.Store.Incidents(ctx, q, visible, platform)
	})
}

// Handle 在锁外完成加密与强校验，写入只信任当前授权用户身份和当前控制修订。
func (e *Engine) Handle(ctx context.Context, c Command, op Operation, note string) (Incident, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || p.TenantID != c.TenantID || c.Actor != Actor(ctx) {
		return Incident{}, ErrDenied
	}
	before, err := e.Alarm(ctx, c)
	if err != nil {
		return Incident{}, err
	}
	if value, ok, err := e.replay[Incident](ctx, c); ok || err != nil {
		return value, err
	}
	op.Actor, op.AlarmID = c.Actor, before.ID
	if err := e.protectNote(ctx, c.TenantID, &op, note); err != nil {
		return Incident{}, err
	}
	scope, err := e.visible(ctx, c, before.Object, c.Permission)
	if err != nil {
		return Incident{}, err
	}
	var change Change
	result, err := e.write(ctx, c, func(ctx context.Context, a *Audit) (Incident, error) {
		key, current, r, err := e.lockInstance(ctx, before)
		if err != nil {
			return Incident{}, err
		}
		if !scope.valid(e.now()) {
			return Incident{}, ErrDenied
		}
		change, err = current.Handle(op, &key, r.Definition.Spec.Kind, e.now())
		if err != nil {
			return Incident{}, err
		}
		a.Revision, a.State, a.Reason = change.Incident.Revision, change.Record.Change, op.Reason
		if err := e.persistOperation(ctx, &change, key); err != nil {
			return Incident{}, err
		}
		return change.Incident, nil
	})
	e.committed(ctx, c.TenantID, change, err)
	return result, err
}

func (e *Engine) persistOperation(ctx context.Context, c *Change, k KeyState) error {
	if c.Record.ID == "" {
		return nil
	}
	if err := e.persistChange(ctx, c, k); err != nil {
		return err
	}
	if c.Control {
		return e.Store.PublishChange(ctx, *c)
	}
	return nil
}

func (e *Engine) lockInstance(ctx context.Context, ref Incident) (KeyState, Incident, Release, error) {
	_, err := e.Store.Resource(ctx, Policy, ref.PolicyID, Shared)
	if err != nil {
		return KeyState{}, Incident{}, Release{}, err
	}
	key, err := e.Store.Key(ctx, ref.KeyID, Exclusive)
	if err != nil {
		return KeyState{}, Incident{}, Release{}, err
	}
	current, err := e.Store.Incident(ctx, ref.ID, Exclusive)
	if err != nil {
		return KeyState{}, Incident{}, Release{}, err
	}
	r, err := e.Store.Release(ctx, Policy, current.PolicyID, current.OpeningRevision)
	return key, current, r, err
}

func (e *Engine) persistChange(ctx context.Context, c *Change, key KeyState) error {
	if err := e.Store.SaveKey(ctx, key); err != nil {
		return err
	}
	if c.Incident.ID != "" {
		if err := e.updateIncident(ctx, c); err != nil {
			return err
		}
	}
	if c.Record.Change == Handled && len(c.Record.NoteCipher) > 0 {
		note := c.Record
		note.Change = Noted
		c.Record.ID, c.Record.NoteCipher, c.Record.KeyVersion = newID(c.Record.CreatedAt), nil, 0
		if err := e.Store.AddRecord(ctx, note); err != nil {
			return err
		}
	}
	return e.Store.AddRecord(ctx, c.Record)
}

func (e *Engine) updateIncident(ctx context.Context, c *Change) error {
	if c.CancelTimer {
		if err := e.cancelTimer(ctx, c.Incident); err != nil {
			return err
		}
	}
	if c.Record.Change == Raised || c.Record.Change == Resolved {
		if err := e.planCandidate(ctx, c); err != nil {
			return err
		}
		if err := e.recheck(ctx, c.Incident.PolicyID); err != nil {
			return err
		}
	}
	return e.Store.SaveIncident(ctx, c.Incident, c.Record.Change)
}

func (e *Engine) committed(ctx context.Context, tenant string, c Change, err error) {
	if err == nil && c.Display && e.Push != nil {
		e.Push.Committed(ctx, tenant, c)
	}
}

// Note 只对具备备注权限与实例读取范围的用户解密。明文不进入幂等或审计。
func (e *Engine) Note(ctx context.Context, c Command, at time.Time) (Record, string, error) {
	if at.Before(e.now().Add(-e.Config.Retention)) || at.After(e.now()) {
		return Record{}, "", ErrHistory
	}
	rec, err := e.read(ctx, c.TenantID, func(ctx context.Context) (Record, error) {
		return e.Store.Record(ctx, c.ID, at)
	})
	if err != nil {
		return Record{}, "", err
	}
	if len(rec.NoteCipher) == 0 {
		return Record{}, "", ErrNotFound
	}
	grant, err := e.visible(ctx, c, rec.Object, c.Permission)
	if err != nil {
		return Record{}, "", err
	}
	body, err := e.Notes.Open(ctx, c.TenantID, c.ID, rec.NoteCipher, rec.KeyVersion)
	if err != nil {
		return Record{}, "", err
	}
	if !grant.valid(e.now()) {
		return Record{}, "", ErrDenied
	}
	if err := e.Store.InTx(ctx, c.TenantID, func(ctx context.Context) error {
		return e.Store.RecordAudit(ctx, Audit{Command: c, Revision: rec.Revision})
	}); err != nil {
		return Record{}, "", err
	}
	return rec, body, nil
}

// ChangeWindow 表示同一租户历史的固定窗口和已返回位置。
type ChangeWindow struct {
	After, Through, Position int64
	Limit                    int32
}

// Changes 包含未经重建的领域事件和连续边界。
type Changes struct {
	Earliest, Last, Through, Next int64
	Events                        [][]byte
}

// InstanceChanges 在同一快照读取边界与原始事件，发现缺失不允许跳跃。
func (e *Engine) InstanceChanges(ctx context.Context, tenant string, w ChangeWindow) (Changes, error) {
	if w.Limit <= 0 {
		w.Limit = 256
	}
	if w.Position == 0 {
		w.Position = w.After
	}
	if w.Limit > 256 || w.Position < w.After {
		return Changes{}, ErrInvalid
	}
	return e.read(ctx, tenant, func(ctx context.Context) (Changes, error) {
		c, err := e.Store.ChangeBounds(ctx)
		if err != nil {
			return Changes{}, err
		}
		c.Through = w.Through
		if c.Through == 0 {
			c.Through = c.Last
		}
		if w.Position < c.Earliest-1 || w.Position > c.Through || c.Through > c.Last {
			return Changes{}, ErrRange.WithMetadata("earliest_seq", strconv.FormatInt(c.Earliest, 10)).
				WithMetadata("last_seq", strconv.FormatInt(c.Last, 10))
		}
		if w.Position == c.Through {
			return c, nil
		}
		n := min(c.Through-w.Position, int64(w.Limit))
		events, err := e.Store.ChangeBodies(ctx, w.Position, w.Position+n)
		if err != nil {
			return Changes{}, err
		}
		if int64(len(events)) != n {
			return Changes{}, ErrHistory
		}
		return c.page(w.Position, events)
	})
}

func (c Changes) page(position int64, events [][]byte) (Changes, error) {
	c.Next = position
	size := 0
	for _, body := range events {
		size += len(body) + 8
		if size > 1024*1024-2048 {
			break
		}
		c.Events = append(c.Events, body)
		c.Next++
	}
	if c.Next == position {
		return Changes{}, ErrHistory
	}
	return c, nil
}

func (e *Engine) protectNote(ctx context.Context, tenant string, op *Operation, note string) error {
	if op.Kind != Noted {
		return nil
	}
	if note == "" || !utf8.ValidString(note) || utf8.RuneCountInString(note) > 1024 {
		return ErrInvalid
	}
	op.RecordID = newID(e.now())
	var err error
	op.Cipher, op.KeyVersion, err = e.Notes.Seal(ctx, tenant, op.RecordID, note)
	return err
}
