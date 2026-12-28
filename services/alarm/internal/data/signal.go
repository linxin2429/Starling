package data

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

const keyCols = `id,policy_id,object_snapshot,dedup_tuple,dedup_values,coalesce(active_alarm_id::text,''),await_exit`

func scanKey(s scanner) (biz.KeyState, error) {
	var k biz.KeyState
	var obj, values []byte
	if err := s.Scan(&k.ID, &k.PolicyID, &obj, &k.Tuple, &values, &k.ActiveAlarmID, &k.AwaitExit); err != nil {
		return k, missing(err)
	}
	if err := decode(obj, &k.Object); err != nil {
		return k, err
	}
	if err := decode(values, &k.Values); err != nil {
		return k, err
	}
	return k, nil
}

// LockKey 首次竞争以对象和完整规范元组唯一键消歧，再取得该键独占锁。
func (r *Repository) LockKey(ctx context.Context, k biz.KeyState) (biz.KeyState, error) {
	return r.controlKey(ctx, k, biz.Exclusive)
}

func (r *Repository) controlKey(ctx context.Context, k biz.KeyState, mode biz.Lock) (biz.KeyState, error) {
	obj, err := encode(k.Object)
	if err != nil {
		return biz.KeyState{}, err
	}
	values, err := encode(k.Values)
	if err != nil {
		return biz.KeyState{}, err
	}
	if k.Tuple == nil {
		k.Tuple = []byte{}
	}
	tid, at := tenantID(ctx), r.now()
	if err := r.tx(ctx).Exec(`INSERT INTO alarm_key(id,tenant_id,policy_id,object_key,object_snapshot,dedup_tuple,
	dedup_values,await_exit,created_at,updated_at,created_by,updated_by)
	VALUES (?,?,?,?,?,?,?,false,?,?,?,?) ON CONFLICT (tenant_id,policy_id,object_key,dedup_tuple) DO NOTHING`,
		r.id(), tid, k.PolicyID, k.Object.Key(), string(obj), k.Tuple, string(values),
		at, at, system, system).Error; err != nil {
		return biz.KeyState{}, err
	}
	row := r.tx(ctx).Raw("SELECT "+keyCols+` FROM alarm_key WHERE tenant_id=? AND policy_id=?
		AND object_key=? AND dedup_tuple=?`+lock(mode), tid, k.PolicyID, k.Object.Key(), k.Tuple).Row()
	return scanKey(row)
}

// Key 按内部活动键读取当前事故指针和等待退出标识。
func (r *Repository) Key(ctx context.Context, id string, mode biz.Lock) (biz.KeyState, error) {
	q := "SELECT " + keyCols + " FROM alarm_key WHERE tenant_id=? AND id=?" + lock(mode)
	return scanKey(r.tx(ctx).Raw(q, tenantID(ctx), id).Row())
}

// SaveKey 只更新持续事故引用与手动解除的锁存位。
func (r *Repository) SaveKey(ctx context.Context, k biz.KeyState) error {
	return changed(r.tx(ctx).Exec(`UPDATE alarm_key SET active_alarm_id=?,await_exit=?,updated_at=?,updated_by=?
	WHERE tenant_id=? AND id=?`, optional(k.ActiveAlarmID), k.AwaitExit, r.now(), biz.Actor(ctx), tenantID(ctx), k.ID))
}

const cursorCols = "id,key_id,policy_revision,next_seq,gap_since,review_required"

func scanCursor(s scanner) (biz.Cursor, error) {
	var c biz.Cursor
	var gap sql.NullTime
	err := s.Scan(&c.ID, &c.KeyID, &c.Revision, &c.Next, &gap, &c.Review)
	c.GapSince = gap.Time
	return c, missing(err)
}

// HasCursor 在活动键锁内只读核对前代历史，禁止因核查不存在的游标而创建旧代记录。
func (r *Repository) HasCursor(ctx context.Context, id string, revision int64) (bool, error) {
	var exists bool
	err := r.tx(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM alarm_cursor
		WHERE tenant_id=? AND key_id=? AND policy_revision=?)`, tenantID(ctx), id, revision).Row().Scan(&exists)
	return exists, err
}

// LockCursor 为一键的一次发布初始化连续前缀，首次预期号为一。
func (r *Repository) LockCursor(ctx context.Context, id string, version int64) (biz.Cursor, error) {
	now, tid := r.now(), tenantID(ctx)
	if err := r.tx(ctx).Exec(`INSERT INTO alarm_cursor(id,tenant_id,key_id,policy_revision,next_seq,
	review_required,created_at,updated_at,created_by,updated_by)
	VALUES (?,?,?,?,1,false,?,?,?,?) ON CONFLICT (tenant_id,key_id,policy_revision) DO NOTHING`,
		r.id(), tid, id, version, now, now, system, system).Error; err != nil {
		return biz.Cursor{}, err
	}
	q := "SELECT " + cursorCols + " FROM alarm_cursor WHERE tenant_id=? AND key_id=? AND policy_revision=? FOR UPDATE"
	return scanCursor(r.tx(ctx).Raw(q, tid, id, version).Row())
}

// SaveCursor 单调更新连续号，绝不把查到的过期动作覆盖到已提交前缀。
func (r *Repository) SaveCursor(ctx context.Context, c biz.Cursor) error {
	return changed(r.tx(ctx).Exec(`UPDATE alarm_cursor SET next_seq=?,gap_since=?,updated_at=?
	WHERE tenant_id=? AND id=? AND next_seq<=?`, c.Next, stamp(c.GapSince), r.now(), tenantID(ctx), c.ID, c.Next))
}

// CursorNext 返回恢复所需的原始序列位置和封存上界，不跨事务持有锁。
func (r *Repository) CursorNext(ctx context.Context, id string) (biz.Position, error) {
	var pos biz.Position
	var err error
	tid := tenantID(ctx)
	q := "SELECT " + cursorCols + " FROM alarm_cursor WHERE tenant_id=? AND id=?"
	pos.Cursor, err = scanCursor(r.tx(ctx).Raw(q, tid, id).Row())
	if err != nil {
		return pos, err
	}
	pos.Key, err = r.Key(ctx, pos.Cursor.KeyID, biz.Unlocked)
	if err != nil {
		return pos, err
	}
	pos.Fence, err = r.Fence(ctx, pos.Cursor.KeyID, pos.Cursor.Revision)
	if err != nil {
		return pos, err
	}
	row := r.tx(ctx).Raw("SELECT "+signalCols+` FROM alarm_signal WHERE tenant_id=? AND cursor_id=?
	AND outcome=2 ORDER BY seq LIMIT 1`, tid, id).Row()
	pending, err := scanSignal(row)
	if errors.Is(err, sql.ErrNoRows) {
		return pos, nil
	}
	if err != nil {
		return pos, err
	}
	pos.Waiting = true
	if pending.Signal.Sequence == pos.Cursor.Next {
		pos.Pending = &pending
	}
	return pos, nil
}

// SealCursor 只有原始封存清单明确不兼容时才能跳过旧动作，不清除活动实例。
func (r *Repository) SealCursor(ctx context.Context, c biz.Cursor, through int64, reason string) error {
	tid := tenantID(ctx)
	if err := r.tx(ctx).Exec(`UPDATE alarm_signal_fence SET skipped_from=?,reason=?,updated_at=?
	WHERE tenant_id=? AND key_id=? AND previous_revision=?`,
		c.Next, reason, r.now(), tid, c.KeyID, c.Revision).Error; err != nil {
		return err
	}
	if err := r.skipPending(ctx, "cursor_id=?", c.ID, reason); err != nil {
		return err
	}
	c.Next, c.GapSince = through+1, time.Time{}
	if err := r.SaveCursor(ctx, c); err != nil {
		return err
	}
	key, err := r.Key(ctx, c.KeyID, biz.Exclusive)
	if err != nil || key.ActiveAlarmID == "" {
		return err
	}
	return r.MarkReview(ctx, []string{key.ActiveAlarmID}, reason)
}

// SaveFence 重复页仅可前推完成位。尾号、兼容性和状态代任一冲突都回滚该页。
func (r *Repository) SaveFence(ctx context.Context, f biz.Fence) error {
	at := r.now()
	res := r.tx(ctx).Exec(`INSERT INTO alarm_signal_fence AS f(id,tenant_id,policy_id,key_id,previous_revision,
	next_revision,final_seq,compatible,state_epoch,done,reason,created_at,updated_at,created_by,updated_by)
	VALUES(?,?,?,?,?,?,?,?,?,?,'',?,?,?,?) ON CONFLICT(tenant_id,key_id,next_revision)
	DO UPDATE SET done=f.done OR excluded.done,updated_at=excluded.updated_at WHERE
	f.previous_revision=excluded.previous_revision AND f.policy_id=excluded.policy_id AND
	f.final_seq=excluded.final_seq AND f.compatible=excluded.compatible AND
	f.state_epoch IS NOT DISTINCT FROM excluded.state_epoch`,
		r.id(), tenantID(ctx), f.PolicyID, f.KeyID, f.Previous, f.Next, f.Final, f.Compatible, optional(f.StateEpoch),
		f.Done, at, at, system, system)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return biz.ErrSignal
	}
	return nil
}

// Fence 查找指定前版的不可变交接信息。无记录与尾号为零严格区分。
func (r *Repository) Fence(ctx context.Context, id string, revision int64) (*biz.Fence, error) {
	var f biz.Fence
	err := r.tx(ctx).Raw(`SELECT policy_id,key_id,previous_revision,next_revision,final_seq,
	compatible,done,coalesce(state_epoch::text,'') FROM alarm_signal_fence
	WHERE tenant_id=? AND key_id=? AND previous_revision=?`, tenantID(ctx), id, revision).Row().
		Scan(&f.PolicyID, &f.KeyID, &f.Previous, &f.Next, &f.Final, &f.Compatible, &f.Done, &f.StateEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &f, nil
}

// AllFenced 在策略切换锁下查找漏列或倒退的前缀，缺行与等待中是不同诊断。
func (r *Repository) AllFenced(ctx context.Context, v biz.Release) (bool, error) {
	var missing, pending bool
	tid := tenantID(ctx)
	err := r.tx(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM alarm_key k JOIN alarm_cursor c
	ON c.tenant_id=k.tenant_id AND c.key_id=k.id AND c.policy_revision=?
	LEFT JOIN alarm_signal_fence f ON f.tenant_id=c.tenant_id AND f.key_id=c.key_id AND f.next_revision=?
	WHERE k.tenant_id=? AND k.policy_id=? AND (f.id IS NULL OR f.final_seq<c.next_seq-1)),
	EXISTS (SELECT 1 FROM alarm_signal_fence WHERE tenant_id=? AND policy_id=? AND next_revision=? AND NOT done)`,
		v.Previous, v.Revision, tid, v.ResourceID, tid, v.ResourceID, v.Revision).Row().Scan(&missing, &pending)
	if err != nil {
		return false, err
	}
	if missing {
		return false, biz.ErrHistory
	}
	return !pending, nil
}

const signalCols = "id,cursor_id,request_id,digest,signal,result,created_at,review_required"

func scanSignal(row scanner) (biz.StoredSignal, error) {
	var v biz.StoredSignal
	var signal, result []byte
	var review bool
	err := row.Scan(&v.ID, &v.CursorID, &v.RequestID, &v.Digest, &signal, &result, &v.CreatedAt, &review)
	if err != nil {
		return v, err
	}
	if err := decode(signal, &v.Signal); err != nil {
		return v, err
	}
	if err := decode(result, &v.Result); err != nil {
		return v, err
	}
	v.Result.Review = review
	return v, nil
}

// Signal 取原始动作及当前业务结论。
func (r *Repository) Signal(ctx context.Context, id string) (biz.StoredSignal, error) {
	q := "SELECT " + signalCols + " FROM alarm_signal WHERE tenant_id=? AND action_id=?"
	v, err := scanSignal(r.tx(ctx).Raw(q, tenantID(ctx), id).Row())
	return v, missing(err)
}

// Duplicate 复核动作与序列两个唯一维度。分别命中两行即为冲突。
func (r *Repository) Duplicate(ctx context.Context, cursor string, s biz.Signal) (*biz.StoredSignal, error) {
	rows, err := collect(r.tx(ctx).Raw("SELECT "+signalCols+` FROM alarm_signal WHERE tenant_id=?
	AND (action_id=? OR (cursor_id=? AND seq=?)) LIMIT 2`, tenantID(ctx), s.ActionID, cursor, s.Sequence), scanSignal)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	if len(rows) > 1 {
		return nil, biz.ErrSignal
	}
	return &rows[0], nil
}

// SaveSignal 原动作插入后只允许从暂存态前进。并发不同业务键上的同一动作也必须冲突。
func (r *Repository) SaveSignal(ctx context.Context, v biz.StoredSignal, create bool) error {
	result, err := encode(v.Result)
	if err != nil {
		return err
	}
	fields := map[string]any{"result": string(result), "outcome": v.Result.Outcome, "review_required": v.Result.Review}
	if create {
		input, err := encode(v.Signal)
		if err != nil {
			return err
		}
		fields["cursor_id"], fields["request_id"], fields["action_id"] = v.CursorID, v.RequestID, v.Signal.ActionID
		fields["policy_id"], fields["policy_revision"] = v.Signal.PolicyID, v.Signal.PolicyRevision
		fields["seq"], fields["digest"], fields["signal"] = v.Signal.Sequence, v.Digest, string(input)
	}
	err = r.store(ctx, "alarm_signal", v.ID, system, fields, create)
	if db.SQLState(err) == db.SQLStateUniqueViolation {
		return biz.ErrSignal
	}
	return err
}

// Waiting 按已有游标锁下的真实暂存数执行键级预算。
func (r *Repository) Waiting(ctx context.Context, id string) (int, error) {
	var n int
	err := r.tx(ctx).Raw("SELECT count(1) FROM alarm_signal WHERE tenant_id=? AND cursor_id=? AND outcome=2",
		tenantID(ctx), id).Row().Scan(&n)
	return n, err
}

// AwakenSignals 本地指针确认后立即唤醒已接管的动作。已进入人工复核的游标不自动重开。
func (r *Repository) AwakenSignals(ctx context.Context, policyID string, at time.Time) error {
	return r.tx(ctx).Exec(`UPDATE alarm_work w SET due_at=?,updated_at=? WHERE w.tenant_id=? AND w.kind='gap'
	AND w.due_at IS NOT NULL AND EXISTS (SELECT 1 FROM alarm_signal s WHERE s.tenant_id=w.tenant_id
	AND s.policy_id=? AND s.cursor_id=w.target_id AND s.outcome=2)`, at, at, tenantID(ctx), policyID).Error
}

func (r *Repository) skipPending(ctx context.Context, clause, id, reason string) error {
	tid := tenantID(ctx)
	res := r.tx(ctx).Exec(`UPDATE alarm_signal SET outcome=3,review_required=false,updated_at=?,
	result=jsonb_build_object('Outcome',3,'Reason',?::text,'CurrentSeq',seq)
	WHERE tenant_id=? AND outcome=2 AND `+clause, r.now(), reason, tid, id)
	if res.Error != nil || res.RowsAffected == 0 {
		return res.Error
	}
	return r.AdjustUsage(ctx, "waiting", -int(res.RowsAffected), 0)
}

// StopPolicy 同步阻断待派发、旧信号和自动升级，现有活动实例转入人工复核。
func (r *Repository) StopPolicy(ctx context.Context, id string, at time.Time) error {
	tid := tenantID(ctx)
	if err := r.skipPending(ctx, "policy_id=?", id, biz.Disabled); err != nil {
		return err
	}
	if err := r.tx(ctx).Exec(`UPDATE alarm_instance SET review_required=true,updated_at=?
	WHERE tenant_id=? AND policy_id=? AND state BETWEEN 1 AND 3`, at, tid, id).Error; err != nil {
		return err
	}
	return r.cancelPending(ctx, "policy_id=?", id, at)
}
