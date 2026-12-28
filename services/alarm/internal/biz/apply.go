package biz

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Signals 在单一租户事务里按完整活动键和序列锁定原始事实。
type Signals interface {
	LockKey(ctx context.Context, key KeyState) (KeyState, error)
	Key(ctx context.Context, id string, lock Lock) (KeyState, error)
	SaveKey(ctx context.Context, key KeyState) error
	HasCursor(ctx context.Context, keyID string, revision int64) (bool, error)
	LockCursor(ctx context.Context, keyID string, revision int64) (Cursor, error)
	SaveCursor(ctx context.Context, cursor Cursor) error
	CursorNext(ctx context.Context, id string) (Position, error)
	SealCursor(ctx context.Context, cursor Cursor, through int64, reason string) error
	SaveFence(ctx context.Context, f Fence) error
	Fence(ctx context.Context, keyID string, revision int64) (*Fence, error)
	AllFenced(ctx context.Context, v Release) (bool, error)
	Signal(ctx context.Context, actionID string) (StoredSignal, error)
	Duplicate(ctx context.Context, cursorID string, s Signal) (*StoredSignal, error)
	SaveSignal(ctx context.Context, s StoredSignal, create bool) error
	Waiting(ctx context.Context, cursorID string) (int, error)
	AwakenSignals(ctx context.Context, policyID string, at time.Time) error
	StopPolicy(ctx context.Context, id string, at time.Time) error
	Incident(ctx context.Context, id string, lock Lock) (Incident, error)
	SaveIncident(ctx context.Context, i Incident, change string) error
	AddRecord(ctx context.Context, record Record) error
	Record(ctx context.Context, id string, created time.Time) (Record, error)
	PublishChange(ctx context.Context, c Change) error
}

// Position 是恢复进程在锁外查证时的连续进度快照。
type Position struct {
	Cursor  Cursor
	Key     KeyState
	Pending *StoredSignal
	Fence   *Fence
	Waiting bool
}

type verification struct {
	current func() bool
	until   time.Time
	skipped bool
}

type application struct {
	stored StoredSignal
	r      Release
	key    KeyState
	cursor Cursor
	fence  *Fence
	proof  verification
	exists bool
	gate   Outcome
	change Change
}

func (e *Engine) verifySignal(ctx context.Context, s Signal, v Release) (verification, error) {
	scope, err := e.authorize(ctx, s.TenantID, v.Grant)
	if err != nil {
		return verification{}, err
	}
	if s.Object.Platform == nil {
		ok, err := e.verifyMembership(ctx, s)
		if err != nil {
			return verification{}, err
		}
		if !ok {
			return verification{}, ErrDenied
		}
	}
	return verification{until: scope.ValidUntil, current: scope.Current}, nil
}

func (e *Engine) verifyMembership(ctx context.Context, s Signal) (bool, error) {
	ref := Member{DeviceID: s.Object.DeviceID, ActionID: s.ActionID, SegmentID: s.SegmentID, Revision: s.ScopeRevision}
	allowed, err := e.Peers.Members(ctx, s.TenantID, s.PolicyID, s.PolicyRevision, []Member{ref})
	if err != nil {
		return false, err
	}
	if len(allowed) != 1 {
		return false, ErrUnavailable
	}
	return allowed[0], nil
}

// Apply 完成 RPC 幂等校验和业务动作幂等校验。已接管而未执行的响应保持 BUFFERED。
func (e *Engine) Apply(ctx context.Context, c Command, s Signal) (Result, error) {
	if s.TenantID != c.TenantID || c.ID != s.ActionID {
		return Result{}, ErrSignal
	}
	if err := s.Envelope(); err != nil {
		return Result{}, err
	}
	if s.Simulated || s.Backfill {
		return Result{Outcome: Skipped, Reason: "NON_LIVE"}, nil
	}
	if r, ok, err := e.replay[Result](ctx, c); ok || err != nil {
		r.Duplicate = ok
		return r, err
	}
	if !e.enabled(c.TenantID) {
		return e.existingSignal(ctx, s)
	}
	input, err := e.prepareSignal(ctx, s, c.RequestID, false)
	if err != nil {
		return Result{}, err
	}
	fresh := false
	r, err := e.write(ctx, c, func(ctx context.Context, a *Audit) (Result, error) {
		result, err := e.commitSignal(ctx, &input, false)
		fresh = !input.exists
		a.Revision, a.Reason, a.Count = result.Revision, result.Reason, result.CurrentSeq
		return result, err
	})
	r.Duplicate = err == nil && !fresh
	e.committed(ctx, c.TenantID, input.change, err)
	return r, err
}

func (e *Engine) existingSignal(ctx context.Context, s Signal) (Result, error) {
	return e.read(ctx, s.TenantID, func(ctx context.Context) (Result, error) {
		existing, err := e.Store.Signal(ctx, s.ActionID)
		if errorx.IsCode(err, errorx.CodeNotFound) {
			return Result{}, ErrDenied
		}
		if err != nil {
			return Result{}, err
		}
		digest, err := Digest(s)
		if err != nil {
			return Result{}, err
		}
		if !bytes.Equal(digest, existing.Digest) {
			return Result{}, ErrSignal
		}
		existing.Result.Duplicate = true
		return existing.Result, nil
	})
}

func (e *Engine) prepareSignal(ctx context.Context, s Signal, request string, skipped bool) (application, error) {
	r, err := e.release(ctx, s.TenantID, Policy, s.PolicyID, s.PolicyRevision)
	if err != nil {
		return application{}, err
	}
	if _, err = s.Validate(r); err != nil {
		return application{}, err
	}
	digest, err := Digest(s)
	if err != nil {
		return application{}, err
	}
	now := e.now()
	a := application{r: r, stored: StoredSignal{
		ID: newID(now), RequestID: request, Signal: s, Digest: digest, CreatedAt: now,
	}}
	if skipped {
		a.proof.skipped = true
		return a, nil
	}
	proof, err := e.verifySignal(ctx, s, r)
	if err == nil {
		a.proof = proof
	}
	// 外部依赖不可用只允许持久暂存。明确撤权也必须等原动作终态，不能凭当前权限跳号。
	return a, nil
}

func (e *Engine) commitSignal(ctx context.Context, a *application, recovering bool) (Result, error) {
	s := a.stored.Signal
	p, err := e.Store.Resource(ctx, Policy, s.PolicyID, Shared)
	if err != nil {
		return Result{}, err
	}
	if err := e.lockPosition(ctx, a, p); err != nil {
		return Result{}, err
	}
	if a.exists && (!recovering || a.stored.Result.Outcome != Buffered) {
		return a.stored.Result, nil
	}
	result, err := e.onSequence(ctx, a)
	if err != nil {
		return Result{}, err
	}
	a.stored.Result = result
	if err := e.Store.SaveSignal(ctx, a.stored, !a.exists); err != nil {
		return Result{}, err
	}
	if err := e.Store.SaveCursor(ctx, a.cursor); err != nil {
		return Result{}, err
	}
	if err := e.acknowledgeSequence(ctx, a); err != nil {
		return Result{}, err
	}
	if !recovering {
		if err := e.planRecovery(ctx, *a); err != nil {
			return Result{}, err
		}
	}
	if a.change.Control {
		if err := e.Store.PublishChange(ctx, a.change); err != nil {
			return Result{}, err
		}
	}
	return result, nil
}

func (e *Engine) acknowledgeSequence(ctx context.Context, a *application) error {
	if a.fence != nil && !a.fence.Done && a.cursor.Next == a.fence.Final+1 {
		a.fence.Done = true
		if err := e.Store.SaveFence(ctx, *a.fence); err != nil {
			return err
		}
	}
	if a.exists && a.stored.Result.Outcome != Buffered {
		if err := e.Store.AdjustUsage(ctx, "waiting", -1, e.Config.WaitingLimit); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) lockPosition(ctx context.Context, a *application, p Resource) error {
	s := a.stored.Signal
	r, err := e.Store.Release(ctx, Policy, s.PolicyID, s.PolicyRevision)
	if err != nil {
		return err
	}
	tuple, err := s.Validate(r)
	if err != nil {
		return err
	}
	a.r = r
	a.key, err = e.Store.LockKey(ctx, KeyState{PolicyID: s.PolicyID, Object: s.Object, Tuple: tuple, Values: s.Values})
	if err != nil {
		return err
	}
	a.cursor, err = e.Store.LockCursor(ctx, a.key.ID, r.Revision)
	if err != nil {
		return err
	}
	a.stored.CursorID = a.cursor.ID
	if err := e.checkDuplicate(ctx, a, s); err != nil {
		return err
	}
	a.fence, err = e.Store.Fence(ctx, a.key.ID, r.Revision)
	if err != nil {
		return err
	}
	a.gate, err = p.Gate(s, a.fence)
	if err != nil {
		return err
	}
	if p.Status == Handover && p.Desired == r.Revision {
		a.gate, err = e.handoffGate(ctx, p.Active, a.key.ID, r.Sealed)
	}
	return err
}

// 调用方已持有策略共享锁和活动键排他锁。只有清单读完且本键没有前代游标，才能按新键放行。
// 前代游标即使尚未推进，也可能保存已接管的待核实动作，不能仅凭清单缺行越过交接。
func (e *Engine) handoffGate(ctx context.Context, previous int64, keyID string, sealed bool) (Outcome, error) {
	prev, err := e.Store.Fence(ctx, keyID, previous)
	if err != nil {
		return 0, err
	}
	if prev != nil && prev.Done {
		return Applied, nil
	}
	if prev != nil || !sealed {
		return Buffered, nil
	}
	exists, err := e.Store.HasCursor(ctx, keyID, previous)
	if err != nil || exists {
		return Buffered, err
	}
	return Applied, nil
}

func (e *Engine) checkDuplicate(ctx context.Context, a *application, s Signal) error {
	dup, err := e.Store.Duplicate(ctx, a.cursor.ID, s)
	if err != nil {
		return err
	}
	if dup != nil {
		if dup.CursorID != a.cursor.ID || dup.Signal.ActionID != s.ActionID ||
			!bytes.Equal(a.stored.Digest, dup.Digest) {
			return ErrSignal
		}
		a.exists, a.stored = true, *dup
	}
	return nil
}

func (e *Engine) onSequence(ctx context.Context, a *application) (Result, error) {
	s := a.stored.Signal
	switch {
	case a.gate == Skipped:
		return Result{Outcome: Skipped, CurrentSeq: s.Sequence, Reason: "BLOCKED_REVISION"}, nil
	case a.gate == Stale || s.Sequence < a.cursor.Next:
		return Result{Outcome: Stale, CurrentSeq: a.cursor.Next - 1, Reason: "RETIRED"}, nil
	case a.cursor.Review, a.gate == Buffered, s.Sequence > a.cursor.Next, !a.proof.valid(e.now()):
		return e.buffer(ctx, a)
	}
	if a.proof.skipped {
		a.change = s.skip(e.now(), "CANCELED_AT_SOURCE")
	} else {
		current, err := e.active(ctx, a.key)
		if err != nil {
			return Result{}, err
		}
		a.change, err = a.key.Accept(s, current, a.r.Definition, e.now())
		if err != nil {
			return Result{}, err
		}
	}
	a.cursor.Next++
	a.cursor.GapSince = time.Time{}
	if err := e.persistChange(ctx, &a.change, a.key); err != nil {
		return Result{}, err
	}
	return a.change.Result, nil
}

func (e *Engine) buffer(ctx context.Context, a *application) (Result, error) {
	next := a.cursor.Next
	if a.cursor.GapSince.IsZero() {
		a.cursor.GapSince = e.now()
	}
	if !a.exists {
		waiting, err := e.Store.Waiting(ctx, a.cursor.ID)
		if err != nil {
			return Result{}, err
		}
		limit := e.Config.WaitingLimit
		if a.stored.Signal.Sequence != next {
			if waiting >= e.Config.GapLimit {
				return Result{}, ErrQuota
			}
		} else {
			limit += e.Config.PolicyLimit
		}
		if err := e.Store.AdjustUsage(ctx, "waiting", 1, limit); err != nil {
			return Result{}, err
		}
	}
	return Result{Outcome: Buffered, Reason: "AWAIT_PROOF", CurrentSeq: next - 1, Review: a.cursor.Review}, nil
}

func (e *Engine) planRecovery(ctx context.Context, a application) error {
	if a.cursor.Review {
		return nil
	}
	now := e.now()
	if a.stored.Result.Outcome == Buffered {
		now = now.Add(e.Config.GapTimeout)
	} else {
		n, err := e.Store.Waiting(ctx, a.cursor.ID)
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
	}
	return e.schedule(ctx, Gap, a.cursor.ID, a.cursor.Revision, now)
}

func (e *Engine) active(ctx context.Context, key KeyState) (Incident, error) {
	if key.ActiveAlarmID == "" {
		return Incident{}, nil
	}
	return e.Store.Incident(ctx, key.ActiveAlarmID, Exclusive)
}

// SignalResult 读取当前业务结论，不复用最初的 RPC 响应。
func (e *Engine) SignalResult(ctx context.Context, tenant, id string) (Result, error) {
	return e.read(ctx, tenant, func(ctx context.Context) (Result, error) {
		s, err := e.Store.Signal(ctx, id)
		if err != nil {
			return Result{}, err
		}
		return s.Result, nil
	})
}

func (p Position) pending() bool {
	return !p.Cursor.Review && (p.Waiting || p.Fence != nil && !p.Fence.Done)
}

func (e *Engine) recoverGap(ctx context.Context, w Work) error {
	pos, err := e.read(ctx, w.TenantID, func(ctx context.Context) (Position, error) {
		return e.Store.CursorNext(ctx, w.TargetID)
	})
	if err != nil {
		return err
	}
	if !pos.pending() {
		return e.deferTo(ctx, w, time.Time{})
	}
	p, err := e.resource(ctx, w.TenantID, Policy, pos.Key.PolicyID)
	if err != nil {
		return err
	}
	if p.Stopped() {
		return e.deferTo(ctx, w, time.Time{})
	}
	if p.Status == Preparing || !e.enabled(w.TenantID) {
		return e.delayRecovery(ctx, w, pos)
	}
	a, err := e.recoverySignal(ctx, w, pos)
	if err != nil {
		return err
	}
	if !a.proof.skipped && a.proof.until.IsZero() {
		return ErrUnavailable
	}
	err = e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		result, err := e.commitSignal(ctx, &a, true)
		if err != nil {
			return time.Time{}, err
		}
		if result.Outcome == Buffered {
			return time.Time{}, ErrUnavailable
		}
		audit := Audit{
			Command: auditCommand(w.TenantID, "signal", "reconcile", a.stored.Signal.ActionID),
			Reason:  result.Reason, Revision: result.Revision, Count: result.CurrentSeq,
		}
		if err := e.Store.RecordAudit(ctx, audit); err != nil {
			return time.Time{}, err
		}
		return e.now(), nil
	})
	e.committed(ctx, w.TenantID, a.change, err)
	return err
}

func (e *Engine) recoverySignal(ctx context.Context, w Work, pos Position) (application, error) {
	if pos.Pending != nil {
		v, err := e.prepareSignal(ctx, pos.Pending.Signal, pos.Pending.RequestID, false)
		if err != nil || !v.proof.until.IsZero() {
			return v, err
		}
	}
	ref := Signal{
		TenantID: w.TenantID, PolicyID: pos.Key.PolicyID, PolicyRevision: pos.Cursor.Revision,
		Object: pos.Key.Object, Values: pos.Key.Values, Sequence: pos.Cursor.Next,
	}
	result, err := e.Peers.Recover(ctx, w.TenantID, ref)
	if err != nil {
		if errorx.IsCode(err, errorx.CodeNotFound) {
			return application{}, ErrHistory
		}
		return application{}, err
	}
	if !result.matches(ref) {
		return application{}, ErrSignal
	}
	return e.prepareSignal(ctx, result.Signal, result.RequestID, result.Skipped)
}

func (result Recovery) matches(ref Signal) bool {
	s := result.Signal
	if s.Envelope() != nil || s.TenantID != ref.TenantID || s.PolicyID != ref.PolicyID ||
		s.PolicyRevision != ref.PolicyRevision ||
		s.Object.Key() != ref.Object.Key() || !slices.Equal(s.Values, ref.Values) || s.Sequence != ref.Sequence ||
		s.Simulated || s.Backfill || !IsID(result.RequestID) {
		return false
	}
	return true
}

func (p verification) valid(now time.Time) bool {
	return p.skipped || now.Before(p.until) && (p.current == nil || p.current())
}

// 准备中的修订和批次暂停可能长期没有对端错误，仍须按首次阻塞时间移交复核。
func (e *Engine) delayRecovery(ctx context.Context, w Work, pos Position) error {
	since := w.CreatedAt
	if gap := pos.Cursor.GapSince; !gap.IsZero() && gap.Before(since) {
		since = gap
	}
	if e.now().Sub(since) < e.Config.ManualAfter {
		return e.deferTo(ctx, w, e.now().Add(e.Config.GapTimeout))
	}
	return e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		return time.Time{}, e.holdGap(ctx, w, "GAP_TIMEOUT")
	})
}
