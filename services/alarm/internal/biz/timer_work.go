package biz

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

func (e *Engine) newTimer(ctx context.Context, t Timer) error {
	t.ID = newID(e.now())
	t.NextCheck = e.now()
	if err := e.Store.SaveTimer(ctx, t, true); err != nil {
		return err
	}
	return e.schedule(ctx, TimerWork, t.ID, t.Version, t.NextCheck)
}

func (e *Engine) cancelTimer(ctx context.Context, i Incident) error {
	t, err := e.Store.FindTimer(ctx, EscalationTimer, i.ID, int64(i.Stage)+1, Exclusive)
	if errorx.IsCode(err, errorx.CodeNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if t.done() {
		return nil
	}
	t.State, t.NextCheck = Cancel, e.now()
	if err := e.Store.SaveTimer(ctx, t, false); err != nil {
		return err
	}
	return e.schedule(ctx, TimerWork, t.ID, t.Version, t.NextCheck)
}

func (t Timer) done() bool { return t.State == Canceled || t.State == Fired || t.State == Review }

func (e *Engine) register(ctx context.Context, w Work) error {
	t, err := e.read(ctx, w.TenantID, func(ctx context.Context) (Timer, error) {
		return e.Store.Timer(ctx, w.TargetID, Unlocked)
	})
	if err != nil {
		return err
	}
	if t.done() {
		return e.deferTo(ctx, w, time.Time{})
	}
	if t.State != Cancel && !e.enabled(w.TenantID) {
		return e.deferTo(ctx, w, e.now().Add(time.Minute))
	}
	if t.State == Cancel || t.State == Register && w.Attempt <= 1 {
		return e.sendTimer(ctx, w, t)
	}
	proof, err := e.Peers.CheckTimer(ctx, t)
	if errorx.IsCode(err, errorx.CodeNotFound) {
		if t.State == Register && e.now().Before(t.FireAt.Add(24*time.Hour)) {
			return e.sendTimer(ctx, w, t)
		}
		proof = Proof{State: "MISSING"}
	} else if err != nil {
		return err
	}
	proof.Authoritative = true
	return e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		return e.resolveTimer(ctx, t, proof)
	})
}

func (e *Engine) sendTimer(ctx context.Context, w Work, t Timer) error {
	out, err := e.Peers.RegisterTimers(ctx, []Timer{t}, t.State == Cancel)
	if err != nil {
		return err
	}
	if len(out) != 1 {
		return ErrSignal
	}
	return e.settleTimer(ctx, w, t, out[0])
}

func (e *Engine) settleTimer(ctx context.Context, w Work, t, accepted Timer) error {
	if accepted.Version != t.Version || accepted.Key != t.Key || accepted.Kind != t.Kind ||
		accepted.TenantID != t.TenantID || !accepted.FireAt.Equal(t.FireAt) ||
		(accepted.State == Canceled) != (t.State == Cancel) {
		return ErrSignal
	}
	return e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		cur, err := e.Store.Timer(ctx, t.ID, Exclusive)
		if err != nil {
			return time.Time{}, err
		}
		if cur.State != t.State {
			return cur.NextCheck, nil
		}
		cur.State, cur.FireID = accepted.State, accepted.FireID
		switch cur.State {
		case Canceled:
			cur.NextCheck = time.Time{}
		case Registered:
			if !IsID(cur.FireID) {
				return time.Time{}, ErrSignal
			}
			cur.NextCheck = cur.FireAt.Add(e.Config.OverdueGrace)
		case Verify:
			cur.NextCheck = e.now()
		default:
			return time.Time{}, ErrSignal
		}
		return cur.NextCheck, e.Store.SaveTimer(ctx, cur, false)
	})
}

// Fire 只消费受信 scheduler 到期事件。不明确的证据转权威查询，不使用本地时间补造。
func (e *Engine) Fire(ctx context.Context, p Proof) error {
	p.Authoritative = false
	return e.Store.InTx(ctx, p.TenantID, func(ctx context.Context) error {
		t, err := e.Store.FindTimer(ctx, p.Kind, p.Key, p.Version, Unlocked)
		if errorx.IsCode(err, errorx.CodeNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		next, err := e.resolveTimer(ctx, t, p)
		if err != nil || next.IsZero() {
			return err
		}
		return e.schedule(ctx, TimerWork, t.ID, t.Version, next)
	})
}

func (e *Engine) resolveTimer(ctx context.Context, t Timer, p Proof) (time.Time, error) {
	i, v, err := e.timerInstance(ctx, t)
	if err != nil {
		return time.Time{}, err
	}
	cur, err := e.Store.Timer(ctx, t.ID, Exclusive)
	if err != nil {
		return time.Time{}, err
	}
	if cur.done() || cur.State == Cancel {
		return cur.NextCheck, nil
	}
	prior := cur.FireID
	state, reason := cur.VerifyProof(p, e.now())
	if state == Fired && !e.enabled(t.TenantID) {
		state = Verify
	}
	cur.State, cur.NextCheck = state, time.Time{}
	switch state {
	case Registered:
		cur.NextCheck = maxTime(e.now().Add(time.Second), cur.FireAt.Add(e.Config.OverdueGrace))
	case Verify:
		cur.NextCheck = e.now().Add(time.Second)
	case Fired:
		cur.FireID = p.FireID
		if err := e.elapsed(ctx, cur, i, v); err != nil {
			return time.Time{}, err
		}
	case Review:
	default:
		return time.Time{}, ErrInvalid
	}
	if err := e.Store.SaveTimer(ctx, cur, false); err != nil {
		return time.Time{}, err
	}
	a := Audit{
		Command: auditCommand(t.TenantID, "timer", "resolve", t.ID), State: state,
		Revision: cur.Version, Reason: classification(reason),
	}
	return cur.NextCheck, e.recordTimerAudit(ctx, a, prior, p)
}

// 权威查单可以补回丢失的登记回包。若同代已有登记编号，记录原编号和新证据的组合摘要用于复核。
func (e *Engine) recordTimerAudit(ctx context.Context, a Audit, prior string, p Proof) error {
	if p.Authoritative && a.State == Fired {
		sum, err := Digest(struct {
			Previous string
			Evidence Proof
		}{Previous: prior, Evidence: p})
		if err != nil {
			return err
		}
		a.Digest = sum
		switch {
		case prior == "":
			a.Reason = "RECOVERED_FIRE_ID"
		case prior != p.FireID:
			a.Reason = "REPLACED_FIRE_ID"
		default:
			a.Reason = "AUTHORITATIVE_FIRED"
		}
	}
	return e.Store.RecordAudit(ctx, a)
}

func (e *Engine) elapsed(ctx context.Context, t Timer, i Incident, v Release) error {
	if t.Kind == StormTimer {
		b, err := e.Store.Bucket(ctx, t.Key, Exclusive)
		if err != nil {
			return err
		}
		if b.Sealed || t.Version != 1 || !b.Due.Equal(t.FireAt) {
			return nil
		}
		b.Sealed = true
		if err := e.Store.SaveBucket(ctx, b); err != nil {
			return err
		}
		return e.schedule(ctx, SealBucket, b.ID, 1, e.now())
	}
	change, coalesced := i.Advance(t, v.Definition.Escalations, e.now())
	if change.Incident.ID == "" {
		return nil
	}
	for idx := range coalesced {
		rec := coalesced[idx]
		if err := e.Store.AddRecord(ctx, rec); err != nil {
			return err
		}
	}
	if err := e.planCandidate(ctx, &change); err != nil {
		return err
	}
	if err := e.Store.SaveIncident(ctx, change.Incident, change.Record.Change); err != nil {
		return err
	}
	return e.Store.AddRecord(ctx, change.Record)
}

func (e *Engine) timerInstance(ctx context.Context, t Timer) (Incident, Release, error) {
	var i Incident
	var v Release
	if !t.done() && t.Kind == EscalationTimer {
		ref, err := e.Store.Incident(ctx, t.Key, Unlocked)
		if err != nil {
			return i, v, err
		}
		_, i, v, err = e.lockInstance(ctx, ref)
		if err != nil {
			return i, v, err
		}
	}
	return i, v, nil
}
