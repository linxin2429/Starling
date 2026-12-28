package subscription

import (
	"slices"
	"time"
)

// ValidateReceipts 在任何实际操作前整包校验，拒绝重复位置与非法组合。
func ValidateReceipts(method string, generation int64, receipts []Receipt) error {
	if generation < 1 || len(receipts) < 1 || len(receipts) > MaxBatch {
		return ErrInvalid
	}
	positions := make(map[int64]bool, len(receipts))
	for _, r := range receipts {
		if r.Position < 1 || positions[r.Position] || r.Token == (Hash{}) || !r.valid(method) {
			return ErrInvalid
		}
		positions[r.Position] = true
	}
	return nil
}

func (r Receipt) valid(method string) bool {
	if r.Duration%time.Microsecond != 0 {
		return false
	}
	switch method {
	case "ack":
		return r.Duration == 0 && r.Reason == ""
	case "nack":
		return r.Duration >= 0 && r.Duration <= MaxLease &&
			slices.Contains([]string{"TRANSIENT", "BUSY", "INVALID_PAYLOAD"}, r.Reason)
	case "extend":
		return r.Duration >= time.Second && r.Duration <= time.Minute && r.Reason == ""
	default:
		return false
	}
}

// Settle 对整批已经锁定的租约执行逐项操作。只有显式确认才可能推进连续进度。
func (s *Snapshot) Settle(method string, actor Actor, generation int64, items []Receipt, now time.Time,
) (ReceiptBatch, error) {
	if err := ValidateReceipts(method, generation, items); err != nil {
		return ReceiptBatch{}, err
	}
	if method == "extend" && s.Group.Paused {
		return ReceiptBatch{}, ErrPaused
	}
	out := ReceiptBatch{Generation: s.Group.Generation, Results: make([]ReceiptResult, len(items))}
	for i, r := range items {
		out.Results[i] = s.applyReceipt(method, actor, generation, r, now)
	}
	for s.Group.Committed < s.Group.Issued {
		next := s.Group.Committed + 1
		if s.Leases[next].Acked.IsZero() {
			break
		}
		s.Group.Committed = next
	}
	out.Committed = s.Group.Committed
	return out, nil
}

func (s *Snapshot) applyReceipt(method string, actor Actor, generation int64, r Receipt, now time.Time) ReceiptResult {
	result := ReceiptResult{Position: r.Position, Result: "STALE_RECEIPT"}
	if !s.ValidReceipt(actor, generation, r) {
		return result
	}
	l := s.Leases[r.Position]
	if !l.Acked.IsZero() {
		if method == "ack" && now.Before(l.StubUntil) {
			result.Result = "ALREADY_ACKED"
		}
		return result
	}
	e := s.Entries[r.Position]
	if !l.Live(now) || !s.readable(e, now) {
		return result
	}
	switch method {
	case "ack":
		l.Acked, l.StubUntil = now, now.Add(StubTTL)
		result.Result = "ACKED"
	case "nack":
		l.Release()
		l.Failures++
		if l.Failures >= MaxFailures && s.Group.Poison == 0 {
			s.pauseAt(r.Position, now)
		}
		l.Visible = now.Add(r.Duration)
		result.Result, result.Visible = "REQUEUED", l.Visible
	case "extend":
		until := l.extend(r.Duration, s.Sub.Retention.Expiration(e))
		if !until.After(l.Until) {
			return result
		}
		l.Until = until
		result.Result, result.Until = "EXTENDED", until
	}
	s.Leases[r.Position] = l
	return result
}

func (l Lease) extend(add time.Duration, expires time.Time) time.Time {
	next := l.Until.Add(add)
	if limit := l.First.Add(MaxLease); limit.Before(next) {
		next = limit
	}
	if expires.Before(next) {
		next = expires
	}
	return next
}

// Resume 显式恢复后允许对毒消息重新尝试，保留实际投递次数与原有延迟。
func (s *Snapshot) Resume() {
	if pos := s.Group.Poison; pos != 0 {
		if l, ok := s.Leases[pos]; ok {
			l.Failures = 0
			l.Release()
			s.Leases[pos] = l
		}
		s.Group.Poison = 0
	}
	s.Group.Paused = false
}

func (s *Snapshot) readable(e Entry, now time.Time) bool {
	return e.Ready && s.GapAt(e.Position) == nil && s.Missing(e, now) == ""
}
