package biz

import (
	"crypto/sha256"
	"time"
)

// 定时业务种类、进度与权威结果。取消上界始终等于对应业务代次。
const (
	EscalationTimer = "escalation"
	StormTimer      = "storm"
	Register        = "REGISTER"
	Registered      = "REGISTERED"
	Verify          = "VERIFY"
	Cancel          = "CANCEL"
	Canceled        = "CANCELED"
	Fired           = "FIRED"
	Review          = "REVIEW"
)

// Timer 只携带不可变的业务时间和版本。负载为空，过期时必须核实权威身份。
type Timer struct {
	ID, TenantID, Kind, Key string
	Version                 int64
	FireAt                  time.Time
	FireID, State           string
	NextCheck               time.Time
}

// Proof 表示实际到期提示或 scheduler 的权威查询结果。
type Proof struct {
	TenantID, Kind, Key, FireID, State string
	Version                            int64
	FireAt                             time.Time
	PayloadDigest                      [32]byte
	Authoritative                      bool
}

// VerifyProof 错误的本地提示不能推进业务。只有同一代的权威 FIRED 能补回丢失的投递。
func (t Timer) VerifyProof(proof Proof, now time.Time) (string, error) {
	switch t.State {
	case Cancel, Canceled, Fired, Review:
		return t.State, nil
	}
	if t.Kind != proof.Kind || t.Key != proof.Key || t.TenantID != proof.TenantID ||
		t.Version != proof.Version || !t.FireAt.Equal(proof.FireAt) || proof.PayloadDigest != sha256.Sum256(nil) {
		return mismatch(proof.Authoritative)
	}
	if proof.State == "PENDING" {
		return Registered, nil
	}
	if proof.State != Fired || !IsID(proof.FireID) {
		return mismatch(proof.Authoritative)
	}
	if !proof.Authoritative && t.FireID != proof.FireID || now.Before(t.FireAt) {
		return Verify, nil
	}
	return Fired, nil
}

func mismatch(authoritative bool) (string, error) {
	if authoritative {
		return Review, ErrHistory
	}
	return Verify, nil
}

// NextTimer 始终按 raised_at 计算下一个未到阶段，不以最近一次重复触发重置。
func (i Incident) NextTimer(tenantID string, stages []Escalation) *Timer {
	if i.State != Firing || i.ReviewRequired || i.Stage < 0 || int(i.Stage) >= len(stages) {
		return nil
	}
	return &Timer{
		TenantID: tenantID, Kind: EscalationTimer, Key: i.ID, Version: int64(i.Stage) + 1,
		FireAt: i.RaisedAt.Add(stages[i.Stage].Offset), State: Register,
	}
}

// Advance 到期补偿只形成当前最高到期阶段。返回所有被合并的低级记录。
func (i Incident) Advance(t Timer, stages []Escalation, now time.Time) (Change, []Record) {
	planned := i.NextTimer(t.TenantID, stages)
	if planned == nil || t.Key != planned.Key || t.Version != planned.Version || !t.FireAt.Equal(planned.FireAt) ||
		t.Kind != EscalationTimer || now.Before(planned.FireAt) {
		return Change{}, nil
	}
	at := maxTime(now, i.UpdatedAt)
	coalesced := make([]Record, 0, len(stages))
	for int(i.Stage) < len(stages) && !i.RaisedAt.Add(stages[i.Stage].Offset).After(now) {
		if int64(i.Stage)+1 > t.Version {
			coalesced = append(coalesced, i.record(at, "system:alarm", Escalated, "COALESCED"))
		}
		i.Stage++
	}
	i.UpdatedAt = at
	return Change{Incident: i, Record: i.record(at, "system:alarm", Escalated, "DUE")}, coalesced
}
