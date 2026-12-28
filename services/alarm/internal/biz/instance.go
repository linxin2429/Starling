package biz

import (
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// State 是一次异常的控制状态。确认不会释放活动键，清除后允许下一轮独立开单。
type State int32

// 可识别的控制状态。
const (
	Firing State = iota + 1
	Acknowledged
	Handling
	Cleared
	Closed
)

// 实例事件与仅变更显示信息的业务记录。
const (
	Raised          = "RAISED"
	Counted         = "COUNT"
	Accepted        = "ACKNOWLEDGED"
	Handled         = "HANDLING"
	Noted           = "NOTE"
	Resolved        = "CLEARED"
	Concluded       = "CLOSED"
	Resumed         = "RESUMED"
	Escalated       = "ESCALATED"
	EscalationHeld  = "ESCALATION_HELD"
	DecisionChanged = "SUPPRESSED"
)

// Incident 保留本轮首次修订、首次证据与里程碑，不能从最近一次信号倒推。
type Incident struct {
	ID, KeyID, PolicyID                                                 string
	Object                                                              Object
	Values                                                              []string
	OpeningRevision, LastSignalRevision                                 int64
	State                                                               State
	Level, Stage                                                        int32
	Revision, DisplayRevision, HitCount                                 int64
	RaisedAt, LastHitAt, UpdatedAt, AcknowledgedAt, ClearedAt, ClosedAt time.Time
	Acknowledger, ClearMode, ClearReason, Conclusion                    string
	Disposition, OpeningDisposition                                     string
	ReviewRequired                                                      bool
	FirstEvidence, LastEvidence                                         Evidence
	OriginActionID, LastActionID                                        string
	Cause                                                               Cause
	Notified                                                            bool
}

// IsActive 判断本轮是否占用活动键。
func (i Incident) IsActive() bool { return i.State >= Firing && i.State <= Handling }

// Record 只追加处置事实，备注正文只允许以加密后的独立列落库。
type Record struct {
	Level, Stage                                          int32
	Disposition                                           string
	Matches                                               []Match
	RecheckAt                                             time.Time
	ID, AlarmID, PolicyID, BindingID, VersionID, ActionID string
	PolicyRevision, Revision, HitCount                    int64
	Object                                                Object
	Cause                                                 Cause
	Change, Reason, Actor, NotificationID                 string
	CreatedAt                                             time.Time
	NoteCipher                                            []byte `json:"-"`
	KeyVersion                                            int
}

// Change 驱动同一事务的流水、定时器与联动，提示只能在提交后发送。
type Change struct {
	Incident                      Incident
	Record                        Record
	Result                        Result
	Control, Display, CancelTimer bool
}

func (i Incident) record(at time.Time, actor, kind, reason string) Record {
	return Record{
		ID: idgen.NewV7At(at).String(), AlarmID: i.ID, PolicyID: i.PolicyID, PolicyRevision: i.LastSignalRevision,
		Object: i.Object, Cause: i.Cause, Change: kind, Reason: reason, Actor: actor, CreatedAt: at,
		Revision: i.Revision, HitCount: i.HitCount, Level: i.Level, Stage: i.Stage, Disposition: i.Disposition,
	}
}

// Accept 按当前已核实的连续号执行一次 RAISE 或 CLEAR。调用者须持有活动键和实例锁。
func (k *KeyState) Accept(s Signal, current Incident, d Definition, at time.Time) (Change, error) {
	if k.PolicyID != s.PolicyID || k.Object.Key() != s.Object.Key() || k.ActiveAlarmID != current.ID ||
		current.ID != "" && (!current.IsActive() || current.KeyID != k.ID) {
		return Change{}, ErrSignal
	}
	if s.Kind == Raise && k.AwaitExit {
		return s.skip(at, "AWAIT_EXIT"), nil
	}
	if s.Kind == Clear && current.ID == "" {
		k.AwaitExit = false
		return s.skip(at, "NO_ACTIVE"), nil
	}
	at = maxTime(at, current.UpdatedAt)
	kind := Counted
	switch {
	case s.Kind == Clear:
		current.State = Cleared
		current.ClearedAt, current.ClearMode, current.ClearReason = at, "AUTO", s.Evidence.Reason
		k.ActiveAlarmID = ""
		kind = Resolved
	case current.ID == "":
		current = Incident{
			ID: idgen.NewV7At(at).String(), KeyID: k.ID, PolicyID: s.PolicyID, Object: s.Object, Values: s.Values,
			Level: d.Level, State: Firing, OpeningRevision: s.PolicyRevision, RaisedAt: at,
			FirstEvidence: s.Evidence, OriginActionID: s.ActionID,
		}
		k.ActiveAlarmID = current.ID
		kind = Raised
	}
	if s.Kind == Raise {
		current.HitCount++
		current.LastHitAt = at
	}
	current.UpdatedAt, current.Cause, current.LastEvidence, current.LastActionID = at, s.Cause, s.Evidence, s.ActionID
	current.LastSignalRevision = s.PolicyRevision
	current.DisplayRevision++
	if kind != Counted {
		current.Revision++
	}
	rec := current.record(at, "system:alarm", kind, s.Evidence.Reason)
	rec.BindingID, rec.VersionID, rec.ActionID = s.BindingID, s.VersionID, s.ActionID
	return Change{
		Incident: current, Record: rec, Control: kind != Counted, Display: true, CancelTimer: kind == Resolved,
		Result: Result{
			Outcome: Applied, AlarmID: current.ID, Reason: kind,
			Revision: current.Revision, CurrentSeq: s.Sequence,
		},
	}, nil
}

func (s Signal) skip(at time.Time, reason string) Change {
	return Change{
		Result: Result{Outcome: Skipped, Reason: reason, CurrentSeq: s.Sequence},
		Record: Record{
			ID: idgen.NewV7At(at).String(), PolicyID: s.PolicyID, PolicyRevision: s.PolicyRevision, Object: s.Object,
			ActionID: s.ActionID, BindingID: s.BindingID, VersionID: s.VersionID, Cause: s.Cause,
			Change: "SKIPPED", Reason: reason, Actor: "system:alarm", CreatedAt: at,
		},
	}
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// Operation 表示独立授权的人工处置。备注仅保存加密材料。
type Operation struct {
	Kind, AlarmID, Actor, Reason, RecordID string
	Expected                               int64
	Cipher                                 []byte
	KeyVersion                             int
}

// Handle 校验人工处置的对象、控制版本和状态，保留首次确认和原始异常证据。
func (i Incident) Handle(op Operation, key *KeyState, kind Kind, at time.Time) (Change, error) {
	if i.ID == "" || i.ID != op.AlarmID || i.KeyID != key.ID {
		return Change{}, ErrNotFound
	}
	if op.Kind == Resolved && !i.IsActive() {
		return Change{Incident: i}, nil
	}
	if i.Revision != op.Expected {
		return Change{}, ErrConflict
	}
	if i.IsActive() && key.ActiveAlarmID != i.ID {
		return Change{}, ErrConflict
	}
	at = maxTime(at, i.UpdatedAt)
	change, err := i.apply(op, key, kind, at)
	if err != nil {
		return Change{}, err
	}
	control := change != Noted
	if control {
		i.Revision++
		i.DisplayRevision++
	}
	i.UpdatedAt = at
	mid := idgen.NewV7At(at).String()
	i.Cause = Cause{Mid: mid, RootMid: mid, CausationMid: mid}
	rec := i.record(at, op.Actor, change, op.Reason)
	if op.Kind == Noted {
		rec.ID, rec.NoteCipher, rec.KeyVersion = op.RecordID, op.Cipher, op.KeyVersion
	}
	return Change{
		Incident: i, Record: rec, Control: control, Display: control,
		CancelTimer: change == Accepted || change == Resolved,
	}, nil
}

func (i *Incident) apply(op Operation, key *KeyState, kind Kind, at time.Time) (string, error) {
	switch op.Kind {
	case Accepted:
		if i.State != Firing {
			return "", ErrState
		}
		i.State, i.AcknowledgedAt, i.Acknowledger = Acknowledged, at, op.Actor
	case Noted:
		return i.note(op)
	case Resolved:
		if op.Reason == "" {
			return "", ErrInvalid
		}
		i.State, i.ClearedAt, i.ClearMode, i.ClearReason = Cleared, at, "MANUAL", op.Reason
		key.ActiveAlarmID, key.AwaitExit = "", kind != Event && kind != Scene
	case Concluded:
		if i.State != Cleared || op.Reason == "" {
			return "", ErrState
		}
		i.State, i.ClosedAt, i.Conclusion = Closed, at, op.Reason
	default:
		return "", ErrInvalid
	}
	return op.Kind, nil
}

func (i *Incident) note(op Operation) (string, error) {
	if i.State != Acknowledged && i.State != Handling && i.State != Cleared {
		return "", ErrState
	}
	if len(op.Cipher) == 0 || op.RecordID == "" {
		return "", ErrInvalid
	}
	if i.State == Acknowledged {
		i.State = Handling
		return Handled, nil
	}
	return Noted, nil
}
