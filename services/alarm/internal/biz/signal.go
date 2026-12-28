package biz

import (
	"slices"
	"strings"
	"time"
)

// Object 区分租户设备与安全对象，PKI 信号按叶证书独立开单。
type Object struct {
	ProductID, DeviceID string
	Platform            *Security
}

// Key 返回活动键中的对象部分。设备产品另外核实，不能靠替换产品另开一轮。
func (o Object) Key() string {
	if p := o.Platform; p != nil {
		return strings.Join([]string{p.Source, p.Kind, p.Scope, p.SubjectID}, ":")
	}
	return o.DeviceID
}

func (o Object) valid(tenant string) bool {
	if p := o.Platform; p != nil {
		return o.ProductID == "" && o.DeviceID == "" && p.Valid() && IsID(p.SubjectID) &&
			(p.Source == "pki" || p.SubjectID == tenant)
	}
	return IsID(o.DeviceID) && IsID(o.ProductID)
}

// Evidence 是有界的判定摘要，原始报文不在告警库保存。
type Evidence struct {
	Kind                                Kind
	Identifier, Reason, Unit, Reference string
	First, Last, Deadline, Watermark    time.Time
	Count, WindowRevision               int64
	MaxGap                              time.Duration
}

// Cause 贯穿信号、状态事件和处置通知。重投不能重置跳数。
type Cause struct {
	Mid, RootMid, CausationMid string
	Hop                        int32
}

// Signal 只包含原始动作的不可变内容。传输时刻和重试次数不参与动作摘要。
type Signal struct {
	TenantID, ActionID, PolicyID string
	PolicyRevision               int64
	BindingID, VersionID         string
	ScopeRevision                int64
	SegmentID                    string
	Grant                        Grant
	Object                       Object
	Values                       []string
	Sequence                     int64
	Kind                         SignalKind
	Cause                        Cause
	EventTime, ReceiveTime       time.Time
	Evidence                     Evidence
	Simulated, Backfill          bool
	SceneVersionID, ActionNode   string
}

// Outcome 是业务信号的处置结论，Buffered 仅代表本服务已接管。
type Outcome int32

// 终态只能来自可验证的事实。缺号或暂时无法核权不构成跳过依据。
const (
	Applied Outcome = iota + 1
	Buffered
	Skipped
	Stale
)

// Result 用于 ApplySignal 和原动作查询。
type Result struct {
	Duplicate            bool `json:"-"`
	Outcome              Outcome
	AlarmID, Reason      string
	CurrentSeq, Revision int64
	Review               bool
}

// Envelope 拒绝来源不完整或缺少因果证明的输入。
func (s Signal) Envelope() error {
	for _, id := range []string{
		s.TenantID, s.ActionID, s.PolicyID, s.BindingID, s.VersionID, s.Cause.Mid,
		s.Cause.RootMid, s.Cause.CausationMid, s.Grant.ID, s.Grant.AuthorizerID,
	} {
		if !IsID(id) {
			return ErrInvalid
		}
	}
	if s.PolicyRevision < 1 || s.Sequence < 1 || s.Cause.Hop < 1 || s.Cause.Hop > 8 || s.EventTime.IsZero() ||
		s.ReceiveTime.IsZero() || s.Kind != Raise && s.Kind != Clear {
		return ErrInvalid
	}
	if !s.Object.valid(s.TenantID) || !s.validScope() {
		return ErrInvalid
	}
	return nil
}

func (s Signal) validScope() bool {
	if s.Grant.TenantEpoch <= 0 || s.Grant.PrincipalEpoch <= 0 || s.Grant.GrantEpoch <= 0 ||
		len(s.Grant.Permissions) == 0 || len(s.Grant.Permissions) > 64 {
		return false
	}
	if s.Object.Platform != nil {
		return s.ScopeRevision == 0 && s.SegmentID == ""
	}
	return s.ScopeRevision > 0 && IsID(s.SegmentID)
}

// Same 对照冻结的三种授权代次和权限集合，不允许以新授权替换旧授权。
func (g Grant) Same(other Grant) bool {
	return g.ID == other.ID && g.AuthorizerID == other.AuthorizerID && g.TenantEpoch == other.TenantEpoch &&
		g.PrincipalEpoch == other.PrincipalEpoch && g.GrantEpoch == other.GrantEpoch &&
		slices.Equal(g.Permissions, other.Permissions)
}

// Validate 核对发布时的原始依赖和成员对象并取得规范去重键。
func (s Signal) Validate(r Release) ([]byte, error) {
	if r.TenantID != s.TenantID || r.ResourceID != s.PolicyID || r.Revision != s.PolicyRevision {
		return nil, ErrSignal
	}
	spec := r.Definition.Spec
	if s.Evidence.Kind != spec.Kind || !s.matches(spec) {
		return nil, ErrSignal
	}
	if spec.Kind == Scene {
		if !slices.Contains(spec.Signals, s.Kind) || s.SceneVersionID != s.VersionID || s.ActionNode == "" {
			return nil, ErrSignal
		}
	} else if !s.Grant.Same(r.Grant) || s.SceneVersionID != "" || s.ActionNode != "" || !s.bound(r) {
		return nil, ErrSignal
	}
	return Tuple(spec.Dimensions, s.Values)
}

func (s Signal) bound(r Release) bool {
	if r.Status == Preparing && r.BindingID == "" && r.VersionID == "" {
		return true
	}
	return r.BindingID == s.BindingID && r.VersionID == s.VersionID
}

func (s Signal) matches(spec Spec) bool {
	if p := s.Object.Platform; p != nil {
		return spec.Platform != nil && p.Kind == spec.Platform.Kind && p.Source == spec.Platform.Source &&
			p.Scope == spec.Platform.Scope
	}
	if spec.ProductID != s.Object.ProductID || len(spec.DeviceIDs) > 0 &&
		!slices.Contains(spec.DeviceIDs, s.Object.DeviceID) {
		return false
	}
	if spec.Kind == Aggregate && s.Evidence.WindowRevision <= 0 {
		return false
	}
	if spec.Kind == Event && s.Kind == Clear {
		return spec.ClearEvent != "" && s.Evidence.Identifier == spec.ClearEvent
	}
	return spec.Identifier == "" || s.Evidence.Identifier == spec.Identifier
}

// Fence 是切换时冻结的前代尾号，不能通过读取新版活动状态倒推。
type Fence struct {
	PolicyID, KeyID       string
	Previous, Next, Final int64
	Object                Object
	Values                []string
	Compatible, Done      bool
	StateEpoch            string
}

// Gate 只根据已持久化的发布状态决定能否推进本代；暂存的前代动作必须在交接清单上逐项核对。
func (r Resource) Gate(sig Signal, fence *Fence) (Outcome, error) {
	if r.Stopped() {
		return Skipped, nil
	}
	if sig.PolicyRevision > r.Desired {
		return 0, ErrSignal
	}
	if r.Status == Preparing && (sig.PolicyRevision == r.Desired || sig.PolicyRevision == r.Active) {
		return Buffered, nil
	}
	if r.Status == Failed && sig.PolicyRevision == r.Desired {
		return Skipped, nil
	}
	if r.Status == Handover {
		if sig.PolicyRevision == r.Desired {
			return Buffered, nil
		}
		if sig.PolicyRevision == r.Active && fence == nil {
			return Buffered, nil
		}
	}
	if fence != nil && sig.PolicyRevision == fence.Previous {
		return r.checkFence(sig, *fence)
	}
	if sig.PolicyRevision != r.Active {
		return Stale, nil
	}
	return Applied, nil
}

// StoredSignal 记录动作与序号双重幂等键，以及后续补查所需的不可变输入。
type StoredSignal struct {
	ID, CursorID, RequestID string
	Signal                  Signal
	Digest                  []byte
	Result                  Result
	CreatedAt               time.Time
}

// Cursor 绑定一个活动键在某次策略修订中的连续前缀。
type Cursor struct {
	ID, KeyID      string
	Revision, Next int64
	GapSince       time.Time
	Review         bool
}

// KeyState 由所有策略修订共用。等待退出标志不能因停用后的重新发布而直接清除。
type KeyState struct {
	ID, PolicyID, ActiveAlarmID string
	Object                      Object
	Tuple                       []byte
	Values                      []string
	AwaitExit                   bool
}

func (r Resource) checkFence(sig Signal, fence Fence) (Outcome, error) {
	if sig.Sequence > fence.Final {
		return 0, ErrSignal
	}
	if !fence.Compatible {
		return Skipped, nil
	}
	if !fence.Done && r.Status == Handover && r.Desired == fence.Next {
		return Applied, nil
	}
	return Stale, nil
}

// Stopped 表明策略本地已阻断后续处置。
func (r Resource) Stopped() bool { return r.Deleted || r.Status == Disabled }
