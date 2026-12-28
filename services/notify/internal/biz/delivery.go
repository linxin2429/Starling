package biz

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Intent 为已做静态校验的通知意图。首次强核通过后才占用业务键。
type Intent struct {
	MID, ID, ActionID, RootMID, CausationMID uuid.UUID
	// 接管当时未获放行的请求不得在下一轮放量后补发。
	InternalDenied, ExternalDenied  bool
	Route                           Reference
	Source, BusinessKey             string
	OccurredAt, ExpiresAt, IntakeAt time.Time
	Variables                       []Value
	Hop                             int32
	Digest                          []byte
}

// State 描述一个逻辑目标的当前结论，或由互斥目标结果汇总的通知结论。
type State string

// 各状态的存储值。只有所有逻辑目标都送达时，通知状态才为 delivered。
const (
	Queued     State = "queued"
	Processing State = "processing"
	Accepted   State = "accepted"
	Delivered  State = "delivered"
	Failed     State = "failed"
	Suppressed State = "suppressed"
	Unknown    State = "unknown"
	Partial    State = "partial"
)

// Counts 包含六项互斥计数、可补偿子集与历史受理数。
type Counts struct {
	Total, Pending, Accepted, Delivered, Failed, Suppressed, Unknown, Retryable, EverAccepted int32
}

// Outcome 对应一份不可变聚合修订。
type Outcome struct {
	Revision        int64
	State           State
	Reason          string
	Counts          Counts
	ReceiptPending  int32
	ReconcileUntil  time.Time
	DeliveryCapable bool
}

// Notification 为查询、结果归并和出站授权保留原请求，禁止在公开响应返回变量和凭据。
type Notification struct {
	Origin
	Intent
	Outcome
	Category             string
	ActorID              uuid.UUID
	Grants               []Grant
	Unmatched            []Selection
	Duties               map[uuid.UUID]DutyEvidence
	CreatedAt, UpdatedAt time.Time
}

// DutyEvidence 是原班次在 IAM 过滤之前的去重快照。空名单也保留核对时刻和排班修订。
type DutyEvidence struct {
	At       time.Time
	Revision int64
	UserIDs  []uuid.UUID
}

// Selection 记录已冻结路由中的匹配位置。未命中项另带可审计的有限原因。
type Selection struct {
	Branch, Index    int
	ScheduleRevision int64
	Reason           string
}

// RecipientEvidence 冻结收件人依据。正式重验只允许在原交集内收缩。
type RecipientEvidence struct {
	UserID, ContactID                                uuid.UUID
	ContactVersion, UserRevision, PreferenceRevision int64
	Selectors                                        []Selector
	Matched                                          []Selection
	AddressHash                                      []byte
	Locale, Zone                                     string
}

// Target 是一项逻辑目标或失败占位。多个不同通知可共享 DispatchID。
type Target struct {
	ID, NotificationID, DispatchID             uuid.UUID
	CreatedAt, UpdatedAt                       time.Time
	Branch                                     int
	Channel                                    Reference
	Protocol                                   dispatch.Channel
	Recipient                                  RecipientEvidence
	DueAt, ExpiresAt, EligibleAt, SLIDueAt     time.Time
	Deferred                                   bool
	SLIResult                                  string `json:"-"`
	State                                      State
	Reason, EvidenceKind                       string
	AcceptedAt, DeliveredAt                    time.Time
	Retryable, ReceiptPending, DeliveryCapable bool
	ReconcileUntil                             time.Time
}

// Member 是同一次派发对应的已冻结请求和逻辑目标。
type Member struct {
	Request *Notification
	Target  *Target
}

// BatchKey 按 UTC 窗起点与不可逆合并键关联待封口的目标。
type BatchKey struct {
	Digest     []byte
	Start, Due time.Time
}

// Deliveries 只在当前租户事务中改变状态。读操作未带事务时自行创建只读租户事务。
type Deliveries interface {
	Guard(ctx context.Context, tenant uuid.UUID, lock bool) ([]byte, error)
	Stage(ctx context.Context, tenant uuid.UUID, in *Intent) (string, error)
	Staged(ctx context.Context, tenant, mid uuid.UUID) (*Intent, error)
	CompleteStage(ctx context.Context, tenant, mid uuid.UUID, digest []byte, status string) error
	Bind(ctx context.Context, tenant uuid.UUID, n *Notification) (bool, error)
	Reserve(ctx context.Context, tenant uuid.UUID, keys []BatchKey, limit int) ([]uuid.UUID, error)
	Seal(ctx context.Context, tenant, group uuid.UUID) error
	Capacity(ctx context.Context, tenant uuid.UUID, targets []*Target) error
	InsertTargets(ctx context.Context, tenant uuid.UUID, targets []*Target) error
	UpdateTarget(ctx context.Context, tenant uuid.UUID, t *Target) error
	Members(ctx context.Context, tenant, group uuid.UUID, lock bool) ([]Member, error)
	Notification(ctx context.Context, tenant, id uuid.UUID, lock bool) (*Notification, error)
	NotificationPage(ctx context.Context, a Actor, sources []string, security bool, p Page) ([]*Notification, error)
	Targets(ctx context.Context, tenant, id uuid.UUID, p Page) ([]*Target, error)
	CountTargets(ctx context.Context, tenant uuid.UUID, n *Notification) (Outcome, error)
	Publish(ctx context.Context, tenant uuid.UUID, n *Notification) error
	ProbeInbox(ctx context.Context, a Actor) error
	SaveProbe(ctx context.Context, tenant uuid.UUID, p *Probe) error
	Probe(ctx context.Context, tenant, id uuid.UUID) (*Probe, error)
}

func (c *Counts) add(t *Target) error {
	switch t.State {
	case Queued, Processing:
		c.Pending++
	case Accepted:
		c.Accepted++
	case Delivered:
		c.Delivered++
	case Failed:
		c.Failed++
	case Suppressed:
		c.Suppressed++
	case Unknown:
		c.Unknown++
	default:
		return ErrIntegrity
	}
	c.Total++
	if t.Retryable {
		if t.State != Failed || !t.AcceptedAt.IsZero() {
			return ErrIntegrity
		}
		c.Retryable++
	}
	if !t.AcceptedAt.IsZero() {
		c.EverAccepted++
	}
	return nil
}

func (c Counts) aggregate() State {
	switch {
	case c.Total == 0:
		return Failed
	case c.Pending > 0:
		return Processing
	case c.Delivered == c.Total:
		return Delivered
	case c.Accepted+c.Delivered == c.Total:
		return Accepted
	case c.Failed == c.Total:
		return Failed
	case c.Suppressed == c.Total:
		return Suppressed
	case c.Unknown == c.Total:
		return Unknown
	default:
		return Partial
	}
}

// Reduce 重新计算一次改变涉及的全部互斥目标。计数和最晚观察期来自实际尝试。
func Reduce(targets []*Target) (Outcome, error) {
	var o Outcome
	for _, t := range targets {
		if err := o.Counts.add(t); err != nil {
			return Outcome{}, err
		}
		if t.ReceiptPending {
			if t.State != Unknown && t.State != Accepted {
				return Outcome{}, ErrIntegrity
			}
			o.ReceiptPending++
		}
		if t.ReconcileUntil.After(o.ReconcileUntil) {
			o.ReconcileUntil = t.ReconcileUntil
		}
	}
	o.State = o.Counts.aggregate()
	if len(targets) > 0 && o.State != Partial && o.State != Processing {
		o.Reason = targets[0].Reason
		if slices.ContainsFunc(targets, func(t *Target) bool { return t.Reason != o.Reason }) {
			o.Reason = ""
		}
	}
	if slices.ContainsFunc(targets, func(t *Target) bool { return t.Reason == "DISPUTED" }) {
		o.Reason = "DISPUTED"
	}
	return o, nil
}

func (s *System) publish(ctx context.Context, t uuid.UUID, n *Notification) error {
	result, err := s.repo.CountTargets(ctx, t, n)
	if err != nil {
		return err
	}
	if result.Counts.Total == 0 && n.State != Queued {
		return ErrIntegrity
	}
	result.DeliveryCapable = n.DeliveryCapable
	result.Revision = n.Revision
	if result == n.Outcome {
		return nil
	}
	result.Revision++
	n.Outcome = result
	n.UpdatedAt = s.now()
	return s.repo.Publish(ctx, t, n)
}
