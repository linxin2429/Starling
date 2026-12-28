package biz

import (
	"bytes"
	"cmp"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// 处置阶段。0 表示首次触发，正数为升级级别，-1 为解除。
const (
	FirstStage       int32 = 0
	ClearStage       int32 = -1
	Allowed                = "ALLOWED"
	Silenced               = "SILENCED"
	Inhibited              = "INHIBITED"
	UnknownParent          = "SUPPRESSION_UNKNOWN"
	Expired                = "EXPIRED"
	Revoked                = "REVOKED"
	ResolvedInWindow       = "RESOLVED_IN_WINDOW"
)

// Holds 来自当前有效控制版本。授权不明必须保留待核实工作，不可误判为允许。
type Holds struct {
	Matches                                   []Match
	Blocked, Denied, Parent, Uncertain, Quiet bool
}

// Decision 检查当前资格。第二个返回值标识是否有必要等待条件变化后复检。
func (h Holds) Decision(i Incident, stage int32) (string, bool) {
	switch {
	case h.Blocked || i.ReviewRequired:
		return Disabled, false
	case h.Denied:
		return Revoked, false
	case stage == ClearStage && !i.Notified:
		return ResolvedInWindow, false
	case stage == FirstStage && !i.IsActive():
		return ResolvedInWindow, false
	case stage > 0 && !i.expectedStage(stage):
		return Canceled, false
	case h.Parent:
		return Inhibited, i.State == Firing
	case h.Uncertain:
		return UnknownParent, i.State == Firing
	case h.Quiet:
		return Silenced, i.State == Firing
	case i.Cause.Hop >= 8:
		return "HOP_LIMIT", false
	default:
		return Allowed, false
	}
}

// Candidate 绑定一次事故、阶段、原始证据和已发布处置策略。
type Candidate struct {
	Matches                                         []Match
	UncertainSince                                  time.Time
	EscalationRecorded                              bool
	ID, TenantID, AlarmID, PolicyID, OriginActionID string
	OpeningRevision                                 int64
	Level, Stage                                    int32
	Object                                          Object
	Cause                                           Cause
	Route                                           Route
	OccurredAt, EligibleAt                          time.Time
	BucketID, NotificationID, Disposition           string
	RecheckAt                                       time.Time
}

// Plan 根据首次触发时冻结的处置规则建立通知候选，不因日后编辑而切换路由。
func (i Incident) Plan(tenantID string, d Definition, stage int32, at time.Time) (Candidate, bool) {
	route := d.Route
	when := at
	switch {
	case stage == ClearStage:
		if !d.NotifyClear {
			return Candidate{}, false
		}
	case stage > 0 && int(stage) <= len(d.Escalations):
		route = d.Escalations[stage-1].Route
		when = i.RaisedAt.Add(d.Escalations[stage-1].Offset)
	case stage != FirstStage:
		return Candidate{}, false
	}
	if route.ID == "" {
		return Candidate{}, false
	}
	return Candidate{
		ID: idgen.NewV7At(at).String(), TenantID: tenantID, AlarmID: i.ID, PolicyID: i.PolicyID,
		OriginActionID: i.OriginActionID, OpeningRevision: i.OpeningRevision, Level: i.Level, Stage: stage,
		Object: i.Object, Cause: i.Cause, Route: route, OccurredAt: when, EligibleAt: at,
	}, true
}

// Bucket 的维度必须完整匹配，防止以同一路由为由混合不同策略或处置阶段。
type Bucket struct {
	MaxMembers              int32 `json:",omitzero"`
	ID, TenantID, PolicyID  string
	OpeningRevision         int64
	Level, Stage, Threshold int32
	Route                   Route
	Start, Due              time.Time
	Sealed, Done            bool
	Group                   int64
}

// BucketAt 以 UTC Unix 时刻向下取整，不受进程本地时区影响。
func (c Candidate) BucketAt(settings Storm, at time.Time) Bucket {
	width := int64(settings.Window / time.Second)
	start := time.Unix(at.Unix()/width*width, 0).UTC()
	return Bucket{
		ID: idgen.NewV7At(at).String(), TenantID: c.TenantID, PolicyID: c.PolicyID, OpeningRevision: c.OpeningRevision,
		Level: c.Level, Stage: c.Stage, Route: c.Route, Threshold: settings.Threshold, MaxMembers: settings.groupSize(),
		Start: start, Due: start.Add(settings.Window),
	}
}

func (b Bucket) groupSize() int32 { return (Storm{MaxMembers: b.MaxMembers}).groupSize() }

// Groups 将已封闭且复核合格的成员排序，达到阈值时余数组仍合并。
func (b Bucket) Groups(eligible []Candidate) [][]Candidate {
	ordered := slices.Clone(eligible)
	slices.SortFunc(ordered, func(a, c Candidate) int { return cmp.Compare(a.ID, c.ID) })
	size := 1
	if len(eligible) >= int(b.Threshold) {
		size = int(b.groupSize())
	}
	return slices.Collect(slices.Chunk(ordered, size))
}

// Notification 是已交由 notify 或等待其接管的实际意图。保存原始字节和业务摘要用于核实。
type Notification struct {
	ID, ActionID, TenantID, Mid, BusinessKey, BucketID string
	Group                                              int64
	Route                                              Route
	Level, Stage                                       int32
	Count                                              int64
	OccurredAt, ExpiresAt, NextCheck                   time.Time
	Cause                                              Cause
	Digest, Body                                       []byte
	Delivery                                           Receipt
	Unconfirmed                                        bool
}

func (c Candidate) window(bucket Bucket) (occurred, expires time.Time) {
	occurred = c.OccurredAt
	if bucket.ID != "" {
		occurred = bucket.Due
	}
	return occurred, occurred.Add(cmp.Or(c.Route.TTL, time.Hour))
}

// FormNotification 汇总件按最高跳数、同跳按最小成员 ID 选因果，不展开任何设备或收件人。
func FormNotification(group []Candidate, bucket Bucket, at time.Time) (Notification, error) {
	if len(group) == 0 || len(group) > 1000 {
		return Notification{}, ErrInvalid
	}
	first := group[0]
	root := first
	for index := range group {
		c := &group[index]
		if !first.sameGroup(*c) || c.NotificationID != "" || c.BucketID != bucket.ID {
			return Notification{}, ErrSignal
		}
		if c.Cause.Hop > root.Cause.Hop || c.Cause.Hop == root.Cause.Hop && c.ID < root.ID {
			root = *c
		}
	}
	when, expires := first.window(bucket)
	if !expires.After(at) || root.Cause.Hop >= 8 {
		return Notification{}, ErrState
	}
	id := idgen.NewV7At(at).String()
	return Notification{
		ID: id, TenantID: first.TenantID, ActionID: idgen.NewV7At(at).String(), Mid: idgen.NewV7At(at).String(),
		BusinessKey: "alarm:" + id, BucketID: bucket.ID, Group: bucket.Group, Route: first.Route,
		Level: first.Level, Stage: first.Stage, Count: int64(len(group)), OccurredAt: when, ExpiresAt: expires,
		NextCheck: at.Add(time.Minute), Cause: Cause{
			Hop: root.Cause.Hop + 1, RootMid: root.Cause.RootMid, CausationMid: root.Cause.Mid,
		},
	}, nil
}

func (c Candidate) sameGroup(other Candidate) bool {
	return c.TenantID == other.TenantID && c.PolicyID == other.PolicyID && c.OpeningRevision == other.OpeningRevision &&
		c.Level == other.Level && c.Stage == other.Stage && c.Route == other.Route
}

// Receipt 是 notify 的整体修订快照。待查证数与已受理和未知数量重叠。
type Receipt struct {
	NotificationID, ActionID, BusinessKey, RouteID string
	RouteRevision, Revision                        int64
	State, Reason                                  string
	Pending                                        uint32
	Retryable                                      int32
	UpdatedAt, ReconcileUntil                      time.Time
	Digest                                         []byte
	Body                                           []byte
}

// AcceptReceipt 只接受本地已知意图的更新。低版本不回退，等版本的不同内容进入隔离。
func (n *Notification) AcceptReceipt(r Receipt, now time.Time) (bool, error) {
	if r.NotificationID != n.ID || r.ActionID != n.ActionID || r.BusinessKey != n.BusinessKey ||
		r.RouteID != n.Route.ID || r.RouteRevision != n.Route.Revision || r.Revision < 1 || r.State == "" {
		return false, ErrSignal
	}
	if r.Revision < n.Delivery.Revision {
		return false, nil
	}
	if r.Revision == n.Delivery.Revision {
		if !bytes.Equal(r.Digest, n.Delivery.Digest) {
			return false, ErrSignal
		}
		return false, nil
	}
	n.Delivery, n.Unconfirmed = r, false
	n.NextCheck = n.Recheck(now)
	return true, nil
}

// Recheck 按新的实际发送时刻延长核实截止，不能以首次入队时间固定到期。
func (n Notification) Recheck(now time.Time) time.Time {
	d := n.Delivery
	if d.Revision > 0 && d.Pending == 0 && d.State != "QUEUED" && d.State != "PROCESSING" {
		return time.Time{}
	}
	if !d.ReconcileUntil.IsZero() && !now.Before(d.ReconcileUntil) {
		return time.Time{}
	}
	next := now.Add(time.Hour)
	for _, steps := range []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute} {
		if now.Sub(n.OccurredAt) < steps {
			next = n.OccurredAt.Add(steps)
			break
		}
	}
	if !d.ReconcileUntil.IsZero() && d.ReconcileUntil.Before(next) {
		return d.ReconcileUntil
	}
	return next
}

// Authorizes 对照通知请求 ID、原始动作、审批修订和请求摘要。业务权限另行强复核。
func (n Notification) Authorizes(actionID, routeID string, revision int64, digest []byte, now time.Time) bool {
	return n.ActionID == actionID && n.Route.ID == routeID && n.Route.Revision == revision &&
		len(digest) == 32 && bytes.Equal(n.Digest, digest) && now.Before(n.ExpiresAt)
}

func (i Incident) expectedStage(stage int32) bool { return i.State == Firing && i.Stage == stage }

// DeliveryStatus 缺乏权威查证时只改变展示结论，保留来源最近的完整快照用于比对。
func (n Notification) DeliveryStatus() (state, reason string) {
	if n.Unconfirmed {
		return "UNKNOWN", "AWAIT_RECEIPT"
	}
	return n.Delivery.State, n.Delivery.Reason
}

// DeliveryRecord 为各成员保留所属通知的结果修订和本站来源动作。汇总件不展开其余成员与收件人数。
func (c Candidate) DeliveryRecord(id string, n Notification, at time.Time) Record {
	state, _ := n.DeliveryStatus()
	return Record{
		ID: id, AlarmID: c.AlarmID, PolicyID: c.PolicyID, PolicyRevision: c.OpeningRevision,
		Object: c.Object, Cause: c.Cause, Change: "DELIVERY", Reason: state, Actor: "system:alarm",
		NotificationID: n.ID, ActionID: c.OriginActionID, Revision: n.Delivery.Revision, CreatedAt: at,
		Level: c.Level, Stage: c.Stage, Disposition: state,
	}
}
