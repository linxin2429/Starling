package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"
)

// Repair 是独立核验者与批准人签收的不可变通知补偿凭证。配置不接受消息正文或收件人。
type Repair struct {
	ApprovalID      string `koanf:"approval_id"`
	Inspector       string `koanf:"inspector"`
	Approver        string `koanf:"approver"`
	Tenant          string `koanf:"tenant"`
	NotificationID  string `koanf:"notification_id"`
	ActionID        string `koanf:"action_id"`
	OriginalMid     string `koanf:"original_mid"`
	RouteID         string `koanf:"route_id"`
	RouteRevision   int64  `koanf:"route_revision"`
	Stream          string `koanf:"stream"`
	StreamCreatedNS int64  `koanf:"stream_created_ns"`
	PublishSeq      int64  `koanf:"publish_seq"`
	WireDigest      string `koanf:"wire_digest"`
	MissingDigest   string `koanf:"missing_digest"`
	DLQDigest       string `koanf:"dlq_digest"`
	PGDigest        string `koanf:"pg_digest"`
	CheckedAtMS     int64  `koanf:"checked_at_ms"`
	ApprovedAtMS    int64  `koanf:"approved_at_ms"`
	ExpiresAtMS     int64  `koanf:"expires_at_ms"`
}

// Validate 验证原始业务引用、报告摘要及最长 15 分钟的批准区间。
func (r Repair) Validate() error {
	if r.Stream != "NOTIFY" || r.StreamCreatedNS <= 0 || r.PublishSeq <= 0 || r.RouteRevision <= 0 ||
		r.CheckedAtMS <= 0 || r.CheckedAtMS > r.ApprovedAtMS || r.ApprovedAtMS >= r.ExpiresAtMS ||
		r.ExpiresAtMS-r.CheckedAtMS > (15*time.Minute).Milliseconds() {
		return ErrDenied
	}
	if !r.identities() || !r.proofs() {
		return ErrDenied
	}
	return nil
}

func (r Repair) identities() bool {
	if r.Inspector == r.Approver || !IsID(r.Tenant) || !IsID(r.Inspector) || !IsID(r.Approver) {
		return false
	}
	for _, id := range []string{r.ApprovalID, r.NotificationID, r.OriginalMid, r.ActionID, r.RouteID} {
		if !IsID(id) || id[14] != '7' {
			return false
		}
	}
	return true
}

func (r Repair) proofs() bool {
	seen := map[string]bool{}
	for _, value := range []string{r.WireDigest, r.MissingDigest, r.DLQDigest, r.PGDigest} {
		raw, err := hex.DecodeString(value)
		if err != nil || len(raw) != sha256.Size || [32]byte(raw) == [32]byte{} ||
			hex.EncodeToString(raw) != value || seen[value] {
			return false
		}
		seen[value] = true
	}
	return true
}

// Current 仅在核验后的有效区间放行。
func (r Repair) Current(now time.Time) bool {
	return now.UnixMilli() >= r.ApprovedAtMS && now.UnixMilli() < r.ExpiresAtMS
}

// Matches 核对授权引用的原始通知身份，不受接管进度影响。
func (r Repair) Matches(n Notification) bool {
	return n.TenantID == r.Tenant && n.ID == r.NotificationID && n.Mid == r.OriginalMid &&
		n.ActionID == r.ActionID && n.Route.ID == r.RouteID && n.Route.Revision == r.RouteRevision &&
		n.OccurredAt.UnixMilli() <= r.CheckedAtMS
}

// Allows 将审批严格限制在仍无接管结论且有效的原意图。
func (r Repair) Allows(n Notification, now time.Time) bool {
	return r.Current(now) && r.Matches(n) && n.Delivery.Revision == 0 &&
		n.Delivery.State == "" && n.ExpiresAt.After(now)
}

// Repairs 在已分配的领取代下执行一次原文重发。执行后回证始终由独立查证任务处理。
type Repairs interface {
	RepairNotification(ctx context.Context, w Work) (time.Time, error)
}
