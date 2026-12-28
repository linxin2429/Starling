package sink

import (
	"encoding/hex"
	"time"
	"uuid"
)

// Repair 是经独立核验的单条丢失指针审批。仅 eval 可以从部署配置读取。
// 审批包含原投递身份与三份核验报告的摘要，不接受待重放的消息内容。
type Repair struct {
	ApprovalID      string `koanf:"approval_id"`
	Inspector       string `koanf:"inspector"`
	Approver        string `koanf:"approver"`
	Tenant          string `koanf:"tenant"`
	ActionID        string `koanf:"action_id"`
	Stream          string `koanf:"stream"`
	StreamCreatedNS int64  `koanf:"stream_created_ns"`
	PublishSeq      int64  `koanf:"publish_seq"`
	RouteRevision   int64  `koanf:"route_revision"`
	PolicyRevision  int64  `koanf:"policy_revision"`
	WireDigest      string `koanf:"wire_digest"`
	MissingDigest   string `koanf:"missing_digest"`
	DLQDigest       string `koanf:"dlq_digest"`
	PGDigest        string `koanf:"pg_digest"`
	CheckedAtMS     int64  `koanf:"checked_at_ms"`
	ApprovedAtMS    int64  `koanf:"approved_at_ms"`
	ExpiresAtMS     int64  `koanf:"expires_at_ms"`
}

func repairID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil() && id.String() == s
}

func (r Repair) identities() bool {
	for _, raw := range []string{r.Tenant, r.ActionID, r.ApprovalID, r.Inspector, r.Approver} {
		if !repairID(raw) {
			return false
		}
	}
	return r.ApprovalID[14] == '7' && r.ActionID[14] == '7' && r.Inspector != r.Approver
}

func (r Repair) proofs() bool {
	seen := map[[32]byte]bool{{}: true}
	for _, raw := range []string{r.WireDigest, r.MissingDigest, r.DLQDigest, r.PGDigest} {
		digest, err := hex.DecodeString(raw)
		if err != nil || len(digest) != 32 || seen[[32]byte(digest)] || hex.EncodeToString(digest) != raw {
			return false
		}
		seen[[32]byte(digest)] = true
	}
	return true
}

// Valid 检查路由、流、摘要、双人复核及 15 分钟内的审批有效区间。
func (r Repair) Valid(route Route) bool {
	return route.Group != "" && r.Stream == "SINK_"+route.Group && r.StreamCreatedNS > 0 && r.PublishSeq > 0 &&
		route.Revision == r.RouteRevision && route.PolicyRevision == r.PolicyRevision &&
		r.identities() && r.proofs() && r.CheckedAtMS > 0 &&
		r.CheckedAtMS <= r.ApprovedAtMS && r.ApprovedAtMS < r.ExpiresAtMS &&
		r.ExpiresAtMS-r.CheckedAtMS <= int64(15*time.Minute/time.Millisecond)
}

// Current 要求审批已经生效且尚未过期。
func (r Repair) Current(now time.Time) bool {
	return now.UnixMilli() >= r.ApprovedAtMS && now.UnixMilli() < r.ExpiresAtMS
}
