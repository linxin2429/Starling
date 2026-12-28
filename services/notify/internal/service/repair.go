package service

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/notifyclient"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// RepairFiles 只在独立 CLI 进程内使用。签名覆盖工单的全部原始字节，包括末尾换行。
type RepairFiles struct {
	Trust, Approval, InspectorSignature, ApproverSignature, Intent, Isolation []byte
}

type repairTrust struct {
	Tenant string `json:"tenant_id"`
	User   string `json:"user_id"`
	Role   string `json:"role"`
	Key    []byte `json:"public_key"`
}

type repairTicket struct {
	Operation        string    `json:"operation"`
	Tenant           string    `json:"tenant_id"`
	Request          string    `json:"request_id"`
	Issue            string    `json:"issue_id"`
	MID              string    `json:"mid"`
	Source           string    `json:"source"`
	Inspector        string    `json:"inspector_id"`
	Approver         string    `json:"approver_id"`
	Candidate        string    `json:"candidate_digest"`
	Wire             string    `json:"wire_sha256"`
	Isolation        string    `json:"isolation_sha256"`
	Isolated         bool      `json:"credentials_isolated"`
	OriginalInternal bool      `json:"original_internal_allowed"`
	OriginalExternal bool      `json:"original_external_allowed"`
	ApprovedAt       time.Time `json:"approved_at"`
	ExpiresAt        time.Time `json:"expires_at"`
	QuarantinedAt    time.Time `json:"quarantined_at"`
}

func (r repairTrust) valid() bool {
	return repairID(r.Tenant, 7) && repairID(r.User, 7) && len(r.Key) == ed25519.PublicKeySize &&
		(r.Role == "inspector" || r.Role == "approver")
}

func (r repairTrust) matches(tenant, user, role string) bool {
	return r.Tenant == tenant && r.Role == role && r.User == user
}

func (f *RepairFiles) signed(ticket *repairTicket) bool {
	var records []repairTrust
	if len(f.Trust) > 64<<10 || json.Unmarshal(f.Trust, &records, json.RejectUnknownMembers(true)) != nil {
		return false
	}
	users := make(map[string]bool)
	keys := make(map[string]bool)
	var inspector, approver ed25519.PublicKey
	for _, r := range records {
		if !r.valid() || users[r.User] || keys[string(r.Key)] {
			return false
		}
		users[r.User], keys[string(r.Key)] = true, true
		if r.matches(ticket.Tenant, ticket.Inspector, "inspector") {
			inspector = r.Key
		}
		if r.matches(ticket.Tenant, ticket.Approver, "approver") {
			approver = r.Key
		}
	}
	return inspector != nil && approver != nil &&
		ed25519.Verify(inspector, f.Approval, f.InspectorSignature) &&
		ed25519.Verify(approver, f.Approval, f.ApproverSignature)
}

func repairID(raw string, version uuid.Version) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id.Variant() == uuid.RFC4122 && id.Version() == version && raw == id.String()
}

func repairHash(raw string, dst *[32]byte) bool {
	if len(raw) != 64 {
		return false
	}
	_, err := hex.Decode(dst[:], []byte(raw))
	return err == nil && raw == hex.EncodeToString(dst[:]) && *dst != [32]byte{}
}

func (f *RepairFiles) original(t *repairTicket) (*biz.Intent, error) {
	var req eventv1.NotificationRequested
	if len(f.Intent) > 8192 || proto.Unmarshal(f.Intent, &req) != nil ||
		req.GetMid() != t.MID || req.GetTenantId() != t.Tenant || source(req.GetSource()) != t.Source {
		return nil, biz.ErrDenied
	}
	digest, err := notifyclient.Digest(&req)
	if err != nil {
		return nil, biz.ErrDenied
	}
	// 拒绝重复字段、非规范编码等可造成多种解释的输入。
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&req)
	if err != nil || !bytes.Equal(canonical, f.Intent) {
		return nil, biz.ErrDenied
	}
	intent, err := readIntent(&req)
	if err != nil {
		return nil, biz.ErrDenied
	}
	intent.Digest = digest[:]
	return intent, nil
}

func (t *repairTicket) valid() bool {
	return t.Operation == "notify.repair-intake.v1" && t.Isolated && t.OriginalInternal &&
		repairID(t.Request, 4) && repairID(t.Issue, 7) && repairID(t.MID, 7) &&
		!t.QuarantinedAt.IsZero() && t.QuarantinedAt.Nanosecond()%1000 == 0 &&
		!t.ApprovedAt.IsZero() && !t.ExpiresAt.IsZero()
}

// Parse 拒绝未知字段、重复字段和跨租户签名。只允许原服务持久化的请求字节进入回源校验。
func (f *RepairFiles) Parse() (*biz.RepairOrder, error) {
	var t repairTicket
	if len(f.Approval) > 4096 || json.Unmarshal(f.Approval, &t, json.RejectUnknownMembers(true)) != nil ||
		!t.valid() || !f.signed(&t) {
		return nil, biz.ErrDenied
	}
	order := &biz.RepairOrder{
		TenantID: uuid.MustParse(t.Tenant), RequestID: uuid.MustParse(t.Request), IssueID: uuid.MustParse(t.Issue),
		Inspector: uuid.MustParse(t.Inspector), Approver: uuid.MustParse(t.Approver),
		ApprovedAt: t.ApprovedAt, ExpiresAt: t.ExpiresAt, QuarantinedAt: t.QuarantinedAt,
		OriginalInternal: t.OriginalInternal, OriginalExternal: t.OriginalExternal,
		WireDigest: sha256.Sum256(f.Intent), ApprovalDigest: sha256.Sum256(f.Approval),
	}
	if !repairHash(t.Candidate, &order.CandidateDigest) || !repairHash(t.Isolation, &order.IsolationDigest) ||
		t.Wire != hex.EncodeToString(order.WireDigest[:]) || order.IsolationDigest == order.WireDigest ||
		len(bytes.TrimSpace(f.Isolation)) == 0 || order.IsolationDigest != sha256.Sum256(f.Isolation) {
		return nil, biz.ErrDenied
	}
	intent, err := f.original(&t)
	if err != nil {
		return nil, err
	}
	order.Intent = *intent
	return order, nil
}
