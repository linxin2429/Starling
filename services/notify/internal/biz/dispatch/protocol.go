package dispatch

import (
	"context"
	"crypto/sha256"
	"time"
	"uuid"

	googleuuid "github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/rollout"
)

// Lease 是不含收件人及凭据的短时工作提示。执行槽只能原样交还前四项申请一次许可。
type Lease struct {
	TenantID, JobID string
	Generation      int64
	ExpireTime      time.Time
}

// Offer 仅额外携带并发分流所需的类别和租户盲索引。
type Offer struct {
	Lease
	Operation Operation
	Channel   Channel
	TargetKey []byte
}

// Claim 在同一工作代次绑定一个独立随机证明的摘要和本次幂等键。
type Claim struct {
	Lease
	ProofHash []byte
	RequestID string
}

// Grant 仅能用于领取一次材料。过期后无法使用或延长。
type Grant struct {
	AttemptID   string
	StartBefore time.Time
}

// Token 由同一个执行槽临时持有。证明明文不跨尝试、进程或持久层复用。
type Token struct {
	TenantID, AttemptID string
	Proof               []byte
}

// Report 是对已许可尝试绑定的一组确定观测，不允许再执行外发来重建观测。
type Report struct {
	Token
	RequestID string
	Operation Operation
	Observation
}

// Outcome 表示已核实并入账的结论。冲突时暂停自动推进。
type Outcome struct {
	Result   Result
	Disputed bool
}

// Ledger 是通知 API 内部授权与证据账本。
type Ledger interface {
	Offer(ctx context.Context) (Offer, error)
	Arm(ctx context.Context, c Claim) (Grant, error)
	Material(ctx context.Context, t Token) (Material, error)
	Report(ctx context.Context, r Report) (Outcome, error)
}

// RequestID 只接受规范 UUIDv4 请求标识。
func RequestID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.String() == s && id[6]>>4 == 4 && id[8]>>6 == 2
}

// Check 校验领取请求。重放的截止由原始登记结果决定，不能以重报刷新。
func (c Claim) Check() error {
	if !validID(c.TenantID) || !validID(c.JobID) || c.Generation < 1 || c.ExpireTime.IsZero() ||
		len(c.ProofHash) != sha256.Size || !RequestID(c.RequestID) {
		return invalid("工作提示或授权证明格式错误")
	}
	return nil
}

// Check 校验执行槽证明的长度和绑定键。
func (t Token) Check() error {
	if !validID(t.TenantID) || !validID(t.AttemptID) || len(t.Proof) != sha256.Size {
		return invalid("尝试或证明格式错误")
	}
	return nil
}

// Check 校验观测的阶段、写出时序和报告请求键；原许可及观察期在账本检查。
func (r Report) Check() error {
	if err := r.Token.Check(); err != nil {
		return err
	}
	if !RequestID(r.RequestID) || r.ObservedAt.IsZero() || r.StartedAt.After(r.ObservedAt) ||
		!r.validResult() || !r.Evidence.valid() {
		return invalid("报告阶段、观测时间或证据格式错误")
	}
	return nil
}

func (r Report) validResult() bool {
	empty := r.StartedAt.IsZero()
	switch r.Operation {
	case Send:
		if r.Result == NotSent {
			return empty
		}
		return r.Result == Rejected || !empty && (r.Result == Unknown || r.Result == Accepted)
	case Probe:
		return empty && (r.Result == Connected || r.Result == NotSent || r.Result == Rejected)
	case Query:
		switch r.Result {
		case Delivered, Failed:
			return !empty
		case Pending, Unknown, NotSent, Rejected:
			return true
		default:
			return false
		}
	}
	return false
}

func (e Evidence) valid() bool {
	if len(e.TargetKey) != sha256.Size || e.RetryAfterSeconds < 0 || e.RetryAfterSeconds > 86400 ||
		len(e.ReceiptBody) > 16384 || len(e.ReceiptSignature) > 256 || len(e.ProviderRef) > 256 {
		return false
	}
	if e.ProviderRef != "" && !scalar(e.ProviderRef, 256) {
		return false
	}
	switch e.Reason {
	case "", "INVALID_MATERIAL", "POLICY", "IDENTITY", "EXPIRED", "TRANSPORT", "PROTOCOL",
		"SERVICE", "RATE_LIMIT", "NOT_FOUND", "NO_RECEIPT", "RECEIPT_INVALID", "REQUEST",
		"KEYWORD", "TEMPORARY", "TRUNCATED", "WAITING", "REDIRECT":
		return true
	}
	return false
}

// Binds 限制每个渠道可提交的证据类别和流水号。Webhook 签收须由 API 自行验证并升级。
func (r Report) Binds(kind Channel, lookup QueryKey) bool {
	e := r.Evidence
	if !r.validMetadata(kind) {
		return false
	}
	switch r.Result {
	case Accepted:
		return (e.Reason == "" || kind == Webhook && e.Reason == "RECEIPT_INVALID") && kind.acceptance(e)
	case Connected:
		return e.ProviderRef == "" && e.Reason == "" && kind.connected(e)
	case Delivered, Failed:
		return e.Reason == "" && kind.receipt(r.Result, e, lookup)
	default:
		return e.Kind == "" && e.ProviderRef == "" && r.failureReason(kind)
	}
}

func (r Report) validMetadata(kind Channel) bool {
	e := r.Evidence
	if len(e.ReceiptBody) != 0 || e.ReceiptSignature != "" {
		if kind != Webhook || r.Result != Accepted && r.Result != Pending {
			return false
		}
	}
	if e.RetryAfterSeconds > 0 && (r.Result != Rejected || e.Reason != "RATE_LIMIT") {
		return false
	}
	if e.ProviderTime.IsZero() {
		return true
	}
	return (r.Result == Delivered || r.Result == Failed) && !e.ProviderTime.After(r.ObservedAt.Add(5*time.Minute))
}

func (c Channel) connected(e Evidence) bool {
	if c == SMTP {
		return e.Kind == "SMTP_EHLO"
	}
	return e.Kind == "TLS"
}

func (r Report) failureReason(kind Channel) bool {
	switch r.Result {
	case NotSent:
		switch r.Evidence.Reason {
		case "INVALID_MATERIAL", "POLICY", "IDENTITY", "EXPIRED", "TRANSPORT", "PROTOCOL":
			return true
		}
	case Rejected:
		switch r.Evidence.Reason {
		case "TEMPORARY", "IDENTITY", "RATE_LIMIT", "REDIRECT", "REQUEST", "KEYWORD":
			return r.Operation != Send || !r.StartedAt.IsZero() || kind == SMTP
		}
	case Unknown, Pending:
		return r.Evidence.Reason != ""
	default:
		return false
	}
	return false
}

func (c Channel) receipt(result Result, e Evidence, lookup QueryKey) bool {
	if lookup.ProviderRef == "" || lookup.ProviderRef != e.ProviderRef {
		return false
	}
	return c == AliVoice && (result == Delivered && e.Kind == "VOICE_PLAYED" ||
		result == Failed && e.Kind == "VOICE_REPORT") ||
		(c == AliSMS || c == TencentSMS) && e.Kind == "SMS_REPORT"
}

func (c Channel) acceptance(e Evidence) bool {
	if e.ProviderRef != "" {
		return (c == AliSMS || c == TencentSMS) && e.Kind == "SMS_ACCEPTED" ||
			c == AliVoice && e.Kind == "VOICE_ACCEPTED"
	}
	switch c {
	case SMTP:
		return e.Kind == "RELAY_ACCEPTED"
	case DingTalk, Feishu, WeCom:
		return e.Kind == "BOT_ACCEPTED"
	case Webhook:
		return e.Kind == "HTTP_ACCEPTED"
	default:
		return false
	}
}

// AllowedBy 限制新授权和实际出站，已发尝试的只读核对在回退后仍须继续。
func (op Operation) AllowedBy(g rollout.Gate, tenant string) bool {
	id, err := uuid.Parse(tenant)
	if err != nil || id == uuid.Nil() || id.String() != tenant {
		return false
	}
	return op == Query || (op == Send || op == Probe) && g.External(googleuuid.UUID(id))
}
