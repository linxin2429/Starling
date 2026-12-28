package coverage

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/google/uuid"
)

// 恢复动作限定为单条证据补位、已核实 WAL 的换主、永久封存与新代切换。
const (
	Repair       = "repair"
	Timeline     = "timeline"
	Seal         = "seal"
	Activate     = "activate"
	RecoverModel = "model"
)

// ReplayWitness 来自已通过原始信封验证且发送成功的单条重放。目标位置仍须由原消费链证明。
type ReplayWitness struct {
	TenantID, Epoch, MID       uuid.UUID
	Stream                     string
	Original, Target, Isolated int64
	Partition                  int
	Uplink                     int64
	RequirePlan                bool
	WireDigest, EnvelopeDigest []byte
}

// Valid 要求同一来源、同一事件的原始身份与两个独立摘要完整。
func (w *ReplayWitness) Valid() bool {
	return w != nil && w.TenantID.Version() == 7 && w.Epoch.Version() == 7 && w.MID.Version() == 7 &&
		w.Stream != "" && w.Original > 0 && w.Target > w.Original && w.Isolated > 0 &&
		len(w.WireDigest) == sha256.Size && len(w.EnvelopeDigest) == sha256.Size
}

// RecoveryRequest 是只读检查产生的、由两名独立审批人签署的完整恢复单。
// State 和 Bus 对应同一静止现场，Timeline 操作必须在换主前取得该凭据。
type RecoveryRequest struct {
	ID         uuid.UUID      `json:"id"`
	Action     string         `json:"action"`
	Epoch      uuid.UUID      `json:"epoch"`
	Next       uuid.UUID      `json:"next,omitzero"`
	SourceFrom time.Time      `json:"source_from"`
	Timeline   string         `json:"timeline"`
	WAL        string         `json:"wal"`
	State      []byte         `json:"state"`
	Bus        []byte         `json:"bus,omitzero"`
	Baseline   []byte         `json:"baseline,omitzero"`
	Model      *ModelWitness  `json:"model,omitzero"`
	Witness    *ReplayWitness `json:"witness,omitzero"`
	IssuedAt   time.Time      `json:"issued_at"`
	ExpiresAt  time.Time      `json:"expires_at"`
}

// Approval 是在独立审批终端对原始清单字节产生的离线签名。
type Approval struct {
	Operator  uuid.UUID `json:"operator"`
	Signature []byte    `json:"signature"`
}

// Endorsement 只有通过两个不同登记公钥的验证后才能进入事务。
type Endorsement struct {
	Request   RecoveryRequest
	Digest    [sha256.Size]byte
	Operators [2]uuid.UUID
}

var errApproval = errors.New("恢复清单无效、已过期或未获两名独立审批人签署")

// Endorse 核实名单、签名字节与有效期。禁止复用同一人员或同一公钥。
func Endorse(raw, approval []byte, keys map[uuid.UUID]ed25519.PublicKey, now time.Time) (Endorsement, error) {
	var r RecoveryRequest
	var a [2]Approval
	if json.Unmarshal(raw, &r, json.RejectUnknownMembers(true)) != nil ||
		json.Unmarshal(approval, &a, json.RejectUnknownMembers(true)) != nil || r.Validate(now) != nil {
		return Endorsement{}, errApproval
	}
	canonical, err := json.Marshal(r)
	if err != nil || !bytes.Equal(canonical, raw) || a[0].Operator == a[1].Operator ||
		bytes.Equal(keys[a[0].Operator], keys[a[1].Operator]) {
		return Endorsement{}, errApproval
	}
	e := Endorsement{Request: r, Digest: sha256.Sum256(raw)}
	for i, item := range a {
		key := keys[item.Operator]
		if item.Operator == uuid.Nil || len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, raw, item.Signature) {
			return Endorsement{}, errApproval
		}
		e.Operators[i] = item.Operator
	}
	return e, nil
}

// Validate 校验一次性恢复单的作用范围，避免通用参数在其他动作中被静默忽略。
func (r RecoveryRequest) Validate(now time.Time) error {
	if r.ID.Version() != 7 || r.Epoch.Version() != 7 || len(r.State) != sha256.Size || r.Timeline == "" ||
		r.WAL == "" || r.SourceFrom.IsZero() || now.Before(r.IssuedAt) || !now.Before(r.ExpiresAt) ||
		r.ExpiresAt.Sub(r.IssuedAt) > 15*time.Minute || (r.Action == Repair) != (r.Witness != nil) ||
		(r.Action == Activate) != (r.Next != uuid.Nil) {
		return errApproval
	}
	return r.validateAction()
}

func (r RecoveryRequest) validateAction() error {
	if r.Witness != nil && (!r.Witness.Valid() || r.Witness.Epoch != r.Epoch) {
		return errApproval
	}
	if (r.Action == RecoverModel) != (r.Model != nil) || (r.Model != nil && r.Model.Validate() != nil) {
		return errApproval
	}
	switch r.Action {
	case Seal:
		if len(r.Bus) != 0 || len(r.Baseline) != 0 {
			return errApproval
		}
	case Repair, Timeline, Activate, RecoverModel:
		if len(r.Bus) != sha256.Size || len(r.Baseline) != sha256.Size {
			return errApproval
		}
	default:
		return errApproval
	}
	return nil
}
