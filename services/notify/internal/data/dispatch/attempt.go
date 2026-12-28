package dispatch

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"time"

	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/data/adapter"
)

// attempt 仅保留证明摘要。加密材料成功领取即在同一事务销毁。
type attempt struct {
	ID, DispatchID, JobID                               string
	Operation                                           biz.Operation
	Sequence                                            int
	Generation, CredentialRevision                      int64
	State, Reason, EvidenceKind                         string
	StartBefore, ArmedAt, MaterialAt, ObserveUntil      time.Time
	SendAttemptID                                       string
	SendAttemptAt                                       time.Time
	ProofHash, CircuitKey, ReportDigest, ProviderRefKey []byte
	ReportRequestID                                     string
	IsDisputed, HasBinding                              bool
	material, lookup, queryGrantKey                     []byte
	version, lookupVersion                              uint32
	units                                               int
}

// binding 永不包含发送凭据、模板变量、原正文或验证码。只由原 SEND 保存一份并按 AAD 绑定。
type binding struct {
	Key    biz.QueryKey
	Verify []byte
}

func (s *Store) prepare(ctx context.Context, d *record, w *work, p biz.Permit, until time.Time) (*attempt, error) {
	a := &attempt{
		ID: s.id(), Operation: w.Operation, StartBefore: until, CredentialRevision: p.CredentialRevision,
		CircuitKey: s.circuitKey(d, w.Operation, p.CredentialRevision),
	}
	var err error
	a.queryGrantKey, err = s.queryGrantKey(d, p, w.Operation)
	if err != nil {
		return nil, err
	}
	var content biz.Content
	var b binding
	err = s.tx(ctx, d.TenantID, func(ctx context.Context) error {
		switch w.Operation {
		case biz.Send:
			var row struct{ Body []byte }
			q := s.db.Conn(ctx).Raw(`SELECT body_cipher AS body FROM notify_dispatch
				WHERE tenant_id=? AND id=? AND state=''`, d.TenantID, d.DispatchID)
			if err := one(q, &row); err != nil {
				return err
			}
			return s.decode(ctx, contentAAD(d.TenantID, d.DispatchID), row.Body, &content)
		case biz.Query:
			return s.binding(ctx, d, &b, a.queryGrantKey)
		case biz.Probe:
			return nil
		}
		return deny()
	})
	if err != nil {
		return nil, err
	}
	m := biz.Material{
		TenantID: d.TenantID, AttemptID: a.ID, DispatchID: d.DispatchID, Operation: w.Operation,
		Channel: d.Channel, PolicyRevision: d.PolicyRevision, CredentialRevision: p.CredentialRevision,
		StartBefore: until, Deadline: w.Deadline, TargetKey: d.TargetKey,
	}
	m.Project(p.Endpoint, content, b.Key)
	if err := m.Check(s.now()); err != nil {
		return nil, err
	}
	a.units = content.SMSUnits
	if w.Operation == biz.Query {
		a.units = adapter.MaxLookupRequests(m)
	}
	a.material, a.version, err = s.protect(ctx, materialAAD(d.TenantID, a.ID), m)
	if err != nil {
		return nil, err
	}
	if w.Operation == biz.Send && d.Channel.DeliveryCapable(p.Endpoint) {
		return a, s.bind(ctx, m, a, p.Endpoint.ReceiptKey)
	}
	return a, nil
}

func (s *Store) bind(ctx context.Context, m biz.Material, a *attempt, verify []byte) error {
	b := binding{Key: biz.QueryKey{AttemptID: m.AttemptID}, Verify: verify}
	switch m.Channel {
	case biz.Webhook:
		digest, err := adapter.WebhookDigest(m)
		if err != nil {
			return err
		}
		b.Key.RequestDigest = digest
	case biz.AliSMS:
		b.Key.TemplateID = m.Content.TemplateID
		b.Key.Destination = m.Content.Destination
	case biz.AliVoice, biz.TencentSMS:
		b.Key.Destination = m.Content.Destination
	default:
		return deny()
	}
	var err error
	a.lookup, a.lookupVersion, err = s.protect(ctx, lookupAAD(m.TenantID, a.ID), b)
	return err
}

func (s *Store) queryGrantKey(d *record, p biz.Permit, op biz.Operation) ([]byte, error) {
	if op == biz.Probe {
		return nil, nil
	}
	if !d.Channel.DeliveryCapable(p.Endpoint) {
		if op == biz.Query {
			return nil, deny()
		}
		return nil, nil
	}
	if len(p.QueryGrant) != sha256.Size {
		return nil, deny()
	}
	return s.index(d.TenantID, "query_grant", d.ChannelID, string(d.IdentityKey), string(p.QueryGrant)), nil
}

func (s *Store) binding(ctx context.Context, d *record, b *binding, expected []byte) error {
	var row struct{ Value, GrantKey []byte }
	q := s.db.Conn(ctx).Raw(`SELECT provider_ref_cipher AS value,query_grant_hmac AS grant_key FROM notify_attempt
		WHERE tenant_id=? AND id=? AND created_at=? AND operation='SEND' AND dispatch_id=?`,
		d.TenantID, d.SendAttemptID, d.SendAttemptAt, d.DispatchID)
	if err := one(q, &row); err != nil {
		return err
	}
	// QUERY 必须先匹配原只读授权才能解开地址。原证明的回报在回退后仍可核验。
	if expected != nil && !hmac.Equal(expected, row.GrantKey) {
		return deny()
	}
	if len(row.Value) == 0 {
		return nil
	}
	if err := s.decode(ctx, lookupAAD(d.TenantID, d.SendAttemptID), row.Value, b); err != nil {
		return err
	}
	if b.Key.StartedAt.IsZero() && !d.ObserveFrom.IsZero() {
		// 回报失联时按已发许可时刻裁剪，不依赖 KMS 参与失联回收。
		b.Key.StartedAt = d.ObserveFrom
	}
	if b.Key.AttemptID != d.SendAttemptID {
		return deny()
	}
	return nil
}

func (s *Store) appendAttempt(ctx context.Context, d *record, w *work, x *application) error {
	a := x.attempt
	conn := s.db.Conn(ctx)
	q := conn.Exec(`INSERT INTO notify_attempt_key
		(id,tenant_id,dispatch_id,operation,sequence,attempt_at,arm_request_id,arm_digest,start_before,
		account_hmac,created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'notify','notify')`, a.ID, d.TenantID, d.DispatchID,
		w.Operation, a.Sequence, a.ArmedAt, x.claim.RequestID, x.sum, a.StartBefore, d.AccountKey, a.ArmedAt, a.ArmedAt)
	if err := once(q); err != nil {
		return err
	}
	return once(conn.Exec(`INSERT INTO notify_attempt
		(id,tenant_id,dispatch_id,sequence,operation,job_id,generation,proof_hash,credential_revision,circuit_hmac,
		query_grant_hmac,material_cipher,key_version,provider_ref_cipher,provider_ref_key_version,
		state,reason,evidence_kind,
		armed_at,start_before,observe_until,send_attempt_id,send_attempt_at,is_disputed,
		created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'SENDING','','',?,?,?,?,?,false,?,?,'notify','notify')`,
		a.ID, d.TenantID, d.DispatchID, a.Sequence, w.Operation, w.ID, w.Generation, x.claim.ProofHash,
		a.CredentialRevision, a.CircuitKey, a.queryGrantKey, a.material, a.version, a.lookup, nullable(a.lookupVersion),
		a.ArmedAt, a.StartBefore, a.ObserveUntil, nullable(a.SendAttemptID), nullable(a.SendAttemptAt),
		a.ArmedAt, a.ArmedAt))
}

func (s *Store) attempt(ctx context.Context, t, id string) (*attempt, error) {
	var a attempt
	q := s.db.Conn(ctx).Raw(`SELECT a.id,a.dispatch_id,a.job_id,a.operation,a.sequence,a.generation,
		a.credential_revision,a.state,a.reason,a.evidence_kind,a.start_before,a.armed_at,a.material_at,
		a.observe_until,a.send_attempt_id,a.send_attempt_at,a.proof_hash,a.circuit_hmac AS circuit_key,
		k.report_digest,k.report_request_id,a.is_disputed,k.provider_ref_hmac AS provider_ref_key,
		a.provider_ref_cipher IS NOT NULL AS has_binding FROM notify_attempt_key k JOIN notify_attempt a
		ON a.tenant_id=k.tenant_id AND a.id=k.id AND a.created_at=k.attempt_at
		WHERE k.tenant_id=? AND k.id=?`, t, id)
	return &a, one(q, &a)
}

func (s *Store) authenticate(ctx context.Context, t biz.Token) (*attempt, error) {
	a, err := s.attempt(ctx, t.TenantID, t.AttemptID)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(t.Proof)
	if !hmac.Equal(a.ProofHash, hash[:]) {
		return nil, deny()
	}
	return a, nil
}

func (a *attempt) usableAt(now time.Time) bool {
	return a.MaterialAt.IsZero() && a.State == "SENDING" && now.Before(a.StartBefore)
}

// Material 在同一短事务验证一次性证明、当前代次与凭据，擦除密文后再交付。
// RPC 失败时不得重复领取；失联由账本按保守未知处理。
func (s *Store) Material(ctx context.Context, t biz.Token) (biz.Material, error) {
	if err := t.Check(); err != nil {
		return biz.Material{}, err
	}
	var m biz.Material
	err := s.tx(ctx, t.TenantID, func(ctx context.Context) error {
		if err := s.lock(ctx, t.TenantID); err != nil {
			return err
		}
		a, err := s.authenticate(ctx, t)
		if err != nil {
			return err
		}
		if !a.Operation.AllowedBy(s.gate, t.TenantID) {
			return deny()
		}
		if !a.usableAt(s.now()) {
			return conflict()
		}
		d, err := s.record(ctx, t.TenantID, a.DispatchID)
		if err != nil {
			return err
		}
		w, err := s.work(ctx, t.TenantID, a.JobID)
		if err != nil {
			return err
		}
		if w.AttemptID != a.ID || w.Generation != a.Generation || w.State != "SENDING" || d.Disputed {
			return conflict()
		}
		if err := s.hooks.CheckCredential(ctx, w.ref(d), a.CredentialRevision); err != nil {
			return err
		}
		m = biz.Material{}
		return s.consume(ctx, t.TenantID, a, &m)
	})
	if err != nil {
		return biz.Material{}, err
	}
	return m, nil
}

func (s *Store) consume(ctx context.Context, t string, a *attempt, m *biz.Material) error {
	var row struct{ Value []byte }
	q := s.db.Conn(ctx).Raw(`SELECT material_cipher AS value FROM notify_attempt
		WHERE tenant_id=? AND id=? AND created_at=? AND material_at IS NULL`, t, a.ID, a.ArmedAt)
	if err := one(q, &row); err != nil {
		return err
	}
	if err := s.decode(ctx, materialAAD(t, a.ID), row.Value, m); err != nil {
		return err
	}
	now := s.now()
	if m.TenantID != t || m.AttemptID != a.ID || m.Operation != a.Operation || m.Check(now) != nil {
		return deny()
	}
	return once(s.db.Conn(ctx).Exec(`UPDATE notify_attempt SET material_at=?,material_cipher=NULL,key_version=NULL,
		updated_at=?,updated_by='notify' WHERE tenant_id=? AND id=? AND created_at=?
		AND state='SENDING' AND material_at IS NULL AND start_before>?`, now, now, t, a.ID, a.ArmedAt, now))
}
