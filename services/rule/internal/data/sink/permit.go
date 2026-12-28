package sink

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/crypto"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 两次读取同一不可变快照。强复核和解密在事务外，最终锁内比较整个快照摘要。
type evidence struct {
	Epochs
	TargetID, ActionID, Purpose, CreatedBy, ConfigID, SecretID, DispatchID string
	TargetRevision, PolicyRevision, CredentialVersion, WriteNS, SendEpoch  int64
	ConfigCipher, ConfigDigest, SecretCipher, PayloadCipher, PayloadDigest []byte
	Deadline, LeaseUntil, CreatedAt, EventTime                             time.Time
	PayloadSize                                                            int32
}

func (s *Store) evidence(tx *gorm.DB, q biz.Ticket, lock bool) (*evidence, error) {
	route := s.Registry[q.Tenant]
	now := s.now()
	stmt := selectAttempt
	suffix := " FOR SHARE OF r,t,w,c,v,g,f FOR UPDATE OF d,a"
	if q.Probe {
		stmt = selectProbe
		suffix = " FOR SHARE OF r,t,c,v FOR UPDATE OF a"
	}
	if lock {
		stmt += suffix
	}
	var row evidence
	err := found(tx.Raw(stmt, q.Tenant, q.Group, route.Revision, route.PolicyRevision,
		q.WorkID, q.Generation, q.AttemptID, q.RequestID, now, now).Scan(&row))
	if errors.Is(err, biz.ErrNotFound) {
		return nil, biz.ErrDenied
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

const selectProbe = `
            SELECT a.id AS action_id,a.target_id,a.target_revision,a.policy_revision,a.credential_version,a.created_by,
        a.tenant_epoch,a.principal_epoch,a.grant_epoch,a.deadline,a.lease_until,a.created_at,'PROBE' AS purpose,
        v.id AS config_id,v.config_cipher,v.config_digest,c.id AS secret_id,c.secret_cipher,t.send_epoch
    FROM rule_sink_test a JOIN rule_sink_route r ON r.tenant_id=a.tenant_id AND r.group_name=a.group_name
        AND r.route_revision=a.route_revision
    JOIN rule_sink t ON t.tenant_id=a.tenant_id AND t.id=a.target_id
        AND a.target_revision IN (t.active_revision,t.draft_revision) AND t.deleted_at IS NULL
    JOIN rule_sink_credential c ON c.tenant_id=a.tenant_id AND c.target_id=a.target_id
        AND c.target_revision=a.target_revision AND c.credential_version=a.credential_version
        AND c.state IN ('STAGED','ACTIVE') AND c.revoked_at IS NULL
    JOIN rule_sink_version v ON v.tenant_id=a.tenant_id AND v.target_id=a.target_id
        AND v.target_revision=a.target_revision
    WHERE a.tenant_id=? AND a.group_name=? AND a.route_revision=? AND a.policy_revision=?
        AND a.id=? AND a.lease_generation=? AND a.attempt_id=? AND a.request_id=?
        AND a.lease_until>? AND a.deadline>? AND a.state='RUNNING' AND a.authorized_at IS NULL`

const selectAttempt = `SELECT d.target_id,d.target_revision,f.policy_revision,c.credential_version,d.send_epoch,
        d.work_deadline AS deadline,d.lease_until,a.created_at,d.purpose,d.action_id,
        v.id AS config_id,v.config_cipher,v.config_digest,c.id AS secret_id,c.secret_cipher,
        f.id AS dispatch_id,f.write_ns,f.event_time,f.payload_digest,f.payload_size,
        CASE WHEN d.purpose='SEND' THEN f.payload_cipher END AS payload_cipher
    FROM rule_delivery d JOIN rule_sink_route r ON r.tenant_id=d.tenant_id AND r.group_name=d.group_name
        AND r.route_revision=d.route_revision
    JOIN rule_delivery_attempt a ON a.tenant_id=d.tenant_id AND a.delivery_id=d.id AND a.id=d.attempt_id
        AND a.created_at=d.attempt_at AND a.action_id=d.action_id AND a.lease_generation=d.lease_generation
        AND a.purpose=d.purpose AND a.target_id=d.target_id AND a.group_name=d.group_name AND a.request_id=d.request_id
    JOIN rule_sink_dispatch f ON f.tenant_id=d.tenant_id AND f.action_id=d.action_id AND f.target_id=d.target_id
        AND f.target_revision=d.target_revision AND f.group_name=d.group_name AND d.route_revision=f.route_revision
        AND f.sequence_no=d.sequence_no AND f.send_epoch=d.send_epoch AND f.deadline=d.deadline
        AND f.publish_seq>0 AND f.handoff_at IS NOT NULL AND f.state='ACCEPTED' AND f.released_at IS NULL
    JOIN rule_sink t ON t.tenant_id=d.tenant_id AND t.id=d.target_id AND t.active_revision=d.target_revision
        AND t.state='ACTIVE' AND t.send_epoch=d.send_epoch AND t.deleted_at IS NULL
    JOIN rule_sink_runtime w ON w.tenant_id=t.tenant_id AND w.target_id=t.id AND w.send_epoch=t.send_epoch
        AND w.is_enabled AND (w.circuit='CLOSED' OR (w.circuit='HALF_OPEN' AND w.probe_id=d.attempt_id))
    JOIN rule_sink_version v ON v.tenant_id=t.tenant_id AND v.target_id=t.id AND v.target_revision=t.active_revision
    JOIN rule_sink_credential c ON c.tenant_id=t.tenant_id AND c.target_id=t.id AND
            c.credential_version=t.active_credential
        AND c.target_revision=t.active_revision AND c.state='ACTIVE' AND c.revoked_at IS NULL
        AND c.approved_route=f.route_revision AND c.approved_policy=f.policy_revision
    JOIN rule_sink_credential g ON g.tenant_id=t.tenant_id AND g.target_id=t.id AND
            g.credential_version=f.signature_version
        AND g.target_revision=t.active_revision AND g.state IN ('ACTIVE','DRAINING') AND g.revoked_at IS NULL
    WHERE d.tenant_id=? AND d.group_name=? AND d.route_revision=? AND f.policy_revision=?
        AND d.id=? AND d.lease_generation=? AND d.attempt_id=? AND d.request_id=?
        AND d.lease_until>? AND d.work_deadline>? AND d.state='CLAIMED'
        AND a.authorized_at IS NULL AND a.finished_at IS NULL AND a.revoked_at IS NULL AND d.closed_at IS NULL
        AND ((d.purpose='SEND' AND NOT d.is_manual_query AND d.work_deadline<=f.deadline AND d.write_count<16
            AND (NOT d.has_unresolved OR f.is_deduplicated))
          OR (d.purpose='QUERY' AND d.has_unresolved AND f.is_queryable AND d.last_write_at IS NOT NULL
            AND d.work_deadline<=d.last_write_at+interval '30 days'
            AND EXISTS (SELECT 1 FROM rule_delivery_attempt first_send WHERE first_send.tenant_id=d.tenant_id
                AND first_send.delivery_id=d.id AND first_send.action_id=d.action_id AND
            first_send.target_id=d.target_id
                AND first_send.purpose='SEND' AND first_send.lease_generation<d.lease_generation
                AND first_send.created_at BETWEEN f.created_at AND d.last_write_at
                AND first_send.authorized_at IS NOT NULL AND first_send.started_at=d.last_write_at)))`

func (e *evidence) digest(q biz.Ticket) ([32]byte, error) {
	b, err := biz.Encode(struct {
		Work     biz.Ticket
		Evidence *evidence
	}{q, e})
	if err != nil {
		return [32]byte{}, biz.ErrCorrupt.WithCause(err)
	}
	return sha256.Sum256(b), nil
}

func (s *Store) decrypt(ctx context.Context,
	tenant, table, id, column string, cipher []byte, value any,
) ([32]byte, error) {
	aad := crypto.AAD{TenantID: tenant, Table: table, RowID: id, Column: column}
	b, err := s.Env.Decrypt(ctx, aad, cipher)
	if err != nil {
		return [32]byte{}, biz.ErrUnavailable.WithCause(err)
	}
	defer clear(b)
	if err := biz.Decode(b, value); err != nil {
		return [32]byte{}, biz.ErrCorrupt.WithCause(err)
	}
	return sha256.Sum256(b), nil
}

func (s *Store) material(ctx context.Context, m *biz.Material, e *evidence) error {
	digest, err := s.decrypt(ctx, m.TenantID, "rule_sink_version", e.ConfigID, "config", e.ConfigCipher, &m.Config)
	if err != nil {
		return err
	}
	if len(e.ConfigDigest) != 32 || digest != [32]byte(e.ConfigDigest) {
		return biz.ErrCorrupt
	}
	if _, err := s.Registry[m.TenantID].Match(&m.Config, false); err != nil {
		return biz.ErrDenied
	}
	if m.Purpose == biz.Query && !m.Config.Queryable() {
		return biz.ErrDenied
	}
	_, err = s.decrypt(ctx, m.TenantID, "rule_sink_credential", e.SecretID, "secret", e.SecretCipher, &m.Credential)
	if err != nil {
		return err
	}
	if !m.Credential.ValidFor(m.Config.Protocol) {
		return biz.ErrCorrupt
	}
	if !m.Config.SignsRequest() {
		clear(m.Credential.SigningKey)
		m.Credential.SigningKey = nil
	}
	return s.content(ctx, m, e)
}

func (s *Store) content(ctx context.Context, m *biz.Material, e *evidence) error {
	if m.Purpose == biz.ProbeOnly {
		return nil
	}
	if len(e.PayloadDigest) != 32 || e.PayloadSize <= 0 || e.PayloadSize > biz.MaxPayload {
		return biz.ErrCorrupt
	}
	m.Digest, m.Size = [32]byte(e.PayloadDigest), e.PayloadSize
	m.EventTime, m.WriteTime = e.EventTime.UTC(), time.Unix(0, e.WriteNS).UTC()
	if m.Purpose == biz.Query {
		return nil
	}
	var content payload
	if _, err := s.decrypt(ctx, m.TenantID, "rule_sink_dispatch", e.DispatchID,
		"payload", e.PayloadCipher, &content); err != nil {
		clear(content.Body)
		return err
	}
	m.Payload, m.Signature, m.PartitionKey = content.Body, content.Signature, content.PartitionKey
	if len(m.Payload) != int(m.Size) || sha256.Sum256(m.Payload) != m.Digest || m.Signature == "" {
		return biz.ErrCorrupt
	}
	return nil
}

func (s *Store) authorize(ctx context.Context, m *biz.Material, e *evidence) (func() bool, error) {
	until := s.Clock.Now().Add(time.Second)
	var valid func() bool
	switch m.Purpose {
	case biz.ProbeOnly:
		a := biz.Actor{Tenant: m.TenantID, User: strings.TrimPrefix(e.CreatedBy, "user:"), All: true}
		ep, check, err := s.Grants.Check(ctx, a, e.Epochs)
		if err != nil {
			return nil, err
		}
		if ep != e.Epochs {
			return nil, biz.ErrDenied
		}
		valid = check
	case biz.Send, biz.Query:
		method := s.Authority.AuthorizeAction
		if m.Purpose == biz.Query {
			method = s.Authority.AuthorizeSinkQuery
		}
		exp, err := method(ctx, m.TenantID, m.ActionID)
		if err != nil {
			return nil, err
		}
		if exp.Before(until) {
			until = exp
		}
	default:
		return nil, biz.ErrDenied
	}
	if e.LeaseUntil.Before(until) {
		until = e.LeaseUntil
	}
	if e.Deadline.Before(until) {
		until = e.Deadline
	}
	m.PermitUntil = until.UTC().Truncate(time.Microsecond)
	return func() bool { return s.Clock.Now().Before(m.PermitUntil) && (valid == nil || valid()) }, nil
}

// Issue 在两次受组约束的快照之间解密并复核。签发成功后即使响应丢失也不重发秘密。
func (s *Store) Issue(ctx context.Context, q biz.Ticket) (*biz.Material, error) {
	if q.Group == "" || s.Registry[q.Tenant].Group != q.Group {
		return nil, biz.ErrDenied
	}
	var e *evidence
	err := s.tx(ctx, q.Tenant, func(_ context.Context, tx *gorm.DB) error {
		var err error
		e, err = s.evidence(tx, q, false)
		return err
	})
	if err != nil {
		return nil, err
	}
	m := &biz.Material{
		TenantID: q.Tenant, TargetID: e.TargetID, ActionID: e.ActionID, Purpose: e.Purpose,
		Revision: e.TargetRevision, Policy: e.PolicyRevision, CredentialVersion: e.CredentialVersion,
		Deadline: e.Deadline,
	}
	if err := s.issue(ctx, q, e, m); err != nil {
		m.Clear()
		if authErr := s.denyAudit(ctx, q, e); authErr != nil {
			return nil, authErr
		}
		return nil, err
	}
	return m, nil
}

func (s *Store) issue(ctx context.Context, q biz.Ticket, e *evidence, m *biz.Material) error {
	if !biz.Allowed(s.External, q.Tenant, m.Purpose) {
		return biz.ErrUnavailable
	}
	digest, err := e.digest(q)
	if err != nil {
		return err
	}
	m.Authorization = digest
	if err := s.material(ctx, m, e); err != nil {
		return err
	}
	valid, err := s.authorize(ctx, m, e)
	if err != nil {
		return err
	}
	err = s.tx(ctx, q.Tenant, func(ctx context.Context, tx *gorm.DB) error {
		current, err := s.evidence(tx, q, true)
		if err != nil {
			return err
		}
		hash, err := current.digest(q)
		if err != nil {
			return err
		}
		if hash != digest || !valid() || !biz.Allowed(s.External, q.Tenant, m.Purpose) {
			return biz.ErrConflict
		}
		if err := s.reservePermit(tx, q, m, e.CreatedAt); err != nil {
			return err
		}
		return s.permitAudit(ctx, tx, q, e, true)
	})
	if err != nil {
		return err
	}
	if !valid() {
		return biz.ErrUnavailable
	}
	return nil
}

func (s *Store) reservePermit(tx *gorm.DB, q biz.Ticket, m *biz.Material, created time.Time) error {
	now := s.now()
	if q.Probe {
		return updated(tx.Exec(`UPDATE rule_sink_test SET authorized_at=?,permit_until=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND group_name=? AND id=? AND attempt_id=? AND lease_generation=?
            AND request_id=? AND authorized_at IS NULL AND state='RUNNING'`,
			now, m.PermitUntil, now, system, q.Tenant, q.Group, q.WorkID, q.AttemptID, q.Generation, q.RequestID))
	}
	return updated(tx.Exec(`UPDATE rule_delivery_attempt SET authorized_at=?,permit_until=?,credential_version=?,
        updated_at=?,updated_by=? WHERE tenant_id=? AND group_name=? AND id=? AND created_at=?
        AND lease_generation=? AND request_id=? AND authorized_at IS NULL AND finished_at IS NULL`,
		now, m.PermitUntil, m.CredentialVersion, now, system, q.Tenant, q.Group,
		q.AttemptID, created, q.Generation, q.RequestID))
}

func (s *Store) denyAudit(ctx context.Context, q biz.Ticket, e *evidence) error {
	return s.tx(ctx, q.Tenant, func(ctx context.Context, tx *gorm.DB) error {
		return s.permitAudit(ctx, tx, q, e, false)
	})
}

func (s *Store) permitAudit(ctx context.Context, tx *gorm.DB, q biz.Ticket, e *evidence, granted bool) error {
	proof, err := structpb.NewStruct(map[string]any{
		"attempt_id": q.AttemptID, "work_id": q.WorkID, "generation": q.Generation, "group": q.Group,
		"purpose": e.Purpose, "target_revision": e.TargetRevision, "credential_version": e.CredentialVersion,
		"policy_revision": e.PolicyRevision, "granted": granted,
	})
	if err != nil {
		return biz.ErrCorrupt.WithCause(err)
	}
	item := audit.Entry{
		TenantID: q.Tenant, Entity: "sink", Action: "attempt_authorized", ResourceType: "rule.iot/RuleSink",
		ResourceName: "ruleSinks/" + e.TargetID, New: proof,
	}
	if !granted {
		item.Action = "attempt_denied"
		item.Result = eventv1.AuditRecord_RESULT_FAILED
		item.ErrorReason = "PERMISSION_DENIED"
	}
	return s.Audit.Record(ctx, tx, item)
}
