package sink

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"time"

	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

var _ biz.Management = (*Store)(nil)

// Change 在同一事务提交目标、审计和请求结果，密钥加载和原发起者复核均在事务外。
func (s *Store) Change(ctx context.Context, a biz.Actor, c biz.Change) (biz.Mutation, error) {
	if !canManage(a) {
		return biz.Mutation{}, biz.ErrDenied
	}
	route := s.Registry[a.Tenant]
	if route.Group == "" {
		return biz.Mutation{}, biz.ErrUnverified
	}
	if err := c.Prepare(route); err != nil {
		return biz.Mutation{}, err
	}
	if err := s.Prepare(ctx, a.Tenant); err != nil {
		return biz.Mutation{}, err
	}
	if c.RequestID != "" {
		if result, ok, err := s.previous(ctx, a, c); err != nil || ok {
			return result, err
		}
	}
	if !allowedChange(s.External, a.Tenant, c.Operation) {
		return biz.Mutation{}, biz.ErrDenied
	}
	proof, err := s.approval(ctx, a, c)
	if err != nil {
		return biz.Mutation{}, err
	}
	var result biz.Mutation
	err = s.tx(ctx, a.Tenant, func(ctx context.Context, tx *gorm.DB) error {
		if ok, err := s.lockRequest(tx, a, c, &result); err != nil || ok {
			return err
		}
		if err := s.apply(ctx, tx, a, c, proof, &result); err != nil {
			return err
		}
		return s.remember(tx, a, c, result)
	})
	if err != nil {
		return biz.Mutation{}, err
	}
	return result, nil
}

// 查询幂等记录的密钥版本，轮换后仍能按原始响应重放，不重做权限操作。
func (s *Store) previous(ctx context.Context, a biz.Actor, c biz.Change) (biz.Mutation, bool, error) {
	var version uint32
	err := s.tx(ctx, a.Tenant, func(_ context.Context, tx *gorm.DB) error {
		return db.MapError(tx.Raw(`SELECT key_version FROM rule_sink_request
            WHERE tenant_id=? AND operation=? AND request_id=? AND created_at>?`,
			a.Tenant, c.Operation, c.RequestID, s.now().Add(-24*time.Hour)).Scan(&version).Error)
	})
	if err != nil || version == 0 {
		return biz.Mutation{}, false, err
	}
	if err = s.Env.PrepareVersion(ctx, a.Tenant, version); err != nil {
		return biz.Mutation{}, false, biz.ErrUnavailable
	}
	var out biz.Mutation
	var ok bool
	err = s.tx(ctx, a.Tenant, func(_ context.Context, tx *gorm.DB) error {
		var e error
		ok, e = s.lockRequest(tx, a, c, &out)
		return e
	})
	return out, ok, err
}

func (s *Store) lockRequest(tx *gorm.DB, a biz.Actor, c biz.Change, result *biz.Mutation) (bool, error) {
	if c.RequestID == "" {
		return false, nil
	}
	if c.RequestDigest == [32]byte{} {
		return false, biz.ErrCorrupt
	}
	// 同一请求正在处理时立即冲突，锁只作为互斥信号，身份与内容仍逐项校验。
	key := sha256.Sum256([]byte(a.Tenant + "/sink/" + c.Operation + "/" + c.RequestID))
	var got bool
	lockID := int64(binary.BigEndian.Uint64(key[:]) & (1<<63 - 1))
	if err := found(tx.Raw("SELECT pg_try_advisory_xact_lock(?)", lockID).Scan(&got)); err != nil {
		return false, err
	}
	if !got {
		return false, biz.ErrConflict
	}
	var row struct {
		ID, Creator  string
		Cipher, Hash []byte
	}
	err := found(tx.Raw(`SELECT id,created_by AS creator,response_cipher AS cipher,request_digest AS hash
        FROM rule_sink_request WHERE tenant_id=? AND operation=? AND request_id=? AND created_at>?`,
		a.Tenant, c.Operation, c.RequestID, s.now().Add(-24*time.Hour)).Scan(&row))
	if errors.Is(err, biz.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if row.Creator != actor(a) || !bytes.Equal(row.Hash, c.RequestDigest[:]) {
		return false, errorx.InvalidField("request_id", "请求键与原主体或内容不符")
	}
	return true, s.open(a.Tenant, "rule_sink_request", "response", sealed{ID: row.ID, Cipher: row.Cipher}, result)
}

func (s *Store) remember(tx *gorm.DB, a biz.Actor, c biz.Change, result biz.Mutation) error {
	if c.RequestID == "" {
		return nil
	}
	item, err := s.seal(a.Tenant, "rule_sink_request", "response", result)
	if err != nil {
		return err
	}
	now := s.now()
	return updated(tx.Exec(`INSERT INTO rule_sink_request
        (id,tenant_id,operation,request_id,request_digest,response_cipher,key_version,created_at,
            updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,operation,request_id) DO UPDATE SET
        id=EXCLUDED.id,request_digest=EXCLUDED.request_digest,response_cipher=EXCLUDED.response_cipher,
        key_version=EXCLUDED.key_version,created_at=EXCLUDED.created_at,updated_at=EXCLUDED.updated_at,
        created_by=EXCLUDED.created_by,updated_by=EXCLUDED.updated_by WHERE rule_sink_request.created_at<=?`,
		item.ID, a.Tenant, c.Operation, c.RequestID, c.RequestDigest[:], item.Cipher,
		item.Version, now, now, actor(a), actor(a),
		now.Add(-24*time.Hour)))
}

func (s *Store) apply(ctx context.Context,
	tx *gorm.DB, a biz.Actor, c biz.Change, p approval, out *biz.Mutation,
) error {
	if c.Operation == biz.Create {
		if err := s.Catalog.Ensure(ctx, a.Tenant); err != nil {
			return err
		}
	}
	if err := s.route(tx, a, c); err != nil {
		return err
	}
	before := &biz.Target{Owner: actor(a)}
	if c.Operation != biz.Create {
		var err error
		before, err = s.load(tx, a, c.TargetID, true)
		if err != nil {
			return err
		}
	}
	return s.mutate(ctx, tx, a, c, p, before, out)
}

func (s *Store) mutate(ctx context.Context, tx *gorm.DB, a biz.Actor, c biz.Change, p approval,
	before *biz.Target, out *biz.Mutation,
) error {
	if c.Operation == biz.Reconcile {
		d, err := s.reconcile(tx, a, c)
		if err != nil {
			return err
		}
		*out = biz.Mutation{Delivery: d}
		return s.writeAudit(ctx, tx, a, c, before, *out)
	}
	f, err := s.facts(ctx, tx, a, c)
	if err != nil {
		return err
	}
	if err := s.verify(tx, a, c, p, &f); err != nil {
		return err
	}
	after, err := c.Apply(*before, f, s.now())
	if err != nil {
		return err
	}
	after.Owner = before.Owner
	*out = biz.Mutation{Target: &after}
	if c.Operation == biz.Test {
		out.Test, err = s.queueProbe(tx, a, c, p)
	} else if after.Revision != before.Revision {
		err = s.persist(tx, a, c, before, &after)
	}
	if err != nil {
		return err
	}
	if p.Valid != nil && !p.Valid() {
		return biz.ErrUnavailable
	}
	return s.writeAudit(ctx, tx, a, c, before, *out)
}

func (s *Store) facts(ctx context.Context, tx *gorm.DB, a biz.Actor, c biz.Change) (biz.Facts, error) {
	f := biz.Facts{Route: s.Registry[a.Tenant]}
	if c.Operation == biz.Create {
		return f, nil
	}
	if c.Operation == biz.Publish || c.Operation == biz.Delete || c.Operation == "" {
		n, err := s.Catalog.References(ctx, a.Tenant, "SINK", c.TargetID, 0)
		if err != nil {
			return f, err
		}
		f.Bindings = n
	}
	var counts struct {
		Tests, Pending  int64
		CredentialState string
	}
	err := found(tx.Raw(`SELECT
        (SELECT count(*) FROM rule_sink_test WHERE tenant_id=? AND target_id=? AND state IN ('QUEUED','RUNNING'))
         AS tests,
        (SELECT count(*) FROM rule_sink_dispatch WHERE tenant_id=? AND target_id=? AND released_at IS NULL)
         AS pending,
        (SELECT state FROM rule_sink_credential WHERE tenant_id=? AND target_id=? AND target_revision=?
            AND credential_version=?) AS credential_state`,
		a.Tenant, c.TargetID, a.Tenant, c.TargetID, a.Tenant, c.TargetID, c.Revision, c.CredentialVersion).
		Scan(&counts))
	f.Tests, f.Pending, f.CredentialState = counts.Tests, counts.Pending, counts.CredentialState
	return f, err
}

func (s *Store) writeAudit(ctx context.Context,
	tx *gorm.DB, a biz.Actor, c biz.Change, before *biz.Target, out biz.Mutation,
) error {
	entry := audit.Entry{
		TenantID: a.Tenant, Entity: "sink", Action: c.Operation, ResourceType: "rule.iot/RuleSink",
		ResourceName: "ruleSinks/" + c.TargetID,
	}
	values := map[string]any{
		"previous_revision": before.Revision, "target_revision": c.Revision, "credential_version": c.CredentialVersion,
		"reason": c.Reason, "request_id": c.RequestID, "previous_state": before.State,
		"previous_credential": before.ActiveCredential,
	}
	if out.Target != nil {
		t := out.Target
		values["revision"], values["state"], values["send_epoch"] = t.Revision, t.State, t.SendEpoch
		values["active_revision"], values["draft_revision"] = t.ActiveRevision, t.DraftRevision
		values["active_credential"], values["latest_credential"] = t.ActiveCredential, t.LatestCredential
	}
	if out.Test != nil {
		values["test_id"] = out.Test.ID
	}
	if out.Delivery != nil {
		values["delivery_id"] = out.Delivery.ID
	}
	evidence, err := structpb.NewStruct(values)
	if err != nil {
		return biz.ErrCorrupt.WithCause(err)
	}
	entry.New = evidence
	return s.Audit.Record(ctx, tx, entry)
}

func allowedChange(external func(string) bool, tenant, operation string) bool {
	switch operation {
	case biz.Test, biz.Publish, biz.Activate, biz.Enable, biz.Reset:
		return biz.Allowed(external, tenant, biz.Send)
	default:
		return true
	}
}

func canManage(a biz.Actor) bool { return a.All && a.Tenant != "" && a.User != "" }
