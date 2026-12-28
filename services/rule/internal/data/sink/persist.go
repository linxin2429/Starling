package sink

import (
	"crypto/sha256"
	"time"

	"github.com/linxin2429/Starling/pkg/crypto"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func (s *Store) route(tx *gorm.DB, a biz.Actor, c biz.Change) error {
	r := s.Registry[a.Tenant]
	now, user := s.now(), actor(a)
	if c.Operation == biz.Create {
		err := tx.Exec(`INSERT INTO rule_sink_route
            (id,tenant_id,group_name,route_revision,slots,used_slots,probe_bucket,probe_count,
             created_at,updated_at,created_by,updated_by)
            VALUES (?,?,?,?,?,0,?,0,?,?,?,?) ON CONFLICT (tenant_id) DO NOTHING`,
			idgen.NewString(), a.Tenant, r.Group, r.Revision, r.Slots, now.Truncate(time.Minute),
			now, now, user, user).Error
		if err != nil {
			return db.MapError(err)
		}
		res := tx.Exec(`UPDATE rule_sink_route SET used_slots=used_slots+1,updated_at=?,updated_by=?
            WHERE tenant_id=? AND group_name=? AND route_revision=? AND slots=? AND used_slots<slots`,
			now, user, a.Tenant, r.Group, r.Revision, r.Slots)
		if res.Error == nil && res.RowsAffected == 0 {
			return biz.ErrQuota
		}
		return updated(res)
	}
	if c.Operation == biz.Delete {
		return updated(tx.Exec(`UPDATE rule_sink_route SET used_slots=used_slots-1,updated_at=?,updated_by=?
            WHERE tenant_id=? AND group_name=? AND route_revision=? AND used_slots>0`,
			now, user, a.Tenant, r.Group, r.Revision))
	}
	var id string
	return found(tx.Raw(`SELECT id FROM rule_sink_route WHERE tenant_id=? AND group_name=? AND route_revision=?
        AND slots=? FOR UPDATE`, a.Tenant, r.Group, r.Revision, r.Slots).Scan(&id))
}

func (s *Store) persist(tx *gorm.DB, a biz.Actor, c biz.Change, before, t *biz.Target) error {
	if t.DraftRevision != 0 && t.DraftRevision != before.DraftRevision {
		if err := s.saveVersion(tx, a, t); err != nil {
			return err
		}
	}
	if err := s.writeSecret(tx, a, c, t); err != nil {
		return err
	}
	if c.Operation == biz.Create {
		return s.create(tx, a, t)
	}
	var deleted *time.Time
	if t.State == biz.Deleted {
		deleted = &t.Updated
	}
	err := updated(tx.Exec(`UPDATE rule_sink SET display_name=?,protocol=?,state=?,revision=?,active_revision=?,
        draft_revision=?,send_epoch=?,active_credential=?,latest_credential=?,rotated_at=?,deleted_at=?,
        updated_at=?,updated_by=? WHERE tenant_id=? AND id=? AND revision=? AND deleted_at IS NULL`,
		t.DisplayName, t.Visible().Protocol, t.State, t.Revision, t.ActiveRevision, t.DraftRevision, t.SendEpoch,
		t.ActiveCredential, t.LatestCredential, optional(t.Rotated), deleted, t.Updated,
		actor(a), a.Tenant, t.ID, before.Revision))
	if err != nil {
		return err
	}
	return s.runtime(tx, a, c, before, t)
}

func (s *Store) create(tx *gorm.DB, a biz.Actor, t *biz.Target) error {
	user := actor(a)
	err := updated(tx.Exec(`INSERT INTO rule_sink
        (id,tenant_id,display_name,protocol,state,revision,active_revision,draft_revision,send_epoch,
         active_credential,latest_credential,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,0,?,?,0,0,?,?,?,?)`,
		t.ID, a.Tenant, t.DisplayName, t.Candidate.Protocol, t.State, t.Revision, t.DraftRevision, t.SendEpoch,
		t.Created, t.Updated, user, user))
	if err != nil {
		return err
	}
	group := s.Registry[a.Tenant].Group
	if err := createBudget(tx, a.Tenant, group, "TENANT", a.Tenant, t.Created); err != nil {
		return err
	}
	if err := createBudget(tx, a.Tenant, group, "TARGET", t.ID, t.Created); err != nil {
		return err
	}
	return updated(tx.Exec(`INSERT INTO rule_sink_runtime
        (id,tenant_id,group_name,target_id,target_revision,send_epoch,protocol,is_enabled,is_serial,max_inflight,
         rate_limit,sequence_no,last_ns,circuit,failures,trips,polled_at,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,0,?,'',false,false,1,1,0,0,?,0,0,?,?,?,?,?)`,
		idgen.NewString(), a.Tenant, group, t.ID, t.SendEpoch, t.Circuit, t.Created, t.Created, t.Updated, user, user))
}

func createBudget(tx *gorm.DB, tenant, group, kind, id string, now time.Time) error {
	return db.MapError(tx.Exec(`INSERT INTO rule_sink_budget
        (id,tenant_id,group_name,scope_kind,scope_id,pending_count,pending_bytes,publish_count,publish_bytes,
         is_paused,available_at,created_at,updated_at,created_by,updated_by)
         VALUES (?,?,?,?,?,0,0,0,0,false,?,?,?,?,?) ON CONFLICT (tenant_id,scope_kind,scope_id) DO NOTHING`,
		idgen.NewString(), tenant, group, kind, id, now.Add(-time.Second), now, now, system, system).Error)
}

func (s *Store) runtime(tx *gorm.DB, a biz.Actor, c biz.Change, before, t *biz.Target) error {
	patch := map[string]any{
		"send_epoch": t.SendEpoch, "is_enabled": t.State == biz.Active, "updated_at": t.Updated,
		"updated_by": actor(a),
	}
	if t.ActiveRevision != before.ActiveRevision {
		d := t.Published
		patch["target_revision"], patch["protocol"] = t.ActiveRevision, d.Protocol
		patch["is_serial"], patch["max_inflight"], patch["rate_limit"] = d.Serial, d.MaxInflight, d.RateLimit
	}
	if c.Operation == biz.Publish || t.Circuit != before.Circuit {
		patch["circuit"], patch["failures"], patch["trips"] = t.Circuit, 0, 0
		patch["probe_at"], patch["probe_until"], patch["probe_id"], patch["recovered_at"] = nil, nil, nil, nil
	}
	if c.Operation == biz.Reset {
		patch["probe_at"] = t.Updated
	}
	return updated(tx.Table("rule_sink_runtime").Where("tenant_id=? AND target_id=? AND group_name=? AND circuit=?",
		a.Tenant, t.ID, s.Registry[a.Tenant].Group, before.Circuit).
		Where("NOT ? OR serial_stop<>?", t.State == biz.Active, t.ActiveRevision).Updates(patch))
}

func (s *Store) saveVersion(tx *gorm.DB, a biz.Actor, t *biz.Target) error {
	item, err := s.seal(a.Tenant, "rule_sink_version", "config", t.Candidate)
	if err != nil {
		return err
	}
	return updated(tx.Exec(`INSERT INTO rule_sink_version
        (id,tenant_id,target_id,target_revision,config_cipher,key_version,config_digest,created_at,
            updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
		item.ID, a.Tenant, t.ID, t.DraftRevision, item.Cipher, item.Version, item.Digest,
		t.Updated, t.Updated, actor(a), actor(a)))
}

func (s *Store) writeSecret(tx *gorm.DB, a biz.Actor, c biz.Change, t *biz.Target) error {
	user, now := actor(a), t.Updated
	switch c.Operation {
	case biz.Stage:
		return s.stage(tx, a, c, t)
	case biz.Revoke:
		if err := interrupt(tx, a, c, now); err != nil {
			return err
		}
		return updated(tx.Exec(`UPDATE rule_sink_credential SET state='REVOKED',revoked_at=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND target_id=? AND target_revision=? AND credential_version=? AND revoked_at IS NULL`,
			now, now, user, a.Tenant, t.ID, c.Revision, c.CredentialVersion))
	case biz.Activate, biz.Publish, biz.Delete:
		if err := tx.Exec(`UPDATE rule_sink_credential SET state='DRAINING',updated_at=?,updated_by=?
            WHERE tenant_id=? AND target_id=? AND state='ACTIVE'`, now, user, a.Tenant, t.ID).Error; err != nil {
			return db.MapError(err)
		}
		if c.Operation == biz.Activate {
			return updated(tx.Exec(`UPDATE rule_sink_credential SET state='ACTIVE',approved_route=?,
                approved_policy=?,updated_at=?,updated_by=?
                WHERE tenant_id=? AND target_id=? AND target_revision=? AND credential_version=? AND state='STAGED'`,
				t.ApprovedRoute, t.ApprovedPolicy, now, user, a.Tenant, t.ID, c.Revision, c.CredentialVersion))
		}
	}
	return nil
}

func (s *Store) queueProbe(tx *gorm.DB, a biz.Actor, c biz.Change, p approval) (*biz.Probe, error) {
	now, user := s.now(), actor(a)
	r := s.Registry[a.Tenant]
	bucket := now.Truncate(time.Minute)
	res := tx.Exec(`UPDATE rule_sink_route SET probe_count=CASE WHEN probe_bucket=? THEN probe_count+1 ELSE 1 END,
        probe_bucket=?,updated_at=?,updated_by=? WHERE tenant_id=? AND group_name=? AND route_revision=?
        AND (probe_bucket<? OR (probe_bucket=? AND probe_count<10))`,
		bucket, bucket, now, user, a.Tenant, r.Group, r.Revision, bucket, bucket)
	if res.Error == nil && res.RowsAffected == 0 {
		return nil, biz.ErrQuota
	}
	if err := updated(res); err != nil {
		return nil, err
	}
	test := &biz.Probe{
		ID: idgen.NewString(), TargetID: c.TargetID, Revision: c.Revision, Credential: c.CredentialVersion,
		Policy: r.PolicyRevision, State: "QUEUED", Created: now, Updated: now,
	}
	err := updated(tx.Exec(`INSERT INTO rule_sink_test
        (id,tenant_id,group_name,target_id,target_revision,credential_version,policy_revision,route_revision,
         state,tenant_epoch,principal_epoch,grant_epoch,deadline,lease_generation,phases,reason,
         created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,0,'[]','',?,?,?,?)`,
		test.ID, a.Tenant, r.Group, c.TargetID, c.Revision, c.CredentialVersion,
		r.PolicyRevision, r.Revision, test.State,
		p.TenantEpoch, p.PrincipalEpoch, p.GrantEpoch, now.Add(30*time.Second), now, now, user, user))
	return test, err
}

// 管理变更已锁定租户路由。标签以租户及固定用途做域分离，禁止凭据引用跨目标或主机借用。
func (s *Store) stage(tx *gorm.DB, a biz.Actor, c biz.Change, t *biz.Target) error {
	d := t.Config(c.Revision)
	if d == nil || c.Credential == nil {
		return biz.ErrEndpoint
	}
	signing := crypto.HMACSHA256(c.Credential.SigningKey, []byte("rule-sink/signing-owner/"), []byte(a.Tenant))
	endpoint := sha256.Sum256([]byte(d.Protocol + "/" + d.Host))
	var reused bool
	err := found(tx.Raw(`SELECT EXISTS(SELECT 1 FROM rule_sink_credential
        WHERE tenant_id=? AND signing_tag=? AND (target_id<>? OR endpoint_tag<>? OR state='REVOKED'))`,
		a.Tenant, signing, t.ID, endpoint[:]).Scan(&reused))
	if err != nil {
		return err
	}
	if reused {
		return biz.ErrEndpoint
	}
	item, err := s.seal(a.Tenant, "rule_sink_credential", "secret", c.Credential)
	if err != nil {
		return err
	}
	return updated(tx.Exec(`INSERT INTO rule_sink_credential
        (id,tenant_id,target_id,target_revision,credential_version,state,signing_tag,endpoint_tag,
         secret_cipher,key_version,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,'STAGED',?,?,?,?,?,?,?,?)`,
		item.ID, a.Tenant, t.ID, c.Revision, t.LatestCredential, signing, endpoint[:],
		item.Cipher, item.Version, t.Updated, t.Updated, actor(a), actor(a)))
}
