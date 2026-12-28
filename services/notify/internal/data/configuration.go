package data

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Save 在调用方的幂等事务内保存修订，旧发布版本不受编辑影响。
func (s *Store) Save(ctx context.Context, t uuid.UUID, old, r *biz.Resource, all bool) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	if err := s.bump(ctx, tx, t); err != nil {
		return err
	}
	if err := s.register(tx, t); err != nil {
		return err
	}
	who := actor(ctx)
	if err := s.saveHead(tx, t, old, r, who); err != nil {
		return err
	}
	if err := transition(tx, t, old, r, all, who); err != nil {
		return err
	}
	if err := s.saveRevision(ctx, tx, t, r, who); err != nil {
		return err
	}
	if err := s.storeCredential(ctx, tx, t, old, r, who); err != nil {
		return err
	}
	if err := s.indexGrants(tx, t, r, who); err != nil {
		return err
	}
	if r.Kind == biz.Announcement {
		return s.writeAnnouncement(tx, t, r, who)
	}
	if r.Kind == biz.Route && r.State == biz.Published {
		return s.writeBindings(tx, t, r, who)
	}
	return nil
}

func (s *Store) saveHead(tx *gorm.DB, t uuid.UUID, old, r *biz.Resource, who string) error {
	if old == nil {
		var count int64
		limit := map[biz.Kind]int64{
			biz.Channel: 64, biz.Contact: 1000, biz.Template: 500, biz.Route: 200, biz.Announcement: 10000,
		}[r.Kind]
		if err := one(tx.Raw(`SELECT count(*) FROM notify_resource
 WHERE tenant_id=? AND kind=? AND deleted_at IS NULL`, t, r.Kind), &count); err != nil {
			return err
		}
		if count >= limit {
			return biz.ErrRate
		}
		return tx.Exec(`INSERT INTO notify_resource
 (id,tenant_id,kind,display_name,latest_version,revision,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?)`, r.ID, t, r.Kind, r.Definition.DisplayName, r.Version, r.Sequence,
			r.CreatedAt, r.UpdatedAt, who, who).Error
	}
	if old.Sequence+1 != r.Sequence || old.ID != r.ID || old.Kind != r.Kind {
		return biz.ErrConflict
	}
	var deleted *time.Time
	if r.State == biz.Retired {
		if err := s.retirable(tx, t, r.ID); err != nil {
			return err
		}
		deleted = &r.UpdatedAt
	}
	return changed(tx.Exec(`UPDATE notify_resource SET
 display_name=CASE WHEN latest_version<=? THEN ? ELSE display_name END,
 latest_version=greatest(latest_version,?),revision=?,updated_at=?,updated_by=?,deleted_at=?
 WHERE tenant_id=? AND id=? AND revision=? AND deleted_at IS NULL`,
		r.Version, r.Definition.DisplayName, r.Version, r.Sequence, r.UpdatedAt, who,
		deleted, t, r.ID, old.Sequence))
}

func (s *Store) retirable(tx *gorm.DB, t, id uuid.UUID) error {
	var busy bool
	err := one(tx.Raw(`SELECT EXISTS(
 SELECT 1 FROM notify_revision v WHERE v.tenant_id=? AND v.resource_id=? AND
 (v.state IN ('review','verifying','published') OR (v.state='disabled' AND v.disabled_at>?)
 OR EXISTS (SELECT 1 FROM notify_binding b JOIN notify_revision r ON r.id=b.route_revision_id
 AND r.tenant_id=b.tenant_id WHERE b.tenant_id=v.tenant_id AND r.state='published'
 AND (b.channel_revision_id=v.id OR b.template_revision_id=v.id)))
 UNION ALL SELECT 1 FROM notify_selector s JOIN notify_binding b ON b.tenant_id=s.tenant_id AND b.id=s.binding_id
 JOIN notify_revision r ON r.id=b.route_revision_id AND r.tenant_id=s.tenant_id
 WHERE s.tenant_id=? AND s.kind='contact' AND s.target_id=? AND r.state='published')`,
		t, id, s.now().Add(-retention), t, id), &busy)
	if err != nil {
		return err
	}
	if busy {
		return biz.ErrDisabled
	}
	return nil
}

func transition(tx *gorm.DB, t uuid.UUID, old, r *biz.Resource, all bool, who string) error {
	if old == nil {
		return nil
	}
	if old.RevisionID != r.RevisionID {
		if err := tx.
			Exec(`UPDATE notify_revision SET state='retired',definition_cipher=NULL,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND state IN ('draft','review','verifying')`,
				r.UpdatedAt, who, t, old.RevisionID).Error; err != nil {
			return err
		}
	}
	if all || r.Kind == biz.Contact && old.RevisionID != r.RevisionID {
		if err := tx.Exec(`UPDATE notify_revision SET state='disabled',disabled_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND resource_id=? AND state IN ('published','verifying')`,
			r.UpdatedAt, r.UpdatedAt, who, t, r.ID).Error; err != nil {
			return err
		}
	}
	if err := retireCredentials(tx, t, old, r, who); err != nil {
		return err
	}
	return limitVersions(tx, t, r)
}

func limitVersions(tx *gorm.DB, t uuid.UUID, r *biz.Resource) error {
	if r.State == biz.Published {
		var count int64
		err := one(tx.Raw(`SELECT count(*) FROM notify_revision
 WHERE tenant_id=? AND resource_id=? AND state='published'`, t, r.ID), &count)
		if err != nil {
			return err
		}
		if count >= 20 {
			return biz.ErrRate
		}
	}
	return nil
}

func (s *Store) saveRevision(ctx context.Context, tx *gorm.DB, t uuid.UUID, r *biz.Resource, who string) error {
	body := *r
	body.Definition.Endpoint = dispatch.Endpoint{}
	body.Approval.ReadCount = 0
	cipher, version, err := s.encrypt(ctx, aad(t, r.RevisionID, "notify_revision", "definition"), body)
	if err != nil {
		return err
	}
	var disabled *time.Time
	if r.State == biz.Disabled {
		disabled = &r.UpdatedAt
	}
	if r.State == biz.Retired {
		cipher = nil
	}
	return changed(tx.Exec(`INSERT INTO notify_revision
 (id,tenant_id,resource_id,version,state,digest,channel_type,verification,category,last_editor_id,
 submitted_by,approved_by,approved_at,disabled_at,definition_cipher,key_version,
 created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
 ON CONFLICT (id) DO UPDATE SET state=EXCLUDED.state,digest=EXCLUDED.digest,
 submitted_by=EXCLUDED.submitted_by,approved_by=EXCLUDED.approved_by,approved_at=EXCLUDED.approved_at,
 disabled_at=COALESCE(notify_revision.disabled_at,EXCLUDED.disabled_at),
 definition_cipher=EXCLUDED.definition_cipher,key_version=EXCLUDED.key_version,
 updated_at=EXCLUDED.updated_at,updated_by=EXCLUDED.updated_by
 WHERE notify_revision.tenant_id=EXCLUDED.tenant_id AND notify_revision.resource_id=EXCLUDED.resource_id
 AND notify_revision.version=EXCLUDED.version AND
 (notify_revision.state NOT IN ('published','disabled','retired') OR EXCLUDED.state IN ('disabled','retired'))`,
		r.RevisionID, t, r.ID, r.Version, r.State, r.Digest, r.Definition.ChannelType,
		r.Definition.Verification,
		r.Definition.Category, r.Editor, nullable(r.Submitter), nullable(r.Approver), nullable(r.ApprovedAt),
		disabled, cipher, version, r.UpdatedAt, r.UpdatedAt, who, who))
}

func (s *Store) writeSecret(ctx context.Context, tx *gorm.DB, t uuid.UUID,
	r *biz.Resource, issuer uuid.UUID, who string,
) error {
	if r.Kind != biz.Channel || r.Definition.ChannelType == biz.Inbox {
		return nil
	}
	id := s.ids.New()
	cipher, version, err := s.encrypt(ctx, aad(t, id, "channel_secret", "credential"), r.Definition.Endpoint)
	if err != nil {
		return err
	}
	return tx.Exec(`INSERT INTO channel_secret
 (id,tenant_id,channel_revision_id,issuer_revision_id,account_hmac,credential_version,
 credential_cipher,key_version,valid_from,
 created_at,updated_at,created_by,updated_by) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		id, t, r.RevisionID, issuer, r.Approval.AccountHash, r.Approval.CredentialRevision,
		cipher, version, r.UpdatedAt,
		r.UpdatedAt, r.UpdatedAt, who, who).Error
}

func (s *Store) indexGrants(tx *gorm.DB, t uuid.UUID, r *biz.Resource, who string) error {
	if r.State == biz.Disabled || r.State == biz.Retired {
		return nil
	}
	if err := tx.Exec(`DELETE FROM notify_grant WHERE tenant_id=? AND owner_kind=? AND owner_id=?`,
		t, r.Kind, r.RevisionID).Error; err != nil {
		return err
	}
	grants := r.Grants
	if r.Approval.Query != nil {
		grants = append(slices.Clone(grants), *r.Approval.Query)
	}
	for i, g := range grants {
		purpose := fmt.Sprintf("approval_%d", i)
		if i == len(r.Grants) {
			purpose = "receipt_query"
		}
		err := tx.
			Exec(`INSERT INTO notify_grant(id,tenant_id,owner_kind,owner_id,authorizer_id,purpose,check_purpose,
 tenant_epoch,principal_epoch,grant_epoch,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
				s.ids.New(), t, r.Kind, r.RevisionID, g.UserID, purpose,
				g.Purpose, g.TenantEpoch,
				g.PrincipalEpoch, g.GrantEpoch, r.UpdatedAt, r.UpdatedAt, who, who).Error
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) writeBindings(tx *gorm.DB, t uuid.UUID, r *biz.Resource, who string) error {
	for i, b := range r.Definition.Bindings {
		id := s.ids.New()
		err := changed(tx.Exec(`INSERT INTO notify_binding(id,tenant_id,route_revision_id,ordinal,
 channel_revision_id,template_revision_id,merge_seconds,category,created_at,updated_at,created_by,updated_by)
 SELECT ?,?,?,?,c.id,p.id,?,?,?,?,?,? FROM notify_revision c
 JOIN notify_revision p ON p.tenant_id=c.tenant_id AND p.resource_id=? AND p.version=?
 WHERE c.tenant_id=? AND c.resource_id=? AND c.version=? AND c.state='published' AND p.state='published'`,
			id, t, r.RevisionID, i, r.Definition.MergeWindow/time.Second, r.Definition.Category,
			r.UpdatedAt, r.UpdatedAt, who, who, b.Template.ID, b.Template.Version, t,
			b.Channel.ID, b.Channel.Version))
		if err != nil {
			return err
		}
		for pos, v := range b.Selectors {
			target := v.ID
			if v.Kind == biz.Endpoint {
				target = b.Channel.ID
			}
			err = tx.Exec(`INSERT INTO notify_selector(id,tenant_id,binding_id,position,kind,target_id,
 contact_version,include_descendants,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`, s.ids.New(), t, id, pos, v.Kind, target, v.Version, v.Descendants,
				r.UpdatedAt, r.UpdatedAt, who, who).Error
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// 轮换只影响同一资源下仍发布且账户相同的版本，原配置摘要与查证授权保持不变。
// saveHead 已串行化该资源并确保候选没有被覆盖。每份凭据使用新的记录 ID 绑定 AAD。
func (s *Store) rotateCredentials(ctx context.Context, tx *gorm.DB, t uuid.UUID, r *biz.Resource, who string) error {
	var keys []struct{ ID, ChannelRevisionID uuid.UUID }
	err := tx.Raw(`SELECT c.id,c.channel_revision_id FROM channel_secret c JOIN notify_revision v
 ON v.tenant_id=c.tenant_id AND v.id=c.channel_revision_id
 WHERE c.tenant_id=? AND c.account_hmac=? AND c.retired_at IS NULL AND c.credential_version<?
 AND v.resource_id=? AND v.state='published' AND v.id<>? ORDER BY v.id FOR UPDATE OF c`,
		t, r.Approval.AccountHash, r.Approval.CredentialRevision, r.ID, r.RevisionID).Scan(&keys).Error
	if err != nil {
		return err
	}
	for _, key := range keys {
		err = changed(tx.Exec(`UPDATE channel_secret SET retired_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND retired_at IS NULL`, r.UpdatedAt, r.UpdatedAt, who, t, key.ID))
		if err != nil {
			return err
		}
		prior := *r
		prior.RevisionID = key.ChannelRevisionID
		if err := s.writeSecret(ctx, tx, t, &prior, r.RevisionID, who); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) storeCredential(ctx context.Context, tx *gorm.DB, t uuid.UUID, old, r *biz.Resource, who string) error {
	if old == nil || old.RevisionID != r.RevisionID {
		if err := s.writeSecret(ctx, tx, t, r, r.RevisionID, who); err != nil {
			return err
		}
	}
	if r.Kind == biz.Channel && r.State == biz.Published && r.Approval.Rotate {
		if err := s.rotateCredentials(ctx, tx, t, r, who); err != nil {
			return err
		}
	}

	return nil
}

func retireCredentials(tx *gorm.DB, t uuid.UUID, old, r *biz.Resource, who string) error {
	if r.Kind == biz.Channel && r.State == biz.Disabled {
		if err := tx.Exec(`UPDATE notify_revision SET state='disabled',disabled_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND resource_id=? AND state='published' AND id IN
 (SELECT channel_revision_id FROM channel_secret WHERE tenant_id=? AND issuer_revision_id=? AND retired_at IS NULL)`,
			r.UpdatedAt, r.UpdatedAt, who, t, r.ID, t, r.RevisionID).Error; err != nil {
			return err
		}
	}
	if r.Kind == biz.Channel && (old.RevisionID != r.RevisionID || r.State == biz.Disabled ||
		r.State == biz.Retired) {
		if err := tx.Exec(`UPDATE channel_secret SET retired_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND retired_at IS NULL AND channel_revision_id IN
 (SELECT id FROM notify_revision WHERE tenant_id=? AND resource_id=? AND (state IN ('retired','disabled')
 OR (id=? AND ?)))`, r.UpdatedAt, r.UpdatedAt, who, t, t, r.ID, r.RevisionID,
			r.State == biz.Disabled || r.State == biz.Retired).Error; err != nil {
			return err
		}
	}

	return nil
}
