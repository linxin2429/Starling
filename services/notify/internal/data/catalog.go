package data

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"

	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

type configRow struct {
	ID, ResourceID       uuid.UUID
	Kind                 biz.Kind
	Version, Revision    int64
	State                biz.Phase
	DefinitionCipher     []byte
	CreatedAt, UpdatedAt time.Time
}

const configFields = `v.id,v.resource_id,v.version,v.state,v.definition_cipher,h.kind,h.revision,
 h.created_at,v.updated_at`

func configQuery(tx *gorm.DB, t uuid.UUID, k biz.Kind, version int64) *gorm.DB {
	q := tx.Table("notify_resource AS h").
		Joins("JOIN notify_revision AS v ON v.tenant_id=h.tenant_id AND v.resource_id=h.id").
		Where("h.tenant_id=? AND h.kind=?", t, k)
	if version > 0 {
		return q.Where("v.version=?", version)
	}
	return q.Where("v.version=h.latest_version")
}

func (s *Store) config(ctx context.Context, tx *gorm.DB, t uuid.UUID, row configRow,
	secret bool,
) (*biz.Resource, error) {
	if row.State == biz.Retired {
		return &biz.Resource{
			Reference: biz.Reference{ID: row.ResourceID, Version: row.Version}, Kind: row.Kind,
			RevisionID: row.ID, State: row.State,
			Sequence: row.Revision, CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
		}, nil
	}
	r, err := unpack[biz.Resource](ctx, s, t, "notify_revision", "definition",
		encrypted{row.ID, row.DefinitionCipher})
	if err != nil {
		return nil, err
	}
	if r.ID != row.ResourceID || r.Version != row.Version || r.RevisionID != row.ID || r.Kind != row.Kind {
		return nil, biz.ErrIntegrity
	}
	r.State, r.Sequence, r.UpdatedAt = row.State, row.Revision, row.UpdatedAt.UTC()
	switch {
	case r.Kind == biz.Announcement:
		if err := one(tx.
			Raw("SELECT count(*) FROM announcement_read WHERE tenant_id=? AND announcement_id=?", t, r.ID),
			&r.Approval.ReadCount); err != nil {
			return nil, err
		}
	case r.Kind == biz.Channel && r.Definition.ChannelType != biz.Inbox && r.State != biz.Disabled:
		if err := s.loadCredential(ctx, tx, t, r, secret); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (s *Store) loadCredential(ctx context.Context, tx *gorm.DB, t uuid.UUID, r *biz.Resource, secret bool) error {
	var key struct {
		ID                uuid.UUID
		Cipher            []byte
		CredentialVersion int64
	}
	q := tx.Table("channel_secret").
		Where("tenant_id=? AND channel_revision_id=? AND account_hmac=? AND retired_at IS NULL",
			t, r.RevisionID, r.Approval.AccountHash)
	fields := "id,credential_version"
	if secret {
		fields += ",credential_cipher AS cipher"
	}
	if err := one(q.Select(fields), &key); err != nil {
		return err
	}
	if key.CredentialVersion < r.Approval.CredentialRevision {
		return biz.ErrIntegrity
	}
	r.Approval.CredentialRevision = key.CredentialVersion
	if secret {
		return s.decrypt(ctx, aad(t, key.ID, "channel_secret", "credential"), key.Cipher,
			&r.Definition.Endpoint)
	}
	return nil
}

// Resource 只按头版本或指定修订读取，永不自动改用另一可用版本。
func (s *Store) Resource(ctx context.Context, t uuid.UUID, k biz.Kind, ref biz.Reference) (*biz.Resource, error) {
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (*biz.Resource, error) {
		var row configRow
		if err := one(configQuery(tx, t, k, ref.Version).Select(configFields).Where("h.id=?",
			ref.ID), &row); err != nil {
			return nil, err
		}
		return s.config(ctx, tx, t, row, true)
	})
}

func enumValues(prefix string, values ...string) map[string]string {
	m := make(map[string]string, 2*len(values))
	for _, v := range values {
		m[prefix+strings.ToUpper(v)] = v
		m[v] = v
	}
	return m
}

func configColumns(k biz.Kind) map[string]db.FilterColumn {
	cols := map[string]db.FilterColumn{
		"display_name": {Name: "h.display_name", Kind: db.ColText},
		"state": {
			Name: "v.state", Kind: db.ColText,
			Values: enumValues("PUBLICATION_STATE_", "draft", "review", "verifying", "published",
				"disabled"),
		},
		"create_time": {Name: "h.created_at", Kind: db.ColTime},
		"update_time": {Name: "v.updated_at", Kind: db.ColTime},
	}
	if k == biz.Channel {
		cols["channel_type"] = db.FilterColumn{
			Name: "v.channel_type", Kind: db.ColText,
			Values: enumValues("CHANNEL_TYPE_", "INBOX", "SMTP", "ALI_SMS", "TENCENT_SMS", "ALI_VOICE",
				"DINGTALK", "FEISHU", "WECOM", "WEBHOOK"),
		}
	}
	if k == biz.Template || k == biz.Route {
		cols["category"] = categoryColumn("v.category")
	}
	return cols
}

func categoryColumn(name string) db.FilterColumn {
	return db.FilterColumn{
		Name: name, Kind: db.ColText,
		Values: enumValues("CATEGORY_", biz.CategoryAlarm, biz.CategoryRule, biz.CategorySecurity),
	}
}

// Resources 在租户、状态和过滤白名单确定后才统计与分页。列表不读取渠道凭据。
func (s *Store) Resources(ctx context.Context, t uuid.UUID, k biz.Kind, p biz.Page) ([]*biz.Resource, int32, error) {
	var out []*biz.Resource
	var total int64
	err := s.Tx(ctx, t, func(ctx context.Context) error {
		tx := s.pool.Conn(ctx)
		q, err := filtered(configQuery(tx, t, k, 0).Where("h.deleted_at IS NULL"), p.Filter, configColumns(k))
		if err != nil {
			return err
		}
		if err := q.Session(&gorm.Session{}).Count(&total).Error; err != nil {
			return err
		}
		var rows []configRow
		err = q.Select(configFields).Order("h.created_at DESC,h.id DESC").Limit(p.Limit).
			Offset(p.Offset).Scan(&rows).Error
		if err != nil {
			return err
		}
		out, err = s.decodeConfigs(ctx, tx, t, rows)
		return err
	})
	if err != nil {
		return nil, 0, err
	}
	if total < 0 || total > math.MaxInt32 {
		return nil, 0, biz.ErrIntegrity
	}
	return out, int32(total), nil
}

func (s *Store) decodeConfigs(ctx context.Context, tx *gorm.DB, t uuid.UUID,
	rows []configRow,
) ([]*biz.Resource, error) {
	out := make([]*biz.Resource, 0, len(rows))
	for i := range rows {
		r, err := s.config(ctx, tx, t, rows[i], false)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// Current 按修订ID的稳定顺序锁定审批依赖。已发布版本允许头部存在后续草稿。
func (s *Store) Current(ctx context.Context, t uuid.UUID, deps []*biz.Resource) error {
	if len(deps) == 0 {
		return nil
	}
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	expected := make(map[uuid.UUID]*biz.Resource, len(deps))
	ids := make([]uuid.UUID, 0, len(deps))
	for _, r := range deps {
		if _, ok := expected[r.RevisionID]; !ok {
			ids = append(ids, r.RevisionID)
			expected[r.RevisionID] = r
		}
	}
	var rows []struct {
		ID                uuid.UUID
		State             biz.Phase
		Digest            []byte
		Revision          int64
		CredentialVersion int64
	}
	err = tx.Raw(`SELECT v.id,v.state,v.digest,h.revision,c.credential_version FROM notify_revision v
 LEFT JOIN channel_secret c ON c.tenant_id=v.tenant_id AND c.channel_revision_id=v.id AND c.retired_at IS NULL
 JOIN notify_resource h ON h.tenant_id=v.tenant_id AND h.id=v.resource_id
 WHERE v.tenant_id=? AND v.id IN ? AND h.deleted_at IS NULL ORDER BY v.id FOR SHARE OF v,h`, t, ids).Scan(&rows).Error
	if err != nil {
		return err
	}
	if len(rows) != len(expected) {
		return biz.ErrConflict
	}
	for _, row := range rows {
		e := expected[row.ID]
		if e.Kind == biz.Channel && e.Approval.External &&
			e.Approval.CredentialRevision != row.CredentialVersion {
			return biz.ErrConflict
		}
		if row.State != e.State || !bytes.Equal(e.Digest, row.Digest) || e.State != biz.Published &&
			e.Sequence != row.Revision {
			return biz.ErrConflict
		}
	}
	return nil
}

// VerificationChannel 在允许验证的发布版本中固定最近批准的一项。
func (s *Store) VerificationChannel(ctx context.Context, t uuid.UUID, field string) (*biz.Resource, error) {
	kinds := []string{"SMTP"}
	if field == "PHONE" {
		kinds = []string{"ALI_SMS", "TENCENT_SMS"}
	}
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (*biz.Resource, error) {
		var row configRow
		q := tx.Table("notify_resource AS h").Select(configFields).
			Joins("JOIN notify_revision AS v ON v.tenant_id=h.tenant_id AND v.resource_id=h.id").
			Where("h.tenant_id=? AND h.kind='channel' AND h.deleted_at IS NULL", t).
			Where("v.verification AND v.state='published' AND v.channel_type IN ?", kinds).
			Order("v.approved_at DESC,v.id DESC").Limit(1)
		if err := one(q, &row); err != nil {
			if errors.Is(err, biz.ErrNotFound) {
				return nil, biz.ErrUnverified
			}
			return nil, err
		}
		return s.config(ctx, tx, t, row, true)
	})
}

// ProbePassed 不接受过期、不同摘要、不同凭据或不同出站策略下的探测。
func (s *Store) ProbePassed(ctx context.Context, t uuid.UUID, r *biz.Resource,
	after time.Time, policy int64,
) (bool, error) {
	return read(ctx, s, t, func(_ context.Context, tx *gorm.DB) (bool, error) {
		var ok bool
		err := one(tx.Raw(`SELECT EXISTS(SELECT 1 FROM channel_test WHERE tenant_id=? AND channel_revision_id=?
 AND config_digest=? AND credential_version=? AND policy_version=? AND result='CONNECTED' AND created_at>?)`,
			t, r.RevisionID, r.Digest, r.Approval.CredentialRevision, policy, after), &ok)
		return ok, err
	})
}
