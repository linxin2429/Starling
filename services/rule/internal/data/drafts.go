package data

import (
	"context"
	"crypto/sha256"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

type stamp struct {
	ID, TenantID, CreatedBy, UpdatedBy string
	Revision                           int64
	CreatedAt, UpdatedAt               time.Time
}

func (r stamp) domain() catalog.Stamp {
	return catalog.Stamp{
		ID: r.ID, TenantID: r.TenantID, Revision: r.Revision, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
		Creator: strings.TrimPrefix(r.CreatedBy, "user:"), Updater: strings.TrimPrefix(r.UpdatedBy, "user:"),
	}
}

func list(q *gorm.DB, f catalog.Query, cols map[string]db.FilterColumn) (*gorm.DB, error) {
	q = q.Where("d.tenant_id=?", f.TenantID)
	if f.ID != "" {
		q = q.Where("d.id=?", f.ID)
	}
	if f.RuleID != "" {
		q = q.Where("d.rule_id=?", f.RuleID)
	}
	if f.AfterID != "" {
		q = q.Where("d.id>?", f.AfterID)
	}
	cols["create_time"] = db.FilterColumn{Name: "d.created_at", Kind: db.ColTime}
	q, err := db.ApplyFilter(q, f.Conditions, cols)
	if err != nil {
		return nil, err
	}
	if f.Total != nil {
		if err := q.Session(&gorm.Session{}).Count(f.Total).Error; err != nil {
			return nil, db.MapError(err)
		}
	}
	if f.Ascending {
		q = q.Order("d.created_at ASC, d.id ASC")
	} else {
		q = q.Order("d.created_at DESC, d.id DESC")
	}
	if f.Limit > 0 {
		q = q.Limit(f.Limit)
	}
	return q.Offset(f.Skip), nil
}

const stampColumns = "d.id,d.tenant_id,d.created_by,d.updated_by,d.created_at,d.updated_at"

// Rules 在同一查询时刻投影生效发布，草稿永远不覆盖发布中的快照。
func (s *Store) Rules(ctx context.Context, f catalog.Query) ([]catalog.Rule, error) {
	type row struct {
		Stamp                                         stamp `gorm:"embedded"`
		DisplayName, Description, Kind, ActiveRelease string
		Draft                                         []byte
	}
	var rows []row
	err := s.InTx(ctx, f.TenantID, func(ctx context.Context) error {
		q := s.DB.Conn(ctx).Table("rule_definition d").Where("d.deleted_at IS NULL")
		q, err := list(q, f, map[string]db.FilterColumn{
			"name": {Name: "d.id", Kind: db.ColUUID}, "display_name": {
				Name: "d.display_name",
				Kind: db.ColText,
			},
			"kind": {Name: "d.kind", Kind: db.ColText, Values: map[string]string{
				"KIND_SCENE":     "SCENE",
				"KIND_FORWARD":   "FORWARD",
				"KIND_AGGREGATE": "AGGREGATE",
				"KIND_MANAGED":   "MANAGED",
			}},
		})
		if err != nil {
			return err
		}
		return db.MapError(q.Select(stampColumns+`,d.display_name,d.kind,d.description,d.revision,d.draft,
  (SELECT r.id FROM rule_release r WHERE r.tenant_id=d.tenant_id AND r.rule_id=d.id AND r.state='COMMITTED'
   AND r.effective_at<=? ORDER BY r.effective_at DESC LIMIT 1) AS active_release`, s.now()).Scan(&rows).Error)
	})
	if err != nil {
		return nil, err
	}
	out := make([]catalog.Rule, len(rows))
	for i := range rows {
		r := &rows[i]
		out[i] = catalog.Rule{
			Stamp: r.Stamp.domain(), DisplayName: r.DisplayName, Description: r.Description,
			Kind: r.Kind, ActiveRelease: r.ActiveRelease,
		}
		if err := decode(r.Draft, &out[i].Draft); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Bindings 读取可编辑选择器与此时刻生效的绑定修订，二者独立。
func (s *Store) Bindings(ctx context.Context, f catalog.Query) ([]catalog.Binding, error) {
	type row struct {
		Stamp               stamp `gorm:"embedded"`
		RuleID, DisplayName string
		Selector            []byte
		ActiveRevision      int64
		Enabled             bool
	}
	var rows []row
	err := s.InTx(ctx, f.TenantID, func(ctx context.Context) error {
		q := s.DB.Conn(ctx).Table("rule_binding d").Where("d.deleted_at IS NULL")
		now := s.now()
		q = q.Joins(`LEFT JOIN rule_release_item i ON i.tenant_id=d.tenant_id AND i.binding_id=d.id
  AND i.from_at<=? AND (i.to_at IS NULL OR i.to_at>?)
  LEFT JOIN rule_binding_revision b ON b.tenant_id=d.tenant_id AND b.id=i.binding_revision_id`, now, now)
		q, err := list(q, f, map[string]db.FilterColumn{
			"display_name": {
				Name: "d.display_name",
				Kind: db.ColText,
			},
			"enabled": {Name: "i.enabled", Kind: db.ColBool},
		})
		if err != nil {
			return err
		}
		return db.MapError(q.Select(stampColumns + `,d.display_name,d.rule_id,d.selector,d.revision,
   b.binding_revision AS active_revision,i.enabled`).Scan(&rows).Error)
	})
	if err != nil {
		return nil, err
	}
	out := make([]catalog.Binding, len(rows))
	for i := range rows {
		r := &rows[i]
		out[i] = catalog.Binding{
			Stamp: r.Stamp.domain(), DisplayName: r.DisplayName, RuleID: r.RuleID,
			Enabled: r.Enabled, ActiveRevision: r.ActiveRevision,
		}
		if err := decode(r.Selector, &out[i].Selector); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Store) allowRemove(ctx context.Context, tenant, id, kind string) error {
	n, err := s.References(ctx, tenant, kind, id, 0)
	if err != nil {
		return err
	}
	if n > 0 {
		return catalog.ErrUsed
	}
	column := "i.rule_id"
	if kind == "BINDING" {
		column = "i.binding_id"
	}
	var used bool
	result := s.DB.Conn(ctx).Raw(`SELECT EXISTS (
 SELECT 1 FROM rule_release_item i JOIN rule_release r ON r.tenant_id=i.tenant_id AND r.id=i.release_id
 WHERE i.tenant_id=? AND `+column+`=? AND (r.state='PREPARING' OR
   r.state='COMMITTED' AND i.enabled AND (i.to_at IS NULL OR i.to_at>?)))`, tenant, id, s.now()).Scan(&used)
	if result.Error != nil {
		return db.MapError(result.Error)
	}
	if used {
		return catalog.ErrUsed
	}
	return nil
}

// SaveRule 首次建立不可变类别，后续编辑以修订和未删除状态为条件。
func (s *Store) SaveRule(ctx context.Context, r catalog.Rule, remove bool, limit int64) error {
	tx, ok := s.DB.Tx(ctx)
	if !ok {
		return catalog.ErrConflict
	}
	raw, err := encode(r.Draft)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(raw)
	owner := "user:" + r.Updater
	if r.Revision == 1 && !remove {
		if r.Kind != "MANAGED" {
			if err := checkRuleLimit(tx, r.TenantID, r.CreatedAt, limit); err != nil {
				return err
			}
		}
		return changed(tx.Exec(`INSERT INTO rule_definition
   (id,tenant_id,display_name,kind,description,revision,draft,draft_hash,
     policy_id,created_at,updated_at,created_by,updated_by)
   VALUES(?,?,?,?,?,1,?,?,NULLIF(?,'')::uuid,?,?,?,?)`,
			r.ID, r.TenantID, r.DisplayName, r.Kind, r.Description, raw, digest[:],
			r.Draft.Managed.PolicyID,
			r.CreatedAt, r.UpdatedAt, owner, owner))
	}
	var deleted *time.Time
	if remove {
		if err := s.allowRemove(ctx, r.TenantID, r.ID, "RULE"); err != nil {
			return err
		}
		deleted = &r.UpdatedAt
	}
	return changed(tx.Exec(
		`UPDATE rule_definition
 SET display_name=?,description=?,revision=?,draft=?,draft_hash=?,deleted_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND revision=? AND kind=? AND deleted_at IS NULL`,
		r.DisplayName,
		r.Description,
		r.Revision,
		raw,
		digest[:],
		deleted,
		r.UpdatedAt,
		owner,
		r.TenantID,
		r.ID,
		r.Revision-1,
		r.Kind,
	))
}

// SaveBinding 对父资源作受锁的归属检查，并且只写编辑列。
func (s *Store) SaveBinding(ctx context.Context, b catalog.Binding, remove bool) error {
	tx := s.DB.Conn(ctx)
	var parent string
	if err := found(
		tx.Raw("SELECT id FROM rule_definition WHERE tenant_id=? AND id=? AND deleted_at IS NULL FOR UPDATE",
			b.TenantID, b.RuleID).Scan(&parent),
	); err != nil {
		return err
	}
	raw, err := encode(b.Selector)
	if err != nil {
		return err
	}
	owner := "user:" + b.Updater
	if b.Revision == 1 && !remove {
		return changed(tx.Exec(
			`INSERT INTO rule_binding
   (id,tenant_id,rule_id,display_name,revision,selector,created_at,updated_at,created_by,updated_by)
   SELECT ?,?,?,?,1,?,?,?,?,? WHERE (SELECT COUNT(*) FROM rule_binding
   WHERE tenant_id=? AND rule_id=? AND deleted_at IS NULL)<100`,
			b.ID,
			b.TenantID,
			b.RuleID,
			b.DisplayName,
			raw,
			b.CreatedAt,
			b.UpdatedAt,
			owner,
			owner,
			b.TenantID,
			b.RuleID,
		))
	}
	var deleted *time.Time
	if remove {
		if err := s.allowRemove(ctx, b.TenantID, b.ID, "BINDING"); err != nil {
			return err
		}
		deleted = &b.UpdatedAt
	}
	return changed(tx.Exec(`UPDATE rule_binding
  SET display_name=?,revision=?,selector=?,deleted_at=?,updated_at=?,updated_by=?
  WHERE tenant_id=? AND rule_id=? AND id=? AND revision=? AND deleted_at IS NULL`,
		b.DisplayName, b.Revision, raw, deleted, b.UpdatedAt, owner, b.TenantID, b.RuleID, b.ID, b.Revision-1))
}

// References 任务未定案、等待生效和仍启用的版本都占用引用。
func (s *Store) References(ctx context.Context, tenant, kind, id string, revision int64) (int64, error) {
	var n int64
	err := s.InTx(ctx, tenant, func(ctx context.Context) error {
		result := s.DB.Conn(ctx).Raw(`SELECT COUNT(DISTINCT d.version_id) FROM rule_reference d
   JOIN rule_release r ON r.tenant_id=d.tenant_id AND r.version_id=d.version_id
   JOIN rule_release_item i ON i.tenant_id=r.tenant_id AND i.release_id=r.id
   WHERE d.tenant_id=? AND d.resource_kind=? AND d.resource_id=?
    AND (?::bigint=0 OR d.resource_revision=?) AND (r.state='PREPARING' OR
      r.state='COMMITTED' AND i.enabled AND (i.to_at IS NULL OR i.to_at>?))`,
			tenant, kind, id, revision, revision, s.now()).Scan(&n)
		return db.MapError(result.Error)
	})
	return n, err
}
