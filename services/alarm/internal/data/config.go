package data

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

func configTable(k biz.ResourceKind) string {
	switch k {
	case biz.Policy:
		return "alarm_policy"
	case biz.Template:
		return "alarm_template"
	case biz.Silence:
		return "alarm_silence"
	case biz.OnCall:
		return "alarm_on_call_group"
	default:
		return ""
	}
}

func revisionTable(k biz.ResourceKind) string {
	switch k {
	case biz.Policy:
		return "alarm_policy_revision"
	case biz.Template:
		return "alarm_template_revision"
	case biz.OnCall:
		return "alarm_schedule"
	default:
		return ""
	}
}

const definitionSQL = `COALESCE(a.definition::text,convert_from((SELECT string_agg(p.body,''::bytea ORDER BY p.part_no)
	FROM alarm_definition_part p WHERE p.tenant_id=a.tenant_id AND p.owner_id=a.id),'UTF8'))`

const resourceCols = `a.id,a.tenant_id,a.revision,a.desired_revision,a.active_revision,a.status,a.diagnostic,
	coalesce(a.binding_id::text,''),coalesce(a.version_id::text,''),a.created_at,a.updated_at,
 a.effective_at,a.deleted,` +
	definitionSQL

func scanResource(k biz.ResourceKind) func(scanner) (biz.Resource, error) {
	return func(s scanner) (biz.Resource, error) {
		r := biz.Resource{Kind: k}
		var body []byte
		var effective sql.NullTime
		err := s.Scan(&r.ID, &r.TenantID, &r.Revision, &r.Desired, &r.Active, &r.Status, &r.Diagnostic,
			&r.BindingID, &r.VersionID, &r.CreatedAt, &r.UpdatedAt, &effective, &r.Deleted, &body)
		if errors.Is(err, sql.ErrNoRows) && k == biz.Policy {
			return biz.Resource{}, biz.ErrPolicyNotFound
		}
		if err != nil {
			return biz.Resource{}, missing(err)
		}
		r.EffectiveAt = effective.Time
		if err := decode(body, &r.Definition); err != nil {
			return biz.Resource{}, err
		}
		return r, nil
	}
}

// Resource 由固定映射选表，锁选项不接受外部 SQL。
func (r *Repository) Resource(ctx context.Context, k biz.ResourceKind, id string, mode biz.Lock) (biz.Resource, error) {
	table := configTable(k)
	if table == "" {
		return biz.Resource{}, biz.ErrInvalid
	}
	stmt := "SELECT " + resourceCols + " FROM " + table + " a WHERE a.tenant_id=? AND a.id=?" + lock(mode)
	return scanResource(k)(r.tx(ctx).Raw(stmt, tenantID(ctx), id).Row())
}

func resFilters() map[string]db.FilterColumn {
	return map[string]db.FilterColumn{
		"display_name": {Name: "a.display_name", Kind: db.ColText},
		"product_id":   {Name: "a.product_id", Kind: db.ColUUID},
		"policy_id":    {Name: "a.policy_id", Kind: db.ColUUID},
		"status":       {Name: "a.status", Kind: db.ColText},
		"sync_status":  {Name: "a.status", Kind: db.ColText},
		"create_time":  {Name: "a.created_at", Kind: db.ColTime},
		"update_time":  {Name: "a.updated_at", Kind: db.ColTime},
	}
}

func page[T any](base *gorm.DB, q listing.Query, cols map[string]db.FilterColumn, order, fields string,
	scan func(scanner) (T, error),
) (biz.Page[T], error) {
	var out biz.Page[T]
	tx, err := db.ApplyFilter(base, q.Filter, cols)
	if err != nil {
		return out, err
	}
	if err := tx.Session(&gorm.Session{}).Count(&out.Total).Error; err != nil {
		return out, err
	}
	tx, err = db.ApplyOrder(tx, q.OrderBy, cols, []listing.OrderField{{Field: order, Desc: true}}, "a.id")
	if err != nil {
		return out, err
	}
	out.Rows, err = collect(db.ApplyPage(tx, q.Page).Select(fields), scan)
	return out, err
}

// Resources 在计数与分页前同时过滤墓碑和无权查看的平台对象。
func (r *Repository) Resources(ctx context.Context, k biz.ResourceKind, q listing.Query, security bool,
) (biz.Page[biz.Resource], error) {
	table := configTable(k)
	if table == "" {
		return biz.Page[biz.Resource]{}, biz.ErrInvalid
	}
	base := r.tx(ctx).Table(table+" a").Where("a.tenant_id=? AND NOT a.deleted", tenantID(ctx))
	if !security {
		base = base.Where("NOT a.platform")
	}
	return page(base, q, resFilters(), "update_time", resourceCols, scanResource(k))
}

func (r *Repository) store(ctx context.Context, table, id, actor string, row map[string]any, create bool) error {
	now := r.now()
	return r.storeAt(ctx, table, id, actor, row, create, now, now)
}

// 对外资源的响应和幂等快照已经使用业务时钟，入库不得再次采样。
func (r *Repository) storeAt(ctx context.Context, table, id, actor string, row map[string]any,
	create bool, createdAt, updatedAt time.Time,
) error {
	if table == "" || updatedAt.IsZero() || (create && createdAt.IsZero()) {
		return biz.ErrInvalid
	}
	tx := r.tx(ctx).Table(table)
	row["updated_at"], row["updated_by"] = updatedAt, actor
	if create {
		row["id"], row["tenant_id"], row["created_at"], row["created_by"] = id, tenantID(ctx), createdAt, actor
		return tx.Create(row).Error
	}
	return changed(tx.Where("tenant_id=? AND id=?", tenantID(ctx), id).Updates(row))
}

func (r *Repository) part(ctx context.Context, owner, actor string, d biz.Definition, create bool) (any, error) {
	body, err := encode(d)
	if err != nil {
		return nil, err
	}
	if !create {
		if err := r.tx(ctx).Exec("DELETE FROM alarm_definition_part WHERE tenant_id=? AND owner_id=?",
			tenantID(ctx), owner).Error; err != nil {
			return nil, err
		}
	}
	if len(body) <= 64<<10 {
		return string(body), nil
	}
	if len(body) > 4<<20 {
		return nil, biz.ErrPolicy
	}
	var rows []map[string]any
	for chunk := range slices.Chunk(body, 64<<10) {
		row := r.fields(ctx, actor)
		row["owner_id"], row["part_no"], row["body"] = owner, len(rows), chunk
		rows = append(rows, row)
	}
	return nil, r.tx(ctx).Table("alarm_definition_part").Create(rows).Error
}

func (r *Repository) fields(ctx context.Context, actor string) map[string]any {
	at := r.now()
	return map[string]any{
		"id": r.id(), "tenant_id": tenantID(ctx), "created_at": at, "updated_at": at,
		"created_by": actor, "updated_by": actor,
	}
}

// SaveResource 保存控制版本与草稿。关联明细随原始草稿原子替换。
func (r *Repository) SaveResource(ctx context.Context, v biz.Resource, actor string, create bool) error {
	body, err := r.part(ctx, v.ID, actor, v.Definition, create)
	if err != nil {
		return err
	}
	policyID := v.Quiet.PolicyID
	if v.Inhibition != nil {
		policyID = v.Inhibition.ParentPolicyID
	}
	row := map[string]any{
		"display_name": v.DisplayName, "status": v.Status, "revision": v.Revision, "desired_revision": v.Desired,
		"active_revision": v.Active, "effective_at": stamp(v.EffectiveAt), "diagnostic": v.Diagnostic,
		"definition": body, "product_id": optional(v.Spec.ProductID), "policy_id": optional(policyID),
		"template_id": optional(v.TemplateID), "binding_id": optional(v.BindingID), "version_id": optional(v.VersionID),
		"platform": v.Spec.Kind == biz.Platform, "start_at": stamp(v.Quiet.Start),
		"end_at": stamp(v.Quiet.End), "deleted": v.Deleted,
	}
	if err := r.storeAt(ctx, configTable(v.Kind), v.ID, actor, row, create, v.CreatedAt, v.UpdatedAt); err != nil {
		return err
	}
	switch v.Kind {
	case biz.Policy:
		return r.overrides(ctx, v.ID, actor, v.Spec, create)
	case biz.Silence:
		return r.silenceTargets(ctx, v, actor)
	case biz.Template, biz.OnCall:
		return nil
	}
	return nil
}

func (r *Repository) overrides(ctx context.Context, id, actor string, spec biz.Spec, create bool) error {
	if !create {
		if err := r.tx(ctx).Exec("DELETE FROM alarm_override WHERE tenant_id=? AND revision_id=?",
			tenantID(ctx), id).Error; err != nil {
			return err
		}
	}
	rows := make([]map[string]any, 0, len(spec.Overrides))
	for _, o := range spec.Overrides {
		if o.Parameters == nil {
			return biz.ErrOverride
		}
		row := r.fields(ctx, actor)
		body, err := encode(*o.Parameters)
		if err != nil {
			return err
		}
		hash, err := biz.Digest(spec.Parameters.Overlay(*o.Parameters))
		if err != nil {
			return err
		}
		row["revision_id"], row["device_id"], row["parameters"], row["effective_digest"] = id,
			o.DeviceID, string(body), hash
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		return nil
	}
	return r.tx(ctx).Table("alarm_override").Create(rows).Error
}

func (r *Repository) silenceTargets(ctx context.Context, v biz.Resource, actor string) error {
	if err := r.tx(ctx).Exec("DELETE FROM alarm_silence_target WHERE tenant_id=? AND silence_id=?",
		tenantID(ctx), v.ID).Error; err != nil {
		return err
	}
	if v.Deleted || len(v.Quiet.DeviceIDs) == 0 {
		return nil
	}
	rows := make([]map[string]any, 0, len(v.Quiet.DeviceIDs))
	for _, id := range v.Quiet.DeviceIDs {
		row := r.fields(ctx, actor)
		row["silence_id"], row["device_id"] = v.ID, id
		rows = append(rows, row)
	}
	return r.tx(ctx).Table("alarm_silence_target").Create(rows).Error
}

const releaseCols = `a.id,a.tenant_id,a.resource_id,a.revision,a.previous_revision,a.status,a.spec_digest,a.request_id,
	a.grant_snapshot,coalesce(a.binding_id::text,''),coalesce(a.version_id::text,''),coalesce(a.release_id::text,''),
	a.effective_at,a.disabled,a.page_token,a.sealed,` + definitionSQL

func scanRelease(s scanner, k biz.ResourceKind) (biz.Release, error) {
	v := biz.Release{Kind: k}
	var grant, body []byte
	var at sql.NullTime
	err := s.Scan(&v.ID, &v.TenantID, &v.ResourceID, &v.Revision, &v.Previous,
		&v.Status, &v.Digest, &v.RequestID, &grant,
		&v.BindingID, &v.VersionID, &v.ReleaseID, &at, &v.Disable, &v.PageToken, &v.Sealed, &body)
	if err != nil {
		return biz.Release{}, missing(err)
	}
	v.EffectiveAt = at.Time
	if err := decode(grant, &v.Grant); err != nil {
		return biz.Release{}, err
	}
	if err := decode(body, &v.Definition); err != nil {
		return biz.Release{}, err
	}
	return v, nil
}

// Release 只读取显式修订，禁止回退至当前草稿。
func (r *Repository) Release(ctx context.Context, k biz.ResourceKind, id string, revision int64) (biz.Release, error) {
	table := revisionTable(k)
	if table == "" {
		return biz.Release{}, biz.ErrInvalid
	}
	stmt := "SELECT " + releaseCols + " FROM " + table + " a WHERE a.tenant_id=? AND a.resource_id=? AND a.revision=?"
	return scanRelease(r.tx(ctx).Raw(stmt, tenantID(ctx), id, revision).Row(), k)
}

// SaveRelease 只在首次写入时冻结定义和授权。后续只能更新同步事实。
func (r *Repository) SaveRelease(ctx context.Context, v biz.Release, actor string, create bool) error {
	fields := map[string]any{
		"binding_id": optional(v.BindingID), "version_id": optional(v.VersionID), "release_id": optional(v.ReleaseID),
		"effective_at": stamp(v.EffectiveAt), "page_token": v.PageToken, "sealed": v.Sealed, "status": v.Status,
	}
	if create {
		body, err := r.part(ctx, v.ID, actor, v.Definition, true)
		if err != nil {
			return err
		}
		grant, err := encode(v.Grant)
		if err != nil {
			return err
		}
		fields["resource_id"], fields["revision"], fields["previous_revision"] = v.ResourceID, v.Revision, v.Previous
		fields["spec_digest"], fields["request_id"], fields["grant_snapshot"] = v.Digest, v.RequestID, string(grant)
		fields["template_id"], fields["template_revision"] = optional(v.Definition.TemplateID),
			v.Definition.TemplateRevision
		fields["definition"], fields["disabled"] = body, v.Disable
		if v.Kind == biz.Policy {
			if err := r.overrides(ctx, v.ID, actor, v.Definition.Spec, true); err != nil {
				return err
			}
			if h := v.Definition.Inhibition; h != nil {
				if err := r.inhibitions(ctx, v, actor, *h); err != nil {
					return err
				}
			}
		}
	}
	return r.store(ctx, revisionTable(v.Kind), v.ID, actor, fields, create)
}

func (r *Repository) inhibitions(ctx context.Context, v biz.Release, actor string, h biz.Inhibition) error {
	rows := make([]map[string]any, 0, len(h.ChildDeviceIDs))
	for _, id := range h.ChildDeviceIDs {
		row := r.fields(ctx, actor)
		row["policy_id"], row["revision"], row["device_id"] = v.ResourceID, v.Revision, id
		row["parent_policy_id"], row["parent_device_id"] = h.ParentPolicyID, h.ParentDeviceID
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		return nil
	}
	return r.tx(ctx).Table("alarm_inhibition").Create(rows).Error
}

// AtSchedule 按历史计划时刻命中生效修订，删除后新调用不得追溯使用最后一班。
func (r *Repository) AtSchedule(ctx context.Context, id string, at time.Time) (biz.Release, error) {
	q := r.tx(ctx).Raw("SELECT "+releaseCols+` FROM alarm_schedule a
	JOIN alarm_on_call_group g ON g.tenant_id=a.tenant_id AND g.id=a.resource_id
	WHERE a.tenant_id=? AND a.resource_id=? AND a.effective_at<=? AND (NOT g.deleted OR g.updated_at>?)
	ORDER BY a.effective_at DESC,a.revision DESC LIMIT 1`, tenantID(ctx), id, at, at)
	return scanRelease(q.Row(), biz.OnCall)
}

// ActiveCount 只统计仍占用活动键的实例。
func (r *Repository) ActiveCount(ctx context.Context, id string) (int64, error) {
	var n int64
	err := r.tx(ctx).Raw(`SELECT count(1) FROM alarm_instance WHERE tenant_id=? AND policy_id=?
	AND state BETWEEN 1 AND 3`, tenantID(ctx), id).Row().Scan(&n)
	return n, err
}

// CheckReferences 只在本地锁下校验逻辑关联。跨服务数据不会在事务里查询。
func (r *Repository) CheckReferences(ctx context.Context, v biz.Resource) error {
	if v.Deleted {
		return r.inUse(ctx, v)
	}
	if v.TemplateID != "" {
		t, err := r.Resource(ctx, biz.Template, v.TemplateID, biz.Shared)
		if err != nil {
			return err
		}
		if t.Deleted || t.Active < v.TemplateRevision {
			return biz.ErrInUse
		}
	}
	if v.Inhibition != nil {
		parent, err := r.Resource(ctx, biz.Policy, v.Inhibition.ParentPolicyID, biz.Shared)
		if err != nil {
			return err
		}
		if parent.Stopped() || parent.Active == 0 || parent.Inhibition != nil {
			return biz.ErrInUse
		}
		return r.inUse(ctx, v)
	}
	return nil
}

func (r *Repository) inUse(ctx context.Context, v biz.Resource) error {
	var query string
	switch v.Kind {
	case biz.Template:
		query = `SELECT EXISTS (SELECT 1 FROM alarm_policy p WHERE p.tenant_id=? AND NOT p.deleted AND
		(p.template_id=? OR EXISTS (SELECT 1 FROM alarm_policy_revision x WHERE x.tenant_id=p.tenant_id
		AND x.resource_id=p.id AND x.revision IN (p.active_revision,p.desired_revision) AND x.template_id=?)))`
	case biz.Policy:
		query = `SELECT EXISTS (SELECT 1 FROM alarm_policy p WHERE p.tenant_id=? AND NOT p.deleted AND
		(p.policy_id=? OR EXISTS (SELECT 1 FROM alarm_inhibition x WHERE x.tenant_id=p.tenant_id
		AND x.policy_id=p.id AND x.revision IN (p.active_revision,p.desired_revision) AND x.parent_policy_id=?)))`
	default:
		return nil
	}
	var used bool
	if err := r.tx(ctx).Raw(query, tenantID(ctx), v.ID, v.ID).Row().Scan(&used); err != nil {
		return err
	}
	if used {
		return biz.ErrInUse
	}
	return nil
}
