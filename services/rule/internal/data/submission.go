package data

import (
	"context"
	"crypto/sha256"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

func publishOwner(r catalog.Release) string {
	if r.Version.Spec.Draft.Managed.PolicyID != "" {
		return "system:alarm"
	}
	return "user:" + r.Creator
}

// Submit 只能在持有编辑修订的提交事务内调用。任意步骤失败时连同首步消息回滚。
func (s *Store) Submit(ctx context.Context, r catalog.Release, related ...catalog.Release) (catalog.Task, error) {
	batch := append([]catalog.Release{r}, related...)
	for i := range batch {
		if err := s.writeRelease(ctx, batch[i]); err != nil {
			return catalog.Task{}, err
		}
	}
	return s.enqueue(ctx, r)
}

func (s *Store) writeRelease(ctx context.Context, r catalog.Release) error {
	if err := s.checkDraft(ctx, r); err != nil {
		return err
	}
	owner := publishOwner(r)
	for _, write := range []func(context.Context, catalog.Release, string) error{
		s.insertVersion, s.insertGrant, s.insertRelease, s.publishItems, s.references,
	} {
		if err := write(ctx, r, owner); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) enqueue(ctx context.Context, r catalog.Release) (catalog.Task, error) {
	owner := publishOwner(r)
	params, err := encode(map[string]string{"release": r.ID})
	if err != nil {
		return catalog.Task{}, err
	}
	job := &lro.Task{
		ID: uuid.MustParse(r.TaskID), TenantID: uuid.MustParse(r.TenantID),
		Kind: "publish", Params: params, CreatedBy: owner,
	}
	tx := s.DB.Conn(ctx)
	if err := s.Jobs.Create(ctx, tx, job); err != nil {
		return catalog.Task{}, err
	}
	if err := changed(tx.Exec(`UPDATE rule_catalog SET generation=generation+1,updated_at=?,updated_by=?
 WHERE tenant_id=? AND generation=?`, s.now(), system, r.TenantID, r.Base)); err != nil {
		return catalog.Task{}, err
	}
	return catalog.Task{
		ID: r.TaskID, TenantID: r.TenantID, Kind: "publish", Creator: r.Creator,
		State: "QUEUED", RuleID: r.Version.RuleID, CreatedAt: job.CreatedAt,
		ReleaseID: r.ID, VersionID: r.Version.ID,
	}, nil
}

func (s *Store) checkDraft(ctx context.Context, r catalog.Release) error {
	m, err := s.Mark(ctx, r.TenantID, true)
	if err != nil {
		return err
	}
	if m.Generation != r.Base || len(r.Items) == 0 {
		return catalog.ErrConflict
	}
	tx := s.DB.Conn(ctx)
	var revision int64
	if err := found(tx.Raw(`SELECT revision FROM rule_definition WHERE tenant_id=? AND id=? AND deleted_at IS NULL
  FOR UPDATE`, r.TenantID, r.Version.RuleID).Scan(&revision)); err != nil {
		return err
	}
	if revision != r.DraftRevision {
		return catalog.ErrConflict
	}
	var rows []struct {
		ID       string
		Revision int64
	}
	q := tx.Raw(`SELECT id,revision FROM rule_binding WHERE tenant_id=? AND rule_id=?
    AND deleted_at IS NULL ORDER BY id FOR SHARE`, r.TenantID, r.Version.RuleID).Scan(&rows)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	edits := make(map[string]int64, len(rows))
	for _, row := range rows {
		edits[row.ID] = row.Revision
	}
	for itemIndex := range r.Items {
		item := &r.Items[itemIndex]
		current, ok := edits[item.Binding.ID]
		if !ok || current != item.Binding.Revision && r.Operation != "ENABLE" && r.Operation != "DISABLE" {
			return catalog.ErrConflict
		}
	}
	return nil
}

func (s *Store) insertVersion(ctx context.Context, r catalog.Release, owner string) error {
	v := r.Version
	raw, err := encode(v.Spec)
	if err != nil {
		return err
	}
	if sha256.Sum256(raw) != v.Digest {
		return catalog.ErrIncomplete
	}
	return changed(s.DB.Conn(ctx).Exec(`INSERT INTO rule_version
  (id,tenant_id,rule_id,version_no,digest,spec,created_at,updated_at,created_by,updated_by)
  VALUES(?,?,?,(SELECT COALESCE(MAX(version_no),0)+1 FROM rule_version WHERE tenant_id=? AND rule_id=?),
  ?,?,?,?,?,?)`,
		v.ID, r.TenantID, v.RuleID, r.TenantID, v.RuleID, v.Digest[:], raw, r.CreatedAt, r.UpdatedAt, owner, owner))
}

func (s *Store) insertGrant(ctx context.Context, r catalog.Release, owner string) error {
	g := r.Grant
	raw, err := encode(g)
	if err != nil {
		return err
	}
	return changed(s.DB.Conn(ctx).Exec(`INSERT INTO rule_grant
  (id,tenant_id,authorizer_id,tenant_epoch,principal_epoch,grant_epoch,org_tree_version,permissions,
  created_at,updated_at,created_by,updated_by) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
  ON CONFLICT (id) DO UPDATE SET updated_at=excluded.updated_at
   WHERE rule_grant.tenant_id=excluded.tenant_id AND rule_grant.permissions=excluded.permissions
   AND rule_grant.revoked_at IS NULL`, g.ID, r.TenantID, g.AuthorizerID, g.TenantEpoch, g.PrincipalEpoch,
		g.GrantEpoch, g.OrgTreeVersion, raw, r.CreatedAt, r.UpdatedAt, owner, owner))
}

func (s *Store) insertRelease(ctx context.Context, r catalog.Release, owner string) error {
	tx := s.DB.Conn(ctx)
	managed := r.Version.Spec.Draft.Managed
	if managed.PolicyID != "" {
		q := tx.Exec(`INSERT INTO rule_signal_head(id,tenant_id,policy_id,rule_id,binding_id,revision,
   active_revision,enabled,created_at,updated_at,created_by,updated_by)
   VALUES(?,?,?,?,?,?,0,FALSE,?,?,?,?) ON CONFLICT(tenant_id,policy_id) DO UPDATE SET
    revision=excluded.revision,updated_at=excluded.updated_at,updated_by=excluded.updated_by
   WHERE rule_signal_head.revision<excluded.revision AND rule_signal_head.binding_id=excluded.binding_id
    AND rule_signal_head.rule_id=excluded.rule_id`, idgen.New(), r.TenantID, managed.PolicyID, r.Version.RuleID,
			r.Items[0].Binding.ID, managed.Revision, r.CreatedAt, r.UpdatedAt, owner, owner)
		if err := changed(q); err != nil {
			return err
		}
	}
	control, err := encode(r.Control)
	if err != nil {
		return err
	}
	result := tx.Exec(
		`INSERT INTO rule_release
  (id,tenant_id,rule_id,version_id,task_id,grant_id,operation,base_generation,digest,reason,
  state,ready_count,failure_reason,policy_id,policy_revision,control,batch_index,request_hash,
  created_at,updated_at,created_by,updated_by)
  VALUES(?,?,?,?,?,?,?,?,?,?,'PREPARING',0,'',NULLIF(?,'')::uuid,NULLIF(?::bigint,0),?,?,?,?,?,?,?)`,
		r.ID,
		r.TenantID,
		r.Version.RuleID,
		r.Version.ID,
		r.TaskID,
		r.Grant.ID,
		r.Operation,
		r.Base,
		r.Digest[:],
		r.Reason,
		managed.PolicyID,
		managed.Revision,
		control,
		r.BatchIndex,
		r.RequestHash[:],
		r.CreatedAt,
		r.UpdatedAt,
		owner,
		owner,
	)
	if db.IsUniqueViolation(result.Error, "uk_rule_release_preparing") {
		return catalog.ErrConflict
	}
	return changed(result)
}

func (s *Store) publishItems(ctx context.Context, r catalog.Release, owner string) error {
	for itemIndex := range r.Items {
		item := &r.Items[itemIndex]
		revision, err := s.bindingRevision(ctx, r, item.Binding, owner)
		if err != nil {
			return err
		}
		raw, err := encode(item.Bands)
		if err != nil {
			return err
		}
		if err := changed(s.DB.Conn(ctx).Exec(`INSERT INTO rule_release_item
   (id,tenant_id,rule_id,binding_id,release_id,version_id,binding_revision_id,enabled,bands,
    created_at,updated_at,created_by,updated_by)
   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`, idgen.New(), r.TenantID, r.Version.RuleID, item.Binding.ID,
			r.ID, r.Version.ID, revision, item.Enabled, raw, r.CreatedAt, r.UpdatedAt,
			owner, owner)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) bindingRevision(
	ctx context.Context,
	r catalog.Release,
	b catalog.Binding,
	owner string,
) (string, error) {
	overrides := b.Selector.Overrides
	b.ActiveRevision, b.Enabled, b.Selector.Overrides = 0, false, nil
	raw, err := encode(b)
	if err != nil {
		return "", err
	}
	tx := s.DB.Conn(ctx)
	id := idgen.NewString()
	q := tx.Exec(`INSERT INTO rule_binding_revision
 (id,tenant_id,rule_id,binding_id,binding_revision,selector,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,binding_id,binding_revision) DO NOTHING`,
		id, r.TenantID, r.Version.RuleID, b.ID, b.Revision, raw, r.CreatedAt, r.UpdatedAt, owner, owner)
	if q.Error != nil {
		return "", db.MapError(q.Error)
	}
	if q.RowsAffected == 0 {
		res := tx.Raw(`SELECT id FROM rule_binding_revision WHERE tenant_id=? AND binding_id=?
    AND binding_revision=? AND selector=?`, r.TenantID, b.ID, b.Revision, raw).Scan(&id)
		return id, found(res)
	}
	for device, values := range overrides {
		params, err := encode(values)
		if err != nil {
			return "", err
		}
		err = changed(tx.Exec(`INSERT INTO rule_override
   (id,tenant_id,binding_revision_id,device_id,parameters,created_at,updated_at,created_by,updated_by)
   VALUES(?,?,?,?,?,?,?,?,?)`, idgen.New(), r.TenantID, id, device, params, r.CreatedAt, r.UpdatedAt, owner, owner))
		if err != nil {
			return "", err
		}
	}
	return id, nil
}

func (s *Store) references(ctx context.Context, r catalog.Release, owner string) error {
	for _, d := range r.Version.Spec.References {
		if err := changed(s.DB.Conn(ctx).Exec(`INSERT INTO rule_reference
  (id,tenant_id,rule_id,version_id,resource_kind,resource_id,resource_revision,
     created_at,updated_at,created_by,updated_by)
  VALUES(?,?,?,?,?,?,?,?,?,?,?)`, idgen.New(), r.TenantID, r.Version.RuleID, r.Version.ID,
			d.Kind, d.ID, d.Revision, r.CreatedAt, r.UpdatedAt, owner, owner)); err != nil {
			return err
		}
	}
	return nil
}
