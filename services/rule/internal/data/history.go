package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

type versionRow struct {
	Stamp        stamp `gorm:"embedded"`
	RuleID       string
	Digest, Spec []byte
}

func (r versionRow) domain() (catalog.Version, error) {
	v := catalog.Version{Stamp: r.Stamp.domain(), RuleID: r.RuleID, Digest: sha256.Sum256(r.Spec)}
	if !bytes.Equal(v.Digest[:], r.Digest) {
		return catalog.Version{}, catalog.ErrIncomplete
	}
	if err := decode(r.Spec, &v.Spec); err != nil {
		return catalog.Version{}, err
	}
	return v, nil
}

// Versions 按父资源和租户读取快照，解码前核对完整性。
func (s *Store) Versions(ctx context.Context, f catalog.Query) ([]catalog.Version, error) {
	var rows []versionRow
	err := s.InTx(ctx, f.TenantID, func(ctx context.Context) error {
		q, err := list(s.DB.Conn(ctx).Table("rule_version d"), f, map[string]db.FilterColumn{
			"version_no": {Name: "d.version_no", Kind: db.ColInt},
		})
		if err != nil {
			return err
		}
		return db.MapError(
			q.Select(stampColumns + ",d.rule_id,d.digest,d.spec,d.version_no AS revision").Scan(&rows).Error,
		)
	})
	if err != nil {
		return nil, err
	}
	out := make([]catalog.Version, len(rows))
	for i := range rows {
		r := &rows[i]
		out[i], err = r.domain()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// History 以同一发布 ID 联结不可变版本、授权和绑定修订。
func (s *Store) History(ctx context.Context, q catalog.Query) ([]catalog.Release, error) {
	var out []catalog.Release
	err := s.InTx(ctx, q.TenantID, func(ctx context.Context) error {
		var err error
		out, err = s.history(ctx, q, false)
		return err
	})
	return out, err
}

type releaseRow struct {
	BatchIndex                                                                            int
	Stamp                                                                                 stamp `gorm:"embedded"`
	TaskID, Operation, Reason, State, FailureReason, VersionID, RuleID, GrantID           string
	BaseGeneration, Generation, PreviousRevision, ReadyCount, VersionNo, PendingWaitCount int64
	EffectiveAt                                                                           time.Time
	Sealed                                                                                bool
	Digest, RequestHash, Spec, SpecDigest, Permissions, Control                           []byte
}

func (r releaseRow) domain() (catalog.Release, error) {
	x := catalog.Release{
		BatchIndex: r.BatchIndex,
		Stamp:      r.Stamp.domain(), TaskID: r.TaskID, Operation: r.Operation, Reason: r.Reason,
		State: r.State, Failure: r.FailureReason, EffectiveAt: r.EffectiveAt, Generation: r.Generation,
		Base: r.BaseGeneration, Sealed: r.Sealed, ReadyCount: r.ReadyCount,
		PreviousRevision: r.PreviousRevision, PendingWaitCount: r.PendingWaitCount,
	}
	copy(x.Digest[:], r.Digest)
	copy(x.RequestHash[:], r.RequestHash)
	if err := decode(r.Control, &x.Control); err != nil {
		return catalog.Release{}, err
	}
	if err := decode(r.Permissions, &x.Grant); err != nil {
		return catalog.Release{}, err
	}
	if x.Grant.ID != r.GrantID {
		return catalog.Release{}, catalog.ErrIncomplete
	}
	row := versionRow{RuleID: r.RuleID, Spec: r.Spec, Digest: r.SpecDigest, Stamp: r.Stamp}
	row.Stamp.ID, row.Stamp.Revision = r.VersionID, r.VersionNo
	version, err := row.domain()
	if err != nil {
		return catalog.Release{}, err
	}
	x.Version = version
	return x, nil
}

// 状态筛选与返回值采用同一观察时刻，分页与总数均只包含当时符合条件的记录。
const visibleState = `(CASE
 WHEN d.state<>'COMMITTED' THEN d.state
 WHEN d.effective_at>cut.observed_at THEN 'SCHEDULED'
 WHEN EXISTS (SELECT 1 FROM rule_release_item j
 WHERE j.tenant_id=d.tenant_id AND j.release_id=d.id AND (j.to_at IS NULL OR j.to_at>cut.observed_at)) THEN 'ACTIVE'
 ELSE 'RETIRED' END)`

func (s *Store) history(ctx context.Context, f catalog.Query, working bool) ([]catalog.Release, error) {
	q := s.DB.Conn(ctx).Table("rule_release d").
		Joins("JOIN rule_version v ON v.tenant_id=d.tenant_id AND v.id=d.version_id").
		Joins("JOIN rule_grant g ON g.tenant_id=d.tenant_id AND g.id=d.grant_id")
	if f.VersionID != "" {
		q = q.Where("d.version_id=?", f.VersionID)
	}
	if working {
		// 活动父场景持有固定子版本时，保留该绑定的完整中间版本，以便逐段核对撤销。
		cutoff := s.now().Add(-31 * 24 * time.Hour)
		q = q.Where(`d.state='PREPARING' OR (d.state='COMMITTED' AND EXISTS (
   SELECT 1 FROM rule_release_item i WHERE i.tenant_id=d.tenant_id AND i.release_id=d.id
   AND (i.to_at IS NULL OR i.to_at>? OR EXISTS(
     SELECT 1 FROM rule_reference ref JOIN rule_release_item owner_item
       ON owner_item.tenant_id=ref.tenant_id AND owner_item.version_id=ref.version_id
     JOIN rule_release owner_release
       ON owner_release.tenant_id=owner_item.tenant_id AND owner_release.id=owner_item.release_id
     WHERE ref.tenant_id=i.tenant_id AND ref.resource_kind='BINDING' AND ref.resource_id=i.binding_id
       AND (owner_release.state='PREPARING' OR (owner_release.state='COMMITTED' AND owner_item.enabled
         AND (owner_item.to_at IS NULL OR owner_item.to_at>?)))
   ))))`, cutoff, cutoff)
	}
	progress := ""
	if !f.ObservedAt.IsZero() {
		q = q.Joins("CROSS JOIN (SELECT ?::timestamptz AS observed_at) cut", f.ObservedAt)
		progress = `,(SELECT count(1) FROM rule_stage st WHERE st.tenant_id=d.tenant_id AND st.release_id=d.id
	  AND st.completed_at IS NULL AND NOT st.cancel_wait) AS pending_wait_count`
	}
	q, err := list(q, f, map[string]db.FilterColumn{
		"state": {Name: visibleState, Kind: db.ColText, Values: map[string]string{
			"STATE_PREPARING": "PREPARING", "STATE_SCHEDULED": "SCHEDULED", "STATE_ACTIVE": "ACTIVE",
			"STATE_CANCELED": "CANCELED", "STATE_FAILED": "FAILED", "STATE_RETIRED": "RETIRED",
		}},
		"version_id": {Name: "d.version_id", Kind: db.ColUUID},
	})
	if err != nil {
		return nil, err
	}
	var rows []releaseRow
	result := q.Select(stampColumns + `,d.rule_id,d.task_id,d.operation,d.base_generation,d.generation,
  d.digest,d.reason,d.state,d.effective_at,d.ready_count,d.failure_reason,
     d.previous_revision, (d.previous_revision IS NOT NULL) AS sealed,
  d.request_hash,d.control,d.batch_index,d.grant_id,g.permissions,d.version_id,
  v.digest AS spec_digest,v.spec,v.version_no` + progress).Scan(&rows)
	if result.Error != nil {
		return nil, db.MapError(result.Error)
	}
	ids := make([]string, len(rows))
	out := make([]catalog.Release, len(rows))
	byID := make(map[string]*catalog.Release, len(rows))
	for i := range rows {
		row := &rows[i]
		out[i], err = row.domain()
		if err != nil {
			return nil, err
		}
		ids[i] = row.Stamp.ID
		byID[ids[i]] = &out[i]
	}
	if len(ids) > 0 {
		if err := s.items(ctx, f.TenantID, ids, byID); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Store) items(ctx context.Context, tenant string, ids []string, releases map[string]*catalog.Release) error {
	var rows []struct {
		ReleaseID, BindingRevisionID string
		Selector, Bands              []byte
		Enabled                      bool
		FromAt, ToAt                 time.Time
	}
	tx := s.DB.Conn(ctx)
	result := tx.Raw(`SELECT i.release_id,i.binding_revision_id,b.selector,i.enabled,i.bands,i.from_at,i.to_at
  FROM rule_release_item i JOIN rule_binding_revision b ON b.tenant_id=i.tenant_id AND b.id=i.binding_revision_id
  WHERE i.tenant_id=? AND i.release_id IN ? ORDER BY i.release_id,b.binding_id`, tenant, ids).Scan(&rows)
	if result.Error != nil {
		return db.MapError(result.Error)
	}
	revisions := make([]string, len(rows))
	for i := range rows {
		r := &rows[i]
		revisions[i] = r.BindingRevisionID
	}
	overrides, err := s.overrides(ctx, tenant, revisions)
	if err != nil {
		return err
	}
	for rIndex := range rows {
		r := &rows[rIndex]
		v := catalog.Item{Enabled: r.Enabled, From: r.FromAt, Until: r.ToAt}
		if err := decode(r.Selector, &v.Binding); err != nil {
			return err
		}
		if err := decode(r.Bands, &v.Bands); err != nil {
			return err
		}
		v.Binding.Selector.Overrides = overrides[r.BindingRevisionID]
		parent := releases[r.ReleaseID]
		parent.Items = append(parent.Items, v)
	}
	for _, r := range releases {
		if len(r.Items) == 0 {
			return catalog.ErrIncomplete
		}
	}
	return nil
}

func (s *Store) overrides(
	ctx context.Context,
	tenant string,
	ids []string,
) (map[string]map[string]map[string]ruleengine.Value, error) {
	var rows []struct {
		BindingRevisionID, DeviceID string
		Parameters                  []byte
	}
	result := s.DB.Conn(ctx).Raw(`SELECT binding_revision_id,device_id,parameters FROM rule_override
  WHERE tenant_id=? AND binding_revision_id IN ?`, tenant, ids).Scan(&rows)
	if result.Error != nil {
		return nil, db.MapError(result.Error)
	}
	out := make(map[string]map[string]map[string]ruleengine.Value)
	for _, r := range rows {
		id := r.BindingRevisionID
		if out[id] == nil {
			out[id] = make(map[string]map[string]ruleengine.Value)
		}
		var values map[string]ruleengine.Value
		if err := decode(r.Parameters, &values); err != nil {
			return nil, err
		}
		out[id][r.DeviceID] = values
	}
	return out, nil
}
