package sink

import (
	"context"
	"math"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type targetRow struct {
	ID, DisplayName, State, Owner, Circuit                                                 string
	Revision, ActiveRevision, DraftRevision, SendEpoch, LatestCredential, ActiveCredential int64
	ApprovedRoute, ApprovedPolicy                                                          int64
	Created, Updated, Rotated                                                              time.Time
	PublishedID, CandidateID                                                               string
	PublishedCipher, PublishedDigest, CandidateCipher, CandidateDigest                     []byte
}

const targetColumns = `t.id,t.display_name,t.state,t.created_by AS owner,r.circuit,t.revision,t.active_revision,
    t.draft_revision,t.send_epoch,t.latest_credential,t.active_credential,t.created_at AS created,
    a.approved_route,a.approved_policy,
    t.updated_at AS updated,t.rotated_at AS rotated,
    p.id AS published_id,p.config_cipher AS published_cipher,p.config_digest AS published_digest,
    c.id AS candidate_id,c.config_cipher AS candidate_cipher,c.config_digest AS candidate_digest`

func targets(tx *gorm.DB, a biz.Actor) *gorm.DB {
	q := tx.Table("rule_sink AS t").Where("t.tenant_id=? AND t.deleted_at IS NULL", a.Tenant)
	if !a.All {
		q = q.Where("t.created_by=?", actor(a))
	}
	return q.Joins("JOIN rule_sink_runtime r ON r.tenant_id=t.tenant_id AND r.target_id=t.id").
		Joins(`LEFT JOIN rule_sink_credential a ON a.tenant_id=t.tenant_id AND a.target_id=t.id
            AND a.target_revision=t.active_revision AND a.credential_version=t.active_credential AND a.state='ACTIVE'`).
		Joins(`LEFT JOIN rule_sink_version p ON p.tenant_id=t.tenant_id AND p.target_id=t.id
            AND p.target_revision=t.active_revision`).
		Joins(`LEFT JOIN rule_sink_version c ON c.tenant_id=t.tenant_id AND c.target_id=t.id
            AND c.target_revision=t.draft_revision`)
}

func (s *Store) load(tx *gorm.DB, a biz.Actor, id string, lock bool) (*biz.Target, error) {
	q := targets(tx, a).Select(targetColumns).Where("t.id=?", id)
	if lock {
		q = q.Clauses(clause.Locking{Strength: clause.LockingStrengthUpdate, Table: clause.Table{Name: "t"}})
	}
	var r targetRow
	if err := found(q.Scan(&r)); err != nil {
		return nil, err
	}
	return r.decode(s, a.Tenant)
}

func (r *targetRow) decode(s *Store, tenant string) (*biz.Target, error) {
	t := &biz.Target{
		ID: r.ID, DisplayName: r.DisplayName, State: r.State, Owner: r.Owner, Circuit: r.Circuit,
		Revision: r.Revision, ActiveRevision: r.ActiveRevision, DraftRevision: r.DraftRevision, SendEpoch: r.SendEpoch,
		LatestCredential: r.LatestCredential, ActiveCredential: r.ActiveCredential,
		ApprovedRoute: r.ApprovedRoute, ApprovedPolicy: r.ApprovedPolicy,
		Created: r.Created.UTC(), Updated: r.Updated.UTC(), Rotated: r.Rotated.UTC(),
	}
	if t.ActiveRevision > 0 {
		v := sealed{ID: r.PublishedID, Cipher: r.PublishedCipher, Digest: r.PublishedDigest}
		if err := s.open(tenant, "rule_sink_version", "config", v, &t.Published); err != nil {
			return nil, err
		}
	}
	if t.DraftRevision > 0 {
		v := sealed{ID: r.CandidateID, Cipher: r.CandidateCipher, Digest: r.CandidateDigest}
		if err := s.open(tenant, "rule_sink_version", "config", v, &t.Candidate); err != nil {
			return nil, err
		}
	}
	if t.Visible() == nil {
		return nil, biz.ErrCorrupt
	}
	return t, nil
}

// Lookup 提供编译时目标输入集合和可完成性。发布前再次检查活动修订和已验收清单。
func (s *Store) Lookup(ctx context.Context, tenant, id string, revision int64) (ruleengine.Target, error) {
	if !biz.Allowed(s.External, tenant, biz.Send) {
		return ruleengine.Target{}, biz.ErrDenied
	}
	t, err := s.Get(ctx, biz.Actor{Tenant: tenant, All: true}, id)
	if err != nil {
		return ruleengine.Target{}, err
	}
	if t.State != biz.Active || t.ActiveRevision != revision ||
		!t.Approved(s.Registry[tenant]) || t.Circuit == biz.Blocked {
		return ruleengine.Target{}, biz.ErrState
	}
	if _, err = s.Registry[tenant].Match(t.Published, false); err != nil {
		return ruleengine.Target{}, err
	}
	fields := make(map[string]ruleengine.Field, len(t.Published.Projection))
	sources := make(map[string]string, len(t.Published.Projection))
	optional := make(map[string]bool)
	types := map[string]ruleengine.Type{
		"STRING": ruleengine.Text, "BYTES": ruleengine.Text, "INT64": ruleengine.Int,
		"DOUBLE": ruleengine.Double, "BOOL": ruleengine.Bool,
	}
	for _, p := range t.Published.Projection {
		sources[p.OutputName] = p.SourcePath
		if p.MissingPolicy == "DEFAULT" || p.MissingPolicy == "OMIT" {
			optional[p.OutputName] = true
		}
		fields[p.OutputName] = ruleengine.Field{Type: types[p.ScalarType], Unit: p.Unit}
	}
	return ruleengine.Target{
		Revision: revision, Inputs: fields, Projection: sources, OptionalInputs: optional, CanComplete: true,
	}, nil
}

// Get 只允许按本租户与调用方可见性读取，不暴露已删除目标。
func (s *Store) Get(ctx context.Context, a biz.Actor, id string) (*biz.Target, error) {
	if _, ok := s.DB.Tx(ctx); !ok {
		if err := s.Prepare(ctx, a.Tenant); err != nil {
			return nil, err
		}
	}
	var t *biz.Target
	err := s.tx(ctx, a.Tenant, func(_ context.Context, tx *gorm.DB) error {
		var err error
		t, err = s.load(tx, a, id, false)
		return err
	})
	return t, err
}

// List 先应用行级可见性和白名单索引过滤，再计数与分页。
func (s *Store) List(ctx context.Context, a biz.Actor, q listing.Query) ([]biz.Target, int32, error) {
	if err := s.Prepare(ctx, a.Tenant); err != nil {
		return nil, 0, err
	}
	var total int64
	var rows []targetRow
	err := s.tx(ctx, a.Tenant, func(_ context.Context, tx *gorm.DB) error {
		query, err := db.ApplyFilter(targets(tx, a), q.Filter, map[string]db.FilterColumn{
			"state":       {Name: "t.state", Kind: db.ColText},
			"protocol":    {Name: "t.protocol", Kind: db.ColText},
			"create_time": {Name: "t.created_at", Kind: db.ColTime},
		})
		if err != nil {
			return err
		}
		if err := db.MapError(query.Session(&gorm.Session{}).Count(&total).Error); err != nil {
			return err
		}
		query = query.Select(targetColumns).Order("t.created_at DESC,t.id DESC")
		return db.MapError(db.ApplyPage(query, q.Page).Scan(&rows).Error)
	})
	if err != nil {
		return nil, 0, err
	}
	out := make([]biz.Target, 0, len(rows))
	for i := range rows {
		t, err := rows[i].decode(s, a.Tenant)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, *t)
	}
	if total < 0 || total > math.MaxInt32 {
		return nil, 0, biz.ErrCorrupt
	}
	return out, int32(total), nil
}

// Preview 固定本次发布影响，Apply 在同一租户事务再次计算。
func (s *Store) Preview(ctx context.Context, a biz.Actor, id string, revision int64) (biz.Diff, error) {
	if err := s.Prepare(ctx, a.Tenant); err != nil {
		return biz.Diff{}, err
	}
	var diff biz.Diff
	err := s.tx(ctx, a.Tenant, func(ctx context.Context, tx *gorm.DB) error {
		t, err := s.load(tx, a, id, true)
		if err != nil {
			return err
		}
		f, err := s.facts(ctx, tx, a, biz.Change{TargetID: id, Revision: revision})
		if err != nil {
			return err
		}
		diff, err = t.Preview(revision, f)
		return err
	})
	return diff, err
}
