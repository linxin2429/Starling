package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"slices"
	"strings"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/data/workflow"
)

// Head 查指定修订和当前头。修订为零时取最后一次已接受的请求，包括停用墓碑。
func (s *Store) Head(ctx context.Context, t, policy string, revision int64) (catalog.Release, error) {
	var out catalog.Release
	err := s.InTx(ctx, t, func(ctx context.Context) error {
		var row struct {
			ID                       string
			Revision, ActiveRevision int64
		}
		result := s.DB.Conn(ctx).Raw(`SELECT r.id,h.revision,h.active_revision
  FROM rule_signal_head h JOIN rule_release r ON r.tenant_id=h.tenant_id AND r.policy_id=h.policy_id
  WHERE h.tenant_id=? AND h.policy_id=? AND r.policy_revision=COALESCE(NULLIF(?::bigint,0),h.revision)`,
			t, policy, revision).Scan(&row)
		if err := found(result); err != nil {
			return err
		}
		rows, err := s.history(
			ctx,
			catalog.Query{Actor: catalog.Actor{TenantID: t, All: true}, ID: row.ID, Limit: 1},
			false,
		)
		if err != nil {
			return err
		}
		if len(rows) != 1 || len(rows[0].Items) != 1 {
			return catalog.ErrIncomplete
		}
		out = rows[0]
		out.ExpectedRevision, out.ActiveRevision = row.Revision, row.ActiveRevision
		return nil
	})
	return out, err
}

// Seal 先取得目录和策略头排他锁。检查、冻结与切换位于同一个可回滚事务内，
// 所有已取得共享锁的旧信号先提交。晚到或重试的事务必须重新检查活动修订。
func (s *Store) Seal(ctx context.Context, r catalog.Release, check catalog.SealCheck) error {
	t, m := r.TenantID, r.Version.Spec.Draft.Managed
	return s.InTx(ctx, t, func(ctx context.Context) error {
		tx := s.DB.Conn(ctx)
		var mark catalog.Mark
		if err := found(tx.Raw(markSQL+" FOR UPDATE", t).Scan(&mark)); err != nil {
			return err
		}
		if mark.Generation < r.Generation {
			return catalog.ErrConflict
		}
		var prev int64
		if err := found(tx.Raw(`SELECT active_revision FROM rule_signal_head
   WHERE tenant_id=? AND policy_id=? FOR UPDATE`, t, m.PolicyID).Scan(&prev)); err != nil {
			return err
		}
		current, err := s.Head(ctx, t, m.PolicyID, m.Revision)
		if err != nil || current.Sealed {
			return err
		}
		if current.State != "COMMITTED" || s.now().Before(current.EffectiveAt) {
			return catalog.ErrIncomplete
		}
		if prev > 0 {
			if err := s.handoff(ctx, prev, current, check); err != nil {
				return err
			}
		}
		return s.switchHead(ctx, current, prev)
	})
}

func (s *Store) handoff(ctx context.Context, prev int64, current catalog.Release, check catalog.SealCheck) error {
	t, m := current.TenantID, current.Version.Spec.Draft.Managed
	old, err := s.Head(ctx, t, m.PolicyID, prev)
	if err != nil {
		return err
	}
	if err := s.freezeCursors(ctx, old, current, check); err != nil {
		return err
	}
	return workflow.TransferReviews(ctx, s.DB.Conn(ctx), t, m.PolicyID, prev, m.Revision, current.Grant.ID, s.now())
}

func (s *Store) switchHead(ctx context.Context, current catalog.Release, prev int64) error {
	tx := s.DB.Conn(ctx)
	t, m := current.TenantID, current.Version.Spec.Draft.Managed
	active := m.Revision
	if !current.Items[0].Enabled {
		active = 0
	}
	now := s.now()
	if err := changed(tx.Exec(`UPDATE rule_signal_head SET active_revision=?,
     enabled=?,updated_at=?,updated_by=?
   WHERE tenant_id=? AND policy_id=? AND active_revision=?`,
		active, active > 0, now, system, t, m.PolicyID, prev)); err != nil {
		return err
	}
	if err := changed(tx.Exec(`UPDATE rule_release SET previous_revision=?,updated_at=?,updated_by=?
   WHERE tenant_id=? AND id=? AND previous_revision IS NULL`, prev, now, system, t, current.ID)); err != nil {
		return err
	}
	return s.bump(ctx, t)
}

type cursorRow struct {
	ID, ObjectType, ObjectID, StateEpoch, GrantID, MembershipSegmentID string
	SignalSeq                                                          int64
	TupleDigest, DedupValues                                           []byte
	Compatible                                                         bool
}

func (r cursorRow) domain() (catalog.Fence, error) {
	x := catalog.Fence{
		ID: r.ID, ObjectType: r.ObjectType, ObjectID: r.ObjectID, Epoch: r.StateEpoch, GrantID: r.GrantID,
		Segment: r.MembershipSegmentID, Sequence: r.SignalSeq, Compatible: r.Compatible,
	}
	sum := sha256.Sum256(r.DedupValues)
	if !bytes.Equal(r.TupleDigest, sum[:]) {
		return catalog.Fence{}, catalog.ErrIncomplete
	}
	if err := decode(r.DedupValues, &x.Values); err != nil {
		return catalog.Fence{}, err
	}
	return x, nil
}

func (s *Store) freezeCursors(ctx context.Context, old, current catalog.Release, check catalog.SealCheck) error {
	t, m := old.TenantID, old.Version.Spec.Draft.Managed
	var after string
	for {
		var rows []cursorRow
		res := s.DB.Conn(ctx).Raw(`SELECT id,object_type,object_id,state_epoch,signal_seq,
    grant_id,membership_segment_id,tuple_digest,dedup_values FROM rule_signal_cursor
    WHERE tenant_id=? AND policy_id=? AND policy_revision=?
     AND id>COALESCE(NULLIF(?,'')::uuid,'00000000-0000-0000-0000-000000000000'::uuid)
    ORDER BY id LIMIT 500`, t, m.PolicyID, m.Revision, after).Scan(&rows)
		if res.Error != nil {
			return db.MapError(res.Error)
		}
		if err := s.saveFences(ctx, old, current, rows, check); err != nil {
			return err
		}
		if len(rows) < 500 {
			break
		}
		after = rows[len(rows)-1].ID
	}
	// 固定元组的活动窗口即使还没有动作，也要保留上界零。已存在的游标优先。
	if len(old.Items) != 1 {
		return catalog.ErrIncomplete
	}
	return s.freezeActive(ctx, old, current, check)
}

func (s *Store) freezeActive(ctx context.Context, old, current catalog.Release, check catalog.SealCheck) error {
	dims := old.Version.Spec.Draft.Managed.Dimensions
	values := make([]string, len(dims))
	for i, d := range dims {
		if d.Constant == "" {
			return nil
		}
		values[i] = d.Constant
	}
	raw, err := encode(values)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(raw)
	var rows []cursorRow
	result := s.DB.Conn(ctx).Raw(`SELECT h.id,h.object_type,h.object_id,h.state_epoch
 FROM rule_state_head h JOIN rule_state s ON s.tenant_id=h.tenant_id AND s.id=h.state_id
 WHERE h.tenant_id=? AND h.binding_id=? AND (s.active OR s.possibly_active) ORDER BY h.id`,
		old.TenantID, old.Items[0].Binding.ID).Scan(&rows)
	if result.Error != nil {
		return db.MapError(result.Error)
	}
	for i := range rows {
		rows[i].GrantID = old.Grant.ID
		rows[i].TupleDigest = digest[:]
		rows[i].DedupValues = raw
	}
	for batch := range slices.Chunk(rows, 500) {
		if err := s.saveFences(ctx, old, current, batch, check); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) saveFences(
	ctx context.Context,
	old, current catalog.Release,
	rows []cursorRow,
	check catalog.SealCheck,
) error {
	if len(rows) == 0 {
		return nil
	}
	m, now := current.Version.Spec.Draft.Managed, s.now()
	args := make([]any, 0, len(rows)*17)
	for rIndex := range rows {
		r := &rows[rIndex]
		f, err := r.domain()
		if err != nil {
			return err
		}
		args = append(args, idgen.New(), current.TenantID, m.PolicyID, m.Revision, r.ObjectType, r.ObjectID,
			r.TupleDigest, r.DedupValues, check(old, f), r.StateEpoch, r.SignalSeq,
			r.MembershipSegmentID, r.GrantID,
			now, now, system, system)
	}
	const values = `(?,?,?,?,?,?,?,?,?,NULLIF(?,'')::uuid,?,NULLIF(?,'')::uuid,NULLIF(?,'')::uuid,?,?,?,?),`
	stmt := `INSERT INTO rule_signal_fence(id,tenant_id,policy_id,revision,object_type,object_id,
   tuple_digest,dedup_values,compatible,state_epoch,final_signal_seq,membership_segment_id,grant_id,
   created_at,updated_at,created_by,updated_by) VALUES ` +
		strings.TrimSuffix(strings.Repeat(values, len(rows)), ",") +
		" ON CONFLICT(tenant_id,policy_id,revision,object_type,object_id,tuple_digest) DO NOTHING"
	return db.MapError(s.DB.Conn(ctx).Exec(stmt, args...).Error)
}

// Fences 按清单本身的主键翻页，禁止在新代状态上反查或推测上界。
func (s *Store) Fences(ctx context.Context, q catalog.Query, revision int64) ([]catalog.Fence, error) {
	var rows []cursorRow
	err := s.InTx(ctx, q.TenantID, func(ctx context.Context) error {
		tx := s.DB.Conn(ctx).Table("rule_signal_fence").Where("tenant_id=? AND policy_id=? AND revision=?",
			q.TenantID, q.RuleID, revision)
		if q.AfterID != "" {
			tx = tx.Where("id>?", q.AfterID)
		}
		return db.MapError(tx.Select(`id,object_type,object_id,tuple_digest,dedup_values,state_epoch,
   final_signal_seq AS signal_seq,membership_segment_id,grant_id,compatible`).
			Order("id").Limit(q.Limit).Scan(&rows).Error)
	})
	if err != nil {
		return nil, err
	}
	out := make([]catalog.Fence, len(rows))
	for i := range rows {
		r := &rows[i]
		out[i], err = r.domain()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
