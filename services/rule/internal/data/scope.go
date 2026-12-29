package data

import (
	"context"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

const (
	scopeLease = 5 * time.Second
	scopeBatch = 500
)

// Acquire 按租户对目录写者签发带栅栏的短租约。连接超时或失租后旧写者不能提交。
func (s *Store) Acquire(ctx context.Context, tenant, replica string, generation int64) (catalog.Mark, error) {
	var out catalog.Mark
	if replica == "" {
		return out, catalog.ErrDenied
	}
	err := s.InTx(ctx, tenant, func(ctx context.Context) error {
		m, err := s.Mark(ctx, tenant, true)
		if err != nil {
			return err
		}
		if m.Generation != generation {
			return catalog.ErrConflict
		}
		now := s.now()
		if m.Owner != replica && now.Before(m.LeaseUntil) {
			out = m
			return nil
		}
		m.Owner, m.LeaseUntil, m.Fence = replica, now.Add(scopeLease), m.Fence+1
		out = m
		return changed(s.DB.Conn(ctx).Exec(`UPDATE rule_catalog
   SET lease_owner=?,lease_until=?,fence=?,updated_at=?,updated_by=? WHERE tenant_id=?`,
			m.Owner, m.LeaseUntil, m.Fence, now, system, tenant))
	})
	return out, err
}

// Snapshot 从一个可重复读视图装载目录及相关历史，避免查询间恰好切换导致索引与计划混代。
func (s *Store) Snapshot(ctx context.Context, tenant string) (catalog.Snapshot, error) {
	var out catalog.Snapshot
	err := s.DB.InTx(db.WithTenant(ctx, tenant), func(ctx context.Context) error {
		var err error
		out = catalog.Snapshot{}
		if out.Mark, err = s.Mark(ctx, tenant, false); err != nil {
			return err
		}
		q := catalog.Query{Actor: catalog.Actor{TenantID: tenant, All: true}}
		if out.Releases, err = s.history(ctx, q, true); err != nil {
			return err
		}
		if out.Diagnostics, err = s.Diagnostics(ctx, q); err != nil {
			return err
		}
		if out.Segments, err = s.segments(ctx, tenant); err != nil {
			return err
		}
		return nil
	}, db.ReadOnly(), db.WithIsolation(db.RepeatableRead))
	return out, err
}

func (s *Store) segments(ctx context.Context, tenant string) ([]catalog.Segment, error) {
	var rows []struct {
		ScopeKind, ScopeID, SubjectID, SegmentID string
		ScopeSeq                                 int64
		FromAt, ToAt                             time.Time
		Content                                  []byte
	}
	result := s.DB.Conn(ctx).Raw(`SELECT scope_kind,scope_id,subject_id,segment_id,scope_seq,from_at,to_at,content
  FROM rule_scope WHERE tenant_id=? AND (to_at IS NULL OR to_at>? OR scope_kind='GAP')`,
		tenant, s.now().Add(-31*24*time.Hour)).Scan(&rows)
	if result.Error != nil {
		return nil, db.MapError(result.Error)
	}
	out := make([]catalog.Segment, len(rows))
	for i := range rows {
		row := &rows[i]
		out[i] = catalog.Segment{
			Key: catalog.Key{Kind: row.ScopeKind, Parent: row.ScopeID, ID: row.SubjectID}, ID: row.SegmentID,
			Seq: row.ScopeSeq, From: row.FromAt, Until: row.ToAt,
		}
		if err := decode(row.Content, &out[i].Data); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// UpdateScope 在目录锁下复核写者、范围水位和已授权的读取上界，允许迟到的投影整体向后平移。
func (s *Store) UpdateScope(ctx context.Context, m catalog.Mark, d catalog.Delta) error {
	return s.InTx(ctx, m.TenantID, func(ctx context.Context) error {
		current, err := s.Mark(ctx, m.TenantID, true)
		if err != nil {
			return err
		}
		now := s.now()
		if !scopeWritable(&current, &m, now) || d.Through < m.ScopeSeq || d.Gap && !m.Ready {
			return catalog.ErrConflict
		}
		if d.Gap || !current.Ready || len(d.Ends)+len(d.Adds) > 0 || current.ScopeSeq != d.Through {
			at := scopeBoundary(&current, now, d.At)
			closeAt := at
			if d.Gap {
				closeAt = current.ScopeCoveredBefore
			}
			if err := s.writeScope(ctx, m.TenantID, d, at, closeAt); err != nil {
				return err
			}
			current.LastCutover, current.ScopeCoveredBefore = at, at
			current.Generation++
		} else if len(d.Seeds) != 0 {
			return catalog.ErrConflict
		}

		// 多批写入也不能把租约延长。最后一次成功核对的时间取回源开始前的领租时刻。
		now = s.now()
		checked := current.LeaseUntil.Add(-scopeLease)
		if !now.Before(current.LeaseUntil) || now.Before(checked) {
			return catalog.ErrConflict
		}
		return changed(s.DB.Conn(ctx).Exec(`UPDATE rule_catalog SET scope_ready=TRUE,scope_seq=?,generation=?,
    last_cutover=?,scope_covered_before=?,checked_at=?,updated_at=?,updated_by=?
    WHERE tenant_id=? AND fence=? AND generation=? AND scope_seq=? AND lease_owner=? AND lease_until>?`,
			d.Through, current.Generation, current.LastCutover, current.ScopeCoveredBefore, checked, now, system,
			m.TenantID, m.Fence, m.Generation, m.ScopeSeq, m.Owner, now))
	})
}

func scopeWritable(current, m *catalog.Mark, now time.Time) bool {
	return m.Owner != "" && current.Owner == m.Owner && current.Fence == m.Fence &&
		current.Generation == m.Generation &&
		current.ScopeSeq == m.ScopeSeq && current.Ready == m.Ready && current.LeaseUntil.Equal(m.LeaseUntil) &&
		now.Before(current.LeaseUntil)
}

func scopeBoundary(current *catalog.Mark, now, proposed time.Time) time.Time {
	at := now.Add(100 * time.Millisecond)
	for _, floor := range []time.Time{
		proposed, current.CoveredBefore, current.ScopeCoveredBefore, current.LastCutover.Add(time.Millisecond),
	} {
		if floor.After(at) {
			at = floor
		}
	}
	return at.UTC().Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond)
}

// 单条 SQL 至多处理 500 个对象，限制参数数和临时切片。所有批次与取消、首报意图共用同一事务。
func (s *Store) writeScope(ctx context.Context, tenant string, d catalog.Delta, at, closeAt time.Time) error {
	w := scopeWriter{tx: s.DB.Conn(ctx), tenant: tenant, now: s.now(), at: at, closeAt: closeAt}
	// 即使租户在缺口两侧都是空目录，也必须单独保留这段不可证实的历史。
	if d.Gap && closeAt.Before(at) {
		if err := w.gap(d.Through); err != nil {
			return err
		}
	}
	for chunk := range slices.Chunk(d.Ends, scopeBatch) {
		if err := w.close(chunk); err != nil {
			return err
		}
	}
	for chunk := range slices.Chunk(d.Adds, scopeBatch) {
		if err := w.insert(chunk, d.At); err != nil {
			return err
		}
	}
	for chunk := range slices.Chunk(d.Seeds, scopeBatch) {
		if err := w.stage(chunk); err != nil {
			return err
		}
	}
	return nil
}

type scopeWriter struct {
	tx               *gorm.DB
	tenant           string
	at, now, closeAt time.Time
}

func (w scopeWriter) gap(seq int64) error {
	return changed(w.tx.Exec(`INSERT INTO rule_scope
   (id,tenant_id,scope_kind,scope_id,subject_id,segment_id,scope_seq,from_at,to_at,content,
    created_at,updated_at,created_by,updated_by) VALUES (?,?,'GAP',?,?,?,?,?,?,?,?,?,?,?)`,
		idgen.New(), w.tenant, w.tenant, w.tenant, idgen.New(), seq, w.closeAt, w.at,
		[]byte("{}"), w.now, w.now, system, system))
}

// close 按原段 ID 与对象键同时匹配，任何失配都使已关闭的其他批次一起回滚。
func (w scopeWriter) close(rows []catalog.Segment) error {
	args := make([]any, 0, 4+4*len(rows))
	args = append(args, w.closeAt, w.now, system)
	for i := range rows {
		v := &rows[i]
		args = append(args, v.Kind, v.Parent, v.Key.ID, v.ID)
	}
	args = append(args, w.tenant)
	const row = "(?::text,?::uuid,?::uuid,?::uuid)"
	q := w.tx.Exec(`UPDATE rule_scope AS s SET to_at=?,updated_at=?,updated_by=?
   FROM (VALUES `+scopeValues(row, len(rows))+`) AS old(kind,parent,subject,segment)
   WHERE s.tenant_id=? AND s.to_at IS NULL AND s.scope_kind=old.kind AND s.scope_id=old.parent
     AND s.subject_id=old.subject AND s.segment_id=old.segment`, args...)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	if q.RowsAffected != int64(len(rows)) {
		return catalog.ErrConflict
	}
	return nil
}

func (w scopeWriter) insert(rows []catalog.Segment, proposed time.Time) error {
	args := make([]any, 0, 14*len(rows))
	for i := range rows {
		v := &rows[i]
		var end *time.Time
		if !v.Until.IsZero() {
			end = &w.at
		}
		// 事务可能重试，禁止就地修改待写入的不可变快照。
		metadata := v.Data
		if metadata.Since.Equal(proposed) {
			metadata.Since = w.at
		}
		raw, err := encode(metadata)
		if err != nil {
			return err
		}
		args = append(args, idgen.New(), w.tenant, v.Kind, v.Parent, v.Key.ID, v.ID,
			v.Seq, w.at, end, raw, w.now, w.now, system, system)
	}
	const row = "(?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
	return db.MapError(w.tx.Exec(`INSERT INTO rule_scope
   (id,tenant_id,scope_kind,scope_id,subject_id,segment_id,scope_seq,from_at,to_at,content,
    created_at,updated_at,created_by,updated_by) VALUES `+scopeValues(row, len(rows)), args...).Error)
}

func (w scopeWriter) stage(rows []catalog.Seed) error {
	var activate any
	suffix := "DO UPDATE SET updated_at=excluded.updated_at WHERE rule_stage.completed_at IS NULL " +
		"AND rule_stage.activate_at IS NULL"
	if !w.at.IsZero() {
		suffix = "DO NOTHING"
		activate = w.at
	}
	args := make([]any, 0, 12*len(rows))
	for i := range rows {
		v := &rows[i]
		when := activate
		if v.Cancel && !w.closeAt.IsZero() {
			when = w.closeAt
		}
		args = append(args, v.ID, w.tenant, v.ReleaseID, v.BindingID, v.ObjectID, v.SegmentID,
			v.Cancel, when, w.now, w.now, system, system)
	}
	const row = "(?,?,?,?,?,?,?,?,?,?,?,?)"
	q := w.tx.Exec(`INSERT INTO rule_stage
  (id,tenant_id,release_id,binding_id,object_id,membership_segment_id,cancel_wait,activate_at,
   created_at,updated_at,created_by,updated_by) VALUES `+scopeValues(row, len(rows))+`
  ON CONFLICT (tenant_id,release_id,binding_id,object_id,membership_segment_id,cancel_wait)
  `+suffix, args...)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	if w.at.IsZero() && q.RowsAffected != int64(len(rows)) {
		return catalog.ErrConflict
	}
	return nil
}

// 仅重复固定占位符，所有业务数据均由驱动绑定。
func scopeValues(row string, n int) string { return strings.Repeat(row+",", n-1) + row }
