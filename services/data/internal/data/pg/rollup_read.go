package pg

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// 将同一策略、同一清单的所有窗口复用为一次授权交集，绝不按每台设备重复拉取成员正文。
type rosterSelection struct {
	digest      [32]byte
	pages, size int
	invalid     bool
	members     map[uuid.UUID]bool
}

type rosterHeader struct {
	RosterDigest, PageDigest    []byte
	FirstDeviceID, LastDeviceID uuid.UUID
	PageNo, BodySize            int
}

type pageKey struct {
	digest [32]byte
	no     int
}

type rosterBudget struct {
	selections     map[[32]byte]*rosterSelection
	wanted         map[pageKey]rosterHeader
	devices        []uuid.UUID
	total, queries int
}

func newBudget(ids []uuid.UUID) *rosterBudget {
	sorted := slices.Clone(ids)
	rollup.SortIDs(sorted)
	return &rosterBudget{
		selections: make(map[[32]byte]*rosterSelection),
		wanted:     make(map[pageKey]rosterHeader), devices: sorted,
	}
}

func (b *rosterBudget) addQuery() error {
	b.queries++
	if b.queries > 64 {
		return biz.ErrRosterBudgetExceeded
	}
	return nil
}

func (b *rosterBudget) add(f *rollup.Frame) {
	if f.GenerationID == uuid.Nil {
		return
	}
	if f.Size < 0 || f.Size > 100000 || f.Pages != (f.Size+999)/1000 || f.Revision < 1 || f.ComputeTime.IsZero() {
		f.Invalid = true
		return
	}
	if old := b.selections[f.Digest]; old != nil {
		old.invalid = old.invalid || old.pages != f.Pages || old.size != f.Size
		return
	}
	b.selections[f.Digest] = &rosterSelection{
		digest: f.Digest, pages: f.Pages, size: f.Size,
		members: make(map[uuid.UUID]bool), invalid: f.Pages == 0 && f.Digest != sha256.Sum256(nil),
	}
}

func (b *rosterBudget) considerPages(s *rosterSelection, pages []rosterHeader) error {
	if len(pages) != s.pages {
		s.invalid = true
		return nil
	}
	var prev uuid.UUID
	for i, row := range pages {
		size := min(1000, s.size-i*1000) * 16
		if row.PageNo != i+1 || row.BodySize != size || len(row.PageDigest) != 32 ||
			row.FirstDeviceID == uuid.Nil ||
			bytes.Compare(prev[:], row.FirstDeviceID[:]) >= 0 || bytes.Compare(row.FirstDeviceID[:],
			row.LastDeviceID[:]) > 0 {
			s.invalid = true
			return nil
		}
		prev = row.LastDeviceID
		pos, _ := slices.BinarySearchFunc(b.devices, row.FirstDeviceID, compareID)
		if pos >= len(b.devices) || compareID(b.devices[pos], row.LastDeviceID) > 0 {
			continue
		}
		b.wanted[pageKey{s.digest, row.PageNo}] = row
		b.total += row.BodySize
		if len(b.wanted) > 256 || b.total > 4<<20 {
			return biz.ErrRosterBudgetExceeded
		}
	}
	return nil
}

func compareID(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) }

func (c *Control) loadHeaders(ctx context.Context, tenant, policy uuid.UUID, b *rosterBudget,
	digests [][]byte,
) error {
	if err := b.addQuery(); err != nil {
		return err
	}
	const q = `SELECT roster_digest,page_no,first_device_id,last_device_id,body_size,page_digest
 FROM rollup_roster_page WHERE tenant_id=? AND policy_id=? AND roster_digest IN ?
 ORDER BY roster_digest,page_no LIMIT 1000`
	var rows []rosterHeader
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		return tx.Raw(q, tenant, policy,
			digests).Scan(&rows).Error
	})
	if err != nil {
		return err
	}
	if len(rows) == 1000 {
		return biz.ErrRosterBudgetExceeded
	}
	for _, digest := range digests {
		n := 0
		for n < len(rows) && bytes.Equal(rows[n].RosterDigest, digest) {
			n++
		}
		if err := b.considerPages(b.selections[[32]byte(digest)], rows[:n]); err != nil {
			return err
		}
		rows = rows[n:]
	}
	if len(rows) != 0 {
		return biz.ErrUnavailable
	}
	return nil
}

func (c *Control) headers(ctx context.Context, tenant, policy uuid.UUID, b *rosterBudget) error {
	var group [][]byte
	size := 0
	keys := slices.SortedFunc(maps.Keys(b.selections), func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) })
	for _, digest := range keys {
		p := b.selections[digest]
		if p.pages == 0 || p.invalid {
			continue
		}
		if size+p.pages > 999 {
			if err := c.loadHeaders(ctx, tenant, policy, b, group); err != nil {
				return err
			}
			size, group = 0, nil
		}
		group = append(group, digest[:])
		size += p.pages
	}
	if size == 0 {
		return nil
	}
	return c.loadHeaders(ctx, tenant, policy, b, group)
}

func (h rosterHeader) unpack(body []byte) ([]uuid.UUID, bool) {
	if len(body) != h.BodySize {
		return nil, false
	}
	digest := sha256.Sum256(body)
	if !bytes.Equal(h.PageDigest, digest[:]) {
		return nil, false
	}
	ids, err := rollup.UnpackIDs(body)
	valid := err == nil && len(ids) > 0 && ids[0] == h.FirstDeviceID && ids[len(ids)-1] == h.LastDeviceID
	return ids, valid
}

func (b *rosterBudget) verifyBody(key pageKey, body []byte) error {
	h, ok := b.wanted[key]
	if !ok {
		return biz.ErrUnavailable
	}
	delete(b.wanted, key)
	s := b.selections[key.digest]
	ids, valid := h.unpack(body)
	if !valid {
		s.invalid = true
		return nil
	}
	for _, device := range b.devices {
		if _, found := slices.BinarySearchFunc(ids, device, compareID); found {
			s.members[device] = true
		}
	}
	return nil
}

func (c *Control) members(ctx context.Context, tenant, policy uuid.UUID, b *rosterBudget) error {
	const q = `SELECT roster_digest,page_no,members FROM rollup_roster_page WHERE tenant_id=? AND policy_id=?
 AND (roster_digest,page_no) IN ? LIMIT 32`
	for keys := range slices.Chunk(slices.Collect(maps.Keys(b.wanted)), 32) {
		if err := b.addQuery(); err != nil {
			return err
		}
		pairs := make([][]any, len(keys))
		for i, key := range keys {
			pairs[i] = []any{key.digest[:], key.no}
		}
		var rows []struct {
			RosterDigest, Members []byte
			PageNo                int
		}
		err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
			return tx.Raw(q, tenant, policy,
				pairs).Scan(&rows).Error
		})
		if err != nil {
			return err
		}
		for _, row := range rows {
			if len(row.RosterDigest) != 32 {
				return biz.ErrUnavailable
			}
			if err := b.verifyBody(pageKey{[32]byte(row.RosterDigest), row.PageNo}, row.Members); err != nil {
				return err
			}
		}
	}
	for key := range b.wanted {
		b.selections[key.digest].invalid = true
	}
	return nil
}

type pointer struct {
	ID, PublishedGenerationID                 uuid.UUID
	WindowStart, ComputeTime                  time.Time
	State                                     string
	Stale                                     bool
	PublishedRevision                         int64
	PublishedRosterDigest, Paths              []byte
	PublishedRosterSize, PublishedRosterPages int
}

const pointerSQL = `SELECT w.id,w.window_start,w.state,w.published_generation_id,w.published_revision,
 w.compute_time,
 w.published_roster_digest,w.published_roster_size,w.published_roster_pages,coalesce(w.published_paths,w.paths)
 AS paths,
 (w.error_reason<>'' OR w.repair_seq>coalesce(w.published_repair_seq,0) OR EXISTS(
  SELECT 1 FROM coverage_gap g WHERE g.tenant_id=w.tenant_id AND g.state IN ('open','lost','repair')
  AND g.sources&1<>0 AND (g.product_id IS NULL OR g.product_id=w.product_id)
  AND (g.property_path IS NULL OR jsonb_exists(w.paths,g.property_path))
  AND g.range_start<w.window_start+CASE WHEN w.granularity='hour' THEN interval '1 hour' ELSE interval '24 hours' END
  AND g.range_end>w.window_start)) AS stale
 FROM rollup_window w WHERE w.tenant_id=? AND w.policy_id=? AND w.product_id=? AND w.granularity=?
 AND w.window_start>=? AND w.window_start<? ORDER BY w.window_start LIMIT 1000`

func (p pointer) frame(policy uuid.UUID) (rollup.Frame, error) {
	f := rollup.Frame{
		ID: p.ID, PolicyID: policy, GenerationID: p.PublishedGenerationID, Start: p.WindowStart.UTC(),
		ComputeTime: p.ComputeTime.UTC(), State: p.State, Revision: p.PublishedRevision, Stale: p.Stale,
		Size: p.PublishedRosterSize, Pages: p.PublishedRosterPages,
	}
	if err := json.Unmarshal(p.Paths, &f.Paths); err != nil {
		return f, err
	}
	if f.GenerationID != uuid.Nil {
		f.Invalid = len(p.PublishedRosterDigest) != 32
		copy(f.Digest[:], p.PublishedRosterDigest)
	} else if p.State == "published" || p.PublishedRevision > 0 {
		f.Invalid = true
	}
	return f, nil
}

func initialFrames(in rollup.Request, p policyRow) ([]rollup.Frame, error) {
	step := rollup.Step(in.Granularity)
	if step == 0 || in.End.Sub(in.Start)/step > 10000 || !in.Start.Before(in.End) {
		return nil, biz.ErrQueryPointsExceeded
	}
	var paths []string
	if p.ID != uuid.Nil {
		if err := json.Unmarshal(p.Paths, &paths); err != nil {
			return nil, err
		}
	}
	start := p.HourStart
	if in.Granularity == "day" {
		start = p.DayStart
	}
	out := make([]rollup.Frame, int(in.End.Sub(in.Start)/step))
	for i := range out {
		out[i].Start = in.Start.Add(time.Duration(i) * step).UTC()
		if p.State == rollup.Active && !start.IsZero() && !out[i].Start.Before(start) {
			out[i].State, out[i].Paths = "pending", paths
		}
	}
	return out, nil
}

func (c *Control) metadata(ctx context.Context, in rollup.Request, b *rosterBudget) (uuid.UUID, []rollup.Frame,
	error,
) {
	tenant := in.Actor.TenantID
	if err := b.addQuery(); err != nil {
		return uuid.Nil, nil, err
	}
	var p policyRow
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		const q = "SELECT id,state,paths,hour_start,day_start FROM rollup_policy WHERE tenant_id=? AND product_id=?"
		return tx.Raw(q,
			tenant, in.ProductID).Scan(&p).Error
	})
	if err != nil {
		return uuid.Nil, nil, err
	}
	frames, err := initialFrames(in, p)
	if err != nil || p.ID == uuid.Nil {
		return p.ID, frames, err
	}
	step := rollup.Step(in.Granularity)
	for page := range slices.Chunk(frames, 1000) {
		if err := b.addQuery(); err != nil {
			return uuid.Nil, nil, err
		}
		from, to := page[0].Start, page[len(page)-1].Start.Add(step)
		var rows []pointer
		if err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
			return tx.Raw(pointerSQL, tenant, p.ID, in.ProductID, in.Granularity, from, to).Scan(&rows).Error
		}); err != nil {
			return uuid.Nil, nil, err
		}
		for j := range rows {
			row := &rows[j]
			frame, err := row.frame(p.ID)
			if err != nil {
				return uuid.Nil, nil, err
			}
			i := int(frame.Start.Sub(from) / step)
			if i < 0 || i >= len(page) || !frame.Start.Equal(page[i].Start) || page[i].ID != uuid.Nil {
				return uuid.Nil, nil, biz.ErrUnavailable
			}
			page[i] = frame
		}
	}
	return p.ID, frames, nil
}

func pointerDigest(frames []rollup.Frame) ([32]byte, error) {
	h := sha256.New()
	if err := json.MarshalWrite(h, frames, json.Deterministic(true)); err != nil {
		return [32]byte{}, err
	}
	return [32]byte(h.Sum(nil)), nil
}

// Capture 每个策略摘要只查一次索引和成员页，超过总预算时整个请求失败。
func (c *Control) Capture(ctx context.Context, in rollup.Request) (rollup.CatalogSnapshot, error) {
	b := newBudget(in.Devices)
	policy, frames, err := c.metadata(ctx, in, b)
	if err != nil {
		return rollup.CatalogSnapshot{}, err
	}
	digest, err := pointerDigest(frames)
	if err != nil {
		return rollup.CatalogSnapshot{}, err
	}
	for i := range frames {
		b.add(&frames[i])
	}
	tenant := in.Actor.TenantID
	if err := c.headers(ctx, tenant, policy, b); err != nil {
		return rollup.CatalogSnapshot{}, err
	}
	if err := c.members(ctx, tenant, policy, b); err != nil {
		return rollup.CatalogSnapshot{}, err
	}
	if b.queries+1+(len(frames)+999)/1000 > 64 {
		return rollup.CatalogSnapshot{}, biz.ErrRosterBudgetExceeded
	}
	for i := range frames {
		f := &frames[i]
		if s := b.selections[f.Digest]; s != nil {
			frames[i].Invalid = f.Invalid || s.invalid
			frames[i].Members = s.members
		}
	}
	return rollup.CatalogSnapshot{Frames: frames, Statements: b.queries, Fingerprint: digest}, nil
}

// Verify 只复验控制面指针和修复状态，不再次物化成员。
func (c *Control) Verify(ctx context.Context, in rollup.Request, snap rollup.CatalogSnapshot) error {
	b := &rosterBudget{queries: snap.Statements}
	_, frames, err := c.metadata(ctx, in, b)
	if err != nil {
		return err
	}
	current, err := pointerDigest(frames)
	if err != nil {
		return err
	}
	if current != snap.Fingerprint {
		return biz.ErrUnavailable
	}
	return nil
}
