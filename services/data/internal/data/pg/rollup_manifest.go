package pg

import (
	"context"
	"crypto/sha256"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

type manifestSummary struct {
	Pages, Through, Rows, Confirmed int64
	Failed, Pending                 bool
}

func summarize(tx *gorm.DB, w rollup.Window) (bool, error) {
	const q = `SELECT count(id) AS pages,coalesce(max(page_no),0) AS through,
  coalesce(sum(expected_rows),0) AS rows,coalesce(sum(confirmed_rows),0) AS confirmed,
  coalesce(bool_or(state IN ('failed','canceled')),false) AS failed,
  coalesce(bool_or(state<>'done'),false) AS pending
  FROM rollup_batch WHERE tenant_id=? AND window_id=? AND generation_id=? AND closed_at IS NULL`
	var v manifestSummary
	if err := tx.Raw(q, w.Plan.Grant.TenantID, w.ID, w.GenerationID).Scan(&v).Error; err != nil {
		return false, err
	}
	if v.Failed || v.Pages != w.PageCount || v.Through != w.PageCount || v.Rows != w.ExpectedRows ||
		!v.Pending && v.Confirmed != v.Rows || !w.Sealed {
		return false, rollup.ErrIntegrity
	}
	return !v.Pending, nil
}

func (c *Control) readManifest(ctx context.Context, w rollup.Window) (rollup.Roster, error) {
	const q = `SELECT page_no,device_ids,expected_rows FROM rollup_batch WHERE tenant_id=? AND window_id=?
  AND generation_id=? AND state='done' AND closed_at IS NULL AND page_no>? ORDER BY page_no LIMIT 250`
	tenant := w.Plan.Grant.TenantID
	var ids []uuid.UUID
	var after int64
	for after < w.PageCount {
		var rows []struct {
			PageNo, ExpectedRows int64
			DeviceIDs            []byte
		}
		err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
			return tx.Raw(q, tenant, w.ID, w.GenerationID, after).Scan(&rows).Error
		})
		if err != nil {
			return rollup.Roster{}, err
		}
		if len(rows) == 0 {
			return rollup.Roster{}, rollup.ErrIntegrity
		}
		for _, row := range rows {
			page, err := rollup.UnpackIDs(row.DeviceIDs)
			if err != nil || len(ids)+len(page) > 100000 || row.PageNo != after+1 ||
				int64(len(page)*len(w.Plan.Paths)) != row.ExpectedRows {
				return rollup.Roster{}, rollup.ErrIntegrity
			}
			ids = append(ids, page...)
			after = row.PageNo
		}
	}
	return rollup.NewRoster(ids, w.ExpectedRows, len(w.Plan.Paths))
}

// Manifest 所有页面确认后，按有界批次只读元数据。名册登记与无引用清理以策略锁协调。
func (c *Control) Manifest(ctx context.Context, w rollup.Window) (rollup.Roster, bool, error) {
	tenant := w.Plan.Grant.TenantID
	var ready bool
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		now := c.Clock.Now().UTC()
		if _, err := lockWindow(tx, w, now); err != nil {
			return err
		}
		var err error
		ready, err = summarize(tx, w)
		if err != nil || ready {
			return err
		}
		return tx.Exec(`UPDATE rollup_window SET lease_until=NULL,next_attempt_at=? WHERE tenant_id=? AND id=?`,
			now.Add(2*time.Second), tenant, w.ID).Error
	})
	if err != nil || !ready {
		return rollup.Roster{}, false, err
	}
	r, err := c.readManifest(ctx, w)
	if err != nil {
		return rollup.Roster{}, false, err
	}
	if err := c.saveManifest(ctx, w, r); err != nil {
		return rollup.Roster{}, false, err
	}
	return r, true, nil
}

func (c *Control) saveManifest(ctx context.Context, w rollup.Window, r rollup.Roster) error {
	tenant := w.Plan.Grant.TenantID
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		if _, err := lockWindow(tx, w, c.Clock.Now()); err != nil {
			return err
		}
		const q = `UPDATE rollup_window SET roster_digest=?,roster_size=?,roster_pages=?,
 confirmed_rows=expected_rows
   WHERE tenant_id=? AND id=? AND (roster_digest IS NULL OR roster_digest=?)`
		return aggregateCAS(tx.Exec(q, r.Digest[:], len(r.IDs), r.Pages(), tenant, w.ID, r.Digest[:]))
	})
	if err != nil {
		return err
	}
	for i := 0; i < r.Pages(); i += 32 {
		if err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
			if _, err := lockWindow(tx, w, c.Clock.Now()); err != nil {
				return err
			}
			return savePages(tx, w, r, i, min(r.Pages(), i+32), c.Clock.Now().UTC())
		}); err != nil {
			return err
		}
	}
	return nil
}

func savePages(tx *gorm.DB, w rollup.Window, r rollup.Roster, from, to int, now time.Time) error {
	const start = `INSERT INTO rollup_roster_page AS p (id,tenant_id,policy_id,roster_digest,page_no,
 first_device_id,
  last_device_id,body_size,page_digest,members,created_at,updated_at) VALUES `
	const finish = ` ON CONFLICT(tenant_id,policy_id,roster_digest,page_no) DO UPDATE SET
 updated_at=excluded.updated_at,unreferenced_at=NULL
  WHERE p.members=excluded.members AND p.first_device_id=excluded.first_device_id
  AND p.last_device_id=excluded.last_device_id AND p.body_size=excluded.body_size
  AND p.page_digest=excluded.page_digest`
	vals := make([]string, 0, to-from)
	args := make([]any, 0, 12*(to-from))
	for i := from; i < to; i++ {
		ids := r.IDs[i*1000 : min((i+1)*1000, len(r.IDs))]
		body := rollup.PackIDs(ids)
		digest := sha256.Sum256(body)
		vals = append(vals, "(?,?,?,?,?,?,?,?,?,?,?,?)")
		args = append(args, idgen.New(), w.Plan.Grant.TenantID, w.Plan.ID, r.Digest[:], i+1,
			ids[0], ids[len(ids)-1], len(body), digest[:], body, now, now)
	}
	result := tx.Exec(start+strings.Join(vals, ",")+finish, args...)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != int64(to-from) {
		return rollup.ErrIntegrity
	}
	return nil
}

func verifyPages(tx *gorm.DB, w rollup.Window, r rollup.Roster) error {
	const q = `SELECT page_no,first_device_id,last_device_id,body_size,page_digest FROM rollup_roster_page
  WHERE tenant_id=? AND policy_id=? AND roster_digest=? ORDER BY page_no LIMIT 101`
	var pages []struct {
		PageNo, BodySize            int
		FirstDeviceID, LastDeviceID uuid.UUID
		PageDigest                  []byte
	}
	if err := tx.Raw(q, w.Plan.Grant.TenantID, w.Plan.ID, r.Digest[:]).Scan(&pages).Error; err != nil {
		return err
	}
	if len(pages) != r.Pages() {
		return rollup.ErrIntegrity
	}
	for i, p := range pages {
		ids := r.IDs[i*1000 : min((i+1)*1000, len(r.IDs))]
		digest := sha256.Sum256(rollup.PackIDs(ids))
		if p.PageNo != i+1 || p.FirstDeviceID != ids[0] || p.LastDeviceID != ids[len(ids)-1] ||
			p.BodySize != 16*len(ids) || !slices.Equal(p.PageDigest, digest[:]) {
			return rollup.ErrIntegrity
		}
	}
	return nil
}

// Publish 最后复核来源、策略、当前目标、确认条数与名册，仅在 CAS 成功时推进一次窗口修订。
func (c *Control) Publish(ctx context.Context, w rollup.Window, r rollup.Roster, proofs []coverage.Snapshot) error {
	tenant := w.Plan.Grant.TenantID
	return c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		if err := c.validateProofs(ctx, tx, w, proofs); err != nil {
			return err
		}
		now := c.Clock.Now().UTC()
		if _, err := lockWindow(tx, w, now); err != nil {
			return err
		}
		ready, err := summarize(tx, w)
		if err != nil {
			return err
		}
		if !ready {
			return biz.ErrIngestPending
		}
		if err := verifyPages(tx, w, r); err != nil {
			return err
		}
		const q = `UPDATE rollup_window SET state='published',published_revision=published_revision+1,
   published_generation_id=generation_id,published_fire_at=computing_fire_at,
   published_repair_seq=computing_repair_seq,published_roster_digest=roster_digest,
   published_roster_size=roster_size,published_roster_pages=roster_pages,published_paths=paths,
   generation_id=NULL,roster_digest=NULL,lease_until=NULL,compute_time=?,updated_at=?,attempts=0,error_reason=''
   WHERE tenant_id=? AND id=? AND generation_id=? AND state='sealed' AND lease_until>?
   AND roster_digest=? AND roster_size=? AND roster_pages=? AND expected_rows=confirmed_rows
   AND target_fire_at=computing_fire_at AND repair_seq=computing_repair_seq
   AND (published_fire_at,published_repair_seq) IS DISTINCT FROM (target_fire_at,repair_seq)`
		if err := aggregateCAS(tx.Exec(q, now, now, tenant, w.ID, w.GenerationID, c.Clock.Now(), r.Digest[:],
			len(r.IDs), r.Pages())); err != nil {
			return err
		}
		if err := closeGeneration(tx, tenant, w.ID, w.GenerationID, now); err != nil {
			return err
		}
		return tx.Exec(`UPDATE rollup_policy SET last_publish_time=?,updated_at=?,updated_by='system:data',
 error_reason='',
   gap_count=(SELECT count(id) FROM rollup_window WHERE tenant_id=? AND policy_id=? AND state='gap')
   WHERE tenant_id=? AND id=?`, now, now, tenant, w.Plan.ID, tenant, w.Plan.ID).Error
	})
}

// CleanupObjects 只在代次关闭后删除暂存，失败由下轮和对象生命周期共同回收。
func (c *Control) CleanupObjects(ctx context.Context, tenant uuid.UUID, stage rollup.Staging) error {
	var items []struct{ ID, GenerationID, TenantID uuid.UUID }
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		const q = `SELECT id,generation_id,tenant_id FROM rollup_batch WHERE tenant_id=? AND closed_at IS NOT NULL
   AND cleaned_at IS NULL ORDER BY closed_at,id LIMIT 32`
		return tx.Raw(q, tenant).Scan(&items).Error
	})
	if err != nil || len(items) == 0 {
		return err
	}
	ids := make([]uuid.UUID, 0, len(items))
	for _, item := range items {
		if err = stage.Delete(ctx, rollup.Batch{
			ID: item.ID, TenantID: tenant,
			GenerationID: item.GenerationID,
		}); err != nil {
			break
		}
		ids = append(ids, item.ID)
	}
	if len(ids) > 0 {
		done := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
			return tx.Exec(`UPDATE rollup_batch SET cleaned_at=? WHERE tenant_id=? AND id IN ? AND closed_at IS
 NOT NULL`,
				c.Clock.Now(), tenant, ids).Error
		})
		if done != nil {
			return done
		}
	}
	return err
}
