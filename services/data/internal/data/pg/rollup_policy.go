package pg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

const policyFields = `id,product_id,paths,enabled,state,revision,created_at,updated_at,hour_start,day_start,
 series_count,gap_count,last_publish_time,error_reason`

const planFields = policyFields + `,schedule_id,product_key,permission,count_token,device_count,hour_through,
 day_through`

type policyRow struct {
	ID, ProductID, ScheduleID                                                           uuid.UUID
	Paths, Permission                                                                   []byte
	Enabled                                                                             bool
	State, ProductKey, ErrorReason, CountToken                                          string
	Revision, SeriesCount, GapCount, DeviceCount                                        int64
	CreatedAt, UpdatedAt, HourStart, DayStart, HourThrough, DayThrough, LastPublishTime time.Time
}

func (r policyRow) plan() (rollup.Plan, error) {
	if r.ID == uuid.Nil {
		return rollup.Plan{}, biz.ErrRollupPolicyNotFound
	}
	p := rollup.Plan{
		Policy: rollup.Policy{
			ID: r.ID, ProductID: r.ProductID, Enabled: r.Enabled, State: r.State,
			Revision: r.Revision, SeriesCount: r.SeriesCount, GapCount: r.GapCount, ErrorReason: r.ErrorReason,
			CreatedAt: r.CreatedAt.UTC(), UpdatedAt: r.UpdatedAt.UTC(), HourStart: r.HourStart.UTC(),
			DayStart:        r.DayStart.UTC(),
			LastPublishTime: r.LastPublishTime.UTC(),
		}, ScheduleID: r.ScheduleID, ProductKey: r.ProductKey, CountToken: r.CountToken,
		DeviceCount: r.DeviceCount, HourThrough: r.HourThrough.UTC(), DayThrough: r.DayThrough.UTC(),
	}
	if err := json.Unmarshal(r.Paths, &p.Paths); err != nil {
		return rollup.Plan{}, err
	}
	if len(r.Permission) > 0 {
		if err := json.Unmarshal(r.Permission, &p.Grant); err != nil {
			return rollup.Plan{}, err
		}
	}
	return p, nil
}

func lockedPolicy(tx *gorm.DB, tenant, id uuid.UUID) (rollup.Plan, error) {
	var row policyRow
	const q = `SELECT ` + planFields + ` FROM rollup_policy WHERE tenant_id=? AND id=? FOR UPDATE`
	if err := tx.Raw(q, tenant, id).Scan(&row).Error; err != nil {
		return rollup.Plan{}, err
	}
	return row.plan()
}

// GetPolicy 只读策略元数据，隐藏授权和设备计数游标。
func (c *Control) GetPolicy(ctx context.Context, tenant, id uuid.UUID) (rollup.Policy, error) {
	var p rollup.Plan
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		var row policyRow
		const q = `SELECT ` + policyFields + ` FROM rollup_policy WHERE tenant_id=? AND id=?`
		if err := tx.Raw(q, tenant, id).Scan(&row).Error; err != nil {
			return err
		}
		var err error
		p, err = row.plan()
		return err
	})
	return p.Policy, err
}

func managementPage(tx *gorm.DB, q listing.Query, cols map[string]db.FilterColumn, total *int64) (*gorm.DB, error) {
	x, err := db.ApplyFilter(tx, q.Filter, cols)
	if err != nil {
		return nil, err
	}
	if err := x.Session(&gorm.Session{}).Count(total).Error; err != nil {
		return nil, err
	}
	if len(q.OrderBy) > 1 || len(q.OrderBy) == 1 && q.OrderBy[0].Field != "create_time" {
		return nil, errorx.InvalidField("order_by", "仅支持 create_time")
	}
	order := "created_at DESC,id DESC"
	if len(q.OrderBy) > 0 && !q.OrderBy[0].Desc {
		order = "created_at ASC,id ASC"
	}
	return db.ApplyPage(x.Order(order), q.Page), nil
}

// ListPolicies 在租户可见范围内计数、排序和分页。
func (c *Control) ListPolicies(ctx context.Context, tenant uuid.UUID, q listing.Query) ([]rollup.Policy, int64,
	error,
) {
	var out []rollup.Policy
	var total int64
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		cols := map[string]db.FilterColumn{
			"product": {Name: "product_id", Kind: db.ColUUID},
			"enabled": {Name: "enabled", Kind: db.ColBool},
		}
		page, err := managementPage(tx.Table("rollup_policy").Where("tenant_id=?", tenant), q, cols, &total)
		if err != nil {
			return err
		}
		var rows []policyRow
		if err := page.Select(policyFields).Scan(&rows).Error; err != nil {
			return err
		}
		for i := range rows {
			row := &rows[i]
			p, err := row.plan()
			if err != nil {
				return err
			}
			out = append(out, p.Policy)
		}
		return nil
	})
	return out, total, err
}

func policySummary(p rollup.Policy) *datav1.AnalyticsAuditSummary {
	digest := sha256.Sum256([]byte(p.ProductID.String() + "\x00" + strings.Join(p.Paths, "\x00")))
	return &datav1.AnalyticsAuditSummary{
		ResourceId: p.ID.String(), Revision: p.Revision, State: p.State,
		ScopeDigest: hex.EncodeToString(digest[:]), ItemCount: p.SeriesCount, Reason: p.ErrorReason,
	}
}

func (c *Control) auditPolicy(ctx context.Context, tx *gorm.DB, tenant uuid.UUID, old, p rollup.Policy) error {
	entry := audit.Entry{
		TenantID: tenant.String(), Entity: "rollup_policy", ResourceType: "data.iot/RollupPolicy",
		ResourceName: "rollupPolicies/" + p.ID.String(), Action: "created", New: policySummary(p),
	}
	if old.ID != uuid.Nil {
		entry.Old = policySummary(old)
		switch {
		case p.State == rollup.Suspended:
			a := audit.SystemActor("data")
			entry.Actor = &a
			entry.Action = "suspended"
		case !p.Enabled:
			entry.Action = "disabled"
		case old.Enabled:
			entry.Action = "reauthorized"
		default:
			entry.Action = "updated"
		}
	}
	return c.Audit.Record(ctx, tx, entry)
}

func (c *Control) reserve(tx *gorm.DB, tenant uuid.UUID, policies, series int64, by string,
	now time.Time,
) (int64, error) {
	const q = `UPDATE data_tenant_usage SET active_policies=active_policies+?,reserved_series=reserved_series+?,
 updated_at=?,updated_by=? WHERE tenant_id=?
 AND active_policies+? BETWEEN 0 AND greatest(?,active_policies)
 AND reserved_series+? BETWEEN 0 AND greatest(?,reserved_series)
 RETURNING active_policies`
	var count int64
	r := tx.Raw(q, policies, series, now, by, tenant, policies, c.MaxPolicies, series, c.MaxSeries).Scan(&count)
	if r.Error != nil {
		return 0, r.Error
	}
	if r.RowsAffected != 1 {
		return 0, biz.ErrQuotaExceeded
	}
	return count, nil
}

func ensureSchedule(tx *gorm.DB, tenant uuid.UUID, now time.Time) (uuid.UUID, error) {
	const q = `INSERT INTO rollup_schedule(id,tenant_id,state,minute,request_id,start_time,reconcile_at,
 next_attempt_at,created_at,updated_at)
 VALUES (?,?,'disabled',?,?,?,?,?,?,?) ON CONFLICT(tenant_id) DO NOTHING`
	if err := tx.Exec(q, idgen.New(), tenant, rollup.Minute(tenant), uuid.New(), now, now, now, now,
		now).Error; err != nil {
		return uuid.Nil, err
	}
	var id struct{ ID uuid.UUID }
	if err := tx.Raw("SELECT id FROM rollup_schedule WHERE tenant_id=? FOR UPDATE",
		tenant).Scan(&id).Error; err != nil {
		return uuid.Nil, err
	}
	return id.ID, nil
}

// 只在计划开关改变时分配新的变更请求号。已冻结的远端高修订必须由运维复核。
func switchSchedule(tx *gorm.DB, tenant uuid.UUID, active int64, now time.Time) error {
	const q = `UPDATE rollup_schedule SET
 state=CASE WHEN ? THEN 'registering' ELSE 'disabling' END,
 desired_enabled=?,revision=revision+?,request_id=?,start_time=CASE WHEN ? THEN ? ELSE start_time END,
 next_attempt_at=?,reconcile_at=?,lease_until=NULL,lease_version=lease_version+1,attempts=0,
 scan_until=NULL,scan_cursor=NULL,pending_from=NULL,pending_until=NULL,updated_at=?,updated_by='system:data'
 WHERE tenant_id=? AND desired_enabled<>? AND state<>'frozen'`
	delta := 0
	if active > 0 {
		delta = 1
	}
	enabled := active > 0
	if err := tx.Exec(q, enabled, enabled, delta, uuid.New(), enabled, now, now, now, now, tenant,
		enabled).Error; err != nil {
		return err
	}
	return tx.Exec(`UPDATE rollup_schedule SET next_attempt_at=least(next_attempt_at,?)
 WHERE tenant_id=? AND state<>'frozen'`, now, tenant).Error
}

func revised(in rollup.Input, p rollup.Plan, now time.Time) (rollup.Plan, error) {
	if in.ExpectedRevision != 0 && p.Revision != in.ExpectedRevision {
		return rollup.Plan{}, errorx.Aborted(errorx.ReasonConflict, "策略修订已经变化")
	}
	if p.ID == uuid.Nil {
		p.ID, p.ProductID, p.ProductKey, p.CreatedAt = idgen.New(), in.ProductID, in.Key, now
	} else if in.ProductID != uuid.Nil && in.ProductID != p.ProductID {
		return rollup.Plan{}, errorx.InvalidField("product", "不能更换策略产品")
	}
	if in.ReplacePaths {
		p.Paths = in.Paths
	}
	if in.SetEnabled {
		p.Enabled = in.Enabled
	}
	p.Revision++
	p.UpdatedAt = now
	p.SeriesCount, p.DeviceCount = 0, 0
	p.CountToken, p.ErrorReason = "", ""
	p.HourStart, p.DayStart = time.Time{}, time.Time{}
	p.State = rollup.Disabled
	if p.Enabled {
		if in.Key == "" || p.ProductKey != in.Key || !in.Grant.All() {
			return rollup.Plan{}, biz.ErrPermissionDenied
		}
		p.Grant = in.Grant
		p.Grant.Version = p.Revision
		p.State = rollup.Enabling
	}
	return p, nil
}

func persistPolicy(tx *gorm.DB, tenant uuid.UUID, by string, p rollup.Plan) error {
	paths, err := json.Marshal(p.Paths)
	if err != nil {
		return err
	}
	var permission []byte
	if p.Enabled {
		permission, err = json.Marshal(p.Grant)
		if err != nil {
			return err
		}
	}
	if p.Revision == 1 {
		const insert = `INSERT INTO rollup_policy(id,tenant_id,schedule_id,product_id,product_key,paths,
 permission,enabled,
   state,revision,created_at,updated_at,created_by,updated_by)
   VALUES(?,?,?,?,?,?::jsonb,?::jsonb,?,?,1,?,?,?,?) ON CONFLICT(tenant_id,product_id) DO NOTHING`
		r := tx.Exec(insert, p.ID, tenant, p.ScheduleID, p.ProductID, p.ProductKey, paths, permission,
			p.Enabled, p.State,
			p.CreatedAt, p.UpdatedAt, by, by)
		if r.Error == nil && r.RowsAffected == 0 {
			return biz.ErrRollupPolicyExists
		}
		return r.Error
	}
	const update = `UPDATE rollup_policy SET paths=?::jsonb,permission=?::jsonb,enabled=?,state=?,revision=?,
 activated_at=NULL,hour_start=NULL,day_start=NULL,hour_through=NULL,day_through=NULL,
 count_token='',device_count=0,series_count=0,error_reason='',updated_at=?,updated_by=? WHERE tenant_id=? AND id=?`
	if err := tx.Exec(update, paths, permission, p.Enabled, p.State, p.Revision, p.UpdatedAt, by, tenant,
		p.ID).Error; err != nil {
		return err
	}
	return invalidatePolicy(tx, tenant, p.ID, p.UpdatedAt)
}

func invalidatePolicy(tx *gorm.DB, tenant, id uuid.UUID, now time.Time) error {
	// 只关闭待写入或尚不可见的候选。保留已完成的业务发布指针和历史缺口。
	const q = `WITH canceled AS (
 UPDATE rollup_window SET state='canceled',lease_until=NULL,lease_version=lease_version+1,
 roster_digest=NULL,updated_at=? WHERE tenant_id=? AND policy_id=? AND state IN ('pending','reading','sealed')
 RETURNING id,generation_id)
 UPDATE rollup_batch b SET closed_at=?,updated_at=?,state=CASE WHEN b.state='done' THEN 'done' ELSE 'canceled' END
 FROM canceled c WHERE b.tenant_id=? AND b.window_id=c.id AND b.generation_id=c.generation_id AND b.closed_at
 IS NULL`
	return tx.Exec(q, now, tenant, id, now, now, tenant).Error
}

// ChangePolicy 锁顺序为计划、策略、配额和窗口；主库提交同时使未发布的旧修订失效。
func (c *Control) ChangePolicy(ctx context.Context, in rollup.Input) (rollup.Policy, error) {
	tenant, by := in.Request.TenantID, in.Request.Creator
	return c.mutate(ctx, in.Request, func(ctx context.Context, tx *gorm.DB, now time.Time) (rollup.Policy, error) {
		sid, err := ensureSchedule(tx, tenant, now)
		if err != nil {
			return rollup.Policy{}, err
		}
		old, err := previousPlan(tx, tenant, in.ID)
		if err != nil {
			return rollup.Policy{}, err
		}
		p, err := revised(in, old, now)
		if err != nil {
			return rollup.Policy{}, err
		}
		p.ScheduleID = sid
		if err := usage(tx, tenant, by, now); err != nil {
			return rollup.Policy{}, err
		}
		var delta int64
		if old.Reserved() {
			delta--
		}
		if p.Reserved() {
			delta++
		}
		count, err := c.reserve(tx, tenant, delta, -old.SeriesCount, by, now)
		if err != nil {
			return rollup.Policy{}, err
		}
		if err := persistPolicy(tx, tenant, by, p); err != nil {
			return rollup.Policy{}, err
		}
		if err := switchSchedule(tx, tenant, count, now); err != nil {
			return rollup.Policy{}, err
		}
		return p.Policy, c.auditPolicy(ctx, tx, tenant, old.Policy, p.Policy)
	})
}

func previousPlan(tx *gorm.DB, tenant, id uuid.UUID) (rollup.Plan, error) {
	if id == uuid.Nil {
		return rollup.Plan{}, nil
	}
	return lockedPolicy(tx, tenant, id)
}
