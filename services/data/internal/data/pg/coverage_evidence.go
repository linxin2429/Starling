package pg

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// Evidence 只通过租户作用域在主库上核对边界，不能借用平台池绕开 RLS。
type Evidence struct {
	DB      *db.DB
	Clock   clock.Clock
	Catalog route.Catalog
	// StatusUpdated 在状态前缀的修正已提交后记录原因，API 只读场景可省略。
	StatusUpdated func(context.Context, string)
}

func (e Evidence) withTenant(ctx context.Context, tenant uuid.UUID, fn func(*gorm.DB) error) error {
	if tenant == uuid.Nil {
		return biz.ErrPermissionDenied
	}
	err := e.DB.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		tx := e.DB.Conn(ctx)
		if err := requirePrimary(tx); err != nil {
			return err
		}
		return fn(tx)
	})
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*errorx.Error](err); ok {
		return err
	}
	return biz.ErrUnavailable.WithCause(err)
}

type health struct {
	SourceEpoch               uuid.UUID
	SourceFrom                time.Time
	CheckedAt, Latest         time.Time
	Revision                  int64
	Blocked, Frozen, HardLoss bool
	Partitions                int
}

const healthSQL = `SELECT source_epoch,source_from,min(checked_at) AS checked_at,max(checked_at) AS latest,
 sum(revision)::bigint AS revision,bool_or(blocked OR checked_at IS NULL) AS blocked,
 bool_or(frozen) AS frozen,bool_or(hard_loss) AS hard_loss,partition_count AS partitions
 FROM ingest_health GROUP BY source_epoch,source_from,partition_count
 HAVING count(*)=partition_count AND min(source_partition)=0 AND max(source_partition)=partition_count-1`

func activeEpoch(tx *gorm.DB) (health, error) {
	var h health
	res := tx.Raw(healthSQL).Scan(&h)
	if res.Error != nil {
		return h, res.Error
	}
	if res.RowsAffected != 1 || h.SourceEpoch == uuid.Nil || h.SourceFrom.IsZero() || h.Frozen {
		return h, biz.ErrCoverageIncomplete
	}
	return h, nil
}

func (h health) usable(now time.Time) error {
	if h.HardLoss {
		return biz.ErrCoverageIncomplete
	}
	if h.Blocked || h.CheckedAt.Before(now.Add(-15*time.Second)) || h.Latest.After(now.Add(2*time.Second)) {
		return biz.ErrUnavailable
	}
	return nil
}

func laterTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

type sourceRow struct {
	SourceEpoch                                            uuid.UUID
	ProductID                                              uuid.UUID
	PropertyPath                                           string
	SourceFrom, ModelFrom, LossThrough, CompleteFrom       time.Time
	Revision, ModelVersion, CompatibleSince, NextRepairSeq int64
	SemanticDigest                                         []byte
	CheckedAt                                              time.Time
	Frozen                                                 bool
}

const sourcesSQL = `SELECT source_epoch,product_id,property_path,source_from,model_from,loss_through,
 complete_from,revision,model_version,compatible_since,semantic_digest,next_repair_seq,checked_at,frozen
 FROM data_coverage WHERE tenant_id=? AND source=? AND (product_id IS NULL OR product_id=?)
 AND (property_path IS NULL OR property_path IN ?) ORDER BY product_id NULLS FIRST,property_path NULLS FIRST FOR SHARE`

func ensureTenant(tx *gorm.DB, id uuid.UUID, src string, h *health) error {
	const stmt = `INSERT INTO data_coverage(id,tenant_id,source,source_epoch,source_from,complete_from)
 VALUES (?,?,?,?,?,?) ON CONFLICT (tenant_id,source,product_id,property_path) DO NOTHING`
	return tx.Exec(stmt, idgen.New(), id, src, h.SourceEpoch, h.SourceFrom, h.SourceFrom).Error
}

func sourceMask(source string) (string, int) {
	switch source {
	case coverage.Mirror:
		return coverage.Mirror, 2
	case coverage.Status:
		return coverage.Status, 4
	case coverage.Raw, coverage.Event:
		return coverage.Raw, 1
	}
	return "", 0
}

// Coverage 返回与本次设备、产品和查询区间一致的完整性证明。
func (e Evidence) Coverage(ctx context.Context, req coverage.Request) (coverage.Snapshot, error) {
	var snapshot coverage.Snapshot
	err := e.withTenant(ctx, req.TenantID, func(tx *gorm.DB) error {
		var err error
		snapshot, err = e.TxCoverage(ctx, tx, req)
		return err
	})
	return snapshot, err
}

// TxCoverage 在封页与发布事务中再次核对来源。调用者须已按租户开启主库事务。
func (e Evidence) TxCoverage(ctx context.Context, tx *gorm.DB, req coverage.Request) (coverage.Snapshot, error) {
	var out coverage.Snapshot
	tx = tx.WithContext(ctx)
	src, mask := sourceMask(req.Source)
	if mask == 0 || req.TenantID == uuid.Nil {
		return out, biz.ErrCoverageIncomplete
	}
	now := e.Clock.Now().UTC().Truncate(time.Millisecond)
	h, err := activeEpoch(tx)
	if err != nil {
		return out, err
	}
	if err := h.usable(now); err != nil {
		return out, err
	}
	out.Epoch = h.SourceEpoch
	out.Revision = h.Revision
	if err := e.routeBounds(tx, &req, now, &out); err != nil {
		return out, err
	}
	if err := ensureTenant(tx, req.TenantID, src, &h); err != nil {
		return out, err
	}
	if err := sourceBounds(tx, &req, src, &out, now); err != nil {
		return out, err
	}
	if !req.Start.IsZero() && req.Start.Before(out.CompleteFrom) {
		return out, biz.ErrCoverageIncomplete
	}
	start := req.Start
	if src == coverage.Status && req.DeviceID != uuid.Nil {
		if err := readPrefix(tx, &req, &out); err != nil {
			return out, err
		}
		if out.Prefix.Verified {
			start = out.Prefix.CutAt
		}
	}
	if start.IsZero() {
		start = out.CompleteFrom
	}
	return out, checkGaps(tx, &req, start, mask)
}

func (e Evidence) routeBounds(tx *gorm.DB, req *coverage.Request, now time.Time, out *coverage.Snapshot) error {
	var row tenantRow
	res := tx.Raw(listRoutes+" WHERE id=? FOR SHARE", req.TenantID).Scan(&row)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return biz.ErrUnavailable
	}
	storage, err := row.storage()
	if err != nil {
		return err
	}
	if err := storage.Validate(e.Catalog); err != nil {
		return err
	}
	out.RouteRevision = storage.Revision
	series := route.Raw
	switch req.Source {
	case coverage.Mirror:
		series = route.Mirror
	case coverage.Status:
		series = route.Status
	}
	out.CompleteFrom, out.Databases = storage.Bounds(e.Catalog, now, series)
	return nil
}

func coveragePaths(req *coverage.Request) ([]string, error) {
	if req.Selection == nil {
		if req.Path == "" {
			return nil, nil
		}
		return []string{req.Path}, nil
	}
	set := req.Selection
	if req.Path != "" || req.DeviceID != uuid.Nil || req.ProductID == uuid.Nil ||
		len(set.Devices) == 0 || len(set.Devices) > 100 {
		return nil, biz.ErrCoverageIncomplete
	}
	// TDengine 物理列最多 4096 个。扩展属性虽共用表，仍逐个绑定语义和缺口。
	if req.Source == coverage.Mirror || (req.Source == coverage.Raw) != (len(set.Paths) > 0) ||
		len(set.Paths) > 4096+20 {
		return nil, biz.ErrCoverageIncomplete
	}
	return set.Paths, nil
}

func sourceBounds(tx *gorm.DB, req *coverage.Request, src string, out *coverage.Snapshot, now time.Time) error {
	paths, err := coveragePaths(req)
	if err != nil {
		return err
	}
	var rows []sourceRow
	if err := tx.Raw(sourcesSQL, req.TenantID, src, req.ProductID, paths).Scan(&rows).Error; err != nil {
		return err
	}
	if len(rows) == 0 || rows[0].ProductID != uuid.Nil {
		return biz.ErrCoverageIncomplete
	}
	matched := 0
	for i := range rows {
		row := &rows[i]
		if row.Frozen || row.SourceEpoch != out.Epoch || row.CheckedAt.After(now.Add(2*time.Second)) {
			return biz.ErrCoverageIncomplete
		}
		for _, floor := range []time.Time{row.SourceFrom, row.ModelFrom, row.LossThrough, row.CompleteFrom} {
			out.CompleteFrom = laterTime(out.CompleteFrom, floor)
		}
		out.Revision += row.Revision
		out.RepairSeq = max(out.RepairSeq, row.NextRepairSeq)
		if row.PropertyPath != "" {
			if !row.supports(req.ModelVersion) {
				return biz.ErrCoverageIncomplete
			}
			out.ModelVersion = row.ModelVersion
			matched++
		}
	}
	if matched != len(paths) {
		return biz.ErrCoverageIncomplete
	}
	return nil
}

func (row *sourceRow) supports(version int64) bool {
	return len(row.SemanticDigest) == 32 && row.ModelVersion > 0 && row.CompatibleSince > 0 &&
		(version == 0 || row.CompatibleSince <= version && row.ModelVersion >= version)
}

func checkGaps(tx *gorm.DB, req *coverage.Request, start time.Time, mask int) error {
	if req.End.IsZero() {
		return nil
	}
	const query = `SELECT EXISTS (SELECT 1 FROM coverage_gap WHERE tenant_id=? AND state IN ('open','lost')
 AND sources & ? <> 0 AND (product_id IS NULL OR product_id=?)
 AND (device_id IS NULL OR device_id IN ? OR ?)
 AND (property_path IS NULL OR property_path IN ? OR ?) AND range_start<? AND range_end>?)`
	devices, paths := []uuid.UUID{req.DeviceID}, []string{req.Path}
	allDevices, allPaths := req.DeviceID == uuid.Nil, req.Path == ""
	if set := req.Selection; set != nil {
		devices, paths, allDevices, allPaths = set.Devices, set.Paths, false, false
	}
	var gap bool
	if err := tx.Raw(query, req.TenantID, mask, req.ProductID, devices, allDevices, paths, allPaths,
		req.End, start).Scan(&gap).Error; err != nil {
		return err
	}
	if gap {
		return biz.ErrCoverageIncomplete
	}
	return nil
}

// Activation 仅供受控重放核实原消息是否来自当前切换代。未启用时不给出来源坐标。
// 重放可能正用于修复未决缺口，不以检查点就绪替代流身份和原始序号核实。
func (e Evidence) Activation(ctx context.Context) (uuid.UUID, time.Time, error) {
	var h health
	err := e.DB.InTx(ctx, func(ctx context.Context) error {
		tx := e.DB.Conn(ctx)
		if err := requirePrimary(tx); err != nil {
			return err
		}
		var active bool
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM ingest_health)").Scan(&active).Error; err != nil || !active {
			return err
		}
		current, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		h = current
		return nil
	}, db.TenantOptional())
	if err != nil {
		return uuid.Nil, time.Time{}, biz.ErrUnavailable.WithCause(err)
	}
	return h.SourceEpoch, h.SourceFrom, nil
}
