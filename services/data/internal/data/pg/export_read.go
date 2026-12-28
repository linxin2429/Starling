package pg

import (
	"context"
	"encoding/json/v2"
	"strconv"
	"time"

	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
)

func publicTask(t *lro.Task) (export.Task, error) {
	var params exportParams
	if t.Kind != export.Kind || json.Unmarshal(t.Params, &params) != nil || params.Format != export.CSV &&
		params.Format != export.XLSX {
		return export.Task{}, biz.ErrCoverageIncomplete
	}
	out := export.Task{
		ID: t.ID, State: string(t.State), Format: params.Format, Creator: t.CreatedBy, Created: t.CreatedAt.UTC(),
		Progress: t.ProgressPercent, CancelRequested: t.CancelRequested,
	}
	if t.StartTime != nil {
		out.Started = t.StartTime.UTC()
	}
	if t.EndTime != nil {
		out.Ended = t.EndTime.UTC()
	}
	if t.State == lro.StateSucceeded {
		out.Result = &export.Result{}
		if err := json.Unmarshal(t.Result, out.Result); err != nil {
			return export.Task{}, biz.ErrCoverageIncomplete
		}
	}
	if t.Error != nil {
		safeStatus(t.Error, &out)
	}
	return out, nil
}

func safeStatus(st *statuspb.Status, out *export.Task) {
	out.Code, out.Reason = st.GetCode(), errorx.ReasonInternal
	for _, d := range st.GetDetails() {
		var info errdetails.ErrorInfo
		if d.UnmarshalTo(&info) != nil {
			continue
		}
		switch info.Reason {
		case biz.ErrExportLimitExceeded.Reason():
			out.Reason = info.Reason
			n, err := strconv.ParseUint(info.Metadata["limit"], 10, 32)
			if err == nil {
				switch info.Metadata["dimension"] {
				case "sequence_bytes", "row_bytes", "cell_utf16", "spec_bytes", "file_bytes", "raw_bytes",
					"stage_refs", "rows", "duration_hours", "checkpoint_bytes":
					out.Dimension, out.Limit = info.Metadata["dimension"], strconv.FormatUint(n, 10)
				}
			}
		case errorx.ReasonPermissionDenied, errorx.ReasonTimeout, errorx.ReasonInvalidArgument,
			errorx.ReasonUnavailable,
			errorx.ReasonRateLimited, biz.ErrQueryPointsExceeded.Reason(), biz.ErrQueryRangeExceeded.Reason(),
			biz.ErrCoverageIncomplete.Reason(), biz.ErrDeviceNotFound.Reason(), biz.ErrPropertyNotFound.Reason(),
			biz.ErrAggregationUnsupported.Reason(), biz.ErrExportFileUnavailable.Reason(),
			biz.ErrRosterBudgetExceeded.Reason():
			out.Reason = info.Reason
		}
	}
}

type exportRow struct {
	ID                    uuid.UUID
	State, CreatedBy      string
	CreatedAt             time.Time
	StartTime, EndTime    *time.Time
	ProgressPercent       int
	CancelRequested       bool
	Params, Result, Error []byte
}

func (row *exportRow) task() (export.Task, error) {
	t := &lro.Task{
		Kind: export.Kind, ID: row.ID, State: lro.State(row.State), CreatedBy: row.CreatedBy,
		CreatedAt: row.CreatedAt,
		StartTime: row.StartTime, EndTime: row.EndTime, ProgressPercent: row.ProgressPercent,
		CancelRequested: row.CancelRequested,
		Params:          row.Params, Result: row.Result,
	}
	if len(row.Error) > 0 {
		t.Error = &statuspb.Status{}
		if err := protojson.Unmarshal(row.Error, t.Error); err != nil {
			return export.Task{}, biz.ErrCoverageIncomplete
		}
	}
	return publicTask(t)
}

// ListExports 只选安全元数据和脱敏结果，不能把暂存清单、设备或授权快照投影进列表。
func (e *Exports) ListExports(ctx context.Context, g grant.Snapshot, q listing.Query) ([]export.Task, int64,
	error,
) {
	var out []export.Task
	var total int64
	err := e.withTenant(ctx, g.TenantID, func(tx *gorm.DB) error {
		cols := map[string]db.FilterColumn{
			"state": {Name: "state", Kind: db.ColText}, "create_time": {Name: "created_at", Kind: db.ColTime},
			"creator": {Name: "created_by", Kind: db.ColText},
		}
		base := tx.Table("data_task").Where("tenant_id=? AND kind=?", g.TenantID, export.Kind)
		if !g.All() {
			base = base.Where("created_by=?", g.Creator())
		}
		page, err := managementPage(base, q, cols, &total)
		if err != nil {
			return err
		}
		const fields = `id,state,created_by,created_at,start_time,end_time,progress_percent,cancel_requested,
 params,result,error`
		var rows []exportRow
		if err := page.Select(fields).Scan(&rows).Error; err != nil {
			return err
		}
		out = make([]export.Task, len(rows))
		for i := range rows {
			task, err := rows[i].task()
			if err != nil {
				return err
			}
			out[i] = task
		}
		return nil
	})
	return out, total, err
}
