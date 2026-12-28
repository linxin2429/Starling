package service

import (
	"context"
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// ExportService 仅返回任务安全元数据。下载链接只出现在签发响应中。
type ExportService struct {
	datav1.UnimplementedDataExportTaskServiceServer
	Tasks *export.Service
	Pager *pagination.Pager
}

func exportInput(t *datav1.DataExportTask) (export.Selection, error) {
	q := t.GetQuery()
	if q == nil || t.GetName() != "" {
		return export.Selection{}, errorx.InvalidField("data_export_task", "需要查询且不能指定任务名")
	}
	pid, err := queryID(q.GetProduct(), "products/", "")
	if err != nil {
		return export.Selection{}, err
	}
	ids, err := queryDevices(q.GetDevices(), "")
	if err != nil {
		return export.Selection{}, err
	}
	s := export.Selection{
		ProductID: pid, Devices: ids,
		Format: strings.ToLower(strings.TrimPrefix(t.GetFormat().String(), "FORMAT_")),
		Range:  query.Range{Start: q.GetStartTime().AsTime(), End: q.GetEndTime().AsTime()},
	}
	switch {
	case q.GetRaw() != nil:
		s.Source, s.Paths = export.Raw, q.GetRaw().GetPropertyIds()
	case q.GetAggregate() != nil:
		a := q.GetAggregate()
		s.Source, s.Paths = export.Aggregate, a.GetPropertyPaths()
		s.IntervalNanos = a.GetInterval().AsDuration().Nanoseconds()
		s.TimeZone, s.Fill = a.GetTimeZone(), query.Fill(a.GetFill())
		for _, f := range a.GetFunctions() {
			s.Functions = append(s.Functions, query.Function(f))
		}
	case q.GetState() != nil:
		a := q.GetState()
		s.Source, s.GapNanos = export.State, a.GetMaxGap().AsDuration().Nanoseconds()
		s.Path, s.Running = a.GetProperty().GetPropertyPath(), a.GetProperty().GetRunningValues()
		s.Connectivity = a.GetConnectivity()
		s.StartEvent, s.StopEvent = a.GetEventPair().GetStartEventId(), a.GetEventPair().GetStopEventId()
	case q.GetInterpolation() != nil:
		a := q.GetInterpolation()
		s.Source, s.Paths = export.Interpolation, a.GetPropertyPaths()
		s.StepNanos = a.GetStep().AsDuration().Nanoseconds()
		s.GapNanos = a.GetMaxGap().AsDuration().Nanoseconds()
		s.Mode = analytics.Mode(a.GetMode())
	case q.GetRollup() != nil:
		a := q.GetRollup()
		s.Source, s.Paths = export.Rollup, a.GetPropertyPaths()
		s.Granularity = strings.ToLower(strings.TrimPrefix(a.GetGranularity().String(), "ROLLUP_GRANULARITY_"))
	case q.GetEvent() != nil:
		s.Source, s.EventID, s.Level = export.Event, q.GetEvent().GetEventId(), q.GetEvent().GetLevel()
	case q.GetStatus():
		s.Source = export.Status
	default:
		return export.Selection{}, errorx.InvalidField("selector", "需要有效导出选择器")
	}
	return s, nil
}

// CreateDataExportTask 在入队前确认所有设备同属所选产品。
func (s *ExportService) CreateDataExportTask(ctx context.Context,
	r *datav1.CreateDataExportTaskRequest,
) (*datav1.DataExportTask, error) {
	req, err := requestID(r.GetRequestId())
	if err != nil {
		return nil, err
	}
	q, err := exportInput(r.GetDataExportTask())
	if err != nil {
		return nil, err
	}
	return s.resource(s.Tasks.Start(ctx, q, req))
}

func (s *ExportService) resource(t export.Task, err error) (*datav1.DataExportTask, error) {
	if err != nil {
		return nil, err
	}
	state := datav1.DataExportTask_State_value["STATE_"+strings.ToUpper(t.State)]
	format := datav1.DataExportTask_Format_value["FORMAT_"+strings.ToUpper(t.Format)]
	result := &datav1.DataExportTask{
		Name: export.Collection + "/" + t.ID.String(), Creator: t.Creator,
		State:           datav1.DataExportTask_State(state),
		Format:          datav1.DataExportTask_Format(format),
		ProgressPercent: int32(min(max(t.Progress, 0), 100)), CancelRequested: t.CancelRequested,
		CreateTime: queryTime(t.Created), StartTime: queryTime(t.Started), EndTime: queryTime(t.Ended),
	}
	if v := t.Result; v != nil {
		result.Result = &datav1.DataExportResult{
			RowCount: v.Rows, SizeBytes: v.Size, ReadStartTime: queryTime(v.ReadStart),
			ReadEndTime: queryTime(v.ReadEnd),
			ExpireTime:  queryTime(v.Expires), Expired: !v.Expires.After(s.Tasks.Clock.Now()),
			Consistency: "CURSOR",
		}
	}
	if t.Reason != "" {
		info := &errdetails.ErrorInfo{Reason: t.Reason, Domain: "data.iot"}
		if t.Dimension != "" {
			info.Metadata = map[string]string{"dimension": t.Dimension, "limit": t.Limit}
		}
		detail, err := anypb.New(info)
		if err != nil {
			return nil, err
		}
		result.Error = &statuspb.Status{Code: t.Code, Message: t.Reason, Details: []*anypb.Any{detail}}
	}
	return result, nil
}

// GetDataExportTask 查询本人或当前全量范围下的任务。
func (s *ExportService) GetDataExportTask(ctx context.Context,
	r *datav1.GetDataExportTaskRequest,
) (*datav1.DataExportTask, error) {
	task, err := queryID(r.GetName(), export.Collection+"/", "")
	if err != nil {
		return nil, err
	}
	g, err := s.Tasks.Authorize(ctx, export.Read)
	if err != nil {
		return nil, err
	}
	return s.resource(s.Tasks.Repo.GetExport(ctx, g, task))
}

// CancelDataExportTask 对已取消或正在取消的任务安全重试。
func (s *ExportService) CancelDataExportTask(ctx context.Context,
	r *datav1.CancelDataExportTaskRequest,
) (*datav1.DataExportTask, error) {
	task, err := queryID(r.GetName(), export.Collection+"/", "")
	if err != nil {
		return nil, err
	}
	req, err := requestID(r.GetRequestId())
	if err != nil {
		return nil, err
	}
	return s.resource(s.Tasks.Stop(ctx, task, req))
}

// GenerateDataExportTaskDownloadUrl 签发前复核完整集合，成功审计后返回一次性响应。
//
//nolint:revive // 方法名由生成的 gRPC 服务接口决定。
func (s *ExportService) GenerateDataExportTaskDownloadUrl(ctx context.Context,
	r *datav1.GenerateDataExportTaskDownloadUrlRequest,
) (*datav1.GenerateDataExportTaskDownloadUrlResponse, error) {
	task, err := queryID(r.GetName(), export.Collection+"/", "")
	if err != nil {
		return nil, err
	}
	req, err := requestID(r.GetRequestId())
	if err != nil {
		return nil, err
	}
	v, err := s.Tasks.Issue(ctx, task, req)
	if err != nil {
		return nil, err
	}
	return &datav1.GenerateDataExportTaskDownloadUrlResponse{
		DownloadUrl: v.URL,
		ExpireTime:  queryTime(v.Expires),
	}, nil
}

func exportFilters(conditions []listing.FilterCondition) error {
	for i, c := range conditions {
		switch c.Field {
		case "state":
			if datav1.DataExportTask_State_value[c.Value] == 0 {
				return listing.InvalidFilter("state 必须为有效的任务状态")
			}
			conditions[i].Value = strings.ToLower(strings.TrimPrefix(c.Value, "STATE_"))
		case "creator":
			kind, _, ok := strings.Cut(c.Value, ":")
			if !ok || kind != "user" && kind != "app" {
				return listing.InvalidFilter("creator 需要用户或应用主体")
			}
			if _, err := queryID(c.Value, kind+":", ""); err != nil {
				return listing.InvalidFilter("creator 标识无效")
			}
		case "create_time":
			if _, err := time.Parse(time.RFC3339Nano, c.Value); err != nil {
				return listing.InvalidFilter("create_time 需要 RFC 3339 时间")
			}
		}
	}
	return nil
}

// ListDataExportTasks 在可见范围内先过滤和统计，再按创建时刻和任务 ID 稳定分页。
func (s *ExportService) ListDataExportTasks(ctx context.Context,
	r *datav1.ListDataExportTasksRequest,
) (*datav1.ListDataExportTasksResponse, error) {
	g, err := s.Tasks.Authorize(ctx, export.Read)
	if err != nil {
		return nil, err
	}
	q, page, err := managementQuery(s.Pager, r, g, export.Collection, map[string]listing.FilterField{
		"creator": {}, "state": {}, "create_time": {Ordered: true},
	})
	if err != nil {
		return nil, err
	}
	if err := exportFilters(q.Filter); err != nil {
		return nil, err
	}
	rows, total, err := s.Tasks.Repo.ListExports(ctx, g, q)
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.Pager, page, rows)
	if err != nil {
		return nil, err
	}
	out := &datav1.ListDataExportTasksResponse{TotalSize: totalSize(total), NextPageToken: next}
	for i := range rows {
		task, err := s.resource(rows[i], nil)
		if err != nil {
			return nil, err
		}
		out.DataExportTasks = append(out.DataExportTasks, task)
	}
	return out, nil
}
