package service

import (
	"context"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

func exportQuery(q *v1.AlarmExportQuery, kind string) (biz.Query, error) {
	v := biz.Query{
		Start: contract.Time(q.GetStartTime()), End: contract.Time(q.GetEndTime()),
		Snapshot: contract.Time(q.GetSnapshotTime()),
		TimeZone: q.GetTimeZone(), GroupBy: q.GetGroupBy(), Top: q.GetTopN(), RankHits: q.GetRankHits(),
		DeviceIDs: q.GetDeviceIds(), Platform: q.GetPlatform(), Filter: q.GetFilter(), AlarmID: q.GetAlarmId(),
		Mid: q.GetMid(), RootMid: q.GetRootMid(), ActionID: q.GetActionId(),
	}
	fields := statisticsFields()
	if kind == biz.Records {
		fields = map[string]listing.FilterField{
			"device_id": {}, "policy_id": {}, "alarm_id": {}, "change": {}, "actor": {}, "reason": {},
		}
	}
	var err error
	v.Conditions, err = listing.ParseFilter(v.Filter, fields)
	return v, err
}

func task(v biz.Task) *v1.AlarmExportTask {
	q := v.Spec.Query
	out := &v1.AlarmExportTask{
		Name: "alarmExportTasks/" + v.ID, Kind: v.Spec.Kind, ProgressPercent: v.Progress, Creator: v.Creator,
		State:           v1.AlarmExportTask_State(v1.AlarmExportTask_State_value["STATE_"+strings.ToUpper(v.State)]),
		CancelRequested: v.CancelRequested, CreateTime: contract.Stamp(v.CreatedAt),
		StartTime: contract.Stamp(v.StartedAt),
		EndTime:   contract.Stamp(v.EndedAt),
		Query: &v1.AlarmExportQuery{
			StartTime: contract.Stamp(q.Start), EndTime: contract.Stamp(q.End),
			SnapshotTime: contract.Stamp(q.Snapshot),
			TimeZone:     q.TimeZone, GroupBy: q.GroupBy, TopN: q.Top, RankHits: q.RankHits, DeviceIds: q.DeviceIDs,
			Platform: q.Platform, Filter: q.Filter, AlarmId: q.AlarmID, Mid: q.Mid,
			RootMid: q.RootMid, ActionId: q.ActionID,
		},
	}
	if file := v.Result; file != nil && v.State == "succeeded" {
		out.Result = &v1.AlarmExportResult{
			RowCount: file.RowCount, SizeBytes: file.Size, Sha256: file.SHA256,
			ExpireTime: contract.Stamp(file.Expires), SnapshotTime: contract.Stamp(file.Snapshot),
		}
	}
	if v.Reason != "" {
		out.Error = status.New(codes.FailedPrecondition, v.Reason).Proto()
	}
	return out
}

// CreateAlarmExportTask 固定查询和授权创建导出任务。
func (s *Server) CreateAlarmExportTask(ctx context.Context, in *v1.CreateAlarmExportTaskRequest,
) (*v1.AlarmExportTask, error) {
	method := v1.AlarmExportTaskService_CreateAlarmExportTask_FullMethodName
	c, err := request(ctx, in, method, "export", "created")
	if err != nil {
		return nil, err
	}
	item := in.GetAlarmExportTask()
	q, err := exportQuery(item.GetQuery(), item.GetKind())
	if err != nil {
		return nil, err
	}
	t, err := s.Engine.CreateTask(ctx, c, biz.ExportSpec{Kind: item.GetKind(), Query: q})
	if err != nil {
		return nil, err
	}
	return task(t), nil
}

// GetAlarmExportTask 只返回进度、截止点及结果元数据。
func (s *Server) GetAlarmExportTask(ctx context.Context, in *v1.GetAlarmExportTaskRequest,
) (*v1.AlarmExportTask, error) {
	method := v1.AlarmExportTaskService_GetAlarmExportTask_FullMethodName
	c, err := namedRequest(ctx, in, method, "export", "read", "alarmExportTasks", in.GetName())
	if err != nil {
		return nil, err
	}
	t, err := s.Engine.Task(ctx, c)
	if err != nil {
		return nil, err
	}
	return task(t), nil
}

type taskList struct {
	*v1.ListAlarmExportTasksRequest
}

func (taskList) GetOrderBy() string { return "" }

// ListAlarmExportTasks 按所有权和当前范围查阅可见任务。
func (s *Server) ListAlarmExportTasks(ctx context.Context, in *v1.ListAlarmExportTasksRequest) (
	*v1.ListAlarmExportTasksResponse, error,
) {
	method := v1.AlarmExportTaskService_ListAlarmExportTasks_FullMethodName
	c, err := request(ctx, in, method, "export", "read")
	if err != nil {
		return nil, err
	}
	fields := map[string]listing.FilterField{"state": {}, "create_time": {Ordered: true}}
	q, pg, err := s.list(ctx, method, taskList{in}, nil, fields, "create_time")
	if err != nil {
		return nil, err
	}
	result, err := s.Engine.Tasks(ctx, c, q)
	if err != nil {
		return nil, err
	}
	rows, token, err := pagination.Finish(s.Pager, pg, result.Rows)
	if err != nil {
		return nil, err
	}
	return &v1.ListAlarmExportTasksResponse{
		AlarmExportTasks: contract.Map(rows, task), NextPageToken: token, TotalSize: count(result.Total),
	}, nil
}

// CancelAlarmExportTask 允许幂等取消，成功或失败终态不可回退。
func (s *Server) CancelAlarmExportTask(ctx context.Context, in *v1.CancelAlarmExportTaskRequest,
) (*v1.AlarmExportTask, error) {
	method := v1.AlarmExportTaskService_CancelAlarmExportTask_FullMethodName
	c, err := namedRequest(ctx, in, method, "export", "canceled", "alarmExportTasks", in.GetName())
	if err != nil {
		return nil, err
	}
	t, err := s.Engine.CancelTask(ctx, c)
	if err != nil {
		return nil, err
	}
	return task(t), nil
}

// GenerateAlarmExportTaskDownloadUrl 经两次独立核权并写入审计后返回短期地址。
//
//nolint:revive // 方法名由已发布的 Google AIP gRPC 契约生成。
func (s *Server) GenerateAlarmExportTaskDownloadUrl(ctx context.Context,
	in *v1.GenerateAlarmExportTaskDownloadUrlRequest) (
	*v1.GenerateAlarmExportTaskDownloadUrlResponse, error,
) {
	method := v1.AlarmExportTaskService_GenerateAlarmExportTaskDownloadUrl_FullMethodName
	c, err := namedRequest(ctx, in, method, "export", "signed", "alarmExportTasks", in.GetName())
	if err != nil {
		return nil, err
	}
	link, err := s.Engine.Download(ctx, c)
	if err != nil {
		return nil, err
	}
	return &v1.GenerateAlarmExportTaskDownloadUrlResponse{
		DownloadUrl: link.URL, ExpireTime: contract.Stamp(link.Expires),
	}, nil
}
