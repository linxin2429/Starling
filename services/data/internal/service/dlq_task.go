package service

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

// CreateDlqReplayTask 锁定创建时的范围，返回排队中的任务。
func (s *DLQService) CreateDlqReplayTask(ctx context.Context, req *datav1.CreateDlqReplayTaskRequest) (
	*datav1.DlqReplayTask, error,
) {
	input := req.GetDlqReplayTask()
	c, ok := dlq.ParseConsumer(input.GetConsumer())
	if !ok {
		return nil, errorx.InvalidField("dlq_replay_task.consumer", "来源消费者资源名非法")
	}
	var start *time.Time
	if ts := input.GetMessageStartTime(); ts != nil {
		if !ts.IsValid() {
			return nil, errorx.InvalidField("dlq_replay_task.message_start_time", "起始时间非法")
		}
		v := ts.AsTime()
		start = &v
	}
	t, err := s.uc.CreateTask(ctx, c, start)
	if err != nil {
		return nil, err
	}
	return DLQTaskResource(t)
}

func dlqTaskID(name string) (uuid.UUID, error) {
	return aip.ParseName(name, dlq.TaskCollection, biz.ErrDLQReplayTaskNotFound.WithMetadata("dlq_replay_task", name))
}

// GetDlqReplayTask 读取一条可见的重放任务。
func (s *DLQService) GetDlqReplayTask(ctx context.Context, req *datav1.GetDlqReplayTaskRequest) (
	*datav1.DlqReplayTask, error,
) {
	id, err := dlqTaskID(req.GetName())
	if err != nil {
		return nil, err
	}
	t, err := s.uc.GetTask(ctx, id)
	if err != nil {
		return nil, err
	}
	return DLQTaskResource(t)
}

// CancelDlqReplayTask 取消任务或返回已请求取消的任务。
func (s *DLQService) CancelDlqReplayTask(ctx context.Context, req *datav1.CancelDlqReplayTaskRequest) (
	*datav1.DlqReplayTask, error,
) {
	id, err := dlqTaskID(req.GetName())
	if err != nil {
		return nil, err
	}
	t, err := s.uc.CancelTask(ctx, id)
	if err != nil {
		return nil, err
	}
	return DLQTaskResource(t)
}

func dlqTaskFilter(raw string) ([]listing.FilterCondition, error) {
	conds, err := listing.ParseFilter(raw, map[string]listing.FilterField{
		"state": {}, "consumer": {}, "create_time": {Ordered: true},
	})
	if err != nil {
		return nil, err
	}
	for i, cond := range conds {
		switch cond.Field {
		case "consumer":
			c, ok := dlq.ParseConsumer(cond.Value)
			if !ok || cond.Op != listing.OpEq {
				return nil, listing.InvalidFilter("consumer 只支持按来源消费者资源名等值过滤")
			}
			conds[i].Value = string(c)
		case "state":
			if datav1.DlqReplayTask_State_value[cond.Value] == 0 {
				return nil, listing.InvalidFilter("state 必须为有效的任务状态，如 STATE_QUEUED")
			}
			conds[i].Value = strings.ToLower(strings.TrimPrefix(cond.Value, "STATE_"))
		case "create_time":
			_, err := time.Parse(time.RFC3339Nano, cond.Value)
			if err != nil || cond.Op == listing.OpEq || cond.Op == listing.OpNe {
				return nil, listing.InvalidFilter("create_time 只支持 RFC 3339 时间的范围比较")
			}
		}
	}
	return conds, nil
}

// ListDlqReplayTasks 对调用者可见的任务做过滤、总数统计和倒序分页。
func (s *DLQService) ListDlqReplayTasks(ctx context.Context, req *datav1.ListDlqReplayTasksRequest) (
	*datav1.ListDlqReplayTasksResponse, error,
) {
	p, err := s.uc.Operator(ctx)
	if err != nil {
		return nil, err
	}
	conds, err := dlqTaskFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	page, err := s.tasks.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, dlq.TaskCollection, p.TenantID, p.ID, req.GetFilter())
	if err != nil {
		return nil, err
	}
	tasks, total, err := s.uc.ListTasks(ctx, listing.Query{Page: page.Listing(), Filter: conds})
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.tasks, page, tasks)
	if err != nil {
		return nil, err
	}
	out := &datav1.ListDlqReplayTasksResponse{
		NextPageToken: next, TotalSize: int32(min(max(0, total), math.MaxInt32)),
	}
	for _, row := range rows {
		resource, err := DLQTaskResource(row)
		if err != nil {
			return nil, err
		}
		out.DlqReplayTasks = append(out.DlqReplayTasks, resource)
	}
	return out, nil
}

// DLQTaskResource 是查询、创建与取消审计共用的 API 表示。
func DLQTaskResource(t *dlq.Task) (*datav1.DlqReplayTask, error) {
	state := datav1.DlqReplayTask_State_value["STATE_"+strings.ToUpper(t.State)]
	out := &datav1.DlqReplayTask{
		Name: dlq.TaskName(t.ID), State: datav1.DlqReplayTask_State(state), ProgressPercent: t.Progress,
		CreateTime: timestamppb.New(t.CreatedAt), Creator: t.CreatedBy, Consumer: t.Params.Consumer.Name(),
		StartTime: dlqTimestamp(t.StartTime), EndTime: dlqTimestamp(t.EndTime),
		MessageStartTime: dlqTimestamp(t.Params.Start),
		CancelRequested:  t.CancelRequested,
		Result: &datav1.DlqReplayResult{
			TotalCount: t.Params.Total, ReplayedCount: t.Result.Replayed, SkippedCount: t.Result.Skipped,
			RejectedCount: t.Result.Rejected, RejectedMessages: t.Result.RejectedMessages,
		},
	}
	if out.State == datav1.DlqReplayTask_STATE_FAILED || out.State == datav1.DlqReplayTask_STATE_CANCELED {
		out.Result.UnconfirmedCount = int64(len(t.Checkpoint.Planned))
	}
	if out.State == datav1.DlqReplayTask_STATE_FAILED && len(t.ErrorStatus) > 0 {
		out.Error = &statuspb.Status{}
		if err := protojson.Unmarshal(t.ErrorStatus, out.Error); err != nil {
			return nil, fmt.Errorf("data: 解码任务错误: %w", err)
		}
	}
	return out, nil
}

func dlqTimestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}
