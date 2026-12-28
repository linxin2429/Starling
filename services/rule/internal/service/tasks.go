package service

import (
	"context"
	"uuid"

	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func taskError(raw []byte) *statuspb.Status {
	if len(raw) == 0 {
		return nil
	}
	st := new(statuspb.Status)
	if err := protojson.Unmarshal(raw, st); err != nil {
		return &statuspb.Status{Code: 13, Message: "任务失败"}
	}
	return st
}

func publishTask(t catalog.Task) *rulev1.RulePublishTask {
	return &rulev1.RulePublishTask{
		Name: resource(
			"rulePublishTasks",
			t.ID,
		),
		State: rulev1.RulePublishTask_State(rulev1.RulePublishTask_State_value["STATE_"+t.State]),
		CreateTime: stamp(
			t.CreatedAt,
		),
		StartTime:         stamp(t.StartedAt),
		EndTime:           stamp(t.EndedAt),
		Creator:           resource("users", t.Creator),
		ProgressPercent:   t.Progress,
		CancelRequested:   t.Canceled,
		Error:             taskError(t.Status),
		EffectiveTime:     stamp(t.EffectiveAt),
		CatalogGeneration: t.Generation,
		Version:           versionName(t.RuleID, t.VersionID),
		Release:           releaseName(t.RuleID, t.ReleaseID),
	}
}

func recomputeTask(t catalog.Task) *rulev1.RuleRecomputeTask {
	return &rulev1.RuleRecomputeTask{
		Name: resource(
			"ruleRecomputeTasks",
			t.ID,
		),
		State: rulev1.RuleRecomputeTask_State(rulev1.RuleRecomputeTask_State_value["STATE_"+t.State]),
		CreateTime: stamp(
			t.CreatedAt,
		),
		StartTime:       stamp(t.StartedAt),
		EndTime:         stamp(t.EndedAt),
		Creator:         resource("users", t.Creator),
		ProgressPercent: t.Progress,
		CancelRequested: t.Canceled,
		Error:           taskError(t.Status),
		DifferenceCount: t.DifferenceCount,
		ResultRevision:  t.ResultRevision,
	}
}

func (s *Service) task(ctx context.Context, name, collection, kind string) (catalog.Task, error) {
	a, err := s.actor(ctx)
	if err != nil {
		return catalog.Task{}, err
	}
	id, err := root(name, collection)
	if err != nil {
		return catalog.Task{}, err
	}
	return single(s.Catalog.Tasks(ctx, catalog.Query{Actor: a, ID: id, Limit: 1}, kind))
}

func (s *Service) tasks(ctx context.Context, in listInput, kind string) (listResult[catalog.Task], error) {
	return loadList(ctx, s, in, func(ctx context.Context, q catalog.Query) ([]catalog.Task, error) {
		return s.Catalog.Tasks(ctx, q, kind)
	}, "state")
}

func (s *Service) cancel(ctx context.Context, ch catalog.Change, name, collection, kind string) (catalog.Task, error) {
	id, err := root(name, collection)
	if err != nil {
		return catalog.Task{}, err
	}
	return s.Catalog.Cancel(ctx, ch, id, kind)
}

// GetRulePublishTask 只返回当前用户本人提交的发布任务。
func (s *Service) GetRulePublishTask(
	ctx context.Context,
	in *rulev1.GetRulePublishTaskRequest,
) (*rulev1.RulePublishTask, error) {
	t, err := s.task(ctx, in.GetName(), "rulePublishTasks", "publish")
	if err != nil {
		return nil, err
	}
	return publishTask(t), nil
}

// ListRulePublishTasks 按提交者列出发布进度。
func (s *Service) ListRulePublishTasks(
	ctx context.Context,
	in *rulev1.ListRulePublishTasksRequest,
) (*rulev1.ListRulePublishTasksResponse, error) {
	page, err := s.tasks(ctx, in, "publish")
	if err != nil {
		return nil, err
	}
	return &rulev1.ListRulePublishTasksResponse{
		RulePublishTasks: convert(page.rows, publishTask), NextPageToken: page.next, TotalSize: page.total,
	}, nil
}

// CancelRulePublishTask 请求取消尚未完成的发布，已切换的版本不会被回滚。
func (s *Service) CancelRulePublishTask(
	ctx context.Context,
	in *rulev1.CancelRulePublishTaskRequest,
) (*rulev1.RulePublishTask, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	task, err := s.cancel(ctx, ch, in.GetName(), "rulePublishTasks", "publish")
	if err != nil {
		return nil, err
	}
	return publishTask(task), nil
}

// GetRuleRecomputeTask 读取原发起人的聚合更正进度。
func (s *Service) GetRuleRecomputeTask(
	ctx context.Context,
	in *rulev1.GetRuleRecomputeTaskRequest,
) (*rulev1.RuleRecomputeTask, error) {
	t, err := s.task(ctx, in.GetName(), "ruleRecomputeTasks", "recompute")
	if err != nil {
		return nil, err
	}
	return recomputeTask(t), nil
}

// ListRuleRecomputeTasks 按原发起人列出聚合更正任务。
func (s *Service) ListRuleRecomputeTasks(
	ctx context.Context,
	in *rulev1.ListRuleRecomputeTasksRequest,
) (*rulev1.ListRuleRecomputeTasksResponse, error) {
	page, err := s.tasks(ctx, in, "recompute")
	if err != nil {
		return nil, err
	}
	return &rulev1.ListRuleRecomputeTasksResponse{
		RuleRecomputeTasks: convert(page.rows, recomputeTask), NextPageToken: page.next, TotalSize: page.total,
	}, nil
}

// CancelRuleRecomputeTask 请求取消更正，不改变已经登记的物理动作。
func (s *Service) CancelRuleRecomputeTask(
	ctx context.Context,
	in *rulev1.CancelRuleRecomputeTaskRequest,
) (*rulev1.RuleRecomputeTask, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	task, err := s.cancel(ctx, ch, in.GetName(), "ruleRecomputeTasks", "recompute")
	if err != nil {
		return nil, err
	}
	return recomputeTask(task), nil
}

// RecomputeRuleAggregate 只接受原计划点和期望结果修订。
func (s *Service) RecomputeRuleAggregate(
	ctx context.Context,
	in *rulev1.RecomputeRuleAggregateRequest,
) (*rulev1.RuleRecomputeTask, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	ch.Expected = in.GetExpectedRevision()
	if ch.RequestID == "" {
		ch.RequestID = uuid.NewV4().String()
	}
	id, err := root(in.GetName(), "rules")
	if err != nil {
		return nil, err
	}
	task, err := s.Catalog.Recompute(ctx, ch, id, in.GetBindingId(), in.GetOccurrenceId())
	if err != nil {
		return nil, err
	}
	return recomputeTask(task), nil
}

// ListRuleRecomputeDifferences 按设备 ID 续读同一任务的结果差异。
func (s *Service) ListRuleRecomputeDifferences(
	ctx context.Context,
	in *rulev1.ListRuleRecomputeDifferencesRequest,
) (*rulev1.ListRuleRecomputeDifferencesResponse, error) {
	a, err := s.actor(ctx)
	if err != nil {
		return nil, err
	}
	id, err := root(in.GetParent(), "ruleRecomputeTasks")
	if err != nil {
		return nil, err
	}
	pg, err := s.cursor(a, in, id)
	if err != nil {
		return nil, err
	}
	rows, err := s.Catalog.Differences(
		ctx,
		catalog.Query{Actor: a, ID: id, AfterID: pg.last, Limit: int(pg.position.FetchSize())},
	)
	if err != nil {
		return nil, err
	}
	rows, token, err := finish(pg, rows, func(v workflow.Difference) string { return v.DeviceID })
	if err != nil {
		return nil, err
	}
	return &rulev1.ListRuleRecomputeDifferencesResponse{
		NextPageToken: token,
		RuleRecomputeDifferences: convert(rows, func(v workflow.Difference) *rulev1.RuleRecomputeDifference {
			return &rulev1.RuleRecomputeDifference{
				Name:     in.GetParent() + "/differences/" + v.DeviceID,
				DeviceId: v.DeviceID,
				Revision: v.Revision,
				Previous: value(
					v.Previous,
				),
				Current:         value(v.Current),
				PreviousCount:   v.PreviousCount,
				CurrentCount:    v.CurrentCount,
				PreviousQuality: v.PreviousQuality,
				CurrentQuality:  v.CurrentQuality,
			}
		}),
	}, nil
}
