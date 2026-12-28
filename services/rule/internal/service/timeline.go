package service

import (
	"context"
	"time"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func timing(q *workflow.Query, f listing.FilterCondition) error {
	at, err := time.Parse(time.RFC3339Nano, f.Value)
	if err != nil {
		return errorx.InvalidField("filter", "create_time 需要带时区的 RFC3339 时间")
	}
	switch f.Op {
	default:
		return errorx.InvalidField("filter", "时间条件仅允许 >= 或 <")
	case listing.OpGe:
		if q.Start.IsZero() {
			q.Start = at
			return nil
		}
	case listing.OpLt:
		if q.End.IsZero() {
			q.End = at
			return nil
		}
	}
	return errorx.InvalidField("filter", "只支持 create_time 的单一半开区间")
}

func narrow(q *workflow.Query, text string, allowed ...string) error {
	bad := errorx.InvalidField("filter", "该筛选值或运算符无效")
	fields := make(map[string]listing.FilterField)
	for _, name := range allowed {
		fields[name] = listing.FilterField{Ordered: name == "create_time"}
	}
	parts, err := listing.ParseFilter(text, fields)
	if err != nil {
		return err
	}
	for _, part := range parts {
		if part.Field == "create_time" {
			if err := timing(q, part); err != nil {
				return err
			}
			continue
		}
		if part.Op != listing.OpEq || part.Value == "" {
			return bad
		}
		if _, ok := fields[part.Field]; !ok {
			return bad
		}
		delete(fields, part.Field)
		if err := assignFilter(q, part); err != nil {
			return bad
		}
	}
	if !q.Start.IsZero() && !q.End.IsZero() && !q.Start.Before(q.End) {
		return bad
	}
	return nil
}

func assignFilter(q *workflow.Query, f listing.FilterCondition) error {
	var err error
	switch f.Field {
	case "rule", "binding", "version":
		var id string
		switch f.Field {
		case "binding":
			id, q.BindingID, err = child(f.Value, "rules", "bindings")
		case "version":
			id, q.VersionID, err = child(f.Value, "rules", "versions")
		default:
			id, err = root(f.Value, "rules")
		}
		if q.RuleID != "" && q.RuleID != id {
			return catalog.ErrMissing
		}
		q.RuleID = id
	case "execution":
		q.ExecutionID, err = root(f.Value, "ruleExecutions")
	case "status":
		q.Status = f.Value
	case "object_id":
		q.ObjectID = f.Value
	case "input_mid", "root_mid":
		if !validID(f.Value) {
			return catalog.ErrMissing
		}
		if f.Field == "root_mid" {
			q.RootMID = f.Value
		} else {
			q.InputMID = f.Value
		}
	default:
		return catalog.ErrMissing
	}
	return err
}

func (s *Service) timeline(
	ctx context.Context,
	in pageInput,
	parent string,
	fields ...string,
) (catalog.Actor, workflow.Query, cursor, error) {
	var q workflow.Query
	a, err := s.actor(ctx)
	if err != nil {
		return a, q, cursor{}, err
	}
	pg, err := s.cursor(a, in, parent)
	if err != nil {
		return a, q, pg, err
	}
	q.AfterID, q.Limit = pg.last, int(pg.position.FetchSize())
	err = narrow(&q, filterText(in), fields...)
	return a, q, pg, err
}

// ListRuleExecutions 先核对查询范围，再按排他游标获取下一页。
func (s *Service) ListRuleExecutions(
	ctx context.Context,
	in *rulev1.ListRuleExecutionsRequest,
) (*rulev1.ListRuleExecutionsResponse, error) {
	a, q, pg, err := s.timeline(
		ctx,
		in,
		"",
		"rule",
		"binding",
		"version",
		"input_mid",
		"root_mid",
		"status",
		"object_id",
		"create_time",
	)
	if err != nil {
		return nil, err
	}
	rows, err := s.Catalog.Executions(ctx, a, q)
	if err != nil {
		return nil, err
	}
	rows, next, err := finish(pg, rows, func(v workflow.ExecutionView) string { return v.ID })
	if err != nil {
		return nil, err
	}
	return &rulev1.ListRuleExecutionsResponse{RuleExecutions: convert(rows, execution), NextPageToken: next}, nil
}

// ListRuleActions 返回指定执行内的动作与投递门状态。
func (s *Service) ListRuleActions(
	ctx context.Context,
	in *rulev1.ListRuleActionsRequest,
) (*rulev1.ListRuleActionsResponse, error) {
	a, q, pg, err := s.timeline(ctx, in, in.GetParent(), "status")
	if err != nil {
		return nil, err
	}
	q.ExecutionID, err = root(in.GetParent(), "ruleExecutions")
	if err != nil {
		return nil, err
	}
	rows, err := s.Catalog.Actions(ctx, a, q)
	if err != nil {
		return nil, err
	}
	rows, next, err := finish(pg, rows, func(v workflow.ActionView) string { return v.ID })
	if err != nil {
		return nil, err
	}
	return &rulev1.ListRuleActionsResponse{RuleActions: convert(rows, action), NextPageToken: next}, nil
}

// ListRuleWaits 限定在单一绑定内读取等待代次和唤醒证据。
func (s *Service) ListRuleWaits(
	ctx context.Context,
	in *rulev1.ListRuleWaitsRequest,
) (*rulev1.ListRuleWaitsResponse, error) {
	a, q, pg, err := s.timeline(ctx, in, in.GetParent(), "object_id", "status")
	if err != nil {
		return nil, err
	}
	q.RuleID, q.BindingID, err = child(in.GetParent(), "rules", "bindings")
	if err != nil {
		return nil, err
	}
	rows, err := s.Catalog.Waits(ctx, a, q)
	if err != nil {
		return nil, err
	}
	rows, next, err := finish(pg, rows, func(v workflow.WaitView) string { return v.ID })
	if err != nil {
		return nil, err
	}
	waits := convert(rows, func(v workflow.WaitView) *rulev1.RuleWait {
		return &rulev1.RuleWait{
			Name:       in.GetParent() + "/waits/" + v.ID,
			ObjectType: v.ObjectType,
			ObjectId:   v.ObjectID,
			StateEpoch: v.StateEpoch,
			NodeId:     v.NodeID,
			ActionId:   v.ActionID,
			Kind:       v.Kind,
			Status:     v.Status,
			Generation: v.Generation,
			FireId:     v.FireID,
			FireTime:   stamp(v.FireAt),
			CreateTime: stamp(v.CreatedAt),
			UpdateTime: stamp(v.UpdatedAt),
		}
	})
	return &rulev1.ListRuleWaitsResponse{RuleWaits: waits, NextPageToken: next}, nil
}
