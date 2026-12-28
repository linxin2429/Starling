package subscription

import (
	"context"
	"strconv"
	"strings"
	"time"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

type listRequest interface {
	GetPageSize() int32
	GetPageToken() string
	GetSkip() int32
	GetFilter() string
	GetOrderBy() string
}

func listState(r listRequest, states map[string]int32) (string, error) {
	order, err := listing.ParseOrderBy(r.GetOrderBy(), "create_time", "name")
	if err != nil {
		return "", err
	}
	if len(order) > 0 && (order[0].Field != "create_time" || !order[0].Desc) ||
		len(order) > 1 && (order[1].Field != "name" || !order[1].Desc) {
		return "", errorx.InvalidField("order_by", "仅支持 create_time desc, name desc")
	}
	filters, err := listing.ParseFilter(r.GetFilter(), map[string]listing.FilterField{"state": {}})
	if err != nil {
		return "", err
	}
	if len(filters) == 0 {
		return "", nil
	}
	state := strings.TrimPrefix(filters[0].Value, "STATE_")
	if len(filters) != 1 || filters[0].Op != listing.OpEq || states["STATE_"+state] == 0 {
		return "", listing.InvalidFilter("仅允许单个有效状态等值条件")
	}
	return state, nil
}

func (s *Service) list(ctx context.Context, r listRequest, c biz.Command) (biz.Page, *pagination.Page, error) {
	states := v1.RuleSubscription_State_value
	if c.Method == "groups" {
		states = v1.SubscriptionGroup_State_value
	}
	state, err := listState(r, states)
	if err != nil {
		return biz.Page{}, nil, err
	}
	pg, err := s.Pager.Resolve(pagination.Request{
		PageSize: r.GetPageSize(), PageToken: r.GetPageToken(), Skip: r.GetSkip(),
	},
		collection, c.Method, c.Key.Tenant, c.Key.Subscription, c.Actor.ID, strconv.FormatBool(c.Actor.Restricted),
		r.GetFilter(), r.GetOrderBy())
	if err != nil {
		return biz.Page{}, nil, err
	}
	params := pg.Listing()
	results, err := s.Domain.List(ctx, c.Actor, biz.ListQuery{
		Kind: c.Method, Key: c.Key, State: state, Offset: params.Offset, Limit: params.Limit,
	})
	return results, pg, err
}

// ListRuleSubscriptions 在租户和对象可见范围内按创建时间倒序列出订阅。
func (s *Service) ListRuleSubscriptions(ctx context.Context, r *v1.ListRuleSubscriptionsRequest) (
	*v1.ListRuleSubscriptionsResponse, error,
) {
	c, err := command(ctx, "subscriptions", "", false)
	if err != nil {
		return nil, err
	}
	page, pg, err := s.list(ctx, r, c)
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.Pager, pg, page.Subscriptions)
	if err != nil {
		return nil, err
	}
	out := &v1.ListRuleSubscriptionsResponse{NextPageToken: next, TotalSize: page.Total}
	for i := range rows {
		out.RuleSubscriptions = append(out.RuleSubscriptions, outputSub(rows[i]))
	}
	return out, nil
}

// ListSubscriptionGroups 返回同一订阅内的组与当前进度。
func (s *Service) ListSubscriptionGroups(ctx context.Context, r *v1.ListSubscriptionGroupsRequest) (
	*v1.ListSubscriptionGroupsResponse, error,
) {
	c, err := command(ctx, "groups", r.GetParent(), false)
	if err != nil {
		return nil, err
	}
	page, pg, err := s.list(ctx, r, c)
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.Pager, pg, page.Groups)
	if err != nil {
		return nil, err
	}
	out := &v1.ListSubscriptionGroupsResponse{NextPageToken: next, TotalSize: page.Total}
	for i := range rows {
		out.SubscriptionGroups = append(out.SubscriptionGroups, outputGroup(c.Key.Subscription, rows[i]))
	}
	return out, nil
}

// ListSubscriptionGroupGaps 在固定时间区间内使用绑定调用范围的创建时间和标识游标。
func (s *Service) ListSubscriptionGroupGaps(ctx context.Context, r *v1.ListSubscriptionGroupGapsRequest) (
	*v1.ListSubscriptionGroupGapsResponse, error,
) {
	c, err := command(ctx, "gaps", r.GetParent(), true)
	if err != nil {
		return nil, err
	}
	hash := pagination.FilterHash(collection, c.Method, c.Key.Tenant, r.GetParent(), c.Actor.ID,
		strconv.FormatBool(c.Actor.Restricted), r.GetStartTime().String(), r.GetEndTime().String())
	q, err := s.interval(r, c.Key, hash)
	if err != nil {
		return nil, err
	}
	page, err := s.Domain.List(ctx, c.Actor, q)
	if err != nil {
		return nil, err
	}
	out := &v1.ListSubscriptionGroupGapsResponse{}
	n := int(q.Limit) - 1
	if len(page.Gaps) > n {
		last := page.Gaps[n-1]
		out.NextPageToken, err = s.Pager.Codec().NextKeyset(true, []string{
			q.Start.Format(time.RFC3339Nano), q.End.Format(time.RFC3339Nano),
			last.Created.Format(time.RFC3339Nano), last.ID,
		}, hash)
		if err != nil {
			return nil, err
		}
		page.Gaps = page.Gaps[:n]
	}
	for i := range page.Gaps {
		out.SubscriptionGroupGaps = append(out.SubscriptionGroupGaps, outputGap(&page.Gaps[i]))
	}
	return out, nil
}

func (s *Service) interval(r *v1.ListSubscriptionGroupGapsRequest, k biz.Key, hash string) (biz.ListQuery, error) {
	n := r.GetPageSize()
	if n < 0 {
		return biz.ListQuery{}, biz.ErrInvalid
	}
	if n == 0 {
		n = 50
	}
	q := biz.ListQuery{Kind: "gaps", Key: k, Limit: min(n, 100) + 1}
	if r.GetPageToken() == "" {
		q.End = s.Clock.Now().UTC()
		if t := r.GetEndTime(); t != nil {
			q.End = t.AsTime()
		}
		q.Start = q.End.Add(-24 * time.Hour)
		if t := r.GetStartTime(); t != nil {
			q.Start = t.AsTime()
		}
		return q, nil
	}
	token, err := s.Pager.Codec().Decode(r.GetPageToken(), hash)
	if err != nil {
		return q, err
	}
	if len(token.Keyset) != 4 || !valid(token.Keyset[3], 7) {
		return q, biz.ErrInvalid
	}
	for i, target := range []*time.Time{&q.Start, &q.End, &q.Before} {
		at, err := time.Parse(time.RFC3339Nano, token.Keyset[i])
		if err != nil {
			return q, biz.ErrInvalid
		}
		*target = at
	}
	q.BeforeID = token.Keyset[3]
	return q, nil
}
