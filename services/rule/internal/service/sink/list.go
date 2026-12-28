package sink

import (
	"context"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// ListRuleSinks 只允许已建索引的过滤字段及固定创建时间倒序。
func (s *Service) ListRuleSinks(ctx context.Context, r *v1.ListRuleSinksRequest) (*v1.ListRuleSinksResponse, error) {
	a, err := biz.User(ctx, false)
	if err != nil {
		return nil, err
	}
	order, err := listing.ParseOrderBy(r.GetOrderBy(), "create_time", "name")
	if err != nil {
		return nil, err
	}
	if len(order) > 0 && (order[0].Field != "create_time" || !order[0].Desc) || len(order) > 1 && !order[1].Desc {
		return nil, errorx.InvalidField("order_by", "仅支持 create_time desc,name desc")
	}
	filters, err := targetFilters(r.GetFilter())
	if err != nil {
		return nil, err
	}
	pg, err := s.Pager.Resolve(pagination.Request{
		PageSize:  r.GetPageSize(),
		PageToken: r.GetPageToken(), Skip: r.GetSkip(),
	},
		collection, a.Tenant, a.User, strconv.FormatBool(a.All), r.GetFilter(), r.GetOrderBy())
	if err != nil {
		return nil, err
	}
	rows, total, err := s.Management.List(ctx, a, listing.Query{Page: pg.Listing(), Filter: filters})
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.Pager, pg, rows)
	if err != nil {
		return nil, err
	}
	v := &v1.ListRuleSinksResponse{TotalSize: total, NextPageToken: next}
	for i := range rows {
		v.RuleSinks = append(v.RuleSinks, target(&rows[i]))
	}
	return v, nil
}

func targetFilters(raw string) ([]listing.FilterCondition, error) {
	filters, err := listing.ParseFilter(raw, map[string]listing.FilterField{
		"state": {}, "protocol": {}, "create_time": {Ordered: true},
	})
	if err != nil {
		return nil, err
	}
	for i, f := range filters {
		switch f.Field {
		case "state":
			filters[i].Value = strings.TrimPrefix(f.Value, "STATE_")
			if v1.RuleSink_State_value["STATE_"+filters[i].Value] == 0 {
				return nil, listing.InvalidFilter("未知目标状态")
			}
		case "protocol":
			if biz.PortFor(f.Value) == 0 {
				return nil, listing.InvalidFilter("未知协议")
			}
		}
	}
	return filters, nil
}

type streamPage interface {
	GetStartTime() *timestamppb.Timestamp
	GetEndTime() *timestamppb.Timestamp
	GetParent() string
	GetFilter() string
	GetPageSize() int32
	GetPageToken() string
}

type cursor struct {
	actor    biz.Actor
	id, hash string
	page     biz.Page
}

func format(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func timestamp(t *timestamppb.Timestamp) string {
	if t == nil {
		return ""
	}
	return format(t.AsTime())
}

func parseWindow(r streamPage, now time.Time) (time.Time, time.Time, error) {
	since, until := r.GetStartTime(), r.GetEndTime()
	from, end := now.Add(-24*time.Hour), now
	if since != nil {
		from = since.AsTime()
		end = from.Add(24 * time.Hour)
	}
	if until != nil {
		end = until.AsTime()
		if since == nil {
			from = end.Add(-24 * time.Hour)
		}
	}
	if !from.Before(end) || end.Sub(from) > 24*time.Hour {
		return time.Time{}, time.Time{}, errorx.InvalidField("end_time", "请提供不超过 24 小时的半开区间")
	}
	return from, end, nil
}

func (s *Service) cursor(ctx context.Context, r streamPage, kind string, states map[string]int32) (cursor, error) {
	var c cursor
	a, err := biz.User(ctx, false)
	if err != nil {
		return c, err
	}
	c.actor = a
	if c.id, err = parent(r.GetParent()); err != nil {
		return c, err
	}
	filters, err := listing.ParseFilter(r.GetFilter(), map[string]listing.FilterField{"state": {}})
	if err != nil {
		return c, err
	}
	if len(filters) > 0 {
		c.page.State = strings.TrimPrefix(filters[0].Value, "STATE_")
		if len(filters) > 1 || filters[0].Op != listing.OpEq || states["STATE_"+c.page.State] == 0 {
			return c, listing.InvalidFilter("仅支持按单一状态等值过滤")
		}
	}
	n := r.GetPageSize()
	if n < 0 {
		return c, errorx.InvalidField("page_size", "页面大小不能小于零")
	}
	if n == 0 {
		n = 50
	}
	c.page.Limit = min(n, 100) + 1
	c.hash = pagination.FilterHash(collection, a.Tenant, a.User, strconv.FormatBool(a.All), kind, c.id,
		r.GetFilter(), timestamp(r.GetStartTime()), timestamp(r.GetEndTime()))
	if r.GetPageToken() != "" {
		err = c.resume(s.Pager.Codec(), r.GetPageToken())
	} else {
		c.page.From, c.page.Until, err = parseWindow(r, s.Clock.Now().UTC())
	}
	return c, err
}

func (c *cursor) resume(codec *pagination.Codec, token string) error {
	pos, err := codec.Decode(token, c.hash)
	if err != nil {
		return err
	}
	bad := errorx.InvalidField("page_token", "流水游标无效")
	if len(pos.Keyset) != 4 || !valid(pos.Keyset[3], 7) {
		return bad
	}
	for i, dst := range []*time.Time{&c.page.From, &c.page.Until, &c.page.Before} {
		t, err := time.Parse(time.RFC3339Nano, pos.Keyset[i])
		if err != nil {
			return bad
		}
		*dst = t
	}
	c.page.BeforeID = pos.Keyset[3]
	return nil
}

func (c *cursor) next(codec *pagination.Codec, at time.Time, id string) (string, error) {
	return codec.NextKeyset(true, []string{format(c.page.From), format(c.page.Until), format(at), id}, c.hash)
}

// ListRuleSinkTests 在签名游标限定的时间窗口和调用者权限范围内翻页。
func (s *Service) ListRuleSinkTests(ctx context.Context, r *v1.ListRuleSinkTestsRequest) (
	*v1.ListRuleSinkTestsResponse, error,
) {
	c, err := s.cursor(ctx, r, "tests", v1.RuleSinkTest_State_value)
	if err != nil {
		return nil, err
	}
	rows, err := s.Management.ListTests(ctx, c.actor, c.id, c.page)
	if err != nil {
		return nil, err
	}
	out := &v1.ListRuleSinkTestsResponse{}
	if n := int(c.page.Limit) - 1; len(rows) > n {
		rows = rows[:n]
		out.NextPageToken, err = c.next(s.Pager.Codec(), rows[n-1].Created, rows[n-1].ID)
		if err != nil {
			return nil, err
		}
	}
	for i := range rows {
		out.RuleSinkTests = append(out.RuleSinkTests, probe(&rows[i]))
	}
	return out, nil
}

// ListRuleSinkDeliveries 在签名游标限定的时间窗口和调用者权限范围内翻页。
func (s *Service) ListRuleSinkDeliveries(ctx context.Context, r *v1.ListRuleSinkDeliveriesRequest) (
	*v1.ListRuleSinkDeliveriesResponse, error,
) {
	c, err := s.cursor(ctx, r, "deliveries", v1.RuleSinkDelivery_State_value)
	if err != nil {
		return nil, err
	}
	rows, err := s.Management.ListDeliveries(ctx, c.actor, c.id, c.page)
	if err != nil {
		return nil, err
	}
	out := &v1.ListRuleSinkDeliveriesResponse{}
	if n := int(c.page.Limit) - 1; len(rows) > n {
		rows = rows[:n]
		out.NextPageToken, err = c.next(s.Pager.Codec(), rows[n-1].Created, rows[n-1].ID)
		if err != nil {
			return nil, err
		}
	}
	for i := range rows {
		out.RuleSinkDeliveries = append(out.RuleSinkDeliveries, delivery(&rows[i]))
	}
	return out, nil
}
