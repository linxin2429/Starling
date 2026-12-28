package service

import (
	"context"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

type timedRequest interface {
	listRequest
	GetStartTime() *timestamppb.Timestamp
	GetEndTime() *timestamppb.Timestamp
}

type cursor struct {
	biz.Page
	codec *pagination.Codec
	pos   pagination.Position
	hash  string
}

func (a *API) page(ctx context.Context, actor biz.Actor, group string, in listRequest) (*cursor, error) {
	if err := parseOrder(in.GetOrderBy()); err != nil {
		return nil, err
	}
	var start, end time.Time
	timed, admin := in.(timedRequest)
	if admin {
		start, end = timestamp(timed.GetStartTime()), timestamp(timed.GetEndTime())
	}
	hash := pagination.FilterHash(callerKey(ctx, actor), group, in.GetFilter(), in.GetOrderBy(),
		start.Format(time.RFC3339Nano), end.Format(time.RFC3339Nano))
	codec := a.pager.Codec()
	pos, err := codec.Resolve(pagination.Request{PageSize: in.GetPageSize(), PageToken: in.GetPageToken()}, hash)
	if err != nil {
		return nil, err
	}
	c := &cursor{
		Page:  biz.Page{Filter: in.GetFilter(), Limit: int(pos.FetchSize())},
		codec: codec, pos: pos, hash: hash,
	}
	if len(pos.Keyset) > 0 {
		err := c.restore()
		return c, err
	}
	if end.IsZero() {
		end = a.clock.Now().UTC().Truncate(time.Microsecond).Add(time.Microsecond)
	}
	if start.IsZero() {
		start = end.Add(-24 * time.Hour)
		if !admin {
			start = end.Add(-90 * 24 * time.Hour)
		}
	}
	if !start.Before(end) || admin && end.Sub(start) > 31*24*time.Hour {
		return nil, errorx.InvalidField("start_time", "时间区间无效或超过 31 天")
	}
	c.Start, c.End = start, end
	return c, nil
}

func (c *cursor) restore() error {
	keys := c.pos.Keyset
	invalid := errorx.InvalidField("page_token", "流水游标无效")
	if len(keys) != 4 {
		return invalid
	}
	for i, dst := range []*time.Time{&c.Start, &c.End, &c.Before} {
		t, err := time.Parse(time.RFC3339Nano, keys[i])
		if err != nil {
			return invalid
		}
		*dst = t
	}
	id, err := objectID(keys[3])
	if err != nil {
		return invalid
	}
	c.LastID = id
	return nil
}

type view interface {
	GetName() string
	GetCreateTime() *timestamppb.Timestamp
}

// finish 将首屏的观察时间与最后一行的复合键放在同一签名游标。
func finish[T view](c *cursor, items []T) ([]T, string, error) {
	if !c.pos.HasMore(len(items)) {
		return items, "", nil
	}
	rows := pagination.Trim(c.pos, items)
	last := rows[len(rows)-1]
	name := last.GetName()
	token, err := c.codec.NextKeyset(true, []string{
		c.Start.Format(time.RFC3339Nano), c.End.Format(time.RFC3339Nano),
		last.GetCreateTime().AsTime().Format(time.RFC3339Nano), name[strings.LastIndexByte(name, '/')+1:],
	}, c.hash)
	return rows, token, err
}
