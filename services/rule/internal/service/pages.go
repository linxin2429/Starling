package service

import (
	"context"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

type pageInput interface {
	proto.Message
	GetPageSize() int32
	GetPageToken() string
}

type listInput interface {
	pageInput
	GetSkip() int32
}

type listResult[T any] struct {
	rows  []T
	total int32
	next  string
}

func loadList[T any](
	ctx context.Context,
	s *Service,
	req listInput,
	read func(context.Context, catalog.Query) ([]T, error),
	allowed ...string,
) (listResult[T], error) {
	var out listResult[T]
	q, page, err := s.page(ctx, req, allowed...)
	if err != nil {
		return out, err
	}
	rows, err := read(ctx, q)
	if err != nil {
		return out, err
	}
	out.rows, out.next, err = pagination.Finish(s.Pages, page, rows)
	out.total = count(*q.Total)
	return out, err
}

func filterText(v any) string {
	if input, ok := v.(interface{ GetFilter() string }); ok {
		return input.GetFilter()
	}
	return ""
}

func (s *Service) page(
	ctx context.Context,
	req listInput,
	allowed ...string,
) (catalog.Query, *pagination.Page, error) {
	a, err := s.actor(ctx)
	if err != nil {
		return catalog.Query{}, nil, err
	}
	q := catalog.Query{Actor: a, Total: new(int64)}
	if r, ok := req.(interface{ GetParent() string }); ok {
		q.RuleID, err = root(r.GetParent(), "rules")
		if err != nil {
			return q, nil, err
		}
	}
	fields := make(map[string]listing.FilterField)
	for _, f := range allowed {
		fields[f] = listing.FilterField{Prefix: f == "display_name", Ordered: f == "create_time"}
	}
	q.Conditions, err = listing.ParseFilter(filterText(req), fields)
	if err != nil {
		return q, nil, err
	}
	var order string
	if r, ok := req.(interface{ GetOrderBy() string }); ok {
		order = r.GetOrderBy()
	}
	orders, err := listing.ParseOrderBy(order, "create_time")
	if err != nil {
		return q, nil, err
	}
	q.Ascending = len(orders) > 0 && !orders[0].Desc
	page, err := s.Pages.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, string(req.ProtoReflect().Descriptor().Name()), a.TenantID, a.ID, q.RuleID, filterText(req), order,
		strconv.FormatInt(a.PermissionVersion, 10), strings.Join(a.Departments, ","), a.Creator)
	if err != nil {
		return q, nil, err
	}
	q.Skip, q.Limit = int(page.Listing().Offset), int(page.Listing().Limit)
	return q, page, nil
}

type cursor struct {
	codec      *pagination.Codec
	hash, last string
	expiry     int64
	position   pagination.Position
}

func (s *Service) cursor(a catalog.Actor, req pageInput, params ...string) (cursor, error) {
	return s.cursorWith(s.Cursor, a, req, params...)
}

func (s *Service) cursorWith(
	codec *pagination.Codec,
	a catalog.Actor,
	req pageInput,
	params ...string,
) (cursor, error) {
	parts := make([]string, 0, 7+len(params))
	parts = append(parts,
		string(req.ProtoReflect().Descriptor().Name()), a.TenantID, a.ID,
		filterText(req), strconv.FormatInt(a.PermissionVersion, 10), strings.Join(a.Departments, ","), a.Creator,
	)
	hash := pagination.FilterHash(append(parts, params...)...)
	pos, err := codec.Resolve(pagination.Request{PageToken: req.GetPageToken(), PageSize: req.GetPageSize()}, hash)
	if err != nil {
		return cursor{}, err
	}
	out := cursor{codec: codec, hash: hash, position: pos, expiry: s.Clock.Now().Add(time.Hour).Unix()}
	if req.GetPageToken() == "" {
		return out, nil
	}
	if len(pos.Keyset) != 2 || !validID(pos.Keyset[0]) || pos.Offset != 0 {
		return cursor{}, errorx.InvalidField("page_token", "游标非法")
	}
	expiry, err := strconv.ParseInt(pos.Keyset[1], 10, 64)
	if err != nil || expiry <= s.Clock.Now().Unix() {
		return cursor{}, errorx.InvalidField("page_token", "游标已过期")
	}
	out.last, out.expiry = pos.Keyset[0], expiry
	return out, nil
}

func finish[T any](p cursor, rows []T, key func(T) string) ([]T, string, error) {
	if !p.position.HasMore(len(rows)) {
		return rows, "", nil
	}
	rows = pagination.Trim(p.position, rows)
	token, err := p.codec.NextKeyset(true, []string{key(rows[len(rows)-1]), strconv.FormatInt(p.expiry, 10)}, p.hash)
	return rows, token, err
}
