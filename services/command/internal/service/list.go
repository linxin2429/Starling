package service

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

const maxPageBytes = 3 << 20

type listInput interface {
	GetFilter() string
	GetPageSize() int32
	GetPageToken() string
}

// ListCommands 按创建时间、ID 倒序分页。
func (s *Service) ListCommands(ctx context.Context, req *commandv1.ListCommandsRequest,
) (*commandv1.ListCommandsResponse, error) {
	q, hash, err := s.page(ctx, req, "commands")
	if err != nil {
		return nil, err
	}
	rows, q, err := s.use.List(ctx, q)
	if err != nil {
		return nil, err
	}
	items, token, err := finish(s.pages, rows, q, hash, asCommand, func(c *biz.Command) uuid.UUID { return c.ID })
	if err != nil {
		return nil, err
	}
	return &commandv1.ListCommandsResponse{Commands: items, NextPageToken: token}, nil
}

// ListBroadcasts 仅返回产品广播摘要和归档后的内容。
func (s *Service) ListBroadcasts(ctx context.Context, req *commandv1.ListBroadcastsRequest,
) (*commandv1.ListBroadcastsResponse, error) {
	q, hash, err := s.page(ctx, req, "broadcasts")
	if err != nil {
		return nil, err
	}
	rows, q, err := s.use.ListBroadcasts(ctx, q)
	if err != nil {
		return nil, err
	}
	items, token, err := finish(s.pages, rows, q, hash, asBroadcast, func(b *biz.Broadcast) uuid.UUID { return b.ID })
	if err != nil {
		return nil, err
	}
	return &commandv1.ListBroadcastsResponse{Broadcasts: items, NextPageToken: token}, nil
}

func (s *Service) page(ctx context.Context, req listInput, resource string) (biz.Query, string, error) {
	var q biz.Query
	p, ok := principal.From(ctx)
	if !ok {
		return q, "", biz.ErrDenied
	}
	hash := pagination.FilterHash(resource, p.TenantID, req.GetFilter())
	request := pagination.Request{PageSize: req.GetPageSize(), PageToken: req.GetPageToken()}
	pos, err := s.pages.Resolve(request, hash)
	if err != nil {
		return q, "", err
	}
	q.Limit = int(pos.FetchSize())
	if err := parseFilter(&q, req.GetFilter(), resource == "commands"); err != nil {
		return q, "", err
	}
	if request.PageToken != "" {
		if pos.Offset != 0 || !resume(&q, pos.Keyset) {
			return q, "", errorx.InvalidField("page_token", "分页位置无效")
		}
	}
	return q, hash, nil
}

func resume(q *biz.Query, k []string) bool {
	if len(k) != 5 {
		return false
	}
	id, err := idgen.Parse(k[0])
	if err != nil {
		return false
	}
	at, ok := idgen.Timestamp(id)
	if !ok {
		return false
	}
	from, e1 := time.Parse(time.RFC3339Nano, k[1])
	until, e2 := time.Parse(time.RFC3339Nano, k[2])
	exclude, e3 := strconv.ParseBool(k[3])
	include, e4 := strconv.ParseBool(k[4])
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil {
		return false
	}
	q.Before, q.BeforeID = at, id
	q.From, q.Until, q.ExcludeFrom, q.IncludeUntil = from, until, exclude, include
	return true
}

// 页内最多再多编码一条，使 gRPC 消息仍小于网关上限。游标取最后已返回的行。
func finish[T any, P proto.Message](codec *pagination.Codec, rows []T, q biz.Query, hash string,
	convert func(*T) (P, error), id func(*T) uuid.UUID,
) ([]P, string, error) {
	size := 0
	out := make([]P, 0, min(len(rows), q.Limit-1))
	for i := range rows {
		if i == q.Limit-1 || size >= maxPageBytes {
			break
		}
		msg, err := convert(&rows[i])
		if err != nil {
			return nil, "", err
		}
		out = append(out, msg)
		size += proto.Size(msg)
	}
	if len(rows) == len(out) {
		return out, "", nil
	}
	key := []string{
		id(&rows[len(out)-1]).String(), q.From.Format(time.RFC3339Nano), q.Until.Format(time.RFC3339Nano),
		strconv.FormatBool(q.ExcludeFrom), strconv.FormatBool(q.IncludeUntil),
	}
	token, err := codec.NextKeyset(true, key, hash)
	return out, token, err
}

func parseFilter(q *biz.Query, filter string, commands bool) error {
	allowed := map[string]listing.FilterField{"create_time": {Ordered: true}}
	if commands {
		for _, key := range []string{"device", "product", "type", "mode", "state"} {
			allowed[key] = listing.FilterField{}
		}
	} else {
		allowed["product_key"] = listing.FilterField{}
	}
	conditions, err := listing.ParseFilter(filter, allowed)
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, c := range conditions {
		if c.Field == "create_time" {
			if err := timeCondition(q, c); err != nil {
				return err
			}
			continue
		}
		if seen[c.Field] || c.Op != listing.OpEq {
			return listing.InvalidFilter("只支持一次等值过滤")
		}
		seen[c.Field] = true
		if err := exactCondition(q, c); err != nil {
			return err
		}
	}
	return nil
}

func exactCondition(q *biz.Query, c listing.FilterCondition) error {
	invalid := listing.InvalidFilter("不支持的过滤值")
	var err error
	switch c.Field {
	case "device":
		q.DeviceID, err = aip.ParseName(c.Value, "devices", invalid)
	case "product":
		q.ProductID, err = aip.ParseName(c.Value, "products", invalid)
	case "product_key":
		if c.Value == "" {
			return invalid
		}
		q.ProductKey = c.Value
	case "type":
		if commandv1.Command_Type_value[c.Value] == 0 {
			return invalid
		}
		q.Type = biz.Kind(strings.ToLower(strings.TrimPrefix(c.Value, "TYPE_")))
	case "state":
		if commandv1.Command_State_value[c.Value] == 0 {
			return invalid
		}
		q.State = biz.State(strings.ToLower(strings.TrimPrefix(c.Value, "STATE_")))
	case "mode":
		if commandv1.Command_Mode_value[c.Value] == 0 {
			return invalid
		}
		q.Mode = biz.Mode(strings.ToLower(strings.TrimPrefix(c.Value, "MODE_")))
	default:
		return invalid
	}
	return err
}

func timeCondition(q *biz.Query, c listing.FilterCondition) error {
	t, err := time.Parse(time.RFC3339Nano, c.Value)
	if err != nil || t.IsZero() {
		return listing.InvalidFilter("create_time 应使用 RFC 3339 时间")
	}
	switch c.Op {
	case listing.OpLt, listing.OpLe:
		if !q.Until.IsZero() {
			return listing.InvalidFilter("重复的时间上界")
		}
		q.Until, q.IncludeUntil = t, c.Op == listing.OpLe
	case listing.OpGt, listing.OpGe:
		if !q.From.IsZero() {
			return listing.InvalidFilter("重复的时间下界")
		}
		q.From, q.ExcludeFrom = t, c.Op == listing.OpGt
	default:
		return listing.InvalidFilter("create_time 仅支持范围查询")
	}
	return nil
}
