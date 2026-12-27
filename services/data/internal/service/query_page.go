package service

import (
	"strconv"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type queryList interface {
	GetParent() string
	GetStartTime() *timestamppb.Timestamp
	GetEndTime() *timestamppb.Timestamp
	GetPageSize() int32
	GetPageToken() string
	GetSortDirection() datav1.SortDirection
}

type queryPage struct {
	query.Page
	device   uuid.UUID
	codec    *pagination.Codec
	filter   string
	compound bool
}

func (s *QueryService) resolvePage(actor query.Actor, req queryList, kind string, filters ...string,
) (queryPage, error) {
	id, err := queryID(req.GetParent(), "devices/", "")
	if err != nil {
		return queryPage{}, err
	}
	p := queryPage{device: id, codec: s.logs, compound: kind != "raw"}
	if !p.compound {
		p.codec = s.raw
	}
	start, end := req.GetStartTime().AsTime(), req.GetEndTime().AsTime()
	p.Range = query.Range{Start: ceilMilli(start), End: ceilMilli(end)}
	p.Ascending = req.GetSortDirection() == datav1.SortDirection_SORT_DIRECTION_ASCENDING
	conditions := make([]string, 0, 7+len(filters))
	conditions = append(conditions,
		"data", actor.TenantID.String(), kind, req.GetParent(), start.Format(time.RFC3339Nano),
		end.Format(time.RFC3339Nano), strconv.FormatBool(p.Ascending))
	p.filter = pagination.FilterHash(append(conditions, filters...)...)
	paging := pagination.Request{PageSize: req.GetPageSize(), PageToken: req.GetPageToken()}
	pos, err := p.codec.Resolve(paging, p.filter)
	if err != nil {
		return p, err
	}
	p.Limit = int(pos.PageSize)
	if req.GetPageToken() != "" {
		err = p.cursor(pos)
	}
	return p, err
}

// 毫秒列比较大于等于左端点、小于右端点时，两端均需向上取整。
func ceilMilli(t time.Time) time.Time {
	ms := t.Truncate(time.Millisecond)
	if ms.Before(t) {
		ms = ms.Add(time.Millisecond)
	}
	return ms.UTC()
}

func (p *queryPage) cursor(pos pagination.Position) error {
	n := 1
	if p.compound {
		n++
	}
	if pos.Offset != 0 || len(pos.Keyset) != n {
		return pagination.ErrInvalidPageToken
	}
	ts, err := strconv.ParseInt(pos.Keyset[0], 10, 64)
	at := time.UnixMilli(ts).UTC()
	if err != nil || at.Before(p.Start) || !at.Before(p.End) {
		return pagination.ErrInvalidPageToken
	}
	p.After.TS = at
	if p.compound {
		mid, err := idgen.Parse(pos.Keyset[1])
		if err != nil || mid == uuid.Nil {
			return pagination.ErrInvalidPageToken
		}
		p.After.MID = mid
	}
	return nil
}

// finish 计算实际 protobuf 长度，包含下一页令牌。单条已超过预算时仍保留第一条以保证前进。
func (p queryPage) finish[T proto.Message](items []T, more bool, maxBytes int, key func(int) query.Cursor) (
	[]T, string, error,
) {
	n, used := 0, 0
	for _, item := range items {
		cost := 1 + protowire.SizeBytes(proto.Size(item))
		if n > 0 && used+cost > maxBytes {
			break
		}
		n++
		used += cost
	}
	for n > 0 && (more || n < len(items)) {
		last := key(n - 1)
		keys := []string{strconv.FormatInt(last.TS.UnixMilli(), 10)}
		if p.compound {
			keys = append(keys, last.MID.String())
		}
		token, err := p.codec.NextKeyset(true, keys, p.filter)
		if err != nil {
			return nil, "", err
		}
		if n == 1 || used+1+protowire.SizeBytes(len(token)) <= maxBytes {
			return items[:n], token, nil
		}
		n--
		used -= 1 + protowire.SizeBytes(proto.Size(items[n]))
	}
	return items[:n], "", nil
}
