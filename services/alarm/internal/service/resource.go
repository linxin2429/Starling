package service

import (
	"context"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

type resource interface {
	proto.Message
	named
	GetEtag() string
}

type collection[T resource] struct {
	s     *Server
	kind  biz.ResourceKind
	name  string
	read  func(T) biz.Definition
	view  func(biz.Resource) T
	paths []string
}

func (c collection[T]) get(ctx context.Context, msg interface {
	proto.Message
	named
}, method string,
) (T, error) {
	var zero T
	cmd, err := namedRequest(ctx, msg, method, string(c.kind), "read", c.name, msg.GetName())
	if err != nil {
		return zero, err
	}
	v, err := c.s.Engine.GetConfig(ctx, cmd, c.kind)
	if err != nil {
		return zero, err
	}
	return c.view(v), nil
}

func (c collection[T]) create(ctx context.Context, msg proto.Message, method string, value T) (T, error) {
	var zero T
	cmd, err := request(ctx, msg, method, string(c.kind), "created")
	if err != nil {
		return zero, err
	}
	edit := biz.Edit{
		Kind: c.kind, Create: true,
		Update: func(d *biz.Definition) error { *d = c.read(value); return nil },
	}
	v, err := c.s.Engine.EditConfig(ctx, cmd, edit)
	if err != nil {
		return zero, err
	}
	return c.view(v), nil
}

func (c collection[T]) update(ctx context.Context, msg proto.Message, method string,
	value T, mask *fieldmaskpb.FieldMask,
) (T, error) {
	var zero T
	cmd, err := namedRequest(ctx, msg, method, string(c.kind), "updated", c.name, value.GetName())
	if err != nil {
		return zero, err
	}
	rev, err := revision(ctx, value.GetEtag())
	if err != nil {
		return zero, err
	}
	if len(mask.GetPaths()) == 0 {
		return zero, biz.ErrInvalid
	}
	paths, err := aip.ResolveMask(mask, value, c.paths...)
	if err != nil {
		return zero, err
	}
	edit := biz.Edit{Kind: c.kind, Expected: rev, Update: func(d *biz.Definition) error {
		base := c.view(biz.Resource{Definition: *d})
		if err := patch(base, value, paths); err != nil {
			return err
		}
		*d = c.read(base)
		return nil
	}}
	v, err := c.s.Engine.EditConfig(ctx, cmd, edit)
	if err != nil {
		return zero, err
	}
	return c.view(v), nil
}

func (c collection[T]) remove(ctx context.Context, msg resource, method string) (*emptypb.Empty, error) {
	cmd, err := namedRequest(ctx, msg, method, string(c.kind), "deleted", c.name, msg.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := revision(ctx, msg.GetEtag())
	if err != nil {
		return nil, err
	}
	_, err = c.s.Engine.EditConfig(ctx, cmd, biz.Edit{Kind: c.kind, Expected: rev, Delete: true})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (c collection[T]) publish(ctx context.Context, msg resource, method, action string, version int64) (T, error) {
	var zero T
	cmd, err := namedRequest(ctx, msg, method, string(c.kind), action, c.name, msg.GetName())
	if err != nil {
		return zero, err
	}
	rev, err := revision(ctx, msg.GetEtag())
	if err != nil {
		return zero, err
	}
	p := biz.Publication{Kind: c.kind, Expected: rev, Rollback: version, Disable: action == "disabled"}
	v, err := c.s.Engine.Publish(ctx, cmd, p)
	if err != nil {
		return zero, err
	}
	return c.view(v), nil
}

type results[T any] struct {
	rows  []T
	total int32
	token string
}

func (c collection[T]) list(ctx context.Context, msg interface {
	proto.Message
	listRequest
}, method string,
) (results[T], error) {
	var result results[T]
	cmd, err := request(ctx, msg, method, string(c.kind), "read")
	if err != nil {
		return result, err
	}
	fields := map[string]listing.FilterField{
		"display_name": {Prefix: true}, "status": {}, "sync_status": {}, "product_id": {}, "policy_id": {},
		"create_time": {Ordered: true}, "update_time": {Ordered: true},
	}
	q, pg, err := c.s.list(ctx, method, msg, nil, fields, "create_time", "update_time", "display_name")
	if err != nil {
		return result, err
	}
	page, err := c.s.Engine.ConfigList(ctx, cmd, c.kind, q)
	if err != nil {
		return result, err
	}
	rows, token, err := pagination.Finish(c.s.Pager, pg, page.Rows)
	if err != nil {
		return result, err
	}
	return results[T]{rows: contract.Map(rows, c.view), total: count(page.Total), token: token}, nil
}
