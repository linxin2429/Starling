// Package service 实现告警北向资源和两个受信调用方的内部接口。
package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/observe"
)

// Server 在 gRPC 认证、鉴权及字段校验之后处理资源归属、参数规范化与 DTO 转换。
type Server struct {
	v1.UnimplementedAlarmTemplateServiceServer
	v1.UnimplementedAlarmPolicyServiceServer
	v1.UnimplementedAlarmSilenceServiceServer
	v1.UnimplementedOnCallGroupServiceServer
	v1.UnimplementedAlarmServiceServer
	v1.UnimplementedAlarmExportTaskServiceServer
	v1.UnimplementedInternalServiceServer
	Engine      *biz.Engine
	Pager       *pagination.Pager
	Metrics     *observe.Metrics
	SignalBytes int
}

// Register 注册显式声明权限的服务。
func (s *Server) Register(reg grpc.ServiceRegistrar) {
	v1.RegisterAlarmTemplateServiceServer(reg, s)
	v1.RegisterAlarmPolicyServiceServer(reg, s)
	v1.RegisterAlarmSilenceServiceServer(reg, s)
	v1.RegisterOnCallGroupServiceServer(reg, s)
	v1.RegisterAlarmServiceServer(reg, s)
	v1.RegisterAlarmExportTaskServiceServer(reg, s)
	v1.RegisterInternalServiceServer(reg, s)
}

type (
	named       interface{ GetName() string }
	withID      interface{ GetRequestId() string }
	listRequest interface {
		GetPageSize() int32
		GetPageToken() string
		GetSkip() int32
		GetFilter() string
		GetOrderBy() string
	}
)

func request(ctx context.Context, msg proto.Message, method, entity, action string) (biz.Command, error) {
	p, ok := principal.From(ctx)
	if !ok || !biz.IsID(p.TenantID) || !biz.IsID(p.ID) || p.Type != principal.TypeUser && p.Type != principal.TypeApp {
		return biz.Command{}, biz.ErrDenied
	}
	c := biz.Command{TenantID: p.TenantID, Actor: biz.Actor(ctx), Method: method, Entity: entity, Action: action}
	if x, ok := msg.(withID); ok {
		c.RequestID = x.GetRequestId()
	}
	if err := seal(&c, msg); err != nil {
		return biz.Command{}, err
	}
	return c, nil
}

func namedRequest(ctx context.Context, msg proto.Message, method, entity, action, collection, name string,
) (biz.Command, error) {
	c, err := request(ctx, msg, method, entity, action)
	if err != nil {
		return c, err
	}
	id, err := aip.ParseName(name, collection, biz.ErrNotFound)
	if err != nil || id.Version() != 7 {
		return c, biz.ErrNotFound
	}
	c.ID = id.String()
	return c, nil
}

func seal(c *biz.Command, msg proto.Message) error {
	c.Permission = grpcx.LookupAuthRule(c.Method).GetPermission()
	if c.Permission == "" {
		return biz.ErrDenied
	}
	if c.RequestID != "" {
		id, err := idgen.Parse(c.RequestID)
		if err != nil || id.Version() != 4 || id.String() != c.RequestID {
			return errorx.InvalidField("request_id", "请求标识须为小写 UUIDv4")
		}
	}
	if !grpcx.LookupAuthRule(c.Method).GetAudit() {
		return nil
	}
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return biz.ErrInvalid.WithCause(err)
	}
	digest := sha256.Sum256(body)
	c.Digest = digest[:]
	return nil
}

func revision(ctx context.Context, etag string) (int64, error) {
	rev, err := aip.ExpectedRevision(ctx, etag)
	if err != nil || rev < 1 {
		return 0, biz.ErrConflict
	}
	return rev, nil
}

func pages(ctx context.Context, method string, params any) (string, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return "", biz.ErrDenied
	}
	hash, err := biz.Digest(params)
	if err != nil {
		return "", err
	}
	return pagination.FilterHash(method, p.TenantID, biz.Actor(ctx), p.HomeTenantID, p.AccessKeyRef,
		strconv.FormatInt(p.PermVersion, 10), strconv.Itoa(int(p.DataScope)), strings.Join(p.OrgIDs, ","),
		hex.EncodeToString(hash)), nil
}

func (s *Server) list(ctx context.Context, method string, req listRequest, params any,
	fields map[string]listing.FilterField, order ...string,
) (listing.Query, *pagination.Page, error) {
	var q listing.Query
	var err error
	q.Filter, err = listing.ParseFilter(req.GetFilter(), fields)
	if err != nil {
		return q, nil, err
	}
	q.OrderBy, err = listing.ParseOrderBy(req.GetOrderBy(), order...)
	if err != nil {
		return q, nil, err
	}
	hash, err := pages(ctx, method, []any{q.Filter, q.OrderBy, params})
	if err != nil {
		return q, nil, err
	}
	pg, err := s.Pager.Resolve(pagination.Request{
		PageSize:  req.GetPageSize(),
		PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, hash)
	if err != nil {
		return q, nil, err
	}
	q.Page = pg.Listing()
	return q, pg, nil
}

func count(n int64) int32 {
	return int32(min(max(n, 0), 1<<31-1))
}

func bind(ctx context.Context, caller, tenant string) error {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeService || p.ID != caller || !biz.IsID(tenant) ||
		p.TenantID != "" && p.TenantID != tenant {
		return biz.ErrDenied
	}
	return nil
}

func unknown(m protoreflect.Message) bool {
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(field protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case field.IsMap():
			if field.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, item protoreflect.Value) bool {
					found = unknown(item.Message())
					return !found
				})
			}
		case field.Message() == nil:
		case field.IsList():
			for index := range v.List().Len() {
				if unknown(v.List().Get(index).Message()) {
					found = true
					break
				}
			}
		default:
			found = unknown(v.Message())
		}
		return !found
	})
	return found
}

func patch(base, src proto.Message, paths []string) error {
	destination, source := base.ProtoReflect(), src.ProtoReflect()
	for _, path := range paths {
		name := protoreflect.Name(path)
		fd := destination.Descriptor().Fields().ByName(name)
		if fd == nil {
			return errorx.InvalidField("update_mask", fmt.Sprintf("字段 %s 不可更新", path))
		}
		destination.Clear(fd)
		if source.Has(fd) {
			destination.Set(fd, source.Get(fd))
		}
	}
	return nil
}
