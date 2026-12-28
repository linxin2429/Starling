package service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/archive"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
)

// InternalService 仅由服务身份 rule 访问，租户来自已验证的调用方事实。
type InternalService struct {
	datav1.UnimplementedInternalServiceServer
	Base      *QueryService
	Archive   archive.Service
	Aggregate *ruleagg.Service
	pager     *archivePager
}

// NewInternalService 为执行列表创建独立的签名及保密游标。
func NewInternalService(base *QueryService, a archive.Service) (*InternalService, error) {
	pager, err := newArchivePager(base.options)
	if err != nil {
		return nil, fmt.Errorf("data: 初始化归档游标: %w", err)
	}
	return &InternalService{Base: base, Archive: a, pager: pager}, nil
}

func internalID(raw string, optional bool) (uuid.UUID, error) {
	if optional && raw == "" {
		return uuid.Nil, nil
	}
	id, err := idgen.Parse(raw)
	if err != nil || id == uuid.Nil || raw != id.String() {
		return uuid.Nil, errorx.InvalidField("id", "需要标准 UUID")
	}
	return id, nil
}

func requestID(raw string) (uuid.UUID, error) {
	id, err := internalID(raw, true)
	if err != nil || id != uuid.Nil && id.Version() != 4 {
		return uuid.Nil, errorx.InvalidField("request_id", "需要 UUIDv4")
	}
	return id, nil
}

func internalActor(tenant uuid.UUID, s *devicev1.TargetScope, version int64) (query.Actor, error) {
	scope := query.Scope{
		DataScope: principal.DataScope(s.GetDataScope()), DepartmentIDs: s.GetDepartmentIds(),
		Creator: s.GetCreator(), OrgTreeVersion: version, RequireCurrent: true,
	}
	if version < 0 || scope.DataScope < principal.ScopeAll || scope.DataScope > principal.ScopeCustom {
		return query.Actor{}, biz.ErrPermissionDenied
	}
	if scope.DataScope == principal.ScopeOrgAndBelow && version == 0 {
		return query.Actor{}, biz.ErrPermissionDenied
	}
	if scope.DataScope == principal.ScopeSelf {
		typ, id, _ := strings.Cut(scope.Creator, ":")
		if _, err := internalID(id, false); err != nil || typ != "user" && typ != "app" {
			return query.Actor{}, biz.ErrPermissionDenied
		}
	}
	return query.Actor{TenantID: tenant, Scope: scope}, nil
}

func (s *InternalService) run[T proto.Message](ctx context.Context, kind, tid string, timeout time.Duration,
	fn func(context.Context, uuid.UUID) (T, error),
) (T, error) {
	var zero T
	p, ok := principal.From(ctx)
	if !ok || !p.IsService() || p.ID != "rule" || p.IssuedBy != "rule" || p.TenantID != "" {
		return zero, biz.ErrPermissionDenied
	}
	tenant, err := internalID(tid, false)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(db.WithTenant(ctx, tenant.String()), timeout)
	defer cancel()
	ctx, span := otel.Tracer("data.query").Start(ctx, "data.query."+kind)
	defer span.End()
	clk := s.Base.data.Clock
	start := clk.Now()
	out, err := fn(ctx, tenant)
	if err == nil && proto.Size(out) > s.Base.data.MaxBytes {
		err = s.Base.data.ResponseTooLarge()
	}
	if observe := s.Base.options.Observe; observe != nil {
		observe(ctx, kind, queryOutcome("", err), clk.Since(start))
	}
	if err != nil {
		return zero, err
	}
	return out, nil
}
