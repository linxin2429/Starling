// Package service 在管理边界校验资源名、主体、幂等摘要和分页范围，不在 RPC 进程执行用户脚本。
package service

import (
	"context"
	"crypto/sha256"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// SinkAuthorizer 在有限回调配额内签发单次外发许可。
type SinkAuthorizer interface {
	AuthorizeSinkAttempt(
		context.Context,
		*rulev1.AuthorizeSinkAttemptRequest,
	) (*rulev1.AuthorizeSinkAttemptResponse, error)
}

// Service 提供同一执行单元的规则管理和白名单内部查证接口。
type Service struct {
	rulev1.UnimplementedRuleServiceServer
	rulev1.UnimplementedInternalServiceServer
	Catalog   *catalog.Catalog
	Runtime   workflow.Views
	Pages     *pagination.Pager
	Cursor    *pagination.Codec
	Archive   datav1.InternalServiceClient
	Auth      *authz.Authorizer
	Sink      SinkAuthorizer
	Limits    ratelimit.Limiter
	Clock     clock.Clock
	Callbacks chan struct{}
}

// RegisterMessages 注册稳定的英文原因。内部依赖的详细报错不直接输出给北向调用方。
func RegisterMessages(c *errorx.Catalog) {
	c.Register(errorx.LangEnUS, map[string]string{
		errorx.ReasonQuotaExceeded:  "Quota exceeded",
		"RULE_DEFINITION_INVALID":   "Invalid rule definition",
		"RULE_NOT_FOUND":            "Rule resource not found",
		"RULE_EXECUTION_NOT_FOUND":  "Rule execution not found",
		"RULE_ACTION_NOT_FOUND":     "Rule action not found",
		"RULE_CYCLE":                "Cyclic rule reference",
		"RULE_BUDGET_EXCEEDED":      "Rule execution budget exceeded",
		"RULE_REFERENCE_IN_USE":     "The target is still referenced",
		"RULE_MANAGED":              "This rule is managed by an alarm policy",
		"RULE_SCOPE_INCOMPLETE":     "Incomplete rule scope or authorization evidence",
		"RULE_RUNTIME_UNAVAILABLE":  "Rule runtime unavailable on this replica",
		"RULE_RETRY_UNSAFE":         "The original outcome cannot be retried safely",
		"RULE_DISPATCH_UNAVAILABLE": "Dispatch unavailable",
	})
}

func stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

func count(n int64) int32 { return int32(max(0, min(math.MaxInt32, n))) }

func resource(prefix, id string) string {
	if id == "" {
		return ""
	}
	return prefix + "/" + id
}

func validID(id string) bool {
	v, err := uuid.Parse(id)
	return err == nil && v.Version() == 7 && v.String() == id
}

func root(name, collection string) (string, error) {
	id, err := aip.ParseName(name, collection, catalog.ErrMissing)
	if err != nil || id.Version() != 7 || resource(collection, id.String()) != name {
		return "", catalog.ErrMissing
	}
	return id.String(), nil
}

func child(name, parent, kind string) (string, string, error) {
	p, id, err := aip.ParseChildName(name, parent, kind, catalog.ErrMissing)
	if err != nil || p.Version() != 7 || !validID(id) || resource(parent, p.String())+"/"+kind+"/"+id != name {
		return "", "", catalog.ErrMissing
	}
	return p.String(), id, nil
}

func inRule(name, rule, kind string) (string, error) {
	p, id, err := child(name, "rules", kind)
	if err != nil || p != rule {
		return "", catalog.ErrMissing
	}
	return id, nil
}

func (s *Service) actor(ctx context.Context) (catalog.Actor, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || !validID(p.TenantID) || !validID(p.ID) {
		return catalog.Actor{}, catalog.ErrDenied
	}
	scope, err := authz.NewScopeFilter(p)
	if err != nil {
		return catalog.Actor{}, err
	}
	a := catalog.Actor{
		TenantID: p.TenantID, ID: p.ID, Type: "USER", Direct: p.HomeTenantID == "" && !p.PlatformAdmin,
		All: scope.Unrestricted, Departments: scope.OrgIDs, Creator: scope.CreatorID, Scope: int32(p.DataScope),
		PermissionVersion: p.PermVersion,
	}
	if scope.IncludeSubOrgs {
		return s.Catalog.RefreshActor(ctx, a, "device:device:read")
	}
	if !a.All && a.Scope == 0 {
		return catalog.Actor{}, catalog.ErrDenied
	}
	return a, nil
}

func application(ctx context.Context) (catalog.Actor, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeApp || !validID(p.TenantID) || !validID(p.ID) || p.HomeTenantID != "" ||
		p.PlatformAdmin || p.AccessKeyRef == "" ||
		p.AppRevision <= 0 {
		return catalog.Actor{}, catalog.ErrDenied
	}
	return catalog.Actor{
		TenantID: p.TenantID, ID: p.ID, Type: "APP", AccessKey: p.AccessKeyRef, AppRevision: p.AppRevision,
		Direct: true, Scope: int32(p.DataScope), PermissionVersion: p.PermVersion,
	}, nil
}

func (s *Service) edit(ctx context.Context, msg proto.Message) (catalog.Change, error) {
	a, err := s.actor(ctx)
	if err != nil {
		return catalog.Change{}, err
	}
	return change(ctx, a, msg)
}

func change(ctx context.Context, a catalog.Actor, msg proto.Message) (catalog.Change, error) {
	m := msg.ProtoReflect()
	if !m.IsValid() {
		return catalog.Change{}, errorx.InvalidField("request", "请求不能为空")
	}
	ch := catalog.Change{Actor: a, Method: strings.TrimSuffix(string(m.Descriptor().Name()), "Request")}
	if source, ok := msg.(interface{ GetRequestId() string }); ok {
		ch.RequestID = source.GetRequestId()
		if ch.RequestID != "" {
			key, err := uuid.Parse(ch.RequestID)
			if err != nil || key.Version() != 4 || key.String() != ch.RequestID {
				return ch, errorx.InvalidField("request_id", "需要规范的 UUIDv4")
			}
			msg = proto.Clone(msg)
			msg.ProtoReflect().Clear(m.Descriptor().Fields().ByName("request_id"))
		}
	}
	if source, ok := msg.(interface{ GetEtag() string }); ok {
		expected, err := aip.ExpectedRevision(ctx, source.GetEtag())
		if err != nil {
			return ch, err
		}
		ch.Expected = expected
	}
	if source, ok := msg.(interface{ GetReason() string }); ok {
		ch.Reason = strings.TrimSpace(source.GetReason())
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return ch, errorx.InvalidField("request", "请求无法规范化")
	}
	ch.Digest = sha256.Sum256(raw)
	return ch, nil
}

func (s *Service) admit(ctx context.Context, a catalog.Actor, kind string) error {
	key := strings.ReplaceAll(a.TenantID, "-", "") + ":" + kind + ":"
	limit := ratelimit.PerMinute(30)
	if kind == "webhook" {
		key += strings.ReplaceAll(a.ID, "-", "")
		limit = ratelimit.Limit{Rate: 20, Burst: 40, Period: time.Second}
	} else {
		key += "tenant"
	}
	if s.Limits == nil {
		return catalog.ErrDenied
	}
	result, err := s.Limits.AllowN(ctx, key, limit, 1)
	if err != nil {
		return errorx.Unavailable("RULE_DISPATCH_UNAVAILABLE", "限流服务暂不可用").WithCause(err)
	}
	return result.Err()
}

func convert[T, U any](data []T, fn func(T) U) []U {
	rows := make([]U, len(data))
	for i, d := range data {
		rows[i] = fn(d)
	}
	return rows
}

func single[T any](rows []T, err error) (T, error) {
	var zero T
	if err != nil {
		return zero, err
	}
	if len(rows) != 1 {
		return zero, catalog.ErrMissing
	}
	return rows[0], nil
}
