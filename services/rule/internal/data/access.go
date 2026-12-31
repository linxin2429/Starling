package data

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Lookup 只返回固定修订的输入契约，不允许执行真实派发。
type Lookup func(ctx context.Context, tenant, target string, revision int64) (ruleengine.Target, error)

type draftScripts interface {
	RunDraftRuleScript(ctx context.Context, tenantID, ruleID uuid.UUID, nodeID, source string,
		in scriptclient.Input,
	) (scriptclient.DraftResult, error)
}

// Access 封装需要强读的外部服务。调用不得持有业务数据库锁。
type Access struct {
	Leases             *iamclient.GrantLeases
	Quotas             *iamclient.QuotaCache
	Scope              *deviceclient.Client
	Devices            devicev1.InternalServiceClient
	Products           productclient.Resolver
	Cache              *productclient.Cache
	Commands           *rulecommand.Catalog
	Notifications      notifyv1.InternalServiceClient
	Alarms             alarmv1.InternalServiceClient
	Scripts            draftScripts
	Sink, Subscription Lookup

	compiledOnce sync.Once
	compiled     *productclient.CompiledCache[catalog.Model]
}

// serviceCall 显式选择本服务的签名，禁止把北向主体透传到内部 RPC。
func serviceCall(ctx context.Context) context.Context {
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		md.Delete(grpcx.HeaderPrincipal)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	return principal.WithToken(ctx, "")
}

// IAM 每项最多 64 个权限码，每批最多 100 项。同一授权拆分后仍须原序返回一项。
type grantPart struct {
	check       *catalog.Check
	index       int
	permissions []string
}

func grantParts(checks []catalog.Check) ([]grantPart, error) {
	parts := make([]grantPart, 0, len(checks))
	for i := range checks {
		perms := slices.Clone(checks[i].Grant.Permissions)
		if len(perms) == 0 {
			return nil, catalog.ErrDenied
		}
		slices.Sort(perms)
		for chunk := range slices.Chunk(slices.Compact(perms), 64) {
			parts = append(parts, grantPart{&checks[i], i, chunk})
		}
	}
	return parts, nil
}

// Check 批量复核原授权三代与权限集合，任一无效结果都会使整批许可失效。
func (a *Access) Check(ctx context.Context, t string, checks []catalog.Check) ([]workflow.Grant, catalog.Lease, error) {
	if a.Leases == nil {
		return nil, nil, grantUnavailable()
	}
	if len(checks) == 0 {
		return nil, nil, catalog.ErrDenied
	}
	parts, err := grantParts(checks)
	if err != nil {
		return nil, nil, err
	}
	var leases groupLease
	snapshot := grantSnapshot{subjects: make(map[string]*iamv1.GrantResult)}
	out := make([]workflow.Grant, len(checks))
	for batch := range slices.Chunk(parts, 100) {
		res, lease, err := a.Leases.Check(serviceCall(ctx), grantRequest(t, batch))
		if err != nil {
			return nil, nil, fmt.Errorf("复核规则授权: %w", err)
		}
		if deniedBatch(batch, res) {
			return nil, nil, catalog.ErrDenied
		}
		if !lease.Valid() || !snapshot.appendBatch(batch, res, out) {
			return nil, nil, grantUnavailable()
		}
		leases = append(leases, lease)
	}
	if !leases.Valid() {
		return nil, nil, grantUnavailable()
	}
	return out, leases, nil
}

// 只有权威响应能确认失权。已核准但签发后过期、广播失效或跨批快照不一致必须重新检查。
func deniedBatch(batch []grantPart, res *iamv1.BatchCheckGrantsResponse) bool {
	if !res.GetEnabled() {
		return true
	}
	for i, part := range batch {
		r := res.GetResults()[i]
		if !r.GetAllowed() || part.check.RequireAll && r.GetScope() != iamv1.DataScope_DATA_SCOPE_ALL {
			return true
		}
	}
	return false
}

func grantUnavailable() error {
	return errorx.Unavailable(errorx.ReasonUnavailable, "授权租约已失效或无法证明快照一致")
}

func grantRequest(tenant string, parts []grantPart) *iamv1.BatchCheckGrantsRequest {
	req := &iamv1.BatchCheckGrantsRequest{TenantId: tenant}
	for i, part := range parts {
		req.Checks = append(req.Checks, grantCheck(part, uint32(i+1)))
	}
	return req
}

func grantCheck(part grantPart, id uint32) *iamv1.GrantCheck {
	c := part.check
	g := &c.Grant
	q := &iamv1.GrantCheck{
		CheckId: id, AuthorizerId: g.AuthorizerID, RequiredPermissions: part.permissions,
		Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS, AccessKeyRef: c.AccessKey, AppRevision: c.AppRevision,
	}
	switch g.PrincipalType {
	case "USER":
		q.PrincipalType = commonv1.PrincipalType_PRINCIPAL_TYPE_USER
	case "APP":
		q.PrincipalType = commonv1.PrincipalType_PRINCIPAL_TYPE_APP
	}
	if g.TenantEpoch != 0 || g.PrincipalEpoch != 0 || g.GrantEpoch != 0 {
		q.ExpectedEpochs = &iamv1.GrantEpochs{
			TenantEpoch: g.TenantEpoch, PrincipalEpoch: g.PrincipalEpoch, GrantEpoch: g.GrantEpoch,
		}
	}
	return q
}

// iamclient 已校验单批响应的长度、顺序和原授权三代。跨批还须拒绝拼接检查期间发生变化的快照。
type grantSnapshot struct {
	first    *iamv1.BatchCheckGrantsResponse
	subjects map[string]*iamv1.GrantResult
}

func (s *grantSnapshot) appendBatch(batch []grantPart, res *iamv1.BatchCheckGrantsResponse, out []workflow.Grant) bool {
	if !s.sameBatch(res) {
		return false
	}
	for i, part := range batch {
		r := res.GetResults()[i]
		c := part.check
		g := c.Grant
		key := g.PrincipalType + ":" + g.AuthorizerID
		if !sameSubject(s.subjects[key], r) {
			return false
		}
		s.subjects[key] = r
		if out[part.index].AuthorizerID != "" {
			continue
		}
		g.TenantEpoch, g.PrincipalEpoch, g.GrantEpoch = res.GetTenantEpoch(), r.GetPrincipalEpoch(), res.GetGrantEpoch()
		g.OrgTreeVersion, g.DataScope = res.GetOrgTreeVersion(), int32(r.GetScope())
		g.Permissions = slices.Clone(g.Permissions)
		g.DepartmentIDs = slices.Clone(r.GetDepartmentIds())
		g.Creator = ""
		if r.GetScope() == iamv1.DataScope_DATA_SCOPE_SELF {
			g.Creator = scopeCreator(g.PrincipalType, g.AuthorizerID)
			if g.Creator == "" {
				return false
			}
		}
		out[part.index] = g
	}
	return true
}

func (s *grantSnapshot) sameBatch(res *iamv1.BatchCheckGrantsResponse) bool {
	if s.first == nil {
		s.first = res
	}
	return s.first.GetEnabled() == res.GetEnabled() && s.first.GetTenantEpoch() == res.GetTenantEpoch() &&
		s.first.GetGrantEpoch() == res.GetGrantEpoch() && s.first.GetOrgTreeVersion() == res.GetOrgTreeVersion() &&
		s.first.GetTenantRevision() == res.GetTenantRevision() && s.first.GetPv() == res.GetPv()
}

func sameSubject(prev, current *iamv1.GrantResult) bool {
	return prev == nil || prev.GetPrincipalEpoch() == current.GetPrincipalEpoch() &&
		prev.GetUv() == current.GetUv() && prev.GetAppRevision() == current.GetAppRevision() &&
		prev.GetScope() == current.GetScope() && slices.Equal(prev.GetDepartmentIds(), current.GetDepartmentIds())
}

type groupLease []iamclient.GrantLease

func (l groupLease) Valid() bool {
	for _, v := range l {
		if !v.Valid() {
			return false
		}
	}
	return len(l) > 0
}

func (l groupLease) CanDispatch() bool {
	for _, v := range l {
		if !v.CanDispatch() {
			return false
		}
	}
	return len(l) > 0
}

// CheckOrigins 批查已开告警的原授权。只将 IAM 明确拒绝或不再满足 ALL 的检查项判为失权。
// 混合批次不具备完整租约，剔除拒绝项后只为剩余项签出一次新许可。任何不确定结果保留重试。
func (a *Access) CheckOrigins(ctx context.Context, t string, checks []catalog.Check) ([]bool, catalog.Lease, error) {
	if a.Leases == nil || len(checks) == 0 {
		return nil, nil, catalog.ErrIncomplete
	}
	parts, err := grantParts(checks)
	if err != nil {
		return nil, nil, catalog.ErrIncomplete
	}
	allowed := slices.Repeat([]bool{true}, len(checks))
	snapshot := grantSnapshot{subjects: make(map[string]*iamv1.GrantResult)}
	var leases groupLease
	for batch := range slices.Chunk(parts, 100) {
		res, lease, err := a.Leases.Check(serviceCall(ctx), grantRequest(t, batch))
		if err != nil {
			return nil, nil, fmt.Errorf("复核告警原授权: %w", err)
		}
		issued, ok := snapshot.originBatch(batch, res, allowed)
		if !ok {
			return nil, nil, catalog.ErrIncomplete
		}
		if issued {
			leases = append(leases, lease)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if len(leases) > 0 && !leases.Valid() {
		return nil, nil, catalog.ErrIncomplete
	}
	if !slices.Contains(allowed, false) {
		return allowed, leases, nil
	}
	return a.renewOrigins(ctx, t, checks, allowed)
}

func (a *Access) renewOrigins(ctx context.Context, t string, checks []catalog.Check, allowed []bool) (
	[]bool, catalog.Lease, error,
) {
	keep := make([]catalog.Check, 0, len(checks))
	for i, ok := range allowed {
		if ok {
			keep = append(keep, checks[i])
		}
	}
	if len(keep) == 0 {
		return allowed, nil, nil
	}
	_, lease, err := a.Check(ctx, t, keep)
	if errors.Is(err, catalog.ErrDenied) {
		return nil, nil, catalog.ErrIncomplete
	}
	if err != nil {
		return nil, nil, fmt.Errorf("复核剩余原授权: %w", err)
	}
	return allowed, lease, nil
}

// 只要拆分的一个权限片被拒绝，整个原始检查项即不再适用，后续成功片不能覆盖。
// 存在明确拒绝时 iamclient 不签发该批租约。其他情形须连同有效期和一致性一起核验。
func (s *grantSnapshot) originBatch(parts []grantPart, res *iamv1.BatchCheckGrantsResponse, allowed []bool) (
	issued, valid bool,
) {
	if len(res.GetResults()) != len(parts) || !s.sameBatch(res) {
		return false, false
	}
	issued = true
	for i, part := range parts {
		r := res.GetResults()[i]
		c := part.check
		if !r.GetAllowed() {
			issued = false
			allowed[part.index] = false
			continue
		}
		g := &c.Grant
		key := g.PrincipalType + ":" + g.AuthorizerID
		if !sameSubject(s.subjects[key], r) {
			return false, false
		}
		s.subjects[key] = r
		if c.RequireAll && r.GetScope() != iamv1.DataScope_DATA_SCOPE_ALL {
			allowed[part.index] = false
		}
	}
	return issued, true
}
