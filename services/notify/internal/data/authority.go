package data

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/mapping"
)

// Authority 对固定服务客户端做最小投影。每次调用清除上游令牌，由出站拦截器签发服务主体。
type Authority struct {
	IAM    *iamclient.Client
	Grants *iamclient.GrantLeases
	Alarm  alarmv1.InternalServiceClient
	Rule   rulev1.InternalServiceClient
	Clock  clock.Clock
}

func requiredGrant(g biz.Grant, id uint32) (*iamv1.GrantCheck, error) {
	p := iamv1.GrantPurpose(iamv1.GrantPurpose_value["GRANT_PURPOSE_"+g.Purpose])
	if p == 0 || g.UserID == uuid.Nil || id < 1 || id > 100 {
		return nil, biz.ErrDenied
	}
	if (p == iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS) != (len(g.Permissions) > 0) {
		return nil, biz.ErrDenied
	}
	in := &iamv1.GrantCheck{
		CheckId: id, PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_USER,
		AuthorizerId: g.UserID.String(), Purpose: p, RequiredPermissions: g.Permissions,
	}
	if g.TenantEpoch != 0 || g.PrincipalEpoch != 0 || g.GrantEpoch != 0 {
		if g.TenantEpoch <= 0 || g.PrincipalEpoch <= 0 || g.GrantEpoch <= 0 {
			return nil, biz.ErrDenied
		}
		in.ExpectedEpochs = &iamv1.GrantEpochs{
			TenantEpoch: g.TenantEpoch, PrincipalEpoch: g.PrincipalEpoch, GrantEpoch: g.GrantEpoch,
		}
	}
	return in, nil
}

// Check 只接受整个请求全部授权、范围正确且三个代次精确相等的结果。
func (a *Authority) Check(ctx context.Context, t uuid.UUID, grants []biz.Grant) ([]biz.Grant, error) {
	if len(grants) < 1 || len(grants) > 100 {
		return nil, biz.ErrDenied
	}
	req := &iamv1.BatchCheckGrantsRequest{
		TenantId: t.String(), Checks: make([]*iamv1.GrantCheck, 0, len(grants)),
	}
	var seq uint32
	for _, g := range grants {
		if len(grants) > 1 && g.Purpose == "SELF_ADDRESS_VERIFY" {
			return nil, biz.ErrDenied
		}
		seq++
		item, err := requiredGrant(g, seq)
		if err != nil {
			return nil, err
		}
		req.Checks = append(req.Checks, item)
	}
	out, lease, err := a.Grants.Check(ctx, req)
	if err != nil {
		return nil, dependency(err)
	}
	if !out.GetEnabled() || !lease.CanDispatch() {
		return nil, biz.ErrDenied
	}
	result := slices.Clone(grants)
	for i, r := range out.GetResults() {
		g := &result[i]
		expected := iamv1.DataScope_DATA_SCOPE_ALL
		if g.Purpose == "SELF_ADDRESS_VERIFY" {
			expected = iamv1.DataScope_DATA_SCOPE_SELF
		}
		if !r.GetAllowed() || r.GetScope() != expected {
			return nil, biz.ErrDenied
		}
		g.TenantEpoch, g.GrantEpoch, g.PrincipalEpoch = out.GetTenantEpoch(), out.
			GetGrantEpoch(), r.GetPrincipalEpoch()
		g.Scope = principal.DataScope(expected)
		g.UserVersion, g.PermissionVersion, g.OrgTreeVersion = r.GetUv(), out.GetPv(), out.GetOrgTreeVersion()
	}
	biz.TrackGrant(ctx, lease)
	return result, nil
}

func selector(v biz.Selector) (*iamv1.RecipientSelector, error) {
	q := &iamv1.RecipientSelector{IncludeDescendants: v.Descendants}
	switch v.Kind {
	case biz.User:
		q.Selector = &iamv1.RecipientSelector_UserId{UserId: v.ID.String()}
	case biz.Department:
		q.Selector = &iamv1.RecipientSelector_DepartmentId{DepartmentId: v.ID.String()}
	case biz.Role:
		q.Selector = &iamv1.RecipientSelector_RoleId{RoleId: v.ID.String()}
	default:
		return nil, biz.ErrSelector
	}
	return q, nil
}

// Recipients 限制字段和用户上界；最初按选择器展开，重验仅允许原用户集合内的结果。
func (a *Authority) Recipients(ctx context.Context, t uuid.UUID, selectors []biz.Selector, field string,
	only []uuid.UUID,
) ([]biz.Recipient, error) {
	if field == "" {
		field = "NONE"
	}
	fields := iamv1.RecipientFields(iamv1.RecipientFields_value["RECIPIENT_FIELDS_"+field])
	if fields == 0 {
		return nil, biz.ErrSelector
	}
	req := &iamv1.ResolveNotificationRecipientsRequest{
		TenantId: t.String(), RequestedFields: fields,
		Selectors: make([]*iamv1.RecipientSelector, 0, len(selectors)), OnlyUserIds: make([]string,
			0, len(only)),
	}
	for _, sel := range selectors {
		input, err := selector(sel)
		if err != nil {
			return nil, err
		}
		req.Selectors = append(req.Selectors, input)
	}
	for _, id := range only {
		req.OnlyUserIds = append(req.OnlyUserIds, id.String())
	}
	out, err := a.IAM.ResolveNotificationRecipients(ctx, req)
	if err != nil {
		return nil, dependency(err)
	}
	if !out.GetEnabled() {
		return nil, biz.ErrDenied
	}
	users := make([]biz.Recipient, 0, len(out.GetRecipients()))
	for _, u := range out.GetRecipients() {
		id, err := uuid.Parse(u.GetUserId())
		if err != nil {
			return nil, biz.ErrIntegrity
		}
		addr := u.GetEmail()
		if field == "PHONE" {
			addr = u.GetPhone()
		}
		users = append(users, biz.Recipient{
			UserID: id, Revision: u.GetRevision(), Selectors: u.GetMatchedSelectorIndexes(),
			Address: addr, Available: u.GetAvailable(),
		})
	}
	return users, nil
}

// OnCall 用原始事件时刻解析实际值班，不允许按派发时刻替换收件人。
func (a *Authority) OnCall(ctx context.Context, t, id uuid.UUID, at time.Time) ([]uuid.UUID, int64, error) {
	scoped, cancel := context.WithTimeout(principal.WithToken(ctx, ""), time.Second)
	defer cancel()
	out, err := a.Alarm.ResolveOnCall(scoped, &alarmv1.ResolveOnCallRequest{
		TenantId: t.String(), OnCallGroupId: id.String(), At: mapping.Timestamp(at),
	})
	if err != nil {
		return nil, 0, dependency(err)
	}
	if len(out.GetUserIds()) > 500 || out.GetScheduleRevision() < 1 {
		return nil, 0, biz.ErrSelector
	}
	people := make([]uuid.UUID, 0, len(out.GetUserIds()))
	for _, raw := range out.GetUserIds() {
		user, err := uuid.Parse(raw)
		if err != nil || user == uuid.Nil {
			return nil, 0, biz.ErrIntegrity
		}
		people = append(people, user)
	}
	return people, out.GetScheduleRevision(), nil
}

// Source 强复核请求的原来源意图、业务动作和固定路由。无法匹配时拒绝绑定通知身份。
func (a *Authority) Source(ctx context.Context, t uuid.UUID, in *biz.Intent) (biz.Evidence, error) {
	var ev biz.Evidence
	var until *timestamppb.Timestamp
	scoped, cancel := context.WithTimeout(principal.WithToken(ctx, ""), time.Second)
	defer cancel()
	switch in.Source {
	case biz.SourceAlarm:
		r, err := a.Alarm.CheckNotificationAuthorization(scoped, &alarmv1.CheckNotificationAuthorizationRequest{
			TenantId: t.String(), NotificationId: in.ID.String(), ActionId: in.ActionID.String(),
			RouteId: in.Route.ID.String(), RouteRevision: in.Route.Version, RequestDigest: in.Digest,
		})
		if err != nil {
			return biz.Evidence{}, dependency(err)
		}
		ev.Authorized, until = r.GetAuthorized(), r.GetValidUntil()
		ev.EventType, ev.MergeScope, ev.Storm, ev.OriginalMID = r.GetEventType(), r.
			GetMergeScope(), r.GetStorm(), r.GetOriginalMid()
	case biz.SourceRule:
		r, err := a.Rule.CheckNotificationAuthorization(scoped, &rulev1.CheckNotificationAuthorizationRequest{
			TenantId: t.String(), NotificationId: in.ID.String(), ActionId: in.ActionID.String(),
			RouteId: in.Route.ID.String(), RouteRevision: in.Route.Version, RequestDigest: in.Digest,
		})
		if err != nil {
			return biz.Evidence{}, dependency(err)
		}
		ev.Authorized, until = r.GetAuthorized(), r.GetValidUntil()
		ev.EventType, ev.MergeScope, ev.Storm, ev.OriginalMID = r.GetEventType(), r.
			GetMergeScope(), r.GetStorm(), r.GetOriginalMid()
	default:
		return biz.Evidence{}, biz.ErrDenied
	}
	if !ev.Authorized {
		return biz.Evidence{}, nil
	}
	if !validSource(in.Source, ev) {
		return biz.Evidence{}, biz.ErrUnavailable
	}
	if ev.OriginalMID != in.MID.String() {
		return biz.Evidence{}, biz.ErrNotFound
	}
	now := a.Clock.Now()
	if until.CheckValid() != nil || !until.AsTime().After(now) {
		return biz.Evidence{}, biz.ErrUnavailable
	}
	end := until.AsTime()
	if capAt := now.Add(iamclient.GrantLifetime); end.After(capAt) {
		end = capAt
	}
	ev.Until = end
	return ev, nil
}

func validSource(source string, ev biz.Evidence) bool {
	for _, raw := range []string{ev.MergeScope, ev.OriginalMID} {
		id, err := uuid.Parse(raw)
		if err != nil || id.Version() != 7 || id.String() != raw {
			return false
		}
	}
	if source == biz.SourceRule {
		return ev.EventType == "RULE" && !ev.Storm
	}
	return ev.EventType == "TRIGGER" || ev.EventType == "RECOVERY" || ev.EventType == "ESCALATE"
}

func dependency(err error) error {
	xe := grpcx.FromError(err)
	switch xe.Code() {
	case errorx.CodeNotFound:
		return biz.ErrNotFound
	case errorx.CodePermissionDenied:
		return biz.ErrDenied
	case errorx.CodeResourceExhausted:
		// 只有业务集合超限才是确定的拒绝。依赖临时繁忙须交回本地待办重排。
		if xe.Reason() == errorx.ReasonQuotaExceeded {
			return biz.ErrSelector
		}
		return biz.ErrUnavailable.WithCause(err)
	default:
		return biz.ErrUnavailable.WithCause(err)
	}
}
