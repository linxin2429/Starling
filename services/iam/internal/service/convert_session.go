package service

import (
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// RegisterSessionAudit 注册会话审计值（*biz.Session）的编码：与接口返回相同的 API 表示（不含 refresh 盐与代数）。
// 平台超级管理员登录记 session.created，未注册时审计编码失败会回滚登录事务，因此由认证装配注册。
func RegisterSessionAudit(c *aip.Codec) {
	aip.Register(c, func(s *biz.Session) (proto.Message, error) { return sessionToProto(s), nil })
}

// sessionStates 是会话状态到 API 表示的映射。
var sessionStates = map[biz.SessionState]iamv1.Session_State{
	biz.SessionActive:  iamv1.Session_STATE_ACTIVE,
	biz.SessionRevoked: iamv1.Session_STATE_REVOKED,
	biz.SessionExpired: iamv1.Session_STATE_EXPIRED,
}

// sessionRevokeReasons 是 session.revoke_reason 到 API 表示的映射；用户删除与禁用都映射为 USER_DISABLED，
// 未列出的取值为 UNSPECIFIED。
var sessionRevokeReasons = map[string]iamv1.Session_RevokeReason{
	biz.RevokeLogout.String():             iamv1.Session_REVOKE_REASON_LOGOUT,
	biz.RevokeForceLogout.String():        iamv1.Session_REVOKE_REASON_FORCE_LOGOUT,
	biz.RevokePasswordChanged.String():    iamv1.Session_REVOKE_REASON_PASSWORD_CHANGED,
	biz.RevokeUserDisabled.String():       iamv1.Session_REVOKE_REASON_USER_DISABLED,
	biz.RevokeUserDeleted.String():        iamv1.Session_REVOKE_REASON_USER_DISABLED,
	biz.SessionRevokeTenantDisabled:       iamv1.Session_REVOKE_REASON_TENANT_DISABLED,
	biz.RevokeRefreshTokenReused.String(): iamv1.Session_REVOKE_REASON_REFRESH_TOKEN_REUSED,
	biz.RevokeSessionLimit.String():       iamv1.Session_REVOKE_REASON_SESSION_LIMIT,
}

// sessionNameSegment 是会话资源名中用户与会话之间的段（users/{user}/sessions/{session}）。
const sessionNameSegment = "/sessions/"

// parseSessionName 解析会话资源名 users/{user}/sessions/{session}；格式非法按会话不存在处理（USER_SESSION_NOT_FOUND，
// metadata session_id 为资源名中会话部分的文本）。
func parseSessionName(name string) (uuid.UUID, uuid.UUID, error) {
	rest, ok := strings.CutPrefix(name, userNamePrefix)
	user, session, found := strings.Cut(rest, sessionNameSegment)
	if !found {
		session = ""
	}
	uid, uerr := uuid.Parse(user)
	sid, serr := uuid.Parse(session)
	if !ok || !found || uerr != nil || serr != nil {
		return uuid.Nil, uuid.Nil, biz.ErrSessionNotFound.WithMetadata("session_id", session)
	}
	return uid, sid, nil
}

// sessionAllUsersParent 是 ListSessions 中表示「全部可见用户」的 parent。
const sessionAllUsersParent = userNamePrefix + "-"

// parseSessionParent 解析 ListSessions 的 parent：users/- 返回 uuid.Nil，users/{user} 返回用户 ID；
// 其他值返回 INVALID_ARGUMENT（field.parent）。
func parseSessionParent(parent string) (uuid.UUID, error) {
	if parent == sessionAllUsersParent {
		return uuid.Nil, nil
	}
	s, ok := strings.CutPrefix(parent, userNamePrefix)
	id, err := uuid.Parse(s)
	if !ok || err != nil {
		return uuid.Nil, biz.InvalidField("parent", "须为 users/{user} 或 users/-")
	}
	return id, nil
}

// sessionFilterStates 是过滤 state 的取值（枚举名与短名都接受）到会话状态的映射。
var sessionFilterStates = map[string]biz.SessionState{
	"STATE_ACTIVE": biz.SessionActive, "ACTIVE": biz.SessionActive,
	"STATE_REVOKED": biz.SessionRevoked, "REVOKED": biz.SessionRevoked,
	"STATE_EXPIRED": biz.SessionExpired, "EXPIRED": biz.SessionExpired,
}

// sessionFilterHint 是会话过滤表达式非法时的提示。
const sessionFilterHint = "只支持 state = STATE_ACTIVE / STATE_REVOKED / STATE_EXPIRED（或 ACTIVE / REVOKED / EXPIRED）"

// parseSessionFilter 解析 ListSessions 的过滤：只支持一个 state = X 条件；空串为默认的 ACTIVE。返回的 State 总是
// 规范化后的非空值（分页令牌按它计算摘要，两种写法得到相同的令牌）。
func parseSessionFilter(s string) (biz.SessionFilter, error) {
	conds, err := listing.ParseFilter(s, map[string]listing.FilterField{"state": {}})
	if err != nil {
		return biz.SessionFilter{}, err
	}
	switch len(conds) {
	case 0:
		return biz.SessionFilter{State: biz.SessionActive}, nil
	case 1:
	default:
		return biz.SessionFilter{}, listing.InvalidFilter(sessionFilterHint)
	}
	state, ok := sessionFilterStates[conds[0].Value]
	if conds[0].Op != listing.OpEq || !ok {
		return biz.SessionFilter{}, listing.InvalidFilter(sessionFilterHint)
	}
	return biz.SessionFilter{State: state}, nil
}

// sessionToProto 把会话转换为 API 表示：state 按 s.State 直接映射（「active 但已过期」的展示由 biz 在返回前处理），
// expire_time 为空闲与绝对过期时间中较早者，client_ip 为空时输出空串；不含 refresh 盐与代数。
func sessionToProto(s *biz.Session) *iamv1.Session {
	out := &iamv1.Session{
		Name: s.ResourceName(), State: sessionStates[s.State], AuthMethods: append([]string(nil), s.AuthMethods...),
		UserAgent: s.UserAgent, CreateTime: userTimestamp(s.CreatedAt), LastRefreshTime: userTimestamp(s.RefreshedAt),
		ExpireTime: userTimestamp(s.ExpireAt()), RevokeReason: sessionRevokeReasons[s.RevokeReason],
	}
	if s.ClientIP.IsValid() {
		out.ClientIp = s.ClientIP.String()
	}
	if s.RevokedAt != nil {
		out.RevokeTime = userTimestamp(*s.RevokedAt)
	}
	return out
}
