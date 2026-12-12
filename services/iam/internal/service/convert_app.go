package service

import (
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 应用与访问密钥的资源名（角色与负责人的引用复用同包的 roleNamePrefix、userNamePrefix）。
const (
	appNamePrefix   = "apps/"
	appAccessKeySeg = "/accessKeys/"
)

// appUpdatableFields 是 UpdateApp 的 update_mask 白名单（只接受顶层字段，rate_limit 整体替换）。
var appUpdatableFields = []string{
	"display_name", "description", "roles", "scopes", "ip_allowlist", "rate_limit", "owner",
}

// appFilterFields 是 ListApps 的可过滤字段（proto 方法注释）。
var appFilterFields = map[string]listing.FilterField{"state": {}, "display_name": {Prefix: true}}

// appOrderFields 是 ListApps 的可排序字段。
var appOrderFields = []string{"create_time", "display_name"}

// RegisterAppAudit 注册应用与访问密钥审计值的编码（审计前后值为 API 表示；访问密钥的 SK 恒为空）。
func RegisterAppAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.AppView) (proto.Message, error) { return appToProto(v), nil })
	aip.Register(c, func(v *biz.AccessKeyView) (proto.Message, error) { return accessKeyToProto(v), nil })
}

// appToProto 把应用转换为 API 表示（rate_limit 为 nil 时省略）。
func appToProto(v *biz.AppView) *iamv1.App {
	a := v.App
	roles := make([]string, 0, len(v.RoleIDs))
	for _, id := range v.RoleIDs {
		roles = append(roles, roleNamePrefix+id.String())
	}
	allow := make([]string, 0, len(a.IPAllowlist))
	for _, p := range a.IPAllowlist {
		allow = append(allow, p.String())
	}
	out := &iamv1.App{
		Name: appNamePrefix + a.ID.String(), DisplayName: a.DisplayName, Description: a.Description,
		State: appStateToProto(a.State), Roles: roles, Scopes: a.Scopes, IpAllowlist: allow,
		Owner: userNamePrefix + a.OwnerUserID.String(), CreateTime: timestamppb.New(a.CreatedAt),
		UpdateTime: timestamppb.New(a.UpdatedAt), Etag: aip.Etag(a.Revision),
	}
	if a.RateLimit != nil {
		out.RateLimit = &iamv1.App_RateLimit{RequestsPerSecond: a.RateLimit.RPS, Burst: a.RateLimit.Burst}
	}
	return out
}

// appStateToProto 把应用状态转换为 API 枚举。
func appStateToProto(s biz.AppState) iamv1.App_State {
	switch s {
	case biz.AppStateActive:
		return iamv1.App_STATE_ACTIVE
	case biz.AppStateDisabled:
		return iamv1.App_STATE_DISABLED
	default:
		return iamv1.App_STATE_UNSPECIFIED
	}
}

// accessKeyToProto 把访问密钥转换为 API 表示：secret_access_key 只在 v.Secret 非空（签发响应）时填写。
func accessKeyToProto(v *biz.AccessKeyView) *iamv1.AccessKey {
	k := v.Key
	out := &iamv1.AccessKey{
		Name:        appNamePrefix + k.AppID.String() + appAccessKeySeg + k.ID.String(),
		AccessKeyId: k.AccessKeyID, SecretAccessKey: v.Secret, State: iamv1.AccessKey_STATE_ACTIVE,
		CreateTime: timestamppb.New(k.CreatedAt),
	}
	if v.Expired {
		out.State = iamv1.AccessKey_STATE_EXPIRED
	}
	if k.ExpireAt != nil {
		out.ExpireTime = timestamppb.New(*k.ExpireAt)
	}
	return out
}

// appParseName 解析应用资源名；格式非法时按「不存在」处理（BOLA），metadata app_id 为去掉 apps/ 前缀后的值。
func appParseName(name string) (uuid.UUID, error) {
	s, ok := strings.CutPrefix(name, appNamePrefix)
	notFound := biz.ErrAppNotFound.WithMetadata("app_id", s)
	if !ok {
		return uuid.Nil, notFound
	}
	return parseID(s, notFound)
}

// appParseAccessKeyName 解析访问密钥资源名 apps/{app}/accessKeys/{id}；格式非法时按「不存在」处理
// （ACCESS_KEY_NOT_FOUND，不带 metadata）。
func appParseAccessKeyName(name string) (appID, id uuid.UUID, err error) {
	rest, ok := strings.CutPrefix(name, appNamePrefix)
	if !ok {
		return uuid.Nil, uuid.Nil, biz.ErrAccessKeyNotFound
	}
	app, key, ok := strings.Cut(rest, appAccessKeySeg)
	if !ok {
		return uuid.Nil, uuid.Nil, biz.ErrAccessKeyNotFound
	}
	if appID, err = parseID(app, biz.ErrAccessKeyNotFound); err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	if id, err = parseID(key, biz.ErrAccessKeyNotFound); err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return appID, id, nil
}

// accessKeyCreateFromProto 把 CreateAccessKey 的请求转换为签发输入（expire_time 与 ttl 的二选一与取值由 biz 判定）。
func accessKeyCreateFromProto(appID uuid.UUID, k *iamv1.AccessKey) biz.AccessKeyCreate {
	in := biz.AccessKeyCreate{AppID: appID}
	if k.GetExpireTime() != nil {
		at := k.GetExpireTime().AsTime()
		in.ExpireAt = &at
	}
	if k.GetTtl() != nil {
		ttl := k.GetTtl().AsDuration()
		in.TTL = &ttl
	}
	return in
}

// appParseRoles 解析角色资源名列表（非法 → ROLE_NOT_FOUND）。
func appParseRoles(names []string) ([]uuid.UUID, error) {
	ids := make([]uuid.UUID, 0, len(names))
	for _, n := range names {
		id, err := roleParseName(n)
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// appRateLimitFromProto 把限流参数转换为领域值（nil 表示未设置）。
func appRateLimitFromProto(r *iamv1.App_RateLimit) *biz.AppRateLimit {
	if r == nil {
		return nil
	}
	return &biz.AppRateLimit{RPS: r.GetRequestsPerSecond(), Burst: r.GetBurst()}
}

// appCreateFromProto 把 CreateApp 的请求转换为创建输入（必填与业务校验由 biz 判定）。
func appCreateFromProto(a *iamv1.App) (biz.AppCreate, error) {
	roles, err := appParseRoles(a.GetRoles())
	if err != nil {
		return biz.AppCreate{}, err
	}
	owner, err := deptLeaderFromName(a.GetOwner())
	if err != nil {
		return biz.AppCreate{}, err
	}
	return biz.AppCreate{
		DisplayName: a.GetDisplayName(), Description: a.GetDescription(), RoleIDs: roles, Scopes: a.GetScopes(),
		IPAllowlist: a.GetIpAllowlist(), RateLimit: appRateLimitFromProto(a.GetRateLimit()), OwnerID: owner,
	}, nil
}

// appUpdateFromProto 按规范化后的 update_mask 构造修改输入：掩码中的字段一律视为显式提供（零值由 biz 判定）；
// 含 "." 的子路径（如 rate_limit.burst）被拒绝，rate_limit 只能整体替换。ID 与 etag 由调用方填写。
func appUpdateFromProto(a *iamv1.App, mask []string) (biz.AppUpdate, error) {
	var in biz.AppUpdate
	for _, p := range mask {
		if strings.Contains(p, ".") {
			return biz.AppUpdate{}, biz.InvalidField("update_mask", "不支持子路径 "+p+"，rate_limit 只能整体替换")
		}
	}
	if aip.MaskHas(mask, "display_name") {
		in.DisplayName = proto.String(a.GetDisplayName())
	}
	if aip.MaskHas(mask, "description") {
		in.Description = proto.String(a.GetDescription())
	}
	if aip.MaskHas(mask, "roles") {
		roles, err := appParseRoles(a.GetRoles())
		if err != nil {
			return biz.AppUpdate{}, err
		}
		in.RoleIDs = &roles
	}
	if aip.MaskHas(mask, "scopes") {
		scopes := append([]string{}, a.GetScopes()...)
		in.Scopes = &scopes
	}
	if aip.MaskHas(mask, "ip_allowlist") {
		allow := append([]string{}, a.GetIpAllowlist()...)
		in.IPAllowlist = &allow
	}
	if aip.MaskHas(mask, "rate_limit") {
		in.SetRateLimit, in.RateLimit = true, appRateLimitFromProto(a.GetRateLimit())
	}
	if aip.MaskHas(mask, "owner") {
		owner, err := deptLeaderFromName(a.GetOwner())
		if err != nil {
			return biz.AppUpdate{}, err
		}
		in.OwnerID = &owner
	}
	return in, nil
}
