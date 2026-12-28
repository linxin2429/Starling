package biz

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件实现 InternalService.ResolveAccessKey 的领域逻辑（设计文档第 6.4 节，T5）：apigw 按 AK 取回应用的授权信息与
// SK 明文，用于校验签名并签发应用主体令牌。

// AK 解析结果（iot_iam_access_key_resolves_total 的 result 标签）。
const (
	accessKeyResolveFound    = "found"
	accessKeyResolveNotFound = "not_found"
	accessKeyResolveDenied   = "denied"
)

// errAccessKeyMiss 是快照内的「未命中」：各判定点把对应的不存在或条件不满足就地转换为它，快照返回后统一
// 改写为 ErrAccessKeyNotFound 并计数。其他错误原样返回。
var errAccessKeyMiss = errors.New("访问密钥未命中")

// ResolvedAccessKey 是 ResolveAccessKey 的结果（apigw 校验签名并签发应用主体令牌所需的全部信息）。
type ResolvedAccessKey struct {
	TenantID uuid.UUID
	// AccessKeyRef 是本次解析到的密钥行 ID，供后续核对权属和有效期。
	AccessKeyRef string
	// App 为应用（显示名、白名单、限流）。
	App *App
	// Secret 为 SK 明文（UTF-8 字节）。
	Secret []byte
	// RoleCodes 为应用的角色编码（升序）。
	RoleCodes []string
	// Scopes 为权限范围；应用未收窄时为 ["*"]。
	Scopes []string
	// Scope 为合成后的数据范围（部门类按负责人部门计算）。
	Scope ComposedScope
	// ExpireAt 为访问密钥的过期时间；nil 表示长期有效。
	ExpireAt *time.Time
}

// AccessKeyResolverDeps 是 AK 解析的依赖。
type AccessKeyResolverDeps struct {
	Tx          Transactor
	Tenants     TenantReader
	Features    *FeatureGate
	Apps        AppRepo
	Keys        AccessKeyRepo
	Roles       RoleRepo
	Users       UserRepo
	Departments DepartmentRepo
	Sealer      SecretSealer
	Composer    *DataScopeComposer
	// Metrics 为 nil 时不记录。
	Metrics AccessKeyMetrics
	Clock   Clock
}

// AccessKeyResolver 实现 ResolveAccessKey：只放行 apigw，按结果计数，未命中统一 ErrAccessKeyNotFound。
type AccessKeyResolver struct {
	d     AccessKeyResolverDeps
	state appStateReader
}

// NewAccessKeyResolver 创建 AK 解析。
func NewAccessKeyResolver(d AccessKeyResolverDeps) *AccessKeyResolver {
	return &AccessKeyResolver{
		d: d, state: appStateReader{roles: d.Roles, users: d.Users, departments: d.Departments},
	}
}

// Resolve 按 AK 解析应用授权信息与 SK 明文。
//
// 调用方必须是服务主体 apigw，否则 PERMISSION_DENIED（server 白名单之后的第二道防线）。AK 格式不符、租户不存在 / 为平台租户 /
// 已停用 / 未开通 open_api、密钥不存在或已过期、应用不存在或已禁用、负责人已删除或无效时统一返回 ErrAccessKeyNotFound；
// 这些判定在同一只读快照（REPEATABLE READ）中完成。SK 在快照之外解密，解密失败原样返回（不伪装为未命中、不计数）。
func (r *AccessKeyResolver) Resolve(ctx context.Context, accessKeyID string) (*ResolvedAccessKey, error) {
	if p, ok := principal.From(ctx); !ok || p.Type != principal.TypeService || p.ID != AccessKeyResolverService {
		r.record(accessKeyResolveDenied)
		return nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "只有 apigw 可以解析访问密钥")
	}
	tid, ok := ParseAccessKeyID(accessKeyID)
	if !ok {
		return nil, r.miss()
	}
	var (
		out *ResolvedAccessKey
		key *AccessKey
	)
	err := r.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		var err error
		out, key, err = r.read(ctx, tid, accessKeyID)
		return err
	})
	if errors.Is(err, errAccessKeyMiss) {
		return nil, r.miss()
	}
	if err != nil {
		return nil, err
	}
	// 解密失败原样返回：SecretSealer 的错误已带「解密访问密钥 SK」上下文。
	if out.Secret, err = r.d.Sealer.OpenSecret(ctx, tid, key.ID, key.SecretCipher); err != nil {
		return nil, err
	}
	r.record(accessKeyResolveFound)
	return out, nil
}

// read 在快照内读取租户、密钥、应用与应用全貌并组装结果（不含 SK）；返回的密钥带密文。
func (r *AccessKeyResolver) read(ctx context.Context, tid uuid.UUID, accessKeyID string,
) (*ResolvedAccessKey, *AccessKey, error) {
	if err := r.checkTenant(ctx, tid); err != nil {
		return nil, nil, err
	}
	k, err := r.d.Keys.GetAccessKeyByAKID(ctx, tid, accessKeyID)
	if err != nil {
		return nil, nil, missIf(err, ErrAccessKeyNotFound)
	}
	if !k.Valid(r.d.Clock.Now()) {
		return nil, nil, errAccessKeyMiss
	}
	a, err := r.d.Apps.GetApp(ctx, tid, k.AppID, LockNone)
	if err != nil {
		return nil, nil, missIf(err, ErrAppNotFound)
	}
	if a.State != AppStateActive {
		return nil, nil, errAccessKeyMiss
	}
	st, err := r.state.load(ctx, a, nil, true)
	if err != nil {
		return nil, nil, err
	}
	if st.owner == nil || !st.owner.Active() {
		return nil, nil, errAccessKeyMiss
	}
	return r.resolved(ctx, st, k), k, nil
}

// checkTenant 判定租户可以使用 AK：存在、不是平台租户、正常状态且开通 open_api，否则未命中。
func (r *AccessKeyResolver) checkTenant(ctx context.Context, tid uuid.UUID) error {
	t, err := r.d.Tenants.GetTenant(ctx, tid)
	if err != nil {
		return missIf(err, ErrTenantNotFound)
	}
	if t.IsPlatform || tid == PlatformTenantID || !t.Active() ||
		!slices.Contains(r.d.Features.TenantFeatures(t), FeatureOpenAPI) {
		return errAccessKeyMiss
	}
	return nil
}

// resolved 组装解析结果：角色编码升序、未收窄时 scopes 为 ["*"]、数据范围按负责人部门合成（收窄时记指标）。
func (r *AccessKeyResolver) resolved(ctx context.Context, st *appState, k *AccessKey) *ResolvedAccessKey {
	codes := make([]string, len(st.roles))
	for i, role := range st.roles {
		codes[i] = role.Code
	}
	slices.Sort(codes)
	scopes := slices.Clone(st.app.Scopes)
	if len(scopes) == 0 {
		scopes = []string{"*"}
	}
	return &ResolvedAccessKey{
		TenantID: st.app.TenantID, AccessKeyRef: k.ID.String(), App: st.app, RoleCodes: codes, Scopes: scopes,
		Scope:    r.d.Composer.Compose(ctx, "app:"+st.app.ID.String(), st.scopeInput()),
		ExpireAt: k.ExpireAt,
	}
}

// miss 记录未命中并返回 ErrAccessKeyNotFound。
func (r *AccessKeyResolver) miss() error {
	r.record(accessKeyResolveNotFound)
	return ErrAccessKeyNotFound
}

// record 记录解析结果（Metrics 为 nil 时不记录）。
func (r *AccessKeyResolver) record(result string) {
	if r.d.Metrics != nil {
		r.d.Metrics.AccessKeyResolved(result)
	}
}

// missIf 把该次读取的「不存在」（notFound）转换为未命中，其他错误原样返回。
func missIf(err, notFound error) error {
	if errors.Is(err, notFound) {
		return errAccessKeyMiss
	}
	return err
}
