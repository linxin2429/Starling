package data

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// unavailableCodes 是按「iam 或 KMS 不可用」处理的错误类别（对外 503，access_key_resolves 计 unavailable）：
// 后端不可用、内部错误、未知错误、数据丢失，以及超出 iam_internal.timeout 回源预算（iam 卡住）。
var unavailableCodes = []errorx.Code{
	errorx.CodeUnavailable, errorx.CodeInternal, errorx.CodeUnknown, errorx.CodeDataLoss, errorx.CodeDeadlineExceeded,
}

// AccessKeyResolver 以 iam InternalService.ResolveAccessKey 实现 biz.AccessKeyResolver（设计第 8.5 节）：经独立连接
// iam_internal 以 apigw 服务令牌（受众 iot-internal-iam）调用。每次回源的 ctx 与请求解耦（context.WithoutCancel），
// 截止时间取 iam_internal.timeout：grpcx 的 timeout 只作用于没有截止时间的 ctx，而请求链路已带 5s 截止时间，所以由
// 这里显式设置；UNAVAILABLE 的重试（max_attempts）都在这一预算内完成。响应含 SK 明文：不记录日志，错误中不含响应内容。
type AccessKeyResolver struct {
	client  iamv1.InternalServiceClient
	timeout time.Duration
}

var _ biz.AccessKeyResolver = (*AccessKeyResolver)(nil)

// NewAccessKeyResolver 创建回源客户端；conn 为 iam_internal 连接，timeout 为 iam_internal.timeout（回源总预算）。
func NewAccessKeyResolver(conn grpc.ClientConnInterface, timeout time.Duration) (*AccessKeyResolver, error) {
	if conn == nil || timeout <= 0 {
		return nil, errors.New("apigw: AK 回源需要 iam_internal 连接与正数超时")
	}
	return &AccessKeyResolver{client: iamv1.NewInternalServiceClient(conn), timeout: timeout}, nil
}

// ResolveAccessKey 实现 biz.AccessKeyResolver：NOT_FOUND 包装为 biz.ErrAccessKeyNotFound，unavailableCodes 包装为
// biz.ErrResolverUnavailable，响应不合契约（租户、应用 ID、SK、数据范围或白名单非法）返回普通错误。
func (r *AccessKeyResolver) ResolveAccessKey(ctx context.Context, accessKey string) (biz.AccessKeyGrant, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.timeout)
	defer cancel()
	resp, err := r.client.ResolveAccessKey(ctx, &iamv1.ResolveAccessKeyRequest{AccessKeyId: accessKey})
	switch {
	case err == nil:
	case errorx.IsCode(err, errorx.CodeNotFound):
		return biz.AccessKeyGrant{}, fmt.Errorf("%w: %w", biz.ErrAccessKeyNotFound, err)
	case slices.Contains(unavailableCodes, errorx.CodeOf(err)):
		return biz.AccessKeyGrant{}, fmt.Errorf("%w: 调用 iam ResolveAccessKey: %w", biz.ErrResolverUnavailable, err)
	default:
		return biz.AccessKeyGrant{}, fmt.Errorf("调用 iam ResolveAccessKey: %w", err)
	}
	g, err := grantOf(accessKey, resp)
	if err != nil {
		return biz.AccessKeyGrant{}, fmt.Errorf("iam ResolveAccessKey 的响应不合契约: %w", err)
	}
	return g, nil
}

// grantOf 把 ResolveAccessKeyResponse 转换为领域视图。白名单中任一项无法解析时报错，而不是跳过：跳过可能让白名单变空，
// 而空白名单表示「不限制」（fail open）。
func grantOf(accessKey string, resp *iamv1.ResolveAccessKeyResponse) (biz.AccessKeyGrant, error) {
	tenant, err := uuid.Parse(resp.GetTenantId())
	if err != nil {
		return biz.AccessKeyGrant{}, fmt.Errorf("租户 ID 非法: %w", err)
	}
	if _, err := uuid.Parse(resp.GetAppId()); err != nil {
		return biz.AccessKeyGrant{}, fmt.Errorf("应用 ID 非法: %w", err)
	}
	if !validAppIdentity(resp.GetAccessKeyRef(), resp.GetAppRevision()) {
		return biz.AccessKeyGrant{}, errors.New("密钥引用或应用修订非法")
	}
	if resp.GetSecretAccessKey() == "" {
		return biz.AccessKeyGrant{}, errors.New("SK 为空")
	}
	ds := principal.DataScope(resp.GetDataScope())
	if ds < principal.ScopeUnspecified || ds > principal.ScopeCustom {
		return biz.AccessKeyGrant{}, fmt.Errorf("数据范围 %d 非法", resp.GetDataScope())
	}
	allow, err := parseAllowlist(resp.GetIpAllowlist())
	if err != nil {
		return biz.AccessKeyGrant{}, err
	}
	g := biz.AccessKeyGrant{
		AccessKey: accessKey, TenantID: tenant, AppID: resp.GetAppId(), AppName: resp.GetAppDisplayName(),
		AccessKeyRef: resp.GetAccessKeyRef(), AppRevision: resp.GetAppRevision(),
		Secret: biz.SecretKey(resp.GetSecretAccessKey()), Roles: resp.GetRoleCodes(), Scopes: resp.GetScopes(),
		DataScope: ds, OrgIDs: resp.GetDepartmentIds(), IPAllowlist: allow,
	}
	if rl := resp.GetRateLimit(); rl.GetRequestsPerSecond() > 0 {
		burst := int(rl.GetBurst())
		if burst <= 0 {
			burst = int(rl.GetRequestsPerSecond()) // burst = 0 时取 requests_per_second（app_service.proto）
		}
		g.RateLimit = &biz.AppRateLimit{RequestsPerSecond: int(rl.GetRequestsPerSecond()), Burst: burst}
	}
	if resp.GetExpireTime() != nil {
		g.ExpireTime = resp.GetExpireTime().AsTime()
	}
	return g, nil
}

func validAppIdentity(ref string, revision int64) bool {
	// 滚动升级期间旧 iam 可能完全不带这两项，此类解析结果只在旧接口上可用。
	if ref == "" && revision == 0 {
		return true
	}
	key, err := uuid.Parse(ref)
	return err == nil && key != uuid.Nil && key.String() == ref && revision > 0
}

// parseAllowlist 解析 CIDR（或单个 IP，取 /32、/128）并清零主机位；IPv4 映射地址先 Unmap。
func parseAllowlist(items []string) ([]netip.Prefix, error) {
	if len(items) == 0 {
		return nil, nil
	}
	out := make([]netip.Prefix, 0, len(items))
	for i, s := range items {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			a, aerr := netip.ParseAddr(s)
			if aerr != nil || a.Zone() != "" {
				return nil, fmt.Errorf("ip_allowlist[%d] 无法解析: %w", i, err)
			}
			p = netip.PrefixFrom(a, a.BitLen())
		}
		if a := p.Addr(); a.Is4In6() {
			bits := p.Bits() - 96
			if bits < 0 {
				return nil, fmt.Errorf("ip_allowlist[%d] 的 IPv4 映射前缀长度非法", i)
			}
			p = netip.PrefixFrom(a.Unmap(), bits)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}
