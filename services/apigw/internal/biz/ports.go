package biz

import (
	"context"

	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件定义 T1 提供的端口（设计第 15 节）；各子领域自有的端口在 <领域>_ports.go 中定义（T2～T4）。

// UserTokenVerifier 校验用户访问令牌：签名（JWKS 缓存的公钥）、typ、iss、aud、kid、exp，以及 iat 存在且 exp − iat 不超过
// user_token.ttl。失败返回 ErrTokenInvalid / ErrTokenExpired（reason 一致即可），JWKS 不可用返回 UNAVAILABLE 类错误。
// data 层以 authn.RemoteJWKS 与 authn.UserTokenVerifier 实现。
type UserTokenVerifier interface {
	Verify(ctx context.Context, token string) (UserToken, error)
}

// UserGuard 是用户令牌通过签名校验之后的状态判定阶段（T2 实现，设计第 5.1、5.4 节）：会话吊销、uv 下限、纪元、
// 本人租户与目标租户的封禁状态，以及代租户（X-Tenant-Id）的校验与主体改写。返回最终的调用主体；
// 判定失败返回对应的领域错误，存储不可用返回 ErrStateUnavailable（fail closed）。
type UserGuard interface {
	Check(ctx context.Context, tok UserToken, req UserRequest) (*principal.Principal, error)
}
