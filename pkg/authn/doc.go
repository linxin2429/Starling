// Package authn 实现平台的认证原语：
//
//   - 用户访问令牌：Ed25519（EdDSA）签名的 JWT，带 kid 支持密钥轮换（SEC-40），声明见 UserClaims；
//     iam 用 UserTokenIssuer 签发，apigw 用 UserTokenVerifier 校验，公钥经 JWKS 发布（KeySet.JWKS、JWKSHandler）
//     并由 RemoteJWKS 远程拉取缓存；
//   - 内部主体令牌：apigw 认证后把调用主体签为约 60 秒有效的令牌，经 gRPC metadata x-iot-principal 在服务间传递；
//     PrincipalTokenVerifier 实现 grpcx.TokenVerifier，ServiceTokenSource 实现 grpcx.TokenSource（服务身份令牌）；
//   - AK/SK 请求签名：AKSKSigner 为请求签名，AKSKVerifier 校验签名、5 分钟时间窗并用 NonceStore 防重放（SEC-42）。
//
// 两类 JWT 用不同的 typ 头（at+jwt 与 iot-principal+jwt）与受众区分，校验时强制检查，防止互相冒用。
// 认证失败返回 iot.authn.v1.AuthnErrorReason 中定义的错误（ErrTokenInvalid 等），类别均为 UNAUTHENTICATED；
// 服务装配时调用 RegisterMessages 注册这些错误的英文消息。
//
// 设备侧的签名（MQTT 口令、HTTP/CoAP 令牌）不在本包范围内，见 protocol 模块。
package authn
