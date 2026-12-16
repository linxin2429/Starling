package authn

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/linxin2429/Starling/pkg/principal"
)

// VerifierKeyConfig 是内部主体令牌校验方的单把公钥及其签发策略（ADR-0027）。
// 校验方只配置公钥：私钥只由签发方（apigw、需要服务身份的服务）持有，校验方配置中出现私钥一律拒绝。
type VerifierKeyConfig struct {
	// PublicKey 为 PKIX PEM 公钥。
	PublicKey string `koanf:"public_key" secret:"optional"`
	// Service 为持有对应私钥的签发方服务名。
	Service string `koanf:"service"`
	// PrincipalTypes 为该 kid 允许签发的主体类型：user、app、service、device。
	PrincipalTypes []string `koanf:"principal_types"`
}

// NewVerifierKeys 按「kid → 公钥与策略」配置构造只验签的密钥集与 kid 策略，供 NewPrincipalTokenVerifier
// 与 WithKeyPolicies 使用。配置为空、kid 重复、出现私钥、主体类型非法时返回错误。
func NewVerifierKeys(cfg map[string]VerifierKeyConfig) (*KeySet, map[string]KeyPolicy, error) {
	if len(cfg) == 0 {
		return nil, nil, errors.New("authn: 内部令牌校验方至少需要一把公钥")
	}
	kids := make([]string, 0, len(cfg))
	for kid := range cfg {
		kids = append(kids, kid)
	}
	sort.Strings(kids) // 错误信息与 JWKS 顺序稳定
	keys := make([]PublicKey, 0, len(cfg))
	policies := make(map[string]KeyPolicy, len(cfg))
	for _, kid := range kids {
		kc := cfg[kid]
		if strings.Contains(kc.PublicKey, "PRIVATE KEY") {
			return nil, nil, fmt.Errorf("authn: kid %q 配置了私钥，校验方只能配置公钥", kid)
		}
		pub, err := ParsePublicKeyPEM(kid, []byte(kc.PublicKey))
		if err != nil {
			return nil, nil, fmt.Errorf("authn: kid %q: %w", kid, err)
		}
		kp, err := keyPolicy(kc)
		if err != nil {
			return nil, nil, fmt.Errorf("authn: kid %q: %w", kid, err)
		}
		keys = append(keys, pub)
		policies[kid] = kp
	}
	ks, err := NewKeySet(nil, keys...)
	if err != nil {
		return nil, nil, err
	}
	return ks, policies, nil
}

func keyPolicy(kc VerifierKeyConfig) (KeyPolicy, error) {
	if kc.Service == "" || len(kc.PrincipalTypes) == 0 {
		return KeyPolicy{}, errors.New("service 与 principal_types 不能为空")
	}
	kp := KeyPolicy{Service: kc.Service}
	for _, name := range kc.PrincipalTypes {
		t, ok := principal.ParseType(name)
		if !ok {
			return KeyPolicy{}, fmt.Errorf("未知的主体类型 %q", name)
		}
		if !slices.Contains(kp.Types, t) {
			kp.Types = append(kp.Types, t)
		}
	}
	return kp, nil
}
