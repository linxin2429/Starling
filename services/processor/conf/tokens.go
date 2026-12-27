package conf

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/authn"
)

// PrincipalTokenConfig 将入站签发策略限定为 apigw。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	Keys                       map[string]authn.VerifierKeyConfig `koanf:"keys"`
	TrustedClientInfoIssuers   []string                           `koanf:"trusted_client_info_issuers"`
}

// ServiceKey 是经 *_FILE 注入的一把服务私钥。
type ServiceKey struct {
	PrivateKey string `koanf:"private_key" secret:"optional"`
}

// ServiceTokenConfig 选择调用 product、scheduler 与 script-runner 的签名密钥。
type ServiceTokenConfig struct {
	Active string                `koanf:"active"`
	Keys   map[string]ServiceKey `koanf:"keys"`
}

// SigningKeys 构造只用于服务身份的签名密钥集。
func (s ServiceTokenConfig) SigningKeys() (*authn.KeySet, error) {
	pattern := regexp.MustCompile("^[a-z0-9]{1,32}$")
	keys := authn.KeySetConfig{Active: s.Active}
	for _, kid := range slices.Sorted(maps.Keys(s.Keys)) {
		if !pattern.MatchString(kid) {
			return nil, errors.New("service_token 的 kid 必须为小写字母和数字")
		}
		keys.Keys = append(keys.Keys, authn.KeyConfig{ID: kid, PrivateKey: s.Keys[kid].PrivateKey})
	}
	return authn.NewKeySetFromConfig(keys)
}

func (c Config) validateTokens() error {
	pt := c.PrincipalToken
	if pt.Issuer == "" || pt.Audience != authn.DefaultPrincipalTokenConfig().Audience ||
		pt.TTL <= 0 || pt.TTL > time.Minute || pt.Leeway < 0 {
		return errors.New("principal_token 需要签发方、iot-internal 受众、至多一分钟有效期与非负时钟容差")
	}
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		return fmt.Errorf("principal_token.keys: %w", err)
	}
	if !slices.Equal(pt.TrustedClientInfoIssuers, []string{"apigw"}) {
		return errors.New("principal_token.trusted_client_info_issuers 只允许 apigw")
	}
	for _, key := range pt.Keys {
		if key.Service != "apigw" {
			return errors.New("principal_token.keys 只允许 apigw 签发")
		}
	}
	if _, err := c.ServiceToken.SigningKeys(); err != nil {
		return fmt.Errorf("service_token: %w", err)
	}
	if _, dev := c.ServiceToken.Keys["processordev1"]; dev && c.App.StrictSecrets() {
		return errors.New("service_token 在预发布或生产环境不能使用 processordev1")
	}
	return nil
}
