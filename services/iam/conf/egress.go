package conf

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

// EgressName 是独立出站单元的进程名。
const EgressName = "iam-egress"

// ExternalIdentityConfig 是主单元专用于出站调用的配置。
type ExternalIdentityConfig struct {
	EgressAddr   string `koanf:"egress_addr"`
	KeyID        string `koanf:"key_id"`
	PrincipalKey string `koanf:"principal_key" secret:""`
}

// ObjectStoreConfig 是主单元持有的对象存储身份。
type ObjectStoreConfig struct {
	AccessKey string `koanf:"access_key"`
	SecretKey string `koanf:"secret_key" secret:""`
}

// 引导和维护命令共用主单元的配置文件，只有 serve 同时投影两个身份。
func (c Config) validateDeployment() error {
	if c.Units != "api" {
		return errors.New("iam: 主单元要求 units=api")
	}
	if c.OSS != nil && (c.OSS.AccessKey != "iot-iam" || c.OSS.SecretKey == "") {
		return errors.New("iam: 需要 iot-iam 的独立对象存储凭据")
	}
	id := c.ExternalIdentity
	if id == nil {
		return nil
	}
	if id.KeyID == "" || id.EgressAddr == "" {
		return errors.New("iam: external_identity.key_id 与 egress_addr 不能为空")
	}
	key, err := authn.ParseSigningKeyPEM(id.KeyID, []byte(id.PrincipalKey))
	if err != nil {
		return fmt.Errorf("iam: external_identity.principal_key: %w", err)
	}
	return c.JWT.checkCallerKey(key)
}

func (c JWTConfig) checkCallerKey(key authn.SigningKey) error {
	for kid, jwt := range c.Keys {
		if kid == key.ID {
			return errors.New("iam: 调用方 kid 与 JWT 重复")
		}
		if jwt.PrivateKey != "" {
			k, err := authn.ParseSigningKeyPEM(kid, []byte(jwt.PrivateKey))
			if err != nil {
				return fmt.Errorf("iam: jwt.keys.%s: %w", kid, err)
			}
			if bytes.Equal(k.PrivateKey, key.PrivateKey) {
				return errors.New("iam: 调用方私钥与 JWT 重复")
			}
		}
		if jwt.PublicKey != "" {
			pub, err := authn.ParsePublicKeyPEM(kid, []byte(jwt.PublicKey))
			if err != nil {
				return fmt.Errorf("iam: jwt.keys.%s: %w", kid, err)
			}
			if bytes.Equal(pub.Key, key.Public().Key) {
				return errors.New("iam: 调用方公钥与 JWT 重复")
			}
		}
	}
	return nil
}

// EgressConfig 仅包含运行进程、接收调用和验证专用调用身份所需的字段。
type EgressConfig struct {
	App            app.Config         `koanf:"app"`
	Units          string             `koanf:"units"`
	GRPC           grpcx.ServerConfig `koanf:"grpc"`
	PrincipalToken struct {
		Keys map[string]authn.VerifierKeyConfig `koanf:"keys"`
	} `koanf:"principal_token"`
}

// IsProd 使开发公钥检查也适用于出站单元。
func (c EgressConfig) IsProd() bool { return c.App.IsProd() }

// Validate 轮换期间可同时登记同一签发方的新旧公钥（ADR-0027）。
func (c EgressConfig) Validate() error {
	if c.Units != "egress" || c.App.Name != EgressName || c.GRPC.Addr == "" || c.App.Admin.Addr == "" {
		return errors.New("iam-egress: 检查 units、app.name 和两个监听地址")
	}
	for _, key := range c.PrincipalToken.Keys {
		if key.Service != Name || len(key.PrincipalTypes) != 1 || key.PrincipalTypes[0] != "service" {
			return errors.New("iam-egress: 仅接受 iam 的 service 身份")
		}
	}
	_, _, err := authn.NewVerifierKeys(c.PrincipalToken.Keys)
	return errors.Join(c.App.Validate(), err)
}

// ServeUnit 在加载任何业务凭据前按统一配置优先级选择进程。
func ServeUnit(path string, opts ...conf.Option) (string, error) {
	selector := struct {
		Units string `koanf:"units"`
	}{Units: "api"}
	if err := load(&selector, path, append(opts, conf.WithEnvSections("units"))...); err != nil {
		return "", err
	}
	if selector.Units != "api" && selector.Units != "egress" {
		return "", errors.New("iam: units 须为 api 或 egress")
	}
	return selector.Units, nil
}

// LoadEgress 不读取主单元默认配置，拒绝未知字段及任何额外的凭据。
func LoadEgress(path string, opts ...conf.Option) (EgressConfig, error) {
	cfg := EgressConfig{App: app.DefaultConfig(EgressName), GRPC: grpcx.DefaultServerConfig()}
	if err := load(&cfg, path, append(opts, conf.WithStrictKeys())...); err != nil {
		return EgressConfig{}, err
	}
	return cfg, nil
}
