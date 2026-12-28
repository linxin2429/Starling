package conf

import (
	"errors"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

// RecoveryModel 仅在核定模型时加载 product 地址和 data 签发身份。
type RecoveryModel struct {
	App            app.Config           `koanf:"app"`
	Product        grpcx.ClientConfig   `koanf:"product"`
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	ServiceToken   ServiceTokenConfig   `koanf:"service_token"`
}

// IsProd 使离线核定沿用生产密钥校验。
func (c RecoveryModel) IsProd() bool { return c.App.IsProd() }

// Validate 核实最小回源参数。
func (c RecoveryModel) Validate() error {
	if c.Product.Target == "" || c.Product.Timeout <= 0 {
		return errors.New("模型核定需要 product 地址和超时")
	}
	cfg := Config{PrincipalToken: c.PrincipalToken, ServiceToken: c.ServiceToken}
	return cfg.validateTokens()
}

// LoadRecoveryModel 其余恢复动作无需安装 product 服务访问凭据。
func LoadRecoveryModel(path string) (RecoveryModel, error) {
	d := DefaultConfig()
	c := RecoveryModel{App: d.App, Product: d.Product, PrincipalToken: d.PrincipalToken}
	err := load(&c, path, conf.WithEnvSections("app", "product", "principal_token", "service_token"))
	return c, err
}
