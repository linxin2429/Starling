// Package server 总装通知控制面与独立的外发执行单元。
package server

import (
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/conf"
)

func serviceSigner(cfg *conf.Config, service string, clk clock.Clock) (*authn.ServiceTokenSource, error) {
	keys, err := cfg.ServiceToken.SigningKeys()
	if err != nil {
		return nil, err
	}
	pt := cfg.PrincipalToken.PrincipalTokenConfig
	issuer, err := authn.NewPrincipalTokenIssuer(pt, keys, clk, idgen.V7{})
	if err != nil {
		return nil, err
	}
	return authn.NewServiceTokenSource(issuer, service, pt.TTL/3)
}
