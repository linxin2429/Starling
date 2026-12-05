package server

import (
	"net/http"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// registerAKSK 是 AK/SK 认证的装配钩子（T3 替换，设计第 5.2 节）。T1 的桩拒绝全部 AK/SK 请求（UNAUTHENTICATED）。
func registerAKSK(w *wireCtx) ([]app.Component, error) {
	w.stages.accessKeys = accessKeysDisabled{}
	return nil, nil
}

// accessKeysDisabled 是 service.AccessKeyAuthenticator 的桩。
type accessKeysDisabled struct{}

// Authenticate 实现 service.AccessKeyAuthenticator：一律返回 UNAUTHENTICATED。
func (accessKeysDisabled) Authenticate(*http.Request, biz.Route) (*principal.Principal, error) {
	return nil, biz.ErrUnauthenticated
}
