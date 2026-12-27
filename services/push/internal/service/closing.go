// Package service 处理实时端点的边界校验、协议编解码、握手及会话读写。
package service

import (
	"net/http"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// ErrorWriter 为 HTTP 与两种流式传输配置同一组中英文消息。
func ErrorWriter() httpx.ErrorWriter {
	c := errorx.NewCatalog()
	authn.RegisterMessages(c)
	c.Register(errorx.LangEnUS, map[string]string{
		errorx.ReasonInvalidArgument:     "Invalid request",
		errorx.ReasonRouteNotFound:       "Route not found",
		errorx.ReasonMethodNotAllowed:    "Method not allowed",
		errorx.ReasonRequestBodyTooLarge: "Request body is too large",
		errorx.ReasonUnauthenticated:     "Authentication required",
		errorx.ReasonPermissionDenied:    "Permission denied",
		errorx.ReasonTenantMismatch:      "Tenant override is not supported",
		errorx.ReasonConflict:            "The request conflicts with another request",
		errorx.ReasonQuotaExceeded:       "Quota exceeded",
		errorx.ReasonRateLimited:         "Too many requests",
		errorx.ReasonUnavailable:         "Service temporarily unavailable",
		errorx.ReasonInternal:            "Internal server error",
		biz.ErrDisabled.Reason():         "Tenant is disabled",
		biz.ErrSessionMismatch.Reason():  "The token belongs to another session",
		biz.ErrSlow.Reason():             "The client cannot keep up with updates",
	})
	return httpx.ErrorWriter{Catalog: c, Domain: "push.iot"}
}

type codec struct {
	catalog   *errorx.Catalog
	languages []string
}

func codecFor(r *http.Request, catalog *errorx.Catalog) codec {
	langs := errorx.ParseAcceptLanguage(r.Header.Get("Accept-Language"), grpcx.SupportedLanguages...)
	if len(langs) == 0 {
		langs = []string{errorx.LangZhCN}
	}
	return codec{catalog, langs}
}

func (c codec) streamError(v biz.Control) *pushv1.StreamError {
	e := errorx.From(v.Err)
	status := e.Code().HTTPStatus()
	if status >= 500 && status != http.StatusServiceUnavailable {
		e = biz.ErrInternal
		status = http.StatusInternalServerError
	}
	return &pushv1.StreamError{
		Code: int32(status), Reason: e.Reason(), Message: c.catalog.Localize(e, c.languages...),
		Metadata: e.Metadata(), Closing: v.Closing, ConnectionId: v.ConnectionID,
	}
}
