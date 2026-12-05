package server

import (
	"net/http"

	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/linxin2429/Starling/api"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// docsTitle 是北向 OpenAPI 文档与 Swagger UI 的标题。
const docsTitle = "Starling API"

// registerDocs 是 OpenAPI 聚合与 Swagger UI 的装配钩子（T5，设计第 8.7 节）：features.api_docs 为 true 时，启动时合并
// 已登记服务的 OpenAPI 文档（合并失败即启动失败）并缓存，在北向注册 /docs/openapi.json 与 /docs/；为 false 时不注册。
func registerDocs(w *wireCtx) ([]app.Component, error) {
	if !w.cfg.Features.APIDocs {
		return nil, nil
	}
	doc, err := service.MergeOpenAPI(api.OpenAPIFS(), protoregistry.GlobalFiles, backends(), w.routes,
		service.OpenAPIInfo{Title: docsTitle, Version: buildinfo.Get().Version})
	if err != nil {
		return nil, err
	}
	ew := w.errors
	w.stages.docs = func(mux *http.ServeMux) error {
		service.RegisterDocs(mux, docsTitle, doc, ew)
		return nil
	}
	return nil, nil
}
