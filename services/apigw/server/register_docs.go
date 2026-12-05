package server

import "github.com/linxin2429/Starling/pkg/app"

// registerDocs 是 OpenAPI 聚合与 Swagger UI 的装配钩子（T5 替换，设计第 8.7 节）。T1 的桩不注册 /docs/。
func registerDocs(*wireCtx) ([]app.Component, error) { return nil, nil }
