package api

import (
	"embed"
	"io/fs"
)

// openapiFiles 内嵌 protoc-gen-openapiv2 生成的全部 *.swagger.json（API-150）。go:embed 不能引用其他模块的目录，
// 所以由 api 模块提供，apigw 据此聚合北向文档（API-151）。
//
//go:embed gen/openapi
var openapiFiles embed.FS

// OpenAPIFS 返回以 gen/openapi 为根的只读文件系统：路径与 proto 文件一一对应，
// 例如 iot/iam/v1/user_service.proto 的文档为 iot/iam/v1/user_service.swagger.json。
func OpenAPIFS() fs.FS {
	sub, err := fs.Sub(openapiFiles, "gen/openapi")
	if err != nil {
		// gen/openapi 是编译期确定的合法路径，fs.Sub 只会在路径非法时出错
		panic(err)
	}
	return sub
}
