package api_test

import (
	"encoding/json"
	"io/fs"
	"testing"

	"github.com/linxin2429/Starling/api"
)

// TestOpenAPIFS 校验内嵌文档以 gen/openapi 为根，按 proto 文件路径可读，且是合法 JSON。
func TestOpenAPIFS(t *testing.T) {
	t.Parallel()
	fsys := api.OpenAPIFS()
	raw, err := fs.ReadFile(fsys, "iot/iam/v1/user_service.swagger.json")
	if err != nil {
		t.Fatalf("读取 user_service.swagger.json: %v", err)
	}
	var doc struct {
		Swagger string         `json:"swagger"`
		Paths   map[string]any `json:"paths"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("解析 user_service.swagger.json: %v", err)
	}
	if doc.Swagger != "2.0" || len(doc.Paths) == 0 {
		t.Fatalf("文档内容不符合预期：swagger=%q，paths=%d", doc.Swagger, len(doc.Paths))
	}
	if _, err := fs.Stat(fsys, "gen/openapi"); err == nil {
		t.Fatal("OpenAPIFS 的根应为 gen/openapi，而不是 api 模块根目录")
	}
}
