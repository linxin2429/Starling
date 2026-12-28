package service

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/httpx"
)

// docFilesFixture 构造两个合成 proto 文件：doctest/a.proto（服务 A：用户专用的 Get、匿名 Login；未登记的 Hidden；
// 单例服务 S：路由模板只匹配字面量的 Get、Update（嵌套字段 my_account.name）与 Change；Bad：字面量变量的字段不存在）与
// doctest/b.proto（服务 B：未声明主体类型的 List；只接受 SERVICE 主体的 C；Dup：路径骨架与 A.Get 相同）。
func docFilesFixture(t *testing.T) *protoregistry.Files {
	t.Helper()
	userOnly := &commonv1.AuthRule{
		Permission: "d:a:read", PrincipalTypes: []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_USER},
	}
	post := func(path string) *annotations.HttpRule {
		return &annotations.HttpRule{Pattern: &annotations.HttpRule_Post{Post: path}, Body: "*"}
	}
	patch := func(path, body string) *annotations.HttpRule {
		return &annotations.HttpRule{Pattern: &annotations.HttpRule_Patch{Patch: path}, Body: body}
	}
	withInput := func(m *descriptorpb.MethodDescriptorProto, typ string) *descriptorpb.MethodDescriptorProto {
		m.InputType = proto.String(".doctest." + typ)
		return m
	}
	file := func(name string, services ...*descriptorpb.ServiceDescriptorProto) *descriptorpb.FileDescriptorProto {
		return &descriptorpb.FileDescriptorProto{
			Name: proto.String(name), Package: proto.String("doctest"), Syntax: proto.String("proto3"),
			Dependency: []string{"google/protobuf/empty.proto"}, Service: services,
		}
	}
	a := file("doctest/a.proto",
		service("A",
			rpc("Get", methodOptions(userOnly, get("/api/v1/{name=as/*}"))),
			rpc("Login", methodOptions(&commonv1.AuthRule{AllowAnonymous: true}, post("/api/v1/as:login"))),
		),
		service("Hidden", rpc("Get", methodOptions(userOnly, get("/api/v1/hidden")))),
		service("S",
			withInput(rpc("Get", methodOptions(userOnly, get("/api/v1/{name=account}"))), "NameReq"),
			withInput(rpc("Update", methodOptions(userOnly, patch("/api/v1/{my_account.name=account}", "my_account"))),
				"UpdateReq"),
			withInput(rpc("Change", methodOptions(userOnly, post("/api/v1/{name=account}:change"))), "NameReq"),
		),
		service("Bad", withInput(rpc("Get", methodOptions(userOnly, get("/api/v1/{nope=other}"))), "NameReq")),
	)
	a.MessageType = []*descriptorpb.DescriptorProto{
		message("Msg"),
		message("NameReq", scalar("name", 1, false, false)),
		message("Acct", scalar("name", 1, false, false)),
		message("UpdateReq", &descriptorpb.FieldDescriptorProto{
			Name: proto.String("my_account"), Number: proto.Int32(1), // JSON 名由描述符推导为 myAccount
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type:  descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".doctest.Acct"),
		}),
	}
	b := file("doctest/b.proto",
		service("B", rpc("List", methodOptions(&commonv1.AuthRule{Permission: "d:b:read"}, get("/api/v1/bs")))),
		service("C", rpc("Get", methodOptions(&commonv1.AuthRule{
			Permission:     "d:c:read",
			PrincipalTypes: []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE},
		}, get("/api/v1/cs")))),
		service("Dup", rpc("Get", methodOptions(userOnly, get("/api/v1/as/{a}")))),
	)
	files := new(protoregistry.Files)
	for _, fdp := range []*descriptorpb.FileDescriptorProto{a, b} {
		fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
		require.NoError(t, err)
		require.NoError(t, files.RegisterFile(fd))
	}
	return files
}

type jsonObj = map[string]any

func operation(id string, params ...jsonObj) jsonObj {
	op := jsonObj{"operationId": id, "responses": jsonObj{"200": jsonObj{"description": "成功"}}}
	if len(params) > 0 {
		list := make([]any, 0, len(params))
		for _, p := range params {
			list = append(list, p)
		}
		op["parameters"] = list
	}
	return op
}

func param(name, in string) jsonObj {
	return jsonObj{"name": name, "in": in, "required": in != "query", "type": "string"}
}

func securityDefs() jsonObj {
	return jsonObj{
		SecurityBearer:    jsonObj{"type": "apiKey", "name": "Authorization", "in": "header"},
		SecurityAccessKey: jsonObj{"type": "apiKey", "name": "X-Iot-AccessKey", "in": "header"},
	}
}

// swaggerA 与 swaggerB 是 protoc-gen-openapiv2 形态的合成文档（路径已按 expand_slashed_path_patterns 展开；只匹配字面量
// 的变量展开后没有占位符，生成器仍输出其路径参数）。
func swaggerA() jsonObj {
	return jsonObj{
		"swagger": "2.0", "info": jsonObj{"title": "a", "version": "v1"},
		"tags":     []any{jsonObj{"name": "A", "description": "服务 A"}, jsonObj{"name": "Hidden"}},
		"consumes": []any{"application/json"}, "produces": []any{"application/json"},
		"paths": jsonObj{
			"/api/v1/as/{a}":   jsonObj{"get": operation("A_Get", param("a", "path"))},
			"/api/v1/as:login": jsonObj{"post": operation("A_Login", param("body", "body"))},
			"/api/v1/hidden":   jsonObj{"get": operation("Hidden_Get")},
			"/api/v1/account": jsonObj{
				"get":   operation("S_Get", param("name", "path"), param("readMask", "query")),
				"patch": operation("S_Update", param("myAccount.name", "path"), param("myAccount", "body")),
			},
			"/api/v1/account:change": jsonObj{"post": operation("S_Change", param("name", "path"))},
			"/api/v1/other":          jsonObj{"get": operation("Bad_Get", param("nope", "path"))},
		},
		"definitions":         jsonObj{"doctest.Thing": jsonObj{"type": "object"}, "doctest.HiddenOnly": jsonObj{}},
		"securityDefinitions": securityDefs(),
		"security":            []any{jsonObj{SecurityBearer: []any{}}},
	}
}

func swaggerB() jsonObj {
	return jsonObj{
		"swagger": "2.0", "info": jsonObj{"title": "b", "version": "v1"},
		"tags":     []any{jsonObj{"name": "B", "description": "服务 B"}, jsonObj{"name": "C"}},
		"consumes": []any{"application/json"}, "produces": []any{"application/json"},
		"paths": jsonObj{
			"/api/v1/bs": jsonObj{"get": operation("B_List")},
			"/api/v1/cs": jsonObj{"get": operation("C_Get")},
		},
		"definitions":         jsonObj{"doctest.Thing": jsonObj{"type": "object"}},
		"securityDefinitions": securityDefs(),
		"security":            []any{jsonObj{SecurityBearer: []any{}}},
	}
}

func docFS(t *testing.T, docs map[string]jsonObj) fstest.MapFS {
	t.Helper()
	fsys := fstest.MapFS{}
	for path, d := range docs {
		raw, err := json.Marshal(d)
		require.NoError(t, err)
		fsys[path] = &fstest.MapFile{Data: raw}
	}
	return fsys
}

func path(doc jsonObj, p string) jsonObj { return doc["paths"].(jsonObj)[p].(jsonObj) }

// mergeFixture 以 services 登记合成服务（每个服务一个 BackendSpec 项），按 mutate 修改合成文档后合并。
func mergeFixture(t *testing.T, services []string, mutate func(a, b jsonObj)) ([]byte, error) {
	t.Helper()
	files := docFilesFixture(t)
	b := BackendSpec{Name: "d", Audience: "aud"}
	for _, s := range services {
		b.Services = append(b.Services, ServiceSpec{FullName: protoreflect.FullName("doctest." + s), Register: noopRegister})
	}
	specs := []BackendSpec{b}
	routes, err := BuildRoutesFrom(files, specs)
	if err != nil {
		return nil, err
	}
	a, bDoc := swaggerA(), swaggerB()
	if mutate != nil {
		mutate(a, bDoc)
	}
	docs := map[string]jsonObj{"doctest/a.swagger.json": a, "doctest/b.swagger.json": bDoc}
	return MergeOpenAPI(docFS(t, docs), files, specs, routes, OpenAPIInfo{Title: "T", Version: "v9"})
}

func TestMergeOpenAPI(t *testing.T) {
	t.Parallel()
	raw, err := mergeFixture(t, []string{"A", "B"}, nil)
	require.NoError(t, err)
	var doc struct {
		Swagger             string                                `json:"swagger"`
		Info                jsonObj                               `json:"info"`
		Tags                []swaggerTag                          `json:"tags"`
		Paths               map[string]map[string]json.RawMessage `json:"paths"`
		Definitions         map[string]json.RawMessage            `json:"definitions"`
		SecurityDefinitions jsonObj                               `json:"securityDefinitions"`
		Security            []map[string][]string                 `json:"security"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	assert.Equal(t, "2.0", doc.Swagger)
	assert.Equal(t, jsonObj{"title": "T", "version": "v9"}, doc.Info)
	assert.Equal(t, []swaggerTag{{Name: "A", Description: "服务 A"}, {Name: "B", Description: "服务 B"}}, doc.Tags,
		"只保留已登记服务的 tag")
	assert.ElementsMatch(t, []string{"/api/v1/as/{a}", "/api/v1/as:login", "/api/v1/bs"}, keys(doc.Paths),
		"未登记服务（Hidden、C）的操作不进入文档")
	assert.Contains(t, doc.SecurityDefinitions, SecurityBearer)
	assert.Contains(t, doc.SecurityDefinitions, SecurityAccessKey)
	assert.Equal(t, []map[string][]string{{SecurityBearer: {}}}, doc.Security)
	assert.Contains(t, doc.Definitions, "doctest.Thing")
	assert.JSONEq(t, errorBodySchema, string(doc.Definitions[errorBodyDefinition]))

	security := map[string]string{
		"A_Get":   `[{"BearerAuth":[]}]`,
		"A_Login": `[]`,
		"B_List":  `[{"BearerAuth":[]},{"AccessKeyAuth":[]}]`,
	}
	for p, item := range doc.Paths {
		for method, rawOp := range item {
			var op struct {
				OperationID string                     `json:"operationId"`
				Security    json.RawMessage            `json:"security"`
				Responses   map[string]json.RawMessage `json:"responses"`
			}
			require.NoError(t, json.Unmarshal(rawOp, &op), "%s %s", method, p)
			assert.JSONEq(t, security[op.OperationID], string(op.Security), op.OperationID)
			assert.JSONEq(t, `{"description":"成功"}`, string(op.Responses["200"]), op.OperationID)
			assert.Contains(t, string(op.Responses["default"]), `"$ref":"#/definitions/ErrorBody"`, op.OperationID)
		}
	}

	again, err := mergeFixture(t, []string{"A", "B"}, nil)
	require.NoError(t, err)
	assert.Equal(t, string(raw), string(again), "合并结果稳定")
}

// TestMergeOpenAPIPathParameters 校验路径参数与占位符一一对应：只匹配字面量的变量（含嵌套字段，按 JSON 名）的路径参数
// 删除，占位符的参数与非路径参数保留，结果为空时省略 parameters。
func TestMergeOpenAPIPathParameters(t *testing.T) {
	t.Parallel()
	raw, err := mergeFixture(t, []string{"A", "B", "S"}, nil)
	require.NoError(t, err)
	var doc struct {
		Paths map[string]map[string]map[string]json.RawMessage `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))

	cases := []struct {
		name, path, method string
		params             []jsonObj // nil 表示省略 parameters
	}{
		{"占位符参数保留", "/api/v1/as/{a}", "get", []jsonObj{param("a", "path")}},
		{"字面量变量删除、查询参数保留", "/api/v1/account", "get", []jsonObj{param("readMask", "query")}},
		{"嵌套字面量变量删除、请求体保留", "/api/v1/account", "patch", []jsonObj{param("myAccount", "body")}},
		{"参数全部删除后省略", "/api/v1/account:change", "post", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			op := doc.Paths[c.path][c.method]
			require.NotNil(t, op)
			if c.params == nil {
				assert.NotContains(t, op, "parameters")
				return
			}
			want, err := json.Marshal(c.params)
			require.NoError(t, err)
			assert.JSONEq(t, string(want), string(op["parameters"]))
		})
	}
}

// TestMergeOpenAPITagDedupe 校验同一服务的同名 tag 内容相同时只保留一个。
func TestMergeOpenAPITagDedupe(t *testing.T) {
	t.Parallel()
	raw, err := mergeFixture(t, []string{"A", "B"}, func(a, _ jsonObj) {
		a["tags"] = append(a["tags"].([]any), jsonObj{"name": "A", "description": "服务 A"})
	})
	require.NoError(t, err)
	var doc struct {
		Tags []swaggerTag `json:"tags"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	assert.Equal(t, []swaggerTag{{Name: "A", Description: "服务 A"}, {Name: "B", Description: "服务 B"}}, doc.Tags)
}

func TestPathSkeleton(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, a, b, want string
	}{
		{"多段模式展开", "/api/v1/{name=users/*}/sessions", "/api/v1/users/{user}/sessions", "/api/v1/users/*/sessions"},
		{
			"字面量模式", "/api/v1/{name=account}:changePassword", "/api/v1/account:changePassword",
			"/api/v1/account:changePassword",
		},
		{"单段变量", "/api/v1/as/{a}", "/api/v1/{name=as/*}", "/api/v1/as/*"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, c.want, pathSkeleton(c.a))
			assert.Equal(t, c.want, pathSkeleton(c.b))
		})
	}
}

// TestErrorBodySchemaMatchesHTTPX 校验文档中的统一错误体定义与 httpx.ErrorBody 的 JSON 字段保持一致：属性集合相同，
// 不带 omitempty 的字段恰好是 required。
func TestErrorBodySchemaMatchesHTTPX(t *testing.T) {
	t.Parallel()
	var schema struct {
		Required   []string                   `json:"required"`
		Properties map[string]json.RawMessage `json:"properties"`
	}
	require.NoError(t, json.Unmarshal([]byte(errorBodySchema), &schema))

	var fields, required []string
	typ := reflect.TypeFor[httpx.ErrorBody]()
	for i := range typ.NumField() {
		name, opts, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
		if name == "" || name == "-" {
			continue
		}
		fields = append(fields, name)
		if !slices.Contains(strings.Split(opts, ","), "omitempty") {
			required = append(required, name)
		}
	}
	assert.ElementsMatch(t, fields, slices.Collect(maps.Keys(schema.Properties)),
		"errorBodySchema.properties 与 httpx.ErrorBody 字段不一致")
	assert.ElementsMatch(t, required, schema.Required, "errorBodySchema.required 与 httpx.ErrorBody 非 omitempty 字段不一致")
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestMergeOpenAPIFailures(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		services []string
		mutate   func(a, b jsonObj)
		want     string
	}{
		"空文档": {mutate: func(_, b jsonObj) { clear(b) }, want: "不是 2.0"},
		"路径与方法重复": {services: []string{"A", "B", "Dup"}, mutate: func(_, b jsonObj) {
			// Dup.Get 的路由 /api/v1/as/{a} 与 A.Get 的 /api/v1/{name=as/*} 展开后路径相同
			b["paths"].(jsonObj)["/api/v1/as/{a}"] = jsonObj{"get": operation("Dup_Get", param("a", "path"))}
		}, want: "路径与方法在合并结果中重复"},
		"同一路由出现两次": {mutate: func(a, _ jsonObj) {
			a["paths"].(jsonObj)["/api/v1/as/{b}"] = jsonObj{"get": operation("A_Get", param("b", "path"))}
		}, want: "在文档中重复"},
		"路径与路由表不一致": {mutate: func(a, _ jsonObj) {
			paths := a["paths"].(jsonObj)
			paths["/api/v1/old/{a}"] = paths["/api/v1/as/{a}"]
			delete(paths, "/api/v1/as/{a}")
		}, want: "路径与路由表"},
		"未知路径参数": {mutate: func(a, _ jsonObj) {
			op := path(a, "/api/v1/as/{a}")["get"].(jsonObj)
			op["parameters"] = append(op["parameters"].([]any), param("x", "path"))
		}, want: "路径参数 x 不在路径 /api/v1/as/{a} 中"},
		"字面量变量的参数名不是 JSON 名": {services: []string{"A", "B", "S"}, mutate: func(a, _ jsonObj) {
			path(a, "/api/v1/account")["patch"].(jsonObj)["parameters"] = []any{param("my_account.name", "path")}
		}, want: "路径参数 my_account.name 不在路径 /api/v1/account 中"},
		"占位符没有路径参数": {mutate: func(a, _ jsonObj) {
			delete(path(a, "/api/v1/as/{a}")["get"].(jsonObj), "parameters")
		}, want: "变量 a 没有对应的路径参数"},
		"parameters 不是数组": {mutate: func(a, _ jsonObj) {
			path(a, "/api/v1/as/{a}")["get"].(jsonObj)["parameters"] = jsonObj{}
		}, want: "解析 parameters"},
		"参数不是对象": {mutate: func(a, _ jsonObj) {
			path(a, "/api/v1/as/{a}")["get"].(jsonObj)["parameters"] = []any{"x"}
		}, want: "解析参数"},
		"字面量变量的字段不存在":  {services: []string{"A", "B", "Bad"}, want: "字段 nope 不在请求消息中"},
		"consumes 不一致": {mutate: func(_, b jsonObj) { b["consumes"] = []any{"text/plain"} }, want: "consumes"},
		"安全方案内容不一致": {mutate: func(_, b jsonObj) {
			b["securityDefinitions"].(jsonObj)[SecurityAccessKey].(jsonObj)["name"] = "X-Other"
		}, want: "securityDefinitions"},
		"操作不是对象": {mutate: func(a, _ jsonObj) { path(a, "/api/v1/as/{a}")["get"] = "x" }, want: "解析操作"},
		"responses 不是对象": {mutate: func(a, _ jsonObj) {
			path(a, "/api/v1/as/{a}")["get"].(jsonObj)["responses"] = []any{}
		}, want: "解析 responses"},
		"同名 tag 不同": {mutate: func(a, _ jsonObj) {
			a["tags"] = append(a["tags"].([]any), jsonObj{"name": "A", "description": "另一个 A"})
		}, want: "同名 tag 不同"},
		"同名定义内容不同": {mutate: func(_, b jsonObj) {
			b["definitions"].(jsonObj)["doctest.Thing"] = jsonObj{"type": "string"}
		}, want: "同名定义内容不同"},
		"定义名与统一错误体冲突": {mutate: func(a, _ jsonObj) {
			a["definitions"].(jsonObj)[errorBodyDefinition] = jsonObj{}
		}, want: "统一错误体冲突"},
		"缺少安全方案": {mutate: func(a, _ jsonObj) {
			delete(a["securityDefinitions"].(jsonObj), SecurityAccessKey)
		}, want: "缺少安全方案"},
		"安全方案不一致": {mutate: func(_, b jsonObj) {
			delete(b["securityDefinitions"].(jsonObj), SecurityAccessKey)
		}, want: "securityDefinitions"},
		"默认 security 不一致": {mutate: func(_, b jsonObj) {
			b["security"] = []any{jsonObj{SecurityAccessKey: []any{}}}
		}, want: "securityDefinitions"},
		"produces 不一致": {mutate: func(_, b jsonObj) { b["produces"] = []any{"text/plain"} }, want: "produces"},
		"未知顶层字段":       {mutate: func(a, _ jsonObj) { a["host"] = "example.com" }, want: "解析文档"},
		"swagger 版本":   {mutate: func(a, _ jsonObj) { a["swagger"] = "3.0" }, want: "不是 2.0"},
		"未知路径项字段": {mutate: func(a, _ jsonObj) {
			path(a, "/api/v1/as/{a}")["parameters"] = []any{}
		}, want: "不支持的路径项字段"},
		"缺少 operationId": {mutate: func(a, _ jsonObj) {
			delete(path(a, "/api/v1/as/{a}")["get"].(jsonObj), "operationId")
		}, want: "operationId"},
		"已登记服务的未知操作": {mutate: func(a, _ jsonObj) {
			path(a, "/api/v1/as/{a}")["get"].(jsonObj)["operationId"] = "A_Nope"
		}, want: "不对应已登记服务的方法"},
		"方法与路由表不一致": {mutate: func(a, _ jsonObj) {
			p := path(a, "/api/v1/as/{a}")
			p["post"] = p["get"]
			delete(p, "get")
		}, want: "方法与路由表"},
		"路由不在文档中": {mutate: func(a, _ jsonObj) {
			delete(a["paths"].(jsonObj), "/api/v1/as:login")
		}, want: "不在生成的 OpenAPI 文档中"},
		"已有 default 响应": {mutate: func(a, _ jsonObj) {
			path(a, "/api/v1/as/{a}")["get"].(jsonObj)["responses"].(jsonObj)["default"] = jsonObj{}
		}, want: "default"},
		"只接受 SERVICE 主体": {services: []string{"A", "B", "C"}, want: "北向无可用的认证方式"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			services := c.services
			if services == nil {
				services = []string{"A", "B"}
			}
			_, err := mergeFixture(t, services, c.mutate)
			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

func TestMergeOpenAPIUnknownService(t *testing.T) {
	t.Parallel()
	files := docFilesFixture(t)
	specs := []BackendSpec{{Name: "d", Audience: "aud", Services: []ServiceSpec{
		{FullName: "doctest.A", Register: noopRegister},
	}}}
	routes, err := BuildRoutesFrom(files, specs)
	require.NoError(t, err)
	fsys := docFS(t, map[string]jsonObj{"doctest/a.swagger.json": swaggerA()})

	cases := map[string]struct {
		specs []BackendSpec
		want  string
	}{
		"服务不存在": {
			specs: []BackendSpec{{Name: "d", Audience: "aud", Services: []ServiceSpec{{FullName: "doctest.Missing"}}}},
			want:  "不在 proto 注册表中",
		},
		"不是服务": {
			specs: []BackendSpec{{Name: "d", Audience: "aud", Services: []ServiceSpec{{FullName: "doctest.Msg"}}}},
			want:  "不是服务",
		},
		"方法不在路由表中": {specs: []BackendSpec{{Name: "d", Audience: "aud", Services: []ServiceSpec{
			{FullName: "doctest.A"}, {FullName: "doctest.Hidden"},
		}}}, want: "不在路由表中"},
	}
	// 子测试之后会改写 specs 与 routes，因此不并行
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := MergeOpenAPI(fsys, files, c.specs, routes, OpenAPIInfo{})
			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}

	// 登记了 B，但没有 doctest/b.swagger.json
	specs[0].Services = append(specs[0].Services, ServiceSpec{FullName: "doctest.B", Register: noopRegister})
	routes, err = BuildRoutesFrom(files, specs)
	require.NoError(t, err)
	_, err = MergeOpenAPI(fsys, files, specs, routes, OpenAPIInfo{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "读取文档")
}
