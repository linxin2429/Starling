package service

import (
	"context"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	_ "google.golang.org/protobuf/types/known/emptypb" // 合成描述符引用 google.protobuf.Empty

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// noopRegister 是合成服务的 grpc-gateway 注册函数（BuildRoutes 只检查非空）。
func noopRegister(context.Context, *runtime.ServeMux, *grpc.ClientConn) error { return nil }

func TestNewServiceDefaults(t *testing.T) {
	t.Parallel()
	spec := NewServiceSpec("apigwtest.Good", noopRegister)
	routes, err := serviceRoutes(syntheticFiles(t), "test", spec)
	require.NoError(t, err)
	require.NotEmpty(t, routes)
	for _, r := range routes {
		assert.True(t, r.RequireAppIdentity)
		assert.Equal(t, "/api/v1/test/*", r.RequestGroup)
	}
}

func TestRequiredType(t *testing.T) {
	t.Parallel()
	const (
		user = commonv1.PrincipalType_PRINCIPAL_TYPE_USER
		app  = commonv1.PrincipalType_PRINCIPAL_TYPE_APP
		svc  = commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE
	)
	for _, tc := range []struct {
		name, code string
		types      []commonv1.PrincipalType
		want       principal.Type
		reject     bool
	}{
		{"权限码方法默认 USER 或 APP", "d:r:a", nil, principal.TypeUnspecified, false},
		{"自助须显式声明", "", nil, 0, true},
		{"自助排除服务", "", []commonv1.PrincipalType{user, svc}, 0, true},
		{"本人自助", "", []commonv1.PrincipalType{user}, principal.TypeUser, false},
		{"仅 APP", "d:r:a", []commonv1.PrincipalType{app}, principal.TypeApp, false},
		{"不把服务视为应用", "d:r:a", []commonv1.PrincipalType{user, svc}, principal.TypeUser, false},
		{"服务专用方法无北向身份", "d:r:a", []commonv1.PrincipalType{svc}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := requiredType(&commonv1.AuthRule{Permission: tc.code, PrincipalTypes: tc.types})
			assert.Equal(t, tc.reject, err != nil)
			assert.Equal(t, tc.want, got)
		})
	}
}

func get(path string) *annotations.HttpRule {
	return &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: path}}
}

func methodOptions(rule *commonv1.AuthRule, http *annotations.HttpRule) *descriptorpb.MethodOptions {
	o := &descriptorpb.MethodOptions{}
	if rule != nil {
		proto.SetExtension(o, commonv1.E_Auth, rule)
	}
	if http != nil {
		proto.SetExtension(o, annotations.E_Http, http)
	}
	return o
}

// fieldOptions 返回带敏感级别与 field_behavior 的字段选项。
func fieldOptions(secret, inputOnly bool) *descriptorpb.FieldOptions {
	o := &descriptorpb.FieldOptions{}
	if secret {
		proto.SetExtension(o, commonv1.E_Sensitivity, commonv1.Sensitivity_SENSITIVITY_SECRET)
	}
	if inputOnly {
		proto.SetExtension(o, annotations.E_FieldBehavior, []annotations.FieldBehavior{
			annotations.FieldBehavior_INPUT_ONLY, annotations.FieldBehavior_OPTIONAL,
		})
	}
	return o
}

func scalar(name string, num int32, secret, inputOnly bool) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name: proto.String(name), Number: proto.Int32(num), JsonName: proto.String(name),
		Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		Type:  descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Options: fieldOptions(secret, inputOnly),
	}
}

func child(name string, num int32, typeName string, repeated, inputOnly bool) *descriptorpb.FieldDescriptorProto {
	label := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	if repeated {
		label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED
	}
	return &descriptorpb.FieldDescriptorProto{
		Name: proto.String(name), Number: proto.Int32(num), JsonName: proto.String(name), Label: label.Enum(),
		Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".apigwtest." + typeName),
		Options: fieldOptions(false, inputOnly),
	}
}

func message(name string, fields ...*descriptorpb.FieldDescriptorProto) *descriptorpb.DescriptorProto {
	return &descriptorpb.DescriptorProto{Name: proto.String(name), Field: fields}
}

func service(name string, methods ...*descriptorpb.MethodDescriptorProto) *descriptorpb.ServiceDescriptorProto {
	return &descriptorpb.ServiceDescriptorProto{Name: proto.String(name), Method: methods}
}

func rpc(name string, opts *descriptorpb.MethodOptions) *descriptorpb.MethodDescriptorProto {
	return &descriptorpb.MethodDescriptorProto{
		Name: proto.String(name), InputType: proto.String(".google.protobuf.Empty"),
		OutputType: proto.String(".google.protobuf.Empty"), Options: opts,
	}
}

// syntheticFiles 构造测试用描述符：覆盖启动校验的每个失败分支与 replayable 的各种字段形态。
func syntheticFiles(t *testing.T) *protoregistry.Files {
	t.Helper()
	read := &commonv1.AuthRule{Permission: "x:y:read"}
	streaming := rpc("Watch", methodOptions(read, get("/api/v1/watch")))
	streaming.ServerStreaming = proto.Bool(true)
	mapEntry := &descriptorpb.DescriptorProto{
		Name: proto.String("MEntry"),
		Field: []*descriptorpb.FieldDescriptorProto{
			scalar("key", 1, false, false), child("value", 2, "Child", false, false),
		},
		Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
	}
	mapChild := message("MapChild", child("m", 1, "MapChild.MEntry", true, false))
	mapChild.NestedType = []*descriptorpb.DescriptorProto{mapEntry}
	fdp := &descriptorpb.FileDescriptorProto{
		Name: proto.String("apigwtest/synthetic.proto"), Package: proto.String("apigwtest"),
		Syntax: proto.String("proto3"), Dependency: []string{"google/protobuf/empty.proto"},
		MessageType: []*descriptorpb.DescriptorProto{
			message("Plain", scalar("a", 1, false, false)),
			message("Child", scalar("label", 1, false, false), scalar("secret", 2, true, false)),
			message("SecretTop", scalar("s", 1, true, false)),
			message("InputOnlySecret", scalar("s", 1, true, true)),
			message("InputOnlyChild", child("c", 1, "Child", false, true)),
			message("OutputChild", child("c", 1, "Child", false, false)),
			message("RepeatedChild", child("c", 1, "Child", true, false)),
			mapChild,
			message("Cycle", child("next", 1, "Cycle", false, false), scalar("a", 2, false, false)),
			message("CycleSecret", child("next", 1, "CycleSecret", false, false), scalar("s", 2, true, false)),
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			service("Good",
				rpc("List", methodOptions(read, get("/api/v1/things"))),
				rpc("Get", methodOptions(read, get("/api/v1/{name=things/*}"))),
				rpc("Create", methodOptions(&commonv1.AuthRule{Permission: "x:y:create", Audit: true},
					&annotations.HttpRule{Pattern: &annotations.HttpRule_Post{Post: "/api/v1/things"}, Body: "*"})),
				rpc("Replace", methodOptions(read,
					&annotations.HttpRule{Pattern: &annotations.HttpRule_Put{Put: "/api/v1/{name=things/*}"}})),
				rpc("Update", methodOptions(read,
					&annotations.HttpRule{Pattern: &annotations.HttpRule_Patch{Patch: "/api/v1/{thing.name=things/*}"}})),
				rpc("Delete", methodOptions(read,
					&annotations.HttpRule{Pattern: &annotations.HttpRule_Delete{Delete: "/api/v1/{name=things/*}"}})),
				rpc("Login", methodOptions(&commonv1.AuthRule{AllowAnonymous: true},
					&annotations.HttpRule{Pattern: &annotations.HttpRule_Post{Post: "/api/v1/things:login"}})),
			),
			service("Duplicate", rpc("List", methodOptions(read, get("/api/v1/things")))),
			service("Streaming", streaming),
			service("Realtime", rpc("Get", methodOptions(read, get("/api/v1/realtime/x")))),
			service("NoRule", rpc("Get", methodOptions(nil, get("/api/v1/norule")))),
			service("Internal", rpc("Get", methodOptions(&commonv1.AuthRule{Internal: true}, get("/api/v1/internal")))),
			service("NoHTTP", rpc("Get", methodOptions(read, nil))),
			service("Additional", rpc("Get", methodOptions(read, &annotations.HttpRule{
				Pattern: &annotations.HttpRule_Get{Get: "/api/v1/a"}, AdditionalBindings: []*annotations.HttpRule{get("/b")},
			}))),
			service("ResponseBody", rpc("Get", methodOptions(read, &annotations.HttpRule{
				Pattern: &annotations.HttpRule_Get{Get: "/api/v1/r"}, ResponseBody: "x",
			}))),
			service("Custom", rpc("Get", methodOptions(read, &annotations.HttpRule{
				Pattern: &annotations.HttpRule_Custom{Custom: &annotations.CustomHttpPattern{Kind: "HEAD", Path: "/c"}},
			}))),
			service("NoPattern", rpc("Get", methodOptions(read, &annotations.HttpRule{}))),
		},
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	require.NoError(t, err)
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(fd))
	return files
}

func specOf(services ...string) []BackendSpec {
	b := BackendSpec{Name: "b", Audience: "aud"}
	for _, s := range services {
		b.Services = append(b.Services, ServiceSpec{FullName: protoreflect.FullName(s), Register: noopRegister})
	}
	return []BackendSpec{b}
}

func TestBuildRoutes(t *testing.T) {
	t.Parallel()
	files := syntheticFiles(t)
	tbl, err := BuildRoutesFrom(files, specOf("apigwtest.Good"))
	require.NoError(t, err)
	assert.Equal(t, 7, tbl.Len())
	cases := []struct {
		method, template string
		want             biz.Route
	}{
		{"GET", "/api/v1/things", biz.Route{RPC: "/apigwtest.Good/List", Permission: "x:y:read"}},
		{"GET", "/api/v1/{name=things/*}", biz.Route{RPC: "/apigwtest.Good/Get", Permission: "x:y:read"}},
		{"POST", "/api/v1/things", biz.Route{RPC: "/apigwtest.Good/Create", Permission: "x:y:create", Audit: true}},
		{"PUT", "/api/v1/{name=things/*}", biz.Route{RPC: "/apigwtest.Good/Replace", Permission: "x:y:read"}},
		{"PATCH", "/api/v1/{thing.name=things/*}", biz.Route{RPC: "/apigwtest.Good/Update", Permission: "x:y:read"}},
		{"DELETE", "/api/v1/{name=things/*}", biz.Route{RPC: "/apigwtest.Good/Delete", Permission: "x:y:read"}},
		{"POST", "/api/v1/things:login", biz.Route{
			RPC: "/apigwtest.Good/Login", Anonymous: true, AnonymousClass: biz.AnonymousClassLogin,
		}},
	}
	for _, c := range cases {
		got, ok := tbl.Lookup(c.method, c.template)
		if !assert.True(t, ok, "%s %s", c.method, c.template) {
			continue
		}
		c.want.Method, c.want.Template, c.want.Backend, c.want.Replayable = c.method, c.template, "b", true
		assert.Equal(t, c.want, got)
	}

	_, err = BuildRoutesFrom(files, specOf("apigwtest.Realtime"))
	require.ErrorContains(t, err, "/api/v1/realtime/ 前缀归 push")
	failures := map[string][]BackendSpec{
		"跨服务路由重复":             specOf("apigwtest.Good", "apigwtest.Duplicate"),
		"流式方法":                specOf("apigwtest.Streaming"),
		"未声明 AuthRule":        specOf("apigwtest.NoRule"),
		"internal 方法":         specOf("apigwtest.Internal"),
		"缺少 google.api.http":  specOf("apigwtest.NoHTTP"),
		"additional_bindings": specOf("apigwtest.Additional"),
		"response_body":       specOf("apigwtest.ResponseBody"),
		"custom":              specOf("apigwtest.Custom"),
		"没有路由":                specOf("apigwtest.NoPattern"),
		"服务不存在":               specOf("apigwtest.Missing"),
		"不是服务":                specOf("apigwtest.Plain"),
		"缺少注册函数":              {{Name: "b", Audience: "aud", Services: []ServiceSpec{{FullName: "apigwtest.Good"}}}},
		"后端名重复":               append(specOf("apigwtest.Good"), specOf("apigwtest.Good")...),
		"缺少受众":                {{Name: "b", Services: specOf("apigwtest.Good")[0].Services}},
		"没有服务":                {{Name: "b", Audience: "aud"}},
		"登记表为空":               nil,
	}
	for name, specs := range failures {
		_, err := BuildRoutesFrom(files, specs)
		assert.Error(t, err, name)
	}

	// 全局注册表：testing.v1.EchoService 含 internal 与未声明 AuthRule 的方法，不能登记
	_, err = BuildRoutes([]BackendSpec{{Name: "t", Audience: "aud", Services: []ServiceSpec{
		{FullName: "iot.testing.v1.EchoService", Register: testingv1.RegisterEchoServiceHandler},
	}}})
	assert.Error(t, err)
}

func TestReplayable(t *testing.T) {
	t.Parallel()
	files := syntheticFiles(t)
	cases := map[string]bool{
		"Plain":           true,
		"SecretTop":       false,
		"InputOnlySecret": true,  // INPUT_ONLY 的 SECRET 字段不出现在响应中
		"InputOnlyChild":  true,  // INPUT_ONLY 子消息里的 SECRET 不计
		"OutputChild":     false, // 嵌套输出子消息里的 SECRET 计入
		"RepeatedChild":   false,
		"MapChild":        false,
		"Cycle":           true, // 循环引用能正常结束
		"CycleSecret":     false,
	}
	for name, want := range cases {
		d, err := files.FindDescriptorByName(protoreflect.FullName("apigwtest." + name))
		require.NoError(t, err)
		assert.Equal(t, want, Replayable(d.(protoreflect.MessageDescriptor)), name)
	}
	// 真实消息：User.password、Tenant.initial_admin 为 INPUT_ONLY；AccessKey.secret_access_key 为输出的 SECRET
	assert.True(t, Replayable((&iamv1.User{}).ProtoReflect().Descriptor()))
	assert.True(t, Replayable((&iamv1.Tenant{}).ProtoReflect().Descriptor()))
	assert.False(t, Replayable((&iamv1.AccessKey{}).ProtoReflect().Descriptor()))
}

func TestNormalizeTemplate(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"/api/v1/users/{user=*}":            "/api/v1/users/{user}",
		"/api/v1/{name=users/*}":            "/api/v1/{name=users/*}",
		"/api/v1/{name=users/*}:disable":    "/api/v1/{name=users/*}:disable",
		"/api/v1/{a=*}/b/{c=*}:x":           "/api/v1/{a}/b/{c}:x",
		"/api/v1/{name=users/*/sessions/*}": "/api/v1/{name=users/*/sessions/*}",
		"/api/v1/{path=**}":                 "/api/v1/{path=**}",
	}
	for in, want := range cases {
		assert.Equal(t, want, NormalizeTemplate(in), in)
	}
}

// FuzzRouteTemplate：模板规范化幂等，且不 panic。
func FuzzRouteTemplate(f *testing.F) {
	for _, s := range []string{"/api/v1/{name=users/*}", "/api/v1/users/{user=*}", "{=*}", "{a={b=*}}", "/x/{y=*}{z=*}"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, template string) {
		once := NormalizeTemplate(template)
		if twice := NormalizeTemplate(once); twice != once {
			t.Fatalf("规范化不幂等：%q → %q → %q", template, once, twice)
		}
	})
}
