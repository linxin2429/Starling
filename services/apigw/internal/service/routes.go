package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// RegisterHandler 是 grpc-gateway 生成的服务注册函数签名。
type RegisterHandler func(context.Context, *runtime.ServeMux, *grpc.ClientConn) error

// ServiceSpec 是后端登记表中的一个 gRPC 服务。
type ServiceSpec struct { //nolint:revive // 名称沿用设计第 8.2 节的后端登记表约定（BackendSpec / ServiceSpec）

	// FullName 为服务描述符全名，如 iot.iam.v1.UserService（apigw 须 import 其生成包，使描述符进入全局注册表）。
	FullName protoreflect.FullName
	// Register 为生成的 grpc-gateway 注册函数，如 iamv1.RegisterUserServiceHandler。
	Register RegisterHandler
	// RequireAppIdentity 标记要求完整签名主体的服务，不接受旧版 iam 的无密钥引用结果。
	RequireAppIdentity bool
	// GroupRequests 将请求计数器按后端分组，控制网关指标基数。
	GroupRequests bool
}

// NewServiceSpec 登记新服务，默认要求完整签名身份并合并计数器。已上线的旧服务保留兼容入口。
func NewServiceSpec(name protoreflect.FullName, register RegisterHandler) ServiceSpec {
	return ServiceSpec{FullName: name, Register: register, RequireAppIdentity: true, GroupRequests: true}
}

// BackendSpec 是后端登记表的一项（设计第 8.2 节）：新服务接入只追加一项，并在配置 backends.<名> 中给出地址。
type BackendSpec struct {
	// Name 为后端名，与配置键一致，如 iam。
	Name string
	// Audience 为签发给该后端的内部主体令牌受众：iam 为 authn.AudienceInternalIAM，其余为 iot-internal（D16）。
	Audience string
	// Services 为该后端对外转码的 gRPC 服务。
	Services []ServiceSpec
}

// DescriptorResolver 按全名查找描述符（protoregistry.GlobalFiles 实现）。
type DescriptorResolver interface {
	FindDescriptorByName(protoreflect.FullName) (protoreflect.Descriptor, error)
}

// singleSegmentVar 匹配路由模板中的单段变量写法 {name=*}（与 httpx.GatewayRoute 的规范化规则相同）。
var singleSegmentVar = regexp.MustCompile(`\{([^=}]+)=\*\}`)

// NormalizeTemplate 把 google.api.http 的路由模板规范化为路由表的键：单段变量 {x=*} 写作 {x}，其余保持原样。
// 与 httpx.GatewayRoute 对匹配到的 runtime.Pattern 的规范化一致（全路由解析测试校验两者对每条路由都相同）。
func NormalizeTemplate(template string) string {
	return singleSegmentVar.ReplaceAllString(template, "{$1}")
}

// BuildRoutes 由全局 proto 注册表中的服务描述符构建路由表（设计第 8.2 节，任一失败即启动失败）。
func BuildRoutes(specs []BackendSpec) (*biz.RouteTable, error) {
	return BuildRoutesFrom(protoregistry.GlobalFiles, specs)
}

// BuildRoutesFrom 由 files 中的服务描述符构建路由表：每个方法须非流式（API-142）、声明了 AuthRule（API-122 安全默认）、
// 不是 internal 方法、有 google.api.http 且不使用 additional_bindings、custom 与 response_body；
// 路由键（HTTP 方法 + 规范化模板）跨服务重复即报错。AuthRule 读取方法描述符的 (iot.common.v1.auth) 选项，
// 与 grpcx.LookupAuthRule 对全局注册表的解析相同。
func BuildRoutesFrom(files DescriptorResolver, specs []BackendSpec) (*biz.RouteTable, error) {
	var (
		routes []biz.Route
		errs   []error
	)
	backends := map[string]bool{}
	for _, b := range specs {
		if b.Name == "" || b.Audience == "" || len(b.Services) == 0 || backends[b.Name] {
			errs = append(errs, fmt.Errorf("后端登记 %q：名称、受众与服务不能为空，名称不能重复", b.Name))
			continue
		}
		backends[b.Name] = true
		for _, s := range b.Services {
			rs, err := serviceRoutes(files, b.Name, s)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			routes = append(routes, rs...)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("apigw: 后端登记表校验失败: %w", err)
	}
	return biz.NewRouteTable(routes)
}

func serviceRoutes(files DescriptorResolver, backend string, s ServiceSpec) ([]biz.Route, error) {
	if s.Register == nil {
		return nil, fmt.Errorf("服务 %s 缺少 grpc-gateway 注册函数", s.FullName)
	}
	d, err := files.FindDescriptorByName(s.FullName)
	if err != nil {
		return nil, fmt.Errorf("服务 %s 不在 proto 注册表中: %w", s.FullName, err)
	}
	sd, ok := d.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil, fmt.Errorf("%s 不是服务", s.FullName)
	}
	methods := sd.Methods()
	routes := make([]biz.Route, 0, methods.Len())
	var errs []error
	for i := range methods.Len() {
		r, err := methodRoute(backend, methods.Get(i))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		r.RequireAppIdentity = s.RequireAppIdentity
		if s.GroupRequests {
			r.RequestGroup = "/api/v1/" + backend + "/*"
		}
		routes = append(routes, r)
	}
	return routes, errors.Join(errs...)
}

func methodRoute(backend string, md protoreflect.MethodDescriptor) (biz.Route, error) {
	rpc := fmt.Sprintf("/%s/%s", md.Parent().FullName(), md.Name())
	if md.IsStreamingClient() || md.IsStreamingServer() {
		return biz.Route{}, fmt.Errorf("%s 是流式方法，不经 apigw（API-142）", rpc)
	}
	opts := md.Options()
	if opts == nil || !proto.HasExtension(opts, commonv1.E_Auth) {
		return biz.Route{}, fmt.Errorf("%s 未声明 AuthRule（API-122）", rpc)
	}
	rule, _ := proto.GetExtension(opts, commonv1.E_Auth).(*commonv1.AuthRule)
	if rule.GetInternal() {
		return biz.Route{}, fmt.Errorf("%s 是 internal 方法，不得对外暴露（API-122）", rpc)
	}
	if !proto.HasExtension(opts, annotations.E_Http) {
		return biz.Route{}, fmt.Errorf("%s 缺少 google.api.http", rpc)
	}
	httpRule, _ := proto.GetExtension(opts, annotations.E_Http).(*annotations.HttpRule)
	method, template, err := httpBinding(httpRule)
	if err != nil {
		return biz.Route{}, fmt.Errorf("%s: %w", rpc, err)
	}
	if strings.HasPrefix(template, "/api/v1/realtime/") {
		return biz.Route{}, fmt.Errorf("%s: /api/v1/realtime/ 前缀归 push 使用", rpc)
	}
	r := biz.Route{
		Method: method, Template: NormalizeTemplate(template), RPC: rpc, Backend: backend,
		Anonymous: rule.GetAllowAnonymous(), Permission: rule.GetPermission(), Audit: rule.GetAudit(),
		Replayable: Replayable(md.Output()),
	}
	if r.Anonymous {
		r.AnonymousClass = biz.AnonymousClassOf(rpc)
	} else if r.RequiredType, err = requiredType(rule); err != nil {
		return biz.Route{}, fmt.Errorf("%s: %w", rpc, err)
	}
	return r, nil
}

// requiredType 在启动时校验 API-121，认证与 OpenAPI 使用同一份主体限制。
func requiredType(rule *commonv1.AuthRule) (principal.Type, error) {
	types := rule.GetPrincipalTypes()
	if rule.GetPermission() == "" &&
		(len(types) == 0 || slices.Contains(types, commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE)) {
		return 0, errors.New("本人自助方法须显式声明不含 SERVICE 的主体类型（API-121）")
	}
	user := slices.Contains(types, commonv1.PrincipalType_PRINCIPAL_TYPE_USER)
	app := slices.Contains(types, commonv1.PrincipalType_PRINCIPAL_TYPE_APP)
	switch {
	case len(types) == 0 || user && app:
		return principal.TypeUnspecified, nil
	case user:
		return principal.TypeUser, nil
	case app:
		return principal.TypeApp, nil
	default:
		return 0, errors.New("北向无可用的认证方式")
	}
}

// httpBinding 返回 HttpRule 的 HTTP 方法与路由模板；平台未使用的 additional_bindings、custom、response_body 一律报错，
// 避免半支持。
func httpBinding(rule *annotations.HttpRule) (method, template string, err error) {
	switch {
	case len(rule.GetAdditionalBindings()) > 0:
		return "", "", errors.New("不支持 additional_bindings")
	case rule.GetResponseBody() != "":
		return "", "", errors.New("不支持 response_body")
	}
	switch p := rule.GetPattern().(type) {
	case *annotations.HttpRule_Get:
		return http.MethodGet, p.Get, nil
	case *annotations.HttpRule_Post:
		return http.MethodPost, p.Post, nil
	case *annotations.HttpRule_Put:
		return http.MethodPut, p.Put, nil
	case *annotations.HttpRule_Patch:
		return http.MethodPatch, p.Patch, nil
	case *annotations.HttpRule_Delete:
		return http.MethodDelete, p.Delete, nil
	case *annotations.HttpRule_Custom:
		return "", "", errors.New("不支持 custom")
	default:
		return "", "", errors.New("google.api.http 没有路由")
	}
}

// Replayable 判断响应消息 md 是否不可能输出 SENSITIVITY_SECRET 字段（设计第 8.2 节第 4 步）：递归遍历字段（含 repeated、
// map 值与子消息，按消息全名去重以终止循环引用）；field_behavior 含 INPUT_ONLY 的字段连同其子消息跳过；
// 遇到一个非 INPUT_ONLY 的 SECRET 字段即不可回放。
func Replayable(md protoreflect.MessageDescriptor) bool {
	return !mayOutputSecret(md, map[protoreflect.FullName]bool{})
}

func mayOutputSecret(md protoreflect.MessageDescriptor, seen map[protoreflect.FullName]bool) bool {
	if seen[md.FullName()] {
		return false // 正在或已经检查过：结论由首次检查给出
	}
	seen[md.FullName()] = true
	fields := md.Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		if inputOnly(f) {
			continue
		}
		if sensitivity(f) == commonv1.Sensitivity_SENSITIVITY_SECRET {
			return true
		}
		sub := f.Message()
		if f.IsMap() {
			sub = f.MapValue().Message()
		}
		if sub != nil && mayOutputSecret(sub, seen) {
			return true
		}
	}
	return false
}

func inputOnly(f protoreflect.FieldDescriptor) bool {
	opts := f.Options()
	if opts == nil || !proto.HasExtension(opts, annotations.E_FieldBehavior) {
		return false
	}
	behaviors, _ := proto.GetExtension(opts, annotations.E_FieldBehavior).([]annotations.FieldBehavior)
	for _, b := range behaviors {
		if b == annotations.FieldBehavior_INPUT_ONLY {
			return true
		}
	}
	return false
}

func sensitivity(f protoreflect.FieldDescriptor) commonv1.Sensitivity {
	opts := f.Options()
	if opts == nil || !proto.HasExtension(opts, commonv1.E_Sensitivity) {
		return commonv1.Sensitivity_SENSITIVITY_UNSPECIFIED
	}
	s, _ := proto.GetExtension(opts, commonv1.E_Sensitivity).(commonv1.Sensitivity)
	return s
}
