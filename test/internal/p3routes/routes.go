// Package p3routes 枚举 P3 新增服务和受影响的内部接口，供 HTTP 与 gRPC 隔离验证复用。
package p3routes

import (
	"cmp"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
)

// Route 的 RPC 为完整 gRPC 路径。内部方法没有北向路由。
type Route struct {
	Domain, RPC, Verb, Path, Permission string
	User, App, Internal                 bool
	Method                              protoreflect.MethodDescriptor
}

// All 从编译后的描述文件取本轮真实方法。按全名排序，让枚举和复跑顺序稳定。
func All() []Route {
	var routes []Route
	for _, anchor := range []protoreflect.FileDescriptor{
		rulev1.File_iot_rule_v1_internal_service_proto,
		alarmv1.File_iot_alarm_v1_internal_service_proto,
		notifyv1.File_iot_notify_v1_internal_service_proto,
		datav1.File_iot_data_v1_internal_service_proto,
		commandv1.File_iot_command_v1_internal_service_proto,
		iamv1.File_iot_iam_v1_internal_service_proto,
		devicev1.File_iot_device_v1_internal_service_proto,
		productv1.File_iot_product_v1_internal_service_proto,
		schedulerv1.File_iot_scheduler_v1_internal_service_proto,
		scriptv1.File_iot_script_v1_internal_service_proto,
	} {
		domain := string(anchor.Package().Parent().Name())
		protoregistry.GlobalFiles.RangeFilesByPackage(anchor.Package(), func(file protoreflect.FileDescriptor) bool {
			services := file.Services()
			for i := range services.Len() {
				service := services.Get(i)
				if !affected(domain, service.Name()) {
					continue
				}
				methods := service.Methods()
				for j := range methods.Len() {
					routes = append(routes, route(domain, methods.Get(j)))
				}
			}
			return true
		})
	}
	slices.SortFunc(routes, func(a, b Route) int { return cmp.Compare(a.RPC, b.RPC) })
	return routes
}

func affected(domain string, name protoreflect.Name) bool {
	if name == "InternalService" {
		return true
	}
	switch domain {
	case "rule", "alarm", "notify":
		return true
	case "data":
		return name == "AnalysisService" || name == "DataExportTaskService" || name == "RollupPolicyService"
	default:
		return false
	}
}

func route(domain string, m protoreflect.MethodDescriptor) Route {
	opts := m.Options()
	auth, _ := proto.GetExtension(opts, commonv1.E_Auth).(*commonv1.AuthRule)
	binding, _ := proto.GetExtension(opts, annotations.E_Http).(*annotations.HttpRule)
	verb, path := endpoint(binding)
	return Route{
		Domain: domain, RPC: fmt.Sprintf("/%s/%s", m.Parent().FullName(), m.Name()), Method: m,
		Verb: verb, Path: path, Permission: auth.GetPermission(), Internal: auth.GetInternal(),
		User: slices.Contains(auth.GetPrincipalTypes(), commonv1.PrincipalType_PRINCIPAL_TYPE_USER),
		App:  slices.Contains(auth.GetPrincipalTypes(), commonv1.PrincipalType_PRINCIPAL_TYPE_APP),
	}
}

// 只具体化路由模板，不使用真实租户中的资源。页面、嵌套资源和自定义动词均走真实路由。
var field = regexp.MustCompile(`\{[a-zA-Z0-9_.]+=([^{}]+)\}`)

func endpoint(rule *annotations.HttpRule) (string, string) {
	for _, binding := range []struct{ method, pattern string }{
		{http.MethodGet, rule.GetGet()},
		{http.MethodPost, rule.GetPost()},
		{http.MethodDelete, rule.GetDelete()},
		{http.MethodPatch, rule.GetPatch()},
		{http.MethodPut, rule.GetPut()},
	} {
		if binding.pattern != "" {
			path := field.ReplaceAllString(binding.pattern, "$1")
			return binding.method, strings.ReplaceAll(path, "*", "00000000-0000-7000-8000-000000000099")
		}
	}
	return "", ""
}
