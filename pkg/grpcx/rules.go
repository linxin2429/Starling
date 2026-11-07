package grpcx

import (
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	commonv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/common/v1"
)

// ruleCache 缓存方法全名到 AuthRule 的解析结果（含「未声明」）。
type ruleCache struct {
	m sync.Map // fullMethod → *commonv1.AuthRule（未声明时存 nil）
}

// get 返回方法上声明的 (iot.common.v1.auth) 规则；未声明或无法解析时返回 nil。
func (c *ruleCache) get(fullMethod string) *commonv1.AuthRule {
	if v, ok := c.m.Load(fullMethod); ok {
		rule, _ := v.(*commonv1.AuthRule)
		return rule
	}
	rule := LookupAuthRule(fullMethod)
	c.m.Store(fullMethod, rule)
	return rule
}

// LookupAuthRule 通过全局 protobuf 注册表解析方法（形如 /iot.device.v1.DeviceService/GetDevice）的 AuthRule。
func LookupAuthRule(fullMethod string) *commonv1.AuthRule {
	svc, method, ok := strings.Cut(strings.TrimPrefix(fullMethod, "/"), "/")
	if !ok {
		return nil
	}
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(svc))
	if err != nil {
		return nil
	}
	sd, ok := desc.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil
	}
	md := sd.Methods().ByName(protoreflect.Name(method))
	if md == nil {
		return nil
	}
	opts := md.Options()
	if opts == nil || !proto.HasExtension(opts, commonv1.E_Auth) {
		return nil
	}
	rule, _ := proto.GetExtension(opts, commonv1.E_Auth).(*commonv1.AuthRule)
	return rule
}
