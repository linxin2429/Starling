package interop_test

import (
	"errors"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	// 显式加载各领域的描述符，覆盖尚未由网关和服务进程装配的契约。
	_ "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/apigw/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/authn/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/iam/egress/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/ota/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
)

// TestMessageValidationContracts 逐条触发运行时规则编译，避免只通过 proto 语法检查的表达式在第一次请求时出错。
func TestMessageValidationContracts(t *testing.T) {
	t.Parallel()
	var messages []protoreflect.MessageType
	protoregistry.GlobalTypes.RangeMessages(func(mt protoreflect.MessageType) bool {
		if strings.HasPrefix(string(mt.Descriptor().FullName()), "iot.") {
			messages = append(messages, mt)
		}
		return true
	})
	require.NotEmpty(t, messages)
	validator, err := protovalidate.New()
	require.NoError(t, err)
	for _, mt := range messages {
		// 零值不一定符合业务约束，允许普通的字段错误，编译或执行异常则必须失败。
		if err := validator.Validate(mt.New().Interface()); err != nil {
			if _, ok := errors.AsType[*protovalidate.ValidationError](err); !ok {
				t.Errorf("%s 的校验规则不可用: %v", mt.Descriptor().FullName(), err)
			}
		}
	}
}
