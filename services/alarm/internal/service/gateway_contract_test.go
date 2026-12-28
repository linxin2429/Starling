package service

import (
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/assert"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// TestGatewayInhibition 验证显式父子设备与按网关抑制互斥，原有请求继续使用显式列表。
func TestGatewayInhibition(t *testing.T) {
	t.Parallel()
	parent, children := idgen.NewString(), make([]string, 1001)
	for i := range children {
		children[i] = idgen.NewString()
	}
	for _, tc := range []struct {
		byGateway bool
		parent    string
		children  []string
		valid     bool
	}{
		{false, parent, children[:1], true},
		{false, parent, children[:1000], true},
		{false, parent, children, false},
		{false, "", children[:1], false},
		{false, parent, nil, false},
		{false, "", nil, false},
		{true, "", nil, true},
		{true, parent, nil, false},
		{true, "", children[:1], false},
		{true, parent, children[:1], false},
	} {
		rule := &alarmv1.AlarmInhibition{
			ParentPolicyId: idgen.NewString(), ByGateway: tc.byGateway, ParentDeviceId: tc.parent, ChildDeviceIds: tc.children,
		}
		assert.Equal(t, tc.valid, protovalidate.Validate(rule) == nil)
	}
}
