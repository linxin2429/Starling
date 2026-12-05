package httpx

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/types/descriptorpb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
)

// TestFixedStatusMatchesProto 遍历 CommonErrorReason 每个值的 EnumValueOptions，断言固定状态表与
// (iot.common.v1.http_status) 标注完全一致（ERR-07）。
func TestFixedStatusMatchesProto(t *testing.T) {
	t.Parallel()
	want := map[string]int{}
	for num := range commonv1.CommonErrorReason_name {
		r := commonv1.CommonErrorReason(num)
		opts, ok := r.Descriptor().Values().ByNumber(r.Number()).Options().(*descriptorpb.EnumValueOptions)
		if !ok || opts == nil {
			continue
		}
		if s := opts.ProtoReflect().Get(commonv1.E_HttpStatus.TypeDescriptor()).Int(); s != 0 {
			want[r.Reason()] = int(s)
		}
	}
	assert.Equal(t, want, fixedStatus)
	assert.Len(t, fixedStatus, 2, "目前只有 METHOD_NOT_ALLOWED 与 REQUEST_BODY_TOO_LARGE 标注了 http_status")
}
