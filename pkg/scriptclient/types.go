package scriptclient

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
)

// ScriptRef 唯一标识一个已发布的脚本版本，同一次批量调用的所有输入共享一份引用。
type ScriptRef struct {
	TenantID, ProductID uuid.UUID
	Version             int64
	// rule 仅在规则客户端内部赋值，外部产品引用仍只允许 ProductID 和 Version。
	rule RuleScriptRef
}

// Input 是脚本输入。ID 为批内唯一的关联标识，转换自定义 Topic 时须提供 Topic。
type Input struct {
	ID, Topic string
	Data      []byte
}

// Output 是与一条输入对应的结果。
type Output struct {
	ID   string
	Data []byte
	// DeviceCode 为 200、6800、6801 或 6802。草稿与 Err 非空时为 0。
	DeviceCode int32
	// Status 是逐条状态。整批失败映射成设备结果时为 STATUS_UNSPECIFIED。
	Status scriptv1.ScriptOutput_Status
	// Reason 是失败的来源，成功和草稿运行时为空。
	Reason string
	// ErrorMessage 是不含源码与输入的错误说明。规则池的非空说明一律转换为固定状态名。
	ErrorMessage string
	// Err 表示未取得结果，与批量方法返回的错误相同。
	Err error
}

// DraftResult 保留草稿的逐条状态、单条执行时间及全部已定义的函数。
type DraftResult struct {
	Output               Output
	Duration             time.Duration
	ImplementedFunctions []scriptv1.RunDraftScriptRequest_Function
}

var (
	// ErrPoolUnavailable 表示平台故障、在途中断或池熔断打开。
	ErrPoolUnavailable = errors.New("scriptclient: 脚本池不可用")
	// ErrNotSent 表示未取得池名额或缺少执行预算，调用方按池不可用处理，但不计入熔断。
	ErrNotSent = fmt.Errorf("%w: 请求没有发出", ErrPoolUnavailable)
	// ErrTenantOverloaded 表示未取得租户名额或服务端报告租户过载，脚本未执行。
	ErrTenantOverloaded = errors.New("scriptclient: 租户的脚本调用超出名额")
	// ErrScriptCorrupted 表示源码与登记的版本或摘要不符。
	ErrScriptCorrupted = errors.New("scriptclient: 脚本内容与登记的版本或摘要不符")
	// ErrInvalidArgument 表示脚本请求不合法。
	ErrInvalidArgument = errors.New("scriptclient: 请求不合法")
)

// DeviceCode 按设备协议将脚本逐条状态转换为设备码。
func DeviceCode(status scriptv1.ScriptOutput_Status) int32 {
	switch status {
	case scriptv1.ScriptOutput_STATUS_OK:
		return 200
	case scriptv1.ScriptOutput_STATUS_TIMEOUT:
		return 6802
	default:
		return 6801
	}
}
