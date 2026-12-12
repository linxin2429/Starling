package biz

// 本文件是设备对外状态的合成规则（设计文档第 5.3 节）：管理状态（enabled）、激活时间与连接状态分开存储，对外合成 5 态。
// DSL 的 state 字段按同一规则编译为 SQL（第 5.5.2 节）。

// State 是对外合成的设备状态（取值与 iot.device.v1.Device.State 相同）。
type State int

// 设备状态。
const (
	StateInactive State = 1
	StateOnline   State = 2
	StateOffline  State = 3
	StateSleeping State = 4
	StateDisabled State = 5
)

// stateNames 是状态的枚举名（与 proto 枚举名相同，DSL 的 state 取值与导出 CSV 的 state 列使用它）。
var stateNames = map[State]string{
	StateInactive: "STATE_INACTIVE",
	StateOnline:   "STATE_ONLINE",
	StateOffline:  "STATE_OFFLINE",
	StateSleeping: "STATE_SLEEPING",
	StateDisabled: "STATE_DISABLED",
}

// States 是全部对外状态（按取值升序）。
var States = []State{StateInactive, StateOnline, StateOffline, StateSleeping, StateDisabled}

// String 返回状态的枚举名；未知取值返回 STATE_UNSPECIFIED。
func (s State) String() string {
	if n, ok := stateNames[s]; ok {
		return n
	}
	return "STATE_UNSPECIFIED"
}

// ParseState 按枚举名解析状态。
func ParseState(name string) (State, bool) {
	for s, n := range stateNames {
		if n == name {
			return s, true
		}
	}
	return 0, false
}

// ConnState 是连接状态（device_connectivity.state 列的取值）；空串表示没有连接状态行（从未上线）。
type ConnState string

// 连接状态。
const (
	ConnNone     ConnState = ""
	ConnOnline   ConnState = "online"
	ConnOffline  ConnState = "offline"
	ConnSleeping ConnState = "sleeping"
)

// SynthesizeState 按第 5.3 节的表合成对外状态：禁用优先；启用且从未激活为未激活；已激活时按连接状态，
// 离线或没有连接状态行为离线。五种情形两两互斥且覆盖全部输入。
func SynthesizeState(enabled, activated bool, conn ConnState) State {
	switch {
	case !enabled:
		return StateDisabled
	case !activated:
		return StateInactive
	case conn == ConnOnline:
		return StateOnline
	case conn == ConnSleeping:
		return StateSleeping
	default:
		return StateOffline
	}
}
