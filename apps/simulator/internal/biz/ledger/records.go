// Package ledger 汇总分片运行记录。凭据和请求正文不会进入记录。
package ledger

import (
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

// Run 是建连前写入的运行清单。Valid 缺省表示还没有完成。
type Run struct {
	Clock            []ClockObservation `json:"clock,omitempty"`
	ID               string             `json:"run_id"`
	Scenario         string             `json:"scenario"`
	Digest           string             `json:"digest"`
	Shard            string             `json:"shard"`
	StartMS          int64              `json:"start_ms"`
	EndMS            int64              `json:"end_ms"`
	Phases           []scenario.Period  `json:"phases"`
	Sampling         *scenario.Sampling `json:"sampling,omitempty"`
	Version          string             `json:"version"`
	Host             string             `json:"host"`
	Devices          int                `json:"devices"`
	Products         []Product          `json:"products"`
	ExpectDisconnect bool               `json:"expect_server_disconnect"`
	Unassigned       int64              `json:"unassigned,omitempty"`
	Samples          int                `json:"samples,omitempty"`
	Checks           map[string]bool    `json:"checks,omitempty"`
	Valid            *bool              `json:"valid,omitempty"`
}

// ClockObservation 同时记录 UTC 毫秒和相对于首个样本的单调耗时，检测本地对时跳变。
type ClockObservation struct {
	AtMS      int64 `json:"at_ms"`
	ElapsedMS int64 `json:"elapsed_ms"`
}

// ValidClock 要求从发送前到排空后均有时钟证据，相邻两次最多间隔一分钟。
func (r *Run) ValidClock() bool {
	if len(r.Phases) == 0 || len(r.Clock) < 2 {
		return false
	}
	first := r.Clock[0]
	if first.AtMS > r.Phases[0].StartMS || first.ElapsedMS != 0 {
		return false
	}
	last := first
	for _, point := range r.Clock[1:] {
		drift := point.AtMS - first.AtMS - point.ElapsedMS
		delta := point.ElapsedMS - last.ElapsedMS
		if delta < 0 || delta > Window || point.AtMS < last.AtMS ||
			drift > scenario.ClockToleranceMS || drift < -scenario.ClockToleranceMS {
			return false
		}
		last = point
	}
	return last.AtMS >= r.EndMS
}

// Product 存储凭据之外的标识，以便其他主机上的核对进程只读取运行记录。
type Product struct {
	TenantID   string                `json:"tenant_id"`
	ProductID  string                `json:"product_id"`
	ProductKey string                `json:"product_key"`
	DebounceMS int64                 `json:"offline_debounce_ms"`
	NeedsExt   bool                  `json:"needs_ext,omitempty"`
	Devices    []string              `json:"device_ids"`
	Slots      []scenario.SampleSlot `json:"slots,omitempty"`
}

// Window 是时序数据核对的自然分钟。
const Window = int64(time.Minute / time.Millisecond)

// RowCount 以数值方式编码每条上行所含的属性行数。
type RowCount uint8

// Uplink 是每设备每类数据的计数向量，按行时间落槽。
type Uplink struct {
	DeviceID    string     `json:"device_id"`
	ProductID   string     `json:"product_id"`
	TenantID    string     `json:"tenant_id"`
	Kind        string     `json:"kind"`
	BaseMS      int64      `json:"base_ms"`
	Acked       []uint16   `json:"acked"`
	Unresolved  []uint16   `json:"unresolved"`
	Rejected    []uint16   `json:"rejected"`
	Resent      []uint16   `json:"resent"`
	Replayed    []uint16   `json:"replayed"`
	Excluded    []int      `json:"excluded"`
	MaxAckedSeq int64      `json:"max_acked_seq"`
	MaxSentSeq  int64      `json:"max_sent_seq"`
	IDPrefix    string     `json:"id_prefix"`
	IDSteps     []uint16   `json:"id_steps"`
	IDRows      []RowCount `json:"id_rows"`
	SentMS      []int64    `json:"sent_ms,omitempty"`
	RepliedMS   []int64    `json:"replied_ms,omitempty"`
}

// Connection 记录远端成功建立的每一次会话，包括随后订阅失败的会话。
type Connection struct {
	DeviceID string `json:"device_id"`
	MS       int64  `json:"t_ms"`
	Event    string `json:"event"`
	By       string `json:"by"`
	Mode     string `json:"mode,omitempty"`
	ClosedBy string `json:"closed_by,omitempty"`
	Final    bool   `json:"final"`
	Code     byte   `json:"code"`
	Target   string `json:"target"`
}

// Downlink 记录某条指令的全部设备接收及执行次数。
type Downlink struct {
	DeviceID  string `json:"device_id"`
	ID        string `json:"id"`
	Method    string `json:"method"`
	Received  int    `json:"received"`
	Executed  int    `json:"executed"`
	Code      int    `json:"code"`
	FirstMS   int64  `json:"first_ms"`
	SecondMS  int64  `json:"second_ms,omitempty"`
	RepliedMS int64  `json:"replied_ms"`
}

// Command 记录一次经签名的北向下发。请求超时时 ID 可能为空。
type Command struct {
	ID        string `json:"id"`
	DeviceID  string `json:"device_id"`
	Kind      string `json:"kind"`
	Result    string `json:"result"`
	ElapsedMS int64  `json:"elapsed_ms"`
	SentMS    int64  `json:"sent_ms"`
}

// Sample 是抽样和异常明细，仅保存溯源所需的标识、时间与状态。
type Sample struct {
	DeviceID      string  `json:"device_id"`
	Method        string  `json:"method"`
	ID            string  `json:"id"`
	SentMS        int64   `json:"sent_ms"`
	AckedMS       int64   `json:"acked_ms"`
	RepliedMS     int64   `json:"replied_ms"`
	Code          int     `json:"code"`
	PropertyTimes []int64 `json:"property_times"`
	EventTimes    []int64 `json:"event_times"`
	Result        string  `json:"result"`
}

// Outcome 汇总一次上报的真实写出、确认与平台应答，不把场景重发算成 SDK 重发。
type Outcome struct {
	ID, Result                 string
	SentMS, AckedMS, RepliedMS int64
	Code, Attempts             int
	Committed                  bool
}
