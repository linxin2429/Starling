package ledger

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

// Device 的计数由 SDK 回调和时间片调度器并发写入，运行完成后由文件写入器独占。
type Device struct {
	mu        sync.Mutex
	Uplinks   []Uplink
	Downlinks map[string]*Downlink
	lastID    uint64
	valid     bool
}

// NewDevice 将每个类别的五个向量放进一块连续内存。只有会发送超长属性的设备才分配第三类向量。
func NewDevice(device, tenant, product string, start, end int64, ext bool) *Device {
	base := start / Window * Window
	n := int((end - base + Window - 1) / Window)
	kinds := []string{"property", "event"}
	if ext {
		kinds = append(kinds, "ext")
	}
	d := &Device{Uplinks: make([]Uplink, len(kinds)), valid: true}
	arena := make([]uint16, n*5*len(kinds))
	for i, k := range kinds {
		d.Uplinks[i] = Uplink{
			DeviceID: device, ProductID: product, TenantID: tenant, Kind: k, BaseMS: base,
			Acked: arena[:n:n], Unresolved: arena[n : 2*n : 2*n], Rejected: arena[2*n : 3*n : 3*n],
			Resent: arena[3*n : 4*n : 4*n], Replayed: arena[4*n : 5*n : 5*n],
		}
		arena = arena[5*n:]
	}
	return d
}

// Valid 检查计数未溢出、记录覆盖所有采样窗口。
func (d *Device) Valid() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.valid
}

// Enqueued 按入队顺序压缩属性 seq 到报文 ID 的映射。SDK 的应用应答可以早于入队调用返回。
func (d *Device) Enqueued(m load.Message, id string) {
	if m.Properties == 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	u := &d.Uplinks[0]
	prefix, serial, ok := strings.Cut(id, "-")
	serial, _, _ = strings.Cut(serial, "_")
	number, err := strconv.ParseUint(serial, 36, 64)
	if u.IDPrefix == "" {
		u.IDPrefix = prefix + "-"
	}
	if !ok || err != nil || number <= d.lastID || number-d.lastID > math.MaxUint16 ||
		prefix+"-" != u.IDPrefix || m.Properties < 0 || m.Properties > math.MaxUint8 {
		d.valid = false
		return
	}
	u.IDSteps = append(u.IDSteps, uint16(number-d.lastID)) //nolint:gosec // G115：已检查序号差
	u.IDRows = append(u.IDRows, RowCount(m.Properties))
	d.lastID = number
}

// MessageID 从异常序号推出设备生成的原始报文标识。忙循环场景无需核对这个带后缀的 ID。
func (u *Uplink) MessageID(seq int64) (string, bool) {
	if seq < 1 || len(u.IDSteps) != len(u.IDRows) {
		return "", false
	}
	var n uint64
	for i, rows := range u.IDRows {
		n += uint64(u.IDSteps[i])
		seq -= int64(rows)
		if seq <= 0 {
			return u.IDPrefix + strconv.FormatUint(n, 36), true
		}
	}
	return "", false
}

// Finish 每条原始消息只调用一次。独立记录平台拒绝、未确认和 SDK 重发。
func (d *Device) Finish(m load.Message, o Outcome) {
	if m.Kind == load.Reply {
		return
	}
	rejected := o.Result == "rejected" || o.Code != 0 && o.Code != 200
	d.mu.Lock()
	defer d.mu.Unlock()
	if m.Properties > 0 {
		u := &d.Uplinks[0]
		if m.PlannedMS != 0 {
			d.recordSample(u, m, o)
		}
		last := m.Seq + int64(m.Properties) - 1
		if o.Attempts > 0 || o.Committed {
			u.MaxSentSeq = max(u.MaxSentSeq, last)
		}
		if o.Committed && !rejected {
			u.MaxAckedSeq = max(u.MaxAckedSeq, last)
		}
	}
	d.each(m, func(u *Uplink, i int) {
		field := u.Unresolved
		switch {
		case rejected:
			field = u.Rejected
		case o.Committed:
			field = u.Acked
		}
		d.add(field, i, 1)
		d.add(u.Resent, i, max(o.Attempts-1, 0))
	})
}

// 应答可能跨阶段且乱序返回，按序号写入实际发送和应答时间，保留中间空洞。
func (d *Device) recordSample(u *Uplink, m load.Message, o Outcome) {
	if m.Seq < 1 || m.Seq > int64(len(u.Acked))*Window/scenario.Tick.Milliseconds() ||
		o.SentMS < m.PlannedMS || o.RepliedMS < o.SentMS || o.AckedMS < o.SentMS ||
		!o.Committed || o.Result != "ok" || o.Code != 200 {
		d.valid = false
		return
	}
	for int64(len(u.SentMS)) < m.Seq {
		u.SentMS = append(u.SentMS, 0)
		u.RepliedMS = append(u.RepliedMS, 0)
	}
	i := m.Seq - 1
	if u.SentMS[i] != 0 {
		d.valid = false
		return
	}
	u.SentMS[i], u.RepliedMS[i] = o.SentMS, o.RepliedMS
}

// Replay 仅记场景主动重发，不放宽核对上限。
func (d *Device) Replay(m load.Message) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.each(m, func(u *Uplink, i int) { d.add(u.Replayed, i, 1) })
}

// Exclude 只排除收到无法归属的透传应答时涉及的行窗口。
func (d *Device) Exclude(m load.Message) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.each(m, func(u *Uplink, i int) {
		if !slices.Contains(u.Excluded, i) {
			u.Excluded = append(u.Excluded, i)
		}
	})
}

func (d *Device) add(v []uint16, i, n int) {
	if n < 0 || n > math.MaxUint16-int(v[i]) {
		d.valid = false
		return
	}
	v[i] += uint16(n) //nolint:gosec // G115：已检查剩余容量
}

func (d *Device) each(m load.Message, fn func(*Uplink, int)) {
	visit := func(which int, t int64) {
		base := d.Uplinks[0].BaseMS
		i := int((t - base) / Window)
		if t < base || which >= len(d.Uplinks) || i >= len(d.Uplinks[0].Acked) {
			d.valid = false
			return
		}
		fn(&d.Uplinks[which], i)
	}
	for i := range m.Properties {
		visit(0, m.PropertyTime(i))
	}
	for i := range m.Events {
		visit(1, m.EventTime(i))
	}
	if m.Extra {
		visit(2, m.Timestamp)
	}
}

// Receive 在下行处理前记录收到次数，重复消息也计入。
func (d *Device) Receive(method, id string, ms int64) {
	if id == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Downlinks == nil {
		d.Downlinks = map[string]*Downlink{}
	}
	row := d.Downlinks[id]
	if row == nil {
		row = &Downlink{DeviceID: d.Uplinks[0].DeviceID, ID: id, Method: method, FirstMS: ms}
		d.Downlinks[id] = row
	} else if row.Received == 1 {
		row.SecondMS = ms
	}
	row.Received++
}

// Done 仅记录真实执行，幂等重放不递增执行次数。
func (d *Device) Done(id string, code int, executed, replied bool, ms int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	row := d.Downlinks[id]
	if row == nil {
		return
	}
	if executed {
		row.Executed++
	}
	if row.Code == 0 || executed {
		row.Code = code
	}
	if replied && row.RepliedMS == 0 {
		row.RepliedMS = ms
	}
}

// Trace 构造一条供核对的抽样或异常记录。
func (d *Device) Trace(m load.Message, o Outcome) Sample {
	s := Sample{
		DeviceID: d.Uplinks[0].DeviceID, Method: m.Method(), ID: o.ID, SentMS: o.SentMS,
		AckedMS: o.AckedMS, RepliedMS: o.RepliedMS, Code: o.Code, Result: o.Result,
	}
	for i := range m.Properties {
		s.PropertyTimes = append(s.PropertyTimes, m.PropertyTime(i))
	}
	for i := range m.Events {
		s.EventTimes = append(s.EventTimes, m.EventTime(i))
	}
	return s
}

// Working 表示已经收到了下行，但处理结果尚未写入。由静默动作等待队列清空时使用。
func (d *Device) Working() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, v := range d.Downlinks {
		if v.Code == 0 {
			return true
		}
	}
	return false
}
