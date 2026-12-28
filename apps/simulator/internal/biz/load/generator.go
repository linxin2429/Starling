// Package load 以全局的设备编号、速率和时间片驱动可重复的场景负载。
package load

import (
	"math"
	"math/rand/v2"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

// Kind 是上行消息类别。
type Kind string

// 四种类别与场景的 mix 字段对应。
const (
	Property Kind = "property"
	Event    Kind = "event"
	Batch    Kind = "batch"
	Reply    Kind = "reply"
)

// Message 保存生成一条报文所需的最小信息，批量组的序号和时间由首行加偏移得到。
type Message struct {
	Kind                      Kind
	PlannedMS                 int64
	Temperature               float64
	Timestamp                 int64
	Seq, EventNo              int64
	Width, Properties, Events int
	Extra, Replay             bool
	Fault                     *scenario.Action
}

// Method 返回解析后的设备协议方法。
func (m Message) Method() string {
	switch m.Kind {
	case Property:
		return "thing.property.post"
	case Event:
		return "thing.event.sample.post"
	case Batch:
		return "thing.batch.post"
	default:
		return "thing.property.set"
	}
}

// PropertyTime 返回第 i 组属性的采样时刻。
func (m Message) PropertyTime(i int) int64 { return m.Timestamp + int64(i) }

// EventTime 返回第 i 个事件的采样时刻。
func (m Message) EventTime(i int) int64 { return m.Timestamp + int64(m.Properties+i) }

const (
	// holdFlag 置位时，计算量是占用的微秒数，否则是循环次数。
	holdFlag = 1 << 31
	// holdFrom 起按时钟占用：循环次数在空载时校准，满载后同样的循环更慢，45 ms 会超过单条 50 ms 的上限。
	// 更短的耗时接近脚本时钟的 1 ms 精度，仍按循环次数计算。
	holdFrom = 10 * time.Millisecond
)

// Work 将脚本目标耗时转换为帧中的计算量。返回值为零表示不需要额外计算。
func Work(perMS int, d time.Duration) uint32 {
	switch {
	case d <= 0:
		return 0
	case d >= holdFrom:
		return holdFlag | uint32(min(holdFlag-1, float64(d)/float64(time.Microsecond)))
	}
	return uint32(min(holdFlag-1, max(1, math.Round(float64(d)*float64(perMS)/float64(time.Millisecond)))))
}

// RawID 将应答编码的计算量放入帧 ID 后缀。
func (m Message) RawID(id string, perMS int) string {
	if m.Fault != nil && m.Fault.EncodeCost > 0 {
		return id + "_" + strconv.FormatUint(uint64(Work(perMS, m.Fault.EncodeCost)), 36)
	}
	return id
}

// Balance 是一个分组中已经由真实下行应答承担的消息配额。
type Balance struct{ credit atomic.Int64 }

// Add 由实际应答入队的回调调用。
func (b *Balance) Add() { b.credit.Add(1) }

// Consume 让同组的多个提交协程竞争余额，每条实际应答只能抵扣一次。
func (b *Balance) Consume() bool {
	for n := b.credit.Load(); n > 0; n = b.credit.Load() {
		if b.credit.CompareAndSwap(n, n-1) {
			return true
		}
	}
	return false
}

// Generator 保存一台设备的采样序号、伪随机序列和动作列表。仅由负责该设备的提交协程访问。
type Generator struct {
	random            rand.PCG
	group             *scenario.Group
	load              *scenario.Load
	actions           []*scenario.Action
	last, seq, events int64
}

// NewGenerator 只以固定种子和全局序号初始化，独立于分片数。
func NewGenerator(s *scenario.Scenario, d scenario.Device) Generator {
	g := Generator{random: *rand.NewPCG(*s.Seed, uint64(max(d.Number, 0))), group: &s.Groups[d.Group], load: &s.Load}
	for i := range s.Actions {
		a := &s.Actions[i]
		if a.Select.Group == g.group.Name && a.Type != "disconnect" && a.Type != "load_scale" &&
			a.Select.Rank(d.Index) >= 0 {
			g.actions = append(g.actions, a)
		}
	}
	return g
}

func (g *Generator) category() Kind {
	m := g.group.Mix
	roll := int(g.random.Uint64() % 100)
	switch {
	case roll < m.Property:
		return Property
	case roll < m.Property+m.Event:
		return Event
	case roll < m.Property+m.Event+m.Batch:
		return Batch
	default:
		return Reply
	}
}

// Scheduled 使用统一的计划发送时刻生成双属性行，排队或迟发不能改变采样时刻。
func (g *Generator) Scheduled(offset time.Duration, plannedMS, nowMS int64) Message {
	if g.group.Profile != "json2" {
		return g.Next(offset, nowMS)
	}
	g.seq++
	return Message{
		Kind: Property, PlannedMS: plannedMS, Timestamp: plannedMS - scenario.SampleLeadMS,
		Seq: g.seq, Temperature: *g.group.Temperature, Width: 2, Properties: 1,
	}
}

// Next 依据计划时刻选择动作，依据实际生成时刻分配行时间。严格单调，避免 TDengine 同时刻覆盖。
func (g *Generator) Next(offset time.Duration, nowMS int64) Message {
	m := Message{Kind: g.category(), Timestamp: max(nowMS, g.last+1)}
	for _, a := range g.actions {
		if offset < a.Offset || offset >= a.Offset+a.Duration {
			continue
		}
		switch a.Type {
		case "resend":
			m.Replay = m.Kind != Reply
		case "raw_fault":
			if m.Kind == Property && float64(g.random.Uint64()>>11)/(1<<53) < *a.Probability {
				m.Fault = a
			}
		}
	}
	g.rows(&m)
	return m
}

func (g *Generator) rows(m *Message) {
	switch m.Kind {
	case Property:
		m.Properties = 1
		if g.group.Profile == "json32" {
			m.Extra = float64(g.random.Uint64()>>11)/(1<<53) < g.load.ExtRatio
		}
	case Event:
		m.Events = 1
	case Batch:
		m.Properties, m.Events = g.load.Batch.TimeGroups, g.load.Batch.EventPoints
	case Reply:
		return
	}
	if m.Properties > 0 {
		m.Width = scenario.Width(g.group.Profile)
		if n := g.group.ColumnSets; n != nil {
			m.Width -= int(g.seq % int64(*n))
		} else if g.random.Uint64()%5 == 0 {
			m.Width /= 2
		}
		m.Seq = g.seq + 1
		g.seq += int64(m.Properties)
	}
	if m.Events > 0 {
		m.EventNo = g.events + 1
		g.events += int64(m.Events)
	}
	g.last = m.Timestamp + int64(m.Properties+m.Events) - 1
}
