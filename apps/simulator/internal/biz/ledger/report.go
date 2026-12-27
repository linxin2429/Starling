package ledger

import (
	"math"
	"slices"
	"time"
)

// Histogram 的非零桶上界依次扩大 1.019 倍。以桶上界估计分位数，相对误差小于 2%。
type Histogram map[int]int64

// Observe 以纳秒为基础单位记录非负耗时。
func (h Histogram) Observe(d time.Duration) {
	if d <= 0 {
		h[-1]++
		return
	}
	k := int(math.Ceil(math.Log(float64(d)) / math.Log(1.019)))
	h[k]++
}

// Millis 合并后仍从原始桶计算，不对分片的分位数取平均。
func (h Histogram) Millis(p float64) float64 {
	var n int64
	for _, v := range h {
		n += v
	}
	left := int64(math.Ceil(float64(n) * p))
	keys := make([]int, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		left -= h[k]
		if left <= 0 {
			if k < 0 {
				return 0
			}
			return math.Pow(1.019, float64(k)) / float64(time.Millisecond)
		}
	}
	return 0
}

func (h Histogram) merge(other Histogram) {
	for k, v := range other {
		h[k] += v
	}
}

// Group 汇总一个分组在一个阶段内的负载。
type Group struct {
	LastSlow      int64            `json:"last_slow_sent_ms"`
	LastError     int64            `json:"last_error_sent_ms"`
	LastOK        int64            `json:"last_success_sent_ms"`
	Phase         string           `json:"phase"`
	Group         string           `json:"group"`
	Measure       bool             `json:"measure"`
	Sent          int64            `json:"sent"`
	Acked         int64            `json:"acked"`
	ReplyExpected int64            `json:"reply_expected"`
	OK            int64            `json:"ok"`
	Code6801      int64            `json:"code_6801"`
	Code6802      int64            `json:"code_6802"`
	Unassigned    int64            `json:"unassigned"`
	SuccessRate   float64          `json:"success_rate"`
	CommitP99MS   float64          `json:"commit_p99_ms"`
	ReplyP50MS    float64          `json:"reply_p50_ms"`
	ReplyP95MS    float64          `json:"reply_p95_ms"`
	ReplyP99MS    float64          `json:"reply_p99_ms"`
	Commit        Histogram        `json:"commit_histogram"`
	Reply         Histogram        `json:"reply_histogram"`
	Results       map[string]int64 `json:"results"`

	// LastUnassigned6801 是最近一次未归属的 6801 的到达时刻，这类应答没有对应的发送时刻。
	LastUnassigned6801 int64 `json:"last_unassigned_6801_ms"`
}

func newGroup(phase, name string, measure bool) Group {
	return Group{
		Phase: phase, Group: name, Measure: measure,
		Commit: Histogram{}, Reply: Histogram{}, Results: map[string]int64{},
	}
}

func (g *Group) observe(o Outcome, request bool) {
	g.Sent++
	g.Results[o.Result]++
	if o.Committed {
		g.Acked++
	}
	if o.SentMS > 0 && o.AckedMS > 0 {
		g.Commit.Observe(time.Duration(o.AckedMS-o.SentMS) * time.Millisecond)
	}
	if !request {
		return
	}
	if o.Committed {
		g.ReplyExpected++
	}
	if o.SentMS > 0 && o.RepliedMS > 0 {
		g.Reply.Observe(time.Duration(o.RepliedMS-o.SentMS) * time.Millisecond)
	}
	switch o.Code {
	case 200:
		if o.Committed {
			g.OK++
		}
	case 6801:
		g.Code6801++
	case 6802:
		g.Code6802++
	}
}

func (g *Group) merge(other *Group) {
	g.LastSlow = max(g.LastSlow, other.LastSlow)
	g.LastError = max(g.LastError, other.LastError)
	g.LastOK = max(g.LastOK, other.LastOK)
	g.LastUnassigned6801 = max(g.LastUnassigned6801, other.LastUnassigned6801)
	g.Sent += other.Sent
	g.Acked += other.Acked
	g.ReplyExpected += other.ReplyExpected
	g.OK += other.OK
	g.Code6801 += other.Code6801
	g.Code6802 += other.Code6802
	g.Unassigned += other.Unassigned
	g.Commit.merge(other.Commit)
	g.Reply.merge(other.Reply)
	for k, v := range other.Results {
		g.Results[k] += v
	}
}

func (g *Group) summarize() {
	if g.ReplyExpected != 0 {
		g.SuccessRate = float64(g.OK) / float64(g.ReplyExpected)
	}
	g.CommitP99MS = g.Commit.Millis(.99)
	g.ReplyP50MS = g.Reply.Millis(.5)
	g.ReplyP95MS = g.Reply.Millis(.95)
	g.ReplyP99MS = g.Reply.Millis(.99)
}

// Minute 按计量阶段起点每分钟记录目标和实际负载。
type Minute struct {
	Phase          string  `json:"phase"`
	StartMS        int64   `json:"start_ms"`
	Target         float64 `json:"uplink_target"`
	Actual         int     `json:"uplink_actual"`
	CommandsTarget float64 `json:"commands_target"`
	Commands       int     `json:"commands"`
}

// Report 是单个分片或合并后的报告。Total 只统计计量阶段，Groups 保留所有阶段便于定位延迟。
type Report struct {
	ID          string          `json:"run_id"`
	Scenario    string          `json:"scenario"`
	Digest      string          `json:"digest"`
	Valid       bool            `json:"valid"`
	Checks      map[string]bool `json:"checks"`
	Devices     int             `json:"devices"`
	Connected   int             `json:"connected"`
	LastUpMS    int64           `json:"last_up_ms"`
	Unexpected  int             `json:"unexpected_disconnects"`
	MuteSkipped int             `json:"mute_skipped"`
	Replayed    int64           `json:"replayed"`
	Unassigned  int64           `json:"unassigned"`
	Anomalies   int64           `json:"anomalies"`
	Commands    map[string]int  `json:"commands"`
	Total       Group           `json:"total"`
	Groups      []Group         `json:"groups"`
	Minutes     []Minute        `json:"minutes"`
	Seconds     []Second        `json:"seconds,omitempty"`
	Lag         Histogram       `json:"schedule_lag_histogram"`
	LagP99MS    float64         `json:"schedule_lag_p99_ms"`
	Verify      map[string]int  `json:"verify,omitempty"`
}

func (r *Report) finalize() {
	r.Total = newGroup("all", "all", true)
	for i := range r.Groups {
		g := &r.Groups[i]
		g.summarize()
		if g.Measure {
			r.Total.merge(g)
		}
	}
	r.Total.summarize()
	r.LagP99MS = r.Lag.Millis(.99)
	r.Valid = true
	for _, ok := range r.Checks {
		r.Valid = r.Valid && ok
	}
}

// Merge 对已核验分片身份和时间线的报告求和。任意分片的无效结论都予以保留。
func Merge(parts []Report) Report {
	r := Report{Checks: map[string]bool{}, Commands: map[string]int{}, Lag: Histogram{}}
	groups := map[[2]string]int{}
	windows := map[int64]int{}
	seconds := map[secondKey]int{}
	for i := range parts {
		p := &parts[i]
		r.ID, r.Scenario, r.Digest = p.ID, p.Scenario, p.Digest
		r.Devices += p.Devices
		r.Connected += p.Connected
		r.LastUpMS = max(r.LastUpMS, p.LastUpMS)
		r.Unexpected += p.Unexpected
		r.MuteSkipped += p.MuteSkipped
		r.Replayed += p.Replayed
		r.Anomalies += p.Anomalies
		r.Unassigned += p.Unassigned
		r.Lag.merge(p.Lag)
		for k, n := range p.Commands {
			r.Commands[k] += n
		}
		for k, ok := range p.Checks {
			prev, known := r.Checks[k]
			r.Checks[k] = ok && (!known || prev)
		}
		for j := range p.Groups {
			g := &p.Groups[j]
			key := [2]string{g.Phase, g.Group}
			ix, ok := groups[key]
			if !ok {
				ix = len(r.Groups)
				groups[key] = ix
				r.Groups = append(r.Groups, newGroup(g.Phase, g.Group, g.Measure))
			}
			r.Groups[ix].merge(g)
		}
		for _, m := range p.Minutes {
			ix, ok := windows[m.StartMS]
			if !ok {
				windows[m.StartMS] = len(r.Minutes)
				r.Minutes = append(r.Minutes, m)
				continue
			}
			w := &r.Minutes[ix]
			w.Target += m.Target
			w.Actual += m.Actual
			w.CommandsTarget += m.CommandsTarget
			w.Commands += m.Commands
		}
		r.mergeSeconds(seconds, p.Seconds)
	}
	r.finalize()
	return r
}
