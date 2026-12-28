package ledger

import (
	"sync"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
)

// Stats 只在短临界区内累计计数或追加记录。运行结束后调用 Close 计算最终分位数。
type Stats struct {
	mu                    sync.Mutex
	run                   *Run
	result                Report
	groups                int
	firstMinute           []int
	firstSecond           []int
	lagging, observations int64
	Commands              []Command
	Samples, Anomalies    []Sample
}

// NewStats 预先分配每个阶段及每分钟的存储。
func NewStats(run *Run, groups []string) *Stats {
	s := &Stats{run: run, groups: len(groups)}
	s.result = Report{
		ID: run.ID, Scenario: run.Scenario, Digest: run.Digest, Devices: run.Devices,
		Checks: map[string]bool{"online": false, "clock": false, "records": true, "downlink": true, "load": true},
		Lag:    Histogram{}, Commands: map[string]int{},
	}
	for _, p := range run.Phases {
		for _, group := range groups {
			s.result.Groups = append(s.result.Groups, newGroup(p.Name, group, p.Measure))
		}
		if run.Scenario == "p2-script-alloc" || run.Scenario == "p2-script-pool-down" {
			s.firstSecond = append(s.firstSecond, len(s.result.Seconds))
			for at := p.StartMS; at < p.EndMS; at += 1000 {
				for _, group := range groups {
					s.result.Seconds = append(s.result.Seconds, newSecond(p.Name, group, at))
				}
			}
		}
		s.firstMinute = append(s.firstMinute, len(s.result.Minutes))
		if p.Measure || run.Sampling != nil {
			for at := p.StartMS; at < p.EndMS; at += Window {
				s.result.Minutes = append(s.result.Minutes, Minute{Phase: p.Name, StartMS: at})
			}
		}
	}
	return s
}

// Check 提交独立的运行有效性条件。
func (s *Stats) Check(name string, ok bool) { s.mu.Lock(); s.result.Checks[name] = ok; s.mu.Unlock() }

// Connection 以实际 CONNACK 时间和关闭时刻为准，不计入结束收尾时的主动断开。
func (s *Stats) Connection(c Connection) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.Event == "up" {
		s.result.Connected++
		s.result.LastUpMS = max(s.result.LastUpMS, c.MS)
		return
	}
	s.result.Connected--
	if c.By == "sim" {
		return
	}
	for _, p := range s.run.Phases {
		if p.Measure && c.MS >= p.StartMS && c.MS < p.EndMS {
			s.result.Unexpected++
			return
		}
	}
}

// Skipped 统计未能在 30 秒内清空收发而放弃静默的设备。
func (s *Stats) Skipped() { s.mu.Lock(); s.result.MuteSkipped++; s.mu.Unlock() }

// Scheduled 累加设备时间片和北向调度的实际与目标数。
func (s *Stats) Scheduled(phase int, ms int64, target float64, actual int, down float64, issued int) {
	p := s.run.Phases[phase]
	if !p.Measure && s.run.Sampling == nil {
		return
	}
	ix := s.firstMinute[phase] + int((ms-p.StartMS)/Window)
	s.mu.Lock()
	defer s.mu.Unlock()
	m := &s.result.Minutes[ix]
	m.Target += target
	if s.run.Sampling == nil {
		m.Actual += actual
	}
	m.CommandsTarget += down
	m.Commands += issued
}

// Lag 对 100 ms 的边界做精确计数，避免分桶的相对误差影响验收。
func (s *Stats) Lag(phase int, d time.Duration) {
	if !s.run.Phases[phase].Measure {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.result.Lag.Observe(d)
	s.observations++
	if d > 100*time.Millisecond {
		s.lagging++
	}
}

// Command 记录每次北向请求。只有计量期内的限流影响有效性。
func (s *Stats) Command(phase int, c Command) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Commands = append(s.Commands, c)
	s.result.Commands[c.Result]++
	if c.Result == "rate_limited" && s.run.Phases[phase].Measure {
		s.result.Checks["downlink"] = false
	}
}

// Complete 双属性上报由计划序号确定阶段。其他上报按实际写出时刻归入阶段。
func (s *Stats) Complete(group int, d *Device, p *Flight) {
	d.Finish(p.Message, p.Outcome)
	phase := p.Phase
	if ms := p.Outcome.SentMS; ms > 0 && p.Message.PlannedMS == 0 {
		for i, period := range s.run.Phases {
			if ms >= period.StartMS && ms < period.EndMS {
				phase = i
				break
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g := &s.result.Groups[phase*s.groups+group]
	if period := s.run.Phases[phase]; p.Message.PlannedMS != 0 {
		ms := p.Outcome.SentMS
		if ms >= period.StartMS && ms < period.EndMS {
			ix := s.firstMinute[phase] + int((ms-period.StartMS)/Window)
			s.result.Minutes[ix].Actual++
		}
	}
	request := p.Message.Kind != load.Reply
	g.observe(p.Outcome, request)
	s.recordTiming(g, phase, group, p.Outcome, request)
	if p.Outcome.Result != "ok" {
		s.result.Anomalies++
		if len(s.Anomalies) < 100000 {
			s.Anomalies = append(s.Anomalies, d.Trace(p.Message, p.Outcome))
		}
	} else if p.Sampled && p.Message.Kind != load.Reply {
		s.Samples = append(s.Samples, d.Trace(p.Message, p.Outcome))
	}
}

func (s *Stats) recordTiming(g *Group, phase, group int, o Outcome, request bool) {
	if request {
		if o.Result == "ok" {
			g.LastOK = max(g.LastOK, o.SentMS)
		} else {
			g.LastError = max(g.LastError, o.SentMS)
		}
		if o.RepliedMS == 0 || o.RepliedMS-o.SentMS > 60000 {
			g.LastSlow = max(g.LastSlow, o.SentMS)
		}
	}
	if len(s.firstSecond) == 0 {
		return
	}
	p := s.run.Phases[phase]
	if o.SentMS >= p.StartMS && o.SentMS < p.EndMS && o.SentMS != 0 {
		i := s.firstSecond[phase] + int((o.SentMS-p.StartMS)/1000)*s.groups + group
		s.result.Seconds[i].observe(o, request)
	}
}

// Replayed 表示用原始字节实际重发了一条场景消息。
func (s *Stats) Replayed() { s.mu.Lock(); s.result.Replayed++; s.mu.Unlock() }

// Unassigned 统计不能唯一配对的应答；能定位到无须应答帧的故障也计入错误码。ms 为应答到达时刻。
func (s *Stats) Unassigned(phase, group, code int, ms int64, ambiguous bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g := &s.result.Groups[phase*s.groups+group]
	if ambiguous {
		g.Unassigned++
		s.result.Unassigned++
	}
	switch code {
	case 6801:
		g.Code6801++
		g.LastUnassigned6801 = max(g.LastUnassigned6801, ms)
	case 6802:
		g.Code6802++
	}
}

func achieved(actual int, target float64) bool {
	return float64(actual)+1e-6 >= 0.99*target && float64(actual)-1e-6 <= 1.01*target
}

// Close 在所有设备和北向请求完成后生成最终报告并补齐运行清单。
func (s *Stats) Close() Report {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := &s.result
	r.Checks["schedule_lag"] = s.lagging*100 <= s.observations
	if s.run.Sampling != nil {
		r.Checks["sampling"] = s.observations > 0 && len(s.Samples) > 0 && r.Unassigned == 0
	}
	r.Checks["disconnects"] = s.run.ExpectDisconnect || r.Unexpected == 0
	for _, m := range r.Minutes {
		if !achieved(m.Actual, m.Target) {
			r.Checks["load"] = false
		}
		if !achieved(m.Commands, m.CommandsTarget) {
			r.Checks["downlink"] = false
		}
	}
	r.finalize()
	s.run.Unassigned = r.Unassigned
	s.run.Samples = len(s.Samples)
	s.run.Valid = new(r.Valid)
	s.run.Checks = r.Checks
	return *r
}
