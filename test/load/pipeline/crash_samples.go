package pipeline

import (
	"time"

	"google.golang.org/grpc/codes"

	"github.com/linxin2429/Starling/test/load/scriptproxy"
)

type decodePressure struct {
	overlap, slow, armed int
}

// E 的计算帧注入持续整个 crash，只有初段同时注入 A 的进程崩溃，两个窗口分别记录。
func (s *decodePressure) observe(event scriptproxy.Event, tenant string, phase period, arm, stop int64) {
	if event.Kind != "decode" || event.TenantID != tenant {
		return
	}
	start := event.Time.Add(-event.Duration).UnixMilli()
	if start < phase.Start || start >= phase.End {
		return
	}
	if start < stop && event.Time.UnixMilli() >= arm {
		s.overlap++
	}
	if event.Code != codes.OK || event.Count < 13 || event.Duration <= 500*time.Millisecond {
		return
	}
	s.slow++
	if start >= arm && event.Time.UnixMilli() <= stop {
		s.armed++
	}
}

func (p *crashProxy) recordPressure(r *record, tenant string, phase period) {
	var samples decodePressure
	for _, proxy := range p.instances {
		for _, event := range proxy.Events() {
			samples.observe(event, tenant, phase, r.Events["proxy_start"], r.Events["proxy_stop"])
		}
	}
	r.observe("crash.decode_over_500ms", float64(samples.slow))
	r.observe("proxy.decode_over_500ms", float64(samples.armed))
	r.observe("proxy.e_decode_overlap", float64(samples.overlap))
}

func (j *job) crashSamples(t timeline, r report, p period) error {
	events := j.r.Events
	start, opened, stop := events["proxy_start"], events["a_circuit_open"], events["proxy_stop"]
	if start < p.Start || opened < start || stop < opened || stop+60000 > p.End {
		return invalid("A 熔断时间或代理注入窗口无效")
	}
	if j.r.Metrics["proxy.kills_before_open"] < 1 || j.r.Metrics["proxy.e_decode_overlap"] < 1 {
		return invalid("A 熔断前未实际终止进程或注入期无同池 E 解码调用")
	}
	if j.r.Metrics["crash.decode_over_500ms"] < 100 {
		return invalid("E 的 40ms 计算帧注入期间超过 500ms 且不少于 13 条的成功 DecodeRaw 少于 100 次")
	}
	if err := r.crashReplies(p, opened, stop); err != nil {
		return err
	}
	recovery, err := t.phase("recover")
	if err != nil {
		return err
	}
	recovery.Start = max(recovery.Start, events["e_circuit_closed"])
	e, err := r.section(recovery, "e")
	if err != nil {
		return err
	}
	if e.OK != e.Expected {
		return failed("误伤恢复后 E 成功 %d，已确认 %d", e.OK, e.Expected)
	}
	return nil
}

func (r report) crashReplies(p period, opened, stop int64) error {
	a, err := r.group("crash", "a")
	if err != nil {
		return err
	}
	// A 的报文转存后有多条未应答，解码失败的应答不带标识，只能按到达时刻判断。
	rejected, recovered := a.Unmatched > opened, false
	for i := range r.Seconds {
		s := &r.Seconds[i]
		if s.Phase != p.Name || s.At+1000 > p.End {
			continue
		}
		if s.Group == "a" && s.At > opened && s.Code6801 > 0 {
			rejected = true
		}
		if s.recovered(stop) {
			recovered = true
		}
	}
	if !rejected {
		return failed("调用方熔断打开后的 A 未观察到 6801")
	}
	b, err := r.group("crash", "b")
	if err != nil {
		return err
	}
	// 熔断关闭前转存的报文排在同池积压之后，只要求 60 秒后发送的报文及时应答，此前发送的最终成功。
	if !recovered || b.LastSlow > stop+60000 || b.LastError > stop || b.LastOK <= stop {
		return failed("停止注入后 B 未在 60 秒内恢复")
	}
	return nil
}

func (s *scriptSecond) recovered(stop int64) bool {
	return s.Group == "b" && s.At > stop && s.FirstReply >= s.At && s.FirstReply <= stop+60000
}
