package ledger

import "time"

// Second 是脚本故障场景的秒级统计。以阶段开始时刻为第一个窗口的起点，
// 按真实写出时刻归属，保留要求应答的上行的延迟分桶供注入窗口重新聚合。
type Second struct {
	Phase         string    `json:"phase"`
	Group         string    `json:"group"`
	StartMS       int64     `json:"start_ms"`
	Sent          int64     `json:"sent"`
	ReplyExpected int64     `json:"reply_expected"`
	OK            int64     `json:"ok"`
	Code6801      int64     `json:"code_6801"`
	Code6802      int64     `json:"code_6802"`
	LastOK        int64     `json:"last_success_sent_ms"`
	FirstReply    int64     `json:"first_success_replied_ms"`
	Reply         Histogram `json:"reply_histogram"`
}

type secondKey struct {
	phase, group string
	ms           int64
}

func newSecond(phase, group string, startMS int64) Second {
	return Second{Phase: phase, Group: group, StartMS: startMS, Reply: Histogram{}}
}

func (s *Second) observe(o Outcome, request bool) {
	s.Sent++
	if !request {
		return
	}
	if o.Committed {
		s.ReplyExpected++
	}
	if o.RepliedMS > 0 {
		s.Reply.Observe(time.Duration(o.RepliedMS-o.SentMS) * time.Millisecond)
	}
	switch o.Code {
	case 200:
		if o.Committed {
			s.OK++
			s.success(o.SentMS, o.RepliedMS)
		}
	case 6801:
		s.Code6801++
	case 6802:
		s.Code6802++
	}
}

func (s *Second) success(sent, replied int64) {
	s.LastOK = max(s.LastOK, sent)
	if replied > 0 && (s.FirstReply == 0 || replied < s.FirstReply) {
		s.FirstReply = replied
	}
}

func (r *Report) mergeSeconds(index map[secondKey]int, parts []Second) {
	for i := range parts {
		p := &parts[i]
		key := secondKey{p.Phase, p.Group, p.StartMS}
		j, ok := index[key]
		if !ok {
			j = len(r.Seconds)
			index[key] = j
			r.Seconds = append(r.Seconds, newSecond(p.Phase, p.Group, p.StartMS))
		}
		s := &r.Seconds[j]
		s.Sent += p.Sent
		s.ReplyExpected += p.ReplyExpected
		s.OK += p.OK
		s.Code6801 += p.Code6801
		s.Code6802 += p.Code6802
		s.success(p.LastOK, p.FirstReply)
		s.Reply.merge(p.Reply)
	}
}
