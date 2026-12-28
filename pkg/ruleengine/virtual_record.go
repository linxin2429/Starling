package ruleengine

import "encoding/json/v2"

func (s *simulator) record(e *virtualEvent, r Record) {
	if !s.active() {
		return
	}
	r.Object, r.Ordinal = e.object, e.ordinal
	if r.EventTime.IsZero() {
		r.EventTime = e.at
	}
	r.EventTime = r.EventTime.UTC()
	if e.run != nil {
		r.Path = e.run.prefix + r.Path
	}
	if !s.charge(r) {
		s.stop("TRUNCATED", "OUTPUT_BYTES", e)
		return
	}
	s.result.Trace = append(s.result.Trace, r)
}

func (s *simulator) appendPending(r Record) {
	if !s.active() {
		return
	}
	if !s.charge(r) {
		s.stop("TRUNCATED", "OUTPUT_BYTES", &virtualEvent{at: r.EventTime, ordinal: r.Ordinal, object: r.Object})
		return
	}
	s.result.Pending = append(s.result.Pending, r)
}

// 预留结果元数据及首个未处理项。按 JSON 文本计量覆盖二进制消息的开销。
func (s *simulator) charge(r Record) bool {
	data, err := json.Marshal(r, json.OmitZeroStructFields(true))
	if err != nil || s.bytes+len(data)+1 > simBytes-1024 {
		return false
	}
	s.bytes += len(data) + 1
	return true
}

func (s *simulator) stop(status, reason string, e *virtualEvent) {
	if !s.active() {
		return
	}
	s.result.Status, s.result.Reason = status, reason
	r := Record{
		EventTime: e.at.UTC(), Ordinal: e.ordinal, Object: e.object, Path: e.receipt.Path,
		Kind: "UNPROCESSED", Reason: reason,
	}
	if e.run != nil {
		r.Path = e.run.prefix + r.Path
	}
	if len(r.Object)+len(r.Path) > 512 {
		r.Object, r.Path = "", ""
	}
	s.result.Trace = append(s.result.Trace, r)
}
