package verify

import (
	"context"
	"errors"
	"slices"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func (e *Engine) sample(ctx context.Context, r *Result, s *ledger.Sample) error {
	p := e.devices[s.DeviceID]
	if p == nil || s.ID == "" || len(s.PropertyTimes)+len(s.EventTimes) == 0 {
		return errors.New("非法上行样本")
	}
	q := e.series(p, e.span)
	traces, err := e.TD.Traces(ctx, q, s.DeviceID, s.ID)
	if err != nil {
		return err
	}
	issue := Issue{Device: s.DeviceID, ID: s.ID, At: s.SentMS, Kind: "sample"}
	if len(traces) == 0 && (e.outage || e.columnSets) {
		// 回放承诺不包括因故障丢弃的 msg_log。仍然核对属性时间与整段事件条数。
		r.Excluded++
	} else {
		i := slices.IndexFunc(traces, func(v Trace) bool {
			return !v.Duplicate && v.Code == 200 && v.ID == s.ID && v.Events == len(s.PropertyTimes)+len(s.EventTimes)
		})
		if i < 0 {
			issue.Diagnosis = "样本没有成功处理的追踪记录"
			r.retry = true
			r.wrong(issue)
			return nil
		}
		issue.Mid = traces[i].Mid
		if err := e.sampleEvents(ctx, q, r, s, issue); err != nil {
			return err
		}
	}
	r.Samples++
	return e.sampleProperties(ctx, q, r, s, issue)
}

func (e *Engine) sampleProperties(ctx context.Context, q Series, r *Result, s *ledger.Sample, issue Issue) error {
	if len(s.PropertyTimes) == 0 {
		return nil
	}
	q.Span = Span{slices.Min(s.PropertyTimes), slices.Max(s.PropertyTimes) + 1}
	points, err := e.TD.Points(ctx, q, s.DeviceID)
	if err != nil {
		return err
	}
	for _, ms := range s.PropertyTimes {
		if !slices.ContainsFunc(points, func(v Point) bool { return v.MS == ms }) {
			issue.Diagnosis = "属性样本时间戳未命中"
			issue.At = ms
			r.retry = true
			r.wrong(issue)
		}
	}
	return nil
}

func (e *Engine) sampleEvents(ctx context.Context, q Series, r *Result, s *ledger.Sample, issue Issue) error {
	if len(s.EventTimes) == 0 {
		return nil
	}
	mids, err := derive(issue.Mid, len(s.PropertyTimes), len(s.EventTimes))
	if err != nil {
		return err
	}
	q.Span = Span{slices.Min(s.EventTimes), slices.Max(s.EventTimes) + 1}
	counts, err := e.TD.Events(ctx, q, s.DeviceID, mids)
	if err != nil {
		return err
	}
	for _, mid := range mids {
		if counts[mid] == 1 {
			continue
		}

		issue.Mid = mid
		issue.Expected = 1
		issue.Actual = int64(counts[mid])
		issue.Diagnosis = "事件抽样未唯一命中"
		r.retry = true
		r.wrong(issue)
	}
	return nil
}

// 同一信封拆出的属性在前，事件在后，编号跨类型递增。
func derive(mid string, first, n int) ([]string, error) {
	src, err := idgen.Parse(mid)
	if err != nil || first < 0 || n < 0 || first > 65535 || n > 65535 {
		return nil, errors.New("非法追踪标识或事件数")
	}
	mids := make([]string, n)
	for i := range mids {
		mids[i] = idgen.Derive(src, uint32(first+i)).String()
	}
	return mids, nil
}

func (e *Engine) diagnose(ctx context.Context, r *Result) error {
	rows, err := e.Records.Uplinks()
	if err != nil {
		return err
	}
	for i := range r.Issues {
		issue := &r.Issues[i]
		if issue.Expected <= issue.Actual || issue.Kind != "property" && issue.Kind != "event" {
			continue
		}
		pos := slices.IndexFunc(rows, func(u ledger.Uplink) bool {
			return u.DeviceID == issue.Device && u.Kind == "property"
		})
		if pos < 0 {
			return errors.New("找不到属性报文序号")
		}
		if issue.Kind == "property" {
			err = e.propertyGap(ctx, issue, &rows[pos])
		} else {
			err = e.eventGap(ctx, issue, &rows[pos])
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) propertyGap(ctx context.Context, issue *Issue, u *ledger.Uplink) error {
	q := e.series(e.devices[u.DeviceID], e.span)
	points, err := e.TD.Points(ctx, q, u.DeviceID)
	if err != nil {
		return err
	}
	// 扫描缺失窗口前后的连续序号，首、末窗口靠 1 和已确认的最大序号封边。
	seq := int64(1)
	for _, p := range points {
		if p.MS >= issue.At && p.Seq > seq {
			break
		}
		seq = max(seq, p.Seq+1)
	}
	if seq > u.MaxSentSeq {
		return nil
	}
	issue.Seq = seq
	id, ok := u.MessageID(seq)
	if !ok {
		return nil
	}
	issue.ID = id
	traces, err := e.TD.Traces(ctx, q, u.DeviceID, id)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(traces, func(v Trace) bool { return !v.Duplicate })
	if i < 0 {
		if !e.outage && !e.columnSets {
			issue.Diagnosis = "没有进入 processor"
		}
		return nil
	}
	issue.Mid = traces[i].Mid
	if traces[i].Code == 200 {
		issue.Diagnosis = "没有写入"
	} else {
		issue.Diagnosis = "处理失败"
	}
	return nil
}

func (e *Engine) eventGap(ctx context.Context, issue *Issue, u *ledger.Uplink) error {
	q := e.series(e.devices[u.DeviceID], Span{
		max(e.span.Start, issue.At-ledger.Window),
		min(e.span.End, issue.At+2*ledger.Window),
	})
	traces, err := e.TD.Traces(ctx, q, u.DeviceID, "")
	if err != nil {
		return err
	}
	mids := map[string]string{}
	var keys []string
	for _, t := range traces {
		if t.Duplicate || t.Code != 200 || t.Events <= 0 {
			continue
		}
		offset := eventOffset(t, u)
		if offset < 0 {
			continue
		}
		ids, err := derive(t.Mid, offset, t.Events-offset)
		if err != nil {
			return err
		}
		for _, mid := range ids {
			mids[mid] = t.ID
			keys = append(keys, mid)
		}
	}
	q.Span = e.span
	for chunk := range slices.Chunk(keys, 100) {
		counts, err := e.TD.Events(ctx, q, u.DeviceID, chunk)
		if err != nil {
			return err
		}
		for _, mid := range chunk {
			if counts[mid] == 0 {
				issue.Mid = mid
				issue.ID = mids[mid]
				issue.Diagnosis = "事件没有写入"
				return nil
			}
		}
	}
	return nil
}

func eventOffset(t Trace, u *ledger.Uplink) int {
	if t.Method == "thing.event.sample.post" {
		return 0
	}
	if t.Method != "thing.batch.post" {
		return -1
	}
	seq := int64(1)
	for _, n := range u.IDRows {
		if id, ok := u.MessageID(seq); ok && id == t.ID {
			return int(n)
		}
		seq += int64(n)
	}
	return -1
}
