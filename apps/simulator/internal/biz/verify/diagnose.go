package verify

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// 成功报文默认不留追踪，追踪本身也可能丢失，因此没有追踪时不能断定报文停在哪一步。
const untraced = "没有可关联的追踪，无法区分没有进入 processor、没有写入与追踪丢失"

// 重复追踪沿用首次处理的应答码，异常由首次处理的追踪给出。
func (t Trace) abnormal() bool { return !t.Duplicate && (t.Code != 200 || t.Dropped) }

// 应答码为 200 说明报文的事件已全部发布，数据仍然缺失只能是没有写入。
func (t Trace) conclusion() string {
	switch {
	case t.Code != 200:
		return "处理失败"
	case t.Dropped:
		return "部分丢弃"
	default:
		return "没有写入"
	}
}

// 落库结果按行时间核对，追踪只用来发现异常：默认产品的成功报文没有追踪，开启调试的产品才有。
func (e *Engine) sample(
	ctx context.Context, r *Result, s *ledger.Sample, all map[key]table,
) error {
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
	if i := slices.IndexFunc(traces, Trace.abnormal); i >= 0 {
		issue.Mid = traces[i].Mid
		issue.Diagnosis = "样本有异常追踪：" + traces[i].conclusion()
		r.wrong(issue)
	}
	r.Samples++
	if err := e.sampleEvents(ctx, q, r, s, all[key{p.ProductID, "event"}][s.DeviceID], issue); err != nil {
		return err
	}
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

// 模拟器为每台设备生成严格递增的行时间，一个时刻只对应一个事件，因此至少且通常恰好一行。
// SDK 重发与首次处理并发时去重不生效，会合法地多出一行，上限按该窗口的重发次数放宽。
// 场景重发在收到应答之后，必须被去重，不放宽上限。
func (e *Engine) sampleEvents(
	ctx context.Context, q Series, r *Result, s *ledger.Sample, book *ledger.Uplink, issue Issue,
) error {
	if len(s.EventTimes) == 0 {
		return nil
	}
	q.Span = Span{slices.Min(s.EventTimes), slices.Max(s.EventTimes) + 1}
	times, err := e.TD.EventTimes(ctx, q, s.DeviceID)
	if err != nil {
		return err
	}
	counts := map[int64]int64{}
	for _, ms := range times {
		counts[ms]++
	}
	for _, ms := range s.EventTimes {
		i := (ms - book.BaseMS) / ledger.Window
		if ms < book.BaseMS || i >= int64(len(book.Resent)) {
			return errors.New("上行样本的事件时间越界")
		}
		limit := 1 + int64(book.Resent[i])
		issue.At, issue.Actual = ms, counts[ms]
		switch {
		case issue.Actual == 0:
			issue.Expected = 1
			issue.Diagnosis = "事件样本时间戳未命中"
			r.retry = true
		case issue.Actual > limit:
			issue.Expected = limit
			issue.Diagnosis = "事件样本重复写入"
		default:
			continue
		}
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
	if len(traces) == 0 {
		issue.Diagnosis = untraced
		return nil
	}
	// 首次处理成功时可能只有重发留下的重复追踪，它的应答码同样说明首次处理的结果。
	t := traces[max(0, slices.IndexFunc(traces, func(v Trace) bool { return !v.Duplicate }))]
	issue.Mid, issue.Diagnosis = t.Mid, t.conclusion()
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
	var failed *Trace
	mids := map[string]string{}
	var keys []string
	for i := range traces {
		t := &traces[i]
		offset := eventOffset(*t, u)
		if t.Duplicate || offset < 0 {
			continue
		}
		if t.abnormal() {
			failed = cmp.Or(failed, t)
			continue
		}
		if t.Events <= 0 {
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
	mid, err := e.missingEvent(ctx, q, u.DeviceID, keys)
	switch {
	case err != nil:
		return err
	case mid != "":
		issue.Mid, issue.ID, issue.Diagnosis = mid, mids[mid], "事件没有写入"
	case failed != nil:
		// 计数记录没有事件的报文 id，只能给出同一时段内处理异常的事件或批量上报。
		issue.Mid, issue.ID, issue.Diagnosis = failed.Mid, failed.ID, failed.conclusion()
	default:
		issue.Diagnosis = untraced
	}
	return nil
}

func (e *Engine) missingEvent(ctx context.Context, q Series, id string, mids []string) (string, error) {
	for chunk := range slices.Chunk(mids, 100) {
		counts, err := e.TD.Events(ctx, q, id, chunk)
		if err != nil {
			return "", err
		}
		for _, mid := range chunk {
			if counts[mid] == 0 {
				return mid, nil
			}
		}
	}
	return "", nil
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
