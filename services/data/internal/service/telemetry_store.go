package service

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
)

// suspectRounds 是同一批反复触发熔断、而其他写入一直成功时，改判为记录自身问题所需的次数。
const suspectRounds = 3

// StoreFrames 是 data-writer-tdengine 的遥测日志读者。写入、镜像和缺口都沿用 EVENTS 消费者的代码，
// 只是完成情况由位置和未决表示，不逐条登记处理凭证。
type StoreFrames struct {
	Consumers
	Writer interface {
		Write(ctx context.Context, messages []ingest.Message) []ingest.Result
	}
	// Paused 报告写入依赖是否已停止服务，取自熔断器和暂停门。
	Paused   func() bool
	Journal  RecordJournal
	Repaired func(ctx context.Context, tenant, incident uuid.UUID) error
	Signal   *WriteSignal

	mu      sync.Mutex
	writes  uint64                 // 成功写入的批次数，由 mu 保护
	trouble map[recordAt]suspicion // 由 mu 保护
}

type suspicion struct {
	rounds int
	writes uint64
}

// Handle 写入若干帧。只有其余记录都写成功后才返回失败的记录。
func (s *StoreFrames) Handle(ctx context.Context, p int, frames []telemetry.Frame) ([][]telemetry.Failure, error) {
	if s.Paused() {
		return nil, errPaused
	}
	var items []frameItem
	for slot := range frames {
		f := &frames[slot]
		for index, r := range f.GetRecords() {
			item := s.decodeRecord(ctx, recordAt{partition: p, index: index, frame: f.Sequence}, r, WriterTD)
			item.slot, item.written = slot, f.Written
			items = append(items, item)
		}
	}
	failed, err := s.store(ctx, recordAt{partition: p, frame: frames[0].Sequence}, items, writeAttempts)
	if err != nil {
		return nil, err
	}
	for i := range frames {
		if err := s.conclude(ctx, p, &frames[i]); err != nil {
			return nil, s.hold(err)
		}
	}
	return failures(len(frames), items, failed), nil
}

// hold 在证据库不可用时暂停全部依赖它的写入，由检查点循环探测恢复。
func (s *StoreFrames) hold(err error) error {
	s.Progress.Pause()
	return errors.Join(errPaused, err)
}

// store 写入并登记证据，返回需要转存的记录下标。key 标识本批，用于识别反复触发熔断的记录。
func (s *StoreFrames) store(ctx context.Context, key recordAt, items []frameItem, attempts int) ([]int, error) {
	if len(items) == 0 {
		return nil, nil
	}
	start := s.Clock.Now()
	results, err := s.write(ctx, key, items, attempts)
	if err != nil {
		return nil, err
	}
	s.Metrics.Batch(ctx, WriterTD, s.Clock.Since(start))
	var evidence eventEvidence
	for i := range results {
		if !results[i].RawThrough.IsZero() {
			evidence.retain(items[i].message.TenantID, results[i].RawThrough)
		}
	}
	// 与 EVENTS 相同，须先保存下界，再登记任何缺口。
	if len(evidence.raw) > 0 {
		if err := s.Progress.Evidence.RetainRaw(ctx, s.Progress.Epoch, evidence.raw); err != nil {
			return nil, s.hold(err)
		}
	}
	var failed []int
	for i := range items {
		item, r := &items[i], results[i]
		observeRecord(ctx, s.Consumers, WriterTD, item, r.Outcome)
		if r.Discarded > 0 {
			s.Progress.Metrics.ExpiredPoints(ctx, r.Discarded)
		}
		if r.Mirror {
			s.Progress.recordMirror(ctx, r, s.Clock.Since(start))
		}
		switch {
		case r.Outcome == ingest.Retry || r.Outcome == ingest.Invalid:
			item.invalid = r.Outcome == ingest.Invalid
			failed = append(failed, i)
		case !confirmed(&item.message, r):
			if err := s.gap(ctx, item, r); err != nil {
				return nil, s.hold(err)
			}
		}
	}
	return failed, nil
}

// write 在本地重试个别失败，依赖故障时返回错误。
func (s *StoreFrames) write(ctx context.Context, key recordAt, items []frameItem, attempts int,
) ([]ingest.Result, error) {
	b := newFrameBatch(items)
	for attempt := 1; ; attempt++ {
		held := b.merge(s.Writer.Write(ctx, pick(b.messages, b.pending)))
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if b.written {
			s.Signal.Set()
		}
		if held != nil {
			if !s.suspect(key, b.written) {
				return nil, held
			}
			for _, i := range b.pending {
				b.results[i].Outcome = ingest.Retry
			}
			return b.results, nil
		}
		if len(b.pending) == 0 || attempt >= attempts {
			s.settled(key, b.written)
			return b.results, nil
		}
		if err := pause(ctx, s.Consumers, attempt); err != nil {
			return nil, err
		}
		if s.Paused() {
			return nil, errPaused
		}
	}
}

// frameBatch 累计一批记录多次写入的结果。
type frameBatch struct {
	messages []ingest.Message
	results  []ingest.Result
	pending  []int // 尚未写成的下标
	written  bool  // 至少写成过一条
}

func newFrameBatch(items []frameItem) *frameBatch {
	b := &frameBatch{
		messages: make([]ingest.Message, len(items)), results: make([]ingest.Result, len(items)),
		pending: make([]int, len(items)),
	}
	for i := range items {
		b.messages[i], b.pending[i] = items[i].message, i
	}
	return b
}

// merge 合并一次写入的结果，依赖故障时返回原因。
func (b *frameBatch) merge(part []ingest.Result) (held error) {
	var again []int
	for k, r := range part {
		b.results[b.pending[k]] = r
		b.written = b.written || r.Outcome == ingest.Written
		if r.Outcome == ingest.Retry || r.Outcome == ingest.Held {
			again = append(again, b.pending[k])
		}
		if r.Outcome == ingest.Held {
			held = errors.Join(errPaused, r.Err)
		}
	}
	b.pending = again
	return held
}

// suspect 区分依赖故障与记录自身的问题。整体故障时没有任何写入成功，一直等待。
// 同一批反复触发熔断、期间其他写入却成功时，问题在这些记录，不能让整个分区停住。
func (s *StoreFrames) suspect(key recordAt, written bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if written {
		s.writes++
	}
	was, known := s.trouble[key]
	if !known {
		if s.trouble == nil || len(s.trouble) >= 4096 {
			s.trouble = make(map[recordAt]suspicion)
		}
		s.trouble[key] = suspicion{rounds: 1, writes: s.writes}
		return false
	}
	was.rounds++
	if was.rounds < suspectRounds || s.writes == was.writes {
		s.trouble[key] = was
		return false
	}
	delete(s.trouble, key)
	return true
}

func (s *StoreFrames) settled(key recordAt, written bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if written {
		s.writes++
	}
	delete(s.trouble, key)
}

// conclude 登记一帧中没有产出事件的隔离结论。租户未知时影响整个分区。
func (s *StoreFrames) conclude(ctx context.Context, p int, f *telemetry.Frame) error {
	if f.Corrupt {
		return s.reject(ctx, p)
	}
	for _, o := range f.GetOutcomes() {
		var err error
		switch o.GetConclusion() {
		case eventv1.TelemetryOutcome_CONCLUSION_FRAME_ISOLATED:
			err = s.reject(ctx, p)
		case eventv1.TelemetryOutcome_CONCLUSION_ISOLATED:
			err = s.isolated(ctx, p, o)
		default:
			// 其余结论说明上报已完整处理，或按规则没有输出。
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *StoreFrames) isolated(ctx context.Context, p int, o *eventv1.TelemetryOutcome) error {
	tenant, err := idgen.Parse(o.GetTenantId())
	if err != nil || tenant == uuid.Nil {
		return s.reject(ctx, p)
	}
	product, err := idgen.Parse(o.GetProductId())
	if err != nil {
		product = uuid.Nil
	}
	stream := mq.PartitionStreamName(mq.StreamTelemetryRaw, p)
	return s.record(ctx, coverage.Incident{
		TenantID: tenant, ProductID: product, Stream: stream, Sequence: o.GetSequence(),
		IncidentID: recordIncident(s.Progress.Epoch, stream, o.GetSequence(), int(o.GetIndex())),
		Sources:    coverage.RawGap | coverage.MirrorGap, Cause: "missing",
	}, &ingest.Message{})
}

func (s *StoreFrames) reject(ctx context.Context, p int) error {
	s.Progress.Metrics.CoverageGap(ctx, "ingest", "missing")
	return s.Progress.Journal.Reject(ctx, p)
}

// gap 为一条没有写全的记录登记缺口，只影响它的租户。主体无法识别时影响整个分区。
func (s *StoreFrames) gap(ctx context.Context, item *frameItem, r ingest.Result) error {
	m := &item.message
	if m.TenantID == uuid.Nil {
		return s.reject(ctx, item.partition)
	}
	sources, cause := coverage.RawGap|coverage.MirrorGap, "missing"
	if item.envelope != nil {
		sources, cause = gapSources(&mq.Delivery{Message: *item.envelope}, m, r)
	}
	if r.Outcome == ingest.Invalid {
		cause = "missing"
	}
	stream := mq.PartitionStreamName(mq.StreamTelemetry, item.partition)
	seq := coverage.Sequence(item.frame)
	return s.record(ctx, coverage.Incident{
		TenantID: m.TenantID, ProductID: m.ProductID, Stream: stream, Sequence: seq,
		IncidentID: recordIncident(s.Progress.Epoch, stream, seq, item.index), Sources: sources, Cause: cause,
	}, m)
}

func (s *StoreFrames) record(ctx context.Context, g coverage.Incident, m *ingest.Message) error {
	g.Start, g.End = gapRange(m, s.Clock.Now())
	if err := s.Progress.Evidence.RecordGap(ctx, g); err != nil {
		return err
	}
	for i, src := range []string{coverage.Raw, coverage.Mirror} {
		if g.Sources&(1<<i) != 0 {
			s.Progress.Metrics.CoverageGap(ctx, src, g.Cause)
		}
	}
	return nil
}

// Lost 登记整个分区的缺口。丢失的帧涉及哪些租户已无法知道。
func (s *StoreFrames) Lost(ctx context.Context, p int, _, _ uint64) error { return s.reject(ctx, p) }

// Retry 重新写入失败的记录。覆盖写与先后无关。依赖故障时返回错误，不计入次数。
func (s *StoreFrames) Retry(ctx context.Context, r *telemetry.Retry) ([]int, error) {
	if s.Paused() {
		return nil, errPaused
	}
	// 帧内下标从 0 开始，用负数与主流程的批次区分。
	key := recordAt{partition: r.Partition, frame: r.Frame, index: -1 - r.Replay}
	return s.store(ctx, key, s.retryItems(ctx, r, r.Items, WriterTD), 1)
}

// Abandon 在死信写入后逐条登记缺口。缺口表按租户隔离，不同租户不能共用一个事务，因此不与位置或未决一起提交。
// 中途退出时位置没有推进或未决仍然打开，再次处理会用相同的编号补齐，窗口不会在登记完成之前就绪。
func (s *StoreFrames) Abandon(ctx context.Context, r *telemetry.Retry, list []*eventv1.TelemetryRetryItem) error {
	items := s.retryItems(ctx, r, list, WriterTD)
	for i := range items {
		if err := s.gap(ctx, &items[i], ingest.Result{Outcome: ingest.Invalid}); err != nil {
			return err
		}
	}
	return nil
}

// Replayed 在死信重放成功后把原缺口改为等待检查点核实，不直接结案。
func (s *StoreFrames) Replayed(ctx context.Context, r *telemetry.Retry) error {
	stream := mq.PartitionStreamName(mq.StreamTelemetry, r.Partition)
	items := s.retryItems(ctx, r, r.Items, WriterTD)
	for i := range items {
		id := recordIncident(s.Progress.Epoch, stream, coverage.Sequence(r.Frame), items[i].index)
		if err := s.Repaired(ctx, items[i].message.TenantID, id); err != nil {
			return err
		}
	}
	return nil
}

// Missing 为重试消息已经丢失的未决登记缺口。内容已无法取得，按涉及租户的全部范围登记。
func (s *StoreFrames) Missing(ctx context.Context, stray *telemetry.Stray) error {
	stream := mq.PartitionStreamName(mq.StreamTelemetry, stray.Partition)
	seq := coverage.Sequence(stray.Record.Frame)
	for _, tenant := range stray.Tenants {
		if tenant == uuid.Nil {
			if err := s.reject(ctx, stray.Partition); err != nil {
				return err
			}
			continue
		}
		if err := s.record(ctx, coverage.Incident{
			TenantID: tenant, Stream: stream, Sequence: seq,
			IncidentID: recordIncident(s.Progress.Epoch, stream, seq, -1),
			Sources:    coverage.RawGap | coverage.MirrorGap, Cause: "missing",
		}, &ingest.Message{}); err != nil {
			return err
		}
	}
	return s.Journal.Close(ctx, stray.Record)
}

// Missing 关闭重试消息已经丢失的未决。
func (l LatestFrames) Missing(ctx context.Context, stray *telemetry.Stray) error {
	return l.Journal.Close(ctx, stray.Record)
}

var (
	_ telemetry.Handler      = (*StoreFrames)(nil)
	_ telemetry.RetryHandler = (*StoreFrames)(nil)
	_ telemetry.Handler      = LatestFrames{}
	_ telemetry.RetryHandler = LatestFrames{}
)
