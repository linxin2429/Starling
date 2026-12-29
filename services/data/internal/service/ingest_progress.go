package service

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Progress 在消费确认前登记原始位置，不从 ACK、传输 ID 或重放目标推断成功。
type Progress struct {
	Clock                  clock.Clock
	Epoch                  uuid.UUID
	Receipts               proof.ReceiptConfig
	UplinkBase, EventsBase []int64
	RetryBase              int64
	Journal                interface {
		Confirm(context.Context, []coverage.Completion) (int, bool, error)
		Reject(context.Context, int) error
	}
	Evidence interface {
		Observe(context.Context, uuid.UUID, []coverage.Observation) error
		RetainRaw(context.Context, uuid.UUID, map[uuid.UUID]time.Time) error
		RecordGap(context.Context, coverage.Incident) error
	}
	Metrics interface {
		RuleExec(context.Context, string, time.Duration)
		IngestBatch(context.Context, string, int, time.Duration)
		CoverageGap(context.Context, string, string)
		Mirror(context.Context, string, time.Duration)
		UnprovenFailure(context.Context, string)
		ExpiredPoints(context.Context, int)
	}
	Pause func()
}

// Receipt 校验平台级签发者及实际分区，池的成功项全都并入同一个 SCRIPT_RETRY 物理流。
func (p *Progress) Receipt(ctx context.Context, d *mq.Delivery) error {
	started := p.Clock.Now()
	if d.Type() != "" && d.Type() != mq.CETypeIngestConfirmed {
		return mq.ErrSkip
	}
	batch, err := p.Receipts.Decode(&d.Message)
	if err != nil || d.Stream() != mq.StreamIngestReceipts || d.Sequence() == 0 {
		p.Metrics.IngestBatch(ctx, "rejected", 0, p.Clock.Since(started))
		return mq.Permanent(errors.Join(coverage.ErrEvidence, err))
	}
	stream := mq.StreamScriptRetry
	base := p.RetryBase
	if batch.GetSourceKind() == eventv1.IngestReceiptBatch_SOURCE_KIND_UPLINK {
		part := int(batch.GetSourcePartition())
		stream = mq.PartitionStreamName(mq.StreamUplink, part)
		if part < len(p.UplinkBase) {
			base = p.UplinkBase[part]
		} else {
			base = 0
		}
	}
	for _, n := range batch.GetSourceSequences() {
		if n <= base {
			p.Metrics.IngestBatch(ctx, "rejected", 0, p.Clock.Since(started))
			return mq.Permanent(coverage.ErrEvidence)
		}
	}
	blocks, changed, err := p.Journal.Confirm(ctx, []coverage.Completion{{
		Stream:    stream,
		Sequences: batch.GetSourceSequences(), MaxRetrySeq: batch.GetMaxRetrySeq(), MaxEventSeq: batch.GetMaxEventSeq(),
	}})
	result := "committed"
	if !changed {
		result = "duplicate"
	}
	if err != nil {
		p.Pause()
		p.Metrics.IngestBatch(ctx, "failed", 0, p.Clock.Since(started))
		return mq.Hold(err)
	}
	p.Metrics.IngestBatch(ctx, result, blocks, p.Clock.Since(started))
	return nil
}

func (p *Progress) checkDelivery(name string, d *mq.Delivery, m *ingest.Message) {
	if m.Invalid != nil || m.NoWrite && m.Unproven {
		return
	}
	var stream string
	var base int64
	switch name {
	case WriterRuleExec:
		stream = mq.StreamRuleExec
	case WriterTD, WriterLatest:
		part := mq.Partition(m.DeviceID, p.Receipts.Partitions)
		if part < len(p.EventsBase) {
			base = p.EventsBase[part]
		}
		stream = mq.PartitionStreamName(mq.StreamEvents, part)
	default:
		return
	}
	if d.Stream() != stream || coverage.Sequence(d.Sequence()) <= base {
		m.Invalid = errEnvelope
	}
}

func (p *Progress) persist(ctx context.Context, name string, ds []*mq.Delivery, messages []ingest.Message,
	results []ingest.Result, started time.Time,
) {
	switch name {
	case WriterRuleExec:
		for i, r := range results {
			label := r.Outcome.String()
			if r.Outcome == ingest.Held {
				label = "retry"
			}
			if r.Outcome == ingest.Skipped {
				label = "gap"
			}
			p.Metrics.RuleExec(ctx, label, max(0, p.Clock.Since(messages[i].At)))
		}
	case WriterTD:
		var evidence eventEvidence
		for i := range results {
			r := &results[i]
			if r.Outcome == ingest.Held {
				// TDengine 熔断时整批续期，不能把尚未登记的同批消息提前交还。
				holdBatch(results, r.Err)
				return
			}
			if !r.RawThrough.IsZero() {
				evidence.retain(messages[i].TenantID, r.RawThrough)
			}
		}
		if err := p.persistEvents(ctx, ds, messages, results, started, evidence); err != nil {
			p.Pause()
			holdBatch(results, err)
		}
	}
}

func holdBatch(results []ingest.Result, err error) {
	for i := range results {
		results[i] = ingest.Result{Outcome: ingest.Held, Err: err}
	}
}

// 同一租户的旧版读者只看持久下界。每批只需登记一次最大右界，正常上报不分配该表。
type eventEvidence struct {
	raw    map[uuid.UUID]time.Time
	states []coverage.Observation
}

func (e *eventEvidence) retain(tenant uuid.UUID, through time.Time) {
	if e.raw == nil {
		e.raw = make(map[uuid.UUID]time.Time)
	}
	if through.After(e.raw[tenant]) {
		e.raw[tenant] = through
	}
}

func (e *eventEvidence) observe(m *ingest.Message) {
	if m.Stable != schema.Status || m.Simulated {
		return
	}
	epoch, _ := m.Values["epoch"].(int64)
	state, _ := m.Values["state"].(string)
	e.states = append(e.states, coverage.Observation{
		TenantID: m.TenantID, DeviceID: m.DeviceID, ProductID: m.ProductID,
		At: m.At.UTC().Truncate(time.Millisecond), Epoch: epoch, State: state,
	})
}

func (p *Progress) persistEvents(ctx context.Context, ds []*mq.Delivery, messages []ingest.Message,
	results []ingest.Result, started time.Time, evidence eventEvidence,
) error {
	// 仅镜像失败时不会确认位置，旧 API 仍能读取原始数据。须先保存下界，再登记任何缺口。
	if len(evidence.raw) > 0 {
		if err := p.Evidence.RetainRaw(ctx, p.Epoch, evidence.raw); err != nil {
			return err
		}
	}
	grouped := make(map[string][]int64)
	written := make(map[string]bool)
	for i, r := range results {
		m, d := &messages[i], ds[i]
		if r.Discarded > 0 {
			p.Metrics.ExpiredPoints(ctx, r.Discarded)
		}
		if r.Mirror {
			p.recordMirror(ctx, r, p.Clock.Since(started))
		}
		kind := p.archiveKind(&d.Message, d.Stream(), d.Sequence())
		if !p.canAdvance(ctx, kind, m, r) {
			if err := p.gap(ctx, d, m, r); err != nil {
				return err
			}
			continue
		}
		evidence.observe(m)
		written[d.Stream()] = written[d.Stream()] || r.Outcome == ingest.Written
		grouped[d.Stream()] = append(grouped[d.Stream()], coverage.Sequence(d.Sequence()))
	}
	if len(evidence.states) > 0 {
		if err := p.Evidence.Observe(ctx, p.Epoch, evidence.states); err != nil {
			return err
		}
	}
	if len(grouped) == 0 {
		return nil
	}
	items := make([]coverage.Completion, 0, len(grouped))
	for stream, seqs := range grouped {
		slices.Sort(seqs)
		items = append(items, coverage.Completion{
			Stream: stream, Sequences: slices.Compact(seqs),
			Written: written[stream],
		})
	}
	_, _, err := p.Journal.Confirm(ctx, items)
	return err
}

func (p *Progress) canAdvance(ctx context.Context, kind string, m *ingest.Message, r ingest.Result) bool {
	if kind != "" {
		if r.Outcome == ingest.Invalid {
			p.Metrics.UnprovenFailure(ctx, kind)
		}
		return r.Outcome != ingest.Held
	}
	return confirmed(m, r)
}

func confirmed(m *ingest.Message, r ingest.Result) bool {
	if m.Unproven || m.Invalid != nil {
		return false
	}
	return r.Outcome == ingest.Written || r.Outcome == ingest.Skipped && (m.NoWrite || m.Simulated) ||
		r.Outcome == ingest.Expired && r.Discarded == max(1, len(m.Points))
}

// 即使正文损坏或写入待重试，匹配的归档位置也不影响来源证明。不能只凭 ce-type 豁免。
func (p *Progress) archiveKind(d *mq.Message, stream string, sequence uint64) string {
	if !operationEvent(d.Type()) {
		return ""
	}
	a, ok := mq.ParseEventSubject(d.Subject)
	if !ok || a.Partition >= p.Receipts.Partitions || stream != mq.PartitionStreamName(mq.StreamEvents, a.Partition) ||
		coverage.Sequence(sequence) <= 0 || len(d.Header[mq.HeaderType]) != 1 {
		return ""
	}
	for k := range d.Header {
		if k != mq.HeaderType && strings.EqualFold(k, mq.HeaderType) {
			return ""
		}
	}
	if strings.HasPrefix(a.Type, "req.") && d.Type() == mq.CETypeRequestReceived {
		return "req"
	}
	return archiveType(a.Type, d.Type())
}

func archiveType(token, ce string) string {
	if token == mq.EventTypeLog && ce == mq.CETypeLogReported ||
		token == mq.EventTypeJob && ce == mq.CETypeJobExecutionRecorded ||
		token == mq.EventTypeOTA && ce == mq.CETypeOTAModuleRecorded {
		return token
	}
	return ""
}

func (p *Progress) recordMirror(ctx context.Context, r ingest.Result, d time.Duration) {
	result := "written"
	if r.MirrorFailed {
		result = "retry"
		if r.Outcome == ingest.Expired || r.Outcome == ingest.Invalid {
			result = "invalid"
		}
	}
	p.Metrics.Mirror(ctx, result, d)
}

func gapCause(m *ingest.Message, r ingest.Result) string {
	switch {
	case r.Outcome == ingest.Expired:
		return "retention"
	case m.Unproven:
		return "upgrade"
	case r.Outcome == ingest.Invalid || r.Outcome == ingest.Skipped:
		return "missing"
	default:
		return "write"
	}
}

func gapSources(d *mq.Delivery, m *ingest.Message, r ingest.Result) (int, string) {
	cause := gapCause(m, r)
	switch d.Type() {
	case mq.CETypePropertyReported:
		switch {
		case r.MirrorFailed && !r.RawFailed || m.Unproven && r.Outcome == ingest.Written:
			return coverage.MirrorGap, cause
		case r.RawFailed && !r.MirrorFailed && r.Mirror:
			return coverage.RawGap, cause
		default:
			return coverage.RawGap | coverage.MirrorGap, cause
		}
	case mq.CETypeStatusChanged:
		return coverage.StatusGap, cause
	case mq.CETypeEventReported:
		return coverage.RawGap, cause
	default:
		return coverage.RawGap | coverage.MirrorGap | coverage.StatusGap, cause
	}
}

func (p *Progress) gap(ctx context.Context, d *mq.Delivery, m *ingest.Message, r ingest.Result) error {
	streams := mq.EventsStreamNames(p.Receipts.Partitions)
	partition := slices.Index(streams, d.Stream())
	tenant, product := gapScope(d)
	if partition < 0 || tenant == uuid.Nil || d.Sequence() == 0 || d.Sequence() > math.MaxInt64 {
		p.Metrics.CoverageGap(ctx, "ingest", "missing")
		return p.Journal.Reject(ctx, partition)
	}
	mask, cause := gapSources(d, m, r)
	from, to := gapRange(m, p.Clock.Now())
	incident := coverage.Incident{
		TenantID: tenant, ProductID: product, Stream: d.Stream(),
		DeviceID:   statusGapDevice(m, mask, tenant, product),
		Sequence:   coverage.Sequence(d.Sequence()),
		IncidentID: coverage.IncidentKey(p.Epoch, d.Stream(), coverage.Sequence(d.Sequence())),
		Sources:    mask, Cause: cause, Start: from, End: to,
	}
	if err := p.Evidence.RecordGap(ctx, incident); err != nil {
		return err
	}
	for i, src := range []string{coverage.Raw, coverage.Mirror, coverage.Status} {
		if mask&(1<<i) != 0 {
			p.Metrics.CoverageGap(ctx, src, cause)
		}
	}
	return nil
}

// 仅当状态消息的信封、内容与主题一致时，才能把缺口限定到具体设备。
func statusGapDevice(m *ingest.Message, mask int, tenant, product uuid.UUID) uuid.UUID {
	if mask != coverage.StatusGap || m.Invalid != nil || m.Unproven || tenant == uuid.Nil ||
		product == uuid.Nil || m.ProductID != product || m.TenantID != tenant {
		return uuid.Nil
	}
	return m.DeviceID
}

func gapScope(d *mq.Delivery) (uuid.UUID, uuid.UUID) {
	tenant, product := mq.EventGapScope(d.Subject)
	if tenant != d.Tenant() {
		return uuid.Nil, uuid.Nil
	}
	return tenant, product
}

func gapRange(m *ingest.Message, now time.Time) (time.Time, time.Time) {
	from, to := m.At, m.At
	if len(m.Points) > 0 {
		from, to = m.Points[0].Time, m.Points[0].Time
		for _, point := range m.Points {
			if point.Time.Before(from) {
				from = point.Time
			}
			if point.Time.After(to) {
				to = point.Time
			}
		}
	}
	if from.IsZero() || m.Invalid != nil {
		from, to = now.Add(-1095*24*time.Hour), now.Add(5*time.Minute)
	}
	return from.UTC().Truncate(time.Millisecond), to.UTC().Truncate(time.Millisecond).Add(time.Millisecond)
}
