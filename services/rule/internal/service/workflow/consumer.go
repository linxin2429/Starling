// Package workflow 校验正式业务的来源、消息身份与租户边界。业务确认由引擎的持久事务决定。
package workflow

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
	wire "github.com/linxin2429/Starling/services/rule/internal/workflowwire"
)

const (
	deliveryBudget  = 5
	scopeIncomplete = "RULE_SCOPE_INCOMPLETE"
)

// Processor 仅允许可信的正式输入、权威回执和计时证明。
type Processor interface {
	Process(ctx context.Context, in wf.Input) (wf.CommitResult, error)
	Receive(ctx context.Context, f wf.Feedback) error
	ObserveTimer(ctx context.Context, p wf.TimerProof) error
	AcceptChange(ctx context.Context, in wf.Input) error
}

// Ingress 使用共享的规则引擎和环境中固定的事件分区数。
type Ingress struct {
	Engine     Processor
	Intake     *Intake
	Partitions int
	Metrics    *observe.Metrics
}

// Specs 构建 P3 的五个共享持久消费者。依赖完整性修复独立于重试和死信。
func (s *Ingress) Specs() []mq.ConsumerSpec {
	return []mq.ConsumerSpec{
		s.spec("rule-eval", mq.EventsStreamNames(s.Partitions), []string{mq.EventsFilter()}, s.device, true),
		s.spec("rule-timer", []string{mq.StreamTimers}, []string{"timer.rule.>"}, s.timer, true),
		s.spec("rule-alarm", []string{mq.StreamDomain}, []string{mq.DomainSubject("alarm", "instance", "changed")},
			s.alarm, false),
		s.spec("rule-security", []string{mq.StreamDomain}, []string{
			mq.DomainSubject("iam", "security", "sampled"), mq.DomainSubject("device", "security", "sampled"),
			mq.DomainSubject("pki", "security", "sampled"), mq.DomainSubject("data", "security", "sampled"),
		}, s.security, false),
		s.spec("rule-notify", []string{mq.StreamDomain}, []string{mq.DomainSubject("notify", "delivery",
			"changed")}, s.notify, false),
	}
}

func (s *Ingress) spec(name string, streams, filter []string, handler mq.Handler, batch bool) mq.ConsumerSpec {
	spec := mq.ConsumerSpec{
		Service: "rule", Durable: name, Streams: streams, FilterSubjects: filter, AckWait: 30 * time.Second,
		HandlerTimeout: 10 * time.Second, MaxDeliver: deliveryBudget, MaxAckPending: 1024,
		BatchSize: 32, Concurrency: 4,
		Retry: mq.Backoff{Base: 10 * time.Second},
		OnGap: func(ctx context.Context) error {
			if s.Intake == nil {
				return nil
			}
			// 各流依次创建消费者。封存的流由巡检记录，在这里返回错误会挡住其他的流。
			if admitted, err := s.Intake.audit(ctx, name, streams); !admitted {
				return err
			}
			return nil
		},
		OnDeadLetter: func(ctx context.Context, _ string) {
			s.Metrics.Blocked(ctx, observe.SourceDeadLetter)
			if s.Intake != nil {
				s.Intake.alert()
			}
		},
	}
	if batch {
		spec.BatchSize, spec.Concurrency, spec.MaxBatch, spec.MaxAckPending = 64, 2, 32, 4096
		spec.MaxWait = 2 * time.Millisecond
		spec.BatchHandler = func(ctx context.Context, ds []*mq.Delivery) []error {
			return s.handle(ctx, name, handler, ds)
		}
	} else {
		spec.Handler = func(ctx context.Context, d *mq.Delivery) error {
			return s.handle(ctx, name, handler, []*mq.Delivery{d})[0]
		}
	}
	return spec
}

// 每批来自同一物理流。前一项未完成时不可借同批后续事件越过其位置。
func (s *Ingress) handle(ctx context.Context, name string, handler mq.Handler, ds []*mq.Delivery) []error {
	out := make([]error, len(ds))
	if len(ds) == 0 {
		return out
	}
	var gate *pullGate
	if s.Intake != nil {
		gate = s.Intake.gates[name]
		gate.begin()
		defer gate.finish(s.Intake.Clock)
	}
	batch := sourceBatch{records: make([]wf.SourceReceipt, 0, len(ds)), gate: gate}
	for i, d := range ds {
		out[i] = s.deliver(ctx, name, handler, d, &batch)
	}
	if len(batch.records) == 0 {
		return out
	}
	if err := s.Intake.Journal.RecordSource(ctx, ds[0].Stream(), name, batch.records); err != nil {
		gate.hold(s.Intake.Clock.Now())
		s.Intake.failure(ctx, name, observe.SourceWrite, err)
		for i := range out {
			out[i] = mq.Hold(err)
		}
	}
	return out
}

type sourceBatch struct {
	gate            *pullGate
	records         []wf.SourceReceipt
	first, previous uint64
	blocked         error
}

func (s *Ingress) deliver(
	ctx context.Context, name string, handler mq.Handler, d *mq.Delivery, b *sourceBatch,
) error {
	if b.blocked != nil {
		return mq.Hold(b.blocked)
	}
	if b.first == 0 || b.previous+1 != d.Sequence() {
		b.first = d.Sequence()
	}
	b.previous = d.Sequence()
	var err error
	if name == "rule-eval" {
		err = s.deviceAt(d.Context(ctx), d, b.first)
	} else {
		err = handler(d.Context(ctx), d)
	}
	err = classified(err)
	if b.gate == nil {
		return err
	}
	lost := err != nil && !errors.Is(err, mq.ErrSkip)
	if lost {
		b.first = 0
		decision := b.gate.reject(s.Intake.Clock.Now(), err, d)
		b.blocked = decision.blocked
		if !decision.final {
			return decision.result
		}
		// 原记录进入死信时已登记缺口。重放再次失败不是新的丢失，再次登记会让已经重新计时的窗口从头开始。
		lost = d.Replay() == 0
	}
	if name == "rule-eval" || lost {
		receipt := wf.SourceReceipt{Sequence: d.Sequence(), Lost: lost}
		if name == "rule-eval" && lost {
			receipt.Owner = s.owner(&d.Message, d.Stream())
		}
		b.records = append(b.records, receipt)
	}
	return err
}

type rejection struct {
	result, blocked error
	final           bool
}

func (g *pullGate) reject(now time.Time, err error, d *mq.Delivery) rejection {
	switch {
	case dependency(err):
		g.hold(now)
		return rejection{result: mq.Hold(err), blocked: err}
	case errors.Is(err, wf.ErrSourceBacklog):
		return rejection{result: g.waitForPrefix(now, err, d.NumDelivered())}
	default:
		return rejection{result: err, final: mq.IsPermanent(err) || d.NumDelivered() >= deliveryBudget}
	}
}

// 先将当前项交回代理让前序进入，最后一次投递留在本地续期。继续核对本批其他项，
// 因为重投次序不保证递增，前序可能就在本批后面。
func (g *pullGate) waitForPrefix(now time.Time, err error, delivered uint64) error {
	if delivered < deliveryBudget {
		return mq.Retry(err, (250*time.Millisecond)<<(2*delivered-2))
	}
	g.hold(now)
	return mq.Hold(err)
}

func classified(err error) error {
	if errorx.IsReason(err, scopeIncomplete) {
		return err
	}
	if errors.Is(err, ruleengine.ErrInvalid) || errors.Is(err, ruleengine.ErrBudget) {
		return mq.Permanent(err)
	}
	if errorx.IsReason(err, "RULE_EVIDENCE_CONFLICT") || errorx.IsReason(err, errorx.ReasonInvalidArgument) {
		return mq.Permanent(err)
	}
	return err
}

func invalid() error {
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "入站事件身份、类型或来源非法")
}

func (s *Ingress) skip(ctx context.Context) error {
	s.Metrics.EngineDecision(ctx, "unknown", "ignored")
	return nil
}

func envelope(d *mq.Message, source, tenant, mid string, at time.Time) bool {
	for _, h := range []string{
		mq.HeaderID, mq.HeaderType, mq.HeaderSource, mq.HeaderTime, mq.HeaderContentType,
		mq.HeaderTenant, mq.HeaderMsgID, mq.HeaderSpecVersion,
	} {
		if len(d.Header[h]) != 1 {
			return false
		}
	}
	return wire.ID(tenant) && wire.ID(mid) && d.Tenant().String() == tenant && d.ID() == mid &&
		d.Source() == mq.SourceOf(source) && !at.IsZero() && at.UnixMilli() == d.Time().UnixMilli() &&
		d.Header.Get(mq.HeaderSpecVersion) == mq.SpecVersion &&
		d.Header.Get(mq.HeaderContentType) == mq.ContentTypeProto &&
		transportID(d, mid)
}

func transportID(d *mq.Message, mid string) bool {
	if _, ok := d.Header[mq.HeaderReplay]; ok {
		n := d.Replay()
		if n <= 0 || len(d.Header[mq.HeaderReplay]) != 1 || d.Header.Get(mq.HeaderReplay) != strconv.Itoa(n) {
			return false
		}
		mid += "-r" + strconv.Itoa(n)
	}
	return d.Header.Get(mq.HeaderMsgID) == mid
}
