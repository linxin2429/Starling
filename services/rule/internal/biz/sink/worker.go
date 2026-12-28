package sink

import (
	"context"
	"crypto/sha256"
	"errors"
	"regexp"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// WorkStore 以组身份操作最少量的工作表列，禁止访问冻结内容和解密凭据。
type WorkStore interface {
	Claim(ctx context.Context, tenant string, probe bool) (Lease, bool, error)
	Start(ctx context.Context, lease Lease, validUntil time.Time) error
	Settle(ctx context.Context, lease Lease, outcome Outcome) error
}

type leaseChecker interface {
	CheckLease(context.Context, Lease) error
}

// PermitService 只允许按已有尝试换取材料。签发端和使用端独立验证租约。
type PermitService interface {
	Permit(ctx context.Context, lease Lease) (*Material, error)
}

// Adapter 在协议实际发出业务字节或查证请求前调用 start，拒绝后不得继续写入。
type Adapter interface {
	Do(ctx context.Context, material *Material, start func(context.Context) error) Outcome
}

// Observer 仅接收脱敏且受控的操作类型。
type Observer interface {
	SinkAttempt(ctx context.Context, protocol, result string)
	SinkDuration(ctx context.Context, protocol, stage string, d time.Duration)
	SinkAuthorization(ctx context.Context, result string)
	SinkDispatch(ctx context.Context, stage, result string)
	Late(ctx context.Context, kind string, d time.Duration)
}

// Worker 负责一个外发组的单次工作循环，取到许可前不接触地址或者业务数据。
type Worker struct {
	Store    WorkStore
	Permits  PermitService
	Adapter  Adapter
	Registry Registry
	Clock    clock.Clock
	Observe  Observer
	External func(string) bool
}

// Step 只允许领取指定租户和工作类型的一项工作。协议返回后仅重试记账，绝不重做连接。
func (w *Worker) Step(ctx context.Context, tenant string, probe bool) (bool, error) {
	l, ok, err := w.Store.Claim(ctx, tenant, probe)
	if err != nil || !ok {
		return ok, err
	}
	return true, w.Process(ctx, tenant, probe, l)
}

// Process 在租约事务提交后执行单一尝试。允许调度器继续轮转其他租户。
func (w *Worker) Process(ctx context.Context, tenant string, probe bool, l Lease) error {
	if l.TenantID != tenant || (l.Purpose == ProbeOnly) != probe || w.Registry[tenant].Group != l.Group {
		return ErrDenied
	}
	o := w.run(ctx, l)
	begin := w.Clock.Now()
	err := w.report(ctx, l, o)
	if w.Observe != nil {
		if o.Protocol != "" {
			w.Observe.SinkDuration(ctx, o.Protocol, "report", w.Clock.Since(begin))
		}
		if !probe {
			w.Observe.SinkDispatch(ctx, "report", reportCode(err))
		}
	}
	return err
}

func reportCode(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "error"
	}
}

func (w *Worker) report(ctx context.Context, l Lease, o Outcome) error {
	var err error
	for attempt := range 3 {
		if attempt > 0 {
			timer := w.Clock.NewTimer(100 * time.Millisecond << attempt)
			select {
			case <-timer.C():
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		err = w.Store.Settle(ctx, l, o)
		if err == nil || errors.Is(err, ErrConflict) || ctx.Err() != nil {
			break
		}
	}
	return err
}

func (w *Worker) run(ctx context.Context, l Lease) Outcome {
	if !Allowed(w.External, l.TenantID, l.Purpose) {
		return Result(Deferred, "EXTERNAL_PAUSED", nil)
	}
	start := w.Clock.Now()
	auth, cancel := context.WithTimeout(ctx, 2*time.Second)
	m, err := w.Permits.Permit(auth, l)
	cancel()
	if err != nil {
		return w.noPermit(ctx, err)
	}
	if m == nil {
		return Result(Revoked, "INVALID_PERMIT", nil)
	}
	defer m.Clear()
	if err := w.check(m, l, start); err != nil {
		return w.noPermit(ctx, err)
	}
	if w.Observe != nil {
		w.Observe.SinkAuthorization(ctx, "allowed")
		w.Observe.SinkDuration(ctx, m.Config.MetricProtocol(), "authorize", w.Clock.Since(start))
	}
	begin := w.Clock.Now()
	o := w.attempt(ctx, m, l)
	o.Protocol = m.Config.MetricProtocol()
	if w.Observe != nil {
		w.Observe.SinkAttempt(ctx, m.Config.MetricProtocol(), o.label())
		w.Observe.SinkDuration(ctx, m.Config.MetricProtocol(), "send", w.Clock.Since(begin))
	}
	return o
}

func (o Outcome) label() string {
	switch o.Kind {
	case Confirmed:
		if o.Protocol == MQTT && o.Reason == "NO_SUBSCRIBERS" {
			return "no_subscribers"
		}
		return "ok"
	case Ambiguous:
		return "unknown"
	case Rejected, PolicyBlocked, Conflict, Revoked:
		return "rejected"
	case Deferred:
		return "timeout"
	default:
		return "failed"
	}
}

func (w *Worker) noPermit(ctx context.Context, err error) Outcome {
	if w.Observe != nil {
		w.Observe.SinkAuthorization(ctx, "denied")
	}
	if errors.Is(err, ErrDenied) || errors.Is(err, ErrState) || errors.Is(err, ErrNotFound) {
		return Result(Revoked, "AUTHORIZATION_REVOKED", nil)
	}
	if x, ok := errors.AsType[*errorx.Error](err); ok && x.Code() == errorx.CodePermissionDenied {
		return Result(Revoked, "PERMISSION_DENIED", nil)
	}
	return Result(Deferred, "AUTHORIZATION_PENDING", nil)
}

func (w *Worker) check(m *Material, l Lease, start time.Time) error {
	r := w.Registry[l.TenantID]
	if m.TenantID != l.TenantID || m.TargetID != l.TargetID || m.Purpose != l.Purpose || m.Policy != r.PolicyRevision {
		return ErrDenied
	}
	if l.ActionID == "" || l.ActionID != m.ActionID || l.TargetRevision != m.Revision {
		return ErrDenied
	}
	if _, err := r.Match(&m.Config, false); err != nil {
		return ErrDenied
	}
	if !m.valid() || m.Deadline.After(l.Deadline) {
		return ErrDenied
	}
	// 同时受本地单调时钟和远端绝对期限限制，预留时钟误差和网络字节启动时间。
	m.PermitUntil = earlier(earlier(l.Until, m.Deadline), earlier(m.PermitUntil, start.Add(time.Second)))
	m.PermitUntil = m.PermitUntil.Add(-50 * time.Millisecond)
	if !w.Clock.Now().Before(m.PermitUntil) {
		return ErrUnavailable
	}
	return nil
}

var signatureShape = regexp.MustCompile(`^t=\d{1,19},v1=[0-9a-f]{64}$`)

func (m *Material) valid() bool {
	if m.Authorization == [32]byte{} || m.CredentialVersion <= 0 || m.Revision <= 0 ||
		!m.Credential.TransportFor(&m.Config) {
		return false
	}
	switch m.Purpose {
	case Send:
		return m.signedPayload()
	case Query:
		return m.readOnly() && m.Config.Queryable() && m.Digest != [32]byte{} && m.Size > 0
	case ProbeOnly:
		return m.readOnly() && m.Digest == [32]byte{} && m.Size == 0
	default:
		return false
	}
}

func (m *Material) signedPayload() bool {
	return signatureShape.MatchString(m.Signature) && len(m.Payload) > 0 && len(m.Payload) <= MaxPayload &&
		int(m.Size) == len(m.Payload) && m.Digest == sha256.Sum256(m.Payload)
}

func (m *Material) readOnly() bool {
	return len(m.Payload) == 0 && m.Signature == "" && m.PartitionKey == [32]byte{}
}

func (w *Worker) attempt(ctx context.Context, m *Material, l Lease) Outcome {
	timeout := min(m.Config.RequestTimeout, w.Clock.Until(m.Deadline), w.Clock.Until(l.Until)-time.Second)
	if l.Purpose == ProbeOnly {
		timeout = min(timeout, 5*time.Second)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if checker, ok := w.Store.(leaseChecker); ok {
		return w.monitored(ctx, checker, m, l)
	}
	return w.send(ctx, m, l)
}

// 发送前的原子消费是最后一道准入门。已在途时仍要响应紧急吊销或失租。
func (w *Worker) monitored(ctx context.Context, checker leaseChecker, m *Material, l Lease) Outcome {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var tasks errgroup.Group
	tasks.Go(func() error {
		ticker := w.Clock.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C():
				if err := checker.CheckLease(ctx, l); err != nil && ctx.Err() == nil {
					cancel()
					return err
				}
			}
		}
	})
	o := w.send(ctx, m, l)
	cancel()
	if err := tasks.Wait(); err != nil && o.Kind != Ambiguous && o.Kind != Confirmed {
		return w.noPermit(ctx, err)
	}
	return o
}

func (w *Worker) send(ctx context.Context, m *Material, l Lease) Outcome {
	var began, committed atomic.Bool
	before := func(writeCtx context.Context) error {
		if !Allowed(w.External, l.TenantID, l.Purpose) || !w.Clock.Now().Before(m.PermitUntil) ||
			!began.CompareAndSwap(false, true) {
			return ErrConflict
		}
		if err := w.Store.Start(writeCtx, l, m.PermitUntil); err != nil {
			return err
		}
		if !Allowed(w.External, l.TenantID, l.Purpose) || !w.Clock.Now().Before(m.PermitUntil) {
			return ErrConflict
		}
		if err := writeCtx.Err(); err != nil {
			return err
		}
		committed.Store(true)
		return nil
	}
	out := w.Adapter.Do(ctx, m, before)
	if out.Kind == Confirmed && !committed.Load() {
		return Result(Revoked, "MISSING_WRITE_PROOF", nil)
	}
	return out
}
