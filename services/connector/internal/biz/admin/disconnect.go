package admin

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// Outcome 把操作结果与收尾故障分开，后者在 RPC 边界记录但不得覆盖首次结果。
type Outcome struct {
	Session                 Session
	AuditError, RecordError error
}

// Disconnect 授权成功才占位。占位及后续步骤有独立的总时限，客户端断开后仍完成审计和记录。
func (u *UseCase) Disconnect(ctx context.Context, deviceID, requestID uuid.UUID) (Outcome, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = u.Clock.Now().Add(authorizationTimeout)
	}
	device, err := u.authorize(ctx, deviceID, u.Clock.Until(deadline)-executionReserve)
	if err != nil {
		return Outcome{}, err
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachedTimeout)
	defer cancel()

	if requestID == uuid.Nil {
		return u.execute(work, device, deadline)
	}
	req := Request{
		TenantID: device.TenantID, DeviceID: deviceID, RequestID: requestID,
		Owner: idgen.NewV7At(u.Clock.Now()),
	}
	start, stop := context.WithTimeout(work, operationTimeout)
	previous, err := u.Requests.Start(start, req)
	stop()
	if err != nil {
		if errorx.IsReason(err, errorx.ReasonUnavailable) {
			// 占位应答可能丢失。只释放属于当前尝试的标记，不重发 SET NX。
			return Outcome{RecordError: u.finish(work, req, nil)}, err
		}
		return Outcome{}, err
	}
	if previous != nil {
		return previous.replay()
	}
	out, err := u.execute(work, device, deadline)
	out.RecordError = u.finish(work, req, resultOf(out.Session, err))
	return out, err
}

func (u *UseCase) finish(ctx context.Context, req Request, result *Result) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	return u.Requests.Finish(ctx, req, result)
}

func resultOf(s Session, err error) *Result {
	switch errorx.ReasonOf(err) {
	case "":
		return &Result{Session: s}
	case ErrDeviceSessionNotFound.Reason(), errorx.ReasonTimeout:
		return &Result{Reason: errorx.ReasonOf(err)}
	default:
		return nil
	}
}

func (r Result) replay() (Outcome, error) {
	switch r.Reason {
	case "":
		return Outcome{Session: r.Session}, nil
	case ErrDeviceSessionNotFound.Reason():
		return Outcome{}, ErrDeviceSessionNotFound
	case errorx.ReasonTimeout:
		return Outcome{}, ErrTimeout
	default:
		return Outcome{}, ErrUnavailable
	}
}

func (u *UseCase) execute(ctx context.Context, device biz.Device, deadline time.Time) (Outcome, error) {
	s, err := u.lookup(ctx, device)
	if err != nil {
		return Outcome{}, err
	}
	check, stop := context.WithTimeout(ctx, operationTimeout)
	alive, err := u.Registry.Alive(check, s.Node)
	stop()
	if err != nil || !alive || u.Clock.Until(deadline) < executionReserve {
		return Outcome{}, ErrUnavailable.WithCause(err)
	}
	before, stop := context.WithTimeout(ctx, auditTimeout)
	err = u.Audit.Requested(before, s)
	stop()
	if err != nil {
		return Outcome{}, ErrUnavailable.WithCause(err)
	}
	err = u.kick(ctx, device, s)
	after, stop := context.WithTimeout(ctx, auditTimeout)
	defer stop()
	out := Outcome{AuditError: u.Audit.Completed(after, s, errorx.ReasonOf(err))}
	if err == nil {
		out.Session = s
	}
	return out, err
}

func (u *UseCase) kick(ctx context.Context, device biz.Device, s Session) error {
	send, stop := context.WithTimeout(ctx, controlTimeout)
	outcome := u.Control.Send(send, s.Node, biz.Control{
		Action: biz.KickDevice, TenantID: device.TenantID, DeviceID: device.DeviceID, Reason: "kicked",
	})
	stop()
	switch outcome {
	case biz.Done, biz.NotFound:
		return nil
	case biz.Rejected, biz.NoResponder:
		return ErrUnavailable
	default:
		// 控制应答丢失时只复读一次。原 epoch 已消失即成功，不能重发控制而误踢新会话。
		current, err := u.lookup(ctx, device)
		if errors.Is(err, ErrDeviceSessionNotFound) || err == nil && current.Epoch != s.Epoch {
			return nil
		}
		return ErrTimeout.WithCause(err)
	}
}
