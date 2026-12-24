package admin

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type fixture struct {
	t                                                                                    *testing.T
	use                                                                                  *UseCase
	device                                                                               biz.Device
	session                                                                              Session
	previous, recorded                                                                   *Result
	req                                                                                  Request
	calls                                                                                []string
	resolveErr, startErr, lookupErr, aliveErr, beforeErr, afterErr, finishErr, reloadErr error
	dead, renewed                                                                        bool
	gets                                                                                 int
	outcome                                                                              biz.Outcome
	reason                                                                               string
	onCall                                                                               func(ctx context.Context, step string)
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	device := biz.Device{
		TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New(),
		Key: biz.Key{ProductKey: "product01", DeviceName: "device01"},
	}
	f := &fixture{
		t: t, device: device, outcome: biz.Done,
		session: Session{
			TenantID: device.TenantID, DeviceID: device.DeviceID, Node: "node-a", Epoch: 42,
			ProductKey: device.ProductKey, DeviceName: device.DeviceName, ConnectionID: "connection42", MQTTVersion: "5",
			ConnectTime: time.Unix(10, 0).UTC(),
		},
	}
	f.use = &UseCase{Targets: f, Registry: f, Requests: f, Audit: f, Control: f, Clock: clock.Real()}
	return f
}

func (f *fixture) call(ctx context.Context, step string, limit time.Duration) {
	f.t.Helper()
	deadline, ok := ctx.Deadline()
	assert.True(f.t, ok, step)
	assert.LessOrEqual(f.t, f.use.Clock.Until(deadline), limit, step)
	assert.NoError(f.t, ctx.Err(), step)
	f.calls = append(f.calls, step)
	if f.onCall != nil {
		f.onCall(ctx, step)
	}
}

func (f *fixture) Resolve(ctx context.Context, did uuid.UUID) (biz.Device, error) {
	f.call(ctx, "resolve", authorizationTimeout)
	d := f.device
	d.DeviceID = did
	return d, f.resolveErr
}

func (f *fixture) Lookup(ctx context.Context, d biz.Device) (Session, error) {
	f.call(ctx, "lookup", operationTimeout)
	f.gets++
	s := f.session
	s.DeviceID = d.DeviceID
	if f.gets == 1 {
		return s, f.lookupErr
	}
	if f.renewed {
		s.Epoch++
	}
	return s, f.reloadErr
}

func (f *fixture) Alive(ctx context.Context, node string) (bool, error) {
	f.call(ctx, "alive", operationTimeout)
	assert.Equal(f.t, f.session.Node, node)
	return !f.dead, f.aliveErr
}

func (f *fixture) Start(ctx context.Context, r Request) (*Result, error) {
	f.call(ctx, "start", operationTimeout)
	assert.Equal(f.t, f.device.TenantID, r.TenantID)
	assert.NotEqual(f.t, uuid.Nil, r.RequestID)
	assert.NotEqual(f.t, uuid.Nil, r.Owner)
	f.req = r
	return f.previous, f.startErr
}

func (f *fixture) Finish(ctx context.Context, r Request, result *Result) error {
	f.call(ctx, "finish", operationTimeout)
	assert.Equal(f.t, f.req, r)
	f.recorded = result
	return f.finishErr
}

func (f *fixture) Requested(ctx context.Context, s Session) error {
	f.call(ctx, "requested", auditTimeout)
	assert.Equal(f.t, f.session.Node, s.Node)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return f.beforeErr
}

func (f *fixture) Completed(ctx context.Context, s Session, reason string) error {
	f.call(ctx, "completed", auditTimeout)
	assert.Equal(f.t, f.session.Node, s.Node)
	f.reason = reason
	return f.afterErr
}

func (f *fixture) Send(ctx context.Context, node string, control biz.Control) biz.Outcome {
	f.call(ctx, "send", controlTimeout)
	assert.Equal(f.t, f.session.Node, node)
	assert.Equal(f.t, biz.Control{
		Action: biz.KickDevice, TenantID: f.session.TenantID, DeviceID: control.DeviceID,
		Reason: "kicked",
	}, control)
	assert.NotEqual(f.t, uuid.Nil, control.DeviceID)
	return f.outcome
}

func TestDisconnectOutcomes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		outcome biz.Outcome
		renewed bool
		reread  error
		want    error
	}{
		{"断开成功", biz.Done, false, nil, nil},
		{"已结束", biz.NotFound, false, nil, nil},
		{"节点拒绝", biz.Rejected, false, nil, ErrUnavailable},
		{"没有响应者", biz.NoResponder, false, nil, ErrUnavailable},
		{"超时仍为原代次", biz.Timeout, false, nil, ErrTimeout},
		{"超时注册表读取失败", biz.Timeout, false, ErrUnavailable, ErrTimeout},
		{"超时原会话消失", biz.Timeout, false, ErrDeviceSessionNotFound, nil},
		{"超时设备已重连", biz.Timeout, true, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			f.outcome, f.renewed, f.reloadErr = tc.outcome, tc.renewed, tc.reread
			out, err := f.use.Disconnect(t.Context(), f.device.DeviceID, uuid.New())
			require.ErrorIs(t, err, tc.want)
			expected := []string{"resolve", "start", "lookup", "alive", "requested", "send"}
			if tc.outcome == biz.Timeout {
				expected = append(expected, "lookup")
			}
			assert.Equal(t, append(expected, "completed", "finish"), f.calls)
			assert.Equal(t, errorx.ReasonOf(tc.want), f.reason)
			switch {
			case tc.want == nil:
				assert.Equal(t, f.session, out.Session)
				assert.Equal(t, &Result{Session: f.session}, f.recorded)
			case errors.Is(tc.want, ErrUnavailable):
				assert.Nil(t, f.recorded)
			default:
				assert.Equal(t, &Result{Reason: f.reason}, f.recorded)
			}
		})
	}
}

func TestFailuresBeforeControl(t *testing.T) {
	t.Parallel()
	denied := errorx.PermissionDenied(errorx.ReasonPermissionDenied, "拒绝")
	conflict := errorx.Aborted(errorx.ReasonConflict, "重复占用")
	limited := errorx.ResourceExhausted(errorx.ReasonRateLimited, "限速")
	for _, tc := range []struct {
		name  string
		set   func(*fixture)
		want  error
		calls []string
	}{
		{"角色拒绝", func(f *fixture) { f.resolveErr = denied }, denied, []string{"resolve"}},
		{"不可见", func(f *fixture) { f.resolveErr = ErrDeviceSessionNotFound }, ErrDeviceSessionNotFound, []string{"resolve"}},
		{"设备限速", func(f *fixture) { f.resolveErr = limited }, limited, []string{"resolve"}},
		{"正在处理", func(f *fixture) { f.startErr = conflict }, conflict, []string{"resolve", "start"}},
		{"占位应答丢失", func(f *fixture) { f.startErr = ErrUnavailable }, ErrUnavailable, []string{"resolve", "start", "finish"}},
		{
			"没有会话", func(f *fixture) { f.lookupErr = ErrDeviceSessionNotFound }, ErrDeviceSessionNotFound,
			[]string{"resolve", "start", "lookup", "finish"},
		},
		{
			"注册表故障", func(f *fixture) { f.lookupErr = ErrUnavailable }, ErrUnavailable,
			[]string{"resolve", "start", "lookup", "finish"},
		},
		{"节点已失效", func(f *fixture) { f.dead = true }, ErrUnavailable, []string{"resolve", "start", "lookup", "alive", "finish"}},
		{
			"节点租约故障", func(f *fixture) { f.aliveErr = ErrUnavailable }, ErrUnavailable,
			[]string{"resolve", "start", "lookup", "alive", "finish"},
		},
		{
			"执行前审计失败", func(f *fixture) { f.beforeErr = errors.New("无确认") }, ErrUnavailable,
			[]string{"resolve", "start", "lookup", "alive", "requested", "finish"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			tc.set(f)
			_, err := f.use.Disconnect(t.Context(), f.device.DeviceID, uuid.New())
			require.ErrorIs(t, err, tc.want)
			assert.Equal(t, tc.calls, f.calls)
			if tc.name == "没有会话" {
				assert.Equal(t, &Result{Reason: ErrDeviceSessionNotFound.Reason()}, f.recorded)
			} else {
				assert.Nil(t, f.recorded)
			}
		})
	}
}

func TestReplay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		reason string
		want   error
	}{
		{"", nil},
		{errorx.ReasonTimeout, ErrTimeout},
		{ErrDeviceSessionNotFound.Reason(), ErrDeviceSessionNotFound},
		{"INVALID_RESULT", ErrUnavailable},
	} {
		f := newFixture(t)
		f.previous = &Result{Session: f.session, Reason: tc.reason}
		out, err := f.use.Disconnect(t.Context(), f.device.DeviceID, uuid.New())
		require.ErrorIs(t, err, tc.want)
		if tc.want == nil {
			assert.Equal(t, f.session, out.Session)
		}
		assert.Equal(t, []string{"resolve", "start"}, f.calls)
	}
}

func TestNoRequestID(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for _, did := range []uuid.UUID{f.device.DeviceID, idgen.New(), f.device.DeviceID} {
		out, err := f.use.Disconnect(t.Context(), did, uuid.Nil)
		require.NoError(t, err)
		assert.Equal(t, did, out.Session.DeviceID)
		assert.Equal(t, f.session.Epoch, out.Session.Epoch)
		assert.Equal(t, []string{"resolve", "lookup", "alive", "requested", "send", "completed"}, f.calls)
		f.calls = nil
		f.session.Epoch++
	}
}

func TestFinalizeAfterClientCancellation(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.onCall = func(_ context.Context, step string) {
		if step == "send" {
			cancel()
		}
	}
	f.afterErr = errors.New("审计失败")
	f.finishErr = errors.New("结果写入失败")
	out, err := f.use.Disconnect(ctx, f.device.DeviceID, uuid.New())
	require.NoError(t, err)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	assert.ErrorIs(t, out.AuditError, f.afterErr)
	assert.ErrorIs(t, out.RecordError, f.finishErr)
	assert.Equal(t, f.session, out.Session)
	assert.Equal(t, &Result{Session: f.session}, f.recorded)
}

func TestBudgets(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.onCall = func(_ context.Context, step string) {
			if step == "resolve" {
				<-f.use.Clock.After(2 * time.Second)
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		got, err := f.use.Get(ctx, f.device.DeviceID)
		require.NoError(t, err)
		assert.Equal(t, f.session, got)
		f.calls = nil
		ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err = f.use.Disconnect(ctx, f.device.DeviceID, uuid.New())
		require.ErrorIs(t, err, ErrUnavailable)
		assert.Equal(t, []string{"resolve"}, f.calls)
		f.calls = nil
		_, err = f.use.Disconnect(ctx, f.device.DeviceID, uuid.New())
		require.ErrorIs(t, err, ErrUnavailable)
		assert.Empty(t, f.calls)
		f.resolveErr = ErrDeviceSessionNotFound
		_, err = f.use.Get(t.Context(), f.device.DeviceID)
		require.ErrorIs(t, err, ErrDeviceSessionNotFound)
	})
}

func TestBudgetAfterReservation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		f.onCall = func(_ context.Context, step string) {
			switch step {
			case "resolve":
				<-f.use.Clock.After(1400 * time.Millisecond)
			case "alive":
				<-f.use.Clock.After(150 * time.Millisecond)
			}
		}
		_, err := f.use.Disconnect(ctx, f.device.DeviceID, uuid.New())
		require.ErrorIs(t, err, ErrUnavailable)
		assert.Equal(t, []string{"resolve", "start", "lookup", "alive", "finish"}, f.calls)
		assert.Nil(t, f.recorded)
	})
}

func TestAuditWaitBounded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.onCall = func(ctx context.Context, step string) {
			if step == "requested" {
				<-ctx.Done()
			}
		}
		_, err := f.use.Disconnect(t.Context(), f.device.DeviceID, uuid.New())
		require.ErrorIs(t, err, ErrUnavailable)
		assert.Equal(t, []string{"resolve", "start", "lookup", "alive", "requested", "finish"}, f.calls)
		assert.Nil(t, f.recorded)
	})
}
