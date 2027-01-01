package biz

import (
	"context"
	"encoding/json/jsontext"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestCreate(t *testing.T) {
	f := newFixture(t)
	f.input.Request = Request{ID: idgen.New(), Method: "set"}
	f.product.Numeric, f.product.BoolAsInt = true, true
	c, err := f.send(t)
	require.NoError(t, err)
	require.Equal(t, Sent, c.State)
	require.Len(t, f.sent, 1)
	require.Equal(t, "456", c.MessageID())
	require.Equal(t, `{"light":1}`, c.ParamsJSON)
	require.Contains(t, string(f.sent[0].Payload), `"id":"456"`)
	require.Equal(t, "/sys/p123456789/dev1/thing/property/set", c.Topic)
	require.Equal(t, f.clk.Now(), f.store.created.UnconfirmedAt)
	require.Equal(t, f.clk.Now().Add(lease), f.store.created.DispatchUntil)
	require.Equal(t, c.CreatedAt.Add(time.Hour), c.ExpireTime())
	require.Empty(t, c.Payload)
	f.product.ModelVersion = 0
	replay, err := f.send(t)
	require.NoError(t, err)
	require.Equal(t, c, replay)
	require.Len(t, f.sent, 1)
	f.input.Hash[0]++
	_, err = f.send(t)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	event := Feedback{Device: c.device(), MessageID: "456", At: f.clk.Now(), Reply: &Reply{At: f.clk.Now(), Code: 200}}
	require.NoError(t, f.Receive(t.Context(), event, nil))
	require.NoError(t, f.Receive(t.Context(), event, nil))
	event.Reply = nil
	require.NoError(t, f.Receive(t.Context(), event, nil))
	require.Equal(t, Succeeded, f.store.row.State)
	require.Equal(t, int64(4), f.store.row.Revision)
	event.MessageID = "999"
	require.NoError(t, f.Receive(t.Context(), event, nil))
	event.MessageID = c.ID.String()
	event.Device.ID = idgen.New()
	require.NoError(t, f.Receive(t.Context(), event, nil))
	require.Equal(t, int32(2), f.metrics.unmatched.Load())
}

func TestValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*fixture)
		want  error
	}{
		{"device timeout", func(f *fixture) { f.resolveErr = ErrTimeout }, ErrUnavailable},
		{"product timeout", func(f *fixture) { f.productErr = context.DeadlineExceeded }, ErrUnavailable},
		{"device hidden", func(f *fixture) { f.resolveErr = ErrDeviceNotFound }, ErrDeviceNotFound},
		{"limited", func(f *fixture) { f.resolveErr = RateLimited(time.Millisecond) }, ErrRate},
		{"wrong tenant", func(f *fixture) { f.product.TenantID = idgen.New() }, ErrProductNotFound},
		{"missing model", func(f *fixture) { f.product.ModelVersion = 0 }, ErrModelMissing},
		{"missing script", func(f *fixture) { f.product.Raw = true }, ErrScript},
		{"readonly", func(f *fixture) { f.input.Properties = map[string]jsontext.Value{"rpm": []byte("1")} }, ErrParameter},
		{"unknown", func(f *fixture) { f.input.Kind = Fetch; f.input.PropertyIDs = []string{"hi"} }, ErrParameter},
		{"value", func(f *fixture) { f.input.Properties["light"] = []byte("2") }, ErrParameter},
		{"topic", func(f *fixture) { f.input.Kind = Custom; f.input.Path = "other" }, ErrTopic},
		{"size", func(f *fixture) {
			f.input.Kind = Custom
			f.input.Path = "ctrl/p"
			f.input.Payload = make([]byte, MaxPayload+1)
		}, ErrPayload},
		{"service", func(f *fixture) { f.input.Kind = Invoke; f.input.ServiceID = "missing"; f.input.Params = []byte("{}") }, ErrParameter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			tc.setup(f)
			_, err := f.send(t)
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, f.store.created)
			require.Empty(t, f.sent)
		})
	}
}

func TestModesAndPaths(t *testing.T) {
	f := newFixture(t)
	f.input.Kind, f.input.ServiceID, f.input.Params = Invoke, "start", []byte("{}")
	f.input.TTL = time.Hour
	_, err := f.send(t)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	f.input.TTL, f.input.Timeout, f.input.ServiceID = 0, time.Second, "reboot"
	_, err = f.send(t)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	f.input.Timeout = 0
	c, err := f.send(t)
	require.NoError(t, err)
	require.Equal(t, Async, c.Mode)
	require.Equal(t, "thing.service.reboot", c.Method)
	f.input.Kind, f.input.Path, f.input.QoS, f.input.Payload = Custom, "ctrl/stop", new(int32(0)), []byte{0xff}
	c, err = f.send(t)
	require.NoError(t, err)
	require.Equal(t, Succeeded, c.State)
	require.Equal(t, "/p123456789/dev1/user/ctrl/stop", c.Topic)
	require.Contains(t, c.ParamsJSON, "base64")
	require.Equal(t, f.input.Payload, f.sent[1].Payload)
}

func TestDeliveryUnknown(t *testing.T) {
	for _, result := range []Result{Written, NotSubscribed, RateLimitedAck, NoSession, Draining, Transient, ExpiredAck, Rejected, Unknown, Superseded} {
		t.Run(string(result), func(t *testing.T) {
			f := newFixture(t)
			f.pending = func(c Command) Outcome {
				if len(f.sent) == 1 {
					f.store.superseded = result == Superseded
					f.session = Session{Node: "b", Epoch: 23}
					return Outcome{Result: Unknown, RetryOnce: true}
				}
				require.Equal(t, f.sent[0].ID, c.ID)
				return Outcome{Result: result}
			}
			c, err := f.send(t)
			require.NoError(t, err)
			if result == Written {
				require.True(t, c.UnconfirmedAt.IsZero())
				require.Equal(t, Sent, c.State)
				return
			}
			require.False(t, c.UnconfirmedAt.IsZero())
			require.Equal(t, Queued, c.State)
			require.Equal(t, int64(1), c.Attempts)
			require.Equal(t, TimerRetry, f.scheduled[0].Kind)
			if result == Superseded {
				require.Len(t, f.sent, 1)
			}
			f.clk.Advance(10*time.Minute + time.Second)
			known, err := f.Fire(t.Context(), f.scheduled[0])
			require.True(t, known)
			require.NoError(t, err)
			require.Equal(t, ErrUnknown.Reason(), f.store.row.ErrorReason)
			require.Empty(t, f.queue.entries)
		})
	}
}

func TestUnknownRetryCrossesCutoff(t *testing.T) {
	f := newFixture(t)
	start := f.clk.Now()
	f.pending = func(Command) Outcome {
		if len(f.sent) == 3 {
			// 定时重试在截止前获准，等待传输回执时恰好到达截止。
			f.clk.Advance(time.Second)
		}
		return Outcome{Result: Unknown, RetryOnce: true}
	}
	c, err := f.send(t)
	require.NoError(t, err)
	require.Equal(t, Queued, c.State)
	require.Len(t, f.sent, 2)
	require.Len(t, f.scheduled, 1)
	require.Equal(t, TimerRetry, f.scheduled[0].Kind)
	f.clk.Advance(9*time.Minute + 59*time.Second)
	ok, err := f.Fire(t.Context(), f.scheduled[0])
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, f.sent, 3)
	require.Equal(t, start.Add(10*time.Minute), f.expiration)
	require.NotEmpty(t, f.sent[0].Payload)
	for _, sent := range f.sent {
		require.Equal(t, c.MessageID(), sent.MessageID())
		require.Equal(t, f.sent[0].Payload, sent.Payload)
	}
	require.Equal(t, start, f.store.row.UnconfirmedAt)
	require.NotEmpty(t, f.store.intents)
	next := f.store.intents[len(f.store.intents)-1]
	require.Equal(t, TimerRetry, next.Kind)
	f.clk.Advance(next.FireAt.Sub(f.clk.Now()))
	ok, err = f.Fire(t.Context(), next)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, f.sent, 3)
	require.Equal(t, ErrUnknown.Reason(), f.store.row.ErrorReason)
}

// 服务调用可能有不可重复的副作用。写出结果未知后，任何重试入口都不能再次写出，到截止时以投递未知终结。
func TestUnknownServiceSentOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*fixture)
		state State
	}{
		{"ack timeout", func(*fixture) {}, Created},
		{"raw product", func(f *fixture) {
			f.product.Raw, f.product.ScriptVersion, f.encoded = true, 1, []byte{0x5a}
		}, Created},
		{"crash before record", func(f *fixture) { f.store.changeErr = ErrUnavailable }, Created},
		{"queued offline", func(f *fixture) { f.session = Session{} }, Queued},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.input.Kind, f.input.ServiceID, f.input.Params = Invoke, "reboot", []byte("{}")
			online := f.session
			f.pending = func(Command) Outcome { return Outcome{Result: Unknown, RetryOnce: true} }
			tc.setup(f)
			c, err := f.send(t)
			require.NoError(t, err)
			f.store.changeErr, f.session = nil, online
			if tc.state == Queued {
				require.Empty(t, f.sent)
				f.comeOnline(t, c)
			}
			require.Len(t, f.sent, 1)
			require.Equal(t, tc.state, f.store.row.State)
			start := f.store.row.UnconfirmedAt
			require.Equal(t, f.clk.Now(), start)
			for _, wait := range []time.Duration{lease, time.Minute, 8 * time.Minute, 49 * time.Second} {
				f.clk.Advance(wait)
				require.NoError(t, f.Redispatch(t.Context(), c.Ref))
				f.comeOnline(t, c)
				require.Len(t, f.sent, 1, "首次下发 %s 后再次写出", f.clk.Since(start))
				require.Equal(t, tc.state, f.store.row.State)
				require.Equal(t, start, f.store.row.UnconfirmedAt)
			}
			if tc.state == Created {
				require.Empty(t, f.queue.entries)
				f.clk.Advance(time.Second)
				require.NoError(t, f.Redispatch(t.Context(), c.Ref))
			} else {
				require.Len(t, f.store.intents, 1)
				timer := f.store.intents[0]
				require.Equal(t, TimerRetry, timer.Kind)
				require.Equal(t, start.Add(dedup), timer.FireAt)
				// 两台主机的时钟有偏差时定时器可能早到，须保留到期满再终结。
				var early *Deferred
				_, err = f.Fire(t.Context(), timer)
				require.ErrorAs(t, err, &early)
				require.Equal(t, time.Second, early.Delay)
				f.clk.Advance(time.Second)
				_, err = f.Fire(t.Context(), timer)
				require.NoError(t, err)
			}
			require.Len(t, f.sent, 1)
			require.Equal(t, Failed, f.store.row.State)
			require.Equal(t, ErrUnknown.Reason(), f.store.row.ErrorReason)
			require.True(t, f.store.row.DeliveryUnconfirmed())
			require.Empty(t, f.queue.entries)
		})
	}
}

// comeOnline 模拟设备以新会话上线，并执行该会话的有序补发。
func (f *fixture) comeOnline(t *testing.T, c Command) {
	t.Helper()
	f.session.Epoch++
	f.scheduled = nil
	require.NoError(t, f.Online(t.Context(), c.device(), f.session.Epoch, f.clk.Now()))
	require.Len(t, f.scheduled, 1)
	_, err := f.Fire(t.Context(), f.scheduled[0])
	require.NoError(t, err)
}

// 等待期间的送达回执和应答照常推进状态，不受停止重发影响。
func TestUnknownServiceConfirmed(t *testing.T) {
	f := newFixture(t)
	f.input.Kind, f.input.ServiceID, f.input.Params = Invoke, "reboot", []byte("{}")
	f.pending = func(Command) Outcome { return Outcome{Result: Unknown, RetryOnce: true} }
	c, err := f.send(t)
	require.NoError(t, err)
	require.Len(t, f.sent, 1)
	require.Equal(t, Created, c.State)
	require.True(t, c.DeliveryUnconfirmed())
	in := Feedback{Device: c.device(), MessageID: c.ID.String(), At: f.clk.Now()}
	require.NoError(t, f.Receive(t.Context(), in, nil))
	require.Equal(t, Delivered, f.store.row.State)
	require.False(t, f.store.row.DeliveryUnconfirmed())
	in.Reply = &Reply{Code: 200, At: f.clk.Now()}
	require.NoError(t, f.Receive(t.Context(), in, nil))
	require.Equal(t, Succeeded, f.store.row.State)
	require.Len(t, f.sent, 1)
}

// 升级前登记的短间隔定时器在期满前很久就会到期。须改为登记期满时刻并确认消息，否则会一直占用消费者的在途名额。
// 只有时钟偏差造成的少量提前才推迟，且不增加登记。
func TestEarlyServiceRetry(t *testing.T) {
	f := newFixture(t)
	f.input.Kind, f.input.ServiceID, f.input.Params = Invoke, "reboot", []byte("{}")
	f.pending = func(Command) Outcome { return Outcome{Result: Unknown, RetryOnce: true} }
	online := f.session
	f.session = Session{}
	c, err := f.send(t)
	require.NoError(t, err)
	f.session = online
	f.comeOnline(t, c)
	due := f.store.row.UnconfirmedAt.Add(dedup)
	old := f.store.intents[0]
	f.clk.Advance(5 * time.Second)
	for range 2 {
		_, err = f.Fire(t.Context(), old)
		require.NoError(t, err)
	}
	require.Len(t, f.store.intents, 2)
	next := f.store.intents[1]
	require.Equal(t, TimerRetry, next.Kind)
	require.Equal(t, old.Version+1, next.Version)
	require.Equal(t, next.Version, f.store.row.Attempts)
	require.Equal(t, due, next.FireAt)
	f.clk.Advance(due.Sub(f.clk.Now()) - lease)
	var early *Deferred
	_, err = f.Fire(t.Context(), next)
	require.ErrorAs(t, err, &early)
	require.Equal(t, lease, early.Delay)
	require.Len(t, f.store.intents, 2)
	f.clk.Advance(lease)
	_, err = f.Fire(t.Context(), next)
	require.NoError(t, err)
	require.Equal(t, ErrUnknown.Reason(), f.store.row.ErrorReason)
	require.Len(t, f.sent, 1)
}

// 有效期短于十分钟时先到有效期。之后到达的首次应答仍补记，供调用方核实。
func TestServiceExpiresBeforeCutoff(t *testing.T) {
	f := newFixture(t)
	f.input.Kind, f.input.ServiceID, f.input.Params = Invoke, "reboot", []byte("{}")
	f.input.TTL = 5 * time.Minute
	f.pending = func(Command) Outcome { return Outcome{Result: Unknown, RetryOnce: true} }
	c, err := f.send(t)
	require.NoError(t, err)
	f.clk.Advance(f.input.TTL)
	require.NoError(t, f.Expire(t.Context(), c.Ref, Async))
	expired := f.store.row
	require.Equal(t, Expired, expired.State)
	require.Empty(t, expired.ErrorReason)
	require.True(t, expired.DeliveryUnconfirmed())
	f.clk.Advance(time.Minute)
	in := Feedback{Device: c.device(), MessageID: c.ID.String(), At: f.clk.Now(), Reply: &Reply{Code: 200, At: f.clk.Now()}}
	require.NoError(t, f.Receive(t.Context(), in, nil))
	require.Equal(t, int32(200), f.store.row.ReplyCode)
	require.Equal(t, Expired, f.store.row.State)
	require.False(t, f.store.row.DeliveryUnconfirmed())
	require.Equal(t, expired.FinishedAt, f.store.row.FinishedAt)
	require.Equal(t, expired.TerminalRevision, f.store.row.TerminalRevision)
}

// 确定未写出的尝试会清除标记，服务调用照常重试。
func TestUnwrittenServiceRetried(t *testing.T) {
	f := newFixture(t)
	f.input.Kind, f.input.ServiceID, f.input.Params = Invoke, "reboot", []byte("{}")
	f.pending = func(Command) Outcome { return Outcome{Result: Transient, RetryOnce: true} }
	c, err := f.send(t)
	require.NoError(t, err)
	require.Equal(t, Queued, c.State)
	require.False(t, c.DeliveryUnconfirmed())
	require.Len(t, f.sent, 2)
	require.Len(t, f.scheduled, 1)
	require.Equal(t, f.clk.Now().Add(5*time.Second), f.scheduled[0].FireAt)
	f.pending = nil
	f.clk.Advance(5 * time.Second)
	_, err = f.Fire(t.Context(), f.scheduled[0])
	require.NoError(t, err)
	require.Equal(t, Sent, f.store.row.State)
	require.Len(t, f.sent, 3)
	require.Empty(t, f.queue.entries)
}

func TestRecovery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		setup  func(*fixture)
		want   State
		marker bool
	}{
		{"lost response", func(f *fixture) { f.store.changeErr = ErrUnavailable }, Created, true},
		{"session lookup", func(f *fixture) { f.sessionErr = ErrUnavailable }, Created, false},
		{"queue storage", func(f *fixture) { f.session = Session{}; f.queue.addErr = ErrUnavailable }, Created, false},
		{"offline", func(f *fixture) { f.session = Session{} }, Queued, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			tc.setup(f)
			c, err := f.send(t)
			require.NoError(t, err)
			require.Equal(t, tc.want, c.State)
			require.Equal(t, tc.marker, !f.store.created.UnconfirmedAt.IsZero())
			require.Equal(t, f.clk.Now().Add(lease), f.store.created.DispatchUntil)
			f.store.changeErr, f.sessionErr, f.queue.addErr = nil, nil, nil
			f.session = Session{Node: "n", Epoch: 6, Connected: f.clk.Now()}
			f.clk.Advance(lease)
			if c.State == Created {
				require.NoError(t, f.Redispatch(t.Context(), c.Ref))
				require.NoError(t, f.Redispatch(t.Context(), c.Ref))
			} else {
				f.queue.entries = nil
				require.NoError(t, f.Online(t.Context(), c.device(), 6, f.session.Connected))
				require.Len(t, f.scheduled, 1)
				for range 2 {
					_, err = f.Fire(t.Context(), f.scheduled[0])
					require.NoError(t, err)
				}
			}
			require.Equal(t, Sent, f.store.row.State)
			require.True(t, f.store.row.UnconfirmedAt.IsZero())
			require.Empty(t, f.queue.entries)
		})
	}
}

func TestQueueCapacity(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		reject, stale, unknown bool
		state                  State
		want                   error
	}{
		{"cleanup", true, true, false, Queued, nil},
		{"evict", false, false, false, Queued, nil},
		{"reject", true, false, false, Failed, ErrQueueFull},
		{"unknown", true, false, true, Created, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			old := idgen.New()
			f.queue.entries = []uuid.UUID{old}
			if tc.stale {
				f.store.stale = old
			}
			f.store.evicted = old
			f.product.RejectNewest = tc.reject
			if tc.unknown {
				f.pending = func(Command) Outcome { return Outcome{Result: Unknown, RetryOnce: true} }
			} else {
				f.session = Session{}
			}
			c, err := f.send(t)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.state, c.State)
			if tc.state == Queued {
				require.Equal(t, []uuid.UUID{c.ID}, f.queue.entries)
				for range 2 {
					canceled, err := f.Cancel(f.asUser(t), c.ID)
					require.NoError(t, err)
					require.Equal(t, Canceled, canceled.State)
				}
				require.Empty(t, f.queue.entries)
			} else {
				require.Equal(t, []uuid.UUID{old}, f.queue.entries)
			}
		})
	}
}

func TestResendAfterRace(t *testing.T) {
	f := newFixture(t)
	f.pending = func(Command) Outcome {
		f.session.Epoch++
		return Outcome{Result: NoSession}
	}
	f.scheduleResult = TimerSuperseded
	c, err := f.send(t)
	require.NoError(t, err)
	require.Len(t, f.scheduled, 2)
	require.Equal(t, c.DeviceID.String()+"."+c.ID.String(), f.scheduled[1].Key)
	f.pending = nil
	_, err = f.Fire(t.Context(), f.scheduled[1])
	require.NoError(t, err)
	require.Equal(t, Sent, f.store.row.State)
	f.scheduleErr = ErrUnavailable
	require.NoError(t, f.Online(t.Context(), c.device(), 25, f.clk.Now()))
	require.Equal(t, TimerResend, f.store.intents[0].Kind)
	require.Equal(t, int32(1), f.metrics.degraded.Load())
}

// 队首定时器还会触发时不登记指令键，否则新指令会先于离线期间的指令写出。
func TestResendKeepsHead(t *testing.T) {
	f := newFixture(t)
	f.pending = func(Command) Outcome {
		f.session.Epoch++
		return Outcome{Result: NoSession}
	}
	c, err := f.send(t)
	require.NoError(t, err)
	require.Equal(t, Queued, c.State)
	require.Len(t, f.scheduled, 1)
	require.Equal(t, c.DeviceID.String(), f.scheduled[0].Key)
	require.Equal(t, f.session.Epoch, f.scheduled[0].Version)
}

func TestTenantIsolation(t *testing.T) {
	f := newFixture(t)
	f.session = Session{}
	c, err := f.send(t)
	require.NoError(t, err)
	f.user.DataScope = principal.ScopeOrg
	f.resolveErr = ErrDeviceNotFound
	_, err = f.Get(f.asUser(t), c.ID)
	require.ErrorIs(t, err, ErrCommandNotFound)
	_, err = f.Cancel(f.asUser(t), c.ID)
	require.ErrorIs(t, err, ErrCommandNotFound)
	_, _, err = f.List(f.asUser(t), Query{})
	require.ErrorIs(t, err, ErrDenied)
	_, err = f.CreateBroadcast(f.asUser(t), BroadcastInput{})
	require.ErrorIs(t, err, ErrDenied)
	_, err = f.ScriptCircuit(f.asUser(t), c.ProductID, CircuitOpen, 1)
	require.ErrorIs(t, err, ErrDenied)
	f.user.Type, f.user.PlatformAdmin = principal.TypeApp, true
	_, err = f.CreateBroadcast(f.asUser(t), BroadcastInput{})
	require.ErrorIs(t, err, ErrDenied)
	require.Empty(t, f.sent)
	require.Equal(t, Queued, f.store.row.State)
	f.resolveErr = nil
	rows, _, err := f.List(f.asUser(t), Query{DeviceID: c.DeviceID})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	f.user.Type = principal.TypeService
	_, err = f.send(t)
	require.ErrorIs(t, err, ErrDenied)
}

func TestCircuitIntervention(t *testing.T) {
	f := newFixture(t)
	f.replacement = new(f.product)
	f.replacement.Raw = true
	f.replacement.ScriptVersion = 3
	f.product.ModelVersion = 0
	f.encoded = []byte("encoded-raw")
	c, err := f.send(t)
	require.NoError(t, err)
	require.Equal(t, Raw, c.Type)
	require.Equal(t, f.encoded, f.sent[0].Payload)
	require.Contains(t, c.ParamsJSON, c.ID.String())
	f.product, f.replacement = *f.replacement, nil
	f.user.PlatformAdmin = true
	_, err = f.ScriptCircuit(f.asUser(t), c.ProductID, CircuitOpen, 3)
	require.ErrorIs(t, err, ErrDenied)
	f.user.HomeTenantID = idgen.NewString()
	_, err = f.ScriptCircuit(f.asUser(t), c.ProductID, CircuitOpen, 1)
	require.ErrorIs(t, err, ErrVersion)
	_, err = f.ScriptCircuit(f.asUser(t), c.ProductID, CircuitOpen, 3)
	require.NoError(t, err)
	_, err = f.send(t)
	require.ErrorIs(t, err, ErrScript)
	require.Len(t, f.sent, 1)
	record, err := f.ScriptCircuit(f.asUser(t), c.ProductID, "", 0)
	require.NoError(t, err)
	require.Equal(t, CircuitOpen, record.Action)
	_, err = f.ScriptCircuit(f.asUser(t), c.ProductID, CircuitReset, 3)
	require.NoError(t, err)
	for range 2 {
		f.clk.Advance(time.Minute)
		_, err = f.send(t)
		require.NoError(t, err)
	}
	require.Equal(t, int32(1), f.metrics.reset.Load())
	require.Len(t, f.sent, 3)
	f.encoded = make([]byte, MaxPayload+1)
	_, err = f.send(t)
	require.ErrorIs(t, err, ErrPayload)
}

func TestBroadcastIdempotent(t *testing.T) {
	f := newFixture(t)
	in := BroadcastInput{
		Request: Request{Method: "broadcast", ID: idgen.New()}, ProductKey: f.product.ProductKey,
		Path: "alerts", Payload: []byte("hello"),
	}
	b, err := f.CreateBroadcast(f.asUser(t), in)
	require.NoError(t, err)
	require.Equal(t, int64(1), b.Responded)
	require.Equal(t, int64(23), b.Recipients)
	require.Equal(t, "partial", f.metrics.result)
	f.productErr = ErrUnavailable
	got, err := f.CreateBroadcast(f.asUser(t), in)
	require.NoError(t, err)
	require.Equal(t, b, got)
	require.Equal(t, 1, f.queue.limited)
	got, err = f.GetBroadcast(f.asUser(t), b.ID)
	require.NoError(t, err)
	require.Equal(t, b, got)
	f.productErr = nil
	rows, q, err := f.ListBroadcasts(f.asUser(t), Query{ProductKey: b.ProductKey})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, b.ProductID, q.ProductID)
}

func TestCircuitUsesCurrentVersion(t *testing.T) {
	f := newFixture(t)
	f.user.PlatformAdmin = true
	f.user.HomeTenantID = idgen.NewString()
	f.product.ScriptVersion = 7
	f.replacement = new(f.product)
	f.replacement.ScriptVersion = 8
	ctx := f.asUser(t)
	_, err := f.ScriptCircuit(ctx, f.product.ID, CircuitOpen, 7)
	require.ErrorIs(t, err, ErrVersion)
	require.Empty(t, f.store.intervention)
	record, err := f.ScriptCircuit(ctx, f.product.ID, CircuitOpen, 8)
	require.NoError(t, err)
	require.Equal(t, int64(8), record.Version)
	f.replacement.TenantID = idgen.New()
	_, err = f.ScriptCircuit(ctx, f.product.ID, CircuitReset, 8)
	require.ErrorIs(t, err, ErrProductNotFound)
	require.Equal(t, record, f.store.intervention)
}

func TestInvalidIDBeforeCreate(t *testing.T) {
	// 随机源异常时若得到没有时间戳的 ID，不能将其写到错误的月份。
	f := newFixture(t)
	f.IDs = idgen.NewSequence(uuid.Nil, uuid.Nil)
	_, err := f.send(t)
	require.ErrorIs(t, err, ErrUnavailable)
	require.Empty(t, f.store.created)
	require.Empty(t, f.sent)
	_, err = f.CreateBroadcast(f.asUser(t), BroadcastInput{ProductKey: f.product.ProductKey, Path: "alerts", Payload: []byte("alert")})
	require.ErrorIs(t, err, ErrUnavailable)
	require.Empty(t, f.store.broadcast)
}
