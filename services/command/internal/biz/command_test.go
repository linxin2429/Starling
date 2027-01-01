package biz

import (
	"math"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func testClock() *clock.Fake { return clock.NewFake(time.Date(2026, 12, 21, 3, 4, 5, 0, time.UTC)) }

func sample(now time.Time, mode Mode, state State) Command {
	return Command{
		Ref: Ref{TenantID: idgen.New(), ID: idgen.NewV7At(now), DeviceID: idgen.New()}, ProductID: idgen.New(),
		ProductKey: "p123456789", DeviceName: "d1", Type: Set, Method: setMethod, State: state, Mode: mode,
		CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Hour), Revision: 1, Payload: []byte("payload"), QoS: 1,
	}
}

func TestTransitions(t *testing.T) {
	now := testClock().Now()
	// 按设计逐项列举合法转移。已终结记录仍可补记送达、写出和首次应答。
	for _, tc := range []struct {
		from, written, receipt, success, fail, timeout, expired, canceled, evicted State
	}{
		{Created, Sent, Delivered, Succeeded, Failed, Timeout, Expired, "", ""},
		{Queued, Sent, Delivered, Succeeded, Failed, Timeout, Expired, Canceled, Failed},
		{Sent, Sent, Delivered, Succeeded, Failed, Timeout, Expired, "", ""},
		{Delivered, Delivered, Delivered, Succeeded, Failed, Timeout, Expired, "", ""},
		{Succeeded, Succeeded, Succeeded, "", "", "", "", "", ""},
		{Failed, Failed, Failed, Failed, Failed, "", "", "", ""},
		{Timeout, Timeout, Timeout, Timeout, Timeout, "", "", "", ""},
		{Expired, Expired, Expired, Expired, Expired, "", "", "", ""},
		{Canceled, Canceled, Canceled, Canceled, Canceled, "", "", "", ""},
	} {
		for _, op := range []struct {
			name string
			mode Mode
			to   State
			fire func(*Change)
		}{
			{"written", Async, tc.written, func(m *Change) { m.Written(now, false) }},
			{"receipt", Async, tc.receipt, func(m *Change) { m.Receipt(now, now) }},
			{"success", Sync, tc.success, func(m *Change) { m.Answer(Reply{At: now, Code: 200}, now) }},
			{"failure", Sync, tc.fail, func(m *Change) { m.Answer(Reply{At: now, Code: 500}, now) }},
			{"timeout", Sync, tc.timeout, func(m *Change) { m.Expire(Sync, now) }},
			{"expired", Async, tc.expired, func(m *Change) { m.Expire(Async, now) }},
			{"cancel", Async, tc.canceled, func(m *Change) { _ = m.Cancel(now) }},
			{"evict", Async, tc.evicted, func(m *Change) { m.Evict(now) }},
		} {
			t.Run(string(tc.from)+"/"+op.name, func(t *testing.T) {
				m := Change{Command: sample(now.Add(-time.Hour), op.mode, tc.from)}
				if tc.from.Final() {
					m.Payload = nil
				}
				if tc.from == Succeeded {
					m.RepliedAt = now.Add(-time.Hour) // 只有首次应答能使业务指令成功。
				}
				op.fire(&m)
				op.fire(&m)
				if op.to == "" {
					require.False(t, m.Dirty)
					require.Empty(t, m.Events)
					require.Equal(t, tc.from, m.State)
					return
				}
				require.True(t, m.Dirty)
				require.Len(t, m.Events, 1)
				require.Equal(t, int64(2), m.Revision)
				require.Equal(t, op.to, m.Events[0].State)
				require.Equal(t, op.to, m.State)
				require.Empty(t, m.Payload)
				if op.to.Final() && !tc.from.Final() && op.mode == Async {
					require.Len(t, m.Intents, 1)
					require.Equal(t, TimerExpire, m.Intents[0].Kind)
					require.True(t, m.Intents[0].Cancel)
				}
			})
		}
	}
}

func TestCustomAndLease(t *testing.T) {
	now := testClock().Now()
	for _, tc := range []struct {
		qos       int32
		noReceipt bool
		state     State
	}{
		{0, false, Succeeded}, {1, true, Succeeded}, {1, false, Sent},
	} {
		m := Change{Command: sample(now, Async, Queued)}
		m.Type, m.QoS = Custom, tc.qos
		require.Empty(t, m.MessageID())
		m.DispatchUntil = now.Add(lease)
		require.ErrorIs(t, m.Cancel(now), ErrConflict)
		m.Evict(now)
		m.Answer(Reply{Code: 200, At: now}, now)
		m.Expire(Sync, now.Add(time.Hour))
		m.Expire(Async, now)
		require.False(t, m.Dirty)
		m.Written(now, tc.noReceipt)
		require.Equal(t, tc.state, m.State)
		require.Equal(t, Sent, m.Events[0].State)
		m.Receipt(now, now)
		require.Equal(t, Succeeded, m.State)
		require.Len(t, m.Events, 3)
		require.Equal(t, int64(4), m.Revision)
	}
}

func TestAcquireWindowAndRetries(t *testing.T) {
	clk := testClock()
	u := New(Dependencies{Clock: clk}, Options{MaxAttempts: 3})
	now := clk.Now()
	m := Change{Command: sample(now, Async, Created)}
	job := dispatch{session: Session{Node: "n"}}
	ok, err := u.acquire(&m, &job)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, job.newMarker)
	require.Equal(t, now, m.UnconfirmedAt)
	require.Equal(t, now.Add(lease), m.DispatchUntil)
	_, err = u.acquire(&m, &job)
	require.ErrorAs(t, err, new(*Deferred))
	clk.Advance(9*time.Minute + 59*time.Second)
	job.newMarker = false
	ok, err = u.acquire(&m, &job)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, job.newMarker)
	job.command = m.Command
	retry, applied := m.complete(clk.Now(), job, Outcome{Result: NotSubscribed}, nil, true)
	require.True(t, applied)
	require.Equal(t, now, m.UnconfirmedAt)
	require.Equal(t, int64(1), retry.Version)
	require.Equal(t, Queued, m.State)
	require.Equal(t, clk.Now().Add(5*time.Second), retry.FireAt)
	clk.Advance(2 * time.Second)
	ok, err = u.acquire(&m, &job)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, Failed, m.State)
	require.Equal(t, ErrUnknown.Reason(), m.ErrorReason)
	m = Change{Command: sample(now, Async, Created)}
	m.Attempts = 3
	ok, err = u.acquire(&m, &job)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, ErrAttempts.Reason(), m.ErrorReason)
}

func TestOutcomes(t *testing.T) {
	for _, tc := range []struct {
		result                Result
		problem               error
		sync, initial, queued State
		retry                 bool
	}{
		{Written, nil, Sent, Sent, Sent, false},
		{NotSubscribed, ErrNotSubscribed, Failed, Queued, Queued, true},
		{RateLimitedAck, ErrRate, Failed, Queued, Queued, true},
		{Transient, ErrUnavailable, Failed, Queued, Queued, true},
		{NoSession, ErrOffline, Failed, Queued, Queued, false},
		{Draining, ErrUnavailable, Failed, Queued, Queued, false},
		{ExpiredAck, ErrRejected, Failed, Expired, Expired, false},
		{Rejected, ErrRejected, Failed, Failed, Failed, false},
		{Unknown, nil, Created, Queued, Queued, true},
		{Superseded, ErrSuperseded, Failed, Failed, Failed, false},
		{ScriptError, ErrScript, Failed, Failed, Failed, false},
		{ScriptRejected, ErrScript, Failed, Failed, Failed, false},
		{PayloadTooLarge, ErrPayload, Failed, Failed, Failed, false},
		{ScriptUnavailable, ErrUnavailable, Failed, Created, Queued, true},
		{SessionError, ErrUnavailable, Failed, Created, Queued, false},
	} {
		for _, row := range []struct {
			mode       Mode
			from, want State
		}{
			{Sync, Created, tc.sync}, {Async, Created, tc.initial}, {Async, Queued, tc.queued},
		} {
			t.Run(string(tc.result)+"/"+string(row.mode)+"/"+string(row.from), func(t *testing.T) {
				now := testClock().Now()
				m := Change{Command: sample(now, row.mode, row.from)}
				m.UnconfirmedAt, m.DispatchUntil = now, now.Add(lease)
				if tc.result == ExpiredAck {
					m.Deadline = now
				}
				o := Outcome{Result: tc.result, ScriptCode: 6801, Detail: "topic_not_allowed"}
				problem := o.failure(&m.Command)
				if row.want == Failed {
					require.ErrorIs(t, problem, tc.problem)
				} else {
					require.Nil(t, problem)
				}
				enqueue := row.want == Queued && row.from == Created
				job := dispatch{command: m.Command, trigger: RequestTrigger, newMarker: true}
				retry, applied := m.complete(now, job, o, problem, enqueue)
				require.True(t, applied)
				require.Equal(t, row.want, m.State)
				require.True(t, m.DispatchUntil.IsZero())
				require.Equal(t, tc.result != Unknown, m.UnconfirmedAt.IsZero())
				if tc.retry && row.want == Queued {
					require.Equal(t, TimerRetry, retry.Kind)
					require.Equal(t, int64(1), retry.Version)
				} else {
					require.Empty(t, retry.Kind)
				}
			})
		}
	}
}

// 先提交的终态不变。设备可能已经执行，首次应答不论指令因何终结都补记，供调用方核实。
func TestLateAnswer(t *testing.T) {
	now := testClock().Now()
	for _, tc := range []struct {
		name string
		mode Mode
		end  func(*Change)
	}{
		{"timeout", Sync, func(m *Change) { m.Expire(Sync, m.Deadline) }},
		{"expired", Async, func(m *Change) { m.Expire(Async, m.Deadline) }},
		{"canceled", Async, func(m *Change) { require.NoError(t, m.Cancel(now)) }},
		{"unknown", Async, func(m *Change) { m.finish(Failed, ErrUnknown.Reason(), now) }},
		{"evicted", Async, func(m *Change) { m.Evict(now) }},
		{"superseded", Async, func(m *Change) { m.finish(Failed, ErrSuperseded.Reason(), now) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Change{Command: sample(now, tc.mode, Queued)}
			m.UnconfirmedAt = now
			tc.end(&m)
			ended := m.Command
			for _, code := range []int32{200, 500} {
				m.Answer(Reply{At: now, Code: code}, now.Add(2*time.Hour))
			}
			require.Equal(t, int32(200), m.ReplyCode)
			require.False(t, m.DeliveryUnconfirmed())
			require.Equal(t, ended.State, m.State)
			require.Equal(t, ended.ErrorReason, m.ErrorReason)
			require.Equal(t, ended.FinishedAt, m.FinishedAt)
			require.Equal(t, ended.TerminalRevision, m.TerminalRevision)
			require.Equal(t, ended.Revision+1, m.Revision)
			require.Len(t, m.Events, 2)
		})
	}
}

// 设备能上报任意指令 ID。规则动作从未写出时，这样的应答不能作为执行证据。
func TestUnwrittenRuleAnswer(t *testing.T) {
	now := testClock().Now()
	for _, end := range []func(*Change){
		func(*Change) {},
		func(m *Change) { m.Expire(Async, m.Deadline) },
	} {
		m := Change{Command: sample(now, Async, Queued)}
		m.Rule = &RuleAction{State: RuleReady}
		end(&m)
		want := m.Command
		m.Dirty = false
		for _, reply := range []*Reply{{At: now, Code: 200}, nil} {
			queued, signal := m.feedback(Feedback{At: now, Reply: reply}, now)
			require.False(t, queued || signal || m.Dirty)
			require.Equal(t, want, m.Command)
		}
	}
}

func TestBackoff(t *testing.T) {
	now := testClock().Now()
	m := Change{Command: sample(now, Async, Queued)}
	for i, want := range []time.Duration{5, 10, 20, 40, 60, 60, 5} {
		trigger := RetryTrigger
		if i == 6 {
			trigger = ResendTrigger
		}
		job := dispatch{command: m.Command, trigger: trigger}
		in, ok := m.complete(now, job, Outcome{Result: Transient, Attempted: true}, nil, false)
		require.True(t, ok)
		require.Equal(t, now.Add(want*time.Second), in.FireAt)
		require.Equal(t, int64(i+1), in.Version)
		require.Equal(t, m.Attempts, in.Version)
	}
}

func TestRecord(t *testing.T) {
	for _, valid := range []string{`{"a":1}`, `"abc\u0000"`, "1.234", "true", "null", "[-1,2]", strings.Repeat("[", 64) + strings.Repeat("]", 64)} {
		require.Equal(t, valid, RecordJSON([]byte(valid)))
	}
	for _, invalid := range []string{"1e999", "null null", `{"a":1,"a":2}`, `"\ud800"`, "\xff", "\x00", "", strings.Repeat("[", 65) + strings.Repeat("]", 65)} {
		require.Contains(t, RecordJSON([]byte(invalid)), `"encoding":"base64"`)
	}
	for _, n := range []int{12000, 16001, MaxPayload} {
		value := RecordJSON([]byte(strings.Repeat("x", n)))
		require.Contains(t, value, `"truncated":true`)
		require.Contains(t, value, `"size":`+strconv.Itoa(n))
		require.Contains(t, value, `"sha256"`)
	}
	for _, code := range []int32{math.MinInt32, -1, 0, 200, math.MaxInt32} {
		got, msg := normalizeReply(code, "\x00"+strings.Repeat("汉", 90))
		if code < 0 {
			require.Equal(t, int32(400), got)
			require.Contains(t, msg, "code="+strconv.Itoa(int(code)))
		} else {
			require.Equal(t, code, got)
		}
		require.True(t, utf8.ValidString(msg))
		require.NotContains(t, msg, "\x00")
		require.LessOrEqual(t, len(msg), 256)
	}
}

func FuzzParseMessageID(f *testing.F) {
	for _, seed := range []string{"", "17", "000123", "4294967295", "4294967296", "-1", "+4", idgen.NewString(), uuid.Nil.String(), "{}"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		id, n := ParseMessageID(s)
		if id != uuid.Nil {
			require.Zero(t, n)
			require.Equal(t, uuid.Version(7), id.Version())
			return
		}
		if n > 0 {
			value, err := strconv.ParseUint(s, 10, 32)
			require.NoError(t, err)
			require.Equal(t, uint64(n), value)
		}
	})
}

func FuzzReply(f *testing.F) {
	f.Add(int32(-500), "\x00中文")
	f.Add(int32(0), "\xff")
	f.Fuzz(func(t *testing.T, code int32, msg string) {
		got, text := normalizeReply(code, msg)
		require.NotContains(t, text, "\x00")
		require.True(t, utf8.ValidString(text))
		require.LessOrEqual(t, len(text), 256)
		require.GreaterOrEqual(t, got, int32(0))
	})
}

func TestDispatchExpiration(t *testing.T) {
	for _, tc := range []struct {
		name            string
		age, ttl, until time.Duration
		want            State
	}{
		{"transport limit", 0, time.Hour, 30 * time.Second, Expired},
		{"ttl", 0, time.Second, time.Second, Expired},
		{"dedup limit", dedup - time.Second, time.Hour, time.Second, Failed},
		{"ttl at dedup limit", dedup - time.Second, time.Second, time.Second, Expired},
		{"during encoding", dedup + time.Second, time.Hour, 0, Failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			now := f.clk.Now()
			f.pending = func(Command) Outcome { return Outcome{Result: ExpiredAck} }
			m := Change{Command: sample(now, Async, Queued)}
			m.UnconfirmedAt = now.Add(-tc.age)
			m.Deadline = now.Add(tc.ttl)
			m.DispatchUntil = now.Add(lease)
			job := dispatch{command: m.Command, trigger: RetryTrigger, session: f.session, newMarker: tc.age == 0}
			out := f.transmit(t.Context(), &job)
			require.Equal(t, ExpiredAck, out.Result)
			if tc.until == 0 {
				require.Empty(t, f.sent)
			} else {
				require.Equal(t, now.Add(tc.until), f.expiration)
			}
			enqueue, problem := f.decide(t.Context(), &job, out)
			_, ok := m.complete(now, job, out, problem, enqueue)
			require.True(t, ok)
			require.Equal(t, tc.want, m.State)
			if tc.want == Failed {
				require.Equal(t, ErrUnknown.Reason(), m.ErrorReason)
			}
		})
	}
}

func TestLateWritten(t *testing.T) {
	now := testClock().Now()
	for _, state := range []State{Succeeded, Failed, Delivered, Timeout} {
		t.Run(string(state), func(t *testing.T) {
			c := sample(now, Sync, Created)
			c.UnconfirmedAt, c.DispatchUntil = now, now.Add(lease)
			job := dispatch{command: c, trigger: RequestTrigger, newMarker: true}
			m := Change{Command: c}
			switch state {
			case Succeeded:
				m.Answer(Reply{At: now, Code: 200}, now)
			case Failed:
				m.Answer(Reply{At: now, Code: 400}, now)
			case Delivered:
				m.Receipt(now, now)
			case Timeout:
				m.Expire(Sync, c.Deadline)
			default:
				t.Fatalf("未定义初始状态 %s", state)
			}
			for range 2 {
				_, applied := m.complete(c.Deadline.Add(time.Second), job, Outcome{Result: Written, Attempted: true}, nil, false)
				require.False(t, applied)
			}
			require.Equal(t, state, m.State)
			require.Equal(t, int64(1), m.Attempts)
			require.Equal(t, int64(3), m.Revision)
			require.True(t, m.UnconfirmedAt.IsZero())
			require.Equal(t, c.Deadline.Add(time.Second), m.SentAt)
		})
	}
}
