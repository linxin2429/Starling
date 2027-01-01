package workflow

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func TestParseFields(t *testing.T) {
	v, err := ParseFields("p", []byte(`[{"x":[1,2,3],"truth":true,"i":9223372036854775807,"s":"ok","v":-0.5}]`))
	require.NoError(t, err)
	require.Len(t, v, 7)
	require.Equal(t, int64(math.MaxInt64), v["p[0].i"].Value.Int)
	require.Equal(t, int64(3), v["p[0].x[2]"].Value.Int)
	require.True(t, v["p[0].truth"].Value.Bool)
	require.Equal(t, "ok", v["p[0].s"].Value.Text)
	require.InDelta(t, -0.5, v["p[0].v"].Value.Double, 0.0001)
	for _, raw := range []string{
		`{"a.b":1}`, `{"a[1]":1}`, `{"":1}`, `{"a":"b","a":1}`, `{"n":1e700}`, `{"x":null}`,
		`[[[[[[[[[1]]]]]]]]]`, `true0`, `false,true`, "[1" + strings.Repeat("0", 400) + "]",
		"[" + strings.Repeat("1,", MaxInputFields) + "2]",
	} {
		_, err = ParseFields("p", []byte(raw))
		require.Error(t, err)
	}
	_, err = ParseFields("", []byte("[1]"))
	require.Error(t, err)
	_, err = ParseFields("x.y", []byte("1"))
	require.Error(t, err)
	_, err = ParseFields("", []byte("0"))
	require.Error(t, err)
	for _, raw := range []string{"", `{"key":{}}`, `{"key":[1]}`, `{"":true}`, `{"a":1,"a":2}`, `null`} {
		_, err = ParseObject([]byte(raw))
		require.Error(t, err)
	}
}

// 物模型的 float、double 小于 1e21 时编码成不带小数点的整数，可以超出 int64。
func TestParseFieldsLargeDouble(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want re.Value
	}{
		{`9223372036854775807`, re.Value{Type: re.Int, Int: math.MaxInt64}},
		{`9223372036854775808`, re.Value{Type: re.Double, Double: 1 << 63}},
		{`-9223372036854775808`, re.Value{Type: re.Int, Int: math.MinInt64}},
		{`-9223372036854777856`, re.Value{Type: re.Double, Double: -9223372036854777856}},
		{`100000000000000000000`, re.Value{Type: re.Double, Double: 1e20}},
		{`1e21`, re.Value{Type: re.Double, Double: 1e21}},
	} {
		for _, doc := range []string{`{"x":` + tc.raw + `}`, `[` + tc.raw + `]`} {
			v, err := ParseFields("p", []byte(doc))
			require.NoError(t, err, doc)
			require.Contains(t, []re.Value{v["p.x"].Value, v["p[0]"].Value}, tc.want, doc)
		}
	}
	_, err := ParseObject([]byte(`{"x":9223372036854775808}`))
	require.Error(t, err, "API 和脚本输入不放宽")
}

func FuzzParseFields(f *testing.F) {
	for _, seed := range []string{`{"x":false,"v":3.2e-5}`, `{"p":[1,2,3]}`, `null`, `true\u0000`} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		fields, err := ParseFields("", data)
		if err == nil {
			require.LessOrEqual(t, len(fields), MaxInputFields)
			for k := range fields {
				require.NotEmpty(t, k)
				require.True(t, fields[k].Value.Valid())
			}
		}
		flat, err := ParseObject(data)
		if err == nil {
			require.LessOrEqual(t, len(flat), 256)
			for k := range flat {
				require.NotEmpty(t, k)
				require.True(t, flat[k].Value.Valid())
			}
		}
	})
}

func (h *harness) input(src re.Source) Input {
	now := h.clk.Now()
	return Input{Consumer: "rule-eval", ObjectType: "DEVICE", Envelope: re.Envelope{
		TenantID: h.b.TenantID, ProductID: id(), DeviceID: id(), MID: id(), Source: src, ReceiveTime: now,
		EventTime: now,
	}}
}

// 缺报规则只用主测点判断是否上报，不声明 Reads。线上消息不带单位，枚举也按整数传输，仍须刷新等待期限。
func TestMissingRenewsFromWireValue(t *testing.T) {
	for name, tc := range map[string]struct {
		field re.Field
		value re.Reading
		renew bool
	}{
		"带单位的数值": {re.Field{Type: re.Double, Unit: "℃"}, re.Reading{Value: re.Value{Type: re.Double, Double: 6.5}}, true},
		"枚举":     {re.Field{Type: re.Enum, Members: []int64{1, 2}}, re.Reading{Value: re.Value{Type: re.Int, Int: 2}}, true},
		"未定义的枚举": {re.Field{Type: re.Enum, Members: []int64{1, 2}}, re.Reading{Value: re.Value{Type: re.Int, Int: 3}}, false},
		"单位冲突": {
			re.Field{Type: re.Double, Unit: "℃"}, re.Reading{Value: re.Value{Type: re.Double, Double: 6.5}, Unit: "℉"}, false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := fresh(t)
			d := re.Definition{
				FormatVersion: 1, EntryID: "watch",
				Trigger: re.Trigger{Kind: re.Property, Fields: []string{"temp"}, Primary: "temp"},
				Nodes: []re.Node{
					{ID: "watch", Version: 1, Window: &re.Window{
						Kind: re.Missing, Width: 90 * time.Second, FirstGrace: 2 * time.Minute, Lateness: new(time.Duration(0)), OnEnter: "raise",
					}},
					{ID: "raise", Version: 1, Action: &re.Action{Kind: re.ManagedSignal, Signal: "RAISE"}},
				},
			}
			plan, ds := re.Compile(t.Context(), d, re.Schema{Fields: map[string]re.Field{"temp": tc.field}}, re.Capabilities{Managed: true})
			require.Empty(t, ds)
			h.b.Plan, h.b.Definition = plan, d
			in := h.input(re.Property)
			now := h.clk.Now()
			tc.value.SampleTime, tc.value.ModelVersion = now, 1
			tc.value.Complete, tc.value.Proven, tc.value.Eligible = true, true, true
			in.Envelope.Fields = map[string]re.Reading{"temp": tc.value}
			h.b.DeviceID, h.b.ProductID = in.Envelope.DeviceID, in.Envelope.ProductID
			st := project(in, h.b)
			st.Now = now
			require.True(t, plan.Match(st.Envelope))
			got, err := plan.Step(t.Context(), re.Frame{}, re.Snapshot{ValidFrom: now.Add(-time.Minute), Key: re.StateKey{
				TenantID: h.b.TenantID, BindingID: h.b.BindingID, ObjectType: "DEVICE", ObjectID: in.Envelope.DeviceID,
				Epoch: h.b.StateEpoch, NodeID: "watch",
			}}, st)
			require.NoError(t, err)
			require.Equal(t, tc.renew, got.Changed)
			if tc.renew {
				require.Equal(t, now.Add(90*time.Second), got.Next.Deadline)
			}
			require.Equal(t, tc.value, in.Envelope.Fields["temp"], "不得改写共享的原始输入")
		})
	}
}

func TestSelection(t *testing.T) {
	h := fresh(t)
	in := h.input(re.Property)
	_, ok, err := selection(in, h.clk.Now())
	require.NoError(t, err)
	require.False(t, ok)
	fields := map[string]re.Reading{
		"x": {ModelVersion: 3, SampleTime: in.Envelope.EventTime, Eligible: true},
		"b": {ModelVersion: 3, Reason: "TOO_OLD"},
	}
	in.Envelope.Fields = fields
	q, ok, err := selection(in, h.clk.Now())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []string{"b", "x"}, q.Keys)
	require.Equal(t, int64(3), q.ModelVersion)
	for _, reading := range []re.Reading{{ModelVersion: -1}, {Eligible: true}, {ModelVersion: 2}} {
		fields["b"] = reading
		_, _, err = selection(in, h.clk.Now())
		require.Error(t, err)
	}
	in.Wake = &Wake{}
	after := in.Envelope.ReceiveTime.Add(time.Hour)
	q, ok, err = selection(in, after)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, after, q.At)
}

func TestCommandTrigger(t *testing.T) {
	h := fresh(t)
	in := h.input(re.Command)
	now := h.clk.Now()
	require.Error(t, validateInput(in))
	ev := &in.Envelope
	ev.RootMID, ev.CausationMID, ev.Hop = id(), id(), 1
	ev.DeliveryUnconfirmed = new(false)
	ev.State, ev.Revision, ev.TerminalRevision = Succeeded, 3, 2
	in.Command = &CommandFact{
		ID: id(), Creator: "system:rule", ActionID: id(), CreatedAt: now,
		FinishedAt: now.Add(time.Second),
		SentAt:     now, Answered: true, Attempts: 1,
	}
	require.NoError(t, validateInput(in))
	_, ok, err := selection(in, now)
	require.NoError(t, err)
	require.False(t, ok)
	ev.Revision = 2
	q, ok, err := selection(in, now)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, in.Command.FinishedAt, q.At)
	for name, mutate := range map[string]func(*Input){
		"unconfirmed":        func(i *Input) { i.Envelope.DeliveryUnconfirmed = new(true) },
		"legacy":             func(i *Input) { i.Envelope.DeliveryUnconfirmed = nil },
		"stale":              func(i *Input) { i.Command.FinishedAt = now.Add(-time.Hour) },
		"sent_before_create": func(i *Input) { i.Command.SentAt = now.Add(-time.Hour) },
		"missing":            func(i *Input) { i.Command.FinishedAt = time.Time{} },
		"uncertain":          func(i *Input) { i.Command.ErrorReason = "COMMAND_DELIVERY_UNKNOWN" },
		"pending":            func(i *Input) { i.Envelope.State = Waiting },
		"write_not_proved":   func(i *Input) { i.Command.SentAt = time.Time{}; i.Command.Answered = false },
	} {
		t.Run(name, func(t *testing.T) {
			v := in
			v.Command = new(*in.Command)
			mutate(&v)
			trigger, e := commandTrigger(v)
			require.NoError(t, e)
			require.False(t, trigger)
		})
	}
	ev.Hop = 0
	_, err = commandTrigger(in)
	require.Error(t, err)
	ev.Hop = 1
	ev.CausationMID = ""
	require.Error(t, validateInput(in))
	ev.CausationMID = id()
	h.e.Internal = nil
	_, err = h.e.Process(t.Context(), in)
	require.NoError(t, err)
	require.Equal(t, 1, h.s.commits)
	require.False(t, h.s.last.TriggerCommand)
}

type latestStub struct {
	fields map[string][]string
	data   latestValues
}

func (l *latestStub) Read(_ context.Context, _ string, fields map[string][]string) (latestValues, error) {
	l.fields = fields
	return l.data, nil
}

func TestLatestScope(t *testing.T) {
	h := fresh(t)
	in := h.input(re.Property)
	device, product := id(), id()
	read := re.Read{Kind: re.Latest, Path: "temp", DeviceID: device, Field: re.Field{Type: re.Enum, Unit: "C"}}
	h.b.Definition.Reads = []re.Read{read}
	bs := []Binding{h.b, h.b}
	require.True(t, readsMutable(bs))
	_, err := h.e.readLatest(t.Context(), in, bs)
	require.Error(t, err)
	value := LatestObservation{ProductID: product, Reading: re.Reading{
		Value:        re.Value{Type: re.Int, Int: 1},
		ModelVersion: 3,
	}}
	l := &latestStub{data: latestValues{device: {"temp": value}}}
	h.e.Latest = l
	data, err := h.e.readLatest(t.Context(), in, bs)
	require.NoError(t, err)
	require.Equal(t, map[string][]string{device: {"temp"}}, l.fields)
	frame := freeze(h.b, data, h.clk.Now())
	require.Equal(t, "MODEL_MISMATCH", frame.Latest[device]["temp"].Reason)
	h.b.Members = []Member{{DeviceID: device, MembershipSegmentID: id(), ProductID: product, ModelVersion: 3}}
	frame = freeze(h.b, data, h.clk.Now())
	v := frame.Latest[device]["temp"]
	require.Equal(t, re.Enum, v.Value.Type)
	require.Equal(t, "C", v.Unit)
	require.Equal(t, re.Int, l.data[device]["temp"].Reading.Value.Type)
	for i := range 129 {
		read.Path = fmt.Sprintf("p%03d", i)
		bs[0].Definition.Reads = append(bs[0].Definition.Reads, read)
	}
	_, err = h.e.readLatest(t.Context(), in, bs)
	require.Error(t, err)
	in.Activate = true
	skipped, err := h.e.readLatest(t.Context(), in, bs)
	require.NoError(t, err)
	require.Empty(t, skipped)
}

func TestCommandOutcomeProof(t *testing.T) {
	at := fresh(t).clk.Now()
	for _, tc := range []struct {
		name, state, reason, want string
		attempts                  int32
		sent, answer, uncertain   bool
	}{
		{"write denied", Failed, "COMMAND_DELIVERY_REJECTED", Failed, 1, false, false, false},
		{"write evidence conflicts", Failed, "COMMAND_DELIVERY_REJECTED", Unknown, 1, true, false, false},
		{"missing reply", Failed, "", Unknown, 1, false, false, false},
		{"preflight", Failed, "COMMAND_QUEUE_FULL", Failed, 0, false, false, false},
		{"device rejected", Failed, "", Failed, 1, true, true, false},
		{"timed out", "TIMEOUT", "", Unknown, 1, true, false, false},
		{"legacy", Failed, "COMMAND_DELIVERY_REJECTED", Unknown, 1, false, false, true},
		{"expired after write", Expired, "", Unknown, 1, true, false, false},
		{"expired before write", Expired, "", Failed, 0, false, false, false},
		{"late reply", Succeeded, "", Succeeded, 1, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := CommandFact{
				CreatedAt: at, FinishedAt: at.Add(time.Second), ErrorReason: tc.reason,
				Answered: tc.answer, Attempts: tc.attempts,
			}
			if tc.sent {
				c.SentAt = at
			}
			ev := re.Envelope{State: tc.state, Revision: 2, TerminalRevision: 2}
			if !tc.uncertain {
				ev.DeliveryUnconfirmed = new(false)
			}
			require.Equal(t, tc.want, CommandOutcome(c, ev))
		})
	}
}

func TestBudgetIncludesEachHandoff(t *testing.T) {
	base, err := decisionSize(&Decision{})
	require.NoError(t, err)
	raw := make([]byte, 256<<10)
	a := Action{Dispatch: Dispatch{SourceKind: "RAW", Payload: raw}, Intent: re.Intent{Kind: re.Subscription}}
	command := Action{Intent: re.Intent{Kind: re.SetProperty, Inputs: map[string]re.Value{
		"speed": {Type: re.Int, Int: 42},
	}}}
	d := &Decision{Execution: &Execution{Actions: []Action{a, a, command}}}
	got, err := decisionSize(d)
	require.NoError(t, err)
	require.Equal(t, base+len(raw)*2+len(`{"speed":42}`), got)
}
