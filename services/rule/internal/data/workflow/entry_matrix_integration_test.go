//go:build integration

package workflow

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// tally 直接读取本租户的执行数和逻辑动作数，不依赖处理结果的自述。
func (x *rig) tally(t *testing.T, executions, actions int) {
	t.Helper()
	var got struct{ Executions, Actions int }
	require.NoError(t, x.db.transaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT (SELECT count(1) FROM rule_execution WHERE tenant_id=?) AS executions,
        (SELECT count(1) FROM rule_action WHERE tenant_id=?) AS actions`, x.tenant, x.tenant).Scan(&got).Error
	}))
	require.Equal(t, executions, got.Executions, "执行数")
	require.Equal(t, actions, got.Actions, "动作数")
}

// terminal 构造一条由用户下发、已有应答证据的指令终态事件。
func (x *rig) terminal(command string, revision int64, finished time.Time) wf.Input {
	in := x.point(0)
	in.Envelope.Source, in.Envelope.Fields = re.Command, nil
	in.Envelope.EventTime = finished
	in.Envelope.Method, in.Envelope.State = "speed", "TIMEOUT"
	in.Envelope.Revision, in.Envelope.TerminalRevision = revision, 7
	in.Envelope.DeliveryUnconfirmed = new(false)
	created := finished.Add(-time.Minute)
	in.Command = &wf.CommandFact{
		ID: command, Creator: "user", CreatedAt: created, SentAt: created.Add(time.Second),
		FinishedAt: finished, Attempts: 1,
	}
	return in
}

// TestEntryMatrix 让七种入口触发同一动作，各投一次有效输入和两次重复，只允许一个逻辑动作。
// 告警、cron 和周期聚合由 alarmFlow、cronFlow 和 aggregateFlow 以各自的权威来源核对同一约束。
func TestEntryMatrix(t *testing.T) {
	s, clk := integrationStore(t)
	for _, tt := range []struct {
		name    string
		trigger re.Trigger
		set     func(*rig, *wf.Input)
	}{
		{"property", re.Trigger{Kind: re.Property, Fields: []string{"temp"}, Primary: "temp"}, func(*rig, *wf.Input) {}},
		{"event", re.Trigger{Kind: re.Event, EventID: "door_open"}, func(_ *rig, in *wf.Input) {
			in.Envelope.Source, in.Envelope.EventID, in.Envelope.Fields = re.Event, "door_open", nil
		}},
		{"status", re.Trigger{Kind: re.Status}, func(_ *rig, in *wf.Input) {
			in.Envelope.Source, in.Envelope.Fields = re.Status, nil
			in.Envelope.State, in.Envelope.Epoch = "OFFLINE", 3
		}},
		{"raw", re.Trigger{Kind: re.Raw, Topic: "upload/ts"}, func(_ *rig, in *wf.Input) {
			in.Envelope.Source, in.Envelope.Topic, in.Envelope.Fields = re.Raw, "upload/ts", nil
			in.Raw = []byte{0, 255, 7}
			in.Digest = sha256.Sum256(in.Raw)
		}},
		{"command", re.Trigger{Kind: re.Command, Method: "speed", States: []string{"TIMEOUT"}}, func(x *rig, in *wf.Input) {
			*in = x.terminal(uid(), 7, x.db.now())
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			x := newRig(t, s, clk)
			x.device()
			d := definition(notify("notify"))
			d.Trigger = tt.trigger
			x.compile(t, d)
			ctx := t.Context()
			for _, history := range []bool{false, true} {
				in := x.point(12)
				tt.set(x, &in)
				in.Envelope.Simulated, in.Envelope.Backfill = !history, history
				out, err := x.engine.Process(ctx, in)
				require.NoError(t, err)
				require.Empty(t, out.Executions)
			}
			x.tally(t, 0, 0)
			in := x.point(12)
			tt.set(x, &in)
			out, err := x.engine.Process(ctx, in)
			require.NoError(t, err)
			require.Len(t, out.Executions, 1)
			for _, redelivered := range []bool{false, true} {
				in.Redelivered = redelivered
				out, err = x.engine.Process(ctx, in)
				require.NoError(t, err)
				require.True(t, out.Duplicate)
			}
			x.tally(t, 1, 1)
		})
	}
	for _, kind := range []re.Source{re.Manual, re.Webhook} {
		t.Run(string(kind), func(t *testing.T) {
			x := newRig(t, s, clk)
			d := definition(notify("notify"))
			d.Trigger = re.Trigger{Kind: kind}
			x.compile(t, d)
			r := x.request()
			if kind == re.Webhook {
				r.SourceEventID = uid()
				_, err := x.engine.Run(t.Context(), r)
				require.Error(t, err, "缺少应用身份")
				x.tally(t, 0, 0)
				r.AccessKeyRef, r.AppRevision = uid(), 1
			}
			first, err := x.engine.Run(t.Context(), r)
			require.NoError(t, err)
			for range 2 {
				again, err := x.engine.Run(t.Context(), r)
				require.NoError(t, err)
				require.Equal(t, first.ID, again.ID)
			}
			x.tally(t, 1, 1)
		})
	}
}

// cutoverCatalog 按查询时刻返回切换前后的版本，并保留每次选版时刻。
type cutoverCatalog struct {
	*testCatalog
	cut   time.Time
	newer wf.Binding
	asked []time.Time
}

func (c *cutoverCatalog) Select(_ context.Context, q wf.Selection) ([]wf.Binding, error) {
	c.asked = append(c.asked, q.At)
	if q.At.Before(c.cut) {
		return []wf.Binding{c.b}, nil
	}
	return []wf.Binding{c.newer}, nil
}

// TestCommandCutover 指令在切版前一秒超时，终态修订为 7。切版后补记 8 先到，原事件 7 再投两次。
// 只有原事件按完成时刻选中旧版并触发一次，新版不得触发。
func TestCommandCutover(t *testing.T) {
	s, clk := integrationStore(t)
	x := newRig(t, s, clk)
	x.device()
	d := definition(notify("notify"))
	d.Trigger = re.Trigger{Kind: re.Command, Method: "speed", States: []string{"TIMEOUT"}}
	x.compile(t, d)
	finished := x.db.now()
	cat := &cutoverCatalog{testCatalog: x.cat, cut: finished.Add(time.Second), newer: x.cat.b}
	cat.newer.VersionID, cat.newer.BindingRevision, cat.newer.ValidFrom = uid(), 2, cat.cut
	x.engine = wf.New(wf.Dependencies{
		Internal: func(string) bool { return true }, External: func(string) bool { return true },
		Store: s, Clock: clk, Catalog: cat,
	})
	clk.Advance(2 * time.Second)
	x.cat.now = x.db.now()
	ctx := t.Context()
	command := uid()

	out, err := x.engine.Process(ctx, x.terminal(command, 8, finished))
	require.NoError(t, err)
	require.Empty(t, out.Executions)
	x.tally(t, 0, 0)

	original := x.terminal(command, 7, finished)
	out, err = x.engine.Process(ctx, original)
	require.NoError(t, err)
	require.Len(t, out.Executions, 1)
	require.Equal(t, x.cat.b.VersionID, x.execution(t, out.Executions[0].ID).VersionID)
	original.Redelivered = true
	out, err = x.engine.Process(ctx, original)
	require.NoError(t, err)
	require.True(t, out.Duplicate)
	x.tally(t, 1, 1)
	require.NotEmpty(t, cat.asked)
	for _, at := range cat.asked {
		require.True(t, at.Equal(finished), "选版时刻必须取指令完成时刻")
	}

	for name, damage := range map[string]func(*wf.Input){
		"缺终态修订": func(in *wf.Input) { in.Envelope.TerminalRevision = 0 },
		"缺完成时间": func(in *wf.Input) { in.Command.FinishedAt = time.Time{} },
		"写出未说明": func(in *wf.Input) { in.Envelope.DeliveryUnconfirmed = nil },
		"写出未确认": func(in *wf.Input) { in.Envelope.DeliveryUnconfirmed = new(true) },
		"缺写出证据": func(in *wf.Input) { in.Command.SentAt = time.Time{} },
	} {
		in := x.terminal(uid(), 7, finished)
		damage(&in)
		out, err = x.engine.Process(ctx, in)
		require.NoError(t, err, name)
		require.Empty(t, out.Executions, name)
	}
	x.tally(t, 1, 1)
}
