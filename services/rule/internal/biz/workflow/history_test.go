package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

type historyStore struct {
	Store
	inputs    []Input
	done      map[string]bool
	fault     error
	readFault error
	reads     int
}

func (s *historyStore) CommittedHistory(_ context.Context, _ Input, _ []string) (map[string]bool, error) {
	s.reads++
	return s.done, s.readFault
}

func (s *historyStore) Commit(_ context.Context, b Batch, _ Catalog, _ Destinations) (CommitResult, error) {
	if len(s.inputs) == 1 && s.fault != nil {
		err := s.fault
		s.fault = nil
		return CommitResult{}, err
	}
	s.inputs = append(s.inputs, b.Input)
	s.done[b.Input.Envelope.MID] = true
	return CommitResult{}, nil
}

func historyCase(t *testing.T) (*harness, *historyStore, Input) {
	t.Helper()
	h := fresh(t)
	store := &historyStore{done: make(map[string]bool)}
	h.e.Store = store
	d := re.Definition{
		FormatVersion: 1, EntryID: "done", Nodes: []re.Node{{ID: "done", Version: 1, Stop: &re.Stop{}}},
		Trigger: re.Trigger{Kind: re.Property, Fields: []string{"temp"}, Historical: true},
	}
	p, ds := re.Compile(t.Context(), d, re.Schema{}, re.Capabilities{Historical: true})
	require.Empty(t, ds)
	params, ds := p.Bind(nil, nil)
	require.Empty(t, ds)
	h.b.Plan, h.b.Definition, h.b.Parameters, h.b.Diagnostic = p, d, params, true
	in := h.input(re.Property)
	in.Envelope.Backfill = true
	now := in.Envelope.ReceiveTime
	sample := func(seconds, value int64) re.Reading {
		return re.Reading{
			Value: re.Value{Type: re.Int, Int: value}, SampleTime: now.Add(-time.Duration(seconds) * time.Second),
			ModelVersion: 1, Complete: true, Proven: true,
		}
	}
	in.Envelope.Fields = map[string]re.Reading{"temp": sample(1, 3), "other.x": sample(2, 9)}
	in.ExtraSamples = []Sample{{"temp", sample(3, 1)}, {"temp", sample(2, 2)}}
	return h, store, in
}

func TestHistoryRecovery(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		h, s, in := historyCase(t)
		s.fault = context.DeadlineExceeded
		if conflict {
			s.fault = Conflict()
		}
		_, err := h.e.Process(t.Context(), in)
		if !conflict {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Len(t, s.inputs, 1)
			require.Equal(t, 1, s.reads)
			in.Redelivered = true
			_, err = h.e.Process(t.Context(), in)
		}
		require.NoError(t, err)
		require.True(t, h.last.HistoryOnly)
		require.Equal(t, []string{"other.x", "temp"}, h.last.Keys)
		require.Equal(t, in.Envelope.ReceiveTime, h.last.At)
		require.Equal(t, 2, s.reads, "首次投递与重试各批查一次")
		require.Len(t, s.inputs, 3)
		root, err := idgen.Parse(in.Envelope.MID)
		require.NoError(t, err)
		siblings := make(map[string]bool, MaxHistoryPoints)
		for i := range MaxHistoryPoints {
			siblings[idgen.Derive(root, uint32(i)).String()] = true
		}
		for i, item := range s.inputs {
			ev := item.Envelope
			require.Empty(t, item.ExtraSamples)
			require.False(t, siblings[ev.MID])
			require.Equal(t, idgen.Derive(root, 500+uint32(i)).String(), ev.MID)
			require.Equal(t, in.Envelope.MID, ev.RootMID)
			require.Equal(t, in.Envelope.ReceiveTime.Add(time.Duration(i-3)*time.Second), ev.EventTime)
			require.True(t, ev.Backfill)
			require.Equal(t, int64(i+1), ev.Fields["temp"].Value.Int)
			_, other := ev.Fields["other.x"]
			require.Equal(t, i == 1, other)
		}
		in.Redelivered = true
		replay, err := h.e.Process(t.Context(), in)
		require.NoError(t, err)
		require.True(t, replay.Duplicate)
		require.Len(t, s.inputs, 3)
	}
}

func TestHistoryNoMatch(t *testing.T) {
	h, s, in := historyCase(t)
	h.count, s.readFault, in.Redelivered = 0, context.Canceled, true
	_, err := h.e.Process(t.Context(), in)
	require.NoError(t, err)
	require.Zero(t, s.reads)
	require.Empty(t, s.inputs)
	h.count = 1
	_, err = h.e.Process(t.Context(), in)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, s.inputs)
}

func TestHistoryHeldDelivery(t *testing.T) {
	h, s, in := historyCase(t)
	s.fault = context.DeadlineExceeded
	_, err := h.e.Process(t.Context(), in)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Len(t, s.inputs, 1)
	// Hold 继续处理同一投递，JetStream 的投递计数没有增加。
	_, err = h.e.Process(t.Context(), in)
	require.NoError(t, err)
	require.Len(t, s.inputs, 3)
}

func TestHistoryAfterRevocation(t *testing.T) {
	h, s, in := historyCase(t)
	_, err := h.e.Process(t.Context(), in)
	require.NoError(t, err)
	in.Redelivered, h.selectErr = true, forbidden()
	replay, err := h.e.Process(t.Context(), in)
	require.NoError(t, err, "已提交的动作不依赖再次选版")
	require.True(t, replay.Duplicate)
	delete(s.done, s.inputs[1].Envelope.MID)
	_, err = h.e.Process(t.Context(), in)
	require.ErrorIs(t, err, h.selectErr, "未提交的组必须核实当前权限")
	require.Len(t, s.inputs, 3)
}

func TestHistoryGroupsByProtocolMillisecond(t *testing.T) {
	h, s, in := historyCase(t)
	other := in.Envelope.Fields["other.x"]
	other.SampleTime = other.SampleTime.Add(time.Nanosecond)
	in.Envelope.Fields["other.x"] = other
	_, err := h.e.Process(t.Context(), in)
	require.NoError(t, err)
	require.Len(t, s.inputs, 3)
	second := s.inputs[1].Envelope
	require.Equal(t, in.Envelope.ReceiveTime.Add(-2*time.Second), second.EventTime)
	require.Equal(t, other, second.Fields["other.x"])
}
