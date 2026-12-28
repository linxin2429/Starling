package workflow

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestArchiveWriterReadiness(t *testing.T) {
	active := jetstream.ConsumerInfo{
		Stream: mq.StreamRuleExec, Name: "data-rule-exec", NumWaiting: 1,
		Config: jetstream.ConsumerConfig{
			Durable: "data-rule-exec", FilterSubjects: []string{mq.RuleExecFilter()},
			AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 10,
		},
	}
	require.True(t, writerReady(&active))
	require.False(t, writerReady(nil))
	other := active
	other.NumWaiting, other.NumPending, other.NumAckPending = 2, 1, 8
	require.True(t, writerReady(&other), "原流有待取项，但扣除后仍有余量")
	other.NumAckPending++
	require.False(t, writerReady(&other), "原流待取项需要剩余全部确认位置")
	for name, breakIt := range map[string]func(*jetstream.ConsumerInfo){
		"paused":       func(i *jetstream.ConsumerInfo) { i.Paused = true },
		"ack":          func(i *jetstream.ConsumerInfo) { i.Config.AckPolicy = jetstream.AckNonePolicy },
		"orphan":       func(i *jetstream.ConsumerInfo) { i.NumWaiting = 0 },
		"delivery":     func(i *jetstream.ConsumerInfo) { i.NumPending = 1 },
		"full":         func(i *jetstream.ConsumerInfo) { i.NumAckPending = 10 },
		"partial":      func(i *jetstream.ConsumerInfo) { i.Config.FilterSubjects = []string{"rule.exec.t"} },
		"wrong stream": func(i *jetstream.ConsumerInfo) { i.Stream = mq.StreamNotify },
		"renamed":      func(i *jetstream.ConsumerInfo) { i.Name = "other" },
	} {
		t.Run(name, func(t *testing.T) { v := active; breakIt(&v); require.False(t, writerReady(&v)) })
	}
}

func TestArchiveUnknownStream(t *testing.T) {
	info := &jetstream.StreamInfo{Config: mq.RuleExecStream(mq.StreamOptions{}), Created: time.Unix(100, 0)}
	_, err := streamEpoch(nil)
	require.Error(t, err)
	actual, err := streamEpoch(info)
	require.NoError(t, err)
	p := wf.Replay{ArchiveRecord: wf.ArchiveRecord{StreamEpoch: actual, StreamSequence: 1, TenantID: testID()}}
	require.Error(t, verifyEpoch(info, p))
	info.State.LastSeq = 1
	require.NoError(t, verifyEpoch(info, p))
	p.ReplaySequence = 10
	require.Error(t, verifyEpoch(info, p))
	info.Config.Retention = jetstream.LimitsPolicy
	_, err = streamEpoch(info)
	require.Error(t, err)
	_, err = positionMissing(t.Context(), nil, p, -1)
	require.Error(t, err)
	_, err = (&Remote{}).Absent(t.Context(), p)
	require.Error(t, err)
}

func TestArchivePressureThreshold(t *testing.T) {
	for _, threshold := range []int64{85, 95} {
		require.NoError(t, archiveFull(0, 1, threshold))
		require.NoError(t, archiveFull(threshold, 101, threshold))
		require.Error(t, archiveFull(threshold, 100, threshold))
		require.Error(t, archiveFull(1, 1, threshold))
	}
}
