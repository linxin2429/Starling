package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

func TestWriterDelay(t *testing.T) {
	t.Parallel()
	store := dbtest.New()
	tx := fakeGorm(t, store)
	w := NewWriter(WriterOptions{Service: "device", Clock: clock.NewFake(now)})
	delay := now.Add(time.Minute)
	require.NoError(t, w.AddAt(t.Context(), tx, deletedEvent(), delay))
	calls := store.Calls()
	require.Len(t, calls, 1)
	require.Contains(t, calls[0].SQL, "next_attempt_at")
	require.Equal(t, now, calls[0].Args[6])
	require.Equal(t, delay, calls[0].Args[7])
}

func TestRuleArchiveOptions(t *testing.T) {
	t.Parallel()
	ok := func(_ context.Context, _ *gorm.DB, _ ArchiveItem) error { return nil }
	for _, tc := range []struct {
		svc   string
		cfg   RelayConfig
		guard ArchiveGuard
	}{
		{"device", RelayConfig{}, ok},
		{"rule", RelayConfig{}, nil},
		{"rule", RelayConfig{PrioritySubjects: []string{"task.a.b"}}, ok},
		{"rule", RelayConfig{Retention: time.Hour}, ok},
		{"rule", RelayConfig{PollInterval: -time.Second}, ok},
	} {
		_, err := NewRelay(placeholderDB, &fakePublisher{}, &fakeElector{}, tc.svc, RelayConfig{}, WithRuleArchive(tc.cfg, tc.guard))
		require.Error(t, err)
	}
	_, err := NewRelay(placeholderDB, &fakePublisher{}, &fakeElector{}, "rule", RelayConfig{})
	require.ErrorContains(t, err, "清理核验")
	r, err := NewRelay(placeholderDB, &fakePublisher{}, &fakeElector{}, "rule", RelayConfig{}, WithRuleArchive(RelayConfig{}, ok))
	require.NoError(t, err)
	require.Equal(t, ordinaryMessages, r.store.(pgStore).class)
	require.Negative(t, r.archive.config.InboxRetention)
	require.Empty(t, allMessages.predicate())
	require.NotContains(t, executionRecords.predicate(), "NOT LIKE")
	require.Contains(t, ordinaryMessages.predicate(), "NOT LIKE")
	require.Panics(t, func() { queueClass(10).predicate() })
	_, err = pgStore{class: executionRecords}.purgeOutbox(t.Context(), now, 1)
	require.Error(t, err)
	_, err = pgStore{guard: ok}.purgeTenant(t.Context(), uuid.Nil, nil, now)
	require.Error(t, err)
}

type replies []mq.PublishResult

func (rs replies) PublishMsgs(_ context.Context, _ []*nats.Msg) []mq.PublishResult { return rs }

func archiveRecord() record {
	id := idgen.New()
	return record{
		id: id, tenantID: tenant, subject: mq.RuleExecSubject(tenant), payload: []byte("data"),
		header: nats.Header{mq.HeaderType: {mq.CETypeRuleExecutionRecorded}, mq.HeaderID: {id.String()}, mq.HeaderTenant: {tenant.String()}},
	}
}

func TestRelayRequiresCorrectAck(t *testing.T) {
	t.Parallel()
	success := mq.PublishResult{Ack: mq.PubAck{Stream: mq.StreamRuleExec, Sequence: 5}}
	for _, tc := range []struct {
		name    string
		results replies
		ok      bool
	}{
		{"确认", replies{success}, true},
		{"重复确认", replies{{Ack: mq.PubAck{Stream: mq.StreamRuleExec, Sequence: 5, Duplicate: true}}}, true},
		{"无确认", nil, false},
		{"过多确认", replies{success, success}, false},
		{"错流", replies{{Ack: mq.PubAck{Stream: mq.StreamNotify, Sequence: 1}}}, false},
		{"空位置", replies{{Ack: mq.PubAck{Stream: mq.StreamRuleExec}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := newTestRelay(t, newMemStore(), tc.results, &fakeElector{}, RelayConfig{})
			rec := archiveRecord()
			out := r.publish(t.Context(), []record{rec})
			require.Equal(t, mq.StreamRuleExec, rec.header.Get(jetstream.ExpectedStreamHeader))
			require.Equal(t, tc.ok, out[0].err == nil)
			require.False(t, out[0].dead)
			require.Equal(t, tc.ok, out[0].retryAt.IsZero())
		})
	}
	notice := archiveRecord()
	notice.subject = mq.NotifySubject(tenant, "request")
	notice.header[mq.HeaderType] = []string{mq.CETypeNotificationRequested}
	stream, err := notice.expectedStream()
	require.NoError(t, err)
	require.Equal(t, mq.StreamNotify, stream)
	spoofed := archiveRecord()
	spoofed.tenantID = idgen.New()
	notice.header[mq.HeaderTenant] = []string{tenant.String(), tenant.String()}
	pub := &fakePublisher{}
	r, _ := newTestRelay(t, newMemStore(), pub, &fakeElector{}, RelayConfig{})
	for _, o := range r.publish(t.Context(), []record{spoofed, notice}) {
		require.ErrorIs(t, o.err, errBadRecord)
		require.True(t, o.dead)
	}
	require.Zero(t, pub.count())
}
