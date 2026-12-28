//go:build integration

package dlq

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

// 使用真实的消费端隔离逻辑，原始投递和第一轮重放各失败一次，第二轮确认。
// 仅读取 DLQ、按同一原路由发送，核实真实 JetStream 序号和再次隔离后的上行身份。
func TestIntegrationReplayProof(t *testing.T) {
	f := newReplayFixture()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.StartNATS(t)}
	cfg.Partitions = f.s.rules.Partitions
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	o := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(t.Context(), conn.JetStream(), mq.DLQStream(o),
		mq.UplinkStream(f.partition(), o), mq.TimerStream(o), mq.ScriptRetryStream(o)))
	s := NewStream(conn, mq.NewPublisher(conn, mq.PublisherOptions{Service: "data"}), f.s.rules)
	for _, tc := range []struct {
		consumer dlq.Consumer
		letter   func() *mq.DLQMessage
	}{
		{"processor.processor-uplink", func() *mq.DLQMessage { return f.uplink(t, false, false) }},
		{"processor.processor-script-fast", func() *mq.DLQMessage { return f.uplink(t, true, true) }},
		{"data.data-timer", func() *mq.DLQMessage { return f.timer(t, "data", "cron", nil) }},
	} {
		t.Run(string(tc.consumer), func(t *testing.T) {
			f.mid = idgen.New()
			raw := tc.letter()
			service, durable := tc.consumer.Parts()
			origin := raw.Header.Get(mq.HeaderDLQStream)
			original := replayInput(raw)
			deliveries := isolateTwice(t, conn, mq.ConsumerSpec{
				Service: service, Durable: durable, Streams: []string{origin},
				FilterSubjects: []string{original.Subject}, BatchSize: 1,
			})
			ack, err := conn.JetStream().PublishMsg(t.Context(), original)
			require.NoError(t, err)
			require.Equal(t, origin, ack.Stream)
			for i := range int32(2) {
				m := nextLetter(t, s, tc.consumer)
				require.Equal(t, i, m.ReplayCount)
				require.True(t, m.Replayable)
				require.Equal(t, raw.Data, m.Body)
				if i == 0 {
					require.Equal(t, origin+"/"+strconv.FormatUint(ack.Sequence, 10), m.Origin)
				}
				duplicate, err := s.Publish(t.Context(), m, i+1)
				require.NoError(t, err)
				require.False(t, duplicate)
				require.NoError(t, s.Delete(t.Context(), m.Sequence))
				_, err = s.Get(t.Context(), m.Sequence)
				require.ErrorIs(t, err, biz.ErrDLQMessageNotFound)
			}
			select {
			case d := <-deliveries:
				require.Equal(t, 2, d.Replay())
				require.Equal(t, raw.Data, d.Data)
				require.Equal(t, original.Subject, d.Subject)
				require.Equal(t, f.mid.String()+"-r2", d.Header.Get(mq.HeaderMsgID))
				require.Empty(t, d.Header.Get(mq.HeaderDLQSubject))
				checkOriginal(t, raw, &d, ack.Sequence, f)
			case <-time.After(10 * time.Second):
				t.Fatal("第二轮重放未送达")
			}
		})
	}
}

func replayInput(raw *mq.DLQMessage) *nats.Msg {
	h := maps.Clone(raw.Header)
	for name := range h {
		if strings.HasPrefix(name, "Iot-Dlq-") || strings.HasPrefix(name, "Nats-") {
			delete(h, name)
		}
	}
	h.Set(mq.HeaderMsgID, raw.ID())
	return &nats.Msg{Subject: raw.Header.Get(mq.HeaderDLQSubject), Header: h, Data: raw.Data}
}

func isolateTwice(t *testing.T, conn *mq.Conn, spec mq.ConsumerSpec) <-chan mq.Message {
	t.Helper()
	received := make(chan mq.Message, 1)
	spec.Handler = func(ctx context.Context, d *mq.Delivery) error {
		if d.Replay() < 2 {
			return mq.Permanent(errors.New("校验原始位置"))
		}
		select {
		case received <- d.Message:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c, err := mq.NewConsumer(conn, spec)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return c.Run(ctx) })
	t.Cleanup(func() { cancel(); require.NoError(t, g.Wait()) })
	select {
	case <-c.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("死信测试消费者没有就绪")
	}
	return received
}

func nextLetter(t *testing.T, s dlq.Stream, c dlq.Consumer) *dlq.Message {
	t.Helper()
	require.Eventually(t, func() bool {
		stats, err := s.Stats(t.Context(), c)
		return err == nil && stats.Counts[c] == 1
	}, 10*time.Second, 20*time.Millisecond)
	m, err := s.Next(t.Context(), c, 1)
	require.NoError(t, err)
	single, err := s.Get(t.Context(), m.Sequence)
	require.NoError(t, err)
	require.Equal(t, m, single)
	return m
}

func checkOriginal(t *testing.T, raw *mq.DLQMessage, m *mq.Message, seq uint64, f *replayFixture) {
	t.Helper()
	switch raw.Header.Get(mq.HeaderDLQStream) {
	case mq.StreamTimers:
		require.False(t, ingest.HasSourceHeaders(m.Header))
	case mq.StreamScriptRetry:
		ref, err := ingest.ParseRetrySource(m.Header)
		require.NoError(t, err)
		want, err := ingest.ParseRetrySource(raw.Header)
		require.NoError(t, err)
		require.Equal(t, want, ref)
	default:
		ref, err := ingest.ParseReplaySource(m.Header)
		require.NoError(t, err)
		require.Equal(t, ingest.RetrySource{Epoch: f.epoch.String(), Partition: f.partition(), Sequence: int64(seq)}, ref)
	}
}
