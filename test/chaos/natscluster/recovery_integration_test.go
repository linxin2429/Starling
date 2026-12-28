//go:build integration

package natscluster_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

// 在独立三节点集群中建立全部登记的元数据。补证身份不能同时担任采样、处理或维护身份。
func TestIngestRecoveryPermissions(t *testing.T) {
	c := natscluster.Start(t)
	ctx := t.Context()
	nc, denied := account(t, c, "ingest-recovery")
	reader, err := jetstream.New(nc)
	require.NoError(t, err)
	_, err = reader.AccountInfo(ctx)
	require.NoError(t, err)
	opts := mq.StreamOptions{Replicas: 3, MaxBytes: 1 << 20}
	for p := range mq.DefaultPartitions {
		checkRecoveryInfo(t, c.JS, reader, mq.UplinkStream(p, opts), "processor-uplink")
		checkRecoveryInfo(t, c.JS, reader, mq.EventsStream(p, opts), "data-writer-tdengine", "data-writer-latest")
		checkRecoveryInfo(t, c.JS, reader, mq.ProcPlanStream(c.SourceEpoch, p, opts))
	}
	checkRecoveryInfo(t, c.JS, reader, mq.ScriptRetryStream(opts), "processor-script-p0", "processor-script-p1")
	checkRecoveryInfo(t, c.JS, reader, mq.IngestReceiptsStream(opts), "data-ingest-receipt")
	checkRecoveryInfo(t, c.JS, reader, mq.ProcGuardStream(c.SourceEpoch, opts))
	epoch := idgen.Compact(c.SourceEpoch)
	control := "ingest.control." + epoch + ".7."
	ack, err := c.JS.Publish(ctx, control+"guard", []byte("fixture"))
	require.NoError(t, err)
	stream, err := reader.Stream(ctx, mq.StreamProcGuard)
	require.NoError(t, err)
	msg, err := stream.GetMsg(ctx, ack.Sequence)
	require.NoError(t, err)
	require.Equal(t, []byte("fixture"), msg.Data)
	for _, subject := range []string{
		"$JS.API.STREAM.INFO.UPLINK_8", "$JS.API.STREAM.INFO.RULE_EXEC",
		"$JS.API.CONSUMER.INFO.SCRIPT_RETRY.processor-script-r0", "$JS.API.CONSUMER.INFO.EVENTS_0.rule-eval",
		"$JS.API.CONSUMER.MSG.NEXT.UPLINK_0.processor-uplink", "$JS.API.CONSUMER.CREATE.UPLINK_0.extra",
		"$JS.API.STREAM.MSG.GET.UPLINK_0", "$JS.API.STREAM.MSG.GET.PROC_PLAN_7", "$JS.API.STREAM.MSG.GET.EVENTS_0",
		"$JS.API.STREAM.MSG.GET.INGEST_RECEIPTS", "$JS.API.STREAM.MSG.GET.SCRIPT_RETRY",
		"$JS.API.STREAM.MSG.DELETE.PROC_GUARD", "$JS.API.STREAM.PURGE.PROC_PLAN_7", "$JS.API.STREAM.PURGE.PROC_GUARD",
		control + "guard", control + "verify.0", "ingest.plan." + epoch + ".7.block.0.1.ingress.head",
		"ingest.receipt.7", "ingest.receipt.script", "iot.up.7", "iot.scriptretry.p0",
	} {
		require.NoError(t, nc.Publish(subject, []byte("{}")))
		requireRecoveryDenied(t, nc, denied, subject)
	}
	for _, subject := range []string{"ingest.>", "iot.up.7", "dom.iam.permission.changed"} {
		_, err := nc.SubscribeSync(subject)
		require.NoError(t, err)
		requireRecoveryDenied(t, nc, denied, subject)
	}
}

func checkRecoveryInfo(t *testing.T, admin, reader jetstream.JetStream, cfg jetstream.StreamConfig, consumers ...string) {
	t.Helper()
	ctx := t.Context()
	source, err := admin.CreateStream(ctx, cfg)
	require.NoError(t, err)
	stream, err := reader.Stream(ctx, cfg.Name)
	require.NoError(t, err, cfg.Name)
	require.Equal(t, cfg.Name, stream.CachedInfo().Config.Name)
	for _, durable := range consumers {
		cc := jetstream.ConsumerConfig{Durable: durable, AckPolicy: jetstream.AckExplicitPolicy}
		if cfg.Name == mq.StreamScriptRetry {
			pool := durable[len("processor-script-"):]
			cc.FilterSubjects = []string{mq.ScriptRetrySubject(pool, false), mq.ScriptRetrySubject(pool, true)}
		}
		_, err = source.CreateConsumer(ctx, cc)
		require.NoError(t, err)
		consumer, err := stream.Consumer(ctx, durable)
		require.NoError(t, err, durable)
		require.Equal(t, durable, consumer.CachedInfo().Config.Durable)
	}
}

func requireRecoveryDenied(t *testing.T, nc *nats.Conn, denied <-chan error, subject string) {
	t.Helper()
	require.NoError(t, nc.FlushTimeout(3*time.Second))
	select {
	case err := <-denied:
		require.ErrorIs(t, err, nats.ErrPermissionViolation)
		require.ErrorContains(t, err, subject)
	case <-time.After(3 * time.Second):
		t.Fatalf("离线身份未明确拒绝 %s", subject)
	}
}
