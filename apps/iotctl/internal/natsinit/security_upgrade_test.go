package natsinit_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
)

const (
	securityName = "rule-security"
	dataFilter   = "dom.data.security.sampled"
)

func legacySecurity(t *testing.T, js jetstream.JetStream) jetstream.Consumer {
	t.Helper()
	ctx := t.Context()
	c, err := js.Consumer(ctx, mq.StreamDomain, securityName)
	require.NoError(t, err)
	cfg := c.CachedInfo().Config
	cfg.Description = "P3"
	cfg.FilterSubjects = []string{"dom.device.security.sampled", "dom.pki.security.sampled", "dom.iam.security.sampled"}
	old, err := js.UpdateConsumer(ctx, mq.StreamDomain, cfg)
	require.NoError(t, err)
	return old
}

func TestP4SecurityUpgrade(t *testing.T) {
	t.Parallel()
	js := newJetStream(t)
	p := activationPlan(t)
	p.Replicas = 1
	_, err := natsinit.Init(t.Context(), js, p.Replicas, p)
	require.NoError(t, err)
	testSecurityUpgrade(t, js, p)
}

func TestSecurityAndTelemetryExpansion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := telemetryPlan(t)
	old := p
	old.Telemetry.Enabled = false
	_, err := natsinit.Init(ctx, js, 1, old)
	require.NoError(t, err)
	before := legacySecurity(t, js).CachedInfo()

	_, err = natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	current, err := js.Consumer(ctx, mq.StreamDomain, securityName)
	require.NoError(t, err)
	after := current.CachedInfo()
	require.Equal(t, before.Created, after.Created)
	require.ElementsMatch(t, append(slices.Clone(before.Config.FilterSubjects), dataFilter), after.Config.FilterSubjects)
	for _, reader := range telemetry.RequiredReaders() {
		_, err = js.Consumer(ctx, mq.StreamTelemetryRetry, telemetry.RetryDurable(reader))
		require.NoError(t, err, reader)
	}
	_, err = natsinit.Status(ctx, js, p)
	require.NoError(t, err)
}

func testSecurityUpgrade(t *testing.T, js jetstream.JetStream, p natsinit.Plan) {
	t.Helper()
	ctx := t.Context()
	c := legacySecurity(t, js)
	legacy := c.CachedInfo().Config
	next := func(subject string) jetstream.Msg {
		t.Helper()
		msg, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
		require.NoError(t, err)
		require.Equal(t, subject, msg.Subject())
		return msg
	}
	for _, subject := range legacy.FilterSubjects[:2] {
		_, err := js.Publish(ctx, subject, []byte(subject))
		require.NoError(t, err)
	}
	require.NoError(t, next(legacy.FilterSubjects[0]).DoubleAck(ctx))
	unacked := next(legacy.FilterSubjects[1])
	before, err := c.Info(ctx)
	require.NoError(t, err)
	require.Positive(t, before.AckFloor.Stream)
	require.Equal(t, 1, before.NumAckPending)
	_, err = natsinit.Status(ctx, js, p)
	require.NoError(t, err)
	info, err := c.Info(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, legacy.FilterSubjects, info.Config.FilterSubjects)
	for range 2 {
		_, err = natsinit.Init(ctx, js, p.Replicas, p)
		require.NoError(t, err)
		_, err = natsinit.Status(ctx, js, p)
		require.NoError(t, err)
		info, err = c.Info(ctx)
		require.NoError(t, err)
		require.Equal(t, before.Created, info.Created)
		require.Equal(t, before.AckFloor, info.AckFloor)
		require.Equal(t, before.NumAckPending, info.NumAckPending)
		require.Equal(t, legacy.Description, info.Config.Description)
		require.ElementsMatch(t, append(slices.Clone(legacy.FilterSubjects), dataFilter), info.Config.FilterSubjects)
	}
	require.NoError(t, unacked.Nak())
	retry := next(unacked.Subject())
	meta, err := retry.Metadata()
	require.NoError(t, err)
	require.Equal(t, before.Delivered.Stream, meta.Sequence.Stream)
	require.Equal(t, uint64(2), meta.NumDelivered)
	require.NoError(t, retry.DoubleAck(ctx))
	_, err = js.Publish(ctx, dataFilter, []byte("data"))
	require.NoError(t, err)
	require.NoError(t, next(dataFilter).DoubleAck(ctx))
	// 混跑期间旧副本可恢复三项，status 只读，新版初始化可再次扩展。
	c = legacySecurity(t, js)
	_, err = natsinit.Status(ctx, js, p)
	require.NoError(t, err)
	info, err = c.Info(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, legacy.FilterSubjects, info.Config.FilterSubjects)
	_, err = natsinit.Init(ctx, js, p.Replicas, p)
	require.NoError(t, err)
	info, err = c.Info(ctx)
	require.NoError(t, err)
	require.Contains(t, info.Config.FilterSubjects, dataFilter)
}

func TestP4SecurityRejectsDrift(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := activationPlan(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	c, err := js.Consumer(ctx, mq.StreamDomain, securityName)
	require.NoError(t, err)
	cfg := c.CachedInfo().Config
	require.ElementsMatch(t, []string{
		"dom.iam.security.sampled", "dom.device.security.sampled", "dom.pki.security.sampled", dataFilter,
	}, cfg.FilterSubjects)
	resize := p
	resize.DomainMaxBytes++
	for _, filters := range [][]string{
		{"dom.iam.security.sampled", "dom.device.security.sampled", dataFilter},
		{"dom.*.security.sampled"},
		append(slices.Clone(cfg.FilterSubjects), "dom.extra.security.sampled"),
	} {
		cfg.FilterSubjects = filters
		_, err = js.UpdateConsumer(ctx, mq.StreamDomain, cfg)
		require.NoError(t, err)
		_, err = natsinit.Init(ctx, js, 1, resize)
		require.ErrorContains(t, err, securityName)
		_, err = natsinit.Status(ctx, js, p)
		require.ErrorContains(t, err, securityName)
		info, err := c.Info(ctx)
		require.NoError(t, err)
		require.ElementsMatch(t, filters, info.Config.FilterSubjects)
	}
	stream, err := js.Stream(ctx, mq.StreamDomain)
	require.NoError(t, err)
	require.Equal(t, p.DomainMaxBytes, stream.CachedInfo().Config.MaxBytes)
}

// 在预检读到原配置之后、执行更新之前改变服务端状态。
type securityChange struct {
	jetstream.JetStream
	afterRead func()
}

func (js *securityChange) Consumer(ctx context.Context, stream, name string) (jetstream.Consumer, error) {
	c, err := js.JetStream.Consumer(ctx, stream, name)
	if err == nil && name == securityName && js.afterRead != nil {
		js.afterRead()
		js.afterRead = nil
	}
	return c, err
}

func TestP4SecurityRechecksConsumer(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"drift", "missing", "replaced"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			js := newJetStream(t)
			p := activationPlan(t)
			_, err := natsinit.Init(ctx, js, 1, p)
			require.NoError(t, err)
			cfg := legacySecurity(t, js).CachedInfo().Config
			hook := &securityChange{JetStream: js, afterRead: func() {
				if change == "drift" {
					cfg.FilterSubjects = cfg.FilterSubjects[:2]
					_, e := js.UpdateConsumer(ctx, mq.StreamDomain, cfg)
					require.NoError(t, e)
					return
				}
				require.NoError(t, js.DeleteConsumer(ctx, mq.StreamDomain, securityName))
				if change == "replaced" {
					_, e := js.CreateConsumer(ctx, mq.StreamDomain, cfg)
					require.NoError(t, e)
				}
			}}
			_, err = natsinit.Init(ctx, hook, 1, p)
			require.ErrorContains(t, err, securityName)
			require.Nil(t, hook.afterRead)
			c, err := js.Consumer(ctx, mq.StreamDomain, securityName)
			if change == "missing" {
				require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, cfg.FilterSubjects, c.CachedInfo().Config.FilterSubjects)
		})
	}
}

// 服务端已接受新过滤，但调用方在得到回执前超时。
type lostSecurityReply struct{ jetstream.JetStream }

func (js lostSecurityReply) UpdateConsumer(
	ctx context.Context, stream string, cfg jetstream.ConsumerConfig,
) (jetstream.Consumer, error) {
	_, err := js.JetStream.UpdateConsumer(ctx, stream, cfg)
	if err != nil {
		return nil, err
	}
	return nil, context.DeadlineExceeded
}

func TestP4SecurityUpdateUnknown(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := activationPlan(t)
	js := newJetStream(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	c := legacySecurity(t, js)
	before := c.CachedInfo().Created
	_, err = natsinit.Init(ctx, lostSecurityReply{js}, 1, p)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	// 再次初始化只读回已升级配置，若重复更新仍会超时。
	_, err = natsinit.Init(ctx, lostSecurityReply{js}, 1, p)
	require.NoError(t, err)
	info, err := c.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, before, info.Created)
	require.Contains(t, info.Config.FilterSubjects, dataFilter)
}
