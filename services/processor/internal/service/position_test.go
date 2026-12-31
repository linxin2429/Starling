package service

import (
	"maps"
	"math"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func trustedMessage(t *testing.T) (decoder, *mq.Message, biz.Envelope, int) {
	t.Helper()
	d, err := newDecoder(8)
	require.NoError(t, err)
	d.sourceEpoch = idgen.NewString()
	e := rawUplink()
	e.Kind = eventv1.UplinkKind_UPLINK_KIND_PUBLISH
	e.Topic = "/sys/Product1/Meter1/thing/property/post"
	e.Reason = ""
	m := asMessage(t, e)
	m.Header.Set(mq.HeaderSource, mq.SourceOf("connector"))
	m.Header.Set(mq.HeaderSpecVersion, mq.SpecVersion)
	m.Header.Set(mq.HeaderContentType, mq.ContentTypeProto)
	m.Header.Set(mq.HeaderMsgID, e.Mid)
	m.Header.Set(mq.HeaderTime, e.ReceiveTime.AsTime().Format(mq.TimeLayout))
	env, err := d.uplink(m, "")
	require.NoError(t, err)
	return d, m, env, mq.Partition(env.DeviceID, 8)
}

func TestUplinkPosition(t *testing.T) {
	t.Parallel()
	d, m, e, p := trustedMessage(t)
	stream := mq.PartitionStreamName(mq.StreamUplink, p)
	pos, err := d.position(m, stream, 10, e, "")
	require.NoError(t, err)
	require.Equal(t, biz.SourcePosition{Epoch: d.sourceEpoch, Partition: p, Sequence: 10}, pos.SourcePosition)
	require.EqualValues(t, 10, pos.PhysicalSequence)
	require.False(t, pos.Replay)
	require.Empty(t, pos.Pool)
	for _, n := range []uint64{0, math.MaxUint64} {
		_, err = d.position(m, stream, n, e, "")
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	}
	for _, invalid := range []string{"", stream + "0", mq.PartitionStreamName(mq.StreamEvents, p), mq.StreamScriptRetry} {
		_, err = d.position(m, invalid, 10, e, "")
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	}
	for _, bad := range []func(nats.Header){
		func(h nats.Header) { h.Set(ingest.HeaderPlanPhase, "reply") },
		func(h nats.Header) { h.Set("iot-source-sequence", "2") },
		func(h nats.Header) { h.Set(mq.HeaderSource, mq.SourceOf("device")) },
		func(h nats.Header) { h.Set(mq.HeaderReplay, "1") },
		func(h nats.Header) { h.Set("iot-replay", "1") },
		func(h nats.Header) { h.Set(mq.HeaderTime, "2026-01-02T00:00:00Z") },
		func(h nats.Header) { h.Set("CE-tenant", e.TenantID.String()) },
		func(h nats.Header) { h.Add(mq.HeaderID, e.MID.String()) },
		func(h nats.Header) { h.Del(mq.HeaderContentType) },
	} {
		b := *m
		b.Header = maps.Clone(m.Header)
		bad(b.Header)
		_, err = d.position(&b, stream, 10, e, "")
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	}
}

func TestPositionReplay(t *testing.T) {
	t.Parallel()
	d, m, e, p := trustedMessage(t)
	stream := mq.PartitionStreamName(mq.StreamUplink, p)
	ref := ingest.RetrySource{Epoch: d.sourceEpoch, Partition: p, Sequence: 2}
	h, err := ref.ReplayHeader()
	require.NoError(t, err)
	maps.Copy(m.Header, h)
	m.Header.Set(mq.HeaderReplay, "3")
	m.Header.Set(mq.HeaderMsgID, e.MID.String()+"-r3")
	pos, err := d.position(m, stream, 15, e, "")
	require.NoError(t, err)
	require.True(t, pos.Replay)
	require.EqualValues(t, 2, pos.Sequence)
	require.EqualValues(t, 15, pos.PhysicalSequence)
	for _, n := range []uint64{1, 2} {
		_, err = d.position(m, stream, n, e, "")
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	}
	m.Header.Set(mq.HeaderReplay, "03")
	_, err = d.position(m, stream, 15, e, "")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	m.Header.Set(mq.HeaderReplay, "3")
	m.Header.Set(ingest.HeaderSourceEpoch, idgen.NewString())
	_, err = d.position(m, stream, 15, e, "")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
}

// 从遥测日志隔离的上报重放到 UPLINK 时，来源头写原始日志的位置，它与 UPLINK 的序号无关。
func TestPositionDetached(t *testing.T) {
	t.Parallel()
	d, m, e, p := trustedMessage(t)
	stream := mq.PartitionStreamName(mq.StreamUplink, p)
	set := func(partition int, epoch string) {
		h, err := ingest.RetrySource{Epoch: epoch, Partition: partition, Sequence: 90}.ReplayHeader()
		require.NoError(t, err)
		maps.Copy(m.Header, h)
	}
	m.Header.Set(mq.HeaderReplay, "1")
	m.Header.Set(mq.HeaderMsgID, e.MID.String()+"-r1")
	set(8+p, d.sourceEpoch)
	pos, err := d.position(m, stream, 15, e, "")
	require.NoError(t, err)
	require.Equal(t, &biz.InputPosition{
		SourcePosition:   biz.SourcePosition{Epoch: d.sourceEpoch, Partition: p, Sequence: 15},
		PhysicalSequence: 15, Detached: true,
	}, pos)

	set(8+(p+1)%8, d.sourceEpoch) // 其他分区
	_, err = d.position(m, stream, 15, e, "")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	set(8+p, idgen.NewString()) // 其他来源代
	_, err = d.position(m, stream, 15, e, "")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
}

func TestPositionTransfer(t *testing.T) {
	t.Parallel()
	d, m, _, p := trustedMessage(t)
	m.Subject = mq.ScriptRetrySubject("p0", false)
	e, err := d.uplink(m, "p0")
	require.NoError(t, err)
	require.True(t, e.Retry)
	_, err = d.position(m, mq.StreamScriptRetry, 10, e, "p0")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	ref := ingest.RetrySource{Epoch: d.sourceEpoch, Partition: p, Sequence: 120, Phase: "decode", Digest: [32]byte{17}}
	h, err := ref.Header()
	require.NoError(t, err)
	maps.Copy(m.Header, h)
	pos, err := d.position(m, mq.StreamScriptRetry, 10, e, "p0")
	require.NoError(t, err)
	require.Equal(t, "p0", pos.Pool)
	require.Equal(t, ref.Phase, pos.Phase)
	require.Equal(t, ref.Digest, pos.Digest)
	require.Equal(t, ref.Sequence, pos.Sequence)
	require.EqualValues(t, 10, pos.PhysicalSequence)
	_, err = d.position(m, mq.StreamUplink, 10, e, "p0")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	m.Header.Set(ingest.HeaderSourceEpoch, idgen.NewString())
	_, err = d.position(m, mq.StreamScriptRetry, 10, e, "p0")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
}

func TestPositionSimulation(t *testing.T) {
	t.Parallel()
	d, m, _, p := trustedMessage(t)
	m.Subject = mq.UplinkSimSubject(p)
	_, err := d.uplink(m, "")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	var src eventv1.UplinkEnvelope
	require.NoError(t, m.Unmarshal(&src))
	src.Simulated = true
	m.Data = marshal(t, &src)
	e, err := d.uplink(m, "")
	require.NoError(t, err)
	require.True(t, e.Simulated)
	stream := mq.PartitionStreamName(mq.StreamUplink, p)
	_, err = d.position(m, stream, 11, e, "")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	m.Header.Set(mq.HeaderSource, mq.SourceOf("device"))
	_, err = d.position(m, stream, 11, e, "")
	require.NoError(t, err)
	e.Kind = biz.Disconnect
	_, err = d.position(m, stream, 11, e, "")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
}

func TestActivatedConsumerDoesNotSilentlySkip(t *testing.T) {
	t.Parallel()
	d, m, _, _ := trustedMessage(t)
	count := messageCount{}
	c, err := NewConsumers(8, d.sourceEpoch, nil, count, nil)
	require.NoError(t, err)
	unknown := *m
	unknown.Header = maps.Clone(m.Header)
	unknown.Header.Set(mq.HeaderType, "iot.uplink.next.v2")
	errs := c.BatchSpec("", new(biz.Gate)).BatchHandler(t.Context(), []*mq.Delivery{{Message: unknown}, {Message: *m}})
	require.Len(t, errs, 2)
	for _, err := range errs {
		require.True(t, mq.IsPermanent(err))
	}
	require.Equal(t, 2, count["invalid"])
}

func TestIngestRejectsBadSignalBeforeProcessing(t *testing.T) {
	t.Parallel()
	d, m, _, _ := trustedMessage(t)
	count := messageCount{}
	c, err := NewConsumers(8, d.sourceEpoch, nil, count, nil)
	require.NoError(t, err)
	handler := c.BatchSpec("", new(biz.Gate)).BatchHandler
	legacy := d
	legacy.sourceEpoch = ""
	badVersion := idgen.New()
	badVersion[6] = 0x40
	badVariant := idgen.New()
	badVariant[8] = 0
	for _, change := range []func(*eventv1.UplinkEnvelope){
		func(e *eventv1.UplinkEnvelope) { e.Mid = badVersion.String() },
		func(e *eventv1.UplinkEnvelope) { e.TenantId = badVersion.String() },
		func(e *eventv1.UplinkEnvelope) { e.ProductId = badVersion.String() },
		func(e *eventv1.UplinkEnvelope) { e.DeviceId = badVersion.String() },
		func(e *eventv1.UplinkEnvelope) { e.DeviceId = badVariant.String() },
		func(e *eventv1.UplinkEnvelope) { e.Epoch = 0 },
	} {
		src := rawUplink()
		src.Kind = eventv1.UplinkKind_UPLINK_KIND_CONNECT
		src.Reason = ""
		change(src)
		bad := asMessage(t, src)
		bad.Header = maps.Clone(m.Header)
		bad.Header.Set(mq.HeaderID, src.Mid)
		bad.Header.Set(mq.HeaderMsgID, src.Mid)
		bad.Header.Set(mq.HeaderTenant, src.TenantId)
		_, err := legacy.uplink(bad, "")
		require.NoError(t, err)
		_, err = d.uplink(bad, "")
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		errs := handler(t.Context(), []*mq.Delivery{{Message: *bad}})
		require.Len(t, errs, 1)
		require.True(t, mq.IsPermanent(errs[0]))
	}
	require.Equal(t, 6, count["invalid"])
}
