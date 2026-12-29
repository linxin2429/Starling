package service

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
)

func qualifyEnvelope(m *mq.Message, src string, at time.Time) {
	m.Header.Set(mq.HeaderSource, mq.SourceOf(src))
	m.Header.Set(mq.HeaderSpecVersion, mq.SpecVersion)
	m.Header.Set(mq.HeaderContentType, mq.ContentTypeProto)
	m.Header.Set(mq.HeaderMsgID, m.ID())
	m.Header.Set(mq.HeaderTime, at.UTC().Format(mq.TimeLayout))
}

func qualifiedFixture(t testing.TB) (Decoder, *eventv1.DeviceEvent, *mq.Message) {
	t.Helper()
	c, ev, m := reportFixture(t)
	c.SourceEpoch = idgen.New()
	p := ev.GetProperty()
	p.SourceEpoch = c.SourceEpoch.String()
	p.SourcePartition = new(uint32(0))
	p.SourceSeq = 10
	p.GetPoints()[0].RuleEligible = new(true)
	p.GetPoints()[0].SampleTime = ev.GetReceiveTime()
	qualifyEnvelope(m, "processor", ev.GetEventTime().AsTime())
	var err error
	m.Data, err = proto.Marshal(ev)
	require.NoError(t, err)
	return c, ev, m
}

func TestTrustedDevice(t *testing.T) {
	t.Parallel()
	c, ev, m := qualifiedFixture(t)
	for _, consumer := range []string{WriterTD, WriterLatest} {
		got, err := c.Decode(m, consumer)
		require.NoError(t, err)
		require.True(t, *got.Points[0].Eligible)
		require.False(t, got.Unproven)
		require.Equal(t, &ingest.Source{Epoch: c.SourceEpoch, Sequence: 10}, got.Source)
	}
	m.Header.Set(mq.HeaderReplay, "1")
	m.Header.Set(mq.HeaderMsgID, ev.GetMid()+"-r1")
	_, err := c.Decode(m, WriterTD)
	require.NoError(t, err)
	m.Header.Set(mq.HeaderReplay, "01")
	_, err = c.Decode(m, WriterTD)
	require.ErrorIs(t, err, errEnvelope)
	m.Header.Set(mq.HeaderReplay, "1")
	m.Header["Ce-Source"] = []string{mq.SourceOf("processor")}
	_, err = c.Decode(m, WriterTD)
	require.ErrorIs(t, err, errEnvelope)
	delete(m.Header, "Ce-Source")
	m.Header.Add(mq.HeaderID, ev.GetMid())
	_, err = c.Decode(m, WriterTD)
	require.ErrorIs(t, err, errEnvelope)
	m.Header.Set(mq.HeaderType, "iot.future.v1")
	_, err = c.Decode(m, WriterTD)
	require.ErrorIs(t, err, mq.ErrSkip)
	item := c.Append(nil, m, WriterTD)[0]
	require.True(t, item.NoWrite)
	require.False(t, confirmed(&item, ingest.Result{Outcome: ingest.Skipped}))
}

func TestValidateQualification(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*eventv1.DeviceEvent){
		"partition":  func(e *eventv1.DeviceEvent) { e.GetProperty().SourcePartition = new(uint32(8)) },
		"epoch":      func(e *eventv1.DeviceEvent) { e.GetProperty().SourceEpoch = idgen.NewString() },
		"simulation": func(e *eventv1.DeviceEvent) { e.Simulated = true },
		"backfill":   func(e *eventv1.DeviceEvent) { e.Backfill = true },
		"product":    func(e *eventv1.DeviceEvent) { e.ProductId = strings.ToUpper(e.ProductId) },
		"device":     func(e *eventv1.DeviceEvent) { e.DeviceId = uuid.NewString() },
	} {
		t.Run(name, func(t *testing.T) {
			c, ev, m := qualifiedFixture(t)
			change(ev)
			var err error
			m.Data, err = proto.Marshal(ev)
			require.NoError(t, err)
			_, err = c.Decode(m, WriterTD)
			require.Error(t, err)
		})
	}
	c, ev, m := qualifiedFixture(t)
	for _, change := range []func(*eventv1.PropertyReport){
		func(p *eventv1.PropertyReport) { p.GetPoints()[0].RuleEligible = nil },
		func(p *eventv1.PropertyReport) { p.SourcePartition = nil; p.GetPoints()[0].RuleEligible = new(true) },
	} {
		change(ev.GetProperty())
		var err error
		m.Data, err = proto.Marshal(ev)
		require.NoError(t, err)
		out, err := c.Decode(m, WriterTD)
		require.NoError(t, err)
		require.True(t, out.Unproven)
		require.Nil(t, out.Points[0].Eligible)
		require.False(t, confirmed(&out, ingest.Result{Outcome: ingest.Written}))
	}
}

func TestEligibilityAge(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	c, ev, m := qualifiedFixture(t)
	received := ev.GetReceiveTime().AsTime()
	point := ev.GetProperty().GetPoints()[0]
	for _, tc := range []struct {
		name            string
		age             time.Duration
		eligible, valid bool
	}{
		{"limit", 7 * day, true, true},
		{"too old", 7*day + time.Millisecond, true, false},
		{"future", -time.Millisecond, true, false},
		{"outside raw inside mirror", 28*day + time.Millisecond, true, false},
		{"mixed", 28*day + time.Millisecond, true, false},
		{"old ineligible", 28*day + time.Millisecond, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			point.SampleTime = timestamppb.New(received.Add(-tc.age))
			point.RuleEligible = new(tc.eligible)
			props := ev.GetProperty()
			props.Points = props.Points[:1]
			if tc.name == "mixed" {
				fresh := proto.CloneOf(point)
				fresh.SampleTime = ev.GetReceiveTime()
				props.Points = append(props.Points, fresh)
			}
			var err error
			m.Data, err = proto.Marshal(ev)
			require.NoError(t, err)
			for _, consumer := range []string{WriterTD, WriterLatest} {
				got := c.Append(nil, m, consumer)[0]
				if tc.valid {
					require.NoError(t, got.Invalid)
					continue
				}
				require.ErrorIs(t, got.Invalid, ingest.ErrInvalid)
				require.False(t, confirmed(&got, ingest.Result{Outcome: ingest.Expired, Discarded: 1}))
			}
			require.Equal(t, tc.valid, c.ValidateDLQEvent(m, c.SourceEpoch, received.Add(-day)))
		})
	}
}

func TestRuleArchiveDigest(t *testing.T) {
	t.Parallel()
	c, _, m := qualifiedFixture(t)
	at := time.Now().UTC().Truncate(time.Millisecond)
	m.Subject = mq.RuleExecSubject(m.Tenant())
	m.Header.Set(mq.HeaderType, mq.CETypeRuleExecutionRecorded)
	qualifyEnvelope(m, "rule", at)
	record := &eventv1.RuleExecutionRecorded{
		TenantId: m.Tenant().String(), RuleId: idgen.NewString(), RecordId: m.ID(), RecordTime: timestamppb.New(at),
		ExecutionId: idgen.NewString(), BindingId: idgen.NewString(), VersionId: idgen.NewString(), Revision: 11,
		State: eventv1.RuleExecutionRecorded_STATE_SUCCEEDED, InputMid: idgen.NewString(), RootMid: idgen.NewString(),
		SourceKind: eventv1.RuleExecutionRecorded_SOURCE_KIND_MANUAL, Restricted: true, Duration: durationpb.New(4 * time.Millisecond),
		ActionCount: 3,
	}
	var err error
	m.Data, err = proto.Marshal(record)
	require.NoError(t, err)
	// 未知字段也是不可变正文的一部分，不能解码再重编码后取摘要。
	m.Data = append(m.Data, 0xb0, 0x06, 1)
	digest := sha256.Sum256(m.Data)
	m.Header.Set(mq.HeaderReplay, "2")
	m.Header.Set(mq.HeaderMsgID, m.ID()+"-r2")
	item, err := c.Decode(m, WriterRuleExec)
	require.NoError(t, err)
	require.Equal(t, digest, item.WireDigest)
	require.Equal(t, hex.EncodeToString(digest[:]), item.Values["wire_digest"])
	require.Equal(t, int64(4), item.Values["duration_ms"])
	require.Equal(t, "succeeded", item.Values["state"])
	m.Header.Set(mq.HeaderSource, mq.SourceOf("processor"))
	_, err = c.Decode(m, WriterRuleExec)
	require.ErrorIs(t, err, errEnvelope)
	m.Header.Set(mq.HeaderSource, mq.SourceOf("rule"))
	record.RuleId = uuid.NewString()
	m.Data, err = proto.Marshal(record)
	require.NoError(t, err)
	_, err = c.Decode(m, WriterRuleExec)
	require.ErrorIs(t, err, errEnvelope)
	record.InputMid = uuid.NewString()
	_, err = executionValues(record)
	require.ErrorIs(t, err, ingest.ErrInvalid)
}

func TestGapScope(t *testing.T) {
	t.Parallel()
	_, ev, m := qualifiedFixture(t)
	d := &mq.Delivery{Message: *m}
	tenant, product := gapScope(d)
	require.Equal(t, m.Tenant(), tenant)
	require.Equal(t, ev.GetProductId(), product.String())
	d.Subject = mq.EventSubject(0, mq.RequestEventType("shadow"), tenant, product)
	gotTenant, gotProduct := gapScope(d)
	require.Equal(t, tenant, gotTenant)
	require.Equal(t, product, gotProduct)
	d.Subject = mq.EventSubject(0, mq.RequestEventType("file"), idgen.New(), product)
	gotTenant, gotProduct = gapScope(d)
	require.Equal(t, uuid.Nil, gotTenant)
	require.Equal(t, uuid.Nil, gotProduct)
	// 产品损坏只扩大到当前租户，头与主题租户不一致才升级到分区。
	for _, typ := range []string{mq.EventTypeProp, mq.EventTypeStatus, mq.RequestEventType("shadow")} {
		for _, id := range []uuid.UUID{tenant, idgen.New()} {
			subject := mq.EventSubject(0, typ, id, product)
			d.Subject = strings.TrimSuffix(subject, idgen.Compact(product)) + "bad"
			gotTenant, gotProduct = gapScope(d)
			if id == tenant {
				require.Equal(t, tenant, gotTenant)
			} else {
				require.Equal(t, uuid.Nil, gotTenant)
			}
			require.Equal(t, uuid.Nil, gotProduct)
		}
	}
	d.Subject = "iot.evt.0"
	tenant, _ = gapScope(d)
	require.Equal(t, uuid.Nil, tenant)
	for _, tc := range []struct {
		kind    string
		result  ingest.Result
		absent  bool
		sources int
		cause   string
	}{
		{mq.CETypePropertyReported, ingest.Result{MirrorFailed: true}, false, coverage.MirrorGap, "missing"},
		{mq.CETypePropertyReported, ingest.Result{Mirror: true, RawFailed: true, Outcome: ingest.Retry}, false, coverage.RawGap, "write"},
		{mq.CETypePropertyReported, ingest.Result{Outcome: ingest.Written}, true, coverage.MirrorGap, "upgrade"},
		{mq.CETypePropertyReported, ingest.Result{Outcome: ingest.Expired}, false, coverage.RawGap | coverage.MirrorGap, "retention"},
		{mq.CETypeStatusChanged, ingest.Result{Outcome: ingest.Held}, false, coverage.StatusGap, "write"},
		{mq.CETypeEventReported, ingest.Result{Outcome: ingest.Invalid}, false, coverage.RawGap, "missing"},
		{"other", ingest.Result{}, false, 7, "missing"},
	} {
		d.Header.Set(mq.HeaderType, tc.kind)
		sources, cause := gapSources(d, &ingest.Message{Unproven: tc.absent}, tc.result)
		require.Equal(t, tc.sources, sources)
		require.Equal(t, tc.cause, cause)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	points := []ingest.Point{{Time: now}, {Time: now.Add(-time.Minute)}, {Time: now.Add(time.Minute)}}
	a, b := gapRange(&ingest.Message{Points: points}, now)
	require.Equal(t, now.Add(-time.Minute), a)
	require.Equal(t, now.Add(time.Minute+time.Millisecond), b)
	a, b = gapRange(&ingest.Message{}, now)
	require.True(t, a.Before(now.AddDate(-2, 0, 0)) && b.After(now.Add(5*time.Minute)))
}

func TestQualificationChecksActivation(t *testing.T) {
	t.Parallel()
	c, _, m := qualifiedFixture(t)
	for _, name := range []string{WriterTD, WriterLatest} {
		c.UplinkBase = []int64{9}
		_, err := c.Decode(m, name)
		require.NoError(t, err)
		for _, base := range [][]int64{{10}, {11}, {}} {
			c.UplinkBase = base
			_, err = c.Decode(m, name)
			require.ErrorIs(t, err, ingest.ErrInvalid)
		}
	}
}
