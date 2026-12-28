package p3check

import (
	"crypto/sha256"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

func fixtureWait() (WaitProof, *eventv1.TimerFired, *nats.Msg) {
	scope := WaitScope{
		Tenant: idgen.NewString(), Policy: idgen.NewString(), Product: idgen.NewString(), Device: idgen.NewString(),
		Binding: idgen.NewString(), Version: idgen.NewString(), Revision: 2,
	}
	at := time.Date(2026, time.December, 27, 2, 3, 4, 5e6, time.UTC)
	p := WaitProof{
		WaitScope: scope, Rule: idgen.NewString(), Key: idgen.NewString(), Fire: idgen.NewString(), Generation: 3, At: at,
		PayloadDigest: sha256.Sum256([]byte("bound")),
	}
	f := &eventv1.TimerFired{
		Owner: "rule", Kind: "wait", TenantId: p.Tenant, Key: p.Key, Version: p.Generation, FireId: p.Fire,
		FireTime: timestamppb.New(at), ScheduleTime: timestamppb.New(at.Add(-20 * time.Second)), Payload: []byte("bound"),
	}
	m := &nats.Msg{Subject: "timer.rule.wait", Reply: "_INBOX.private", Header: nats.Header{
		mq.HeaderTenant: {p.Tenant}, mq.HeaderSpecVersion: {"1.0"}, mq.HeaderContentType: {"application/protobuf"},
		mq.HeaderTime: {"2026-12-27T02:03:04.005Z"}, mq.HeaderID: {p.Fire}, mq.HeaderMsgID: {p.Fire},
		mq.HeaderType: {"iot.scheduler.timer.fired.v1"}, mq.HeaderSource: {"/iot/scheduler"},
	}}
	return p, f, m
}

func TestWaitDuplicates(t *testing.T) {
	p, f, m := fixtureWait()
	var err error
	m.Data, err = proto.Marshal(f)
	require.NoError(t, err)
	m.Header.Set(mq.HeaderTraceparent, "trace")
	duplicates, err := p.Duplicates(p.WaitScope, m)
	require.NoError(t, err)
	for i, d := range duplicates {
		replay := strconv.Itoa(i + 1)
		require.Equal(t, p.Fire+"-r"+replay, d.Header.Get(mq.HeaderMsgID))
		require.Equal(t, replay, d.Header.Get(mq.HeaderReplay))
		require.Equal(t, p.Fire, d.Header.Get(mq.HeaderID))
		require.Equal(t, "trace", d.Header.Get(mq.HeaderTraceparent))
		require.Empty(t, d.Reply)
		require.Equal(t, m.Data, d.Data)
		_, err = p.Duplicates(p.WaitScope, d)
		require.Error(t, err)
	}
	duplicates[0].Data[0] ^= 1
	require.Equal(t, m.Data, duplicates[1].Data)
	require.Empty(t, m.Header.Get(mq.HeaderReplay))
	require.Equal(t, p.Fire, m.Header.Get(mq.HeaderMsgID))
}

func TestWaitScopeIsolation(t *testing.T) {
	for _, name := range []string{
		"tenant", "rule", "device", "policy", "product", "binding", "version", "revision", "subject", "mid", "generation",
		"cancel", "source", "time", "payload", "body", "ambiguous", "replayed", "incomplete", "unknown", "key", "owner", "cron",
	} {
		t.Run(name, func(t *testing.T) {
			p, f, m := fixtureWait()
			scope := p.WaitScope
			switch name {
			case "tenant":
				scope.Tenant = idgen.NewString()
			case "rule":
				p.Rule = ""
			case "device":
				scope.Device = idgen.NewString()
			case "policy":
				scope.Policy = idgen.NewString()
			case "product":
				scope.Product = idgen.NewString()
			case "binding":
				scope.Binding = idgen.NewString()
			case "version":
				scope.Version = idgen.NewString()
			case "revision":
				scope.Revision++
			case "subject":
				m.Subject = "timer.alarm.storm"
			case "mid":
				f.FireId = idgen.NewString()
			case "generation":
				f.Version++
			case "cancel":
				f.Kind = "cancel"
			case "source":
				m.Header.Set(mq.HeaderSource, "/iot/rule")
			case "time":
				f.FireTime = timestamppb.New(p.At.Add(time.Millisecond))
			case "payload":
				f.Payload = []byte("other")
			case "ambiguous":
				m.Header.Add(mq.HeaderID, p.Fire)
			case "replayed":
				m.Header.Set(mq.HeaderReplay, "1")
			case "incomplete":
				delete(m.Header, mq.HeaderType)
			case "key":
				f.Key = idgen.NewString()
			case "owner":
				f.Owner = "alarm"
			case "cron":
				f.CronRevision = 1
			}
			var err error
			m.Data, err = proto.Marshal(f)
			require.NoError(t, err)
			switch name {
			case "body":
				m.Data = []byte{0xff}
			case "unknown":
				m.Data = append(m.Data, 0x78, 0x01)
			}
			copies, err := p.Duplicates(scope, m)
			require.ErrorIs(t, err, errUnproven)
			require.Equal(t, [2]*nats.Msg{}, copies)
		})
	}
}
