package sink

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func TestPublicationKeepsOnlyFrozenTrace(t *testing.T) {
	now := time.Unix(1800000000, 0)
	s := Store{Work: Work{Clock: clock.NewFake(now)}}
	content := []byte("pointer")
	hash := sha256.Sum256(content)
	p := publishing{
		TenantID: idgen.NewString(), TargetID: idgen.NewString(), ActionID: idgen.NewString(),
		Wire: content, WireDigest: hash[:], EventTime: now,
	}
	const original = "00-0123456789abcdef0123456789abcdef-1122334455667788-01"
	const current = "00-0123456789abcdef0123456789abcdef-0011223344556677-01"
	ctx := propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{mq.HeaderTraceparent: current})
	b, err := baggage.Parse("private=system")
	require.NoError(t, err)
	ctx = baggage.ContextWithBaggage(ctx, b)
	first, err := s.message(ctx, &p)
	require.NoError(t, err)
	require.Empty(t, first.Header.Get(mq.HeaderTraceparent))
	require.Empty(t, first.Header.Get("baggage"))
	p.TraceParent = original
	stored, err := s.message(ctx, &p)
	require.NoError(t, err)
	require.Equal(t, original, stored.Header.Get(mq.HeaderTraceparent))
	require.Empty(t, stored.Header.Get("baggage"))
	p.TraceParent = "not-a-parent"
	_, err = s.message(ctx, &p)
	require.ErrorIs(t, err, biz.ErrCorrupt)
	p.TraceParent = ""
	p.EventTime = time.Time{}
	_, err = s.message(ctx, &p)
	require.ErrorIs(t, err, biz.ErrCorrupt)
}
