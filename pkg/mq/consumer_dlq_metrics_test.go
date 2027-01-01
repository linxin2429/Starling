package mq

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 未确认次数只按服务计数，不随分区和 durable 增加。
func TestDLQUnconfirmedCardinality(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	spec.Service, spec.Streams = "data", EventsStreamNames(1024)
	for _, durable := range []string{"data-writer-tdengine", "data-writer-usage"} {
		spec.Durable = durable
		_, err := NewConsumer(env.conn, spec)
		require.NoError(t, err)
	}
	assert.Equal(t, 1, testutil.CollectAndCount(env.conn.metrics.dlqUnconfirmed))
}

func TestNewConsumerPreinitsDLQReasons(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		disable bool
		reasons []string
	}{
		{"启用 DLQ", false, []string{DLQReasonPermanent, DLQReasonMaxDeliver}},
		{"未启用 DLQ", true, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			env := newEnv(t)
			spec := baseSpec(func(context.Context, *Delivery) error { return nil })
			spec.DisableDLQ = tt.disable
			_, err := NewConsumer(env.conn, spec)
			require.NoError(t, err)
			require.Equal(t, len(tt.reasons), testutil.CollectAndCount(env.conn.metrics.dlq))
			require.Equal(t, !tt.disable, testutil.CollectAndCount(env.conn.metrics.dlqUnconfirmed) == 1)
			for _, r := range tt.reasons {
				assert.Zero(t, testutil.ToFloat64(env.conn.metrics.dlq.WithLabelValues("svc", spec.Durable, r)), r)
			}
		})
	}
}
