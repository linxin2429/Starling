package mq

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewConsumerPreinitsDLQReasons(t *testing.T) {
	t.Parallel()
	ok := func(context.Context, *Delivery) error { return nil }
	tests := []struct {
		name    string
		mut     func(*ConsumerSpec)
		reasons []string
	}{
		{"默认含通告补转", func(*ConsumerSpec) {}, []string{DLQReasonPermanent, DLQReasonMaxDeliver, DLQReasonAdvisory}},
		{"不订阅通告", func(s *ConsumerSpec) { s.DisableAdvisory = true }, []string{DLQReasonPermanent, DLQReasonMaxDeliver}},
		{"未启用 DLQ", func(s *ConsumerSpec) { s.DisableDLQ = true }, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			env := newEnv(t)
			spec := baseSpec(ok)
			tt.mut(&spec)
			_, err := NewConsumer(env.conn, spec)
			require.NoError(t, err)
			require.Equal(t, len(tt.reasons), testutil.CollectAndCount(env.conn.metrics.dlq))
			for _, r := range tt.reasons {
				assert.Zero(t, testutil.ToFloat64(env.conn.metrics.dlq.WithLabelValues("svc", spec.Durable, r)), r)
			}
		})
	}
}
