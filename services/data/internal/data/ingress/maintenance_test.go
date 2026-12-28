package ingress

import (
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

func TestGuardCapacityAndRetention(t *testing.T) {
	t.Parallel()
	want := mq.ProcGuardStream(idgen.New(), mq.StreamOptions{Replicas: 3, MaxBytes: 16 << 20})
	require.NoError(t, checkConditional(&want, &want, 8))
	for _, mutate := range []func(*jetstream.StreamConfig){
		func(c *jetstream.StreamConfig) { c.MaxMsgSize = 1 },
		func(c *jetstream.StreamConfig) { c.MaxBytes = 1 << 20 },
		func(c *jetstream.StreamConfig) { c.MaxMsgs = 1 },
		func(c *jetstream.StreamConfig) { c.MaxMsgsPerSubject = 2 },
		func(c *jetstream.StreamConfig) { c.DenyPurge = false },
		func(c *jetstream.StreamConfig) { c.DenyDelete = false },
		func(c *jetstream.StreamConfig) { c.DiscardNewPerSubject = true },
		func(c *jetstream.StreamConfig) { c.AllowDirect = true },
		func(c *jetstream.StreamConfig) { c.AllowMsgTTL = true },
		func(c *jetstream.StreamConfig) { c.AllowRollup = true },
	} {
		got := want
		mutate(&got)
		require.Error(t, checkConditional(&want, &got, 8))
	}
}
