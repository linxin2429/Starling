package p3check

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func TestConsumerInventory(t *testing.T) {
	t.Parallel()
	plan := Consumers(8, []string{"p0", "p1"}, []string{"default", "second"})
	newItems := map[string]bool{}
	for _, group := range plan {
		for name, spec := range group {
			if spec.AckWait != 0 {
				newItems[name] = true
			}
		}
	}
	// 两个旧写者沿用原名和预算，与新增消费者一起核实。
	require.Equal(t, managed(30, 8, 2560, "iot.evt.*.prop.>"), plan["EVENTS_7"]["data-writer-latest"])
	require.Equal(t, managed(60, 8, 6512, "iot.evt.*.>"), plan["EVENTS_7"]["data-writer-tdengine"])
	delete(newItems, "data-writer-latest")
	delete(newItems, "data-writer-tdengine")
	require.Len(t, newItems, 19) // 18 项，第二个分组增加一个 sink。
	require.Len(t, plan["EVENTS_7"], 11)
	require.Equal(t, existing("iot.evt.*.req.config.>", "iot.evt.*.req.tag.>", "iot.evt.*.req.topo.>"), plan["EVENTS_7"]["device-request"])
	require.Equal(t, existing("iot.evt.*.req.shadow.>"), plan["EVENTS_7"]["device-shadow"])
	require.Equal(t, existing("iot.evt.*.req.file.>"), plan["EVENTS_7"]["device-file"])
	require.Len(t, plan["TIMERS"], 6)
	require.Equal(t, []string{"timer.notify.orphan_check"}, plan["TIMERS"]["notify-timer"].Filters)
	require.Equal(t, []string{"task.rule.recompute"}, plan["TASKS"]["rule-task-recompute"].Filters)
	require.Empty(t, plan["PROC_PLAN_7"])
	require.NotContains(t, plan, "PROC_PLAN_8")
	require.Equal(t, []string{"rule-sink-second"}, slices.Collect(maps.Keys(plan["SINK_second"])))
	require.Equal(t, []string{"processor-script-p0", "processor-script-p1"}, slices.Sorted(maps.Keys(plan["SCRIPT_RETRY"])))
}

func TestCheckConfiguration(t *testing.T) {
	t.Parallel()
	spec := Consumers(1, nil, nil)["DOMAIN"]["rule-security"]
	for _, tc := range []struct {
		name   string
		change func(*jetstream.ConsumerConfig)
	}{
		{"at_most_once", func(c *jetstream.ConsumerConfig) { c.AckPolicy = jetstream.AckNonePolicy }},
		{"late_join", func(c *jetstream.ConsumerConfig) { c.DeliverPolicy = jetstream.DeliverNewPolicy }},
		{"missing_filter", func(c *jetstream.ConsumerConfig) { c.FilterSubjects = c.FilterSubjects[:2] }},
		{"legacy_filter", func(c *jetstream.ConsumerConfig) { c.FilterSubjects = c.FilterSubjects[:3] }},
		{"excess_filter", func(c *jetstream.ConsumerConfig) { c.FilterSubject = "dom.>" }},
		{"push", func(c *jetstream.ConsumerConfig) { c.DeliverSubject = "inbox" }},
		{"ack_wait", func(c *jetstream.ConsumerConfig) { c.AckWait++ }},
		{"delivery_limit", func(c *jetstream.ConsumerConfig) { c.MaxDeliver++ }},
		{"in_flight", func(c *jetstream.ConsumerConfig) { c.MaxAckPending-- }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := jetstream.ConsumerConfig{
				AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy,
				AckWait: 30 * time.Second, MaxDeliver: 5, MaxAckPending: 1024,
				FilterSubjects: []string{
					"dom.device.security.sampled", "dom.pki.security.sampled",
					"dom.iam.security.sampled", "dom.data.security.sampled",
				},
			}
			require.NoError(t, spec.Check(cfg))
			tc.change(&cfg)
			require.ErrorIs(t, spec.Check(cfg), ErrConsumerDrift)
		})
	}
}
