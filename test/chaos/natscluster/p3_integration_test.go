//go:build integration

package natscluster_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

// 只在本测试独占的空集群中发真正的管理请求，不能对本地开发卷运行清理命令。
func TestP3RoleBoundaries(t *testing.T) {
	c := natscluster.Start(t)
	o := mq.StreamOptions{Replicas: 3, MaxBytes: 1 << 20}
	require.NoError(t, mq.EnsureStreams(t.Context(), c.JS,
		mq.ProcPlanStream(c.SourceEpoch, 0, o), mq.ProcGuardStream(c.SourceEpoch, o),
		mq.SinkStream("default", []uuid.UUID{c.DeliveryTenant}, 10, o), mq.SubStream(o), mq.RuleExecStream(o)))
	epoch := idgen.Compact(c.SourceEpoch)
	control := "ingest.control." + epoch + ".0."
	plan := "ingest.plan." + epoch + ".0.block.0.1.ingress.head"
	sink := mq.SinkSubject(c.DeliveryTenant, idgen.New())
	sub := "sub." + idgen.Compact(c.DeliveryTenant) + "." + idgen.Compact(idgen.New())
	for _, tc := range []struct {
		user    string
		subject string
		allow   bool
	}{
		{"processor", plan, true},
		{"processor", control + "verify.0", true},
		{"processor-2", control + "verify.1", true},
		{"processor", control + "verify.1", false},
		{"processor-2", control + "verify.0", false},
		{"processor", control + "guard", false},
		{"processor", strings.Replace(plan, epoch, idgen.Compact(idgen.New()), 1), false},
		{"processor", "$JS.API.STREAM.PURGE.PROC_PLAN_0", false},
		{"processor", "$JS.API.STREAM.MSG.GET.UPLINK_0", false},
		{"data-writer", "$JS.API.STREAM.PURGE.PROC_PLAN_0", false},
		{"data-writer", "$JS.API.STREAM.MSG.GET.PROC_PLAN_0", false},
		{"ingest-plan-maintainer", control + "guard", true},
		{"ingest-plan-maintainer", "$JS.API.STREAM.MSG.GET.PROC_GUARD", false},
		{"ingest-plan-maintainer", "$JS.API.STREAM.MSG.GET.PROC_PLAN_0", false},
		{"ingest-plan-maintainer", "$JS.API.STREAM.PURGE.PROC_GUARD", false},
		{"rule-eval", sink, true},
		{"rule-eval", sub, true},
		{"rule-eval", mq.SinkSubject(idgen.New(), idgen.New()), false},
		{"rule-eval", "$JS.API.STREAM.MSG.GET.SINK_default", false},
		{"rule-sink-default", sink, false},
		{"rule-sink-default", "$JS.API.STREAM.MSG.GET.SUB", false},
		{"rule-sink-default", "$JS.API.STREAM.MSG.GET.SINK_default", false},
		{"rule-sink-default", "$JS.API.CONSUMER.MSG.NEXT.SINK_other.rule-sink-other", false},
		{"startup-check", "$JS.API.CONSUMER.MSG.NEXT.SINK_default.rule-sink-default", false},
		{"data-api", "dom.iam.app.changed", false},
		{"data-api", "$JS.API.STREAM.MSG.GET.PROC_PLAN_0", false},
		{"data-api", "$JS.API.STREAM.PURGE.PROC_PLAN_0", false},
		{"data-api", "dom.device.security.sampled", false},
		{"data-api", "timer.rule.orphan_check", false},
		{"data-api", "task.data.export", false},
	} {
		t.Run(tc.user+"/"+tc.subject, func(t *testing.T) {
			nc, denied := account(t, c, tc.user)
			if tc.allow {
				js, err := jetstream.New(nc)
				require.NoError(t, err)
				_, err = js.Publish(t.Context(), tc.subject, []byte("fixture"))
				require.NoError(t, err)
				return
			}
			require.NoError(t, nc.Publish(tc.subject, []byte("{}")))
			require.NoError(t, nc.FlushTimeout(3*time.Second))
			select {
			case err := <-denied:
				require.ErrorIs(t, err, nats.ErrPermissionViolation)
				require.ErrorContains(t, err, tc.subject)
			case <-time.After(3 * time.Second):
				t.Fatal("缺失明确的权限拒绝")
			}
		})
	}
	t.Run("按原确认序号核销执行摘要", func(t *testing.T) {
		nc, _ := account(t, c, "rule-eval")
		js, err := jetstream.New(nc)
		require.NoError(t, err)
		ack, err := js.Publish(t.Context(), mq.RuleExecSubject(c.DeliveryTenant), []byte("evidence"))
		require.NoError(t, err)
		source, err := js.Stream(t.Context(), mq.StreamRuleExec)
		require.NoError(t, err)
		msg, err := source.GetMsg(t.Context(), ack.Sequence)
		require.NoError(t, err)
		require.Equal(t, []byte("evidence"), msg.Data)
	})
	t.Run("重放只查计划流身份与水位", func(t *testing.T) {
		nc, _ := account(t, c, "data-api")
		js, err := jetstream.New(nc)
		require.NoError(t, err)
		source, err := js.Stream(t.Context(), "PROC_PLAN_0")
		require.NoError(t, err)
		info, err := source.Info(t.Context(), jetstream.WithSubjectFilter(plan))
		require.NoError(t, err)
		require.EqualValues(t, 1, info.State.Subjects[plan])
	})
	checkRevocations(t, c)
	t.Run("仅维护身份按范围回收", func(t *testing.T) {
		nc, _ := account(t, c, "ingest-plan-maintainer")
		js, err := jetstream.New(nc)
		require.NoError(t, err)
		stream, err := js.Stream(t.Context(), "PROC_PLAN_0")
		require.NoError(t, err)
		require.NoError(t, stream.Purge(t.Context(), jetstream.WithPurgeSubject(plan)))
		info, err := stream.Info(t.Context())
		require.NoError(t, err)
		require.Zero(t, info.State.Msgs)
	})
}

func account(t *testing.T, c *natscluster.Cluster, user string) (*nats.Conn, <-chan error) {
	t.Helper()
	denied := make(chan error, 1)
	nc, err := nats.Connect(strings.Join(c.URLs(), ","), nats.IgnoreDiscoveredServers(), nats.UserInfo(user, c.Password(user)),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			select {
			case denied <- err:
			default:
			}
		}))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	return nc, denied
}

// checkRevocations 在同一节点确认实际投递，防止把发布拒绝规则当成订阅许可。
func checkRevocations(t *testing.T, c *natscluster.Cluster) {
	t.Helper()
	for _, svc := range []string{"rule-eval", "data-api", "alarm", "notify-api", "command"} {
		t.Run(svc+"/授权失效广播", func(t *testing.T) {
			client, denied := account(t, c, svc)
			sender, err := nats.Connect(client.ConnectedUrl(), nats.UserInfo("iam", c.Password("iam")), nats.NoReconnect())
			require.NoError(t, err)
			t.Cleanup(sender.Close)
			events := []string{"dom.iam.permission.changed", "dom.iam.token.revoked", "dom.iam.tenant.disabled"}
			if svc != "notify-api" && svc != "command" {
				events = append(events, "dom.iam.app.changed")
			}
			for _, event := range events {
				sub, err := client.SubscribeSync(event)
				require.NoError(t, err)
				require.NoError(t, client.FlushTimeout(3*time.Second))
				require.NoError(t, sender.Publish(event, []byte(svc)))
				msg, err := sub.NextMsg(3 * time.Second)
				require.NoError(t, err, event)
				require.Equal(t, svc, string(msg.Data))
			}
			_, err = client.SubscribeSync("dom.iam.>")
			require.NoError(t, err)
			require.NoError(t, client.FlushTimeout(3*time.Second))
			select {
			case err := <-denied:
				require.ErrorIs(t, err, nats.ErrPermissionViolation)
				require.ErrorContains(t, err, "dom.iam.>")
			case <-time.After(3 * time.Second):
				t.Fatal("未拒绝整个 IAM 域的订阅")
			}
		})
	}
}
