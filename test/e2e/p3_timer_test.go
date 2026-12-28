//go:build e2e

package e2e

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/internal/p3check"
)

// 仅允许显式指定的本轮隔离项目。普通开发环境和省略开关的完整验收不额外写入 TIMERS。
func p3TimerEnabled(t *testing.T) bool {
	t.Helper()
	project := os.Getenv("IOT_E2E_P3_TIMER_REDELIVERY")
	if project == "" {
		return false
	}
	p3IsolatedProject(t, project)
	return true
}

func p3IsolatedProject(t *testing.T, project string) {
	t.Helper()
	require.Equal(t, project, os.Getenv("COMPOSE_PROJECT_NAME"), "必须明确指定本轮隔离项目")
	require.Regexp(t, `^starling-(p3-check(-[0-9]+)?|e2e-[0-9]+-[0-9]+)$`, project)
	require.Equal(t, "127.0.0.1", requireEnv(t, "HOST")["HOST"])
}

type p3Timer struct {
	bus      *mq.Conn
	sub      *nats.Subscription
	pg       *db.DB
	scope    p3check.WaitScope
	proof    p3check.WaitProof
	original *nats.Msg
	last     uint64
}

func (c *coldTenant) watchRaise(t *testing.T) *p3Timer {
	t.Helper()
	require.True(t, p3TimerEnabled(t))
	require.True(t, strings.HasPrefix(c.tenantCode, iamTenantPrefix))
	scope := p3check.WaitScope{
		Tenant: c.tenantID, Product: p3ID(t, c.product.product.GetName()), Device: c.b,
		Binding: c.policy.GetBindingId(), Version: c.policy.GetVersionId(),
		Policy: p3ID(t, c.policy.GetName()), Revision: c.policy.GetActiveRevision(),
	}
	env := requireEnv(t, "HOST", "PG_PORT", "PG_APP_PASSWORD")
	cfg := db.DefaultConfig("iot-e2e")
	cfg.DSN = (&url.URL{
		Scheme: "postgres", User: url.User("rule_app"), Host: net.JoinHostPort(env["HOST"], env["PG_PORT"]),
		Path: "iot_rule", RawQuery: "sslmode=disable",
	}).String()
	cfg.Password = env["PG_APP_PASSWORD"]
	pg, err := db.Open(probeCtx(t), cfg, db.WithName("iot_rule"))
	require.NoError(t, err)
	t.Cleanup(pg.Close)
	bus := dataBus(t)
	sub, err := bus.NATS().SubscribeSync(mq.TimerSubject("rule", "wait"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, sub.Unsubscribe()) })
	require.NoError(t, bus.NATS().FlushWithContext(probeCtx(t)))
	return &p3Timer{bus: bus, sub: sub, pg: pg, scope: scope}
}

// 当前规则等待行会在下一代改写。到期前先冻结其身份及摘要，只读查询由原租户的 RLS 约束。
// 明确要求同一设备、同一托管策略和同一发布修订，出现零行或多行都不能据此注入消息。
func (w *p3Timer) freeze(t *testing.T, due time.Time, step time.Duration) {
	t.Helper()
	base := db.WithTenant(t.Context(), w.scope.Tenant)
	ctx, cancel := context.WithDeadline(base, due)
	defer cancel()
	limit := due.Sub(clock.Real().Now())
	require.Positive(t, limit, "原始触发期限已过，不能补造到期身份")
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		var proof p3check.WaitProof
		var digest []byte
		var count int
		err := w.pg.InTx(ctx, func(ctx context.Context) error {
			return w.pg.Conn(ctx).Raw(`SELECT w.tenant_id::text,d.policy_id::text,r.policy_revision,w.product_id::text,
       w.device_id::text,w.binding_id::text,r.version_id::text,w.rule_id::text,w.id::text,w.fire_id::text,w.generation,w.fire_at,w.payload_digest,
       count(*) OVER ()
    FROM rule_wait w
    JOIN rule_definition d ON d.tenant_id=w.tenant_id AND d.id=w.rule_id
    JOIN rule_release r ON r.tenant_id=w.tenant_id AND r.rule_id=w.rule_id AND r.policy_id=d.policy_id
    WHERE w.tenant_id=? AND d.policy_id=? AND r.policy_revision=? AND d.kind='MANAGED' AND d.deleted_at IS NULL
      AND w.kind='wait' AND w.status='REGISTERED' AND w.state_id IS NOT NULL
      AND w.device_id=? AND w.object_id=? AND w.product_id=?
      AND w.binding_id=? AND r.version_id=? AND w.fire_id IS NOT NULL AND w.fire_at>=? AND w.fire_at<? LIMIT 1`,
				w.scope.Tenant, w.scope.Policy, w.scope.Revision, w.scope.Device, w.scope.Device, w.scope.Product,
				w.scope.Binding, w.scope.Version, due, due.Add(step/2)).Row().Scan(&proof.Tenant, &proof.Policy, &proof.Revision, &proof.Product, &proof.Device,
				&proof.Binding, &proof.Version, &proof.Rule, &proof.Key, &proof.Fire, &proof.Generation, &proof.At, &digest, &count)
		}, db.ReadOnly())
		if errors.Is(err, sql.ErrNoRows) {
			check.Errorf("目标等待尚未登记")
			return
		}
		require.NoError(check, err)
		require.Equal(check, 1, count)
		require.Equal(check, w.scope, proof.WaitScope)
		require.Len(check, digest, sha256.Size)
		proof.PayloadDigest = [sha256.Size]byte(digest)
		w.proof = proof
	}, limit, 50*time.Millisecond)
}

// 等到原版到期后再送同刻样本，避免先来的采样取消真实的到期事件。
func (w *p3Timer) capture(t *testing.T, step time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), min(step/2, 5*time.Second))
	defer cancel()
	for {
		msg, err := w.sub.NextMsgWithContext(ctx)
		require.NoError(t, err, "未收到该测试租户的原始到期事件")
		if msg.Header.Get(mq.HeaderTenant) == w.scope.Tenant && msg.Header.Get(mq.HeaderID) == w.proof.Fire {
			w.original = msg
			return
		}
	}
}

func (w *p3Timer) redeliver(t *testing.T) {
	t.Helper()
	require.True(t, p3TimerEnabled(t))
	copies, err := w.proof.Duplicates(w.scope, w.original)
	require.NoError(t, err)
	for _, msg := range copies {
		ack, err := w.bus.JetStream().PublishMsg(probeCtx(t), msg)
		require.NoError(t, err)
		require.Equal(t, mq.StreamTimers, ack.Stream)
		require.False(t, ack.Duplicate)
		require.Greater(t, ack.Sequence, w.last)
		w.last = ack.Sequence
	}
	t.Logf("核对托管规则 %s 的触发到期 FIRE_ID=%s，两个副本已写入 TIMERS", w.proof.Rule, w.proof.Fire)
}

func (w *p3Timer) waitForAcks(t *testing.T) {
	t.Helper()
	require.Positive(t, w.last)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		floor, err := w.bus.ConsumerAckFloor(ctx, mq.StreamTimers, "rule-timer")
		require.NoError(check, err)
		require.GreaterOrEqual(check, floor, w.last)
	}, sdkWait, iamPollInterval)
}
