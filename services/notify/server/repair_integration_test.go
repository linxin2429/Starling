//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/data"
)

func repairConfig(t *testing.T, tenant uuid.UUID) *conf.Config {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.App.Env = app.EnvTest
	cfg.App.Log.Level = "error"
	cfg.App.Admin.Addr = "localhost:0"
	cfg.GRPC.Addr = "127.0.0.1:0"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.NATS.User, cfg.NATS.Name = "notify-api", conf.Name
	cfg.NATS.Servers = []string{"nats://127.0.0.1:1"}
	cfg.Rollout.Internal = tenant.String()
	cfg.Pagination.Key = rand.Text() + rand.Text()
	cfg.PIIHMACKey = rand.Text() + rand.Text()
	cfg.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	control, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	key, err := control.MarshalPEM()
	require.NoError(t, err)
	cfg.ServiceToken = conf.ServiceTokenConfig{Active: "testcontrol", Keys: map[string]conf.ServiceKey{
		"testcontrol": {PrivateKey: string(key)},
	}}
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{}
	apiSigner(t, &cfg, "apigw", "user")
	apiSigner(t, &cfg, "alarm", "service")
	addr := peers(t, &cfg)
	cfg.IAM.Target, cfg.Rule.Target, cfg.Alarm.Target = addr, addr, addr
	database(t, &cfg)
	require.NoError(t, cfg.Validate())
	return &cfg
}

type repairDatabase struct {
	*data.Store
	db     *db.DB
	tenant uuid.UUID
}

func (d repairDatabase) transaction(t *testing.T, tenant uuid.UUID, fn func(*gorm.DB) error) {
	t.Helper()
	requireOK(t, d.db.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
		return fn(d.db.Conn(ctx))
	}))
}

func (d repairDatabase) stage(t *testing.T, in *biz.Intent, expected string) {
	t.Helper()
	requireOK(t, d.Tx(t.Context(), d.tenant, func(ctx context.Context) error {
		status, err := d.Stage(ctx, d.tenant, in)
		require.Equal(t, expected, status)
		return err
	}))
}

func (d repairDatabase) incident(t *testing.T, in *eventv1.NotificationRequested) *signedOrder {
	t.Helper()
	var row struct {
		ID        uuid.UUID
		Digest    []byte
		UpdatedAt time.Time
	}
	d.transaction(t, d.tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT q.id,i.request_digest AS digest,i.updated_at FROM notify_issue q
 JOIN notification_intake i ON i.tenant_id=q.tenant_id AND i.mid=q.object_id
 WHERE q.tenant_id=? AND i.mid=? AND q.stage='intake_conflict' AND q.resolved_at IS NULL
 AND i.state='quarantined' AND i.payload_cipher IS NULL`, d.tenant, in.GetMid()).Scan(&row).Error
	})
	require.NotEqual(t, uuid.Nil, row.ID)
	return newSigned(t, in, row.ID.String(), hex.EncodeToString(row.Digest), row.UpdatedAt.UTC())
}

func (d repairDatabase) recorded(t *testing.T, o *biz.RepairOrder) {
	t.Helper()
	var row struct {
		ID         uuid.UUID
		Payload    []byte
		Generation int64
		Watermark  bool
	}
	d.transaction(t, d.tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT r.id,a.payload,w.generation,d.due_at IS NOT NULL AS watermark
 FROM notify_intake_repair r
 JOIN mq_inbox m ON m.mid=r.mid AND m.consumer='notify-send'
 JOIN mq_outbox a ON a.id=r.audit_id AND a.tenant_id=r.tenant_id AND a.subject=?
 JOIN notify_issue q ON q.id=r.issue_id AND q.tenant_id=r.tenant_id AND q.resolved_at IS NOT NULL
 JOIN notify_work w ON w.tenant_id=r.tenant_id AND w.kind='resolve' AND w.object_id=r.mid AND w.finished_at IS NULL
 JOIN notify_due d ON d.tenant_id=r.tenant_id
 WHERE r.tenant_id=? AND r.request_id=? AND r.issue_id=? AND r.mid=? AND r.approval_sha256=?
 AND r.wire_sha256=? AND r.isolation_sha256=? AND r.external_denied`,
			mq.AuditSubject("notify", "integrity", "repaired"), d.tenant, o.RequestID, o.IssueID, o.Intent.MID,
			o.ApprovalDigest[:], o.WireDigest[:], o.IsolationDigest[:]).Scan(&row).Error
	})
	require.NotEqual(t, uuid.Nil, row.ID)
	require.True(t, row.Watermark)
	require.EqualValues(t, 1, row.Generation)
	var record eventv1.AuditRecord
	require.NoError(t, proto.Unmarshal(row.Payload, &record))
	require.Equal(t, o.RequestID.String(), record.GetRequestId())
	require.Equal(t, o.Approver.String(), record.GetActor().GetId())
	require.Contains(t, string(row.Payload), o.Inspector.String())
	require.NotContains(t, string(row.Payload), o.Intent.BusinessKey)
	var count int
	d.transaction(t, idgen.New(), func(tx *gorm.DB) error {
		return tx.Raw("SELECT count(*) FROM notify_intake_repair WHERE tenant_id=?", d.tenant).Scan(&count).Error
	})
	require.Zero(t, count)
}

func (d repairDatabase) permissions(t *testing.T, cfg *conf.Config) {
	t.Helper()
	d.transaction(t, d.tenant, func(tx *gorm.DB) error {
		var restricted bool
		err := tx.Raw(`SELECT NOT has_table_privilege(?, 'notify_intake_repair', 'UPDATE,DELETE,TRUNCATE')
 AND NOT has_table_privilege(?, 'notify_intake_repair', 'SELECT,INSERT,UPDATE,DELETE,TRUNCATE')`,
			cfg.Migrate.AppRole, cfg.Migrate.PlatformRole).Scan(&restricted).Error
		require.True(t, restricted)
		return err
	})
}

func TestRepairIntakePostgres(t *testing.T) {
	ctx := t.Context()
	tenant := idgen.New()
	cfg := repairConfig(t, tenant)
	a, err := app.New(ctx, cfg.App)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.Background())) })
	st, err := repairStore(ctx, a, cfg)
	require.NoError(t, err)
	pool, err := db.Open(ctx, cfg.DB)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	d := repairDatabase{Store: st, db: pool, tenant: tenant}
	d.permissions(t, cfg)

	at := clock.Real().Now().UTC().Truncate(time.Microsecond)
	in := &eventv1.NotificationRequested{
		TenantId: tenant.String(), Mid: controlMID, ActionId: idgen.NewString(), NotificationId: idgen.NewString(),
		Source: alarmSource, BusinessKey: "alarm:" + idgen.NewString(), RouteId: idgen.NewString(), RouteRevision: 1,
		RootMid: idgen.NewString(), CausationMid: idgen.NewString(), OccurredAt: timestamppb.New(at),
		ExpiresAt: timestamppb.New(at.Add(time.Hour)), Hop: 1,
	}
	digest := sha256.Sum256([]byte("quarantined"))
	s := newSigned(t, in, idgen.NewString(), hex.EncodeToString(digest[:]), at)
	o, err := s.Parse()
	require.NoError(t, err)
	candidate := o.Intent
	candidate.ID, candidate.ActionID, candidate.Digest = idgen.New(), idgen.New(), digest[:]
	d.stage(t, &candidate, "accepted")
	d.stage(t, &o.Intent, "quarantined")
	s = d.incident(t, in)
	o, err = s.Parse()
	require.NoError(t, err)
	runner := func(ctx context.Context, _ string, o *biz.RepairOrder, apply bool) (biz.RepairResult, error) {
		return runConfiguredRepair(ctx, cfg, o, apply)
	}
	trust, args := s.files(t)
	out, err := runRepairCLI(t, trust, args, runner)
	requireOK(t, err)
	require.Contains(t, out, "checked")
	_, err = d.Staged(ctx, tenant, o.Intent.MID)
	require.ErrorIs(t, err, biz.ErrNotFound)
	for _, mutate := range []func(*biz.RepairOrder){
		func(o *biz.RepairOrder) { o.CandidateDigest[0]++ },
		func(o *biz.RepairOrder) { o.IssueID = idgen.New() },
		func(o *biz.RepairOrder) { o.QuarantinedAt = o.QuarantinedAt.Add(-time.Second) },
		func(o *biz.RepairOrder) { o.TenantID = idgen.New() },
	} {
		copyOrder := *o
		mutate(&copyOrder)
		_, err = d.RestoreIntake(ctx, &copyOrder, true, func() bool { return true })
		require.Error(t, err)
	}
	// 审计插入后、提交前撤权，密文、工作项和审计必须整体回滚。
	checks := 0
	_, err = d.RestoreIntake(ctx, o, true, func() bool { checks++; return checks == 1 })
	require.ErrorIs(t, err, biz.ErrDenied)
	require.Equal(t, 2, checks)
	done, err := d.RepairRecorded(ctx, o)
	require.NoError(t, err)
	require.False(t, done)
	d.incident(t, in)
	out, err = runRepairCLI(t, trust, append(args, "--apply"), runner)
	requireOK(t, err)
	require.Contains(t, out, "applied")
	staged, err := d.Staged(ctx, tenant, o.Intent.MID)
	requireOK(t, err)
	require.Equal(t, o.Intent.ID, staged.ID)
	require.Equal(t, o.Intent.ActionID, staged.ActionID)
	require.Equal(t, o.Intent.Digest, staged.Digest)
	require.True(t, staged.ExternalDenied)
	require.True(t, staged.ExpiresAt.Equal(o.Intent.ExpiresAt))
	d.recorded(t, o)
	out, err = runRepairCLI(t, trust, append(args, "--apply"), runner)
	requireOK(t, err)
	require.Contains(t, out, "already_recorded")
	s.ticket["original_external_allowed"] = true
	s.sign(t)
	trust, args = s.files(t)
	_, err = runRepairCLI(t, trust, append(args, "--apply"), runner)
	require.ErrorContains(t, err, "冲突")
	d.stage(t, &o.Intent, "duplicate")
	d.stage(t, &candidate, "quarantined")
	s = d.incident(t, in)
	again, err := s.Parse()
	require.NoError(t, err)
	d.transaction(t, tenant, func(tx *gorm.DB) error {
		return tx.Exec(`INSERT INTO notification_identity(id,tenant_id,source,action_id,notification_id,
 notification_at,request_digest,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,'system:notify','system:notify')`, idgen.New(), tenant, o.Intent.Source, o.Intent.ActionID,
			o.Intent.ID, at, o.Intent.Digest, at, at).Error
	})
	_, err = d.RestoreIntake(ctx, again, true, func() bool { return true })
	require.ErrorIs(t, err, biz.ErrConflict)
	d.incident(t, in)
	d.concurrentRepair(t, in, cfg)
}

func (d repairDatabase) concurrentRepair(t *testing.T, original *eventv1.NotificationRequested, cfg *conf.Config) {
	t.Helper()
	in := proto.CloneOf(original)
	in.Mid, in.NotificationId, in.ActionId = idgen.NewString(), idgen.NewString(), idgen.NewString()
	hash := sha256.Sum256([]byte("first"))
	s := newSigned(t, in, idgen.NewString(), hex.EncodeToString(hash[:]), in.GetOccurredAt().AsTime())
	o, err := s.Parse()
	require.NoError(t, err)
	candidate := o.Intent
	candidate.Digest = hash[:]
	d.stage(t, &candidate, "accepted")
	var before biz.Work
	d.transaction(t, d.tenant, func(tx *gorm.DB) error {
		return tx.Raw(`UPDATE notify_work SET generation=generation+1,lease_until=?
 WHERE tenant_id=? AND object_id=? AND kind='resolve' RETURNING tenant_id,id,object_id,kind,generation,due_at`,
			clock.Real().Now().Add(time.Minute), d.tenant, in.Mid).Scan(&before).Error
	})
	require.Equal(t, int64(1), before.Generation)
	d.stage(t, &o.Intent, "quarantined")
	s = d.incident(t, in)
	o, err = s.Parse()
	require.NoError(t, err)
	// 即使核对摘要通过，原服务确认了另一条传输消息也绝不能放行。
	_, err = runConfiguredRepair(t.Context(), cfg, o, true)
	require.ErrorIs(t, err, biz.ErrNotFound)
	var results [2]biz.RepairResult
	g, ctx := errgroup.WithContext(t.Context())
	for i := range results {
		g.Go(func() error {
			result, err := d.RestoreIntake(ctx, o, true, func() bool { return true })
			if errors.Is(err, biz.ErrConflict) {
				return nil
			}
			results[i] = result
			return err
		})
	}
	require.NoError(t, g.Wait())
	require.Contains(t, results, biz.RepairApplied)
	require.NotEqual(t, results[0], results[1])
	got, err := d.RestoreIntake(t.Context(), o, true, func() bool { return true })
	require.NoError(t, err)
	require.Equal(t, biz.RepairRecorded, got)
	d.transaction(t, d.tenant, func(tx *gorm.DB) error {
		return tx.Exec(`UPDATE notify_work SET lease_until=? WHERE tenant_id=? AND id=?`,
			clock.Real().Now().Add(time.Minute), d.tenant, before.ID).Error
	})
	err = d.Tx(t.Context(), d.tenant, func(ctx context.Context) error {
		return d.Finish(ctx, before, time.Time{})
	})
	require.ErrorIs(t, err, biz.ErrConflict)
}
