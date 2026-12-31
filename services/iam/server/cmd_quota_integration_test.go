//go:build integration

package server

import (
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

func TestQuotaPreserveCommand(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg := testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	loader := staticLoader(*cfg)
	id := cmdITDemo(t, d, loader)
	tenant := "tenant_id=" + id.String()
	skip := d.CreateTenant(t, testutil.TenantSpec{})
	before := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	require.NoError(t, d.App.Conn(t.Context()).Exec("UPDATE tenant SET created_at = ? WHERE id = ?", before.Add(-time.Microsecond), id).Error)
	require.NoError(t, d.App.Conn(t.Context()).Exec("UPDATE tenant SET created_at = ? WHERE id = ?", before, skip).Error)
	args := []string{"quota", "preserve", "--before", before.UTC().Format(time.RFC3339Nano), "--set", "devices_per_tenant=111111"}
	outbox := cmdITOutbox(t, d, id)
	preview, err := runIAM(t, loader, append(args, "--dry-run")...)
	require.NoError(t, err)
	require.Equal(t, tenant+" would_add=apps_per_tenant,devices_per_tenant,online_connections_per_tenant,"+
		"queued_commands_per_tenant,rules_per_tenant,subscriptions_per_tenant,uplink_messages_per_day,users_per_tenant\n", preview)
	require.Equal(t, outbox, cmdITOutbox(t, d, id))
	require.Equal(t, "{}", cmdITScalar[string](t, d, id, "SELECT quota_overrides::text FROM tenant WHERE id = ?", id))

	// 保留命令在预查后等待管理员提交。原先与套餐相同的覆盖和本版本不认识的键都必须保留。
	x := &tenantITEnv{e: &testEnv{db: d}}
	var applied string
	errs := tenantRace(t, x, `UPDATE tenant SET quota_overrides =
'{"users_per_tenant":1,"apps_per_tenant":50,"future_quota":19}', revision = revision + 1 WHERE id = ?`,
		[]any{id}, true, func() error {
			var runErr error
			applied, runErr = runIAM(t, loader, args...)
			return runErr
		})
	require.NoError(t, errs[0])
	excess := tenant + " over=users_per_tenant used=2 limit=1\n"
	require.Equal(t, tenant+" added=devices_per_tenant,online_connections_per_tenant,queued_commands_per_tenant,"+
		"rules_per_tenant,subscriptions_per_tenant,uplink_messages_per_day\n"+excess, applied)
	const auditSubject = "audit.iam.tenant.updated"
	outbox["dom.iam.tenant.updated"]++
	outbox[auditSubject]++
	require.Equal(t, outbox, cmdITOutbox(t, d, id))
	require.Empty(t, cmdITOutbox(t, d, skip))
	audits := cmdITAudits(t, d, id, auditSubject)
	require.Len(t, audits, 1)
	cmdITSystemActor(t, audits[0], biz.ActorCLI)
	check := func() {
		t.Helper()
		require.True(t, cmdITScalar[bool](t, d, id, `SELECT revision = 3 AND updated_by = 'system:iam-cli'
AND quota_overrides = '{"devices_per_tenant":111111,"users_per_tenant":1,"apps_per_tenant":50,"future_quota":19,
"online_connections_per_tenant":1000000,"queued_commands_per_tenant":2000000,"rules_per_tenant":5000,
"subscriptions_per_tenant":100,"uplink_messages_per_day":10000000000}'::jsonb FROM tenant WHERE id = ?`, id))
	}
	check()
	repeated, err := runIAM(t, loader, args...)
	require.NoError(t, err)
	require.Equal(t, excess, repeated)
	require.Equal(t, outbox, cmdITOutbox(t, d, id))
	check()
}

func TestQuotaPreserveRollback(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg := testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	loader := staticLoader(*cfg)
	id := d.CreateTenant(t, testutil.TenantSpec{State: "disabled"})
	created := cmdITScalar[time.Time](t, d, id, "SELECT created_at FROM tenant WHERE id = ?", id)
	args := []string{"quota", "preserve", "--before", created.Add(time.Second).UTC().Format(time.RFC3339Nano)}
	exec := func(sql string) {
		t.Helper()
		require.NoError(t, d.Migrator.Conn(t.Context()).Exec(sql).Error)
	}
	exec(`CREATE FUNCTION reject_quota() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'reject quota audit'; END $$`)
	for _, mode := range []string{"IMMEDIATE", "DEFERRED"} {
		exec(`CREATE CONSTRAINT TRIGGER reject_quota AFTER INSERT ON mq_outbox DEFERRABLE INITIALLY ` +
			mode + ` FOR EACH ROW WHEN (NEW.subject = 'audit.iam.tenant.updated') EXECUTE FUNCTION reject_quota()`)
		out, err := runIAM(t, loader, args...)
		var failure *pgconn.PgError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "reject quota audit", failure.Message)
		require.Empty(t, strings.TrimSpace(out), mode)
		require.Empty(t, cmdITOutbox(t, d, id), mode)
		require.True(t, cmdITScalar[bool](t, d, id,
			"SELECT revision = 1 AND quota_overrides = '{}'::jsonb FROM tenant WHERE id = ?", id))
		exec("DROP TRIGGER reject_quota ON mq_outbox")
	}
	out, err := runIAM(t, loader, args...)
	require.NoError(t, err)
	require.Contains(t, out, "tenant_id="+id.String()+" added=")
	require.Equal(t, map[string]int{"dom.iam.tenant.updated": 1, "audit.iam.tenant.updated": 1}, cmdITOutbox(t, d, id))
}
