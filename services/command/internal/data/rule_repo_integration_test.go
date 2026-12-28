//go:build integration

package data

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func seedRule(t *testing.T, now time.Time) (context.Context, biz.Command, biz.Request) {
	t.Helper()
	_, c, req := seed(t, now)
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{ID: "rule", Type: principal.TypeService})
	req.Method, req.ID = "IssueRuleCommand", uuid.New()
	c.Creator = biz.RuleCreator
	c.Rule = &biz.RuleAction{
		RuleID: idgen.New(), VersionID: idgen.New(), ActionID: idgen.New(), RequestID: req.ID, RequestHash: req.Hash,
		Grant: biz.RuleGrant{
			AuthorizerID: idgen.New(), TenantEpoch: 3, PrincipalEpoch: 4, GrantEpoch: 5, ProductID: c.ProductID,
			RequiredPermissions: []string{"command:property:set", "device:device:read", "product:thingModel:read", "rule:rule:publish"},
			TargetPolicyDigest:  [32]byte{34}, TargetPolicyRevision: 2, MembershipDigest: [32]byte{47}, ModelVersion: 1,
		},
		RootMID: idgen.New(), CausationMID: idgen.New(), Hop: 3,
		IssuedAt: now, ExpireAt: c.Deadline, State: biz.RuleReady, ReviewAt: now, ReviewTrigger: biz.ResendTrigger,
	}
	return ctx, c, req
}

func (f *setup) ruleActions(t *testing.T) {
	ctx, c, req := seedRule(t, f.now)
	r := f.r
	// 同一双键并发提交，只允许一个事务同时写入命令、审计、映射和截止意图。
	var wins atomic.Int32
	var group sync.WaitGroup
	failures := make(chan error, 4)
	replicas := []*Repository{r, NewRepository(r.pools, r.clock, r.ids, r.events)}
	for i := range 4 {
		group.Go(func() {
			if err := replicas[i%2].Create(ctx, c, req); err != nil {
				failures <- err
			} else {
				wins.Add(1)
			}
		})
	}
	group.Wait()
	close(failures)
	for err := range failures {
		require.ErrorIs(t, err, biz.ErrDuplicate)
	}
	require.Equal(t, int32(1), wins.Load())
	original, err := r.RuleCommand(ctx, c.TenantID, c.Rule.ActionID, uuid.Nil)
	assertOK(t, err)
	require.Equal(t, c.Rule.Grant, original.Rule.Grant)
	require.Equal(t, c.Rule.RequestHash, original.Rule.RequestHash)
	require.Equal(t, c.Rule.State, original.Rule.State)
	require.True(t, c.Rule.IssuedAt.Equal(original.Rule.IssuedAt))
	missing, err := r.RuleCommand(ctx, idgen.New(), c.Rule.ActionID, req.ID)
	assertOK(t, err)
	require.Empty(t, missing)
	rows, err := r.Scan(ctx, biz.SweepRule, biz.Pending{}, f.now, f.now, 20)
	assertOK(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, c.ID, rows[0].ID)
	rows, err = r.Scan(ctx, biz.SweepRule, rows[0], f.now, f.now, 20)
	assertOK(t, err)
	require.Empty(t, rows)
	f.ruleReplay(ctx, t, c, req)
	f.ruleTerminal(ctx, t, c)
}

func (f *setup) ruleReplay(ctx context.Context, t *testing.T, c biz.Command, req biz.Request) {
	r := f.r
	// 清理 24 小时北向缓存、跨月改变指令分区后，原动作和原请求仍须分别唯一。
	_, err := r.Purge(ctx, f.now.Add(25*time.Hour), 500)
	assertOK(t, err)
	saved, err := r.Request(ctx, c.TenantID, req)
	assertOK(t, err)
	require.Empty(t, saved)
	next := time.Date(f.now.Year(), f.now.Month()+1, 1, 0, 0, 0, 0, time.UTC)
	duplicate := c
	duplicate.CreatedAt, duplicate.UpdatedAt, duplicate.Deadline = next, next, next.Add(time.Hour)
	duplicate.ID = idgen.NewV7At(next)
	other := *c.Rule
	duplicate.Rule = &other
	other.ActionID = idgen.New()
	require.ErrorIs(t, r.Create(ctx, duplicate, req), biz.ErrDuplicate)
	req.ID = uuid.New()
	other.ActionID, other.RequestID = c.Rule.ActionID, req.ID
	require.ErrorIs(t, r.Create(ctx, duplicate, req), biz.ErrDuplicate)
	_, err = r.Get(ctx, duplicate.Ref)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	// 未终结不得清除。原请求号始终可以找到原动作。
	assertOK(t, r.PurgeRuleAction(ctx, c.Ref, next.Add(31*24*time.Hour)))
	found, err := r.RuleCommand(ctx, c.TenantID, idgen.New(), c.Rule.RequestID)
	assertOK(t, err)
	require.Equal(t, c.ID, found.ID)
}

func (f *setup) ruleTerminal(ctx context.Context, t *testing.T, c biz.Command) {
	r := f.r
	first, err := r.Change(ctx, c.Ref, func(m *biz.Change) error {
		m.Expire(biz.Async, c.Deadline)
		return nil
	})
	assertOK(t, err)
	require.Equal(t, int64(2), first.TerminalRevision)
	late := c.Deadline.Add(time.Second)
	latest, err := r.Change(ctx, c.Ref, func(m *biz.Change) error { m.Receipt(late, late); return nil })
	assertOK(t, err)
	require.Equal(t, biz.Expired, latest.State)
	require.Equal(t, int64(3), latest.Revision)
	require.Equal(t, first.TerminalRevision, latest.TerminalRevision)
	require.True(t, first.FinishedAt.Equal(latest.FinishedAt))
	got, err := r.Get(ctx, c.Ref)
	assertOK(t, err)
	require.Equal(t, biz.RuleWritten, got.Rule.State)
	require.Equal(t, int64(2), got.TerminalRevision)
	require.True(t, got.Rule.ReviewAt.IsZero())
	f.pub.mu.Lock()
	recent := f.pub.messages[len(f.pub.messages)-3:]
	f.pub.mu.Unlock()
	for i, msg := range recent {
		event := new(eventv1.DeviceEvent)
		require.NoError(t, proto.Unmarshal(msg.Data, event))
		record := event.GetCommand()
		require.Equal(t, c.Rule.ActionID.String(), record.GetActionId())
		require.Equal(t, c.Rule.RootMID.String(), event.GetRootMid())
		require.Equal(t, c.Rule.CausationMID.String(), event.GetCausationMid())
		require.Equal(t, c.Rule.Hop, event.GetHop())
		require.Equal(t, int64(i+1), record.GetRevision())
		require.NotNil(t, record.DeliveryUnconfirmed)
		if i == 0 {
			require.Nil(t, record.TerminalRevision)
		} else {
			require.Equal(t, int64(2), record.GetTerminalRevision())
			require.True(t, c.Deadline.Equal(record.GetFinishTime().AsTime()))
		}
	}
	cutoff := f.now.Add(time.Second)
	rows, err := r.Scan(ctx, biz.SweepRuleCleanup, biz.Pending{}, cutoff, f.now, 10)
	assertOK(t, err)
	require.Len(t, rows, 1)
	assertOK(t, r.PurgeRuleAction(ctx, c.Ref, f.now))
	got, err = r.RuleCommand(ctx, c.TenantID, c.Rule.ActionID, uuid.Nil)
	assertOK(t, err)
	require.Equal(t, c.ID, got.ID)
	assertOK(t, r.PurgeRuleAction(ctx, c.Ref, cutoff))
	got, err = r.RuleCommand(ctx, c.TenantID, c.Rule.ActionID, uuid.Nil)
	assertOK(t, err)
	require.Empty(t, got)
	_, err = r.Get(ctx, c.Ref)
	require.ErrorIs(t, err, biz.ErrRuleUnsafe)
	f.checkRuleHistory(ctx, t, c)
}

type invisibleRuleDevice struct{ biz.Devices }

func (invisibleRuleDevice) Resolve(context.Context, *principal.Principal, biz.Key) (biz.Device, error) {
	return biz.Device{}, biz.ErrDeviceNotFound
}

func (f *setup) checkRuleHistory(parent context.Context, t *testing.T, c biz.Command) {
	t.Helper()
	clk := clock.NewFake(f.now.Add(31 * 24 * time.Hour))
	u := biz.New(biz.Dependencies{Clock: clk, Store: f.r, Devices: invisibleRuleDevice{}}, biz.Options{Retention: 90 * 24 * time.Hour})
	user := principal.Principal{Type: principal.TypeUser, ID: idgen.NewString(), TenantID: c.TenantID.String(), DataScope: principal.ScopeAll}
	ctx := principal.WithPrincipal(parent, &user)
	got, err := u.Get(ctx, c.ID)
	require.NoError(t, err)
	require.Equal(t, c.ID, got.ID)
	require.Equal(t, biz.Expired, got.State)
	require.Nil(t, got.Rule)
	require.Nil(t, got.Payload)
	scoped := user
	scoped.DataScope = principal.ScopeCustom
	_, err = u.Get(principal.WithPrincipal(parent, &scoped), c.ID)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	other := user
	other.TenantID = idgen.NewString()
	_, err = u.Get(principal.WithPrincipal(parent, &other), c.ID)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	clk.Advance(60 * 24 * time.Hour)
	_, err = u.Get(ctx, c.ID)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
}

func (f *setup) ruleIsolation(t *testing.T) {
	ctx, bad, req := seedRule(t, f.now)
	_, other, next := seedRule(t, f.now)
	other.TenantID = bad.TenantID
	r := f.r
	// 创建失败时不能遗留短期请求记录。随后才能按原双键正常接管。
	mismatched := req
	mismatched.Hash[0]++
	require.ErrorIs(t, r.Create(ctx, bad, mismatched), biz.ErrRuleUnsafe)
	saved, err := r.Request(ctx, bad.TenantID, req)
	assertOK(t, err)
	require.Empty(t, saved)
	_, err = r.Get(ctx, bad.Ref)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	assertOK(t, r.Create(ctx, bad, req))
	assertOK(t, r.Create(ctx, other, next))

	// 运行账号无权改写原授权证据。平台账号也不可借扫描读取该证据。
	const corrupt = `UPDATE command_rule_action SET target_policy_digest=?
		WHERE tenant_id=? AND command_id=?`
	require.Error(t, r.tenant(ctx, bad.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Exec(corrupt, make([]byte, 32), bad.TenantID, bad.ID).Error
	}))
	require.Error(t, r.platform(ctx, func(_ context.Context, tx *gorm.DB) error {
		var snapshot []byte
		return tx.Raw(`SELECT grant_snapshot FROM command_rule_action WHERE tenant_id=? AND command_id=?`,
			bad.TenantID, bad.ID).Row().Scan(&snapshot)
	}))

	// 仅用表 owner 开启租户事务注入损坏的证据。同租户同一 PG 事务中其他指令仍须独立终结。
	inject := func(query string, args ...any) {
		t.Helper()
		require.NoError(t, f.db.Migrator.InTx(db.WithTenant(ctx, bad.TenantID.String()), func(ctx context.Context) error {
			return f.db.Migrator.Conn(ctx).Exec(query, args...).Error
		}))
	}
	inject(corrupt, make([]byte, 32), bad.TenantID, bad.ID)
	change := func(c biz.Command) func() error {
		return func() error {
			_, err := r.Change(ctx, c.Ref, func(m *biz.Change) error {
				m.Expire(biz.Async, c.Deadline)
				return nil
			})
			return err
		}
	}
	errs := f.together(t, bad.TenantID, change(bad), change(other))
	require.ErrorIs(t, errs[0], biz.ErrRuleUnsafe)
	assertOK(t, errs[1])
	_, err = r.RuleCommand(ctx, bad.TenantID, bad.Rule.ActionID, uuid.Nil)
	require.ErrorIs(t, err, biz.ErrRuleUnsafe)
	got, err := r.Get(ctx, other.Ref)
	assertOK(t, err)
	require.Equal(t, biz.Expired, got.State)
	require.Equal(t, int64(2), got.TerminalRevision)

	// 缺失动作映射绝不能走普通 P2 序列，不能被队列重建或重发扫描重新纳入。
	inject(`DELETE FROM command_rule_action WHERE tenant_id=? AND command_id=?`, bad.TenantID, bad.ID)
	inject(`UPDATE command SET state='queued'
		WHERE tenant_id=? AND id=? AND created_at=?`, bad.TenantID, bad.ID, bad.CreatedAt)
	device := biz.Key{TenantID: bad.TenantID, ID: bad.DeviceID}
	rows, err := r.Queued(ctx, device, uuid.Nil, 10)
	assertOK(t, err)
	require.Empty(t, rows)
	stale, err := r.StaleMembers(ctx, device, []uuid.UUID{bad.ID})
	assertOK(t, err)
	require.Equal(t, []uuid.UUID{bad.ID}, stale)
	_, err = r.Get(ctx, bad.Ref)
	require.ErrorIs(t, err, biz.ErrRuleUnsafe)
}
