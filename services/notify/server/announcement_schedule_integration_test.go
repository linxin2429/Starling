//go:build integration

package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

func (f *flow) scheduleAnnouncement(t *testing.T, name string) *v1.Announcement {
	t.Helper()
	f.users = []uuid.UUID{f.owner}
	return f.scheduleAudience(t, name, time.Minute, &v1.Audience{Selectors: []*v1.Selector{
		{Target: &v1.Selector_RoleId{RoleId: idgen.New().String()}},
	}})
}

func (f *flow) scheduleAudience(t *testing.T, name string, delay time.Duration,
	audience *v1.Audience,
) *v1.Announcement {
	t.Helper()
	ctx, review := user(t.Context(), f.tenant, f.owner), user(t.Context(), f.tenant, f.reviewer)
	draft, err := f.CreateAnnouncement(ctx, &v1.CreateAnnouncementRequest{Announcement: &v1.Announcement{
		DisplayName: name, Audience: audience,
		Localizations: []*v1.AnnouncementText{{Locale: "zh-CN", Title: "维护", Body: "即将维护"}},
		StartTime:     timestamppb.New(f.clock.Now().Add(delay)),
		EndTime:       timestamppb.New(f.clock.Now().Add(time.Hour)),
	}})
	requireOK(t, err)
	submitted, err := f.SubmitAnnouncement(ctx, &v1.SubmitAnnouncementRequest{
		Name: draft.GetName(), Etag: draft.GetEtag(),
	})
	requireOK(t, err)
	item, err := f.PublishAnnouncement(review, &v1.PublishAnnouncementRequest{
		Name: draft.GetName(), Etag: submitted.GetEtag(), CandidateDigest: submitted.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.Equal(t, published, item.GetState())
	return item
}

func (f *flow) claimActivation(t *testing.T) biz.Work {
	t.Helper()
	items, err := f.system.Claim(t.Context(), 3)
	requireOK(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "activate", items[0].Kind)
	require.Equal(t, f.tenant, items[0].TenantID)
	return items[0]
}

func (f *flow) hiddenAnnouncement(t *testing.T, item *v1.Announcement, who uuid.UUID) {
	t.Helper()
	ctx := user(t.Context(), f.tenant, who)
	name := "myAnnouncements/" + strings.TrimPrefix(item.GetName(), "announcements/")
	_, err := f.GetMyAnnouncement(ctx, &v1.GetMyAnnouncementRequest{Name: name})
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = f.MarkMyAnnouncementRead(ctx, &v1.MarkMyAnnouncementReadRequest{Name: name})
	require.ErrorIs(t, err, biz.ErrNotFound)
	list, err := f.ListMyAnnouncements(ctx, &v1.ListMyAnnouncementsRequest{})
	requireOK(t, err)
	require.Empty(t, list.GetMyAnnouncements())
	f.counts(ctx, t, 0, 0)
}

func announcementScheduleFlow(t *testing.T, f *flow) {
	ctx := t.Context()
	item := f.scheduleAnnouncement(t, "定时发布")
	jobs, err := f.system.Claim(ctx, 1)
	requireOK(t, err)
	require.Empty(t, jobs)
	f.clock.Advance(time.Minute)
	first := f.claimActivation(t)
	pending, err := f.store.PendingAnnouncement(ctx, f.tenant, first.ObjectID)
	requireOK(t, err)
	require.Empty(t, pending.Approval.Targets)
	require.Equal(t, item.GetStartTime().AsTime(), first.DueAt.UTC())
	f.hiddenAnnouncement(t, item, f.owner)
	_, err = f.store.PendingAnnouncement(ctx, idgen.New(), first.ObjectID)
	require.ErrorIs(t, err, biz.ErrNotFound)
	f.users = []uuid.UUID{f.reviewer}
	f.clock.Advance(31 * time.Second)
	next := f.claimActivation(t)
	require.Equal(t, first.Generation+1, next.Generation)
	require.ErrorIs(t, f.system.Process(ctx, first), biz.ErrConflict)
	f.hiddenAnnouncement(t, item, f.reviewer)
	requireOK(t, f.system.Process(ctx, next))
	require.ErrorIs(t, f.system.Process(ctx, next), biz.ErrConflict)
	// 即使旧处理者持有审批快照，也不能第二次写入生效事实或覆盖新名单。
	pending.Approval.Targets = []uuid.UUID{f.owner}
	err = f.store.Tx(ctx, f.tenant, func(ctx context.Context) error {
		return f.store.SettleAnnouncement(ctx, f.tenant, pending, f.clock.Now(), biz.Activated)
	})
	require.ErrorIs(t, err, biz.ErrConflict)
	f.users = append(f.users, f.owner)
	f.hiddenAnnouncement(t, item, f.owner)
	review := user(ctx, f.tenant, f.reviewer)
	f.counts(review, t, 0, 1)
	list, err := f.ListMyAnnouncements(review, &v1.ListMyAnnouncementsRequest{})
	requireOK(t, err)
	require.Len(t, list.GetMyAnnouncements(), 1)
	mine := list.GetMyAnnouncements()[0]
	require.Equal(t, "维护", mine.GetTitle())
	req := &v1.MarkMyAnnouncementReadRequest{Name: mine.GetName(), RequestId: uuid.NewString()}
	firstRead, err := f.MarkMyAnnouncementRead(review, req)
	requireOK(t, err)
	f.clock.Advance(time.Second)
	repeated, err := f.MarkMyAnnouncementRead(review, &v1.MarkMyAnnouncementReadRequest{Name: mine.GetName()})
	requireOK(t, err)
	require.Equal(t, firstRead.GetReadTime().AsTime(), repeated.GetReadTime().AsTime())
	f.counts(review, t, 0, 0)
	f.users = []uuid.UUID{f.owner}
	f.hiddenAnnouncement(t, item, f.reviewer)
	_, err = f.MarkMyAnnouncementRead(review, req)
	require.ErrorIs(t, err, biz.ErrNotFound)
	f.users = []uuid.UUID{f.reviewer}
	f.clock.Advance(time.Hour)
	f.hiddenAnnouncement(t, item, f.reviewer)
	f.users = nil
	all := f.scheduleAudience(t, "全租户预约", time.Minute, &v1.Audience{AllUsers: true})
	f.clock.Advance(time.Minute)
	f.hiddenAnnouncement(t, all, f.owner)
	requireOK(t, f.system.Process(ctx, f.claimActivation(t)))
	f.counts(user(ctx, f.tenant, idgen.New()), t, 0, 1)
	require.Empty(t, f.jobs)
	require.Empty(t, f.hints)
}

func announcementClosedFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	early := f.scheduleAnnouncement(t, "未到期先撤回")
	_, err := f.WithdrawAnnouncement(ctx, &v1.WithdrawAnnouncementRequest{
		Name: early.GetName(), Etag: early.GetEtag(),
	})
	requireOK(t, err)
	f.clock.Advance(time.Minute)
	queued, err := f.system.Claim(ctx, 1)
	requireOK(t, err)
	require.Empty(t, queued)
	f.hiddenAnnouncement(t, early, f.owner)
	for _, name := range []string{"到点无人", "撤销审批", "已过期", "已撤回"} {
		item := f.scheduleAnnouncement(t, name)
		f.clock.Advance(time.Minute)
		w := f.claimActivation(t)
		switch name {
		case "到点无人":
			f.users = nil
		case "撤销审批":
			f.deny = "notify:announcement:publish"
		case "已过期":
			f.clock.Advance(59 * time.Minute)
			w = f.claimActivation(t)
		case "已撤回":
			_, err := f.WithdrawAnnouncement(ctx, &v1.WithdrawAnnouncementRequest{
				Name: item.GetName(), Etag: item.GetEtag(),
			})
			requireOK(t, err)
		}
		requireOK(t, f.system.Process(t.Context(), w))
		f.users, f.deny = []uuid.UUID{f.owner}, ""
		f.hiddenAnnouncement(t, item, f.owner)
		admin, err := f.GetAnnouncement(ctx, &v1.GetAnnouncementRequest{Name: item.GetName()})
		requireOK(t, err)
		require.Equal(t, v1.PublicationState_PUBLICATION_STATE_DISABLED, admin.GetState())
		jobs, err := f.system.Claim(ctx, 1)
		requireOK(t, err)
		require.Empty(t, jobs)
	}
}

func announcementRestoreFlow(t *testing.T, f *flow) {
	ctx := t.Context()
	item := f.scheduleAnnouncement(t, "旧版预约")
	// 当天孤儿巡检已经结束。部署新版本后，在首次维护时仍须恢复预约。
	requireOK(t, f.system.Reconcile(ctx))
	// 预约存在期间，按月分区的流水仍可随保留策略清理。
	var detachable bool
	requireOK(t, f.store.Tx(ctx, uuid.MustParse(audit.PlatformTenantID), func(ctx context.Context) error {
		return f.business.Conn(ctx).Raw(`SELECT coalesce(bool_and(oldest_pending IS NULL),false)
 FROM notify_check WHERE tenant_id=? AND finished_at IS NOT NULL`, audit.PlatformTenantID).Scan(&detachable).Error
	}))
	require.True(t, detachable)
	id := uuid.MustParse(strings.TrimPrefix(item.GetName(), "announcements/"))
	// 重建旧版审批快照。提前冻结 A，且没有生效工作。
	requireOK(t, f.store.Tx(ctx, f.tenant, func(ctx context.Context) error {
		tx := f.business.Conn(ctx)
		if err := tx.Exec("DELETE FROM notify_work WHERE tenant_id=? AND kind='activate'", f.tenant).Error; err != nil {
			return err
		}
		if err := tx.Exec("UPDATE notify_due SET due_at=NULL WHERE tenant_id=?", f.tenant).Error; err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO announcement_target
 (id,tenant_id,announcement_id,user_id,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?)`, idgen.New(), f.tenant, id, f.owner, f.clock.Now(), f.clock.Now(),
			f.owner.String(), f.owner.String()).Error
	}))
	f.clock.Advance(time.Minute)
	f.hiddenAnnouncement(t, item, f.owner)
	requireOK(t, f.system.Reconcile(ctx))
	f.users = []uuid.UUID{f.reviewer}
	requireOK(t, f.system.Process(ctx, f.claimActivation(t)))
	f.users = append(f.users, f.owner)
	f.hiddenAnnouncement(t, item, f.owner)
	f.counts(user(ctx, f.tenant, f.reviewer), t, 0, 1)
	// 旧版即时公告已经在审批事务确认受众，升级后保持可读。
	immediate := f.scheduleAudience(t, "旧版即时", 0, &v1.Audience{AllUsers: true})
	immediateID := uuid.MustParse(strings.TrimPrefix(immediate.GetName(), "announcements/"))
	requireOK(t, f.store.Tx(ctx, f.tenant, func(ctx context.Context) error {
		return f.business.Conn(ctx).Exec("UPDATE announcement SET activated_at=NULL WHERE tenant_id=? AND id=?",
			f.tenant, immediateID).Error
	}))
	f.counts(user(ctx, f.tenant, f.owner), t, 0, 1)
	f.counts(user(ctx, f.tenant, f.reviewer), t, 0, 2)
}

// 第一次锁内核验成功，完成写入后许可立即失效，要求已写入的生效时刻和名单均回滚。
type activationLease struct{ checks int }

func (l *activationLease) Valid() bool {
	l.checks++
	return l.checks == 1
}

func (*activationLease) CanDispatch() bool { return false }

type activationAuthority struct{ *flow }

func (a activationAuthority) Check(ctx context.Context, t uuid.UUID, grants []biz.Grant) ([]biz.Grant, error) {
	biz.TrackGrant(ctx, &activationLease{})
	return a.flow.Check(ctx, t, grants)
}

func announcementLeaseFlow(t *testing.T, f *flow) {
	ctx := t.Context()
	item := f.scheduleAnnouncement(t, "过期许可")
	f.clock.Advance(time.Minute)
	key, err := f.store.LoadPrivacyKey(ctx, f.activationKey, "")
	requireOK(t, err)
	gate, err := (rollout.Config{Internal: f.tenant.String()}).Compile("test")
	requireOK(t, err)
	stale := biz.New(f.store, activationAuthority{f}, f.clock, idgen.V7{}, key, f,
		observe.New(prometheus.NewRegistry()), 1, gate)
	w := f.claimActivation(t)
	require.ErrorIs(t, stale.Process(ctx, w), biz.ErrUnavailable)
	f.hiddenAnnouncement(t, item, f.owner)
	jobs, err := f.system.Claim(ctx, 1)
	requireOK(t, err)
	require.Empty(t, jobs)
	f.users = []uuid.UUID{f.reviewer}
	f.clock.Advance(time.Second)
	retry := f.claimActivation(t)
	require.Equal(t, w.Generation+1, retry.Generation)
	requireOK(t, f.system.Process(ctx, retry))
	f.users = append(f.users, f.owner)
	f.hiddenAnnouncement(t, item, f.owner)
	f.counts(user(ctx, f.tenant, f.reviewer), t, 0, 1)
}
