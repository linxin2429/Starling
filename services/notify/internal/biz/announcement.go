package biz

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

func (s *System) audience(ctx context.Context, a Actor, r *Resource) error {
	if r.Definition.AllUsers {
		return nil
	}
	current, err := s.auth.Recipients(ctx, a.TenantID, r.Definition.Audience, "", []uuid.UUID{a.UserID})
	if errors.Is(err, ErrDenied) || errors.Is(err, ErrSelector) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if len(current) != 1 || current[0].UserID != a.UserID {
		return ErrNotFound
	}
	return nil
}

func (s *System) visible(ctx context.Context, a Actor, r *Resource, locale string) (*AnnouncementView, error) {
	ctx, leases := beginChecks(ctx)
	return s.announcementView(ctx, a, r, locale, leases)
}

func (s *System) announcementView(ctx context.Context, a Actor, r *Resource, locale string,
	leases *checks,
) (*AnnouncementView, error) {
	d := &r.Definition
	now := s.now()
	if r.State != Published || r.StartTime().After(now) || !d.EndAt.After(now) || len(d.Texts) == 0 {
		return nil, ErrNotFound
	}
	// 先核对生效事实和冻结名单。仅有审批修订时，直读和标读都不能绕过生效工作。
	read, err := s.repo.ReadAt(ctx, a, r)
	if err != nil {
		return nil, err
	}
	if _, err := s.auth.Check(ctx, a.TenantID, r.Grants); err != nil {
		if errors.Is(err, ErrDenied) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if err := s.audience(ctx, a, r); err != nil {
		return nil, err
	}
	text := d.Texts[0]
	langs, err := languages(locale, "", text.Locale)
	if err != nil {
		return nil, err
	}
	for _, tag := range langs {
		i := slices.IndexFunc(d.Texts, func(t AnnouncementText) bool { return t.Locale == tag })
		if i >= 0 {
			text = d.Texts[i]
			break
		}
	}
	if !s.now().Before(d.EndAt) {
		return nil, ErrNotFound
	}
	if !leases.valid() {
		return nil, ErrUnavailable
	}
	return &AnnouncementView{
		Reference: r.Reference, AnnouncementText: text, StartAt: r.StartTime(), EndAt: d.EndAt,
		CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt, ReadAt: read,
	}, nil
}

// Announcement 同时要求命中已冻结受众和当前仍获准的选择器。
func (s *System) Announcement(ctx context.Context, a Actor, id uuid.UUID) (*AnnouncementView, error) {
	r, err := s.repo.Resource(ctx, a.TenantID, Announcement, Reference{ID: id})
	if err != nil {
		return nil, err
	}
	p, err := s.repo.Preference(ctx, a)
	if err != nil {
		return nil, err
	}
	return s.visible(ctx, a, r, p.Locale)
}

// Announcements 返回本人按时段可读的共享公告，全租户公告不展开用户。
func (s *System) Announcements(ctx context.Context, a Actor, p Page) ([]*AnnouncementView, error) {
	if p.Filter != "" {
		return nil, errorx.InvalidField("filter", "不支持公告过滤字段")
	}
	records, err := s.repo.Announcements(ctx, a, s.now())
	if err != nil {
		return nil, err
	}
	pref, err := s.repo.Preference(ctx, a)
	if err != nil {
		return nil, err
	}
	out := make([]*AnnouncementView, 0, min(len(records), p.Limit))
	for _, r := range records {
		if !p.includes(r.CreatedAt, r.ID) {
			continue
		}
		ann, err := s.visible(ctx, a, r, pref.Locale)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, ann)
		if len(out) >= p.Limit {
			break
		}
	}
	return out, nil
}

func (p Page) includes(at time.Time, id uuid.UUID) bool {
	if !p.Start.IsZero() && at.Before(p.Start) || !p.End.IsZero() && !at.Before(p.End) {
		return false
	}
	return p.Before.IsZero() || at.Before(p.Before) || at.Equal(p.Before) && id.String() < p.LastID.String()
}

// MarkAnnouncement 对可见公告追加唯一的本人阅读标记。幂等回放也不能读取已撤回的内容。
func (s *System) MarkAnnouncement(ctx context.Context, call *Call, id uuid.UUID) (*AnnouncementView, error) {
	a := call.Actor
	r, err := s.repo.Resource(ctx, a.TenantID, Announcement, Reference{ID: id})
	if err != nil {
		return nil, err
	}
	pref, err := s.repo.Preference(ctx, a)
	if err != nil {
		return nil, err
	}
	ctx, leases := beginChecks(ctx)
	item, err := s.announcementView(ctx, a, r, pref.Locale, leases)
	if err != nil {
		return nil, err
	}
	result, err := s.mutate(ctx, call, func(context.Context) (commit, error) {
		return func(ctx context.Context) (*Change, error) {
			if err := s.repo.Current(ctx, a.TenantID, []*Resource{r}); err != nil {
				return nil, err
			}
			now := s.now()
			if !now.Before(item.EndAt) {
				return nil, ErrNotFound
			}
			if !leases.valid() {
				return nil, ErrUnavailable
			}
			read, err := s.repo.MarkAnnouncement(ctx, a, id, now)
			if err != nil {
				return nil, err
			}
			if !leases.valid() {
				return nil, ErrUnavailable
			}
			item.ReadAt = read
			return &Change{
				Entity: "announcement", Action: "read", Name: id.String(),
				Announcement: item,
			}, nil
		}, nil
	})
	if err != nil {
		return nil, err
	}
	return result.Announcement, nil
}

// StartTime 在未指定时间时以批准时刻为准，无需改动原候选的审批摘要。
func (r *Resource) StartTime() time.Time {
	if r.Definition.StartAt.IsZero() {
		return r.ApprovedAt
	}
	return r.Definition.StartAt
}
