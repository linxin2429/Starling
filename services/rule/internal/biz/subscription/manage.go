package subscription

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// Edit 只包含本次允许管理者提出的变更及其预览确认。
type Edit struct {
	Sub        Subscription
	Group      Group
	Mask       []string
	Seek       Seek
	Digest     Hash
	AcceptLoss bool
}

func (a Actor) valid(k Key) bool {
	if a.Tenant != k.Tenant || !validID(a.Tenant) || !validID(a.ID) {
		return false
	}
	if a.App {
		return !a.Restricted && validID(a.KeyRef) && a.AppRevision > 0
	}
	return a.KeyRef == "" && a.AppRevision == 0
}

// Read 获取管理所需的同一时点快照。消费应用只允许通过 Stats 方法取得自己的进度。
func (s *Service) Read(ctx context.Context, actor Actor, q Query) (*Snapshot, error) {
	if !actor.valid(q.Key) || actor.App {
		return nil, ErrDenied
	}
	st, err := s.db.Get(ctx, q)
	if err != nil {
		return nil, err
	}
	if actor.Restricted && (st.Sub.Creator != actor.ID || (q.Key.Group != "" && st.Group.Creator != actor.ID)) {
		return nil, ErrNotFound
	}
	return st, nil
}

// List 在计算总数和分页前绑定租户、父资源和主体的可见范围。
func (s *Service) List(ctx context.Context, actor Actor, q ListQuery) (Page, error) {
	if actor.App || !actor.valid(q.Key) {
		return Page{}, ErrDenied
	}
	if q.Limit <= 0 || q.Limit > 501 || q.Offset < 0 || q.Offset > 10000 {
		return Page{}, ErrInvalid
	}
	if q.Kind == "gaps" && (!q.Start.Before(q.End) || q.End.Sub(q.Start) > 24*time.Hour || q.Limit > 101) {
		return Page{}, ErrInvalid
	}
	if actor.Restricted {
		q.Creator = actor.ID
	}
	if q.Key.Subscription != "" {
		if _, err := s.Read(ctx, actor, Query{Key: q.Key, Method: "get"}); err != nil {
			return Page{}, err
		}
	}
	return s.db.List(ctx, q)
}

// Manage 将权限上界和持久化的配置变更绑定。启用前强校验源权限，锁内核对修订。
func (s *Service) Manage(ctx context.Context, cmd Command, e Edit) (reply Reply, err error) {
	if cmd.Method == "seek" || cmd.Method == "resume" {
		defer func() { s.observe(ctx, cmd.Method, err) }()
	}
	if !s.allowedManager(&cmd) {
		return Reply{}, ErrDenied
	}
	var enable Permit
	switch cmd.Method {
	case "enable":
		enable, err = s.activation(ctx, cmd)
		if err != nil {
			return Reply{}, err
		}
	case "update_subscription":
		if slices.Contains(e.Mask, "max_messages") {
			cmd.Retention.Count = e.Sub.Retention.Count
		}
		if slices.Contains(e.Mask, "retention_duration") {
			cmd.Retention.Duration = e.Sub.Retention.Duration
		}
	case "seek":
		cmd.Reason = e.Seek.Reason
		cmd.Target = e.Seek.Target
	}
	cmd.Reason = strings.TrimSpace(cmd.Reason)
	return s.db.Commit(ctx, cmd, func(st *Snapshot) (Reply, error) {
		if !s.gate.manage(&cmd) {
			return Reply{}, ErrDenied
		}
		now := s.now()
		switch cmd.Method {
		case "create_subscription", "update_subscription", "delete_subscription", "enable", "disable":
			return st.changeSubscription(cmd, e, enable, now)
		default:
			return st.changeGroup(cmd, e, now)
		}
	})
}

func (s *Service) activation(ctx context.Context, cmd Command) (Permit, error) {
	st, err := s.Read(ctx, cmd.Actor, cmd.Query)
	if err != nil {
		return Permit{}, err
	}
	permit, err := s.auth.Check(ctx, cmd.Actor, st.Sub.Permissions("rule:subscription:enable"))
	if err != nil {
		return Permit{}, err
	}
	if !cmd.Actor.accepts(permit.Actor) {
		return Permit{}, ErrDenied
	}
	return permit, nil
}

func (s *Snapshot) changeSubscription(cmd Command, e Edit, permit Permit, now time.Time) (Reply, error) {
	sub := &s.Sub
	if cmd.Method == "create_subscription" {
		*sub = e.Sub
		sub.Defaults()
		sub.ID, sub.Creator = idgen.NewV7At(now).String(), cmd.Actor.ID
		sub.Created, sub.Updated, sub.Revision = now, now, 1
		sub.Enabled, sub.Owner = false, Actor{}
		s.Head = Head{Floor: 1, Earliest: 1}
		return Reply{Sub: *sub}, sub.Validate()
	}
	if cmd.Revision != sub.Revision || cmd.Revision <= 0 {
		return Reply{}, ErrConflict
	}
	switch cmd.Method {
	case "update_subscription":
		if err := s.patchSubscription(cmd, e); err != nil {
			return Reply{}, err
		}
	case "enable":
		if sub.Enabled {
			return Reply{Sub: *sub}, nil
		}
		if !permit.Current() || !permit.Actor.Epochs.Valid() {
			return Reply{}, ErrUnavailable
		}
		sub.Enabled, sub.Owner = true, permit.Actor
	case "disable":
		if !sub.Enabled {
			return Reply{Sub: *sub}, nil
		}
		sub.Enabled = false
	case "delete_subscription":
		if !s.subscriptionRemovable() {
			return Reply{}, ErrReferenced
		}
	default:
		return Reply{}, ErrInvalid
	}
	sub.Revision++
	sub.Updated = now
	return Reply{Sub: *sub}, nil
}

func (s *Snapshot) patchSubscription(cmd Command, e Edit) error {
	old := s.Sub.Retention
	for _, path := range e.Mask {
		switch path {
		case "display_name":
			s.Sub.DisplayName = e.Sub.DisplayName
		case "retention_duration":
			s.Sub.Retention.Duration = e.Sub.Retention.Duration
		case "max_messages":
			s.Sub.Retention.Count = e.Sub.Retention.Count
		default:
			return ErrInvalid
		}
	}
	if err := s.Sub.Validate(); err != nil {
		return err
	}
	if !s.Sub.Retention.Reduced(old) {
		return nil
	}
	if cmd.Reason == "" || !e.AcceptLoss {
		return ErrInvalid
	}
	preview, err := s.PreviewRetention(s.Sub.Retention)
	if err != nil {
		return err
	}
	if preview.Digest != e.Digest {
		return ErrConflict
	}
	s.Head.Floor = s.Sub.Retention.Floor(s.Head)
	return nil
}

func (s *Snapshot) changeGroup(cmd Command, e Edit, now time.Time) (Reply, error) {
	g := &s.Group
	if cmd.Method == "create_group" {
		return s.createGroup(cmd, e, now)
	}
	if cmd.Revision <= 0 || cmd.Revision != g.Revision {
		return Reply{}, ErrConflict
	}
	switch cmd.Method {
	case "update_group":
		if err := s.patchGroup(e, now); err != nil {
			return Reply{}, err
		}
	case "pause":
		if g.Paused {
			return Reply{View: s.View()}, nil
		}
		g.Paused = true
	case "resume":
		if !g.Paused {
			return Reply{View: s.View()}, nil
		}
		s.Resume()
	case "seek":
		e.Seek.Reason = cmd.Reason
		if err := s.Reposition(e.Seek, now); err != nil {
			return Reply{}, err
		}
	case "delete_group":
		if !s.groupRemovable(now) {
			return Reply{}, ErrReferenced
		}
	default:
		return Reply{}, ErrInvalid
	}
	g.Revision++
	g.Updated = now
	return Reply{View: s.View()}, nil
}

func (s *Snapshot) patchGroup(e Edit, now time.Time) error {
	g := &s.Group
	for _, path := range e.Mask {
		switch path {
		case "display_name":
			g.DisplayName = e.Group.DisplayName
		case "apps":
			apps := slices.Clone(e.Group.Apps)
			slices.Sort(apps)
			s.ReplaceACL(apps, now)
		case "lease_duration":
			g.Lease = e.Group.Lease
		case "max_inflight":
			g.Window = e.Group.Window
		default:
			return ErrInvalid
		}
	}
	return g.Validate()
}

func (s *Snapshot) subscriptionRemovable() bool {
	return !s.Sub.Enabled && s.Count == 0 && s.References == 0
}

func (s *Snapshot) groupRemovable(now time.Time) bool {
	return s.Group.Paused && s.Group.Committed == s.Head.Tail && len(s.Gaps) == 0 && s.Describe(now).Inflight == 0
}

func (s *Snapshot) createGroup(cmd Command, e Edit, now time.Time) (Reply, error) {
	g := &s.Group

	if s.Count >= MaxGroups {
		return Reply{}, ErrQuota
	}
	*g = e.Group
	g.Creator = cmd.Actor.ID
	if err := g.Initialize(s.Head, now); err != nil {
		return Reply{}, err
	}
	return Reply{View: s.View()}, nil
}

func (s *Service) allowedManager(cmd *Command) bool {
	return s.gate.manage(cmd) && !cmd.Actor.App && !cmd.Actor.Restricted && cmd.Actor.valid(cmd.Key)
}
