package biz

import (
	"context"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

// RecipientLookup 指定当前解析需要的字段，不含本人地址明文。
type RecipientLookup struct {
	UserID      uuid.UUID
	Field, Kind string
	AddressHash []byte
}

// LocalRecipient 对应同一租户快照的偏好、仍有效的地址持有证明和拒收状态。
type LocalRecipient struct {
	Preference *Preference
	Proof      *Challenge
	Denied     bool
}

// 每个待办最多并发八次。只并发独立的外部核对，事务与合并判定始终由调用方串行提交。
func parallel(ctx context.Context, n int, fn func(context.Context, int) error) error {
	if n == 1 {
		return fn(ctx, 0)
	}
	workers, sub := errgroup.WithContext(ctx)
	workers.SetLimit(8)
	for i := range n {
		if sub.Err() != nil {
			break
		}
		workers.Go(func() error {
			if err := sub.Err(); err != nil {
				return err
			}
			return fn(sub, i)
		})
	}
	if err := workers.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func (s *System) planTargets(ctx context.Context, t uuid.UUID, n *Notification,
	snap *Snapshot, items []candidate,
) ([]*Target, error) {
	out := make([]*Target, len(items))
	lookups := make([]RecipientLookup, len(items))
	for i, c := range items {
		c.ID = s.ids.New()
		out[i] = c.Target
		if c.State == Processing {
			lookups[i] = RecipientLookup{
				UserID: c.Recipient.UserID, Field: addressType(c.Protocol),
				Kind: channelGroup(c.Protocol), AddressHash: c.Recipient.AddressHash,
			}
		}
	}
	if len(items) > 1 {
		locals, err := s.repo.RecipientsForPlan(ctx, t, lookups)
		if err != nil {
			return nil, err
		}
		if len(locals) != len(items) {
			return nil, ErrIntegrity
		}
		for i := range items {
			items[i].local = &locals[i]
		}
	}
	err := parallel(ctx, len(items), func(ctx context.Context, i int) error {
		item := items[i]
		if item.State != Processing {
			return nil
		}
		check, err := s.planTarget(ctx, t, n, snap, item)
		if err != nil {
			return err
		}
		item.DueAt = check.Due
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
