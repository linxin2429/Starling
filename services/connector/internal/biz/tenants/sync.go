package tenants

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// 每一页按版本取大。只保留需要踢线的租户，已完成页允许之后从头重试。
// 合并失败时不更新首次对账标志，也不能删掉本来已存在的标志。
func (c *Cache) reconcile(ctx context.Context, allNodes bool) error {
	var token string
	var last uuid.UUID
	var suspended []uuid.UUID
	for {
		page, next, err := c.source.List(ctx, token)
		if err != nil {
			return fmt.Errorf("读取租户快照: %w", err)
		}
		last, err = advance(last, page, token, next)
		if err != nil {
			return err
		}
		// 权威快照允许跨过任意版本差值，普通事件必须走 Apply。
		merged, err := c.registry.MergeTenants(ctx, page, 0)
		if err != nil {
			return fmt.Errorf("持久化租户快照: %w", err)
		}
		if len(merged) != len(page) {
			return errors.New("租户快照合并条数不符")
		}
		for _, m := range merged {
			if !m.Enabled {
				suspended = append(suspended, m.ID)
			}
		}
		if next == "" {
			break
		}
		token = next
	}
	if err := c.registry.MarkSynced(ctx, c.clock.Now()); err != nil {
		return fmt.Errorf("持久化租户对账标志: %w", err)
	}
	c.Invalidate()
	return c.disconnect(ctx, suspended, allNodes)
}

// 对页内、跨页顺序同时校验，避免损坏的游标反复返回已合并的租户。
func advance(last uuid.UUID, page []biz.Tenant, token, next string) (uuid.UUID, error) {
	if next != "" && (next == token || len(page) == 0) {
		return uuid.Nil, errors.New("租户快照游标无进展")
	}
	for _, t := range page {
		if bytes.Compare(t.ID[:], last[:]) <= 0 {
			return uuid.Nil, errors.New("租户快照未按 ID 严格递增")
		}
		last = t.ID
	}
	return last, nil
}

// 单次通知可以等待多个节点应答。限制同时处理的租户数，单个失败不阻断其他租户的处置。
func (c *Cache) disconnect(ctx context.Context, suspended []uuid.UUID, allNodes bool) error {
	var group errgroup.Group
	group.SetLimit(8)
	for _, id := range suspended {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error { return c.kick(ctx, id, allNodes) })
	}
	return errors.Join(group.Wait(), ctx.Err())
}
