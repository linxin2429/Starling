package iamclient

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
	"uuid"

	"buf.build/go/protovalidate"
	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/quota"
)

const (
	quotaPageSize    = 100
	quotaWait        = 20 * time.Millisecond
	quotaNegativeTTL = 30 * time.Second
)

// BatchGetTenantQuotas 以服务身份读取主库，不走限额缓存。全租户采样应直接分页调用，
// 避免在线租户的条目被淘汰。响应只允许省略不存在的租户，结果按 tenant_id 关联。
func (c *Client) BatchGetTenantQuotas(ctx context.Context, req *iamv1.BatchGetTenantQuotasRequest,
) (*iamv1.BatchGetTenantQuotasResponse, error) {
	resp, err := c.quotaPage(ctx, req)
	if err != nil {
		return nil, err
	}
	for _, row := range resp.GetQuotas() {
		if protovalidate.Validate(row) != nil || quota.ValidatePlan(row.GetQuotas()) != nil {
			return nil, errorx.Unavailable(errorx.ReasonUnavailable, "限额响应不完整或不合法")
		}
	}
	return resp, nil
}

// quotaPage 核对租户集合。采样用的直读要求整页完整，缓存回源按租户独立核对行内容。
func (c *Client) quotaPage(ctx context.Context, req *iamv1.BatchGetTenantQuotasRequest,
) (*iamv1.BatchGetTenantQuotasResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil || protovalidate.Validate(req) != nil {
		return nil, errorx.InvalidField("tenant_ids", "限额查询需要 1 至 100 个不同的租户 ID")
	}
	pending := make(map[string]bool, len(req.GetTenantIds()))
	for _, id := range req.GetTenantIds() {
		parsed, err := uuid.Parse(id)
		if err != nil || parsed == uuid.Nil() || parsed.String() != id {
			return nil, errorx.InvalidField("tenant_ids", "租户 ID 必须为非零的规范 UUID")
		}
		pending[id] = true
	}
	ctx, cancel := context.WithTimeout(asService(ctx), 3*time.Second)
	defer cancel()
	ctx, span := otel.Tracer("iot/pkg/iamclient").Start(ctx, "iamclient.quota.fetch")
	defer span.End()
	resp, err := c.rpc.BatchGetTenantQuotas(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if resp == nil || len(resp.GetQuotas()) > len(pending) {
		return nil, errorx.Unavailable(errorx.ReasonUnavailable, "限额响应格式无效")
	}
	for _, row := range resp.GetQuotas() {
		if !pending[row.GetTenantId()] {
			return nil, errorx.Unavailable(errorx.ReasonUnavailable, "限额响应租户重复或不在请求范围内")
		}
		delete(pending, row.GetTenantId())
	}
	return resp, nil
}

// Name 实现 app.Component。
func (*QuotaCache) Name() string { return "iam-quota-cache" }

// Run 以批量查询处理 Peek 异步刷新。每页最多等待 20 毫秒或积满 100 个租户，
// 同时最多八页在途。服务退出时等待已开始的读取响应取消。
func (c *QuotaCache) Run(ctx context.Context) error {
	var g errgroup.Group
	g.SetLimit(8)
	for ctx.Err() == nil {
		ids := c.nextPage(ctx)
		if len(ids) == 0 {
			break
		}
		// 取得并发名额后再占用各租户的在途槽位。等待名额期间，Get 仍可独立回源。
		g.Go(func() error {
			c.refresh(ctx, c.claimPage(ctx, ids))
			return nil
		})
	}
	return g.Wait()
}

func (c *QuotaCache) claimPage(ctx context.Context, ids []uuid.UUID) []*quotaLoad {
	c.mu.Lock()
	defer c.mu.Unlock()
	loads := make([]*quotaLoad, 0, len(ids))
	for _, id := range ids {
		delete(c.queued, id)
		if ctx.Err() != nil {
			continue
		}
		// 排队期间 Get 可能已经刷新该租户。
		if _, load, leader := c.begin(id); leader {
			loads = append(loads, load)
		}
	}
	return loads
}

func (c *QuotaCache) nextPage(ctx context.Context) []uuid.UUID {
	ids := make([]uuid.UUID, 0, quotaPageSize)
	select {
	case <-ctx.Done():
		return nil
	case id := <-c.queue:
		ids = append(ids, id)
	}
	timer := c.clk.NewTimer(quotaWait)
	defer timer.Stop()
	for len(ids) < quotaPageSize {
		select {
		case <-ctx.Done():
			return ids
		case <-timer.C():
			return ids
		case id := <-c.queue:
			ids = append(ids, id)
		}
	}
	return ids
}

func (c *QuotaCache) refresh(ctx context.Context, loads []*quotaLoad) {
	for attempt := 0; len(loads) > 0; attempt++ {
		req := &iamv1.BatchGetTenantQuotasRequest{TenantIds: make([]string, len(loads))}
		for i, load := range loads {
			req.TenantIds[i] = load.tenant.String()
		}
		resp, err := c.client.quotaPage(ctx, req)
		items := make(map[string]*iamv1.TenantQuota, len(resp.GetQuotas()))
		for _, row := range resp.GetQuotas() {
			items[row.GetTenantId()] = row
		}
		// 只有首次读到版本倒退的租户再读一次，其余等待者立即返回。
		retry := loads[:0]
		for i, load := range loads {
			row := items[req.GetTenantIds()[i]]
			result, label := c.outcome(load.before, row, err)
			if attempt == 0 && label == "regressed" {
				retry = append(retry, load)
				continue
			}
			// 调用方预算用尽也是一次回源失败，保留旧值和退避。显式取消才允许等待者立即重试。
			c.finish(load, result, label, errors.Is(ctx.Err(), context.Canceled))
		}
		loads = retry
	}
}

func (c *QuotaCache) finish(load *quotaLoad, result quotaEntry, label string, aborted bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.active, load.tenant)
	defer close(load.done)
	if aborted {
		load.aborted = true
		return
	}
	result.generation = load.generation
	result.observed = max(result.value.Revision, load.observed)
	if load.before.observed != load.observed {
		result.until = time.Time{}
	}
	if label == "regressed" {
		// 即使确认期间出现新广播，也要在保留过期标记的同时改用恢复后的版本。
		result.observed = result.value.Revision
	}
	c.entries.Add(load.tenant, &result)
	load.result = result
	c.lookups.WithLabelValues(label).Inc()
}

func (c *QuotaCache) outcome(before quotaEntry, row *iamv1.TenantQuota, err error) (quotaEntry, string) {
	now := c.clk.Now()
	if err != nil {
		return failedQuota(before, now, err)
	}
	if row == nil {
		return quotaEntry{
			err:   errorx.NotFound(errorx.ReasonNotFound, "租户不存在"),
			until: now.Add(quotaNegativeTTL),
		}, "missing"
	}
	if err := protovalidate.Validate(row); err != nil {
		return failedQuota(before, now, err)
	}
	q := Quotas{Plan: row.GetPlan(), Revision: row.GetRevision(), limits: make(map[string]int64, len(c.keys))}
	for _, key := range c.keys {
		n := row.GetQuotas()[key]
		if err := quota.Validate(key, n); err != nil {
			return failedQuota(before, now, err)
		}
		q.limits[key] = n
	}
	label := "refresh"
	if q.Revision < before.value.Revision {
		label = "regressed"
	}
	jitter := rand.N(c.ttl/5) - c.ttl/10 //nolint:gosec // 只用于错开复核时刻。
	return quotaEntry{value: q, until: now.Add(c.ttl + jitter)}, label
}

func failedQuota(before quotaEntry, now time.Time, cause error) (quotaEntry, string) {
	delay := min(30*time.Second, max(time.Second, 2*before.delay))
	next := quotaEntry{value: before.value, until: now.Add(delay), delay: delay}
	if before.value.Revision > 0 {
		return next, "stale"
	}
	next.err = errorx.Unavailable(errorx.ReasonUnavailable, "租户限额暂不可用").WithCause(cause)
	return next, "missing"
}
