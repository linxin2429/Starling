package deviceclient

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
)

// scopePrefix 只在读完全部分量后提升 complete；跨页保留未完成事务的下一行位置。
type scopePrefix struct {
	complete       int64
	ordinal, count int32
	at             time.Time
}

func (p *scopePrefix) advance(c *devicev1.RuleScopeChange) error {
	if c.GetScopeSeq() != p.complete+1 || c.GetPartCount() <= 0 || c.GetOrdinal() != p.ordinal ||
		!c.GetChangedAt().IsValid() || !validImages(c.GetBefore(), c.GetAfter()) {
		return scopeGap()
	}
	at := c.GetChangedAt().AsTime()
	if p.ordinal == 0 {
		if !p.at.IsZero() && !at.After(p.at) {
			return scopeGap()
		}
		p.at, p.count = at, c.GetPartCount()
	} else if !p.at.Equal(at) || p.count != c.GetPartCount() {
		return scopeGap()
	}
	p.ordinal++
	if p.ordinal == p.count {
		p.complete++
		p.ordinal = 0
	}
	return nil
}

func validImages(before, after *devicev1.RuleScopeRow) bool {
	b, bk := scopeKey(before)
	a, ak := scopeKey(after)
	switch {
	case before == nil:
		return a != 0
	case after == nil:
		return b != 0
	case b == 0 || b != a || bk != ak:
		return false
	case a == sectionDevice:
		return after.GetDevice().GetRevision() > before.GetDevice().GetRevision()
	default:
		return a == sectionGroup && after.GetGroup().GetRevision() > before.GetGroup().GetRevision()
	}
}

// Apply 按原始顺序应用一个或多个完整事务。先检查整个区间，损坏或不连续时不改变已有投影。
// 同一设备移出再重入时调用方须按原始 changes 持久化每一次成员段变更。
func (s *RuleScope) Apply(changes []*devicev1.RuleScopeChange) error {
	p := scopePrefix{complete: s.Seq}
	for _, change := range changes {
		if err := p.advance(change); err != nil {
			return err
		}
	}
	if p.ordinal != 0 || s.Devices == nil || s.Groups == nil || s.Membership == nil {
		return scopeGap()
	}
	for _, change := range changes {
		if after := change.GetAfter(); after != nil {
			s.put(after)
		} else {
			s.remove(change.GetBefore())
		}
	}
	s.Seq = p.complete
	return nil
}

func (c *Client) changePage(ctx context.Context, req *devicev1.ListRuleScopeChangesRequest) (
	*devicev1.ListRuleScopeChangesResponse, error,
) {
	ctx, cancel := serviceContext(ctx)
	defer cancel()
	page, err := c.rpc.ListRuleScopeChanges(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("追赶设备目录: %w", err)
	}
	return page, nil
}

// ScopeChanges 固定第一份主库快照的上界，逐页校验并返回原序变更与完整上界。
// 缺页或同一事务的分量未收齐时不返回局部变更。
func (c *Client) ScopeChanges(ctx context.Context, tenantID string, afterSeq int64) (
	[]*devicev1.RuleScopeChange, int64, error,
) {
	req := &devicev1.ListRuleScopeChangesRequest{TenantId: tenantID, AfterSeq: afterSeq}
	var changes []*devicev1.RuleScopeChange
	p := scopePrefix{complete: afterSeq}
	remaining := scopeTransferBytes
	var head int64
	for {
		page, err := c.changePage(ctx, req)
		if err != nil {
			return nil, 0, err
		}
		size := proto.Size(page)
		remaining -= size
		if remaining < 0 || size > scopePageBytes || !validSequencePage(page, req, head) {
			return nil, 0, scopeGap()
		}
		head = page.GetHeadSeq()
		for _, change := range page.GetChanges() {
			if err := p.advance(change); err != nil {
				return nil, 0, err
			}
		}
		changes = append(changes, page.GetChanges()...)
		if page.GetNextPageToken() == "" {
			if p.ordinal != 0 || p.complete != page.GetThroughSeq() {
				return nil, 0, scopeGap()
			}
			return changes, p.complete, nil
		}
		if p.complete >= page.GetThroughSeq() || len(page.GetChanges()) == 0 {
			return nil, 0, scopeGap()
		}
		req = &devicev1.ListRuleScopeChangesRequest{
			TenantId: tenantID, AfterSeq: afterSeq, ThroughSeq: page.GetThroughSeq(),
			PageToken: page.GetNextPageToken(),
		}
	}
}

func validSequencePage(page *devicev1.ListRuleScopeChangesResponse,
	req *devicev1.ListRuleScopeChangesRequest, head int64,
) bool {
	return page != nil && page.GetFloorSeq() >= 0 && page.GetFloorSeq() <= req.GetAfterSeq() &&
		page.GetThroughSeq() >= req.GetAfterSeq() && page.GetHeadSeq() >= page.GetThroughSeq() &&
		page.GetHeadSeq() >= head && len(page.GetChanges()) <= 256 &&
		(req.GetPageToken() == "" || (req.GetThroughSeq() == page.GetThroughSeq() &&
			req.GetPageToken() != page.GetNextPageToken()))
}
