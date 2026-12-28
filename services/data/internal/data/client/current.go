package client

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// CurrentTargets 以 data 服务身份核验范围。用户文本不能进入 device 的检索表达式。
func (d Devices) CurrentTargets(ctx context.Context, a query.Actor, s query.Selection) (query.TargetPage, error) {
	if !a.Scope.RequireCurrent {
		return query.TargetPage{}, biz.ErrPermissionDenied
	}
	req := &devicev1.ResolveDeviceTargetsRequest{
		TenantId: a.TenantID.String(), PageSize: 1000, RequireCurrentScope: true,
		Scope: &devicev1.TargetScope{
			DataScope:     iamv1.DataScope(a.Scope.DataScope),
			DepartmentIds: a.Scope.DepartmentIDs, Creator: a.Scope.Creator,
		},
		ExpectedOrgTreeVersion: a.Scope.OrgTreeVersion, IncludeConnectivity: s.Connectivity,
	}
	if s.Enumerate {
		if err := enumerate(req, s); err != nil {
			return query.TargetPage{}, err
		}
	} else {
		ids := make([]string, len(s.IDs))
		for i, id := range s.IDs {
			ids[i] = id.String()
		}
		req.Target = &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{DeviceIds: ids}}
	}
	resp, err := d.RPC.ResolveDeviceTargets(principal.WithToken(ctx, ""), req)
	if err != nil {
		return query.TargetPage{}, fmt.Errorf("device: 强复核目标: %w", err)
	}
	return currentPage(resp, s, int(req.PageSize))
}

func enumerate(req *devicev1.ResolveDeviceTargetsRequest, s query.Selection) error {
	if s.PageSize < 1 || s.PageSize > 1000 || s.Connectivity || len(s.IDs) > 0 {
		return biz.ErrPermissionDenied
	}
	req.PageSize = int32(s.PageSize)
	req.PageToken = s.PageToken
	filter := "state = STATE_DISABLED OR state != STATE_DISABLED"
	if s.ProductKey != "" {
		if ok, _ := regexp.MatchString("^[a-zA-Z0-9_-]{1,64}$", s.ProductKey); !ok {
			return biz.ErrUnavailable
		}
		filter = fmt.Sprintf("product_key = %q", s.ProductKey)
	}
	req.Target = &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: filter}
	return nil
}

func currentPage(resp *devicev1.ResolveDeviceTargetsResponse, s query.Selection, limit int) (query.TargetPage, error) {
	if resp == nil || len(resp.Targets) > limit || resp.ExcludedCount < 0 {
		return query.TargetPage{}, biz.ErrUnavailable
	}
	if !s.Enumerate && (resp.NextPageToken != "" || len(resp.Targets)+int(resp.ExcludedCount) != len(s.IDs)) {
		return query.TargetPage{}, biz.ErrUnavailable
	}
	allowed := make(map[uuid.UUID]bool, len(s.IDs))
	for _, id := range s.IDs {
		allowed[id] = true
	}
	out := query.TargetPage{Items: make([]query.Device, len(resp.Targets)), Next: resp.NextPageToken}
	for i, t := range resp.Targets {
		item, err := deviceInfo(t, s.Connectivity)
		if err != nil || allowed[item.DeviceID] == s.Enumerate {
			return query.TargetPage{}, biz.ErrUnavailable
		}
		allowed[item.DeviceID] = s.Enumerate
		out.Items[i] = item
	}
	return out, nil
}

func readConnection(d *query.Device, c *devicev1.DeviceConnectivity) bool {
	if c == nil {
		return false
	}
	if c.State == devicev1.DeviceConnectivity_STATE_UNSPECIFIED {
		return c.Epoch == 0 && c.ChangeTime == nil
	}
	if c.Epoch <= 0 || !c.GetChangeTime().IsValid() {
		return false
	}
	d.ChangedAt = c.ChangeTime.AsTime().UTC().Truncate(time.Millisecond)
	d.Epoch = c.Epoch
	switch c.State {
	case devicev1.DeviceConnectivity_STATE_ONLINE:
		d.Rank = 1
	case devicev1.DeviceConnectivity_STATE_SLEEPING:
		d.Rank = 2
	case devicev1.DeviceConnectivity_STATE_OFFLINE:
		d.Rank = 3
	default:
		return false
	}
	return true
}

func deviceInfo(t *devicev1.DeviceTarget, connectivity bool) (query.Device, error) {
	id, e1 := idgen.Parse(t.GetDeviceId())
	pid, e2 := idgen.Parse(t.GetProductId())
	if e1 != nil || e2 != nil || id == uuid.Nil || pid == uuid.Nil ||
		t.Disabled == nil || !t.GetCreateTime().IsValid() {
		return query.Device{}, biz.ErrUnavailable
	}

	item := query.Device{
		Target:    query.Target{DeviceID: id, ProductID: pid},
		CreatedAt: t.CreateTime.AsTime().UTC().Truncate(time.Millisecond), Disabled: t.GetDisabled(),
	}
	if connectivity && !readConnection(&item, t.Connectivity) {
		return query.Device{}, biz.ErrUnavailable
	}
	return item, nil
}
