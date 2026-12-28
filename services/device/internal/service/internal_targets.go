package service

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 设备集合解析的分页令牌（设计第 6.11 节）：令牌绑定集合名、租户、目标（种类与规范形式）与范围快照，任一不同返回
// INVALID_ARGUMENT。位置按目标种类编码：DSL 目标与动态分组为键集 [created_at, id]，静态分组为键集 [device_id]，
// ID 与名称列表为下标（offset）。

// targetsCollection 是设备集合解析令牌摘要的集合名（与 ListDevices 的令牌区分）。
const targetsCollection = "deviceTargets"

// 目标种类在令牌摘要中的标识。
const (
	targetKindFilter = "filter"
	targetKindGroup  = "group"
	targetKindIDs    = "device_ids"
	targetKindNames  = "device_names"
)

// snapshotFromProto 把请求中的范围快照转换为 biz.ScopeSnapshot（取值由 protovalidate 校验，数值与 principal.DataScope 一致）。
// 部门 ID 规范化为小写的 UUID 标准形式：protovalidate 的 uuid 规则接受大写、unique 按原字符串比较，不规范化时设备身份
// （按字符串比较部门）与设备集合（按 UUID 比较）对同一快照的判定会不同；规范化后重复的部门返回 INVALID_ARGUMENT。
func snapshotFromProto(s *devicev1.TargetScope) (biz.ScopeSnapshot, error) {
	orgs, err := canonicalUUIDs(s.GetDepartmentIds(), "scope.department_ids")
	if err != nil {
		return biz.ScopeSnapshot{}, err
	}
	out := biz.ScopeSnapshot{DataScope: principal.DataScope(s.GetDataScope()), Creator: s.GetCreator()}
	for _, id := range orgs {
		out.DepartmentIDs = append(out.DepartmentIDs, id.String())
	}
	return out, nil
}

// canonicalUUIDs 解析 UUID 列表并按解析结果去重核对：非法或与前面的条目指向同一 UUID（大小写不同的写法）时返回
// INVALID_ARGUMENT（field.<field>[i]），与 proto 的 unique 约定一致。
func canonicalUUIDs(raw []string, field string) ([]uuid.UUID, error) {
	out := make([]uuid.UUID, 0, len(raw))
	seen := make(map[uuid.UUID]struct{}, len(raw))
	for i, s := range raw {
		id, err := uuid.Parse(s)
		if err != nil {
			return nil, biz.InvalidField(fmt.Sprintf("%s[%d]", field, i), "须为 UUID")
		}
		if _, dup := seen[id]; dup {
			return nil, biz.InvalidField(fmt.Sprintf("%s[%d]", field, i), "与前面的条目重复（UUID 不区分大小写）")
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}

// snapshotHash 返回范围快照在令牌摘要中的部分：范围、排序后的部门与发起者。
func snapshotHash(s biz.ScopeSnapshot) []string {
	orgs := slices.Clone(s.DepartmentIDs)
	slices.Sort(orgs)
	return []string{strconv.Itoa(int(s.DataScope)), strings.Join(orgs, ","), s.Creator}
}

// targetsFromProto 把请求的目标转换为 biz 输入，并返回目标在令牌摘要中的部分（种类与规范形式）。
func (s *InternalService) targetsFromProto(req *devicev1.ResolveDeviceTargetsRequest, in *biz.TargetsInput,
) ([]string, error) {
	switch t := req.GetTarget().(type) {
	case *devicev1.ResolveDeviceTargetsRequest_Filter:
		f, err := s.targets.ParseFilter(t.Filter)
		if err != nil {
			return nil, filterError(err)
		}
		in.Kind, in.Filter = biz.TargetFilter, f
		return []string{targetKindFilter, f.String()}, nil
	case *devicev1.ResolveDeviceTargetsRequest_Group:
		id, err := groupParseName(t.Group)
		if err != nil {
			return nil, err
		}
		in.Kind, in.GroupID = biz.TargetGroup, id
		return []string{targetKindGroup, id.String()}, nil
	case *devicev1.ResolveDeviceTargetsRequest_DeviceIds:
		ids, err := canonicalUUIDs(t.DeviceIds.GetDeviceIds(), "device_ids.device_ids")
		if err != nil {
			return nil, err
		}
		in.Kind, in.DeviceIDs = biz.TargetDeviceIDs, ids
		canonical := make([]string, len(ids))
		for i, id := range ids {
			canonical[i] = id.String()
		}
		return []string{targetKindIDs, strings.Join(canonical, ",")}, nil
	case *devicev1.ResolveDeviceTargetsRequest_DeviceNames:
		names := t.DeviceNames.GetDeviceNames()
		in.Kind, in.ProductKey, in.DeviceNames = biz.TargetDeviceNames, t.DeviceNames.GetProductKey(), names
		return []string{targetKindNames, in.ProductKey, strings.Join(names, ",")}, nil
	default:
		return nil, biz.InvalidField("target", "须给出 filter、group、device_ids 或 device_names 之一")
	}
}

// positionFromToken 把令牌中的位置转换为 biz.TargetPosition：两段键集为 (created_at, id)，一段为静态分组的成员游标，
// 没有键集时为列表下标。位置与目标种类是否相符由 biz 核对。
func positionFromToken(pos pagination.Position) (biz.TargetPosition, error) {
	switch len(pos.Keyset) {
	case 0:
		return biz.TargetPosition{Offset: int(pos.Offset)}, nil
	case 1:
		id, err := uuid.Parse(pos.Keyset[0])
		if err != nil || pos.Offset != 0 {
			return biz.TargetPosition{}, pagination.ErrInvalidPageToken
		}
		return biz.TargetPosition{AfterMember: id}, nil
	default:
		after, err := cursorFromKeyset(pos.Keyset)
		if err != nil || pos.Offset != 0 {
			return biz.TargetPosition{}, pagination.ErrInvalidPageToken
		}
		return biz.TargetPosition{After: after}, nil
	}
}

// nextTargetsToken 按下一页位置签发令牌；next 为 nil 时返回空串。
func (s *InternalService) nextTargetsToken(next *biz.TargetPosition, hash string) (string, error) {
	switch {
	case next == nil:
		return "", nil
	case next.After != nil:
		return s.targetCodec.NextKeyset(true,
			[]string{next.After.CreatedAt.UTC().Format(time.RFC3339Nano), next.After.ID.String()}, hash)
	case next.AfterMember != uuid.Nil:
		return s.targetCodec.NextKeyset(true, []string{next.AfterMember.String()}, hash)
	default:
		return s.targetCodec.Encode(pagination.Token{Offset: int64(next.Offset)}, hash)
	}
}

// ResolveDeviceTargets 实现 InternalService（第 6.11 节）：把四种目标之一与发起者的范围快照解析为一页设备集合。
// page_size 按本接口的 1000 / 1000 规范化（targetCodec）；令牌与本次请求的目标或范围快照不一致返回 INVALID_ARGUMENT。
func (s *InternalService) ResolveDeviceTargets(ctx context.Context, req *devicev1.ResolveDeviceTargetsRequest,
) (*devicev1.ResolveDeviceTargetsResponse, error) {
	tenantID, err := uuid.Parse(req.GetTenantId())
	if err != nil {
		return nil, biz.InvalidField("tenant_id", "须为 UUID")
	}
	if req.GetIncludeConnectivity() {
		if err := requireService(ctx, "data"); err != nil {
			return nil, err
		}
	}
	in := biz.TargetsInput{
		TenantID: tenantID, RequireCurrentScope: req.GetRequireCurrentScope(),
		ExpectedOrgTreeVersion: req.GetExpectedOrgTreeVersion(), IncludeConnectivity: req.GetIncludeConnectivity(),
	}
	if in.Scope, err = snapshotFromProto(req.GetScope()); err != nil {
		return nil, err
	}
	target, err := s.targetsFromProto(req, &in)
	if err != nil {
		return nil, err
	}
	parts := append([]string{targetsCollection, tenantID.String()}, target...)
	// 旧请求保持原令牌摘要；强读令牌不能降级或跨授权版本使用。
	if in.RequireCurrentScope || in.IncludeConnectivity || in.ExpectedOrgTreeVersion != 0 {
		parts = append(parts, strconv.FormatBool(in.RequireCurrentScope),
			strconv.FormatInt(in.ExpectedOrgTreeVersion, 10),
			strconv.FormatBool(in.IncludeConnectivity))
	}
	hash := pagination.FilterHash(append(parts, snapshotHash(in.Scope)...)...)
	pos, err := s.targetCodec.Resolve(pagination.Request{PageSize: req.GetPageSize(), PageToken: req.GetPageToken()},
		hash)
	if err != nil {
		return nil, err
	}
	if in.Position, err = positionFromToken(pos); err != nil {
		return nil, err
	}
	in.PageSize = pos.PageSize
	page, err := s.targets.Resolve(ctx, in)
	if err != nil {
		return nil, filterError(err)
	}
	next, err := s.nextTargetsToken(page.Next, hash)
	if err != nil {
		return nil, err
	}
	resp := &devicev1.ResolveDeviceTargetsResponse{
		Targets: make([]*devicev1.DeviceTarget, 0, len(page.Targets)), NextPageToken: next,
		ExcludedCount: int32(page.Excluded), //nolint:gosec // 不超过 MaxTargetsPageSize
	}
	for _, t := range page.Targets {
		resp.Targets = append(resp.Targets, &devicev1.DeviceTarget{
			DeviceId: t.DeviceID.String(), ProductId: t.ProductID.String(), DeviceName: t.DeviceName,
			Disabled: new(t.Disabled), CreateTime: timestamppb.New(t.CreatedAt),
			Connectivity: proofToProto(t.Connectivity),
		})
	}
	return resp, nil
}

// requireService 在额外的敏感读取分支复核调用方，权限白名单不能隐式扩大该能力。
func requireService(ctx context.Context, name string) error {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeService || p.ID != name {
		return biz.ErrPermissionDenied
	}
	return nil
}

func proofToProto(c *biz.Connectivity) *devicev1.DeviceConnectivity {
	if c == nil {
		return nil
	}
	out := &devicev1.DeviceConnectivity{State: connStates[c.State], Epoch: c.Epoch}
	if !c.ChangeTime.IsZero() {
		out.ChangeTime = timestamppb.New(c.ChangeTime)
	}
	return out
}
