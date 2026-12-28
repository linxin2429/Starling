package service

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// RuleDeps 是内部目录与安全上报所需的服务依赖。
type RuleDeps struct {
	Scope    *biz.RuleScopeUsecase
	Security *biz.SecurityUsecase
	Clock    biz.Clock
}

// 除了记录本身，预留最大令牌、页水位和 protobuf 标签的编码空间。
const scopePageBudget = (3 << 20) - 4096

type scopeToken struct {
	Issued   time.Time
	Position *biz.ScopePosition  `json:",omitempty"`
	Change   *biz.ChangePosition `json:",omitempty"`
	Head     int64               `json:",omitzero"`
}

func (s *InternalService) decodeScope(raw, hash string) (scopeToken, error) {
	now := s.rules.Clock.Now().UTC()
	if raw == "" {
		return scopeToken{Issued: now}, nil
	}
	t, err := s.targetCodec.Decode(raw, hash)
	if err != nil || len(t.Keyset) != 1 || t.Offset != 0 {
		return scopeToken{}, pagination.ErrInvalidPageToken
	}
	var token scopeToken
	if json.Unmarshal([]byte(t.Keyset[0]), &token) != nil || now.Before(token.Issued) ||
		now.Sub(token.Issued) >= 15*time.Minute {
		return scopeToken{}, pagination.ErrInvalidPageToken
	}
	return token, nil
}

func (s *InternalService) encodeScope(token scopeToken, hash string) (string, error) {
	b, err := json.Marshal(token)
	if err != nil {
		return "", fmt.Errorf("编码目录令牌: %w", err)
	}
	return s.targetCodec.NextKeyset(true, []string{string(b)}, hash)
}

func scopeTenant(ctx context.Context, caller, raw string) (uuid.UUID, error) {
	if err := requireService(ctx, caller); err != nil {
		return uuid.Nil, err
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, biz.InvalidField("tenant_id", "须为非空 UUID")
	}
	return id, nil
}

func scopeHash(id uuid.UUID, section biz.ScopeSection) string {
	return pagination.FilterHash("ListRuleScope", id.String(), fmt.Sprint(section))
}

func changeHash(id uuid.UUID, after, through int64) string {
	return pagination.FilterHash("ListRuleScopeChanges", id.String(), fmt.Sprint(after), fmt.Sprint(through))
}

// ListRuleScope 分段扫描最小投影，上一段末页签发下一段首个游标。
func (s *InternalService) ListRuleScope(ctx context.Context, req *devicev1.ListRuleScopeRequest) (
	*devicev1.ListRuleScopeResponse, error,
) {
	tenant, err := scopeTenant(ctx, "rule", req.GetTenantId())
	if err != nil {
		return nil, err
	}
	section := biz.ScopeSection(req.GetSection())
	token, err := s.decodeScope(req.GetPageToken(), scopeHash(tenant, section))
	if err != nil {
		return nil, err
	}
	rows, base, more, err := s.rules.Scope.Rows(ctx, tenant, section, token.Position, int(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	out := &devicev1.ListRuleScopeResponse{BaseSeq: base}
	remaining := scopePageBudget
	for i := range rows {
		row := scopeRow(&rows[i])
		remaining -= proto.Size(row) + 6
		if remaining < 0 {
			more = true
			break
		}
		out.Rows = append(out.Rows, row)
	}
	next := section
	pos := &biz.ScopePosition{BaseSeq: base}
	if more {
		if len(out.GetRows()) == 0 {
			return nil, biz.ErrRuleScopeGap
		}
		setScopeKey(pos, &rows[len(out.GetRows())-1])
	} else {
		if section == biz.ScopeMembers {
			return out, nil
		}
		next++
	}
	token.Position = pos
	out.NextSection = devicev1.RuleScopeSection(next)
	out.NextPageToken, err = s.encodeScope(token, scopeHash(tenant, next))
	if err != nil {
		return nil, err
	}
	return out, nil
}

func setScopeKey(pos *biz.ScopePosition, row *biz.ScopeRow) {
	switch {
	case row.Device != nil:
		pos.ID = row.Device.ID
	case row.Group != nil:
		pos.ID = row.Group.ID
	case row.Member != nil:
		pos.ID, pos.DeviceID = row.Member.GroupID, row.Member.DeviceID
	}
}

// ListRuleScopeChanges 固定首个快照的终点，始终按原起点核验保留期。
func (s *InternalService) ListRuleScopeChanges(ctx context.Context, req *devicev1.ListRuleScopeChangesRequest) (
	*devicev1.ListRuleScopeChangesResponse, error,
) {
	tenant, err := scopeTenant(ctx, "rule", req.GetTenantId())
	if err != nil {
		return nil, err
	}
	token, err := s.decodeScope(req.GetPageToken(), changeHash(tenant, req.GetAfterSeq(), req.GetThroughSeq()))
	if err != nil {
		return nil, err
	}
	page, err := s.rules.Scope.Changes(ctx, tenant, biz.ChangeQuery{
		After: req.GetAfterSeq(), Through: req.GetThroughSeq(),
		Position: token.Change, Limit: int(req.GetPageSize()),
	})
	if err != nil {
		return nil, err
	}
	if page.HeadSeq < token.Head {
		return nil, biz.ErrRuleScopeGap
	}
	out := &devicev1.ListRuleScopeChangesResponse{
		FloorSeq: page.FloorSeq, HeadSeq: page.HeadSeq,
		ThroughSeq: page.Through,
	}
	remaining := scopePageBudget
	for _, c := range page.Changes {
		item := &devicev1.RuleScopeChange{
			ScopeSeq: c.Seq, Ordinal: c.Ordinal, PartCount: c.PartCount,
			ChangedAt: timestamppb.New(c.ChangedAt), Before: scopeRow(c.Before), After: scopeRow(c.After),
		}
		remaining -= proto.Size(item) + 6
		if remaining < 0 {
			page.More = true
			break
		}
		out.Changes = append(out.Changes, item)
	}
	if !page.More {
		return out, nil
	}
	if len(out.GetChanges()) == 0 {
		return nil, biz.ErrRuleScopeGap
	}
	c := page.Changes[len(out.GetChanges())-1]
	token.Change = &biz.ChangePosition{Seq: c.Seq, Ordinal: c.Ordinal, PartCount: c.PartCount, ChangedAt: c.ChangedAt}
	token.Head = page.HeadSeq
	out.NextPageToken, err = s.encodeScope(token, changeHash(tenant, req.GetAfterSeq(), page.Through))
	if err != nil {
		return nil, err
	}
	return out, nil
}

// BatchGetRuleScope 在单一快照内返回局部对象、位图及请求的连接证据。
func (s *InternalService) BatchGetRuleScope(ctx context.Context, req *devicev1.BatchGetRuleScopeRequest) (
	*devicev1.BatchGetRuleScopeResponse, error,
) {
	tenant, err := scopeTenant(ctx, "rule", req.GetTenantId())
	if err != nil {
		return nil, err
	}
	ids, err := canonicalUUIDs(req.GetDeviceIds(), "device_ids")
	if err != nil {
		return nil, err
	}
	groups, err := canonicalUUIDs(req.GetGroupIds(), "group_ids")
	if err != nil {
		return nil, err
	}
	b, err := s.rules.Scope.Batch(ctx, tenant, biz.ScopeSelection{
		Devices: ids, Groups: groups,
		IncludeConnectivity: req.GetIncludeConnectivity(),
	})
	if err != nil {
		return nil, err
	}
	out := &devicev1.BatchGetRuleScopeResponse{ScopeSeq: b.Seq, Membership: b.Membership}
	for i := range b.Devices {
		out.Devices = append(out.Devices, scopeDevice(&b.Devices[i]))
	}
	for i := range b.Groups {
		out.Groups = append(out.Groups, scopeGroup(&b.Groups[i]))
	}
	if proto.Size(out) > 3<<20 {
		return nil, biz.ErrRuleScopeGap
	}
	return out, nil
}

func scopeRow(row *biz.ScopeRow) *devicev1.RuleScopeRow {
	switch {
	case row == nil:
		return nil
	case row.Device != nil:
		return &devicev1.RuleScopeRow{Item: &devicev1.RuleScopeRow_Device{Device: scopeDevice(row.Device)}}
	case row.Group != nil:
		return &devicev1.RuleScopeRow{Item: &devicev1.RuleScopeRow_Group{Group: scopeGroup(row.Group)}}
	case row.Member != nil:
		m := &devicev1.RuleScopeMember{GroupId: row.Member.GroupID.String(), DeviceId: row.Member.DeviceID.String()}
		return &devicev1.RuleScopeRow{Item: &devicev1.RuleScopeRow_Member{Member: m}}
	default:
		return nil
	}
}

func scopeDevice(d *biz.ScopeDevice) *devicev1.RuleScopeDevice {
	out := &devicev1.RuleScopeDevice{DeviceId: d.ID.String()}
	if d.Revision <= 0 {
		return out
	}
	out.Found = true
	out.ProductId, out.ProductKey = d.ProductID.String(), d.ProductKey
	out.DeviceName, out.DisplayName = d.Name, d.DisplayName
	out.Tags, out.Disabled, out.Revision = d.Tags, d.Disabled, d.Revision
	if d.OrgID != uuid.Nil {
		out.DepartmentId = d.OrgID.String()
	}
	out.Connectivity = proofToProto(d.Connectivity)
	return out
}

func scopeGroup(g *biz.ScopeGroup) *devicev1.RuleScopeGroup {
	out := &devicev1.RuleScopeGroup{GroupId: g.ID.String()}
	if g.Revision > 0 {
		out.Found = true
		out.Filter, out.Revision = g.Filter, g.Revision
		out.Type = devicev1.DeviceGroup_Type(g.Type) //nolint:gosec // 枚举值限定为静态、动态
	}
	return out
}
