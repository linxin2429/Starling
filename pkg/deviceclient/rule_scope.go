package deviceclient

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
)

const (
	sectionDevice  = devicev1.RuleScopeSection_RULE_SCOPE_SECTION_DEVICE
	sectionGroup   = devicev1.RuleScopeSection_RULE_SCOPE_SECTION_GROUP
	sectionMember  = devicev1.RuleScopeSection_RULE_SCOPE_SECTION_MEMBER
	scopePageBytes = 3 << 20
	// 单次重建或追赶的原始编码硬上限。调用方另按实际索引内存分配预算。
	scopeTransferBytes = 1 << 30
)

// RuleScope 是单租户完整目录投影。投影内的消息只读，派发许可仍须通过 BatchScope 强读。
// Membership 按设备 ID、静态组 ID 两级索引。序号只由完整快照及连续日志推进。
type RuleScope struct {
	TenantID   string
	Seq        int64
	Devices    map[string]*devicev1.RuleScopeDevice
	Groups     map[string]*devicev1.RuleScopeGroup
	Membership map[string]map[string]bool
}

// NewScopeClient 复用调用方持有的服务身份连接，不接管其关闭职责。
func NewScopeClient(rpc devicev1.InternalServiceClient) *Client { return &Client{rpc: rpc} }

// Clone 复制集合与成员索引，复用不可变消息，供目录持有者在提交前演算。
func (s *RuleScope) Clone() *RuleScope {
	out := &RuleScope{
		TenantID: s.TenantID, Seq: s.Seq, Devices: maps.Clone(s.Devices), Groups: maps.Clone(s.Groups),
		Membership: make(map[string]map[string]bool, len(s.Membership)),
	}
	for device, groups := range s.Membership {
		out.Membership[device] = maps.Clone(groups)
	}
	return out
}

// GroupIDs 返回设备所在组的有序 ID。动态条件由规则侧编译和求值，未获证据时返回错误。
func (s *RuleScope) GroupIDs(deviceID string,
	match func(*devicev1.RuleScopeGroup, *devicev1.RuleScopeDevice) (bool, error),
) ([]string, error) {
	d := s.Devices[deviceID]
	if !d.GetFound() {
		return nil, errorx.FromReason(devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_NOT_FOUND, "目录中无此设备")
	}
	var ids []string
	for id, group := range s.Groups {
		member := s.Membership[deviceID][id]
		if group.GetType() == devicev1.DeviceGroup_TYPE_DYNAMIC {
			if match == nil {
				return nil, scopeGap()
			}
			var err error
			member, err = match(group, d)
			if err != nil {
				return nil, fmt.Errorf("判断动态组: %w", err)
			}
		}
		if member {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

func scopeGap() error {
	return errorx.FromReason(devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_RULE_SCOPE_GAP,
		"设备目录版本或变更不连续").WithDomain("device.iot")
}

func serviceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		md.Delete(grpcx.HeaderPrincipal)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	return context.WithTimeout(principal.WithToken(ctx, ""), 2*time.Second)
}

func (c *Client) scopePage(ctx context.Context, req *devicev1.ListRuleScopeRequest) (
	*devicev1.ListRuleScopeResponse, error,
) {
	ctx, cancel := serviceContext(ctx)
	defer cancel()
	page, err := c.rpc.ListRuleScope(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("读取设备范围: %w", err)
	}
	return page, nil
}

// ScopeSnapshot 按设备、组、关系的顺序扫描，尾页后固定上界并重放完整日志。调用方只接收追齐后的结果。
func (c *Client) ScopeSnapshot(ctx context.Context, tenantID string) (*RuleScope, error) {
	s := &RuleScope{
		TenantID: tenantID, Devices: map[string]*devicev1.RuleScopeDevice{},
		Groups: map[string]*devicev1.RuleScopeGroup{}, Membership: map[string]map[string]bool{},
	}
	req := &devicev1.ListRuleScopeRequest{TenantId: tenantID, Section: sectionDevice}
	remaining, last := scopeTransferBytes, ""
	for {
		page, err := c.scopePage(ctx, req)
		if err != nil {
			return nil, err
		}
		size := proto.Size(page)
		remaining -= size
		if remaining < 0 || size > scopePageBytes || page == nil {
			return nil, scopeGap()
		}
		if req.GetPageToken() == "" {
			s.Seq = page.GetBaseSeq()
		}
		last, err = s.addPage(req, page, last)
		if err != nil {
			return nil, err
		}
		if page.GetNextPageToken() == "" {
			break
		}
		req = &devicev1.ListRuleScopeRequest{
			TenantId: tenantID, Section: page.GetNextSection(),
			PageToken: page.GetNextPageToken(),
		}
	}
	changes, _, err := c.ScopeChanges(ctx, tenantID, s.Seq)
	if err != nil {
		return nil, err
	}
	if err := s.Apply(changes); err != nil {
		return nil, err
	}
	s.removeDanglingMembers()
	return s, nil
}

func (s *RuleScope) addPage(req *devicev1.ListRuleScopeRequest, page *devicev1.ListRuleScopeResponse,
	last string,
) (string, error) {
	section, next := req.GetSection(), page.GetNextSection()
	if page.GetBaseSeq() != s.Seq || s.Seq < 0 || len(page.GetRows()) > sectionLimit(section) {
		return "", scopeGap()
	}
	for _, row := range page.GetRows() {
		kind, key := scopeKey(row)
		if kind != section || key <= last {
			return "", scopeGap()
		}
		s.put(row)
		last = key
	}
	switch {
	case page.GetNextPageToken() == "":
		if section != sectionMember || next != 0 {
			return "", scopeGap()
		}
	case page.GetNextPageToken() == req.GetPageToken():
		return "", scopeGap()
	case next == section && len(page.GetRows()) > 0:
		return last, nil
	case next != section+1 || next > sectionMember:
		return "", scopeGap()
	}
	return "", nil
}

func sectionLimit(section devicev1.RuleScopeSection) int {
	switch section {
	case sectionDevice:
		return 256
	case sectionGroup:
		return 500
	case sectionMember:
		return 1000
	default:
		return -1
	}
}

func (s *RuleScope) removeDanglingMembers() {
	for id, groups := range s.Membership {
		if _, ok := s.Devices[id]; !ok {
			delete(s.Membership, id)
			continue
		}
		maps.DeleteFunc(groups, func(group string, _ bool) bool {
			return s.Groups[group].GetType() != devicev1.DeviceGroup_TYPE_STATIC
		})
	}
}

func (s *RuleScope) put(row *devicev1.RuleScopeRow) {
	switch {
	case row.GetDevice() != nil:
		d := row.GetDevice()
		s.Devices[d.GetDeviceId()] = d
	case row.GetGroup() != nil:
		g := row.GetGroup()
		s.Groups[g.GetGroupId()] = g
	default:
		m := row.GetMember()
		if s.Membership[m.GetDeviceId()] == nil {
			s.Membership[m.GetDeviceId()] = map[string]bool{}
		}
		s.Membership[m.GetDeviceId()][m.GetGroupId()] = true
	}
}

func (s *RuleScope) remove(row *devicev1.RuleScopeRow) {
	switch {
	case row.GetDevice() != nil:
		id := row.GetDevice().GetDeviceId()
		delete(s.Devices, id)
		delete(s.Membership, id)
	case row.GetGroup() != nil:
		id := row.GetGroup().GetGroupId()
		delete(s.Groups, id)
		for _, groups := range s.Membership {
			delete(groups, id)
		}
	default:
		m := row.GetMember()
		delete(s.Membership[m.GetDeviceId()], m.GetGroupId())
	}
}

func scopeKey(row *devicev1.RuleScopeRow) (devicev1.RuleScopeSection, string) {
	switch {
	case validDevice(row.GetDevice()) && row.GetDevice().GetConnectivity() == nil:
		return sectionDevice, row.GetDevice().GetDeviceId()
	case validGroup(row.GetGroup()):
		return sectionGroup, row.GetGroup().GetGroupId()
	case validID(row.GetMember().GetGroupId()) && validID(row.GetMember().GetDeviceId()):
		return sectionMember, row.GetMember().GetGroupId() + row.GetMember().GetDeviceId()
	default:
		return 0, ""
	}
}

func validDevice(d *devicev1.RuleScopeDevice) bool {
	return d.GetFound() && validID(d.GetDeviceId()) && validID(d.GetProductId()) &&
		(d.GetDepartmentId() == "" || validID(d.GetDepartmentId())) && d.GetProductKey() != "" &&
		d.GetDeviceName() != "" && d.GetRevision() > 0
}

func validGroup(g *devicev1.RuleScopeGroup) bool {
	return g.GetFound() && validID(g.GetGroupId()) && g.GetRevision() > 0 &&
		((g.GetType() == devicev1.DeviceGroup_TYPE_STATIC && g.GetFilter() == "") ||
			(g.GetType() == devicev1.DeviceGroup_TYPE_DYNAMIC && g.GetFilter() != ""))
}

// BatchScope 只读一份主库快照，核验同序响应和关系位图。调用方须另核对水位及成员段。
func (c *Client) BatchScope(ctx context.Context, tenantID string, deviceIDs, groupIDs []string, connectivity bool) (
	*devicev1.BatchGetRuleScopeResponse, error,
) {
	if len(deviceIDs) == 0 || len(deviceIDs) > 256 || len(groupIDs) > 32 {
		return nil, errorx.InvalidField("device_ids", "复核范围须为 1～256 台设备，至多 32 个分组")
	}
	ctx, cancel := serviceContext(ctx)
	defer cancel()
	resp, err := c.rpc.BatchGetRuleScope(ctx, &devicev1.BatchGetRuleScopeRequest{
		TenantId: tenantID, DeviceIds: deviceIDs, GroupIds: groupIDs, IncludeConnectivity: connectivity,
	})
	if err != nil {
		return nil, fmt.Errorf("复核设备范围: %w", err)
	}
	if !batchShape(resp, len(deviceIDs), len(groupIDs)) {
		return nil, scopeGap()
	}
	var staticMask uint32
	for i, g := range resp.GetGroups() {
		if !strings.EqualFold(g.GetGroupId(), groupIDs[i]) || (g.GetFound() && !validGroup(g)) {
			return nil, scopeGap()
		}
		if g.GetFound() && g.GetType() == devicev1.DeviceGroup_TYPE_STATIC {
			staticMask |= 1 << i
		}
	}
	for i, d := range resp.GetDevices() {
		if !validBatchDevice(d, deviceIDs[i], connectivity, staticMask, resp.GetMembership()[i]) {
			return nil, scopeGap()
		}
	}
	return resp, nil
}

func batchShape(resp *devicev1.BatchGetRuleScopeResponse, devices, groups int) bool {
	return resp.GetScopeSeq() >= 0 && len(resp.GetDevices()) == devices && len(resp.GetMembership()) == devices &&
		len(resp.GetGroups()) == groups && proto.Size(resp) <= scopePageBytes
}

func validBatchDevice(d *devicev1.RuleScopeDevice, id string, connectivity bool, mask, bits uint32) bool {
	if !strings.EqualFold(d.GetDeviceId(), id) || bits&^mask != 0 {
		return false
	}
	if !d.GetFound() {
		return bits == 0 && d.GetConnectivity() == nil
	}
	if !validDevice(d) || (d.GetConnectivity() != nil) != connectivity {
		return false
	}
	if !connectivity {
		return true
	}
	state := d.GetConnectivity()
	if state.GetState() == devicev1.DeviceConnectivity_STATE_UNSPECIFIED {
		return state.GetEpoch() == 0 && state.GetChangeTime() == nil
	}
	return state.GetState() >= devicev1.DeviceConnectivity_STATE_ONLINE &&
		state.GetState() <= devicev1.DeviceConnectivity_STATE_SLEEPING && state.GetEpoch() > 0 &&
		state.GetChangeTime().IsValid()
}
