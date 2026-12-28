//go:build integration

package server

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
)

const (
	stackProductKey = "meterProd01"
	stackDeviceName = "meter_001"
)

type stackScope struct {
	devicev1.UnimplementedInternalServiceServer
	mu                            sync.RWMutex
	tenant, user, device, product string
	disabled                      []bool
}

type stackProduct struct {
	productv1.UnimplementedInternalServiceServer
	tenant, product, model, digest string
}

func (s *stack) serveDevice(t *testing.T, g *grpc.Server) {
	t.Helper()
	model := tsl.Model{Properties: []tsl.Property{{
		Identifier: "temperature", Name: "温度", AccessMode: tsl.ReadOnly,
		DataType: tsl.DataType{Type: tsl.TypeDouble, Float: &tsl.FloatSpecs{Unit: "℃"}},
	}}}
	raw, err := model.Marshal()
	require.NoError(t, err)
	s.scope = &stackScope{tenant: s.tenant, user: s.user, device: s.device, product: s.product, disabled: []bool{false}}
	devicev1.RegisterInternalServiceServer(g, s.scope)
	productv1.RegisterInternalServiceServer(g, &stackProduct{
		tenant: s.tenant, product: s.product, model: string(raw), digest: tsl.Digest(raw),
	})
}

func (s *stack) setDeviceDisabled(disabled bool) int64 {
	p := s.scope
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.disabled[len(p.disabled)-1] != disabled {
		p.disabled = append(p.disabled, disabled)
	}
	return int64(len(p.disabled))
}

func (p *stackProduct) known(ref *productv1.ProductRef) bool {
	return ref.GetTenantId() == p.tenant && ref.GetProductId() == p.product
}

func (p *stackProduct) ResolveProductConfig(_ context.Context, r *productv1.ResolveProductConfigRequest) (
	*productv1.ProductConfig, error,
) {
	if !p.known(r.GetProduct()) {
		return nil, status.Error(codes.NotFound, "unknown product")
	}
	return &productv1.ProductConfig{
		TenantId: p.tenant, ProductId: p.product, ProductKey: stackProductKey, Revision: 1, ThingModelVersion: 1,
		State: productv1.Product_STATE_PUBLISHED, DataFormat: productv1.DataFormat_DATA_FORMAT_ALINK_JSON,
	}, nil
}

func (p *stackProduct) ResolveThingModel(_ context.Context, r *productv1.ResolveThingModelRequest) (
	*productv1.ResolveThingModelResponse, error,
) {
	if !p.known(r.GetProduct()) || r.GetVersion() != 1 {
		return nil, status.Error(codes.NotFound, "unknown model")
	}
	return &productv1.ResolveThingModelResponse{Version: 1, Content: p.model, ContentSha256: p.digest}, nil
}

// 版本索引从 1 起，原始状态和每次实际启停均对应一个完整变更事务。
func (p *stackScope) image(seq int64) *devicev1.RuleScopeRow {
	if seq == 0 {
		return nil
	}
	return &devicev1.RuleScopeRow{Item: &devicev1.RuleScopeRow_Device{Device: &devicev1.RuleScopeDevice{
		DeviceId: p.device, ProductId: p.product, ProductKey: stackProductKey, DeviceName: stackDeviceName,
		Revision: seq, Disabled: p.disabled[seq-1], Found: true,
	}}}
}

func (p *stackScope) ListRuleScope(_ context.Context, r *devicev1.ListRuleScopeRequest) (
	*devicev1.ListRuleScopeResponse, error,
) {
	if r.GetTenantId() != p.tenant {
		return nil, status.Error(codes.PermissionDenied, "tenant")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	seq := int64(len(p.disabled))
	out := &devicev1.ListRuleScopeResponse{BaseSeq: seq}
	const (
		device = devicev1.RuleScopeSection_RULE_SCOPE_SECTION_DEVICE
		group  = devicev1.RuleScopeSection_RULE_SCOPE_SECTION_GROUP
		member = devicev1.RuleScopeSection_RULE_SCOPE_SECTION_MEMBER
	)
	switch r.GetSection() {
	case device:
		out.Rows = []*devicev1.RuleScopeRow{p.image(seq)}
		out.NextSection = group
	case group, member:
		base, err := strconv.ParseInt(r.GetPageToken(), 10, 64)
		if err != nil || base < 1 || base/10 > seq || base%10 != int64(r.GetSection()) {
			return nil, status.Error(codes.InvalidArgument, "page token")
		}
		out.BaseSeq = base / 10
		if r.GetSection() == group {
			out.NextSection = member
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "section")
	}
	if out.NextSection != 0 {
		out.NextPageToken = strconv.FormatInt(out.BaseSeq*10+int64(out.NextSection), 10)
	}
	return out, nil
}

func (p *stackScope) ListRuleScopeChanges(_ context.Context, r *devicev1.ListRuleScopeChangesRequest) (
	*devicev1.ListRuleScopeChangesResponse, error,
) {
	if r.GetTenantId() != p.tenant {
		return nil, status.Error(codes.PermissionDenied, "tenant")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	head := int64(len(p.disabled))
	through := r.GetThroughSeq()
	if through == 0 {
		through = head
	}
	after := r.GetAfterSeq()
	if r.GetPageToken() != "" {
		n, err := strconv.ParseInt(r.GetPageToken(), 10, 64)
		if err != nil || n <= after {
			return nil, status.Error(codes.InvalidArgument, "page token")
		}
		after = n
	}
	if after < 0 || after > through || through > head {
		return nil, status.Error(codes.OutOfRange, "scope cursor")
	}
	out := &devicev1.ListRuleScopeChangesResponse{HeadSeq: head, ThroughSeq: through}
	for n := after + 1; n <= through; n++ {
		out.Changes = append(out.Changes, &devicev1.RuleScopeChange{
			ScopeSeq: n, PartCount: 1, ChangedAt: timestamppb.New(time.Unix(1750000000+n, 0)),
			Before: p.image(n - 1), After: p.image(n),
		})
		if len(out.Changes) == 256 && n < through {
			out.NextPageToken = strconv.FormatInt(n, 10)
			break
		}
	}
	return out, nil
}

func (p *stackScope) BatchGetRuleScope(_ context.Context, r *devicev1.BatchGetRuleScopeRequest) (
	*devicev1.BatchGetRuleScopeResponse, error,
) {
	if r.GetTenantId() != p.tenant {
		return nil, status.Error(codes.PermissionDenied, "tenant")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := &devicev1.BatchGetRuleScopeResponse{ScopeSeq: int64(len(p.disabled))}
	for _, id := range r.GetGroupIds() {
		out.Groups = append(out.Groups, &devicev1.RuleScopeGroup{GroupId: id})
	}
	for _, id := range r.GetDeviceIds() {
		d := &devicev1.RuleScopeDevice{DeviceId: id}
		if id == p.device {
			d = p.image(out.ScopeSeq).GetDevice()
			if r.GetIncludeConnectivity() {
				d.Connectivity = &devicev1.DeviceConnectivity{}
			}
		}
		out.Devices = append(out.Devices, d)
		out.Membership = append(out.Membership, 0)
	}
	return out, nil
}

func (p *stackScope) ResolveDeviceTargets(_ context.Context, r *devicev1.ResolveDeviceTargetsRequest) (
	*devicev1.ResolveDeviceTargetsResponse, error,
) {
	if r.GetTenantId() != p.tenant {
		return nil, status.Error(codes.PermissionDenied, "tenant")
	}
	if !r.GetRequireCurrentScope() || r.GetDeviceIds() == nil {
		return nil, status.Error(codes.InvalidArgument, "proof")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	scope := r.GetScope()
	visible := scope.GetDataScope() == iamv1.DataScope_DATA_SCOPE_ALL ||
		scope.GetDataScope() == iamv1.DataScope_DATA_SCOPE_SELF && scope.GetCreator() == "user:"+p.user
	out := &devicev1.ResolveDeviceTargetsResponse{}
	for _, id := range r.GetDeviceIds().GetDeviceIds() {
		if !visible || id != p.device {
			out.ExcludedCount++
			continue
		}
		out.Targets = append(out.Targets, &devicev1.DeviceTarget{
			DeviceId: id, ProductId: p.product, DeviceName: stackDeviceName, Disabled: new(p.disabled[len(p.disabled)-1]),
			CreateTime: timestamppb.New(time.Unix(1750000001, 0)),
		})
	}
	return out, nil
}

func TestDeviceAndProductPeers(t *testing.T) {
	ctx := t.Context()
	s := &stack{
		iam: &iamPeer{}, tenant: idgen.NewString(), user: idgen.NewString(), device: idgen.NewString(), product: idgen.NewString(),
	}
	conn, err := grpc.NewClient(s.serve(t), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	p := productv1.NewInternalServiceClient(conn)
	ref := &productv1.ProductRef{TenantId: s.tenant, ProductId: s.product}
	cfg, err := p.ResolveProductConfig(ctx, &productv1.ResolveProductConfigRequest{
		Key: &productv1.ResolveProductConfigRequest_Product{Product: ref},
	})
	require.NoError(t, err)
	m, err := p.ResolveThingModel(ctx, &productv1.ResolveThingModelRequest{Product: ref, Version: cfg.GetThingModelVersion()})
	require.NoError(t, err)
	require.Equal(t, tsl.Digest([]byte(m.GetContent())), m.GetContentSha256())
	parsed, err := tsl.Parse([]byte(m.GetContent()))
	require.NoError(t, err)
	require.Len(t, parsed.Properties, 1)
	require.Equal(t, "temperature", parsed.Properties[0].Identifier)
	require.Equal(t, "℃", parsed.Properties[0].DataType.Float.Unit)
	d := devicev1.NewInternalServiceClient(conn)
	c := deviceclient.NewScopeClient(d)
	base, err := c.ScopeSnapshot(ctx, s.tenant)
	require.NoError(t, err)
	require.EqualValues(t, 1, base.Seq)
	require.Equal(t, s.product, base.Devices[s.device].GetProductId())
	require.EqualValues(t, 2, s.setDeviceDisabled(true))
	require.EqualValues(t, 2, s.setDeviceDisabled(true))
	proof, err := c.BatchScope(ctx, s.tenant, []string{s.device, idgen.NewString()}, nil, false)
	require.NoError(t, err)
	require.True(t, proof.GetDevices()[0].GetDisabled())
	require.False(t, proof.GetDevices()[1].GetFound())
	visible, err := d.ResolveDeviceTargets(ctx, &devicev1.ResolveDeviceTargetsRequest{
		TenantId: s.tenant, RequireCurrentScope: true, Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_ALL},
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{DeviceIds: []string{s.device}}},
	})
	require.NoError(t, err)
	require.Len(t, visible.GetTargets(), 1)
	require.True(t, visible.GetTargets()[0].GetDisabled())
	require.EqualValues(t, 3, s.setDeviceDisabled(false))
	changes, through, err := c.ScopeChanges(ctx, s.tenant, base.Seq)
	require.NoError(t, err)
	require.EqualValues(t, 3, through)
	require.Len(t, changes, 2)
	require.True(t, changes[0].GetAfter().GetDevice().GetDisabled())
	require.False(t, changes[1].GetAfter().GetDevice().GetDisabled())
	_, err = c.ScopeSnapshot(ctx, idgen.NewString())
	require.Error(t, err)
}
