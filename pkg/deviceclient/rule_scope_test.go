package deviceclient

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
)

const (
	groupOne = "0190f3c2-7a4b-7c3d-8e5f-0000000000b1"
	groupTwo = "0190f3c2-7a4b-7c3d-8e5f-0000000000b2"
)

type scopeRPC struct {
	devicev1.InternalServiceClient
	t         *testing.T
	snapshots map[string]*devicev1.ListRuleScopeResponse
	changes   map[string]*devicev1.ListRuleScopeChangesResponse
	batch     *devicev1.BatchGetRuleScopeResponse
	err       error
}

func (s *scopeRPC) check(ctx context.Context, tenantID string) {
	s.t.Helper()
	end, ok := ctx.Deadline()
	require.True(s.t, ok)
	require.LessOrEqual(s.t, time.Until(end), 2*time.Second)
	md, _ := metadata.FromOutgoingContext(ctx)
	require.Empty(s.t, md.Get(grpcx.HeaderPrincipal))
	token, _ := principal.Token(ctx)
	require.Empty(s.t, token)
	require.Equal(s.t, testTenant, tenantID)
}

func (s *scopeRPC) ListRuleScope(ctx context.Context, req *devicev1.ListRuleScopeRequest, _ ...grpc.CallOption) (*devicev1.ListRuleScopeResponse, error) {
	s.check(ctx, req.GetTenantId())
	return s.snapshots[req.GetPageToken()], s.err
}

func (s *scopeRPC) ListRuleScopeChanges(ctx context.Context, req *devicev1.ListRuleScopeChangesRequest, _ ...grpc.CallOption) (*devicev1.ListRuleScopeChangesResponse, error) {
	s.check(ctx, req.GetTenantId())
	if req.GetPageToken() != "" {
		require.Equal(s.t, int64(4), req.GetThroughSeq())
	}
	return s.changes[req.GetPageToken()], s.err
}

func (s *scopeRPC) BatchGetRuleScope(ctx context.Context, req *devicev1.BatchGetRuleScopeRequest, _ ...grpc.CallOption) (*devicev1.BatchGetRuleScopeResponse, error) {
	s.check(ctx, req.GetTenantId())
	return s.batch, s.err
}

func scopeDevice(id string, rev int64) *devicev1.RuleScopeRow {
	return &devicev1.RuleScopeRow{Item: &devicev1.RuleScopeRow_Device{Device: &devicev1.RuleScopeDevice{
		DeviceId: id, ProductId: testProduct, ProductKey: testPK, DeviceName: testDN, Found: true, Revision: rev,
	}}}
}

func scopeGroup(id, filter string) *devicev1.RuleScopeRow {
	typ := devicev1.DeviceGroup_TYPE_STATIC
	if filter != "" {
		typ = devicev1.DeviceGroup_TYPE_DYNAMIC
	}
	return &devicev1.RuleScopeRow{Item: &devicev1.RuleScopeRow_Group{Group: &devicev1.RuleScopeGroup{
		GroupId: id, Found: true, Type: typ, Filter: filter, Revision: 1,
	}}}
}

func scopeMember(groupID, deviceID string) *devicev1.RuleScopeRow {
	return &devicev1.RuleScopeRow{Item: &devicev1.RuleScopeRow_Member{Member: &devicev1.RuleScopeMember{
		GroupId: groupID, DeviceId: deviceID,
	}}}
}

func scopeChange(seq int64, ordinal, count int32, before, after *devicev1.RuleScopeRow) *devicev1.RuleScopeChange {
	return &devicev1.RuleScopeChange{
		ScopeSeq: seq, Ordinal: ordinal, PartCount: count,
		ChangedAt: timestamppb.New(time.Unix(seq, 1000)), Before: before, After: after,
	}
}

func scopeSource(t *testing.T) *scopeRPC {
	m := scopeMember(groupOne, testDevice)
	d := scopeDevice(testDevice, 1)
	g := scopeGroup(groupOne, "")
	return &scopeRPC{t: t, snapshots: map[string]*devicev1.ListRuleScopeResponse{
		"":  {Rows: []*devicev1.RuleScopeRow{d}, BaseSeq: 2, NextPageToken: "d", NextSection: sectionDevice},
		"d": {Rows: []*devicev1.RuleScopeRow{scopeDevice(otherDevice, 1)}, BaseSeq: 2, NextPageToken: "g", NextSection: sectionGroup},
		"g": {Rows: []*devicev1.RuleScopeRow{g, scopeGroup(groupTwo, "name != \"demo\"")}, BaseSeq: 2, NextPageToken: "m", NextSection: sectionMember},
		"m": {Rows: []*devicev1.RuleScopeRow{m, scopeMember(groupOne, otherDevice)}, BaseSeq: 2},
	}, changes: map[string]*devicev1.ListRuleScopeChangesResponse{
		"": {ThroughSeq: 4, HeadSeq: 4, NextPageToken: "c", Changes: []*devicev1.RuleScopeChange{scopeChange(3, 0, 2, m, nil)}},
		"c": {ThroughSeq: 4, HeadSeq: 5, Changes: []*devicev1.RuleScopeChange{
			scopeChange(3, 1, 2, d, scopeDevice(testDevice, 2)), scopeChange(4, 0, 1, nil, m),
		}},
	}, batch: &devicev1.BatchGetRuleScopeResponse{
		Devices:  []*devicev1.RuleScopeDevice{d.GetDevice(), {DeviceId: otherDevice}},
		Groups:   []*devicev1.RuleScopeGroup{g.GetGroup(), {GroupId: groupTwo}},
		ScopeSeq: 5, Membership: []uint32{1, 0},
	}}
}

func TestRuleScopeSnapshotChangesAndBatches(t *testing.T) {
	t.Parallel()
	ctx := metadata.AppendToOutgoingContext(principal.WithToken(t.Context(), "user"), grpcx.HeaderPrincipal, "user")
	rpc := scopeSource(t)
	c := NewScopeClient(rpc)
	s, err := c.ScopeSnapshot(ctx, testTenant)
	require.NoError(t, err)
	require.Equal(t, testTenant, s.TenantID)
	require.Equal(t, int64(4), s.Seq)
	require.Equal(t, int64(2), s.Devices[testDevice].GetRevision())
	isDynamic := func(g *devicev1.RuleScopeGroup, d *devicev1.RuleScopeDevice) (bool, error) {
		return g.GetGroupId() == groupTwo && d.GetDeviceId() == testDevice, nil
	}
	ids, err := s.GroupIDs(testDevice, isDynamic)
	require.NoError(t, err)
	require.Equal(t, []string{groupOne, groupTwo}, ids)
	_, err = s.GroupIDs(testDevice, nil)
	require.Error(t, err)
	_, err = s.GroupIDs("absent", isDynamic)
	require.Error(t, err)
	_, err = s.GroupIDs(testDevice, func(*devicev1.RuleScopeGroup, *devicev1.RuleScopeDevice) (bool, error) {
		return false, context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)

	changes, head, err := c.ScopeChanges(ctx, testTenant, 2)
	require.NoError(t, err)
	require.Equal(t, s.Seq, head)
	require.Len(t, changes, 3)
	require.NotNil(t, changes[0].GetBefore().GetMember())
	require.NotNil(t, changes[2].GetAfter().GetMember())
	v := s.Clone()
	require.NoError(t, v.Apply([]*devicev1.RuleScopeChange{
		scopeChange(5, 0, 1, scopeGroup(groupOne, ""), nil),
		scopeChange(6, 0, 1, scopeDevice(otherDevice, 1), nil),
	}))
	require.Empty(t, v.Membership[testDevice])
	require.NotContains(t, v.Devices, otherDevice)
	require.True(t, s.Membership[testDevice][groupOne])
	require.Contains(t, s.Devices, otherDevice)
	v.Membership[otherDevice] = map[string]bool{groupOne: true}
	v.Membership[testDevice] = map[string]bool{groupTwo: true}
	v.removeDanglingMembers()
	require.Empty(t, v.Membership[testDevice])
	require.NotContains(t, v.Membership, otherDevice)
	require.NoError(t, c.Close(ctx))
}

func TestRuleScopeRejectsIncompleteScan(t *testing.T) {
	t.Parallel()
	for name, alter := range map[string]func(*scopeRPC){
		"rpc":           func(s *scopeRPC) { s.err = context.Canceled },
		"base":          func(s *scopeRPC) { s.snapshots["d"].BaseSeq = 1 },
		"outOfOrder":    func(s *scopeRPC) { s.snapshots["d"].Rows = s.snapshots[""].Rows },
		"skipGroup":     func(s *scopeRPC) { s.snapshots[""].NextSection = sectionMember },
		"short":         func(s *scopeRPC) { s.snapshots["d"].NextPageToken = "" },
		"loop":          func(s *scopeRPC) { s.snapshots["g"].NextPageToken = "g" },
		"unknown":       func(s *scopeRPC) { delete(s.snapshots, "g") },
		"badMember":     func(s *scopeRPC) { s.snapshots["m"].Rows[0].GetMember().DeviceId = "" },
		"badDevice":     func(s *scopeRPC) { s.snapshots[""].Rows[0].GetDevice().Found = false },
		"badGroup":      func(s *scopeRPC) { s.snapshots["g"].Rows[0].GetGroup().Filter = "invalid" },
		"missingChange": func(s *scopeRPC) { delete(s.changes, "c") },
		"badSection":    func(s *scopeRPC) { s.snapshots["m"].NextSection = sectionMember },
	} {
		t.Run(name, func(t *testing.T) {
			rpc := scopeSource(t)
			alter(rpc)
			s, err := NewScopeClient(rpc).ScopeSnapshot(t.Context(), testTenant)
			require.Error(t, err)
			require.Nil(t, s)
		})
	}
	require.Equal(t, -1, sectionLimit(0))
}

func TestRuleScopeRejectsIncompleteChanges(t *testing.T) {
	t.Parallel()
	for name, alter := range map[string]func(*scopeRPC){
		"rpc":               func(s *scopeRPC) { s.err = context.Canceled },
		"floor":             func(s *scopeRPC) { s.changes[""].FloorSeq = 3 },
		"versionRollback":   func(s *scopeRPC) { s.changes["c"].HeadSeq = 3 },
		"movingThrough":     func(s *scopeRPC) { s.changes["c"].ThroughSeq = 5 },
		"emptyContinuation": func(s *scopeRPC) { s.changes[""].Changes = nil },
		"earlyEnd":          func(s *scopeRPC) { s.changes[""].NextPageToken = "" },
		"badContinuation":   func(s *scopeRPC) { s.changes["c"].NextPageToken = "x" },
		"skipTxn":           func(s *scopeRPC) { s.changes["c"].Changes[1].ScopeSeq = 5 },
		"skipOrdinal":       func(s *scopeRPC) { s.changes["c"].Changes[0].Ordinal = 2 },
		"parts":             func(s *scopeRPC) { s.changes["c"].Changes[0].PartCount = 3 },
		"duplicateTime":     func(s *scopeRPC) { s.changes["c"].Changes[1].ChangedAt = s.changes[""].Changes[0].ChangedAt },
		"missingImage":      func(s *scopeRPC) { s.changes["c"].Changes[1].After = nil },
		"wrongKey":          func(s *scopeRPC) { s.changes["c"].Changes[0].After = scopeDevice(otherDevice, 2) },
		"badRevision":       func(s *scopeRPC) { s.changes["c"].Changes[0].After = scopeDevice(testDevice, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			rpc := scopeSource(t)
			alter(rpc)
			changes, head, err := NewScopeClient(rpc).ScopeChanges(t.Context(), testTenant, 2)
			require.Error(t, err)
			require.Empty(t, changes)
			require.Zero(t, head)
			if rpc.err == nil {
				require.Equal(t, "DEVICE_RULE_SCOPE_GAP", errorx.ReasonOf(err))
			}
		})
	}
	s := &RuleScope{Seq: 3}
	require.Error(t, s.Apply([]*devicev1.RuleScopeChange{scopeChange(5, 0, 1, nil, scopeDevice(testDevice, 1))}))
	require.Error(t, s.Apply([]*devicev1.RuleScopeChange{scopeChange(4, 0, 2, nil, scopeDevice(testDevice, 1))}))
	require.Equal(t, int64(3), s.Seq)
	g := scopeGroup(groupOne, "")
	updated := proto.CloneOf(g)
	updated.GetGroup().Revision++
	require.True(t, validImages(g, updated))
}

func TestRuleScopeBatch(t *testing.T) {
	t.Parallel()
	for name, alter := range map[string]func(*scopeRPC){
		"rpc":             func(s *scopeRPC) { s.err = context.Canceled },
		"missingResponse": func(s *scopeRPC) { s.batch = nil },
		"partial":         func(s *scopeRPC) { s.batch.Membership = nil },
		"wrongDevice":     func(s *scopeRPC) { s.batch.Devices[0].DeviceId = otherDevice },
		"wrongGroup":      func(s *scopeRPC) { s.batch.Groups[0].GroupId = groupTwo },
		"badState":        func(s *scopeRPC) { s.batch.Devices[0].Connectivity = &devicev1.DeviceConnectivity{Epoch: 1} },
		"missingState":    func(s *scopeRPC) { s.batch.Devices[0].Connectivity = nil },
		"unknownMember":   func(s *scopeRPC) { s.batch.Membership[0] = 2 },
		"wrongMissing":    func(s *scopeRPC) { s.batch.Membership[1] = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			rpc := scopeSource(t)
			alter(rpc)
			_, err := NewScopeClient(rpc).BatchScope(t.Context(), testTenant, []string{testDevice, otherDevice}, []string{groupOne, groupTwo}, true)
			require.Error(t, err)
		})
	}
	rpc := scopeSource(t)
	c := NewScopeClient(rpc)
	_, err := c.BatchScope(t.Context(), testTenant, nil, nil, true)
	require.Error(t, err)
	for _, state := range []*devicev1.DeviceConnectivity{nil, {}, {Epoch: 1, State: devicev1.DeviceConnectivity_STATE_OFFLINE, ChangeTime: timestamppb.New(time.Unix(3, 0))}} {
		rpc.batch.Devices[0].Connectivity = state
		got, err := c.BatchScope(t.Context(), testTenant, []string{testDevice, otherDevice}, []string{groupOne, groupTwo}, state != nil)
		require.NoError(t, err)
		require.Equal(t, uint32(1), got.GetMembership()[0])
	}
}

func TestRuleScopeHints(t *testing.T) {
	t.Parallel()
	at := timestamppb.New(time.Unix(25, 123000))
	var wakes, resets int
	handlers := ScopeHandlers(func(tenant string, seq int64) {
		require.Equal(t, testTenant, tenant)
		require.Equal(t, int64(5), seq)
		wakes++
	}, func() { resets++ })
	for i, h := range handlers {
		h.Reset()
		typ := h.Subject()[4:]
		var body proto.Message = &devicev1.DeviceUpdatedPayload{ScopeSeq: 5, ChangedAt: at}
		if i == 1 {
			body = &devicev1.GroupMembersChangedPayload{ScopeSeq: 5, ChangedAt: at, Kind: devicev1.GroupMembersChangedPayload_KIND_MEMBERS}
		}
		payload, err := anypb.New(body)
		require.NoError(t, err)
		e := &eventv1.DomainEvent{
			Source: "device", Type: typ, Id: testDevice, TenantId: testTenant, AggregateId: testTenant, AggregateType: "device_scope",
			OccurTime: at, AggregateVersion: 5, Payload: payload, Actor: &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, Id: "device"},
		}
		data, err := proto.Marshal(e)
		require.NoError(t, err)
		msg := &mq.Message{Subject: h.Subject(), Data: data, Header: nats.Header{
			mq.HeaderSource: {"/iot/device"}, mq.HeaderID: {testDevice}, mq.HeaderMsgID: {testDevice},
			mq.HeaderSpecVersion: {mq.SpecVersion}, mq.HeaderContentType: {mq.ContentTypeProto},
			mq.HeaderType: {"iot." + typ + ".v1"}, mq.HeaderTenant: {testTenant}, mq.HeaderTime: {at.AsTime().Format(mq.TimeLayout)},
		}}
		require.NoError(t, h.Handle(t.Context(), msg))
		for _, key := range []string{mq.HeaderTenant, mq.HeaderSource, mq.HeaderID, mq.HeaderTime, mq.HeaderMsgID, mq.HeaderType} {
			val := msg.Header.Get(key)
			msg.Header.Set(key, "incorrect")
			require.Error(t, h.Handle(t.Context(), msg), key)
			msg.Header.Set(key, val)
		}
		msg.Data = []byte("not a proto")
		require.Error(t, h.Handle(t.Context(), msg))
		require.Error(t, h.Handle(t.Context(), nil))
	}
	require.Equal(t, 2, wakes)
	require.Equal(t, 2, resets)
}
