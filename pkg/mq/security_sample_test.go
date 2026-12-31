package mq

import (
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func TestSecuritySampleContracts(t *testing.T) {
	outer := validatedEventSample(t, CETypeDataSecuritySampled, &eventv1.DomainEvent{})
	require.Equal(t, "data", outer.GetSource())
	require.Equal(t, outer.GetTenantId(), outer.GetAggregateId())
	var sample eventv1.SecuritySample
	require.NoError(t, outer.GetPayload().UnmarshalTo(&sample))
	require.NoError(t, protovalidate.Validate(&sample))
	require.Equal(t, outer.GetTenantId(), sample.GetSubjectId())
	require.Equal(t, eventv1.SecuritySample_SCOPE_QUOTA_PRODUCTS, sample.GetScope())
	require.Equal(t, int64(100), sample.GetLimit())
	require.Equal(t, int64(90), sample.GetValue())

	// 样本本身不含发布者，按种类与范围检查一次。发布者由外层信封和策略核对。
	pairs := make(map[[2]int32]bool)
	seen := make(map[[2]int32]bool)
	for _, tc := range testutil.SecurityOrigins() {
		require.Equal(t, "SCOPE_"+tc.Scope, eventv1.SecuritySample_Scope(tc.ScopeID).String())
		require.Equal(t, "KIND_"+tc.Kind, eventv1.SecuritySample_Kind(tc.KindID).String())
		pairs[[2]int32{tc.KindID, tc.ScopeID}] = true
	}
	for tc, valid := range testutil.SecurityMatrix() {
		platform := &alarmv1.AlarmPlatform{Source: tc.Source, Kind: tc.Kind, Scope: tc.Scope}
		require.Equal(t, valid, protovalidate.Validate(platform) == nil, tc)
		pair := [2]int32{tc.KindID, tc.ScopeID}
		if _, checked := seen[pair]; checked {
			continue
		}
		seen[pair] = true
		sample.Kind, sample.Scope = eventv1.SecuritySample_Kind(tc.KindID), eventv1.SecuritySample_Scope(tc.ScopeID)
		sample.Limit = nil
		if tc.Kind == "QUOTA_NEAR_LIMIT" {
			sample.Limit = new(int64(100))
		}
		require.Equal(t, pairs[pair], protovalidate.Validate(&sample) == nil, tc)
		if sample.Limit == nil {
			sample.Limit = new(int64(100))
		} else {
			sample.Limit = nil
		}
		require.Error(t, protovalidate.Validate(&sample), tc)
	}
}

func TestAlarmQuotaSampleLimit(t *testing.T) {
	now := timestamppb.New(time.Date(2026, 12, 31, 1, 0, 0, 0, time.UTC))
	s := &alarmv1.AlarmSample{
		Platform:  &alarmv1.AlarmPlatform{Source: "data", Kind: "QUOTA_NEAR_LIMIT", Scope: "QUOTA_RULES"},
		EventTime: now, ReceiveTime: now, Value: 90,
	}
	require.NoError(t, protovalidate.Validate(s))
	s.Limit = new(int64(0))
	require.Error(t, protovalidate.Validate(s))
	s.Limit = new(int64(100))
	require.NoError(t, protovalidate.Validate(s))
	s.Platform = &alarmv1.AlarmPlatform{Source: "device", Kind: "REGISTRATION_ANOMALY", Scope: "REGISTRATION"}
	require.Error(t, protovalidate.Validate(s))
	s.Platform = nil
	require.Error(t, protovalidate.Validate(s))
}
