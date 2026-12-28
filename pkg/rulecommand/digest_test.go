package rulecommand

import (
	"bytes"
	"encoding/hex"
	"math"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
)

func sample() *commandv1.IssueRuleCommandRequest {
	return &commandv1.IssueRuleCommandRequest{
		TenantId:     "019438ff-4088-73b2-9886-d57aafc45ead",
		RuleId:       "019438ff-4088-73b2-9886-d57aafc45eae",
		VersionId:    "019438ff-4088-73b2-9886-d57aafc45eaf",
		ActionId:     "019438ff-4088-73b2-9886-d57aafc45eb0",
		RequestId:    "a69db57b-3c07-4437-99a7-4872ad91e516",
		DeviceId:     "019438ff-4088-73b2-9886-d57aafc45eb1",
		RootMid:      "019438ff-4088-73b2-9886-d57aafc45eb2",
		CausationMid: "019438ff-4088-73b2-9886-d57aafc45eb3",
		Hop:          2,
		IssueTime:    timestamppb.New(time.Unix(1736123456, 234)),
		ExpireTime:   timestamppb.New(time.Unix(1736127056, 234)),
		Grant: &commandv1.RuleCommandGrant{
			AuthorizerId: "019438ff-4088-73b2-9886-d57aafc45eb4",
			ProductId:    "019438ff-4088-73b2-9886-d57aafc45eb5",
			TenantEpoch:  1, PrincipalEpoch: 2, GrantEpoch: 3, ModelVersion: 4, ScriptVersion: 5,
			TargetPolicyRevision: 6, MembershipDigest: bytes.Repeat([]byte{5}, 32),
			TargetPolicyDigest:  bytes.Repeat([]byte{4}, 32),
			RequiredPermissions: []string{"command:property:set", "device:device:read", "product:thingModel:read", "rule:rule:publish"},
		},
		Action: &commandv1.IssueRuleCommandRequest_Set{Set: &commandv1.RuleSet{
			Properties: &structpb.Struct{Fields: map[string]*structpb.Value{
				"mode": structpb.NewNumberValue(0), "speed": structpb.NewStringValue("4294967294"),
			}},
			Ttl: durationpb.New(30 * time.Second),
		}},
	}
}

func TestDigest(t *testing.T) {
	r := sample()
	h, err := Digest(r)
	require.NoError(t, err)
	require.Equal(t, "1b12332861ebc147887e61634f211b7e1f920e9587ebd3efc5fedaeb81c0f19e", hex.EncodeToString(h[:]))
	r.GetSet().Properties.Fields["mode"] = structpb.NewNumberValue(math.Copysign(0, -1))
	for range 20 {
		actual, err := Digest(r)
		require.NoError(t, err)
		require.Equal(t, h, actual)
	}
	for name, change := range map[string]func(*commandv1.IssueRuleCommandRequest){
		"action":    func(r *commandv1.IssueRuleCommandRequest) { r.ActionId = uuid.NewV7().String() },
		"request":   func(r *commandv1.IssueRuleCommandRequest) { r.RequestId = uuid.NewV4().String() },
		"causation": func(r *commandv1.IssueRuleCommandRequest) { r.CausationMid = r.RootMid },
		"expiry":    func(r *commandv1.IssueRuleCommandRequest) { r.ExpireTime.Nanos++ },
		"device":    func(r *commandv1.IssueRuleCommandRequest) { r.DeviceId = uuid.NewV7().String() },
		"grant":     func(r *commandv1.IssueRuleCommandRequest) { r.Grant.GrantEpoch++ },
		"principal": func(r *commandv1.IssueRuleCommandRequest) { r.Grant.PrincipalEpoch++ },
		"member":    func(r *commandv1.IssueRuleCommandRequest) { r.Grant.MembershipDigest[0]++ },
		"policy":    func(r *commandv1.IssueRuleCommandRequest) { r.Grant.TargetPolicyDigest[0]++ },
		"arg": func(r *commandv1.IssueRuleCommandRequest) {
			r.GetSet().Properties.Fields["mode"] = structpb.NewNumberValue(1)
		},
		"ttl": func(r *commandv1.IssueRuleCommandRequest) { r.GetSet().Ttl.Seconds++ },
		"invoke": func(r *commandv1.IssueRuleCommandRequest) {
			r.Action = &commandv1.IssueRuleCommandRequest_Invoke{Invoke: &commandv1.RuleInvoke{ServiceId: "fan"}}
		},
		"message": func(r *commandv1.IssueRuleCommandRequest) {
			r.Action = &commandv1.IssueRuleCommandRequest_Message{Message: &commandv1.RuleMessage{Path: "fan", Payload: []byte("on")}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			q := proto.CloneOf(r)
			change(q)
			changed, err := Digest(q)
			require.NoError(t, err)
			require.NotEqual(t, h, changed)
		})
	}
}

func TestRejectMalformed(t *testing.T) {
	_, err := Digest(nil)
	require.Error(t, err)
	for name, change := range map[string]func(*commandv1.IssueRuleCommandRequest){
		"action":      func(r *commandv1.IssueRuleCommandRequest) { r.Action = nil },
		"nil set":     func(r *commandv1.IssueRuleCommandRequest) { r.Action = &commandv1.IssueRuleCommandRequest_Set{} },
		"nil invoke":  func(r *commandv1.IssueRuleCommandRequest) { r.Action = &commandv1.IssueRuleCommandRequest_Invoke{} },
		"nil message": func(r *commandv1.IssueRuleCommandRequest) { r.Action = &commandv1.IssueRuleCommandRequest_Message{} },
		"request":     func(r *commandv1.IssueRuleCommandRequest) { r.RequestId = r.RuleId },
		"zero":        func(r *commandv1.IssueRuleCommandRequest) { r.DeviceId = uuid.Nil().String() },
		"grant":       func(r *commandv1.IssueRuleCommandRequest) { r.Grant.GrantEpoch = 0 },
		"wildcard":    func(r *commandv1.IssueRuleCommandRequest) { r.Grant.RequiredPermissions = []string{"command:*:*"} },
		"order": func(r *commandv1.IssueRuleCommandRequest) {
			r.Grant.RequiredPermissions = []string{"device:device:read", "command:property:set"}
		},
		"expired": func(r *commandv1.IssueRuleCommandRequest) { r.ExpireTime = r.IssueTime },
		"long":    func(r *commandv1.IssueRuleCommandRequest) { r.ExpireTime.Seconds += 86400 },
		"hop":     func(r *commandv1.IssueRuleCommandRequest) { r.Hop = 9 },
		"nan": func(r *commandv1.IssueRuleCommandRequest) {
			r.GetSet().Properties.Fields["x"] = structpb.NewNumberValue(math.NaN())
		},
		"both": func(r *commandv1.IssueRuleCommandRequest) {
			r.Action = &commandv1.IssueRuleCommandRequest_Invoke{Invoke: &commandv1.RuleInvoke{ServiceId: "fan", Timeout: durationpb.New(time.Second), Ttl: durationpb.New(time.Minute)}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := sample()
			change(r)
			_, err := Digest(r)
			require.Error(t, err)
		})
	}
}

func TestMessageDefaults(t *testing.T) {
	r := sample()
	msg := &commandv1.RuleMessage{Path: "fan/speed", Payload: []byte{0, 1, 2}}
	r.Action = &commandv1.IssueRuleCommandRequest_Message{Message: msg}
	h, err := Digest(r)
	require.NoError(t, err)
	msg.Qos = new(int32(1))
	q, err := Digest(r)
	require.NoError(t, err)
	require.Equal(t, h, q)
	msg.Qos = new(int32(0))
	other, err := Digest(r)
	require.NoError(t, err)
	require.NotEqual(t, h, other)
}
