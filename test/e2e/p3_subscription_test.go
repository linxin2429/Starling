//go:build e2e

package e2e

import (
	"net/http"
	"net/url"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	device "github.com/linxin2429/Starling/sdk/device-go"
	"github.com/linxin2429/Starling/test/internal/p3check"
	"github.com/linxin2429/Starling/test/internal/subscriptionclient"
)

func p3TemperatureRule(action *rulev1.RuleActionNode) *rulev1.Rule {
	temp := rulev1.RuleValue_TYPE_DOUBLE
	return &rulev1.Rule{
		DisplayName: "验收采样 " + uuid.NewV4().String()[:8], Kind: rulev1.Rule_KIND_FORWARD,
		Definition: &rulev1.RuleDefinition{
			FormatVersion: 1, Trigger: &rulev1.RuleTrigger{Source: &rulev1.RuleTrigger_Property{Property: &rulev1.RulePropertyTrigger{Fields: []string{"temp"}, Primary: "temp"}}},
			Reads:   []*rulev1.RuleRead{{Alias: "temp", Type: temp, Unit: "℃", Source: &rulev1.RuleRead_Point{Point: &rulev1.RulePoint{PropertyId: "temp"}}}},
			EntryId: "send", Nodes: []*rulev1.RuleNode{{Id: "send", Version: 1, Config: &rulev1.RuleNode_Action{Action: action}}},
		},
	}
}

type p3Subscription struct {
	owner  tenantAPI
	sub    *rulev1.RuleSubscription
	client *subscriptionclient.Client
}

func (p tenantAPI) p3Subscribe(t *testing.T, product string, client *subscriptionclient.Client) p3Subscription {
	t.Helper()
	var sub rulev1.RuleSubscription
	p.p3Post(t, "ruleSubscriptions", &rulev1.RuleSubscription{
		DisplayName:       "验收温度 " + uuid.NewV4().String()[:8],
		Sources:           []*rulev1.SubscriptionSource{{Kind: rulev1.SubscriptionSource_KIND_PROPERTY, Product: product}},
		Projection:        []*rulev1.SubscriptionField{{SourcePath: "temp", OutputName: "temp", ScalarType: rulev1.SubscriptionField_TYPE_DOUBLE, Unit: "℃"}},
		RetentionDuration: durationpb.New(time.Hour), MaxMessages: 128,
	}, &sub)
	require.Equal(t, rulev1.RuleSubscription_STATE_DISABLED, sub.GetState())
	require.EqualValues(t, 1, sub.GetSchemaRevision())
	p.p3Post(t, sub.GetName()+":enable", &rulev1.EnableRuleSubscriptionRequest{
		Etag: sub.GetEtag(), Reason: "仅允许本场景的温度投影", RequestId: uuid.NewV4().String(),
	}, &sub)
	require.Equal(t, rulev1.RuleSubscription_STATE_ENABLED, sub.GetState())
	require.Positive(t, sub.GetRevision())
	return p3Subscription{owner: p, sub: &sub, client: client}
}

func (s p3Subscription) createGroup(t *testing.T, name string, lease time.Duration, apps ...string) *rulev1.SubscriptionGroup {
	t.Helper()
	var g rulev1.SubscriptionGroup
	s.owner.p3Post(t, s.sub.GetName()+"/groups", &rulev1.SubscriptionGroup{
		DisplayName: name, Apps: apps, Start: rulev1.SubscriptionGroup_START_EARLIEST,
		LeaseDuration: durationpb.New(lease), MaxInflight: 4,
	}, &g)
	require.Equal(t, rulev1.SubscriptionGroup_STATE_ACTIVE, g.GetState())
	require.Positive(t, g.GetGeneration())
	require.Equal(t, lease, g.GetLeaseDuration().AsDuration())
	require.Zero(t, g.GetCommitted())
	require.Zero(t, g.GetTail())
	require.NotEmpty(t, g.GetEtag())
	return &g
}

func (s p3Subscription) publish(t *testing.T, product, sensor string) *p3Rule {
	t.Helper()
	send := p3TemperatureRule(&rulev1.RuleActionNode{
		Inputs: []*rulev1.RuleAssignment{{Key: "temp", Type: rulev1.RuleValue_TYPE_DOUBLE, Unit: "℃", Source: &rulev1.RuleAssignment_Expression{Expression: "obs.temp"}}},
		Effect: &rulev1.RuleActionNode_Subscription{Subscription: &rulev1.RuleTarget{Target: s.sub.GetName(), Revision: s.sub.GetRevision()}},
	})
	r := s.owner.p3CreateRule(t, send, &rulev1.RuleBinding{DisplayName: "指定冷柜", Product: product, Devices: []string{sensor}})
	r.publish(t)
	return r
}

func (s p3Subscription) progress(t *testing.T, g *rulev1.SubscriptionGroup, committed int64) {
	t.Helper()
	var stats rulev1.SubscriptionGroupStats
	s.owner.p3Await(t, g.GetName()+":stats", &stats, func() bool { return stats.GetTail() >= 3 && stats.GetIndexing() == 0 })
	require.Equal(t, g.GetName(), stats.GetGroup())
	require.Equal(t, rulev1.SubscriptionGroup_STATE_ACTIVE, stats.GetState())
	require.Equal(t, g.GetGeneration(), stats.GetGeneration())
	require.EqualValues(t, 3, stats.GetTail())
	require.Equal(t, committed, stats.GetCommitted())
	require.Equal(t, 3-committed, stats.GetOutstanding())
	require.Zero(t, stats.GetInflight())
	require.Zero(t, stats.GetMissing())
	require.Nil(t, stats.GetGap())
}

func (s p3Subscription) pause(t *testing.T, g *rulev1.SubscriptionGroup) {
	t.Helper()
	s.owner.p3Post(t, g.GetName()+":pause", &rulev1.PauseSubscriptionGroupRequest{Etag: g.GetEtag(), Reason: "验证游标与回收条件", RequestId: uuid.NewV4().String()}, g)
	require.Equal(t, rulev1.SubscriptionGroup_STATE_PAUSED, g.GetState())
}

// seek 必须先预览，再确认将重见的精确范围。旧代的回执不能提交新代的消息。
func (s p3Subscription) seek(t *testing.T, g *rulev1.SubscriptionGroup, msg *rulev1.SubscriptionDelivery) {
	t.Helper()
	s.pause(t, g)
	previous := g.GetGeneration()
	query := url.Values{"etag": {g.GetEtag()}, "targetPosition": {"3"}}
	var p rulev1.PreviewSubscriptionGroupSeekResponse
	s.owner.call(t, http.MethodGet, "/api/v1/"+g.GetName()+":previewSeek?"+query.Encode(), nil).decodePrivate(t, &p)
	require.Equal(t, previous, p.GetGeneration())
	require.EqualValues(t, 3, p.GetRepeatedPrefix().GetFromPosition())
	require.EqualValues(t, 3, p.GetRepeatedPrefix().GetThroughPosition())
	require.Empty(t, p.GetSkipped())
	require.Len(t, p.GetDiffDigest(), 32)
	request := &rulev1.SeekSubscriptionGroupRequest{
		Etag: g.GetEtag(), Generation: previous, TargetPosition: 3,
		DiffDigest: p.GetDiffDigest(), Reason: "仅回看最后一个位置", RequestId: uuid.NewV4().String(),
	}
	invalid := s.owner.call(t, http.MethodPost, "/api/v1/"+g.GetName()+":seek", request)
	require.Equal(t, http.StatusBadRequest, invalid.status, invalid.body.Reason)
	request.AcceptDuplicates = true
	request.RequestId = uuid.NewV4().String()
	s.owner.p3Post(t, g.GetName()+":seek", request, g)
	require.Equal(t, previous+1, g.GetGeneration())
	require.EqualValues(t, 2, g.GetCommitted())
	require.Equal(t, rulev1.SubscriptionGroup_STATE_PAUSED, g.GetState())
	s.owner.p3Post(t, g.GetName()+":resume", &rulev1.ResumeSubscriptionGroupRequest{Etag: g.GetEtag(), Reason: "读取已确认的重复范围", RequestId: uuid.NewV4().String()}, g)
	require.Equal(t, rulev1.SubscriptionGroup_STATE_ACTIVE, g.GetState())
	replay := s.pull(t, g, 1)[0]
	require.Equal(t, msg.GetMessageId(), replay.GetMessageId())
	require.Equal(t, msg.GetPosition(), replay.GetPosition())
	require.True(t, msg.GetReceiptToken() != replay.GetReceiptToken())
	s.ack(t, g, msg, rulev1.SubscriptionReceiptResult_RESULT_STALE_RECEIPT, 2)
	s.ack(t, g, replay, rulev1.SubscriptionReceiptResult_RESULT_ACKED, 3)
}

func (s p3Subscription) remove(t *testing.T, groups ...*rulev1.SubscriptionGroup) {
	t.Helper()
	drop := func(name, etag string) {
		reply := s.owner.call(t, http.MethodDelete, "/api/v1/"+name+"?etag="+url.QueryEscape(etag), nil)
		require.Equal(t, 2, reply.status/100, reply.body.Reason)
		s.owner.p3Hidden(t, name, errorx.ReasonNotFound)
	}
	for _, g := range groups {
		s.pause(t, g)
		require.Equal(t, g.GetTail(), g.GetCommitted())
		drop(g.GetName(), g.GetEtag())
	}
	s.owner.p3Post(t, s.sub.GetName()+":disable", &rulev1.DisableRuleSubscriptionRequest{
		Etag: s.sub.GetEtag(), Reason: "回收测试订阅", RequestId: uuid.NewV4().String(),
	}, s.sub)
	require.Equal(t, rulev1.RuleSubscription_STATE_DISABLED, s.sub.GetState())
	drop(s.sub.GetName(), s.sub.GetEtag())
}

// TestP3Subscription 验证真实上行、规则动作、SUB 索引、HTTPS / WSS 两组独立游标及在线撤权。
func TestP3Subscription(t *testing.T) {
	g := newGateway(t)
	p := g.p3Subscriber(t)
	_, other := g.tenantAdmin(t)
	product := p.p3SeedProduct(t, "subscriber", p3Model)
	sensor, deviceClient := product.p3SeedDevice(t)
	sdkRun(t, deviceClient)
	product.state(t, sensor, devicev1.Device_STATE_ONLINE)
	app, client := p.p3App(t, "rule:subscriptionGroup:read", "rule:subscriptionGroup:pull", "rule:subscriptionGroup:extend",
		"rule:subscriptionGroup:ack", "rule:subscriptionGroup:nack", "rule:subscriptionGroup:issueTicket",
		"device:device:read", "product:thingModel:read", "data:property:read")
	restricted, limited := p.p3App(t, "rule:subscriptionGroup:pull")
	s := p.p3Subscribe(t, product.product.GetName(), client)
	httpGroup := s.createGroup(t, "https", 30*time.Second, app.GetName(), restricted.GetName())
	wsGroup := s.createGroup(t, "wss", 10*time.Second, app.GetName())
	other.p3Hidden(t, s.sub.GetName(), errorx.ReasonNotFound)
	other.p3Hidden(t, httpGroup.GetName(), errorx.ReasonNotFound)
	r := s.publish(t, product.product.GetName(), sensor.GetName())
	start := clock.Real().Now().Truncate(time.Millisecond)
	values := []float64{6.5, 7.5, 8.5}
	reports := make([]p3check.TemperatureSample, 0, len(values))
	for i, temp := range values {
		at := start.Add(time.Duration(i) * time.Second)
		p3At(t, at)
		id := p3Report(t, deviceClient, at, device.Properties{"temp": temp, "seq": int64(i + 1)})
		reports = append(reports, p3check.TemperatureSample{DeviceMessageID: id, At: at, Temperature: temp})
	}
	s.progress(t, httpGroup, 0)
	s.progress(t, wsGroup, 0)
	p3PullDenied(t, limited, httpGroup, http.StatusForbidden, errorx.ReasonPermissionDenied)
	p3PullDenied(t, limited, wsGroup, http.StatusNotFound, errorx.ReasonNotFound)
	deliveries := s.httpReceipts(t, httpGroup, app.GetName())
	p3PullDenied(t, limited, httpGroup, http.StatusNotFound, errorx.ReasonNotFound)
	s.progress(t, httpGroup, 3)
	s.progress(t, wsGroup, 0)
	s.seek(t, httpGroup, deliveries[2])
	s.progress(t, httpGroup, 3)
	session := s.wsReceipts(t, wsGroup, deliveries)
	s.progress(t, wsGroup, 3)
	s.revoke(t, app, session)
	r.p3MatchDeliveries(t, sensor.GetName(), reports, deliveries)
	r.remove(t)
	s.remove(t, httpGroup, wsGroup)
}

// SUB 中的 message_id 必须逐条指回同一规则的持久动作，换组、重投及回看不会产生新执行。
func (r *p3Rule) p3MatchDeliveries(t *testing.T, sensor string, reports []p3check.TemperatureSample, list []*rulev1.SubscriptionDelivery) {
	t.Helper()
	require.NotEmpty(t, reports)
	window := dataRange(reports[0].At.Add(-time.Second), clock.Real().Now().Add(time.Second))
	var logs datav1.ListMessageLogsResponse
	r.owner.p3Await(t, sensor+"/messageLogs?"+window.Encode(), &logs, func() bool {
		return len(logs.GetMessageLogs()) >= len(reports)
	})
	require.Empty(t, logs.GetNextPageToken())
	query := url.Values{"filter": {"rule = \"" + r.rule.GetName() + "\""}}
	var page rulev1.ListRuleExecutionsResponse
	r.owner.call(t, http.MethodGet, "/api/v1/ruleExecutions?"+query.Encode(), nil).decodePrivate(t, &page)
	require.Len(t, page.GetRuleExecutions(), len(list))
	require.Empty(t, page.GetNextPageToken())
	actions := make([]p3check.ProjectedAction, 0, len(list))
	for _, item := range page.GetRuleExecutions() {
		run, action := r.singleAction(t, item.GetName(), "send")
		actions = append(actions, p3check.ProjectedAction{Execution: run, Action: action})
	}
	require.NoError(t, p3check.CheckTemperatures(p3ID(t, sensor), reports, logs.GetMessageLogs(), actions, list))
}
