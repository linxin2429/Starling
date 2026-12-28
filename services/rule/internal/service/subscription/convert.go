package subscription

import (
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

func stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

func inputSub(r *v1.RuleSubscription) (biz.Subscription, error) {
	sub := biz.Subscription{
		DisplayName: r.GetDisplayName(), Schema: r.GetSchemaRevision(),
		Retention: biz.Retention{Duration: r.GetRetentionDuration().AsDuration(), Count: r.GetMaxMessages()},
	}
	for _, source := range r.GetSources() {
		p := source.GetProduct()
		if p != "" {
			id, err := aip.ParseName(p, "products", biz.ErrInvalid)
			if err != nil || !valid(id.String(), 7) || p != "products/"+id.String() {
				return biz.Subscription{}, biz.ErrInvalid
			}
			p = id.String()
		}
		sub.Sources = append(sub.Sources, biz.Source{
			Product: p, TopicClass: source.GetTopicClass(),
			Kind: strings.TrimPrefix(source.GetKind().String(), "KIND_"),
		})
	}
	for _, field := range r.GetProjection() {
		if field == nil {
			return biz.Subscription{}, biz.ErrInvalid
		}
		sub.Fields = append(sub.Fields, biz.Field{
			SourcePath: field.GetSourcePath(), OutputName: field.GetOutputName(), Unit: field.GetUnit(),
			Type:      strings.TrimPrefix(field.GetScalarType().String(), "TYPE_"),
			Precision: field.Precision, SkipMissing: field.GetSkipMissing(),
		})
	}
	return sub, nil
}

func outputSub(s biz.Subscription) *v1.RuleSubscription {
	result := &v1.RuleSubscription{
		Name: collection + "/" + s.ID, DisplayName: s.DisplayName, SchemaRevision: s.Schema,
		RetentionDuration: durationpb.New(s.Retention.Duration), MaxMessages: s.Retention.Count,
		State: v1.RuleSubscription_STATE_DISABLED, Revision: s.Revision, Etag: aip.Etag(s.Revision),
		CreateTime: stamp(s.Created), UpdateTime: stamp(s.Updated),
	}
	if s.Enabled {
		result.State = v1.RuleSubscription_STATE_ENABLED
	}
	for _, source := range s.Sources {
		field := &v1.SubscriptionSource{
			TopicClass: source.TopicClass,
			Kind:       v1.SubscriptionSource_Kind(v1.SubscriptionSource_Kind_value["KIND_"+source.Kind]),
		}
		if source.Product != "" {
			field.Product = "products/" + source.Product
		}
		result.Sources = append(result.Sources, field)
	}
	for _, f := range s.Fields {
		result.Projection = append(result.Projection, &v1.SubscriptionField{
			SourcePath: f.SourcePath, OutputName: f.OutputName, Unit: f.Unit,
			Precision: f.Precision, SkipMissing: f.SkipMissing,
			ScalarType: v1.SubscriptionField_Type(v1.SubscriptionField_Type_value["TYPE_"+f.Type]),
		})
	}
	return result
}

func inputGroup(r *v1.SubscriptionGroup) (biz.Group, error) {
	group := biz.Group{
		DisplayName: r.GetDisplayName(), Lease: r.GetLeaseDuration().AsDuration(),
		Window: r.GetMaxInflight(), Start: strings.TrimPrefix(r.GetStart().String(), "START_"),
	}
	for _, name := range r.GetApps() {
		id, err := aip.ParseName(name, "apps", biz.ErrInvalid)
		if err != nil || !valid(id.String(), 7) || name != "apps/"+id.String() {
			return biz.Group{}, biz.ErrInvalid
		}
		group.Apps = append(group.Apps, id.String())
	}
	return group, nil
}

func state(view biz.GroupView) v1.SubscriptionGroup_State {
	if view.Gap != nil {
		return v1.SubscriptionGroup_STATE_GAP
	}
	if view.Group.Paused {
		return v1.SubscriptionGroup_STATE_PAUSED
	}
	return v1.SubscriptionGroup_STATE_ACTIVE
}

func outputGroup(sub string, v biz.GroupView) *v1.SubscriptionGroup {
	g, h := v.Group, v.Head
	result := &v1.SubscriptionGroup{
		Name: groupName(sub, g.ID), DisplayName: g.DisplayName,
		Start:         v1.SubscriptionGroup_Start(v1.SubscriptionGroup_Start_value["START_"+g.Start]),
		LeaseDuration: durationpb.New(g.Lease), MaxInflight: g.Window, State: state(v),
		Generation: g.Generation, Anchor: g.Anchor, Committed: g.Committed, Issued: g.Issued, Tail: h.Tail,
		RetentionFloor: h.Floor, EarliestAvailable: h.Earliest, HistoryTruncated: h.Truncated,
		PoisonPosition: g.Poison, GroupRevision: g.ACL, CreateTime: stamp(g.Created), UpdateTime: stamp(g.Updated),
		Etag: aip.Etag(g.Revision),
	}
	for _, id := range g.Apps {
		result.Apps = append(result.Apps, "apps/"+id)
	}
	return result
}

func outputGap(g *biz.Gap) *v1.SubscriptionGroupGap {
	if g == nil {
		return nil
	}
	cause := v1.SubscriptionGroupGap_Cause_value["CAUSE_"+string(g.Cause)]
	return &v1.SubscriptionGroupGap{
		GapId: g.ID, Generation: g.Generation, FromPosition: g.Span.From,
		ThroughPosition: g.Span.Through, Cause: v1.SubscriptionGroupGap_Cause(cause),
		EarliestAvailable: g.Earliest, LastCommitted: g.Committed, Tail: g.Tail, CreateTime: stamp(g.Created),
		ResolveTime: stamp(g.Resolved),
	}
}

func outputRange(span biz.Span) *v1.SubscriptionPositionRange {
	if span.From == 0 {
		return nil
	}
	return &v1.SubscriptionPositionRange{FromPosition: span.From, ThroughPosition: span.Through}
}
