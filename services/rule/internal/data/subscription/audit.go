package subscription

import (
	"context"
	"strconv"

	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/principal"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// 审计只从白名单取值，不序列化内部快照、授权上下文、请求正文或原始响应。
func (s *Store) record(ctx context.Context, tx *gorm.DB, tr *transition) error {
	before, err := structpb.NewStruct(summary(tr.old))
	if err != nil {
		return biz.ErrInvalid.WithCause(err)
	}
	data := summary(tr.next)
	data["operation_id"] = tr.ref
	data["reason"] = tr.cmd.Reason
	data["delivered"] = len(tr.reply.Batch.Messages)
	data["receipts"] = len(tr.reply.Receipts.Results)
	if tr.cmd.Method == "seek" {
		spans := tr.old.PendingSpans(biz.Span{From: tr.old.Group.Committed + 1, Through: tr.next.Group.Anchor})
		skipped := make([]any, len(spans))
		for i, r := range spans {
			skipped[i] = map[string]any{"from": number(r.From), "through": number(r.Through)}
		}
		data["skipped"] = skipped
	}
	after, err := structpb.NewStruct(data)
	if err != nil {
		return biz.ErrInvalid.WithCause(err)
	}
	entry := audit.Entry{
		TenantID: tr.cmd.Key.Tenant, Entity: "rule_subscription", ResourceType: "rule.iot/RuleSubscription",
		ResourceName: "ruleSubscriptions/" + tr.next.Sub.ID, Action: tr.cmd.Method, Old: before, New: after,
	}
	if tr.next.Group.ID != "" {
		entry.Entity = "subscription_group"
		entry.ResourceType = "rule.iot/SubscriptionGroup"
		entry.ResourceName += "/groups/" + tr.next.Group.ID
	}
	a := tr.cmd.Actor
	if a.ID == "" {
		entry.Actor = new(audit.SystemActor("rule"))
	} else if p, ok := principal.From(ctx); ok && p.ID == a.ID && p.TenantID == a.Tenant {
		entry.Actor = new(audit.ActorFrom(p))
	} else {
		kind := principal.TypeUser
		if a.App {
			kind = principal.TypeApp
		}
		entry.Actor = &audit.Actor{Type: kind, ID: a.ID, TenantID: a.Tenant}
	}
	return s.Audit.Record(ctx, tx, entry)
}

func number(i int64) string { return strconv.FormatInt(i, 10) }

func summary(st *biz.Snapshot) map[string]any {
	g := st.Group
	return map[string]any{
		"subscription_revision": number(st.Sub.Revision), "enabled": st.Sub.Enabled,
		"max_messages": st.Sub.Retention.Count, "retention": st.Sub.Retention.Duration.String(),
		"floor": number(st.Head.Floor), "tail": number(st.Head.Tail), "paused": g.Paused,
		"revision": number(g.Revision), "group_revision": number(g.ACL), "generation": number(g.Generation),
		"anchor": number(g.Anchor), "issued": number(g.Issued), "committed": number(g.Committed),
		"tenant_epoch": number(st.Sub.Owner.Epochs.Tenant), "principal_epoch": number(st.Sub.Owner.Epochs.Principal),
		"grant_epoch": number(st.Sub.Owner.Epochs.Grant),
	}
}
