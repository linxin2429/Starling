package data

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 目录与安全事件只携带服务主体，人的具体身份留在原业务审计记录中。
type domainNotice struct {
	tenant, subject           uuid.UUID
	aggregate, entity, action string
	version                   int64
	payload                   proto.Message
}

func (n domainNotice) publish(ctx context.Context, d *Data, tx *gorm.DB, w *outbox.Writer, id uuid.UUID) error {
	body, err := anypb.New(n.payload)
	if err != nil {
		return fmt.Errorf("打包领域事件: %w", err)
	}
	now := d.now()
	e := &eventv1.DomainEvent{
		Id: id.String(), Type: ServiceName + "." + n.entity + "." + n.action, Source: ServiceName,
		TenantId:      n.tenant.String(),
		AggregateType: n.aggregate, AggregateId: n.subject.String(),
		AggregateVersion: n.version, OccurTime: timestamppb.New(now),
		Actor: &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, Id: ServiceName}, Payload: body,
	}
	if proto.Size(e) > 64<<10 {
		return fmt.Errorf("%w: 设备范围或安全事件超限", mq.ErrInvalidEvent)
	}
	if err := w.Add(ctx, tx, mq.Event{
		Subject: mq.DomainSubject(ServiceName, n.entity, n.action), Type: EventType(n.entity, n.action),
		ID: id, Tenant: n.tenant, Time: now, Payload: e,
	}); err != nil {
		return fmt.Errorf("登记设备领域事件 %s: %w", e.GetType(), err)
	}
	return nil
}

// 首先按实体聚合。消息只唤醒消费者，超过预算即退化为无 ID 的整段失效提示。
func scopeNotices(v scopeVersion, tenant uuid.UUID, changes []biz.ScopeDelta) []domainNotice {
	base := domainNotice{tenant: tenant, subject: tenant, aggregate: "device_scope", version: v.HeadSeq}
	at := timestamppb.New(v.ChangedAt)
	devices := &devicev1.DeviceUpdatedPayload{ScopeSeq: v.HeadSeq, ChangedAt: at}
	fields := make(map[string]bool)
	groups := make(map[string]*devicev1.GroupMembersChangedPayload)
	for _, d := range changes {
		row := d.After
		if row == nil {
			row = d.Before
		}
		if row.Device != nil {
			devices.DeviceIds = append(devices.DeviceIds, row.Device.ID.String())
			deviceFields(fields, d)
			continue
		}
		_, id := scopeIdentity(d)
		g := groups[id.String()]
		if g == nil {
			g = &devicev1.GroupMembersChangedPayload{GroupId: id.String(), ScopeSeq: v.HeadSeq, ChangedAt: at}
			groups[g.GetGroupId()] = g
		}
		groupHint(g, row, d.After == nil)
	}
	out := make([]domainNotice, 0, len(groups)+1)
	if len(devices.GetDeviceIds()) > 0 {
		devices.ChangedFields = slices.Sorted(maps.Keys(fields))
		if len(devices.GetDeviceIds()) > 500 || proto.Size(devices) > 63<<10 {
			devices.FullRefresh = true
			devices.DeviceIds, devices.ChangedFields = nil, nil
		}
		n := base
		n.entity, n.action, n.payload = "device", "updated", devices
		out = append(out, n)
	}
	for _, key := range slices.Sorted(maps.Keys(groups)) {
		n := base
		n.entity, n.action, n.payload = "group", "members_changed", groups[key]
		out = append(out, n)
	}
	return out
}

func groupHint(g *devicev1.GroupMembersChangedPayload, row *biz.ScopeRow, removed bool) {
	if row.Group != nil {
		g.FullRefresh = true
		g.Kind = devicev1.GroupMembersChangedPayload_KIND_DEFINITION
		if removed {
			g.Kind = devicev1.GroupMembersChangedPayload_KIND_DELETED
		}
		g.AddedIds, g.RemovedIds = nil, nil
		return
	}
	if g.GetFullRefresh() {
		return
	}
	g.Kind = devicev1.GroupMembersChangedPayload_KIND_MEMBERS
	if removed {
		g.RemovedIds = append(g.RemovedIds, row.Member.DeviceID.String())
	} else {
		g.AddedIds = append(g.AddedIds, row.Member.DeviceID.String())
	}
	if len(g.GetAddedIds())+len(g.GetRemovedIds()) > 500 {
		g.FullRefresh = true
		g.AddedIds, g.RemovedIds = nil, nil
	}
}

func deviceFields(fields map[string]bool, d biz.ScopeDelta) {
	if d.Before == nil || d.After == nil {
		fields["existence"] = true
		return
	}
	b, a := d.Before.Device, d.After.Device
	if b.Disabled != a.Disabled {
		fields["disabled"] = true
	}
	if b.DisplayName != a.DisplayName {
		fields["display_name"] = true
	}
	if b.OrgID != a.OrgID {
		fields["department_id"] = true
	}
	for k, v := range b.Tags {
		if next, ok := a.Tags[k]; !ok || v != next {
			fields["tags."+k] = true
		}
	}
	for k := range a.Tags {
		if _, ok := b.Tags[k]; !ok {
			fields["tags."+k] = true
		}
	}
}
