package service

import (
	"context"
	"errors"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Domains 处理 IAM 档位增量和产品发布；普通副本只运行 Tenant。
type Domains struct {
	Routes  *route.Cache
	Manager *schema.Manager
	Storage func(*productv1.StorageSchema) *schema.Storage
	TD      *circuit.Breaker
}

// Tenant 在创建时写入第一段，更新只合并触发一次对账。
func (h Domains) Tenant(ctx context.Context, d *mq.Delivery) error {
	var created iamv1.TenantCreatedPayload
	switch d.Subject {
	case "dom.iam.tenant.created":
		event, err := broadcast.DecodeDomainEvent(&d.Message, "iot.iam.tenant.created.v1", &created)
		if err != nil || !tenantEvent(d, event) || created.GetStorageTier() == 0 {
			return mq.Permanent(errEnvelope)
		}
		return h.Routes.Apply(ctx, route.State{
			TenantID: d.Tenant(), Tier: enum(created.GetStorageTier().String(), "STORAGE_TIER_"),
			Version: event.GetAggregateVersion(),
		})
	case "dom.iam.tenant.updated":
		ev, err := broadcast.DecodeDomainEvent(&d.Message, "iot.iam.tenant.updated.v1", new(iamv1.TenantUpdatedPayload))
		if err != nil || !tenantEvent(d, ev) {
			return mq.Permanent(errEnvelope)
		}
		h.Routes.Updated()
		return nil
	default:
		return mq.Permanent(errEnvelope)
	}
}

// Published 从发布事件本身取得累积结构，不要求发布时 product RPC 同时可用。
func (h Domains) Published(ctx context.Context, d *mq.Delivery) error {
	var payload productv1.TslPublishedPayload
	event, err := broadcast.DecodeDomainEvent(&d.Message, "iot.product.tsl.published.v1", &payload)
	if err != nil || d.Subject != "dom.product.tsl.published" || event.GetAggregateType() != "product_tsl" ||
		event.GetId() != d.ID() || event.GetAggregateVersion() != payload.GetVersion() || payload.GetVersion() < 1 ||
		payload.GetStorageSchema().GetVersion() != payload.GetVersion() || d.Tenant() == uuid.Nil {
		return mq.Permanent(errEnvelope)
	}
	productID, err := uuid.Parse(event.GetAggregateId())
	if err != nil || productID == uuid.Nil {
		return mq.Permanent(errEnvelope)
	}
	key := schema.Key{TenantID: d.Tenant(), ProductID: productID}
	err = h.Manager.Published(ctx, key, h.Storage(payload.GetStorageSchema()))
	switch {
	case errors.Is(err, schema.ErrTDUnavailable):
		if h.TD.Failure(circuit.Write, circuit.Target{}) {
			return mq.Hold(err)
		}
	case schema.FailureCode(err) != "":
		return mq.Permanent(err)
	}
	return err
}

func tenantEvent(d *mq.Delivery, ev *eventv1.DomainEvent) bool {
	return ev.GetId() == d.ID() && ev.GetAggregateType() == "tenant" && ev.GetAggregateId() == d.Tenant().String() &&
		ev.GetAggregateVersion() > 0 && d.Tenant() != uuid.Nil
}
