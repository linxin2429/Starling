package biz

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
)

// TopologyRepo 在同一业务事务内按主键顺序锁定设备、复核归属并整批写入。
type TopologyRepo interface {
	TopologyDevices(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID, lock bool) (map[uuid.UUID]*Device, error)
	CountAttached(ctx context.Context, tenant, gateway uuid.UUID) (int64, error)
	WriteTopology(ctx context.Context, in TopologyChange, changed []uuid.UUID, at time.Time) error
}

// TopologyList 按同一快照中的数据范围分页。
type TopologyList interface {
	ListAttached(ctx context.Context, tenant, gateway, after uuid.UUID,
		scope authz.ScopeFilter, limit int32) (*DeviceList, error)
}

// GatewayLimit 是写入之前读取的租户有效限额。
type GatewayLimit func(context.Context, uuid.UUID) (int64, error)

// TopologyChange 是平台的一次整批挂载或解除。
type TopologyChange struct {
	Tenant, Gateway uuid.UUID
	Members         []uuid.UUID
	Attach          bool
}

// TopologyAudit 记录实际改变归属的设备及删除网关时解除的数量。
type TopologyAudit struct {
	Before   *Device
	Changed  []uuid.UUID
	Detached int64
}

// keepGateway 沿用加锁时读到的归属。写入语句的返回列不含网关的可见性信息。
func (d *Device) keepGateway(cur *Device) {
	d.GatewayID, d.AttachTime, d.GatewayOwner = cur.GatewayID, cur.AttachTime, cur.GatewayOwner
}

// filterGateway 只用于返回给调用者的设备。审计和事件须记录真实归属，在它之前写入。
func (d *Device) filterGateway(scope authz.ScopeFilter) {
	if d.GatewayID != uuid.Nil && !Visible(scope, d.GatewayOwner) {
		d.GatewayID = uuid.Nil
	}
}

// validateNodes 的输入按请求顺序排列，先核对全部对象，再访问产品缓存，避免泄露不可见设备。
func validateNodes(scope authz.ScopeFilter, rows map[uuid.UUID]*Device, ids []uuid.UUID) error {
	for _, id := range ids {
		d := rows[id]
		if d == nil || !Visible(scope, d.Owner()) {
			return deviceNotFound(id)
		}
	}
	return nil
}

// 产品类型和设备的产品均不可变。每种产品只读取一次，所有回源都在业务事务外。
func (uc *DeviceUsecase) validateProducts(ctx context.Context, tenant uuid.UUID,
	rows map[uuid.UUID]*Device, ids []uuid.UUID,
) error {
	seen := make(map[uuid.UUID]NodeType)
	for i, id := range ids {
		row := rows[id]
		kind, ok := seen[row.ProductID]
		if !ok {
			p, err := uc.d.Products.Product(ctx, tenant, row.ProductID)
			if errors.Is(err, ErrProductNotInCatalog) {
				return deviceNotFound(id)
			}
			if err != nil {
				return err
			}
			kind = p.NodeType
			seen[row.ProductID] = kind
		}
		if i == 0 && kind != NodeTypeGateway {
			return ErrDeviceNotGateway
		}
		if i > 0 && kind != NodeTypeSubDevice {
			return ErrDeviceNotSubDevice.WithMetadata("device", DeviceResourceName(id))
		}
	}
	return nil
}

func (uc *DeviceUsecase) checkNodes(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID,
	scope authz.ScopeFilter,
) error {
	var rows map[uuid.UUID]*Device
	err := uc.d.Tx.InReadOnly(ctx, tenant, func(ctx context.Context) error {
		var err error
		rows, err = uc.d.Topology.TopologyDevices(ctx, tenant, ids, false)
		if err != nil {
			return err
		}
		return validateNodes(scope, rows, ids)
	})
	if err != nil {
		return err
	}
	return uc.validateProducts(ctx, tenant, rows, ids)
}

// ListSubDevices 在查询池内复核网关可见性、成员总数和当前页。
func (uc *DeviceUsecase) ListSubDevices(ctx context.Context, tenant, gateway, after uuid.UUID,
	limit int32,
) (*DeviceList, error) {
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := uc.checkNodes(ctx, tenant, []uuid.UUID{gateway}, scope); err != nil {
		return nil, err
	}
	release, err := uc.d.QueryLimiter.Acquire(ctx, tenant, QueryOpList)
	if err != nil {
		return nil, err
	}
	defer release()
	var list *DeviceList
	err = uc.d.QueryTx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		var err error
		list, err = uc.d.SubDevices.ListAttached(ctx, tenant, gateway, after, scope, limit)
		return err
	})
	if err != nil {
		if StatementTimedOut(ctx, err) {
			uc.d.Metrics.QueryTimedOut(QueryTimeoutList)
			return nil, ErrTimeout.WithCause(err)
		}
		return nil, err
	}
	return list, nil
}

// ChangeTopology 整批修改平台归属，持锁后复核数据范围和限额。
func (uc *DeviceUsecase) ChangeTopology(ctx context.Context, in TopologyChange) ([]*Device, error) {
	if len(in.Members) == 0 || len(in.Members) > 100 {
		return nil, InvalidField("sub_devices", RuleTooManyDevices)
	}
	ids := make([]uuid.UUID, 1, len(in.Members)+1)
	ids[0] = in.Gateway
	ids = append(ids, in.Members...)
	seen := make(map[uuid.UUID]bool, len(in.Members))
	for _, id := range in.Members {
		if seen[id] {
			return nil, InvalidField("sub_devices", RuleDuplicateDevice)
		}
		seen[id] = true
	}
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := uc.checkNodes(ctx, in.Tenant, ids, scope); err != nil {
		return nil, err
	}
	var limit int64
	if in.Attach {
		limit, err = uc.d.GatewayLimit(ctx, in.Tenant)
		if err != nil {
			return nil, ErrUnavailable.WithCause(err)
		}
	}
	var out []*Device
	err = uc.d.Tx.InTx(ctx, in.Tenant, func(ctx context.Context) error {
		rows, err := uc.d.Topology.TopologyDevices(ctx, in.Tenant, ids, true)
		if err != nil {
			return err
		}
		if err := validateNodes(scope, rows, ids); err != nil {
			return err
		}
		out, err = uc.applyTopology(ctx, in, rows, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (uc *DeviceUsecase) applyTopology(ctx context.Context, in TopologyChange,
	rows map[uuid.UUID]*Device, limit int64,
) ([]*Device, error) {
	out := make([]*Device, 0, len(in.Members))
	var changed []uuid.UUID
	for _, id := range in.Members {
		row := rows[id]
		if in.Attach && row.GatewayID != uuid.Nil && row.GatewayID != in.Gateway {
			return nil, ErrDeviceAlreadyAttached.WithMetadata("device", DeviceResourceName(id))
		}
		if (row.GatewayID == in.Gateway) != in.Attach {
			changed = append(changed, id)
		}
		out = append(out, row)
	}
	if in.Attach && len(changed) > 0 {
		total, err := uc.d.Topology.CountAttached(ctx, in.Tenant, in.Gateway)
		if err != nil {
			return nil, err
		}
		if total+int64(len(changed)) > limit {
			return nil, QuotaExceeded("sub_devices_per_gateway").WithMetadata("limit", strconv.FormatInt(limit, 10))
		}
	}
	at := uc.d.Clock.Now().UTC().Truncate(time.Microsecond)
	if err := uc.d.Topology.WriteTopology(ctx, in, changed, at); err != nil {
		return nil, err
	}
	if len(changed) == 0 {
		return out, nil
	}
	if err := uc.publishTopology(ctx, in, rows, changed, at); err != nil {
		return nil, err
	}
	return out, nil
}

func (uc *DeviceUsecase) publishTopology(ctx context.Context, in TopologyChange,
	rows map[uuid.UUID]*Device, changed []uuid.UUID, at time.Time,
) error {
	events := make([]Event, 0, 2*len(changed))
	for _, id := range changed {
		row := rows[id]
		row.Revision++
		row.UpdatedAt, row.UpdatedBy = at, CreatedBy(ctx)
		row.GatewayID, row.AttachTime = uuid.Nil, nil
		if in.Attach {
			row.GatewayID, row.AttachTime = in.Gateway, &at
		}
		events = append(events, changedEvent(row, ChangeTopology))
		if !in.Attach {
			events = append(events, revokedEvent(row, RevokeTopoRemoved))
		}
	}
	if err := uc.d.Events.Publish(ctx, events...); err != nil {
		return err
	}
	action := "detached"
	if in.Attach {
		action = "attached"
	}
	entry := deviceAudit(rows[in.Gateway], action)
	entry.New = &TopologyAudit{Changed: changed}
	return uc.d.Auditor.Record(ctx, entry)
}
