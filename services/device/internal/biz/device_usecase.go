package biz

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
)

// 设备用例（设计第 5.2～5.4、6.1、6.2、6.4 节）。一切写事务按第 6.1 节的顺序加锁：产品状态行 → 设备行 → 分组行 →
// 成员行与连接状态行 → 租户用量行（最后）；外部调用（product 目录、iam 部门展开、KMS 加解密）都在事务之外（PG-43）。

// RuleRequired 表示必填字段缺失（Create 的必填由 biz 判定，API-113）。
const RuleRequired = "required"

// 批量请求的规则（field.requests）。
const (
	// RuleMixedProductOrDepartment 表示批量创建的请求不属于同一产品与同一部门。
	RuleMixedProductOrDepartment = "mixed_product_or_department"
	// RuleDuplicateDeviceName 表示批量请求内设备名重复。
	RuleDuplicateDeviceName = "duplicate_device_name"
)

// DeviceQuota 是设备用例使用的部署级配额（D16）。
type DeviceQuota struct {
	// DevicesPerTenant 为每租户未删除的设备数上限。
	DevicesPerTenant int
}

// DeviceDeps 是设备用例的依赖。
type DeviceDeps struct {
	Journal ScopeJournal
	// Tx 为业务池的事务入口（写操作与点查询）；Devices、ProductStates、Usage 绑定业务池。
	Tx Transactor
	// QueryTx 为查询池的事务入口（DSL 列表与计数，语句超时 query.statement_timeout）；Queries、FilterRefs 绑定查询池。
	QueryTx       Transactor
	Events        EventPublisher
	Auditor       Auditor
	Clock         Clock
	IDs           IDGenerator
	Devices       DeviceRepo
	Queries       DeviceQueryRepo
	FilterRefs    FilterRefRepo
	ProductStates ProductStateRepo
	Usage         UsageRepo
	Products      ProductCatalog
	Scope         ScopeResolver
	Secrets       DeviceSecrets
	// BatchLimiter 为批量类操作的按租户限流（批量创建、批量查看，每次扣 1）。
	BatchLimiter RateLimiter
	// SecretLimiter 为密钥操作设备数的按租户限额（查看与重置，按台数扣减）。
	SecretLimiter RateLimiter
	// QueryLimiter 为按租户的范围查询并发。
	QueryLimiter QueryLimiter
	Metrics      DeviceMetrics
	Quota        DeviceQuota
	Topology     TopologyRepo
	SubDevices   TopologyList
	GatewayLimit GatewayLimit
}

// DeviceUsecase 实现 DeviceService 的业务规则。
type DeviceUsecase struct{ d DeviceDeps }

// NewDeviceUsecase 创建设备用例。
func NewDeviceUsecase(d DeviceDeps) *DeviceUsecase { return &DeviceUsecase{d: d} }

// CreateDeviceInput 是创建一台设备的输入。
type CreateDeviceInput struct {
	TenantID  uuid.UUID
	ProductID uuid.UUID
	Name      string
	Settings  DeviceSettings
}

// Create 创建一台设备（第 6.1 节），返回设备与明文密钥。
func (uc *DeviceUsecase) Create(ctx context.Context, in CreateDeviceInput) (*CreatedDevice, error) {
	if err := validateCreate("device", in); err != nil {
		return nil, err
	}
	out, err := uc.create(ctx, in.TenantID, []CreateDeviceInput{in}, CreateSourceAPI)
	if err != nil {
		return nil, err
	}
	return &out[0], nil
}

// BatchCreate 原子地批量创建设备（第 6.2 节）：1～500 个请求属于同一产品与同一部门、设备名不重复；按租户限流后
// 一个事务写入全部设备，任一失败则全部不创建。返回按请求顺序的设备与明文密钥。
func (uc *DeviceUsecase) BatchCreate(ctx context.Context, tenantID uuid.UUID, items []CreateDeviceInput,
) ([]CreatedDevice, error) {
	names := make(map[string]bool, len(items))
	for i, in := range items {
		if err := validateCreate(fmt.Sprintf("requests[%d].device", i), in); err != nil {
			return nil, err
		}
		if in.ProductID != items[0].ProductID || in.Settings.OrgID != items[0].Settings.OrgID {
			return nil, InvalidField("requests", RuleMixedProductOrDepartment)
		}
		if names[in.Name] {
			return nil, InvalidField("requests", RuleDuplicateDeviceName)
		}
		names[in.Name] = true
	}
	if err := uc.d.BatchLimiter.AllowN(ctx, tenantID, 1); err != nil {
		return nil, err
	}
	return uc.create(ctx, tenantID, items, CreateSourceBatch)
}

// validateCreate 校验一个创建请求的必填字段、设备名、标签与位置；prefix 为请求中设备消息的字段路径。
func validateCreate(prefix string, in CreateDeviceInput) error {
	switch {
	case in.ProductID == uuid.Nil:
		return InvalidField(prefix+".product", RuleRequired)
	case in.Name == "":
		return InvalidField(prefix+".device_name", RuleRequired)
	}
	if err := ValidateDeviceName(prefix+".device_name", in.Name); err != nil {
		return err
	}
	if err := ValidateTags(prefix, in.Settings.Tags); err != nil {
		return err
	}
	return ValidateLocation(prefix, in.Settings.Location)
}

// create 校验产品（含节点类型）与部门，事务外生成并加密全部密钥（加密失败即 KMS 不可用，返回 UNAVAILABLE，设计第 13 节），
// 再在一个事务内写入（items 同一产品与部门）。
func (uc *DeviceUsecase) create(ctx context.Context, tenantID uuid.UUID, items []CreateDeviceInput, source string,
) ([]CreatedDevice, error) {
	product, err := uc.registrableProduct(ctx, tenantID, items[0].ProductID)
	if err != nil {
		return nil, err
	}
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := uc.checkDepartment(ctx, tenantID, scope, items[0].Settings.OrgID); err != nil {
		return nil, err
	}
	by := CreatedBy(ctx)
	devices := make([]*Device, len(items))
	secrets := make([]string, len(items))
	sealed := make([]SealedSecret, len(items))
	for i, in := range items {
		devices[i] = &Device{
			ID: uc.d.IDs.New(), TenantID: tenantID, ProductID: product.ID, ProductKey: product.ProductKey,
			Name: in.Name, DeviceSettings: in.Settings, Enabled: true, CredentialRevision: 1, Revision: 1,
			CreatedBy: by, UpdatedBy: by,
		}
		secrets[i] = uc.d.Secrets.Generate()
		if sealed[i], err = uc.d.Secrets.Seal(ctx, tenantID, devices[i].ID, secrets[i]); err != nil {
			return nil, ErrUnavailable.WithCause(err)
		}
	}
	var created []*Device
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		var err error
		created, err = uc.createLocked(ctx, product, devices, sealed)
		if err != nil {
			return err
		}
		if err := uc.d.Usage.AddDevices(ctx, tenantID, len(created), uc.d.Quota.DevicesPerTenant); err != nil {
			return err
		}
		return recordDevices(ctx, uc.d.Journal, tenantID, created, true)
	})
	if err != nil {
		return nil, err
	}
	uc.d.Metrics.DevicesCreated(source, len(created))
	out := make([]CreatedDevice, len(created))
	for i, d := range created {
		out[i] = CreatedDevice{Device: d, Secret: secrets[i]}
	}
	return out, nil
}

// createLocked 在事务内写入同一产品下的设备（产品状态行 FOR SHARE → 多行 INSERT），发布 device.changed（CHANGE_CREATED）
// 并逐台写审计 created；不更新用量（由调用方在事务最后更新）。产品已有墓碑返回 DEVICE_PRODUCT_NOT_FOUND，同名冲突以请求
// 顺序中第一个冲突的名字返回 DEVICE_NAME_DUPLICATED。审计操作者取 context 主体（导入任务由调用方设置创建者）。
func (uc *DeviceUsecase) createLocked(ctx context.Context, product Product, devices []*Device, sealed []SealedSecret,
) ([]*Device, error) {
	tombstoned, err := uc.d.ProductStates.ShareProduct(ctx, product.TenantID, product.ID, product.ProductKey)
	if err != nil {
		return nil, err
	}
	if tombstoned {
		return nil, ErrDeviceProductNotFound.WithMetadata("product", productName(product.ID))
	}
	created, err := uc.d.Devices.InsertDevices(ctx, devices, sealed)
	if err != nil {
		return nil, err
	}
	if len(created) != len(devices) {
		return nil, duplicated(product.ID, devices, created)
	}
	events := make([]Event, 0, len(created))
	entries := make([]AuditEntry, 0, len(created))
	for _, d := range created {
		events = append(events, changedEvent(d, ChangeCreated))
		entry := deviceAudit(d, "created")
		entry.New = d
		entries = append(entries, entry)
	}
	if err := uc.d.Events.Publish(ctx, events...); err != nil {
		return nil, err
	}
	if err := uc.d.Auditor.Record(ctx, entries...); err != nil {
		return nil, err
	}
	return created, nil
}

// duplicated 返回请求顺序中第一个未写入（同名冲突）的设备名的 DEVICE_NAME_DUPLICATED。
func duplicated(productID uuid.UUID, devices, created []*Device) error {
	inserted := make(map[uuid.UUID]bool, len(created))
	for _, d := range created {
		inserted[d.ID] = true
	}
	for _, d := range devices {
		if !inserted[d.ID] {
			return ErrDeviceNameDuplicated.WithMetadata("product", productName(productID), "device_name", d.Name)
		}
	}
	return errors.New("device: 写入的设备数与请求不一致")
}

// registrableProduct 经产品目录读取产品（快速失败；与产品删除的竞态由产品状态行串行化）：不存在、属于他租户返回
// DEVICE_PRODUCT_NOT_FOUND，边缘与视频返回 DEVICE_NODE_TYPE_UNSUPPORTED；product 不可用等错误原样返回。
func (uc *DeviceUsecase) registrableProduct(ctx context.Context, tenantID, productID uuid.UUID) (Product, error) {
	p, err := uc.d.Products.Product(ctx, tenantID, productID)
	if errors.Is(err, ErrProductNotInCatalog) {
		return Product{}, ErrDeviceProductNotFound.WithMetadata("product", productName(productID))
	}
	if err != nil {
		return Product{}, err
	}
	if !p.NodeType.Registrable() {
		return Product{}, ErrDeviceNodeTypeUnsupported.WithMetadata("product", productName(productID),
			"node_type", p.NodeType.String())
	}
	return p, nil
}

// callerScope 返回调用主体已展开的数据范围（「本部门及下级」经 iam 展开，iam 不可用时返回 UNAVAILABLE）。
func (uc *DeviceUsecase) callerScope(ctx context.Context) (authz.ScopeFilter, error) {
	f, err := ScopeFrom(ctx)
	if err != nil {
		return authz.ScopeFilter{}, err
	}
	return uc.d.Scope.Resolve(ctx, f)
}

// checkDepartment 校验调用方能否把设备放在部门 org（D9）：部门类范围要求部门非空且在范围内；部门非空时经 iam 展开接口
// 确认存在（不存在的部门被忽略）。不存在与越出范围都返回 DEVICE_DEPARTMENT_INVALID。
func (uc *DeviceUsecase) checkDepartment(ctx context.Context, tenantID uuid.UUID, scope authz.ScopeFilter,
	org uuid.UUID,
) error {
	if err := CheckDepartment(scope, org); err != nil || org == uuid.Nil {
		return err
	}
	expanded, err := uc.d.Scope.Resolve(ctx, authz.ScopeFilter{
		TenantID: tenantID.String(), OrgIDs: []string{org.String()}, IncludeSubOrgs: true,
	})
	if err != nil {
		return err
	}
	if !slices.Contains(expanded.OrgIDs, org.String()) {
		return ErrDeviceDepartmentInvalid.WithMetadata("department", departmentName(org))
	}
	return nil
}

// Get 读取对调用方可见的设备。
func (uc *DeviceUsecase) Get(ctx context.Context, tenantID, id uuid.UUID) (*Device, error) {
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	var out *Device
	err = uc.d.Tx.InReadOnly(ctx, tenantID, func(ctx context.Context) error {
		d, err := uc.d.Devices.GetDevice(ctx, tenantID, id, LockNone)
		if err != nil {
			return err
		}
		out = d
		return visibleOrNotFound(scope, d)
	})
	if err != nil {
		return nil, err
	}
	out.filterGateway(scope)
	return out, nil
}

// lockForWrite 以 FOR UPDATE 读取设备，校验可见性（不可见返回 DEVICE_NOT_FOUND）与 etag（expected 为 0 表示不校验）。
func (uc *DeviceUsecase) lockForWrite(ctx context.Context, tenantID, id uuid.UUID, scope authz.ScopeFilter,
	expected int64, lock LockMode,
) (*Device, error) {
	cur, err := uc.d.Devices.GetDevice(ctx, tenantID, id, lock)
	if err != nil {
		return nil, err
	}
	if err := visibleOrNotFound(scope, cur); err != nil {
		return nil, err
	}
	if expected != 0 && expected != cur.Revision {
		return nil, ErrConflict
	}
	return cur, nil
}

// UpdateDeviceInput 是 UpdateDevice 的输入：Fields 为规范化后的掩码（DeviceUpdatableFields 的子集），Values 中对应的字段
// 生效（未提供的字段为零值，即清空）。
type UpdateDeviceInput struct {
	TenantID         uuid.UUID
	ID               uuid.UUID
	ExpectedRevision int64
	Fields           []string
	Values           DeviceSettings
}

// Update 按掩码更新昵称、标签、位置与部门（第 9.3 节）。合并后与当前相同时幂等返回（不写库、etag 不变、没有审计）；
// 不发布领域事件（认证上下文不受影响）。审计前后值只含变化的字段，标签只含变化的键（D17）。
func (uc *DeviceUsecase) Update(ctx context.Context, in UpdateDeviceInput) (*Device, error) {
	if slices.Contains(in.Fields, FieldTags) {
		if err := ValidateTags("device", in.Values.Tags); err != nil {
			return nil, err
		}
	}
	if slices.Contains(in.Fields, FieldLocation) {
		if err := ValidateLocation("device", in.Values.Location); err != nil {
			return nil, err
		}
	}
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	if slices.Contains(in.Fields, FieldDepartment) {
		if err := uc.checkDepartment(ctx, in.TenantID, scope, in.Values.OrgID); err != nil {
			return nil, err
		}
	}
	var out *Device
	err = uc.d.Tx.InTx(ctx, in.TenantID, func(ctx context.Context) error {
		cur, err := uc.lockForWrite(ctx, in.TenantID, in.ID, scope, in.ExpectedRevision, LockUpdate)
		if err != nil {
			return err
		}
		next := cur.Clone()
		applySettings(&next.DeviceSettings, in.Values, in.Fields)
		changed := changedSettings(&cur.DeviceSettings, &next.DeviceSettings)
		if len(changed) == 0 {
			out = cur
			return nil
		}
		updated, err := uc.d.Devices.UpdateSettings(ctx, next)
		if err != nil {
			return err
		}
		out = updated
		if err := uc.recordUpdate(ctx, cur, updated); err != nil {
			return err
		}
		entry := deviceAudit(updated, "updated")
		entry.Old, entry.New = patchAudit(cur, updated, changed)
		entry.ChangedFields = changed
		return uc.d.Auditor.Record(ctx, entry)
	})
	if err != nil {
		return nil, err
	}
	out.filterGateway(scope)
	return out, nil
}

// applySettings 把 values 中 fields 列出的字段写入 dst。
func applySettings(dst *DeviceSettings, values DeviceSettings, fields []string) {
	for _, f := range fields {
		switch f {
		case FieldDisplayName:
			dst.DisplayName = values.DisplayName
		case FieldTags:
			dst.Tags = values.Tags
		case FieldLocation:
			dst.Location = values.Location
		case FieldDepartment:
			dst.OrgID = values.OrgID
		}
	}
}

// changedSettings 返回取值不同的字段（按 DeviceUpdatableFields 的顺序）。
func changedSettings(a, b *DeviceSettings) []string {
	var out []string
	if a.DisplayName != b.DisplayName {
		out = append(out, FieldDisplayName)
	}
	if !sameTags(a.Tags, b.Tags) {
		out = append(out, FieldTags)
	}
	if !sameLocation(a.Location, b.Location) {
		out = append(out, FieldLocation)
	}
	if a.OrgID != b.OrgID {
		out = append(out, FieldDepartment)
	}
	return out
}

// patchAudit 返回 device.updated 的前后值：只含 changed 字段，标签只含变化的键。
func patchAudit(before, after *Device, changed []string) (*DevicePatchAudit, *DevicePatchAudit) {
	old := &DevicePatchAudit{ID: before.ID, Fields: changed}
	updated := &DevicePatchAudit{ID: after.ID, Fields: changed}
	for _, f := range changed {
		switch f {
		case FieldDisplayName:
			old.DisplayName, updated.DisplayName = before.DisplayName, after.DisplayName
		case FieldTags:
			old.Tags, updated.Tags = tagDiff(before.Tags, after.Tags)
		case FieldLocation:
			old.Location, updated.Location = before.Location, after.Location
		case FieldDepartment:
			old.OrgID, updated.OrgID = before.OrgID, after.OrgID
		}
	}
	return old, updated
}

// Enable 启用设备：已启用时幂等返回当前设备（无写入、无事件、无审计）；否则发布 device.changed（CHANGE_ENABLED）。
func (uc *DeviceUsecase) Enable(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64) (*Device, error) {
	return uc.setEnabled(ctx, tenantID, id, expectedRevision, true)
}

// Disable 禁用设备：已禁用时幂等返回；否则发布 device.changed（CHANGE_DISABLED）与 device.access_revoked（REASON_DISABLED）。
func (uc *DeviceUsecase) Disable(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64) (*Device, error) {
	return uc.setEnabled(ctx, tenantID, id, expectedRevision, false)
}

func (uc *DeviceUsecase) setEnabled(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64, enabled bool,
) (*Device, error) {
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	var out *Device
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		cur, err := uc.lockForWrite(ctx, tenantID, id, scope, expectedRevision, LockUpdate)
		if err != nil {
			return err
		}
		if cur.Enabled == enabled {
			out = cur
			return nil
		}
		updated, err := uc.d.Devices.SetEnabled(ctx, tenantID, id, enabled)
		if err != nil {
			return err
		}
		updated.Connectivity = cur.Connectivity
		updated.keepGateway(cur)
		out = updated
		if err := uc.recordUpdate(ctx, cur, updated); err != nil {
			return err
		}
		events := []Event{changedEvent(updated, ChangeEnabled)}
		action := "enabled"
		if !enabled {
			events = []Event{changedEvent(updated, ChangeDisabled), revokedEvent(updated, RevokeDisabled)}
			action = "disabled"
		}
		if err := uc.d.Events.Publish(ctx, events...); err != nil {
			return err
		}
		entry := deviceAudit(updated, action)
		entry.Old, entry.New = cur, updated
		return uc.d.Auditor.Record(ctx, entry)
	})
	if err != nil {
		return nil, err
	}
	out.filterGateway(scope)
	return out, nil
}

// Delete 删除设备（第 6.4 节）：设备行 FOR UPDATE（可见性与 etag）后按第 6.1 节的顺序清理成员行、连接状态行并软删除，
// 发布 device.deleted（CAUSE_USER）、device.changed（CHANGE_DELETED）与 device.access_revoked（REASON_DELETED），
// 最后设备数 − 1。不检查产品状态：墓碑产品下的设备可以删除（P-N-2）。
func (uc *DeviceUsecase) Delete(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64) error {
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return err
	}
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		cur, err := uc.lockForWrite(ctx, tenantID, id, scope, expectedRevision, LockDelete)
		if err != nil {
			return err
		}
		if err := uc.deleteLocked(ctx, cur, CauseUser, nil); err != nil {
			return err
		}
		if err := uc.d.Usage.RemoveDevices(ctx, tenantID, 1); err != nil {
			return err
		}
		return recordDevices(ctx, uc.d.Journal, tenantID, []*Device{cur}, false)
	})
	if err != nil {
		return err
	}
	uc.d.Metrics.DevicesDeleted(DeleteCauseUser, 1)
	return nil
}

// deleteLocked 在已锁定设备行的事务内删除设备：清理与软删除（DeviceRepo.SoftDeleteDevice）、三种领域事件与审计 deleted；
// actor 为 nil 时取 context 主体（产品墓碑清理传 SystemActor）。不更新用量（由调用方在事务最后更新）。
func (uc *DeviceUsecase) deleteLocked(ctx context.Context, cur *Device, cause DeleteCause, actor *Actor) error {
	deleted, err := uc.d.Devices.SoftDeleteDevice(ctx, cur.TenantID, cur.ID)
	if err != nil {
		return err
	}
	removed := Event{
		TenantID: cur.TenantID, AggregateID: cur.ID, AggregateVersion: deleted.Revision, Actor: actor,
		Payload: DeviceDeleted{
			ProductID: cur.ProductID, ProductKey: cur.ProductKey, DeviceName: cur.Name, DeleteTime: deleted.UpdatedAt,
			Cause: cause,
		},
	}
	changed, revoked := changedEvent(deleted, ChangeDeleted), revokedEvent(deleted, RevokeDeleted)
	changed.Actor, revoked.Actor = actor, actor
	if err := uc.d.Events.Publish(ctx, removed, changed, revoked); err != nil {
		return err
	}
	entry := deviceAudit(cur, "deleted")
	entry.Old, entry.Actor = cur, actor
	if deleted.DetachedCount > 0 {
		entry.Old = &TopologyAudit{Before: cur, Detached: deleted.DetachedCount}
	}
	return uc.d.Auditor.Record(ctx, entry)
}

// changedEvent 返回 device.changed（AggregateVersion = revision）。
func changedEvent(d *Device, change DeviceChange) Event {
	return Event{
		TenantID: d.TenantID, AggregateID: d.ID, AggregateVersion: d.Revision,
		Payload: DeviceChanged{
			ProductID: d.ProductID, ProductKey: d.ProductKey, DeviceName: d.Name, Revision: d.Revision, Change: change,
			CredentialRevision: d.CredentialRevision,
		},
	}
}

// revokedEvent 返回 device.access_revoked（AggregateVersion = revision）。
func revokedEvent(d *Device, reason RevokeReason) Event {
	return Event{
		TenantID: d.TenantID, AggregateID: d.ID, AggregateVersion: d.Revision,
		Payload: DeviceAccessRevoked{
			ProductID: d.ProductID, ProductKey: d.ProductKey, DeviceName: d.Name, Reason: reason, Revision: d.Revision,
			CredentialRevision: d.CredentialRevision,
		},
	}
}

// deviceAudit 返回设备的审计条目骨架（实体 device）。
func deviceAudit(d *Device, action string) AuditEntry {
	return AuditEntry{
		TenantID: d.TenantID, Entity: auditEntityDevice, Action: action, ResourceType: DeviceResourceType,
		ResourceName: DeviceResourceName(d.ID),
	}
}
