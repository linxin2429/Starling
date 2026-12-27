package biz

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/topic"
)

// Topic 类（设计 G5、D4，设备协议 §3.3）：产品的自定义 Topic 模板 /{pk}/${deviceName}/user/{path} 与设备权限，
// connector 据此判定设备的发布与订阅权限。规则由 protocol/topic 判定；已发布的产品只允许新增与开关脚本；每产品最多 50 个。
// 写操作按 D6 的顺序加锁：先 FOR UPDATE 产品行，再读写 Topic 类，最后递增产品 revision（同一行）；
// 任何变更都发布 product.changed（TOPIC_CLASSES_CHANGED）并写审计。

// TopicClassResourceType 是 Topic 类的资源类型（审计 resource_type）。
const TopicClassResourceType = "product.iot/TopicClass"

// MaxTopicClassesPerProduct 是每个产品的 Topic 类数上限（设备协议 §3.3 的协议常量，D14）。
const MaxTopicClassesPerProduct = 50

// auditEntityTopicClass 是 Topic 类的审计实体（subject audit.product.topic_class.<action>，D16）。
const auditEntityTopicClass = "topic_class"

// Topic 类可更新的字段（UpdateTopicClass 的掩码，与 TopicClass 的 proto 字段一致）；path 创建后不可修改。
const (
	TopicClassFieldAccess        = "access"
	TopicClassFieldDescription   = "description"
	TopicClassFieldScriptEnabled = "script_enabled"
)

// PRODUCT_PUBLISHED_IMMUTABLE 的 metadata field：已发布产品修改 Topic 类时为 topic_class.{首个变化的字段}，
// 删除 Topic 类时为 topic_classes。
const (
	immutableFieldTopicClassPrefix = "topic_class."
	immutableFieldTopicClasses     = "topic_classes"
)

// TopicClassResourceName 返回 Topic 类资源名 products/{product}/topicClasses/{topic_class}。
func TopicClassResourceName(productID, id uuid.UUID) string {
	return ProductResourceName(productID) + "/topicClasses/" + id.String()
}

// TopicAccess 是设备对 Topic 类的权限（取值即 product_topic_class.access 列的存储值）。
type TopicAccess string

// 设备权限。
const (
	TopicAccessPub TopicAccess = "pub"
	TopicAccessSub TopicAccess = "sub"
	TopicAccessAll TopicAccess = "all"
)

// protocol 返回 protocol/topic 的权限取值；未知取值返回 0（ValidateUserClass 判为 invalid_access）。
func (a TopicAccess) protocol() topic.Access {
	switch a {
	case TopicAccessPub:
		return topic.AccessPub
	case TopicAccessSub:
		return topic.AccessSub
	case TopicAccessAll:
		return topic.AccessAll
	default:
		return 0
	}
}

// TopicClass 是产品的自定义 Topic 类。
type TopicClass struct {
	ID        uuid.UUID
	TenantID  uuid.UUID
	ProductID uuid.UUID
	// Path 为 /user/ 之后的部分；创建后不可修改。
	Path          string
	Access        TopicAccess
	Description   string
	ScriptEnabled bool
	// Revision 为乐观锁版本号（etag）。
	Revision  int64
	CreatedAt time.Time
	UpdatedAt time.Time
	CreatedBy string
	UpdatedBy string

	// ProductKey 为所属产品的 productKey（由用例从产品行填充，用于生成 Topic 模板）。
	ProductKey string
}

// Template 返回 Topic 模板 /{productKey}/${deviceName}/user/{path}。
func (c *TopicClass) Template() string { return topic.UserTopicTemplate(c.ProductKey, c.Path) }

// TopicClassInput 是 CreateTopicClass 的输入。
type TopicClassInput struct {
	TenantID      uuid.UUID
	ProductID     uuid.UUID
	Path          string
	Access        TopicAccess
	Description   string
	ScriptEnabled bool
}

// TopicClassTarget 标识要修改的 Topic 类：租户、产品、Topic 类与期望的 revision（0 表示不校验 etag）。
type TopicClassTarget struct {
	TenantID         uuid.UUID
	ProductID        uuid.UUID
	ID               uuid.UUID
	ExpectedRevision int64
}

// TopicClassUpdate 是 UpdateTopicClass 的输入：Fields 为规范化后的掩码（TopicClassField* 常量），Access、Description 与 ScriptEnabled
// 中对应的字段生效。
type TopicClassUpdate struct {
	TopicClassTarget
	Fields        []string
	Access        TopicAccess
	Description   string
	ScriptEnabled bool
}

// TopicClassDeps 是 Topic 类用例的依赖。
type TopicClassDeps struct {
	Tx           Transactor
	Events       EventPublisher
	Auditor      Auditor
	IDs          IDGenerator
	Products     ProductRepo
	TopicClasses TopicClassRepo
	Scripts      ScriptRepo
	Metrics      TopicClassMetrics
}

// TopicClassUsecase 实现 TopicClassService 的业务规则。
type TopicClassUsecase struct{ d TopicClassDeps }

// NewTopicClassUsecase 创建 Topic 类用例。
func NewTopicClassUsecase(d TopicClassDeps) *TopicClassUsecase { return &TopicClassUsecase{d: d} }

// Get 读取 Topic 类。产品不存在或属于其他租户返回 PRODUCT_NOT_FOUND，Topic 类不属于该产品返回 TOPIC_CLASS_NOT_FOUND。
func (uc *TopicClassUsecase) Get(ctx context.Context, tenantID, productID, id uuid.UUID) (*TopicClass, error) {
	var out *TopicClass
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		p, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone)
		if err != nil {
			return err
		}
		c, err := uc.d.TopicClasses.GetTopicClass(ctx, tenantID, productID, id)
		if err != nil {
			return err
		}
		c.ProductKey = p.ProductKey
		out = c
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// List 按 path 升序列出产品的全部 Topic 类（不分页）。
func (uc *TopicClassUsecase) List(ctx context.Context, tenantID, productID uuid.UUID) ([]*TopicClass, error) {
	var out []*TopicClass
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		p, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone)
		if err != nil {
			return err
		}
		if out, err = uc.d.TopicClasses.ListTopicClasses(ctx, tenantID, productID); err != nil {
			return err
		}
		for _, c := range out {
			c.ProductKey = p.ProductKey
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Create 创建 Topic 类：path 与 access 必填，规则由 protocol/topic 判定；已发布的产品同样允许新增；锁定产品行后计数，
// 已有 MaxTopicClassesPerProduct 个时返回 QUOTA_EXCEEDED。
func (uc *TopicClassUsecase) Create(ctx context.Context, in TopicClassInput) (*TopicClass, error) {
	switch {
	case in.Path == "":
		return nil, InvalidField("topic_class.path", "不能为空")
	case in.Access == "":
		return nil, InvalidField("topic_class.access", "不能为空")
	}
	var out *TopicClass
	err := uc.d.Tx.InTx(ctx, in.TenantID, func(ctx context.Context) error {
		p, err := uc.d.Products.GetProduct(ctx, in.TenantID, in.ProductID, LockUpdate)
		if err != nil {
			return err
		}
		if err := validateTopicClass(p.ProductKey, in.Path, in.Access); err != nil {
			return err
		}
		if err := uc.checkBinding(ctx, p, in.Access, in.ScriptEnabled); err != nil {
			return err
		}
		n, err := uc.d.TopicClasses.CountTopicClasses(ctx, in.TenantID, in.ProductID)
		if err != nil {
			return err
		}
		if n >= MaxTopicClassesPerProduct {
			uc.d.Metrics.QuotaRejected(QuotaTopicClassesPerProduct)
			return QuotaExceeded(QuotaTopicClassesPerProduct)
		}
		created, err := uc.d.TopicClasses.InsertTopicClass(ctx, &TopicClass{
			ID: uc.d.IDs.New(), TenantID: in.TenantID, ProductID: in.ProductID, Path: in.Path, Access: in.Access,
			Description: in.Description, ScriptEnabled: in.ScriptEnabled,
		})
		if err != nil {
			return err
		}
		created.ProductKey = p.ProductKey
		out = created
		return uc.changed(ctx, p, AuditEntry{Action: "created", New: created}, created.ID)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Update 按掩码更新 Topic 类的 权限、描述与脚本开关。合并后与当前相同时返回当前值（不写库、不发事件、不审计，已发布同样适用）；
// 已发布的产品只允许新增与开关脚本 Topic 类，任何字段变化都返回 PRODUCT_PUBLISHED_IMMUTABLE（D4）；修改 access 时以新权限重新校验 path。
func (uc *TopicClassUsecase) Update(ctx context.Context, in TopicClassUpdate) (*TopicClass, error) {
	if slices.Contains(in.Fields, TopicClassFieldAccess) && in.Access == "" {
		return nil, InvalidField("topic_class.access", "不能为空")
	}
	var out *TopicClass
	err := uc.d.Tx.InTx(ctx, in.TenantID, func(ctx context.Context) error {
		p, cur, err := uc.lock(ctx, in.TopicClassTarget)
		if err != nil {
			return err
		}
		next, changed, err := mergeTopicClass(p, cur, in)
		if err != nil {
			return err
		}
		if len(changed) == 0 {
			out = cur
			return nil
		}
		if err := uc.checkBinding(ctx, p, next.Access, next.ScriptEnabled); err != nil {
			return err
		}
		updated, err := uc.d.TopicClasses.UpdateTopicClass(ctx, next)
		if err != nil {
			return err
		}
		updated.ProductKey = p.ProductKey
		out = updated
		return uc.changed(ctx, p, AuditEntry{Action: "updated", Old: cur, New: updated, ChangedFields: changed},
			cur.ID)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// mergeTopicClass 返回 cur 中掩码字段替换为 in 的取值后的 Topic 类与取值变化的字段。产品已发布时更改权限或描述返回
// PRODUCT_PUBLISHED_IMMUTABLE；access 变化时以新权限重新校验 path。
func mergeTopicClass(p *Product, cur *TopicClass, in TopicClassUpdate) (*TopicClass, []string, error) {
	next := *cur
	for _, f := range in.Fields {
		switch f {
		case TopicClassFieldAccess:
			next.Access = in.Access
		case TopicClassFieldDescription:
			next.Description = in.Description
		case TopicClassFieldScriptEnabled:
			next.ScriptEnabled = in.ScriptEnabled
		}
	}
	var changed []string
	if next.Access != cur.Access {
		changed = append(changed, TopicClassFieldAccess)
	}
	if next.Description != cur.Description {
		changed = append(changed, TopicClassFieldDescription)
	}
	if len(changed) > 0 && p.State == ProductPublished {
		return nil, nil, ErrProductPublishedImmutable.WithMetadata("product_id", p.ID.String(),
			"field", immutableFieldTopicClassPrefix+changed[0])
	}
	if next.Access != cur.Access {
		if err := validateTopicClass(p.ProductKey, next.Path, next.Access); err != nil {
			return nil, nil, err
		}
	}
	if next.ScriptEnabled != cur.ScriptEnabled {
		changed = append(changed, TopicClassFieldScriptEnabled)
	}
	return &next, changed, nil
}

// checkBinding 与脚本发布共用产品行锁，按合并后的权限与开关检查最新版本。
func (uc *TopicClassUsecase) checkBinding(ctx context.Context, p *Product, access TopicAccess, enabled bool) error {
	if !enabled {
		return nil
	}
	if access == TopicAccessSub {
		return ErrTopicClassInvalid.WithMetadata("rule", "script_requires_publish")
	}
	required := ErrProductScriptRequired.WithMetadata("product_id", p.ID.String(),
		"function", ScriptTransformPayload.String())
	if p.ScriptVersion == 0 {
		return required
	}
	v, err := uc.d.Scripts.GetVersionByNumber(ctx, p.TenantID, p.ID, p.ScriptVersion)
	if errors.Is(err, ErrProductScriptNotFound) {
		return required
	}
	if err != nil {
		return err
	}
	if !slices.Contains(v.Functions, ScriptTransformPayload) {
		return required
	}
	return nil
}

// Delete 删除 Topic 类（物理删除）。已发布的产品不能删除 Topic 类（PRODUCT_PUBLISHED_IMMUTABLE）。
func (uc *TopicClassUsecase) Delete(ctx context.Context, t TopicClassTarget) error {
	return uc.d.Tx.InTx(ctx, t.TenantID, func(ctx context.Context) error {
		p, cur, err := uc.lock(ctx, t)
		if err != nil {
			return err
		}
		if p.State == ProductPublished {
			return ErrProductPublishedImmutable.WithMetadata("product_id", p.ID.String(),
				"field", immutableFieldTopicClasses)
		}
		if err := uc.d.TopicClasses.DeleteTopicClass(ctx, t.TenantID, t.ProductID, t.ID); err != nil {
			return err
		}
		return uc.changed(ctx, p, AuditEntry{Action: "deleted", Old: cur}, cur.ID)
	})
}

// lock 以 FOR UPDATE 锁定产品行后读取 Topic 类并校验 etag（D6）。
func (uc *TopicClassUsecase) lock(ctx context.Context, t TopicClassTarget) (*Product, *TopicClass, error) {
	p, err := uc.d.Products.GetProduct(ctx, t.TenantID, t.ProductID, LockUpdate)
	if err != nil {
		return nil, nil, err
	}
	c, err := uc.d.TopicClasses.GetTopicClass(ctx, t.TenantID, t.ProductID, t.ID)
	if err != nil {
		return nil, nil, err
	}
	if t.ExpectedRevision != 0 && t.ExpectedRevision != c.Revision {
		return nil, nil, ErrConflict
	}
	c.ProductKey = p.ProductKey
	return p, c, nil
}

// changed 递增产品 revision，发布 product.changed（TOPIC_CLASSES_CHANGED）并写 Topic 类的审计（entry 只需给出动作与前后值）。
func (uc *TopicClassUsecase) changed(ctx context.Context, p *Product, entry AuditEntry, id uuid.UUID) error {
	touched, err := uc.d.TopicClasses.TouchProduct(ctx, p.TenantID, p.ID)
	if err != nil {
		return err
	}
	err = uc.d.Events.Publish(ctx, Event{
		TenantID: touched.TenantID, AggregateID: touched.ID.String(), AggregateVersion: touched.Revision,
		Payload: ProductChanged{
			ProductKey: touched.ProductKey, Revision: touched.Revision, Change: ChangeTopicClassesChanged,
			ThingModelVersion: touched.ThingModelVersion,
		},
	})
	if err != nil {
		return err
	}
	entry.TenantID, entry.Entity = p.TenantID, auditEntityTopicClass
	entry.ResourceType, entry.ResourceName = TopicClassResourceType, TopicClassResourceName(p.ID, id)
	return uc.d.Auditor.Record(ctx, entry)
}

// validateTopicClass 以 protocol/topic 校验 Topic 类（设备协议 §3.3），失败返回 TOPIC_CLASS_INVALID（metadata rule）。
func validateTopicClass(productKey, path string, access TopicAccess) error {
	err := topic.ValidateUserClass(productKey, path, access.protocol())
	if err == nil {
		return nil
	}
	var te *topic.Error
	if !errors.As(err, &te) {
		return err
	}
	return ErrTopicClassInvalid.WithMetadata("rule", te.Rule).WithMessage("Topic 类不合法：" + te.Message).
		WithCause(err)
}
