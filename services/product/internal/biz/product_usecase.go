package biz

import (
	"context"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 产品用例（设计第 5.2、6.1、6.5、6.6、7.1、10 节）。一切写事务按 D6 的顺序加锁：先产品行，再草稿、台账、Topic 类，
// 最后租户用量行；外部调用（KMS 加解密、device 计数）都在事务之外（PG-43）。

// ProductDeps 是产品用例的依赖。
type ProductDeps struct {
	Tx         Transactor
	Events     EventPublisher
	Auditor    Auditor
	Clock      Clock
	IDs        IDGenerator
	Products   ProductRepo
	Routes     RouteRepo
	Init       ProductInitRepo
	Usage      UsageRepo
	Categories CategoryRepo
	Secrets    ProductSecrets
	Devices    DeviceCounter
	Metrics    ProductMetrics
	Quota      Quota
}

// ProductUsecase 实现 ProductService 的业务规则。
type ProductUsecase struct{ d ProductDeps }

// NewProductUsecase 创建产品用例。
func NewProductUsecase(d ProductDeps) *ProductUsecase { return &ProductUsecase{d: d} }

// CreateProductInput 是 CreateProduct 的输入。Settings 中的配置可含「未设置」标记（见 product_config.go），
// NodeType 为空表示未提供，DataFormat 为空时取 alink_json。
type CreateProductInput struct {
	TenantID   uuid.UUID
	Settings   ProductSettings
	CategoryID uuid.UUID
	NodeType   NodeType
	DataFormat DataFormat
}

// UpdateProductInput 是 UpdateProduct 的输入：Fields 为展开后的叶子（SettingLeaves），Values 中对应的叶子生效，
// 未设置的叶子恢复默认值。
type UpdateProductInput struct {
	TenantID         uuid.UUID
	ID               uuid.UUID
	ExpectedRevision int64
	Fields           []string
	Values           ProductSettings
}

// CopyProductInput 是 CopyProduct 的输入。
type CopyProductInput struct {
	TenantID    uuid.UUID
	SourceID    uuid.UUID
	DisplayName string
}

// ProductList 是产品列表结果。
type ProductList struct {
	Products []*Product
	Total    int64
}

// Get 读取产品。
func (uc *ProductUsecase) Get(ctx context.Context, tenantID, id uuid.UUID) (*Product, error) {
	var out *Product
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		p, err := uc.d.Products.GetProduct(ctx, tenantID, id, LockNone)
		out = p
		return err
	})
	return out, err
}

// List 列出产品。
func (uc *ProductUsecase) List(ctx context.Context, tenantID uuid.UUID, q listing.Query) (*ProductList, error) {
	out := &ProductList{}
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		var err error
		if out.Products, err = uc.d.Products.ListProducts(ctx, tenantID, q); err != nil {
			return err
		}
		out.Total, err = uc.d.Products.CountProducts(ctx, tenantID, q.Filter)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Create 创建产品：默认值与跨字段规则，生成产品 ID、productKey 与 productSecret（事务外加密），物模型草稿取品类标准模板
// （没有时为空模型），最后按配额增加产品数与物模型存储字节（第 6.1 节）。
func (uc *ProductUsecase) Create(ctx context.Context, in CreateProductInput) (*Product, error) {
	switch {
	case in.Settings.DisplayName == "":
		return nil, InvalidField("product.display_name", "不能为空")
	case in.NodeType == "":
		return nil, InvalidField("product.node_type", "不能为空")
	}
	if in.DataFormat == "" {
		in.DataFormat = DataFormatAlinkJSON
	}
	settings := in.Settings
	settings.Access, settings.Runtime = settings.Access.WithDefaults(), settings.Runtime.WithDefaults()
	if err := CheckConfigRules(in.NodeType, settings.Access); err != nil {
		return nil, err
	}
	id := uc.d.IDs.New()
	sealed, err := uc.newSecret(ctx, in.TenantID, id)
	if err != nil {
		return nil, err
	}
	base := Product{
		ID: id, TenantID: in.TenantID, ProductSettings: settings, CategoryID: in.CategoryID, NodeType: in.NodeType,
		DataFormat: in.DataFormat, State: ProductDeveloping, Revision: 1,
	}
	var out *Product
	err = uc.d.Tx.InTx(ctx, in.TenantID, func(ctx context.Context) error {
		doc, err := uc.initialDraft(ctx, in.CategoryID)
		if err != nil {
			return err
		}
		created, err := uc.insert(ctx, base, sealed)
		if err != nil {
			return err
		}
		if err := uc.d.Init.InitThingModel(ctx, in.TenantID, id, doc); err != nil {
			return err
		}
		if err := uc.created(ctx, created, "created", nil); err != nil {
			return err
		}
		out = created
		return uc.d.Usage.AddProduct(ctx, in.TenantID, ProductOverheadBytes+int64(len(doc.Content)), uc.d.Quota)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// initialDraft 返回新产品的初始草稿：品类标准模板的规范字节（品类须存在且未删除），没有品类或模板时为空模型。
func (uc *ProductUsecase) initialDraft(ctx context.Context, categoryID uuid.UUID) (ThingModelDoc, error) {
	if categoryID != uuid.Nil {
		c, err := uc.d.Categories.GetCategory(ctx, categoryID, LockNone)
		if err != nil {
			return ThingModelDoc{}, err
		}
		if c.Template != nil {
			return *c.Template, nil
		}
	}
	return EmptyThingModel()
}

// newSecret 生成 productSecret 并在事务外加密（AAD 绑定产品 ID，事务重试不需要重新加密）。
func (uc *ProductUsecase) newSecret(ctx context.Context, tenantID, productID uuid.UUID) (SealedSecret, error) {
	return uc.d.Secrets.Seal(ctx, tenantID, productID, uc.d.Secrets.Generate())
}

// insert 分配 productKey（路由表）并写入产品行。事务可能重试，base 按值传入，每次都从初始状态开始。
func (uc *ProductUsecase) insert(ctx context.Context, base Product, sealed SealedSecret) (*Product, error) {
	key, err := uc.d.Routes.AllocateKey(ctx, base.TenantID, base.ID)
	if err != nil {
		return nil, err
	}
	base.ProductKey = key
	return uc.d.Products.InsertProduct(ctx, &base, sealed)
}

// created 发布 product.changed（CHANGE_CREATED）并写审计（action 为 created 或 copied）。两者都是创建：旧值为空、
// 新值为新产品；复制时 changed_fields 只含 source:products/{源 ID} 一项，标明复制来源（AuditRecord 没有来源字段）。
func (uc *ProductUsecase) created(ctx context.Context, p *Product, action string, source *Product) error {
	if err := uc.changed(ctx, p, ChangeCreated); err != nil {
		return err
	}
	entry := productAudit(p.TenantID, p.ID, action)
	entry.New = p
	if source != nil {
		entry.ChangedFields = []string{CopySourceField + ProductResourceName(source.ID)}
	}
	return uc.d.Auditor.Record(ctx, entry)
}

// changed 发布 product.changed（AggregateVersion = revision）。
func (uc *ProductUsecase) changed(ctx context.Context, p *Product, change ProductChange) error {
	return uc.d.Events.Publish(ctx, Event{
		TenantID: p.TenantID, AggregateID: p.ID.String(), AggregateVersion: p.Revision,
		Payload: ProductChanged{
			ProductKey: p.ProductKey, Revision: p.Revision, Change: change, ThingModelVersion: p.ThingModelVersion,
		},
	})
}

func productAudit(tenantID, id uuid.UUID, action string) AuditEntry {
	return AuditEntry{
		TenantID: tenantID, Entity: "product", Action: action, ResourceType: ProductResourceType,
		ResourceName: ProductResourceName(id),
	}
}

// Copy 复制产品：新产品为开发中，生成新的 productKey 与 productSecret，复制节点类型、数据格式、品类、接入配置、
// 运行配置、Topic 类与源产品的物模型草稿（不复制已发布版本与设备）。源产品在同一事务内 FOR SHARE 读取。
func (uc *ProductUsecase) Copy(ctx context.Context, in CopyProductInput) (*Product, error) {
	if in.DisplayName == "" {
		return nil, InvalidField("display_name", "不能为空")
	}
	id := uc.d.IDs.New()
	sealed, err := uc.newSecret(ctx, in.TenantID, id)
	if err != nil {
		return nil, err
	}
	var out *Product
	err = uc.d.Tx.InTx(ctx, in.TenantID, func(ctx context.Context) error {
		src, err := uc.d.Products.GetProduct(ctx, in.TenantID, in.SourceID, LockShare)
		if err != nil {
			return err
		}
		base := Product{
			ID: id, TenantID: in.TenantID, CategoryID: src.CategoryID, NodeType: src.NodeType,
			DataFormat: src.DataFormat, State: ProductDeveloping, Revision: 1,
			ProductSettings: ProductSettings{
				DisplayName: in.DisplayName, Access: src.Access, Runtime: src.Runtime,
			},
		}
		created, err := uc.insert(ctx, base, sealed)
		if err != nil {
			return err
		}
		draftBytes, err := uc.d.Init.CopyFromProduct(ctx, in.TenantID, src.ID, id)
		if err != nil {
			return err
		}
		if err := uc.created(ctx, created, "copied", src); err != nil {
			return err
		}
		out = created
		return uc.d.Usage.AddProduct(ctx, in.TenantID, ProductOverheadBytes+draftBytes, uc.d.Quota)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Update 按叶子合并更新产品（第 9.1 节）：以当前配置为基准替换 Fields 列出的叶子并补齐默认值，再检查跨字段规则；
// 已发布的产品修改任一 access 叶子返回 PRODUCT_PUBLISHED_IMMUTABLE。合并后与当前相同时幂等返回（不写库、不发布事件）。
func (uc *ProductUsecase) Update(ctx context.Context, in UpdateProductInput) (*Product, error) {
	if slices.Contains(in.Fields, FieldDisplayName) && in.Values.DisplayName == "" {
		return nil, InvalidField("product.display_name", "不能为空")
	}
	var out *Product
	err := uc.d.Tx.InTx(ctx, in.TenantID, func(ctx context.Context) error {
		cur, err := uc.lockForWrite(ctx, in.TenantID, in.ID, in.ExpectedRevision)
		if err != nil {
			return err
		}
		merged := applySettings(cur.ProductSettings, in.Values, in.Fields)
		changed := changedSettings(&cur.ProductSettings, &merged)
		if len(changed) == 0 {
			out = cur
			return nil
		}
		if cur.State == ProductPublished {
			for _, f := range changed {
				if strings.HasPrefix(f, "access.") {
					return ErrProductPublishedImmutable.WithMetadata("product_id", cur.ID.String(), "field", f)
				}
			}
		}
		if err := CheckConfigRules(cur.NodeType, merged.Access); err != nil {
			return err
		}
		next := *cur
		next.ProductSettings = merged
		updated, err := uc.d.Products.UpdateProduct(ctx, &next)
		if err != nil {
			return err
		}
		out = updated
		return uc.written(ctx, cur, updated, ChangeUpdated, "updated")
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// lockForWrite 以 FOR UPDATE 读取产品并校验 etag（expected 为 0 表示不校验）。
func (uc *ProductUsecase) lockForWrite(ctx context.Context, tenantID, id uuid.UUID, expected int64) (*Product, error) {
	cur, err := uc.d.Products.GetProduct(ctx, tenantID, id, LockUpdate)
	if err != nil {
		return nil, err
	}
	if expected != 0 && expected != cur.Revision {
		return nil, ErrConflict
	}
	return cur, nil
}

// written 发布 product.changed 并写审计（变更前后值为 old 与 updated）。
func (uc *ProductUsecase) written(ctx context.Context, old, updated *Product, change ProductChange, action string,
) error {
	if err := uc.changed(ctx, updated, change); err != nil {
		return err
	}
	entry := productAudit(updated.TenantID, updated.ID, action)
	entry.Old, entry.New = old, updated
	return uc.d.Auditor.Record(ctx, entry)
}

// Publish 发布产品（进入量产状态）：要求已有发布的物模型版本；已发布时幂等返回。
func (uc *ProductUsecase) Publish(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64,
) (*Product, error) {
	return uc.setState(ctx, tenantID, id, expectedRevision, ProductPublished)
}

// Unpublish 撤销发布，回到开发中；开发中时幂等返回。
func (uc *ProductUsecase) Unpublish(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64,
) (*Product, error) {
	return uc.setState(ctx, tenantID, id, expectedRevision, ProductDeveloping)
}

func (uc *ProductUsecase) setState(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64,
	state ProductState,
) (*Product, error) {
	var out *Product
	err := uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		cur, err := uc.lockForWrite(ctx, tenantID, id, expectedRevision)
		if err != nil {
			return err
		}
		if cur.State == state {
			out = cur
			return nil
		}
		next := *cur
		next.State, next.PublishTime = state, nil
		action := "unpublished"
		if state == ProductPublished {
			if cur.ThingModelVersion == 0 {
				return ErrProductNotPublishable.WithMetadata(
					"product_id", id.String(), "rule", "thing_model_not_published")
			}
			if cur.DataFormat == DataFormatRaw && cur.ScriptVersion == 0 {
				return ErrProductNotPublishable.WithMetadata("product_id", id.String(), "rule", "script_not_published")
			}
			now := uc.d.Clock.Now().UTC()
			next.PublishTime, action = &now, "published"
		}
		updated, err := uc.d.Products.UpdateProduct(ctx, &next)
		if err != nil {
			return err
		}
		out = updated
		return uc.written(ctx, cur, updated, ChangeStateChanged, action)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Delete 删除产品（第 6.5 节）：只允许开发中且没有设备的产品。先在快照中校验状态与 etag，再在事务外经 DeviceCounter
// 取设备数，最后在事务内 FOR UPDATE 复核、软删除、写路由墓碑、发布 product.deleted 与 product.changed，产品数 − 1。
func (uc *ProductUsecase) Delete(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64) error {
	cur, err := uc.Get(ctx, tenantID, id)
	if err != nil {
		return err
	}
	if err := deletable(cur, expectedRevision); err != nil {
		return err
	}
	n, err := uc.d.Devices.CountProductDevices(ctx, tenantID, id)
	if err != nil {
		return err
	}
	if n > 0 {
		return ErrProductHasDevices.WithMetadata("product_id", id.String())
	}
	return uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		cur, err := uc.d.Products.GetProduct(ctx, tenantID, id, LockUpdate)
		if err != nil {
			return err
		}
		if err := deletable(cur, expectedRevision); err != nil {
			return err
		}
		return uc.deleteLocked(ctx, cur)
	})
}

// deletable 判断产品能否删除：etag 匹配（expected 为 0 表示不校验）且为开发中。
func deletable(p *Product, expected int64) error {
	if expected != 0 && expected != p.Revision {
		return ErrConflict
	}
	if p.State == ProductPublished {
		return ErrProductPublishedImmutable.WithMetadata("product_id", p.ID.String(), "field", "state")
	}
	return nil
}

// deleteLocked 在已锁定产品行的事务内软删除产品：路由墓碑、product.deleted 与 product.changed（CHANGE_DELETED）、
// 审计，最后产品数 − 1。
func (uc *ProductUsecase) deleteLocked(ctx context.Context, cur *Product) error {
	deleted, err := uc.d.Products.SoftDeleteProduct(ctx, cur.TenantID, cur.ID)
	if err != nil {
		return err
	}
	if err := uc.d.Routes.TombstoneRoute(ctx, cur.TenantID, cur.ID); err != nil {
		return err
	}
	err = uc.d.Events.Publish(ctx, Event{
		TenantID: cur.TenantID, AggregateID: cur.ID.String(), AggregateVersion: deleted.Revision,
		Payload: ProductDeleted{ProductKey: deleted.ProductKey, DeleteTime: deleted.UpdatedAt},
	})
	if err != nil {
		return err
	}
	if err := uc.changed(ctx, deleted, ChangeDeleted); err != nil {
		return err
	}
	entry := productAudit(cur.TenantID, cur.ID, "deleted")
	entry.Old = cur
	if err := uc.d.Auditor.Record(ctx, entry); err != nil {
		return err
	}
	return uc.d.Usage.RemoveProduct(ctx, cur.TenantID)
}

// ResetSecret 重置 productSecret（第 6.6 节）：事务外生成并加密新值，事务内覆盖密文、递增 revision、发布
// product.changed（CHANGE_SECRET_RESET）并写审计，提交后返回新值明文。旧值即时失效，没有宽限期。
func (uc *ProductUsecase) ResetSecret(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64,
) (string, error) {
	secret := uc.d.Secrets.Generate()
	sealed, err := uc.d.Secrets.Seal(ctx, tenantID, id, secret)
	if err != nil {
		return "", err
	}
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		if _, err := uc.lockForWrite(ctx, tenantID, id, expectedRevision); err != nil {
			return err
		}
		updated, err := uc.d.Products.UpdateSecret(ctx, tenantID, id, sealed)
		if err != nil {
			return err
		}
		if err := uc.changed(ctx, updated, ChangeSecretReset); err != nil {
			return err
		}
		entry := productAudit(tenantID, id, "secret_reset")
		entry.ChangedFields = []string{"product_secret"}
		return uc.d.Auditor.Record(ctx, entry)
	})
	if err != nil {
		return "", err
	}
	uc.d.Metrics.SecretOperation("reset")
	return secret, nil
}

// RevealSecret 查看 productSecret（第 6.6 节）：只读事务读密文，事务外解密（失败返回 UNAVAILABLE，没有任何写入），
// 再在事务内写审计（不含密钥），审计提交之后才返回明文；审计无法提交时事务已回滚，返回 UNAVAILABLE 且不返回明文
// （同键重试只会多一条审计，apigw 据此释放幂等占位）。
func (uc *ProductUsecase) RevealSecret(ctx context.Context, tenantID, id uuid.UUID) (string, error) {
	var sealed SealedSecret
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		var err error
		sealed, err = uc.d.Products.GetSecret(ctx, tenantID, id)
		return err
	})
	if err != nil {
		return "", err
	}
	secret, err := uc.d.Secrets.Open(ctx, tenantID, id, sealed)
	if err != nil {
		return "", ErrUnavailable.WithCause(err)
	}
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		return uc.d.Auditor.Record(ctx, productAudit(tenantID, id, "secret_revealed"))
	})
	if err != nil {
		return "", ErrUnavailable.WithCause(err)
	}
	uc.d.Metrics.SecretOperation("reveal")
	return secret, nil
}
