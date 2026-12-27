package data

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// productListColumns 是 ListProducts / CountProducts 的过滤字段白名单（PG-39）。category 的取值为品类 ID
// （service 层已从资源名 categories/{id} 解析）。
var productListColumns = map[string]db.FilterColumn{
	"product_key":  {Name: "product.product_key", Kind: db.ColText},
	"display_name": {Name: "product.display_name", Kind: db.ColText},
	"node_type": {Name: "product.node_type", Kind: db.ColText, Values: map[string]string{
		"NODE_TYPE_DIRECT": string(biz.NodeDirect), "NODE_TYPE_GATEWAY": string(biz.NodeGateway),
		"NODE_TYPE_SUB_DEVICE": string(biz.NodeSubDevice), "NODE_TYPE_EDGE": string(biz.NodeEdge),
		"NODE_TYPE_VIDEO": string(biz.NodeVideo),
	}},
	"data_format": {Name: "product.data_format", Kind: db.ColText, Values: map[string]string{
		"DATA_FORMAT_ALINK_JSON": string(biz.DataFormatAlinkJSON), "DATA_FORMAT_RAW": string(biz.DataFormatRaw),
	}},
	"state": {Name: "product.state", Kind: db.ColText, Values: map[string]string{
		"STATE_DEVELOPING": string(biz.ProductDeveloping), "STATE_PUBLISHED": string(biz.ProductPublished),
	}},
	"category": {Name: "product.category_id", Kind: db.ColUUID},
}

// productOrderColumns 是可排序字段。
var productOrderColumns = map[string]db.FilterColumn{
	"create_time":  {Name: "product.created_at", Kind: db.ColTime},
	"display_name": productListColumns["display_name"],
}

// defaultProductOrder 是列表的默认排序：创建时间倒序（tiebreak 为 id）。
var defaultProductOrder = []listing.OrderField{{Field: "create_time", Desc: true}}

// ProductRepo 实现 biz.ProductRepo。全部查询带显式的 tenant_id 条件并排除已删除的行（RLS 之外的第二道约束）。
type ProductRepo struct{ d *Data }

var _ biz.ProductRepo = (*ProductRepo)(nil)

// NewProductRepo 创建产品仓储。
func NewProductRepo(d *Data) *ProductRepo { return &ProductRepo{d: d} }

func productNotFound(id uuid.UUID) error {
	return biz.ErrProductNotFound.WithMetadata("product_id", id.String())
}

// lockingFor 返回行锁子句；LockNone 返回 nil。
func lockingFor(mode biz.LockMode) (clause.Expression, error) {
	switch mode {
	case biz.LockNone:
		return nil, nil
	case biz.LockShare:
		return clause.Locking{Strength: clause.LockingStrengthShare}, nil
	case biz.LockUpdate:
		return clause.Locking{Strength: clause.LockingStrengthUpdate}, nil
	default:
		return nil, fmt.Errorf("未知的行锁模式 %d", mode)
	}
}

// withLock 按 mode 给查询追加行锁子句。
func withLock(q *gorm.DB, mode biz.LockMode) (*gorm.DB, error) {
	lock, err := lockingFor(mode)
	if err != nil || lock == nil {
		return q, err
	}
	return q.Clauses(lock), nil
}

// returning 返回 RETURNING 子句（列名来自白名单，禁止 RETURNING *）。
func returning(columns ...string) clause.Returning {
	cols := make([]clause.Column, len(columns))
	for i, c := range columns {
		cols[i] = clause.Column{Name: c}
	}
	return clause.Returning{Columns: cols}
}

// storedNow 返回截断到 PostgreSQL 时间精度（微秒）的当前时间：插入后直接由 Go 值返回的资源与之后从库中读出的相同。
func storedNow(d *Data) time.Time { return d.now().Truncate(time.Microsecond) }

// columnList 返回逗号分隔的列名（列名只来自本包的列清单常量）。
func columnList(cols []string) string { return strings.Join(cols, ", ") }

// live 返回指定租户中未删除产品的查询。
func (r *ProductRepo) live(ctx context.Context, tenantID uuid.UUID) (*gorm.DB, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	return tx.Model(&productModel{}).Where("product.tenant_id = ? AND product.deleted_at IS NULL", tenantID), nil
}

// GetProduct 实现 biz.ProductRepo。
func (r *ProductRepo) GetProduct(ctx context.Context, tenantID, id uuid.UUID, lock biz.LockMode,
) (*biz.Product, error) {
	q, err := r.live(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if q, err = withLock(q.Select(productColumns).Where("product.id = ?", id), lock); err != nil {
		return nil, err
	}
	var row productModel
	err = q.Take(&row).Error
	if isNotFound(err) {
		return nil, productNotFound(id)
	}
	if err != nil {
		return nil, wrap("读取产品", err)
	}
	return productFromModel(&row)
}

// ListProducts 实现 biz.ProductRepo。
func (r *ProductRepo) ListProducts(ctx context.Context, tenantID uuid.UUID, lq listing.Query,
) ([]*biz.Product, error) {
	q, err := r.live(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if q, err = db.ApplyFilter(q, lq.Filter, productListColumns); err != nil {
		return nil, err
	}
	if q, err = db.ApplyOrder(q, lq.OrderBy, productOrderColumns, defaultProductOrder, "product.id"); err != nil {
		return nil, err
	}
	var rows []productModel
	if err := db.ApplyPage(q.Select(productColumns), lq.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出产品", err)
	}
	out := make([]*biz.Product, 0, len(rows))
	for i := range rows {
		p, err := productFromModel(&rows[i])
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

// CountProducts 实现 biz.ProductRepo。
func (r *ProductRepo) CountProducts(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition,
) (int64, error) {
	q, err := r.live(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	if q, err = db.ApplyFilter(q, filter, productListColumns); err != nil {
		return 0, err
	}
	var n int64
	if err := q.Count(&n).Error; err != nil {
		return 0, wrap("统计产品", err)
	}
	return n, nil
}

// InsertProduct 实现 biz.ProductRepo。
func (r *ProductRepo) InsertProduct(ctx context.Context, p *biz.Product, secret biz.SealedSecret,
) (*biz.Product, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	row, err := productToModel(p)
	if err != nil {
		return nil, err
	}
	now, by := storedNow(r.d), biz.CreatedBy(ctx)
	row.CreatedAt, row.UpdatedAt, row.CreatedBy, row.UpdatedBy = now, now, by, by
	row.SecretCipher, row.KeyVersion = secret.Cipher, keyVersion(secret.KeyVersion)
	if err := tx.Select(productInsertColumns).Create(&row).Error; err != nil {
		return nil, wrap("创建产品", err)
	}
	return productFromModel(&row)
}

// update 更新未删除产品的列并 revision + 1、记录 updated_at / updated_by，返回更新后的产品（RETURNING）。
func (r *ProductRepo) update(ctx context.Context, tenantID, id uuid.UUID, cols map[string]any, op string,
) (*biz.Product, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	cols["revision"] = gorm.Expr("revision + 1")
	cols["updated_at"] = r.d.now()
	cols["updated_by"] = biz.CreatedBy(ctx)
	var row productModel
	res := tx.Model(&row).Clauses(returning(productColumns...)).
		Where("tenant_id = ? AND id = ? AND deleted_at IS NULL", tenantID, id).Updates(cols)
	if res.Error != nil {
		return nil, wrap(op, res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, productNotFound(id)
	}
	return productFromModel(&row)
}

// UpdateProduct 实现 biz.ProductRepo。
func (r *ProductRepo) UpdateProduct(ctx context.Context, p *biz.Product) (*biz.Product, error) {
	access, err := encodeAccess(p.Access)
	if err != nil {
		return nil, err
	}
	runtime, err := encodeRuntime(p.Runtime)
	if err != nil {
		return nil, err
	}
	return r.update(ctx, p.TenantID, p.ID, map[string]any{
		"display_name": p.DisplayName, "description": p.Description, "access_config": access,
		"runtime_config": runtime, "state": string(p.State), "publish_time": utcPtr(p.PublishTime),
	}, "更新产品")
}

// GetSecret 实现 biz.ProductRepo。
func (r *ProductRepo) GetSecret(ctx context.Context, tenantID, id uuid.UUID) (biz.SealedSecret, error) {
	q, err := r.live(ctx, tenantID)
	if err != nil {
		return biz.SealedSecret{}, err
	}
	var row productModel
	err = q.Select("secret_cipher", "key_version").Where("product.id = ?", id).Take(&row).Error
	if isNotFound(err) {
		return biz.SealedSecret{}, productNotFound(id)
	}
	if err != nil {
		return biz.SealedSecret{}, wrap("读取产品密钥", err)
	}
	if row.KeyVersion < 1 {
		return biz.SealedSecret{}, fmt.Errorf("产品 %s 的密钥版本 %d 不合法", id, row.KeyVersion)
	}
	return biz.SealedSecret{Cipher: row.SecretCipher, KeyVersion: uint32(row.KeyVersion)}, nil
}

// UpdateSecret 实现 biz.ProductRepo。
func (r *ProductRepo) UpdateSecret(ctx context.Context, tenantID, id uuid.UUID, secret biz.SealedSecret,
) (*biz.Product, error) {
	return r.update(ctx, tenantID, id, map[string]any{
		"secret_cipher": secret.Cipher, "key_version": keyVersion(secret.KeyVersion),
	}, "更新产品密钥")
}

// SoftDeleteProduct 实现 biz.ProductRepo。
func (r *ProductRepo) SoftDeleteProduct(ctx context.Context, tenantID, id uuid.UUID) (*biz.Product, error) {
	return r.update(ctx, tenantID, id, map[string]any{"deleted_at": r.d.now()}, "删除产品")
}

// keyVersion 把 DEK 版本转换为 integer 列的值（DEK 版本从 1 递增，超出 int32 只在数据损坏时出现，取上限）。
func keyVersion(v uint32) int32 {
	if v > 1<<31-1 {
		return 1<<31 - 1
	}
	return int32(v)
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func uuidPtr(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

func derefUUID(id *uuid.UUID) uuid.UUID {
	if id == nil {
		return uuid.Nil
	}
	return *id
}

func productToModel(p *biz.Product) (productModel, error) {
	access, err := encodeAccess(p.Access)
	if err != nil {
		return productModel{}, err
	}
	runtime, err := encodeRuntime(p.Runtime)
	if err != nil {
		return productModel{}, err
	}
	return productModel{
		ID: p.ID, TenantID: p.TenantID, ProductKey: p.ProductKey, DisplayName: p.DisplayName,
		Description: p.Description, CategoryID: uuidPtr(p.CategoryID), NodeType: string(p.NodeType),
		DataFormat: string(p.DataFormat), State: string(p.State), AccessConfig: access, RuntimeConfig: runtime,
		ThingModelVersion: p.ThingModelVersion, ScriptVersion: p.ScriptVersion,
		PublishTime: utcPtr(p.PublishTime), Revision: p.Revision,
	}, nil
}

func productFromModel(row *productModel) (*biz.Product, error) {
	access, err := decodeAccess(row.AccessConfig)
	if err != nil {
		return nil, biz.CorruptedProduct(row.ID, "产品接入配置无法解码").WithCause(err)
	}
	runtime, err := decodeRuntime(row.RuntimeConfig)
	if err != nil {
		return nil, biz.CorruptedProduct(row.ID, "产品运行配置无法解码").WithCause(err)
	}
	if !validProductEnums(row) {
		return nil, biz.CorruptedProduct(row.ID, "产品枚举列取值无效")
	}
	return &biz.Product{
		ID: row.ID, TenantID: row.TenantID, ProductKey: row.ProductKey,
		ProductSettings: biz.ProductSettings{
			DisplayName: row.DisplayName, Description: row.Description, Access: access, Runtime: runtime,
		},
		CategoryID: derefUUID(row.CategoryID), NodeType: biz.NodeType(row.NodeType),
		DataFormat: biz.DataFormat(row.DataFormat), State: biz.ProductState(row.State),
		ThingModelVersion: row.ThingModelVersion, ScriptVersion: row.ScriptVersion,
		PublishTime: utcPtr(row.PublishTime), Revision: row.Revision,
		CreatedAt: row.CreatedAt.UTC(), UpdatedAt: row.UpdatedAt.UTC(), CreatedBy: row.CreatedBy,
		UpdatedBy: row.UpdatedBy,
	}, nil
}

// validProductEnums 防止未知的存储值被转为 UNSPECIFIED 后进入下游的配置缓存。
func validProductEnums(row *productModel) bool {
	return slices.Contains([]biz.NodeType{
		biz.NodeDirect, biz.NodeGateway, biz.NodeSubDevice,
		biz.NodeEdge, biz.NodeVideo,
	},
		biz.NodeType(row.NodeType)) &&
		(row.DataFormat == string(biz.DataFormatAlinkJSON) || row.DataFormat == string(biz.DataFormatRaw)) &&
		(row.State == string(biz.ProductDeveloping) || row.State == string(biz.ProductPublished))
}

// 配置的存储格式：AccessConfig / RuntimeConfig 的 protojson（第 5.2 节）。回读忽略未知字段，未设置的 Duration 记为
// biz.DurationUnset，再由 biz 补齐默认值，使旧行缺少的新字段取默认值、旧副本能读新副本写入的行（PG-51）。

var configUnmarshal = protojson.UnmarshalOptions{DiscardUnknown: true}

func encodeAccess(a biz.AccessConfig) (string, error) {
	types := make([]productv1.AuthType, len(a.AuthTypes))
	for i, t := range a.AuthTypes {
		types[i] = productv1.AuthType(t)
	}
	b, err := protojson.Marshal(&productv1.AccessConfig{
		AuthTypes: types,
		DynamicRegistration: &productv1.DynamicRegistration{
			Enabled: a.DynamicRegistration.Enabled,
			Mode:    productv1.DynamicRegistration_Mode(a.DynamicRegistration.Mode),
		},
		JitpEnabled: a.JITPEnabled, TokenTtl: durationpb.New(a.TokenTTL),
		PasswordMaxTtl: durationpb.New(a.PasswordMaxTTL),
	})
	if err != nil {
		return "", fmt.Errorf("编码接入配置: %w", err)
	}
	return string(b), nil
}

func encodeRuntime(c biz.RuntimeConfig) (string, error) {
	b, err := protojson.Marshal(&productv1.RuntimeConfig{
		HeartbeatInterval: durationpb.New(c.HeartbeatInterval), OfflineDebounce: durationpb.New(c.OfflineDebounce),
		ValidationMode: productv1.RuntimeConfig_ValidationMode(c.ValidationMode),
		LateThreshold:  durationpb.New(c.LateThreshold), DeviceLogEnabled: c.DeviceLogEnabled,
		DebugEnabled: c.DebugEnabled, NumericIdCompat: c.NumericIDCompat, BoolAsInt: c.BoolAsInt,
		OfflineQueuePolicy: productv1.RuntimeConfig_OfflineQueuePolicy(c.OfflineQueuePolicy),
	})
	if err != nil {
		return "", fmt.Errorf("编码运行配置: %w", err)
	}
	return string(b), nil
}

// decodeAccess 把存储的接入配置解码为领域模型并补齐默认值（未知字段忽略）。
func decodeAccess(raw string) (biz.AccessConfig, error) {
	var pb productv1.AccessConfig
	if err := configUnmarshal.Unmarshal([]byte(raw), &pb); err != nil {
		return biz.AccessConfig{}, fmt.Errorf("解码接入配置: %w", err)
	}
	types := make([]biz.AuthType, len(pb.GetAuthTypes()))
	for i, t := range pb.GetAuthTypes() {
		types[i] = biz.AuthType(t)
	}
	return biz.AccessConfig{
		AuthTypes: types,
		DynamicRegistration: biz.DynamicRegistration{
			Enabled: pb.GetDynamicRegistration().GetEnabled(),
			Mode:    biz.RegistrationMode(pb.GetDynamicRegistration().GetMode()),
		},
		JITPEnabled: pb.GetJitpEnabled(), TokenTTL: storedDuration(pb.GetTokenTtl()),
		PasswordMaxTTL: storedDuration(pb.GetPasswordMaxTtl()),
	}.WithDefaults(), nil
}

// decodeRuntime 把存储的运行配置解码为领域模型并补齐默认值（未知字段忽略）。
func decodeRuntime(raw string) (biz.RuntimeConfig, error) {
	var pb productv1.RuntimeConfig
	if err := configUnmarshal.Unmarshal([]byte(raw), &pb); err != nil {
		return biz.RuntimeConfig{}, fmt.Errorf("解码运行配置: %w", err)
	}
	return biz.RuntimeConfig{
		HeartbeatInterval: storedDuration(pb.GetHeartbeatInterval()),
		OfflineDebounce:   storedDuration(pb.GetOfflineDebounce()),
		ValidationMode:    biz.ValidationMode(pb.GetValidationMode()),
		LateThreshold:     storedDuration(pb.GetLateThreshold()),
		DeviceLogEnabled:  pb.GetDeviceLogEnabled(), DebugEnabled: pb.GetDebugEnabled(),
		NumericIDCompat: pb.GetNumericIdCompat(), BoolAsInt: pb.GetBoolAsInt(),
		OfflineQueuePolicy: biz.OfflineQueuePolicy(pb.GetOfflineQueuePolicy()),
	}.WithDefaults(), nil
}

// storedDuration 返回存储的 Duration；未设置时为 biz.DurationUnset。
func storedDuration(d *durationpb.Duration) time.Duration {
	if d == nil {
		return biz.DurationUnset
	}
	return d.AsDuration()
}
