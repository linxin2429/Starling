package client

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// SchemaReader 只访问 product 的累积存储结构。
type SchemaReader interface {
	ResolveStorageSchema(context.Context, uuid.UUID, uuid.UUID) (*productv1.StorageSchema, error)
}

// ModelReader 读取不可变的已发布物模型文档，由 productclient.CompiledCache 提供。
type ModelReader interface {
	Get(context.Context, uuid.UUID, uuid.UUID, int64) (*tsl.Model, error)
}

// Products 将产品域存储结构与文档适配为领域类型。
type Products struct {
	Schemas SchemaReader
	Models  ModelReader
}

func productError(err error) error {
	switch errorx.From(err).Reason() {
	case "PRODUCT_NOT_FOUND", "PRODUCT_TSL_NOT_PUBLISHED":
		return fmt.Errorf("%w: %w", schema.ErrProductNotFound, err)
	}
	if errors.Is(err, productclient.ErrDataCorrupted) {
		return fmt.Errorf("%w: %w", schema.ErrInvalidSchema, err)
	}
	return err
}

// Resolve 强制访问 product，保留首次出现版本与已废弃信息。
func (p Products) Resolve(ctx context.Context, key schema.Key) (*schema.Storage, error) {
	s, err := p.Schemas.ResolveStorageSchema(ctx, key.TenantID, key.ProductID)
	if err != nil {
		return nil, fmt.Errorf("product.ResolveStorageSchema: %w", productError(err))
	}
	return Storage(s), nil
}

// Storage 转换发布通知和回源接口共用的累积结构。
func Storage(s *productv1.StorageSchema) *schema.Storage {
	result := &schema.Storage{
		Version: s.GetVersion(), Columns: make([]tsl.Column, 0, len(s.GetColumns())),
		ExtProperties: make([]tsl.ExtProperty, 0, len(s.GetExtProperties())),
	}
	for _, c := range s.GetColumns() {
		result.Columns = append(result.Columns, tsl.Column{
			Name: c.GetColumnName(), Type: tsl.ColumnType(c.GetType()), Length: int(c.GetLengthBytes()),
			FirstVersion: c.GetFirstVersion(), Deprecated: c.GetDeprecated(),
		})
	}
	for _, e := range s.GetExtProperties() {
		result.ExtProperties = append(result.ExtProperties, tsl.ExtProperty{
			Identifier: e.GetIdentifier(), Encoding: tsl.ExtEncoding(e.GetEncoding()),
		})
	}
	return result
}

// CompileModel 用于 productclient.CompiledCache，按规范文档的四倍预估解析后占用。
func CompileModel(content string) (*tsl.Model, int64, error) {
	model, err := tsl.ParseCanonical([]byte(content))
	if err != nil {
		return nil, 0, fmt.Errorf("%w: 解析物模型: %w", schema.ErrInvalidSchema, err)
	}
	return model, 4 * int64(len(content)), nil
}

// Model 使用按版本号与摘要检查过的已解析物模型。
func (p Products) Model(ctx context.Context, key schema.Key, version int64) (*tsl.Model, error) {
	model, err := p.Models.Get(ctx, key.TenantID, key.ProductID, version)
	if err != nil {
		return nil, fmt.Errorf("product.ResolveThingModel: %w", productError(err))
	}
	return model, nil
}
