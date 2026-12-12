package service

import (
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// tsl.Ledger → StorageSchema 的转换（设计第 5.4、10 节）：tsl.published 的载荷、版本计费的存储 schema 字节数
// 与 InternalService.ResolveStorageSchema（T5）共用，三者因此一致。列类型与取值编码的枚举值与 protocol/tsl 一一对应。

// StorageSchemaFromLedger 把发布台账转换为累积存储 schema：列按列名升序、prop_ext 属性按完整标识符的字典序
// （与 tsl.Ledger 的输出顺序一致），行长含 ts。
func StorageSchemaFromLedger(l *tsl.Ledger) *productv1.StorageSchema {
	cols := l.Columns()
	ext := l.ExtProperties()
	out := &productv1.StorageSchema{
		Version: l.Version(), Columns: make([]*productv1.StorageColumn, 0, len(cols)),
		ExtProperties: make([]*productv1.ExtProperty, 0, len(ext)), RowBytes: clampInt32(l.RowBytes()),
	}
	for _, c := range cols {
		out.Columns = append(out.Columns, &productv1.StorageColumn{
			ColumnName: c.Name, Type: productv1.StorageColumn_ColumnType(clampInt32(int(c.Type))),
			LengthBytes: clampInt32(c.Length), FirstVersion: c.FirstVersion, Deprecated: c.Deprecated,
		})
	}
	for _, e := range ext {
		out.ExtProperties = append(out.ExtProperties, &productv1.ExtProperty{
			Identifier: e.Identifier, Encoding: productv1.ExtProperty_Encoding(clampInt32(int(e.Encoding))),
		})
	}
	return out
}

// StorageSchemaSizer 实现 biz.StorageSchemaSizer：存储 schema 的 protobuf 编码字节数（D14 的计费口径）。
type StorageSchemaSizer struct{}

var _ biz.StorageSchemaSizer = StorageSchemaSizer{}

// StorageSchemaBytes 实现 biz.StorageSchemaSizer。
func (StorageSchemaSizer) StorageSchemaBytes(l *tsl.Ledger) int {
	return proto.Size(StorageSchemaFromLedger(l))
}

// tslPublishedToProto 把 tsl.published 的领域载荷编码为 TslPublishedPayload。
func tslPublishedToProto(e biz.TslPublished) (proto.Message, error) {
	if e.Ledger == nil {
		return nil, fmt.Errorf("tsl.published 缺少发布台账（产品 %s，版本 %d）", e.ProductKey, e.Version)
	}
	return &productv1.TslPublishedPayload{
		ProductKey: e.ProductKey, Version: e.Version, ContentSha256: e.ContentSHA256,
		PublishTime: timestamppb.New(e.PublishTime), StorageSchema: StorageSchemaFromLedger(e.Ledger),
	}, nil
}

// RegisterThingModelEvents 注册物模型的事件载荷编码（tsl.published 的存储 schema 由本层转换，设计第 16 节）。
func RegisterThingModelEvents(c *aip.Codec) {
	aip.Register(c, tslPublishedToProto)
}
