package service

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/protocol/tsl/tsltest"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// planLedger 以空台账发布 m，返回发布后的台账。
func planLedger(t *testing.T, m *tsl.Model) *tsl.Ledger {
	t.Helper()
	p, err := (&tsl.Ledger{}).Plan(m, tsl.PlanOptions{})
	require.NoError(t, err)
	require.Empty(t, p.Errors())
	return p.Next
}

func TestStorageSchemaFromLedger(t *testing.T) {
	t.Parallel()
	m := &tsl.Model{
		Properties: []tsl.Property{
			{Identifier: "temp", Name: "t", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeDouble}},
			{Identifier: "on", Name: "o", AccessMode: tsl.ReadWrite, DataType: tsl.DataType{Type: tsl.TypeBool}},
			{
				Identifier: "label", Name: "l", AccessMode: tsl.ReadWrite,
				DataType: tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 16}},
			},
			{
				Identifier: "note", Name: "n", AccessMode: tsl.ReadWrite,
				DataType: tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 4000}},
			},
			{
				Identifier: "samples", Name: "s", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{
					Type: tsl.TypeArray, Array: &tsl.ArraySpecs{MaxSize: 4, Item: tsl.DataType{Type: tsl.TypeInt}},
				},
			},
		},
		Modules: []tsl.Module{{Identifier: "pump", Name: "p", Properties: []tsl.Property{
			{Identifier: "speed", Name: "s", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeLong}},
		}}},
	}
	got := StorageSchemaFromLedger(planLedger(t, m))
	want := &productv1.StorageSchema{
		Version: 1,
		Columns: []*productv1.StorageColumn{
			{ColumnName: "c_label", Type: productv1.StorageColumn_COLUMN_TYPE_VARCHAR, LengthBytes: 16, FirstVersion: 1},
			{ColumnName: "c_on", Type: productv1.StorageColumn_COLUMN_TYPE_BOOL, FirstVersion: 1},
			{ColumnName: "c_pump__speed", Type: productv1.StorageColumn_COLUMN_TYPE_BIGINT, FirstVersion: 1},
			{ColumnName: "c_temp", Type: productv1.StorageColumn_COLUMN_TYPE_DOUBLE, FirstVersion: 1},
		},
		ExtProperties: []*productv1.ExtProperty{
			{Identifier: "note", Encoding: productv1.ExtProperty_ENCODING_TEXT},
			{Identifier: "samples", Encoding: productv1.ExtProperty_ENCODING_JSON},
		},
		RowBytes: 8 + 18 + 1 + 8 + 8,
	}
	assert.True(t, proto.Equal(want, got), "got %v", got)
	assert.Equal(t, proto.Size(got), StorageSchemaSizer{}.StorageSchemaBytes(planLedger(t, m)), "计费口径与载荷同源")

	empty := StorageSchemaFromLedger(&tsl.Ledger{})
	assert.Empty(t, empty.GetColumns(), "0 列：data 不建表")
	assert.Equal(t, int32(tsl.TimestampBytes), empty.GetRowBytes())
}

// TestStorageSchemaEnumsMatchTSL 校验列类型与取值编码的枚举值与 protocol/tsl 一一对应。
func TestStorageSchemaEnumsMatchTSL(t *testing.T) {
	t.Parallel()
	cols := map[tsl.ColumnType]productv1.StorageColumn_ColumnType{
		tsl.ColumnBool: productv1.StorageColumn_COLUMN_TYPE_BOOL, tsl.ColumnInt: productv1.StorageColumn_COLUMN_TYPE_INT,
		tsl.ColumnBigInt: productv1.StorageColumn_COLUMN_TYPE_BIGINT, tsl.ColumnFloat: productv1.StorageColumn_COLUMN_TYPE_FLOAT,
		tsl.ColumnDouble:  productv1.StorageColumn_COLUMN_TYPE_DOUBLE,
		tsl.ColumnVarchar: productv1.StorageColumn_COLUMN_TYPE_VARCHAR,
	}
	assert.Len(t, cols, len(productv1.StorageColumn_ColumnType_name)-1)
	for c, want := range cols {
		assert.Equal(t, int32(want), int32(c), c.String())
	}
	assert.Equal(t, int32(productv1.ExtProperty_ENCODING_TEXT), int32(tsl.ExtText))
	assert.Equal(t, int32(productv1.ExtProperty_ENCODING_JSON), int32(tsl.ExtJSON))
	assert.Len(t, productv1.ExtProperty_Encoding_name, 3)
}

// TestTslPublishedWorstEventSize 守护 tsl.published 的大小上界（设计第 10 节）：最坏台账（最多列、最长列名、最多 prop_ext
// 属性，全部已废弃）转为存储 schema，装入 TslPublishedPayload 与 DomainEvent 后编码小于 512 KiB。
func TestTslPublishedWorstEventSize(t *testing.T) {
	t.Parallel()
	worst := tsltest.WorstLedger(t)
	require.Len(t, worst.Columns(), tsltest.WorstColumns)
	require.Len(t, worst.ExtProperties(), tsltest.WorstExtProperties)

	c := aip.NewCodec("事件载荷")
	RegisterThingModelEvents(c)
	payload, err := c.Encode(biz.TslPublished{
		ProductKey: strings.Repeat("k", 32), Version: worst.Version(), ContentSHA256: strings.Repeat("f", 64),
		PublishTime: time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC), Ledger: worst,
	})
	require.NoError(t, err)
	body, err := anypb.New(payload)
	require.NoError(t, err)
	id := "0193a1b2-0000-7000-8000-000000000001"
	ev := &eventv1.DomainEvent{
		Id: id, Type: "product.tsl.published", Source: "product", TenantId: id, AggregateType: "product_tsl",
		AggregateId: id, AggregateVersion: worst.Version(), OccurTime: timestamppb.Now(),
		Actor: &eventv1.Actor{
			Type: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, Id: id, DisplayName: strings.Repeat("名", 64),
		},
		Payload: body,
	}
	raw, err := proto.Marshal(ev)
	require.NoError(t, err)
	assert.Less(t, len(raw), 512<<10)
	t.Logf("最坏 tsl.published 事件 %d 字节，存储 schema %d 字节", len(raw),
		StorageSchemaSizer{}.StorageSchemaBytes(worst))

	_, err = c.Encode(biz.TslPublished{ProductKey: "k"})
	assert.Error(t, err, "缺少台账不得静默编码")
}
