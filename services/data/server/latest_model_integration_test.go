//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

func modelV3() ([]byte, error) {
	prop := func(name string, dt tsl.DataType) tsl.Property {
		return tsl.Property{Identifier: name, Name: name, AccessMode: tsl.ReadOnly, DataType: dt}
	}
	number := tsl.DataType{Type: tsl.TypeInt}
	pair := tsl.DataType{Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{Fields: []tsl.Field{
		{Identifier: "Azimuth", Name: "方向", DataType: number},
		{Identifier: "Speed", Name: "速度", DataType: number},
	}}}
	m := tsl.Model{
		Properties: []tsl.Property{
			prop("rpm", number), prop("voltage", number), prop("Wind", pair),
			prop("History", tsl.DataType{Type: tsl.TypeArray, Array: &tsl.ArraySpecs{MaxSize: 32, Item: number}}),
		},
		Modules: []tsl.Module{{Identifier: "Zone", Name: "区域", Properties: []tsl.Property{
			prop("Running", tsl.DataType{Type: tsl.TypeBool}),
		}}},
	}
	return m.Marshal()
}

func addV3Columns(s *productv1.StorageSchema) {
	s.Columns[1].Deprecated = true
	s.Columns = append(s.Columns,
		&productv1.StorageColumn{ColumnName: "c_wind__azimuth", Type: productv1.StorageColumn_COLUMN_TYPE_INT, FirstVersion: 3},
		&productv1.StorageColumn{ColumnName: "c_wind__speed", Type: productv1.StorageColumn_COLUMN_TYPE_INT, FirstVersion: 3},
		&productv1.StorageColumn{ColumnName: "c_zone__running", Type: productv1.StorageColumn_COLUMN_TYPE_BOOL, FirstVersion: 3},
	)
	s.ExtProperties = []*productv1.ExtProperty{{Identifier: "History", Encoding: productv1.ExtProperty_ENCODING_JSON}}
	s.RowBytes += 9
}

func jsonPoint(id, raw string) *eventv1.PropertyPoint {
	return &eventv1.PropertyPoint{PropertyId: id, Value: &eventv1.PropertyValue{
		Value: &eventv1.PropertyValue_JsonValue{JsonValue: raw},
	}}
}

// mixedLatest 保留低版本的已废弃 text 和旧库的 voltage，加入结构、模块和扩展表数组。
// 触发回填的旧点不能覆盖任何属性，采样时间与值都必须与清空缓存前一致。
func (r *writerRig) mixedLatest(t *testing.T) {
	t.Helper()
	r.products.version.Store(3)
	r.ensureModel(t, 3)
	at := time.Now().UTC().Truncate(time.Millisecond)
	samples := []*eventv1.PropertyPoint{
		jsonPoint("Wind", `{"Azimuth":85,"Speed":9}`),
		jsonPoint("History", `[11,12,13]`),
		{PropertyId: "Zone:Running", Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_BoolValue{BoolValue: true}}},
	}
	for i, p := range samples {
		ack := r.send(t, r.property(at.Add(time.Duration(i)*time.Millisecond), p))
		r.acked(t, ack, service.WriterLatest, service.WriterTD)
	}
	require.Equal(t, 1, r.rows(t, "iot_d90", schema.Extension))
	previous, err := r.live.Get(t.Context(), r.tenant, r.device, nil)
	require.NoError(t, err)
	require.True(t, previous.Complete)
	require.Len(t, previous.Values, 6)
	require.NoError(t, r.kv.FlushAll(t.Context()).Err())
	ack := r.send(t, r.property(at.Add(-5*time.Minute), rpm(5)))
	r.acked(t, ack, service.WriterLatest, service.WriterTD)
	r.latest(t, 280, true)
	s, err := r.live.Get(t.Context(), r.tenant, r.device, nil)
	require.NoError(t, err)
	require.Len(t, s.Values, len(previous.Values))
	for id, want := range previous.Values {
		got := s.Values[id]
		assert.Equal(t, want.SampleTime, got.SampleTime, id)
		assert.True(t, proto.Equal(want.Value, got.Value), "%s 取值不一致，期望 %v，实际 %v", id, want.Value, got.Value)
	}
}
