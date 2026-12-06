package service

import (
	"fmt"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/protocol/tsl"
)

// bench1000Model 返回 1000 个属性（double、int、bool、text(32)、long 各 200 个）的物模型；displayName 用于制造小改动。
func bench1000Model(displayName string) *tsl.Model {
	types := []tsl.DataType{
		{Type: tsl.TypeDouble},
		{Type: tsl.TypeInt},
		{Type: tsl.TypeBool},
		{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 32}},
		{Type: tsl.TypeLong},
	}
	m := &tsl.Model{}
	for i := range tsl.MaxProperties {
		m.Properties = append(m.Properties, tsl.Property{
			Identifier: fmt.Sprintf("property_%04d", i), Name: fmt.Sprintf("属性 %d", i), AccessMode: tsl.ReadOnly,
			DataType: types[i%len(types)],
		})
	}
	m.Properties[0].Name = displayName
	return m
}

// BenchmarkPlan1000Properties 测量发布事务中的纯计算（设计第 12 节「1000 个属性的解析与规划约 50ms」的依据）：
// 以 ParseCanonical 解析草稿与上一版本、Ledger.Plan、台账转换为存储 schema 并编码（计费字节与 tsl.published 载荷）。
// first 为首次发布（空台账），republish 为已发布同一模型后只改一个显示名再发布。
func BenchmarkPlan1000Properties(b *testing.B) {
	marshal := func(m *tsl.Model) []byte {
		doc, err := m.Marshal()
		if err != nil {
			b.Fatal(err)
		}
		return doc
	}
	prevDoc := marshal(bench1000Model("v1"))
	prev, err := tsl.ParseCanonical(prevDoc)
	if err != nil {
		b.Fatal(err)
	}
	first, err := (&tsl.Ledger{}).Plan(prev, tsl.PlanOptions{})
	if err != nil || len(first.Errors()) > 0 {
		b.Fatalf("首次规划失败：%v %v", err, first.Issues)
	}
	cases := []struct {
		name    string
		ledger  *tsl.Ledger
		prevDoc []byte
		doc     []byte
	}{
		{name: "first", ledger: &tsl.Ledger{}, doc: prevDoc},
		{name: "republish", ledger: first.Next, prevDoc: prevDoc, doc: marshal(bench1000Model("v2"))},
	}
	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				m, err := tsl.ParseCanonical(c.doc)
				if err != nil {
					b.Fatal(err)
				}
				opts := tsl.PlanOptions{TextExtThreshold: tsl.DefaultTextExtThreshold}
				if c.prevDoc != nil {
					if opts.Previous, err = tsl.ParseCanonical(c.prevDoc); err != nil {
						b.Fatal(err)
					}
				}
				p, err := c.ledger.Plan(m, opts)
				if err != nil || len(p.Errors()) > 0 {
					b.Fatalf("规划失败：%v %v", err, p.Issues)
				}
				if _, err := proto.Marshal(StorageSchemaFromLedger(p.Next)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
