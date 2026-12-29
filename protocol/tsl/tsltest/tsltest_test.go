package tsltest

import (
	"testing"

	"github.com/linxin2429/Starling/protocol/tsl"
)

func TestMirrorLimit(t *testing.T) {
	t.Parallel()
	var empty *tsl.Ledger
	if empty.MirrorColumnCount() != 0 {
		t.Fatal("空台账不应创建镜像")
	}
	for _, n := range []int{4088, 4089} {
		p, err := new(tsl.Ledger).Plan(NumericModel(n), tsl.PlanOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if p.Next.MirrorColumnCount() != n+8 || (len(p.Errors()) == 0) != (n <= 4088) {
			t.Fatalf("%d 个数值列，镜像列数 %d，问题 %v", n, p.Next.MirrorColumnCount(), p.Errors())
		}
	}
}

func TestWorstLedger(t *testing.T) {
	t.Parallel()
	l := WorstLedger(t)
	if l.MirrorColumnCount() != 0 {
		t.Fatal("文本列和扩展属性不应创建镜像")
	}
	cols := l.Columns()
	if len(cols) != WorstColumns {
		t.Fatalf("列数 %d", len(cols))
	}
	for _, c := range cols {
		if len(c.Name) != tsl.MaxColumnNameLen || c.Type != tsl.ColumnVarchar || !c.Deprecated || c.FirstVersion < firstVersion {
			t.Fatalf("列 %+v", c)
		}
	}
	ext := l.ExtProperties()
	if len(ext) != WorstExtProperties {
		t.Fatalf("prop_ext 属性 %d 个", len(ext))
	}
	for _, e := range ext {
		if len(e.Identifier) != tsl.MaxIdentifierLen || e.Encoding != tsl.ExtJSON {
			t.Fatalf("prop_ext 属性 %+v", e)
		}
	}
	t.Logf("最坏台账：行长 %d 字节，序列化 %d 字节", l.RowBytes(), l.EncodedBytes())
	if l.RowBytes() >= tsl.RowBudgetBytes || l.EncodedBytes() > tsl.MaxLedgerBytes || l.Version() != firstVersion+2 {
		t.Fatalf("行长 %d，台账 %d 字节，版本 %d", l.RowBytes(), l.EncodedBytes(), l.Version())
	}
}
