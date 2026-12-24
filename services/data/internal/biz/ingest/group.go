package ingest

import (
	"slices"
	"strings"

	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

const (
	maxRows  = 1000
	maxBytes = 1 << 20
)

// signature 只包含受信任的库名、超级表和列名，列名均为小写且不包含分隔符。
type signature struct {
	target  schema.Target
	columns string
}

func (b *Batch) signature() signature {
	return signature{target: b.Target, columns: strings.Join(b.Columns, ",")}
}

// Size 估算 STMT2 本次绑定的字节上限，含每行子表名、标签及每列的类型、长度和空值标记。
func (r Row) Size() int {
	n := 256
	for _, v := range r.Values {
		n += 16
		switch s := v.(type) {
		case string:
			n += len(s)
		case []byte:
			n += len(s)
		}
	}
	return n
}

func (b *Batch) fits(rows, bytes int) bool {
	return len(b.Rows)+rows <= maxRows && b.Bytes+bytes < maxBytes
}

func rowColumns(row Row) []string {
	cols := make([]string, 1, len(row.Values)+1)
	cols[0] = "ts"
	for col := range row.Values {
		cols = append(cols, col)
	}
	slices.Sort(cols[1:])
	return cols
}

// 同一产品同一列集合及固定表连续写入只排序一次。不能仅凭列数相等合并，稀疏上报可能换列。
func homogeneous(rows []Row) (Batch, bool) {
	first := &rows[0]
	if len(rows) > maxRows || first.Target != rows[len(rows)-1].Target {
		return Batch{}, false
	}
	cols := rowColumns(*first)
	size := 256 + len(cols) - 1
	for _, col := range cols {
		size += len(col)
	}
	for i := range rows {
		r := &rows[i]
		if i > 0 {
			if r.Target != first.Target || len(r.Values) != len(cols)-1 {
				return Batch{}, false
			}
			for _, name := range cols[1:] {
				if _, ok := r.Values[name]; !ok {
					return Batch{}, false
				}
			}
		}
		size += r.Size()
		if size >= maxBytes {
			return Batch{}, false
		}
	}
	return Batch{Target: first.Target, Columns: cols, Rows: slices.Clip(rows), Bytes: size}, true
}

// Group 在合并之后按实际列分组，单次最多 1000 行且小于 1 MiB。
func Group(rows []Row) []Batch {
	if len(rows) == 0 {
		return nil
	}
	if batch, ok := homogeneous(rows); ok {
		return []Batch{batch}
	}
	groups := make(map[signature]int)
	var batches []Batch
	for i := range rows {
		r := &rows[i]
		cols := rowColumns(*r)
		key := signature{target: r.Target, columns: strings.Join(cols, ",")}
		n := r.Size()
		index, found := groups[key]
		if !found || !batches[index].fits(1, n) {
			index = len(batches)
			groups[key] = index
			batches = append(batches, Batch{Target: r.Target, Columns: cols, Bytes: len(key.columns) + 256})
		}
		b := &batches[index]
		b.Rows = append(b.Rows, *r)
		b.Bytes += n
	}
	return batches
}

func (b Batch) sub(rows []Row) Batch {
	part := Batch{Target: b.Target, Columns: b.Columns, Rows: rows, Bytes: len(strings.Join(b.Columns, ",")) + 256}
	for i := range rows {
		r := &rows[i]
		part.Bytes += r.Size()
	}
	return part
}
