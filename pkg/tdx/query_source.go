package tdx

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

// SourcePrefix 限定合格镜像可读取的来源。每个分区都只读取已证实的正序号前缀。
// 输入由调用方核对流代和拓扑，向量下标为原始分区，零上界合法且不匹配任何行。
func (q *Query) SourcePrefix(upper []int64) *Query {
	q.sourceCuts = append(q.sourceCuts, slices.Clone(upper))
	return q
}

func sourceClause(upper []int64) (string, error) {
	if len(upper) == 0 || len(upper) > 1024 {
		return "", ErrInvalidQuery.WithMessage("来源分区数应为 1 到 1024")
	}
	seq, partition := quoteIdent("source_seq"), quoteIdent("source_partition")
	terms := make([]string, len(upper))
	for p, high := range upper {
		if high < 0 {
			return "", ErrInvalidQuery.WithMessage("来源序号上界不能为负")
		}
		terms[p] = "(" + partition + " = " + strconv.Itoa(p) +
			" AND " + seq + " <= " + strconv.FormatInt(high, 10) + ")"
	}
	return seq + " > 0 AND (" + strings.Join(terms, " OR ") + ")", nil
}

type gridRange struct{ start, last time.Time }

// InterpRange 区分 WHERE 中的锚点范围与 RANGE 的输出网格。首末网格点都包含在内。
// first、last 必须处于 TimeRange 指定的半开时间范围内。
func (q *Query) InterpRange(first, last time.Time, every time.Duration, fill Fill) *Query {
	q.grid = &gridRange{start: first, last: last}
	return q.Interp(every, fill)
}
