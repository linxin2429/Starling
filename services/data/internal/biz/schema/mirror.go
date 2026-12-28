package schema

import (
	"strings"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
)

func fixedTargets() []Target {
	return []Target{
		{Database: TraceDatabase, Stable: Messages},
		{Database: TraceDatabase, Stable: Connections},
		{Database: OpsDatabase, Stable: RuleExec},
		{Database: RollupDatabase, Stable: RollupHour},
		{Database: RollupDatabase, Stable: RollupDay},
	}
}

// MirrorTable 只使用产品不可变 ID 生成合格数值镜像名。
func MirrorTable(database string, key Key) Target {
	return Target{Database: database, Stable: "rprop_" + idgen.Compact(key.ProductID), Product: key}
}

// IsMirror 报告是否为合格镜像。只有校验过的目标才可传给实际建表入口。
func (t Target) IsMirror() bool { return strings.HasPrefix(t.Stable, "rprop_") }

func unit(dt tsl.DataType) string {
	if dt.Int != nil {
		return dt.Int.Unit
	}
	if dt.Float != nil {
		return dt.Float.Unit
	}
	return ""
}

// Numeric 依据领域类型排除底层同样为 INT 或 BIGINT 的枚举与日期。
func (f Field) Numeric() bool {
	switch f.Type {
	case tsl.TypeInt, tsl.TypeLong, tsl.TypeFloat, tsl.TypeDouble:
		return true
	default:
		return false
	}
}

// MirrorColumns 按累积物模型顺序保留数值列。复合键与来源坐标也计入 TD-49 上限。
func MirrorColumns(cols []tsl.Column, dir Directory) ([]Column, error) {
	numeric := make(map[string]bool, len(cols))
	for _, property := range dir {
		for _, f := range property.Columns {
			if f.Numeric() {
				numeric[f.Name] = true
			}
		}
	}
	if len(numeric) == 0 {
		return nil, nil
	}
	base := []Column{
		col("ts", "TIMESTAMP"),
		{Name: "mid", Kind: "VARCHAR", Width: 32, PrimaryKey: true},
		col("receive_time", "TIMESTAMP"), col("source_partition", "INT"), col("source_seq", "BIGINT"),
	}
	if len(base)+len(numeric)+tsl.TagColumns > tsl.MaxColumns {
		return nil, ErrBudget
	}
	out := base
	bytes := 2*tsl.TimestampBytes + tsl.ColumnBytes(tsl.ColumnVarchar, 32) + 4 + 8
	for _, c := range cols {
		if !numeric[c.Name] {
			continue
		}
		bytes += tsl.ColumnBytes(c.Type, c.Length)
		if bytes >= tsl.RowBudgetBytes {
			return nil, ErrBudget
		}
		out = append(out, Column{Name: c.Name, Kind: strings.ToUpper(c.Type.String()), FirstVersion: c.FirstVersion})
		delete(numeric, c.Name)
	}
	if len(numeric) != 0 {
		return nil, ErrInvalidSchema
	}
	return out, nil
}
