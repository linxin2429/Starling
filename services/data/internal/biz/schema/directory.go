// Package schema 管理产品累积存储结构、从物模型正向生成的属性目录，以及只允许增量变更的建表流程。
package schema

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/tsl"
)

// 存储结构的确定性错误与暂时不可用分别处理。
var (
	ErrProductNotFound = errors.New("产品不存在或未发布物模型")
	ErrInvalidSchema   = errors.New("累积存储结构与物模型不一致")
	ErrUnknownProperty = errors.New("属性未声明")
	ErrThrottled       = errors.New("未携带版本的未知属性回源受限")
	ErrStale           = errors.New("存储结构版本落后")
)

// Key 区分不同租户的产品。
type Key struct{ TenantID, ProductID uuid.UUID }

func (k Key) key() string { return k.TenantID.String() + "/" + k.ProductID.String() }

// Storage 来自产品全部已发布版本的并集，保留已废弃的列与扩展属性。
type Storage struct {
	Version       int64
	Columns       []tsl.Column
	ExtProperties []tsl.ExtProperty
}

// Field 保存字段原名与列名，标量属性的 Field 为空。
type Field struct {
	Name, Field string
	Type        tsl.Type
	Length      int
}

// Property 只包含物模型的原标识符和存储位置。Ext 非零时 Columns 为空。
type Property struct {
	ID      string
	Ext     tsl.ExtEncoding
	Columns []Field
}

// Directory 按保留大小写和模块前缀的属性标识符查找；发布后只读。
type Directory map[string]Property

// Source 读取产品累积存储结构与已发布的不可变物模型。
type Source interface {
	Resolve(ctx context.Context, key Key) (*Storage, error)
	Model(ctx context.Context, key Key, version int64) (*tsl.Model, error)
}

type builder struct {
	dir      Directory
	unmapped map[string]tsl.Column
}

func (s *Storage) directory(ctx context.Context, source Source, key Key) (Directory, error) {
	b, err := s.start()
	if err != nil {
		return nil, err
	}
	read := func(version int64) error {
		model, err := source.Model(ctx, key, version)
		if err != nil {
			return fmt.Errorf("读取物模型 v%d: %w", version, err)
		}
		return b.merge(model)
	}
	if len(b.unmapped) > 0 {
		if err := read(s.Version); err != nil {
			return nil, err
		}
	}
	versions := make(map[int64]bool)
	for _, col := range b.unmapped {
		if col.FirstVersion != s.Version {
			versions[col.FirstVersion] = true
		}
	}
	for _, version := range slices.Sorted(maps.Keys(versions)) {
		if err := read(version); err != nil {
			return nil, err
		}
	}
	if len(b.unmapped) > 0 {
		return nil, fmt.Errorf("%w: %d 个存储列没有匹配的属性", ErrInvalidSchema, len(b.unmapped))
	}
	for _, p := range b.dir {
		slices.SortFunc(p.Columns, func(a, b Field) int { return strings.Compare(a.Name, b.Name) })
	}
	return b.dir, nil
}

func (b *builder) merge(model *tsl.Model) error {
	if model == nil {
		return ErrInvalidSchema
	}
	if err := b.properties("", model.Properties); err != nil {
		return err
	}
	for _, m := range model.Modules {
		if err := b.properties(m.Identifier+":", m.Properties); err != nil {
			return err
		}
	}
	return nil
}

func (b *builder) properties(prefix string, props []tsl.Property) error {
	for _, p := range props {
		id := prefix + p.Identifier
		if b.dir[id].Ext != 0 {
			continue
		}
		if p.DataType.Struct == nil {
			if err := b.add(id, "", p.DataType.Type); err != nil {
				return err
			}
			continue
		}
		for _, f := range p.DataType.Struct.Fields {
			if err := b.add(id, f.Identifier, f.DataType.Type); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *builder) add(id, field string, t tsl.Type) error {
	name, err := tsl.ColumnName(id, field)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSchema, err)
	}
	if col, ok := b.unmapped[name]; ok {
		if !sameType(t, col.Type) {
			return ErrInvalidSchema
		}
		p := b.dir[id]
		p.ID = id
		p.Columns = append(p.Columns, Field{Name: name, Field: field, Type: t, Length: col.Length})
		b.dir[id] = p
		delete(b.unmapped, name)
	}
	return nil
}

func sameType(t tsl.Type, col tsl.ColumnType) bool {
	switch t {
	case tsl.TypeBool:
		return col == tsl.ColumnBool
	case tsl.TypeInt, tsl.TypeEnum:
		return col == tsl.ColumnInt
	case tsl.TypeLong, tsl.TypeDate:
		return col == tsl.ColumnBigInt
	case tsl.TypeFloat:
		return col == tsl.ColumnFloat
	case tsl.TypeDouble:
		return col == tsl.ColumnDouble
	case tsl.TypeText:
		return col == tsl.ColumnVarchar
	case tsl.TypeStruct, tsl.TypeArray:
		return false
	}
	return false
}

func validColumn(c tsl.Column) bool {
	if !strings.HasPrefix(c.Name, "c_") || len(c.Name) < 3 || len(c.Name) > tsl.MaxColumnNameLen {
		return false
	}
	for _, r := range c.Name[2:] {
		if r != '_' && (r < 'a' || r > 'z') && (r < '0' || r > '9') {
			return false
		}
	}
	return c.Type.String() != "" && c.Length >= 0 && (c.Type == tsl.ColumnVarchar) == (c.Length > 0)
}

func (s *Storage) start() (builder, error) {
	if s == nil || s.Version < 1 {
		return builder{}, ErrInvalidSchema
	}
	if len(s.Columns)+1+tsl.TagColumns > tsl.MaxColumns || len(s.ExtProperties) > tsl.MaxExtProperties {
		return builder{}, ErrBudget
	}
	b := builder{dir: make(Directory), unmapped: make(map[string]tsl.Column, len(s.Columns))}
	n := tsl.TimestampBytes
	for _, c := range s.Columns {
		if _, ok := b.unmapped[c.Name]; ok || c.FirstVersion < 1 || c.FirstVersion > s.Version || !validColumn(c) {
			return builder{}, ErrInvalidSchema
		}
		n += tsl.ColumnBytes(c.Type, c.Length)
		if n >= tsl.RowBudgetBytes {
			return builder{}, ErrBudget
		}
		b.unmapped[c.Name] = c
	}
	for _, p := range s.ExtProperties {
		if _, ok := b.dir[p.Identifier]; ok || !validExt(p) {
			return builder{}, ErrInvalidSchema
		}
		b.dir[p.Identifier] = Property{ID: p.Identifier, Ext: p.Encoding}
	}
	return b, nil
}

func validExt(p tsl.ExtProperty) bool {
	if p.Identifier == "" || len(p.Identifier) > 64 || p.Encoding.String() == "" {
		return false
	}
	_, err := tsl.ColumnName(p.Identifier, "")
	return err == nil || errors.Is(err, tsl.ErrColumnNameTooLong)
}
