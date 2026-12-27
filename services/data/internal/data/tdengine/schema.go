package tdengine

import (
	"context"
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Tables 只在 schema leader 中注入，普通消费者没有建表入口。
type Tables struct{ Client *tdx.Client }

// Describe 读取已存在的超级表结构，无法编码的平台外类型属于永久冲突。
func (t Tables) Describe(ctx context.Context, target schema.Target) ([]schema.Column, []schema.Column, error) {
	cols, tags, err := t.Client.DescribeSuperTable(ctx, target.Database, target.Stable)
	if err != nil {
		return nil, nil, ddlError(err)
	}
	return definitions(cols), definitions(tags), nil
}

func ddlError(err error) error {
	switch {
	case errors.Is(err, tdx.ErrDatabaseNotFound):
		return errors.Join(schema.ErrDatabaseMissing, err)
	case errors.Is(err, tdx.ErrTableNotFound):
		return errors.Join(schema.ErrTableMissing, err)
	case errors.Is(err, tdx.ErrRowBudgetExceeded):
		return errors.Join(schema.ErrBudget, err)
	case errors.Is(err, tdx.ErrInvalidSchema), errors.Is(err, tdx.ErrSchemaConflict),
		errors.Is(err, tdx.ErrInvalidIdentifier):
		return errors.Join(schema.ErrConflict, err)
	case errors.Is(err, tdx.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		return errors.Join(schema.ErrTDUnavailable, err)
	default:
		return err
	}
}

func definitions(cols []tdx.Column) []schema.Column {
	out := make([]schema.Column, 0, len(cols))
	for _, c := range cols {
		out = append(out, schema.Column{
			Name: c.Name, Kind: c.Type.Kind.String(), Width: c.Type.Length,
			PrimaryKey: c.PrimaryKey,
		})
	}
	return out
}

func columns(cols []schema.Column) ([]tdx.Column, error) {
	out := make([]tdx.Column, 0, len(cols))
	for _, c := range cols {
		typ, err := tdx.ParseColumnType(c.Kind, c.Width)
		if err != nil {
			return nil, fmt.Errorf("解析目标列: %w", ddlError(err))
		}
		out = append(out, tdx.Column{Name: c.Name, Type: typ, PrimaryKey: c.PrimaryKey})
	}
	return out, nil
}

// Ensure 是服务中唯一的 TDengine DDL 入口。列宽由 tdx 二次核对，只能加宽。
func (t Tables) Ensure(ctx context.Context, p schema.Plan) error {
	cols, err := columns(p.Columns)
	if err != nil {
		return err
	}
	tags, err := columns(schema.Tags())
	if err != nil {
		return err
	}
	_, err = t.Client.EnsureSuperTable(ctx, tdx.SuperTable{DB: p.Database, Name: p.Stable, Columns: cols, Tags: tags})
	if err != nil {
		return fmt.Errorf("补齐超级表: %w", ddlError(err))
	}
	return nil
}

// Names 按库列出全部超级表，含非平台命名的表。
func (t Tables) Names(ctx context.Context, database string) ([]string, error) {
	names, err := t.Client.SuperTables(ctx, database)
	if err != nil {
		return nil, fmt.Errorf("列出超级表: %w", ddlError(err))
	}
	return names, nil
}

// Actual 保留包括 NCHAR 在内的所有原始类型，用于核对越权变更。
func (t Tables) Actual(ctx context.Context, target schema.Target) ([]schema.Column, []schema.Column, error) {
	cols, tags, err := t.Client.DescribeSuperTableRaw(ctx, target.Database, target.Stable)
	if err != nil {
		return nil, nil, ddlError(err)
	}
	return rawColumns(cols), rawColumns(tags), nil
}

func rawColumns(raw []tdx.RawColumn) []schema.Column {
	out := make([]schema.Column, 0, len(raw))
	for _, c := range raw {
		typ, err := tdx.ParseColumnType(c.Type, c.Length)
		d := schema.Column{Name: c.Name, Kind: c.Type, Width: c.Length, PrimaryKey: c.PrimaryKey}
		if err == nil {
			d.Kind, d.Width = typ.Kind.String(), typ.Length
		}
		out = append(out, d)
	}
	return out
}
