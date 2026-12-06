package tsl

import (
	"errors"
	"strings"
	"testing"
)

func TestColumnName(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		prop, field string
		want        string
		err         error
	}{
		{"scalar", "temperature", "", "c_temperature", nil},
		{"struct_field", "Location", "Lng", "c_location__lng", nil},
		{"module_property", "pump:Speed", "", "c_pump__speed", nil},
		{"module_struct_field", "pump:pos", "x_1", "c_pump__pos__x_1", nil},
		{"max_length", strings.Repeat("a", 62), "", "c_" + strings.Repeat("a", 62), nil},
		{"too_long", strings.Repeat("a", 63), "", "", ErrColumnNameTooLong},
		{"leading_underscore", "_a", "", "", ErrInvalidIdentifier},
		{"two_modules", "a:b:c", "", "", ErrInvalidIdentifier},
		{"empty_property_after_module", "a:", "", "", ErrInvalidIdentifier},
		{"double_underscore_field", "a", "b__c", "", ErrInvalidIdentifier},
		{"empty", "", "", "", ErrInvalidIdentifier},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ColumnName(tt.prop, tt.field)
			if !errors.Is(err, tt.err) || got != tt.want {
				t.Fatalf("ColumnName(%q, %q) = %q, %v；期望 %q, %v", tt.prop, tt.field, got, err, tt.want, tt.err)
			}
		})
	}
}

func TestColumnBytesAndNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		t      ColumnType
		length int
		bytes  int
		text   string
	}{
		{"bool", ColumnBool, 0, 1, "bool"},
		{"int", ColumnInt, 0, 4, "int"},
		{"bigint", ColumnBigInt, 0, 8, "bigint"},
		{"float", ColumnFloat, 0, 4, "float"},
		{"double", ColumnDouble, 0, 8, "double"},
		{"varchar", ColumnVarchar, 100, 102, "varchar"},
		{"unknown", 0, 0, 0, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := ColumnBytes(tt.t, tt.length); got != tt.bytes || tt.t.String() != tt.text {
				t.Fatalf("%v：%d %q", tt.t, got, tt.t.String())
			}
		})
	}
	if ExtText.String() != "text" || ExtJSON.String() != "json" || ExtEncoding(0).String() != "" {
		t.Fatal("ExtEncoding 文本")
	}
	for typ, name := range typeNames {
		if typ.String() != name {
			t.Fatal("Type 文本")
		}
	}
	if ReadOnly.String() != "r" || LevelError.String() != "error" || CallAsync.String() != "async" || Type(0).String() != "" {
		t.Fatal("枚举文本")
	}
}

func TestColumnTypeMapping(t *testing.T) {
	t.Parallel()
	want := map[Type]ColumnType{
		TypeBool: ColumnBool, TypeInt: ColumnInt, TypeEnum: ColumnInt, TypeLong: ColumnBigInt, TypeDate: ColumnBigInt,
		TypeFloat: ColumnFloat, TypeDouble: ColumnDouble, TypeText: ColumnVarchar, TypeStruct: 0, TypeArray: 0,
	}
	for typ, ct := range want {
		if got := columnTypeOf(typ); got != ct {
			t.Fatalf("%s → %v，期望 %v", typ, got, ct)
		}
	}
}
