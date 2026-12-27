package ingest

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"unicode/utf8"

	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func scalar(f schema.Field, value any) bool {
	switch f.Type {
	case tsl.TypeBool:
		_, ok := value.(bool)
		return ok
	case tsl.TypeInt, tsl.TypeEnum:
		n, ok := value.(int64)
		return ok && math.MinInt32 <= n && n <= math.MaxInt32
	case tsl.TypeLong, tsl.TypeDate:
		_, ok := value.(int64)
		return ok
	case tsl.TypeDouble, tsl.TypeFloat:
		n, ok := value.(float64)
		return ok && !math.IsNaN(n) && !math.IsInf(n, 0) && (f.Type != tsl.TypeFloat || math.Abs(n) <= math.MaxFloat32)
	case tsl.TypeText:
		s, ok := value.(string)
		return ok && utf8.ValidString(s) && len(s) <= f.Length
	case tsl.TypeStruct, tsl.TypeArray:
		return false
	}
	return false
}

func fieldValue(f schema.Field, raw jsontext.Value) (any, error) {
	if raw.Kind() == 'n' {
		return nil, ErrInvalid
	}
	var value any
	switch f.Type {
	case tsl.TypeBool:
		value = new(bool)
	case tsl.TypeInt, tsl.TypeEnum, tsl.TypeLong, tsl.TypeDate:
		value = new(int64)
	case tsl.TypeDouble, tsl.TypeFloat:
		value = new(float64)
	case tsl.TypeText:
		value = new(string)
	case tsl.TypeStruct, tsl.TypeArray:
		return nil, ErrInvalid
	}
	if value == nil || json.Unmarshal(raw, value) != nil {
		return nil, ErrInvalid
	}
	switch p := value.(type) {
	case *int64:
		return *p, nil
	case *bool:
		return *p, nil
	case *float64:
		return *p, nil
	case *string:
		return *p, nil
	}
	return nil, ErrInvalid
}

func assign(values map[string]any, p schema.Property, value any) error {
	fields := p.Columns
	if len(fields) == 1 && fields[0].Field == "" {
		if !scalar(fields[0], value) {
			return ErrInvalid
		}
		values[fields[0].Name] = value
		return nil
	}
	raw, ok := value.(JSON)
	if !ok {
		return ErrInvalid
	}
	var obj map[string]jsontext.Value
	if json.Unmarshal([]byte(raw), &obj) != nil || len(obj) == 0 {
		return ErrInvalid
	}
	for _, f := range fields {
		encoded, ok := obj[f.Field]
		if !ok {
			continue
		}
		v, err := fieldValue(f, encoded)
		if err != nil || !scalar(f, v) {
			return ErrInvalid
		}
		values[f.Name] = v
		delete(obj, f.Field)
	}
	if len(obj) != 0 {
		return ErrInvalid
	}
	return nil
}

func extension(p schema.Property, value any) (string, error) {
	switch p.Ext {
	case tsl.ExtText:
		text, ok := value.(string)
		if ok && utf8.ValidString(text) && len(text) <= 16384 {
			return text, nil
		}
	case tsl.ExtJSON:
		raw, ok := value.(JSON)
		b := jsontext.Value(raw)
		if ok && (b.Kind() == '{' || b.Kind() == '[') && b.IsValid() && b.Compact() == nil && len(b) <= 16384 {
			return string(b), nil
		}
	}
	return "", ErrInvalid
}
