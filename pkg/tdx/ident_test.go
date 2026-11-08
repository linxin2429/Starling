package tdx

import (
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateIdent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		ident string
		ok    bool
	}{
		{"simple", "c_temperature", true},
		{"single_letter", "a", true},
		{"digits", "iot_d90", true},
		{"max_len", strings.Repeat("a", MaxIdentLen), true},
		{"too_long", strings.Repeat("a", MaxIdentLen+1), false},
		{"empty", "", false},
		{"upper", "Temp", false},
		{"leading_digit", "1abc", false},
		{"leading_underscore", "_abc", false},
		{"dash", "a-b", false},
		{"backtick", "a`b", false},
		{"space", "a b", false},
		{"unicode", "温度", false},
		{"injection", "a; drop database x", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateIdent(tt.ident)
			if tt.ok {
				assert.NoError(t, err)
				return
			}
			assert.ErrorIs(t, err, ErrInvalidIdentifier)
		})
	}
}

func TestValidateTableName(t *testing.T) {
	t.Parallel()
	assert.NoError(t, ValidateTableName(strings.Repeat("a", MaxTableNameLen)))
	assert.ErrorIs(t, ValidateTableName(strings.Repeat("a", MaxTableNameLen+1)), ErrInvalidIdentifier)
}

func TestValidateCompactID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		id   string
		ok   bool
	}{
		{"valid", "0190f3c25b7e7cc2a1f4d5e6f7a8b9c0", true},
		{"upper", "0190F3C25B7E7CC2A1F4D5E6F7A8B9C0", false},
		{"short", "0190f3c2", false},
		{"standard_form", "0190f3c2-5b7e-7cc2-a1f4-d5e6f7a8b9c0", false},
		{"quote", "0190f3c25b7e7cc2a1f4d5e6f7a8b9c'", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateCompactID(tt.id)
			if tt.ok {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, ErrInvalidQuery)
			}
		})
	}
}

func TestSubTableName(t *testing.T) {
	t.Parallel()
	id := uuid.MustParse("0190f3c2-5b7e-7cc2-a1f4-d5e6f7a8b9c0")
	name, err := SubTableName("p", id)
	require.NoError(t, err)
	assert.Equal(t, "p_0190f3c25b7e7cc2a1f4d5e6f7a8b9c0", name)
	assert.NoError(t, ValidateTableName(name))

	_, err = SubTableName("P", id)
	assert.ErrorIs(t, err, ErrInvalidIdentifier)
}

func TestQuoteString(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in, want string
	}{
		{"abc", `'abc'`},
		{"it's", `'it\'s'`},
		{`a\b`, `'a\\b'`},
		{`\'`, `'\\\''`},
		{"a\x00b", `'ab'`},
		{"", `''`},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, quoteString(tt.in), tt.in)
	}
	assert.Equal(t, "`iot_d90`.`event`", qualified("iot_d90", "event"))
	assert.Equal(t, "abc", truncate("abcdef", 3))
}

var identPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// FuzzValidateIdent 断言：通过校验的标识符一定匹配 [a-z][a-z0-9_]* 且不超长；不匹配的一定被拒绝。
func FuzzValidateIdent(f *testing.F) {
	for _, s := range []string{"c_temp", "", "A", "a`b", "a b", strings.Repeat("z", 70), "温度", "a\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		err := ValidateIdent(s)
		want := identPattern.MatchString(s) && len(s) <= MaxIdentLen
		if want != (err == nil) {
			t.Fatalf("ValidateIdent(%q) = %v，期望通过=%v", s, err, want)
		}
		if err != nil && !errors.Is(err, ErrInvalidIdentifier) {
			t.Fatalf("错误类型不对: %v", err)
		}
	})
}

// FuzzQuoteString 断言：转义后的字面量去掉首尾引号后，不存在未转义的单引号，且反转义后与原串（去掉 NUL）一致。
func FuzzQuoteString(f *testing.F) {
	for _, s := range []string{"", "'", `\`, `\'`, "a'b\\c", "x\x00y", "'; DROP DATABASE x; --"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		q := quoteString(s)
		if len(q) < 2 || q[0] != '\'' || q[len(q)-1] != '\'' {
			t.Fatalf("字面量缺少引号: %q", q)
		}
		body := q[1 : len(q)-1]
		var out strings.Builder
		for i := 0; i < len(body); i++ {
			switch body[i] {
			case '\\':
				if i+1 >= len(body) {
					t.Fatalf("结尾出现悬空的反斜杠: %q", q)
				}
				i++
				out.WriteByte(body[i])
			case '\'':
				t.Fatalf("存在未转义的单引号: %q", q)
			case 0:
				t.Fatalf("存在 NUL 字节: %q", q)
			default:
				out.WriteByte(body[i])
			}
		}
		if want := strings.ReplaceAll(s, "\x00", ""); out.String() != want {
			t.Fatalf("往返不一致: %q -> %q -> %q", s, q, out.String())
		}
	})
}
