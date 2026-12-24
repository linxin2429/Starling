package topic

import (
	"errors"
	"strings"
	"testing"
)

func TestMatchFilter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		filter, topic string
		want          bool
	}{
		{"a/b", "a/b", true},
		{"a/b", "a/c", false},
		{"a/b", "a", false},
		{"a", "a/b", false},
		{"a/+", "a/b", true},
		{"a/+", "a", false},
		{"a/+", "a/b/c", false},
		{"a/+/c", "a/b/c", true},
		{"a/#", "a", true},
		{"a/#", "a/b/c", true},
		{"a/#", "ab", false},
		{"#", "a/b", true},
		{"+", "a", true},
		{"+", "/a", false},
		{"/+", "/a", true},
		{"+/+", "/a", true},
		{"+/#", "a", true},
		{"/sys/+/d/#", "/sys/p/d/x/y", true},
		{"#", "$SYS/x", false},
		{"+/x", "$SYS/x", false},
		{"$SYS/#", "$SYS/x", true},
		{"a/#/c", "a/b/c", false},
		{"a+", "a+", false},
		{"a#", "a", false},
		{"a/+", "a/+", false},
		{"", "a", false},
		{"a", "", false},
	}
	for _, tt := range tests {
		if got := MatchFilter(tt.filter, tt.topic); got != tt.want {
			t.Errorf("MatchFilter(%q, %q) = %v，期望 %v", tt.filter, tt.topic, got, tt.want)
		}
	}
}

func TestValidateFilter(t *testing.T) {
	t.Parallel()
	for _, f := range []string{"/#", "/+", "/a/+/b/#", "/a", strings.Repeat("/a", MaxTopicLevels)} {
		if err := ValidateFilter(f); err != nil {
			t.Errorf("ValidateFilter(%q) = %v", f, err)
		}
	}
	for _, f := range []string{
		"", "/", "a", "#", "/a/", "//a", "/a/#/b", "/a+", "/#a", "/a\x00", "$share/g/a",
		strings.Repeat("/a", MaxTopicLevels+1), "/" + strings.Repeat("a", MaxTopicBytes),
	} {
		if err := ValidateFilter(f); !errors.Is(err, ErrInvalidFilter) {
			t.Errorf("ValidateFilter(%q) = %v", f, err)
		}
	}
	for f, want := range map[string]bool{"$share/g/a": true, "$SHARE/g/a": true, "$share": true, "/$share/g": false, "a": false} {
		if IsShared(f) != want {
			t.Errorf("IsShared(%q) ≠ %v", f, want)
		}
	}
}
