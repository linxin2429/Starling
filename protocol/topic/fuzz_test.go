package topic

import (
	"errors"
	"strings"
	"testing"
)

var knownRules = map[string]bool{
	RuleInvalidProductKey: true, RuleInvalidAccess: true, RulePathTooLong: true, RuleLevelCount: true,
	RuleInvalidLevel: true, RuleWildcardNotAllowed: true, RuleWildcardPosition: true,
}

// FuzzValidateUserClass 断言：失败一定是带已知规则的 *Error；通过时按最长 deviceName 实例化后不超过 Topic 的
// 长度与层级上限，每级合法，通配符只出现在订阅类且 # 只在末级。
func FuzzValidateUserClass(f *testing.F) {
	for _, s := range []struct {
		pk, path string
		access   int
	}{
		{pk, "data", 1},
		{pk, "a/+/#", 2},
		{pk, "a/b/c/d/e", 3},
		{"short", "x", 1},
		{pk, "a//b", 1},
		{pk, "#/a", 2},
		{pk, "", 1},
		{strings.Repeat("Q", 32), strings.Repeat("z", 150), 1},
		{pk, "x", 9},
	} {
		f.Add(s.pk, s.path, s.access)
	}
	f.Fuzz(func(t *testing.T, productKey, path string, access int) {
		err := ValidateUserClass(productKey, path, Access(access))
		if err != nil {
			var te *Error
			if !errors.As(err, &te) || !knownRules[te.Rule] || te.Message == "" {
				t.Fatalf("错误不符合约定：%v", err)
			}
			return
		}
		topic := strings.Replace(UserTopicTemplate(productKey, path), deviceNameVar, strings.Repeat("d", MaxDeviceNameBytes), 1)
		if len(topic) > MaxTopicBytes || strings.Count(topic, "/") > MaxTopicLevels {
			t.Fatalf("实例化后超限：%q", topic)
		}
		levels := strings.Split(path, "/")
		for i, lv := range levels {
			switch lv {
			case "+", "#":
				if Access(access) != AccessSub || (lv == "#" && i != len(levels)-1) {
					t.Fatalf("通配符使用不当却通过：%q access=%d", path, access)
				}
			default:
				if !validLevel(lv) {
					t.Fatalf("非法层级却通过：%q", path)
				}
			}
		}
	})
}
