package topic

import (
	"errors"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/identity"
)

// TestDeviceNameBoundMatchesIdentity 断言 Topic 长度预算所用的 deviceName 上限与 identity 的规则一致。
func TestDeviceNameBoundMatchesIdentity(t *testing.T) {
	t.Parallel()
	if MaxDeviceNameBytes != identity.MaxDeviceNameBytes {
		t.Fatalf("topic.MaxDeviceNameBytes = %d，identity.MaxDeviceNameBytes = %d", MaxDeviceNameBytes, identity.MaxDeviceNameBytes)
	}
}

const pk = "a1B2c3D4e5F"

func TestValidateUserClass(t *testing.T) {
	t.Parallel()
	level64 := strings.Repeat("a", 64)
	path150 := strings.Repeat("b", 64) + "/" + strings.Repeat("c", 64) + "/" + strings.Repeat("d", 20)
	tests := []struct {
		name   string
		pk     string
		path   string
		access Access
		rule   string // 空表示通过
	}{
		{name: "单级发布", pk: pk, path: "data", access: AccessPub},
		{name: "五级全部权限", pk: pk, path: "a/b-c/d_e/F9/g", access: AccessAll},
		{name: "订阅单级通配", pk: pk, path: "cmd/+/x", access: AccessSub},
		{name: "订阅末级多级通配", pk: pk, path: "cmd/#", access: AccessSub},
		{name: "只有多级通配", pk: pk, path: "#", access: AccessSub},
		{name: "每级 64 字节", pk: pk, path: level64, access: AccessPub},
		{name: "path 恰为 150 字节", pk: strings.Repeat("Z", 32), path: path150, access: AccessPub},
		{name: "productKey 8 位", pk: "abcd1234", path: "x", access: AccessPub},
		{name: "productKey 7 位", pk: "abc1234", path: "x", access: AccessPub, rule: RuleInvalidProductKey},
		{name: "productKey 33 位", pk: strings.Repeat("a", 33), path: "x", access: AccessPub, rule: RuleInvalidProductKey},
		{name: "productKey 含下划线", pk: "abcd_1234", path: "x", access: AccessPub, rule: RuleInvalidProductKey},
		{name: "权限为零值", pk: pk, path: "x", access: 0, rule: RuleInvalidAccess},
		{name: "权限越界", pk: pk, path: "x", access: AccessAll + 1, rule: RuleInvalidAccess},
		{name: "path 151 字节", pk: pk, path: path150 + "e", access: AccessPub, rule: RulePathTooLong},
		{name: "空 path", pk: pk, path: "", access: AccessPub, rule: RuleLevelCount},
		{name: "六级", pk: pk, path: "a/b/c/d/e/f", access: AccessPub, rule: RuleLevelCount},
		{name: "空层级", pk: pk, path: "a//b", access: AccessPub, rule: RuleInvalidLevel},
		{name: "前导斜杠", pk: pk, path: "/a", access: AccessPub, rule: RuleInvalidLevel},
		{name: "末尾斜杠", pk: pk, path: "a/", access: AccessPub, rule: RuleInvalidLevel},
		{name: "非法字符", pk: pk, path: "a/b.c", access: AccessPub, rule: RuleInvalidLevel},
		{name: "层级 65 字节", pk: pk, path: level64 + "a", access: AccessPub, rule: RuleInvalidLevel},
		{name: "通配符混在层级中", pk: pk, path: "a+/b", access: AccessSub, rule: RuleInvalidLevel},
		{name: "发布类用 +", pk: pk, path: "a/+", access: AccessPub, rule: RuleWildcardNotAllowed},
		{name: "全部权限用 #", pk: pk, path: "a/#", access: AccessAll, rule: RuleWildcardNotAllowed},
		{name: "# 不在末级", pk: pk, path: "a/#/b", access: AccessSub, rule: RuleWildcardPosition},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateUserClass(tt.pk, tt.path, tt.access)
			if tt.rule == "" {
				if err != nil {
					t.Fatalf("期望通过，得到 %v", err)
				}
				return
			}
			var te *Error
			if !errors.As(err, &te) {
				t.Fatalf("期望 *Error，得到 %v", err)
			}
			if te.Rule != tt.rule {
				t.Fatalf("rule = %s，期望 %s（%v）", te.Rule, tt.rule, err)
			}
			if !strings.HasPrefix(err.Error(), "topic: "+tt.rule+": ") {
				t.Fatalf("错误文本 %q", err.Error())
			}
		})
	}
}

func TestUserTopicTemplate(t *testing.T) {
	t.Parallel()
	got := UserTopicTemplate(pk, "a/b")
	if want := "/" + pk + "/${deviceName}/user/a/b"; got != want {
		t.Fatalf("模板 = %s，期望 %s", got, want)
	}
}

// TestInstantiatedLengthBound 验证最长的 productKey、deviceName 与 path 实例化后不超过 Topic 的长度与层级上限。
func TestInstantiatedLengthBound(t *testing.T) {
	t.Parallel()
	longPK := strings.Repeat("P", 32)
	path := strings.Repeat("a", 64) + "/" + strings.Repeat("b", 64) + "/" + strings.Repeat("c", 18)
	if err := ValidateUserClass(longPK, path, AccessPub); err != nil {
		t.Fatal(err)
	}
	topic := strings.Replace(UserTopicTemplate(longPK, path), "${deviceName}", strings.Repeat("d", MaxDeviceNameBytes), 1)
	if len(topic) > MaxTopicBytes {
		t.Fatalf("实例化后 %d 字节", len(topic))
	}
	if levels := strings.Count(topic, "/"); levels > MaxTopicLevels {
		t.Fatalf("实例化后 %d 级", levels)
	}
}
