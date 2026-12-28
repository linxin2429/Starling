package catalog

import (
	"maps"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/dsl"
)

func TestGroupFilter(t *testing.T) {
	const id = "01940b47-3941-7b2f-868b-a11adbaeea91"
	const dept = "01940b47-3941-7b2f-868b-a11adbaeea92"
	m := Metadata{
		DepartmentID: dept, ProductKey: "testProduct1", DeviceName: "meter_1", DisplayName: "东楼一层",
		Tags: map[string]string{"building": "north", "empty": ""},
	}
	for _, tt := range []struct {
		expr string
		want bool
	}{
		{`name="devices/` + id + `"`, true},
		{`name!="devices/` + id + `"`, false},
		{`department="departments/` + dept + `"`, true},
		{`device_name="m*"`, true},
		{`device_name!="meter_1"`, false},
		{`product_key="testProduct1"`, true},
		{`display_name="东楼*"`, true},
		{`display_name="东楼一层"`, true},
		{`display_name="东楼"`, false},
		{`tags.empty:*`, true},
		{`tags.empty=""`, true},
		{`tags.gone=""`, false},
		{`tags.gone!=""`, true},
		{`tags.gone:*`, false},
		{`tags.building="north" AND (tags.gone:* OR NOT tags.empty!="")`, true},
		{`tags.building="north" AND NOT tags.empty=""`, false},
	} {
		f := parseGroup(tt.expr)
		if f == nil || matchGroup(f.Root, id, m) != tt.want {
			t.Errorf("%s should match=%v", tt.expr, tt.want)
		}
	}
	f := parseGroup(`department!="departments/` + dept + `"`)
	if f == nil || !matchGroup(f.Root, id, Metadata{}) {
		t.Fatal("unassigned department must satisfy inequality")
	}
	if matchGroup(nil, id, m) || compare(&dsl.Compare{Field: "state"}, id, m) {
		t.Fatal("unrecognized comparison")
	}
}

func TestGroupFilterRejectsUnstableOrInvalid(t *testing.T) {
	for _, expr := range []string{
		"", "state=STATE_ONLINE", `firmware_version="1.0"`, `group="any"`,
		`device_name="dev"`, `device_name="a/*"`, `product_key="bad"`, `display_name!="other"`,
		`display_name="` + strings.Repeat("层", 65) + `"`, `name="devices/bad"`, `tags.not.valid="value"`,
	} {
		if got := parseGroup(expr); got != nil {
			t.Errorf("%s must be rejected", expr)
		}
	}
}

func TestFilterChangeKeys(t *testing.T) {
	f := filterIndex{filters: map[string]*dsl.Filter{}, fields: map[string]map[string]bool{}}
	for k, raw := range map[string]string{
		"both": `(tags.a:* OR tags.b:*) AND tags.a!=""`, "c": `tags.c:*`,
		"name": `device_name="m*"`, "display": `display_name="东楼*"`,
		"product": `product_key="testProduct1"`, "dept": `department="departments/01940b47-3941-7b2f-868b-a11adbaeea92"`,
		"unsupported": `firmware_version="1.0"`,
	} {
		f.install(k, Metadata{Dynamic: true, Filter: raw})
	}
	before := Metadata{Tags: map[string]string{"a": "", "c": "2"}}
	after := Metadata{Tags: map[string]string{"b": "", "c": "2"}}
	if got := f.affected(before, after); !maps.Equal(got, map[string]bool{"both": true}) {
		t.Fatal(got)
	}
	f.install("both", Metadata{Dynamic: true, Filter: "tags.d:*"})
	if got := f.affected(before, after); len(got) != 0 {
		t.Fatal(got)
	}
	after.DeviceName, after.DisplayName, after.ProductKey, after.DepartmentID = "meter_1", "东楼", "testProduct1", "dept"
	after.Tags["c"] = "value"
	want := map[string]bool{"name": true, "display": true, "product": true, "dept": true, "c": true}
	if got := f.affected(before, after); !maps.Equal(got, want) {
		t.Fatal(got)
	}
	f.install("c", Metadata{})
	delete(want, "c")
	if got := f.affected(after, before); !maps.Equal(got, want) {
		t.Fatal(got)
	}
}
