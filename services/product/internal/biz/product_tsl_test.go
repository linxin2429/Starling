package biz

import (
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/protocol/tsl/tsltest"
)

func prop(id string, dt tsl.DataType) tsl.Property {
	return tsl.Property{Identifier: id, Name: id, AccessMode: tsl.ReadOnly, DataType: dt}
}

func text(n int) tsl.DataType {
	return tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: n}}
}

func TestEmptyThingModel(t *testing.T) {
	t.Parallel()
	doc, err := EmptyThingModel()
	require.NoError(t, err)
	assert.JSONEq(t, `{"schema":"starling.tsl/v1"}`, string(doc.Content))
	assert.Equal(t, tsl.Digest(doc.Content), doc.SHA256)
}

func TestCanonicalTemplate(t *testing.T) {
	t.Parallel()
	textProps := make([]tsl.Property, 50)
	for i := range textProps {
		textProps[i] = prop(fmt.Sprintf("t%d", i), text(1000))
	}
	tests := []struct {
		name     string
		model    *tsl.Model
		reason   *errorx.Error
		rule     string
		metadata map[string]string
	}{
		{name: "合法模板", model: &tsl.Model{Properties: []tsl.Property{prop("temperature",
			tsl.DataType{Type: tsl.TypeDouble})}}},
		{
			name: "结构不合法", model: &tsl.Model{Properties: []tsl.Property{prop("1bad", tsl.DataType{Type: tsl.TypeInt})}},
			reason: ErrThingModelInvalid, rule: tsl.RuleInvalidIdentifier,
		},
		{
			// 只有一个 text(5000) 字段的 struct 能通过 Validate，但它写入 prop_ext 后的最坏编码长度超过 16 KiB，只有 Plan 能发现
			name: "写入 prop_ext 的 struct 取值超限",
			model: &tsl.Model{Properties: []tsl.Property{prop("info", tsl.DataType{
				Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{Fields: []tsl.Field{{Identifier: "f", Name: "f", DataType: text(5000)}}},
			})}},
			reason: ErrThingModelInvalid, rule: tsl.RuleValueSizeExceeded,
		},
		{
			name:   "模板中的服务不可使用应答后缀",
			model:  &tsl.Model{Services: []tsl.Service{{Identifier: "x_reply", Name: "设置", CallType: tsl.CallSync}}},
			reason: ErrThingModelInvalid, rule: tsl.RuleReservedServiceIdentifier,
		},
		{
			name: "累积行长超预算", model: &tsl.Model{Properties: textProps},
			reason: ErrThingModelBudgetExceeded, rule: tsl.RuleBudgetExceeded,
			metadata: map[string]string{
				"row_bytes": "50108", "budget_bytes": "40960", "columns": "54", "max_columns": "4096", "issue_count": "1",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.reason == nil {
				require.NoError(t, tt.model.Validate())
			}
			doc, err := CanonicalTemplate(tt.model)
			if tt.reason == nil {
				require.NoError(t, err)
				want, mErr := tt.model.Marshal()
				require.NoError(t, mErr)
				assert.Equal(t, want, doc.Content)
				assert.Equal(t, tsl.Digest(want), doc.SHA256)
				return
			}
			require.ErrorIs(t, err, tt.reason)
			md := errorx.From(err).Metadata()
			assert.Equal(t, tt.rule, md["rule"])
			for k, v := range tt.metadata {
				assert.Equal(t, v, md[k], k)
			}
		})
	}
}

func TestMirrorBudgetError(t *testing.T) {
	t.Parallel()
	p, err := new(tsl.Ledger).Plan(tsltest.NumericModel(4089), tsl.PlanOptions{})
	require.NoError(t, err)
	require.Equal(t, 4093, p.ColumnCount)
	err = PlanError(p, 0)
	require.ErrorIs(t, err, ErrThingModelBudgetExceeded)
	md := errorx.From(err).Metadata()
	require.Equal(t, tsl.RuleBudgetExceeded, md["rule"])
	require.Equal(t, "4097", md["columns"])
	require.Equal(t, "4096", md["max_columns"])
}

func TestPlanErrorPriority(t *testing.T) {
	t.Parallel()
	v1 := &tsl.Model{Properties: []tsl.Property{prop("speed", tsl.DataType{Type: tsl.TypeInt})}}
	plan, err := (&tsl.Ledger{}).Plan(v1, tsl.PlanOptions{})
	require.NoError(t, err)
	require.NoError(t, PlanError(plan, 0))

	// 改类型为不兼容；删除要素只是收紧项（警告），不构成错误
	v2 := &tsl.Model{Properties: []tsl.Property{prop("speed", tsl.DataType{Type: tsl.TypeDouble})}}
	p2, err := plan.Next.Plan(v2, tsl.PlanOptions{Previous: v1})
	require.NoError(t, err)
	err = PlanError(p2, 1)
	require.ErrorIs(t, err, ErrThingModelIncompatible)
	md := errorx.From(err).Metadata()
	assert.Equal(t, tsl.RuleTypeChanged, md["rule"])
	assert.Equal(t, "1", md["base_version"])

	p3, err := plan.Next.Plan(&tsl.Model{}, tsl.PlanOptions{Previous: v1})
	require.NoError(t, err)
	require.NotEmpty(t, p3.Warnings())
	assert.NoError(t, PlanError(p3, 1))

	// 结构问题优先于不兼容
	mixed := &tsl.Plan{Next: plan.Next, Issues: []tsl.Issue{
		{Severity: tsl.SeverityError, Rule: tsl.RuleTypeChanged, Path: "a"},
		{Severity: tsl.SeverityError, Rule: tsl.RuleValueSizeExceeded, Path: "b"},
	}}
	err = PlanError(mixed, 1)
	require.ErrorIs(t, err, ErrThingModelInvalid)
	assert.Equal(t, "b", errorx.From(err).Metadata()["path"])
	assert.Equal(t, "2", errorx.From(err).Metadata()["issue_count"])
}

func TestBudgetErrorMetadata(t *testing.T) {
	t.Parallel()
	next := &tsl.Ledger{}
	p := &tsl.Plan{Next: next, RowBytes: 41000, ColumnCount: 100}
	tests := []struct {
		rule string
		want map[string]string
	}{
		{tsl.RuleExtLimitExceeded, map[string]string{"ext_properties": "0", "max_ext_properties": "1000"}},
		{tsl.RuleLedgerSizeExceeded, map[string]string{
			"ledger_bytes": strconv.Itoa(next.EncodedBytes()), "max_ledger_bytes": strconv.Itoa(tsl.MaxLedgerBytes),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.rule, func(t *testing.T) {
			t.Parallel()
			err := budgetError(p, tsl.Issue{Rule: tt.rule}, 1)
			assert.ErrorIs(t, err, ErrThingModelBudgetExceeded)
			for k, v := range tt.want {
				assert.Equal(t, v, err.Metadata()[k], k)
			}
		})
	}
}

func TestThingModelError(t *testing.T) {
	t.Parallel()
	_, err := tsl.Parse([]byte(`{"schema":"starling.tsl/v1","bogus":1}`))
	require.Error(t, err)
	mapped := ThingModelError(err)
	require.ErrorIs(t, mapped, ErrThingModelInvalid)
	assert.Equal(t, tsl.RuleUnknownField, errorx.From(mapped).Metadata()["rule"])

	other := errors.New("x")
	assert.Same(t, other, ThingModelError(other))
}
