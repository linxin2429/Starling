package biz

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// 物模型文档与 protocol/tsl 判定结果的公共处理：品类模板、创建产品时的草稿（T2）与物模型的编辑和发布（T3）共用。

// EmptyThingModel 返回空物模型的规范文档（未指定品类或品类没有标准模板时的初始草稿）。
func EmptyThingModel() (ThingModelDoc, error) {
	doc, err := (&tsl.Model{}).Marshal()
	if err != nil {
		return ThingModelDoc{}, fmt.Errorf("生成空物模型: %w", err)
	}
	return ThingModelDoc{Content: doc, SHA256: tsl.Digest(doc)}, nil
}

// CanonicalTemplate 校验品类标准模板并返回其规范文档：Marshal（含结构校验 Validate），再以空台账、默认扩展阈值执行
// Ledger.Plan 且要求没有错误级问题。写入 prop_ext 的 struct 属性的取值大小与行长、列数等预算只有 Plan 能判定
// （取决于存储位置），只做 Validate 会放过以它创建的产品首次发布必然失败的模板。
func CanonicalTemplate(m *tsl.Model) (ThingModelDoc, error) {
	doc, err := m.Marshal()
	if err != nil {
		return ThingModelDoc{}, ThingModelError(err)
	}
	plan, err := (&tsl.Ledger{}).Plan(m, tsl.PlanOptions{})
	if err != nil {
		return ThingModelDoc{}, fmt.Errorf("规划品类模板: %w", err)
	}
	if err := PlanError(plan, 0); err != nil {
		return ThingModelDoc{}, err
	}
	return ThingModelDoc{Content: doc, SHA256: tsl.Digest(doc)}, nil
}

// ThingModelError 把解析或结构校验的失败（*tsl.ValidationError）映射为 PRODUCT_TSL_INVALID：metadata 为首个问题的 rule、
// path 与问题总数 issue_count；其他错误原样返回。
func ThingModelError(err error) error {
	var ve *tsl.ValidationError
	if !errors.As(err, &ve) || len(ve.Issues) == 0 {
		return err
	}
	return issueError(ErrThingModelInvalid, ve.Issues[0], len(ve.Issues)).WithCause(err)
}

// 预算类规则（PRODUCT_TSL_BUDGET_EXCEEDED）。
var budgetRules = map[string]bool{
	tsl.RuleBudgetExceeded: true, tsl.RuleExtLimitExceeded: true, tsl.RuleLedgerSizeExceeded: true,
}

// PlanError 把发布规划的错误级问题映射为错误原因（第 5.4 节）：按 PRODUCT_TSL_INVALID → PRODUCT_TSL_INCOMPATIBLE →
// PRODUCT_TSL_BUDGET_EXCEEDED 的优先级取 reason，metadata 为该类首个问题的 rule、path 与错误级问题总数 issue_count；
// 不兼容另给 base_version，预算超限另按 rule 给出当前值与上限。没有错误级问题时返回 nil。
// 结构问题：Validate 不通过（Next 为 nil）时的全部问题，以及 Plan 发现的取值过大和新增服务保留后缀。
func PlanError(p *tsl.Plan, baseVersion int64) error {
	errs := p.Errors()
	if len(errs) == 0 {
		return nil
	}
	var invalid, incompatible, budget []tsl.Issue
	for _, is := range errs {
		switch {
		case p.Next == nil || is.Rule == tsl.RuleValueSizeExceeded || is.Rule == tsl.RuleReservedServiceIdentifier:
			invalid = append(invalid, is)
		case budgetRules[is.Rule]:
			budget = append(budget, is)
		default:
			incompatible = append(incompatible, is)
		}
	}
	switch {
	case len(invalid) > 0:
		return issueError(ErrThingModelInvalid, invalid[0], len(errs))
	case len(incompatible) > 0:
		return issueError(ErrThingModelIncompatible, incompatible[0], len(errs)).
			WithMetadata("base_version", strconv.FormatInt(baseVersion, 10))
	default:
		return budgetError(p, budget[0], len(errs))
	}
}

func issueError(base *errorx.Error, is tsl.Issue, count int) *errorx.Error {
	return base.WithMetadata("rule", is.Rule, "path", is.Path, "issue_count", strconv.Itoa(count))
}

// budgetError 返回 PRODUCT_TSL_BUDGET_EXCEEDED，并按 rule 给出当前值与上限（metadata 键见 errors.proto）。
func budgetError(p *tsl.Plan, is tsl.Issue, count int) *errorx.Error {
	e := issueError(ErrThingModelBudgetExceeded, is, count)
	itoa := strconv.Itoa
	switch is.Rule {
	case tsl.RuleBudgetExceeded:
		columns := p.ColumnCount
		if columns <= tsl.MaxColumns && p.RowBytes < tsl.RowBudgetBytes {
			columns = p.Next.MirrorColumnCount()
		}
		return e.WithMetadata("row_bytes", itoa(p.RowBytes), "budget_bytes", itoa(tsl.RowBudgetBytes),
			"columns", itoa(columns), "max_columns", itoa(tsl.MaxColumns))
	case tsl.RuleExtLimitExceeded:
		return e.WithMetadata("ext_properties", itoa(len(p.Next.ExtProperties())),
			"max_ext_properties", itoa(tsl.MaxExtProperties))
	default: // tsl.RuleLedgerSizeExceeded
		return e.WithMetadata("ledger_bytes", itoa(p.Next.EncodedBytes()),
			"max_ledger_bytes", itoa(tsl.MaxLedgerBytes))
	}
}
