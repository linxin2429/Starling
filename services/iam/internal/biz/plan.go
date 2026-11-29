package biz

import "context"

// 本文件实现套餐的读取（TenantService.GetPlan / ListPlans，设计文档第 9.5 节，T3）：套餐目录随平台版本发布，P1 只读。

// GetPlan 读取套餐：可读取内部套餐（平台租户的 plan 引用它）；不存在返回 PLAN_NOT_FOUND（metadata plan）。
func (uc *TenantUsecase) GetPlan(ctx context.Context, code string) (*Plan, error) {
	if err := requirePlatformUser(ctx); err != nil {
		return nil, err
	}
	p, ok := uc.d.Catalog.Plan(code)
	if !ok {
		return nil, ErrPlanNotFound.WithMetadata("plan", code)
	}
	return &p, nil
}

// ListPlans 按目录顺序返回可分配的套餐（不含内部套餐）。
func (uc *TenantUsecase) ListPlans(ctx context.Context) ([]Plan, error) {
	if err := requirePlatformUser(ctx); err != nil {
		return nil, err
	}
	return uc.d.Catalog.Plans(false), nil
}
