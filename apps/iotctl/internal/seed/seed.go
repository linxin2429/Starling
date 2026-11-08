// Package seed 是种子数据框架：可插拔的步骤（Step）按依赖拓扑排序后依次执行。
//
// 约定：
//
//   - 每个步骤必须幂等（重复执行结果相同），只通过服务的公开 API（gRPC 生成客户端）或 iotctl 已有的
//     基础设施能力写入数据，不得直接写其他服务的数据库（服务边界，AGENTS.md §5）；
//   - 步骤名使用 kebab-case，全局唯一；依赖的步骤先执行，--only 选择的步骤会自动带上其依赖；
//   - DryRun 为 true 时步骤只输出将要执行的动作，不产生任何副作用。
//
// 新增步骤：在业务服务落地后实现 Step，并在 cli 包的 defaultSeedSteps 中注册（见 docs/ops/iotctl.md）。
package seed

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"time"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/config"
	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// Env 是步骤执行时可用的环境。
type Env struct {
	// Config 为 iotctl 的配置（步骤从中取服务地址等连接参数）。
	Config config.Config
	// Out 为步骤的输出（人类可读的进度信息，不得包含秘密）。
	Out io.Writer
	// DryRun 为 true 时只输出计划，不产生副作用。
	DryRun bool
	// Clock 为时钟。
	Clock clock.Clock
}

// Step 是一个种子数据步骤。
type Step interface {
	// Name 返回步骤名（kebab-case，全局唯一）。
	Name() string
	// Description 返回一句话说明。
	Description() string
	// DependsOn 返回必须先执行的步骤名。
	DependsOn() []string
	// Run 执行步骤，必须幂等。
	Run(ctx context.Context, env *Env) error
}

var nameRe = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*$`)

// Registry 是步骤注册表，保持注册顺序（拓扑排序时用作同层的稳定顺序）。
type Registry struct {
	steps map[string]Step
	order []string
}

// NewRegistry 创建注册表并注册 steps。
func NewRegistry(steps ...Step) (*Registry, error) {
	r := &Registry{steps: make(map[string]Step)}
	for _, s := range steps {
		if err := r.Register(s); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// Register 注册一个步骤；名称非法或重复时返回错误。依赖是否存在在 Plan 时检查。
func (r *Registry) Register(s Step) error {
	name := s.Name()
	if !nameRe.MatchString(name) {
		return fmt.Errorf("seed: 步骤名 %q 非法（应为 kebab-case）", name)
	}
	if _, dup := r.steps[name]; dup {
		return fmt.Errorf("seed: 步骤 %q 重复注册", name)
	}
	r.steps[name] = s
	r.order = append(r.order, name)
	return nil
}

// Steps 按注册顺序返回全部步骤。
func (r *Registry) Steps() []Step {
	out := make([]Step, 0, len(r.order))
	for _, n := range r.order {
		out = append(out, r.steps[n])
	}
	return out
}

// Plan 返回执行顺序：only 为空时选择全部步骤，否则选择 only 及其传递依赖；再去掉 skip 中的步骤。
// 依赖不存在、存在环、名称未知，或 skip 了被选中步骤的依赖时返回错误。
func (r *Registry) Plan(only, skip []string) ([]Step, error) {
	for _, n := range slices.Concat(only, skip) {
		if _, ok := r.steps[n]; !ok {
			return nil, fmt.Errorf("seed: 未知的步骤 %q", n)
		}
	}
	roots := only
	if len(roots) == 0 {
		roots = r.order
	}
	var (
		plan     []string
		visiting = map[string]bool{}
		done     = map[string]bool{}
	)
	var visit func(name string, path []string) error
	visit = func(name string, path []string) error {
		if done[name] {
			return nil
		}
		if visiting[name] {
			return fmt.Errorf("seed: 步骤依赖存在环：%v", append(path, name))
		}
		s, ok := r.steps[name]
		if !ok {
			return fmt.Errorf("seed: 步骤 %q 依赖的 %q 未注册", path[len(path)-1], name)
		}
		visiting[name] = true
		for _, dep := range s.DependsOn() {
			if err := visit(dep, append(path, name)); err != nil {
				return err
			}
		}
		visiting[name] = false
		done[name] = true
		plan = append(plan, name)
		return nil
	}
	for _, n := range roots {
		if err := visit(n, nil); err != nil {
			return nil, err
		}
	}
	return r.applySkip(plan, skip)
}

// applySkip 去掉 skip 中的步骤；被跳过的步骤若是其他已选步骤的依赖则报错。
func (r *Registry) applySkip(plan, skip []string) ([]Step, error) {
	out := make([]Step, 0, len(plan))
	for _, n := range plan {
		if slices.Contains(skip, n) {
			continue
		}
		for _, dep := range r.steps[n].DependsOn() {
			if slices.Contains(skip, dep) {
				return nil, fmt.Errorf("seed: 不能跳过 %q：它是 %q 的依赖", dep, n)
			}
		}
		out = append(out, r.steps[n])
	}
	return out, nil
}

// StepResult 是一个步骤的执行结果。
type StepResult struct {
	// Name 为步骤名。
	Name string
	// Duration 为耗时。
	Duration time.Duration
	// Err 为错误；nil 表示成功。
	Err error
}

// ErrStepFailed 表示某个步骤执行失败（后续步骤不再执行）。
var ErrStepFailed = errors.New("seed: 步骤执行失败")

// Run 按顺序执行 plan，遇到错误立即停止，返回已执行步骤的结果。
func Run(ctx context.Context, plan []Step, env *Env) ([]StepResult, error) {
	if env.Clock == nil {
		env.Clock = clock.Real()
	}
	results := make([]StepResult, 0, len(plan))
	for _, s := range plan {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		start := env.Clock.Now()
		err := s.Run(ctx, env)
		results = append(results, StepResult{Name: s.Name(), Duration: env.Clock.Since(start), Err: err})
		if err != nil {
			return results, fmt.Errorf("%w：%s: %w", ErrStepFailed, s.Name(), err)
		}
	}
	return results, nil
}
