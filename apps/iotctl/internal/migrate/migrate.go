// Package migrate 把数据库迁移透传给服务二进制的 migrate 子命令（pkg/app/cli 统一提供）。
//
// iotctl 按模块依赖矩阵不能引用服务模块（AGENTS.md §3.1），因此不内嵌各服务的迁移，而是执行
// <bin-dir>/<svc> migrate <参数…> [-c <config-dir>/<svc>.yaml]，标准输出与标准错误原样透传，
// 使迁移逻辑、生产保护（禁止 down / reset）与审计只存在于服务自身一处。
package migrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
)

// Config 是迁移透传配置。
type Config struct {
	// BinDir 为服务二进制所在目录；为空时在 PATH 中查找。
	BinDir string `koanf:"bin_dir"`
	// ConfigDir 为服务配置文件目录；非空时向服务传入 -c <ConfigDir>/<svc>.yaml，为空时使用服务自身的默认值。
	ConfigDir string `koanf:"config_dir"`
	// Services 为 migrate all 时按顺序执行的服务列表。
	Services []string `koanf:"services"`
}

var serviceRe = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

// ValidateService 校验服务名（防止路径穿越与参数注入）。
func ValidateService(name string) error {
	if !serviceRe.MatchString(name) {
		return fmt.Errorf("migrate: 服务名 %q 非法（只允许小写字母、数字与 -）", name)
	}
	return nil
}

// Runner 执行服务的 migrate 子命令。
type Runner struct {
	cfg    Config
	stdout io.Writer
	stderr io.Writer
}

// NewRunner 创建执行器。
func NewRunner(cfg Config, stdout, stderr io.Writer) *Runner {
	return &Runner{cfg: cfg, stdout: stdout, stderr: stderr}
}

// Command 返回将要执行的命令行（二进制路径与参数），供 --dry-run 展示与测试。
func (r *Runner) Command(service string, args []string) (string, []string, error) {
	if err := ValidateService(service); err != nil {
		return "", nil, err
	}
	if len(args) == 0 {
		return "", nil, errors.New("migrate: 缺少迁移参数（up / down / status / version / redo / reset …）")
	}
	bin, err := r.binary(service)
	if err != nil {
		return "", nil, err
	}
	argv := append([]string{"migrate"}, args...)
	if r.cfg.ConfigDir != "" {
		argv = append(argv, "-c", filepath.Join(r.cfg.ConfigDir, service+".yaml"))
	}
	return bin, argv, nil
}

func (r *Runner) binary(service string) (string, error) {
	if r.cfg.BinDir == "" {
		bin, err := exec.LookPath(service)
		if err != nil {
			return "", fmt.Errorf("migrate: 在 PATH 中找不到服务二进制 %s（可用 migrate.bin_dir 或 --bin-dir 指定目录）: %w", service, err)
		}
		return bin, nil
	}
	// 转为绝对路径：exec 对不含路径分隔符的名称会改为在 PATH 中查找
	bin, err := filepath.Abs(filepath.Join(r.cfg.BinDir, service))
	if err != nil {
		return "", fmt.Errorf("migrate: 解析服务二进制路径: %w", err)
	}
	info, err := os.Stat(bin)
	if err != nil {
		return "", fmt.Errorf("migrate: 服务二进制 %s: %w", bin, err)
	}
	if info.IsDir() || info.Mode()&0o111 == 0 {
		return "", fmt.Errorf("migrate: %s 不是可执行文件", bin)
	}
	return bin, nil
}

// Run 执行单个服务的迁移。
func (r *Runner) Run(ctx context.Context, service string, args []string) error {
	bin, argv, err := r.Command(service, args)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, bin, argv...) //nolint:gosec // 二进制路径与服务名均经白名单校验，参数原样透传给服务自身的 migrate
	cmd.Stdout, cmd.Stderr = r.stdout, r.stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("migrate: %s: %w", service, err)
	}
	return nil
}

// RunAll 按配置顺序逐个执行 migrate.services 中的服务，遇到错误立即停止。
func (r *Runner) RunAll(ctx context.Context, args []string) error {
	if len(r.cfg.Services) == 0 {
		return errors.New("migrate: 未配置 migrate.services")
	}
	for _, svc := range r.cfg.Services {
		if _, err := fmt.Fprintf(r.stdout, ">> migrate %s\n", svc); err != nil {
			return err
		}
		if err := r.Run(ctx, svc, args); err != nil {
			return err
		}
	}
	return nil
}
