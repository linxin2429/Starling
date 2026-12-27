package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"

	"github.com/linxin2429/Starling/pkg/clock"
)

// WithConnectorFault 对压测项目中显式选择的接入依赖注入故障。
// during 返回、失败或取消都会触发恢复，整个集群先重启所有副本再等待健康检查。
func WithConnectorFault(ctx context.Context, name, action string, services []string,
	during func(context.Context) error,
) error {
	l, err := localLayout(name, "")
	if err != nil {
		return err
	}
	c := containers{l: l, clk: clock.Real(), run: docker}
	return c.connectorFault(ctx, action, services, during)
}

func (c containers) connectorFault(ctx context.Context, action string, services []string,
	during func(context.Context) error,
) (err error) {
	allowedAction := slices.Contains([]string{"kill", "pause", "stop"}, action)
	if !c.enabled() || len(services) == 0 || during == nil || !allowedAction {
		return errors.New("接入故障参数或压测项目无效")
	}
	targets := make([]replica, 0, len(services)+1)
	for i, service := range services {
		allowed := []string{
			"connector-load-1", "connector-load-2", "connector-load-3", "connector-load-4",
			"valkey", "nats", "nats-2", "nats-3", "device", "device-2", "processor",
		}
		if !slices.Contains(allowed, service) || slices.Contains(services[:i], service) {
			return fmt.Errorf("接入故障目标 %q 未登记或重复", service)
		}
		copies := 1
		if service == "processor" {
			copies = 2
		}
		vs, e := c.replicas(ctx, service, copies)
		if e != nil {
			return e
		}
		targets = append(targets, vs...)
	}
	defer func() {
		err = errors.Join(err, cleanup(ctx, func(recovery context.Context) error {
			return c.restoreConnectorGroup(recovery, targets)
		}))
	}()
	if err := c.control(ctx, action, targets...); err != nil {
		return err
	}
	return during(ctx)
}

func (c containers) restoreConnectorGroup(ctx context.Context, vs []replica) error {
	var errs []error
	for _, v := range vs {
		state, err := c.state(ctx, v)
		if err == nil {
			switch {
			case state.Paused:
				err = c.control(ctx, "unpause", v)
			case !state.Running:
				err = c.control(ctx, "start", v)
			}
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("恢复 %s: %w", v.service, err))
		}
	}
	for _, v := range vs {
		errs = append(errs, c.waitReady(ctx, v))
	}
	return errors.Join(errs...)
}

// DeviceMetricTargets 定位压测部署的两个 device 副本。取宿主机可直接访问的私网地址，
// 每秒采集回源计数时覆盖没有向宿主机映射端口的第二个副本。
func DeviceMetricTargets(ctx context.Context, name string) ([]string, error) {
	l, err := localLayout(name, "")
	if err != nil {
		return nil, err
	}
	c := containers{l: l, clk: clock.Real(), run: docker}
	return c.deviceMetricTargets(ctx)
}

func (c containers) deviceMetricTargets(ctx context.Context) ([]string, error) {
	out := make([]string, 0, 2)
	for _, service := range []string{"device", "device-2"} {
		vs, err := c.replicas(ctx, service, 1)
		if err != nil {
			return nil, err
		}
		addr, _, err := c.network(ctx, vs[0])
		if err != nil {
			return nil, err
		}
		out = append(out, net.JoinHostPort(addr, "9090"))
	}
	return out, nil
}
