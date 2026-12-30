package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// Fixture 供设备接入、推送等专项使用。Env 仅含只读口令和应用密钥文件路径。
type Fixture struct {
	CredentialsPath string
	ConfigPath      string
	ScenarioPath    string
	Env             []string
	Tenants         map[string]string
	TenantCodes     map[string]string
	Databases       map[string]string
	Products        []Product
}

func validProject(name string) bool {
	return regexp.MustCompile(`^starling-load(-[a-z0-9_-]+)?$`).MatchString(name) &&
		name != os.Getenv("IOT_DAILY_PROJECT")
}

func localLayout(name, fault string) (*layout, error) {
	project := os.Getenv("IOT_LOAD_PROJECT")
	if os.Getenv("IOT_TEST_SUITE") != "load" || !validProject(project) {
		return nil, errors.New("压测需通过 environment.sh 调用，并与日常项目隔离")
	}
	l, err := newLayout(os.Getenv("IOT_LOAD_ROOT"), project, os.Getenv("IOT_LOAD_GATEWAY"), name, fault)
	if err != nil {
		return nil, err
	}
	if l.Name != smoke && (l.Name == density) != (os.Getenv("IOT_LOAD_ACTIVE_DENSITY") == "1") {
		return nil, invalid("压测环境与场景 %s 的接入节点配置不匹配", l.Name)
	}
	marker, err := os.ReadFile(filepath.Clean(filepath.Join(l.work, "project")))
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(string(marker)) != project {
		return nil, errors.New("工作目录不属于当前压测项目")
	}
	return l, nil
}

func waitUntil(ctx context.Context, clk clock.Clock, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	delay := clk.Until(at)
	if delay <= 0 {
		return ctx.Err()
	}
	t := clk.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C():
		return ctx.Err()
	}
}

type prepared struct {
	sim   simulator
	users accounts
	cat   catalog
	g     *gateway
}

func (l *layout) prepare(ctx context.Context, out io.Writer) (prepared, error) {
	g, err := openGateway(ctx, l.root)
	if err != nil {
		return prepared{}, err
	}
	defer g.client.CloseIdleConnections()
	users, err := l.prepareAccounts(ctx, g)
	if err != nil {
		return prepared{}, err
	}
	env, err := l.writeConfig(g.base, users)
	if err != nil {
		return prepared{}, err
	}
	sim := simulator{l: l, env: env, log: out}
	c, err := sim.provision(ctx)
	if err != nil {
		return prepared{}, err
	}
	return prepared{sim, users, c, g}, nil
}

func (p prepared) public() Fixture {
	l := p.sim.l
	tenants := map[string]string{}
	codes := map[string]string{}
	databases := map[string]string{}
	for _, alias := range l.Tenants {
		tenants[alias] = p.users[alias].ID
		codes[alias] = p.users[alias].Code
		databases[alias] = p.users[alias].DB
	}
	return Fixture{
		CredentialsPath: l.credentialsPath(), ConfigPath: l.configPath(),
		ScenarioPath: l.scenarioPath(), Env: p.sim.env,
		Tenants: tenants, TenantCodes: codes, Databases: databases, Products: p.cat.Products,
	}
}

// Prepare 通过标准场景文件准备专项所需资源，可重复调用。仅用于独立的本机压测环境。
func Prepare(ctx context.Context, name string) (Fixture, error) {
	l, err := localLayout(name, "")
	if err != nil {
		return Fixture{}, err
	}
	if l.Name == smoke {
		return Fixture{}, errors.New("专项不能使用日常项目")
	}
	if err := l.prepareScenario(); err != nil {
		return Fixture{}, err
	}
	p, err := l.prepare(ctx, os.Stdout)
	if err != nil {
		return Fixture{}, err
	}
	return p.public(), nil
}

// AdminToken 只为独立压测环境中已有的测试租户重新登录，调用方不得记录或持久化返回值。
func AdminToken(ctx context.Context, name, alias string) (string, error) {
	l, err := localLayout(name, "")
	if err != nil {
		return "", err
	}
	if l.Name == smoke {
		return "", errors.New("专项不能使用演示租户")
	}
	var users accounts
	if err := readJSON(l.manifest(), &users); err != nil {
		return "", err
	}
	a := users[alias]
	if a == nil || !strings.HasPrefix(a.Code, "load-") {
		return "", fmt.Errorf("账号记录缺少压测租户 %q", alias)
	}
	base, err := localURL("IOT_APIGW_HTTP_PORT", 18082)
	if err != nil {
		return "", err
	}
	client := localClient()
	defer client.CloseIdleConnections()
	return a.admin(ctx, &gateway{base: base, client: client})
}

// DisableTenant 仅在独立压测项目内启用或停用本场景建立的压测租户，变更前核对实际租户代码。
func DisableTenant(ctx context.Context, name, alias string, disabled bool) error {
	l, err := localLayout(name, "")
	if err != nil {
		return err
	}
	if l.Name == smoke {
		return errors.New("演示租户不能用于停用实验")
	}
	var users accounts
	if err := readJSON(l.manifest(), &users); err != nil {
		return err
	}
	a := users[alias]
	if a == nil || !strings.HasPrefix(a.Code, "load-") {
		return errors.New("专项仅可操纵已有的压测租户")
	}
	if _, err := idgen.Parse(a.ID); err != nil {
		return err
	}
	g, err := openGateway(ctx, l.root)
	if err != nil {
		return err
	}
	defer g.client.CloseIdleConnections()
	path := "tenants/" + a.ID
	actual := new(iamv1.Tenant)
	if err := g.platform(ctx, http.MethodGet, path, nil, actual); err != nil {
		return err
	}
	if actual.GetCode() != a.Code {
		return errors.New("压测租户代码不符")
	}
	action := ":enable"
	if disabled {
		action = ":disable"
	}
	return g.platform(ctx, http.MethodPost, path+action, &emptypb.Empty{}, nil)
}
