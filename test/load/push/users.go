package push

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"google.golang.org/protobuf/types/known/emptypb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

// 记录仅用于复用独立压测资源。文件使用 0600，访问和刷新令牌只在内存中持有。
type accounts struct {
	Tenant     string
	Department string
	Roles      [2]string
	Users      []user
}

type user struct {
	Name     string
	Username string
	Password string
	Initial  string `json:",omitempty"`
}

func loadAccounts(path, tenant string) (*accounts, error) {
	if !strings.HasPrefix(tenant, "load-") {
		return nil, errors.New("只能使用专属压测租户")
	}
	data, err := os.ReadFile(filepath.Clean(path))
	if errors.Is(err, os.ErrNotExist) {
		return &accounts{Tenant: tenant}, nil
	}
	if err != nil {
		return nil, err
	}
	var a accounts
	if err := json.Unmarshal(data, &a); err != nil || a.Tenant != tenant || len(a.Users) > tenantUsers {
		return nil, errors.New("账号清单与压测租户不符")
	}
	return &a, nil
}

func (a *accounts) save(path string) (err error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), "push-users-")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.Remove(tmp.Name()))
		}
	}()
	if err := errors.Join(json.NewEncoder(tmp).Encode(a), tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func (g *gateway) setupUsers(ctx context.Context, admin, path string, a *accounts, pool []string, count int) error {
	if a.Department == "" {
		dept := new(iamv1.Department)
		req := &iamv1.Department{DisplayName: "实时订阅"}
		if err := g.provision(ctx, admin, http.MethodPost, "departments", req, dept); err != nil {
			return err
		}
		a.Department = dept.GetName()
		if err := a.save(path); err != nil {
			return err
		}
	}
	scopes := []iamv1.DataScope{iamv1.DataScope_DATA_SCOPE_ALL, iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW}
	for i, scope := range scopes {
		if a.Roles[i] != "" {
			continue
		}
		role := new(iamv1.Role)
		req := &iamv1.Role{
			Code: fmt.Sprintf("push_load_%d", i), DisplayName: fmt.Sprintf("实时订阅 %d", i), DataScope: scope,
			Permissions: []string{
				"device:device:read", "data:property:read", "data:statusLog:read", "command:command:read",
			},
		}
		if err := g.provision(ctx, admin, http.MethodPost, "roles", req, role); err != nil {
			return err
		}
		a.Roles[i] = role.GetName()
		if err := a.save(path); err != nil {
			return err
		}
	}
	for _, id := range pool {
		in := &devicev1.Device{Department: a.Department}
		if err := g.provision(ctx, admin, http.MethodPatch, id+"?updateMask=department", in, nil); err != nil {
			return err
		}
	}
	return g.registerUsers(ctx, admin, path, a, count)
}

func (g *gateway) registerUsers(ctx context.Context, admin, path string, a *accounts, count int) error {
	for i := len(a.Users); i < count; i++ {
		name := fmt.Sprintf("push_%03d", i)
		initial := rand.Text() + "Aa2!"
		u := &iamv1.User{
			Username: name, DisplayName: name, Password: initial, Department: a.Department,
			Roles: []string{a.Roles[(i*2)/count]},
		}
		created := new(iamv1.User)
		if err := g.provision(ctx, admin, http.MethodPost, "users", u, created); err != nil {
			return err
		}
		a.Users = append(a.Users, user{
			Name: created.GetName(), Username: name, Initial: initial, Password: rand.Text() + "Aa2!",
		})
		if err := a.save(path); err != nil {
			return err
		}
	}
	return nil
}

func (g *gateway) signIn(ctx context.Context, path string, a *accounts) ([]*login, error) {
	out := make([]*login, 0, len(a.Users))
	for i := range a.Users {
		u := &a.Users[i]
		var pair *iamv1.AuthTokens
		if u.Initial != "" {
			res := new(iamv1.ChangeExpiredPasswordResponse)
			body := &iamv1.ChangeExpiredPasswordRequest{
				Tenant: a.Tenant, Username: u.Username, Password: u.Initial, NewPassword: u.Password,
			}
			if err := g.provision(ctx, "", http.MethodPost, "auth:changeExpiredPassword", body, res); err != nil {
				return nil, err
			}
			pair = res.GetTokens()
			u.Initial = ""
			if err := a.save(path); err != nil {
				return nil, err
			}
		} else {
			res := new(iamv1.LoginResponse)
			body := &iamv1.LoginRequest{Tenant: a.Tenant, Username: u.Username, Password: u.Password}
			if err := g.provision(ctx, "", http.MethodPost, "auth:login", body, res); err != nil {
				return nil, err
			}
			pair = res.GetTokens()
		}
		if pair.GetAccessToken() == "" || pair.GetRefreshToken() == "" {
			return nil, errors.New("登录未取得完整令牌对")
		}
		out = append(out, newLogin(g, pair))
	}
	return out, nil
}

func (g *gateway) kick(ctx context.Context, admin string, u user) error {
	return g.call(ctx, admin, http.MethodPost, u.Name+":forceLogout", new(emptypb.Empty), nil)
}
