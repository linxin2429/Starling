package biz_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

func route(method, template, rpc string) biz.Route {
	return biz.Route{Method: method, Template: template, RPC: rpc, Backend: "iam"}
}

func TestAnonymousClass(t *testing.T) {
	t.Parallel()
	cases := []struct {
		rpc  string
		want biz.AnonymousClass
		name string
	}{
		{"/iot.iam.v1.AuthService/RefreshToken", biz.AnonymousClassRefresh, "anon_refresh"},
		{"/iot.iam.v1.AuthService/Login", biz.AnonymousClassLogin, "anon"},
		{"/iot.iam.v1.AuthService/GenerateCaptcha", biz.AnonymousClassLogin, "anon"},
		{"/iot.x.v1.NewService/Unmarked", biz.AnonymousClassLogin, "anon"},
	}
	for _, c := range cases {
		got := biz.AnonymousClassOf(c.rpc)
		assert.Equal(t, c.want, got, c.rpc)
		assert.Equal(t, c.name, got.String(), c.rpc)
	}
	assert.Equal(t, "none", biz.AnonymousClassNone.String())
}

func TestNewRouteTable(t *testing.T) {
	t.Parallel()
	users := route("GET", "/api/v1/users", "/iot.iam.v1.UserService/ListUsers")
	login := route("POST", "/api/v1/auth:login", "/iot.iam.v1.AuthService/Login")
	login.Anonymous, login.AnonymousClass = true, biz.AnonymousClassLogin

	tbl, err := biz.NewRouteTable([]biz.Route{login, users})
	require.NoError(t, err)
	assert.Equal(t, 2, tbl.Len())
	got, ok := tbl.Lookup("GET", "/api/v1/users")
	require.True(t, ok)
	assert.Equal(t, users, got)
	_, ok = tbl.Lookup("POST", "/api/v1/users")
	assert.False(t, ok, "方法不同不命中")
	assert.Equal(t, []biz.Route{login, users}, tbl.Routes(), "按模板排序")
	assert.Equal(t, biz.RouteKey{Method: "GET", Template: "/api/v1/users"}, users.Key())

	cases := map[string][]biz.Route{
		"空表":     nil,
		"重复路由":   {users, route("GET", "/api/v1/users", "/iot.iam.v1.Other/ListUsers")},
		"缺少方法":   {route("", "/api/v1/x", "/a.B/C")},
		"模板非法":   {route("GET", "api/v1/x", "/a.B/C")},
		"RPC 非法": {route("GET", "/api/v1/x", "a.B/C")},
		"缺少后端":   {{Method: "GET", Template: "/x", RPC: "/a.B/C"}},
		"匿名无类别":  {{Method: "GET", Template: "/x", RPC: "/a.B/C", Backend: "b", Anonymous: true}},
		"类别不匹配":  {{Method: "GET", Template: "/x", RPC: "/a.B/C", Backend: "b", AnonymousClass: biz.AnonymousClassLogin}},
	}
	for name, routes := range cases {
		_, err := biz.NewRouteTable(routes)
		assert.Error(t, err, name)
	}
}
